# blood-delta

Bounded-memory semantic comparison of two database snapshots, in
Blood 0.0.22. Experimental; not production-safe. This is Delta v11 (package 0.11.0); the
stream format remains v4, with the v5 `!skip` line and
`unsupported_charset` extras token described below.

Delta is **not faster** than a plain dump differ: on the
6,000,000-row pair measured in v4 the whole pipeline took
56 s where sql-splitter took 11 s on the same pair. Its
strength is schema detail, exact bytes, and few false
changes — modelled schema, receipt-sealed streams, and
canonical typed equality — not speed. **No speed-gain claim
is made from single runs** (or from any run so
far): a single timing, or a pair of timings, on one
machine is not evidence Delta got faster.

**Design decision:** the inputs are two blood-mask `--snapshot`
streams (v4; legacy v3 accepted as incomplete, parser pinned to
blood-mask/9; tested against blood-mask package 0.20.3,
commit 12731f0b94589c7d52b407c84aeb605cd2133392), not raw dumps and not the older `--values` TSV or
v2 streams. That reuses Mask's verified dump parser; Delta does
only the semantic compare. Each stream is self-describing and
receipt-sealed, so an empty table, a dropped table, a schema
change, and a truncated stream are four different things.

## Use

Delta compares snapshot streams produced by its sibling
project blood-mask, so clone and build both, side by side:

```sh
git clone https://github.com/rikirinjani/blood-delta.git
git clone https://github.com/rikirinjani/blood-mask.git
export PATH=$HOME/.blood/toolchains/v0.0.22:$PATH
(cd blood-mask && blood build -o mask)
cd blood-delta
blood check && blood test && blood build -o delta
../blood-mask/mask --snapshot examples/old.sql > old.snap  # stderr is stats
../blood-mask/mask --snapshot examples/new.sql > new.snap
./delta old.snap new.snap   # stable JSON; exit 1, added=1 changed=1 unchanged=1
./delta old.snap old.snap   # identical and complete; exit 0
./delta --csv old.snap new.snap              # stable CSV
./delta --strict old.snap new.snap           # refuse unmodeled/skipped/legacy
./delta --db-map old=new old.snap new.snap   # rename old snapshot's db
./delta --db canon old.snap new.snap         # single-db pair, canonical name
./delta --config config.txt old.snap new.snap  # key/FK/db overrides
./delta --disk-budget BYTES old.snap new.snap
./delta --chunk-rows 1000 old.snap new.snap
./delta --work-dir /path/newdir old.snap new.snap
python3 gate.py            # synthetic gate + Python/SQLite oracles
python3 gate.py --stress   # ~1 GiB pair, peak RSS must be < 50 MiB
python3 bench6m.py         # 6M rows/table end-to-end benchmark
```

Exit codes: **0** identical **and complete**, **1** differences
or incomplete (unmodeled schema presence, a skipped table/FK/item,
or a legacy v3 stream), **2** refusal/usage/incomplete input
(nothing on stdout). FK orphans are reported for both snapshots
but do not by themselves make two identical snapshots
"different" — identical snapshots with orphans exit 0.
Comparing a stream with itself (same path both sides) is
legitimate and reports identical, unless it carries unmodeled
presence or a skipped table/item, in which case it exits 1 and
`complete: false`. Unmodeled presence alone can still leave
`identical_modeled: true`; a skipped table/item cannot (below).

## Completeness: identical vs identical_modeled

Schema comparison is modeled, with **per-table unmodeled
presence**. The stream's `extras` field carries `engine=<name>`
plus presence tokens for CHECK constraints, generated columns,
column comments, ON UPDATE, table options, table comment,
partitioning, and `unsupported_charset`. Presence only: contents
are not compared. Any such table (either side), a skipped
table/FK/item, or a legacy v3 stream (presence unknown) makes
the report `complete: false`, `identical: false`, exit 1;
`full_schema_unknown: true` is set for unmodeled/unknown schema
(including a skipped view/trigger). A CHECK-only change is
therefore never an unqualified identical. `--strict` refuses
exit 2 instead of reporting, naming the table/item and
feature/reason. Presence added/removed between sides is also a
modelled diff (`schema.unmodeled_added/removed`).

`identical_modeled` is **false whenever any table or named item
was skipped**, in JSON and CSV, even if the receipt row counts
match or the same stream is compared with itself: skipped rows
and definitions were not compared, so modelled identity is not
proven. It can remain true for unmodeled presence alone when
nothing was skipped. The changed `AUTO_INCREMENT` counter and a
changed table default collation on a table without text columns
are ignored by choice; every report names that choice as
`schema_ignored: ["auto_increment_counter",
"table_default_collation_without_text_columns"]` (CSV meta rows
`ignored_auto_increment_counter` and
`ignored_table_default_collation_without_text_columns`).

**Rule, in one sentence:** `rows_identical` is **false**
as soon as any table or column is added or removed —
including a dropped populated column, an added `DEFAULT`
column, a renamed column (removed+added; there is no
column-rename pairing, and a renamed table is likewise
removed+added), and an empty table added or dropped —
and it never changes the exit code.

Row matching itself compares only the columns common to
both schemas: a matched row is `changed` only when a
common column differs, and a column present in only one
schema is not a per-row change. That common-column scope
is exactly why the shape rule above exists —
added+deleted+changed can all be 0 while the rows are
plainly not the same shape. Otherwise `rows_identical`
is **true** when added+deleted+changed is 0, no table or
column was added/removed, and no table was skipped (so a
renamed key/index/FK, a type/default change with equal
values, CHECK/unmodeled presence with equal compared
rows, or a skipped view/trigger item exits 1 with
`rows_identical: true`); **false** also when compared
rows provably differ (added/deleted/changed nonzero) or
a skipped table's receipt row counts differ; **null**
when a table was skipped with equal receipt counts and
nothing else provably differs — the skipped contents
were not compared, so row identity is unknown, not
proven, and a table/column added or removed beside such
a skip is **false**, not null. A skipped view/trigger
item does not make table rows unknown (while
`identical`/`identical_modeled` are false). CSV carries
it as total rows `rows_identical` (1/0) plus
`rows_identical_unknown` (1 exactly when JSON is null).

## Keys, odd tables

Effective key per table, in order: config `key` override
(`key_source: config`), schema primary key (`primary_key`), a
**UNIQUE NOT NULL fallback** (`unique_not_null`: a unique index
whose columns are all NOT NULL on every side carrying the
table; prefix/functional parts do not qualify; deterministic
choice — common to both sides, then fewest columns, then
descriptor order), else no key. An empty or one-sided no-key
table needs no key: its rows are all added/deleted by receipt
count (`none_empty_or_one_sided`) and the comparison stays
complete.

A table that cannot be matched — rows on both sides with no
usable key (`no_key`), duplicate key, NULL/DEFAULT key,
missing key column, partial row, duplicate column, oversized
row/value, a malformed value, or an `unsupported_charset`
(utf8mb3, or a latin1 collation Mask does not model such as
`latin1_general_ci`, as table or column charset/collation) — is
**skipped**: good tables are still counted, the skipped table's
counts are zeroed and its `rows_old`/`rows_new` are the receipt
counts, `skipped_tables` lists db/table/reason/rows plus
`row_counts_differ` and, when the receipt counts differ, the
note `receipt row counts differ: rows provably differ, contents
not compared`. CSV carries a `skipped_table_row_counts_differ`
row. A skipped table makes `complete: false`,
`identical: false`, `identical_modeled: false`, never exit 0.
`--strict` refuses. A DEFAULT/missing FK child or parent value
skips only that FK (`foreign_keys[].skipped`, orphan counts
zeroed/unknown), not the table. Structural corruption still
refuses the whole run (below).

Views and triggers are named skipped items, not refusals:
Mask's snapshot producer emits `!skip` for a plain or
mysqldump conditional-comment view and for a plain,
`DEFINER=...`, or `DELIMITER`-wrapped trigger. Delta reports
`skipped_items` with db/name/reason (`view`/`trigger`) and
`present_old`/`present_new`, counts the good tables, and exits
1 with `complete: false`, `full_schema_unknown: true`,
`identical: false`, and `identical_modeled: false`. No view or
trigger definition/body literal is emitted. Partitioning
(plain or MySQL `/*!50100 PARTITION BY ... */`) is
unmodeled presence on the table. These allowances are
snapshot-only: Mask mask/values modes still refuse
views/triggers, utf8mb3 and unmodelled latin1 collations, and
other charsets still refuse in snapshot mode too.

Latin1, precisely: a `latin1_swedish_ci` table (the latin1
default) is modelled and compared in full — accent-only and
case-only changes count as changed. A table or column with an
unmodelled latin1 collation (for example `latin1_general_ci`)
is skipped and named, exit 1. That is about the table charset;
the dump **file** itself must be UTF-8. A file written in
latin1 (`SET NAMES latin1`) is refused by Mask — dump again
with `--default-character-set=utf8mb4`; latin1 tables inside a
utf8mb4 dump are fine. Some real
mysqldump/mariadb-dump trigger/view shapes — the
conditional-comment fragments servers write around a view
or trigger — are still refused by Mask's snapshot
producer rather than skipped; the workaround is to
re-dump without them, with `--skip-triggers` and one
`--ignore-table=db.view_name` per view, then snapshot
that dump. Views/triggers excluded that way are absent
from the stream, not named `skipped_items`, so the report
does not cover them at all — the workaround trades the
named-incomplete verdict for a tables-only comparison.

`--config` is an override only: declare a key for a table with
no PK/unique fallback, override the comparison key when the PK
itself changed, add FK checks the schema does not declare, or
rename a database. A config key/FK naming a table present in
neither schema refuses (wrong config/stream pairing).

```
# config.txt  (full-line comments only)
key synthetic.order_items order_id,line_no
fk synthetic.orders.user_id synthetic.users.id
db old=new
```

Name parts are bare (no dot/space/comma/`=`) or
`` `backtick-quoted` `` (`` `` `` is an escaped backtick).
Config names are post-rename (see below).

## Database renaming

`--db-map OLD=NEW` (repeatable, or config `db OLD=NEW`) renames
database OLD to NEW in the **old** snapshot only — schema, FK
parents, drops, receipt rows, and values — so a renamed
database compares against the new snapshot's NEW. Duplicate
OLD, OLD=NEW, and combining with `--db` refuse. Because the
map applies to the old snapshot only, an OLD name that is
not in the **old** snapshot — present only in the new
snapshot, or in neither — is unused/misleading and refuses
exit 2 (wrong `--db-map`/stream pairing), for both
`--db-map` and config `db OLD=NEW`. Renaming is not
merging: two old databases renamed to one NEW, or a NEW
still present unrenamed in the old snapshot, refuse as a
collision. A swap (`--db-map a=b --db-map b=a`) or a chain
(`a=b`, `b=c`) is fine: each old name is mapped once by its
original spelling, never transitively, and FK parent
references follow the same mapping.
`--db NAME` canonicalises a single-database pair to NAME (each
side must carry at most one database; a second distinct
database on a side refuses and suggests `--db-map`). Mask has
the producer side: `mask --db NAME --snapshot` (short form of
`--database`, for a dump without `USE`) and
`mask --db-map OLD=NEW --snapshot` (also `--values`; refuses in
mask/copy/check modes).

`--chunk-rows N` (1..4,000,000, default 131072) caps records per
in-memory sort chunk in each phase; a 5 MiB byte cap also
applies, whichever hits first. Output bytes do not change.

## Stream format v4

```
!blood-delta-stream<TAB>4<TAB>blood-mask<TAB>9
!schema<TAB>db_hex<TAB>table_hex<TAB>cols<TAB>pk<TAB>fks<TAB>indexes<TAB>extras
!drop<TAB>db_hex<TAB>table_hex
!skip<TAB>db_hex<TAB>name_hex<TAB>view|trigger
db_hex<TAB>table_hex<TAB>column_hex<TAB>row<TAB>kind<TAB>value_hex
!receipt<TAB>4<TAB>parser=blood-mask/9<TAB>input_sha256=...<TAB>stream_sha256=...<TAB>records=N<TAB>tables=T<TAB>rows=dbhex.tablehex:N,...
```

Legacy **v3** streams (7-field schema line, no extras) are
accepted but incomplete: unmodeled presence is unknown per
table, so `complete: false`, `full_schema_unknown: true`,
never exit 0, and `--strict` refuses. Re-produce with
`mask --snapshot` for a complete verdict. Mixed v3/v4 pairs
work the same way (`stream_versions` reports both).

**Parser pin:** only `blood-mask/9` streams are accepted, in
both the header and the receipt, on both sides. A stream from
another parser or version (including v2) refuses exit 2.

- One `!schema` line per `CREATE TABLE`: `cols` is
  comma-separated `name_hex:type_descriptor_hex` in declaration
  order (**column order is compared**: reordering common
  columns is a schema diff, `column_order_changed`; adding a
  column without reordering the common ones is not), `pk` is
  comma-separated column-name hex or `-`, `fks` is `-` or
  `;`-separated groups of comma-separated
  `child_hex>refdb_hex.reftable_hex.refcol_hex` pairs (a
  multi-pair group is one composite FK), each group optionally
  prefixed `hex(meta)#` where meta is
  `name_hex|on_delete|on_update|match` — FK constraint name
  and actions are modelled (`foreign_key_meta_changed` /
  `composite_foreign_key_meta_changed`; absent meta on one
  side is unknown, not a diff; Mask normalises
  absent/RESTRICT/NO ACTION alike). **FK identity is endpoint
  columns plus constraint name**, for single-column and
  composite FKs: two named constraints over identical endpoint
  columns are two FKs, and an action change under the same
  name is meta-changed for that constraint only.
  **"Renamed" means the same definition under another
  name** (other name, same definition): for an FK, the
  same endpoints and rules; for an index, the same kind
  and definition (below). A name-only
  change at the same endpoints and rules — a server
  renumbering `c2_ibfk_1` to `c2_ibfk_3` — is not a lost plus
  a gained relation: old-only and new-only constraints at one
  endpoint pair up (equal names first, then equal
  ON DELETE/ON UPDATE rule, then sorted name) and report one
  `foreign_keys_renamed` entry (`composite_foreign_keys_renamed`
  for composite) carrying both names; a rename alone still
  makes the schemas differ (`identical: false`, exit 1), and
  orphan counts are counted once for the paired constraint.
  A name change together with a rule change is one
  meta-changed entry naming both constraints, not an added
  plus a removed one; only constraints left unpaired are
  added/removed (two keys over the same columns old, one
  new: exactly one removed). Duplicate **unnamed**
  constraints over one endpoint are explicitly unsupported and
  refuse exit 2. A legacy/config FK with unknown name matches
  by endpoint and adopts the known schema name. Orphan counts
  are per constraint, so duplicate named FKs can each count
  the same orphan child.
- `extras` is `-` or comma tokens: `engine=<name>` (modelled,
  `engines_changed`; absent on one side is unknown, not a
  diff; Mask reads absent ENGINE as innodb) plus the
  unmodeled-presence tokens above. Unknown/duplicate tokens
  refuse as malformed.
- Type descriptors are canonicalised (integer display width
  dropped, `integer`→`int`, `bool`/`boolean`→`tinyint`,
  `numeric`/`dec`→`decimal`, `serial`→`bigint` unsigned
  not-null auto_increment, PK columns marked not-null) and
  carry length/scale, unsigned, not-null, collation (text
  types only), **enum/set members, AUTO_INCREMENT, and the
  DEFAULT**. Literal-bearing parts are SHA-256 fingerprints,
  never the literal. Defaults are normalised by column type so
  server-equal spellings do not false-diff: `DEFAULT '7'` =
  `DEFAULT 7` on varchar and int, `DEFAULT ('abc')` =
  `DEFAULT 'abc'`, `CURRENT_TIMESTAMP` =
  `CURRENT_TIMESTAMP()` = `CURRENT_TIMESTAMP(0)` = `now()`
  (fractional precision kept), text/blob/json `DEFAULT NULL`
  reads as no default (numeric `DEFAULT NULL` still differs
  from absent), BIT defaults `b'101'` = `X'05'` = `0b101` =
  `5`. Delta also folds hand-made/legacy descriptor spellings
  on ingest (non-text collation stripped, text-family
  `default=null` stripped, `default=bool:true/false` folded to
  numeric). Equal rows under a changed
  default/enum/set/auto_increment are a schema diff, and no
  schema literal reaches the output.
- `indexes` is `-` or `;`-separated hex index descriptors for
  UNIQUE / INDEX / FULLTEXT / SPATIAL indexes, inline and
  table-level (the PRIMARY KEY is the `pk` field, not
  repeated): kind, index name hex (or `-` unnamed), key parts
  (column hex, optional prefix length, `desc`; a functional
  part as `expr:sha256:...`), `using=<type>`, `invisible`,
  and other index options as `options=sha256:...`. Indexes
  diff as a multiset: reordering is not a change, adding a
  duplicate is. A name-only index change — same kind and
  definition (key parts, prefix, direction, `using`,
  visibility, options) under a new index name — pairs
  analogously as one `indexes_renamed` (`index_renamed`)
  entry with both names and both descriptors, in JSON and
  as a `schema_index_renamed` CSV row; it still makes the
  schemas differ (`identical: false`), and only unpaired
  indexes are added/removed. Inline `UNIQUE` and table-level
  unnamed `UNIQUE KEY` canonicalise alike. Only the KEY
  lines in another order is not a change at all: indexes
  diff as a multiset, so a KEY-order-only pair is
  identical, exit 0. When an index rename is the backing
  index of an FK constraint that was renamed — name only,
  or name plus a rule (for example ON DELETE
  `no_action` → `cascade`, reported as one
  `foreign_key_meta_changed` entry naming both
  constraints) — same table, the index old/new names
  equal the constraint old/new names, and the index key
  columns (plain parts, in order) equal the FK child
  columns, the `indexes_renamed` entry carries
  `follows_foreign_key: "<new constraint name>"` (JSON;
  `null` otherwise; CSV adds a
  `schema_index_renamed_follows_foreign_key` row with the
  new constraint name as metric). A server renumbering
  its FK and the FK's backing index together therefore
  reports exactly one `foreign_keys_renamed` (or, when
  the rule changed with the name, one meta-changed entry
  naming both constraints) plus one `indexes_renamed`
  marked as following it, not two unrelated changes; a
  name or column mismatch leaves
  `follows_foreign_key: null`. Composite FKs follow the
  same rule with their child column list.
- Value `kind` is `string`, `bytes`, `number`, `bool`, `null`,
  or `default` (see typed equality below).
- The `!receipt` is the final line and seals the stream:
  SHA-256 of every preceding byte exactly, the input dump's
  SHA-256, value-record count, schema-table count, and
  per-table row counts including empty tables. **Receipt
  verification scope is stream self-consistency only**
  (`receipt_verification` / `receipt_scope` in every report):
  `stream_sha256`, `records`, `tables`, and per-table `rows`
  are verified against the stream body; `input_sha256` is
  format-checked only, not verified against the dump; the
  receipt is not a signature — anyone can reseal a fabricated
  stream, and such a stream verifies. A stream cut on a row
  boundary, a corrupted byte, data after the receipt, a missing
  final newline, or a receipt that does not match the body
  refuses exit 2 as **incomplete** — never reported as
  deletions. (Skipped tables are exempt from the
  assembled-row count check; their receipt counts are reported
  and completeness says the rows were not matched.)
- `!drop` is emitted only for dropping a known empty table;
  Mask refuses a snapshot `DROP TABLE` of a table that already
  emitted rows. Drop-then-recreate of an empty table is
  representable.

## What it reports

Counts and schema names only — **never original values**.
JSON carries `identical`, `identical_modeled`,
`rows_identical` (true/false/null, above), `complete`,
`full_schema_unknown`, `stream_version` (max of the two),
`stream_versions`, `inputs_complete: true`, `strict`,
`receipt_verification`/`receipt_scope`, `parser_pin`,
`schema_scope`/`schema_modeled`/`schema_unmodeled`,
`unmodeled_presence`, `keys_compared_by: "bytes"`, the
value-equality statement, and both parser identifiers, plus:

- per table (sorted by db, table): `present_old`/`present_new`,
  `key_columns`, `key_source`, `skipped`, `skip_reason`,
  `unmodeled_old`/`unmodeled_new`,
  `unmodeled_unknown_old`/`unmodeled_unknown_new`,
  `engine_old`/`engine_new`, `column_order_old`/
  `column_order_new`, `added`, `deleted`, `changed`,
  `unchanged`, `rows_old`, `rows_new`, `changed_columns`;
- schema diff: `tables_added`, `tables_removed`,
  `columns_added`, `columns_removed`, `columns_changed`,
  `keys_changed`, `foreign_keys_added`/`foreign_keys_removed`,
  `composite_foreign_keys_added`/`composite_foreign_keys_removed`,
  `foreign_keys_renamed`/`composite_foreign_keys_renamed`
  (both constraint names, `constraint_old`/`constraint_new`),
  `column_order_changed`, `unmodeled_added`/`unmodeled_removed`,
  `engines_changed`, `foreign_key_meta_changed`,
  `composite_foreign_key_meta_changed` (also naming both
  constraints when the name changed with the rule),
  `indexes_added`/`indexes_removed`/`indexes_renamed`
  (both index names and descriptors, plus
  `follows_foreign_key` — the new constraint name when the
  index rename follows an FK rename (name only, or name
  plus a rule), else `null`);
- `skipped_tables` (db, table, reason, receipt rows,
  `row_counts_differ`, `note`) and `skipped_items` (db, name,
  reason, `present_old`, `present_new`); totals include both
  skipped counts;
- FK schema/`foreign_keys[]` entries carry `constraint`
  (the constraint name, or `null` when unnamed/unknown);
  `foreign_keys[]` and meta-changed entries also carry
  `constraint_old`/`constraint_new`;
- per single-column FK: `orphans_old`, `orphans_new`,
  `child_nonnull_old`, `child_nonnull_new`, `present_old`,
  `present_new`, `skipped`. A NULL child is not an orphan;
  duplicate orphan children count each; duplicate parent
  values are fine. Composite FKs are schema-diff descriptors
  only — never decomposed into per-column orphan checks;
- totals (orphans of skipped FKs excluded, zeroed).

CSV carries the same counts plus meta rows (including
`stream_version`, `strict`, and the two `ignored_*` rows) and
total rows for `identical_modeled`, `rows_identical` /
`rows_identical_unknown`, `complete`,
`full_schema_unknown`, `skipped_tables`, `skipped_items`,
per-table `skipped`, `schema_unmodeled_old`/
`schema_unmodeled_new`, `schema_column_order_changed`,
`schema_engine_changed`, `schema_fk_meta_changed`,
`schema_fk_renamed` (metric `old->new`),
`schema_index_renamed` (metric `old->new`),
`schema_index_renamed_follows_foreign_key` (metric = new
constraint name, only when the index rename follows an FK
rename, name-only or name-plus-rule), `skipped_table`,
`skipped_table_row_counts_differ`, and
`skipped_item`/`skipped_item_present_old`/
`skipped_item_present_new` rows. Composite FK schema changes
have actionable detail rows too —
`schema_composite_fk_added`, `schema_composite_fk_removed`,
`schema_composite_fk_renamed`, and
`schema_composite_fk_meta_changed` — with child/parent
columns joined by `+` (for example `x+y` → `a+b`) and the
constraint name as the metric when named (single-column FK
detail rows use the constraint name the same way), so a
composite-FK-only name or `ON DELETE` change is visible in
CSV, not just in the summary. CSV does not carry type/index
descriptor strings — JSON is authoritative for descriptors.

A matched row is `changed` when a column present in **both**
schemas differs — row comparison covers the columns common
to both schemas only. A column present in only one schema
is a schema diff, not a per-row change, but it still makes
`rows_identical: false` (the one-sentence rule above).

## Canonical typed values

Equality is typed and canonical, never textual and never float:

- numbers are exact decimals: `1.0 == 1.00 == 1e0 == 10e-1`,
  `-0 == 0`, `100 == 1e2`, big integers exact;
- **typed blob hex:** unsigned `0x..`/`0b..` and `X'..'`/`B'..'`
  literals are `bytes` with exact decoded bytes, leading zero
  bytes preserved. In a numeric column they compare as the
  exact integer (`0x64 == 100`, empty bytes `== 0`); in a
  blob/binary column they compare as exact bytes unified with
  strings (`0x64 == 'd' == X'64'`, but `0x64 != 0x0064`).
  Signed hex (`-0x64`) is an arithmetic `number`, not bytes;
- **BIT:** in a `bit` column, string/bytes/bool/number
  spellings unify as the integer (`b'101'` = `X'05'` = `0b101`
  = `5` = one-byte string `"\x05"`; `TRUE` = `1`). Outside BIT,
  string `'1'` stays distinct from number `1`;
- strings are exact bytes (binary-safe);
- `null != '' != 'NULL' != default`, all distinct;
- bool is distinct from number `1`/`0` and from string
  `'1'`/`'0'` outside BIT;
- **keys are compared by bytes**: under a `_ci` collation
  `'Bob'`→`'bob'` in a text key reports deleted+added. No
  collation semantics anywhere.

Delta compares two snapshots; it does **not** check Mask.
This is **typed-literal equality, not server-equivalent**
coercion: it compares the typed literals Mask emitted under
the canonical rules above, not every conversion a MySQL/
MariaDB server might apply when storing or comparing values.

## How it stays bounded

Value records are chunk-sorted to spill runs in a private 0700
work directory (0600 files — spill holds original values, so it
is as sensitive as the snapshots; removed on success and on
refusal; a killed run leaves the identifiable
`.blood-delta-<pid>-<nonce>.work` directory, never auto-deleted).
Runs are k-way merged to assemble rows by `(table, row)`, rows
are external-sorted again by `(table, canonical key)`, and the
two sorted row streams are merge-compared. FK child/parent
values are spilled and external-sorted the same way. Memory
scales with schema size (capped) and chunk/fan-in constants,
not snapshot size.

**Disk budget:** `--disk-budget BYTES` caps live spill. The
estimate is `4 * (old_stream_size + new_stream_size) + 16 MiB`
(short rows/short names spill binary records larger than their
stream lines and both sorters co-exist; crafted short-row pairs
peak around 2-3x combined input, the 1 GiB stress pair measured
0.64x). The default budget is the estimate. An explicit budget
is a **live cap only** — it is not refused preflight for
sitting below the estimate; a budget the actual peak fits
under runs, and a checkpoint past the budget refuses closed
with nothing on stdout. Success prints
`disk budget=... estimate=... peak_observed=...` to stderr.
Mask's `--snapshot` producer has no default budget at all
(short-row expansion is unbounded by input size; explicit
`--disk-budget` there is likewise a live cap).

Input value-line order does not matter; schema lines must
precede their table's values and a schema may not be redefined
after rows. JSON/CSV bytes are deterministic.

## Refusals (exit 2, closed)

Structural problems refuse rather than guess: v1 `--values` or
v2 stream; parser not pinned blood-mask/9 (header or receipt,
either side); missing/mismatched completion receipt; value for
a table/column not in the schema; malformed schema/extras/FK
meta; schema redefined after rows; dropped table carrying
rows; config naming a table in neither schema; duplicate
config declarations; `--db` multi-database side; duplicate or
conflicting db renaming; caps exceeded (below) at the
structural level (e.g. an input line over the line cap); disk
budget exceeded live; `--strict` with unmodeled/skipped/legacy
content. Odd-table data problems skip instead (above).

## Limits

- Unmodeled **contents** are unknown: two tables with CHECK
  constraints present on both sides report
  `identical_modeled` at best, never identical. Fingerprinted
  descriptors show that a default/enum/set/index-expression
  changed, not its literal. A column declared but never
  emitted is schema-present but value-unknown.
- Skipped-table rows are not matched; skipped-FK orphan counts
  are unknown (reported zero with `skipped: true`).
- Composite FKs are descriptor-diff only, no orphan check.
- Mask still refuses some producer shapes (e.g. `CREATE TABLE
  LIKE` / `AS SELECT`, routines/events, charsets other than
  the modelled set plus snapshot-skipped utf8mb3 and
  unmodelled latin1 collations, and
  dropping a table with rows in snapshot mode, and some
  real-dump conditional-comment trigger/view fragments);
  those dumps produce no stream rather than a partial one
  (for the trigger/view fragments, re-dump with
  `--skip-triggers` plus `--ignore-table=db.view_name` per
  view, above). Absent ENGINE
  reads as innodb; an FK constraint name is compared as
  spelled. View/trigger definitions, partitioning contents,
  and utf8mb3 / unmodelled-latin1-collation table contents
  are not compared (`latin1_swedish_ci` contents are).
- Caps: 8192 tables (held across the old+new+config
  union; 8193 refuse exit 2 naming the cap), 65536
  columns total (4096/table),
  4096 single-column FKs per snapshot and
  4096 composite FKs per snapshot (the FK cap is per
  snapshot, counted separately by kind — not across the
  old+new union: a renamed constraint is two descriptors
  before rename pairing, so the pre-pair union is bounded
  separately at 8192 schema descriptors per kind, plus at
  most 4096 config FKs — 12288 single-column descriptors
  held at most; up to 4096 renamed FKs per snapshot
  therefore compare as renames, and 4097 in either
  snapshot refuses exit 2 naming that snapshot; when both
  the snapshot cap and the union bound are reached, the
  refusal names the snapshot cap),
  1024 indexes/table, 32 key columns, 1024-byte names,
  8192-byte type descriptors, 64 KiB index descriptors,
  256 KiB canonical value, 384 KiB row record, 1 MiB config,
  8192-byte number text, |exponent| <= 1,000,000. It never
  truncates. An over-long **value** line no longer refuses
  merely for crossing the 600000-byte line cap: Delta drains
  the whole line, hashes every byte for receipt verification,
  marks that table `value_too_large` skipped, counts the good
  tables, and issues the report (exit 1). Every drained byte
  is hashed, so a corrupted byte past the former line cap
  with the original receipt refuses (empty stdout) even when
  a valid-looking good-table record follows the long line;
  with a correct receipt only the affected table is skipped
  and the good table is compared. A truncated drained
  line, a malformed overlong prefix, or an extra field still
  refuses, as do over-long control/schema lines.
- Speed/compact stream: **deferred in v11**
  (correctness first; no cheap win was adopted).
  No speed-gain claim is made from single runs: one timing,
  or two, on one machine does not show Delta got faster,
  and none is claimed here. Delta is not
  faster than a plain dump differ and does not claim to be:
  the v4 measurement on the same 6,000,000-row
  pair/machine/hour was a compare-step regression from 25 s
  (v3) to 30 s and 34 s (v4), whole pipeline 56 s against
  sql-splitter's 11 s on that pair, 25 MiB, 5.5 GB disk,
  exact, with the stream still about 6x the dump there and
  25x for short numbers. The strength on offer is schema
  detail, exact bytes, and few false changes.
  Table/column numbers instead of repeated hex names would
  help time/disk most; that rewrite is future work.
- `default` is its own value kind: two DEFAULTs compare equal,
  DEFAULT vs anything else differs; DEFAULT in a key skips the
  table, DEFAULT in an FK skips the FK.
- Row identity is `(table, row)` from the stream. A hand-made
  stream that reuses a row number for two rows with disjoint
  columns is read as one row.
- Schema names that are not valid UTF-8 are reported as
  `hex:<hex>` in JSON/CSV, never lossily replaced.
  Accented/non-ASCII UTF-8 names are reported whole in
  JSON and CSV (`é-mail`, `ü` stay distinct); before v11
  the JSON/CSV name writers copied byte by byte and
  dropped every non-ASCII byte (`é-mail` became
  `-mail`).

See `REPORT.md` for gate/stress/benchmark numbers and what was
not tested.

## License

MIT — see LICENSE.
