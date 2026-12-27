# blood-delta

Bounded-memory semantic comparison of two database snapshots, in
Blood 0.0.22. Local only; not published.

**Design decision:** the inputs are two blood-mask `--snapshot`
streams (v4; legacy v3 accepted as incomplete, parser pinned to
blood-mask/9), not raw dumps and not the older `--values` TSV or
v2 streams. That reuses Mask's verified dump parser; Delta does
only the semantic compare. Each stream is self-describing and
receipt-sealed, so an empty table, a dropped table, a schema
change, and a truncated stream are four different things.

## Use

```
export PATH=$HOME/.blood/toolchains/v0.0.22:$PATH
blood check && blood test && blood build -o delta
../blood-mask/mask --snapshot old.sql > old.snap   # stderr is stats
../blood-mask/mask --snapshot new.sql > new.snap
./delta old.snap new.snap                    # stable JSON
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
or incomplete (unmodeled schema presence, a skipped table/FK, or
a legacy v3 stream), **2** refusal/usage/incomplete input
(nothing on stdout). FK orphans are reported for both snapshots
but do not by themselves make two identical snapshots
"different" — identical snapshots with orphans exit 0.
Comparing a stream with itself (same path both sides) is
legitimate and reports identical, unless it carries unmodeled
presence or a skipped table, in which case it exits 1 with
`identical_modeled: true, complete: false`.

## Completeness: identical vs identical_modeled

Schema comparison is modeled, with **per-table unmodeled
presence**. The stream's `extras` field carries `engine=<name>`
plus presence tokens for CHECK constraints, generated columns,
column comments, ON UPDATE, table options, table comment, and
partitioning. Presence only: contents are not compared. Any
such table (either side), a skipped table/FK, or a legacy v3
stream (presence unknown) makes the report
`complete: false` and `full_schema_unknown: true` (the latter
only for unmodeled/unknown schema), `identical: false`, exit 1
— even when rows and modelled schema match
(`identical_modeled: true` states that verdict). A CHECK-only
change is therefore never an unqualified identical.
`--strict` refuses exit 2 instead of reporting, naming the
table and feature/reason. Presence added/removed between sides
is also a modelled diff (`schema.unmodeled_added/removed`).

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
row/value, or a malformed value — is **skipped**: good tables
are still counted, the skipped table's counts are zeroed and
its `rows_old`/`rows_new` are the receipt counts,
`skipped_tables` lists db/table/reason/rows,
`complete: false`, `identical: false`, never exit 0.
`--strict` refuses. A DEFAULT/missing FK child or parent value
skips only that FK (`foreign_keys[].skipped`, orphan counts
zeroed/unknown), not the table. Structural corruption still
refuses the whole run (below).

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
OLD, OLD=NEW, and combining with `--db` refuse.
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
  and actions are modelled (`foreign_key_meta_changed`;
  absent meta on one side is unknown, not a diff; Mask
  normalises absent/RESTRICT/NO ACTION alike).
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
  duplicate is. Inline `UNIQUE` and table-level unnamed
  `UNIQUE KEY` canonicalise alike.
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
JSON carries `identical`, `identical_modeled`, `complete`,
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
  `column_order_changed`, `unmodeled_added`/`unmodeled_removed`,
  `engines_changed`, `foreign_key_meta_changed`,
  `composite_foreign_key_meta_changed`,
  `indexes_added`/`indexes_removed`;
- `skipped_tables` (db, table, reason, receipt rows);
- per single-column FK: `orphans_old`, `orphans_new`,
  `child_nonnull_old`, `child_nonnull_new`, `present_old`,
  `present_new`, `skipped`. A NULL child is not an orphan;
  duplicate orphan children count each; duplicate parent
  values are fine. Composite FKs are schema-diff descriptors
  only — never decomposed into per-column orphan checks;
- totals (orphans of skipped FKs excluded, zeroed).

CSV carries the same counts plus meta rows (including
`stream_version`, `strict`) and total rows for
`identical_modeled`, `complete`, `full_schema_unknown`,
`skipped_tables`, per-table `skipped`, `schema_unmodeled_old`/
`schema_unmodeled_new`, `schema_column_order_changed`,
`schema_engine_changed`, `schema_fk_meta_changed`, and
`skipped_table` rows; it does not carry type/index descriptor
strings — JSON is authoritative for descriptors.

A matched row is `changed` when a column present in **both**
schemas differs. A column present in only one schema is a
schema diff, not a per-row change.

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
  LIKE` / `AS SELECT`, dropping a table with rows in snapshot
  mode); those dumps produce no stream rather than a partial
  one. Absent ENGINE reads as innodb; an FK constraint name is
  compared as spelled.
- Caps: 1024 tables, 65536 columns total (4096/table), 128 FKs,
  1024 indexes/table, 32 key columns, 1024-byte names,
  8192-byte type descriptors, 64 KiB index descriptors,
  256 KiB canonical value (over that, the table skips if the
  line fits the 600000-byte line cap; beyond the line cap the
  run refuses), 384 KiB row record, 1 MiB config, 8192-byte
  number text, |exponent| <= 1,000,000. It never truncates.
- `default` is its own value kind: two DEFAULTs compare equal,
  DEFAULT vs anything else differs; DEFAULT in a key skips the
  table, DEFAULT in an FK skips the FK.
- Row identity is `(table, row)` from the stream. A hand-made
  stream that reuses a row number for two rows with disjoint
  columns is read as one row.
- Schema names that are not valid UTF-8 are reported as
  `hex:<hex>` in JSON/CSV, never lossily replaced.

See `REPORT.md` for gate/stress/benchmark numbers and what was
not tested.
