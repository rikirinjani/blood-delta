# blood-delta

Bounded-memory semantic comparison of two database snapshots, in
Blood 0.0.22. Local only; not published.

**Design decision:** the inputs are two blood-mask `--snapshot`
streams (v3, parser pinned to blood-mask/9), not raw dumps and
not the older `--values` TSV or v2 streams.
That reuses Mask's verified dump parser; Delta does only the
semantic compare. Each stream is self-describing and
receipt-sealed, so an empty table, a dropped table, a schema
change, and a truncated stream are four different things — v1
could not tell the first three apart and could not detect the
fourth at all.

## Use

```
export PATH=$HOME/.blood/toolchains/v0.0.22:$PATH
blood check && blood test && blood build -o delta
../blood-mask/mask --snapshot old.sql > old.snap   # stderr is stats
../blood-mask/mask --snapshot new.sql > new.snap
./delta old.snap new.snap                    # stable JSON
./delta --csv old.snap new.snap              # stable CSV
./delta --config config.txt old.snap new.snap  # key/FK overrides
./delta --disk-budget BYTES old.snap new.snap
./delta --chunk-rows 1000 old.snap new.snap
./delta --work-dir /path/newdir old.snap new.snap
python3 gate.py            # synthetic gate + Python/SQLite oracles
python3 gate.py --stress   # ~1 GiB pair, peak RSS must be < 50 MiB
python3 bench6m.py         # 6M rows/table end-to-end benchmark
```

Exit codes: **0** identical, **1** differences, **2**
refusal/usage/incomplete input (nothing on stdout). FK orphans
are reported for both snapshots but do not by themselves make
two identical snapshots "different" — identical snapshots with
orphans exit 0. Comparing a stream with itself (same path both
sides) is legitimate and reports identical.

Keys come from the schema primary keys in the streams; no config
is needed for a normal dump. `--config` is an override only:
declare a key for a table with no PK, override the comparison
key when the PK itself changed, or add FK checks the schema does
not declare. A config key/FK naming a table present in neither
schema refuses (wrong config/stream pairing).

```
# config.txt  (full-line comments only)
key synthetic.order_items order_id,line_no
fk synthetic.orders.user_id synthetic.users.id
```

Name parts are bare (no dot/space/comma) or `` `backtick-quoted` ``
(`` `` `` is an escaped backtick).

`--chunk-rows N` (1..4,000,000, default 131072) caps records per
in-memory sort chunk in each phase; a 5 MiB byte cap also
applies, whichever hits first. Output bytes do not change.

## Stream format v3

```
!blood-delta-stream<TAB>3<TAB>blood-mask<TAB>9
!schema<TAB>db_hex<TAB>table_hex<TAB>cols<TAB>pk<TAB>fks<TAB>indexes
!drop<TAB>db_hex<TAB>table_hex
db_hex<TAB>table_hex<TAB>column_hex<TAB>row<TAB>kind<TAB>value_hex
!receipt<TAB>3<TAB>parser=blood-mask/9<TAB>input_sha256=...<TAB>stream_sha256=...<TAB>records=N<TAB>tables=T<TAB>rows=dbhex.tablehex:N,...
```

**Parser pin:** only `blood-mask/9` streams are accepted, in
both the header and the receipt, on both sides. A stream from
another parser or version (including v2) refuses exit 2: a
different parser may read literals or schema differently, and
diffing across parsers could invent or hide differences.
Re-produce both inputs with the pinned `mask --snapshot`.

- One `!schema` line per `CREATE TABLE`: `cols` is
  comma-separated `name_hex:type_descriptor_hex` in declaration
  order, `pk` is comma-separated column-name hex or `-`, `fks`
  is `-` or `;`-separated groups of comma-separated
  `child_hex>refdb_hex.reftable_hex.refcol_hex` pairs (a
  multi-pair group is one composite FK).
- Type descriptors are canonicalised (integer display width
  dropped, `integer`→`int`, `bool`/`boolean`→`tinyint`,
  `numeric`/`dec`→`decimal`, `serial`→`bigint` unsigned
  not-null auto_increment, PK columns marked not-null) and
  carry length/scale, unsigned, not-null, collation where
  declared, **enum/set members, AUTO_INCREMENT, and the
  DEFAULT**. Literal-bearing parts are SHA-256 fingerprints,
  never the literal: `enum members=2:sha256:...`,
  `default=string:sha256:...` / `default=bytes:sha256:...` /
  `default=expr:sha256:...`, while numeric defaults are exact
  canonical decimals (`7`, `7.0`, `+07e0` alike),
  `default=null` differs from no DEFAULT, and
  `default=bool:true/false` is distinct. So equal rows under a
  changed default/enum/set/auto_increment are a schema diff,
  not identical, and no schema literal reaches the output.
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
- Schema comparison is **modeled-only** and says so in every
  report (`schema_scope`, `schema_modeled`,
  `schema_unmodeled`): CHECK constraints, generated columns,
  column comments, ON UPDATE, FK names/actions, table
  options, and partitioning are not modelled, so `identical`
  means identical rows plus identical modelled schema.
- Value `kind` is `string`, `bytes`, `number`, `bool`, `null`,
  or `default` (see typed equality below).
- The `!receipt` is the final line and seals the stream:
  SHA-256 of every preceding byte exactly, the input dump's
  SHA-256, value-record count, schema-table count, and
  per-table row counts including empty tables. **Receipt
  verification scope is stream self-consistency only**
  (stated in every report as `receipt_verification` /
  `receipt_scope`): `stream_sha256`, `records`, `tables`, and
  per-table `rows` are verified against the stream body;
  `input_sha256` is format-checked only, not verified against
  the dump (Delta has no dump); and the receipt is not a
  signature or authenticity proof — anyone can reseal a
  fabricated stream, and such a stream verifies. Delta
  verifies the self-consistency parts before committing to a
  comparison. A stream cut on a row
  boundary, a corrupted byte, data after the receipt, a missing
  final newline, or a receipt that does not match the body
  refuses exit 2 as **incomplete** — it is never reported as
  deletions. Incomplete is not a diff.
- `!drop` is emitted only for dropping a known empty table;
  Mask refuses a snapshot `DROP TABLE` of a table that already
  emitted rows (the stream cannot represent that incarnation
  unambiguously). Drop-then-recreate of an empty table is
  representable.

## What it reports

Counts and schema names only — **never original values** (no key
values, no changed values, no DEFAULT/enum/set literals, in
stdout or stderr). JSON carries `identical`,
`stream_version: 3`, `inputs_complete: true`,
`receipt_verification`/`receipt_scope`, `parser_pin`,
`schema_scope`/`schema_modeled`/`schema_unmodeled`,
`keys_compared_by: "bytes"`, the value-equality statement, and
both parser identifiers, plus:

- per table (sorted by db, table): `present_old`/`present_new`
  (schema presence — an empty table is present with 0 rows, a
  dropped/absent table is not present), `key_columns`,
  `added`, `deleted`, `changed`, `unchanged`, `rows_old`,
  `rows_new`, and `changed_columns` (column name + number of
  matched rows where that column changed);
- schema diff: `tables_added`, `tables_removed`,
  `columns_added`, `columns_removed`, `columns_changed` (with
  `old_type`/`new_type` descriptors — `int`→`bigint` with equal
  rows is a schema change and makes the pair non-identical),
  `keys_changed` (PK change, reported even when a config
  override key is used for row comparison),
  `foreign_keys_added`/`foreign_keys_removed`,
  `composite_foreign_keys_added`/`composite_foreign_keys_removed`,
  and `indexes_added`/`indexes_removed` (index descriptors;
  a DEFAULT/enum/set/auto_increment change appears in
  `columns_changed` with fingerprinted old/new descriptors);
- per single-column FK (schema-declared and config-declared,
  merged and deduped; a schema FK whose parent table is absent
  from the dump is still checked, so non-null children count as
  orphans): `orphans_old`, `orphans_new`, `child_nonnull_old`,
  `child_nonnull_new`, `present_old`, `present_new`. A NULL
  child is not an orphan; duplicate orphan children count each;
  duplicate parent values are fine. Composite FKs are
  schema-diff descriptors only — never decomposed into
  per-column orphan checks, which would test a weaker condition;
- totals and `identical` (row diffs **and** all schema diffs
  above; FK orphans alone do not break identity).

CSV carries the same counts plus meta rows
(`inputs_complete=1`, `keys_compared_by_bytes=1`,
`stream_version=3`, `receipt_self_consistency_only=1`,
`parser_pinned_blood_mask_9=1`, `schema_modeled_only=1`) and
`schema_index_added`/`schema_index_removed` rows; it does not
carry type or index descriptor strings — JSON is
authoritative for descriptors.

A matched row is `changed` when a column present in **both**
schemas differs. A column present in only one schema is a schema
diff, not a per-row change. A column declared in the schema but
omitted from every INSERT is value-unknown; a row omitting a
column other rows carry refuses as partial/ambiguous.

## Canonical typed values

Equality is typed and canonical, never textual and never float:

- numbers are exact decimals: `1.0 == 1.00 == 1e0 == 10e-1`,
  `-0 == 0`, `100 == 1e2`, big integers exact;
- **typed blob hex:** unsigned `0x..`/`0b..` and `X'..'`/`B'..'`
  literals are `bytes` with exact decoded bytes, leading zero
  bytes preserved. In a numeric column they compare as the exact
  integer (`0x64 == 100`, empty bytes `== 0`); in a blob/binary
  column they compare as exact bytes unified with strings
  (`0x64 == 'd' == X'64'`, but `0x64 != 0x0064`). Signed hex
  (`-0x64`) is an arithmetic `number`, not bytes;
- strings are exact bytes (binary-safe, NUL/newline/tab
  included);
- `null != '' != 'NULL' != default`, all distinct;
- bool is distinct from number `1`/`0` and from string `'1'`/`'0'`,
  and string `'1'` is distinct from number `1` even in a numeric
  column — this is literal-kind plus blob-hex typing, not full
  server coercion;
- **keys are compared by bytes** (stated in the output): under a
  `_ci` collation `'Bob'`→`'bob'` in a text key reports
  deleted+added, not unchanged. No collation semantics anywhere;
  string equality is byte equality (`'a' != 'A' != 'a '`).

Delta compares two snapshots; it does **not** check Mask.
Comparing a masked dump against its original will ordinarily
report every masked cell changed — that is a different check,
not implemented here.

## How it stays bounded

Value records are chunk-sorted to spill runs in a private 0700
work directory (0600 files — spill holds original values, so it
is as sensitive as the snapshots; removed on success and on
refusal; a killed run leaves the identifiable
`.blood-delta-<pid>-<nonce>.work` directory, never auto-deleted).
Runs are k-way merged (heap, fan-in 24, intermediate merge passes
past that) to assemble rows by `(table, row)`, rows are
external-sorted again by `(table, canonical key)`, and the two
sorted row streams are merge-compared. FK child/parent values are
spilled and external-sorted the same way. Both streams are
ingested and receipt-verified and both schemas known before any
assembly commits. Memory scales with schema size (capped) and
chunk/fan-in constants, not snapshot size.

**Disk budget:** `--disk-budget BYTES` caps live spill. The
preflight estimate is `old_stream_size + new_stream_size +
16 MiB`, checked before the work directory is created; the
default budget is the estimate, and an explicit budget below the
estimate refuses naming both. Live spill is accounted at sorter
flush, merge-output flush, and FK writer flush, and subtracted on
spill deletion; a checkpoint past the budget refuses closed
naming live/budget. Success prints
`disk budget=... estimate=... peak_observed=...` to stderr (not
JSON, so JSON stays deterministic across chunk sizes). Measured
peak spill was 0.64x total input on the 1 GiB stress pair and
0.61x on the 6M-row bench, inside the estimate; an adversarial
many-FK shape could exceed it and would refuse at a checkpoint
rather than fill the disk.

Input value-line order does not matter (row identity is
`(table, row)`); schema lines must precede their table's values
and a schema may not be redefined after rows. JSON/CSV bytes are
deterministic.

## Refusals (exit 2, closed)

Anything ambiguous or incomplete refuses rather than guessing:
v1 `--values` or v2 stream; a stream whose parser is not the
pinned blood-mask/9 (header or receipt, either side);
missing/mismatched completion receipt
(truncation, corruption, wrong pairing, data after receipt);
value for a table/column not in the schema; schema redefined
after rows; dropped table carrying rows; table with no PK and no
config key (even if empty); PK changed and the effective key
column missing from one schema (declare a config override);
config naming a table in neither schema; duplicate column in a
row; partial row; missing key column; NULL/DEFAULT key;
duplicate key; DEFAULT FK child/parent; malformed
config/stream/number/bool; caps exceeded (below); disk budget
below estimate or exceeded live.

## Limits

- Schema comparison is modeled-only (above): CHECK
  constraints, generated columns, comments, ON UPDATE, FK
  names/actions, table options, and partitioning can differ
  under an `identical` verdict; the report lists them as
  unmodeled. Fingerprinted descriptors show that a
  default/enum/set/index-expression changed, not its literal.
  A column declared but never emitted is schema-present but
  value-unknown.
- Composite FKs are descriptor-diff only, no orphan check.
- Caps: 1024 tables, 65536 columns total (4096/table), 128 FKs,
  1024 indexes/table, 32 key columns, 1024-byte names,
  8192-byte type descriptors, 64 KiB index descriptors,
  256 KiB canonical value,
  384 KiB row record, 600000-byte input line, 1 MiB config,
  8192-byte number text, |exponent| <= 1,000,000. Beyond a cap
  the run refuses; it never truncates. A dump with a >256 KiB
  literal (Mask allows 16 MiB) refuses here.
- `default` is its own value kind: two DEFAULTs compare equal,
  DEFAULT vs anything else differs, and DEFAULT in a key or FK
  refuses (the real value is unknown).
- Row identity is `(table, row)` from the stream. Mask emits
  unique per-table row numbers; a hand-made stream that reuses a
  row number for two rows with disjoint columns is read as one
  row (indistinguishable from shuffled lines of a single row).
- Schema names that are not valid UTF-8 are reported as
  `hex:<hex>` in JSON/CSV, never lossily replaced.

See `REPORT.md` for gate/stress/benchmark numbers and what was
not tested.
