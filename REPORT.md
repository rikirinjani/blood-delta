# blood-delta v1 — report

Blood 0.0.22 (`PATH=$HOME/.blood/toolchains/v0.0.22:$PATH`).
Files: `main.blood` (2500 lines),
`package.blood`, `delta` (built binary), `gate.py`, `README.md`,
this report.

## Design decision

Inputs are two blood-mask `--values` TSV streams
(`db_hex table_hex column_hex row kind value_hex`) plus a config
declaring per-table key columns and FKs
(`key db.table col1,col2`, `fk db.child.col db.parent.col`).
Mask's verified dump parser is reused; Delta does semantic
compare only. Canonical typed values (exact-decimal numbers,
exact string bytes, null/empty/'NULL'/default distinct, bool
distinct), external sort (chunk → spill runs in a private 0700
work dir, 0600 files, heap k-way merge fan-in 24 with
intermediate passes), merge-compare, FK orphan counts via sorted
child/parent value streams. Output is counts + schema names
only, never values. Exit 0 identical / 1 differences / 2 refusal.

## Verification (all run 2026-12-27)

- `blood check` ok; `blood test` 2/2 (canonical numbers incl.
  hex/bin/exponent/bigint/-0/malformed; bytes/UTF-8).
  `blood lint`: 38 advice/warning items, mostly needless-clone
  advice plus `canon_str` unwired-export (test helper); no
  soundness errors. Not lint-clean.
- `python3 gate.py` PASS:
  - Synthetic pair (users/orders/composite-key order_items/
    added audit/removed old_table, schema column add+remove,
    FK orphans both snapshots) matches an **independent Python
    oracle** that recomputes the entire JSON report from the
    TSVs, and hard-coded known totals
    (added 6, deleted 6, changed 7, unchanged 5, rows 18/18,
    orphans 1→3; users changed_columns note=4, misc=2,
    active/data/name=1 — NULL→'', ''→'NULL', 'NULL'→NULL,
    default→null, bool→number, string→number, binary change
    counted; 1.0→1.00, -0→0, 1e2→100, 0x10→16 not counted).
  - **SQLite cross-check** of users/orders key-set diffs and
    orders FK orphans from the raw TSVs.
  - Shuffled lines (seeded) with `--chunk-rows 3` and `1`:
    byte-identical JSON to the unshuffled default run.
  - CSV totals/changed-column/FK rows; identical pair exit 0
    (orphans still reported); empty/empty and empty→old;
    `--work-dir` removed on success, pre-existing refused+kept,
    no `.blood-delta-*` leftovers after any run.
  - 18 refusals, each exit 2 with empty stdout: duplicate key,
    duplicate column, missing column, undeclared table, missing
    key column, null key, default key, default FK child,
    missing FK column, malformed line, bad number, bad bool,
    blank line, duplicate key declaration, FK to undeclared
    table, unknown directive, duplicate FK, empty config;
    plus `--chunk-rows 0` usage and oversized (300000-byte)
    string value.
  - Extra: self-FK orphans, duplicate parent values, duplicate
    orphan children counted each, binary value with
    newline/tab/NUL/0xFF, non-UTF8 column name reported
    `hex:ff`, CRLF + uppercase hex + no trailing newline giving
    identical output, backtick-quoted config names with
    spaces/dots, number pairs (0x/0b/.5/1e100/bigint/-0/+7
    equal; bigint+1, 1.0000001 vs 1, -5 vs 5 changed).
  - blood-mask integration: real `mask --values` output for two
    small dumps compared end-to-end, matching the oracle.
  - Secret marker strings planted in values asserted absent
    from stdout and stderr in every gate run.
- `python3 gate.py --stress` PASS (large files generated under
  the project dir, cleaned afterwards):
  - Input pair 1,120,822,400 bytes total (1.044 GiB;
    old 560,403,524 + new 560,418,876), 100k users + 1.55M
    events per snapshot, rows in deterministic permuted order,
    column order rotated, FK events→users.
  - Known-by-construction totals matched exactly: added 7750,
    deleted 7750, changed 15500, unchanged 1,626,750,
    rows 1,650,000/1,650,000, orphans 15→0.
  - **Peak RSS 17.2 MiB** (17,564 KiB, isolated child via fresh
    Python `resource.getrusage(RUSAGE_CHILDREN)`), under the
    50 MiB gate; wall 26.7 s for the delta run (generation
    14.1 s, excluded). An earlier fan-in-48 build measured
    23.4 MiB / 23.2 s; fan-in was cut to 24 to bound worst-case
    merge buffers with maximum-size records, trading wall time.

## Honest limits / not tested

- Empty tables/columns are invisible in `--values` (schema is
  observed from rows); "table added" really means "has rows in
  new, none in old". No DDL comparison. See README.
- Single-column FKs only; composite FKs are not supported and
  must not be decomposed into per-column lines.
- Byte equality for strings; no collation semantics (not carried
  by `--values`).
- Caps refuse rather than truncate: value 256 KiB, row record
  384 KiB, schema 1024 tables / 65536 columns / 64 FKs, etc.
  A dump with a >256 KiB literal (Mask allows 16 MiB) refuses.
- No disk-budget enforcement: spill is roughly up to ~1x input
  size on the work-dir filesystem; a full disk surfaces as a
  spill write refusal, untested on a genuinely full disk.
- RSS gate is one synthetic shape (4-column events, ~40-byte
  payloads). Worst-case memory with maximum-size records across
  many runs is bounded by construction (chunk byte cap, fan-in
  24, record cap) but was not measured at that extreme; nor was
  a many-table/many-FK schema at the caps.
- Stress oracle is by-construction counts, not a second full
  implementation over the 1 GiB pair (the Python/SQLite oracles
  run on the small gate pair).
- Killed-run work-dir leftovers, concurrent runs in one cwd
  (unique pid+nonce names), and non-Linux platforms untested.
- Experimental local tool; spill files hold original values
  (0700 dir / 0600 files, removed on success/refusal, no
  secure-erasure claim).

---

# blood-delta v2 — report (2026-12-27)

On the Mask v9 parser.
`main.blood` 3623 lines, `gate.py` 1568, `bench6m.py` new.
Mask gained a `--snapshot` producer mode (its REPORT has the
producer-side note); Delta now requires v2 snapshot streams and
refuses v1 `--values` streams. Package version unchanged
(0.1.0); stream parser identifier is `blood-mask/9` by version.

### Rationale

All of the schema/typed-blob/key points and the
receipt/truncation/disk points were taken:

1. **Schema lines.** One `!schema` line per
   `CREATE TABLE` (columns, canonicalised type descriptors,
   PK, FK groups incl. composite). Keys/FKs default from
   schema; `--config` is override only. Empty vs dropped is
   `present_old/new` schema presence: 3 rows → 0 rows with the
   table still created reports 3 deleted + present; dropped
   reports removed; `int`→`bigint` with equal rows reports a
   schema change and non-identical. Gate-tested each.
2. **Typed blob hex.** Unsigned `0x`/`0b` and `X''`/`B''`
   are `bytes` with leading zero bytes preserved; numeric
   column → exact integer (`0x64 == 100`), blob column → exact
   bytes (`0x64 == 'd' != 0x0064`). Signed hex stays `number`.
   Gate + Mask-integration tested.
3. **Keys by bytes.** Stated in JSON
   (`keys_compared_by: "bytes"`) and CSV meta; `'Bob'`→`'bob'`
   text-key gate case reports deleted+added.
4. **Masked-vs-original.** Not added; README and this
   report state Delta does not check Mask.
5. **Completion receipt / truncation.** Final-line
   receipt seals exact preceding bytes (SHA-256), parser,
   input-dump SHA-256, record/table/per-table-row counts
   (empty tables included). Both streams are ingested and
   verified before assembly commits. Cut receipt, cut after
   schema, corrupted byte (digest mismatch), count/parser
   mismatches, data after receipt, truncated final line, v1
   stream: all exit 2, empty stdout, no report. Same path both
   sides is allowed and reports identical (judged legitimate,
   gate-tested) rather than treated as incomplete.
6. **Disk budget.** `--disk-budget`, preflight estimate
   (both stream sizes + 16 MiB) before creating anything,
   live spill accounting with checkpoint refusal, stderr
   `peak_observed`. Gate: below-estimate refuses, at-estimate
   passes, peak reported within budget.

## Verification (2026-12-27)

- `blood check` ok; `blood test` 2/2; `blood lint` 50
  advice/warning items (needless-clone advice; not lint-clean,
  no soundness errors). Mask: check ok, test 23/23, gate2
  55/55, gate3 30/30, gate4 21/21, gate8 17/17, gate9 35/35
  rerun after the snapshot producer change.
- `python3 gate.py` **GATE PASS**: main scenario vs independent
  Python oracle (now schema/receipt/typed-bytes aware) with
  v1's known totals unchanged (added 6, deleted 6, changed 7,
  unchanged 5, rows 18/18, orphans 1→3); no-config schema-key
  run byte-identical to config run; shuffled values re-sealed
  at chunk-rows 3/1 deterministic; CSV; identical same-path;
  empty/empty and empty→old; work-dir lifecycle; SQLite
  cross-check; refusal suite incl. the truncation/receipt
  cases above; v2 cases (empty vs dropped, int→bigint, typed
  blob hex, Bob/bob, PK change + config override, composite
  FK descriptor with no per-column orphan decomposition,
  no-PK refusal + config rescue, disk budget); extra
  (self-FK, duplicate parent/orphan, binary, `hex:ff` column,
  CRLF + uppercase hex re-sealed over CRLF bytes, oversized
  value); number pairs; backtick config names; Mask
  `--snapshot` integration (no config, empty table, blob hex,
  FK orphan, truncated Mask stream refused). Secret markers
  asserted absent from stdout/stderr; no work-dir leftovers.
  One real bug found by the gate and fixed: data after the
  receipt updated a finished SHA-256 and trapped (exit 101,
  work dir left); now refuses cleanly exit 2.
- `python3 gate.py --stress` **PASS**: sealed-stream pair
  1,120,823,716 bytes (1.044 GiB), 1.65M rows/snapshot, exact
  totals (added/deleted 7750, changed 15500, unchanged
  1,626,750, orphans 15→0), **peak RSS 24.2 MiB** (<50 MiB;
  v1 was 17.2 — both sorters/schemas now co-exist), wall
  24.7 s, peak spill 716,976,283 bytes = 0.64x total input
  vs estimate 1,137,600,932. Files cleaned.
- `python3 bench6m.py` (Delta side): one table,
  6,000,000 rows/snapshot (past sql-splitter's stated
  5M/table tracking cap), dumps 393.7 MB each, known changes
  (delete 30,000, change 60,000, add 30,000). Mask
  `--snapshot`: 27.7 s + 29.0 s, RSS 11.2 MiB, streams
  2,126.7 MB each (5.4x dump — hex-expanded value lines; the
  first run refused on Mask's old 4x mode-2 disk estimate,
  recalibrated to 6x + 16 MiB with live enforcement kept).
  Delta compare: **66.8 s, peak RSS 24.9 MiB, counts exact**
  (added/deleted 30,000, changed 60,000, unchanged 5,910,000),
  peak spill 2,600,609,913 = 0.61x total stream input vs
  estimate 4,270,167,806. End-to-end pipeline 123.5 s.
  **sql-splitter itself was NOT run**: binary not installed,
  no cargo/rustc on this machine, and obtaining it means a
  third-party download/installer, which was not approved.
  So no head-to-head time/memory claim is made; what is shown
  is exact counts at 6M rows/table in 24.9 MiB, where the external run
  read sql-splitter's default as marking results truncated
  above 5M rows/table. `bench6m.py` runs sql-splitter diff on
  the same dumps if a binary is on PATH / `$SQL_SPLITTER`.

## Honest limits / not tested (v2)

- Schema descriptors omit defaults, non-PK indexes, enum/set
  members, auto_increment. Declared-but-never-emitted columns
  are value-unknown. Composite FKs: descriptor diff only.
- Literal-kind typing, not full server coercion: string `'1'`
  != number `1` in a numeric column, bool != 1/0, decimal
  literal in a blob is not converted to text bytes.
- Receipt input-dump digest is format-checked only (Delta has
  no dump to verify against); it is for pairing/audit.
- Mask refuses snapshot `DROP TABLE` of a table with emitted
  rows; drop-then-recreate is representable only when empty.
- Disk estimate is a heuristic: measured peak 0.61–0.64x
  input on stress/bench shapes; adversarial many-FK spill
  could exceed the estimate and refuses at a checkpoint
  (closed, but a refusal). Not tested on a genuinely full
  disk; killed-run leftovers and non-Linux untested.
- sql-splitter head-to-head not run (above). No real
  MariaDB/MySQL server load; synthetic only.
- Caps unchanged except FKs 64→128. RSS shapes measured:
  stress + 6M bench only; cap-extreme schema unmeasured.

---

# blood-delta v3 — report (2026-12-27)

`main.blood`
3810 lines, `gate.py` 1961. Mask's snapshot producer changed
only in its snapshot schema part (schema-line descriptors,
stream/receipt version); parser identifier stays
`blood-mask/9`. Stream format is now v3; v2 streams refuse.

### Rationale

1. **Schema descriptors (DEFAULT/UNIQUE/index/enum/set/
   auto_increment).** Implemented, not just flagged. Column
   descriptors now carry enum/set members, AUTO_INCREMENT
   (serial canonicalised to bigint unsigned not-null
   auto_increment) and the DEFAULT; a new `indexes` schema
   field carries UNIQUE/INDEX/FULLTEXT/SPATIAL descriptors
   (inline and table-level; name, key parts with prefix/
   direction, USING, visibility; PK stays the `pk` field).
   Literal-bearing parts (enum/set members, string/bytes/
   expression defaults, functional index parts, other index
   options) are SHA-256 fingerprints of the decoded/
   normalised form, so no schema literal reaches stdout/
   stderr (the never-values rule) while a change still diffs.
   Numeric defaults are exact canonical decimals (7 == 7.0 ==
   +07e0); DEFAULT NULL differs from absent. Indexes diff as
   a multiset (reorder identical, duplicate diffs); inline
   UNIQUE == unnamed table UNIQUE KEY. Remaining unmodelled
   schema (CHECK, generated, comments, ON UPDATE, FK
   names/actions, table options, partitioning) is stated in
   every report: `schema_scope: "modeled_only"` with
   `schema_modeled`/`schema_unmodeled` lists (CSV meta
   `schema_modeled_only=1`), so `identical` means identical
   rows + identical modelled schema.
2. **Equal-rows constraint tests.** Gate `v3_cases` (synthetic
   descriptors) plus Mask-integration cases (real
   `mask --snapshot` production, one DDL change at a time,
   rows byte-equal): DEFAULT added/changed, enum members,
   set members, auto_increment removed, UNIQUE removed,
   index columns/prefix/functional-expression/options/
   visibility changed, expression DEFAULT changed — each
   exit 1, `identical: false`, zero row diffs, oracle-equal.
   Canonical non-diffs gate-tested identical: numeric-default
   spelling, inline vs table UNIQUE, serial vs explicit
   equivalent, index reorder. Secret DEFAULT/enum/set
   literals are asserted absent from stdout/stderr.
3. **Receipt verification scope.** Stated in JSON
   (`receipt_verification: "stream_self_consistency_only"`,
   `receipt_scope` text) and CSV meta: stream_sha256/
   records/tables/per-table rows are verified against the
   body; `input_sha256` is format-checked only, not verified
   against the dump; the receipt is not a signature or
   authenticity proof. Gate-tested both ways: a re-sealed
   stream with a different valid-hex input digest verifies
   (scope limit, now explicit), a malformed input digest
   refuses.
4. **Parser pin.** Only `blood-mask/9` is accepted, header
   and receipt, both sides; v2 streams and other parsers/
   versions (other/1, blood-mask/8, blood-mask/10 gate cases,
   each re-sealed with a valid receipt for its body) refuse
   exit 2 with no stdout. `parser_pin` is in the JSON report
   (CSV meta `parser_pinned_blood_mask_9=1`).

## Verification (2026-12-27)

- Delta: `blood check` ok; `blood test` 2/2; `blood lint` 55
  advice/warning items (needless-clone etc.; not lint-clean,
  no soundness errors).
- `python3 gate.py` **GATE PASS**: all v2 cases on v3
  streams vs the independent Python oracle (now index- and
  scope-aware), plus the v3 constraint/parser-pin/receipt-
  scope cases above and Mask constraint integration.
- `python3 gate.py --stress` **PASS**: sealed v3 pair
  1,120,823,724 bytes (1.044 GiB), exact totals (added/
  deleted 7750, changed 15500, unchanged 1,626,750, orphans
  15→0), **peak RSS 25.2 MiB** (<50 MiB), wall 27.7 s, peak
  spill 716,976,283 bytes. Files cleaned.
- Mask (snapshot producer change only): `blood check` ok,
  `blood test` 24/24, gate2 55/55, gate3 30/30, gate4 21/21,
  gate8 17/17 rerun. gate9 34/35 at rerun time: the one
  failure is a README wording check ("non-ASCII case is not
  folded") in Mask README text, not snapshot code. Manual probes
  (not in gate): functional-index/options/USING/visibility
  changes diff, DEFAULT after CHECK captured, CHECK and
  ON UPDATE changes report identical under the stated
  modeled-only scope.

## Honest limits / not tested (v3)

- Modeled-only schema (above): CHECK/generated/comments/
  ON UPDATE/FK names+actions/table options/partitioning are
  invisible to the diff; the report says so, it does not
  detect them.
- Fingerprints hide literals by design: the report shows a
  default/enum/set changed, not from/to what. Enum/set member
  spelling is exact (trailing spaces, member order count);
  an unnamed index vs the same index with its server-assigned
  name spelled out diffs.
- Parser pin is exact: a future Mask parser version must
  move the pin and the stream version together, and old
  streams must be re-produced; there is no cross-version
  comparison.
- Receipt scope unchanged in mechanism, now explicit:
  self-consistency only, no authenticity.
- No real MariaDB/MySQL server load; synthetic
  DDL through Mask's parser only. Caps: 1024 indexes/table,
  8192-byte type descriptors, 64 KiB index descriptors added.

## v4

Fix by fix. Unmodeled presence: taken
in full. Stream v4 schema line gains an `extras` field:
`engine=<name>` (modelled) plus per-table presence tokens
(check_constraints, generated_columns, column_comments,
on_update, table_options, table_comment, partitioning).
Any presence, a skipped table/FK, or a legacy v3 stream
(presence unknown; v3 accepted, mixed pairs too) makes
`complete=false`, `identical=false`, exit 1, with
`identical_modeled` stating the modelled verdict and
`full_schema_unknown=true` for unmodeled/unknown schema.
CHECK present on both sides with different contents and
equal rows is modelled-identical only, never unqualified.
`--strict` refuses exit 2 naming table/feature/reason.
Presence added/removed is a modelled diff. Engine and FK
constraint name/actions are modelled instead of flagged
(FK groups carry `hex(name|on_delete|on_update|match)#`;
absent/RESTRICT/NO ACTION normalised alike; absent engine
reads innodb in Mask, unknown in a hand-made stream), so
ordinary ENGINE/FK syntax does not make every table
incomplete.

Disk: (1) Mask `--snapshot` has no default budget
(budget=0; advisory estimate 24x input + 16 MiB; explicit
`--disk-budget` is a live cap, no preflight refusal below
estimate) -- the 200k short-row long-name snapshot that
refused at 26.9 MB under 6x+16MiB now passes (gate peak
44,467,372, estimate 57,315,376; explicit cap above peak
passes, tiny cap refuses with no stdout). Delta estimate is
now 4x combined input + 16 MiB, explicit budget likewise a
live cap only. (2) `--db NAME` + db map in both: Mask
`--db` aliases `--database`, `--db-map OLD=NEW` renames
--values/--snapshot output (refuses in other modes); Delta
`--db-map OLD=NEW` / config `db OLD=NEW` renames the old
snapshot (schema/FK/drop/receipt/values, config names
post-map), `--db NAME` canonicalises a single-db pair.
(3) UNIQUE NOT NULL key fallback (config > PK > unique
fallback > empty/one-sided by receipt > skip); nullable or
prefix unique does not qualify. (4) Odd tables skip
(no_key, duplicate_key, null_or_default_key,
missing_key_column, partial_row, duplicate_column,
row_too_large, bad_value, value_too_large): good tables
counted, complete=false, never exit 0, strict refuses;
DEFAULT/missing FK value skips only that FK. (5) False
schema normalised: non-text collation not carried/folded,
default quote/paren spellings folded by column type,
CURRENT_TIMESTAMP family unified (fsp kept), text/blob/json
DEFAULT NULL = absent (numeric still differs), column
order compared (common-column relative order), BIT
hex/string/bool/number spellings equal.

Mask producer changes were essential (extras/FK meta/
default normalisation cannot be recovered Delta-side from
fingerprints) and kept to snapshot/CLI/disk sections of
blood-mask/main.blood, gate11 snapshot checks, README
snapshot section, and a REPORT note. Mask v12 was being
edited in parallel in the same tree: its agent added `move`
to the new db-map parameters / fixed test-call arity in this
plumbing and recorded gate11's then-v3 expectation as a
concurrent-work failure; gate11 now checks v4 (40/40).
Coordinate before merging either tree.

Verification (2026-12-27, Blood 0.0.22):
- delta: blood check ok; blood test 2/2; build ok.
- delta gate.py: GATE PASS, 121 ok lines (main scenario ==
  independent oracle with known totals, shuffled/chunked,
  CSV, identical/empty, refusals, truncation/parser pin,
  v3 constraint diffs, extra, number pairs, backtick names,
  new v4 synthetic cases, Mask integration, new Mask-v4
  cases incl. short-row disk). Oracle recomputes the full
  v4 report (completeness, key source, skips by no_key,
  extras/engine/FK meta, column order, BIT, db renaming).
- delta gate.py --stress: PASS, 1,120,823,780-byte pair,
  wall 23.63 s, peak RSS 25.2 MiB (<50), peak spill
  716,976,283 (0.64x combined; estimate 4,500,072,336),
  totals exact, files cleaned.
- mask: blood check ok; blood test 25/25; gate11 40/40.
  Other Mask gates not rerun here.

Honest limits / not tested (v4):
- Unmodeled contents are not compared: presence both sides
  caps the verdict at identical_modeled. Skipped-table rows
  are unmatched; skipped-FK orphans unknown (zeroed).
- Mask producer still refuses CREATE TABLE LIKE / AS SELECT
  and dropping a table with rows in snapshot mode; no
  stream rather than a partial one. Absent ENGINE = innodb
  is an assumption; FK constraint name compared as spelled;
  enum/set numeric defaults keep index semantics (not folded
  to string).
- A value over the 256 KiB cap skips its table only if the
  line fits the 600000-byte line cap; beyond that the run
  refuses structurally. Disk estimates remain heuristics;
  explicit caps are enforced live, closed.
- No real MariaDB/MySQL server load; synthetic DDL through
  Mask's parser only, as before. bench6m not rerun in v4.

## v5

`main.blood` 5633 lines,
`gate.py` 3829. The stream remains v4 (parser pin
`blood-mask/9`); v5 adds the `!skip` line and the
`unsupported_charset` extras token. Mask producer changes were
necessary and are listed below.

### Rationale

1. **Change.** `identical_modeled=false` whenever any table or
   named item was skipped, JSON and CSV, even when receipt row
   counts match or the same stream is compared with itself:
   skipped contents were not compared, so identity is not
   proven. Unmodeled presence alone can still leave
   `identical_modeled=true`. Each `skipped_tables` entry now
   carries `row_counts_differ`; when true its note says
   `receipt row counts differ: rows provably differ, contents
   not compared`. CSV carries `skipped_table_row_counts_differ`.
   Gate: equal `g(id pk)` plus no-key `log(m varchar(20))`
   2 vs 5 rows, and a differing `value_too_large` skip.
2. **Change.** An over-long value line is drained whole, every
   byte hashed for receipt verification, that table skipped
   `value_too_large`, good tables counted, report issued
   (exit 1) — including the 310,000-byte value that previously
   refused at the 600000-byte line cap, and a 5,000,000-byte
   synthetic value. Truncated drained lines and extra fields
   still refuse; over-long control/schema lines still refuse.
   Snapshot skip, named, `complete=false`, good table counted,
   exit 1, for: plain and mysqldump conditional-comment views,
   plain/`DEFINER`/`DELIMITER`-wrapped triggers (Mask emits
   `!skip ... view|trigger`, no definition/body literal),
   utf8mb3 and unmodelled-latin1-collation tables/columns
   (Mask emits
   `unsupported_charset`, Delta skips the table), and plain
   plus MySQL conditional-comment partitioning (unmodeled
   presence). Snapshot-only: Mask mask/values modes still
   refuse views/triggers/DELIMITER/utf8mb3 and unmodelled
   latin1 collations (`latin1_swedish_ci` is modelled); other
   charsets, routines, and events still refuse in snapshot
   mode.
3. **Change.** A `--db-map OLD=NEW` or config `db OLD=NEW`
   whose OLD name is in neither snapshot refuses exit 2.
4. **Change.** The changed `AUTO_INCREMENT` counter and a
   changed table default collation on a table without text
   columns remain ignored by choice, and every report names
   them: JSON `schema_ignored` =
   `["auto_increment_counter",
   "table_default_collation_without_text_columns"]`, plus CSV
   `ignored_*` meta rows. Mask-integration gate: counter
   100→200 and default collation change on an int-only table
   exit 0 identical with both named.
5. **Explicitly deferred.** No compact-stream rewrite
   and no cheap speed win; correctness first. The numbers
   stand as the record:
   compare step 25 s (v3) → 30 s and 34 s (v4) on the same
   6,000,000-row pair/machine/hour, whole pipeline 56 s,
   25 MiB, 5.5 GB disk, exact; stream about 6x the dump there
   and 25x for short numbers. Table/column numbers instead of
   repeated hex names would help time/disk most.
   `bench6m.py` was not rerun in v5.

6. **Change.** Composite FK schema changes now have CSV detail
   rows (`schema_composite_fk_added` / `_removed` /
   `_meta_changed`), not just summary counts, with child and
   parent columns joined by `+` (`x+y` → `a+b`) and the
   constraint name as metric when named; single-column FK
   detail rows use the constraint name the same way. Gate:
   parent `pk(a,b)`, child `fk(x,y)->parent(a,b)`, identical
   rows; `ON DELETE RESTRICT→CASCADE` and add/drop each exit
   1 / `identical=false` with JSON and CSV naming the same
   change, and no planted value leaked. Also covered through
   real Mask DDL.
7. **Taken by keying FK identity by endpoint + constraint
   name** (single-column and composite), rather than declaring
   duplicate named constraints unsupported. Two named
   constraints over identical endpoint columns are two FKs;
   renaming one is added+removed; an action change under the
   same name is meta-changed for that constraint only; JSON
   carries `constraint` (name or `null`); orphan counts are
   per constraint (duplicate named FKs with one orphan child
   report total orphans 2). Gate includes server-shaped DDL
   (`CONSTRAINT fk_a ...`, `CONSTRAINT fk_b ...` over the
   same `pid -> p(id)`), identical pair exit 0, drop/change
   one named. Duplicate **unnamed** constraints over one
   endpoint are explicitly unsupported and refuse exit 2
   saying they must be named. Legacy/config FKs with unknown
   name match by endpoint and adopt the known schema name.

Typed-literal wording kept: equality is typed-literal
canonical equality, **not server-equivalent** coercion.

### Verification (2026-12-27, Blood 0.0.22)

- Delta: `blood check` ok; `blood test` passed=2 failed=0
  (cached); `blood build -o delta` ok. `blood lint` exit 1,
  73 advice/warning/error-matching lines (needless-clone
  advice); not lint-clean.
- Delta `python3 gate.py`: **GATE PASS**, 158 `ok` lines.
  Includes the independent Python oracle updated for v5
  semantics, synthetic `v5_cases`, and Mask-integration
  `mask_v5_cases` (view/trigger/utf8mb3/latin1_general_ci/
  partition
  forms above, latin1 byte value, values-mode refusals,
  ignored counter/collation, duplicate named FK DDL,
  composite FK JSON+CSV, 310,000-byte value through Mask).
  Secret markers asserted absent from stdout/stderr.
- Delta `python3 gate.py --stress`: **STRESS PASS**,
  1,120,823,780-byte pair (1.044 GiB), wall 28.51 s, peak RSS
  25.3 MiB (<50 MiB), peak spill 716,976,283 bytes, totals
  exact (added/deleted 7750, changed 15500, unchanged
  1,626,750, rows 1,650,000/1,650,000, orphans 15→0,
  skipped 0/0), files cleaned.
- Mask: `blood check` ok; `blood test` passed=26 failed=0
  (cached); `blood build -o mask` ok; `gate11.py` **43/43**
  (including three new snapshot-skip checks); `gate12.py`
  **38/38**. `blood lint` exit 1, 315 advice/warning/
  error-matching lines; not lint-clean. Other Mask gates
  were not rerun.

### Failed / untested / deferred (v5)

- Failed in final runs: none. Lint is not clean (above).
- Speed/compact stream deferred (point 5); `bench6m.py` not
  rerun, so no new 6M-row timing is claimed.
- No real MySQL/MariaDB server dump or load by us: view,
  trigger, charset, partition, and duplicate-FK forms are
  synthetic server-shaped DDL through Mask's parser only.
  Other server versions, routines/events, charsets beyond
  modelled + utf8mb3/unmodelled latin1 collations, and
  >6M-row / 10 GB shapes are
  untested.
- View/trigger definitions, partitioning contents, unmodeled
  contents, and skipped-table rows are not compared;
  skipped-FK orphan counts remain unknown (zeroed).
- A `--db-map` OLD name present only in the new snapshot is
  not refused (the implemented rule is the
  neither-snapshot case) and is not gate-covered.

### Files changed (v5)

- Delta: `main.blood`, `gate.py`, `delta` (rebuilt),
  `README.md`, `REPORT.md`.
- Mask (producer): `main.blood`, `gate11.py`, `mask`
  (rebuilt), `README.md`, `REPORT.md`.

## v6

`main.blood` 6349 lines,
`gate.py` 4730. The stream remains v4 (parser pin
`blood-mask/9`). No Mask change was needed or made: the
snapshot producer already emits FK constraint names/actions
and index names, and the gate's Mask-DDL renumber case
(`c2_ibfk_1`/`idx_1` -> `c2_ibfk_3`/`idx_3`) compares as
renames through the unmodified producer.

### Rationale

1. **Change.** FK rename pairing. Old-only and new-only
   constraints at one endpoint (child table/columns, parent
   table/columns; composite likewise) pair two-step: equal
   names first, then leftovers by equal ON DELETE /
   ON UPDATE rule (the full meta suffix), then sorted name;
   still-unpaired leftovers pair by sorted name, and only
   constraints left unpaired after that are added/removed.
   A name-only diff is one `foreign_keys_renamed` entry
   (`composite_foreign_keys_renamed`) carrying
   `constraint_old`/`constraint_new` and both metas; it
   alone makes `identical`/`identical_modeled` false
   (exit 1) but the relation is not lost, and orphan counts
   are counted once for the paired constraint (pairing runs
   after both ingests, before assembly/orphan counting).
   A name change with an ON DELETE change is one
   meta-changed entry naming both constraints, not
   added+removed. CSV mirrors this:
   `schema_fk_renamed` / `schema_composite_fk_renamed`
   with metric `old->new`, and a meta-changed metric naming
   both when the name changed with the rule.
   `foreign_keys[]` and meta-changed entries also carry
   `constraint_old`/`constraint_new`. Gate checks, single
   and composite, JSON and CSV: `c2_ibfk_1` -> `c2_ibfk_3`
   same endpoints/rules = one renamed, 0 added, 0 removed,
   orphan totals unchanged (1/1); same plus ON DELETE
   CASCADE = one meta change naming both; two keys over
   the same columns old, one new = exactly one removed
   (both when the survivor keeps its name and when a third
   name renames the sorted-first). Also gate-covered:
   rule-priority pairing beating sorted name, equal names
   pairing first even when the rule then differs, and
   unnamed -> named (`constraint_old: null`).
2. **Change.** Indexes pair analogously: a name-only change
   at the same kind+definition (key parts, prefix,
   direction, `using`, visibility, options) is one
   `indexes_renamed` (`index_renamed`) entry with both
   names and both descriptors, `identical: false`, CSV
   `schema_index_renamed` metric `old->new`; stated in
   README and `--help`. Gate: rename, two-old/one-new
   exactly one removed, third-name sorted pairing,
   name+definition change is added+removed (not a rename),
   unnamed -> named, and a renamed UNIQUE still serving as
   the UNIQUE NOT NULL fallback key.
3. **Change.** README (intro and Limits) and this report do
   not suggest Delta is faster: the 6M-row pair's whole
   pipeline was 56 s against sql-splitter's 11 s. The
   stated strength is schema detail, exact bytes, and few
   false changes. A gate check guards the wording.

4. **Taken (gate).** Overlong-line corruption: a corrupted
   byte after the former 600000-byte line cap (a planted
   `secret-overlong` segment at offset 650000, and a single
   flipped hex digit), followed by a valid-looking
   good-table record and the original receipt, refuses
   exit 2 with empty stdout and no sensitive bytes in the
   refusal; the same long line with a correct receipt
   skips only the affected table (`value_too_large`) and
   compares the good table after it. Also gate-covered:
   hash/row-count accounting (receipt `records` includes
   the drained record; wrong records / per-table rows /
   tables counts refuse), malformed overlong prefix (bad
   kind/table/row, and a headless line with no field
   prefix, re-sealed), cancellation as a producer cut
   inside the drained value and a cut after the good
   record before the receipt, and a full-disk stand-in
   (`--disk-budget 1` live cap) refusing closed with empty
   stdout and no sensitive bytes. No code change was
   needed here: every drained byte was already hashed.
5. **Change.** `--db-map OLD=NEW` (and config `db OLD=NEW`)
   maps the old snapshot only: an OLD present only in the
   new snapshot now refuses exit 2 saying so (previously
   only the neither-snapshot case refused; that still
   refuses). Collisions refuse: two old databases renamed
   to one target, and a target still present unrenamed in
   the old snapshot (same-table and disjoint-table cases,
   with the collision message taking precedence over the
   merged-table receipt error ingest would otherwise
   report). Gate-covered: cyclic swap A<->B and chain
   A->B, B->C compare identical (each old name mapped once
   by its original spelling), and FK references under
   mapping — cross-database child/parent renamed
   independently with the orphan counted once, and a
   cyclic swap with an FK across the swapped databases.

### Verification (2026-12-27, Blood 0.0.22)

- Delta: `blood check` ok; `blood test` passed=2 failed=0
  (cached); `blood build -o delta` ok. `blood lint` exit 1,
  90 advice/warning items (70 needless-clone, 9
  clone-in-loop, 6 manual-for-else, 3 bool-param-flag, 1
  indexed-for-mut, 1 unwired-export); not lint-clean, no
  soundness errors.
- Delta `python3 gate.py`: **GATE PASS**, 188 `ok` lines
  (v5: 158). The independent Python oracle now implements
  the same FK/index pairing; the v5 FK-rename expectation
  was updated to the v6 renamed-entry semantics. Secret
  markers (now including `secret-overlong`) asserted
  absent from stdout/stderr in every gate run; no work-dir
  leftovers.
- Delta `python3 gate.py --stress`: **STRESS PASS**,
  1,120,823,780-byte pair (1.044 GiB), wall 24.32 s, peak
  RSS 25.4 MiB (<50 MiB), peak spill 716,976,283 bytes,
  totals exact (added/deleted 7750, changed 15500,
  unchanged 1,626,750, rows 1,650,000/1,650,000, orphans
  15->0, skipped 0/0), files cleaned.
- Mask was not edited or rebuilt; the gate's
  Mask integration cases (including the new renumbered
  FK+index DDL case) ran against the existing
  `../blood-mask/mask` binary and passed.

### Failed / untested / deferred (v6)

- Failed in final runs: none. Lint is not clean (above).
- `bench6m.py` was not rerun and no new speed number is
  claimed; the 56 s vs 11 s figures are the v4
  measurement as recorded in v5.
- Cancellation is tested as producer truncation and
  full-disk as the live `--disk-budget` cap; an actual
  SIGKILL mid-drain and a genuinely full filesystem were
  not tested (a killed run still leaves the identifiable
  `.blood-delta-<pid>-<nonce>.work` directory).
- No real MySQL/MariaDB server dump or load by us: the
  renumbered-name forms are synthetic server-shaped DDL
  through Mask's parser plus hand-made streams. A rename
  pairing is a heuristic match at one endpoint: a genuinely
  dropped constraint plus a genuinely created one at the
  same endpoint is indistinguishable from a rename and
  reports as renamed (still a schema difference, never
  identical). Unmodeled contents, skipped-table rows, and
  skipped-FK orphan counts remain as in v5.

### Files changed (v6)

- Delta only: `main.blood`, `gate.py`, `delta` (rebuilt),
  `README.md`, `REPORT.md`. `blood-mask` was not edited.

## v7

`main.blood` 6521 lines,
`gate.py` 5133. The stream remains v4 (parser pin
`blood-mask/9`). No Mask change was needed or made for the
points below: the gate's Mask-DDL cases (backing index
renamed with its FK, KEY lines reordered) pass through the
unmodified producer. Real MySQL 8.0.46 / MariaDB 10.11.14
dumps confirm the rename and KEY-order behaviour;
`rows_identical` is optional detail, and one Mask producer
fix remains open (below).

### Rationale

1. **Taken (1a).** An index rename that is the backing
   index of a renamed FK constraint is marked as following
   it: same table, index old/new names equal the constraint
   old/new names, and the index plain key columns (in
   order, `desc` suffix allowed, prefix/functional parts
   excluded) equal the FK child columns. The
   `indexes_renamed` entry then carries
   `follows_foreign_key: "<new constraint name>"` (JSON;
   `null` otherwise), and CSV adds a
   `schema_index_renamed_follows_foreign_key` row with the
   new constraint name as metric. Composite FKs follow the
   same rule with their child column list. Gate, synthetic
   and through real Mask DDL: `c2_ibfk_1` -> `c2_ibfk_3` on
   both constraint and backing KEY gives exactly 1
   `foreign_keys_renamed` + 1 `indexes_renamed` with
   `follows_foreign_key=c2_ibfk_3`, 0 added/removed,
   orphans 1/1, JSON and CSV; negatives (names match but
   columns differ; columns match but index names differ)
   give `follows_foreign_key: null`; composite backing
   index follows too. The independent Python oracle
   implements the same matching.
2. **Taken (1b, gate).** Only the KEY lines in another
   order is identical, exit 0: gate-covered synthetically
   (index descriptors reversed) and through Mask DDL (two
   `KEY` lines swapped), `identical: true`,
   `rows_identical: true`, no index added/removed/renamed.
   No code change was needed; indexes already diff as a
   multiset.
3. **Taken (2).** `rows_identical` tri-state, row-only,
   no exit-code change. JSON top-level `true`/`false`/
   `null`; CSV total rows `rows_identical` (1/0) plus
   `rows_identical_unknown` (1 exactly when JSON is null).
   True: added+deleted+changed = 0 and no table skipped
   (a schema-only rename and unmodeled presence with equal
   compared rows exit 1 with `rows_identical: true`; a
   skipped view/trigger item does not make table rows
   unknown). False: compared rows provably differ, or a
   skipped table's receipt row counts differ, or a good
   table provably changed beside an equal-count skipped
   table. Null: a table was skipped with equal receipt
   counts and nothing else provably differs (skipped
   contents not compared, row identity unknown). Gate
   matrix covers all of these against the oracle, with
   exit codes unchanged in every case.
4. **Taken (3).** README states the definition plainly:
   "renamed" means the same definition under another name
   (other name, same definition) — FK same endpoints and
   rules, index same kind and definition — and `--help`
   says the same. Gate checks both wordings.
5. **Taken (4).** No speed-gain claim from single runs:
   README (intro and Limits) and this report make no such
   claim; a single timing, or two, on one machine is not
   evidence Delta got faster. The standing figures remain
   the v4 measurement (whole pipeline 56 s against
   sql-splitter's 11 s on the 6,000,000-row pair) and
   Delta is not faster than a plain dump differ. A gate
   check guards the wording. `bench6m.py` was not rerun
   and no new speed number is claimed.

### Verification (2026-12-27, Blood 0.0.22)

- Delta: `blood check` ok; `blood test` passed=2 failed=0
  (cached); `blood build -o delta` ok. `blood lint` exit 1,
  91 advice items (70 needless-clone, 9 clone-in-loop, 6
  manual-for-else, 4 bool-param-flag, 1 indexed-for-mut, 1
  unwired-export); not lint-clean, no soundness errors.
- Delta `python3 gate.py`: **GATE PASS**, 196 `ok` lines
  (v6: 188; +8 v7 lines: follows exactly 1+1 JSON+CSV,
  follows negatives, composite follows, KEY-order
  synthetic, `rows_identical` matrix, Mask-DDL follows,
  Mask-DDL KEY order, README/help wording). The oracle now
  implements `rows_identical` and `follows_foreign_key`, so
  every oracle-compared case in the gate also checks the
  new fields. Secret markers asserted absent from
  stdout/stderr; no work-dir leftovers.
- Delta `python3 gate.py --stress`: **STRESS PASS**,
  1,120,823,780-byte pair (1.044 GiB), wall 25.35 s, peak
  RSS 25.3 MiB (<50 MiB), peak spill 716,976,283 bytes,
  totals exact (added/deleted 7750, changed 15500,
  unchanged 1,626,750, rows 1,650,000/1,650,000, orphans
  15→0, skipped 0/0), files cleaned. This single stress
  timing is not a speed-gain claim (point 5).
- Mask was not edited or rebuilt; the
  gate's Mask integration cases ran against the existing
  `../blood-mask/mask` binary and passed.

### Failed / untested / deferred (v7)

- Failed in final runs: none. Lint is not clean (above).
- **Mask producer fix still open**
  (outside Delta; producer change needed, reported to the
  parent instead of editing `blood-mask`): on real
  mysqldump/mariadb-dump output, `mask --snapshot` still
  refuses (exit 2, "conditional view/routine/SET
  fragment") the lines servers write around a view or
  trigger — `/*!50001 DROP VIEW IF EXISTS ... */`, the
  multi-line stand-in `CREATE VIEW`, the
  `/*!50001/50003 SET @saved_... */` save/restore lines,
  `SET sql_mode`, and the split
  `/*!50003 CREATE*/ /*!50017 DEFINER=...*/ /*!50003
  TRIGGER ... */;;` form. The checks for that fix:
  table+view+trigger dumps exit 1 with both named once in
  `skipped_items` (view appears twice in the dump: watch
  for a double entry), no body text anywhere, a following
  table's `'a\\b'` value still read right (trigger-block
  sql_mode must not leak), unknown `/*!` lines still
  refuse. Until then the workaround measured externally is
  `--skip-triggers` plus `--ignore-table` per view.
- No real MySQL/MariaDB server dump or load by us here: the follows/KEY-order forms are synthetic
  server-shaped DDL through Mask's parser plus hand-made
  streams. The real-server results (renames
  exactly 1+1, KEY order identical, counts equal to SQL)
  are external, not rerun here.
- `follows_foreign_key` matching is exact-name plus
  plain-column equality: a backing index with a prefix
  length or functional part, or an index renamed to a
  different name than its constraint, reports `null`
  (still exactly one rename each). A genuinely dropped
  plus genuinely created constraint/index pair remains
  indistinguishable from renames, as in v6.
- `rows_identical: true` covers compared table rows on
  common columns; schema differences (including an added
  column) are reported separately and still exit 1.
  Skipped-table contents, view/trigger definitions, and
  unmodeled contents remain not compared, as before.
- `bench6m.py` not rerun; no new 6M-row timing claimed.
  Over-6M-row / 10 GB shapes, a kill while draining, and
  routines/events remain untested (as in v6).

### Files changed (v7)

- Delta only: `main.blood`, `gate.py`, `delta` (rebuilt),
  `README.md`, `REPORT.md`. `blood-mask` was not edited.

## v8

`main.blood` 6598 lines,
`gate.py` 5292. The stream remains v4 (parser pin
`blood-mask/9`). No Mask change was needed or made; the
gate's Mask integration cases ran against the existing
`../blood-mask/mask` binary. `blood-mask` was not edited.

### Rationale

**Change.** The advertised 128 FK cap was applied to the
unpaired old+new descriptor union at ingest
(`ctx.fks.len()` / `ctx.comp_fks.len()`), before rename
pairing merged a renamed constraint's two descriptors.
Reproduced first with the synthetic shape (distinct
child tables, one renamed FK each): 64 renamed FKs per
snapshot = 64 renames, exit 1; 65 and 128 per snapshot
refused exit 2 `too many foreign keys`, single-column and
composite alike, although each snapshot was within cap.

Exact cap semantics now:

- **128 per snapshot, per kind**: at most 128
  single-column FKs in each snapshot and at most 128
  composite FKs in each snapshot (separate counts, as
  before). The count is the snapshot's current schema
  flags at ingest, so a schema redefinition/drop that
  clears a table's FKs frees its slots. The 129th FK of a
  kind in a snapshot refuses exit 2, empty stdout, naming
  the scope, e.g. `too many foreign keys in old snapshot
  (closed; cap is 128 single-column foreign keys per
  snapshot)` (composite and new-snapshot forms likewise).
- **Pre-pair union bounded separately at 256** schema
  descriptors per kind (`MAX_FK_UNION = 2 * MAX_FKS`):
  renamed constraints legitimately hold two descriptors
  each before pairing, so 65–128 renamed FKs per snapshot
  (130–256 descriptors pre-pair) compare as that many
  renames, exit 1. Cleared descriptors from repeated
  schema redefinitions still count toward the 256, so
  redefinition cannot grow the union past it; hitting it
  refuses naming the combined old+new descriptor union
  and the 256/128 scopes.
- **Config FKs keep their own 128 cap** (error now says
  so) and are not charged against either snapshot's 128:
  single-column descriptors held are at most
  256 schema + 128 config = 384 (`MAX_FK_DESCRIPTORS`),
  so memory stays explicitly bounded. A config FK on top
  of 128 renamed schema FKs (257 descriptors pre-pair)
  compares, gate-tested.
- The cap is **not** a post-pair total: disjoint sets
  within each snapshot's cap compare (gate: 65 old-only +
  65 new-only on distinct child tables = 65 removed +
  65 added, exit 1). Post-pair descriptors are bounded by
  the same 256 schema (+128 config) bound.

README's Caps wording now states this ("128
single-column FKs per snapshot and 128 composite FKs per
snapshot … pre-pair union … 256 schema descriptors per
kind, plus at most 128 config FKs … 129 in either
snapshot refuses"), replacing the bare "128 FKs"; the
gate checks the wording. The v8 header comment in
`main.blood` states the same scope.

### Verification (2026-12-27, Blood 0.0.22)

- Delta: `blood check` ok; `blood test` passed=2
  failed=0 (cached); `blood build -o delta` ok.
  `blood lint` exit 1, 92 advice/warning items (70
  needless-clone, 9 clone-in-loop, 6 manual-for-else, 5
  bool-param-flag — the new cap-refusal helper's
  composite flag is the +1 vs v7 — 1 indexed-for-mut, 1
  unwired-export); not lint-clean, no soundness errors.
- Delta `python3 gate.py`: **GATE PASS**, 209 `ok` lines
  (v7: 196; +13 v8 lines). New `v8_cases`, distinct
  child tables one FK each: single-column and composite
  each at 64/65/128 renamed FKs per snapshot = that many
  renames, 0 added/removed, `rows_identical: true`,
  exit 1 (65s also equal to the independent Python
  oracle); 129 renamed per snapshot refuses exit 2 with
  empty stdout naming the per-snapshot cap; 129 old-only
  (union 129, inside the 256 bound) refuses the same
  way, proving the refusal is the per-snapshot cap, not
  the union; disjoint 65+65 and config-FK-plus-128-
  renamed cases above; README wording. Secret markers
  asserted absent from stdout/stderr; no work-dir
  leftovers.
- Manual probes (not in gate): 129 new-only refuses
  naming the new snapshot; 128 identical single-column
  FKs exit 0 identical.
- Delta `python3 gate.py --stress`: **STRESS PASS**,
  1,120,823,780-byte pair (1.044 GiB), wall 24.64 s,
  peak RSS 25.0 MiB (<50 MiB), peak spill 716,976,283
  bytes, totals exact (added/deleted 7750, changed
  15500, unchanged 1,626,750, rows
  1,650,000/1,650,000, orphans 15→0, skipped 0/0),
  files cleaned. This single stress timing is not a
  speed-gain claim.
- Mask was not edited or rebuilt; the
  gate's Mask integration cases ran against the existing
  `../blood-mask/mask` binary and passed (included in
  the 209).

### Failed / untested / deferred (v8)

- Failed in final runs: none. Lint is not clean (above).
- The 256 pre-pair union refusal itself is not
  gate-triggered: reaching it needs repeated schema
  redefinitions accumulating cleared descriptors (each
  snapshot staying within 128), which is bounded by
  construction and code-inspected, not exercised. The
  per-snapshot 129 refusal is gate-tested both kinds.
- A mixed snapshot at both caps at once (128
  single-column + 128 composite in one snapshot) is not
  gate-tested; the kinds are counted separately by
  construction, as in v7.
- No real MySQL/MariaDB dump with 65+ renamed FKs was
  run by us: the cap cases are synthetic hand-made
  streams (distinct child tables, one FK each). The
  Mask producer fix remains open
  here, as in v7 (outside Delta; `blood-mask` untouched).
- `bench6m.py` not rerun; no new 6M-row timing or
  speed-gain claim. Over-6M-row / 10 GB shapes, a kill
  while draining, and routines/events remain untested
  (as in v7).

### Files changed (v8)

- Delta only: `main.blood`, `gate.py`, `delta` (rebuilt),
  `README.md`, `REPORT.md`. `blood-mask` was not edited.

## v9

`main.blood` 6639 lines,
`gate.py` 5695. The stream remains v4 (parser pin
`blood-mask/9`). No Mask change was needed or made; the
gate's Mask integration cases ran against the existing
`../blood-mask/mask` binary. `blood-mask` was not edited.

### Rationale

**Change (blocking).** `rows_identical` was true when a
populated column was dropped, a DEFAULT column added, a
column renamed, or an empty table added/dropped, because
row matching compares only the columns common to both
schemas and added/deleted/changed stayed 0. Reproduced
first on the v8 binary: all four cases (drop populated
`note`, add DEFAULT `note`, rename `note`->`memo`, empty
table added and dropped) exit 1 with
`rows_identical: true` and 0 row diffs; a skipped table
with equal receipt counts beside a dropped column was
`null`. There is no column-rename pairing in Delta (a
renamed column is `columns_removed` + `columns_added`),
and none was added.

The rule now, stated in one sentence in the README:
`rows_identical` is **false as soon as any table or
column is added or removed** — dropped populated column,
added DEFAULT column, renamed column (removed+added; a
renamed table likewise), empty table added/dropped — and
it never changes the exit code. Implementation is one
term in `compute_totals`: `tables_added + tables_removed
+ cols_added + cols_removed > 0` joins the provably-differ
side, so false outranks the skipped-equal-counts null
(skipped equal counts + dropped column, and + added empty
table, are false with CSV `rows_identical_unknown=0`, not
null). The README and `--help` state the common-column
scope explicitly: matched rows compare only columns
common to both schemas, which is why the shape change
needs its own false.

Kept true (exit still 1, 0 row diffs, JSON+CSV+oracle):
renamed unique key/index, renamed FK, primary key
changed to another existing column, type change with
equal values, default change with equal values, CHECK
presence added, and view+trigger skipped items added.
Null is unchanged when a table is skipped with equal
receipt counts and nothing else provably differs.

Not-blocking takes:

- **(a) FK rename + rule follows.** An index rename that
  is the backing index of an FK constraint renamed with
  a rule change (ON DELETE `no_action` -> `cascade`,
  reported as one `foreign_key_meta_changed` entry naming
  both constraints, not a `foreign_keys_renamed` entry)
  now carries `follows_foreign_key: "<new name>"`, JSON
  and CSV, single-column and composite. `idx_follows_fk`
  accepts `fk_is_renamed || fk_meta_changed` (composite
  likewise) with both constraint names known and
  different, still requiring same table, index old/new
  names equal to constraint old/new names, and plain
  index key columns equal to the FK child columns; the
  columns-differ negative still gives `null`. A rule
  change under an unchanged constraint name cannot match
  (both index names would have to equal that one name).
- **(b) README workaround.** For real
  mysqldump/mariadb-dump trigger/view shapes Mask's
  snapshot producer still refuses (conditional-comment
  fragments around a view/trigger), the README (views/
  triggers section and Limits) documents re-dumping with
  `--skip-triggers` plus one `--ignore-table=db.view_name`
  per view, and states the trade: excluded views/triggers
  are absent from the stream, not named `skipped_items`,
  so the report does not cover them.

### Verification (2026-12-27, Blood 0.0.22)

- Delta: `blood check` ok; `blood test` passed=2
  failed=0 (cached); `blood build -o delta` ok.
  `blood lint` exit 1, 92 advice/warning items (70
  needless-clone, 9 clone-in-loop, 6 manual-for-else, 5
  bool-param-flag, 1 indexed-for-mut, 1 unwired-export;
  same count as v8); not lint-clean, no soundness errors.
- Delta `python3 gate.py`: **GATE PASS**, 215 `ok` lines
  (v8: 209; +6 v9 lines). The independent Python oracle
  implements the same shape rule and the widened
  `follows_foreign_key`, so every oracle-compared case
  checks both. New `v9_cases`, each JSON + CSV parity
  (`rows_identical` 1/0, `rows_identical_unknown` 1
  exactly when JSON is null, same exit) + oracle:
  false on drop populated note / add DEFAULT column /
  rename column / empty table added / dropped / renamed
  / column added to an empty table (all 0 row diffs,
  exit 1); skipped equal counts + dropped column or
  added empty table = false, not null; true kept for the
  seven schema-only cases above; FK rename+CASCADE
  follows (single + composite, meta-changed naming both,
  `rows_identical: true`) and its columns-differ
  negative; README/help wording (one-sentence rule,
  common-column scope, workaround flags). Secret markers
  asserted absent from stdout/stderr; no work-dir
  leftovers.
- Manual probe of the four named cases on the rebuilt
  binary: drop note, add DEFAULT column, rename column,
  empty table dropped, empty table added — each exit 1,
  JSON `rows_identical: false`, CSV `rows_identical,0`
  with `rows_identical_unknown,0`.
- Delta `python3 gate.py --stress`: **STRESS PASS**,
  1,120,823,780-byte pair (1.044 GiB), wall 25.09 s,
  peak RSS 25.3 MiB (<50 MiB), peak spill 716,976,283
  bytes, totals exact (added/deleted 7750, changed
  15500, unchanged 1,626,750, rows
  1,650,000/1,650,000, orphans 15->0, skipped 0/0),
  files cleaned. This single stress timing is not a
  speed-gain claim.
- Mask was not edited or rebuilt; the
  gate's Mask integration cases ran against the existing
  `../blood-mask/mask` binary and passed (included in
  the 215).

### Failed / untested / deferred (v9)

- Failed in final runs: none. Lint is not clean (above).
- No column/table rename pairing was added, by design:
  a renamed column/table is removed+added and therefore
  `rows_identical: false` even when every value is
  unchanged. Pairing renamed columns by type/position/
  values would be a heuristic and is not claimed.
- The four shape cases and rename+CASCADE follows are
  synthetic hand-made streams checked against the
  independent oracle (plus the gate's existing Mask-DDL
  integration for other shapes); no real MySQL/MariaDB
  server dump with a dropped/renamed column or a
  renumbered FK with a rule change was run by us.
- The `--skip-triggers`/`--ignore-table` workaround is
  documented, not re-measured here: it is the workaround
  measured externally for the refused real-dump trigger/view
  fragments (v7 note); the Mask producer fix for those
  shapes remains open (`blood-mask` untouched).
- `bench6m.py` not rerun; no new 6M-row timing or
  speed-gain claim. Over-6M-row / 10 GB shapes, a kill
  while draining, and routines/events remain untested
  (as in v8).

### Files changed (v9)

- Delta only: `main.blood`, `gate.py`, `delta` (rebuilt),
  `README.md`, `REPORT.md`. `blood-mask` was not edited.

## v10 (real-server caps, diagnostic precedence)

`main.blood` 6652 lines,
`gate.py` 5906. The stream remains v4 (parser pin
`blood-mask/9`). No Mask change was needed or made; the
gate's Mask integration cases ran against the existing
`../blood-mask/mask` binary. `blood-mask` was
not edited. Earlier sections' cap numbers are the record
of those versions; the caps below supersede them.

### Rationale

**Change (blocking).** On real MySQL/MariaDB
schemas the v9 caps were too low. Raised exactly as tested
in scratch, composite the same way (composite had not been
tested composite raised; the gate now does):

- `MAX_TABLES` 1024 -> **8192** (tables held across the
  old+new+config union, as before; the skipped-items cap
  shares this constant and rises with it).
- `MAX_FKS` 128 -> **4096** per snapshot, per kind
  (single-column and composite counted separately, v8
  semantics unchanged). The config FK cap is `MAX_FKS`,
  so it rises to 4096 automatically.
- `MAX_FK_UNION` 256 -> **8192** pre-pair old+new schema
  descriptors per kind (2 * MAX_FKS).
- `MAX_FK_DESCRIPTORS` 384 -> **12288** single-column
  descriptors held (8192 union + 4096 config).

Every hardcoded number moved with them: per-snapshot,
combined-union, config, table, and skipped-items error
texts now name the new caps (table/skipped-items errors
previously named no number); `--help` gained a caps line
(8192 tables, 4096 + 4096 per snapshot, 8192 union, 4096
config, 12288 held); README Caps and the header/cap-scope
comments state the same. Unrelated 128/256/384/1024
constants (UTF-8 bounds, byte packing, 0600 file mode,
256 KiB value / 384 KiB row caps, 1024 indexes/table,
1024-byte names) are unchanged.

**Change (non-blocking).** Diagnostic
precedence: when the incoming snapshot is already at its
4096 cap and the pre-pair union is also full, the refusal
names the snapshot cap rather than the combined union
(previously the union check ran first for a not-yet-seen
descriptor). Two added side-count checks ahead of the
union checks, single-column and composite; no other
behaviour changes. Gate: 4096 old + 4097 new distinct
names refuses naming the new snapshot, both kinds.

### Verification (2026-12-27, Blood 0.0.22)

- Delta: `blood check` ok; `blood test` passed=2
  failed=0 (cached); `blood build -o delta` ok.
  `blood lint` exit 1, 92 advice/warning items (same
  count as v9); not lint-clean, no soundness errors.
- Delta `python3 gate.py`: **GATE PASS**, 221 `ok` lines
  (v9: 215; the v8 FK-cap section became `v10_cases`,
  13 -> 19 lines, at the new boundaries). Per kind
  (single-column and composite): 65 renamed vs the
  independent oracle; **4096 renamed per snapshot** =
  4096 renames, exit 1 (8192 pre-pair descriptors, the
  union bound exactly); 4097 per snapshot refuses exit 2
  empty stdout naming the old snapshot and 4096; 4097
  old-only refuses per-snapshot (union fits, so not the
  union); precedence 4096 old + 4097 new names the new
  snapshot, not the union; union over with neither
  snapshot over (8193rd cleared descriptor from
  drop/recreate of one child table) refuses naming the
  combined 8192 union. Plus: disjoint 65+65 vs oracle;
  config FK on top of 4096 renamed compares (4097 FK
  entries, 8193 descriptors held); 4097 config FKs
  refuse naming the 4096 config cap; **8192 tables**
  identical exit 0, **8193 tables** refuse naming 8192;
  scale shape **1500 tables + 2000 FKs** gives a
  report with 3 renamed FKs and known counts
  (added/deleted/changed 1/2/5, unchanged 1493, rows
  1500/1499, orphans 0->5); README/help cap wording.
  Secret markers asserted absent from stdout/stderr; no
  work-dir leftovers. Gate wall ~34 s (the at-cap cases
  dominate).
- Manual probe (not in gate): peak RSS at the cap shape
  (4096 renamed single-column FKs, 4097 tables, 4.47 MB
  JSON) **28.0 MiB** (28,716 KiB, isolated child), under
  the 50 MiB bound.
- Delta `python3 gate.py --stress`: **STRESS PASS**,
  1,120,823,780-byte pair (1.044 GiB), wall 29.25 s,
  peak RSS 25.4 MiB (<50 MiB), peak spill 716,976,283
  bytes, totals exact (added/deleted 7750, changed
  15500, unchanged 1,626,750, rows
  1,650,000/1,650,000, orphans 15->0, skipped 0/0),
  files cleaned. This single stress timing is not a
  speed-gain claim.
- Mask was not edited or rebuilt; the
  gate's Mask integration cases ran against the existing
  `../blood-mask/mask` binary and passed (included in
  the 221).

### Failed / untested / deferred (v10)

- Failed in final runs: none. Lint is not clean (above).
- No real MySQL/MariaDB schema was run by us: the
  1500-table/2000-FK and at-cap shapes are synthetic
  hand-made streams (distinct child tables, one FK
  each, plus the two-FK children in the scale case).
  The real-server result is external, not rerun
  here; composite at the raised caps is gate-tested
  synthetically, as above.
- A mixed snapshot at both FK caps at once (4096
  single-column + 4096 composite in one snapshot) is
  not gate-tested; the kinds are counted separately by
  construction, as in v8/v9. The exact 12288 descriptor
  bound (8192 schema + 4096 config held at once) is not
  gate-triggered; config-on-top-of-4096-renamed (8193
  held) and each binding cap's refusal are.
- `MAX_TABLES` is still the old+new+config union, not
  per snapshot: two disjoint 5000-table snapshots refuse
  on the union even though each side is under 8192.
  That is the constant tested externally, raised as-is;
  per-snapshot table accounting was not adopted.
- Column caps are unchanged (65536 total, 4096/table):
  an 8192-table schema averaging over 8 columns/table
  still refuses on columns; not raised.
- `bench6m.py` not rerun; no new 6M-row timing or
  speed-gain claim. Over-6M-row / 10 GB shapes, a kill
  while draining, and routines/events remain untested
  (as in v9). The Mask producer fix for real-dump
  conditional-comment trigger/view fragments remains open
  (`blood-mask` untouched; workaround as in
  v9).

### Files changed (v10)

- Delta only: `main.blood`, `gate.py`, `delta` (rebuilt),
  `README.md`, `REPORT.md`. `blood-mask` was not edited.

## v11 (non-ASCII names)

`main.blood` 6683
lines, `gate.py` 5942. The stream remains v4 (parser pin
`blood-mask/9`). Package version 0.1.0 -> 0.11.0,
aligning with the v11 numbering (the package
version was unused in code or gate).

### Rationale

**Change.** `json_name` copied a valid-UTF-8 name byte by
byte through `from_utf8([b])`, which fails on every
non-ASCII byte, so accented names lost those bytes in
JSON: `é-mail` became `-mail`, and `é` and `ü` both
became empty — distinct column names collided, and a
consumer matching changed columns by name could
not match the policy column. Reproduced first against
the v10 binary on mask `--snapshot` streams of a table
with `é-mail` and `ü` columns (column order
`["id", "-mail", ""]`). Fix: copy whole UTF-8 runs split
only at ASCII specials (`push_utf8_run`); the invalid-
UTF-8 `hex:` path is unchanged. `csv_field` had the
identical byte-by-byte bug and is fixed the same way.
No other behaviour changes; `name_str` already copied
the whole name and was correct.

### Verification (2026-12-28, Blood 0.0.22)

- `blood check .` ok; `blood test .` 2/2 (accented
  `json_name`/`csv_field` assertions added to the
  existing utf8 test: `é-mail`, `ü`, `naïve 日本` whole).
- `blood build . -o delta` ok, 675,136 bytes (was
  679,680). `blood lint .` exit 1, 92 advice/warning
  items, same count as v10; not lint-clean.
- `python3 gate.py`: **GATE PASS**, 222 `ok` lines (v10:
  221; new `v11_cases`: accented column names whole and
  distinct in JSON column order and changed columns,
  and in CSV).
- A downstream pipeline gate (155/155) ran against this
  binary, including an accented mask column end to end,
  which requires the changed column to be reported under
  its whole name.

### Failed / untested (v11)

- Accented database/table/constraint names take the same
  `json_name` path as columns but were not separately
  gate-tested; names with quotes/backslashes beside
  accents rely on the ASCII split points, unit-covered
  only for the plain accented shapes above.
- Everything in the v10 and earlier "Failed / untested"
  lists still applies unless superseded above.

### Files changed (v11)

- `main.blood`, `gate.py`, `README.md`, `REPORT.md`,
  `package.blood` (0.11.0). MIT `LICENSE` already
  present.

### Cleanup gate fix (2026-12-29)

- With blood-mask 0.20.3 beside it, `latin1_swedish_ci`
  is modelled, so the gate's skipped-latin1 cases now use
  `latin1_general_ci` (table, column, byte-value), and two
  positive cases cover swedish compared in full
  (accent-only change counted, identical exit 0).
  `python3 gate.py`: **GATE PASS**, 224 `ok` lines.
  README latin1 wording corrected to match; quickstart
  example inputs added under `examples/`.
