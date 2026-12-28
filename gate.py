#!/usr/bin/env python3
"""Gate for blood-delta v11.

Default: synthetic snapshot-stream pair with known changes
(composite key, NULL/empty/'NULL'/default/binary/bool/number
distinctions, schema table+column add/remove, FK orphans),
config vs schema-key runs byte-identical, shuffled value lines
(re-sealed) + tiny chunks deterministic, CSV, identical/empty,
empty-vs-dropped, type change, typed blob hex, text keys by
bytes, PK change, composite FK descriptor, equal-rows
constraint diffs (DEFAULT/UNIQUE/index/enum/set/
auto_increment), parser pin, receipt-scope and modeled-only
statements, truncation/receipt refusals, disk budget,
backtick config names, a blood-mask --snapshot integration
pair, and an independent Python oracle that recomputes the
whole report from the streams. v11 adds accented
column names whole in JSON and CSV (é-mail, ü distinct).

  python3 gate.py            # fast gate
  python3 gate.py --stress   # ~1 GiB pair, isolated-child peak RSS
                             # must be < 50 MiB; large files cleaned
"""
import csv
import hashlib
import io
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
DELTA = os.path.join(HERE, "delta")
DB = b"synthetic"


def S(b):
    if isinstance(b, str):
        b = b.encode()
    return ("string", b)


def BY(b):
    return ("bytes", b)


def N(s):
    return ("number", s.encode())


def B(v):
    return ("bool", b"1" if v else b"0")


NULL = ("null", None)
DEFAULT = ("default", None)


def schema_line(db, table, spec, version=4):
    """spec (cols, pk, fks[, indexes[, extras]]); an fk group
    is a list of (child, parent_table, parent_col) -- parent
    may be a (parent_db, parent_table) tuple for a cross-db
    FK -- or a dict {meta: "name_hex|del|upd|match",
    pairs: [...]}; extras is the v4 extras field (default
    engine=innodb)."""
    cols, pk, fks = spec[:3]
    indexes = spec[3] if len(spec) > 3 else []
    extras = spec[4] if len(spec) > 4 else "engine=innodb"
    cols_s = ",".join(f"{c.hex()}:{t.encode().hex()}"
                      for c, t in cols)
    pk_s = ",".join(c.hex() for c in pk) if pk else "-"
    if fks:
        groups = []
        for group in fks:
            meta = None
            if isinstance(group, dict):
                meta, group = group.get("meta"), group["pairs"]
            pairs = []
            for child_col, parent_table, parent_col in group:
                if isinstance(parent_table, tuple):
                    parent_db, parent_table = parent_table
                else:
                    parent_db = db
                pairs.append(
                    f"{child_col.hex()}>{parent_db.hex()}."
                    f"{parent_table.hex()}.{parent_col.hex()}")
            g = ",".join(pairs)
            if meta:
                g = meta.encode().hex() + "#" + g
            groups.append(g)
        fk_s = ";".join(groups)
    else:
        fk_s = "-"
    idx_s = ";".join(d.encode().hex() for d in indexes) \
        if indexes else "-"
    fields = ["!schema", db.hex(), table.hex(),
              cols_s, pk_s, fk_s, idx_s]
    if version >= 4:
        fields.append(extras)
    return "\t".join(fields)


def seal(body_lines, records, rows, db=DB, parser="blood-mask/9",
         overrides=None, version=4):
    """Append a completion receipt digesting body_lines."""
    body = "".join(ln + "\n" for ln in body_lines).encode()
    digest = hashlib.sha256(body).hexdigest()
    ov = overrides or {}
    rows_s = ",".join(
        f"{db.hex()}.{t.hex()}:{n}"
        for t, n in rows.items()) if rows else "-"
    receipt = "\t".join([
        "!receipt", str(version),
        f"parser={ov.get('parser', parser)}",
        f"input_sha256={ov.get('input_sha256', '0' * 64)}",
        f"stream_sha256={ov.get('stream_sha256', digest)}",
        f"records={ov.get('records', records)}",
        f"tables={ov.get('tables', len(rows))}",
        f"rows={ov.get('rows', rows_s)}",
    ])
    return body_lines + [receipt]


def emit(snapshot, schema, db=DB, extra_lines=(), overrides=None,
         version=4):
    """snapshot {table:[{col:value}]}, schema
    {table:(cols,pk,fks[,indexes[,extras]])} -> sealed
    stream (v4; version=3 builds a legacy stream)."""
    body = [f"!blood-delta-stream\t{version}\tblood-mask\t9"]
    for table, spec in schema.items():
        body.append(schema_line(db, table, spec, version))
    value_lines = []
    for table, rows in snapshot.items():
        for r, row in enumerate(rows):
            for col, (kind, raw) in row.items():
                val = "-" if raw is None else raw.hex()
                value_lines.append("\t".join([
                    db.hex(), table.hex(), col.hex(), str(r),
                    kind, val]))
    body += value_lines + list(extra_lines)
    rows = {t: len(snapshot.get(t, [])) for t in schema}
    records = len(value_lines) + sum(
        1 for ln in extra_lines if not ln.startswith("!"))
    return seal(body, records, rows, db=db, overrides=overrides,
                version=version)


def emit_multi(entries):
    """entries [(db, table, spec, rows)] -> sealed stream
    spanning several databases (v6 db-map cases)."""
    body = ["!blood-delta-stream\t4\tblood-mask\t9"]
    for db, table, spec, _rows in entries:
        body.append(schema_line(db, table, spec))
    records = 0
    row_counts = []
    for db, table, _spec, rows in entries:
        row_counts.append((db, table, len(rows)))
        for r, row in enumerate(rows):
            for col, (kind, raw) in row.items():
                val = "-" if raw is None else raw.hex()
                body.append("\t".join([
                    db.hex(), table.hex(), col.hex(), str(r),
                    kind, val]))
                records += 1
    digest = hashlib.sha256(
        "".join(ln + "\n" for ln in body).encode()).hexdigest()
    rows_s = ",".join(f"{db.hex()}.{t.hex()}:{n}"
                      for db, t, n in row_counts) or "-"
    receipt = "\t".join([
        "!receipt", "4", "parser=blood-mask/9",
        f"input_sha256={'0' * 64}",
        f"stream_sha256={digest}",
        f"records={records}",
        f"tables={len(entries)}",
        f"rows={rows_s}",
    ])
    return body + [receipt]


def reseal(lines, db=DB, overrides=None):
    """Re-seal a mutated stream: drop old receipt, recompute
    records/rows from the body (schema tables + distinct row
    numbers per table). Version follows the header."""
    body = [ln for ln in lines if not ln.startswith("!receipt")]
    version = 4
    for ln in body:
        f = ln.split("\t")
        if f[0] == "!blood-delta-stream" and len(f) > 1:
            try:
                version = int(f[1])
            except ValueError:
                pass
    tables = []
    row_sets = {}
    records = 0
    for ln in body:
        f = ln.split("\t")
        if f[0] == "!schema":
            tables.append(bytes.fromhex(f[2]))
        elif f[0] == "!drop":
            t = bytes.fromhex(f[2])
            if t in tables:
                tables.remove(t)
        elif not ln.startswith("!"):
            records += 1
            if len(f) == 6:
                try:
                    row_sets.setdefault(
                        bytes.fromhex(f[1]), set()).add(f[3])
                except ValueError:
                    pass
    rows = {t: len(row_sets.get(t, set())) for t in tables}
    return seal(body, records, rows, db=db, overrides=overrides,
                version=version)


def write_lines(path, lines):
    with open(path, "w") as f:
        for ln in lines:
            f.write(ln + "\n")


CONFIG = """\
# delta gate config
key synthetic.users id
key synthetic.orders id
key synthetic.order_items order_id,line_no
key synthetic.audit id
key synthetic.old_table id
fk synthetic.orders.user_id synthetic.users.id
fk synthetic.order_items.order_id synthetic.orders.id
"""


def user(id_, name, note, balance, active, data, misc, extra_col,
         extra_val):
    return {
        b"id": N(str(id_)), b"name": S(name), b"note": note,
        b"balance": balance, b"active": active, b"data": S(data),
        b"misc": misc, extra_col: extra_val,
    }


def scenario():
    old = {
        b"users": [
            user(1, "Alice secret-alice", NULL, N("1.0"), B(1),
                 b"\x00\xffA", S("1"), b"legacy", S("old-legacy-1")),
            user(2, "Bob", S(""), N("-0"), B(0), b"", N("1"),
                 b"legacy", S("old-legacy-2")),
            user(3, "Carol", S("NULL"), N("1e2"), B(1), b"abc",
                 DEFAULT, b"legacy", S("old-legacy-3")),
            user(4, "Dave deleted-secret", S("bye"), N("4"), B(1),
                 b"d", S("x"), b"legacy", S("old-legacy-4")),
            user(5, "Eve", S("same"), N("2.50"), B(0), b"\x01\x02",
                 N("0x10"), b"legacy", S("old-legacy-5")),
            user(6, "Frank", NULL, N("6"), B(1), b"f", S("y"),
                 b"legacy", S("old-legacy-6")),
        ],
        b"orders": [
            {b"id": N("10"), b"user_id": N("1"), b"total": N("9.99")},
            {b"id": N("11"), b"user_id": N("999"), b"total": N("1")},
            {b"id": N("12"), b"user_id": NULL, b"total": N("2")},
            {b"id": N("13"), b"user_id": N("2"), b"total": N("3")},
            {b"id": N("14"), b"user_id": N("3"), b"total": N("4")},
        ],
        b"order_items": [
            {b"order_id": N("10"), b"line_no": N("1"), b"qty": N("2"),
             b"sku": S("sku-a")},
            {b"order_id": N("10"), b"line_no": N("2"), b"qty": N("1"),
             b"sku": S("sku-b")},
            {b"order_id": N("10"), b"line_no": N("10"), b"qty": N("5"),
             b"sku": S("sku-c")},
            {b"order_id": N("11"), b"line_no": N("1"), b"qty": N("1"),
             b"sku": S("sku-d")},
        ],
        b"old_table": [
            {b"id": N("1"), b"val": S("gone-1")},
            {b"id": N("2"), b"val": S("gone-2")},
            {b"id": N("3"), b"val": S("gone-3")},
        ],
    }
    new = {
        b"users": [
            user(1, "Alice secret-alice", S(""), N("1.00"), N("1"),
                 b"\x00\xffA", N("1"), b"extra", S("new-extra-1")),
            user(2, "Bob", S("NULL"), N("0"), B(0), b"\x00",
                 N("1.0"), b"extra", S("new-extra-2")),
            user(3, "Carol", NULL, N("100"), B(1), b"abc", NULL,
                 b"extra", S("new-extra-3")),
            user(5, "Eve", S("same"), N("2.5"), B(0), b"\x01\x02",
                 N("16"), b"extra", S("new-extra-5")),
            user(6, "Frank renamed-secret", S(""), N("6.0"), B(1),
                 b"f", S("y"), b"extra", S("new-extra-6")),
            user(7, "Grace added-secret", S("hi"), N("7"), B(1),
                 b"g", S("z"), b"extra", S("new-extra-7")),
        ],
        b"orders": [
            {b"id": N("10"), b"user_id": N("1"), b"total": N("9.990")},
            {b"id": N("11"), b"user_id": N("888"), b"total": N("1.0")},
            {b"id": N("12"), b"user_id": NULL, b"total": N("2.00")},
            {b"id": N("14"), b"user_id": N("999"), b"total": N("4")},
            {b"id": N("15"), b"user_id": N("7"), b"total": N("5")},
        ],
        b"order_items": [
            {b"order_id": N("10"), b"line_no": N("1"),
             b"qty": N("2.0"), b"sku": S("sku-a")},
            {b"order_id": N("10"), b"line_no": N("2"), b"qty": N("3"),
             b"sku": S("sku-b")},
            {b"order_id": N("10"), b"line_no": N("10"),
             b"qty": N("5"), b"sku": S("sku-c")},
            {b"order_id": N("15"), b"line_no": N("1"), b"qty": N("1"),
             b"sku": S("sku-e")},
            {b"order_id": N("99"), b"line_no": N("1"), b"qty": N("1"),
             b"sku": S("sku-orphan")},
        ],
        b"audit": [
            {b"id": N("1"), b"event": S("login-secret")},
            {b"id": N("2"), b"event": S("logout")},
        ],
    }
    users_cols_old = [
        (b"id", "int notnull"), (b"name", "varchar(50)"),
        (b"note", "varchar(50)"), (b"balance", "decimal(10,2)"),
        (b"active", "tinyint"), (b"data", "blob"),
        (b"misc", "varchar(50)"), (b"legacy", "varchar(50)")]
    users_cols_new = users_cols_old[:-1] + [(b"extra", "varchar(50)")]
    orders_spec = (
        [(b"id", "int notnull"), (b"user_id", "int"),
         (b"total", "decimal(10,2)")],
        [b"id"], [[(b"user_id", b"users", b"id")]])
    items_spec = (
        [(b"order_id", "int notnull"), (b"line_no", "int notnull"),
         (b"qty", "int"), (b"sku", "varchar(50)")],
        [b"order_id", b"line_no"],
        [[(b"order_id", b"orders", b"id")]])
    schema_old = {
        b"users": (users_cols_old, [b"id"], []),
        b"orders": orders_spec,
        b"order_items": items_spec,
        b"old_table": ([(b"id", "int notnull"),
                        (b"val", "varchar(50)")], [b"id"], []),
    }
    schema_new = {
        b"users": (users_cols_new, [b"id"], []),
        b"orders": orders_spec,
        b"order_items": items_spec,
        b"audit": ([(b"id", "int notnull"),
                    (b"event", "varchar(50)")], [b"id"], []),
    }
    return old, new, schema_old, schema_new


SECRETS = ["secret-alice", "deleted-secret", "renamed-secret",
           "added-secret", "old-legacy", "new-extra", "gone-",
           "login-secret", "sku-", "secret-default",
           "secret-enum", "secret-set", "secret-check",
           "secret-comment", "secret-generated",
           "secret-compfk", "secret-overlong"]


def run_delta(args, cwd):
    p = subprocess.run([DELTA] + args, cwd=cwd,
                       capture_output=True, text=True)
    for secret in SECRETS:
        assert secret not in p.stdout, f"value leaked: {secret}"
        assert secret not in p.stderr, f"value leaked: {secret}"
    leftovers = [d for d in os.listdir(cwd)
                 if d.startswith(".blood-delta-")]
    assert not leftovers, f"work dir left behind: {leftovers}"
    return p


# ---------- independent Python oracle ----------

NUMERIC_TYPES = {"int", "bigint", "smallint", "tinyint",
                 "mediumint", "decimal", "float", "double",
                 "bit", "serial", "year"}
TEXT_TYPES = {"char", "varchar", "tinytext", "text",
              "mediumtext", "longtext", "enum", "set"}
NULL_FOLD_TYPES = TEXT_TYPES | {
    "binary", "varbinary", "tinyblob", "blob", "mediumblob",
    "longblob", "json"}
UNMODELED = ["check_constraints", "generated_columns",
             "column_comments", "on_update", "table_options",
             "table_comment", "partitioning",
             "unsupported_charset"]
IGNORED = ["auto_increment_counter",
           "table_default_collation_without_text_columns"]


def desc_base(desc):
    return desc.split(" ")[0].split("(")[0]


def normalize_desc(desc):
    base = desc_base(desc)
    toks = []
    for tok in desc.split(" "):
        if tok.startswith("collate=") \
                and base not in TEXT_TYPES:
            continue
        if tok == "default=null" and base in NULL_FOLD_TYPES:
            continue
        if tok == "default=bool:true":
            tok = "default=number:1e0"
        elif tok == "default=bool:false":
            tok = "default=number:0"
        toks.append(tok)
    return " ".join(toks)


def canon(kind, raw_hex, type_desc=""):
    typ = desc_base(type_desc) if type_desc else ""
    if kind == "bytes":
        raw = bytes.fromhex(raw_hex) if raw_hex else b""
        if typ in NUMERIC_TYPES:
            return ("number", Decimal(int.from_bytes(raw, "big")
                                      if raw else 0))
        return ("string", raw)
    if kind == "string":
        raw = bytes.fromhex(raw_hex) if raw_hex else b""
        if typ == "bit":
            return ("number", Decimal(int.from_bytes(raw, "big")
                                      if raw else 0))
        return ("string", raw)
    if kind == "number":
        text = bytes.fromhex(raw_hex).decode()
        sign = 1
        t = text
        if t[:1] in "+-":
            sign = -1 if t[0] == "-" else 1
            t = t[1:]
        if t.lower().startswith("0x"):
            return ("number", Decimal(sign * int(t, 16)))
        if t.lower().startswith("0b"):
            return ("number", Decimal(sign * int(t, 2)))
        return ("number", Decimal(text))
    if kind == "bool":
        raw = bytes.fromhex(raw_hex)
        if typ == "bit":
            return ("number", Decimal(1 if raw == b"1" else 0))
        return ("bool", raw)
    assert kind in ("null", "default") and raw_hex == "-"
    return (kind, None)


def parse_config_oracle(text):
    keys, fks, db_map = {}, [], {}
    if not text:
        return keys, fks, db_map
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if parts[0] == "key":
            db, table = parts[1].split(".")
            keys[(db, table)] = parts[2].split(",")
        elif parts[0] == "fk":
            c = parts[1].split(".")
            p = parts[2].split(".")
            fks.append(((c[0], c[1], c[2]), (p[0], p[1], p[2])))
        elif parts[0] == "db":
            old, new = parts[1].split("=", 1)
            db_map[old] = new
    return keys, fks, db_map


def load_stream(path):
    """-> dict(version, parser, schema, rows, receipt_rows)
    schema {(db,table): {cols, order, pk, fks, indexes,
                         unmodeled, unknown, engine}}
    fks: [(meta, [(ccol,(pdb,ptable),pcol), ...])]
    rows {(db,table): {row_no: {col: canonical}}}"""
    schema, tables, parser, version = {}, {}, "", 0
    receipt_rows = {}
    skipped_items = []
    bad_value_tables = set()
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n").rstrip("\r")
            if not line:
                continue
            flds = line.split("\t")
            if flds[0] == "!blood-delta-stream":
                version = int(flds[1])
                parser = f"{flds[2]}/{flds[3]}"
            elif flds[0] == "!schema":
                db = bytes.fromhex(flds[1]).decode()
                table = bytes.fromhex(flds[2]).decode()
                cols, order = {}, []
                for entry in flds[3].split(","):
                    name_h, type_h = entry.split(":")
                    name = bytes.fromhex(name_h).decode(
                        "utf-8", "surrogateescape")
                    cols[name] = normalize_desc(
                        bytes.fromhex(type_h).decode())
                    order.append(name)
                pk = [] if flds[4] == "-" else [
                    bytes.fromhex(h).decode(
                        "utf-8", "surrogateescape")
                    for h in flds[4].split(",")]
                fks = []
                if flds[5] != "-":
                    for group in flds[5].split(";"):
                        meta = ""
                        if "#" in group:
                            meta_h, group = group.split("#", 1)
                            meta = bytes.fromhex(meta_h).decode()
                        pairs = []
                        for pair in group.split(","):
                            child_h, ref = pair.split(">")
                            pdb_h, pt_h, pc_h = ref.split(".")
                            pairs.append((
                                bytes.fromhex(child_h).decode(
                                    "utf-8", "surrogateescape"),
                                (bytes.fromhex(pdb_h).decode(),
                                 bytes.fromhex(pt_h).decode()),
                                bytes.fromhex(pc_h).decode(
                                    "utf-8", "surrogateescape")))
                        fks.append((meta, pairs))
                indexes = [] if flds[6] == "-" else [
                    bytes.fromhex(h).decode()
                    for h in flds[6].split(";")]
                unmodeled, engine, unknown = [], None, True
                if len(flds) > 7:
                    unknown = False
                    if flds[7] != "-":
                        for tok in flds[7].split(","):
                            if tok.startswith("engine="):
                                engine = tok[7:]
                            else:
                                unmodeled.append(tok)
                schema[(db, table)] = {
                    "cols": cols, "order": order, "pk": pk,
                    "fks": fks, "indexes": indexes,
                    "unmodeled": unmodeled, "unknown": unknown,
                    "engine": engine}
            elif flds[0] == "!skip":
                skipped_items.append((
                    bytes.fromhex(flds[1]).decode(),
                    bytes.fromhex(flds[2]).decode(), flds[3]))
            elif flds[0] == "!drop":
                db = bytes.fromhex(flds[1]).decode()
                table = bytes.fromhex(flds[2]).decode()
                schema.pop((db, table), None)
            elif flds[0] == "!receipt":
                for fld in flds:
                    if fld.startswith("rows=") \
                            and fld != "rows=-":
                        for entry in fld[5:].split(","):
                            lhs, n = entry.rsplit(":", 1)
                            db_h, t_h = lhs.split(".")
                            receipt_rows[(
                                bytes.fromhex(db_h).decode(),
                                bytes.fromhex(t_h).decode())] = \
                                int(n)
            elif flds[0].startswith("!"):
                continue
            else:
                dbh, th, ch, row, kind, val = flds
                db = bytes.fromhex(dbh).decode()
                table = bytes.fromhex(th).decode()
                col = bytes.fromhex(ch).decode(
                    "utf-8", "surrogateescape")
                if kind in ("string", "bytes") \
                        and len(val) // 2 > 262144:
                    bad_value_tables.add((db, table))
                if kind == "number" and len(val) // 2 > 8192:
                    bad_value_tables.add((db, table))
                typ = schema.get((db, table), {}).get(
                    "cols", {}).get(col, "")
                tables.setdefault((db, table), {}).setdefault(
                    int(row), {})[col] = canon(kind, val, typ)
    return {"version": version, "parser": parser,
            "schema": schema, "rows": tables,
            "receipt_rows": receipt_rows,
            "skipped_items": skipped_items,
            "bad_value_tables": bad_value_tables}


def name_out(s):
    try:
        s.encode("utf-8")
        raw = s.encode("utf-8", "surrogateescape")
        raw.decode("utf-8")
        return s
    except (UnicodeEncodeError, UnicodeDecodeError):
        return "hex:" + s.encode(
            "utf-8", "surrogateescape").hex()


def unique_candidate(desc, specs):
    """UNIQUE NOT NULL fallback candidate columns or None.
    specs: schema dicts for sides carrying the table."""
    if not desc.startswith("unique:"):
        return None
    rest = desc[len("unique:"):]
    parts = rest.split(":")
    if len(parts) < 2:
        return None
    col_hexes = parts[1].split(",")
    cols = []
    for h in col_hexes:
        if h.endswith(" desc"):
            h = h[:-5]
        if "(" in h or " " in h or not h:
            return None
        try:
            cols.append(bytes.fromhex(h).decode(
                "utf-8", "surrogateescape"))
        except ValueError:
            return None
    if len(set(cols)) != len(cols) or len(cols) > 32:
        return None
    for spec in specs:
        for c in cols:
            desc_c = spec["cols"].get(c)
            if desc_c is None or "notnull" not in \
                    desc_c.split(" "):
                return None
    return cols


def oracle(config_text, old_path, new_path, strict=False,
           db_map=None, db_name=None):
    cfg_keys, cfg_fks, cfg_db_map = parse_config_oracle(
        config_text)
    maps = dict(cfg_db_map)
    if db_map:
        maps.update(db_map)
    snaps = [load_stream(old_path), load_stream(new_path)]

    def remap(snap, mapping):
        if not mapping:
            return snap
        def rn(db):
            return mapping.get(db, db)
        schema = {}
        for (db, t), spec in snap["schema"].items():
            spec = dict(spec)
            spec["fks"] = [
                (meta, [(cc, (rn(pdb), pt), pc)
                        for cc, (pdb, pt), pc in pairs])
                for meta, pairs in spec["fks"]]
            schema[(rn(db), t)] = spec
        rows = {(rn(db), t): r
                for (db, t), r in snap["rows"].items()}
        receipt = {(rn(db), t): n
                   for (db, t), n in
                   snap["receipt_rows"].items()}
        items = [(rn(db), n, r)
                 for db, n, r in snap["skipped_items"]]
        bad = {(rn(db), t)
               for db, t in snap["bad_value_tables"]}
        return {**snap, "schema": schema, "rows": rows,
                "receipt_rows": receipt,
                "skipped_items": items,
                "bad_value_tables": bad}

    if db_name:
        for i in (0, 1):
            dbs = {db for db, _t in snaps[i]["schema"]}
            assert len(dbs) <= 1, "oracle --db multi-db"
            if dbs:
                snaps[i] = remap(snaps[i],
                                 {dbs.pop(): db_name})
    elif maps:
        snaps[0] = remap(snaps[0], maps)
    schemas = [s["schema"] for s in snaps]
    all_tables = sorted(set(schemas[0]) | set(schemas[1]))
    eff_keys, key_source, skipped = {}, {}, {}
    for t in all_tables:
        present = [t in schemas[0], t in schemas[1]]
        if t in cfg_keys:
            eff_keys[t], key_source[t] = cfg_keys[t], "config"
        else:
            pk = schemas[0][t]["pk"] if present[0] \
                else schemas[1][t]["pk"]
            if pk:
                eff_keys[t] = pk
                key_source[t] = "primary_key"
            else:
                specs = [schemas[i][t] for i in (0, 1)
                         if present[i]]
                cand = []
                descs = []
                for spec in specs:
                    for d in spec["indexes"]:
                        if d not in descs:
                            descs.append(d)
                for d in descs:
                    cols = unique_candidate(d, specs)
                    if cols:
                        common = all(
                            d in schemas[i][t]["indexes"]
                            for i in (0, 1) if present[i]) \
                            and all(present)
                        cand.append((not common, len(cols), d,
                                     cols))
                if cand:
                    cand.sort(key=lambda x: x[:3])
                    eff_keys[t] = cand[0][3]
                    key_source[t] = "unique_not_null"
                elif all(present) and \
                        snaps[0]["receipt_rows"].get(t, 0) > 0 \
                        and snaps[1]["receipt_rows"].get(
                            t, 0) > 0:
                    eff_keys[t], key_source[t] = [], "none"
                    skipped[t] = "no_key"
                else:
                    eff_keys[t] = []
                    key_source[t] = "none_empty_or_one_sided"
        for i in (0, 1):
            spec = schemas[i].get(t)
            if spec and "unsupported_charset" \
                    in spec["unmodeled"]:
                skipped[t] = "unsupported_charset"
        if skipped.get(t) != "unsupported_charset" and any(
                t in snaps[i]["bad_value_tables"]
                for i in (0, 1)):
            skipped[t] = "value_too_large"
    tables_out = []
    totals = dict(added=0, deleted=0, changed=0, unchanged=0,
                  rows_old=0, rows_new=0, orphans_old=0,
                  orphans_new=0, skipped_tables=0,
                  skipped_items=0)
    for (db, table) in all_tables:
        t = (db, table)
        old_list = list(snaps[0]["rows"].get(t, {}).values())
        new_list = list(snaps[1]["rows"].get(t, {}).values())
        rows_old = snaps[0]["receipt_rows"].get(
            t, len(old_list)) if t in schemas[0] else 0
        rows_new = snaps[1]["receipt_rows"].get(
            t, len(new_list)) if t in schemas[1] else 0
        changed_cols = {}
        if t in skipped:
            added = deleted = changed = unchanged = 0
        elif not eff_keys[t]:
            added, deleted = len(new_list), len(old_list)
            changed = unchanged = 0
        else:
            def keyed(rows):
                out = {}
                for row in rows:
                    k = tuple(row[c] for c in eff_keys[t])
                    assert k not in out, "oracle: duplicate key"
                    out[k] = row
                return out
            old_rows, new_rows = keyed(old_list), keyed(new_list)
            added = len(set(new_rows) - set(old_rows))
            deleted = len(set(old_rows) - set(new_rows))
            changed = unchanged = 0
            for k in set(old_rows) & set(new_rows):
                o, n = old_rows[k], new_rows[k]
                diff = [c for c in set(o) & set(n)
                        if o[c] != n[c]]
                if diff:
                    changed += 1
                    for c in diff:
                        changed_cols[c] = \
                            changed_cols.get(c, 0) + 1
                else:
                    unchanged += 1
        spec_o = schemas[0].get(t)
        spec_n = schemas[1].get(t)
        tables_out.append({
            "db": db, "table": table, "added": added,
            "deleted": deleted, "changed": changed,
            "unchanged": unchanged, "rows_old": rows_old,
            "rows_new": rows_new,
            "present_old": spec_o is not None,
            "present_new": spec_n is not None,
            "key_columns": [name_out(c) for c in eff_keys[t]],
            "key_source": key_source[t],
            "skipped": t in skipped,
            "skip_reason": skipped.get(t),
            "unmodeled_old": spec_o["unmodeled"]
                if spec_o else [],
            "unmodeled_new": spec_n["unmodeled"]
                if spec_n else [],
            "unmodeled_unknown_old": bool(
                spec_o and spec_o["unknown"]),
            "unmodeled_unknown_new": bool(
                spec_n and spec_n["unknown"]),
            "engine_old": spec_o["engine"] if spec_o else None,
            "engine_new": spec_n["engine"] if spec_n else None,
            "column_order_old": [name_out(c) for c in
                                 spec_o["order"]]
                if spec_o else [],
            "column_order_new": [name_out(c) for c in
                                 spec_n["order"]]
                if spec_n else [],
            "changed_columns": [
                {"column": name_out(c), "rows": changed_cols[c]}
                for c in sorted(changed_cols,
                                key=lambda c: c.encode(
                                    "utf-8", "surrogateescape"))],
        })
        totals["added"] += added
        totals["deleted"] += deleted
        totals["changed"] += changed
        totals["unchanged"] += unchanged
        totals["rows_old"] += rows_old
        totals["rows_new"] += rows_new

    def cols_of(schema):
        return {(db, t, c): typ
                for (db, t), spec in schema.items()
                for c, typ in spec["cols"].items()}

    co, cn = cols_of(schemas[0]), cols_of(schemas[1])
    both = sorted(set(schemas[0]) & set(schemas[1]))

    def order_changed(t):
        o = [c for c in schemas[0][t]["order"]
             if c in schemas[1][t]["cols"]]
        n = [c for c in schemas[1][t]["order"]
             if c in schemas[0][t]["cols"]]
        return o != n

    schema_out = {
        "tables_added": [{"db": d, "table": t} for d, t in
                         sorted(set(schemas[1])
                                - set(schemas[0]))],
        "tables_removed": [{"db": d, "table": t} for d, t in
                           sorted(set(schemas[0])
                                  - set(schemas[1]))],
        "columns_added": [
            {"db": d, "table": t, "column": name_out(c)}
            for d, t, c in sorted(set(cn) - set(co))],
        "columns_removed": [
            {"db": d, "table": t, "column": name_out(c)}
            for d, t, c in sorted(set(co) - set(cn))],
        "columns_changed": [
            {"db": d, "table": t, "column": name_out(c),
             "old_type": co[(d, t, c)], "new_type": cn[(d, t, c)]}
            for d, t, c in sorted(set(co) & set(cn))
            if co[(d, t, c)] != cn[(d, t, c)]],
        "keys_changed": [
            {"db": d, "table": t,
             "old_key": [name_out(c)
                         for c in schemas[0][(d, t)]["pk"]],
             "new_key": [name_out(c)
                         for c in schemas[1][(d, t)]["pk"]]}
            for d, t in both
            if schemas[0][(d, t)]["pk"]
            != schemas[1][(d, t)]["pk"]],
        "column_order_changed": [
            {"db": d, "table": t,
             "old_order": [name_out(c) for c in
                           schemas[0][(d, t)]["order"]],
             "new_order": [name_out(c) for c in
                           schemas[1][(d, t)]["order"]]}
            for d, t in both if order_changed((d, t))],
        "unmodeled_added": [
            {"db": d, "table": t, "feature": f}
            for d, t in both
            for f in schemas[1][(d, t)]["unmodeled"]
            if f not in schemas[0][(d, t)]["unmodeled"]],
        "unmodeled_removed": [
            {"db": d, "table": t, "feature": f}
            for d, t in both
            for f in schemas[0][(d, t)]["unmodeled"]
            if f not in schemas[1][(d, t)]["unmodeled"]],
        "engines_changed": [
            {"db": d, "table": t,
             "old_engine": schemas[0][(d, t)]["engine"],
             "new_engine": schemas[1][(d, t)]["engine"]}
            for d, t in both
            if schemas[0][(d, t)]["engine"]
            and schemas[1][(d, t)]["engine"]
            and schemas[0][(d, t)]["engine"]
            != schemas[1][(d, t)]["engine"]],
    }
    # FK union: identity is endpoint + constraint name
    # (v5); an unknown name (legacy stream / config FK)
    # matches by endpoint and adopts the known name. v6:
    # old-only / new-only constraints at one endpoint then
    # pair (equal names first, then equal ON DELETE /
    # ON UPDATE rule, then sorted name) so a name-only
    # change is one foreign_keys_renamed entry and a
    # name+rule change is one meta change naming both;
    # only unpaired constraints are added / removed.
    def constraint_name(meta):
        if not meta:
            return None
        name_hex = meta.split("|")[0]
        if name_hex == "-":
            return ""
        return bytes.fromhex(name_hex).decode(
            "utf-8", "surrogateescape")

    def meta_suffix(meta):
        return meta.split("|", 1)[1] if "|" in meta else ""

    def name_bytes(name):
        return (name or "").encode("utf-8", "surrogateescape")

    fk_entries, comp_entries = [], []

    def fk_register(entries, endpoint, meta, side):
        name = constraint_name(meta)
        fallback = None
        for e in entries:
            if e["endpoint"] != endpoint:
                continue
            if name is not None and e["name"] is not None \
                    and e["name"] == name:
                e["present"][side] = True
                e["meta"][side] = meta
                e["names"][side] = name
                return
            if fallback is None and not e["present"][side] \
                    and (name is None or e["name"] is None):
                fallback = e
        if fallback is not None:
            if fallback["name"] is None:
                fallback["name"] = name
            fallback["present"][side] = True
            fallback["meta"][side] = meta
            fallback["names"][side] = name
            return
        e = {"endpoint": endpoint, "name": name,
             "names": [None, None],
             "present": [False, False], "meta": ["", ""]}
        e["present"][side] = True
        e["meta"][side] = meta
        e["names"][side] = name
        entries.append(e)

    for key in cfg_fks:
        fk_entries.append({"endpoint": key, "name": None,
                           "names": [None, None],
                           "present": [False, False],
                           "meta": ["", ""]})
    for i, schema in enumerate(schemas):
        for (db, table), spec in schema.items():
            for meta, group in spec["fks"]:
                if len(group) == 1:
                    ccol, (pdb, ptable), pcol = group[0]
                    fk_register(
                        fk_entries,
                        ((db, table, ccol), (pdb, ptable, pcol)),
                        meta, i)
                else:
                    fk_register(
                        comp_entries,
                        ((db, table,
                          tuple(g[0] for g in group)),
                         (group[0][1][0], group[0][1][1],
                          tuple(g[2] for g in group))),
                        meta, i)

    def fk_pair_renames(entries):
        olds = [e for e in entries
                if e["present"] == [True, False]
                and e["names"][0] is not None]
        news = [e for e in entries
                if e["present"] == [False, True]
                and e["names"][1] is not None]
        olds.sort(key=lambda e: name_bytes(e["names"][0]))
        paired_new = set()
        absorbed = set()
        for phase in range(3):
            for o in olds:
                if o["present"][1]:
                    continue
                candidates = []
                for n in news:
                    if id(n) in paired_new:
                        continue
                    if n["endpoint"] != o["endpoint"]:
                        continue
                    if phase == 0 and \
                            n["names"][1] != o["names"][0]:
                        continue
                    if phase == 1 and not (
                            o["meta"][0] and n["meta"][1]
                            and meta_suffix(o["meta"][0])
                            == meta_suffix(n["meta"][1])):
                        continue
                    candidates.append(n)
                if not candidates:
                    continue
                candidates.sort(
                    key=lambda e: name_bytes(e["names"][1]))
                n = candidates[0]
                paired_new.add(id(n))
                absorbed.add(id(n))
                o["present"][1] = True
                o["meta"][1] = n["meta"][1]
                o["names"][1] = n["names"][1]
                o["name"] = n["names"][1]
        return [e for e in entries if id(e) not in absorbed]

    fk_entries = fk_pair_renames(fk_entries)
    comp_entries = fk_pair_renames(comp_entries)

    def fk_sort_key(e):
        c, pp = e["endpoint"]
        return (c, pp, name_bytes(e["name"]))

    fk_entries.sort(key=fk_sort_key)
    comp_entries.sort(key=fk_sort_key)

    def fk_entry(c, pp, name):
        return {"child": {"db": c[0], "table": c[1],
                          "column": name_out(c[2])},
                "parent": {"db": pp[0], "table": pp[1],
                           "column": name_out(pp[2])},
                "constraint": name_out(name) if name else None}

    def comp_entry(c, pp, name):
        return {"child": {"db": c[0], "table": c[1],
                          "columns": [name_out(x)
                                      for x in c[2]]},
                "parent": {"db": pp[0], "table": pp[1],
                           "columns": [name_out(x)
                                       for x in pp[2]]},
                "constraint": name_out(name) if name else None}

    def fk_renamed(e):
        return (all(e["present"])
                and e["names"][0] is not None
                and e["names"][1] is not None
                and e["names"][0] != e["names"][1]
                and e["meta"][0] and e["meta"][1]
                and meta_suffix(e["meta"][0])
                == meta_suffix(e["meta"][1]))

    def fk_meta_changed(e):
        return (all(e["present"])
                and e["meta"][0] and e["meta"][1]
                and meta_suffix(e["meta"][0])
                != meta_suffix(e["meta"][1]))

    def renamed_entry(base, e):
        out = {k: v for k, v in base.items()
               if k != "constraint"}
        out["constraint_old"] = \
            name_out(e["names"][0]) if e["names"][0] else None
        out["constraint_new"] = \
            name_out(e["names"][1]) if e["names"][1] else None
        out["old_meta"] = e["meta"][0]
        out["new_meta"] = e["meta"][1]
        return out

    def meta_entry(base, e):
        return {**base,
                "constraint_old":
                    name_out(e["names"][0])
                    if e["names"][0] else None,
                "constraint_new":
                    name_out(e["names"][1])
                    if e["names"][1] else None,
                "old_meta": e["meta"][0],
                "new_meta": e["meta"][1]}

    schema_out["foreign_keys_added"] = [
        fk_entry(e["endpoint"][0], e["endpoint"][1], e["name"])
        for e in fk_entries
        if e["present"][1] and not e["present"][0]]
    schema_out["foreign_keys_removed"] = [
        fk_entry(e["endpoint"][0], e["endpoint"][1], e["name"])
        for e in fk_entries
        if e["present"][0] and not e["present"][1]]
    schema_out["foreign_keys_renamed"] = [
        renamed_entry(
            fk_entry(e["endpoint"][0], e["endpoint"][1],
                     e["name"]), e)
        for e in fk_entries if fk_renamed(e)]
    schema_out["foreign_key_meta_changed"] = [
        meta_entry(
            fk_entry(e["endpoint"][0], e["endpoint"][1],
                     e["name"]), e)
        for e in fk_entries if fk_meta_changed(e)]
    schema_out["composite_foreign_keys_added"] = [
        comp_entry(e["endpoint"][0], e["endpoint"][1],
                   e["name"])
        for e in comp_entries
        if e["present"][1] and not e["present"][0]]
    schema_out["composite_foreign_keys_removed"] = [
        comp_entry(e["endpoint"][0], e["endpoint"][1],
                   e["name"])
        for e in comp_entries
        if e["present"][0] and not e["present"][1]]
    schema_out["composite_foreign_keys_renamed"] = [
        renamed_entry(
            comp_entry(e["endpoint"][0], e["endpoint"][1],
                       e["name"]), e)
        for e in comp_entries if fk_renamed(e)]
    schema_out["composite_foreign_key_meta_changed"] = [
        meta_entry(
            comp_entry(e["endpoint"][0], e["endpoint"][1],
                       e["name"]), e)
        for e in comp_entries if fk_meta_changed(e)]
    # indexes: multiset diff per table (reorder is not a
    # diff); a name-only change at one definition pairs as
    # one indexes_renamed entry (v6, like fk_renamed)
    from collections import Counter

    def idx_parse(desc):
        parts = desc.split(":", 2)
        if len(parts) != 3:
            return None
        kind, name_field, rest = parts
        definition = f"{kind}:{rest}"
        if name_field == "-":
            return (definition, None)
        try:
            name = bytes.fromhex(name_field).decode(
                "utf-8", "surrogateescape")
        except ValueError:
            return None
        return (definition, name)

    idx_added, idx_removed, idx_renamed = [], [], []
    for (db, table) in all_tables:
        old_idx = Counter(schemas[0].get(
            (db, table), {}).get("indexes", []))
        new_idx = Counter(schemas[1].get(
            (db, table), {}).get("indexes", []))
        left_old = list((old_idx - new_idx).elements())
        left_new = list((new_idx - old_idx).elements())

        def idx_sort_key(desc):
            parsed = idx_parse(desc)
            if parsed is None:
                return (desc, b"", desc)
            return (parsed[0], name_bytes(parsed[1]), desc)

        left_old.sort(key=idx_sort_key)
        left_new.sort(key=idx_sort_key)
        paired_new = [False] * len(left_new)
        table_renamed, table_removed = [], []
        # v7/v9 follows_foreign_key: FK (single or
        # composite) on this table whose constraint name
        # changed -- name-only rename (v7) or rename plus
        # rule change (v9 meta-changed) -- whose constraint
        # old/new names equal the index old/new names and
        # whose child columns equal the index plain key
        # columns
        def follows_fk(old_name, new_name, desc):
            if not old_name or not new_name:
                return None
            parts = desc.split(":", 2)
            if len(parts) != 3:
                return None
            cols = []
            for part in parts[2].split(":")[0].split(","):
                if part.endswith(" desc"):
                    part = part[:-5]
                if "(" in part or " " in part or not part:
                    return None
                try:
                    cols.append(bytes.fromhex(part).decode(
                        "utf-8", "surrogateescape"))
                except ValueError:
                    return None
            for entries in (fk_entries, comp_entries):
                for e in entries:
                    if not (fk_renamed(e)
                            or fk_meta_changed(e)):
                        continue
                    if not e["names"][0] \
                            or not e["names"][1] \
                            or e["names"][0] \
                            == e["names"][1]:
                        continue
                    (cdb, ct, ccols), _pp = e["endpoint"]
                    child = [ccols] if isinstance(
                        ccols, str) else list(ccols)
                    if (cdb, ct) == (db, table) \
                            and e["names"][0] == old_name \
                            and e["names"][1] == new_name \
                            and child == cols:
                        return name_out(new_name)
            return None

        for desc in left_old:
            parsed = idx_parse(desc)
            hit = None
            if parsed is not None:
                for j, ndesc in enumerate(left_new):
                    if paired_new[j]:
                        continue
                    nparsed = idx_parse(ndesc)
                    if nparsed is not None and \
                            nparsed[0] == parsed[0]:
                        hit = j
                        break
            if hit is None:
                table_removed.append(desc)
            else:
                paired_new[hit] = True
                nparsed = idx_parse(left_new[hit])
                table_renamed.append({
                    "_sort": (name_bytes(parsed[1]),
                              name_bytes(nparsed[1]), desc),
                    "db": db, "table": table,
                    "old_name": name_out(parsed[1])
                        if parsed[1] else None,
                    "new_name": name_out(nparsed[1])
                        if nparsed[1] else None,
                    "old_index": desc,
                    "new_index": left_new[hit],
                    "follows_foreign_key": follows_fk(
                        parsed[1], nparsed[1], desc)})
        table_renamed.sort(key=lambda e: e["_sort"])
        for e in table_renamed:
            del e["_sort"]
        idx_renamed.extend(table_renamed)
        for desc in sorted(
                d for j, d in enumerate(left_new)
                if not paired_new[j]):
            idx_added.append({"db": db, "table": table,
                              "index": desc})
        for desc in sorted(table_removed):
            idx_removed.append({"db": db, "table": table,
                                "index": desc})
    schema_out["indexes_added"] = idx_added
    schema_out["indexes_removed"] = idx_removed
    schema_out["indexes_renamed"] = idx_renamed
    fk_out = []
    fk_skipped_any = False
    for e in fk_entries:
        (cdb, ct, cc), (pdb, pt, pc) = e["endpoint"]
        entry = fk_entry((cdb, ct, cc), (pdb, pt, pc),
                         e["name"])
        # constraint moves after skipped in delta's output;
        # dict equality does not care about key order
        fk_skip = (cdb, ct) in skipped or (pdb, pt) in skipped
        fk_skipped_any = fk_skipped_any or fk_skip
        for i, label in enumerate(["old", "new"]):
            orphans = nonnull = 0
            if not fk_skip:
                tables = snaps[i]["rows"]
                parents = {row[pc] for row in
                           tables.get((pdb, pt), {}).values()
                           if pc in row
                           and row[pc][0] != "null"}
                for row in tables.get((cdb, ct), {}).values():
                    if cc not in row:
                        continue
                    v = row[cc]
                    if v[0] == "null":
                        continue
                    nonnull += 1
                    if v not in parents:
                        orphans += 1
            entry[f"orphans_{label}"] = orphans
            entry[f"child_nonnull_{label}"] = nonnull
            totals[f"orphans_{label}"] += orphans
        entry["present_old"], entry["present_new"] = \
            e["present"]
        entry["skipped"] = fk_skip
        entry["constraint_old"] = \
            name_out(e["names"][0]) if e["names"][0] else None
        entry["constraint_new"] = \
            name_out(e["names"][1]) if e["names"][1] else None
        fk_out.append(entry)
    # skipped items (view/trigger), deduped per side
    item_map = {}
    for i in (0, 1):
        for db, name, reason in snaps[i]["skipped_items"]:
            ent = item_map.setdefault(
                (db, name, reason),
                {"db": db, "name": name, "reason": reason,
                 "present_old": False, "present_new": False})
            ent["present_old" if i == 0
                else "present_new"] = True
    skipped_items_out = [item_map[k]
                         for k in sorted(item_map)]
    totals["skipped_tables"] = len(skipped)
    totals["skipped_items"] = len(skipped_items_out)
    # v7/v9 rows_identical tri-state: false as soon as
    # any table or column is added or removed (v9; a
    # renamed column/table is removed+added, row matching
    # itself compares only common columns), if compared
    # rows provably differ, or if a skipped table's
    # receipt counts differ; null if a table was skipped
    # (equal counts) and nothing else provably differs
    # (false outranks null); else true. No exit code
    # effect (oracle exit is derived by callers from
    # identical/complete as before).
    skipped_counts_differ = any(
        (snaps[0]["receipt_rows"].get(t, 0)
         if t in schemas[0] else 0)
        != (snaps[1]["receipt_rows"].get(t, 0)
            if t in schemas[1] else 0)
        for t in skipped)
    shape_changed = any(schema_out[k] for k in (
        "tables_added", "tables_removed",
        "columns_added", "columns_removed"))
    if totals["added"] + totals["deleted"] \
            + totals["changed"] > 0 \
            or shape_changed \
            or skipped_counts_differ:
        rows_identical = False
    elif skipped:
        rows_identical = None
    else:
        rows_identical = True
    identical_modeled = (
        not skipped and not skipped_items_out
        and totals["added"] + totals["deleted"]
        + totals["changed"] == 0
        and not any(schema_out.values()))
    full_unknown = any(
        (spec_o and (spec_o["unmodeled"] or spec_o["unknown"]))
        or (spec_n and (spec_n["unmodeled"]
                        or spec_n["unknown"]))
        for spec_o, spec_n in
        ((schemas[0].get(t), schemas[1].get(t))
         for t in all_tables))
    full_unknown = full_unknown or bool(skipped_items_out)
    complete = not full_unknown and not skipped \
        and not fk_skipped_any and not skipped_items_out
    return {"identical": identical_modeled and complete,
            "identical_modeled": identical_modeled,
            "rows_identical": rows_identical,
            "complete": complete,
            "full_schema_unknown": full_unknown,
            "stream_version": max(snaps[0]["version"],
                                  snaps[1]["version"]),
            "stream_versions": {"old": snaps[0]["version"],
                                "new": snaps[1]["version"]},
            "inputs_complete": True,
            "strict": strict,
            "receipt_verification":
                "stream_self_consistency_only",
            "receipt_scope":
                "stream_sha256, records, tables and per-table "
                "rows verified against the stream body; "
                "input_sha256 format-checked only, not "
                "verified against the dump; receipt is not a "
                "signature or authenticity proof",
            "parser_pin": "blood-mask/9",
            "schema_scope": "modeled_only",
            "schema_modeled": [
                "tables", "columns", "column_order",
                "column_types", "enum_set_members",
                "auto_increment", "defaults", "primary_keys",
                "unique_and_other_indexes", "foreign_keys",
                "foreign_key_names_and_actions", "engine"],
            "schema_unmodeled": list(UNMODELED),
            "schema_ignored": list(IGNORED),
            "unmodeled_presence":
                "per-table presence only; contents not "
                "compared, presence makes complete=false and "
                "full_schema_unknown=true; --strict refuses",
            "keys_compared_by": "bytes",
            "value_equality": "typed canonical; string and bytes "
                              "exact bytes, no collation",
            "parsers": {"old": snaps[0]["parser"],
                        "new": snaps[1]["parser"]},
            "totals": totals, "tables": tables_out,
            "schema": schema_out,
            "skipped_tables": [
                {"db": d, "table": t, "reason": skipped[(d, t)],
                 "rows_old": ro, "rows_new": rn,
                 "row_counts_differ": ro != rn,
                 "note": ("receipt row counts differ: rows "
                          "provably differ, contents not "
                          "compared") if ro != rn else None}
                for d, t in sorted(skipped)
                for ro, rn in [(
                    snaps[0]["receipt_rows"].get((d, t), 0)
                    if (d, t) in schemas[0] else 0,
                    snaps[1]["receipt_rows"].get((d, t), 0)
                    if (d, t) in schemas[1] else 0)]],
            "skipped_items": skipped_items_out,
            "foreign_keys": fk_out}


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


def gate():
    tmp = tempfile.mkdtemp(prefix="delta-gate-", dir=HERE)
    try:
        old_snap, new_snap, schema_old, schema_new = scenario()
        old_lines = emit(old_snap, schema_old)
        new_lines = emit(new_snap, schema_new)
        cfg = os.path.join(tmp, "config.txt")
        oldp = os.path.join(tmp, "old.snap")
        newp = os.path.join(tmp, "new.snap")
        with open(cfg, "w") as f:
            f.write(CONFIG)
        write_lines(oldp, old_lines)
        write_lines(newp, new_lines)

        p = run_delta(["--config", cfg, oldp, newp], tmp)
        check(p.returncode == 1,
              f"want exit 1, got {p.returncode}: {p.stderr}")
        got = json.loads(p.stdout)
        want = oracle(CONFIG, oldp, newp)
        check(got == want,
              "JSON != oracle\n got: %s\nwant: %s" % (
                  json.dumps(got, indent=1, sort_keys=True),
                  json.dumps(want, indent=1, sort_keys=True)))
        t = got["totals"]
        check(t == {"added": 6, "deleted": 6, "changed": 7,
                    "unchanged": 5, "rows_old": 18, "rows_new": 18,
                    "orphans_old": 1, "orphans_new": 3,
                    "skipped_tables": 0, "skipped_items": 0},
              f"known totals mismatch: {t}")
        check(got["keys_compared_by"] == "bytes"
              and got["inputs_complete"] is True
              and got["stream_version"] == 4
              and got["parser_pin"] == "blood-mask/9"
              and got["receipt_verification"]
                  == "stream_self_consistency_only"
              and "not verified against the dump"
                  in got["receipt_scope"]
              and "not a signature" in got["receipt_scope"]
              and got["schema_scope"] == "modeled_only"
              and "defaults" in got["schema_modeled"]
              and "unique_and_other_indexes"
                  in got["schema_modeled"]
              and "check_constraints"
                  in got["schema_unmodeled"]
              and got["schema_ignored"] == IGNORED,
              "meta fields")
        users = [x for x in got["tables"]
                 if x["table"] == "users"][0]
        check((users["added"], users["deleted"], users["changed"],
               users["unchanged"]) == (1, 1, 4, 1), f"users {users}")
        check({c["column"]: c["rows"]
               for c in users["changed_columns"]}
              == {"active": 1, "data": 1, "misc": 2, "name": 1,
                  "note": 4}, "users changed_columns")
        check(got["schema"]["tables_added"]
              == [{"db": "synthetic", "table": "audit"}],
              "tables_added")
        check(got["schema"]["tables_removed"]
              == [{"db": "synthetic", "table": "old_table"}],
              "tables_removed")
        audit = [x for x in got["tables"]
                 if x["table"] == "audit"][0]
        check(audit["present_old"] is False
              and audit["present_new"] is True, "audit present")
        print("ok main scenario == oracle, known totals match")

        # schema PK/FKs alone (no config): same report except
        # key_source says primary_key, not config
        pn = run_delta([oldp, newp], tmp)
        gn = json.loads(pn.stdout)
        check(pn.returncode == 1
              and gn["totals"] == got["totals"]
              and gn["schema"] == got["schema"]
              and all(x["key_source"] == "primary_key"
                      for x in gn["tables"])
              and all(x["key_source"] == "config"
                      for x in got["tables"]
                      if x["table"] != "audit"),
              "no-config (schema keys) report differs")
        print("ok no-config schema-key run (key_source aside)")

        # shuffled value lines (re-sealed) + tiny chunks
        rng = random.Random(20261227)
        def shuffled(lines):
            head = [ln for ln in lines if ln.startswith("!")]
            vals = [ln for ln in lines if not ln.startswith("!")]
            rng.shuffle(vals)
            body = head[:-1] + vals  # drop receipt, reseal
            return reseal(body)
        write_lines(oldp, shuffled(old_lines))
        write_lines(newp, shuffled(new_lines))
        p2 = run_delta(["--config", cfg, "--chunk-rows", "3",
                        oldp, newp], tmp)
        check(p2.returncode == 1 and p2.stdout == p.stdout,
              "shuffled/chunked JSON bytes differ")
        p3 = run_delta(["--config", cfg, "--chunk-rows", "1",
                        oldp, newp], tmp)
        check(p3.returncode == 1 and p3.stdout == p.stdout,
              "chunk-rows 1 JSON bytes differ")
        print("ok shuffled values (re-sealed) + chunk-rows 3/1")

        # CSV
        write_lines(oldp, old_lines)
        write_lines(newp, new_lines)
        pc = run_delta(["--config", cfg, "--csv", oldp, newp], tmp)
        check(pc.returncode == 1, "csv exit")
        rows = list(csv.DictReader(io.StringIO(pc.stdout)))
        tot = {r["metric"]: int(r["value"]) for r in rows
               if r["section"] == "total"}
        check(tot["added"] == 6 and tot["deleted"] == 6
              and tot["changed"] == 7 and tot["identical"] == 0,
              f"csv totals {tot}")
        check(any(r["section"] == "meta"
                  and r["metric"] == "keys_compared_by_bytes"
                  and r["value"] == "1" for r in rows), "csv meta")
        for metric, value in (
                ("stream_version", "4"),
                ("receipt_self_consistency_only", "1"),
                ("parser_pinned_blood_mask_9", "1"),
                ("schema_modeled_only", "1")):
            check(any(r["section"] == "meta"
                      and r["metric"] == metric
                      and r["value"] == value for r in rows),
                  f"csv meta {metric}")
        check(any(r["section"] == "table" and r["table"] == "audit"
                  and r["metric"] == "present_old"
                  and r["value"] == "0" for r in rows),
              "csv present_old")
        check(any(r["section"] == "changed_column"
                  and r["table"] == "users" and r["column"] == "note"
                  and r["value"] == "4" for r in rows),
              "csv changed col")
        check(any(r["section"] == "foreign_key"
                  and r["metric"] == "orphans_new" and r["value"] == "2"
                  and r["parent_table"] == "users" for r in rows),
              "csv fk")
        print("ok csv")

        # identical (orphans reported, still exit 0); same path
        pi = run_delta([oldp, oldp], tmp)  # config names audit, absent in old schema both sides
        check(pi.returncode == 0, f"identical exit {pi.returncode}")
        gi = json.loads(pi.stdout)
        check(gi["identical"] is True
              and gi["totals"]["orphans_old"] == 1
              and gi["totals"]["unchanged"] == 18, "identical")
        # empty stream (header + receipt, no tables)
        emptyp = os.path.join(tmp, "empty.snap")
        write_lines(emptyp, emit({}, {}))
        pe = run_delta([emptyp, emptyp], tmp)
        check(pe.returncode == 0
              and json.loads(pe.stdout)["identical"] is True,
              "empty pair")
        pe2 = run_delta([emptyp, oldp], tmp)
        ge2 = json.loads(pe2.stdout)
        check(pe2.returncode == 1 and ge2["totals"]["added"] == 18
              and ge2["totals"]["deleted"] == 0, "empty -> old")
        check(ge2 == oracle("", emptyp, oldp), "empty oracle")
        print("ok identical / empty")

        # work dir lifecycle
        wd = os.path.join(tmp, "mywork")
        pw = run_delta(["--config", cfg, "--work-dir", wd,
                        oldp, newp], tmp)
        check(pw.returncode == 1 and not os.path.exists(wd),
              "work dir not removed")
        os.mkdir(wd)
        pw2 = run_delta(["--config", cfg, "--work-dir", wd,
                         oldp, newp], tmp)
        check(pw2.returncode == 2 and os.path.isdir(wd),
              "pre-existing work dir must refuse and be kept")
        os.rmdir(wd)
        print("ok work dir lifecycle")

        sqlite_crosscheck(oldp, newp, got)
        refusals(tmp, cfg, old_lines, new_lines,
                 old_snap, schema_old)
        truncation_cases(tmp, old_lines, new_lines)
        v2_cases(tmp)
        v3_cases(tmp)
        extra_cases(tmp)
        number_pairs(tmp)
        backtick_names(tmp)
        v4_cases(tmp)
        v5_cases(tmp)
        v6_cases(tmp)
        v7_cases(tmp)
        v10_cases(tmp)
        v11_cases(tmp)
        v9_cases(tmp)
        mask_integration(tmp)
        mask_v4_cases(tmp)
        mask_v5_cases(tmp)
        print("GATE PASS")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def expect_refusal(tmp, old_lines, new_lines, label, cfg=None,
                   config_text=None, extra_args=()):
    oldp = os.path.join(tmp, "r-old.snap")
    newp = os.path.join(tmp, "r-new.snap")
    write_lines(oldp, old_lines)
    write_lines(newp, new_lines)
    args = []
    if config_text is not None:
        cfgp = os.path.join(tmp, "r-config.txt")
        with open(cfgp, "w") as f:
            f.write(config_text)
        args += ["--config", cfgp]
    elif cfg:
        args += ["--config", cfg]
    args += list(extra_args) + [oldp, newp]
    p = run_delta(args, tmp)
    check(p.returncode == 2 and p.stdout == ""
          and p.stderr.strip(),
          f"refusal {label}: exit={p.returncode} "
          f"stdout={p.stdout!r} stderr={p.stderr!r}")
    print(f"ok refusal: {label} "
          f"({p.stderr.strip().splitlines()[0][:110]})")
    return p


def refusals(tmp, cfg, old_lines, new_lines, old_snap, schema_old):
    vals = [ln for ln in old_lines if not ln.startswith("!")]
    head = [ln for ln in old_lines if ln.startswith("!")][:-1]

    def with_vals(v):
        return reseal(head + v)

    ghost = ["\t".join([DB.hex(), b"ghost".hex(), b"id".hex(),
                        "0", "number", b"1".hex()])]
    expect_refusal(tmp, with_vals(vals + ghost), new_lines,
                   "value for table not in schema", cfg=cfg)
    badcol = ["\t".join([DB.hex(), b"users".hex(), b"nope".hex(),
                         "0", "number", b"1".hex()])]
    expect_refusal(tmp, with_vals(vals + badcol), new_lines,
                   "value for column not in schema", cfg=cfg)
    expect_refusal(tmp, with_vals(vals + ["not-a-tsv-line"]),
                   new_lines, "malformed line", cfg=cfg)
    expect_refusal(tmp, with_vals(vals + [""]), new_lines,
                   "blank line", cfg=cfg)
    # config problems
    expect_refusal(tmp, old_lines, new_lines, "duplicate key decl",
                   config_text=CONFIG + "key synthetic.users id\n")
    expect_refusal(
        tmp, old_lines, new_lines, "config fk parent absent both",
        config_text=CONFIG
        + "fk synthetic.orders.user_id synthetic.nope.id\n")
    expect_refusal(tmp, old_lines, new_lines, "unknown directive",
                   config_text=CONFIG + "index synthetic.users id\n")
    expect_refusal(tmp, old_lines, new_lines, "duplicate fk",
                   config_text=CONFIG
                   + "fk synthetic.orders.user_id synthetic.users.id\n")
    expect_refusal(tmp, old_lines, new_lines, "empty config",
                   config_text="# nothing\n")
    expect_refusal(tmp, old_lines, new_lines,
                   "config table absent both schemas",
                   config_text="key synthetic.nope id\n")
    p = run_delta(["--chunk-rows", "0",
                   os.path.join(tmp, "r-old.snap"),
                   os.path.join(tmp, "r-new.snap")], tmp)
    check(p.returncode == 2 and p.stdout == "", "chunk-rows 0")


def truncation_cases(tmp, old_lines, new_lines):
    # valid prefix, receipt cut: missing suffix must not read
    # as deletions
    expect_refusal(tmp, old_lines[:-1], new_lines,
                   "receipt cut (truncated stream)")
    expect_refusal(tmp, old_lines[:6], new_lines,
                   "stream cut after schema")
    # corrupted value byte: digest mismatch
    corrupt = old_lines[:]
    for i, ln in enumerate(corrupt):
        f = ln.split("\t")
        if len(f) == 6 and f[4] == "string" and len(f[5]) >= 2:
            f[5] = f[5][:-1] + ("0" if f[5][-1] != "0" else "1")
            corrupt[i] = "\t".join(f)
            break
    expect_refusal(tmp, corrupt, new_lines,
                   "corrupted byte (digest mismatch)")
    # re-sealed with wrong counts / parser: count checks refuse
    expect_refusal(tmp, reseal(old_lines,
                               overrides={"records": 999}),
                   new_lines, "receipt record count mismatch")
    rows_bad = ",".join(
        f"{DB.hex()}.{t.hex()}:0"
        for t in (b"users", b"orders", b"order_items",
                  b"old_table"))
    expect_refusal(tmp, reseal(old_lines,
                               overrides={"rows": rows_bad}),
                   new_lines, "receipt per-table rows mismatch")
    expect_refusal(tmp, reseal(old_lines,
                               overrides={"parser": "other/1"}),
                   new_lines, "receipt parser mismatch")
    expect_refusal(tmp, reseal(old_lines,
                               overrides={"tables": 99}),
                   new_lines, "receipt table count mismatch")
    # data after receipt
    expect_refusal(tmp, old_lines + [old_lines[5]], new_lines,
                   "data after receipt")
    # v1 --values stream (no header/schema/receipt)
    v1 = [ln for ln in old_lines if not ln.startswith("!")]
    expect_refusal(tmp, v1, new_lines, "v1 values stream")
    # truncated final line (no trailing newline)
    oldp = os.path.join(tmp, "t-old.snap")
    newp = os.path.join(tmp, "t-new.snap")
    write_lines(newp, new_lines)
    with open(oldp, "w") as f:
        f.write("\n".join(old_lines)[:-10])
    p = run_delta([oldp, newp], tmp)
    check(p.returncode == 2 and p.stdout == "",
          "truncated final line must refuse")
    print("ok refusal: truncated final line")
    # schema redefined after rows
    body = old_lines[:-1] + [old_lines[1]]
    expect_refusal(tmp, reseal(body), new_lines,
                   "schema redefined after rows")
    # parser pin: a re-sealed stream from another parser or
    # version refuses, even with a valid receipt for its body
    for parser_name, parser_ver in (("other", "1"),
                                    ("blood-mask", "8"),
                                    ("blood-mask", "10")):
        body = old_lines[:-1][:]
        body[0] = ("!blood-delta-stream\t4\t"
                   f"{parser_name}\t{parser_ver}")
        expect_refusal(
            tmp,
            reseal(body, overrides={
                "parser": f"{parser_name}/{parser_ver}"}),
            new_lines,
            f"parser pin {parser_name}/{parser_ver}")
    # header pinned but receipt parser differs
    expect_refusal(tmp, reseal(old_lines, overrides={
        "parser": "blood-mask/10"}), new_lines,
        "receipt parser not pinned")
    # v2 stream (old header/receipt versions) refuses
    body = old_lines[:-1][:]
    body[0] = "!blood-delta-stream\t2\tblood-mask\t9"
    v2 = seal(body, 0, {}, overrides={}, version=2)
    expect_refusal(tmp, v2, new_lines, "v2 stream")
    # schema line without the indexes field refuses
    body = []
    for ln in old_lines[:-1]:
        f = ln.split("\t")
        if f[0] == "!schema":
            ln = "\t".join(f[:6])
        body.append(ln)
    expect_refusal(tmp, reseal(body), new_lines,
                   "schema line missing indexes field")
    # v4 schema line without the extras field refuses
    body = []
    for ln in old_lines[:-1]:
        f = ln.split("\t")
        if f[0] == "!schema":
            ln = "\t".join(f[:7])
        body.append(ln)
    expect_refusal(tmp, reseal(body), new_lines,
                   "v4 schema line missing extras field")
    # unknown extras token refuses
    body = []
    for ln in old_lines[:-1]:
        f = ln.split("\t")
        if f[0] == "!schema":
            f[7] = "engine=innodb,bogus_feature"
            ln = "\t".join(f)
        body.append(ln)
    expect_refusal(tmp, reseal(body), new_lines,
                   "unknown extras token")
    # receipt scope: input_sha256 is format-checked only. A
    # re-sealed stream with a different (valid-hex) input
    # digest still verifies -- the receipt proves stream
    # self-consistency, not that it came from a given dump.
    p, _o, _n = run_pair(
        tmp,
        reseal(old_lines,
               overrides={"input_sha256": "f" * 64}),
        old_lines)
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["receipt_verification"]
              == "stream_self_consistency_only",
          "receipt scope: input digest not verified")
    expect_refusal(tmp, reseal(old_lines, overrides={
        "input_sha256": "not-hex"}), new_lines,
        "receipt input digest format")
    print("ok parser pin + receipt scope")
    print("ok truncation/receipt suite")


def run_pair(tmp, old_lines, new_lines, args=()):
    oldp = os.path.join(tmp, "v-old.snap")
    newp = os.path.join(tmp, "v-new.snap")
    write_lines(oldp, old_lines)
    write_lines(newp, new_lines)
    return run_delta(list(args) + [oldp, newp], tmp), oldp, newp


def v2_cases(tmp):
    t_spec = ([(b"id", "int notnull"), (b"v", "varchar(10)")],
              [b"id"], [])
    rows3 = {b"t": [{b"id": N(str(i)), b"v": S("x")}
                    for i in (1, 2, 3)]}
    old = emit(rows3, {b"t": t_spec})
    # emptied: table still created, 0 rows
    emptied = emit({b"t": []}, {b"t": t_spec})
    p, oldp, newp = run_pair(tmp, old, emptied)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["deleted"] == 3
          and got["schema"]["tables_removed"] == []
          and got["tables"][0]["present_new"] is True
          and got["tables"][0]["rows_new"] == 0,
          f"emptied table: {got}")
    check(got == oracle("", oldp, newp), "emptied oracle")
    # dropped: no schema line at all
    dropped = emit({}, {})
    p, oldp, newp = run_pair(tmp, old, dropped)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["deleted"] == 3
          and got["schema"]["tables_removed"]
          == [{"db": "synthetic", "table": "t"}]
          and got["tables"][0]["present_new"] is False,
          f"dropped table: {got}")
    check(got == oracle("", oldp, newp), "dropped oracle")
    print("ok empty vs dropped distinguished")

    # type change int -> bigint, equal rows: schema change only
    big_spec = ([(b"id", "bigint notnull"),
                 (b"v", "varchar(10)")], [b"id"], [])
    p, oldp, newp = run_pair(tmp, old, emit(rows3, {b"t": big_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["changed"] == 0
          and got["totals"]["unchanged"] == 3
          and got["schema"]["columns_changed"] == [{
              "db": "synthetic", "table": "t", "column": "id",
              "old_type": "int notnull",
              "new_type": "bigint notnull"}],
          f"type change: {got['schema']}")
    check(got == oracle("", oldp, newp), "type change oracle")
    print("ok int->bigint schema change, rows unchanged")

    # typed blob hex: 0x64 vs 0x0064 changed in blob, equal
    # as integer in numeric column; X'64' == 'd' in blob
    blob_spec = ([(b"id", "int notnull"), (b"b", "blob"),
                  (b"n", "int")], [b"id"], [])
    bold = emit({b"t": [
        {b"id": N("1"), b"b": BY(b"d"), b"n": BY(b"d")},
        {b"id": N("2"), b"b": S("d"), b"n": N("100")},
    ]}, {b"t": blob_spec})
    bnew = emit({b"t": [
        {b"id": N("1"), b"b": BY(b"\x00d"), b"n": N("100")},
        {b"id": N("2"), b"b": BY(b"d"), b"n": BY(b"\x00d")},
    ]}, {b"t": blob_spec})
    p, oldp, newp = run_pair(tmp, bold, bnew)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["changed"] == 1
          and got["totals"]["unchanged"] == 1
          and got["tables"][0]["changed_columns"]
          == [{"column": "b", "rows": 1}],
          f"typed blob hex: {got['totals']} {got['tables']}")
    check(got == oracle("", oldp, newp), "blob oracle")
    print("ok typed blob hex (0x64 != 0x0064 blob, == 100 numeric)")

    # text key by bytes under _ci collation: Bob -> bob is
    # one deleted + one added, stated in output
    key_spec = ([(b"name", "varchar(10) collate="
                   "utf8mb4_general_ci"), (b"v", "int")],
                [b"name"], [])
    kold = emit({b"t": [{b"name": S("Bob"), b"v": N("1")}]},
                {b"t": key_spec})
    knew = emit({b"t": [{b"name": S("bob"), b"v": N("1")}]},
                {b"t": key_spec})
    p, oldp, newp = run_pair(tmp, kold, knew)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["added"] == 1
          and got["totals"]["deleted"] == 1
          and got["keys_compared_by"] == "bytes",
          f"text key bytes: {got['totals']}")
    print("ok text key compared by bytes (Bob != bob)")

    # PK change: reported; config override key compares rows
    pk_old_spec = ([(b"id", "int notnull"), (b"v", "int")],
                   [b"id"], [])
    pk_new_spec = ([(b"id", "int notnull"), (b"v", "int")],
                   [b"id", b"v"], [])
    prows = {b"t": [{b"id": N("1"), b"v": N("7")}]}
    pold = emit(prows, {b"t": pk_old_spec})
    pnew = emit(prows, {b"t": pk_new_spec})
    cfgp = os.path.join(tmp, "pk-config.txt")
    with open(cfgp, "w") as f:
        f.write("key synthetic.t id\n")
    p, oldp, newp = run_pair(tmp, pold, pnew,
                             args=["--config", cfgp])
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["unchanged"] == 1
          and got["schema"]["keys_changed"] == [{
              "db": "synthetic", "table": "t",
              "old_key": ["id"], "new_key": ["id", "v"]}],
          f"pk change: {got['schema']}")
    check(got == oracle("key synthetic.t id\n", oldp, newp),
          "pk change oracle")
    print("ok PK change reported, override key compares")

    # composite FK: descriptor diff only, never decomposed
    parent_spec = ([(b"a", "int notnull"), (b"b", "int notnull")],
                   [b"a", b"b"], [])
    child_spec = ([(b"id", "int notnull"), (b"pa", "int"),
                   (b"pb", "int")], [b"id"],
                  [[(b"pa", b"parent", b"a"),
                    (b"pb", b"parent", b"b")]])
    child_nofk = (child_spec[0], [b"id"], [])
    snap = {b"parent": [{b"a": N("1"), b"b": N("2")}],
            b"child": [{b"id": N("1"), b"pa": N("9"),
                        b"pb": N("9")}]}
    cold = emit(snap, {b"parent": parent_spec,
                       b"child": child_spec})
    cnew = emit(snap, {b"parent": parent_spec,
                       b"child": child_nofk})
    p, oldp, newp = run_pair(tmp, cold, cnew)
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and got["foreign_keys"] == []
          and len(got["schema"]
                  ["composite_foreign_keys_removed"]) == 1
          and got["totals"]["orphans_old"] == 0,
          f"composite fk: {got['schema']}")
    check(got == oracle("", oldp, newp), "composite oracle")
    p, _o, _n = run_pair(tmp, cold, cold)
    check(p.returncode == 0, "composite fk identical")
    print("ok composite FK descriptor, no per-column orphan check")

    # no PK, no UNIQUE NOT NULL, no config key: the odd
    # table is skipped (complete=false, never exit 0);
    # config key rescues; --strict refuses
    nopk_spec = ([(b"id", "int"), (b"v", "int")], [], [])
    nold = emit(prows, {b"t": nopk_spec})
    p, oldp, newp = run_pair(tmp, nold, nold)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["complete"] is False
          and got["identical_modeled"] is False
          and got["skipped_tables"] == [{
              "db": "synthetic", "table": "t",
              "reason": "no_key", "rows_old": 1, "rows_new": 1,
              "row_counts_differ": False, "note": None}]
          and got["tables"][0]["skipped"] is True,
          f"no-PK skip: {got}")
    check(got == oracle("", oldp, newp), "no-PK skip oracle")
    expect_refusal(tmp, nold, nold, "no-PK strict",
                   extra_args=["--strict"])
    p, _o, _n = run_pair(tmp, nold, nold,
                         args=["--config", cfgp])
    check(p.returncode == 0
          and json.loads(p.stdout)["complete"] is True,
          "config key rescues no-PK table")
    print("ok no-PK skip + strict refusal + config rescue")

    # disk budget: estimate is realistic (4x combined +
    # 16 MiB); an explicit budget is a live cap, not a
    # preflight refusal -- below estimate but above the
    # actual peak runs, a tiny budget refuses live with
    # no stdout; peak reported and within estimate
    oldp = os.path.join(tmp, "v-old.snap")
    newp = os.path.join(tmp, "v-new.snap")
    write_lines(oldp, old)
    write_lines(newp, emptied)
    estimate = 4 * (os.path.getsize(oldp)
                    + os.path.getsize(newp)) + 16777216
    p = run_delta(["--disk-budget", str(estimate - 1),
                   oldp, newp], tmp)
    check(p.returncode == 1 and "peak_observed=" in p.stderr,
          f"disk below estimate above peak: "
          f"{p.returncode} {p.stderr}")
    peak = int(p.stderr.split("peak_observed=")[1].split()[0])
    p = run_delta(["--disk-budget", str(max(1, peak - 1)),
                   oldp, newp], tmp)
    check(p.returncode == 2 and p.stdout == ""
          and "disk budget" in p.stderr,
          f"disk tiny live cap: {p.returncode} {p.stderr}")
    check(0 < peak <= estimate, f"peak {peak} vs {estimate}")
    p = run_delta([oldp, newp], tmp)
    check(p.returncode == 1
          and f"estimate={estimate}" in p.stderr,
          f"disk default estimate: {p.stderr}")
    print(f"ok disk budget live cap + peak_observed={peak} "
          f"<= estimate={estimate}")


def v3_cases(tmp):
    # Equal rows, different constraints: never identical.
    # (DEFAULT/UNIQUE/index/enum/set/
    # auto_increment must be in the schema descriptors.)
    rows = {b"t": [{b"id": N("1"), b"v": S("x")},
                   {b"id": N("2"), b"v": S("y")}]}
    sha_a = "a" * 64
    sha_b = "b" * 64
    base_cols = [(b"id", "bigint notnull"),
                 (b"v", "varchar(10)")]
    base = (base_cols, [b"id"], [], [])
    old = emit(rows, {b"t": base})

    def variant(spec, label, want_col=None, want_idx_added=(),
                want_idx_removed=()):
        p, oldp, newp = run_pair(tmp, old,
                                 emit(rows, {b"t": spec}))
        got = json.loads(p.stdout)
        check(p.returncode == 1
              and got["identical"] is False
              and got["totals"]["changed"] == 0
              and got["totals"]["unchanged"] == 2
              and got["totals"]["added"] == 0
              and got["totals"]["deleted"] == 0,
              f"{label}: equal rows must still diff: {got}")
        if want_col:
            changed = got["schema"]["columns_changed"]
            check(len(changed) == 1
                  and changed[0]["column"] == want_col,
                  f"{label}: columns_changed {changed}")
        check([e["index"] for e in
               got["schema"]["indexes_added"]]
              == list(want_idx_added),
              f"{label}: indexes_added {got['schema']}")
        check([e["index"] for e in
               got["schema"]["indexes_removed"]]
              == list(want_idx_removed),
              f"{label}: indexes_removed {got['schema']}")
        check(got == oracle("", oldp, newp), f"{label} oracle")
        return got

    # DEFAULT added / changed (fingerprinted descriptor)
    variant(([(b"id", "bigint notnull"),
              (b"v", f"varchar(10) default=string:sha256:{sha_a}")],
             [b"id"], [], []),
            "default added", want_col="v")
    # AUTO_INCREMENT added
    variant(([(b"id", "bigint notnull auto_increment"),
              (b"v", "varchar(10)")], [b"id"], [], []),
            "auto_increment added", want_col="id")
    # enum members changed, set members changed
    enum_old = emit(rows, {b"t": (
        [(b"id", "bigint notnull"),
         (b"v", f"enum members=2:sha256:{sha_a}")],
        [b"id"], [], [])})
    p, oldp, newp = run_pair(tmp, enum_old, emit(rows, {b"t": (
        [(b"id", "bigint notnull"),
         (b"v", f"enum members=3:sha256:{sha_b}")],
        [b"id"], [], [])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["totals"]["unchanged"] == 2
          and got["schema"]["columns_changed"][0]["column"]
              == "v",
          f"enum members: {got['schema']}")
    check(got == oracle("", oldp, newp), "enum oracle")
    set_old = emit(rows, {b"t": (
        [(b"id", "bigint notnull"),
         (b"v", f"set members=2:sha256:{sha_a}")],
        [b"id"], [], [])})
    p, oldp, newp = run_pair(tmp, set_old, emit(rows, {b"t": (
        [(b"id", "bigint notnull"),
         (b"v", f"set members=2:sha256:{sha_b}")],
        [b"id"], [], [])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["totals"]["unchanged"] == 2,
          f"set members: {got['schema']}")
    check(got == oracle("", oldp, newp), "set oracle")
    # UNIQUE added, plain index added, fulltext added
    v_hex = b"v".hex()
    variant((base_cols, [b"id"], [],
             [f"unique:{b'uq_v'.hex()}:{v_hex}"]),
            "unique added",
            want_idx_added=[f"unique:{b'uq_v'.hex()}:{v_hex}"])
    variant((base_cols, [b"id"], [],
             [f"index:{b'idx_v'.hex()}:{v_hex}(5) desc"]),
            "index added",
            want_idx_added=[
                f"index:{b'idx_v'.hex()}:{v_hex}(5) desc"])
    variant((base_cols, [b"id"], [],
             [f"fulltext:{b'ft_v'.hex()}:{v_hex}"]),
            "fulltext added",
            want_idx_added=[f"fulltext:{b'ft_v'.hex()}:{v_hex}"])
    # index removed / changed (prefix length)
    idx_old = emit(rows, {b"t": (
        base_cols, [b"id"], [],
        [f"index:{b'idx_v'.hex()}:{v_hex}(5)"])})
    p, oldp, newp = run_pair(tmp, idx_old, old)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and len(got["schema"]["indexes_removed"]) == 1,
          f"index removed: {got['schema']}")
    check(got == oracle("", oldp, newp), "index removed oracle")
    p, oldp, newp = run_pair(tmp, idx_old, emit(rows, {b"t": (
        base_cols, [b"id"], [],
        [f"index:{b'idx_v'.hex()}:{v_hex}(9)"])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and len(got["schema"]["indexes_added"]) == 1
          and len(got["schema"]["indexes_removed"]) == 1,
          f"index prefix change: {got['schema']}")
    check(got == oracle("", oldp, newp), "index change oracle")
    # index reorder alone is identical; a duplicate is not
    two_idx = [f"index:{b'a_idx'.hex()}:{v_hex}",
               f"unique:{b'b_uq'.hex()}:{v_hex}"]
    p, oldp, newp = run_pair(
        tmp,
        emit(rows, {b"t": (base_cols, [b"id"], [], two_idx)}),
        emit(rows, {b"t": (base_cols, [b"id"], [],
                           list(reversed(two_idx)))}))
    check(p.returncode == 0
          and json.loads(p.stdout)["identical"] is True,
          "index reorder must be identical")
    p, oldp, newp = run_pair(
        tmp,
        emit(rows, {b"t": (base_cols, [b"id"], [], two_idx)}),
        emit(rows, {b"t": (base_cols, [b"id"], [],
                           two_idx + [two_idx[0]])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and len(got["schema"]["indexes_added"]) == 1,
          f"duplicate index: {got['schema']}")
    check(got == oracle("", oldp, newp), "dup index oracle")
    # CSV carries index diff rows + scope meta
    p, oldp, newp = run_pair(
        tmp, old,
        emit(rows, {b"t": (base_cols, [b"id"], [],
                           [f"unique:-:{v_hex}"])}),
        args=["--csv"])
    check(p.returncode == 1
          and "schema_index_added" in p.stdout
          and "schema_modeled_only" in p.stdout
          and "receipt_self_consistency_only" in p.stdout,
          f"csv index/scope: {p.stdout}")
    # malformed index descriptor refuses
    expect_refusal(
        tmp, old,
        emit(rows, {b"t": (base_cols, [b"id"], [],
                           ["bogus:-:" + v_hex])}),
        "bad index descriptor kind")
    print("ok v3 equal-rows constraint diffs "
          "(default/auto_increment/enum/set/unique/index)")


def extra_cases(tmp):
    # self-FK + code FK from schema, duplicate parent values,
    # duplicate orphan children counted each, binary value,
    # non-UTF8 column name as hex:
    t_cols = [(b"id", "int notnull"), (b"parent_id", "int"),
              (b"code", "varchar(10)"), (b"blob", "blob")]
    t_spec_old = (t_cols, [b"id"],
                  [[(b"parent_id", b"t", b"id")],
                   [(b"code", b"p", b"code")]])
    t_spec_new = (t_cols + [(b"\xff", "varchar(10)")], [b"id"],
                   t_spec_old[2])
    p_spec = ([(b"id", "int notnull"), (b"code", "varchar(10)")],
              [b"id"], [])
    old = {
        b"t": [
            {b"id": N("1"), b"parent_id": NULL, b"code": S("a"),
             b"blob": S(b"\n\t\x00\xff")},
            {b"id": N("2"), b"parent_id": N("1"), b"code": S("b"),
             b"blob": S(b"x")},
            {b"id": N("3"), b"parent_id": N("99"), b"code": S("zz"),
             b"blob": S(b"y")},
        ],
        b"p": [
            {b"id": N("1"), b"code": S("a")},
            {b"id": N("2"), b"code": S("a")},
            {b"id": N("3"), b"code": S("b")},
        ],
    }
    new_t = []
    for row in old[b"t"]:
        r = dict(row)
        r[b"\xff"] = S("newcol")
        new_t.append(r)
    new_t.append({b"id": N("4"), b"parent_id": N("99"),
                  b"code": S("zz"), b"blob": S(b"z"),
                  b"\xff": S("newcol")})
    new = {b"t": new_t, b"p": old[b"p"]}
    old_lines = emit(old, {b"t": t_spec_old, b"p": p_spec})
    new_lines = emit(new, {b"t": t_spec_new, b"p": p_spec})
    p, oldp, newp = run_pair(tmp, old_lines, new_lines)
    got = json.loads(p.stdout)
    check(p.returncode == 1, f"extra exit {p.returncode} {p.stderr}")
    check(got["totals"]["added"] == 1
          and got["totals"]["changed"] == 0
          and got["totals"]["unchanged"] == 6,
          f"extra totals {got['totals']}")
    check({"db": "synthetic", "table": "t", "column": "hex:ff"}
          in got["schema"]["columns_added"],
          f"hex col {got['schema']}")
    fk_self = [f for f in got["foreign_keys"]
               if f["child"]["column"] == "parent_id"][0]
    fk_code = [f for f in got["foreign_keys"]
               if f["child"]["column"] == "code"][0]
    check((fk_self["orphans_old"], fk_self["orphans_new"])
          == (1, 2), f"self fk {fk_self}")
    check((fk_code["orphans_old"], fk_code["orphans_new"])
          == (1, 2), f"code fk {fk_code}")
    check(got == oracle("", oldp, newp), "extra oracle")
    # CRLF + uppercase hex, re-sealed over CRLF bytes: same JSON
    def mangle(lines):
        body = []
        for ln in lines[:-1]:
            f = ln.split("\t")
            if f[0] in ("!schema", "!drop"):
                f = [x.upper() if all(
                    c in "0123456789abcdef" for c in x) and x
                    else x for x in f]
                # schema cols/pk/fks fields contain hex + punct
                body.append("\t".join(f))
            elif ln.startswith("!"):
                body.append(ln)
            else:
                f[0], f[1], f[2] = (f[0].upper(), f[1].upper(),
                                    f[2].upper())
                if f[5] != "-":
                    f[5] = f[5].upper()
                body.append("\t".join(f))
        return body
    # uppercase schema hex fields properly: rebuild via reseal
    # on CRLF bytes manually
    def crlf_stream(lines):
        body_lines = mangle(lines)
        # uppercase hex inside schema fields 1..6
        fixed = []
        for ln in body_lines:
            f = ln.split("\t")
            if f[0] == "!schema":
                for i in (1, 2, 3, 4, 5, 6):
                    f[i] = "".join(
                        c.upper() if c in "abcdef" else c
                        for c in f[i])
                ln = "\t".join(f)
            fixed.append(ln)
        body = "".join(ln + "\r\n" for ln in fixed).encode()
        digest = hashlib.sha256(body).hexdigest()
        receipt = lines[-1].split("\t")
        receipt[4] = f"stream_sha256={digest}"
        return body + ("\t".join(receipt) + "\r\n").encode()
    oldp2 = os.path.join(tmp, "x-old.snap")
    newp2 = os.path.join(tmp, "x-new.snap")
    with open(oldp2, "wb") as f:
        f.write(crlf_stream(old_lines))
    with open(newp2, "wb") as f:
        f.write(crlf_stream(new_lines))
    p2 = run_delta([oldp2, newp2], tmp)
    check(p2.returncode == 1 and p2.stdout == p.stdout,
          f"CRLF/uppercase changed output: {p2.stderr}")
    # oversized string value (over the 256 KiB value cap,
    # under the line cap) skips its table, good table
    # still counted, never exit 0
    big = {b"t": [{b"id": N("1"), b"parent_id": NULL,
                   b"code": S("a"), b"blob": S(b"x" * 270000)}],
           b"p": [{b"id": N("1"), b"code": S("a")}]}
    p, _o, _n = run_pair(
        tmp, emit(big, {b"t": t_spec_old, b"p": p_spec}),
        old_lines)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and got["identical"] is False
          and [x["table"] for x in got["skipped_tables"]]
              == ["t"]
          and got["skipped_tables"][0]["reason"]
              == "value_too_large",
          f"oversized value skip: {got['skipped_tables']}")
    print("ok extra: self-fk, dup parent/orphan, binary, hex: "
          "column, CRLF/upper-hex, oversized value skip")


def number_pairs(tmp):
    spec = {b"nums": ([(b"id", "int notnull"),
                       (b"val", "decimal(30,10)")], [b"id"], [])}
    pairs = [("0x10", "16"), ("0b101", "5"), (".5", "0.50"),
             ("1e100", "10e99"),
             ("12345678901234567890", "12345678901234567890"),
             ("-0", "0"), ("+7", "7.0"),
             ("12345678901234567890", "12345678901234567891"),
             ("1.0000001", "1"), ("-5", "5")]
    old = {b"nums": [{b"id": N(str(i)), b"val": N(a)}
                     for i, (a, _) in enumerate(pairs)]}
    new = {b"nums": [{b"id": N(str(i)), b"val": N(b)}
                     for i, (_, b) in enumerate(pairs)]}
    p, oldp, newp = run_pair(tmp, emit(old, spec), emit(new, spec))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["unchanged"] == 7
          and got["totals"]["changed"] == 3,
          f"number pairs: {got['totals']}")
    check(got == oracle("", oldp, newp), "number pairs oracle")
    print("ok number canonicalisation pairs")


def backtick_names(tmp):
    cfg_text = "key `my db`.`my table` `id col`\n"
    cfg = os.path.join(tmp, "bt-config.txt")
    with open(cfg, "w") as f:
        f.write(cfg_text)
    spec = {b"my table": ([(b"id col", "int notnull"),
                           (b"v", "varchar(10)")],
                          [b"id col"], [])}
    old = {b"my table": [{b"id col": N("1"), b"v": S("a")}]}
    new = {b"my table": [{b"id col": N("1"), b"v": S("b")}]}
    p, _o, _n = run_pair(
        tmp, emit(old, spec, db=b"my db"),
        emit(new, spec, db=b"my db"), args=["--config", cfg])
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["changed"] == 1
          and got["tables"][0]["db"] == "my db"
          and got["tables"][0]["table"] == "my table",
          f"backtick names: {p.stdout} {p.stderr}")
    print("ok backtick-quoted config names")


def v4_cases(tmp):
    # per-table unmodeled presence,
    # complete/full_schema_unknown, strict, unique fallback,
    # skip-odd-table, column order, BIT, engine/FK meta,
    # db renaming, descriptor normalisation, short-row disk.
    cols = [(b"id", "int notnull"), (b"v", "int")]
    rows = {b"t": [{b"id": N("1"), b"v": N("7")},
                   {b"id": N("2"), b"v": N("8")}]}
    plain = (cols, [b"id"], [], [], "engine=innodb")
    check_spec = (cols, [b"id"], [], [],
                  "engine=innodb,check_constraints")
    old = emit(rows, {b"t": plain})

    # CHECK present both sides (contents differ in the real
    # dump; presence is all the stream carries): modelled
    # identical, never unqualified identical, never exit 0
    p, oldp, newp = run_pair(tmp, emit(rows, {b"t": check_spec}),
                             emit(rows, {b"t": check_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["identical_modeled"] is True
          and got["complete"] is False
          and got["full_schema_unknown"] is True
          and got["tables"][0]["unmodeled_old"]
              == ["check_constraints"]
          and got["tables"][0]["unmodeled_new"]
              == ["check_constraints"]
          and got["schema"]["unmodeled_added"] == [],
          f"CHECK both sides: {got}")
    check(got == oracle("", oldp, newp), "CHECK both oracle")
    expect_refusal(tmp, emit(rows, {b"t": check_spec}),
                   emit(rows, {b"t": check_spec}),
                   "CHECK strict", extra_args=["--strict"])
    # strict on a clean pair passes and says so
    p, oldp, newp = run_pair(tmp, old, old, args=["--strict"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["strict"] is True
          and got == oracle("", oldp, newp, strict=True),
          "strict clean pair")
    # CHECK added one side: modelled diff too
    p, oldp, newp = run_pair(tmp, old,
                             emit(rows, {b"t": check_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and got["identical_modeled"] is False
          and got["schema"]["unmodeled_added"] == [{
              "db": "synthetic", "table": "t",
              "feature": "check_constraints"}]
          and got == oracle("", oldp, newp),
          f"CHECK added: {got['schema']}")
    # every unmodeled token, both sides
    all_spec = (cols, [b"id"], [], [],
                "engine=innodb," + ",".join(UNMODELED))
    p, oldp, newp = run_pair(tmp, emit(rows, {b"t": all_spec}),
                             emit(rows, {b"t": all_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and got["tables"][0]["unmodeled_old"] == UNMODELED
          and got == oracle("", oldp, newp), "all unmodeled")
    # CSV carries completeness + unmodeled rows
    p, _o, _n = run_pair(tmp, emit(rows, {b"t": check_spec}),
                         emit(rows, {b"t": check_spec}),
                         args=["--csv"])
    check(p.returncode == 1 and "identical_modeled" in p.stdout
          and "full_schema_unknown" in p.stdout
          and "schema_unmodeled_old" in p.stdout
          and "check_constraints" in p.stdout,
          f"csv v4: {p.stdout}")
    print("ok v4 unmodeled presence / complete / strict "
          "(CHECK-only never unqualified identical)")

    # legacy v3: accepted, incomplete; mixed v3/v4 likewise
    legacy = emit(rows, {b"t": plain}, version=3)
    p, oldp, newp = run_pair(tmp, legacy, legacy)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["identical_modeled"] is True
          and got["complete"] is False
          and got["full_schema_unknown"] is True
          and got["stream_versions"] == {"old": 3, "new": 3}
          and got["tables"][0]["unmodeled_unknown_old"] is True
          and got == oracle("", oldp, newp),
          f"legacy v3: {got}")
    expect_refusal(tmp, legacy, legacy, "legacy strict",
                   extra_args=["--strict"])
    p, oldp, newp = run_pair(tmp, legacy, old)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and got["stream_versions"] == {"old": 3, "new": 4}
          and got == oracle("", oldp, newp), "mixed v3/v4")
    print("ok legacy v3 accepted incomplete, strict refuses")

    # UNIQUE NOT NULL fallback (table-level descriptor)
    uq = f"unique:{b'uq_id'.hex()}:{b'id'.hex()}"
    uq_spec = (cols, [], [], [uq], "engine=innodb")
    rows2 = {b"t": [{b"id": N("1"), b"v": N("7")},
                    {b"id": N("2"), b"v": N("9")}]}
    p, oldp, newp = run_pair(tmp, emit(rows, {b"t": uq_spec}),
                             emit(rows2, {b"t": uq_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is True
          and got["tables"][0]["key_source"]
              == "unique_not_null"
          and got["tables"][0]["key_columns"] == ["id"]
          and got["totals"]["changed"] == 1
          and got["totals"]["unchanged"] == 1
          and got == oracle("", oldp, newp),
          f"unique fallback: {got['tables']}")
    # composite + desc-order unique fallback
    comp_cols = [(b"a", "int notnull"), (b"b", "int notnull"),
                 (b"v", "int")]
    comp_uq = (f"unique:-:{b'a'.hex()} desc,{b'b'.hex()}")
    comp_spec = (comp_cols, [], [], [comp_uq], "engine=innodb")
    comp_rows = {b"t": [{b"a": N("1"), b"b": N("2"),
                         b"v": N("7")}]}
    p, oldp, newp = run_pair(
        tmp, emit(comp_rows, {b"t": comp_spec}),
        emit(comp_rows, {b"t": comp_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["tables"][0]["key_columns"] == ["a", "b"]
          and got == oracle("", oldp, newp),
          f"composite unique fallback: {got['tables']}")
    # nullable UNIQUE is not a key: skip; prefix UNIQUE too
    null_cols = [(b"id", "int"), (b"v", "int")]
    for label, spec in (
            ("nullable unique",
             (null_cols, [], [], [uq], "engine=innodb")),
            ("prefix unique",
             (cols, [], [],
              [f"unique:-:{b'id'.hex()}(5)"], "engine=innodb"))):
        lines = emit(rows, {b"t": spec})
        p, oldp, newp = run_pair(tmp, lines, lines)
        got = json.loads(p.stdout)
        check(p.returncode == 1 and got["complete"] is False
              and got["skipped_tables"][0]["reason"] == "no_key"
              and got == oracle("", oldp, newp),
              f"{label} must not fall back: {got}")
    print("ok UNIQUE NOT NULL fallback (+composite/desc; "
          "nullable/prefix do not)")

    # skip odd table: good tables counted, never exit 0
    good_spec = (cols, [b"id"], [], [], "engine=innodb")
    odd_spec = (null_cols, [], [], [], "engine=innodb")
    snap_o = {b"good": [{b"id": N("1"), b"v": N("7")}],
              b"odd": [{b"id": N("1"), b"v": N("1")},
                       {b"id": N("2"), b"v": N("2")}]}
    snap_n = {b"good": [{b"id": N("1"), b"v": N("8")}],
              b"odd": [{b"id": N("1"), b"v": N("9")}]}
    schema = {b"good": good_spec, b"odd": odd_spec}
    p, oldp, newp = run_pair(tmp, emit(snap_o, schema),
                             emit(snap_n, schema))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and got["identical"] is False
          and got["totals"]["changed"] == 1
          and got["totals"]["rows_old"] == 3
          and got["totals"]["rows_new"] == 2
          and got["skipped_tables"] == [{
              "db": "synthetic", "table": "odd",
              "reason": "no_key", "rows_old": 2,
              "rows_new": 1, "row_counts_differ": True,
              "note": "receipt row counts differ: rows "
                      "provably differ, contents not "
                      "compared"}]
          and got["identical_modeled"] is False
          and got == oracle("", oldp, newp),
          f"skip odd: {got}")
    expect_refusal(tmp, emit(snap_o, schema),
                   emit(snap_n, schema), "skip odd strict",
                   extra_args=["--strict"])
    cfg_text = "key synthetic.odd id\n"
    cfgp = os.path.join(tmp, "odd-config.txt")
    with open(cfgp, "w") as f:
        f.write(cfg_text)
    p, oldp, newp = run_pair(tmp, emit(snap_o, schema),
                             emit(snap_n, schema),
                             args=["--config", cfgp])
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is True
          and got["totals"]["deleted"] == 1
          and got == oracle(cfg_text, oldp, newp),
          f"config rescues odd: {got['totals']}")
    print("ok skip odd table (good counted, complete=false, "
          "strict refuses, config rescues)")

    # other odd-table skips: duplicate/null key, partial
    # row, duplicate column, bad value -- good table counted
    def mutated(label, mutate, want_reason):
        lines = emit(snap_o, {b"good": good_spec,
                              b"odd": good_spec})
        lines = mutate(lines)
        p, _o, _n = run_pair(
            tmp, lines,
            emit(snap_o, {b"good": good_spec,
                          b"odd": good_spec}))
        got = json.loads(p.stdout) if p.stdout else {}
        check(p.returncode == 1 and got.get("complete") is False
              and got.get("identical") is False
              and got.get("skipped_tables")
              and got["skipped_tables"][0]["table"] == "odd"
              and got["skipped_tables"][0]["reason"]
                  == want_reason,
              f"{label}: exit={p.returncode} {got} {p.stderr}")
        print(f"ok skip: {label} ({want_reason})")

    def val_lines(lines, table):
        return [ln for ln in lines
                if not ln.startswith("!")
                and ln.split("\t")[1] == table.hex()]

    def dup_key(lines):
        extra = []
        for ln in val_lines(lines, b"odd"):
            f = ln.split("\t")
            if f[3] == "0":
                f[3] = "99"
                extra.append("\t".join(f))
        return reseal(lines[:-1] + extra)
    mutated("duplicate key", dup_key, "duplicate_key")

    def null_key(lines):
        out = []
        for ln in lines:
            f = ln.split("\t")
            if len(f) == 6 and f[1] == b"odd".hex() \
                    and f[2] == b"id".hex() and f[3] == "0":
                f[4], f[5] = "null", "-"
                ln = "\t".join(f)
            out.append(ln)
        return reseal(out)
    mutated("null key", null_key, "null_or_default_key")

    def partial(lines):
        out, dropped = [], False
        for ln in lines:
            f = ln.split("\t")
            if not dropped and len(f) == 6 \
                    and f[1] == b"odd".hex() \
                    and f[2] == b"v".hex() and f[3] == "0":
                dropped = True
                continue
            out.append(ln)
        return reseal(out)
    mutated("partial row", partial, "partial_row")

    def dup_col(lines):
        extra = val_lines(lines, b"odd")[:1]
        return reseal(lines[:-1] + extra)
    mutated("duplicate column", dup_col, "duplicate_column")

    def bad_number(lines):
        out = []
        for ln in lines:
            f = ln.split("\t")
            if len(f) == 6 and f[1] == b"odd".hex() \
                    and f[2] == b"v".hex() and f[3] == "0":
                f[5] = b"1.2.3".hex()
                ln = "\t".join(f)
            out.append(ln)
        return reseal(out)
    mutated("bad number value", bad_number, "bad_value")

    # empty / one-sided no-key tables need no key
    empty_odd = emit({b"t": []}, {b"t": odd_spec})
    p, oldp, newp = run_pair(tmp, empty_odd, empty_odd)
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["complete"] is True
          and got["tables"][0]["key_source"]
              == "none_empty_or_one_sided"
          and got == oracle("", oldp, newp), "empty no-key")
    two_odd = emit(rows, {b"t": odd_spec})
    p, oldp, newp = run_pair(tmp, empty_odd, two_odd)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is True
          and got["totals"]["added"] == 2
          and got == oracle("", oldp, newp),
          f"0->rows no-key: {got['totals']}")
    p, oldp, newp = run_pair(tmp, emit({}, {}), two_odd)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is True
          and got["totals"]["added"] == 2
          and got == oracle("", oldp, newp), "one-sided no-key")
    print("ok empty/one-sided no-key counted by receipt")

    # column order is a schema change; adding a column
    # without reordering the common ones is not
    abc = [(b"id", "int notnull"), (b"a", "int"), (b"b", "int")]
    acb = [(b"id", "int notnull"), (b"b", "int"), (b"a", "int")]
    abc_rows = {b"t": [{b"id": N("1"), b"a": N("2"),
                        b"b": N("3")}]}
    p, oldp, newp = run_pair(
        tmp, emit(abc_rows, {b"t": (abc, [b"id"], [])}),
        emit(abc_rows, {b"t": (acb, [b"id"], [])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and got["schema"]["column_order_changed"] == [{
              "db": "synthetic", "table": "t",
              "old_order": ["id", "a", "b"],
              "new_order": ["id", "b", "a"]}]
          and got["totals"]["unchanged"] == 1
          and got == oracle("", oldp, newp),
          f"column order: {got['schema']}")
    abcd = abc + [(b"c", "int")]
    abcd_rows = {b"t": [{b"id": N("1"), b"a": N("2"),
                         b"b": N("3"), b"c": N("4")}]}
    p, oldp, newp = run_pair(
        tmp, emit(abc_rows, {b"t": (abc, [b"id"], [])}),
        emit(abcd_rows, {b"t": (abcd, [b"id"], [])}))
    got = json.loads(p.stdout)
    check(got["schema"]["column_order_changed"] == []
          and got == oracle("", oldp, newp),
          "added column is not a reorder")
    print("ok column order schema change")

    # BIT equality: bytes/string/bool/number spellings
    bit_cols = [(b"id", "int notnull"), (b"b", "bit(8)")]
    bit_spec = (bit_cols, [b"id"], [])
    bit_old = {b"t": [
        {b"id": N("1"), b"b": BY(b"\x05")},
        {b"id": N("2"), b"b": S(b"\x05")},
        {b"id": N("3"), b"b": B(1)},
        {b"id": N("4"), b"b": N("0b101")}]}
    bit_new = {b"t": [
        {b"id": N("1"), b"b": N("5")},
        {b"id": N("2"), b"b": N("5.0")},
        {b"id": N("3"), b"b": N("1")},
        {b"id": N("4"), b"b": BY(b"\x06")}]}
    p, oldp, newp = run_pair(tmp, emit(bit_old, {b"t": bit_spec}),
                             emit(bit_new, {b"t": bit_spec}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["totals"]["unchanged"] == 3
          and got["totals"]["changed"] == 1
          and got == oracle("", oldp, newp),
          f"BIT equality: {got['totals']}")
    print("ok BIT hex/string/bool/number equality")

    # engine + FK name/actions modelled
    myisam = (cols, [b"id"], [], [], "engine=myisam")
    p, oldp, newp = run_pair(tmp, old, emit(rows, {b"t": myisam}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is True
          and got["schema"]["engines_changed"] == [{
              "db": "synthetic", "table": "t",
              "old_engine": "innodb", "new_engine": "myisam"}]
          and got == oracle("", oldp, newp), "engine change")
    no_engine = (cols, [b"id"], [], [], "-")
    p, oldp, newp = run_pair(tmp, emit(rows, {b"t": no_engine}),
                             old)
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp),
          "absent engine is unknown, not a diff")
    parent = ([(b"id", "int notnull")], [b"id"], [])
    child_cols = [(b"id", "int notnull"), (b"pid", "int")]
    def child_spec(meta):
        group = [(b"pid", b"p", b"id")]
        if meta:
            group = {"meta": meta, "pairs": group}
        return (child_cols, [b"id"], [group])
    fk_snap = {b"p": [{b"id": N("1")}],
               b"t": [{b"id": N("1"), b"pid": N("1")}]}
    meta_a = f"{b'fk1'.hex()}|cascade|no_action|simple"
    meta_b = f"{b'fk1'.hex()}|set_null|no_action|simple"
    p, oldp, newp = run_pair(
        tmp,
        emit(fk_snap, {b"p": parent, b"t": child_spec(meta_a)}),
        emit(fk_snap, {b"p": parent, b"t": child_spec(meta_b)}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is True
          and len(got["schema"]["foreign_key_meta_changed"]) == 1
          and got["schema"]["foreign_key_meta_changed"][0]
              ["old_meta"] == meta_a
          and got == oracle("", oldp, newp),
          f"fk meta change: {got['schema']}")
    p, oldp, newp = run_pair(
        tmp,
        emit(fk_snap, {b"p": parent, b"t": child_spec(None)}),
        emit(fk_snap, {b"p": parent, b"t": child_spec(meta_a)}))
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp),
          "absent fk meta is unknown, not a diff")
    print("ok engine + FK name/actions modelled")

    # descriptor normalisation (hand-made/legacy spellings)
    def desc_pair(old_desc, new_desc, label, want_exit):
        spec_o = ([(b"id", "int notnull"), (b"v", old_desc)],
                  [b"id"], [])
        spec_n = ([(b"id", "int notnull"), (b"v", new_desc)],
                  [b"id"], [])
        r = {b"t": [{b"id": N("1"), b"v": NULL}]}
        p, oldp, newp = run_pair(tmp, emit(r, {b"t": spec_o}),
                                 emit(r, {b"t": spec_n}))
        got = json.loads(p.stdout)
        check(p.returncode == want_exit
              and got == oracle("", oldp, newp),
              f"{label}: exit={p.returncode} {got['schema']}")
        print(f"ok descriptor: {label}")
    desc_pair("int collate=utf8mb4_bin",
              "int collate=utf8mb4_general_ci",
              "non-text collation folded", 0)
    desc_pair("varchar(9) collate=utf8mb4_bin",
              "varchar(9) collate=utf8mb4_general_ci",
              "text collation still diffs", 1)
    desc_pair("text default=null", "text",
              "text DEFAULT NULL folded", 0)
    desc_pair("int default=null", "int",
              "int DEFAULT NULL still diffs", 1)
    desc_pair("tinyint default=bool:true",
              "tinyint default=number:1e0",
              "bool default folded", 0)

    # db renaming: --db-map, config db, --db canonical
    fk_schema = {b"p": parent, b"t": child_spec(meta_a)}
    old_db = emit(fk_snap, fk_schema, db=b"old")
    new_db = emit(fk_snap, fk_schema, db=b"new")
    p, oldp, newp = run_pair(tmp, old_db, new_db,
                             args=["--db-map", "old=new"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp,
                            db_map={"old": "new"}),
          f"db-map: {p.stderr} {got.get('tables')}")
    cfg_text = "db old=new\nkey new.t id\n"
    cfgp = os.path.join(tmp, "db-config.txt")
    with open(cfgp, "w") as f:
        f.write(cfg_text)
    p, oldp, newp = run_pair(tmp, old_db, new_db,
                             args=["--config", cfgp])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle(cfg_text, oldp, newp),
          "config db OLD=NEW + post-map key")
    p, oldp, newp = run_pair(tmp, old_db, new_db,
                             args=["--db", "canon"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["tables"][0]["db"] == "canon"
          and got == oracle("", oldp, newp, db_name="canon"),
          "--db canonical name")
    expect_refusal(tmp, old_db, new_db, "db-map duplicate",
                   extra_args=["--db-map", "old=new",
                               "--db-map", "old=other"])
    expect_refusal(tmp, old_db, new_db, "db + db-map together",
                   extra_args=["--db", "canon",
                               "--db-map", "old=new"])
    print("ok --db / --db-map / config db renaming")

    # DEFAULT FK child: FK skipped, rows still counted
    fk_rows_o = {b"p": [{b"id": N("1")}],
                 b"t": [{b"id": N("1"), b"pid": DEFAULT}]}
    p, _o, _n = run_pair(
        tmp, emit(fk_rows_o, fk_schema), emit(fk_snap, fk_schema))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and got["foreign_keys"][0]["skipped"] is True
          and got["foreign_keys"][0]["orphans_old"] == 0
          and got["totals"]["changed"] == 1,
          f"DEFAULT fk child skip: {got['foreign_keys']}")
    expect_refusal(tmp, emit(fk_rows_o, fk_schema),
                   emit(fk_snap, fk_schema),
                   "DEFAULT fk strict", extra_args=["--strict"])
    print("ok DEFAULT FK child skips FK only")

    # short rows / short names: default budget passes and
    # the peak fits the realistic estimate
    n = 30000
    short_rows = {b"t": [{b"id": N(str(i))} for i in range(n)]}
    short_spec = {b"t": ([(b"id", "int notnull")], [b"id"], [])}
    p, oldp, newp = run_pair(tmp, emit(short_rows, short_spec),
                             emit(short_rows, short_spec))
    got = json.loads(p.stdout)
    estimate = 4 * (os.path.getsize(oldp)
                    + os.path.getsize(newp)) + 16777216
    peak = int(p.stderr.split("peak_observed=")[1].split()[0])
    check(p.returncode == 0 and got["identical"] is True
          and peak <= estimate,
          f"short-row disk: peak={peak} estimate={estimate}")
    p = run_delta(["--disk-budget", str(peak), oldp, newp], tmp)
    check(p.returncode == 0,
          f"explicit budget at peak must pass: {p.stderr}")
    print(f"ok short-row disk peak={peak} <= estimate={estimate}")


def v5_cases(tmp):
    # identical_modeled over
    # skipped tables, over-long value drain, db-map typo,
    # ignored counter/collation naming, composite FK CSV
    # parity, duplicate named FK constraints, !skip items,
    # unsupported_charset skip.
    def csv_rows(text):
        return list(csv.DictReader(io.StringIO(text)))

    def csv_has(rows, section, metric=None, value=None,
                column=None, parent_column=None):
        for r in rows:
            if r["section"] != section:
                continue
            if metric is not None and r["metric"] != metric:
                continue
            if value is not None and r["value"] != str(value):
                continue
            if column is not None and r["column"] != column:
                continue
            if parent_column is not None and \
                    r["parent_column"] != parent_column:
                continue
            return True
        return False

    # 1) identical_modeled false over a skipped table whose
    # receipt counts already prove a difference (check:
    # g equal, log no key 2 vs 5 rows), JSON and CSV
    g_spec = ([(b"id", "int notnull")], [b"id"], [])
    log_spec = ([(b"m", "varchar(20)")], [], [])
    schema = {b"g": g_spec, b"log": log_spec}
    old = emit({b"g": [{b"id": N("1")}],
                b"log": [{b"m": S("a")}, {b"m": S("b")}]},
               schema)
    new = emit({b"g": [{b"id": N("1")}],
                b"log": [{b"m": S(str(i))} for i in range(5)]},
               schema)
    p, oldp, newp = run_pair(tmp, old, new)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["identical_modeled"] is False
          and got["complete"] is False
          and got["totals"]["unchanged"] == 1
          and got["skipped_tables"] == [{
              "db": "synthetic", "table": "log",
              "reason": "no_key", "rows_old": 2,
              "rows_new": 5, "row_counts_differ": True,
              "note": "receipt row counts differ: rows "
                      "provably differ, contents not "
                      "compared"}]
          and got == oracle("", oldp, newp),
          f"v5 identical_modeled skipped: {got['skipped_tables']}")
    p, _o, _n = run_pair(tmp, old, new, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(p.returncode == 1
          and csv_has(rows, "total", "identical_modeled", 0)
          and csv_has(rows, "skipped_table_row_counts_differ",
                      "no_key", 1),
          "v5 csv identical_modeled=0 over skipped table")
    print("ok v5 identical_modeled false over skipped table "
          "(row-count diff named, JSON+CSV)")

    # skipped value_too_large with equal counts: still not
    # proven identical
    big_spec = {b"g": g_spec,
                b"big": ([(b"id", "int notnull"),
                          (b"v", "blob")], [b"id"], [])}
    def big_snap(fill, nbytes):
        return {b"g": [{b"id": N("1")}],
                b"big": [{b"id": N("1"),
                          b"v": S(fill * nbytes)}]}
    p, oldp, newp = run_pair(
        tmp, emit(big_snap(b"A", 262145), big_spec),
        emit(big_snap(b"B", 262145), big_spec))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and got["identical_modeled"] is False
          and got["complete"] is False
          and got["skipped_tables"][0]["reason"]
              == "value_too_large"
          and got["skipped_tables"][0]["row_counts_differ"]
              is False
          and got["skipped_tables"][0]["note"] is None
          and got["totals"]["unchanged"] == 1,
          f"v5 value_too_large modelled: {got['skipped_tables']}")
    print("ok v5 skipped value_too_large identical_modeled=false")

    # 2) over-long value line: 310,000-byte value (line past
    # the 600000 cap) drains, hashes, skips; report issued.
    # A 5,000,000-byte value drains across many chunks.
    for nbytes in (310000, 5000000):
        p, oldp, newp = run_pair(
            tmp, emit(big_snap(b"A", nbytes), big_spec),
            emit(big_snap(b"B", nbytes), big_spec))
        got = json.loads(p.stdout) if p.stdout else {}
        check(p.returncode == 1
              and got.get("identical_modeled") is False
              and got.get("complete") is False
              and got.get("skipped_tables", [{}])[0].get(
                  "reason") == "value_too_large"
              and got.get("totals", {}).get("unchanged") == 1
              and "AAAA" not in p.stdout
              and "BBBB" not in p.stdout,
              f"v5 over-long {nbytes}: exit={p.returncode} "
              f"{p.stderr[:200]}")
        print(f"ok v5 over-long value drained+skipped "
              f"({nbytes} bytes, good table counted)")
    p, _o, _n = run_pair(tmp, emit(big_snap(b"A", 310000),
                                  big_spec),
                         emit(big_snap(b"B", 310000), big_spec),
                         args=["--csv"])
    rows = csv_rows(p.stdout)
    check(p.returncode == 1
          and csv_has(rows, "total", "identical_modeled", 0)
          and csv_has(rows, "skipped_table",
                      "value_too_large", 1),
          "v5 csv over-long skip")
    # truncated inside the over-long value: refusal, no report
    lines = emit(big_snap(b"A", 310000), big_spec)
    trunc = lines[:-1]
    trunc[-1] = trunc[-1][:1000]
    p, _o, _n = run_pair(tmp, trunc, trunc)
    check(p.returncode == 2 and p.stdout == "",
          f"v5 truncated over-long: exit={p.returncode}")
    # extra tab field inside an over-long value: refusal
    lines = emit(big_snap(b"A", 310000), big_spec)
    bad = list(lines)
    for i, ln in enumerate(bad):
        if not ln.startswith("!") and len(ln) > 600000:
            bad[i] = ln + "\textra"
    expect_refusal(tmp, reseal(bad), reseal(bad),
                   "over-long value extra field")
    print("ok v5 over-long truncation/extra-field refuse")

    # 3) --db-map / config db naming a database in neither
    # snapshot refuses exit 2 (equal files included)
    expect_refusal(tmp, old, old, "db-map neither dump",
                   extra_args=["--db-map", "nosuch=shop2"])
    expect_refusal(tmp, old, old, "config db neither dump",
                   config_text="db nosuch=shop2\n")
    print("ok v5 db-map unknown database refuses")

    # 4) ignored counter/collation named in JSON and CSV
    p, _o, _n = run_pair(tmp, old, old)
    got = json.loads(p.stdout)
    check(got["schema_ignored"] == IGNORED,
          "v5 schema_ignored named")
    p, _o, _n = run_pair(tmp, old, old, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(csv_has(rows, "meta",
                  "ignored_auto_increment_counter", 1)
          and csv_has(
              rows, "meta",
              "ignored_table_default_collation_"
              "without_text_columns", 1),
          "v5 csv ignored meta rows")
    print("ok v5 AUTO_INCREMENT counter / default collation "
          "named ignored (JSON+CSV)")

    # 6) composite FK CSV parity: ON DELETE change, add,
    # drop -- JSON and CSV name the same schema change
    parent = ([(b"a", "int notnull"), (b"b", "int notnull")],
              [b"a", b"b"], [])
    child_cols = [(b"id", "int notnull"), (b"x", "int"),
                  (b"y", "int"), (b"note", "varchar(50)")]
    def comp_spec(meta):
        group = [(b"x", b"p", b"a"), (b"y", b"p", b"b")]
        if meta:
            group = {"meta": meta, "pairs": group}
        return (child_cols, [b"id"], [group])
    no_fk = (child_cols, [b"id"], [])
    snap = {b"p": [{b"a": N("1"), b"b": N("2")}],
            b"t": [{b"id": N("1"), b"x": N("1"), b"y": N("2"),
                    b"note": S("secret-compfk")}]}
    meta_r = f"{b'fk_c'.hex()}|no_action|no_action|simple"
    meta_c = f"{b'fk_c'.hex()}|cascade|no_action|simple"
    cases = [
        ("meta", comp_spec(meta_r), comp_spec(meta_c),
         "composite_foreign_key_meta_changed",
         "schema_composite_fk_meta_changed"),
        ("added", no_fk, comp_spec(meta_c),
         "composite_foreign_keys_added",
         "schema_composite_fk_added"),
        ("removed", comp_spec(meta_c), no_fk,
         "composite_foreign_keys_removed",
         "schema_composite_fk_removed"),
    ]
    for label, spec_o, spec_n, jkey, section in cases:
        lines_o = emit(snap, {b"p": parent, b"t": spec_o})
        lines_n = emit(snap, {b"p": parent, b"t": spec_n})
        p, oldp, newp = run_pair(tmp, lines_o, lines_n)
        got = json.loads(p.stdout)
        check(p.returncode == 1 and got["identical"] is False
              and got["identical_modeled"] is False
              and got["complete"] is True
              and len(got["schema"][jkey]) == 1
              and got["schema"][jkey][0]["constraint"] == "fk_c"
              and got["schema"][jkey][0]["child"]["columns"]
                  == ["x", "y"]
              and got == oracle("", oldp, newp),
              f"v5 composite {label} json: {got['schema']}")
        p, _o, _n = run_pair(tmp, lines_o, lines_n,
                             args=["--csv"])
        rows = csv_rows(p.stdout)
        check(p.returncode == 1
              and csv_has(rows, section, "fk_c", 1,
                          column="x+y", parent_column="a+b")
              and csv_has(rows, "total", "identical", 0)
              and "secret-compfk" not in p.stdout,
              f"v5 composite {label} csv parity")
        print(f"ok v5 composite FK {label}: JSON+CSV parity")

    # 7) duplicate named constraints over identical
    # endpoints are two FKs (single + composite)
    p_spec = ([(b"id", "int notnull")], [b"id"], [])
    t_cols = [(b"id", "int notnull"), (b"pid", "int")]
    def dup_spec(metas):
        groups = [{"meta": m, "pairs": [(b"pid", b"p", b"id")]}
                  for m in metas]
        return (t_cols, [b"id"], groups)
    m_a = f"{b'fk_a'.hex()}|no_action|no_action|simple"
    m_b = f"{b'fk_b'.hex()}|no_action|no_action|simple"
    m_b_casc = f"{b'fk_b'.hex()}|cascade|no_action|simple"
    dup_snap = {b"p": [{b"id": N("1")}],
                b"t": [{b"id": N("1"), b"pid": N("9")}]}
    both = emit(dup_snap, {b"p": p_spec,
                           b"t": dup_spec([m_a, m_b])})
    p, oldp, newp = run_pair(tmp, both, both)
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and [f["constraint"] for f in got["foreign_keys"]]
              == ["fk_a", "fk_b"]
          and got["totals"]["orphans_old"] == 2
          and got == oracle("", oldp, newp),
          f"v5 duplicate named FKs identical: {got}")
    p, oldp, newp = run_pair(
        tmp, both,
        emit(dup_snap, {b"p": p_spec,
                        b"t": dup_spec([m_a, m_b_casc])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and [e["constraint"] for e in
               got["schema"]["foreign_key_meta_changed"]]
              == ["fk_b"]
          and got == oracle("", oldp, newp),
          f"v5 duplicate named FK meta: {got['schema']}")
    p, oldp, newp = run_pair(
        tmp, both,
        emit(dup_snap, {b"p": p_spec, b"t": dup_spec([m_a])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and [e["constraint"] for e in
               got["schema"]["foreign_keys_removed"]]
              == ["fk_b"]
          and got == oracle("", oldp, newp),
          f"v5 duplicate named FK drop: {got['schema']}")
    p, _o, _n = run_pair(
        tmp, both,
        emit(dup_snap, {b"p": p_spec, b"t": dup_spec([m_a])}),
        args=["--csv"])
    check(csv_has(csv_rows(p.stdout), "schema_fk_removed",
                  "fk_b", 1, column="pid"),
          "v5 duplicate named FK csv names constraint")
    print("ok v5 duplicate named single FKs (identity = "
          "endpoint + constraint name)")
    # composite duplicates
    def dup_comp_spec(metas):
        groups = [{"meta": m,
                   "pairs": [(b"x", b"p", b"a"),
                             (b"y", b"p", b"b")]}
                  for m in metas]
        return (child_cols, [b"id"], groups)
    cboth = emit(snap, {b"p": parent,
                        b"t": dup_comp_spec([m_a, m_b])})
    p, oldp, newp = run_pair(tmp, cboth, cboth)
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp),
          "v5 duplicate named composite FKs identical")
    p, oldp, newp = run_pair(
        tmp, cboth,
        emit(snap, {b"p": parent,
                    b"t": dup_comp_spec([m_a])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and [e["constraint"] for e in
               got["schema"]["composite_foreign_keys_removed"]]
              == ["fk_b"]
          and got == oracle("", oldp, newp),
          "v5 duplicate named composite FK drop")
    print("ok v5 duplicate named composite FKs")
    # duplicate UNNAMED constraints: declared unsupported
    m_unnamed = "-|no_action|no_action|simple"
    expect_refusal(
        tmp, emit(dup_snap, {b"p": p_spec,
                             b"t": dup_spec([m_unnamed,
                                             m_unnamed])}),
        both, "duplicate unnamed FK constraints unsupported")
    # FK rename pairs as one foreign_keys_renamed entry
    # (v6; v5 reported added+removed), not a meta change
    p, oldp, newp = run_pair(
        tmp, emit(dup_snap, {b"p": p_spec,
                             b"t": dup_spec([m_a])}),
        emit(dup_snap, {b"p": p_spec,
                        b"t": dup_spec([m_b])}))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["schema"]["foreign_keys_added"] == []
          and got["schema"]["foreign_keys_removed"] == []
          and [(e["constraint_old"], e["constraint_new"])
               for e in
               got["schema"]["foreign_keys_renamed"]]
              == [("fk_a", "fk_b")]
          and got["schema"]["foreign_key_meta_changed"] == []
          and got == oracle("", oldp, newp),
          f"v6 FK rename: {got['schema']}")
    print("ok v6 FK rename = one renamed entry; unnamed "
          "duplicates refuse (declared unsupported)")

    # !skip items (view/trigger) + unsupported_charset table
    skip_lines = [
        f"!skip\t{DB.hex()}\t{b'v'.hex()}\tview",
        f"!skip\t{DB.hex()}\t{b'trg'.hex()}\ttrigger",
    ]
    good_rows = {b"g": [{b"id": N("1")}]}
    with_skip = emit(good_rows, {b"g": g_spec},
                     extra_lines=skip_lines)
    without = emit(good_rows, {b"g": g_spec})
    p, oldp, newp = run_pair(tmp, with_skip, with_skip)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["identical"] is False
          and got["identical_modeled"] is False
          and got["complete"] is False
          and got["full_schema_unknown"] is True
          and got["totals"]["unchanged"] == 1
          and got["skipped_items"] == [
              {"db": "synthetic", "name": "trg",
               "reason": "trigger", "present_old": True,
               "present_new": True},
              {"db": "synthetic", "name": "v",
               "reason": "view", "present_old": True,
               "present_new": True}]
          and got == oracle("", oldp, newp),
          f"v5 skipped items: {got.get('skipped_items')}")
    p, _o, _n = run_pair(tmp, with_skip, without,
                         args=["--csv"])
    rows = csv_rows(p.stdout)
    check(p.returncode == 1
          and csv_has(rows, "skipped_item", "view", 1)
          and csv_has(rows, "skipped_item_present_new",
                      "view", 0)
          and csv_has(rows, "total", "skipped_items", 2),
          "v5 csv skipped items")
    expect_refusal(tmp, with_skip, with_skip,
                   "skipped item strict",
                   extra_args=["--strict"])
    print("ok v5 !skip view/trigger named, complete=false, "
          "strict refuses")
    cs_spec = {b"g": g_spec,
               b"tl": ([(b"id", "int notnull"),
                        (b"m", "varchar(20)")], [b"id"], [],
                       [], "engine=innodb,unsupported_charset")}
    cs_old = emit({b"g": [{b"id": N("1")}],
                   b"tl": [{b"id": N("1"), b"m": S("x")}]},
                  cs_spec)
    cs_new = emit({b"g": [{b"id": N("1")}],
                   b"tl": [{b"id": N("1"), b"m": S("y")},
                           {b"id": N("2"), b"m": S("z")}]},
                  cs_spec)
    p, oldp, newp = run_pair(tmp, cs_old, cs_new)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and got["identical_modeled"] is False
          and got["skipped_tables"][0]["reason"]
              == "unsupported_charset"
          and got["skipped_tables"][0]["row_counts_differ"]
              is True
          and got["totals"]["unchanged"] == 1
          and got == oracle("", oldp, newp),
          f"v5 unsupported_charset skip: {got['skipped_tables']}")
    print("ok v5 unsupported_charset table skipped+named")


def v6_cases(tmp):
    # FK/index rename pairing,
    # README speed honesty, overlong-line corruption gate,
    # db-map old-only + collisions / cyclic swaps / FK refs.
    def csv_rows(text):
        return list(csv.DictReader(io.StringIO(text)))

    def csv_has(rows, section, metric=None, value=None,
                column=None, parent_column=None):
        for r in rows:
            if r["section"] != section:
                continue
            if metric is not None and r["metric"] != metric:
                continue
            if value is not None and r["value"] != str(value):
                continue
            if column is not None and r["column"] != column:
                continue
            if parent_column is not None and \
                    r["parent_column"] != parent_column:
                continue
            return True
        return False

    def meta(name, delete="no_action", update="no_action"):
        name_hex = "-" if name is None else name.encode().hex()
        return f"{name_hex}|{delete}|{update}|simple"

    # ---- 1) single-column FK rename pairing ----
    parent = ([(b"id", "int notnull")], [b"id"], [])
    child_cols = [(b"id", "int notnull"), (b"pid", "int")]

    def fk_spec(metas):
        groups = [{"meta": m,
                   "pairs": [(b"pid", b"p", b"id")]}
                  for m in metas]
        return (child_cols, [b"id"], groups)

    fk_snap = {b"p": [{b"id": N("1")}],
               b"c2": [{b"id": N("1"), b"pid": N("9")}]}
    # server renumbering: same endpoints/rules, new name
    old = emit(fk_snap, {b"p": parent,
                         b"c2": fk_spec([meta("c2_ibfk_1")])})
    new = emit(fk_snap, {b"p": parent,
                         b"c2": fk_spec([meta("c2_ibfk_3")])})
    p, oldp, newp = run_pair(tmp, old, new)
    got = json.loads(p.stdout)
    sch = got["schema"]
    check(p.returncode == 1 and got["identical"] is False
          and got["identical_modeled"] is False
          and got["complete"] is True
          and sch["foreign_keys_added"] == []
          and sch["foreign_keys_removed"] == []
          and sch["foreign_key_meta_changed"] == []
          and [(e["constraint_old"], e["constraint_new"])
               for e in sch["foreign_keys_renamed"]]
              == [("c2_ibfk_1", "c2_ibfk_3")]
          and len(got["foreign_keys"]) == 1
          and got["foreign_keys"][0]["present_old"] is True
          and got["foreign_keys"][0]["present_new"] is True
          and got["foreign_keys"][0]["constraint"]
              == "c2_ibfk_3"
          and got["totals"]["orphans_old"] == 1
          and got["totals"]["orphans_new"] == 1
          and got == oracle("", oldp, newp),
          f"v6 fk rename: {sch} {got['foreign_keys']}")
    p, _o, _n = run_pair(tmp, old, new, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(p.returncode == 1
          and csv_has(rows, "schema_fk_renamed",
                      "c2_ibfk_1->c2_ibfk_3", 1, column="pid",
                      parent_column="id")
          and not csv_has(rows, "schema_fk_added")
          and not csv_has(rows, "schema_fk_removed")
          and csv_has(rows, "total", "identical", 0)
          and csv_has(rows, "total", "orphans_old", 1)
          and csv_has(rows, "total", "orphans_new", 1),
          "v6 fk rename csv")
    print("ok v6 fk_renamed c2_ibfk_1->c2_ibfk_3 (0 added/"
          "0 removed, orphans unchanged, JSON+CSV)")

    # rename + ON DELETE change: one meta change, both names
    new_casc = emit(fk_snap, {b"p": parent, b"c2": fk_spec(
        [meta("c2_ibfk_3", delete="cascade")])})
    p, oldp, newp = run_pair(tmp, old, new_casc)
    got = json.loads(p.stdout)
    sch = got["schema"]
    check(p.returncode == 1 and got["identical"] is False
          and sch["foreign_keys_added"] == []
          and sch["foreign_keys_removed"] == []
          and sch["foreign_keys_renamed"] == []
          and [(e["constraint_old"], e["constraint_new"])
               for e in sch["foreign_key_meta_changed"]]
              == [("c2_ibfk_1", "c2_ibfk_3")]
          and got == oracle("", oldp, newp),
          f"v6 fk rename+rule: {sch}")
    p, _o, _n = run_pair(tmp, old, new_casc, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(csv_has(rows, "schema_fk_meta_changed",
                  "c2_ibfk_1->c2_ibfk_3", 1, column="pid")
          and not csv_has(rows, "schema_fk_added")
          and not csv_has(rows, "schema_fk_removed")
          and not csv_has(rows, "schema_fk_renamed"),
          "v6 fk rename+rule csv")
    print("ok v6 fk rename+ON DELETE = one meta change "
          "naming both (JSON+CSV)")

    # two keys same columns old, one new: exactly one removed
    two_old = emit(fk_snap, {b"p": parent, b"c2": fk_spec(
        [meta("fk_a"), meta("fk_b")])})
    one_new = emit(fk_snap, {b"p": parent,
                             b"c2": fk_spec([meta("fk_a")])})
    p, oldp, newp = run_pair(tmp, two_old, one_new)
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and [e["constraint"] for e in
               got["schema"]["foreign_keys_removed"]]
              == ["fk_b"]
          and got["schema"]["foreign_keys_added"] == []
          and got["schema"]["foreign_keys_renamed"] == []
          and got == oracle("", oldp, newp),
          f"v6 two-old one-new: {got['schema']}")
    # two old, one new under a third name: sorted pairing
    # renames fk_a->fk_c, fk_b is the one removed
    third_new = emit(fk_snap, {b"p": parent,
                               b"c2": fk_spec([meta("fk_c")])})
    p, oldp, newp = run_pair(tmp, two_old, third_new)
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and [(e["constraint_old"], e["constraint_new"])
               for e in got["schema"]["foreign_keys_renamed"]]
              == [("fk_a", "fk_c")]
          and [e["constraint"] for e in
               got["schema"]["foreign_keys_removed"]]
              == ["fk_b"]
          and got["schema"]["foreign_keys_added"] == []
          and got == oracle("", oldp, newp),
          f"v6 two-old third-name: {got['schema']}")
    # rule priority beats sorted name: fk_b (cascade) pairs
    # with fk_c (cascade), fk_a (no_action) is removed
    rule_old = emit(fk_snap, {b"p": parent, b"c2": fk_spec(
        [meta("fk_a"), meta("fk_b", delete="cascade")])})
    rule_new = emit(fk_snap, {b"p": parent, b"c2": fk_spec(
        [meta("fk_c", delete="cascade")])})
    p, oldp, newp = run_pair(tmp, rule_old, rule_new)
    got = json.loads(p.stdout)
    check([(e["constraint_old"], e["constraint_new"])
           for e in got["schema"]["foreign_keys_renamed"]]
              == [("fk_b", "fk_c")]
          and [e["constraint"] for e in
               got["schema"]["foreign_keys_removed"]]
              == ["fk_a"]
          and got == oracle("", oldp, newp),
          f"v6 fk rule-priority pairing: {got['schema']}")
    # equal names pair first even when rules then differ:
    # fk_b stays fk_b (meta change), fk_a is removed, and
    # fk_a does not steal fk_b by matching its old rule
    eq_old = emit(fk_snap, {b"p": parent, b"c2": fk_spec(
        [meta("fk_a", delete="cascade"), meta("fk_b")])})
    eq_new = emit(fk_snap, {b"p": parent, b"c2": fk_spec(
        [meta("fk_b", delete="cascade")])})
    p, oldp, newp = run_pair(tmp, eq_old, eq_new)
    got = json.loads(p.stdout)
    check(got["schema"]["foreign_keys_renamed"] == []
          and [(e["constraint_old"], e["constraint_new"])
               for e in
               got["schema"]["foreign_key_meta_changed"]]
              == [("fk_b", "fk_b")]
          and [e["constraint"] for e in
               got["schema"]["foreign_keys_removed"]]
              == ["fk_a"]
          and got == oracle("", oldp, newp),
          f"v6 fk equal-name-first: {got['schema']}")
    # unnamed -> named is a rename with a null old name
    unnamed_old = emit(fk_snap, {b"p": parent,
                                 b"c2": fk_spec([meta(None)])})
    p, oldp, newp = run_pair(tmp, unnamed_old, one_new)
    got = json.loads(p.stdout)
    check([(e["constraint_old"], e["constraint_new"])
           for e in got["schema"]["foreign_keys_renamed"]]
              == [(None, "fk_a")]
          and got == oracle("", oldp, newp),
          f"v6 fk unnamed->named: {got['schema']}")
    print("ok v6 fk pairing order (equal name, rule, sorted; "
          "exactly one removed; unnamed->named)")

    # ---- composite FK: the same three checks, JSON+CSV ----
    comp_parent = ([(b"a", "int notnull"),
                    (b"b", "int notnull")], [b"a", b"b"], [])
    comp_cols = [(b"id", "int notnull"), (b"x", "int"),
                 (b"y", "int")]

    def comp_spec(metas):
        groups = [{"meta": m,
                   "pairs": [(b"x", b"p", b"a"),
                             (b"y", b"p", b"b")]}
                  for m in metas]
        return (comp_cols, [b"id"], groups)

    comp_snap = {b"p": [{b"a": N("1"), b"b": N("2")}],
                 b"c2": [{b"id": N("1"), b"x": N("1"),
                          b"y": N("2")}]}
    comp_cases = [
        ("rename", [meta("c2_ibfk_1")], [meta("c2_ibfk_3")],
         "composite_foreign_keys_renamed",
         "schema_composite_fk_renamed",
         "c2_ibfk_1->c2_ibfk_3"),
        ("rename+rule", [meta("c2_ibfk_1")],
         [meta("c2_ibfk_3", delete="cascade")],
         "composite_foreign_key_meta_changed",
         "schema_composite_fk_meta_changed",
         "c2_ibfk_1->c2_ibfk_3"),
        ("two-old one-new", [meta("fk_a"), meta("fk_b")],
         [meta("fk_a")],
         "composite_foreign_keys_removed",
         "schema_composite_fk_removed", "fk_b"),
    ]
    for label, metas_o, metas_n, jkey, section, metric in \
            comp_cases:
        lines_o = emit(comp_snap, {b"p": comp_parent,
                                   b"c2": comp_spec(metas_o)})
        lines_n = emit(comp_snap, {b"p": comp_parent,
                                   b"c2": comp_spec(metas_n)})
        p, oldp, newp = run_pair(tmp, lines_o, lines_n)
        got = json.loads(p.stdout)
        sch = got["schema"]
        check(p.returncode == 1 and got["identical"] is False
              and len(sch[jkey]) == 1
              and sch["composite_foreign_keys_added"] == []
              and (label == "two-old one-new"
                   or sch["composite_foreign_keys_removed"]
                   == [])
              and got == oracle("", oldp, newp),
              f"v6 composite {label} json: {sch}")
        if label != "two-old one-new":
            entry = sch[jkey][0]
            check((entry["constraint_old"],
                   entry["constraint_new"])
                  == ("c2_ibfk_1", "c2_ibfk_3")
                  and entry["child"]["columns"] == ["x", "y"]
                  and entry["parent"]["columns"] == ["a", "b"],
                  f"v6 composite {label} names: {entry}")
        p, _o, _n = run_pair(tmp, lines_o, lines_n,
                             args=["--csv"])
        rows = csv_rows(p.stdout)
        check(p.returncode == 1
              and csv_has(rows, section, metric, 1,
                          column="x+y", parent_column="a+b")
              and not csv_has(
                  rows, "schema_composite_fk_added")
              and csv_has(rows, "total", "identical", 0),
              f"v6 composite {label} csv parity")
        print(f"ok v6 composite fk {label}: JSON+CSV equal")

    # ---- 2) index_renamed, analogous ----
    idx_cols = [(b"id", "int notnull"), (b"v", "varchar(10)")]
    idx_rows = {b"t": [{b"id": N("1"), b"v": S("x")},
                       {b"id": N("2"), b"v": S("y")}]}
    v_hex = b"v".hex()

    def idx_spec(descs):
        return (idx_cols, [b"id"], [], descs)

    def idx_desc(name, rest=None):
        name_field = "-" if name is None else name.encode().hex()
        return f"index:{name_field}:{rest or v_hex}"

    old = emit(idx_rows, {b"t": idx_spec([idx_desc("idx_1")])})
    new = emit(idx_rows, {b"t": idx_spec([idx_desc("idx_3")])})
    p, oldp, newp = run_pair(tmp, old, new)
    got = json.loads(p.stdout)
    sch = got["schema"]
    check(p.returncode == 1 and got["identical"] is False
          and got["identical_modeled"] is False
          and sch["indexes_added"] == []
          and sch["indexes_removed"] == []
          and [(e["old_name"], e["new_name"])
               for e in sch["indexes_renamed"]]
              == [("idx_1", "idx_3")]
          and sch["indexes_renamed"][0]["old_index"]
              == idx_desc("idx_1")
          and sch["indexes_renamed"][0]["new_index"]
              == idx_desc("idx_3")
          and got == oracle("", oldp, newp),
          f"v6 index rename: {sch}")
    p, _o, _n = run_pair(tmp, old, new, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(csv_has(rows, "schema_index_renamed",
                  "idx_1->idx_3", 1)
          and not csv_has(rows, "schema_index_added")
          and not csv_has(rows, "schema_index_removed")
          and csv_has(rows, "total", "identical", 0),
          "v6 index rename csv")
    print("ok v6 index_renamed idx_1->idx_3 (identical=false,"
          " JSON+CSV)")
    # two old same definition, one new: exactly one removed;
    # a third name renames the sorted-first, removes the rest
    two_idx_old = emit(idx_rows, {b"t": idx_spec(
        [idx_desc("idx_a"), idx_desc("idx_b")])})
    p, oldp, newp = run_pair(
        tmp, two_idx_old,
        emit(idx_rows, {b"t": idx_spec([idx_desc("idx_a")])}))
    got = json.loads(p.stdout)
    check([e["index"] for e in got["schema"]["indexes_removed"]]
              == [idx_desc("idx_b")]
          and got["schema"]["indexes_renamed"] == []
          and got == oracle("", oldp, newp),
          f"v6 index two-old one-new: {got['schema']}")
    p, oldp, newp = run_pair(
        tmp, two_idx_old,
        emit(idx_rows, {b"t": idx_spec([idx_desc("idx_c")])}))
    got = json.loads(p.stdout)
    check([(e["old_name"], e["new_name"])
           for e in got["schema"]["indexes_renamed"]]
              == [("idx_a", "idx_c")]
          and [e["index"] for e in
               got["schema"]["indexes_removed"]]
              == [idx_desc("idx_b")]
          and got == oracle("", oldp, newp),
          f"v6 index two-old third-name: {got['schema']}")
    # name + definition change is not a rename
    p, oldp, newp = run_pair(
        tmp,
        emit(idx_rows, {b"t": idx_spec(
            [idx_desc("idx_1", v_hex + "(5)")])}),
        emit(idx_rows, {b"t": idx_spec(
            [idx_desc("idx_3", v_hex + "(9)")])}))
    got = json.loads(p.stdout)
    check(got["schema"]["indexes_renamed"] == []
          and len(got["schema"]["indexes_added"]) == 1
          and len(got["schema"]["indexes_removed"]) == 1
          and got == oracle("", oldp, newp),
          f"v6 index name+definition: {got['schema']}")
    # unnamed -> named rename, null old name
    p, oldp, newp = run_pair(
        tmp,
        emit(idx_rows, {b"t": idx_spec([idx_desc(None)])}),
        emit(idx_rows, {b"t": idx_spec([idx_desc("idx_3")])}))
    got = json.loads(p.stdout)
    check([(e["old_name"], e["new_name"])
           for e in got["schema"]["indexes_renamed"]]
              == [(None, "idx_3")]
          and got == oracle("", oldp, newp),
          f"v6 index unnamed->named: {got['schema']}")
    # a renamed UNIQUE still serves as the fallback key
    uq_cols = [(b"id", "int notnull"), (b"v", "varchar(10)")]

    def uq_spec(name):
        return (uq_cols, [], [],
                [f"unique:{name.encode().hex()}:"
                 f"{b'id'.hex()}"])

    p, oldp, newp = run_pair(
        tmp, emit(idx_rows, {b"t": uq_spec("uq_1")}),
        emit(idx_rows, {b"t": uq_spec("uq_2")}))
    got = json.loads(p.stdout)
    check(p.returncode == 1
          and got["tables"][0]["key_source"]
              == "unique_not_null"
          and got["totals"]["unchanged"] == 2
          and [(e["old_name"], e["new_name"])
               for e in got["schema"]["indexes_renamed"]]
              == [("uq_1", "uq_2")]
          and got == oracle("", oldp, newp),
          f"v6 unique rename fallback: {got}")
    print("ok v6 index pairing (one removed, definition "
          "change not a rename, unnamed, unique fallback)")
    # help states the rename semantics
    p = run_delta(["--help"], tmp)
    check(p.returncode == 0
          and "foreign_keys_renamed" in p.stdout
          and "indexes_renamed" in p.stdout
          and "index_renamed" in p.stdout
          and "present only in the new snapshot" in p.stdout,
          "v6 help states rename + db-map semantics")
    print("ok v6 help states fk/index rename + db-map rules")

    # ---- 3) README must not suggest Delta is faster ----
    with open(os.path.join(HERE, "README.md")) as f:
        readme = f.read()
    check("not faster" in readme and "56 s" in readme
          and "11 s" in readme
          and "schema detail" in readme
          and "exact bytes" in readme
          and "few false changes" in readme
          and "delta is faster" not in readme.lower(),
          "v6 README speed honesty")
    print("ok v6 README: not faster (56 s vs 11 s), strength "
          "is schema detail / exact bytes / few false changes")

    # ---- 4) overlong-line corruption gate ----
    g_spec = ([(b"id", "int notnull")], [b"id"], [])
    big_spec = {b"big": ([(b"id", "int notnull"),
                          (b"v", "blob")], [b"id"], []),
                b"g": g_spec}

    def big_lines(g_id=1, nbytes=400000):
        snap = {b"big": [{b"id": N("1"),
                          b"v": S(b"A" * nbytes)}],
                b"g": [{b"id": N(str(g_id))}]}
        return emit(snap, big_spec)

    lines = big_lines()
    long_at = [i for i, ln in enumerate(lines)
               if len(ln) > 600000]
    check(len(long_at) == 1, "v6 overlong fixture shape")
    li = long_at[0]
    # the good table's record follows the overlong line
    check(lines[li + 1].split("\t")[1] == b"g".hex(),
          "v6 overlong fixture: good record after long line")
    # correct receipt: only the affected table is skipped,
    # the good table after it is compared
    p, _o, _n = run_pair(tmp, lines, big_lines(g_id=2))
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["complete"] is False
          and [t["table"] for t in got["skipped_tables"]]
              == ["big"]
          and got["skipped_tables"][0]["reason"]
              == "value_too_large"
          and got["totals"]["added"] == 1
          and got["totals"]["deleted"] == 1
          and got["totals"]["rows_old"] == 2
          and got["totals"]["rows_new"] == 2,
          f"v6 overlong correct receipt: {got['totals']}")
    # hash / row-count accounting: the receipt records count
    # includes the drained record; wrong counts refuse
    receipt = lines[-1].split("\t")
    records_field = [f for f in receipt
                     if f.startswith("records=")][0]
    value_lines = [ln for ln in lines
                   if not ln.startswith("!")]
    check(int(records_field.split("=")[1])
          == len(value_lines),
          "v6 overlong receipt records include drained line")
    expect_refusal(tmp, reseal(lines, overrides={
        "records": len(value_lines) + 1}), lines,
        "overlong receipt record count mismatch")
    rows_bad = (f"{DB.hex()}.{b'big'.hex()}:1,"
                f"{DB.hex()}.{b'g'.hex()}:7")
    expect_refusal(tmp, reseal(lines, overrides={
        "rows": rows_bad}), lines,
        "overlong receipt per-table rows mismatch")
    expect_refusal(tmp, reseal(lines, overrides={
        "tables": 3}), lines,
        "overlong receipt table count mismatch")
    print("ok v6 overlong correct receipt skips only big, "
          "good table compared; count accounting refuses")
    # corrupted byte AFTER the former 600000 line cap, a
    # valid-looking good record after it, original receipt:
    # must refuse, empty stdout, no sensitive bytes out
    corrupt = list(lines)
    ln = corrupt[li]
    pos = 650000
    check(pos > 600000 and pos < len(ln),
          "v6 corruption position past former cap")
    corrupt[li] = (ln[:pos] + "secret-overlong"
                   + ln[pos + len("secret-overlong"):])
    p = expect_refusal(tmp, corrupt, lines,
                       "overlong corrupted byte past cap, "
                       "original receipt")
    check("secret-overlong" not in p.stderr
          and "AAAA" not in p.stderr,
          "v6 overlong refusal leaks no sensitive bytes")
    # a single flipped hex digit past the cap also refuses
    flip = list(lines)
    flip[li] = (ln[:pos]
                + ("0" if ln[pos] != "0" else "1")
                + ln[pos + 1:])
    expect_refusal(tmp, flip, lines,
                   "overlong flipped hex digit past cap")
    # malformed prefix of an overlong line refuses (bad
    # kind / table / row, and a head with no tabs at all),
    # even re-sealed, with no sensitive bytes in the refusal
    for label, mutate in (
            ("bad kind", lambda f: f.__setitem__(4, "bogus")),
            ("bad table", lambda f: f.__setitem__(
                1, b"ghost".hex())),
            ("bad row", lambda f: f.__setitem__(3, "x"))):
        bad = list(lines)
        fields = bad[li].split("\t")
        mutate(fields)
        bad[li] = "\t".join(fields)
        p = expect_refusal(tmp, reseal(bad), lines,
                           f"overlong malformed prefix {label}")
        check("AAAA" not in p.stderr,
              f"v6 overlong {label} refusal leaks bytes")
    headless = list(lines)
    headless[li] = "x" * 650000 + "secret-overlong"
    p = expect_refusal(tmp, reseal(headless), lines,
                       "overlong line with no field prefix")
    check("secret-overlong" not in p.stderr,
          "v6 headless overlong refusal leaks no bytes")
    # cancellation: producer cut inside the drained value,
    # and cut after the good record before the receipt
    cut_inside = lines[:li] + [lines[li][:700000]]
    p, _o, _n = run_pair(tmp, cut_inside, lines)
    check(p.returncode == 2 and p.stdout == "",
          "v6 overlong cut inside value must refuse")
    cut_after_good = lines[:-1]
    p, _o, _n = run_pair(tmp, cut_after_good, lines)
    check(p.returncode == 2 and p.stdout == "",
          "v6 overlong cut before receipt must refuse")
    # full-disk stand-in: a live disk budget the spill
    # cannot fit under refuses closed, empty stdout
    p, _o, _n = run_pair(tmp, lines, lines,
                         args=["--disk-budget", "1"])
    check(p.returncode == 2 and p.stdout == ""
          and "disk budget" in p.stderr
          and "AAAA" not in p.stderr,
          f"v6 overlong disk budget: {p.stderr[:160]}")
    print("ok v6 overlong corruption/malformed-prefix/"
          "cancellation/disk-budget refusals (empty stdout, "
          "no sensitive bytes)")

    # ---- 5) db-map: old-only, collisions, swaps, FK refs ----
    t_spec = ([(b"id", "int notnull"), (b"v", "int")],
              [b"id"], [])
    rows_a = [{b"id": N("1"), b"v": N("10")}]
    rows_b = [{b"id": N("1"), b"v": N("20")}]
    # OLD present only in the new snapshot refuses (CLI and
    # config), even though the map looks plausible
    old_a = emit({b"t": rows_a}, {b"t": t_spec}, db=b"a")
    new_b = emit({b"t": rows_a}, {b"t": t_spec}, db=b"b")
    p = expect_refusal(tmp, old_a, new_b,
                       "db-map OLD only in new snapshot",
                       extra_args=["--db-map", "b=c"])
    check("only in the new snapshot" in p.stderr,
          f"v6 db-map only-new message: {p.stderr}")
    expect_refusal(tmp, old_a, new_b,
                   "config db OLD only in new snapshot",
                   config_text="db b=c\n")
    # cyclic swap A<->B: each old name mapped once
    swap_old = emit_multi([(b"a", b"t", t_spec, rows_a),
                           (b"b", b"t", t_spec, rows_b)])
    swap_new = emit_multi([(b"a", b"t", t_spec, rows_b),
                           (b"b", b"t", t_spec, rows_a)])
    p, oldp, newp = run_pair(
        tmp, swap_old, swap_new,
        args=["--db-map", "a=b", "--db-map", "b=a"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp,
                            db_map={"a": "b", "b": "a"}),
          f"v6 db-map cyclic swap: {p.stderr} {got['tables']}")
    # chain A->B, B->C is not transitive and does not merge
    chain_new = emit_multi([(b"b", b"t", t_spec, rows_a),
                            (b"c", b"t", t_spec, rows_b)])
    p, oldp, newp = run_pair(
        tmp, swap_old, chain_new,
        args=["--db-map", "a=b", "--db-map", "b=c"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp,
                            db_map={"a": "b", "b": "c"}),
          f"v6 db-map chain: {p.stderr} {got['tables']}")
    # collisions refuse: two old dbs to one target, and a
    # target still present unrenamed in the old snapshot
    expect_refusal(tmp, swap_old, chain_new,
                   "db-map two old databases to one target",
                   extra_args=["--db-map", "a=c",
                               "--db-map", "b=c"])
    p = expect_refusal(tmp, swap_old, swap_new,
                       "db-map target unrenamed in old snapshot",
                       extra_args=["--db-map", "a=b"])
    check("collision" in p.stderr,
          f"v6 db-map collision message: {p.stderr}")
    disjoint_old = emit_multi([(b"a", b"t", t_spec, rows_a),
                               (b"b", b"u", t_spec, rows_b)])
    disjoint_new = emit_multi([(b"b", b"t", t_spec, rows_a),
                               (b"b", b"u", t_spec, rows_b)])
    p = expect_refusal(
        tmp, disjoint_old, disjoint_new,
        "db-map target unrenamed, disjoint tables",
        extra_args=["--db-map", "a=b"])
    check("collision" in p.stderr,
          f"v6 db-map disjoint collision: {p.stderr}")
    expect_refusal(tmp, swap_old, chain_new,
                   "config db two old databases to one target",
                   config_text="db a=c\ndb b=c\n")
    print("ok v6 db-map old-only refusal, cyclic swap, "
          "chain, collisions refuse")
    # FK references follow the mapping (child and parent
    # databases renamed independently, orphan counted once)
    fk_child_cols = [(b"id", "int notnull"), (b"pid", "int")]

    def cross_fk_spec(child_db, parent_db):
        return (fk_child_cols, [b"id"], [{
            "meta": meta("fk_x"),
            "pairs": [(b"pid", (parent_db, b"p"), b"id")]}])

    cross_old = emit_multi([
        (b"b", b"p", parent, [{b"id": N("1")}]),
        (b"a", b"c", cross_fk_spec(b"a", b"b"),
         [{b"id": N("1"), b"pid": N("9")}])])
    cross_new = emit_multi([
        (b"b2", b"p", parent, [{b"id": N("1")}]),
        (b"a2", b"c", cross_fk_spec(b"a2", b"b2"),
         [{b"id": N("1"), b"pid": N("9")}])])
    p, oldp, newp = run_pair(
        tmp, cross_old, cross_new,
        args=["--db-map", "a=a2", "--db-map", "b=b2"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["totals"]["orphans_old"] == 1
          and got["totals"]["orphans_new"] == 1
          and got["foreign_keys"][0]["child"]["db"] == "a2"
          and got["foreign_keys"][0]["parent"]["db"] == "b2"
          and got == oracle("", oldp, newp,
                            db_map={"a": "a2", "b": "b2"}),
          f"v6 db-map FK references: {p.stderr} {got}")
    # cyclic swap with an FK across the swapped databases
    swap_fk_old = emit_multi([
        (b"b", b"p", parent, [{b"id": N("1")}]),
        (b"a", b"c", cross_fk_spec(b"a", b"b"),
         [{b"id": N("1"), b"pid": N("1")}])])
    swap_fk_new = emit_multi([
        (b"a", b"p", parent, [{b"id": N("1")}]),
        (b"b", b"c", cross_fk_spec(b"b", b"a"),
         [{b"id": N("1"), b"pid": N("1")}])])
    p, oldp, newp = run_pair(
        tmp, swap_fk_old, swap_fk_new,
        args=["--db-map", "a=b", "--db-map", "b=a"])
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got == oracle("", oldp, newp,
                            db_map={"a": "b", "b": "a"}),
          f"v6 db-map cyclic FK swap: {p.stderr} {got}")
    print("ok v6 db-map FK references under mapping "
          "(cross-db + cyclic swap)")

    # producer side: real Mask DDL with renumbered FK and
    # index names compares as renames, not add+remove
    mask = os.path.join(HERE, "..", "blood-mask", "mask")
    if os.path.exists(mask):
        def snap_sql(fk_name, idx_name):
            return (
                "USE `synthetic`;\n"
                "CREATE TABLE `p` (`id` int PRIMARY KEY);\n"
                "CREATE TABLE `c2` (`id` int PRIMARY KEY, "
                "`pid` int, `v` int, "
                f"KEY `{idx_name}` (`v`), "
                f"CONSTRAINT `{fk_name}` FOREIGN KEY (`pid`) "
                "REFERENCES `p` (`id`));\n"
                "INSERT INTO `p` VALUES (1);\n"
                "INSERT INTO `c2` VALUES (1,9,5);\n")

        def mask_snap(sql, label):
            sqlp = os.path.join(tmp, label + ".sql")
            with open(sqlp, "w") as f:
                f.write(sql)
            proc = subprocess.run(
                [mask, "--snapshot", sqlp], cwd=tmp,
                capture_output=True)
            check(proc.returncode == 0,
                  f"v6 mask {label}: {proc.stderr!r}")
            return proc.stdout.decode().splitlines()

        lines_o = mask_snap(snap_sql("c2_ibfk_1", "idx_1"),
                            "v6-mask-old")
        lines_n = mask_snap(snap_sql("c2_ibfk_3", "idx_3"),
                            "v6-mask-new")
        p, _o, _n = run_pair(tmp, lines_o, lines_n)
        got = json.loads(p.stdout)
        sch = got["schema"]
        check(p.returncode == 1 and got["identical"] is False
              and [(e["constraint_old"], e["constraint_new"])
                   for e in sch["foreign_keys_renamed"]]
                  == [("c2_ibfk_1", "c2_ibfk_3")]
              and [(e["old_name"], e["new_name"])
                   for e in sch["indexes_renamed"]]
                  == [("idx_1", "idx_3")]
              and sch["foreign_keys_added"] == []
              and sch["foreign_keys_removed"] == []
              and sch["indexes_added"] == []
              and sch["indexes_removed"] == []
              and got["totals"]["orphans_old"] == 1
              and got["totals"]["orphans_new"] == 1,
              f"v6 mask renumbered names: {sch}")
        print("ok v6 mask DDL renumbered FK+index names "
              "compare as renames")
    else:
        print("skip v6 mask renumber check "
              "(../blood-mask/mask missing)")


def v7_cases(tmp):
    # (Real-server dumps confirm the
    # rename/KEY-order behaviour and leaves rows_identical
    # optional): (1a) index rename following an FK rename,
    # (1b) KEY-line order only = identical, (2)
    # rows_identical tri-state, (3) README "renamed" =
    # same definition, other name, (4) no speed-gain claim
    # from single runs.
    def csv_rows(text):
        return list(csv.DictReader(io.StringIO(text)))

    def csv_count(rows, section, metric=None, value=None):
        return sum(1 for r in rows
                   if r["section"] == section
                   and (metric is None
                        or r["metric"] == metric)
                   and (value is None
                        or r["value"] == str(value)))

    def meta(name):
        return f"{name.encode().hex()}|no_action|no_action|simple"

    parent = ([(b"id", "int notnull")], [b"id"], [])
    child_cols = [(b"id", "int notnull"), (b"pid", "int"),
                  (b"v", "int")]
    snap = {b"p": [{b"id": N("1")}],
            b"c2": [{b"id": N("1"), b"pid": N("9"),
                     b"v": N("5")}]}

    def child_spec(fk_name, idx_name, idx_col):
        groups = [{"meta": meta(fk_name),
                   "pairs": [(b"pid", b"p", b"id")]}]
        idx = [f"index:{idx_name.encode().hex()}:"
               f"{idx_col.hex()}"]
        return (child_cols, [b"id"], groups, idx)

    # ---- 1a) backing index follows the FK rename ----
    old = emit(snap, {b"p": parent, b"c2": child_spec(
        "c2_ibfk_1", "c2_ibfk_1", b"pid")})
    new = emit(snap, {b"p": parent, b"c2": child_spec(
        "c2_ibfk_3", "c2_ibfk_3", b"pid")})
    p, oldp, newp = run_pair(tmp, old, new)
    got = json.loads(p.stdout)
    sch = got["schema"]
    check(p.returncode == 1 and got["identical"] is False
          and got["rows_identical"] is True
          and len(sch["foreign_keys_renamed"]) == 1
          and len(sch["indexes_renamed"]) == 1
          and sch["foreign_keys_added"] == []
          and sch["foreign_keys_removed"] == []
          and sch["indexes_added"] == []
          and sch["indexes_removed"] == []
          and sch["indexes_renamed"][0]
              ["follows_foreign_key"] == "c2_ibfk_3"
          and got["totals"]["orphans_old"] == 1
          and got["totals"]["orphans_new"] == 1
          and got == oracle("", oldp, newp),
          f"v7 follows fk: {sch} rows={got.get('rows_identical')}")
    p, _o, _n = run_pair(tmp, old, new, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(p.returncode == 1
          and csv_count(rows, "schema_fk_renamed",
                        "c2_ibfk_1->c2_ibfk_3", 1) == 1
          and csv_count(rows, "schema_index_renamed",
                        "c2_ibfk_1->c2_ibfk_3", 1) == 1
          and csv_count(
              rows,
              "schema_index_renamed_follows_foreign_key",
              "c2_ibfk_3", 1) == 1
          and csv_count(rows, "total", "rows_identical", 1) == 1
          and csv_count(rows, "total",
                        "rows_identical_unknown", 0) == 1,
          "v7 follows fk csv")
    print("ok v7 index rename follows FK rename "
          "(exactly 1+1, follows_foreign_key=c2_ibfk_3, "
          "rows_identical=true, exit 1, JSON+CSV)")
    # negatives: names match but columns do not, and
    # columns match but index names do not
    for label, spec_o, spec_n in [
            ("columns differ",
             child_spec("c2_ibfk_1", "c2_ibfk_1", b"v"),
             child_spec("c2_ibfk_3", "c2_ibfk_3", b"v")),
            ("index names differ",
             child_spec("c2_ibfk_1", "idx_1", b"pid"),
             child_spec("c2_ibfk_3", "idx_3", b"pid"))]:
        p, oldp, newp = run_pair(
            tmp, emit(snap, {b"p": parent, b"c2": spec_o}),
            emit(snap, {b"p": parent, b"c2": spec_n}))
        got = json.loads(p.stdout)
        sch = got["schema"]
        check(len(sch["foreign_keys_renamed"]) == 1
              and len(sch["indexes_renamed"]) == 1
              and sch["indexes_renamed"][0]
                  ["follows_foreign_key"] is None
              and got == oracle("", oldp, newp),
              f"v7 follows negative {label}: {sch}")
    print("ok v7 follows negatives (column or name "
          "mismatch -> follows_foreign_key=null)")
    # composite FK backing index follows too
    comp_parent = ([(b"a", "int notnull"),
                    (b"b", "int notnull")], [b"a", b"b"], [])
    comp_cols = [(b"id", "int notnull"), (b"x", "int"),
                 (b"y", "int")]
    comp_snap = {b"p": [{b"a": N("1"), b"b": N("2")}],
                 b"c2": [{b"id": N("1"), b"x": N("1"),
                          b"y": N("2")}]}

    def comp_spec(name):
        groups = [{"meta": meta(name),
                   "pairs": [(b"x", b"p", b"a"),
                             (b"y", b"p", b"b")]}]
        idx = [f"index:{name.encode().hex()}:"
               f"{b'x'.hex()},{b'y'.hex()}"]
        return (comp_cols, [b"id"], groups, idx)

    p, oldp, newp = run_pair(
        tmp,
        emit(comp_snap, {b"p": comp_parent,
                         b"c2": comp_spec("fk_old")}),
        emit(comp_snap, {b"p": comp_parent,
                         b"c2": comp_spec("fk_new")}))
    got = json.loads(p.stdout)
    sch = got["schema"]
    check(p.returncode == 1
          and len(sch["composite_foreign_keys_renamed"]) == 1
          and len(sch["indexes_renamed"]) == 1
          and sch["indexes_renamed"][0]
              ["follows_foreign_key"] == "fk_new"
          and got["rows_identical"] is True
          and got == oracle("", oldp, newp),
          f"v7 composite follows: {sch}")
    print("ok v7 composite FK backing index follows")

    # ---- 1b) KEY-line order only = identical, exit 0 ----
    t_cols = [(b"id", "int notnull"), (b"pid", "int"),
              (b"v", "int")]
    t_rows = {b"t": [{b"id": N("1"), b"pid": N("2"),
                      b"v": N("3")}]}

    def t_spec(descs):
        return (t_cols, [b"id"], [], descs)

    idx_a = f"index:{b'idx_a'.hex()}:{b'pid'.hex()}"
    idx_b = f"index:{b'idx_b'.hex()}:{b'v'.hex()}"
    p, oldp, newp = run_pair(
        tmp, emit(t_rows, {b"t": t_spec([idx_a, idx_b])}),
        emit(t_rows, {b"t": t_spec([idx_b, idx_a])}))
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["identical"] is True
          and got["rows_identical"] is True
          and got["schema"]["indexes_added"] == []
          and got["schema"]["indexes_removed"] == []
          and got["schema"]["indexes_renamed"] == []
          and got == oracle("", oldp, newp),
          f"v7 key order synthetic: {got['schema']}")
    print("ok v7 KEY order only (synthetic) identical exit 0")

    # ---- 2) rows_identical tri-state matrix ----
    g_spec = ([(b"id", "int notnull"), (b"v", "varchar(20)")],
              [b"id"], [])
    g_old = emit({b"g": [{b"id": N("1"), b"v": S("x")}]},
                 {b"g": g_spec})
    g_changed = emit({b"g": [{b"id": N("1"), b"v": S("y")}]},
                     {b"g": g_spec})
    p, oldp, newp = run_pair(tmp, g_old, g_old)
    got = json.loads(p.stdout)
    check(p.returncode == 0 and got["rows_identical"] is True
          and got == oracle("", oldp, newp),
          "v7 rows_identical true identical")
    p, oldp, newp = run_pair(tmp, g_old, g_changed)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["rows_identical"] is False
          and got["totals"]["changed"] == 1
          and got == oracle("", oldp, newp),
          "v7 rows_identical false changed row")
    # skipped table, equal receipt counts -> null (unknown),
    # even though contents in fact differ
    log_spec = ([(b"m", "varchar(20)")], [], [])
    schema = {b"g": g_spec, b"log": log_spec}
    skip_old = emit({b"g": [{b"id": N("1"), b"v": S("x")}],
                     b"log": [{b"m": S("a")}, {b"m": S("b")}]},
                    schema)
    skip_eq = emit({b"g": [{b"id": N("1"), b"v": S("x")}],
                    b"log": [{b"m": S("a")}, {b"m": S("c")}]},
                   schema)
    p, oldp, newp = run_pair(tmp, skip_old, skip_eq)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["rows_identical"] is None
          and got["identical"] is False
          and got["identical_modeled"] is False
          and got["skipped_tables"][0]["row_counts_differ"]
              is False
          and got == oracle("", oldp, newp),
          f"v7 rows_identical null skipped equal: {got}")
    p, _o, _n = run_pair(tmp, skip_old, skip_eq, args=["--csv"])
    rows = csv_rows(p.stdout)
    check(csv_count(rows, "total", "rows_identical", 0) == 1
          and csv_count(rows, "total",
                        "rows_identical_unknown", 1) == 1,
          "v7 rows_identical null csv")
    # skipped table, receipt counts differ -> false
    skip_diff = emit(
        {b"g": [{b"id": N("1"), b"v": S("x")}],
         b"log": [{b"m": S("a")}] * 5}, schema)
    p, oldp, newp = run_pair(tmp, skip_old, skip_diff)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["rows_identical"] is False
          and got["skipped_tables"][0]["row_counts_differ"]
              is True
          and got == oracle("", oldp, newp),
          "v7 rows_identical false skipped counts differ")
    # skipped equal counts but a good table provably
    # changed -> false, not null
    skip_changed = emit(
        {b"g": [{b"id": N("1"), b"v": S("y")}],
         b"log": [{b"m": S("a")}, {b"m": S("b")}]}, schema)
    p, oldp, newp = run_pair(tmp, skip_old, skip_changed)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["rows_identical"] is False
          and got == oracle("", oldp, newp),
          "v7 rows_identical false provable elsewhere")
    # unmodeled presence, equal compared rows -> true,
    # still incomplete / exit 1 (no exit-code change)
    um_spec = (g_spec[0], g_spec[1], g_spec[2], [],
               "engine=innodb,check_constraints")
    um = emit({b"g": [{b"id": N("1"), b"v": S("x")}]},
              {b"g": um_spec})
    p, oldp, newp = run_pair(tmp, um, um)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["rows_identical"] is True
          and got["complete"] is False
          and got["identical"] is False
          and got == oracle("", oldp, newp),
          "v7 rows_identical true unmodeled equal rows")
    # skipped view item, equal table rows -> true (the
    # view definition is unknown, table rows are proven)
    skip_line = [f"!skip\t{DB.hex()}\t{b'v'.hex()}\tview"]
    with_view = emit({b"g": [{b"id": N("1"), b"v": S("x")}]},
                     {b"g": g_spec}, extra_lines=skip_line)
    p, oldp, newp = run_pair(tmp, with_view, with_view)
    got = json.loads(p.stdout)
    check(p.returncode == 1 and got["rows_identical"] is True
          and got["identical_modeled"] is False
          and got == oracle("", oldp, newp),
          "v7 rows_identical true skipped view equal rows")
    print("ok v7 rows_identical true/false/null matrix "
          "(identical, changed, skipped equal=null, skipped "
          "differ=false, provable elsewhere=false, "
          "unmodeled/view=true; exit codes unchanged)")

    # ---- Mask DDL: follows + KEY order through producer ----
    mask = os.path.join(HERE, "..", "blood-mask", "mask")
    if os.path.exists(mask):
        def mask_snap(sql, label):
            sqlp = os.path.join(tmp, label + ".sql")
            with open(sqlp, "w") as f:
                f.write(sql)
            proc = subprocess.run(
                [mask, "--snapshot", sqlp], cwd=tmp,
                capture_output=True)
            check(proc.returncode == 0,
                  f"v7 mask {label}: {proc.stderr!r}")
            return proc.stdout.decode().splitlines()

        def fk_sql(name):
            return (
                "USE `synthetic`;\n"
                "CREATE TABLE `p` (`id` int PRIMARY KEY);\n"
                "CREATE TABLE `c2` (`id` int PRIMARY KEY, "
                "`pid` int, "
                f"KEY `{name}` (`pid`), "
                f"CONSTRAINT `{name}` FOREIGN KEY (`pid`) "
                "REFERENCES `p` (`id`));\n"
                "INSERT INTO `p` VALUES (1);\n"
                "INSERT INTO `c2` VALUES (1,9);\n")

        lines_o = mask_snap(fk_sql("c2_ibfk_1"), "v7-mask-old")
        lines_n = mask_snap(fk_sql("c2_ibfk_3"), "v7-mask-new")
        p, _o, _n = run_pair(tmp, lines_o, lines_n)
        got = json.loads(p.stdout)
        sch = got["schema"]
        check(p.returncode == 1
              and len(sch["foreign_keys_renamed"]) == 1
              and len(sch["indexes_renamed"]) == 1
              and sch["indexes_renamed"][0]
                  ["follows_foreign_key"] == "c2_ibfk_3"
              and got["rows_identical"] is True
              and sch["foreign_keys_added"] == []
              and sch["foreign_keys_removed"] == []
              and sch["indexes_added"] == []
              and sch["indexes_removed"] == [],
              f"v7 mask follows: {sch}")
        print("ok v7 mask DDL backing index follows FK "
              "rename (exactly 1+1)")

        def key_sql(order):
            keys = {"a": "KEY `idx_a` (`pid`)",
                    "b": "KEY `idx_b` (`v`)"}
            joined = ", ".join(keys[k] for k in order)
            return (
                "USE `synthetic`;\n"
                "CREATE TABLE `t` (`id` int PRIMARY KEY, "
                f"`pid` int, `v` int, {joined});\n"
                "INSERT INTO `t` VALUES (1,2,3);\n")

        lines_o = mask_snap(key_sql("ab"), "v7-key-old")
        lines_n = mask_snap(key_sql("ba"), "v7-key-new")
        p, _o, _n = run_pair(tmp, lines_o, lines_n)
        got = json.loads(p.stdout)
        check(p.returncode == 0 and got["identical"] is True
              and got["rows_identical"] is True,
              f"v7 mask key order: {got['schema']}")
        print("ok v7 mask DDL KEY-line order only "
              "identical exit 0")
    else:
        print("skip v7 mask checks (../blood-mask/mask "
              "missing)")

    # ---- 3+4) README wording ----
    with open(os.path.join(HERE, "README.md")) as f:
        readme = f.read()
    low = readme.lower()
    check("renamed" in low
          and "same definition" in low
          and "other name" in low
          and "follows_foreign_key" in readme
          and "rows_identical" in readme
          and "no speed-gain claim" in low
          and "single run" in low
          and "not faster" in low
          and "delta is faster" not in low
          and "speed gain" not in low.replace(
              "no speed-gain claim", ""),
          "v7 README renamed/rows_identical/speed wording")
    p = run_delta(["--help"], tmp)
    check(p.returncode == 0
          and "follows_foreign_key" in p.stdout
          and "rows_identical" in p.stdout
          and "same definition under another name" in p.stdout,
          "v7 help wording")
    print("ok v7 README/help: renamed = same definition, "
          "other name; no speed-gain claim from single runs")


def v11_cases(tmp):
    # accented names whole in JSON and CSV: json_name and
    # csv_field copied byte by byte and dropped every
    # non-ASCII byte (é-mail -> "-mail", ü -> "")
    cols = [(b"id", "bigint notnull"),
            ("é-mail".encode(), "varchar(120)"),
            ("ü".encode(), "varchar(120)")]
    schema = {b"t": (cols, [b"id"], [])}
    def snap(val):
        return emit({b"t": [{b"id": N("1"),
                             "é-mail".encode(): S(val),
                             "ü".encode(): S(val)}]},
                    schema)
    oldp = os.path.join(tmp, "v11-old.snap")
    newp = os.path.join(tmp, "v11-new.snap")
    write_lines(oldp, snap("a@example.test"))
    write_lines(newp, snap("b@example.test"))
    p = run_delta([oldp, newp], tmp)
    got = json.loads(p.stdout) if p.stdout else {}
    tbl = got.get("tables", [{}])[0]
    check(p.returncode == 1
          and tbl.get("column_order_old")
              == ["id", "é-mail", "ü"]
          and tbl.get("changed_columns")
              == [{"column": "é-mail", "rows": 1},
                  {"column": "ü", "rows": 1}],
          f"v11 accented names in JSON: {tbl}")
    pc = run_delta(["--csv", oldp, newp], tmp)
    check(pc.returncode == 1 and "é-mail" in pc.stdout
          and "ü" in pc.stdout,
          "v11 accented names in CSV")
    print("ok v11 accented names")


def v10_cases(tmp):
    # v8 semantics at v10 caps (real MySQL/MariaDB:
    # caps too low): MAX_TABLES 1024->8192,
    # MAX_FKS 128->4096 per snapshot per kind (config FK cap
    # is MAX_FKS too, so 4096), MAX_FK_UNION 256->8192,
    # MAX_FK_DESCRIPTORS 384->12288 (= 8192 union + 4096
    # config). The cap is per snapshot (single-column and
    # composite separately), not across the unpaired old+new
    # union; the pre-pair union is bounded separately.
    # Diagnostic precedence: when the
    # incoming snapshot is already at its cap and the union
    # is also full, the refusal names the snapshot cap, not
    # the combined union. Distinct child tables, one FK
    # each (the synthetic shape), generated
    # programmatically.
    def meta(name):
        return f"{name.encode().hex()}|no_action|no_action|simple"

    def build(n, composite, side, prefix="c"):
        schema = {}
        snap = {}
        if composite:
            schema[b"p"] = ([(b"a", "int notnull"),
                             (b"b", "int notnull")],
                            [b"a", b"b"], [])
            snap[b"p"] = [{b"a": N("1"), b"b": N("2")}]
        else:
            schema[b"p"] = ([(b"id", "int notnull")],
                            [b"id"], [])
            snap[b"p"] = [{b"id": N("1")}]
        for i in range(n):
            t = f"{prefix}{i:04d}".encode()
            name = f"fk_{side}_{i}"
            if composite:
                cols = [(b"id", "int notnull"),
                        (b"x", "int"), (b"y", "int")]
                groups = [{"meta": meta(name),
                           "pairs": [(b"x", b"p", b"a"),
                                     (b"y", b"p", b"b")]}]
                snap[t] = [{b"id": N("1"), b"x": N("1"),
                            b"y": N("2")}]
            else:
                cols = [(b"id", "int notnull"),
                        (b"pid", "int")]
                groups = [{"meta": meta(name),
                           "pairs": [(b"pid", b"p", b"id")]}]
                snap[t] = [{b"id": N("1"), b"pid": N("1")}]
            schema[t] = (cols, [b"id"], groups)
        return emit(snap, schema)

    def union_stream(n, composite):
        # One child table dropped/recreated n times, a new
        # constraint name each incarnation: cleared
        # descriptors stay counted toward the union, so the
        # (8193)rd descriptor crosses MAX_FK_UNION while the
        # snapshot itself never holds more than one FK.
        body = ["!blood-delta-stream\t4\tblood-mask\t9"]
        if composite:
            body.append(schema_line(
                DB, b"p",
                ([(b"a", "int notnull"),
                  (b"b", "int notnull")], [b"a", b"b"], [])))
            cols = [(b"id", "int notnull"),
                    (b"x", "int"), (b"y", "int")]
        else:
            body.append(schema_line(
                DB, b"p",
                ([(b"id", "int notnull")], [b"id"], [])))
            cols = [(b"id", "int notnull"), (b"pid", "int")]
        for i in range(n):
            if composite:
                groups = [{"meta": meta(f"fk_{i}"),
                           "pairs": [(b"x", b"p", b"a"),
                                     (b"y", b"p", b"b")]}]
            else:
                groups = [{"meta": meta(f"fk_{i}"),
                           "pairs": [(b"pid", b"p", b"id")]}]
            body.append(schema_line(DB, b"c",
                                    (cols, [b"id"], groups)))
            if i < n - 1:
                body.append(f"!drop\t{DB.hex()}\t{b'c'.hex()}")
        def val(t, c, v):
            return (f"{DB.hex()}\t{t.hex()}\t{c.hex()}\t0"
                    f"\tnumber\t{v.encode().hex()}")
        recs = 0
        if composite:
            for c, v in ((b"a", "1"), (b"b", "2")):
                body.append(val(b"p", c, v))
                recs += 1
            for c, v in ((b"id", "1"), (b"x", "1"),
                         (b"y", "2")):
                body.append(val(b"c", c, v))
                recs += 1
        else:
            body.append(val(b"p", b"id", "1"))
            recs += 1
            for c in (b"id", b"pid"):
                body.append(val(b"c", c, "1"))
                recs += 1
        return seal(body, recs, {b"p": 1, b"c": 1})

    for composite in (False, True):
        kind = "composite" if composite else "single-column"
        renamed_key = ("composite_foreign_keys_renamed"
                       if composite
                       else "foreign_keys_renamed")
        added_key = ("composite_foreign_keys_added"
                     if composite else "foreign_keys_added")
        removed_key = ("composite_foreign_keys_removed"
                       if composite
                       else "foreign_keys_removed")
        # Small renamed case still checked against the
        # independent oracle; at-cap renamed (4096/snapshot,
        # 8192 pre-pair descriptors = the union bound
        # exactly) checked by known counts.
        for n in (65, 4096):
            p, oldp, newp = run_pair(
                tmp, build(n, composite, "old"),
                build(n, composite, "new"))
            got = json.loads(p.stdout) if p.stdout else {}
            sch = got.get("schema", {})
            check(p.returncode == 1
                  and got.get("identical") is False
                  and got.get("rows_identical") is True
                  and len(sch.get(renamed_key, [])) == n
                  and sch.get(added_key) == []
                  and sch.get(removed_key) == []
                  and got["totals"]["orphans_old"] == 0
                  and got["totals"]["orphans_new"] == 0
                  and got["totals"]["unchanged"] == n + 1
                  and (composite
                       or len(got["foreign_keys"]) == n),
                  f"v10 {kind} {n} renamed/snapshot: "
                  f"rc={p.returncode} {p.stderr.strip()}")
            if n == 65:
                check(got == oracle("", oldp, newp),
                      f"v10 {kind} 65 renamed != oracle")
            print(f"ok v10 {kind} FK cap: {n} renamed FKs "
                  f"per snapshot = {n} renames, exit 1")
        # 4097 per snapshot refuses, naming the scope
        p, _o, _n = run_pair(
            tmp, build(4097, composite, "old"),
            build(4097, composite, "new"))
        check(p.returncode == 2 and p.stdout == ""
              and "too many" in p.stderr
              and "4096" in p.stderr
              and "per snapshot" in p.stderr
              and "old snapshot" in p.stderr,
              f"v10 {kind} 4097/snapshot: "
              f"rc={p.returncode} {p.stderr.strip()}")
        print(f"ok v10 {kind} FK cap: 4097 per snapshot "
              f"refuses exit 2 (cap named per snapshot)")
        # 4097 on one side only: the union (4097) fits the
        # 8192 pre-pair bound, so this refusal can only be
        # the per-snapshot cap
        p, _o, _n = run_pair(
            tmp, build(4097, composite, "old"),
            build(0, composite, "new"))
        check(p.returncode == 2 and p.stdout == ""
              and "per snapshot" in p.stderr
              and "old snapshot" in p.stderr
              and "combined" not in p.stderr,
              f"v10 {kind} 4097 old-only: "
              f"rc={p.returncode} {p.stderr.strip()}")
        print(f"ok v10 {kind} FK cap: 4097 old-only refuses "
              f"(per-snapshot, not union)")
        # Diagnostic precedence: 4096 old +
        # 4097 new distinct names reaches both bounds on
        # the last new FK (new side at 4096, union at
        # 8192); the refusal must name the new-snapshot
        # cap, not the combined union.
        p, _o, _n = run_pair(
            tmp, build(4096, composite, "old"),
            build(4097, composite, "new"))
        check(p.returncode == 2 and p.stdout == ""
              and "new snapshot" in p.stderr
              and "4096" in p.stderr
              and "per snapshot" in p.stderr
              and "combined" not in p.stderr,
              f"v10 {kind} precedence 4096+4097: "
              f"rc={p.returncode} {p.stderr.strip()}")
        print(f"ok v10 {kind} FK cap: 4096 old + 4097 new "
              f"names new-snapshot cap, not union")
        # Union over with neither snapshot over: cleared
        # descriptors from drop/recreate accumulate past
        # the 8192 pre-pair bound.
        p, _o, _n = run_pair(
            tmp, union_stream(8193, composite),
            build(0, composite, "new"))
        check(p.returncode == 2 and p.stdout == ""
              and "combined" in p.stderr
              and "8192" in p.stderr,
              f"v10 {kind} union 8193: rc={p.returncode} "
              f"{p.stderr.strip()}")
        print(f"ok v10 {kind} FK cap: 8193rd cleared "
              f"descriptor refuses naming the 8192 union")

    # Disjoint sets: 65 old-only + 65 new-only on distinct
    # child tables compare as 65 removed + 65 added, not a
    # cap refusal and not renames.
    p, oldp, newp = run_pair(
        tmp, build(65, False, "old", prefix="c"),
        build(65, False, "new", prefix="d"))
    got = json.loads(p.stdout)
    sch = got["schema"]
    check(p.returncode == 1
          and len(sch["foreign_keys_removed"]) == 65
          and len(sch["foreign_keys_added"]) == 65
          and sch["foreign_keys_renamed"] == []
          and got == oracle("", oldp, newp),
          f"v10 disjoint 65+65: rc={p.returncode} "
          f"{p.stderr.strip()}")
    print("ok v10 FK cap: disjoint 65 old-only + 65 new-only "
          "= 65 removed + 65 added, exit 1")

    # A config FK (its own 4096 cap) on top of 4096 renamed
    # schema FKs: 8193 descriptors pre-pair, within the
    # 12288 descriptor bound, still compares.
    oldp = os.path.join(tmp, "v10-cfg-old.snap")
    newp = os.path.join(tmp, "v10-cfg-new.snap")
    cfgp = os.path.join(tmp, "v10-config.txt")
    write_lines(oldp, build(4096, False, "old"))
    write_lines(newp, build(4096, False, "new"))
    with open(cfgp, "w") as f:
        f.write("fk synthetic.c0000.id synthetic.p.id\n")
    p = run_delta(["--config", cfgp, oldp, newp], tmp)
    got = json.loads(p.stdout) if p.stdout else {}
    check(p.returncode == 1
          and len(got.get("schema", {}).get(
              "foreign_keys_renamed", [])) == 4096
          and len(got.get("foreign_keys", [])) == 4097
          and got["totals"]["orphans_old"] == 0
          and got["totals"]["orphans_new"] == 0,
          f"v10 config FK + 4096 renamed: "
          f"rc={p.returncode} {p.stderr.strip()}")
    print("ok v10 FK cap: config FK + 4096 renamed schema "
          "FKs compares (4097 FK entries, exit 1)")

    # Config FK cap itself: 4097 config FKs refuse naming
    # the 4096 config cap (parse-time, before any table
    # existence check).
    with open(cfgp, "w") as f:
        for i in range(4097):
            f.write(f"fk synthetic.c{i:04d}.pid "
                    f"synthetic.p.id\n")
    write_lines(oldp, build(0, False, "old"))
    write_lines(newp, build(0, False, "new"))
    p = run_delta(["--config", cfgp, oldp, newp], tmp)
    check(p.returncode == 2 and p.stdout == ""
          and "4096 config foreign keys" in p.stderr,
          f"v10 config 4097 FKs: rc={p.returncode} "
          f"{p.stderr.strip()}")
    print("ok v10 FK cap: 4097 config FKs refuse exit 2 "
          "(4096 config cap named)")

    # Table cap: 8192 tables identical compares exit 0;
    # 8193 tables refuse exit 2 naming 8192.
    def tables_stream(n):
        schema = {f"t{i:04d}".encode():
                  ([(b"id", "int notnull")], [b"id"], [])
                  for i in range(n)}
        return emit({t: [] for t in schema}, schema)
    p, _o, _n = run_pair(tmp, tables_stream(8192),
                         tables_stream(8192))
    got = json.loads(p.stdout) if p.stdout else {}
    check(p.returncode == 0
          and got.get("identical") is True
          and len(got.get("tables", [])) == 8192,
          f"v10 8192 tables: rc={p.returncode} "
          f"{p.stderr.strip()}")
    print("ok v10 table cap: 8192 tables identical, exit 0")
    p, _o, _n = run_pair(tmp, tables_stream(8193),
                         tables_stream(0))
    check(p.returncode == 2 and p.stdout == ""
          and "too many tables" in p.stderr
          and "8192" in p.stderr,
          f"v10 8193 tables: rc={p.returncode} "
          f"{p.stderr.strip()}")
    print("ok v10 table cap: 8193 tables refuse exit 2 "
          "(8192 cap named)")

    # Scale shape: 1500 tables + 2000 FKs gives a
    # report, with a few renamed FKs and known row counts.
    # Parent p + 1499 children; first 501 children carry a
    # second FK (501*2 + 998 = 2000). New side: 3 FKs
    # renamed, 5 rows changed into orphans, 2 rows
    # deleted, 1 row added.
    def scale(side):
        schema = {b"p": ([(b"id", "int notnull")],
                         [b"id"], [])}
        snap = {b"p": [{b"id": N("1")}]}
        for i in range(1499):
            t = f"c{i:04d}".encode()
            two = i < 501
            cols = [(b"id", "int notnull"), (b"pid", "int")]
            if two:
                cols.append((b"pid2", "int"))
            name = f"fk_{i}"
            if side == "new" and i in (10, 11, 12):
                name = f"fk_{i}_renamed"
            groups = [{"meta": meta(name),
                       "pairs": [(b"pid", b"p", b"id")]}]
            if two:
                groups.append(
                    {"meta": meta(f"fk2_{i}"),
                     "pairs": [(b"pid2", b"p", b"id")]})
            schema[t] = (cols, [b"id"], groups)
            row = {b"id": N("1"), b"pid": N("1")}
            if two:
                row[b"pid2"] = N("1")
            if side == "new" and i < 5:
                row[b"pid"] = N("999")
            rows = [row]
            if side == "new" and i in (5, 6):
                rows = []
            if side == "new" and i == 7:
                extra = {b"id": N("2"), b"pid": N("1")}
                if two:
                    extra[b"pid2"] = N("1")
                rows = [row, extra]
            snap[t] = rows
        return emit(snap, schema)
    p, _o, _n = run_pair(tmp, scale("old"), scale("new"))
    got = json.loads(p.stdout) if p.stdout else {}
    sch = got.get("schema", {})
    check(p.returncode == 1
          and len(got.get("tables", [])) == 1500
          and len(got.get("foreign_keys", [])) == 2000
          and len(sch.get("foreign_keys_renamed", [])) == 3
          and sch.get("foreign_keys_added") == []
          and sch.get("foreign_keys_removed") == []
          and got["totals"] == {
              "added": 1, "deleted": 2, "changed": 5,
              "unchanged": 1493, "rows_old": 1500,
              "rows_new": 1499, "orphans_old": 0,
              "orphans_new": 5, "skipped_tables": 0,
              "skipped_items": 0},
          f"v10 1500 tables/2000 FKs: rc={p.returncode} "
          f"{p.stderr.strip()} totals="
          f"{got.get('totals')}")
    print("ok v10 scale: 1500 tables + 2000 FKs report, "
          "3 renamed, added/deleted/changed 1/2/5, "
          "orphans 0->5")

    # README/help cap wording matches the semantics above
    with open(os.path.join(HERE, "README.md")) as f:
        readme = f.read()
    check("8192 tables" in readme
          and "4096 single-column FKs per snapshot" in readme
          and "4096 composite FKs per snapshot" in readme
          and "8192" in readme
          and "before rename pairing" in readme
          and "4096 config FKs" in readme
          and "12288" in readme
          and "128 single-column" not in readme
          and "1024 tables" not in readme,
          "v10 README cap wording")
    p = run_delta(["--help"], tmp)
    check(p.returncode == 0
          and "8192 tables" in p.stdout
          and "4096 single-column" in p.stdout
          and "4096 composite" in p.stdout
          and "12288" in p.stdout,
          "v10 help cap wording")
    print("ok v10 README/help: caps stated per snapshot, "
          "8192 tables, 8192 pre-pair union bound")



def v9_cases(tmp):
    # rows_identical was true
    # when a populated column was dropped, a DEFAULT
    # column added, a column renamed, or an empty table
    # added/dropped, because row matching compares only
    # common columns and added/deleted/changed stayed 0.
    # Rule (v9): false as soon as any table or column is
    # added or removed (renamed column/table =
    # removed+added, no rename pairing for columns or
    # tables); false outranks the skipped-equal-counts
    # null. Kept true: renamed key/index/FK, type/default
    # change with equal values, CHECK presence, skipped
    # view/trigger. Exit codes unchanged. Not-blocking
    # takes: (a) an FK renamed plus rule-changed (ON
    # DELETE cascade) still marks its backing index
    # rename follows_foreign_key; (b) README documents
    # the --skip-triggers/--ignore-table dump workaround
    # for refused trigger/view shapes. Every case below
    # is checked JSON + CSV + independent oracle.
    def csv_rows(text):
        return list(csv.DictReader(io.StringIO(text)))

    def csv_count(rows, section, metric=None, value=None):
        return sum(1 for r in rows
                   if r["section"] == section
                   and (metric is None
                        or r["metric"] == metric)
                   and (value is None
                        or r["value"] == str(value)))

    def pair(old, new, label):
        p, oldp, newp = run_pair(tmp, old, new)
        got = json.loads(p.stdout) if p.stdout else {}
        check(got == oracle("", oldp, newp),
              f"v9 {label} oracle: {got}")
        pc, _o, _n = run_pair(tmp, old, new, args=["--csv"])
        rows = csv_rows(pc.stdout)
        want = 1 if got.get("rows_identical") is True else 0
        unknown = 1 if got.get("rows_identical") is None \
            else 0
        check(pc.returncode == p.returncode
              and csv_count(rows, "total", "rows_identical",
                            want) == 1
              and csv_count(rows, "total",
                            "rows_identical_unknown",
                            unknown) == 1,
              f"v9 {label} csv parity: rc={pc.returncode} "
              f"rows_identical={got.get('rows_identical')}")
        return p, got, rows

    def meta(name, rule="no_action"):
        return f"{name.encode().hex()}|{rule}|no_action|simple"

    base_cols = [(b"id", "int notnull"),
                 (b"v", "varchar(20)")]
    base_spec = (base_cols, [b"id"], [])
    note_spec = (base_cols + [(b"note", "varchar(20)")],
                 [b"id"], [])
    memo_spec = (base_cols + [(b"memo", "varchar(20)")],
                 [b"id"], [])
    sha_x = hashlib.sha256(b"x").hexdigest()
    sha_y = hashlib.sha256(b"y").hexdigest()
    def_spec = (base_cols + [(
        b"note",
        f"varchar(20) default=string:sha256:{sha_x}")],
        [b"id"], [])
    empty_spec = ([(b"id", "int notnull")], [b"id"], [])
    rows_base = {b"g": [{b"id": N("1"), b"v": S("x")}]}
    rows_note = {b"g": [{b"id": N("1"), b"v": S("x"),
                          b"note": S("hello")}]}
    rows_memo = {b"g": [{b"id": N("1"), b"v": S("x"),
                          b"memo": S("hello")}]}
    rows_def = {b"g": [{b"id": N("1"), b"v": S("x"),
                         b"note": DEFAULT}]}
    base = emit(rows_base, {b"g": base_spec})

    # ---- false: table/column added or removed ----
    # Each leaves added/deleted/changed at 0 (common
    # columns match), so the shape change alone flips
    # rows_identical to false; exit stays 1.
    false_cases = [
        ("drop populated note",
         emit(rows_note, {b"g": note_spec}), base,
         {"columns_removed": [{"db": "synthetic",
                               "table": "g",
                               "column": "note"}],
          "columns_added": []}),
        ("add DEFAULT column", base,
         emit(rows_def, {b"g": def_spec}),
         {"columns_added": [{"db": "synthetic",
                             "table": "g",
                             "column": "note"}],
          "columns_removed": []}),
        ("rename column note->memo",
         emit(rows_note, {b"g": note_spec}),
         emit(rows_memo, {b"g": memo_spec}),
         {"columns_added": [{"db": "synthetic",
                             "table": "g",
                             "column": "memo"}],
          "columns_removed": [{"db": "synthetic",
                               "table": "g",
                               "column": "note"}]}),
        ("empty table added", base,
         emit(rows_base, {b"g": base_spec,
                          b"e": empty_spec}),
         {"tables_added": [{"db": "synthetic",
                            "table": "e"}],
          "tables_removed": []}),
        ("empty table dropped",
         emit(rows_base, {b"g": base_spec,
                          b"e": empty_spec}), base,
         {"tables_removed": [{"db": "synthetic",
                              "table": "e"}],
          "tables_added": []}),
        ("empty table renamed e->f",
         emit(rows_base, {b"g": base_spec,
                          b"e": empty_spec}),
         emit(rows_base, {b"g": base_spec,
                          b"f": empty_spec}),
         {"tables_added": [{"db": "synthetic",
                            "table": "f"}],
          "tables_removed": [{"db": "synthetic",
                              "table": "e"}]}),
        ("column added to empty table",
         emit({b"g": []}, {b"g": base_spec}),
         emit({b"g": []}, {b"g": note_spec}),
         {"columns_added": [{"db": "synthetic",
                             "table": "g",
                             "column": "note"}]}),
    ]
    for label, old, new, expect in false_cases:
        p, got, _rows = pair(old, new, label)
        tot = got["totals"]
        check(p.returncode == 1
              and got["rows_identical"] is False
              and got["identical"] is False
              and tot["added"] + tot["deleted"]
              + tot["changed"] == 0
              and all(got["schema"][k] == v
                      for k, v in expect.items()),
              f"v9 false {label}: rows_identical="
              f"{got.get('rows_identical')} tot={tot} "
              f"schema={got.get('schema')}")
    print("ok v9 rows_identical=false on table/column "
          "add/remove (drop populated note, add DEFAULT "
          "column, rename column, empty table "
          "added/dropped/renamed, column on empty table; "
          "0 row diffs, exit 1, JSON+CSV+oracle)")

    # skipped table with equal receipt counts would be
    # null alone; a dropped column (or added empty
    # table) beside it is false, not null
    log_spec = ([(b"m", "varchar(20)")], [], [])
    log_rows = [{b"m": S("a")}, {b"m": S("b")}]
    log_rows2 = [{b"m": S("a")}, {b"m": S("c")}]
    p, got, _rows = pair(
        emit({b"g": rows_note[b"g"], b"log": log_rows},
             {b"g": note_spec, b"log": log_spec}),
        emit({b"g": rows_base[b"g"], b"log": log_rows2},
             {b"g": base_spec, b"log": log_spec}),
        "skipped equal + drop note")
    check(p.returncode == 1
          and got["rows_identical"] is False
          and got["skipped_tables"][0]["row_counts_differ"]
              is False,
          f"v9 skipped equal + drop note: {got}")
    p, got, _rows = pair(
        emit({b"g": rows_base[b"g"], b"log": log_rows},
             {b"g": base_spec, b"log": log_spec}),
        emit({b"g": rows_base[b"g"], b"log": log_rows2},
             {b"g": base_spec, b"log": log_spec,
              b"e": empty_spec}),
        "skipped equal + empty table added")
    check(p.returncode == 1
          and got["rows_identical"] is False
          and got["skipped_tables"][0]["row_counts_differ"]
              is False,
          f"v9 skipped equal + empty table: {got}")
    print("ok v9 skipped equal counts + dropped column "
          "or added empty table = false, not null "
          "(JSON+CSV unknown=0)")

    # ---- kept true: schema-only changes, equal rows ----
    parent = ([(b"id", "int notnull")], [b"id"], [])
    child_cols = [(b"id", "int notnull"), (b"pid", "int"),
                  (b"v", "int")]
    fk_snap = {b"p": [{b"id": N("1")}],
               b"c2": [{b"id": N("1"), b"pid": N("9"),
                        b"v": N("5")}]}

    def fk_child(name, rule="no_action", idx_col=None):
        groups = [{"meta": meta(name, rule),
                   "pairs": [(b"pid", b"p", b"id")]}]
        idx = [f"index:{name.encode().hex()}:"
               f"{idx_col.hex()}"] if idx_col else []
        return (child_cols, [b"id"], groups, idx)

    def uq_spec(name):
        return (base_cols, [b"id"], [],
                [f"unique:{name.encode().hex()}:"
                 f"{b'v'.hex()}"])

    def_note_x = (base_cols + [(
        b"note",
        f"varchar(20) default=string:sha256:{sha_x}")],
        [b"id"], [])
    def_note_y = (base_cols + [(
        b"note",
        f"varchar(20) default=string:sha256:{sha_y}")],
        [b"id"], [])
    check_spec = (base_cols, [b"id"], [], [],
                  "engine=innodb,check_constraints")
    skip_lines = [
        f"!skip\t{DB.hex()}\t{b'v1'.hex()}\tview",
        f"!skip\t{DB.hex()}\t{b'tr1'.hex()}\ttrigger"]
    true_cases = [
        ("renamed unique key/index",
         emit(rows_base, {b"g": uq_spec("uq_old")}),
         emit(rows_base, {b"g": uq_spec("uq_new")})),
        ("renamed FK",
         emit(fk_snap, {b"p": parent,
                        b"c2": fk_child("fk_old")}),
         emit(fk_snap, {b"p": parent,
                        b"c2": fk_child("fk_new")})),
        ("primary key changed",
         emit({b"g": [{b"id": N("1"), b"v": N("2")}]},
              {b"g": ([(b"id", "int notnull"),
                       (b"v", "int notnull")],
                      [b"id"], [])}),
         emit({b"g": [{b"id": N("1"), b"v": N("2")}]},
              {b"g": ([(b"id", "int notnull"),
                       (b"v", "int notnull")],
                      [b"v"], [])})),
        ("type change, equal values", base,
         emit(rows_base,
              {b"g": ([(b"id", "int notnull"),
                       (b"v", "varchar(30)")],
                      [b"id"], [])})),
        ("default change, equal values",
         emit(rows_note, {b"g": def_note_x}),
         emit(rows_note, {b"g": def_note_y})),
        ("CHECK presence added", base,
         emit(rows_base, {b"g": check_spec})),
        ("view+trigger skipped items added", base,
         emit(rows_base, {b"g": base_spec},
              extra_lines=skip_lines)),
    ]
    for label, old, new in true_cases:
        p, got, _rows = pair(old, new, label)
        tot = got["totals"]
        check(p.returncode == 1
              and got["rows_identical"] is True
              and got["identical"] is False
              and tot["added"] + tot["deleted"]
              + tot["changed"] == 0
              and got["schema"]["tables_added"] == []
              and got["schema"]["tables_removed"] == []
              and got["schema"]["columns_added"] == []
              and got["schema"]["columns_removed"] == [],
              f"v9 true {label}: rows_identical="
              f"{got.get('rows_identical')} tot={tot} "
              f"schema={got.get('schema')}")
    print("ok v9 rows_identical=true kept (renamed "
          "key/index/FK, PK changed, type/default change "
          "equal values, CHECK added, view+trigger "
          "skipped; exit 1, JSON+CSV+oracle)")

    # ---- (a) FK rename + rule: index still follows ----
    p, got, rows = pair(
        emit(fk_snap, {b"p": parent, b"c2": fk_child(
            "c2_ibfk_1", idx_col=b"pid")}),
        emit(fk_snap, {b"p": parent, b"c2": fk_child(
            "c2_ibfk_3", rule="cascade", idx_col=b"pid")}),
        "fk rename+cascade follows")
    sch = got["schema"]
    check(p.returncode == 1
          and got["rows_identical"] is True
          and sch["foreign_keys_renamed"] == []
          and [(e["constraint_old"], e["constraint_new"])
               for e in sch["foreign_key_meta_changed"]]
              == [("c2_ibfk_1", "c2_ibfk_3")]
          and len(sch["indexes_renamed"]) == 1
          and sch["indexes_renamed"][0]
              ["follows_foreign_key"] == "c2_ibfk_3"
          and csv_count(rows, "schema_fk_meta_changed",
                        "c2_ibfk_1->c2_ibfk_3", 1) == 1
          and csv_count(rows, "schema_fk_renamed") == 0
          and csv_count(
              rows,
              "schema_index_renamed_follows_foreign_key",
              "c2_ibfk_3", 1) == 1,
          f"v9 fk rename+cascade follows: {sch}")
    # composite FK rename + rule follows the same way
    comp_parent = ([(b"a", "int notnull"),
                    (b"b", "int notnull")], [b"a", b"b"], [])
    comp_cols = [(b"id", "int notnull"), (b"x", "int"),
                 (b"y", "int")]
    comp_snap = {b"p": [{b"a": N("1"), b"b": N("2")}],
                 b"c2": [{b"id": N("1"), b"x": N("1"),
                          b"y": N("2")}]}

    def comp_child(name, rule="no_action"):
        groups = [{"meta": meta(name, rule),
                   "pairs": [(b"x", b"p", b"a"),
                             (b"y", b"p", b"b")]}]
        idx = [f"index:{name.encode().hex()}:"
               f"{b'x'.hex()},{b'y'.hex()}"]
        return (comp_cols, [b"id"], groups, idx)

    p, got, rows = pair(
        emit(comp_snap, {b"p": comp_parent,
                         b"c2": comp_child("fk_old")}),
        emit(comp_snap, {b"p": comp_parent,
                         b"c2": comp_child(
                             "fk_new", rule="cascade")}),
        "composite fk rename+cascade follows")
    sch = got["schema"]
    check(p.returncode == 1
          and got["rows_identical"] is True
          and sch["composite_foreign_keys_renamed"] == []
          and [(e["constraint_old"], e["constraint_new"])
               for e in
               sch["composite_foreign_key_meta_changed"]]
              == [("fk_old", "fk_new")]
          and len(sch["indexes_renamed"]) == 1
          and sch["indexes_renamed"][0]
              ["follows_foreign_key"] == "fk_new"
          and csv_count(
              rows, "schema_composite_fk_meta_changed",
              "fk_old->fk_new", 1) == 1
          and csv_count(
              rows,
              "schema_index_renamed_follows_foreign_key",
              "fk_new", 1) == 1,
          f"v9 composite rename+cascade follows: {sch}")
    print("ok v9 FK rename+ON DELETE CASCADE: backing "
          "index follows_foreign_key set (single + "
          "composite, meta-changed naming both, "
          "rows_identical=true, JSON+CSV+oracle)")
    # negative: rename+rule but index columns differ
    p, got, rows = pair(
        emit(fk_snap, {b"p": parent, b"c2": fk_child(
            "c2_ibfk_1", idx_col=b"v")}),
        emit(fk_snap, {b"p": parent, b"c2": fk_child(
            "c2_ibfk_3", rule="cascade", idx_col=b"v")}),
        "fk rename+cascade follows negative")
    sch = got["schema"]
    check(len(sch["foreign_key_meta_changed"]) == 1
          and len(sch["indexes_renamed"]) == 1
          and sch["indexes_renamed"][0]
              ["follows_foreign_key"] is None
          and csv_count(
              rows,
              "schema_index_renamed_follows_foreign_key")
              == 0,
          f"v9 follows negative columns: {sch}")
    print("ok v9 follows negative (rename+rule, index "
          "columns differ -> follows_foreign_key=null)")

    # ---- (b) README/help wording ----
    with open(os.path.join(HERE, "README.md")) as f:
        readme = " ".join(
            f.read().replace("**", "").split())
    check("false as soon as any table or column is "
          "added or removed" in readme
          and "renamed column" in readme
          and "removed+added" in readme
          and "columns common to both" in readme
          and "--skip-triggers" in readme
          and "--ignore-table" in readme
          and "name plus a rule" in readme,
          "v9 README rows_identical/workaround wording")
    p = run_delta(["--help"], tmp)
    check(p.returncode == 0
          and "false as soon as any table or column is "
          "added or removed" in p.stdout
          and "name plus rule" in p.stdout
          and "columns common to both schemas"
              in p.stdout,
          "v9 help wording")
    print("ok v9 README/help: one-sentence "
          "rows_identical rule, common-column scope, "
          "--skip-triggers/--ignore-table workaround")


def mask_integration(tmp):
    mask = os.path.join(HERE, "..", "blood-mask", "mask")
    if not os.path.exists(mask):
        print("skip mask integration (../blood-mask/mask missing)")
        return
    def dump(rows_sql, extra=""):
        sql = ("USE `synthetic`;\n"
               "CREATE TABLE `users` (`id` int PRIMARY KEY, "
               "`name` varchar(50), `note` varchar(50), "
               "`data` blob);\n"
               "CREATE TABLE `orders` (`id` int PRIMARY KEY, "
               "`user_id` int, FOREIGN KEY (`user_id`) "
               "REFERENCES `users` (`id`));\n"
               "CREATE TABLE `empty_t` (`id` int PRIMARY KEY);\n"
               + rows_sql + extra)
        sqlp = os.path.join(tmp, "in.sql")
        with open(sqlp, "w") as f:
            f.write(sql)
        p = subprocess.run([mask, "--snapshot", sqlp],
                           capture_output=True, text=True, cwd=tmp)
        check(p.returncode == 0, f"mask --snapshot: {p.stderr}")
        return p.stdout
    old_snap = dump(
        "INSERT INTO `users` VALUES (1,'Alice',NULL,0x64),"
        "(2,'Bob','',X'64');\n"
        "INSERT INTO `orders` VALUES (10,1),(11,999);\n")
    new_snap = dump(
        "INSERT INTO `users` VALUES (2,'Bob','NULL',0x0064),"
        "(1,'Alice','',0x0064),(3,'Carol','hi',NULL);\n"
        "INSERT INTO `orders` VALUES (10,1),(11,2);\n")
    oldp = os.path.join(tmp, "m-old.snap")
    newp = os.path.join(tmp, "m-new.snap")
    with open(oldp, "w") as f:
        f.write(old_snap)
    with open(newp, "w") as f:
        f.write(new_snap)
    p = run_delta([oldp, newp], tmp)
    got = json.loads(p.stdout)
    # users: 1 changed (note+data), 2 changed (note+data),
    # 3 added; orders 10 unchanged, 11 changed; orphans 1->0;
    # empty_t present both, no rows
    check(p.returncode == 1 and got["totals"] == {
        "added": 1, "deleted": 0, "changed": 3, "unchanged": 1,
        "rows_old": 4, "rows_new": 5, "orphans_old": 1,
        "orphans_new": 0, "skipped_tables": 0,
        "skipped_items": 0},
        f"mask integration: {got['totals']}")
    empty_t = [x for x in got["tables"]
               if x["table"] == "empty_t"][0]
    check(empty_t["present_old"] and empty_t["present_new"]
          and empty_t["rows_old"] == 0, "mask empty table")
    check(got == oracle("", oldp, newp), "mask integration oracle")
    # truncated mask stream refuses, no report
    with open(oldp, "w") as f:
        f.write(old_snap[:len(old_snap) // 2])
    p = run_delta([oldp, newp], tmp)
    check(p.returncode == 2 and p.stdout == "",
          "truncated mask stream must refuse")
    # v3: equal rows, one constraint change at a time, via
    # real Mask --snapshot production. Secret-bearing schema
    # literals (DEFAULT/enum/set) are fingerprinted, never
    # printed (run_delta asserts the markers are absent).
    def snap_of(create_sql, insert_sql):
        sqlp = os.path.join(tmp, "c.sql")
        with open(sqlp, "w") as f:
            f.write("USE `synthetic`;\n" + create_sql
                    + insert_sql)
        p = subprocess.run([mask, "--snapshot", sqlp],
                           capture_output=True, text=True,
                           cwd=tmp)
        check(p.returncode == 0,
              f"mask --snapshot constraint: {p.stderr}")
        return p.stdout

    def compare_sql(old_create, new_create, insert, label,
                    want_exit=1):
        op = os.path.join(tmp, "c-old.snap")
        np_ = os.path.join(tmp, "c-new.snap")
        with open(op, "w") as f:
            f.write(snap_of(old_create, insert))
        with open(np_, "w") as f:
            f.write(snap_of(new_create, insert))
        p = run_delta([op, np_], tmp)
        got = json.loads(p.stdout) if p.stdout else {}
        check(p.returncode == want_exit,
              f"{label}: exit {p.returncode} {p.stderr} {got}")
        if want_exit == 1:
            check(got["identical"] is False
                  and got["totals"]["changed"] == 0
                  and got["totals"]["added"] == 0
                  and got["totals"]["deleted"] == 0,
                  f"{label}: rows equal, schema must diff {got}")
        else:
            check(got["identical"] is True,
                  f"{label}: must be identical {got}")
        check(got == oracle("", op, np_), f"{label} oracle")
        return got

    ins = ("INSERT INTO `t` VALUES "
           "(1,'a@x','new','a',7),(2,'b@x','new','a',8);\n")
    base_create = (
        "CREATE TABLE `t` (`id` bigint NOT NULL "
        "AUTO_INCREMENT, `email` varchar(255) "
        "DEFAULT 'secret-default-a', `status` "
        "enum('new','secret-enum-a') NOT NULL DEFAULT 'new', "
        "`flags` set('a','secret-set-a') DEFAULT 'a', "
        "`n` int DEFAULT 7, PRIMARY KEY (`id`), "
        "UNIQUE KEY `uq_email` (`email`), "
        "KEY `idx_status` (`status`));\n")
    compare_sql(base_create, base_create, ins,
                "mask identical constraints", want_exit=0)
    compare_sql(base_create,
                base_create.replace("secret-default-a",
                                    "secret-default-b"),
                ins, "mask DEFAULT change")
    compare_sql(base_create,
                base_create.replace("secret-enum-a",
                                    "secret-enum-b"),
                ins, "mask enum members change")
    compare_sql(base_create,
                base_create.replace("secret-set-a",
                                    "secret-set-b"),
                ins, "mask set members change")
    compare_sql(base_create,
                base_create.replace(" AUTO_INCREMENT", ""),
                ins, "mask auto_increment removed")
    compare_sql(base_create,
                base_create.replace(
                    "UNIQUE KEY `uq_email` (`email`), ", ""),
                ins, "mask UNIQUE removed")
    compare_sql(base_create,
                base_create.replace("KEY `idx_status` (`status`)",
                                    "KEY `idx_status` "
                                    "(`status`,`n`)"),
                ins, "mask index columns change")
    compare_sql(base_create,
                base_create.replace("`n` int DEFAULT 7",
                                    "`n` int DEFAULT 8"),
                ins, "mask numeric DEFAULT change")
    # canonical spellings that must NOT diff: numeric default
    # 7 == 7.0 == +07e0; inline UNIQUE == table UNIQUE
    # (unnamed); serial == explicit equivalent
    compare_sql(base_create,
                base_create.replace("`n` int DEFAULT 7",
                                    "`n` int DEFAULT +07.0e0"),
                ins, "mask numeric DEFAULT spelling",
                want_exit=0)
    inline_uq = (
        "CREATE TABLE `t` (`id` int PRIMARY KEY, "
        "`email` varchar(255) UNIQUE);\n")
    table_uq = (
        "CREATE TABLE `t` (`id` int PRIMARY KEY, "
        "`email` varchar(255), UNIQUE KEY (`email`));\n")
    compare_sql(inline_uq, table_uq,
                "INSERT INTO `t` VALUES (1,'a@x');\n",
                "mask inline vs table UNIQUE", want_exit=0)
    serial_sql = ("CREATE TABLE `t` (`id` serial PRIMARY KEY, "
                  "`v` int);\n")
    explicit_sql = (
        "CREATE TABLE `t` (`id` bigint unsigned NOT NULL "
        "AUTO_INCREMENT, `v` int, PRIMARY KEY (`id`), "
        "UNIQUE KEY (`id`));\n")
    compare_sql(serial_sql, explicit_sql,
                "INSERT INTO `t` VALUES (1,7);\n",
                "mask serial canonical", want_exit=0)
    # DEFAULT NULL vs no DEFAULT differs
    compare_sql(
        "CREATE TABLE `t` (`id` int PRIMARY KEY, `v` int);\n",
        "CREATE TABLE `t` (`id` int PRIMARY KEY, "
        "`v` int DEFAULT NULL);\n",
        "INSERT INTO `t` VALUES (1,NULL);\n",
        "mask DEFAULT NULL vs absent")
    # functional index expression, index options and
    # expression defaults are fingerprinted descriptors
    fx = ("CREATE TABLE `t` (`id` int PRIMARY KEY, "
          "`email` varchar(50), `u` varchar(40) "
          "DEFAULT (uuid()), KEY `fx` ((lower(`email`))), "
          "KEY `ix` (`email`) USING BTREE COMMENT 'hi');\n")
    fx_ins = "INSERT INTO `t` VALUES (1,'A@x','x');\n"
    compare_sql(fx, fx.replace("lower(`email`)",
                               "upper(`email`)"),
                fx_ins, "mask functional index change")
    compare_sql(fx, fx.replace("COMMENT 'hi'",
                               "COMMENT 'bye'"),
                fx_ins, "mask index options change")
    compare_sql(fx, fx.replace("(uuid())",
                               "(concat('a','b'))"),
                fx_ins, "mask expression DEFAULT change")
    print("ok mask constraint descriptors "
          "(default/enum/set/auto_increment/unique/index)")
    print("ok blood-mask --snapshot integration + truncation")


def mask_v4_cases(tmp):
    mask = os.path.join(HERE, "..", "blood-mask", "mask")
    if not os.path.exists(mask):
        print("skip mask v4 cases (../blood-mask/mask missing)")
        return

    def run_mask(args, sql, label):
        sqlp = os.path.join(tmp, "mv4.sql")
        with open(sqlp, "w") as f:
            f.write(sql)
        p = subprocess.run([mask] + args + [sqlp],
                           capture_output=True, text=True,
                           cwd=tmp)
        for secret in SECRETS:
            assert secret not in p.stdout, \
                f"{label}: value leaked to mask stdout"
            assert secret not in p.stderr, \
                f"{label}: value leaked to mask stderr"
        return p

    def snap(sql, label="snap", args=("--snapshot",)):
        p = run_mask(list(args), sql, label)
        check(p.returncode == 0,
              f"{label}: mask exit {p.returncode}: {p.stderr}")
        check(p.stdout.startswith(
            "!blood-delta-stream\t4\tblood-mask\t9\n"),
            f"{label}: not a v4 stream")
        return p.stdout

    def compare(old_sql, new_sql, label, want_exit=1,
                delta_args=()):
        op = os.path.join(tmp, "mv4-old.snap")
        np_ = os.path.join(tmp, "mv4-new.snap")
        with open(op, "w") as f:
            f.write(snap(old_sql, label + " old"))
        with open(np_, "w") as f:
            f.write(snap(new_sql, label + " new"))
        p = run_delta(list(delta_args) + [op, np_], tmp)
        got = json.loads(p.stdout) if p.stdout else {}
        check(p.returncode == want_exit,
              f"{label}: exit {p.returncode} {p.stderr} {got}")
        if want_exit == 0:
            check(got["identical"] is True
                  and got["complete"] is True,
                  f"{label}: must be identical+complete {got}")
        if got:
            check(got == oracle("", op, np_,
                                strict="--strict"
                                in delta_args),
                  f"{label} oracle")
        print(f"ok mask v4: {label}")
        return got

    def extras_of(stream):
        for ln in stream.splitlines():
            f = ln.split("\t")
            if f[0] == "!schema":
                return f[7]
        return ""

    base = ("USE `synthetic`;\n"
            "CREATE TABLE `t` (`id` int PRIMARY KEY, "
            "`v` int);\n"
            "INSERT INTO `t` VALUES (1,7),(2,8);\n")
    # CHECK-only change: presence both sides, contents
    # differ, rows equal -> modelled identical, incomplete
    chk = lambda expr: (
        "USE `synthetic`;\n"
        "CREATE TABLE `t` (`id` int PRIMARY KEY, `v` int, "
        f"CHECK (`v` > {expr}));\n"
        "INSERT INTO `t` VALUES (1,7),(2,8);\n")
    got = compare(chk(0), chk(100), "CHECK-only change")
    check(got["identical_modeled"] is True
          and got["complete"] is False
          and got["full_schema_unknown"] is True
          and got["identical"] is False, "CHECK-only verdict")
    op = os.path.join(tmp, "mv4-old.snap")
    np_ = os.path.join(tmp, "mv4-new.snap")
    with open(op, "w") as f:
        f.write(snap(chk(0)))
    with open(np_, "w") as f:
        f.write(snap(chk(100)))
    p = run_delta(["--strict", op, np_], tmp)
    check(p.returncode == 2 and p.stdout == ""
          and "check_constraints" in p.stderr,
          f"CHECK strict: {p.stderr}")
    compare(base, chk(0), "CHECK added")
    # other unmodeled presence via real SQL
    compare(base,
            base.replace("`v` int)",
                         "`v` int, `g` int GENERATED ALWAYS "
                         "AS (`v` + 1) STORED)")
                .replace("VALUES (1,7),(2,8)",
                         "VALUES (1,7,8),(2,8,9)"),
            "generated column added")
    check("generated_columns" in extras_of(snap(
        base.replace("`v` int)",
                     "`v` int, `g` int GENERATED ALWAYS "
                     "AS (`v` + 1) STORED)")
            .replace("VALUES (1,7),(2,8)",
                     "VALUES (1,7,8),(2,8,9)"))),
        "generated extras token")
    compare(base,
            base.replace("`v` int)",
                         "`v` int COMMENT 'secret-comment')"),
            "column comment added")
    compare(
        "USE `synthetic`;\nCREATE TABLE `t` (`id` int "
        "PRIMARY KEY, `ts` timestamp NULL DEFAULT "
        "CURRENT_TIMESTAMP);\n"
        "INSERT INTO `t` VALUES (1,'2026-01-01 00:00:00');\n",
        "USE `synthetic`;\nCREATE TABLE `t` (`id` int "
        "PRIMARY KEY, `ts` timestamp NULL DEFAULT "
        "CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP);\n"
        "INSERT INTO `t` VALUES (1,'2026-01-01 00:00:00');\n",
        "ON UPDATE added")
    compare(base, base.replace("`v` int);",
                               "`v` int) COMMENT='secret-comment';"),
            "table comment added")
    compare(base, base.replace("`v` int);",
                               "`v` int) ROW_FORMAT=DYNAMIC;"),
            "table options added")
    part = ("USE `synthetic`;\n"
            "CREATE TABLE `t` (`id` int PRIMARY KEY, "
            "`v` int) PARTITION BY HASH(`id`) PARTITIONS 4;\n"
            "INSERT INTO `t` VALUES (1,7),(2,8);\n")
    check("partitioning" in extras_of(snap(part)),
          "partitioning extras token")
    compare(base, part, "partitioning added")
    print("ok mask v4 unmodeled presence tokens")

    # false-schema spellings that must NOT diff
    def t_sql(cols, insert="(1,7)", tail=""):
        return ("USE `synthetic`;\n"
                f"CREATE TABLE `t` ({cols}){tail};\n"
                f"INSERT INTO `t` VALUES {insert};\n")
    compare(t_sql("`id` int PRIMARY KEY, `v` int",
                  tail=" COLLATE=utf8mb4_bin"),
            t_sql("`id` int PRIMARY KEY, `v` int",
                  tail=" COLLATE=utf8mb4_general_ci"),
            "table collation, int columns only", want_exit=0)
    compare(t_sql("`id` int PRIMARY KEY, `s` varchar(9) "
                  "DEFAULT '7'", "(1,'7')"),
            t_sql("`id` int PRIMARY KEY, `s` varchar(9) "
                  "DEFAULT 7", "(1,'7')"),
            "varchar DEFAULT '7' vs 7", want_exit=0)
    compare(t_sql("`id` int PRIMARY KEY, `v` int "
                  "DEFAULT '7'"),
            t_sql("`id` int PRIMARY KEY, `v` int DEFAULT 7"),
            "int DEFAULT '7' vs 7", want_exit=0)
    compare(t_sql("`id` int PRIMARY KEY, `s` varchar(9) "
                  "DEFAULT ('abc')", "(1,'abc')"),
            t_sql("`id` int PRIMARY KEY, `s` varchar(9) "
                  "DEFAULT 'abc'", "(1,'abc')"),
            "DEFAULT ('abc') vs 'abc'", want_exit=0)
    ts = lambda d: t_sql(
        "`id` int PRIMARY KEY, `ts` timestamp NULL "
        f"DEFAULT {d}", "(1,'2026-01-01 00:00:00')")
    for spelling in ("CURRENT_TIMESTAMP()",
                     "CURRENT_TIMESTAMP(0)", "now()",
                     "LOCALTIMESTAMP", "(CURRENT_TIMESTAMP)"):
        compare(ts("CURRENT_TIMESTAMP"), ts(spelling),
                f"CURRENT_TIMESTAMP vs {spelling}",
                want_exit=0)
    compare(ts("CURRENT_TIMESTAMP(3)"), ts("CURRENT_TIMESTAMP"),
            "CURRENT_TIMESTAMP(3) vs (0) diffs")
    compare(t_sql("`id` int PRIMARY KEY, `x` text "
                  "DEFAULT NULL", "(1,NULL)"),
            t_sql("`id` int PRIMARY KEY, `x` text", "(1,NULL)"),
            "text DEFAULT NULL vs absent", want_exit=0)
    compare(t_sql("`id` int PRIMARY KEY, `s` varchar(9) "
                  "DEFAULT NULL", "(1,NULL)"),
            t_sql("`id` int PRIMARY KEY, `s` varchar(9)",
                  "(1,NULL)"),
            "varchar DEFAULT NULL vs absent", want_exit=0)
    bit = lambda d, val: t_sql(
        f"`id` int PRIMARY KEY, `b` bit(8) DEFAULT {d}",
        f"(1,{val})")
    for spelling in ("X'05'", "0b101", "5"):
        compare(bit("b'101'", "b'101'"), bit(spelling, "5"),
                f"BIT default/value b'101' vs {spelling}",
                want_exit=0)
    compare(bit("b'101'", "b'101'"), bit("b'110'", "6"),
            "BIT value change diffs")
    compare(t_sql("`id` int PRIMARY KEY, `v` int"),
            t_sql("`id` int PRIMARY KEY, `v` int",
                  tail=" ENGINE=InnoDB"),
            "ENGINE absent vs InnoDB", want_exit=0)
    compare(t_sql("`id` int PRIMARY KEY, `v` int",
                  tail=" ENGINE=MyISAM"),
            t_sql("`id` int PRIMARY KEY, `v` int",
                  tail=" ENGINE=InnoDB"),
            "ENGINE change diffs")
    # column order via SQL
    compare(t_sql("`id` int PRIMARY KEY, `a` int, `b` int",
                  "(1,2,3)"),
            t_sql("`id` int PRIMARY KEY, `b` int, `a` int",
                  "(1,3,2)"),
            "column reorder diffs")
    print("ok mask v4 false-schema normalisation")

    # FK name/actions via SQL
    def fk_sql(constraint):
        return ("USE `synthetic`;\n"
                "CREATE TABLE `p` (`id` int PRIMARY KEY);\n"
                "CREATE TABLE `t` (`id` int PRIMARY KEY, "
                f"`pid` int, {constraint});\n"
                "INSERT INTO `p` VALUES (1);\n"
                "INSERT INTO `t` VALUES (1,1);\n")
    fk = "FOREIGN KEY (`pid`) REFERENCES `p` (`id`)"
    compare(fk_sql(fk), fk_sql(fk + " ON DELETE RESTRICT"),
            "FK absent action vs RESTRICT", want_exit=0)
    compare(fk_sql(fk), fk_sql(fk + " ON DELETE NO ACTION"),
            "FK absent action vs NO ACTION", want_exit=0)
    compare(fk_sql(fk), fk_sql(fk + " ON DELETE CASCADE"),
            "FK ON DELETE CASCADE diffs")
    compare(fk_sql("CONSTRAINT `fk_a` " + fk),
            fk_sql("CONSTRAINT `fk_b` " + fk),
            "FK constraint name diffs")
    print("ok mask v4 FK meta")

    # UNIQUE NOT NULL fallback via SQL; nullable skips
    got = compare(
        t_sql("`id` int NOT NULL, `v` int, "
              "UNIQUE KEY `uq` (`id`)"),
        t_sql("`id` int NOT NULL, `v` int, "
              "UNIQUE KEY `uq` (`id`)"),
        "unique-not-null table identical", want_exit=0)
    check(got["tables"][0]["key_source"] == "unique_not_null",
          "mask unique fallback source")
    got = compare(
        t_sql("`id` int, `v` int, UNIQUE KEY `uq` (`id`)"),
        t_sql("`id` int, `v` int, UNIQUE KEY `uq` (`id`)"),
        "nullable unique table skipped")
    check(got["skipped_tables"][0]["reason"] == "no_key",
          "nullable unique skip reason")
    print("ok mask v4 unique fallback / skip")

    # --db NAME (dump without USE) + --db-map renaming
    no_use = ("CREATE TABLE `t` (`id` int PRIMARY KEY, "
              "`v` int);\nINSERT INTO `t` VALUES (1,7);\n")
    stream_db = snap(no_use, "--db snapshot",
                     args=("--db", "synthetic", "--snapshot"))
    stream_use = snap(base.replace("(1,7),(2,8)", "(1,7)"),
                      "USE snapshot")
    check(stream_db.splitlines()[1]
          == stream_use.splitlines()[1],
          "--db schema line matches USE schema line")
    old_dump = base.replace("`synthetic`", "`old`")
    renamed = snap(old_dump, "--db-map snapshot",
                   args=("--db-map", "old=synthetic",
                         "--snapshot"))
    op = os.path.join(tmp, "mv4-old.snap")
    np_ = os.path.join(tmp, "mv4-new.snap")
    with open(op, "w") as f:
        f.write(renamed)
    with open(np_, "w") as f:
        f.write(snap(base))
    p = run_delta([op, np_], tmp)
    check(p.returncode == 0
          and json.loads(p.stdout)["identical"] is True,
          f"mask --db-map stream compares identical: "
          f"{p.stderr}")
    p = run_mask(["--db-map", "old=new", "--copy",
                  os.path.join(tmp, "out.sql")], base,
                 "db-map copy")
    check(p.returncode == 2 and "--db-map" in p.stderr,
          f"--db-map with --copy must refuse: {p.stderr}")
    # --values renaming too
    p = run_mask(["--db-map", "synthetic=renamed", "--values"],
                 base, "db-map values")
    check(p.returncode == 0
          and p.stdout.split("\t")[0] == b"renamed".hex(),
          f"--values db-map: {p.stdout[:80]} {p.stderr}")
    print("ok mask --db / --db-map")

    # snapshot disk: short rows in long-named tables pass
    # by default (no default budget); explicit cap enforced
    n = 200000
    long_db = "synthetic_long_database_name_for_disk"
    long_tbl = "synthetic_long_table_name_for_disk"
    long_col = "synthetic_long_column_name"
    sql = (f"USE `{long_db}`;\n"
           f"CREATE TABLE `{long_tbl}` "
           f"(`{long_col}` int PRIMARY KEY);\n"
           f"INSERT INTO `{long_tbl}` VALUES "
           + ",".join(f"({i})" for i in range(n)) + ";\n")
    p = run_mask(["--snapshot"], sql, "short-row snapshot")
    check(p.returncode == 0,
          f"short-row snapshot must pass by default: "
          f"{p.stderr}")
    check("budget=0" in p.stderr,
          f"snapshot no default budget: {p.stderr}")
    peak = int(p.stderr.split("peak_observed=")[1].split()[0])
    estimate = int(p.stderr.split("estimate=")[1].split()[0])
    check(0 < peak < estimate,
          f"short-row peak {peak} vs estimate {estimate}")
    p = run_mask(["--disk-budget", "1024", "--snapshot"], sql,
                 "short-row tiny budget")
    check(p.returncode == 2 and p.stdout == "",
          "explicit tiny snapshot budget refuses, no stdout")
    p = run_mask(["--disk-budget", str(peak + 1048576),
                  "--snapshot"], sql, "short-row capped")
    check(p.returncode == 0,
          f"explicit budget above peak (below estimate) "
          f"passes: {p.stderr}")
    print(f"ok mask snapshot disk: short rows pass, "
          f"peak={peak} estimate={estimate}")


def mask_v5_cases(tmp):
    # Snapshot skip
    # for view/trigger/utf8mb3/latin1_general_ci/partitions
    # (good table
    # counted, exit 1, item named), ignored counter/
    # collation, duplicate named FK DDL, composite FK CSV.
    mask = os.path.join(HERE, "..", "blood-mask", "mask")
    if not os.path.exists(mask):
        print("skip mask v5 cases (../blood-mask/mask missing)")
        return

    def snap(sql, label):
        sqlp = os.path.join(tmp, "mv5.sql")
        mode = "wb" if isinstance(sql, bytes) else "w"
        with open(sqlp, mode) as f:
            f.write(sql)
        p = subprocess.run([mask, "--snapshot", sqlp],
                           capture_output=True, cwd=tmp)
        out = p.stdout.decode(errors="replace")
        err = p.stderr.decode(errors="replace")
        for secret in SECRETS:
            assert secret not in out, f"{label}: leak stdout"
            assert secret not in err, f"{label}: leak stderr"
        check(p.returncode == 0,
              f"{label}: mask exit {p.returncode}: {err}")
        return out

    def compare(old_sql, new_sql, label, want_exit=1,
                delta_args=()):
        op = os.path.join(tmp, "mv5-old.snap")
        np_ = os.path.join(tmp, "mv5-new.snap")
        with open(op, "w") as f:
            f.write(snap(old_sql, label + " old"))
        with open(np_, "w") as f:
            f.write(snap(new_sql, label + " new"))
        p = run_delta(list(delta_args) + [op, np_], tmp)
        got = json.loads(p.stdout) \
            if p.stdout and "--csv" not in delta_args else {}
        check(p.returncode == want_exit,
              f"{label}: exit {p.returncode} {p.stderr} {got}")
        if got:
            check(got == oracle("", op, np_),
                  f"{label} oracle")
        print(f"ok mask v5: {label}")
        return got, p

    good = ("USE `shop`;\n"
            "CREATE TABLE `g` (`id` int PRIMARY KEY, "
            "`m` varchar(20));\n"
            "INSERT INTO `g` VALUES (1,'a'),(2,'b');\n")
    odd = [
        ("view plain",
         "CREATE VIEW `v` AS SELECT `id` FROM `g`;\n",
         ("item", "v", "view")),
        ("view mysqldump cond",
         "/*!50001 CREATE ALGORITHM=UNDEFINED */\n"
         "/*!50013 DEFINER=`root`@`localhost` "
         "SQL SECURITY DEFINER */\n"
         "/*!50001 VIEW `v` AS select `g`.`id` AS `id` "
         "from `g` */;\n",
         ("item", "v", "view")),
        ("trigger plain",
         "CREATE TRIGGER `trg` AFTER INSERT ON `g` "
         "FOR EACH ROW SET @x = NEW.id;\n",
         ("item", "trg", "trigger")),
        ("trigger delimiter+definer",
         "DROP TRIGGER IF EXISTS `trg`;\n"
         "DELIMITER ;;\n"
         "CREATE DEFINER=`root`@`localhost` TRIGGER `trg` "
         "AFTER INSERT ON `g` FOR EACH ROW BEGIN "
         "SET @x = NEW.id; SET @y = 1; END ;;\n"
         "DELIMITER ;\n",
         ("item", "trg", "trigger")),
        ("utf8mb3 table",
         "CREATE TABLE `t3` (`id` int PRIMARY KEY, "
         "`m` varchar(20)) DEFAULT CHARSET=utf8mb3;\n"
         "INSERT INTO `t3` VALUES (1,'x');\n",
         ("table", "t3", "unsupported_charset")),
        ("latin1_general_ci table",
         "CREATE TABLE `tl` (`id` int PRIMARY KEY, "
         "`m` varchar(20)) DEFAULT CHARSET=latin1 "
         "COLLATE=latin1_general_ci;\n"
         "INSERT INTO `tl` VALUES (1,'x');\n",
         ("table", "tl", "unsupported_charset")),
        ("latin1_general_ci column collation",
         "CREATE TABLE `tl` (`id` int PRIMARY KEY, "
         "`m` varchar(20) COLLATE latin1_general_ci);\n"
         "INSERT INTO `tl` VALUES (1,'x');\n",
         ("table", "tl", "unsupported_charset")),
        ("partition plain",
         "CREATE TABLE `tp` (`id` int PRIMARY KEY, "
         "`m` varchar(20)) PARTITION BY HASH(`id`) "
         "PARTITIONS 4;\n"
         "INSERT INTO `tp` VALUES (1,'x');\n",
         ("presence", "tp", "partitioning")),
        ("partition mysqldump cond",
         "CREATE TABLE `tp` (`id` int PRIMARY KEY, "
         "`d` date) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4\n"
         "/*!50100 PARTITION BY RANGE (YEAR(`d`))\n"
         "(PARTITION p0 VALUES LESS THAN (2020),\n"
         " PARTITION p1 VALUES LESS THAN MAXVALUE) */;\n"
         "INSERT INTO `tp` VALUES (1,'2021-01-01');\n",
         ("presence", "tp", "partitioning")),
    ]
    for label, extra, (kind, name, reason) in odd:
        got, _p = compare(good, good + extra, label)
        check(got["complete"] is False
              and got["identical"] is False
              and got["totals"]["unchanged"] == 2,
              f"{label}: good table counted, incomplete")
        if kind == "item":
            check(got["skipped_items"] == [{
                "db": "shop", "name": name, "reason": reason,
                "present_old": False, "present_new": True}],
                f"{label}: named skipped item")
        elif kind == "table":
            check(any(t["table"] == name
                      and t["reason"] == reason
                      for t in got["skipped_tables"]),
                  f"{label}: named skipped table")
        else:
            tbl = [t for t in got["tables"]
                   if t["table"] == name][0]
            check(reason in tbl["unmodeled_new"],
                  f"{label}: partitioning presence named")

    # latin1_swedish_ci is modelled: compared in full, an
    # accent-only change counts as changed, complete report
    swed = lambda rows: (good + "CREATE TABLE `tl` "
        "(`id` int PRIMARY KEY, `m` varchar(20)) "
        "DEFAULT CHARSET=latin1;\n"
        f"INSERT INTO `tl` VALUES {rows};\n")
    swed_old = swed("(1,'cafe'),(2,'b')")
    swed_new = swed("(1,'caf\u00e9'),(2,'b'),(3,'c')")
    got, _p = compare(swed_old, swed_new,
                      "latin1_swedish_ci compared")
    check(got["complete"] is True
          and got["totals"]["added"] == 1
          and got["totals"]["changed"] == 1
          and got["totals"]["unchanged"] == 3,
          "latin1_swedish_ci accent change counted, complete")
    got, _p = compare(swed_old, swed_old,
                      "latin1_swedish_ci identical", want_exit=0)
    check(got["complete"] is True
          and got["identical"] is True,
          "latin1_swedish_ci identical exit 0")

    # latin1 byte value in a skipped table: bytes recorded,
    # table skipped, no crash on non-UTF8 literal
    latin1_bytes = (good + "CREATE TABLE `tl` "
                    "(`id` int PRIMARY KEY, `m` varchar(20)) "
                    "DEFAULT CHARSET=latin1 "
                    "COLLATE=latin1_general_ci;\n"
                    "INSERT INTO `tl` VALUES (1,'caf\xe9');\n"
                    ).encode("latin-1")
    got, _p = compare(good, latin1_bytes, "latin1 byte value")
    check(any(t["table"] == "tl" for t in got["skipped_tables"])
          and got["totals"]["unchanged"] == 2,
          "latin1 byte value skipped+named")

    # mask/values modes still refuse view + latin1_general_ci
    for label, sql in (("view", good + odd[0][1]),
                       ("latin1", good + odd[5][1])):
        sqlp = os.path.join(tmp, "mv5.sql")
        with open(sqlp, "w") as f:
            f.write(sql)
        p = subprocess.run([mask, "--values", sqlp],
                           capture_output=True, text=True,
                           cwd=tmp)
        check(p.returncode == 2 and p.stdout == "",
              f"values mode still refuses {label}")
    print("ok mask v5: values mode still refuses "
          "view/latin1_general_ci")

    # AUTO_INCREMENT counter + table default collation on an
    # int-only table: identical, named ignored
    ai = lambda n, coll: (
        "USE `shop`;\n"
        "CREATE TABLE `t` (`id` int PRIMARY KEY "
        "AUTO_INCREMENT, `v` int) ENGINE=InnoDB "
        f"AUTO_INCREMENT={n} DEFAULT CHARSET=utf8mb4 "
        f"COLLATE={coll};\n"
        "INSERT INTO `t` VALUES (1,7);\n")
    got, _p = compare(ai(100, "utf8mb4_bin"),
                      ai(200, "utf8mb4_general_ci"),
                      "ignored counter/collation", want_exit=0)
    check(got["identical"] is True
          and got["schema_ignored"] == IGNORED,
          "ignored counter/collation named, identical")

    # duplicate named FK constraints, server-shaped DDL
    dup = lambda extra: (
        "USE `shop`;\n"
        "CREATE TABLE `p` (`id` int PRIMARY KEY);\n"
        "CREATE TABLE `t` (`id` int PRIMARY KEY, `pid` int,\n"
        "  CONSTRAINT `fk_a` FOREIGN KEY (`pid`) "
        "REFERENCES `p` (`id`)"
        + extra + ");\n"
        "INSERT INTO `p` VALUES (1);\n"
        "INSERT INTO `t` VALUES (1,9);\n")
    both_fk = (",\n  CONSTRAINT `fk_b` FOREIGN KEY (`pid`) "
               "REFERENCES `p` (`id`) ON DELETE CASCADE")
    got, _p = compare(dup(both_fk), dup(both_fk),
                      "duplicate named FK DDL identical",
                      want_exit=0)
    check([f["constraint"] for f in got["foreign_keys"]]
          == ["fk_a", "fk_b"]
          and got["totals"]["orphans_old"] == 2,
          "duplicate named FKs both listed, orphans per "
          "constraint")
    got, _p = compare(dup(both_fk), dup(""),
                      "duplicate named FK drop fk_b")
    check([e["constraint"] for e in
           got["schema"]["foreign_keys_removed"]] == ["fk_b"],
          "fk_b removal named")

    # composite FK ON DELETE change: JSON + CSV parity
    comp = lambda action: (
        "USE `shop`;\n"
        "CREATE TABLE `p` (`a` int, `b` int, "
        "PRIMARY KEY (`a`,`b`));\n"
        "CREATE TABLE `t` (`id` int PRIMARY KEY, `x` int, "
        "`y` int, CONSTRAINT `fk_c` FOREIGN KEY (`x`,`y`) "
        f"REFERENCES `p` (`a`,`b`) ON DELETE {action});\n"
        "INSERT INTO `p` VALUES (1,2);\n"
        "INSERT INTO `t` VALUES (1,1,2);\n")
    got, _p = compare(comp("RESTRICT"), comp("CASCADE"),
                      "composite FK ON DELETE change")
    check(len(got["schema"]
              ["composite_foreign_key_meta_changed"]) == 1
          and got["schema"]
              ["composite_foreign_key_meta_changed"][0]
              ["constraint"] == "fk_c",
          "composite FK meta change named in JSON")
    _got, p = compare(comp("RESTRICT"), comp("CASCADE"),
                      "composite FK ON DELETE change csv",
                      delta_args=("--csv",))
    rows = list(csv.DictReader(io.StringIO(p.stdout)))
    check(any(r["section"]
              == "schema_composite_fk_meta_changed"
              and r["metric"] == "fk_c"
              and r["column"] == "x+y"
              and r["parent_column"] == "a+b"
              and r["value"] == "1" for r in rows),
          "composite FK meta change named in CSV")

    # 310,000-byte value through Mask: snapshot line drains
    # in Delta, table skipped, good table counted
    big = lambda fill: (
        "USE `shop`;\n"
        "CREATE TABLE `g` (`id` int PRIMARY KEY);\n"
        "CREATE TABLE `big` (`id` int PRIMARY KEY, "
        "`v` longblob);\n"
        "INSERT INTO `g` VALUES (1);\n"
        f"INSERT INTO `big` VALUES (1,'{fill * 310000}');\n")
    got, _p = compare(big("A"), big("B"),
                      "310k value via mask")
    check(got["skipped_tables"][0]["reason"]
          == "value_too_large"
          and got["identical_modeled"] is False
          and got["totals"]["unchanged"] == 1,
          "310k value skipped, good counted, modelled false")


def sqlite_crosscheck(oldp, newp, got):
    con = sqlite3.connect(":memory:")
    for label, path in (("old", oldp), ("new", newp)):
        con.execute(f"CREATE TABLE users_{label} (id INTEGER)")
        con.execute(f"CREATE TABLE orders_{label} "
                    "(id INTEGER, user_id INTEGER)")
        users, orders = {}, {}
        with open(path) as f:
            for line in f:
                if line.startswith("!"):
                    continue
                _dbh, th, ch, row, kind, val = \
                    line.rstrip("\n").split("\t")
                table = bytes.fromhex(th).decode()
                col = bytes.fromhex(ch).decode()
                if table == "users" and col == "id":
                    users[int(row)] = int(bytes.fromhex(val))
                if table == "orders" and col in ("id", "user_id"):
                    orders.setdefault(int(row), {})[col] = \
                        None if kind == "null" \
                        else int(bytes.fromhex(val))
        con.executemany(f"INSERT INTO users_{label} VALUES (?)",
                        [(v,) for v in users.values()])
        con.executemany(f"INSERT INTO orders_{label} VALUES (?,?)",
                        [(o["id"], o["user_id"])
                         for o in orders.values()])
    q = lambda sql: con.execute(sql).fetchone()[0]
    users = [x for x in got["tables"] if x["table"] == "users"][0]
    orders = [x for x in got["tables"]
              if x["table"] == "orders"][0]
    fk = [f for f in got["foreign_keys"]
          if f["child"]["table"] == "orders"][0]
    check(q("SELECT COUNT(*) FROM users_new WHERE id NOT IN "
            "(SELECT id FROM users_old)") == users["added"],
          "sqlite users added")
    check(q("SELECT COUNT(*) FROM users_old WHERE id NOT IN "
            "(SELECT id FROM users_new)") == users["deleted"],
          "sqlite users deleted")
    check(q("SELECT COUNT(*) FROM orders_new WHERE id NOT IN "
            "(SELECT id FROM orders_old)") == orders["added"],
          "sqlite orders added")
    for label in ("old", "new"):
        check(q(f"SELECT COUNT(*) FROM orders_{label} o "
                f"LEFT JOIN users_{label} u ON o.user_id = u.id "
                f"WHERE o.user_id IS NOT NULL AND u.id IS NULL")
              == fk[f"orphans_{label}"], f"sqlite orphans {label}")
    print("ok sqlite cross-check (key diffs + orphans)")


# ---------- stress: ~1 GiB pair, RSS < 50 MiB ----------

def stress():
    work = tempfile.mkdtemp(prefix="delta-stress-", dir=HERE)
    try:
        n_users = 100_000
        n_events = 1_550_000
        t0 = time.time()
        sizes = {}
        for label in ("old", "new"):
            path = os.path.join(work, f"{label}.snap")
            sizes[label] = gen_stress_snapshot(path, label,
                                               n_users, n_events)
        gen_s = time.time() - t0
        total = sizes["old"] + sizes["new"]
        print(f"generated old={sizes['old']} new={sizes['new']} "
              f"total={total} bytes ({total / 2**30:.3f} GiB) "
              f"in {gen_s:.1f}s")
        check(total >= 2**30, "stress input under 1 GiB")
        wrapper = (
            "import resource,subprocess,sys,time;"
            "t=time.time();"
            "p=subprocess.run(sys.argv[1:],capture_output=True,"
            "text=True);"
            "el=time.time()-t;"
            "rss=resource.getrusage(resource.RUSAGE_CHILDREN)"
            ".ru_maxrss;"
            "sys.stdout.write(p.stdout);"
            "sys.stderr.write(p.stderr);"
            "print(f'WRAPPER rc={p.returncode} wall={el:.2f} "
            "rss_kib={rss}',file=sys.stderr)"
        )
        p = subprocess.run(
            [sys.executable, "-c", wrapper, DELTA,
             os.path.join(work, "old.snap"),
             os.path.join(work, "new.snap")],
            cwd=work, capture_output=True, text=True)
        meta = [ln for ln in p.stderr.splitlines()
                if ln.startswith("WRAPPER")]
        check(meta, f"wrapper meta missing: {p.stderr}")
        print(meta[0])
        print([ln for ln in p.stderr.splitlines()
               if ln.startswith("disk ")])
        fields = dict(kv.split("=") for kv in meta[0].split()[1:])
        rc, wall, rss_kib = (int(fields["rc"]),
                             float(fields["wall"]),
                             int(fields["rss_kib"]))
        got = json.loads(p.stdout)
        want = {"added": 7750, "deleted": 7750, "changed": 15500,
                "unchanged": n_users + n_events - 7750 - 15500,
                "rows_old": n_users + n_events,
                "rows_new": n_users + n_events,
                "orphans_old": 15, "orphans_new": 0,
                "skipped_tables": 0, "skipped_items": 0}
        check(rc == 1, f"stress exit {rc}")
        check(got["totals"] == want,
              f"stress totals {got['totals']} != {want}")
        check(rss_kib < 50 * 1024,
              f"peak RSS {rss_kib} KiB >= 50 MiB")
        print(f"STRESS PASS total={total} bytes wall={wall:.2f}s "
              f"peak_rss={rss_kib / 1024:.1f} MiB (<50 MiB) "
              f"totals={got['totals']}")
    finally:
        shutil.rmtree(work, ignore_errors=True)
        print("stress files cleaned")


def gen_stress_snapshot(path, label, n_users, n_events):
    dbh = DB.hex()
    users_h, events_h = b"users".hex(), b"events".hex()
    id_h, name_h = b"id".hex(), b"name".hex()
    uid_h, amount_h, payload_h = (b"user_id".hex(),
                                  b"amount".hex(),
                                  b"payload".hex())
    users_spec = ([(b"id", "int notnull"),
                   (b"name", "varchar(50)")], [b"id"], [])
    events_spec = ([(b"id", "int notnull"), (b"user_id", "int"),
                    (b"amount", "decimal(10,2)"),
                    (b"payload", "varchar(50)")], [b"id"],
                   [[(b"user_id", b"users", b"id")]])
    h = hashlib.sha256()
    records = 0
    n_event_rows = 0
    with open(path, "wb", buffering=1024 * 1024) as f:
        buf = []

        def emit_line(s):
            buf.append(s)
            if len(buf) >= 8192:
                data = "".join(buf).encode()
                h.update(data)
                f.write(data)
                buf.clear()

        emit_line("!blood-delta-stream\t4\tblood-mask\t9\n")
        emit_line(schema_line(DB, b"users", users_spec) + "\n")
        emit_line(schema_line(DB, b"events", events_spec) + "\n")
        for i in range(n_users):
            uid = i + 1
            name = f"user-{uid:06d}-{'n' * 12}".encode().hex()
            emit_line(f"{dbh}\t{users_h}\t{id_h}\t{i}\tnumber\t"
                      f"{str(uid).encode().hex()}\n")
            emit_line(f"{dbh}\t{users_h}\t{name_h}\t{i}\tstring\t"
                      f"{name}\n")
            records += 2
        row = 0
        ids = []
        for i in range(n_events):
            eid = (i * 1000003) % n_events + 1
            if label == "new" and eid % 200 == 0:
                continue
            ids.append(eid)
        if label == "new":
            ids.extend(range(n_events + 1, n_events + 7751))
        for eid in ids:
            if eid % 100000 == 0:
                user_id = 999999
            else:
                user_id = (eid * 37) % n_users + 1
            amount = f"{eid % 1000}.{(eid % 100):02d}"
            payload = f"payload-{eid:07d}-{'x' * 24}"
            if label == "new" and eid % 100 == 1:
                amount = f"{eid % 1000}.99"
                payload = f"changed-{eid:07d}-{'y' * 24}"
            cols = [
                f"{dbh}\t{events_h}\t{id_h}\t{row}\tnumber\t"
                f"{str(eid).encode().hex()}\n",
                f"{dbh}\t{events_h}\t{uid_h}\t{row}\tnumber\t"
                f"{str(user_id).encode().hex()}\n",
                f"{dbh}\t{events_h}\t{amount_h}\t{row}\tnumber\t"
                f"{amount.encode().hex()}\n",
                f"{dbh}\t{events_h}\t{payload_h}\t{row}\tstring\t"
                f"{payload.encode().hex()}\n",
            ]
            rot = row % 4
            for c in cols[rot:] + cols[:rot]:
                emit_line(c)
            records += 4
            row += 1
        n_event_rows = row
        if buf:
            data = "".join(buf).encode()
            h.update(data)
            f.write(data)
            buf.clear()
        receipt = "\t".join([
            "!receipt", "4", "parser=blood-mask/9",
            f"input_sha256={'0' * 64}",
            f"stream_sha256={h.hexdigest()}",
            f"records={records}", "tables=2",
            f"rows={dbh}.{users_h}:{n_users},"
            f"{dbh}.{events_h}:{n_event_rows}",
        ]) + "\n"
        f.write(receipt.encode())
    return os.path.getsize(path)


if __name__ == "__main__":
    if "--stress" in sys.argv:
        stress()
    else:
        gate()
