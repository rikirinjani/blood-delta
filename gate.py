#!/usr/bin/env python3
"""Gate for blood-delta v3.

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
whole report from the streams.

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


def schema_line(db, table, spec):
    cols, pk, fks = spec[:3]
    indexes = spec[3] if len(spec) > 3 else []
    cols_s = ",".join(f"{c.hex()}:{t.encode().hex()}"
                      for c, t in cols)
    pk_s = ",".join(c.hex() for c in pk) if pk else "-"
    if fks:
        groups = []
        for group in fks:
            pairs = []
            for child_col, parent_table, parent_col in group:
                pairs.append(
                    f"{child_col.hex()}>{db.hex()}."
                    f"{parent_table.hex()}.{parent_col.hex()}")
            groups.append(",".join(pairs))
        fk_s = ";".join(groups)
    else:
        fk_s = "-"
    idx_s = ";".join(d.encode().hex() for d in indexes) \
        if indexes else "-"
    return "\t".join(["!schema", db.hex(), table.hex(),
                      cols_s, pk_s, fk_s, idx_s])


def seal(body_lines, records, rows, db=DB, parser="blood-mask/9",
         overrides=None):
    """Append a completion receipt digesting body_lines."""
    body = "".join(ln + "\n" for ln in body_lines).encode()
    digest = hashlib.sha256(body).hexdigest()
    ov = overrides or {}
    rows_s = ",".join(
        f"{db.hex()}.{t.hex()}:{n}"
        for t, n in rows.items()) if rows else "-"
    receipt = "\t".join([
        "!receipt", "3",
        f"parser={ov.get('parser', parser)}",
        f"input_sha256={ov.get('input_sha256', '0' * 64)}",
        f"stream_sha256={ov.get('stream_sha256', digest)}",
        f"records={ov.get('records', records)}",
        f"tables={ov.get('tables', len(rows))}",
        f"rows={ov.get('rows', rows_s)}",
    ])
    return body_lines + [receipt]


def emit(snapshot, schema, db=DB, extra_lines=(), overrides=None):
    """snapshot {table:[{col:value}]}, schema
    {table:(cols,pk,fks[,indexes])} -> sealed v3 stream."""
    body = ["!blood-delta-stream\t3\tblood-mask\t9"]
    for table, spec in schema.items():
        body.append(schema_line(db, table, spec))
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
    return seal(body, records, rows, db=db, overrides=overrides)


def reseal(lines, db=DB, overrides=None):
    """Re-seal a mutated stream: drop old receipt, recompute
    records/rows from the body (schema tables + distinct row
    numbers per table)."""
    body = [ln for ln in lines if not ln.startswith("!receipt")]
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
    return seal(body, records, rows, db=db, overrides=overrides)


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
           "secret-enum", "secret-set"]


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


def canon(kind, raw_hex, type_desc=""):
    if kind == "bytes":
        raw = bytes.fromhex(raw_hex) if raw_hex else b""
        typ = type_desc.split(" ")[0].split("(")[0]
        if typ in NUMERIC_TYPES:
            return ("number", Decimal(int.from_bytes(raw, "big")
                                      if raw else 0))
        return ("string", raw)
    if kind == "string":
        return ("string", bytes.fromhex(raw_hex) if raw_hex else b"")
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
        return ("bool", bytes.fromhex(raw_hex))
    assert kind in ("null", "default") and raw_hex == "-"
    return (kind, None)


def parse_config_oracle(text):
    keys, fks = {}, []
    if not text:
        return keys, fks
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
    return keys, fks


def load_stream(path):
    """-> (schema, rows, parser)
    schema {(db,table): {"cols":{col:type},"pk":[...],
                         "fks":[[(ccol,(pdb,ptable),pcol)]]}}
    rows {(db,table): {row_no: {col: canonical}}}"""
    schema, tables, parser = {}, {}, ""
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n").rstrip("\r")
            if not line:
                continue
            flds = line.split("\t")
            if flds[0] == "!blood-delta-stream":
                parser = f"{flds[2]}/{flds[3]}"
            elif flds[0] == "!schema":
                db = bytes.fromhex(flds[1]).decode()
                table = bytes.fromhex(flds[2]).decode()
                cols = {}
                for entry in flds[3].split(","):
                    name_h, type_h = entry.split(":")
                    cols[bytes.fromhex(name_h).decode(
                        "utf-8", "surrogateescape")] = \
                        bytes.fromhex(type_h).decode()
                pk = [] if flds[4] == "-" else [
                    bytes.fromhex(h).decode(
                        "utf-8", "surrogateescape")
                    for h in flds[4].split(",")]
                fks = []
                if flds[5] != "-":
                    for group in flds[5].split(";"):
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
                        fks.append(pairs)
                indexes = [] if flds[6] == "-" else [
                    bytes.fromhex(h).decode()
                    for h in flds[6].split(";")]
                schema[(db, table)] = {"cols": cols, "pk": pk,
                                       "fks": fks,
                                       "indexes": indexes}
            elif flds[0] == "!drop":
                db = bytes.fromhex(flds[1]).decode()
                table = bytes.fromhex(flds[2]).decode()
                schema.pop((db, table), None)
            elif flds[0].startswith("!"):
                continue
            else:
                dbh, th, ch, row, kind, val = flds
                db = bytes.fromhex(dbh).decode()
                table = bytes.fromhex(th).decode()
                col = bytes.fromhex(ch).decode(
                    "utf-8", "surrogateescape")
                typ = schema.get((db, table), {}).get(
                    "cols", {}).get(col, "")
                tables.setdefault((db, table), {}).setdefault(
                    int(row), {})[col] = canon(kind, val, typ)
    return schema, tables, parser


def name_out(s):
    try:
        s.encode("utf-8")
        # surrogateescape bytes that are not valid utf-8
        raw = s.encode("utf-8", "surrogateescape")
        raw.decode("utf-8")
        return s
    except (UnicodeEncodeError, UnicodeDecodeError):
        return "hex:" + s.encode(
            "utf-8", "surrogateescape").hex()


def oracle(config_text, old_path, new_path):
    cfg_keys, cfg_fks = parse_config_oracle(config_text)
    snaps = [load_stream(old_path), load_stream(new_path)]
    schemas = [s[0] for s in snaps]
    all_tables = sorted(set(schemas[0]) | set(schemas[1]))
    eff_keys = {}
    for t in all_tables:
        if t in cfg_keys:
            eff_keys[t] = cfg_keys[t]
        elif t in schemas[0]:
            eff_keys[t] = schemas[0][t]["pk"]
        else:
            eff_keys[t] = schemas[1][t]["pk"]
    keyed = []
    for schema, tables, _parser in snaps:
        per_table = {}
        for t in all_tables:
            rows = {}
            for row in tables.get(t, {}).values():
                k = tuple(row[c] for c in eff_keys[t])
                assert k not in rows, "oracle: duplicate key"
                rows[k] = row
            per_table[t] = rows
        keyed.append(per_table)
    tables_out = []
    totals = dict(added=0, deleted=0, changed=0, unchanged=0,
                  rows_old=0, rows_new=0, orphans_old=0,
                  orphans_new=0)
    for (db, table) in all_tables:
        old_rows = keyed[0][(db, table)]
        new_rows = keyed[1][(db, table)]
        added = len(set(new_rows) - set(old_rows))
        deleted = len(set(old_rows) - set(new_rows))
        changed = unchanged = 0
        changed_cols = {}
        for k in set(old_rows) & set(new_rows):
            o, n = old_rows[k], new_rows[k]
            diff = [c for c in set(o) & set(n) if o[c] != n[c]]
            if diff:
                changed += 1
                for c in diff:
                    changed_cols[c] = changed_cols.get(c, 0) + 1
            else:
                unchanged += 1
        tables_out.append({
            "db": db, "table": table, "added": added,
            "deleted": deleted, "changed": changed,
            "unchanged": unchanged, "rows_old": len(old_rows),
            "rows_new": len(new_rows),
            "present_old": (db, table) in schemas[0],
            "present_new": (db, table) in schemas[1],
            "key_columns": [name_out(c)
                            for c in eff_keys[(db, table)]],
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
        totals["rows_old"] += len(old_rows)
        totals["rows_new"] += len(new_rows)

    def cols_of(schema):
        return {(db, t, c): typ
                for (db, t), spec in schema.items()
                for c, typ in spec["cols"].items()}

    co, cn = cols_of(schemas[0]), cols_of(schemas[1])
    schema_out = {
        "tables_added": [{"db": d, "table": t} for d, t in
                         sorted(set(schemas[1]) - set(schemas[0]))],
        "tables_removed": [{"db": d, "table": t} for d, t in
                           sorted(set(schemas[0]) - set(schemas[1]))],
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
            for d, t in sorted(set(schemas[0]) & set(schemas[1]))
            if schemas[0][(d, t)]["pk"] != schemas[1][(d, t)]["pk"]],
    }
    # FK union: schema single-column + config
    fk_present = {}
    comp_present = {}
    for i, schema in enumerate(schemas):
        for (db, table), spec in schema.items():
            for group in spec["fks"]:
                if len(group) == 1:
                    ccol, (pdb, ptable), pcol = group[0]
                    key = ((db, table, ccol), (pdb, ptable, pcol))
                    fk_present.setdefault(key, [False, False])[i] = True
                else:
                    key = ((db, table,
                            tuple(g[0] for g in group)),
                           (group[0][1][0], group[0][1][1],
                            tuple(g[2] for g in group)))
                    comp_present.setdefault(
                        key, [False, False])[i] = True
    for key in cfg_fks:
        fk_present.setdefault(key, [False, False])
    schema_out["foreign_keys_added"] = [
        {"child": {"db": c[0], "table": c[1],
                   "column": name_out(c[2])},
         "parent": {"db": p[0], "table": p[1],
                    "column": name_out(p[2])}}
        for (c, p), pres in sorted(fk_present.items())
        if pres[1] and not pres[0]]
    schema_out["foreign_keys_removed"] = [
        {"child": {"db": c[0], "table": c[1],
                   "column": name_out(c[2])},
         "parent": {"db": p[0], "table": p[1],
                    "column": name_out(p[2])}}
        for (c, p), pres in sorted(fk_present.items())
        if pres[0] and not pres[1]]

    def comp_out(pres_want):
        out = []
        for (c, p), pres in comp_present.items():
            if pres == pres_want:
                out.append({
                    "child": {"db": c[0], "table": c[1],
                              "columns": [name_out(x)
                                          for x in c[2]]},
                    "parent": {"db": p[0], "table": p[1],
                               "columns": [name_out(x)
                                           for x in p[2]]}})
        return out

    # delta emits composite FKs in registration order
    schema_out["composite_foreign_keys_added"] = comp_out(
        [False, True])
    schema_out["composite_foreign_keys_removed"] = comp_out(
        [True, False])
    # indexes: multiset diff per table (reorder is not a diff)
    from collections import Counter
    idx_added, idx_removed = [], []
    for (db, table) in all_tables:
        old_idx = Counter(schemas[0].get(
            (db, table), {}).get("indexes", []))
        new_idx = Counter(schemas[1].get(
            (db, table), {}).get("indexes", []))
        for desc in sorted((new_idx - old_idx).elements()):
            idx_added.append({"db": db, "table": table,
                              "index": desc})
        for desc in sorted((old_idx - new_idx).elements()):
            idx_removed.append({"db": db, "table": table,
                                "index": desc})
    schema_out["indexes_added"] = idx_added
    schema_out["indexes_removed"] = idx_removed
    fk_out = []
    for (cdb, ct, cc), (pdb, pt, pc) in sorted(fk_present):
        entry = {"child": {"db": cdb, "table": ct,
                           "column": name_out(cc)},
                 "parent": {"db": pdb, "table": pt,
                            "column": name_out(pc)}}
        for i, label in enumerate(["old", "new"]):
            tables = snaps[i][1]
            parents = {row[pc] for row in
                       tables.get((pdb, pt), {}).values()
                       if pc in row and row[pc][0] != "null"}
            orphans = nonnull = 0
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
        pres = fk_present[((cdb, ct, cc), (pdb, pt, pc))]
        entry["present_old"], entry["present_new"] = pres
        fk_out.append(entry)
    identical = (totals["added"] + totals["deleted"]
                 + totals["changed"] == 0
                 and not any(schema_out.values()))
    return {"identical": identical, "stream_version": 3,
            "inputs_complete": True,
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
                "tables", "columns", "column_types",
                "enum_set_members", "auto_increment",
                "defaults", "primary_keys",
                "unique_and_other_indexes", "foreign_keys"],
            "schema_unmodeled": [
                "check_constraints", "generated_columns",
                "column_comments", "on_update",
                "foreign_key_names_and_actions",
                "table_options", "partitioning"],
            "keys_compared_by": "bytes",
            "value_equality": "typed canonical; string and bytes "
                              "exact bytes, no collation",
            "parsers": {"old": snaps[0][2], "new": snaps[1][2]},
            "totals": totals, "tables": tables_out,
            "schema": schema_out, "foreign_keys": fk_out}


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
                    "orphans_old": 1, "orphans_new": 3},
              f"known totals mismatch: {t}")
        check(got["keys_compared_by"] == "bytes"
              and got["inputs_complete"] is True
              and got["stream_version"] == 3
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
                  in got["schema_unmodeled"], "meta fields")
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

        # schema PK/FKs alone (no config): byte-identical report
        pn = run_delta([oldp, newp], tmp)
        check(pn.returncode == 1 and pn.stdout == p.stdout,
              "no-config (schema keys) report differs")
        print("ok no-config schema-key run identical")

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
                ("stream_version", "3"),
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
        mask_integration(tmp)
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

    # duplicate key: copy user row 0 under a fresh row number
    dup = []
    for ln in vals:
        f = ln.split("\t")
        if f[1] == b"users".hex() and f[3] == "0":
            f[3] = "99"
            dup.append("\t".join(f))
    expect_refusal(tmp, with_vals(vals + dup), new_lines,
                   "duplicate key", cfg=cfg)
    expect_refusal(tmp, with_vals(vals + [vals[0]]), new_lines,
                   "duplicate column", cfg=cfg)
    dropped = [ln for i, ln in enumerate(vals) if i != 1]
    expect_refusal(tmp, with_vals(dropped), new_lines,
                   "missing column", cfg=cfg)
    ghost = ["\t".join([DB.hex(), b"ghost".hex(), b"id".hex(),
                        "0", "number", b"1".hex()])]
    expect_refusal(tmp, with_vals(vals + ghost), new_lines,
                   "value for table not in schema", cfg=cfg)
    badcol = ["\t".join([DB.hex(), b"users".hex(), b"nope".hex(),
                         "0", "number", b"1".hex()])]
    expect_refusal(tmp, with_vals(vals + badcol), new_lines,
                   "value for column not in schema", cfg=cfg)
    # missing key column values (schema has id, rows omit it)
    noid = [ln for ln in vals
            if not (ln.split("\t")[1] == b"users".hex()
                    and ln.split("\t")[2] == b"id".hex())]
    expect_refusal(tmp, with_vals(noid), new_lines,
                   "missing key column values", cfg=cfg)
    for kind in ("null", "default"):
        mod = []
        for ln in vals:
            f = ln.split("\t")
            if (f[1] == b"users".hex() and f[2] == b"id".hex()
                    and f[3] == "0"):
                f[4], f[5] = kind, "-"
                ln = "\t".join(f)
            mod.append(ln)
        expect_refusal(tmp, with_vals(mod), new_lines,
                       f"{kind} key", cfg=cfg)
    mod = []
    for ln in vals:
        f = ln.split("\t")
        if f[1] == b"orders".hex() and f[2] == b"user_id".hex() \
                and f[3] == "0":
            f[4], f[5] = "default", "-"
            ln = "\t".join(f)
        mod.append(ln)
    expect_refusal(tmp, with_vals(mod), new_lines,
                   "default fk child", cfg=cfg)
    expect_refusal(tmp, with_vals(vals + ["not-a-tsv-line"]),
                   new_lines, "malformed line", cfg=cfg)
    expect_refusal(tmp, with_vals(vals + [""]), new_lines,
                   "blank line", cfg=cfg)
    # bad number / bad bool (resealed, so digest is valid)
    mod = []
    for ln in vals:
        f = ln.split("\t")
        if f[4] == "number" and f[3] == "0" \
                and f[2] == b"balance".hex():
            f[5] = b"1.2.3".hex()
            ln = "\t".join(f)
        mod.append(ln)
    expect_refusal(tmp, with_vals(mod), new_lines,
                   "bad number", cfg=cfg)
    mod = []
    for ln in vals:
        f = ln.split("\t")
        if f[4] == "bool" and f[3] == "0":
            f[5] = "32"
            ln = "\t".join(f)
        mod.append(ln)
    expect_refusal(tmp, with_vals(mod), new_lines,
                   "bad bool", cfg=cfg)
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
        body[0] = ("!blood-delta-stream\t3\t"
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
    v2 = seal(body, 0, {}, overrides={})
    # seal() writes a v3 receipt; force v2 receipt version too
    v2[-1] = v2[-1].replace("!receipt\t3\t", "!receipt\t2\t", 1)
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

    # no PK and no config key refuses; config rescues
    nopk_spec = ([(b"id", "int"), (b"v", "int")], [], [])
    nold = emit(prows, {b"t": nopk_spec})
    expect_refusal(tmp, nold, nold, "no primary key, no config")
    p, _o, _n = run_pair(tmp, nold, nold,
                         args=["--config", cfgp])
    check(p.returncode == 0, "config key rescues no-PK table")
    print("ok no-PK refusal + config rescue")

    # disk budget: below preflight estimate refuses before
    # creating anything; at estimate runs; peak reported
    oldp = os.path.join(tmp, "v-old.snap")
    newp = os.path.join(tmp, "v-new.snap")
    write_lines(oldp, old)
    write_lines(newp, emptied)
    estimate = os.path.getsize(oldp) + os.path.getsize(newp) \
        + 16777216
    p = run_delta(["--disk-budget", str(estimate - 1),
                   oldp, newp], tmp)
    check(p.returncode == 2 and p.stdout == ""
          and "disk budget" in p.stderr
          and "preflight estimate" in p.stderr,
          f"disk preflight: {p.returncode} {p.stderr}")
    p = run_delta(["--disk-budget", str(estimate), oldp, newp],
                  tmp)
    check(p.returncode == 1 and "peak_observed=" in p.stderr,
          f"disk at estimate: {p.returncode} {p.stderr}")
    peak = int(p.stderr.split("peak_observed=")[1].split()[0])
    check(0 < peak <= estimate, f"peak {peak} vs {estimate}")
    print(f"ok disk budget preflight + peak_observed={peak}")


def v3_cases(tmp):
    # Equal rows, different constraints: never identical.
    # (Dots seq 848: DEFAULT/UNIQUE/index/enum/set/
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
    # oversized string value refuses
    big = {b"t": [{b"id": N("1"), b"parent_id": NULL,
                   b"code": S("a"), b"blob": S(b"x" * 300000)}],
           b"p": [{b"id": N("1"), b"code": S("a")}]}
    expect_refusal(tmp, emit(big, {b"t": t_spec_old,
                                   b"p": p_spec}),
                   old_lines, "oversized value")
    print("ok extra: self-fk, dup parent/orphan, binary, hex: "
          "column, CRLF/upper-hex, oversized value")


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
        "orphans_new": 0}, f"mask integration: {got['totals']}")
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
                "orphans_old": 15, "orphans_new": 0}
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

        emit_line("!blood-delta-stream\t3\tblood-mask\t9\n")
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
            "!receipt", "3", "parser=blood-mask/9",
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
