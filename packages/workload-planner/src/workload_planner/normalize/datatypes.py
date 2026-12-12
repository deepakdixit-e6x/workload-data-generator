"""Map sqlglot data types onto the canonical type model."""

from __future__ import annotations

from typing import Any

from sqlglot import exp


class UnsupportedType(Exception):
    pass


_INT_BITS = {
    "TINYINT": (8, True),
    "UTINYINT": (8, False),
    "SMALLINT": (16, True),
    "USMALLINT": (16, False),
    "MEDIUMINT": (32, True),
    "UMEDIUMINT": (32, False),
    "INT": (32, True),
    "UINT": (32, False),
    "BIGINT": (64, True),
    "UBIGINT": (64, False),
}
_STRING = {
    "CHAR",
    "NCHAR",
    "VARCHAR",
    "NVARCHAR",
    "TEXT",
    "MEDIUMTEXT",
    "LONGTEXT",
    "TINYTEXT",
    "BPCHAR",
    "NAME",
    "STRING",
    "JSON",
    "JSONB",
    "VARIANT",
    "CITEXT",
}
_FIXED_STRING = {"CHAR", "NCHAR", "BPCHAR"}
_BINARY = {"BINARY", "VARBINARY", "BLOB", "LONGBLOB", "MEDIUMBLOB", "TINYBLOB", "BYTEA"}
_DECIMAL = {
    "DECIMAL",
    "NUMERIC",
    "BIGDECIMAL",
    "DECIMAL32",
    "DECIMAL64",
    "DECIMAL128",
    "DECIMAL256",
    "MONEY",
    "SMALLMONEY",
    "NUMBER",
}
_TS_NAIVE = {
    "TIMESTAMP",
    "DATETIME",
    "DATETIME2",
    "DATETIME64",
    "TIMESTAMPNTZ",
    "TIMESTAMP_S",
    "TIMESTAMP_MS",
    "TIMESTAMP_NS",
    "SMALLDATETIME",
}
_TS_ZONED = {"TIMESTAMPTZ", "TIMESTAMPLTZ", "DATETIMEOFFSET"}

DEFAULT_DECIMAL = (38, 0)  # used when DECIMAL has no parameters; recorded in the plan


def _params(dt: exp.DataType) -> list[int]:
    out = []
    for p in dt.expressions:
        node = p.this if isinstance(p, exp.DataTypeParam) else p
        if isinstance(node, exp.Literal) and not node.is_string:
            try:
                out.append(int(node.this))
            except ValueError:
                pass
    return out


MAX_NESTING = 8  # levels of list, map and struct in one column type


def canonical_type(dt: exp.DataType, depth: int = 0) -> dict[str, Any]:
    name = dt.this.name
    if name in ("ARRAY", "LIST", "MAP", "STRUCT"):
        depth += 1
        if depth > MAX_NESTING:
            raise UnsupportedType(f"nested more than {MAX_NESTING} levels deep")
    if name in _INT_BITS:
        bits, signed = _INT_BITS[name]
        return {"kind": "int", "bits": bits, "signed": signed}
    if name in ("FLOAT", "REAL"):
        return {"kind": "float", "bits": 32}
    if name in ("DOUBLE", "DOUBLE PRECISION"):
        return {"kind": "float", "bits": 64}
    if name in _DECIMAL:
        ps = _params(dt)
        precision = ps[0] if ps else DEFAULT_DECIMAL[0]
        scale = ps[1] if len(ps) > 1 else (0 if ps else DEFAULT_DECIMAL[1])
        if scale > precision or precision <= 0:
            raise UnsupportedType(f"invalid decimal({precision},{scale})")
        return {"kind": "decimal", "precision": precision, "scale": scale}
    if name == "BOOLEAN":
        return {"kind": "bool"}
    if name in _STRING:
        ps = _params(dt)
        return {"kind": "string", "max_length": ps[0] if ps else None, "fixed": name in _FIXED_STRING and bool(ps)}
    if name in _BINARY:
        ps = _params(dt)
        return {"kind": "binary", "max_length": ps[0] if ps else None}
    if name in ("DATE", "DATE32"):
        return {"kind": "date"}
    if name in ("TIME", "TIMETZ"):
        return {"kind": "time"}
    if name in _TS_NAIVE:
        return {"kind": "timestamp", "tz": False}
    if name in _TS_ZONED:
        return {"kind": "timestamp", "tz": True}
    if name == "UUID":
        return {"kind": "uuid"}
    if name in ("ARRAY", "LIST"):
        if not dt.expressions:
            raise UnsupportedType("array without element type")
        out: dict[str, Any] = {"kind": "list", "element": canonical_type(dt.expressions[0], depth)}
        sizes = [int(v.this) for v in dt.args.get("values") or [] if isinstance(v, exp.Literal) and not v.is_string]
        if sizes:  # a fixed-size array (DuckDB INTEGER[3])
            out["size"] = sizes[0]
        return out
    if name == "MAP":
        if len(dt.expressions) != 2:
            raise UnsupportedType("map without key/value types")
        key = canonical_type(dt.expressions[0], depth)
        if is_nested(key):
            raise UnsupportedType("map with a nested key type")
        return {"kind": "map", "key": key, "value": canonical_type(dt.expressions[1], depth)}
    if name == "STRUCT":
        fields = []
        for f in dt.expressions:
            if isinstance(f, exp.ColumnDef) and isinstance(f.args.get("kind"), exp.DataType):
                not_null = any(isinstance(c.kind, exp.NotNullColumnConstraint) for c in f.constraints)
                fields.append({"name": f.name, "type": canonical_type(f.args["kind"], depth), "nullable": not not_null})
            else:
                raise UnsupportedType("struct field without a type")
        if not fields or len({f["name"] for f in fields}) != len(fields):
            raise UnsupportedType("struct without fields, or with a repeated field name")
        return {"kind": "struct", "fields": fields}
    raise UnsupportedType(f"type {name} is not supported")


def type_label(t: dict[str, Any]) -> str:
    k = t["kind"]
    if k == "int":
        return f"{'' if t['signed'] else 'u'}int{t['bits']}"
    if k == "float":
        return f"float{t['bits']}"
    if k == "decimal":
        return f"decimal({t['precision']},{t['scale']})"
    if k == "string":
        if t["max_length"] is None:
            return "string"
        return f"{'char' if t['fixed'] else 'varchar'}({t['max_length']})"
    if k == "binary":
        return "binary" if t["max_length"] is None else f"binary({t['max_length']})"
    if k == "timestamp":
        return "timestamptz" if t["tz"] else "timestamp"
    if k == "list":
        return f"list<{type_label(t['element'])}>" + (f"[{t['size']}]" if "size" in t else "")
    if k == "map":
        return f"map<{type_label(t['key'])},{type_label(t['value'])}>"
    if k == "struct":
        return "struct<" + ",".join(f"{f['name']}:{type_label(f['type'])}" for f in t["fields"]) + ">"
    return k


def is_nested(t: dict[str, Any]) -> bool:
    return t["kind"] in ("list", "map", "struct")


def is_numeric(t: dict[str, Any]) -> bool:
    return t["kind"] in ("int", "decimal", "float")


def is_temporal(t: dict[str, Any]) -> bool:
    return t["kind"] in ("date", "timestamp", "time")
