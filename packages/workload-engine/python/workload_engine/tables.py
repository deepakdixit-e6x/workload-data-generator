"""Table formats over Parquet output: Iceberg v2 metadata (catalog-less, version-hint layout) and
Delta Lake logs (docs/design/table-formats.md). The data files are the Parquet chunk files generate
wrote, once, in the lake type mapping every reader takes (wdg-core columnar::lake_type); this module
writes only the metadata, from the plan and the generation manifest (rows and statistics per file).
No wall clock: every timestamp is TIMESTAMP_MS, and ids derive from the plan seed and the table
name."""

from __future__ import annotations

import datetime
import hashlib
import json
import struct
import uuid
from decimal import Decimal
from typing import Any
from urllib.parse import quote

from workload_models.manifest import ChunkFile, GenerationManifest, TableOutput
from workload_models.plan import Plan

TABLE_FORMATS = ("iceberg", "delta")
TIMESTAMP_MS = 1767225600000  # 2026-01-01T00:00:00Z: commit / snapshot time of every table written
ICEBERG_VERSION = 1
ICEBERG_METADATA = f"metadata/v{ICEBERG_VERSION}.metadata.json"  # in the table folder
DELTA_LOG = "_delta_log/00000000000000000000.json"


# --- type labels -----------------------------------------------------------------------------


def parse_label(s: str, i: int = 0) -> tuple[tuple, int]:
    """A plan type label as a tree: ("list", elem), ("map", key, value), ("struct", [(name, t)]),
    or ("leaf", label)."""
    if s.startswith("list<", i):
        e, i = parse_label(s, i + 5)
        i += 1
        if i < len(s) and s[i] == "[":
            i = s.index("]", i) + 1
        return ("list", e), i
    if s.startswith("map<", i):
        k, i = parse_label(s, i + 4)
        v, i = parse_label(s, i + 1)
        return ("map", k, v), i + 1
    if s.startswith("struct<", i):
        i += 7
        fields = []
        while True:
            j = s.index(":", i)
            t, k = parse_label(s, j + 1)
            fields.append((s[i:j], t))
            i = k + 1
            if s[k] == ">":
                return ("struct", fields), i
    j, depth = i, 0
    while j < len(s) and (depth or s[j] not in ",>"):
        depth += s[j] == "("
        depth -= s[j] == ")"
        j += 1
    return ("leaf", s[i:j]), j


def _leaf_kind(label: str) -> tuple[str, Any]:
    if label.startswith("decimal("):
        p, s = label[8:-1].split(",")
        return "decimal", (int(p), int(s))
    for base in ("int", "uint"):
        if label.startswith(base) and label[len(base) :].isdigit():
            return base, int(label[len(base) :])
    if label.startswith(("char(", "varchar(")) or label == "string":
        return "string", None
    if label.startswith("binary"):
        return "binary", None
    return label, None  # float32, float64, bool, date, time, timestamp, timestamptz, uuid


# --- field ids (shared with the engine: wdg-core columnar::with_field_ids) ----------------------


def _assign_ids(tree: tuple, next_id: list[int]) -> dict:
    """Ids of the nested fields of a type, in the engine's order: a list's element, a map's key then
    value, a struct's fields (all of them before any of their children), depth first."""
    if tree[0] == "list":
        eid = next_id[0]
        next_id[0] += 1
        return {"element": eid, "child": _assign_ids(tree[1], next_id)}
    if tree[0] == "map":
        kid, vid = next_id[0], next_id[0] + 1
        next_id[0] += 2
        return {
            "key": kid,
            "value": vid,
            "kchild": _assign_ids(tree[1], next_id),
            "vchild": _assign_ids(tree[2], next_id),
        }
    if tree[0] == "struct":
        ids = list(range(next_id[0], next_id[0] + len(tree[1])))
        next_id[0] += len(tree[1])
        return {"fields": ids, "children": [_assign_ids(t, next_id) for _, t in tree[1]]}
    return {}


# --- Iceberg ---------------------------------------------------------------------------------


def _iceberg_type(tree: tuple, ids: dict) -> Any:
    if tree[0] == "list":
        return {"type": "list", "element-id": ids["element"], "element": _iceberg_type(tree[1], ids["child"]),
                "element-required": False}  # fmt: skip
    if tree[0] == "map":
        return {"type": "map", "key-id": ids["key"], "key": _iceberg_type(tree[1], ids["kchild"]),
                "value-id": ids["value"], "value": _iceberg_type(tree[2], ids["vchild"]),
                "value-required": False}  # fmt: skip
    if tree[0] == "struct":
        return {"type": "struct", "fields": [
            {"id": fid, "name": n, "required": False, "type": _iceberg_type(t, c)}
            for (n, t), fid, c in zip(tree[1], ids["fields"], ids["children"], strict=True)]}  # fmt: skip
    kind, arg = _leaf_kind(tree[1])
    if kind in ("int", "uint"):
        if kind == "uint" and arg == 64:
            return "decimal(20, 0)"
        return "long" if arg == 64 or (kind == "uint" and arg == 32) else "int"
    if kind == "decimal":
        if arg[0] > 38:
            raise ValueError(f"Iceberg decimals have at most 38 digits, not {tree[1]}")
        return f"decimal({arg[0]}, {arg[1]})"
    # time and uuid are their canonical text in the Parquet files (Delta has neither type)
    simple = {"float32": "float", "float64": "double", "bool": "boolean", "date": "date", "time": "string",
              "timestamp": "timestamp", "timestamptz": "timestamptz", "uuid": "string", "string": "string",
              "binary": "binary"}  # fmt: skip
    return simple[kind]


def iceberg_schema(columns: list, partition: list[str] | None = None) -> tuple[dict, int]:
    """(Iceberg schema, last column id): columns get ids 1..n, nested fields n+1 on. Partition
    columns are optional: the data files leave them out (Hive convention), and readers fill a
    missing optional field from the file's identity partition value (pyiceberg does so only for
    optional fields)."""
    part = set(partition or [])
    trees = [parse_label(c.type)[0] for c in columns]
    next_id = [len(columns) + 1]
    ids = [_assign_ids(t, next_id) for t in trees]
    fields = [
        {"id": i + 1, "name": c.name, "required": not c.nullable and c.name not in part, "type": _iceberg_type(t, d)}
        for i, (c, t, d) in enumerate(zip(columns, trees, ids, strict=True))
    ]
    return {"type": "struct", "schema-id": 0, "fields": fields}, next_id[0] - 1


PARTITION_KINDS = ("int", "uint", "decimal", "string", "bool", "date", "timestamp", "timestamptz")


def check_partition_columns(fmt: str, table: str, columns: list, names: list[str]) -> None:
    for n in names:
        c = next(c for c in columns if c.name == n)
        if _leaf_kind(c.type)[0] not in PARTITION_KINDS:
            raise ValueError(f"{table}.{n}: {fmt} partition columns must be integers, decimals, strings, "
                             f"booleans, dates or timestamps, not {c.type}")  # fmt: skip


def _partition_value(text: str | None, label: str) -> Any:
    """A partition value (canonical text) as Iceberg stores it in a manifest."""
    if text is None:
        return None
    kind, arg = _leaf_kind(label)
    if kind == "uint" and arg == 64:
        return _decimal_bytes(int(text))
    if kind in ("int", "uint"):
        return int(text)
    if kind == "decimal":
        return _decimal_bytes(int(Decimal(text).scaleb(arg[1])))
    if kind == "bool":
        return text == "true"
    if kind == "date":
        return (datetime.date.fromisoformat(text) - datetime.date(1970, 1, 1)).days
    if kind in ("timestamp", "timestamptz"):
        t = datetime.datetime.fromisoformat(text).replace(tzinfo=datetime.UTC)
        return int((t - datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)).total_seconds()) * 1_000_000
    return text


def _decimal_bytes(unscaled: int) -> bytes:
    n = max(1, (unscaled.bit_length() + 8) // 8)
    return unscaled.to_bytes(n, "big", signed=True)


def _avro_partition_type(label: str) -> Any:
    kind, arg = _leaf_kind(label)
    if kind == "uint" and arg == 64:
        return {"type": "bytes", "logicalType": "decimal", "precision": 20, "scale": 0}
    if kind in ("int", "uint"):
        return "long" if arg == 64 or (kind == "uint" and arg == 32) else "int"
    if kind == "decimal":
        return {"type": "bytes", "logicalType": "decimal", "precision": arg[0], "scale": arg[1]}
    if kind == "date":
        return {"type": "int", "logicalType": "date"}
    if kind in ("timestamp", "timestamptz"):
        return {"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": kind == "timestamptz"}
    return {"bool": "boolean"}.get(kind, "string")


def _sid(seed: Any, table: str, what: str) -> bytes:
    return hashlib.sha256(json.dumps(["wdg-table", str(seed), table, what]).encode()).digest()


def _iceberg_table(plan: Plan, t: TableOutput, root: str, folder: str) -> dict[str, bytes]:
    """Metadata files of one table, by path relative to the table folder."""
    pt = next(x for x in plan.tables if x.name == t.name)
    schema, last_id = iceberg_schema(pt.columns, t.partition_by)
    ids = {c.name: i + 1 for i, c in enumerate(pt.columns)}
    part = t.partition_by or []
    spec_fields = [
        {"name": n, "transform": "identity", "source-id": ids[n], "field-id": 1000 + i} for i, n in enumerate(part)
    ]
    snapshot = int.from_bytes(_sid(plan.seed, t.name, "snapshot")[:8], "big") & 0x7FFF_FFFF_FFFF_FFFF
    table_uuid = str(uuid.UUID(bytes=_sid(plan.seed, t.name, "uuid")[:16], version=4))
    types = {c.name: c.type for c in pt.columns}
    p_schema = {"type": "record", "name": "r102", "fields": [
        {"name": f["name"], "type": ["null", _avro_partition_type(types[f["name"]])], "default": None,
         "field-id": f["field-id"]} for f in spec_fields]}  # fmt: skip
    entry = {"type": "record", "name": "manifest_entry", "fields": [
        {"name": "status", "type": "int", "field-id": 0},
        {"name": "snapshot_id", "type": ["null", "long"], "default": None, "field-id": 1},
        {"name": "sequence_number", "type": ["null", "long"], "default": None, "field-id": 3},
        {"name": "file_sequence_number", "type": ["null", "long"], "default": None, "field-id": 4},
        {"name": "data_file", "field-id": 2, "type": {"type": "record", "name": "r2", "fields": [
            {"name": "content", "type": "int", "field-id": 134},
            {"name": "file_path", "type": "string", "field-id": 100},
            {"name": "file_format", "type": "string", "field-id": 101},
            {"name": "partition", "type": p_schema, "field-id": 102},
            {"name": "record_count", "type": "long", "field-id": 103},
            {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
            *[{"name": n, "type": ["null", _avro_map(k, v, vt)], "default": None, "field-id": fid}
              for n, fid, k, v, vt in _METRICS]]}}]}  # fmt: skip
    entries = [
        {"status": 1, "snapshot_id": snapshot, "sequence_number": 1, "file_sequence_number": 1,
         "data_file": {"content": 0, "file_path": f"{root}/{f.path[len(folder) + 1 :]}", "file_format": "PARQUET",
                       "partition": {n: _partition_value((f.partition or {}).get(n), types[n]) for n in part},
                       "record_count": f.rows, "file_size_in_bytes": f.bytes,
                       **_metrics(f.iceberg_stats or f.stats)}}
        for f in t.files
    ]  # fmt: skip
    manifest_name = f"metadata/{table_uuid}-m0.avro"
    meta_m = {"schema": json.dumps(schema), "schema-id": "0", "partition-spec": json.dumps(spec_fields),
              "partition-spec-id": "0", "format-version": "2", "content": "data"}  # fmt: skip
    manifest = avro_file(entry, entries, meta_m, _sid(plan.seed, t.name, "m0")[:16])
    rows = sum(f.rows for f in t.files)
    size = sum(f.bytes for f in t.files)
    mlist_schema = {"type": "record", "name": "manifest_file", "fields": [
        {"name": "manifest_path", "type": "string", "field-id": 500},
        {"name": "manifest_length", "type": "long", "field-id": 501},
        {"name": "partition_spec_id", "type": "int", "field-id": 502},
        {"name": "content", "type": "int", "field-id": 517},
        {"name": "sequence_number", "type": "long", "field-id": 515},
        {"name": "min_sequence_number", "type": "long", "field-id": 516},
        {"name": "added_snapshot_id", "type": "long", "field-id": 503},
        {"name": "added_files_count", "type": "int", "field-id": 504},
        {"name": "existing_files_count", "type": "int", "field-id": 505},
        {"name": "deleted_files_count", "type": "int", "field-id": 506},
        {"name": "added_rows_count", "type": "long", "field-id": 512},
        {"name": "existing_rows_count", "type": "long", "field-id": 513},
        {"name": "deleted_rows_count", "type": "long", "field-id": 514}]}  # fmt: skip
    mlist = avro_file(mlist_schema, [{
        "manifest_path": f"{root}/{manifest_name}", "manifest_length": len(manifest), "partition_spec_id": 0,
        "content": 0, "sequence_number": 1, "min_sequence_number": 1, "added_snapshot_id": snapshot,
        "added_files_count": len(t.files), "existing_files_count": 0, "deleted_files_count": 0,
        "added_rows_count": rows, "existing_rows_count": 0, "deleted_rows_count": 0}],
        {"snapshot-id": str(snapshot), "parent-snapshot-id": "null", "sequence-number": "1",
         "format-version": "2"}, _sid(plan.seed, t.name, "list")[:16])  # fmt: skip
    mlist_name = f"metadata/snap-{snapshot}-1-{table_uuid}.avro"
    summary = {"operation": "append", "added-data-files": str(len(t.files)), "added-records": str(rows),
               "added-files-size": str(size), "total-data-files": str(len(t.files)), "total-records": str(rows),
               "total-files-size": str(size), "total-delete-files": "0", "total-position-deletes": "0",
               "total-equality-deletes": "0"}  # fmt: skip
    meta = {
        "format-version": 2, "table-uuid": table_uuid, "location": root, "last-sequence-number": 1,
        "last-updated-ms": TIMESTAMP_MS, "last-column-id": last_id, "current-schema-id": 0, "schemas": [schema],
        "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": spec_fields}],
        "last-partition-id": 999 + len(spec_fields), "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"write.format.default": "parquet", "created-by": "workload-data-generator"},
        "current-snapshot-id": snapshot,
        "snapshots": [{"snapshot-id": snapshot, "sequence-number": 1, "timestamp-ms": TIMESTAMP_MS,
                       "summary": summary, "manifest-list": f"{root}/{mlist_name}", "schema-id": 0}],
        "snapshot-log": [{"snapshot-id": snapshot, "timestamp-ms": TIMESTAMP_MS}], "metadata-log": [],
        "refs": {"main": {"snapshot-id": snapshot, "type": "branch"}},
    }  # fmt: skip
    return {
        manifest_name: manifest,
        mlist_name: mlist,
        ICEBERG_METADATA: (json.dumps(meta, indent=2, sort_keys=True) + "\n").encode(),
        "metadata/version-hint.text": f"{ICEBERG_VERSION}".encode(),
    }


# Iceberg data_file metrics: (name, field id, key id, value id, value type), in the spec's order;
# the engine reports them per flat column as JSON keyed by field id (wdg-core stats::iceberg_stats)
_METRICS = [
    ("column_sizes", 108, 117, 118, "long"),
    ("value_counts", 109, 119, 120, "long"),
    ("null_value_counts", 110, 121, 122, "long"),
    ("nan_value_counts", 137, 138, 139, "long"),
    ("lower_bounds", 125, 126, 127, "bytes"),
    ("upper_bounds", 128, 129, 130, "bytes"),
]
_METRIC_KEYS = {"column_sizes": "size", "value_counts": "values", "null_value_counts": "nulls",
                "nan_value_counts": "nans", "lower_bounds": "lower", "upper_bounds": "upper"}  # fmt: skip


def _avro_map(k: int, v: int, vt: str) -> dict:
    """An Iceberg map<int, vt> in Avro: an array of key/value records (logicalType map)."""
    return {"type": "array", "logicalType": "map", "items": {"type": "record", "name": f"k{k}_v{v}", "fields": [
        {"name": "key", "type": "int", "field-id": k}, {"name": "value", "type": vt, "field-id": v}]}}  # fmt: skip


def _metrics(stats: str | None) -> dict[str, Any]:
    """The metrics fields of a data file from its engine statistics (None: no metrics)."""
    cols = json.loads(stats) if stats else {}
    out: dict[str, Any] = {}
    for name, *_ in _METRICS:
        key = _METRIC_KEYS[name]
        entries = []
        for fid, m in sorted(cols.items(), key=lambda kv: int(kv[0])):
            if key in m:
                val = m[key]
                entries.append({"key": int(fid), "value": bytes.fromhex(val) if isinstance(val, str) else val})
        out[name] = entries or None
    return out


def _in_table(f: ChunkFile) -> str:
    """A file's path inside its table folder."""
    return f.path.split("/", 1)[1]


# --- Delta -----------------------------------------------------------------------------------


def _delta_type(tree: tuple) -> Any:
    if tree[0] == "list":
        return {"type": "array", "elementType": _delta_type(tree[1]), "containsNull": True}
    if tree[0] == "map":
        return {"type": "map", "keyType": _delta_type(tree[1]), "valueType": _delta_type(tree[2]),
                "valueContainsNull": True}  # fmt: skip
    if tree[0] == "struct":
        return {"type": "struct", "fields": [{"name": n, "type": _delta_type(t), "nullable": True, "metadata": {}}
                                             for n, t in tree[1]]}  # fmt: skip
    kind, arg = _leaf_kind(tree[1])
    # the lake type mapping of the Parquet files: int32 or int64, uint64 as decimal(20,0)
    if kind in ("int", "uint"):
        if kind == "uint" and arg == 64:
            return "decimal(20,0)"
        return "long" if arg == 64 or (kind == "uint" and arg == 32) else "integer"
    if kind == "decimal":
        if arg[0] > 38:
            raise ValueError(f"Delta decimals have at most 38 digits, not {tree[1]}")
        return f"decimal({arg[0]},{arg[1]})"
    simple = {"float32": "float", "float64": "double", "bool": "boolean", "date": "date", "time": "string",
              "timestamp": "timestamp_ntz", "timestamptz": "timestamp", "uuid": "string", "string": "string",
              "binary": "binary"}  # fmt: skip
    return simple[kind]


def delta_schema(columns: list) -> dict:
    return {"type": "struct", "fields": [
        {"name": c.name, "type": _delta_type(parse_label(c.type)[0]), "nullable": c.nullable, "metadata": {}}
        for c in columns]}  # fmt: skip


def _delta_table(plan: Plan, t: TableOutput, version: str) -> dict[str, bytes]:
    pt = next(x for x in plan.tables if x.name == t.name)
    schema = delta_schema(pt.columns)
    ntz = "timestamp_ntz" in json.dumps(schema)
    protocol: dict[str, Any] = {"minReaderVersion": 1, "minWriterVersion": 2}
    if ntz:
        protocol = {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["timestampNtz"],
                    "writerFeatures": ["timestampNtz"]}  # fmt: skip
    part = t.partition_by or []
    lines: list[dict] = [
        {"commitInfo": {"timestamp": TIMESTAMP_MS, "operation": "WRITE",
                        "operationParameters": {"mode": "Overwrite", "partitionBy": json.dumps(part)},
                        "isBlindAppend": False, "engineInfo": f"workload-data-generator {version}"}},
        {"protocol": protocol},
        {"metaData": {"id": str(uuid.UUID(bytes=_sid(plan.seed, t.name, "uuid")[:16], version=4)),
                      "format": {"provider": "parquet", "options": {}}, "schemaString": json.dumps(schema),
                      "partitionColumns": part, "configuration": {}, "createdTime": TIMESTAMP_MS}},
    ]  # fmt: skip
    for f in t.files:
        pv = {n: (v if v != "" else None) for n, v in (f.partition or {}).items()}
        lines.append({"add": {"path": quote(_in_table(f), safe="/="), "partitionValues": pv, "size": f.bytes,
                              "modificationTime": TIMESTAMP_MS, "dataChange": True,
                              "stats": f.delta_stats or f.stats or json.dumps({"numRecords": f.rows})}})  # fmt: skip
    text = "".join(json.dumps(x, sort_keys=True, separators=(",", ":")) + "\n" for x in lines)
    return {DELTA_LOG: text.encode()}


def table_files(fmt: str, plan: Plan, m: GenerationManifest, base: str, version: str) -> dict[str, bytes]:
    """Metadata files of every table in the manifest, by path relative to the output folder; `base`
    is the folder's URI (Iceberg metadata holds absolute paths)."""
    out: dict[str, bytes] = {}
    for t in m.tables:
        if not t.files:
            continue
        folder = t.iceberg.folder if t.iceberg is not None else t.files[0].path.split("/", 1)[0]
        if fmt == "iceberg":
            files = _iceberg_table(plan, t, f"{base}/{folder}", folder)
        else:
            files = _delta_table(plan, t, version)
        out.update({f"{folder}/{k}": v for k, v in files.items()})
    return out


# --- Avro object container files (Iceberg manifests) -------------------------------------------


def _long(v: int) -> bytes:
    z = (v << 1) ^ (v >> 63)
    out = bytearray()
    while True:
        b = z & 0x7F
        z >>= 7
        if z:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _bytes(b: bytes) -> bytes:
    return _long(len(b)) + b


def _encode(schema: Any, v: Any) -> bytes:
    if isinstance(schema, list):  # union: null first
        if v is None:
            return _long(schema.index("null"))
        i = next(i for i, s in enumerate(schema) if s != "null")
        return _long(i) + _encode(schema[i], v)
    if isinstance(schema, dict):
        t = schema["type"]
        if t == "record":
            return b"".join(_encode(f["type"], v[f["name"]]) for f in schema["fields"])
        if t == "array":
            return (_long(len(v)) + b"".join(_encode(schema["items"], x) for x in v) if v else b"") + _long(0)
        return _encode(t, v)
    if schema in ("int", "long"):
        return _long(v)
    if schema == "string":
        return _bytes(v.encode())
    if schema == "bytes":
        return _bytes(v)
    if schema == "boolean":
        return b"\x01" if v else b"\x00"
    if schema == "double":
        return struct.pack("<d", v)
    if schema == "null":
        return b""
    raise ValueError(f"unsupported Avro type {schema}")


def avro_file(schema: dict, records: list[dict], meta: dict[str, str], sync: bytes) -> bytes:
    """An Avro object container file (codec null, one block) with a given sync marker."""
    header = {"avro.schema": json.dumps(schema).encode(), "avro.codec": b"null"}
    header.update({k: v.encode() for k, v in meta.items()})
    out = bytearray(b"Obj\x01")
    out += _long(len(header)) + b"".join(_bytes(k.encode()) + _bytes(v) for k, v in header.items()) + _long(0)
    out += sync
    if records:
        block = b"".join(_encode(schema, r) for r in records)
        out += _long(len(records)) + _long(len(block)) + block + sync
    return bytes(out)
