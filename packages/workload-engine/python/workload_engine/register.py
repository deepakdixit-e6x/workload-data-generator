"""Statements and requests that register generated Iceberg or Delta tables in a catalog the customer
already runs: SQL for Spark, Trino, Snowflake and Databricks (Unity Catalog), and API requests for
the AWS Glue Data Catalog and Iceberg REST catalogs. They are returned for the user to review and
run; nothing here connects to an engine or a catalog, and no credentials are involved. Identifiers
are quoted per dialect and values are string literals, both rendered with sqlglot. Iceberg metadata
holds absolute paths, so the statements name the location the tables were generated at; register
them there (or generate into the final location)."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import quote

from sqlglot import exp

from workload_models.manifest import GenerationManifest, load_manifest

from . import tables

ENGINES = {"iceberg": ("spark", "trino", "snowflake"), "delta": ("spark", "trino", "databricks")}
_DIALECT = {"spark": "spark", "trino": "trino", "snowflake": "snowflake", "databricks": "databricks"}
TARGETS = {"iceberg": ("glue", "rest"), "delta": ("glue",)}
# Databricks documents no way to register an existing Iceberg metadata file in Unity Catalog: a
# LOCATION on CREATE TABLE for a managed Iceberg table is ignored, and outside Iceberg tables are read
# through catalog federation (Glue, Hive metastore, Snowflake), so register them there instead.
UNITY_ICEBERG = (
    "Unity Catalog cannot register an existing Iceberg table: register it in Glue, a Hive metastore or "
    "Snowflake and read it from Databricks through catalog federation, or generate Delta tables"
)
_GLUE_NAME = re.compile(r"^[a-z0-9_]{1,252}$")  # Iceberg's GlueCatalog name rule (Glue lowercases names)


def _ident(name: str, dialect: str) -> str:
    return exp.to_identifier(name, quoted=True).sql(dialect=dialect)


def _string(value: str, dialect: str) -> str:
    return exp.Literal.string(value).sql(dialect=dialect)


def _qualified(parts: list[str], dialect: str) -> str:
    return ".".join(_ident(p, dialect) for p in parts)


def _load(output, location: str | None) -> tuple[GenerationManifest, str]:
    """The manifest and the base URI of the output folder."""
    if isinstance(output, GenerationManifest):
        base = location or output.location
        if base is None:
            raise ValueError("a manifest of local output has no location: pass the output folder or location=")
        return output, base.rstrip("/")
    from . import _folder, is_object_url

    text = _folder(output).read_text("manifest.json")
    if text is None:
        raise ValueError(f"{output} has no manifest.json")
    m = load_manifest(text)
    if location is not None:
        base = location
    elif m.location is not None:
        base = m.location
    elif is_object_url(output):
        base = str(output)
    else:
        base = Path(output).resolve().as_uri()
    return m, base.rstrip("/")


def _schema(namespace: list[str], schema_map: Mapping[str, str] | None, engine: str) -> list[str]:
    key = ".".join(namespace)
    if schema_map and key in schema_map:
        target = schema_map[key].split(".")
    else:
        target = list(namespace)
    most = {"spark": None, "trino": 1, "snowflake": 2, "databricks": 1, "glue": 1, "rest": None}[engine]
    if most is not None and len(target) > most:
        raise ValueError(
            f"namespace {key} has {len(target)} levels; {engine} takes at most {most}: map it with schema_map"
        )
    return target


def register_statements(
    output: str | os.PathLike | GenerationManifest,
    engine: str,
    *,
    catalog: str | None = None,
    schema_map: Mapping[str, str] | None = None,
    location: str | None = None,
    external_volume: str | None = None,
    catalog_integration: str | None = None,
    volume_location: str | None = None,
    create_schemas: bool = True,
    table_format: str | None = None,
) -> list[str]:
    """Statements that register every table of generated Iceberg or Delta output in an existing
    catalog of `engine`, schemas first: "spark" or "trino"; for Iceberg also "snowflake", for Delta
    also "databricks" (Unity Catalog external tables: `catalog` is the Unity catalog, the output must
    be on cloud storage covered by an external location). Iceberg cannot be registered in Unity
    Catalog (see UNITY_ICEBERG); Glue and Iceberg REST catalogs take API requests: register_requests.

    `output`: the output folder or object-store URL (its manifest.json is read), or its manifest
    (then `location`, or the manifest's own, is the folder's URL). `catalog`: the engine's catalog
    to register in (needed for Spark and Trino Iceberg and Trino Delta; optional for Spark Delta).
    `schema_map`: target schema per namespace ("shop.sales" -> "analytics"); by default the
    namespace itself (Trino takes one level, Snowflake two: database.schema). Snowflake needs
    `external_volume` and `catalog_integration` (an object-store catalog integration), and
    `volume_location`, the external volume's base URL (default: the output folder), which every
    metadata file must be under. `create_schemas=False` leaves out CREATE SCHEMA statements.
    `table_format`: "iceberg" or "delta", needed when the output is both."""
    m, base = _load(output, location)
    fmt = _format(m, table_format)
    if engine == "databricks" and fmt == "iceberg":
        raise ValueError(UNITY_ICEBERG)
    if engine in ("glue", "rest"):
        raise ValueError(f"{engine} takes API requests, not SQL: use register_requests")
    if engine == "databricks" and not re.match(r"^(s3a?|gs|abfss?|wasbs?)://", base):
        raise ValueError(f"Unity Catalog external tables need a cloud storage location, not {base}")
    if engine not in ENGINES[fmt]:
        raise ValueError(f"{fmt} tables can be registered for {', '.join(ENGINES[fmt])}, not {engine!r}")
    d = _DIALECT[engine]
    if engine == "snowflake" and not (external_volume and catalog_integration):
        raise ValueError("snowflake needs external_volume and catalog_integration")
    if catalog is None and not (engine == "spark" and fmt == "delta") and engine != "snowflake":
        raise ValueError(f"{engine} needs the catalog to register the tables in")
    prefix = [catalog] if catalog else []
    entries = _entries(m, base, schema_map, engine, fmt)
    out = []
    if create_schemas:
        for schema in sorted({tuple(e[0]) for e in entries}):
            kind = "NAMESPACE" if engine == "spark" else "SCHEMA"
            out.append(f"CREATE {kind} IF NOT EXISTS {_qualified([*prefix, *schema], d)}")
    for schema, name, root in entries:
        meta = f"{root}/{tables.ICEBERG_METADATA}"
        if fmt == "iceberg" and engine == "spark":
            target = _qualified([*schema, name], d)
            out.append(
                f"CALL {_ident(catalog, d)}.system.register_table(table => {_string(target, d)}, "
                f"metadata_file => {_string(meta, d)})"
            )
        elif engine == "trino":
            if len(schema) != 1:
                raise ValueError(f"trino takes one schema level, not {'.'.join(schema)}")
            args = [f"schema_name => {_string(schema[0], d)}", f"table_name => {_string(name, d)}"]
            args.append(f"table_location => {_string(root, d)}")
            if fmt == "iceberg":
                args.append(f"metadata_file_name => {_string(tables.ICEBERG_METADATA.split('/')[-1], d)}")
            out.append(f"CALL {_ident(catalog, d)}.system.register_table({', '.join(args)})")
        elif engine == "snowflake":
            vol = (volume_location or base).rstrip("/") + "/"
            if not meta.startswith(vol):
                raise ValueError(f"{meta} is not under the external volume location {vol}")
            out.append(
                f"CREATE ICEBERG TABLE {_qualified([*schema, name], d)} "
                f"EXTERNAL_VOLUME = {_string(external_volume, d)} CATALOG = {_string(catalog_integration, d)} "
                f"METADATA_FILE_PATH = {_string(meta[len(vol) :], d)}"
            )
        else:  # Spark or Databricks, Delta
            out.append(
                f"CREATE TABLE IF NOT EXISTS {_qualified([*prefix, *schema, name], d)} USING DELTA "
                f"LOCATION {_string(root, d)}"
            )
    return out


def _format(m: GenerationManifest, table_format: str | None) -> str:
    """The table format to register: `table_format`, or the output's only one."""
    formats = m.formats()
    if not formats:
        raise ValueError("the output holds no Iceberg or Delta tables")
    if table_format is None:
        if len(formats) > 1:
            raise ValueError(f"the output is {' and '.join(formats)} tables: pass table_format")
        return formats[0]
    if table_format not in formats:
        raise ValueError(f"the output holds no {table_format} tables (it has {', '.join(formats)})")
    return table_format


def _entries(m: GenerationManifest, base: str, schema_map, engine: str, fmt: str) -> list[tuple[list[str], str, str]]:
    """(target schema levels, table name, table root URL) per table, sorted."""
    entries = []
    for t in m.tables:
        if fmt == "iceberg":
            ns, name, folder = list(t.iceberg.namespace), t.iceberg.name, t.iceberg.folder
        else:
            ns, name, folder = ["default"], t.name, t.files[0].path.split("/", 1)[0] if t.files else t.name
        entries.append((_schema(ns, schema_map, engine), name, f"{base}/{folder}"))
    return sorted(entries, key=lambda e: (e[0], e[1]))


def register_requests(
    output: str | os.PathLike | GenerationManifest,
    target: str,
    *,
    schema_map: Mapping[str, str] | None = None,
    location: str | None = None,
    prefix: str | None = None,
    catalog_id: str | None = None,
    create_namespaces: bool = True,
    table_format: str | None = None,
) -> list[dict]:
    """API requests that register every generated table in a catalog service, namespaces first.
    Returned as plain dicts for the user to send; nothing is sent from here.

    - "glue" (AWS Glue Data Catalog, Iceberg or Delta): {"operation": "create_database" |
      "create_table", "request": {...}}, ready for `getattr(boto3.client("glue"), op)(**request)`.
      Iceberg tables follow Iceberg's GlueCatalog (`table_type=ICEBERG`, `metadata_location`), Delta
      tables Athena's native Delta tables (`table_type=DELTA`, columns read from the Delta log).
      Glue takes one namespace level, and lowercase names of letters, digits and `_`. `catalog_id`
      (the account id) is optional.
    - "rest" (Iceberg REST catalog, Iceberg only): {"method": "POST", "path": ..., "body": {...}}
      per the Iceberg REST OpenAPI spec: create namespace, then `.../namespaces/{ns}/register` with
      the table's metadata location. Multi-level namespaces are joined with the unit separator
      (%1F) in paths. `prefix` is the catalog's prefix from its /v1/config, if it has one.

    `output`, `schema_map`, `location` and `table_format` are as for register_statements."""
    m, base = _load(output, location)
    fmt = _format(m, table_format)
    if target not in TARGETS[fmt]:
        raise ValueError(f"{fmt} tables can be registered through {', '.join(TARGETS[fmt])}, not {target!r}")
    entries = _entries(m, base, schema_map, target, fmt)
    out: list[dict] = []
    if target == "glue":
        account = {"CatalogId": catalog_id} if catalog_id else {}
        for schema, name, _ in entries:
            for n in (schema[0], name):
                if not _GLUE_NAME.match(n):
                    raise ValueError(f"Glue names are lowercase letters, digits and _: {n!r} (map it with schema_map)")
        if create_namespaces:
            for db in sorted({e[0][0] for e in entries}):
                out.append({"operation": "create_database", "request": {**account, "DatabaseInput": {"Name": db}}})
        for schema, name, root in entries:
            if fmt == "iceberg":
                params = {"table_type": "ICEBERG", "metadata_location": f"{root}/{tables.ICEBERG_METADATA}"}
            else:
                params = {"table_type": "DELTA"}
            table = {
                "Name": name,
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"EXTERNAL": "TRUE", **params},
                "StorageDescriptor": {"Location": root},
            }
            out.append(
                {"operation": "create_table", "request": {**account, "DatabaseName": schema[0], "TableInput": table}}
            )
        return out
    root_path = "/v1/" + (quote(prefix.strip("/"), safe="/") + "/" if prefix else "")
    if create_namespaces:
        for schema in sorted({tuple(e[0]) for e in entries}):
            out.append(
                {
                    "method": "POST",
                    "path": root_path + "namespaces",
                    "body": {"namespace": list(schema), "properties": {}},
                }
            )
    for schema, name, root in entries:
        ns = "%1F".join(quote(level, safe="") for level in schema)
        out.append(
            {
                "method": "POST",
                "path": f"{root_path}namespaces/{ns}/register",
                "body": {"name": name, "metadata-location": f"{root}/{tables.ICEBERG_METADATA}"},
            }
        )
    return out
