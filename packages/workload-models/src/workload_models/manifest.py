"""The generation manifest: what a generator wrote for a plan (manifest.json in the output folder).

Deterministic: the same plan and selection of tables give the same manifest, whatever the thread
count or machine. No times, hosts or absolute paths.
"""

from __future__ import annotations

import json
import re
from typing import Literal

from pydantic import Field, field_validator

from .plan import Int, Model

MANIFEST_FORMAT_NAME = "workload-data-generator.manifest"
MANIFEST_FORMAT_MAJOR = 1
# 1.1: plan_sha256; 1.2: shard; 1.3: partition_by, sort_by, partition; 1.4: parquet; 1.5: arrow, avro;
# 1.6: location; 1.7: table_format, rows; 1.8: stats; 1.9: iceberg (table), iceberg_catalog;
# 1.10: metadata_files; 1.11: iceberg_stats, delta_stats, table_formats (table formats added over
# Parquet files written once, in one type mapping for every reader)
MANIFEST_FORMAT_MINOR = 11
MANIFEST_FORMAT = f"{MANIFEST_FORMAT_NAME}/{MANIFEST_FORMAT_MAJOR}.{MANIFEST_FORMAT_MINOR}"


class ManifestFormatError(ValueError):
    """manifest.json of a format this reader does not know."""


class ChunkFile(Model):
    chunk: Int
    start_row: Int  # first row of the chunk
    end_row: Int  # one past its last row
    path: str  # relative to the output folder, '/'-separated
    bytes: Int
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    # partitioned tables: the file's value of each partition column (canonical text; None for the
    # default partition, which holds nulls and empty strings); those columns are not in the file
    partition: dict[str, str | None] | None = None
    rows: Int | None = None  # rows in the file (set for Parquet, whose table metadata needs them)
    # before 1.11, table-format data files: the statistics of that one format (see below)
    stats: str | None = None
    # Parquet files: the Iceberg manifest entry's metrics (JSON keyed by field id: size, values,
    # nulls, nans, lower/upper as hex) and the Delta add action's statistics (JSON)
    iceberg_stats: str | None = None
    delta_stats: str | None = None


class MetadataFile(Model):
    """A file of a table format written with the data: Iceberg metadata, manifest lists and
    manifests, the catalog file, or a Delta log, with its size and SHA-256."""

    path: str  # relative to the output folder, '/'-separated
    bytes: Int
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class IcebergTable(Model):
    """Where an Iceberg table is: its namespace and name in the catalog, and its folder (relative to
    the output folder): from 1.11 the table's own folder, data files as plain Parquet output places
    them and metadata under <folder>/metadata/ (before 1.11: <namespace>/<table>, data under data/)."""

    namespace: list[str]
    name: str
    folder: str


class IcebergCatalog(Model):
    """An Iceberg catalog written with the tables: a SQLite file with the tables of Iceberg's JDBC
    catalog (schema V1), which pyiceberg's SqlCatalog also reads."""

    type: Literal["sqlite"]
    file: str  # relative to the output folder
    name: str  # the catalog_name its rows carry; a reader's catalog must have this name


class TableOutput(Model):
    name: str
    rows: Int
    planned_bytes: Int
    bytes: Int
    files: list[ChunkFile]
    partition_by: list[str] | None = None  # Hive-style folders <column>=<value>/
    sort_by: list[str] | None = None  # row order inside each file (nulls first), then row number
    iceberg: IcebergTable | None = None  # set when table_format is "iceberg"


class ParquetOutput(Model):
    """How Parquet files were written (data_format "parquet")."""

    compression: Literal["zstd", "snappy", "none"]
    compression_level: Int | None = None  # zstd only
    row_group_rows: Int  # rows per row group, at most
    created_by: str  # the files' created_by: engine and version


class BatchOutput(Model):
    """How Arrow IPC (data_format "arrow") or Avro (data_format "avro") files were written."""

    compression: Literal["none", "zstd", "lz4", "deflate", "snappy"]
    batch_rows: Int  # rows per Arrow record batch or Avro block, at most


class Shard(Model):
    """The part of the chunks one process wrote: chunk i of the plan (counting every chunk of every
    table in plan order) belongs to shard i mod count."""

    index: Int  # 0 <= index < count
    count: Int


class GenerationManifest(Model):
    manifest_format: str
    engine_version: str
    plan_format: str
    config_fingerprint: str
    seed: str
    data_format: Literal["csv", "parquet", "arrow", "avro"]
    # TableOutput.planned_bytes stays in canonical CSV bytes whatever the format (the size target);
    # bytes are what was written in data_format
    tables: list[TableOutput]
    # SHA-256 of the canonical plan.json text the data was generated from
    plan_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    # set in a shard's manifest (manifest.shard-<index>-of-<count>.json); merged manifests have none
    shard: Shard | None = None
    parquet: ParquetOutput | None = None  # set when data_format is "parquet"
    arrow: BatchOutput | None = None  # set when data_format is "arrow"
    avro: BatchOutput | None = None  # set when data_format is "avro"
    # object-store output: the folder's URL without credentials, query or fragment; None on local disk
    location: str | None = None
    # before 1.11: Parquet output that is also an Iceberg or Delta table
    table_format: Literal["iceberg", "delta"] | None = None
    # from 1.11: the table formats whose metadata was added over the Parquet files, sorted
    # (docs/design/table-formats.md); shard manifests list the formats merge_shards will add
    table_formats: list[Literal["iceberg", "delta"]] | None = None
    # the catalog file written with Iceberg tables; None when none was asked for
    iceberg_catalog: IcebergCatalog | None = None
    # every table-format file (table metadata, then the catalog file), sorted by path; set with
    # table formats on a manifest.json (shard manifests have none: merge_shards writes the metadata)
    metadata_files: list[MetadataFile] | None = None

    def formats(self) -> list[str]:
        """The table formats of this output, sorted (from table_formats, or the one table_format of a
        manifest before 1.11)."""
        if self.table_formats:
            return sorted(self.table_formats)
        return [self.table_format] if self.table_format is not None else []

    @field_validator("manifest_format")
    @classmethod
    def _format(cls, v: str) -> str:
        check_manifest_format(v)
        return v


def check_manifest_format(v: str) -> None:
    m = re.fullmatch(re.escape(MANIFEST_FORMAT_NAME) + r"/([0-9]+)\.([0-9]+)", v)
    if not m:
        raise ManifestFormatError(f"not a manifest format: {v!r}")
    major, minor = int(m.group(1)), int(m.group(2))
    if major != MANIFEST_FORMAT_MAJOR or minor > MANIFEST_FORMAT_MINOR:
        raise ManifestFormatError(f"manifest format {v} is not readable here ({MANIFEST_FORMAT})")


def dump_manifest(m: GenerationManifest) -> str:
    return json.dumps(m.model_dump(mode="json", exclude_unset=True), indent=1, ensure_ascii=False) + "\n"


def load_manifest(text: str | bytes) -> GenerationManifest:
    data = json.loads(text)
    if isinstance(data, dict) and isinstance(data.get("manifest_format"), str):
        check_manifest_format(data["manifest_format"])
    return GenerationManifest.model_validate_json(text)
