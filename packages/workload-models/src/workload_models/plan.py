"""The plan contract: plan.json, written by the planner and read by the generators.

Everything a generator needs to make the data is here; `docs/design/generator-semantics.md`
defines what each field means for the generated values, bit for bit.

JSON conventions (rules of every contract in this package):
- exact numbers (weights, fractions, decimal bounds, sizes in bytes as fractions) are `"p/q"`
  strings, or `"n"` for whole numbers: `Exact`;
- integers are JSON numbers, except outside +-2^53, where they are decimal strings: `Int`;
- dates are `YYYY-MM-DD`, timestamps `YYYY-MM-DD HH:MM:SS`, times `HH:MM:SS`.

Version: `workload-data-generator.plan/<major>.<minor>`. A reader refuses another major, and a
newer minor than it knows (its fields would be unknown here: every model forbids extra fields).
"""

from __future__ import annotations

import json
import re
from fractions import Fraction
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    PlainSerializer,
    StrictBool,
    StrictInt,
    ValidationInfo,
    WithJsonSchema,
    field_validator,
    model_validator,
)

PLAN_FORMAT_NAME = "workload-data-generator.plan"
PLAN_FORMAT_MAJOR = 1
PLAN_FORMAT_MINOR = 5  # 1.1: nested generators (list, map, struct); 1.2: result-size targets;
# 1.3: mixtures inside nested values (workload literals of filters on fields, elements, map entries);
# 1.4: skewed foreign keys (foreign_key distribution "tiers"), relationships[].fan_out;
# 1.5: mixture by_tier (a parent column's literal weights per tier of a skewed foreign key)
PLAN_FORMAT = f"{PLAN_FORMAT_NAME}/{PLAN_FORMAT_MAJOR}.{PLAN_FORMAT_MINOR}"

JSON_INT_LIMIT = 2**53  # integers with a larger magnitude are written as strings

_FRAC = re.compile(r"^-?(0|[1-9][0-9]*)(/[1-9][0-9]*)?$")
_INT = re.compile(r"^-?(0|[1-9][0-9]*)$")
_DATE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
_TIMESTAMP = r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$"
_TIME = r"^[0-9]{2}:[0-9]{2}:[0-9]{2}$"


class PlanFormatError(ValueError):
    """plan.json of a format this reader does not know."""


# ---- number types -------------------------------------------------------------------------------
def _exact(v: Any) -> Fraction:
    if isinstance(v, Fraction):
        return v
    if isinstance(v, int) and not isinstance(v, bool):
        return Fraction(v)
    if isinstance(v, str) and _FRAC.match(v):
        f = Fraction(v)
        if v != json_exact(f):
            raise ValueError(f"exact number {v!r} is not in lowest terms")
        return f
    raise ValueError(f"expected an exact number as a 'p/q' string, got {v!r}")


def json_exact(f: Fraction | int) -> str:
    f = Fraction(f)
    return str(f.numerator) if f.denominator == 1 else f"{f.numerator}/{f.denominator}"


def _int(v: Any, info: ValidationInfo) -> int:
    if isinstance(v, bool):
        raise ValueError("expected an integer, got a boolean")
    if isinstance(v, int):
        if info.mode == "json" and abs(v) > JSON_INT_LIMIT:
            raise ValueError(f"integer {v} exceeds 2^53: plan.json writes it as a string")
        return v
    if isinstance(v, str) and _INT.match(v):
        n = int(v)
        if abs(n) <= JSON_INT_LIMIT:
            raise ValueError(f"integer {v!r} must be a JSON number: strings are for magnitudes above 2^53")
        return n
    raise ValueError(f"expected an integer, got {v!r}")


def json_int(n: int) -> int | str:
    return n if abs(n) <= JSON_INT_LIMIT else str(n)


Exact = Annotated[
    Fraction,
    BeforeValidator(_exact),
    PlainSerializer(json_exact, return_type=str),
    WithJsonSchema({"type": "string", "pattern": _FRAC.pattern, "description": "exact number p/q"}),
]
Int = Annotated[
    int,
    BeforeValidator(_int),
    PlainSerializer(json_int),
    WithJsonSchema(
        {
            "anyOf": [{"type": "integer"}, {"type": "string", "pattern": _INT.pattern}],
            "description": "integer; a decimal string when its magnitude exceeds 2^53",
        }
    ),
]


def _scalar(v: Any) -> Any:
    if isinstance(v, int) and not isinstance(v, bool) and abs(v) > JSON_INT_LIMIT:
        raise ValueError(f"integer {v} exceeds 2^53: write it as a string")
    return v


# A value of a column as plan.json writes it: a JSON integer for integer columns (a decimal string
# beyond 2^53), else its canonical text without CSV quoting (see generator-semantics.md).
Scalar = Annotated[StrictInt | str, BeforeValidator(_scalar)]
DateText = Annotated[str, Field(pattern=_DATE)]
TimestampText = Annotated[str, Field(pattern=_TIMESTAMP)]
TimeText = Annotated[str, Field(pattern=_TIME)]


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


def _check_range(lo: Any, hi: Any, distinct: int | None) -> None:
    if lo > hi:
        raise ValueError("min must not exceed max")
    if distinct is not None and distinct < 1:
        raise ValueError("distinct must be at least 1")


# ---- generators ---------------------------------------------------------------------------------
class _Gen(Model):
    """A column generator. `domain_group` (on any kind): the column is joined by value with the
    other columns of that group in `domain_groups`; their domains are the same."""


class KeyInt(_Gen):
    kind: Literal["key_int"]
    literals: list[Int]
    domain_group: Int | None = None


class KeyString(_Gen):
    kind: Literal["key_string"]
    width: Int
    format: str
    literals: list[str]
    domain_group: Int | None = None


class KeyUuid(_Gen):
    kind: Literal["key_uuid"]
    domain_group: Int | None = None


class KeyFromParent(_Gen):
    kind: Literal["key_from_parent"]
    relationship: str
    parent: str
    parent_column: str
    note: str
    domain_group: Int | None = None


class KeyUnsupported(_Gen):
    kind: Literal["key_unsupported"]
    type: str
    domain_group: Int | None = None


class CompositeKeyComponent(_Gen):
    kind: Literal["composite_key_component"]
    position: Int
    relationship: str | None = None
    parent: str | None = None
    parent_column: str | None = None
    domain_group: Int | None = None


class FkTier(Model):
    parents: Exact  # share of the parent rows in this tier (by hot rank)
    share: Exact  # share of the child rows that pick a parent in this tier

    @field_validator("parents", "share")
    @classmethod
    def _unit(cls, v: Fraction) -> Fraction:
        if not 0 <= v <= 1:
            raise ValueError("tier parents and share must be between 0 and 1")
        return v


class FkTiers(Model):
    """Skewed parent choice (generator-semantics.md 4.2): parents ranked by a seeded permutation,
    cut into tiers; a child picks a tier by its share, then a parent uniformly in the tier."""

    kind: Literal["tiers"]
    tiers: list[FkTier]

    @model_validator(mode="after")
    def _sums(self) -> FkTiers:
        if not self.tiers:
            raise ValueError("tiers must not be empty")
        if sum(t.parents for t in self.tiers) != 1 or sum(t.share for t in self.tiers) != 1:
            raise ValueError("tier parents and shares must each sum to 1")
        if any(t.parents == 0 for t in self.tiers):
            raise ValueError("a tier must hold some parents")
        return self


class ForeignKey(_Gen):
    kind: Literal["foreign_key"]
    relationship: str
    parent: str
    parent_column: str
    component: Int
    distribution: Literal["uniform"] | FkTiers
    orphan_rate: Exact
    domain_group: Int | None = None

    @field_validator("orphan_rate")
    @classmethod
    def _no_orphans(cls, v: Fraction) -> Fraction:
        if v != 0:
            raise ValueError("orphan_rate other than 0 is not supported in this format")
        return v


class CalendarSequence(_Gen):
    kind: Literal["calendar_sequence"]
    start: DateText
    end: DateText
    step: Literal["1 day"]
    domain_group: Int | None = None


CalendarPartName = Literal["year", "month", "day", "quarter", "day_of_week", "month_seq", "quarter_seq", "week_seq"]


class CalendarPart(_Gen):
    kind: Literal["calendar_part"]
    source: str
    part: CalendarPartName
    domain_group: Int | None = None


class UniformInt(_Gen):
    kind: Literal["uniform_int"]
    min: Int
    max: Int
    distinct: Int | None = None
    domain_group: Int | None = None

    @model_validator(mode="after")
    def _range(self) -> UniformInt:
        _check_range(self.min, self.max, self.distinct)
        return self


class UniformDecimal(_Gen):
    kind: Literal["uniform_decimal"]
    min: Exact
    max: Exact
    scale: Int
    distinct: Int | None = None
    domain_group: Int | None = None

    @model_validator(mode="after")
    def _range(self) -> UniformDecimal:
        _check_range(self.min, self.max, self.distinct)
        unit = Fraction(1, 10**self.scale)
        if self.min % unit or self.max % unit:
            raise ValueError("uniform_decimal min and max must be multiples of 10^-scale")
        return self


class UniformFloat(_Gen):
    kind: Literal["uniform_float"]
    min: Int
    max: Int
    domain_group: Int | None = None

    @model_validator(mode="after")
    def _range(self) -> UniformFloat:
        _check_range(self.min, self.max, None)
        return self


class UniformDate(_Gen):
    kind: Literal["uniform_date"]
    min: DateText
    max: DateText
    distinct: Int | None = None
    domain_group: Int | None = None


class UniformTimestamp(_Gen):
    kind: Literal["uniform_timestamp"]
    min: TimestampText
    max: TimestampText
    unit: Literal["second"]
    distinct: Int | None = None
    domain_group: Int | None = None


class UniformTime(_Gen):
    kind: Literal["uniform_time"]
    min: TimeText
    max: TimeText
    domain_group: Int | None = None


class Bool(_Gen):
    kind: Literal["bool"]
    p_true: Exact
    domain_group: Int | None = None


class Length(Model):
    min: Int
    max: Int

    @model_validator(mode="after")
    def _range(self) -> Length:
        if not 0 <= self.min <= self.max:
            raise ValueError("length needs 0 <= min <= max")
        return self


class String(_Gen):
    kind: Literal["string"]
    length: Length
    alphabet: Literal["alnum"]
    semantic: str | None = None  # what a name rule took the column for; does not change values
    distinct: Int | None = None
    domain_group: Int | None = None
    pool: Literal["domain_group"] | None = None


class Binary(_Gen):
    kind: Literal["binary"]
    length: Length
    domain_group: Int | None = None


class Uuid(_Gen):
    kind: Literal["uuid"]
    domain_group: Int | None = None


class DefaultComplex(_Gen):
    """Plan format 1.0: a fixed `[]` or `{}` for a nested column. Planners of 1.1 write `list`,
    `map` and `struct` instead; generators still read it."""

    kind: Literal["default_complex"]
    type: str
    list_length: list[Int]
    domain_group: Int | None = None


# ---- nested values (plan format 1.1) --------------------------------------------------------------
def _unit_fraction(v: Fraction) -> Fraction:
    if not 0 <= v <= 1:
        raise ValueError("null_fraction must be in [0, 1]")
    return v


def _node_generator(g: Any) -> Any:
    if getattr(g, "kind", None) == "mixture" and g.background.kind == "default_complex":
        raise ValueError("a mixture inside a nested value needs a value background, not default_complex")
    if getattr(g, "kind", None) == "mixture" and g.by_tier is not None:
        raise ValueError("a mixture inside a nested value cannot have by_tier")
    return g


class Node(Model):
    """A value inside a nested value: a list element, a map key or value. `type` is its type label;
    `null_fraction` its chance of being null (0 for map keys)."""

    type: str
    null_fraction: Exact
    generator: NodeGenerator

    @field_validator("null_fraction")
    @classmethod
    def _fraction(cls, v: Fraction) -> Fraction:
        return _unit_fraction(v)

    @field_validator("generator")
    @classmethod
    def _generator(cls, v: Any) -> Any:
        return _node_generator(v)


class StructField(Model):
    """A struct field: a node with a name."""

    name: str
    type: str
    null_fraction: Exact
    generator: NodeGenerator

    @field_validator("null_fraction")
    @classmethod
    def _fraction(cls, v: Fraction) -> Fraction:
        return _unit_fraction(v)

    @field_validator("generator")
    @classmethod
    def _generator(cls, v: Any) -> Any:
        return _node_generator(v)


class ListGen(_Gen):
    """A list of `length.min .. length.max` elements, each made by `element`."""

    kind: Literal["list"]
    length: Length
    element: Node
    domain_group: Int | None = None


class MapGen(_Gen):
    """A map of up to `length.max` entries: an entry whose key equals an earlier entry's is left out."""

    kind: Literal["map"]
    length: Length
    key: Node
    value: Node
    domain_group: Int | None = None

    @field_validator("key")
    @classmethod
    def _key_not_null(cls, v: Node) -> Node:
        if v.null_fraction != 0:
            raise ValueError("map keys are never null: key.null_fraction must be 0")
        return v


class StructGen(_Gen):
    """A struct: every field, in declaration order."""

    kind: Literal["struct"]
    fields: list[StructField]
    domain_group: Int | None = None

    @field_validator("fields")
    @classmethod
    def _names(cls, v: list[StructField]) -> list[StructField]:
        if not v or len({f.name for f in v}) != len(v):
            raise ValueError("a struct needs at least one field, and distinct field names")
        return v


Background = Annotated[
    UniformInt
    | UniformDecimal
    | UniformFloat
    | UniformDate
    | UniformTimestamp
    | UniformTime
    | Bool
    | String
    | Binary
    | Uuid
    | DefaultComplex,
    Field(discriminator="kind"),
]


class ValueEntry(Model):
    value: Scalar
    weight: Exact


class PatternEntry(Model):
    pattern: str  # SQL LIKE pattern: % and _ are filled from the background
    weight: Exact


class ByTier(Model):
    """Literal weights per tier of a skewed foreign key that references this table
    (generator-semantics.md 4.6): a parent row's tier (by its hot rank under `relationship` of
    child table `table`) picks the row of `weights` used instead of the entries' weights."""

    table: str  # the child table of the relationship
    relationship: str
    weights: list[list[Exact]]  # per tier of the relationship's distribution: one weight per entry

    @field_validator("weights")
    @classmethod
    def _rows(cls, v: list[list[Fraction]]) -> list[list[Fraction]]:
        for row in v:
            if any(w < 0 for w in row) or sum(row, Fraction(0)) > 1:
                raise ValueError("by_tier weights must be non-negative and sum to at most 1 per tier")
        return v


class Mixture(_Gen):
    kind: Literal["mixture"]
    entries: list[ValueEntry | PatternEntry]
    background: Background
    domain_group: Int | None = None
    by_tier: ByTier | None = None  # plan format 1.5

    @field_validator("entries")
    @classmethod
    def _weights(cls, v: list[ValueEntry | PatternEntry]) -> list[ValueEntry | PatternEntry]:
        if any(e.weight < 0 for e in v) or sum((e.weight for e in v), Fraction(0)) > 1:
            raise ValueError("mixture weights must be non-negative and sum to at most 1")
        return v


NodeGenerator = Annotated[
    UniformInt
    | UniformDecimal
    | UniformFloat
    | UniformDate
    | UniformTimestamp
    | UniformTime
    | Bool
    | String
    | Binary
    | Uuid
    | Mixture
    | ListGen
    | MapGen
    | StructGen,
    Field(discriminator="kind"),
]


Generator = Annotated[
    KeyInt
    | KeyString
    | KeyUuid
    | KeyFromParent
    | KeyUnsupported
    | CompositeKeyComponent
    | ForeignKey
    | CalendarSequence
    | CalendarPart
    | Mixture
    | UniformInt
    | UniformDecimal
    | UniformFloat
    | UniformDate
    | UniformTimestamp
    | UniformTime
    | Bool
    | String
    | Binary
    | Uuid
    | DefaultComplex
    | ListGen
    | MapGen
    | StructGen,
    Field(discriminator="kind"),
]


# ---- tables -------------------------------------------------------------------------------------
class Column(Model):
    name: str
    type: str  # type label: int8..int64, uint8..uint64, float32, float64, decimal(p,s), char(n),
    # varchar(n), string, binary[(n)], bool, date, time, timestamp, timestamptz, uuid, list<..>, ...
    nullable: StrictBool
    null_fraction: Exact
    generator: Generator
    expected_width: Exact
    usage: list[str] | None = None
    rules: list[str] | None = None
    width_estimated: StrictBool | None = None
    stats_sources: dict[str, str] | None = None

    @field_validator("null_fraction")
    @classmethod
    def _fraction(cls, v: Fraction) -> Fraction:
        if not 0 <= v <= 1:
            raise ValueError("null_fraction must be in [0, 1]")
        return v


class Location(Model):
    catalog: str | None
    schema_name: str | None = Field(alias="schema")
    table: str


class Classification(Model):
    reasons: list[str]
    ambiguous: StrictBool


class PrimaryKey(Model):
    columns: list[str]
    source: str
    construction: str
    group_size: Int | None = None


class Chunks(Model):
    rows_per_chunk: Int
    count: Int


class Table(Model):
    name: str
    location: Location | None = None
    class_: Literal["fact", "dimension", "fixed", "calendar"] = Field(alias="class")
    alpha: Exact
    classification: Classification
    reference_rows: Int
    reference_rows_source: str
    rows: Int
    row_width: Exact
    planned_bytes: Int
    primary_key: PrimaryKey | None
    partitioned_by: list[str]
    chunks: Chunks
    columns: list[Column]


# ---- the rest of the plan -----------------------------------------------------------------------
class Planner(Model):
    sqlglot_version: str
    name_rules: str | None


class InputFile(Model):
    name: str
    sha256: str


class RowCount(Model):
    rows: Int
    mode: Literal["fixed", "reference"]


class TableOverride(Model):
    class_: Literal["fact", "dimension", "fixed", "calendar"] | None = Field(default=None, alias="class")
    alpha: Exact | None = None


class Inputs(Model):
    dialect: str
    ddl_files: list[InputFile]
    workload_files: list[InputFile]
    row_counts: dict[str, RowCount]
    overrides: dict[str, TableOverride]
    name_rules: StrictBool


class CanonicalCsv(Model):
    delimiter: str
    line_terminator: str
    header: StrictBool
    null: str
    quote: str
    quote_when: str
    integer: str
    decimal: str
    float: str
    boolean: str
    date: str
    timestamp: str
    time: str
    binary: str
    uuid: str
    complex: str


class DateDomain(Model):
    min: DateText
    max: DateText
    source: str


class Defaults(Model):
    """Planner defaults, recorded for the reader of the plan; generators do not use them."""

    int_domain: dict[str, list[Int]]
    decimal_integer_digits_max: Int
    numeric_literal_domain: str
    float_domain: list[Int]
    date_domain: list[DateText]
    string_length: list[Int]
    char_length: str
    varchar_length: str
    list_length: list[Int]
    null_fraction_nullable: str
    null_fraction_witness_rows: str
    literal_weight_total: str
    dimension_reference_rows: Int
    fixed_reference_rows: Int
    time_calendar_rows: Int


class Sizing(Model):
    unit: Literal["canonical CSV bytes"]
    canonical_csv: CanonicalCsv
    target_bytes: Int | None
    scale_factor: Exact | None
    planned_bytes: Int
    planned_bytes_exact: Exact
    difference_bytes: Int | None
    growth_factor: Exact
    row_formula: str
    date_domain: DateDomain
    defaults: Defaults
    chunk_target_bytes: Int


class FanOut(Model):
    distribution: Literal["uniform", "tiers"]
    source: Literal["given", "column_stats", "history", "default", "uniform"]
    reason: str


class Relationship(Model):
    id: str
    child: str
    child_columns: list[str]
    parent: str
    parent_columns: list[str]
    source: str
    generator: StrictBool  # whether the foreign key columns are generated from the parent's rows
    queries: Int
    note: str | None = None
    fan_out: FanOut | None = None  # generated foreign keys: where their parent distribution came from


class DomainGroup(Model):
    id: Int
    columns: list[str]


class LiteralValue(Model):
    value: Scalar
    queries: Int | None = None
    runs: Int | None = None
    ops: list[str]


class LiteralPattern(Model):
    pattern: str
    queries: Int | None = None
    runs: Int | None = None


class LiteralRegistry(Model):
    values: dict[str, list[LiteralValue]]
    patterns: dict[str, list[LiteralPattern]]


class ObservedMetric(Model):
    runs: Int
    min: Int
    max: Int
    mean: Exact


class QueryItem(Model):
    id: str
    template: str
    tables: list[str]
    l0: Literal["guaranteed", "approximate", "at_risk", "unsupported"]
    witness_rows: Int
    risks: list[str] | None = None
    notes: list[str] | None = None
    views: list[str] | None = None
    runs: Int | None = None
    observed: dict[str, ObservedMetric] | None = None


class Session(Model):
    catalog: str | None
    schema_name: str | None = Field(alias="schema")


class ResultRows(Model):
    """Result rows of a history template (L1): the customer's mean, and at the planned size the
    target (customer selectivity on the root table times its planned rows) and the solver's
    estimate. `status`: solved (estimate within 10% of the target), compromise (conflicting or
    unreachable targets), not_modeled (`reason` says why)."""

    status: Literal["solved", "compromise", "not_modeled"]
    reason: str | None = None
    customer_rows: Exact
    root: str | None = None
    target_selectivity: Exact | None = None
    target_rows: Exact | None = None
    estimate_rows: Exact | None = None
    queries: list[str] | None = None  # the history queries the solver used


class RowsScanned(Model):
    """Rows scanned of a history template (L2), scaled like result rows; reported, not solved:
    generated files have no pruning layout, so the estimate is every row of the template's tables."""

    status: Literal["report_only"]
    customer_rows: Exact
    target_rows: Exact
    estimate_rows: Exact


class Cardinality(Model):
    result_rows: ResultRows | None = None
    rows_scanned: RowsScanned | None = None


class Template(Model):
    template: str
    session: Session | None = None
    tables: list[str]
    queries: Int
    runs: Int
    witnessed: list[str]
    observed: dict[str, ObservedMetric] | None = None
    cardinality: Cardinality | None = None  # plan format 1.2


class SolverSummary(Model):
    method: str
    sweeps: Int
    constraints: Int
    variables: Int
    columns_changed: list[str]
    columns_correlated: list[str] | None = None  # 1.5: columns given by_tier weights


class Queries(Model):
    summary: dict[str, Int]
    items: list[QueryItem]
    templates: list[Template] | None = None
    solver: SolverSummary | None = None  # plan format 1.2: when history reports result rows


class CellRef(Model):
    table: str
    row: Int
    column: str


class ValueCell(Model):
    value: Scalar


class NullCell(Model):
    null: Literal[True]


class RefCell(Model):
    ref: CellRef


class WitnessRow(Model):
    row: Int
    queries: list[str]
    cells: dict[str, ValueCell | NullCell | RefCell]
    fk_rows: dict[str, Int]  # relationship id -> the parent row this row references


class Diagnostic(Model):
    level: Literal["info", "warning", "error"]
    code: str
    message: str
    context: dict[str, JsonValue] | None = None


class Plan(Model):
    plan_format: str
    generator_version: str
    planner: Planner
    config_fingerprint: str
    seed: Annotated[str, Field(pattern=r"^(0|[1-9][0-9]*)$")]  # unsigned 64-bit, as a string
    inputs: Inputs
    sizing: Sizing
    tables: list[Table]
    relationships: list[Relationship]
    domain_groups: list[DomainGroup]
    literal_registry: LiteralRegistry
    queries: Queries
    witnesses: dict[str, list[WitnessRow]]
    diagnostics: list[Diagnostic]

    @field_validator("plan_format")
    @classmethod
    def _format(cls, v: str) -> str:
        check_plan_format(v)
        return v

    @field_validator("seed")
    @classmethod
    def _seed(cls, v: str) -> str:
        if int(v) >= 2**64:
            raise ValueError("seed must be an unsigned 64-bit integer")
        return v

    @model_validator(mode="after")
    def _by_tier(self) -> Plan:
        """A mixture's by_tier names a skewed foreign key of another table that references this
        table, with one weight row per tier and one weight per entry."""
        tables = {t.name: t for t in self.tables}
        for t in self.tables:
            for c in t.columns:
                g = c.generator
                if getattr(g, "kind", None) != "mixture" or g.by_tier is None:
                    continue
                bt, where = g.by_tier, f"{t.name}.{c.name}"
                child = tables.get(bt.table)
                fk = next(
                    (
                        x.generator
                        for x in (child.columns if child else [])
                        if getattr(x.generator, "kind", None) == "foreign_key"
                        and x.generator.relationship == bt.relationship
                    ),
                    None,
                )
                if fk is None or fk.parent != t.name:
                    raise ValueError(f"{where}: by_tier names no foreign key {bt.table}.{bt.relationship} to {t.name}")
                if not isinstance(fk.distribution, FkTiers):
                    raise ValueError(f"{where}: by_tier needs a foreign key with tiers, not uniform")
                if len(bt.weights) != len(fk.distribution.tiers) or any(
                    len(row) != len(g.entries) for row in bt.weights
                ):
                    raise ValueError(f"{where}: by_tier needs one weight per entry for each tier")
        return self

    def table(self, name: str) -> Table:
        for t in self.tables:
            if t.name == name:
                return t
        raise KeyError(name)


def check_plan_format(v: str) -> None:
    """Refuse plan.json of another major format, or of a newer minor than this reader knows."""
    m = re.fullmatch(re.escape(PLAN_FORMAT_NAME) + r"/([0-9]+)\.([0-9]+)", v)
    if not m:
        raise PlanFormatError(f"not a plan format: {v!r}")
    major, minor = int(m.group(1)), int(m.group(2))
    if major != PLAN_FORMAT_MAJOR:
        raise PlanFormatError(f"plan format {v} has major version {major}; this reader reads {PLAN_FORMAT_MAJOR}.x")
    if minor > PLAN_FORMAT_MINOR:
        raise PlanFormatError(f"plan format {v} is newer than this reader ({PLAN_FORMAT})")


# ---- reading and writing ------------------------------------------------------------------------
def plan_json(plan: Plan) -> dict[str, Any]:
    """The plan as JSON values, with only the fields the plan has (absent optional fields stay absent)."""
    return plan.model_dump(mode="json", by_alias=True, exclude_unset=True)


def dump_plan(plan: Plan) -> str:
    """plan.json text: the same plan always gives the same bytes."""
    return json.dumps(plan_json(plan), indent=1, ensure_ascii=False) + "\n"


def load_plan(text: str | bytes) -> Plan:
    """Read plan.json. Raises PlanFormatError for a format this reader does not know, and
    pydantic.ValidationError for anything else that is not a valid plan."""
    data = json.loads(text)
    if isinstance(data, dict) and isinstance(data.get("plan_format"), str):
        check_plan_format(data["plan_format"])  # before field errors: a newer plan fails for its version
    return Plan.model_validate_json(text)
