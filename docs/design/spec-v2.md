# Workload-Driven Synthetic Data Generator — Specification v2

Status: Proposed design, version 2. Supersedes `spec-v1.md`.
No implementation is included.

## Summary

The generator produces synthetic data for a customer's schema when the
customer's data cannot be shared. It takes DDL in a named SQL dialect, an
optional query workload, an optional query-history dump, and optional column
statistics. It writes data at a requested size or scale factor to local disk or
object storage in Parquet, CSV, Avro, Arrow, Iceberg, or Delta.

Two goals, one engine:

1. **Customer replay.** Generate data quickly so the customer's workload can be
   run for performance and functional checks. Queries must return non-empty
   results; with query history, result sizes should approximate the originals.
2. **Benchmarking at scale.** Run the same customer workload at TPC-style scale
   factors (SF0.1 through SF100000) with fully reproducible data.

The core contract: **identical inputs, seed, scale factor, and generator version
produce identical data**, regardless of thread count, machine, sink, or format.

## Origin and motivation: Hydra

The design starts from **Hydra** (Database Systems Lab, IISc Bangalore; Sanghi,
Sood, Haritsa, Tirthapura, "Scalable and Dynamic Regeneration of Big Data
Volumes", EDBT 2018, and the PVLDB 2018 demo "Hydra: A Dynamic Big Data
Regenerator"). Hydra was built for the same situation: a vendor has a client's
schema and query plans but cannot have the client's data, and needs a database
on which the client's queries behave the same way.

What Hydra showed, and what this design takes from it:

| Hydra idea | How this generator uses it |
| --- | --- |
| Query metadata, not data, is the input: plans annotated with per-operator row counts (AQPs) are shareable where data is not | Query history (result rows, rows scanned) is the main phase-1 input beyond DDL and workload; per-operator counts are the later L3 level |
| Volumetric similarity: the target is matching cardinalities, not matching values | Fidelity levels L1 (result rows), L2 (scan rows and selectivity), L3 (per-operator) |
| Constraints are solved once, ahead of generation, into a compact **database summary** | The planner solves everything up front into `plan.json`; the engine only executes it |
| Data is regenerated from the summary on demand, at any scale, without storing it | Every value is a pure function of plan, seed, and row index, so any chunk is generated independently at any scale factor |
| Per-relation region partitioning of the value space along predicate boundaries, sized by a linear program | Candidate method for jointly constrained predicates on one table in the L1/L2 solver, and the basis for L3 |

Where this design goes beyond Hydra, for its two goals (customer replay and
benchmarking at scale):

- **L0 without history.** Hydra needs annotated plans. Here, DDL and query text
  alone must give every query a non-empty result, through witness rows.
- **Inputs as they arrive in practice.** DDL in any dialect via sqlglot,
  relationships inferred from joins and names when constraints are missing,
  and history from Databricks, Snowflake, and Trino exports instead of a
  per-operator plan format.
- **Size targets.** Byte targets and TPC-style scale factors, with table
  classification and sublinear scaling of dimensions.
- **Physical output.** Parallel, deterministic writes of Parquet, CSV, Avro,
  Arrow, Iceberg, and Delta to local and object storage. Hydra regenerates
  rows inside the query engine instead of materializing files.
- **Lighter default solver.** L1/L2 history gives per-query, not per-operator,
  counts, so the default solver assumes independence across predicates.
  Hydra-style region LPs are reserved for predicates the history constrains
  together.

Hydra itself is not a dependency: it is research code in Java, built around
its own annotated-plan input format, and has no byte targets, file formats, or
determinism contract of the kind required here. It is a useful comparator for
the L1/L2 solver's error on TPC-DS.

## Decisions carried from the requirements discussion

| Area | Decision |
| --- | --- |
| Primary scenario | Customer schema plus workload, no data |
| Secondary scenario | Customer workload at benchmark scales; reproducing TPC-H/TPC-DS output is not a goal |
| DDL | Dialect supplied as input; parsed with sqlglot |
| Relationships | DDL constraints, else workload joins, else name rules |
| Phase 1 | DDL + workload + query history; fidelity levels L0, L1, L2 |
| Phase 2 | Optional basic column statistics; privacy mode accepts or denies literal values |
| Correlations | Out of scope for now |
| Workload literals | Always kept; every observed literal across all runs exists in the data; usage frequency informs distribution |
| Conflicts | Phase-2 statistics override workload-implied properties |
| Size unit | Bytes of canonical uncompressed `\|`-delimited CSV; SF1 = 1 GB = 10^9 bytes |
| Row counts | Per-table fixed counts or reference counts; reference counts become ratios when a size is also given |
| Scaling | Fact α = 1, dimension α = 0.5, fixed α = 0; classifier with override |
| Small targets | Size is honored strictly; unsatisfiable queries are reported per query |
| Determinism | Same inputs + seed + SF + version → identical data; no prefix stability (matches TPC-H/TPC-DS) |
| Name rules | Opt-in, enabled by default, versioned |
| History sources | Databricks, then Snowflake, then Trino |
| Formats | Parquet first; CSV, Avro, Arrow; Iceberg and Delta on Parquet (implemented: table-formats.md) |
| Sinks | Local FS, S3 and S3-compatible, GCS, Azure Blob/ADLS (implemented: docs/design/sinks.md) |
| Iceberg/Delta determinism | Data files identical; table metadata (snapshot IDs, timestamps) need not be |
| Performance | Linear scaling with cores until disk or network saturates; bounded memory |
| Implementation | Python planner + Rust execution engine (see "Implementation language") |

## Goals and non-goals

Goals:

- Valid data for every declared type, constraint, and relationship.
- Every supported workload query returns a non-empty result (L0).
- With query history, query result and scan row counts approximate the
  originals, reported per query (L1, L2).
- With phase-2 statistics, per-column marginals (nulls, NDV, ranges, lengths)
  approximate the originals.
- Reproducible output at any scale, generated in parallel without replay.

Non-goals for this version:

- Cross-column correlations and functional dependencies beyond what query
  witnesses require.
- Per-operator cardinality matching (L3); planned for a later version.
- Reproducing official TPC-H or TPC-DS data.
- Exact compressed-size targeting and exact actual-byte targeting.
- Invalid or malformed data modes.
- A cluster scheduler (static sharding across processes is in scope).

## Inputs

| Input | Required | Notes |
| --- | --- | --- |
| DDL | Yes | `CREATE TABLE` statements; also `ALTER TABLE ... ADD CONSTRAINT`. Views and materialized views are expanded in queries (see Views) but not generated; CTAS is skipped. |
| Dialect | Yes | Any sqlglot dialect; Databricks/Spark, Snowflake, Trino prioritized |
| Seed | Yes | Unsigned 64-bit; no implicit default |
| Size | Yes, one of | `--size 10GB` or `--scale-factor 10`; equivalent (SF1 = 1 GB) |
| Table row counts | No | Per table: `fixed: N` or `reference: N` |
| Workload | No | SQL text files, one or more statements per file |
| Query history | No | Databricks, Snowflake, or Trino export, or the normalized format |
| Column statistics | No | Phase 2, normalized stats format |
| Privacy mode | No | `literals: allow \| deny` for statistics values; default `deny` |
| Overrides | No | Per-table class and α, per-column rules, name-rule toggle |
| Output settings | No | Format, sink, partitioning, sort, file size, compression; never affect values |

sqlglot's version is pinned per generator version and recorded in the plan,
because AST shapes change between releases.

## Fidelity levels

| Level | Meaning | Required input | Phase |
| --- | --- | --- | --- |
| L0 | Every supported query returns at least one row | DDL + workload | 1 |
| L1 | Final result row counts approximate the original | + history result counts | 1 |
| L2 | Rows scanned / filter selectivity approximate the original | + history scan counts | 1 |
| Marginals | Column null fraction, NDV, min/max, lengths approximate the original | + column statistics | 2 |
| L3 | Per-operator cardinalities approximate the original | + query profiles | Future |

Phase 1 must stand on its own: phase 2 is optional and may never arrive.

## Architecture

The system is split at a single contract, the **generation plan**:

```
Ingest  →  Analyze  →  Plan  ═══ plan.json ═══►  Execute  →  Verify
(Python)   (Python)   (Python)                    (Rust)      (Python + DuckDB)
```

- **Ingest** parses DDL, workload, history, and statistics into a normalized
  model.
- **Analyze** extracts relationships, literals, predicates, and table roles.
- **Plan** decides row counts, value domains, distributions, witness rows, and
  cardinality targets. It emits `plan.json`: fully expanded, exact (rational
  numbers, no floats), and fingerprinted.
- **Execute** reads only `plan.json`, seed, and output settings; generates data
  in parallel; writes to sinks.
- **Verify** optionally runs the workload on generated data at small scale
  (sqlglot transpiles to DuckDB) and compares row counts with targets.

`plan.json` is the canonical reproducibility artifact. The same plan and seed
always produce the same data. Re-planning from raw inputs reproduces the same
plan only with the same planner version.

## Schema and relationship analysis

**Types.** Each dialect type maps to a canonical type: integers (8–64 bit),
float32/64, decimal(p,s), boolean, string (with optional max length), binary,
date, time, timestamp (with/without timezone), interval/duration, UUID, struct,
array, map. Unmapped types fail planning with the column name and type text.

**Constraints honored.** NOT NULL, PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK
(comparison and IN forms), DEFAULT (constant), declared lengths and precision,
PARTITIONED BY, CLUSTER BY / SORTED BY. Unenforced constraints (e.g.
Snowflake `RELY`/`NOT ENFORCED`) are still treated as true.

**Relationship inference order:**

1. Declared foreign keys.
2. Equi-join predicates in the workload. The side whose column is a declared or
   inferred unique key is the parent. Uniqueness is inferred when the column is
   a declared key, or when the workload groups or joins on it as a key and the
   other side has more rows.
3. Name rules (opt-in, default on), such as `orders.customer_id` ↔
   `customer.id` / `customer.customer_id`.

Each relationship records its source and confidence in the plan. Cycles are
broken deterministically and reported; self-references (e.g. `manager_id`) are
supported as same-table relationships with a prefix-free rule (see "Keys").

## Workload analysis

Queries are parsed with the supplied dialect and normalized into **templates**:
the query with literals replaced by parameter slots. Repeated runs of a
template contribute every literal they used.

Extracted per template:

| Extracted | Used for |
| --- | --- |
| Tables, joins, join types | Relationships, witness chains, fan-out targets |
| Equality and IN literals | Literal registry: values that must exist |
| Range predicates (`<`, `BETWEEN`) | Column domains (e.g. date windows) and witness ranges |
| `LIKE` patterns | Prefix/suffix/contains string construction |
| `IS NULL` / `IS NOT NULL` | Null requirements |
| GROUP BY / DISTINCT columns | NDV floors |
| Casts and functions on columns | Hidden formats (string holding dates or numbers) |
| Aggregates on columns | Fact-table measures (classifier signal) |
| Anti-joins, `NOT IN`, `NOT EXISTS` | Witness rows that must *lack* a match |

**Literal registry.** For each column, every literal seen across all runs, with
the count of runs using it. Literal frequency feeds the column distribution
(more-used literals get proportionally more rows) unless history targets or
statistics say otherwise.

Unsupported constructs (UDFs, non-deterministic functions, correlated
predicates the planner cannot satisfy) are reported per query with the reason;
the query is excluded from guarantees, not from generation.

## Query history

A normalized history format decouples sources from planning. One record per
execution:

| Field | Required | Notes |
| --- | --- | --- |
| `query_text` | Yes | Original SQL |
| `rows_produced` | For L1 | Result row count |
| `rows_read` | For L2 | Rows scanned, after pruning |
| `bytes_read` | No | |
| `files_or_partitions_read` / `_total` | No | Pruning ratio; informs partition layout |
| `per_table_scan_rows` | No | When the source provides operator stats |
| `status` | Yes | Failed queries are ignored |

Adapters, in delivery order: Databricks `system.query.history`, Snowflake
`QUERY_HISTORY` (optionally `GET_QUERY_OPERATOR_STATS`), Trino query events.
Most sources report scan rows per query, not per table: per-table L2 targets
come directly only from single-table queries or operator stats; multi-table
queries become joint constraints for the solver.

Targets are expressed relative to the original scale and converted to
**selectivities** where table row counts are known. At other scale factors the
planner preserves selectivities, not absolute row counts.

## Phase-2 column statistics

Normalized per-column statistics, all optional:

- Null fraction, NDV, min, max.
- Average and maximum length (strings, binary, collections).
- Equi-depth histogram boundaries.
- Most common values with frequencies.
- Table row count and on-disk size.

Privacy mode `deny` drops min, max, histogram boundaries, and most-common
values; keeps fractions, counts, and lengths. `allow` uses all. Workload
literals are always used regardless of mode, because they already appear in
the queries.

When statistics and workload conflict, statistics win. Example: a query filters
on a literal the statistics show is absent; the planner keeps the statistics and
reports the query as expected-empty.

## Sizing model

**Size unit.** The size of a dataset is the byte length of its **canonical CSV
rendering**, frozen per generator version:

| Property | Canonical rule |
| --- | --- |
| Delimiter | `\|` |
| Line terminator | `\n`, one per row, no header |
| Null | Empty field |
| Quoting | `"`-quote fields containing `\|`, `"`, `\r`, or `\n`; double inner quotes |
| Integer | Base-10, leading `-` for negatives |
| Decimal | Plain notation with exactly `scale` fractional digits |
| Float | Shortest round-trip representation |
| Boolean | `true` / `false` |
| Date | `YYYY-MM-DD` |
| Timestamp | `YYYY-MM-DD HH:MM:SS[.ffffff]`, UTC for zoned types |
| Binary | Lowercase hex |
| UUID | Canonical 36-character form |
| Struct, array, map | Compact JSON: struct fields in declaration order, map entries in generation order, map keys as JSON strings (`generator-semantics.md` 6.1) |

This is the sizing convention regardless of output format: "10 GB as Parquet"
means data whose canonical CSV rendering is 10 GB. The actual CSV sink uses
the same rendering by default, so CSV output size matches the plan closely.

**Expected row width.** Computed analytically where possible (string length
distributions, integer digit counts over known domains, fixed-width
date/timestamp forms). Where analytic expectation is impractical (floats,
complex mixtures), the planner uses a **deterministic pilot**: it renders the
plan's own rows at fixed indices `0..P-1` and averages. Because the pilot
uses generated data, it is reproducible.

**Scale factor.** SF = size in bytes / 10^9. Size and scale factor are the same
input; both normalize to an integer byte budget B.

## Table classification and scaling

Every table gets a class and an exponent α:

| Class | α | Typical tables |
| --- | --- | --- |
| Fact | 1 | Events, transactions, line items |
| Dimension | 0.5 | Customers, products, stores |
| Fixed | 0 | Regions, countries, status codes, calendars |

**Classifier.** Deterministic, explainable, overridable. Signals in order of
weight:

| Signal | Fact | Dimension | Fixed |
| --- | --- | --- | --- |
| Supplied row count | Largest tables | Much smaller than largest | Tiny (default < 1000) |
| Join role | Many-side; references ≥ 2 tables | One-side; referenced by others | Referenced only |
| Workload use | Measures aggregated; date-range filters | Grouped or equality-filtered attributes | Lookups only |
| Propagation | Child of a fact (e.g. line items of orders) | Parent of a dimension (snowflake) | — |
| Name rules | `fct_*`, `*_fact`, `*_events`, `*_sales` | `dim_*`, `*_dim` | `*region*`, `*country*`, calendar tables |

Ambiguous tables default to Fact (α = 1) and are flagged. Calendar/date
dimensions are sized by their configured date range, not by α. The plan lists
every table's class with the signals that decided it.

**Row counts.** Each table has reference rows `R[t]` at a reference scale
`SF_ref`:

```
rows[t](SF) = max(1, round_half_even(R[t] × (SF / SF_ref) ^ α[t]))
```

- If counts are supplied, `SF_ref` is the size their canonical rendering implies
  and `R[t]` are those counts.
- If no counts are supplied, `SF_ref = 1` and defaults apply: fact tables share
  the budget in proportion to declared ratios (default 1 each); dimensions
  start at 10,000 rows; fixed tables at the size their literal registry and
  CHECK domains require, else 100 rows. All defaults are frozen per version.
- `fixed: N` tables always have N rows.
- With a size target, the planner solves for the SF at which the total
  expected size reaches B, using a deterministic monotone search over exact
  rationals, then applies the formula. With counts only, counts are exact and
  the resulting size is reported.

**Small targets.** The target is honored strictly. Tables may shrink below
workload needs (e.g. fewer rows than a GROUP BY's required NDV). The planner
reports each affected query and why. Individual literal values still exist at
any size (see "Keys" and "Witness rows").

## Value generation

**Addressing.** Each value is a pure function of:

`generation version, seed, table ID, column ID, row index, nested path, purpose, draw index`

using a counter-based PRNG: SplitMix64 mixing keyed by SHA-256 stream keys,
frozen with plan format 1.0 in [generator-semantics.md](generator-semantics.md)
(bit-exact draws, nulls, mixtures, keys and canonical CSV), with known-answer
vectors. Purposes separate null decisions, lengths, values, literal selection,
and relationship selection. Plan-level quantities (row counts, domains) may enter value
domains, because there is no prefix-stability requirement.

**Column domains, by precedence:**

1. Phase-2 statistics (subject to privacy mode).
2. Workload literal registry and predicate ranges.
3. Declared constraints (type, length, precision, CHECK).
4. Name rules (opt-in): formats for email, phone, URL, postal code, names,
   currency codes, status-like low-cardinality columns. Built from frozen,
   versioned dictionaries embedded in the generator.
5. Type defaults (v1 defaults: strings 0–64 bytes, dates 1960–2041, etc.).

**Distributions.** Uniform, constants, weighted finite choice, explicit
cardinality (NDV), sequences, monotone-in-row-index (for time-ordered fact
columns), and a deterministic hot-set skew. Zipf after its arithmetic is
frozen. A column with a literal registry is a mixture: literal values with
solver- or frequency-derived weights, plus a background domain that excludes
the literals unless they are also natural members.

**Column statistics.** Value-free statistics shape every column that has
them: string lengths come from `avg_length` and `max_length` (a range around
the average, capped by the maximum and the declared length), and
`distinct_count` becomes the background's number of distinct values when the
column is not nearly unique (at most half the rows examined). Value-bearing
statistics (`min`, `max`, `top_values`) are used only when the bundle's
`literal_policy` is `values`: min/max set the background range, and top
values become a mixture at their observed share, for columns without
workload literals (the workload's literals keep priority). Columns joined by
value keep a shared domain and ignore their statistics. Each column records
what came from statistics in `stats_sources`.

**Nulls.** From statistics (`null_count / rows_examined`), else nullable
columns default to 1/20, else 0. Key columns, NOT NULL columns and calendar
columns (the day and its derived parts: year, month, month_seq, ...) get 0;
a null month_seq would add a second row to `SELECT DISTINCT d_month_seq ...`.
This holds for columns the workload joins on or filters with `IS NOT NULL`
too: such filters usually exist because the column has nulls, and nulls in
join keys (optional relationships) are part of what the workload measures.
Witness rows are never nulled, except cells a witness pins to null, so every
query still finds the non-null values it needs.

**Views.** `CREATE VIEW` and `CREATE MATERIALIZED VIEW` are not generated.
Each reference to a view in a query is replaced by the view's query as a
derived table, like a CTE, so every reference gets its own table instances and
witness rows. Names in a view's query resolve where the view lives (its
catalog and schema), not in the query's session. A name that fits a table is
the table; a view is used only when no table fits. Nested views expand the same
way; a view that refers to itself is reported and its query is not planned. A
view whose text does not parse is reported, and queries on it see an unknown
table. Plan queries list the views they used (`queries[].views`). Verification
creates the views in DuckDB over the witness rows.

**Strings matching LIKE.** Patterns compile into constructions: prefix,
suffix, contains, or fixed-length (`_`). A row that must match receives the
pattern's literal parts with generated filler.

**Keys.** Primary and unique keys are direct constructions of the row index;
no previous keys are stored:

- Integer keys: the literal registry's key values are placed at designated
  rows `floor(j × N / m)` for the j-th of m sorted literals; all other rows take
  the i-th positive integer not in the literal set (O(log m) via binary
  search). Unique, and every queried key exists at any table size.
- String keys: a deterministic format over the same integer construction.
- Composite keys: mixed-radix construction over component domains.
- Reject plans exceeding a key domain's capacity.

**Foreign keys.** A child row selects a parent **row index** from a
distribution over `[0, parent_rows)`: uniform, hot-set skewed, or fan-out
matched from history/statistics. The parent key is computed from that index
via the parent's key construction; parents are never loaded. Configurable
orphan rate (default 0) produces keys outside the parent's key set.

Implemented (plan format 1.4, `generator-semantics.md` 4.2): `uniform`, or `tiers` over a seeded
affine permutation of parent rows (hot parents spread over the key range). The planner skews
foreign keys from fact to dimension tables by default (the hottest 1% of parents get 1/5 of the
rows, the next 9% get 3/10, the other 90% get 1/2) and keeps the others uniform. Column statistics
on a single-column foreign key take precedence: the distinct count makes the unreferenced share of
parents childless; with value-bearing statistics, the frequent values become the hottest tier at
their observed share. `plan(fk_skew=...)` takes "uniform" (every foreign key even, as before
1.4) or per-relationship settings; `relationships[].fan_out` records each choice and its source.
`verify_data` reports, per skewed or uniform foreign key, the share of children held by the
busiest 1% of parents and the share of childless parents, observed and planned. Orphan rates
other than 0 are still refused.

**Complex types.** Struct, array, and map follow v1 rules: recursive
addressing, distinct null/empty/null-element states, unique non-null map keys
with bounded deterministic selection, maximum depth 8. Implemented in plan
format 1.1 (`generator-semantics.md` 4.7): lists and maps of 0..8 entries
(fixed-size arrays: their size), elements, map values and nullable struct
fields null at 1/20, map keys never null and never nested; an entry whose key
repeats an earlier one is left out.

Predicates inside nested columns are witnessed: comparisons, IN, LIKE and IS
[NOT] NULL on struct fields (`a.b`, `a['b']`, `struct_extract`, ClickHouse
`tupleElement`), list elements by position (`x[i]`, `element_at`; each
dialect's first index, read through sqlglot) and map entries (`m[k]`,
`element_at`, Snowflake `m['k']`); "some element" predicates
(`array_contains` / `contains` / `has` / `list_contains`, `exists(x, e -> ..)`,
`v = ANY(x)`); `map_contains_key`; and sizes (`size`, `cardinality`, `len`,
`ARRAY_SIZE`). The witness row pins the whole column as its canonical JSON
text (4.7), built to satisfy all of them: the constrained parts take values
that satisfy their predicates, every other part a non-null value of its node's
domain, lists and maps their shortest length that fits. No generator change:
both generators write a pinned nested value as it is.

Also witnessed: `NOT array_contains(x, v)` (a non-null list whose elements are
all non-null and differ from `v`) and `NOT map_contains_key(m, k)` (a non-null
map without `k`); positions from the end (`element_at(x, -k)` everywhere,
`x[-k]` in DuckDB and ClickHouse; in Spark `x[-k]` is NULL and in Trino an
error, so it stays unwitnessed); and filters on the rows of an unnested list:
`UNNEST(x) AS u(s)`, `LATERAL VIEW explode(x) t AS s`, ClickHouse `ARRAY JOIN x
AS s` and Snowflake `LATERAL FLATTEN(input => x) f` (its `VALUE`). A filter on
the unnested column (or a struct field of it) needs one element of the list
that satisfies it, like `exists`. Verification runs ARRAY JOIN and FLATTEN in
DuckDB as `unnest`.

List quantifiers: `forall(x, e -> c)`, Trino `all_match` and ClickHouse
`arrayAll` (a non-null list whose every element satisfies `c`); `any_match` and
`arrayExists` (like `exists`); `NOT exists(x, e -> c)` and `none_match` (a
non-null list whose elements are non-null and all fail `c`); `NOT forall` (one
element fails `c`). A negated body must be one condition (`NOT` of an `AND` is
an `OR`, not modeled). Positions of unnested elements: `posexplode(x) t AS pos,
s` (from 0; also `OUTER` and `LATERAL posexplode(x) AS t(pos, s)`), `UNNEST(x)
WITH ORDINALITY AS u(s, n)` (from 1) and FLATTEN's `INDEX` (from 0) and `PATH`
(`'[i]'`): a WHERE condition `position = k` pins the element to the list's
element at that index and is used up. FLATTEN of a map: `KEY = 'k'` (or `PATH =
'k'` / `"['k']"`) pins `VALUE` to the entry at `k`; without one, `VALUE` is some
entry's value. DuckDB's `map_contains` (also negated), `map_contains_value` (some
entry has the value), `map_contains_entry`, `map_extract_value(m, k)` and
`map_extract(m, k)[1]`. Verification translates the quantifiers to DuckDB with
their three-valued results (`exists` is NULL when no element satisfies the body
and some gives NULL; `forall` is NULL when none fails it and some gives NULL),
posexplode and FLATTEN with INDEX / KEY / PATH to lateral `unnest ... WITH
ORDINALITY` (`map_entries` for a map). Not witnessed (`approximate`): ranges or
several conditions on a position, FLATTEN's `SEQ` and `THIS`, FLATTEN of a
struct, `UNNEST` of a map, and predicates that compare nested values with other
columns.

Literals of nested filters also feed the background data (plan format 1.3).
The planner records each literal at the generator node it is compared with: a
struct field, a list element, a map value, and every map key on the way
(`attrs['size'] = 3` gives `size` to the map's keys and `3` to its values).
Equality, IN and `<>` values and LIKE / prefix patterns (string nodes) become
the node's mixture entries, weighted like a flat column's literals (total 1/2,
by query count or by runs). Literals under `NOT array_contains` and
`NOT map_contains_key` are left out: those are values the data should avoid.
So the full data, not only the witness rows, has rows that match these filters.

## Witness rows (L0 guarantee)

Random data rarely satisfies a conjunction of filters across joined tables.
The planner therefore reserves **witness rows**: for each supported query,
a small set of designated row indices in each referenced table whose values
jointly satisfy the query's single-table predicates and whose keys connect
along the query's join path.

- Witness indices are spread deterministically across each table so they land
  in different files and partitions.
- Anti-join witnesses are rows whose join key is guaranteed absent from the
  other side.
- Conflicting witness requirements for the same row are resolved by assigning
  distinct rows; conflicts with declared constraints are reported.
- Witnesses are ordinary rows; they count toward sizes and statistics.
- A table the query reads without any condition or join on it (`SELECT a FROM
  t`, a cross join, a CTE or derived table over it) still gets a witness row:
  the least row already placed in that table for another reason, else a free
  row. Every guaranteed query thus has a row in each table it reads, also when
  only witness rows are loaded.
- A row whose key components come from a composite parent (a return's item
  and ticket come from the sale it returns, the sale's item from the item) is
  placed through that chain: the joined item row follows the return row, or
  the return row is picked inside the key group of a sale of that item.
- A witness that pins part of a composite primary key (an item taken from
  another sale, an order number shared by two rows) must not repeat another
  row's key. The key's last integer component that is not a foreign key is the
  escape component: generated values stay within the largest key group, so a
  value above it is unique. A witness that pins other components gets an
  escape value there; a witness that pins the escape component keeps it, and
  the generated row with the same key gets an escape value instead (it becomes
  a witness row with no query). What this cannot settle is a risk for the
  queries that use the row.

## Cardinality targeting (L1, L2)

Each predicate's selectivity and each join's fan-out is a variable. History
supplies targets: result rows (L1) and scanned rows (L2) per template, at the
original scale. The planner:

1. Builds constraints under an independence assumption across predicates.
2. Solves for literal weights, range coverage, and fan-out distributions,
   minimizing weighted log-ratio error. The solver is implemented in the
   planner with deterministic iteration (fixed order, fixed iteration count,
   results rounded to rationals) and its outputs are stored in `plan.json`.
3. Reports per template: target, planned estimate, and (after Verify) actual
   row counts.

Conflicting targets cannot all be met; the report shows the compromise.
Several range predicates on one table that the history constrains together
break the independence assumption; for those, the solver partitions that
table's value space into regions along the predicate boundaries and sizes the
regions with a linear program, following Hydra (see "Origin and motivation").
OR-heavy, LIKE-heavy, UDF, and correlated subquery predicates are approximated
and flagged.

Implemented (plan format 1.2, `plan/solver.py`, decision 0002): queries whose
result is their qualifying rows, joined along generated foreign keys from one
root table, are modeled; targets are selectivities on the root's customer row
count. The solver sets literal weights and the upper bounds of uniform domains
(range coverage), and, for joins through skewed foreign keys, how parent literals lean to busy or
quiet parents (`by_tier`); the tiers themselves are not variables. Each template
in `plan.json` reports its target, estimate and status (solved, compromise,
not_modeled with a reason); `verify_data` adds actual rows and the median
absolute log-ratio error. Rows scanned (L2) are reported only: generated files
have no pruning layout. Region LPs for jointly constrained ranges are not
implemented yet.

Also modeled (decision 0002, amended): OR (branches independent: 1 - product of
the branches' miss chances; ORs of literals on one column are one exact literal
union), IN lists, `<>` / NOT IN / NOT LIKE (the rows that avoid the values;
the values' mixture weights are solved down), and ranges on string columns
(their share of background strings counted exactly in byte order; not a
variable). Skewed foreign keys (plan format 1.4) are fitted to history since plan format 1.5:
a literal filter on a parent column, joined from the child through a skewed foreign key, gets a
child-weighted share of its own, and the generator weights the column's literals per tier of the
foreign key (mixture `by_tier`, generator-semantics.md 4.6), so a filtered parent group can hold
more or fewer children than its share of parents (decision 0002, "Correlated parents").

Acceptance: a template passes when |ln((actual + 1) / (target + 1))| ≤ ln 2
(within a factor of two), a run when the median over its targeted templates
does. `verify_data` reports pass / warn; it does not fail verification.

## Determinism contract

- Same `plan.json` + seed → identical logical values: row-indexed values,
  nulls, collection order, float bit patterns, decimal unscaled values.
- Same raw inputs + seed + SF + generator version → identical `plan.json`,
  therefore identical data.
- Thread count, shard count, batch size, sink, and machine do not change data.
- Output files are byte-identical for the same format settings and writer
  version: file boundaries are fixed row ranges (**chunks**) defined in the
  plan, never by thread scheduling.
- Iceberg and Delta: data files identical; table metadata may differ.
- No prefix stability: SF10 does not contain SF1 as its first rows. Any row
  range at any SF can still be generated directly without generating earlier rows.
- Configuration is normalized (sorted keys, explicit defaults, exact numbers)
  and fingerprinted; whitespace and key order do not affect the fingerprint.
  The fingerprint covers every input that changes the data except the seed,
  which plans and manifests record next to it: generator and name-rule
  versions, dialect, DDL, workload, resolved row counts, overrides, options,
  size target (bytes or scale factor), chunk size, table locations, sessions,
  run counts, witness variants, column statistics and, when they drive the
  result-size solver, observed result rows.

## Execution and performance

- **Unit of work:** a chunk (table, row range), sized from the target file
  size. Chunks are independent: no shared random state.
- **Pipeline per process:** generate (columnar, vectorized, Arrow arrays) →
  encode (format writer) → write/upload, connected by bounded queues for
  backpressure. Memory is bounded by workers × batch size × queue depth.
- **Parallelism:** work-stealing thread pool across chunks and tables. Static
  sharding across processes or machines with `generate(..., shard=(k, N))`
  (chunk i of the plan, counting every chunk of every table in plan order,
  goes to shard i mod N), as in `dsdgen -PARALLEL/-CHILD`. Each shard writes
  its own manifest; `merge_shards` joins them into the manifest of an
  unsharded run. No cluster scheduler.
- **Goal:** throughput scales linearly with cores until disk or network is
  saturated. Generation must cost well below encoding; encoding and
  compression are expected to dominate CPU.
- **Resume:** each chunk file is written under a temporary name and renamed
  when complete; a progress journal records completed chunks, and
  `generate(..., resume=True)` skips them (and those of a finished manifest).
  Object-store writes use deterministic object names, so retries overwrite
  rather than duplicate. Table-format commits happen once, after all chunks.
- **Checked arithmetic** for counts, offsets, and sizes; 64-bit row addressing.

## Outputs

**Formats.**

| Format | Notes |
| --- | --- |
| Parquet | Configurable compression, row-group size, dictionary, statistics. Primitive for Iceberg and Delta. Implemented: `generate(..., format="parquet")`, see [output-formats.md](output-formats.md). |
| CSV/TSV | Canonical rendering by default; delimiter, header, null token, quoting configurable. Complex types as JSON. |
| Avro | Nullability via unions; decimals as logical type; unsigned types widened or rejected per mapping; map keys must be strings. Implemented: `format="avro"` (uint64 widened to decimal(20,0), map keys as canonical text), see output-formats.md. |
| Arrow | IPC file format; IPC stream optional. Implemented: `format="arrow"` (IPC file). |
| Iceberg | Parquet data files plus Iceberg metadata; type compatibility matrix required. |
| Delta | Parquet data files plus Delta log; type compatibility matrix required. |

Lossy or unsupported type mappings fail planning unless an explicit mapping is
supplied.

**Sinks.** Local filesystem, S3 and S3-compatible (MinIO etc.), GCS,
Azure Blob/ADLS Gen2. Standard credential chains; no credentials in the plan.
Parallel multipart uploads with retries.

**Layout.** Hive-style partitioning on configured columns; file per (chunk,
partition value). Sort order within each file on configured keys. Implemented
for CSV on local disk as `generate(..., layout=...)`: partition columns stay
out of the files (values in folder names and the manifest; null and empty
string in the default partition); rows sort by the keys (nulls first), then by
row number; DDL `PARTITIONED BY` columns are the default; values differing
only in letter case are refused, since the folders would merge on
case-insensitive file systems. Time-ordered
fact columns (monotone in row index) give natural clustering and keep
partition-per-chunk counts low. History pruning ratios can inform default
partition granularity. Layout settings never change values.

## Plan, report, and manifest

**Plan (`plan.json`)**: normalized inputs and fingerprint, generator and
planner versions, sqlglot version, seed, target bytes and SF, tables with class,
α, reasons, and row counts, column domains and distributions, literal registry,
relationships with sources, witness assignments, solver outputs, chunk
boundaries, expected bytes.

**Planning report (human-readable)**: inferred relationships and confidence,
table classification, expected vs target size, per-query L0/L1/L2 status,
unsupported constructs, conflicts, and statistics/workload overrides.

**Completion manifest**: plan fingerprint, seed, actual canonical bytes,
per-table rows, completed chunks, output references, logical checksums per
chunk combined in table and chunk order (versioned canonical encoding and
digest).

**Verification report** (optional): workload run on generated data (DuckDB at
small SF, or the target engine), actual vs target row counts per query.

## Implementation language

The question: Rust or Python, given a 100 TB upper bound?

**At 100 TB, throughput is the requirement that decides.** 100 TB of canonical
CSV is about 10^14 bytes. Order-of-magnitude, unbenchmarked estimates:

| Engine | Generate + Parquet encode, per core | 64-core node | 100 TB on one node |
| --- | --- | --- | --- |
| Rust (columnar, arrow-rs/parquet) | ~100–300 MB/s | ~6–20 GB/s | ~1.5–5 hours |
| Python + NumPy/PyArrow, multiprocessing | ~20–60 MB/s numeric; far less for strings | ~1–4 GB/s | ~7–28 hours |
| Pure Python | ~1–5 MB/s | ~0.1–0.3 GB/s | days to weeks |

In practice the ceiling at 100 TB is per-node network to object storage
(roughly 3–12 GB/s), so 100 TB needs several nodes either way; the engine
determines how many and whether CPU or I/O is the limit. Python cannot meet
"bound only by I/O": string construction, per-row hashing, nested types, and
CSV rendering are per-value interpreter work, and multiprocessing adds
serialization overhead. Determinism is also easier in Rust: fixed integer
widths, explicit float operations, and no dependence on NumPy version changes.

**Recommendation: Python planner, Rust engine.**

- The planner is Python because sqlglot is Python, the work is small (schema
  and query sized, not data sized), and iteration speed matters for dialect
  quirks, heuristics, and the solver.
- The engine is Rust (arrow-rs, parquet, apache-avro, object_store,
  iceberg-rust/delta-rs evaluated per format) because all data-sized work lives
  there.
- The boundary is `plan.json`, which also makes the plan inspectable,
  diffable, and the unit of reproducibility. The engine can additionally be
  shipped as a Python wheel (PyO3) so users call one Python API.
- Planner determinism: exact rationals (`fractions.Fraction`), no floats in
  plan values, pinned dependency versions recorded in the plan.

## Acceptance criteria

1. Same inputs, seed, SF, and version give identical plans, per-table counts,
   row values, actual bytes, and logical checksums across repeated runs and
   supported platforms.
2. Thread count, shard count, batch size, sink, and machine do not change
   values or checksums; same format settings give byte-identical data files.
3. Generating chunks independently and assembling them by row index equals a
   single-process run, including nested values and nulls.
4. Restart and resume match an uninterrupted run without duplicate or missing
   rows, for every supported sink.
5. `--size 10GB` and `--scale-factor 10` produce identical data.
6. Fixed-width, nonnullable schemas match planned canonical bytes within one
   row per scaled table; variable schemas report target, planned, and actual
   bytes and the difference.
7. Supplied fixed counts are exact; reference counts produce the documented
   α-scaling at other SFs (known-answer tests).
8. Every workload literal exists in the generated data at any size.
9. Every supported query in the test workloads returns ≥ 1 row (L0), verified
   by running the workload on generated data.
10. With history, L1/L2 per-query error is reported, and on the reference test
    workloads the median absolute log-ratio error is at most ln 2 (a factor of
    two; decision 0002).
11. Primary keys are unique and non-null; foreign keys resolve except for the
    configured orphan rate.
12. Unsupported types, lossy sink mappings, unparseable DDL, cyclic
    relationships, excessive nesting, and arithmetic overflow fail at planning
    with actionable diagnostics.
13. Planning succeeds from SF0.1 to SF100000 for feasible schemas; large
    row-range tests verify direct addressing without materializing the dataset.
14. Changing generation semantics requires a new generator version; known-answer
    vectors guard against silent changes.

## Delivery sequence

| Milestone | Scope |
| --- | --- |
| M0 Freeze | Canonical type model, `plan.json` schema, canonical CSV rendering, PRNG choice by benchmark, known-answer vectors |
| M1 Phase-1 L0 | sqlglot DDL and workload ingest, relationship inference, classifier, sizing, literal registry, witness rows; Rust engine with primitives; Parquet and CSV to local FS; DuckDB verification |
| M2 Scale and sinks | S3, GCS, Azure; Avro and Arrow; partitioning and sort; resume; sharding (`shard=(k, N)`) |
| M3 History (L1, L2) | Databricks adapter, then Snowflake, then Trino; solver; per-query report |
| M4 Phase 2 | Statistics format and privacy mode; marginal matching |
| M5 Table formats | Iceberg and Delta with type compatibility matrices; complex type parity across formats |
| M6 Benchmark | Throughput, memory, file counts on representative schemas; SF1000 runs; 100 TB capacity test across shards |

## Open items

- Sample Databricks query-history export (redacted) to fix the adapter fields.
- Default dimension reference size (10,000 rows) and fixed-table threshold
  (1,000 rows): confirm or tune after first customer schemas.
- Whether complex types (struct, array, map) are required in M1 or can follow
  in M5.
- Handling of CTAS in DDL: currently ignored for generation.
- Default orphan rate when the workload uses outer joins.

## Changes from v1

- Purpose shifts from edge-case coverage to workload fidelity; v1's `mixed`
  edge-case profile becomes an opt-in test profile.
- Input is DDL in a named dialect plus workload, history, and statistics,
  rather than a JSON schema only.
- Size unit changes from logical bytes to canonical `|`-delimited CSV bytes.
- Table ratios become per-table classes with α scaling instead of equal
  ratios.
- **Prefix stability is removed**, matching TPC-H and TPC-DS. Foreign keys
  select across the whole parent table; NDV can scale with SF.
- v1's ban on inferring meaning from column names becomes opt-in name rules,
  enabled by default.
- Adds witness rows, the literal registry, the L1/L2 solver, the plan file as
  the execution contract, static sharding, and Avro, Arrow, GCS, and Azure.
- Kept from v1: counter-based addressing, exact arithmetic, plan-before-write,
  chunk-level parallelism and resume, checksums, bounded memory, and
  fail-early validation.
