# Deterministic Synthetic Data Generator Specification

Status: Proposed design. No generator implementation is included.

The generator creates fake data from a supplied schema, seed, and target logical
size. It derives row counts from field sizes rather than requiring a manually
chosen SF1 row count. It supports primitive and complex types, reproducible
parallel generation, and scale factors from 0.1 through 100000.

The primary contract is: the same normalized schema and generation rules, seed,
target logical bytes, and generation version produce identical logical rows and
table row counts. Output location, worker count, batch size, file layout, and
output format do not change those rows.

## Inputs and defaults

Required inputs are a schema and an explicit unsigned 64-bit seed. The schema
describes one or more tables, including ordered fields, types, and nullability.
It may contain generation rules, table ratios, fixed table row counts, keys,
and relationships. JSON is the initial configuration format; SQL DDL import
can be added separately.

Exactly one size input must be supplied:

- `logical-size`: an explicit positive size, such as `1000MB` or `1GiB`.
- `scale-factor`: an exact decimal between 0.1 and 100000, inclusive.

SF1 means 1,000,000,000 logical bytes. Thus SF0.1 means 100 MB, SF100 means
100 GB, and SF100000 means 100 TB. MB and GB are decimal units; MiB and GiB
are binary units. Normalize either size input into an integer byte budget;
reject a scale factor that implies a fractional byte. An explicit size is not
subject to the scale-factor range, but must pass resource and arithmetic checks.

Defaults must be expanded into an inspectable generation plan. There must be no
implicit seed, current date, system timezone, locale, or network dependency.

Proposed default generation rules are:

| Property | Default |
| --- | --- |
| Table row ratio | 1 for each scalable table |
| Profile | mixed valid values |
| Nullable field null probability | 1/20 |
| Nonnullable field null probability | 0 |
| String payload length | Uniform 0 through 64 UTF-8 bytes |
| Binary payload length | Uniform 0 through 64 bytes |
| List or map length | Uniform 0 through 8 entries |
| Maximum schema nesting depth | 8 |
| Maximum logical bytes per row | 16 MiB, validated conservatively before execution |
| Date and timestamp generation interval | 1960-01-01 inclusive through 2041-01-01 exclusive |

Length means encoded bytes for strings. Character construction must reach the
selected valid UTF-8 byte length without splitting an encoded character. Date
defaults deliberately include dates before the Unix epoch. Users may override
these rules within datatype and output-format limits. All remaining defaults,
including alphabets, numeric domains, and edge-case order, must be frozen in the
generation-version definition before implementation is released.

## Logical size definition

Logical size uses the following canonical accounting rules. These rules are
independent of Arrow allocation, CSV escaping, Parquet compression, dictionary
encoding, file metadata, and Iceberg or Delta transaction metadata.

| Value | Logical bytes |
| --- | --- |
| Boolean | 1 |
| Signed or unsigned integer | Declared width divided by 8 |
| Float32 or Float64 | 4 or 8 |
| Decimal128 or Decimal256 | 16 or 32 |
| Date32 or Date64 | 4 or 8 |
| Time32 or Time64 | 4 or 8 |
| Timestamp or duration | 8 |
| Fixed-size binary | Declared byte width |
| UUID logical type | 16 |
| String or variable binary | 8-byte length plus payload bytes |
| Struct | Sum of child value sizes |
| Variable list | 8-byte count plus sum of element sizes |
| Fixed-size list | Sum of element sizes |
| Map | 8-byte entry count plus sum of key and value sizes |
| Nullable value | 1-byte presence marker plus value size when present |

Nullable child fields and nullable list elements follow the same presence rule
recursively. An absent nullable container has only its presence byte; it has no
child or count bytes. Map keys are nonnullable. A table row has no extra framing
bytes beyond its fields. This is a sizing convention, not an output file format.

For variable values, planning uses the expected size under the normalized
generation rules. For example, uniform binary lengths 0 through 64 have an
expected size of 8 + 32 = 40 bytes before nullability. A nullable value with null
probability p has expected size 1 + (1 - p) × expected nonnull size.

Lengths, probabilities, and expectations must use exact integer or rational
arithmetic. Nested sizes must incorporate the selected profile, edge-case
weights, null rules, and length distributions. Unsupported correlated sizing
rules must be rejected rather than approximated silently. Sampling must not be
used to choose row counts in this initial design.

The target is a nominal logical byte budget. Actual generated logical bytes can
differ because variable values and nulls vary, and whole rows require rounding.
The generator must report target bytes, planned expected bytes, actual logical
bytes, and the difference. It must not claim that the target is an exact final
byte count or a compressed output size. It must not add or remove rows after
planning to chase a byte target.

Exact actual-byte targeting is a separate future mode because it requires a
different stopping or value-allocation policy. It is outside this specification.

## Deriving table row counts

By default, generate equal row counts in all tables. One allocation unit contains
one row from every table. If those rows together average 1 MB and the target is
1000 MB, generate 1000 rows per table.

Optional positive integer table ratios allow different relative row counts.
For example, a customer ratio of 1 and an order ratio of 10 put one customer and
ten orders in each allocation unit. A table can alternatively have a fixed row
count that does not grow with the target size.

Let:

- B be the target logical bytes.
- s[t] be the expected logical bytes per row of table t.
- r[t] be the positive integer ratio of scalable table t.
- f[t] be the row count of fixed table t.
- F = sum(f[t] × s[t]) over fixed tables.
- U = sum(r[t] × s[t]) over scalable tables.

Calculate allocation units K = floor((B - F) / U). Each scalable table receives
K × r[t] rows; each fixed table receives f[t] rows. Planned expected bytes are
F + K × U. Leave the remainder unallocated to preserve table ratios.

Reject B < F, U = 0, an empty dataset plan, and counts that exceed supported
integer ranges. The initial design requires at least one scalable table.
If keys or relationships require more rows than the plan supplies, fail with
the minimum feasible budget; do not silently increase the target or break ratios.

Example: customers average 100 bytes and orders average 50 bytes. With ratios
1 and 10, an allocation unit is 600 bytes. A target of 600,000,000 bytes produces
1,000,000 customers and 10,000,000 orders.

Plans must be deterministic and independent of the seed unless a future sizing
rule explicitly declares otherwise. For this version, the seed changes values,
not planned table row counts. Equivalent byte budgets supplied through scale
factor and explicit size must produce identical plans and data.

## Reproducibility and row addressing

Every table row has an internal zero-based logical row index. It does not need
to appear as a user column. Every generated value is addressed by:

`generation version, seed, table ID, field ID, row index, nested path, purpose, draw index`

Nested paths include element positions and child field IDs. Purpose separates
null decisions, lengths, values, edge-case selection, and relationship selection.
Variable-length arrays and rejection sampling must not consume another field's
random stream.

Use a specified counter-based or random-access pseudorandom algorithm. Do not
use a shared mutable random stream, platform-default hashing, or a library RNG
whose sequence may change without a generation-version change. Freeze the
algorithm, address encoding, range mapping, and known-answer vectors before the
first release. Benchmark candidate algorithms before making this choice.

The generation version defines all random algorithms, defaults, distributions,
rounding, string construction, and special-value handling. Dependency upgrades
must not silently change generated values. Record the software build separately
from this semantic generation version.

Normalize configuration with sorted object keys, explicit defaults, exact number
representations, and preserved declared field order. Reject duplicate keys and
unknown rules. Compute a fingerprint with a specified stable digest. Whitespace
and object key order must not change the fingerprint. Include all content rules
and schema information; exclude output paths and execution tuning.

Table and field IDs default to fully qualified schema paths; optional explicit
IDs can preserve identity across renames. No schema-change stability is promised
in the initial contract. Adding a column can change row sizes, row counts, and
the dataset fingerprint even if existing value streams remain addressable.

Identical logical data means identical row-indexed values, including nulls,
collection order, floating-point bit patterns, and decimal unscaled values.
Map entry order must also be deterministic. File bytes and physical row order
are not part of this guarantee. Retrieving stable row order requires logical
row indices or an explicit ordering key; table scans do not imply ordering.

## Stability when size increases

For unchanged schema, rules, seed, and generation version, increasing target
size extends each scalable table. Existing logical row indices keep their values.
The target byte budget and final table row counts must not enter a field's value
address or its value-generation domain.

Normalizing a distribution against the final row count, or choosing foreign keys
from the entire final parent table, would violate this property. Such rules are
not supported by the initial design. Cardinality domains must be explicit or
otherwise independent of the final target size.

## Datatypes and value coverage

The core type model must support the following families. Every type has a
versioned profile with documented default domains and configurable valid limits.

| Family | Required valid varieties |
| --- | --- |
| Integers, signed and unsigned, 8 through 64 bits | Zero, valid boundaries, signs where supported, repeated and varied values |
| Float32 and Float64 | Zero, signed zero, finite signs, fractions, small and large magnitudes; optional subnormal and nonfinite values |
| Decimal128 and Decimal256 | Exact declared precision and scale, zero, signs, representable boundaries |
| Boolean | Balanced, biased, constant true or false |
| UTF-8 strings | Empty, short and long, ASCII, Unicode, whitespace, quotes, delimiters, line breaks |
| Binary and fixed-size binary | Zero bytes, arbitrary byte patterns, empty where valid, length boundaries |
| Dates, times, timestamps, durations | Valid boundaries within configured domains, before and after epoch where applicable, leap days, declared units |
| UUID | Deterministic valid values with an explicit logical representation |
| Struct, list, fixed-size list, map | Recursive combinations, nullable containers and children where valid, empty and singleton variable collections |

Timestamp timezone metadata must be explicit. Generation must use fixed instant
ranges and arithmetic; local machine timezone and changing timezone rules must
not affect values. If local-calendar generation is later supported, pin its
timezone rules as a generation input. Use integer units for temporal values and
unscaled integers for decimals. Specify float construction and arithmetic so
results do not depend on platform math-library behavior.

Support three profiles: `typical`, `edge`, and `mixed`. The mixed profile defaults
to an ordered 20-position cycle with one edge slot and nineteen typical slots
per field. Seed-derived field offsets rotate the cycle without using total row
count. Edge slots traverse a versioned, type-specific valid-case catalog.
Planning must account for this mixture in expected sizes.

Random typical values alone do not establish coverage. A deterministic edge
schedule must exercise applicable cases when enough rows exist. Report cases
that the planned dataset cannot cover. Nullability, precision, length limits,
uniqueness, and relationships take precedence over an edge-case schedule;
inapplicable cases must be reported and skipped deterministically.

Different seeds should ordinarily produce different typical values; fixed,
constant, or exhaustively constrained fields need not differ. Nonfinite floats
require explicit opt-in and a compatible sink. Invalid values are excluded;
malformed-data testing would be a separate mode.

## Complex types and constraints

Null collections, empty collections, and collections containing null elements
are distinct values. A null struct is distinct from a present struct whose
children are null. Nested values use the same reproducibility and sizing rules
as top-level fields.

Maps must have unique, nonnull keys within each row. Constrain requested map
lengths to the available key domain before generation. Specify a canonical key
equality rule and deterministic entry ordering. Use bounded deterministic key
selection rather than an unbounded retry loop.

Generation must bound schema depth, collection lengths, and maximum possible
row bytes. Reject recursive schema definitions and rules whose bounds cannot
be validated. A configured batch limit smaller than the maximum row must fail
early or use an explicitly documented single-row allowance; it must not produce
different values to fit memory.

Support uniform values, constants, finite weighted choices, explicit cardinality,
sequences, and a deterministic weighted hot set for skew. General Gaussian or
Zipf implementations can follow once their cross-platform arithmetic is frozen.
Do not interpret column names as business semantics without explicit rules.

Primary keys must be unique and nonnull. Prefer sequences or bijective mappings
of row indices to valid domains rather than storing all previous keys. Reject
plans exceeding a key domain's capacity. Random values and UUIDs alone are not
a uniqueness guarantee. For the initial release, restrict unique generators to
domains with a defined direct construction; reject unsupported combinations.

Foreign keys reference a declared unique parent key and must preserve size
extension stability. For scalable parent and child ratios rP and rC, child row i
may reference the first rP × (floor(i / rC) + 1) parent rows. Select a parent
within this eligible prefix using the child's deterministic stream. For fixed
parents, select within their fixed key domain. Derive the parent key directly
from its logical row index without loading the parent table.

This rule guarantees that eligible parents exist for every complete allocation
unit and that old references remain unchanged at larger sizes. It does not
promise uniform references across the final parent table. A fixed child that
references a scalable parent requires an explicit constant parent-prefix limit
and plan validation that this prefix exists. Reject cyclic relationship graphs
and relationships outside these supported policies in the initial release.

Derived fields may reference fields in the same row through a restricted,
versioned expression model. Dependency graphs must be acyclic. Initially allow
only expressions with provable datatype, range, and sizing behavior; arbitrary
scripts, current-time functions, and external lookups are out of scope.

## Planning and execution

Planning must happen before publishing any data. Its output includes normalized
schema and defaults, configuration fingerprint, generation version, target bytes,
expected row sizes, table ratios, row counts, expected bytes, unallocated budget,
coverage limitations, and validated output-type mappings.

Execution generates independent row ranges in bounded batches. Memory must be
bounded by configured workers, batch limits, and sink buffers rather than total
dataset size. Work scheduling must support direct generation of a distant row
range without replaying earlier rows. Use checked arithmetic for byte sizes,
offsets, counts, and nested allocations; support at least unsigned 64-bit logical
row addressing and reject unsupported sink limits before writing.

Resume records identify the generation fingerprint, target bytes, table, and
completed nonoverlapping row ranges. A retry must not duplicate already
published rows. The run must refuse a mismatched configuration. Resume must be
implemented and verified for each enabled sink; table-format publication needs
an idempotent run/range identity rather than assuming append is safe.

The initial generation model must permit multi-process execution by assigning
disjoint row ranges without shared random state. A cluster scheduler is outside
the first release. No fixed throughput claim is made until representative scalar
and nested schemas are benchmarked.

## Outputs and repository integration

Add a separate synthetic core generator beside the existing TPC engines. Keep
schema planning, logical sizing, row addressing, and value generation independent
of cloud and file libraries. An Arrow adapter produces nested record batches;
the shared CLI orchestrates sinks and execution.

Reuse existing Parquet, S3, staging, Iceberg, and Delta components only after
verifying their handling of synthetic schemas and complex types. The default
output should be Parquet. Iceberg and Delta support requires an explicit
type-compatibility matrix and tests; availability for TPC schemas is insufficient.
CSV may encode complex values as documented JSON cells. Unsupported types,
lossy conversions, and representations that change logical values must fail
planning unless the user supplies an explicit compatible schema mapping.

Partition columns must be configured for the supplied schema. TPC-specific
partition rules must not be applied automatically. Warn about estimated high
partition counts without changing generated values. Partitioning, compression,
file size, and staging choices are execution settings, not generation inputs.

A completion manifest records the normalized configuration and fingerprint,
generation version, seed, target and expected logical bytes, actual logical
bytes, per-table rows, coverage results, completed ranges, and output references.
Logical checksums use a versioned canonical value encoding and fixed logical
row ranges, then combine range digests in table and range order. Their range
boundaries must not depend on physical files or workers. Specify the encoding,
digest algorithm, and known-answer vectors before release.

## Acceptance criteria

1. Repeated runs with identical semantic inputs produce identical per-table
   counts, row-indexed values, actual logical byte totals, and logical checksums.
2. Different thread counts, batch sizes, file layouts, staging limits, and
   supported sinks preserve logical values and checksums.
3. Generating disjoint row ranges and assembling them by logical index matches
   generation of the complete range, including nested values and nulls.
4. Restart and resume match an uninterrupted run without duplicated or missing
   rows for every supported sink.
5. Increasing the target preserves existing row values and supported foreign keys.
6. The 1 MB combined-row example yields 1000 rows per table for a 1000 MB target.
   Weighted and fixed-table examples obey the same specified allocation formula.
7. Equivalent scale-factor and explicit-byte inputs produce identical data.
   Fractional scales, unit boundaries, and rounding have known-answer tests.
8. Supported primitive and nested types satisfy nullability, precision, key,
   length, and coverage rules. Unsupported sink mappings fail before publication.
9. Tiny budgets, impossible uniqueness, invalid map domains, cyclic schemas or
   relationships, excessive nesting, and arithmetic overflow fail with useful
   diagnostics rather than silently changing the plan.
10. Planning succeeds throughout SF0.1 to SF100000 for feasible schemas. Large
    row-range tests verify direct addressing and counts without materializing
    the entire dataset; full SF100000 output is a separate capacity benchmark.
11. Known-answer values and checksums agree across supported platforms and
    release builds. Changing generation semantics requires a new version.
12. Variable-length tests independently calculate actual logical bytes and show
    the reported difference from the nominal target. Fixed-width, nonnullable
    examples match their planned bytes apart from allocation-unit rounding.

## Delivery sequence

First freeze the canonical type model, normalized configuration, random-address
algorithm, logical value encoding, and known-answer vectors. Then implement
sizing and row planning, followed by primitive and recursive generators with
Parquet output. Add supported constraints and relationships, then validate S3,
Iceberg, Delta, partitioning, and resume behavior. Benchmark throughput, memory,
and file counts for representative schemas before setting operational defaults.

The first release excludes exact compressed-size targeting, exact actual-byte
targeting, realistic business semantics inferred from names, invalid-data modes,
arbitrary user scripts, unrestricted recursive schemas, and a cluster scheduler.
