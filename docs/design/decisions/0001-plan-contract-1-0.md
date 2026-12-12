# 0001 Plan contract 1.0 and the value PRNG

## Context

The Rust engine and the Python reference generator must make the same bytes from the same
`plan.json`. Until now `plan.json` was a hand-built dict (format 0.7) and verification used its own
ad-hoc SHA-256 hashing per cell.

## Decision

- `plan.json` is the Pydantic model `workload_models.plan.Plan`, format
  `workload-data-generator.plan/1.0`. Readers refuse another major and a newer minor. Integers
  beyond ±2^53 are JSON strings; value texts in the plan are unquoted.
- Values come from SplitMix64 mixing (`sm`) over per-(column, purpose) stream keys, which are the
  first 8 bytes of a SHA-256 of length-prefixed names. Bounded integers use the high bits of a
  64x64 (or 128x128) multiply; probabilities are exact fractions compared on integers. Defined in
  `docs/design/generator-semantics.md`.
- Canonical CSV quotes empty strings (`""`) so an empty string is never read back as null; sizing
  counts those two bytes.

## Consequences

- SHA-256 runs once per (column, purpose), not per cell; a cell costs a few multiplies. Philox was
  not needed: SplitMix64 is bijective, simple to port and fast enough until the Stage C
  benchmarks say otherwise (a change then means a new generator version and new vectors).
- Multiply-shift bounding has a bias below n / 2^64, accepted for exact reproducibility without
  rejection loops.
- Planned sizes of tables with strings that can be empty grew slightly (benchmarks: < 0.1% fewer
  rows at the same target).
