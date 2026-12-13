# 0002 Result-size solver (L1, L2) without floats

## Context

History templates carry the customer's result rows and rows scanned. spec-v2 asks for literal
weights, range coverage and join fan-out solved from them. The solver runs inside the planner, so
it must be deterministic and exact (no floats in planning arithmetic), and its outputs must be
exact numbers in `plan.json`.

## Decision

- **Model.** Only queries whose result is their qualifying rows are modeled: one SELECT with
  inner joins along generated foreign keys forming a tree from one root table, and no aggregate,
  DISTINCT, LIMIT, window, subquery or set operation (`QueryAnalysis.row_query`). Result rows =
  rows(root) × the product of the predicates' selectivities (independence). Targets are
  selectivities on the root: the customer's result rows / the customer's root row count (given,
  table statistics or history estimate). At the planned size the target is that selectivity times
  the planned root rows.
- **Variables.** The mixture weight of each workload literal (and LIKE pattern) a modeled query
  uses, and the upper bound of a uniform column's domain (range coverage; the lower bound stays).
  Values from column statistics, value-joined columns, keys and calendar columns are not changed;
  calendar predicates are counted exactly over the calendar's days. Join fan-out is not a
  variable: foreign keys are uniform and never orphaned, so each root row joins one row of each
  parent at every size, and only null foreign keys reduce a join.
- **Method.** 32 sweeps in a fixed order. Each constraint asks each of its k free factors for the
  k-th root of target / estimate (an integer root on a 2^-32 grid); each variable takes the
  run-weighted lower median of what it was asked (the L1 minimizer of the log-ratio error).
  Weights are floored to multiples of 2^-32 (at least 2^-32), so mixture denominators stay
  powers of two; a column's weights are scaled down when they sum above 1. Domain bounds are
  found by bisection on the side where coverage is monotone.
- **Report.** `plan.json` (format 1.2) carries, per template, the target, the estimate and a
  status: solved (estimate within 10%), compromise, or not_modeled with a reason. `verify_data`
  adds the actual rows and |ln((actual + 1) / (target + 1))| per template and their median.
- **L2.** Rows scanned are reported, not solved: generated files have no pruning layout, so a
  scan reads every row.
- **Acceptance.** The error is reported and does not change `ok` of `verify_data` (threshold: see
  the amendment below).

## Consequences

- Plain SQL plans and history plans without result rows change only in their format line.
- Observed result rows are part of the configuration fingerprint when they drive the solver.
- Literal weights can become small (down to 2^-32): literals of witnessed queries still exist
  through their witness rows; literals of less-run variants may not appear in small data.
- Not modeled yet: LIKE without a pattern entry, key and foreign-key literals, joins that are not
  generated foreign keys, several YEAR() values, and jointly constrained ranges (the Hydra-style
  region LP of spec-v2). OR, NOT and string ranges: see the amendment.

## Amendment (2026-12): OR, NOT, string ranges, acceptance threshold

- **OR.** The analyzer keeps each OR's branches (the first branch's predicates still give the
  witness rows). An OR factor is 1 - product over branches of (1 - the branch's selectivity),
  branches independent. An OR whose branches are each one literal filter on the same column is
  one literal factor over the union of their mixture entries (exact; entries are disjoint). To
  solve, an OR shares its correction among its branches so that each keeps the same factor r of
  its miss chance (1 - want = r^k times the product of the branches' miss chances, r on the 2^-32
  root grid); a branch shares its own correction among its free factors like a constraint. An OR
  with a branch that is more than filters on single columns (a join, a column comparison, an OR
  inside it) is not modeled.
- **NOT.** `<>`, NOT IN and NOT LIKE give a factor for the rows that avoid the values:
  (1 - null fraction) * (1 - the matching entries' weights - the background's chance of hitting a
  value). The background's chance is exact for uniform values, strings and booleans and 0 where it
  is not modeled (distinct, float, binary, LIKE over the background). The matching entries' weights
  are its variables: they are solved down (or up) toward the rest. NOT LIKE literals have no
  mixture entry, so such a factor is estimated, not solved.
- **IN lists** were already one literal factor over their entries.
- **String ranges.** A range on a string column (no distinct, no LIKE pattern entries) is counted
  exactly: the value entries inside the range, and the share of background strings (length uniform
  in its bounds, characters uniform in ALNUM) inside it, compared byte by byte like DuckDB's
  VARCHAR. It is not a variable: other factors of the query take the correction. Engines with
  other collations may count differently.
- **Join fan-out.** Each child row still has one parent. Since plan format 1.4 a foreign key's
  parents can be skewed (tiers over a seeded rank permutation, generator-semantics.md 4.2): fact to
  dimension foreign keys get a default skew, and column statistics (distinct count, frequent
  values) shape it. The skew is not correlated with parent filters, so the expected share of
  children whose parent passes a filter is still the filter's selectivity: the solver's model is
  unchanged for them.
- **Correlated parents (amended, plan format 1.5).** History often shows a filtered parent group
  with far more (or fewer) children than its share of parents (5% of customers placing 30% of
  orders). When a query rooted at the child filters a mixture column of a parent joined directly
  through a skewed foreign key, each literal of that column gets a second variable: its
  child-weighted share `v`, next to its parent share `w`. Parent-only queries ask for `w`, joined
  ones for `v`. The generator then gives the column a weight per tier (mixture `by_tier`,
  generator-semantics.md 4.6) with `sum p_i x_i = w` and `sum s_i x_i = v` (`p_i`, `s_i`: the
  tier's shares of parents and children). Each literal's tier weights are a mix of its two extreme
  allocations within the tiers' remaining room (busiest tiers first, quietest first), so every `v`
  between them is reached exactly; one outside is clamped each sweep (a compromise, reported).
  Targeted literals are placed first, the others at their parent share spread as evenly as the
  room allows. Tier weights are floored to the 2^-32 grid. A column joined through several skewed
  relationships is correlated with the first by id; joins through others see `w`. Not modeled:
  parents two joins away, `<>` / NOT IN on a correlated column, changing the tiers themselves (the
  default or statistics-derived tiers bound how far `v` can move: with the default tiers 5% of
  parents can hold at most about a third of the children, and 10% at least about 5.6%).
  Uniform foreign keys (`fk_skew="uniform"`) are never correlated.
- **Acceptance threshold.** A template passes when |ln((actual + 1) / (target + 1))| <= ln 2
  (actual within a factor of two of the target); a run passes when the median over its targeted
  templates does. `verify_data` reports `acceptance` (pass / warn) per template and for the run,
  with `threshold_abs_log_ratio`; it never changes `ok`. ln 2 is a conservative default: the
  synthetic tests are far inside it (median 0.004); it can be tightened once customer history has
  been measured.
