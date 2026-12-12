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
- **Acceptance.** The threshold of acceptance criterion 10 is still open in spec-v2. The error is
  reported and does not change `ok` of `verify_data`.

## Consequences

- Plain SQL plans and history plans without result rows change only in their format line.
- Observed result rows are part of the configuration fingerprint when they drive the solver.
- Literal weights can become small (down to 2^-32): literals of witnessed queries still exist
  through their witness rows; literals of less-run variants may not appear in small data.
- Not modeled yet: OR, NOT, LIKE without a pattern entry, key and foreign-key literals, range
  predicates on strings, joins that are not generated foreign keys, several YEAR() values, and
  jointly constrained ranges (the Hydra-style region LP of spec-v2).
