# Generator semantics

What a generator must produce for a `plan.json` of format `workload-data-generator.plan/1.x`.
Every generator (the Python reference, the Rust engine) follows this page bit for bit: the same
plan gives the same values, nulls and CSV bytes, whatever the language, thread count or row range.

The plan's fields are defined by the models in `packages/workload-models/src/workload_models/plan.py`
(JSON Schema: `packages/workload-models/schemas/plan.schema.json`). This page defines what they mean
for the data.

Status: frozen with plan format 1.0; plan format 1.1 adds nested values (4.7, 6.1) and changes
nothing else; 1.2 adds result-size reports to the query templates and changes nothing here; 1.3
allows a `mixture` as a nested node's generator (4.7) and changes nothing else; 1.4 adds skewed
foreign keys (4.2); 1.5 adds a mixture's `by_tier` (4.6) and changes nothing for mixtures without
it. A change to anything here changes generated data: it needs a new generator version
and new known-answer vectors.

## 1. Notation

- All integers are exact. `u64` arithmetic wraps modulo 2^64; nothing else wraps.
- `a >> k`, `a ^ b`, `a & b` are the usual bit operations on non-negative integers.
- `le64(b)`: the unsigned integer of 8 bytes `b`, little-endian.
- `utf8(s)`: the UTF-8 bytes of text `s`.
- Rows are numbered from 0. A table has `rows` rows: `0 .. rows-1`.
- `seed` is the plan's `seed` string (an unsigned 64-bit integer in decimal).
- Table names are `tables[].name`; column names are `tables[].columns[].name`.

## 2. Random draws

### 2.1 Mixing function

```
GAMMA = 0x9E3779B97F4A7C15

mix(z):                      # SplitMix64 finalizer, on u64
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
    z = (z ^ (z >> 27)) * 0x94D049BB133111EB
    return z ^ (z >> 31)

sm(z) = mix(z + GAMMA)       # one SplitMix64 step; a bijection on u64
```

### 2.2 Stream keys

A stream is named by a list of texts. Its key is a u64:

```
enc(s)          = le64-bytes(len(utf8(s))) ‖ utf8(s)       # length-prefixed
key(p1, ..., pn) = le64(SHA-256(enc("wdg-gen/1") ‖ enc(p1) ‖ ... ‖ enc(pn))[0:8])
```

`le64-bytes(n)` is `n` written as 8 bytes, little-endian. Keys are computed once per
(column, purpose), not per row.

| Stream | Key |
|---|---|
| null decision of a column | `key(seed, table, column, "null")` |
| mixture entry choice | `key(seed, table, column, "choice")` |
| length of a string or binary | `key(seed, table, column, "length")` |
| value | `key(seed, table, column, "value")` |
| `_` fill of a LIKE pattern | `key(seed, table, column, "fill")` |
| length of the i-th distinct string | `key(seed, table, column, "distinct_length")` |
| characters of the i-th distinct string | `key(seed, table, column, "distinct_value")` |
| parent row of a foreign key | `key(seed, table, relationship, "parent")` (`relationship` is the generator's relationship id) |
| hot-rank permutation of a skewed foreign key | `key(seed, table, relationship, "hot")` |

All columns of one relationship share its parent-row stream, so a multi-column foreign key
references one parent row.

### 2.3 Draws

The `i`-th draw (i = 0, 1, ...) of stream `K` at row `r`:

```
draw(K, r, i) = sm(sm(K ^ sm(r)) + i)
```

### 2.4 Bounded integers

`bounded(n, K, r, i)` is an integer in `[0, n)`, for `1 <= n <= 2^128`:

- if `n <= 2^64`: `x = draw(K, r, i)`; result `(x * n) >> 64`. Uses draw `i`.
- else: `x = draw(K, r, i) * 2^64 + draw(K, r, i+1)`; result `(x * n) >> 128`. Uses draws `i` and
  `i+1`.

The products are exact (up to 192 or 256 bits). A plan needing `n > 2^128` is refused.

`chance(p/q, K, r, i)` (an exact fraction in lowest terms, `0 <= p/q <= 1`) is true iff
`bounded(q, K, r, i) < p`.

## 3. The value of a cell

The value of column `c` of table `t` at row `r` is decided in this order:

1. **Witness cell.** If `witnesses[t]` has an entry with `row == r` whose `cells` has `c`:
   - `{"value": v}`: the value is `v` (section 6 says how to read it);
   - `{"null": true}`: null;
   - `{"ref": {"table", "row", "column"}}`: the final value of that cell (recursively).
2. **Null decision.** A row that has an entry in `witnesses[t]` is a witness row: its cells are
   never null (except pinned nulls, above). Otherwise, if the column's `null_fraction` is above 0,
   the cell is null iff `chance(null_fraction, key(seed, t, c, "null"), r, 0)`.
3. **Generator.** Otherwise the column's `generator` gives the value (section 4).

"Final value" of a cell always means the result of these three steps.

## 4. Generators

`K_len`, `K_val`, `K_choice`, `K_fill` are the column's streams from 2.2.

### 4.1 Keys

- **`key_int`** (`literals`): with `L` the sorted, distinct literals (only the first `rows` of them
  if there are more), and `m = |L|`:
  - the j-th literal (0-based) is at row `floor(j * rows / m)`;
  - every other row `r` takes the `(r - d)`-th positive integer not in `L` (0-based), where `d` is
    the number of literal rows before `r`.

  Unique; every literal exists. Reference: `workload_planner.plan.keys.IntKey`.
- **`key_string`** (`width`): `r + 1` in decimal, left-padded with `0` to `width` characters.
  `literals` are recorded but not placed in this version (the planner marks queries that need
  them `at_risk`).
- **`key_uuid`**: `lo = sm(K_val ^ sm(r))`, `hi = sm(lo ^ K_val)`; the UUID is the 128-bit number
  `hi * 2^64 + lo`. `lo` is a bijection of `r`, so the keys are unique. No version or variant bits
  are set.
- **`key_from_parent`** (`parent`, `parent_column`): the final value of `parent_column` at row `r`
  of `parent`.
- **`composite_key_component`** (`position`; `parent`, `parent_column` when the component is a
  foreign key): with `n = rows`, `n_lead` the leading component's parent rows (or `n` if the
  leading component is not a foreign key), and the constructions of
  `workload_planner.plan.keys`:
  - position 0: the final value of `parent_column` at parent row `lead_row(r, n, n_lead)`, or `r + 1`
    when the component is not a foreign key;
  - position k > 0: `v = composite_components(r, n, n_lead, sizes)[k-1]`, where `sizes[j]` of the
    later components is `0` for a component of the leading component's relationship, its parent's
    `rows` for another foreign key, and none (unbounded) for a non-key component. The value is the
    final value of `parent_column` at parent row `v` for a foreign key, else `v`.
- **`key_unsupported`**: no construction. A generator refuses the plan.

### 4.2 Foreign keys

**`foreign_key`** (`relationship`, `parent`, `parent_column`, `distribution`): the parent row is the
witness row's `fk_rows[relationship]` if the row is a witness row that has it, else
`parent_row(r)` below, with `K = key(seed, t, relationship, "parent")` and `n` the parent's rows.
The value is the final value of `parent_column` at that parent row. `orphan_rate` is 0 (other
values are refused by the contract). All columns of one relationship have the same
`distribution`.

- **`"uniform"`**: `parent_row(r) = bounded(n, K, r, 0)`.
- **`{"kind": "tiers", "tiers": [{"parents": f_i, "share": s_i}, ...]}`** (plan format 1.4): the
  parent rows are ranked by a seeded permutation and the ranks cut into tiers in order (the first
  tier is the hottest). The fractions `f_i` (each above 0) and `s_i` (each at least 0) each sum
  to 1. For `n <= 2^63`:

  ```
  F_i  = f_1 + ... + f_i                      # exact
  B_0  = 0;  B_i = min(n, ceil(F_i * n));  B_k = n
  live = the tiers i with B_i > B_(i-1) and s_i > 0, in order
  if live is empty:  rank = bounded(n, K, r, 0)
  else:
      S = sum of s_i over live;  w_i = s_i / S          # exact
      D = lcm of the denominators of the w_i
      T_j = (w_1 + ... + w_j) * D over live, in order
      u = bounded(D, K, r, 0);  i = the first live tier with u < T_j
      rank = B_(i-1) + bounded(B_i - B_(i-1), K, r, 2)     # draw 2: D may use draws 0 and 1
  parent_row(r) = (a * rank + b) mod n
  ```

  The permutation `rank -> row` is affine with constants fixed per relationship, so hot parents are
  spread over the whole key range: with `H = key(seed, t, relationship, "hot")`, `b =
  draw(H, 0, 1) mod n`, and `a` the first of `1 + (draw(H, 0, 0) mod (n - 1))`, then `a + 1`, ...
  (after `n - 1` comes `1`) with `gcd(a, n) = 1` (`a = 1`, `b = 0` when `n = 1`). Products are
  exact (`a * rank < 2^126`). A plan with skewed parents above `2^63` rows is refused. Tiers that
  hold no parent at this size (a small parent table) or have share 0 take no children; a tier
  with share 0 makes its parents childless (except witness pins).

### 4.3 Calendar

- **`calendar_sequence`** (`start`): the date `start + r days`. (`end` is informational.)
- **`calendar_part`** (`source`, `part`): computed from the source column's date `d` at row `r`:
  its witness-pinned value if pinned (null if pinned to null), else its generated date (its null
  decision is not applied). Parts: `year`; `month` 1-12; `day` 1-31; `quarter` 1-4;
  `day_of_week` 0 = Sunday .. 6; `month_seq = (year - 1900) * 12 + month - 1`;
  `quarter_seq = (year - 1900) * 4 + (month - 1) // 3`;
  `week_seq = (d - 1900-01-01 in days) // 7 + 1`.

### 4.4 Uniform values

Bounds are inclusive. `U(n) = bounded(n, K_val, r, 0)` (with the wide form when `n > 2^64`).

- **`uniform_int`**: `min + U(max - min + 1)`.
- **`uniform_decimal`** (`scale` s): `units = (max - min) * 10^s` (an integer: the contract requires
  bounds that are multiples of `10^-s`); value `min + U(units + 1) / 10^s`.
- **`uniform_float`**: `x = draw(K_val, r, 0) >> 11`; in IEEE-754 binary64 with round-to-nearest-even
  and no fused multiply-add: `t = x * 2^-53` (exact), `v = (max - min) * t + min`, computed as
  `fl(fl(fl(max - min) * t) + min)`. For a `float32` column the value is `v` rounded to binary32
  (nearest, ties to even).
- **`uniform_date`**: `min + U(days from min to max + 1)` days.
- **`uniform_timestamp`** (unit `second`): `min + U(seconds from min to max + 1)` seconds.
- **`uniform_time`**: `min + U(seconds from min to max + 1)` seconds.
- **`bool`**: true iff `chance(p_true, K_val, r, 0)`.
- **`uuid`**: `hi = draw(K_val, r, 0)`, `lo = draw(K_val, r, 1)`; the UUID `hi * 2^64 + lo`.
- **`string`** (`length`, alphabet `alnum`): `string_at(K_len, K_val, r)`, with

  ```
  ALNUM = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

  string_at(Kl, Kv, r):
      L = length.min + bounded(length.max - length.min + 1, Kl, r, 0)
      out = ""
      for j in 0, 1, ... while len(out) < L:
          x = draw(Kv, r, j)
          repeat 10 times while len(out) < L:
              y = x * 62
              out += ALNUM[y >> 64]
              x = y mod 2^64
      return out
  ```

  `semantic` does not change values. `pool: "domain_group"` does not change values in this
  version: joins on such columns find matches through witness rows.
- **`binary`** (`length`): `L` as for strings, from `K_len`; bytes `j*8 .. j*8+7` are the
  little-endian bytes of `draw(K_val, r, j)`, cut to `L` bytes.
- **`default_complex`** (`type`, plan format 1.0): the JSON text `[]` for `list`, `{}` for `map`
  and `struct`. Planners of format 1.1 write the nested generators of 4.7 instead.

### 4.5 Distinct values

A `uniform_int`, `uniform_decimal`, `uniform_date`, `uniform_timestamp` or `string` generator with
`distinct = n` takes one of `n` values: `i = bounded(n, K_val, r, 0)`, then

- numbers, dates, timestamps: with `S` the number of steps (units, days or seconds) from `min` to
  `max`, the value is `min + s` steps, where `s = i mod (S + 1)` if `n > S`, else
  `s = (i * S) // max(1, n - 1)`;
- strings: `string_at(key(seed, t, c, "distinct_length"), key(seed, t, c, "distinct_value"), i)`.

### 4.6 Mixtures

**`mixture`** (`entries`, `background`): entries have exact weights `w_1 .. w_k` (sum at most 1);
the background takes the rest. With `D` the least common multiple of the weights' denominators,
`T_j = (w_1 + ... + w_j) * D` and `u = bounded(D, K_choice, r, 0)`:

- the first entry `j` with `u < T_j` is chosen; if none, the background.
- **value entry** `{"value": v}`: the value is `v` (read as in section 6).
- **pattern entry** `{"pattern": p}` (SQL LIKE): `p` read left to right; the first `%` becomes the
  background's value at row `r` (as text), any later `%` becomes nothing, the j-th `_` (0-based)
  becomes `ALNUM[bounded(62, K_fill, r, j)]`, and every other character is itself.
- **background**: the background generator's value at row `r`, with the column's own streams.

**`by_tier`** (plan format 1.5; columns only, not nested nodes): `{"table": child, "relationship":
rel, "weights": [[...], ...]}` names a skewed foreign key (`tiers`, 4.2) of table `child` that
references this table, and gives one row of weights per tier of its distribution, one weight per
entry (each row sums to at most 1). The weights used at row `r` are the row of `r`'s tier instead
of the entries' own weights (which then state the column's overall share, informational); `D`,
`T_j` and `u` are computed from that row as above, with the same `K_choice`. The tier of parent
row `r` (`n` rows) is the tier of its hot rank: with `a`, `b` the permutation constants of `rel`
(4.2, `H = key(seed, child, rel, "hot")`) and `a^-1` the inverse of `a` modulo `n`,

```
rank = ((r - b) mod n) * a^-1 mod n          # 0 when n = 1
tier = the first i with rank < B_i           # B_i of 4.2 at n, for all tiers (live or not)
```

so a tier's parents are exactly the parents that tier's children pick. The planner uses it to
give a filtered parent group more (or fewer) children than its share of parents (decision 0002).

### 4.7 Nested values

A **`list`**, **`map`** or **`struct`** generator makes a nested value out of **nodes**: a list's
`element`, a map's `key` and `value`, each of a struct's `fields`. A node has a type label (`type`),
a `null_fraction` and a `generator`: one of 4.4 and 4.5, a `mixture` (4.6; plan format 1.3), or
again a `list`, `map` or `struct`; no keys.

**Streams.** Every node has a path, a list of texts: the column is the empty path; a list's element
adds `"element"`, a map's key `"map_key"` and its value `"map_value"`, a struct field named `f` adds
`"field"`, `f`. A node's streams are `key(seed, t, c, path..., purpose)` with the purposes of 2.2;
for the column (empty path) these are the column's own streams.

**Positions.** A node is evaluated at a position `p`, a u64. The column at row `r` is at `p = r`.
Wherever 4.4 and 4.5 say row `r`, a node's generator uses `p` and the node's streams.

- **Mixture node** (plan format 1.3): 4.6 at position `p` with the node's streams: `u` is
  `bounded(D, key(.., path.., "choice"), p, 0)`, a pattern's `_` fills use
  `key(.., path.., "fill")`, a pattern's `%` and the background use the background generator at
  `p` with the node's streams. Entry values are read as values of the node's type (section 6).
  Planners write these for workload literals that filters compare a struct field, a list element,
  a map key or a map value with.
- **Node value** at `p`: null iff its `null_fraction` is above 0 and
  `chance(null_fraction, key(.., path.., "null"), p, 0)`; else its generator's value at `p`. The
  column itself has no null decision of its own here: section 3 decides its nulls.
- **`list`** (`length`, `element`): `n = length.min + bounded(length.max - length.min + 1, K_len, p, 0)`;
  element `j` (`0 <= j < n`) is the element node at position `child(p, j) = (sm(p) + j) mod 2^64`.
  An empty list (`n = 0`) is not null.
- **`map`** (`length`, `key`, `value`): `n` as for lists. Entry `j` has the key node at `child(p, j)`
  and the value node at the same position. Entries are taken in order of `j`; an entry whose key has
  the same canonical text (section 6) as an earlier entry's is left out, so a map has at most `n`
  entries and its keys are unique. Keys are never null (`key.null_fraction` is 0) and never nested.
- **`struct`** (`fields`): every field, in order, is its node at position `p`.

A witness `value` cell on a nested column holds the column's canonical JSON text (6.1) and is
written as it is.

## 5. Chunks and files

A table's rows are split into `chunks.count` chunks of `chunks.rows_per_chunk` rows: chunk `k` holds
rows `k * rows_per_chunk .. min(rows, (k + 1) * rows_per_chunk) - 1`. Values depend only on
(plan, table, column, row): any chunk, or any row range, is generated without the rows before it,
and the thread count, chunk order and machine do not change any byte.

Files: chunk `k` of a table is `<table>/part-<k:05>.csv` (five digits or more) under the output
folder, where `<table>` is the table name with every byte outside `[A-Za-z0-9._-]` written as `%XX`
(upper-case hex), and `.` / `..` written as `%2E` / `%2E%2E`.

## 6. Canonical CSV

Matches `sizing.canonical_csv` in the plan, which is also the unit of the planned sizes.

- One line per row, rows in row order, no header. Fields are separated by `|`; every line ends with
  `\n` (also the last).
- **Null** is the empty field.
- A non-null value is written as its **text** (below), quoted when the text is empty or contains `|`,
  `"`, CR or LF: `"` + text with every `"` doubled + `"`. So an empty string is `""`, never the
  empty field.

Texts by column type (the plan's `columns[].type`):

| Type | Text |
|---|---|
| `int8` .. `int64`, `uint8` .. `uint64` | base 10, `-` for negatives, no leading zeros |
| `decimal(p,s)` | the exact value in plain notation with exactly `s` fraction digits (none and no `.` when `s` = 0); `-` only for negatives |
| `float64` | shortest text that reads back as the same binary64, the closest such text, and on a tie between two the one with an even last digit (as Python `repr`); plain notation when the decimal exponent `e` (value = d.ddd × 10^e) satisfies -4 <= e < 16, with `.0` when there are no fraction digits; else `d[.ddd]e±XX` with at least two exponent digits |
| `float32` | as `float64`, with the shortest text that reads back as the same binary32 (same tie rule) |
| `bool` | `true` or `false` |
| `date` | `YYYY-MM-DD` |
| `timestamp`, `timestamptz` | `YYYY-MM-DD HH:MM:SS`, with `.ffffff` only when there are microseconds |
| `time` | `HH:MM:SS` |
| `uuid` | 8-4-4-4-12 lowercase hex of the 128-bit number |
| `binary`, `binary(n)` | lowercase hex, two digits a byte |
| `char(n)`, `varchar(n)`, `string` | the string itself |
| `list<..>`, `list<..>[n]`, `map<..>`, `struct<..>` | JSON text (6.1) |

Loading: an empty field is null and `""` is the empty string. Readers that turn quoted empty fields
into null by default must be told not to (DuckDB: `allow_quoted_nulls=false`). Binary columns are
hex text: load them as text and decode (DuckDB: `unhex`).

### 6.1 JSON text of nested values

No whitespace anywhere. A null node is `null`.

- **list**: `[` + the elements' texts joined by `,` + `]`; an empty list is `[]`.
- **map**: `{` + the entries joined by `,` + `}`, in the order of 4.7; an entry is the JSON string
  of its key's canonical text (a string also for number, boolean and date keys), `:`, and its
  value's text. An empty map is `{}`.
- **struct**: `{` + every field, in declaration order, as the JSON string of its name, `:`, and its
  value's text (`null` when null) + `}`.
- **int**, **decimal**, **float** and **bool** values: their canonical text from the table above, as
  a JSON number or `true` / `false`.
- every other value (string, char, varchar, date, time, timestamp, uuid, binary as hex): the JSON
  string of its canonical text.
- **JSON string** of a text: `"` + the text with `"` written `\"`, `\` written `\\`, every
  character U+0000 .. U+001F written `\u00xx` (lowercase hex) and every other character as it is
  (UTF-8, no `\u` escapes) + `"`.

The JSON text is then a CSV field like any text: a non-empty struct, a map with entries or a list
with strings contains `"`, so the field is quoted and its `"` doubled.

Loading: read the field as text and cast it through JSON (DuckDB:
`CAST(CAST(field AS JSON) AS <type>)`). Binary values inside nested values are hex text: DuckDB
loads them as `VARCHAR` there.

**Values in plan.json** (witness `value` cells, mixture value entries, literal registry): a JSON
integer for integer columns (a decimal string beyond ±2^53), else the text above, unquoted. A
generator writes them through the same quoting rule.

## 7. Known-answer vectors

The reference implementation is `workload_planner.generate.reference.ReferenceGenerator`
(plain Python; verification uses it). Frozen vectors in `packages/workload-planner/tests/vectors/`,
written once by `scripts/build_vectors.py`:

- `primitives.json`: `mix`, `sm`, stream keys, draws, `bounded` (including the wide form),
  `chance`, `string_at`, float and decimal texts;
- `small_plan.json`: a plan using every generator kind, with the full CSV of every table and the
  SHA-256 of every chunk;
- `tpch_2mb.json`: the TPC-H plan at 2 MB, with the SHA-256 of every chunk;
- `nested_plan.json` (plan format 1.1): a plan with nested values of every kind (lists, fixed-size
  lists, maps with repeated keys, structs, nesting in nesting, element and field nulls, a pinned
  JSON value), its full CSV, and JSON strings with characters that need escapes;
- `nested_literals_plan.json` (plan format 1.3): mixtures inside nested values (value and pattern
  entries on struct fields of every scalar kind, list elements, map keys and values, fields of
  list elements), with its full CSV.
- `fk_skew_plan.json` (plan format 1.4): skewed foreign keys (the planner's default tiers, a tier
  with share 0, a two-column foreign key, a parent too small for its first tier, a one-row
  parent, witness pins), with its full CSV.
- `fk_corr_plan.json` (plan format 1.5): mixtures with `by_tier` from the result-size solver (a
  value leaning to busy parents, a pattern leaning to quiet ones, a tier row with weight 1 and
  one with only zeros) on a parent whose row count does not divide the tiers evenly, with its full
  CSV.

`scripts/build_vectors.py` writes only the files that do not exist yet (or the ones it is given):
planners change, the plans in the vectors do not.

Every generator must reproduce them exactly. They change only with a new generator version.
