"""Direct key constructions: a key is a pure function of the row index.

Integer key with literal set L (sorted, from workload equality/IN predicates) over N rows:
- the j-th of m literals sits at designated row floor(j * N / m);
- every other row takes the r-th positive integer not in L, where r is the row's rank
  among non-designated rows.
The result is unique, needs no stored state, and every queried key exists at any N >= m.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right


class IntKey:
    def __init__(self, n_rows: int, literals: list[int]):
        lits = sorted(set(literals))
        if len(lits) > n_rows:
            lits = lits[:n_rows]
        self.n = n_rows
        self.literals = lits
        self.lit_set = set(lits)
        m = len(lits)
        self.designated = [(j * n_rows) // m for j in range(m)] if m else []
        self.row_of_literal = dict(zip(lits, self.designated, strict=True))
        self.positive = [v for v in lits if v >= 1]

    def _count_le(self, k: int) -> int:
        return bisect_right(self.positive, k)

    def _nth_free(self, r: int) -> int:
        """(r+1)-th positive integer not in the literal set (r is 0-based)."""
        k = r + 1
        while True:
            nk = r + 1 + self._count_le(k)
            if nk == k:
                return k
            k = nk

    def key(self, i: int) -> int:
        if not 0 <= i < self.n:
            raise IndexError(i)
        j = bisect_left(self.designated, i)
        if j < len(self.designated) and self.designated[j] == i:
            return self.literals[j]
        return self._nth_free(i - j)

    def row_for_key(self, v: int) -> int | None:
        if v in self.row_of_literal:
            return self.row_of_literal[v]
        if v < 1:
            return None
        r = v - 1 - self._count_le(v)  # number of free keys below v
        # r-th non-designated row: smallest i with i - #designated(<= i) == r and i not designated
        i = r
        while True:
            ni = r + bisect_right(self.designated, i)
            if ni == i:
                break
            i = ni
        return i if i < self.n else None


# Composite keys. The leading component references parent table L (n_lead rows); child rows
# are spread evenly over L, so every parent row gets floor or ceil(n / n_lead) children when
# n >= n_lead, and children never share a parent when n < n_lead:
#   lead_row(i)      = floor(i * n_lead / n)
#   first_child(p)   = ceil(p * n / n_lead)        children of p: [first_child(p), first_child(p + 1))
#   ordinal(i)       = i - first_child(lead_row(i)) (0-based position inside the group)
# Later components: a non-FK component takes ordinal + 1 (unique on its own). FK components
# split the ordinal into mixed-radix digits d_j over their table sizes n_j, and take row
# (lead_row + d_j * step_j) mod n_j, with step_j = n_j // D_j and D_j the number of digit values
# the group can use. Tuples are unique within a group while max_group <= product of n_j.
# Components of the same relationship as the leading one reuse the leading parent row.
# A leading component that is not a foreign key behaves as n_lead = n (one row per group).


def max_group(n: int, n_lead: int) -> int:
    return max(1, -(-n // max(1, n_lead)))


def lead_row(i: int, n: int, n_lead: int) -> int:
    return (i * n_lead) // n


def first_child(p: int, n: int, n_lead: int) -> int:
    return -(-(p * n) // n_lead)


def ordinal(i: int, n: int, n_lead: int) -> int:
    return i - first_child(lead_row(i, n, n_lead), n, n_lead)


def composite_capacity(sizes: list[int | None]) -> int | None:
    """Rows a group can hold, or None if unbounded (a non-FK component is present)."""
    if any(s is None for s in sizes):
        return None
    cap = 1
    for s in sizes:
        cap *= max(1, s)  # 0: same parent row as the leading component
    return cap


def composite_components(i: int, n: int, n_lead: int, sizes: list[int | None]) -> list[int]:
    """Values of the later key components of row i: parent row for FK components (sizes[j] = parent
    rows), ordinal + 1 for non-FK components (sizes[j] = None), and the leading parent row for
    components of the same relationship as the leading one (sizes[j] = 0)."""
    p, k, g = lead_row(i, n, n_lead), ordinal(i, n, n_lead), max_group(n, n_lead)
    unbounded = any(s is None for s in sizes)
    fk_positions = [j for j, s in enumerate(sizes) if s]
    out: list[int] = []
    rem, prod = k, 1
    for j, s in enumerate(sizes):
        if s is None:
            out.append(k + 1)
            continue
        if s == 0:
            out.append(p)
            continue
        last = not unbounded and j == fk_positions[-1]
        d = rem if last else rem % s
        rem = rem if last else rem // s
        digits = min(s, -(-g // prod))
        prod *= s
        out.append((p + d * max(1, s // max(1, digits))) % s)
    return out
