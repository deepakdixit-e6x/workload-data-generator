"""Writing and reading step files. CSV and JSON Lines byte-identical to DuckDB's COPY output."""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # bundle.py imports this module
    from .bundle import Record


class ContractError(ValueError):
    pass


def check_columns(model: type[Record], names: Sequence[str], step: str) -> None:
    if list(names) != model.columns():
        raise ContractError(f"step {step} returned columns {list(names)}, expected {model.columns()}")


def write_rows(path: Path, model: type[Record], rows: Iterable[Sequence[object]]) -> int:
    """Validate every row against the step contract and write it. Returns the row count."""
    cols = model.columns()
    n = 0
    with path.open("w", encoding="utf-8", newline="") as f:
        if path.suffix == ".csv":
            w = csv.writer(f, quoting=csv.QUOTE_NOTNULL, lineterminator="\n")
            w.writerow(cols)
        for row in rows:
            values = [None if v is None else str(v) for v in row]
            model.model_validate(dict(zip(cols, values, strict=True)))
            if path.suffix == ".csv":
                w.writerow(values)
            else:
                f.write(json.dumps(dict(zip(cols, values, strict=True)), ensure_ascii=False, separators=(",", ":")))
                f.write("\n")
            n += 1
    return n


def read_rows[R: Record](path: Path, model: type[R]) -> list[R]:
    """Rows of a step file, validated against its contract. A missing file reads as no rows."""
    if not path.exists():
        return []
    if path.suffix == ".csv":
        records = _csv_records(path)
        if not records:
            return []
        header, body = records[0], records[1:]
        check_columns(model, [h or "" for h in header], path.name)
        return [model.model_validate(dict(zip(header, raw, strict=True))) for raw in body]
    with path.open(encoding="utf-8") as f:
        return [model.model_validate(json.loads(line)) for line in f if line.strip()]


def _csv_records(path: Path) -> list[list[str | None]]:
    """All CSV rows (header first), telling NULL (empty, unquoted) from '' (quoted, as DuckDB and
    csv.QUOTE_NOTNULL write them)."""
    text = path.read_text(encoding="utf-8")
    rows: list[list[str | None]] = []
    field: list[str] = []
    row: list[str | None] = []
    i, quoted, in_q = 0, False, False
    while i < len(text):
        ch = text[i]
        if in_q:
            if ch == '"':
                if i + 1 < len(text) and text[i + 1] == '"':
                    field.append('"')
                    i += 1
                else:
                    in_q = False
            else:
                field.append(ch)
        elif ch == '"':
            in_q, quoted = True, True
        elif ch in ",\n":
            row.append("".join(field) if quoted or field else None)
            field, quoted = [], False
            if ch == "\n":
                rows.append(row)
                row = []
        else:
            field.append(ch)
        i += 1
    if field or quoted or row:
        row.append("".join(field) if quoted or field else None)
        rows.append(row)
    return rows


def count_rows(path: Path) -> int:
    if path.suffix == ".csv":
        return max(0, len(_csv_records(path)) - 1)
    with path.open(encoding="utf-8") as f:
        return sum(1 for line in f if line.strip())


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()
