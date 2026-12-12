"""DDL ingest: CREATE TABLE and ALTER TABLE ... ADD CONSTRAINT into the Schema model."""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from ..normalize.datatypes import UnsupportedType, canonical_type
from .model import Column, Diagnostics, ForeignKeyDecl, Location, Schema, Table, View


def _ident_names(node: exp.Expression | None) -> list[str]:
    if node is None:
        return []
    if isinstance(node, (exp.Identifier, exp.Column)):
        return [node.name]
    if isinstance(node, exp.Ordered):
        return _ident_names(node.this)
    out = []
    for e in node.expressions:
        out.extend(_ident_names(e))
    return out


def parse_statements(text: str, dialect: str, source: str, diags: Diagnostics) -> list[exp.Expression]:
    """Parse a file; on failure fall back to per-statement parsing so one bad statement
    does not hide the rest."""
    try:
        return [s for s in sqlglot.parse(text, read=dialect) if s is not None]
    except ParseError:
        pass
    out = []
    for i, chunk in enumerate(text.split(";")):
        if not chunk.strip() or all(ln.strip().startswith("--") or not ln.strip() for ln in chunk.splitlines()):
            continue
        try:
            out.extend(s for s in sqlglot.parse(chunk, read=dialect) if s is not None)
        except ParseError as e:
            first = " ".join(chunk.split())[:120]
            diags.warn(
                "ddl.parse_error",
                f"{source}: statement {i + 1} not parsed: {first}",
                error=str(e).splitlines()[0][:200],
            )
    return out


def _table_name(t: exp.Table) -> tuple[str, str]:
    parts = [p.name for p in t.parts]
    return t.name, ".".join(parts)


def _parts(t: exp.Table) -> tuple[str, str | None, str | None]:
    """(name, schema, catalog) as written."""
    return t.name, t.db or None, t.catalog or None


def _reference(ref: exp.Reference) -> tuple[exp.Table, list[str] | None]:
    target = ref.this
    if isinstance(target, exp.Schema):
        return target.this, _ident_names(target) or None
    return target, None


def _fk(columns: list[str], ref: exp.Reference) -> ForeignKeyDecl:
    target, parent_cols = _reference(ref)
    name, sch, cat = _parts(target)
    return ForeignKeyDecl(columns, name, parent_cols, ref_schema=sch, ref_catalog=cat)


def _apply_table_constraint(table: Table, node: exp.Expression, source: str, diags: Diagnostics) -> None:
    if isinstance(node, exp.Constraint):
        for inner in node.expressions:
            _apply_table_constraint(table, inner, source, diags)
        return
    if isinstance(node, exp.PrimaryKey):
        cols = _ident_names(node)
        if table.primary_key and table.primary_key != cols:
            diags.warn("ddl.duplicate_pk", f"{table.name}: primary key redefined", columns=cols)
        table.primary_key, table.primary_key_source = cols, "ddl"
        return
    if isinstance(node, exp.ForeignKey):
        ref = node.args.get("reference")
        if ref is None:
            diags.warn("ddl.fk_without_reference", f"{table.name}: foreign key without REFERENCES")
            return
        table.foreign_keys.append(_fk(_ident_names(node), ref))
        return
    if isinstance(node, exp.UniqueColumnConstraint):
        cols = _ident_names(node.this) if node.this is not None else _ident_names(node)
        if cols:
            table.unique_keys.append(cols)
        return
    if isinstance(node, (exp.CheckColumnConstraint,)):
        return
    diags.info("ddl.constraint_ignored", f"{table.name}: table constraint {type(node).__name__} ignored")


def _column(cd: exp.ColumnDef, table: Table, diags: Diagnostics, dialect: str) -> Column | None:
    kind = cd.args.get("kind")
    if not isinstance(kind, exp.DataType):
        diags.error("ddl.untyped_column", f"{table.name}.{cd.name}: column has no type")
        return None
    try:
        ctype = canonical_type(kind)
    except UnsupportedType as e:
        diags.error("ddl.unsupported_type", f"{table.name}.{cd.name}: {e}", type=kind.sql(dialect))
        return None
    col = Column(cd.name, ctype, kind.sql(dialect))
    for c in cd.args.get("constraints") or []:
        k = c.args.get("kind")
        if isinstance(k, exp.NotNullColumnConstraint):
            col.nullable = bool(k.args.get("allow_null"))
        elif isinstance(k, exp.PrimaryKeyColumnConstraint):
            col.nullable = False
            table.primary_key, table.primary_key_source = [cd.name], "ddl"
        elif isinstance(k, exp.UniqueColumnConstraint):
            table.unique_keys.append([cd.name])
        elif isinstance(k, exp.CheckColumnConstraint):
            col.checks.append(k.this.sql(dialect))
        elif isinstance(k, exp.DefaultColumnConstraint):
            col.default = k.this.sql(dialect)
        elif isinstance(k, exp.Reference):
            table.foreign_keys.append(_fk([cd.name], k))
    return col


def _create(
    stmt: exp.Create,
    tables: list[Table],
    views: list[View],
    source: str,
    dialect: str,
    diags: Diagnostics,
    where: Location | None,
) -> None:
    kind = (stmt.args.get("kind") or "").upper()
    target = stmt.this
    if kind == "VIEW" and isinstance(stmt.expression, exp.Query):
        t = target.this if isinstance(target, exp.Schema) else target
        _, sch, cat = _parts(t)
        if where is not None:
            cat, sch = where
        cols = _ident_names(target) if isinstance(target, exp.Schema) else None
        views.append(View(_display(t.name, cat, sch), t.name, cat, sch, stmt.expression, cols or None))
        return
    if kind != "TABLE":
        diags.info("ddl.skipped", f"{source}: CREATE {kind} is not generated", object=target.sql(dialect))
        return
    if not isinstance(target, exp.Schema):
        diags.info(
            "ddl.skipped",
            f"{source}: CREATE TABLE without column list (CTAS) is not generated",
            object=target.sql(dialect),
        )
        return
    name, qualified = _table_name(target.this)
    _, sch, cat = _parts(target.this)
    if where is not None:  # the source says where the table lives (an extractor bundle)
        cat, sch = where
    if any(t.name == name and t.location == (cat, sch) for t in tables):
        diags.error(
            "ddl.duplicate_table", f"table {_display(name, cat, sch)} defined more than once", qualified=qualified
        )
        return
    table = Table(name, qualified, [], catalog=cat, schema=sch)
    for e in target.expressions:
        if isinstance(e, exp.ColumnDef):
            col = _column(e, table, diags, dialect)
            if col is not None:
                table.columns.append(col)
        else:
            _apply_table_constraint(table, e, source, diags)
    props = stmt.args.get("properties")
    if props is not None:
        for p in props.expressions:
            if isinstance(p, exp.PartitionedByProperty):
                part = p.this
                items = part.expressions if hasattr(part, "expressions") else [part]
                for it in items:
                    if isinstance(it, exp.ColumnDef):  # Hive style: partition columns declared here
                        col = _column(it, table, diags, dialect)
                        if col is not None and table.column(col.name) is None:
                            table.columns.append(col)
                        table.partitioned_by.append(it.name)
                    else:
                        table.partitioned_by.extend(_ident_names(it) or [it.sql(dialect)])
    if table.primary_key:
        for c in table.primary_key:
            col = table.column(c)
            if col is not None:
                col.nullable = False
    tables.append(table)


def _display(name: str, catalog: str | None, schema: str | None) -> str:
    return ".".join(p for p in (catalog, schema, name) if p)


def _assign_keys(tables: list[Table]) -> Schema:
    """Key each table by its bare name, or by the shortest catalog.schema.name suffix that tells it
    apart from the other tables of that bare name."""
    paths = [[p for p in (t.catalog, t.schema, t.name) if p] for t in tables]
    keys = []
    for i, (t, parts) in enumerate(zip(tables, paths, strict=True)):
        others = [o for j, o in enumerate(paths) if j != i and tables[j].name == t.name]
        k = 1
        while k < len(parts) and any(o[-k:] == parts[-k:] for o in others):
            k += 1
        keys.append(".".join(parts[-k:]))
    out = Schema()
    for t, key in zip(tables, keys, strict=True):
        t.bare, t.name = t.name, key
        out.tables[key] = t
    return out


def _resolve_fks(schema: Schema, diags: Diagnostics) -> None:
    """Point each foreign key at its parent's key, looked up from the child's location."""
    for t in schema.tables.values():
        for fk in t.foreign_keys:
            parent, several = schema.resolve(fk.ref_table, fk.ref_schema, fk.ref_catalog, t.location)
            if parent is not None:
                fk.ref_table = parent.name
            elif several:
                diags.error(
                    "ddl.fk_ambiguous_table",
                    f"{t.name}: foreign key to {fk.ref_table} could mean {', '.join(p.name for p in several)}",
                )


def _alter(
    stmt: exp.Alter, schema: Schema, source: str, dialect: str, diags: Diagnostics, where: Location | None
) -> None:
    name, sch, cat = _parts(stmt.this)
    table, several = schema.resolve(name, sch, cat, where or (None, None))
    if table is None:
        if several:
            diags.warn(
                "ddl.alter_ambiguous_table",
                f"{source}: ALTER TABLE {name} could mean {', '.join(t.name for t in several)}",
            )
        else:
            diags.warn("ddl.alter_unknown_table", f"{source}: ALTER TABLE on unknown table {name}")
        return
    for action in stmt.args.get("actions") or []:
        if isinstance(action, exp.AddConstraint):
            for c in action.expressions:
                _apply_table_constraint(table, c, source, diags)
        else:
            diags.info("ddl.alter_ignored", f"{source}: ALTER action {type(action).__name__} ignored")
    if table.primary_key:
        for c in table.primary_key:
            col = table.column(c)
            if col is not None:
                col.nullable = False


def load_schema(
    files: list[tuple[str, str]],
    dialect: str,
    diags: Diagnostics,
    locations: dict[str, Location] | None = None,
) -> tuple[Schema, list[str]]:
    """files: (source name, text). `locations`: (catalog, schema) a source's tables live in, when
    known apart from the text (an extractor bundle). Returns the schema and normalized statement
    SQL for fingerprinting."""
    locations = locations or {}
    tables: list[Table] = []
    views: list[View] = []
    normalized: list[str] = []
    deferred: list[tuple[exp.Alter, str]] = []
    for source, text in files:
        for stmt in parse_statements(text, dialect, source, diags):
            stmt = normalize_identifiers(stmt, dialect=dialect)
            if isinstance(stmt, exp.Create):
                normalized.append(stmt.sql(dialect))
                _create(stmt, tables, views, source, dialect, diags, locations.get(source))
            elif isinstance(stmt, exp.Alter):
                normalized.append(stmt.sql(dialect))
                deferred.append((stmt, source))
            else:
                diags.info(
                    "ddl.statement_ignored",
                    f"{source}: {type(stmt).__name__} statement ignored",
                    sql=stmt.sql(dialect)[:120],
                )
    schema = _assign_keys(tables)
    schema.views = views
    for stmt, source in deferred:  # constraints may be declared before all tables exist
        _alter(stmt, schema, source, dialect, diags, locations.get(source))
    _resolve_fks(schema, diags)
    _validate(schema, diags)
    return schema, normalized


def _validate(schema: Schema, diags: Diagnostics) -> None:
    for t in schema.tables.values():
        for key in t.keys():
            missing = [c for c in key if t.column(c) is None]
            if missing:
                diags.error("ddl.key_unknown_column", f"{t.name}: key references unknown columns {missing}")
        for fk in t.foreign_keys:
            parent = schema.get(fk.ref_table)
            if parent is None:
                diags.error("ddl.fk_unknown_table", f"{t.name}: foreign key references unknown table {fk.ref_table}")
                continue
            if fk.ref_columns is None:
                if not parent.primary_key:
                    diags.error(
                        "ddl.fk_no_parent_pk",
                        f"{t.name}: foreign key to {parent.name} has no column list and the parent has no primary key",
                    )
                    continue
                fk.ref_columns = list(parent.primary_key)
            if len(fk.ref_columns) != len(fk.columns):
                diags.error("ddl.fk_arity", f"{t.name}: foreign key column count mismatch with {parent.name}")
            elif not parent.is_unique(fk.ref_columns):
                diags.warn(
                    "ddl.fk_parent_not_unique",
                    f"{t.name}{fk.columns} references {parent.name}{fk.ref_columns}, which is not a declared key",
                )
