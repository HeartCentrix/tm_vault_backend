"""Validate recovery scope and table dumps before applying them."""


def restore_mode(queue, requested, params):
    nested = (params.get("mode") or "").upper()
    mode = requested or nested or "FULL"
    if nested and requested and nested != requested:
        raise ValueError("Conflicting Azure restore modes")
    allowed = {
        "azure.restore.vm": {"FULL", "FULL_VM", "DISK"},
        "azure.restore.sql": {"FULL", "SCHEMA_ONLY", "PITR"},
        "azure.restore.postgres": {"FULL", "SCHEMA_ONLY", "DATA_ONLY"},
    }
    if mode not in allowed.get(queue, ()):
        raise ValueError("Unsupported Azure restore mode for this workload")
    return mode


def table_data(doc, default_schema):
    schema = doc.get("schema") or default_schema
    table = doc.get("table")
    columns = doc.get("columns")
    rows = doc.get("rows")
    if not isinstance(columns, list) or not isinstance(rows, list) or (rows and not columns):
        raise ValueError("Missing table columns or rows")
    if not all(isinstance(name, str) and name for name in (schema, table, *columns)):
        raise ValueError("Invalid table or column name")
    keys = set(columns)
    if len(keys) != len(columns):
        raise ValueError("Duplicate column in table dump")
    return schema, table, columns, rows


def values_for(row, columns):
    if isinstance(row, list) and len(row) == len(columns):
        return row
    if isinstance(row, dict) and len(row) == len(columns) and all(k in row for k in columns):
        return [row[k] for k in columns]
    raise ValueError("Row does not match the captured columns")
