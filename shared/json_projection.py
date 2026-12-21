"""PostgreSQL JSON projections for filtering and sorting only.

PostgreSQL accepts escaped NULs in json storage but rejects even unrelated
field reads. Protect each escaped backslash pair first, using its equivalent
JSON Unicode escape, so a literal backslash followed by u0000 survives. The
projected document must never replace the authoritative stored JSON.
"""
from sqlalchemy import JSON, Text, cast, func


def readable_json(column):
    escaped = func.replace(cast(column, Text), "\\\\", r"\u005c")
    return cast(func.replace(escaped, r"\u0000", r"\ufffd"), JSON)


# Fixed SQL expressions for text() queries. chr(92) is a backslash even
# when standard_conforming_strings is disabled.
def _metadata_sql(column: str) -> str:
    return (
        f"(replace(replace({column}::text, chr(92)||chr(92), chr(92)||'u005c'),"
        " chr(92)||'u0000', chr(92)||'ufffd')::json)"
    )


ITEM_METADATA_SQL = _metadata_sql("si.metadata")
BACKFILL_METADATA_SQL = _metadata_sql("metadata")
BASE_METADATA_SQL = _metadata_sql("b.metadata")
FILE_METADATA_SQL = _metadata_sql("i.metadata")
