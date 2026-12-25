"""The customer's PostgreSQL version is not known: no statement may need a server newer than 14, the version the tests run on.

A statement that no test executes would only fail at the customer. So every SQL text in the code is searched for what
PostgreSQL 15 to 18 added."""
import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NEW_FUNCTIONS = """
    regexp_count regexp_instr regexp_like regexp_substr
    pg_input_is_valid pg_input_error_info any_value random_normal array_sample array_shuffle date_add date_subtract erf erfc
    json_array json_arrayagg json_objectagg json_scalar json_serialize pg_stat_get_io system_user
    json_table json_exists json_query json_value merge_action to_bin to_oct uuid_extract_timestamp uuid_extract_version xmltext
    unicode_assigned pg_basetype
    uuidv4 uuidv7 array_sort array_reverse casefold crc32 crc32c gamma lgamma
""".split()
NEW_SYNTAX = (
    r"\bMERGE\s+INTO\b", r"\bNULLS\s+NOT\s+DISTINCT\b", r"\bsecurity_invoker\b", r"\bSET\s+(NULL|DEFAULT)\s*\([^)]*\)",
    r"\bIS\s+(NOT\s+)?JSON\b", r"\bGENERIC_PLAN\b", r"\bWITH\s+INHERIT\b", r"(?<![\w.])\d+_\d", r"\b0x[0-9a-f]+\b",
    r"\bAT\s+LOCAL\b", r"\bON_ERROR\b", r"\btransaction_timeout\b", r"\bNOT\s+ENFORCED\b", r"\bWITHOUT\s+OVERLAPS\b",
    r"\bRETURNING\s+(WITH|OLD|NEW)\b", r"\bGENERATED\s+ALWAYS\s+AS\s*\([^)]*\)\s*VIRTUAL\b", r"\bBUFFER_USAGE_LIMIT\b",
)
NEWER = re.compile(r"\b(" + "|".join(NEW_FUNCTIONS) + r")\s*\(|" + "|".join(NEW_SYNTAX), re.I)
SQL = re.compile(r"\b(SELECT|INSERT\s+INTO|UPDATE|DELETE\s+FROM|CREATE|ALTER|WHERE|CASE\s+WHEN|FILTER|EXISTS|MERGE|SET\s+LOCAL)\b")


def newer_than_14(source):
    """(line, what) of every use in the SQL texts of a Python source, and of every SQLAlchemy ``func.<name>``."""
    tree = ast.parse(source)
    docs = {id(n.body[0].value) for n in ast.walk(tree)
            if isinstance(n, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and n.body and isinstance(n.body[0], ast.Expr)}
    docs |= {id(p) for n in ast.walk(tree) if isinstance(n, ast.JoinedStr) for p in n.values}
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):   # its parts are one text
            text = "".join(p.value if isinstance(p, ast.Constant) else " ? " for p in node.values)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs:
            text = node.value
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "func":
            if node.attr in NEW_FUNCTIONS:
                found.append((node.lineno, node.attr))
            continue
        else:
            continue
        text = re.sub(r"--[^\n]*|/\*.*?\*/", " ", text, flags=re.S)   # SQL comments
        use = NEWER.search(text) if SQL.search(text) or "pg_input" in text else None
        if use:
            found.append((node.lineno, use[0]))
    return found


def test_the_search_finds_what_it_is_for():
    assert newer_than_14('x = f"SELECT {a} FROM t WHERE pg_input_is_valid(v, \'date\')"') == [(1, "pg_input_is_valid(")]
    assert newer_than_14("select(func.any_value(T.id))") == [(1, "any_value")]
    assert newer_than_14('q = "MERGE INTO t USING s ON true"')
    assert not newer_than_14('"""SELECT any_value(x)"""\nzlib.crc32(b"x"); name.casefold()\nq = "SELECT json_build_object(\'a\', 1), date_trunc(\'day\', now())"')


def test_no_statement_needs_a_server_newer_than_postgresql_14():
    files = [p for top in ("shared", "services", "workers", "alembic", "scripts", "tools") for p in (ROOT / top).rglob("*.py")
             if not {"tests", "node_modules"} & set(p.parts)]
    assert len(files) > 200
    uses = [f"{p.relative_to(ROOT)}:{line} {what}" for p in files for line, what in newer_than_14(p.read_text())]
    for p in [p for top in ("shared", "services", "workers", "alembic", "ops", "deploy") for p in (ROOT / top).rglob("*.sql")]:
        uses += [f"{p.relative_to(ROOT)} {m[0]}" for m in NEWER.finditer(p.read_text())]
    assert uses == []
