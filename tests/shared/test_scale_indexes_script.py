"""scripts/2026_12_03_scale_indexes.sql is Railway's copy of alembic 0032-0036 (Railway does not run
alembic). Its indexes must be exactly the migrations' indexes, name and definition."""
import importlib.util
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _norm(sql):
    return " ".join(sql.split())


def _migration_indexes():
    found = {}
    for rev in ("0032", "0033", "0034", "0035", "0036"):
        [path] = (ROOT / "alembic" / "versions").glob(f"{rev}_*.py")
        spec = importlib.util.spec_from_file_location(f"migration_{rev}", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        found.update({name: _norm(target) for name, target in getattr(module, "INDEXES", {}).items()})
    return found


def test_script_creates_exactly_the_migrations_indexes():
    sql = (ROOT / "scripts" / "2026_12_03_scale_indexes.sql").read_text()
    script = {name: _norm(target) for name, target in re.findall(
        r"^CREATE INDEX CONCURRENTLY IF NOT EXISTS (\w+) ON (.+?);$", sql, re.M)}
    assert script == _migration_indexes()
    assert "ALTER TABLE sla_policies ALTER COLUMN backup_teams_chats SET DEFAULT true;" in sql


def test_chat_blob_content_script_matches_migration_0040():
    [path] = (ROOT / "alembic" / "versions").glob("0040_*.py")
    spec = importlib.util.spec_from_file_location("migration_0040", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sql = (ROOT / "scripts" / "2026_12_04_chat_blob_content_index.sql").read_text()
    script = {name: _norm(target) for name, target in re.findall(
        r"^CREATE INDEX CONCURRENTLY IF NOT EXISTS (\w+) ON (.+?);$", sql, re.M)}
    assert script == {name: _norm(target) for name, target in module.INDEXES.items()}


def test_chat_blob_external_path_script_matches_migration_0041():
    [path] = (ROOT / "alembic" / "versions").glob("0041_*.py")
    spec = importlib.util.spec_from_file_location("migration_0041", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sql = (ROOT / "scripts" / "2026_12_04_chat_blob_external_path_index.sql").read_text()
    script = {name: _norm(target) for name, target in re.findall(
        r"^CREATE INDEX CONCURRENTLY IF NOT EXISTS (\w+) ON (.+?);$", sql, re.M)}
    assert script == {name: _norm(target) for name, target in module.INDEXES.items()}


def test_inventory_stamp_script_matches_migration_0039():
    [path] = (ROOT / "alembic" / "versions").glob("0039_*.py")
    spec = importlib.util.spec_from_file_location("migration_0039", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sql = (ROOT / "scripts" / "2026_12_04_inventory_stamp.sql").read_text()
    script = {name: _norm(target) for name, target in re.findall(
        r"^CREATE INDEX CONCURRENTLY IF NOT EXISTS (\w+) ON (.+?);$", sql, re.M)}
    assert script == {name: _norm(target) for name, target in module.INDEXES.items()}
    assert "ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS inventory_stamp SMALLINT;" in sql


def test_chat_blob_source_resource_script_matches_migration_0042():
    [path] = (ROOT / "alembic" / "versions").glob("0042_*.py")
    migration = path.read_text()
    sql = (ROOT / "scripts" / "2026_12_04_chat_blob_source_resource.sql").read_text()
    statement = "ALTER TABLE chat_blob_objects ADD COLUMN IF NOT EXISTS source_resource_id UUID"
    assert statement in migration and statement + ";" in sql


def test_chat_catalogue_defaults_script_matches_migration_0043():
    [path] = (ROOT / "alembic" / "versions").glob("0043_*.py")
    spec = importlib.util.spec_from_file_location("migration_0043", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sql = (ROOT / "scripts" / "2026_12_04_chat_catalogue_server_defaults.sql").read_text()
    script = {table: dict(re.findall(r"ALTER COLUMN (\w+) SET DEFAULT ([^,;]+)", alters))
              for table, alters in re.findall(r"^ALTER TABLE (\w+) (.+);$", sql, re.M)}
    assert script == module.DEFAULTS
