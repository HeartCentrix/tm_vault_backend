import json
from pathlib import Path

import pytest

from scripts import release_diagnostics as release


def revision(folder, name, rev, parent):
    (folder / name).write_text(
        f"raise RuntimeError('must not import migrations')\n"
        f"revision: str = {rev!r}\ndown_revision = {parent!r}\n"
    )


def test_offline_head_uses_ancestry_instead_of_filename_order(tmp_path):
    revision(tmp_path, "z.py", "first", None)
    revision(tmp_path, "a.py", "last", "first")
    assert release.migration_head(tmp_path) == "last"


@pytest.mark.parametrize("revisions", [
    [("a", "missing")], [("a", None), ("a", None)], [("a", None), ("b", None)],
    [("a", None), ("b", "c"), ("c", "b")], [("a", "b"), ("b", "a")],
])
def test_broken_migration_graph_is_rejected(tmp_path, revisions):
    for index, (rev, parent) in enumerate(revisions):
        revision(tmp_path, f"{index}.py", rev, parent)
    with pytest.raises(ValueError):
        release.migration_head(tmp_path)


def test_reports_both_contract_and_lock_drift_without_disclosing_contents(tmp_path, monkeypatch):
    backend = Path(__file__).resolve().parents[2]
    monkeypatch.setattr(release, "checkout", lambda repo: {"clean": repo == backend})
    services = tmp_path / "src/services"
    services.mkdir(parents=True)
    (services / "recovery.contract.json").write_text('{"private":"never-print-this"}')
    (tmp_path / "package.json").write_text('{"dependencies":{"react":"19"}}')
    (tmp_path / "package-lock.json").write_text('{"packages":{"":{"dependencies":{"react":"18"}}}}')
    report = release.diagnostics(backend, tmp_path)
    assert set(report["failed"]) == {"frontend", "frontend_lock_matches", "recovery_contract_matches"}
    assert "never-print-this" not in json.dumps(report)


def test_missing_checkout_reports_multiple_gaps(tmp_path):
    report = release.diagnostics(tmp_path, tmp_path)
    assert {"backend", "frontend", "migration_head", "frontend_lock_matches"} <= set(report["failed"])
