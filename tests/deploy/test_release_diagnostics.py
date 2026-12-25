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


@pytest.mark.parametrize("branch,head,code,published,contains,known", [
    ("dev-ak", "a", 0, True, True, True),
    ("master", "a", 0, False, True, True),
    ("dev-ak", "b", 0, False, True, True),
    ("dev-ak", "a", 1, True, False, True),
    ("dev-ak", "a", 128, True, False, False),
])
def test_origin_is_read_only(monkeypatch, tmp_path, branch, head, code, published, contains, known):
    def refs(args, **kwargs):
        assert args[3:] == ["ls-remote", "--refs", "origin", "refs/heads/dev-ak", "refs/heads/master"]
        return "a" * 40 + "\trefs/heads/dev-ak\n" + "c" * 40 + "\trefs/heads/master\n"

    def compare(args, **kwargs):
        assert args[3:] == ["merge-base", "--is-ancestor", "c" * 40, head * 40]
        return release.subprocess.CompletedProcess(args, code)

    monkeypatch.setattr(release.subprocess, "check_output", refs)
    monkeypatch.setattr(release.subprocess, "run", compare)
    state = release.remote_state(tmp_path, {"branch": branch, "commit": head * 40})
    assert state["on_published_dev_ak"] is published
    assert state["contains_master"] is contains
    assert state["ancestry_known"] is known


def test_origin_errors_hide_git_output_and_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(release, "checkout", lambda repo: {"clean": True})
    monkeypatch.setattr(release.subprocess, "check_output", lambda *args, **kwargs: "private-data")
    report = release.diagnostics(tmp_path, tmp_path, check_origin=True)
    assert {"frontend_origin", "backend_origin"} <= set(report["failed"])
    assert "private-data" not in json.dumps(report)
