"""Contacts sitting in Deleted Items are read from /contactFolders/deleteditems/contacts/delta.

Real dev tenant, 2026-12-11 (read-only probe): Adele's Deleted Items holds 33 items. /mailFolders/
deleteditems/messages returns the 12 mail items only, so the old IPM.Contact-filtered /messages read
found 0 of the 5 deleted contacts; /contactFolders/deleteditems/contacts lists all 5. The other 16
items (calendar items) are readable through no Graph endpoint."""
import asyncio
import importlib.util
import os
import pathlib
import sys

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO))
_MAIN = _REPO / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("bw_contacts_deleted", _MAIN)
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_contacts_deleted"] = _bw
_spec.loader.exec_module(_bw)

DEL = "/contactFolders/deleteditems/contacts/delta"


class _Graph:
    GRAPH_URL = "https://graph.microsoft.com/v1.0"

    def __init__(self, deleted_page):
        self.deleted_page = deleted_page
        self.calls = []

    async def _get(self, url, params=None):
        self.calls.append(url)
        if url.endswith("/contactFolders") or url.endswith("/childFolders"):
            return {"value": []}
        if "/mailFolders(" in url:
            return {"value": []}   # what Graph really returns for contacts here
        if url.endswith(DEL) or url == "dl-del-old":
            return self.deleted_page
        return {"value": [{"id": "c-live", "parentFolderId": "contacts"}], "@odata.deltaLink": "dl-root"}


def _switches(monkeypatch, deleted):
    # The helper reads shared.config.settings at call time; another test may have reloaded that module.
    import shared.config
    for target in {id(_bw.settings): _bw.settings, id(shared.config.settings): shared.config.settings}.values():
        monkeypatch.setattr(target, "BACKUP_CONTACTS_INCLUDE_DELETED", deleted)
        monkeypatch.setattr(target, "BACKUP_CONTACTS_INCLUDE_RECOVERABLE", False)


def _run(graph, prior=None):
    return asyncio.run(_bw._backup_contacts_for_user(graph, "u", prior_deltas=prior))


def test_deleted_items_contacts_are_backed_up_under_deleted_items(monkeypatch):
    _switches(monkeypatch, True)
    g = _Graph({"value": [{"id": "c-del", "displayName": "Gone", "parentFolderId": "di"}],
                "@odata.deltaLink": "dl-del"})
    rows, deltas, _ = _run(g)
    by_id = {r[2]: r for r in rows}
    assert by_id["c-del"][4] == "Deleted Items"
    assert by_id["c-live"][4] == "Contacts"
    assert deltas["__deleteditems__"] == "dl-del"


def test_deleted_items_contacts_resume_their_cursor_and_report_removals(monkeypatch):
    _switches(monkeypatch, True)
    g = _Graph({"value": [{"id": "c-purged", "@removed": {"reason": "deleted"}}], "@odata.deltaLink": "dl-del-2"})
    rows, deltas, _ = _run(g, prior={"__deleteditems__": "dl-del-old"})
    assert "dl-del-old" in g.calls and not any(c.endswith(DEL) for c in g.calls)
    assert [r[2] for r in rows if r[3]["raw"].get("@removed")] == ["c-purged"]
    assert deltas["__deleteditems__"] == "dl-del-2"


def test_switch_off_reads_no_deleted_items(monkeypatch):
    _switches(monkeypatch, False)
    g = _Graph({"value": [{"id": "c-del"}], "@odata.deltaLink": "dl-del"})
    rows, deltas, _ = _run(g)
    assert "c-del" not in {r[2] for r in rows} and "__deleteditems__" not in deltas
