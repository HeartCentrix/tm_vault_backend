"""Regression tests for SharePoint file restore content sourcing.

Pins the incident where ``_restore_file_to_sharepoint`` took its body
from ``metadata.raw.content`` — a key backup-worker never writes for
SHAREPOINT_FILE (bytes live in object storage at ``item.blob_path``) —
so every restore PUT an empty body. Under conflictMode=OVERWRITE that
replaced live documents with 0-byte files while the job reported full
success.

Pinned behavior:
  * captured bytes are read from the item's blob and PUT verbatim;
  * a missing/unreadable blob raises (the per-item caller counts it as
    failed) and nothing is PUT — never an empty fallback body;
  * a genuinely empty captured file (blob exists, b"") still restores.
"""
from __future__ import annotations

import asyncio
import importlib.util
import pathlib
import sys
from types import SimpleNamespace

import pytest

_WORKER_DIR = pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))


def _load_main():
    name = "restore_worker_main_for_tests"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _WORKER_DIR / "main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class _FakeGraph:
    GRAPH_URL = "https://graph.test/v1.0"

    def __init__(self):
        self.puts = []  # (url, content)

    async def _put(self, url, content, headers=None):
        self.puts.append((url, content))
        return {"id": "new-item"}


class _FakeShard:
    def __init__(self, blobs):
        self.blobs = blobs  # {blob_path: bytes}

    async def download_blob(self, container, blob_path):
        return self.blobs.get(blob_path)

    async def get_blob_properties(self, container, blob_path):
        if blob_path in self.blobs:
            return {"name": blob_path, "size": len(self.blobs[blob_path])}
        return None


def _mk_item(blob_path="tenant/res/snap/ts/item1"):
    return SimpleNamespace(
        item_type="SHAREPOINT_FILE",
        external_id="lst:it1",
        name="doc.docx",
        folder_path="/drive/root:/Shared Documents",
        blob_path=blob_path,
        tenant_id="11111111-1111-1111-1111-111111111111",
        extra_data={},
    )


def _mk_worker(main_mod, blobs, monkeypatch):
    worker = main_mod.RestoreWorker()

    async def _noop_perms(*a, **k):
        return None

    monkeypatch.setattr(worker, "_replay_file_permissions", _noop_perms)
    monkeypatch.setattr(
        main_mod.azure_storage_manager, "get_shard_for_item",
        lambda item: _FakeShard(blobs),
    )
    return worker


def test_restore_puts_captured_blob_bytes(monkeypatch):
    main_mod = _load_main()
    item = _mk_item()
    worker = _mk_worker(main_mod, {item.blob_path: b"real document bytes"}, monkeypatch)
    graph = _FakeGraph()
    resource = SimpleNamespace(external_id="site-1")

    asyncio.run(worker._restore_file_to_sharepoint(
        graph, resource, item, conflict_mode="OVERWRITE",
    ))

    assert len(graph.puts) == 1
    url, content = graph.puts[0]
    assert content == b"real document bytes"
    assert "site-1" in url and "doc.docx" in url


def test_missing_blob_raises_and_never_puts(monkeypatch):
    main_mod = _load_main()
    item = _mk_item()
    worker = _mk_worker(main_mod, {}, monkeypatch)  # no blobs readable
    graph = _FakeGraph()
    resource = SimpleNamespace(external_id="site-1")

    with pytest.raises(Exception):
        asyncio.run(worker._restore_file_to_sharepoint(
            graph, resource, item, conflict_mode="OVERWRITE",
        ))

    # The failure must be loud AND leave the live document untouched —
    # pre-fix an empty body was PUT over it and counted as restored.
    assert graph.puts == []


def test_empty_captured_file_still_restores(monkeypatch):
    """A genuinely empty source file (blob exists, zero bytes) is a
    valid restore — only *missing* content refuses to upload."""
    main_mod = _load_main()
    item = _mk_item()
    worker = _mk_worker(main_mod, {item.blob_path: b""}, monkeypatch)
    graph = _FakeGraph()
    resource = SimpleNamespace(external_id="site-1")

    asyncio.run(worker._restore_file_to_sharepoint(
        graph, resource, item, conflict_mode="OVERWRITE",
    ))

    assert len(graph.puts) == 1
    assert graph.puts[0][1] == b""


# ── dates: a restored file kept today's date (real tenant, 2026-12-23), the job said COMPLETED ──

CREATED, MODIFIED = "2020-01-02T03:04:05Z", "2021-02-03T04:05:06Z"


class _DatedGraph(_FakeGraph):
    def __init__(self, answers=()):
        super().__init__()
        self.answers, self.dates = list(answers), []

    async def _put(self, url, content, headers=None):
        await super()._put(url, content)
        return {"id": "new-item", "name": url.split(":/content")[0].rsplit("/", 1)[1], "parentReference": {"driveId": "drive-9"}}

    async def patch_drive_item_file_system_info(self, drive_id, drive_item_id, created_iso=None, modified_iso=None):
        import httpx
        status = self.answers.pop(0) if self.answers else 200
        if status != 200:
            req = httpx.Request("PATCH", "https://graph.test/v1.0/x")
            raise httpx.HTTPStatusError(str(status), request=req, response=httpx.Response(status, request=req))
        self.dates.append((drive_id, drive_item_id, created_iso, modified_iso))


def _restore_dated(monkeypatch, graph, metadata):
    from shared import restore_passes
    main_mod = _load_main()
    item = _mk_item()
    item.id, item.extra_data = "row", metadata
    worker = _mk_worker(main_mod, {item.blob_path: b"bytes"}, monkeypatch)

    async def sleep(_):
        return None
    monkeypatch.setattr(asyncio, "sleep", sleep)
    restore_passes.bind_job("job", None)
    try:
        failed = asyncio.run(worker._restore_file_to_sharepoint(graph, SimpleNamespace(external_id="site-1"), item))
        graph.notes = restore_passes.item_notes()
        return failed, restore_passes.failed_items()
    finally:
        restore_passes.bind_job(None, None)


@pytest.mark.parametrize("metadata", [
    {"structured": {"created_at": CREATED, "last_modified_at": MODIFIED}},                   # library files
    {"file": {"TimeCreated": CREATED, "TimeLastModified": MODIFIED}, "created": "x"},         # files of lists (SharePoint REST)
    {"raw": {"name": "doc.docx", "createdDateTime": "x", "fileSystemInfo": {"createdDateTime": CREATED, "lastModifiedDateTime": MODIFIED}}},
])
def test_a_restored_file_gets_its_original_dates(monkeypatch, metadata):
    graph = _DatedGraph(answers=[412, 503])
    failed, named = _restore_dated(monkeypatch, graph, metadata)
    assert graph.dates == [("drive-9", "new-item", CREATED, MODIFIED)]
    assert (failed, named) == (0, [])


@pytest.mark.parametrize("status", [423, 400])
def test_a_file_whose_dates_are_refused_is_restored_and_named(monkeypatch, status):
    """A locked file (423) stays as it is for ever: said in the result, not a failure of the job."""
    graph = _DatedGraph(answers=[status])
    failed, named = _restore_dated(monkeypatch, graph, {"structured": {"created_at": CREATED, "last_modified_at": MODIFIED}})
    assert len(graph.puts) == 1 and failed == (status == 400)
    assert [(i["name"], i["reason"]) for i in named] == ([("doc.docx", "dates_not_restored: HTTP 400")] if status == 400 else [])
    assert ["doc.docx (HTTP 423)" in n for n in graph.notes] == ([True] if status == 423 else [])


def test_a_backup_without_dates_asks_for_nothing(monkeypatch):
    graph = _DatedGraph()
    assert _restore_dated(monkeypatch, graph, {}) == (0, []) and graph.dates == []
