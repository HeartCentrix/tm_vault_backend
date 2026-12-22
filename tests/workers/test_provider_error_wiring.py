"""The backup and restore workers hand the error they could not classify to shared/provider_error, once per site."""
from __future__ import annotations

import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")

from shared import provider_error as pe  # noqa: E402

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_PATH = _ROOT / "workers" / "backup-worker" / "main.py"
sys.path.insert(0, str(_PATH.parent))
_spec = importlib.util.spec_from_file_location("bw_provider_error", _PATH)
bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_provider_error"] = bw
_spec.loader.exec_module(bw)

SNAP = SimpleNamespace(id="snap-1")


@pytest.fixture(autouse=True)
def clean():
    pe._RUNS.clear()
    yield
    pe._RUNS.clear()


@pytest.fixture
def worker():
    w = bw.BackupWorker.__new__(bw.BackupWorker)
    w.worker_id = "w"
    return w


def refused(status, code="unheardOf"):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/users/u/messages")
    response = httpx.Response(status, json={"error": {"code": code, "message": "m"}}, request=request)
    return httpx.HTTPStatusError(f"HTTP {status}", request=request, response=response)


def sites():
    return [(r["site"], r.get("status")) for r in pe.noted("snap-1")]


async def test_a_degraded_reason_written_while_handling_an_error_keeps_that_error(worker):
    worker._patch_snapshot_extra_data = AsyncMock(return_value=True)
    await worker._stamp_snapshot_degraded("snap-1", "3 messages not read")   # no error in hand: the reason says it
    assert not sites()
    try:
        raise refused(400)
    except httpx.HTTPStatusError:
        await worker._stamp_snapshot_degraded("snap-1", "group mailbox not read: HTTPStatusError")
    assert sites() == [("degraded", 400)]


@pytest.mark.parametrize("status,text,kept", [
    (400, "HTTP 400", True), (403, "HTTP 403", True), (423, "HTTP 423", True), (404, "HTTP 404", False), (429, "HTTP 429", False)])
async def test_a_onedrive_file_that_failed_for_no_known_reason(worker, monkeypatch, status, text, kept):
    monkeypatch.setattr(bw, "async_session_factory", lambda: (_ for _ in ()).throw(RuntimeError("no database here")))
    try:
        raise refused(status)
    except httpx.HTTPStatusError:
        await worker._enqueue_onedrive_retry(tenant=SimpleNamespace(id="t"), resource=SimpleNamespace(id="r"), snapshot=SNAP,
                                             file_payload={"id": "f1"}, drive_id="d1", err_text=text)
    assert sites() == ([("onedrive_file", status)] if kept else [])


@pytest.mark.parametrize("status,kept", [(400, True), (403, False)])
async def test_a_hidden_mail_folder_refused_for_an_unproven_reason(worker, status, kept):
    class Tree(dict):
        hidden = {"/Hidden": 3}

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _iter_pages(self, *a, **k):
            raise refused(status)
            yield
    worker._note_mail_exclusions = AsyncMock(return_value=True)
    assert await worker._refused_hidden_folder(Graph(), "u", SNAP, Tree(f1={"path": "/Hidden"}), "f1", refused(status))
    assert sites() == ([("mail_hidden_folder", status)] if kept else [])
    stored = worker._note_mail_exclusions.await_args.kwargs   # what the folder's entry gets
    assert stored.get("providerError") == (pe.noted("snap-1")[0]["id"] if kept else None)


def test_a_mail_whose_attachments_failed():
    from shared import resource_progress
    handle = resource_progress.begin_turn("work", snapshot="snap-1", type="USER_MAIL")
    try:
        bw._settle_mail_attachment_results([{"id": "m1"}, {"id": "m2"}], [refused(400), ([], 0)], set())
    finally:
        resource_progress.end_turn(handle)
    [record] = pe.noted("snap-1")
    assert (record["site"], record["resource"]["item"]) == ("mail_attachments", "m1")
