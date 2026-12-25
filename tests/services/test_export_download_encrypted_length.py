"""At-rest encryption makes an object 115 bytes and more larger than its content. The download announced the stored length and
delivered the content: the server broke off at the end, the browser showed a failed download and Activity an interrupted one.

A real server and a real client: only they notice a Content-Length that is not kept."""
from __future__ import annotations

import asyncio
import os
import socket
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest
import uvicorn

sys.path[:0] = [str(Path(__file__).parent), str(Path(__file__).parents[1])]
from encrypted_store import EncryptedStore  # noqa: E402
from test_export_download_streaming import _FakeSession, _export_job, _js  # noqa: E402
from shared import azure_storage  # noqa: E402
from shared.crypto import runtime  # noqa: E402
from shared.database import get_db  # noqa: E402
from shared.security import get_current_user_from_token  # noqa: E402

PATH, MIB = "j/export.zip", 1 << 20


@pytest.fixture
def server(monkeypatch):
    """(store, job, fetch, events): ``fetch()`` downloads the export of ``job`` over HTTP."""
    store, job, events = EncryptedStore(), _export_job(), []
    job.result = {"container": "exports", "blob_path": PATH}

    async def allow(*_):
        pass

    async def event(**kw):
        events.append((kw["action"], kw["details"]))
    monkeypatch.setattr(_js, "ensure_job_access", allow)
    monkeypatch.setattr("shared.audit.emit_audit_event", event)
    monkeypatch.setattr(azure_storage.azure_storage_manager, "get_default_shard", lambda: store.shard)
    monkeypatch.setitem(_js.app.dependency_overrides, get_db, lambda: _FakeSession(job))
    monkeypatch.setitem(_js.app.dependency_overrides, get_current_user_from_token, lambda: {"id": "u", "roles": []})
    with socket.create_server(("127.0.0.1", 0)) as taken:
        port = taken.getsockname()[1]
    http = uvicorn.Server(uvicorn.Config(_js.app, port=port, lifespan="off", log_level="critical"))
    thread = threading.Thread(target=http.run, daemon=True)
    thread.start()
    while not http.started:
        time.sleep(0.01)

    def fetch(query=""):
        return httpx.get(f"http://127.0.0.1:{port}/api/v1/exports/{job.id}/download{query}", timeout=30)
    yield store, job, fetch, events
    http.should_exit = True
    thread.join(5)
    runtime.configure(None)


def _raw(job, **more):
    job.result = {"output_mode": "raw_single", "source_container": "files", "source_blob_path": "f", "original_name": "f.bin", **more}


@pytest.mark.parametrize("size", [1, 26, MIB, MIB + 1, 5 * MIB + 7])
@pytest.mark.parametrize("encrypted", [True, False])
def test_an_export_arrives_whole_with_its_true_length(server, size, encrypted):
    store, job, fetch, events = server
    data = os.urandom(size)
    asyncio.run(store.put("exports", PATH, data, encrypted=encrypted))
    answer = fetch()
    assert (answer.status_code, answer.headers["content-length"]) == (200, str(size)) and answer.content == data
    assert [a for a, _ in events] == ["EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOADED"] and events[-1][1]["byteSize"] == size


@pytest.mark.parametrize("written, now", [(True, False), (False, True)])
def test_the_object_tells_whether_it_is_encrypted_not_the_present_setting(server, written, now):
    store, job, fetch, events = server
    asyncio.run(store.put("exports", PATH, b"PK the whole export", encrypted=written))
    store.switch(now)
    assert fetch().content == b"PK the whole export" and events[-1][0] == "EXPORT_DOWNLOADED"


@pytest.mark.parametrize("encrypted", [True, False])
@pytest.mark.parametrize("recorded", [{}, {"size_bytes": 0}, {"size_bytes": 300}])
def test_a_single_file(server, encrypted, recorded):
    store, job, fetch, events = server
    _raw(job, **recorded)
    asyncio.run(store.put("files", "f", b"x" * 300, encrypted=encrypted))
    answer = fetch()
    assert (answer.status_code, answer.headers["content-length"], len(answer.content)) == (200, "300", 300)
    assert events[-1][0] == "EXPORT_DOWNLOADED"


@pytest.mark.parametrize("encrypted", [True, False])
@pytest.mark.parametrize("recorded", [299, 301])
def test_a_single_file_of_another_length_than_the_backup_recorded_is_damaged(server, encrypted, recorded):
    store, job, fetch, events = server
    _raw(job, size_bytes=recorded)
    asyncio.run(store.put("files", "f", b"x" * 300, encrypted=encrypted))
    try:
        assert fetch().status_code >= 500
    except httpx.RemoteProtocolError:
        pass
    assert events[-1][0] == "EXPORT_DOWNLOAD_FAILED"


@pytest.mark.parametrize("encrypted", [True, False])
def test_an_empty_file(server, encrypted):
    store, job, fetch, events = server
    _raw(job)
    asyncio.run(store.put("files", "f", b"", encrypted=encrypted))
    answer = fetch()
    assert (answer.status_code, answer.headers["content-length"], answer.content) == (200, "0", b"")


@pytest.mark.parametrize("lost", [1, 20, MIB, MIB + 20, 2 * MIB + 40])
def test_a_cut_off_object_is_no_finished_download(server, lost):
    store, job, fetch, events = server
    asyncio.run(store.put("exports", PATH, os.urandom(3 * MIB)))
    store.s3.objects[f"exports/{PATH}"] = store.s3.objects[f"exports/{PATH}"][:-lost]
    try:
        assert fetch().status_code >= 500       # nothing sent yet
    except httpx.RemoteProtocolError:
        pass                                    # broken off: a browser shows a failed download
    assert events[-1][0] == "EXPORT_DOWNLOAD_FAILED"


def test_the_check_before_a_download(server):
    store, job, fetch, events = server
    asyncio.run(store.put("exports", PATH, b"PK"))
    answer = fetch("?probe=true")
    assert (answer.status_code, answer.content, events) == (200, b"", [])
