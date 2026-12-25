"""A 412 on the way to a restored mail or event does not cost it its attachment.

Exchange writes a new message itself in the first seconds after the create and refuses a write that overlaps its own (412).
For a file of 3 MB and more the refusal comes on a piece of the upload session: it was raised as a RuntimeError, which
nothing sent again ("uploadSession chunk failed at 4194304-8388607: HTTP 412", real tenant 2026-12-23).

Real restore code and real GraphClient; only the HTTP edge is a fake Exchange.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import pathlib
import sys
from types import SimpleNamespace

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_WORKER = _ROOT / "workers" / "restore-worker"
for _p in (str(_ROOT), str(_WORKER)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import mail_restore  # noqa: E402
from shared.graph_client import GraphClient  # noqa: E402

_spec = importlib.util.spec_from_file_location("rw_attachment_conflict", _WORKER / "main.py")
rw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = rw
_spec.loader.exec_module(rw)

BIG = bytes(range(256)) * 4 * 1024 * 9      # 9 MiB: three pieces of an upload session
SMALL = b"small"


class Exchange:
    """Attachments of one item. ``answers``: used up one per write (a session, a piece, a small file); 200 = accept.
    A refused session is gone: a piece sent to it again answers 404."""

    def __init__(self, answers):
        self.answers, self.sessions, self.files = list(answers), {}, []

    def __call__(self, request):
        answer = self.answers.pop(0) if self.answers else 200
        path = str(request.url)
        if request.method == "PUT" and path not in self.sessions:
            return httpx.Response(404)
        if answer != 200:
            if request.method == "PUT" and answer == 412:
                self.sessions.pop(path)
            return httpx.Response(answer, headers={"Retry-After": "1"}, json={"error": {"code": "ErrorIrresolvableConflict"}})
        if path.endswith("/createUploadSession"):
            url = f"https://outlook.office.com/upload/{len(self.sessions)}-{len(self.answers)}"
            self.sessions[url] = b""
            return httpx.Response(201, json={"uploadUrl": url})
        if request.method == "PUT":
            self.sessions[path] += request.content
            if len(self.sessions[path]) == int(request.headers["Content-Range"].rsplit("/", 1)[1]):
                self.files.append(self.sessions.pop(path))
                return httpx.Response(201)
            return httpx.Response(200, json={})
        import base64
        self.files.append(base64.b64decode(json.loads(request.content)["contentBytes"]))
        return httpx.Response(201, json={"id": "file"})


def _run(kind, exchange, content):
    async def go():
        graph = GraphClient("app", "secret", "tenant")
        http = httpx.AsyncClient(transport=httpx.MockTransport(exchange))

        async def shared():
            return http

        async def token():
            return "token"
        graph._get_shared_http, graph._get_token = shared, token

        async def read(*_):
            return content
        row = SimpleNamespace(id="row", external_id="m::f", name="f.bin", blob_path="b", content_size=len(content),
                              extra_data={"attachment_kind": "#microsoft.graph.fileAttachment"})
        if kind == "mail":
            engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                                    mail_restore.MODE_SEPARATE)
            engine._read_attachment_blob = read
            return await engine._replay_attachments("new", [row])
        worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
        worker.worker_id, worker._download_blob_content = "w", read

        class Session:
            async def execute(self, statement):
                return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [row]))
        event = SimpleNamespace(id="e", snapshot_id="s", name="e", extra_data={"raw": {"id": "m"}, "event_attachment_ids": ["f"]})
        return await worker._replay_event_attachments(Session(), graph, "u", event, "new", check_existing=False)
    return asyncio.run(go())


@pytest.fixture(autouse=True)
def _no_waits(monkeypatch):
    async def sleep(_):
        return None
    monkeypatch.setattr(asyncio, "sleep", sleep)


@pytest.mark.parametrize("kind", ["mail", "event"])
@pytest.mark.parametrize("content,answers", [
    pytest.param(BIG, [200, 200, 412], id="a piece in the middle, as seen live"),
    pytest.param(BIG, [200, 200, 200, 412], id="the last piece, which writes the attachment on the message"),
    pytest.param(BIG, [412], id="the session itself"),
    pytest.param(BIG, [200, 412, 200, 200, 412], id="twice"),
    pytest.param(SMALL, [412], id="a small file"),
    pytest.param(SMALL, [429] * 54 + [412, 412], id="after long throttling, which is load and leaves the tries for the conflict"),
])
def test_the_attachment_arrives_once_after_a_conflict(kind, content, answers):
    exchange = Exchange(answers)
    assert _run(kind, exchange, content) == 0
    assert exchange.files == [content]


@pytest.mark.parametrize("kind", ["mail", "event"])
@pytest.mark.parametrize("content", [BIG, SMALL], ids=["big", "small"])
def test_a_conflict_that_never_ends_is_a_failed_attachment(kind, content):
    exchange = Exchange([412] * 200)
    assert _run(kind, exchange, content) == 1
    assert exchange.files == [] and len(exchange.answers) > 150


def test_a_piece_refused_for_another_reason_is_not_uploaded_again():
    exchange = Exchange([200, 400])
    assert _run("mail", exchange, BIG) == 1
    assert exchange.files == [] and exchange.answers == []
