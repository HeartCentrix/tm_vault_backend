"""A restored mail must keep its original sent/received dates and sender, or be reported.

Exchange writes a new message itself in the first seconds after the create (measured 2026-12-22). A PATCH
that overlaps another write is refused with 412 ErrorIrresolvableConflict, although we send no If-Match. The
restore printed the error and counted the mail as restored: it kept today's date in a COMPLETED job.

Real restore code and real GraphClient; only the HTTP edge is a fake Exchange.
"""
from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import sys
import uuid
from types import SimpleNamespace

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
os.environ.setdefault("AUDIT_SERVICE_URL", "http://localhost:8000")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
for _p in (str(_ROOT), str(_ROOT / "workers" / "restore-worker")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import mail_restore  # noqa: E402
from shared import restore_passes  # noqa: E402
from shared.graph_client import GraphClient  # noqa: E402

_spec = importlib.util.spec_from_file_location("rw_main_under_test_mail_dates",
                                               _ROOT / "workers" / "restore-worker" / "main.py")
_rw = importlib.util.module_from_spec(_spec)
sys.modules["rw_main_under_test_mail_dates"] = _rw
_spec.loader.exec_module(_rw)

SENT, RECEIVED, NOW = "2021-03-01T10:20:30Z", "2021-03-01T10:21:40Z", "2026-12-22T03:36:08Z"
RAW = {"internetMessageId": "<m1@x>", "subject": "s", "isRead": True,
       "from": {"emailAddress": {"name": "Ann", "address": "ann@x.com"}},
       "sentDateTime": SENT, "receivedDateTime": RECEIVED}
DATES, SENDER = "SystemTime 0x0E06", "String 0x0065"
CONFLICT = {"error": {"code": "ErrorIrresolvableConflict", "message": "The send or update operation could not be "
                      "performed because the change key passed in the request does not match the current change key."}}


class Exchange:
    """Messages by id. ``refuse``: {property id: [answers]}, used up one per PATCH carrying that property;
    an answer is an HTTP status or an exception to raise. "always" answers 412 every time."""

    def __init__(self, refuse=None):
        self.refuse, self.messages, self.patches = refuse or {}, {}, []

    def __call__(self, request):
        body = json.loads(request.content)
        if request.method == "POST":
            mid = f"new-{len(self.messages) + 1}"
            self.messages[mid] = {"received": NOW, "sent": NOW, "from": "owner@x.com"}
            return httpx.Response(201, json={"id": mid})
        assert request.method == "PATCH" and "If-Match" not in request.headers
        props = {p["id"]: p["value"] for p in body.get("singleValueExtendedProperties", [])}
        kind = next((k for k in (DATES, SENDER) if k in props), "metadata")
        self.patches.append(kind)
        answers = self.refuse.get(kind) or []
        answer = 412 if answers == "always" else answers.pop(0) if answers else 200
        if isinstance(answer, Exception):
            raise answer
        if answer != 200:
            return httpx.Response(answer, json=CONFLICT)
        message = self.messages.setdefault(request.url.path.rsplit("/", 1)[1], {})
        for prop, field in ((DATES, "received"), ("SystemTime 0x0039", "sent"), (SENDER, "from")):
            if prop in props:
                message[field] = props[prop]
        message.update({k: v for k, v in body.items() if k == "isRead"})
        return httpx.Response(200, json={"id": "x"})


RESTORED = {"received": RECEIVED, "sent": SENT, "from": "ann@x.com"}


def _graph(exchange):
    gc = GraphClient("app", "secret", "tenant")
    http = httpx.AsyncClient(transport=httpx.MockTransport(exchange))

    async def shared():
        return http

    async def token():
        return "token"
    gc._get_shared_http, gc._get_token = shared, token
    gc._mail_folder_path_cache = {("user-1", "primary", p): "folder-1" for p in ("/R/Inbox", "/Inbox")}
    return gc


@pytest.fixture(autouse=True)
def waits(monkeypatch):
    waited = []

    async def sleep(s):
        waited.append(s)

    async def raw(item, reader):
        return dict(RAW)
    for module in (mail_restore, _rw):
        monkeypatch.setattr(module, "load_mail_raw", raw)
        monkeypatch.setattr(module, "email_blob_reader", lambda *a, **k: None)
    monkeypatch.setattr(mail_restore.asyncio, "sleep", sleep)
    monkeypatch.setattr(_rw.settings, "MAIL_RESTORE_V2_ENABLED", False)   # cross_resource: the per-message path
    restore_passes.bind_job("job", None)
    return waited


def _item():
    return SimpleNamespace(id=uuid.uuid4(), external_id="m1", name="s", item_type="EMAIL", folder_path="/Inbox",
                           extra_data={}, tenant_id="t-1", snapshot_id=uuid.uuid4())


async def _engine_run(exchange, mode=mail_restore.MODE_SEPARATE, listing=None):
    graph = _graph(exchange)
    if listing:
        graph.list_folder_internet_message_ids = listing
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="user-1", tenant_id="t-1"), mode,
                                            separate_folder_root="/R")
    return await engine.run([_item()])


async def _job_result(path, exchange):
    """restored / failed counts of the job, through the engine or the per-message path other job types use."""
    if path == "engine":
        s = await _engine_run(exchange)
        return {"restored_count": s["created"] + s["updated"], "failed_count": s["failed"], "restore_type": "IN_PLACE"}
    target = SimpleNamespace(id=uuid.uuid4(), type=SimpleNamespace(value="MAILBOX"), external_id="user-1",
                             extra_data={}, tenant_id=uuid.uuid4())
    worker = object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"

    async def client(tenant):
        return _graph(exchange)

    async def get(model, key):
        return target

    async def no_attachments(stmt):
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))
    worker.get_graph_client = client
    return await worker.restore_cross_resource(SimpleNamespace(get=get, execute=no_attachments), [_item()], {},
                                               {"targetResourceId": str(target.id)})


@pytest.fixture(autouse=True)
def any_scope(monkeypatch):
    import sqlalchemy
    import shared.snapshot_reuse as reuse

    async def scope(session, sid):
        return sqlalchemy.true()
    monkeypatch.setattr(reuse, "items_scope", scope)


def _status(result):
    return _rw.decide_restore_terminal_status(result["restore_type"], result).status.value


@pytest.mark.parametrize("path", ["engine", "cross_resource"])
@pytest.mark.parametrize("answers", [[412], [412, 412], [503], [httpx.ReadTimeout("slow")]],
                         ids=["412", "412x2", "503", "timeout"])
@pytest.mark.parametrize("prop", [DATES, SENDER], ids=["dates", "sender"])
async def test_refused_patch_is_sent_again_until_the_mail_is_as_it_was(path, answers, prop):
    sends = len(answers) + 1
    exchange = Exchange({prop: list(answers)})
    result = await _job_result(path, exchange)
    assert exchange.messages == {"new-1": RESTORED}          # one copy, original dates and sender
    assert exchange.patches.count(prop) == sends
    assert (result["restored_count"], result["failed_count"], _status(result)) == (1, 0, "COMPLETED")


async def test_a_412_is_not_waited_out_like_a_server_error(waits):
    """It overlapped one short write of Exchange. Common right after the attachments."""
    exchange = Exchange({DATES: [412, 412]})
    assert _status(await _job_result("engine", exchange)) == "COMPLETED"
    assert waits == [0.5, 1.0]


@pytest.mark.parametrize("path", ["engine", "cross_resource"])
@pytest.mark.parametrize("prop,reason", [(DATES, "dates_not_restored"), (SENDER, "sender_not_restored")])
async def test_mail_that_cannot_get_its_dates_or_sender_back_is_reported(path, prop, reason, waits):
    exchange = Exchange({prop: "always"})
    result = await _job_result(path, exchange)
    assert list(exchange.messages) == ["new-1"]              # kept, never created again
    assert (result["restored_count"], result["failed_count"], _status(result)) == (1, 1, "PARTIAL")
    (failed,) = restore_passes.failed_items()
    assert failed["external_id"] == "m1" and f"{reason}: HTTP 412" in failed["reason"]
    assert exchange.patches.count(prop) <= 10 and sum(waits) <= 60


async def test_overwrite_metadata_patch_refused_once_is_sent_again():
    async def listing(user, folder):
        return {"<m1@x>": "old-1"}
    exchange = Exchange({"metadata": [412]})
    summary = await _engine_run(exchange, mail_restore.MODE_OVERWRITE, listing)
    assert (summary["updated"], summary["failed"]) == (1, 0), summary["items"]
    assert exchange.messages == {"old-1": {"isRead": True}}


async def test_overwrite_never_adds_second_copies_when_the_folder_cannot_be_listed():
    async def listing(user, folder):
        raise RuntimeError("listing refused")
    exchange = Exchange()
    summary = await _engine_run(exchange, mail_restore.MODE_OVERWRITE, listing)
    assert exchange.messages == {}
    assert (summary["created"], summary["updated"], summary["failed"]) == (0, 0, 1)
    assert restore_passes.failed_items()[0]["reason"].startswith("folder_listing_failed: RuntimeError")


async def test_overwrite_lists_the_folder_again_after_a_dropped_connection():
    calls = []

    async def listing(user, folder):
        calls.append(folder)
        if len(calls) == 1:
            raise httpx.ReadTimeout("slow")
        return {"<m1@x>": "old-1"}
    exchange = Exchange()
    summary = await _engine_run(exchange, mail_restore.MODE_OVERWRITE, listing)
    assert len(calls) == 2 and list(exchange.messages) == ["old-1"] and summary["updated"] == 1
