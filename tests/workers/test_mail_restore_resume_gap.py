"""A worker may die at any request of a mail restore. The resumed run must leave every mail whole, once, or
report it: it used to take any mail it found in the folder as done, without its attachments or dates.

The job's restore key is the last write of a mail. Key there: done. A mail this job created without the key:
add what is missing. Real engine and GraphClient; only Exchange (its HTTP answers) is a fake.
"""
from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import os
import pathlib
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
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

_spec = importlib.util.spec_from_file_location("rw_main_under_test_mail_resume",
                                               _ROOT / "workers" / "restore-worker" / "main.py")
_rw = importlib.util.module_from_spec(_spec)
sys.modules["rw_main_under_test_mail_resume"] = _rw
_spec.loader.exec_module(_rw)

SENT, RECEIVED = "2021-03-01T10:20:30Z", "2021-03-01T10:21:40Z"
FIELDS = {"SystemTime 0x0E06": "receivedDateTime", "SystemTime 0x0039": "sentDateTime"}
KEY = restore_passes.RESTORE_KEY_PROP
MB = 1024 * 1024
LINK_PROPS = ("sourceUrl", "providerType", "permission", "isFolder")


def _iso(when):
    return when.strftime("%Y-%m-%dT%H:%M:%SZ")


class Exchange:
    """One folder. ``dies_at``: (n, "before" | "after"): the worker dies at the n-th write, before or after
    Exchange carried it out. ``refuse``: {attachment name}: its POST is always refused."""

    def __init__(self, page=1):
        self.messages, self.log, self.dies_at, self.refuse, self.page = {}, [], None, set(), page
        self.uploads, self.list_refused = {}, False

    def add(self, imid="<m1@x>", age=timedelta(0), attachments=(), **fields):
        mid = f"msg-{len(self.messages) + 1}"
        now = _iso(datetime.now(timezone.utc) - age)
        self.messages[mid] = {"id": mid, "internetMessageId": imid, "createdDateTime": now, "sentDateTime": now,
                              "receivedDateTime": now, "from": {"emailAddress": {"address": "owner@x.com"}},
                              "attachments": list(attachments), "key": None, **fields}
        return self.messages[mid]

    def writes(self):
        return [line for line in self.log if not line.startswith("GET")]

    def __call__(self, request):
        path, write = request.url.path, request.method != "GET"
        self.log.append(f"{request.method} {path.rsplit('/', 1)[1]}")
        n = len(self.writes())
        if write and self.dies_at == (n, "before"):
            raise asyncio.CancelledError
        answer = self.answer(request, path)
        if write and self.dies_at == (n, "after"):
            raise asyncio.CancelledError
        return answer

    def answer(self, request, path):
        parts = path.split("/")
        if request.method == "GET" and path.endswith("/attachments"):
            if self.list_refused:
                return httpx.Response(403, json={"error": {"code": "ErrorAccessDenied"}})
            shown = self.messages[parts[-2]]["attachments"]
            if parts[1] == "v1.0":   # v1.0 has no such properties
                shown = [{k: v for k, v in a.items() if k not in LINK_PROPS} for a in shown]
            return httpx.Response(200, json={"value": shown})
        if request.method == "GET":
            return self.listing(request)
        if request.method == "PUT":
            return self.chunk(request, parts[-1])
        body = json.loads(request.content)
        if path.endswith("/createUploadSession"):
            url = f"https://outlook.office.com/upload/u{len(self.uploads) + 1}"
            self.uploads[url.rsplit("/", 1)[1]] = [parts[-3], body["AttachmentItem"], 0]
            return httpx.Response(200, json={"uploadUrl": url})
        if path.endswith("/attachments"):
            link = body["@odata.type"].endswith("referenceAttachment")
            # As measured live: v1.0 refuses every link, beta one without providerType or isFolder.
            if body["name"] in self.refuse or link and (parts[1] == "v1.0" or {"providerType", "isFolder"} - set(body)):
                return httpx.Response(400, json={"error": {"code": "ErrorInvalidProperty"}})
            if link:
                self.messages[parts[-2]]["attachments"].append(
                    {"id": uuid.uuid4().hex, "size": 576, "isInline": True, **body})
                return httpx.Response(201, json={"id": "a"})
            size = len(base64.b64decode(body["contentBytes"]))
            self.attach(parts[-2], body["name"], size, body.get("contentId"))
            return httpx.Response(201, json={"id": "a"})
        message = self.add(body.get("internetMessageId")) if request.method == "POST" else self.messages[parts[-1]]
        for prop in body.get("singleValueExtendedProperties", []):
            if prop["id"] in FIELDS:
                message[FIELDS[prop["id"]]] = prop["value"]
            elif prop["id"] == "String 0x0065":
                message["from"] = {"emailAddress": {"address": prop["value"]}}
            elif prop["id"] == KEY:
                message["key"] = prop["value"]
        message.update({k: v for k, v in body.items() if k == "isRead"})
        shown = {k: v for k, v in message.items() if k not in ("attachments", "key")}   # Graph does not echo the key
        return httpx.Response(201 if request.method == "POST" else 200, json=shown)

    def attach(self, mid, name, size, cid=None):
        self.messages[mid]["attachments"].append(
            {"id": uuid.uuid4().hex, "name": name, "size": size + 225, "contentId": cid, "isInline": bool(cid),
             "@odata.type": "#microsoft.graph.fileAttachment"})

    def chunk(self, request, upload):
        """An upload shows up as an attachment only when its last byte arrived."""
        entry = self.uploads[upload]
        entry[2] += len(request.content)
        if entry[2] < entry[1]["size"]:
            return httpx.Response(200, json={})
        self.attach(entry[0], entry[1]["name"], entry[1]["size"])
        return httpx.Response(201, json={})

    def listing(self, request):
        q = request.url.params
        if "$expand" not in q:   # a run that was not resumed asks for ids only
            return httpx.Response(200, json={"value": [{k: m[k] for k in ("id", "internetMessageId")}
                                                       for m in self.messages.values()]})
        assert KEY in q["$expand"]
        at = int(q.get("skip", 0))
        rows = [{k: v for k, v in m.items() if k not in ("attachments", "key")} |
                ({"singleValueExtendedProperties": [{"id": KEY, "value": m["key"]}]} if m["key"] else {})
                for m in list(self.messages.values())[at:at + self.page]]
        more = at + self.page < len(self.messages)
        nxt = {"@odata.nextLink": str(request.url.copy_set_param("skip", at + self.page))} if more else {}
        return httpx.Response(200, json={"value": rows, **nxt})


def _graph(exchange):
    gc = GraphClient("app", "secret", "tenant")
    http = httpx.AsyncClient(transport=httpx.MockTransport(exchange))

    async def shared():
        return http

    async def token():
        return "token"

    async def get(url, params=None, **k):
        response = await http.get(url, params=params)
        response.raise_for_status()
        return response.json()

    async def pages(url, params=None, headers=None):
        while url:
            page = await get(url, params)
            yield page
            url, params = page.get("@odata.nextLink"), None
    gc._get_shared_http, gc._get_token, gc._get, gc._iter_pages = shared, token, get, pages
    gc._mail_folder_path_cache = {("user-1", "primary", p): "folder-1" for p in ("/R/Inbox", "/Inbox")}
    return gc


RAW = {"internetMessageId": "<m1@x>", "subject": "s", "isRead": True, "parentFolderId": "folder-1",
       "from": {"emailAddress": {"name": "Ann", "address": "ann@x.com"}},
       "sentDateTime": SENT, "receivedDateTime": RECEIVED}
JOB, CREATED = uuid.uuid4(), datetime.now(timezone.utc) - timedelta(minutes=5)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    async def sleep(s):
        return None

    async def raw(item, reader):
        return dict(RAW)

    async def content(self, att):
        return b"x" * att.content_size
    monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)
    monkeypatch.setattr(mail_restore.asyncio, "sleep", sleep)
    monkeypatch.setattr(mail_restore.MailRestoreEngine, "_read_attachment_blob", content)


def _mail(external_id="m1"):
    return SimpleNamespace(id=uuid.uuid4(), external_id=external_id, name="s", item_type="EMAIL", folder_path="/Inbox",
                           extra_data={}, tenant_id="t-1", snapshot_id=uuid.uuid4())


def _att(name, size=1, cid=None, mail="m1"):
    return SimpleNamespace(id=uuid.uuid4(), external_id=f"{mail}::{name}{cid}", item_type="EMAIL_ATTACHMENT", name=name,
                           content_size=size, blob_path="p", tenant_id="t-1", extra_data={
                               "parent_item_id": mail, "attachment_kind": "#microsoft.graph.fileAttachment",
                               "content_id": cid, "is_inline": bool(cid)})


FILES = (("a.txt", 1, None), ("image001.png", 900, "img-a"), ("image001.png", 900, "img-b"), ("big.bin", 5 * MB, None))


def _items(files=FILES):
    return [_mail(), *(_att(*f) for f in files)]


async def _run(exchange, items, resumed=False, mode=mail_restore.MODE_SEPARATE):
    restore_passes.bind_job(JOB, None, resumed=CREATED.replace(tzinfo=None) if resumed else False, created_at=CREATED)
    engine = mail_restore.MailRestoreEngine(_graph(exchange), SimpleNamespace(external_id="user-1", tenant_id="t-1"),
                                            mode, separate_folder_root="/R")
    exchange.log.clear()
    return await engine.run(items)


async def _dies(exchange, items, n, when, **kw):
    await _death(exchange, (n, when), _run(exchange, items, **kw))


async def _death(exchange, at, run):
    """The whole worker is gone: what it had in flight for other mails stops too."""
    exchange.dies_at = at
    with pytest.raises(asyncio.CancelledError):
        await run
    others = asyncio.all_tasks() - {asyncio.current_task()}
    for task in others:
        task.cancel()
    await asyncio.gather(*others, return_exceptions=True)
    exchange.dies_at = None


def _whole(message, item, files=FILES):
    """Everything the backup has, once, and marked."""
    assert (message["sentDateTime"], message["receivedDateTime"]) == (SENT, RECEIVED)
    assert message["from"]["emailAddress"]["address"] == "ann@x.com"
    assert sorted((a["name"], a["size"] - 225) for a in message["attachments"]) == sorted(f[:2] for f in files)
    assert sorted(a["contentId"] or "" for a in message["attachments"]) == sorted(f[2] or "" for f in files)
    assert message["key"] == restore_passes.restore_key(item.id)


def _counts(summary):
    return summary["created"], summary["updated"], summary["failed"]


WRITES = 9   # create, 3 small attachments, upload session + 2 parts, sender PATCH, dates + key PATCH
WITHOUT_ATTACHMENTS = ["POST messages", "PATCH msg-1", "PATCH msg-1"]


@pytest.mark.parametrize("files", [FILES, ()], ids=["attachments", "no-attachments"])
async def test_the_restore_key_is_the_last_write(files):
    exchange, items = Exchange(), _items(files)
    assert _counts(await _run(exchange, items)) == (1, 0, 0)
    _whole(exchange.messages["msg-1"], items[0], files)
    assert exchange.log == WITHOUT_ATTACHMENTS if not files else (
        len(exchange.log) == WRITES and exchange.log[-1] == "PATCH msg-1")


@pytest.mark.parametrize("mode", [mail_restore.MODE_SEPARATE, mail_restore.MODE_OVERWRITE])
@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("n", range(1, WRITES + 1))
async def test_a_worker_that_dies_at_any_request_leaves_a_whole_mail_after_the_resume(n, when, mode):
    exchange, items = Exchange(), _items()
    await _dies(exchange, items, n, when, mode=mode)
    assert _counts(await _run(exchange, items, resumed=True, mode=mode)) == (1, 0, 0)
    assert list(exchange.messages) == ["msg-1"]
    _whole(exchange.messages["msg-1"], items[0])
    assert restore_passes.failed_items() == []


async def test_a_finished_mail_costs_a_resumed_run_nothing():
    exchange, items = Exchange(), _items()
    await _run(exchange, items)
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 0)
    assert exchange.log == ["GET messages"]


def _older_build(exchange, files, **fields):
    m = exchange.add(sentDateTime=SENT, receivedDateTime=RECEIVED, **{
        "from": {"emailAddress": {"address": "ann@x.com"}}, **fields})
    for name, size, cid in files:
        exchange.attach(m["id"], name, size, cid)
    return m


@pytest.mark.parametrize("files,requests", [((), ["GET messages"]), (FILES, ["GET messages", "GET attachments"])],
                         ids=["no-attachments", "attachments"])
async def test_a_whole_mail_of_an_older_build_is_left_as_it_is(files, requests):
    exchange, items = Exchange(), _items(files)
    _older_build(exchange, files)
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 0)
    assert exchange.log == requests and len(exchange.messages) == 1


async def test_a_mail_an_older_build_left_half_done_is_completed():
    exchange, items = Exchange(), _items()
    _older_build(exchange, FILES[:2])
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 0)
    (message,) = exchange.messages.values()
    _whole(message, items[0])


@pytest.mark.parametrize("present,why", [
    ((("r.txt", 10, None),), "one of two files of the same name"),
    ((("r.txt", 10, None), ("r.txt", 2 * MB, None)), "a file cut short"),
    ((("other.txt", 10, None),), "a file the backup does not have"),
])
async def test_attachments_that_cannot_be_told_apart_are_reported_never_doubled(present, why):
    exchange, items = Exchange(), _items((("r.txt", 10, None), ("r.txt", 5 * MB, None)))
    message = _older_build(exchange, present)
    summary = await _run(exchange, items, resumed=True)
    assert _counts(summary) == (1, 0, 1), why
    assert len(message["attachments"]) == len(present) and message["key"] is None
    assert restore_passes.failed_items()[0]["reason"].startswith("attachments_failed=")


async def test_attachments_that_cannot_be_listed_are_reported():
    exchange, items = Exchange(), _items()
    message = _older_build(exchange, FILES[:1])
    exchange.list_refused = True
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 1)
    assert len(message["attachments"]) == 1 and message["key"] is None


async def test_a_mail_reported_partial_by_the_first_run_is_not_clean_after_the_resume():
    exchange, items = Exchange(), _items()
    exchange.refuse = {"a.txt"}
    assert _counts(await _run(exchange, items)) == (1, 0, 1)
    assert exchange.messages["msg-1"]["key"] is None
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 1)      # still refused: reported again
    exchange.refuse = set()
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 0)      # accepted now: added, once
    _whole(exchange.messages["msg-1"], items[0])


async def test_two_backed_up_copies_of_one_mail_stay_two():
    """Same internetMessageId twice in a folder: the first run created one of them."""
    exchange, first, second = Exchange(), _mail("m1"), _mail("m2")
    await _dies(exchange, [first, second], 2, "before")
    assert _counts(await _run(exchange, [first, second], resumed=True)) == (2, 0, 0)
    assert {m["key"] for m in exchange.messages.values()} == {
        restore_passes.restore_key(first.id), restore_passes.restore_key(second.id)}


async def test_resumed_overwrite_leaves_the_users_own_mail_alone():
    """In the folder since before the job: only its flags are set, as in a run that was not resumed."""
    exchange, items = Exchange(), _items()
    own = _older_build(exchange, FILES[:1], isRead=False)
    own["createdDateTime"] = "2021-03-01T10:21:41Z"
    assert _counts(await _run(exchange, items, resumed=True, mode=mail_restore.MODE_OVERWRITE)) == (0, 1, 0)
    assert exchange.writes() == ["PATCH msg-1"] and own["isRead"] and len(own["attachments"]) == 1


async def test_mail_to_another_mailbox_by_cross_resource_resumes_like_any_other(monkeypatch):
    target = SimpleNamespace(id=uuid.uuid4(), type=SimpleNamespace(value="USER_MAIL"), external_id="user-1:mail",
                             extra_data={"user_id": "user-1"}, tenant_id=uuid.uuid4(), status="ACTIVE")
    exchange, items = Exchange(), _items()
    worker = object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"

    async def client(tenant):
        return _graph(exchange)

    async def get(model, key):
        return target

    async def execute(stmt):
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: target, all=lambda: []))

    async def as_they_are(mails):
        return mails
    worker.get_graph_client, worker._with_email_attachments = client, as_they_are
    session = SimpleNamespace(get=get, execute=execute)

    async def run(resumed):
        restore_passes.bind_job(JOB, None, resumed=CREATED.replace(tzinfo=None) if resumed else False, created_at=CREATED)
        return await worker.restore_cross_resource(session, items, {}, {"targetResourceId": str(target.id),
                                                                        "targetFolder": "/R"})
    await _death(exchange, (3, "after"), run(False))
    result = await run(True)
    assert (result["restored_count"], result["failed_count"], result["restore_type"]) == (1, 0, "CROSS_RESOURCE")
    (message,) = exchange.messages.values()
    _whole(message, items[0])


# ── link attachments (OneDrive / SharePoint files attached as a link) ──

URL = "https://contoso-my.sharepoint.com/:w:/g/personal/ann/" + "E" * 400 + "?e=x&web=1"
IN_BODY = f'<p>see <a href="{URL.replace("&", "&amp;")}"><img src="i.png">&nbsp;<b>plan v2.docx</b></a></p>'


def _link(url=URL, name="plan v2.docx", **link):
    """As the backup stores it. Before link_fields the row had no link at all: v1.0 never returned it."""
    return SimpleNamespace(id=uuid.uuid4(), external_id=f"m1::{name}", item_type="EMAIL_ATTACHMENT", name=name,
                           content_size=576, blob_path=None, tenant_id="t-1", extra_data={
                               "parent_item_id": "m1", "attachment_kind": "#microsoft.graph.referenceAttachment",
                               "resolved": False, "source_url": url, **({"link": link} if link else {})})


@pytest.fixture
def body(monkeypatch):
    def put(html, kind="html"):
        async def raw(item, reader):
            return {**RAW, "body": {"contentType": kind, "content": html}}
        monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    return put


async def test_a_link_attachment_is_restored_as_the_link_it_was():
    link = {"providerType": "oneDriveBusiness", "permission": "organizationEdit", "isFolder": True}
    exchange, items = Exchange(), [_mail(), _link(**link)]
    summary = await _run(exchange, items)
    assert (*_counts(summary), summary["links_in_body"]) == (1, 0, 0, 0)
    (att,) = exchange.messages["msg-1"]["attachments"]
    assert (att["name"], att["sourceUrl"]) == ("plan v2.docx", URL) and {k: att[k] for k in link} == link
    assert exchange.messages["msg-1"]["key"] == restore_passes.restore_key(items[0].id)


@pytest.mark.parametrize("url", [None, URL], ids=["older-backup", "refused"])
async def test_a_link_that_cannot_be_recreated_but_is_in_the_text_is_counted_not_failed(url, body):
    """The user still has the link. The count survives a resume, and nothing is tried again."""
    body(IN_BODY)
    exchange, items = Exchange(), [_mail(), _link(url)]
    exchange.refuse = {"plan v2.docx"}
    summary = await _run(exchange, items)
    assert (*_counts(summary), summary["links_in_body"]) == (1, 0, 0, 1)
    assert restore_passes.failed_items() == [] and exchange.messages["msg-1"]["attachments"] == []
    summary = await _run(exchange, items, resumed=True)
    assert (*_counts(summary), summary["links_in_body"]) == (1, 0, 0, 1)
    assert exchange.log == ["GET messages"]


@pytest.mark.parametrize("html,kind", [
    ("<p>x</p>", "html"),
    ("<p>plan v2.docx</p>", "html"),                                        # the name alone is no link
    ('<a href="https://x/other">my plan v2.docx.bak</a>', "html"),          # another file
    ('<a href="mailto:ann@x.com">plan v2.docx</a>', "html"),
    ("plan v2.docx", "text"),
])
@pytest.mark.parametrize("url", [None, URL], ids=["older-backup", "refused"])
async def test_a_link_that_is_nowhere_is_reported_with_its_address(html, kind, url, body):
    body(html, kind)
    exchange, items = Exchange(), [_mail(), _link(url)]
    exchange.refuse = {"plan v2.docx"}
    summary = await _run(exchange, items)
    assert (*_counts(summary), summary["links_in_body"]) == (1, 0, 1, 0)
    named = {f["name"]: f for f in restore_passes.failed_items() if f["name"]}["plan v2.docx"]
    assert named.get("link") == url and "link" in named["reason"]           # the whole address, not cut
    assert exchange.messages["msg-1"]["key"] is None


async def test_the_address_itself_in_a_plain_text_mail_counts_as_in_the_text(body):
    body(f"Hello\nplan v2.docx<{URL}>", "text")
    exchange, items = Exchange(), [_mail(), _link()]
    exchange.refuse = {"plan v2.docx"}
    assert (await _run(exchange, items))["links_in_body"] == 1


@pytest.mark.parametrize("html", ["<a " * 300_000, '<a href="https://x">' * 50_000, '<a href="https://x">' + "<" * 900_000])
async def test_a_hostile_mail_body_does_not_hold_the_worker(html, body):
    """Was a regular expression that never came back: the body is whatever a sender wrote."""
    body(html)
    started = time.monotonic()
    assert _counts(await _run(Exchange(), [_mail(), _link(None)])) == (1, 0, 1)
    assert time.monotonic() - started < 10


@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("n", [1, 2, 3, 4])
async def test_a_worker_that_dies_around_a_link_attachment_leaves_it_once(n, when):
    files = (("a.txt", 1, None),)
    exchange, items = Exchange(), [_mail(), _att(*files[0]), _link()]
    await _dies(exchange, items, n, when)
    assert _counts(await _run(exchange, items, resumed=True)) == (1, 0, 0)
    (message,) = exchange.messages.values()
    assert sorted(a["name"] for a in message["attachments"]) == ["a.txt", "plan v2.docx"]
    assert (message["sentDateTime"], message["receivedDateTime"]) == (SENT, RECEIVED)


async def test_the_job_says_how_many_links_are_only_in_the_text(monkeypatch, body):
    body(IN_BODY)
    target = SimpleNamespace(id=uuid.uuid4(), type=SimpleNamespace(value="MAILBOX"), external_id="user-1", extra_data={},
                             tenant_id=uuid.uuid4(), status="ACTIVE")
    exchange, worker = Exchange(), object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"

    async def client(tenant):
        return _graph(exchange)

    async def get(model, key):
        return target

    async def execute(stmt):
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: target, all=lambda: []))

    async def as_they_are(mails):
        return mails
    worker.get_graph_client, worker._with_email_attachments = client, as_they_are
    restore_passes.bind_job(JOB, None)
    result = await worker.restore_cross_user(SimpleNamespace(get=get, execute=execute), [_mail(), _link(None)], {},
                                             {"targetUserId": str(target.id), "targetFolder": "/R"})
    assert _rw.decide_restore_terminal_status(result["restore_type"], result).status.value == "COMPLETED"
    assert [a for a in result["manual_actions"] if a.startswith("1 link attachment(s)")], result["manual_actions"]
