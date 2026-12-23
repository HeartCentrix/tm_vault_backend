"""Cross-resource restore of mail into every mail-bearing target type.

restore_cross_resource dispatched only MAILBOX / SHARED_MAILBOX to
_restore_email_to_mailbox; a ROOM_MAILBOX or USER_MAIL target fell to
`else: failed_count += 1`. And _restore_email_to_mailbox addressed Graph
with resource.external_id, which for a USER_MAIL row is `<uid>:mail`.
"""
from __future__ import annotations

import importlib.util
import os
import pathlib
import sys
import uuid
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
os.environ.setdefault("AUDIT_SERVICE_URL", "http://localhost:8000")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT))
_MAIN_PATH = _REPO_ROOT / "workers" / "restore-worker" / "main.py"
sys.path.insert(0, str(_MAIN_PATH.parent))
_spec = importlib.util.spec_from_file_location("rw_main_under_test_xres_mail", _MAIN_PATH)
_rw = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["rw_main_under_test_xres_mail"] = _rw
_spec.loader.exec_module(_rw)  # type: ignore[union-attr]


def _resource(rtype, external_id="uid-1", extra=None):
    return SimpleNamespace(id=uuid.uuid4(), type=SimpleNamespace(value=rtype),
                           external_id=external_id, extra_data=extra or {}, tenant_id=uuid.uuid4())


@pytest.mark.parametrize("rtype", ["MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_MAIL"])
async def test_cross_resource_restores_mail_into_every_mailbox_type(rtype, monkeypatch):
    monkeypatch.setattr(_rw.settings, "MAIL_RESTORE_V2_ENABLED", False)   # the per-message path
    target = _resource(rtype)
    worker = object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"
    restored = []

    async def _get(model, key):
        return target if model is _rw.Resource else SimpleNamespace(id=key)

    async def _client(tenant):
        return object()

    async def _email(graph, resource, item, session=None):
        restored.append((resource, item))
        return _rw.MailAttachmentResult(0, False)

    worker.get_graph_client = _client
    worker._restore_email_to_mailbox = _email
    item = SimpleNamespace(id=uuid.uuid4(), item_type="EMAIL")
    result = await worker.restore_cross_resource(
        SimpleNamespace(get=_get), [item], {}, {"targetResourceId": str(target.id)})
    assert (result["restored_count"], result["failed_count"]) == (1, 0)
    assert restored == [(target, item)]


async def test_email_to_user_mail_target_uses_graph_user_id_not_suffixed_row_id(monkeypatch):
    worker = object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"
    calls = []

    async def _raw(item, reader):
        return {"subject": "s"}

    class _Graph:
        async def json_create_non_draft_message(self, user_id, folder, payload):
            calls.append(user_id)
            return None

    monkeypatch.setattr(_rw, "load_mail_raw", _raw)
    monkeypatch.setattr(_rw, "email_blob_reader", lambda *a, **k: None)
    target = _resource("USER_MAIL", external_id="uid-1:mail", extra={"user_id": "uid-1"})
    item = SimpleNamespace(id=uuid.uuid4(), item_type="EMAIL", tenant_id=target.tenant_id)
    with pytest.raises(RuntimeError):   # the stub's create returns no id
        await worker._restore_email_to_mailbox(_Graph(), target, item, session=None)
    assert calls == ["uid-1"]


# ── the legacy per-message path reports failures to its callers ──────────────
# _restore_email_to_mailbox logged attachment read / upload failures and
# returned None; a create with no id returned silently — every caller counted
# the message restored and the job ended COMPLETED.


class _AttGraph:
    def __init__(self, new_id="new-1", fail_names=()):
        self.new_id, self.fail_names, self.posted = new_id, set(fail_names), []

    async def json_create_non_draft_message(self, user_id, folder, payload):
        return self.new_id

    async def patch_sender_extended_properties(self, *a, **k):
        pass

    async def patch_original_timestamps(self, *a, **k):
        pass

    async def post_small_attachment(self, user_id, message_id, payload):
        if payload["name"] in self.fail_names:
            raise RuntimeError("upload refused")
        self.posted.append(payload["name"])


def _att(name, **extra):
    return SimpleNamespace(name=name, external_id=name, blob_path=extra.pop("blob_path", None),
                           extra_data={"parent_item_id": "m1", **extra})


@pytest.fixture
def legacy_mail(monkeypatch):
    import base64
    import sqlalchemy
    import shared.snapshot_reuse as reuse

    async def _raw(item, reader):
        return {"subject": "s"}

    async def _scope(session, sid):
        return sqlalchemy.true()

    class _Storage:
        def get_shard_for_item(self, att):
            raise RuntimeError("blob store unreachable")

    monkeypatch.setattr(_rw, "load_mail_raw", _raw)
    monkeypatch.setattr(_rw, "email_blob_reader", lambda *a, **k: None)
    monkeypatch.setattr(_rw, "azure_storage_manager", _Storage())
    monkeypatch.setattr(reuse, "items_scope", _scope)
    ok = base64.b64encode(b"x").decode()
    atts = [_att("ok.txt", inline_b64=ok), _att("refused.txt", inline_b64=ok),
            _att("unreadable.pdf", blob_path="mail/unreadable")]

    class _Session:
        async def execute(self, stmt):
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: atts))

    worker = object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"
    item = SimpleNamespace(id=uuid.uuid4(), external_id="m1", item_type="EMAIL", snapshot_id=uuid.uuid4(),
                           tenant_id=uuid.uuid4())
    return worker, item, _Session()


async def test_legacy_email_restore_returns_its_attachment_failures(legacy_mail):
    worker, item, session = legacy_mail
    graph = _AttGraph(fail_names={"refused.txt"})
    failed = await worker._restore_email_to_mailbox(graph, _resource("MAILBOX"), item, session=session)
    assert failed == _rw.MailAttachmentResult(2, False)                      # unreadable blob + refused upload
    assert graph.posted == ["ok.txt"]       # the message and its good attachment stay


async def test_legacy_email_restore_raises_when_create_returns_no_id(legacy_mail):
    worker, item, session = legacy_mail
    with pytest.raises(Exception):
        await worker._restore_email_to_mailbox(_AttGraph(new_id=None), _resource("MAILBOX"), item, session=session)


def _caller_worker(target):
    worker = object.__new__(_rw.RestoreWorker)
    worker.worker_id = "w"

    async def _client(tenant):
        return object()

    async def _email(graph, resource, item, session=None):
        return _rw.MailAttachmentResult(2 if item.name == "partial" else 0,
                                        _rw.attachments_skipped_at_backup(item))

    worker.get_graph_client = _client
    worker._restore_email_to_mailbox = _email
    return worker


def _caller_session(target):
    async def _get(model, key):
        if model is _rw.Resource:
            return target
        if model is _rw.Snapshot:
            return SimpleNamespace(id=key, resource_id=target.id)
        return SimpleNamespace(id=key)

    async def _execute(stmt):
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: target))

    return SimpleNamespace(get=_get, execute=_execute)


@pytest.mark.parametrize("handler", ["restore_in_place", "restore_cross_user", "restore_cross_resource"])
async def test_legacy_mail_attachment_failures_end_the_job_partial(handler, monkeypatch):
    monkeypatch.setattr(_rw.settings, "MAIL_RESTORE_V2_ENABLED", False)
    target = _resource("MAILBOX")
    worker = _caller_worker(target)
    items = [SimpleNamespace(id=uuid.uuid4(), item_type="EMAIL", name=n, snapshot_id=uuid.uuid4())
             for n in ("clean", "partial")]
    spec = {"targetUserId": str(target.id), "targetResourceId": str(target.id)}
    result = await getattr(worker, handler)(_caller_session(target), items, {}, spec)
    assert (result["restored_count"], result["failed_count"]) == (2, 1)
    assert any("2 mail attachment(s)" in note for note in result["manual_actions"])
    assert _rw.decide_restore_terminal_status(result["restore_type"], result).status.value == "PARTIAL"


async def test_partial_mail_selection_recovers_all_siblings_without_duplicating_one():
    worker = object.__new__(_rw.RestoreWorker)
    sid = uuid.uuid4()
    parent = SimpleNamespace(item_type="EMAIL", external_id="m", snapshot_id=sid)

    def att(key):
        return SimpleNamespace(item_type="EMAIL_ATTACHMENT", external_id=key, snapshot_id=sid,
                               extra_data={}, parent_external_id=None)

    removed = att("m::deleted")
    removed.is_deleted = True
    unrelated = att("other::three")
    unrelated.parent_external_id = "another"

    async def stream(*args, **kwargs):
        assert kwargs["snapshot_ids"] == [str(sid)]
        yield [att("m::one"), att("m::two"), unrelated, removed]

    worker.stream_snapshot_items_by_group = stream
    rows = await worker._with_email_attachments([parent, att("m::one"), removed])
    assert [i.external_id for i in rows] == ["m", "m::one", "m::two"]


def test_conflicting_parent_receipts_cannot_attach_to_another_message():
    from shared.mail_raw import attachment_parent
    row = SimpleNamespace(extra_data={"parent_item_id": "m"}, parent_external_id="m", external_id="other::file")
    with pytest.raises(ValueError, match="conflicting attachment"):
        attachment_parent(row)


@pytest.mark.parametrize("names, failed, status", [(("clean", "partial"), 1, "PARTIAL"), (("clean", "also clean"), 0, "COMPLETED")])
@pytest.mark.parametrize("handler", ["restore_in_place", "restore_cross_user", "restore_cross_resource"])
async def test_missing_at_backup_is_said_per_message_and_no_failure_in_legacy_restore(handler, names, failed, status, monkeypatch):
    """Only the mail that lost two attachments of the backup is a failure; both lack what the backup never had."""
    monkeypatch.setattr(_rw.settings, "MAIL_RESTORE_V2_ENABLED", False)
    target = _resource("MAILBOX")
    worker = _caller_worker(target)
    items = [SimpleNamespace(id=uuid.uuid4(), item_type="EMAIL", name=n, snapshot_id=uuid.uuid4(),
                             external_id=n, extra_data={"attachments_skipped": "attachment_list_404"})
             for n in names]
    spec = {"targetUserId": str(target.id), "targetResourceId": str(target.id)}
    result = await getattr(worker, handler)(_caller_session(target), items, {}, spec)
    assert (result["restored_count"], result["failed_count"]) == (2, failed)
    assert any("2 message(s)" in note and "backup" in note for note in result["manual_actions"])
    assert any("2 mail attachment(s)" in note for note in result["manual_actions"]) == bool(failed)
    assert _rw.decide_restore_terminal_status(result["restore_type"], result).status.value == status


async def test_legacy_skip_receipt_requires_missing_children(legacy_mail):
    worker, item, _ = legacy_mail
    item.extra_data = {"attachments_skipped": "source_gone_404"}
    _rw.bind_job("job", None)
    result = await worker._restore_email_to_mailbox(_AttGraph(), _resource("MAILBOX"), item, session=None)
    assert result == _rw.MailAttachmentResult(0, True) and _rw.failed_items() == []

@pytest.mark.parametrize("handler", ["restore_cross_user", "restore_cross_resource"])
@pytest.mark.parametrize("resumed", [False, True])
async def test_room_booking_targets_calendar_without_inviting_or_duplicating(handler, resumed, monkeypatch):
    target = _resource("ROOM_MAILBOX", external_id="room-id")
    worker = _caller_worker(target)
    monkeypatch.setattr(_rw, "job_resumed", lambda: resumed)
    posted, replayed, mail = [], [], []

    def event(key, **raw):
        return SimpleNamespace(id=uuid.uuid4(), item_type="CALENDAR_EVENT", name=key, external_id=key,
                               extra_data={"raw": {"subject": "Booking", **raw}})

    master = event("series", type="seriesMaster", attendees=[{"emailAddress": {"address": "guest@example.invalid"}}])
    child = event("instance", type="occurrence", seriesMasterId="series")

    class Graph:
        async def create_calendar_event(self, user, payload, transaction_id):
            posted.append((user, payload))
            return {"id": "booking-id"}

        async def list_restore_key_ids(self, path):
            assert path == "/users/room-id/events"
            return {_rw.restore_key(master.id): "booking-id"}

    async def client(tenant):
        return Graph()

    async def replay(session, graph, user, item, destination, check_existing):
        replayed.append((user, item.id, destination, check_existing))
        return 1

    async def email(*args, **kwargs):
        mail.append(True)
        return _rw.MailAttachmentResult(0, False)

    worker.get_graph_client = client
    worker._replay_event_attachments = replay
    worker._restore_email_to_mailbox = email
    spec = {"targetUserId": str(target.id), "targetResourceId": str(target.id)}
    result = await getattr(worker, handler)(_caller_session(target), [child, master], {}, spec)
    assert not mail
    assert replayed == [("room-id", master.id, "booking-id", resumed)]
    assert (result["restored_count"], result["failed_count"]) == (1, 1)
    if resumed:
        assert not posted
    else:
        (user, payload), = posted
        assert user == "room-id"
        assert not payload.get("attendees")
        assert "guest@example.invalid" in payload["body"]["content"]


@pytest.mark.parametrize("handler", ["restore_cross_user", "restore_cross_resource"])
async def test_room_booking_without_payload_is_failed(handler):
    target = _resource("ROOM_MAILBOX")
    worker = _caller_worker(target)
    items = [SimpleNamespace(id=uuid.uuid4(), item_type="CALENDAR_EVENT", external_id="ev", name="booking",
                             extra_data={"raw": value}) for value in (None, "invalid")]
    spec = {"targetUserId": str(target.id), "targetResourceId": str(target.id)}
    result = await getattr(worker, handler)(_caller_session(target), items, {}, spec)
    assert (result["restored_count"], result["failed_count"]) == (0, 2)


@pytest.mark.parametrize("handler", ["restore_in_place", "restore_cross_user", "restore_cross_resource"])
async def test_missing_contact_photo_keeps_contact_and_reports_partial(monkeypatch, handler):
    target = _resource("USER_CONTACTS", "account:contacts")
    worker = _caller_worker(target)
    monkeypatch.setattr(_rw.settings, "CONTACT_RESTORE_ENGINE_ENABLED", True)
    item = SimpleNamespace(id=uuid.uuid4(), snapshot_id=uuid.uuid4(), item_type="USER_CONTACT",
                           name="Ada", external_id="c", extra_data={})

    class Engine:
        def __init__(self, graph, resource, **kwargs):
            assert kwargs["graph_user_id"] == "account"

        async def run(self, items):
            assert items == [item]
            return {"created": 1, "failed": 0, "photos_failed": 1}

    monkeypatch.setattr(_rw, "ContactRestoreEngine", Engine)
    spec = {"targetUserId": str(target.id), "targetResourceId": str(target.id)}
    result = await getattr(worker, handler)(_caller_session(target), [item], {}, spec)
    assert (result["restored_count"], result["failed_count"]) == (1, 1)
    assert any("photo" in action for action in result["manual_actions"])
    assert _rw.decide_restore_terminal_status(result["restore_type"], result).status.value == "PARTIAL"
