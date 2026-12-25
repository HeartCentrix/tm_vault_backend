"""Mail restore must wait out Exchange throttling instead of dropping mail.

Rehearsal VM: an 11-message IN_PLACE restore ended `created=10 failed=1`;
the failed one was `exhausted: HTTPStatusError: 429` after ~40 s (5 tries,
1-16 s backoff), and every sender/timestamp PATCH 429 was logged and dropped
so 10 restored mails kept server-now dates and the mailbox owner as sender.
Throttling is load, not failure: retries are bounded by time waited
(ProviderReadBudget), and the post-create PATCHes retry too.
"""
from __future__ import annotations

import os
import pathlib
import sys
from types import SimpleNamespace

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
for _p in (str(_ROOT), str(_ROOT / "workers" / "restore-worker")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import mail_restore  # noqa: E402

RAW = {"internetMessageId": "<m1@x>", "subject": "s",
       "from": {"emailAddress": {"name": "Ann", "address": "ann@x.com"}},
       "sentDateTime": "2024-01-15T10:30:00Z", "receivedDateTime": "2024-01-15T10:31:00Z"}


def _throttle(retry_after="10"):
    req = httpx.Request("POST", "https://graph.microsoft.com/v1.0/users/u/messages")
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    return httpx.HTTPStatusError("429 Too Many Requests", request=req,
                                 response=httpx.Response(429, headers=headers, request=req))


class _Graph:
    def __init__(self, create_429=0, patch_429=0, always_429=False):
        self.create_429, self.patch_429, self.always_429 = create_429, patch_429, always_429
        self.calls = {"create": 0, "sender": 0, "times": 0}

    def _maybe_throttle(self, kind, budget):
        self.calls[kind] += 1
        if self.always_429 or self.calls[kind] <= budget:
            raise _throttle()

    async def json_create_non_draft_message(self, user_id, folder_id, payload):
        self._maybe_throttle("create", self.create_429)
        return "new-id"

    async def patch_sender_extended_properties(self, user_id, message_id, **kw):
        self._maybe_throttle("sender", self.patch_429)

    async def patch_original_timestamps(self, user_id, message_id, **kw):
        self._maybe_throttle("times", self.patch_429)


@pytest.fixture
def sleeps(monkeypatch):
    waited = []

    async def _sleep(s):
        waited.append(s)

    async def _raw(item, reader):
        return dict(RAW)

    monkeypatch.setattr(mail_restore.asyncio, "sleep", _sleep)
    monkeypatch.setattr(mail_restore, "load_mail_raw", _raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)
    return waited


async def _run(graph):
    target = SimpleNamespace(external_id="user-1", tenant_id="t-1")
    engine = mail_restore.MailRestoreEngine(graph, target, mail_restore.MODE_SEPARATE)

    async def _folders(plan, buckets=None):
        return {k: "folder-1" for k in plan.messages}

    async def _sieve(folder_map):
        return {}

    engine.ensure_folders, engine.build_sieve = _folders, _sieve
    item = SimpleNamespace(id="i1", external_id="m1", item_type="EMAIL", folder_path="/Inbox",
                           extra_data={}, tenant_id="t-1")
    return await engine.run([item])


async def test_throttled_create_waits_out_retry_after_and_restores(sleeps):
    graph = _Graph(create_429=8)                     # > MAIL_RESTORE_MAX_RETRIES (5)
    summary = await _run(graph)
    assert (summary["created"], summary["failed"]) == (1, 0), summary["items"]
    assert graph.calls["create"] == 9
    assert sleeps and min(sleeps) >= 10.0            # Retry-After honoured


async def test_throttled_sender_and_timestamp_patches_are_retried(sleeps):
    graph = _Graph(patch_429=3)
    summary = await _run(graph)
    assert summary["created"] == 1
    assert graph.calls["sender"] == 4 and graph.calls["times"] == 4


async def test_endless_throttle_is_still_bounded(sleeps):
    summary = await _run(_Graph(always_429=True))
    assert summary["failed"] == 1
    assert summary["items"][0]["reason"].startswith("exhausted: HTTPStatusError")
    # Each pass is bounded (900 s of waits); restore_passes adds at most 4 more passes, <=900 s apart.
    assert sum(sleeps) <= 5 * 900.0 + 4 * 900.0


async def test_throttled_attachment_post_is_retried(sleeps):
    graph = _Graph()
    graph.calls["att"] = 0

    async def _post_att(user_id, message_id, payload):
        graph.calls["att"] += 1
        if graph.calls["att"] <= 3:
            raise _throttle()

    graph.post_small_attachment = _post_att
    target = SimpleNamespace(external_id="user-1", tenant_id="t-1")
    engine = mail_restore.MailRestoreEngine(graph, target, mail_restore.MODE_SEPARATE)

    async def _blob(att):
        return b"bytes"

    engine._read_attachment_blob = _blob
    att = SimpleNamespace(name="a.pdf", blob_path="p",
                          extra_data={"attachment_kind": "#microsoft.graph.fileAttachment"})
    assert await engine._replay_attachments("new-id", [att]) == 0
    assert graph.calls["att"] == 4


async def test_message_with_failed_attachments_is_kept_but_counts_as_failed(sleeps, monkeypatch):
    """A created message whose attachments failed to upload used to count as
    plain `created` (reason only), so the job ended COMPLETED with mail
    silently missing attachments. It is kept (not deleted) but also counted
    failed, so restored>0 and failed>0 -> PARTIAL."""
    graph = _Graph()

    async def _replay(self, new_id, atts):
        return 2

    monkeypatch.setattr(mail_restore.MailRestoreEngine, "_replay_attachments", _replay)
    target = SimpleNamespace(external_id="user-1", tenant_id="t-1")
    engine = mail_restore.MailRestoreEngine(graph, target, mail_restore.MODE_SEPARATE)

    async def _folders(plan, buckets=None):
        return {k: "folder-1" for k in plan.messages}

    async def _sieve(folder_map):
        return {}

    engine.ensure_folders, engine.build_sieve = _folders, _sieve
    msg = SimpleNamespace(id="i1", external_id="m1", item_type="EMAIL", folder_path="/Inbox",
                          extra_data={}, tenant_id="t-1")
    att = SimpleNamespace(id="a1", external_id="m1-a1", item_type="EMAIL_ATTACHMENT",
                          folder_path="/Inbox", extra_data={"parent_item_id": "m1"},
                          tenant_id="t-1", name="a.pdf")
    summary = await engine.run([msg, att])
    assert summary["created"] == 1 and summary["failed"] == 1, summary
    assert summary["attachments_failed"] == 2
    item = summary["items"][0]
    assert item["outcome"] == "partial" and item["graph_message_id"] == "new-id"
    assert item["reason"] == "attachments_failed=2"


@pytest.mark.parametrize("kind", ["zero", "corrupt", "invalid_nested", "inline", "raw"])
async def test_direct_restore_replays_only_verified_captured_bytes(kind):
    import base64
    import hashlib
    from unittest.mock import AsyncMock

    graph = _Graph()
    graph.post_small_attachment = AsyncMock()
    target = SimpleNamespace(external_id="user-1", tenant_id="t-1")
    engine = mail_restore.MailRestoreEngine(graph, target, mail_restore.MODE_SEPARATE)
    data = {"zero": b"", "invalid_nested": b"{}", "raw": b"x"}.get(kind, b"abc")
    meta = {"attachment_kind": "itemAttachment" if kind == "invalid_nested" else "fileAttachment",
            "inline_b64": base64.b64encode(data).decode(), "resolved": True}
    if kind == "raw":
        del meta["attachment_kind"]
    att = SimpleNamespace(name="a.txt", blob_path=None, extra_data=meta, content_size=len(data),
                          content_checksum=hashlib.sha256(b"xyz" if kind == "corrupt" else data).hexdigest())
    failed = await engine._replay_attachments("new", [att])
    if kind in ("corrupt", "invalid_nested"):
        assert failed == 1
        graph.post_small_attachment.assert_not_called()
    else:
        assert failed == 0
        assert graph.post_small_attachment.await_args.args[2]["contentBytes"] == meta["inline_b64"]


@pytest.mark.parametrize("field", ["column", "composite", "metadata"])
def test_attachment_parent_survives_each_historical_row_format(field):
    row = SimpleNamespace(item_type="EMAIL_ATTACHMENT", external_id="m::a" if field == "composite" else "legacy",
                          parent_external_id="m" if field == "column" else None,
                          extra_data={"parent_item_id": "m"} if field == "metadata" else {})
    assert mail_restore.MailRestoreEngine.build_plan([row]).attachments == {"m": [row]}


@pytest.mark.parametrize("resumed", [False, True])
async def test_attachments_the_backup_never_had_are_said_but_no_failure_also_on_resume(sleeps, resumed):
    from shared.restore_passes import bind_job, failed_items
    bind_job("job", None)
    graph = _Graph()
    engine = mail_restore.MailRestoreEngine(
        graph, SimpleNamespace(external_id="u", tenant_id="t"), mail_restore.MODE_SEPARATE)

    async def folders(plan, buckets=None):
        return {k: "folder" for k in plan.messages}

    async def sieve(folders):
        return {"folder": {RAW["internetMessageId"]: "created-before-restart"}} if resumed else {}

    engine.ensure_folders, engine.build_sieve = folders, sieve
    msg = SimpleNamespace(id="item", external_id="msg", item_type="EMAIL", folder_path="/Inbox",
                          extra_data={"attachments_skipped": "mime_refused_403"}, tenant_id="t")
    summary = await engine.run([msg])
    assert graph.calls["create"] == int(not resumed)
    assert summary["created"] == 1 and failed_items() == []
    assert summary["failed"] == summary["partial"] == summary["attachments_failed"] == 0
    assert summary["messages_with_skipped_attachments"] == 1
    assert summary["items"][0]["reason"] == "attachments_skipped_at_backup"


async def test_overwrite_records_skip_without_claiming_a_create(sleeps):
    from unittest.mock import AsyncMock

    graph = _Graph()
    graph.patch_message_metadata = AsyncMock()
    engine = mail_restore.MailRestoreEngine(
        graph, SimpleNamespace(external_id="u", tenant_id="t"), mail_restore.MODE_OVERWRITE)
    engine.ensure_folders = AsyncMock(return_value={("primary", "/Inbox"): "folder"})
    engine.build_sieve = AsyncMock(return_value={"folder": {RAW["internetMessageId"]: "existing"}})
    msg = SimpleNamespace(id="item", external_id="msg", item_type="EMAIL", folder_path="/Inbox",
                          extra_data={"attachments_skipped": "source_gone_404"}, tenant_id="t")
    result = await engine.run([msg])
    assert result["created"] == graph.calls["create"] == 0
    assert result["updated"] == result["messages_with_skipped_attachments"] == 1
    assert result["failed"] == 0
    graph.patch_message_metadata.assert_awaited_once()


async def test_successful_child_supersedes_stale_skip_receipt(sleeps):
    from unittest.mock import AsyncMock

    engine = mail_restore.MailRestoreEngine(
        _Graph(), SimpleNamespace(external_id="u", tenant_id="t"), mail_restore.MODE_SEPARATE)
    engine.ensure_folders = AsyncMock(return_value={("primary", "/Inbox"): "folder"})
    engine.build_sieve = AsyncMock(return_value={})
    engine._replay_attachments = AsyncMock(return_value=0)
    msg = SimpleNamespace(id="item", external_id="msg", item_type="EMAIL", folder_path="/Inbox",
                          extra_data={"attachments_skipped": "source_gone_404"}, tenant_id="t")
    child = SimpleNamespace(id="child", external_id="msg::file", item_type="EMAIL_ATTACHMENT",
                            extra_data={}, parent_external_id="msg")
    result = await engine.run([msg, child])
    assert result["created"] == 1
    assert result["failed"] == result["messages_with_skipped_attachments"] == 0
    engine._replay_attachments.assert_awaited_once_with("new-id", [child])
