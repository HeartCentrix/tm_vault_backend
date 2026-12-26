"""What a run left out, and why, from the stored snapshot to the Activity API's answer (PostgreSQL, real endpoints)."""
import json
import pathlib
import sys
from uuid import uuid4

import pytest
from sqlalchemy import text

from shared import models
from shared.batch_rollup import ISSUE_LIST_CAP, SNAPSHOT_ISSUE_SQL, _issue_of, left_out_counts, snapshot_issue_details
from test_audit_batch_children_in_progress_postgres import _as
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "shared"))
from test_chat_catalogue_entry_postgres import legacy_scope, source_adapter   # noqa: F401
from test_chat_catalogue_postgres import store   # noqa: F401

pytestmark = pytest.mark.integration


async def _run(store, workloads, *, status=models.JobStatus.COMPLETED):
    """One run of one user: ``workloads`` = {resource type: (snapshot status, extra_data)}."""
    batch_id, tenant_id = str(uuid4()), store.tenant
    async with store.factory.begin() as session:
        user = models.Resource(id=uuid4(), tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER, external_id=uuid4().hex, display_name="Jane")
        session.add(user)
        await session.flush()
        children = {kind: models.Resource(id=uuid4(), tenant_id=tenant_id, type=kind, external_id=user.external_id, display_name=kind.value,
                                          parent_resource_id=user.id) for kind in workloads}
        session.add_all(children.values())
        await session.flush()
        job = models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=tenant_id, status=status, spec={"batch_id": batch_id},
                         batch_resource_ids=[user.id, *(c.id for c in children.values())])
        session.add(job)
        await session.flush()
        for kind, (state, extra) in workloads.items():
            session.add(models.Snapshot(resource_id=children[kind].id, job_id=job.id, backend_id=store.backend, status=state,
                                        type=models.SnapshotType.INCREMENTAL, extra_data=extra))
    return batch_id, tenant_id


async def _drilldown(store, monkeypatch, workloads, **kw):
    batch_id, _ = await _run(store, workloads, **kw)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(batch_id)
    return {models.ResourceType(c["type"]): c for r in body["resources"] for c in r["children"]}


T, S = models.ResourceType, models.SnapshotStatus
SCOPES = {"chat_catalogue_scopes": {"resource": {
    "incomplete_chats": [], "incomplete_chat_count": 0, "inaccessible_chats": [{"chat_id": "r1", "reason": "refused (403 Forbidden)"}],
    "inaccessible_chat_count": 1, "export_fallback_chats": ["f1"], "external_tenant_chats": [f"x{i:03}" for i in range(ISSUE_LIST_CAP + 20)],
    "chat_names": {"r1": "Refused", "x000": "Vendor"}}}}


@pytest.mark.parametrize("state", [S.COMPLETED, S.PARTIAL, S.FAILED])
async def test_refused_and_external_chats_are_sent_whatever_the_result(store, monkeypatch, state):
    chats = (await _drilldown(store, monkeypatch, {T.USER_CHATS: (state, SCOPES)}))[T.USER_CHATS]
    gaps = chats["chatGaps"]
    assert gaps["inaccessible"] == [{"chatId": "r1", "name": "Refused", "reason": "refused (403 Forbidden)", "side": "microsoft"}]
    assert gaps["exportFallbackTotal"] == 1 and gaps["incompleteCount"] == 0
    assert (gaps["externalTenantTotal"], len(gaps["externalTenant"])) == (ISSUE_LIST_CAP + 20, ISSUE_LIST_CAP)
    assert gaps["externalTenant"][0]["name"] == "Vendor"


async def test_every_recorded_note_reaches_the_drilldown_of_a_completed_run(store, monkeypatch):
    shown = await _drilldown(store, monkeypatch, {
        T.USER_MAIL: (S.COMPLETED, {"attachment_links": {"stored": 2, "refused 403": 1, "left": 0}}),
        T.USER_CONTACTS: (S.COMPLETED, {"no_mailbox": "No Exchange Online mailbox (Microsoft 404 MailboxNotEnabledForRESTAPI)"}),
        T.USER_ARCHIVE: (S.COMPLETED, {"archive_folder_diagnostics": {"folders": [], "total": 0, "items": [
            {"kind": "export_item_error:ItemNotFound", "code": "ItemNotFound", "inner_code": None, "items": 7, "waited_s": 0.0}]}}),
        T.M365_GROUP: (S.COMPLETED, {"group_post_attachments": {"stored": 1, "left": 0, "refused": ["a.pdf (HTTP 404)"], "refused_count": 1}}),
        T.ONENOTE: (S.COMPLETED, {"capture_gaps": {"part_not_read_403": {"count": 1, "names": ["Section Plans"]}}}),
        T.USER_CALENDAR: (S.COMPLETED, {}),
    })
    (part,) = shown[T.ONENOTE]["archiveItemErrors"]
    assert (part["count"], part["side"], part["httpStatus"], part["examples"]) == (1, "microsoft", 403, ["Section Plans"])
    assert shown[T.ONENOTE]["exclusionUnits"] == {"microsoft": {"item": 1}}
    assert [r["kind"] for r in shown[T.USER_MAIL]["attachmentLinks"]] == ["link_kept", "link_refused_403"]
    assert shown[T.USER_CONTACTS]["noMailbox"][0]["httpStatus"] == 404
    assert shown[T.USER_ARCHIVE]["archiveItemErrors"][0]["code"] == "ItemNotFound"
    assert shown[T.M365_GROUP]["groupPostAttachments"][0]["examples"] == ["a.pdf"]
    assert not {"attachmentLinks", "noMailbox", "archiveItemErrors", "groupPostAttachments", "chatGaps",
                "chatSourceExclusions"} & set(shown[T.USER_CALENDAR])


@pytest.mark.parametrize("state", ["COMPLETED", "PARTIAL", "FAILED"])
async def test_the_worker_counts_what_the_drilldown_shows(store, state):
    """The worker settles from the document in memory, the API reads it with SQL: one projection, written twice."""
    from test_run_exclusions import EVERYTHING, SKIPPED
    documents = [EVERYTHING, SCOPES, {}, {"capture_gaps": {"part_not_read_403": {"count": 2, "names": ["A"]}, "part_unfinished": {"count": 1}}}, {"chat_catalogue_scopes": {"a": None, "b": {"external_tenant_chats": "x"}}, "archive_folder_diagnostics": []},
                 {"chat_catalogue_scopes": {"a": {"external_tenant_chats": ["x"] * 60}, "b": {"incomplete_chats": [{"chat_id": "1"}]}}}]
    for extra in documents:
        async with store.factory() as db:
            issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT CAST(:s AS text) AS status, CAST(:x AS json) AS extra_data) ps"),
                                    {"s": state, "x": json.dumps(extra)})
        assert snapshot_issue_details(issue, SKIPPED) == snapshot_issue_details(_issue_of(state, extra), SKIPPED)


async def test_microsofts_full_answers_are_handed_on_unchanged_at_any_status(store, monkeypatch):
    from test_run_exclusions import ERROR
    for state in (S.IN_PROGRESS, S.COMPLETED, S.PARTIAL, S.FAILED):
        noted = {"mail_source_exclusions": {"hidden_folder_refused_403": {"count": 1, "providerError": ERROR["id"]}}}
        mail = (await _drilldown(store, monkeypatch, {T.USER_MAIL: (state, {"provider_errors": [ERROR, {"count": 3}], **noted})}))[T.USER_MAIL]
        assert mail["providerErrors"] == [ERROR, {"count": 3}]
        if state != S.IN_PROGRESS:
            assert mail["mailSourceExclusions"][0]["providerError"] == ERROR   # stored as its id


async def test_a_running_resource_says_nothing_yet(store, monkeypatch):
    chats = (await _drilldown(store, monkeypatch, {T.USER_CHATS: (S.IN_PROGRESS, SCOPES)}, status=models.JobStatus.RUNNING))[T.USER_CHATS]
    assert "chatGaps" not in chats


async def test_the_chat_backup_records_true_counts_and_names_per_reason(store, source_adapter):
    """52 chats with a link nobody can fetch, the last one also with a deleted file: the stored list stops at 50 chats."""
    from shared.chat_capture_graph import EXTERNAL_LINK, ChatGraphError
    source = source_adapter.source

    async def resolve(url):
        error = ChatGraphError("not served", status_code=404)
        error.code = EXTERNAL_LINK if "web" in url else "itemNotFound"
        error.inner_code = error.request_id = error.retry_after = None
        raise error
    source.resolve_file = resolve

    def link(name, url):
        return {"id": name, "contentType": "reference", "contentUrl": url, "name": name}
    ids = [f"c{i:02}" for i in range(ISSUE_LIST_CAP + 1)] + ["zz"]
    source.chats = [{"id": cid, "topic": f"Chat {cid}"} for cid in ids]
    source.messages = {cid: [{"id": f"m-{cid}", "body": {"content": "see"}, "attachments": [link(f"web-{cid}", "https://web.example.com/" + cid)]}]
                       for cid in ids}
    source.messages["zz"][0]["attachments"].append(link("gone.docx", "https://contoso.sharepoint.com/sites/a/gone.docx"))
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete", result
    async with store.factory() as db:
        issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT 'COMPLETED' AS status, extra_data FROM snapshots WHERE id=:s) ps"),
                                {"s": scope.snapshot_id})
    shown = snapshot_issue_details(issue, None)["chatSourceExclusions"]
    assert (shown["metadataOnlyItems"], shown["chatsTotal"], len(shown["chats"])) == (len(ids) + 1, len(ids), ISSUE_LIST_CAP)
    zz = next(c for c in shown["chats"] if c["chatId"] == "zz")   # the only chat with this reason is never cut off
    assert {r["reason"]: r["examples"] for r in zz["reasons"]} == {"external_reference": ["web-zz"], "not_found": ["gone.docx"]}


async def test_pictures_microsoft_no_longer_has_are_named_in_the_run(store, source_adapter):
    """Dev tenant 2026-12-26: 333 pictures inside the messages of one chat were shown as "without a stored reason"."""
    from contextlib import asynccontextmanager
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source

    async def hosted(chat_id, message_id):
        for n in range(3):
            yield {"id": f"image-{n}", "contentType": "image/png"}

    @asynccontextmanager
    async def gone(*_):
        error = ChatGraphError("Graph capture hosted_content failed with HTTP 404", status_code=404)
        error.code = "NotFound"
        raise error
        yield
    source.iter_hosted_contents, source.open_hosted = hosted, gone
    source.messages["chat-alpha"][0]["body"] = {"contentType": "html", "content": '<img src="https://graph.microsoft.com/v1.0/chats/'
                                                'chat-alpha/messages/message-alpha/hostedContents/image-0/$value">'}
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete", result
    async with store.factory() as db:
        extra = await db.scalar(text("SELECT extra_data FROM snapshots WHERE id=:s"), {"s": scope.snapshot_id})
        issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT 'COMPLETED' AS status, extra_data FROM snapshots WHERE id=:s) ps"),
                                {"s": scope.snapshot_id})
    assert left_out_counts("COMPLETED", extra) == {"microsoft|file|picture_gone": 3}
    (reason,) = snapshot_issue_details(issue, None)["chatSourceExclusions"]["reasons"]
    assert (reason["reason"], reason["side"], reason["httpStatus"], reason["files"]) == ("picture_gone", "microsoft", 404, 3)
    assert reason["text"] == "The message still names this picture or recording, but Microsoft no longer has it."


def _settled(extra):
    """As the worker stores it when the run settles."""
    return {**extra, "exclusions": left_out_counts("COMPLETED", extra)}


LEFT_OUT = {T.USER_CHATS: (S.COMPLETED, _settled(SCOPES)), T.USER_MAIL: (S.COMPLETED, _settled({"mail_attachments_skipped": {"mime_refused_403": 2}})),
            T.USER_CONTACTS: (S.COMPLETED, _settled({"no_mailbox": "No Exchange Online mailbox (Microsoft 404 MailboxNotEnabledForRESTAPI)"})),
            T.ONENOTE: (S.COMPLETED, _settled({"capture_gaps": {"part_not_read_403": {"count": 4, "names": ["Section Plans"]}}})),
            T.USER_CALENDAR: (S.COMPLETED, {"attachment_links": {"stored": 3, "left": 1}, "chat_catalogue_scopes": {
                "resource": {"inaccessible_chats": [], "external_tenant_chats": []}}})}   # nothing missing
NOTHING = {T.USER_CHATS: (S.COMPLETED, {}), T.USER_MAIL: (S.COMPLETED, {"mail_source_exclusions": {}, "chat_source_exclusions": 0})}


async def _list(store, monkeypatch, tenant_id, **kw):
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    args = {"serviceType": None, "start_date": None, "end_date": None, "operation": "BACKUP", "status": None, "page": 1, "size": 50, "group": "batch"}
    body = await _as.list_activities(tenantId=str(tenant_id), **{**args, **kw})
    return {row.get("batchId") or row["id"]: row for row in body["items"]}


async def _batch_row(store, batch_id, tenant_id):
    async with store.factory.begin() as session:
        await session.execute(text(
            "INSERT INTO backup_batches (id, tenant_id, created_at, completed_at, status, source, scope_user_ids) "
            "SELECT CAST(:b AS uuid), :t, now() - interval '1 minute', now(), 'COMPLETED', 'manual_user', ARRAY[r.id] FROM resources r "
            "JOIN jobs j ON r.id = ANY(j.batch_resource_ids) WHERE j.spec->>'batch_id' = CAST(CAST(:b AS uuid) AS text) AND r.type = 'ENTRA_USER'"),
            {"b": batch_id, "t": tenant_id})


@pytest.mark.parametrize("view", ["rollup", "with batch rows", "per job"])
async def test_the_activity_row_says_how_many_backups_left_something_out(store, monkeypatch, view):
    left_out, tenant_id = await _run(store, LEFT_OUT)
    nothing, _ = await _run(store, NOTHING)
    if view != "rollup":
        for batch in (left_out, nothing):
            await _batch_row(store, batch, tenant_id)
    monkeypatch.setattr(_as.settings, "BATCH_ROW_REDESIGN_ENABLED", view == "with batch rows")
    rows = await _list(store, monkeypatch, tenant_id, group="job" if view == "per job" else "batch")
    assert rows[left_out]["exclusionSides"] == {"microsoft": 77, "tenant": 1}   # added up over the run's workloads
    assert rows[left_out]["exclusionUnits"] == {"microsoft": {"chat": 71, "item": 4, "mail": 2}, "tenant": {"workload": 1}}
    assert rows[left_out]["exclusionSummary"].startswith("Missing or incomplete in this backup: 71 chats, 4 items and 2 mails refused or limited by Microsoft")
    assert not {"exclusionSides", "exclusionSummary"} & set(rows[nothing])
    assert {b: (rows[b]["status"], rows[b]["hasExclusions"], rows[b]["exclusionCount"]) for b in (left_out, nothing)} == {
        left_out: ("Done", True, 4), nothing: ("Done", False, 0)}


async def test_the_count_costs_no_query_per_row(store, monkeypatch):
    from sqlalchemy import event
    _, tenant_id = await _run(store, LEFT_OUT)
    monkeypatch.setattr(_as.settings, "BATCH_ROW_REDESIGN_ENABLED", False)
    seen = []
    event.listen(store.factory.kw["bind"].sync_engine, "before_cursor_execute", lambda *a: seen.append(a[2]))
    counts = []
    for more in (0, 5):
        for _ in range(more):
            await _run(store, LEFT_OUT)
        seen.clear()
        rows = await _list(store, monkeypatch, tenant_id)
        assert len(rows) == 1 + more and all(r["exclusionCount"] == 4 for r in rows.values())
        counts.append(len(seen))
    assert counts[0] == counts[1]
