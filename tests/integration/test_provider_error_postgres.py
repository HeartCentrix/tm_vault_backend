"""The detail of unclassified errors reaches snapshots.extra_data.provider_errors: the first N distinct of a run,
whichever worker or turn saw them, beside the keys other writers keep there."""
from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest

from shared import models, provider_error as pe
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import delta_source, legacy_scope, source_adapter  # noqa: F401  (fixture)

pytestmark = pytest.mark.integration


def answer(code):
    return httpx.Response(400, json={"error": {"code": code, "message": "nul \x00 here"}},
                          request=httpx.Request("GET", "https://graph.microsoft.com/v1.0/users/u/messages"))


async def extra(store, sid):
    async with store.factory() as session:
        return (await session.get(models.Snapshot, sid)).extra_data or {}


async def test_first_distinct_errors_of_a_run_are_stored_once_across_workers(store):
    sid = (await legacy_scope(store)).snapshot_id
    async with store.factory.begin() as session:
        (await session.get(models.Snapshot, sid)).extra_data = {"kept": 1}
    for _worker in range(2):
        pe._RUNS.clear()
        for n in range(3):
            pe.note(answer(f"code{n}"), "mail", snapshot=sid)
        await pe.flush(store.factory, sid)
        await pe.flush(store.factory, sid)   # nothing new
    stored = await extra(store, sid)
    assert stored["kept"] == 1
    assert [r["code"] for r in stored["provider_errors"]] == ["code0", "code1", "code2"]
    pe._RUNS.clear()
    for n in range(3, 3 + pe.MAX_DISTINCT):
        pe.note(answer(f"code{n}"), "mail", snapshot=sid)
    await pe.flush(store.factory, sid)
    codes = [r["code"] for r in (await extra(store, sid))["provider_errors"]]
    assert codes == [f"code{n}" for n in range(pe.MAX_DISTINCT)]


async def test_a_failed_write_is_kept_for_the_next_turn_and_never_raises(store):
    sid = (await legacy_scope(store)).snapshot_id
    pe._RUNS.clear()
    pe.note(answer("late"), "mail", snapshot=sid)

    def broken():
        raise RuntimeError("database away")
    await pe.flush(broken, sid)
    await pe.flush(SimpleNamespace, None)
    await pe.flush(store.factory, sid)
    assert [r["code"] for r in (await extra(store, sid))["provider_errors"]] == ["late"]


@pytest.mark.parametrize("ending", ["fails", "yields"])
async def test_a_turn_stores_what_its_handler_could_not_classify_however_it_ends(store, ending):
    """A deferred turn too: the next one may run on another worker, whose memory does not hold the record."""
    from shared.provider_read import ProviderReadError
    from shared.provider_runtime import yield_provider_turn
    from test_provider_turn_watchdog_postgres import enqueue, runner
    pe._RUNS.clear()
    receipt = await enqueue(store)

    async def handler(claim):
        if ending == "fails":
            raise ProviderReadError.from_response(answer("unheardOf"), "folders")
        pe.note(answer("unheardOf"), "mail_folder")
        yield_provider_turn()
    if ending == "fails":
        with pytest.raises(ProviderReadError):
            await runner(store, handler).run_once()
    else:
        await runner(store, handler).run_once()
    [record] = (await extra(store, receipt.snapshot_id))["provider_errors"]
    assert (record["code"], record["site"]) == ("unheardOf", "turn" if ending == "fails" else "mail_folder")
    assert record["resource"]["snapshot"] == str(receipt.snapshot_id) and record["resource"]["work"] == str(receipt.work_id)


async def test_an_incomplete_chat_and_its_file_point_to_the_answer_in_the_runs_list(store, source_adapter):  # noqa: F811
    from sqlalchemy import select
    from test_tm_diagnostics_postgres import OLD, locked_file
    pe._RUNS.clear()
    source = source_adapter.source
    source.messages["chat-alpha"] = [{"id": "m1", "body": {"content": "see"}, "attachments": [
        {"id": "ref", "contentType": "reference", "contentUrl": "https://contoso.sharepoint.com/sites/T/Plan.docx", "name": "Plan.docx"}]}]
    locked_file(source)
    delta_source(source, [], [], [], latest_at=OLD)
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "partial"
    await pe.flush(store.factory, scope.snapshot_id)   # as the end of the provider turn does
    async with store.factory() as session:
        file = next(error for attempt in await session.scalars(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id)) for entry in attempt.evidence_history or []
            for error in entry.get("capture_errors") or [])
    stored = await extra(store, scope.snapshot_id)
    listed = {r["id"]: r for r in stored["provider_errors"]}
    [chat] = stored["chat_catalogue_scopes"]["resource"]["incomplete_chats"]
    assert chat["providerError"] == file["providerError"]
    assert listed[file["providerError"]]["headers"]["request-id"] == file["provider_request_id"] == "req-423"
