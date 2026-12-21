"""Real archive census and PostgreSQL wait evidence on disposable schemas."""
import asyncio
import json
import logging

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from shared.archive_capture import _bounded
from shared.archive_diagnostics import _template
from test_archive_capture_postgres import BASE, capture
from test_archive_folder_delta_postgres import ShortFolders
from test_archive_runner_postgres import run, store

pytestmark = pytest.mark.integration


def _events(caplog, kind):
    return [m.removeprefix("[ARCHIVE] ") for m in caplog.messages if m.startswith("[ARCHIVE] " + kind + " ")]


async def test_archive_sql_running_blocked_then_cancelled(store, monkeypatch, caplog):
    ledger = await capture(store)
    sid = ledger.fence.snapshot_id
    monkeypatch.setenv("ARCHIVE_STATEMENT_TIMEOUT_S", "1.2")
    monkeypatch.setenv("ARCHIVE_SQL_WARN_S", "0.05")
    async with store.factory.begin() as holder:
        blocker = await holder.scalar(text("SELECT pg_backend_pid()"))
        await holder.execute(text("SELECT id FROM snapshots WHERE id=:id FOR UPDATE"), {"id": sid})
        statement = text("SELECT id, 'hidden-literal', CAST(:secret AS text) FROM snapshots "
                         "WHERE id=:id FOR UPDATE")
        async with store.factory() as waiting:
            await _bounded(waiting, sid, "publish")
            with pytest.raises(DBAPIError) as failure:
                await waiting.execute(statement, {"id": sid, "secret": "hidden-bind"})
    assert failure.value.orig.sqlstate == "57014"
    messages = _events(caplog, "archive_sql")
    assert len(messages) == 2
    assert "outcome=running" in messages[0]
    assert "outcome=failed" in messages[1]
    assert "sqlstate=57014" in messages[1]
    assert f"snapshot_id={sid} phase=publish" in messages[0]
    sql, = _events(caplog, "archive_sql_template")
    assert "FROM snapshots" in sql
    assert "FOR UPDATE" in sql
    assert "hidden-bind" not in caplog.text
    assert "hidden-literal" not in caplog.text
    wait, = _events(caplog, "archive_sql_wait")
    assert "wait_type=Lock" in wait
    assert f"blockers=[{blocker}]" in wait


async def test_archive_sql_finish_logging_and_pool_isolation(store, monkeypatch, caplog):
    monkeypatch.setenv("ARCHIVE_SQL_WARN_S", "0.04")
    async with store.factory.begin() as session:
        await _bounded(session, store.resource, "overlay")
        await session.execute(text("SELECT pg_sleep(0.18)"))
    assert len(_events(caplog, "archive_sql_template")) == 1
    assert any("outcome=finished" in m for m in _events(caplog, "archive_sql"))
    caplog.clear()
    async with store.factory.begin() as other:
        await other.execute(text("SELECT pg_sleep(0.12)"))
    async with store.factory.begin() as fast:
        await _bounded(fast, store.resource, "summary")
        await fast.execute(text("SELECT 1"))
    await asyncio.sleep(0.08)
    assert not _events(caplog, "archive_sql")


async def test_archive_sql_timeout_before_slow_threshold_and_opt_out(store, monkeypatch, caplog):
    monkeypatch.setenv("ARCHIVE_STATEMENT_TIMEOUT_S", "0.08")
    for threshold in ("30", "0"):
        caplog.clear()
        monkeypatch.setenv("ARCHIVE_SQL_WARN_S", threshold)
        async with store.factory() as db:
            await _bounded(db, store.resource, "copy_gate")
            statement = text("SELECT pg_sleep(1)")
            with pytest.raises(DBAPIError) as failure:
                await db.execute(statement)
            assert failure.value.orig.sqlstate == "57014"
        assert len(_events(caplog, "archive_sql_template")) == int(threshold != "0")
        assert len(_events(caplog, "archive_sql")) == int(threshold != "0")


async def test_missing_location_probe_honors_archive_timeout(store, monkeypatch, caplog):
    prior = await capture(store)
    current = await capture(store)
    monkeypatch.setenv("ARCHIVE_STATEMENT_TIMEOUT_S", "0.25")
    async with store.factory.begin() as holder:
        await holder.execute(text("LOCK TABLE archive_item_work IN ACCESS EXCLUSIVE MODE"))
        with pytest.raises(DBAPIError) as failure:
            await asyncio.wait_for(current.missing_samples(prior.fence.snapshot_id), timeout=3)
    assert failure.value.orig.sqlstate == "57014"
    assert any("phase=missing_samples" in row and "sqlstate=57014" in row
               for row in _events(caplog, "archive_sql"))
    assert await current.missing_samples(prior.fence.snapshot_id) == []


async def test_archive_unresolved_scopes_include_shape_and_distinct_evidence(store, monkeypatch, caplog):
    class Reported(ShortFolders):
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if url == BASE + "/private-parent":
                return {"id": "private-parent", "childFolderCount": len(self.modes)}
            if url == BASE:
                folders = [{"id": key, "displayName": "Duplicate\nname", "type": "IPF.Appointment",
                            "@odata.type": "#microsoft.graph.mailboxFolder", "isHidden": True,
                            "parentFolderId": "private-parent", "wellKnownName": "calendar",
                            "totalItemCount": 2, "childFolderCount": 0} for key in self.modes]
                return await on_page({"value": folders}, url)
            return await super()._get(url, params, on_activity, on_page=on_page)

    # A complete delta still short ('short') is recorded, not failed (test_archive_tm_gaps_postgres);
    # a delta cut short ('truncated') leaves these 42 failed.
    source = Reported({f"private-{i}": "truncated" for i in range(42)})
    with caplog.at_level(logging.WARNING, logger="shared.archive_diagnostics"):
        result, snapshot, _ = await run(store, monkeypatch, source)
    assert result["files_failed"] == 42
    logs = _events(caplog, "archive_folder_gap")
    rows = [json.loads(m.partition(" ")[2]) for m in logs]
    final = [r for r in rows if r["stage"] == "post_repair"]
    assert len(final) == 42
    assert len({r["scope"] for r in final}) == 42
    assert len({r["folder_id_hash"] for r in final}) == 42
    assert all(r["snapshot_id"] == str(snapshot.id) for r in final)
    assert all(r["folder_type"] == "IPF.Appointment" for r in final)
    assert all(r["hidden"] is True for r in final)
    assert all(r["declared"] == 2 for r in final)
    assert all(r["observed"] == 1 for r in final)
    assert all(r["delta_reason"] == "missing_terminal_page" for r in final)
    for line in logs:
        assert "private-" not in line
        assert "https://" not in line
        assert "\n" not in line


async def test_archive_gap_logging_precedes_failure_cap_and_records_metadata_refusal(store, monkeypatch, caplog):
    import test_archive_runner_postgres as runner
    from shared.provider_read import ProviderReadError

    class Missing(ShortFolders):
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if on_page is None:
                raise ProviderReadError("metadata", status=404, code="itemNotFound", request_id="request-one")
            return await super()._get(url, params, on_activity, on_page=on_page)

    settings = runner.settings()
    settings.ARCHIVE_MAX_FOLDER_FAILURES = 1
    monkeypatch.setattr(runner, "settings", lambda: settings)
    source = Missing({"a": "truncated", "b": "truncated"})   # an inconclusive delta: both stay failed
    with pytest.raises(runner.archive.EnumerationFailed, match="failure cap"):
        await run(store, monkeypatch, source)
    events = [json.loads(m.partition(" ")[2]) for m in _events(caplog, "archive_folder_gap")]
    rows = [r for r in events if r["stage"] == "post_repair"]
    assert len(rows) == 2
    for r in rows:
        assert r["metadata_status"] == 404
        assert r["metadata_code"] == "itemNotFound"
        assert r["metadata_request_id"] == "request-one"
        assert r["metadata_phase"] in ("before", "after")


async def test_archive_gap_diagnostics_failure_does_not_change_capture_state(store, caplog):
    ledger = await capture(store)

    def unavailable():
        raise RuntimeError("private error")

    ledger.factory = unavailable
    await ledger.log_folder_gaps({"folders_failed": 1})
    assert "archive_folder_diagnostics_incomplete" in caplog.text
    assert "private error" not in caplog.text


def test_archive_sql_does_not_emit_untrusted_text():
    from types import SimpleNamespace
    for sql in ("SELECT $$private$$", "SELECT 1 -- private", "SELECT 'private", "SELECT /* private */ 1",
                "SELECT 'a''private'", 'SELECT "private"'):
        context = SimpleNamespace(compiled=SimpleNamespace(string=sql))
        assert "private" not in _template(context)


async def test_archive_listing_logs_before_repair_and_omits_link_like_folder_names(store, caplog):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    folder = {"id": "private-id", "displayName": "https://example.org/signed?sig=secret",
              "type": "IPF.Note", "childFolderCount": 0, "totalItemCount": 2}
    await ledger.page(root, {"value": [folder]}, BASE)
    scope = await ledger.claim_scope()
    with caplog.at_level(logging.INFO, logger="shared.archive_diagnostics"):
        await ledger.page(scope, {"value": []}, scope["next_url"])
    line, = _events(caplog, "archive_folder_gap")
    info = json.loads(line.partition(" ")[2])
    assert info["stage"] == "listing_shortfall"
    assert info["declared"] == 2
    assert info["observed"] == 0
    assert "private-id" not in line
    assert "secret" not in line
    assert "https://" not in line
