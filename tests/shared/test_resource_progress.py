"""Backup progress is readable from the worker logs alone: a heartbeat per running resource, a stall
warning, throttle waits attributed to the resource that waited, and one summary per settled snapshot.
(2026-12-10 real-tenant run: a 12,936-contact delta walk logged nothing for 20+ min; throttle waits
named no resource.)"""
import asyncio
from datetime import datetime, timedelta
import logging
from types import SimpleNamespace
import uuid

import pytest

from shared import resource_progress as rp


@pytest.fixture(autouse=True)
def clean_registry():
    rp._ENTRIES.clear()
    rp._REPORTED.clear()
    yield
    rp._ENTRIES.clear()
    rp._REPORTED.clear()


def test_hooks_outside_a_resource_are_noops():
    rp.page({"value": [1]})
    rp.throttled(5)
    rp.error("x")
    rp.response(200, "/v1.0/me")
    assert rp.label() == "" and not rp._ENTRIES


def test_heartbeat_line_reports_progress_of_a_contacts_walk(caplog):
    handle = rp.begin_turn("w1", snapshot="s1", type="USER_CONTACTS", name="Contacts — Megan Bowen")
    try:
        for _ in range(3):
            rp.response(200, "/v1.0/users/4f1c3a9e-1111-2222-3333-444455556666/contacts/delta?$deltatoken=SECRET")
            rp.page({"value": [{}] * 10})
        rp.stored(25, 4096)
        rp.progress("mail folders", done=3, total=7)
        rp.throttled(12.4)
        rp.error("GET https://graph.microsoft.com/x?tempauth=SECRET failed")
    finally:
        rp.end_turn(handle)
    entry = rp._ENTRIES["w1"]
    entry.turn_started = entry.last_progress  # pretend the turn is still running
    with caplog.at_level(logging.INFO, logger="shared.resource_progress"):
        rp.emit()
    line = caplog.records[-1].getMessage()
    assert caplog.records[-1].levelno == logging.INFO
    assert line.startswith('resource_progress type=USER_CONTACTS name="Contacts — Megan Bowen" snapshot=s1 ')
    for part in ("step=mail folders", "api=users/contacts/delta", "requests=3", "pages=3", "fetched=30",
                 "items=25", "bytes=4096", "done/total=3/7", "throttle_waits=1", "throttle_wait_s=12",
                 "errors=1", "since_last_progress_s=", "turn_age_s="):
        assert part in line, part
    assert "SECRET" not in line and "<url>" in line


def test_idle_entries_are_not_reported_and_are_dropped_after_an_hour(caplog):
    rp.end_turn(rp.begin_turn("w1", snapshot="s1"))
    with caplog.at_level(logging.INFO, logger="shared.resource_progress"):
        rp.emit()
        assert not caplog.records and "w1" in rp._ENTRIES
        rp.emit(now=rp._ENTRIES["w1"].last_seen + 3601)
    assert "w1" not in rp._ENTRIES


def test_a_resource_without_progress_for_the_stall_window_logs_stalled(caplog, monkeypatch):
    monkeypatch.setenv("RESOURCE_STALL_S", "300")
    handle = rp.begin_turn("w1", snapshot="s1", type="SHARED_MAILBOX", name="Sales")
    try:
        entry = rp.current()
        with caplog.at_level(logging.INFO, logger="shared.resource_progress"):
            rp.emit(now=entry.last_progress + 299)
            rp.throttled(400)  # waiting is not progress
            rp.emit(now=entry.last_progress + 301)
            rp.page({"value": [{}]})  # a page is
            rp.emit(now=entry.last_progress + 1)
    finally:
        rp.end_turn(handle)
    kinds = [(r.levelno, r.getMessage().split()[0]) for r in caplog.records]
    assert kinds == [(logging.INFO, "resource_progress"), (logging.WARNING, "resource_stalled"),
                     (logging.INFO, "resource_progress")]
    assert "since_last_progress_s=301" in caplog.records[1].getMessage()


def test_counters_follow_the_turn_into_tasks_it_starts():
    async def main():
        handle = rp.begin_turn("w1", snapshot="s1")
        try:
            await asyncio.gather(*(asyncio.create_task(_page()) for _ in range(2)))
        finally:
            rp.end_turn(handle)

    async def _page():
        rp.page({"value": [1, 2]})
    asyncio.run(main())
    assert rp._ENTRIES["w1"].fetched == 4 and rp.current() is None


async def test_a_held_throttle_wait_is_attributed_to_the_current_resource(monkeypatch, caplog):
    from shared import provider_runtime as runtime
    from shared.provider_admission import ProviderDeferred
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds, *args, **kwargs):
        await real_sleep(0)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    marker = runtime._EXECUTION.set(runtime.ProviderExecution(None, None))
    handle = rp.begin_turn("w1", snapshot="s1", type="USER_MAIL", name="Mail — Megan Bowen")
    try:
        with caplog.at_level(logging.INFO, logger="shared.provider_runtime"):
            async with runtime.provider_hold_turn_scope():
                with pytest.raises(runtime.ProviderTurnDeferred) as raised:
                    async with runtime.provider_request_scope():
                        raise ProviderDeferred(None, 30, stage="provider_throttle", status=429)
                await runtime.wait_held_deferral(raised.value)
    finally:
        rp.end_turn(handle)
        runtime._EXECUTION.reset(marker)
    entry = rp._ENTRIES["w1"]
    assert entry.throttle_waits == 1 and 29 < entry.throttle_wait_s <= 30
    held = [r.getMessage() for r in caplog.records if r.getMessage().startswith("provider_held_wait")]
    assert held and 'type=USER_MAIL name="Mail — Megan Bowen" snapshot=s1' in held[0]


def _snapshot(status, **extra):
    started = datetime(2026, 12, 10, 10, 0, 0)
    return SimpleNamespace(id=uuid.uuid4(), status=SimpleNamespace(value=status), extra_data=extra,
                           duration_secs=None, started_at=started, completed_at=started + timedelta(seconds=754),
                           item_count=12936, bytes_total=5_000_000)


def test_terminal_summary_once_per_snapshot_with_reason_and_turn_totals(caplog):
    snap = _snapshot("PARTIAL", degraded_reason="3 contact folders failed (HTTPStatusError)")
    for key in ("w1", "w2"):  # two partitions of one snapshot ran here
        handle = rp.begin_turn(key, snapshot=snap.id, type="USER_CONTACTS", name="Contacts — Megan Bowen")
        rp.throttled(10)
        rp.error("boom")
        rp.end_turn(handle)
    resource = SimpleNamespace(type=SimpleNamespace(value="USER_CONTACTS"), display_name="Contacts — Megan Bowen")
    with caplog.at_level(logging.INFO, logger="shared.resource_progress"):
        rp.done(snap, resource)
        rp.done(snap, resource)  # a sibling partition settling the same snapshot again
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == logging.WARNING
    assert record.getMessage() == (
        f'resource_done type=USER_CONTACTS name="Contacts — Megan Bowen" snapshot={snap.id} status=PARTIAL '
        'items=12936 bytes=5000000 duration_s=754 turns=2 throttle_waits=2 throttle_wait_s=20 errors=2 '
        'reason="3 contact folders failed (HTTPStatusError)"')
    assert not rp._ENTRIES


def test_failed_without_a_recorded_reason_still_says_so_at_error(caplog):
    with caplog.at_level(logging.INFO, logger="shared.resource_progress"):
        rp.done(_snapshot("FAILED"), None)
        rp.done(_snapshot("COMPLETED"), None)
    assert [r.levelno for r in caplog.records] == [logging.ERROR, logging.INFO]
    assert 'reason="none recorded"' in caplog.records[0].getMessage()
    assert caplog.records[1].getMessage().endswith("reason=-")


def test_a_broken_input_never_raises_into_the_backup():
    rp.done(object(), None)
    handle = rp.begin_turn("w1", snapshot="s1")
    try:
        rp.page(None)
        rp.progress(done="not a number")
        rp.response("x")
        rp.throttled("y")
    finally:
        rp.end_turn(handle)


async def test_a_wait_for_our_own_admission_keeps_the_turn_alive_until_it_ends():
    """The turn watchdog (PROVIDER_TURN_STALL_S) must never strike a turn that is only queued for admission."""
    from shared.provider_admission import ProviderRequestContext, ScopedProviderAdmission
    grants = iter([[b'0', b'0.4', b'0', b'rate', b'1', b'0-0'], [b'1', b'0', b'0', b'', b'0', b'0-0']])

    class Redis:
        def register_script(self, source):
            async def script(keys=None, args=None):
                return next(grants) if source == ScopedProviderAdmission._GRANT else 1
            return script

    admission = ScopedProviderAdmission(Redis())
    handle = rp.begin_turn('admission-wait', snapshot='s1')
    try:
        started = rp.time.monotonic()
        async with admission.admit(ProviderRequestContext('tenant', 'app', 'graph'), wait_budget=5):
            pass
        assert handle[0].alive_until >= started + 0.4, 'the rate wait was not counted as alive'
    finally:
        rp.end_turn(handle)
