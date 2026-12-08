"""A transient discovery failure never downgrades a workload that was already backing up.

Real tenant 2026-12-08: Backup-now on a mailbox that was busy (enrichment importing, contacts
backup running) got `provider_wait` from Exchange admission on the mail and calendar probes.
discovery_pending turned the ACTIVE rows INACCESSIBLE, so Backup-now skipped mail and calendar
and the batch looked complete. A probe that could not run says nothing about the mailbox: keep
the row's status (it is backed up and the backup itself waits for admission). License-missing
still downgrades, and a brand-new row still lands INACCESSIBLE until a probe succeeds.
"""
from __future__ import annotations

import asyncio

from shared.models import ResourceStatus
from tests.shared.test_tier2_duplicate_children import _FakeDB, _FakeGraph, _FakeResult, _mail_child, _user
from shared.tier2_discovery import ensure_tier2_children


def _run(status, meta):
    user = _user()
    row = _mail_child(user, "Mail")
    row.status = status
    db = _FakeDB([_FakeResult(scalar_rows=[row])])
    graph = _FakeGraph([{"type": "USER_MAIL", "external_id": "x", "display_name": "Mail", "metadata": meta}])
    out = asyncio.run(ensure_tier2_children(db, user, graph, commit=False, workloads=("mail",)))
    return row, out


def test_pending_probe_keeps_an_active_row_active():
    row, out = _run(ResourceStatus.ACTIVE, {"discovery_pending": True, "last_discovery_error": "provider_wait"})
    assert row.status == ResourceStatus.ACTIVE
    assert out == [row]


def test_pending_probe_keeps_a_discovered_row_discovered():
    row, _ = _run(ResourceStatus.DISCOVERED, {"discovery_pending": True})
    assert row.status == ResourceStatus.DISCOVERED


def test_license_missing_still_downgrades():
    row, _ = _run(ResourceStatus.ACTIVE, {"license_missing": True})
    assert row.status == ResourceStatus.INACCESSIBLE


def test_successful_probe_heals_an_inaccessible_row():
    row, _ = _run(ResourceStatus.INACCESSIBLE, {})
    assert row.status == ResourceStatus.DISCOVERED
