"""A shared / room mailbox's own Entra account never backs the same mailbox up a second time.

Real tenant 2026-12-10: Microsoft gives every shared and room mailbox a user account, so discovery
lists it twice: as SHARED_MAILBOX / ROOM_MAILBOX (backed up with mail + calendar) and as an
ENTRA_USER whose Tier-2 USER_MAIL / USER_CALENDAR children walk the same mailbox again. Linked policy
assignment protects both, so a 200k-message shared mailbox was copied twice per run. Those two
children now stay INACCESSIBLE (every backup fan-out skips them) while the Tier-1 row covers them;
contacts stay (the Tier-1 backup has none). An account protected without its mailbox row keeps
backing up, so no mailbox loses coverage.
"""
from __future__ import annotations

import asyncio

from shared.models import ResourceStatus, ResourceType
from shared.tier2_discovery import ensure_tier2_children
from tests.shared.test_tier2_duplicate_children import _FakeDB, _FakeGraph, _FakeResult, _user

_CHILDREN = [{"type": t, "external_id": t.lower(), "display_name": t, "metadata": {}}
             for t in ("USER_MAIL", "USER_CALENDAR", "USER_CONTACTS")]


class _DB(_FakeDB):
    """Answers the Tier-1 mailbox lookup with `mailbox` rows; every other query finds nothing."""

    def __init__(self, mailbox):
        super().__init__([])
        self.mailbox = mailbox

    async def execute(self, stmt, params=None):
        self.texts.append(str(stmt))
        if "archived_at" in str(stmt):
            return _FakeResult(rows=self.mailbox)
        return _FakeResult()


def _statuses(mailbox, user_policy=None):
    user = _user()
    user.sla_policy_id = user_policy
    out = asyncio.run(ensure_tier2_children(_DB(mailbox), user, _FakeGraph(_CHILDREN), commit=False,
                                            workloads=("mail", "calendar", "contacts")))
    return {c.type: (c.status, (c.extra_data or {}).get("covered_by_mailbox")) for c in out}


def test_shared_mailbox_account_skips_mail_but_backs_up_calendar_and_contacts():
    # The Tier-1 mailbox backup reads mail folders only (real tenant 2026-12-11: TMV Room 1 had 15
    # Graph events and no calendar in any backup), so the account's calendar is the only cover.
    got = _statuses([("policy-1",)], user_policy="policy-1")
    assert got[ResourceType.USER_MAIL] == (ResourceStatus.INACCESSIBLE, True)
    assert got[ResourceType.USER_CALENDAR] == (ResourceStatus.DISCOVERED, None)
    assert got[ResourceType.USER_CONTACTS][0] == ResourceStatus.DISCOVERED


class _Graph(_FakeGraph):
    def __init__(self, children):
        super().__init__(children)
        self.kwargs = None

    async def discover_user_content(self, **kwargs):
        self.kwargs = kwargs
        return self._children


def _licensed_services_sent(mailbox):
    """licensed_services the discovery probe gets for an account Entra reports without Exchange."""
    user = _user()
    user.extra_data = {**user.extra_data, "licensed_services": {"exchange": False, "teams": False}}
    graph = _Graph(_CHILDREN)
    asyncio.run(ensure_tier2_children(_DB(mailbox), user, graph, commit=False,
                                      workloads=("mail", "calendar", "contacts")))
    return graph.kwargs["licensed_services"]


def test_unlicensed_room_or_shared_mailbox_account_still_probes_its_mailbox():
    # Rooms and shared mailboxes carry no license, yet Graph app-only reads their calendar; the
    # entitlement fast path marked it "no license" and nothing ever backed it up.
    assert _licensed_services_sent([("policy-1",)]) == {"exchange": True, "teams": False}


def test_an_unlicensed_person_keeps_the_entitlement_fast_path():
    assert _licensed_services_sent([]) == {"exchange": False, "teams": False}


def test_a_real_user_keeps_mail_and_calendar():
    got = _statuses([])
    assert got[ResourceType.USER_MAIL] == (ResourceStatus.DISCOVERED, None)
    assert got[ResourceType.USER_CALENDAR] == (ResourceStatus.DISCOVERED, None)


def test_account_protected_without_its_mailbox_row_keeps_backing_up():
    got = _statuses([(None,)], user_policy="policy-1")
    assert got[ResourceType.USER_MAIL][0] == ResourceStatus.DISCOVERED
