"""Microsoft allows 4 concurrent requests per (app, mailbox): enforce it fleet-wide."""
import asyncio
import os
os.environ.setdefault('ALLOW_DEV_JWT_SECRETS', 'true')

import pytest
from redis.asyncio import Redis
from test_graph_admission_redis import redis_client

from shared.provider_admission import AdmissionLimits, ProviderDeferred, ScopedProviderAdmission
from shared.provider_http import request_context

pytestmark = pytest.mark.integration
G = 'https://graph.microsoft.com/v1.0'


class Owner:
    tenant_id = 'tenant'
    client_id = 'app'


def ctx(path, app='app'):
    owner = Owner()
    owner.client_id = app
    return request_context(owner, G + path)


MAILBOX_ROUTES = ['/users/U1/messages/m1/attachments/a1/$value', '/users/U1/mailFolders/inbox/messages',
                  '/users/u1/contactFolders/f/contacts', '/users/U1/calendarView/delta', '/users/U1/events']


def process(redis_client, namespace, **limits):
    """A separate worker replica: own Redis connection, own coordinator."""
    other = Redis(unix_socket_path=redis_client.connection_pool.connection_kwargs['path'],
                  decode_responses=True, socket_timeout=1)
    return other, ScopedProviderAdmission(other, limits=AdmissionLimits(**limits), namespace=namespace)


def test_exchange_routes_of_one_user_share_one_mailbox_scope():
    contexts = {ctx(path) for path in MAILBOX_ROUTES}
    assert {(c.workload, c.resource.lower()) for c in contexts} == {('exchange', 'mailbox:u1')}
    assert ctx('/users/U1/drive/root/children').workload == 'sharepoint'
    assert ctx('/users/U1/chats/c1/messages').workload == 'teams'


async def test_two_processes_never_exceed_four_per_mailbox(redis_client):
    clients = [process(redis_client, 'mbx', lease_seconds=5) for _ in range(2)]
    active = peak = 0

    async def call(admission, path):
        nonlocal active, peak
        async with admission.admit(ctx(path), wait_budget=30):
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(.05)
            active -= 1

    try:
        await asyncio.wait_for(asyncio.gather(*[call(admission, path)
            for _, admission in clients for path in MAILBOX_ROUTES * 2]), 30)
        assert peak == 4
    finally:
        for client, _ in clients:
            await client.aclose()


async def test_other_mailboxes_and_other_apps_are_not_blocked(redis_client):
    admission = ScopedProviderAdmission(redis_client, namespace='mbx-free')
    release = asyncio.Event()
    held = asyncio.Semaphore(0)

    async def hold(path):
        async with admission.admit(ctx(path), wait_budget=0):
            held.release()
            await release.wait()

    holders = [asyncio.create_task(hold(path)) for path in MAILBOX_ROUTES[:4]]
    for _ in holders:
        await held.acquire()
    try:
        with pytest.raises(ProviderDeferred) as full:
            async with admission.admit(ctx(MAILBOX_ROUTES[4]), wait_budget=0):
                pytest.fail('fifth request on one (app, mailbox)')
        assert (full.value.reason, full.value.scope) == ('concurrency', 'resource')
        async with admission.admit(ctx('/users/U2/messages'), wait_budget=0):
            pass
        async with admission.admit(ctx('/users/U1/messages', app='other-app'), wait_budget=0):
            pass
    finally:
        release.set()
        await asyncio.gather(*holders)


async def test_crashed_holder_lease_expires(redis_client):
    crashed, dead = process(redis_client, 'mbx-crash', lease_seconds=.5)
    live = ScopedProviderAdmission(redis_client, limits=AdmissionLimits(lease_seconds=.5), namespace='mbx-crash')
    mailbox = ctx('/users/U1/messages')

    async def frozen(**_):
        await asyncio.Event().wait()  # a dead replica never renews or releases
    dead._renew_script = frozen
    held = asyncio.Semaphore(0)

    async def hold():
        async with dead.admit(mailbox, wait_budget=0):
            held.release()
            await asyncio.Event().wait()

    holders = [asyncio.create_task(hold()) for _ in range(4)]
    for _ in holders:
        await held.acquire()
    try:
        with pytest.raises(ProviderDeferred):
            async with live.admit(mailbox, wait_budget=0):
                pytest.fail('slot taken while holder lease alive')
        async with live.admit(mailbox, wait_budget=3):
            pass
    finally:
        for holder in holders:
            holder.cancel()
        await asyncio.gather(*holders, return_exceptions=True)
        await crashed.aclose()


async def test_thirty_apps_each_get_their_own_four_slots(redis_client):
    admission = ScopedProviderAdmission(redis_client, namespace='mbx-apps')
    release = asyncio.Event()
    entered = []

    async def hold(app):
        async with admission.admit(ctx('/users/U1/messages', app=app), wait_budget=0):
            entered.append(app)
            await release.wait()

    tasks = [asyncio.create_task(hold(f'app-{i}')) for i in range(30) for _ in range(4)]
    try:
        for _ in range(250):
            if len(entered) == 120 or any(task.done() for task in tasks):
                break
            await asyncio.sleep(.02)
        assert len(entered) == 120
        with pytest.raises(ProviderDeferred):
            async with admission.admit(ctx('/users/U1/messages', app='app-0'), wait_budget=0):
                pytest.fail('fifth request for one app')
    finally:
        release.set()
        await asyncio.gather(*tasks)


async def test_mailbox_wait_outlasts_the_short_local_budget(redis_client, monkeypatch):
    from shared.graph_rate_limiter import GraphRateLimiter
    monkeypatch.setenv('PROVIDER_SCOPED_ADMISSION_ENABLED', 'true')
    monkeypatch.setenv('PROVIDER_ADMISSION_WAIT_SECONDS', '0')
    admission = ScopedProviderAdmission(redis_client, namespace='mbx-wait')
    limiter = GraphRateLimiter()
    limiter._scoped = admission
    mailbox = ctx('/users/U1/messages')
    entered = asyncio.Event()

    async def slow(i):
        async with admission.admit(mailbox, wait_budget=0):
            if i == 3:
                entered.set()
            await asyncio.sleep(1.5)

    holders = [asyncio.create_task(slow(i)) for i in range(4)]
    await entered.wait()
    async with limiter.admit(mailbox):
        assert any(holder.done() for holder in holders)
    await asyncio.gather(*holders)


async def test_onedrive_and_teams_are_not_capped_per_resource(redis_client):
    admission = ScopedProviderAdmission(redis_client, namespace='mbx-other')
    release = asyncio.Event()
    entered = []

    async def hold(path):
        async with admission.admit(ctx(path), wait_budget=0):
            entered.append(path)
            await release.wait()

    paths = ['/drives/D1/items/i/content'] * 12 + ['/chats/C1/messages'] * 12 + ['/teams/T1/channels'] * 12
    tasks = [asyncio.create_task(hold(path)) for path in paths]
    try:
        for _ in range(100):
            if len(entered) == len(paths) or any(task.done() for task in tasks):
                break
            await asyncio.sleep(.02)
        assert len(entered) == len(paths)
    finally:
        release.set()
        await asyncio.gather(*tasks)


async def test_redis_down_falls_back_to_in_process_mailbox_slot(redis_client, monkeypatch):
    from shared.graph_rate_limiter import GraphRateLimiter
    monkeypatch.setenv('PROVIDER_SCOPED_ADMISSION_ENABLED', 'true')
    down = Redis(unix_socket_path=redis_client.connection_pool.connection_kwargs['path'] + '.missing',
                 decode_responses=True, socket_timeout=.1)
    limiter = GraphRateLimiter()
    limiter._scoped = ScopedProviderAdmission(down, namespace='mbx-down')
    active = peak = 0

    async def call(path):
        nonlocal active, peak
        async with limiter.admit(ctx(path)):
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(.05)
            active -= 1

    try:
        await asyncio.wait_for(asyncio.gather(*[call(path) for path in MAILBOX_ROUTES * 2]), 10)
        assert peak == 4
        async with limiter.admit(ctx('/drives/D1/items/i/content')):
            pass
    finally:
        await down.aclose()
