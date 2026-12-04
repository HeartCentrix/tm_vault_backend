"""Scoped provider limits and cooldowns share authoritative Redis state."""
import asyncio
from dataclasses import replace
import importlib
import time

import pytest
from test_graph_admission_redis import queued, redis_client

pytestmark = pytest.mark.integration


def scope(module, tenant='tenant', app='app', workload='sharepoint'):
    return module.ProviderRequestContext(tenant, app, workload, resource='resource')


async def test_coordinator_slots_release_and_cooldowns_are_tenant_scoped(redis_client):
    module = importlib.import_module('shared.provider_admission')
    limits = module.AdmissionLimits(tenant_concurrency=1, global_concurrency=2, lease_seconds=1)
    admission = module.ScopedProviderAdmission(redis_client, limits=limits, namespace='test')
    first, other = scope(module), scope(module, tenant='other')
    async with admission.admit(first, wait_budget=0):
        with pytest.raises(module.ProviderDeferred):
            async with admission.admit(first, wait_budget=0):
                pytest.fail('exceeded tenant concurrency')
        async with admission.admit(other, wait_budget=0):
            pass
    await admission.cooldown(first, 2)
    with pytest.raises(module.ProviderDeferred) as error:
        async with admission.admit(first, wait_budget=0):
            pytest.fail('ignored Retry-After')
    assert error.value.retry_after > 1.5
    async with admission.admit(other, wait_budget=0):
        pass


async def test_all_bucket_costs_grant_atomically_and_cancel_has_no_leak(redis_client):
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(rate=10, burst=1, tenant_concurrency=1, lease_seconds=1), namespace='cancel')
    selected = scope(module)
    entered, release = asyncio.Event(), asyncio.Event()
    async def hold():
        async with admission.admit(selected, wait_budget=0):
            entered.set()
            await release.wait()
    task = asyncio.create_task(hold())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(.12)
    async with admission.admit(selected, wait_budget=0):
        pass


async def test_long_content_renews_slots_and_releases_on_exit(redis_client):
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(tenant_concurrency=1, lease_seconds=.3), namespace='renew')
    selected = scope(module)
    async with admission.admit(selected, wait_budget=0):
        await asyncio.sleep(.5)
        with pytest.raises(module.ProviderDeferred):
            async with admission.admit(selected, wait_budget=0):
                pytest.fail('lease expired during active content')
    async with admission.admit(selected, wait_budget=0):
        pass


async def test_one_app_cannot_escape_workload_cooldown_by_rotation(redis_client):
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client, namespace='rotate')
    first = scope(module)
    await admission.cooldown(first, 600)
    with pytest.raises(module.ProviderDeferred) as error:
        async with admission.admit(replace(first, app_id='different'), wait_budget=0):
            pytest.fail('rotated around tenant workload cooldown')
    assert error.value.retry_after > 590


async def test_denial_reports_safe_scope_and_reason(redis_client):
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(tenant_concurrency=1, global_concurrency=2), namespace='reason')
    selected = scope(module)
    async with admission.admit(selected, wait_budget=0):
        with pytest.raises(module.ProviderDeferred) as denied:
            async with admission.admit(selected, wait_budget=0):
                pytest.fail('tenant slot limit was bypassed')
        assert (denied.value.reason, denied.value.scope) == ('concurrency', 'tenant')
    await admission.cooldown(selected, 60)
    with pytest.raises(module.ProviderDeferred) as cooling:
        async with admission.admit(selected, wait_budget=0):
            pytest.fail('cooldown was bypassed')
    assert (cooling.value.reason, cooling.value.scope) == ('cooldown', 'workload')


async def test_short_slot_wait_completes_without_restarting_provider_turn(redis_client, monkeypatch):
    from shared.graph_rate_limiter import GraphRateLimiter
    module = importlib.import_module('shared.provider_admission')
    monkeypatch.setenv('PROVIDER_SCOPED_ADMISSION_ENABLED', 'true')
    monkeypatch.setenv('PROVIDER_ADMISSION_WAIT_SECONDS', '2')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(tenant_concurrency=1), namespace='short-wait')
    limiter = GraphRateLimiter()
    limiter._scoped = admission
    selected = scope(module)
    entered = asyncio.Event()

    async def holding_request():
        async with admission.admit(selected, wait_budget=0):
            entered.set()
            await asyncio.sleep(1.2)

    holder = asyncio.create_task(holding_request())
    await entered.wait()
    try:
        async with asyncio.timeout(3):
            async with limiter.admit(selected):
                assert holder.done()
    finally:
        await holder


async def test_local_wait_does_not_shorten_server_cooldown(redis_client, monkeypatch):
    from shared.graph_rate_limiter import GraphRateLimiter
    module = importlib.import_module('shared.provider_admission')
    monkeypatch.setenv('PROVIDER_SCOPED_ADMISSION_ENABLED', 'true')
    monkeypatch.setenv('PROVIDER_ADMISSION_WAIT_SECONDS', '2')
    admission = module.ScopedProviderAdmission(redis_client, namespace='long-wait')
    limiter = GraphRateLimiter()
    limiter._scoped = admission
    selected = scope(module)
    await admission.cooldown(selected, 60)
    started = time.monotonic()
    with pytest.raises(module.ProviderDeferred) as deferred:
        async with limiter.admit(selected):
            pytest.fail('ignored server cooldown')
    assert deferred.value.retry_after > 59
    assert time.monotonic() - started < 1


async def test_batch_costs_are_atomic_and_include_all_workloads(redis_client):
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(rate=1, burst=10), namespace='batch')
    mail = scope(module, workload='exchange')
    files = scope(module, workload='sharepoint')
    await admission.cooldown(files, 600)
    batch = admission.admit_many([(mail, 3), (files, 2)], wait_budget=0)
    with pytest.raises(module.ProviderDeferred):
        async with batch:
            pass
    keys, _, _ = admission._keys(mail)
    assert float(await redis_client.hget(keys[-1], 'tokens')) == 10
    async with admission.admit(mail, cost=10, wait_budget=0):
        pass


async def test_new_request_cannot_jump_an_eligible_queued_request(redis_client):
    from uuid import uuid4
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(global_concurrency=1, tenant_concurrency=1), namespace=uuid4().hex)
    context = scope(module)
    started, release = asyncio.Event(), asyncio.Event()
    order = []
    async def request(name):
        started.set()
        async with admission.admit(context, wait_budget=3):
            order.append(name)
    async with admission.admit(context, wait_budget=0):
        waiting=asyncio.create_task(request('queued'))
        await started.wait()
        await asyncio.sleep(.02)
    try:
        await request('new')
        await waiting
    finally:
        if not waiting.done(): waiting.cancel()
        await asyncio.gather(waiting,return_exceptions=True)
    assert order == ['queued','new']


async def test_backlogged_workloads_and_all_sla_weights_make_progress(redis_client):
    from collections import Counter
    from types import SimpleNamespace
    from uuid import uuid4
    from shared import provider_runtime as runtime
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(global_concurrency=1,tenant_concurrency=1,rate=10000,burst=10000),
        namespace=uuid4().hex)
    served=[]
    async def requests(workload, weight):
        marker=runtime._EXECUTION.set(runtime.ProviderExecution(None, SimpleNamespace(weight=weight)))
        try:
            async with runtime.provider_live_wait_scope():
                for _ in range(12):
                    async with admission.admit(scope(module,workload=workload),wait_budget=0):
                        served.append((workload,weight))
                        await asyncio.sleep(.001)
        finally: runtime._EXECUTION.reset(marker)
    await asyncio.wait_for(asyncio.gather(*(requests(w,p) for w in ['teams','exchange','sharepoint']
        for p in [8,4,2,1])),15)
    first=Counter(served[:60])
    assert len(first)==12, 'a workload or SLA weight starved while peers progressed'
    assert sum(n for (w,p),n in first.items() if p==8)>sum(n for (w,p),n in first.items() if p==1)
    _, slots, _ = admission._keys(scope(module))
    assert await redis_client.zcard(slots[0]) == 0


async def test_ineligible_waiter_does_not_block_other_workloads_and_cancel_cleans_queue(redis_client):
    from uuid import uuid4
    module=importlib.import_module('shared.provider_admission')
    admission=module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(tenant_concurrency=2),namespace=uuid4().hex)
    blocked=scope(module,workload='exchange')
    await admission.cooldown(blocked,1)
    async def wait_mail():
        async with admission.admit(blocked,wait_budget=3): pass
    task=asyncio.create_task(wait_mail())
    try:
        async with asyncio.timeout(1):
            while not await queued(redis_client, admission):
                await asyncio.sleep(.001)
        async with admission.admit(scope(module,workload='teams'),wait_budget=0): pass
    finally:
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
    assert await queued(redis_client, admission)==0
    assert await queued(redis_client, admission, 'expiry')==0


async def test_expired_waiter_is_removed_without_starving_live_requests(redis_client):
    import json
    from uuid import uuid4
    module=importlib.import_module('shared.provider_admission')
    admission=module.ScopedProviderAdmission(redis_client,namespace=uuid4().hex)
    mail=module.ProviderRequestContext('tenant','app','exchange',resource='mailbox:u1')
    _, slots, _ = admission._keys(mail)
    queue=admission.prefix+'fair:'+module._hash(*slots)+':'
    await redis_client.hset(queue+'pending','dead',json.dumps({'invalid':'expired'}))
    await redis_client.zadd(queue+'expiry',{'dead':0})
    async with admission.admit(mail,wait_budget=0): pass
    assert await queued(redis_client, admission)==0


async def test_queued_sibling_withdraws_before_waiting_for_drain_receipt(redis_client):
    from uuid import uuid4
    from types import SimpleNamespace
    from shared import provider_runtime as runtime
    from shared.provider_admission import ScopedProviderAdmission, AdmissionLimits, ProviderRequestContext
    limiter = ScopedProviderAdmission(redis_client, namespace=uuid4().hex,
        limits=AdmissionLimits(rate=10000, burst=10000, global_concurrency=1, tenant_concurrency=1))
    context = ProviderRequestContext('tenant','app','sharepoint')
    execution = runtime.ProviderExecution(None, SimpleNamespace(weight=1))
    proof_started, proof_done = asyncio.Event(), asyncio.Event()
    async def proof():
        proof_started.set()
        async with limiter.admit(context, wait_budget=0):
            proof_done.set()
    async def request(budget):
        async with limiter.admit(context, wait_budget=budget):
            pytest.fail('new request transmitted after congestion')
    tasks=[]
    marker=None
    try:
        async with limiter.admit(context, wait_budget=0):
            marker=runtime._EXECUTION.set(execution)
            with runtime.provider_drain_callback(proof):
                older=asyncio.create_task(request(5))
                tasks.append(older)
                async with asyncio.timeout(1):
                    while await queued(redis_client, limiter) != 1:
                        await asyncio.sleep(.001)
                newer=asyncio.create_task(request(0))
                tasks.append(newer)
                await asyncio.wait_for(proof_started.wait(),1)
                # Keep callback registered while drain task takes its snapshot.
                await asyncio.sleep(.02)
        await asyncio.wait_for(proof_done.wait(),1)
        outcomes = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True),1)
        assert all(isinstance(outcome, runtime.ProviderTurnDeferred) for outcome in outcomes)
        assert await queued(redis_client, limiter) == 0
    finally:
        if marker is not None: runtime._EXECUTION.reset(marker)
        for task in tasks:
            task.cancel()
        if execution.drain_task is not None:
            execution.drain_task.cancel()
            tasks.append(execution.drain_task)
        await asyncio.gather(*tasks,return_exceptions=True)


async def test_exit_never_waits_on_a_renewer_whose_cancel_was_swallowed(redis_client):
    # tmv-fresh-1 2026-12-05: a OneDrive range download hung 2 h awaiting its admission renewer, which sat
    # 'cancelling' in its sleep after a Redis call swallowed the CancelledError, renewing the slot forever.
    module = importlib.import_module('shared.provider_admission')
    admission = module.ScopedProviderAdmission(redis_client,
        limits=module.AdmissionLimits(tenant_concurrency=1, lease_seconds=.3), namespace='swallow')
    renew, entered = admission._renew_script, asyncio.Event()
    async def swallowing(*args, **kwargs):
        entered.set()
        try:
            await asyncio.sleep(.2)
        except asyncio.CancelledError:
            pass  # what the observed Redis call did
        return True
    admission._renew_script = swallowing
    selected = scope(module)
    async def hold():
        async with admission.admit(selected, wait_budget=0):
            await entered.wait()  # exit while the renewer is inside the Redis call
    task = asyncio.create_task(hold())
    done, _ = await asyncio.wait({task}, timeout=3)
    assert done, 'exit waited on a renewer that swallowed its cancel'
    admission._renew_script = renew
    async with admission.admit(selected, wait_budget=0):
        pass  # the slot was released
