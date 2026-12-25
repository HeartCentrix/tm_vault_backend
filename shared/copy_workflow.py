"""Required-copy collection, fenced leaf suspension and durable continuation."""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import asyncio
from datetime import timedelta
import json
import os
from uuid import UUID

from sqlalchemy import delete, exists, func, select, text, update
from sqlalchemy.exc import SQLAlchemyError

from shared.database import async_session_factory
from shared.models import (CopyWorkflow, CopyWorkTask, CopyWorkItem, CopyWorkInput, CopyWorkControl,
    Job, Snapshot, SnapshotPartition)
from shared.copy_work import ACTIVE_WORKFLOWS, TERMINAL_TASKS, CopyRequest, CopyWorkConflict, enqueue

_COPY_GUARDS_ACTIVE = False
_COLLECTION = ContextVar('required_copy_collection', default=None)
_RESUMING = ContextVar('resuming_copy_workflow', default=None)
_DISPATCH = ContextVar('copy_dispatch', default=None)
_RESUME_CLAIM = ContextVar('copy_resume_claim', default=None)
_PROTOCOL_MODE = ContextVar('copy_database_protocol', default=None)
_PARENT_SETTLEMENT = ContextVar('copy_parent_settlement', default=False)


@dataclass
class CopyCollection:
    snapshot_id: UUID
    partition_id: UUID | None = None
    error: BaseException | None = None
    expected_snapshot_token: int | None = None
    expected_partition_token: int | None = None
    expected_job_token: int | None = None
    sealed_result: dict | None = None
    seal_receipt: _SealReceipt | None = None


@dataclass(frozen=True)
class _SealReceipt:
    workflow_id: UUID
    generation: int
    capture_attempt: int
    parents: tuple
    continuation: dict

    def result(self):
        return {'copy_waiting': True, 'copy_workflow_id': str(self.workflow_id),
                'snapshot_id': str(self.parents[1][0])}


@dataclass(frozen=True)
class DeferredCopy:
    task_id: UUID
    workflow_id: UUID


@dataclass(frozen=True)
class ResumeClaim:
    workflow_id: UUID
    owner_id: UUID
    generation: int
    parent_lease_token: int


def _uuid(value):
    return UUID(str(value)) if value is not None else None


def copy_work_enabled():
    return os.getenv('COPY_WORK_ENABLED', 'true').strip().lower() in ('1','true','yes','on')


def copy_work_guards_enabled():
    from shared.provider_work import guards_enabled
    return copy_work_enabled() or _COPY_GUARDS_ACTIVE or _RESUMING.get() is not None or guards_enabled()


async def initialize_copy_guards(factory):
    """Latch persisted work even when a deployment turns producers back off."""
    global _COPY_GUARDS_ACTIVE
    from shared.provider_work import initialize_guards
    await initialize_guards(factory)
    try:
        async with factory() as session:
            control = await session.get(CopyWorkControl, 'global')
            pending = await session.scalar(select(exists(select(CopyWorkflow.id).where(((CopyWorkflow.state.in_(ACTIVE_WORKFLOWS)) | CopyWorkflow.parent_settle_pending)))))
            # Epoch mode is inherited by this worker's handler tasks. A local
            # flag rollback cannot silently mix legacy writers with the active
            # database protocol. Disabling the epoch requires drain/restart.
            _PROTOCOL_MODE.set(bool(pending or (control and control.enabled)))
            _COPY_GUARDS_ACTIVE = _COPY_GUARDS_ACTIVE or copy_work_enabled() or bool(pending or (control and control.enabled))
    except SQLAlchemyError as exc:
        from shared.db_retry import _chain
        missing = any(getattr(e, 'sqlstate', None) == '42P01' for e in _chain(exc))
        if not missing or copy_work_enabled():
            _COPY_GUARDS_ACTIVE = True
            raise
    return copy_work_guards_enabled()


@contextmanager
def copy_collection(snapshot_id, partition_id=None, *, expected_snapshot_token=None,
                    expected_partition_token=None, expected_job_token=None):
    mode=_PROTOCOL_MODE.get()
    active=copy_work_enabled() if mode is None else mode
    if not active:
        yield None
        return
    snapshot_id,partition_id=_uuid(snapshot_id),_uuid(partition_id)
    existing=_COLLECTION.get()
    if active and existing and (existing.snapshot_id,existing.partition_id)==(snapshot_id,partition_id):
        # Nested wrappers own the same source observation/error latch. They
        # cannot replace the captured generation with a newly read one.
        yield existing
        return
    capture = CopyCollection(snapshot_id,partition_id,
        expected_snapshot_token=expected_snapshot_token,expected_partition_token=expected_partition_token,
        expected_job_token=expected_job_token) if active else None
    token = _COLLECTION.set(capture)
    try:
        yield capture
    finally:
        _COLLECTION.reset(token)


@contextmanager
def resuming_copy_workflow(workflow_id):
    claim = _RESUME_CLAIM.get()
    if claim is None or claim.workflow_id != _uuid(workflow_id):
        raise CopyWorkConflict('copy resume has no claimed generation')
    token = _RESUMING.set(claim)
    try:
        yield
    finally:
        _RESUMING.reset(token)


@contextmanager
def settling_copy_parent():
    # Completed copy workflows carry a parent-only retry obligation. They do
    # not block each other's last-finisher transaction; active copies still do.
    token = _PARENT_SETTLEMENT.set(True)
    try:
        # Provider receipts also await this parent write. Only active provider
        # work must block it; completed receipts would create a circular wait.
        from shared.provider_work import settling_parent
        with settling_parent():
            yield
    finally:
        _PARENT_SETTLEMENT.reset(token)


def _conditions(snapshot_expr=None, partition_expr=None, job_expr=None):
    values=[]
    if snapshot_expr is not None: values.append('cw.target_snapshot_id='+snapshot_expr)
    if partition_expr is not None: values.append('cw.partition_id='+partition_expr)
    if job_expr is not None: values.append('cw.job_id='+job_expr)
    if not values: raise ValueError('copy guard needs a parent expression')
    return '('+' AND '.join(values)+')'


def pending_copy_sql(snapshot_expr=None, partition_expr=None, job_expr=None):
    if not copy_work_guards_enabled(): return 'TRUE'
    own = _RESUMING.get()
    exclusion = " AND cw.id <> '"+str(own.workflow_id)+"'::uuid" if own else ''
    active = "cw.state IN ('DRAINING','WAITING','RESUMING')"
    if not _PARENT_SETTLEMENT.get(): active = '('+active+' OR cw.parent_settle_pending)'
    predicate = "NOT EXISTS (SELECT 1 FROM copy_workflows cw WHERE "+active+" AND "+_conditions(snapshot_expr,partition_expr,job_expr)+exclusion+')'
    if own:
        predicate += " AND EXISTS (SELECT 1 FROM copy_workflows rw WHERE rw.id='"+str(own.workflow_id)+"'::uuid AND rw.state='RESUMING' AND rw.lease_owner_id='"+str(own.owner_id)+"'::uuid AND rw.generation="+str(own.generation)+" AND rw.parent_lease_token="+str(own.parent_lease_token)+")"
    from shared.provider_work import pending_provider_sql
    return '('+predicate+' AND '+pending_provider_sql(snapshot_expr,partition_expr,job_expr)+')'


def copy_source_pinned_sql(snapshot_expr):
    if not copy_work_guards_enabled(): return 'TRUE'
    value='CAST(('+snapshot_expr+') AS text)'
    predicate = """NOT EXISTS (SELECT 1 FROM copy_workflows cw
        WHERE (cw.state IN ('DRAINING','WAITING','RESUMING') OR cw.parent_settle_pending) AND (
          cw.target_snapshot_id=("""+snapshot_expr+""") OR EXISTS (
            SELECT 1 FROM copy_work_tasks ct LEFT JOIN copy_work_items ci ON ci.task_id=ct.id
             WHERE ct.workflow_id=cw.id AND (ci.source_snapshot_id=("""+snapshot_expr+""")
                OR ct.params->>'prior_snap_id'="""+value+"""
                OR ct.params->>'prior_snapshot_id'="""+value+"""))))"""

    from shared.provider_work import pending_provider_sql
    return '(' + predicate + ' AND ' + pending_provider_sql(snapshot_expr=snapshot_expr) + ')'

def copy_blob_pinned_sql(blob_expr):
    if not copy_work_guards_enabled(): return 'TRUE'
    return """NOT EXISTS (SELECT 1 FROM copy_work_items ci JOIN copy_work_tasks ct ON ct.id=ci.task_id
        JOIN copy_workflows cw ON cw.id=ct.workflow_id
        WHERE (cw.state IN ('DRAINING','WAITING','RESUMING') OR cw.parent_settle_pending) AND ci.payload->>'blob_path'=("""+blob_expr+"""))
      AND NOT EXISTS (SELECT 1 FROM snapshot_items csi WHERE csi.blob_path=("""+blob_expr+""")
        AND NOT ("""+copy_source_pinned_sql('csi.snapshot_id')+"""))"""


async def has_pending_copy(session, *, snapshot_id=None, partition_id=None, job_id=None):
    if not copy_work_guards_enabled(): return False
    from shared.provider_work import guards_enabled, has_pending_provider
    if guards_enabled() and await has_pending_provider(session, snapshot_id=snapshot_id, partition_id=partition_id, job_id=job_id): return True
    if _RESUMING.get() is not None and not await verify_copy_resume(session, lock=False): return True
    active=CopyWorkflow.state.in_(ACTIVE_WORKFLOWS)
    if not _PARENT_SETTLEMENT.get(): active=active | CopyWorkflow.parent_settle_pending
    filters=[active]
    for column,value in ((CopyWorkflow.target_snapshot_id,snapshot_id),(CopyWorkflow.partition_id,partition_id),(CopyWorkflow.job_id,job_id)):
        if value is not None: filters.append(column==_uuid(value))
    if _RESUMING.get(): filters.append(CopyWorkflow.id!=_RESUMING.get().workflow_id)
    value=await session.scalar(select(exists(select(CopyWorkflow.id).where(*filters))))
    return value is True


def _copy_connection_error(exc):
    if isinstance(exc, (CopyWorkConflict, ValueError)): return False
    from shared.db_retry import _chain, first_db_sqlstate, is_transient_db_error
    code = first_db_sqlstate(exc)
    if code:
        return code.startswith('08') or code in ('53300', '57P01', '57P02', '57P03')
    if any('canceling statement due to statement timeout' in str(link).lower() for link in _chain(exc)):
        return False
    return is_transient_db_error(exc)


async def _run_copy_transaction(operation):
    # Registration/seal have durable identities, so connection ambiguity is
    # recoverable here without widening the generic transaction retry policy.
    from shared.db_retry import is_retryable_db_transaction_error
    for number in range(3):
        try:
            async with async_session_factory.begin() as session:
                result = await operation(session)
            return result
        except Exception as exc:
            if (isinstance(exc, (CopyWorkConflict, ValueError)) or number == 2
                or not (is_retryable_db_transaction_error(exc) or _copy_connection_error(exc))):
                raise
            await asyncio.sleep(0.05 * 2 ** number)


async def defer_current_copy(kind, params, lane='giant'):
    global _COPY_GUARDS_ACTIVE
    capture=_COLLECTION.get()
    if capture is None: return None
    try:
        target=_uuid(params.get('target_snapshot_id') or capture.snapshot_id)
        if target!=capture.snapshot_id: raise CopyWorkConflict('copy target differs from current leaf')
        request=CopyRequest(kind=kind,lane=lane,target_snapshot_id=target,
            partition_id=capture.partition_id,params=params)

        async def register(session):
            pointer=await session.get(Snapshot,target)
            if pointer is None: raise CopyWorkConflict('copy source capture parent disappeared')
            job=await session.get(Job,pointer.job_id,with_for_update={'read':True,'key_share':True},populate_existing=True)
            snapshot=await session.get(Snapshot,target,with_for_update={'read':True,'key_share':True},populate_existing=True)
            partition=await session.get(SnapshotPartition,capture.partition_id,
                with_for_update={'read':True,'key_share':True},populate_existing=True) if capture.partition_id else None
            if job is None or snapshot is None or (capture.partition_id and partition is None):
                raise CopyWorkConflict('copy source capture parent disappeared')
            for expected,actual in ((capture.expected_job_token,job.lease_token),
                    (capture.expected_snapshot_token,snapshot.lease_token),
                    (capture.expected_partition_token,partition.lease_token if partition else None)):
                if expected is not None and expected!=actual:
                    raise CopyWorkConflict('copy source capture generation has moved')
            if capture.expected_snapshot_token is None: capture.expected_snapshot_token=snapshot.lease_token
            if capture.expected_job_token is None: capture.expected_job_token=job.lease_token
            if partition is not None and capture.expected_partition_token is None:
                capture.expected_partition_token=partition.lease_token
            task=await enqueue(session,request)
            return DeferredCopy(task.id,task.workflow_id)

        delegated=await _run_copy_transaction(register)
        _COPY_GUARDS_ACTIVE=True
        return delegated
    except BaseException as exc:
        if capture.error is None: capture.error=exc
        raise


async def _lock_parents(session, workflow, *, shared=False):
    # Same order as API cancellation: job -> snapshot -> partition -> workflow.
    # Parent keys are immutable here; child FK checks must not join this lock chain.
    # The job row is validated, never written here: KEY SHARE never blocks sibling progress writes.
    job=await session.scalar(select(Job).where(Job.id==workflow.job_id).with_for_update(read=True, key_share=True))
    # shared -> FOR KEY SHARE (validation); settlement -> FOR NO KEY UPDATE (writes leaf columns).
    snapshot=await session.scalar(select(Snapshot).where(Snapshot.id==workflow.target_snapshot_id).with_for_update(read=shared, key_share=True))
    partition=None
    if workflow.partition_id:
        partition=await session.scalar(select(SnapshotPartition).where(SnapshotPartition.id==workflow.partition_id).with_for_update(read=shared, key_share=True))
    return job,snapshot,partition


async def verify_copy_resume(session, *, lock=True):
    """Fence real settlement writes, holding parent/claim locks until commit."""
    claim=_RESUMING.get()
    if claim is None: return True
    workflow=await session.get(CopyWorkflow,claim.workflow_id)
    if workflow is None: return False
    if lock:
        job,snapshot,partition=await _lock_parents(session,workflow)
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==claim.workflow_id)
            .with_for_update().execution_options(populate_existing=True))
    else:
        job=await session.get(Job,workflow.job_id,populate_existing=True)
        snapshot=await session.get(Snapshot,workflow.target_snapshot_id,populate_existing=True)
        partition=await session.get(SnapshotPartition,workflow.partition_id,populate_existing=True) if workflow.partition_id else None
        workflow=await session.get(CopyWorkflow,claim.workflow_id,populate_existing=True)
    if (workflow is None or workflow.state!='RESUMING' or workflow.generation!=claim.generation
        or workflow.lease_owner_id!=claim.owner_id or workflow.parent_lease_token!=claim.parent_lease_token
        or job is None or snapshot is None or job.status.value in ('CANCELLED','CANCELLING')
        or (snapshot.extra_data or {}).get('cancelled_at')): return False
    leaf=partition or snapshot
    if leaf is None or leaf.lease_token!=claim.parent_lease_token: return False
    # An expired lease with unchanged generation can safely renew only while
    # locked; a replacement generation is never adopted by the old callback.
    if lock:
        now=await session.scalar(select(func.clock_timestamp()))
        workflow.lease_expires_at=now+timedelta(seconds=90)
    return True


def _parent_identity(job, snapshot, partition):
    return tuple((row.id,row.lease_token,row.lease_owner_id) if row is not None else None
                 for row in (job,snapshot,partition))


def _sealed_parents(receipt):
    parents=list(receipt.parents)
    leaf_index=2 if parents[2] is not None else 1
    leaf_id,token,_=parents[leaf_index]
    parents[leaf_index]=(leaf_id,token+1,None)
    return tuple(parents)


def _matches_seal_receipt(receipt, workflow, job, snapshot, partition):
    parents=_sealed_parents(receipt)
    return (workflow.id==receipt.workflow_id and workflow.state=='WAITING'
        and workflow.generation==receipt.generation+1 and workflow.capture_attempt==receipt.capture_attempt
        and workflow.continuation==receipt.continuation and workflow.lease_owner_id is None
        and workflow.lease_expires_at is None and _parent_identity(job,snapshot,partition)==parents
        and workflow.parent_lease_token==(parents[2] or parents[1])[1]
        and workflow.snapshot_lease_token==parents[1][1] and workflow.job_lease_token==parents[0][1])


async def seal_current_copy(continuation):
    capture=_COLLECTION.get()
    if capture is None: return None
    if capture.error is not None: raise CopyWorkConflict('required copy intent persistence failed') from capture.error
    encoded=json.dumps(continuation,default=str)
    if len(encoded.encode())>65536: raise ValueError('copy continuation must contain bounded scalars and durable references')
    continuation=json.loads(encoded)
    if capture.seal_receipt is not None and capture.seal_receipt.continuation!=continuation:
        raise CopyWorkConflict('copy continuation differs from original seal')
    if capture.sealed_result is not None: return capture.sealed_result
    if capture.partition_id is None and _RESUMING.get() is None and capture.seal_receipt is None:
        from shared.models import ChatPresentationPlan
        async with async_session_factory() as session:
            plan = await session.get(ChatPresentationPlan, capture.snapshot_id)
        if plan is not None and plan.state not in ('PUBLISHED', 'ABORTED'):
            await defer_current_copy('CHAT_PRESENTATION', {}, lane='giant')

    async def seal(session, *, receipt_only=False):
        leaf_key=('partition:'+str(capture.partition_id)) if capture.partition_id else ('snapshot:'+str(capture.snapshot_id))
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.leaf_key==leaf_key))
        if workflow is None:
            if capture.seal_receipt is not None: raise CopyWorkConflict('copy seal workflow disappeared')
            return None
        job,snapshot,partition=await _lock_parents(session,workflow)
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==workflow.id)
            .with_for_update().execution_options(populate_existing=True))
        if workflow is None or job is None or snapshot is None or (capture.partition_id and partition is None):
            raise CopyWorkConflict('copy seal parent disappeared')
        receipt=capture.seal_receipt
        own = _RESUMING.get()
        if receipt is None and workflow.state == 'RESUMING' and own is not None and own.workflow_id == workflow.id:
            if not await verify_copy_resume(session, lock=False):
                raise CopyWorkConflict('copy publication resume ownership moved')
            return None
        if (job.status.value not in ('RUNNING','QUEUED','PENDING','RETRYING') or snapshot.status.value!='IN_PROGRESS'
            or (snapshot.extra_data or {}).get('cancelled_at')):
            raise CopyWorkConflict('copy parent no longer permits suspension')
        if partition is not None and partition.status!='IN_PROGRESS': raise CopyWorkConflict('copy partition is terminal')
        if receipt is not None:
            if _matches_seal_receipt(receipt,workflow,job,snapshot,partition): return receipt.result()
            if (workflow.id!=receipt.workflow_id or workflow.generation!=receipt.generation
                or workflow.capture_attempt!=receipt.capture_attempt
                or _parent_identity(job,snapshot,partition)!=receipt.parents):
                raise CopyWorkConflict('copy seal ownership or continuation moved')
        if workflow.state!='DRAINING': raise CopyWorkConflict('copy parent no longer permits suspension')
        for expected,actual in ((capture.expected_job_token,job.lease_token),
                (capture.expected_snapshot_token,snapshot.lease_token),
                (capture.expected_partition_token,partition.lease_token if partition else None)):
            if expected is not None and expected!=actual:
                raise CopyWorkConflict('copy source capture generation has moved')
        leaf=partition or snapshot
        if leaf.lease_token!=workflow.parent_lease_token: raise CopyWorkConflict('copy leaf ownership moved during capture')
        if receipt_only: return None
        if receipt is None:
            receipt=capture.seal_receipt=_SealReceipt(workflow.id,workflow.generation,
                workflow.capture_attempt,_parent_identity(job,snapshot,partition),continuation)
        from shared.provider_work import current_claim, record_unit_checkpoint, finish_work
        provider_claim = current_claim()
        if provider_claim is not None:
            await record_unit_checkpoint(session, provider_claim, unit_key='planning', kind='planning', state='COMPLETED')
            await finish_work(session, provider_claim)
            from shared.models import ProviderWork
            provider_row = await session.get(ProviderWork, provider_claim.work_id)
            provider_row.parent_settle_pending = False
            provider_row.last_reason = 'copy_handoff'
        leaf.lease_token+=1
        leaf.lease_owner_id=None;leaf.lease_expires_at=None
        workflow.parent_lease_token=leaf.lease_token
        workflow.snapshot_lease_token=snapshot.lease_token
        workflow.job_lease_token=job.lease_token
        workflow.continuation=continuation
        from shared.copy_work import align_ready_workflow
        await align_ready_workflow(session,workflow.id)
        workflow.state='WAITING';workflow.generation+=1
        workflow.lease_owner_id=None;workflow.lease_expires_at=None
        now=await session.scalar(select(func.clock_timestamp()))
        # Source enumeration was not capacity waiting. Start the admission
        # clock only when this drain has actually made its intents runnable.
        await session.execute(update(CopyWorkTask).where(CopyWorkTask.workflow_id==workflow.id,
            CopyWorkTask.capture_attempt==workflow.capture_attempt,CopyWorkTask.state=='READY')
            .values(ready_at=now,queue_entered_at=now,cumulative_wait_s=0))
        snapshot.extra_data={**(snapshot.extra_data or {}),'copy_workflow_id':str(workflow.id),'copy_phase':'QUEUED'}
        return receipt.result()

    try:
        result=await _run_copy_transaction(seal)
    except Exception as exc:
        if capture.seal_receipt is None or not _copy_connection_error(exc): raise
        # The final write may have committed despite its lost acknowledgement.
        # Read only: an exhausted budget must never execute another suspension.
        result=await _run_copy_transaction(lambda session: seal(session,receipt_only=True))
        if result is None: raise
    capture.sealed_result=result
    return result


@contextmanager
def dispatching(workflow_id, owner_id, generation):
    token = _DISPATCH.set((workflow_id, owner_id, generation))
    try:
        yield
    finally:
        _DISPATCH.reset(token)


async def begin_resume(factory, workflow_id, owner_id):
    async with factory.begin() as session:
        workflow=await session.get(CopyWorkflow,_uuid(workflow_id))
        if workflow is None: return None
        job,snapshot,partition=await _lock_parents(session,workflow)
        # Another resumer may have committed while this transaction waited on Job.
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==workflow.id)
            .with_for_update().execution_options(populate_existing=True))
        now=await session.scalar(select(func.clock_timestamp()))
        dispatch = _DISPATCH.get()
        if dispatch is not None:
            if (dispatch != (workflow.id, workflow.lease_owner_id, workflow.generation)
                    or not workflow.lease_expires_at or workflow.lease_expires_at <= now):
                raise CopyWorkConflict('copy dispatch ownership moved')
        elif workflow.lease_expires_at and workflow.lease_expires_at > now:
            return None
        if workflow.state not in ('WAITING','RESUMING'): return None
        pending=await session.scalar(select(exists(select(CopyWorkTask.id).where(
            CopyWorkTask.workflow_id==workflow.id,CopyWorkTask.capture_attempt==workflow.capture_attempt,CopyWorkTask.state.notin_(TERMINAL_TASKS)))))
        if pending: return None
        if job is None or snapshot is None: raise CopyWorkConflict('copy resume parent missing')
        leaf=partition or snapshot
        terminal=(partition.status in ('COMPLETED','FAILED') if partition else snapshot.status.value in ('COMPLETED','PARTIAL','FAILED','SKIPPED'))
        if terminal:
            # As finish_resume: a failed copy is PARTIAL, never a COMPLETED the prune walks forever.
            gaps=await session.scalar(select(exists(select(CopyWorkTask.id).where(CopyWorkTask.workflow_id==workflow.id,
                CopyWorkTask.capture_attempt==workflow.capture_attempt,CopyWorkTask.state!='COMPLETED'))))
            workflow.state='COMPLETED' if not gaps and (partition.status=='COMPLETED' if partition else snapshot.status.value in ('COMPLETED','SKIPPED')
                or snapshot.status.value=='PARTIAL' and (snapshot.extra_data or {}).get('archive_recoverable_open')) else 'PARTIAL'
            workflow.completed_at=now
            workflow.parent_settle_pending=True
            return None
        if job.status.value not in ('RUNNING','QUEUED','PENDING','RETRYING'):
            workflow.state='CANCELLED';workflow.completed_at=now
            await session.execute(delete(CopyWorkItem).where(CopyWorkItem.task_id.in_(select(CopyWorkTask.id).where(CopyWorkTask.workflow_id==workflow.id))))
            await session.execute(delete(CopyWorkInput).where(CopyWorkInput.task_id.in_(select(CopyWorkTask.id).where(CopyWorkTask.workflow_id==workflow.id))))
            return None
        if leaf.lease_token!=workflow.parent_lease_token: raise CopyWorkConflict('copy resume leaf generation moved')
        leaf.lease_token+=1;leaf.lease_owner_id=_uuid(owner_id);leaf.lease_expires_at=now+timedelta(seconds=90)
        workflow.parent_lease_token=leaf.lease_token
        workflow.snapshot_lease_token=snapshot.lease_token
        workflow.state='RESUMING';workflow.generation+=1
        workflow.lease_owner_id=_uuid(owner_id);workflow.lease_expires_at=now+timedelta(seconds=90)
        failed=await session.scalar(select(exists(select(CopyWorkTask.id).where(CopyWorkTask.workflow_id==workflow.id,CopyWorkTask.capture_attempt==workflow.capture_attempt,CopyWorkTask.state!='COMPLETED'))))
        # The flag is per snapshot but each shard has its own workflow: a clean sibling
        # must not erase it while any workflow on this snapshot lost a required copy. A
        # PARTIAL sibling may only have lost source files; only an abandoned (FAILED)
        # workflow or a FAILED/CANCELLED task is a lost copy, as for `failed` above.
        snapshot_failed=failed or await session.scalar(select(exists(select(CopyWorkflow.id).where(
            CopyWorkflow.target_snapshot_id==snapshot.id,CopyWorkflow.id!=workflow.id,
            (CopyWorkflow.state=='FAILED')|exists(select(CopyWorkTask.id).where(
                CopyWorkTask.workflow_id==CopyWorkflow.id,CopyWorkTask.capture_attempt==CopyWorkflow.capture_attempt,
                CopyWorkTask.state.in_(('FAILED','CANCELLED'))))))))
        if snapshot_failed:
            snapshot.extra_data={**(snapshot.extra_data or {}),'copy_required_failed':True,'copy_phase':'FAILED',
                'degraded_reason':'required database copy did not complete'}
        if failed:
            failed_presentation = await session.scalar(select(exists(select(CopyWorkTask.id).where(
                CopyWorkTask.workflow_id == workflow.id, CopyWorkTask.capture_attempt == workflow.capture_attempt,
                CopyWorkTask.kind == 'CHAT_PRESENTATION', CopyWorkTask.state != 'COMPLETED'))))
            if failed_presentation:
                from shared.models import ChatPresentationPlan, ChatPresentationDraft
                plan = await session.get(ChatPresentationPlan, snapshot.id)
                if plan is not None and plan.state != 'PUBLISHED':
                    plan.state = 'ABORTED'
                    await session.execute(delete(ChatPresentationDraft).where(
                        ChatPresentationDraft.snapshot_id == snapshot.id))
        elif not snapshot_failed:
            data={**(snapshot.extra_data or {}),'copy_phase':'COMPLETE'}
            data.pop('copy_required_failed',None)
            if data.get('degraded_reason')=='required database copy did not complete': data.pop('degraded_reason',None)
            snapshot.extra_data=data
            # A deferred mail carry copied its pinned prior in full: inherit that prior's Recovery anchor stamp.
            carries=(await session.execute(select(CopyWorkTask.params).where(CopyWorkTask.workflow_id==workflow.id,
                CopyWorkTask.capture_attempt==workflow.capture_attempt,CopyWorkTask.kind=='MAIL_CARRY'))).scalars().all()
            priors={(p or {}).get('prior_snapshot_id') or (p or {}).get('prior_snap_id') for p in carries}
            if len(priors)==1 and None not in priors:
                from shared.snapshot_reuse import stamp_from_prior
                await stamp_from_prior(session,snapshot.id,priors.pop())
        await session.flush()
        _RESUME_CLAIM.set(ResumeClaim(workflow.id,workflow.lease_owner_id,workflow.generation,workflow.parent_lease_token))
        return workflow


async def finish_resume(factory, workflow_id, owner_id, failed=False):
    async with factory.begin() as session:
        workflow=await session.get(CopyWorkflow,_uuid(workflow_id))
        if workflow is None: return False
        job,snapshot,partition=await _lock_parents(session,workflow)
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==workflow.id)
            .with_for_update().execution_options(populate_existing=True))
        if workflow.state!='RESUMING' or workflow.lease_owner_id!=_uuid(owner_id): return False
        # The worker UUID survives retries. Only the exact continuation that
        # claimed this generation may finish it, even inside one process.
        claim = _RESUMING.get() or _RESUME_CLAIM.get()
        if (claim is None or claim.workflow_id != workflow.id or claim.generation != workflow.generation
                or claim.owner_id != workflow.lease_owner_id or claim.parent_lease_token != workflow.parent_lease_token):
            return False
        leaf=partition or snapshot
        terminal=partition.status in ('COMPLETED','FAILED') if partition else snapshot.status.value in ('COMPLETED','PARTIAL','FAILED','SKIPPED')
        if not terminal: raise CopyWorkConflict('copy continuation did not settle its leaf')
        gaps=await session.scalar(select(exists(select(CopyWorkTask.id).where(CopyWorkTask.workflow_id==workflow.id,CopyWorkTask.capture_attempt==workflow.capture_attempt,CopyWorkTask.state!='COMPLETED'))))
        workflow.state='PARTIAL' if failed or gaps else 'COMPLETED'
        workflow.completed_at=await session.scalar(select(func.clock_timestamp()))
        workflow.parent_settle_pending=True
        dispatch = _DISPATCH.get()
        if dispatch is None:
            workflow.lease_owner_id = workflow.lease_expires_at = None
        else:
            # Keep the claim across the immediate parent write. A replacement
            # can take it after expiry, invalidating this callback's ticket.
            workflow.lease_owner_id = dispatch[1]
            workflow.lease_expires_at = workflow.completed_at + timedelta(seconds=90)
            _DISPATCH.set((workflow.id, dispatch[1], workflow.generation))
        return True


async def finish_parent_settlement(factory, workflow_id):
    """Release the retry obligation and pins only after durable parent writes."""
    async with factory.begin() as session:
        workflow=await session.get(CopyWorkflow,_uuid(workflow_id))
        if workflow is None: return True
        job,snapshot,_=await _lock_parents(session,workflow)
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==workflow.id)
            .with_for_update().execution_options(populate_existing=True))
        if not workflow.parent_settle_pending: return True
        dispatch = _DISPATCH.get()
        if dispatch is not None and dispatch != (workflow.id, workflow.lease_owner_id, workflow.generation):
            return False
        if workflow.state in ACTIVE_WORKFLOWS: return False
        if snapshot is None or job is None: return False
        if snapshot.status.value not in ('COMPLETED','PARTIAL','FAILED','SKIPPED') or job.status.value not in ('COMPLETED','PARTIAL','FAILED','CANCELLED'):
            return False
        workflow.parent_settle_pending=False
        workflow.lease_owner_id = workflow.lease_expires_at = None
        await release_copy_inputs(session, workflow.id)
        return True


async def release_copy_inputs(session, workflow_id):
    """Pins are released only after snapshot and job outcomes are durable."""
    task_ids = select(CopyWorkTask.id).where(CopyWorkTask.workflow_id == workflow_id)
    await session.execute(delete(CopyWorkItem).where(CopyWorkItem.task_id.in_(task_ids)))
    await session.execute(delete(CopyWorkInput).where(CopyWorkInput.task_id.in_(task_ids)))


async def prune_settled_copies(factory, *, days, batch=5000):
    """Delete up to `batch` settled COMPLETED workflows idle for `days` whose current attempt was clean.

    COPY_SOURCE_ELIGIBLE treats them like no workflow at all, every other reader is scoped to active
    work or an IN_PROGRESS target, and open_copy_work cannot recreate one (it needs IN_PROGRESS).
    Tasks of every attempt, leftover items/inputs and drafts cascade; archive_item_work.copy_task_id
    goes NULL (its readers are scoped to the capturing snapshot). The target snapshot is locked,
    or skipped when locked, before the cascade starts: a snapshot delete reaches the workflow and,
    by another path, the archive rows its tasks SET NULL. Legacy rows without completed_at are kept.
    ponytail: COMPLETED rows with a failed current-attempt task written before begin_resume marked
    them PARTIAL are re-walked each pass; a fixed, pre-deploy set."""
    async with factory.begin() as session:
        return (await session.execute(text("""
            DELETE FROM copy_workflows WHERE id = ANY(ARRAY(
                SELECT w.id FROM copy_workflows w
                 WHERE w.state='COMPLETED' AND NOT w.parent_settle_pending
                   AND w.completed_at < now()-make_interval(days=>:days)
                   AND NOT EXISTS (SELECT 1 FROM copy_work_tasks t WHERE t.workflow_id=w.id
                                    AND t.capture_attempt=w.capture_attempt AND t.state<>'COMPLETED')
                   AND (SELECT s.status FROM snapshots s WHERE s.id=w.target_snapshot_id
                         FOR KEY SHARE SKIP LOCKED)<>'IN_PROGRESS'
                 ORDER BY w.completed_at LIMIT :batch FOR UPDATE SKIP LOCKED))"""),
            {'days': days, 'batch': batch})).rowcount


async def fail_unsealed_copy(session, *, lease_token, snapshot_id=None, partition_id=None):
    """Fail the never-sealed drain a failed capture owns, so its leaf can settle FAILED.

    Otherwise the pending-copy guard holds the leaf IN_PROGRESS (and its job RUNNING)
    while the owner's heartbeat lives. Only a DRAINING workflow at the caller's own leaf
    generation: a sealed one owns its settlement, a replacement owner's has a newer token."""
    if lease_token is None or not copy_work_guards_enabled(): return 0
    leaf_key=('partition:'+str(partition_id)) if partition_id else ('snapshot:'+str(snapshot_id))
    workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.leaf_key==leaf_key,CopyWorkflow.state=='DRAINING'))
    if workflow is None: return 0
    job,snapshot,partition=await _lock_parents(session,workflow)
    workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==workflow.id)
        .with_for_update().execution_options(populate_existing=True))
    leaf=partition or snapshot
    if workflow.state!='DRAINING' or leaf is None or not leaf.lease_token==workflow.parent_lease_token==lease_token:
        return 0
    return await cancel_copy_work(session, workflow_id=workflow.id, reason='capture_failed', terminal_state='FAILED')


async def cancel_copy_work(session, *, snapshot_id=None, job_id=None, workflow_id=None, reason='cancelled', terminal_state='CANCELLED'):
    from shared.provider_work import guards_enabled, cancel_provider_work
    provider_count = 0
    if guards_enabled() and (snapshot_id is not None or job_id is not None):
        provider_count = await cancel_provider_work(session, snapshot_id=snapshot_id, job_id=job_id, reason=reason)
    if not copy_work_guards_enabled(): return provider_count
    filters=[CopyWorkflow.state.in_(ACTIVE_WORKFLOWS) | CopyWorkflow.parent_settle_pending]
    if snapshot_id is not None: filters.append(CopyWorkflow.target_snapshot_id==_uuid(snapshot_id))
    if job_id is not None: filters.append(CopyWorkflow.job_id==_uuid(job_id))
    if workflow_id is not None: filters.append(CopyWorkflow.id==_uuid(workflow_id))
    if snapshot_id is None and job_id is None and workflow_id is None: raise ValueError('copy cancellation needs parent scope')
    if terminal_state not in ('CANCELLED','FAILED'): raise ValueError('invalid copy abort state')
    workflows=list((await session.scalars(select(CopyWorkflow).where(*filters).order_by(CopyWorkflow.job_id,CopyWorkflow.target_snapshot_id,CopyWorkflow.id))).all())
    for initial in workflows:
        job,snapshot,partition=await _lock_parents(session,initial)
        workflow=await session.scalar(select(CopyWorkflow).where(CopyWorkflow.id==initial.id).with_for_update())
        tasks=list((await session.scalars(select(CopyWorkTask).where(CopyWorkTask.workflow_id==workflow.id).order_by(CopyWorkTask.id).with_for_update())).all())
        for task in tasks:
            if task.state not in TERMINAL_TASKS:
                task.state='CANCELLED';task.error={'code':'copy_cancelled','reason':str(reason)[:80]}
                task.generation+=1;task.lease_owner_id=None;task.lease_expires_at=None
        workflow.state=terminal_state;workflow.parent_settle_pending=False;workflow.generation+=1;workflow.completed_at=await session.scalar(select(func.clock_timestamp()))
        leaf=partition or snapshot
        if (terminal_state=='FAILED' and snapshot is not None and leaf is not None
            and leaf.lease_token==workflow.parent_lease_token and snapshot.status.value=='IN_PROGRESS'):
            snapshot.extra_data={**(snapshot.extra_data or {}),'copy_required_failed':True,
                'degraded_reason':'required database copy did not complete','copy_phase':'FAILED'}
            if any(task.kind=='CHAT_PRESENTATION' and task.state!='COMPLETED' for task in tasks):
                # As in begin_resume: the plan's only publisher is gone, so the receipt aborts.
                from shared.models import ChatPresentationPlan, ChatPresentationDraft
                plan=await session.get(ChatPresentationPlan, snapshot.id)
                if plan is not None and plan.state!='PUBLISHED':
                    plan.state='ABORTED'
                    await session.execute(delete(ChatPresentationDraft).where(ChatPresentationDraft.snapshot_id==snapshot.id))
        if job is not None:
            job.result={**(job.result or {}),'copy_work_last_failure':{
                'workflow_id':str(workflow.id),'code':'copy_abandoned' if terminal_state=='FAILED' else 'copy_cancelled',
                'task_count':len(tasks)}}
        await session.execute(delete(CopyWorkItem).where(CopyWorkItem.task_id.in_([task.id for task in tasks])))
        await session.execute(delete(CopyWorkInput).where(CopyWorkInput.task_id.in_([task.id for task in tasks])))
    return len(workflows) + provider_count
