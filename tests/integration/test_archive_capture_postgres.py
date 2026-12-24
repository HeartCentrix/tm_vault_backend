"""Archive checkpoints use actual transactions in a unique disposable schema."""
from dataclasses import replace
import pytest
from sqlalchemy import select, text, update
from test_chat_catalogue_postgres import store
from shared import models
from shared.archive_capture import ArchiveCapture, ArchiveFence, ArchiveConflict

pytestmark = pytest.mark.integration
BASE = 'https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:Primary/folders'


async def capture(store):
    scope = await store.new_scope()
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, scope.snapshot_id)
    fence = ArchiveFence(snap.id, snap.job_id, store.resource, store.tenant, 0, 0)
    ledger = ArchiveCapture(store.factory, fence)
    await ledger.begin(BASE, 'visibility-one')
    return ledger


async def test_page_commit_replay_and_resume_cursor_are_atomic(store):
    ledger = await capture(store)
    scope = await ledger.claim_scope()
    page = {'value': [{'id': 'f', 'displayName': 'Inbox', 'childFolderCount': 0}], '@odata.nextLink': BASE + '?p=2'}
    await ledger.page(scope, page, BASE)
    await ledger.page(scope, page, BASE)  # replay must not double page receipt
    await ledger.recover()
    resumed = await ledger.claim_scope()
    assert resumed['scope_key'] == scope['scope_key']
    assert resumed['next_url'] == BASE + '?p=2'
    await ledger.page(resumed, {'value': []}, resumed['next_url'])
    items = await ledger.claim_scope()
    assert items['phase'] == 'items'
    await ledger.page(items, {'value': [{'id': 'i', 'changeKey': 'a'}]}, items['next_url'])
    state = await ledger.summary()
    assert state['items_enumerated'] == 1
    assert state['files_failed'] == 1  # no durable content receipt
    assert state['folders_failed'] == 0


async def test_stale_owner_cancel_and_changed_replay_cannot_commit(store):
    ledger = await capture(store)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': []}, BASE)
    with pytest.raises(ArchiveConflict, match='replay'):
        await ledger.page(scope, {'value': [{'id': 'new'}]}, BASE)
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == ledger.fence.snapshot_id).values(lease_token=1))
    with pytest.raises(ArchiveConflict, match='generation'):
        await ledger.recover()
    fresh = ArchiveCapture(store.factory, replace(ledger.fence, snapshot_token=1))
    await fresh.begin(BASE, 'visibility-one')
    async with store.factory.begin() as db:
        await db.execute(update(models.Job).where(models.Job.id == ledger.fence.job_id).values(status=models.JobStatus.CANCELLED))
    with pytest.raises(ArchiveConflict, match='active'):
        await fresh.recover()


async def test_scope_restart_discards_stale_census_and_cycle_is_gap(store):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'childFolderCount': 0}]}, BASE)
    items = await ledger.claim_scope()
    next_url = items['next_url'] + '?p=2'
    await ledger.page(items, {'value': [{'id': 'gone', 'changeKey': 'a'}], '@odata.nextLink': next_url}, items['next_url'])
    await ledger.restart(items)
    items = await ledger.claim_scope()
    await ledger.page(items, {'value': [{'id': 'now', 'changeKey': 'b'}]}, items['next_url'])
    assert (await ledger.summary())['items_enumerated'] == 1
    assert [x['external_id'] for x in await ledger.manifest_batch()] == ['now']


async def test_same_names_and_changed_identity_do_not_heal_gaps(store):
    # Same display names never merge folders, a count gap stays a gap, and one item id seen with two
    # changeKeys is a conflict. The same id and changeKey under two folder facets / mailbox locations
    # (auto-expanding archive, TM: 215,660 items failed) is one item: stored once, not a conflict.
    ledger = await capture(store)
    root = await ledger.claim_scope()
    aux = BASE.replace('MBX:Primary', 'MBX:Aux')
    await ledger.page(root, {'value': [{'id': 'a', 'displayName': 'Same', 'childFolderCount': 2},
        {'id': 'b', 'displayName': 'Same', 'childFolderCount': 0, 'parentMailboxUrl': aux[:-8]}]}, BASE)
    while (scope := await ledger.claim_scope()):
        if scope['phase'] == 'items':
            await ledger.page(scope, {'value': [{'id': 'collision', 'changeKey': scope['folder_id']},
                {'id': 'shared', 'changeKey': 'same'}]}, scope['next_url'])
        else:
            await ledger.page(scope, {'value': []}, scope['next_url'])
    summary = await ledger.summary()
    assert summary['folders_failed'] == 1
    assert summary['items_enumerated'] == 2
    async with store.factory() as db:
        sightings = (await db.execute(text("SELECT DISTINCT location, folder_id FROM archive_item_work WHERE external_id='shared'"))).all()
    assert len(sightings) == 2 and len({s[0] for s in sightings}) == 2
    await ledger.classify(None, force_full=False)
    states = {r['external_id']: (r['state'], r['gap_kind']) for r in await ledger.manifest_batch()}
    assert states == {'collision': ('failed', 'identity_conflict'), 'shared': ('export_pending', None)}
    assert len(await ledger.commit_rows([content_row(store, ledger, iid='shared', ck='same')])) == 1
    assert (await ledger.summary())['items_failed'] == 1  # only the changed-identity item


async def observed_item(ledger, *, iid='i', ck='a', more=()):
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'childFolderCount': 0}]}, BASE)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': [{'id': iid, 'changeKey': ck}, *more]}, scope['next_url'])


def content_row(store, ledger, *, iid='i', ck='a', checksum='hash', path='opaque'):
    from uuid import uuid4
    return dict(id=uuid4(), snapshot_id=ledger.fence.snapshot_id, tenant_id=store.tenant,
        external_id=iid, item_type='ARCHIVE_ITEM', parent_external_id='f', name='Email',
        content_hash=checksum, content_checksum=checksum, content_size=3, blob_path=path,
        backend_id=store.backend, metadata={'changeKey': ck}, backup_version=1)


async def test_receipt_replay_and_conflicting_existing_row_never_count_success(store):
    ledger = await capture(store)
    await observed_item(ledger)
    await ledger.classify(None)
    first = await ledger.commit_rows([content_row(store, ledger)])
    assert len(first) == 1
    assert len(await ledger.commit_rows([content_row(store, ledger)])) == 1
    assert (await ledger.summary())['files_failed'] == 0
    assert await ledger.commit_rows([content_row(store, ledger, checksum='different')]) == []
    assert (await ledger.summary())['files_failed'] == 1


async def test_changed_export_key_and_missing_target_receipt_are_incomplete(store):
    ledger = await capture(store)
    await observed_item(ledger)
    await ledger.classify(None)
    assert await ledger.commit_rows([content_row(store, ledger, ck='changed')]) == []
    assert (await ledger.summary())['files_failed'] == 1


async def test_copy_pins_and_attachments_resolve_only_after_actual_copy(store, monkeypatch):
    from shared import copy_workflow
    from shared.copy_executor import prepare_manifest, copy_manifest_batch
    from shared.archive_capture import archive_final_gate
    from uuid import uuid4
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')
    monkeypatch.setattr(copy_workflow, 'async_session_factory', store.factory)
    prior = await capture(store)
    await observed_item(prior)
    await prior.commit_rows([content_row(store, prior)])
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, prior.fence.snapshot_id)
        snap.status = models.SnapshotStatus.COMPLETED
        snap.item_count = 1
        db.add(models.SnapshotItem(id=uuid4(), snapshot_id=snap.id, tenant_id=store.tenant,
            external_id='attachment', parent_external_id='i', item_type='ARCHIVE_ATTACHMENT', name='file',
            content_hash='att', blob_path='att-path', backend_id=store.backend, content_size=4))
    current = await capture(store)
    await observed_item(current, more=[{'id': 'new', 'changeKey': 'n'}])   # one new item: copy, not reuse
    with copy_workflow.copy_collection(current.fence.snapshot_id, expected_snapshot_token=0, expected_job_token=0) as collection:
        await current.classify(prior.fence.snapshot_id, copy_collection=collection)
        assert (await current.summary())['files_failed'] == 2
        async with store.factory() as db:
            task = await db.scalar(select(models.CopyWorkTask))
            assert (await db.scalar(select(models.CopyWorkItem).where(models.CopyWorkItem.task_id == task.id))).source_snapshot_id == prior.fence.snapshot_id
        await copy_workflow.seal_current_copy({'resume_kind': 'archive', 'archive_capture_generation': str(current.generation)})
    async with store.factory.begin() as db:
        task = await db.get(models.CopyWorkTask, task.id)
        await prepare_manifest(db, task)
        while True:
            outcome = await copy_manifest_batch(db, task, limit=20)
            task.checkpoint = outcome['cursor']
            if outcome['done']:
                break
        task.state = 'COMPLETED'
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, current.fence.snapshot_id)
        result = await archive_final_gate(db, snap, generation=current.generation)
        assert result['files_failed'] == 1   # the new item still awaits its export
        assert result['bytes_total'] == 7
        assert await db.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == snap.id,
            models.SnapshotItem.item_type == 'ARCHIVE_ATTACHMENT'))


async def _completed_prior(store, *, ck='a'):
    from uuid import uuid4
    prior = await capture(store)
    await observed_item(prior, ck=ck)
    await prior.commit_rows([content_row(store, prior, ck=ck)])
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, prior.fence.snapshot_id)
        snap.status, snap.item_count, snap.bytes_total = models.SnapshotStatus.COMPLETED, 1, 7
        db.add(models.SnapshotItem(id=uuid4(), snapshot_id=snap.id, tenant_id=store.tenant,
            external_id='attachment', parent_external_id='i', item_type='ARCHIVE_ATTACHMENT', name='file',
            content_hash='att', blob_path='att-path', backend_id=store.backend, content_size=4))
    return prior


async def test_unchanged_archive_points_at_its_prior_instead_of_copying(store):
    """Every incremental copied the whole archive forward (ARCHIVE_CARRY), even unchanged: TM's largest
    is 1.1 M items. A complete census whose every item is unchanged and one-to-one with the prior
    points at it; every item is stored through the pointer and nothing counts as new."""
    from shared.archive_capture import archive_final_gate
    prior = await _completed_prior(store)
    current = await capture(store)
    await observed_item(current)
    await current.classify(prior.fence.snapshot_id)
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, current.fence.snapshot_id)
        result = await archive_final_gate(db, snap, generation=current.generation)
        assert (snap.reuse_of_snapshot_id, snap.reuse_chain_root_id) == (prior.fence.snapshot_id,) * 2
        own = await db.scalar(select(models.SnapshotItem.id).where(models.SnapshotItem.snapshot_id == snap.id))
        tasks = await db.scalar(select(models.CopyWorkTask.id))
    assert own is None and tasks is None
    assert (result['files_succeeded'], result['files_failed'], result['new_item_count'], result['bytes_total']) == (1, 0, 0, 7)


async def test_changed_archive_item_is_not_reused(store):
    prior = await _completed_prior(store)
    current = await capture(store)
    await observed_item(current, ck='changed')
    await current.classify(prior.fence.snapshot_id)
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, current.fence.snapshot_id)).reuse_of_snapshot_id is None


async def test_repaired_children_invalidate_old_subtree_observations(store):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'parent', 'childFolderCount': 2}]}, BASE)
    parent_items = await ledger.claim_scope()
    await ledger.page(parent_items, {'value': []}, parent_items['next_url'])
    children = await ledger.claim_scope()
    await ledger.page(children, {'value': [{'id': 'child', 'childFolderCount': 0}]}, children['next_url'])
    child_items = await ledger.claim_scope()
    await ledger.page(child_items, {'value': [{'id': 'stale', 'changeKey': 'old'}]}, child_items['next_url'])
    assert (await ledger.summary())['items_enumerated'] == 1
    await ledger.restart(children)
    children = await ledger.claim_scope()
    await ledger.page(children, {'value': []}, children['next_url'])
    assert (await ledger.summary())['items_enumerated'] == 0


async def test_cyclic_page_cursor_rolls_back_descriptors(store):
    from shared.archive_capture import ArchivePageError
    ledger = await capture(store)
    root = await ledger.claim_scope()
    with pytest.raises(ArchivePageError, match='cycle'):
        await ledger.page(root, {'value': [{'id': 'f'}], '@odata.nextLink': BASE}, BASE)
    assert (await ledger.summary())['scopes_planned'] == 1
    assert not await ledger.manifest_batch()


async def test_migration_creates_additive_tables_and_refuses_unsafe_downgrade(store):
    import importlib.util
    from pathlib import Path
    from sqlalchemy import text
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    path = Path(__file__).resolve().parents[2] / 'alembic/versions/0016_archive_capture.py'
    spec = importlib.util.spec_from_file_location('archive_migration_test', path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    def apply(conn):
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            migration.upgrade()
            with pytest.raises(RuntimeError, match='forward migration'):
                migration.downgrade()
    async with store.engine.begin() as conn:
        await conn.run_sync(models.ArchiveItemWork.__table__.drop)
        await conn.run_sync(models.ArchiveFolderWork.__table__.drop)
        await conn.run_sync(apply)
        assert await conn.scalar(text("SELECT to_regclass('archive_item_work') IS NOT NULL"))


async def test_page_context_and_explicit_hint_keep_opaque_case_and_exact_scope(store):
    from shared.archive_capture import canonical_base, ArchivePageError
    ledger = await capture(store)
    root = await ledger.claim_scope()
    aux = BASE.replace('MBX:Primary', 'MBX:CaseSensitive')
    context = 'https://graph.microsoft.com/beta/$metadata#admin/Exchange/Mailboxes/MBX:CaseSensitive/folders'
    await ledger.page(root, {'value': [{'id': 'F', 'childFolderCount': 0, 'parentMailboxUrl': aux[:-8]}], '@odata.context': context}, BASE)
    async with store.factory() as db:
        item_scope = await db.scalar(select(models.ArchiveFolderWork).where(models.ArchiveFolderWork.phase == 'items'))
        assert item_scope.base_url == aux
        assert item_scope.folder_id == 'F'
    assert canonical_base(aux) != canonical_base(aux.replace('CaseSensitive', 'casesensitive'))
    for unsafe in ('https://evil.invalid/beta/admin/exchange/mailboxes/X/folders',
                   'https://graph.microsoft.com/beta/users/X/folders'):
        with pytest.raises(ArchivePageError):
            canonical_base(unsafe)


async def test_invalid_shape_rolls_back_page_and_location_cap_is_explicit(store):
    from shared.archive_capture import ArchivePageError
    ledger = await capture(store)
    ledger.max_locations = 8        # ARCHIVE_MAX_LOCATIONS; no cap by default
    scope = await ledger.claim_scope()
    with pytest.raises(ArchivePageError):
        await ledger.page(scope, {'value': [{'id': 'good'}, {}]}, BASE)
    assert (await ledger.summary())['scopes_planned'] == 1
    for i in range(10):
        await ledger.add_location(BASE.replace('Primary', f'Aux{i}'))
    async with store.factory() as db:
        over = list((await db.scalars(select(models.ArchiveFolderWork).where(models.ArchiveFolderWork.gap_kind == 'location_cap'))).all())
        assert len(over) == 3


@pytest.mark.slow
async def test_lazy_large_archive_census_has_bounded_descriptor_pages(store):
    import os
    import resource
    import time
    count = int(os.environ.get('ARCHIVE_SCALE_ROWS', '0'))
    if not count:
        pytest.skip('explicit ARCHIVE_SCALE_ROWS controls the large disposable census')
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'childFolderCount': 0}]}, BASE)
    scope = await ledger.claim_scope()
    started = time.monotonic()
    pages = 0
    for start in range(0, count, 1000):
        request = scope['next_url'] if start == 0 else scope['next_url'] + f'?page={start}'
        page = {'value': [{'id': f'i-{i:09}', 'changeKey': 'stable', 'size': 3}
            for i in range(start, min(start + 1000, count))]}
        if start + 1000 < count:
            page['@odata.nextLink'] = scope['next_url'] + f'?page={start + 1000}'
        await ledger.page(scope, page, request)
        pages += 1
        del page
    summary = await ledger.summary()
    assert summary['items_enumerated'] == count and summary['folders_failed'] == 0
    assert summary['files_failed'] == count  # Enumeration is not content capture.
    assert len(await ledger.manifest_batch(limit=20)) == min(20, count)
    print({'archive_scale_rows': count, 'pages': pages, 'max_page_descriptors': 1000,
        'rss_peak_bytes': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        'elapsed_seconds': round(time.monotonic() - started, 2)})


async def _short_children(store, name, declared, listed):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f1', 'displayName': name, 'childFolderCount': declared}]}, BASE)
    items = await ledger.claim_scope()
    await ledger.page(items, {'value': []}, items['next_url'])
    children = await ledger.claim_scope()
    await ledger.page(children, {'value': [{'id': f'c{i}', 'childFolderCount': 0} for i in range(listed)]},
                      children['next_url'])
    return ledger


async def _children_row(store):
    async with store.factory() as db:
        return await db.scalar(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.phase == 'children', models.ArchiveFolderWork.folder_id == 'f1'))


def _graph(hidden_children):
    calls = []
    async def read_folder(url, params=None, **_):
        calls.append(url)
        if 'includeHiddenFolders=true' in url:
            return {'value': [{'id': f'h{i}'} for i in range(hidden_children)]}
        return {'id': 'f1', 'childFolderCount': 7}
    return read_folder, calls


async def test_hidden_system_folder_counts_alone_cannot_prove_content_coverage(store):
    # Live 2026-11-06: Contacts declares 7 child folders, plain childFolders returns 0,
    # includeHiddenFolders=true returns all 7 (Recipient Cache, GAL Contacts, ...).
    ledger = await _short_children(store, 'Contacts', 7, 0)
    assert (await _children_row(store)).gap_kind == 'count_shortfall'
    read_folder, calls = _graph(7)
    await ledger.repair(read_folder=read_folder)
    row = await _children_row(store)
    assert row.state != "complete"
    # Feed the repair through the normal durable walker. Every visible child
    # needs its own item scope, even if it was hidden in the first listing.
    scope = await ledger.claim_scope()
    assert scope["phase"] == "children"
    children = [{"id": f"h{i}", "childFolderCount": 0, "isHidden": True} for i in range(7)]
    await ledger.page(scope, {"value": children}, scope["next_url"])
    observed = set()
    for _ in range(7):
        item_scope = await ledger.claim_scope()
        assert item_scope["phase"] == "items"
        observed.add(item_scope["folder_id"])
        await ledger.page(item_scope, {"value": []}, item_scope["next_url"])
    assert observed == {c["id"] for c in children}


async def test_conversation_history_name_alone_never_waives_a_missing_child(store):
    # Live 2026-11-06: Conversation History declares 1 child; v1.0 and beta, with or without
    # includeHiddenFolders, return none (Teams' system folder).
    ledger = await _short_children(store, 'Conversation History', 1, 0)
    await ledger.repair(read_folder=_graph(0)[0])
    row = await _children_row(store)
    assert row.state != "complete" and "unlisted_system_children" not in (row.evidence or {})


async def test_child_folders_missing_even_with_hidden_ones_stay_a_gap(store):
    ledger = await _short_children(store, 'Projects', 5, 3)
    await ledger.repair(read_folder=_graph(3)[0])
    row = await _children_row(store)
    assert row.state != 'complete' and 'hidden_children' not in (row.evidence or {})


async def _with_reuse_rule(store):
    import re
    from pathlib import Path
    source = (Path(__file__).parents[2] / "shared" / "database.py").read_text()
    function = re.search(r'"""(CREATE OR REPLACE FUNCTION validate_snapshot_reuse_target\(\).*?)"""', source, re.S).group(1)
    async with store.factory.begin() as db:
        await db.execute(text(function))
        await db.execute(text("DROP TRIGGER IF EXISTS snapshots_reuse_validate ON snapshots"))
        await db.execute(text("CREATE TRIGGER snapshots_reuse_validate BEFORE INSERT OR UPDATE OF reuse_of_snapshot_id, "
                              "reuse_chain_root_id ON snapshots FOR EACH ROW EXECUTE FUNCTION validate_snapshot_reuse_target()"))


async def _walk_with_failed_folder(ledger, *, failing='bad', ck='a'):
    """One readable folder holding item 'i' and one folder whose item listing fails like TM's
    Microsoft HTTP 500 folders."""
    from shared.provider_read import ProviderReadError
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'displayName': 'Inbox', 'childFolderCount': 0},
                                      {'id': failing, 'displayName': failing, 'childFolderCount': 0}]}, BASE)
    while (scope := await ledger.claim_scope()) is not None:
        if scope['folder_id'] == failing:
            await ledger.fail_scope(scope, ProviderReadError('items_page', status=500))
        else:
            await ledger.page(scope, {'value': [{'id': 'i', 'changeKey': ck}]}, scope['next_url'])


async def _partial_prior(store, *, failing='bad'):
    prior = await capture(store)
    await _walk_with_failed_folder(prior, failing=failing)
    await prior.classify(None)
    await prior.commit_rows([content_row(store, prior)])
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, prior.fence.snapshot_id)
        snap.status, snap.item_count, snap.bytes_total = models.SnapshotStatus.PARTIAL, 1, 3
    return prior


async def test_archive_with_the_same_microsoft_failures_points_at_its_partial_prior(store):
    """TM's archive is PARTIAL every run (the same 4 folders return Microsoft HTTP 500), so the pointer
    never fired and ~857k rows were copied daily. Same failed folders + unchanged items: point at the
    PARTIAL prior (marker names it), keep the same gap, and copy nothing."""
    from shared.archive_capture import archive_final_gate
    await _with_reuse_rule(store)
    prior = await _partial_prior(store)
    current = await capture(store)
    await _walk_with_failed_folder(current)
    await current.classify(prior.fence.snapshot_id)
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, current.fence.snapshot_id)
        assert (snap.reuse_of_snapshot_id, snap.reuse_chain_root_id) == (prior.fence.snapshot_id,) * 2
        assert snap.extra_data['archive_reused_partial_prior'] == str(prior.fence.snapshot_id)
        result = await archive_final_gate(db, snap, generation=current.generation)
        tasks = await db.scalar(select(models.CopyWorkTask.id))
    assert tasks is None   # nothing copied
    # Unchanged item stored through the pointer; the same folder gap stays visible (PARTIAL).
    assert (result['files_succeeded'], result['items_failed'], result['folders_failed'], result['new_item_count']) == (1, 0, 1, 0)


async def test_archive_with_different_failures_is_copied_not_reused(store):
    await _with_reuse_rule(store)
    prior = await _partial_prior(store, failing='bad')
    current = await capture(store)
    await _walk_with_failed_folder(current, failing='other')
    await current.classify(prior.fence.snapshot_id)
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, current.fence.snapshot_id)).reuse_of_snapshot_id is None


async def test_reuse_rule_rejects_a_partial_target_without_the_archive_marker(store):
    from shared.snapshot_reuse import point_at
    await _with_reuse_rule(store)
    prior = await _partial_prior(store)
    current = await capture(store)
    with pytest.raises(Exception, match='must be COMPLETED'):
        async with store.factory.begin() as db:
            await point_at(db, target_snapshot_id=current.fence.snapshot_id,
                           prior_snapshot_id=prior.fence.snapshot_id, marker='mail_reused_prior')


async def _settle(store, ledger, status, *, hours_ago=48):
    from datetime import datetime, timedelta
    old = datetime.utcnow() - timedelta(hours=hours_ago)
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == ledger.fence.snapshot_id)
            .values(status=status, created_at=old, completed_at=old if status != models.SnapshotStatus.IN_PROGRESS else None))
    return ledger


async def _census_runs(store):
    async with store.factory() as db:
        return set((await db.scalars(text('SELECT snapshot_id FROM archive_item_work UNION '
                                          'SELECT snapshot_id FROM archive_folder_work'))).all())


async def _prune_all(store, *, batch=5000):
    from shared import archive_capture
    counts = []
    while (deleted := await archive_capture.prune_settled_census(store.factory, hours=24, batch=batch)):
        counts.append(deleted)
    return counts


async def test_settled_archive_census_is_pruned_to_in_flight_runs(store, monkeypatch):
    """archive_item_work held one row per item per run forever (~2.5M rows/day at TM). Once a run's
    snapshot is terminal past the floor and has no pending copy, its census goes, in bounded batches;
    in-flight, resumable, recent and copy-waiting runs keep theirs. FAILED covers cancelled."""
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')    # production default; the suite runs legacy paths
    S = models.SnapshotStatus
    more = [{'id': f'x{n}', 'changeKey': 'a'} for n in range(4)]
    settled = []
    for status in (S.COMPLETED, S.PARTIAL, S.FAILED, S.PENDING_DELETION):
        ledger = await capture(store)
        await observed_item(ledger, more=more)
        settled.append(await _settle(store, ledger, status))
    kept = []
    for status, hours_ago in ((S.IN_PROGRESS, 48), (S.COMPLETED, 1)):   # resumable however old; inside the floor
        ledger = await capture(store)
        await observed_item(ledger, more=more)
        kept.append(await _settle(store, ledger, status, hours_ago=hours_ago))
    waiting = await capture(store)
    await observed_item(waiting, more=more)
    await _settle(store, waiting, S.PARTIAL)
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, waiting.fence.snapshot_id)
        db.add(models.CopyWorkflow(tenant_id=store.tenant, resource_id=store.resource, job_id=snap.job_id,
            target_snapshot_id=snap.id, leaf_key=f'snapshot:{snap.id}', state='WAITING'))
    kept.append(waiting)
    before = await _census_runs(store)
    assert {l.fence.snapshot_id for l in settled} <= before

    assert await _prune_all(store, batch=2)
    assert await _census_runs(store) == {l.fence.snapshot_id for l in kept}
    assert await _prune_all(store) == []                     # idempotent


@pytest.mark.parametrize('failing, reused', [('bad', True), ('other', False)])
async def test_partial_prior_reuse_is_decided_the_same_after_its_census_is_pruned(store, failing, reused):
    """The one cross-run census read: _point_at_prior compares this run's failed folders with its
    PARTIAL prior's. Pruning the prior must neither lose TM's daily pointer nor fake a match."""
    await _with_reuse_rule(store)
    prior = await _settle(store, await _partial_prior(store), models.SnapshotStatus.PARTIAL)
    await _prune_all(store, batch=1)
    assert prior.fence.snapshot_id not in await _census_runs(store)
    current = await capture(store)
    await _walk_with_failed_folder(current, failing=failing)
    await current.classify(prior.fence.snapshot_id)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, current.fence.snapshot_id)
    assert (snap.reuse_of_snapshot_id == prior.fence.snapshot_id) is reused


async def test_census_prune_survives_a_nul_escape_in_extra_data(store):
    """snapshots.extra_data is json: ->/->> and ::jsonb reject a \\u0000 escape. The walk takes the
    lowest settled run first, so one such run used to block pruning for every later run forever."""
    import json
    runs = [await _settle(store, await _partial_prior(store), models.SnapshotStatus.PARTIAL) for _ in range(2)]
    async with store.factory.begin() as db:
        for ledger in runs:
            extra = (await db.get(models.Snapshot, ledger.fence.snapshot_id)).extra_data
            await db.execute(text('UPDATE snapshots SET extra_data = CAST(:x AS json) WHERE id=:sid'),
                             {'x': json.dumps({**extra, 'note': 'a\x00b'}), 'sid': ledger.fence.snapshot_id})
    await _prune_all(store, batch=1)
    assert not {l.fence.snapshot_id for l in runs} & await _census_runs(store)
    async with store.factory() as db:
        for ledger in runs:
            assert (await db.get(models.Snapshot, ledger.fence.snapshot_id)).extra_data['archive_capture']['failed_folders']


async def test_census_prune_skips_a_failing_run_instead_of_stalling(store, monkeypatch):
    """A run that errors this tick is skipped (bounded), not retried ahead of every later run."""
    from shared import archive_capture
    runs = sorted([await _settle(store, await _partial_prior(store), models.SnapshotStatus.PARTIAL) for _ in range(2)],
                  key=lambda l: str(l.fence.snapshot_id))
    real = ArchiveCapture._failed_folders

    async def failing(db, sid, generation):
        if sid == runs[0].fence.snapshot_id:
            raise RuntimeError('boom')
        return await real(db, sid, generation)
    monkeypatch.setattr(archive_capture.ArchiveCapture, '_failed_folders', staticmethod(failing))
    await _prune_all(store, batch=1)
    assert await _census_runs(store) & {l.fence.snapshot_id for l in runs} == {runs[0].fence.snapshot_id}


async def test_census_prune_skips_persist_across_ticks(store, monkeypatch):
    """Eleven always-failing runs ahead of a good one: with the scheduler's skip set kept across
    ticks the good run is pruned on the next tick; the failing ones are retried after a full pass."""
    from shared import archive_capture
    runs = sorted([await _settle(store, await _partial_prior(store), models.SnapshotStatus.PARTIAL) for _ in range(12)],
                  key=lambda l: str(l.fence.snapshot_id))
    bad = {l.fence.snapshot_id for l in runs[:11]}
    real = ArchiveCapture._failed_folders

    async def failing(db, sid, generation):
        if sid in bad:
            raise RuntimeError('boom')
        return await real(db, sid, generation)
    monkeypatch.setattr(archive_capture.ArchiveCapture, '_failed_folders', staticmethod(failing))
    skip = set()

    async def tick():
        while await archive_capture.prune_settled_census(store.factory, hours=24, batch=1, skip=skip):
            pass
    for _ in range(2):
        await tick()
    assert await _census_runs(store) & {l.fence.snapshot_id for l in runs} == bad
    monkeypatch.setattr(archive_capture.ArchiveCapture, '_failed_folders', staticmethod(real))
    for _ in range(3):
        await tick()
    assert not await _census_runs(store) & bad


async def test_census_prune_reads_only_the_settled_run_not_the_table(store):
    """Plans, not timings: the walk and each batch go through snapshot_id-led indexes, so a batch
    costs the same with 4x more census in the table (other runs' rows are never read)."""
    import json
    from uuid import UUID
    from shared import archive_capture
    settled = await _settle(store, await capture(store), models.SnapshotStatus.COMPLETED)
    others = [await capture(store) for _ in range(20)]            # in flight: kept, never read

    async def folders(db, runs, first, last):
        await db.execute(text('''INSERT INTO archive_folder_work (snapshot_id, capture_generation, scope_key, phase,
                base_url, folder_id, display_path, state, scope_generation, page_ordinal, observed_count, terminal_page,
                logical_attempts, restart_count, error_count, evidence)
            SELECT r.sid, r.gen, 'receipt-' || n, 'receipt', 'loc', 'f', '', 'complete', 1, n, 0, true, 0, 0, 0, '{}'
            FROM unnest(CAST(:sids AS uuid[]), CAST(:gens AS uuid[])) r(sid, gen),
                 generate_series(CAST(:first AS int), CAST(:last AS int)) n'''),
            {'sids': [l.fence.snapshot_id for l in runs], 'gens': [l.generation for l in runs], 'first': first, 'last': last})

    async def grow(first, last):
        async with store.factory.begin() as db:
            await db.execute(text('''INSERT INTO archive_item_work (snapshot_id, capture_generation, scope_key,
                    scope_generation, external_id, location, folder_id, display_path, page_ordinal, state, receipt)
                SELECT r.sid, r.gen, 'k', 1, 'item-' || lpad(n::text, 6, '0'), 'loc', 'f', '/Inbox', 1, 'stored', '{}'
                FROM unnest(CAST(:sids AS uuid[]), CAST(:gens AS uuid[])) r(sid, gen), generate_series(CAST(:first AS int), CAST(:last AS int)) n'''),
                {'sids': [l.fence.snapshot_id for l in others], 'gens': [l.generation for l in others], 'first': first, 'last': last})
            await folders(db, others, first // 5 + 1, last // 5)   # page receipts, ~1 per 5 items
            for table in ('archive_item_work', 'archive_folder_work', 'snapshots'):
                await db.execute(text('ANALYZE ' + table))

    async def plan(sql, params):
        async with store.factory() as db, db.begin():
            out = (await db.execute(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql), params)).scalar()
            await db.rollback()
        out = out if isinstance(out, list) else json.loads(out)
        nodes, stack = [], [out[0]['Plan']]
        while stack:
            node = stack.pop()
            nodes.append(node)
            stack.extend(node.get('Plans', []))
        assert not [n for n in nodes if n['Node Type'] == 'Seq Scan' and n['Relation Name'].startswith('archive_')], nodes
        return out[0]['Plan']['Shared Hit Blocks'] + out[0]['Plan'].get('Shared Read Blocks', 0)

    async with store.factory.begin() as db:
        await db.execute(text('''INSERT INTO archive_item_work (snapshot_id, capture_generation, scope_key,
                scope_generation, external_id, location, folder_id, display_path, page_ordinal, state, receipt)
            SELECT :sid, :gen, 'k', 1, 'item-' || lpad(n::text, 6, '0'), 'loc', 'f', '/Inbox', 1, 'stored', '{}'
            FROM generate_series(1, 2000) n'''), {'sid': settled.fence.snapshot_id, 'gen': settled.generation})
        await folders(db, [settled], 1, 400)
    statements = ((archive_capture._SETTLED_RUN.format(settled=archive_capture._SETTLED.format(pending='TRUE')), {'hours': 24, 'skip': []}),
                  (archive_capture._DELETE_ITEMS, {'sid': settled.fence.snapshot_id, 'batch': 500,
                                                   'gen': settled.generation, 'after': 'item-001000'}),
                  (archive_capture._DELETE_FOLDERS, {'sid': settled.fence.snapshot_id, 'batch': 500}))
    await grow(1, 1000)
    small = [await plan(sql, params) for sql, params in statements]
    await grow(1001, 4000)                                           # 4x the other runs' census
    large = [await plan(sql, params) for sql, params in statements]
    assert all(b <= a * 1.2 + 10 for a, b in zip(small, large)), (small, large)
    async with store.factory.begin() as db:                          # batch-bounded
        assert (await db.execute(text(archive_capture._DELETE_ITEMS), {'sid': settled.fence.snapshot_id,
            'batch': 500, 'gen': UUID(int=0), 'after': ''})).one()[2] == 500


async def test_reuse_marks_items_with_a_hash_join_whatever_the_statistics(store):
    """fresh-1 2026-12-05: this run's archive_item_work rows postdated the last ANALYZE, so the planner
    nested-looped the prior's 116k items for each of 137k rows (47 min at full CPU, holding the job row
    and stalling other users' turns). The reuse UPDATE runs with nested loops off, and only it."""
    from sqlalchemy import event
    await _with_reuse_rule(store)
    prior = await _partial_prior(store)
    current = await capture(store)
    await _walk_with_failed_folder(current)
    seen = []
    def record(conn, cursor, statement, params, context, executemany):
        if 'enable_nestloop' in statement or "'kind','reuse'" in statement:
            seen.append(statement.split()[0] + (' off' if 'off' in statement else ' on' if 'enable_nestloop' in statement else ''))
    engine = store.factory.kw['bind'].sync_engine
    event.listen(engine, 'before_cursor_execute', record)
    try:
        await current.classify(prior.fence.snapshot_id)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert seen == ['SET off', 'UPDATE', 'SET on']


async def test_microsoft_folder_key_next_link_pages_a_large_folder(store):
    # TM 2026-12-09: every archive folder over one 1,000-item page failed enumeration_failed with
    # observed_count 0. Microsoft's items nextLink keys the folder as folders('<id>'), per
    # learn.microsoft.com mailboxfolder-list-items; the cursor check only accepted folders/<id>.
    from shared.archive_capture import ArchivePageError
    fid = 'NJWt2LeVEAAAIBDAAAAA=='
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': fid, 'displayName': 'Big', 'childFolderCount': 0,
                                        'totalItemCount': 2}]}, BASE)
    items = await ledger.claim_scope()
    # Live shape (dev tenant, 2026-12-09): Microsoft capitalises Exchange/Mailboxes in the nextLink.
    nxt = (BASE.replace('admin/exchange/mailboxes', 'admin/Exchange/Mailboxes')
           + f"('{fid}')/items?%24select=id%2cchangeKey%2csize%2ctype&%24top=1000&%24skip=1000")
    await ledger.page(items, {'value': [{'id': 'EDSVrdi3lRAAE9J-20AAA=', 'changeKey': 'a'}],
                              '@odata.nextLink': nxt}, items['next_url'])
    await ledger.page(items, {'value': [{'id': 'EDSVrdi3lRAAE9J-2zAAA=', 'changeKey': 'b'}]}, nxt)
    state = await ledger.summary()
    assert state['items_enumerated'] == 2
    assert state['folders_failed'] == 0
    for other in (BASE + "('other')/items?%24skip=1000", BASE + f"('{fid}')/childFolders?%24skip=1000",
                  BASE.replace('MBX:Primary', 'MBX:Elsewhere') + f"('{fid}')/items?%24skip=1000"):
        with pytest.raises(ArchivePageError, match='changed scope'):
            from shared.archive_capture import validate_cursor
            validate_cursor(other, BASE, 'items', fid)
    validate_cursor(BASE + f"(%27{fid}%27)/items?%24skip=1000", BASE, 'items', fid)
    validate_cursor(BASE.replace('admin/exchange/mailboxes', 'admin/Exchange/Mailboxes') + '?%24skip=200', BASE, 'root', None)
    with pytest.raises(ArchivePageError, match='changed scope'):  # ids keep their case
        validate_cursor(BASE + f"('{fid.lower()}')/items?%24skip=1000", BASE, 'items', fid)


async def test_failed_folder_keeps_the_error_message_and_logs_it(store, caplog):
    from shared.archive_capture import ArchivePageError
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'displayName': 'Inbox', 'childFolderCount': 0}]}, BASE)
    items = await ledger.claim_scope()
    with caplog.at_level('WARNING'):
        await ledger.fail_scope(items, ArchivePageError('archive continuation changed scope'))
    async with store.factory() as db:
        row = await db.get(models.ArchiveFolderWork, (ledger.fence.snapshot_id, ledger.generation, items['scope_key']))
    assert row.gap_kind == 'enumeration_failed'
    assert row.evidence['error']['message'] == 'archive continuation changed scope'
    assert 'archive continuation changed scope' in caplog.text


async def test_copy_check_cannot_skip_sightings_across_page_boundary(store):
    """A duplicate external ID can cross the old 128-row keyset boundary."""
    ledger = await capture(store)
    await observed_item(ledger)
    await ledger.classify(None)
    await ledger.commit_rows([content_row(store, ledger)])
    async with store.factory.begin() as db:
        await db.execute(text("""
            INSERT INTO archive_item_work(snapshot_id,capture_generation,scope_key,
                scope_generation,external_id,location,folder_id,display_path,page_ordinal,
                state,receipt_item_id,receipt)
            SELECT snapshot_id,capture_generation,'s'||g,scope_generation,external_id,
                location,folder_id,display_path,page_ordinal,'stored',receipt_item_id,
                json_build_object('kind','copy','attachments',json_build_object('count',1))
            FROM archive_item_work CROSS JOIN generate_series(1,129) g
            WHERE snapshot_id=:sid AND external_id='i'
        """), ledger.params())
        await ledger.resolve_copies(db)
        assert await db.scalar(text("""
            SELECT count(*) FROM archive_item_work WHERE snapshot_id=:sid
            AND gap_kind='attachment_receipt_conflict'
        """), ledger.params()) == 129


async def test_pre_export_census_does_not_open_the_recovery_inventory(store):
    from sqlalchemy import event
    ledger = await capture(store)
    await observed_item(ledger)
    statements = []

    def record(conn, cursor, sql, *args):
        statements.append(sql)

    event.listen(store.engine.sync_engine, "before_cursor_execute", record)
    try:
        before = await ledger.summary(census_only=True)
    finally:
        event.remove(store.engine.sync_engine, "before_cursor_execute", record)
    assert before['items_enumerated'] == 1 and before['folders_failed'] == 0
    assert 'files_succeeded' not in before and 'files_failed' not in before
    assert not any('snapshot_items_effective' in sql for sql in statements)
    async with store.factory.begin() as db:
        for mode in ('on', 'off'):
            await db.execute(text(f"SET LOCAL enable_nestloop={mode}"))
            assert (await ledger.summary(db))['files_failed'] == 1
            assert await db.scalar(text('SHOW enable_nestloop')) == mode


async def test_one_missing_hash_cannot_be_hidden_by_another_sighting(store):
    """SQL bool_and ignores NULL unless each sighting explicitly fails closed."""
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': name, 'childFolderCount': 0} for name in ('a', 'b')]}, BASE)
    while (scope := await ledger.claim_scope()):
        await ledger.page(scope, {'value': [{'id': 'i', 'changeKey': 'a'}]}, scope['next_url'])
    await ledger.classify(None)
    await ledger.commit_rows([content_row(store, ledger)])
    assert (await ledger.summary())['files_succeeded'] == 1
    async with store.factory.begin() as db:
        changed = await db.execute(text("""
            UPDATE archive_item_work SET receipt=(receipt::jsonb - 'hash')::json
            WHERE snapshot_id=:sid AND capture_generation=:gen AND folder_id='b'
        """), ledger.params())
        assert changed.rowcount == 1
        counts = await ledger.summary(db)
        assert counts['items_enumerated'] == counts['items_failed'] == 1
        assert counts['files_succeeded'] == 0


@pytest.mark.parametrize("key", ["", "  ", "\t"])
async def test_blank_change_key_never_proves_unchanged(store, key):
    prior = await _completed_prior(store, ck=key)
    current = await capture(store)
    await observed_item(current, ck=key)
    await current.classify(prior.fence.snapshot_id)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, current.fence.snapshot_id)
        assert snap.reuse_of_snapshot_id is None
        assert await db.scalar(text(
            "SELECT state FROM archive_item_work WHERE snapshot_id=:sid AND external_id='i'"
        ), {"sid": snap.id}) == 'export_pending'


async def test_classify_large_changed_archive_retains_exactly_new_and_changed_ids(store):
    """Exercise real prior lookup across page boundaries, including a restart."""
    import os
    import time
    from sqlalchemy import event

    count = int(os.environ.get('ARCHIVE_CLASSIFY_ROWS', '2051'))
    assert count > 2048
    prior = await _completed_prior(store)
    async with store.factory.begin() as db:
        await db.execute(text("""
            INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id,
                item_type, name, content_hash, content_checksum, content_size, blob_path, metadata,
                backend_id, is_deleted, created_at)
            SELECT gen_random_uuid(), :prior, :tenant, 'i-' || lpad(n::text, 9, '0'), 'f',
                'ARCHIVE_ITEM', 'Mail', 'hash', 'hash', 3, 'opaque',
                json_build_object('changeKey', 'stable'), :backend, false, now()
              FROM generate_series(0, :last) n
        """), dict(prior=prior.fence.snapshot_id, tenant=store.tenant,
                    backend=store.backend, last=count-2))
    current = await capture(store)
    scope = await current.claim_scope()
    await current.page(scope, {'value': [{'id': 'f', 'childFolderCount': 0}]}, BASE)
    scope = await current.claim_scope()
    changed = {0, 127, 128, 1023, 1024, 2048}
    for start in range(0, count, 1000):
        request = scope['next_url'] if not start else scope['next_url'] + f'?page={start}'
        page = {'value': [{'id': f'i-{i:09}', 'changeKey': 'updated' if i in changed else 'stable'}
                          for i in range(start, min(start+1000, count))]}
        if start+1000 < count:
            page['@odata.nextLink'] = scope['next_url'] + f'?page={start+1000}'
        await current.page(scope, page, request)

    calls = 0
    engine = store.factory.kw['bind'].sync_engine

    def count_calls(*args):
        nonlocal calls
        calls += 1

    class AtExport(Exception):
        pass

    async def before_copy(prior_id):
        raise AtExport()

    current._point_at_prior = before_copy
    for run in ('first', 'resume'):
        calls = 0
        started = time.monotonic()
        event.listen(engine, 'before_cursor_execute', count_calls)
        try:
            with pytest.raises(AtExport):
                await current.classify(prior.fence.snapshot_id)
        finally:
            event.remove(engine, 'before_cursor_execute', count_calls)
        print(dict(rows=count, run=run, calls=calls, seconds=round(time.monotonic()-started, 3)))
        if run == 'resume':
            assert calls < 20, 'resume must not reclassify settled identities'
        async with store.factory() as db:
            states = (await db.execute(text("""
                SELECT external_id, state FROM archive_item_work WHERE snapshot_id=:sid
                  AND state <> 'copy_pending'
            """), {'sid': current.fence.snapshot_id})).all()
        assert sorted(states) == [(f'i-{i:09}', 'export_pending') for i in sorted(changed | {count-1})]
