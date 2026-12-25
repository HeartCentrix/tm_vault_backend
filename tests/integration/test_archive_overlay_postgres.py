"""A changed in-place archive is an OVERLAY of a full base snapshot: it owns the items exported (or
carried from the prior overlay) this run and records as removals the base items the census no longer
holds, instead of ARCHIVE_CARRY copying every unchanged row (TM's largest archive: 1.1 M items)."""
import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import select, text

import test_chat_catalogue_postgres as _catalogue
from test_archive_capture_postgres import capture, BASE
from shared import models
from shared.archive_capture import ArchiveCapture, archive_final_gate

store = _catalogue.store

pytestmark = pytest.mark.integration
ITEMS = {f'm{n:02d}': '1' for n in range(40)}


async def _observe(ledger, items):
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'childFolderCount': 0}]}, BASE)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': [{'id': i, 'changeKey': ck} for i, ck in sorted(items.items())]}, scope['next_url'])


async def _run(store, items, *, attachments=()):
    """One archive backup the way _run_durable_archive drives the ledger (legacy carry protocol)."""
    ledger = await capture(store)
    await _observe(ledger, items)
    prior, _ = await ledger.baseline()
    await ledger.classify(prior)
    pending = [r['external_id'] for r in await ledger.manifest_batch(state='export_pending', limit=256)]
    for iid in pending:
        ck = items[iid]
        await ledger.commit_rows([dict(id=uuid4(), snapshot_id=ledger.fence.snapshot_id, tenant_id=store.tenant,
            external_id=iid, item_type='ARCHIVE_ITEM', parent_external_id='f', name=iid,
            content_hash=f'{iid}-{ck}', content_checksum=f'{iid}-{ck}', content_size=10 + int(ck),
            blob_path=f'blob/{iid}/{ck}', backend_id=store.backend, metadata={'changeKey': ck}, backup_version=1)])
        if iid in attachments:
            async with store.factory.begin() as db:
                db.add(models.SnapshotItem(id=uuid4(), snapshot_id=ledger.fence.snapshot_id, tenant_id=store.tenant,
                    external_id=f'{iid}::att', parent_external_id=iid, item_type='ARCHIVE_ATTACHMENT', name='file',
                    content_hash=f'att-{ck}', blob_path=f'att/{iid}/{ck}', backend_id=store.backend, content_size=4))
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, ledger.fence.snapshot_id)
        summary = await archive_final_gate(db, snap, generation=ledger.generation)
        snap.status = models.SnapshotStatus.COMPLETED
        snap.item_count, snap.bytes_total = summary['files_succeeded'], summary['bytes_total']
    return ledger.fence.snapshot_id, summary


async def _inventory(store, sid):
    async with store.factory() as db:
        return sorted(tuple(r) for r in (await db.execute(text(
            "SELECT item_type, external_id, blob_path, content_hash, content_size "
            "FROM snapshot_items_effective(:s)"), {'s': sid})).all())


async def _shape(store, sid):
    async with store.factory() as db:
        return tuple((await db.execute(text(
            "SELECT s.overlay_base_id, (SELECT count(*) FROM snapshot_items i WHERE i.snapshot_id = s.id), "
            "(SELECT count(*) FROM snapshot_overlay_removals r WHERE r.snapshot_id = s.id) "
            "FROM snapshots s WHERE s.id = :s"), {'s': sid})).one())


def _expected(items, attachments):
    rows = [('ARCHIVE_ITEM', i, f'blob/{i}/{ck}', f'{i}-{ck}', 10 + int(ck)) for i, ck in items.items()]
    rows += [('ARCHIVE_ATTACHMENT', f'{i}::att', f'att/{i}/{ck}', f'att-{ck}', 4)
             for i, ck in attachments.items() if i in items]
    return sorted(rows)


@pytest.mark.parametrize('overlay', [True, False])
async def test_changed_archive_holds_exactly_what_the_full_copy_holds(store, monkeypatch, overlay):
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true' if overlay else 'false')
    run1, _ = await _run(store, ITEMS, attachments=('m00', 'm01'))
    atts = {'m00': '1', 'm01': '1'}
    assert await _inventory(store, run1) == _expected(ITEMS, atts)

    # m01 changed (its old attachment must not survive), m02 deleted, n1 new
    items2 = {**{k: v for k, v in ITEMS.items() if k != 'm02'}, 'm01': '2', 'n1': '1'}
    run2, summary2 = await _run(store, items2)
    assert await _inventory(store, run2) == _expected(items2, {'m00': '1'})
    assert (summary2['files_succeeded'], summary2['files_failed'], summary2['new_item_count']) == (40, 0, 2)

    # m00 changed, m03 deleted, n2 new; m01 / n1 stay as run 2 captured them
    items3 = {**{k: v for k, v in items2.items() if k != 'm03'}, 'm00': '2', 'n2': '1'}
    run3, summary3 = await _run(store, items3)
    assert await _inventory(store, run3) == _expected(items3, {})
    assert (summary3['files_succeeded'], summary3['files_failed'], summary3['new_item_count']) == (40, 0, 2)
    assert summary3['bytes_total'] == sum(r[4] for r in _expected(items3, {}))

    if overlay:
        # run 2 owns its 2 exports; hides m02 + m01 and m01's attachment
        assert await _shape(store, run2) == (run1, 2, 3)
        # run 3 owns its 2 exports + run 2's 2 still-current exports; still 1 base, never a copy of 20
        base, own, removed = await _shape(store, run3)
        assert (base, own) == (run1, 4)
    else:
        assert (await _shape(store, run3))[:2] == (None, 40)


async def test_compaction_copies_an_overlay_priors_whole_inventory(store, monkeypatch):
    """Past the churn threshold the run is a full copy again - of the prior's inventory (base + own),
    not of the overlay's own rows only."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    run1, _ = await _run(store, ITEMS, attachments=('m00',))
    items2 = {**ITEMS, 'm01': '2'}
    run2, _ = await _run(store, items2)
    assert (await _shape(store, run2))[0] == run1
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0')
    items3 = {**items2, 'n1': '1'}
    run3, summary3 = await _run(store, items3)
    assert await _shape(store, run3) == (None, 42, 0)   # 41 items + m00's attachment
    assert await _inventory(store, run3) == _expected(items3, {'m00': '1'})
    assert (summary3['files_succeeded'], summary3['files_failed'], summary3['new_item_count']) == (41, 0, 1)


async def test_overlay_keeps_its_base_out_of_retention_and_survives_the_base_retiring(store, monkeypatch):
    from shared.retention_cleanup import _delete_snapshots
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    run1, _ = await _run(store, ITEMS, attachments=('m00', 'm01'))
    items2 = {**{k: v for k, v in ITEMS.items() if k != 'm02'}, 'm01': '2', 'n0': '1'}
    run2, _ = await _run(store, items2)
    # n0 (only ever in run 2's own rows) is gone again: once run 2 is the base, run 3 must hide it
    items3 = {**{k: v for k, v in items2.items() if k not in ('m05', 'n0')}, 'n1': '1'}
    run3, _ = await _run(store, items3)
    assert (await _shape(store, run3))[0] == run1
    before = [await _inventory(store, s) for s in (run2, run3)]
    async with store.factory.begin() as db:
        assert await _delete_snapshots(db, {run1}) == 1
    assert [await _inventory(store, s) for s in (run2, run3)] == before


async def test_durable_copy_compaction_reads_an_overlay_priors_whole_inventory(store, monkeypatch):
    """The production carry (ARCHIVE_CARRY copy task) from an overlay prior copies base + own rows."""
    from shared import copy_workflow
    from shared.copy_executor import prepare_manifest, copy_manifest_batch
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')
    monkeypatch.setattr(copy_workflow, 'async_session_factory', store.factory)
    run1, _ = await _run(store, ITEMS, attachments=('m00',))
    items2 = {**ITEMS, 'm01': '2'}
    run2, _ = await _run(store, items2)
    assert (await _shape(store, run2))[0] == run1
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0')
    items3 = {k: v for k, v in items2.items() if k != 'm05'}
    ledger = await capture(store)
    await _observe(ledger, items3)
    prior, _ = await ledger.baseline()
    assert prior == run2
    with copy_workflow.copy_collection(ledger.fence.snapshot_id, expected_snapshot_token=0,
                                       expected_job_token=0) as collection:
        await ledger.classify(prior, copy_collection=collection)
        await copy_workflow.seal_current_copy({'resume_kind': 'archive',
                                               'archive_capture_generation': str(ledger.generation)})
    async with store.factory.begin() as db:
        task = await db.scalar(select(models.CopyWorkTask).where(models.CopyWorkTask.kind == 'ARCHIVE_CARRY'))
        await prepare_manifest(db, task)
        while not (outcome := await copy_manifest_batch(db, task, limit=50))['done']:
            task.checkpoint = outcome['cursor']
        task.state = 'COMPLETED'
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, ledger.fence.snapshot_id)
        summary = await archive_final_gate(db, snap, generation=ledger.generation)
    assert await _inventory(store, ledger.fence.snapshot_id) == _expected(items3, {'m00': '1'})
    assert (summary['files_succeeded'], summary['files_failed']) == (39, 0)


async def test_overlay_removals_insert_leaves_job_row_writable_and_plans_custom(store, monkeypatch):
    """Live 29a427b: the removals INSERT ran 12 min (bad generic plan) inside the transaction that held the
    job row FOR UPDATE, blocking 39 sibling progress/lease writes. The job row is only validated (KEY SHARE),
    and the INSERT plans with its literal ids (force_custom_plan)."""
    import asyncio
    from sqlalchemy.exc import DBAPIError
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    ledger = await capture(store)
    await _observe(ledger, {**ITEMS, 'm01': '2'})
    prior, _ = await ledger.baseline()
    async with store.factory.begin() as db:
        await db.execute(text('CREATE TABLE plan_probe (mode text)'))
        await db.execute(text("""CREATE FUNCTION slow_removals() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                INSERT INTO plan_probe VALUES (current_setting('plan_cache_mode')); PERFORM pg_sleep(1.5); RETURN NULL;
            END $$"""))
        await db.execute(text('CREATE TRIGGER slow_removals BEFORE INSERT ON snapshot_overlay_removals '
                              'FOR EACH STATEMENT EXECUTE FUNCTION slow_removals()'))
    classify = asyncio.create_task(ledger.classify(prior))
    async with store.factory() as db:
        for _ in range(100):
            if await db.scalar(text("SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                                    "AND query LIKE '%INSERT INTO snapshot_overlay_removals%' AND state = 'active'")):
                break
            await db.rollback()
            await asyncio.sleep(0.05)
        else:
            pytest.fail('removals INSERT never started')
    try:
        async with store.factory.begin() as db:
            await db.execute(text("SET LOCAL lock_timeout = '500ms'"))
            await db.execute(text('UPDATE jobs SET progress_pct = 42 WHERE id = :id'), {'id': ledger.fence.job_id})
        blocked = False
    except DBAPIError as exc:
        assert 'lock timeout' in str(exc).lower()
        blocked = True
    await classify
    assert not blocked, 'job row write blocked while the removals INSERT ran'
    async with store.factory() as db:
        assert (await db.execute(text('SELECT mode FROM plan_probe'))).scalars().all() == ['force_custom_plan']


async def test_overlay_marks_items_with_a_hash_join_whatever_the_statistics(store, monkeypatch):
    """The archive overlay's UPDATE ... FROM snapshot_items_effective(target)
    is the reuse UPDATE's twin. On statistics from before this run's census the planner estimates 1
    archive_item_work row and nested-loops the whole effective inventory per row (O(n^2): 20k items took
    minutes in a small fixture), holding the snapshot row the whole time: no Graph request, no
    error, the lease extender's UPDATE blocked, the stall guard blocked on the same row. Nested loops off
    for that UPDATE only, as the reuse UPDATE."""
    from sqlalchemy import event
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    prior, _ = await _run(store, ITEMS)
    ledger = await capture(store)
    await _observe(ledger, {**ITEMS, 'm01': '2'})
    seen = []
    def record(conn, cursor, statement, params, context, executemany):
        if 'enable_nestloop' in statement or "'kind','overlay'" in statement:
            seen.append(statement.split()[0] + (' off' if 'off' in statement else ' on' if 'enable_nestloop' in statement else ''))
    engine = store.factory.kw['bind'].sync_engine
    event.listen(engine, 'before_cursor_execute', record)
    try:
        await ledger.classify(prior)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert seen == ['SET off', 'UPDATE', 'SET on']
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, ledger.fence.snapshot_id)).overlay_base_id == prior


async def test_overlay_statements_are_bounded_by_the_archive_statement_timeout(store, monkeypatch):
    """A plan gone wrong held the snapshot row for hours: the overlay transaction runs under
    ARCHIVE_STATEMENT_TIMEOUT_S (SET LOCAL), so a stuck statement is cancelled by Postgres."""
    from sqlalchemy import event
    from shared.archive_capture import ArchiveCapture
    from shared.db_retry import first_db_sqlstate
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    prior, _ = await _run(store, ITEMS)
    ledger = await capture(store)
    await _observe(ledger, {**ITEMS, 'm01': '2'})
    async def tighten(self, prior_id):          # classify batches done; bound only what follows
        monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '0.3')
        return False
    monkeypatch.setattr(ArchiveCapture, '_point_at_prior', tighten)
    def stuck(conn, cursor, statement, params, context, executemany):   # the overlay UPDATE never ends
        if "'kind','overlay'" in statement:
            statement = statement.replace('WHERE i.snapshot_id=', 'WHERE (SELECT true FROM pg_sleep(30)) AND i.snapshot_id=')
        return statement, params
    engine = store.factory.kw['bind'].sync_engine
    event.listen(engine, 'before_cursor_execute', stuck, retval=True)
    try:
        with pytest.raises(Exception) as caught:
            await asyncio.wait_for(ledger.classify(prior), 20)
    finally:
        event.remove(engine, 'before_cursor_execute', stuck)
    assert first_db_sqlstate(caught.value) == '57014'
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, ledger.fence.snapshot_id)).overlay_base_id is None


async def _unread_run(store, folders, *, listed=True, attachments=()):
    """One backup of ``folders`` {id: {item: changeKey}}. Not ``listed``: the main archive's list of all folders, which names
    more folders, did not answer (judge_children: a scope of phase 'tree' that is unresolved)."""
    from shared.models import ArchiveFolderWork as Folder
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': f, 'childFolderCount': 0} for f in folders]}, BASE)
    while scope := await ledger.claim_scope():
        await ledger.page(scope, {'value': [{'id': i, 'changeKey': ck} for i, ck in sorted(folders[scope['folder_id']].items())]}, scope['next_url'])
    if not listed:
        async with store.factory.begin() as db:
            db.add(Folder(snapshot_id=ledger.fence.snapshot_id, capture_generation=ledger.generation, scope_key='tree', phase='tree', base_url=BASE,
                          folder_id='', state='unresolved', gap_kind='folder_list_unanswered', logical_attempts=2, evidence={}))
    prior, _ = await ledger.baseline()
    await ledger.classify(prior)
    keys = {i: (f, ck) for f, items in folders.items() for i, ck in items.items()}
    for iid in [r['external_id'] for r in await ledger.manifest_batch(state='export_pending', limit=256)]:
        folder, ck = keys[iid]
        await ledger.commit_rows([dict(id=uuid4(), snapshot_id=ledger.fence.snapshot_id, tenant_id=store.tenant,
            external_id=iid, item_type='ARCHIVE_ITEM', parent_external_id=folder, name=iid, content_hash=f'{iid}-{ck}',
            content_checksum=f'{iid}-{ck}', content_size=10 + int(ck), blob_path=f'blob/{iid}/{ck}', backend_id=store.backend,
            metadata={'changeKey': ck}, backup_version=1)])
        if iid in attachments:
            async with store.factory.begin() as db:
                db.add(models.SnapshotItem(id=uuid4(), snapshot_id=ledger.fence.snapshot_id, tenant_id=store.tenant,
                    external_id=f'{iid}::att{ck}', parent_external_id=iid, item_type='ARCHIVE_ATTACHMENT', name='file',
                    content_hash=f'att-{ck}', blob_path=f'att/{iid}/{ck}', backend_id=store.backend, content_size=4))
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, ledger.fence.snapshot_id)
        summary = await archive_final_gate(db, snap, generation=ledger.generation)
        snap.status = models.SnapshotStatus.PARTIAL if summary['files_failed'] else models.SnapshotStatus.COMPLETED
        snap.item_count, snap.bytes_total = summary['files_succeeded'], summary['bytes_total']
    inventory = await _inventory(store, ledger.fence.snapshot_id)
    assert summary['items_failed'] == 0 and summary['bytes_total'] == sum(r[4] for r in inventory)
    return {i: path.rsplit('/', 1)[1] for _, i, path, *_ in inventory}, (await _shape(store, ledger.fence.snapshot_id))[0], summary


@pytest.mark.parametrize('second', ['difference', 'full copy'])
@pytest.mark.parametrize('why', ['difference', 'too old', 'too much changed', 'switched off'])
async def test_a_run_that_did_not_reach_a_folder_keeps_what_the_last_backup_shows_of_it(store, monkeypatch, second, why):
    """Whether it stores a difference or a full copy, and wherever the last backup holds the item: q0 is in the first
    backup, q1 changed and q3 came in the second, q2 was deleted in the second."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    quiet = {'q0': '1', 'q1': '1', 'q2': '1'}
    await _unread_run(store, {'f': ITEMS, 'quiet': quiet}, attachments=('q0', 'q1', 'q2'))
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0.25' if second == 'difference' else '0')
    quiet2 = {'q0': '1', 'q1': '2', 'q3': '1'}
    shown, base, _ = await _unread_run(store, {'f': ITEMS, 'quiet': quiet2}, attachments=('q1', 'q3'))
    kept = {**quiet2, 'q0::att1': '1', 'q1::att2': '2', 'q3::att1': '1'}
    assert shown == {**ITEMS, **kept} and bool(base) == (second == 'difference')

    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0' if why == 'too much changed' else '0.25')
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'false' if why == 'switched off' else 'true')
    if why == 'too old':
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET created_at = created_at - interval '8 days'"))
    less = {**{i: ck for i, ck in ITEMS.items() if i != 'm05'}, 'n1': '1'}      # one deleted, one new in the folder that was read
    for _again in range(2):
        shown, base, summary = await _unread_run(store, {'f': less}, listed=False)
        assert shown == {**less, **kept} and summary['files_succeeded'] == 40
        assert bool(base) == (why == 'difference' or why == 'too old' and bool(_again))     # the first full copy is built on
    shown, _, summary = await _unread_run(store, {'f': less, 'quiet': quiet2})       # there again: nothing of it is exported
    assert shown == {**less, **kept} and summary['new_item_count'] == 0      # n1 too, which the fullest backup lacks
    shown, _, _ = await _unread_run(store, {'f': less, 'quiet': {'q3': '1'}})        # read: what is gone is gone
    assert shown == {**less, 'q3': '1', 'q3::att1': '1'}


async def _days_pass(store, days):
    async with store.factory.begin() as db:
        await db.execute(text('UPDATE snapshots SET created_at = created_at - make_interval(days => :days)'), {'days': days})


async def _newest(store):
    async with store.factory() as db:
        return await db.scalar(text('SELECT id FROM snapshots ORDER BY created_at DESC LIMIT 1'))


@pytest.mark.parametrize('listed', [True, False], ids=['every folder read', 'a folder could not be read'])
async def test_an_archive_that_got_smaller_is_copied_in_full_once_a_week_and_not_on_every_run(store, monkeypatch, listed):
    """Its fullest backup of 30 days stays the source. Once that one is too old to be built on, the newest full copy is."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    quiet = {'q0': '1', 'q1': '1'}
    await _unread_run(store, {'f': ITEMS, 'quiet': quiet}, attachments=('m00', 'q0'))
    less = {i: ck for i, ck in ITEMS.items() if i != 'm05'}
    changed = {**{i: ck for i, ck in less.items() if i != 'm06'}, 'm01': '2', 'n1': '1'}        # one deleted, one changed, one new
    kept = {**quiet, 'm00::att1': '1', 'q0::att1': '1'}
    for _week in range(2):
        await _days_pass(store, 8)
        rows = []
        for items in (less, less, less, less, changed):
            shown, _, summary = await _unread_run(store, {'f': items, **({'quiet': quiet} if listed else {})}, listed=listed)
            assert shown == {**items, **kept} and summary['new_item_count'] == (2 if items is changed else 0)
            rows.append((await _newest(store), *await _shape(store, await _newest(store))))
        full = rows[0][0]
        assert [row[1:] for row in rows] == [(None, 43, 0), *[(full, 0, 0)] * 3, (full, 2, 2)]


@pytest.mark.parametrize('lacks', ['an item', 'the version of an item', 'the content of an item', 'an item of a folder that could not be read', 'its version', 'an end'])
async def test_a_full_copy_is_built_on_only_if_it_holds_all_that_the_run_takes_over(store, monkeypatch, lacks):
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    unread = lacks in ('an item of a folder that could not be read', 'its version')
    quiet = {'q0': '1', 'q1': '1'}
    await _unread_run(store, {'f': ITEMS, 'quiet': quiet})
    await _days_pass(store, 8)
    less = {i: ck for i, ck in ITEMS.items() if i != 'm05'}
    then = {'an item': {i: ck for i, ck in less.items() if i != 'm07'}, 'the version of an item': {**less, 'm07': '2'}}.get(lacks, less)
    await _unread_run(store, {'f': then, 'quiet': {'an item of a folder that could not be read': {'q1': '1'}, 'its version': {**quiet, 'q0': '2'}}.get(lacks, quiet)})
    copy = await _newest(store)
    assert (await _shape(store, copy))[0] is None
    async with store.factory.begin() as db:
        if lacks == 'the content of an item':
            await db.execute(text("UPDATE snapshot_items SET blob_path=NULL WHERE snapshot_id=:s AND external_id='m07'"), {'s': copy})
        if lacks == 'an end':
            await db.execute(text("""UPDATE snapshots SET extra_data=(extra_data::jsonb || '{"cancelled_at": "2026-12-25"}')::json WHERE id=:s"""), {'s': copy})
    for again in range(2):
        shown, base, summary = await _unread_run(store, {'f': less, **({} if unread else {'quiet': quiet})}, listed=not unread)
        assert shown == {**less, **quiet} and summary['new_item_count'] == 0
        assert base == (copy if again else None)
        copy = await _newest(store)


LESS = {i: ck for i, ck in ITEMS.items() if i not in ('m04', 'm05', 'm06')}      # 37 of 40: the fullest backup stays the source


@pytest.mark.parametrize('form', ['a difference', 'a full copy', 'a pointer to a difference', 'a pointer to a full copy'])
@pytest.mark.parametrize('stored_as', ['difference', 'full copy'])
async def test_what_came_after_the_fullest_backup_is_exported_once(store, monkeypatch, form, stored_as):
    """The source of a smaller archive lacks it. The newest backup has it, whatever form that backup has."""
    from shared.snapshot_reuse import point_at
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS, attachments=('m00',))
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0.25' if 'difference' in form else '0')
    newest, first = await _run(store, {**LESS, 'n1': '1'}, attachments=('n1',))
    assert first['new_item_count'] == 1 and bool((await _shape(store, newest))[0]) == ('difference' in form)
    if 'pointer' in form:
        pointer = (await capture(store)).fence.snapshot_id
        async with store.factory.begin() as db:
            assert await point_at(db, target_snapshot_id=pointer, prior_snapshot_id=newest, marker='archive_reused_prior')
            await db.execute(text("UPDATE snapshots SET status='COMPLETED' WHERE id=:s"), {'s': pointer})
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0.25' if stored_as == 'difference' else '0')
    atts = {'m00': '1', 'n1': '1'}
    for items, new in (({**LESS, 'n1': '1'}, 0), ({**LESS, 'n1': '1', 'n2': '1'}, 1), ({**LESS, 'n1': '2', 'n2': '1'}, 1)):
        run, summary = await _run(store, items)
        assert (summary['new_item_count'], summary['files_failed'], summary['files_succeeded']) == (new, 0, len(items))
        assert await _inventory(store, run) == _expected(items, {i: ck for i, ck in atts.items() if items[i] == ck})
        assert bool((await _shape(store, run))[0]) == (stored_as == 'difference')


@pytest.mark.parametrize('fault,sql', [
    ('no file', "UPDATE snapshot_items SET blob_path=NULL WHERE external_id='n1'"),
    ('no hash', "UPDATE snapshot_items SET content_hash=NULL WHERE external_id='n1'"),
    ('no size', "UPDATE snapshot_items SET content_size=NULL WHERE external_id='n1'"),
    ('deleted', "UPDATE snapshot_items SET is_deleted=true WHERE external_id='n1'"),
    ('no change key', "UPDATE snapshot_items SET metadata='{}' WHERE external_id='n1'"),
    ('named, not stored', "DELETE FROM snapshot_items WHERE external_id='n1'"),
    ('cancelled', """UPDATE snapshots SET extra_data=(extra_data::jsonb || '{"cancelled_at": "2026-12-25"}')::json WHERE id=:newest"""),
    ('a copy into it failed', """UPDATE snapshots SET extra_data=(extra_data::jsonb || '{"copy_required_failed": true}')::json WHERE id=:newest"""),
    ('another version', None)], ids=lambda value: value if value and ' SET ' not in value and 'DELETE' not in value else '')
async def test_what_the_newest_backup_does_not_hold_whole_is_exported(store, monkeypatch, fault, sql):
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    newest, _ = await _run(store, {**LESS, 'n1': '1'})
    if sql:
        async with store.factory.begin() as db:
            await db.execute(text(sql), {'newest': newest} if ':newest' in sql else {})
    items = {**LESS, 'n1': '1' if sql else '2'}
    run, summary = await _run(store, items)
    assert (summary['new_item_count'], summary['files_failed']) == (1, 0) and await _inventory(store, run) == _expected(items, {})


async def test_an_item_in_another_storage_is_taken_with_its_place(store, monkeypatch):
    """The storage was changed after the newest backup: its row says where the file is, and the file stays there."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    items = {**LESS, 'n1': '1'}
    newest, _ = await _run(store, items, attachments=('n1',))
    async with store.factory.begin() as db:
        columns = [c.name for c in models.StorageBackend.__table__.columns]
        other = await db.scalar(text(f"""INSERT INTO storage_backends ({','.join(columns)}) SELECT {','.join(
            {'id': 'gen_random_uuid()', 'name': "'the other one'"}.get(c, c) for c in columns)} FROM storage_backends WHERE id=:b RETURNING id"""), {'b': store.backend})
        await db.execute(text("UPDATE snapshot_items SET backend_id=:o WHERE snapshot_id=:s AND 'n1' IN (external_id, parent_external_id)"), {'o': other, 's': newest})
    run, summary = await _run(store, items)
    assert (summary['new_item_count'], summary['files_failed']) == (0, 0) and await _inventory(store, run) == _expected(items, {'n1': '1'})
    async with store.factory() as db:
        assert (await db.execute(text('SELECT DISTINCT backend_id, count(*) FROM snapshot_items WHERE snapshot_id=:s GROUP BY 1'), {'s': run})).all() == [(other, 2)]


async def test_a_cancelled_backup_is_passed_over_for_the_one_before_it(store, monkeypatch):
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    items = {**LESS, 'n1': '1'}
    await _run(store, items)
    cancelled, _ = await _run(store, items)
    async with store.factory.begin() as db:
        await db.execute(text("""UPDATE snapshots SET extra_data=(extra_data::jsonb || '{"cancelled_at": "2026-12-25"}')::json WHERE id=:s"""), {'s': cancelled})
        await db.execute(text('DELETE FROM snapshot_items WHERE snapshot_id=:s'), {'s': cancelled})
    run, summary = await _run(store, items)
    assert summary['new_item_count'] == 0 and await _inventory(store, run) == _expected(items, {})


@pytest.mark.parametrize('batch', [1, 2, 3, 4, 1024])
async def test_an_item_listed_again_in_another_version_is_never_taken_in_the_old_one(store, monkeypatch, batch):
    """Its folder was read again: the ledger still has the row of the first reading, and the newest backup that version."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    old = {i: ck for i, ck in {**LESS, 'n1': '1', 'n2': '1', 'n3': '1'}.items() if i != 'm07'}
    await _run(store, old)
    ledger = await capture(store)
    await _observe(ledger, {**old, 'n2': '2'})
    async with store.factory.begin() as db:
        columns = [c.name for c in models.ArchiveItemWork.__table__.columns]
        values = {'scope_generation': 'scope_generation-1', 'change_key': "'1'"}
        await db.execute(text(f"""INSERT INTO archive_item_work ({','.join(columns)}) SELECT {','.join(values.get(c, c) for c in columns)}
            FROM archive_item_work WHERE snapshot_id=:s AND external_id='n2'"""), {'s': ledger.fence.snapshot_id})
    prior, _ = await ledger.baseline()
    await ledger._classify_pages(prior, False)
    await ledger._take_from_newest(prior, batch=batch)
    left = {r['external_id'] for r in await ledger.manifest_batch(state='export_pending', limit=256)}
    assert 'n2' in left and left <= {'n1', 'n2', 'n3'} and (left == {'n2'} or batch < 4)


async def test_a_newest_backup_that_goes_away_meanwhile_leaves_the_rest_to_be_exported(store, monkeypatch):
    """Every page locks it first, as every copy does: retention waits, or the page finds it gone."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    items = {i: ck for i, ck in {**LESS, 'n1': '1', 'n2': '1', 'n3': '1'}.items() if i != 'm07'}
    newest, _ = await _run(store, items)
    ledger = await capture(store)
    await _observe(ledger, items)
    prior, _ = await ledger.baseline()
    await ledger._classify_pages(prior, False)
    lock, pages = ledger.lock, []

    async def locked(db):
        pages.append(1)
        if len(pages) == 2:
            async with store.factory.begin() as other:
                await other.execute(text("UPDATE snapshots SET status='PENDING_DELETION' WHERE id=:s"), {'s': newest})
        return await lock(db)
    monkeypatch.setattr(ledger, 'lock', locked)
    await ledger._take_from_newest(prior, batch=3)
    assert [r['external_id'] for r in await ledger.manifest_batch(state='export_pending', limit=256)] == ['n3']


async def test_a_forced_full_run_takes_nothing_from_the_newest_backup(store, monkeypatch):
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    items = {**LESS, 'n1': '1'}
    await _run(store, items)
    ledger = await capture(store)
    await _observe(ledger, items)
    prior, _ = await ledger.baseline()
    await ledger.classify(prior, force_full=True)
    assert len(await ledger.manifest_batch(state='export_pending', limit=256)) == len(items)


async def test_a_worker_killed_while_it_takes_items_over_is_resumed_without_a_loss(store, monkeypatch):
    """Row and receipt of an item are one statement: whatever was taken over is stored, the next worker takes the rest."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    await _run(store, ITEMS)
    items = {**LESS, **{f'n{n}': '1' for n in range(5)}}
    items.pop('m07'), items.pop('m08'), items.pop('m09')
    await _run(store, items, attachments=('n0', 'n3'))
    ledger = await capture(store)
    await _observe(ledger, items)
    prior, _ = await ledger.baseline()
    await ledger._classify_pages(prior, False)

    def killed(step=None, **progress):
        raise asyncio.CancelledError
    ledger.on_progress = killed
    with pytest.raises(asyncio.CancelledError):
        await ledger._take_from_newest(prior, batch=3)
    assert len(await ledger.manifest_batch(state='export_pending', limit=256)) == 3
    again = ArchiveCapture(store.factory, ledger.fence)
    await again.begin(BASE, 'visibility-one')
    await again.classify(prior)
    assert not await again.manifest_batch(state='export_pending', limit=256)
    async with store.factory.begin() as db:
        summary = await archive_final_gate(db, await db.get(models.Snapshot, ledger.fence.snapshot_id), generation=again.generation)
    assert (summary['new_item_count'], summary['files_succeeded'], summary['files_failed']) == (0, len(items), 0)
    assert await _inventory(store, ledger.fence.snapshot_id) == _expected(items, {'n0': '1', 'n3': '1'})


async def test_items_of_the_newest_backup_and_copies_of_the_source_make_one_whole_backup(store, monkeypatch):
    """The full copy of production is made by copy tasks; it does not touch what was taken over."""
    from shared import copy_workflow
    from shared.copy_executor import prepare_manifest, copy_manifest_batch
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')
    monkeypatch.setattr(copy_workflow, 'async_session_factory', store.factory)
    await _run(store, ITEMS, attachments=('m00',))
    items = {**LESS, 'n1': '1'}
    await _run(store, items, attachments=('n1',))
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_RATIO', '0')
    ledger = await capture(store)
    await _observe(ledger, items)
    prior, _ = await ledger.baseline()
    with copy_workflow.copy_collection(ledger.fence.snapshot_id, expected_snapshot_token=0, expected_job_token=0) as collection:
        await ledger.classify(prior, copy_collection=collection)
        await copy_workflow.seal_current_copy({'resume_kind': 'archive', 'archive_capture_generation': str(ledger.generation)})
    assert not await ledger.manifest_batch(state='export_pending', limit=256)
    async with store.factory.begin() as db:
        task = await db.scalar(select(models.CopyWorkTask).where(models.CopyWorkTask.kind == 'ARCHIVE_CARRY'))
        await prepare_manifest(db, task)
        while not (outcome := await copy_manifest_batch(db, task, limit=50))['done']:
            task.checkpoint = outcome['cursor']
        task.state = 'COMPLETED'
    async with store.factory.begin() as db:
        summary = await archive_final_gate(db, await db.get(models.Snapshot, ledger.fence.snapshot_id), generation=ledger.generation)
    assert await _inventory(store, ledger.fence.snapshot_id) == _expected(items, {'m00': '1', 'n1': '1'})
    assert (summary['files_succeeded'], summary['files_failed'], summary['new_item_count']) == (38, 0, 0)


# ── one page of the census: looked up by key, the same answers as before ────────────────────────

_PAGE_AS_BEFORE = """WITH page AS (
        SELECT DISTINCT i.external_id FROM archive_item_work i JOIN archive_folder_work f
          ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
        WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' AND i.external_id > :after AND i.state='discovered'
        ORDER BY i.external_id LIMIT 1024
    ), current AS (
        SELECT i.external_id, count(DISTINCT jsonb_build_array(i.change_key)) AS proofs, bool_or(i.gap_kind IS NOT NULL) AS failed
        FROM archive_item_work i JOIN archive_folder_work f
          ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
        WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' AND i.external_id IN (SELECT external_id FROM page)
        GROUP BY i.external_id),
    changed AS (UPDATE archive_item_work i SET state=CASE WHEN c.proofs>1 OR c.failed THEN 'failed'
            WHEN NOT :full AND i.change_key ~ '[^[:space:]]' AND EXISTS (
              SELECT 1 FROM snapshot_items_effective(CAST(:prior AS uuid)) p WHERE p.item_type='ARCHIVE_ITEM'
              AND p.external_id=i.external_id AND COALESCE(p.metadata->>'changeKey',p.metadata->>'change_key')=i.change_key
              AND p.blob_path IS NOT NULL AND p.content_hash IS NOT NULL AND NOT COALESCE(p.is_deleted,false))
              THEN 'copy_pending' ELSE 'export_pending' END,
            gap_kind=CASE WHEN c.proofs>1 OR c.failed THEN 'identity_conflict' ELSE NULL END
        FROM current c WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.external_id=c.external_id AND i.state='discovered')
    SELECT max(external_id), count(*) FROM page"""


async def _census(store, folders, items):
    """A capture with these rows: folders {key: (state, generation)}, items [(folder, generation, id, change key, gap, state)]."""
    ledger = await capture(store)
    here = {'snapshot_id': ledger.fence.snapshot_id, 'capture_generation': ledger.generation}
    async with store.factory.begin() as db:
        await db.execute(models.ArchiveFolderWork.__table__.insert(), [dict(here, scope_key=k, phase='items', base_url=BASE, folder_id=k,
            state=state, scope_generation=gen) for k, (state, gen) in folders.items()])
        await db.execute(models.ArchiveItemWork.__table__.insert(), [dict(here, scope_key=k, scope_generation=gen, external_id=i, location='archive',
            folder_id=k, change_key=ck, gap_kind=gap, state=state, page_ordinal=1) for k, gen, i, ck, gap, state in items])
    return ledger


@pytest.mark.parametrize('seed', range(6))
async def test_a_page_of_the_census_gets_the_same_answers_as_before(store, monkeypatch, seed):
    import random
    from shared import archive_capture
    rnd = random.Random(seed)
    names = [f'm{n:03d}' for n in range(120)]
    monkeypatch.setenv('ARCHIVE_OVERLAY_ENABLED', 'true')
    prior, _ = await _run(store, {n: '1' for n in names[:80]})
    if seed % 2:
        prior, _ = await _run(store, {n: rnd.choice('1112') for n in names[5:80]})
    async with store.factory.begin() as db:     # some rows of the last backup prove nothing
        for column, value in (('blob_path', 'NULL'), ('content_hash', 'NULL'), ('is_deleted', 'true'), ('metadata', "'{}'::json")):
            await db.execute(text(f"UPDATE snapshot_items SET {column} = {value} WHERE external_id = ANY(:ids)"), {'ids': rnd.sample(names, 3)})
    folders = {'a': ('complete', 1), 'b': ('complete', 2), 'c': ('failed', 1), 'out': ('excluded', 1)}
    items = [(k, gen, n, rnd.choice(('1', '1', '1', '2', '', None)), rnd.choice((None,) * 9 + ('gap',)), rnd.choice(('discovered',) * 5 + ('stored',)))
             for n in names for k in folders for gen in (1, 2) if rnd.random() < 0.3]

    async def answers(full):
        ledger = await _census(store, folders, items)
        await ledger._classify_pages(prior, full)
        async with store.factory() as db:
            return sorted(map(tuple, (await db.execute(text('SELECT external_id, scope_key, scope_generation, state, gap_kind FROM archive_item_work '
                'WHERE snapshot_id = :s'), {'s': ledger.fence.snapshot_id})).all())), ledger._classified
    now = [await answers(False), await answers(True)]
    monkeypatch.setattr(archive_capture, 'text', lambda sql: text(_PAGE_AS_BEFORE if 'WITH page AS' in sql else sql))
    assert now == [await answers(False), await answers(True)]
    assert {r[3] for r in now[0][0]} == {'discovered', 'stored', 'failed', 'copy_pending', 'export_pending'}


async def test_a_page_of_the_census_compares_no_item_with_the_whole_census(store):
    """Postgres knew the statistics of other archives only: one page of an archive of 4,500 items was not done after two
    minutes, and held the snapshot row all the time. Counted in rows the plan handles."""
    from sqlalchemy import event
    prior, _ = await _run(store, ITEMS)
    await _census(store, {'a': ('complete', 1)}, [('a', 1, f'x{n}', '1', None, 'stored') for n in range(400)])
    async with store.factory.begin() as db:
        await db.execute(text('ANALYZE archive_item_work, archive_folder_work, snapshot_items'))
    ledger, engine, pages = await _census(store, {f'f{n}': ('complete', 1) for n in range(20)}, [
        (f'f{n % 20}', 1, f'm{n:04d}', '1', None, 'discovered') for n in range(300)]), store.factory.kw['bind'], []
    record = lambda conn, cursor, statement, params, context, many: 'WITH page AS' in statement and pages.append((statement, params))
    event.listen(engine.sync_engine, 'before_cursor_execute', record)
    try:
        await ledger._classify_pages(prior, False)
    finally:
        event.remove(engine.sync_engine, 'before_cursor_execute', record)
    async with engine.connect() as conn:
        await conn.execute(text("UPDATE archive_item_work SET state = 'discovered' WHERE snapshot_id = :s"), {'s': ledger.fence.snapshot_id})
        plan = (await conn.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) ' + pages[0][0], pages[0][1])).scalar_one()
        await conn.rollback()

    def handled(node):
        rows = sum(node.get(k, 0) for k in ('Actual Rows', 'Rows Removed by Filter', 'Rows Removed by Join Filter'))
        return rows * node['Actual Loops'] + sum(map(handled, node.get('Plans', ())))
    rows = handled(plan[0]['Plan'])
    assert rows < 200 * 300, rows       # it was 10 million
