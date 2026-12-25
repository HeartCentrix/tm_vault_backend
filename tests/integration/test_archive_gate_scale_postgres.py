"""The final gate of an archive over three mailboxes, 1,000 folders and 1.1 million items, next to the build before it
(de18e14b) on the same rows, and the overlay of its next backup when the list of all folders does not answer. Run only against a disposable PostgreSQL instance: TMVAULT_REPEAT_SCALE=1."""
import os
from time import monotonic

import pytest
from sqlalchemy import event, text

from shared import archive_capture, models
from test_archive_capture_postgres import BASE as MAIN, capture
from test_archive_expanded_postgres import AUX1, AUX2, old_build
from test_archive_runner_postgres import store

pytestmark = [pytest.mark.integration, pytest.mark.skipif(
    os.getenv('TMVAULT_REPEAT_SCALE') != '1', reason='opt in with TMVAULT_REPEAT_SCALE=1')]
FOLDERS, ITEMS = 1000, 1_100_000

ROWS = """
    WITH f AS (SELECT k, CASE WHEN k%2=1 THEN :main WHEN k%4=0 THEN :aux1 ELSE :aux2 END AS home FROM generate_series(1,:folders) k),
    named AS (SELECT k, home, home AS issuer, 'own' AS id FROM f UNION ALL SELECT k, home, :main, 'main' FROM f WHERE home<>:main),
    rows AS (
        SELECT 'root' AS phase, b AS base, '' AS folder, 'root '||b AS key, NULL AS parent, NULL::jsonb AS evidence FROM unnest(ARRAY[:aux1,:aux2]) b
        UNION ALL SELECT 'items', home, id||k, 'items '||id||k, 'root '||issuer, CASE WHEN home=issuer THEN '{}'::jsonb ELSE jsonb_build_object(
            'minted_by', issuer, 'home_id', 'own'||k, 'same_as', encode(sha256(('items own'||k)::bytea),'hex')) END FROM named
        UNION ALL SELECT 'children', issuer, id||k, 'children '||id||k, 'root '||issuer,
            CASE WHEN home=issuer THEN '{}'::jsonb ELSE jsonb_build_object('home', home) END FROM named
        UNION ALL SELECT 'membership', home, id||k, 'member '||id||k, 'root '||issuer, jsonb_build_object(
            'target_key', encode(sha256(('items '||id||k)::bytea),'hex'), 'children_key', encode(sha256(('children '||id||k)::bytea),'hex')) FROM named
        UNION ALL SELECT 'receipt', home, id||k, 'receipt '||p||id||k, 'items '||id||k, '{"digest": "x"}'::jsonb FROM named, generate_series(1,2) p)
    INSERT INTO archive_folder_work (snapshot_id, capture_generation, scope_key, phase, base_url, folder_id, parent_scope_key, parent_generation,
        display_path, state, scope_generation, page_ordinal, observed_count, terminal_page, logical_attempts, restart_count, error_count, evidence)
    SELECT :sid, :gen, encode(sha256(key::bytea),'hex'), phase, base, folder, CASE WHEN parent='root '||:main THEN :root ELSE encode(sha256(parent::bytea),'hex') END,
        1, '/'||folder, 'complete', 1, 1, 0, true, 1, 0, 0, COALESCE(evidence, '{}')::json FROM rows"""
STORED = """
    INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id, item_type, name, content_hash, content_size,
        blob_path, backend_id, metadata, backup_version, is_deleted)
    SELECT gen_random_uuid(), :sid, :tenant, 'i'||lpad(g::text,9,'0'), 'own'||(1+g%:folders), 'ARCHIVE_ITEM', 'Email', 'h'||g, 3, 'p/'||g, :backend,
        '{"changeKey": "a"}', 1, false FROM generate_series(1,:items) g"""
OBSERVED = """
    INSERT INTO archive_item_work (snapshot_id, capture_generation, scope_key, scope_generation, external_id, location, folder_id, change_key,
        item_type, size, display_path, page_ordinal, state, receipt_item_id, receipt)
    SELECT :sid, :gen, f.scope_key, 1, s.external_id, f.base_url, f.folder_id, 'a', 'IPM.Note', 3, f.display_path, 1, :state, CASE WHEN :state='stored' THEN s.id END,
        CASE WHEN :state='stored' THEN json_build_object('kind','export','change_key','a','hash',s.content_hash,'size',3,'blob_path',s.blob_path,'backend_id',s.backend_id::text,
            'encryption_key_id',NULL,'backup_version',1) ELSE '{}'::json END
    FROM snapshot_items s JOIN archive_folder_work f ON f.snapshot_id=:sid AND f.phase='items' AND f.folder_id=s.parent_external_id WHERE s.snapshot_id=:base"""


async def fill(store, ledger, base, state, items=ITEMS):
    """The census of ``ledger``'s run over the items stored in ``base``."""
    p = dict(sid=ledger.fence.snapshot_id, gen=ledger.generation, main=MAIN, aux1=AUX1, aux2=AUX2, folders=FOLDERS, items=items, base=base, state=state,
             tenant=store.tenant, backend=store.backend, root=archive_capture.digest(MAIN, '', 'root'))
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE archive_folder_work SET state='complete', terminal_page=true WHERE snapshot_id=:sid"), {'sid': p['sid']})
        for sql in (ROWS, *([STORED] if base == p['sid'] else []), OBSERVED):
            await db.execute(text(sql.replace(':state', "'" + state + "'")), {k: v for k, v in p.items() if k != 'state' and f':{k}' in sql})


@pytest.mark.timeout(1800)
async def test_the_final_gate_of_a_large_archive_costs_what_it_did(store, monkeypatch):
    ledger = await capture(store)
    p = {'sid': ledger.fence.snapshot_id, 'gen': ledger.generation}
    await fill(store, ledger, p['sid'], 'stored')

    async def gate(module):
        start = monotonic()
        async with store.factory.begin() as db:
            result = await module.archive_final_gate(db, await db.get(models.Snapshot, p['sid']), generation=ledger.generation)
        assert (result['files_succeeded'], result['files_failed'], result['folders_failed']) == (ITEMS, 0, 0)
        return monotonic() - start

    with old_build(monkeypatch):
        import sys
        before = sys.modules['shared.archive_capture']
    async with store.factory.begin() as db:     # the run does the first itself (_analyze); nobody analyzes the folder rows
        await db.execute(text('ANALYZE archive_item_work, snapshot_items'))
    old, new, alone = [], [], []
    for _ in range(3):      # in turns: the machine is not ours alone
        old.append(await gate(before))
        new.append(await gate(archive_capture))
        async with store.factory.begin() as db:
            await db.execute(text('SET LOCAL enable_nestloop = off'))
            start = monotonic()
            assert (await db.execute(text(archive_capture._FINAL_GATE), p)).one() == (True, 0)
            alone.append(monotonic() - start)
    print(f'GATE de18e14b={[round(t, 2) for t in old]} this={[round(t, 2) for t in new]} new statement={[round(t, 4) for t in alone]}')
    assert min(alone) < 1 and min(new) <= 1.2 * min(old)


@pytest.mark.timeout(1800)
@pytest.mark.parametrize('answered', [True, False], ids=['answers', 'does not answer'])
async def test_the_overlay_of_a_large_archive_keeps_what_an_unanswered_list_left_out(store, answered, items=500_000):
    """The folder of 500 items is missing in the second run. (Half a million items: the test database has 3 GB.)"""
    first = await capture(store)
    async with store.factory.begin() as db:
        await db.execute(text(STORED), dict(sid=first.fence.snapshot_id, tenant=store.tenant, backend=store.backend, folders=FOLDERS, items=items))
        await db.execute(text("UPDATE snapshots SET status='COMPLETED', item_count=:n WHERE id=:s"), {'n': items, 's': first.fence.snapshot_id})
    ledger = await capture(store)
    await fill(store, ledger, first.fence.snapshot_id, 'copy_pending', items)
    async with store.factory.begin() as db:
        gone = {'s': ledger.fence.snapshot_id}
        await db.execute(text("DELETE FROM archive_item_work WHERE snapshot_id=:s AND folder_id='own1'"), gone)
        await db.execute(text("DELETE FROM archive_folder_work WHERE snapshot_id=:s AND phase='items' AND folder_id='own1'"), gone)
        db.add(models.ArchiveFolderWork(snapshot_id=ledger.fence.snapshot_id, capture_generation=ledger.generation, scope_key='list', phase='tree', base_url=MAIN,
                                        folder_id='', state='complete' if answered else 'unresolved', evidence={}))
    async with store.factory.begin() as db:
        await db.execute(text('ANALYZE archive_item_work, snapshot_items'))
    took, engine = [], store.factory.kw['bind'].sync_engine

    @event.listens_for(engine, 'before_cursor_execute')
    def begin(conn, cursor, statement, parameters, context, many):
        context.begun = monotonic()

    @event.listens_for(engine, 'after_cursor_execute')
    def end(conn, cursor, statement, parameters, context, many):
        if 'INSERT INTO snapshot_overlay_removals' in statement:
            took.append(monotonic() - context.begun)
    assert await ledger._overlay(first.fence.snapshot_id)
    async with store.factory() as db:
        removed = await db.scalar(text('SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id=:s'), gone)
    print(f'OVERLAY list answered={answered}: removals {took[0]:.1f} s, removed={removed}')
    assert removed == (items // FOLDERS if answered else 0) and took[0] < 60
    async with store.factory.begin() as db:         # what a full copy takes over of the folder that was not read
        await ledger.lock(db)
        begun = monotonic()
        await ledger._keep_unread(db, first.fence.snapshot_id, 'snapshot_items_effective(CAST(:prior AS uuid))')
        spent = monotonic() - begun
        kept = await db.scalar(text('SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s'), gone)
    print(f'OVERLAY kept rows of an unread folder: {kept} in {spent:.1f} s')
    assert kept == items // FOLDERS and spent < 60


@pytest.mark.timeout(1800)
@pytest.mark.parametrize('before', ['a full backup', 'a difference'])
async def test_a_difference_is_stored_in_time_on_statistics_from_before_the_run(store, monkeypatch, before):
    """850,000 items, 3,000 of them new, no autovacuum in between: the planner takes the run's rows for a handful. The first
    statement that compares the whole backup with the whole census was planned as a nested loop and never ended."""
    items = int(os.getenv('ARCHIVE_OVERLAY_TEST_ROWS', '850000'))
    monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '120')
    async with store.factory.begin() as db:
        for table in ('archive_item_work', 'archive_folder_work', 'snapshot_items', 'snapshot_overlay_removals'):
            await db.execute(text(f'ALTER TABLE {table} SET (autovacuum_enabled = false)'))
            await db.execute(text(f'ANALYZE {table}'))
    first = await capture(store)
    async with store.factory.begin() as db:
        await db.execute(text(STORED), dict(sid=first.fence.snapshot_id, tenant=store.tenant, backend=store.backend, folders=FOLDERS, items=items))
        await db.execute(text("UPDATE snapshots SET status='COMPLETED', item_count=:n WHERE id=:s"), {'n': items, 's': first.fence.snapshot_id})
    prior = first
    if before == 'a difference':        # it owns every hundredth item
        prior = await capture(store)
        async with store.factory.begin() as db:
            await db.execute(text(STORED.replace('generate_series(1,:items) g', 'generate_series(1,:items,100) g')),
                             dict(sid=prior.fence.snapshot_id, tenant=store.tenant, backend=store.backend, folders=FOLDERS, items=items))
            await db.execute(text("UPDATE snapshots SET status='COMPLETED', item_count=:n, overlay_base_id=:b WHERE id=:s"),
                             {'n': items, 's': prior.fence.snapshot_id, 'b': first.fence.snapshot_id})
    ledger = await capture(store)
    await fill(store, ledger, first.fence.snapshot_id, 'copy_pending', items)
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE archive_item_work SET state='export_pending' WHERE snapshot_id=:s AND external_id <= 'i000003000'"), {'s': ledger.fence.snapshot_id})
    begun = monotonic()
    assert await ledger._overlay(prior.fence.snapshot_id)
    spent = monotonic() - begun
    async with store.factory() as db:
        removed = await db.scalar(text('SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id=:s'), {'s': ledger.fence.snapshot_id})
    print(f'OVERLAY on old statistics, after {before}: {items} items, {removed} removed or changed, {spent:.1f} s')
    assert removed >= 3000 and spent < 400          # 52 s and 107 s on a busy machine; no single statement over 120 s


@pytest.mark.timeout(1800)
@pytest.mark.parametrize('answered', [True, False], ids=['list answers', 'list does not answer'])
@pytest.mark.parametrize('changes', [0, 360], ids=['unchanged', 'changed'])
async def test_a_large_archive_that_got_smaller_is_built_on_its_newest_full_copy(store, monkeypatch, changes, answered, items=859_000):
    """The fullest backup, 100 items more, is too old to be built on; the full copy after it is a day old. ``changes`` items are
    gone since, and as many are new. Needs about 4 GB of database for three times the archive."""
    copies = []
    for held, days in ((items + 100, 8), (items, 1)):
        copies.append((await capture(store)).fence.snapshot_id)
        async with store.factory.begin() as db:
            await db.execute(text(STORED), dict(sid=copies[-1], tenant=store.tenant, backend=store.backend, folders=FOLDERS, items=held))
            await db.execute(text("""UPDATE snapshots SET status='COMPLETED', item_count=:n, created_at=created_at - make_interval(days => :d)
                WHERE id=:s"""), {'n': held, 'd': days, 's': copies[-1]})
    ledger = await capture(store)
    p = {'s': ledger.fence.snapshot_id}
    await fill(store, ledger, copies[1], 'copy_pending', items)
    async with store.factory.begin() as db:
        await db.execute(text("DELETE FROM archive_item_work WHERE snapshot_id=:s AND external_id <= :last"), {**p, 'last': f'i{changes:09d}'})
        await db.execute(text("""UPDATE archive_item_work SET state='export_pending', external_id='new'||external_id WHERE snapshot_id=:s
            AND external_id > :last"""), {**p, 'last': f'i{items - changes:09d}'})
        db.add(models.ArchiveFolderWork(snapshot_id=p['s'], capture_generation=ledger.generation, scope_key='list', phase='tree', base_url=MAIN,
                                        folder_id='', state='complete' if answered else 'unresolved', evidence={}))
    async with store.factory.begin() as db:
        await db.execute(text('ANALYZE archive_item_work, snapshot_items'))
    took, engine = [], store.factory.kw['bind'].sync_engine

    @event.listens_for(engine, 'before_cursor_execute')
    def begin(conn, cursor, statement, parameters, context, many):
        context.begun = monotonic()

    @event.listens_for(engine, 'after_cursor_execute')
    def end(conn, cursor, statement, parameters, context, many):
        took.append((monotonic() - context.begun, statement))
    assert (await ledger.baseline())[0] == copies[0]
    begun = monotonic()
    assert await ledger._overlay(copies[0])
    whole = monotonic() - begun
    held = [spent for spent, statement in took if 'SELECT EXISTS (SELECT' in statement and 'NOT EXISTS (SELECT 1 FROM snapshot_items b' in statement]
    async with store.factory() as db:
        base, own, removed = (await db.execute(text("""SELECT overlay_base_id, (SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s),
            (SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id=:s) FROM snapshots WHERE id=:s"""), p)).one()
    print(f'SMALLER {items} items, {changes} gone and new, list answered={answered}: does the copy hold all {[round(t, 1) for t in held]} s, '
          f'_overlay in all {whole:.1f} s, rows {own}, removals {removed}')
    assert (base, own, removed) == (copies[1], 0, 2 * changes) and len(held) == 2 - answered and max(held) < 60


@pytest.mark.timeout(1800)
@pytest.mark.parametrize('statistics', ['fresh', 'from before'])
@pytest.mark.parametrize('form', ['a difference', 'a full copy'])
async def test_what_came_after_the_fullest_backup_of_a_large_archive_is_taken_from_the_newest_in_time(store, monkeypatch, form, statistics, items=859_000):
    """30,000 items came since the fullest backup, a few more are gone. The newest backup holds them. The full copy needs about
    4 GB of database."""
    newer = 30_000
    monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '120')
    tables = ('archive_item_work', 'archive_folder_work', 'snapshot_items', 'snapshot_overlay_removals')
    async with store.factory.begin() as db:
        for table in tables:
            await db.execute(text(f'ALTER TABLE {table} SET (autovacuum_enabled = false)'))
            await db.execute(text(f'ANALYZE {table}'))

    async def backup(first, last, count, base=None):
        sid = (await capture(store)).fence.snapshot_id
        async with store.factory.begin() as db:
            await db.execute(text(STORED.replace('generate_series(1,:items) g', 'generate_series(CAST(:first AS integer),CAST(:last AS integer)) g')),
                             dict(sid=sid, tenant=store.tenant, backend=store.backend, folders=FOLDERS, first=first, last=last))
            await db.execute(text("UPDATE snapshots SET status='COMPLETED', item_count=:n, overlay_base_id=:b WHERE id=:s"), {'n': count, 's': sid, 'b': base})
        return sid
    kept = newer + 101                                          # the first item that is still there
    fullest = await backup(1, items + 100, items + 100)
    if form == 'a full copy':
        newest = await backup(kept, items + 100 + newer, items)
    else:
        newest = await backup(items + 101, items + 100 + newer, items, base=fullest)
        async with store.factory.begin() as db:
            await db.execute(text("""INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) SELECT :s, item_type, external_id
                FROM snapshot_items WHERE snapshot_id=:b AND external_id < :kept"""), {'s': newest, 'b': fullest, 'kept': f'i{kept:09d}'})
    ledger = await capture(store)
    p = {'s': ledger.fence.snapshot_id}
    await fill(store, ledger, fullest, 'copy_pending', items)
    async with store.factory.begin() as db:
        await db.execute(text("DELETE FROM archive_item_work WHERE snapshot_id=:s AND external_id < :kept"), {**p, 'kept': f'i{kept:09d}'})
        await db.execute(text(OBSERVED.replace(':state', "'export_pending'") + ' AND s.external_id > :last'),
                         dict(sid=p['s'], gen=ledger.generation, base=newest, last=f'i{items + 100:09d}'))
        if statistics == 'fresh':
            for table in tables:
                await db.execute(text(f'ANALYZE {table}'))
    counted = """SELECT (SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s), (SELECT count(*) FROM archive_item_work WHERE snapshot_id=:s AND state='export_pending'),
        (SELECT count(*) FROM archive_item_work WHERE snapshot_id=:s), (SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id=:s)"""
    async with store.factory() as db:
        assert (await db.execute(text(counted), p)).one() == (0, newer, items, 0)
    assert (await ledger.baseline())[0] == fullest
    begun = monotonic()
    await ledger._take_from_newest(fullest)
    spent = monotonic() - begun
    async with store.factory() as db:
        assert (await db.execute(text(counted), p)).one() == (newer, 0, items, 0)
    begun = monotonic()
    assert await ledger._overlay(fullest)
    async with store.factory() as db:
        own, _, _, removed = (await db.execute(text(counted), p)).one()
    print(f'NEWER {items} items, {newer} newer than the fullest backup, newest={form}, statistics {statistics}: taken over in {spent:.1f} s, '
          f'then _overlay {monotonic() - begun:.1f} s, rows {own}, removals {removed}, left to export 0 of {newer}')
    assert (own, removed) == (newer, newer + 100) and spent < 120
