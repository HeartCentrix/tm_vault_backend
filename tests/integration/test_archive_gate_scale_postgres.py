"""The final gate of an archive over three mailboxes, 1,000 folders and 1.1 million items, next to the build before it
(de18e14b) on the same rows. Run only against a disposable PostgreSQL instance: TMVAULT_REPEAT_SCALE=1."""
import os
from time import monotonic

import pytest
from sqlalchemy import text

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
    SELECT :sid, :gen, f.scope_key, 1, s.external_id, f.base_url, f.folder_id, 'a', 'IPM.Note', 3, f.display_path, 1, 'stored', s.id,
        json_build_object('kind','export','change_key','a','hash',s.content_hash,'size',3,'blob_path',s.blob_path,'backend_id',s.backend_id::text,
            'encryption_key_id',NULL,'backup_version',1)
    FROM snapshot_items s JOIN archive_folder_work f ON f.snapshot_id=:sid AND f.phase='items' AND f.folder_id=s.parent_external_id WHERE s.snapshot_id=:sid"""


@pytest.mark.timeout(1800)
async def test_the_final_gate_of_a_large_archive_costs_what_it_did(store, monkeypatch):
    ledger = await capture(store)
    p = dict(sid=ledger.fence.snapshot_id, gen=ledger.generation, main=MAIN, aux1=AUX1, aux2=AUX2, folders=FOLDERS, items=ITEMS,
             tenant=store.tenant, backend=store.backend, root=archive_capture.digest(MAIN, '', 'root'))

    def used(sql):
        return {k: v for k, v in p.items() if f':{k}' in sql}
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE archive_folder_work SET state='complete', terminal_page=true WHERE snapshot_id=:sid"), used(':sid'))
        for sql in (ROWS, STORED, OBSERVED):
            await db.execute(text(sql), used(sql))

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
            assert (await db.execute(text(archive_capture._FINAL_GATE), used(':sid :gen'))).one() == (True, 0)
            alone.append(monotonic() - start)
    print(f'GATE de18e14b={[round(t, 2) for t in old]} this={[round(t, 2) for t in new]} new statement={[round(t, 4) for t in alone]}')
    assert min(alone) < 1 and min(new) <= 1.2 * min(old)
