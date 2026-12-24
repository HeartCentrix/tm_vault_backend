"""TM 2026-12-22: archive census rows are pruned after a run and worker logs rotate, so each archive run keeps
its gap folders' facts (no names) and its ANALYZE/classify timings on the snapshot."""
import json

import pytest

from test_archive_receipt_regressions import worker_module  # noqa: F401  (fixture)
from test_archive_runner_postgres import store  # noqa: F401  (fixture)
from test_archive_tm_gaps_postgres import Tm, finish

pytestmark = pytest.mark.integration


async def test_archive_run_keeps_every_gap_folders_facts_without_names(store, monkeypatch, worker_module):
    """TM C/D every cycle: which folders, what Microsoft answered on each read, which check rejected the count
    re-read, whether the folder lives at another mailbox than the listing that named it. The census rows are
    pruned after the run; the snapshot keeps these."""
    _, snapshot, _ = await finish(store, monkeypatch, worker_module, Tm('404'))
    facts = snapshot.extra_data['archive_folder_diagnostics']
    assert facts['total'] == len(facts['folders']) == 2
    for row in facts['folders']:
        assert (row['http_status'], row['code'], row['inner_code'], row['recorded_as']) == (
            404, 'ErrorItemNotFound', 'folderGone', 'archive_folder_gone')
    row = next(f for f in facts['folders'] if f['phase'] == 'items')       # its child folders are asked for where it was listed
    assert row['parent_route_differs'] is True and row['explicit_route'] is True and row['depth'] == 2
    assert row['scope'] and row['missing_reads'] >= 2
    assert 'Jane' not in json.dumps(facts) and 'Archive' not in json.dumps(facts) and 'path' not in row


async def test_archive_count_gap_facts_name_the_rejecting_check(store, monkeypatch, worker_module):
    _, snapshot, _ = await finish(store, monkeypatch, worker_module, Tm('C13'))
    row = snapshot.extra_data['archive_folder_diagnostics']['folders'][0]
    assert row['gap'] == 'count_metadata_unavailable' and row['metadata_validation'] == 'count proof id differs'
    assert row['delta_reason'] == 'observation_missing_or_changed' and row['folder_type'] == 'IPF.Note'
    assert (row['declared'], row['observed']) == (3, 2) and 'recorded_as' not in row


async def test_archive_run_records_analyze_and_classify_timings(store, monkeypatch, worker_module):
    _, snapshot, _ = await finish(store, monkeypatch, worker_module, Tm('D'))
    ops = {e['op']: e for e in snapshot.extra_data['archive_sql']}
    assert ops['analyze']['result'] == 'ok' and ops['analyze']['s'] >= 0
    assert ops['classify']['result'] == 'ok' and ops['classify']['pages'] >= 1 and ops['classify']['items'] >= 2
