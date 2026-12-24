"""TM 2026-12-21 archive gaps (users C and D PARTIAL every incremental), through the real worker run,
final gate and terminal publish. A gap settles (COMPLETED, recorded on the snapshot and shown by the
Activity API) only when Microsoft gave the same answer to every read of this run:
- D: a Conversation History folder declares 1 child folder, both childFolders listings and Microsoft's
  own complete childFolders/delta return none (delta reason incomplete_delta), the count re-read fails
  without an HTTP status;
- C: an imported '... - Archive/Archive' folder whose items (at the mailbox that holds it) and childFolders
  (at the one that listed it) answer 404 on every read.
C's 13 IPF.Note count gaps (re-read failing without a status, delta inconclusive:
observation_missing_or_changed) stay PARTIAL, as does any 5xx or status-less listing failure."""
import logging

import httpx
import pytest
from sqlalchemy import text

from test_archive_capture_postgres import BASE
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import Source, run, store

pytestmark = pytest.mark.integration

OTHER = 'https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:Aux/folders'


def _http(status, url):
    response = httpx.Response(status, request=httpx.Request('GET', url), json={'error': {
        'code': 'ErrorItemNotFound', 'message': 'not found', 'innerError': {'code': 'folderGone'}}})
    return httpx.HTTPStatusError(f'{status}', request=response.request, response=response)


class Tm(Source):
    """Inbox (2 items) plus one TM shape under the archive root.
    shape 'D': Conversation History declares 1 child; listings and delta return none.
    shape 'C13': folder declares 3 children, lists 2; the delta sees a listed child with other counts.
    shape '404' / '500' / 'timeout': '... - Archive/Archive' (route MBX:Aux) fails every listing that way.
    metadata: how GET {base}/{id} fails ('alias': answers another id; 'timeout': ReadTimeout)."""

    def __init__(self, shape, metadata='alias'):
        super().__init__(count=2)
        self.shape, self.metadata, self.listings = shape, metadata, 0

    def _folder(self):
        if self.shape == 'D':
            return {'id': 'conv', 'displayName': 'Conversation History', 'childFolderCount': 1,
                    'totalItemCount': 0, 'type': 'IPF.Note.Microsoft.Conversation'}
        if self.shape == 'C13':
            return {'id': 'p', 'displayName': 'Projects', 'childFolderCount': 3, 'totalItemCount': 0, 'type': 'IPF.Note'}
        return {'id': 'arch', 'displayName': 'Jane - Archive', 'childFolderCount': 1, 'totalItemCount': 0}

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        kids = [{'id': 'k1', 'displayName': 'A', 'childFolderCount': 0, 'totalItemCount': 0, 'parentFolderId': 'p'},
                {'id': 'k2', 'displayName': 'B', 'childFolderCount': 0, 'totalItemCount': 0, 'parentFolderId': 'p'}]
        if on_page is None:   # the folder's count re-read
            if self.metadata == 'timeout':
                raise httpx.ReadTimeout('timed out')
            return {'id': url.rsplit('/', 1)[-1] + '-alias', 'childFolderCount': 1, 'totalItemCount': 0}
        if url == BASE + '/delta':     # the main archive's list of all folders names nothing new
            return await on_page({'value': [], '@odata.deltaLink': url + '?$deltatoken=end'}, url)
        if url == OTHER:   # the auxiliary mailbox 'aa' names is walked as its own location
            return await on_page({'value': []}, url)
        if url == BASE:
            inbox = {'id': 'inbox', 'displayName': 'Inbox', 'childFolderCount': 0, 'totalItemCount': 2}
            return await on_page({'value': [inbox, self._folder()]}, url)
        if url == BASE + '/arch/childFolders':
            return await on_page({'value': [{'id': 'aa', 'displayName': 'Archive', 'childFolderCount': 2,
                                             'totalItemCount': 0, 'parentMailboxUrl': OTHER[:-len('/folders')]}]}, url)
        if url in (OTHER + '/aa/items', BASE + '/aa/childFolders'):
            self.listings += 1
            if self.shape == 'timeout':
                raise httpx.ReadTimeout('timed out')
            raise _http(int(self.shape), url)
        if url.endswith('/childFolders/delta'):
            final = {'@odata.deltaLink': url + '?$deltatoken=end'}
            if self.shape == 'C13':
                return await on_page({'value': [dict(kids[0], totalItemCount=5), kids[1]], **final}, url)
            return await on_page({'value': [], **final}, url)
        if url.endswith('/childFolders'):
            return await on_page({'value': kids if url == BASE + '/p/childFolders' else []}, url)
        if url.endswith('/items') and not url.endswith('/inbox/items'):
            return await on_page({'value': []}, url)
        return await super()._get(url, params, on_activity, on_page=on_page)


async def finish(store, monkeypatch, worker_module, source):
    result, snapshot, _ = await run(store, monkeypatch, source)
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'archive-tm-gaps'
    assert await worker._complete_archive_snapshot(snapshot, result)
    from shared.batch_rollup import SNAPSHOT_ISSUE_SQL, snapshot_issue_details
    async with store.factory() as db:
        issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT status, extra_data FROM snapshots "
                                     "WHERE id=:s) ps"), {'s': snapshot.id})
    return result, snapshot, snapshot_issue_details(issue, None)


@pytest.mark.parametrize('metadata', ['alias', 'timeout'])
async def test_d_child_folder_microsoft_counts_but_never_lists_settles_recorded(store, monkeypatch, worker_module, metadata):
    result, snapshot, api = await finish(store, monkeypatch, worker_module, Tm('D', metadata))
    assert result['files_failed'] == 0 and result['item_count'] == 2
    assert snapshot.status.value == 'COMPLETED'
    note = snapshot.extra_data['archive_provider_gaps']['archive_count_unverified']
    assert note['count'] == 1 and note['status'] is None and note['missing'] == 1
    assert note['paths'] == ['/Conversation History'] and note['delta'] == 'incomplete_delta'
    assert api['archiveProviderGaps'] == [{'kind': 'archive_count_unverified', 'side': 'microsoft', 'reason': note['reason'], 'folders': 1,
                                           'httpStatus': None, 'code': None, 'missing': 1,
                                           'paths': ['/Conversation History']}]
    assert 'archiveGaps' not in api


async def test_c_archive_archive_folder_answering_404_on_every_read_settles_recorded(store, monkeypatch, worker_module):
    source = Tm('404')
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert source.listings >= 4                   # items + childFolders, each read and re-read, every run
    assert result['files_failed'] == 0 and snapshot.status.value == 'COMPLETED'
    note = snapshot.extra_data['archive_provider_gaps']['archive_folder_gone']
    assert (note['count'], note['status'], note['code']) == (1, 404, 'ErrorItemNotFound')
    assert note['paths'] == ['/Jane - Archive/Archive']
    assert api['archiveProviderGaps'][0]['httpStatus'] == 404


@pytest.mark.parametrize('shape', ['500', 'timeout'])
async def test_a_listing_failing_5xx_or_without_status_stays_partial(store, monkeypatch, worker_module, shape):
    result, snapshot, api = await finish(store, monkeypatch, worker_module, Tm(shape))
    assert result['files_failed'] == 2 and snapshot.status.value == 'PARTIAL'
    assert 'archive_provider_gaps' not in snapshot.extra_data and 'archiveProviderGaps' not in api


async def test_c_count_gap_with_an_inconclusive_delta_stays_partial_and_logs_why(store, monkeypatch, worker_module, caplog):
    with caplog.at_level(logging.INFO, logger='shared.archive_diagnostics'):
        result, snapshot, api = await finish(store, monkeypatch, worker_module, Tm('C13'))
    assert result['files_failed'] == 1 and snapshot.status.value == 'PARTIAL'
    assert 'archive_provider_gaps' not in snapshot.extra_data
    final = [line for line in caplog.messages if 'archive_folder_gap' in line and '"post_repair"' in line]
    assert len(final) == 1
    assert '"gap":"count_metadata_unavailable"' in final[0]
    assert '"delta_reason":"observation_missing_or_changed"' in final[0]
    assert '"metadata_error_type":"ArchivePageError"' in final[0]
    assert '"metadata_validation":"count proof id differs"' in final[0]


async def test_c_404_listing_failure_lines_carry_status_code_and_inner_code(store, monkeypatch, worker_module, caplog):
    with caplog.at_level(logging.INFO, logger='shared.archive_diagnostics'):
        await finish(store, monkeypatch, worker_module, Tm('404'))
    lines = [line for line in caplog.messages if 'archive_folder_gap' in line and '"http_status":404' in line]
    assert lines and all('"code":"ErrorItemNotFound"' in line and '"inner_code":"folderGone"' in line for line in lines)
    assert any('"recorded_as":"archive_folder_gone"' in line for line in lines)
    assert not any('not found' in line for line in lines)   # Microsoft's message text is never logged
