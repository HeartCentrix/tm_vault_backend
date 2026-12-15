"""A hidden archive folder can appear only in a complete folder delta."""
from unittest.mock import AsyncMock

import pytest

from shared.archive_capture import ArchivePageError, reconcile_archive_root
from shared.provider_admission import ProviderDeferred
from shared.provider_read import ProviderReadError

BASE = 'https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:Demo/folders'
DELTA = BASE + '/delta'
NEXT = DELTA + '?page=2'
FINAL = DELTA + '?after=2'
SCOPE = dict(phase='root', base_url=BASE, page_ordinal=0)
VISIBLE = dict(id='visible', parentFolderId='root')
OTHER = dict(id='missing', parentFolderId='root', displayName='Files', isHidden=True)
PAGE = {'value': [VISIBLE]}
PARENT = dict(id='root', childFolderCount=2)


async def repair(*parts, info=PARENT):
    async def get(url, params=None, *, on_page=None, on_activity=None):
        if url == BASE + '/root':
            return info
        assert url == DELTA and params == {'includeHiddenFolders': 'true'}
        for i, part in enumerate(parts):
            await on_page(part, NEXT if i else DELTA)

    graph = AsyncMock()
    graph._get.side_effect = get
    return await reconcile_archive_root(graph, SCOPE, PAGE, None)


async def test_only_final_same_parent_live_rows_are_added():
    first = {'value': [VISIBLE, {**OTHER, 'displayName': 'old'},
                       dict(id='departed', parentFolderId='root')], '@odata.nextLink': NEXT}
    last = {'value': [dict(id='departed', **{'@removed': {}}), OTHER,
                      dict(id='nested', parentFolderId='missing')], '@odata.deltaLink': FINAL}
    result = await repair(first, last)
    assert result == {'value': [VISIBLE, OTHER]}
    assert PAGE == {'value': [VISIBLE]}


@pytest.mark.parametrize('last', [
    {'value': [VISIBLE, OTHER]},
    {'value': [VISIBLE, OTHER], '@odata.nextLink': NEXT, '@odata.deltaLink': FINAL},
    {'value': [VISIBLE, OTHER], '@odata.nextLink': NEXT},
    {'value': [VISIBLE, OTHER], '@odata.deltaLink': FINAL.replace('Demo', 'Other')},
    {'value': [VISIBLE, OTHER], '@odata.nextLink': NEXT.replace('graph.microsoft.com', 'wrong.invalid')},
    {'value': [VISIBLE, {**OTHER, 'parentMailboxUrl': BASE.rsplit('/', 1)[0] + '2'}], '@odata.deltaLink': FINAL},
    {'value': [VISIBLE, {**OTHER, '@removed': {}}], '@odata.deltaLink': FINAL},
    {'value': [OTHER, dict(id='extra', parentFolderId='root')], '@odata.deltaLink': FINAL},
    {'value': [VISIBLE, {'id': []}], '@odata.deltaLink': FINAL},
    {'value': None, '@odata.deltaLink': FINAL},
])
async def test_reject_incomplete_shifted_or_cyclic_evidence(last):
    with pytest.raises(ArchivePageError):
        await repair({'value': [], '@odata.nextLink': NEXT}, last)


@pytest.mark.parametrize('scope,page', [
    ({**SCOPE, 'phase': 'items'}, PAGE),
    ({**SCOPE, 'page_ordinal': 1}, PAGE),
    (SCOPE, {**PAGE, '@odata.nextLink': BASE + '?skip=x'}),
    (SCOPE, {'value': [VISIBLE, {**OTHER, 'parentFolderId': 'elsewhere'}]}),
    (SCOPE, {'value': [{'id': 'other'}]}),
    (SCOPE, {'value': []}),
])
async def test_dont_infer_parent_total_from_partial_or_unrelated_scope(scope, page):
    graph = AsyncMock()
    assert await reconcile_archive_root(graph, scope, page, None) is page
    graph._get.assert_not_awaited()


async def test_no_delta_when_parent_matches():
    graph = AsyncMock()
    graph._get.return_value = dict(id='root', childFolderCount=1)
    assert await reconcile_archive_root(graph, SCOPE, PAGE, None) is PAGE
    graph._get.assert_awaited_once()


@pytest.mark.parametrize('value', [None, {}, dict(id='different', childFolderCount=1),
                                   dict(id='root', childFolderCount=False),
                                   dict(id='root', childFolderCount=0)])
async def test_reject_wrong_parent_evidence(value):
    with pytest.raises(ArchivePageError):
        await repair(info=value)


async def test_secondary_denial_is_not_an_inaccessible_root():
    graph = AsyncMock()
    graph._get.side_effect = [PARENT, ProviderReadError('permission', status=403)]
    with pytest.raises(ArchivePageError):
        await reconcile_archive_root(graph, SCOPE, PAGE, None)


async def test_retry_after_survives_the_extra_check():
    graph = AsyncMock()
    graph._get.side_effect = ProviderDeferred(None, 9, status=429)
    with pytest.raises(ProviderDeferred) as exc:
        await reconcile_archive_root(graph, SCOPE, PAGE, None)
    assert exc.value.retry_after == 9
