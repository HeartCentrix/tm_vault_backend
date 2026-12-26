import os
os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
import asyncio
from contextlib import asynccontextmanager
import httpx
import pytest
from shared.archive_provider import export_items, ArchiveExportOversize

URL = 'https://graph.microsoft.com/beta/admin/exchange/mailboxes/Primary/exportItems'


class Body(httpx.AsyncByteStream):
    def __init__(self):
        self.reads = 0
        self.closed = False

    async def __aiter__(self):
        for _ in range(100):
            self.reads += 1
            yield b'x' * 65536

    async def aclose(self):
        self.closed = True


async def test_stream_stops_at_byte_ceiling_and_releases_admission():
    body = Body()
    class Graph:
        active = False
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self, *args, **kwargs):
            self.active = True
            try: yield
            finally: self.active = False
        @asynccontextmanager
        async def _http_session(self):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, stream=body))) as client:
                yield client
    graph = Graph()
    with pytest.raises(ArchiveExportOversize):
        await export_items(graph, URL, ['one'], timeout=10, byte_limit=65536)
    assert body.reads == 2 and body.closed and not graph.active


async def test_long_retry_after_is_preserved_and_no_resource_is_held(monkeypatch):
    from shared.provider_read import ProviderReadError
    class Graph:
        active = False
        requests = 0
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self, *args, **kwargs):
            self.active = True
            try: yield
            finally: self.active = False
        @asynccontextmanager
        async def _http_session(self):
            def respond(request):
                self.requests += 1
                return httpx.Response(429, headers={'Retry-After': '600'})
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                yield client
    graph = Graph()
    async def sleep(delay):
        pytest.fail('long provider cooldown must be returned to durable owner')
    monkeypatch.setattr('shared.archive_provider.asyncio.sleep', sleep)
    with pytest.raises(ProviderReadError) as raised:
        await export_items(graph, URL, ['one'], timeout=10)
    assert raised.value.retry_after == 600
    assert graph.requests == 1 and not graph.active


async def test_a_throttled_export_hands_the_provider_turn_back_and_fails_no_item(monkeypatch):
    """The archive runner settles (ProviderReadError, ValueError, HTTPError) as failed items; a throttle that
    outlasts this read's short budget must pass it by as the turn's hand-back."""
    from types import SimpleNamespace
    from uuid import uuid4
    from shared import provider_runtime as runtime
    class Graph:
        client_id, tenant_id = 'app', 'tenant'
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self, *args, **kwargs): yield
        @asynccontextmanager
        async def _http_session(self):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(429))) as client:
                yield client
    async def sleep(delay): pass
    monkeypatch.setattr('shared.archive_provider.asyncio.sleep', sleep)
    marker = runtime._EXECUTION.set(runtime.ProviderExecution(None, SimpleNamespace(work_id=uuid4())))
    try:
        with pytest.raises(runtime.ProviderTurnDeferred) as raised:
            await export_items(Graph(), URL, ['one'], timeout=10)
    finally:
        runtime._EXECUTION.reset(marker)
    assert not isinstance(raised.value, Exception)


async def test_export_auth_refresh_and_redirects_are_explicit_and_bounded():
    calls = []
    class Graph:
        _access_token = 'old'
        async def _get_token(self): return self._access_token or 'fresh'
        @asynccontextmanager
        async def _admit_data_request(self, *args, **kwargs): yield
        @asynccontextmanager
        async def _http_session(self):
            def respond(request):
                calls.append((str(request.url), request.headers['Authorization']))
                if len(calls) == 1:
                    return httpx.Response(401)
                if len(calls) == 2:
                    return httpx.Response(308, headers={'Location': URL.replace('Primary', 'CaseSensitive')})
                return httpx.Response(200, json={'value': [{'itemId': 'one', 'data': 'YWJj', 'changeKey': 'a'}]})
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                yield client
    result = await export_items(Graph(), URL, ['one'], timeout=10)
    assert result['value'][0]['itemId'] == 'one'
    assert calls[1][1] == 'Bearer fresh'
    assert calls[-1][0].endswith('/CaseSensitive/exportItems')


async def test_external_redirect_is_rejected_before_credentialed_request():
    calls = []
    class Graph:
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self, *args, **kwargs): yield
        @asynccontextmanager
        async def _http_session(self):
            def respond(request):
                calls.append(request.url)
                return httpx.Response(308, headers={'Location': 'https://evil.invalid/beta/admin/exchange/mailboxes/X/exportItems'})
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                yield client
    with pytest.raises(ValueError, match='route'):
        await export_items(Graph(), URL, ['one'], timeout=10)
    assert len(calls) == 1


async def test_large_singleton_spools_through_receipt_lifetime_and_cleans_up():
    import base64
    import hashlib
    from pathlib import Path
    from shared.archive_provider import export_items_spooled
    from shared.archive_spool import SpooledArchiveData
    block = b'abc' * 16384
    encoded = base64.b64encode(block)
    class LargeBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'{"value":[{"itemId":"large","changeKey":"v1","data":"'
            for _ in range(512):
                yield encoded
            yield b'"}]}'
    class Graph:
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self, *args, **kwargs): yield
        @asynccontextmanager
        async def _http_session(self):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, stream=LargeBody()))) as client:
                yield client
    async with export_items_spooled(Graph(), URL, ['large'], timeout=10) as response:
        data = response['value'][0]['data']
        assert isinstance(data, SpooledArchiveData)
        assert data.size == len(block) * 512 > 16 * 1024 * 1024
        path = Path(data.path)
        assert path.exists()
        expected = hashlib.sha256()
        for _ in range(512):
            expected.update(block)
        assert data.sha256 == expected.hexdigest()
    assert not path.exists()


async def test_owned_export_long_cooldown_yields_after_releasing_http(monkeypatch):
    from types import SimpleNamespace
    from shared import provider_runtime as runtime
    graph = SimpleNamespace(tenant_id='tenant', client_id='app', active=False)
    async def token(): return 'synthetic'
    @asynccontextmanager
    async def admit(*a, **kw):
        graph.active = True
        try: yield
        finally: graph.active = False
    @asynccontextmanager
    async def http():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:
                httpx.Response(429, headers={'Retry-After': '600'}))) as client:
            yield client
    graph._get_token, graph._admit_data_request, graph._http_session = token, admit, http
    execution = runtime.ProviderExecution(None, None)
    marker = runtime._EXECUTION.set(execution)
    try:
        with pytest.raises(runtime.ProviderTurnDeferred):
            await export_items(graph, URL, ['one'], timeout=10)
        assert execution.deferred.retry_after == 600
        assert execution.deferred.context.workload == 'exchange'
        assert not graph.active
    finally:
        runtime._EXECUTION.reset(marker)

async def test_spooled_export_reserves_metadata_and_upload_until_receipt_without_nested_wait(monkeypatch):
    from shared import provider_runtime as runtime
    from shared.archive_provider import export_items_spooled
    from shared.storage.file_upload import file_upload_capacity
    budget = runtime.ExecutionBudget(resident_bytes=64*1024*1024)
    monkeypatch.setattr(runtime, '_budget', budget)
    class Graph:
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self,*a,**kw): yield
        @asynccontextmanager
        async def _http_session(self):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:
                httpx.Response(200,json={'value':[{'itemId':'one','data':'YWJj'}]}))) as client: yield client
    async with export_items_spooled(Graph(),URL,['one'],timeout=10):
        assert 0 < budget.used_bytes <= budget.resident_bytes
        _, amount = file_upload_capacity(100,extra_bytes=8*1024*1024)
        assert amount < budget.used_bytes
        async with asyncio.timeout(1), runtime.storage_buffer_budget(amount):
            pass
    assert budget.used_bytes == 0

async def test_spooled_export_releases_buffers_before_transport_backoff(monkeypatch):
    from shared import provider_runtime as runtime
    from shared.archive_provider import export_items_spooled
    budget = runtime.ExecutionBudget()
    monkeypatch.setattr(runtime,'_budget',budget)
    calls, waits = [], []
    class Broken(httpx.AsyncByteStream):
        async def __aiter__(self):
            assert budget.used_bytes > 0
            yield b'{"value":['
            raise httpx.ReadError('synthetic')
    class Graph:
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self,*a,**kw): yield
        @asynccontextmanager
        async def _http_session(self):
            def respond(r):
                calls.append(r)
                return httpx.Response(200,stream=Broken()) if len(calls)==1 else httpx.Response(200,json={'value':[]})
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client: yield client
    async def pause(delay):
        assert budget.used_bytes == 0
        waits.append(delay)
    monkeypatch.setattr('shared.archive_provider.asyncio.sleep',pause)
    async with export_items_spooled(Graph(),URL,['one'],timeout=10) as response:
        assert response == {'value':[]}
    assert len(calls)==2 and len(waits)==1 and budget.used_bytes==0

async def test_spool_directory_failure_releases_reserved_buffers(monkeypatch):
    from shared import provider_runtime as runtime
    from shared.archive_provider import export_items_spooled
    import tempfile
    budget = runtime.ExecutionBudget()
    monkeypatch.setattr(runtime,'_budget',budget)
    original = tempfile.TemporaryDirectory
    def directory(*args,**kwargs):
        if kwargs.get('prefix') == 'attempt-': raise OSError('synthetic no space')
        return original(*args,**kwargs)
    monkeypatch.setattr(tempfile,'TemporaryDirectory',directory)
    class Graph:
        async def _get_token(self): return 'synthetic'
        @asynccontextmanager
        async def _admit_data_request(self,*a,**kw): yield
        @asynccontextmanager
        async def _http_session(self):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:
                httpx.Response(200,json={'value':[]}))) as client: yield client
    with pytest.raises(OSError):
        async with export_items_spooled(Graph(),URL,['one'],timeout=10): pass
    assert budget.used_bytes == 0


async def test_truncated_export_body_is_retried_within_the_bounded_budget(monkeypatch):
    # A 69 MB item whose body ended inside its JSON data string failed on the first read.
    from shared.archive_provider import export_items_spooled
    from shared.provider_read import ProviderReadError
    calls = []
    def graph(good_after):
        class Cut(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'{"value":[{"itemId":"big","changeKey":"v1","data":"QUJD'
        class Graph:
            async def _get_token(self): return 'synthetic'
            @asynccontextmanager
            async def _admit_data_request(self,*a,**kw): yield
            @asynccontextmanager
            async def _http_session(self):
                def respond(r):
                    calls.append(r)
                    return httpx.Response(200,stream=Cut()) if len(calls) <= good_after else httpx.Response(200,json={'value':[]})
                async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client: yield client
        return Graph()
    async def pause(delay): pass
    monkeypatch.setattr('shared.archive_provider.asyncio.sleep',pause)
    async with export_items_spooled(graph(1),URL,['big'],timeout=10) as response:
        assert response == {'value':[]}
    assert len(calls) == 2
    calls.clear()
    with pytest.raises(ProviderReadError) as raised:
        async with export_items_spooled(graph(99),URL,['big'],timeout=10): pass
    assert raised.value.stage == 'archive_export_truncated' and len(calls) == 4


@pytest.mark.parametrize('code, busy', [
    # documented EWS names (never provoked live): learn.microsoft.com/exchange/client-developer/web-service-reference/responsecode
    ('ErrorServerBusy', True), ('ErrorInsufficientResources', True), ('ErrorMailboxStoreUnavailable', True),
    ('ErrorTimeoutExpired', True), ('ErrorExceededConnectionCount', True), ('ErrorInternalServerTransientError', True),
    ('ErrorBatchProcessingStopped', True), ('ErrorMailboxMoveInProgress', True), ('ErrorConnectionFailed', True),
    ('ErrorADUnavailable', True), ('ServerBusy', True), ('Microsoft.Exchange.Data.Storage.ServerBusyException', True),
    # seen live on other Exchange routes
    ('ApplicationThrottled', True), ('ErrorTooManyObjectsOpened', True), ('TooManyRequests', True),
    # seen live on exportItems
    ('ItemNotFound', False), ('Microsoft.M365.Core.IdSerialization.InvalidIdMalformedException', False),
    ('System.ArgumentException', False),
    ('ErrorItemCorrupt', False), ('ErrorInternalServerError', False), ('ErrorAccessDenied', False),
    ('ErrorInvalidIdTooManyAttachmentLevels', False), ('ErrorFreeBusyGenerationFailed', False), (None, False),
])
def test_an_items_error_code_says_later_or_no(code, busy):
    from shared.archive_provider import item_error
    assert item_error({'code': code, 'message': 'x'}) == (code, None, busy)
    assert item_error({'code': 'generic', 'innerError': {'code': code}}) == ('generic', code, busy)


def test_an_items_error_never_carries_its_message_or_an_unsafe_code():
    from shared.archive_provider import item_error
    assert item_error({'code': 'has spaces and a subject', 'message': 'subject'}) == (None, None, False)
    assert item_error('text') == item_error(None) == (None, None, False)


BROKEN = {
    'archive_export_truncated': b'{"value":[{"itemId":"a","changeKey":"v1","data":"QUJD',
    'archive_export_invalid_base64': b'{"value":[{"itemId":"a","data":"QUJD{"error":{"code":"ErrorTimeoutExpired","message":"a subject"}}',
    'archive_export_malformed_envelope': b'{"value":[{"itemId":"a","data":"QUJD"}',
}


def _answers(monkeypatch, *bodies):
    """A graph that answers with ``bodies`` in turn, then with an empty list; the ids and waits it saw."""
    asked, waits = [], []

    class Graph:
        async def _get_token(self): return 'synthetic'

        @asynccontextmanager
        async def _admit_data_request(self, *a, **kw): yield

        @asynccontextmanager
        async def _http_session(self):
            def respond(request):
                import json
                asked.append(json.loads(request.content)['itemIds'])
                body = bodies[len(asked) - 1] if len(asked) <= len(bodies) else b'{"value":[]}'
                return httpx.Response(200, content=body)
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client: yield client

    async def pause(delay): waits.append(delay)
    monkeypatch.setattr('shared.archive_provider.asyncio.sleep', pause)
    return Graph(), asked, waits


@pytest.mark.parametrize('stage', BROKEN)
async def test_a_broken_answer_for_one_item_is_asked_again_and_then_fails(monkeypatch, caplog, stage):
    from shared.archive_provider import export_items_spooled
    from shared.provider_read import ProviderReadError
    graph, asked, waits = _answers(monkeypatch, BROKEN[stage])
    async with export_items_spooled(graph, URL, ['a'], timeout=10) as response:
        assert response == {'value': []}
    assert len(asked) == 2 and waits == [2]
    graph, asked, waits = _answers(monkeypatch, *[BROKEN[stage]] * 9)
    with pytest.raises(ProviderReadError) as raised:
        async with export_items_spooled(graph, URL, ['a'], timeout=10): pass
    assert raised.value.stage == stage and len(asked) == 4
    line = [r.getMessage() for r in caplog.records if 'archive_export_broken' in r.getMessage()][0]
    assert f'stage={stage}' in line and f'received={len(BROKEN[stage])}' in line and f'announced={len(BROKEN[stage])}' in line
    assert 'subject' not in caplog.text and 'QUJD' not in caplog.text


@pytest.mark.parametrize('stage', BROKEN)
async def test_a_broken_answer_for_several_items_is_given_back_at_once_to_be_split(monkeypatch, stage):
    """Never as the turn's hand-back: the caller asks for fewer items."""
    from types import SimpleNamespace
    from uuid import uuid4
    from shared import provider_runtime as runtime
    from shared.archive_provider import BrokenExport, export_items_spooled
    graph, asked, waits = _answers(monkeypatch, *[BROKEN[stage]] * 9)
    marker = runtime._EXECUTION.set(runtime.ProviderExecution(None, SimpleNamespace(work_id=uuid4())))
    try:
        for ids, calls in ((['a', 'b'], 1), (['a'], 5)):
            with pytest.raises(BrokenExport) as raised:
                async with export_items_spooled(graph, URL, ids, timeout=10): pass
            assert raised.value.stage == stage and len(asked) == calls
    finally:
        runtime._EXECUTION.reset(marker)
