"""Archive export read adapter with an actual streamed response-byte ceiling."""
from __future__ import annotations

import asyncio
import json
import re
from contextlib import AsyncExitStack, asynccontextmanager
import tempfile
from urllib.parse import urlsplit

import httpx

from shared.archive_capture import canonical_base, ArchivePageError
from shared.provider_read import ProviderReadBudget, ProviderReadError, _identifier


class ArchiveExportOversize(ProviderReadError):
    def __init__(self):
        super().__init__('export_response_byte_limit')


# An item's error code that means "later": Exchange or its store busy, a connection lost, the mailbox moving. The names are
# Exchange's (learn.microsoft.com/exchange/client-developer/web-service-reference/responsecode), which exportItems passes
# on with or without "Error", or as a .NET exception name. No such code was provoked live; ItemNotFound,
# ...InvalidIdMalformedException and System.ArgumentException were (2026-12-22): refusals, like any code not named here.
_LATER = re.compile(r'serverbusy|transient|time-?d?out|throttl|unavailable|toomany(requests|objectsopened|connections)'
                    r'|exceededconnectioncount|insufficientresources|batchprocessingstopped|moveinprogress|intransit'
                    r'|connectionfailed', re.I)


def item_error(error):
    """(code, inner code, later) of the ``error`` exportItems gives one item in its 200 answer. ``later``: the item was
    not refused, ask again. Never the message: it can hold routes and names."""
    error = error if isinstance(error, dict) else {}
    inner = error.get('innerError') or error.get('innererror')
    code, inner = _identifier(error.get('code')), _identifier(inner.get('code') if isinstance(inner, dict) else None)
    return code, inner, any(c and _LATER.search(c) for c in (code, inner))


def export_base(url, expected):
    if not isinstance(url, str) or not url.endswith('/exportItems'):
        raise ArchivePageError('invalid archive export route')
    return canonical_base(url[:-len('/exportItems')] + '/folders', expected=expected)


async def _request_export(graph, url, ids, *, timeout, read_body):
    """Only exportItems is a repeatable POST; no restore mutation uses this path."""
    if not ids or len(ids) > 20:
        raise ValueError('invalid archive export envelope')
    original_base = export_base(url, None)
    budget = ProviderReadBudget()
    auth_refreshed = False
    redirects = 0
    while True:
        budget.attempts += 1
        token = await graph._get_token()
        retry = None
        try:
            async with (
                graph._admit_data_request(url, method='POST', operation='archive_export'),
                graph._http_session() as client,
                client.stream('POST', url, headers={'Authorization': f'Bearer {token}'},
                    json={'itemIds': ids}, timeout=timeout, follow_redirects=False) as response,
            ):
                if response.status_code == 308:
                    target = response.headers.get('Location')
                    export_base(target, original_base)
                    if redirects >= 2 or target == url:
                        raise ProviderReadError('export_redirect_limit', status=308)
                    redirects += 1
                    url = target
                elif response.status_code == 401 and not auth_refreshed:
                    auth_refreshed = True
                    graph._access_token = None
                elif response.status_code in (429, 500, 502, 503, 504):
                    retry = ProviderReadError.from_response(response, 'archive_export', attempts=budget.attempts)
                elif response.status_code >= 400:
                    raise ProviderReadError.from_response(response, 'archive_export', attempts=budget.attempts)
                elif response.status_code != 200:
                    raise ProviderReadError('unexpected_export_status', status=response.status_code)
                else:
                    return await read_body(response)
        except httpx.TransportError:
            retry = ProviderReadError('archive_export_transport', attempts=budget.attempts)
        except ProviderReadError as error:
            # A body cut off inside a JSON string is a dropped stream, not a bad item (TM: one 69 MB item).
            if error.stage != 'archive_export_truncated':
                raise
            retry = ProviderReadError('archive_export_truncated', attempts=budget.attempts)
        if retry is not None:
            # Close the response, client context and physical admission before delay.
            try:
                delay = budget.retry_delay(retry)
            except ProviderReadError:
                from shared.provider_runtime import current_execution, defer_provider
                if current_execution() is not None:
                    from shared.provider_admission import ProviderDeferred
                    from shared.provider_http import request_context
                    defer_provider(ProviderDeferred(request_context(graph, url, operation='archive_export'),
                        max(1.0, retry.retry_after or 5), stage=retry.stage))
                raise
            await asyncio.sleep(delay)


async def export_items(graph, url, ids, *, timeout, byte_limit=16 * 1024 * 1024):
    """Bounded in-memory compatibility reader for small diagnostic responses."""
    if byte_limit < 1024:
        raise ValueError('invalid archive export envelope')
    async def read(response):
        body = bytearray()
        async for chunk in response.aiter_bytes(chunk_size=65536):
            if len(body) + len(chunk) > byte_limit:
                raise ArchiveExportOversize()
            body.extend(chunk)
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError):
            raise ProviderReadError('malformed_export') from None
        if not isinstance(data, dict) or not isinstance(data.get('value'), list):
            raise ProviderReadError('malformed_export_collection')
        return data
    return await _request_export(graph, url, ids, timeout=timeout, read_body=read)


@asynccontextmanager
async def export_items_spooled(graph, url, ids, *, timeout, metadata_limit=4 * 1024 * 1024):
    """Reserve bounded metadata and upload buffers together through the receipt."""
    from shared.archive_spool import ExportSpoolDecoder
    from shared.provider_runtime import execution_budget
    budget = execution_budget()
    # Envelope/string/JSON input payload copies plus decoder chunks. Python
    # object overhead is not a byte-for-byte RSS promise.
    metadata_bytes = metadata_limit*3+6*65536
    upload_bytes = min(38*1024*1024, budget.resident_bytes-metadata_bytes)
    if metadata_limit < 1 or upload_bytes < 17*1024*1024:
        raise ValueError('archive metadata and upload buffers exceed configured capacity')
    with tempfile.TemporaryDirectory(prefix='tmvault-archive-') as directory:
        async with AsyncExitStack() as retained:
            async def read(response):
                reservation = budget.bytes(metadata_bytes+upload_bytes, includes_storage=upload_bytes)
                await reservation.__aenter__()
                attempt = None
                try:
                    attempt = tempfile.TemporaryDirectory(prefix='attempt-', dir=directory)
                    with ExportSpoolDecoder(attempt.name, metadata_limit=metadata_limit) as parser:
                        async for chunk in response.aiter_bytes(chunk_size=65536):
                            parser.feed(chunk)
                        result = parser.finish()
                except BaseException:
                    try:
                        if attempt is not None:
                            attempt.cleanup()
                    finally:
                        await reservation.__aexit__(None, None, None)
                    raise
                retained.push_async_exit(reservation)
                retained.callback(attempt.cleanup)
                return result
            yield await _request_export(graph, url, ids, timeout=timeout, read_body=read)
