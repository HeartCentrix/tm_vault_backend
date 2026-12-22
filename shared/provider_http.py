"""Verified Graph-client admission at the actual HTTP boundary.

The adapter never retries a request. Callers retain their operation-specific
retry and publication rules. Data identity comes from the credential owner;
only bounded workload/resource names are selected from approved routes.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import httpx
import time
from datetime import timedelta
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from urllib.parse import unquote, urlsplit

from shared import resource_progress
from shared.graph_ratelimit import parse_retry_after
from shared.provider_admission import ProviderDeferred, ProviderRequestContext
from shared.provider_read import ProviderReadError

_active = ContextVar('provider_admitted_request', default=None)
_response_limit = ContextVar('provider_response_byte_limit', default=None)
# A $batch sub throttled for at most this long is retried in-turn by the caller (graph_batch, after
# the cooldown) instead of deferring the whole turn.
_BATCH_SUB_RETRY_IN_TURN_S = 5.0


@contextmanager
def response_byte_limit(limit):
    if limit is not None and (type(limit) is not int or limit < 1024):
        raise ValueError('invalid provider response byte budget')
    inherited = _response_limit.get()
    effective = inherited if limit is None else min(inherited, limit) if inherited is not None else limit
    marker = _response_limit.set(effective)
    try:
        yield
    finally:
        _response_limit.reset(marker)


def has_response_byte_limit():
    return _response_limit.get() is not None


def _target(url):
    parsed = urlsplit(str(url))
    if (parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password
            or parsed.port not in (None, 443) or parsed.fragment):
        raise ValueError('invalid provider HTTPS target')
    return parsed


def identity_request(owner, url):
    parsed = _target(url)
    return (parsed.hostname == 'login.microsoftonline.com'
            and parsed.path in (f'/{owner.tenant_id}/oauth2/v2.0/token', f'/{owner.tenant_id}/oauth2/token'))


def request_context(owner, url, *, operation=None):
    parsed = _target(url)
    host, path = parsed.hostname.lower(), parsed.path
    workload, resource, paced_chat = 'directory', None, False
    if host == 'graph.microsoft.com':
        parts = [unquote(p) for p in path.split('/') if p]
        if not parts or parts[0] not in ('v1.0', 'beta'):
            raise ValueError('unsupported Graph data route')
        parts = parts[1:]
        lowered = [part.lower() for part in parts]
        if 'exchange' in lowered and 'mailboxes' in lowered:
            workload = 'exchange'
            i = lowered.index('mailboxes')
            resource = 'mailbox:' + parts[i+1] if len(parts) > i+1 else None
        elif 'chats' in parts:
            workload = 'teams'
            i = parts.index('chats')
            resource = 'chat:' + parts[i+1] if len(parts) > i+1 else None
            if getattr(owner, 'provider_chat_pacing', False):
                if len(parts) == 3 and parts[0] == 'users' and i == 2:
                    resource, paced_chat = 'user_chats:' + parts[1], True
                elif len(parts) > i+1 and parts[i+1] not in ('getAllMessages', 'getAllRetainedMessages'):
                    paced_chat = True
        elif 'channels' in parts or (parts and parts[0] == 'teams'):
            workload = 'teams'
            resource = 'team:' + parts[1] if len(parts) > 1 else None
        elif any(p in parts for p in ('sites', 'drives', 'drive', 'shares')):
            workload = 'sharepoint'
            for kind in ('sites', 'drives'):
                if kind in parts:
                    i = parts.index(kind)
                    resource = kind[:-1] + ':' + parts[i+1] if len(parts) > i+1 else None
                    break
        elif any(p in parts for p in ('messages', 'mailFolders', 'contacts', 'contactFolders', 'events', 'calendars',
                'calendar', 'calendarView', 'mailboxSettings', 'mailbox')):
            workload = 'exchange'
            if 'users' in parts:
                i = parts.index('users')
                resource = 'mailbox:' + parts[i+1] if len(parts) > i+1 else None
        elif parts == ['$batch']:
            workload = 'batch'
    elif host in ('outlook.office365.com', 'outlook.office.com'):
        # Preauthenticated Exchange import/attachment sessions. Identity still
        # comes from the client that obtained the session, never its URL token.
        workload = 'exchange'
    elif host.endswith(('.sharepoint.com', '.sharepoint.us')):
        workload = 'sharepoint'
        if '/_api/' in path:
            resource = 'site:' + host + path.split('/_api/', 1)[0]
    elif host in ('1drv.ms', '1drv.com', 'onedrive.com', 'onedrive.live.com', 'storage.live.com') or host.endswith((
            '.1drv.com', '.onedrive.com', '.onedrive.live.com', '.storage.live.com', '.livefilestore.com', '.sharepointonline.com')):
        workload = 'sharepoint'
        # A signed download URL does not establish a site identity. The tenant
        # and workload parent still enforce a common cap; never key by its token.
    else:
        raise ValueError('unsupported provider data host')
    if operation == 'archive_export':
        if workload != 'exchange' or not path.endswith('/exportItems'):
            raise ValueError('archive export requires its validated Exchange route')
        operation = None
    if operation is not None:
        # Only adapter-owned immutable contexts may supply opaque route scope.
        if not isinstance(operation, ProviderRequestContext) or (
            operation.tenant_id != owner.tenant_id or operation.app_id != owner.client_id):
            raise ValueError('provider operation identity does not match credential owner')
        return operation
    return ProviderRequestContext(owner.tenant_id, owner.client_id, workload, resource, paced_chat=paced_chat)


@asynccontextmanager
async def admitted(limiter, context, **kwargs):
    from shared.provider_runtime import provider_attempt_scope, provider_request_scope, provider_transfer_scope
    async with provider_request_scope(), provider_transfer_scope(implicit=True), provider_attempt_scope(context):
        async with _admitted(limiter, context, **kwargs):
            yield


@asynccontextmanager
async def _admitted(limiter, context, **kwargs):
    active = _active.get()
    task = asyncio.current_task()
    if active == (task, context):
        yield
        return
    async with limiter.admit(context, **kwargs):
        marker = _active.set((task, context))
        try:
            yield
        finally:
            _active.reset(marker)


# (app, method, url) -> (consecutive 5xx deferrals, first seen) on this worker.
_SERVER_ERRORS: dict = {}


def _deferral_limit() -> int:
    try:
        return max(0, int(os.environ.get("PROVIDER_5XX_DEFERRALS") or 5))
    except ValueError:
        return 5


def _defer_server_error(key) -> bool:
    """A 5xx pauses the turn at most ``PROVIDER_5XX_DEFERRALS`` (default 5) times in a row for one
    request on this worker within 15 minutes; after that the response goes back to the caller's own
    bounded retry, as with admission off, so a route that always fails settles the backup PARTIAL
    instead of pausing it forever (test VM 2026-12-05: 7,315 pauses in 6 h on one 503 route). Above the
    archive walker's own 3-turn rule for a failing folder, which stays the one that acts there."""
    # ponytail: per worker, so N workers allow up to N x limit pauses; the fleet-wide give-up
    # clock (_failing_too_long) is what bounds a route that never recovers.
    limit = _deferral_limit()
    now = time.monotonic()
    if len(_SERVER_ERRORS) > 10_000:
        _SERVER_ERRORS.clear()
    count, first, wall = _SERVER_ERRORS.get(key, (0, now, time.time()))
    if now - first > 900:
        count, first = 0, now
    _SERVER_ERRORS[key] = (count + 1, first, wall)
    return count < limit


def _give_up_after_s() -> float:
    try:
        return max(0.0, float(os.environ.get("PROVIDER_5XX_GIVE_UP_S") or 900))
    except ValueError:
        return 900.0


async def _failing_too_long(limiter, key) -> bool:
    """True once this request has kept answering 5xx for ``PROVIDER_5XX_GIVE_UP_S`` (default 900)
    since its first failure, counted fleet-wide in the admission Redis so a new turn or another
    worker does not restart the clock (test VM 2026-12-05: per-turn budgets restarted with every
    turn and a 503 route never settled). Without Redis, this worker's own first-seen time."""
    now, first = time.time(), None
    try:
        redis = await limiter.redis()
    except Exception:
        redis = None
    if redis is not None:
        try:
            rkey = "tmv:provider:5xx:" + hashlib.sha1(repr(key).encode()).hexdigest()
            await redis.set(rkey, str(now), nx=True, ex=3600)
            first = float(await redis.get(rkey) or now)
        except Exception:
            first = None
    if first is None:
        first = _SERVER_ERRORS.get(key, (0, 0, now))[2]
    return now - first >= _give_up_after_s()


async def _clear_failing(limiter, key) -> None:
    if _SERVER_ERRORS.pop(key, None) is None:
        return  # this worker saw no failure: no Redis round trip on the normal path
    try:
        redis = await limiter.redis()
        if redis is not None:
            await redis.unlink("tmv:provider:5xx:" + hashlib.sha1(repr(key).encode()).hexdigest())
    except Exception:
        pass


class _IdleBoundStream(httpx.AsyncByteStream):
    """A streamed body's network reads: one that waits longer than PROVIDER_STREAM_IDLE_S (default 120)
    for its next chunk raises httpx.ReadTimeout, which callers already retry. _deadline covers headers only,
    and on the shared HTTP/2 connection httpx's per-read timeout never fires while other streams keep the
    socket busy, so a stalled body parked its turn forever. Every chunk is the turn's liveness."""
    def __init__(self, stream, request):
        self.stream, self.request = stream, request

    async def __aiter__(self):
        seconds = float(os.getenv("PROVIDER_STREAM_IDLE_S", "120"))
        chunks = self.stream.__aiter__()
        while True:
            idle = asyncio.timeout(seconds)
            try:
                async with idle:
                    chunk = await chunks.__anext__()
            except StopAsyncIteration:
                return
            except TimeoutError:
                if not idle.expired():
                    raise
                raise httpx.ReadTimeout(f"no body bytes for {seconds:.0f}s", request=self.request) from None
            resource_progress.progress()
            yield chunk

    async def aclose(self):
        await self.stream.aclose()


class AdmittedHttpClient:
    def __init__(self, raw, owner, *, limiter=None):
        if limiter is None:
            from shared.graph_rate_limiter import graph_rate_limiter
            limiter = graph_rate_limiter
        self.raw, self.owner, self.limiter = raw, owner, limiter

    def __getattr__(self, name):
        if name in ('send', 'build_request'):
            raise AttributeError('use admitted request or stream for provider data')
        return getattr(self.raw, name)

    async def _cooldown_after_send(self, context, delay, *, readonly, status):
        try:
            await self.limiter.cooldown(context, delay)
        except ProviderDeferred:
            # A mutation was already transmitted. Do not report it as unsent.
            if not readonly:
                raise ProviderReadError('provider_cooldown_unavailable', status=status, retry_after=delay) from None
            raise

    async def _response(self, response, context, method):
        resource_progress.counted(response)
        key = (self.owner.client_id, method.upper(), str(response.request.url))
        if response.status_code not in (429, 500, 502, 503, 504):
            await _clear_failing(self.limiter, key)
            return
        if response.status_code >= 500:
            give_up = await _failing_too_long(self.limiter, key)
            _defer_server_error(key)  # records the failure locally (count, first seen)
            if give_up:
                from shared.graph_ratelimit import GraphRetryExhaustedError
                try:
                    await response.aread()   # the error body: small, and kept for provider_error
                except httpx.HTTPError:
                    await response.aclose()
                raise GraphRetryExhaustedError(
                    f"{method.upper()} {response.request.url.path} answered {response.status_code} "
                    f"for over {_give_up_after_s():.0f}s; recorded as failed (PROVIDER_5XX_GIVE_UP_S)", answer=response)
            if _SERVER_ERRORS[key][0] > _deferral_limit():
                return
        delay = parse_retry_after(response.headers.get('Retry-After'))
        delay = max(1.0, delay if delay is not None else 5.0)
        await self._cooldown_after_send(context, delay, readonly=method.upper() in ('GET', 'HEAD'),
            status=response.status_code)
        if method.upper() in ('GET', 'HEAD') and delay > 1:
            await response.aclose()
            raise ProviderDeferred(context, delay, stage='provider_throttle', status=response.status_code)

    async def _batch(self, method, url, **kwargs):
        from shared.provider_runtime import (account_provider_attempt, provider_attempt_scope,
            provider_request_scope, provider_transfer_scope)
        context = request_context(self.owner, url)
        payload = kwargs.get('json')
        entries = payload.get('requests') if isinstance(payload, dict) else None
        if not isinstance(entries, list) or not 1 <= len(entries) <= 20:
            raise ValueError('Graph batch requires1..20 explicit subrequests')
        requests, costs, readonly = {}, [(context, 1)], True
        for item in entries:
            if not isinstance(item, dict) or not isinstance(item.get('id'), str) or item['id'] in requests:
                raise ValueError('invalid batch identity')
            route = item.get('url')
            if not isinstance(route, str) or not route.startswith('/') or route.startswith('//'):
                raise ValueError('batch subrequest must use a relative Graph route')
            verb = item.get('method', '').upper()
            if verb not in ('GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'):
                raise ValueError('invalid batch method')
            readonly = readonly and verb in ('GET', 'HEAD')
            sub = request_context(self.owner, 'https://graph.microsoft.com/v1.0' + route)
            requests[item['id']] = sub
            costs.append((sub, 1))
        async with provider_request_scope(), provider_transfer_scope(implicit=True), provider_attempt_scope(context):
            async with self.limiter.admit_many(costs):
                await account_provider_attempt(context)
                kwargs['follow_redirects'] = False
                async with self._deadline(url), self.raw.stream(method, url, **kwargs) as streamed:
                    if streamed.status_code in (429, 500, 502, 503, 504):
                        # Headers establish cooldown even when an error body is
                        # oversized. No response payload is required to defer.
                        response = httpx.Response(streamed.status_code, headers=streamed.headers,
                            request=streamed.request)
                    else:
                        response = await self._read_response(streamed, _response_limit.get() or 16 * 1024 * 1024)
                if response.status_code in (429, 500, 502, 503, 504):
                    delay = max(1.0, parse_retry_after(response.headers.get('Retry-After')) or 5.0)
                    for sub in set(requests.values()):
                        await self._cooldown_after_send(sub, delay, readonly=readonly, status=response.status_code)
                    await self._response(response, context, 'GET' if readonly else method)
                    return response
                if response.status_code != 200:
                    return response
                try:
                    results = response.json().get('responses')
                    if not isinstance(results, list):
                        raise ValueError
                    seen, deferred = set(), []
                    for result in results:
                        if (not isinstance(result, dict) or result.get('id') not in requests
                                or result['id'] in seen or type(result.get('status')) is not int):
                            raise ValueError
                        seen.add(result['id'])
                        if result['status'] in (429, 500, 502, 503, 504):
                            headers = httpx.Headers(result.get('headers') or {})
                            delay = max(1.0, parse_retry_after(headers.get('Retry-After')) or 5.0)
                            sub = requests[result['id']]
                            await self._cooldown_after_send(sub, delay, readonly=readonly, status=result['status'])
                            if readonly and delay > 1:
                                deferred.append(ProviderDeferred(sub, delay, stage='provider_batch_throttle'))
                    if seen != set(requests):
                        raise ValueError
                except (ValueError, TypeError, AttributeError):
                    raise ProviderReadError('invalid_batch_response') from None
                # Keep served reads when only some subs got a short throttle (MailboxConcurrency, ~2 s):
                # the caller retries those after the cooldown. Deferring the turn dropped the served subs
                # and the next turn resent the same batch (fresh-1 sim 2026-12-07: 53 deferrals, 0 saved).
                worst = max(deferred, key=lambda error: error.retry_after) if deferred else None
                if worst and (len(deferred) == len(requests) or worst.retry_after > _BATCH_SUB_RETRY_IN_TURN_S):
                    await response.aclose()
                    raise worst
                return response

    @staticmethod
    @asynccontextmanager
    async def _deadline(request_url):
        """Deadline for one network exchange (headers, or a buffered body), taken after admission: on the shared HTTP/2 connection httpx's
        timeouts are per socket read and other streams keep the socket busy, so a response that never
        starts, or stops arriving, never timed out (tmv-a 2026-12-10: mailbox turns hung 25+ min waiting
        for headers and for a body). Raises httpx.ReadTimeout, which every caller already retries."""
        seconds = float(os.getenv("PROVIDER_RESPONSE_READ_S", "300"))
        try:
            async with asyncio.timeout(seconds):
                yield
        except TimeoutError:
            raise httpx.ReadTimeout(f"no complete response within {seconds:.0f}s",
                                    request=httpx.Request("GET", str(request_url))) from None

    @staticmethod
    async def _read_response(response, limit):
        return await AdmittedHttpClient._read_body(response, limit)

    @staticmethod
    async def _read_body(response, limit):
        if limit is None:
            await response.aread()
            return response
        body = bytearray()
        async for chunk in response.aiter_bytes(chunk_size=min(65536, limit + 1)):
            if len(body) + len(chunk) > limit:
                raise ProviderReadError('response_byte_limit', status=response.status_code)
            body.extend(chunk)
        headers = dict(response.headers)
        for header in ('content-encoding', 'content-length', 'transfer-encoding'):
            headers.pop(header, None)
        return httpx.Response(response.status_code, headers=headers,
            content=bytes(body), request=response.request, extensions=response.extensions)

    @asynccontextmanager
    async def _stream_hops(self, method, url, **kwargs):
        from shared.provider_runtime import account_provider_attempt
        original = request_context(self.owner, url)
        follow = kwargs.pop('follow_redirects', self.raw.follow_redirects)
        # Restore mutations retain their explicit operation-specific redirect policy.
        follow = bool(follow and method.upper() in ('GET', 'HEAD'))
        auth = kwargs.pop('auth', httpx.USE_CLIENT_DEFAULT)
        request = self.raw.build_request(method, url, **kwargs)
        for hop in range(6):
            # Validate every target, including preauthenticated download redirects.
            request_context(self.owner, request.url)
            # Opaque CDN routes retain the verified originating workload/resource.
            async with admitted(self.limiter, original):
                await account_provider_attempt(original)
                async with self._deadline(request.url):   # after admission: times the network only
                    response = await self.raw.send(request, stream=True, follow_redirects=False, auth=auth)
                try:
                    await self._response(response, original, request.method)
                    next_request = response.next_request if follow else None
                    if next_request is None:
                        yield response
                        return
                    if hop == 5:
                        raise ProviderReadError('provider_redirect_limit', status=response.status_code)
                    # httpx builds redirect headers and strips cross-origin auth.
                    request = next_request
                    auth = None
                finally:
                    await response.aclose()
        raise ProviderReadError('provider_redirect_limit')

    async def request(self, method, url, **kwargs):
        if identity_request(self.owner, url):
            return await self.raw.request(method, url, **kwargs)
        from shared.provider_runtime import ProviderTurnDeferred, wait_held_deferral
        while True:
            try:
                return await self._request_once(method, url, **kwargs)
            except ProviderTurnDeferred as deferred:
                # Under provider_hold_turn_scope: slept out, then sent again (a deferral means the request
                # was never sent, or was a read). Otherwise re-raised as before: the turn is handed back.
                await wait_held_deferral(deferred)

    async def _request_once(self, method, url, **kwargs):
        if _target(url).path in ('/v1.0/$batch', '/beta/$batch'):
            return await self._batch(method, url, **kwargs)
        started = time.monotonic()
        async with self._stream_hops(method, url, **kwargs) as streamed:
            async with self._deadline(url):
                response = await self._read_response(streamed, _response_limit.get())
        response.elapsed = timedelta(seconds=time.monotonic() - started)
        return response

    @asynccontextmanager
    async def stream(self, method, url, **kwargs):
        from contextlib import AsyncExitStack
        from shared.provider_runtime import ProviderTurnDeferred, wait_held_deferral
        while True:
            stack = AsyncExitStack()
            try:
                response = await stack.enter_async_context(self._stream_hops(method, url, **kwargs))
            except ProviderTurnDeferred as deferred:
                await stack.aclose()
                await wait_held_deferral(deferred)   # held: wait and open again (nothing handed out yet)
                continue
            break
        response.stream = _IdleBoundStream(response.stream, response.request)
        async with stack:
            yield response

    async def get(self, url, **kwargs):
        return await self.request('GET', url, **kwargs)

    async def post(self, url, **kwargs):
        return await self.request('POST', url, **kwargs)

    async def put(self, url, **kwargs):
        return await self.request('PUT', url, **kwargs)

    async def patch(self, url, **kwargs):
        return await self.request('PATCH', url, **kwargs)

    async def delete(self, url, **kwargs):
        return await self.request('DELETE', url, **kwargs)

    async def head(self, url, **kwargs):
        return await self.request('HEAD', url, **kwargs)


def download_client(raw, graph_client):
    """Signed URLs retain the verified originating client's credential scope."""
    from shared.graph_rate_limiter import graph_rate_limiter
    if not graph_rate_limiter.scoped_enabled:
        return raw
    if graph_client is None:
        raise ProviderReadError('missing_download_context', retry_after=5)
    return AdmittedHttpClient(raw, graph_client)


async def bounded_error_body(response, limit=16384):
    body = bytearray()
    async for block in response.aiter_bytes(chunk_size=4096):
        if len(body) + len(block) > limit:
            return b''
        body.extend(block)
    return bytes(body)
