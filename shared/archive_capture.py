"""Transactional archive census, exact item receipts and completion evidence.

All methods close transactions before returning to a provider or storage caller.
Folder identity is qualified by mailbox route, never by its display path.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import re
import sys
import time
from urllib.parse import quote, unquote, urlsplit, urlunsplit
from uuid import UUID, uuid4

from sqlalchemy import JSON, Text, func, select, text, update

logger = logging.getLogger(__name__)
from sqlalchemy.dialects.postgresql import insert

from shared.models import ArchiveFolderWork as Folder, ArchiveItemWork as Item
from shared.models import Job, Resource, Tenant, Snapshot, SnapshotItem, SnapshotPartition, CopyWorkTask
from shared import provider_error
from shared.copy_executor import nul_safe_metadata
from shared.archive_diagnostics import folder_gap, folder_shape, trace_sql, provider_details


def statement_limit_s():
    """ARCHIVE_STATEMENT_TIMEOUT_S (default 1800, 0 = none): the bound on each classify/overlay/carry
    statement. A nested loop on stale statistics held the snapshot
    row for hours with no Graph request and no error; bounded, the turn ends and is retried."""
    import os
    try:
        return max(0.0, float(os.getenv('ARCHIVE_STATEMENT_TIMEOUT_S') or 1800))
    except ValueError:
        return 1800.0


def knob(name, default):
    import os
    try:
        return float(os.getenv(name) or default)
    except ValueError:
        return default


RECOVERABLE_PATH = '/Recoverable Items'


def of_recoverable_items(row):
    """SQL: ``row`` of snapshot_items is one of the archive's Recoverable Items. The path spares every other row its metadata;
    alone it proves nothing, a user can have a folder of that name."""
    return (f"({row}.item_type='ARCHIVE_ITEM' AND COALESCE({row}.folder_path,'') LIKE '{RECOVERABLE_PATH}%' "
            f"AND COALESCE({row}.metadata->>'source_mailbox','')='recoverable')")


async def _bounded(db, snapshot_id=None, phase="archive"):
    # SET LOCAL: this transaction only; worker sessions keep no global timeout.
    row = await db.execute(text("SELECT set_config('statement_timeout', :ms, true), pg_backend_pid()"),
                           {'ms': str(int(statement_limit_s() * 1000))})
    await trace_sql(db, snapshot_id, phase, settings_result=row)
    from shared.database import set_client_check
    await set_client_check(db)      # a killed worker's statement ends, not runs on holding the row


class ArchiveConflict(RuntimeError):
    pass


class ArchivePageError(ValueError):
    pass


class ArchiveLocationCap(ArchivePageError):
    stage = 'location_cap'


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def canonical_base(url, *, expected=None):
    """Normalize host/scheme and API literals; preserve opaque ID case."""
    p = urlsplit(url)
    parts = p.path.strip('/').split('/')
    if (p.scheme.lower() != 'https' or p.hostname != 'graph.microsoft.com'
            or p.username or p.password or p.port or p.query or p.fragment
            or len(parts) != 6 or parts[0] not in ('beta', 'v1.0')
            or [v.lower() for v in parts[1:4]] != ['admin', 'exchange', 'mailboxes']
            or not parts[4] or parts[5].lower() != 'folders'):
        raise ArchivePageError('invalid archive mailbox route')
    result = f'https://graph.microsoft.com/{parts[0]}/admin/exchange/mailboxes/{parts[4]}/folders'
    if expected and urlsplit(expected).path.split('/')[1] != parts[0]:
        raise ArchivePageError('archive API version changed')
    return result


def page_base(page, fallback):
    context = page.get('@odata.context')
    if not context:
        return fallback
    if not isinstance(context, str) or '$metadata#' not in context:
        raise ArchivePageError('invalid archive context')
    root, _, fragment = context.partition('$metadata#')
    idx = fragment.lower().find('/folders')
    if idx < 0:
        raise ArchivePageError('invalid archive context')
    return canonical_base(root + fragment[:idx].strip('/') + '/folders', expected=fallback)


def folder_base(folder, fallback):
    explicit = folder.get('parentMailboxUrl')
    if not explicit:
        return fallback
    if not isinstance(explicit, str):
        raise ArchivePageError('invalid folder mailbox route')
    return canonical_base(explicit.rstrip('/') + '/folders', expected=fallback)


_NEXT_LINK = '@odata.nextLink'
_DELTA_LINK = '@odata.deltaLink'
_ROUTE_WORDS = {'admin', 'exchange', 'mailboxes', 'folders', 'items', 'childfolders'}


def _route_key(path):
    """Path with Graph's fixed route words lower-cased; mailbox and folder ids keep their case."""
    out = []
    for part in unquote(path).split('/'):
        if part.lower().startswith('folders('):
            part = 'folders' + part[len('folders'):]
        out.append(part.lower() if part.lower() in _ROUTE_WORDS else part)
    return '/'.join(out)


def validate_cursor(url, base, phase, folder_id, *, delta=False):
    p = urlsplit(url)
    b = urlsplit(base)
    tail = 'items' if phase == 'items' else 'childFolders'
    # Requests address folders/<id>; Microsoft's nextLink keys it as folders('<id>') and
    # capitalises admin/Exchange/Mailboxes (live 2026-12-09; the docs show lower case).
    allowed = {b.path} if phase == 'root' else {b.path + '/delta'} if phase == 'tree' else {f'{b.path}/{folder_id}/{tail}', f"{b.path}('{folder_id}')/{tail}"}
    if delta:
        allowed = {path + '/delta' for path in allowed}
    if (p.scheme != 'https' or p.netloc != b.netloc or _route_key(p.path) not in {_route_key(a) for a in allowed}
            or p.fragment or p.username or p.password):
        raise ArchivePageError('archive continuation changed scope')
    return url


def _folder_in(link):
    """The folder id in the link of a folder's item listing."""
    parts = _route_key(urlsplit(link).path).rstrip('/').split('/')
    name = parts[-2] if len(parts) > 1 else ''
    return name[len("folders('"):-len("')")] if name.startswith("folders('") else name


def _lists_another_mailbox(link, base):
    """The link of a list of all folders names another mailbox than the one asked: Microsoft redirected the request."""
    path = link.partition('?')[0] if isinstance(link, str) else ''
    try:
        return path.endswith('/delta') and canonical_base(path[:-len('/delta')], expected=base).lower() != base.lower()
    except ArchivePageError:
        return False


def _archive_root_identity(scope, page):
    if (scope['phase'] != 'root' or scope['page_ordinal'] or not isinstance(page, dict)
            or page.get(_NEXT_LINK) is not None or not isinstance(page.get('value'), list)
            or not page['value'] or len(page['value']) > 10000):
        return None
    rows = page['value']
    base = page_base(page, scope['base_url'])
    parent = rows[0].get('parentFolderId') if isinstance(rows[0], dict) else None
    # A parent count cannot describe a page combining different locations or parents.
    if (not isinstance(parent, str) or not parent or any(
            not isinstance(f, dict) or f.get('parentFolderId') != parent or folder_base(f, base) != base
            for f in rows)):
        return None
    if parent in ('.', '..'):
        raise ArchivePageError('invalid archive root parent')
    if not all(isinstance(f.get('id'), str) and f['id'] for f in rows):
        raise ArchivePageError('archive root identity missing')
    original = {f['id'] for f in rows}
    if len(original) != len(rows):
        raise ArchivePageError('archive root identity duplicated')
    return base, parent, original


class _RootDelta:
    """Retain the final state of siblings in the same mailbox and parent."""

    def __init__(self, base, parent):
        self.base, self.parent = base, parent
        self.url = base + '/delta'
        self.siblings, self.seen = {}, set()
        self.complete = False

    def _advance(self, data, url):
        if (self.complete or url in self.seen or len(self.seen) >= 10000 or not isinstance(data, dict)
                or not isinstance(data.get('value'), list)):
            raise ArchivePageError('incomplete archive root delta')
        validate_cursor(url, self.url, 'root', '')
        self.seen.add(url)
        final = _DELTA_LINK in data
        link = data.get(_DELTA_LINK if final else _NEXT_LINK)
        if final == (_NEXT_LINK in data) or not isinstance(link, str) or not link:
            raise ArchivePageError('ambiguous archive root delta')
        validate_cursor(link, self.url, 'root', '')
        if not final and link in self.seen:
            raise ArchivePageError('repeated archive root delta')
        return final

    async def collect(self, data, url):
        import asyncio
        final = self._advance(data, url)
        for index, folder in enumerate(data['value'], 1):
            if not isinstance(folder, dict) or not isinstance(folder.get('id'), str) or not folder['id']:
                raise ArchivePageError('missing archive delta folder identity')
            self.siblings.pop(folder['id'], None)
            if ('@removed' not in folder and folder.get('parentFolderId') == self.parent
                    and folder_base(folder, self.base) == self.base):
                self.siblings[folder['id']] = folder
            if index % 512 == 0:
                await asyncio.sleep(0)
        if len(self.siblings) > 10000:
            raise ArchivePageError('archive root descriptor limit exceeded')
        self.complete = final


async def reconcile_archive_root(graph, scope, page, progress):
    """Repair a short single-page root before publishing its work and completion receipt."""
    from urllib.parse import quote
    import httpx
    from shared.provider_read import ProviderReadError

    identity = _archive_root_identity(scope, page)
    if identity is None:
        return page
    base, parent, original = identity
    try:
        info = await graph._get(base + '/' + quote(parent, safe=''), on_activity=progress)
        if not isinstance(info, dict) or info.get('id') != parent:
            raise ArchivePageError('archive parent identity mismatch')
        declared = info.get('childFolderCount')
        if type(declared) is not int or declared < 0:
            raise ArchivePageError('archive parent count missing')
        if declared == len(original):
            return page
        if declared < len(original) or declared > 10000:
            raise ArchivePageError('archive root count outside page bounds')

        # A second childFolders call may omit the same folder.
        proof = _RootDelta(base, parent)
        await graph._get(proof.url, {'includeHiddenFolders': 'true'}, on_activity=progress, on_page=proof.collect)
    except (httpx.HTTPError, ProviderReadError) as exc:
        # Only a denial on the original read may become a refused root.
        # Preserve admission cooldowns and transient provider retry semantics.
        status = getattr(exc, 'status_code', getattr(getattr(exc, 'response', None), 'status_code', None))
        if status not in (403, 404, 410, 423):
            raise
        raise ArchivePageError('archive root cross-check unavailable') from exc
    if not proof.complete or len(proof.siblings) != declared or not original.issubset(proof.siblings):
        raise ArchivePageError('archive parent and folder delta disagree')
    return {**page, 'value': page['value'] + [proof.siblings[k] for k in sorted(proof.siblings.keys() - original)]}


# At most one folder in memory. Bound fingerprints separately from new work.
_MAX_DELTA_IDENTITIES = 1_000_000
_MAX_DELTA_ADDITIONS = 10_000


def _tree_entry(folder):
    return {**{k: folder[k] for k in _TREE_ENTRY if k in folder}, 'displayName': str(folder.get('displayName') or folder['id']).replace('\x00', '')}


def _elsewhere(row):
    """A child-folder listing of a folder that another mailbox holds. An archive can be spread over several mailboxes: each
    has its own id for a folder, and only the mailbox that issued an id lists the folders below it under that id. The
    folder's own mailbox counts and lists it as its own folder, so this listing has no count re-read and no delta."""
    return row.phase == 'children' and bool({'home', 'redirected'} & (row.evidence or {}).keys())


def _lasting(status):
    """A refusal or redirect that asking again does not change."""
    from shared.exclusion_side import _LATER
    return type(status) is int and 300 <= status < 500 and status not in _LATER


def _answered(row):
    """Microsoft answered this request: completely, or with a refusal or redirect that asking again does not change. The list
    of all folders also when its answer cannot be used: the counts and the folders themselves are read without it."""
    error = (row.evidence or {}).get('error') or {}
    return row.terminal_page or _lasting(error.get('status')) or row.phase == 'tree' and error.get('type') == 'ArchivePageError'


def _asked_in_vain():
    """What a repair listing that did not answer raises."""
    import httpx
    from shared.provider_read import ProviderReadError
    return ArchivePageError, ProviderReadError, httpx.HTTPError, TimeoutError


def _observation(key, version):
    return bytes.fromhex(digest(key, version))


def _can_check_delta(row):
    """Use a fresh, bounded collection only after exhausting the ordinary repair."""
    evidence = row.evidence or {}
    proof = evidence.get('count_reconciliation') or {}
    repair = evidence.get('delta_repair') or {}
    if (row.state != 'unresolved' or row.logical_attempts < 2 or _elsewhere(row)
            or not 0 <= row.observed_count < (row.declared_count or 0) <= _MAX_DELTA_IDENTITIES
            or row.declared_count - row.observed_count > _MAX_DELTA_ADDITIONS
            or repair.get('outcome') not in (None, 'reading')
            or evidence.get('response_base', row.base_url) != row.base_url
            or proof.get('refreshed_route', row.base_url) != row.base_url
            or proof.get('final_route', row.base_url) != row.base_url):
        return False
    if not row.terminal_page:
        return not proof and evidence.get('missing_reads', 0) >= 2 and evidence.get('error', {}).get('status') == 404
    return (row.gap_kind in ('count_shortfall', 'count_metadata_unavailable')
            and proof.get('before_done') and proof.get('after_done'))


class _FolderDelta:
    """Bounded proof of one fresh collection, never a reusable sync token. ``tracked``, ``plain``: _read_items. ``by_id``: ``known``
    are items without their version, and those met again are marked in it."""

    def __init__(self, scope, request, known, *, tracked=False, plain=False, by_id=False):
        self.base = scope['base_url']
        self.parent = scope['folder_id']
        self.phase = scope['phase']
        self.missing = scope['declared_count'] - scope['observed_count']
        self.most = _MAX_DELTA_ADDITIONS if self.phase == 'items' else self.missing
        self.known, self.tracked, self.plain, self.by_id = known, tracked, plain, by_id
        self.expected = request
        self.seen = set()
        self.child_parents = {}
        self.additions = {}
        self.remaining = 16 * 1024 * 1024

    def _advance(self, page, url):
        if (url != self.expected or digest(url) in self.seen or len(self.seen) >= 8192
                or not isinstance(page, dict) or not isinstance(page.get('value'), list)
                or page_base(page, self.base) != self.base):
            raise ArchivePageError('invalid_page')
        self.seen.add(digest(url))
        if self.plain and _NEXT_LINK not in page:
            self.expected = None
            return
        final = _DELTA_LINK in page
        last = final and not (self.tracked and page['value'])
        link = page.get(_DELTA_LINK if final else _NEXT_LINK)
        if (final == (_NEXT_LINK in page) or not isinstance(link, str) or not link
                or digest(link) in self.seen and not (self.tracked and last)):
            raise ArchivePageError('invalid_cursor')
        validate_cursor(link, self.base, self.phase, self.parent, delta=not (self.tracked or self.plain))
        self.expected = None if last else link

    def _version(self, key, entry):
        if self.phase == 'items':
            if (entry.get('parentFolderId', self.parent) != self.parent or not isinstance(entry.get('changeKey'), str)
                    or not entry['changeKey'] or type(entry.get('size')) is not int
                    or not 0 <= entry['size'] < 2**63):
                raise ArchivePageError('invalid_item')
            return entry['changeKey']
        # childFolders/delta also returns descendants. A move during the read invalidates the proof.
        if not isinstance(entry.get('parentFolderId'), str) or not entry['parentFolderId']:
            raise ArchivePageError('missing_parent')
        direct = entry['parentFolderId'] == self.parent
        previous = self.child_parents.setdefault(_observation(key, None), direct)
        if previous != direct or len(self.child_parents) > _MAX_DELTA_IDENTITIES:
            raise ArchivePageError('inconsistent_tree')
        if not direct:
            return None
        counts = [entry.get('totalItemCount'), entry.get('childFolderCount')]
        if (key == self.parent or any(c in key for c in '/?#')
                or any(type(n) is not int or not 0 <= n < 2**63 for n in counts)):
            raise ArchivePageError('invalid_child')
        return counts

    def _observe(self, entry):
        key = entry.get('id') if isinstance(entry, dict) else None
        # A child folder can live in another mailbox, an item cannot.
        if (not isinstance(key, str) or not key or '@removed' in entry
                or (folder_base(entry, self.base) != self.base and self.phase == 'items') or key in ('.', '..') or '\x00' in key):
            raise ArchivePageError('invalid_identity')
        version = self._version(key, entry)
        # A match seen only on the first listing must also be added to the live generation.
        if self.by_id:
            if (item := _observation(key, None)) in self.known:
                self.known[item] = True
                return
        elif version is None or self.known.pop(_observation(key, version), False):
            return
        if key in self.additions and entry != self.additions[key]:
            raise ArchivePageError('conflicting_identity')
        self.remaining -= len(json.dumps(entry))
        self.additions[key] = entry
        if len(self.additions) > self.most or self.remaining < 0:
            raise ArchivePageError('delta_overflow')

    async def collect(self, page, url):
        import asyncio
        self._advance(page, url)
        for index, entry in enumerate(page['value'], 1):
            self._observe(entry)
            if index % 512 == 0:
                await asyncio.sleep(0)  # Allow cancellation and lease renewal during a large page.

    def named(self):
        """What the collection, read to its end, names and the last ordinary listing did not."""
        if self.expected is not None:
            raise ArchivePageError('missing_terminal_page')
        return list(self.additions.values())

    def verified_additions(self):
        named = self.named()
        reason = ('delta_overflow' if len(named) > self.missing else 'observation_missing_or_changed' if self.known
                  else 'incomplete_delta' if len(named) < self.missing else None)
        if reason:
            error = ArchivePageError(reason)
            error.named = named         # an answer all the same (_add_named)
            raise error
        return named


async def _read_folder_delta(graph, scope, progress, known, *, by_id=False):
    from urllib.parse import quote
    base, parent = scope['base_url'], scope['folder_id']
    if parent in ('.', '..') or not parent:
        raise ArchivePageError('invalid_parent')
    items = scope['phase'] == 'items'
    tail = 'items' if items else 'childFolders'
    request = f"{base}/{quote(parent, safe='')}/{tail}/delta"
    params = {'$select': 'id,changeKey,size,type', '$top': '200'} if items else {'includeHiddenFolders': 'true'}
    proof = _FolderDelta(scope, request, known, by_id=by_id)
    await graph._get(request, params, on_activity=progress, on_page=proof.collect)
    return request, proof.named() if by_id else proof.verified_additions()


async def _read_items(graph, scope, progress, known, *, plain=False):
    """The items a folder's item listing names with ``Prefer: odata.track-changes`` (``plain``: without it) and that are not in
    ``known``. Asked of the listing itself the header adds items without a received time, which items/delta leaves out with or
    without it (measured 2026-12-24). Every page has a deltaLink then, though more items follow; an empty page ends it."""
    from shared.graph_client import prefer_page_size
    request = f"{scope['base_url']}/{quote(scope['folder_id'], safe='')}/items"
    params, asked = {'$select': 'id,changeKey,size,type', **({'$top': '1000'} if plain else {})}, None
    proof = _FolderDelta(scope, request, known, tracked=not plain, plain=plain, by_id=True)
    with prefer_page_size(None if plain else 200, track_changes=not plain):
        while proof.expected not in (None, asked):      # _get goes on with a nextLink; a deltaLink is a request of its own
            asked = proof.expected
            await graph._get(asked, params, on_activity=progress, on_page=proof.collect)
            params = None
    return proof.named()


@dataclass(frozen=True)
class ArchiveFence:
    snapshot_id: UUID
    job_id: UUID
    resource_id: UUID
    tenant_id: UUID
    snapshot_token: int
    job_token: int | None
    snapshot_owner: UUID | None = None
    partition_id: UUID | None = None
    partition_token: int | None = None
    partition_owner: UUID | None = None


class ArchiveCapture:
    dedup = True        # an export may use a file another backup holds already

    def __init__(self, factory, fence, *, max_locations=None, recoverable=False):
        self.factory, self.fence = factory, fence
        self.recoverable = recoverable      # this run reads Recoverable Items too, afterwards and apart (shared/archive_recoverable.py)
        self.generation = self.main = None
        self.max_locations = max_locations or sys.maxsize     # Microsoft names every one of them; none by default is left out
        self.on_progress = lambda step=None, **kw: None    # the runner's progress clock + resource_progress

    async def lock(self, db):
        f = self.fence
        await trace_sql(db, f.snapshot_id, "archive_write")
        # The job row is only validated, never written here: KEY SHARE keeps sibling progress/lease
        # UPDATEs flowing (a FOR UPDATE held across _overlay's removals INSERT blocked 39 sessions for
        # 12 min live) while cancellation (FOR UPDATE) still waits, as in provider_work._parents.
        job = await db.get(Job, f.job_id, with_for_update={'read': True, 'key_share': True}, populate_existing=True)
        # NO KEY UPDATE, not FOR UPDATE: this transaction can run a whole-inventory statement for up to
        # ARCHIVE_STATEMENT_TIMEOUT_S, and the turn's own lease renewal (provider_work._parents) reads
        # these rows FOR KEY SHARE. FOR UPDATE made it fail at its lock timeout, cancelling the turn
        # mid-overlay every time. Every writer (UPDATE), FOR SHARE reader, cancellation
        # and finalizer (FOR UPDATE / NO KEY UPDATE) still waits for this transaction.
        snap = await db.get(Snapshot, f.snapshot_id, with_for_update={'key_share': True}, populate_existing=True)
        part = await db.get(SnapshotPartition, f.partition_id, with_for_update={'key_share': True},
                            populate_existing=True) if f.partition_id else None
        resource = await db.get(Resource, f.resource_id)
        tenant = await db.get(Tenant, f.tenant_id)
        if (not job or not snap or not resource or resource.tenant_id != f.tenant_id
                or job.tenant_id != f.tenant_id or snap.job_id != f.job_id
                or snap.resource_id != f.resource_id or (f.partition_id and (not part or part.snapshot_id != snap.id))):
            raise ArchiveConflict('archive parent identity changed')
        if (snap.lease_token != f.snapshot_token or snap.lease_owner_id != f.snapshot_owner
                or (f.job_token is not None and job.lease_token != f.job_token)
                or (part and (part.lease_token != f.partition_token or part.lease_owner_id != f.partition_owner))):
            raise ArchiveConflict('archive parent generation changed')
        if f.partition_id is None and f.job_token is None:
            raise ArchiveConflict('archive requires captured job generation')
        extra = snap.extra_data or {}
        if (not tenant or tenant.status.value == 'PENDING_DELETION' or resource.deletion_queued_at
                or job.status.value not in ('RUNNING', 'QUEUED', 'PENDING', 'RETRYING')
                or snap.status.value != 'IN_PROGRESS' or (part and part.status != 'IN_PROGRESS')
                or any(extra.get(k) for k in ('cancelled_at', 'pending_deletion', 'deletion_pending'))):
            raise ArchiveConflict('archive parent is not active')
        return snap

    def params(self, **extra):
        return dict(sid=self.fence.snapshot_id, gen=self.generation, **extra)

    async def begin(self, base, visibility):
        self.main = base = canonical_base(base)
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'begin')      # also bounds the wait for a row a stuck session holds
            snap = await self.lock(db)
            context = (snap.extra_data or {}).get('archive_capture')
            source = {'base': base, 'visibility': str(visibility), 'tenant_id': str(self.fence.tenant_id), 'resource_id': str(self.fence.resource_id)}
            if context:
                if context.get('version') != 1 or context.get('source') != source:
                    raise ArchiveConflict('archive capture source context changed')
                self.generation = UUID(context['generation'])
            else:
                self.generation = uuid4()
                snap.extra_data = {**(snap.extra_data or {}), 'archive_capture': {
                    'version': 1, 'generation': str(self.generation), 'source': source, 'phase': 'census'}}
            await self._location(db, base)
        await self.recover()

    async def recover(self):
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'recover')
            await self.lock(db)
            await db.execute(update(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
                Folder.capture_generation == self.generation, Folder.state == 'reading')
                # A read our own turn deferral or lease loss cut short is not a failed attempt;
                # counting it left a later real failure with no repair retry (fresh-1: 16-25 claims).
                .values(state='pending', logical_attempts=Folder.logical_attempts - 1))
            # An older build failed these on their first answer, whatever Microsoft's code was: ask again.
            await db.execute(update(Item).where(Item.snapshot_id == self.fence.snapshot_id,
                Item.capture_generation == self.generation, Item.state == 'failed', Item.gap_kind == 'export_item_error')
                .values(state='export_pending', gap_kind=None))
            await db.execute(update(Item).where(Item.snapshot_id == self.fence.snapshot_id,
                Item.capture_generation == self.generation, Item.state == 'exporting').values(state='export_pending'))

    async def _location(self, db, base):
        if base != self.main:
            await self.mark_not_for_older_builds(db)
        key = digest(base, '', 'root')
        existing = await db.get(Folder, (self.fence.snapshot_id, self.generation, key))
        if existing:
            return existing.gap_kind != 'location_cap'
        count = await db.scalar(select(func.count()).select_from(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
            Folder.capture_generation == self.generation, Folder.phase == 'root', Folder.state != 'excluded'))
        over = count >= self.max_locations
        db.add(Folder(snapshot_id=self.fence.snapshot_id, capture_generation=self.generation, scope_key=key,
            phase='root', base_url=base, folder_id='', next_url=base,
            state='unresolved' if over else 'pending', gap_kind='location_cap' if over else None))
        await db.flush()
        return not over

    async def mark_not_for_older_builds(self, db, reason='archive_read_where_listed'):
        """Older builds must not measure themselves against this run (_NOT_FOR_OLDER_BUILDS). Marked as soon as it is known,
        not when the run is published: after a rollback an older build may publish it. ``reason``: the extra_data key by which
        COPY_SOURCE_ELIGIBLE of this build still accepts the backup. Any number of times, with any reason; the caller holds
        the snapshot row (lock)."""
        snap = await db.get(Snapshot, self.fence.snapshot_id)
        extra, mark = snap.extra_data or {}, {'chat_carry_forward_failed': True, reason: True}
        if reason == 'archive_read_where_listed' and _BEYOND_OLDER_BUILDS in extra:
            return          # by that key a64217d6 would accept it
        if reason == _BEYOND_OLDER_BUILDS:
            extra = {k: v for k, v in extra.items() if k != 'archive_read_where_listed'}
        if not mark.keys() <= extra.keys() or extra != (snap.extra_data or {}):
            snap.extra_data = {**extra, **mark}

    async def add_location(self, base):
        async with self.factory.begin() as db:
            await self.lock(db)
            await self._location(db, canonical_base(base))

    def _next_first(self):
        return Folder.phase.desc(), Folder.scope_key

    async def claim_scope(self):
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await db.scalar(select(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
                Folder.capture_generation == self.generation, Folder.state == 'pending',
                Folder.phase.in_(('tree', 'root', 'items', 'children')))
                .order_by(*self._next_first()).limit(1).with_for_update(skip_locked=True))
            if row is None:
                return None
            row.state = 'reading'
            row.logical_attempts += 1
            return {c.name: getattr(row, c.key) for c in Folder.__table__.columns}

    async def _scope(self, db, scope):
        row = await db.get(Folder, (self.fence.snapshot_id, self.generation, scope['scope_key']), with_for_update=True)
        if row is None or row.scope_generation != scope['scope_generation']:
            raise ArchiveConflict('archive scope generation changed')
        return row

    async def _folder_observations(self, scope):
        """A single streaming read before Graph. Include both generations of the same scope."""
        if scope['phase'] == 'items':
            query = select(Item.external_id, Item.location, Item.scope_generation, Item.change_key).where(
                Item.snapshot_id == self.fence.snapshot_id, Item.capture_generation == self.generation,
                Item.scope_key == scope['scope_key'])
        else:
            query = select(Folder.folder_id, Folder.base_url, Folder.parent_generation,
                Folder.evidence['child_counts'].label('child_counts')).where(
                Folder.snapshot_id == self.fence.snapshot_id, Folder.capture_generation == self.generation,
                Folder.parent_scope_key == scope['scope_key'], Folder.phase == 'membership')
        known, current = {}, 0
        async with self.factory() as db:
            await _bounded(db, self.fence.snapshot_id, 'folder_observations')
            rows = await db.stream(query.execution_options(yield_per=1024))
            async for batch in rows.partitions():
                for key, route, generation, version in batch:
                    if route != scope['base_url'] and scope['phase'] == 'items':
                        raise ArchivePageError('observation_route_changed')
                    stamp = _observation(key, version)
                    active = generation == scope['scope_generation']
                    current += int(active)
                    known[stamp] = active or known.get(stamp, False)
                    if len(known) > scope['declared_count']:
                        raise ArchivePageError('observation_changed')
                self.on_progress()
        if current != scope['observed_count']:
            raise ArchivePageError('observation_count_changed')
        return known

    async def page(self, scope, page, request_url, *, delta=False):
        if not isinstance(page, dict) or not isinstance(page.get('value'), list):
            raise ArchivePageError('archive collection is malformed')
        if len(page['value']) > 10000:
            raise ArchivePageError('archive page descriptor limit exceeded')
        tree = scope['phase'] == 'tree'     # its links name the mailbox, its context need not
        through_main = (scope.get('evidence') or {}).get('through_main')        # settle_at_home
        base = scope['base_url'] if tree else page_base(page, self.main if through_main else scope['base_url'])
        # Redirect context proves the route of this response; no display-name alias.
        nxt = page.get(_NEXT_LINK)
        if through_main and base == self.main and not page['value'] and nxt is None and request_url == scope['next_url']:
            raise ArchivePageError('the main archive did not redirect')     # it holds nothing of a folder that lives elsewhere
        if nxt is not None or tree:
            link = nxt or page.get(_DELTA_LINK) or ''
            if tree and _lists_another_mailbox(link, base):
                from shared.provider_read import ProviderReadError
                raise ProviderReadError('archive_folder_list_redirected', status=308)
            validate_cursor(link, base, scope['phase'], _folder_in(link) if through_main else scope['folder_id'])
        fingerprint = digest(page)
        receipt_key = digest('page', scope['scope_key'], scope['scope_generation'], request_url)
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            receipt = await db.get(Folder, (self.fence.snapshot_id, self.generation, receipt_key))
            if receipt:
                if receipt.evidence.get('digest') != fingerprint:
                    raise ArchiveConflict('archive page replay changed evidence')
                return
            self._validate_page_cursor(row, scope, page, request_url, delta)
            if nxt:
                cycle = await db.get(Folder, (self.fence.snapshot_id, self.generation,
                    digest('page', scope['scope_key'], scope['scope_generation'], nxt)))
                if nxt == request_url or cycle:
                    raise ArchivePageError('archive continuation cycle')
            if not await self._location(db, base):
                row.state, row.gap_kind = 'unresolved', 'location_cap'
                return False
            ordinal = row.page_ordinal + 1
            if row.phase == 'items':
                inserted_count = await self._insert_items(db, row, base, ordinal, page['value'])
            elif tree:
                inserted_count = await self._insert_tree(db, row, page['value'])
            else:
                inserted_count = await self._insert_memberships(db, row, base, page['value'])
            db.add(Folder(snapshot_id=self.fence.snapshot_id, capture_generation=self.generation,
                scope_key=receipt_key, phase='receipt', base_url=base, folder_id=row.folder_id,
                parent_scope_key=row.scope_key, parent_generation=row.scope_generation, state='complete',
                terminal_page=True, evidence={'digest': fingerprint}, page_ordinal=ordinal))
            row.page_ordinal = ordinal
            row.next_url = nxt
            row.terminal_page = not nxt
            await db.flush()
            self._settle_page(row, base, nxt, inserted_count, delta)

    def _item_values(self, row, base, ordinal, entries):
        unique = {}
        for item in entries:
            if not isinstance(item, dict) or not isinstance(item.get('id'), str) or not item['id']:
                raise ArchivePageError('archive item identity missing')
            key = item['id']
            old = unique.get(key)
            # Once two observations disagree, a third occurrence cannot erase that conflict.
            conflict = old is not None and (old['gap_kind'] is not None or old['change_key'] != item.get('changeKey'))
            unique[key] = {
                'snapshot_id': self.fence.snapshot_id, 'capture_generation': self.generation,
                'scope_key': row.scope_key, 'scope_generation': row.scope_generation, 'external_id': key,
                'location': base, 'folder_id': row.folder_id, 'change_key': item.get('changeKey'),
                'item_type': item.get('type'), 'size': item.get('size'), 'display_path': row.display_path,
                'page_ordinal': ordinal, 'receipt': {}, 'state': 'failed' if conflict else 'discovered',
                'gap_kind': 'source_changed' if conflict else None,
            }
        return list(unique.values())

    async def _insert_items(self, db, row, base, ordinal, entries):
        values = self._item_values(row, base, ordinal, entries)
        inserted_count = 0
        for start in range(0, len(values), 200):
            stmt = insert(Item).values(values[start:start + 200])
            # Same occurrence with changed source proof is never last-writer-wins.
            changes = await db.execute(stmt.on_conflict_do_update(index_elements=['snapshot_id', 'capture_generation', 'scope_key', 'scope_generation', 'external_id'],
                set_={'state': text("CASE WHEN EXCLUDED.gap_kind IS NOT NULL OR archive_item_work.change_key IS DISTINCT FROM EXCLUDED.change_key OR archive_item_work.location <> EXCLUDED.location THEN 'failed' ELSE archive_item_work.state END"),
                      'gap_kind': text("CASE WHEN EXCLUDED.gap_kind IS NOT NULL OR archive_item_work.change_key IS DISTINCT FROM EXCLUDED.change_key OR archive_item_work.location <> EXCLUDED.location THEN 'source_changed' ELSE archive_item_work.gap_kind END")}).returning(text('(xmax = 0) AS inserted')))
            inserted_count += sum(bool(r[0]) for r in changes)
        return inserted_count

    async def _insert_memberships(self, db, row, base, entries):
        inserted_count = 0
        memberships = {}
        if not all(isinstance(child, dict) and isinstance(child.get('id'), str) and child['id'] for child in entries):
            raise ArchivePageError('archive folder identity missing')
        redirected = row.phase == 'children' and base != row.base_url
        if redirected:      # another mailbox answered, with its own ids: they are opened there, and are none of this mailbox's
            row.evidence = {**(row.evidence or {}), 'redirected': True}
        if row.phase == 'root' and row.base_url == self.main and any(folder_base(child, base) != base for child in entries):
            # Who counts the top level (open_from_main). A folder that lives elsewhere may carry its home's parent id.
            if own := next((child for child in entries if folder_base(child, base) == base and child.get('parentFolderId')), None):
                row.evidence = {**(row.evidence or {}), 'top': own['parentFolderId']}
        for child in entries:
            route = folder_base(child, base)
            if not await self._location(db, route):
                continue
            target_key = digest(route, child['id'], 'items')
            member_key = digest('membership', row.scope_key, row.scope_generation, target_key, *([base] if redirected else []))
            memberships[member_key] = dict(snapshot_id=self.fence.snapshot_id,
                capture_generation=self.generation, scope_key=member_key, phase='membership',
                base_url=route, folder_id=child['id'], parent_scope_key=row.scope_key,
                parent_generation=row.scope_generation, state='complete', terminal_page=True,
                evidence={'target_key': target_key,
                    'child_counts': [child.get('totalItemCount'), child.get('childFolderCount')],
                    'children_key': digest(base, child['id'], 'children') if child.get('childFolderCount') != 0 else None,
                    **({'issuer': base} if redirected else {})})
            await self._plan_child(db, row, base, route, child)
        values = list(memberships.values())
        for start in range(0, len(values), 200):
            inserted = await db.execute(insert(Folder).values(values[start:start + 200])
                .on_conflict_do_nothing().returning(Folder.scope_key))
            inserted_count += len(inserted.all())
        return inserted_count

    async def _insert_tree(self, db, row, entries):
        """Keep the folders of one page of the main archive's list of all folders (phase 'tree'), one row each; a later
        mention of a folder replaces the earlier one. A route that is none is left out: the main archive leads there."""
        latest = {}
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get('id'), str) or not entry['id']:
                continue
            try:
                folder_base(entry, row.base_url)
            except ArchivePageError:
                entry = {**entry, 'parentMailboxUrl': None}
            latest[entry['id']] = None if '@removed' in entry else _tree_entry(entry)
        values = [dict(snapshot_id=row.snapshot_id, capture_generation=row.capture_generation,
            scope_key=digest('tree', row.scope_key, row.scope_generation, key), phase='membership', base_url=row.base_url,
            folder_id=key, parent_scope_key=row.scope_key, parent_generation=row.scope_generation, terminal_page=True,
            state='complete' if folder else 'excluded', evidence={'folder': folder} if folder else {}) for key, folder in latest.items()]
        for start in range(0, len(values), 200):
            query = insert(Folder).values(values[start:start + 200])
            await db.execute(query.on_conflict_do_update(index_elements=['snapshot_id', 'capture_generation', 'scope_key'],
                set_={'state': query.excluded.state, 'evidence': query.excluded.evidence}))
        return len(latest)

    async def _several(self, db):
        return await db.scalar(select(func.count()).select_from(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
            Folder.capture_generation == self.generation, Folder.phase == 'root', Folder.state != 'excluded')) > 1

    async def open_from_main(self, read_folder):
        """An archive over several mailboxes: the main archive keeps the complete folder tree (learn.microsoft.com/graph/
        archive-mailbox-mail-api), but its child listings can leave folders out, and some it does not even count. So its
        list of all folders is read too, once per run (phase 'tree'), and every folder in it that this run does not know is
        opened, one level per call; its parent is asked for (phase 'tree' with a folder id) when nobody named that one.
        Returns whether there is anything more to read."""
        while True:
            async with self.factory.begin() as db:
                await _bounded(db, self.fence.snapshot_id, 'open_from_main')
                await self.lock(db)
                if not await self._several(db):
                    return False
                await self.mark_not_for_older_builds(db)    # an older build may have found the second mailbox
                key = (self.fence.snapshot_id, self.generation, digest(self.main, '', 'tree'))
                tree = await db.get(Folder, key)
                if tree is None:
                    db.add(Folder(snapshot_id=key[0], capture_generation=key[1], scope_key=key[2], phase='tree',
                        base_url=self.main, folder_id='', state='pending', next_url=self.main + '/delta', evidence={}))
                    return True
                unknown = await self._unknown(db, tree)
                root = await db.get(Folder, (*key[:2], digest(self.main, '', 'root')), with_for_update=True)
                if 'top' not in root.evidence or 'top_count' in root.evidence:
                    return await self._open_unknown(db, tree, *unknown)
            facts = await self._top_facts(root.evidence['top'], read_folder)
            async with self.factory.begin() as db:
                await self.lock(db)
                root = await db.get(Folder, (*key[:2], root.scope_key), with_for_update=True)
                root.evidence = {**root.evidence, **facts}

    async def _top_facts(self, top, read_folder):
        """What the main archive says of its top folder: how many folders it counts there (None: it does not say), and the
        folder above, the mailbox root, where Recoverable Items lies too. Asked once more when nothing is answered;
        ``top_error``: nothing the second time either (_name_the_rest)."""
        import httpx
        from shared.archive_diagnostics import graph_error
        from shared.provider_http import response_byte_limit
        from shared.provider_read import ProviderReadError
        parent, error = None, None
        for _ask in range(2):
            try:
                with response_byte_limit(65536):
                    parent, error = await read_folder(self.main + '/' + quote(top, safe='')), None
                break
            except Exception as exc:
                if not isinstance(exc, (httpx.HTTPError, ProviderReadError, TimeoutError)) and type(exc).__name__ != 'GraphRetryExhaustedError':
                    raise
                noted = provider_error.note(exc, 'archive_folder_count', snapshot=self.fence.snapshot_id)
                error = {'type': type(exc).__name__, **graph_error(exc), 'message': str(exc)[:500], **provider_error.ref(noted)}
                if _lasting(error['status']):
                    error = None
                    break
        parent = parent if isinstance(parent, dict) and parent.get('id') == top else {}
        count = parent.get('childFolderCount')
        return {'top_count': count if type(count) is int and count >= 0 else None, 'above': parent.get('parentFolderId'),
                **({'top_error': error} if error else {})}

    async def _unknown(self, db, tree):
        """The folders the main archive names and this run has not met under the main archive's id: (known folders by id, scope
        of the listing by folder id, {listed or known parent: entries of its list of all folders}, {folder id to ask the main
        archive for: entries whose place it would show}). Left out on purpose: what lies beside the top folder, directly
        below the mailbox root (Recoverable Items), and everything in it."""
        await db.execute(text('SET LOCAL enable_nestloop = off'))
        known = {row.folder_id: row for row in await db.execute(text(_KNOWN_TO_MAIN), self.params(main=self.main))}
        listed = dict((await db.execute(select(Folder.folder_id, Folder.scope_key).where(
            Folder.snapshot_id == self.fence.snapshot_id, Folder.capture_generation == self.generation, Folder.phase == 'children',
            Folder.base_url == self.main, Folder.state.in_(('complete', 'unresolved'))))).tuples().all())
        entries = {entry['id']: entry for entry in await db.scalars(text("""SELECT evidence->'folder' AS entry FROM archive_folder_work
            WHERE snapshot_id=:sid AND capture_generation=:gen AND parent_scope_key=:tree AND parent_generation=:tree_gen
              AND phase='membership' AND state='complete' ORDER BY scope_key""").columns(entry=JSON),
            self.params(tree=tree.scope_key, tree_gen=tree.scope_generation))}
        root = await db.get(Folder, (tree.snapshot_id, tree.capture_generation, digest(self.main, '', 'root')))
        if 'top' not in root.evidence:
            tops = [(known[key].base_url == self.main, entry['parentFolderId']) for key, entry in entries.items()
                    if key in known and known[key].parent_scope_key == root.scope_key and entry.get('parentFolderId')]
            if len(tops := {top for own, top in tops if own} or {top for _, top in tops}) == 1:
                root.evidence = {**root.evidence, 'top': next(iter(tops))}
        if root.evidence.get('top'):
            listed[root.evidence['top']] = root.scope_key
        inside, above = known.keys() | listed.keys(), root.evidence.get('above')

        def ask(entry):
            """The id on the way up from ``entry`` that the list gives no place; None: the way ends in a known folder or at the root."""
            way = set()
            while entry['id'] != above and not str(entry.get('wellKnownName') or '').lower().endswith('recoverableitemsroot'):
                parent = entry.get('parentFolderId')
                if entry['id'] in way or not parent:
                    return entry['id']
                if parent in inside or parent == above:
                    return None
                if parent not in entries:
                    return parent
                way.add(entry['id'])
                entry = entries[parent]
        below, unplaced = {}, {}
        for key, entry in entries.items():
            if key in known:
                continue
            if entry.get('parentFolderId') in inside:
                below.setdefault(entry['parentFolderId'], []).append(entry)
            elif key not in inside and (asked := ask(entry)):
                unplaced.setdefault(asked, []).append(entry)
        return known, listed, below, unplaced

    async def _open_unknown(self, db, tree, known, listed, below, unplaced):
        """Plan them: child-folder listings an older worker asked for elsewhere, the folders of the list of all folders whose
        parent was read, and the question for a folder that has no place yet. Without a place in the answer the folder is read
        all the same (_open_unplaced), unless it may belong to Recoverable Items: what lies above the top folder is not known."""
        planned, root = 0, await db.get(Folder, (tree.snapshot_id, tree.capture_generation, digest(self.main, '', 'root')))
        for parent, folder in known.items():
            if parent not in listed and (parent in below or folder.child_count != '0'):
                planned += await self._list_children(db, folder)
        for parent, children in below.items():
            if parent in listed:
                planned += await self._insert_memberships(db, await db.get(Folder, (tree.snapshot_id, tree.capture_generation, listed[parent])),
                                                          self.main, children)
        for asked, entries in unplaced.items():
            key = (tree.snapshot_id, tree.capture_generation, digest(self.main, asked, 'tree'))
            question = await db.get(Folder, key)
            if question is None:
                db.add(Folder(snapshot_id=key[0], capture_generation=key[1], scope_key=key[2], phase='tree', base_url=self.main,
                    folder_id=asked, parent_scope_key=tree.scope_key, parent_generation=tree.scope_generation, state='pending',
                    next_url=self.main + '/' + quote(asked, safe=''), display_path='/' + entries[0]['displayName'], evidence={}))
                planned += 1
            elif (question.state in ('complete', 'unresolved') and _answered(question) and 'opened' not in question.evidence
                  and root.evidence.get('above')):
                await self._open_unplaced(db, question, entries)
                planned += 1
        return bool(planned)

    async def _open_unplaced(self, db, question, entries):
        """The main archive names these folders with their ids, but ``question`` did not tell where they belong: they are
        opened under their own names, and noted. When the main archive redirected the question, the folder above them lives
        there: it is opened too if nobody listed it, and they lie below it. (Their listing is this question, not the top
        level's: they stand for none of the folders the main archive counts there.)"""
        itself = [e for e in entries if e['id'] == question.folder_id]
        opened = unplaced = itself or [e for e in entries if e.get('parentFolderId') == question.folder_id]
        above, path = None if itself else question.evidence.get('lives_at'), ''
        if above:
            home, path = folder_base(above, self.main), '/' + above['displayName']
            there = await db.get(Folder, (question.snapshot_id, question.capture_generation, digest(home, above['id'], 'items')))
            if there is None or there.state == 'excluded':
                await self._location(db, home)
                await self._plan_child(db, question, home, home, above, path=path)
                unplaced = [above]
            else:
                unplaced, path = [], there.display_path
        question.display_path = path
        await self._insert_memberships(db, question, self.main, opened)
        question.state, question.terminal_page, question.next_url, question.gap_kind = 'complete', True, None, None
        question.evidence = {**question.evidence, 'opened': True}
        for folder in unplaced:
            await self._note_unplaced(db, folder, question.scope_key, {'reached': True} if itself or above else {})

    async def _note_unplaced(self, db, folder, parent=None, evidence=None):
        """``parent``: the question it was opened from (_open_unplaced); None: it was not opened. ``reached``: nor is the
        folder above it left unread (_out_of_reach)."""
        await db.merge(Folder(snapshot_id=self.fence.snapshot_id, capture_generation=self.generation, phase='tree', state='unresolved',
            scope_key=digest(self.main, folder['id'], 'unplaced'), base_url=self.main, folder_id=folder['id'], gap_kind='folder_unplaced',
            parent_scope_key=parent, display_path='/' + folder['displayName'], logical_attempts=2, evidence=evidence or {}))

    async def place(self, scope, answer):
        """What the main archive says of a folder without a place (_open_unknown): kept as another entry of its list of all
        folders. An answer under another id is another mailbox's: it says nothing about the main archive's tree, but where
        the folder lives (_open_unplaced)."""
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            if isinstance(answer, dict) and isinstance(answer.get('id'), str) and answer['id']:
                home = folder_base(answer, self.main) if answer.get('parentMailboxUrl') else page_base(answer, self.main)
                answer = {**answer, 'parentMailboxUrl': home[:-len('/folders')]}
                if answer['id'] == row.folder_id:
                    await self._insert_tree(db, await db.get(Folder, (row.snapshot_id, row.capture_generation, row.parent_scope_key)), [answer])
                elif home != self.main:
                    row.evidence = {'lives_at': _tree_entry(answer)}
            row.state, row.terminal_page, row.next_url, row.gap_kind = 'complete', True, None, None

    async def _list_children(self, db, member):
        """Ask the main archive for the child folders of a folder it named, if this run has not."""
        key = (self.fence.snapshot_id, self.generation, digest(self.main, member.folder_id, 'children'))
        items = await db.get(Folder, (*key[:2], member.target_key))
        if items is None or await db.get(Folder, key) is not None:
            return 0
        db.add(Folder(snapshot_id=key[0], capture_generation=key[1], scope_key=key[2], phase='children', base_url=self.main,
            folder_id=member.folder_id, parent_scope_key=member.parent_scope_key, parent_generation=member.parent_generation,
            display_path=items.display_path, declared_count=member.child_count and int(member.child_count),
            next_url=f'{self.main}/{member.folder_id}/childFolders',
            evidence={'request_base': self.main, 'response_base': self.main, 'explicit_route': True, 'folder_shape': items.evidence.get('folder_shape'),
                      **({} if member.base_url == self.main else {'home': member.base_url})}))
        return 1

    async def _plan_child(self, db, row, base, route, child, *, path=None):
        """Plan a folder that ``base`` listed and ``route`` holds: its child folders where its id was issued, its items where
        they are. With ``path`` (settle_at_home) no listing is its parent: a listing read again does not take it back."""
        parent = {} if path else {'parent_scope_key': row.scope_key, 'parent_generation': row.scope_generation}
        path = path or row.display_path + '/' + str(child.get('displayName') or child['id'])
        declared = child.get('childFolderCount')
        for phase in ('items', 'children'):
            if phase == 'children' and declared == 0:
                continue
            at = route if phase == 'items' else base
            key = digest(at, child['id'], phase)
            count = declared if phase == 'children' else child.get('totalItemCount')
            tail = 'items' if phase == 'items' else 'childFolders'
            url = f'{at}/{child["id"]}/{tail}'
            old = await db.get(Folder, (self.fence.snapshot_id, self.generation, key))
            if old is None:
                db.add(Folder(snapshot_id=self.fence.snapshot_id, capture_generation=self.generation,
                    scope_key=key, phase=phase, base_url=at, folder_id=child['id'], **parent,
                    display_path=path, declared_count=count,
                    next_url=url,
                    evidence={'request_base': row.base_url, 'response_base': base, 'explicit_route': bool(child.get('parentMailboxUrl')),
                              'folder_shape': folder_shape(child),
                              **({} if base == route else {'minted_by': base} if phase == 'items' else {'home': route})}))
                continue
            if not parent:
                old.parent_scope_key = old.parent_generation = None
            if old.state == 'excluded':
                old.state = 'pending'
                old.scope_generation += 1
                old.page_ordinal = old.observed_count = 0
                old.terminal_page = False
                old.next_url = url
                old.parent_generation = parent.get('parent_generation')
                old.parent_scope_key = parent.get('parent_scope_key')
                old.declared_count = count
                old.evidence = {**{k: v for k, v in (old.evidence or {}).items() if k not in _FROM_HOME}, 'folder_shape': folder_shape(child)}
            elif old.base_url != at or old.folder_id != child['id']:
                raise ArchiveConflict('archive scope hash collision')

    async def settle_at_home(self, scope, answer, *, gone=None):
        """A folder listed by another mailbox than the one that holds it: what its home answered for it (GET home/folders/{id};
        None: no usable answer; ``gone``: its 404). Home's own folder is planned under home's id and read there, once however
        many mailboxes list it. The main archive does not know another mailbox's ids: a 404 of its own says nothing about the
        folder, which it names itself (judge_children checks). An auxiliary mailbox that does not know the main archive's
        id: the main archive is asked for the items and redirects, as Microsoft documents it. Any other answer: items and
        child folders are read at home under the listed id. Returns whether this scope is settled."""
        home, own = scope['base_url'], None
        if isinstance(answer, dict) and isinstance(answer.get('id'), str) and answer['id'] and (
                answer.get('parentMailboxUrl') or answer.get('@odata.context')):
            try:
                if (folder_base(answer, home) if answer.get('parentMailboxUrl') else page_base(answer, home)) == home:
                    own = answer
            except ArchivePageError:
                pass
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            evidence = {k: v for k, v in row.evidence.items() if k not in ('gateway_deferrals', *_FROM_HOME)}
            settled = own is not None and own['id'] != row.folder_id
            if own is not None:
                await self._plan_child(db, row, home, home, own, path=row.display_path)
                evidence['home_id'] = own['id']
                if settled:
                    evidence['same_as'] = digest(home, own['id'], 'items')
            elif gone and home == self.main:
                settled, evidence['basis'], evidence['error'] = True, 'lives_in_main', gone
            else:
                evidence['home_id'] = None
                if gone and evidence['minted_by'] == self.main:
                    evidence['through_main'], evidence['error'] = True, gone
                    row.next_url = f'{self.main}/{row.folder_id}/items'
                elif home != self.main and not gone:
                    await self._plan_child(db, row, home, home, {'id': row.folder_id, 'childFolderCount':
                        0 if evidence['folder_shape']['child_count'] == 0 else None}, path=row.display_path)
            row.evidence = evidence
            scope.update(evidence=evidence, next_url=row.next_url)
            if settled:
                row.state, row.terminal_page, row.next_url, row.gap_kind = 'complete', True, None, None
            return settled

    async def judge_children(self):
        """The verdict on an archive over several mailboxes, once nothing is left to read. The main archive's list of all
        folders is a question like any other: not answered (timeout, 5xx, throttled), it is a cause for PARTIAL, and no gap is
        Microsoft's; refused, redirected or useless, it is noted (_NOTED_KIND). Then, for every short child-folder listing:
        - The main archive: complete only when its own two lists (childFolders, the list of all folders) name as many
          children as it counts, for the top level too. It counts folders of its own that nobody else can vouch for.
        - An auxiliary mailbox's listing of a folder that another one holds: complete too when the folder's home names as
          many. (Its listing of its own folders is repaired and judged as in an archive with one mailbox.)
        Short, and Microsoft answered every question: noted. A question open: a cause for PARTIAL.
        And every folder somebody named and this run did not open is named: _name_the_rest."""
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'judge_children')
            await self.lock(db)
            if not await self._several(db):
                return
            await db.execute(text('SET LOCAL enable_nestloop = off'))
            tree = await db.get(Folder, (self.fence.snapshot_id, self.generation, digest(self.main, '', 'tree')))
            answered = _answered(tree)
            if tree.state == 'unresolved':
                tree.gap_kind = ('folder_list_unanswered' if not answered else 'folder_list_refused'
                                 if _lasting(((tree.evidence or {}).get('error') or {}).get('status')) else 'folder_list_unusable')
                tree.logical_attempts = max(2, tree.logical_attempts)
            await self._name_the_rest(db, tree, answered)
            for key, named, at_home in (await db.execute(text(_NAMED), self.params(main=self.main))).all():
                row = await db.get(Folder, (self.fence.snapshot_id, self.generation, key))
                main, evidence = row.base_url == self.main, {k: v for k, v in row.evidence.items() if k != 'short'}
                if row.phase == 'root':
                    row.declared_count = evidence['top_count']
                if row.declared_count is None:
                    continue
                proof = evidence.get('count_reconciliation')
                counted = max(row.declared_count, (proof or {}).get('final_count') or 0)
                if (named if main else max(named, at_home)) >= counted:
                    evidence['basis'] = 'main_names_as_many' if main else 'home_names_as_many'
                    if proof:
                        evidence['count_reconciliation'] = {**proof, 'stable': True, 'basis': evidence['basis']}
                    row.state, row.terminal_page, row.next_url, row.gap_kind = 'complete', True, None, None
                elif main or _elsewhere(row):
                    row.state, row.gap_kind = 'unresolved', row.gap_kind or 'count_shortfall'
                    # Not listed anew by a later turn: the verdict is on what is there (repair).
                    row.logical_attempts = max(2, row.logical_attempts)
                    if answered and _answered(row):
                        evidence['short'] = True
                if main:
                    row.observed_count = named
                row.evidence = evidence

    async def _name_the_rest(self, db, tree, answered):
        """Folders somebody named that this run could not open: those the list of all folders gives no place (_open_unplaced
        noted the ones it opened), and those an auxiliary mailbox says live in the main archive (settle_at_home) that the main
        archive does not name. Its id for them is unknown, so they are told by their path. The path decides only whether
        something is said, never what is read."""
        known, _, _, unplaced = await self._unknown(db, tree)
        unsaid = (await db.get(Folder, (tree.snapshot_id, tree.capture_generation, digest(self.main, '', 'root')))).evidence.get('top_error')
        for row in (await db.scalars(select(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
                Folder.capture_generation == self.generation, Folder.phase == 'tree', Folder.gap_kind == 'folder_unplaced'))).all():
            if row.parent_scope_key is None or row.folder_id in known and known[row.folder_id].parent_scope_key != row.parent_scope_key:
                row.state = 'excluded'          # said anew below, or a listing named it since
        for asked, entries in unplaced.items():
            question = await db.get(Folder, (tree.snapshot_id, tree.capture_generation, digest(self.main, asked, 'tree')))
            if not _answered(question):
                continue        # a cause for PARTIAL itself
            if unsaid:          # they may be Recoverable Items, left out on purpose: that question is the open one
                question.state, question.terminal_page, question.gap_kind = 'unresolved', False, 'enumeration_failed'
                question.evidence, question.logical_attempts = {**question.evidence, 'error': unsaid}, max(2, question.logical_attempts)
                continue
            question.state = 'excluded' if question.state == 'unresolved' else question.state
            for entry in entries:
                await self._note_unplaced(db, entry)
        for key, named in (await db.execute(text(_SAID_TO_LIVE_IN_MAIN), self.params(main=self.main))).all():
            row = await db.get(Folder, (tree.snapshot_id, tree.capture_generation, key))
            row.state, row.terminal_page, row.gap_kind = ('complete', True, None) if named else ('unresolved', False, 'enumeration_failed')
            if not named:       # noted when the main archive answered both questions: this id, and its list of all folders
                row.evidence, row.logical_attempts = {**row.evidence, 'missing_reads': 2 if answered else 1}, max(2, row.logical_attempts)
        await db.execute(text("""UPDATE archive_folder_work SET evidence=(evidence::jsonb || '{"short": true}')::json WHERE snapshot_id=:sid
            AND capture_generation=:gen AND phase='items' AND state='unresolved' AND terminal_page AND evidence->>'through_main'='true'"""), self.params())

    @staticmethod
    def _validate_page_cursor(row, scope, page, request_url, delta):
        if delta:
            if (not _can_check_delta(row) or row.evidence != scope['evidence']
                    or row.declared_count != scope['declared_count'] or row.observed_count != scope['observed_count']
                    or len(page['value']) != row.declared_count - row.observed_count):
                raise ArchiveConflict('archive repair scope changed')
        elif row.state != 'reading' or row.next_url != request_url:
            raise ArchiveConflict('archive page cursor moved')

    @staticmethod
    def _settle_page(row, base, nxt, inserted_count, delta):
        row.observed_count += inserted_count
        row.evidence = {**{k: v for k, v in (row.evidence or {}).items() if k != 'waited_s'}, 'response_base': base}
        if not nxt:
            row.state = 'complete'
            if row.declared_count is not None and row.observed_count < row.declared_count:
                row.state, row.gap_kind = 'unresolved', 'count_shortfall'
                folder_gap(row, "listing_shortfall")
        if delta:
            if row.observed_count != row.declared_count or not row.terminal_page:
                raise ArchivePageError('delta_commit_mismatch')
            row.gap_kind = None
            row.evidence = {**row.evidence, 'delta_repair': {**row.evidence['delta_repair'],
                'outcome': 'verified', 'added': inserted_count}, 'count_reconciliation': {
                **row.evidence.get('count_reconciliation', {}), 'stable': True, 'basis': 'verified_delta'}}

    async def gateway_deferral(self, scope):
        """Count one turn this folder's own read was deferred by a gateway 502/504."""
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            count = (row.evidence or {}).get('gateway_deferrals', 0) + 1
            row.evidence = {**(row.evidence or {}), 'gateway_deferrals': count}
            return count

    async def list_deferral(self, scope, seconds):
        """Whether the main archive's list of all folders kept this run waiting, at Microsoft's request and without a page, as
        long as a request that answers 5xx is given (PROVIDER_5XX_GIVE_UP_S): it must not hold the whole backup."""
        from shared.provider_http import _give_up_after_s
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            waited = (row.evidence or {}).get('waited_s', 0) + (seconds or 0)
            row.evidence = {**(row.evidence or {}), 'waited_s': waited}
            return waited >= _give_up_after_s()

    async def fail_scope(self, scope, error):
        gone = getattr(error, 'status_code', getattr(getattr(error, 'response', None), 'status_code', None)) == 404
        noted = None if gone else provider_error.note(error, 'archive_folder', snapshot=self.fence.snapshot_id)
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            row.state, row.gap_kind = 'unresolved', getattr(error, 'stage', 'enumeration_failed')[:64]
            row.error_count += 1
            from shared.archive_diagnostics import graph_error
            failed = {'type': type(error).__name__, **graph_error(error), 'message': str(error)[:500], **provider_error.ref(noted)}
            if (row.evidence or {}).get('through_main') and (isinstance(error, ArchivePageError) or _lasting(failed['status'])):
                failed = row.evidence['error']      # that way does not lead there either: the 404 of its home stands
            row.evidence = {**(row.evidence or {}), 'error': failed}
            if row.evidence['error']['status'] == 404:
                row.evidence = {**row.evidence, 'missing_reads': row.evidence.get('missing_reads', 0) + 1}
            folder_gap(row, "enumeration")
            delay = getattr(error, 'retry_after', None)
            if delay is not None:
                row.not_before = datetime.now(timezone.utc) + timedelta(seconds=max(0, delay))

    async def restart(self, scope):
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            if row.restart_count >= 1:
                row.state, row.gap_kind = 'unresolved', 'cursor_restart_exhausted'
                return False
            # Descendants from an invalidated folder census cannot certify this generation.
            await db.execute(text('''WITH RECURSIVE descendants AS (
                SELECT scope_key FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen AND parent_scope_key=:key
                UNION ALL SELECT f.scope_key FROM archive_folder_work f JOIN descendants d ON f.parent_scope_key=d.scope_key
                WHERE f.snapshot_id=:sid AND f.capture_generation=:gen)
                UPDATE archive_folder_work SET state='excluded' WHERE snapshot_id=:sid AND capture_generation=:gen
                AND scope_key IN (SELECT scope_key FROM descendants)'''), self.params(key=row.scope_key))
            row.scope_generation += 1
            row.restart_count += 1
            row.page_ordinal = row.observed_count = 0
            row.terminal_page = False
            at = self.main if (row.evidence or {}).get('through_main') else row.base_url
            row.next_url = at if row.phase == 'root' else at + '/' + (quote(row.folder_id, safe='') or 'delta') if row.phase == 'tree' else f'{at}/{row.folder_id}/{"items" if row.phase == "items" else "childFolders"}'
            row.state, row.gap_kind = 'pending', None
            return True

    async def _refresh_count(self, scope, read_folder, *, after=False):
        """Read metadata outside the owner transaction, with durable finite evidence."""
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            proof = dict((row.evidence or {}).get('count_reconciliation') or {})
            key = 'after_reads' if after else 'before_reads'
            done = 'after_done' if after else 'before_done'
            if proof.get(done):
                return
            if proof.get(key, 0) >= 2:
                row.state, row.gap_kind = 'unresolved', 'count_reconciliation_exhausted'
                proof[done], proof['stable'] = True, False
                row.evidence = {**row.evidence, 'count_reconciliation': proof}
                return
            proof[key] = proof.get(key, 0) + 1
            proof.setdefault('original_count', row.declared_count)
            proof.setdefault('original_observed', row.observed_count)
            row.evidence = {**(row.evidence or {}), 'count_reconciliation': proof}
            request = row.base_url + '/' + row.folder_id
        try:
            from shared.provider_http import response_byte_limit
            with response_byte_limit(65536):
                metadata = await read_folder(request)
            name = 'childFolderCount' if scope['phase'] == 'children' else 'totalItemCount'
            count = metadata.get(name) if isinstance(metadata, dict) else None
            # Which check failed is logged (metadata_validation): TM's count re-reads fail with no HTTP status.
            if not isinstance(metadata, dict):
                raise ArchivePageError('count proof is not an object')
            if metadata.get('id') != scope['folder_id']:
                raise ArchivePageError('count proof id differs')
            if type(count) is not int or count < 0:
                raise ArchivePageError('count proof has no count')
            # A redirected folder response may identify its auxiliary mailbox
            # only through @odata.context. An explicit parent hint takes priority.
            route = (folder_base(metadata, scope['base_url']) if metadata.get('parentMailboxUrl')
                     else page_base(metadata, scope['base_url']))
        except Exception as error:
            from shared.provider_read import ProviderReadError
            if not isinstance(error, (ArchivePageError, ProviderReadError)) and type(error).__name__ not in (
                    'HTTPStatusError', 'ReadTimeout', 'ConnectError', 'GraphRetryExhaustedError'):
                raise
            status = getattr(error, 'status_code', getattr(getattr(error, 'response', None), 'status_code', None))
            if (not isinstance(error, ArchivePageError) and status in (None, 429, 500, 502, 503, 504)
                    and proof[key] < 2):
                # Transient: spend the second bounded metadata read before calling it unavailable.
                return await self._refresh_count(scope, read_folder, after=after)
            noted = provider_error.note(error, 'archive_folder_count', snapshot=self.fence.snapshot_id)
            async with self.factory.begin() as db:
                await self.lock(db)
                row = await self._scope(db, scope)
                proof = dict(row.evidence['count_reconciliation'])
                proof.update(provider_details(error), **provider_error.ref(noted))
                proof['metadata_unavailable'] = True
                proof['metadata_status'] = status if isinstance(status, int) else None
                proof['metadata_phase'] = 'after' if after else 'before'
                proof[done] = True
                row.evidence = {**row.evidence, 'count_reconciliation': proof}
                row.state, row.gap_kind = 'unresolved', 'count_metadata_unavailable'
            return
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            proof = dict(row.evidence['count_reconciliation'])
            proof[done] = True
            if after:
                proof['final_count'], proof['final_route'] = count, route
                unchanged = (not proof.get('metadata_unavailable') and count == proof.get('refreshed_count')
                    and route == proof.get('refreshed_route') == row.evidence.get('response_base'))
                proof['stable'] = unchanged and row.observed_count == count and row.terminal_page
                if not proof['stable']:
                    # Same count and route before and after the re-read: the listing, not the folder, is short.
                    shortfall = unchanged and row.terminal_page and row.observed_count < count
                    row.state, row.gap_kind = 'unresolved', 'count_shortfall' if shortfall else 'count_changed_during_repair'
            else:
                proof['refreshed_count'], proof['refreshed_route'] = count, route
                row.declared_count = count
            row.evidence = {**row.evidence, 'count_reconciliation': proof}

    async def verify_repair_counts(self, read_folder):
        while True:
            async with self.factory() as db:
                await trace_sql(db, self.fence.snapshot_id, 'verify_repair_counts')
                rows = list((await db.scalars(select(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
                    Folder.capture_generation == self.generation, Folder.phase.in_(('items', 'children')),
                    Folder.restart_count > 0, Folder.state != 'excluded',
                    Folder.evidence['count_reconciliation']['before_reads'].as_integer() > 0,
                    Folder.evidence['count_reconciliation']['after_done'].as_boolean().is_not(True))
                    .order_by(Folder.scope_key).limit(100))).all())
                scopes = [{c.name: getattr(row, c.key) for c in Folder.__table__.columns} for row in rows
                    if (row.evidence or {}).get('count_reconciliation')]
            if not scopes:
                return
            for scope in scopes:
                proof = scope['evidence']['count_reconciliation']
                if proof.get('metadata_unavailable') or not proof.get('refreshed_route'):
                    async with self.factory.begin() as db:
                        await self.lock(db)
                        row = await self._scope(db, scope)
                        # No metadata is no evidence of loss: a terminal re-read holding every declared
                        # child meets the first-read proof. A re-read still short stays a gap.
                        met = (row.state == 'complete' and row.terminal_page and row.declared_count is not None
                               and row.observed_count >= row.declared_count)
                        if not met:
                            row.state, row.gap_kind = 'unresolved', 'count_metadata_unavailable'
                        row.evidence = {**row.evidence, 'count_reconciliation': {
                            **row.evidence['count_reconciliation'], 'after_done': True, 'stable': met,
                            **({'basis': 'reread_meets_declared'} if met else {})}}
                else:
                    await self._refresh_count(scope, read_folder, after=True)

    async def repair(self, read_folder=None):
        """One finite repair turn, respecting persisted provider cooldowns."""
        # Hidden folders need their own item work. A matching count alone cannot certify them.
        # Visit each eligible scope at most once, even if the repair itself fails.
        # LIMIT alone previously left every scope after the first batch untouched.
        after, total = '', 0
        while True:
            async with self.factory.begin() as db:
                await self.lock(db)
                rows = list((await db.scalars(select(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
                    Folder.capture_generation == self.generation, Folder.state == 'unresolved',
                    Folder.phase.in_(('tree', 'root', 'items', 'children')), Folder.logical_attempts < 2,
                    Folder.scope_key > after, Folder.gap_kind != 'location_cap',
                    (Folder.not_before.is_(None) | (Folder.not_before <= func.now()))).order_by(Folder.scope_key).limit(100))).all())
                restart = []
                refresh = []
                for scope in rows:
                    if scope.next_url:
                        scope.state = 'pending'
                    elif scope.restart_count < 1 and not _elsewhere(scope):
                        descriptor = {c.name: getattr(scope, c.key) for c in Folder.__table__.columns}
                        restart.append(descriptor)
                        if read_folder and scope.phase != 'root' and scope.gap_kind == 'count_shortfall':
                            refresh.append(descriptor)
            for scope in refresh:
                await self._refresh_count(scope, read_folder)
            for scope in restart:
                await self.restart(scope)
            total += len(rows)
            if len(rows) < 100:
                return total
            after = rows[-1].scope_key

    async def reconcile_short_folders(self, graph):
        """Try a fresh alternate listing once per remaining gap. Resume one interrupted read."""
        after, discovered_children = '', False
        while True:
            async with self.factory() as db:
                await trace_sql(db, self.fence.snapshot_id, 'reconcile_short_folders')
                keys = (await db.scalars(select(Folder.scope_key).where(
                    Folder.snapshot_id == self.fence.snapshot_id, Folder.capture_generation == self.generation,
                    (Folder.state == 'unresolved') & Folder.phase.in_(('items', 'children'))
                    & (Folder.declared_count > Folder.observed_count) & (Folder.declared_count <= _MAX_DELTA_IDENTITIES)
                    & (Folder.declared_count - Folder.observed_count <= _MAX_DELTA_ADDITIONS)
                    | (Folder.state == 'complete') & (Folder.phase == 'items') & (Folder.restart_count > 0)      # _prove
                    & (func.coalesce(Folder.evidence['proof']['outcome'].as_string(), 'reading') == 'reading'),
                    Folder.scope_key > after, (Folder.not_before.is_(None) | (Folder.not_before <= func.now())))
                    .order_by(Folder.scope_key).limit(100))).all()
            if not keys:
                await self._keep_earlier_names()
                return discovered_children
            for key in keys:
                if scope := await self._claim_question(key, 'proof', relisted=True):
                    await self._prove(graph, scope)
                scope = await self._reserve_delta_read(key)
                if scope:
                    discovered_children |= await self._repair_from_delta(graph, scope)
                await self._repair_from_tracked(graph, key)
            after = keys[-1]

    async def _keep_earlier_names(self):
        """The items only the first listing of a folder named, wherever the second one settled nothing: its count changed
        meanwhile or could not be read, or it did not answer (_add_named has them for the folders asked another way)."""
        after = ''
        while after is not None:
            async with self.factory.begin() as db:
                await self.lock(db)
                rows = (await db.scalars(select(Folder).where(Folder.snapshot_id == self.fence.snapshot_id,
                    Folder.capture_generation == self.generation, Folder.state == 'unresolved', Folder.phase == 'items',
                    Folder.restart_count > 0, Folder.scope_key > after).order_by(Folder.scope_key).limit(100))).all()
                for row in rows:
                    await self._add_named(db, row, None)
            after = rows[-1].scope_key if len(rows) == 100 else None

    async def _reserve_delta_read(self, key):
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await db.get(Folder, (self.fence.snapshot_id, self.generation, key), with_for_update=True)
            if not _can_check_delta(row):
                return None
            previous = row.evidence.get('delta_repair', {})
            attempts = previous.get('attempts', 0) + 1
            if attempts > 2:
                row.evidence = {**row.evidence, 'delta_repair': {**previous,
                    'outcome': 'unconfirmed', 'reason': 'interrupted'}}
                return None
            row.evidence = {**row.evidence, 'delta_repair': {'attempts': attempts, 'outcome': 'reading',
                'original_gap': row.gap_kind, 'observed': row.observed_count}}
            return {c.name: getattr(row, c.key) for c in Folder.__table__.columns}

    async def _repair_from_delta(self, graph, scope):
        try:
            url, entries = await _read_folder_delta(graph, scope, self.on_progress,
                await self._folder_observations(scope))
            await self.page(scope, {'value': entries}, url, delta=True)
            return scope['phase'] == 'children'
        except _asked_in_vain() as exc:
            facts, items = self._unconfirmed(exc), scope['phase'] == 'items'
            async with self.factory.begin() as db:
                await self.lock(db)
                row = await self._scope(db, scope)
                row.evidence = {**row.evidence, 'delta_repair': {**row.evidence['delta_repair'], **facts}}
                if items:
                    await self._add_named(db, row, getattr(exc, 'named', ()))
            return False

    def _unconfirmed(self, exc):
        """The evidence of a repair listing that proved nothing. A throttle or an expired sign-in ends the turn instead."""
        from shared.archive_diagnostics import graph_error
        status = getattr(exc, 'status_code', getattr(getattr(exc, 'response', None), 'status_code', None))
        if status in (401, 429) or getattr(exc, 'retry_after', None) is not None:
            raise exc
        noted = provider_error.note(exc, 'archive_folder_repair', snapshot=self.fence.snapshot_id)
        return {'outcome': 'unconfirmed', 'status': status, 'code': graph_error(exc)['code'],
                'reason': str(exc) if isinstance(exc, ArchivePageError) else type(exc).__name__, **provider_error.ref(noted)}

    async def _repair_from_tracked(self, graph, key):
        """A folder of items that counts more than its listings and its change listing name is asked once more another way
        (_read_items), and what it names is stored. An answer or none, the verdict so far stands. Only when the run now
        holds as many as were counted, by this listing or by the change listing, is the folder asked whether that is all of it (_prove)."""
        if scope := await self._claim_question(key, 'tracked'):
            named = ()
            facts = {'outcome': 'complete'}
            try:
                named = await _read_items(graph, scope, self.on_progress, await self._named_so_far(scope))
            except _asked_in_vain() as exc:
                facts = self._unconfirmed(exc)
            async with self.factory.begin() as db:
                await self.lock(db)
                row = await self._scope(db, scope)
                living = await self._add_named(db, row, named)
                row.evidence = {**row.evidence, 'tracked': {**row.evidence['tracked'], **facts, 'named': len(named),
                    'full': living >= row.declared_count}}
        if scope := await self._claim_question(key, 'proof'):
            await self._prove(graph, scope)

    async def _claim_question(self, key, name, *, relisted=False):
        """The scope, when question ``name`` is still open for this folder. It is begun at most twice. ``relisted``: a folder that
        its second listing closed. No question when both listings named as many items as were counted between them."""
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await db.get(Folder, (self.fence.snapshot_id, self.generation, key), with_for_update=True)
            past, delta = row.evidence.get(name, {}), row.evidence.get('delta_repair', {}).get('outcome')
            due = row.state == 'unresolved' and delta == 'unconfirmed' and (name != 'proof' or row.evidence.get('tracked', {}).get('full'))
            if name == 'proof' and row.state == 'complete':
                counts = row.evidence.get('count_reconciliation', {})
                due = delta == 'verified' if not relisted else (delta is None and counts.get('stable') and counts.get('final_count') is not None
                    and await db.scalar(text(_NAMED_TWICE), self.params(key=key, now=row.scope_generation)) < row.declared_count)
            elif relisted:
                return None
            if row.phase != 'items' or not row.terminal_page or past.get('outcome', 'reading') != 'reading' or not due:
                return None
            attempts = past.get('attempts', 0) + 1
            row.evidence = {**row.evidence, name: {'attempts': attempts, 'outcome': 'reading'} if attempts <= 2
                            else {**past, 'outcome': 'unconfirmed', 'reason': 'interrupted'}}
            return {c.name: getattr(row, c.key) for c in Folder.__table__.columns} if attempts <= 2 else None

    async def _prove(self, graph, scope):
        """As many items as Microsoft counts are no proof that they are the same ones: one that was deleted or came in since can
        stand for one that no listing names. An item named both before and after a count was there when it was counted. As many
        of those as the count: they are all of them, and there is no gap. Asked twice, because items come and go meanwhile.
        A gap that the second listing or the change listing closed by the number stays closed when nothing answers here."""
        from shared.provider_http import response_byte_limit
        closed, named, known, count = scope['state'] == 'complete', {}, {}, None
        verified = closed and 'delta_repair' in scope['evidence']
        try:
            known = await self._named_so_far(scope)
            for _ask in range(2):
                known = dict.fromkeys(known, False)
                with response_byte_limit(65536):
                    folder = await graph._get(f"{scope['base_url']}/{scope['folder_id']}", on_activity=self.on_progress)
                count = folder.get('totalItemCount') if isinstance(folder, dict) and folder.get('id') == scope['folder_id'] else None
                if type(count) is not int or count < 0:
                    count = None
                    raise ArchivePageError('count proof has no count')
                new = await _read_items(graph, scope, self.on_progress, known)
                if closed and sum(known.values()) < count:      # the listing that closed it named them all, this one need not
                    new += ((await _read_folder_delta(graph, scope, self.on_progress, known, by_id=True))[1] if verified
                            else await _read_items(graph, scope, self.on_progress, known, plain=True))
                named.update((item['id'], item) for item in new)
                again = sum(known.values())
                if again >= count:
                    break
                known.update((_observation(item['id'], None), False) for item in new)
            facts, proven = {'outcome': 'complete', 'counted': count, 'again': again}, again >= count
        except _asked_in_vain() as exc:
            facts, proven = self._unconfirmed(exc), closed and (count is None or count <= len(known))
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            if count is not None and (closed or facts['outcome'] == 'complete'):
                row.declared_count = count
            living = row.observed_count if closed and proven and not named else await self._add_named(db, row, named.values())
            row.evidence = {**row.evidence, 'proof': {**row.evidence['proof'], **facts}}
            if proven:
                row.state, row.gap_kind, row.observed_count = 'complete', None, living
                if not closed:
                    row.evidence = {**row.evidence, 'count_reconciliation': {
                        **row.evidence.get('count_reconciliation', {}), 'stable': True, 'basis': 'named_before_and_after_the_count'}}
            elif closed and not verified:       # a gap like any other: the change listing is next, and a proof of its own
                row.state, row.gap_kind = 'unresolved', 'count_shortfall'
                row.evidence = {k: v for k, v in row.evidence.items() if k != 'proof'}
            elif closed:
                row.state, row.gap_kind = 'unresolved', 'count_shortfall'
                row.evidence = {**row.evidence, 'delta_repair': {**row.evidence['delta_repair'], 'outcome': 'unconfirmed',
                    'reason': 'incomplete_delta' if living < count else 'observation_missing_or_changed'}}

    async def _named_so_far(self, scope):
        """The items this run's listings of a folder named, without those only an earlier listing than the last one named."""
        query = select(Item.external_id).where(Item.snapshot_id == self.fence.snapshot_id, Item.capture_generation == self.generation,
            Item.scope_key == scope['scope_key'], Item.scope_generation == scope['scope_generation'], Item.page_ordinal != _ONLY_EARLIER)
        named = {}
        async with self.factory() as db:
            await _bounded(db, self.fence.snapshot_id, 'folder_observations')
            rows = await db.stream(query.execution_options(yield_per=1024))
            async for batch in rows.partitions():
                named.update((_observation(key, None), False) for key, in batch)
                if len(named) > _MAX_DELTA_IDENTITIES:
                    raise ArchivePageError('observation_changed')
                self.on_progress()
        return named

    async def _add_named(self, db, row, entries):
        """Whatever a listing of this run named is asked for: ``entries`` (None: no listing was read), and what only an earlier
        listing named. How many of the folder's items are there by now, without the latter: they left it since, or are left
        out like others; they never count against the gap. The gap itself stays (_prove closes it)."""
        values = self._item_values(row, row.base_url, _NAMED_ELSEWHERE, entries or ())
        for start in range(0, len(values), 200):
            await db.execute(insert(Item).values(values[start:start + 200]).on_conflict_do_update(
                index_elements=['snapshot_id', 'capture_generation', 'scope_key', 'scope_generation', 'external_id'],
                set_={'page_ordinal': _NAMED_ELSEWHERE}, where=Item.page_ordinal == _ONLY_EARLIER))
        await db.execute(text(_FROM_EARLIER_LISTINGS), self.params(key=row.scope_key, now=row.scope_generation))
        living, added = (await db.execute(text(_HOW_NAMED), self.params(key=row.scope_key, now=row.scope_generation))).one()
        if entries is not None:
            row.observed_count = min(living, max(0, row.declared_count - 1))
        if added:
            row.evidence = {**row.evidence, 'added': added}
            await db.flush()
            total, beyond = (await db.execute(text(_BEYOND_SO_FAR), self.params())).one()
            # Written now, not only by the final gate (which counts them exactly): an older build that publishes this run keeps it.
            snap = await db.get(Snapshot, self.fence.snapshot_id)
            if snap.extra_data['archive_capture']['generation'] == str(self.generation):    # and not the ledger of its Recoverable Items
                snap.delta_tokens_json = {**(snap.delta_tokens_json or {}), 'items_left_out': beyond}
                if beyond * 10 > total:
                    await self.mark_not_for_older_builds(db, _BEYOND_OLDER_BUILDS)
        return living

    async def _leave_out_refused(self, db, item, code):
        """An item that no ordinary listing named and that Microsoft definitely refuses to hand out: it is no unfinished work of
        this run but noted with its folder (provider_gaps). Returns whether it was one. One that only an earlier listing named
        and that is not found is deleted since, like any other."""
        from shared.exclusion_side import MICROSOFT, exclusion_side
        if not code or re.search('internal', code, re.I) or exclusion_side('export_item_error', code=code) != MICROSOFT:
            return False
        rows = (await db.execute(text(_OBSERVED), self.params(item=item))).all()
        if not rows or any(ordinal > 0 for _, ordinal in rows):
            return False
        for key, ordinal in rows:
            row = await db.get(Folder, (self.fence.snapshot_id, self.generation, key))
            refused = dict(row.evidence.get('refused') or {})
            if ordinal != _ONLY_EARLIER or not re.search('notfound', code, re.I):
                refused[code] = refused.get(code, 0) + 1
            row.evidence = {**row.evidence, 'added': max(0, row.evidence.get('added', 1) - 1), **({'refused': refused} if refused else {})}
        await db.execute(text("""DELETE FROM archive_item_work WHERE snapshot_id=:sid AND capture_generation=:gen AND external_id=:item"""), self.params(item=item))
        return True

    async def left_out(self, db=None, state=''):
        """How many items of this run the last ordinary listings left out: only an earlier or an added listing named them. They are
        stored like the others but do not count in the check against the fullest backup, on neither side: an added listing that fails
        once is no lost tenth of the archive, and what it names does not stand for items that are gone."""
        if db is None:
            async with self.factory() as db:
                await _bounded(db, self.fence.snapshot_id, 'left_out')
                return await self.left_out(db)
        if not (await db.execute(text(_BEYOND_SO_FAR), self.params())).one()[1]:
            return 0        # the usual case: folder rows only
        return await db.scalar(text(_LEFT_OUT + (f" AND e.state='{state}'" if state else '')), self.params())

    async def below_baseline(self):
        """This census is far below the last backup, and folders recorded as Microsoft's (_NOTED_KIND) may be why: they are
        causes for PARTIAL in this run."""
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'below_baseline')
            await self.lock(db)
            await db.execute(text(f"""UPDATE archive_folder_work SET evidence=(evidence::jsonb || '{{"below_baseline": true}}')::json
                WHERE snapshot_id=:sid AND capture_generation=:gen AND {_NOTED_KIND} IS NOT NULL"""), self.params())

    async def manifest_batch(self, *, after='', limit=128, state=None):
        clause = ' AND i.state=:state' if state else ''
        async with self.factory() as db:
            await trace_sql(db, self.fence.snapshot_id, 'manifest_batch')
            return [dict(r) for r in (await db.execute(text('''SELECT DISTINCT ON (i.external_id) i.*
                FROM archive_item_work i JOIN archive_folder_work f
                ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state <> 'excluded'
                AND i.external_id > :after''' + clause + ' ORDER BY i.external_id,i.scope_key LIMIT :limit'),
                self.params(after=after, limit=min(limit, 256), state=state))).mappings()]

    async def baseline(self, days=30):
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'baseline')      # the retained count reads the prior's whole effective inventory
            snap = await self.lock(db)
            context = dict(snap.extra_data['archive_capture'])
            if 'baseline_count' in context:
                return (UUID(context['prior_snapshot_id']) if context.get('prior_snapshot_id') else None, context['baseline_count'])
            from shared.copy_executor import COPY_SOURCE_ELIGIBLE  # a failed-copy prior fails every carry from it
            eligible = '''s.resource_id=:rid AND s.id<>:tsid AND ''' + COPY_SOURCE_ELIGIBLE + '''
                AND (s.overlay_base_id IS NOT NULL
                     OR EXISTS (SELECT 1 FROM snapshot_items i WHERE i.snapshot_id=s.id AND i.item_type='ARCHIVE_ITEM'))'''
            # Without what the last ordinary listings of that run left out (left_out). Of two equal ones the backup that holds
            # more: its other items need not be exported again.
            left = "COALESCE((s.delta_tokens_json->>'items_left_out')::int, 0)"
            # Without the Recoverable Items a backup holds too: they are no part of the archive itself.
            own = "s.item_count - COALESCE((s.delta_tokens_json->>'items_recoverable')::bigint, 0) - " + left
            # Recent snapshots sort first, so the richest one of the last :days is read from that range
            # alone (0031 index); the whole-history statement runs only when it has none. Same row.
            # ponytail: a resource with no eligible snapshot in :days (young, or failing that long)
            # still reads its whole history.
            result = (await db.execute(text(f'''(SELECT s.id, {own}, {left} FROM snapshots s WHERE ''' + eligible + f'''
                AND s.created_at > NOW()-make_interval(days=>:days)
                ORDER BY {own} DESC NULLS LAST,{left} DESC,s.created_at DESC LIMIT 1)
                UNION ALL (SELECT s.id, {own}, {left} FROM snapshots s WHERE ''' + eligible + f'''
                ORDER BY (s.created_at > NOW()-make_interval(days=>:days)) DESC,{own} DESC NULLS LAST,{left} DESC,s.created_at DESC LIMIT 1)
                LIMIT 1'''),
                {'rid': self.fence.resource_id, 'tsid': self.fence.snapshot_id, 'days': days})).first()
            chosen = (result[0], int(result[1] or 0)) if result else (None, 0)
            if chosen[0]:
                retained = await db.scalar(text(f'''SELECT count(DISTINCT external_id) FROM
                    snapshot_items_effective(CAST(:p AS uuid)) p WHERE item_type='ARCHIVE_ITEM' AND NOT {of_recoverable_items('p')}'''), {'p': chosen[0]})
                chosen = (chosen[0], max(chosen[1], int(retained or 0) - result[2]))
            context.update(prior_snapshot_id=str(chosen[0]) if chosen[0] else None, baseline_count=chosen[1])
            snap.extra_data = {**snap.extra_data, 'archive_capture': context}
            return chosen

    async def _analyze(self):
        """This census's rows postdate the last autovacuum ANALYZE; the classify/overlay plans were made
        on ~1 row. A sampled ANALYZE is bounded whatever the table size. A table busy with another
        ANALYZE (every user's archive starts at the same minute) is waited for up to
        ARCHIVE_ANALYZE_LOCK_WAIT_S (default 120; autovacuum yields to the waiter): skipped after 5 s,
        classify ran 30 min on 1-row estimates and failed the run (TM 2026-12-19). Not permitted, or
        still busy after the wait, it is skipped and logged."""
        import os
        from shared.db_retry import first_db_sqlstate
        try:
            wait = max(1.0, float(os.getenv('ARCHIVE_ANALYZE_LOCK_WAIT_S') or 120))
        except ValueError:
            wait = 120.0
        began, result = time.monotonic(), 'ok'
        try:
            async with self.factory.begin() as db:
                await db.execute(text("SELECT set_config('lock_timeout', :ms, true)"), {'ms': str(int(wait * 1000))})
                await _bounded(db, self.fence.snapshot_id, 'analyze')
                await db.execute(text('ANALYZE archive_item_work'))
        except Exception as exc:
            result = 'skipped:' + (first_db_sqlstate(exc) or type(exc).__name__)
            logger.warning('[ARCHIVE] ANALYZE archive_item_work skipped: %s', first_db_sqlstate(exc) or type(exc).__name__)
        await self.note_sql('analyze', began, result, lock_wait_limit_s=wait)

    async def classify(self, prior_id, *, force_full=False, copy_collection=None):
        await self._analyze()
        began = time.monotonic()
        try:
            await self._classify_pages(prior_id, force_full)
        except Exception as exc:
            from shared.db_retry import first_db_sqlstate
            await self.note_sql('classify', began, 'error:' + (first_db_sqlstate(exc) or type(exc).__name__))
            raise
        await self.note_sql('classify', began, 'ok', pages=self._classified[0], items=self._classified[1])
        if prior_id and not force_full:
            await self._take_from_newest(prior_id)
        if not prior_id or (not force_full and await self._point_at_prior(prior_id)) or await self._overlay(prior_id):
            return
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'classify')
            await self.lock(db)
            if await self._out_of_reach(db):
                await self._keep_unread(db, prior_id, 'snapshot_items_effective(CAST(:prior AS uuid))')
        self.on_progress('archive carry', done=0)
        after = ''
        while batch := await self.manifest_batch(after=after):
            after = batch[-1]['external_id']
            async with self.factory.begin() as db:
                await _bounded(db, self.fence.snapshot_id, 'classify')
                await self.lock(db)
                await self._carry(db, prior_id, [r['external_id'] for r in batch], copy_collection)
            self.on_progress(advance=len(batch))

    async def _out_of_reach(self, db):
        """This run knows that it did not reach every folder: a question about them is open or was refused (judge_children)."""
        return await db.scalar(text("SELECT EXISTS (SELECT 1 FROM archive_folder_work WHERE snapshot_id=:sid "
            "AND capture_generation=:gen AND phase='tree' AND state='unresolved' AND evidence->>'reached' IS NULL)"), self.params())

    async def _keep_unread(self, db, prior_id, source):
        """Items this run did not meet, of folders it did not read, are not removed: the backup keeps them from ``source``,
        rows of the last one, until a run reaches their folder."""
        columns = [c.name for c in SnapshotItem.__table__.columns]
        exprs = ['gen_random_uuid()' if c == 'id' else ':sid' if c == 'snapshot_id' else 'src.' + c for c in columns]
        await db.execute(text('SET LOCAL enable_nestloop = off'))
        await db.execute(text(f"""INSERT INTO snapshot_items ({','.join(columns)}) SELECT {','.join(exprs)} FROM {source} src
            WHERE src.item_type IN ('ARCHIVE_ITEM','ARCHIVE_ATTACHMENT') AND CASE src.item_type WHEN 'ARCHIVE_ITEM' THEN src.external_id
                ELSE COALESCE(src.parent_external_id, split_part(src.external_id, '::', 1)) END IN (
                SELECT u.external_id FROM {source} u WHERE u.item_type='ARCHIVE_ITEM' AND NOT {of_recoverable_items('u')} AND {_NOT_REACHED})
            ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING"""), self.params(prior=prior_id))

    async def _classify_pages(self, prior_id, force_full):
        after, self._classified = '', [0, 0]
        while True:
            async with self.factory.begin() as db:
                await _bounded(db, self.fence.snapshot_id, 'classify')
                await self.lock(db)
                # Page only unclassified identities. Re-read every non-excluded facet in
                # that page for conflicting observations, including already processed ones.
                # Pick and transition the page under one fence. A restart need only scan
                # for the remaining discovered rows, without transferring descriptors.
                # Each item of the page is looked up by its key whatever the statistics say (OFFSET 0, ids as subselects):
                # on statistics from before this census it counted as one row, and one page compared every item with every other.
                sid, gen = '(SELECT CAST(:sid AS uuid))', '(SELECT CAST(:gen AS uuid))'
                rows_of = lambda ids: f'''{ids} k CROSS JOIN LATERAL (SELECT x.*, x.ctid AS at FROM archive_item_work x
                    WHERE x.snapshot_id={sid} AND x.capture_generation={gen} AND x.external_id=k.external_id OFFSET 0) i'''
                after, advanced = (await db.execute(text(f'''WITH page AS (
                    SELECT DISTINCT i.external_id
                    FROM archive_item_work i JOIN archive_folder_work f
                      ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
                     AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                    WHERE i.snapshot_id={sid} AND i.capture_generation={gen} AND f.state<>'excluded'
                      AND i.external_id > :after AND i.state='discovered'
                    ORDER BY i.external_id LIMIT 1024
                ), current AS (
                    SELECT i.external_id, count(DISTINCT jsonb_build_array(i.change_key)) AS proofs,
                        bool_or(i.gap_kind IS NOT NULL) AS failed
                    FROM {rows_of('page')} JOIN archive_folder_work f
                      ON f.snapshot_id={sid} AND f.capture_generation={gen} AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                    WHERE f.state<>'excluded'
                    GROUP BY i.external_id),
                changed AS (UPDATE archive_item_work i SET state=CASE WHEN c.proofs>1 OR c.failed THEN 'failed'
                        WHEN NOT :full AND i.change_key ~ '[^[:space:]]' AND EXISTS (
                          SELECT 1 FROM snapshot_items_effective(CAST(:prior AS uuid)) p WHERE p.item_type='ARCHIVE_ITEM'
                          AND p.external_id=i.external_id AND COALESCE(p.metadata->>'changeKey',p.metadata->>'change_key')=i.change_key
                          AND p.blob_path IS NOT NULL AND p.content_hash IS NOT NULL AND NOT COALESCE(p.is_deleted,false)
                          AND NOT {of_recoverable_items('p')})
                          THEN 'copy_pending' ELSE 'export_pending' END,
                        gap_kind=CASE WHEN c.proofs>1 OR c.failed THEN 'identity_conflict' ELSE NULL END
                    FROM (SELECT k.proofs, k.failed, i.at FROM {rows_of('current')} WHERE i.state='discovered') c WHERE i.ctid=c.at)
                SELECT max(external_id), count(*) FROM page'''),
                    self.params(after=after, prior=prior_id, full=force_full))).one()
            if not advanced:
                break
            self._classified[0] += 1
            self._classified[1] += advanced
            self.on_progress(advance=advanced)

    async def _take_from_newest(self, prior_id, *, batch=1024):
        """Items the source lacks and the newest backup holds are not exported again. The source of an archive that got smaller
        stays its fullest backup of 30 days (baseline), so every run exported all that came since. By the rule for unchanged items
        (_classify_pages) their rows are taken from the newest backup, attachments included. Row and receipt are one statement per
        page: after a kill the next worker, of any build, goes on with the rest. ponytail: the rows are written again in every
        run; a source that follows the newest backup would save them too."""
        from shared.copy_executor import COPY_SOURCE_ELIGIBLE, COPY_SOURCE_WALK
        p = self.params(tsid=self.fence.snapshot_id, rid=self.fence.resource_id, batch=batch, after='')
        async with self.factory() as db:
            newest = (await db.execute(text(f"""SELECT s.id, COALESCE(s.reuse_chain_root_id, s.id) AS root FROM snapshots s
                WHERE {COPY_SOURCE_WALK} AND {COPY_SOURCE_ELIGIBLE} ORDER BY s.created_at DESC LIMIT 1"""), p)).first()
        if newest is None or newest.root == prior_id:
            return
        p['newest'], taken = newest.id, 0
        columns = [c.name for c in SnapshotItem.__table__.columns]
        rows = f"""INSERT INTO snapshot_items ({','.join(columns)}) SELECT {','.join(
            'gen_random_uuid()' if c == 'id' else 'CAST(:sid AS uuid)' if c == 'snapshot_id' else 'src.' + c for c in columns)} FROM """
        while p['after'] is not None:
            async with self.factory.begin() as db:
                await _bounded(db, self.fence.snapshot_id, 'newest')
                await self.lock(db)
                # Literal ids, as in _overlay; compiling the plan takes longer than a page. The view is read by its whole key, once per
                # item: attachments asked for by their parent read the whole index of the base for every item. A page is rows of the
                # ledger in the order of its index, without the folders. The last item of a full page may go on in the next one and
                # waits for it; an item seen in two versions (its folder was listed again) is exported.
                await db.execute(text("SELECT set_config('plan_cache_mode','force_custom_plan',true), set_config('jit','off',true)"))
                if not await db.scalar(text(f'SELECT 1 FROM snapshots s WHERE s.id=:newest AND {COPY_SOURCE_ELIGIBLE} FOR SHARE OF s'), p):
                    break       # retention took it: the rest is exported
                p['after'], count = (await db.execute(text(f"""WITH near AS MATERIALIZED (
                    SELECT i.external_id, i.change_key FROM archive_item_work i WHERE i.snapshot_id=:sid AND i.capture_generation=:gen
                      AND i.state='export_pending' AND i.external_id > :after ORDER BY i.external_id LIMIT :batch
                ), page AS MATERIALIZED (SELECT external_id, min(change_key) AS change_key FROM near
                    WHERE external_id < (SELECT max(external_id) FROM near) OR (SELECT count(*) FROM near) < :batch
                    GROUP BY external_id HAVING count(DISTINCT change_key)=1 AND count(change_key)=count(*)
                ), found AS MATERIALIZED (SELECT src.* FROM page CROSS JOIN LATERAL (
                    SELECT v.* FROM snapshot_items_effective(CAST(:newest AS uuid)) v WHERE v.item_type='ARCHIVE_ITEM'
                      AND v.external_id=page.external_id AND page.change_key ~ '[^[:space:]]'
                      AND COALESCE(v.metadata->>'changeKey',v.metadata->>'change_key')=page.change_key AND v.blob_path IS NOT NULL
                      AND v.content_hash IS NOT NULL AND v.content_size IS NOT NULL AND NOT COALESCE(v.is_deleted,false)
                      AND NOT {of_recoverable_items('v')} LIMIT 1) src
                ), taken AS ({rows} found src ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING RETURNING *
                ), named AS MATERIALIZED (SELECT DISTINCT a.external_id FROM taken t CROSS JOIN LATERAL (SELECT n.external_id FROM snapshot_items n
                    WHERE n.parent_external_id=t.external_id AND n.item_type='ARCHIVE_ATTACHMENT' OFFSET 0) a
                ), attached AS ({rows} named CROSS JOIN LATERAL (SELECT v.* FROM snapshot_items_effective(CAST(:newest AS uuid)) v
                    WHERE v.item_type='ARCHIVE_ATTACHMENT' AND v.external_id=named.external_id LIMIT 1) src
                    ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING
                ), stored AS (UPDATE archive_item_work i SET state='stored', receipt_item_id=t.id,
                    receipt=json_build_object('kind','reuse','change_key',i.change_key,'hash',t.content_hash,'size',t.content_size,
                        'blob_path',t.blob_path,'backend_id',t.backend_id::text,'encryption_key_id',t.encryption_key_id,
                        'backup_version',t.backup_version,'reused_snapshot_id',CAST(:newest AS text))
                    FROM taken t WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.external_id=t.external_id AND i.state='export_pending')
                SELECT (SELECT max(external_id) FROM near WHERE external_id < (SELECT max(external_id) FROM near)
                    AND (SELECT count(*) FROM near) = :batch), (SELECT count(*) FROM taken)"""), p)).one()
            taken += count
            self.on_progress(advance=0)
        if taken:
            logger.info('[ARCHIVE] snapshot %s: %d items taken from the newest backup %s, not exported again', self.fence.snapshot_id, taken, newest.id)

    async def _point_at_prior(self, prior_id):
        """An unchanged archive - complete census, every item copy_pending (same changeKey as a stored
        prior row) and one-to-one with the prior's items - points at the prior instead of copying it:
        every incremental copied the whole archive (TM's largest: 1.1 M items). Items are stored through
        the pointer with a 'reuse' receipt (no copy to verify, nothing new). ARCHIVE_UNCHANGED_REUSE_ENABLED
        =false copies as before."""
        import os
        if os.getenv('ARCHIVE_UNCHANGED_REUSE_ENABLED', 'true').strip().lower() in ('0', 'false', 'no', 'off'):
            return False
        census = await self.summary(census_only=True)
        if census['scopes_pending'] or not census['items_enumerated']:
            return False
        self.on_progress('archive reuse')
        from shared.snapshot_reuse import point_at
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'point_at_prior')
            await self.lock(db)
            prior = await db.get(Snapshot, prior_id, with_for_update={'read': True})
            if (not prior or prior.resource_id != self.fence.resource_id
                    or (prior.extra_data or {}).get('cancelled_at') or (prior.extra_data or {}).get('copy_required_failed')):
                return False
            # A PARTIAL prior qualifies only when this run failed on exactly the same folders, same
            # step, same error (TM: the same 4 archive folders return Microsoft HTTP 500 every run).
            gaps = []
            # One that is PARTIAL for its Recoverable Items only (archive_recoverable.publish) holds all of the archive itself.
            if census['folders_failed'] or prior.status.value != 'COMPLETED' and not (prior.extra_data or {}).get('archive_recoverable_open'):
                if prior.status.value != 'PARTIAL':
                    return False
                gaps = await self._failed_folders(db, self.fence.snapshot_id, self.generation)
                context = (prior.extra_data or {}).get('archive_capture') or {}
                prior_generation, kept = context.get('generation'), context.get('failed_folders')
                # A pruned prior's census left its failed folders on the snapshot (prune_settled_census).
                if not gaps or not prior_generation or gaps != ([tuple(g) for g in kept] if kept
                        else await self._failed_folders(db, prior_id, prior_generation)):
                    return False
            counts = (await db.execute(text('''SELECT count(DISTINCT i.external_id) AS items,
                    count(*) FILTER (WHERE i.state<>'copy_pending') AS changed
                FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id
                  AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' '''), self.params())).one()
            # Its Recoverable Items are no difference when this run brings its own: archive_recoverable.publish shows those.
            prior_items = await db.scalar(text('''SELECT count(*) FROM snapshot_items_effective(CAST(:prior AS uuid)) p
                WHERE item_type='ARCHIVE_ITEM' ''' + (f"AND NOT {of_recoverable_items('p')}" if self.recoverable else '')), {'prior': prior_id})
            if counts.changed or counts.items != prior_items:
                return False
            if not await point_at(db, target_snapshot_id=self.fence.snapshot_id, prior_snapshot_id=prior_id,
                                  marker='archive_reused_partial_prior' if prior.status.value == 'PARTIAL' else 'archive_reused_prior'):
                return False
            if (prior.extra_data or {}).get('archive_recoverable') and (held := prior.delta_tokens_json.get('items_recoverable')):
                # From now on it shows that backup's tree, whoever ends the run, so it says so as that one does.
                await db.execute(text("""UPDATE snapshots SET extra_data=(extra_data::jsonb || CAST(:marks AS jsonb))::json,
                    delta_tokens_json=(COALESCE(delta_tokens_json::jsonb, '{}'::jsonb) || CAST(:held AS jsonb))::json WHERE id=:sid"""),
                    {'sid': self.fence.snapshot_id, 'marks': json.dumps(dict.fromkeys(_WITH_RECOVERABLE, True)), 'held': json.dumps({'items_recoverable': held})})
            if gaps:
                logger.warning('[ARCHIVE] reused PARTIAL prior %s: unchanged items and the same %d failed folder(s) '
                               'as last run (%s); the gap stays recorded on this backup', prior_id, len(gaps),
                               ', '.join(f'{path or "/"} [{kind}]' for _, path, kind in gaps[:5]))
            # This run's rows were written after archive_item_work was last analyzed: the planner
            # thought ~1 row and nested-looped the prior's items per row (fresh-1 2026-12-05: 137k x 116k,
            # 47 min at full CPU, holding the job row). A hash join is linear whatever the statistics.
            await db.execute(text('SET LOCAL enable_nestloop = off'))
            await db.execute(text('''UPDATE archive_item_work i SET state='stored', receipt_item_id=s.id,
                receipt=json_build_object('kind','reuse','change_key',i.change_key,'hash',s.content_hash,'size',s.content_size,
                    'blob_path',s.blob_path,'backend_id',s.backend_id::text,'encryption_key_id',s.encryption_key_id,
                    'backup_version',s.backup_version,'reused_snapshot_id',CAST(:prior AS text))
                FROM snapshot_items_effective(CAST(:prior AS uuid)) s WHERE i.snapshot_id=:sid AND i.capture_generation=:gen
                  AND i.state='copy_pending' AND s.item_type='ARCHIVE_ITEM' AND s.external_id=i.external_id'''),
                self.params(prior=prior_id))
            await db.execute(text('SET LOCAL enable_nestloop = on'))
        return True

    async def _newer_full_copy(self, db, prior_id, base_id, max_age, pending):
        """What _overlay builds on when the base of the source is too old, and always in an archive with Recoverable Items: only that
        copy may hold them, and every run would copy them again. The source is the fullest backup of 30 days (baseline):
        an archive that got smaller has no fuller one since, and every run would copy it in full again. Its newest full copy does as
        well if it holds all that this run takes from the source: every unchanged item, and with folders out of reach what the source
        shows of them, in the same version. None: a full copy, and the next run builds on that."""
        from shared.copy_executor import COPY_SOURCE_ELIGIBLE
        newer = (await db.execute(text(f"""SELECT s.id, s.overlay_base_id FROM snapshots s WHERE s.resource_id=:rid AND s.id<>:tsid
            AND s.created_at >= (SELECT created_at FROM snapshots WHERE id=:tsid) - make_interval(secs => :age)
            AND s.created_at > (SELECT created_at FROM snapshots WHERE id=:base)
            AND s.overlay_base_id IS NULL AND s.reuse_of_snapshot_id IS NULL AND {COPY_SOURCE_ELIGIBLE}
            ORDER BY s.created_at DESC LIMIT 1"""), {'rid': self.fence.resource_id, 'tsid': self.fence.snapshot_id, 'base': base_id, 'age': max_age})).first()
        if newer is None:
            return None
        key = "COALESCE({0}.metadata->>'changeKey',{0}.metadata->>'change_key')"
        held = f"""NOT EXISTS (SELECT 1 FROM snapshot_items b WHERE b.snapshot_id=:base AND b.item_type='ARCHIVE_ITEM' AND b.blob_path IS NOT NULL
            AND b.content_hash IS NOT NULL AND NOT COALESCE(b.is_deleted,false) AND NOT {of_recoverable_items('b')}
            AND b.external_id={{}}.external_id AND {key.format('b')}={{}})"""
        lacks = [pending + ' AND ' + held.format('i', 'i.change_key')]
        if await self._out_of_reach(db):
            lacks.append(f"""SELECT 1 FROM snapshot_items_effective(CAST(:prior AS uuid)) u WHERE u.item_type='ARCHIVE_ITEM'
                AND NOT {of_recoverable_items('u')} AND {_NOT_REACHED} AND {held.format('u', key.format('u'))}""")
        for query in lacks:
            if await db.scalar(text(f'SELECT EXISTS ({query})'), self.params(prior=prior_id, base=newer.id)):
                return None
        return newer

    async def _overlay(self, prior_id):
        """A changed archive becomes an OVERLAY of a full base (docs/mail-overlay-snapshots.md) instead
        of ARCHIVE_CARRY copying every unchanged row: TM's largest archive is 1.1 M items, a few hundred
        change a day. The target owns this run's exports plus the prior overlay's still-current own rows
        (copied, as the carry would); every other base row whose item is not an unchanged census item is
        a removal, so snapshot_items_effective() reads exactly what the full copy would hold. Declined
        (False, nothing written) past ARCHIVE_OVERLAY_MAX_RATIO churn of the base's items or
        ARCHIVE_OVERLAY_MAX_AGE_DAYS since it (_newer_full_copy), so a chain re-bases on a full copy.
        ARCHIVE_OVERLAY_ENABLED=false copies as before."""
        import os
        if os.getenv('ARCHIVE_OVERLAY_ENABLED', 'true').strip().lower() in ('0', 'false', 'no', 'off'):
            return False

        class Declined(Exception):
            pass

        pending = """SELECT DISTINCT i.external_id FROM archive_item_work i JOIN archive_folder_work f
            ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key
            AND f.scope_generation=i.scope_generation WHERE i.snapshot_id=:sid AND i.capture_generation=:gen
            AND f.state<>'excluded' AND i.state='copy_pending' AND i.copy_task_id IS NULL"""
        self.on_progress('archive overlay')
        try:
            async with self.factory.begin() as db:
                await _bounded(db, self.fence.snapshot_id, 'overlay')
                snap = await self.lock(db)
                if snap.overlay_base_id is not None:
                    return True     # built by an earlier attempt of this capture
                # Plan each statement with its literal ids: a cached generic plan of the removals INSERT
                # (fast hash anti-join with literals) ran 12 min live for 14 changed items.
                await db.execute(text('SET LOCAL plan_cache_mode = force_custom_plan'))
                # On statistics from before this census the planner takes its rows for a handful: every statement below would
                # compare the whole inventory with the whole census row by row, holding the snapshot row for hours. Hash joins are linear.
                await db.execute(text('SET LOCAL enable_nestloop = off'))
                prior = (await db.execute(text("""SELECT id, overlay_base_id FROM snapshots WHERE id=:prior
                    AND resource_id=:rid AND status IN ('COMPLETED','PARTIAL') AND extra_data->>'cancelled_at' IS NULL
                    AND COALESCE(extra_data->>'copy_required_failed','false')<>'true' FOR SHARE"""),
                    {'prior': prior_id, 'rid': self.fence.resource_id})).first()
                if prior is None or snap.reuse_of_snapshot_id is not None:
                    return False
                base_id, max_age = prior.overlay_base_id or prior.id, knob('ARCHIVE_OVERLAY_MAX_AGE_DAYS', 7.0) * 86400
                too_old = await db.scalar(text('SELECT EXTRACT(EPOCH FROM t.created_at - b.created_at) > :age FROM snapshots t, snapshots b '
                                               'WHERE t.id=:sid AND b.id=:base'), self.params(base=base_id, age=max_age))
                if too_old or self.recoverable:
                    if newer := await self._newer_full_copy(db, prior.id, base_id, max_age, pending):
                        prior, base_id = newer, newer.id
                    elif too_old:
                        return False
                # KEY SHARE: retention's DELETE of the base waits for this transaction, then sees the dependent.
                base = (await db.execute(text("""SELECT created_at, item_count,
                    COALESCE((delta_tokens_json->>'items_recoverable')::bigint, 0) AS recoverable FROM snapshots WHERE id=:base
                    AND status IN ('COMPLETED','PARTIAL') AND extra_data->>'cancelled_at' IS NULL FOR KEY SHARE"""),
                    {'base': base_id})).first()
                if base is None or (snap.created_at - base.created_at).total_seconds() > max_age:
                    return False
                # A database still on the mail-only snapshot_items_effective() would not inherit archive rows.
                if 'ARCHIVE_ATTACHMENT' not in (await db.scalar(text(
                        "SELECT pg_get_functiondef('snapshot_items_effective(uuid)'::regprocedure)")) or ''):
                    logger.warning('[ARCHIVE] overlay skipped: snapshot_items_effective() predates archive overlays')
                    return False
                p = self.params(prior=prior.id, base=base_id, base_text=str(base_id))
                # Rows the target already holds for an item it would inherit cannot be verified against the
                # base (the carry's attachment receipts would fail them): copy instead.
                if await db.scalar(text('SELECT EXISTS (SELECT 1 FROM snapshot_items o WHERE o.snapshot_id=:sid '
                        "AND o.item_type IN ('ARCHIVE_ITEM','ARCHIVE_ATTACHMENT') AND CASE o.item_type WHEN 'ARCHIVE_ITEM' "
                        "THEN o.external_id ELSE COALESCE(o.parent_external_id, split_part(o.external_id, '::', 1)) END "
                        'IN (' + pending + '))'), p) or await db.scalar(text(
                        'SELECT EXISTS (SELECT 1 FROM archive_item_work WHERE snapshot_id=:sid '
                        'AND capture_generation=:gen AND copy_task_id IS NOT NULL)'), p):
                    return False     # (a queued copy task means an earlier attempt chose the full copy)
                await db.execute(text('UPDATE snapshots SET overlay_base_id=:base, extra_data=(COALESCE(extra_data::jsonb, '
                                      "'{}'::jsonb) || jsonb_build_object('overlay_prior', CAST(:prior_text AS text)))::json "
                                      'WHERE id=:sid'), {**p, 'prior_text': str(prior.id)})
                out_of_reach = await self._out_of_reach(db)
                if prior.overlay_base_id is not None:
                    columns = [c.name for c in SnapshotItem.__table__.columns]
                    exprs = ['gen_random_uuid()' if c == 'id' else ':sid' if c == 'snapshot_id' else 'src.' + c
                             for c in columns]
                    await db.execute(text('INSERT INTO snapshot_items (' + ','.join(columns) + ') SELECT '
                        + ','.join(exprs) + """ FROM snapshot_items src WHERE src.snapshot_id=:prior
                        AND src.item_type IN ('ARCHIVE_ITEM','ARCHIVE_ATTACHMENT')
                        AND CASE src.item_type WHEN 'ARCHIVE_ITEM' THEN src.external_id
                            ELSE COALESCE(src.parent_external_id, split_part(src.external_id, '::', 1)) END IN ("""
                        + pending + ') ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING'), p)
                    if out_of_reach:
                        await self._keep_unread(db, prior.id, '(SELECT * FROM snapshot_items WHERE snapshot_id=:prior)')
                await db.execute(text("""INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id)
                    SELECT :sid, b.item_type, b.external_id FROM snapshot_items b WHERE b.snapshot_id=:base
                    AND b.item_type IN ('ARCHIVE_ITEM','ARCHIVE_ATTACHMENT') AND NOT EXISTS (
                        SELECT 1 FROM (""" + pending + """) k WHERE k.external_id = CASE b.item_type WHEN 'ARCHIVE_ITEM'
                            THEN b.external_id ELSE COALESCE(b.parent_external_id, split_part(b.external_id, '::', 1)) END
                        AND NOT EXISTS (SELECT 1 FROM snapshot_items o WHERE o.snapshot_id=:sid
                            AND o.item_type='ARCHIVE_ITEM' AND o.external_id=k.external_id))"""
                    + (_NOT_OF_AN_UNREAD_FOLDER.format(shown=_AS_THE_PRIOR_SHOWS_IT if prior.overlay_base_id else '') if out_of_reach else '')
                    + " ON CONFLICT DO NOTHING"), p)
                if base.recoverable:        # none of them is the archive's own (archive_recoverable.publish shows the ones still there)
                    await db.execute(text(f"""WITH r AS MATERIALIZED (SELECT b.external_id FROM snapshot_items b WHERE b.snapshot_id=:base
                            AND {of_recoverable_items('b')})
                        INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) SELECT CAST(:sid AS uuid), 'ARCHIVE_ITEM', external_id FROM r
                        UNION ALL SELECT CAST(:sid AS uuid), a.item_type, a.external_id FROM snapshot_items a WHERE a.snapshot_id=:base AND a.item_type='ARCHIVE_ATTACHMENT'
                            AND COALESCE(a.parent_external_id, split_part(a.external_id, '::', 1)) IN (SELECT external_id FROM r)
                        ON CONFLICT DO NOTHING"""), {'sid': p['sid'], 'base': base_id})
                await db.execute(text("""UPDATE archive_item_work i SET state='stored', receipt_item_id=s.id,
                    receipt=json_build_object('kind','overlay','change_key',i.change_key,'hash',s.content_hash,
                        'size',s.content_size,'blob_path',s.blob_path,'backend_id',s.backend_id::text,
                        'encryption_key_id',s.encryption_key_id,'backup_version',s.backup_version,
                        'overlay_base_id',CAST(:base_text AS text))
                    FROM snapshot_items_effective(CAST(:sid AS uuid)) s
                    WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state='copy_pending'
                      AND i.copy_task_id IS NULL AND s.item_type='ARCHIVE_ITEM' AND s.external_id=i.external_id"""), p)
                await db.execute(text('SET LOCAL enable_nestloop = on'))
                churn = await db.scalar(text("""SELECT count(*) FROM (
                    SELECT external_id FROM snapshot_items WHERE snapshot_id=:sid AND item_type='ARCHIVE_ITEM'
                    UNION SELECT external_id FROM snapshot_overlay_removals WHERE snapshot_id=:sid AND item_type='ARCHIVE_ITEM'
                    UNION SELECT external_id FROM archive_item_work WHERE snapshot_id=:sid AND capture_generation=:gen
                      AND state='export_pending') changed"""), p)
                churn, items = max(0, churn - base.recoverable), (base.item_count or 0) - base.recoverable
                ratio = knob('ARCHIVE_OVERLAY_MAX_RATIO', 0.25)
                if churn > ratio * items:
                    raise Declined(f'{churn} changed items exceed {ratio:g} x {items} base items')
                logger.info('[ARCHIVE] snapshot %s overlays base %s: %d changed items',
                            self.fence.snapshot_id, base_id, churn)
                return True
        except Declined as reason:
            logger.info('[ARCHIVE] full copy into snapshot %s (compaction): %s', self.fence.snapshot_id, reason)
            return False

    @staticmethod
    async def _failed_folders(db, snapshot_id, generation):
        """Sorted (phase, path, gap) of a capture's unreadable folder scopes, as summary() counts them."""
        rows = await db.execute(text("SELECT phase, COALESCE(display_path,''), COALESCE(gap_kind,'') FROM archive_folder_work "
            'WHERE snapshot_id=:sid AND capture_generation=:gen AND ' + _FAILED_SCOPE), {'sid': snapshot_id, 'gen': generation})
        return sorted(tuple(r) for r in rows)

    async def provider_gaps(self, db):
        """{kind: {count (folders), status, code, reason, paths (3), missing, delta}} of the folders
        _NOTED_KIND records as Microsoft's: snapshots.extra_data.archive_provider_gaps, shown by the
        Activity API (archiveProviderGaps) for COMPLETED and PARTIAL runs."""
        rows = (await db.execute(text(f'''SELECT * FROM (SELECT {_NOTED_KIND} AS kind, folder_id,
            COALESCE(display_path,'') AS path, GREATEST(declared_count-observed_count,0) AS missing,
            evidence->'error'->>'status' AS status, evidence->'error'->>'code' AS code,
            evidence->'delta_repair'->>'reason' AS delta,
            evidence->>'short' IS NOT NULL OR evidence->>'minted_by' IS NOT NULL AS elsewhere FROM archive_folder_work
            WHERE snapshot_id=:sid AND capture_generation=:gen) noted WHERE kind IS NOT NULL ORDER BY kind, path'''),
            self.params())).all()
        gaps = {}
        for kind in dict.fromkeys(r.kind for r in rows):
            group = [r for r in rows if r.kind == kind]
            status = Counter(r.status for r in group).most_common(1)[0][0]
            reasons = _NOTED_REASON | _NOTED_ELSEWHERE if any(r.elsewhere for r in group) else _NOTED_REASON
            gaps[kind] = {'count': len({r.folder_id for r in group}), 'reason': reasons[kind],
                'status': int(status) if status and status.isdigit() else None,
                'code': Counter(r.code for r in group).most_common(1)[0][0],
                'paths': list(dict.fromkeys(r.path or '/' for r in group))[:3],
                **({'missing': sum(r.missing for r in group), 'delta': group[0].delta} if kind != 'archive_folder_gone' else {})}
        refused = (await db.execute(text('''SELECT COALESCE(display_path,'') AS path, evidence->'refused' AS codes FROM archive_folder_work
            WHERE snapshot_id=:sid AND capture_generation=:gen AND phase='items' AND state<>'excluded' AND evidence->'refused' IS NOT NULL
            ORDER BY path''').columns(path=Text, codes=JSON), self.params())).all()
        if refused:
            codes = sum((Counter(r.codes) for r in refused), Counter())
            gaps['archive_item_refused'] = {'count': len(refused), 'reason': _NOTED_REASON['archive_item_refused'], 'status': None,
                'code': codes.most_common(1)[0][0], 'paths': [r.path or '/' for r in refused][:3], 'missing': sum(codes.values())}
        return gaps

    async def folder_diagnostics(self, db, limit=100):
        """{folders: stored_folder_facts of the first ``limit`` gap scopes (failed or recorded as Microsoft's),
        total, items: the failed exports per code Microsoft gave (item_errors)} for
        snapshots.extra_data.archive_folder_diagnostics; None without a gap."""
        from sqlalchemy import literal_column
        from shared.archive_diagnostics import stored_folder_facts
        rows = (await db.execute(select(Folder, literal_column(_NOTED_KIND), func.count().over()).where(
            Folder.snapshot_id == self.fence.snapshot_id, Folder.capture_generation == self.generation,
            text(_GAP_SCOPE)).order_by(Folder.scope_key).limit(limit))).all()
        items = (await db.execute(text('''SELECT gap_kind AS kind, receipt->'error'->>'code' AS code,
                receipt->'error'->>'inner_code' AS inner_code, max(receipt->'error'->>'providerError') AS noted,
                count(DISTINCT external_id) AS items,
                max((receipt->'error'->>'waited_s')::float) AS waited_s FROM archive_item_work
            WHERE snapshot_id=:sid AND capture_generation=:gen AND state='failed' AND receipt->'error' IS NOT NULL
            GROUP BY 1,2,3 ORDER BY items DESC, kind LIMIT 20'''), self.params())).mappings().all()
        if not rows and not items:
            return None
        return {'folders': [stored_folder_facts(row, noted) for row, noted, _ in rows], 'total': rows[0][2] if rows else 0,
                **({'items': [{**{k: v for k, v in r.items() if k != 'noted'}, **provider_error.ref(r['noted'])} for r in items]}
                   if items else {})}

    async def note_sql(self, op, began, result, **counts):
        """Append one ANALYZE/classify outcome to snapshots.extra_data.archive_sql (newest 20)."""
        from shared import resource_progress
        await resource_progress.record(self.factory, self.fence.snapshot_id, 'archive_sql', {
            'op': op, 'at': datetime.now(timezone.utc).isoformat(), 's': round(time.monotonic() - began, 1),
            'result': result, **counts}, 20)

    async def item_errors(self, errors):
        """Items exportItems answered with an error of their own: [(claimed row, code, inner code, later, record id)]
        (archive_provider.item_error, provider_error.note). ``later``: the item waits its throttle step out of the export pool's way (state
        export_busy; retry_busy hands it back) while the time it waited stays within the cumulative wait cap. Else it
        is failed with Microsoft's code in gap_kind (breakdown, reason, UI) and receipt.error (diagnostics).
        A failed item has no stored row, so every run asks it again."""
        from shared.config import settings
        steps, cap = settings.GRAPH_THROTTLE_BACKOFF_SECONDS or [60], settings.GRAPH_MAX_CUMULATIVE_WAIT_SECONDS
        seen = Counter()
        async with self.factory.begin() as db:
            await self.lock(db)
            for row, code, inner, later, noted in errors:
                past = (row['receipt'] or {}).get('busy') or {}
                tries, waited = past.get('tries', 0), past.get('waited_s', 0)
                wait = steps[min(tries, len(steps) - 1)]
                facts = {'code': code, 'inner_code': inner}
                name = (code or 'unknown').rpartition('.')[2]
                if not later and row.get('page_ordinal', 1) <= 0 and await self._leave_out_refused(db, row['external_id'], name):
                    seen['noted', code, inner] += 1
                    continue
                kind = f'export_item_error:{name}'[:64]
                if later and waited + wait <= cap:
                    state, receipt = 'export_busy', {'busy': {**facts, 'tries': tries + 1, 'waited_s': waited + wait,
                                                              'until': time.time() + wait}}
                else:
                    state, receipt = 'failed', {'error': {**facts, 'waited_s': waited, **provider_error.ref(noted)}}
                seen[state, code, inner] += 1
                await db.execute(update(Item).where(Item.snapshot_id == self.fence.snapshot_id,
                    Item.capture_generation == self.generation, Item.external_id == row['external_id'],
                    Item.state.notin_(('stored', 'failed'))).values(state=state, gap_kind=kind, receipt=receipt))
        for (state, code, inner), count in seen.items():
            logger.warning('[ARCHIVE] archive_item_error snapshot_id=%s code=%s inner_code=%s items=%d outcome=%s',
                           self.fence.snapshot_id, code, inner, count, state)

    async def retry_busy(self):
        """Hand the export_busy items whose wait is over back to export_pending. (how many, seconds until the next one
        is due; None: none waits)."""
        async with self.factory.begin() as db:
            await self.lock(db)
            busy = "snapshot_id=:sid AND capture_generation=:gen AND state='export_busy'"
            due = (await db.execute(text("UPDATE archive_item_work SET state='export_pending', gap_kind=NULL WHERE " + busy
                + " AND (receipt->'busy'->>'until')::float <= :now"), self.params(now=time.time()))).rowcount
            until = await db.scalar(text("SELECT min((receipt->'busy'->>'until')::float) FROM archive_item_work WHERE "
                                         + busy), self.params())
        return due, None if until is None else max(0.0, until - time.time())

    async def fail_items(self, ids, kind, noted=None):
        async with self.factory.begin() as db:
            await self.lock(db)
            await db.execute(update(Item).where(Item.snapshot_id == self.fence.snapshot_id,
                Item.capture_generation == self.generation, Item.external_id.in_(ids),
                Item.state.notin_(('stored', 'failed', 'export_busy')))
                .values(state='failed', gap_kind=kind[:64], **({'receipt': provider_error.ref(noted)} if noted else {})))

    async def _observed(self, db, row):
        """The observations of an exported item; none (and they are failed) when the item is not the one that was listed."""
        if (row['snapshot_id'], row['tenant_id']) != (self.fence.snapshot_id, self.fence.tenant_id):
            raise ArchiveConflict('archive receipt target identity differs')
        observations = list((await db.scalars(select(Item).join(Folder,
            (Folder.snapshot_id == Item.snapshot_id) & (Folder.capture_generation == Item.capture_generation)
            & (Folder.scope_key == Item.scope_key) & (Folder.scope_generation == Item.scope_generation)).where(
            Item.snapshot_id == self.fence.snapshot_id, Item.capture_generation == self.generation,
            Item.external_id == row['external_id'], Folder.state != 'excluded'))).all())
        if any(o.change_key != row['metadata'].get('changeKey') or o.gap_kind for o in observations):
            for o in observations:
                o.state, o.gap_kind = 'failed', 'source_changed'
            return []
        return observations

    async def commit_rows(self, rows):
        """The target row and per-item receipt commit together after upload."""
        stored = []
        async with self.factory.begin() as db:
            await self.lock(db)
            for row in rows:
                row = {'backup_version': 1, **row}
                iid, ck = row['external_id'], row['metadata'].get('changeKey')
                if not (observations := await self._observed(db, row)):
                    continue
                prior = await db.scalar(select(SnapshotItem).where(SnapshotItem.snapshot_id == self.fence.snapshot_id,
                    SnapshotItem.item_type == 'ARCHIVE_ITEM', SnapshotItem.external_id == iid))
                if prior is None:
                    await db.execute(insert(SnapshotItem.__table__).values(row))
                    prior = await db.get(SnapshotItem, row['id'])
                expected = (ck, row['content_hash'], row['content_size'], row['blob_path'], row['backend_id'], row.get('encryption_key_id'), row.get('backup_version'))
                actual = ((prior.extra_data or {}).get('changeKey'), prior.content_hash, prior.content_size, prior.blob_path, prior.backend_id, prior.encryption_key_id, prior.backup_version)
                if expected != actual:
                    for o in observations:
                        o.state, o.gap_kind = 'failed', 'receipt_conflict'
                    continue
                for o in observations:
                    o.state, o.receipt_item_id = 'stored', prior.id
                    o.receipt = {'kind': 'export', 'change_key': ck, 'hash': prior.content_hash, 'size': prior.content_size,
                        'blob_path': prior.blob_path, 'backend_id': str(prior.backend_id),
                        'encryption_key_id': prior.encryption_key_id, 'backup_version': prior.backup_version}
                stored.append({'external_id': iid, 'item_id': str(prior.id), 'bytes': prior.content_size})
        return stored

    async def missing_samples(self, prior, limit=60):
        async with self.factory() as db:
            await _bounded(db, self.fence.snapshot_id, 'missing_samples')
            # This new generation has no statistics yet. A nested loop can rescan the
            # entire census for every prior ID. This session owns only the probe.
            await db.execute(text('SET LOCAL enable_nestloop = off'))
            return list((await db.scalars(text(f'''SELECT external_id FROM (SELECT p.external_id, p.folder_path, row_number() OVER (PARTITION BY p.folder_path ORDER BY p.external_id) AS ordinal FROM snapshot_items_effective(CAST(:prior AS uuid)) p
                WHERE p.item_type='ARCHIVE_ITEM' AND NOT {of_recoverable_items('p')} AND NOT EXISTS (
                    SELECT 1 FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
                    AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                    WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.external_id=p.external_id AND f.state<>'excluded')
                 ) candidates ORDER BY ordinal, folder_path, external_id LIMIT :limit'''), self.params(prior=prior, limit=min(limit, 60)))).all())

    async def summary(self, db=None, *, census_only=False):
        """Pre-export callers need counts only. Publication always verifies the complete inventory."""
        if db is None:
            async with self.factory() as session:
                await _bounded(session, self.fence.snapshot_id, 'summary')
                return await self.summary(session, census_only=census_only)
        folder = (await db.execute(text(f'''SELECT count(*) FILTER (WHERE phase='root' AND logical_attempts>0) AS locations_walked,
            count(*) FILTER (WHERE phase='root') AS locations_planned,
            count(*) FILTER (WHERE state='complete' AND evidence->'delta_repair'->>'outcome'='verified') AS scopes_delta_verified,
            count(*) FILTER (WHERE state='complete' AND terminal_page AND
                (evidence->'count_reconciliation' IS NULL OR evidence->'count_reconciliation'->>'stable'='true')) AS scopes_complete,
            count(*) FILTER (WHERE state IN ('pending','reading')) AS scopes_pending,
            count(*) FILTER (WHERE state='unresolved' OR (state='complete' AND
                evidence->'count_reconciliation' IS NOT NULL AND
                COALESCE(evidence->'count_reconciliation'->>'stable','false')<>'true')) AS scopes_unresolved,
            count(*) FILTER (WHERE not_before>NOW()) AS scopes_deferred,
            count(*) FILTER (WHERE {_FAILED_SCOPE}) AS folders_failed,
            count(*) FILTER (WHERE {_NOTED_KIND} IS NOT NULL) AS folders_noted,
            count(*) AS scopes_planned FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen
            AND phase NOT IN ('receipt','membership') AND state<>'excluded' '''), self.params())).mappings().one()
        samples = (await db.execute(text(f'''SELECT phase, COALESCE(gap_kind,'count_reconciliation_pending') AS kind, folder_id, display_path AS path, observed_count, declared_count,
            evidence->'count_reconciliation'->>'metadata_status' AS metadata_status,
            evidence->'count_reconciliation'->>'metadata_phase' AS metadata_phase,
            evidence->'count_reconciliation'->>'original_observed' AS first_observed
            FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen AND phase NOT IN ('receipt','membership')
            AND (state NOT IN ('complete','excluded') OR (state='complete' AND evidence->'count_reconciliation' IS NOT NULL
                AND COALESCE(evidence->'count_reconciliation'->>'stable','false')<>'true'))
            AND {_NOTED_KIND} IS NULL ORDER BY scope_key LIMIT 20'''), self.params())).mappings()
        result = {**dict(folder), 'folder_failures': [dict(r) for r in samples]}
        # Shared child work can have observations from multiple parent lists.
        # A restarted parent must not silently erase another list's required child.
        missing_members = await db.scalar(text('''SELECT count(DISTINCT required.key)
            FROM archive_folder_work m JOIN archive_folder_work p
              ON p.snapshot_id=m.snapshot_id AND p.capture_generation=m.capture_generation
              AND p.scope_key=m.parent_scope_key AND p.scope_generation=m.parent_generation
            CROSS JOIN LATERAL (VALUES (m.evidence->>'target_key'),(m.evidence->>'children_key')) required(key)
            LEFT JOIN archive_folder_work target ON target.snapshot_id=m.snapshot_id
              AND target.capture_generation=m.capture_generation AND target.scope_key=required.key
            WHERE m.snapshot_id=:sid AND m.capture_generation=:gen AND m.phase='membership'
              AND m.state<>'excluded' AND p.state<>'excluded' AND required.key IS NOT NULL
              AND (target.scope_key IS NULL OR target.state='excluded')'''), self.params())
        def not_covered(count):
            if count:
                result['folders_failed'] += count
                result['folder_failures'].append({'phase': 'membership', 'kind': 'required_folder_not_covered', 'count': count})
        not_covered(missing_members)
        if census_only:
            if result['locations_planned'] > 1:
                result['several_mailboxes'] = True
            result['items_enumerated'] = await db.scalar(text('''SELECT count(DISTINCT i.external_id)
                FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id
                  AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key
                  AND f.scope_generation=i.scope_generation
                WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' '''), self.params())
            return result
        # A new archive may be estimated at one row. A nested loop can then
        # read the entire effective inventory once per item. Constrain just
        # this whole-snapshot join, restoring the caller's setting afterwards.
        previous = await db.scalar(text('SHOW enable_nestloop'))
        await db.execute(text('SET LOCAL enable_nestloop = off'))
        gate = (await db.execute(text(_FINAL_GATE), self.params())).one()
        not_covered(gate.not_covered)
        if gate.several_mailboxes:
            result['several_mailboxes'] = True
        counts = (await db.execute(text('''WITH current AS (
            SELECT i.external_id, bool_and(COALESCE(i.state='stored' AND s.id IS NOT NULL
              AND s.content_hash=i.receipt->>'hash' AND s.blob_path=i.receipt->>'blob_path'
              AND s.content_size=(i.receipt->>'size')::bigint AND s.backend_id::text=i.receipt->>'backend_id'
              AND s.encryption_key_id IS NOT DISTINCT FROM i.receipt->>'encryption_key_id'
              AND s.backup_version IS NOT DISTINCT FROM (i.receipt->>'backup_version')::integer
              AND COALESCE(s.metadata->>'changeKey',s.metadata->>'change_key') IS NOT DISTINCT FROM i.change_key,false)) AS stored
            FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
              AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
            LEFT JOIN snapshot_items_effective(CAST(:sid AS uuid)) s ON s.id=i.receipt_item_id AND s.external_id=i.external_id AND s.item_type='ARCHIVE_ITEM'
            WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' GROUP BY i.external_id)
            SELECT count(*) AS items_enumerated,count(*) FILTER (WHERE stored) AS files_succeeded,
              count(*) FILTER (WHERE NOT COALESCE(stored,false)) AS items_failed FROM current'''), self.params())).mappings().one()
        await db.execute(text("SELECT set_config('enable_nestloop', :old, true)"), {'old': previous})
        result.update(counts)
        totals = (await db.execute(text('''SELECT COALESCE(sum(content_size),0) FROM snapshot_items_effective(CAST(:sid AS uuid))'''),
            {'sid': self.fence.snapshot_id})).scalar()
        exported = (await db.execute(text('''SELECT count(*),COALESCE(sum(size),0) FROM (
            SELECT DISTINCT i.external_id,(i.receipt->>'size')::bigint AS size FROM archive_item_work i
            JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
            AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation WHERE i.snapshot_id=:sid
            AND i.capture_generation=:gen AND f.state<>'excluded' AND i.state='stored' AND i.receipt->>'kind'='export') v'''),
            self.params())).one()
        result.update(bytes_total=int(totals or 0),new_item_count=int(exported[0]),bytes_added=int(exported[1]))
        result['files_failed'] = result['folders_failed'] + result['items_failed']
        result['folder_failures_truncated'] = result['folders_failed'] > 20
        return result

    async def log_folder_gaps(self, summary):
        """One streaming read only on a census with gaps, before any failure cap or publication. A folder
        recorded as Microsoft's (_NOTED_KIND) is logged too, with what it is recorded as."""
        if not summary.get('folders_failed') and not summary.get('folders_noted'):
            return
        try:
            import asyncio
            from sqlalchemy import literal_column
            async with asyncio.timeout(5), self.factory() as db:
                await _bounded(db, self.fence.snapshot_id, 'folder_diagnostics')
                gaps = await db.stream(select(Folder, literal_column(_NOTED_KIND)).where(
                    Folder.snapshot_id == self.fence.snapshot_id, Folder.capture_generation == self.generation,
                    text(_GAP_SCOPE)).order_by(Folder.scope_key).execution_options(yield_per=128))
                async for row, noted in gaps:
                    folder_gap(row, "post_repair", recorded_as=noted)
            for missing in summary.get("folder_failures", ()):
                if missing.get("phase") == "membership":
                    logger.warning("[ARCHIVE] archive_membership_gap snapshot_id=%s generation=%s missing=%s",
                                   self.fence.snapshot_id, self.generation, missing.get("count"))
        except Exception as exc:
            logger.warning("[ARCHIVE] archive_folder_diagnostics_incomplete snapshot_id=%s expected=%d error=%s",
                           self.fence.snapshot_id, summary['folders_failed'], type(exc).__name__)

    async def failure_breakdown(self, db, summary):
        """Top item and folder gaps of a run with failures, with counts, for its reason and the UI."""
        rows = (await db.execute(text('''SELECT COALESCE(i.gap_kind,'no_receipt') AS kind, i.display_path AS path,
                GROUPING(i.display_path) AS total, count(DISTINCT i.external_id) AS count,
                max(COALESCE(i.receipt->>'providerError', i.receipt->'error'->>'providerError')) AS noted
            FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id
              AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
            WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' AND i.state<>'stored'
            GROUP BY GROUPING SETS ((COALESCE(i.gap_kind,'no_receipt')), (COALESCE(i.gap_kind,'no_receipt'), i.display_path))
            ORDER BY GROUPING(i.display_path) DESC, count DESC, kind, path LIMIT 60'''), self.params())).mappings().all()
        kinds = {r['kind']: {'kind': r['kind'], 'count': r['count'], 'top_paths': [], **provider_error.ref(r['noted'])}
                 for r in rows if r['total']}
        for r in [r for r in rows if not r['total']][:20]:
            kinds[r['kind']]['top_paths'].append({'path': (r['path'] or '').lstrip('/'), 'count': r['count']})
        folders = [{'kind': r['kind'], 'status': r['status'], 'count': r['count'], 'paths': [p.lstrip('/') for p in r['paths']],
                    **provider_error.ref(r['noted'])}
            for r in (await db.execute(text('''SELECT COALESCE(gap_kind,'count_reconciliation_pending') AS kind,
                evidence->'error'->>'status' AS status, count(*) AS count,
                (array_agg(COALESCE(display_path,'') ORDER BY display_path))[1:3] AS paths, max(COALESCE(
                    evidence->'error'->>'providerError', evidence->'count_reconciliation'->>'providerError')) AS noted
                FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen AND ''' + _FAILED_SCOPE + '''
                GROUP BY 1,2 ORDER BY bool_or(phase='tree') DESC, count DESC, kind LIMIT 10'''), self.params())).mappings()]
        folders += [{'kind': f['kind'], 'status': None, 'count': f['count'], 'paths': []}
                    for f in summary.get('folder_failures', ()) if f.get('phase') == 'membership']
        breakdown = {'items': list(kinds.values()), 'folders': folders}
        if summary['folders_failed']:
            # Retain the exact per-scope comparisons on the existing admin drilldown.
            # A path may repeat across imported trees, so include a route-qualified fingerprint.
            checks = (await db.execute(text('''SELECT left(scope_key, 16) AS scope, phase,
                left(ltrim(display_path, '/'), 384) AS path, gap_kind AS kind,
                declared_count AS declared, observed_count AS observed,
                evidence->'count_reconciliation'->'original_observed' AS first_observed,
                evidence->'count_reconciliation'->'original_count' AS first_declared,
                evidence->'count_reconciliation'->'refreshed_count' AS refreshed,
                evidence->'count_reconciliation'->'final_count' AS final_declared,
                evidence->'count_reconciliation'->'metadata_status' AS metadata_status,
                evidence->'count_reconciliation'->'metadata_phase' AS metadata_phase,
                evidence->'folder_shape' AS folder_shape,
                evidence->'error'->'status' AS http_status,
                evidence->'delta_repair'->'attempts' AS delta_attempts,
                evidence->'delta_repair'->'outcome' AS delta_outcome,
                evidence->'delta_repair'->'status' AS delta_status,
                evidence->'delta_repair'->'reason' AS delta_reason
                FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen AND ''' + _FAILED_SCOPE +
                ' ORDER BY scope_key LIMIT 101'), self.params())).mappings().all()
            breakdown.update(folder_checks=[dict(r) for r in checks[:100]], folder_checks_truncated=len(checks) > 100)
        return breakdown

    async def _carry(self, db, prior_id, ids, collection):
        pending = list((await db.scalars(select(Item).where(Item.snapshot_id == self.fence.snapshot_id,
            Item.capture_generation == self.generation, Item.external_id.in_(ids), Item.state == 'copy_pending',
            Item.copy_task_id.is_(None)))).all())
        if not pending:
            return
        prior = await db.get(Snapshot, prior_id, with_for_update={'read': True})
        if (not prior or prior.resource_id != self.fence.resource_id
                or prior.status.value not in ('COMPLETED', 'PARTIAL')
                or (prior.extra_data or {}).get('cancelled_at') or (prior.extra_data or {}).get('copy_required_failed')):
            raise ArchiveConflict('archive predecessor no longer retained')
        pending_ids = sorted({i.external_id for i in pending})
        from shared.snapshot_reuse import items_scope
        source = {p.external_id: p for p in (await db.scalars(select(SnapshotItem).where(
            await items_scope(db, prior_id), SnapshotItem.item_type == 'ARCHIVE_ITEM',
            SnapshotItem.external_id.in_(pending_ids)))).all()}
        attachment_receipts = await self._attachment_receipts(db, prior_id, pending_ids, normalize_version=collection is not None)
        for item in pending:
            row = source.get(item.external_id)
            if row is None:
                raise ArchiveConflict('archive predecessor content disappeared')
            item.receipt = {'kind': 'copy', 'change_key': item.change_key, 'hash': row.content_hash, 'size': row.content_size,
                'blob_path': row.blob_path, 'backend_id': str(row.backend_id),
                'encryption_key_id': row.encryption_key_id, 'backup_version': (row.backup_version or 1) if collection is not None else row.backup_version,
                'attachments': attachment_receipts[item.external_id]}
        if collection is not None:
            from shared.copy_work import CopyRequest, enqueue
            try:
                task = await enqueue(db, CopyRequest(kind='ARCHIVE_CARRY', lane='giant',
                    target_snapshot_id=self.fence.snapshot_id, partition_id=self.fence.partition_id,
                    params={'prior_snapshot_id': str(prior_id), 'external_ids': pending_ids,
                        'archive_capture_generation': str(self.generation)}))
                for item in pending:
                    item.copy_task_id = task.id
            except BaseException as exc:
                collection.error = exc
                raise
        else:
            # Legacy protocol still uses the same exact DB-only copy selection.
            columns = [c.name for c in SnapshotItem.__table__.columns]
            expressions = ['gen_random_uuid()' if c == 'id' else ':sid' if c == 'snapshot_id' else 'src.' + c for c in columns]
            await db.execute(text('INSERT INTO snapshot_items (' + ','.join(columns) + ') SELECT ' + ','.join(expressions) + '''
                FROM snapshot_items_effective(CAST(:prior AS uuid)) src WHERE ((src.item_type='ARCHIVE_ITEM' AND src.external_id=ANY(:ids))
                  OR (src.item_type='ARCHIVE_ATTACHMENT' AND src.parent_external_id=ANY(:ids)))
                ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING'''), {'sid': self.fence.snapshot_id, 'prior': prior_id, 'ids': pending_ids})
        await db.flush()
        await self.resolve_copies(db, ids=pending_ids)

    async def _attachment_receipts(self, db, snapshot_id, ids, *, normalize_version=False):
        from shared.snapshot_reuse import items_scope
        evidence = {iid: [hashlib.sha256(), 0] for iid in ids}
        rows = await db.stream(select(SnapshotItem.parent_external_id, SnapshotItem.external_id,
            SnapshotItem.content_hash, SnapshotItem.blob_path, SnapshotItem.content_size,
            SnapshotItem.backend_id, SnapshotItem.encryption_key_id, SnapshotItem.backup_version)
            .where(await items_scope(db, snapshot_id), SnapshotItem.item_type == 'ARCHIVE_ATTACHMENT',
                SnapshotItem.parent_external_id.in_(ids)).order_by(SnapshotItem.parent_external_id,
                SnapshotItem.external_id).execution_options(yield_per=128))
        async for row in rows:
            parent, *values = row
            if normalize_version:
                values[-1] = values[-1] or 1
            evidence[parent][0].update(json.dumps(values, default=str, separators=(',', ':')).encode() + b'\n')
            evidence[parent][1] += 1
        return {iid: {'sha256': value[0].hexdigest(), 'count': value[1]} for iid, value in evidence.items()}

    async def resolve_copies(self, db, *, ids=None):
        """A queued intent is not a receipt; validate completed tasks and bytes."""
        # Stream the candidates once. Paging by external_id alone skipped
        # equal IDs straddling batches and repeatedly rescanned the ledger.
        query = select(Item).outerjoin(CopyWorkTask, CopyWorkTask.id == Item.copy_task_id).where(
            Item.snapshot_id == self.fence.snapshot_id, Item.capture_generation == self.generation,
            Item.state.in_(('copy_pending', 'stored')), Item.receipt['kind'].as_string() == 'copy',
            (Item.copy_task_id.is_(None) | (CopyWorkTask.state == 'COMPLETED')))
        if ids is not None:
            query = query.where(Item.external_id.in_(ids))
        candidates = await db.stream_scalars(query.execution_options(yield_per=1024))
        try:
            async for ready in candidates.partitions(1024):
                actual = await self._attachment_receipts(db, self.fence.snapshot_id, [item.external_id for item in ready])
                for item in ready:
                    if (item.receipt or {}).get('attachments') != actual[item.external_id]:
                        item.state, item.gap_kind = 'failed', 'attachment_receipt_conflict'
                await db.flush()
        finally:
            await candidates.close()
        await db.execute(text('''UPDATE archive_item_work i SET state='stored',receipt_item_id=s.id
            FROM snapshot_items s WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state='copy_pending'
            AND (i.copy_task_id IS NULL OR EXISTS (SELECT 1 FROM copy_work_tasks t WHERE t.id=i.copy_task_id AND t.state='COMPLETED'))
            AND s.snapshot_id=i.snapshot_id AND s.external_id=i.external_id AND s.item_type='ARCHIVE_ITEM'
            AND COALESCE(s.metadata->>'changeKey',s.metadata->>'change_key') IS NOT DISTINCT FROM i.change_key
            AND s.content_hash=i.receipt->>'hash' AND s.blob_path=i.receipt->>'blob_path'
            AND s.content_size=(i.receipt->>'size')::bigint AND s.backend_id::text=i.receipt->>'backend_id'
            AND s.encryption_key_id IS NOT DISTINCT FROM i.receipt->>'encryption_key_id'
            AND s.backup_version IS NOT DISTINCT FROM (i.receipt->>'backup_version')::integer
            AND (CAST(:ids AS text[]) IS NULL OR i.external_id=ANY(CAST(:ids AS text[])))'''), self.params(ids=ids))

    async def has_copies(self):
        async with self.factory() as db:
            await trace_sql(db, self.fence.snapshot_id, 'has_copies')
            return bool(await db.scalar(select(func.count()).select_from(Item).where(Item.snapshot_id == self.fence.snapshot_id,
                Item.capture_generation == self.generation, Item.copy_task_id.is_not(None))))

    async def export_batch(self, *, count=20, byte_budget=16 * 1024 * 1024):
        async with self.factory.begin() as db:
            await self.lock(db)
            # Serialize claims with the parent fence. A small ID batch is the only resident frontier.
            candidates = (await db.execute(text('''SELECT DISTINCT ON(i.external_id) i.* FROM archive_item_work i
                JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
                 AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state='export_pending' AND f.state<>'excluded'
                ORDER BY i.external_id,i.scope_key LIMIT :count'''), self.params(count=min(count,20)))).mappings().all()
            chosen, size = [], 0
            for row in candidates:
                estimate = max(0, row['size'] or 0) * 4 // 3 + 1024
                if chosen and size + estimate > byte_budget:
                    break
                chosen.append(dict(row))
                size += estimate
            if chosen:
                await db.execute(update(Item).where(Item.snapshot_id == self.fence.snapshot_id,
                    Item.capture_generation == self.generation, Item.external_id.in_([r['external_id'] for r in chosen]),
                    Item.state == 'export_pending').values(state='exporting'))
            return chosen


async def archive_final_gate(db, snapshot, *, generation=None):
    """Shared inline/resume gate. Caller holds its parent or resume fence."""
    context = (snapshot.extra_data or {}).get('archive_capture')
    if not context:
        return None
    if context.get('version') != 1 or (generation and context['generation'] != str(generation)):
        raise ArchiveConflict('archive finalizer capture generation differs')
    resource = await db.get(Resource, snapshot.resource_id)
    ledger = ArchiveCapture(None, ArchiveFence(snapshot.id, snapshot.job_id, snapshot.resource_id,
        resource.tenant_id, snapshot.lease_token, None))
    ledger.generation = UUID(context['generation'])
    await ledger.resolve_copies(db)
    summary = await ledger.summary(db)
    _, beyond = (await db.execute(text(_BEYOND_SO_FAR), ledger.params())).one()
    if left := await ledger.left_out(db, 'stored'):
        summary['items_left_out'] = left        # no part of the measure for later runs (baseline)
    breakdown = await ledger.failure_breakdown(db, summary) if summary['files_failed'] else None
    summary.update(failure_breakdown=breakdown, failure_reason=failure_reason(breakdown) if breakdown else None)
    snapshot.delta_tokens_json = {**{k: v for k, v in (snapshot.delta_tokens_json or {}).items() if k != 'items_left_out'}, **summary}
    # Recomputed on every gate: re-gating never counts twice, and rows an older build wrote qualify too.
    gaps = await ledger.provider_gaps(db)
    folders = await ledger.folder_diagnostics(db)
    extra = {k: v for k, v in (snapshot.extra_data or {}).items() if k not in (
        'archive_provider_gaps', 'archive_folder_diagnostics', *_NOT_FOR_OLDER_BUILDS, *_WITH_RECOVERABLE, _BEYOND_OLDER_BUILDS)}
    if beyond * 10 > summary['items_enumerated']:
        extra.update({'chat_carry_forward_failed': True, _BEYOND_OLDER_BUILDS: True})
    elif summary.get('several_mailboxes'):
        extra.update(_NOT_FOR_OLDER_BUILDS)
    if gaps:
        extra['archive_provider_gaps'] = gaps
    if folders:   # durable: the census is pruned after the run (TM 2026-12-22)
        extra['archive_folder_diagnostics'] = folders
    if extra != (snapshot.extra_data or {}):
        snapshot.extra_data = extra
    # A complete census (every scope settled, every item stored) is a Recovery anchor; a gap run is not
    # (it drops its failed folders' items), unless it is the archive's first run. A recorded Microsoft
    # gap is not proof the folder is empty: never replace the prior inventory with what was listed.
    from shared.snapshot_reuse import stamp_origin
    await stamp_origin(db, snapshot.id, complete=not summary.get('files_failed') and not summary.get('scopes_pending')
                       and not gaps)
    return summary


def failure_reason(breakdown, limit=300):
    """'214,880 items identity_conflict (Junk Email 52,324, ...); 6 folders HTTP 404 (Inbox, ...)'."""
    def short(path):
        return path if len(path) <= 40 else path[:39] + '\u2026'
    def noun(n, word):
        return f"{n:,} {word}{'s' if n != 1 else ''}"
    said = [g for g in breakdown['folders'] if g['kind'] in _LIST_SAID]
    parts = [_LIST_SAID[g['kind']] + (f" (HTTP {g['status']})" if g.get('status') else '') for g in said]
    parts += [noun(g['count'], 'item') + ' ' + g['kind'] + (' (' + ', '.join(
        f"{short(p['path']) or '(root)'} {p['count']:,}" for p in g['top_paths'][:3]) + ')' if g['top_paths'] else '')
        for g in breakdown['items']]
    parts += [noun(g['count'], 'folder') + ' ' + (f"HTTP {g['status']}" if g.get('status') else g['kind'])
        + (' (' + ', '.join(short(p) or '(root)' for p in g['paths']) + ')' if g['paths'] else '')
        for g in breakdown['folders'] if g not in said]
    text = '; '.join(parts)
    return text if len(text) <= limit else text[:limit - 1] + '\u2026'


# SQL: the archive_provider_gaps kind of a folder scope whose gap is Microsoft's answer, repeated within
# this run, else NULL. Recorded on the snapshot (provider_gaps), not PARTIAL; the folder is still read
# on every run. Only:
# - archive_folder_gone: its items/childFolders listing answered 404 on every read (>= 2) of this run;
# - archive_count_gap / _unverified: both listings (first and restarted) terminal and short, the count
#   checks done, and Microsoft's own complete folder delta lists no more (incomplete_delta: it re-saw
#   every listed entry unchanged and found fewer than missing). _unverified: the count re-read failed;
# - archive_count_gap also for a folder that another mailbox holds, by judge_children ('short');
# - archive_list_refused, archive_list_unusable, archive_folder_unplaced: judge_children, for an archive over several mailboxes.
# A 5xx, throttle, timeout, a failure with no status, a delta still owed or inconclusive (cut short,
# changed mid-read, another route...) stays a PARTIAL cause.
_NOTED_KIND = """(CASE WHEN state<>'unresolved' OR evidence->>'below_baseline'='true' THEN NULL
    WHEN phase='root' AND evidence->>'short'='true' THEN 'archive_count_gap'
    WHEN phase='tree' AND gap_kind='folder_list_refused' THEN 'archive_list_refused'
    WHEN phase='tree' AND gap_kind='folder_list_unusable' THEN 'archive_list_unusable'
    WHEN phase='tree' AND gap_kind='folder_unplaced' THEN 'archive_folder_unplaced'
    WHEN phase NOT IN ('items','children') THEN NULL
    WHEN NOT terminal_page AND COALESCE(gap_kind,'') NOT IN ('count_shortfall','count_metadata_unavailable',
        'count_changed_during_repair','location_cap','count_reconciliation_exhausted','cursor_restart_exhausted')
      AND evidence->'error'->>'status'='404' AND COALESCE(evidence->>'missing_reads','0')::int>=2
      THEN 'archive_folder_gone'
    WHEN evidence->>'short'='true' THEN 'archive_count_gap'
    WHEN terminal_page AND restart_count>0 AND gap_kind IN ('count_shortfall','count_metadata_unavailable')
      AND evidence->'count_reconciliation'->>'after_done'='true' AND observed_count<declared_count
      AND evidence->'delta_repair'->>'outcome'='unconfirmed' AND evidence->'delta_repair'->>'reason'='incomplete_delta'
      THEN CASE WHEN gap_kind='count_shortfall' THEN 'archive_count_gap' ELSE 'archive_count_unverified' END END)"""
_NOTED_REASON = {
    'archive_folder_gone': 'Microsoft answers HTTP 404 to every listing of these folders',
    'archive_count_gap': 'Microsoft counts more than its listings and its own complete delta return',
    'archive_count_unverified': 'Microsoft counts more than its listings and its own complete delta return;'
                                ' the count could not be re-read',
    'archive_list_refused': 'Microsoft refused the list of all folders',
    'archive_list_unusable': 'Microsoft answers the list of all folders in a form that cannot be used',
    'archive_item_refused': 'Microsoft names these items in one of its listings but does not hand them out',
    'archive_folder_unplaced': 'Microsoft names these folders in its list of all folders, but not where they belong',
}
# The same as a cause for PARTIAL (failure_reason).
_LIST_SAID = {'folder_list_unanswered': 'Microsoft did not answer the list of all folders',
              'folder_list_refused': _NOTED_REASON['archive_list_refused'], 'folder_list_unusable': _NOTED_REASON['archive_list_unusable']}
# With a folder among them that another mailbox holds: only what was asked there.
_NOTED_ELSEWHERE = {
    'archive_folder_gone': 'Microsoft lists these folders, but the mailbox it names for their content answers HTTP 404',
    'archive_count_gap': 'Microsoft counts more than it lists',
}
# What settle_at_home and judge_children wrote: void once the folder is listed anew.
_FROM_HOME = ('home_id', 'same_as', 'basis', 'short', 'redirected', 'through_main')
# What an entry of the main archive's list of all folders is kept for: _plan_child and folder_shape.
_TREE_ENTRY = ('id', 'parentFolderId', 'parentMailboxUrl', 'childFolderCount', 'totalItemCount', 'type', '@odata.type', 'wellKnownName', 'isHidden')
# The folders the main archive named under its own ids, with the child count it gave: in a listing, or in its list of all folders
# only and without a place, once they are opened (_open_unplaced).
_KNOWN_TO_MAIN = """SELECT DISTINCT ON (m.folder_id) m.folder_id, m.base_url, m.parent_scope_key, m.parent_generation,
        m.evidence->>'target_key' AS target_key, m.evidence->'child_counts'->>1 AS child_count
    FROM archive_folder_work m JOIN archive_folder_work p ON p.snapshot_id=:sid AND p.capture_generation=:gen
      AND p.scope_key=m.parent_scope_key AND p.scope_generation=m.parent_generation
    WHERE m.snapshot_id=:sid AND m.capture_generation=:gen AND m.phase='membership' AND m.state<>'excluded' AND m.evidence->>'issuer' IS NULL
      AND (p.phase IN ('root','children') OR p.phase='tree' AND m.evidence->>'target_key' IS NOT NULL)
      AND p.base_url=:main AND p.state<>'excluded' ORDER BY m.folder_id, p.phase='tree', m.scope_key"""
# (scope, does the main archive name a folder of this path?) of every folder that another mailbox says lives in the main archive.
_SAID_TO_LIVE_IN_MAIN = f"""WITH named AS MATERIALIZED (SELECT DISTINCT t.display_path FROM ({_KNOWN_TO_MAIN}) k JOIN archive_folder_work t
          ON t.snapshot_id=:sid AND t.capture_generation=:gen AND t.scope_key=k.target_key AND t.state<>'excluded')
    SELECT i.scope_key, n.display_path IS NOT NULL AS named FROM archive_folder_work i LEFT JOIN named n ON n.display_path=i.display_path
    WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.phase='items' AND i.state<>'excluded' AND i.evidence->>'basis'='lives_in_main'
    ORDER BY i.scope_key"""
# (scope, children it names itself, children the folder's home names) of every child-folder listing to judge. A listing that
# another mailbox answered names folders of that one (issuer). An id the main archive answered 404 for is no folder known there.
_NAMED = """WITH rows AS MATERIALIZED (SELECT * FROM archive_folder_work
        WHERE snapshot_id=:sid AND capture_generation=:gen AND state<>'excluded' AND phase<>'receipt'),
    members AS MATERIALIZED (SELECT m.parent_scope_key, m.parent_generation, count(DISTINCT m.folder_id) FILTER (WHERE m.evidence->>'issuer' IS NULL) AS named,
          count(DISTINCT m.folder_id) FILTER (WHERE t.evidence->>'basis' IS DISTINCT FROM 'lives_in_main') AS placed,
          count(DISTINCT m.folder_id) FILTER (WHERE m.evidence->>'issuer' IS NOT NULL AND t.evidence->>'basis' IS DISTINCT FROM 'lives_in_main') AS redirected
        FROM rows m LEFT JOIN rows t ON t.scope_key=m.evidence->>'target_key'
        WHERE m.phase='membership' GROUP BY m.parent_scope_key, m.parent_generation)
    SELECT c.scope_key, COALESCE(own.named,0) AS named, GREATEST(COALESCE(own.redirected,0), COALESCE(there.placed,0)) AS at_home
    FROM rows c
    LEFT JOIN members own ON own.parent_scope_key=c.scope_key AND own.parent_generation=c.scope_generation
    LEFT JOIN rows i ON i.phase='items' AND i.base_url=c.evidence->>'home' AND i.folder_id=c.folder_id
    LEFT JOIN rows h ON h.phase='children' AND h.base_url=i.base_url AND h.folder_id=i.evidence->>'home_id'
    LEFT JOIN members there ON there.parent_scope_key=h.scope_key AND there.parent_generation=h.scope_generation
    WHERE c.phase='children' AND (c.state='unresolved' AND (c.base_url=:main OR c.evidence->>'home' IS NOT NULL) OR c.evidence->>'redirected' IS NOT NULL)
      OR c.phase='root' AND c.base_url=:main AND c.terminal_page AND c.evidence->>'top_count' IS NOT NULL
    ORDER BY c.scope_key"""
# archive_item_work.page_ordinal of an item that the folder's last ordinary listing (pages 1, 2, ...) left out: another listing
# named it, or only an earlier ordinary one (_add_named).
_NAMED_ELSEWHERE, _ONLY_EARLIER = 0, -1
_CURRENT = """archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
        AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation AND f.state<>'excluded'"""
# What an earlier listing of a folder in this run named and the last one (:now) did not. Not what another folder lists by now.
_FROM_EARLIER_LISTINGS = f"""INSERT INTO archive_item_work (snapshot_id, capture_generation, scope_key, scope_generation, external_id, location, folder_id,
        change_key, item_type, size, display_path, page_ordinal, state, gap_kind, receipt)
    SELECT DISTINCT ON (e.external_id) e.snapshot_id, e.capture_generation, e.scope_key, :now, e.external_id, e.location, e.folder_id, e.change_key, e.item_type,
        e.size, e.display_path, {_ONLY_EARLIER}, CASE WHEN e.gap_kind IS NULL THEN 'discovered' ELSE e.state END, e.gap_kind, '{{}}'::json
    FROM archive_item_work e WHERE e.snapshot_id=:sid AND e.capture_generation=:gen AND e.scope_key=:key AND e.scope_generation<:now
      AND NOT EXISTS (SELECT 1 FROM {_CURRENT} WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.external_id=e.external_id AND i.scope_key<>:key)
    ORDER BY e.external_id, e.scope_generation DESC ON CONFLICT DO NOTHING"""
# (items of a folder without those only an earlier listing named, items the last ordinary listing left out)
_HOW_NAMED = f"""SELECT count(*) FILTER (WHERE page_ordinal<>{_ONLY_EARLIER}), count(*) FILTER (WHERE page_ordinal<=0) FROM archive_item_work
    WHERE snapshot_id=:sid AND capture_generation=:gen AND scope_key=:key AND scope_generation=:now"""
# left_out: items of folders with such names (page_ordinal of _add_named) that no folder's last ordinary listing names.
_LEFT_OUT = f"""SELECT count(DISTINCT e.external_id) FROM archive_folder_work g JOIN archive_item_work e ON e.snapshot_id=g.snapshot_id
        AND e.capture_generation=g.capture_generation AND e.scope_key=g.scope_key AND e.scope_generation=g.scope_generation
    WHERE g.snapshot_id=:sid AND g.capture_generation=:gen AND g.phase='items' AND g.state<>'excluded' AND (g.evidence->>'added')::int > 0
      AND e.page_ordinal<={_NAMED_ELSEWHERE} AND NOT EXISTS (SELECT 1 FROM {_CURRENT}
        WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.external_id=e.external_id AND i.page_ordinal>{_NAMED_ELSEWHERE})"""
# How many items of a folder its first and its second listing named, both.
_NAMED_TWICE = """SELECT count(*) FROM archive_item_work i WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.scope_key=:key AND i.scope_generation=:now
    AND i.page_ordinal>0 AND EXISTS (SELECT 1 FROM archive_item_work e WHERE e.snapshot_id=:sid AND e.capture_generation=:gen AND e.scope_key=:key
        AND e.scope_generation<:now AND e.external_id=i.external_id)"""
# (items named in all folders, items of them that no older build stores). Folder rows only.
_BEYOND_SO_FAR = """SELECT COALESCE(sum(observed_count),0), COALESCE(sum((evidence->>'added')::int),0) FROM archive_folder_work
    WHERE snapshot_id=:sid AND capture_generation=:gen AND phase='items' AND state<>'excluded'"""
_OBSERVED = f"SELECT i.scope_key, i.page_ordinal FROM {_CURRENT} WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.external_id=:item"
# An item u of an earlier backup that this run did not meet, of a folder it did not read.
_NOT_REACHED = """NOT EXISTS (SELECT 1 FROM archive_folder_work f WHERE f.snapshot_id=:sid AND f.capture_generation=:gen AND f.phase='items'
            AND f.state='complete' AND f.folder_id=u.parent_external_id)
        AND NOT EXISTS (SELECT 1 FROM archive_item_work w WHERE w.snapshot_id=:sid AND w.capture_generation=:gen AND w.external_id=u.external_id)"""
# For _overlay's removals, in a run that knows it did not reach every folder (_out_of_reach): such an item of the base is not
# removed, unless the prior, a difference to the same base, removed it or has a version of its own (_keep_unread).
_NOT_OF_AN_UNREAD_FOLDER = f""" AND NOT EXISTS (SELECT 1 FROM snapshot_items u WHERE u.snapshot_id=:base AND u.item_type='ARCHIVE_ITEM'
        AND u.external_id = CASE b.item_type WHEN 'ARCHIVE_ITEM' THEN b.external_id ELSE COALESCE(b.parent_external_id, split_part(b.external_id, '::', 1)) END
        AND {_NOT_REACHED}{{shown}})"""
_AS_THE_PRIOR_SHOWS_IT = """
        AND NOT EXISTS (SELECT 1 FROM snapshot_overlay_removals r WHERE r.snapshot_id=:prior AND r.item_type='ARCHIVE_ITEM' AND r.external_id=u.external_id)
        AND NOT EXISTS (SELECT 1 FROM snapshot_items o WHERE o.snapshot_id=:prior AND o.item_type='ARCHIVE_ITEM' AND o.external_id=u.external_id)"""
# Is the archive one of several mailboxes, and does every folder that was read under its home's id instead still have that
# reading? Folder rows only (thousands), one equality join.
_FINAL_GATE = """WITH f AS MATERIALIZED (SELECT scope_key, phase, evidence->>'same_as' AS same_as FROM archive_folder_work
         WHERE snapshot_id=:sid AND capture_generation=:gen AND phase IN ('root','items') AND state<>'excluded')
    SELECT count(*) FILTER (WHERE f.phase='root') > 1 AS several_mailboxes,
           count(*) FILTER (WHERE f.same_as IS NOT NULL AND t.scope_key IS NULL) AS not_covered
    FROM f LEFT JOIN f t ON t.scope_key = f.same_as"""
# Builds up to de18e14b fail a run below 90 % of the best backup of 30 days, and they do not reach every folder of such an
# archive: after a rollback every run would fail against a backup of this build. They skip one with
# chat_carry_forward_failed (nothing else reads it for an archive); COPY_SOURCE_ELIGIBLE of this build does not when
# archive_read_where_listed is set.
_NOT_FOR_OLDER_BUILDS = {'archive_read_where_listed': True, 'chat_carry_forward_failed': True}
# The same for a backup that shows Recoverable Items (archive_recoverable.publish): earlier builds count them as the archive's own.
_WITH_RECOVERABLE = ('archive_recoverable', 'chat_carry_forward_failed')
# The same for a backup of which more than a tenth came from _add_named. The builds since 64421934 accept the key above and do
# not find these items either: a key of its own, which only this build knows.
_BEYOND_OLDER_BUILDS = 'archive_items_named_elsewhere'
# A folder scope with a gap; summary() counts it failed unless _NOTED_KIND records it.
# _point_at_prior compares a PARTIAL prior's failed scopes by (phase, path, gap).
_GAP_SCOPE = ("phase NOT IN ('receipt','membership') AND state<>'excluded' AND (state<>'complete' OR NOT terminal_page"
    " OR (evidence->'count_reconciliation' IS NOT NULL AND COALESCE(evidence->'count_reconciliation'->>'stable','false')<>'true'))")
_FAILED_SCOPE = _GAP_SCOPE + ' AND ' + _NOTED_KIND + ' IS NULL'


# A run is settled once its snapshot has been terminal for :hours with no pending copy or provider work.
_SETTLED = ("s.status <> 'IN_PROGRESS' AND COALESCE(s.completed_at, s.created_at)"
            " < (now() AT TIME ZONE 'UTC') - make_interval(hours => :hours) AND {pending}")
# Every run has folder rows (begin() writes its root scope), so a skip scan of archive_folder_work's
# primary key visits only runs still holding a census - in flight or inside the floor - never pruned
# history. The snapshot is locked KEY SHARE, SKIP LOCKED, by the walk and again by every batch: a
# snapshot DELETE cascading into the same rows waits for the batch instead of deadlocking with it.
_SETTLED_RUN = """WITH RECURSIVE runs(sid) AS (
        (SELECT snapshot_id FROM archive_folder_work ORDER BY snapshot_id LIMIT 1)
      UNION ALL
        SELECT (SELECT f.snapshot_id FROM archive_folder_work f WHERE f.snapshot_id > runs.sid
                ORDER BY f.snapshot_id LIMIT 1) FROM runs WHERE runs.sid IS NOT NULL)
    SELECT sid FROM runs WHERE sid IS NOT NULL AND sid <> ALL(CAST(:skip AS uuid[])) AND (SELECT true FROM snapshots s WHERE s.id = runs.sid
        AND {settled} FOR KEY SHARE SKIP LOCKED) LIMIT 1"""
# One batch of a run's items in ix_archive_item_identity order, resuming after the last batch so no
# batch re-reads the entries the earlier ones deleted. ORDER BY keeps the planner off a LIMIT seq
# scan, which would read every row stored before the run's. Rows another statement holds (a copy
# prune nulling copy_task_id) are skipped, never waited on.
_DELETE_ITEMS = """WITH gone AS (DELETE FROM archive_item_work WHERE ctid = ANY(ARRAY(
        SELECT ctid FROM archive_item_work WHERE snapshot_id=:sid AND (capture_generation, external_id) >= (:gen, :after)
        ORDER BY capture_generation, external_id LIMIT :batch FOR UPDATE SKIP LOCKED))
      RETURNING capture_generation, external_id)
    SELECT capture_generation, external_id, (SELECT count(*) FROM gone) FROM gone
    ORDER BY capture_generation DESC, external_id DESC LIMIT 1"""
# snapshots.extra_data is json: a \u0000 escape anywhere in it fails ->/->> and ::jsonb (copy_executor).
_EXTRA = nul_safe_metadata('s', 'extra_data')
# Folder rows are few per run (scopes and page receipts); failed scopes stay until the last step.
_DELETE_FOLDERS = ("DELETE FROM archive_folder_work WHERE ctid = ANY(ARRAY(SELECT ctid FROM archive_folder_work"
    " WHERE snapshot_id=:sid AND NOT COALESCE(" + _FAILED_SCOPE + ", false)"
    " ORDER BY capture_generation, scope_key LIMIT :batch FOR UPDATE SKIP LOCKED))")


async def prune_settled_census(factory, *, hours, batch=5000, deadline=None, skip=None):
    """Delete one settled archive capture's census, `batch` rows per transaction, until done or
    `deadline` (time.monotonic()); returns the rows deleted, 0 when no run is due.

    Snapshots never return to IN_PROGRESS. A run's census is read by its own capture, whose writes
    and terminal publication need the snapshot IN_PROGRESS, and by its copy resume, which pending
    copy work keeps unsettled. A pointer run's per-row 'stored' rewrite is read by its own final gate,
    so it stays. The one later reader is a run reusing a PARTIAL prior, which compares failed
    folders: those scopes go last, in one transaction that first copies them to
    extra_data.archive_capture.failed_folders. Legal hold, retention, restore and the UI read
    snapshot_items, never the census.

    A run that errors is added to `skip` and the walk moves past it, so one bad run cannot stall
    every later run. Pass the same set every tick: a walk that finds no run left empties it, so the
    tick after a full pass retries the runs that failed."""
    from shared.copy_workflow import pending_copy_sql
    from shared.db_retry import first_db_sqlstate
    settled = _SETTLED.format(pending=pending_copy_sql(snapshot_expr='s.id'))
    skip = set() if skip is None else skip
    for _ in range(10):   # ponytail: bounded failures per call; past that the tick ends and the next moves on
        p = {'hours': hours, 'batch': batch, 'gen': UUID(int=0), 'after': '', 'skip': list(skip)}
        async with factory.begin() as db:
            p['sid'] = await db.scalar(text(_SETTLED_RUN.format(settled=settled)), p)
        if p['sid'] is None:
            skip.clear()
            return 0
        try:
            return await _prune_run(factory, p, settled, deadline)
        except Exception as exc:
            logger.warning('archive census prune skipped snapshot %s: %s', p['sid'],
                           first_db_sqlstate(exc) or type(exc).__name__)
            skip.add(p['sid'])
    return 0


async def _prune_run(factory, p, settled, deadline):
    total = 0
    while deadline is None or time.monotonic() < deadline:
        async with factory.begin() as db:
            if not await db.scalar(text('SELECT true FROM snapshots s WHERE s.id=:sid AND ' + settled
                                        + ' FOR KEY SHARE SKIP LOCKED'), p):
                return total
            last = (await db.execute(text(_DELETE_ITEMS), p)).first()
            if last:
                p['gen'], p['after'], deleted = last
                total += deleted
                continue
            # Items first: the walk finds a run by its folder rows. Held items: a later pass.
            if await db.scalar(text('SELECT EXISTS (SELECT 1 FROM archive_item_work WHERE snapshot_id=:sid)'), p):
                return total
            deleted = (await db.execute(text(_DELETE_FOLDERS), p)).rowcount
            total += deleted
            if deleted:
                continue
            # Only failed scopes are left, never deleted before now, so this reads exactly what the run had.
            generation = await db.scalar(text("SELECT " + _EXTRA + "->'archive_capture'->>'generation' FROM snapshots s WHERE id=:sid"), p)
            gaps = await ArchiveCapture._failed_folders(db, p['sid'], generation) if generation else []
            # ponytail: past 100 folders none are kept, so reusing that prior declines (it copies instead).
            if 0 < len(gaps) <= 100:
                await db.execute(text("UPDATE snapshots s SET extra_data = jsonb_set(" + _EXTRA + "::jsonb, "
                    "'{archive_capture,failed_folders}', CAST(:gaps AS jsonb))::json WHERE id=:sid"), {**p, 'gaps': json.dumps(gaps)})
            return total + (await db.execute(text('DELETE FROM archive_folder_work WHERE snapshot_id=:sid'), p)).rowcount
    return total
