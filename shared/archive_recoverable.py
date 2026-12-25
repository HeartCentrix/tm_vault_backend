"""Recoverable Items of an Online Archive: an inventory of its own beside the archive's.

The archive itself is read, compared, checked and published exactly as without it; its ledger (shared/archive_capture.py) never
holds a row of the tree. Once all of the archive is stored, the same run reads the tree into a second ledger (the same tables,
another capture_generation), compares it with the last backup that holds the tree and exports what is new, for a bounded time.
What that leaves is named and read by the next backup, which begins with it; the run is then PARTIAL and says that only the tree is
open (``archive_recoverable_open``). What Microsoft refuses is a note. Neither changes anything for the archive itself, in this run
or a later one.

What is exported waits in the ledger until the run ends. ``publish`` makes it rows of the backup in the transaction that ends the
run, together with the marks for other builds: whoever ends the run instead (an older build, the worker's clean-up, a cancel) or
reads it before finds the archive itself and nothing else."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import logging
import os
import re
from urllib.parse import quote
from uuid import UUID, uuid4

from sqlalchemy import BigInteger, cast, func, or_, select, text
from sqlalchemy.dialects.postgresql import JSONB

from shared.archive_capture import (ArchiveCapture, ArchivePageError, RECOVERABLE_PATH, _bounded, _lasting, digest, folder_base,
                                    knob, of_recoverable_items, page_base)
from shared.models import ArchiveFolderWork as Folder, Snapshot, SnapshotItem
from shared.provider_http import _give_up_after_s

logger = logging.getLogger(__name__)

KEY = 'archive_recoverable_capture'     # snapshots.extra_data: this run's reading of the tree
# Below DiscoveryHolds. Microsoft: "internal search-processing folders", they "don't store recoverable mailbox content"
# (learn.microsoft.com/exchange/security-and-compliance/recoverable-items-folder/recoverable-items-folder).
_SEARCH_FOLDERS = ('SearchDiscoveryHoldsItemFolder', 'SearchDiscoveryHoldsUnindexedItemFolder')

NOT_SHOWN, REFUSED, LEFT, TOO_LARGE = (f'archive_recoverable_{kind}' for kind in ('not_given', 'refused', 'left', 'too_large'))
_REASON = {
    NOT_SHOWN: 'Microsoft does not show the Recoverable Items folder of this archive mailbox',
    REFUSED: 'Microsoft lists or counts these Recoverable Items but does not hand them out',
    LEFT: 'Not all Recoverable Items were read in this backup; the next backup goes on with the rest',
    TOO_LARGE: 'This folder of the Recoverable Items is too large to be listed in one backup; the items at the end of its list are not in the backup',
}
_OPEN = "The archive's mail is complete{}, only its Recoverable Items are open: not all of them were read in this backup, and {}"
_GOES_ON, _NEVER_FITS = 'the next backup goes on with the rest', 'a folder of them is too large to be listed in one backup'


class ShareUsedUp(TimeoutError):
    """A request that still waited when the time of the tree in this backup was used up. The ledger keeps its name (_cut)."""


def switched_on():
    """ARCHIVE_RECOVERABLE_ITEMS=false switches it off. The policy's "Recoverable Items" (backup_exchange_recoverable) is needed as well."""
    return (os.getenv('ARCHIVE_RECOVERABLE_ITEMS') or 'true').strip().lower() not in ('0', 'false', 'no', 'off')


async def find_recoverable_items(graph, base, progress, root=None, learned=None):
    """The Recoverable Items folder of the mailbox at ``base`` and the mailbox that named it. No listing of the archive's
    folders shows it. The way to it is Microsoft's (learn.microsoft.com/graph/work-with-archive-mailboxes): a listed folder
    names the top folder, that one the mailbox root, whose child folders hold it. Its well-known name is
    ``recoverableitemsroot`` there; both archives of our developer tenant answered ``archiverecoverableitemsroot``.
    An auxiliary mailbox can be without a folder of its own at its top: a folder it lists for another mailbox may carry the
    parent it has here, else ``root`` leads there, the mailbox root an earlier backup found. ``learned`` is told the root before the
    tree is asked for: it stays the way there whatever the answer is."""
    from shared.archive_diagnostics import graph_error
    refused = None

    def text_of(folder, name):
        value = folder.get(name) if isinstance(folder, dict) else None
        return value if isinstance(value, str) else ''

    async def listing(url):
        named = []

        async def keep(page, _url):
            if not isinstance(page, dict) or not isinstance(page.get('value'), list):
                raise ArchivePageError('archive collection is malformed')
            named.extend((page_base(page, base), folder) for folder in page['value'] if text_of(folder, 'id'))
        await graph._get(url, {'$top': '200', 'includeHiddenFolders': 'true'}, on_activity=progress, on_page=keep)
        return named

    async def answer(question):
        nonlocal refused
        try:
            return await question
        except Exception as exc:
            if not _lasting(graph_error(exc)['status']):
                raise
            refused = refused or exc
    folders = sorted(await answer(listing(base)) or [], key=lambda f: folder_base(f[1], f[0]) != base)      # its own first
    tops, roots = dict.fromkeys(top for _, f in folders if (top := text_of(f, 'parentFolderId'))), set()
    for top in (*tops, None):
        at = root if top is None else text_of(await answer(graph._get(f"{base}/{quote(top, safe='')}", on_activity=progress)), 'parentFolderId')
        if not at or at in roots:
            continue
        roots.add(at)
        if learned and not root:
            await learned(at)
        beside = await answer(listing(f"{base}/{quote(at, safe='')}/childFolders")) or []
        for own in (lambda f: text_of(f, 'wellKnownName').lower().endswith('recoverableitemsroot'),
                    lambda f: text_of(f, 'displayName') == 'Recoverable Items'):
            if found := next(((home, f) for home, f in beside if own(f)), None):
                return found
    raise refused or ArchivePageError('Microsoft does not show the Recoverable Items folder')


class RecoverableCapture(ArchiveCapture):
    """The ledger of the tree. Per mailbox of the archive it begins with one question, where its Recoverable Items are (phase
    'tree', folder_id = the mailbox); from there on they are folders like any other. States of an item once compared: kept (the
    last backup that holds the tree has it: receipt_item_id), elsewhere (this run stored it as the archive's own), else to be
    exported, with the row of its last version in receipt_item_id until the new one is stored (receipt.row: the row it becomes)."""
    dedup = False       # nothing says that this run uses another backup's file before it ends: a clean-up of that one would delete it

    def __init__(self, archive):
        super().__init__(archive.factory, archive.fence)
        self.archive, self.main, self.on_progress = archive, archive.main, archive.on_progress
        self.context = None

    async def begun(self):
        """Whether an earlier turn began with the tree: then all of the archive itself is stored, unless an older build took a turn
        since and left something open."""
        async with self.factory() as db:
            self.context = (await db.scalar(select(Snapshot.extra_data).where(Snapshot.id == self.fence.snapshot_id)) or {}).get(KEY)
            return self.context is not None and not await db.scalar(text("""SELECT EXISTS (SELECT 1 FROM archive_folder_work f WHERE f.snapshot_id=:sid
                    AND f.capture_generation=:gen AND f.state IN ('pending','reading')) OR EXISTS (SELECT 1 FROM archive_item_work i JOIN archive_folder_work f
                    ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded'
                    AND i.state IN ('discovered','export_pending','exporting','export_busy'))"""), self.archive.params())

    async def begin(self):
        """One question for each mailbox of the archive; the backup to compare with is the newest that holds the tree. A mailbox that
        one knew, or a backup whose ledger is still there, is asked although no folder of the archive names it any more: what was
        deleted there lies in its tree."""
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'recoverable_begin')
            snap = await self.lock(db)
            self.context = (snap.extra_data or {}).get(KEY)
            if self.context is None:
                self.context = {'generation': str(uuid4()), 'since': datetime.now(timezone.utc).isoformat(), 'compared': False,
                                'prior_snapshot_id': await self._last_with_it(db)}
                # What a run writes at its end: one that something else ended says it holds the tree, but not this.
                last = await self._last_with_it(db, f" AND s.extra_data->'{KEY}'->>'mailboxes' IS NOT NULL")
                last = last and await db.scalar(select(Snapshot.extra_data).where(Snapshot.id == UUID(last))) or {}
                if last.get('archive_capture', {}).get('source', {}).get('base') == self.main:
                    self.context.update(mailboxes=last[KEY]['mailboxes'], turns=last[KEY].get('turns', {}))
                snap.extra_data = {**(snap.extra_data or {}), KEY: self.context}
            self.generation = UUID(self.context['generation'])
            known = self.context.get('mailboxes', {})
            named = (await db.scalars(text("""SELECT DISTINCT f.base_url FROM snapshots s JOIN archive_folder_work f ON f.snapshot_id=s.id
                WHERE s.resource_id=:rid AND f.phase='root' AND f.state<>'excluded' AND s.created_at > now() - interval '7 days'
                    AND (s.id=:sid OR s.status IN ('COMPLETED','PARTIAL')) AND s.extra_data->'archive_capture'->'source'->>'base'=:main ORDER BY 1"""),
                {'rid': self.fence.resource_id, 'sid': self.fence.snapshot_id, 'main': self.main})).all()
            for base in dict.fromkeys((*named, *known)):
                await self._location(db, base, known.get(base))
        await self.recover()

    async def _last_with_it(self, db, more=''):
        from shared.copy_executor import COPY_SOURCE_ELIGIBLE, COPY_SOURCE_WALK, newest_first
        found = await db.scalar(text(newest_first('s.id', COPY_SOURCE_WALK, COPY_SOURCE_ELIGIBLE
            + " AND s.extra_data->>'archive_recoverable'='true'" + more, 's.created_at DESC')),
            {'rid': self.fence.resource_id, 'tsid': self.fence.snapshot_id})
        return str(found) if found else None

    def listing_seconds(self, shares=1):
        """What is left for the listing: as long as a request that Microsoft does not answer is given (PROVIDER_5XX_GIVE_UP_S), from
        the moment the tree was begun, whatever the turns and workers since."""
        # ponytail: a folder whose list alone takes longer (900 s are about a million items) is never read to its end, and named
        # TOO_LARGE; let the next backup go on at the link where this one was cut off if one ever shows up
        return shares * _give_up_after_s() - (datetime.now(timezone.utc) - datetime.fromisoformat(self.context['since'])).total_seconds()

    def export_seconds(self):
        """As long again for the export, and what the listing did not use."""
        return self.listing_seconds(2)

    async def claim_scope(self):
        return await super().claim_scope() if self.listing_seconds() > 0 else None

    def _next_first(self):
        """The lists of folders, then the items of the folders in the order of their last turn (_turns)."""
        turn = func.jsonb_extract_path_text(cast(self.context.get('turns', {}), JSONB), func.left(Folder.scope_key, _SHORT))
        return Folder.phase == 'items', func.abs(func.coalesce(cast(turn, BigInteger), _NEVER)), Folder.phase.desc(), Folder.scope_key

    async def _location(self, db, base, root=None):
        key = (self.fence.snapshot_id, self.generation, digest(base, base, 'tree'))
        if await db.get(Folder, key) is None:
            db.add(Folder(snapshot_id=key[0], capture_generation=key[1], scope_key=key[2], phase='tree', base_url=base, folder_id=base,
                next_url=base, display_path=RECOVERABLE_PATH, state='pending', evidence={'recoverable': True, 'root': root}))
            await db.flush()
        return True

    async def remember(self, scope, root):
        """The mailbox root, for a backup that finds no folder to start from."""
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            row.evidence = {**row.evidence, 'root': root}

    async def open_recoverable(self, scope, at, folder):
        """Plan the Recoverable Items folder that ``at`` named (find_recoverable_items)."""
        async with self.factory.begin() as db:
            await self.lock(db)
            row = await self._scope(db, scope)
            home = folder_base(folder, at)
            await self._location(db, home)
            await self._plan_child(db, row, at, home, folder, path=row.display_path)
            row.evidence = {**row.evidence, 'root': folder.get('parentFolderId')}
            row.state, row.terminal_page, row.next_url, row.gap_kind = 'complete', True, None, None

    async def _plan_child(self, db, row, base, route, child, **path):
        if child.get('displayName') not in _SEARCH_FOLDERS:
            await super()._plan_child(db, row, base, route, child, **path)

    async def compare(self):
        async with self.factory.begin() as db:
            await _bounded(db, self.fence.snapshot_id, 'recoverable_compare')
            snap = await self.lock(db)
            await db.execute(text(_LINEAR))
            await _compare(db, self.params(prior=self.context['prior_snapshot_id'], own=self.archive.generation))
            self.context = {**self.context, 'compared': True}
            snap.extra_data = {**snap.extra_data, KEY: self.context}

    async def commit_rows(self, rows):
        stored = []
        async with self.factory.begin() as db:
            await self.lock(db)
            for row in rows:
                for o in (observations := await self._observed(db, row)):
                    o.state, o.receipt_item_id = 'stored', None
                    o.receipt = {'kind': 'export', 'hash': row['content_hash'], 'row': {
                        'tenant_id': str(row['tenant_id']), 'backend_id': str(row['backend_id']), 'backup_version': 1,
                        **{k: row.get(k) for k in ('name', 'content_size', 'blob_path', 'encryption_key_id')},
                        # Marked as the primary mailbox's are: a restore puts them into a folder one can see.
                        'metadata': {**row['metadata'], 'source_mailbox': 'recoverable'}}}
                if observations:
                    stored.append({'external_id': row['external_id'], 'bytes': row['content_size']})
        return stored


# The tree as backup :prior holds it.
_KEY_OF = "COALESCE({0}.metadata->>'changeKey', {0}.metadata->>'change_key')"
_HELD = f"""held AS MATERIALIZED (SELECT p.id, p.external_id, p.parent_external_id, p.folder_path, p.content_hash,
        {_KEY_OF.format('p')} AS change_key
    FROM snapshot_items_effective(CAST(:prior AS uuid)) p WHERE {of_recoverable_items('p')}
      AND p.blob_path IS NOT NULL AND p.content_hash IS NOT NULL AND NOT COALESCE(p.is_deleted, false)),
    own AS MATERIALIZED (SELECT DISTINCT external_id FROM archive_item_work
        WHERE snapshot_id=:sid AND capture_generation=:own AND state IN ('stored','copy_pending')),
    seen AS MATERIALIZED (SELECT i.scope_key, i.scope_generation, i.external_id, i.change_key FROM archive_item_work i JOIN archive_folder_work f
          ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
        WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded')"""
_COMPARE = f"""WITH {_HELD}
    UPDATE archive_item_work i SET receipt_item_id=n.id, receipt=json_build_object('hash', n.content_hash),
        state=CASE WHEN n.elsewhere THEN 'elsewhere' WHEN i.state='failed' THEN 'failed'
            WHEN n.change_key=n.held_key AND n.change_key ~ '[^[:space:]]' THEN 'kept' ELSE 'export_pending' END
    FROM (SELECT s.*, h.id, h.content_hash, h.change_key AS held_key, o.external_id IS NOT NULL AS elsewhere
          FROM seen s LEFT JOIN held h ON h.external_id=s.external_id LEFT JOIN own o ON o.external_id=s.external_id) n
    WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state IN ('discovered','failed')
      AND i.scope_key=n.scope_key AND i.scope_generation=n.scope_generation AND i.external_id=n.external_id"""
# What that backup holds and this run did not meet: gone when its folder, or the whole tree, was read to the end; else kept.
_KEEP = f"""WITH {_HELD},
    folders AS MATERIALIZED (SELECT phase, folder_id, state='complete' AND evidence->>'basis' IS DISTINCT FROM 'lives_in_main' AS read
        FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen AND phase IN ('tree','items','children') AND state<>'excluded')
    INSERT INTO archive_item_work (snapshot_id, capture_generation, scope_key, scope_generation, external_id, location, folder_id, change_key,
        display_path, page_ordinal, state, receipt_item_id, receipt)
    SELECT :sid, :gen, 'not read', 1, h.external_id, '', COALESCE(h.parent_external_id, ''), h.change_key, COALESCE(h.folder_path, ''), 0,
        'kept', h.id, json_build_object('hash', h.content_hash)
    FROM held h WHERE EXISTS (SELECT 1 FROM folders WHERE NOT read)
      AND NOT EXISTS (SELECT 1 FROM folders f WHERE f.read AND f.phase='items' AND f.folder_id=h.parent_external_id)
      AND NOT EXISTS (SELECT 1 FROM seen s WHERE s.external_id=h.external_id)
      AND NOT EXISTS (SELECT 1 FROM own o WHERE o.external_id=h.external_id)
    ON CONFLICT DO NOTHING"""


# For every statement here: this run's rows are unknown to the statistics, and a nested loop would read one inventory per item of
# the other. Hence no row of snapshot_items is looked up without its snapshot either: that would read the whole table.
_LINEAR = 'SET LOCAL enable_nestloop = off'


async def _compare(db, p):
    await db.execute(text(_COMPARE), p)
    await db.execute(text(_KEEP), p)


_ITEM = "'ARCHIVE_ITEM'"
_PARENT = "COALESCE({0}.parent_external_id, split_part({0}.external_id, '::', 1))"
_GONE = "(i.state='failed' AND COALESCE(i.receipt->'error'->>'code','') ~* 'ItemNotFound')"
# What this backup shows of the tree: rows of an earlier backup (kept, or not replaced yet) and those this run stored (fresh).
_WANTED = f"""wanted AS MATERIALIZED (SELECT DISTINCT i.external_id, i.receipt_item_id AS id, i.change_key, i.receipt->>'hash' AS hash,
        i.state='stored' AS fresh FROM archive_item_work i
    WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state<>'elsewhere' AND (i.state='stored' OR i.receipt_item_id IS NOT NULL)
        AND NOT {_GONE})"""
# Of these, the ones the base of an overlay holds already.
_THERE = f"""there AS MATERIALIZED (SELECT b.external_id FROM wanted w JOIN snapshot_items b ON b.snapshot_id=CAST(:base AS uuid) AND b.item_type={_ITEM}
        AND b.external_id=w.external_id WHERE NOT w.fresh AND {of_recoverable_items('b')} AND b.content_hash=w.hash AND {_KEY_OF.format('b')}=w.change_key)"""


def _copied(source):
    """INSERT the rows ``src`` of ``source`` as rows of this snapshot."""
    columns = [c.name for c in SnapshotItem.__table__.columns]
    values = ['gen_random_uuid()' if c == 'id' else ':sid' if c == 'snapshot_id' else 'src.' + c for c in columns]
    return (f"INSERT INTO snapshot_items ({','.join(columns)}) SELECT {','.join(values)} FROM {source} "
            'ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING')


# The exported items of runs as rows of their backups; what is no part of a receipt is a column of the ledger.
_STORE = f"""INSERT INTO snapshot_items SELECT r.* FROM (
        SELECT DISTINCT ON (i.snapshot_id, i.external_id) (i.receipt->'row')::jsonb || jsonb_build_object('id', gen_random_uuid(),
            'snapshot_id', i.snapshot_id, 'item_type', {_ITEM}, 'external_id', i.external_id, 'parent_external_id', i.folder_id,
            'folder_path', i.display_path, 'content_hash', i.receipt->>'hash', 'content_checksum', i.receipt->>'hash', 'is_deleted', false,
            'created_at', now() AT TIME ZONE 'UTC') AS made
        FROM archive_item_work i WHERE i.snapshot_id=ANY(CAST(:sids AS uuid[])) AND i.state='stored' AND i.receipt->'row' IS NOT NULL
        ORDER BY i.snapshot_id, i.external_id, i.scope_key) w
    CROSS JOIN LATERAL jsonb_populate_record(CAST(NULL AS snapshot_items), w.made) r ON CONFLICT (snapshot_id,external_id,item_type) DO NOTHING"""


async def store_exported(db, snapshot_ids):
    """For whoever deletes runs that did not end: their exported items as rows, by which their files are found and deleted."""
    if snapshot_ids and (await db.execute(text(f'WITH made AS ({_STORE} RETURNING 1) SELECT 1 FROM made LIMIT 1'), {'sids': list(snapshot_ids)})).first():
        await db.commit()


async def _become_overlay(db, p, root):
    """A pointer shows the tree of the backup it points at. With a tree of its own this backup is an overlay: of the same rows,
    without that one's tree."""
    base = await db.scalar(text('SELECT overlay_base_id FROM snapshots WHERE id=:root FOR SHARE'), {'root': root})
    await db.execute(text('SELECT 1 FROM snapshots WHERE id=:base FOR KEY SHARE'), {'base': base or root})
    await db.execute(text('UPDATE snapshots SET reuse_of_snapshot_id=NULL, reuse_chain_root_id=NULL, overlay_base_id=:base WHERE id=:sid'),
                     {**p, 'base': base or root})
    if base:
        q = {'sid': p['sid'], 'root': root}
        await db.execute(text(_copied(f"""snapshot_items src WHERE src.snapshot_id=:root AND src.item_type IN ({_ITEM},'ARCHIVE_ATTACHMENT')
            AND NOT EXISTS (SELECT 1 FROM snapshot_items m WHERE m.snapshot_id=:root AND {of_recoverable_items('m')}
                AND m.external_id=CASE src.item_type WHEN {_ITEM} THEN src.external_id ELSE {_PARENT.format('src')} END)""")), q)
        await db.execute(text("""INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id)
            SELECT :sid, item_type, external_id FROM snapshot_overlay_removals WHERE snapshot_id=:root ON CONFLICT DO NOTHING"""), q)
    return base or root


async def _become_whole(db, p, base, copied):
    """Rows its base lacks are copied by every changed backup until one is a base with them. This one becomes it, and takes over the
    rows it had from its base, by the rules of ArchiveCapture._overlay for the archive's own changes, or when at the pace of the last
    two backups the copies would be more rows than that before the base is too old."""
    from shared.retention_cleanup import _copy_base_rows
    items, age_s, pace_s = (await db.execute(text("""SELECT COALESCE(b.item_count, 0), EXTRACT(EPOCH FROM s.created_at - b.created_at),
        EXTRACT(EPOCH FROM s.created_at - t.created_at) FROM snapshots s JOIN snapshots b ON b.id=:base JOIN snapshots t ON t.id=:prior
        WHERE s.id=:sid"""), {'sid': p['sid'], 'base': base, 'prior': UUID(p['prior'])})).one()
    limit_s = knob('ARCHIVE_OVERLAY_MAX_AGE_DAYS', 7.0) * 86400
    if copied > knob('ARCHIVE_OVERLAY_MAX_RATIO', 0.25) * items or age_s > limit_s or copied * limit_s > items * pace_s:
        await _copy_base_rows(db, p['sid'], base)
        await db.execute(text('UPDATE snapshots SET overlay_base_id=NULL WHERE id=:sid'), {'sid': p['sid']})
        await db.execute(text('DELETE FROM snapshot_overlay_removals WHERE snapshot_id=:sid'), {'sid': p['sid']})


async def _show(db, p, lasting):
    """Make the snapshot show exactly what this run knows of the tree: (rows it stored, their bytes, rows it should show).
    ``prior``: the backup the kept rows are of. ``lasting``: the next backup will build on this one."""
    expected = await db.scalar(text(f'WITH {_WANTED} SELECT count(DISTINCT external_id) FROM wanted'), p)
    shape = (await db.execute(text('SELECT reuse_chain_root_id AS root, overlay_base_id AS base FROM snapshots WHERE id=:sid'), p)).one()
    base = shape.base
    if shape.root is not None:
        if not await db.scalar(text(f"""WITH {_WANTED}, shown AS MATERIALIZED (SELECT v.external_id, {_KEY_OF.format('v')} AS change_key, v.content_hash AS hash
                    FROM snapshot_items_effective(CAST(:sid AS uuid)) v WHERE {of_recoverable_items('v')}),
                same AS (SELECT external_id, change_key, hash FROM wanted WHERE NOT fresh)
                SELECT EXISTS (SELECT 1 FROM wanted WHERE fresh) OR EXISTS (SELECT * FROM same EXCEPT SELECT * FROM shown)
                    OR EXISTS (SELECT * FROM shown EXCEPT SELECT * FROM same)"""), p):
            return 0, 0, expected
        base = await _become_overlay(db, p, shape.root)
    if base is not None:
        q = {**p, 'base': base}
        await db.execute(text(f"""WITH {_WANTED}, {_THERE}, hidden AS MATERIALIZED (SELECT b.external_id FROM snapshot_items b
                WHERE b.snapshot_id=:base AND {of_recoverable_items('b')} AND NOT EXISTS (SELECT 1 FROM there t WHERE t.external_id=b.external_id))
            INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id)
            SELECT CAST(:sid AS uuid), {_ITEM}, external_id FROM hidden UNION ALL SELECT CAST(:sid AS uuid), a.item_type, a.external_id FROM snapshot_items a
                JOIN hidden h ON h.external_id={_PARENT.format('a')} WHERE a.snapshot_id=:base AND a.item_type='ARCHIVE_ATTACHMENT'
            ON CONFLICT DO NOTHING"""), q)
        await db.execute(text(f"""WITH {_WANTED}, {_THERE} DELETE FROM snapshot_overlay_removals r USING (
                SELECT {_ITEM} AS item_type, external_id FROM there UNION ALL SELECT a.item_type, a.external_id FROM snapshot_items a
                JOIN there t ON t.external_id={_PARENT.format('a')} WHERE a.snapshot_id=:base AND a.item_type='ARCHIVE_ATTACHMENT') s
            WHERE r.snapshot_id=:sid AND r.item_type=s.item_type AND r.external_id=s.external_id"""), q)
    # The rest is copied from the snapshots that hold its rows, locked as by every copy: retention cannot take their content away.
    homes = list((await db.scalars(text("""SELECT s.id FROM snapshots s WHERE s.status IN ('COMPLETED','PARTIAL') AND s.id IN (
        SELECT unnest(ARRAY[t.id, t.reuse_chain_root_id, t.overlay_base_id, r.overlay_base_id]) FROM snapshots t
        LEFT JOIN snapshots r ON r.id=t.reuse_chain_root_id WHERE t.id=CAST(:prior AS uuid)) FOR SHARE"""), p)).all())
    if homes:
        q = {**p, 'base': base, 'homes': homes}
        missing = f"""(WITH {_WANTED}, {_THERE} SELECT o.id, o.external_id, o.snapshot_id FROM wanted w
            JOIN snapshot_items o ON o.id=w.id AND o.snapshot_id=ANY(:homes) AND o.item_type={_ITEM}
            WHERE NOT w.fresh AND NOT EXISTS (SELECT 1 FROM there t WHERE t.external_id=w.external_id)) w"""
        await db.execute(text(_copied(f"{missing} JOIN snapshot_items src ON src.snapshot_id=w.snapshot_id AND src.snapshot_id=ANY(:homes)"
                                      " AND src.item_type='ARCHIVE_ATTACHMENT' AND src.parent_external_id=w.external_id")), q)
        copied = (await db.execute(text(_copied(f'{missing} JOIN snapshot_items src ON src.id=w.id AND src.snapshot_id=ANY(:homes)')), q)).rowcount
        if base is not None and copied and lasting:
            await _become_whole(db, p, base, copied)
    stored = (await db.execute(text(f'WITH made AS ({_STORE} RETURNING content_size) SELECT count(*), COALESCE(sum(content_size), 0) FROM made'),
                               {'sids': [p['sid']]})).one()
    return int(stored[0]), int(stored[1]), expected


# context['turns'], while one backup does not get through the tree: the start of a folder's scope_key -> when its items were last asked
# for; 0: the end of the time cut its list off, and it is first in the next backup; below 0: it was first and cut off again.
_SHORT, _NEVER = 16, 1


def _open(row):
    return row.state in ('pending', 'reading')


def _cut(row):
    return row.state == 'unresolved' and ((row.evidence or {}).get('error') or {}).get('type') == ShareUsedUp.__name__


def _too_large(row, turns):
    turn = turns.get(row.scope_key[:_SHORT], _NEVER)
    return turn < 0 and _open(row) or turn <= 0 and _cut(row) and row.page_ordinal > 0      # without a page Microsoft did not answer


async def _turns(db, p, turns):
    """For the next backup; {}: every folder of the tree had its turn in this one."""
    folders = (await db.scalars(select(Folder).where(Folder.snapshot_id == p['sid'], Folder.capture_generation == p['gen'],
        Folder.phase.in_(('tree', 'items', 'children')), Folder.state != 'excluded'))).all()
    unknown = {key: turns[key] for key in turns if any(row.phase != 'items' and row.state != 'complete' for row in folders)}
    folders = [row for row in folders if row.phase == 'items']
    if not unknown and not any(_open(row) or _cut(row) for row in folders):
        return {}
    now, new = int(datetime.now(timezone.utc).timestamp() * 1000), {}
    for row in folders:
        key = row.scope_key[:_SHORT]
        if not _open(row):
            new[key] = -now if _too_large(row, turns) else 0 if _cut(row) and turns.get(key, _NEVER) > 0 else now
        elif key in turns:
            new[key] = turns[key]
    return {**unknown, **new}


def _why(row, turns):
    """The note for a folder that was not read to the end; None: it changed while it was read, which Recoverable Items do."""
    error = (row.evidence or {}).get('error') or {}
    if _open(row) or _cut(row):
        return TOO_LARGE if _too_large(row, turns) else LEFT
    if row.phase == 'tree':
        return NOT_SHOWN if _lasting(error.get('status')) or error.get('type') == 'ArchivePageError' else LEFT
    if row.gap_kind == 'count_changed_during_repair':
        return None
    return REFUSED if _lasting(error.get('status')) or row.terminal_page else LEFT


async def _notes(db, p, turns):
    """{kind: {count (folders), missing (items known but not stored), reason, status, code, paths (3)}}, as ArchiveCapture.provider_gaps."""
    said = {}

    def add(kind, path, missing=0, status=None, code=None):
        note = said.setdefault(kind, {'folders': Counter(), 'status': Counter(), 'code': Counter()})
        note['folders'][path] += missing
        note['status'][status] += 1
        note['code'][code] += 1
    for row in await db.scalars(select(Folder).where(Folder.snapshot_id == p['sid'], Folder.capture_generation == p['gen'],
            Folder.phase.in_(('tree', 'items', 'children')), Folder.state != 'excluded',
            or_(Folder.state != 'complete', Folder.evidence['basis'].as_string() == 'lives_in_main')).order_by(Folder.display_path)):
        error = row.evidence.get('error') or {}
        if kind := _why(row, turns):
            add(kind, row.display_path, max(0, (row.declared_count or 0) - row.observed_count) if row.phase == 'items' else 0, error.get('status'), error.get('code'))
    for path, code, failed, count in await db.execute(text(f"""SELECT i.display_path, i.receipt->'error'->>'code' AS code, i.state='failed' AS failed,
                count(DISTINCT i.external_id) FROM archive_item_work i LEFT JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id
                AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
            WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND (f.state<>'excluded' OR i.scope_key='not read')
                AND NOT {_GONE} AND (i.state NOT IN ('kept','stored','elsewhere') OR i.state='kept' AND i.receipt_item_id IS NULL)
            GROUP BY 1,2,3 ORDER BY 1,2"""), p):
        add(REFUSED if failed and code else LEFT, path, count, code=code)      # one Exchange is too busy for is not failed (item_errors)
    return {kind: {'count': len(note['folders']), 'missing': sum(note['folders'].values()), 'reason': _REASON[kind],
                   'status': note['status'].most_common(1)[0][0], 'code': next((c for c, _ in note['code'].most_common() if c), None),
                   'paths': list(note['folders'])[:3]} for kind, note in said.items()}


async def publish(db, snapshot):
    """In the transaction that ends the run, after the archive's own gate (archive_final_gate): the tree enters the backup. Returns
    what changes of the run's numbers; {}: this run did not read it."""
    context = (snapshot.extra_data or {}).get(KEY)
    if not context:
        return {}
    p = {'sid': snapshot.id, 'gen': UUID(context['generation']), 'prior': context['prior_snapshot_id']}
    whole, stored, turns, own_notes = False, (0, 0, 0), context.get('turns', {}), snapshot.extra_data.get('archive_provider_gaps')
    # The next backup is compared with the one that has the most of the archive's own items (ArchiveCapture.baseline).
    numbers = snapshot.delta_tokens_json
    lasting = numbers['files_succeeded'] - numbers.get('items_left_out', 0) >= (snapshot.extra_data['archive_capture'].get('baseline_count') or 0)
    await db.execute(text(_LINEAR))
    try:
        async with db.begin_nested():
            if not context.get('compared'):
                await _compare(db, {**p, 'own': UUID(snapshot.extra_data['archive_capture']['generation'])})
            stored, notes, after, whole = await _show(db, p, lasting), await _notes(db, p, turns), await _turns(db, p, turns), True
    except Exception as exc:        # ours; the archive itself is published without it, and the next backup reads it again
        logger.warning('[ARCHIVE] recoverable_items_not_published snapshot_id=%s error=%s: %s', snapshot.id, type(exc).__name__, exc)
        stored, notes, after = (0, 0, 0), {}, turns
    held, size = (await db.execute(text(f"""SELECT count(*) FILTER (WHERE {of_recoverable_items('v')}), COALESCE(sum(v.content_size), 0)
        FROM snapshot_items_effective(CAST(:sid AS uuid)) v"""), p)).one()
    await db.execute(text('SET LOCAL enable_nestloop = on'))
    if not whole or held < stored[2]:       # a backup its rows were to come from is gone: read again
        note = notes.setdefault(LEFT, {'count': 1, 'missing': 0, 'reason': _REASON[LEFT], 'status': None, 'code': None, 'paths': [RECOVERABLE_PATH]})
        note['missing'] += max(0, stored[2] - held)
    pointer = await db.scalar(text('SELECT reuse_of_snapshot_id IS NOT NULL FROM snapshots WHERE id=:sid'), p)
    extra = {k: v for k, v in snapshot.extra_data.items() if pointer or k not in ('archive_reused_prior', 'archive_reused_partial_prior')}
    if notes:
        extra['archive_provider_gaps'] = {**(extra.get('archive_provider_gaps') or {}), **notes}
    if whole or held:
        extra['archive_recoverable'] = True     # the next run compares the tree with this one
    if held:        # older builds count the tree as the archive's own, and heed this mark only without the others they know
        extra['chat_carry_forward_failed'] = True
        for mark in ('archive_read_where_listed', 'archive_items_named_elsewhere'):
            extra.pop(mark, None)
    extra[KEY] = {**context, 'turns': after, 'mailboxes': dict((await db.execute(text("""SELECT base_url, evidence->>'root' FROM archive_folder_work
        WHERE snapshot_id=:sid AND capture_generation=:gen AND phase='tree' AND state<>'excluded'"""), p)).all())}
    if notes.keys() & {LEFT, TOO_LARGE} and not snapshot.delta_tokens_json['files_failed']:
        extra['archive_recoverable_open'] = True        # PARTIAL, but complete as far as the archive itself is concerned:
        extra['failure_reason'] = extra['degraded_reason'] = _OPEN.format(' except for what this backup names' if own_notes else '',
                                                                          _NEVER_FITS if TOO_LARGE in notes else _GOES_ON)
        # so is its stamp. 2 counts in a COMPLETED backup only, 1 in both (snapshot_reuse.valid_stamp_sql).
        await db.execute(text('UPDATE snapshots SET inventory_stamp=1 WHERE id=:sid AND inventory_stamp=2'), p)
    snapshot.extra_data = extra
    snapshot.delta_tokens_json = {**(snapshot.delta_tokens_json or {}), 'items_recoverable': int(held), 'recoverable_exported': stored[0]}
    logger.info('[ARCHIVE] recoverable_items snapshot_id=%s held=%d stored=%d notes=%s', snapshot.id, held, stored[0],
                {kind: (note['count'], note['missing']) for kind, note in notes.items()})
    return {'items_recoverable': int(held), 'bytes_total': int(size), 'recoverable_exported': stored[0], 'recoverable_bytes': stored[1]}
