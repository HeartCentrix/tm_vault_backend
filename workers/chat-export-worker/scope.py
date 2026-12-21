"""Resolve job payload -> (messages, attachment_map, hosted_map, layout).

SnapshotItem.resource_id does not exist -- JOIN Snapshot to filter by resource.

Chat message bodies were relocated to ``chat_thread_messages`` in the 2026-05-13
Level 2 refactor. snapshot_items now carries thin pointer rows; we hydrate
each row's ``extra_data['raw']`` from ``chat_thread_messages.metadata_raw``
before handing the list to the renderer.
"""
from dataclasses import dataclass
from types import SimpleNamespace
from uuid import UUID
from copy import deepcopy
import logging
import mimetypes
from sqlalchemy import select, text, tuple_
from sqlalchemy.orm import aliased
from shared.models import SnapshotItem, Snapshot, Resource, SnapshotChatInventory
from shared.chat_catalogue import materialize_chat_items, ChatCatalogueIntegrityError
from shared.chat_catalogue_identity import qualified_chat_item_key, source_unavailable_note
from shared.chat_presentation import (chat_message_statement, captured_chat_path,
    item_chat_id, filter_legacy_children)

log = logging.getLogger("chat-export.scope")


@dataclass
class ResolvedScope:
    layout: str
    thread_path: str
    messages: list
    attachment_map: dict
    hosted_map: dict
    catalogue_snapshot_ids: tuple = ()


async def _verify_attachment_links(sess, inventory_id, parents, children):
    """Verify each selected snapshot before de-duplicating identical inventories."""
    from shared.models import ChatInventoryItem, ChatItemVersion

    selected = {(row.snapshot_id, row.external_id): row.chat_version_id for row in parents}
    actual = {(row.snapshot_id, row.parent_external_id, row.external_id): row.chat_version_id
              for row in children}
    manifests = {}
    # Read just the expected child keys from each selected inventory member.
    keys = list({key for _, key in selected})
    for start in range(0, len(keys), 500):
        rows = await sess.execute(select(
            ChatInventoryItem.logical_key, ChatItemVersion.id, ChatItemVersion.chat_id,
            ChatItemVersion.graph_id, ChatItemVersion.payload["chat_catalogue_expected_children"],
        ).join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id).where(
            ChatInventoryItem.inventory_id == inventory_id,
            ChatInventoryItem.logical_key.in_(keys[start:start + 500])))
        for key, version, chat, parent, manifest in rows:
            if not isinstance(manifest, dict) or not manifest.get("complete"):
                raise ChatCatalogueIntegrityError("missing attachment inventory manifest")
            manifests[key] = version, {qualified_chat_item_key(chat, item["item_type"], item["graph_id"], parent)
                                       for item in manifest["items"]}

    expected = set()
    for (sid, key), version in selected.items():
        if key not in manifests or manifests[key][0] != version:
            raise ChatCatalogueIntegrityError("message version differs from selected inventory")
        expected.update((sid, key, child) for child in manifests[key][1])
    if expected != set(actual) or len(actual) != len(children):
        raise ChatCatalogueIntegrityError("attachment links differ from selected inventory")
    keys = list({key for _, _, key in expected})
    versions = {}
    for start in range(0, len(keys), 500):
        rows = await sess.execute(select(ChatInventoryItem.logical_key, ChatInventoryItem.version_id).where(
            ChatInventoryItem.inventory_id == inventory_id,
            ChatInventoryItem.logical_key.in_(keys[start:start + 500])))
        versions.update(rows.all())
    if any(versions.get(key) != version for (_, _, key), version in actual.items()):
        raise ChatCatalogueIntegrityError("attachment version differs from selected inventory")


async def _catalogue_scope(sess, msgs, *, layout, effective, catalogue_ids):
    if any(m.snapshot_id not in catalogue_ids for m in msgs):
        raise ValueError("AMBIGUOUS_CAPTURE_VERSIONS")
    selected_chats = {(m.extra_data or {}).get("chat_id") for m in msgs}
    wanted = {(m.snapshot_id, (m.extra_data or {}).get("chat_id")) for m in msgs}
    inventory_rows = (await sess.execute(select(SnapshotChatInventory.snapshot_id, SnapshotChatInventory.chat_id,
        SnapshotChatInventory.inventory_id).where(SnapshotChatInventory.snapshot_id.in_(catalogue_ids),
            SnapshotChatInventory.chat_id.in_(selected_chats)))).all()
    if None in selected_chats or {(sid, cid) for sid, cid, _ in inventory_rows} != wanted:
        raise ChatCatalogueIntegrityError("selected message has no published captured inventory")
    inventories = {}
    for _, chat_id, inventory_id in inventory_rows:
        inventories.setdefault(chat_id, set()).add(inventory_id)
    if any(len(versions) > 1 for versions in inventories.values()):
        raise ValueError("AMBIGUOUS_CAPTURE_VERSIONS")
    physical = {(m.snapshot_id, m.external_id) for m in msgs}
    hydrated = []
    for start in range(0, len(msgs), 500):
        hydrated.extend(await materialize_chat_items(sess, msgs[start:start + 500]))
    if len({m.extra_data.get("chatId") for m in hydrated}) > 1:
        raise ValueError("MULTI_THREAD_NOT_SUPPORTED_YET")
    # Identical inventories selected through multiple snapshots need one copy.
    by_version = {}
    for item in hydrated:
        by_version.setdefault(item.chat_version_id, item)
    hydrated = list(by_version.values())
    children = []
    pairs = sorted(physical, key=lambda p: (str(p[0]), p[1]))
    from shared.snapshot_reuse import chat_rows
    SI, _ = await chat_rows(sess, catalogue_ids)   # an overlay's inherited children are its base's rows
    for start in range(0, len(pairs), 500):
        batch = list((await sess.scalars(select(SI).where(
            SI.item_type.in_(["CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"]),
            tuple_(SI.snapshot_id, SI.parent_external_id).in_(pairs[start:start + 500]))
            .execution_options(populate_existing=True))).all())
        children.extend(batch)
    await _verify_attachment_links(sess, inventory_rows[0].inventory_id, msgs, children)
    hydrated_children = []
    for start in range(0, len(children), 500):
        hydrated_children.extend(await materialize_chat_items(sess, children[start:start + 500]))
    att_map, hosted_map, seen = {}, {}, set()
    for item in hydrated_children:
        if item.chat_version_id in seen:
            continue
        seen.add(item.chat_version_id)
        meta = item.extra_data or {}
        metadata_bytes = None
        unavailable = source_unavailable_note(meta)
        if unavailable is not None:
            metadata_bytes = unavailable.encode()
        elif not meta.get("resolved"):
            content_type = meta.get("content_type") or ""
            pointer = content_type in {"messageReference", "forwardedMessageReference", "meetingReference"}
            card = content_type.startswith("application/vnd.microsoft.card.")
            if item.item_type == "CHAT_HOSTED_CONTENT" or (
                    not (pointer or card) and (meta.get("content_url") or content_type in {"reference", "fileAttachment"})):
                raise ChatCatalogueIntegrityError("required captured attachment bytes are missing")
            import json
            metadata_bytes = json.dumps({"captured_attachment_metadata": meta}, sort_keys=True,
                ensure_ascii=False, separators=(",", ":")).encode()
        descriptor = {"name": item.name or item.external_id, "blob_path": item.blob_path,
            "content_type": meta.get("content_type"), "size": item.content_size or 0,
            "inline_b64": meta.get("inline_b64"), "backend_id": str(item.backend_id),
            "container": meta.get("container"), "encryption_key_id": item.encryption_key_id,
            "sha256": meta.get("sha256"), "object_id": meta.get("object_id"),
            "tenant_id": str(item.tenant_id), "source_resource_id": meta.get("source_resource_id"),
            "snapshot_id": str(item.snapshot_id), "item_id": str(item.id),
            "catalogue": True}
        if metadata_bytes is not None:
            import base64
            import hashlib
            descriptor.update(name=descriptor["name"] + (".UNAVAILABLE.txt" if unavailable else ".metadata.json"),
                blob_path=None, inline_b64=base64.b64encode(metadata_bytes).decode(),
                content_type="text/plain" if unavailable else "application/json",
                sha256=hashlib.sha256(metadata_bytes).hexdigest(), size=len(metadata_bytes), unavailable=unavailable)
        if item.item_type == "CHAT_ATTACHMENT":
            att_map.setdefault(item.parent_external_id, []).append(descriptor)
        else:
            descriptor.update(hc_id=item.external_id,
                archive_key=qualified_chat_item_key(meta.get("chat_id") or hydrated[0].extra_data["chatId"],
                    "CHAT_HOSTED_CONTENT", item.external_id, item.parent_external_id),
                ext=".UNAVAILABLE.txt" if unavailable else
                    mimetypes.guess_extension(meta.get("content_type") or "application/octet-stream") or ".bin")
            hosted_map.setdefault(item.parent_external_id, []).append(descriptor)
    return ResolvedScope(layout, effective, hydrated, att_map, hosted_map,
        tuple(sorted(catalogue_ids, key=str)))


async def resolve(sess, *, resource_id, snapshot_ids, thread_path: str | None,
                  item_ids: list[str], chat_id: str | None = None) -> ResolvedScope:
    if (thread_path or chat_id) and item_ids:
        raise ValueError("INVALID_SELECTION")
    if not thread_path and not chat_id and not item_ids:
        raise ValueError("SCOPE_EMPTY")
    # A backup whose every chat was unchanged points at the full backup it reuses.
    from shared.snapshot_reuse import chat_rows, resolve_snapshot_ids
    snapshot_ids = [str(i) for i in await resolve_snapshot_ids(sess, snapshot_ids or [])]
    # Overlay snapshots: inherited chats' rows are the base's, read labelled with the requested id.
    SI, in_scope = await chat_rows(sess, snapshot_ids) if snapshot_ids else (SnapshotItem, None)

    Sn = aliased(Snapshot)
    CHAT_TYPES = ["TEAMS_CHAT_MESSAGE", "TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY"]

    # Accept parent ENTRA_USER or child USER_CHATS id interchangeably.
    child_ids = [
        r[0] for r in (await sess.execute(
            select(Resource.id).where(Resource.parent_resource_id == resource_id)
        ))
    ]
    resource_ids = [resource_id, *child_ids]

    if chat_id:
        q = await chat_message_statement(sess, snapshot_ids=snapshot_ids, chat_id=chat_id,
            thread_path=thread_path, resource_ids=resource_ids)
        msgs = list((await sess.execute(q.order_by(q.selected_columns.created_at.asc()))).scalars())
        layout = "single_thread"
        effective = await captured_chat_path(sess, snapshot_ids[0], chat_id)
    elif thread_path:
        q = (select(SI)
             .join(Sn, Sn.id == SI.snapshot_id)
             .where(Sn.resource_id.in_(resource_ids))
             .where(SI.snapshot_id.in_(snapshot_ids))
             .where(SI.item_type.in_(CHAT_TYPES))
             .where(SI.folder_path == thread_path)
             .order_by(SI.created_at.asc())
             .execution_options(populate_existing=True))
        msgs = list((await sess.execute(q)).scalars())
        layout = "single_thread"
        effective = thread_path
    else:
        q = (select(SI)
             .join(Sn, Sn.id == SI.snapshot_id)
             .where(Sn.resource_id.in_(resource_ids))
             # The overlay alias's columns are untyped: bind ids as UUIDs there.
             .where(SI.id.in_(item_ids if SI is SnapshotItem else [UUID(str(i)) for i in item_ids]))
             .order_by(SI.created_at.asc())
             .execution_options(populate_existing=True))
        if in_scope is not None:
            q = q.where(in_scope)
        msgs = list((await sess.execute(q)).scalars())
        paths = {m.folder_path for m in msgs}
        if not paths:
            raise ValueError("SCOPE_EMPTY")
        effective = next(iter(paths))
        layout = "per_message"

    selected_chats = {item_chat_id(item) for item in msgs}
    if len(selected_chats) > 1:
        raise ValueError("AMBIGUOUS_CHAT_PATH" if thread_path else "MULTI_THREAD_NOT_SUPPORTED_YET")
    if msgs:
        formats = (await sess.execute(select(Snapshot.id, Snapshot.extra_data)
            .where(Snapshot.id.in_({m.snapshot_id for m in msgs})))).all()
        catalogue_ids = {sid for sid, metadata in formats
            if isinstance(metadata, dict) and metadata.get("chat_inventory_format") == 1}
        if catalogue_ids:
            return await _catalogue_scope(sess, msgs, layout=layout, effective=effective,
                catalogue_ids=catalogue_ids)

    # Hydration must never dirty captured ORM rows in the export transaction.
    msgs = [SimpleNamespace(**{attr.key: deepcopy(getattr(item, attr.key, None))
        for attr in SnapshotItem.__mapper__.column_attrs}) for item in msgs]

    # Hydrate each message's raw payload from chat_thread_messages. The
    # renderer expects ``extra_data['raw']`` to carry the full Graph
    # message dict (body, from, attachments, mentions, reactions, etc.).
    # Without this step every exported message would render as "(empty)".
    if msgs:
        ext_ids_raw = [m.external_id for m in msgs if m.external_id]
        if ext_ids_raw:
            hydrate_rows = (await sess.execute(
                text(
                    "SELECT ct.tenant_id, ct.chat_id, "
                    "       ctm.message_external_id, ctm.metadata_raw "
                    "  FROM chat_thread_messages ctm "
                    "  JOIN chat_threads ct ON ct.id = ctm.chat_thread_id "
                    " WHERE ctm.message_external_id = ANY(:ext_ids) "
                    "   AND ct.archived_at IS NULL "
                    "   AND ctm.archived_at IS NULL"
                ),
                {"ext_ids": ext_ids_raw},
            )).all()
            # Key by (tenant_id, chat_id, message_external_id) — message_external_id
            # alone collides across tenants in theory, and we already have the
            # other identifiers on each SnapshotItem.
            raw_by_key: dict = {}
            for hr in hydrate_rows:
                raw_by_key[(str(hr.tenant_id), hr.chat_id, hr.message_external_id)] = hr.metadata_raw
            _hydrate_missing = 0
            _hydrate_total = 0
            _gap_tenant_id: str | None = None
            _gap_chat_id: str | None = None
            for m in msgs:
                _hydrate_total += 1
                raw = raw_by_key.get(
                    (str(m.tenant_id), item_chat_id(m), m.external_id)
                )
                if raw is None:
                    _hydrate_missing += 1
                    if _gap_tenant_id is None and getattr(m, "tenant_id", None):
                        _gap_tenant_id = str(m.tenant_id)
                    if _gap_chat_id is None and m.parent_external_id:
                        _gap_chat_id = m.parent_external_id
                    continue
                ed = dict(m.extra_data or {})
                ed["raw"] = raw if isinstance(raw, dict) else {}
                # SQLAlchemy lets us mutate the JSON column even on a
                # detached row; the renderer reads it as a plain dict.
                m.extra_data = ed

            # P6: integrity-gap alert from the export hot path. If >20% of
            # pointer rows in this export scope have no backing
            # chat_thread_messages row, the export will render placeholder
            # bodies — fire an INTEGRITY_GAP audit so ops can re-drain.
            if _hydrate_total >= 5 and _hydrate_missing > 0:
                _miss_pct = (_hydrate_missing / float(_hydrate_total)) * 100.0
                if _miss_pct >= 20.0:
                    try:
                        import os as _os
                        import httpx as _httpx_alert
                        from shared.audit import internal_audit_headers
                        _audit_url = _os.getenv(
                            "AUDIT_SERVICE_URL", "http://audit-service:8012"
                        )
                        async with _httpx_alert.AsyncClient(timeout=2.0) as _c:
                            await _c.post(
                                f"{_audit_url}/api/v1/audit/log",
                                headers=internal_audit_headers(),
                                json={
                                    "action": "INTEGRITY_GAP",
                                    "actor_type": "SYSTEM",
                                    "tenant_id": _gap_tenant_id,
                                    "resource_type": "CHAT_THREAD",
                                    "resource_id": _gap_chat_id,
                                    "outcome": "DETECTED",
                                    "details": {
                                        "chat_id": _gap_chat_id,
                                        "scope_total": _hydrate_total,
                                        "missing_count": _hydrate_missing,
                                        "miss_pct": round(_miss_pct, 2),
                                        "source": "chat-export-worker:scope.resolve",
                                    },
                                },
                            )
                    except Exception:
                        pass

    ext_ids = [m.external_id for m in msgs]
    att_map: dict = {}
    hosted_map: dict = {}
    if ext_ids:
        # Child-row scoping. Two real defects in the pre-fix query
        # (item_type + parent_external_id only, matching the entire
        # snapshot_items table):
        #   * cross-TENANT bleed — Teams message ids are creation-timestamp
        #     strings that recur across chats and tenants, so another
        #     tenant's attachment row could be pulled into this ZIP;
        #   * N-fold duplication — chat pointer rows are carried forward into
        #     every later snapshot (backup-worker
        #     `_carry_forward_prior_chat_snapshot_items`), so one logical
        #     attachment exists once per snapshot that ever held its message
        #     and the ZIP got N copies of the same file.
        #
        # What must NOT be scoped away is the SNAPSHOT. In a shared chat only
        # the FIRST drainer persists CHAT_ATTACHMENT / CHAT_HOSTED_CONTENT
        # rows; claim-skipped users get the message pointer row while the
        # child row stays under the first drainer's snapshot (and resource) —
        # see backup-worker/main.py:1230-1237 and the same invariant spelled
        # out at services/snapshot-service/main.py:3158-3170, which is why
        # that read path scopes CHAT_ATTACHMENT by tenant, not by snapshot.
        # Restricting children to the exporting resource's snapshots would
        # DROP attachments that were exported before this fix.
        #
        # Tenant scoping cannot trust SnapshotItem.tenant_id alone:
        # `_userchats_backup_hosted_contents` never passes tenant_id
        # (backup-worker/main.py:10120), carry-forward copies src.tenant_id so
        # the NULL propagates, and P8's back-fill can't reach those rows (its
        # source predicate is `src.tenant_id = :tid`). Every
        # CHAT_HOSTED_CONTENT row therefore has tenant_id NULL, and a plain
        # `tenant_id IN (...)` silently drops every inline image. Rows with no
        # tenant_id get their tenancy resolved through the owning snapshot's
        # resource instead; anything still unattributable is excluded but
        # LOGGED — never dropped in silence.
        msg_tenant_ids = {m.tenant_id for m in msgs if m.tenant_id is not None}

        def _child_query(item_type: str):
            # Newest first: retention / blob reap walks the oldest snapshots
            # first, so when several copies carry a blob the newest one is
            # the least likely to have been reaped out from under us.
            return (select(SnapshotItem)
                    .where(SnapshotItem.item_type == item_type)
                    .where(SnapshotItem.parent_external_id.in_(ext_ids))
                    .order_by(SnapshotItem.created_at.desc()))

        async def _tenant_by_snapshot(snapshot_ids: set) -> dict:
            """snapshot_id -> owning resource's tenant_id. Fallback tenancy
            for child rows whose own tenant_id column is NULL."""
            if not snapshot_ids:
                return {}
            rows = (await sess.execute(
                select(Snapshot.id, Resource.tenant_id)
                .join(Resource, Resource.id == Snapshot.resource_id)
                .where(Snapshot.id.in_(list(snapshot_ids)))
            )).all()
            return {r[0]: r[1] for r in rows}

        def _one_per_child(rows) -> list:
            best: dict = {}
            for r in rows:
                key = (r.parent_external_id, r.external_id)
                cur = best.get(key)
                # First writer wins (= newest, given the ORDER BY), but a
                # blob-less incumbent is upgraded to any copy that actually
                # has content: a pointer/card-only capture would otherwise
                # export as .MISSING.txt even though another snapshot holds
                # the resolved bytes.
                if cur is None or (not cur.blob_path and r.blob_path):
                    best[key] = r
            # Stable, created_at-independent output order.
            return sorted(
                best.values(),
                key=lambda r: (r.parent_external_id or "", r.external_id or ""),
            )

        async def _scoped_children(item_type: str) -> list:
            rows = list((await sess.execute(_child_query(item_type))).scalars())
            if not rows:
                return []
            if not msg_tenant_ids:
                # No resolved message carries a tenant_id (pointer rows do set
                # it, so this is a data anomaly). Keep the rows rather than
                # ship an export that quietly lost its attachments, and say so.
                log.warning(
                    "chat-export child rows could not be tenant-scoped: "
                    "item_type=%s rows=%d — no resolved message carries a "
                    "tenant_id, so every candidate row is being kept",
                    item_type, len(rows),
                )
                return _one_per_child(await filter_legacy_children(sess, rows, next(iter(selected_chats))))
            fallback = await _tenant_by_snapshot({
                r.snapshot_id for r in rows
                if r.tenant_id is None and r.snapshot_id is not None
            })
            kept: list = []
            dropped: list = []
            for r in rows:
                tid = r.tenant_id if r.tenant_id is not None else fallback.get(r.snapshot_id)
                (kept if (tid is not None and tid in msg_tenant_ids) else dropped).append(r)
            if dropped:
                # Loud on purpose: this is the only signal that a row matching
                # a message in this thread is NOT in the ZIP. Expected when a
                # Teams message id collides across tenants; a surprise
                # otherwise, and the packager cannot emit a .MISSING.txt for
                # a child it never receives.
                log.warning(
                    "chat-export child rows excluded by tenant scope: "
                    "item_type=%s excluded=%d kept=%d export_tenants=%s "
                    "excluded_item_ids=%s — these rows matched a message id in "
                    "this thread but resolve to another tenant (or to no "
                    "tenant at all) and are NOT in the export",
                    item_type, len(dropped), len(kept),
                    sorted(str(t) for t in msg_tenant_ids),
                    [str(r.id) for r in dropped[:10]],
                )
            return _one_per_child(await filter_legacy_children(sess, kept, next(iter(selected_chats))))

        for a in await _scoped_children("CHAT_ATTACHMENT"):
            ed = a.extra_data or {}
            att_map.setdefault(a.parent_external_id, []).append({
                "name": ed.get("name") or a.name or a.external_id,
                "blob_path": a.blob_path,
                "content_type": ed.get("content_type"),
                "size": a.content_size or 0,
            })
        for h in await _scoped_children("CHAT_HOSTED_CONTENT"):
            ed = h.extra_data or {}
            ctype = ed.get("content_type") or "application/octet-stream"
            ext = mimetypes.guess_extension(ctype) or ".bin"
            hc_id = h.external_id.split(":", 1)[1] if ":" in h.external_id else h.external_id
            descriptor = {
                "hc_id": hc_id,
                "blob_path": h.blob_path,
                "ext": ext,
                "content_type": ctype,
            }
            if ed.get("container") and getattr(h, "backend_id", None):
                # Channel inline images record where the backup stored them (teams container,
                # the resource's shard): read them through that route.
                descriptor.update(catalogue=True, backend_id=str(h.backend_id), container=ed["container"],
                    sha256=ed.get("sha256"), size=h.content_size or 0, inline_b64=None,
                    tenant_id=str(h.tenant_id) if h.tenant_id else None,
                    source_resource_id=ed.get("source_resource_id"))
            hosted_map.setdefault(h.parent_external_id, []).append(descriptor)
    return ResolvedScope(layout=layout, thread_path=effective, messages=msgs,
                         attachment_map=att_map, hosted_map=hosted_map)
