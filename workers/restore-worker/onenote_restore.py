"""Recreate notebook hierarchies and embedded resources with per-item receipts."""
from typing import Any, Dict, List, Optional

from shared.drive_integrity import verify_drive_bytes


def _onenote_page_bundles(items):
    # Group by page external_id so we can attach content to its metadata entry.
    pages_by_id: Dict[str, Dict[str, Any]] = {}
    for item in items:
        if item.item_type == "ONENOTE_PAGE":
            pages_by_id.setdefault(item.external_id, {})["page"] = item
        elif item.item_type == "ONENOTE_PAGE_CONTENT":
            # external_id is "{page_id}:content" — strip suffix
            pid = item.external_id.rsplit(":", 1)[0]
            pages_by_id.setdefault(pid, {})["content"] = item

    return pages_by_id

async def _restore_onenote_pages(graph_client, user_id, items, sec_id_map, manual_actions,
                                 prior, create, load_bytes, metadata_of):
    from html import escape
    from shared.onenote_page import page_request

    async def load(row):
        data = await load_bytes(row, "onenote")
        if data is not None:
            verify_drive_bytes(row, data, getattr(row, "content_size", None))
        return data

    restored, failed = 0, 0
    resources = {}
    for item in items:
        if item.item_type == "ONENOTE_RESOURCE":
            page_id = metadata_of(item).get("pageId")
            resources.setdefault(page_id, []).append(item)

    for bundle in _onenote_page_bundles(items).values():
        page_item = bundle.get("page")
        content_item = bundle.get("content")
        if not page_item:
            failed += 1
            manual_actions.append(f"{content_item.external_id}: page metadata missing.")
            continue
        attached = resources.pop(page_item.external_id, [])
        meta = metadata_of(page_item)
        raw = meta.get("raw", {})
        title = raw.get("title") or page_item.name or "(Untitled)"
        old_sec_id = meta.get("sectionId")
        new_sec_id = sec_id_map.get(old_sec_id)
        if not new_sec_id:
            manual_actions.append(f"{title}: parent section not restored, skipping page.")
            failed += 1
            continue

        saved = prior.get(str(getattr(page_item, "id", None)))
        if saved:
            state, target, _ = saved
            if state in ("done", "placeholder") and target:
                restored += 1
                if state == "done":
                    continue
                manual_actions.append(f"{title}: previously restored as a placeholder.")
            else:
                manual_actions.append(f"{title}: check destination for an interrupted page creation.")
            failed += 1
            continue

        # Build HTML body — prefer the captured content blob, else a title-only placeholder
        html_bytes: Optional[bytes] = None
        if content_item:
            try:
                html_bytes = await load(content_item)
            except Exception as exc:
                # Object-store read errors are per-page: they must not
                # unwind into restore_in_place and fail the whole job.
                manual_actions.append(f"{title}: page content blob unreadable — {str(exc)[:200]}")
                failed += 1
                continue
        placeholder = not html_bytes
        if placeholder:
            safe_title = escape(title)
            html_bytes = (f"<html><head><title>{safe_title}</title></head>"
                          f"<body><h1>{safe_title}</h1><p>(content not captured)</p></body></html>").encode()
            manual_actions.append(f"{title}: no ONENOTE_PAGE_CONTENT captured; placeholder body used.")
        try:
            body, media_type = await page_request(html_bytes, attached, load)
            await create(
                page_item,
                f"{graph_client.GRAPH_URL}/users/{user_id}/onenote/sections/{new_sec_id}/pages",
                body, headers={"Content-Type": media_type}, placeholder=placeholder,
            )
            restored += 1
            if placeholder:
                failed += 1
        except Exception as exc:
            manual_actions.append(f"{title}: page create failed — {str(exc)[:200]}")
            failed += 1

    orphaned = sum(map(len, resources.values()))
    if orphaned:
        manual_actions.append(f"{orphaned} inline resource(s) skipped: parent page not selected or missing.")
        failed += orphaned
    return restored, failed

async def _restore_onenote_items(
    graph_client, user_id, items, *, receipts, resumed, load_bytes, metadata_of, created_id,
) -> Dict[str, Any]:
    """Restore OneNote notebooks, sections, and pages for a user.

    Three-pass restore to respect the notebook > section > page hierarchy:
      1. Create notebooks (emit old→new id map)
      2. Create sections under the new notebooks
      3. Create pages with HTML body (from ONENOTE_PAGE_CONTENT blob) under the new sections

    Pages with captured images and files use multipart requests. Page failures
    are counted independently so unaffected pages can still be restored."""
    restored, failed = 0, 0
    manual_actions: List[str] = []
    nb_id_map: Dict[str, str] = {}   # old notebook id → new
    sec_id_map: Dict[str, str] = {}  # old section id → new

    prior = await receipts.load() if receipts is not None and resumed else {}

    async def create(item, url, body, headers=None, *, placeholder=False):
        # A crash after Graph accepts a POST can leave its outcome unknown.
        # Require reconciliation before issuing another non-idempotent write.
        key = str(item.id) if receipts is not None else None
        saved = prior.get(key)
        if saved:
            if saved[0] == "done" and saved[1]:
                return saved[1]
            raise ValueError("Interrupted creation. Check destination before retrying.")
        if key:
            await receipts.mark(key, "pending")
        target = created_id(await graph_client._post(url, body, headers=headers))
        if key:
            await receipts.mark(key, "placeholder" if placeholder else "done", target)
        return target

    # Pass 1: notebooks
    for item in [i for i in items if i.item_type == "ONENOTE_NOTEBOOK"]:
        meta = metadata_of(item)
        raw = meta.get("raw", {})
        display_name = raw.get("displayName") or item.name
        if not display_name:
            failed += 1
            continue
        try:
            nb_id_map[item.external_id] = await create(
                item,
                f"{graph_client.GRAPH_URL}/users/{user_id}/onenote/notebooks",
                {"displayName": display_name},
            )
            restored += 1
        except Exception as exc:
            manual_actions.append(f"{display_name} (notebook): create failed — {str(exc)[:200]}")
            failed += 1

    # Pass 2: sections
    for item in [i for i in items if i.item_type == "ONENOTE_SECTION"]:
        meta = metadata_of(item)
        raw = meta.get("raw", {})
        display_name = raw.get("displayName") or item.name
        old_nb_id = meta.get("notebookId")
        new_nb_id = nb_id_map.get(old_nb_id)
        if not new_nb_id:
            manual_actions.append(f"{display_name}: parent notebook not restored, skipping section.")
            failed += 1
            continue
        try:
            sec_id_map[item.external_id] = await create(
                item,
                f"{graph_client.GRAPH_URL}/users/{user_id}/onenote/notebooks/{new_nb_id}/sections",
                {"displayName": display_name},
            )
            restored += 1
        except Exception as exc:
            manual_actions.append(f"{display_name} (section): create failed — {str(exc)[:200]}")
            failed += 1

    # Pass 3: pages — prefer ONENOTE_PAGE_CONTENT (HTML) over ONENOTE_PAGE (metadata)
    pages_restored, pages_failed = await _restore_onenote_pages(
        graph_client, user_id, items, sec_id_map, manual_actions, prior, create, load_bytes, metadata_of,
    )
    restored += pages_restored
    failed += pages_failed

    return {
        "restored_count": restored,
        "failed_count": failed,
        "manual_actions": sorted(set(manual_actions)),
        "restore_type": "ONENOTE",
    }
