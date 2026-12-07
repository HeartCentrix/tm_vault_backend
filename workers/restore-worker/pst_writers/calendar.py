"""CalendarPstWriter: CALENDAR_EVENT items → Graph event JSON →
pstwriter ``pst_convert calendar``.

Like :mod:`contact`, this is a thin pass-through: pstwriter parses the
full Microsoft Graph event resource (see
``vendor/pstwriter/src/graph_event.cpp``).

Recurring series: the master carries the recurrence rule and pstwriter
writes it as one recurring appointment (PidLidAppointmentRecur). Series
children (``seriesMasterId`` set) are folded into their master instead of
being written: modified occurrences (``type == "exception"``) ride along as
``_exceptions`` (exception attachments), plain occurrences only as their
original start in ``_occurrences`` (pattern dates missing from both are the
cancelled ones). Children whose master is not in the group stay skipped.
"""
from __future__ import annotations

import logging
import os
import sys
from typing import Optional

_HERE = os.path.dirname(__file__)
_WORKER = os.path.abspath(os.path.join(_HERE, ".."))
if _WORKER not in sys.path:
    sys.path.insert(0, _WORKER)

from .base import IntentionalSkip, PstWriterBase  # noqa: E402

logger = logging.getLogger(__name__)


class CalendarPstWriter(PstWriterBase):
    item_type = "CALENDAR_EVENT"
    cli_kind = "calendar"
    # Events carry attendee/recurrence data but no recipient TC; the
    # PC + per-event tables fit in 2 structural blocks before any
    # subnode-promoted body or attachment is added.
    # _PER_ITEM_BASE_BLOCKS inherited from PstWriterBase (2).
    standard_folder_type = "Calendar"   # informational; matches old API

    async def write(self, group, *args, **kwargs):
        self._children = self._index_series_children(group.items)
        return await super().write(group, *args, **kwargs)

    @staticmethod
    def _index_series_children(items) -> dict:
        """Series children (raw) by master id, so each master collects its own.
        ponytail: a group flushed in parts can split a master from its
        children; those children then stay out like orphans."""
        children: dict = {}
        for item in items:
            extra = getattr(item, "extra_data", None) or {}
            raw = extra.get("raw") if isinstance(extra, dict) else None
            if isinstance(raw, dict) and raw.get("seriesMasterId"):
                children.setdefault(raw["seriesMasterId"], []).append(raw)
        return children

    async def _collect_graph_item(self, item, shard, source_container: str) -> Optional[dict]:
        extra = getattr(item, "extra_data", None) or {}
        raw = extra.get("raw") if isinstance(extra, dict) else None
        ext_id = getattr(item, "external_id", "?")
        if not raw:
            print(
                f"[pst_writer] calendar SKIP missing extra_data['raw'] item={ext_id}",
                flush=True,
            )
            return None

        if raw.get("seriesMasterId"):
            # Child occurrence — pstwriter consumes the master and
            # expands the recurrence rule on read. The streamer
            # (stream_snapshot_items_by_group) auto-expands selected
            # children to include their masters; if a child still slips
            # through here it is because the master is not backed up
            # (parent mailbox not in scope, or master was hard-deleted
            # before the snapshot ran). Either way it's an intentional
            # drop, not a failure — surface it as ``skipped_count`` so
            # the manifest's ``failed_counts_by_type`` only reflects
            # genuine errors.
            raise IntentionalSkip(
                f"series-occurrence parent={raw.get('seriesMasterId')}"
            )

        # Stamp the SnapshotItem's folder_path onto the event JSON so
        # pst_convert can group events by source-calendar ("Calendar",
        # "Calendar/United States holidays", ...) and rebuild the
        # multi-calendar layout in Outlook. Without this, every event
        # lands in a flat "Calendar" folder regardless of which Graph
        # calendar resource it came from. Falls back to None if the
        # backup didn't capture folder_path so older snapshots stay
        # functional. The pstwriter side reads ``_folderPath`` under
        # this leading-underscore name to make it obvious the value was
        # injected by the exporter rather than coming from Graph itself.
        item_folder_path = getattr(item, "folder_path", None) or ""
        if item_folder_path:
            raw = dict(raw)
            raw["_folderPath"] = str(item_folder_path)

        children = getattr(self, "_children", {}).get(raw.get("id")) if raw.get("recurrence") else None
        if children:
            raw = dict(raw)
            raw["_exceptions"] = [c for c in children if c.get("type") == "exception"]
            raw["_occurrences"] = [c.get("originalStart") or c.get("start") for c in children
                                   if c.get("type") != "exception" and (c.get("originalStart") or c.get("start"))]

        return raw
