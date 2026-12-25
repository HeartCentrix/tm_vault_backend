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

import json
import logging
import os
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

_HERE = os.path.dirname(__file__)
_WORKER = os.path.abspath(os.path.join(_HERE, ".."))
if _WORKER not in sys.path:
    sys.path.insert(0, _WORKER)

from .base import IntentionalSkip, PstWriterBase  # noqa: E402

logger = logging.getLogger(__name__)


class CalendarSeriesSpool:
    """Join interleaved calendar rows before splitting a PST into parts.

    A child can arrive before or after the master, even in another batch.
    Keep only the next complete series in memory during playback. The
    database is private to this export and discarded on every exit.
    """

    def __init__(self, stack, workdir):
        folder = stack.enter_context(tempfile.TemporaryDirectory(dir=workdir.parent))
        self.db = stack.enter_context(closing(sqlite3.connect(Path(folder) / "series.db")))
        self.db.executescript("""
            CREATE TABLE masters (resource TEXT, series TEXT, data TEXT);
            CREATE TABLE children (resource TEXT, series TEXT, data TEXT);
            CREATE INDEX by_series ON children(resource, series);
        """)

    def add(self, resource, item, raw):
        parent = raw.get("seriesMasterId")
        if parent:
            child = raw if raw.get("type") == "exception" else {
                "originalStart": raw.get("originalStart") or raw.get("start")
            }
            self.db.execute("INSERT INTO children VALUES (?, ?, ?)", (resource, parent, json.dumps(child)))
        else:
            data = json.dumps({
                "snapshot_id": str(item.snapshot_id), "external_id": item.external_id,
                "folder_path": item.folder_path, "name": getattr(item, "name", None),
                "item_type": "CALENDAR_EVENT", "extra_data": {"raw": raw},
            })
            self.db.execute("INSERT INTO masters VALUES (?, ?, ?)", (resource, raw["id"], data))

    def masters(self):
        for resource, series, data in self.db.execute("SELECT * FROM masters ORDER BY rowid"):
            item = SimpleNamespace(**json.loads(data))
            children = self.db.execute(
                "SELECT data FROM children WHERE resource=? AND series=? ORDER BY rowid",
                (resource, series),
            )
            item.content_size = len(data)
            raw = item.extra_data["raw"]
            exceptions, occurrences = [], []
            for (payload,) in children:
                item.content_size += len(payload)
                child = json.loads(payload)
                if child.get("type") == "exception":
                    exceptions.append(child)
                elif child.get("originalStart"):
                    occurrences.append(child["originalStart"])
            if exceptions or occurrences:
                raw["_exceptions"] = exceptions
                raw["_occurrences"] = occurrences
            yield item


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
        """Index children for bulk callers. Streaming already folded them."""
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
