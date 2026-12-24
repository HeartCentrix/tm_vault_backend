"""Parts of a workload that a run could not get, by name: snapshots.extra_data.capture_gaps,
{reason key: {"count", "names", "providerError"}}.

Nothing is remembered between runs: a notebook, plan or workspace is read whole by every run, a drive file again when it changes. shared/exclusion_side says whose side a gap is on.
What Microsoft refuses, or answers with nothing usable, is recorded and the run stays COMPLETED. What failed on our side or
for now (storage, connection, throttle, server error) is owed: the caller adds ``owed`` to files_failed, the run is PARTIAL."""
from __future__ import annotations

from shared.exclusion_side import BACKUP, UNCLASSIFIED, exclusion_side

KEY = "capture_gaps"
_NAMES_KEPT = 10


class CaptureGaps:
    def __init__(self):
        self.owed, self._rows = 0, {}

    def add(self, name, error=None, *, answered=False, counted=False, ref=None, kind=None):
        """``error``: None when our storage did not take it. ``answered``: Microsoft did answer, but not with an HTTP error.
        ``counted``: a gap that always made the run PARTIAL stays one unless Microsoft refused it. ``ref``: provider_error.note.
        ``kind``: a reason key of its own (shared/exclusion_side), known for good: never owed."""
        status = getattr(getattr(error, "response", None), "status_code", None) or getattr(error, "status_code", None)
        known = kind is not None
        kind = kind or (f"part_not_read_{status}" if status else
                        "part_not_read" if answered or isinstance(error, ValueError) else "part_unfinished")
        row = self._rows.setdefault(kind, {"count": 0, "names": []})
        row["count"] += 1
        if len(row["names"]) < _NAMES_KEPT:
            row["names"].append(str(name)[:120])
        if ref:
            row.setdefault("providerError", ref)
        side = exclusion_side(kind)
        self.owed += not known and (side == BACKUP or (counted and side == UNCLASSIFIED))

    def note(self):
        return {KEY: self._rows} if self._rows else {}


def merged(notes):
    """One KEY value of several: the shards or steps of one snapshot."""
    out = {}
    for rows in notes:
        for kind, row in rows.items():
            into = out.setdefault(kind, {**row, "count": 0, "names": []})
            into["count"] += row["count"]
            into["names"] = (into["names"] + row["names"])[:_NAMES_KEPT]
    return out
