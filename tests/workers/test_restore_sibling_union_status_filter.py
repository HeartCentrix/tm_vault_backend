"""Regression: restore/export sibling unions must exclude FAILED and
PENDING_DELETION snapshots.

Bug (found 2026-08-04): restore-worker resolves, for each user-picked
snapshot, every sibling snapshot of the same resource with
``created_at <= picked.created_at`` and then dedupes by ``external_id``
with newest-wins ``DISTINCT ON``. That union carried NO status filter at
all, even though its own docstring says it "Mirrors
``_resolve_sibling_snapshot_ids`` in snapshot-service" — and that function
does exclude both states.

Why it corrupts restores rather than merely inflating a count:

  * A FAILED run died mid-upload, so its ``snapshot_items`` rows can point
    at blobs that were never written.
  * A PENDING_DELETION snapshot has been claimed by the retention sweep,
    which is deleting its items and blobs right now.

Either kind is frequently the NEWEST row for a given ``external_id``, so it
WINS the newest-wins dedup and shadows a good older copy. The restore then
writes a missing or empty file for that item and still reports success —
silent data loss at recovery time, which is the worst moment to discover it.

Pins:
  * the excluded set is exactly FAILED + PENDING_DELETION (IN_PROGRESS is
    deliberately allowed: a live sibling's already-written rows are still
    valid newest-wins candidates, matching snapshot-service);
  * EVERY sibling union in the module carries the filter — the query
    check below fails if someone adds another union without it.
"""
from __future__ import annotations

import ast
import pathlib
import re

_MAIN = (
    pathlib.Path(__file__).resolve().parents[2]
    / "workers" / "restore-worker" / "main.py"
)
_SRC = _MAIN.read_text()

def test_excluded_states_are_exactly_failed_and_pending_deletion():
    m = re.search(
        r"_SIBLING_EXCLUDED_STATES\s*=\s*\((.*?)\)", _SRC, re.S
    )
    assert m, "_SIBLING_EXCLUDED_STATES tuple not found"
    body = m.group(1)
    assert "SnapshotStatus.FAILED" in body, (
        "FAILED runs' leftover item rows can point at blobs that were "
        "never written — they must not win newest-wins dedup"
    )
    assert "SnapshotStatus.PENDING_DELETION" in body, (
        "PENDING_DELETION snapshots are mid-teardown; their blobs are "
        "being deleted while the restore reads them"
    )
    assert "SnapshotStatus.IN_PROGRESS" not in body, (
        "IN_PROGRESS siblings are deliberately ALLOWED — their "
        "already-written rows are valid candidates, and excluding them "
        "would diverge from snapshot-service's sibling resolution"
    )
    assert "SnapshotStatus.PARTIAL" not in body, (
        "PARTIAL snapshots hold real captured items (the only backup of "
        "the 1.1M-item archive is PARTIAL) — excluding them from a "
        "restore would drop real recoverable data"
    )


def test_each_reader_uses_the_same_resource_scoped_selection():
    methods = {n.name: n for n in ast.walk(ast.parse(_SRC)) if isinstance(n, ast.AsyncFunctionDef)}
    for name in ("fetch_snapshot_items", "count_snapshot_items", "stream_snapshot_items_by_group"):
        calls = {n.func.id for n in ast.walk(methods[name])
                 if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)}
        assert {"_point_read", "_point_selection"} <= calls, name


def test_every_sibling_union_is_status_filtered():
    """The status condition must belong to the same WHERE as the time bound."""
    queries = []
    for call in ast.walk(ast.parse(_SRC)):
        if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
                and call.func.attr == "where"):
            continue
        predicates = {ast.unparse(arg) for arg in call.args}
        if "Snapshot.created_at <= picked.created_at" in predicates:
            queries.append(predicates)
    assert queries, "expected the shared resource history query"
    shared = 0
    for predicates in queries:
        if "Snapshot.created_at >= base.created_at" in predicates:
            # Power BI reads only the settled chain from a base snapshot.
            assert "Snapshot.status.in_(settled)" in predicates
        else:
            assert "Snapshot.status.notin_(_SIBLING_EXCLUDED_STATES)" in predicates
            shared += 1
    assert shared == 1, "all readers should use the shared sibling query"
