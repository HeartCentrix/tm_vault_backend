"""Files Microsoft lists but does not hand out, and sharing permissions nobody could read: named on the run."""
from contextlib import nullcontext
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, text

import test_onedrive_partition_partial_postgres as shards
from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_resume_postgres import file_item, setup_worker
from test_site_run_finished_by_another_turn_postgres import DRIVE, run
from shared import models, provider_work
from shared.batch_rollup import snapshot_issue_details
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS

pytestmark = pytest.mark.integration
MALWARE = "Download failed with HTTP 403 for x: b'{\"error\":{\"code\":\"malwareDetected\"}}'"


def _gaps(extra):
    return {k: (g["count"], sorted(g["names"])) for k, g in ((extra or {}).get("capture_gaps") or {}).items()}


async def _extra(store, snapshot_id):
    async with store.factory() as db:
        return (await db.get(models.Snapshot, snapshot_id)).extra_data


async def test_files_a_site_does_not_hand_out_are_named_and_the_run_stays_complete(run, store):
    for key in ("good", "virus", "board"):
        run.site.put(key, key)
    download = run.worker._download_to_temp_resumable

    async def blocked(**kwargs):
        if kwargs["file_name"] == "virus.bin":
            raise RuntimeError(MALWARE)
        return await download(**kwargs)

    async def no_address():
        raise RuntimeError("Could not obtain downloadUrl for item board")

    run.worker._download_to_temp_resumable, run.site.downloads = blocked, {"board": no_address}
    result = await run.turn()
    assert result["files_failed"] == 0 and await run.files() == {"good": "good"}
    extra = await _extra(store, run.scope.snapshot_id)
    assert _gaps(extra) == {"malware": (1, ["virus.bin"]), "no_download": (1, ["board.bin"])}
    assert "degraded_reason" not in extra and await run.cursor() == str(len(run.site.log))
    rows = snapshot_issue_details({"status": "COMPLETED", "capture_gaps": extra["capture_gaps"]}, None)
    assert {(r["kind"], r["side"], tuple(r["examples"])) for r in rows["archiveItemErrors"]} == {
        ("malware", "microsoft", ("virus.bin",)), ("no_download", "microsoft", ("board.bin",))}
    assert "2 files refused or limited by Microsoft" in rows["exclusionSummary"]


def _refused(status, code=None):
    if status is None:
        return httpx.ReadTimeout("slow")
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/drives/d/items/a/permissions")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(
        status, request=request, json={"error": {"code": code or "x"}}))


async def _run(run, store, first=False, **turn):
    """One whole backup of the site: a new restore point, its status settled as complete_snapshot does."""
    if not first:
        fresh = await store.new_scope()
        object.__setattr__(run.scope, "snapshot_id", fresh.snapshot_id)
        async with store.factory.begin() as db:
            for row in await db.scalars(select(models.ProviderWork)):
                await db.delete(row)
        async with store.factory.begin() as db:
            await provider_work.ensure_work(db, snapshot_id=fresh.snapshot_id, snapshot_token=0, job_token=0, continuation={"kind": "single"})
    result = await run.turn(**turn)
    return await _settled(run, store, result)


async def _settled(run, store, result):
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, run.scope.snapshot_id)
        extra = snapshot.extra_data or {}
        snapshot.status = (models.SnapshotStatus.PARTIAL if extra.get("degraded_reason") or result["files_failed"]
                           else models.SnapshotStatus.COMPLETED)
        rows = (await db.scalars(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == snapshot.id,
                                                                   models.SnapshotItem.item_type == "FILE"))).all()
        marks = (await db.scalars(select(models.SharePointDriveDelta.delta_token).where(
            models.SharePointDriveDelta.drive_id == f"permissions:{DRIVE}"))).all()
    return SimpleNamespace(status=snapshot.status.value, gaps=_gaps(extra), reason=extra.get("degraded_reason", ""), id=str(snapshot.id),
                           rows={r.external_id: r for r in rows}, marks_in=marks,
                           permissions={r.external_id: r.extra_data["structured"].get("permissions") for r in rows if not r.is_deleted})


def _permissions(run, failing):
    """``failing``: {file: error}. Returns the list of files asked for."""
    asked = []

    async def answer(drive, key):
        asked.append(key)
        if key in failing:
            raise failing[key]
        return [{"id": f"of-{key}"}]

    run.site.list_file_permissions = answer
    return asked


@pytest.mark.parametrize("status,owed", [(403, False), (404, False), (503, True), (None, True)])
async def test_permissions_that_could_not_be_read_are_named(run, store, status, owed):
    """The file is stored either way and the library's cursor moves. Microsoft was busy: the run is partial, and the next
    backup asks for this file's permissions again."""
    run.site.put("a", "a")
    _permissions(run, {"a": _refused(status)})
    done = await _run(run, store, first=True)
    assert await run.files() == {"a": "a"} and await run.cursor() == str(len(run.site.log))
    assert done.gaps == {f"part_not_read_{status}" if status else "part_unfinished": (1, ["Sharing permissions of a.bin"])}
    assert done.status == ("PARTIAL" if owed else "COMPLETED") and ("Sharing permissions of a.bin" in done.reason) == owed
    assert done.marks_in == ([done.id] if owed else [])


async def test_one_unreadable_file_does_not_make_the_library_be_read_again(run, store):
    """e349544a kept the library's cursor: 40 files, 40 permission reads and 40 rows in every run, PARTIAL for ever."""
    for n in range(40):
        run.site.put(f"f{n}", f"body-{n}")
    asked = _permissions(run, {"f7": _refused(500)})
    first = await _run(run, store, first=True)
    assert len(asked) == len(first.rows) == 40 and first.status == "PARTIAL"
    second = await _run(run, store)
    assert asked[40:] == ["f7"] and list(second.rows) == ["f7"] and second.status == "PARTIAL"
    assert second.gaps == {"part_not_read_500": (1, ["Sharing permissions of f7.bin"])}
    async with store.factory.begin() as db:   # three days later
        await db.execute(text("""UPDATE snapshot_items SET metadata = jsonb_set(metadata::jsonb, '{structured,permissions_unread,since}',
            to_jsonb((now() - interval '3 days')::text))::json WHERE external_id = 'f7'"""))
    third = await _run(run, store)
    assert third.status == "COMPLETED" and third.gaps == {"permissions_unreadable": (1, ["Sharing permissions of f7.bin"])}
    fourth = await _run(run, store)
    assert len(asked) == 42 and (fourth.status, fourth.gaps, fourth.rows, fourth.marks_in) == ("COMPLETED", {}, {}, [])


async def test_several_days_alone_or_several_runs_alone_do_not_settle_it(run, store, monkeypatch):
    run.site.put("a", "a")
    failing = {"a": _refused(500)}
    _permissions(run, failing)
    assert [(await _run(run, store, first=not n)).status for n in range(4)] == ["PARTIAL"] * 4   # four runs, one hour
    monkeypatch.setenv("PROVIDER_PERSISTENT_HOURS", "0.000001")
    failing["a"] = _refused(502)   # another answer begins again
    assert [(await _run(run, store)).status for n in range(3)] == ["PARTIAL", "PARTIAL", "COMPLETED"]
    run.site.put("a", "a2")        # the file changed: asked for again
    failing.clear()
    assert (await _run(run, store)).permissions == {"a": [{"id": "of-a"}]}


async def test_a_settled_file_is_not_asked_for_with_the_others(run, store):
    for key in ("a", "b"):
        run.site.put(key, key)
    failing = {"a": _refused(500), "b": _refused(500)}
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    await _run(run, store)
    async with store.factory.begin() as db:   # "a" is owed for three days, "b" for an hour
        await db.execute(text("""UPDATE snapshot_items SET metadata = jsonb_set(metadata::jsonb, '{structured,permissions_unread,since}',
            to_jsonb((now() - interval '3 days')::text))::json WHERE external_id = 'a'"""))
    third = await _run(run, store)
    assert third.gaps == {"permissions_unreadable": (1, ["Sharing permissions of a.bin"]), "part_not_read_500": (1, ["Sharing permissions of b.bin"])}
    del asked[:]
    fourth = await _run(run, store)
    assert asked == ["b"] and list(fourth.rows) == ["b"] and fourth.gaps == {"part_not_read_500": (1, ["Sharing permissions of b.bin"])}


@pytest.mark.parametrize("error", [_refused(429), OSError("reset")], ids=["throttled", "connection"])
def test_only_a_server_error_settles(bw, error):
    """A throttle or a lost connection says nothing about the file, however often it comes."""
    before = {"status": getattr(getattr(error, "response", None), "status_code", None), "runs": 9, "since": "2026-01-01T00:00:00+00:00", "run": "x"}
    mark = bw._unread_mark(error, before, "run-10")
    assert mark["runs"] == 10 and "settled" not in mark
    assert bw._unread_mark(_refused(500), {**before, "status": 500}, "run-10")["settled"] is True


def test_the_turns_of_one_run_count_once(bw):
    one = bw._unread_mark(_refused(500), None, "run-1")
    again = bw._unread_mark(_refused(500), one, "run-1")
    assert (one["runs"], again["runs"], bw._unread_mark(_refused(500), again, "run-2")["runs"]) == (1, 1, 2)
    assert again["since"] == one["since"] and bw._unread_mark(_refused(403), again, "run-2") is None


async def test_permissions_read_by_a_later_run_are_in_its_restore_point(run, store):
    for key in ("a", "b"):
        run.site.put(key, key)
    failing = {"a": _refused(503)}
    asked = _permissions(run, failing)
    first = await _run(run, store, first=True)
    assert first.permissions == {"a": None, "b": [{"id": "of-b"}]}
    failing.clear()
    second = await _run(run, store)
    assert asked[2:] == ["a"] and second.permissions == {"a": [{"id": "of-a"}]} and (second.status, second.gaps) == ("COMPLETED", {})
    assert second.rows["a"].blob_path == first.rows["a"].blob_path and second.marks_in == [second.id]
    del asked[:]
    third = await _run(run, store)   # it finds nothing owed
    assert (third.status, third.gaps, third.rows, third.marks_in, asked) == ("COMPLETED", {}, {}, [], [])


async def _lost():
    raise OSError("reset")


@pytest.mark.parametrize("held", ["another file fails", "the lists fail"])
async def test_what_stays_unread_in_a_run_that_keeps_the_cursor_is_asked_for_by_the_next(run, store, held):
    """The new mark was in this run's restore point, the pointer named the one before: the next run found "a newer row",
    asked for nothing and ended COMPLETED."""
    for key in ("a", "g"):
        run.site.put(key, key)
    failing, lists = {"a": _refused(500)}, run.site.get_sharepoint_site_lists
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    run.site.put("g", "g2")
    if held == "another file fails":
        run.site.downloads = {"g": _lost}
    else:
        run.site.get_sharepoint_site_lists = AsyncMock(side_effect=_refused(503))
    second = await _run(run, store)
    assert (second.status, second.marks_in, await run.cursor()) == ("PARTIAL", [second.id], "2") and second.permissions["a"] is None
    run.site.downloads, run.site.get_sharepoint_site_lists = {}, lists
    failing.clear(), asked.clear()
    third = await _run(run, store)
    assert "a" in asked and third.permissions["a"] == [{"id": "of-a"}] and (third.status, third.gaps, third.marks_in) == ("COMPLETED", {}, [third.id])


@pytest.mark.parametrize("owed_before", [True, False])
async def test_a_full_run_that_keeps_the_cursor_forgets_no_file(run, store, owed_before):
    """It asked for every file's permissions again. "b" got none, "a" was not stored at all: the cursor stays, so the next
    run lists neither of them."""
    for key in ("a", "b"):
        run.site.put(key, key)
    failing = {"a": _refused(500)} if owed_before else {}
    asked = _permissions(run, failing)
    first = await _run(run, store, first=True)
    failing.clear()
    failing["b"] = _refused(500)
    run.site.downloads = {"a": _lost}
    second = await _run(run, store, message={"forceFullBackup": True})
    assert (second.status, await run.cursor()) == ("PARTIAL", "2") and second.permissions == {"b": None}
    assert second.marks_in == [first.id if owed_before else second.id]
    run.site.downloads = {}
    failing.clear(), asked.clear()
    third = await _run(run, store)
    assert sorted(asked) == (["a", "b"] if owed_before else ["b"]) and set(third.permissions) == set(asked)
    assert all(third.permissions.values()) and (third.status, third.marks_in) == ("COMPLETED", [third.id])


@pytest.mark.parametrize("ended,read,asked_again", [
    ("FAILED", True, True), ("PENDING_DELETION", True, True), ("IN_PROGRESS", True, True), ("PARTIAL", True, False), ("PARTIAL", False, True)])
async def test_only_a_row_of_a_restore_point_with_its_permissions_ends_the_asking(run, store, ended, read, asked_again):
    """The run that asked again ended before it stored where its marks are. Nobody can restore from a run that failed, was
    cancelled, or was left behind by its worker. Of a divided site the other parts make a restore point (PARTIAL)."""
    for key in ("a", "g"):
        run.site.put(key, key)
    failing = {"a": _refused(500)}
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    if read:
        failing.clear()
    run.site.put("g", "g2")
    note, run.worker._note_gaps = run.worker._note_gaps, AsyncMock(side_effect=[None, RuntimeError("the database went away")])   # after the note of the lists
    with pytest.raises(RuntimeError, match="went away"):
        await _run(run, store)
    run.worker._note_gaps = note
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, run.scope.snapshot_id)).status = models.SnapshotStatus[ended]
    failing.clear(), asked.clear()
    third = await _run(run, store)
    assert ("a" in asked) == asked_again and (third.status, third.gaps, third.marks_in) == ("COMPLETED", {}, [third.id])
    assert third.permissions.get("a") == ([{"id": "of-a"}] if asked_again else None)


async def test_a_run_that_fails_after_its_last_cursor_loses_nothing(run, store):
    """It read what was owed and moved the cursor. Then it failed: its rows are in no restore point."""
    run.site.put("a", "a")
    failing = {"a": _refused(500)}
    _permissions(run, failing)
    await _run(run, store, first=True)
    failing.clear()
    second = await _run(run, store)
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, second.id)).status = models.SnapshotStatus.FAILED
    third = await _run(run, store)
    assert third.permissions == {"a": [{"id": "of-a"}]} and third.status == "COMPLETED"


async def test_a_repeated_run_does_not_ask_twice(run, store):
    run.site.put("a", "a")
    failing = {"a": _refused(500)}
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    failing.clear()
    note, run.worker._note_gaps = run.worker._note_gaps, AsyncMock(side_effect=[None, RuntimeError("killed")])   # after the note of the lists
    with pytest.raises(RuntimeError, match="killed"):
        await _run(run, store)
    run.worker._note_gaps = note
    asked.clear()
    second = await _settled(run, store, await run.turn())
    assert asked == [] and second.permissions == {"a": [{"id": "of-a"}]} and second.status == "COMPLETED"


async def test_a_run_that_is_repeated_and_then_fails_loses_nothing(run, store):
    """The first try read what was owed and stored the pointer, which names this run. The second found nothing unread in it
    and removed the pointer. Then the run failed."""
    run.site.put("a", "a")
    failing = {"a": _refused(500)}
    _permissions(run, failing)
    await _run(run, store, first=True)
    failing.clear()
    move, run.worker._upsert_sharepoint_drive_delta = run.worker._upsert_sharepoint_drive_delta, AsyncMock(side_effect=RuntimeError("killed"))
    with pytest.raises(RuntimeError, match="killed"):
        await _run(run, store)
    run.worker._upsert_sharepoint_drive_delta = move
    second = await _settled(run, store, await run.turn())
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, second.id)).status = models.SnapshotStatus.FAILED
    third = await _run(run, store)
    assert third.permissions == {"a": [{"id": "of-a"}]} and third.status == "COMPLETED"


async def test_marks_are_not_forgotten_by_a_run_that_could_not_load_the_cursors(run, store):
    run.site.put("a", "a")
    failing = {"a": _refused(500), "b": _refused(500)}
    asked = _permissions(run, failing)
    first = await _run(run, store, first=True)
    run.site.put("b", "b")
    load, run.worker._load_sharepoint_drive_deltas = run.worker._load_sharepoint_drive_deltas, AsyncMock(return_value={})
    second = await _run(run, store)
    assert second.permissions == {"b": None} and second.marks_in == [first.id]
    run.worker._load_sharepoint_drive_deltas = load
    failing.clear(), asked.clear()
    third = await _run(run, store)
    assert sorted(asked) == ["a", "b"] and third.permissions == {"a": [{"id": "of-a"}], "b": [{"id": "of-b"}]} and third.marks_in == [third.id]


async def test_a_library_asks_only_for_its_own_files(run, store):
    """The parts of a divided site store their files in one restore point."""
    run.site.put("a", "a")
    asked = _permissions(run, {"a": _refused(500), "z": _refused(500)})
    first = await _run(run, store, first=True)
    async with store.factory.begin() as db:
        await db.execute(text("""INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, external_id, item_type, name, folder_path,
                content_size, blob_path, is_deleted, metadata, created_at)
            SELECT gen_random_uuid(), snapshot_id, tenant_id, backend_id, 'z', item_type, 'z.bin', folder_path, content_size, blob_path, false,
                jsonb_set(metadata::jsonb, '{structured,drive_id}', '"another-library"')::json, created_at
              FROM snapshot_items WHERE snapshot_id = :sid"""), {"sid": first.id})
    asked.clear()
    assert list((await _run(run, store)).rows) == ["a"] and asked == ["a"]


async def _owes(store, snapshot_id, key, drive, *, pointer=True, runs=1, settled=False):
    """A file of ``drive`` whose permissions the run of ``snapshot_id`` could not read."""
    mark = {"status": 500, "runs": runs, "since": datetime.utcnow().isoformat() + "+00:00", "run": str(snapshot_id), **({"settled": True} if settled else {})}
    async with store.factory.begin() as db:
        db.add(models.SnapshotItem(snapshot_id=snapshot_id, tenant_id=store.tenant, backend_id=store.backend, external_id=key, item_type="FILE",
            name=f"{key}.bin", folder_path="/", content_size=1, blob_path=f"seed-{key}",
            extra_data={"structured": {"drive_id": drive, "permissions_unread": mark}}))
        if pointer:
            db.add(models.SharePointDriveDelta(resource_id=store.resource, drive_id=f"permissions:{drive}", delta_token=str(snapshot_id)))


async def _pointers(store):
    async with store.factory() as db:
        return {d[len("permissions:"):]: t for d, t in await db.execute(select(
            models.SharePointDriveDelta.drive_id, models.SharePointDriveDelta.delta_token)) if d.startswith("permissions:")}


async def test_a_library_that_is_not_listed_any_more_is_asked_about_until_microsoft_answers(run, store):
    """It was deleted, or its site cannot list it. Its pointer never moved: each run searched one restore point more, for
    ever, and said nothing about the file."""
    run.site.put("a", "a")
    failing = {"z": _refused(500)}
    asked = _permissions(run, failing)
    first = await _run(run, store, first=True)
    await _owes(store, first.id, "z", "gone")
    second = await _run(run, store)
    assert asked == ["a", "z"] and await _pointers(store) == {"gone": second.id}
    assert (second.status, second.gaps) == ("PARTIAL", {"part_not_read_500": (1, ["Sharing permissions of z.bin"])})
    failing["z"] = _refused(404)
    third = await _run(run, store)
    assert (third.status, third.gaps, third.rows) == ("COMPLETED", {"part_not_read_404": (1, ["Sharing permissions of z.bin"])}, {})
    fourth = await _run(run, store)
    assert (fourth.status, fourth.gaps, len(asked), await _pointers(store)) == ("COMPLETED", {}, 3, {})
    assert await run.cursor() == "1"   # the library beside it was never listed in full again


async def test_a_library_that_is_not_listed_keeps_a_pointer_to_a_failed_run(run, store):
    """Nobody knows which files it owes. When it can be listed again, it is listed in full."""
    run.site.put("a", "a")
    first, lost = await _run(run, store, first=True), str(uuid4())
    async with store.factory.begin() as db:
        db.add(models.SharePointDriveDelta(resource_id=store.resource, drive_id="permissions:other", delta_token=lost))
    second = await _run(run, store)
    assert (first.status, second.status, second.rows, await _pointers(store)) == ("COMPLETED", "COMPLETED", {}, {"other": lost})


@pytest.mark.parametrize("part,listed,asks", [
    ({"driveIds": [DRIVE], "ownsSiteInventory": True}, [DRIVE], True), ({"driveIds": [DRIVE], "ownsSiteInventory": True}, [DRIVE, "gone"], False),
    ({"driveIds": [DRIVE], "ownsSiteInventory": True}, None, False), ({"driveIds": [DRIVE], "ownsSiteInventory": False}, [DRIVE], False)],
    ids=["no part has it", "another part has it", "nobody knows", "not the first part"])
async def test_the_first_part_of_a_divided_site_asks_for_a_library_no_part_has(run, store, part, listed, asks):
    run.site.put("a", "a")
    asked = _permissions(run, {"z": _refused(500)})
    first = await _run(run, store, first=True)
    await _owes(store, first.id, "z", "gone")
    walk = run.site.iter_sharepoint_site_all_drive_items
    run.site.list_sharepoint_site_drives = AsyncMock(return_value=[{"id": d, "name": d} for d in listed or ()], side_effect=None if listed else _refused(503))
    run.site.iter_sharepoint_site_all_drive_items = walk
    second = await _run(run, store, message={"partitionFilter": part, "partitionIndex": 0 if part["ownsSiteInventory"] else 1})
    assert ("z" in asked) == asks and await _pointers(store) == {"gone": second.id if asks else first.id}


async def test_the_search_for_marks(run, store):
    """Which restore points are looked in for each library, and which mark of a file is the last one."""
    points = []
    for n in range(4):
        points.append(str((await store.new_scope()).snapshot_id))
    now = str((await store.new_scope()).snapshot_id)
    async with store.factory.begin() as db:
        for n, (point, status) in enumerate(zip([*points, now], ("COMPLETED", "PARTIAL", "FAILED", "COMPLETED", "IN_PROGRESS"))):
            row = await db.get(models.Snapshot, point)
            row.status, row.created_at = models.SnapshotStatus[status], datetime.utcnow() - timedelta(hours=10 - n)
        snapshot = await db.get(models.Snapshot, now)
        db.expunge(snapshot)
    one, two, failed, four = points
    await _owes(store, one, "a", "old", pointer=False)
    await _owes(store, two, "a", "old", pointer=False, runs=2)
    await _owes(store, four, "b", "young", pointer=False)
    await _owes(store, four, "c", "settled", pointer=False, settled=True)
    cursors = {DRIVE: "7", **{f"permissions:{d}": p for d, p in {
        "old": one, "young": four, "settled": one, "none": two, "failed": failed, "this": now, "deleted": str(uuid4())}.items()}}
    owed = await run.worker._permissions_owed(store.resource, snapshot, cursors)
    assert cursors == {DRIVE: "7"} and owed == {
        "old": [one, two, four, now], "young": [four, now], "settled": [], "none": [], "failed": None, "this": [now], "deleted": None}
    assert {k: m["runs"] for k, m in snapshot._permissions_owed.items()} == {"a": 2, "b": 1, "c": 1}


async def test_the_search_does_not_grow_for_ever(run, store):
    """A file that is never stored keeps the first pointer. After 30 restore points it counts as gone: listed in full."""
    points = [str((await store.new_scope()).snapshot_id) for _ in range(32)]
    async with store.factory.begin() as db:
        for n, point in enumerate(points):
            row = await db.get(models.Snapshot, point)
            row.status, row.created_at = models.SnapshotStatus.PARTIAL, datetime.utcnow() - timedelta(hours=50 - n)
        snapshot = await db.get(models.Snapshot, run.scope.snapshot_id)
        snapshot.created_at = datetime.utcnow()
        await db.flush()
        db.expunge(snapshot)
    await _owes(store, points[2], "a", "too old", pointer=False)
    await _owes(store, points[3], "b", "just", pointer=False)
    owed = await run.worker._permissions_owed(store.resource, snapshot, {"permissions:too old": points[2], "permissions:just": points[3]})
    assert owed == {"too old": None, "just": [*points[3:], str(run.scope.snapshot_id)]} and len(owed["just"]) == 30
    assert await run.worker._permissions_owed(store.resource, snapshot, {"permissions:too old": points[2]}) == {"too old": None}
    assert snapshot._permissions_owed == {}   # and nothing is read for it


@pytest.mark.parametrize("happened", ["changed", "deleted", "stored by an older worker", "stored by a worker that has not ended"])
async def test_a_file_that_changed_since_is_not_put_back(run, store, happened):
    run.site.put("a", "a-v1")
    failing = {"a": _refused(503)}
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    failing.clear()
    if happened == "changed":
        run.site.put("a", "a-v2")
    elif happened == "deleted":
        run.site.delete("a")
    else:   # it does not know the marks: the newer version is stored, the cursor is past it
        fresh = await store.new_scope()
        await run.seed(fresh.snapshot_id, "a")
        if happened == "stored by an older worker":
            async with store.factory.begin() as db:
                (await db.get(models.Snapshot, fresh.snapshot_id)).status = models.SnapshotStatus.COMPLETED
    done = await _run(run, store)
    assert await run.files() == {"changed": {"a": "a-v2"}, "deleted": {"a": None}}.get(happened, {})
    assert len(asked) == (2 if happened == "changed" else 1) and done.marks_in == [done.id]


async def test_a_newer_version_that_was_not_stored_is_not_covered_by_the_old_row(run, store):
    run.site.put("a", "a-v1")
    failing = {"a": _refused(503)}
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    failing.clear()
    run.site.put("a", "a-v2")
    run.site.downloads = {"a": _lost}
    done = await _run(run, store)
    assert (done.status, done.rows, len(asked)) == ("PARTIAL", {}, 1)
    assert await run.cursor() == "1" and done.marks_in == [done.id]   # the new version is left to the next run
    run.site.downloads = {}
    done = await _run(run, store)
    assert await run.files() == {"a": "a-v2"} and done.permissions == {"a": [{"id": "of-a"}]} and done.marks_in == []


@pytest.mark.parametrize("again", [False, True])
async def test_a_second_turn_completes_what_the_first_could_not_read(run, store, again):
    """The first turn stored the file without its permissions and was cut off. The second read them, found the row there
    and threw them away: COMPLETED, no note, never asked for again."""
    run.site.put("a", "a")
    failing = {"a": _refused(503)}
    _permissions(run, failing)
    await run.turn(stop_at=1)
    if not again:
        failing.clear()
    done = await _settled(run, store, await run.turn())
    assert (done.status, done.permissions) == (("PARTIAL", {"a": None}) if again else ("COMPLETED", {"a": [{"id": "of-a"}]}))
    assert bool(done.gaps) == again and await run.cursor() == str(len(run.site.log))


async def test_what_the_first_turn_could_not_read_stays_noted_when_the_second_skips_the_file(run, store):
    run.site.put("a", "a")
    _permissions(run, {"a": _refused(503)})
    await run.turn(stop_at=1)
    store_file = run.worker.backup_single_file

    async def there(*args):
        return {"success": True, "size": 0, "method": "skipped_already_present", "file_name": "a.bin"}

    run.worker.backup_single_file = there
    done = await _settled(run, store, await run.turn())
    run.worker.backup_single_file = store_file
    assert done.status == "PARTIAL" and done.gaps == {"part_not_read_503": (1, ["Sharing permissions of a.bin"])} and done.marks_in == [done.id]


async def test_the_library_is_listed_in_full_when_the_marks_are_gone(run, store):
    """The restore point with the marks was cancelled or deleted: nothing says any more which files are owed."""
    for key in ("a", "b"):
        run.site.put(key, key)
    failing = {"a": _refused(503)}
    asked = _permissions(run, failing)
    first = await _run(run, store, first=True)
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, first.id)).status = models.SnapshotStatus.FAILED
    failing.clear()
    done = await _run(run, store)
    assert sorted(asked[2:]) == ["a", "b"] and done.permissions["a"] and done.marks_in == [done.id]


async def test_the_cursor_stays_when_the_owed_files_cannot_be_remembered(run, store):
    await run.cursor("0")
    run.site.put("a", "a")
    _permissions(run, {"a": _refused(503)})

    async def lost(*_):
        return False

    run.worker._keep_permissions_owed = lost
    assert (await _run(run, store, first=True)).status == "PARTIAL" and await run.cursor() == "0"
    async with store.factory() as db:   # nor in the copy an older worker reads
        assert not ((await db.get(models.Resource, store.resource)).extra_data or {}).get("drive_delta_tokens_by_site", {}).get("principal-alpha")


async def test_a_full_backup_forgets_older_marks(run, store):
    for key in ("a", "b"):
        run.site.put(key, key)
    failing = {"a": _refused(503)}
    _permissions(run, failing)
    await _run(run, store, first=True)
    failing.clear()
    done = await _run(run, store, message={"forceFullBackup": True})
    assert done.permissions == {"a": [{"id": "of-a"}], "b": [{"id": "of-b"}]} and done.marks_in == [done.id]


async def test_a_missing_right_of_the_app_is_not_a_refusal_of_the_file(run, store):
    run.site.put("a", "a")
    _permissions(run, {"a": _refused(403, "Authorization_RequestDenied")})
    done = await _run(run, store, first=True)
    assert done.status == "COMPLETED" and done.gaps == {"permission_missing": (1, ["Sharing permissions of a.bin"])}


def _old_worker(run, store, monkeypatch, bw):
    """The two OneDrive paths of older installations, over the same library."""
    site, cursors = run.site, []

    async def listing(drive, token):
        cursors.append(token)
        changes = {key: item for key, item in site.log[int(token or 0):]}
        return {"value": list(changes.values()), "@odata.deltaLink": str(len(site.log))}

    site.get_drive_items_delta = listing
    monkeypatch.setattr(run.worker, "_should_partition_onedrive", lambda items: False, raising=False)
    return cursors


async def _old_run(run, store, delta, first=False):
    if not first:
        object.__setattr__(run.scope, "snapshot_id", (await store.new_scope()).snapshot_id)
    async with store.factory() as db:
        args = [await db.get(model, key) for model, key in (
            (models.Resource, store.resource), (models.Snapshot, run.scope.snapshot_id), (models.Tenant, store.tenant))]
        args[0].external_id, args[0].extra_data = DRIVE, {"delta_token": delta}
        db.expunge_all()
    result = await run.worker.backup_onedrive(run.site, *args, {})
    failed = (getattr(args[1], "delta_tokens_json", None) or {}).get("files_failed", 0)
    return result["new_delta_token"] or delta, await _settled(run, store, {"files_failed": failed})


async def test_the_old_onedrive_path_remembers_owed_permissions_too(run, store, bw, monkeypatch):
    cursors, failing = _old_worker(run, store, monkeypatch, bw), {"a": _refused(500)}
    asked, delta = _permissions(run, failing), None
    for key in ("a", "b"):
        run.site.put(key, key)
    for n in range(3):
        if n == 2:
            failing.clear()
        delta, done = await _old_run(run, store, delta, first=not n)
        assert delta == "2" and done.status == ("COMPLETED" if n == 2 else "PARTIAL")
    assert cursors == [None, "2", "2"] and asked == ["a", "b", "a", "a"] and done.permissions == {"a": [{"id": "of-a"}]}


async def test_the_old_onedrive_path_asks_again_after_a_run_that_kept_the_cursor(run, store, bw, monkeypatch):
    _old_worker(run, store, monkeypatch, bw)
    failing = {"a": _refused(500)}
    asked = _permissions(run, failing)
    for key in ("a", "g"):
        run.site.put(key, key)
    delta, _ = await _old_run(run, store, None, first=True)
    run.site.put("g", "g2")
    run.site.downloads = {"g": _lost}
    held, second = await _old_run(run, store, delta)
    assert held == delta == "2" and (second.status, second.marks_in) == ("PARTIAL", [second.id])
    run.site.downloads = {}
    failing.clear(), asked.clear()
    delta, third = await _old_run(run, store, held)
    assert delta == "3" and "a" in asked and third.permissions["a"] == [{"id": "of-a"}] and (third.status, third.marks_in) == ("COMPLETED", [third.id])


async def test_the_old_onedrive_path_keeps_its_cursor_when_the_pointer_cannot_be_stored(run, store, bw, monkeypatch):
    _old_worker(run, store, monkeypatch, bw)
    _permissions(run, {"b": _refused(500)})
    run.site.put("a", "a")
    delta, _ = await _old_run(run, store, None, first=True)
    run.site.put("b", "b")
    monkeypatch.setattr(run.worker, "_keep_permissions_owed", AsyncMock(return_value=False), raising=False)
    assert (await _old_run(run, store, delta))[0] == delta == "1"


async def test_the_oldest_file_path_keeps_the_pointer_of_a_file_it_lost(run, store, bw, monkeypatch):
    """The marks are gone, so the drive is listed in full. The file that is owed was not stored."""
    cursors, failing = _old_worker(run, store, monkeypatch, bw), {"a": _refused(500)}
    _permissions(run, failing)
    monkeypatch.setattr(bw, "_worker_copy_collection", lambda *a, **k: nullcontext())
    monkeypatch.setattr(bw, "_raise_if_job_cancelled", AsyncMock())
    for name in ("_seal_copy_handoff", "update_resource_backup_info"):
        monkeypatch.setattr(run.worker, name, AsyncMock(return_value=None), raising=False)

    async def oldest(first=False):
        if not first:
            object.__setattr__(run.scope, "snapshot_id", (await store.new_scope()).snapshot_id)
        async with store.factory() as db:
            resource, snapshot, tenant = [await db.get(model, key) for model, key in (
                (models.Resource, store.resource), (models.Snapshot, run.scope.snapshot_id), (models.Tenant, store.tenant))]
            db.expunge_all()
        monkeypatch.setattr(run.worker, "create_snapshot", AsyncMock(return_value=snapshot), raising=False)
        await run.worker._backup_files_parallel([resource], run.site, tenant, {}, uuid4())
        return await _settled(run, store, {"files_failed": 0})

    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.type, resource.external_id = models.ResourceType.ONEDRIVE, DRIVE
    for key in ("a", "b"):
        run.site.put(key, key)
    first = await oldest(first=True)
    assert first.marks_in == [first.id]
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, first.id)).status = models.SnapshotStatus.FAILED
    run.site.downloads = {"a": _lost}
    assert (await oldest()).marks_in == [first.id]
    run.site.downloads = {}
    failing.clear()
    third = await oldest()
    assert cursors == [None, None, None] and third.permissions["a"] == [{"id": "of-a"}]


async def test_the_old_onedrive_path_lists_in_full_until_every_file_is_stored(run, store, bw, monkeypatch):
    """The restore point with the marks is gone, and the full listing that makes up for it could not store the file."""
    cursors, failing = _old_worker(run, store, monkeypatch, bw), {"a": _refused(500)}
    asked = _permissions(run, failing)
    for key in ("a", "b"):
        run.site.put(key, key)
    delta, first = await _old_run(run, store, None, first=True)
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, first.id)).status = models.SnapshotStatus.FAILED
    run.site.downloads = {"a": _lost}
    held, second = await _old_run(run, store, delta)
    assert (held, second.status, second.marks_in) == ("2", "PARTIAL", [first.id])
    run.site.downloads = {}
    failing.clear()
    _, third = await _old_run(run, store, held)
    assert cursors == [None, None, None] and third.permissions["a"] == [{"id": "of-a"}] and third.status == "COMPLETED"


async def test_a_run_that_reads_everything_notes_nothing(run, store):
    run.site.put("a", "a")
    await run.turn()
    assert not {"capture_gaps", "capture_gap_scopes", "degraded_reason"} & set(await _extra(store, run.scope.snapshot_id) or {})


class _Raised(dict):
    """A download that raises instead of returning its failure."""
    def get(self, *_):
        raise OSError(MALWARE)


@pytest.mark.parametrize("failure", [{"success": False, "error": MALWARE}, _Raised()], ids=["returned", "raised"])
async def test_the_shards_of_a_onedrive_name_their_files_together(store, bw, monkeypatch, failure):
    monkeypatch.setattr(shards, "LENGTH_CHANGED", failure)

    def described(file_id):
        if "board" in file_id:
            raise RuntimeError(f"Could not obtain downloadUrl for item {file_id}: no 'file' facet")
        return file_item(file_id)

    async def prepared(*args):
        env = await setup_worker(*args)
        urls = env.graph.get_download_urls_batch

        async def batch(drive_id, ids, **kwargs):
            return await urls(drive_id, [i for i in ids if "board" not in i], **kwargs)

        env.graph.get_download_urls_batch = batch
        return env

    parts = [[file_item(k + n) for k in ("good", "bad", "board")] for n in "12"]
    monkeypatch.setattr(shards, "file_item", described)
    monkeypatch.setattr(shards, "setup_worker", prepared)
    snapshot, _, done, retries = await shards.sharded_drive(store, bw, monkeypatch, parts)
    assert snapshot.status == models.SnapshotStatus.COMPLETED and [p.files_uploaded for p in done] == [1, 1] and not retries
    names = {k: (n, len(found)) for k, (n, found) in _gaps(snapshot.extra_data).items()}
    assert names == {"malware": (2, 2), "no_download": (2, 2)}
    assert snapshot.extra_data["exclusions"] == {"microsoft|file|malware": 2, "microsoft|file|no_download": 2}


@pytest.fixture
async def backends(store):
    """Production fills a row's backend with a trigger where the writer does not."""
    async with store.factory.begin() as db:
        for ddl in _NOTIFY_TRIGGER_STATEMENTS:
            if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                await db.execute(text(ddl))
        db.add(models.SystemConfig(id=1, active_backend_id=store.backend))


def _with_list(site, rows, *, template="genericlist", base_type=0):
    async def lists(site_id, *, strict_rest):
        return {"_site_web_url": "https://fixture.example/sites/a", "value": [
            {"id": "l1", "displayName": "Requests", "list": {"template": template}, "_rest_base_type": base_type}]}

    async def items(host, url, list_id, **_):
        for row in rows:
            yield row

    async def people(*_):
        return []

    site.get_sharepoint_site_lists, site.iter_sharepoint_list_items_via_rest, site.get_sharepoint_person_fields = lists, items, people


async def test_files_attached_to_list_items_are_said_not_to_be_stored(run, store, backends):
    _with_list(run.site, [{"Id": 1, "Title": "a", "Attachments": True}, {"Id": 2, "Title": "b", "Attachments": False}])
    result = await run.turn()
    extra = await _extra(store, run.scope.snapshot_id)
    assert result["files_failed"] == 0 and "degraded_reason" not in extra
    assert _gaps(extra) == {"not_supported": (1, ["Attached files of item 1 in list Requests"])}


@pytest.mark.parametrize("status,owed", [(503, True), (403, False)])
async def test_libraries_skipped_because_the_drives_were_not_listed_are_named(run, store, backends, status, owed):
    """Site Assets is no drive in Graph. Only the list of drives tells it from the libraries the drive pass reads."""
    _with_list(run.site, [], template="documentlibrary", base_type=1)
    calls, listed = [], run.site.list_sharepoint_site_drives
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/sites/s/drives")

    async def drives(site):
        calls.append(site)
        if len(calls) == 3:   # the third reader is the list pass
            raise httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))
        return await listed(site)

    run.site.list_sharepoint_site_drives = drives
    await run.turn()
    extra = await _extra(store, run.scope.snapshot_id)
    ((kind, (count, names)),) = _gaps(extra).items()
    assert (kind, count) == (f"part_not_read_{status}", 1) and names[0].endswith("that are not document drives")
    assert ("degraded_reason" in extra) == owed
    async with store.factory() as db:   # an unmarked list is read again by the next run
        assert await db.scalar(text("SELECT metadata->>'rest_complete' FROM snapshot_items WHERE item_type = 'SHAREPOINT_LIST'")) is None


async def test_a_list_whose_own_record_was_not_stored_counts_as_failed(run):
    _with_list(run.site, [])   # without ``backends`` the database refuses the row
    assert (await run.turn())["files_failed"] == 1


@pytest.mark.parametrize("closed,gap,owed", [(None, {}, False), (403, "part_not_read_403", False), (503, "part_not_read_503", True)])
async def test_a_subsite_of_a_subsite_is_backed_up(run, store, closed, gap, owed):
    """Graph lists a site's direct subsites. The ones below them were in no backup, and nothing said so."""
    root = (await _resource(store)).external_id
    below = {root: [{"id": "h,1,1", "displayName": "Projects"}], "h/1/1": [{"id": "h,1,2", "displayName": "Archive"}], "h/1/2": []}
    request, read = httpx.Request("GET", "https://graph.microsoft.com/v1.0/sites/s/sites"), []

    async def subsites(site):
        if closed and site == "h/1/1":
            raise httpx.HTTPStatusError(str(closed), request=request, response=httpx.Response(closed, request=request))
        return {"value": below[site]}

    async def lists(site, *, strict_rest):
        read.append(site)
        return {"_site_web_url": "https://fixture.example/sites/a", "value": []}

    run.site.get_sharepoint_subsites, run.site.get_sharepoint_site_lists = subsites, lists
    await run.turn()
    extra = await _extra(store, run.scope.snapshot_id)
    assert set(read) == {root, "h/1/1"} | (set() if closed else {"h/1/2"})
    assert _gaps(extra) == ({gap: (1, ["Subsites of Projects"])} if closed else {}) and ("degraded_reason" in extra) == owed


async def test_a_subsite_listed_twice_or_in_a_circle_is_read_once(run, store):
    root = (await _resource(store)).external_id
    asked, read = [], []

    async def subsites(site):
        asked.append(site)
        assert len(asked) < 10
        return {"value": [{"id": "h,1,1", "displayName": "Projects"}, {"id": "h,1,1", "displayName": "Projects"}]}

    async def lists(site, *, strict_rest):
        read.append(site)
        return {"_site_web_url": "https://fixture.example/sites/a", "value": []}

    run.site.get_sharepoint_subsites, run.site.get_sharepoint_site_lists = subsites, lists
    await run.turn()
    assert asked == [root, "h/1/1"] and sorted(read) == sorted(asked)


def _library_per_site(run, below, broken=None):
    """Every site has one library "Documents" with one file. ``broken``: {site: error of the download of its file}."""
    async def subsites(site):
        return {"value": [{"id": f"h,{k}", "displayName": name} for k, name in below.get(site, [])]}

    async def drives(site):
        return [{"id": f"drv-{site}", "name": "Documents", "webUrl": f"https://fixture.example/{site}/Documents"}]

    async def walk(site, tokens, holder, *, allowed_drive_ids):
        drive = f"drv-{site}"
        if not tokens.get(drive):
            yield {"id": f"file-{site}", "name": "plan.docx", "size": 3, "eTag": '"{x},1"', "file": {}, "_drive_id": drive,
                   "lastModifiedDateTime": "2026-12-24T03:00:00Z", "_drive_name": "Documents",
                   "parentReference": {"driveId": drive, "path": f"/drives/{drive}/root:"}}
        holder[drive] = {"deltaLink": "1"}

    async def url(drive, key):
        if key.removeprefix("file-") in (broken or {}):
            raise broken[key.removeprefix("file-")]
        return "https://download.invalid/abc", 3, ""

    run.site.get_sharepoint_subsites, run.site.list_sharepoint_site_drives = subsites, drives
    run.site.iter_sharepoint_site_all_drive_items, run.site.get_download_url = walk, url


async def test_subsites_with_the_same_name_have_folders_of_their_own(run, store):
    root = (await _resource(store)).external_id
    _library_per_site(run, {root: [("a", "Projects"), ("b", "Sales")], "h/a": [("c", "Archive")], "h/b": [("d", "Archive")]})
    await run.turn()
    async with store.factory() as db:
        folders = {r.external_id: r.folder_path for r in await db.scalars(select(models.SnapshotItem).where(models.SnapshotItem.item_type == "FILE"))}
    assert folders == {f"file-{root}": "Synthetic chats/lists/Documents", "file-h/a": "Projects/lists/Documents",
                       "file-h/b": "Sales/lists/Documents", "file-h/c": "Projects/Archive/lists/Documents",
                       "file-h/d": "Sales/Archive/lists/Documents"}


@pytest.mark.parametrize("error", [OSError("reset"), RuntimeError("no bytes")], ids=["raised", "returned"])
async def test_a_file_that_was_not_stored_holds_the_cursor_of_its_own_library_only(run, store, error):
    root = (await _resource(store)).external_id
    _library_per_site(run, {root: [("a", "Projects")]}, broken={"h/a": error})
    result = await run.turn()
    async with store.factory() as db:
        cursors = set(await db.scalars(select(models.SharePointDriveDelta.drive_id)))
    assert result["files_failed"] == 1 and cursors == {f"drv-{root}"}


async def _resource(store):
    async with store.factory() as db:
        return await db.get(models.Resource, store.resource)
