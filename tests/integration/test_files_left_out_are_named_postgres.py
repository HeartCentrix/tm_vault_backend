"""Files Microsoft lists but does not hand out, and sharing permissions nobody could read: named on the run."""
import httpx
import pytest
from sqlalchemy import text

import test_onedrive_partition_partial_postgres as shards
from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_resume_postgres import file_item, setup_worker
from test_site_run_finished_by_another_turn_postgres import DRIVE, run
from shared import models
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


@pytest.mark.parametrize("status,owed", [(403, False), (404, False), (503, True), (None, True)])
async def test_permissions_that_could_not_be_read_are_named(run, store, status, owed):
    """The file is stored either way. Microsoft was busy: the run is partial and the library's cursor stays, so the next
    backup lists the file again. Microsoft refused: complete, and the cursor moves."""
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/drives/d/items/a/permissions")
    error = (httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))
             if status else httpx.ReadTimeout("slow"))
    run.site.put("a", "a")

    async def refuse(drive, key):
        raise error

    run.site.list_file_permissions = refuse
    result = await run.turn()
    extra = await _extra(store, run.scope.snapshot_id)
    assert await run.files() == {"a": "a"} and result["files_failed"] == 0
    assert _gaps(extra) == {f"part_not_read_{status}" if status else "part_unfinished": (1, ["Sharing permissions of a.bin"])}
    assert ("Sharing permissions of a.bin" in extra.get("degraded_reason", "")) == owed
    assert await run.cursor() == (None if owed else str(len(run.site.log)))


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


async def _resource(store):
    async with store.factory() as db:
        return await db.get(models.Resource, store.resource)
