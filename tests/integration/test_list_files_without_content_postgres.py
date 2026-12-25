"""Files of SharePoint lists whose content the backup did not get: asked for again, or named when Microsoft said its last word."""
import httpx
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_site_run_finished_by_another_turn_postgres import run
from shared import models, provider_work
from shared.batch_rollup import snapshot_issue_details
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS

pytestmark = pytest.mark.integration
MASTER = "/sites/a/_catalogs/masterpage/Contoso.master"


class Library:
    """One list with one file. ``answer``: what Microsoft says when asked for its content."""

    def __init__(self, path, page_status):
        self.path, self.answer, self.asked = path, b"abc", 0
        self.file = {"Length": "3", "ETag": '"v1"', "UniqueId": "f", "UIVersionLabel": "1.0", "TimeCreated": "2026-01-01T00:00:00Z",
                     "ServerRelativeUrl": path, **({} if page_status is None else {"CustomizedPageStatus": page_status})}

    def install(self, site):
        catalog = "_catalogs" in self.path

        async def lists(site_id, *, strict_rest):
            return {"_site_web_url": "https://fixture.example/sites/a", "value": [{
                "id": "l1", "displayName": "Files", "list": {"template": "masterpagecatalog" if catalog else "documentlibrary"},
                "webUrl": f"https://fixture.example{self.path.rsplit('/', 1)[0]}", "_rest_base_type": 1,
                "_rest_signature": {"modified": "2026-01-01T00:00:00Z", "deleted": None, "count": 1}}]}

        async def items(host, url, list_id, **_):
            yield {"Id": 1, "GUID": "g", "FileRef": self.path, "FileLeafRef": self.path.rsplit("/", 1)[1], "FileSystemObjectType": 0,
                   "Modified": "2026-01-01T00:00:00Z", "FieldValuesAsText": {"owshiddenversion": "1"}, "File": self.file}

        async def people(*_):
            return []

        async def metadata(*_):
            return self.file

        async def content(*_, **__):
            self.asked += 1
            if isinstance(self.answer, Exception):
                raise self.answer
            yield self.answer
        site.get_sharepoint_site_lists, site.iter_sharepoint_list_items_via_rest, site.get_sharepoint_person_fields = lists, items, people
        site.get_sharepoint_file_metadata_via_rest, site.stream_sharepoint_file_via_rest = metadata, content
        return self


def _status(code):
    request = httpx.Request("GET", "https://fixture.example/x")
    return httpx.HTTPStatusError(str(code), request=request, response=httpx.Response(code, request=request))


@pytest.fixture
async def backup(run, store):
    async with store.factory.begin() as db:     # production fills a row's backend with a trigger
        for ddl in _NOTIFY_TRIGGER_STATEMENTS:
            if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                await db.execute(text(ddl))
        db.add(models.SystemConfig(id=1, active_backend_id=store.backend))
    runs = []

    async def go():
        """One whole backup of the site: a new restore point, settled as complete_snapshot does. (status, extra_data, content stored)"""
        if runs:
            fresh = await store.new_scope()
            object.__setattr__(run.scope, "snapshot_id", fresh.snapshot_id)
            async with store.factory.begin() as db:
                for row in await db.scalars(select(models.ProviderWork)):
                    await db.delete(row)
            async with store.factory.begin() as db:
                await provider_work.ensure_work(db, snapshot_id=fresh.snapshot_id, snapshot_token=0, job_token=0, continuation={"kind": "single"})
        runs.append(1)
        result = await run.turn()
        async with store.factory.begin() as db:
            snapshot = await db.get(models.Snapshot, run.scope.snapshot_id)
            extra = snapshot.extra_data or {}
            snapshot.status = (models.SnapshotStatus.PARTIAL if extra.get("degraded_reason") or result["files_failed"]
                               else models.SnapshotStatus.COMPLETED)
            row = (await db.execute(text("SELECT blob_path FROM snapshot_items_effective(CAST(:s AS uuid)) WHERE external_id = 'l1:1'"),
                                    {"s": str(snapshot.id)})).first()
            return snapshot.status.value, extra, bool(row and row[0])
    return go


@pytest.mark.parametrize("path,page_status,answer", [
    pytest.param("/sites/a/SiteAssets/logo.png", 1, httpx.ReadTimeout(""), id="site assets, no answer"),
    pytest.param("/sites/a/SiteAssets/logo.png", 1, _status(404), id="site assets, 404"),
    pytest.param(MASTER, 2, httpx.ReadTimeout(""), id="page design, no answer"),
    pytest.param(MASTER, 0, b"ab", id="page design, cut short"),
    pytest.param(MASTER, None, _status(503), id="page design, busy"),
])
async def test_a_file_that_was_not_read_is_asked_for_by_every_run_until_it_is_there(run, backup, path, page_status, answer):
    """The run was PARTIAL, but the list counted as read: the next run took over the row without content and was COMPLETED."""
    library = Library(path, page_status).install(run.site)
    library.answer = answer
    for _ in range(2):
        library.asked = 0
        status, extra, stored = await backup()
        assert (status, stored, library.asked > 0, "capture_gaps" in extra) == ("PARTIAL", False, True, False)
    library.answer = b"abc"
    assert (await backup())[::2] == ("COMPLETED", True)
    library.asked = 0
    assert (await backup())[::2] == ("COMPLETED", True) and library.asked == 0      # read once, as before


@pytest.mark.parametrize("page_status", [0, 2, None])
async def test_a_page_design_microsoft_lists_and_does_not_have_is_named_and_the_run_is_complete(run, backup, page_status):
    Library(MASTER, page_status).install(run.site).answer = _status(404)
    status, extra, stored = await backup()
    assert (status, stored) == ("COMPLETED", False)
    assert extra["capture_gaps"] == {"part_not_read_404": {"count": 1, "names": [MASTER]}}
    shown = snapshot_issue_details({"status": status, "capture_gaps": extra["capture_gaps"]}, None)
    assert [(r["side"], r["examples"], r["count"]) for r in shown["archiveItemErrors"]] == [("microsoft", [MASTER], 1)]
    assert "1 item refused or limited by Microsoft" in shown["exclusionSummary"]


async def test_an_untouched_template_is_left_out_without_a_word_as_before(run, backup):
    library = Library(MASTER, 1).install(run.site)
    library.answer = _status(404)
    status, extra, _ = await backup()
    assert status == "COMPLETED" and "capture_gaps" not in extra
