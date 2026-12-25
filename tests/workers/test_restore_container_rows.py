"""A ticked SharePoint library or site selects its folder and list rows too. They hold nothing to restore: a restore creates
folders together with their files. Each was counted as failed although nothing was missing (real site 2026-12-25: 1 restored,
1 failed). The export leaves them out; a restore does now as well, on every way through a job."""
import asyncio
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"
sys.path.insert(0, str(_DIR))
from shared import restore_passes  # noqa: E402

_spec = importlib.util.spec_from_file_location("restore_worker_containers", _DIR / "main.py")
rw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = rw
_spec.loader.exec_module(rw)

URL = "/sites/Finance/SiteAssets"


@pytest.fixture(autouse=True)
def _unbind():
    yield
    restore_passes.bind_job(None, None)


def _row(item_type, name, folder_path, *, snapshot="s1", external_id=None, **extra):
    return SimpleNamespace(id=uuid.uuid4(), item_type=item_type, name=name, folder_path=folder_path, snapshot_id=snapshot,
                           external_id=external_id or name, blob_path=None, is_deleted=False, tenant_id="t", extra_data=extra)


# Rows as the backup writes them: a library Graph lists as a drive, and one it does not (Site Assets, read as a list).
def _list(name, list_id, **extra):
    return _row("SHAREPOINT_LIST", name, "Finance/lists", external_id=list_id, web_url="https://x", **extra)


def _folder(name, *above):
    return _row("SHAREPOINT_FOLDER", name, "/".join(["Finance/lists/Site Assets/SiteAssets", *above]), list_id="assets",
                server_relative_url="/".join([URL, *above, name]), is_folder=True)


def _asset(name, *folders):
    return _row("SHAREPOINT_FILE", name, "/".join(["Finance/lists/Site Assets/SiteAssets", *folders]), list_id="assets",
                server_relative_url="/".join([URL, *folders, name]))


def _site():
    """(the real items of a site, its folder and list rows); every folder and list holds something."""
    real = [_row("FILE", "plan.docx", "Finance/lists/Documents/2026", snapshot="s0"), _asset("logo.png", "Brand", "Small"),
            # stored by an earlier backup, under the name the list had then
            _row("SHAREPOINT_LIST_ITEM", "Task", "Finance/lists/To do", list_id="tasks", typed_list_item=True)]
    return real, [_list("Documents", "docs"), _list("Site Assets", "assets"), _list("Tasks", "tasks"), _folder("Brand"),
                  _folder("Small", "Brand")]


def _job(monkeypatch, rows, restore_type="IN_PLACE", spec=None, status="QUEUED", refuse=()):
    """The whole job: (rows that reached a restore function, saved status, saved result, error)."""
    job = SimpleNamespace(status=rw.JobStatus[status], progress_pct=0, created_at=None, result=None)
    site = SimpleNamespace(id=uuid.uuid4(), type=SimpleNamespace(value="SHAREPOINT_SITE"), external_id="host,a,b", tenant_id="t", extra_data={})

    class Session:
        async def get(self, model, key):
            return {"Job": job, "Snapshot": SimpleNamespace(id=key, resource_id=uuid.UUID(int=len(str(key)))),
                    "Resource": site, "Tenant": SimpleNamespace(id="t")}[model.__name__]

        async def execute(self, *a, **k):
            return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: site, all=lambda: []), all=lambda: [])

        async def scalar(self, *a, **k):
            return None

        async def commit(self):
            pass
        rollback = commit

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False
    monkeypatch.setattr(rw, "async_session_factory", Session)
    worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
    worker.worker_id, worker.semaphore = "test", asyncio.Semaphore(1)
    reached, saved = [], {}

    async def fetch(*a, **k):
        return list(rows)

    async def noop(*a, **k):
        return None

    async def put(answer, graph, resource, item, **k):
        reached.append(item)
        if item.name in refuse or item.item_type in ("SHAREPOINT_LIST", "SHAREPOINT_FOLDER"):   # as the real one: "no captured content"
            raise RuntimeError("refused")
        return answer

    async def save(session, job_id, state, result=None, error_message=None):
        saved.update(status=state.value, result=result, error=error_message)

    async def failure(session, job_id, exc, **k):
        saved.update(status="FAILED", result=None, error=str(exc))
    worker.fetch_snapshot_items, worker.log_audit_event, worker.get_graph_client = fetch, noop, noop
    worker.update_job_status, worker.handle_restore_failure = save, failure
    worker._restore_file_to_sharepoint = lambda *a, **k: put(0, *a, **k)
    worker._restore_sharepoint_list_item = lambda *a, **k: put([], *a, **k)

    async def new_site(**k):
        return "host,new,site"
    if (spec or {}).get("newSiteName"):
        async def client(*a):
            return SimpleNamespace(create_communication_site=new_site)
        worker.get_graph_client = client
    try:
        asyncio.run(worker.process_restore_message({"jobId": str(uuid.uuid4()), "restoreType": restore_type, "spec": spec or {}}))
    except ValueError:
        pass        # saved as the job's error
    return reached, saved["status"], saved["result"], saved["error"]


TARGET = str(uuid.uuid4())
WAYS = [pytest.param("IN_PLACE", {}, "QUEUED", id="same site"),
        pytest.param("IN_PLACE", {"conflictMode": "OVERWRITE"}, "QUEUED", id="same site, overwrite"),
        pytest.param("IN_PLACE", {"newSiteName": "Copy"}, "QUEUED", id="new site"),
        pytest.param("IN_PLACE", {"targetResourceId": TARGET}, "QUEUED", id="other site"),
        pytest.param("CROSS_USER", {"targetResourceId": TARGET}, "QUEUED", id="other site, as cross user"),
        pytest.param("CROSS_RESOURCE", {"targetResourceId": TARGET}, "QUEUED", id="other site, as cross resource"),
        pytest.param("IN_PLACE", {}, "RUNNING", id="resumed after a worker restart")]


@pytest.mark.parametrize("restore_type, spec, status", WAYS)
def test_folder_and_list_rows_are_no_items(monkeypatch, restore_type, spec, status):
    real, containers = _site()
    reached, state, result, _ = _job(monkeypatch, [*containers, *real], restore_type, spec, status)
    assert (state, result["restored_count"], result["failed_count"], result["manual_actions"]) == ("COMPLETED", 3, 0, [])
    assert sorted(i.name for i in reached) == ["Task", "logo.png", "plan.docx"]


def test_two_sites_in_one_job(monkeypatch):
    real, containers = _site()
    more, others = _site()
    for row in [*more, *others]:
        row.snapshot_id = "another"
    _, state, result, _ = _job(monkeypatch, [*containers, *real, *others, *more])
    assert (state, result["restored_count"], result["failed_count"]) == ("COMPLETED", 6, 0)


def test_a_file_that_fails_still_counts(monkeypatch):
    real, containers = _site()
    _, state, result, _ = _job(monkeypatch, [*containers, *real], refuse=["logo.png"])
    assert (state, result["restored_count"], result["failed_count"]) == ("PARTIAL", 2, 1)
    assert [f["name"] for f in result["failed_items"]] == ["logo.png"] and result["manual_actions"] == []


@pytest.mark.parametrize("restore_type, spec, status", WAYS)
def test_an_empty_folder_or_list_is_named(monkeypatch, restore_type, spec, status):
    real, containers = _site()
    empty = [_folder("Old"), _folder("Older", "Old"), _list("Suppliers", "suppliers")]
    _, state, result, _ = _job(monkeypatch, [*containers, *empty, *real], restore_type, spec, status)
    assert (state, result["restored_count"], result["failed_count"]) == ("COMPLETED", 3, 0)
    assert result["manual_actions"] == [
        "3 folder(s), list(s) or channel(s) left out: this restore has no items under these paths, and does not create them "
        "empty (Finance/lists/Site Assets/SiteAssets/Old, Finance/lists/Site Assets/SiteAssets/Old/Older, Finance/lists/Suppliers)."]


def test_only_empty_folders_ticked_fails_and_names_them(monkeypatch):
    reached, state, _, error = _job(monkeypatch, [_folder(f"Old{n}") for n in range(7)], spec={"newSiteName": "Copy"})
    assert state == "FAILED" and reached == []
    assert error.startswith("7 folder(s), list(s) or channel(s) left out: ") and error.endswith("SiteAssets/Old4 and 2 more).")


@pytest.mark.parametrize("mark", ["hidden", "system", "is_catalog"])
def test_empty_lists_of_sharepoint_itself_are_not_named_but_a_folder_in_one_is(monkeypatch, mark):
    """Every site has some: TaxonomyHiddenList, appdata, Solution Gallery."""
    real, containers = _site()
    own = _list("Solution Gallery", "x", **{mark: True})
    _, state, result, _ = _job(monkeypatch, [*containers, own, *real])
    assert (state, result["failed_count"], result["manual_actions"]) == ("COMPLETED", 0, [])
    folder = _row("SHAREPOINT_FOLDER", "Mine", "Finance/lists/Solution Gallery", list_id="x", is_catalog=True,
                  server_relative_url="/sites/Finance/_catalogs/solutions/Mine")
    _, state, result, _ = _job(monkeypatch, [*containers, own, folder, *real])
    assert state == "COMPLETED" and "(Finance/lists/Solution Gallery/Mine)" in result["manual_actions"][0]


def test_a_folder_that_holds_only_untouched_template_files_is_not_empty(monkeypatch):
    """The rows of a gallery have one flat path; only their address tells the folder. The files have their own note."""
    gallery, url = "Finance/lists/Master Page Gallery", "/sites/Finance/_catalogs/masterpage/Display Templates"
    real, _ = _site()
    template = _row("SHAREPOINT_LIST_ITEM", "Control.html", gallery, list_id="gallery", server_relative_url=f"{url}/Control.html", ghosted=True,
                    file={"CustomizedPageStatus": 1})
    folder = _row("SHAREPOINT_FOLDER", "Display Templates", gallery, list_id="gallery", server_relative_url=url)
    _, state, result, _ = _job(monkeypatch, [folder, template, *real])
    assert (state, result["restored_count"], result["failed_count"], len(result["manual_actions"])) == ("COMPLETED", 3, 0, 1)
    assert "template file(s) left out" in result["manual_actions"][0]


def test_channel_rows_of_a_team(monkeypatch):
    rows = [_row("TEAMS_CHANNEL_INFO", "General", "channels/General"), _row("TEAMS_CHANNEL_INFO", "Quiet", "channels/Quiet"),
            _row("TEAMS_MESSAGE", "m1", "channels/General")]
    _, state, result, _ = _job(monkeypatch, rows)
    assert (state, result["restored_count"], result["failed_count"]) == ("COMPLETED", 0, 0)
    skipped, channel = result["manual_actions"]
    assert skipped.startswith("1 Teams message(s) skipped") and channel.endswith("(channels/Quiet).")
