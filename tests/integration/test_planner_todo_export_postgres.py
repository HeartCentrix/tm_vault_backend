"""A downloaded Planner / To Do task comes with its description and checklist, in files a person can tell apart.

They are rows whose content is only in the store, in the containers "planner" and "todo"; the download looked in
the container of the files and counted every one of them as failed. Real selection and export, real database."""
import asyncio
import io
import json
from uuid import uuid4
import zipfile

import pytest

from shared import azure_storage, models
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from test_group_post_export_postgres import group, rw  # noqa: F401 (fixtures)

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("kind,task,part,ext,content", [
    ("planner", "PLANNER_TASK", "PLANNER_TASK_DETAILS", "T1:details", {"description": "Bring slides"}),
    ("todo", "TODO_TASK", "TODO_TASK_CHECKLIST", "T1:checklist", {"value": [{"displayName": "2%"}]}),
])
async def test_the_parts_of_a_task_are_in_the_download(store, group, rw, kind, task, part, ext, content):  # noqa: F811
    async with store.factory.begin() as s:
        (await s.get(models.Resource, store.resource)).type = models.ResourceType[kind.upper()]
    snapshot = await group.settled()
    body = json.dumps(content).encode()
    ids = [await group.row(snapshot, "T1", task, "Agenda", raw={"id": "T1", "title": "Agenda"}),
           await group.row(snapshot, ext, part, "Agenda (part)", body, taskId="T1")]
    container = azure_storage.azure_storage_manager.get_container_name(str(store.tenant), kind)
    group.blobs.objects = {(container, path): data for (_, path), data in group.blobs.objects.items()}
    sent = {}

    async def upload(container, path, data, **_):
        sent["zip"] = data
        return {"success": True}
    group.blobs.upload_blob = upload
    worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
    worker.worker_id, worker._export_semaphore = "test", asyncio.Semaphore(1)
    async with store.factory() as s:
        picked = await worker.fetch_snapshot_items(s, [str(snapshot)], [str(i) for i in ids])
        result = await worker.export_as_zip(s, picked, {"jobId": str(uuid4())}, {})
    z = zipfile.ZipFile(io.BytesIO(sent["zip"]))
    files = {n: json.loads(z.read(n)) for n in z.namelist()}
    assert (result["exported_count"], result["failed_count"]) == (2, 0)
    assert files[f"{kind}/{task}/Agenda T1.json"]["title"] == "Agenda"
    [name] = [n for n in files if n.startswith(f"{kind}/{part}/Agenda (part) T1")]
    assert files[name] == content and ":" not in name   # Windows refuses a file name with a colon
