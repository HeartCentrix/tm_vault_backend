"""Only the version observed around the transfer can become a resume receipt."""
from collections import Counter
from copy import deepcopy
import asyncio
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_resume_postgres import setup_worker, file_item
from shared import models

pytestmark = pytest.mark.integration


def install_metadata(env, source):
    batches = []

    async def urls(drive_id, ids, *, include_source_metadata=False):
        batches.append(list(ids))
        out = {}
        for key in ids:
            data = deepcopy(source[key])
            basic = ("https://download.invalid/" + key, data.get("size", 1024), "")
            out[key] = (*basic, data) if include_source_metadata else basic
        return out

    env.graph.get_download_urls_batch = urls
    return batches


@pytest.mark.parametrize("when", ["before_url", "during_stream"])
async def test_same_size_source_mutation_cannot_publish_download_receipt(store, bw, monkeypatch, when):
    item = file_item()
    env = await setup_worker(store, bw, monkeypatch, [item])
    source = {item["id"]: deepcopy(item)}
    install_metadata(env, source)
    streamed = []
    if when == "before_url":
        source[item["id"]]["eTag"] = "version-2"

    async def stream(**kwargs):
        streamed.append(True)
        source[item["id"]]["eTag"] = "version-2"
        return {"success": True, "content_sha256": "new-version-digest"}

    env.worker._stream_graph_to_backend = stream
    # One file, and it failed: the drive still fails (before_url now re-fetches first, so it fails as the
    # drive's only required file); either way no receipt is published for the moved version.
    with pytest.raises(bw.EnumerationFailed, match="source.*changed|required file content"):
        await env.run()
    assert bool(streamed) == (when == "during_stream")
    async with store.factory() as session:
        row = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == env.scope.snapshot_id))
        assert row.blob_path is None
        assert "onedrive_download_source" not in row.extra_data


@pytest.mark.parametrize("missing_at", ["before", "after"])
async def test_missing_version_captures_bytes_without_trusted_resume_marker(store, bw, monkeypatch, missing_at):
    item = file_item()
    env = await setup_worker(store, bw, monkeypatch, [item])
    source = {item["id"]: deepcopy(item)}
    batches = install_metadata(env, source)
    if missing_at == "before":
        source[item["id"]].pop("eTag")

    async def stream(**kwargs):
        if missing_at == "after":
            source[item["id"]].pop("eTag", None)
        return {"success": True, "content_sha256": "content-digest"}

    env.worker._stream_graph_to_backend = stream
    assert await env.run() == (1, 1024)
    async with store.factory() as session:
        row = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == env.scope.snapshot_id))
        assert row.blob_path
        assert "onedrive_download_source" not in row.extra_data
    assert await env.run() == (1, 1024)
    assert len(batches) == 4


async def test_verification_is_bounded_and_proven_resume_makes_no_graph_reads(store, bw, monkeypatch):
    items = [file_item(str(i)) for i in range(45)]
    env = await setup_worker(store, bw, monkeypatch, items)
    batches = install_metadata(env, {i["id"]: i for i in items})
    assert await env.run() == (45, 45 * 1024)
    # Earlier durable flushes can split proof batches; each source is still
    # read exactly once for its URL and once for its committed version proof.
    assert Counter(key for batch in batches for key in batch) == Counter({item["id"]: 2 for item in items})
    assert max(map(len, batches)) <= 20
    async with store.factory() as session:
        rows = (await session.scalars(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == env.scope.snapshot_id))).all()
        assert all(row.extra_data["onedrive_download_source"]["eTag"] == "version-1" for row in rows)
    before_resume = deepcopy(batches)
    assert await env.run() == (0, 0)
    assert batches == before_resume


@pytest.mark.parametrize("stage", ["prefetch", "serial", "stream", "verification"])
@pytest.mark.parametrize("kind", ["deferred", "budget", "cancelled", "ownership"])
async def test_download_control_flow_is_never_downgraded_to_missing_proof(store, bw, monkeypatch, stage, kind):
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import ProviderBudgetExhausted
    from shared.provider_work import ProviderWorkConflict
    failure = {"deferred": ProviderDeferred(None, 60), "budget": ProviderBudgetExhausted("deadline"),
               "cancelled": asyncio.CancelledError(), "ownership": ProviderWorkConflict("moved")}[kind]
    item = file_item()
    env = await setup_worker(store, bw, monkeypatch, [item])
    calls = []

    async def urls(drive_id, ids, *, include_source_metadata=False):
        calls.append(list(ids))
        if stage == "prefetch" or (stage == "verification" and len(calls) > 1):
            raise failure
        if stage == "serial":
            return {}
        return {item["id"]: ("https://download.invalid/file", 1024, "", item)}

    env.graph.get_download_urls_batch = urls
    env.graph.get_download_url = AsyncMock(side_effect=failure)
    if stage == "stream":
        env.worker._stream_graph_to_backend = AsyncMock(side_effect=failure)
    expected = bw.ChatCatalogueWorkLeaseMoved if kind == "ownership" else type(failure)
    with pytest.raises(expected) as raised:
        await env.run()
    if kind == "ownership":
        assert raised.value.__cause__ is failure
    elif kind != "cancelled":  # gather represents a cancelled child with a fresh sentinel.
        assert raised.value is failure
    if stage != "serial":
        env.graph.get_download_url.assert_not_awaited()
    async with store.factory() as session:
        row = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == env.scope.snapshot_id))
        assert row.blob_path is None


@pytest.mark.parametrize("failure", ["url_exhausted", "url_runtime", "url_transport", "stream_timeout", "stream_error"])
async def test_required_file_failure_cannot_be_certified_by_retry_enqueue(store, bw, monkeypatch, failure):
    env = await setup_worker(store, bw, monkeypatch, [file_item()])
    env.worker._enqueue_onedrive_retry = AsyncMock()
    if failure.startswith("url_"):
        env.graph.get_download_urls_batch = AsyncMock(return_value={})
        error = {"url_exhausted": bw.GraphRetryExhaustedError("exhausted"),
                 "url_runtime": RuntimeError("unrecognized source failure"),
                 "url_transport": OSError("transport failed")}[failure]
        env.graph.get_download_url = AsyncMock(side_effect=error)
    else:
        error = asyncio.TimeoutError() if failure == "stream_timeout" else OSError("stream failed")
        env.worker._stream_graph_to_backend = AsyncMock(side_effect=error)
    with pytest.raises(bw.EnumerationFailed, match="required file content"):
        await env.run()
    async with store.factory() as session:
        row = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == env.scope.snapshot_id))
        assert row.blob_path is None


async def test_file_edited_before_download_is_backed_up_at_its_current_version(store, bw, monkeypatch):
    """Rehearsal f96e548: a user edit between listing and download (sim download.version_changed)
    failed the file and left the drive PARTIAL for good: the rescue queue only accepts the listed
    version, which no longer exists. Fresh metadata proves the new version; back that up, as the
    next incremental would (b8f4b55 / 0929f59 failed it)."""
    from test_onedrive_resume_postgres import file_item as item
    env = await setup_worker(store, bw, monkeypatch, [item("file-1"), item("file-2")])
    source = {"file-1": deepcopy(item("file-1")), "file-2": deepcopy(item("file-2", eTag="version-2", size=2048))}
    install_metadata(env, source)
    streamed = {}

    async def get_download_url(drive_id, file_id, *, include_source_metadata=False):
        return f"https://download.invalid/{file_id}?fresh", source[file_id]["size"], "", deepcopy(source[file_id])

    async def stream(**kwargs):
        streamed[kwargs["download_url"]] = kwargs["expected_size"]
        return {"success": True, "content_sha256": "d"}

    env.graph.get_download_url = get_download_url
    env.worker._stream_graph_to_backend = stream
    assert await env.run() == (2, 1024 + 2048)
    assert streamed["https://download.invalid/file-2?fresh"] == 2048
    async with store.factory() as session:
        rows = {r.external_id: r for r in await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == env.scope.snapshot_id))}
    edited = rows["file-2"]
    assert edited.blob_path and edited.content_size == 2048
    assert edited.extra_data["raw"]["eTag"] == "version-2"
    assert edited.extra_data["onedrive_download_source"]["eTag"] == "version-2"


async def test_file_edited_mid_download_is_backed_up_at_its_current_version(store, bw, monkeypatch):
    """The CDN served the edited (longer) file: download_source_length_changed. The re-fetch sees
    the edit, so the new version is captured and the drive completes."""
    from test_onedrive_resume_postgres import file_item as item
    env = await setup_worker(store, bw, monkeypatch, [item("file-1")])
    source = {"file-1": deepcopy(item("file-1"))}
    install_metadata(env, source)
    streams = []

    async def stream(**kwargs):
        streams.append(kwargs["expected_size"])
        if len(streams) == 1:
            source["file-1"].update(eTag="version-2", size=2048)
            return {"success": False, "error": "ProviderReadError: provider read download_source_length_changed"}
        return {"success": True, "content_sha256": "d"}

    async def get_download_url(drive_id, file_id, *, include_source_metadata=False):
        return f"https://download.invalid/{file_id}?fresh", source[file_id]["size"], "", deepcopy(source[file_id])

    env.graph.get_download_url = get_download_url
    env.worker._stream_graph_to_backend = stream
    assert await env.run() == (1, 2048)
    assert streams == [1024, 2048]


async def test_refetch_waits_for_the_edit_to_reach_item_metadata(store, bw, monkeypatch):
    """Item metadata trails the CDN by a few seconds after an edit (rehearsal: two immediate
    re-fetches still saw the old size, the file failed). Each re-fetch waits first."""
    from test_onedrive_resume_postgres import file_item as item
    env = await setup_worker(store, bw, monkeypatch, [item("file-1")])
    monkeypatch.setattr(bw, "_ONEDRIVE_REFETCH_DELAY_S", 0.2, raising=False)
    install_metadata(env, {"file-1": deepcopy(item("file-1"))})
    failed_at, fetched_at = [], []

    async def stream(**kwargs):
        if not failed_at:
            failed_at.append(asyncio.get_running_loop().time())
            return {"success": False, "error": "ProviderReadError: provider read download_source_length_changed"}
        return {"success": True, "content_sha256": "d"}

    async def get_download_url(drive_id, file_id, *, include_source_metadata=False):
        fetched_at.append(asyncio.get_running_loop().time())
        return f"https://download.invalid/{file_id}?fresh", 1024, "", deepcopy(item(file_id))

    env.graph.get_download_url = get_download_url
    env.worker._stream_graph_to_backend = stream
    assert await env.run() == (1, 1024)
    assert fetched_at[0] - failed_at[0] >= 0.2


MALWARE_403 = ("Graph download HTTP 403 for eicar.txt: "
               "b'{\"error\":{\"code\":\"malwareDetected\",\"message\":\"Malware detected\"}}'")


@pytest.mark.parametrize("shape", ["raised", "returned"])
async def test_file_flagged_as_malware_is_skipped_not_failed(store, bw, monkeypatch, shape):
    """tmv-a 2026-12-11: SharePoint answers 403 malwareDetected to every download of a file it
    flagged (eicar.txt). Retrying never helps, so the file must not fail the drive (PARTIAL
    forever, delta cursor held, full re-read every run) or enter the retry queue."""
    from test_onedrive_resume_postgres import file_item as item
    env = await setup_worker(store, bw, monkeypatch, [item("file-1"), item("eicar.txt")])
    env.worker._enqueue_onedrive_retry = AsyncMock()

    async def stream(**kwargs):
        if kwargs["file_name"] != "eicar.txt":
            return {"success": True, "content_sha256": "d"}
        if shape == "raised":
            raise RuntimeError(MALWARE_403)
        return {"success": False, "error": f"RuntimeError: {MALWARE_403}"}

    env.worker._stream_graph_to_backend = stream
    assert await env.run() == (1, 1024)
    env.worker._enqueue_onedrive_retry.assert_not_awaited()
    async with store.factory() as session:
        rows = {r.external_id: r for r in await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == env.scope.snapshot_id))}
    assert rows["file-1"].blob_path and rows["eicar.txt"].blob_path is None


async def test_other_403_still_fails_the_file(store, bw, monkeypatch):
    from test_onedrive_resume_postgres import file_item as item
    env = await setup_worker(store, bw, monkeypatch, [item("file-1"), item("secret.txt")])
    env.worker._enqueue_onedrive_retry = AsyncMock()

    async def stream(**kwargs):
        if kwargs["file_name"] == "secret.txt":
            raise RuntimeError("Graph download HTTP 403 for secret.txt: b'{\"error\":{\"code\":\"accessDenied\"}}'")
        return {"success": True, "content_sha256": "d"}

    env.worker._stream_graph_to_backend = stream
    with pytest.raises(bw.OneDriveFilesPartlyFailed):
        await env.run()
    env.worker._enqueue_onedrive_retry.assert_awaited_once()
