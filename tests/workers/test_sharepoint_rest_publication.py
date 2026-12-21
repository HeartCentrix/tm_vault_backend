"""Exercise the actual row worker with storage and database seams controlled."""
from __future__ import annotations

import ast
import asyncio
from contextlib import asynccontextmanager
import hashlib
import logging
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Optional
import uuid

import httpx
import pytest
import secrets
os.environ.setdefault("JWT_SECRET", secrets.token_hex(32))
from shared.models import SnapshotItem


@pytest.fixture
def run_row():
    path = Path(__file__).parents[2] / "workers/backup-worker/main.py"
    tree = ast.parse(path.read_text())
    fn = next(n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "_backup_sp_rest_row")
    helpers = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ("_sp_row_version", "_sp_content_key", "_reusable_sp_copy", "_sp_fields_raw")]
    state = {"backend": uuid.uuid4(), "uploads": [], "rows": [], "db_fail": False, "metadata_calls": 0}
    stats = {k: 0 for k in ("rest_rows", "rest_fail", "rest_files_ok", "rest_bytes")}

    class Session:
        async def execute(self, stmt):
            if state["db_fail"]:
                raise RuntimeError("database unavailable")
            state["rows"].append(stmt.compile().params)
        async def commit(self):
            pass

    @asynccontextmanager
    async def session():
        yield Session()

    async def upload(**kwargs):
        state["uploads"].append(Path(kwargs["file_path"]).read_bytes())
        return {"success": True}

    ns = {"asyncio": asyncio, "hashlib": hashlib, "os": os, "uuid": uuid,
          "Any": Any, "Dict": Dict, "Optional": Optional,
          "Resource": object, "Tenant": object, "Snapshot": object, "GraphClient": object,
          "SnapshotItem": SnapshotItem, "async_session_factory": session,
          "upload_blob_with_retry_from_file": upload, "logger": logging.getLogger(__name__),
          "azure_storage_manager": SimpleNamespace(build_blob_path=lambda *args: "blob"),
          "_ONEDRIVE_SOURCE_REFETCHES": 2, "_ONEDRIVE_REFETCH_DELAY_S": 0,
          "record_sp_rest_failure": lambda stats, *args, **kwargs: (stats.update(rest_fail=stats['rest_fail'] + 1) or "failed")}
    # Execute the production method unchanged; replace only its external seams.
    exec(compile(ast.Module(body=[*helpers, fn], type_ignores=[]), str(path), "exec"), ns)

    async def run(*, metadata=None, chunks=(b"abc",), metadata_error=None, after=None, listed=None, previous=None, row=None,
                  metadata_seq=None, chunk_seq=None, file_rows=True):
        if metadata is None:
            metadata = {"Length": "3", "ETag": '"v1"', "UniqueId": "file", "UIVersionLabel": "1.0"}
        async def get_meta(*args):
            state["metadata_calls"] += 1
            if metadata_error:
                raise metadata_error
            if metadata_seq:
                return metadata_seq[min(state["metadata_calls"], len(metadata_seq)) - 1]
            return after if after is not None and state["metadata_calls"] > 1 else metadata
        async def stream(*args, **kwargs):
            state.setdefault("streams", []).append(kwargs.get("expected_size"))
            for chunk in (chunk_seq.pop(0) if chunk_seq else chunks):
                if isinstance(chunk, Exception):
                    raise chunk
                yield chunk
        worker = SimpleNamespace(worker_id="test", backup_semaphore=asyncio.Semaphore(1))
        await ns[fn.name](worker, resource=SimpleNamespace(id=uuid.uuid4()), tenant=SimpleNamespace(id=uuid.uuid4()),
            snapshot=SimpleNamespace(id=uuid.uuid4(), backend_id=state["backend"]), graph_client=SimpleNamespace(
                get_sharepoint_file_metadata_via_rest=get_meta, stream_sharepoint_file_via_rest=stream),
            shard=None, container="container", stats=stats, work={
                "row": {"Id": 1, "FileRef": "/sites/a/x", "FileLeafRef": "x", "FileSystemObjectType": 0,
                        **({"File": listed} if listed is not None else {}), **(row or {})},
                "previous": previous, "lst_id": "list", "list_display": "List", "site_id": "site", "site_label": "Site",
                "file_rows": file_rows,
                "sp_hostname": "tenant.sharepoint.com", "sp_site_web_url": "https://tenant.sharepoint.com/sites/a"})
        return state, stats
    return run, state, stats


async def test_metadata_error_is_failure_not_successful_metadata_only(run_row):
    run, state, stats = run_row
    await run(metadata_error=RuntimeError("denied"))
    assert stats["rest_fail"] == 1
    assert not state["uploads"]


async def test_truncated_download_never_uploaded(run_row):
    run, state, stats = run_row
    await run(chunks=(b"ab",))
    assert not state["uploads"]
    assert stats["rest_fail"] == 1


async def test_zero_byte_file_has_durable_empty_content(run_row):
    run, state, stats = run_row
    await run(metadata={"Length": "0", "ETag": '"v1"'}, chunks=())
    assert state["uploads"] == [b""]
    assert stats["rest_files_ok"] == 1
    assert state["rows"][0]["blob_path"] == "blob"


async def test_metadata_change_rejects_download(run_row):
    run, state, stats = run_row
    await run(after={"Length": "3", "ETag": '"v2"'})
    assert not state["uploads"]
    assert stats["rest_fail"] == 1


async def test_persist_failure_is_reported(run_row):
    run, state, stats = run_row
    state["db_fail"] = True
    await run()
    assert stats["rest_fail"] == 1
    assert stats["rest_files_ok"] == 0


async def test_valid_content_and_metadata_published(run_row):
    run, state, stats = run_row
    await run()
    assert stats["rest_fail"] == 0
    assert stats["rest_files_ok"] == 1
    receipt = state["rows"][0]
    assert receipt["content_hash"] == receipt["content_checksum"] == hashlib.sha256(b"abc").hexdigest()
    assert receipt["backend_id"] == state["backend"]


async def test_listed_file_identity_skips_the_first_metadata_request(run_row):
    # The list page's $expand=File carries the same identity (live: 181/181 files), so only
    # the post-download recheck reads metadata; the stored file metadata is that full recheck.
    run, state, stats = run_row
    await run(listed={"Length": "3", "ETag": '"v1"', "UniqueId": "file", "UIVersionLabel": "1.0"})
    assert state["metadata_calls"] == 1
    assert stats["rest_files_ok"] == 1 and len(state["uploads"]) == 1


async def test_listed_identity_that_changed_before_download_is_rejected(run_row):
    run, state, stats = run_row
    await run(listed={"Length": "3", "ETag": '"v0"', "UniqueId": "file", "UIVersionLabel": "0.9"})
    assert not state["uploads"] and stats["rest_fail"] == 1


async def test_row_without_a_usable_listed_identity_reads_metadata_first(run_row):
    run, state, stats = run_row
    await run(listed={"ETag": '"v1"'})  # no Length
    assert state["metadata_calls"] == 2 and stats["rest_files_ok"] == 1


async def test_restamped_file_with_unchanged_content_reuses_the_stored_copy(run_row):
    # Railway 2026-11-06: SharePoint re-stamped __siteIcon__ (item version moved, ContentTag's
    # content version did not) and the row worker downloaded it again. Reuse the stored blob.
    run, state, stats = run_row
    listed = {"Length": "3", "ETag": '"{F},24"', "ContentTag": "{F},24,3", "UniqueId": "f", "UIVersionLabel": "18.0"}
    previous = {"backend_id": uuid.uuid4(), "content_checksum": "h", "encryption_key_id": "key-v1",
                "backup_version": 2, "row_version": "f|23", "blob_path": "prior/blob", "content_hash": "h", "content_size": 3,
                "ghosted": False, "file": {**listed, "ETag": '"{F},23"', "ContentTag": "{F},23,3"}}
    await run(listed=listed, previous=previous)
    assert not state["uploads"] and state["metadata_calls"] == 0
    row = state["rows"][0]
    assert (row["blob_path"], row["content_hash"], row["content_size"]) == ("prior/blob", "h", 3)
    for field in ("backend_id", "content_checksum", "encryption_key_id", "backup_version"):
        assert row[field] == previous[field]
    assert row["metadata"]["file"] == listed          # the new version is what this restore point records
    assert stats["rest_reused"] == 1 and stats["rest_fail"] == 0


async def test_file_whose_content_version_moved_is_downloaded(run_row):
    run, state, stats = run_row
    listed = {"Length": "3", "ETag": '"v1"', "ContentTag": "{F},24,4", "UniqueId": "file", "UIVersionLabel": "1.0"}
    previous = {"row_version": "f|23", "blob_path": "prior/blob", "content_hash": "h", "content_size": 3,
                "ghosted": False, "file": {**listed, "ContentTag": "{F},23,3"}}
    await run(listed=listed, previous=previous)
    assert len(state["uploads"]) == 1 and state["rows"][0]["blob_path"] == "blob"


async def test_list_row_keeps_its_typed_column_values_from_the_same_page(run_row):
    """Restore needs typed values (person/lookup ids, ISO dates, numbers): FieldValuesAsText is display text
    (locale-formatted, person = display name). The page already carries them (no $select): store them bounded."""
    run, state, stats = run_row
    typed = {"Title": "Ship it", "AssignedToId": 12, "ReviewersId": [12, 13], "ProjectId": 4,
             "Website": {"Description": "Home", "Url": "https://x.example"}, "Amount": 1234.5,
             "DueDate": "2026-12-06T08:00:00Z", "Done": False,
             "Category": {"Label": "Ops", "TermGuid": "t-1", "WssId": 3}, "Tags": {"results": ["a", "b"]}}
    await run(row={**typed, "AssignedToStringId": "12", "Empty": None, "Huge": "x" * 10000,
                   "FieldValuesAsText": {"Title": "Ship it", "Amount": "1,234.5"},
                   "odata.etag": "\"3\"", "Author@odata.navigationLinkUrl": "x", "ContentTypeId": "0x01"})
    raw = state["rows"][0]["metadata"]["fields_raw"]
    assert raw == {**typed, "Tags": ["a", "b"]}
    assert state["rows"][0]["metadata"]["columns"] == {"Title": "Ship it", "Amount": "1,234.5"}


async def test_list_row_keeps_expanded_person_logins_next_to_their_ids(run_row):
    """The page expands person columns (EMail/Name/Title): restore to another site resolves people by login."""
    run, state, stats = run_row
    amit = {"EMail": "amit@x.example", "Name": "i:0#.f|membership|amit@x.example", "Title": "Amit S"}
    await run(row={"AssignedToId": 10, "AssignedTo": amit, "ReviewersId": [10], "Reviewers": [amit]})
    raw = state["rows"][0]["metadata"]["fields_raw"]
    assert raw["AssignedTo"] == amit and raw["Reviewers"] == [amit] and raw["AssignedToId"] == 10


async def test_list_row_read_without_person_logins_says_so_in_its_metadata(run_row):
    """A list whose person page failed is backed up without logins; restore to another site then notes it."""
    run, state, stats = run_row
    await run(row={"AssignedToId": 10, "_person_logins_unavailable": True})
    md = state["rows"][0]["metadata"]
    assert md["person_logins"] == "unavailable" and md["fields_raw"] == {"AssignedToId": 10}


@pytest.mark.parametrize("with_prior_file", [False, True])
async def test_custom_list_row_with_a_pseudo_file_keeps_typed_values(run_row, with_prior_file):
    run, state, stats = run_row
    listed = {"Length": "3", "ETag": '"v1"', "UniqueId": "pseudo-file", "ContentTag": "{F},1,1"}
    previous = {"blob_path": "old/pseudo", "content_size": 3, "file": listed} if with_prior_file else None
    await run(file_rows=False, listed=listed, metadata=listed, previous=previous, row={
        "FileRef": "/sites/a/Lists/Tasks/1_.000", "FileLeafRef": "1_.000",
        "Title": "Ship it", "Amount": 7, "FieldValuesAsText": {"Title": "Ship it", "Amount": "7"},
    })
    captured = state["rows"][0]
    assert captured["item_type"] == "SHAREPOINT_LIST_ITEM"
    assert captured["name"] == "Ship it"
    assert captured["metadata"]["typed_list_item"] is True
    assert captured["metadata"]["fields_raw"] == {"Title": "Ship it", "Amount": 7}
    assert captured["content_size"] == 0 and captured["blob_path"] is None
    assert not state["uploads"] and not state["metadata_calls"]
    assert stats["rest_rows"] == 1 and stats["rest_fail"] == 0


async def test_library_file_with_dot_000_extension_still_streams(run_row):
    run, state, stats = run_row
    await run(file_rows=True, row={"FileRef": "/sites/a/Docs/1_.000", "FileLeafRef": "1_.000"})
    assert state["uploads"] == [b"abc"] and stats["rest_files_ok"] == 1
    assert state["rows"][0]["item_type"] == "SHAREPOINT_FILE"
    assert "typed_list_item" not in state["rows"][0]["metadata"]


async def test_office_file_served_at_a_new_length_is_refetched_and_stored(run_row):
    # First real tenant (2026-12-06): SharePoint demotes properties into Office files on read, so a
    # list file listed at 3 B is served at 5 B; fresh metadata then agrees. Same retry as the library path.
    run, state, stats = run_row
    v1 = {"Length": "3", "ETag": '"v1"', "UniqueId": "file", "UIVersionLabel": "1.0"}
    v2 = {"Length": "5", "ETag": '"v1"', "UniqueId": "file", "UIVersionLabel": "1.0"}
    await run(metadata_seq=[v1, v2, v2], chunk_seq=[(b"abcde",), (b"abcde",)])
    assert state["streams"] == [3, 5]
    assert state["uploads"] == [b"abcde"] and stats["rest_fail"] == 0 and stats["rest_files_ok"] == 1
    assert state["rows"][0]["content_size"] == 5
