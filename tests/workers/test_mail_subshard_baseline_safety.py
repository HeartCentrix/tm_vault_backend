"""Execute the real nested mail drain with fake Graph/DB seams.

The census covers dates a receivedDateTime bucket cannot see; replay keeps
changes during parallel body reads. No mirrored drain implementation here.
"""
from __future__ import annotations

import ast
import asyncio
import importlib.util
import pathlib
import sys
import uuid
from types import SimpleNamespace

import pytest

_PATH = pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("mail_baseline_safety_worker", _PATH)
_bw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _bw
_spec.loader.exec_module(_bw)
_TREE = ast.parse(_PATH.read_text())
from shared.mail_turn_resume import drop_mail_rows  # noqa: E402


def _message(mid, subject=None):
    return {"id": mid, "subject": subject or mid, "body": {"content": "body"},
            "parentFolderId": "folder"}


class Graph:
    GRAPH_URL = "https://graph.example/v1.0"

    def __init__(self, *, fail_bucket=False, fail_get=False, expired=False):
        self.fail_bucket, self.fail_get, self.expired = fail_bucket, fail_get, expired
        self.calls, self.gets = [], []
        self.bucket_calls = 0

    async def _iter_pages(self, url, params=None, headers=None):
        self.calls.append((url, params, headers))
        if url == "saved" and self.expired:
            raise RuntimeError("410 resyncRequired")
        if url in ("baseline", "saved"):
            yield {"value": [{"id": "historical"}, _message("bucket", "changed bucket"),
                             {"id": "deleted", "deleted": {"state": "deleted"}},
                             {"id": "doomed", "@removed": {}}],
                   "@odata.deltaLink": "final"}
        elif url.endswith("/delta"):
            yield {"value": [{"id": mid} for mid in ("bucket", "draft", "historical", "doomed")],
                   "@odata.deltaLink": "baseline"}
        else:
            self.bucket_calls += 1
            n = self.bucket_calls
            await asyncio.sleep(0)
            if self.fail_bucket and n == 1:
                raise RuntimeError("bucket interrupted")
            yield {"value": [_message("bucket"), _message("doomed")]}

    async def _get(self, url, params=None):
        mid = url.rsplit("/", 1)[-1]
        self.gets.append(mid)
        if self.fail_get and mid == "draft":
            raise RuntimeError("GET failed")
        return _message(mid, "updated " + mid)


async def _run(graph, *, saved=None, fail_persist=False, fail_cleanup=False, fail_replay=False, shard=True,
               earlier=None, small=False, part_read=None):
    worker = _bw.BackupWorker.__new__(_bw.BackupWorker)
    worker.worker_id = "test"
    checkpoints, writes, deletes, stored = [], [], [], {}

    async def checkpoint(*args):
        checkpoints.append(args)

    worker._upsert_mail_folder_delta = checkpoint

    async def persist(messages, folder, *, replace_existing=False):
        await asyncio.sleep(0)
        if fail_persist or (fail_replay and replace_existing):
            raise RuntimeError("persist failed")
        writes.extend(m["id"] for m in messages)
        for m in messages:
            if replace_existing or m["id"] not in stored:
                stored[m["id"]] = m
        return len(messages), len(messages) * 100

    resource_row = SimpleNamespace(extra_data={})
    recorded, with_deletions = [], []

    async def record(session, snapshot_id, fid, *, token, rows, fresh, deletions=False):
        (with_deletions if deletions else recorded).append((fid, token, rows, fresh))

    pages_recorded = []

    async def record_page(session, snapshot_id, fid, *, next_link, rows, fresh):
        pages_recorded.append((fid, next_link, rows, fresh, sorted(stored)))

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, model, pk):
            return resource_row if model is _bw.Resource else None

        async def commit(self):
            pass

        async def execute(self, statement, params):
            if fail_cleanup:
                raise RuntimeError("tombstone cleanup failed")
            deletes.append((str(statement), params))
            for mid in params["ids"]:
                stored.pop(mid, None)

    env = dict(vars(_bw))
    env.update({
        "self": worker, "graph_client": graph, "user_id": "user", "mail_select": "id,subject,body",
        "mail_existing_tokens": {"folder": saved} if saved else {}, "mail_new_tokens": {},
        "folder_tree": {"folder": "/Inbox"},
        "folder_tree_full": {"folder": {"sizeInBytes": 10 if small else 300}},
        "mail_sem": asyncio.Semaphore(3), "_mail_streaming_enabled": True,
        "_stream_persist_folder_items": persist, "async_session_factory": Session,
        "_mail_persist_db_gate": lambda: asyncio.Semaphore(1),
        "test_stored": stored, "test_deletes": deletes,
        "resource": SimpleNamespace(id=uuid.uuid4()), "snapshot": SimpleNamespace(id=uuid.uuid4()),
        "mail_progress": {"folders_done": 0, "msgs": 0}, "mail_folder_ids": ["folder"],
        "user_label_mail": "user", "_mail_folders_drained_ok": set(), "_running_as_mail_shard": shard,
        "_mail_folders_token_evicted": set(), "mail_tombstoned_ids": set(),
        "_mail_drained_earlier": earlier or {}, "_mail_resumed_paths": [],
        "record_folder_drained": record, "test_recorded": recorded, "test_with_deletions": with_deletions,
        "_mail_later_turn": False, "drop_mail_rows": drop_mail_rows,
        "_mail_part_read": part_read or {}, "record_folder_page": record_page, "test_pages": pages_recorded,
        "settings": SimpleNamespace(MAIL_INTRA_FOLDER_SUBSHARD_ENABLED=True,
            MAIL_INTRA_FOLDER_MIN_BYTES=128, MAIL_INTRA_FOLDER_INCREMENTAL_JUMP_BYTES=128,
            MAIL_INTRA_FOLDER_TARGET_BYTES=200, MAIL_INTRA_FOLDER_MAX_SUBSHARDS=4),
    })
    names = {"_rehydrate_bare_mail", "_drain_one_folder"}
    functions = [n for n in ast.walk(_TREE) if isinstance(n, ast.AsyncFunctionDef) and n.name in names]
    wrapper = ast.parse("def build():\n    _mail_persisted_total = 0\n    _mail_persisted_bytes = 0\n").body[0]
    wrapper.body.extend(functions)
    wrapper.body.append(ast.Return(value=ast.Name(id="_drain_one_folder", ctx=ast.Load())))
    module = ast.fix_missing_locations(ast.Module(body=[wrapper], type_ignores=[]))
    exec(compile(module, str(_PATH), "exec"), env)
    rows = await env["build"]()("folder")
    return rows, env, checkpoints, writes


def test_full_subshards_reconcile_census_and_replay_changes():
    graph = Graph()
    rows, env, checkpoints, writes = asyncio.run(_run(graph))
    assert {r[2] for r in rows} == {"bucket", "draft", "historical"}
    assert next(r for r in rows if r[2] == "historical")[1] == "updated historical"
    assert graph.bucket_calls == 2
    assert {"draft", "historical"}.issubset(graph.gets)
    assert env["mail_tombstoned_ids"] == {"deleted", "doomed"}
    assert env["mail_new_tokens"] == {"folder": "final"}
    assert env["_mail_folders_drained_ok"] == {"folder"}
    assert not checkpoints and [r[1] for r in env["test_with_deletions"]] == ["final"]
    assert writes.count("bucket") == 2, "persist once for the buckets, once for the newer delta"
    assert "deleted" not in writes
    assert "deleted" not in graph.gets and "doomed" not in graph.gets
    assert set(env["test_stored"]) == {"bucket", "draft", "historical"}
    assert env["test_stored"]["bucket"]["subject"] == "changed bucket"
    sql, params = env["test_deletes"][0]
    assert "snapshot_id = :sid" in sql and "EMAIL_ATTACHMENT" in sql
    assert params == {"sid": env["snapshot"].id, "ids": ["deleted", "doomed"]}
    assert graph.calls[0][0].endswith("/delta")
    assert graph.calls[-1][0] == "baseline"
    for url, params, headers in graph.calls:
        if url.endswith("/delta") or url in ("baseline", "saved"):
            assert "$top" not in (params or {})
        assert headers == _bw.mail_delta_request_headers()


@pytest.mark.parametrize("failure", ["bucket", "get", "persist"])
def test_failed_subshard_never_advances_cursor_or_fingerprint(failure):
    graph = Graph(fail_bucket=failure == "bucket", fail_get=failure == "get")
    _, env, checkpoints, _ = asyncio.run(_run(graph, fail_persist=failure == "persist"))
    assert not env["mail_new_tokens"]
    assert not checkpoints and not env["test_recorded"] and not env["test_with_deletions"]
    assert not env["_mail_folders_drained_ok"]
    assert not any(url == "baseline" for url, _, _ in graph.calls)


def test_incremental_large_folder_resumes_saved_delta():
    graph = Graph()
    rows, env, checkpoints, writes = asyncio.run(_run(graph, saved="saved"))
    assert [url for url, _, _ in graph.calls] == ["saved"]
    assert [r[2] for r in rows] == ["historical", "bucket"]
    assert env["mail_tombstoned_ids"] == {"deleted", "doomed"}
    assert not checkpoints and [r[1] for r in env["test_with_deletions"]] == ["final"]


def test_expired_cursor_reboots_once_with_complete_subshards():
    graph = Graph(expired=True)
    rows, env, checkpoints, _ = asyncio.run(_run(graph, saved="saved"))
    assert env["_mail_folders_token_evicted"] == {"folder"}
    assert [url for url, _, _ in graph.calls].count("saved") == 1
    assert {r[2] for r in rows} == {"bucket", "draft", "historical"}
    assert not checkpoints and [r[1] for r in env["test_with_deletions"]] == ["final"]


@pytest.mark.parametrize("failure", ["cleanup", "replay"])
def test_failed_final_replay_or_tombstone_cleanup_keeps_old_cursor(failure):
    _, env, checkpoints, _ = asyncio.run(_run(
        Graph(), fail_cleanup=failure == "cleanup", fail_replay=failure == "replay",
    ))
    assert not checkpoints and not env["test_recorded"] and not env["test_with_deletions"]
    assert not env["mail_new_tokens"]
    assert not env["_mail_folders_drained_ok"]


@pytest.mark.parametrize("message, expected", [
    ({"type": "FULL"}, True),
    ({"forceFullBackup": True}, True),
    ({"type": "FULL", "partitionFilter": {"folderIds": ["folder"]}}, False),
    ({"forceFullBackup": True, "partitionFilter": {"folderIds": ["folder"]}}, False),
    ({"type": "INCREMENTAL"}, False),
])
def test_only_coordinator_clears_full_backup_cursors(message, expected):
    # Evaluate the actual guard around the USER_MAIL clear, not a copied condition.
    guard = next(n for n in ast.walk(_TREE) if isinstance(n, ast.If)
                 and any(isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)
                         and c.func.attr == "_should_clear_mail_deltas"
                         for c in ast.walk(n.test)))
    expression = ast.Expression(body=guard.test)
    assert bool(eval(compile(expression, str(_PATH), "eval"), {
        "message": message, "self": _bw.BackupWorker.__new__(_bw.BackupWorker),
    })) is expected


def test_replay_replaces_only_current_email_rows_in_same_transaction():
    calls = []

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def execute(self, statement, params):
            calls.append(("delete", self, str(statement), params))

    async def bulk(session, rows):
        calls.append(("insert", session, rows))

    async def bodies(*args):
        pass

    env = dict(vars(_bw))
    sid = uuid.uuid4()
    env.update({"snapshot": SimpleNamespace(id=sid), "tenant": SimpleNamespace(id=uuid.uuid4()),
                "resource": SimpleNamespace(id=uuid.uuid4()), "_mail_body_stamp": "stamp",
                "_mail_body_shard": None, "_mail_body_container": "email", "_mail_body_breaker": None,
                "user_id": "user", "async_session_factory": Session,
                "_mail_persist_db_gate": lambda: asyncio.Semaphore(1),
                "_bulk_upsert_snapshot_items": bulk, "_bulk_upsert_mail_message_bodies": bodies})
    fn = next(n for n in ast.walk(_TREE) if isinstance(n, ast.AsyncFunctionDef)
              and n.name == "_stream_persist_folder_items")
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(_PATH), "exec"), env)
    asyncio.run(env["_stream_persist_folder_items"]([_message("changed")], "/Inbox", replace_existing=True))
    assert [c[0] for c in calls] == ["delete", "insert"]
    assert calls[0][1] is calls[1][1]
    assert "snapshot_id = :sid" in calls[0][2] and "item_type = 'EMAIL'" in calls[0][2]
    assert calls[0][3] == {"sid": sid, "ids": ["changed"]}


@pytest.mark.parametrize("shard,copy_capture,checkpointed", [
    (False, False, False),  # COPY_WORK_ENABLED=false whole-resource run: final gate only
    (False, True, True),    # copy capture: the checkpoint is staged on the snapshot
    (True, False, False),   # shard: a second turn could not see the deletions this one saw
])
def test_mid_drain_cursor_checkpoint_only_with_copy_work(shard, copy_capture, checkpointed):
    """Copy work off: a whole-resource run wrote each drained folder's deltaLink straight into
    mail_folder_delta mid-drain. If it then dies it is FAILED (stale sweep) or never-a-prior
    (provider budget), so the next run carries from the older prior but resumes from the moved
    cursor: the dead run's messages reach no later restore point."""
    leaf = _bw._COPY_CAPTURE_LEAF.set({"snapshot_id": "s", "partition_id": None, "resource_id": "r"}
                                      if copy_capture else None)
    try:
        _, env, checkpoints, _ = asyncio.run(_run(Graph(), saved="saved", shard=shard))
    finally:
        _bw._COPY_CAPTURE_LEAF.reset(leaf)
    assert bool(checkpoints) is checkpointed
    assert env["mail_new_tokens"] == {"folder": "final"}, "the final gate still gets the cursor"
    assert env["_mail_folders_drained_ok"] == {"folder"}


# ── A resumed turn does not re-read a folder this snapshot already stored ───────────────────────

@pytest.mark.parametrize("fresh", [True, False])
def test_resumed_turn_reports_a_stored_folder_as_before_and_reads_nothing(fresh):
    graph = Graph()
    rows, env, checkpoints, writes = asyncio.run(_run(
        graph, saved="saved", earlier={"folder": {"token": "turn-1", "rows": 3, "fresh": fresh}}))
    assert rows == [] and graph.calls == [] and writes == [] and not checkpoints
    assert env["mail_new_tokens"] == {"folder": "turn-1"}          # the cursor the earlier turn earned
    assert env["_mail_folders_drained_ok"] == {"folder"}
    assert ("folder" in env["mail_existing_tokens"]) is not fresh   # a fresh read stays a fresh read
    assert env["_mail_resumed_paths"] == ["/Inbox"]                  # its attachment work is re-queued


def test_clean_drain_is_recorded_for_the_next_turn():
    _, env, _, _ = asyncio.run(_run(Graph(), small=True))
    assert env["test_recorded"] == [("folder", "baseline", 4, True)]


def test_drain_that_saw_deletions_is_read_again_next_turn():
    _, env, _, _ = asyncio.run(_run(Graph()))
    assert env["mail_tombstoned_ids"] and env["test_recorded"] == []
    assert env["test_with_deletions"] == [("folder", "final", 3, True)]   # its cursor, for the turn that closes the run


def test_copy_protocol_keeps_its_own_checkpoints_and_the_record():
    token = _bw._COPY_CAPTURE_LEAF.set({"snapshot_id": "s", "partition_id": None, "resource_id": "r"})
    try:
        _, env, checkpoints, _ = asyncio.run(_run(Graph(), small=True))
    finally:
        _bw._COPY_CAPTURE_LEAF.reset(token)
    assert len(checkpoints) == 1
    assert env["test_recorded"] == [("folder", "baseline", 4, True)]


# ── A pause inside a folder resumes from the next page, not the folder's first ──────────────────

class PagedGraph(Graph):
    """A small folder's plain delta walk: three pages, nextLink "next-1", "next-2", then the deltaLink."""
    def __init__(self, refuse=None, status=400):
        super().__init__()
        self.refuse, self.status = refuse, status

    async def _iter_pages(self, url, params=None, headers=None):
        self.calls.append((url, params, headers))
        if url == self.refuse:
            import httpx
            raise httpx.HTTPStatusError("refused", request=httpx.Request("GET", "https://g"),
                                        response=httpx.Response(self.status))
        start = int(url.rsplit("-", 1)[1]) if url.startswith("next-") else 0
        for i in range(start, 3):
            page = {"value": [_message(f"m{i}")]}
            page["@odata.nextLink" if i < 2 else "@odata.deltaLink"] = f"next-{i + 1}" if i < 2 else "final"
            yield page


def test_each_next_page_is_recorded_once_every_page_before_it_is_stored():
    """Shared inbox, tmv-a 2026-12-10: a restart 220k messages into one folder read all 220k again."""
    _, env, _, _ = asyncio.run(_run(PagedGraph(), small=True))
    assert env["test_pages"] == [("folder", "next-1", 1, True, ["m0"]), ("folder", "next-2", 2, True, ["m0", "m1"])]
    assert env["test_recorded"] == [("folder", "final", 3, True)]


def test_a_part_read_folder_resumes_at_its_saved_page_and_counts_earlier_rows():
    graph = PagedGraph()
    rows, env, _, _ = asyncio.run(_run(graph, small=True,
                                       part_read={"folder": {"next": "next-2", "rows": 2, "fresh": True}}))
    assert [c[0] for c in graph.calls] == ["next-2"]
    assert [r[2] for r in rows] == ["m2"]
    assert env["test_recorded"] == [("folder", "final", 3, True)]
    assert env["_mail_resumed_paths"] == ["/Inbox"]      # earlier pages' attachment work is re-queued


def test_a_refused_saved_page_reads_the_folder_from_its_start():
    graph = PagedGraph(refuse="next-2")
    rows, env, _, _ = asyncio.run(_run(graph, small=True,
                                       part_read={"folder": {"next": "next-2", "rows": 2, "fresh": True}}))
    assert [c[0] for c in graph.calls] == ["next-2", f"{graph.GRAPH_URL}/users/user/mailFolders/folder/messages/delta"]
    assert env["test_recorded"] == [("folder", "final", 3, True)]   # this turn's rows only, not 2 + 3


def test_a_throttled_saved_page_fails_the_folder_and_keeps_the_place():
    graph = PagedGraph(refuse="next-2", status=503)
    _, env, _, _ = asyncio.run(_run(graph, small=True,
                                    part_read={"folder": {"next": "next-2", "rows": 2, "fresh": True}}))
    assert [c[0] for c in graph.calls] == ["next-2"] and env["test_recorded"] == [] and env["test_pages"] == []
