"""A Planner restore needs the plan's buckets (a task's bucketId names a bucket of the OLD plan): the
backup keeps each as a PLANNER_BUCKET row. Runs the production ``_backup_planner`` (extracted from
main.py) with a fake Graph, blob store and session."""
import ast
import asyncio
import hashlib
import json
import time
import uuid
from pathlib import Path
from types import MethodType, SimpleNamespace
from typing import Dict, List

import shared.item_reuse as item_reuse
from shared.capture_gaps import CaptureGaps

MAIN = Path(__file__).parents[2] / "workers/backup-worker/main.py"


class Graph:
    async def get_planner_plans_for_group(self, group):
        return {"value": [{"id": "P1", "title": "Launch"}]}

    async def get_planner_buckets(self, plan_id):
        return {"value": [{"id": "B1", "name": "Doing", "orderHint": "8585 !", "planId": plan_id}]}

    async def get_planner_tasks(self, plan_id=None):
        return {"value": [{"id": "T1", "title": "ship", "bucketId": "B1"}]}

    async def get_planner_task_details(self, task_id):
        return {"id": task_id, "description": "d"}


class _Prior:
    @staticmethod
    async def load(*a):
        return _Prior()

    def blob(self, *a):
        return None

    async def point_if_unchanged(self, *a):
        return None


def test_planner_backup_captures_buckets(monkeypatch):
    monkeypatch.setattr(item_reuse, "PriorItems", _Prior)
    added = []

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        def add_all(self, rows):
            added.extend(rows)

        async def commit(self):
            pass

    async def upload(container, path, data, shard, **kwargs):
        return {"success": True}

    tree = ast.parse(MAIN.read_text())
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "_backup_planner")
    ns = dict(CaptureGaps=CaptureGaps, asyncio=asyncio, json=json, hashlib=hashlib, uuid=uuid, time=time, Dict=Dict, List=List,
              GraphClient=object, Resource=object, Snapshot=object, Tenant=object, SnapshotItem=SimpleNamespace,
              async_session_factory=Session, upload_blob_with_retry=upload,
              azure_storage_manager=SimpleNamespace(get_shard_for_resource=lambda *a: None,
                                                    get_container_name=lambda *a: "c",
                                                    build_blob_path=lambda *parts: "/".join(map(str, parts))))
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(MAIN), "exec"), ns)
    worker = SimpleNamespace(worker_id="test")
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="g")
    snapshot = SimpleNamespace(id=uuid.uuid4(), delta_tokens_json=None)
    out = asyncio.run(MethodType(ns["_backup_planner"], worker)(
        Graph(), resource, snapshot, SimpleNamespace(id=uuid.uuid4()), "g1"))
    buckets = [r for r in added if r.item_type == "PLANNER_BUCKET"]
    assert len(buckets) == 1 and buckets[0].external_id == "B1" and buckets[0].name == "Doing"
    assert buckets[0].extra_data == {"raw": {"id": "B1", "name": "Doing", "orderHint": "8585 !", "planId": "P1"},
                                     "planId": "P1"}
    assert out["item_count"] == 4 and not snapshot.delta_tokens_json
