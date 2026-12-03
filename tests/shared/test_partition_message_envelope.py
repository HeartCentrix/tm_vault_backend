"""Shard messages carry no id lists (TM scale A7): every consumer reads the ids from the claimed
snapshot_partitions row, and a list of every shard id hits RabbitMQ's frame limit at ~220x."""
import ast
import asyncio
import inspect
import os
from pathlib import Path

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared import message_bus as mb

ROOT = Path(__file__).resolve().parents[2]
ID_KEYS = {"chatIds", "folderIds", "driveIds", "channelIds", "categoryIds", "fileIds", "payload"}
BUILDERS = {name: getattr(mb, name) for name in (
    "create_chats_partition_message", "create_mail_partition_message", "create_sharepoint_partition_message",
    "create_groups_partition_message", "create_entra_partition_message", "create_onedrive_partition_message")}


def test_partition_messages_carry_no_id_lists():
    for name, build in BUILDERS.items():
        required = [k for k, p in inspect.signature(build).parameters.items() if p.default is p.empty]
        assert not ID_KEYS & set(build(**{k: "x" for k in required})), name


def test_every_builder_call_matches_its_signature():
    """Worker fan-out and the scheduler's stale-partition re-publish: a stale keyword is a TypeError
    the sweep swallows, so the shards it reset to QUEUED would never be re-published."""
    aliases = {"_mk_chats": "create_chats_partition_message", "_mk_mail": "create_mail_partition_message",
               "_mk_sp": "create_sharepoint_partition_message", "_mk_od": "create_onedrive_partition_message"}
    calls = 0
    for path in ("workers/backup-worker/main.py", "services/backup-scheduler/main.py"):
        for node in ast.walk(ast.parse((ROOT / path).read_text())):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                name = aliases.get(node.func.id, node.func.id)
                if name in BUILDERS:
                    inspect.signature(BUILDERS[name]).bind(**{kw.arg: None for kw in node.keywords})
                    calls += 1
    assert calls >= 9


def test_reconciler_republish_carries_no_id_lists():
    from shared import reconciler
    published = []

    class Bus:
        async def publish(self, queue, message, **kw):
            published.append(message)

    stats = reconciler.SweepStats()
    stats.requeue_payloads.append({"kind": "partition", "id": "p", "snapshot_id": "s", "partition_type": "CHATS",
                                   "partition_index": 0, "drive_id": None, "file_ids": ["f"],
                                   "payload": {"chat_ids": ["19:a"]}})
    assert asyncio.run(reconciler.republish_partition_messages(stats, message_bus=Bus())) == 1
    assert not ID_KEYS & set(published[0]) and published[0]["partitionId"] == "p"
