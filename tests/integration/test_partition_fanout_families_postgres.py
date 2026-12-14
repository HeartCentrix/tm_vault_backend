"""Partition fan-outs on one snapshot.

A partitioned team's shard 0 backs up the team site, and a site big enough to partition fanned its
drives out from partition_index 0 on the same snapshot as the channel shards: uq_snap_partition
refused it ("team site not captured: IntegrityError") and the team settled PARTIAL on every run.
And no fan-out was idempotent although each docstring said so: a resumed coordinator turn fanned
out again and raised IntegrityError."""

import pytest
from sqlalchemy import text

import test_chat_catalogue_postgres as _catalogue
import test_copy_worker_handoff_postgres as _handoff
from shared import models

store = _catalogue.store
bw = _handoff.bw

pytestmark = pytest.mark.integration

FANOUTS = {
    "onedrive": ("_fanout_onedrive_partitions",
                 dict(drive_id="d", file_items=[{"id": "f1", "size": 10}, {"id": "f2", "size": 10}])),
    "mail": ("_fanout_mail_partitions", dict(folder_ids=["a", "b"], folder_tree=None)),
    "chats": ("_fanout_chats_partitions", dict(chat_ids=["a", "b", "c"])),
    "sharepoint": ("_fanout_sharepoint_partitions", dict(drives=[{"id": "a"}, {"id": "b"}])),
    "groups": ("_fanout_groups_partitions", dict(channels=[{"id": "a"}, {"id": "b"}], team_id="t")),
    "entra": ("_fanout_entra_partitions", dict(categories=["USERS", "GROUPS"], directory_id="dir")),
}


async def _setup(store, bw, monkeypatch):
    scope = await store.new_scope()
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        snapshot.extra_data = {}
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        resource = await session.get(models.Resource, store.resource)
        tenant = await session.get(models.Tenant, store.tenant)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    published = []

    async def publish(queue, message, **kwargs):
        published.append(message["partitionId"])
    monkeypatch.setattr(bw.message_bus, "publish", publish)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "fanout"

    def run(kind):
        return getattr(worker, FANOUTS[kind][0])(
            snapshot=snapshot, resource=resource, tenant=tenant, job_id=snapshot.job_id, **FANOUTS[kind][1])
    return snapshot, published, run


async def _rows(store, snapshot_id):
    async with store.factory() as session:
        return (await session.execute(text(
            "SELECT id::text, partition_type, partition_index, status FROM snapshot_partitions "
            "WHERE snapshot_id = :sid ORDER BY partition_index"), {"sid": str(snapshot_id)})).all()


async def test_team_site_shards_join_the_channel_shards_on_one_snapshot(store, bw, monkeypatch):
    snapshot, published, run = await _setup(store, bw, monkeypatch)
    await run("groups")
    await run("sharepoint")   # shard 0 of the team partitions the team site

    rows = await _rows(store, snapshot.id)
    assert [r.partition_type for r in rows] == ["GROUPS_CHANNELS"] * 2 + ["SHAREPOINT_DRIVES"] * 2
    assert len({r.partition_index for r in rows}) == 4
    assert sorted(published) == sorted(r.id for r in rows)


@pytest.mark.parametrize("kind", sorted(FANOUTS))
async def test_a_resumed_fanout_republishes_only_unclaimed_shards(store, bw, monkeypatch, kind):
    snapshot, published, run = await _setup(store, bw, monkeypatch)
    await run(kind)
    first = await _rows(store, snapshot.id)
    async with store.factory.begin() as session:   # shard 0 was claimed, its message is spent
        await session.execute(text("UPDATE snapshot_partitions SET status = 'IN_PROGRESS' WHERE id = :id"),
                              {"id": first[0].id})
    published.clear()

    await run(kind)   # the coordinator turn is redelivered

    assert [r.id for r in await _rows(store, snapshot.id)] == [r.id for r in first]
    assert published == [r.id for r in first[1:]]
