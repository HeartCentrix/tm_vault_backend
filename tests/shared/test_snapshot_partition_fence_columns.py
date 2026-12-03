"""Fence checks load a shard row on every checkpoint, renewal and write batch. They need its
lease and status, not its id lists: loading payload/file_ids made each shard turn cost the
square of its ids (TM scale finding A1)."""
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from sqlalchemy import select

from shared.models import SnapshotPartition


def test_a_plain_partition_load_leaves_the_id_lists_out():
    sql = str(select(SnapshotPartition))
    assert "payload" not in sql and "file_ids" not in sql
