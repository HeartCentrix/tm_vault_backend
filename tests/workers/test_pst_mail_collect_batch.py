"""P3: with bodies in the blob store, collecting a mail PST group is one body GET per message.
The mail writer collects a batch at a time (as the MBOX/EML exporter does), keeping item order
and the failed/skipped counts exactly as the one-by-one loop had them."""
from __future__ import annotations

import asyncio
import pathlib
import sys
from types import SimpleNamespace

_WORKER_DIR = pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))

from pst_writers.base import IntentionalSkip  # noqa: E402
from pst_writers.mail import MailPstWriter  # noqa: E402


async def test_mail_pst_collects_in_parallel_batches_in_order(monkeypatch, tmp_path):
    state = {"now": 0, "peak": 0}

    async def collect(self, item, shard, container):
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
        await asyncio.sleep(0.01)
        state["now"] -= 1
        if item.external_id == "skip":
            raise IntentionalSkip("deliberate")
        if item.external_id == "bad":
            raise RuntimeError("body unavailable")
        return None if item.external_id == "none" else {"id": item.external_id}

    converted = []

    async def fake_convert(kind, items, path, **kwargs):
        converted.append([i["id"] for i in items])
        path.write_bytes(b"pst")
        return len(converted[-1])

    monkeypatch.setattr(MailPstWriter, "_collect_graph_item", collect)
    import shared.pstwriter_cli as cli
    monkeypatch.setattr(cli, "convert_to_pst", fake_convert)
    ids = [f"m{i}" for i in range(40)] + ["skip", "bad", "none"]
    group = SimpleNamespace(items=[SimpleNamespace(external_id=i, extra_data={"raw": {}, "raw_in_blob": i == "m3"})
                                   for i in ids], key="g", pst_filename="g.pst")
    result = await MailPstWriter().write(group, tmp_path)
    assert state["peak"] > 1
    assert converted == [[f"m{i}" for i in range(40)]]
    assert (result.failed_count, result.skipped_count) == (2, 1)


async def test_a_group_without_body_in_blob_rows_collects_one_at_a_time_as_before(monkeypatch, tmp_path):
    state = {"now": 0, "peak": 0}

    async def collect(self, item, shard, container):
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
        await asyncio.sleep(0.005)
        state["now"] -= 1
        return {"id": item.external_id}

    async def fake_convert(kind, items, path, **kwargs):
        path.write_bytes(b"pst")
        return len(list(items))

    monkeypatch.setattr(MailPstWriter, "_collect_graph_item", collect)
    import shared.pstwriter_cli as cli
    monkeypatch.setattr(cli, "convert_to_pst", fake_convert)
    group = SimpleNamespace(items=[SimpleNamespace(external_id=f"m{i}", extra_data={"raw": {"id": i}})
                                   for i in range(10)], key="g", pst_filename="g.pst")
    await MailPstWriter().write(group, tmp_path)
    assert state["peak"] == 1
