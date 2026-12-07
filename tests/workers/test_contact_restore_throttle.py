"""fresh-1 2026-12-06: restoring 5 contacts created 4; Graph answered the 5th create with 429
MailboxConcurrency inside the $batch. BatchClient never replays a non-GET sub-request, so the
contact engine has to: a 429 means Graph did not run the create."""
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parents[2] / "workers" / "restore-worker"))
import contact_restore  # noqa: E402
from shared.graph_batch import BatchResponse  # noqa: E402


class _Graph:
    async def list_contact_folders(self, user_id):
        return []

    async def create_contact_folder(self, user_id, name):
        return {"id": "folder-1"}

    @staticmethod
    def clean_contact_payload(payload):
        return payload


def test_a_throttled_contact_create_is_sent_again(monkeypatch):
    calls = []

    class Batch:
        def __init__(self, graph):
            pass

        async def batch(self, reqs):
            calls.append([r.body["displayName"] for r in reqs])
            throttled = len(calls) == 1
            return {r.id: BatchResponse(r.id, 429 if throttled and r.id == "1" else 201,
                                        {"Retry-After": "0"}, {}) for r in reqs}

    async def no_wait(_seconds):
        return None
    monkeypatch.setattr(contact_restore, "BatchClient", Batch)
    monkeypatch.setattr(contact_restore.asyncio, "sleep", no_wait)
    engine = contact_restore.ContactRestoreEngine(
        _Graph(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE,
        graph_user_id="u", worker_id="test", separate_folder_root="Restored")
    items = [SimpleNamespace(id=str(i), external_id=f"c{i}", name=f"C{i}", folder_path="Contacts",
                             extra_data={"raw": {"displayName": f"C{i}"}}) for i in range(3)]
    result = asyncio.run(engine.run(items))
    assert (result["created"], result["failed"]) == (3, 0)
    assert calls == [["C0", "C1", "C2"], ["C1"]]
