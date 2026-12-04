"""Every physical blob delete is either behind the shared reference guard or can never be
handed a snapshot blob path (which a chat attachment may link, see shared.blob_gc).

A new delete site fails this test until it is classified here."""
import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CALL = re.compile(r"await\s+([\w.()]+)\.(delete|delete_blob|delete_object|delete_objects|delete_blobs)\(")
NOT_STORAGE = {"db", "session", "redis_client", "sql.firewall_rules"}

# file -> (delete calls, why each is safe)
SITES = {
    # Snapshot blob teardown: select_deletable_blob_paths (owner/reuse/sharer/chat gates).
    "shared/backup_cleanup.py": 3,
    "services/job-service/main.py": 1,
    # Cancelled sweep: snapshot_items reference check + chat_referenced_paths.
    "services/backup-scheduler/main.py": 1,
    # Chat GC: catalogue-owned chat-catalogue/v1/ objects only; linked rows are released, not deleted.
    "shared/chat_catalogue_gc.py": 1,
    # Backend implementations (callers above) and a just-written object failing readback.
    "shared/storage/azure_blob.py": 2,
    "shared/storage/seaweedfs.py": 2,
    "shared/azure_storage.py": 2,
    # Export artifacts in export containers, and storage-toggle probe keys they wrote themselves.
    "workers/restore-worker/mail_export.py": 1,
    "services/exports_cleanup.py": 2,
    "services/storage_toggle_worker/preflight.py": 1,
    "services/storage_toggle_worker/smoke.py": 2,
}
GUARDS = {
    "shared/backup_cleanup.py": "chat_referenced_paths(session, survivors)",
    "services/job-service/main.py": "select_deletable_blob_paths(",
    "services/backup-scheduler/main.py": "chat_referenced_paths(ds, safe_paths)",
    "shared/chat_catalogue_gc.py": 'linked = not obj.path.startswith("chat-catalogue/v1/")',
}


def _sites():
    found = Counter()
    for top in ("shared", "services", "workers", "api-gateway"):
        for path in (ROOT / top).rglob("*.py"):
            rel = path.relative_to(ROOT).as_posix()
            if "/tests/" in rel or rel == "shared/graph_client.py":   # graph_client: HTTP DELETE to Microsoft Graph
                continue
            for receiver, _ in CALL.findall(path.read_text()):
                if receiver not in NOT_STORAGE:
                    found[rel] += 1
    return found


def test_every_blob_delete_site_is_classified():
    assert dict(_sites()) == SITES


def test_snapshot_blob_deleters_use_the_reference_guard():
    for rel, marker in GUARDS.items():
        assert marker in (ROOT / rel).read_text(), rel
