"""Contact photos on the way out: restore PUTs the stored bytes onto the new
contact, VCF export embeds them as PHOTO. Metadata contract (backup side):
extra_data["photo"] = {blob_path, container, sha256, size, contentType}."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
os.environ.setdefault("AUDIT_SERVICE_URL", "http://localhost:8000")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT))
_RW_DIR = _REPO_ROOT / "workers" / "restore-worker"
sys.path.insert(0, str(_RW_DIR))

import contact_restore  # noqa: E402
from shared.graph_batch import BatchResponse  # noqa: E402

_MAIN_PATH = _RW_DIR / "main.py"
_spec = importlib.util.spec_from_file_location("rw_main_contact_photo", _MAIN_PATH)
_rw = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["rw_main_contact_photo"] = _rw
try:
    _spec.loader.exec_module(_rw)  # type: ignore[union-attr]
except Exception as exc:  # pragma: no cover
    pytest.skip(f"restore-worker module failed to import: {exc}", allow_module_level=True)

PHOTO = bytes(range(256)) * 3  # 768 bytes -> base64 well past one 75-char line
META = {"blob_path": "t/r/s/ts/contact_photo_ab", "container": "backup-mailbox-t1",
        "sha256": hashlib.sha256(PHOTO).hexdigest(), "size": len(PHOTO), "contentType": "image/jpeg"}


# ── VCF ────────────────────────────────────────────────────────────────

def test_vcard_embeds_photo_folded_and_exact():
    card = _rw._contact_to_vcard({"displayName": "Ada"}, photo=(PHOTO, "image/jpeg"))
    assert all(len(line.encode()) <= 75 for line in card.split("\r\n"))
    unfolded = card.replace("\r\n ", "")
    line = next(l for l in unfolded.split("\r\n") if l.startswith("PHOTO"))
    head, b64 = line.split(":", 1)
    assert head == "PHOTO;ENCODING=b;TYPE=JPEG"
    assert base64.b64decode(b64) == PHOTO
    assert unfolded.index("PHOTO") < unfolded.index("END:VCARD")


def test_vcard_png_type_and_no_photo_by_default():
    card = _rw._contact_to_vcard({"displayName": "Ada"}, photo=(b"\x89PNG", "image/png"))
    assert "PHOTO;ENCODING=b;TYPE=PNG:" in card
    assert "PHOTO" not in _rw._contact_to_vcard({"displayName": "Ada"})


def test_vcf_export_loads_the_photo_for_each_contact():
    src = _MAIN_PATH.read_text()
    j = src.find("_contact_to_vcard(raw_data")
    assert j != -1
    assert "photo=await load_contact_photo(item)" in src[j:j + 200]


# ── blob load ──────────────────────────────────────────────────────────

def test_load_contact_photo_reads_blob_path_from_its_container(monkeypatch):
    seen = {}

    class Shard:
        async def download_blob(self, container, path):
            seen["args"] = (container, path)
            return PHOTO
    monkeypatch.setattr("shared.azure_storage.azure_storage_manager.get_shard_for_item",
                        lambda item: Shard())
    item = SimpleNamespace(extra_data={"raw": {}, "photo": META})
    assert asyncio.run(contact_restore.load_contact_photo(item)) == (PHOTO, "image/jpeg")
    assert seen["args"] == (META["container"], META["blob_path"])
    assert asyncio.run(contact_restore.load_contact_photo(SimpleNamespace(extra_data={"raw": {}}))) is None


# ── restore PUT ────────────────────────────────────────────────────────

class _Graph:
    def __init__(self, fail=False):
        self.puts = []
        self.fail = fail

    async def list_contact_folders(self, user_id):
        return []

    async def create_contact_folder(self, user_id, name):
        return {"id": "folder-1"}

    @staticmethod
    def clean_contact_payload(payload):
        return payload

    async def put_contact_photo(self, user_id, contact_id, data, content_type="image/jpeg"):
        if self.fail:
            raise RuntimeError("500")
        self.puts.append((user_id, contact_id, data, content_type))


def _engine(monkeypatch, graph):
    class Batch:
        def __init__(self, g):
            pass

        async def batch(self, reqs):
            return {r.id: BatchResponse(r.id, 201, {}, {"id": f"new-{r.body['displayName']}"})
                    for r in reqs}

    async def fake_load(item):
        photo = (item.extra_data or {}).get("photo")
        return (PHOTO, photo.get("contentType") or "image/jpeg") if photo else None
    monkeypatch.setattr(contact_restore, "BatchClient", Batch)
    monkeypatch.setattr(contact_restore, "load_contact_photo", fake_load)
    return contact_restore.ContactRestoreEngine(
        graph, SimpleNamespace(id="r"), mode=contact_restore.MODE_OVERWRITE,
        graph_user_id="u", worker_id="test")


def _items():
    return [SimpleNamespace(id="1", external_id="c1", name="Ada", folder_path="Contacts",
                            extra_data={"raw": {"displayName": "Ada"}, "photo": META}),
            SimpleNamespace(id="2", external_id="c2", name="Bea", folder_path="Contacts",
                            extra_data={"raw": {"displayName": "Bea"}})]


def test_restore_puts_photo_bytes_on_the_new_contact(monkeypatch):
    g = _Graph()
    result = asyncio.run(_engine(monkeypatch, g).run(_items()))
    assert result["created"] == 2
    assert g.puts == [("u", "new-Ada", PHOTO, "image/jpeg")]
    assert result["photos_failed"] == 0


def test_photo_put_failure_does_not_fail_the_contact(monkeypatch):
    g = _Graph(fail=True)
    result = asyncio.run(_engine(monkeypatch, g).run(_items()))
    assert (result["created"], result["failed"], result["photos_failed"]) == (2, 0, 1)


def test_legacy_single_contact_restore_also_puts_the_photo():
    src = _MAIN_PATH.read_text()
    i = src.find("async def _restore_contact_to_mailbox(")
    j = src.find("async def ", i + 10)
    assert "restore_contact_photo(" in src[i:j]


def test_nested_contact_folder_zips_as_nested_dirs():
    """folder_path "TMV-Vendors/TMV-Key-Accounts" is a nested folder: one zip dir per level, each sanitised."""
    assert _rw._contact_zip_dir("TMV-Vendors/TMV-Key-Accounts") == "TMV-Vendors/TMV-Key-Accounts"
    assert _rw._contact_zip_dir("A:b/ /c?") == "A_b/c_"
    assert _rw._contact_zip_dir("") == "Contacts"


@pytest.mark.parametrize("fault", ["short", "empty", "same_size", "missing", "path", "size"])
def test_export_cannot_silently_discard_a_stored_photo(monkeypatch, fault):
    class Shard:
        async def download_blob(self, container, path):
            if fault == "missing":
                raise FileNotFoundError("missing test object")
            return {"short": PHOTO[:-1], "empty": b"", "same_size": b"x"*len(PHOTO)}.get(fault, PHOTO)
    monkeypatch.setattr("shared.azure_storage.azure_storage_manager.get_shard_for_item",
                        lambda item: Shard())
    meta = dict(META)
    if fault == "path":
        meta.pop("blob_path")
    elif fault == "size":
        meta.update(size=len(PHOTO)+1)
    with pytest.raises((ValueError, FileNotFoundError, OSError)):
        asyncio.run(contact_restore.load_contact_photo(SimpleNamespace(extra_data={"photo":meta})))


@pytest.mark.parametrize("mode", ["resume", "inventory_down", "denied_folder", "missing_receipt"])
def test_contact_restore_requires_safe_destination_and_resume_evidence(monkeypatch, mode):
    from unittest.mock import AsyncMock
    graph = _Graph()
    engine = _engine(monkeypatch, graph)
    items = _items()
    monkeypatch.setattr(contact_restore, "job_resumed", lambda: mode in ("resume", "inventory_down"))
    monkeypatch.setattr(contact_restore, "restore_key", lambda key: "job:" + key)
    graph.list_restore_key_ids = AsyncMock(return_value={"job:1": "original"})
    if mode == "inventory_down":
        graph.list_restore_key_ids.side_effect = RuntimeError("incomplete listing")
    if mode == "denied_folder":
        items[0].folder_path = "Private/Nested"
        graph.list_contact_folders = AsyncMock(return_value=[])
        graph.create_contact_folder = AsyncMock(side_effect=PermissionError("denied"))
    if mode == "missing_receipt":
        async def missing(self, reqs):
            return {reqs[1].id: BatchResponse(reqs[1].id, 201, {}, {"id": "new"})}
        monkeypatch.setattr(contact_restore.BatchClient, "batch", missing)
    result = asyncio.run(engine.run(items))
    if mode == "resume":
        assert graph.puts == [("u", "original", PHOTO, "image/jpeg")]
        assert (result["created"], result["failed"]) == (2, 0)
    else:
        assert not graph.puts
        failed = 2 if mode == "inventory_down" else 1
        assert (result["created"], result["failed"]) == (2 - failed, failed)
