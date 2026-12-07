"""Contact photos in the PST export ([MS-OXOCNTC] 2.2.1.8).

The backed-up photo (extra_data["photo"] -> blob) reaches the PST as the contact's
photo attachment: PidTagAttachmentContactPhoto = true, filename ContactPicture.jpg,
and PidLidHasPicture = true on the contact. Read back with libpff (pypff)."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import pathlib
import struct
import sys
from types import SimpleNamespace

import pytest

_WORKER_DIR = pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))

LID_HAS_PICTURE = 0x801A  # messaging.hpp kLidHasPicture (PSETID_Address 0x8015)
PHOTO = b"\xff\xd8\xff\xe0" + bytes(range(256)) * 40 + b"\xff\xd9"  # > one heap allocation


def test_contact_writer_attaches_the_backed_up_photo(monkeypatch):
    pytest.importorskip("httpx")  # contact_restore's import chain (absent in the pypff venv)
    import contact_restore
    from pst_writers.contact import ContactPstWriter

    async def fake_load(item):
        return (PHOTO, "image/jpeg") if item.extra_data.get("photo") else None

    monkeypatch.setattr(contact_restore, "load_contact_photo", fake_load)
    w = ContactPstWriter()
    with_photo = SimpleNamespace(external_id="c1", extra_data={
        "raw": {"id": "c1", "displayName": "Ann"},
        "photo": {"blob_path": "p", "container": "c", "sha256": hashlib.sha256(PHOTO).hexdigest()}})
    without = SimpleNamespace(external_id="c2", extra_data={"raw": {"id": "c2", "displayName": "Bob"}})
    got = asyncio.run(w._collect_graph_item(with_photo, None, "c"))
    assert base64.b64decode(got["_photo"]["contentBytes"]) == PHOTO
    assert got["_photo"]["contentType"] == "image/jpeg"
    assert "_photo" not in asyncio.run(w._collect_graph_item(without, None, "c"))
    assert "_photo" not in with_photo.extra_data["raw"]  # stored row untouched


def test_pst_contact_carries_photo_attachment(tmp_path):
    pytest.importorskip("pypff")
    from tests.workers.test_pstwriter_scale import _convert, _prop, _read, _walk, pst_convert  # noqa: F401
    import os
    cli = os.environ.get("PSTWRITER_CLI") or pytest.skip("set PSTWRITER_CLI to a built pst_convert")
    contacts = [
        {"id": "c1", "displayName": "Ann Photo", "emailAddresses": [{"address": "ann@example.com"}],
         "_photo": {"contentBytes": base64.b64encode(PHOTO).decode(), "contentType": "image/jpeg"}},
        {"id": "c2", "displayName": "Bob Plain", "emailAddresses": [{"address": "bob@example.com"}]},
    ]
    pst = tmp_path / "contacts.pst"
    _convert(cli, contacts, pst, kind="contacts")
    f = _read(pst)
    try:
        by = {m.subject: m for _, m in _walk(f.get_root_folder())}
        ann, bob = by["Ann Photo"], by["Bob Plain"]
        assert _prop(ann, LID_HAS_PICTURE) == b"\x01"
        assert ann.number_of_attachments == 1
        a = ann.get_attachment(0)
        assert _prop(a, 0x7FFF) == b"\x01"                                   # AttachmentContactPhoto
        assert _prop(a, 0x3707).decode("utf-16-le").rstrip("\x00") == "ContactPicture.jpg"
        assert struct.unpack("<i", _prop(a, 0x3705))[0] == 1                 # afByValue
        assert hashlib.sha256(a.read_buffer(a.size)).hexdigest() == hashlib.sha256(PHOTO).hexdigest()
        assert bob.number_of_attachments == 0 and _prop(bob, LID_HAS_PICTURE) in (None, b"\x00")
    finally:
        f.close()
