"""Read exported properties with libpff independently of the C++ writer."""
import struct
import subprocess
from pathlib import Path

import pytest

from tests.workers.test_pstwriter_scale import _convert, _event, _msg, _prop, _read, _text, _walk


@pytest.mark.parametrize("count", [0, 1, 2, 3])
def test_contact_address_slots(tmp_path, pst_convert, count):
    pst = tmp_path / "contacts.pst"
    addresses = [{"address": f"user{i}@example.org", "name": f"李 {i}"} for i in range(count)]
    contact = {"id": "c1", "displayName": "Zoë 李", "emailAddresses": [{}, *addresses]}
    _convert(pst_convert, [contact], pst, "contacts")
    f = _read(pst)
    try:
        (_, msg), = _walk(f.root_folder)
        assert _text(msg, 0x3001) == contact["displayName"]
        assert _prop(msg, 0x800A) == bytes(24)
        if not count:
            assert _prop(msg, 0x800B) is None
            assert _prop(msg, 0x800C) is None
            return
        assert _text(msg, 0x3003) == addresses[0]["address"]
        assert _prop(msg, 0x800B) == struct.pack(f"<{count}I", *range(count))
        assert _prop(msg, 0x800C) == struct.pack("<I", (1 << count) - 1)
        slots = [(0x8006, 0x800D), (0x801B, 0x801F), (0x8020, 0x8024)]
        for (base, entry), email in zip(slots, addresses):
            assert _text(msg, base) == email["name"]
            assert _text(msg, base + 1) == "SMTP"
            assert _text(msg, base + 2) == email["address"]
            assert _text(msg, base + 3) == email["name"]
            assert email["address"].encode("utf-16-le") in _prop(msg, entry)
    finally:
        f.close()


@pytest.mark.parametrize("kind", ["calendar", "mail"])
def test_unicode_html(tmp_path, pst_convert, kind):
    pst = tmp_path / "unicode.pst"
    item = _event(1, "Calendar") if kind == "calendar" else _msg(1, "Inbox")
    item["subject"] = "東京 – Réunion"
    body = "<p>नमस्ते 🌏</p>"
    item["body"] = {"contentType": "html", "content": body}
    _convert(pst_convert, [item], pst, kind)
    f = _read(pst)
    try:
        (_, msg), = _walk(f.root_folder)
        assert item["subject"] in _text(msg, 0x0037)
        assert body.encode() in _prop(msg, 0x1013)
        assert _prop(msg, 0x3FDE) == struct.pack("<I", 65001)
        if kind == "calendar":
            assert _text(msg, 0x8002) == "Room 1"
    finally:
        f.close()


def test_name_to_id_reverse_lookup(tmp_path, pst_convert):
    # libpff reads the forward stream. Inspect the reverse index before the
    # writer wraps the property context in a PST data block.
    from tests.workers.test_pst_recurrence import _pc_props

    library = Path(pst_convert).resolve().parents[1] / "lib/libpstwriter.a"
    if not library.is_file():
        pytest.skip("requires the local static build of pstwriter")
    include = Path(__file__).resolve().parents[2] / "vendor/pstwriter/include"
    probe = tmp_path / "probe"
    source = tmp_path / "probe.cpp"
    source.write_text("""
#include "pstwriter/messaging.hpp"
#include <cstdio>
int main() {
    auto pc = pstwriter::buildNameToIdMapPc(pstwriter::Nid{0x671});
    fwrite(pc.hnBytes.data(), 1, pc.hnBytes.size(), stdout);
}
""")
    subprocess.run(["c++", "-std=c++17", "-I", include, source, library, "-o", probe], check=True)
    props = _pc_props(subprocess.check_output([probe]))
    count, = struct.unpack("<I", props[1])
    entries = list(struct.iter_unpack("<IHH", props[3]))
    assert entries[0] == (0x820D, 6, 0)
    assert entries[26] == (0x8015, 8, 26)
    assert entries[27:37] == [
        (lid, 8, i) for i, lid in enumerate(
            [0x8090, 0x8092, 0x8093, 0x8094, 0x8095, 0x80A0, 0x80A2, 0x80A3, 0x80A4, 0x80A5], 27
        )
    ]
    for i, (lid, guid, index) in enumerate(entries):
        assert index == i
        bucket = props[0x1000 + ((lid ^ guid) % count)]
        assert (lid, guid, index) in struct.iter_unpack("<IHH", bucket)
