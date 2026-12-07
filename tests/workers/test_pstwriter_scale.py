"""The bundled PST writer (vendor/pstwriter) must put a whole mailbox in ONE PST.

Live finding (build 29a427b): the writer capped a PST at 400 blocks, so a 12.7k-item
mailbox came out as 1,126 PSTs and every email over ~2.6 MB was dropped. These tests
build pst_convert from vendor/pstwriter and read its output back with an independent
reader (libpff's ``pypff``): every message present, attachment bytes sha256-equal.

Skipped when cmake/a C++ compiler or pypff is missing. Scale knobs (env):
  PST_SCALE_MESSAGES (default 3000)   — messages in the one-PST test (50000 for the TM check)
  PST_SCALE_ATTACH_MB (default "30")  — comma list of attachment sizes in MB (e.g. "30,100")
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import pathlib
import shutil
import subprocess

import pytest

pypff = pytest.importorskip("pypff")

_REPO = pathlib.Path(__file__).resolve().parents[2]
_VENDOR = _REPO / "vendor" / "pstwriter"


@pytest.fixture(scope="session")
def pst_convert(tmp_path_factory) -> str:
    override = os.environ.get("PSTWRITER_CLI", "").strip()
    if override:
        return override
    if not shutil.which("cmake"):
        pytest.skip("cmake not available to build vendor/pstwriter")
    build = tmp_path_factory.mktemp("pstbuild")
    subprocess.run(["cmake", "-S", str(_VENDOR), "-B", str(build), "-DCMAKE_BUILD_TYPE=Release"],
                   check=True, capture_output=True)
    subprocess.run(["cmake", "--build", str(build), "--target", "pst_convert", "-j", "8"],
                   check=True, capture_output=True)
    return str(build / "bin" / "pst_convert")


def _msg(i: int, folder: str, attachments=()) -> dict:
    return {
        "id": f"m{i}",
        "subject": f"Subject {i:06d} quarterly numbers and a reasonably long subject line",
        "body": {"contentType": "text", "content": f"Body of message {i}. " * 20},
        "from": {"emailAddress": {"name": f"Sender {i % 97}", "address": f"s{i % 97}@example.com"}},
        "toRecipients": [{"emailAddress": {"name": "Taylor Recipient", "address": "t@example.com"}}],
        "receivedDateTime": "2024-03-01T10:00:00Z",
        "sentDateTime": "2024-03-01T09:59:00Z",
        "internetMessageId": f"<m{i}@example.com>",
        "isRead": True,
        "hasAttachments": bool(attachments),
        "attachments": list(attachments),
        "_folderPath": folder,
    }


def _attachment(name: str, data: bytes) -> dict:
    return {
        "@odata.type": "#microsoft.graph.fileAttachment",
        "name": name,
        "contentType": "application/octet-stream",
        "size": len(data),
        "contentBytes": base64.b64encode(data).decode("ascii"),
    }


def _convert(pst_convert: str, items: list, out: pathlib.Path, kind: str = "mail") -> None:
    src = out.with_suffix(".json")
    src.write_text(json.dumps({"value": items}))
    proc = subprocess.run([pst_convert, kind, str(src), str(out)], capture_output=True, text=True)
    src.unlink()
    assert proc.returncode == 0, proc.stderr[-2000:] or proc.stdout[-2000:]


def _walk(folder, path=""):
    """Yield (folder_path, message) for every message under ``folder`` (pypff)."""
    for i in range(folder.number_of_sub_messages):
        yield path, folder.get_sub_message(i)
    for i in range(folder.number_of_sub_folders):
        sub = folder.get_sub_folder(i)
        yield from _walk(sub, f"{path}/{sub.name}" if path else sub.name)


def _prop(item, entry_type: int):
    """Raw value of one MAPI property (by tag id) from a pypff item, or None."""
    for rs in item.record_sets:
        for e in rs.entries:
            if e.entry_type == entry_type:
                return e.data
    return None


def _text(item, entry_type: int) -> str:
    raw = _prop(item, entry_type)
    return raw.decode("utf-16-le").rstrip("\x00") if raw else ""


def _attachment_name(a) -> str:
    """PidTagAttachLongFilename (0x3707) from the attachment's property set."""
    for rs in a.record_sets:
        for e in rs.entries:
            if e.entry_type == 0x3707:
                return e.data.decode("utf-16-le").rstrip("\x00")
    return ""


def _read(pst: pathlib.Path):
    f = pypff.file()
    f.open(str(pst))
    return f


def test_one_pst_holds_thousands_of_messages_in_nested_folders(pst_convert, tmp_path):
    n = int(os.environ.get("PST_SCALE_MESSAGES", "3000"))
    folders = ["Inbox", "Inbox/Projects", "Inbox/Projects/2024", "Archive/Old"]
    # Most mail in one folder so its contents table spans many heap pages.
    items = [_msg(i, "Inbox" if i % 10 else folders[(i // 10) % len(folders)]) for i in range(n)]
    pst = tmp_path / "big.pst"
    _convert(pst_convert, items, pst)

    f = _read(pst)
    try:
        seen = {}
        for path, m in _walk(f.get_root_folder()):
            seen[m.subject] = path
    finally:
        f.close()

    expected = {it["subject"]: it["_folderPath"] for it in items}
    missing = set(expected) - set(seen)
    assert not missing, f"{len(missing)} of {n} messages missing, e.g. {sorted(missing)[:3]}"
    # Folder placement survives (reader paths end with the source folder path).
    wrong = [s for s, p in expected.items() if not seen[s].endswith(p)]
    assert not wrong, f"{len(wrong)} messages in the wrong folder, e.g. {wrong[:3]}"


def test_large_attachments_are_written_byte_exact(pst_convert, tmp_path):
    sizes = [int(x) for x in os.environ.get("PST_SCALE_ATTACH_MB", "30").split(",") if x.strip()]
    items, digests = [], {}
    for k, mb in enumerate(sizes):
        data = os.urandom(mb * 1024 * 1024)
        name = f"blob-{mb}mb.bin"
        digests[name] = hashlib.sha256(data).hexdigest()
        items.append(_msg(k, "Inbox", [_attachment(name, data)]))
        del data
    items.append(_msg(99, "Inbox"))  # plus an ordinary message in the same PST
    pst = tmp_path / "att.pst"
    _convert(pst_convert, items, pst)
    items.clear()

    f = _read(pst)
    try:
        got = {}
        for _, m in _walk(f.get_root_folder()):
            for i in range(m.number_of_attachments):
                a = m.get_attachment(i)
                buf = a.read_buffer(a.get_size())
                got[_attachment_name(a)] = hashlib.sha256(buf).hexdigest()
    finally:
        f.close()
    assert got == digests


def test_folder_with_hundreds_of_subfolders_fits_one_pst(pst_convert, tmp_path):
    names = [f"Inbox/Project {k:04d} with a descriptive folder name" for k in range(600)]
    items = [_msg(k, name) for k, name in enumerate(names)]
    pst = tmp_path / "folders.pst"
    _convert(pst_convert, items, pst)

    f = _read(pst)
    try:
        seen = {p for p, _ in _walk(f.get_root_folder())}
    finally:
        f.close()
    missing = [n for n in names if not any(p.endswith(n) for p in seen)]
    assert not missing, f"{len(missing)} folders missing, e.g. {missing[:2]}"


def _event(i: int, folder: str) -> dict:
    day = 1 + i % 28
    ev = {
        "id": f"e{i}",
        "subject": f"Event {i:06d} weekly sync with a reasonably long subject",
        "start": {"dateTime": f"2024-05-{day:02d}T09:00:00.0000000", "timeZone": "UTC"},
        "end": {"dateTime": f"2024-05-{day:02d}T09:30:00.0000000", "timeZone": "UTC"},
        "location": {"displayName": f"Room {i % 50}"},
        "organizer": {"emailAddress": {"name": "Org Person", "address": "org@example.com"}},
        "attendees": [{"type": "required", "emailAddress": {"name": "A B", "address": "ab@example.com"},
                       "status": {"response": "accepted"}}],
        "body": {"contentType": "text", "content": f"Agenda {i}. " * 10},
        "_folderPath": folder,
    }
    if i % 500 == 0:  # big invite bodies (> one heap allocation) must survive
        ev["body"] = {"contentType": "html", "content": "<p>" + ("agenda line " * 2000) + "</p>"}
    return ev


def test_one_pst_holds_twenty_thousand_events(pst_convert, tmp_path):
    n = int(os.environ.get("PST_SCALE_EVENTS", "20000"))
    items = [_event(i, "Calendar" if i % 4 else "Calendar/Team") for i in range(n)]
    pst = tmp_path / "cal.pst"
    _convert(pst_convert, items, pst, "calendar")

    f = _read(pst)
    try:
        seen, html = {}, {}
        for p, m in _walk(f.get_root_folder()):
            seen[m.subject] = p
            body = m.get_html_body()
            if body and len(body) > 8192:
                html[m.subject] = body
    finally:
        f.close()
    expected = {it["subject"]: it["_folderPath"] for it in items}
    missing = set(expected) - set(seen)
    assert not missing, f"{len(missing)} of {n} events missing, e.g. {sorted(missing)[:3]}"
    big = {it["subject"]: it["body"]["content"].encode() for it in items if it["body"]["contentType"] == "html"}
    assert {s: html.get(s, b"").rstrip(b"\x00") for s in big} == big
    assert all(seen[s].endswith(p) for s, p in expected.items())


def test_one_pst_holds_ten_thousand_contacts(pst_convert, tmp_path):
    n = int(os.environ.get("PST_SCALE_CONTACTS", "10000"))
    items = [{
        "id": f"c{i}",
        "displayName": f"Contact {i:06d} Surname",
        "givenName": f"Contact {i:06d}",
        "surname": "Surname",
        "emailAddresses": [{"name": f"Contact {i}", "address": f"c{i}@example.com"}],
        "businessPhones": ["+1 555 0100"],
        "companyName": "Taylor Example Homes",
        # every 250th contact carries long notes (stored outside the heap)
        "personalNotes": ("note " * 2000) if i % 250 == 0 else "",
    } for i in range(n)]
    pst = tmp_path / "contacts.pst"
    _convert(pst_convert, items, pst, "contacts")

    f = _read(pst)
    try:
        names, notes = set(), {}
        for _, m in _walk(f.get_root_folder()):
            name = _text(m, 0x3001)  # PidTagDisplayName
            names.add(name)
            body = _text(m, 0x1000)  # PidTagBody (personal notes)
            if body:
                notes[name] = body
    finally:
        f.close()
    expected = {it["displayName"] for it in items}
    missing = expected - names
    assert not missing, f"{len(missing)} of {n} contacts missing, e.g. {sorted(missing)[:3]}"
    long_notes = {it["displayName"]: it["personalNotes"] for it in items if it["personalNotes"]}
    assert {k: notes.get(k, "").strip() for k in long_notes} == {k: v.strip() for k, v in long_notes.items()}


def test_message_with_500_attachments(pst_convert, tmp_path):
    atts, digests = [], {}
    for k in range(500):
        data = os.urandom(10_000 + k)
        name = f"part-{k:03d}.bin"
        digests[name] = hashlib.sha256(data).hexdigest()
        atts.append(_attachment(name, data))
    pst = tmp_path / "many-att.pst"
    _convert(pst_convert, [_msg(1, "Inbox", atts), _msg(2, "Inbox")], pst)

    f = _read(pst)
    try:
        got = {}
        for _, m in _walk(f.get_root_folder()):
            for i in range(m.number_of_attachments):
                a = m.get_attachment(i)
                got[_attachment_name(a)] = hashlib.sha256(a.read_buffer(a.get_size())).hexdigest()
    finally:
        f.close()
    assert got == digests


def test_message_with_1000_recipients(pst_convert, tmp_path):
    m = _msg(1, "Inbox")
    m["toRecipients"] = [{"emailAddress": {"name": f"Person {i:04d}", "address": f"p{i}@example.com"}}
                         for i in range(1000)]
    pst = tmp_path / "many-rcpt.pst"
    _convert(pst_convert, [m], pst)

    f = _read(pst)
    try:
        counts = [msg.recipients.number_of_record_sets for _, msg in _walk(f.get_root_folder())]
    finally:
        f.close()
    assert counts == [1000]
