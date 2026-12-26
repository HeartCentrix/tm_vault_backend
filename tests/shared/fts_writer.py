"""Test-only writer for synthetic archive exportItems blobs (MS-OXCFXICS FastTransfer
in the outer ``u32 id, u32 len, data`` frame), plus a corpus of message shapes with the
Graph fields staging would have returned for them. No real tenant content."""
from __future__ import annotations

import random
import struct
import zlib


# ── property / marker encoders ──────────────────────────────────────────────
def mk(tag):
    return struct.pack("<I", tag)


def ustr(tag, s):
    b = (s + "\0").encode("utf-16-le")
    return struct.pack("<II", tag, len(b)) + b


def cpstr(tag_id, s, cp=1200):  # string tagged with its code page (0x8000 | cp)
    b = (s + "\0").encode("utf-16-le" if cp == 1200 else f"cp{cp}")
    return struct.pack("<II", (tag_id << 16) | 0x8000 | cp, len(b)) + b


def s8(tag, raw: bytes):
    return struct.pack("<II", tag, len(raw) + 1) + raw + b"\0"


def i32(tag, v):
    return struct.pack("<Ii", tag, v)


def boolp(tag, v):
    return struct.pack("<IH", tag, int(v))


def binp(tag, data):
    return struct.pack("<II", tag, len(data)) + data


def ft(tag, dt_us):  # FILETIME from microseconds since 1601
    return struct.pack("<IQ", tag, dt_us * 10)


def named(guid_le: bytes, name, ptype, value: bytes):
    """Named property: LID (int) or string name, then the already-encoded value bytes."""
    head = struct.pack("<I", 0x80000000 | ptype) + guid_le
    head += (b"\0" + struct.pack("<I", name)) if isinstance(name, int) else (b"\1" + (name + "\0").encode("utf-16-le"))
    return head + value


def frame(stream: bytes, chunk=31680):
    out = struct.pack("<II", 1, 8) + b"\0" * 4 + b"\1\0\0\0" + struct.pack("<II", 4, 6) + b"\0" * 6
    for i in range(0, len(stream), chunk):
        c = stream[i:i + chunk]
        out += struct.pack("<II", 2, len(c)) + c
    return out


START_RECIP, END_RECIP = mk(0x40030003), mk(0x40040003)
NEW_ATTACH, END_ATTACH = mk(0x40000003), mk(0x400E0003)
START_EMBED, END_EMBED = mk(0x40010003), mk(0x40020003)
PSETID_APPT = bytes.fromhex("0220060000000000C000000000000046")
PS_PUBLIC = bytes.fromhex("2903020000000000C000000000000046")


def recip(kind, name, smtp=None, *, ex_dn=None):
    body = i32(0x0C150003, kind) + ustr(0x3001001F, name)
    if ex_dn:
        body += ustr(0x3002001F, "EX") + ustr(0x3003001F, ex_dn)
    if smtp:
        body += ustr(0x39FE001F, smtp)
    return START_RECIP + body + END_RECIP


def basic_msg(extra=b""):
    return (ustr(0x0037001F, "Hello") + ustr(0x001A001F, "IPM.Note")
            + ustr(0x0042001F, "Ann") + ustr(0x0065001F, "ann@x.com") + ustr(0x0064001F, "SMTP")
            + ustr(0x0C1A001F, "Ann") + ustr(0x0C1F001F, "ann@x.com") + ustr(0x0C1E001F, "SMTP")
            + ft(0x0E060040, 13_400_000_000_000_000) + ft(0x00390040, 13_400_000_000_000_000)
            + ustr(0x1000001F, "plain body") + extra
            + recip(1, "Bob", "bob@x.com") + recip(2, "Cy", "cy@x.com"))


def attach(name, data, *, hidden=False, cid=None, mime="application/pdf"):
    body = (ustr(0x3707001F, name) + ustr(0x370E001F, mime) + i32(0x37050003, 1)
            + i32(0x0E200003, len(data) + 100) + boolp(0x7FFE000B, hidden))
    if cid:
        body += ustr(0x3712001F, cid)
    return NEW_ATTACH + body + binp(0x37010102, data) + END_ATTACH


# ── compressed RTF (MS-OXRTFCP), literal-only: valid LZFu every reader accepts ──
_PREBUF_LEN = 207


def lzfu(rtf: bytes) -> bytes:
    out, wpos = bytearray(), _PREBUF_LEN
    for i in range(0, len(rtf), 8):
        part = rtf[i:i + 8]
        out.append(0)
        out += part
        wpos = (wpos + len(part)) & 0xFFF
    end = len(rtf) % 8
    if end == 0:
        out.append(1)
    else:  # the end reference rides in the last control byte's next bit
        out[-(end + 1)] |= 1 << end
    out += struct.pack(">H", wpos << 4)
    crc = zlib.crc32(bytes(out), 0xFFFFFFFF) ^ 0xFFFFFFFF
    return struct.pack("<IIII", len(out) + 12, len(rtf), 0x75465A4C, crc) + bytes(out)


# ── corpus: (name, blob, expected Graph fields) ─────────────────────────────
T0 = 13_400_000_000_000_000           # µs since 1601
T0_ISO = "2025-08-18T14:13:20Z"


def _base(subject, cls="IPM.Note", *, extra=b""):
    return (ustr(0x0037001F, subject) + ustr(0x001A001F, cls)
            + ustr(0x0042001F, "Ann Example") + ustr(0x0065001F, "ann@example.test") + ustr(0x0064001F, "SMTP")
            + ustr(0x0C1A001F, "Ann Example") + ustr(0x0C1F001F, "ann@example.test") + ustr(0x0C1E001F, "SMTP")
            + ft(0x0E060040, T0) + ft(0x00390040, T0 - 1_000_000) + extra)


def _hdr(subject, **kw):
    want = {"subject": subject, "receivedDateTime": T0_ISO, "sentDateTime": "2025-08-18T14:13:19Z",
            "from": ("Ann Example", "ann@example.test"), "sender": ("Ann Example", "ann@example.test")}
    want.update(kw)
    return want


def corpus():
    rng = random.Random(7)
    big = bytes(rng.getrandbits(8) for _ in range(2 * 1024 * 1024 + 17))
    html = ('<html><head><meta http-equiv="Content-Type" content="text/html; charset=utf-8"></head>'
            '<body><p>Quarterly numbers</p><hr><p>café &amp; more</p></body></html>')
    rtf_html = (rb"{\rtf1\ansi\ansicpg1252\fromhtml1 \deff0{\fonttbl{\f0\fswiss Arial;}}"
                rb"{\*\htmltag19 <html>}{\*\htmltag50 <body>}\htmlrtf {\htmlrtf0 Budget caf\'e9\par\htmlrtf }"
                rb"\htmlrtf0 {\*\htmltag58 </body>}{\*\htmltag27 </html>}}")
    rtf_text = rb"{\rtf1\ansi\ansicpg1252{\fonttbl{\f0 Arial;}}\f0 Status line one\par line two}"
    dn = "/O=EXAMPLE ORG/OU=EXCHANGE ADMINISTRATIVE GROUP/CN=RECIPIENTS/CN=bob.example"
    out = []

    out.append(("html", frame(_base("HTML note", extra=i32(0x3FDE0003, 65001) + binp(0x10130102, html.encode())
                                     + i32(0x00170003, 2) + i32(0x0E070003, 1) + i32(0x10900003, 2)
                                     + ustr(0x1035001F, "<html-1@example.test>")
                                     + binp(0x00710102, b"\x01\x02\x03\x04\x05")
                                     + named(PS_PUBLIC, "Keywords", 0x101F, struct.pack("<I", 2)
                                             + b"".join(struct.pack("<I", len(c)) + c for c in
                                                        [(x + "\0").encode("utf-16-le") for x in ("Red", "Blue")])))
                                + recip(1, "Bob", "bob@example.test") + recip(2, "Cy", "cy@example.test")
                                + recip(3, "Di", "di@example.test")),
                _hdr("HTML note", **{"body.contentType": "html", "importance": "high", "isRead": True,
                                     "flag": "flagged", "internetMessageId": "<html-1@example.test>",
                                     "conversationIndex": "AQIDBAU=", "categories": ["Red", "Blue"],
                                     "to": [("Bob", "bob@example.test")], "cc": [("Cy", "cy@example.test")],
                                     "bcc": [("Di", "di@example.test")], "hasAttachments": False,
                                     "bodyPreview": "Quarterly numbers " + "_" * 32 + " café & more"})))
    out.append(("plain", frame(_base("Plain note", extra=ustr(0x1000001F, "Line 1\r\nLine 2")) + recip(1, "Bob", "bob@example.test")),
                _hdr("Plain note", **{"body.contentType": "text", "body.content": "Line 1\r\nLine 2",
                                      "bodyPreview": "Line 1 Line 2", "importance": "normal", "isRead": False})))
    out.append(("rtf_html", frame(_base("RTF html", extra=i32(0x10160003, 2) + binp(0x10090102, lzfu(rtf_html)))),
                _hdr("RTF html", **{"body.contentType": "html", "body.content": "<html><body>Budget café\r\n</body></html>"})))
    out.append(("rtf_text", frame(_base("RTF text", extra=i32(0x10160003, 2) + binp(0x10090102, lzfu(rtf_text)))),
                _hdr("RTF text", **{"body.contentType": "text", "body.content": "Status line one\r\nline two"})))
    out.append(("string8_cp", frame(i32(0x3FFD0003, 1251) + s8(0x0037001E, "Отчёт".encode("cp1251"))
                                    + s8(0x1000001E, "текст".encode("cp1251"))),
                {"subject": "Отчёт", "body.content": "текст"}))
    out.append(("inline_only", frame(_base("Inline image", extra=ustr(0x1000001F, "see image"))
                                     + attach("logo.png", b"\x89PNG-data", hidden=True, cid="logo1", mime="image/png")),
                _hdr("Inline image", hasAttachments=False,
                     attachments=[("#microsoft.graph.fileAttachment", "logo.png", "image/png", 109, True, "logo1")])))
    out.append(("large_attachment", frame(_base("Big file", extra=ustr(0x1000001F, "attached"))
                                          + attach("dump.bin", big, mime="application/octet-stream")),
                _hdr("Big file", hasAttachments=True,
                     attachments=[("#microsoft.graph.fileAttachment", "dump.bin", "application/octet-stream",
                                   len(big) + 100, False, None)])))
    start = named(PSETID_APPT, 0x820D, 0x0040, struct.pack("<Q", (T0 + 3_600_000_000) * 10))
    end = named(PSETID_APPT, 0x820E, 0x0040, struct.pack("<Q", (T0 + 5_400_000_000) * 10))
    out.append(("meeting_request", frame(_base("Sync", "IPM.Schedule.Meeting.Request", extra=start + end)
                                         + recip(1, "Bob", "bob@example.test")),
                _hdr("Sync", **{"@odata.type": "#microsoft.graph.eventMessageRequest",
                                "meetingMessageType": "meetingRequest",
                                "startDateTime": {"dateTime": "2025-08-18T15:13:20.0000000", "timeZone": "UTC"},
                                "endDateTime": {"dateTime": "2025-08-18T15:43:20.0000000", "timeZone": "UTC"}})))
    out.append(("meeting_response", frame(_base("Accepted: Sync", "IPM.Schedule.Meeting.Resp.Pos", extra=start)),
                _hdr("Accepted: Sync", **{"@odata.type": "#microsoft.graph.eventMessageResponse",
                                          "meetingMessageType": "meetingAccepted", "responseType": "accepted"})))
    legacy = (ustr(0x0037001F, "From DN") + ustr(0x0042001F, "Bob") + ustr(0x0065001F, dn) + ustr(0x0064001F, "EX")
              + ustr(0x0C1A001F, "Bob") + ustr(0x0C1F001F, dn) + ustr(0x0C1E001F, "EX")
              + recip(1, "Bob", "bob@example.test", ex_dn=dn) + recip(2, "Bob again", ex_dn=dn))
    out.append(("legacy_dn", frame(legacy),
                {"from": ("Bob", "bob@example.test"), "sender": ("Bob", "bob@example.test"),
                 "cc": [("Bob again", "bob@example.test")]}))
    inner = ustr(0x0037001F, "Forwarded inner") + ustr(0x001A001F, "IPM.Note") + recip(1, "Z", "z@example.test")
    out.append(("embedded", frame(_base("Fwd", extra=ustr(0x1000001F, "fyi"))
                                  + NEW_ATTACH + i32(0x37050003, 5) + ustr(0x3001001F, "Forwarded inner")
                                  + i32(0x0E200003, 900) + START_EMBED + inner + END_EMBED + END_ATTACH),
                _hdr("Fwd", hasAttachments=True,
                     attachments=[("#microsoft.graph.itemAttachment", "Forwarded inner", None, 900, False, None)])))
    out.append(("smime", frame(_base("Signed", "IPM.Note.SMIME", extra=ustr(0x1000001F, "secret"))
                               + recip(1, "Bob", "bob@example.test")
                               + attach("smime.p7m", b"\x30\x80\x06\x09", mime="application/pkcs7-mime")),
                _hdr("Signed", **{"body.contentType": "text", "body.content": "", "bodyPreview": "",
                                  "to": [("Bob", "bob@example.test")]})))
    return out
