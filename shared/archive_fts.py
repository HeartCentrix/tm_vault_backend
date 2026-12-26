"""Local parser for archive items (Exchange Import/Export ``exportItems`` blobs).

An archive item is stored as an opaque blob: records of ``u32 id, u32 len, data``
where ids 1 and 4 are small headers and the id-2 records are FastTransfer chunks
(<= 31,680 B each) that join into one MS-OXCFXICS ``messageContent`` stream:
properties, then StartRecip..EndToRecip, then NewAttach..EndAttach (an attached
message is StartEmbed messageContent EndEmbed inside its attachment).

:func:`enrich_from_blob` turns a blob into exactly what staging produced (the
Graph-shaped ``raw``, the ``extra_data`` patch of ``archive_enrich.
enrichment_from_message`` and the attachment plans of ``archive_enrichment.
plan_archive_attachments``) without copying anything into a mailbox.

Streaming over a seekable file or bytes; unwanted values are skipped by length,
attachment bytes above ``spill_threshold`` go to a temp file. Anything malformed
or unknown raises :class:`FtsParseError` (fail closed: the item keeps its blob, for
restore, and has no preview). The content is a stranger's: every step costs time and
memory in proportion to the blob, and what it unpacks to is capped."""
from __future__ import annotations

import base64
import datetime as _dt
import hashlib
import html as _html
import io
import mimetypes
import os
import re
import struct
import tempfile
import zlib
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

# Bump when the parser learns to read something it used to reject: rows an older
# version marked ``fts_failed`` are then parsed again automatically.
PARSER_VERSION = 1
MAX_DEPTH = 8                    # nested attached messages
MAX_VALUE = 64 * 1024 * 1024     # largest value held in memory
MAX_CHUNK = 1024 * 1024          # largest frame record (Exchange writes 31,680)
MAX_COUNT = 1 << 20              # multi-valued property element cap
MAX_PARTS = 100_000              # recipients + attachments of one item, nested ones included
MAX_RTF = 32 * 1024 * 1024       # a compressed RTF body, unpacked
PREVIEW_LEN = 255


class FtsParseError(ValueError):
    """The blob is not something this parser fully understands. ``reason`` is a
    short code for logs/metrics (truncated, bad_frame, bad_structure, unknown_type,
    too_deep, too_many, value_too_large, bad_rtf, missing_attachment_data)."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


for _ext, _kind in (("docx", "wordprocessingml.document"), ("xlsx", "spreadsheetml.sheet"), ("pptx", "presentationml.presentation")):
    mimetypes.add_type("application/vnd.openxmlformats-officedocument." + _kind, "." + _ext)    # not in Python 3.11's own list


# ── FastTransfer markers ───────────────────────────────────────────────────
NEW_ATTACH, START_EMBED, END_EMBED = 0x40000003, 0x40010003, 0x40020003
START_RECIP, END_TO_RECIP, END_ATTACH = 0x40030003, 0x40040003, 0x400E0003
MARKERS = {NEW_ATTACH, START_EMBED, END_EMBED, START_RECIP, END_TO_RECIP, END_ATTACH,
           0x400C0003, 0x400D0003, 0x40100003, 0x40090003, 0x400A0003, 0x400B0003}
FIXED = {0x0002: 2, 0x0003: 4, 0x0004: 4, 0x0005: 8, 0x0006: 8, 0x0007: 8, 0x000A: 4,
         0x000B: 2, 0x0014: 8, 0x0040: 8, 0x0048: 16}
VAR = {0x001E, 0x001F, 0x0102, 0x000D, 0x00FB, 0x00FD, 0x00FE}

PSETID_APPT = bytes.fromhex("0220060000000000C000000000000046")
PS_PUBLIC = bytes.fromhex("2903020000000000C000000000000046")
APPT_START, APPT_END = (PSETID_APPT, 0x820D, 0x0040), (PSETID_APPT, 0x820E, 0x0040)
KEYWORDS = (PS_PUBLIC, "Keywords", 0x101F)
ATTACH_DATA = 0x37010102

# Values we decode (keys normalised: strings → 0x001F / 0x101F); others are skipped.
WANT = {
    0x0037001F, 0x001A001F, 0x0C1A001F, 0x0C1F001F, 0x0C1E001F, 0x5D01001F, 0x0042001F, 0x0065001F,
    0x0064001F, 0x5D02001F, 0x0076001F, 0x5D07001F, 0x0078001F, 0x5D08001F, 0x0E060040, 0x00390040,
    0x30070040, 0x30080040, 0x1035001F, 0x1000001F, 0x10130102, 0x10090102, 0x10160003, 0x3FDE0003,
    0x3FFD0003, 0x00170003, 0x0E070003, 0x00710102, 0x0029000B, 0x0023000B, 0x10900003,
    0x0C150003, 0x3001001F, 0x3003001F, 0x3002001F, 0x39FE001F,
    ATTACH_DATA, 0x3704001F, 0x3707001F, 0x370E001F, 0x3712001F, 0x3713001F, 0x7FFE000B,
    0x0E200003, 0x37050003, 0x37140003,
    APPT_START, APPT_END, KEYWORDS,
}


class _S8(bytes):
    """A String8 value whose code page is only known once the message is read."""


# ── framed stream reader ────────────────────────────────────────────────────
class _Stream:
    """Reads the joined id-2 chunks of a framed blob from a seekable binary file."""

    def __init__(self, f):
        self.f = f
        f.seek(0, io.SEEK_END)
        self.size = f.tell()
        f.seek(0)
        self.rem = 0
        while True:  # leading header records (ids 1 and 4), then id-2 chunks only
            rid, n = self._record()
            if rid == 2:
                self.rem = n
                break
            if rid not in (1, 4) or n > 64:
                raise FtsParseError("bad_frame", f"record id {rid} len {n}")
            f.seek(n, io.SEEK_CUR)

    def _record(self):
        hdr = self.f.read(8)
        if len(hdr) < 8:
            raise FtsParseError("bad_frame" if not hdr else "truncated", "frame header")
        rid, n = struct.unpack("<II", hdr)
        if rid not in (1, 2, 4):
            raise FtsParseError("bad_frame", f"record id {rid}")
        if rid == 2 and not 0 < n <= MAX_CHUNK:
            raise FtsParseError("bad_frame", f"chunk length {n}")
        if self.f.tell() + n > self.size:
            raise FtsParseError("truncated", f"record id {rid} len {n}")
        return rid, n

    def _advance(self) -> bool:
        """Move to the next chunk; False at a clean end of blob."""
        if self.f.tell() >= self.size:
            return False
        rid, n = self._record()
        if rid != 2:
            raise FtsParseError("bad_frame", f"record id {rid} inside the stream")
        self.rem = n
        return True

    def at_end(self) -> bool:
        while not self.rem:
            if not self._advance():
                return True
        return False

    def read(self, n: int) -> bytes:
        if n <= self.rem:
            self.rem -= n
            return self.f.read(n)
        buf, pos = bytearray(n), 0  # one allocation for a value spanning chunks
        view = memoryview(buf)
        while pos < n:
            if not self.rem and not self._advance():
                raise FtsParseError("truncated", "value runs past the end")
            take = min(n - pos, self.rem)
            self.f.readinto(view[pos:pos + take])
            self.rem -= take
            pos += take
        return bytes(buf) if n < 4096 else buf

    def copy(self, n: int, out, sha) -> None:
        while n:
            if not self.rem and not self._advance():
                raise FtsParseError("truncated", "value runs past the end")
            take = min(n, self.rem)
            b = self.f.read(take)
            sha.update(b)
            if out is not None:
                out.write(b)
            self.rem -= take
            n -= take

    def skip(self, n: int) -> None:
        while n:
            if not self.rem and not self._advance():
                raise FtsParseError("truncated", "value runs past the end")
            take = min(n, self.rem)
            self.f.seek(take, io.SEEK_CUR)
            self.rem -= take
            n -= take

    def u32(self) -> int:
        return struct.unpack("<I", self.read(4))[0]


# ── parse tree ──────────────────────────────────────────────────────────────
@dataclass
class Attachment:
    props: Dict[Any, Any] = field(default_factory=dict)
    data: Optional[bytes] = None
    path: Optional[str] = None
    data_size: int = 0
    sha256: Optional[str] = None
    embedded: Optional["Message"] = None


@dataclass
class Message:
    props: Dict[Any, Any] = field(default_factory=dict)
    recipients: List[Dict[Any, Any]] = field(default_factory=list)
    attachments: List[Attachment] = field(default_factory=list)


class _Ctx:
    def __init__(self, spill_dir, spill_threshold):
        self.spill_dir, self.spill_threshold = spill_dir, spill_threshold
        self.spilled: List[str] = []
        self.parts = 0

    def part(self):
        self.parts += 1
        if self.parts > MAX_PARTS:
            raise FtsParseError("too_many", "recipients and attachments")


def _norm_type(ptype: int) -> int:
    if ptype & 0x8000:  # string with code page; 0x1000 marks multi-valued (cp 65001 excepted)
        return 0x101F if ptype & 0x1000 and ptype != 0xFDE9 else 0x001F
    return {0x001E: 0x001F, 0x101E: 0x101F}.get(ptype, ptype)


def _decode(b: bytes, ptype: int):
    if ptype == 0x001E:
        return _S8(b)
    if ptype == 0x001F:
        cp = 1200
    else:
        cp = (ptype & 0x0FFF) if (ptype & 0x1000 and ptype != 0xFDE9) else ptype & 0x7FFF
    return _clean(b.decode("utf-16-le" if cp == 1200 else _codec(cp), "replace"))


def _clean(s: str) -> str:
    """Without NUL, which Postgres refuses in text and behind ->>."""
    return s.replace("\x00", "")


def _codec(cp) -> str:
    name = {65001: "utf-8", 1200: "utf-16-le", 20127: "ascii", 28591: "latin-1"}.get(cp, f"cp{cp}")
    try:
        import codecs
        codecs.lookup(name)
        return name
    except LookupError:
        return "cp1252"


def _read_value(st: _Stream, tag: int, ctx: _Ctx, att: Optional[Attachment]):
    """Read one property; return (key, value) or (key, None) when skipped."""
    ptype, pid = tag & 0xFFFF, tag >> 16
    key: Any = tag
    if pid >= 0x8000:  # named property: GUID, kind, then LID or a NUL-terminated UTF-16 name
        guid = st.read(16)
        kind = st.read(1)[0]
        if kind == 0:
            name: Any = st.u32()
        elif kind == 1:
            raw = bytearray()
            while True:
                ch = st.read(2)
                if ch == b"\0\0":
                    break
                raw += ch
                if len(raw) > 1024:
                    raise FtsParseError("bad_structure", "named property name too long")
            name = raw.decode("utf-16-le", "replace")
        else:
            raise FtsParseError("bad_structure", f"named property kind {kind}")
        key = (guid, name, _norm_type(ptype))
    else:
        key = (tag & 0xFFFF0000) | _norm_type(ptype)
    want = key in WANT
    mv = bool(ptype & 0x1000) and ptype != 0xFDE9
    base = ptype & ~0x1000 if mv else ptype
    if not (base & 0x8000 or base in FIXED or base in VAR):
        raise FtsParseError("unknown_type", f"type 0x{ptype:04X} tag 0x{tag:08X}")
    if mv:
        cnt = st.u32()
        if cnt > MAX_COUNT:
            raise FtsParseError("value_too_large", f"{cnt} values")
        vals = []
        for _ in range(cnt):
            n = FIXED.get(base)
            if n is None:
                n = st.u32()
            if want:
                vals.append(_scalar(_read_bytes(st, n), base))
            else:
                st.skip(n)
        return key, (vals if want else None)
    n = FIXED.get(base)
    if n is None:
        n = st.u32()
    if not want:
        st.skip(n)
        return key, None
    if key == ATTACH_DATA and att is not None:
        _attach_data(st, n, ctx, att)
        return key, None
    return key, _scalar(_read_bytes(st, n), base)


def _read_bytes(st, n):
    if n > MAX_VALUE:
        raise FtsParseError("value_too_large", f"{n} bytes")
    return st.read(n)


def _attach_data(st, n, ctx, att):
    sha = hashlib.sha256()
    att.data_size = n
    if ctx.spill_dir is not None and n > ctx.spill_threshold:
        fd, path = tempfile.mkstemp(prefix="fts_att_", dir=ctx.spill_dir)
        ctx.spilled.append(path)
        with os.fdopen(fd, "wb") as out:
            st.copy(n, out, sha)
        att.path = path
    else:
        att.data = _read_bytes(st, n)
        sha.update(att.data)
    att.sha256 = sha.hexdigest()


def _scalar(raw: bytes, base: int):
    if base == 0x0003:
        return struct.unpack("<i", raw)[0]
    if base == 0x000B:
        return bool(struct.unpack("<H", raw)[0])
    if base == 0x0040:
        return _filetime(struct.unpack("<Q", raw)[0])
    if base == 0x0002:
        return struct.unpack("<h", raw)[0]
    if base in (0x0014, 0x0006, 0x0007):
        return struct.unpack("<q", raw)[0]
    if base in (0x001F, 0x001E) or base & 0x8000:
        return _decode(raw, base)
    return bytes(raw)


def _filetime(ft: int):
    if ft <= 0 or ft >= 0x7FFFFFFFFFFFFFFF:
        return None
    try:
        return _dt.datetime(1601, 1, 1, tzinfo=_dt.timezone.utc) + _dt.timedelta(microseconds=ft // 10)
    except OverflowError:
        return None


def _next_tag(st: _Stream) -> Optional[int]:
    return None if st.at_end() else st.u32()


def _message(st: _Stream, depth: int, ctx: _Ctx) -> Message:
    msg = Message()
    while True:
        tag = _next_tag(st)
        if tag is None:
            if depth:
                raise FtsParseError("truncated", "attached message not closed")
            return msg
        if tag == END_EMBED:
            if not depth:
                raise FtsParseError("bad_structure", "EndEmbed outside an attachment")
            return msg
        if tag in (START_RECIP, NEW_ATTACH):
            ctx.part()
        if tag == START_RECIP:
            msg.recipients.append(_until(st, END_TO_RECIP, ctx))
        elif tag == NEW_ATTACH:
            msg.attachments.append(_attachment(st, depth, ctx))
        elif tag in MARKERS:
            raise FtsParseError("bad_structure", f"unexpected marker 0x{tag:08X}")
        else:
            k, v = _read_value(st, tag, ctx, None)
            if v is not None:
                msg.props.setdefault(k, v)


def _until(st, end, ctx) -> Dict[Any, Any]:
    props: Dict[Any, Any] = {}
    while True:
        tag = _next_tag(st)
        if tag is None:
            raise FtsParseError("truncated", "recipient not closed")
        if tag == end:
            return props
        if tag in MARKERS:
            raise FtsParseError("bad_structure", f"unexpected marker 0x{tag:08X} in recipient")
        k, v = _read_value(st, tag, ctx, None)
        if v is not None:
            props.setdefault(k, v)


def _attachment(st, depth, ctx) -> Attachment:
    att = Attachment()
    while True:
        tag = _next_tag(st)
        if tag is None:
            raise FtsParseError("truncated", "attachment not closed")
        if tag == END_ATTACH:
            return att
        if tag == START_EMBED:
            if depth + 1 > MAX_DEPTH or att.embedded is not None:
                raise FtsParseError("too_deep" if depth + 1 > MAX_DEPTH else "bad_structure", "attached message")
            att.embedded = _message(st, depth + 1, ctx)
        elif tag in MARKERS:
            raise FtsParseError("bad_structure", f"unexpected marker 0x{tag:08X} in attachment")
        else:
            # only top-level attachment bytes are kept; nested ones are only measured
            k, v = _read_value(st, tag, ctx, att if depth == 0 else None)
            if v is not None:
                att.props.setdefault(k, v)


def parse(src, *, spill_dir: Optional[str] = None, spill_threshold: int = 1024 * 1024) -> Message:
    """Parse a framed blob (bytes or a path). Raises :class:`FtsParseError`; spill
    files of a failed parse are removed."""
    ctx = _Ctx(spill_dir, spill_threshold)
    f = open(src, "rb") if isinstance(src, (str, os.PathLike)) else io.BytesIO(src)
    try:
        with f:
            return _message(_Stream(f), 0, ctx)
    except FtsParseError:
        _remove(ctx.spilled)
        raise
    except OSError:
        _remove(ctx.spilled)
        raise
    except Exception as e:  # noqa: BLE001 - belt and braces: anything else is a malformed blob
        _remove(ctx.spilled)
        raise FtsParseError("bad_structure", f"{type(e).__name__}: {e}") from None
    except BaseException:
        _remove(ctx.spilled)
        raise


def _remove(paths):
    for p in paths:
        try:
            os.remove(p)
        except OSError:
            pass


# ── compressed RTF (MS-OXRTFCP) and RTF → HTML/text (MS-OXRTFEX) ──────────
_RTF_PREBUF = (b"{\\rtf1\\ansi\\mac\\deff0\\deftab720{\\fonttbl;}{\\f0\\fnil \\froman \\fswiss \\fmodern "
               b"\\fscript \\fdecor MS Sans SerifSymbolArialTimes New RomanCourier{\\colortbl\\red0\\green0"
               b"\\blue0\r\n\\par \\pard\\plain\\f0\\fs20\\b\\i\\u\\tab\\tx")


def decompress_rtf(data: bytes) -> bytes:
    if len(data) < 16:
        raise FtsParseError("bad_rtf", "short header")
    comp_size, raw_size, magic, crc = struct.unpack_from("<IIII", data)
    if comp_size != len(data) - 4 or raw_size > MAX_RTF:
        raise FtsParseError("bad_rtf", "sizes")
    body = data[16:]
    if magic == 0x414C454D:  # MELA: stored uncompressed
        return body[:raw_size]
    if magic != 0x75465A4C:
        raise FtsParseError("bad_rtf", f"magic 0x{magic:08X}")
    if zlib.crc32(body, 0xFFFFFFFF) ^ 0xFFFFFFFF != crc:
        raise FtsParseError("bad_rtf", "crc")
    dic = bytearray(4096)
    dic[:len(_RTF_PREBUF)] = _RTF_PREBUF
    wpos, out, i, n = len(_RTF_PREBUF), bytearray(), 0, len(body)
    while i < n:
        flags = body[i]
        i += 1
        for bit in range(8):
            if i >= n:
                break
            if flags >> bit & 1:
                if i + 1 >= n:
                    raise FtsParseError("bad_rtf", "truncated reference")
                ref = body[i] << 8 | body[i + 1]
                i += 2
                off, ln = ref >> 4, (ref & 0xF) + 2
                if off == wpos:
                    return bytes(out)
                for k in range(ln):
                    c = dic[(off + k) & 0xFFF]
                    out.append(c)
                    dic[wpos] = c
                    wpos = (wpos + 1) & 0xFFF
            else:
                c = body[i]
                i += 1
                out.append(c)
                dic[wpos] = c
                wpos = (wpos + 1) & 0xFFF
            if len(out) > raw_size + 4096:
                raise FtsParseError("bad_rtf", "output overruns raw size")
    return bytes(out)


_RTF_TOKEN = re.compile(rb"\\([a-zA-Z]{1,32})(-?\d{1,10})? ?|\\'([0-9a-fA-F]{2})|\\([^a-zA-Z])|([{}])|[\r\n]+|([^\\{}\r\n]+)")
_RTF_SKIP = {b"fonttbl", b"colortbl", b"stylesheet", b"info", b"pict", b"header", b"footer", b"headerl",
             b"headerr", b"footerl", b"footerr", b"listtable", b"listoverridetable", b"rsidtbl", b"generator",
             b"xmlnstbl", b"themedata", b"colorschememapping", b"latentstyles", b"datastore", b"object",
             b"fldinst", b"filetbl", b"revtbl", b"pgdsctbl", b"mmathPr", b"wgrffmtfilter"}


def rtf_body(rtf: bytes):
    """Return ("html", text) for HTML encapsulated in RTF, else ("text", text)."""
    html_mode = b"\\fromhtml1" in rtf[:1024]
    m = re.search(rb"\\ansicpg(\d+)", rtf[:1024])
    codec = _codec(int(m.group(1))) if m else "cp1252"
    out: List[str] = []
    pend = bytearray()  # \'hh bytes waiting to be decoded together (multibyte code pages)
    # state per group: [skip, htmltag, htmlrtf, uc]
    stack, st = [], [False, False, False, 1]
    first_in_group = False
    unicode_skip = 0

    def flush():
        if pend:
            out.append(pend.decode(codec, "replace"))
            pend.clear()

    def emit(s):
        if st[0]:
            return
        if html_mode and st[2] and not st[1]:
            return
        flush()
        out.append(s)

    for mt in _RTF_TOKEN.finditer(rtf):
        word, num, hexb, sym, brace, text = mt.groups()
        if brace:
            flush()
            if brace == b"{":
                stack.append(st)
                st = list(st)
                first_in_group = True
                if len(stack) > 512:
                    raise FtsParseError("bad_rtf", "groups nested too deep")
            else:
                st = stack.pop() if stack else st
                first_in_group = False
            unicode_skip = 0
            continue
        was_first, first_in_group = first_in_group, False
        if unicode_skip and (hexb or text):
            if text and len(text) > unicode_skip:
                text = text[unicode_skip:]
                unicode_skip = 0
            else:
                unicode_skip -= 1 if hexb else len(text)
                continue
        if sym is not None:
            if sym == b"*":
                if was_first:
                    first_in_group = True  # the destination word follows
                    st[0] = st[0] or "pending*"
                continue
            if sym in (b"\\", b"{", b"}"):
                emit(sym.decode())
            elif sym == b"~":
                emit("\xa0")
            continue
        if word is not None:
            if st[0] == "pending*":  # {\*\dest ...}
                if word in (b"htmltag",):
                    st[0], st[1] = False, True
                else:
                    st[0] = True
                continue
            if was_first and word in _RTF_SKIP:
                st[0] = True
                continue
            if word == b"htmlrtf":
                st[2] = num != b"0"
            elif word in (b"par", b"line"):
                emit("\r\n")
            elif word == b"tab":
                emit("\t")
            elif word == b"uc" and num is not None:
                st[3] = max(0, int(num))
            elif word == b"u" and num is not None:
                v = int(num)
                emit(chr(v + 65536 if v < 0 else v) if -32768 <= v <= 65535 else "\ufffd")
                unicode_skip = st[3]
            continue
        if hexb is not None:
            if not st[0] and not (html_mode and st[2] and not st[1]):
                pend.append(int(hexb, 16))
            continue
        if text:
            emit(text.decode(codec, "replace"))
    flush()
    # \u writes a character above U+FFFF as two halves; one alone is not text.
    body = "".join(out).encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")
    return ("html" if html_mode else "text"), _clean(body)


# ── Graph-shaped output ─────────────────────────────────────────────────────
_ELEMENT = re.compile(r"(script|style|head|hr)\b", re.I)
_CLOSED = {name: re.compile(rf"</{name}\s*>", re.I) for name in ("script", "style", "head")}
_META_CS = re.compile(r"(<meta\b[^<>]{0,512}?charset\s{0,16}=\s{0,16})[\"']?[-\w]+", re.I)
_SMIME_TYPES = {"application/pkcs7-mime", "application/x-pkcs7-mime", "multipart/signed"}
_MEETING = {  # message class → (@odata.type, meetingMessageType[, responseType])
    "ipm.schedule.meeting.request": ("#microsoft.graph.eventMessageRequest", "meetingRequest", None),
    "ipm.schedule.meeting.canceled": ("#microsoft.graph.eventMessage", "meetingCancelled", None),
    "ipm.schedule.meeting.resp.pos": ("#microsoft.graph.eventMessageResponse", "meetingAccepted", "accepted"),
    "ipm.schedule.meeting.resp.neg": ("#microsoft.graph.eventMessageResponse", "meetingDeclined", "declined"),
    "ipm.schedule.meeting.resp.tent": ("#microsoft.graph.eventMessageResponse", "meetingTentativelyAccepted",
                                       "tentativelyAccepted"),
}


def html_to_text(h: str) -> str:
    """Script, style, head, comments and tags become a space; Graph renders <hr> as 32 underscores. One pass: an end
    that is not there is looked for once."""
    out: List[str] = []
    at, missing = 0, set()

    def after(kind, find):
        """The end of the part that begins here; None: it has none."""
        if kind in missing:
            return None
        end = find()
        if end is None:
            missing.add(kind)
        return end

    def closed(name, start):
        m = _CLOSED[name].search(h, start)
        return m and m.end()

    while (lt := h.find("<", at)) >= 0:
        out.append(h[at:lt])
        end, space = None, " "
        element = _ELEMENT.match(h, lt + 1)
        name = element and element.group(1).lower()
        if name in _CLOSED:
            end = after(name, lambda: closed(name, element.end()))
        elif h.startswith("<!--", lt):
            end = after("-->", lambda: (i + 3 if (i := h.find("-->", lt + 4)) >= 0 else None))
        if end is None:
            end = after(">", lambda: (i + 1 if (i := h.find(">", lt + 1)) >= 0 else None))
            if end == lt + 2:       # "<>" is text; a tag may begin with it
                out.append("<")
                at = lt + 1
                continue
            if end and name == "hr":
                space = " " + "_" * 32 + " "
        if end is None:             # no ">" behind this: all that is left is text
            out.append(h[lt:])
            at = len(h)
            break
        out.append(space)
        at = end
    out.append(h[at:])
    return _html.unescape("".join(out))


def _preview(text: str) -> str:
    """The first PREVIEW_LEN characters of ``text`` with its white space collapsed: that many words hold them, so a
    body of any size costs the same (collapsing whole bodies was 4.5 % of all worker CPU, real-tenant run 6)."""
    return " ".join(text.split(None, PREVIEW_LEN)[:PREVIEW_LEN])[:PREVIEW_LEN]


def _iso(d) -> Optional[str]:
    return d.strftime("%Y-%m-%dT%H:%M:%SZ") if d else None


def _strings(props: Dict[Any, Any], codec: str) -> None:
    for k, v in props.items():
        if isinstance(v, _S8):
            props[k] = _clean(bytes(v).decode(codec, "replace"))
        elif isinstance(v, list):
            props[k] = [_clean(bytes(x).decode(codec, "replace")) if isinstance(x, _S8) else x for x in v]


def _message_codec(m: Message) -> str:
    cp = m.props.get(0x3FFD0003) or m.props.get(0x3FDE0003)
    return _codec(cp) if cp else "cp1252"


def _decode_tree(m: Message) -> None:
    codec = _message_codec(m)
    _strings(m.props, codec)
    for r in m.recipients:
        _strings(r, codec)
    for a in m.attachments:
        _strings(a.props, codec)
        if a.embedded is not None:
            _decode_tree(a.embedded)


def _body(m: Message):
    p = m.props
    html_b, rtf_c, text = p.get(0x10130102), p.get(0x10090102), p.get(0x1000001F)
    native = p.get(0x10160003)
    if html_b is not None:
        cp = p.get(0x3FDE0003)
        h = _clean(bytes(html_b).decode(_codec(cp) if cp else "utf-8", "replace"))
        return "html", _META_CS.sub(r"\1utf-8", h, count=1)
    if rtf_c is not None and (native == 2 or text is None):
        return rtf_body(decompress_rtf(bytes(rtf_c)))
    return "text", text or ""


def _is_smime(m: Message) -> bool:
    cls = (m.props.get(0x001A001F) or "").lower()
    if cls.startswith("ipm.note.smime"):
        return True
    return any((a.props.get(0x370E001F) or "").lower() in _SMIME_TYPES for a in m.attachments)


def _dn_pairs(m: Message, cache: Dict[str, str]) -> None:
    p = m.props
    for dn, smtp in ((0x0C1F001F, 0x5D01001F), (0x0065001F, 0x5D02001F), (0x0076001F, 0x5D07001F),
                     (0x0078001F, 0x5D08001F)):
        if p.get(dn) and p.get(smtp) and p[dn].startswith("/"):
            cache[p[dn].lower()] = p[smtp]
    for r in m.recipients:
        if r.get(0x3003001F) and r.get(0x39FE001F) and r[0x3003001F].startswith("/"):
            cache[r[0x3003001F].lower()] = r[0x39FE001F]


def _address(addr, atype, smtp, cache):
    if smtp:
        return smtp
    if addr and (atype or "").upper() == "EX":
        return cache.get(addr.lower(), addr)
    return addr


def _who(name, address):
    if not (name or address):
        return None
    return {"emailAddress": {"name": name or address, "address": address}}


def _recipients(m: Message, kind: int, cache) -> List[Dict[str, Any]]:
    out = []
    for r in m.recipients:
        if r.get(0x0C150003) == kind:
            a = _address(r.get(0x3003001F), r.get(0x3002001F), r.get(0x39FE001F), cache)
            out.append({"emailAddress": {"name": r.get(0x3001001F) or a, "address": a}})
    return out


def _attachment_json(i: int, a: Attachment) -> Dict[str, Any]:
    p = a.props
    method = p.get(0x37050003)
    if a.embedded is not None or method == 5:
        name = p.get(0x3001001F) or (a.embedded.props.get(0x0037001F) if a.embedded else None) or "attachment"
        odata, ctype = "#microsoft.graph.itemAttachment", None
    else:
        name = p.get(0x3707001F) or p.get(0x3704001F) or p.get(0x3001001F) or "attachment"
        ctype = p.get(0x370E001F) or mimetypes.guess_type(name)[0] or "application/octet-stream"
        odata = "#microsoft.graph.referenceAttachment" if method == 7 else "#microsoft.graph.fileAttachment"
    hidden = p.get(0x7FFE000B)
    inline = bool(hidden) if hidden is not None else bool((p.get(0x37140003) or 0) & 0x4)
    out = {"@odata.type": odata, "id": f"fts{i}", "name": name, "contentType": ctype,
           "size": p.get(0x0E200003) or a.data_size, "isInline": inline,
           "contentId": p.get(0x3712001F), "contentLocation": p.get(0x3713001F)}
    if odata == "#microsoft.graph.fileAttachment":
        out["@odata.mediaContentType"] = ctype
    return out


def to_graph(m: Message, dn_cache: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    """The Graph message JSON staging would have read back (minus server-only ids)."""
    cache = dn_cache if dn_cache is not None else {}
    p = m.props
    _dn_pairs(m, cache)
    smime = _is_smime(m)
    ctype, content = ("text", "") if smime else _body(m)
    preview = "" if smime else _preview(html_to_text(content) if ctype == "html" else content)
    flags = p.get(0x0E070003) or 0
    atts = [_attachment_json(i, a) for i, a in enumerate(m.attachments)]
    cls = p.get(0x001A001F) or "IPM.Note"
    g: Dict[str, Any] = {
        "createdDateTime": _iso(p.get(0x30070040)),
        "lastModifiedDateTime": _iso(p.get(0x30080040)),
        "categories": list(p.get(KEYWORDS) or []),
        # An item that was never sent or delivered has the time it was made, as in Graph.
        "receivedDateTime": _iso(p.get(0x0E060040) or p.get(0x30070040)),
        "sentDateTime": _iso(p.get(0x00390040) or p.get(0x30070040)),
        "hasAttachments": any(not a["isInline"] for a in atts),
        "internetMessageId": p.get(0x1035001F),
        "subject": p.get(0x0037001F) or "",
        "bodyPreview": preview,
        "importance": {0: "low", 2: "high"}.get(p.get(0x00170003), "normal"),
        "conversationIndex": base64.b64encode(p[0x00710102]).decode() if p.get(0x00710102) else None,
        "isDeliveryReceiptRequested": p.get(0x0023000B, False),
        "isReadReceiptRequested": p.get(0x0029000B, False),
        "isRead": bool(flags & 0x1),
        "isDraft": bool(flags & 0x8),
        "body": {"contentType": ctype, "content": content},
        "toRecipients": _recipients(m, 1, cache),
        "ccRecipients": _recipients(m, 2, cache),
        "bccRecipients": _recipients(m, 3, cache),
        "replyTo": [],
        "flag": {"flagStatus": {1: "complete", 2: "flagged"}.get(p.get(0x10900003), "notFlagged")},
        "attachments": atts,
    }
    sender = _who(p.get(0x0C1A001F), _address(p.get(0x0C1F001F), p.get(0x0C1E001F), p.get(0x5D01001F), cache))
    frm = _who(p.get(0x0042001F), _address(p.get(0x0065001F), p.get(0x0064001F), p.get(0x5D02001F), cache))
    if sender:
        g["sender"] = sender
    if frm:
        g["from"] = frm
    meeting = _MEETING.get(cls.lower())
    if meeting:
        g["@odata.type"], g["meetingMessageType"] = meeting[0], meeting[1]
        if meeting[2]:
            g["responseType"] = meeting[2]
        for k, prop in (("startDateTime", APPT_START), ("endDateTime", APPT_END)):
            d = p.get(prop)
            if d:
                g[k] = {"dateTime": d.strftime("%Y-%m-%dT%H:%M:%S.0000000"), "timeZone": "UTC"}
    return g


@dataclass
class Enriched:
    name: str
    patch: Dict[str, Any]
    raw: Dict[str, Any]
    attachments: List[Dict[str, Any]]  # plan_archive_attachments shape; "data" or "path"

    def cleanup(self) -> None:
        _remove([a["path"] for a in self.attachments if a.get("path")])


def enrich_from_blob(src, *, spill_dir: Optional[str] = None, spill_threshold: int = 1024 * 1024,
                     dn_cache: Optional[Dict[str, str]] = None) -> Enriched:
    """Blob → the row update staging would have produced. ``dn_cache`` maps
    Exchange legacy DNs to SMTP across the items of one mailbox."""
    from shared.archive_enrich import enrichment_from_message
    msg = parse(src, spill_dir=spill_dir, spill_threshold=spill_threshold)
    spilled = [a.path for a in msg.attachments if a.path]
    try:
        _decode_tree(msg)
        raw = to_graph(msg, dn_cache)
    except FtsParseError:
        _remove(spilled)
        raise
    except Exception as e:  # noqa: BLE001 - fail closed with the typed error
        _remove(spilled)
        raise FtsParseError("bad_structure", f"{type(e).__name__}: {e}") from None
    plans = []
    for a, aj in zip(msg.attachments, raw["attachments"], strict=True):
        if aj["@odata.type"] != "#microsoft.graph.fileAttachment":
            _remove([a.path] if a.path else [])
            continue
        # ATTACH_DATA with length zero is an actual file. No property at
        # all requires the staging fallback, even when the reported size is 0.
        if a.sha256 is None:
            _remove(spilled)
            raise FtsParseError("missing_attachment_data", "file attachment has no data property")
        plans.append({"att_id": aj["id"], "name": aj["name"], "content_type": aj["contentType"],
                      "is_inline": aj["isInline"], "content_id": aj["contentId"], "data": a.data,
                      "path": a.path, "size": a.data_size, "content_hash": a.sha256})
    e = enrichment_from_message(raw)
    patch = dict(e["extra_data_patch"], enrich_source="fts", attachment_count=len(raw["attachments"]),
                 message_class=msg.props.get(0x001A001F))
    if _is_smime(msg):
        patch["body_unavailable"] = "smime"
    return Enriched(name=e["name"], patch=patch, raw=raw, attachments=plans)
