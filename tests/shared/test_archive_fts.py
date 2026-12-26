"""Local parser for archive exportItems blobs (shared/archive_fts.py).

Synthetic blobs (tests/shared/fts_writer.py) prove the structure, code page, RTF,
S/MIME, spill and robustness rules and every product field per message shape. Real
blobs never live in the repo: set ARCHIVE_FTS_BLOB_DIR to a directory of ``<id>.fts``
files with a ``truth.json`` (the Graph JSON staging returned, keyed by id) beside it
or in its parent, and the real-blob comparison runs too."""
from __future__ import annotations

import base64
from collections import Counter
import hashlib
import json
import os
import pathlib
import random
import re
import struct
import sys

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from shared import archive_fts as fts  # noqa: E402
from shared import archive_enrich as ae  # noqa: E402

sys.path.insert(0, str(_ROOT / "tests" / "shared"))
from fts_writer import (  # noqa: E402,F401 - re-exported for the other archive tests
    mk, ustr, s8, i32, boolp, binp, ft, frame, recip, basic_msg, attach, corpus,
    START_RECIP, END_RECIP, NEW_ATTACH, END_ATTACH, START_EMBED, END_EMBED,
)


# ── structure ───────────────────────────────────────────────────────────────
def test_parses_headers_recipients_and_attachment_bytes():
    blob = frame(basic_msg() + attach("a.pdf", b"%PDF-1 data"))
    e = fts.enrich_from_blob(blob)
    raw = e.raw
    assert e.name == "Hello"
    assert raw["subject"] == "Hello"
    assert raw["from"] == {"emailAddress": {"name": "Ann", "address": "ann@x.com"}}
    assert [r["emailAddress"]["address"] for r in raw["toRecipients"]] == ["bob@x.com"]
    assert [r["emailAddress"]["address"] for r in raw["ccRecipients"]] == ["cy@x.com"]
    assert raw["body"] == {"contentType": "text", "content": "plain body"}
    assert raw["hasAttachments"] is True
    (a,) = raw["attachments"]
    assert a["name"] == "a.pdf" and a["contentType"] == "application/pdf" and "contentBytes" not in a
    (p,) = e.attachments
    assert p["data"] == b"%PDF-1 data" and p["content_hash"] == hashlib.sha256(b"%PDF-1 data").hexdigest()
    assert p["att_id"] == a["id"] and p["is_inline"] is False


def test_patch_is_exactly_enrichment_from_message_of_raw_plus_source():
    e = fts.enrich_from_blob(frame(basic_msg()))
    want = ae.enrichment_from_message(e.raw)
    assert e.name == want["name"]
    extra = {"enrich_source", "attachment_count", "message_class"}
    assert {k: v for k, v in e.patch.items() if k not in extra} == want["extra_data_patch"]
    assert (e.patch["enrich_source"], e.patch["attachment_count"], e.patch["message_class"]) == ("fts", 0, "IPM.Note")


def test_inline_only_mail_has_no_attachments_flag():
    blob = frame(basic_msg() + attach("i.png", b"png", hidden=True, cid="img1", mime="image/png"))
    raw = fts.enrich_from_blob(blob).raw
    assert raw["hasAttachments"] is False
    assert raw["attachments"][0]["isInline"] is True and raw["attachments"][0]["contentId"] == "img1"


def test_missing_attachment_property_is_not_an_empty_file(tmp_path):
    missing = NEW_ATTACH + i32(0x37050003, 1) + ustr(0x3707001F, "absent") + END_ATTACH
    blob = frame(basic_msg() + attach("saved", b"spilled") + missing)
    with pytest.raises(fts.FtsParseError) as error:
        fts.enrich_from_blob(blob, spill_dir=str(tmp_path), spill_threshold=2)
    assert error.value.reason == "missing_attachment_data"
    assert not list(tmp_path.iterdir())


def test_split_across_frame_chunks_is_joined():
    blob = frame(basic_msg() + attach("a.bin", os.urandom(5000)), chunk=7)
    assert fts.enrich_from_blob(blob).raw["subject"] == "Hello"


def test_embedded_message_is_parsed_recursively_and_listed_as_item_attachment():
    inner = ustr(0x0037001F, "inner subj") + ustr(0x001A001F, "IPM.Note") + recip(1, "Z", "z@x.com")
    att = NEW_ATTACH + i32(0x37050003, 5) + ustr(0x3001001F, "fwd") + START_EMBED + inner + END_EMBED + END_ATTACH
    msg = fts.parse(frame(basic_msg() + att))
    assert msg.attachments[0].embedded.props[0x0037001F] == "inner subj"
    e = fts.enrich_from_blob(frame(basic_msg() + att))
    a = e.raw["attachments"][0]
    assert a["@odata.type"] == "#microsoft.graph.itemAttachment" and a["name"] == "fwd"
    assert e.attachments == []  # nested mail rides in the opaque blob, like staging


def test_embedding_deeper_than_limit_fails_closed():
    nest = ustr(0x0037001F, "x")
    for _ in range(fts.MAX_DEPTH + 1):
        nest = ustr(0x0037001F, "x") + NEW_ATTACH + i32(0x37050003, 5) + START_EMBED + nest + END_EMBED + END_ATTACH
    with pytest.raises(fts.FtsParseError) as ei:
        fts.parse(frame(nest))
    assert ei.value.reason == "too_deep"


def test_string8_uses_message_codepage_then_cp1252():
    # 0xE9 = é in cp1252; 0xE9 = й in cp1251
    s = s8(0x0037001E, b"caf\xe9")
    assert fts.enrich_from_blob(frame(s)).raw["subject"] == "café"
    assert fts.enrich_from_blob(frame(i32(0x3FFD0003, 1251) + s)).raw["subject"] == "cafй"
    # codepage after the string still applies (decoded at the end)
    assert fts.enrich_from_blob(frame(s + i32(0x3FFD0003, 1251))).raw["subject"] == "cafй"


def test_codepage_tagged_strings_and_multivalued_categories():
    sub = "Grüße".encode("utf-16-le") + b"\0\0"
    cats = [c.encode("utf-16-le") + b"\0\0" for c in ("Red", "Blue")]
    named = (struct.pack("<I", 0x800094B0) + bytes.fromhex("2903020000000000C000000000000046") + b"\1"
             + "Keywords".encode("utf-16-le") + b"\0\0" + struct.pack("<I", 2)
             + b"".join(struct.pack("<I", len(c)) + c for c in cats))
    blob = frame(struct.pack("<II", 0x003784B0, len(sub)) + sub + named)
    raw = fts.enrich_from_blob(blob).raw
    assert raw["subject"] == "Grüße" and raw["categories"] == ["Red", "Blue"]


def test_exchange_dn_sender_resolves_from_same_item_and_mailbox_cache():
    dn = "/O=EXCHANGELABS/OU=EXCHANGE ADMINISTRATIVE GROUP/CN=RECIPIENTS/CN=ann"
    ex = (ustr(0x0037001F, "s") + ustr(0x0042001F, "Ann") + ustr(0x0065001F, dn) + ustr(0x0064001F, "EX")
          + ustr(0x0C1A001F, "Ann") + ustr(0x0C1F001F, dn) + ustr(0x0C1E001F, "EX"))
    cache = {}
    paired = ex + ustr(0x5D01001F, "ann@x.com")
    assert fts.enrich_from_blob(frame(paired), dn_cache=cache).raw["from"]["emailAddress"]["address"] == "ann@x.com"
    assert cache == {dn.lower(): "ann@x.com"}
    # a later item from the same mailbox with only the DN resolves via the cache
    assert fts.enrich_from_blob(frame(ex), dn_cache=cache).raw["sender"]["emailAddress"]["address"] == "ann@x.com"


# ── bodies: HTML charset, RTF (LZFu + de-encapsulation), S/MIME ────────────
def test_html_body_is_decoded_with_internet_codepage_and_meta_rewritten_to_utf8():
    h = '<html><head><meta http-equiv="Content-Type" content="text/html; charset=iso-8859-1"></head><body>caf\xe9<hr>x</body></html>'
    blob = frame(i32(0x3FDE0003, 28591) + binp(0x10130102, h.encode("latin-1")))
    raw = fts.enrich_from_blob(blob).raw
    assert raw["body"]["contentType"] == "html"
    assert "café" in raw["body"]["content"] and "charset=utf-8" in raw["body"]["content"]
    assert raw["bodyPreview"] == "café " + "_" * 32 + " x"


def _mela(rtf: bytes) -> bytes:  # uncompressed RTF container (MS-OXRTFCP "MELA")
    return struct.pack("<IIII", len(rtf) + 12, len(rtf), 0x414C454D, 0) + rtf


def test_lzfu_decompresses_spec_example():
    # MS-OXRTFCP 3.1.1 example 1
    comp = bytes.fromhex("2d0000002b0000004c5a4675f1c5c7a703000a007263706731323542320af32068656c090020627705b06c647d0a800fa0")
    assert fts.decompress_rtf(comp) == b"{\\rtf1\\ansi\\ansicpg1252\\pard hello world}\r\n"


def test_lzfu_bad_crc_or_header_fails_closed():
    comp = bytearray(bytes.fromhex("2d0000002b0000004c5a4675f1c5c7a703000a007263706731323542320af32068656c090020627705b06c647d0a800fa0"))
    comp[20] ^= 0xFF
    with pytest.raises(fts.FtsParseError):
        fts.decompress_rtf(bytes(comp))
    with pytest.raises(fts.FtsParseError):
        fts.decompress_rtf(b"\0" * 8)


def test_rtf_encapsulated_html_is_extracted():
    rtf = (rb"{\rtf1\ansi\ansicpg1252\fromhtml1 \deff0{\fonttbl{\f0\fswiss Arial;}}"
           rb"{\*\htmltag19 <html>}{\*\htmltag34 <head>}{\*\htmltag41 </head>}{\*\htmltag50 <body>}"
           rb"\htmlrtf {\htmlrtf0 caf\'e9 \{x\}\par\htmlrtf }\htmlrtf0 "
           rb"{\*\htmltag58 </body>}{\*\htmltag27 </html>}}")
    blob = frame(i32(0x10160003, 2) + binp(0x10090102, _mela(rtf)))
    raw = fts.enrich_from_blob(blob).raw
    assert raw["body"]["contentType"] == "html"
    assert raw["body"]["content"] == "<html><head></head><body>café {x}\r\n</body></html>"


def test_rtf_plain_body_is_converted_to_text():
    rtf = rb"{\rtf1\ansi\ansicpg1252{\fonttbl{\f0 Arial;}}{\colortbl;\red0\green0\blue0;}\f0 Line one\par Line \u8364? two\tab end}"
    blob = frame(i32(0x10160003, 2) + binp(0x10090102, _mela(rtf)))
    raw = fts.enrich_from_blob(blob).raw
    assert raw["body"] == {"contentType": "text", "content": "Line one\r\nLine € two\tend"}


def test_smime_message_keeps_headers_but_marks_body_unavailable():
    blob = frame(ustr(0x0037001F, "secret") + ustr(0x001A001F, "IPM.Note.SMIME") + ustr(0x1000001F, "x")
                 + recip(1, "Bob", "bob@x.com") + attach("smime.p7m", b"\x30\x80", mime="application/pkcs7-mime"))
    e = fts.enrich_from_blob(blob)
    assert e.raw["subject"] == "secret" and e.raw["toRecipients"][0]["emailAddress"]["address"] == "bob@x.com"
    assert e.raw["body"] == {"contentType": "text", "content": ""} and e.raw["bodyPreview"] == ""
    assert e.patch["body_unavailable"] == "smime"


# ── bounded memory: big attachments spill to a temp file ───────────────────
def test_large_attachment_spills_to_temp_file_and_cleanup_removes_it(tmp_path):
    big = os.urandom(300_000)
    blob_file = tmp_path / "item.fts"
    blob_file.write_bytes(frame(basic_msg() + attach("big.bin", big), chunk=31680))
    e = fts.enrich_from_blob(str(blob_file), spill_dir=str(tmp_path), spill_threshold=64 * 1024)
    (p,) = e.attachments
    assert p["data"] is None and pathlib.Path(p["path"]).read_bytes() == big
    assert p["size"] == len(big) and p["content_hash"] == hashlib.sha256(big).hexdigest()
    e.cleanup()
    assert not pathlib.Path(p["path"]).exists()


def test_failed_parse_removes_its_spill_files(tmp_path):
    blob = frame(basic_msg() + attach("big.bin", os.urandom(200_000)))[:-10]
    with pytest.raises(fts.FtsParseError):
        fts.enrich_from_blob(blob, spill_dir=str(tmp_path), spill_threshold=1024)
    assert list(tmp_path.iterdir()) == []


# ── fail-closed robustness ─────────────────────────────────────────────────
@pytest.mark.parametrize("bad, reason", [
    (b"", "bad_frame"),
    (struct.pack("<II", 9, 0), "bad_frame"),
    (frame(b"") + struct.pack("<II", 2, 1000) + b"x", "truncated"),
    (frame(struct.pack("<I", 0x00370099) + b"xxxx"), "unknown_type"),
    (frame(END_EMBED), "bad_structure"),
    (frame(NEW_ATTACH + ustr(0x3707001F, "a")), "truncated"),
    (frame(START_RECIP + mk(0x40000003)), "bad_structure"),
])
def test_malformed_inputs_raise_typed_error(bad, reason):
    with pytest.raises(fts.FtsParseError) as ei:
        fts.parse(bad)
    assert ei.value.reason == reason


def _real_blobs():
    d = os.getenv("ARCHIVE_FTS_BLOB_DIR")
    return {f.stem: f.read_bytes() for f in sorted(pathlib.Path(d).glob("*.fts"))} if d else {}


def test_truncation_bitflips_and_random_input_never_escape_the_typed_error():
    rng = random.Random(1234)
    seeds = [b for _, b, _ in corpus() if len(b) < 100_000]
    cases = [bytes(rng.getrandbits(8) for _ in range(rng.randint(0, 400))) for _ in range(200)]
    for b in seeds:
        cases += [b[:rng.randint(0, len(b))] for _ in range(40)]
        for _ in range(80):
            m = bytearray(b)
            for _ in range(rng.randint(1, 8)):
                m[rng.randrange(len(m))] = rng.getrandbits(8)
            cases.append(bytes(m))
    for c in cases:
        try:
            fts.enrich_from_blob(c)
        except fts.FtsParseError:
            pass


# ── every message shape: the Graph fields staging would have produced ────
def _addr(e):
    a = (e or {}).get("emailAddress") or {}
    return a.get("name"), a.get("address")


def _att(a):
    return (a.get("@odata.type"), a.get("name"), a.get("contentType"), a.get("size"), bool(a.get("isInline")),
            a.get("contentId"))


SHAPE = {
    "from": lambda g: _addr(g.get("from")),
    "sender": lambda g: _addr(g.get("sender")),
    "to": lambda g: [_addr(r) for r in g.get("toRecipients") or []],
    "cc": lambda g: [_addr(r) for r in g.get("ccRecipients") or []],
    "bcc": lambda g: [_addr(r) for r in g.get("bccRecipients") or []],
    "body.contentType": lambda g: g["body"]["contentType"],
    "body.content": lambda g: g["body"]["content"],
    "flag": lambda g: g["flag"]["flagStatus"],
    "attachments": lambda g: [_att(a) for a in g.get("attachments") or []],
}


@pytest.mark.parametrize("name, blob, want", corpus(), ids=[c[0] for c in corpus()])
def test_message_shape_produces_the_graph_fields(name, blob, want):
    g = fts.enrich_from_blob(blob, dn_cache={}).raw
    got = {k: SHAPE[k](g) if k in SHAPE else g.get(k) for k in want}
    assert got == want


# ── real blobs vs the Graph JSON staging produced (local only) ──────────────
_WS = re.compile(r"\s+")
_TAG = re.compile(r"<(script|style|head)\b.*?</\1\s*>|<!--.*?-->|<[^>]+>", re.S | re.I)


def _n(s):
    return _WS.sub(" ", s or "").strip()


def _laddr(e):
    name, addr = _addr(e)
    return name, (addr or "").lower()


def _body_text(b):
    import html as _h
    c = (b or {}).get("content") or ""
    return _n(_h.unescape(_TAG.sub(" ", c))) if (b or {}).get("contentType") == "html" else _n(c)


# field → extractor; every key a product reader uses
FIELDS = {
    "subject": lambda g: g.get("subject"),
    "from": lambda g: _laddr(g.get("from")),
    "sender": lambda g: _laddr(g.get("sender")),
    "toRecipients": lambda g: [_laddr(r) for r in g.get("toRecipients") or []],
    "ccRecipients": lambda g: [_laddr(r) for r in g.get("ccRecipients") or []],
    "bccRecipients": lambda g: [_laddr(r) for r in g.get("bccRecipients") or []],
    "replyTo": lambda g: [_laddr(r) for r in g.get("replyTo") or []],
    "sentDateTime": lambda g: g.get("sentDateTime"),
    "receivedDateTime": lambda g: g.get("receivedDateTime"),
    "hasAttachments": lambda g: g.get("hasAttachments"),
    "attachments": lambda g: sorted(map(_att, g.get("attachments") or []), key=str),
    "internetMessageId": lambda g: g.get("internetMessageId"),
    "conversationIndex": lambda g: g.get("conversationIndex"),
    "importance": lambda g: g.get("importance"),
    "isRead": lambda g: g.get("isRead"),
    "isDraft": lambda g: g.get("isDraft"),
    "isReadReceiptRequested": lambda g: g.get("isReadReceiptRequested"),
    "flag": lambda g: (g.get("flag") or {}).get("flagStatus"),
    "categories": lambda g: g.get("categories"),
    "body.contentType": lambda g: (g.get("body") or {}).get("contentType"),
    "body.text": lambda g: _body_text(g.get("body")),
    "bodyPreview": lambda g: _n(g.get("bodyPreview")),
    "@odata.type": lambda g: g.get("@odata.type"),
    "meetingMessageType": lambda g: g.get("meetingMessageType"),
    "startDateTime": lambda g: g.get("startDateTime"),
    "endDateTime": lambda g: g.get("endDateTime"),
}


def _file_bytes_match(parsed, graph):
    """Match by file identity and content, including multiplicity and empty payloads."""
    def signature(a, data):
        return a["name"], a.get("contentId"), bool(a.get("isInline")), len(data), hashlib.sha256(data).digest()

    files = [a for a in graph.get("attachments") or [] if a.get("@odata.type") == "#microsoft.graph.fileAttachment"]
    # Legacy truth files can have only metadata. Check every supplied payload.
    expected = Counter(signature(a, base64.b64decode(a["contentBytes"], validate=True))
                       for a in files if a.get("contentBytes") is not None)
    metadata = {a["id"]: a for a in parsed.raw["attachments"]}
    actual = Counter(signature(metadata[p["att_id"]], p["data"]) for p in parsed.attachments)
    return expected <= actual and len(parsed.attachments) == len(files)


def test_paired_files_detect_swap_of_same_size_and_dropped_duplicate():
    parsed = fts.enrich_from_blob(frame(basic_msg() + attach("a", b"x") + attach("b", b"y") + attach("a", b"x")))
    graph = {"attachments": [dict(a, contentBytes=base64.b64encode(p["data"]).decode())
                             for a, p in zip(parsed.raw["attachments"], parsed.attachments, strict=True)]}
    assert _file_bytes_match(parsed, graph)
    a, b, _ = graph["attachments"]
    a["contentBytes"], b["contentBytes"] = b["contentBytes"], a["contentBytes"]
    assert not _file_bytes_match(parsed, graph)
    a["contentBytes"], b["contentBytes"] = b["contentBytes"], a["contentBytes"]
    parsed.attachments.pop()
    assert not _file_bytes_match(parsed, graph)


@pytest.mark.skipif(not os.getenv("ARCHIVE_FTS_BLOB_DIR"), reason="set ARCHIVE_FTS_BLOB_DIR to real blobs")
def test_every_product_field_matches_staged_graph_json_for_real_blobs():
    d = pathlib.Path(os.environ["ARCHIVE_FTS_BLOB_DIR"])
    truth_file = next(p for p in (d / "truth.json", d.parent / "truth.json") if p.exists())
    truth = json.loads(truth_file.read_text())
    blobs = _real_blobs()
    assert blobs
    cache, mismatches = {}, []
    for iid, blob in blobs.items():
        parsed = fts.enrich_from_blob(blob, dn_cache=cache)
        ours, theirs = parsed.raw, truth[iid]["raw"]
        if not _file_bytes_match(parsed, theirs):
            mismatches.append((iid[:8], "file payloads"))
        for f, get in FIELDS.items():
            if f == "bodyPreview":  # Graph caps the preview; ours is the same text, maybe longer
                o, t = get(ours), get(theirs)
                if o[:len(t)] != t or len(o) > 255:
                    mismatches.append((iid[:8], f, o[:80], t[:80]))
                continue
            if get(ours) != get(theirs):
                mismatches.append((iid[:8], f, get(ours), get(theirs)))
    assert mismatches == []


def test_the_preview_is_the_start_of_the_collapsed_body():
    for body in ("", "   ", "one", "  one \r\n\t two\u00a0\u2003three  ", "x" * 1000, "a " * 600, " a\n" * 600, "\x1c\x85a\x1fb",
                 "word " * 254 + "last  ", "w" * 254 + "   next", "w" * 255 + "   next", "ab " * 85, "ab " * 86):
        assert fts._preview(body) == re.sub(r"\s+", " ", body).strip()[:fts.PREVIEW_LEN], body
    assert all(bool(re.match(r"\s", chr(c))) == (not chr(c).split()) for c in range(0x3100))   # one idea of white space


def test_the_preview_does_not_cost_the_whole_body():
    """Real-tenant run 6: collapsing the white space of every body for its first 255 characters was 4.5 % of all worker CPU."""
    import time
    body, best = "lorem ipsum " * 200_000, []
    for call in (lambda: fts._preview(body), lambda: re.sub(r"\s+", " ", body)):
        took = []
        for _ in range(3):
            t = time.process_time()
            call()
            took.append(time.process_time() - t)
        best.append(min(took))
    assert best[0] * 10 < best[1]


# ── hostile content: a mail is written by whoever sent it ──────────────────
def _took(call):
    import time
    t = time.process_time()
    call()
    return time.process_time() - t


@pytest.mark.parametrize("piece", ["<script", "<style>", "<head x", "<!--", "<", "<hr ", "<meta ", "<meta charset", "</head   ",
                                   "<script></script ", "&#", "&amp"])
def test_html_costs_time_in_proportion_to_its_size(piece):
    """Regular expressions that look for a missing end again from every start took minutes for one megabyte."""
    html = (piece * (3_000_000 // len(piece))).encode()
    blob = frame(ustr(0x0037001F, "x") + binp(0x10130102, html))
    assert _took(lambda: fts.enrich_from_blob(blob)) < 6


def test_text_of_html_is_what_the_plain_rule_says():
    """The rule, as an expression (quadratic): whole script/style/head elements, comments and tags become a space."""
    rule = re.compile(r"<(script|style|head)\b.*?</\1\s*>|<!--.*?-->|<[^>]+>", re.S | re.I)
    pieces = ["<", ">", "<>", "a b", "<p>", "</p>", "<head>", "</head>", "</HEAD >", "<header>", "<style x>", "</style>", "<!--", "-->",
              "<script>", "</script>", "&lt;", "\n", "<br/>", "<!DOCTYPE html>", "é"]
    rng = random.Random(7)
    for _ in range(20_000):
        html = "".join(rng.choices(pieces, k=rng.randrange(1, 14)))
        import html as h
        assert fts.html_to_text(html) == h.unescape(rule.sub(" ", html)), html
    assert fts.html_to_text("a<hr width=1>b<HR>c").split() == ["a", "_" * 32, "b", "_" * 32, "c"]


def test_text_is_always_storable_in_postgres():
    """A NUL is refused by text columns and by ->>, half a surrogate pair by ->>."""
    for rtf in (rb"{\rtf1\ansi one\u0 ?two\'00 \u-10179 ?\u-8704 ?three\u-10179 ?}", rb"{\rtf1\ansi\fromhtml1 {\*\htmltag <p>}\u-10179 ?x\u0 }"):
        kind, text = fts.rtf_body(rtf)
        assert "\0" not in text and text.encode("utf-8")
    assert "two\U0001f600three\ufffd" in fts.rtf_body(rb"{\rtf1\ansi one\u0 ?two\'00\u-10179 ?\u-8704 ?three\u-10179 ?}")[1]
    e = fts.enrich_from_blob(frame(ustr(0x0037001F, "a\0b") + ustr(0x1000001F, "c\0d") + s8(0x3001001E, b"x\0y")
                                   + attach("n\0m", b"1") + recip(1, "p\0q", "r\0@x.com")))
    assert "\\u0000" not in json.dumps([e.name, e.patch, [a["name"] for a in e.attachments]])


def test_a_million_recipients_or_attachments_are_refused_not_collected():
    empty = struct.pack("<II", START_RECIP, END_RECIP) if isinstance(START_RECIP, int) else START_RECIP + END_RECIP
    with pytest.raises(fts.FtsParseError) as e:
        fts.enrich_from_blob(frame(basic_msg() + empty * (fts.MAX_PARTS + 1)))
    assert e.value.reason == "too_many"


def test_an_attachment_larger_than_what_is_held_in_memory_is_spilled(tmp_path, monkeypatch):
    monkeypatch.setattr(fts, "MAX_VALUE", 1000)
    e = fts.enrich_from_blob(frame(basic_msg() + attach("big", b"z" * 5000)), spill_dir=str(tmp_path), spill_threshold=100)
    assert e.attachments[0]["data"] is None and pathlib.Path(e.attachments[0]["path"]).read_bytes() == b"z" * 5000
    e.cleanup()
    assert not list(tmp_path.iterdir())


def test_a_small_compressed_body_cannot_unpack_into_gigabytes():
    import tracemalloc
    raw = 64 * 1024 * 1024
    refs = bytes([0xFF]) + b"\x00\x0f" * 8        # eight references of 17 bytes each
    body = refs * (raw // (17 * 8) + 1)
    import zlib as z
    comp = struct.pack("<IIII", len(body) + 12, raw, 0x75465A4C, z.crc32(body, 0xFFFFFFFF) ^ 0xFFFFFFFF) + body
    small = frame(ustr(0x0037001F, "x") + binp(0x10090102, comp))
    tracemalloc.start()
    try:
        with pytest.raises(fts.FtsParseError):
            fts.enrich_from_blob(small)
        assert tracemalloc.get_traced_memory()[1] < 200 * 1024 * 1024
    finally:
        tracemalloc.stop()


def test_an_office_file_without_a_type_of_its_own_gets_the_one_of_its_name():
    blob = frame(basic_msg() + attach("Plan.docx", b"PK", mime=""))
    assert fts.enrich_from_blob(blob).attachments[0]["content_type"].endswith("wordprocessingml.document")


def test_an_item_that_was_never_sent_has_the_time_it_was_made():
    raw = fts.enrich_from_blob(frame(ustr(0x0037001F, "draft") + ft(0x30070040, 13_000_000_000_000_000))).raw
    assert raw["sentDateTime"] == raw["receivedDateTime"] == raw["createdDateTime"] is not None
