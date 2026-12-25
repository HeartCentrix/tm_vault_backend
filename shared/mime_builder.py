"""Build RFC 5322 MIME multipart EML bytes from a Graph API message dict.

Used by the mail-export pipeline (restore-worker) to convert each backed-up
message blob into a standards-compliant email that Outlook, Thunderbird, Apple
Mail and eDiscovery tooling can parse without loss.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass
from email.message import EmailMessage
from email.parser import BytesParser
from email.policy import SMTP
from email.utils import encode_rfc2231, format_datetime, formataddr, parsedate_to_datetime
from typing import AsyncIterator, Iterable, List, Optional


@dataclass
class AttachmentRef:
    """Streaming attachment reference: name, content-type, and a bytes source.

    `data_stream` is an async generator that yields raw chunks; use when the
    attachment lives in Azure blob and we want to avoid loading it whole.
    `data_bytes` is the non-streaming alternative for tests and small blobs.
    """
    name: str
    content_type: str
    data_bytes: Optional[bytes] = None
    data_stream: Optional[AsyncIterator[bytes]] = None
    content_id: Optional[str] = None
    inline: bool = False


def _disposition(att: "AttachmentRef") -> str:
    """Content-Disposition (+ Content-ID) lines; non-ASCII or quoted names use RFC 2231."""
    name = att.name or "attachment"
    if name.isascii() and '"' not in name and "\\" not in name:
        fname = f'filename="{name}"'
    else:
        fname = "filename*=" + encode_rfc2231(name, "utf-8")
    lines = f"Content-Disposition: {'inline' if att.inline else 'attachment'}; {fname}\r\n"
    if att.content_id:
        lines += f"Content-ID: <{att.content_id.strip('<>')}>\r\n"
    return lines


def _format_addr(entry: dict) -> str:
    """Graph's emailAddress shape → RFC 5322 address with display-name encoded."""
    addr = entry.get("emailAddress", {}) or {}
    return formataddr((addr.get("name") or "", addr.get("address") or ""))


def _format_addr_list(entries) -> str:
    return ", ".join(_format_addr(e) for e in (entries or []))


def _parse_date(value: Optional[str]):
    if not value:
        return None
    try:
        return parsedate_to_datetime(value)
    except Exception:
        from datetime import datetime
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except Exception:
            return None


def _message_headers(graph_msg: dict) -> EmailMessage:
    msg = EmailMessage(policy=SMTP)

    msg["Subject"] = graph_msg.get("subject") or ""
    sender = graph_msg.get("from") or graph_msg.get("sender") or {}
    msg["From"] = _format_addr(sender)
    msg["To"] = _format_addr_list(graph_msg.get("toRecipients"))
    cc = _format_addr_list(graph_msg.get("ccRecipients"))
    if cc:
        msg["Cc"] = cc
    bcc = _format_addr_list(graph_msg.get("bccRecipients"))
    if bcc:
        msg["Bcc"] = bcc

    sent = _parse_date(graph_msg.get("sentDateTime") or graph_msg.get("receivedDateTime"))
    if sent:
        msg["Date"] = format_datetime(sent)

    imi = graph_msg.get("internetMessageId")
    if imi:
        msg["Message-ID"] = imi

    for h in graph_msg.get("internetMessageHeaders") or []:
        name, value = h.get("name"), h.get("value")
        if name and value and name.lower() in {"in-reply-to", "references", "return-path", "received"}:
            msg[name] = value

    return msg


def _base64_chunks(data: bytes):
    """57 bytes encode to a 76-character MIME line. Bound temporary copies."""
    block = 57 * 1024
    for start in range(0, len(data), block):
        yield base64.encodebytes(data[start:start + block]).replace(b"\n", b"\r\n")


def build_eml(graph_msg: dict, attachments: Iterable[AttachmentRef]) -> bytes:
    """Build a fully RFC 5322 compliant EML. Attachments are base64-encoded inline.

    For streaming attachments use build_eml_streaming instead — this function
    materializes attachment bytes in memory and is intended for tests or small
    messages only.
    """
    msg = _message_headers(graph_msg)
    body = graph_msg.get("body") or {}
    body_content = body.get("content") or ""
    body_type = (body.get("contentType") or "text").lower()
    if body_type == "html":
        import re
        plain = re.sub(r"<[^>]+>", "", body_content)
        msg.set_content(plain, subtype="plain", charset="utf-8")
        msg.add_alternative(body_content, subtype="html", charset="utf-8")
    else:
        msg.set_content(body_content, subtype="plain", charset="utf-8")

    # Attach related images to the HTML alternative before ordinary files
    # wrap the body in multipart/mixed. Keep the original Content-ID.
    related = msg.get_body(preferencelist=("html", "plain"))
    for att in sorted(attachments, key=lambda a: not a.inline):
        data = att.data_bytes
        if data is None:
            raise ValueError(
                f"AttachmentRef {att.name} has no data_bytes; "
                "use build_eml_streaming for streaming attachments."
            )
        maintype, _, subtype = (att.content_type or "application/octet-stream").partition("/")
        add = related.add_related if att.inline else msg.add_attachment
        if (maintype.lower(), subtype.lower()) == ("message", "rfc822"):
            # Passing raw bytes to add_attachment base64-encodes the message,
            # leaving a nested email that strict MIME readers cannot open.
            add(BytesParser(policy=SMTP).parsebytes(data), filename=att.name, cte="8bit")
            continue
        add(
            data,
            disposition="inline" if att.inline else "attachment",
            cid=f"<{att.content_id.strip('<>')}>" if att.content_id else None,
            maintype=maintype or "application",
            subtype=subtype or "octet-stream",
            filename=att.name,
        )

    return bytes(msg)


def _inline_attachment_refs(attachments) -> List[AttachmentRef]:
    """AttachmentRefs from a Graph message's inline ``fileAttachment`` dicts that
    already carry ``contentBytes`` — used when re-serializing a nested email that
    Graph expanded inline. Non-file / bytes-less entries are skipped."""
    refs: List[AttachmentRef] = []
    for a in attachments or []:
        cb = a.get("contentBytes") if isinstance(a, dict) else None
        if not cb:
            continue
        odata = (a.get("@odata.type") or "").lower()
        if odata and "fileattachment" not in odata:
            continue  # itemAttachment/referenceAttachment can't ride as bytes here
        try:
            refs.append(AttachmentRef(
                name=a.get("name") or "attachment",
                content_type=a.get("contentType") or "application/octet-stream",
                data_bytes=base64.b64decode(cb),
                inline=bool(a.get("isInline")),
                content_id=a.get("contentId") or a.get("contentID"),
            ))
        except Exception:
            continue
    return refs


def build_nested_message_attachment(nested_msg: dict) -> AttachmentRef:
    """Convert an ``itemAttachment``'s nested Graph message (mail-in-mail) into a
    ``message/rfc822`` :class:`AttachmentRef` carrying the nested email's full
    ``.eml`` bytes. Attaching this through the ordinary file-attachment path makes
    mail-in-mail embed natively in EML, MBOX **and** PST — for every mailbox type
    (primary / shared / archive), which all share this export layer. The nested
    email's own inline file attachments ride inside its ``.eml``.
    """
    nested = nested_msg or {}
    eml = build_eml(nested, _inline_attachment_refs(nested.get("attachments")))
    subject = (nested.get("subject") or "").strip() or "attached-message"
    safe = "".join(c if (c.isalnum() or c in " -._") else "_" for c in subject).strip()
    safe = safe[:120].strip() or "attached-message"
    return AttachmentRef(name=f"{safe}.eml", content_type="message/rfc822", data_bytes=eml)


async def build_eml_streaming(
    graph_msg: dict,
    attachments: Iterable[AttachmentRef],
) -> AsyncIterator[bytes]:
    """Stream EML bytes chunk-by-chunk. Attachments with a `data_stream` are
    base64-encoded on the fly — no attachment materializes fully in RAM."""

    headers_msg = _message_headers(graph_msg)
    refs = list(attachments)
    inline = [a for a in refs if a.inline]
    regular = [a for a in refs if not a.inline]

    import uuid as _uuid
    boundary = f"----=_Part_{_uuid.uuid4().hex}"
    headers_msg["MIME-Version"] = "1.0"
    headers_msg["Content-Type"] = f'multipart/mixed; boundary="{boundary}"'

    # Emit ONLY the header block. ``as_bytes`` on a body-less multipart message
    # auto-generates an empty body skeleton (``--boundary`` … ``--boundary--``),
    # whose premature closing boundary would truncate the parts we stream in
    # manually below. Cut at the header/body separator to keep the encoded,
    # folded headers while dropping that skeleton.
    _full = headers_msg.as_bytes(policy=SMTP)
    _sep = _full.find(b"\r\n\r\n")
    header_bytes = (_full[:_sep] if _sep != -1 else _full.rstrip(b"\r\n")) + b"\r\n\r\n"
    yield header_bytes

    body = graph_msg.get("body") or {}
    body_content = (body.get("content") or "").encode("utf-8")
    body_type = (body.get("contentType") or "text").lower()
    ctype = "text/html" if body_type == "html" else "text/plain"

    body_boundary = boundary
    if inline:
        body_boundary = f"----=_Related_{_uuid.uuid4().hex}"
        yield (f"--{boundary}\r\n"
               f'Content-Type: multipart/related; boundary="{body_boundary}"\r\n\r\n').encode("ascii")
    yield (
        f"--{body_boundary}\r\n"
        f"Content-Type: {ctype}; charset=utf-8\r\n"
        f"Content-Transfer-Encoding: base64\r\n\r\n"
    ).encode("ascii")
    for block in _base64_chunks(body_content):
        yield block
    for att in inline:
        async for part in _attachment_parts(body_boundary, att):
            yield part
    if inline:
        yield f"--{body_boundary}--\r\n".encode("ascii")
    for att in regular:
        async for part in _attachment_parts(boundary, att):
            yield part
    yield f"--{boundary}--\r\n".encode("ascii")


async def _attachment_parts(boundary: str, att: AttachmentRef) -> AsyncIterator[bytes]:
    maintype_sub = att.content_type or "application/octet-stream"
    # message/rfc822 (mail-in-mail) MUST NOT be base64-encoded — RFC 2046
    # §5.2.1 permits only 7bit/8bit/binary for message/* parts, and base64
    # here makes strict parsers (incl. eDiscovery tooling) drop the nested
    # email. Emit the nested .eml bytes verbatim under 8bit.
    is_message = maintype_sub.lower().startswith("message/")
    cte = "8bit" if is_message else "base64"
    yield (
        f"--{boundary}\r\n"
        f"Content-Type: {maintype_sub}\r\n"
        f"Content-Transfer-Encoding: {cte}\r\n"
        f"{_disposition(att)}\r\n"
    ).encode("ascii", "replace")

    if att.data_bytes is not None:
        if is_message:
            yield att.data_bytes + b"\r\n"
        else:
            for block in _base64_chunks(att.data_bytes):
                yield block
    elif att.data_stream is not None:
        if is_message:
            async for chunk in att.data_stream:
                yield chunk
            yield b"\r\n"
        else:
            buf = bytearray()
            async for chunk in att.data_stream:
                buf.extend(chunk)
                cut = (len(buf) // 57) * 57
                if cut:
                    for block in _base64_chunks(buf[:cut]):
                        yield block
                    del buf[:cut]
            if buf:
                yield base64.b64encode(bytes(buf)) + b"\r\n"
    else:
        raise ValueError(f"AttachmentRef {att.name} has no data")
