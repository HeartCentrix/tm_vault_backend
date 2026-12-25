"""Turn snapshot_items + related attachment/hosted rows into RenderMessage
instances, ordered chronologically, with reply-parent resolved and inline
image <img src> rewritten to offline paths.

Pure function — no IO. Consumers pre-fetch attachment + hosted dicts.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.parse import quote, unquote
from hashlib import sha1
from typing import Iterable, Literal, Optional
import html as ihtml
import re

import bleach

from shared.metadata_extractor import _build_event_detail
from workers.chat_export_worker.render.card_text import card_text


EventKind = Literal[
    "call_started", "call_ended", "call_recording_ended",
    "members_added", "members_removed", "chat_renamed",
    "teams_app_installed", "teams_app_removed", "unknown",
]

_ALLOWED_TAGS = {
    "p", "br", "div", "span", "a", "img", "strong", "b", "em", "i", "u",
    "code", "pre", "blockquote", "ul", "ol", "li", "table", "tr", "td", "th",
    "thead", "tbody", "h1", "h2", "h3", "h4", "h5", "h6", "hr",
}
_ALLOWED_ATTRS = {"*": ["class", "title"], "a": ["href", "target", "rel"], "img": ["src", "alt"]}


@dataclass
class Mention:
    text: str
    user_display_name: Optional[str]
    user_email: Optional[str]


@dataclass
class Reaction:
    emoji: str
    display_name: Optional[str]
    at: Optional[str]


# Microsoft Graph chat reactions arrive as named strings ("like",
# "heart", "laugh", ...) under reactionType. We render the actual
# Unicode glyph instead — operators reading an export want to see 👍
# not the word "like". Unknown / custom reactions fall through as
# the raw string so the data is never lost.
_REACTION_GLYPH = {
    "like":      "👍",
    "heart":     "❤️",
    "laugh":     "😂",
    "surprised": "😮",
    "sad":       "😢",
    "angry":     "😠",
    "thumbsup":  "👍",
    "thumbsdown":"👎",
    "yes":       "✅",
    "no":        "❌",
    "checkmark": "✅",
    "question":  "❓",
}


def _reaction_glyph(reaction_type: str) -> str:
    return _REACTION_GLYPH.get(
        (reaction_type or "").strip().lower(),
        reaction_type or "",
    )


@dataclass
class AttachmentRef:
    name: str
    local_path: str
    content_type: Optional[str]
    size: int
    unavailable: Optional[str] = None  # placeholder note: never captured at backup time


@dataclass
class QuotedParent:
    sender_name: str
    snippet: str


@dataclass
class EventDetail:
    kind: EventKind
    initiator: Optional[str]
    participants: list[str]
    duration_seconds: Optional[int]
    new_chat_name: Optional[str]
    members: list[str]
    raw_odata_type: str


@dataclass
class RenderMessage:
    id: str
    external_id: str
    created_at: Optional[datetime]
    last_edited_at: Optional[datetime]
    deleted_at: Optional[datetime]
    is_reply: bool
    reply_to_id: Optional[str]
    sender_name: str
    sender_email: Optional[str]
    sender_initials: str
    sender_color: str
    body_html: str
    body_is_html: bool
    mentions: list[Mention] = field(default_factory=list)
    reactions: list[Reaction] = field(default_factory=list)
    attachments: list[AttachmentRef] = field(default_factory=list)
    event: Optional[EventDetail] = None
    quoted_parent: Optional[QuotedParent] = None
    web_url: Optional[str] = None
    subject: Optional[str] = None
    cards: list[dict] = field(default_factory=list)   # card_text of each card in the message


def _initials(name: str) -> str:
    parts = [p for p in re.split(r"\s+", (name or "").strip()) if p]
    if not parts:
        return "?"
    if len(parts) == 1:
        return parts[0][:2].upper()
    return (parts[0][0] + parts[-1][0]).upper()


def _hsl_color(seed: str) -> str:
    h = int(sha1((seed or "anon").encode()).hexdigest()[:8], 16) % 360
    return f"hsl({h}deg, 50%, 55%)"


def _strip_html(h: str) -> str:
    return " ".join(ihtml.unescape(re.sub(r"<[^>]+>", " ", h or "")).split())


def _parse_iso(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        dt = s if isinstance(s, datetime) else datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None


def _iso_duration_to_seconds(iso: Optional[str]) -> Optional[int]:
    if not iso or not iso.startswith("PT"):
        return None
    m = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso)
    if not m:
        return None
    h, mn, s = (int(g) if g else 0 for g in m.groups())
    return h * 3600 + mn * 60 + s


class _OfflineBody(HTMLParser):
    """Resolve images only against this message's captured hosted content."""

    def __init__(self, hosted):
        super().__init__()
        self.paths = {str(item["hc_id"]): item["local_path"] for item in hosted}
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag != "img":
            # Bleach has already sanitized tags and their attributes.
            self.parts.append(self.get_starttag_text())
            return
        fields = dict(attrs)
        src = fields.get("src") or ""
        match = re.search(r"/hostedContents/([^?#]+?)/\$value(?:[?#]|$)", src, re.I)
        path = self.paths.get(unquote(match[1])) if match else None
        alt = ihtml.escape(fields.get("alt") or "Inline image")
        if path:
            self.parts.append(f'<img src="{quote(path)}" alt="{alt}">')
        else:
            self.parts.append(f'<span class="chat-source-note">{alt} unavailable</span>')

    def handle_endtag(self, tag):
        self.parts.append(f"</{tag}>")

    def handle_data(self, data):
        self.parts.append(ihtml.escape(data, quote=False))


def _offline_body(body: str, hosted: list[dict]) -> str:
    parser = _OfflineBody(hosted)
    parser.feed(_sanitize(body))
    parser.close()
    return "".join(parser.parts)


def unavailable_image(body: str, path: str, note: str) -> str:
    """Replace the generated image tag when the deferred storage read fails."""
    pattern = r'<img src="' + re.escape(quote(path)) + r'" alt="[^"]*">'
    marker = f'<span class="chat-source-note">Inline image unavailable. {ihtml.escape(note)}</span>'
    return re.sub(pattern, lambda _: marker, body)


def _sanitize(html: str) -> str:
    return bleach.clean(
        html or "",
        tags=_ALLOWED_TAGS,
        attributes=_ALLOWED_ATTRS,
        strip=True,
        strip_comments=True,
    )


def _plaintext_to_html(text: str) -> str:
    """Escape an HTML-unsafe plain-text body and turn newlines into <br>.

    Pinned by tests in tests/workers/test_chat_export_paths.py — the
    pre-fix path collapsed multi-line plain-text messages into a
    single visual line in the export because newlines weren't
    converted before the body was wrapped in <p>.
    """
    escaped = ihtml.escape(text or "")
    # Fold CRLF / CR to LF first so we don't double-emit <br> on
    # Windows-origin pastes.
    escaped = escaped.replace("\r\n", "\n").replace("\r", "\n")
    escaped = escaped.replace("\n", "<br>")
    return f"<p>{escaped}</p>"


def _event_from_meta(ed: Optional[dict]) -> Optional[EventDetail]:
    if not ed:
        return None
    return EventDetail(
        kind=ed.get("kind") or "unknown",
        initiator=(ed.get("initiator") or {}).get("display_name"),
        participants=[p.get("display_name") for p in ed.get("participants") or [] if p],
        duration_seconds=_iso_duration_to_seconds(ed.get("call_duration")),
        new_chat_name=ed.get("new_chat_name"),
        members=[m.get("display_name") for m in ed.get("members") or [] if m],
        raw_odata_type=ed.get("raw_odata_type") or "",
    )


def normalize_messages(
    items: Iterable[object],
    *,
    attachments_by_msg: dict[str, list[dict]],
    hosted_by_msg: dict[str, list[dict]],
    layout: str,
) -> list[RenderMessage]:
    result: list[RenderMessage] = []
    by_ext_id: dict[str, RenderMessage] = {}

    def g(item, key, default=None):
        if isinstance(item, dict):
            return item.get(key, default)
        return getattr(item, key, default)

    for it in items:
        # ORM rows expose the metadata JSONB column as `extra_data` (Python attr);
        # test-fixture dicts still use the key "metadata". Prefer extra_data.
        meta = None
        if isinstance(it, dict):
            meta = it.get("metadata") or it.get("extra_data")
        else:
            meta = getattr(it, "extra_data", None)
        meta = meta or {}
        raw = meta.get("raw") or {}
        body = raw.get("body") or {}
        preview = meta.get("body") or {}
        body_raw = body.get("content") or preview.get("content_preview") or ""
        body_is_html = (body.get("contentType") or preview.get("content_type") or "").lower() == "html"
        hosted = hosted_by_msg.get(meta.get("message_id") or g(it, "external_id"), [])
        if body_is_html:
            body_safe = _offline_body(body_raw, hosted)
        else:
            body_safe = _plaintext_to_html(body_raw)

        # Prefer the normalized `from` the extractor produces; fall back to the
        # raw Graph shape (meta.raw.from.user) since backup-worker often stores
        # just the raw NDJSON payload without re-normalizing per message.
        sender = meta.get("from") or {}
        sender_name = sender.get("display_name")
        sender_email = sender.get("email") or sender.get("user_id")
        if not sender_name:
            identity = raw.get("from") or {}
            raw_from = identity.get("user") or identity.get("application") or identity.get("device") or {}
            sender_name = raw_from.get("displayName")
            sender_email = sender_email or raw_from.get("userPrincipalName") or raw_from.get("id")
        sender_name = sender_name or "Unknown"
        atts_meta = attachments_by_msg.get(meta.get("message_id") or g(it, "external_id"), [])
        attachments = [
            AttachmentRef(
                name=a["name"], local_path=a["local_path"],
                content_type=a.get("content_type"), size=int(a.get("size") or 0),
            ) for a in atts_meta
        ]

        mentions = [
            Mention(
                text=m.get("mentionText") or m.get("mention_text") or "",
                user_display_name=((m.get("mentioned") or {}).get("user") or {}).get("displayName"),
                user_email=((m.get("mentioned") or {}).get("user") or {}).get("userPrincipalName"),
            )
            for m in (raw.get("mentions") or meta.get("mentions") or []) if m
        ]
        reactions = [
            Reaction(
                emoji=_reaction_glyph(r.get("reactionType") or r.get("reaction_type")),
                display_name=(((r.get("user") or {}).get("user") or {}).get("displayName")
                              or (r.get("user") or {}).get("display_name")),
                at=r.get("createdDateTime") or r.get("created_at"),
            )
            for r in (raw.get("reactions") or meta.get("reactions") or []) if r
        ]

        ext_id = meta.get("message_id") or g(it, "external_id")
        reply_to_id = (meta.get("reply_to_id") or raw.get("replyToId")
                       or (meta.get("thread_info") or {}).get("reply_to_id"))

        rm = RenderMessage(
            id=str(g(it, "id")),
            external_id=ext_id,
            created_at=_parse_iso(meta.get("created_at")) or _parse_iso(raw.get("createdDateTime")),
            last_edited_at=_parse_iso(raw.get("lastEditedDateTime") or meta.get("last_edited_at")),
            deleted_at=_parse_iso(raw.get("deletedDateTime") or meta.get("deleted_at")),
            is_reply=bool(reply_to_id),
            reply_to_id=reply_to_id,
            sender_name=sender_name,
            sender_email=sender_email,
            sender_initials=_initials(sender_name),
            sender_color=_hsl_color(sender_email or sender_name),
            body_html=body_safe,
            body_is_html=body_is_html,
            mentions=mentions,
            reactions=reactions,
            attachments=attachments,
            event=_event_from_meta(meta.get("event_detail") or _build_event_detail(raw)),
            web_url=raw.get("webUrl") or meta.get("web_url"),
            subject=raw.get("subject") or meta.get("subject"),
            cards=[c for c in map(card_text, raw.get("attachments") or []) if c],
        )
        by_ext_id[ext_id] = rm
        result.append(rm)

    for rm in result:
        if not rm.is_reply or not rm.reply_to_id:
            continue
        parent = by_ext_id.get(rm.reply_to_id)
        if parent is None:
            rm.quoted_parent = QuotedParent(
                sender_name="(unknown)",
                snippet="[referenced message not in backup]",
            )
        else:
            snippet = "This message was deleted" if parent.deleted_at else _strip_html(parent.body_html)
            if len(snippet) > 200:
                snippet = snippet[:200].rstrip() + "…"
            rm.quoted_parent = QuotedParent(sender_name=parent.sender_name, snippet=snippet)

    result.sort(key=lambda r: (r.created_at is None, r.created_at))
    return result
