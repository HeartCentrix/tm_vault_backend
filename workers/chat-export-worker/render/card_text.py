"""The readable text of a card in a chat message.

Cards are written by strangers: only text leaves this module, and addresses only when they are https. The Recovery
page has the same code in TypeScript (src/utils/cardText.ts) and the same examples (tests/fixtures/card_text.json
here, cardText.cases.json there): change both.
"""
from __future__ import annotations

import json
import re
from typing import Any, Optional

_CARD = re.compile(r"application/vnd\.microsoft\.(teams\.)?card\.")
_MAX_CONTENT, _MAX_LINES, _MAX_LINE, _MAX_LINKS, _MAX_DEPTH = 200_000, 100, 2000, 20, 20
_TEXTS = ("title", "subtitle", "displayName", "jobTitle", "upn", "activityTitle", "activitySubtitle",
          "activityText", "text", "altText")
_CHILDREN = ("sections", "body", "items", "columns", "rows", "cells", "card")
_BUTTONS = ("buttons", "actions", "potentialAction")
_ENTITIES = {"nbsp": " ", "lt": "<", "gt": ">", "quot": '"', "#39": "'", "amp": "&"}


def _clean(value: Any) -> str:
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, (str, int)) or (isinstance(value, int) and abs(value) >= 2 ** 53):
        return ""
    text = re.sub(r"\r\n?", "\n", str(value))
    text = re.sub("[\x00-\x08\x0b-\x1f\x7f-\x9f\u202a-\u202e\u2066-\u2069]", "", text)   # control and direction characters
    text = re.sub("[\ud800-\udfff]", "\ufffd", text)   # half a character: could not be written to a file
    text = re.sub(r"<(br|/p|/div|/li)\b[^<>]*>", "\n", text, flags=re.I | re.A)
    text = re.sub(r"</?[a-z][^<>]*>", "", text, flags=re.I | re.A)
    text = re.sub(r"&(nbsp|lt|gt|quot|#39|amp);", lambda m: _ENTITIES[m[1]], text)
    text = re.sub("[ \t\u00a0]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", re.sub(r" ?\n ?", "\n", text)).strip(" \n")
    return text[:_MAX_LINE] + "…" if len(text) > _MAX_LINE else text


def _https(value: Any) -> str:
    """Plain ASCII, so that what is shown is where it goes."""
    return value if (isinstance(value, str) and len(value) <= 2048 and re.match(r"https://[^/?#]", value, re.I | re.A)
                     and re.fullmatch(r"[!#-&(-;=?-\[\]-~]+", value)) else ""


def _list(value: Any) -> list:
    return value if isinstance(value, list) else []


def _first(node: dict, *keys: str) -> Any:
    return next((node[k] for k in keys if node.get(k) is not None), None)


def _no_constant(name: str):
    raise ValueError(name)


def card_text(attachment: Optional[dict]) -> Optional[dict]:
    """{"lines": [...], "links": [{"label", "url"}]}; None when it is not a card (or a Loop card, which is a file).
    A card nobody can read has no lines and no links."""
    kind = str((attachment or {}).get("contentType") or "").strip().lower()
    if not _CARD.match(kind) or kind.endswith(".fluidembedcard"):
        return None
    lines: list[str] = []
    links: list[dict] = []
    card = attachment.get("content")
    if isinstance(card, str):
        try:
            card = json.loads(card, parse_constant=_no_constant) if len(card) <= _MAX_CONTENT else None
        except (ValueError, RecursionError):
            card = None

    def add(value: Any) -> None:
        line = _clean(value)
        if line and len(lines) <= _MAX_LINES:
            lines.append("…" if len(lines) == _MAX_LINES else line)

    def walk(node: Any, depth: int) -> None:
        if not isinstance(node, dict) or depth > _MAX_DEPTH:
            return
        for key in _TEXTS:
            add(node.get(key))
        if not _clean(node.get("title")):
            add(node.get("summary"))
        runs = [i.get("text") if isinstance(i, dict) else i for i in _list(node.get("inlines"))]
        add("".join(r for r in runs if isinstance(r, str)))
        for fact in _list(node.get("facts")):
            if isinstance(fact, dict):
                add(": ".join(p for p in (_clean(_first(fact, "title", "name", "key")), _clean(fact.get("value"))) if p))
        for key in _CHILDREN:
            children = node.get(key)
            for child in children if isinstance(children, list) else [children]:
                walk(child, depth + 1)
        for key in _BUTTONS:
            for button in _list(node.get(key)):
                if not isinstance(button, dict):
                    continue
                target = next((t for t in _list(button.get("targets")) if isinstance(t, dict)), {})
                link = {"label": _clean(_first(button, "title", "name")),
                        "url": _https(next((v for v in (button.get("url"), target.get("uri"), button.get("value")) if v is not None), None))}
                if (link["label"] or link["url"]) and len(links) < _MAX_LINKS:
                    links.append(link)
                walk(button.get("card"), depth + 1)

    walk(card, 0)
    return {"lines": lines, "links": links}
