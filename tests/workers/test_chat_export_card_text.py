"""The text of a card in a chat message: the export shows what the Recovery page shows (same examples:
tests/fixtures/card_text.json = cardText.cases.json of the frontend), and nothing a stranger wrote runs or loads."""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType

import pytest

_PACKAGE = "workers.chat_export_worker"   # its directory has a hyphen
if _PACKAGE not in sys.modules:
    sys.modules[_PACKAGE] = ModuleType(_PACKAGE)
    sys.modules[_PACKAGE].__path__ = [str(Path(__file__).resolve().parents[2] / "workers/chat-export-worker")]

from workers.chat_export_worker.render.card_text import card_text  # noqa: E402
from workers.chat_export_worker.render.html_renderer import render_thread_html  # noqa: E402
from workers.chat_export_worker.render.normalizer import normalize_messages  # noqa: E402

CASES = json.loads((Path(__file__).parents[1] / "fixtures" / "card_text.json").read_text())
ADAPTIVE = "application/vnd.microsoft.card.adaptive"


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["name"])
def test_same_text_as_on_the_page(case):
    assert card_text(case["attachment"]) == case["expected"]


def test_limits():
    def text(content):
        return card_text({"contentType": ADAPTIVE, "content": json.dumps(content)})
    line = text({"body": [{"text": "\U0001F600" * 3000}]})["lines"][0]
    assert len(line) == 2001 and line.endswith("\U0001F600…")
    many = text({"body": [{"text": f"t{i}"} for i in range(500)],
                 "actions": [{"title": f"b{i}", "url": "https://a.example"} for i in range(99)]})
    assert (len(many["lines"]), many["lines"][-1], len(many["links"])) == (101, "…", 20)
    deep = {"text": "bottom"}
    for _ in range(5000):
        deep = {"items": [deep]}
    assert card_text({"contentType": ADAPTIVE, "content": deep}) == {"lines": [], "links": []}
    assert card_text({"contentType": ADAPTIVE, "content": "[" * 100_000}) == {"lines": [], "links": []}
    assert text({"text": "x" * 300_000}) == {"lines": [], "links": []}


def _page(content, body='<attachment id="c1"></attachment>', content_type=ADAPTIVE):
    raw = {"body": {"contentType": "html", "content": body}, "createdDateTime": "2026-12-01T10:00:00Z",
           "attachments": [{"id": "c1", "contentType": content_type, "content": content}]}
    messages = normalize_messages([{"id": "1", "external_id": "m1", "metadata": {"raw": raw}}],
                                  attachments_by_msg={}, hosted_by_msg={}, layout="single_thread")
    return render_thread_html(messages, "Chat", datetime(2026, 12, 1, tzinfo=timezone.utc))


def test_a_message_that_is_only_a_card_shows_its_text():
    page = _page(json.dumps({"body": [{"text": "Build 7 failed"}, {"facts": [{"title": "Branch", "value": "dev"}]}],
                             "actions": [{"title": "Log", "url": "https://ci.example.com/7?a=1&b=2"}, {"title": "Retry"}]}))
    assert "Build 7 failed" in page and "Branch: dev" in page and "Retry" in page
    assert '<a href="https://ci.example.com/7?a=1&amp;b=2" rel="noopener noreferrer">https://ci.example.com/7?a=1&amp;b=2</a>' in page


def test_nothing_in_a_card_runs_or_loads():
    page = _page(json.dumps({"title": "&lt;script&gt;alert(1)&lt;/script&gt;", "text": "&lt;img src=x onerror=y&gt;",
                             "images": [{"url": "https://evil.example/p.png"}], "backgroundImage": "https://evil.example/b.png",
                             "buttons": [{"title": "<b onclick=1>", "value": "javascript:alert(1)"}]}))
    assert "<script" not in page and "<img" not in page and "evil.example" not in page and "javascript:" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page


def test_a_broken_card_says_card_and_a_loop_card_nothing():
    assert '<div class="chat-card-label">Card</div>' in _page("{")
    assert "chat-card-label" not in _page("{}", content_type="application/vnd.microsoft.card.fluidEmbedCard")
