"""Recovery mail browse/search 500'd on any row whose captured Graph message has ``"from": null``
(drafts, some system messages; 19 of 28 old mail restore points on the TM upgrade rehearsal):
``raw.get("from", {}).get(...)`` returns None for a present-but-null key. Same for null
``toRecipients``/``ccRecipients``/``body`` and a null ``emailAddress`` inside a recipient."""
import asyncio
import importlib.util
import os
import pathlib
import sys
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

_spec = importlib.util.spec_from_file_location("ss_main_null_parties", _ROOT / "services/snapshot-service/main.py")
_ss = importlib.util.module_from_spec(_spec)
sys.modules["ss_main_null_parties"] = _ss
_spec.loader.exec_module(_ss)

NULL_RAW = {"subject": "draft", "from": None, "sender": None, "toRecipients": None, "ccRecipients": [None, {"emailAddress": None}],
            "body": None, "attachments": None}


def _item(raw):
    return SimpleNamespace(id=uuid4(), snapshot_id=uuid4(), external_id="m1", item_type="EMAIL", name="draft",
                           folder_path="Drafts", content_size=1, is_deleted=False,
                           created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
                           extra_data={"raw": raw, "enrich_status": "enriched"})


def test_mail_party_helpers_tolerate_nulls():
    assert _ss._mail_addr(None) == ""
    assert _ss._mail_addr({"emailAddress": None}) == ""
    assert _ss._mail_addr({"emailAddress": {"name": None, "address": "a@x"}}) == "a@x"
    assert _ss._mail_addr({"emailAddress": {"name": "A", "address": "a@x"}}) == "A <a@x>"
    assert _ss._mail_addrs(None) == ""
    assert _ss._mail_addrs([None, {"emailAddress": {"address": "b@x"}}, {"emailAddress": {"name": "C"}}]) == "b@x; C"


def test_archive_listing_with_null_from_does_not_raise(monkeypatch):
    async def _noop(db, items):
        return None
    monkeypatch.setattr(_ss, "_maybe_trigger_archive_enrichment", _noop)
    out = asyncio.run(_ss._archive_items_response(None, [_item(NULL_RAW)], 1, 1, 50))
    row = out["content"][0]
    assert (row["from"], row["to"], row["cc"], row["body"], row["bodyContentType"]) == (None, "", "", "", "text")
