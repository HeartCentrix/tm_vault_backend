"""Archive previews, the pure part: what a parsed archive item (shared/archive_fts.py) writes onto its ``ARCHIVE_ITEM``
row, so that it is shown, searched and exported like normal mail. The rest: shared/archive_enrichment.py.

Backup and restore never depend on it. State lives on the row's ``extra_data.enrich_status``.
"""
from __future__ import annotations

from typing import Any, Dict

# enrich_status lifecycle on ARCHIVE_ITEM.extra_data
PENDING = "pending"
PROCESSING = "processing"
ENRICHED = "enriched"
FAILED = "failed"


def _addr(entry: Any) -> str:
    """Graph emailAddress shape → 'Name <addr>' (or just addr, or '')."""
    a = (entry or {}).get("emailAddress", {}) if isinstance(entry, dict) else {}
    name, addr = (a.get("name") or "").strip(), (a.get("address") or "").strip()
    if name and addr:
        return f"{name} <{addr}>"
    return addr or ""


def needs_enrichment(extra_data: Dict[str, Any]) -> bool:
    """Not converted yet, and not given up by this version of the parser (``fts_version``, archive_enrichment._give_up)."""
    from shared.archive_fts import PARSER_VERSION
    ed = extra_data or {}
    return ed.get("enrich_status") not in (ENRICHED, PROCESSING) and int(ed.get("fts_version") or 0) < PARSER_VERSION


def enrichment_from_message(graph_json: Dict[str, Any]) -> Dict[str, Any]:
    """Build the row update from a Graph-shaped message. Returns
    ``{"name": <subject>, "extra_data_patch": {...}}`` — the worker merges the
    patch into the row's ``extra_data`` and sets ``name`` so the browse list
    shows the real subject and click-to-preview renders off ``raw``."""
    g = graph_json or {}
    subject = (g.get("subject") or "").strip() or "(no subject)"
    return {
        "name": subject[:255],
        "extra_data_patch": {
            "enrich_status": ENRICHED,
            "raw": g,  # full message JSON — preview renders from this, like USER_MAIL
            "subject": subject,
            "from": _addr(g.get("from") or g.get("sender")),
            "to": [_addr(r) for r in (g.get("toRecipients") or [])],
            "received": g.get("receivedDateTime") or g.get("sentDateTime"),
            "has_attachments": bool(g.get("hasAttachments") or g.get("attachments")),
        },
    }


def conversion_progress(total, write_pct, log, *, every=50, lo=5, hi=40):
    """Callback for each converted archive email: logs every ``every`` and at the end, and moves the
    job from ``lo``% toward ``hi``% (forward only) so a long, throttled conversion visibly moves."""
    import time
    state = {"done": 0, "pct": lo, "t0": time.monotonic()}

    async def tick():
        state["done"] += 1
        done = state["done"]
        if done % every and done != total:
            return
        log(f"converted {done}/{total} archive emails ({time.monotonic() - state['t0']:.0f}s)")
        pct = lo + int((hi - lo) * min(done, total) / max(total, 1))
        if pct > state["pct"]:
            state["pct"] = pct
            await write_pct(pct)
    return tick
