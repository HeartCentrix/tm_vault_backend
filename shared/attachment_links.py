"""The links of link attachments (a OneDrive / SharePoint file attached as a link), asked for after a run.

Graph v1.0 lists such an attachment without its link; only beta's referenceAttachment has ``sourceUrl``, and a
$batch is v1.0 or beta as a whole. So a run stores the row as v1.0 gave it, never waiting for beta, and once
settled asks beta for every row its restore point shows without a link: its own, and those older builds stored
(their full base snapshot is the one an unchanged mailbox points at and an overlay rests on). One request per
mail, 20 to a $batch, one $batch at a time: Exchange works on 4 requests of a mailbox at once whatever their number.

A row is written in place, under its own snapshot, only while it is as it was read (as
shared/mail_inline_attachments.py does): restore points that share it get the link too, and an unchanged mailbox
stays a pointer. Definite answers are kept (``link_asked``: mail gone, refused, no link), so nothing is asked for
twice, and a snapshot with nothing left to ask is marked and never scanned again.

Bound: a run asks no longer than it took itself, at least one $batch; the next run carries on.
"""
from __future__ import annotations

import asyncio
from collections import Counter
import json
import time

from sqlalchemy import text

from shared import provider_error
from shared.copy_executor import nul_safe_metadata
from shared.graph_batch import BatchReadError, BatchRequest
from shared.provider_runtime import ProviderTurnDeferred

ASKED_KEY = "attachment_links_asked"
PARENTS = {"EMAIL_ATTACHMENT": "messages", "EVENT_ATTACHMENT": "events"}
LINK_PROPS = ("providerType", "permission", "isFolder")
SELECT = ",".join(["id", *(f"microsoft.graph.referenceAttachment/{p}" for p in ("sourceUrl", *LINK_PROPS))])
POST_TIMEOUT_S = 60.0   # one $batch POST's own timeout: a throttled one may wait no longer than that or the run


def _answer(meta, attachment_id, answer, max_tries):
    """(metadata to add to the row, what to count), or None: not answered, the next run asks again."""
    status = answer.status if answer else 429
    if status == 200:
        found = next((a for a in answer.body.get("value") or [] if a.get("id") == attachment_id), {})
        if not found.get("sourceUrl"):
            return {"link_asked": "no link"}, "no link"
        return {"source_url": found["sourceUrl"],
                "link": {p: found[p] for p in LINK_PROPS if found.get(p) is not None}}, "stored"
    if status in (401, 408, 429, 503):
        return None
    if status >= 500:
        tries = meta.get("link_tries", 0) + 1
        return ({"link_tries": tries}, None) if tries < max_tries else (
            {"link_asked": f"failed {status}"}, f"failed {status}")
    why = "mail gone" if status in (404, 410) else f"refused {status}"
    return {"link_asked": why}, why


async def store_links(factory, client, mailbox, snapshot_id):
    """``client``: coroutine function giving the GraphClient, called only when there is something to ask."""
    from shared.config import settings
    m = nul_safe_metadata("a")
    async with factory() as session:
        shown = (await session.execute(text(f"""
            SELECT s.id, EXTRACT(EPOCH FROM t.completed_at - t.started_at)::float AS took FROM snapshots t
            JOIN snapshots r ON r.id = COALESCE(t.reuse_chain_root_id, t.reuse_of_snapshot_id, t.id)
            JOIN snapshots s ON s.id IN (r.id, r.overlay_base_id)
            WHERE t.id = CAST(:t AS uuid) AND t.status::text IN ('COMPLETED', 'PARTIAL')
              AND COALESCE(s.extra_data->>'{ASKED_KEY}', '') <> 'true'"""), {"t": str(snapshot_id)})).all()
        if not shown:
            return
        rows = (await session.execute(text(f"""
            SELECT a.id, a.snapshot_id, a.item_type::text AS type, a.external_id, a.metadata::text AS old
            FROM snapshot_items a WHERE a.snapshot_id = ANY(CAST(:sids AS uuid[]))
              AND a.item_type::text = ANY(CAST(:types AS text[])) AND a.blob_path IS NULL
              AND {m}->>'attachment_kind' LIKE '%referenceAttachment'
              AND COALESCE({m}->>'source_url', '') = '' AND {m}->>'link_asked' IS NULL
            ORDER BY COALESCE(({m}->>'link_tries')::int, 0), a.id"""),
            {"sids": [str(s.id) for s in shown], "types": list(PARENTS)})).all()
    mails = {}
    for row in rows:
        mails.setdefault((PARENTS[row.type], row.external_id.partition("::")[0]), []).append(row)
    todo, counts, graph = list(mails.items()), Counter(), None
    started, budget, ended = time.monotonic(), shown[0].took or 0.0, False
    while todo and not ended and (graph is None or time.monotonic() - started < budget):
        graph = graph or await client()
        part, todo = todo[:settings.GRAPH_BATCH_MAX_SIZE], todo[settings.GRAPH_BATCH_MAX_SIZE:]
        try:
            answers = await asyncio.wait_for(graph.batch([
                BatchRequest(id=str(i), method="GET", url=f"/users/{mailbox}/{kind}/{mid}/attachments?$select={SELECT}")
                for i, ((kind, mid), _) in enumerate(part)], beta=True),
                max(POST_TIMEOUT_S, budget - (time.monotonic() - started)))
        except (Exception, ProviderTurnDeferred) as exc:   # throttled, or no connection: the next run carries on
            print(f"[LINKS] snapshot {snapshot_id}: asking stopped, {type(exc).__name__}")
            answers, ended = exc.responses if isinstance(exc, BatchReadError) else {}, True
        changes = []
        for i, ((kind, mid), atts) in enumerate(part):
            for row in atts:
                meta = json.loads(row.old)
                got = _answer(meta, row.external_id.partition("::")[2], answers.get(str(i)), settings.GRAPH_MAX_RETRIES)
                if got:
                    if (got[1] or "").startswith(("refused", "failed")) and got[1] != "refused 403":
                        got[0].update(provider_error.ref(provider_error.note(
                            answers[str(i)], "attachment_link", snapshot=snapshot_id, item=row.external_id,
                            request=("GET", f"/beta/users/{mailbox}/{kind}/{mid}/attachments"))))
                    changes.append({"id": row.id, "sid": row.snapshot_id, "old": row.old,
                                    "new": json.dumps({**meta, **got[0]})})
                    counts.update([got[1]] if got[1] else [])
        if changes:
            async with factory.begin() as session:
                await session.execute(text(
                    "UPDATE snapshot_items SET metadata = CAST(:new AS json) "
                    "WHERE snapshot_id = :sid AND id = :id AND metadata::text = :old"), changes)
    left = len(rows) - counts.total()
    async with factory.begin() as session:
        merge = text("UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                     "|| CAST(:x AS jsonb))::json WHERE id = ANY(CAST(:ids AS uuid[]))")
        if rows:
            await session.execute(merge, {"ids": [str(snapshot_id)],
                                          "x": json.dumps({"attachment_links": {**counts, "left": left}})})
        if not left:
            await session.execute(merge, {"ids": [str(s.id) for s in shown], "x": json.dumps({ASKED_KEY: True})})
    if rows:
        print(f"[LINKS] snapshot {snapshot_id}: link attachments {dict(counts)}, {left} left for the next run")
