"""Refused-chat check: runs with --link-probe (off with --no-chat-probe), or alone with --chat-probe. For every chat Microsoft refuses
to read (403/404/410), taken from the record of each pilot user's newest finished chat run: whose chat is it, and does it hold a message?
  kind      the user's own chat list entry of that one chat (GET /users/{id}/chats/{chat}?$expand=lastMessagePreview): hosting
            organization, chat type, and whether Microsoft lists a last message. This entry answers also for refused chats, and one
            request per chat is far less than paging lists of 5,000 chats. /chats/{id} does not return the preview.
  messages  for a small sample, the direct read the backup makes; for a chat without an organization also /chats/{id}
The preview holds message text. It is classified in the pod's memory (none / system_event / user_message / deleted_message) and dropped:
no text, name or id leaves the pod. A last system event does not say whether somebody wrote before it.

Same pod, access and pace as link_probe (GET only, 2 per second, Retry-After honoured, stop at the first 401), with an allowance of its own
that follows from the number of chats: one request each, the sample, a tenth for second tries; never over 3,000 requests or 30 minutes.
Stops after 3 throttled answers in a row or 5 failures of the service in a row. It is the last step of the collector."""

from collections import Counter, defaultdict

import archive_probe
import facts
import review

SAMPLE_PER_CLASS, MAX_REQUESTS, MAX_SECONDS = 3, 3000, 1800

ALLOW = (r"^https://graph\.microsoft\.com/v1\.0/(users/[^/?#]+/chats/[^/?#]+\?\$select=id,chatType,tenantId&\$expand=lastMessagePreview"
         r"|chats/[^/?#]+(\?\$select=id|/messages\?\$top=1))$")

BODY = r'''
from urllib.parse import quote
G = "https://graph.microsoft.com/v1.0"
KINDS = ("oneOnOne", "group", "meeting", "unknownFutureValue")
def last_message(chat):
    p = chat.get("lastMessagePreview")
    if not isinstance(p, dict):
        return "none"
    return "deleted_message" if p.get("isDeleted") else "user_message" if p.get("messageType") == "message" else "system_event"
def host(chat, tid):
    t = chat.get("tenantId")
    return "no_organization_listed" if not t else "this_organization" if str(t).lower() == tid.lower() else "other_organization"
def message_class(body):
    text = str((body.get("error") or {}).get("message")).lower()
    return next((name for name, part in (("tenant_id_mismatch", "tenant id mismatch"), ("insufficient_privileges", "insufficientprivileges"),
                                         ("no_longer_accessible", "no longer accessible"), ("could_not_be_found", "could not be found")) if part in text), "other")
ROW = {"throttled": 0, "server_errors": 0}
async def ask(tid, url):
    """get(), and an end to the check when Microsoft keeps throttling or failing: 3 or 5 such answers in a row."""
    res, body = await get(tid, url)
    kind = "throttled" if res["status"] == 429 else "server_errors" if res["status"] is None or res["status"] >= 500 else None
    for name in ROW:
        ROW[name] = ROW[name] + 1 if name == kind else 0
    return res, body, kind
async def main():
    waiting = list(ITEMS)
    while waiting:
        it = waiting.pop(0)
        chat = quote(it["chat"], safe="")
        try:
            res, body, failed = await ask(it["tid"], G + "/users/%s/chats/%s?$select=id,chatType,tenantId&$expand=lastMessagePreview" % (quote(it["uid"], safe=""), chat))
            shown, kind = res["status"] == 200, body.get("chatType")
            whose = host(body, it["tid"]) if shown else "not_shown"
            seen = {"last_message": last_message(body) if shown else "not_shown", "chat_type": (kind if kind in KINDS else "other") if shown else None}
            body = None
            out(kind="request", item=it["key"], what="kind", **res, host=whose, **seen)
            if ROW["throttled"] >= 3 or ROW["server_errors"] >= 5:
                raise Stop(failed)
            if failed and not it.get("again"):
                waiting.append(dict(it, again=True))     # once more, after all the others
            if failed or not it["sample"]:
                continue
            for what, path in [("messages", "/chats/%s/messages?$top=1" % chat)] + ([("chat", "/chats/%s?$select=id" % chat)] if whose == "no_organization_listed" else []):
                res, body, failed = await ask(it["tid"], G + path)
                why = message_class(body) if (res["status"] or 0) >= 400 else None
                body = None
                out(kind="request", item=it["key"], what=what, **res, message_class=why)
        except Stop as stop:
            out(kind="limit", status=str(stop)); break
        except Exception as e:
            out(kind="error", item=it["key"], error=type(e).__name__)
    out(kind="done", requests=COUNT["sent"], seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''


def pick(refused):
    """Every refused chat once, in the order to ask: chats not listed as another organization's first, then evenly over users."""
    chats, queues = {}, defaultdict(list)
    for user, listed in sorted((refused or {}).items()):
        for chat, (record, export) in sorted(listed.items(), key=lambda kv: review.anon(kv[0])):   # a random but repeatable order within the run
            if chat in chats:
                chats[chat]["users"].append((user, export))
                continue
            chats[chat] = {"key": "c-" + review.anon(chat)[2:], "chat": chat, "user": user, "record": record, "users": [(user, export)]}
            queues[(record, user)].append(chats[chat])
    order, per = [], Counter()
    for records in (("keeps_run_partial",), ("export_empty",), ("other_organization",)):
        turn = [q for (record, _), q in sorted(queues.items()) if record in records]
        for n in range(max(map(len, turn), default=0)):
            order += [q[n] for q in turn if n < len(q)]
    for p in order:
        group = (p["record"], p["user"])
        p["sample"] = per[group] < SAMPLE_PER_CLASS
        per[group] += 1
    return order


def plan():
    """(refused chats to ask about, how many of them are also read directly)."""
    picked = pick(facts.REFUSED_NOW)
    return len(picked), sum(p["sample"] for p in picked)


def limits(chats, sample):
    """(requests, seconds): every chat once, the sample's direct reads, a tenth for second tries. The window leaves three times the
    pace of 2 per second, for a slow answer; the ceilings hold whatever the database says."""
    requests = min(MAX_REQUESTS, chats + 2 * sample + chats // 10 + 5)
    return requests, min(MAX_SECONDS, requests * 3 // 2 + 60)


def minutes(chats, sample):
    """What to expect: 0.6 s for a request, measured from a data centre."""
    return round((chats + 1.2 * sample) * 0.6 / 60)


def script(picked, requests, seconds):
    keep = ("key", "chat", "uid", "tid", "sample")
    return archive_probe.build(ALLOW, BODY, [{k: v for k, v in p.items() if k in keep} for p in picked[:requests]], {}, requests, seconds, 120)


SAFE = {"kind", "item", "what", "status", "outcome", "code", "inner_codes", "request_id", "retry_after", "seconds", "host", "last_message", "chat_type",
        "message_class", "requests", "error"}


def parse(raw):
    return archive_probe.parse(raw, SAFE)


def summarise(picked, rows):
    # Throttled, failed or unanswered is not an answer about the chat: it counts as not asked.
    kind = {r["item"]: r for r in rows if r.get("what") == "kind" and r.get("status") and r["status"] != 429 and r["status"] < 500}
    table, direct = Counter(), Counter()
    asked, total = Counter(), Counter()
    for p in picked:
        for user, export in p["users"]:
            total[user] += 1
            r = kind.get(p["key"])
            if r:
                asked[user] += 1
                table[(user, r["host"], r["chat_type"], r["last_message"], export)] += 1
    for r in rows:
        if r.get("what") in ("messages", "chat"):
            direct[((kind.get(r["item"]) or {}).get("host"), r["what"], r["status"], r["code"] if r["status"] else r.get("outcome"),
                    (r.get("inner_codes") or [None])[0], r.get("message_class"))] += 1
    return {"chats": len(picked), "asked": sum(p["key"] in kind for p in picked),
            "users": {u: {"refused": total[u], "asked": asked[u], "not_asked": total[u] - asked[u]} for u in sorted(total)},
            "table": [dict(zip(("user", "host", "chat_type", "last_message", "export"), k), chats=n) for k, n in sorted(table.items(), key=str)],
            "direct": [dict(zip(("host", "what", "status", "code", "inner_code", "message_class"), k), chats=n) for k, n in direct.most_common()]}


def progress(total):
    """Every hundredth chat: the operator sees that the check is alive."""
    seen = Counter()
    def line(raw):
        seen["n"] += b'"what": "kind"' in raw
        if b'"what": "kind"' in raw and seen["n"] % 100 == 0:
            print("  refused-chat check: %d of %d chats" % (seen["n"], total), flush=True)
    return line


def collect(k, names):
    if facts.REFUSED_NOW is None:
        return {"status": "run_record_missing", "requests_sent": 0}
    picked = [dict(p, **facts.WHO[p["user"]]) for p in pick(facts.REFUSED_NOW) if p["user"] in facts.WHO]
    if not picked:
        return {"status": "user_ids_not_read" if facts.REFUSED_NOW else "no_refused_chat", "requests_sent": 0}
    allowed = review.can_i(k, "create", "pods", archive_probe.NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed, "requests_sent": 0}
    requests, seconds = limits(len(picked), sum(p["sample"] for p in picked))
    result = {"requests_allowed": requests, "seconds_allowed": seconds, "requests_sent": 0}
    ran, raw = archive_probe.run(k, names, script(picked, requests, seconds), seconds, progress(len(picked)))
    result.update(ran)
    if result["status"] == "ok":
        rows = parse(raw)
        result.update(rows=rows, **summarise(picked, rows),
                      requests_sent=next((x["requests"] for x in rows if x.get("kind") == "done"), sum(x.get("kind") == "request" for x in rows)),
                      stopped=next((x.get("status") for x in rows if x.get("kind") == "limit"), ran["ended"]))
    return result


HOSTS = (("this_organization", "this organization"), ("no_organization_listed", "no organization listed"), ("other_organization", "other organization"), ("not_shown", "chat list entry not shown"))
LAST = (("none", "no message"), ("user_message", "a user message"), ("system_event", "a system event last"), ("deleted_message", "last message deleted"))


def lines(result):
    if result.get("status") == "left_out":
        return ["Refused-chat check: left out with --no-chat-probe. It could ask Microsoft about %d refused chats of the newest finished runs (whose chat, is "
                "there a message; never why it refuses)" % len(pick(facts.REFUSED_NOW)),
                "  To run it, drop --no-chat-probe from the command and start the collector again."]
    if result.get("status") == "no_refused_chat":
        return ["Refused-chat check: no refused chat in the newest finished runs, nothing asked"]
    if result.get("status") != "ok":
        return ["Refused-chat check: refused-chat check not done: " + str(result.get("status"))]
    out = ["Refused-chat check: whose the refused chats are and whether Microsoft lists a last message (asked %d of %d chats, %s GET requests%s)" % (
        result["asked"], result["chats"], result.get("requests_sent"),
        "; stopped: %s after %d of %d" % (result["stopped"], result["asked"], result["chats"]) if result.get("stopped") else "")]
    for user, n in result["users"].items():
        parts = []
        for host, name in HOSTS:
            rows = [r for r in result["table"] if r["user"] == user and r["host"] == host]
            if not rows:
                continue
            counts = []
            for last, text in LAST:
                by = Counter()
                for r in rows:
                    if r["last_message"] == last:
                        by[r["export"]] += r["chats"]
                if last == "user_message":   # the only case where the export's answer changes the meaning
                    counts += ["%d %s the export did not return" % (by["nothing"], text)] if by["nothing"] else []
                    counts += ["%d %s, export result not recorded" % (by["not_recorded"], text)] if by["not_recorded"] else []
                elif by:
                    counts.append("%d %s" % (sum(by.values()), text))
            parts.append("%s %d%s" % (name, sum(r["chats"] for r in rows), " (%s)" % ", ".join(counts) if counts else ""))
        out.append("  User %s: asked %d of %d refused chats%s" % (user, n["asked"], n["refused"], ": " + "; ".join(parts) if parts else ""))
    sample = ["%s %s %s/%s %s x%d" % (dict(HOSTS).get(r["host"], r["host"]), r["status"], r["code"], r["inner_code"], r["message_class"], r["chats"]) if r["status"] != 200 else
              "%s 200, not refused now x%d" % (dict(HOSTS).get(r["host"], r["host"]), r["chats"]) for r in result["direct"] if r["what"] == "messages"]
    return out + (["  the backup's read, repeated for a sample: " + "; ".join(sample)] if sample else [])
