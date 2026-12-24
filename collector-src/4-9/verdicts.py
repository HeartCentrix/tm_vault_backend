"""Rule-based verdict per failure family: OURS, MICROSOFT_REFUSAL (SOURCE_GONE / ACCESS_DENIED / LOCKED / BLOCKED),
MICROSOFT_THROTTLE or UNKNOWN (with the field the log line lacked). Built only from what the collector already parsed
(worker logs + database). Never guesses: mixed evidence is reported as MIXED with the split."""

from collections import Counter, defaultdict

RULES = {
    "SOURCE_GONE": "Microsoft answered 404/410 or itemNotFound for the item (deterministic if repeated)",
    "ACCESS_DENIED": "Microsoft answered 403 / accessDenied with a request id",
    "LOCKED": "Microsoft answered 423 / resourceLocked",
    "BLOCKED": "Microsoft flagged malwareDetected",
    "MICROSOFT_THROTTLE": "Microsoft answered 429/503 or sent Retry-After",
    "OURS": "our rule, our timeout or our exception produced it (allow-list, lock/statement timeout, EMFILE, "
            "retries exhausted, Traceback, stall)",
    "UNKNOWN": "the log line carries no HTTP status and no Graph error code",
}


def classify(status, code, error=None, rule=None):
    code_l, st = str(code or "").lower(), str(status or "")
    if rule not in (None, "None", "-") or "untrusted" in code_l:
        return "OURS"
    if "malware" in code_l:
        return "MICROSOFT_REFUSAL/BLOCKED"
    if st in ("404", "410") or code_l in ("itemnotfound", "notfound", "resourcenotfound"):
        return "MICROSOFT_REFUSAL/SOURCE_GONE"
    if st == "403" or code_l in ("accessdenied", "forbidden", "authorization_requestdenied"):
        return "MICROSOFT_REFUSAL/ACCESS_DENIED"
    if st == "423" or "locked" in code_l:
        return "MICROSOFT_REFUSAL/LOCKED"
    if st in ("429", "503") or "throttl" in code_l or "toomanyrequests" in code_l:
        return "MICROSOFT_THROTTLE"
    if st and st not in ("None", "-") and st.isdigit() and int(st) >= 500:
        return "MICROSOFT_5XX"
    return "UNKNOWN"


def _rows(block):
    return (block or {}).get("groups") or []


def _users(snapshots, pilot_of):
    return sorted({pilot_of[s] for s in snapshots if s in pilot_of})


def build(data):
    logs = data.get("review_logs") or {}
    db = data.get("review_database") or {}
    fam = {n: f.get("count", 0) for n, f in (logs.get("families") or {}).items()}
    pilot_of = {r.get("snapshot"): r.get("pilot") for r in (db.get("pilot_runs") or {}).get("rows") or [] if r.get("snapshot")}
    out = {"rules": RULES, "families": [], "logging_gaps": set()}

    # Per item: deterministic (same answer on >=2 snapshots), varying, single observation; last attempt = outcome.
    items = defaultdict(list)
    for it in logs.get("items") or []:
        items[it["family"]].append(it)

    def item_stats(family):
        rows = items.get(family) or []
        det = sum(1 for r in rows if len(r["snapshots"]) > 1 and len(r["codes"]) == 1)
        vary = sum(1 for r in rows if len(r["codes"]) > 1)
        single = sum(1 for r in rows if len(r["snapshots"]) == 1 and len(r["codes"]) <= 1)
        last = Counter(r.get("last_attempt", "-").split("|")[0] for r in rows)
        return {"items": len(rows), "deterministic_same_answer_on_2plus_snapshots": det, "answer_varied": vary,
                "seen_in_one_snapshot_only": single, "final_attempt_stage": dict(last.most_common(10)),
                "rule": "deterministic = same status/code for the same item on >=2 snapshots in the window"}

    def add(family, key, count, verdict, evidence, snapshots=(), stats=None):
        out["families"].append({"family": family, "key": key, "count": count, "verdict": verdict,
                                "users": _users(snapshots, pilot_of), "snapshots": len(set(snapshots)),
                                "evidence": evidence, **({"items": stats} if stats else {})})

    # chat_capture_failure: group across snapshots by phase/error/lookup/code.
    agg = defaultdict(lambda: {"count": 0, "snaps": [], "rids": []})
    for g in _rows(logs.get("chat_capture_failure")):
        status = g.get("lookup_status") if g.get("lookup_status") not in (None, "None") else g.get("status")
        k = (g.get("phase"), g.get("error"), g.get("lookup_stage"), status, g.get("code"), g.get("rejection_rule"))
        a = agg[k]
        a["count"] += g["count"]
        a["snaps"].append(g.get("snapshot"))
        a["rids"] += list(g.get("request_ids") or [])[:3]
    cap_stats = item_stats("chat_capture_failure")
    for (phase, err, stage, status, code, rule), a in sorted(agg.items(), key=lambda kv: -kv[1]["count"]):
        v = classify(status, code, err, rule)
        if v == "UNKNOWN":
            out["logging_gaps"].add("chat_capture_failure %s/%s: no HTTP status or Graph code logged" % (phase, err))
        add("chat_capture_failure", {"phase": phase, "error": err, "lookup_stage": stage, "status": status, "code": code,
                                     "rule": rule}, a["count"], v,
            {"microsoft_status": status, "graph_code": code, "request_id_samples": sorted(set(a["rids"]))[:5],
             "inner_error_code": "see db_facts.json A (saved with the failure)"}, a["snaps"], cap_stats)

    # chat_reference_trace: every route attempt with Microsoft's answer.
    for g in _rows(logs.get("chat_reference_trace")):
        v = "OURS" if g.get("stage") == "rejected" else classify(g.get("status"), g.get("code"))
        if str(g.get("status") or "").startswith("2") and not g.get("code"):
            v = "OK_2XX"
        if v == "UNKNOWN" and g.get("stage") == "unresolved":
            v = "OUTCOME_UNRESOLVED (final state; Microsoft's answers are on the route lines of the same attachment)"
        elif v == "UNKNOWN" and g.get("stage") in ("metadata_only", "metadata_resolved"):
            v = "SETTLED_METADATA_ONLY (final state: Microsoft has no bytes; the attachment record is kept and counted)"
        elif v == "UNKNOWN" and g.get("stage") in ("resolved", "fetch_finished"):
            v = "OK_RESOLVED (final state: captured)"
        add("chat_reference_trace", {"stage": g.get("stage"), "route": g.get("route"), "status": g.get("status"),
                                     "code": g.get("code")}, g["count"], v,
            {"first_utc": g.get("first_utc"), "last_utc": g.get("last_utc")})
    if items.get("chat_reference_trace"):
        out["route_attempts_per_attachment"] = item_stats("chat_reference_trace")
        routes = Counter()
        for r in items["chat_reference_trace"]:
            routes[" -> ".join(sorted(a.split("|")[3] + ":" + a.split("|")[1] for a in r["attempts"]))] += 1
        out["route_attempts_per_attachment"]["route_combinations"] = dict(routes.most_common(20))

    for g in _rows(logs.get("untrusted_targets")):
        add("untrustedTarget", {"rule": g.get("rule"), "host": g.get("host"), "target_stage": g.get("target_stage")},
            g["count"], "OURS", {"why": "our HTTPS capture allow-list rejected the host; Microsoft was not asked"})
    for g in _rows(logs.get("throttle_lines")):
        ra = g.get("retry_after") or {}
        v = "OURS" if g.get("exhausted") == "exhausted" else "MICROSOFT_THROTTLE"
        add("throttle", {"source": g.get("source"), "type": g.get("type"), "exhausted": g.get("exhausted")}, g["count"], v,
            {"retry_after_s": ra, "note": "exhausted = our retry budget ran out" if v == "OURS" else "Microsoft 429/Retry-After"})
    for name, block, fields in (("exception", "exceptions", ("exception", "innermost_frames")),
                                ("database_error", "database_errors", ("signal", "sqlstate", "event")),
                                ("chat_db_busy", "chat_db_busy", ("phase", "sqlstate")),
                                ("storage", "storage", ("kind", "signal")),
                                ("resource_stalled", "resource_stalled", ("type", "step", "api")),
                                ("provider_lease", "provider_lease", ("kind", "event", "reason"))):
        for g in _rows(logs.get(block)):
            add(name, {f: g.get(f) for f in fields}, g["count"], "OURS",
                {"why": "our exception / database wait / storage / stall path"})
    for g in _rows(logs.get("archive_failures")):
        add("archive_failure", {f: g.get(f) for f in ("kind", "signal", "stage")}, g["count"], "UNKNOWN",
            {"missing": "HTTP status / Graph code per folder: see db_facts.json E (archive gap folders)"})
    for name in ("open_files", "chat_link_fallback", "graph_download_failed", "upload_failed"):
        if fam.get(name):
            add(name, {}, fam[name], "OURS" if name != "graph_download_failed" else "UNKNOWN",
                {"why": "see review_logs.json families." + name + " lines"})

    # (c) 403 on chat messages: per chat hash, across snapshots/users; another member's snapshot reaching the chat.
    by_chat = defaultdict(lambda: {"denied": set(), "ok": set()})
    for r in items.get("chat_reference_trace") or []:
        if not r["item"].startswith("chat-"):
            continue
        for a in r["attempts"]:
            st, route = a.split("|")[1], a.split("|")[3]
            if route == "chats/{id}/messages":
                by_chat[r["item"]]["denied" if st == "403" else "ok"].update(r["snapshots"])
    combos = Counter()
    chats = {}
    for chat, v in by_chat.items():
        if not v["denied"]:
            continue
        row = {"denied_snapshots": len(v["denied"]), "users_denied": _users(v["denied"], pilot_of),
               "reachable_from_other_snapshot": bool(v["ok"] - v["denied"])}
        chats[chat] = row
        combos[("denied_every_seen_run" if not v["ok"] else "mixed", row["reachable_from_other_snapshot"])] += 1
    out["chat_403"] = {"chats": dict(list(chats.items())[:500]),
                       "combinations": [{"pattern": a, "reachable_from_other_snapshot": b, "chats": n} for (a, b), n in combos.items()],
                       "export_fallback": (logs.get("chat_export_fallback") or {}).get("groups"),
                       "not_in_logs": "chat type / membership come from review_database.pilot_chats when the database was read"}

    # (d)+(e) time accounting per snapshot.
    progress = logs.get("progress_by_snapshot") or {}
    results = logs.get("results_from_logs") or {}
    turns = logs.get("turn_times") or {}
    acct = {}
    for snap, p in list(progress.items())[:3000]:
        res = results.get(snap) or {}
        wall = res.get("duration_s")
        ms = p.get("max_throttle_wait_s") or 0
        ours = p.get("max_admission_wait_s") or 0
        gaps, ended = 0.0, None
        for when, event, _ in sorted(map(tuple, turns.get(snap) or [])):
            if event in ("provider_turn_ended", "provider_turn_deferred"):
                ended = when
            elif event == "provider_turn_started" and ended:
                gaps += _seconds(ended, when)
                ended = None
        row = {"type": p.get("type"), "status": res.get("status") or "still_running_or_not_logged",
               "partial_accounting": not res, "wall_s": wall, "microsoft_retry_after_s_summed": ms,
               "ours_admission_wait_s_summed": ours, "ours_deferral_gaps_s": round(gaps, 1),
               "requests": p.get("max_requests"),
               "requests_per_s": round(p["max_requests"] / wall, 2) if wall and p.get("max_requests") else None}
        if wall:
            # Wait counters are summed over parallel requests, so they can exceed wall time: report ratios, never subtract.
            row["microsoft_wait_per_wall_s"] = round(ms / wall, 2)
            row["ours_wait_per_wall_s"] = round(ours / wall, 2)
            row["deferral_share_of_wall"] = round(gaps / wall, 3)
        acct[snap] = row
    out["time_accounting"] = {"per_snapshot": acct, "rule": "microsoft = throttle_wait_s (Retry-After honoured); "
                              "ours = admission_wait_s (our pacing/admission) and the wall gaps between provider_turn_ended/deferred "
                              "and the next provider_turn_started. throttle/admission seconds are SUMMED over parallel requests, "
                              "so they are given per wall second (2.0 = on average two requests waiting at any time)",
                              "missing": "the backend does not log per-request in-flight time, DB time or storage time per snapshot, "
                                         "so WORK and UNACCOUNTED cannot be separated"}
    out["logging_gaps"].add("per-snapshot request in-flight / DB / storage seconds are not logged (time accounting remainder)")
    pace = _rows(logs.get("chat_pace_wait"))
    out["time_accounting"]["chat_pace_wait_total_s_ours"] = round(sum((g.get("ms") or {}).get("sum", 0) for g in pace) / 1000, 1)
    out["time_accounting"]["held_wait_total_s"] = {
        "%s/%s" % (g.get("stage"), g.get("type")): (g.get("wait_s") or {}).get("sum") for g in _rows(logs.get("provider_held_wait"))}
    gp = data.get("graph_probe") or {}
    if gp.get("status") == "ok":
        claims = set(gp.get("token_claims") or [])
        need = {"chat": ["Chat.Read.All"], "files": ["Files.Read.All", "Files.ReadWrite.All", "Sites.Read.All",
                                                     "Sites.ReadWrite.All", "Sites.FullControl.All"]}
        out["graph_probe"] = {
            "microsoft_answer_now_per_family": gp.get("summary"),
            "app_permissions_present": {k: sorted(claims & set(v)) for k, v in need.items()},
            "rule": "a needed permission missing from the token = OURS/CONFIG (fixable by consent); 404 itemNotFound on the "
                    "share route = SOURCE_GONE; 403 with the permission present = MICROSOFT_REFUSAL/ACCESS_DENIED for that "
                    "item; a family whose answer now differs from the logged answer = varying, not deterministic"}
        for k, v in out["graph_probe"]["app_permissions_present"].items():
            if not v:
                out["logging_gaps"].add("app token lacks any %s read permission (OURS/CONFIG)" % k)
    out["logging_gaps"] = sorted(out["logging_gaps"])
    return out


def _seconds(a, b):
    import datetime as dt
    try:
        return max(0.0, (dt.datetime.fromisoformat(b.replace("Z", "+00:00")) -
                         dt.datetime.fromisoformat(a.replace("Z", "+00:00"))).total_seconds())
    except ValueError:
        return 0.0


def table(v):
    """Top-of-START-HERE summary: one line per verdict class, then the largest families."""
    by = Counter()
    for f in v.get("families") or []:
        by[f["verdict"].split(" ")[0]] += f["count"]
    lines = ["Verdicts (rules in verdicts.json; counts are log lines)"]
    lines += ["  %-32s %s" % (k, n) for k, n in by.most_common()]
    for f in sorted(v.get("families") or [], key=lambda f: -f["count"])[:12]:
        key = ",".join("%s=%s" % kv for kv in f["key"].items() if kv[1] not in (None, "None", "-"))
        key = key if len(key) <= 100 else key[:100].rpartition(",")[0] + ",.."      # never half a word
        lines.append("  %6d  %-34s %-20s %s users=%s" % (f["count"], f["verdict"].split(" ")[0], f["family"], key,
                                                         ",".join(f["users"]) or "-"))
    c = (v.get("chat_403") or {}).get("combinations") or []
    lines.append("  chat 403 on messages: " + (", ".join("%s/other_route=%s: %d" % (x["pattern"], x["reachable_from_other_snapshot"], x["chats"]) for x in c) or "none"))
    acct = (v.get("time_accounting") or {}).get("per_snapshot") or {}
    tot = Counter()
    for r in acct.values():
        if r.get("wall_s"):
            for k in ("wall_s", "microsoft_retry_after_s_summed", "ours_admission_wait_s_summed", "ours_deferral_gaps_s"):
                tot[k] += r.get(k) or 0
    w = tot["wall_s"] or 1
    lines.append("  waits per wall second (all finished snapshots, %d s wall): microsoft Retry-After=%.2f  ours admission/pacing=%.2f"
                 "  ours deferral gaps=%.1f%% of wall" % (tot["wall_s"], tot["microsoft_retry_after_s_summed"] / w,
                                                         tot["ours_admission_wait_s_summed"] / w, 100 * tot["ours_deferral_gaps_s"] / w))
    for fam, answers in ((v.get("graph_probe") or {}).get("microsoft_answer_now_per_family") or {}).items():
        lines.append("  Graph check now  %s: %s" % (fam, ", ".join("%s x%d" % kv for kv in answers.items())))
    if v.get("graph_probe"):
        lines.append("  app permissions in token: %s" % (v["graph_probe"]["app_permissions_present"]))
    for gap in v.get("logging_gaps") or []:
        lines.append("  logging gap: " + gap)
    return lines


if __name__ == "__main__":
    assert classify(None, "itemNotFound") == "MICROSOFT_REFUSAL/SOURCE_GONE"
    assert classify("403", "accessDenied") == "MICROSOFT_REFUSAL/ACCESS_DENIED"
    assert classify("429", None) == "MICROSOFT_THROTTLE"
    assert classify(None, None, rule="host_not_allowed") == "OURS"
    assert classify(None, None) == "UNKNOWN"
    s = build({"review_logs": {"chat_reference_trace": {"groups": [{"stage": "metadata_only", "count": 3}, {"stage": "resolved", "count": 1}]}}})
    assert [f["verdict"].split(" ")[0] for f in s["families"]] == ["SETTLED_METADATA_ONLY", "OK_RESOLVED"], s["families"]
    v = build({"review_logs": {"items": [{"family": "chat_reference_trace", "item": "chat-abc", "snapshots": ["s1", "s2"],
                                          "attempts": {"metadata|403|accessDenied|chats/{id}/messages": 2}, "codes": {"403/accessDenied": 2}}],
                               "chat_reference_trace": {"groups": [{"stage": "metadata", "status": 403, "code": "accessDenied",
                                                                    "route": "chats/{id}/messages", "count": 2}]}}})
    assert v["chat_403"]["combinations"][0]["chats"] == 1, v["chat_403"]
    assert v["families"][0]["verdict"] == "MICROSOFT_REFUSAL/ACCESS_DENIED", v["families"]
    print("verdicts self-check ok")
