"""TM Vault incident collection. No installs, application calls or uploads."""

import argparse
import json
import os
import secrets
import sys
import time
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from pathlib import Path

import builds
import database_signals
import lock_evidence
import threading
import signal
import archive_events
import teams_events
import stalls
import db_read
import incident
import monitoring
import ours
import postgres_history
import workers
import focus
import log_evidence
import worker_summary
import review
import stat
import gzip
import traceback
import io
import stack_dump
import verdicts

INTERVAL = 60
LIVE_TAGS = focus.LIVE
EDITION = "TM-1224-DIAGNOSTICS-G"
VERSION = "4-9"
BUILD = "4-9 build 5g (2026-12-24)"


RUN_STARTED = time.monotonic()


class Tee(io.TextIOBase):
    """Everything the collector prints passes the last filter (ours.text) and also goes into collector_run.log inside the ZIP."""
    def __init__(self, stream, buf):
        self.stream, self.buf = stream, buf

    def write(self, text):
        text = ours.page(text)
        self.buf.write(text)
        try:
            return self.stream.write(text)
        except (OSError, ValueError):
            return len(text)

    def flush(self):
        try:
            self.stream.flush()
        except (OSError, ValueError):   # the terminal is gone: the ZIP still gets written
            pass


RUN_LOG = io.StringIO()


def supplied(name):
    # Only explicitly named support exports in the working folder. Never search the filesystem.
    for suffix in (".log", ".log.gz"):
        path = Path("TMvault-" + name + suffix)
        if path.is_file() and not path.is_symlink():
            return path
    return None


def catalog(k, names):
    pods, status = workers.inventory(k)
    for name in sorted(pods):
        if name not in names:
            names[name] = ("heavy-" if name.startswith("backup-worker-heavy-") else "regular-") + str(
                len(names) + 1
            )
    return pods, status


def returned(future):
    try:
        return future.result()
    except Exception:
        return {"status": "collector_error"}


def summarize_logs(data, issues):
    by_source = {}
    for interval in ("pods_1", "pods_2", "worker_history"):
        report = data.get(interval, {})
        counts, failures, mail = Counter(), Counter(), Counter()
        sources = [report] if interval == "worker_history" else list(report.values())
        if interval == "worker_history" and report.get("status") == "not_supplied":
            continue
        for item in sources:
            if not isinstance(item, dict):
                continue
            if item.get("status") != "ok":
                issues.add(interval + " has unavailable or truncated sources")
            if (
                item.get("oversize_lines")
                or item.get("undated_lines")
                or item.get("events", {}).get("file_counts", {}).get("oversize_lines")
            ):
                issues.add(interval + " skipped oversized or undated lines")
            events = item.get("events", {})
            counts.update(events.get("event_counts", {}))
            failures.update(events.get("error_counts", {}))
            mail.update(events.get("mail_skip_messages_in_selected_input", {}))
            if any(w.get("events_truncated") for w in events.get("observations", {}).values()):
                issues.add(interval + " contains capped event examples")
        by_source[interval] = {"counts": dict(counts), "issues": dict(failures), "mail": dict(mail)}
    return by_source


def local_log(path, ids, aliases, labels, database=False):
    """Optional explicitly supplied, already authorized kubectl --timestamps text, never a directory."""
    if not path:
        return {"status": "not_supplied"}
    status = {"status": "ok", "selected_lines": 0}
    try:
        if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode):
            return {"status": "not_regular_file"}
        with (gzip.open if path.suffix == ".gz" else open)(path, "rb") as handle:

            def lines():
                used, last = 0, None
                lo = workers.iso(workers.START)
                while True:
                    line = handle.readline(262145)
                    if not line:
                        return
                    used += len(line)
                    if used > 128 * 1024 * 1024 or len(line) > 262144:
                        status["status"] = "input_limit"
                        return
                    raw = line.decode("utf-8", errors="replace")
                    stamp = worker_summary.utc(raw[:36])
                    when = stamp[:19] + "Z" if stamp else last   # traceback/dump lines carry no timestamp
                    if stamp:
                        last = when
                    if when and lo <= when <= workers.iso(time.time()):
                        status["selected_lines"] += 1
                        status.setdefault("first_utc", when)
                        status["last_utc"] = when
                        if not database and review.active is not None:
                            review.active.feed(line, when, "worker-log-file")
                        yield raw

            status["events"] = (
                log_evidence.database_lines(lines(), ids)
                if database
                else worker_summary.summarize(lines(), aliases, labels)
            )
        if status["status"] == "ok" and not status["selected_lines"]:
            status["status"] = "no_timestamped_lines"
        return status
    except (OSError, EOFError, ValueError, TypeError):
        return {"status": "unreadable_log"}


def coverage(data, issues):
    checks = {}
    signals = data["database_signals"]
    pulses = signals.get("pulses", [])
    events = [
        r.get("events", {})
        for key in ("pods_1", "pods_2")
        for r in data[key].values()
        if isinstance(r, dict)
    ]
    events.append(data["worker_history"].get("events", {}))
    counts = {k for e in events for k in e.get("event_counts", {})}
    reqs = {
        (k, r.get("tag"), r.get("http")): r.get("utc")
        for e in events
        for k, r in e.get("provider_requests", {}).items()
    }
    linked = 0
    for tag, block in data["teams_trace"].items():
        if not isinstance(block, dict):
            continue
        for key, r in block.get("provider_requests", {}).items():
            stamp = reqs.get((key, tag, r["http"]))
            if stamp:
                r["logged_utc"] = stamp
                linked += 1

    def rows(key, where="detail"):
        return data[where].get(key, {}).get("rows", [])

    def add(topic, tests):
        checks[topic] = {
            "present": [k for k, v in tests.items() if v],
            "missing_or_unconfirmed": [k for k, v in tests.items() if not v],
        }

    traces = {k: r for k, r in data["teams_trace"].items() if isinstance(r, dict)}
    groups = [c for r in traces.values() for c in r.get("classified", [])]
    rejected = [r for r in groups if r["provider"] == "untrustedTarget"]
    add(
        "4",
        {
            "saved rejection observations": rejected,
            "rejected URL validation details": any(
                r["source_validation"] not in ("no retained URL", "truncated authority") for r in rejected
            ),
            "bare DNS names on retained rejected links": any(
                r.get("rejected_hostnames") for r in traces.values()
            ),
            "C first and second attempts both retained": all(
                rows_ and any(x["tag"] == tag for x in rows_)
                for tag in ("C1-chats", "C2-chats")
                for rows_ in [rows("chat_movement")]
            ),
            "C consecutive retained comparison": "error_refs_also_seen_in_previous"
            in traces.get("C2-chats", {})
            and all(
                any(r["tag"] == tag for r in rows("chat_movement")) for tag in ("C1-chats", "C2-chats")
            ),
        },
    )
    add(
        "5",
        {
            "published and reused chat timings": rows("chat_times"),
            "attachment reasons for partial chats": rows("chat_affected"),
            "attempts and changes": rows("chat_movement"),
            "reported chat coverage": rows("chat_coverage"),
            "HTTP evidence": any(r["http"] != "none" for r in groups),
            "phase timelines for all six": all(
                tag + "-chats chat_turn_phases" in counts for tag in ("A", "B", "C3", "D", "E", "F")
            ),
        },
    )
    add(
        "6",
        {
            **{
                pilot + " folder examples": any(
                    r["tag"].startswith(pilot) for r in rows("archive_gap_examples")
                )
                for pilot in "CD"
            },
            "retained folder differences": rows("archive_retained_failures"),
            "folder-level recount measurements": rows("folder_rechecks"),
            **{
                pilot + " live folder evidence": any(
                    r["tag"].startswith(pilot) for r in rows("archive_gap_causes")
                )
                for pilot in "CD"
            },
        },
    )
    add(
        "7",
        {
            "calendar failure or retry indicators": any(
                r.get("calendar_attachment_gap") or r.get("calendar_http_404")
                for r in rows("mail_calendar")
            ),
            "settlement or attachment hints from job logs": any(
                r.get("category") in ("timeout", "settlement", "attachment") for r in rows("job_log")
            ),
            "F calendar status": any(r["kind"] == "USER_CALENDAR" for r in rows("mail_calendar")),
            "F direct event counts": rows("calendar"),
            "calendar operation hints": any(
                "calendar" in k for e in events for k in e.get("service_signals", {})
            ),
            "all four mail job timings": all(
                any(r["tag"] == t + "-mail" for r in rows("jobs")) for t in "ADEF"
            ),
            "mail timeout logs": any("-mail provider_turn_error" in k for k in counts),
            "mail skip counters": any(
                r["newly_marked_messages"] is not None for r in rows("mail_calendar")
            ),
            "mail skip logs": any(e.get("mail_skip_messages_in_selected_input") for e in events),
            "matched provider requests": linked,
        },
    )
    add(
        "8",
        {
            **{
                t + " read twice": all(
                    any(row.get("tag") == t for row in rows("snapshots", s))
                    for s in ("sample_1", "sample_2")
                )
                for t in LIVE_TAGS
            },
            "all three worker timelines": all(
                any(k.startswith(t + " ") for k in counts) for t in LIVE_TAGS
            ),
            "worker and database utilization twice": all(
                data["sample_" + n + "_metrics"].get(key, {}).get("usage")
                for n in "12"
                for key in ("worker", "database")
            ),
        },
    )
    history = [data[name] for name in ("database_logs", "postgres_history")]
    for name in ("database_pods_1", "database_pods_2"):
        report = data[name]
        history.extend(report.get("sources", {}).values())
        if report.get("status") != "ok":
            issues.add(name + " / " + str(report.get("status")))
    logs = [e.get("events", {}) for e in history]
    for name in ("database_logs", "worker_history", "postgres_history"):
        if data[name].get("status") not in ("not_supplied", "ok"):
            issues.add(name + " / " + str(data[name].get("status")))
    for source in history:
        if source.get("oversize_lines") or source.get("status") in (
            "byte_limit",
            "budget_exhausted",
            "input_limit",
        ):
            issues.add("Some PostgreSQL log lines were unavailable or capped")
    for source in logs:
        if source.get("cancellation_count", 0) > len(source.get("cancellations", [])):
            issues.add("Database cancellation examples capped")
        if source.get("logged_plans_seen", 0) > len(source.get("logged_plan_examples", [])):
            issues.add("Logged plan examples capped")

    plans = data["estimated_plans"].get("runs", {})
    add(
        "archive_sql",
        {
            "seven DB activity observations": sum(p.get("status") == "ok" for p in pulses) == 7,
            "active archive operations": any(
                r.get("operation", "").startswith(("archive", "folder", "copy", "membership"))
                for p in pulses
                for r in p.get("rows", [])
            ),
            "visible SQL tagged to A or F": any(
                r.get("target") in focus.ARCHIVE for p in pulses for r in p.get("rows", [])
            ),
            "historical archive plan tied to a report ID": any(
                set(p.get("report_references", [])) & set(focus.ARCHIVE)
                for log in logs
                for p in log.get("logged_plan_examples", [])
                if "logged_plan" in p
            ),
            "archive plan with actual runtime counters and a report ID": any(
                p.get("has_runtime_counters") and set(p.get("report_references", [])) & set(focus.ARCHIVE)
                for log in logs
                for p in log.get("logged_plan_examples", [])
            ),
            "cancellation naming a reported archive and SQL operation": any(
                p.get("operation") != "other" and set(p.get("report_references", [])) & set(focus.ARCHIVE)
                for log in logs
                for p in log.get("cancellations", [])
            ),
            "retained database and pooler signals": any(log.get("counts") for log in logs),
            "comparable SQL statistics": signals.get("statement_changes", {}).get("status") == "ok",
            **{
                t + " estimated plans": len(plans.get(t, {})) == len(database_signals.PLAN_SQL)
                and all(x.get("status") == "ok" for x in plans[t].values())
                for t in LIVE_TAGS[:2]
            },
            "receipt samples": any(r.get("sampled") for r in rows("receipt_check")),
        },
    )
    for section in ("sample_1", "sample_2", "detail", "teams_trace"):
        for name, block in data[section].items():
            if not isinstance(block, dict):
                continue
            if block.get("status") not in ("ok", "split_ok"):
                issues.add(section + " / " + name + " / " + str(block.get("status")))
            if block.get("host_examples_capped"):
                issues.add("Rejected host sample capped")
    if any(r.get("capped_histories") for r in rows("chat_movement")):
        issues.add("Source error history capped")
    for tag, checks_by_name in plans.items():
        for key, plan in checks_by_name.items():
            if plan["status"] != "ok":
                issues.add(tag + " / " + key + " / " + plan["status"])
    if any(r.get("hidden_sessions") for r in signals.get("visibility", {}).get("rows", [])):
        issues.add("Some sessions are hidden by the database role")
    data["sql_correlations"] = database_signals.correlate(signals, logs, events)
    a = data["archive_worker"]
    add(
        "archive_worker",
        {
            "folder format and reconciliation events": a["folder_events"],
            "remaining gaps after repair": any(f["stage"] == "post_repair" for f in a["folder_events"]),
            "verified SQL templates": a["sql_templates"],
            "statement timings": any(
                e["kind"] == "sql" for op in a["sql_operations"] for e in op["events"]
            ),
            "sampled PostgreSQL waits": any(
                e["kind"] == "sql_wait" for op in a["sql_operations"] for e in op["events"]
            ),
            "blocking backend PIDs": any(
                e.get("blockers") for op in a["sql_operations"] for e in op["events"]
            ),
        },
    )
    stall = data["teams_stalls"]
    add("teams_stalls", {
        "worker evidence for each pilot": all(r["watchdogs"] or r["resource_stalled"] or
            r["forbidden_responses"] for r in stall["pilots"].values()),
        "six verified chat snapshots": all(r["match"]=="ok" for r in stall["pilots"].values()),
        "two work observations for every pilot": all("live_work_samples_incomplete" not in r["flags"] for r in stall["pilots"].values()),
        "watchdog evidence for each pilot": all(r["watchdogs"] for r in stall["pilots"].values()),
        "task dump at every observed watchdog": all(r["watchdogs"] for r in stall["pilots"].values()) and all(
            "task_dump_missing_or_incomplete" not in r["flags"] for r in stall["pilots"].values()),
        "database checks for message refusals and export history": len(stall["database_routes"])==6 and all(
            r["status"]=="ok" for r in stall["database_routes"].values()),
        "retained counts reach reported minimum for each pilot": all(r["forbidden_responses"]>=r["reported_403"] and
            r["resource_stalled"]>=r["reported_stalls"] for r in stall["pilots"].values()),
        "direct message 403s for all six": all(r["forbidden_responses"] for r in stall["pilots"].values()),
    })
    teams = data["teams_worker"]
    add("teams_worker", {
        "verified pilot snapshot lookup": teams["scope"] == "ok",
        "correlated request traces": teams["traces"],
        "phase timings": any(r["stage"] == "chat_turn_phases" for r in teams["events"]),
        "source exclusions": any(r["stage"] == "chat_source_exclusion" for r in teams["events"]),
        "message movement": any(r["stage"] == "chat_source_movement" for r in teams["events"]),
    })
    locks = data["lock_evidence"].get("samples", [])
    waits = [w for sample in locks for w in sample["waits"]]
    add("lock_evidence", {
        "activity sample returned": any(sample["status"]=="ok" for sample in locks),
        "lock wait observed": waits,
        "blocking templates visible at all observations": waits and all(
            w["blocking"]["visibility"]=="redacted" for w in waits),
    })
    return checks


def run(args):
    stop = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as live:
        locks = live.submit(lock_evidence.watch, stop, INTERVAL)
        try:
            return collect(args, stop, locks)
        finally:
            stop.set()


def incident_part(args, stop, locks, data, issues, k):
    """The 4-8 report sections. Any failure here leaves the 4-9 sections and the ZIP intact."""
    print("Checking report matches with small read-only PostgreSQL lookups...", flush=True)
    # Project retained worker history while PostgreSQL is backing off. Bind database
    # scope only after identification. Log-derived keys are never sent to the database.
    names, early = {}, None
    stalls.active = stalls.Stalls({}, {})
    teams_events.active = teams_events.TeamsEvents({})
    archive_events.active = archive_events.ArchiveEvents({})
    with ThreadPoolExecutor(max_workers=1) as lookup:
        finding = lookup.submit(focus.identify)
        try:
            ids, checks, state = finding.result(timeout=4)
        except FutureTimeout:
            if k:
                print("Database lookup still pending. Reading retained worker logs now.", flush=True)
                roster, status = catalog(k, names)
                if roster:
                    until = int(time.time())
                    batch = workers.collect_pods(k, dict(names), roster, workers.START, until, {}, {})
                    early = (until, roster, status, batch)
            ids, checks, state = finding.result()
    if state == "mixed_tenants":
        print("Multiple tenants match the earlier report. Report sections skipped.", flush=True)
        issues.add("Report sections skipped / mixed_tenants")
        return
    current_ids = {sid:tag for sid,tag in ids.items() if tag.endswith("-stall")}
    ids = {sid:tag for sid,tag in ids.items() if sid not in current_ids}
    stalls.active.ids, stalls.active.checks = current_ids, checks
    incident.SAFE_TAGS.update(stalls.REPORT.values())
    archive_events.active.bind(ids)
    labels = focus.resolve(ids, checks) if ids else {}
    aliases = focus.aliases({**ids, **current_ids}, checks)
    teams_events.active.bind(ids)
    teams_events.active.known.update({sid: tag[0]+"-chats" for sid,tag in current_ids.items()})
    anchors = {**ids, **current_ids}
    data.update(database_check=state, mapping=checks, matched_runs=sorted(anchors.values()))
    print("Database check", state, "|", len(anchors), "unique report matches.", flush=True)
    if state != "ok":
        issues.add("Database unavailable / " + state)
    if not k:
        issues.add("Kubernetes context unavailable")
    if not anchors and not k and not args.worker_log and not args.postgres_log:
        stop.set()
    if not anchors and not k:
        issues.add("Report sections skipped / no database anchor and no Kubernetes context")
        return
    with ThreadPoolExecutor(max_workers=7) as pool:

        def task(fn, *params):
            return pool.submit(fn, *params) if ids else None

        def result(job):
            return returned(job) if job else {"status": state}

        signals = pool.submit(database_signals.watch, INTERVAL, anchors) if anchors else None
        jobs = []
        database_jobs = []
        start = worker_start = workers.START
        first = time.monotonic()
        for round_no in (1, 2):
            if round_no == 2:
                wait = INTERVAL - (time.monotonic() - first)
                if wait > 0:
                    time.sleep(wait)
            print("Taking observation", round_no, "of 2...", flush=True)
            end = int(time.time())
            key = "sample_" + str(round_no)
            data[key + "_utc"] = workers.iso(end)
            snapshot_check = pool.submit(stalls.sample, current_ids)
            current = task(focus.sample, dict(ids))
            if round_no == 1 and early:
                worker_end, roster, status, first_logs = early
                data["pods_1"] = first_logs
                jobs.append(None)
            else:
                worker_end = end
                roster, status = catalog(k, names) if k else ({}, "no_context")
                jobs.append(pool.submit(workers.collect_pods, k, dict(names), roster, worker_start, worker_end, aliases, labels))
            data[key + "_worker_until_utc_exclusive"] = workers.iso(worker_end)
            worker_start = worker_end
            data[key + "_inventory"] = {"status": status, "workers": len(roster)}
            if status != "ok":
                issues.add("Worker listing / " + status)
            database_jobs.append(
                pool.submit(
                    workers.database_logs,
                    k,
                    dict(ids),
                    start,
                    end,
                    database_jobs[0] if database_jobs else None,
                )
            )
            start = end
            health = pool.submit(monitoring.pod_health, k, dict(names)) if k else None
            metrics = pool.submit(workers.metrics, k, dict(names)) if k else None
            if round_no == 1:
                detail = task(focus.details, dict(ids))
                trace = task(incident.teams, dict(ids))
                plans = task(database_signals.estimates, focus.subset(ids, focus.ARCHIVE))
            stalls.active.observations.append(returned(snapshot_check))
            if round_no == 1:
                for sid,tag in current_ids.items():
                    stalls.active.chat_state[tag[0]] = stalls.query({sid:tag}, stalls.CHAT_STATE, 12000)
                for sid,tag in current_ids.items():
                    stalls.active.routes[tag[0]] = stalls.query({sid:tag}, stalls.ROUTES, 12000)
            data[key] = result(current)
            if round_no == 1:
                first = time.monotonic()
            data[key + "_health"] = returned(health) if health else {"status": "no_context"}
            data[key + "_metrics"] = returned(metrics) if metrics else {}
            if round_no == 1:
                print(
                    "Collecting scoped evidence. Waiting at least 60 seconds between observations.",
                    flush=True,
                )
                data["worker_history"] = local_log(args.worker_log, ids, aliases, labels)
                data["database_logs"] = local_log(args.postgres_log, ids, aliases, labels, True)
        for label, job in [
            ("database_pods_1", database_jobs[0]),
            ("database_pods_2", database_jobs[1]),
            ("database_signals", signals),
            ("estimated_plans", plans),
            ("detail", detail),
            ("teams_trace", trace),
            ("pods_1", jobs[0]),
            ("pods_2", jobs[1]),
        ]:
            if label not in data:
                data[label] = result(job)
        # Only use spare SQL time after live sampling, plans and primary evidence.
        print("Checking retained PostgreSQL and worker history with existing access...", flush=True)
        data["postgres_history"] = result(task(postgres_history.collect, dict(ids), end))
    stop.set()
    evidence = data["lock_evidence"] = returned(locks)
    sources = [(key, data[key].get("events", {})) for key in ("postgres_history","database_logs")]
    for key in ("database_pods_1","database_pods_2"):
        sources.extend((key,source.get("events",{})) for source in data[key].get("sources",{}).values() if isinstance(source,dict))
    evidence["logged_statements"] = {key:sum(len(events.get("lock_statements",[])) for name, events in sources if name==key)
                                     for key,_ in sources if any(e.get("lock_statements") for name,e in sources if name==key)}
    if any(e.get("lock_statement_limit") for _, e in sources):
        issues.add("PostgreSQL lock statement example limit reached")
    samples = evidence.get("samples", [])
    if not samples or any(p["status"] != "ok" or p.get("limit_reached") for p in samples):
        issues.add("Lock samples restricted, capped or unavailable")
    if any(w["blocking"]["visibility"] != "redacted" for p in samples for w in p["waits"]):
        issues.add("One or more blocking statements unavailable, withheld or truncated")
    print("Lock observations", evidence.get("observations",0), "| See lock_evidence.json for visibility.", flush=True)
    teams = teams_events.active.finish()
    teams_events.active = None
    data["teams_worker"] = teams
    report_chats = stalls.active.finish(teams)
    stalls.active = None
    data["teams_stalls"] = report_chats
    for letter, stats in report_chats["pilots"].items():
        for status in stats["flags"]:
            issues.add(f"Teams stall {letter} / {status}")
    for tick, observation in enumerate(report_chats["observations"],1):
        for label, sample in observation.items():
            status = sample.get("status") if isinstance(sample,dict) else sample
            if status != "ok":
                issues.add(f"Teams observation {tick} / {label} / {status}")
    for flag in report_chats["flags"]:
        issues.add("Teams stalls / " + flag)
    matched = sum(v["match"]=="ok" for v in report_chats["pilots"].values())
    forbidden = sum(v["forbidden_responses"] for v in report_chats["pilots"].values())
    from_logs = sum(v["match"]=="logs_only" for v in report_chats["pilots"].values())
    warnings = sum(v["resource_stalled"] for v in report_chats["pilots"].values())
    stall_summary = (f"Teams report    {matched}/6 database verified, {from_logs}/6 matched from logs only, "
                     f"{warnings} stall warnings, {len(report_chats['dumps'])} linked task dumps, "
                     f"{forbidden} direct message 403 responses retained.")
    print(stall_summary, flush=True)
    for flag, count in teams["flags"].items():
        issues.add(f"Teams worker / {flag} ({count})")
    if teams["scope"] != "ok":
        issues.add("Teams worker scope / " + teams["scope"])
    print("Teams worker traces", teams["traces"], "events", len(teams["events"]), flush=True)
    report = archive_events.active.finish()
    archive_events.active = None
    data["archive_worker"] = report
    folder_count = len(report["folder_events"])
    sql_count = len(report["sql_operations"])
    summary = f"Archive worker observations    {folder_count} folder events, {sql_count} SQL operations, {len(report['sql_templates'])} verified templates."
    print(summary, flush=True)
    for flag, count in report["flags"].items():
        issues.add(f"Archive worker / {flag} ({count})")
    if report["scope"] != "ok":
        issues.add("Archive worker scope / " + report["scope"])
    data["finished_utc"] = workers.iso(time.time())
    data["database_limits"] = db_read.limits()
    data["event_counts"] = summarize_logs(data, issues)
    data["coverage"] = coverage(data, issues)
    data["flags"] = sorted(issues)
    lines = [
        "TM Vault | 16 December 2026 Teams stalls and 15 December follow-up",
        "Collector  " + EDITION,
        stall_summary,
        "Open teams_stalls.json first. Review pilot flags and both work observations. Times are UTC.",
        "logs_only means the report matched worker evidence while SQL was busy. Database ownership remains unverified.",
        "Check lock_evidence.json for waiting and blocking SQL templates even during database pressure.",
        "Check logged_statements for sources with retained lock_statements. Session keys can repeat over time.",
        "A session may have executed more SQL after taking a lock. A visible statement is a candidate only.",
        "A linked dump covers the whole worker. It may include unrelated tasks. A 403 alone cannot establish cause.",
        "Use the anonymous snapshot key and chat hash to join teams_worker.json for exact request evidence.",
        summary,
        "Open teams_worker.json for new Teams runs. Group requests by trace_id and seq. Check flags and scope.",
        "Open archive_worker.json for new archive runs. Check flags and template_status before drawing conclusions.",
        "These observations can overlap across sources. A missing event cannot rule out a gap or a stall.",
        "Read post_repair for remaining folder gaps. Match SQL operations to verified templates by sql_id.",
        "The numbered checks below also retain the original report window.",
        "Database check  " + state,
        "Matched runs  " + (", ".join(sorted(anchors.values())) or "none"),
        "Read coverage.json and collection.json before sharing. Each unavailable source is listed separately.",
        "Database plans are estimates. Only retained logged plans can show the historical plan.",
        "A query fingerprint groups statement shapes. Untagged activity may belong to another run.",
        "An attachment error is an observation. A stored pointer does not verify file bytes.",
        "Read sql_correlations.json alongside database_pods_1.json, database_pods_2.json and database_signals.json.",
        "A timing match alone cannot identify the failing SQL. Logs and statistics can overlap.",
        "History can overlap live logs. Keep the sources separate when counting events.",
        "Check postgres_history.json for time ranges, read limits and access gaps.",
        "History source status",
        *[
            name + "  " + data[name]["status"]
            for name in ("postgres_history",)
        ],
        "The output is not encrypted. Nothing has been uploaded.",
    ]
    if not incident.MASK:
        lines.append("Microsoft request IDs may be present.")
    for topic, check in data["coverage"].items():
        lines.extend(
            [
                "",
                topic,
                "Present  " + (", ".join(check["present"]) or "none"),
                "Missing or unconfirmed  " + (", ".join(check["missing_or_unconfirmed"]) or "none"),
            ]
        )
    data["_incident_lines"] = lines


INCIDENT_FILES = (
    "sample_1", "sample_2", "detail", "teams_trace", "database_signals", "database_pods_1", "database_pods_2",
    "sql_correlations", "estimated_plans", "pods_1", "pods_2", "sample_1_metrics", "sample_2_metrics",
    "sample_1_health", "sample_2_health", "event_counts", "archive_worker", "teams_worker", "teams_stalls",
    "lock_evidence", "worker_history", "postgres_history", "database_logs", "coverage",
)


def guarded(name, fn, *params, errors=None):
    """Run one section. A failure is recorded with its exception class and never stops the run."""
    started = time.monotonic()
    try:
        result = fn(*params)
    except Exception as exc:
        result = {"status": "collector_error", "error": type(exc).__name__,
                  "where": [f"{f.name}:{f.lineno}" for f in traceback.extract_tb(exc.__traceback__)[-8:]]}
        # Exception class and code frames only: messages can carry data.
        print("[%6.1fs] section %s raised %s at %s" % (time.monotonic() - RUN_STARTED, name, result["error"],
                                                    " < ".join(reversed(result["where"]))), file=sys.stderr, flush=True)
    if isinstance(result, dict):
        result.setdefault("section_seconds", round(time.monotonic() - started, 1))
        print("[%6.1fs] section %s status=%s seconds=%s" % (time.monotonic() - RUN_STARTED, name,
              result.get("status", "ok"), result["section_seconds"]), flush=True)
    if errors is not None and isinstance(result, dict) and result.get("status") == "collector_error":
        errors.append(name)
    return result


def collect(args, stop, locks):
    incident.MASK = args.mask_request_ids
    args.worker_log = args.worker_log or supplied("workers")
    args.postgres_log = args.postgres_log or supplied("postgres")
    print(EDITION + " (" + BUILD + ") | One ZIP at the end. Review it before sharing.", flush=True)
    data = {"edition": EDITION, "version": VERSION, "build": BUILD, "first_utc": workers.iso(time.time()),
            "request_ids_masked": incident.MASK}
    issues, crashed = set(), []
    output = Path("TMvault-evidence-" + VERSION + "-" + time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
                  + "-" + secrets.token_hex(3) + ".zip")
    k = workers.kube()
    if args.since and (review.parse_utc(args.since) or time.time()) >= time.time():
        print("--since must be a past UTC time such as 2026-12-17T18:00:00Z. No ZIP created.")
        return 2
    try:
        print("Checking access...", flush=True)
        access = data["access"] = guarded("access", review.preflight, k, errors=crashed)
        print("Access  " + "  ".join(f"{n}={v}" for n, v in access.items() if n != "section_seconds"), flush=True)
        since, data["window"] = review.window(k, args.since, args.hours)
        workers.START = since
        review.active = review.Logs(since)
        print("Window  since " + data["window"]["since_utc"] + " (" + data["window"]["basis"] + ")", flush=True)
        if not k and access.get("database") != "ok" and not args.worker_log:
            print("No kubectl context and no database access. Check psql and kubectl. No ZIP created.")
            data["_abort"] = True
            return 2
        print("Reading database state, all runs in the window and the six pilot users...", flush=True)
        data["review_database"] = guarded("review_database", review.database, since, errors=crashed)
        if args.archive_probe:
            import archive_probe
            guarded("archive_folders_to_check", archive_probe.prepare, *review.PILOTS)
            import archive_count
            guarded("archive_mailboxes_to_count", archive_count.prepare, *review.PILOTS)
        try:
            incident_part(args, stop, locks, data, issues, k)
        except Exception as exc:
            crashed.append("incident_sections")
            issues.add("Report sections stopped early / " + type(exc).__name__)
            print("incident_sections raised %s at %s" % (type(exc).__name__, " < ".join(
                f"{f.name}:{f.lineno}" for f in reversed(traceback.extract_tb(exc.__traceback__)[-8:]))), file=sys.stderr, flush=True)
    except KeyboardInterrupt:
        issues.add("Interrupted by the operator. Partial ZIP.")
        print("Interrupted. Writing what was collected...", flush=True)
    finally:
        if not data.get("_abort"):
            return finish(args, stop, locks, data, issues, crashed, k, output)


ACTIVE_BANNER = """
=== Active checks (passive collection is complete and kept) ===
{dump}{probe}Nothing is written to the database, storage or queues. No backup is interrupted.
Starting in 5 seconds. Press Ctrl-C now to skip these checks (or run with --read-only and without --archive-probe and --link-probe).
"""


def halted(result):
    """Ctrl-C during one check also means: do not start the next one."""
    if "interrupted_by_the_operator" in (result.get("status"), result.get("stopped")):
        raise KeyboardInterrupt


def wants_chats(args):
    return args.link_probe if args.chat_probe is None else args.chat_probe


def active(args, data, k, names, crashed):
    """The non-read-only steps, after all passive evidence is in memory. Any failure here keeps the ZIP."""
    steps = {"stack_dump": "off" if args.read_only or args.no_stack_dump else "planned",
             "graph_probe": "off" if args.read_only or not args.probe else "planned",
             # Explicit opt-in, asked for by name: these run with --read-only too. GET requests only. The refused-chat check comes with
             # --link-probe, has its own allowance and runs last: it can take minutes, and the other evidence is complete by then.
             "archive_probe": "planned" if args.archive_probe else "off",
             "link_probe": "planned" if args.link_probe else "off", "chat_probe": "planned" if wants_chats(args) else "off"}
    record = data["active_steps"] = {"requested": dict(steps)}
    if "planned" not in steps.values():
        record["summary"] = "Read-only run (active checks off)."
        return
    probe_text = (" 2. Graph check: GET-only Microsoft Graph requests from inside one backup-worker pod with the app's existing\n"
                  "    credentials, for up to 20 already-failing items per family (max 150 requests, 2/s, stops at the first 429).\n"
                  if steps["graph_probe"] == "planned" else "")
    if steps["archive_probe"] == "planned":
        import archive_count
        import archive_probe
        try:
            _, folders, skipped, planned = archive_probe.plan(*review.PILOTS)
        except Exception:
            folders, skipped, planned = [], 0, archive_probe.MAX_REQUESTS
        probe_text += (" 3. Archive folder check (--archive-probe): makes at most %d read-only Microsoft Graph requests (GET) with\n"
                       "    TM Vault's existing app access, for %d archive gap folders (%d more skipped over the cap of %d):\n"
                       "    each folder, its child-folder list and its change listing, at the route the backup used and at the listing's mailbox.\n"
                       "    Then the archive questions: at most %d more (GET) in at most %d minutes, usually 3 to 6: counts per mailbox against the\n"
                       "    backup, the list of all folders, folders with items short, folder ids across mailboxes, Recoverable Items. Numbers only.\n"
                       % (planned, len(folders), skipped, archive_probe.MAX_FOLDERS, archive_count.MAX_REQUESTS, archive_count.WALL // 60))
    if steps["link_probe"] == "planned":
        import link_probe
        try:
            picked, planned = link_probe.plan()
        except Exception:
            picked, planned = [], 200
        probe_text += (" 4. Chat link check (--link-probe): makes at most %d read-only Microsoft Graph requests (GET) with TM Vault's\n"
                       "    existing app access, for %d chat file links Microsoft refused: the backup's own lookup, whether the link opens a\n"
                       "    page, list or site, and for a locked OneDrive whether its owner's account is still active.\n" % (planned, len(picked)))
    if steps["chat_probe"] == "planned":
        import chat_probe
        try:
            chats, sample = chat_probe.plan()
        except Exception:
            chats, sample = 0, 0
        probe_text += (" 5. Refused-chat check (%s): will ask for %d chats Microsoft refuses to read, about %d minutes\n"
                       "    (at most %d GET requests in %d minutes): the user's own chat list entry with its last message (only yes/no is kept, no\n"
                       "    text), and for a small sample the read the backup makes. Runs last; Ctrl-C ends it and the ZIP is still written.\n"
                       % ("off with --no-chat-probe" if steps["link_probe"] == "planned" else "--chat-probe", chats, max(1, chat_probe.minutes(chats, sample)),
                          chat_probe.limits(chats, sample)[0], chat_probe.limits(chats, sample)[1] // 60) if chats else
                       " 5. Refused-chat check: no refused chat found in the newest finished runs, nothing to ask.\n")
    dump = (" 1. Stack dump: sends SIGUSR1 to the verified backup-worker main process in each backup-worker pod (kubectl exec).\n"
            "    The worker keeps running and prints its asyncio task stacks to its own log; read twice, 20 s apart.\n"
            if steps["stack_dump"] == "planned" else "")
    print(ACTIVE_BANNER.format(dump=dump, probe=probe_text), flush=True)
    try:
        time.sleep(5)
    except KeyboardInterrupt:
        record["summary"] = "Active checks skipped by the operator (Ctrl-C)."
        print("Skipped.", flush=True)
        return
    ran = []
    if steps["stack_dump"] == "planned":
        data["stack_dump"] = guarded("stack_dump", stack_dump.collect, k, names, errors=crashed)
        sd = data["stack_dump"]
        record["stack_dump"] = {"status": sd.get("status"), "pods": sorted(names.get(p, p) for p in names) if sd.get("status") == "ok" else [],
                                "signals_sent": sum(1 for smp in sd.get("samples", []) for r in smp["workers"].values() if r.get("status") == "sent"),
                                "samples_utc": [smp["utc"] for smp in sd.get("samples", [])]}
        ran.append("stack dump (%s, %d signals)" % (sd.get("status"), record["stack_dump"]["signals_sent"]))
    if steps["graph_probe"] == "planned":
        import graph_probe
        data["graph_probe"] = guarded("graph_probe", graph_probe.collect, k, names, data, errors=crashed)
        gp = data["graph_probe"]
        record["graph_probe"] = {"status": gp.get("status"), "pod": gp.get("pod"), "requests": gp.get("requests_sent"),
                                 "first_utc": gp.get("first_utc"), "last_utc": gp.get("last_utc")}
        ran.append("Graph check (%s, %s GET requests)" % (gp.get("status"), gp.get("requests_sent")))
    if steps["archive_probe"] == "planned":
        import archive_probe
        data["archive_probe"] = guarded("archive_probe", archive_probe.collect, k, names, *review.PILOTS, errors=crashed)
        ap = data["archive_probe"]
        record["archive_probe"] = {"status": ap.get("status"), "pod": ap.get("pod"), "requests": ap.get("requests_sent"),
                                   "folders": ap.get("folders"), "first_utc": ap.get("first_utc"), "last_utc": ap.get("last_utc")}
        ran.append("archive folder check (%s, %s GET requests)" % (ap.get("status"), ap.get("requests_sent")))
        halted(ap)
        import archive_count
        ac = data["archive_count"] = guarded("archive_count", archive_count.collect, k, names, errors=crashed)
        record["archive_count"] = {"status": ac.get("status"), "requests": ac.get("requests_sent")}
        ran.append("archive questions (%s, %s GET requests)" % (ac.get("status"), ac.get("requests_sent")))
        halted(ac)
    if steps["link_probe"] == "planned":
        import link_probe
        data["link_probe"] = guarded("link_probe", link_probe.collect, k, names, review.PILOTS[1], errors=crashed)
        lp = data["link_probe"]
        record["link_probe"] = {key: lp.get(key) for key in ("status", "pod", "addresses", "first_utc", "last_utc")} | {"requests": lp.get("requests_sent")}
        ran.append("chat link check (%s, %s GET requests)" % (lp.get("status"), lp.get("requests_sent")))
        halted(lp)
    if steps["chat_probe"] == "planned":
        import chat_probe
        data["chat_probe"] = guarded("chat_probe", chat_probe.collect, k, names, errors=crashed)
        cp = data["chat_probe"]
        record["chat_probe"] = {key: cp.get(key) for key in ("status", "pod", "chats", "asked", "stopped", "requests_allowed", "seconds_allowed", "first_utc", "last_utc")} | {"requests": cp.get("requests_sent")}
        ran.append("refused-chat check (%s, %s GET requests)" % (cp.get("status"), cp.get("requests_sent")))
    signals = (record.get("stack_dump") or {}).get("signals_sent")
    acted = signals or any((record.get(step) or {}).get("requests") for step in ("graph_probe", "archive_probe", "archive_count", "link_probe", "chat_probe"))
    record["summary"] = ("NOT strictly read-only: active checks ran: " if signals else
                         "Nothing was changed; Microsoft was asked with GET requests only: " if acted else
                         "Read-only in effect (active checks could not act): ") + "; ".join(ran) + "."


def name_what_did_not_run(args, data):
    """A check that was asked for without a result (no kubectl context, stopped by the operator), or left out by option, is named on the first page."""
    for name, asked in (("archive_probe", args.archive_probe), ("link_probe", args.link_probe), ("chat_probe", wants_chats(args))):
        if asked and name not in data:
            data[name] = {"status": "not_run", "why": data["active_steps"].get("summary")}
    if args.archive_probe and "archive_count" not in data:
        data["archive_count"] = {"status": "not_run"}
    if args.archive_probe:      # the reader gets three files: these answers belong in archive_probe.json
        data["archive_probe"]["what_this_run_found"] = data["archive_count"]
    if args.chat_probe is False:
        data["chat_probe"] = {"status": "left_out"}


def scope_lines(data):
    """What this run read and what it did not: the reader sees it before anything else is read."""
    pods, events = data.get("review_pods") or {}, data.get("kubernetes_events") or {}
    others, seen = pods.get("other_pods_not_looked_at"), len(pods.get("pods") or {})
    asked = {name: (data.get(name) or {}).get("requests_sent") or 0 for name in ("graph_probe", "archive_probe", "archive_count", "link_probe", "chat_probe")}
    return ["What this run read and what it did not",
            "  Kubernetes: namespace %s: %d TM Vault pods (label %s, and the backup workers by name), their events, the logs of the backup workers, the settings map %s. " % (
                ours.NAMESPACE, seen, ours.STACK, ours.CONFIGMAP)
            + "Namespace %s: pooler %s and database cluster %s, their pods and events. No other namespace." % (ours.DATABASE_NAMESPACE, ours.POOLER, ours.CLUSTER),
            "  Other pods in the namespace, not looked at: %s" % ("not counted (pod listing: %s)" % pods.get("status") if others is None else others),
            "  Database: %s only. Sessions, locks and statements of other databases on the server are left out by the query; server log lines are kept only when they name %s or its pooler." % (ours.DATABASE, ours.DATABASE),
            "  Microsoft Graph: %d requests, all GET (%s)." % (sum(asked.values()), ", ".join("%s %d" % (name.replace("_", " "), n) for name, n in asked.items() if n) or "no check was asked for or none could run"),
            "  Not read: secrets, events of other apps%s, central log storage, object storage." % ("" if any(isinstance(e, dict) and e.get("status") == "ok" for e in events.values()) else " (events could not be read at all)"),
            "  No message, mail, file or folder content and no names are in these files. Users are letters, snapshots, chats, files and folders are keys that change with every run."]


def finish(args, stop, locks, data, issues, crashed, k, output):
    print("Reading the TM Vault pods and limits; second database sample...", flush=True)
    stop.set()
    if "lock_evidence" not in data:
        data["lock_evidence"] = returned(locks)
    names = {}
    if k:
        try:
            catalog(k, names)
        except Exception:
            pass
    if k and review.active is not None and not isinstance(data.get("pods_1"), dict):
        # The report sections stopped before reading worker logs. Read them here so they are never lost.
        print("Reading worker logs...", flush=True)
        try:
            roster, _ = catalog(k, names)
            data["pods_1"] = workers.collect_pods(k, dict(names), roster, workers.START, int(time.time()), {}, {})
        except Exception as exc:
            data["pods_1"] = {"status": "collector_error", "error": type(exc).__name__}
            crashed.append("worker_logs")
    if args.worker_log and not isinstance(data.get("worker_history"), dict):
        # Offline fallback (no Kubernetes context, or the report part stopped early).
        data["worker_history"] = local_log(args.worker_log, {}, {}, {})
    if "review_database" in data:
        data["review_database"]["activity_2"] = guarded("activity_2", review.activity, errors=crashed)
    if k:
        if not isinstance(data.get("sample_1_metrics"), dict) or not data["sample_1_metrics"]:
            data["sample_1_metrics"] = guarded("metrics", workers.metrics, k, dict(names), errors=crashed)
        data["review_pods"] = guarded("review_pods", review.pods, k, names, not args.no_exec, errors=crashed)
        data["review_pooler"] = guarded("review_pooler", review.pooler, k, errors=crashed)
        if review.active is not None:
            data["review_log_top_up"] = guarded("review_log_top_up", review.top_up, k, data.get("pods_1", {}), names, errors=crashed)
        data["kubernetes_events"] = guarded("kubernetes_events", review.events, k, errors=crashed)
        stops = [getattr(signal, s) for s in ("SIGINT", "SIGTERM", "SIGHUP") if hasattr(signal, s)]   # Windows has no SIGHUP
        for s in stops:   # a closed terminal ends a check like Ctrl-C; SIGINT too: a run started by a script in the background inherits it as ignored
            signal.signal(s, signal.default_int_handler)
        try:
            active(args, data, k, names, crashed)
        except KeyboardInterrupt:
            data["active_steps"]["summary"] = "Checks stopped by the operator; what they had answered is kept."
        finally:
            # From here to the finished ZIP it takes seconds: another Ctrl-C must not lose what was collected.
            for s in stops:
                signal.signal(s, signal.SIG_IGN)
    else:
        for key in ("review_pods", "review_pooler"):
            data[key] = {"status": "no_kubectl_context"}
        data["active_steps"] = {"summary": "Read-only run (no Kubernetes context, active checks not possible)."}
    name_what_did_not_run(args, data)
    data["review_logs"] = guarded("review_logs", review.active.out, errors=crashed) if review.active else {"status": "not_started"}
    data["verdicts"] = guarded("verdicts", verdicts.build, data, errors=crashed)
    data["finished_utc"] = workers.iso(time.time())
    data["database_limits"] = db_read.limits()
    data["sections_crashed"] = crashed
    assessment = data["review_coverage"] = guarded("review_coverage", review.assess, data, errors=crashed)
    data["flags"] = sorted(issues)
    incident_lines = data.pop("_incident_lines", ["Not collected. See collection.json flags."])
    data = ours.clean(data)      # nothing below this line has seen anything else
    lines = review.start_here(data, assessment, EDITION, BUILD)
    db_facts = data["review_database"].pop("facts", {"status": "not_collected"}) if isinstance(data.get("review_database"), dict) else {"status": "not_collected"}
    build = db_facts["build_found"] = data["build_found"] = builds.found(data.get("review_pods"), db_facts)
    try:
        lines[5:5] = verdicts.table(data["verdicts"]) + [""]
    except Exception as exc:
        lines[5:5] = ["Verdicts table unavailable (" + type(exc).__name__ + "). See verdicts.json.", ""]
    try:
        import facts
        lines[5:5] = facts.verdict_lines(db_facts, ((data.get("review_database") or {}).get("pilot_runs") or {}).get("rows")) + [""]
    except Exception as exc:
        lines[5:5] = ["Per-user verdict unavailable (" + type(exc).__name__ + "). See db_facts.json.", ""]
    for name in ("chat_probe", "link_probe", "archive_count", "archive_probe"):
        if name in data:   # one unreadable result never hides another
            try:
                lines[5:5] = __import__(name).lines(data[name]) + [""]
            except Exception as exc:
                lines[5:5] = ["Check result unavailable (" + type(exc).__name__ + "). See " + name + ".json.", ""]
    try:
        db_facts["checklist"] = facts.checklist(db_facts, data.get("link_probe"), build["all_chat_fixes"])
        lines[5:5] = facts.checklist_lines(db_facts["checklist"]) + [""]
        lines[1:1] = facts.alert_lines(db_facts)
    except Exception as exc:
        lines[1:1] = ["Checklist unavailable (" + type(exc).__name__ + "). See db_facts.json.", ""]
    lines[1:1] = scope_lines(data) + [""]
    lines[1:1] = builds.lines(build)
    data["db_facts"] = db_facts
    lines += ["", "=== Earlier report sections (4-8) ==="] + incident_lines
    lines += ["", "Other collection flags", *sorted(issues)]
    lines = [ours.page(line) for line in lines]
    members = {"START-HERE.txt": ("\n".join(lines) + "\n").encode()}
    review_files = ("db_facts", "review_database", "review_logs", "review_pods", "review_pooler",
                    "review_log_top_up", "review_coverage", "verdicts", "stack_dump", "graph_probe", "archive_probe", "archive_count",
                    "link_probe", "chat_probe", "kubernetes_events")
    for key in review_files + INCIDENT_FILES:
        value = data.pop(key, {"status": "not_collected"})
        try:
            members[key + ".json"] = json.dumps(ours.clean(value) if key == "db_facts" else value, indent=1, sort_keys=True, allow_nan=False, default=str).encode()
        except (TypeError, ValueError) as exc:
            members[key + ".json"] = json.dumps({"status": "serialization_error", "error": type(exc).__name__}).encode()
    data["words_replaced_by_the_last_filter"] = ours.REPLACED[0]
    members["collection.json"] = json.dumps(ours.clean(data), indent=2, sort_keys=True, allow_nan=False, default=str).encode()
    print("[%6.1fs] writing ZIP" % (time.monotonic() - RUN_STARTED), flush=True)
    members["collector_run.log"] = RUN_LOG.getvalue().encode("utf-8", "replace")
    with output.open("xb") as f:
        with zipfile.ZipFile(f, "w", compression=zipfile.ZIP_DEFLATED) as z:
            for name, body in members.items():
                z.writestr(name, body)
    with zipfile.ZipFile(output) as z:
        if set(z.namelist()) != set(members) or z.testzip() is not None:
            raise ValueError("ZIP verification failed")
    print("\n".join(lines[:12]))
    print("Verified ZIP (in the folder this was started from):", output.name, "(" + str(output.stat().st_size // 1024) + " KiB)")
    print("Send only this ZIP through your approved channel after review. Nothing was uploaded.")
    return 0



if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mask-folder-paths", action="store_true", help="Accepted for the earlier command. Folder paths are never written, with or without it"
    )
    parser.add_argument("--mask-request-ids", action="store_true", help="Mask Microsoft request IDs")
    parser.add_argument("--mask-hosts", action="store_true", help="Accepted for the earlier command. Host, node and cluster names and addresses are never written, with or without it")
    parser.add_argument("--since", help="Optional UTC start, e.g. 2026-12-17T18:00:00Z (default: current rollout or last 24 h)")
    parser.add_argument("--hours", type=float, help="Optional look-back in hours instead of the default window")
    parser.add_argument("--no-exec", action="store_true", help="Do not read /proc/1/limits and /proc/1/fd in worker pods")
    parser.add_argument("--read-only", action="store_true", help="Skip the stack dump and the general Graph check (the two named opt-in checks still run when asked for)")
    parser.add_argument("--no-stack-dump", action="store_true", help="Skip the SIGUSR1 task-stack dump of backup workers")
    parser.add_argument("--no-probe", dest="probe", action="store_false", help="Skip the GET-only Microsoft Graph check")
    parser.add_argument("--archive-probe", action="store_true",
                        help="Opt in (off by default, runs with --read-only too): makes up to 200 read-only Microsoft Graph "
                             "requests (GET) with TM Vault's existing app access, from one backup-worker pod, to re-read up to "
                             "50 archive gap folders of the pilot users at the backup's route and at the listing's mailbox, and up to "
                             "400 more for the archive questions (counts per mailbox, list of all folders, Recoverable Items). "
                             "Only status, Graph codes, request ids and counts are kept")
    parser.add_argument("--link-probe", action="store_true",
                        help="Opt in (off by default, runs with --read-only too): makes up to 200 read-only Microsoft Graph "
                             "requests (GET) with TM Vault's existing app access, from one backup-worker pod, to ask why Microsoft "
                             "refuses chat file links that failed: up to 10 addresses per kind of failure. Only status, Graph codes, "
                             "request ids, yes/no answers and counts are kept")
    parser.add_argument("--chat-probe", action="store_true", default=None,
                        help="The refused-chat check alone. It comes with --link-probe but has its own limits (2 requests per second, at most 3,000 requests or 30 minutes): for chats Microsoft "
                             "refuses to read, whose chat it is and whether Microsoft lists a last message (yes/no only, no text is kept)")
    parser.add_argument("--no-chat-probe", dest="chat_probe", action="store_false", help="Leave the refused-chat check out of --link-probe")
    parser.add_argument("--probe", dest="probe", action="store_true", help=argparse.SUPPRESS)
    parser.set_defaults(probe=True)  # proven on the real 731bba0-equivalent image against dev-tenant failures
    parser.add_argument(
        "--worker-log", type=Path, help="Optional approved timestamped local worker log (.log or .gz)"
    )
    parser.add_argument(
        "--postgres-log",
        type=Path,
        help="Optional approved timestamped local PostgreSQL log (.log or .gz)",
    )
    sys.stdout, sys.stderr = Tee(sys.stdout, RUN_LOG), Tee(sys.stderr, RUN_LOG)
    print("collector %s python %s argv %s" % (VERSION, sys.version.split()[0], " ".join(a.partition("=")[0] for a in sys.argv[1:] if a.startswith("--"))), flush=True)
    try:
        sys.exit(run(parser.parse_args()))
    except KeyboardInterrupt:
        sys.exit("Interrupted. Discard any unfinished file.")
    except Exception as exc:
        sys.exit(
            "Collection failed (" + type(exc).__name__ + "). Check folder and clients. Nothing uploaded."
        )
