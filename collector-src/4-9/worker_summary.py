"""TM Vault 5ae626e. Export only matched counters, times and allowlisted categories."""

import collections
import datetime
import hashlib
import re

ALIASES = {
    "3b88b148": "A1-archive",
    "238ab880": "A2-archive",
    "b2909a5f": "A3-archive",
    "14fd1aec": "F-archive",
    "d4725688": "C1-archive",
    "4106e1fb": "C2-archive",
    "ce8304ec": "C3-archive",
    "dcbfd1b8": "D1-archive",
    "cf344875": "D2-archive",
    "6617102e": "D3-archive",
    "41e71c26": "C1-chats",
    "e943302b": "C2-chats",
    "1d7fb7d2": "C3-chats",
    "f66ce02c": "A-chats",
    "b20a3a0d": "B-chats",
    "e17292f1": "D-chats",
    "b48d5e7d": "E-chats",
    "9b6b567c": "F-chats",
}
EXTRA = {
    "F-prior-archive",
    "A4-archive",
    "C4-chats",
    "F-calendar",
    "A-mail",
    "B-mail",
    "C-mail",
    "D-mail",
    "E-mail",
    "F-mail",
}
EVENT = re.compile(
    r"\b(resource_progress|resource_stalled|resource_done|provider_turn_started|provider_turn_ended|"
    r"provider_turn_stalled|provider_turn_zombie|provider_turn_deferred|provider_turn_error|provider_lease_renewal_failed|provider_held_wait|provider_settlement_failed|"
    r"chat_turn_phases|chat_capture_failure|chat_publish_validated|chat_delta_resume_failed|chat_delta_start_failed)\b"
)
SNAP = re.compile(
    r"(?<!\S)snapshot(?:_id)?=([a-fA-F0-9]{8})(?:-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12})?(?=\s|$)"
)
STAMP = re.compile(r"(?<!\d)(20\d\d-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:[.,]\d{1,9})?(?:Z|[+-]\d\d:\d\d)?)")
FIELDS = (
    "generation",
    "requests",
    "pages",
    "fetched",
    "items",
    "bytes",
    "since_last_progress_s",
    "turn_age_s",
    "throttle_waits",
    "throttle_wait_s",
    "admission_waits",
    "admission_wait_s",
    "errors",
    "turns",
    "duration_s",
    "elapsed_s",
    "claim_transaction_s",
    "local_slot_wait_s",
    "retry_after_s",
    "idle_s",
    "bound_s",
    "captured",
    "chats",
    "wait_s",
    "budget_left_s",
    "list_s",
    "delta_s",
    "link_s",
    "capture_s",
    "final_list_s",
    "finish_s",
    "observation",
    "zombies",
)
NUM = re.compile(r"(?<!\S)(" + "|".join(FIELDS) + r")=(\d{1,18}(?:\.\d{1,6})?)(?=\s|$)")
KNOWN = {
    "stage": "fair_checkpoint turn_stalled turn_deadline child_cancelled ownership_moved lease_lost checkpoint copy_handoff throttle congestion busy",
    "phase": "CHAT_ATTACHMENT CHAT_HOSTED_CONTENT hosted_list message_enumeration",
    "error": "ChatGraphError ChatStorageCaptureError ChatContentLengthChanged ChatContentInterrupted TimeoutError ReadTimeout RuntimeError",
    "error_type": "EnumerationFailed TimeoutError DBAPIError OperationalError ReadTimeout ConnectTimeout ChatGraphError ProviderDeferred ArchiveConflict",
    "status": "None COMPLETED COMPLETE PARTIAL FAILED CANCELLED IN_PROGRESS Completed Partial Failed",
    "code": "untrustedTarget accessDenied invalidRequest itemNotFound externalTenantFile malwareDetected notAllowed notFound resourceLocked generalException TooManyRequests throttledRequest None",
}
REASONS = (
    "attachment_list_empty",
    "attachment_list_404",
    "source_gone_404",
    "cid_not_in_mime",
    "mime_refused_400",
    "mime_refused_403",
)
STEPS = (
    "chat messages",
    "archive baseline",
    "archive census",
    "archive repair",
    "archive classify",
    "archive carry",
    "archive export",
    "archive finalize",
    "archive reuse",
    "archive copy",
    "start",
)
FRAME = re.compile(
    r"\b(main|provider_runtime|archive_backup|archive_capture|chat_capture|chat_capture_graph|provider_work|chat_catalogue_entry|copy_executor)\.py:(\d{1,6})\b"
)


def utc(line):
    stamp = STAMP.search(line)
    if not stamp:
        return None
    try:
        value = stamp[1].replace(",", ".").replace("Z", "+00:00")
        value = re.sub(r"(\.\d{6})\d+", r"\1", value)
        t = datetime.datetime.fromisoformat(value)
        if t.tzinfo is None:
            t = t.replace(tzinfo=datetime.timezone.utc)
        return t.astimezone(datetime.timezone.utc).isoformat(timespec="seconds")
    except (ValueError, OverflowError):
        return None


def local_key(text):
    return hashlib.md5(text.encode(), usedforsecurity=False).hexdigest()


def summarize(stream, aliases, labels, source="worker_history"):
    import archive_events
    from log_evidence import Signals
    import teams_events

    from stalls import Stream, active
    task_stream = Stream(active, source) if active and source != "loki_workers" else None
    signals = Signals()
    counts = collections.Counter()
    issues = collections.Counter()
    skips = collections.Counter()
    windows = {}
    totals = collections.Counter()

    def record_time(field, value):
        if not value:
            return
        totals[field + "_first_utc"] = min(totals.get(field + "_first_utc", value), value)
        totals[field + "_last_utc"] = max(totals.get(field + "_last_utc", value), value)

    for raw in stream:
        totals["input_lines"] += 1
        if len(raw) > 262144:
            totals["oversize_lines"] += 1
            continue
        if archive_events.active is not None and archive_events.MARKER in raw:
            archive_events.active.observe(raw, utc(raw), source)
            # Folder names and SQL must never be parsed as ordinary log events.
            continue
        if teams_events.active is not None and "chat_" in raw:
            teams_events.active.observe(raw, utc(raw), source)
            if teams_events.chat_trace.MARKER in raw:
                continue
        if task_stream and ("provider_" in raw or "resource_" in raw or "asyncio task dump:" in raw
                            or task_stream.dump is not None):
            task_stream.feed(raw, utc(raw))
        if "[EVENT-ATT]" in raw or "[EVENT-ATT-TASK]" in raw:
            when = utc(raw) or ""
            if "2026-12-14T20:30" <= when < "2026-12-14T20:35":
                code = next(
                    (
                        code
                        for code in ("403", "404", "429", "503")
                        if re.search(r"\b" + code + r"\b", raw)
                    ),
                    "unknown",
                )
                phase = "attachment_task" if "[EVENT-ATT-TASK]" in raw else "event"
                if "/attachments" in raw:
                    stage = "content" if "/$value" in raw else "listing_or_metadata"
                elif any(sig in raw for sig in ("PutObject", "UploadPart", "upload failed")):
                    stage = "upload"
                else:
                    stage = "unspecified"
                totals["calendar_window_operation_hint " + stage + " " + code] += 1
                totals["unattributed_calendar_window " + phase + " " + code] += 1
                record_time("unattributed_calendar_window", when)
            continue
        if "[MAIL-ATT-SKIP]" in raw:
            marker = re.search(
                r"\[MAIL-ATT-SKIP\] WARNING (.{1,512}?): (?:could not mark )?\d+ message\(s\) skipped",
                raw,
            )
            if not marker:
                continue
            label = labels.get(local_key(marker[1]))
            if label and "2026-12-14T20:00" <= (utc(raw[: marker.start()]) or "") < "2026-12-15T14:28":
                prefix = label + "-mail "
                skips[prefix + "warnings"] += 1
                if "could not mark" in raw:
                    skips[prefix + "mark_errors"] += 1
                for why in REASONS:
                    found = re.search(r"['\"]" + why + r"['\"]\s*:\s*(\d{1,10})\b", raw)
                    if found:
                        skips[prefix + why] += int(found[1])
            continue
        event = EVENT.search(raw)
        if not event:
            signals.external(raw, None, None, utc(raw))
            continue
        line = raw[event.end() :]
        if event[1] == "provider_settlement_failed":
            # This logger has no snapshot or resource. Preserve time context without inventing an owner.
            when = utc(raw[: event.start()]) or ""
            if "2026-12-14T20:14" <= when < "2026-12-14T20:19":
                totals["unattributed_settlement_errors_in_mail_window"] += 1
                record_time("unattributed_settlement", when)
            continue
        if event[1] in ("chat_delta_start_failed", "chat_delta_resume_failed"):
            when = utc(raw[: event.start()]) or ""
            rid = re.match(r"\s+resource=([a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})\s", line)
            pilot = labels.get(local_key("chat:" + rid[1])) if rid else None
            if pilot and "2026-12-14T20:00" <= when < "2026-12-15T14:28":
                key = pilot + " " + event[1] + " across_report_window"
                totals[key] += 1
                record_time(key, when)
            continue
        matches = SNAP.findall(line)
        if len(matches) != 1 or matches[0].lower() not in aliases:
            totals["unmatched_event_lines"] += 1
            continue
        tag = aliases[matches[0].lower()]
        kind = event[1]
        counts[tag + " " + kind] += 1
        when = utc(raw[: event.start()])
        signals.external(raw, kind, tag, when)
        record_time("matched", when)
        if not when:
            totals["matched_without_timestamp"] += 1
        typed = {}
        for field, allowed in KNOWN.items():
            m = re.search(r"(?<!\S)" + field + r"=([^\s]+)", line)
            if m:
                val = m[1]
                numeric = field == "status" and re.fullmatch("[1-5][0-9]{2}", val)
                typed[field] = val if numeric or val in allowed.split() else "other"
        if kind in ("resource_stalled", "resource_progress"):
            api = re.search(r"(?<!\S)api=(\S+)", line)
            if api:
                typed["api_group"] = next(
                    (
                        a
                        for a in (
                            "exportItems",
                            "mailFolders",
                            "childFolders",
                            "attachments",
                            "messages",
                            "chats",
                            "delta",
                            "events",
                            "hostedContents",
                            "drive",
                            "items",
                        )
                        if a in api[1].split("/")
                    ),
                    "none" if api[1] == "-" else "other",
                )
        if kind == "resource_done" and tag == "F-calendar" and "calendar event" in line:
            typed["attachment_status"] = next(
                (n for n in ("404", "403") if "HTTP " + n in line), "unknown"
            )
        step = next((s for s in STEPS if " step=" + s + " " in line + " "), None)
        if kind.startswith("resource_") and not step and " step=" in line:
            step = "other"
        if kind in ("provider_turn_error", "provider_lease_renewal_failed"):
            frames = [f + ".py:" + n for f, n in FRAME.findall(line)[:8]]
            if frames:
                typed["frames"] = ",".join(frames)
            if "57014" in line or "statement timeout" in line:
                typed["category"] = "statement cancelled"
            elif "statement limit" in line:
                typed["category"] = "statement limit"
            elif "without progress" in line:
                typed["category"] = "no progress"
            elif "TimeoutError" in line:
                typed["category"] = "timeout"
            for sqlstate in ("57014", "55P03", "40P01", "40001", "53300", "08006", "08003"):
                if sqlstate in line:
                    typed["sqlstate"] = sqlstate
                    break
        if kind in ("chat_capture_failure", "provider_turn_error", "provider_lease_renewal_failed"):
            issues[" ".join([tag, kind] + [k + "=" + v for k, v in typed.items()])] += 1
        row = {"utc": when, **typed}
        for name, value in NUM.findall(line):
            row[name] = float(value) if "." in value else int(value)
        m = re.search(r"(?<!\S)done/total=(\d{1,16}|\?)/(\d{1,16}|\?)(?=\s|$)", line)
        if m:
            row.update(done=m[1], total=m[2])
        key = " ".join(v for v in [tag, kind, step] if v)
        signals.advance(tag, kind, step, row)
        w = windows.setdefault(key, {"first": row, "last": row})
        if "done" in row and row["done"] != "?":
            before = w.get("most_done", {})
            if int(row["done"]) > int(before.get("done", -1)) or (
                row["done"] == before.get("done") and when and when < (before.get("utc") or "Z")
            ):
                w["most_done"] = row
        if when and (not w["first"]["utc"] or when < w["first"]["utc"]):
            w["first"] = row
        if "since_last_progress_s" in row and when and row["since_last_progress_s"] <= 31536000:
            then = datetime.datetime.fromisoformat(when) - datetime.timedelta(
                seconds=row["since_last_progress_s"]
            )
            w["latest_estimated_progress_utc"] = max(
                w.get("latest_estimated_progress_utc", ""), then.isoformat(timespec="seconds")
            )
        if not w["last"]["utc"] or (when and when >= w["last"]["utc"]):
            w["last"] = row
        if "since_last_progress_s" in row and row["since_last_progress_s"] > w.get("max_idle", {}).get(
            "since_last_progress_s", -1
        ):
            w["max_idle"] = row
        if kind in (
            "chat_turn_phases",
            "provider_turn_error",
            "resource_done",
            "provider_turn_started",
            "provider_turn_ended",
        ):
            entries = w.setdefault("events", [])
            if len(entries) < 100:
                entries.append(row)
            else:
                w["events_truncated"] = True
    return {
        **signals.output(),
        "file_counts": dict(totals),
        "event_counts": dict(counts),
        "error_counts": dict(issues),
        "observations": windows,
        "mail_skip_messages_in_selected_input": dict(skips),
    }
