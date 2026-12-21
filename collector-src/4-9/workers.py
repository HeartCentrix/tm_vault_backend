"""Bounded reads of the two TM worker pools. All raw lines stay in memory."""

import datetime as dt
import json
from urllib.parse import urlencode
import re
import subprocess
import threading
import log_evidence
import time

from incident import anonymous
from log_evidence import INTERESTING, EXTRA_PATTERN, database_lines
from worker_summary import summarize, SNAP, utc
import review

# Replaced at start-up by the review window (current rollout or the last 24 h, whichever is earlier).
START = int(dt.datetime(2026, 12, 14, 20, tzinfo=dt.timezone.utc).timestamp())
SELECTOR = "app in (backup-worker,backup-worker-heavy)"
POD = re.compile(r"backup-worker-(?:heavy-)?[a-z0-9-]{1,100}")
POD_FIELDS = (
    'jsonpath={range .items[*]}{.metadata.name}{"\\t"}'
    '{.status.containerStatuses[?(@.name=="backup-worker")].restartCount}{"\\n"}{end}'
)
MAX_LOG_BYTES = 128 * 1024 * 1024
POD_READ = threading.Semaphore(3)
ROUND_S = 150


def iso(t):
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def zulu(prefix):
    """UTC second of a log line's leading timestamp, honouring any offset (nodes may log local time)."""
    if isinstance(prefix, bytes):
        prefix = prefix[:40].decode("ascii", "ignore")
    when = utc(prefix[:40]) if re.match(r"20\d\d-\d\d-\d\d[T ]\d\d:\d\d:\d\d", prefix) else None
    return when[:19] + "Z" if when else None


def command(args, timeout=20):
    try:
        p = subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired):
        return None, "client_error"
    if not p.returncode:
        return p.stdout, "ok"
    if "can-i" in args and p.stdout.strip().split()[:1] == [b"no"]:
        return None, "permission_denied"
    return None, command_error(p.stderr)


def command_error(stderr):
    low = stderr.lower()
    for marker, result in [
        (b"forbidden", "permission_denied"),
        (b"unauthorized", "access_unavailable"),
        (b"notfound", "not_found"),
        (b"not found", "not_found"),
        (b"timeout", "timeout"),
    ]:
        if marker in low:
            return result
    return "unavailable"


def kube():
    context, status = command(["kubectl", "config", "current-context"], 8)
    if status != "ok" or not context.strip():
        return None
    return ["kubectl", "--context=" + context.decode().strip(), "--request-timeout=30s"]


def inventory(k):
    data, state = command(k + ["-n", "itops", "get", "pods", "-l", SELECTOR, "-o", POD_FIELDS])
    found = {}
    if data is not None:
        for line in data.decode(errors="replace").splitlines():
            name, _, n = line.strip().partition("\t")
            if POD.fullmatch(name):
                found[name] = int(n) if re.fullmatch("[0-9]{1,6}", n) else None
        if not found:
            state = "no_matching_pods"
    return found, state


def metrics(k, names):
    """Optional metrics API. Never include pod, node, context or server names."""
    result = {}
    for ns, selector, group in [
        ("itops", SELECTOR, "worker"),
        ("databases", "cnpg.io/cluster=postgres-ha", "database"),
    ]:
        data, state = command(k + ["-n", ns, "top", "pods", "-l", selector, "--no-headers"], 12)
        stats = {}
        for row in (data or b"").decode(errors="replace").splitlines():
            parts = row.split()
            if len(parts) != 3:
                continue
            name, cpu, mem = parts
            if not re.fullmatch(r"[0-9.]{1,15}[mnu]?", cpu) or not re.fullmatch(
                r"[0-9.]{1,15}[KMGT]i?", mem
            ):
                continue
            if ns == "itops" and name in names:
                key = names[name]
            elif ns == "databases" and re.fullmatch(r"postgres-ha-[0-9]+", name):
                key = "database-" + str(len(stats) + 1)
            else:
                continue
            stats[key] = {"cpu": cpu, "memory": mem}
        result[group] = {"status": state if stats or state != "ok" else "no_samples", "usage": stats}
    return result


def read_pod(
    k,
    name,
    previous,
    start,
    end,
    aliases,
    labels,
    deadline,
    *,
    database_ids=None,
    container="backup-worker",
    label=None,
):
    """Use kubectl's timestamps to keep the two live intervals disjoint."""
    args = k + [
        "-n",
        "itops" if database_ids is None else "databases",
        "logs",
        name,
        "-c",
        container,
        "--timestamps=true",
        "--tail=-1",
        "--since-time=" + iso(start),
    ]
    cap = MAX_LOG_BYTES if database_ids is None else 32 * 1024 * 1024
    args.append("--limit-bytes=" + str(cap))
    if previous:
        args.append("--previous=true")
    result = {"status": "ok", "bytes_read": 0, "lines_in_window": 0}
    if time.monotonic() > deadline:
        return {"status": "budget_exhausted"}
    try:
        p = subprocess.Popen(
            args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
        )
    except OSError:
        return {"status": "unavailable"}
    stop = threading.Event()

    def abort():
        stop.set()
        if p.poll() is None:
            p.kill()

    timer = threading.Timer(max(0.1, min(90, deadline - time.monotonic())), abort)
    timer.daemon = True
    timer.start()
    lo, hi = iso(start), iso(end)
    feed = review.active.feed if review.active is not None and database_ids is None else None

    def stream():
        skipping = False
        while True:
            line = p.stdout.readline(262145)
            if not line:
                return
            result["bytes_read"] += len(line)
            if result["bytes_read"] > cap:
                result["status"] = "byte_limit"
                abort()
                return
            if skipping or len(line) > 262144:
                if not skipping:
                    result["oversize_lines"] = result.get("oversize_lines", 0) + 1
                skipping = not line.endswith(b"\n")
                continue
            # kubectl prints the node's timestamp. Some nodes log local time with an offset.
            stamp = zulu(line)
            if not stamp:
                result["undated_lines"] = result.get("undated_lines", 0) + 1
                continue
            if not lo <= stamp < hi:
                continue
            result["lines_in_window"] += 1
            result.setdefault("retained_from_utc", stamp)
            result["retained_to_utc"] = stamp
            if feed is not None:
                feed(line, stamp, label or "worker")
            if database_ids is not None:
                if any(
                    x in line
                    for x in (
                        b"tmvault_prod",
                        b"tmvault-pooler-rw",
                        b"archive_item_work",
                        b"archive_folder_work",
                        b"snapshot_items_effective",
                    )
                ):
                    yield line.decode("utf-8", errors="replace")
                continue
            if any(
                x in line
                for x in (
                    b"asyncio task dump:", b"--- ", b'File "', b"Stack for <Task",
                    b"resource_",
                    b"provider_",
                    b"chat_",
                    b"MAIL-ATT-SKIP",
                    b"EVENT-ATT",
                    *INTERESTING,
                )
            ):
                yield line.decode("utf-8", errors="replace")

    try:
        result["events"] = (
            summarize(
                stream(), aliases, labels, anonymous(name) + ("-previous" if previous else "-current")
            )
            if database_ids is None
            else log_evidence.database_lines(stream(), database_ids)
        )
        if result["bytes_read"] >= cap:
            result["status"] = "byte_limit"
        rc = p.wait()
        if rc and result["status"] == "ok":
            result["status"] = "timeout" if stop.is_set() else "logs_unavailable"
    finally:
        timer.cancel()
        if p.poll() is None:
            p.kill()
        p.wait()
        p.stdout.close()
    return result


def collect_pods(k, known, roster, start, end, aliases, labels):
    deadline = time.monotonic() + ROUND_S
    todo = [(pod, prev) for prev in (False, True) for pod, n in roster.items() if not prev or n != 0]

    def read(entry):
        pod, prev = entry
        try:
            with POD_READ:
                item = read_pod(k, pod, prev, start, end, aliases, labels, deadline,
                                label=known[pod] + ("-previous" if prev else ""))
        except Exception:
            item = {"status": "parser_error"}
        item["restarts"] = roster[pod]
        item["worker_alias"] = anonymous(pod)
        return known[pod] + ("-previous" if prev else ""), item

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=3) as pool:
        return dict(pool.map(read, todo))


def database_logs(k, ids, start, end, prior=None):
    """Read only current and retained previous CNPG and TM Vault pooler containers."""
    if not k:
        return {"status": "no_context", "sources": {}}
    last = {}
    if prior is not None:
        last = prior.result()
        if last.get("status") in ("permission_denied", "access_unavailable"):
            return {"status": last["status"], "sources": {}, "not_retried": True}
    sources = {}
    result = {"status": "ok", "sources": sources, "inventory": {}}
    deadline = time.monotonic() + 100
    for group, selector, pattern, container in (
        ("postgres", "cnpg.io/cluster=postgres-ha", r"postgres-ha-[0-9]+", "postgres"),
        (
            "pooler",
            "cnpg.io/poolerName=tmvault-pooler-rw",
            r"tmvault-pooler-rw-[a-z0-9-]{1,95}",
            "pgbouncer",
        ),
    ):
        fields = POD_FIELDS.replace("backup-worker", container)
        data, state = command(k + ["-n", "databases", "get", "pods", "-l", selector, "-o", fields], 12)
        result["inventory"][group] = state
        if state != "ok":
            result["status"] = "partial"
            if state in ("permission_denied", "access_unavailable"):
                result["status"] = state
                break
            continue
        matches = []
        for row in data.decode(errors="replace").splitlines():
            name, _, restarts = row.partition("\t")
            if re.fullmatch(pattern, name):
                matches.append((name, int(restarts) if re.fullmatch(r"[0-9]{1,6}", restarts) else None))
        if not matches:
            result["inventory"][group] = "no_matching_pods"
            result["status"] = "partial"
        if len(matches) > 6:
            result["inventory"][group] = "pod_limit"
            result["status"] = "partial"
        for index, (name, restarts) in enumerate(sorted(matches)[:6], 1):
            for prev in [False, True] if restarts != 0 else [False]:
                key = group + "-" + str(index) + ("-previous" if prev else "")
                # An unavailable stream can be a single rotated container. Keep independent sources.
                if any(
                    old.get("status") == "logs_unavailable"
                    and old.get("stream") == anonymous(name + str(prev))
                    for old in last.get("sources", {}).values()
                ):
                    sources[key] = {"status": "logs_unavailable", "not_retried": True}
                    result["status"] = "partial"
                    continue
                try:
                    with POD_READ:
                        item = read_pod(
                            k,
                            name,
                            prev,
                            start,
                            end,
                            {},
                            {},
                            deadline,
                            database_ids=ids,
                            container=container,
                        )
                    item["restarts"] = restarts
                    item["stream"] = anonymous(name + str(prev))
                except Exception:
                    item = {"status": "parser_error"}
                sources[key] = item
                if item["status"] != "ok":
                    result["status"] = "partial"
                if item["status"] == "budget_exhausted":
                    return result
    return result


PAGE_BYTES = 8 * 1024 * 1024


def log_page(k, url, timeout):
    """Bound memory even for an unexpectedly large response or a broken gateway."""
    try:
        with subprocess.Popen(
            k + ["get", "--raw", url],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as child:
            expired = threading.Event()

            def stop():
                expired.set()
                if child.poll() is None:
                    child.kill()

            timer = threading.Timer(timeout, stop)
            timer.daemon = True
            timer.start()
            try:
                data = child.stdout.read(PAGE_BYTES + 1)
                if len(data) > PAGE_BYTES:
                    child.kill()
                    return None, "page_limit"
                err = child.stderr.read(16384)
                rc = child.wait()
                if expired.is_set():
                    return None, "timeout"
                return (None, command_error(err)) if rc else (data, "ok")
            finally:
                timer.cancel()
                if child.poll() is None:
                    child.kill()
    except OSError:
        return None, "client_error"


def loki(k, service, end, aliases, labels, ids, database=False, start=START):
    """Historical source kept separate. Split a saturated interval before counting it."""
    stats = {"status": "ok", "queries": 0, "matched_stream_lines": 0, "unread_windows": []}
    root = "/api/v1/namespaces/monitoring/services/" + service + "/proxy/loki/api/v1/query_range?"
    if database:
        marker = "tmvault_prod|tmvault-pooler-rw|archive_item_work|archive_folder_work|snapshot_items_effective|chat_capture_attempts"
        errors = "(?i)duration:|plan:|still waiting|deadlock|lock timeout|statement timeout|query_wait_timeout|no space left|connection reset|temporary file:|too many clients|out of memory|57014|55P03|40P01|53300|53100|53200"
        expr = (
            '{namespace="databases",pod=~"postgres-ha-[0-9]+|tmvault-pooler-rw-.+"} |~ '
            + json.dumps(marker)
            + " |~ "
            + json.dumps(errors)
        )
    else:
        import stalls
        scope = "|".join(sorted({prefix for prefix in aliases if re.fullmatch("[a-f0-9]{8}", prefix)}
                                | set(stalls.REPORT)))
        # Keep unrelated progress and successful HTTP request floods out of the history budget.
        incident_events = (
            "(resource_progress|resource_stalled|resource_done|provider_turn_|provider_lease_renewal_failed|provider_held_wait|chat_publish_validated|chat_turn_phases|chat_capture_failure).*snapshot(_id)?=("
            + scope
            + ")"
        )
        pattern = (
            incident_events
            + "|asyncio task dump:|--- .*coroutine object|Stack for <Task|File .*py., line [0-9]+, in "
            + "|chat_reference_trace|chat_source_exclusion|chat_source_movement|chat_turn_phases|chat_capture_failure|chat_publish_validated"
            + "|chat_pace_wait|chat_graph_retry|chat_export_fallback_sweep_failed|chat_list_done_stamp_failed"
            + "|provider_settlement_failed|provider_network_wait|chat_delta_resume_failed|chat_delta_start_failed|MAIL-ATT-SKIP|EVENT-ATT|"
            + EXTRA_PATTERN.replace("HTTP Request:", "HTTP Request:.*HTTP/[0-9.]+ [45][0-9][0-9]")
        )
        expr = '{namespace="itops",pod=~"backup-worker(-heavy)?-.+"} |~ ' + json.dumps(pattern)
    import stalls
    stall_streams = {}
    deadline = time.monotonic() + 55
    limit = 1000
    request_cap = 56
    stats["from_utc"] = iso(start)
    stats["until_utc_exclusive"] = iso(end)

    def gap(lo, hi, reason):
        stats["unread_windows"].append([iso(lo), iso(hi), reason])
        stats["status"] = "partial"

    def stream():
        # Prioritize the report interval even if the operator collects the evidence days later.
        cutoff = max(
            start, min(end, int(dt.datetime(2026, 12, 15, 14, 28, tzinfo=dt.timezone.utc).timestamp()))
        )
        upper = min(end, cutoff + 7 * 86400)
        if upper < end:
            gap(upper, end, "date_limit")
        queue = [(i, min(upper, i + 7200)) for i in reversed(range(cutoff, upper, 7200))]
        queue.extend((i, min(cutoff, i + 7200)) for i in range(start, cutoff, 7200))

        if not database:
            # The earliest new denials and the two 30-minute watchdogs come first.
            incident_start = int(dt.datetime(2026, 12, 16, 19, 35, tzinfo=dt.timezone.utc).timestamp())
            priority = sorted((lo, hi) for lo, hi in queue if lo < incident_start + 7800 and hi > incident_start)
            queue = [pair for pair in queue if pair not in priority] + list(reversed(priority))

        def remaining(lo, hi, reason):
            gap(lo, hi, reason)
            for first, last in sorted(queue):
                windows = stats["unread_windows"]
                if windows[-1][1] == iso(first) and windows[-1][2] == reason:
                    windows[-1][1] = iso(last)
                else:
                    gap(first, last, reason)

        while queue:
            # Limit the number of requests even on noisy or long-lived installations.
            lo, hi = queue.pop()
            if stats["queries"] >= request_cap or time.monotonic() > deadline:
                remaining(lo, hi, "budget_exhausted")
                break
            if stats["queries"]:
                time.sleep(0.15)
            url = root + urlencode(
                dict(query=expr, start=lo * 10**9, end=hi * 10**9, limit=limit, direction="forward")
            )
            data, state = log_page(k, url, max(1, min(15, deadline - time.monotonic())))
            stats["queries"] += 1
            stats["response_bytes"] = stats.get("response_bytes", 0) + (
                PAGE_BYTES + 1 if state == "page_limit" else len(data or b"")
            )
            if stats["response_bytes"] > 64 * 1024 * 1024:
                remaining(lo, hi, "byte_limit")
                break
            if state == "page_limit":
                if hi - lo > 1:
                    mid = (lo + hi) // 2
                    queue.extend([(mid, hi), (lo, mid)] if not database else [(lo, mid), (mid, hi)])
                else:
                    gap(lo, hi, state)
                continue
            if not data:
                stats["stop_reason"] = state if state != "ok" else "empty_response"
                remaining(lo, hi, stats["stop_reason"])
                break
            try:
                response = json.loads(data)
                if response["status"] != "success" or response["data"]["resultType"] != "streams":
                    raise ValueError()
                streams = response["data"]["result"]
                for series in streams:
                    meta = series.get("stream") or {}
                    if meta.get("namespace") != ("databases" if database else "itops"):
                        raise ValueError()
                    if not re.fullmatch(
                        r"postgres-ha-[0-9]+|tmvault-pooler-rw-[a-z0-9-]{1,95}" if database else POD,
                        meta.get("pod", ""),
                    ):
                        raise ValueError()
                values = [(int(v[0]), v[1]) for s in streams for v in s["values"]]
                if len(values) > limit:
                    raise ValueError()
                if any(
                    not isinstance(msg, str) or ts < lo * 10**9 or ts > hi * 10**9 for ts, msg in values
                ):
                    raise TypeError()
            except (TypeError, ValueError, KeyError, IndexError, OverflowError, AttributeError):
                remaining(lo, hi, "unrecognized_response")
                break
            if response.get("warnings") or response["data"].get("warnings"):
                stats["status"] = "partial"
                stats["response_warnings"] = True
            if len(values) >= limit and hi - lo > 1:
                mid = (lo + hi) // 2
                queue.extend([(mid, hi), (lo, mid)] if not database else [(lo, mid), (mid, hi)])
                continue
            if values:
                stats.setdefault("first_retained_utc", iso(min(t for t, _ in values) // 10**9))
                stats["first_retained_utc"] = min(
                    stats["first_retained_utc"], iso(min(t for t, _ in values) // 10**9)
                )
                stats["last_retained_utc"] = max(
                    stats.get("last_retained_utc", ""), iso(max(t for t, _ in values) // 10**9)
                )
            if len(values) >= limit:
                gap(lo, hi, "line_limit")
            for series in streams:
                pod = series.get("stream", {}).get("pod", "")
                worker = (
                    anonymous(pod)
                    if not database and isinstance(pod, str) and POD.fullmatch(pod)
                    else None
                )
                for value in series["values"]:
                    stamp, line = value[:2]
                    ts = int(stamp)
                    if not lo * 10**9 <= ts < hi * 10**9:
                        continue
                    if worker:
                        match = SNAP.search(line)
                        label = aliases.get(match[1].lower()) if match else None
                        if label:
                            key = worker + " " + label
                            roster = stats.setdefault("worker_activity", {})
                            entry = roster.setdefault(
                                key,
                                {"lines": 0, "first_utc": iso(ts // 10**9), "last_utc": iso(ts // 10**9)},
                            )
                            entry["lines"] += 1
                            entry["first_utc"] = min(entry["first_utc"], iso(ts // 10**9))
                            entry["last_utc"] = max(entry["last_utc"], iso(ts // 10**9))
                    if len(line) > 262144:
                        stats["oversize_lines"] = stats.get("oversize_lines", 0) + 1
                        stats["status"] = "partial"
                        continue
                    if worker and stalls.active is not None:
                        if worker not in stall_streams:
                            stall_streams[worker] = stalls.Stream(stalls.active,worker + "-loki")
                        stall_streams[worker].feed(line, iso(ts // 10**9))
                    stats["matched_stream_lines"] += 1
                    yield iso(ts // 10**9) + " " + line

    stats["events"] = (
        database_lines(stream(), ids)
        if database
        else summarize(stream(), aliases, labels, "loki_workers")
    )
    if not stats["matched_stream_lines"] and stats["status"] == "ok":
        stats["status"] = "no_matching_history"
    return stats
