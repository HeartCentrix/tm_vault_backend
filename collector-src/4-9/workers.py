"""Bounded reads of the two TM worker pools. All raw lines stay in memory."""

import datetime as dt
import json
import re
import subprocess
import threading
import log_evidence
import time

from incident import anonymous
from log_evidence import INTERESTING, database_lines
from worker_summary import summarize, SNAP, utc
import ours
import review

# Replaced at start-up by the review window (current rollout or the last 24 h, whichever is earlier).
START = int(dt.datetime(2026, 12, 14, 20, tzinfo=dt.timezone.utc).timestamp())
SELECTOR = ours.WORKERS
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
                ours.PODS.setdefault(name, "backup-worker-heavy" if name.startswith("backup-worker-heavy-") else "backup-worker")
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
