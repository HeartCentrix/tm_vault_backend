"""Current resource limits, readiness and worker warning events only."""

import re
from collections import Counter
import workers


def fields(columns):
    return "jsonpath={range .items[*]}" + '{"\\t"}'.join("{." + s + "}" for s in columns) + '{"\\n"}{end}'


def pod_health(k, names):
    # Only scheduling status and cpu/memory quantities. No environment, command or volume settings.
    container = 'spec.containers[?(@.name=="backup-worker")].resources.'
    status = 'status.containerStatuses[?(@.name=="backup-worker")].'
    cols = [
        "metadata.name",
        "status.phase",
        "status.startTime",
        status + "ready",
        status + "lastState.terminated.reason",
        status + "lastState.terminated.finishedAt",
        status + "lastState.terminated.exitCode",
        status + "state.waiting.reason",
        container + "requests.cpu",
        container + "limits.cpu",
        container + "requests.memory",
        container + "limits.memory",
    ]
    data, state = workers.command(
        k + ["-n", "itops", "get", "pods", "-l", workers.SELECTOR, "-o", fields(cols)]
    )
    result = {"status": state, "workers": {}}
    states = set(
        "Pending Running Succeeded Failed Unknown OOMKilled Completed Error ContainerCreating ImagePullBackOff ErrImagePull CrashLoopBackOff Evicted NodeLost ContainerStatusUnknown".split()
    )
    for line in (data or b"").decode(errors="replace").splitlines():
        parts = line.split("\t")
        if len(parts) != len(cols) or parts[0] not in names:
            continue
        out = {}
        for i, key in enumerate(
            (
                "name",
                "phase",
                "started_utc",
                "ready",
                "exit",
                "exit_utc",
                "exit_code",
                "waiting",
                "cpu_request",
                "cpu_limit",
                "memory_request",
                "memory_limit",
            )
        ):
            x = parts[i]
            if not i or not x:
                continue
            if (
                (i in (1, 4, 7) and x in states)
                or (i in (2, 5) and re.fullmatch(r"20\d\d-\d\d-\d\dT\d\d:\d\d:\d\dZ", x))
                or (i == 3 and x in ("true", "false"))
                or (i >= 8 and re.fullmatch(r"\d{1,16}(?:\.\d+)?(?:[KMGTP]i?|m|n|u)?", x))
                or (i == 6 and re.fullmatch("[0-9]{1,5}", x))
            ):
                out[key] = x
            else:
                out[key] = "other"
        result["workers"][names[parts[0]]] = out
    if state == "ok" and not result["workers"]:
        result["status"] = "no_worker_status"
    ec = ["involvedObject.name", "reason", "count", "firstTimestamp", "lastTimestamp", "eventTime"]
    data, state = workers.command(
        k
        + [
            "-n",
            "itops",
            "get",
            "events",
            "--field-selector",
            "involvedObject.kind=Pod,type=Warning",
            "-o",
            fields(ec),
        ]
    )
    result["warning_status"] = state
    counts = Counter()
    for line in (data or b"").decode(errors="replace").splitlines():
        parts = line.split("\t")
        if len(parts) != 6 or not workers.POD.fullmatch(parts[0]):
            continue
        name, reason, n, first, last, event = parts
        when = last or event
        if not re.fullmatch(r"20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z", when) or when < workers.iso(
            workers.START
        ):
            continue
        if reason not in (
            "Evicted",
            "Unhealthy",
            "BackOff",
            "FailedScheduling",
            "FailedMount",
            "Failed",
            "Killing",
            "FailedKillPod",
            "NodeNotReady",
            "FailedCreatePodSandBox",
            "OOMKilling",
        ):
            reason = "other"
        counts[names.get(name, "former-worker") + " " + reason + " " + when] = (
            int(n) if re.fullmatch("[0-9]{1,10}", n) else 1
        )
    result["warnings"] = dict(counts)
    return result


def loki_history(k, end, aliases, labels, ids):
    """One recognized Loki service in the current context. A denial stops this route."""

    def unavailable(state):
        return {name: {"status": state} for name in ("loki_workers", "loki_database")}

    if not k:
        return unavailable("no_context")
    fields = 'jsonpath={range .items[*]}{.metadata.name}{"\\t"}{range .spec.ports[*]}{.port}{":"}{.name}{" "}{end}{"\\n"}{end}'
    data, state = workers.command(
        k
        + [
            "-n",
            "monitoring",
            "get",
            "services",
            "-l",
            "app.kubernetes.io/name in (loki,loki-gateway)",
            "-o",
            fields,
        ],
        10,
    )
    if state != "ok":
        return unavailable(state)
    candidates = set()
    for line in data.decode(errors="replace").splitlines():
        name, _, ports = line.partition("\t")
        if not re.fullmatch(r"(?:[a-z0-9-]+-)?loki(?:-gateway|-read|-query-frontend)?", name):
            continue
        gateway = name.endswith("-gateway")
        for value in ports.split():
            num, _, port = value.partition(":")
            if num == ("80" if gateway else "3100") and (
                not port or re.fullmatch("[a-z][a-z0-9-]{0,14}", port)
            ):
                candidates.add((0 if gateway else 1, name + ":" + (port or num)))
    if not candidates:
        return unavailable("no_matching_service")
    rank, service = min(candidates)
    if sum(p == rank for p, _ in candidates) != 1:
        return unavailable("ambiguous_service")
    grant, state = workers.command(
        k + ["-n", "monitoring", "auth", "can-i", "get", "services/" + service, "--subresource=proxy"], 10
    )
    if state != "ok" or grant.strip() != b"yes":
        return unavailable("permission_denied" if state == "permission_denied" else "access_unconfirmed")
    result = {}
    for name in ("loki_workers", "loki_database"):
        try:
            report = workers.loki(k, service, end, aliases, labels, ids, database=name == "loki_database")
        except Exception:
            report = {"status": "parser_error"}
        result[name] = report
        if report.get("stop_reason") in ("permission_denied", "access_unavailable"):
            result.setdefault("loki_database", {"status": report["stop_reason"], "not_retried": True})
            break
    return result
