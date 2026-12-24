"""Opt-in (--stack-dump): the ONE action that is not read-only.

Sends SIGUSR1 to the backup-worker process in each worker container. The backend (731bba0e to de18e14b) handles SIGUSR1 by printing
every asyncio task with the frames it is parked on to its own log and keeps running. Two samples about
20 s apart tell a moving task from a stuck one. Only file:line:function, coroutine names and an
anonymous task key leave this module.
"""

import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import review
import workers

NS = review.NS
GAP_S, SETTLE_S, SAMPLES = 20, 6, 2
# Runs inside the worker container with its own Python. Picks the worker process by /proc cmdline
# (never a name-pattern kill): the backup-worker main.py if present, else PID 1 when PID 1 is Python.
FIND = r"""
import os, signal
def cmd(p):
    try:
        return open('/proc/%s/cmdline' % p, 'rb').read().split(b'\0')
    except OSError:
        return []
def worker(c):
    return any(a.endswith(b'backup-worker/main.py') for a in c)
pids = sorted((int(p) for p in os.listdir('/proc') if p.isdigit() and worker(cmd(p))))
first = cmd(1)
if not pids and first and os.path.basename(first[0]).startswith(b'python'):
    pids = [1]
def caught(p):
    try:
        mask = [l.split()[1] for l in open('/proc/%s/status' % p) if l.startswith('SigCgt:')][0]
        return bool(int(mask, 16) & (1 << (signal.SIGUSR1 - 1)))
    except (OSError, IndexError, ValueError):
        return False
if not pids:
    print('no_worker_process')
elif not caught(pids[0]):
    print('handler_not_installed')   # default SIGUSR1 action would terminate: never send
else:
    os.kill(pids[0], signal.SIGUSR1)
    print('sent', pids[0], 'pid1' if pids[0] == 1 else 'not_pid1')
"""
HEAD = re.compile(r"asyncio task dump: (\d+) tasks")
TASK = re.compile(r"^--- (\S{1,200}) (.*)$")
TYPES = (("USER_CHATS", ("chat", "teams")), ("USER_ARCHIVE", ("archive",)), ("USER_MAIL", ("mail",)),
         ("USER_ONEDRIVE", ("onedrive", "drive")), ("SHAREPOINT_SITE", ("sharepoint", "site")),
         ("USER_CALENDAR", ("calendar",)), ("USER_CONTACTS", ("contact",)))


def kind(task, frames):
    text = (task + " " + " ".join(frames)).lower()
    return next((t for t, words in TYPES if any(w in text for w in words)), "other")


def signal_one(k, pod):
    for python in ("python", "python3"):
        data, state = workers.command(k + ["-n", NS, "exec", pod, "-c", "backup-worker", "--", python, "-c", FIND], 20)
        if state == "ok":
            words = data.decode(errors="replace").split()
            return {"status": "sent" if words[:1] == ["sent"] else (words[:1] or ["no_output"])[0],
                    "pid1": words[2:3] == ["pid1"]}
        if state not in ("unavailable", "not_found"):
            break
    return {"status": "exec_" + state}


def parse(text):
    """Task dumps in kubectl --timestamps output -> [{utc, tasks:[{task, coroutine, type, frames}]}]."""
    dumps, cur, task = [], None, None
    for raw in text.splitlines():
        stamp, _, line = raw.partition(" ")
        m = HEAD.search(line)
        if m:
            cur = {"utc": workers.zulu(stamp), "declared_tasks": int(m[1]), "tasks": []}
            dumps.append(cur)
            task = None
            continue
        if cur is None:
            continue
        m = TASK.match(line)
        if m:
            coro = review.CORO.search(m[2])
            task = {"task": review.anon(m[1])[:12], "coroutine": coro[1] if coro else None, "frames": []}
            if len(cur["tasks"]) < 2000:
                cur["tasks"].append(task)
            continue
        f = review.FRAME.search(line)
        if f and task is not None:
            if len(task["frames"]) < 60:
                task["frames"].append("%s:%s:%s" % (f[1], f[2], f[3]))
            continue
        if line.startswith("Stack for <Task"):
            continue
        if task is not None and line.strip():
            cur, task = None, None      # first unrelated line ends the dump
    for d in dumps:
        for t in d["tasks"]:
            t["type"] = kind(t["coroutine"] or "", t["frames"])
    return dumps


def collect(k, names):
    pods = sorted(p for p in names if workers.POD.fullmatch(p))
    allowed = review.can_i(k, "create", "pods", NS, "exec")
    if allowed != "yes":
        print("Stack dump skipped: this identity may not exec into worker pods (" + allowed + ").", flush=True)
        return {"status": "exec_" + allowed, "note": "no signal sent; rest of the collection unaffected"}
    result = {"status": "ok", "samples": [], "gap_s": GAP_S}
    for n in range(1, SAMPLES + 1):
        if n > 1:
            time.sleep(GAP_S)
        sent_at = time.time() - 1
        print("Stack dump sample %d of %d: signalling %d workers..." % (n, SAMPLES, len(pods)), flush=True)
        with ThreadPoolExecutor(max_workers=4) as pool:
            sent = dict(zip(pods, pool.map(lambda p: signal_one(k, p), pods)))
        time.sleep(SETTLE_S)
        sample = {"utc": workers.iso(sent_at), "workers": {}}
        for pod in pods:
            row = dict(sent[pod])
            if row["status"] == "sent":
                data, state = workers.command(k + ["-n", NS, "logs", pod, "-c", "backup-worker", "--timestamps=true",
                                                   "--since-time=" + workers.iso(sent_at), "--limit-bytes=16777216"], 40)
                row["log_status"] = state
                dumps = parse((data or b"").decode("utf-8", errors="replace"))
                row["dumps_found"] = len(dumps)
                if dumps:
                    row.update(dumps[-1])
            sample["workers"][names[pod]] = row
        result["samples"].append(sample)
    result["summary"] = summarize(result["samples"])
    return result


def summarize(samples):
    """Per worker and task: same innermost frame in both samples (parked) or moved; grouped by type."""
    if len(samples) < 2:
        return {}
    out, grouped = {}, Counter()
    first, last = samples[0]["workers"], samples[-1]["workers"]
    for worker, row in last.items():
        before = {(t["task"], t["coroutine"]): t["frames"] for t in (first.get(worker) or {}).get("tasks", [])}
        tasks = []
        for t in row.get("tasks", []):
            prev = before.get((t["task"], t["coroutine"]))
            state = "new" if prev is None else "same_frame_both_samples" if prev == t["frames"] else "moved"
            inner = t["frames"][-1] if t["frames"] else "-"
            grouped[(t["type"], state, inner)] += 1
            tasks.append({"task": t["task"], "type": t["type"], "state": state, "innermost": inner})
        out[worker] = tasks
    return {"per_worker": out, "grouped": [{"type": a, "state": b, "innermost": c, "tasks": n}
                                           for (a, b, c), n in grouped.most_common(300)]}


if __name__ == "__main__":
    sample = ('2026-12-18T01:00:00Z asyncio task dump: 2 tasks\n'
              '2026-12-18T01:00:00Z --- Task-3 <coroutine object _backup_user_chats at 0x7f>\n'
              '2026-12-18T01:00:00Z Stack for <Task pending name=\'Task-3\'> (most recent call last):\n'
              '2026-12-18T01:00:00Z   File "main.py", line 10, in _backup_user_chats\n'
              '2026-12-18T01:00:00Z   File "main.py", line 7, in _wait_graph_slot\n'
              '2026-12-18T01:00:00Z --- Task-4 <coroutine object run at 0x7f>\n'
              '2026-12-18T01:00:00Z INFO unrelated line\n')
    d = parse(sample)
    assert d[0]["declared_tasks"] == 2 and len(d[0]["tasks"]) == 2, d
    assert d[0]["tasks"][0]["frames"] == ["main.py:10:_backup_user_chats", "main.py:7:_wait_graph_slot"], d
    assert d[0]["tasks"][0]["type"] == "USER_CHATS" and d[0]["tasks"][1]["type"] == "other", d
    s = summarize([{"workers": {"w": d[0]}}, {"workers": {"w": d[0]}}])
    assert s["per_worker"]["w"][0]["state"] == "same_frame_both_samples", s
    print("stack_dump self-check ok")
