"""Everything Microsoft said about a failure this product could not classify, and which request it answered.

``note(error, site)`` at a site that records a failure without a proven cause. One bounded record per distinct error,
the first MAX_DISTINCT of a run: a ``provider_error_unclassified`` line (JSON) in the worker log, and
snapshots.extra_data.provider_errors (``flush``, when the provider turn ends) or jobs.result.provider_errors of a restore.
``note`` returns the record's id: a failure stored per item keeps it as ``providerError`` (REF), pointing into that list.

Codes, ids and headers are kept as Microsoft sent them. Never kept: tokens, URLs (the route is a template: no id, person
or file), query strings, headers not named here. Microsoft's own words can hold a name or an address: they are only under
the keys the record lists in ``mask``, at any depth, so a collector can drop those keys and keep the rest."""
from __future__ import annotations

import asyncio
import base64
import binascii
from collections import OrderedDict
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
import re
import traceback
from urllib.parse import unquote, urlsplit

import httpx

from shared import resource_progress

logger = logging.getLogger(__name__)

KEY = "provider_errors"
REF = "providerError"
MAX_DISTINCT = 20    # per run, like archive_sql: 80 KB of a snapshot row at most
MAX_BYTES = 4096     # per record: Docker splits a log line at 16 KiB
MASK = ("message", "stacktrace")
_DEEPER = ("innererror", "inner_error", "innerexception", "internalexception")
_INNER_DEPTH = 8
_RUNS_KEPT = 1000

_RUNS: OrderedDict = OrderedDict()   # snapshot or job id -> {"seen": {record id: record}, "unsaved": [record]}

_UNREADABLE = set()

_HEADERS = ("request-id", "client-request-id", "sprequestguid", "splogid", "x-ms-ags-diagnostic", "retry-after", "x-ms-throttle-scope",
            "x-ms-throttle-limit-percentage", "x-ms-throttle-information", "ratelimit-limit", "ratelimit-remaining",
            "ratelimit-reset", "x-ms-error-code", "x-ms-diagnostics", "x-msdavext_error")
_URL = re.compile(r"(?i)\bhttps?://[^\s\"'<>]+")
_SECRET = re.compile(r"(?i)\bBearer\s+[^\s\"',;]+|\beyJ[\w-]+\.[\w-]+(?:\.[\w-]*)?"
                     r"|\b(?:access_token|refresh_token|id_token|client_secret|client_assertion|assertion|password|tempauth|authkey"
                     r"|sig|signature|x-amz-[\w-]+)[\"']?\s*[=:]\s*[^\s&\"',;]+")
_ID = re.compile(r"[A-Za-z0-9_.,:=+/\-]{1,256}|19:[\w.@:\-]{1,256}")
# Only these words of a route are kept, everything else is {id}: an id, an address and a folder name look alike.
_WORDS = frozenset("""users me groups teams chats channels messages attachments hostedcontents mailfolders childfolders events
    calendar calendars calendarview instances contacts contactfolders photo drive drives items root children content thumbnails
    versions permissions shares driveitem sites lists columns contenttypes listitem delta getallmessages allmessages replies
    getallretainedmessages exportcontent threads posts conversations members owners planner plans buckets tasks details todo
    checklistitems linkedresources onenote notebooks sections sectiongroups pages resources admin exchange mailboxes folders
    exportitems createimportsession createuploadsession settings licensedetails subscribedskus organization directory deleteditems
    applications serviceprincipals devices oauth2 token personal $batch $value $count $ref _api _layouts _vti_bin web
    getfilebyid getfilebyserverrelativeurl getfilebyserverrelativepath getfolderbyserverrelativeurl getbytitle getbyid items fields
    versionhistory download.aspx renderlistdataasstream siteusers roleassignments""".split())
_OURS = ("shared", "httpx", "builtins", "__main__", "main")   # others' text can hold rows: a SQL error lists its parameters


def _text(value, limit):
    """Free text without URLs, tokens or control characters, cut at ``limit``."""
    text = re.sub(r"[\x00-\x1f\x7f\u2028\u2029]+", " ", str(value).encode("utf-8", "replace").decode())
    text = " ".join(_SECRET.sub("<secret>", _URL.sub("<url>", text)).split())
    return text if len(text) <= limit else text[:limit] + "..."


def _identifier(value):
    value = str(value)
    if _ID.fullmatch(value) and "://" not in value and not _SECRET.search(value):
        return value
    return "sha256:" + hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()


def _present(**fields):
    return {k: v for k, v in fields.items() if v not in (None, "", [], {})}


def _message(error):
    """Graph: a string. SharePoint: {"lang", "value"}."""
    message = error.get("message")
    return message.get("value") if isinstance(message, dict) else message


def _inner(error):
    """The whole innerError chain, outermost first: every code, type, id and date. Exchange nests its own exceptions in it
    as ``internalexception`` (read live 2026-12-22: the last one names the cause)."""
    out = []
    while len(out) < _INNER_DEPTH:
        error = next((v for k, v in error.items() if k.lower() in _DEEPER and isinstance(v, dict)), None)
        if not error:
            break
        level = {}
        for key, value in error.items():
            if isinstance(value, (dict, list)) and key != "message" or value in (None, ""):
                continue
            if key.lower() in MASK:
                level[key.lower()] = _text(_message(error) if key == "message" else value, 300)
            elif key == "code":
                level[key] = _text(value, 128)
            elif len(level) < 8 and re.fullmatch(r"[\w.\-]{1,40}", key) and re.fullmatch(r"[\w.:+`\-]{1,160}", str(value)):
                level[key] = str(value)
        out.append(level)
    return out


def _said(error):
    """{code, message, details, inner} of one error object, whatever its shape."""
    return _present(code=_text(error["code"], 128) if error.get("code") not in (None, "") else None,
                    message=_text(_message(error), 1000) if _message(error) else None,
                    details=[_text(d["code"], 128) for d in error.get("details") or ()
                             if isinstance(d, dict) and d.get("code")][:5] if isinstance(error.get("details"), list) else None,
                    inner=_inner(error))


def _items(body):
    """The distinct errors of single items in an answer that is a 200 as a whole (exportItems, $batch)."""
    found = {}
    rows = body.get("value") if isinstance(body.get("value"), list) else body.get("responses")
    for row in rows if isinstance(rows, list) else ():
        if not isinstance(row, dict):
            continue
        inside = row.get("body") if isinstance(row.get("body"), dict) else row
        error = inside.get("error") or inside.get("Error")
        if isinstance(error, dict):
            said = {**_present(status=row.get("status")), **_said(error)}
            entry = found.setdefault(json.dumps([said.get("status"), said.get("code"), said.get("inner")]), {**said, "count": 0})
            entry["count"] += 1
    return list(found.values())[:5]


def _body(answer):
    body = getattr(answer, "body", None)   # one answer of a $batch
    if body is None:
        try:
            body = answer.json()
        except (ValueError, httpx.StreamError):
            try:
                body = {"error": {"message": answer.text}}   # a gateway's page
            except httpx.StreamError:
                body = None   # a download refused before its body was read
    if not isinstance(body, dict):
        return {}, {}
    error = body.get("error") or body.get("odata.error") or body.get("Error")
    if isinstance(error, str):   # the sign-in service
        ids = {k: _identifier(body[k]) for k in ("trace_id", "correlation_id") if body.get(k)}
        return _said({"code": error, "message": body.get("error_description")}), ids
    if isinstance(error, dict):
        return _said(error), {}
    found = _present(items=_items(body))
    if not found and (getattr(answer, "status_code", None) or getattr(answer, "status", None) or 0) >= 400:
        found = {"message": _text(json.dumps(body, ensure_ascii=False), 1000)}   # a shape not known here
    return found, {}


def _headers(answer):
    headers = {str(k).lower(): v for k, v in dict(getattr(answer, "headers", None) or {}).items()}
    kept = {k: _text(headers[k], 400) for k in _HEADERS if headers.get(k)}
    challenge = re.findall(r'\b(error|claims)="([^"]*)"', str(headers.get("www-authenticate") or ""))
    if challenge:
        kept["www-authenticate"] = _text(" ".join(f"{k}={v}" for k, v in challenge), 400)
    return kept


def _route(path):
    out = []
    path = re.sub(r"\([^()]+\)", "({id})", unquote(path))
    for part in filter(None, path.split("/")):
        name, call, _ = part.rstrip(":").partition("(")
        known = name.lower().removeprefix("microsoft.graph.") in _WORDS
        word = name + (("({id})" if "{id}" in part else "()") if call else "") if known else "{id}"
        if word != "{id}" or out[-1:] != ["{id}"]:
            out.append(word)
    return "/" + "/".join(out)


def _app(headers):
    """Which of our apps asked: its 1-based place in the pool. The token is read here and goes nowhere."""
    from shared.multi_app_manager import multi_app_manager
    part = str(headers.get("Authorization") or "").partition(".")[2].partition(".")[0]
    try:
        appid = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))).get("appid")
    except (ValueError, binascii.Error, AttributeError):
        return None
    return next((n for n, app in enumerate(multi_app_manager.apps, 1) if app.client_id == appid), None)


def _request(answer, asked):
    method, url = asked or (None, None)
    app = None
    sent = getattr(answer, "_request", None)   # .request raises when there is none
    if sent is not None:
        method, url, app = sent.method, str(sent.url), _app(sent.headers)
    if not url:
        return _present(method=method)
    parts = urlsplit(str(url))
    host = parts.hostname or "graph.microsoft.com"
    if host.endswith((".sharepoint.com", ".sharepoint.us")):
        host = "sharepoint_my" if "-my." in host else "sharepoint"
    else:
        host = {"graph.microsoft.com": "graph", "login.microsoftonline.com": "login"}.get(host, "other")
    version, _, rest = parts.path.lstrip("/").partition("/")
    versioned = version in ("v1.0", "beta")
    return _present(method=method, host=host, version=version if versioned else None,
                    route=_route(rest if versioned else parts.path), app=app)


def _chain(error):
    """The error and those it was raised from or while handling (``from None`` only hides them in a traceback)."""
    out = []
    while isinstance(error, BaseException) and len(out) < 8 and not any(error is seen for seen in out):
        out.append(error)
        error = error.__cause__ or error.__context__
    return out


def _frames(error):
    """Where in our code, innermost last."""
    stack = (list(traceback.walk_tb(error.__traceback__)) if error is not None and error.__traceback__
             else list(traceback.walk_stack(None))[::-1])
    ours = [(frame.f_code, line) for frame, line in stack if frame.f_code.co_filename != __file__
            and not re.search(r"/lib/python|site-packages|^<", frame.f_code.co_filename)]
    return [f"{os.path.basename(code.co_filename)}:{line} {code.co_name}" for code, line in ours[-6:]]


def _answer_of(chain):
    """(the error that carries Microsoft's answer, that answer). Not another request's, met on the way to this one."""
    status = getattr(chain[0], "status_code", None)
    for error in chain:
        answer = getattr(error, "answer", None)
        answer = getattr(error, "response", None) if answer is None else answer
        if answer is not None and status in (None, getattr(answer, "status_code", None)):
            return error, answer
    return None, None


def _size(record):
    return len(json.dumps(record, ensure_ascii=False).encode())


def _fit(record):
    """Free text goes first and the message last; a code or an id never."""
    inner, error = record.get("inner") or [], record.get("error") or {}

    def drop(rows, key):
        for row in rows:
            row.pop(key, None)
    for cut in (lambda: drop(inner, "stacktrace"), lambda: record.update(items=record["items"][:2]) if "items" in record else None,
                lambda: drop([error], "message"), lambda: error.update(frames=error["frames"][-2:]) if "frames" in error else None,
                lambda: drop(inner, "message")):
        if _size(record) <= MAX_BYTES:
            return record
        cut()
    while _size(record) > MAX_BYTES and len(record.get("message") or "") > 3:
        record["message"] = record["message"][:len(record["message"]) * 3 // 4].rstrip(".") + "..."
    return record


def describe(source, *, site, request=None, **ids):
    """The record of ``source``: an exception, an httpx.Response, one answer of a $batch (``request``: its method and URL),
    or the error object of a single item. ``ids``: what it belonged to."""
    error = answer = None
    said, headers = {}, {}
    chain = _chain(source)
    if chain:
        error, answer = _answer_of(chain)
    elif isinstance(source, (dict, str)):
        said = _said(source if isinstance(source, dict) else {"message": source})
    else:
        answer = source
    top = chain[0] if chain else None
    if answer is not None:
        said, headers = _body(answer)
        headers = {**_headers(answer), **headers}
    elif top is not None:   # an error that kept only the codes
        said = _present(code=_text(top.code, 128) if getattr(top, "code", None) else None,
                        inner=[{"code": _text(top.inner_code, 128)}] if getattr(top, "inner_code", None) else None)
        headers = _present(**{"request-id": getattr(top, "request_id", None), "retry-after": getattr(top, "retry_after", None)})
    target = next((t for e in chain if (t := getattr(e, "target_diagnostics", None))), None) or {}
    stage = next((s for e in chain if (s := getattr(e, "stage", None))), None)
    status = getattr(answer, "status_code", None) or getattr(answer, "status", None) or getattr(top, "status_code", None)
    asked = {**_request(answer, request), **_present(
        stage=target.get("lookup_stage") or target.get("target_stage") or stage, rule=target.get("rejection_rule"))}
    try:
        elapsed = round(answer.elapsed.total_seconds() * 1000)
    except (AttributeError, RuntimeError):   # not closed yet
        elapsed = None
    entry = resource_progress.current()
    frames = _frames(error or top)
    ours = _present(type=type(top).__name__ if top else None, chain=[type(e).__name__ for e in chain] if len(chain) > 1 else None,
                    message=_text(top, 300) if top and type(top).__module__.split(".")[0] in _OURS else None, frames=frames)
    record = _present(
        site=site, status=status, **said, headers=headers, request=asked, attempt=getattr(error or top, "attempts", None),
        elapsedMs=elapsed, error=ours, resource=_present(**{
            "type": entry and entry.type, "snapshot": entry and entry.snapshot, "partition": entry and entry.partition,
            "work": entry and entry.key, **{k: _identifier(v) for k, v in ids.items() if v not in (None, "")}}))
    # One answer passes several sites on its way up (folder, degraded reason, turn): the first names it.
    same = [status, said.get("code"), [[i.get("code"), i.get("type")] for i in said.get("inner") or ()], asked,
            [[i.get("code"), i.get("status")] for i in said.get("items") or ()],
            None if answer is not None else [site, ours.get("type"), frames[-1:]]]
    record_id = hashlib.sha256(json.dumps(same, default=str).encode()).hexdigest()[:12]
    return _fit({"id": record_id, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **record, "mask": list(MASK)})


def _waits(source):
    """A throttle is classified: it is waited out and asked again."""
    from shared.provider_admission import ProviderDeferred
    if isinstance(source, (ProviderDeferred, asyncio.CancelledError)):
        return True
    for error in _chain(source)[:1] or [source]:
        answer = getattr(error, "response", None) or error
        status = getattr(answer, "status_code", None) or getattr(answer, "status", None)
        headers = getattr(answer, "headers", None) or {}
        if status == 429 or status == 503 and (getattr(error, "retry_after", None) or headers.get("Retry-After")):
            return True
    return False


def note(source, site, *, snapshot=None, request=None, **ids):
    """Record ``source`` for the running resource (or ``snapshot``, or the restore job). The id of its record, new or already
    in the run's list; None when there is nothing to say, the cause is a throttle or the list is full. Never fails its caller."""
    try:
        if source is None or _waits(source):
            return None
        entry = resource_progress.current()
        run = str(snapshot or (entry.snapshot if entry else "") or "")
        if run:
            ids.setdefault("snapshot", run)
        else:
            from shared.restore_passes import current_job_id
            run = str(current_job_id() or "")
            ids.setdefault("job", run)
        kept = _RUNS.setdefault(run, {"seen": {}, "unsaved": []})
        _RUNS.move_to_end(run)
        while len(_RUNS) > _RUNS_KEPT:
            _RUNS.popitem(last=False)
        record = describe(source, site=site, request=request, **ids)
        if record["id"] in kept["seen"]:
            return record["id"]
        if len(kept["seen"]) >= MAX_DISTINCT:
            return None
        kept["seen"][record["id"]] = record
        kept["unsaved"].append(record)
        logger.warning("provider_error_unclassified %s", json.dumps(record, ensure_ascii=False))
        return record["id"]
    except Exception as exc:
        if (site, type(exc)) not in _UNREADABLE:   # once: this must not storm either
            _UNREADABLE.add((site, type(exc)))
            logger.warning("provider_error_unreadable site=%s error=%s", site, type(exc).__name__)
        return None


def ref(record_id):
    """What an item's stored failure gets: {REF: id}, or nothing."""
    return {REF: record_id} if record_id else {}


def noted(run):
    """The records of a snapshot or restore job that this process has seen."""
    return list((_RUNS.get(str(run)) or {"seen": {}})["seen"].values())


_SAVE = f"""UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{{}}'::jsonb) || jsonb_build_object('{KEY}', (
    SELECT jsonb_agg(e ORDER BY n) FROM (SELECT e, n FROM (SELECT DISTINCT ON (e ->> 'id') e, n FROM jsonb_array_elements(
        COALESCE(extra_data::jsonb -> '{KEY}', '[]'::jsonb) || CAST(:new AS jsonb)) WITH ORDINALITY t(e, n)
        ORDER BY e ->> 'id', n) once ORDER BY n LIMIT :cap) first)))::json
    WHERE id = CAST(:sid AS uuid)"""


async def flush(session_factory, snapshot_id):
    """Add this process's new records to the snapshot's first MAX_DISTINCT. A failed write is tried again by the next
    turn's; it never fails the caller."""
    kept = _RUNS.get(str(snapshot_id))
    if not kept or not kept["unsaved"]:
        return
    new = list(kept["unsaved"])
    try:
        from sqlalchemy import text
        async with asyncio.timeout(10), session_factory() as session:
            await session.execute(text("SET LOCAL lock_timeout = '5s'"))
            await session.execute(text(_SAVE), {"sid": str(snapshot_id), "new": json.dumps(new), "cap": MAX_DISTINCT})
            await session.commit()
        kept["unsaved"] = [r for r in kept["unsaved"] if r not in new]
    except Exception as exc:
        logger.warning("provider_error_not_stored snapshot=%s records=%d error=%s", snapshot_id, len(new), type(exc).__name__)
