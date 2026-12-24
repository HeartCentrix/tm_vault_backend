"""What belongs to TM Vault, in one place, and the last filter in front of everything that is written or printed.

Where the entries come from (the backend repository's Kubernetes files for this installation, the same in builds 731bba0e, 016ed26c, 4b24f41d and de18e14b):
  NAMESPACE, STACK, APPS        20-rabbitmq, 21-redis, 30-migrate-job, 40-services, 50-workers, 60-frontend: every workload carries app=<name> and stack=tmvault
  CONFIGMAP                     10-configmap.yaml
  DATABASE, ROLE                10-configmap.yaml: DB_NAME, DB_USERNAME
  POOLER, CLUSTER, DATABASE_NAMESPACE   10-configmap.yaml: DB_HOST, DB_DIRECT_HOST; 07-pooler.yaml: the pooler object and the cluster it names
The database server is shared with other databases: only DATABASE is read. The object store has no workload in these files, so it is not looked for.
What cannot be attributed with certainty is not ours: it is not read, or dropped in memory at once. Other pods leave one number, nothing else."""

import ast
import os
import pkgutil
import re
from functools import lru_cache

import product_words

NAMESPACE, DATABASE_NAMESPACE = "itops", "databases"
STACK = "stack=tmvault"
WORKERS = "app in (backup-worker,backup-worker-heavy)"      # the names are TM Vault's own: used for clusters whose pods do not carry STACK yet
OTHERS = "stack!=tmvault,app notin (backup-worker,backup-worker-heavy)"
APPS = frozenset("""backup-worker backup-worker-heavy restore-worker discovery-worker chat-export-worker azure-workload-worker enrichment-worker auth-service tenant-service
resource-service job-service snapshot-service dashboard-service alert-service backup-scheduler graph-proxy delta-token progress-tracker audit-service search-service
report-service api-gateway tmvault-frontend tmvault-redis tmvault-rabbitmq tmvault-migrate""".split())
CONTAINERS = APPS | {"redis", "rabbitmq", "migrate", "frontend"}
CONFIGMAP = "tmvault-config"
DATABASE, ROLE = "tmvault_prod", "tmvault"
POOLER, CLUSTER = "tmvault-pooler-rw", "postgres-ha"

PODS = {}       # the pods of this run that are ours: {pod name: app}
REPLACED = [0]  # words the last filter took out; anything above 0 is a gap in a section
REQUEST_IDS = set()


def app_of(name):
    """The TM Vault app of a pod name in NAMESPACE, or None. A pod that is gone counts when a Deployment of ours, seen now, would have named it so: a namespace holds
    a Deployment name once, so nobody else can own it."""
    if name in PODS:
        return PODS[name]
    m = re.fullmatch(r"([a-z0-9-]+?)-[a-z0-9]{8,10}-[a-z0-9]{5}", name or "")
    return m[1] if m and m[1] in PODS.values() else None


def database_object(kind, name):
    """The TM Vault pooler or database cluster an event in DATABASE_NAMESPACE is about, or None."""
    if (kind in ("Cluster", "Pooler", "Deployment") and name in (POOLER, CLUSTER)) or (kind == "Pod" and re.fullmatch(CLUSTER + r"-\d{1,3}", name)):
        return CLUSTER if name.startswith(CLUSTER) else POOLER
    return POOLER if kind == "Pod" and re.fullmatch(POOLER + r"-[a-z0-9]{8,10}-[a-z0-9]{5}", name) else None


# --------------------------------------------------------------------------- the last filter

# Words of Kubernetes, PostgreSQL, Microsoft's error codes and file types that are not in the backend's code. Names of people, customers and apps are never added here.
EXTRA = """oom killed crash loop back off pull evicted unhealthy scheduling scheduled preempted sandbox unknown terminating succeeded burstable guaranteed effort kubectl kubernetes nodes
probe killing node ready mount fs disk pressure daemon exceeded grace period volume started created scaling replica set
relation tuple transactionid virtualxid advisory extend frozenid locktype granted exclusive share sharelock rowexclusivelock lwlock client backend bufferpin extension ipc
debian ubuntu alpine gcc wal pgbouncer cnpg reltuples pg statio sysname toast btree gin autovacuum vacuum analyze huge jit nestloop hashjoin partitionwise
malformed forbidden denied unauthorized gone locked invalid argument bad gateway mailbox moved concurrency quota violation corrupt syntax recoverable discovery holds versions purges substrate
appointment contact task note sticky journal configuration quick step skype teams rss conversation action settings adaptive thumbnail hero receipt codesnippet announcement audits calendar logging mime
docx xlsx pptx pdf doc xls ppt csv txt png jpg jpeg gif zip msg eml mp html htm xml json loop fluid whiteboard aspx one vsdx heic mov wav bak tmp dat log
ascii utf monotonic mib gib kib ki mi gi kb mb gb tb ms min max avg pct""".split()
UNIT = r"\d+(?:ms|s|m|h|d|n|u|k|x|KB|kB|MB|GB|TB|Ki|Mi|Gi|Ti|MiB|GiB|KiB|N|th|st|nd|rd)"
PART = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
MASKED = re.compile(r"(?=[0-9a-f]*\d)[0-9a-f]{6,64}")
PLAIN = re.compile(r"[\d\s.,:;TZ+%/|()\[\]{}<>=_*?&~!#'\"-]*|(?:u|c|f-u|l|chat|site|lib)-[0-9a-f]{4,64}")
UUID = re.compile(r"(?<![0-9a-fA-F])[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}(?![0-9a-fA-F])")
TOKEN = re.compile(UUID.pattern + r"|\w+")
SHAPES = ((re.compile(r"\b19:[\w.@:=-]{4,300}"), "[chat]"), (re.compile(r"[\w.%+'-]+@[\w-]+(?:\.[\w-]+)*"), "[address]"),
          (re.compile(r"(?i)\b(?:https?|wss?|ftp|postgres(?:ql)?|amqps?|redis)://[^\s\"'<>\])]*"), "[url]"),
          (re.compile(r"(?<![\w.])\d{1,3}(?:\.\d{1,3}){3}(?![\w.])"), "[ip]"), (re.compile(r"(?<![\w:])(?:[0-9a-fA-F]{1,4}:){4,7}[0-9a-fA-F]{1,4}(?![\w:])"), "[ip]"))
_words = set()


def words():
    """The backend's own vocabulary and the collector's (its string literals and names; comments are not in it)."""
    if not _words:
        _words.update(product_words.WORDS, EXTRA, (w.lower() for a in APPS | CONTAINERS for w in a.split("-")))
        home = pkgutil.get_importer(os.path.dirname(os.path.abspath(__file__)))      # this folder, or the ZIP
        for module in pkgutil.iter_modules([os.path.dirname(os.path.abspath(__file__))]):
            if module.name.startswith("test_") or module.name == "product_words":
                continue
            for node in ast.walk(ast.parse(home.find_spec(module.name).loader.get_source(module.name))):
                for value in (getattr(node, key, None) for key in ("value", "name", "id", "attr", "arg")):
                    if isinstance(value, str):
                        _words.update(w.lower() for w in PART.findall(value))
    return _words


@lru_cache(65536)
def known(token):
    """A number, a masked key, or made only of words of TM Vault's own code."""
    if re.fullmatch(r"[\d_]+", token) or MASKED.fullmatch(token) or re.fullmatch(UNIT, token):
        return True
    return token.isascii() and all(len(p) == 1 or p.lower() in words() for p in PART.findall(token))


def _token(m):
    if UUID.fullmatch(m[0]):
        return m[0] if m[0].lower() in REQUEST_IDS else "[id]"
    if known(m[0]):
        return m[0]
    REPLACED[0] += 1
    return "[w]"


@lru_cache(65536)
def _text(value):
    for shape, name in SHAPES:
        value = shape.sub(name, value)
    return TOKEN.sub(_token, value)


def text(value):
    """Any text on its way out: addresses, links, ids and every word that TM Vault's code does not contain are replaced."""
    return value if PLAIN.fullmatch(value) else _text(value)


def page(value):
    """text(), for the first page and the screen."""
    return text(value)


def _request_ids(value, named=False):
    if isinstance(value, dict):
        for key, item in value.items():
            _request_ids(item, named or "request_id" in str(key) or str(key) == "provider_requests")
            if named and UUID.fullmatch(str(key)):
                REQUEST_IDS.add(str(key).lower())
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            _request_ids(item, named)
    elif named and isinstance(value, str) and UUID.fullmatch(value):
        REQUEST_IDS.add(value.lower())


def _clean(value):
    if isinstance(value, dict):
        return {text(key) if isinstance(key, str) else key: _clean(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_clean(item) for item in (sorted(value, key=str) if isinstance(value, set) else value)]
    return text(value) if isinstance(value, str) else value if value is None or isinstance(value, (bool, int, float)) else text(str(value))


def clean(value):
    """A whole result, before it is written or read by the page writer. Microsoft's request ids stay (they are masked earlier with --mask-request-ids)."""
    _request_ids(value)
    _text.cache_clear()
    return _clean(value)


# --------------------------------------------------------------------------- free text: a log line, a run's reason

SMALL = frozenset("a an and at after before by for from in is not no of on or the to with Traceback".split())
COUNTED = frozenset("items item files file folders folder chats chat messages message attachments attachment requests pages events seconds bytes rows threads posts users Forbidden Unauthorized Gone Locked Conflict".split())
# Short messages, messages the backend puts together from pieces, and fixed texts of HTTP, PostgreSQL and the libraries.
FIXED = """mail folder|did not run|held back|HTTP Request|most recent call last|attachments unresolved|hosted content unresolved|items unresolved|chats incomplete|message enumeration incomplete|changed during capture|not read completely|Not Found|Bad Request|Client error
Server error|for url|Too Many Requests|Service Unavailable|Gateway Timeout|Bad Gateway|Internal Server Error|Unauthorized for url|lock timeout|statement timeout|deadlock detected|connection was closed in the middle
middle of operation|connection reset|connection refused|timed out|no space left on device|too many open files|too many clients|out of memory|folder items|without progress|turn stalled|lease expired|message attachment persist failed"""
WORD = re.compile(r"(?<![\w\[])[^\W\d_]\w*(?:['-][^\W\d_]\w*)*(?![\w\]])")


_fixed = {pair for line in re.split(r"[|\n]", FIXED.lower()) for pair in zip(line.split(" "), line.split(" ")[1:])}


def phrases(value):
    """Free text keeps a word only inside a run of three or more words that follow each other in TM Vault's own messages (or a pair of FIXED), so a name made of ordinary
    words does not pass either."""
    found = list(WORD.finditer(value))
    keep, run = set(), []
    for a, b in zip(found, found[1:] + [None]):
        run.append(a)
        near = b is not None and value[a.end():b.start()] in (" ", "/")
        if near and (a[0].lower(), b[0].lower()) in _fixed:
            keep |= {a.start(), b.start()}
        if not near or b[0] not in product_words.NEXT.get(a[0], ()) and (a[0].lower(), b[0].lower()) not in _fixed:
            keep |= {m.start() for m in run} if len(run) > 2 else set()
            run = []
    out, last = [], 0
    for m in found:
        w, before, behind = m[0], value[:m.start()].rstrip(" "), value[m.end():m.end() + 1]
        compound = "_" in w or (len(w) > 2 and w.isupper()) or len(PART.findall(w)) > 1
        ok = m.start() in keep or w in SMALL or len(w) == 1 or (known(w) and (compound or behind == "=" or value[m.end():m.end() + 2] == '":' or before[-1:] == "=" or (w in COUNTED and before[-1:].isdigit())))
        out += [value[last:m.start()], w if ok and known(w) else "[w]"]
        last = m.end()
    return "".join(out) + value[last:]
