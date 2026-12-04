"""Every read of a chat blob object (a chat_blob_objects row / captured content descriptor) opens
its store through shared.chat_capture_storage.open_chat_blob_store, which routes a row linking a
stored OneDrive file to that resource's shard. A reader opening the default store directly would
miss linked bytes. A new reader fails this test until it uses the helper."""
import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
READS = {"download_stream", "get_properties", "download_blob", "get_blob_properties", "download"}
# The container of a chat blob row / descriptor, as readers spell it.
CHAT_CONTAINER = re.compile(r'\b(meta|metadata|captured|data)\[["\']container["\']\]|\bcontent\.container\b|\bobj\.container\b')
HELPER = "open_chat_blob_store"
# Readers known to open chat blob rows (must stay routed).
KNOWN = {
    "shared/chat_capture_storage.py": {"verify_catalogue_content"},
    "shared/chat_catalogue_dr.py": {"replicate_catalogue_snapshot"},
    "services/snapshot-service/main.py": {"_catalogue_blob_response"},
    "workers/chat-export-worker/consumers/thread.py": {"open"},
    "workers/restore-worker/main.py": {"_write_catalogue_zip_item"},
}


def _helper_names(func):
    """Names assigned from a call to the helper inside ``func``."""
    names = set()
    for node in ast.walk(func):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and _is_helper(node.value):
            names |= {t.id for t in node.targets if isinstance(t, ast.Name)}
    return names


def _is_helper(call):
    f = call.func
    return (isinstance(f, ast.Name) and f.id == HELPER) or (isinstance(f, ast.Attribute) and f.attr == HELPER)


def _receiver_routed(receiver, routed):
    while isinstance(receiver, ast.Call) and isinstance(receiver.func, ast.Attribute) and not _is_helper(receiver):
        receiver = receiver.func.value
    return (isinstance(receiver, ast.Call) and _is_helper(receiver)) or (
        isinstance(receiver, ast.Name) and receiver.id in routed)


def _outermost_functions(node):
    """Functions not nested in another (a nested reader shares its enclosing routing)."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield child
        else:
            yield from _outermost_functions(child)


def _chat_reads():
    found = {}
    for top in ("shared", "services", "workers", "api-gateway"):
        for path in (ROOT / top).rglob("*.py"):
            source = path.read_text(errors="ignore")
            if "container" not in source:
                continue
            tree = ast.parse(source)
            rel = str(path.relative_to(ROOT))
            for func in _outermost_functions(tree):
                routed = _helper_names(func)
                for call in ast.walk(func):
                    if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
                            and call.func.attr in READS and call.args):
                        continue
                    if not CHAT_CONTAINER.search(ast.get_source_segment(source, call.args[0]) or ""):
                        continue
                    found.setdefault((rel, func.name), []).append(_receiver_routed(call.func.value, routed))
    return found


def test_every_chat_blob_read_opens_its_store_through_the_helper():
    reads = _chat_reads()
    unrouted = sorted(site for site, ok in reads.items() if not all(ok))
    assert unrouted == [], f"chat blob read not opened via {HELPER}: {unrouted}"


def test_known_chat_blob_readers_are_still_found():
    reads = _chat_reads()
    for rel, names in KNOWN.items():
        for name in names:
            assert (rel, name) in reads, f"{rel}:{name} no longer reads a chat blob container; update KNOWN"
