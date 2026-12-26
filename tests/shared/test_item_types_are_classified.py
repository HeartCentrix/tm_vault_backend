"""Retention hands an item type on to the next kept backup, or not, by how a run stores it (shared/retention_cleanup.py). A
group's posts were in no list, and the kept backups lost them. So: every type the workers write is in exactly one group."""
import ast
import re
from collections import Counter
from pathlib import Path

import pytest

from shared.retention_cleanup import OVERLAY_ITEM_TYPES, SPARSE_ITEM_TYPES, WHOLE_ITEM_TYPES

ROOT = Path(__file__).parents[2]
SOURCES = [ROOT / "workers/backup-worker/main.py", *sorted((ROOT / "workers/azure-workload-worker/handlers").glob("*_handler.py")),
           *sorted((ROOT / "shared").glob("*.py"))]
NAME = re.compile(r"[A-Z][A-Z0-9]*(_[A-Z0-9]+)+")
# Writers that take the type from their caller, or build it first: the types they are given are found as the first value of
# a tuple or call in the same file, or named here. A new one: name its types here and add them to a group.
GIVEN = {
    "_capture_one": ("EMAIL",), "_backup_entra_resource": ("DEVICE",), "_persist_batch": (), "_process_artifact": (),
    "_build_power_bi_artifact_descriptor": (),
    "backup_task_extras": ("TODO_TASK_CHECKLIST", "TODO_TASK_LINKED"),
    "backup_power_bi_workspace": (),                                          # the deletion of one it had stored
    "_backup_sp_rest_row": ("SHAREPOINT_FILE", "SHAREPOINT_FOLDER", "SHAREPOINT_LIST_ITEM"),
    "_store_metadata_blob": ("COPILOT", "RESOURCE_GROUP", "DYNAMIC_GROUP"),   # _HANDLER_TABLE's rest: the resource's type
    "_one": ("GROUP_MAILBOX_ATTACHMENT",),                                    # group_post_attachments.TYPE
    "_item_values": ("ARCHIVE_ITEM",), "_attachment_row": ("ARCHIVE_ATTACHMENT",),     # archive_capture, archive_enrichment
}
FIRST_VALUE_OF = {"_put", "_persist_batch"}


def _constants(node):
    if isinstance(node, ast.IfExp):
        return _constants(node.body) + _constants(node.orelse)
    return [node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None]


class _Writers(ast.NodeVisitor):
    def __init__(self):
        self.written, self.given, self.inside = {}, {}, []

    def visit_FunctionDef(self, node):
        self.inside.append(node.name)
        self.generic_visit(node)
        self.inside.pop()
    visit_AsyncFunctionDef = visit_FunctionDef

    def _found(self, node, value):
        for name in _constants(value):
            if name:
                self.written[name] = node.lineno
            else:
                self.given.setdefault(self.inside[-1] if self.inside else "", node.lineno)

    def visit_Call(self, node):
        name = getattr(node.func, "id", getattr(node.func, "attr", ""))
        if name in ("SnapshotItem", "values", "_insert_snapshot_item", "_build_power_bi_artifact_descriptor"):
            for keyword in node.keywords:
                if keyword.arg == "item_type":
                    self._found(node, keyword.value)
        if name in FIRST_VALUE_OF and node.args and _constants(node.args[0])[0]:
            self.written[node.args[0].value] = node.lineno
        self.generic_visit(node)

    def visit_Dict(self, node):
        keys = {k.value: v for k, v in zip(node.keys, node.values) if isinstance(k, ast.Constant)}
        if "item_type" in keys and {"external_id", "blob_id"} & keys.keys():     # a row, not the binds of a query
            self._found(node, keys["item_type"])
        self.generic_visit(node)

    def visit_Tuple(self, node):
        """("GROUP_MEMBER", member) and ("CALENDAR_EVENT", name, id, data, folder)."""
        first = _constants(node.elts[0])[0] if node.elts else None
        if first and NAME.fullmatch(first) and not all(isinstance(e, ast.Constant) for e in node.elts):
            self.written[first] = node.lineno
        self.generic_visit(node)


def _read(path):
    found = _Writers()
    found.visit(ast.parse(path.read_text()))
    return found


GROUPS = Counter(SPARSE_ITEM_TYPES + OVERLAY_ITEM_TYPES + WHOLE_ITEM_TYPES)


def _unclassified(found):
    return {name: line for name, line in found.written.items() if name not in GROUPS}


def test_no_type_is_in_two_groups():
    assert not [name for name, n in GROUPS.items() if n > 1]


def test_every_type_the_worker_writes_is_classified():
    found = _read(SOURCES[0])
    assert len(found.written) > 60 and not _unclassified(found), _unclassified(found)


@pytest.mark.parametrize("path", SOURCES, ids=lambda p: p.stem)
def test_no_writer_takes_its_type_from_somewhere_unknown(path):
    found = _read(path)
    assert not found.given.keys() - GIVEN.keys(), found.given
    assert not {t for name in found.given for t in GIVEN[name]} - GROUPS.keys()


def test_every_classified_type_is_written():
    """A name with a typing error would protect nothing."""
    written = {name for path in SOURCES for name in _read(path).written} | {t for types in GIVEN.values() for t in types}
    assert GROUPS.keys() - written <= {"CONTACT"}      # as older builds named a USER_CONTACT


@pytest.mark.parametrize("source", [
    'def f():\n    SnapshotItem(external_id=x, item_type="NEW_THING")', 'def f():\n    return {"external_id": x, "item_type": "NEW_THING"}',
    'def f():\n    rows.append(("NEW_THING", row))', 'def f():\n    SnapshotItem(item_type="FILE" if a else "NEW_THING")'])
def test_a_new_type_is_noticed(source):
    found = _Writers()
    found.visit(ast.parse(source.replace("\\\n", "\n")))
    assert _unclassified(found).keys() == {"NEW_THING"}
