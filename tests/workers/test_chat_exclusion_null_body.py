"""Taylor Morrison finding 04: a chat message whose body.content is null raised TypeError in the
exclusion predicate (None[:120]), failing message enumeration for every chat holding one."""
from __future__ import annotations

import importlib.util
import os
import pathlib
import sys

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_spec = importlib.util.spec_from_file_location("bw_chat_exclusion_null_body", _REPO_ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_chat_exclusion_null_body"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover - import guard
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)


@pytest.mark.parametrize("raw", [{"id": "m", "body": {"content": None}}, {"id": "m", "body": None}, {"id": "m"},
                                 {"id": "m", "body": {"content": None}, "_chat_folder_path": None}])
def test_message_without_body_text_is_evaluated_not_raised(raw):
    compiled = _bw.BackupWorker._compile_exclusions([{"type": "FILENAME_GLOB", "pattern": "*.tmp"},
                                                     {"type": "FOLDER_PATH", "pattern": "secret"}])
    candidate = _bw._chat_exclusion_candidate(raw)
    assert candidate["name"] == "" and candidate["folderPath"] == ""
    assert not _bw.BackupWorker._item_is_excluded_compiled("CHAT_MESSAGE", candidate, compiled)


def test_message_text_still_names_the_candidate():
    candidate = _bw._chat_exclusion_candidate({"id": "m", "body": {"content": "x" * 200}, "_chat_folder_path": "chats/a"})
    assert candidate["name"] == "x" * 120 and candidate["folderPath"] == "chats/a"
