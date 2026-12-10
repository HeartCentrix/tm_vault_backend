"""Backup stores a message's mailbox tier as extra_data['source_mailbox'] (workers/backup-worker
main.py db_items). Restore must bucket by that key: Archive-folder messages go back under the
Archive folder, Recoverable Items messages to a visible primary folder, not mixed into Inbox paths."""
from __future__ import annotations

import os
import pathlib
import sys
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
for _p in (str(_ROOT), str(_ROOT / "workers" / "restore-worker")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import mail_restore  # noqa: E402


def _msg(ext, path, source=None):
    extra = {"raw": {"id": ext}}
    if source:
        extra["source_mailbox"] = source
    return SimpleNamespace(item_type="EMAIL", external_id=ext, folder_path=path, extra_data=extra)


def test_build_plan_buckets_by_stored_source_mailbox():
    plan = mail_restore.MailRestoreEngine.build_plan([
        _msg("a", "/Inbox"),
        _msg("b", "/2024", "archive"),
        _msg("c", "/Deletions", "recoverable"),
    ])
    assert set(plan.messages) == {("primary", "/Inbox"), ("archive", "/2024"),
                                  ("primary", "/Recoverable Items/Deletions")}
