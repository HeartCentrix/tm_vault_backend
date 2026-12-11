"""The mail attachment step names itself in the heartbeat (2026-12-11 Adele: 6,170 Recoverable Items
attachments downloaded for 15 min under step=mail folders, done/total=13/13)."""
import asyncio
import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
_ROOT = pathlib.Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("bw_att_progress", _ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_att_progress"] = _bw
_spec.loader.exec_module(_bw)

from shared import resource_progress as rp


def test_attachment_step_reports_messages_done_of_total(monkeypatch):
    monkeypatch.setenv("USER_MAIL_ATT_CHUNK", "2")
    seen = []

    async def one_chunk(*args):
        seen.append(rp._CURRENT.get().done)
        return [], 0
    fake = SimpleNamespace(_usermail_backup_attachments=one_chunk)
    handle = rp.begin_turn("w-att", snapshot="s", type="USER_MAIL", name="Mail")
    try:
        asyncio.run(_bw.BackupWorker._usermail_backup_attachments(
            fake, None, None, None, None, "u1", [{"id": f"m{n}"} for n in range(5)]))
    finally:
        rp.end_turn(handle)
    entry = rp._ENTRIES.pop("w-att")
    assert (entry.step, entry.done, entry.total) == ("mail attachments", 5, 5)
    assert seen == [0, 2, 4]
