"""TM-10: mail PST chunking splits only on size, and large attachments are kept.

The vendored writer used to cap a PST at 400 blocks, so the mail writer chunked
by an estimated block budget (~380) — a 12.7k-item mailbox became 1,126 PSTs.
The writer now builds multi-level B-trees and data trees, so mail chunks only
at the size threshold."""
from __future__ import annotations

import pathlib
import sys

_WORKER_DIR = pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))

from pst_writers import base  # noqa: E402
from pst_writers.mail import MailPstWriter  # noqa: E402


def test_mail_mailbox_chunks_into_one_pst_below_split_threshold(monkeypatch):
    monkeypatch.delenv("PST_MAX_BLOCKS_PER_CHUNK", raising=False)
    items = [{"id": f"m{i}", "_folderPath": "Inbox"} for i in range(50_000)]
    sizes = [8 * 1024] * len(items)
    items.append({"id": "big", "_folderPath": "Inbox"})
    sizes.append(100 * 1024 * 1024)  # one 100 MB-attachment message
    chunks = MailPstWriter._chunk_by_bytes(items, sizes, int(20 * 1024 ** 3))
    assert len(chunks) == 1 and len(chunks[0]) == 50_001


def test_mail_still_splits_at_the_size_threshold():
    items = [{"id": f"m{i}"} for i in range(10)]
    chunks = MailPstWriter._chunk_by_bytes(items, [1024 ** 3] * 10, int(4.5 * 1024 ** 3))
    assert [len(c) for c in chunks] == [4, 4, 2]


def test_attachment_cap_covers_exchange_150_mb_limit():
    assert base.MAX_ATTACHMENT_BYTES >= 150 * 1024 * 1024


def test_calendar_and_contacts_chunk_by_size_only(monkeypatch):
    """Calendar/contact writers now also use data trees and multi-block
    tables, so 20k events / 10k contacts stay in one PST."""
    from pst_writers.calendar import CalendarPstWriter
    from pst_writers.contact import ContactPstWriter

    monkeypatch.delenv("PST_MAX_BLOCKS_PER_CHUNK", raising=False)
    for writer, n in ((CalendarPstWriter, 20_000), (ContactPstWriter, 10_000)):
        items = [{"id": f"x{i}"} for i in range(n)]
        chunks = writer._chunk_by_bytes(items, [20 * 1024] * n, int(20 * 1024 ** 3))
        assert len(chunks) == 1, writer.__name__
