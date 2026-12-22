"""P4 stamp call sites inside the big backup handlers (too large to drive end to end; the helpers they
call are covered against Postgres in tests/integration/test_recovery_anchor_postgres.py)."""
import pathlib
import re

_SRC = (pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()


def _method_src(name):
    start = _SRC.index(f"    async def {name}(")
    nxt = re.search(r"\n    (async )?def ", _SRC[start + 10:])
    return _SRC[start: start + 10 + (nxt.start() if nxt else len(_SRC))]


def test_single_shard_user_mail_stamps_an_origin_only_when_nothing_was_carried():
    i = _SRC.index("await _stamp_snapshot_origin(snapshot.id, complete=mail_origin_complete(")
    guard = _SRC.rfind("if ", 0, i)
    assert _SRC[guard:i].startswith("if _cf_excluded is None and not _running_as_mail_shard")
    assert "folders_missing=_mail_folders_missing" in _SRC[i:i + 400]


def test_tier1_persists_the_secondary_gap_in_the_row_not_only_in_memory():
    body = _method_src("_backup_mailbox_delta")
    flag = body.index('"mail_secondary_gap": True}')
    assert 'await self._patch_snapshot_extra_data(snapshot.id, {"mail_secondary_gap": True})' in body[flag:flag + 600]
    assert body.index("_patch_snapshot_extra_data(snapshot.id, {\"mail_secondary_gap\"") < body.index(
        "isinstance(carried, DeferredCopy)")


def test_tier1_origin_covers_no_cursor_and_every_folder_reread_and_never_a_gap():
    body = _method_src("_backup_mailbox_delta")
    i = body.index("await _stamp_snapshot_origin(snapshot.id, complete=not failed and not refused and not secondary_gap)")
    assert body.rfind("if not saved or not keep_fids:", 0, i) > body.rfind("\n        if ", 0, i) - 1


def test_partitioned_finalizer_stamps_in_the_all_bootstrapped_branch():
    body = _method_src("_carry_forward_partitioned_user_mail_inner")
    branch = body.index("every shard bootstrapped from scratch")
    assert body.index("partitioned_origin_complete(shard_fids, union_drained)") > branch
    assert body.index("partitioned_origin_complete(shard_fids, union_drained)") < body.index("return 0", branch)
