"""Random archives over several mailboxes, walked by the real worker code and by the customer's build before it
(de18e14b): whatever lists and counts leave out, nothing is missing without a word, and nothing gets worse."""
import os
import random
from collections import Counter
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from shared.archive_capture import _FAILED_SCOPE
from test_archive_capture_postgres import BASE as MAIN, capture
from test_archive_expanded_postgres import Expanded, mailbox, old_build, resume, server_error, timeout, missing
from test_archive_runner_postgres import store

pytestmark = pytest.mark.integration
SEEDS = int(os.getenv('ARCHIVE_PROPERTY_SEEDS', '4'))       # of every setting; 100 by hand


def random_archive(seed, *, n=14, aux=2, omit=.12, over=.03, aux_only=.03, ghosts=.05, undelta=.1, not_in_tree=.2, omit_top=0.0,
                   uncounted=0.0, redirects=False, tree=None, fail=0.0, no_parents=False):
    rnd = random.Random(seed)
    boxes = [MAIN] + [mailbox(f'Aux{i + 1}') for i in range(aux)]
    folders, only, paths = {}, set(), ['']
    for i in range(n):
        parent = rnd.choice(paths[-12:] + [''])
        path = f'{parent}/f{i}'
        below = any(path.startswith(p + '/') for p in only)
        home = folders[parent][0] if below else rnd.choice(boxes)
        if not below and home != MAIN and rnd.random() < aux_only:
            only.add(path)
        folders[path] = (home, rnd.choice([0, 0, 1, 3]))
        paths.append(path)
    seen = {}
    for path in folders:
        for box in boxes[1:]:
            if rnd.random() < ghosts:
                while path:
                    seen.setdefault(path, set()).add(box)
                    path = path.rpartition('/')[0]
    left_out = {p for p in folders if rnd.random() < (omit if p.count('/') > 1 else omit_top)}
    silent = {p for p in folders if rnd.random() < uncounted}
    source = Expanded(folders, unlisted=left_out, ghosts=seen, overcount={p: 1 for p in folders if rnd.random() < over},
                      undelta={p for p in sorted(left_out) if rnd.random() < undelta}, uncounted=silent, aux_only=only,
                      not_in_tree={p for p in sorted(left_out | silent) if rnd.random() < not_in_tree}, redirects=redirects)
    source.no_parents = no_parents
    if tree:
        source.fails[MAIN + '/delta'] = tree
    if fail:
        class Flaky(dict):      # every request fails or does not, for good
            drawn = {}

            def __contains__(self, url):
                return dict.__contains__(self, url) or (url != MAIN and self.drawn.setdefault(url, random.Random(f'{seed} {url}').random() < fail))

            def __getitem__(self, url):
                return dict.get(self, url, timeout)
        source.fails = Flaky(source.fails)
    return source


async def walk(store, source, build=None):
    """(status, items missing, folders named) of the census: what the worker does before it exports."""
    ledger = await capture(store)
    summary = await resume(store, source, ledger, *([build] if build else []))
    async with store.factory() as db:
        got = Counter((await db.scalars(text("""SELECT i.external_id FROM archive_item_work i JOIN archive_folder_work f
            ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key
            AND f.scope_generation=i.scope_generation WHERE i.snapshot_id=:s AND f.state<>'excluded'"""), {'s': ledger.fence.snapshot_id})).all())
        met = set((await db.scalars(text("SELECT folder_id FROM archive_folder_work WHERE snapshot_id=:s AND phase='membership' AND state='complete'"),
                                    {'s': ledger.fence.snapshot_id})).all())
        scopes = (await db.execute(text(f"""SELECT phase, base_url, folder_id, {_FAILED_SCOPE} AS failed FROM archive_folder_work
            WHERE snapshot_id=:s AND phase IN ('root','items','children')"""), {'s': ledger.fence.snapshot_id})).all()
    every = {f'i{p.replace("/", ".")}.{k}' for p, (_, count) in source.tree.items() for k in range(count)}
    assert set(got) <= every
    return SimpleNamespace(partial=bool(summary['folders_failed']), named=bool(summary['folders_noted']), missing=every - set(got),
                           twice=[i for i, k in got.items() if k > 1], requests=sum(source.asked.values()), summary=summary, met=met,
                           asked={tuple(s[:3]) for s in scopes}, failed={tuple(s[:3]) for s in scopes if s.failed})


SETTINGS = [{}, {'redirects': True}, {'tree': missing}, {'tree': timeout}, {'redirects': True, 'tree': missing}, {'redirects': True, 'tree': timeout},
            {'omit_top': .1}, {'uncounted': .05, 'not_in_tree': 0}, {'omit': 0, 'over': 0, 'aux_only': 0, 'ghosts': 0},
            {'omit': 0, 'over': 0, 'aux_only': 0, 'ghosts': .3, 'aux': 4}, {'aux': 0}, {'fail': .03}, {'aux': 5, 'n': 24, 'fail': .01}, {'aux_only': .2},
            {'uncounted': .1, 'not_in_tree': .5, 'ghosts': .3}, {'uncounted': .1, 'not_in_tree': .5, 'redirects': True}, {'uncounted': .1, 'tree': server_error},
            {'omit': .2, 'aux_only': .1, 'tree': server_error}, {'omit': .2, 'aux_only': .1, 'tree': missing}, {'uncounted': .1, 'no_parents': True},
            {'fail': .05, 'redirects': True}]


def out_of_reach(source, item):
    """Microsoft names it nowhere: a folder only an auxiliary mailbox has (or below one), whose listing or count leaves it out or
    whose mailbox nobody names; or one the main archive neither lists nor counts, nor names in its list of all folders."""
    path = '/' + item[2:].rsplit('.', 1)[0].replace('.', '/')
    return any(path == p or path.startswith(p + '/') for p in source.aux_only | source.uncounted & source.not_in_tree)


def was_named(source, item, met):
    path = '/' + item[2:].rsplit('.', 1)[0].replace('.', '/')
    return {source.id(box, path) for box in [MAIN] + [mailbox(f'Aux{i + 1}') for i in range(5)]} & met


@pytest.mark.parametrize('setting', SETTINGS, ids=lambda s: ' '.join(f'{k}={getattr(v, "__name__", v)}' for k, v in s.items()) or 'default')
async def test_random_archives_lose_nothing_without_a_word(store, monkeypatch, setting):
    for seed in range(SEEDS):
        with old_build(monkeypatch) as build:
            before = await walk(store, random_archive(seed, **setting), build)
        source = random_archive(seed, **setting)
        after = await walk(store, source)
        unanswered = setting.get('tree') in (timeout, server_error)
        if not after.partial and not after.named:
            assert all(out_of_reach(source, item) and not was_named(source, item, after.met) for item in after.missing), seed
        if after.summary.get('several_mailboxes') and 'tree' in setting:     # a question left open; a refusal
            assert after.partial if unanswered else after.named, seed
        if after.partial and not before.partial:        # a question Microsoft left open, or only listings the old walk never came to
            assert unanswered or 'fail' in setting or not after.failed & before.asked, (seed, after.failed)
        assert after.missing <= before.missing or after.partial and 'fail' in setting, seed
        if 'fail' not in setting:
            assert not after.twice, seed
        if setting.get('aux') == 0:
            assert (after.partial, after.named, after.missing, after.requests) == (before.partial, before.named, before.missing, before.requests), seed
