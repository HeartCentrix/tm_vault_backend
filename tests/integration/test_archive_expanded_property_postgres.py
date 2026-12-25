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
import test_archive_expanded_builds_postgres as builds
from test_archive_expanded_postgres import TRACKED, Expanded, mailbox, old_build, resume, server_error, timeout, missing
from test_archive_receipt_regressions import worker_module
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


# --- archives whose items go, come and move while a run reads them ------------------------------------------------------------


class Living(Expanded):
    """Some folders count items that not every listing names, and some that none names. ``run(events)``: from now on that many
    items are deleted, added or moved to another folder (with the same id or a new one), each at a request drawn from ``rnd``."""

    def __init__(self, seed, aux):
        made = random_archive(seed, n=8, aux=aux, omit=0, over=0, aux_only=0, ghosts=0, undelta=0, not_in_tree=0)
        super().__init__({'/Inbox': (MAIN, 30), **made.tree})
        self.rnd, self.fresh, self.events, self.pages = random.Random(f'living {seed}'), 1000, {}, {}
        self.gappy = {p for p in self.tree if self.rnd.random() < .5 and p != '/Inbox'}
        self.there = {p: {} for p in self.tree}
        for path, (_, count) in self.tree.items():
            for _ in range(count if path == '/Inbox' else self.rnd.choice([0, 1, 3, 6])):
                self.come(path)

    def come(self, path, item=None):
        draw = self.rnd.random
        self.fresh += 1
        seldom = path in self.gappy and draw() < .5
        self.there[path][item or f'i{path.replace("/", ".")}.{self.fresh}'] = (False,) * 4 if seldom and draw() < .4 else (
            tuple(draw() < p for p in (.6, .6, .4, .8)) if seldom else (True,) * 4)
        self.tree[path] = (self.tree[path][0], len(self.there[path]))

    def leave(self, path):
        gone = self.rnd.choice(sorted(self.there[path]))
        del self.there[path][gone]
        self.tree[path] = (self.tree[path][0], len(self.there[path]))
        return gone

    def run(self, events, requests=70):
        self.asked, self.listed, self.pages, self.number = Counter(), Counter(), {}, 0
        self.events = Counter(self.rnd.randrange(requests) for _ in range(events))
        self.begun = {i: p for p, items in self.there.items() for i in items}
        self.ever = set(self.begun)

    def happen(self):
        full, to = [p for p in sorted(self.there) if self.there[p]], self.rnd.choice(sorted(self.there))
        kind = self.rnd.choice(['leaves', 'comes', 'swaps', 'moves', 'moves, new id'])
        path = self.rnd.choice([p for p in full if p in self.gappy] or full) if self.rnd.random() < .7 else self.rnd.choice(full)
        if kind in ('leaves', 'swaps', 'moves', 'moves, new id'):
            item = self.leave(path)
        if kind != 'leaves':
            self.come(path if kind == 'swaps' else to, item if kind == 'moves' else None)
        self.ever |= {i for items in self.there.values() for i in items}

    def items_of(self, key, path, listing=0):
        return [{'id': i, 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'} for i, named in self.there[path].items() if named[listing]]

    async def full_listing(self, url, params, on_page):
        folder, _, token = url.partition('/items')
        self.asked[url + TRACKED] += 1
        self.log.append((url + TRACKED, []))
        if not token:       # one listing shows the folder as it was when it began
            box, _, key = folder.rpartition('/')
            self.pages[folder] = self.items_of(key, self.find(box, key, url), 3)
            self.listed.update(i['id'] for i in self.pages[folder])
        rows, start = self.pages[folder], int(token.partition('=')[2] or 0)
        await on_page({'value': rows[start:start + 2], '@odata.deltaLink': f'{folder}/items?$deltatoken={min(start + 2, len(rows))}'}, url)

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        for _ in range(self.events.pop(self.number, 0)):
            self.happen()
        self.number += 1
        return await super()._get(url, params, on_activity, on_page=on_page)


async def verdicts(store, snapshot):
    """Path of a folder -> what this run says of its items: '' (all there), 'said' (noted or failed), and was it a folder with a gap?"""
    from shared.archive_capture import _NOTED_KIND
    async with store.factory() as db:
        rows = (await db.execute(text(f"""SELECT display_path, {_NOTED_KIND} IS NOT NULL OR {_FAILED_SCOPE} AS said, restart_count > 0 AS gap
            FROM archive_folder_work WHERE snapshot_id=:s AND phase='items' AND state<>'excluded' AND evidence->>'same_as' IS NULL
              AND evidence->>'basis' IS DISTINCT FROM 'lives_in_main'"""), {'s': snapshot})).all()
    return {r.display_path: (bool(r.said), r.gap) for r in rows}


FIRST = int(os.getenv('ARCHIVE_PROPERTY_FROM', '0'))
CHANGING = [*range(FIRST, FIRST + int(os.getenv('ARCHIVE_PROPERTY_CHANGING', '3')))]


async def lost_a_tenth(store):
    """The last run FAILED: do its last ordinary listings really name less than nine tenths of what those of its measure named?"""
    async with store.factory() as db:
        now, measure = (await db.execute(text("""SELECT s.id, CAST(s.extra_data->'archive_capture'->>'prior_snapshot_id' AS uuid) FROM snapshots s ORDER BY s.created_at DESC LIMIT 1"""))).one()
        found, named = [await db.scalar(text(f"""SELECT count(DISTINCT i.external_id) FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id
            AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation AND f.state<>'excluded' WHERE i.snapshot_id=:s AND i.page_ordinal>0 {more}"""), {'s': s})
            for s, more in ((now, ''), (measure, "AND i.state='stored'"))]
    return found * 10 < named * 9


@pytest.mark.timeout(3000)
@pytest.mark.parametrize('aux', [0, 2], ids=['one mailbox', 'three mailboxes'])
async def test_random_archives_that_change_while_they_are_read_lose_nothing_without_a_word(store, monkeypatch, worker_module, aux):
    """Per folder: an item that lay there from the beginning of the run to its end is in the backup, or the run says that the
    folder is not complete. Two things no reading of listings can tell, before and after this build alike, are counted
    apart: a folder whose first and only listing named as many as were counted a moment earlier, and an item that moved from
    a folder read later to one read before. The last run, in which nothing changes, has no such excuse."""
    seen, silent = Counter(), []
    for name in ('this', *(['a64217d6'] if os.getenv('ARCHIVE_PROPERTY_COMPARE') else [])):
        for seed in CHANGING:
            source = Living(seed, aux)
            for number, events in enumerate((0, 6, 10, 4, 0)):
                source.run(events)
                run = await builds.backup(store, monkeypatch, worker_module, source, name)
                where = (name, seed, number)
                assert run.status in ('COMPLETED', 'PARTIAL') or 'below its retained' in run.error, (where, run.error)
                seen[f'{name} {run.status}'] += 1
                if run.status == 'FAILED':
                    assert name != 'this' or await lost_a_tenth(store), where
                    continue
                async with store.factory() as db:
                    snapshot = await db.scalar(text('SELECT id FROM snapshots ORDER BY created_at DESC LIMIT 1'))
                said, stored = await verdicts(store, snapshot), set(run.stored)
                now = {i: p for p, items in source.there.items() for i in items}
                assert len(run.stored) == len(stored) and stored <= source.ever, where
                for item, path in now.items():
                    if item in stored or item not in source.begun:
                        continue
                    told, gap = said[path]
                    kind = ('said' if told else 'moved during the run' if source.begun[item] != path
                            else 'SILENT in a folder with a gap' if gap else 'as many as counted at first sight')
                    seen[f'{name} missing: {kind}'] += 1
                    if name == 'this' and (kind.startswith('SILENT') or not (events or told)
                                           or source.listed[item] and source.begun[item] == path):      # what a listing named is stored
                        silent.append((where, item, path, kind))
            async with store.factory.begin() as db:
                await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    print(f'\nCHANGING {aux} auxiliary mailboxes, archives {CHANGING[0]} to {CHANGING[-1]}, 5 runs each: {dict(sorted(seen.items()))}')
    assert not silent, silent
