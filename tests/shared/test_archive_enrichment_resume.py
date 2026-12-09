"""Archive preview conversion pauses on a Microsoft cooldown instead of dropping the request.

Real tenant 2026-12-09 (build 388cffb): the converter read Adele's staged mail, the shared limiter
held the read (ProviderDeferred), and the whole request was dropped after 7 minutes of work.
Converted emails are saved, so waiting and running the resource again resumes where it stopped."""
import pytest

from shared import archive_enrichment as eng
from shared.provider_admission import ProviderDeferred


@pytest.fixture
def slept(monkeypatch):
    waits = []

    async def _sleep(s):
        waits.append(s)
    monkeypatch.setattr(eng.asyncio, "sleep", _sleep)
    return waits


@pytest.mark.asyncio
async def test_cooldown_waits_then_resumes(slept):
    runs = []

    async def run():
        runs.append(1)
        if len(runs) < 3:
            raise ProviderDeferred(None, 40.0)
        return {"enriched": 5}
    assert await eng.resume_after_cooldown(run) == {"enriched": 5}
    assert len(runs) == 3 and slept == [40.0, 40.0]


@pytest.mark.asyncio
async def test_resumes_are_bounded_and_waits_capped(monkeypatch, slept):
    monkeypatch.setenv("ARCHIVE_ENRICH_COOLDOWN_RESUMES", "2")

    async def run():
        raise ProviderDeferred(None, 9999.0)
    with pytest.raises(ProviderDeferred):
        await eng.resume_after_cooldown(run)
    assert slept == [900.0, 900.0]


class _Row:
    def __init__(self, i, raw=False):
        self.id, self.snapshot_id, self.item_type = i, "snap", "ARCHIVE_ITEM"
        self.extra_data, self.name = ({"raw": {"id": i}} if raw else {}), f"n{i}"


class _Session:
    def __init__(self, db):
        self.db = db

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get(self, model, key):
        name = model.__name__
        if name == "Snapshot":
            return type("S", (), {"resource_id": "res"})()
        if name == "Resource":
            return type("R", (), {"id": "res", "tenant_id": "t"})()
        return self.db.get(key)

    def expunge_all(self):
        pass


@pytest.mark.asyncio
async def test_export_conversion_resumes_with_only_the_emails_left(monkeypatch, slept):
    # TM-scale archives: one cooldown must not end the export PARTIAL; the next pass converts
    # only what is still unconverted (converted ones are saved in the DB, never redone).
    db = {i: _Row(i) for i in range(4)}
    passes = []

    async def fake_enrich_resource(*, session_factory, _load_pending, **kw):
        async with session_factory() as s:
            todo = await _load_pending(s, "res")
        passes.append([r.id for r in todo])
        if len(passes) == 1:
            db[0].extra_data = db[1].extra_data = {"raw": {"id": 0}}  # converted before the hold
            raise ProviderDeferred(None, 30.0)
        for r in todo:
            db[r.id].extra_data = {"raw": {"id": r.id}}
        return {"enriched": len(todo)}
    monkeypatch.setattr(eng, "enrich_resource", fake_enrich_resource)

    async def gc_for(resource):
        return None
    await eng.enrich_selected([_Row(i) for i in range(4)], session_factory=lambda: _Session(db),
                              graph_client_for=gc_for, download_blob=None)
    assert passes == [[0, 1, 2, 3], [2, 3]] and slept == [30.0]
