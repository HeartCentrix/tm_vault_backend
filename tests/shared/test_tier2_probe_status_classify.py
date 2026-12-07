"""A probe's HTTP status decides license_missing, not digits found anywhere in the error text.

httpx's message carries the URL, and the URL carries the user's GUID: a transient 503 on
/users/4f0a404c-.../mailFolders read as "404" -> license_missing -> INACCESSIBLE, so that
workload was never backed up again until a later probe happened to succeed.
"""
from __future__ import annotations

import asyncio
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import httpx
import pytest

GUID = "4f0a404c-1403-4a10-9423-0401aa410b23"  # holds 404, 403, 423, 401, 410


def _status_error(status):
    url = f"https://graph.microsoft.com/v1.0/users/{GUID}/mailFolders?$top=999"
    req = httpx.Request("GET", url)
    resp = httpx.Response(status, request=req)
    return httpx.HTTPStatusError(f"Server error '{status}' for url '{url}'", request=req, response=resp)


def _mail_row(monkeypatch, error):
    from shared import archive_graph, config
    from shared.graph_client import GraphClient
    monkeypatch.setattr(config.settings, "ARCHIVE_BACKUP_ENABLED", False)
    monkeypatch.setattr(archive_graph, "ARCHIVE_BACKUP_ENABLED", False)

    async def nosleep(_s):
        return None

    monkeypatch.setattr(asyncio, "sleep", nosleep)
    graph = GraphClient("app", "secret", "tenant")

    async def get(url, params=None):
        raise error

    monkeypatch.setattr(graph, "_get", get)
    rows = asyncio.run(graph.discover_user_content(GUID, workloads=("mail",)))
    return rows[0]["metadata"]


@pytest.mark.parametrize("status", [503, 504, 429])
def test_transient_status_with_guid_digits_is_pending_not_license_missing(monkeypatch, status):
    meta = _mail_row(monkeypatch, _status_error(status))
    assert not meta.get("license_missing"), meta
    assert meta.get("discovery_pending") is True


def test_plain_error_text_ignores_digits_inside_the_url(monkeypatch):
    url = f"https://graph.microsoft.com/v1.0/users/{GUID}/mailFolders"
    meta = _mail_row(monkeypatch, Exception(f"Server error '503 Service Unavailable' for url '{url}'"))
    assert not meta.get("license_missing"), meta
    assert meta.get("discovery_pending") is True


def test_real_404_status_still_marks_license_missing(monkeypatch):
    meta = _mail_row(monkeypatch, _status_error(404))
    assert meta.get("license_missing") is True
    assert meta.get("probe_status") == "404"
