"""Dev tenant 2026-12-22 (P-3): 16 opaque sharing links in two chats answered 404/403 on the shares API for every app,
yet all 16 files exist. Only SharePoint's GetSharingLinkData names the file behind such a link, and it accepts only
a token of the one app that holds the certificate. The lookup was skipped unless that very app read the chat."""
from __future__ import annotations

import base64
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import os
import secrets
from urllib.parse import parse_qs

import httpx
import pytest

os.environ.setdefault("JWT_SECRET", secrets.token_hex(32))

from shared import chat_capture, chat_capture_graph
from shared.chat_capture_graph import ChatFileLookupIncomplete, ChatGraphError
from shared.graph_client import GraphClient

GUID = "f0b1017d-0a72-4b35-9b61-f2fd53615edd"
HOST = "tenant-my.sharepoint.com"
LINK = f"https://{HOST}/:x:/g/personal/owner/OPAQUE"
_pinned = chat_capture_graph.pinned_chat_source   # the entry tests replace the module's
CODES = {400: "invalidRequest", 401: "unauthenticated", 403: "accessDenied", 404: "itemNotFound", 423: "resourceLocked"}


class Microsoft:
    """The HTTP edge only: login, Graph and SharePoint. An app gets the token named after it."""

    def __init__(self):
        self.share, self.site, self.link, self.file, self.login = 404, 200, 200, 200, 200
        self.requests = []

    def __call__(self, request):
        host, path = request.url.host, request.url.path
        if host == "login.microsoftonline.com":
            form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
            self.requests.append(("login", form["client_id"]))
            if "client_assertion" in form and self.login != 200:
                return httpx.Response(self.login, json={"error": "invalid_client"})
            kind = "certificate" if "client_assertion" in form else "secret"
            return httpx.Response(200, json={"access_token": f"{form['client_id']}-{kind}", "expires_in": 3600})
        who = request.headers["Authorization"].removeprefix("Bearer ")
        refused = lambda status: httpx.Response(status, json={"error": {"code": CODES[status]}})
        if host == HOST:
            self.requests.append(("sharing link", who))
            assert path == "/personal/owner/_api/web/GetSharingLinkData(@url)"
            return refused(self.link) if self.link != 200 else httpx.Response(200, json={
                "IsSharingLink": True, "ObjectType": 1, "ObjectUniqueId": GUID})
        assert host == "graph.microsoft.com"
        if path.startswith("/v1.0/shares/"):
            self.requests.append(("share", who))
            return refused(self.share)
        ids = {"siteId": "s", "webId": "w", "tenantId": "tenant"}
        if path == f"/v1.0/sites/{HOST}:/personal/owner":
            self.requests.append(("site", who))
            return refused(self.site) if self.site != 200 else httpx.Response(200, json={
                "id": "site", "webUrl": f"https://{HOST}/personal/owner", "sharepointIds": ids})
        if path == f"/v1.0/sites/{HOST}":
            return httpx.Response(200, json={"id": "root"})
        if path == "/v1.0/sites/site/drives":
            return httpx.Response(200, json={"value": [{"id": "drive", "webUrl": f"https://{HOST}/personal/owner/Documents"}]})
        assert path in (f"/v1.0/drives/drive/items/{GUID}", "/v1.0/drives/drive/items/real")   # found, then re-read by its id
        self.requests.append(("file", who))
        return refused(self.file) if self.file != 200 else httpx.Response(200, json={
            "id": "real", "name": "plan.xlsx", "file": {}, "eTag": "v1", "size": 5, "parentReference": {"driveId": "drive"},
            "@microsoft.graph.downloadUrl": f"https://{HOST}/download",
            "listItem": {"sharepointIds": dict(ids, listId="l", listItemUniqueId=GUID)}})


def _pem():
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test")])
    now = datetime.now(timezone.utc)
    certificate = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
                   .serial_number(1).not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=1))
                   .sign(key, hashes.SHA256()))
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption()) + certificate.public_bytes(serialization.Encoding.PEM)


@pytest.fixture
def certificate(monkeypatch):
    """configure(True): one app of the pool holds the certificate, as in production settings; False: none does."""
    pem = base64.b64encode(_pem()).decode()

    def configure(present):
        for cls in (GraphClient, chat_capture_graph._PinnedGraphClient):
            monkeypatch.setattr(cls, "_sp_cert_cache", None)
        monkeypatch.delenv("SHAREPOINT_CERT_PATH", raising=False)
        monkeypatch.setenv("SHAREPOINT_CERT_PEM_B64", pem if present else "")
        monkeypatch.setenv("SHAREPOINT_CLIENT_ID", "certificate-app")
    configure(True)
    return configure


@pytest.fixture
def microsoft(monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter
    edge, original = Microsoft(), httpx.AsyncClient

    async def unpaced(*args, **kwargs):
        return 0
    monkeypatch.setattr(graph_rate_limiter, "acquire", unpaced)
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: original(*a, **dict(k, transport=httpx.MockTransport(edge))))
    return edge


@asynccontextmanager
async def reader(app="pool-app"):
    async with _pinned(GraphClient(app, "secret", "tenant"), principal_id="user") as source:
        yield source


async def resolve(monkeypatch, app="pool-app"):
    """What a first capture of the attachment does."""
    async def no_earlier_capture(*args):
        return None
    monkeypatch.setattr(chat_capture, "_known_file", no_earlier_capture)
    async with reader(app) as source:
        return await chat_capture._resolve_attachment(None, None, source, "att", "m", {"contentUrl": LINK, "name": "plan.xlsx"})


@pytest.mark.parametrize("share", [403, 404])
@pytest.mark.parametrize("app", ["pool-app", "certificate-app"])
async def test_the_file_behind_a_refused_link_is_found_whichever_app_reads_the_chat(monkeypatch, certificate, microsoft, app, share):
    microsoft.share = share
    assert (await resolve(monkeypatch, app))["id"] == "real"
    # Only the link question goes out as the certificate's app; every Graph read stays the reader's.
    assert [who for what, who in microsoft.requests if what == "sharing link"] == ["certificate-app-certificate"]
    assert {who for what, who in microsoft.requests if what in ("share", "site", "file")} == {f"{app}-secret"}


@pytest.mark.parametrize("share", [403, 404])
@pytest.mark.parametrize("gone", ["site", "file"])
async def test_microsofts_404_for_the_links_own_site_or_file_settles_it(monkeypatch, certificate, microsoft, gone, share):
    """Live 2026-12-22: GetSharingLinkData still names a deleted file, and Graph then answers 404 for that id in the
    site's libraries; a deleted site answers 404 itself (TM user D: the same attachment, every run)."""
    microsoft.share = share
    setattr(microsoft, gone, 404)
    with pytest.raises(ChatGraphError) as caught:
        await resolve(monkeypatch)
    assert chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")
    assert chat_capture._file_exclusion(caught.value) == {"reason": "not_found", "http_status": 404, "code": "itemNotFound"}


@pytest.mark.parametrize("answers", [
    dict(share=400, site=404), dict(share=400, file=404),   # a 400 may be our own request: never settled
    dict(site=403), dict(link=403), dict(link=404), dict(file=403), dict(file=423), dict(login=401),
])
async def test_anything_but_that_404_stays_open_for_the_next_run(monkeypatch, certificate, microsoft, answers):
    for name, status in answers.items():
        setattr(microsoft, name, status)
    with pytest.raises(ChatGraphError) as caught:
        await resolve(monkeypatch)
    assert not chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")
    if "login" in answers:
        # The certificate is not accepted for its app: our configuration, not "itemNotFound".
        assert caught.value.code == "sharePointTokenUnavailable"
        assert caught.value.target_diagnostics["lookup_stage"] == "sharing_auth"


async def test_without_any_certificate_the_reason_names_it(monkeypatch, certificate, microsoft):
    certificate(False)
    with pytest.raises(ChatFileLookupIncomplete) as caught:
        await resolve(monkeypatch)
    assert caught.value.code == "sharePointCertificateNotConfigured"
    assert caught.value.target_diagnostics == {"lookup_stage": "sharing_certificate", "lookup_status": 404}
    assert not chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")
    assert "sharing link" not in [what for what, _ in microsoft.requests]


async def test_a_deleted_site_needs_no_certificate(monkeypatch, certificate, microsoft):
    certificate(False)
    microsoft.site = 404
    with pytest.raises(ChatGraphError) as caught:
        await resolve(monkeypatch)
    assert chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")
