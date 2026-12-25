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
ETAG = '"{%s},3"' % GUID.upper()     # as Graph writes a file's eTag: its own id and a version
HOST = "tenant-my.sharepoint.com"
LINK = f"https://{HOST}/:x:/g/personal/owner/OPAQUE"
_pinned = chat_capture_graph.pinned_chat_source   # the entry tests replace the module's
CODES = {400: "invalidRequest", 401: "unauthenticated", 403: "accessDenied", 404: "itemNotFound", 423: "resourceLocked"}


class Microsoft:
    """The HTTP edge only: login, Graph and SharePoint. An app gets the token named after it."""

    def __init__(self):
        self.share, self.site, self.link, self.file, self.login = 404, 200, 200, 200, 200
        self.name, self.owners = "plan.xlsx", {}    # {user id: (sign-in name, personal site or None)}
        self.library, self.item, self.old_drive = "drive", "real", 200    # where the file is now; its first library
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
            assert path in ("/personal/owner/_api/web/GetSharingLinkData(@url)", "/_api/web/GetSharingLinkData(@url)")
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
            return httpx.Response(200, json={"id": "site", "webUrl": f"https://{HOST}", "sharepointIds": ids})
        if path.startswith(f"/v1.0/sites/{HOST}:/"):
            self.requests.append(("no such site", path))
            return refused(404)
        if path == "/v1.0/users":
            start = request.url.params["$filter"].removeprefix("startsWith(userPrincipalName,'").removesuffix("')")
            return httpx.Response(200, json={"value": [{"id": user, "userPrincipalName": name}
                                                       for user, (name, _) in self.owners.items() if name.lower().startswith(start)]})
        if path.startswith("/v1.0/users/"):
            self.requests.append(("owner", path.split("/")[3]))
            home = self.owners[path.split("/")[3]][1]
            return refused(404) if home is None else httpx.Response(200, json={"id": "d", "webUrl": f"https://{HOST}{home}/Documents"})
        if path.startswith("/v1.0/drives/drive/root"):    # the path a direct link spells: nothing is there any more
            self.requests.append(("path", path))
            return httpx.Response(200, json={"value": []}) if path.endswith("/children") else refused(404)
        if path in ("/v1.0/sites/site/drives", f"/v1.0/sites/{HOST},s,w/drives"):   # both are documented ids of the site
            return httpx.Response(200, json={"value": [{"id": "drive", "webUrl": f"https://{HOST}/personal/owner/Documents"}] + (
                [{"id": self.library, "webUrl": f"https://{HOST}/personal/owner/Archive"}] if self.library != "drive" else [])})
        if path == "/v1.0/drives/drive":
            assert request.url.params["$select"] == "sharePointIds"
            return refused(self.old_drive) if self.old_drive != 200 else httpx.Response(200, json={
                "sharePointIds": {**ids, "siteUrl": f"https://{HOST}/personal/owner"}})
        self.requests.append(("file", who))
        if path not in (f"/v1.0/drives/{self.library}/items/{GUID}", f"/v1.0/drives/{self.library}/items/{self.item}"):
            return refused(404)   # an item id belongs to its library
        return refused(self.file) if self.file != 200 else httpx.Response(200, json={
            "id": self.item, "name": self.name, "file": {}, "eTag": ETAG, "size": 5, "parentReference": {"driveId": self.library},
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


async def resolve(monkeypatch, app="pool-app", link=LINK, attachment="att"):
    """What a first capture of the attachment does."""
    async def no_earlier_capture(*args):
        return None
    monkeypatch.setattr(chat_capture, "_known_file", no_earlier_capture)
    async with reader(app) as source:
        return await chat_capture._resolve_attachment(None, None, source, attachment, "m",
                                                      {"contentUrl": link, "name": "plan.xlsx"})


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
    assert chat_capture._file_exclusion(caught.value) == {
        "reason": "not_found", "http_status": 404, "code": "itemNotFound", "link_readings": 1}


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


@pytest.mark.parametrize("path,site", [
    ("/:x:/g/personal/owner/T0ken", ["personal", "owner"]), ("/:fl:/g/personal/owner/T0ken", ["personal", "owner"]),
    ("/:wb:/s/Team/T0ken", ["sites", "Team"]), ("/:tomorrow:/t/Team/T0ken", ["teams", "Team"]),
    ("/:X:/S/Team/T0ken", ["sites", "Team"]), ("/:w:/p/john/T0ken", ["personal", "john"]),
    ("/:x:/g/T0ken", []), ("/:x:/g/sites/Team/Sub/T0ken", ["sites", "Team", "Sub"]), ("/:x:/s/Team/Sub/T0ken", ["sites", "Team", "Sub"]),
    ("/personal/owner/_layouts/15/guestaccess.aspx?share=T0ken", ["personal", "owner"]),
    ("/:fl:/g/contentstorage/CSP_1/T0ken", ["contentstorage", "CSP_1"]), ("/:fl:/g/contentstorage/T0ken", None),
    ("/:x:/q/owner/T0ken", None), ("/:x:/g/portal/x/T0ken", None), ("/:x:/s/../T0ken", None), ("/:x:/s/T0ken", None),
    ("/personal/owner/_layouts/15/guestaccess.aspx?docid=1&authkey=2", None),
])
def test_a_sharing_link_is_read_by_its_shape_not_by_a_list_of_types(path, site):
    from urllib.parse import urlsplit
    from shared.graph_file_reference import is_sharing_link, sharing_site
    parsed = urlsplit(f"https://{HOST}{path}")
    assert is_sharing_link(parsed) and sharing_site(parsed) == site


@pytest.mark.parametrize("path", [":fl:/g/personal/owner", ":wb:/g/personal/owner", ":tomorrow:/g/personal/owner", ":x:/g"])
async def test_the_file_behind_any_link_type_is_found(monkeypatch, certificate, microsoft, path):
    """Live 2026-12-22: SharePoint ignores the type in the link; /:fl:/ and /:zz:/ name the same file as /:x:/. We knew
    one-letter types only, never asked, and recorded the shares API's 404 as "not found"."""
    assert (await resolve(monkeypatch, link=f"https://{HOST}/{path}/OPAQUE"))["id"] == "real"


@pytest.mark.parametrize("share", [403, 404])
async def test_a_sharing_link_we_cannot_read_stays_open(monkeypatch, certificate, microsoft, share):
    microsoft.share = share
    with pytest.raises(ChatFileLookupIncomplete) as caught:
        await resolve(monkeypatch, link=f"https://{HOST}/:x:/q/owner/OPAQUE")
    assert caught.value.target_diagnostics["lookup_stage"] == "sharing_form"
    assert not chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")


SHORT = f"https://{HOST}/:x:/p/john_doe/OPAQUE"
OWNERS = {"u1": ("john.doe@contoso.com", "/personal/owner"), "u2": ("johnny@contoso.com", "/personal/johnny"),
          "u3": ("john_doe@old.com", None)}


async def test_a_short_personal_link_finds_the_file_in_its_owners_onedrive(monkeypatch, certificate, microsoft):
    """/:x:/p/john/ (Microsoft's own example) carries the owner's short name; the site is /personal/john_contoso_com.
    Asking for /personal/john answers 404, which says nothing about the file."""
    microsoft.share, microsoft.owners = 403, OWNERS
    assert (await resolve(monkeypatch, link=SHORT))["id"] == "real"
    assert [user for what, user in microsoft.requests if what == "owner"] == ["u1", "u3"]   # same short name only


@pytest.mark.parametrize("owners,file", [({}, 200), ({"u2": OWNERS["u2"]}, 200), (OWNERS, 404)])
async def test_a_short_personal_link_is_never_recorded_missing(monkeypatch, certificate, microsoft, owners, file):
    microsoft.share, microsoft.owners, microsoft.file = 403, owners, file
    with pytest.raises(ChatFileLookupIncomplete) as caught:
        await resolve(monkeypatch, link=SHORT)
    assert not chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")


async def test_a_file_renamed_after_it_was_shared_is_the_same_file(monkeypatch, certificate, microsoft):
    microsoft.name = "plan final.xlsx"
    assert (await resolve(monkeypatch))["name"] == "plan final.xlsx"


DIRECT = f"https://{HOST}/personal/owner/Documents/Microsoft%20Teams%20Chat%20Files/plan.xlsx"


@pytest.mark.parametrize("share", [403, 404])
@pytest.mark.parametrize("link", [DIRECT, DIRECT.replace("/personal/", "/:fl:/r/personal/")])
async def test_a_file_renamed_since_a_direct_link_was_sent_is_found_by_its_own_id(monkeypatch, microsoft, share, link):
    """Teams sends a file as its path plus, as the attachment id, the file's own id (chatMessage docs: the GUID in the
    driveItem's eTag). A rename or a move inside the site breaks the path, not the id. No certificate is needed."""
    microsoft.share, microsoft.name = share, "plan final.xlsx"
    assert (await resolve(monkeypatch, link=link, attachment=GUID.upper()))["name"] == "plan final.xlsx"


@pytest.mark.parametrize("attachment,file,settled", [
    (GUID, 404, True),              # not under its path, not under its id
    ("not-a-file-id", 200, True),   # no id to ask for: as before
    (GUID, 403, False), (GUID, 423, False),   # the id question was not answered
])
async def test_a_direct_links_file_is_missing_only_when_its_id_is_too(monkeypatch, microsoft, attachment, file, settled):
    microsoft.share, microsoft.file = 403, file
    with pytest.raises(ChatGraphError) as caught:
        await resolve(monkeypatch, link=DIRECT, attachment=attachment)
    assert chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT") is settled


async def resolve_known(monkeypatch, link=DIRECT, etag=ETAG):
    """A file an earlier backup stored: drive item "real" of the library "drive"."""
    async def earlier_capture(*args):
        return "drive", "real", etag
    monkeypatch.setattr(chat_capture, "_known_file", earlier_capture)
    async with reader() as source:
        return await chat_capture._resolve_attachment(None, None, source, "att", "m", {"contentUrl": link, "name": "plan.xlsx"})


@pytest.mark.parametrize("link", [DIRECT, LINK, SHORT])
async def test_a_stored_file_moved_to_another_library_of_its_site_is_found_by_its_own_id(monkeypatch, microsoft, link):
    """The stored item id belongs to the library the file left, so it answers 404 after the move. Whatever the link
    looks like, the stored eTag carries the file's own id. No certificate and no owner lookup is needed."""
    microsoft.library, microsoft.item = "archive", "moved"
    item = await resolve_known(monkeypatch, link)
    assert (item["parentReference"]["driveId"], item["id"]) == ("archive", "moved")
    assert not {"sharing link", "owner"} & {what for what, _ in microsoft.requests}


async def test_a_stored_file_is_found_after_its_first_library_was_deleted(monkeypatch, microsoft):
    """The library cannot name its site any more, the link still does."""
    microsoft.library, microsoft.item, microsoft.old_drive = "archive", "moved", 404
    for link in (DIRECT, LINK):
        assert (await resolve_known(monkeypatch, link))["id"] == "moved"


@pytest.mark.parametrize("change,settled", [
    (dict(file=404, library="archive"), True),       # in no library of the site: deleted, or in another site
    (dict(old_drive=404, site=404, library="archive"), True),   # its library and its site are gone
    (dict(old_drive=403, library="archive"), False), (dict(file=403, library="archive"), False),   # not answered
])
async def test_a_stored_file_is_missing_only_when_no_library_of_its_site_has_it(monkeypatch, microsoft, change, settled):
    for name, value in change.items():
        setattr(microsoft, name, value)
    with pytest.raises(ChatGraphError) as caught:
        await resolve_known(monkeypatch)
    assert chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT") is settled


async def test_a_stored_file_without_its_own_id_is_judged_by_its_stored_item_id_as_before(monkeypatch, microsoft):
    microsoft.library = "archive"
    with pytest.raises(ChatGraphError) as caught:
        await resolve_known(monkeypatch, etag="v1")
    assert caught.value.status_code == 404
