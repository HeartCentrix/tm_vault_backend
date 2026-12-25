"""Tenants past one Graph page (>999 users or groups, >50 group members/owners, >999 contacts)
must be captured in full. GraphClient._get follows @odata.nextLink, so the directory's users and
groups and ENTRA_USER contacts are complete. The group owners/members $batch with $top=50 was
always rejected by graph_batch's paginated-URL check (a $batch sub-response cannot follow
nextLink) and only then fell back to the paged per-group reads; those paged reads now run
directly."""
from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import os
import pathlib
import sys
import uuid
import zipfile
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_spec = importlib.util.spec_from_file_location("bw_entra_dir_pages", _REPO_ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_entra_dir_pages"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)

from shared.graph_client import GraphClient  # noqa: E402

BASE = "https://graph.microsoft.com/v1.0"


def _paged(prefix, total, per_page, path, request):
    page = int(request.url.params.get("page", "0"))
    start = page * per_page
    body = {"value": [{"id": f"{prefix}{i}", "displayName": f"{prefix}{i}"}
                      for i in range(start, min(start + per_page, total))]}
    if start + per_page < total:
        body["@odata.nextLink"] = f"{BASE}{path}?page={page + 1}"
    return httpx.Response(200, json=body)


def _respond(request):
    path = request.url.path.replace("/v1.0", "")
    sizes = {"/users": ("u", 1004, 999), "/groups": ("g", 1, 999),
             "/groups/g0/owners": ("o", 60, 50), "/groups/g0/members": ("m", 120, 50),
             "/users/u1/contacts": ("c", 1500, 999)}
    if path in sizes:
        return _paged(*sizes[path], path, request)
    if path == "/directoryRoles":
        return httpx.Response(200, json={"value": [{"id": "active-role"}]})
    if path == "/roleManagement/directory/roleDefinitions":
        if "$top" in request.url.params or "$expand" in request.url.params:
            return httpx.Response(400, json={"error": {"code": "Request_UnsupportedQuery"}})
        page = int(request.url.params.get("page", "0"))
        body = {"value": [{"id": f"role-{page}", "isBuiltIn": page == 0,
                           "rolePermissions": [{"allowedResourceActions": ["read"]}]}]}
        if not page:
            body["@odata.nextLink"] = f"{BASE}{path}?page=1"
        return httpx.Response(200, json=body)
    if path == "/identity/conditionalAccess/authenticationContextClassReferences":
        if "$top" in request.url.params:
            return httpx.Response(400, json={"error": {"code": "Request_UnsupportedQuery"}})
        return httpx.Response(200, json={"value": [{"id": "context"}]})
    if path == "/policies/authenticationStrengthPolicies":
        if "$top" in request.url.params:
            return httpx.Response(400, json={"error": {"code": "Request_UnsupportedQuery"}})
        return httpx.Response(200, json={"value": [{"id": "strength"}]})
    if path == "/identity/conditionalAccess/authenticationStrength/policies":
        return httpx.Response(400, json={"error": {"code": "Request_UnsupportedQuery"}})
    if path.startswith("/auditLogs/"):
        return httpx.Response(403, json={"error": {"code": "Authentication_MSGraphPermissionMissing"}})
    if path == "/identityProtection/riskyUsers":
        return httpx.Response(403, json={"error": {"code": "Forbidden"}})
    if path == "/identity/conditionalAccess/policies":
        return httpx.Response(400, json={"error": {"code": "BadRequest"}})
    if path in {"/identity/conditionalAccess/namedLocations", "/security/alerts_v2"}:
        return httpx.Response(200, json={"value": []})
    if path == "/policies/identitySecurityDefaultsEnforcementPolicy":
        return httpx.Response(200, json={"id": "defaults"})
    return httpx.Response(404, json={"error": {"code": "NotFound"}})


@pytest.fixture
def client(monkeypatch, request):
    c = GraphClient("app", "secret", "tenant")
    monkeypatch.setattr(c, "_get_token", AsyncMock(return_value="token"))
    monkeypatch.setattr("shared.graph_rate_limiter.graph_rate_limiter.acquire", AsyncMock())
    scenario = getattr(request, "param", None)

    def respond(http_request):
        if scenario == "app-audit-export":
            path = http_request.url.path.removeprefix("/v1.0")
            known = {"/applications": "registration", "/servicePrincipals": "principal",
                     "/auditLogs/directoryAudits": "audit", "/auditLogs/signIns": "sign-in"}
            if path in known:
                return httpx.Response(200, json={"value": [{"id": known[path]}]})
        path = http_request.url.path.removeprefix("/v1.0")
        if scenario == "no-policy-read" and path in {
            "/identity/conditionalAccess/policies", "/policies/identitySecurityDefaultsEnforcementPolicy",
        }:
            return httpx.Response(403, json={"error": {"code": "Authorization_RequestDenied"}})
        if scenario == "intune-unlicensed":
            if path.startswith("/deviceManagement/") or path == "/auditLogs/directoryAudits":
                return httpx.Response(400, json={"error": {"code": "BadRequest",
                                                           "message": "Request not applicable to target tenant."}})
            if path == "/devices":
                return httpx.Response(200, json={"value": []})
        if path == "/devices" and scenario == "device-owners":
            return httpx.Response(200, json={"value": [{"id": "d1"}, {"id": "d2"}]})
        if path.startswith("/deviceManagement/") and scenario == "device-owners":
            return httpx.Response(200, json={"value": []})
        if scenario == "contacts" and path.startswith("/users/u1/"):
            if path.endswith("/contacts/delta"):
                return httpx.Response(200, json={"value": [{"id": "c1", "parentFolderId": "f"}], "@odata.deltaLink": f"{BASE}{path}?token=1"})
            return httpx.Response(200, json={"value": []})
        if path == "/devices/d1/registeredOwners":
            return httpx.Response(200, json={"value": [{"id": "o", "displayName": "A", "userPrincipalName": "a@x.invalid"}]})
        if path == "/devices/d2/registeredOwners":
            return httpx.Response(c.owners_of_d2, json={"error": {"code": "x"}})
        if http_request.url.path.endswith("/groups/g0/members"):
            if scenario == "partial-members" and http_request.url.params.get("page") == "1":
                return httpx.Response(403, json={"error": {"code": "Forbidden"}})
            if scenario == "empty-members":
                return httpx.Response(200, json={"value": []})
        return _respond(http_request)

    http = httpx.AsyncClient(transport=httpx.MockTransport(respond))

    @asynccontextmanager
    async def session(*a, **k):
        yield http
    monkeypatch.setattr(c, "_http_session", session)
    return c


@pytest.mark.parametrize("hardened", [True, False])
def test_directory_users_and_group_members_span_every_page(client, monkeypatch, hardened):
    if not hardened:
        monkeypatch.setattr(client, "_get", client._get_legacy)
    batched = []

    async def batch(reqs):
        batched.append(reqs)
        return {}
    monkeypatch.setattr(client, "batch", batch)
    rows = []

    class _Sess:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *e):
            return False

        def add_all(self, items):
            rows.extend(items)

        async def commit(self):
            pass

    monkeypatch.setattr(_bw, "async_session_factory", _Sess)
    worker = SimpleNamespace(worker_id="t", ENTRA_DIRECTORY_CATEGORIES=_bw.BackupWorker.ENTRA_DIRECTORY_CATEGORIES,
                             _should_partition_entra=lambda: False)
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Dir", external_id="tenant")
    snapshot = SimpleNamespace(id=uuid.uuid4(), job_id=uuid.uuid4())
    asyncio.run(_bw.BackupWorker.backup_entra_directory(
        worker, client, resource, snapshot, SimpleNamespace(id=uuid.uuid4()),
        {"partitionFilter": {"categoryIds": ["USERS", "GROUPS"]}}))
    users = [r for r in rows if r.item_type == "ENTRA_DIR_USER"]
    groups = [r for r in rows if r.item_type == "ENTRA_DIR_GROUP"]
    assert len(users) == 1004
    assert len(groups) == 1
    raw = groups[0].extra_data["raw"]
    assert len(raw["_owners"]) == 60 and len(raw["_members"]) == 120 and raw["_memberCount"] == 120
    assert raw["_members_complete"] is True
    assert batched == [], "owners/members are paged reads, never a $batch that cannot follow nextLink"


@pytest.fixture
def directory_capture(monkeypatch, client):
    rows = []

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        def add_all(self, items):
            rows.extend(items)

        async def commit(self):
            pass

    monkeypatch.setattr(_bw, "async_session_factory", Session)

    def capture(*categories):
        worker = SimpleNamespace(worker_id="t", ENTRA_DIRECTORY_CATEGORIES=_bw.BackupWorker.ENTRA_DIRECTORY_CATEGORIES)
        resource = SimpleNamespace(id=uuid.uuid4(), display_name="Dir", external_id="tenant")
        snapshot = SimpleNamespace(id=uuid.uuid4(), job_id=uuid.uuid4())
        result = asyncio.run(_bw.BackupWorker.backup_entra_directory(
            worker, client, resource, snapshot, SimpleNamespace(id=uuid.uuid4()),
            {"partitionFilter": {"categoryIds": list(categories)}}))
        return rows, result

    return capture


def test_role_definitions_keep_permissions_and_follow_next_link(directory_capture):
    rows, _ = directory_capture("ROLES")
    definitions = {row.external_id: row.extra_data["raw"].get("rolePermissions") for row in rows}
    assert definitions == {
        "active-role": None,
        "role-0": [{"allowedResourceActions": ["read"]}],
        "role-1": [{"allowedResourceActions": ["read"]}],
    }


def test_supported_authentication_collections_keep_recovery_buckets(directory_capture):
    rows, _ = directory_capture("SECURITY")
    buckets = {row.external_id: row.extra_data["raw"]["_sec_bucket"] for row in rows}
    assert buckets == {"context": "Authentication Contexts", "strength": "Authentication Strengths", "defaults": "Policies"}


def test_new_directory_collections_are_exportable_without_enabling_restore(directory_capture, monkeypatch):
    restore_path = _REPO_ROOT / "workers" / "restore-worker"
    monkeypatch.syspath_prepend(str(restore_path))
    from entra_export import format_section_json
    from entra_restore import EntraRestoreEngine

    rows, _ = directory_capture("ROLES", "SECURITY")
    captured = {row.external_id: row for row in rows}
    ids = {"role-0", "role-1", "context", "strength"}
    assert ids <= captured.keys()
    plan = EntraRestoreEngine.build_plan(rows, sections=None)
    writable_ids = {row.external_id for group in plan.sections.values() for row in group}
    assert writable_ids == {"role-1"}
    assert {obj["id"] for obj in json.loads(format_section_json("roles", list(captured.values())))} >= ids


@pytest.mark.parametrize("client", ["app-audit-export"], indirect=True)
def test_entra_json_zip_uses_buckets_from_captured_rows(directory_capture, monkeypatch):
    monkeypatch.syspath_prepend(str(pathlib.Path(__file__).parent))
    from test_entra_user_profile_restore import _worker_module

    module = _worker_module()
    worker = module.RestoreWorker.__new__(module.RestoreWorker)
    published = {}

    async def upload(session, message, zip_bytes):
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
            published.update({name: json.loads(archive.read(name)) for name in archive.namelist()})
        return {"blob_path": "fixture.zip", "container": "exports", "download_url": "fixture"}

    monkeypatch.setattr(worker, "_publish_entra_zip", upload)
    rows, _ = directory_capture("ROLES", "SECURITY", "APPLICATIONS", "AUDIT")
    result = asyncio.run(worker._export_entra_zip(None, rows, {"snapshotIds": ["fixture"]},
        {"entraSections": ["roles", "security", "applications", "audit"], "format": "json"}))
    assert result["exported_count"] == 10
    assert {obj["id"] for obj in published["roles.json"]} == {"active-role", "role-0", "role-1"}
    assert [obj["id"] for obj in published["auth_contexts.json"]] == ["context"]
    assert [obj["id"] for obj in published["auth_strengths.json"]] == ["strength"]
    assert [obj["id"] for obj in published["security_defaults.json"]] == ["defaults"]
    assert [obj["id"] for obj in published["applications.json"]] == ["registration"]
    assert [obj["id"] for obj in published["service_principals.json"]] == ["principal"]
    assert [obj["id"] for obj in published["audit_logs.json"]] == ["audit"]
    assert [obj["id"] for obj in published["sign_in_logs.json"]] == ["sign-in"]


def test_legacy_read_only_items_are_reported_without_graph_writes(monkeypatch):
    monkeypatch.syspath_prepend(str(_REPO_ROOT / "workers" / "restore-worker"))
    from entra_restore import EntraRestoreEngine

    def item(kind, external_id, raw, **metadata):
        return SimpleNamespace(item_type=kind, id=uuid.uuid4(), external_id=external_id,
                               extra_data={"raw": raw, **metadata})

    blocked = [
        item("ENTRA_DIR_ROLE", "active", {"roleTemplateId": "template"}),
        item("ENTRA_DIR_ROLE", "built-in", {"isBuiltIn": True}),
        item("ENTRA_DIR_ROLE", "unknown", {}),
        item("ENTRA_DIR_SECURITY", "location", {"_sec_bucket": "Named Locations"}),
        item("ENTRA_DIR_SECURITY", "context", {"_sec_bucket": "Authentication Contexts"}, _sec_bucket="Conditional Access"),
        item("ENTRA_DIR_INTUNE", "device", {"_intune_bucket": "Devices"}),
        item("ENTRA_DIR_APPLICATION", "principal", {"_app_bucket": "Enterprise Applications"}, _app_bucket="App Registrations"),
    ]
    graph = SimpleNamespace(_post=AsyncMock(side_effect=AssertionError("export-only rows never reach Graph")))
    result = asyncio.run(EntraRestoreEngine(graph, None).run(blocked))
    assert result["skipped"] == len(blocked)
    assert result["updated"] == result["created"] == result["unchanged"] == 0

    writable = [
        item("ENTRA_DIR_ROLE", "custom", {"isBuiltIn": False}),
        item("ENTRA_DIR_SECURITY", "policy", {}, _sec_bucket="Conditional Access"),
        item("ENTRA_DIR_INTUNE", "compliance", {"_intune_bucket": "Compliance Policies",
                                                "@odata.type": "#microsoft.graph.windows10CompliancePolicy"}),
        item("ENTRA_DIR_APPLICATION", "registration", {"_app_bucket": "App Registrations"}),
        item("ENTRA_DIR_APPLICATION", "legacy-registration", {"appId": "legacy"}),
    ]
    plan = EntraRestoreEngine.build_plan(writable, sections=None)
    assert {row.external_id for group in plan.sections.values() for row in group} == {
        "custom", "policy", "compliance", "registration", "legacy-registration",
    }


def test_permission_gaps_are_distinct_from_successful_empty_collections(directory_capture):
    _, result = directory_capture("AUDIT", "SECURITY")
    gaps = result["entra_coverage_gaps"]
    assert gaps["/auditLogs/directoryAudits"] == {"category": "AUDIT", "httpStatus": 403, "optional": True}
    assert gaps["/identity/conditionalAccess/policies"] == {"category": "SECURITY", "httpStatus": 400, "optional": False}
    assert "/identity/conditionalAccess/namedLocations" not in gaps
    assert result["entra_capture_incomplete"] is True


@pytest.mark.parametrize("client", ["no-policy-read"], indirect=True)
def test_missing_policy_read_permission_is_an_optional_security_gap(directory_capture):
    """TM's app has no Policy.Read.All: CA policies and security defaults answer 403."""
    _, result = directory_capture("SECURITY")
    gaps = result["entra_coverage_gaps"]
    assert gaps["/identity/conditionalAccess/policies"] == {"category": "SECURITY", "httpStatus": 403, "optional": True}
    assert gaps["/policies/identitySecurityDefaultsEnforcementPolicy"] == {
        "category": "SECURITY", "httpStatus": 403, "optional": True}
    assert not result.get("entra_capture_incomplete")


@pytest.mark.parametrize("client", ["intune-unlicensed"], indirect=True)
def test_unlicensed_intune_400_is_optional_but_other_optional_400_stays_required(directory_capture):
    _, result = directory_capture("INTUNE", "AUDIT")
    gaps = result["entra_coverage_gaps"]
    for path in ("/deviceManagement/deviceCompliancePolicies", "/deviceManagement/deviceConfigurations"):
        assert gaps[path] == {"category": "INTUNE", "httpStatus": 400, "optional": True}
    assert gaps["/auditLogs/directoryAudits"] == {"category": "AUDIT", "httpStatus": 400, "optional": False}
    assert result["entra_capture_incomplete"] is True


@pytest.mark.parametrize("client", ["device-owners"], indirect=True)
@pytest.mark.parametrize("status,required", [(403, False), (404, False), (500, True)])
def test_owners_of_devices_that_were_not_read_are_a_named_gap(directory_capture, client, status, required):
    """Asked as production asks: the $batch the owners were meant for is refused by our own client, before it is sent."""
    client.owners_of_d2 = status
    rows, result = directory_capture("INTUNE")
    assert {r.external_id: r.extra_data["raw"].get("_owner_display") for r in rows} == {"d1": "A", "d2": None}
    assert result["entra_coverage_gaps"] == {"/devices/{id}/registeredOwners": {
        "category": "INTUNE", "httpStatus": status, "optional": not required, "affectedObjects": 1}}
    assert result["entra_capture_incomplete"] is required


def _first_answer_is_500(client, monkeypatch, wanted=lambda url: True):
    """Of every page whose address is ``wanted``. Returns the addresses."""
    met, real = set(), client._http_session

    @asynccontextmanager
    async def session(*a, **k):
        async with real(*a, **k) as http:
            async def get(url, params=None, **more):
                page = str(httpx.URL(url, params=params) if params else url)
                if page not in met and wanted(page):
                    met.add(page)
                    return httpx.Response(500, request=httpx.Request("GET", url))
                return await http.get(url, params=params, **more)
            yield SimpleNamespace(get=get)

    monkeypatch.setattr(client, "_http_session", session)
    monkeypatch.setattr("shared.graph_client.asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": AsyncMock()}))
    return met


@pytest.mark.parametrize("client", ["device-owners"], indirect=True)
def test_one_passing_500_does_not_make_the_directory_partial(directory_capture, client, monkeypatch):
    """One request per device and two per group: at 8,000 devices one 500 in 10,000 answers met every second run."""
    client.owners_of_d2 = 200
    met = _first_answer_is_500(client, monkeypatch)
    rows, result = directory_capture("INTUNE", "GROUPS")
    assert len(met) > 5 and "entra_coverage_gaps" not in result
    group, = [r.extra_data["raw"] for r in rows if r.item_type == "ENTRA_DIR_GROUP"]
    assert len(group["_owners"]) == 60 and len(group["_members"]) == group["_memberCount"] == 120


@pytest.mark.parametrize("client", ["contacts"], indirect=True)
def test_one_passing_500_of_a_users_contacts_names_nothing(client, monkeypatch):
    """Which contacts have a photo, and the purged ones: read for every user at every run."""
    met = _first_answer_is_500(client, monkeypatch, lambda url: "singleValueExtendedProperties" in url)
    gaps, errors = _bw.CaptureGaps(), []
    asyncio.run(_bw._backup_contacts_for_user(client, "u1", photo_store=AsyncMock(), enumeration_errors=errors, gaps=gaps))
    assert len(met) == 2 and not gaps.note() and not errors


@pytest.mark.parametrize("client", ["intune-unlicensed"], indirect=True)
def test_unlicensed_intune_alone_does_not_degrade_the_snapshot(directory_capture):
    _, result = directory_capture("INTUNE")
    assert set(result["entra_coverage_gaps"]) == {
        "/deviceManagement/deviceCompliancePolicies", "/deviceManagement/deviceConfigurations"}
    assert not result.get("entra_capture_incomplete")


@pytest.mark.parametrize("client,complete", [("partial-members", False), ("empty-members", True)], indirect=["client"])
def test_group_membership_evidence_distinguishes_failed_pagination_from_empty_membership(directory_capture, complete):
    rows, result = directory_capture("GROUPS")
    raw = rows[0].extra_data["raw"]
    if complete:
        assert raw["_members_complete"] is True and raw["_members"] == []
        assert "entra_coverage_gaps" not in result
    else:
        assert not raw.get("_members_complete") and "_members" not in raw
        assert result["entra_coverage_gaps"]["/groups/{id}/members"] == {
            "category": "GROUPS", "httpStatus": 403, "optional": True, "affectedObjects": 1,
        }


def test_entra_user_contacts_span_every_page(client):
    assert len(asyncio.run(client.get_user_contacts("u1"))["value"]) == 1500
