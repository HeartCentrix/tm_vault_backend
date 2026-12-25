"""Exercise real routes and encrypted storage without contacting any provider."""
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select

from shared import audit, models, security
from test_file_download_s3_postgres import drive, _load

pytestmark = pytest.mark.integration


async def test_notifications(drive, monkeypatch):
    api = _load("notification_api", "services/alert-service/main.py")
    monkeypatch.setattr(security.settings, "ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr(api, "async_session_factory", drive.factory)
    monkeypatch.setattr(api, "post_webhook", AsyncMock())
    monkeypatch.setattr(api, "send_email", AsyncMock())
    monkeypatch.setattr(audit, "emit_audit_event", AsyncMock())
    tid = str(drive.tenant)
    roles = ["TENANT_ADMIN"]

    async def sessions():
        async with drive.factory() as db:
            yield db
            await db.commit()

    api.app.dependency_overrides[api.get_db] = sessions
    def token():
        return {"Authorization": "Bearer " + security.create_access_token({
            "sub": str(uuid4()), "email": "admin@example.invalid", "roles": roles,
            "tenantIds": [tid],
        })}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app),
                                base_url="http://test", headers=token()) as c:
        alerts = "/api/v1/alerts"
        settings = alerts + "/notifications/settings"
        hooks = alerts + "/webhooks"
        assert (await c.get(settings, params={"tenantId": str(uuid4())})).status_code == 403
        roles.clear()
        assert (await c.get(settings, headers=token())).status_code == 403
        prefs = (await c.get(settings)).json()
        assert not prefs["emailEnabled"]
        prefs.update(emailEnabled=True, slackEnabled=True)
        assert (await c.put(settings, json=prefs)).status_code == 422
        prefs.update(recipients=["user@example.invalid"])
        assert (await c.put(settings, json=prefs)).status_code == 200
        url = "https://1.1.1.1/private-token"
        created = await c.request("POST", hooks, json={"url": url, "name": "Ops"})
        assert created.status_code == 200, created.text
        hook = created.json()
        assert "url" not in hook
        assert (await c.get(hooks)).json() == [hook]
        assert (await c.get(settings)).json() == prefs
        async with drive.factory() as db:
            encrypted = await db.scalar(select(models.TenantSecret.encrypted_payload))
            assert encrypted and "private-token" not in encrypted and "user@" not in encrypted
        path = hooks + "/" + hook["id"]
        api.post_webhook.side_effect = RuntimeError(url)
        rejected = await c.request("POST", path + "/test")
        assert rejected.status_code == 502 and url not in rejected.text
        api.post_webhook.side_effect = None
        assert (await c.request("POST", path + "/test")).status_code == 200
        api.post_webhook.reset_mock()
        payload = dict(type="SLA_VIOLATION", tenant_id=tid, message="private", severity="WARNING")
        assert (await c.request("POST", alerts, json=payload)).status_code == 201
        api.post_webhook.assert_not_awaited()
        payload["severity"] = "CRITICAL"
        for _ in range(2):
            assert (await c.request("POST", alerts, json=payload)).status_code == 200
        api.post_webhook.assert_awaited_once()
        assert "private" not in api.post_webhook.await_args.args[2]
        api.send_email.assert_awaited_once()
        assert (await c.delete(path)).status_code == 204
        assert (await c.get(hooks)).json() == []
        assert (await c.request("POST", path + "/test")).status_code == 404
