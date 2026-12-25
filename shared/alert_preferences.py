"""Tenant alert preferences, encrypted alongside tenant credentials."""
from typing import Literal
from uuid import UUID

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy import select

from shared.models import Tenant, TenantSecret
from shared.notification_delivery import mailbox
from shared.security import encrypt_secret, decrypt_secret

SECRET_TYPE = "ALERT_NOTIFICATIONS"
LEVELS = ("low", "medium", "high", "critical")


def level(severity: str) -> str:
    value = severity.lower()
    return value if value in LEVELS else {"warning": "medium", "error": "high"}.get(value, "low")


class Preferences(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    emailEnabled: bool = False
    slackEnabled: bool = False
    teamsEnabled: bool = False
    recipients: list[str] = Field(default_factory=list, max_length=20)
    alertThresholds: dict[str, bool] = Field(default_factory=lambda: {
        "critical": True, "high": True, "medium": False, "low": False,
    })

    @field_validator("recipients")
    @classmethod
    def addresses(cls, values):
        return list(dict.fromkeys(mailbox(v.strip()) for v in values))

    @model_validator(mode="after")
    def complete(self):
        if set(self.alertThresholds) != set(LEVELS):
            raise ValueError("Specify all four alert levels")
        if self.emailEnabled and not self.recipients:
            raise ValueError("Add an email recipient")
        return self


class Hook(BaseModel):
    id: UUID
    name: str
    channel: Literal["slack", "teams"]
    url: str
    createdAt: str

    def public(self):
        return self.model_dump(mode="json", exclude={"url"}) | {"enabled": True}


class Config(BaseModel):
    preferences: Preferences = Field(default_factory=Preferences)
    hooks: list[Hook] = Field(default_factory=list)

    def find(self, hook_id):
        for hook in self.hooks:
            if hook.id == hook_id:
                return hook
        raise HTTPException(404, "Webhook not found")


async def load_config(db, tenant_id, *, write=False):
    if write:
        # Serialize initial creation as well as changes to different sections.
        tenant = await db.scalar(select(Tenant.id).where(Tenant.id == tenant_id).with_for_update())
        if not tenant:
            raise HTTPException(404, "Tenant not found")
    row = (await db.execute(select(TenantSecret).where(
        TenantSecret.tenant_id == tenant_id, TenantSecret.type == SECRET_TYPE,
    ))).scalar_one_or_none()
    if row is None:
        if write:
            row = TenantSecret(tenant_id=tenant_id, type=SECRET_TYPE, name="Alert notifications")
            db.add(row)
        return row, Config()
    try:
        return row, Config.model_validate_json(decrypt_secret(row.encrypted_payload.encode()))
    except Exception:
        raise HTTPException(503, "Cannot read notification settings") from None


async def save_config(db, row, config):
    try:
        row.encrypted_payload = encrypt_secret(config.model_dump_json()).decode()
    except RuntimeError:
        raise HTTPException(503, "Notification encryption unavailable") from None
    await db.flush()
