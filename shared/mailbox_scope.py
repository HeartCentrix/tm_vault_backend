"""Resolve the resource split between a shared/room mailbox and its Entra account."""
from sqlalchemy import and_, or_, select
from sqlalchemy.orm import aliased

from shared.models import Resource, ResourceType


MAILBOXES = (ResourceType.SHARED_MAILBOX, ResourceType.ROOM_MAILBOX)
ACCOUNT_CONTENT = (ResourceType.USER_CALENDAR, ResourceType.USER_CONTACTS)


def content_children(parent):
    """Recovery and export must see the same calendar and contacts for a mailbox."""
    scope = Resource.parent_resource_id == parent.id
    if parent.type in MAILBOXES and parent.external_id:
        account = aliased(Resource)
        scope = or_(scope, and_(
            Resource.type.in_(ACCOUNT_CONTENT),
            Resource.parent_resource_id.in_(select(account.id).where(
                account.tenant_id == parent.tenant_id,
                account.external_id == parent.external_id,
                account.type == ResourceType.ENTRA_USER)),
        ))
    return and_(Resource.tenant_id == parent.tenant_id, scope)


async def export_siblings(session, picked):
    parent = await session.get(Resource, picked.parent_resource_id) if picked.parent_resource_id else picked
    if parent is None or parent.tenant_id != picked.tenant_id:
        return []
    scope = or_(Resource.id == parent.id, content_children(parent))
    if (parent.type == ResourceType.ENTRA_USER and parent.external_id
            and picked.type in ACCOUNT_CONTENT):
        # The mail lives on a separate Tier 1 resource. Discovery only
        # defers USER_MAIL when this mailbox covers the account.
        scope = or_(scope, and_(
            Resource.type.in_(MAILBOXES), Resource.external_id == parent.external_id,
            Resource.archived_at.is_(None),
            or_(Resource.sla_policy_id.is_not(None), parent.sla_policy_id is None),
        ))
    return (await session.scalars(select(Resource).where(
        Resource.tenant_id == picked.tenant_id, Resource.id != picked.id, scope))).all()
