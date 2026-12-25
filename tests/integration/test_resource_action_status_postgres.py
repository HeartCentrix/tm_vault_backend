"""Both Protection listings must expose backup restrictions without hiding recovery points."""
from datetime import datetime

import pytest

from shared import models
from test_file_download_s3_postgres import drive, _load

pytestmark = pytest.mark.integration


async def test_resource_action_states_survive_both_listings(drive):
    api = _load("resource_action_status", "services/resource-service/main.py")
    when = datetime(2026, 3, 4)
    async with drive.factory.begin() as db:
        for status in models.ResourceStatus:
            db.add(models.Resource(tenant_id=drive.tenant, external_id=status.value, display_name=status.value,
                                   status=status, type=models.ResourceType.SHAREPOINT_SITE, last_backup_at=when))
    async with drive.factory() as db:
        options = dict(tenantId=str(drive.tenant), db=db, page=1, size=50,
                       query=None, status=None, sla=None, includeHidden=False)
        all_rows = await api.list_resources(types="SHAREPOINT_SITE", **options)
        typed = await api.get_resources_by_type(type="SHAREPOINT_SITE", **options)
    for response in (all_rows, typed):
        rows = {row["name"]: row for row in response["items"]}
        for status in ("INACCESSIBLE", "SUSPENDED", "PENDING_DELETION"):
            assert rows[status]["status"] == status.lower()
            assert rows[status]["last_backup"] == when.isoformat()
        assert rows["ACTIVE"]["status"] == "protected"
        assert rows["DISCOVERED"]["status"] == "discovered"
