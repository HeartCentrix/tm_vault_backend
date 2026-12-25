"""EntraRestoreEngine — AFI-parity restore pipeline for the 8 Entra
Directory sections. Mirrors the MailRestoreEngine architecture.

Five phases:
    plan             filter items by item_type + read-only buckets,
                     honour UI section allowlist
    sieve            live-fetch existence + fingerprints via $batch
    diff             classify each object: unchanged | updated | created
    dispatch         PATCH / POST per section in dependency order
    rebind           group + admin-unit membership reconcile
    report           per-section counters + per-item results

See docs/superpowers/specs/2026-04-20-entra-download-and-restore-design.md
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from uuid import UUID

from shared.config import settings
from shared.graph_client import GraphClient
from shared._graph_retry import _is_retryable, _retry_after_seconds
from shared.restore_passes import ThrottlePasses, is_throttle_failure, item_done, item_failed
from shared.graph_entra import SECTION_SPECS, SectionSpec


# Map UI section labels → the item_type those rows were backed up as.
# The download allowlist is wider than restore; here we only list
# restorable sections.
UI_SECTION_TO_ITEM_TYPE: Dict[str, str] = {
    "users": "ENTRA_DIR_USER",
    "groups": "ENTRA_DIR_GROUP",
    "roles": "ENTRA_DIR_ROLE",
    "applications": "ENTRA_DIR_APPLICATION",
    "security": "ENTRA_DIR_SECURITY",
    "adminunits": "ENTRA_DIR_ADMIN_UNIT",
    "intune": "ENTRA_DIR_INTUNE",
}

# Section restore order — earlier sections' objects may be referenced
# by later sections (role assignments reference users/groups, etc.).
SECTION_ORDER: Tuple[str, ...] = (
    "ENTRA_DIR_ROLE",          # custom role definitions first
    "ENTRA_DIR_USER",
    "ENTRA_DIR_GROUP",
    "ENTRA_DIR_ADMIN_UNIT",
    "ENTRA_DIR_APPLICATION",
    "ENTRA_DIR_SECURITY",
    "ENTRA_DIR_INTUNE",
)


# ---- Plan types ----

@dataclass
class EntraPlan:
    """Phase-1 output: items bucketed by item_type."""
    sections: Dict[str, List[Any]] = field(default_factory=dict)
    export_only: int = 0


@dataclass
class EntraOutcome:
    item_id: str
    external_id: str
    section: str
    outcome: str             # "unchanged" | "updated" | "created" | "failed" | "skipped"
    graph_id: Optional[str] = None
    reason: Optional[str] = None


def classify_outcome(
    snap_item: Any,
    *,
    exists_live: bool,
    live_fingerprint: Optional[str],
) -> str:
    """Single-item outcome classifier. Pure function, unit-tested."""
    snap_fp = (getattr(snap_item, "extra_data", None) or {}).get("fingerprint")
    if not exists_live:
        return "created"
    if snap_fp and live_fingerprint and snap_fp == live_fingerprint:
        return "unchanged"
    return "updated"


# ---- Engine ----

# A resumed job waits this long for a create that was in flight at the restart to show in the
# directory (Entra queries lag creation by seconds), then creates it.
_INFLIGHT_WAIT_S = 60
_INFLIGHT_POLL_S = 10

# item_type -> (collection, name field, Graph-side $filter + $select or None to filter locally)
_LOOKUP = {
    "ENTRA_DIR_USER": ("/users", "userPrincipalName", "id,userPrincipalName,createdDateTime"),
    "ENTRA_DIR_GROUP": ("/groups", "displayName", "id,displayName,createdDateTime"),
    "ENTRA_DIR_APPLICATION": ("/applications", "displayName", "id,displayName,createdDateTime"),
    # ponytail: no createdDateTime on admin units / role definitions, so a same-named one that
    # predates the job can be taken (role names are tenant-unique: the create would fail anyway).
    "ENTRA_DIR_ADMIN_UNIT": ("/directory/administrativeUnits", "displayName", "id,displayName"),
    "ENTRA_DIR_ROLE": ("/roleManagement/directory/roleDefinitions", "displayName", "id,displayName"),
    "ENTRA_DIR_SECURITY": ("/identity/conditionalAccess/policies", "displayName", None),
    "ENTRA_DIR_INTUNE": ("/deviceManagement/deviceCompliancePolicies", "displayName", None),
}


def _created_since(row: Dict[str, Any], floor: datetime) -> bool:
    at = row.get("createdDateTime")
    if not at:
        return "createdDateTime" not in row   # a type without the field: name match only
    try:
        return datetime.fromisoformat(str(at).replace("Z", "+00:00")) >= floor
    except ValueError:
        return False


class EntraRestoreEngine:
    """One instance per restore job + target tenant."""

    def __init__(
        self,
        graph_client: GraphClient,
        target_resource: Any,
        *,
        worker_id: str = "",
        sections: Optional[List[str]] = None,
        include_group_membership: bool = True,
        include_au_membership: bool = True,
        receipts: Any = None,
        since: Optional[datetime] = None,
    ):
        self.graph = graph_client
        self.target = target_resource
        self.worker_id = worker_id
        self.sections = sections
        self.include_group_membership = include_group_membership
        self.include_au_membership = include_au_membership
        # restore_item_receipts of this job: what a restarted run's first run already created.
        self.receipts = receipts
        self.since = since   # a resumed job's created_at; None on a first run
        self._done: Dict[str, str] = {}
        self._pending: set = set()
        self._claimed: set = set()
        self._member_targets: Dict[str, Optional[str]] = {}

    @staticmethod
    def build_plan(items: List[Any], sections: Optional[List[str]]) -> EntraPlan:
        """Phase 1. Partition items by restorable item_type, honouring
        the UI section allowlist and dropping read-only buckets."""
        plan = EntraPlan()
        allowed_types: Optional[set] = None
        if sections:
            allowed_types = {UI_SECTION_TO_ITEM_TYPE[s] for s in sections if s in UI_SECTION_TO_ITEM_TYPE}

        for it in items:
            kind = getattr(it, "item_type", None)
            if allowed_types is not None and kind not in allowed_types:
                continue
            extra = getattr(it, "extra_data", None) or {}
            raw = extra.get("raw") or {}
            if kind not in SECTION_SPECS or extra.get("entra_export_only"):
                plan.export_only += 1
                continue
            if kind == "ENTRA_DIR_ROLE" and (raw.get("isBuiltIn") is not False or raw.get("roleTemplateId")):
                plan.export_only += 1
                continue
            if kind == "ENTRA_DIR_APPLICATION" and (
                (raw.get("_app_bucket") or extra.get("_app_bucket")) == "Enterprise Applications"
                or raw.get("servicePrincipalType")
                or raw.get("@odata.type") == "#microsoft.graph.servicePrincipal"
            ):
                plan.export_only += 1
                continue
            # The security writer only targets Conditional Access policies.
            if kind == "ENTRA_DIR_SECURITY" and (raw.get("_sec_bucket") or extra.get("_sec_bucket")) != "Conditional Access":
                plan.export_only += 1
                continue
            if kind == "ENTRA_DIR_INTUNE":
                bucket = raw.get("_intune_bucket") or extra.get("_intune_bucket")
                # The existence sieve targets compliance; the writer picks its
                # route from @odata.type. Require both routes to agree.
                if bucket != "Compliance Policies" or "compliance" not in (raw.get("@odata.type") or "").lower():
                    plan.export_only += 1
                    continue
            plan.sections.setdefault(kind, []).append(it)
        return plan

    # ---- phase 2 + 3: sieve + diff ----

    async def _sieve_section(
        self, item_type: str, items: List[Any],
    ) -> Dict[str, Tuple[bool, Optional[str]]]:
        """Return `{external_id: (exists, live_fingerprint)}` for each
        item in the section via two /$batch rounds.

        ENTRA_DIR_SECURITY is a union of 5 sub-buckets (CA policies,
        Named Locations, Auth Strengths, Auth Contexts, Security
        Defaults). Each lives under a different Graph endpoint, so the
        single SectionSpec URL can't serve all of them — we route per
        bucket here and merge results."""
        from shared.graph_entra import sieve_existence
        from shared.graph_batch import BatchRequest, batch_requests
        from shared.entra_fingerprint import fingerprint_object

        if item_type == "ENTRA_DIR_SECURITY":
            return await self._sieve_security_buckets(items)

        spec: SectionSpec = SECTION_SPECS[item_type]

        ids = [it.external_id for it in items]
        exists_map = await sieve_existence(self.graph, spec, ids)

        # Second round: pull raw fields for existing objects so we can
        # fingerprint-compare.
        live_existing_ids = [oid for oid, e in exists_map.items() if e]
        fingerprints: Dict[str, Optional[str]] = {oid: None for oid in ids}
        if live_existing_ids:
            reqs = [
                BatchRequest(id=f"fp-{i}", method="GET",
                             url=spec.object_url_template.format(id=oid))
                for i, oid in enumerate(live_existing_ids)
            ]
            fp_responses = await batch_requests(self.graph._post, reqs)
            for req, resp in zip(reqs, fp_responses):
                oid = req.url.rsplit("/", 1)[-1]
                body = (resp or {}).get("body") or {}
                if body:
                    fingerprints[oid] = fingerprint_object(item_type, body)

        return {oid: (exists_map.get(oid, False), fingerprints.get(oid)) for oid in ids}

    async def _sieve_security_buckets(
        self, items: List[Any],
    ) -> Dict[str, Tuple[bool, Optional[str]]]:
        """Per-bucket sieve for ENTRA_DIR_SECURITY. Objects in each
        bucket live under a different Graph path:

          Conditional Access       /identity/conditionalAccess/policies/{id}
          Named Locations          /identity/conditionalAccess/namedLocations/{id}
          Authentication Contexts  /identity/conditionalAccess/authenticationContextClassReferences/{id}
          Authentication Strengths /identity/conditionalAccess/authenticationStrength/policies/{id}
          Security Defaults        /policies/identitySecurityDefaultsEnforcementPolicy  (singleton — no id)

        Unknown / empty buckets default to the CA policies path (same
        shape as before this fix)."""
        from shared.graph_batch import BatchRequest, batch_requests
        from shared.entra_fingerprint import fingerprint_object

        bucket_url = {
            "Conditional Access":       "/identity/conditionalAccess/policies/{id}",
            "Named Locations":          "/identity/conditionalAccess/namedLocations/{id}",
            "Authentication Contexts":  "/identity/conditionalAccess/authenticationContextClassReferences/{id}",
            "Authentication Strengths": "/identity/conditionalAccess/authenticationStrength/policies/{id}",
            # Security Defaults is a tenant singleton — no id in path.
            "Policies":                 "/policies/identitySecurityDefaultsEnforcementPolicy",
        }
        default_url = "/identity/conditionalAccess/policies/{id}"

        # Build one /$batch of existence GETs using the correct per-item
        # URL.
        exist_reqs: List[BatchRequest] = []
        for i, it in enumerate(items):
            ed = it.extra_data or {}
            bucket = ed.get("_sec_bucket")
            tmpl = bucket_url.get(bucket, default_url)
            url = tmpl.format(id=it.external_id) + ("?$select=id" if "{id}" in tmpl else "")
            exist_reqs.append(BatchRequest(id=f"sec-exist-{i}", method="GET", url=url))
        exist_resps = await batch_requests(self.graph._post, exist_reqs)

        exists_map: Dict[str, bool] = {}
        for it, resp in zip(items, exist_resps):
            status = (resp or {}).get("status")
            exists_map[it.external_id] = status != 404   # only a 404 proves absence (see sieve_existence)

        # Second round: fetch raw for drift on existing objects.
        fp_ids: List[Tuple[Any, str]] = [(it, bucket_url.get((it.extra_data or {}).get("_sec_bucket"), default_url))
                                         for it in items if exists_map.get(it.external_id)]
        fingerprints: Dict[str, Optional[str]] = {it.external_id: None for it in items}
        if fp_ids:
            fp_reqs = [
                BatchRequest(id=f"sec-fp-{i}", method="GET",
                             url=tmpl.format(id=it.external_id))
                for i, (it, tmpl) in enumerate(fp_ids)
            ]
            fp_resps = await batch_requests(self.graph._post, fp_reqs)
            for (it, _tmpl), resp in zip(fp_ids, fp_resps):
                body = (resp or {}).get("body") or {}
                if body:
                    fingerprints[it.external_id] = fingerprint_object("ENTRA_DIR_SECURITY", body)

        return {it.external_id: (exists_map.get(it.external_id, False),
                                 fingerprints.get(it.external_id))
                for it in items}

    async def _dispatch_one(
        self, item_type: str, snap_item: Any, outcome: str,
    ) -> EntraOutcome:
        """Phase 4: apply the classified outcome to Graph."""
        raw = (snap_item.extra_data or {}).get("raw") or {}
        external_id = snap_item.external_id

        try:
            if outcome == "unchanged":
                return EntraOutcome(
                    item_id=str(snap_item.id),
                    external_id=external_id,
                    section=item_type,
                    outcome="unchanged",
                    graph_id=external_id,
                )
            if outcome == "updated":
                await self._patch_dispatch(item_type, external_id, raw)
                return EntraOutcome(
                    item_id=str(snap_item.id),
                    external_id=external_id,
                    section=item_type,
                    outcome="updated",
                    graph_id=external_id,
                )
            # created
            new_id = await self._create_once(item_type, snap_item, raw)
            return EntraOutcome(
                item_id=str(snap_item.id),
                external_id=external_id,
                section=item_type,
                outcome="created" if new_id else "failed",
                graph_id=new_id,
                reason=None if new_id else "create_returned_no_id",
            )
        except Exception as e:
            if _is_retryable(e) or is_throttle_failure(e):
                raise
            return EntraOutcome(
                item_id=str(snap_item.id),
                external_id=external_id,
                section=item_type,
                outcome="failed",
                reason=f"{type(e).__name__}: {e}",
            )

    async def _mark(self, item_id: str, state: str, target: Optional[str] = None) -> None:
        if self.receipts is None:
            return
        try:
            await self.receipts.mark(item_id, state, target)
        except Exception as exc:   # bookkeeping only: never fails the restore
            print(f"[{self.worker_id}] entra restore receipt for {item_id} not written "
                  f"({type(exc).__name__}: {exc})", flush=True)

    async def _create_once(self, item_type: str, snap_item: Any, raw: Dict[str, Any]) -> Optional[str]:
        """Create the object unless this job already did: a restarted run reuses its first run's
        object (done receipt) or the create in flight at the restart (pending receipt)."""
        key = str(snap_item.id)
        if key in self._done:
            return self._done[key]
        if key in self._pending and self.since is not None:
            found = await self._landed_late(item_type, raw)
            if found:
                await self._mark(key, "done", found)
                return found
        await self._mark(key, "pending")
        try:
            new_id = await self._create_dispatch(item_type, raw)
        except Exception as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            if status is not None and status < 500 and status != 429:
                await self._mark(key, "failed")   # refused: nothing to find on a resume
            raise
        await self._mark(key, "done" if new_id else "failed", new_id)
        return new_id

    async def _landed_late(self, item_type: str, raw: Dict[str, Any]) -> Optional[str]:
        """The object a killed run's in-flight create made, if it shows up in the directory in time."""
        path, field, select = _LOOKUP.get(item_type, (None, None, None))
        value = raw.get(field) if field else None
        if not path or not value:
            return None
        params = None
        if select:
            params = {"$filter": f"{field} eq '{value.replace(chr(39), chr(39) * 2)}'", "$select": select}
        floor = self.since - timedelta(seconds=60)   # whole-second clocks
        deadline = time.monotonic() + _INFLIGHT_WAIT_S
        while True:
            try:
                rows = (await self.graph._get(f"{self.graph.GRAPH_URL}{path}", params=params)).get("value") or []
            except Exception:
                rows = []
            hit = next((r.get("id") for r in rows if r.get(field) == value and r.get("id")
                        and r["id"] not in self._claimed and _created_since(r, floor)), None)
            if hit or time.monotonic() >= deadline:
                if hit:
                    self._claimed.add(hit)
                print(f"[{self.worker_id}] resumed entra restore: in-flight {item_type} "
                      f"{'found as ' + hit if hit else 'not found, creating it'}", flush=True)
                return hit
            await asyncio.sleep(_INFLIGHT_POLL_S)

    async def _patch_dispatch(self, item_type: str, object_id: str, raw: Dict[str, Any]) -> None:
        from shared.graph_entra import (
            patch_user, patch_group, patch_admin_unit,
            patch_application, patch_ca_policy, patch_intune_policy,
            patch_role_definition,
        )
        PATCH_MAP = {
            "ENTRA_DIR_USER": patch_user,
            "ENTRA_DIR_GROUP": patch_group,
            "ENTRA_DIR_ADMIN_UNIT": patch_admin_unit,
            "ENTRA_DIR_APPLICATION": patch_application,
            "ENTRA_DIR_SECURITY": patch_ca_policy,
            "ENTRA_DIR_INTUNE": patch_intune_policy,
            "ENTRA_DIR_ROLE": patch_role_definition,
        }
        fn = PATCH_MAP.get(item_type)
        if fn is None:
            raise RuntimeError(f"no patch handler for {item_type}")
        await fn(self.graph, object_id, raw)

    async def _create_dispatch(self, item_type: str, raw: Dict[str, Any]) -> Optional[str]:
        from shared.graph_entra import (
            create_user, create_group, create_admin_unit,
            create_application, create_ca_policy, create_intune_policy,
            create_role_definition,
        )
        CREATE_MAP = {
            "ENTRA_DIR_USER": create_user,
            "ENTRA_DIR_GROUP": create_group,
            "ENTRA_DIR_ADMIN_UNIT": create_admin_unit,
            "ENTRA_DIR_APPLICATION": create_application,
            "ENTRA_DIR_SECURITY": create_ca_policy,
            "ENTRA_DIR_INTUNE": create_intune_policy,
            "ENTRA_DIR_ROLE": create_role_definition,
        }
        fn = CREATE_MAP.get(item_type)
        if fn is None:
            raise RuntimeError(f"no create handler for {item_type}")
        return await fn(self.graph, raw)

    # ---- phase 5: run() ----

    async def run(self, items: List[Any]) -> Dict[str, Any]:
        plan = self.build_plan(items, self.sections)
        summary = {"unchanged": 0, "updated": 0, "created": 0, "failed": 0, "skipped": plan.export_only}
        all_outcomes: List[EntraOutcome] = []

        self._member_targets.clear()
        if self.receipts is not None:
            try:
                rows = await self.receipts.load()
            except Exception as exc:
                print(f"[{self.worker_id}] entra restore receipts unreadable ({type(exc).__name__}: {exc})", flush=True)
                rows = {}
            self._done = {k: v[1] for k, v in rows.items() if v[0] == "done" and v[1]}
            self._pending = {k for k, v in rows.items() if v[0] == "pending"}
            self._claimed = set(self._done.values())

        global_sem = asyncio.Semaphore(settings.ENTRA_RESTORE_GLOBAL_POOL)
        tenant_sem = asyncio.Semaphore(settings.ENTRA_RESTORE_PER_TENANT)

        async def one(item_type, snap_item, exists, live_fp):
            outcome = classify_outcome(snap_item,
                                       exists_live=exists,
                                       live_fingerprint=live_fp)
            async with global_sem, tenant_sem:
                attempt = 0
                while True:
                    try:
                        result = await self._dispatch_one(item_type, snap_item, outcome)
                        item_done()
                        return result, None
                    except Exception as e:
                        # A create that got a 5xx may have run: resending it duplicates the object.
                        resend = _is_retryable(e) and (outcome != "created" or e.response.status_code == 429)
                        if resend and attempt < settings.ENTRA_RESTORE_MAX_RETRIES:
                            delay = _retry_after_seconds(e)
                            if delay is None:
                                delay = min(1.0 * (2 ** attempt), 16.0)
                            await asyncio.sleep(delay)
                            attempt += 1
                            continue
                        return EntraOutcome(
                            item_id=str(snap_item.id),
                            external_id=snap_item.external_id,
                            section=item_type,
                            outcome="failed",
                            reason=f"exhausted: {type(e).__name__}: {e}",
                        ), e

        # Drive sections in dependency order.
        for item_type in SECTION_ORDER:
            section_items = plan.sections.get(item_type)
            if not section_items:
                continue
            sieve = await self._sieve_section(item_type, section_items)
            # Every dispatch is one PATCH or one POST: a throttled one never ran, so a later pass
            # (before this section's memberships) re-runs it without a duplicate.
            outcomes = [None] * len(section_items)
            passes = ThrottlePasses(list(enumerate(section_items)))
            async for batch in passes.each_pass():
                results = await asyncio.gather(*(asyncio.create_task(
                    one(item_type, it, sieve[it.external_id][0], sieve[it.external_id][1])) for _, it in batch))
                for job, (o, exc) in zip(batch, results):
                    outcomes[job[0]] = o
                    if exc is not None and not passes.retry_later(job, exc):
                        item_done()
            for it, o in zip(section_items, outcomes):
                summary[o.outcome] = summary.get(o.outcome, 0) + 1
                all_outcomes.append(o)
                if o.outcome == "failed":
                    item_failed(o.item_id, o.external_id, getattr(it, "name", None), o.reason)
                if item_type in ("ENTRA_DIR_USER", "ENTRA_DIR_GROUP"):
                    self._remember_member_target(o, found=sieve[it.external_id][0])

            if item_type == "ENTRA_DIR_GROUP" and self.include_group_membership:
                rb = await self._reconcile_group_memberships(outcomes, section_items)
            elif item_type == "ENTRA_DIR_ADMIN_UNIT" and self.include_au_membership:
                rb = await self._reconcile_au_memberships(outcomes, section_items)
            else:
                continue
            for key, count in rb.items():
                counter = f"members_{key}"
                summary[counter] = summary.get(counter, 0) + count

        summary["items"] = [o.__dict__ for o in all_outcomes]
        return summary

    # ---- phase 6: membership rebind ----

    def _remember_member_target(self, outcome: EntraOutcome, *, found: bool) -> None:
        """Membership rows reference original IDs, including nested groups. ``found``: the object is there, also when
        Microsoft lets nobody change it (administrators, users of the customer's own directory)."""
        try:
            source = str(UUID(str(outcome.external_id)))
        except ValueError:
            return  # _membership_ids rejects non-UUID references
        target = None
        if found:
            target = source
        elif outcome.outcome == "created":
            try:
                target = str(UUID(str(outcome.graph_id)))
            except ValueError:
                pass
        if self._member_targets.get(source, target) != target:
            target = None  # conflicting targets from multiple recovery points
        self._member_targets[source] = target

    async def _reconcile_group_memberships(
        self, group_outcomes: List[EntraOutcome], snap_items: List[Any],
    ) -> Dict[str, int]:
        from shared.graph_entra import set_group_members
        totals = await self._replay_memberships(
            group_outcomes, snap_items, "/groups", set_group_members, "group_id",
        )
        # A group made anew has no owner. One that was not deleted keeps the owners it has now.
        captured = {s.external_id for s in snap_items
                    if isinstance(raw := (s.extra_data or {}).get("raw"), dict) and raw.get("_owners")}
        owners = await self._replay_memberships(
            [o for o in group_outcomes if o.outcome == "created" and o.external_id in captured], snap_items,
            "/groups", self._add_group_owners, "group_id", relation="owners",
        )
        for key in ("added", "failed", "skipped"):
            totals[key] += owners[key]
        return totals

    @staticmethod
    async def _add_group_owners(graph, *, group_id: str, desired_member_ids: List[str], live_member_ids: List[str]) -> Dict[str, int]:
        from shared.graph_entra import may_appear
        result = {"added": 0, "failed": 0, "refused": set(), "retry_after": 0.0}
        for owner in set(desired_member_ids) - set(live_member_ids):
            try:
                await graph._post(f"{graph.GRAPH_URL}/groups/{group_id}/owners/$ref",
                                  {"@odata.id": f"{graph.GRAPH_URL}/directoryObjects/{owner}"})
                result["added"] += 1
            except Exception as exc:
                result["failed"] += 1
                result["retry_after"] = max(result["retry_after"], _retry_after_seconds(exc) or 0)
                if not may_appear(exc):
                    result["refused"].add(owner)
        return result

    async def _reconcile_au_memberships(
        self, au_outcomes: List[EntraOutcome], snap_items: List[Any],
    ) -> Dict[str, int]:
        from shared.graph_entra import set_admin_unit_members
        return await self._replay_memberships(
            au_outcomes, snap_items, "/directory/administrativeUnits", set_admin_unit_members, "au_id",
        )

    async def _replay_memberships(
        self, outcomes: List[EntraOutcome], snap_items: List[Any], collection: str,
        set_members, id_arg: str, relation: str = "members",
    ) -> Dict[str, int]:
        """Add captured missing members after verifying both inventories.

        Never removes a live member. Rows from older builds (``_members``
        without ``_members_complete``) are replayed the same additive way and
        counted as ``legacy_additive``. Admin units whose membership was never
        captured count as ``not_captured``. Neither is a failure.
        """
        totals = {"added": 0, "removed": 0, "failed": 0, "skipped": 0, "preserved": 0,
                  "legacy_additive": 0, "not_captured": 0}
        work = []
        snap_by_ext = {s.external_id: s for s in snap_items}
        for outcome in outcomes:
            if outcome.outcome in ("failed", "skipped"):
                continue
            snap = snap_by_ext.get(outcome.external_id)
            raw = (getattr(snap, "extra_data", None) or {}).get("raw")
            desired = None
            legacy = False
            if isinstance(raw, dict) and f"_{relation}" in raw:
                desired = self._membership_ids(raw.get(f"_{relation}"))
                legacy = raw.get("_members_complete") is not True
            if desired is None:
                not_captured = (collection == "/directory/administrativeUnits"
                                and isinstance(raw, dict) and "_members" not in raw
                                and "_members_complete" not in raw)
                totals["not_captured" if not_captured else "skipped"] += 1
                continue
            resolved = set()
            for original in desired:
                target = self._member_targets.get(original, original)
                if target is None:
                    totals["skipped"] += 1
                else:
                    resolved.add(target)
            work.append((outcome, resolved, legacy, outcome.outcome == "created" or bool(resolved - desired)))
        # Microsoft answers 404 for a user or group it created seconds ago (3-6 s measured), so a recreated group lost
        # its members in every restore. Adding again is safe: each pass reads the live members first.
        from shared.graph_entra import may_appear
        for wait in (1, 2, 4, 8, 16, 0):
            again, asked_to_wait = [], 0.0
            for outcome, desired, legacy, created in work:
                failed = 1
                try:
                    object_id = str(UUID(outcome.graph_id or outcome.external_id))
                    url = f"{self.graph.GRAPH_URL}{collection}/{object_id}/{relation}"
                    live: set[str] = set()
                    next_links: set[str] = set()
                    complete = False
                    async for page in self.graph._iter_pages(url, params={"$select": "id"}):
                        member_ids = self._membership_ids(page.get("value"))
                        if complete or member_ids is None:
                            raise ValueError("invalid membership page")
                        live.update(member_ids)
                        complete = "@odata.nextLink" not in page
                        if not complete:
                            link = page["@odata.nextLink"]
                            if not isinstance(link, str) or not link or link in next_links:
                                raise ValueError("invalid membership continuation")
                            next_links.add(link)
                    if not complete:
                        raise ValueError("membership inventory ended before its final page")
                    # The v1.0 group endpoint may omit service-principal members.
                    # Keep every live link and add only proven missing captured links.
                    result = await set_members(
                        self.graph, desired_member_ids=sorted(desired | live),
                        live_member_ids=sorted(live), **{id_arg: object_id},
                    )
                    totals["added"] += result["added"]
                    asked_to_wait = max(asked_to_wait, result["retry_after"])
                    totals["failed"] += len(result["refused"])      # Microsoft's last word: not asked again
                    failed, desired = result["failed"] - len(result["refused"]), desired - result["refused"]
                    if not (failed and created and wait):
                        totals["preserved"] += len(live - desired)
                        totals["legacy_additive"] += legacy
                except Exception as exc:
                    created = created and may_appear(exc)
                    asked_to_wait = max(asked_to_wait, _retry_after_seconds(exc) or 0)
                if failed and created and wait:
                    again.append((outcome, desired, legacy, created))
                else:
                    totals["failed"] += failed
            work = again
            if not work:
                break
            await asyncio.sleep(max(wait, min(asked_to_wait, 60)))
        return totals

    @staticmethod
    def _membership_ids(rows: Any) -> Optional[set[str]]:
        if not isinstance(rows, list):
            return None
        ids = set()
        for member in rows:
            if not isinstance(member, dict) or not isinstance(member.get("id"), str):
                return None
            try:
                ids.add(str(UUID(member["id"])))
            except ValueError:
                return None
        return ids
