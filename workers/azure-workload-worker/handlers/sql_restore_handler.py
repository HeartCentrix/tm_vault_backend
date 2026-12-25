"""Azure SQL recovery from per-object DDL and table dumps or native PITR."""
import json
import asyncio
import re
from datetime import datetime, timezone, date
from typing import Dict, Any, Optional, List

import pyodbc
from azure.mgmt.sql.aio import SqlManagementClient
from handlers.restore_validation import table_data, values_for
from handlers._progress import update_job_pct
from azure.mgmt.compute.aio import ComputeManagementClient
from azure.mgmt.network.aio import NetworkManagementClient
from azure.core.exceptions import HttpResponseError

from shared.models import Resource, Tenant, Snapshot
from shared.azure_storage import azure_storage_manager
from shared.config import settings
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lib"))
from lro import await_lro
from arm_credentials import get_arm_credential


class SqlRestoreHandler:
    """Production-ready Azure SQL restore handler."""

    def __init__(self, worker_id: str = "azure-sql-restore"):
        self.worker_id = worker_id

    async def restore_full(self, tenant: Tenant, snapshot: Snapshot,
                           restore_params: Dict) -> Dict:
        """Apply the schema tree and, for full restores, the captured table data."""
        schema_only = restore_params.get("mode") == "SCHEMA_ONLY"
        credential = get_arm_credential()
        target_sub = restore_params.get("target_subscription_id", tenant.subscription_id)
        sql = SqlManagementClient(credential, target_sub)

        target_server = restore_params.get("target_server_name")
        target_rg = restore_params.get("target_resource_group")
        target_db = restore_params.get("target_database_name")
        configure_firewall = restore_params.get("configure_firewall", True)

        if not target_server or not target_rg or not target_db:
            raise ValueError("target_server_name, target_resource_group, and target_database_name are required")

        self._log(f"Starting full SQL restore to {target_db} on {target_server}/{target_rg}")

        # Report progress while preparing and applying the database snapshot.
        job_id = restore_params.get("job_id")
        await update_job_pct(job_id, 10)

        added_firewall_rule: Optional[str] = None
        try:
            # The SQL backup handler doesn't produce a BACPAC — it
            # streams per-table data to .sql/.json siblings + schema
            # to a nested folder tree. We mirror the Postgres restore
            # pattern: open Azure-services firewall, create the DB,
            # connect with the platform SP (which is already the
            # server's Entra admin), apply schema tree in dependency
            # order, then replay rows from .json.
            schema_prefix = (snapshot.extra_data or {}).get("schema_blob", "")
            data_prefix = (snapshot.extra_data or {}).get("data_blob_prefix", "")
            if not schema_prefix or (not schema_only and not data_prefix):
                raise ValueError("snapshot missing schema_blob / data_blob_prefix — is this a legacy BACPAC snapshot?")

            container = azure_storage_manager.get_container_name(str(tenant.id), "azure-sql-db")
            await update_job_pct(job_id, 15)

            if configure_firewall:
                added_firewall_rule = await self._configure_firewall_for_restore(sql, target_rg, target_server)
                await update_job_pct(job_id, 25)

            sp_id = settings.MICROSOFT_CLIENT_ID or settings.AZURE_AD_CLIENT_ID
            sp_secret = settings.MICROSOFT_CLIENT_SECRET or settings.AZURE_AD_CLIENT_SECRET
            server_fqdn = f"{target_server}.database.windows.net"

            # CREATE DATABASE on the target server. T-SQL disallows
            # CREATE DATABASE inside a user transaction, so we use
            # autocommit=True on the master connection.
            await self._ensure_database(server_fqdn, "master", sp_id, sp_secret, target_db)
            await update_job_pct(job_id, 40)

            schema_applied, tables_applied, rows_applied = await self._apply_snapshot(
                container, schema_prefix, None if schema_only else data_prefix,
                self._odbc_conn_str(server_fqdn, target_db, sp_id, sp_secret),
                expected_tables=snapshot.extra_data.get("tables_exported"),
                require_json=snapshot.extra_data.get("mode") == "AFI_STREAMING",
                job_id=job_id,
            )
            await update_job_pct(job_id, 95)

            # Verify the ARM resource exists now.
            try:
                db = await sql.databases.get(
                    resource_group_name=target_rg,
                    server_name=target_server,
                    database_name=target_db,
                )
                status = getattr(db, "status", None)
            except Exception:
                status = "unknown"

            self._log(
                f"Full SQL restore completed: {target_db} "
                f"(schema={schema_applied}, tables={tables_applied}, rows={rows_applied}, status={status})"
            )
            return {
                "success": True,
                "mode": "SCHEMA_ONLY" if schema_only else "FULL",
                "database_name": target_db,
                "server_name": target_server,
                "resource_group": target_rg,
                "subscription_id": target_sub,
                "status": status,
                "firewall_rule": added_firewall_rule,
                "schema_statements_applied": schema_applied,
                "tables_restored": tables_applied,
                "rows_restored": rows_applied,
            }

        except Exception as e:
            self._log(f"Full SQL restore FAILED: {e}", "ERROR")
            return {"success": False, "error": str(e)[:1000]}
        finally:
            if added_firewall_rule:
                await self._remove_firewall_rule(sql, target_rg, target_server, added_firewall_rule)

    async def restore_schema_only(self, tenant: Tenant, snapshot: Snapshot,
                                   restore_params: Dict) -> Dict:
        """Modern snapshots contain executable DDL. Comment-only snapshots fail validation."""
        return await self.restore_full(tenant, snapshot, {**restore_params, "mode": "SCHEMA_ONLY"})

    async def restore_pitr(self, tenant: Tenant, snapshot: Snapshot,
                           restore_params: Dict) -> Dict:
        """
        Point-in-time restore using Azure SQL's native PITR capability.
        
        This creates a new database at a specific point in time.
        """
        credential = get_arm_credential()
        target_sub = restore_params.get("target_subscription_id", tenant.subscription_id)
        sql = SqlManagementClient(credential, target_sub)

        meta = snapshot.extra_data or {}
        def source(key):
            supplied = restore_params.get("source_" + key)
            captured = meta.get(key)
            if captured and supplied and captured != supplied:
                raise ValueError("PITR source differs from the selected snapshot")
            return captured or supplied

        source_sub = source("subscription_id") or tenant.subscription_id
        source_server = source("server_name")
        source_rg = source("resource_group")
        source_db = source("database_name")
        target_server = restore_params.get("target_server_name") or source_server
        target_db = restore_params.get("target_database_name", f"{source_db}_restored")
        target_rg = restore_params.get("target_resource_group", source_rg)
        restore_point = restore_params.get("restore_point")  # ISO datetime

        if not all([source_sub, source_server, source_rg, source_db, target_db, restore_point]):
            raise ValueError("source_server_name, source_resource_group, source_database_name, target_database_name, and restore_point are required")

        self._log(f"Starting PITR restore: {source_db} → {target_db} at {restore_point}")

        restore_params_obj = {
            "location": restore_params.get("target_region", "eastus"),
            "create_mode": "PointInTimeRestore",
            "source_database_id": f"/subscriptions/{source_sub}/resourceGroups/{source_rg}/providers/Microsoft.Sql/servers/{source_server}/databases/{source_db}",
            "restore_point_in_time": restore_point,
        }

        poller = await sql.databases.begin_create_or_update(
            resource_group_name=target_rg,
            server_name=target_server,
            database_name=target_db,
            parameters=restore_params_obj,
        )

        result = await await_lro(
            poller, f"pitr_restore/{target_db}",
            timeout_seconds=7200,  # 2 hours
            poll_interval=60,
        )

        if not getattr(result, "id", None):
            raise ValueError("PITR returned no database ID")
        self._log(f"PITR restore completed: {target_db}")
        return {
            "success": True,
            "mode": "PITR",
            "database_name": target_db,
            "server_name": target_server,
            "resource_group": target_rg,
            "restore_point": restore_point,
            "database_id": getattr(result, 'id', None),
        }

    # ==================== Helper Methods ====================

    def _odbc_conn_str(self, server_fqdn: str, db_name: str, sp_id: str, sp_secret: str) -> str:
        return (
            f"DRIVER={{ODBC Driver 18 for SQL Server}};"
            f"SERVER={server_fqdn};"
            f"DATABASE={db_name};"
            f"Authentication=ActiveDirectoryServicePrincipal;"
            f"UID={sp_id};"
            f"PWD={sp_secret};"
            f"Encrypt=yes;"
            f"TrustServerCertificate=no;"
            f"Connection Timeout=30;"
        )

    async def _ensure_database(self, server_fqdn: str, admin_db: str,
                               sp_id: str, sp_secret: str, target_db: str) -> None:
        """Create the target database on the server if it doesn't exist.
        Runs against the master DB with autocommit enabled — T-SQL forbids
        CREATE DATABASE inside an implicit transaction."""
        conn_str = self._odbc_conn_str(server_fqdn, admin_db, sp_id, sp_secret)

        def _run():
            conn = pyodbc.connect(conn_str, autocommit=True)
            try:
                cur = conn.cursor()
                cur.execute("SELECT name FROM sys.databases WHERE name = ?", target_db)
                if cur.fetchone():
                    return False
                # Quote identifier by doubling embedded ]. Azure SQL allows
                # new DB creation for Entra admins; sticks with server defaults.
                safe = target_db.replace("]", "]]")
                cur.execute(f'CREATE DATABASE [{safe}]')
                return True
            finally:
                conn.close()

        created = await asyncio.get_event_loop().run_in_executor(None, _run)
        if created:
            self._log(f"Created destination database {target_db!r}")
        else:
            self._log(f"Target database {target_db!r} already exists — reusing")

    @staticmethod
    def _sanitize_tsql(content: str) -> str:
        """Strip MySQL-style numeric type widths the SQL backup emits
        (e.g. `INTEGER(32)` → `INTEGER`) that Azure SQL rejects."""
        return re.sub(
            r"\b(INTEGER|BIGINT|SMALLINT|INT|TINYINT)\s*\(\s*\d+\s*\)",
            r"\1", content, flags=re.IGNORECASE,
        )

    async def _apply_snapshot(self, container, schema_prefix, data_prefix, conn_str, *,
                              expected_tables, require_json, job_id):
        """Apply all DDL and table writes in a single ODBC transaction."""
        shard = azure_storage_manager.get_default_shard()
        container_client = shard.get_async_client().get_container_client(container)

        order = {"Tables": 0, "Views": 1, "Procedures": 2, "Functions": 3,
                 "indexes": 4, "foreign_keys": 5, "users_permissions": 6}
        files: list[tuple[int, str]] = []
        async for b in container_client.list_blobs(name_starts_with=schema_prefix):
            # Skip the dacpac metadata sidecar + any other non-SQL
            # artifacts — they're not executable DDL and only noise
            # up the warning log if we try to cur.execute() them.
            low = b.name.lower()
            if low.endswith((".json", ".dacpac", ".metadata.json")):
                continue
            # System-view schema files (sys/*) aren't restorable to a
            # fresh database — the sys catalog is server-managed.
            if "/schema/sql/sys/" in low:
                continue
            rank = 99
            for key, val in order.items():
                if f"/{key}/" in b.name or b.name.endswith(f"/{key}"):
                    rank = val
                    break
            files.append((rank, b.name))
        files.sort()

        if expected_tables is not None and require_json:
            if sum(rank == 0 for rank, _ in files) != expected_tables:
                raise ValueError("SQL schema table count differs from snapshot")
        dumps = {}
        if data_prefix:
            prefix = data_prefix.rstrip("/") + "/"
            async for blob in container_client.list_blobs(name_starts_with=prefix):
                stem, _, ext = blob.name.rpartition(".")
                if ext in ("json", "sql"):
                    dumps.setdefault(stem, {})[ext] = blob.name
            if expected_tables is not None and len(dumps) != expected_tables:
                raise ValueError("SQL restore table count differs from snapshot")
            if not dumps and expected_tables != 0:
                raise ValueError("No SQL table artifacts found")
            if require_json and any("json" not in kinds for kinds in dumps.values()):
                raise ValueError("Complete SQL table dump missing, refusing incremental data")

        await update_job_pct(job_id, 65)

        def download(name):
            from azure.storage.blob import BlobClient
            with BlobClient(account_url=f"https://{shard.account_name}.blob.core.windows.net",
                            container_name=container, blob_name=name, credential=shard.account_key) as client:
                payload = client.download_blob().readall()
            if not payload:
                raise ValueError(f"Empty SQL artifact {name}")
            return payload

        def quote(name):
            return "[" + name.replace("]", "]]") + "]"

        def apply():
            applied = tables_applied = rows_applied = 0
            conn = pyodbc.connect(conn_str, autocommit=False)
            try:
                cur = conn.cursor()
                for rank, name in files:
                    content = download(name).decode("utf-8")
                    if not any(line.strip() and not line.lstrip().startswith("--") for line in content.splitlines()):
                        if rank == 0:
                            raise ValueError("Table schema has no executable DDL")
                        continue
                    cur.execute(self._sanitize_tsql(content))
                    applied += 1
                if not applied:
                    raise ValueError("No executable SQL schema found")
                for kinds in dumps.values():
                    chosen = kinds.get("json") or kinds["sql"]
                    payload = download(chosen)
                    if chosen.endswith(".json"):
                        schema, table, cols, rows = table_data(json.loads(payload), "dbo")
                        names = ", ".join(map(quote, cols))
                        placeholders = ", ".join(["?"] * len(cols))
                        stmt = f"INSERT INTO {quote(schema)}.{quote(table)} ({names}) VALUES ({placeholders})"
                        for row in rows:
                            cur.execute(stmt, *values_for(row, cols))
                        rows_applied += len(rows)
                    else:
                        text = payload.decode("utf-8")
                        count = sum(ln.strip().upper().startswith("INSERT") for ln in text.splitlines())
                        if count:
                            cur.execute(SqlRestoreHandler._sanitize_tsql(text))
                            rows_applied += count
                    tables_applied += 1
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
            return applied, tables_applied, rows_applied

        return await asyncio.to_thread(apply)

    async def _configure_firewall_for_restore(self, sql, rg: str, server_name: str) -> Optional[str]:
        """Open Azure-services access on the SQL server for the duration of the restore.

        Creates a rule `tmvault-restore-<epoch>` with range 0.0.0.0-0.0.0.0 (Azure
        SDK convention for "Allow Azure services and resources"). Returns the rule
        name so the caller can tear it down in `finally`.
        """
        rule_name = f"tmvault-restore-{int(datetime.now(timezone.utc).timestamp())}"
        self._log(f"  Opening firewall rule {rule_name} on {server_name} (Allow Azure services)")
        try:
            await sql.firewall_rules.create_or_update(
                resource_group_name=rg,
                server_name=server_name,
                firewall_rule_name=rule_name,
                parameters={
                    "start_ip_address": "0.0.0.0",
                    "end_ip_address": "0.0.0.0",
                },
            )
            return rule_name
        except HttpResponseError as e:
            self._log(f"  Failed to add firewall rule: {e}", "WARNING")
            return None

    async def _remove_firewall_rule(self, sql, rg: str, server_name: str, rule_name: str):
        """Best-effort teardown of a temporary firewall rule added for a restore."""
        try:
            await sql.firewall_rules.delete(
                resource_group_name=rg,
                server_name=server_name,
                firewall_rule_name=rule_name,
            )
            self._log(f"  Removed firewall rule {rule_name}")
        except Exception as e:
            self._log(f"  Could not remove firewall rule {rule_name}: {e}", "WARNING")

    def _get_sql_credentials(self, tenant: Tenant) -> tuple:
        """Retrieve SQL admin credentials from tenant extra_data."""
        from shared.security import decrypt_secret

        if tenant.extra_data:
            admin_user_key = "azure_sql_admin_user_encrypted"
            admin_pass_key = "azure_sql_admin_password_encrypted"
            if admin_user_key in tenant.extra_data and admin_pass_key in tenant.extra_data:
                user = decrypt_secret(tenant.extra_data[admin_user_key])
                password = decrypt_secret(tenant.extra_data[admin_pass_key])
                return user, password

        raise ValueError("SQL admin credentials not found in tenant extra_data")

    def _log(self, message: str, level: str = "INFO"):
        prefix = f"[{self.worker_id}]"
        if level == "ERROR":
            print(f"{prefix} [SQL-RESTORE] ERROR: {message}")
        elif level == "WARNING":
            print(f"{prefix} [SQL-RESTORE] WARNING: {message}")
        else:
            print(f"{prefix} [SQL-RESTORE] {message}")
