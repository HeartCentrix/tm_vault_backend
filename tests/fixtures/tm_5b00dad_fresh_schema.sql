-- A greenfield install of tm_vault_backend 5b00dad (the build TM rehearsed upgrading from), frozen for
-- tests/integration/test_schema_equivalence_postgres.py: its FRESH arm (DB_SCHEMA_MODE=bootstrap init_db,
-- alembic stamp 0006, alembic upgrade head = 0029) on PostgreSQL 17, then
-- pg_dump --schema-only --no-owner --no-privileges --schema=public; psql meta-commands and CREATE SCHEMA public removed.
-- Differs from the 0006 lineage: 5b00dad's models built the chat catalogue tables without server defaults
-- (0011's CREATE TABLE IF NOT EXISTS then skipped them) and appended ENTRA_DIRECTORY after USER_ARCHIVE.
--
--
-- PostgreSQL database dump
--


-- Dumped from database version 17.12 (Ubuntu 17.12-1.pgdg24.04+1)
-- Dumped by pg_dump version 17.12 (Ubuntu 17.12-1.pgdg24.04+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: public; Type: SCHEMA; Schema: -; Owner: -
--



--
-- Name: SCHEMA public; Type: COMMENT; Schema: -; Owner: -
--



--
-- Name: jobstatus; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.jobstatus AS ENUM (
    'QUEUED',
    'RUNNING',
    'COMPLETED',
    'FAILED',
    'CANCELLED',
    'RETRYING',
    'PENDING',
    'CANCELLING',
    'PARTIAL'
);


--
-- Name: jobtype; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.jobtype AS ENUM (
    'BACKUP',
    'RESTORE',
    'EXPORT',
    'DISCOVERY',
    'DELETE'
);


--
-- Name: resourcestatus; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.resourcestatus AS ENUM (
    'DISCOVERED',
    'ACTIVE',
    'ARCHIVED',
    'SUSPENDED',
    'PENDING_DELETION',
    'INACCESSIBLE'
);


--
-- Name: resourcetype; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.resourcetype AS ENUM (
    'MAILBOX',
    'SHARED_MAILBOX',
    'ROOM_MAILBOX',
    'ONEDRIVE',
    'SHAREPOINT_SITE',
    'TEAMS_CHANNEL',
    'TEAMS_CHAT',
    'ENTRA_USER',
    'ENTRA_GROUP',
    'ENTRA_APP',
    'ENTRA_SERVICE_PRINCIPAL',
    'ENTRA_DEVICE',
    'ENTRA_ROLE',
    'ENTRA_ADMIN_UNIT',
    'ENTRA_AUDIT_LOG',
    'INTUNE_MANAGED_DEVICE',
    'AZURE_VM',
    'AZURE_SQL_DB',
    'AZURE_POSTGRESQL',
    'AZURE_POSTGRESQL_SINGLE',
    'RESOURCE_GROUP',
    'DYNAMIC_GROUP',
    'POWER_BI',
    'POWER_APPS',
    'POWER_AUTOMATE',
    'POWER_DLP',
    'COPILOT',
    'PLANNER',
    'TODO',
    'ONENOTE',
    'M365_GROUP',
    'ENTRA_CONDITIONAL_ACCESS',
    'ENTRA_BITLOCKER_KEY',
    'TEAMS_CHAT_EXPORT',
    'USER_MAIL',
    'USER_ONEDRIVE',
    'USER_CONTACTS',
    'USER_CALENDAR',
    'USER_CHATS',
    'USER_ARCHIVE',
    'ENTRA_DIRECTORY'
);


--
-- Name: snapshotstatus; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.snapshotstatus AS ENUM (
    'IN_PROGRESS',
    'COMPLETED',
    'FAILED',
    'PARTIAL',
    'PENDING_DELETION',
    'SKIPPED'
);


--
-- Name: snapshottype; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.snapshottype AS ENUM (
    'FULL',
    'INCREMENTAL',
    'PREEMPTIVE',
    'MANUAL'
);


--
-- Name: tenantstatus; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.tenantstatus AS ENUM (
    'PENDING',
    'ACTIVE',
    'DISCONNECTED',
    'SUSPENDED',
    'PENDING_DELETION',
    'DISCOVERING',
    'PENDING_DISCOVERY'
);


--
-- Name: tenanttype; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.tenanttype AS ENUM (
    'M365',
    'AZURE'
);


--
-- Name: userrole; Type: TYPE; Schema: public; Owner: -
--

CREATE TYPE public.userrole AS ENUM (
    'SUPER_ADMIN',
    'ORG_ADMIN',
    'TENANT_ADMIN',
    'BACKUP_OPERATOR',
    'RESTORE_OPERATOR',
    'CONTENT_VIEWER',
    'USER'
);


--
-- Name: default_snapshot_backend_id(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.default_snapshot_backend_id() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
    BEGIN
      IF NEW.backend_id IS NULL THEN
        SELECT active_backend_id INTO NEW.backend_id
        FROM system_config WHERE id = 1;
      END IF;
      RETURN NEW;
    END;
    $$;


--
-- Name: notify_storage_backends_changed(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.notify_storage_backends_changed() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
    BEGIN
      PERFORM pg_notify('storage_backends_changed',
                        COALESCE(NEW.id::text, OLD.id::text));
      RETURN COALESCE(NEW, OLD);
    END;
    $$;


--
-- Name: notify_system_config_changed(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.notify_system_config_changed() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
    BEGIN
      PERFORM pg_notify('system_config_changed', NEW.id::text);
      RETURN NEW;
    END;
    $$;


--
-- Name: protected_size_capture(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protected_size_capture() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
    DECLARE source_sql text; batch record; eid bigint; tail bigint; ids uuid[]; resources uuid[];
    BEGIN
      IF TG_ARGV[0]='snapshots' THEN
        IF TG_OP='INSERT' THEN source_sql := 'SELECT id,resource_id,status FROM new_rows';
        ELSIF TG_OP='DELETE' THEN source_sql := 'SELECT id,resource_id,status FROM old_rows';
        ELSE source_sql := 'SELECT n.id,n.resource_id,n.status FROM new_rows n JOIN old_rows o USING(id)
            WHERE n.resource_id IS DISTINCT FROM o.resource_id OR
              (n.status IN (''COMPLETED'',''PARTIAL'',''PENDING_DELETION'')) IS DISTINCT FROM
              (o.status IN (''COMPLETED'',''PARTIAL'',''PENDING_DELETION''))
            UNION ALL SELECT o.id,o.resource_id,o.status FROM old_rows o JOIN new_rows n USING(id)
            WHERE n.resource_id IS DISTINCT FROM o.resource_id'; END IF;
        IF TG_OP='DELETE' THEN
          INSERT INTO protected_size_snapshots(snapshot_id,resource_id,eligible,present,revision)
            SELECT id,resource_id,false,false,1 FROM old_rows
          ON CONFLICT(snapshot_id) DO UPDATE SET eligible=false,present=false,revision=protected_size_snapshots.revision+1;
        ELSE
          INSERT INTO protected_size_snapshots(snapshot_id,resource_id,eligible) SELECT id,resource_id,
            COALESCE(status IN ('COMPLETED','PARTIAL','PENDING_DELETION'),false) FROM new_rows
          ON CONFLICT(snapshot_id) DO UPDATE SET resource_id=EXCLUDED.resource_id,eligible=EXCLUDED.eligible,present=true,revision=protected_size_snapshots.revision+1;
        END IF;
      ELSE
        IF TG_OP='INSERT' THEN source_sql := 'SELECT id,snapshot_id FROM new_rows';
        ELSIF TG_OP='DELETE' THEN source_sql := 'SELECT id,snapshot_id FROM old_rows';
        ELSE source_sql := 'SELECT n.id,n.snapshot_id FROM new_rows n FULL JOIN old_rows o ON n.id=o.id AND n.snapshot_id=o.snapshot_id
            WHERE (n.id,n.snapshot_id,n.external_id,n.created_at,n.content_size,n.is_deleted)
            IS DISTINCT FROM (o.id,o.snapshot_id,o.external_id,o.created_at,o.content_size,o.is_deleted)
            AND n.id IS NOT NULL UNION SELECT o.id,o.snapshot_id FROM new_rows n FULL JOIN old_rows o ON n.id=o.id AND n.snapshot_id=o.snapshot_id
            WHERE (n.id,n.snapshot_id,n.external_id,n.created_at,n.content_size,n.is_deleted)
            IS DISTINCT FROM (o.id,o.snapshot_id,o.external_id,o.created_at,o.content_size,o.is_deleted) AND o.id IS NOT NULL'; END IF;
      END IF;
      FOR batch IN EXECUTE 'SELECT array_agg(id) ids,array_agg(' ||
          CASE WHEN TG_ARGV[0]='snapshots' THEN 'resource_id' ELSE 'snapshot_id' END || ') parents
          FROM (SELECT *,((row_number() OVER())-1)/1000 bucket FROM ('||source_sql||') changed) numbered GROUP BY bucket'
      LOOP
        IF TG_ARGV[0]='snapshots' THEN
          resources:=batch.parents; batch.parents:=batch.ids; batch.ids:='{}';
        ELSE
          SELECT array_agg(DISTINCT resource_id) INTO resources FROM snapshots WHERE id=ANY(batch.parents);
        END IF;
        -- Per-row statements (ORM executemany) fire once per row. This transaction's own
        -- journal row is uncommitted, so no worker has read it: extend it up to the cap
        -- instead of one event per row. GUC is transaction-local and reverts on savepoint rollback.
        eid:=NULL;
        tail:=NULLIF(current_setting('protected_size.tail_efa1f375d76194fa_'||TG_ARGV[0],true),'')::bigint;
        IF tail IS NOT NULL THEN
          UPDATE protected_size_journal SET snapshot_ids=snapshot_ids||batch.parents,item_ids=item_ids||batch.ids
            WHERE id=tail AND kind=TG_ARGV[0] AND cardinality(snapshot_ids)+cardinality(batch.parents)<=1000 RETURNING id INTO eid;
        END IF;
        IF eid IS NULL THEN
          INSERT INTO protected_size_journal(kind,snapshot_ids,item_ids) VALUES(TG_ARGV[0],batch.parents,batch.ids) RETURNING id INTO eid;
          PERFORM set_config('protected_size.tail_efa1f375d76194fa_'||TG_ARGV[0],eid::text,true);
        END IF;
        IF TG_ARGV[0]='items' THEN
          INSERT INTO protected_size_event_snapshots(snapshot_id,event_id)
            SELECT sid,eid FROM unnest(batch.parents) sid GROUP BY sid ON CONFLICT DO NOTHING;
        END IF;
        INSERT INTO protected_size_targets(event_id,resource_id)
          SELECT eid,r FROM unnest(resources) r WHERE r IS NOT NULL GROUP BY r ON CONFLICT DO NOTHING;
      END LOOP;
      RETURN NULL;
    END $$;


--
-- Name: protected_size_install_triggers(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protected_size_install_triggers() RETURNS void
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'public', 'pg_temp'
    AS $$
    DECLARE relation record; operation text; transition text;
      source_owner oid := (SELECT relowner FROM pg_catalog.pg_class WHERE oid='snapshot_items'::regclass);
    BEGIN
      -- Future attachments/ownership changes must preserve the validated writer and DDL contract.
      IF EXISTS(SELECT 1 FROM pg_catalog.pg_class WHERE relowner<>source_owner AND
        (oid IN ('snapshots'::regclass,'snapshot_items'::regclass)
         OR oid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshots'::regclass))
         OR oid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshot_items'::regclass)))) THEN
        RAISE EXCEPTION 'Protected-size source DDL requires one owner for both parents and every partition; split ownership is unsupported';
      END IF;
      FOR relation IN
        SELECT c.oid,c.relname,n.nspname,CASE WHEN c.oid='snapshots'::regclass OR
          c.oid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshots'::regclass)) THEN 'snapshots' ELSE 'items' END kind
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE c.oid IN ('snapshots'::regclass,'snapshot_items'::regclass)
          OR c.oid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshots'::regclass))
          OR c.oid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshot_items'::regclass))
      LOOP
        INSERT INTO protected_size_source_relations VALUES(relation.oid) ON CONFLICT DO NOTHING;
        FOREACH operation IN ARRAY ARRAY['INSERT','UPDATE','DELETE','TRUNCATE'] LOOP
          IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=relation.oid AND tgname='protected_size_'||pg_catalog.lower(operation)) THEN
            IF operation='TRUNCATE' THEN
              EXECUTE pg_catalog.format('CREATE TRIGGER protected_size_truncate BEFORE TRUNCATE ON %I.%I FOR EACH STATEMENT EXECUTE FUNCTION "public".protected_size_reject_truncate()',relation.nspname,relation.relname);
              CONTINUE;
            END IF;
            transition:=CASE operation WHEN 'INSERT' THEN 'NEW TABLE AS new_rows' WHEN 'DELETE' THEN 'OLD TABLE AS old_rows'
              ELSE 'OLD TABLE AS old_rows NEW TABLE AS new_rows' END;
            EXECUTE pg_catalog.format('CREATE TRIGGER %I AFTER %s ON %I.%I REFERENCING %s FOR EACH STATEMENT EXECUTE FUNCTION "public".protected_size_capture(%L)',
              'protected_size_'||pg_catalog.lower(operation),operation,relation.nspname,relation.relname,transition,relation.kind);
          END IF;
        END LOOP;
      END LOOP;
    END $$;


--
-- Name: protected_size_partition_ddl(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protected_size_partition_ddl() RETURNS event_trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'public', 'pg_temp'
    AS $$
      BEGIN
        IF NOT pg_catalog.has_schema_privilege(current_user,'public','USAGE') THEN RETURN; END IF;
        IF NOT COALESCE(pg_catalog.has_table_privilege(current_user,
          (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname='public' AND c.relname='protected_size_source_relations'),'SELECT'),false) THEN RETURN; END IF;
        IF EXISTS(SELECT 1 FROM pg_catalog.pg_event_trigger_ddl_commands() d
          WHERE d.classid='pg_class'::regclass AND
            (d.objid IN ('snapshots'::regclass,'snapshot_items'::regclass)
             OR EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=d.objid AND t.tgfoid='protected_size_capture()'::regprocedure)
             OR d.objid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshot_items'::regclass))
             OR d.objid IN (SELECT relid FROM pg_catalog.pg_partition_tree('snapshots'::regclass)))) THEN
          PERFORM protected_size_install_triggers();
          -- DDL can attach prepopulated rows or detach uncaptured history.
          -- Restart compact snapshot discovery, never a synchronous item walk.
          UPDATE protected_size_control SET discovery_done=false,discovery_cursor=NULL,discovery_phase='source',discovery_epoch=discovery_epoch+1;
        END IF;
      END $$;


--
-- Name: protected_size_partition_drop(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protected_size_partition_drop() RETURNS event_trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'public', 'pg_temp'
    AS $$
      BEGIN
        IF NOT pg_catalog.has_schema_privilege(current_user,'public','USAGE') THEN RETURN; END IF;
        IF NOT COALESCE(pg_catalog.has_table_privilege(current_user,
          (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname='public' AND c.relname='protected_size_source_relations'),'SELECT'),false) THEN RETURN; END IF;
        IF EXISTS(SELECT 1 FROM pg_catalog.pg_event_trigger_dropped_objects() d JOIN protected_size_source_relations r ON r.relid=d.objid
        WHERE d.classid='pg_class'::regclass) THEN
        UPDATE protected_size_control SET discovery_done=false,discovery_cursor=NULL,discovery_phase='source',discovery_epoch=discovery_epoch+1;
      END IF; END $$;


--
-- Name: protected_size_reject_truncate(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protected_size_reject_truncate() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
      BEGIN RAISE EXCEPTION 'TRUNCATE is unsupported on protected-size sources; use DELETE or partition DDL so retained references reconcile'; END $$;


--
-- Name: protected_size_resource_delete(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.protected_size_resource_delete() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
      BEGIN INSERT INTO protected_size_orphans SELECT id FROM resource_old ON CONFLICT DO NOTHING; RETURN NULL; END $$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: snapshot_items; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.snapshot_items (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    snapshot_id uuid,
    tenant_id uuid,
    external_id character varying NOT NULL,
    item_type character varying NOT NULL,
    name character varying NOT NULL,
    folder_path character varying,
    content_hash character varying,
    content_checksum character varying,
    content_size bigint DEFAULT 0,
    blob_path character varying,
    encryption_key_id character varying,
    backup_version integer DEFAULT 1,
    metadata json DEFAULT '{}'::json,
    is_deleted boolean DEFAULT false,
    indexed_at timestamp without time zone,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    parent_external_id character varying,
    backend_id uuid,
    chat_version_id uuid
);


--
-- Name: snapshot_items_effective(uuid); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.snapshot_items_effective(p_snapshot_id uuid) RETURNS SETOF public.snapshot_items
    LANGUAGE sql STABLE
    AS $$
        SELECT o.* FROM snapshot_items o
         WHERE o.snapshot_id = (SELECT COALESCE(s.reuse_chain_root_id, s.id) FROM snapshots s
                                 WHERE s.id = p_snapshot_id)
        UNION ALL
        SELECT b.* FROM snapshot_items b
         WHERE b.snapshot_id = (SELECT t.overlay_base_id FROM snapshots s
                                  JOIN snapshots t ON t.id = COALESCE(s.reuse_chain_root_id, s.id)
                                 WHERE s.id = p_snapshot_id)
           AND b.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT', 'ARCHIVE_ITEM', 'ARCHIVE_ATTACHMENT',
                               'TEAMS_CHAT_MESSAGE', 'CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT',
                               'SHAREPOINT_LIST', 'SHAREPOINT_FILE', 'SHAREPOINT_FOLDER', 'SHAREPOINT_LIST_ITEM')
           AND NOT EXISTS (SELECT 1 FROM snapshot_items o
                            WHERE o.snapshot_id = (SELECT COALESCE(s.reuse_chain_root_id, s.id) FROM snapshots s
                                                    WHERE s.id = p_snapshot_id)
                              AND o.item_type = b.item_type AND o.external_id = b.external_id)
           AND NOT EXISTS (SELECT 1 FROM snapshot_overlay_removals r
                            WHERE r.snapshot_id = (SELECT COALESCE(s.reuse_chain_root_id, s.id) FROM snapshots s
                                                    WHERE s.id = p_snapshot_id)
                              AND r.item_type = b.item_type AND r.external_id = b.external_id)
           AND (b.item_type NOT IN ('EMAIL_ATTACHMENT', 'ARCHIVE_ATTACHMENT')
                OR EXISTS (SELECT 1 FROM snapshot_items o
                            WHERE o.snapshot_id = (SELECT COALESCE(s.reuse_chain_root_id, s.id) FROM snapshots s
                                                    WHERE s.id = p_snapshot_id)
                              AND o.item_type = CASE b.item_type WHEN 'ARCHIVE_ATTACHMENT' THEN 'ARCHIVE_ITEM' ELSE 'EMAIL' END
                              AND o.external_id = COALESCE(b.parent_external_id, split_part(b.external_id, '::', 1)))
                OR (EXISTS (SELECT 1 FROM snapshot_items p
                             WHERE p.snapshot_id = (SELECT t.overlay_base_id FROM snapshots s
                                                      JOIN snapshots t ON t.id = COALESCE(s.reuse_chain_root_id, s.id)
                                                     WHERE s.id = p_snapshot_id)
                               AND p.item_type = CASE b.item_type WHEN 'ARCHIVE_ATTACHMENT' THEN 'ARCHIVE_ITEM' ELSE 'EMAIL' END
                               AND p.external_id = COALESCE(b.parent_external_id, split_part(b.external_id, '::', 1)))
                    AND NOT EXISTS (SELECT 1 FROM snapshot_overlay_removals r
                                     WHERE r.snapshot_id = (SELECT COALESCE(s.reuse_chain_root_id, s.id)
                                                              FROM snapshots s WHERE s.id = p_snapshot_id)
                                       AND r.item_type = CASE b.item_type WHEN 'ARCHIVE_ATTACHMENT' THEN 'ARCHIVE_ITEM' ELSE 'EMAIL' END
                                       AND r.external_id = COALESCE(b.parent_external_id,
                                                                    split_part(b.external_id, '::', 1)))))
        $$;


--
-- Name: tmvault_copy_workflow_delete_guard(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.tmvault_copy_workflow_delete_guard() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
        BEGIN
          IF OLD.state IN ('DRAINING','WAITING','RESUMING') OR OLD.parent_settle_pending THEN
            RAISE EXCEPTION 'active copy workflow must settle before parent deletion' USING ERRCODE='55000';
          END IF;
          RETURN OLD;
        END $$;


--
-- Name: validate_snapshot_overlay_base(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.validate_snapshot_overlay_base() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
        BEGIN
            IF NEW.overlay_base_id IS NULL THEN
                RETURN NEW;
            END IF;
            IF NEW.reuse_of_snapshot_id IS NOT NULL THEN
                RAISE EXCEPTION 'snapshot % cannot be both a reuse pointer and an overlay', NEW.id;
            END IF;
            -- Single level: the base is a FULL snapshot (neither overlay nor pointer) of the same resource.
            PERFORM 1 FROM snapshots b
              WHERE b.id = NEW.overlay_base_id AND b.id <> NEW.id
                AND b.resource_id = NEW.resource_id
                AND b.overlay_base_id IS NULL AND b.reuse_of_snapshot_id IS NULL;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'overlay_base_id % invalid for snapshot % (must be a full snapshot of the same resource)',
                    NEW.overlay_base_id, NEW.id;
            END IF;
            RETURN NEW;
        END;
        $$;


--
-- Name: validate_snapshot_reuse_target(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.validate_snapshot_reuse_target() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
        BEGIN
            IF NEW.reuse_of_snapshot_id IS NULL
               AND NEW.reuse_chain_root_id IS NULL THEN
                RETURN NEW;
            END IF;
            IF NEW.reuse_of_snapshot_id IS NULL
               OR  NEW.reuse_chain_root_id IS NULL THEN
                RAISE EXCEPTION
                    'snapshot % reuse columns must both be NULL or both NOT NULL',
                    NEW.id;
            END IF;
            -- Parent must be a COMPLETED snapshot of the same resource
            -- taken strictly earlier than this one.
            PERFORM 1
               FROM snapshots p
              WHERE p.id = NEW.reuse_of_snapshot_id
                AND p.resource_id = NEW.resource_id
                AND (p.status = 'COMPLETED'::snapshotstatus
                     -- An archive whose only gaps are the same Microsoft-side
                     -- folders as its prior may reuse that PARTIAL prior; the
                     -- marker is written in the same UPDATE (point_at).
                     OR (p.status = 'PARTIAL'::snapshotstatus
                         AND COALESCE(NEW.extra_data::jsonb, '{}'::jsonb) ? 'archive_reused_partial_prior'))
                AND COALESCE(p.started_at, p.created_at)
                  < COALESCE(NEW.started_at, NEW.created_at);
            IF NOT FOUND THEN
                RAISE EXCEPTION
                    'reuse_of_snapshot_id % invalid for snapshot % '
                    '(must be COMPLETED, same resource, earlier started_at)',
                    NEW.reuse_of_snapshot_id, NEW.id;
            END IF;
            -- Chain root must point at a full snapshot of the same
            -- resource (reuse_of_snapshot_id IS NULL on that row).
            -- When the parent itself is a full snapshot the chain
            -- root equals the parent; otherwise it inherits.
            PERFORM 1
               FROM snapshots r
              WHERE r.id = NEW.reuse_chain_root_id
                AND r.resource_id = NEW.resource_id
                AND r.reuse_of_snapshot_id IS NULL;
            IF NOT FOUND THEN
                RAISE EXCEPTION
                    'reuse_chain_root_id % invalid for snapshot % '
                    '(must be a full snapshot of the same resource)',
                    NEW.reuse_chain_root_id, NEW.id;
            END IF;
            RETURN NEW;
        END;
        $$;


--
-- Name: access_groups; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.access_groups (
    id uuid NOT NULL,
    org_id uuid,
    tenant_id uuid,
    name character varying NOT NULL,
    description character varying,
    scope character varying,
    resource_ids uuid[],
    permissions json,
    member_ids uuid[],
    active boolean,
    created_at timestamp without time zone,
    updated_at timestamp without time zone
);


--
-- Name: admin_consent_tokens; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.admin_consent_tokens (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid,
    tenant_id uuid,
    consent_type character varying NOT NULL,
    access_token_encrypted bytea,
    refresh_token_encrypted bytea,
    token_type character varying DEFAULT 'Bearer'::character varying,
    expires_at timestamp without time zone,
    granted_by character varying,
    consented_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    last_used_at timestamp without time zone,
    is_active boolean DEFAULT true,
    scope character varying,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: alembic_version; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.alembic_version (
    version_num character varying(32) NOT NULL
);


--
-- Name: alerts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.alerts (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid,
    org_id uuid,
    type character varying NOT NULL,
    severity character varying DEFAULT 'MEDIUM'::character varying,
    message text NOT NULL,
    resource_id uuid,
    resource_type character varying,
    resource_name character varying,
    triggered_by character varying,
    resolved boolean DEFAULT false,
    resolved_at timestamp without time zone,
    resolved_by uuid,
    resolution_note text,
    details json DEFAULT '{}'::json,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: app_settings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.app_settings (
    id integer NOT NULL,
    discovery_time text DEFAULT '02:00'::text NOT NULL,
    timezone text DEFAULT 'America/Phoenix'::text NOT NULL,
    job_retry_max integer DEFAULT 3 NOT NULL,
    job_retry_delay_minutes integer DEFAULT 5 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_app_settings_singleton CHECK ((id = 1))
);


--
-- Name: app_settings_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.app_settings_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: app_settings_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.app_settings_id_seq OWNED BY public.app_settings.id;


--
-- Name: archive_folder_work; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.archive_folder_work (
    snapshot_id uuid NOT NULL,
    capture_generation uuid NOT NULL,
    scope_key character varying(64) NOT NULL,
    phase character varying(16) NOT NULL,
    base_url text NOT NULL,
    folder_id text NOT NULL,
    parent_scope_key character varying(64),
    parent_generation integer,
    display_path text NOT NULL,
    state character varying(16) NOT NULL,
    scope_generation integer NOT NULL,
    next_url text,
    page_ordinal integer NOT NULL,
    observed_count bigint NOT NULL,
    declared_count bigint,
    terminal_page boolean NOT NULL,
    logical_attempts integer NOT NULL,
    restart_count integer NOT NULL,
    error_count integer NOT NULL,
    gap_kind character varying(64),
    evidence json NOT NULL,
    not_before timestamp with time zone
);


--
-- Name: archive_item_work; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.archive_item_work (
    snapshot_id uuid NOT NULL,
    capture_generation uuid NOT NULL,
    scope_key character varying(64) NOT NULL,
    scope_generation integer NOT NULL,
    external_id text NOT NULL,
    location text NOT NULL,
    folder_id text NOT NULL,
    change_key text,
    item_type text,
    size bigint,
    display_path text NOT NULL,
    page_ordinal integer NOT NULL,
    state character varying(16) NOT NULL,
    gap_kind character varying(64),
    copy_task_id uuid,
    receipt_item_id uuid,
    receipt json NOT NULL
);


--
-- Name: audit_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.audit_events (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid,
    tenant_id uuid,
    actor_id uuid,
    actor_email character varying,
    actor_type character varying DEFAULT 'SYSTEM'::character varying,
    action character varying NOT NULL,
    resource_id uuid,
    resource_type character varying,
    resource_name character varying,
    outcome character varying DEFAULT 'SUCCESS'::character varying,
    job_id uuid,
    snapshot_id uuid,
    details jsonb DEFAULT '{}'::jsonb,
    occurred_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: backup_batches; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.backup_batches (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    completed_at timestamp without time zone,
    source text NOT NULL,
    actor_email text,
    scope_user_ids uuid[] NOT NULL,
    bytes_expected bigint,
    status text DEFAULT 'IN_PROGRESS'::text NOT NULL,
    CONSTRAINT backup_batches_status_check CHECK ((status = ANY (ARRAY['IN_PROGRESS'::text, 'COMPLETED'::text, 'PARTIAL'::text, 'FAILED'::text, 'CANCELLED'::text])))
);


--
-- Name: batch_pending_users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.batch_pending_users (
    batch_id uuid NOT NULL,
    user_id uuid NOT NULL,
    state text NOT NULL,
    deadline_at timestamp without time zone NOT NULL,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: bulk_fanout_seen; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.bulk_fanout_seen (
    job_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: chat_blob_objects; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_blob_objects (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    backend_id uuid NOT NULL,
    container text NOT NULL,
    path text NOT NULL,
    sha256 character varying(64) NOT NULL,
    size bigint NOT NULL,
    encryption_key_id text,
    backup_version integer,
    state character varying(16) NOT NULL,
    capture_attempt_id uuid,
    uploaded_bytes bigint NOT NULL,
    upload_deadline timestamp with time zone,
    quiescent_after timestamp with time zone,
    deletion_task_id uuid,
    deletion_requested_at timestamp with time zone,
    deletion_attempts integer NOT NULL,
    deletion_error text,
    deleted_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_chat_blob_counts CHECK (((size >= 0) AND (uploaded_bytes >= 0) AND (deletion_attempts >= 0))),
    CONSTRAINT ck_chat_blob_state CHECK (((state)::text = ANY ((ARRAY['STAGING'::character varying, 'LIVE'::character varying, 'DELETING'::character varying, 'DELETED'::character varying])::text[])))
);


--
-- Name: chat_capture_attempts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_capture_attempts (
    id uuid NOT NULL,
    snapshot_id uuid,
    resource_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    chat_id text NOT NULL,
    folder_path text NOT NULL,
    principal_id text NOT NULL,
    permission_scope_hash character varying(64) NOT NULL,
    authentication_context_sha256 character varying(64) NOT NULL,
    backend_id uuid NOT NULL,
    partition_id uuid,
    snapshot_lease_token bigint,
    job_lease_token bigint,
    partition_lease_token bigint,
    generation bigint NOT NULL,
    state character varying(24) NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    staged_inventory_id uuid NOT NULL,
    evidence json,
    evidence_history json NOT NULL,
    failure_reason text,
    reused_inventory boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_chat_attempt_generation CHECK ((generation >= 0)),
    CONSTRAINT ck_chat_attempt_state CHECK (((state)::text = ANY ((ARRAY['CREATED'::character varying, 'ENUMERATING'::character varying, 'CONTENT_PENDING'::character varying, 'VERIFYING'::character varying, 'READY'::character varying, 'PUBLISHED'::character varying, 'PARTIAL'::character varying, 'FAILED'::character varying, 'SUPERSEDED'::character varying])::text[])))
);


--
-- Name: chat_catalogue_pins; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_catalogue_pins (
    id uuid NOT NULL,
    inventory_id uuid,
    object_id uuid,
    owner_kind character varying(32) NOT NULL,
    owner_id uuid NOT NULL,
    generation bigint NOT NULL,
    expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_chat_pin_generation CHECK ((generation >= 0)),
    CONSTRAINT ck_chat_pin_target CHECK (((inventory_id IS NULL) <> (object_id IS NULL)))
);


--
-- Name: chat_inventories; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_inventories (
    id uuid NOT NULL,
    capture_attempt_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    chat_id text NOT NULL,
    authentication_context_sha256 character varying(64) NOT NULL,
    observation_hash_version integer DEFAULT 1 NOT NULL,
    state character varying(16) NOT NULL,
    membership_sha256 character varying(64),
    representation_sha256 character varying(64),
    item_count bigint NOT NULL,
    logical_bytes bigint NOT NULL,
    evidence json,
    failure_reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_chat_inventory_complete_evidence CHECK ((((state)::text <> 'COMPLETE'::text) OR ((membership_sha256 IS NOT NULL) AND (representation_sha256 IS NOT NULL) AND (evidence IS NOT NULL)))),
    CONSTRAINT ck_chat_inventory_counts CHECK (((item_count >= 0) AND (logical_bytes >= 0))),
    CONSTRAINT ck_chat_inventory_observation_version CHECK ((observation_hash_version = ANY (ARRAY[1, 2]))),
    CONSTRAINT ck_chat_inventory_state CHECK (((state)::text = ANY ((ARRAY['STAGING'::character varying, 'PARTIAL'::character varying, 'COMPLETE'::character varying])::text[])))
);


--
-- Name: chat_inventory_items; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_inventory_items (
    inventory_id uuid NOT NULL,
    logical_key character varying(64) NOT NULL,
    version_id uuid NOT NULL
);


--
-- Name: chat_item_versions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_item_versions (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    chat_id text NOT NULL,
    logical_key character varying(64) NOT NULL,
    item_type text NOT NULL,
    graph_id text NOT NULL,
    parent_graph_id text,
    payload_sha256 character varying(64) NOT NULL,
    version_sha256 character varying(64) NOT NULL,
    payload json NOT NULL,
    content json,
    object_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_chat_version_parent CHECK (((item_type <> ALL (ARRAY['CHAT_ATTACHMENT'::text, 'CHAT_HOSTED_CONTENT'::text])) OR (parent_graph_id IS NOT NULL)))
);


--
-- Name: chat_presentation_drafts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_presentation_drafts (
    snapshot_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    capture_attempt bigint NOT NULL,
    chat_id text NOT NULL,
    folder_path text NOT NULL,
    quality integer NOT NULL,
    provenance character varying(64) NOT NULL,
    conflicted boolean NOT NULL,
    accepted_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_chat_presentation_draft_quality CHECK (((quality >= 0) AND (quality <= 3)))
);


--
-- Name: chat_presentation_plans; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_presentation_plans (
    snapshot_id uuid NOT NULL,
    state character varying(16) NOT NULL,
    task_id uuid,
    expected_count bigint NOT NULL,
    published_count bigint NOT NULL,
    CONSTRAINT ck_chat_presentation_plan_state CHECK (((state)::text = ANY ((ARRAY['PENDING'::character varying, 'PUBLISHING'::character varying, 'PUBLISHED'::character varying, 'ABORTED'::character varying])::text[])))
);


--
-- Name: chat_thread_messages; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_thread_messages (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    chat_thread_id uuid NOT NULL,
    message_external_id character varying(256) NOT NULL,
    created_date_time timestamp with time zone,
    last_modified_date_time timestamp with time zone,
    from_user_id character varying(128),
    from_display_name character varying(256),
    body_content text,
    body_content_type character varying(16),
    deleted_date_time timestamp with time zone,
    metadata_raw jsonb,
    content_hash character(64),
    content_size bigint,
    archived_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: chat_threads; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_threads (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    chat_id character varying(256) NOT NULL,
    chat_type character varying(32),
    chat_topic text,
    member_names_json jsonb,
    last_updated_at timestamp with time zone,
    last_drained_at timestamp with time zone,
    drain_cursor text,
    drain_failure_state jsonb,
    archived_at timestamp with time zone,
    last_drained_msg_count integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: chat_url_cache; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.chat_url_cache (
    tenant_id uuid NOT NULL,
    url_sha256 character(64) NOT NULL,
    drive_item_id character varying(256),
    content_hash character(64),
    blob_path text,
    content_size bigint,
    inline_b64 text,
    unreachable boolean DEFAULT false NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: copy_work_control; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.copy_work_control (
    id character varying(16) NOT NULL,
    enabled boolean NOT NULL,
    epoch bigint NOT NULL,
    micro_capacity integer NOT NULL,
    giant_capacity integer NOT NULL,
    total_capacity integer NOT NULL,
    tenant_capacity integer NOT NULL,
    virtual_clock double precision NOT NULL,
    CONSTRAINT ck_copy_control_capacity CHECK (((micro_capacity > 0) AND (giant_capacity > 0) AND (total_capacity > 0) AND (tenant_capacity > 0)))
);


--
-- Name: copy_work_inputs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.copy_work_inputs (
    task_id uuid NOT NULL,
    input_key character varying(32) NOT NULL,
    ordinal bigint NOT NULL,
    payload json NOT NULL
);


--
-- Name: copy_work_items; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.copy_work_items (
    task_id uuid NOT NULL,
    ordinal bigint NOT NULL,
    payload json NOT NULL,
    source_snapshot_id uuid,
    phase integer NOT NULL
);


--
-- Name: copy_work_queues; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.copy_work_queues (
    key character varying(64) NOT NULL,
    scope character varying(12) NOT NULL,
    parent_key character varying(64),
    tenant_id uuid NOT NULL,
    sla_policy_id uuid,
    resource_id uuid,
    lane character varying(8) NOT NULL,
    weight integer NOT NULL,
    virtual_finish double precision NOT NULL,
    CONSTRAINT ck_copy_queue_scope_lane CHECK ((((scope)::text = ANY ((ARRAY['TENANT'::character varying, 'POLICY'::character varying, 'RESOURCE'::character varying])::text[])) AND ((lane)::text = ANY ((ARRAY['micro'::character varying, 'giant'::character varying])::text[])))),
    CONSTRAINT ck_copy_queue_weight CHECK (((weight >= 1) AND (weight <= 8)))
);


--
-- Name: copy_work_tasks; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.copy_work_tasks (
    id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    sla_policy_id uuid,
    queue_key character varying(64) NOT NULL,
    resource_queue_key character varying(64) NOT NULL,
    tenant_queue_key character varying(64) NOT NULL,
    idempotency_key character varying(64) NOT NULL,
    kind character varying(32) NOT NULL,
    capture_attempt bigint DEFAULT '0'::bigint NOT NULL,
    lane character varying(8) NOT NULL,
    params json NOT NULL,
    state character varying(16) NOT NULL,
    generation bigint NOT NULL,
    prepared boolean NOT NULL,
    checkpoint bigint NOT NULL,
    row_count bigint NOT NULL,
    bytes_count bigint NOT NULL,
    execution_s double precision DEFAULT '0'::double precision NOT NULL,
    lease_owner_id uuid,
    lease_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    ready_at timestamp with time zone DEFAULT now() NOT NULL,
    queue_entered_at timestamp with time zone DEFAULT now() NOT NULL,
    cumulative_wait_s double precision NOT NULL,
    wait_max_s double precision NOT NULL,
    attempts integer NOT NULL,
    error json,
    CONSTRAINT ck_copy_task_counts CHECK ((((lane)::text = ANY ((ARRAY['micro'::character varying, 'giant'::character varying])::text[])) AND (checkpoint >= 0) AND (generation >= 0) AND (row_count >= 0) AND (bytes_count >= 0))),
    CONSTRAINT ck_copy_task_state CHECK (((state)::text = ANY ((ARRAY['READY'::character varying, 'RUNNING'::character varying, 'COMPLETED'::character varying, 'FAILED'::character varying, 'CANCELLED'::character varying])::text[])))
);


--
-- Name: copy_workflows; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.copy_workflows (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    job_id uuid NOT NULL,
    target_snapshot_id uuid NOT NULL,
    partition_id uuid,
    leaf_key character varying(80) NOT NULL,
    state character varying(16) NOT NULL,
    capture_attempt bigint DEFAULT '0'::bigint NOT NULL,
    generation bigint NOT NULL,
    parent_lease_token bigint NOT NULL,
    snapshot_lease_token bigint NOT NULL,
    job_lease_token bigint NOT NULL,
    continuation json NOT NULL,
    lease_owner_id uuid,
    lease_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    parent_settle_pending boolean DEFAULT false NOT NULL,
    CONSTRAINT ck_copy_workflow_state CHECK (((state)::text = ANY ((ARRAY['DRAINING'::character varying, 'WAITING'::character varying, 'RESUMING'::character varying, 'COMPLETED'::character varying, 'PARTIAL'::character varying, 'FAILED'::character varying, 'CANCELLED'::character varying])::text[])))
);


--
-- Name: discovery_runs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.discovery_runs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    scope json DEFAULT '[]'::json,
    status character varying DEFAULT 'RUNNING'::character varying,
    fetched_count integer DEFAULT 0,
    staged_count integer DEFAULT 0,
    inserted_count integer DEFAULT 0,
    updated_count integer DEFAULT 0,
    unchanged_count integer DEFAULT 0,
    stale_marked_count integer DEFAULT 0,
    error_message text,
    started_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    finished_at timestamp without time zone,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: encryption_config; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.encryption_config (
    id character varying DEFAULT 'singleton'::character varying NOT NULL,
    provider character varying NOT NULL,
    key_reference character varying,
    enabled boolean DEFAULT false NOT NULL,
    verify_readback boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_by character varying
);


--
-- Name: group_policy_assignments; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.group_policy_assignments (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    group_id uuid NOT NULL,
    policy_id uuid NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: job_logs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.job_logs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    job_id uuid,
    "timestamp" timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    level character varying DEFAULT 'INFO'::character varying,
    message text,
    details text
);


--
-- Name: jobs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.jobs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    type public.jobtype DEFAULT 'BACKUP'::public.jobtype NOT NULL,
    tenant_id uuid,
    resource_id uuid,
    batch_resource_ids uuid[] DEFAULT '{}'::uuid[],
    snapshot_id uuid,
    status public.jobstatus DEFAULT 'QUEUED'::public.jobstatus,
    priority integer DEFAULT 5,
    attempts integer DEFAULT 0,
    max_attempts integer DEFAULT 5,
    error_message text,
    progress_pct integer DEFAULT 0,
    items_processed bigint DEFAULT 0,
    bytes_processed bigint DEFAULT 0,
    result json DEFAULT '{}'::json,
    spec json DEFAULT '{}'::json,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    completed_at timestamp without time zone,
    lease_owner_id uuid,
    lease_expires_at timestamp with time zone,
    lease_token bigint DEFAULT 0 NOT NULL,
    requeue_count integer DEFAULT 0 NOT NULL,
    retry_reason text,
    pre_toggle_job_id uuid
);


--
-- Name: mail_attachment_contents; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.mail_attachment_contents (
    tenant_id uuid NOT NULL,
    internet_message_id character varying NOT NULL,
    name character varying NOT NULL,
    graph_size bigint NOT NULL,
    content_type character varying NOT NULL,
    is_inline boolean NOT NULL,
    content_id character varying,
    blob_path character varying NOT NULL,
    content_hash character varying NOT NULL,
    content_size bigint NOT NULL,
    backend_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: mail_folder_delta; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.mail_folder_delta (
    resource_id uuid NOT NULL,
    folder_id text NOT NULL,
    delta_token text NOT NULL,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: mail_folder_fingerprint; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.mail_folder_fingerprint (
    resource_id uuid NOT NULL,
    folder_id text NOT NULL,
    total_item_count integer DEFAULT 0 NOT NULL,
    unread_item_count integer DEFAULT 0 NOT NULL,
    size_in_bytes bigint DEFAULT 0 NOT NULL,
    baseline_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: mail_message_bodies; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.mail_message_bodies (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    fingerprint character(64) NOT NULL,
    first_user_id character varying(128),
    first_snapshot_id uuid,
    from_user_id character varying(128),
    from_address character varying(256),
    from_display_name character varying(256),
    subject text,
    sent_date_time timestamp with time zone,
    received_date_time timestamp with time zone,
    body_content text,
    body_content_type character varying(16),
    has_attachments boolean,
    metadata_raw jsonb,
    content_hash character(64),
    content_size bigint,
    ref_count integer DEFAULT 1 NOT NULL,
    last_referenced_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: onedrive_file_retries; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.onedrive_file_retries (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    file_external_id character varying(256) NOT NULL,
    file_name text,
    drive_id text,
    file_payload jsonb NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    last_error text,
    last_error_class character varying(32),
    next_retry_at timestamp with time zone DEFAULT now() NOT NULL,
    status character varying(16) DEFAULT 'PENDING'::character varying NOT NULL,
    rescued_snapshot_item_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: organizations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.organizations (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying NOT NULL,
    slug character varying NOT NULL,
    storage_region character varying,
    encryption_mode character varying DEFAULT 'TMVAULT_MANAGED'::character varying,
    storage_quota_bytes bigint DEFAULT '536870912000'::bigint,
    storage_bytes_used bigint DEFAULT 0,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: platform_users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.platform_users (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    email character varying NOT NULL,
    name character varying NOT NULL,
    external_user_id character varying,
    org_id uuid,
    tenant_id uuid,
    mfa_enabled boolean DEFAULT false,
    last_login_at timestamp without time zone,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: protected_size_control; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_control (
    singleton boolean DEFAULT true NOT NULL,
    discovery_cursor uuid,
    discovery_done boolean DEFAULT false NOT NULL,
    retirement_at timestamp with time zone DEFAULT '1970-01-01 00:00:00+00'::timestamp with time zone NOT NULL,
    retirement_id bigint DEFAULT 0 NOT NULL,
    retired_cursor bigint DEFAULT 0 NOT NULL,
    discovery_epoch bigint DEFAULT 0 NOT NULL,
    discovery_phase text DEFAULT 'source'::text NOT NULL,
    instance_id uuid DEFAULT gen_random_uuid() NOT NULL,
    owner uuid,
    lease_until timestamp with time zone,
    fence bigint DEFAULT 0 NOT NULL,
    CONSTRAINT protected_size_control_singleton_check CHECK (singleton)
);


--
-- Name: protected_size_event_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_event_snapshots (
    snapshot_id uuid NOT NULL,
    event_id bigint NOT NULL
);


--
-- Name: protected_size_identities; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_identities (
    id bigint NOT NULL,
    resource_id uuid NOT NULL,
    identity_hash text NOT NULL,
    identity text NOT NULL
);


--
-- Name: protected_size_identities_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.protected_size_identities ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.protected_size_identities_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: protected_size_jobs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_jobs (
    resource_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    cursor uuid,
    phase text DEFAULT 'source'::text NOT NULL
);


--
-- Name: protected_size_journal; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_journal (
    id bigint NOT NULL,
    kind text NOT NULL,
    snapshot_ids uuid[] NOT NULL,
    item_ids uuid[] NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT protected_size_journal_check CHECK (((cardinality(snapshot_ids) <= 1000) AND (cardinality(item_ids) <= 1000))),
    CONSTRAINT protected_size_journal_kind_check CHECK ((kind = ANY (ARRAY['items'::text, 'snapshots'::text])))
);


--
-- Name: protected_size_journal_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.protected_size_journal ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.protected_size_journal_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: protected_size_orphans; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_orphans (
    resource_id uuid NOT NULL
);


--
-- Name: protected_size_retired; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_retired (
    event_id bigint NOT NULL
);


--
-- Name: protected_size_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_snapshots (
    snapshot_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    eligible boolean NOT NULL,
    present boolean DEFAULT true NOT NULL,
    revision bigint DEFAULT 0 NOT NULL
);


--
-- Name: protected_size_source_relations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_source_relations (
    relid oid NOT NULL
);


--
-- Name: protected_size_targets; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_targets (
    event_id bigint NOT NULL,
    resource_id uuid NOT NULL,
    acknowledged_at timestamp with time zone,
    processed_offset integer DEFAULT 0 NOT NULL
);


--
-- Name: protected_size_tenant_turns; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_tenant_turns (
    tenant_id uuid NOT NULL,
    last_turn timestamp with time zone NOT NULL
);


--
-- Name: protected_size_winners; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.protected_size_winners (
    resource_id uuid NOT NULL,
    identity_id bigint NOT NULL,
    size bigint NOT NULL,
    snapshot_id uuid,
    item_id uuid,
    created_at timestamp without time zone
);


--
-- Name: provider_work; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_work (
    id uuid NOT NULL,
    leaf_key character varying(80) NOT NULL,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    job_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    partition_id uuid,
    sla_policy_id uuid,
    weight integer NOT NULL,
    tenant_queue_key character varying(64) NOT NULL,
    policy_queue_key character varying(64) NOT NULL,
    resource_queue_key character varying(64) NOT NULL,
    state character varying(16) NOT NULL,
    protocol_version integer NOT NULL,
    generation bigint NOT NULL,
    parent_lease_token bigint NOT NULL,
    snapshot_lease_token bigint NOT NULL,
    job_lease_token bigint NOT NULL,
    lease_owner_id uuid,
    lease_expires_at timestamp with time zone,
    next_eligible_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    queue_entered_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    continuation json NOT NULL,
    parent_settle_pending boolean NOT NULL,
    suspension_generation bigint,
    last_reason character varying(80),
    CONSTRAINT ck_provider_protocol CHECK (((weight > 0) AND (generation >= 0) AND (protocol_version = 1))),
    CONSTRAINT ck_provider_state CHECK (((state)::text = ANY ((ARRAY['DRAINING'::character varying, 'WAITING'::character varying, 'RESUMING'::character varying, 'COMPLETED'::character varying, 'PARTIAL'::character varying, 'FAILED'::character varying, 'CANCELLED'::character varying])::text[])))
);


--
-- Name: provider_work_control; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_work_control (
    id character varying(16) NOT NULL,
    enabled boolean NOT NULL,
    epoch bigint NOT NULL,
    total_capacity integer NOT NULL,
    tenant_capacity integer NOT NULL,
    control_reserve integer NOT NULL,
    virtual_clock double precision NOT NULL,
    CONSTRAINT ck_provider_capacity CHECK (((total_capacity > 0) AND (tenant_capacity > 0) AND (control_reserve > 0)))
);


--
-- Name: provider_work_queues; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_work_queues (
    key character varying(64) NOT NULL,
    scope character varying(12) NOT NULL,
    parent_key character varying(64),
    tenant_id uuid NOT NULL,
    weight integer NOT NULL,
    virtual_finish double precision NOT NULL,
    CONSTRAINT ck_provider_queue_weight CHECK ((weight > 0))
);


--
-- Name: provider_work_units; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.provider_work_units (
    id uuid NOT NULL,
    work_id uuid NOT NULL,
    unit_key character varying(128) NOT NULL,
    kind character varying(32) NOT NULL,
    source_version character varying(128),
    state character varying(16) NOT NULL,
    checkpoint json NOT NULL,
    receipt_id character varying(128),
    attempts bigint NOT NULL,
    waited_s double precision NOT NULL,
    reconciliations integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    deadline_at timestamp with time zone NOT NULL,
    next_eligible_at timestamp with time zone DEFAULT now() NOT NULL,
    error json,
    CONSTRAINT ck_provider_unit_state CHECK ((((state)::text = ANY ((ARRAY['PENDING'::character varying, 'RUNNING'::character varying, 'COMPLETED'::character varying, 'FAILED'::character varying, 'CANCELLED'::character varying])::text[])) AND (attempts >= 0) AND (waited_s >= (0)::double precision) AND (reconciliations >= 0)))
);


--
-- Name: report_configs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.report_configs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid,
    enabled boolean DEFAULT false NOT NULL,
    schedule_type character varying DEFAULT 'daily'::character varying NOT NULL,
    send_empty_report boolean DEFAULT true NOT NULL,
    empty_message character varying DEFAULT 'No updates. No backups occurred.'::character varying,
    send_detailed_report boolean DEFAULT false NOT NULL,
    email_recipients json DEFAULT '[]'::json,
    slack_webhooks json DEFAULT '[]'::json,
    teams_webhooks json DEFAULT '[]'::json,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: report_history; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.report_history (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid,
    report_config_id uuid,
    report_type character varying NOT NULL,
    period_start timestamp without time zone,
    period_end timestamp without time zone,
    generated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    total_backups integer DEFAULT 0,
    successful_backups integer DEFAULT 0,
    failed_backups integer DEFAULT 0,
    success_rate character varying,
    coverage_rate character varying,
    report_data json DEFAULT '{}'::json,
    is_empty boolean DEFAULT false NOT NULL,
    delivery_status json DEFAULT '{}'::json,
    error_message text,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: resource_content_rollup; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.resource_content_rollup (
    child_resource_id uuid NOT NULL,
    latest_snapshot_id uuid NOT NULL,
    types_key text NOT NULL,
    item_count bigint DEFAULT 0 NOT NULL,
    bytes bigint DEFAULT 0 NOT NULL,
    computed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: resource_discovery_staging; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.resource_discovery_staging (
    id bigint NOT NULL,
    run_id uuid,
    tenant_id uuid NOT NULL,
    resource_type character varying NOT NULL,
    external_id character varying NOT NULL,
    display_name character varying NOT NULL,
    email character varying,
    metadata jsonb DEFAULT '{}'::jsonb,
    resource_status character varying DEFAULT 'DISCOVERED'::character varying,
    resource_hash character varying,
    azure_subscription_id character varying,
    azure_resource_group character varying,
    azure_region character varying,
    discovered_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: resource_discovery_staging_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.resource_discovery_staging_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: resource_discovery_staging_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.resource_discovery_staging_id_seq OWNED BY public.resource_discovery_staging.id;


--
-- Name: resource_groups; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.resource_groups (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    name character varying NOT NULL,
    description text,
    group_type character varying DEFAULT 'DYNAMIC'::character varying NOT NULL,
    rules json DEFAULT '[]'::json NOT NULL,
    combinator character varying DEFAULT 'AND'::character varying NOT NULL,
    priority integer DEFAULT 100 NOT NULL,
    auto_protect_new boolean DEFAULT false NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: resource_protected_bytes; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.resource_protected_bytes (
    resource_id uuid NOT NULL,
    latest_snapshot_id uuid,
    bytes bigint DEFAULT 0 NOT NULL,
    computed_at timestamp with time zone DEFAULT now() NOT NULL,
    ledger_bytes bigint DEFAULT 0 NOT NULL,
    ledger_computed_at timestamp with time zone,
    working_bytes bigint DEFAULT 0 NOT NULL,
    ledger_published boolean DEFAULT false NOT NULL,
    last_turn timestamp with time zone DEFAULT '1970-01-01 00:00:00+00'::timestamp with time zone NOT NULL,
    prefer_build boolean DEFAULT false NOT NULL,
    fence bigint DEFAULT 0 NOT NULL,
    next_attempt timestamp with time zone DEFAULT '1970-01-01 00:00:00+00'::timestamp with time zone NOT NULL
);


--
-- Name: resources; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.resources (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid,
    type public.resourcetype DEFAULT 'ENTRA_USER'::public.resourcetype NOT NULL,
    external_id character varying NOT NULL,
    display_name character varying NOT NULL,
    email character varying,
    metadata json DEFAULT '{}'::json,
    sla_policy_id uuid,
    status public.resourcestatus DEFAULT 'DISCOVERED'::public.resourcestatus,
    last_backup_job_id uuid,
    last_backup_at timestamp without time zone,
    last_backup_status character varying,
    storage_bytes bigint DEFAULT 0,
    discovered_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    archived_at timestamp without time zone,
    deletion_queued_at timestamp without time zone,
    azure_subscription_id character varying,
    azure_resource_group character varying,
    azure_region character varying,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    resource_hash character varying,
    parent_resource_id uuid
);


--
-- Name: sharepoint_drive_delta; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.sharepoint_drive_delta (
    resource_id uuid NOT NULL,
    drive_id text NOT NULL,
    delta_token text NOT NULL,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: sla_exclusions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.sla_exclusions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    policy_id uuid NOT NULL,
    exclusion_type character varying NOT NULL,
    pattern character varying NOT NULL,
    workload character varying,
    apply_to_historical boolean DEFAULT false NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: sla_policies; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.sla_policies (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid,
    service_type character varying DEFAULT 'm365'::character varying,
    name character varying NOT NULL,
    frequency character varying DEFAULT 'DAILY'::character varying,
    backup_days character varying[],
    backup_window_start character varying,
    backup_window_end character varying,
    resource_types character varying[],
    batch_size integer DEFAULT 1000,
    max_concurrent_backups integer DEFAULT 5,
    sla_violation_alert boolean DEFAULT true,
    retention_days integer DEFAULT 2555,
    retention_versions integer DEFAULT 10,
    backup_exchange boolean DEFAULT true,
    backup_exchange_archive boolean DEFAULT false,
    backup_exchange_recoverable boolean DEFAULT false,
    backup_onedrive boolean DEFAULT true,
    backup_sharepoint boolean DEFAULT true,
    backup_teams boolean DEFAULT true,
    backup_teams_chats boolean DEFAULT true,
    backup_entra_id boolean DEFAULT true,
    backup_power_platform boolean DEFAULT false,
    backup_copilot boolean DEFAULT false,
    contacts boolean DEFAULT true,
    calendars boolean DEFAULT true,
    tasks boolean DEFAULT false,
    group_mailbox boolean DEFAULT true,
    planner boolean DEFAULT false,
    backup_azure_vm boolean DEFAULT true,
    backup_azure_sql boolean DEFAULT true,
    backup_azure_postgresql boolean DEFAULT true,
    retention_type character varying DEFAULT 'INDEFINITE'::character varying,
    retention_hot_days integer DEFAULT 7,
    retention_cool_days integer DEFAULT 30,
    retention_archive_days integer,
    legal_hold_enabled boolean DEFAULT false,
    legal_hold_until timestamp without time zone,
    immutability_mode character varying DEFAULT 'None'::character varying,
    retention_mode character varying DEFAULT 'FLAT'::character varying NOT NULL,
    gfs_daily_count integer,
    gfs_weekly_count integer,
    gfs_monthly_count integer,
    gfs_yearly_count integer,
    item_retention_days integer,
    item_retention_basis character varying DEFAULT 'SNAPSHOT'::character varying NOT NULL,
    archived_retention_mode character varying DEFAULT 'SAME'::character varying NOT NULL,
    archived_retention_days integer,
    encryption_mode character varying DEFAULT 'VAULT_MANAGED'::character varying NOT NULL,
    key_vault_uri character varying,
    key_name character varying,
    key_version character varying,
    auto_apply_to_matching boolean DEFAULT false NOT NULL,
    enabled boolean DEFAULT true,
    is_default boolean DEFAULT false,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    encryption_status character varying DEFAULT ''::character varying NOT NULL,
    lifecycle_dirty boolean DEFAULT false NOT NULL,
    last_reconciled_at timestamp without time zone,
    reconcile_attempts integer DEFAULT 0 NOT NULL,
    key_version_resolved character varying,
    last_cap_alert_at timestamp without time zone
);


--
-- Name: snapshot_chat_inventories; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.snapshot_chat_inventories (
    snapshot_id uuid NOT NULL,
    chat_id text NOT NULL,
    tenant_id uuid NOT NULL,
    inventory_id uuid NOT NULL,
    capture_attempt_id uuid NOT NULL,
    coverage_status character varying(16) NOT NULL,
    started_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone NOT NULL,
    failure_reason text,
    uploaded_bytes bigint NOT NULL,
    CONSTRAINT ck_snapshot_chat_coverage CHECK (((coverage_status)::text = ANY ((ARRAY['PARTIAL'::character varying, 'COMPLETE'::character varying])::text[])))
);


--
-- Name: snapshot_chat_presentations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.snapshot_chat_presentations (
    snapshot_id uuid NOT NULL,
    chat_id text NOT NULL,
    folder_path text NOT NULL,
    quality integer NOT NULL,
    provenance character varying(64) NOT NULL,
    conflicted boolean NOT NULL,
    policy_version integer NOT NULL
);


--
-- Name: snapshot_overlay_removals; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.snapshot_overlay_removals (
    snapshot_id uuid NOT NULL,
    item_type character varying NOT NULL,
    external_id character varying NOT NULL
);


--
-- Name: snapshot_partitions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.snapshot_partitions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    snapshot_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    resource_id uuid NOT NULL,
    job_id uuid NOT NULL,
    partition_type character varying DEFAULT 'ONEDRIVE_FILES'::character varying NOT NULL,
    drive_id text,
    partition_index integer NOT NULL,
    file_ids json,
    payload json,
    total_files integer DEFAULT 0 NOT NULL,
    total_bytes_est bigint DEFAULT 0 NOT NULL,
    status character varying DEFAULT 'QUEUED'::character varying NOT NULL,
    worker_id character varying,
    worker_region character varying,
    retry_count integer DEFAULT 0 NOT NULL,
    enqueued_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    started_at timestamp without time zone,
    completed_at timestamp without time zone,
    files_uploaded integer DEFAULT 0 NOT NULL,
    bytes_uploaded bigint DEFAULT 0 NOT NULL,
    failure_state json,
    lease_owner_id uuid,
    lease_expires_at timestamp with time zone,
    lease_token bigint DEFAULT 0 NOT NULL,
    requeue_count integer DEFAULT 0 NOT NULL
);


--
-- Name: snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.snapshots (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    resource_id uuid,
    job_id uuid,
    type public.snapshottype DEFAULT 'FULL'::public.snapshottype,
    status public.snapshotstatus DEFAULT 'IN_PROGRESS'::public.snapshotstatus,
    started_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    completed_at timestamp without time zone,
    duration_secs integer,
    item_count integer DEFAULT 0,
    new_item_count integer DEFAULT 0,
    bytes_added bigint DEFAULT 0,
    bytes_total bigint DEFAULT 0,
    delta_token character varying,
    delta_tokens_json json DEFAULT '{}'::json,
    extra_data json DEFAULT '{}'::json,
    snapshot_label character varying,
    content_checksum character varying,
    blob_path character varying,
    storage_version integer DEFAULT 1,
    azure_restore_point_id character varying,
    azure_operation_id character varying,
    dr_replication_status character varying DEFAULT 'pending'::character varying,
    dr_blob_path character varying,
    dr_replicated_at timestamp without time zone,
    dr_error text,
    dr_replication_attempts integer DEFAULT 0,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    hc_drain_status character varying(16) DEFAULT 'NOT_APPLICABLE'::character varying NOT NULL,
    reuse_of_snapshot_id uuid,
    reuse_chain_root_id uuid,
    overlay_base_id uuid,
    lease_owner_id uuid,
    lease_expires_at timestamp with time zone,
    lease_token bigint DEFAULT 0 NOT NULL,
    requeue_count integer DEFAULT 0 NOT NULL,
    backend_id uuid
);


--
-- Name: storage_backends; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.storage_backends (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    kind character varying NOT NULL,
    name character varying NOT NULL,
    endpoint character varying NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    secret_ref character varying NOT NULL,
    is_enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: storage_toggle_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.storage_toggle_events (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    actor_id uuid NOT NULL,
    actor_ip inet,
    from_backend_id uuid NOT NULL,
    to_backend_id uuid NOT NULL,
    reason character varying,
    status character varying DEFAULT 'started'::character varying NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    drain_completed_at timestamp with time zone,
    flip_completed_at timestamp with time zone,
    completed_at timestamp with time zone,
    error_message text,
    pre_flight_checks jsonb,
    drained_job_count integer,
    retried_job_count integer
);


--
-- Name: system_config; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.system_config (
    id smallint NOT NULL,
    active_backend_id uuid NOT NULL,
    transition_state character varying DEFAULT 'stable'::character varying NOT NULL,
    last_toggle_at timestamp with time zone,
    cooldown_until timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT system_config_id_check CHECK ((id = 1))
);


--
-- Name: tenant_dek; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.tenant_dek (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id character varying NOT NULL,
    key_id bytea NOT NULL,
    wrapped_dek bytea NOT NULL,
    kek_id character varying NOT NULL,
    provider character varying NOT NULL,
    state character varying DEFAULT 'active'::character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: tenant_secrets; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.tenant_secrets (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id uuid NOT NULL,
    type character varying NOT NULL,
    name character varying NOT NULL,
    description text,
    metadata_hints json DEFAULT '{}'::json,
    encrypted_payload text,
    is_default boolean DEFAULT false NOT NULL,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: tenants; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.tenants (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid,
    type public.tenanttype DEFAULT 'M365'::public.tenanttype,
    display_name character varying NOT NULL,
    external_tenant_id character varying,
    customer_id character varying,
    subscription_id character varying,
    client_id character varying,
    client_secret_ref character varying,
    graph_client_id character varying,
    graph_client_secret_encrypted bytea,
    status public.tenantstatus DEFAULT 'PENDING'::public.tenantstatus,
    storage_region character varying,
    last_discovery_at timestamp without time zone,
    graph_delta_tokens json DEFAULT '{}'::json,
    extra_data json DEFAULT '{}'::json,
    dr_region_enabled boolean DEFAULT false,
    dr_region character varying,
    dr_storage_account_name character varying,
    dr_storage_account_key_encrypted bytea,
    dr_last_replicated_at timestamp without time zone,
    azure_refresh_token_encrypted bytea,
    azure_refresh_token_updated_at timestamp without time zone,
    azure_subscriptions_cached json DEFAULT '[]'::json,
    azure_sql_servers_configured json DEFAULT '[]'::json,
    archived_at timestamp with time zone,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    azure_pg_servers_configured json DEFAULT '{}'::json
);


--
-- Name: user_roles; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_roles (
    user_id uuid NOT NULL,
    role public.userrole NOT NULL
);


--
-- Name: vm_file_index; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.vm_file_index (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    snapshot_id uuid NOT NULL,
    volume_item_id uuid NOT NULL,
    parent_path character varying NOT NULL,
    name character varying NOT NULL,
    is_directory boolean DEFAULT false NOT NULL,
    size_bytes bigint DEFAULT 0 NOT NULL,
    modified_at timestamp without time zone,
    fs_inode bigint,
    fs_type character varying,
    partition_offset bigint,
    blob_path character varying,
    extents_json json,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: work_dead_letter; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.work_dead_letter (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    work_kind text NOT NULL,
    work_id uuid NOT NULL,
    reason text NOT NULL,
    last_payload json,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: worker_heartbeats; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.worker_heartbeats (
    worker_id uuid NOT NULL,
    replica_id text NOT NULL,
    service_name text NOT NULL,
    pid integer,
    queues text[] DEFAULT ARRAY[]::text[] NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    version text
);


--
-- Name: app_settings id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.app_settings ALTER COLUMN id SET DEFAULT nextval('public.app_settings_id_seq'::regclass);


--
-- Name: resource_discovery_staging id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_discovery_staging ALTER COLUMN id SET DEFAULT nextval('public.resource_discovery_staging_id_seq'::regclass);


--
-- Name: access_groups access_groups_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.access_groups
    ADD CONSTRAINT access_groups_pkey PRIMARY KEY (id);


--
-- Name: admin_consent_tokens admin_consent_tokens_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.admin_consent_tokens
    ADD CONSTRAINT admin_consent_tokens_pkey PRIMARY KEY (id);


--
-- Name: alembic_version alembic_version_pkc; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.alembic_version
    ADD CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num);


--
-- Name: alerts alerts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT alerts_pkey PRIMARY KEY (id);


--
-- Name: app_settings app_settings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.app_settings
    ADD CONSTRAINT app_settings_pkey PRIMARY KEY (id);


--
-- Name: archive_folder_work archive_folder_work_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.archive_folder_work
    ADD CONSTRAINT archive_folder_work_pkey PRIMARY KEY (snapshot_id, capture_generation, scope_key);


--
-- Name: archive_item_work archive_item_work_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.archive_item_work
    ADD CONSTRAINT archive_item_work_pkey PRIMARY KEY (snapshot_id, capture_generation, scope_key, scope_generation, external_id);


--
-- Name: audit_events audit_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.audit_events
    ADD CONSTRAINT audit_events_pkey PRIMARY KEY (id);


--
-- Name: backup_batches backup_batches_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.backup_batches
    ADD CONSTRAINT backup_batches_pkey PRIMARY KEY (id);


--
-- Name: batch_pending_users batch_pending_users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.batch_pending_users
    ADD CONSTRAINT batch_pending_users_pkey PRIMARY KEY (batch_id, user_id);


--
-- Name: bulk_fanout_seen bulk_fanout_seen_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.bulk_fanout_seen
    ADD CONSTRAINT bulk_fanout_seen_pkey PRIMARY KEY (job_id, resource_id);


--
-- Name: chat_blob_objects chat_blob_objects_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_blob_objects
    ADD CONSTRAINT chat_blob_objects_pkey PRIMARY KEY (id);


--
-- Name: chat_capture_attempts chat_capture_attempts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT chat_capture_attempts_pkey PRIMARY KEY (id);


--
-- Name: chat_catalogue_pins chat_catalogue_pins_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_catalogue_pins
    ADD CONSTRAINT chat_catalogue_pins_pkey PRIMARY KEY (id);


--
-- Name: chat_inventories chat_inventories_capture_attempt_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventories
    ADD CONSTRAINT chat_inventories_capture_attempt_id_key UNIQUE (capture_attempt_id);


--
-- Name: chat_inventories chat_inventories_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventories
    ADD CONSTRAINT chat_inventories_pkey PRIMARY KEY (id);


--
-- Name: chat_inventory_items chat_inventory_items_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventory_items
    ADD CONSTRAINT chat_inventory_items_pkey PRIMARY KEY (inventory_id, logical_key);


--
-- Name: chat_item_versions chat_item_versions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_item_versions
    ADD CONSTRAINT chat_item_versions_pkey PRIMARY KEY (id);


--
-- Name: chat_presentation_drafts chat_presentation_drafts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_presentation_drafts
    ADD CONSTRAINT chat_presentation_drafts_pkey PRIMARY KEY (snapshot_id, workflow_id, capture_attempt, chat_id);


--
-- Name: chat_presentation_plans chat_presentation_plans_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_presentation_plans
    ADD CONSTRAINT chat_presentation_plans_pkey PRIMARY KEY (snapshot_id);


--
-- Name: chat_thread_messages chat_thread_messages_chat_thread_id_message_external_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_thread_messages
    ADD CONSTRAINT chat_thread_messages_chat_thread_id_message_external_id_key UNIQUE (chat_thread_id, message_external_id);


--
-- Name: chat_thread_messages chat_thread_messages_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_thread_messages
    ADD CONSTRAINT chat_thread_messages_pkey PRIMARY KEY (id);


--
-- Name: chat_threads chat_threads_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_threads
    ADD CONSTRAINT chat_threads_pkey PRIMARY KEY (id);


--
-- Name: chat_threads chat_threads_tenant_id_chat_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_threads
    ADD CONSTRAINT chat_threads_tenant_id_chat_id_key UNIQUE (tenant_id, chat_id);


--
-- Name: chat_url_cache chat_url_cache_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_url_cache
    ADD CONSTRAINT chat_url_cache_pkey PRIMARY KEY (tenant_id, url_sha256);


--
-- Name: copy_work_control copy_work_control_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_control
    ADD CONSTRAINT copy_work_control_pkey PRIMARY KEY (id);


--
-- Name: copy_work_inputs copy_work_inputs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_inputs
    ADD CONSTRAINT copy_work_inputs_pkey PRIMARY KEY (task_id, input_key, ordinal);


--
-- Name: copy_work_items copy_work_items_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_items
    ADD CONSTRAINT copy_work_items_pkey PRIMARY KEY (task_id, ordinal);


--
-- Name: copy_work_queues copy_work_queues_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_queues
    ADD CONSTRAINT copy_work_queues_pkey PRIMARY KEY (key);


--
-- Name: copy_work_tasks copy_work_tasks_idempotency_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_tasks
    ADD CONSTRAINT copy_work_tasks_idempotency_key_key UNIQUE (idempotency_key);


--
-- Name: copy_work_tasks copy_work_tasks_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_tasks
    ADD CONSTRAINT copy_work_tasks_pkey PRIMARY KEY (id);


--
-- Name: copy_workflows copy_workflows_leaf_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_leaf_key_key UNIQUE (leaf_key);


--
-- Name: copy_workflows copy_workflows_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_pkey PRIMARY KEY (id);


--
-- Name: discovery_runs discovery_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.discovery_runs
    ADD CONSTRAINT discovery_runs_pkey PRIMARY KEY (id);


--
-- Name: encryption_config encryption_config_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.encryption_config
    ADD CONSTRAINT encryption_config_pkey PRIMARY KEY (id);


--
-- Name: group_policy_assignments group_policy_assignments_group_id_policy_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.group_policy_assignments
    ADD CONSTRAINT group_policy_assignments_group_id_policy_id_key UNIQUE (group_id, policy_id);


--
-- Name: group_policy_assignments group_policy_assignments_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.group_policy_assignments
    ADD CONSTRAINT group_policy_assignments_pkey PRIMARY KEY (id);


--
-- Name: job_logs job_logs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.job_logs
    ADD CONSTRAINT job_logs_pkey PRIMARY KEY (id);


--
-- Name: jobs jobs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.jobs
    ADD CONSTRAINT jobs_pkey PRIMARY KEY (id);


--
-- Name: mail_attachment_contents mail_attachment_contents_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_attachment_contents
    ADD CONSTRAINT mail_attachment_contents_pkey PRIMARY KEY (tenant_id, internet_message_id, name, graph_size, content_type, is_inline);


--
-- Name: mail_folder_delta mail_folder_delta_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_folder_delta
    ADD CONSTRAINT mail_folder_delta_pkey PRIMARY KEY (resource_id, folder_id);


--
-- Name: mail_folder_fingerprint mail_folder_fingerprint_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_folder_fingerprint
    ADD CONSTRAINT mail_folder_fingerprint_pkey PRIMARY KEY (resource_id, folder_id);


--
-- Name: mail_message_bodies mail_message_bodies_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_message_bodies
    ADD CONSTRAINT mail_message_bodies_pkey PRIMARY KEY (id);


--
-- Name: mail_message_bodies mail_message_bodies_tenant_id_fingerprint_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_message_bodies
    ADD CONSTRAINT mail_message_bodies_tenant_id_fingerprint_key UNIQUE (tenant_id, fingerprint);


--
-- Name: onedrive_file_retries onedrive_file_retries_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.onedrive_file_retries
    ADD CONSTRAINT onedrive_file_retries_pkey PRIMARY KEY (id);


--
-- Name: onedrive_file_retries onedrive_file_retries_snapshot_id_file_external_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.onedrive_file_retries
    ADD CONSTRAINT onedrive_file_retries_snapshot_id_file_external_id_key UNIQUE (snapshot_id, file_external_id);


--
-- Name: organizations organizations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.organizations
    ADD CONSTRAINT organizations_pkey PRIMARY KEY (id);


--
-- Name: organizations organizations_slug_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.organizations
    ADD CONSTRAINT organizations_slug_key UNIQUE (slug);


--
-- Name: platform_users platform_users_email_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.platform_users
    ADD CONSTRAINT platform_users_email_key UNIQUE (email);


--
-- Name: platform_users platform_users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.platform_users
    ADD CONSTRAINT platform_users_pkey PRIMARY KEY (id);


--
-- Name: protected_size_control protected_size_control_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_control
    ADD CONSTRAINT protected_size_control_pkey PRIMARY KEY (singleton);


--
-- Name: protected_size_event_snapshots protected_size_event_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_event_snapshots
    ADD CONSTRAINT protected_size_event_snapshots_pkey PRIMARY KEY (snapshot_id, event_id);


--
-- Name: protected_size_identities protected_size_identities_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_identities
    ADD CONSTRAINT protected_size_identities_pkey PRIMARY KEY (id);


--
-- Name: protected_size_jobs protected_size_jobs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_jobs
    ADD CONSTRAINT protected_size_jobs_pkey PRIMARY KEY (resource_id, snapshot_id);


--
-- Name: protected_size_journal protected_size_journal_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_journal
    ADD CONSTRAINT protected_size_journal_pkey PRIMARY KEY (id);


--
-- Name: protected_size_orphans protected_size_orphans_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_orphans
    ADD CONSTRAINT protected_size_orphans_pkey PRIMARY KEY (resource_id);


--
-- Name: protected_size_retired protected_size_retired_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_retired
    ADD CONSTRAINT protected_size_retired_pkey PRIMARY KEY (event_id);


--
-- Name: protected_size_snapshots protected_size_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_snapshots
    ADD CONSTRAINT protected_size_snapshots_pkey PRIMARY KEY (snapshot_id);


--
-- Name: protected_size_source_relations protected_size_source_relations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_source_relations
    ADD CONSTRAINT protected_size_source_relations_pkey PRIMARY KEY (relid);


--
-- Name: protected_size_targets protected_size_targets_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_targets
    ADD CONSTRAINT protected_size_targets_pkey PRIMARY KEY (resource_id, event_id);


--
-- Name: protected_size_tenant_turns protected_size_tenant_turns_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_tenant_turns
    ADD CONSTRAINT protected_size_tenant_turns_pkey PRIMARY KEY (tenant_id);


--
-- Name: protected_size_winners protected_size_winners_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_winners
    ADD CONSTRAINT protected_size_winners_pkey PRIMARY KEY (resource_id, identity_id);


--
-- Name: provider_work_control provider_work_control_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work_control
    ADD CONSTRAINT provider_work_control_pkey PRIMARY KEY (id);


--
-- Name: provider_work provider_work_leaf_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_leaf_key_key UNIQUE (leaf_key);


--
-- Name: provider_work provider_work_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_pkey PRIMARY KEY (id);


--
-- Name: provider_work_queues provider_work_queues_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work_queues
    ADD CONSTRAINT provider_work_queues_pkey PRIMARY KEY (key);


--
-- Name: provider_work_units provider_work_units_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work_units
    ADD CONSTRAINT provider_work_units_pkey PRIMARY KEY (id);


--
-- Name: report_configs report_configs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.report_configs
    ADD CONSTRAINT report_configs_pkey PRIMARY KEY (id);


--
-- Name: report_history report_history_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.report_history
    ADD CONSTRAINT report_history_pkey PRIMARY KEY (id);


--
-- Name: resource_content_rollup resource_content_rollup_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_content_rollup
    ADD CONSTRAINT resource_content_rollup_pkey PRIMARY KEY (child_resource_id, types_key);


--
-- Name: resource_discovery_staging resource_discovery_staging_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_discovery_staging
    ADD CONSTRAINT resource_discovery_staging_pkey PRIMARY KEY (id);


--
-- Name: resource_groups resource_groups_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_groups
    ADD CONSTRAINT resource_groups_pkey PRIMARY KEY (id);


--
-- Name: resource_protected_bytes resource_protected_bytes_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_protected_bytes
    ADD CONSTRAINT resource_protected_bytes_pkey PRIMARY KEY (resource_id);


--
-- Name: resources resources_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resources
    ADD CONSTRAINT resources_pkey PRIMARY KEY (id);


--
-- Name: sharepoint_drive_delta sharepoint_drive_delta_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sharepoint_drive_delta
    ADD CONSTRAINT sharepoint_drive_delta_pkey PRIMARY KEY (resource_id, drive_id);


--
-- Name: sla_exclusions sla_exclusions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sla_exclusions
    ADD CONSTRAINT sla_exclusions_pkey PRIMARY KEY (id);


--
-- Name: sla_policies sla_policies_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sla_policies
    ADD CONSTRAINT sla_policies_pkey PRIMARY KEY (id);


--
-- Name: snapshot_chat_inventories snapshot_chat_inventories_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_inventories
    ADD CONSTRAINT snapshot_chat_inventories_pkey PRIMARY KEY (snapshot_id, chat_id);


--
-- Name: snapshot_chat_presentations snapshot_chat_presentations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_presentations
    ADD CONSTRAINT snapshot_chat_presentations_pkey PRIMARY KEY (snapshot_id, chat_id);


--
-- Name: snapshot_items snapshot_items_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_items
    ADD CONSTRAINT snapshot_items_pkey PRIMARY KEY (id);


--
-- Name: snapshot_overlay_removals snapshot_overlay_removals_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_overlay_removals
    ADD CONSTRAINT snapshot_overlay_removals_pkey PRIMARY KEY (snapshot_id, item_type, external_id);


--
-- Name: snapshot_partitions snapshot_partitions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_partitions
    ADD CONSTRAINT snapshot_partitions_pkey PRIMARY KEY (id);


--
-- Name: snapshot_partitions snapshot_partitions_snapshot_id_partition_index_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_partitions
    ADD CONSTRAINT snapshot_partitions_snapshot_id_partition_index_key UNIQUE (snapshot_id, partition_index);


--
-- Name: snapshots snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_pkey PRIMARY KEY (id);


--
-- Name: storage_backends storage_backends_name_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.storage_backends
    ADD CONSTRAINT storage_backends_name_key UNIQUE (name);


--
-- Name: storage_backends storage_backends_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.storage_backends
    ADD CONSTRAINT storage_backends_pkey PRIMARY KEY (id);


--
-- Name: storage_toggle_events storage_toggle_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.storage_toggle_events
    ADD CONSTRAINT storage_toggle_events_pkey PRIMARY KEY (id);


--
-- Name: system_config system_config_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.system_config
    ADD CONSTRAINT system_config_pkey PRIMARY KEY (id);


--
-- Name: tenant_dek tenant_dek_key_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tenant_dek
    ADD CONSTRAINT tenant_dek_key_id_key UNIQUE (key_id);


--
-- Name: tenant_dek tenant_dek_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tenant_dek
    ADD CONSTRAINT tenant_dek_pkey PRIMARY KEY (id);


--
-- Name: tenant_secrets tenant_secrets_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tenant_secrets
    ADD CONSTRAINT tenant_secrets_pkey PRIMARY KEY (id);


--
-- Name: tenants tenants_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tenants
    ADD CONSTRAINT tenants_pkey PRIMARY KEY (id);


--
-- Name: chat_capture_attempts uq_chat_attempt_generation; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT uq_chat_attempt_generation UNIQUE (snapshot_id, chat_id, generation);


--
-- Name: chat_blob_objects uq_chat_blob_location; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_blob_objects
    ADD CONSTRAINT uq_chat_blob_location UNIQUE (backend_id, container, path);


--
-- Name: chat_item_versions uq_chat_item_version; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_item_versions
    ADD CONSTRAINT uq_chat_item_version UNIQUE (tenant_id, chat_id, logical_key, version_sha256);


--
-- Name: provider_work_units uq_provider_unit_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work_units
    ADD CONSTRAINT uq_provider_unit_key UNIQUE (work_id, unit_key);


--
-- Name: user_roles user_roles_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_roles
    ADD CONSTRAINT user_roles_pkey PRIMARY KEY (user_id, role);


--
-- Name: vm_file_index vm_file_index_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.vm_file_index
    ADD CONSTRAINT vm_file_index_pkey PRIMARY KEY (id);


--
-- Name: work_dead_letter work_dead_letter_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.work_dead_letter
    ADD CONSTRAINT work_dead_letter_pkey PRIMARY KEY (id);


--
-- Name: worker_heartbeats worker_heartbeats_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.worker_heartbeats
    ADD CONSTRAINT worker_heartbeats_pkey PRIMARY KEY (worker_id);


--
-- Name: idx_admin_consent_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_admin_consent_active ON public.admin_consent_tokens USING btree (is_active);


--
-- Name: idx_admin_consent_org; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_admin_consent_org ON public.admin_consent_tokens USING btree (org_id);


--
-- Name: idx_admin_consent_tenant; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_admin_consent_tenant ON public.admin_consent_tokens USING btree (tenant_id);


--
-- Name: idx_admin_consent_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_admin_consent_type ON public.admin_consent_tokens USING btree (consent_type);


--
-- Name: idx_audit_events_action; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_events_action ON public.audit_events USING btree (action);


--
-- Name: idx_audit_events_occurred; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_events_occurred ON public.audit_events USING btree (occurred_at DESC);


--
-- Name: idx_audit_events_org; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_events_org ON public.audit_events USING btree (org_id);


--
-- Name: idx_audit_events_resource; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_events_resource ON public.audit_events USING btree (resource_id);


--
-- Name: idx_audit_events_tenant; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_events_tenant ON public.audit_events USING btree (tenant_id);


--
-- Name: idx_discovery_runs_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_discovery_runs_status ON public.discovery_runs USING btree (status);


--
-- Name: idx_discovery_runs_tenant_started; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_discovery_runs_tenant_started ON public.discovery_runs USING btree (tenant_id, started_at DESC);


--
-- Name: idx_discovery_stage_lookup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_discovery_stage_lookup ON public.resource_discovery_staging USING btree (run_id, tenant_id, resource_type, external_id);


--
-- Name: idx_discovery_stage_run; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_discovery_stage_run ON public.resource_discovery_staging USING btree (run_id);


--
-- Name: idx_group_policy_assignments_group; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_group_policy_assignments_group ON public.group_policy_assignments USING btree (group_id);


--
-- Name: idx_group_policy_assignments_policy; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_group_policy_assignments_policy ON public.group_policy_assignments USING btree (policy_id);


--
-- Name: idx_jobs_tenant_type_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_jobs_tenant_type_status ON public.jobs USING btree (tenant_id, type, status) WHERE (status = ANY (ARRAY['QUEUED'::public.jobstatus, 'PENDING'::public.jobstatus, 'RUNNING'::public.jobstatus]));


--
-- Name: idx_report_configs_org; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_report_configs_org ON public.report_configs USING btree (org_id);


--
-- Name: idx_report_history_generated; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_report_history_generated ON public.report_history USING btree (generated_at DESC);


--
-- Name: idx_report_history_org; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_report_history_org ON public.report_history USING btree (org_id);


--
-- Name: idx_resource_groups_priority; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_resource_groups_priority ON public.resource_groups USING btree (tenant_id, priority, enabled);


--
-- Name: idx_resource_groups_tenant; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_resource_groups_tenant ON public.resource_groups USING btree (tenant_id, enabled);


--
-- Name: idx_resources_tenant_status_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_resources_tenant_status_type ON public.resources USING btree (tenant_id, status, type);


--
-- Name: idx_resources_tenant_type_external; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_resources_tenant_type_external ON public.resources USING btree (tenant_id, type, external_id);


--
-- Name: idx_sla_exclusions_policy; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_sla_exclusions_policy ON public.sla_exclusions USING btree (policy_id, enabled);


--
-- Name: idx_sla_policies_tenant_service; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_sla_policies_tenant_service ON public.sla_policies USING btree (tenant_id, service_type);


--
-- Name: idx_snapshot_items_backend; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_backend ON public.snapshot_items USING btree (backend_id);


--
-- Name: idx_snapshot_items_chat_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_chat_created ON public.snapshot_items USING btree (snapshot_id, folder_path, created_at) WHERE ((item_type)::text = ANY ((ARRAY['TEAMS_CHAT_MESSAGE'::character varying, 'TEAMS_MESSAGE'::character varying, 'TEAMS_MESSAGE_REPLY'::character varying])::text[]));


--
-- Name: idx_snapshot_items_folder_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_folder_type ON public.snapshot_items USING btree (folder_path, item_type);


--
-- Name: idx_snapshot_items_metadata_chat_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_metadata_chat_id ON public.snapshot_items USING btree (((metadata ->> 'chatId'::text))) WHERE ((item_type)::text = 'TEAMS_CHAT_MESSAGE'::text);


--
-- Name: idx_snapshot_items_parent_ext; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_parent_ext ON public.snapshot_items USING btree (parent_external_id) WHERE ((item_type)::text = ANY ((ARRAY['CHAT_ATTACHMENT'::character varying, 'CHAT_HOSTED_CONTENT'::character varying])::text[]));


--
-- Name: idx_snapshot_items_snap_type_ext; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_snap_type_ext ON public.snapshot_items USING btree (snapshot_id, item_type, external_id);


--
-- Name: idx_snapshot_items_snapshot_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_snapshot_type ON public.snapshot_items USING btree (snapshot_id, item_type);


--
-- Name: idx_snapshot_items_tenant_checksum; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_tenant_checksum ON public.snapshot_items USING btree (tenant_id, content_checksum);


--
-- Name: idx_snapshot_items_tenant_type_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_items_tenant_type_time ON public.snapshot_items USING btree (tenant_id, item_type, created_at DESC);


--
-- Name: idx_snapshots_backend; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshots_backend ON public.snapshots USING btree (backend_id);


--
-- Name: idx_vm_file_index_lookup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_vm_file_index_lookup ON public.vm_file_index USING btree (snapshot_id, volume_item_id, parent_path);


--
-- Name: idx_vm_file_index_snap; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_vm_file_index_snap ON public.vm_file_index USING btree (snapshot_id);


--
-- Name: ix_archive_folder_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_archive_folder_due ON public.archive_folder_work USING btree (snapshot_id, capture_generation, state, not_before, scope_key);


--
-- Name: ix_archive_folder_parent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_archive_folder_parent ON public.archive_folder_work USING btree (snapshot_id, capture_generation, parent_scope_key);


--
-- Name: ix_archive_item_identity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_archive_item_identity ON public.archive_item_work USING btree (snapshot_id, capture_generation, external_id);


--
-- Name: ix_archive_item_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_archive_item_pending ON public.archive_item_work USING btree (snapshot_id, capture_generation, state, external_id);


--
-- Name: ix_backup_batches_status_inprogress; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_backup_batches_status_inprogress ON public.backup_batches USING btree (status) WHERE (status = 'IN_PROGRESS'::text);


--
-- Name: ix_backup_batches_tenant_started; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_backup_batches_tenant_started ON public.backup_batches USING btree (tenant_id, created_at DESC);


--
-- Name: ix_batch_pending_users_user; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_batch_pending_users_user ON public.batch_pending_users USING btree (user_id);


--
-- Name: ix_chat_blob_objects_capture_attempt_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_blob_objects_capture_attempt_id ON public.chat_blob_objects USING btree (capture_attempt_id);


--
-- Name: ix_chat_capture_attempts_snapshot_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_capture_attempts_snapshot_id ON public.chat_capture_attempts USING btree (snapshot_id);


--
-- Name: ix_chat_catalogue_pins_inventory_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_catalogue_pins_inventory_id ON public.chat_catalogue_pins USING btree (inventory_id);


--
-- Name: ix_chat_catalogue_pins_object_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_catalogue_pins_object_id ON public.chat_catalogue_pins USING btree (object_id);


--
-- Name: ix_chat_inventory_items_version_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_inventory_items_version_id ON public.chat_inventory_items USING btree (version_id);


--
-- Name: ix_chat_item_versions_object_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_item_versions_object_id ON public.chat_item_versions USING btree (object_id);


--
-- Name: ix_chat_item_versions_parent_lookup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_item_versions_parent_lookup ON public.chat_item_versions USING btree (tenant_id, chat_id, md5(graph_id), item_type);


--
-- Name: ix_chat_thread_messages_thread_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_thread_messages_thread_time ON public.chat_thread_messages USING btree (chat_thread_id, created_date_time DESC);


--
-- Name: ix_chat_threads_tenant; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_threads_tenant ON public.chat_threads USING btree (tenant_id, last_drained_at);


--
-- Name: ix_chat_url_cache_blob_path; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_url_cache_blob_path ON public.chat_url_cache USING btree (blob_path) WHERE (blob_path IS NOT NULL);


--
-- Name: ix_chat_url_cache_last_used; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_chat_url_cache_last_used ON public.chat_url_cache USING btree (tenant_id, last_used_at);


--
-- Name: ix_copy_queue_parent_finish; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_queue_parent_finish ON public.copy_work_queues USING btree (parent_key, virtual_finish, key);


--
-- Name: ix_copy_task_expired; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_task_expired ON public.copy_work_tasks USING btree (state, lease_expires_at);


--
-- Name: ix_copy_task_ready; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_task_ready ON public.copy_work_tasks USING btree (state, ready_at, resource_queue_key);


--
-- Name: ix_copy_task_workflow_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_task_workflow_state ON public.copy_work_tasks USING btree (workflow_id, state);


--
-- Name: ix_copy_work_items_source_snapshot_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_work_items_source_snapshot_id ON public.copy_work_items USING btree (source_snapshot_id);


--
-- Name: ix_copy_workflow_job_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_workflow_job_state ON public.copy_workflows USING btree (job_id, state);


--
-- Name: ix_copy_workflow_parent_settle; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_workflow_parent_settle ON public.copy_workflows USING btree (parent_settle_pending, created_at, id);


--
-- Name: ix_copy_workflow_partition_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_workflow_partition_state ON public.copy_workflows USING btree (partition_id, state);


--
-- Name: ix_copy_workflow_recovery; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_workflow_recovery ON public.copy_workflows USING btree (state, created_at, id);


--
-- Name: ix_copy_workflow_snapshot_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_copy_workflow_snapshot_state ON public.copy_workflows USING btree (target_snapshot_id, state);


--
-- Name: ix_jobs_running_lease; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_jobs_running_lease ON public.jobs USING btree (lease_expires_at) WHERE (status = 'RUNNING'::public.jobstatus);


--
-- Name: ix_jobs_spec_batch_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_jobs_spec_batch_id ON public.jobs USING btree (COALESCE(((spec)::jsonb ->> 'batch_id'::text), ''::text));


--
-- Name: ix_mail_message_bodies_purge; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_mail_message_bodies_purge ON public.mail_message_bodies USING btree (last_referenced_at) WHERE (ref_count <= 0);


--
-- Name: ix_mail_message_bodies_tenant_fp; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_mail_message_bodies_tenant_fp ON public.mail_message_bodies USING btree (tenant_id, fingerprint);


--
-- Name: ix_onedrive_file_retries_ready; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_onedrive_file_retries_ready ON public.onedrive_file_retries USING btree (next_retry_at) WHERE ((status)::text = ANY ((ARRAY['PENDING'::character varying, 'IN_PROGRESS'::character varying])::text[]));


--
-- Name: ix_onedrive_file_retries_snapshot; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_onedrive_file_retries_snapshot ON public.onedrive_file_retries USING btree (snapshot_id, status);


--
-- Name: ix_protected_size_snapshot_items_page; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_protected_size_snapshot_items_page ON public.snapshot_items USING btree (snapshot_id, id);


--
-- Name: ix_provider_parent_settle; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_parent_settle ON public.provider_work USING btree (parent_settle_pending, created_at, id);


--
-- Name: ix_provider_queue_finish; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_queue_finish ON public.provider_work_queues USING btree (parent_key, virtual_finish, key);


--
-- Name: ix_provider_unit_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_unit_due ON public.provider_work_units USING btree (work_id, state, next_eligible_at, id);


--
-- Name: ix_provider_work_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_work_due ON public.provider_work USING btree (state, next_eligible_at, resource_queue_key, id);


--
-- Name: ix_provider_work_expired; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_work_expired ON public.provider_work USING btree (state, lease_expires_at);


--
-- Name: ix_provider_work_job; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_work_job ON public.provider_work USING btree (job_id, state);


--
-- Name: ix_provider_work_partition; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_work_partition ON public.provider_work USING btree (partition_id, state);


--
-- Name: ix_provider_work_snapshot; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_provider_work_snapshot ON public.provider_work USING btree (snapshot_id, state);


--
-- Name: ix_resources_parent_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_resources_parent_id ON public.resources USING btree (parent_resource_id);


--
-- Name: ix_sla_policies_lifecycle_dirty; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_sla_policies_lifecycle_dirty ON public.sla_policies USING btree (lifecycle_dirty) WHERE (lifecycle_dirty = true);


--
-- Name: ix_sla_policies_one_default_per_tenant; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_sla_policies_one_default_per_tenant ON public.sla_policies USING btree (tenant_id) WHERE (is_default = true);


--
-- Name: ix_snap_partition_claim; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snap_partition_claim ON public.snapshot_partitions USING btree (enqueued_at) WHERE ((status)::text = ANY ((ARRAY['QUEUED'::character varying, 'IN_PROGRESS'::character varying])::text[]));


--
-- Name: ix_snap_partition_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snap_partition_status ON public.snapshot_partitions USING btree (snapshot_id, status);


--
-- Name: ix_snap_partition_type_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snap_partition_type_status ON public.snapshot_partitions USING btree (snapshot_id, partition_type, status);


--
-- Name: ix_snapshot_chat_inventories_inventory_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshot_chat_inventories_inventory_id ON public.snapshot_chat_inventories USING btree (inventory_id);


--
-- Name: ix_snapshot_items_chat_version_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshot_items_chat_version_id ON public.snapshot_items USING btree (chat_version_id);


--
-- Name: ix_snapshot_items_parent_external_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshot_items_parent_external_id ON public.snapshot_items USING btree (parent_external_id);


--
-- Name: ix_snapshot_partitions_inprog_lease; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshot_partitions_inprog_lease ON public.snapshot_partitions USING btree (lease_expires_at) WHERE ((status)::text = ANY ((ARRAY['QUEUED'::character varying, 'IN_PROGRESS'::character varying])::text[]));


--
-- Name: ix_snapshot_partitions_job_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshot_partitions_job_id ON public.snapshot_partitions USING btree (job_id);


--
-- Name: ix_snapshots_hc_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshots_hc_pending ON public.snapshots USING btree (hc_drain_status) WHERE ((hc_drain_status)::text = 'PENDING'::text);


--
-- Name: ix_snapshots_inprog_lease; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshots_inprog_lease ON public.snapshots USING btree (lease_expires_at) WHERE (status = 'IN_PROGRESS'::public.snapshotstatus);


--
-- Name: ix_snapshots_job_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshots_job_id ON public.snapshots USING btree (job_id);


--
-- Name: ix_snapshots_job_resource_inprogress; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ix_snapshots_job_resource_inprogress ON public.snapshots USING btree (job_id, resource_id) WHERE (status = 'IN_PROGRESS'::public.snapshotstatus);


--
-- Name: ix_snapshots_overlay_base; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshots_overlay_base ON public.snapshots USING btree (overlay_base_id) WHERE (overlay_base_id IS NOT NULL);


--
-- Name: ix_snapshots_reuse_chain_root; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshots_reuse_chain_root ON public.snapshots USING btree (reuse_chain_root_id) WHERE (reuse_chain_root_id IS NOT NULL);


--
-- Name: ix_snapshots_reuse_of_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_snapshots_reuse_of_id ON public.snapshots USING btree (reuse_of_snapshot_id) WHERE (reuse_of_snapshot_id IS NOT NULL);


--
-- Name: ix_tenant_dek_tenant_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_tenant_dek_tenant_id ON public.tenant_dek USING btree (tenant_id);


--
-- Name: ix_work_dead_letter_kind_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_work_dead_letter_kind_created ON public.work_dead_letter USING btree (work_kind, created_at DESC);


--
-- Name: ix_worker_heartbeats_last_seen; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_worker_heartbeats_last_seen ON public.worker_heartbeats USING btree (last_seen_at);


--
-- Name: protected_size_event_snapshots_event_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_event_snapshots_event_id_idx ON public.protected_size_event_snapshots USING btree (event_id);


--
-- Name: protected_size_identity_lookup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_identity_lookup ON public.protected_size_identities USING btree (resource_id, identity_hash);


--
-- Name: protected_size_journal_created_at_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_journal_created_at_id_idx ON public.protected_size_journal USING btree (created_at, id);


--
-- Name: protected_size_snapshot_tombstones; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_snapshot_tombstones ON public.protected_size_snapshots USING btree (snapshot_id) WHERE (NOT present);


--
-- Name: protected_size_snapshots_resource_id_snapshot_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_snapshots_resource_id_snapshot_id_idx ON public.protected_size_snapshots USING btree (resource_id, snapshot_id);


--
-- Name: protected_size_targets_acknowledged_at_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_targets_acknowledged_at_idx ON public.protected_size_targets USING btree (acknowledged_at);


--
-- Name: protected_size_targets_event_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_targets_event_id_idx ON public.protected_size_targets USING btree (event_id);


--
-- Name: protected_size_targets_resource_id_event_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_targets_resource_id_event_id_idx ON public.protected_size_targets USING btree (resource_id, event_id) WHERE (acknowledged_at IS NULL);


--
-- Name: protected_size_winner_anchor; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX protected_size_winner_anchor ON public.protected_size_winners USING btree (resource_id, snapshot_id, item_id);


--
-- Name: tenants_external_tenant_id_type_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX tenants_external_tenant_id_type_key ON public.tenants USING btree (external_tenant_id, type) WHERE (external_tenant_id IS NOT NULL);


--
-- Name: uq_chat_complete_inventory; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_chat_complete_inventory ON public.chat_inventories USING btree (tenant_id, chat_id, authentication_context_sha256, membership_sha256, representation_sha256) WHERE ((state)::text = 'COMPLETE'::text);


--
-- Name: uq_resource_tier2_child_per_parent; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_resource_tier2_child_per_parent ON public.resources USING btree (tenant_id, type, parent_resource_id) WHERE ((parent_resource_id IS NOT NULL) AND (type = ANY (ARRAY['USER_MAIL'::public.resourcetype, 'USER_ONEDRIVE'::public.resourcetype, 'USER_CONTACTS'::public.resourcetype, 'USER_CALENDAR'::public.resourcetype, 'USER_CHATS'::public.resourcetype, 'USER_ARCHIVE'::public.resourcetype])));


--
-- Name: uq_snapshot_items_snap_ext_type; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_snapshot_items_snap_ext_type ON public.snapshot_items USING btree (snapshot_id, external_id, item_type);


--
-- Name: uq_tenant_dek_active; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_tenant_dek_active ON public.tenant_dek USING btree (tenant_id) WHERE ((state)::text = 'active'::text);


--
-- Name: copy_workflows copy_workflow_delete_guard; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER copy_workflow_delete_guard BEFORE DELETE ON public.copy_workflows FOR EACH ROW EXECUTE FUNCTION public.tmvault_copy_workflow_delete_guard();


--
-- Name: snapshot_items protected_size_delete; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_delete AFTER DELETE ON public.snapshot_items REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_capture('items');


--
-- Name: snapshots protected_size_delete; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_delete AFTER DELETE ON public.snapshots REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_capture('snapshots');


--
-- Name: snapshot_items protected_size_insert; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_insert AFTER INSERT ON public.snapshot_items REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_capture('items');


--
-- Name: snapshots protected_size_insert; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_insert AFTER INSERT ON public.snapshots REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_capture('snapshots');


--
-- Name: resources protected_size_resource_delete; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_resource_delete AFTER DELETE ON public.resources REFERENCING OLD TABLE AS resource_old FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_resource_delete();


--
-- Name: snapshot_items protected_size_truncate; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_truncate BEFORE TRUNCATE ON public.snapshot_items FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_reject_truncate();


--
-- Name: snapshots protected_size_truncate; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_truncate BEFORE TRUNCATE ON public.snapshots FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_reject_truncate();


--
-- Name: snapshot_items protected_size_update; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_update AFTER UPDATE ON public.snapshot_items REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_capture('items');


--
-- Name: snapshots protected_size_update; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER protected_size_update AFTER UPDATE ON public.snapshots REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION public.protected_size_capture('snapshots');


--
-- Name: snapshots snapshots_overlay_validate; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER snapshots_overlay_validate BEFORE INSERT OR UPDATE OF overlay_base_id, reuse_of_snapshot_id ON public.snapshots FOR EACH ROW EXECUTE FUNCTION public.validate_snapshot_overlay_base();


--
-- Name: snapshots snapshots_reuse_validate; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER snapshots_reuse_validate BEFORE INSERT OR UPDATE OF reuse_of_snapshot_id, reuse_chain_root_id ON public.snapshots FOR EACH ROW EXECUTE FUNCTION public.validate_snapshot_reuse_target();


--
-- Name: snapshot_items trg_snapshot_items_default_backend; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_snapshot_items_default_backend BEFORE INSERT ON public.snapshot_items FOR EACH ROW EXECUTE FUNCTION public.default_snapshot_backend_id();


--
-- Name: snapshots trg_snapshots_default_backend; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_snapshots_default_backend BEFORE INSERT ON public.snapshots FOR EACH ROW EXECUTE FUNCTION public.default_snapshot_backend_id();


--
-- Name: storage_backends trg_storage_backends_notify; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_storage_backends_notify AFTER INSERT OR DELETE OR UPDATE ON public.storage_backends FOR EACH ROW EXECUTE FUNCTION public.notify_storage_backends_changed();


--
-- Name: system_config trg_system_config_notify; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_system_config_notify AFTER INSERT OR UPDATE ON public.system_config FOR EACH ROW EXECUTE FUNCTION public.notify_system_config_changed();


--
-- Name: access_groups access_groups_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.access_groups
    ADD CONSTRAINT access_groups_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: access_groups access_groups_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.access_groups
    ADD CONSTRAINT access_groups_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: admin_consent_tokens admin_consent_tokens_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.admin_consent_tokens
    ADD CONSTRAINT admin_consent_tokens_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: admin_consent_tokens admin_consent_tokens_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.admin_consent_tokens
    ADD CONSTRAINT admin_consent_tokens_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: alerts alerts_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT alerts_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: alerts alerts_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT alerts_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: archive_folder_work archive_folder_work_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.archive_folder_work
    ADD CONSTRAINT archive_folder_work_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: archive_item_work archive_item_work_copy_task_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.archive_item_work
    ADD CONSTRAINT archive_item_work_copy_task_id_fkey FOREIGN KEY (copy_task_id) REFERENCES public.copy_work_tasks(id) ON DELETE SET NULL;


--
-- Name: archive_item_work archive_item_work_receipt_item_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.archive_item_work
    ADD CONSTRAINT archive_item_work_receipt_item_id_fkey FOREIGN KEY (receipt_item_id) REFERENCES public.snapshot_items(id) ON DELETE SET NULL;


--
-- Name: archive_item_work archive_item_work_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.archive_item_work
    ADD CONSTRAINT archive_item_work_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: audit_events audit_events_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.audit_events
    ADD CONSTRAINT audit_events_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: audit_events audit_events_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.audit_events
    ADD CONSTRAINT audit_events_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: batch_pending_users batch_pending_users_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.batch_pending_users
    ADD CONSTRAINT batch_pending_users_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES public.backup_batches(id) ON DELETE CASCADE;


--
-- Name: batch_pending_users batch_pending_users_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.batch_pending_users
    ADD CONSTRAINT batch_pending_users_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: bulk_fanout_seen bulk_fanout_seen_job_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.bulk_fanout_seen
    ADD CONSTRAINT bulk_fanout_seen_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.jobs(id) ON DELETE CASCADE;


--
-- Name: bulk_fanout_seen bulk_fanout_seen_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.bulk_fanout_seen
    ADD CONSTRAINT bulk_fanout_seen_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: chat_blob_objects chat_blob_objects_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_blob_objects
    ADD CONSTRAINT chat_blob_objects_backend_id_fkey FOREIGN KEY (backend_id) REFERENCES public.storage_backends(id);


--
-- Name: chat_blob_objects chat_blob_objects_capture_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_blob_objects
    ADD CONSTRAINT chat_blob_objects_capture_attempt_id_fkey FOREIGN KEY (capture_attempt_id) REFERENCES public.chat_capture_attempts(id) ON DELETE SET NULL;


--
-- Name: chat_blob_objects chat_blob_objects_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_blob_objects
    ADD CONSTRAINT chat_blob_objects_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: chat_capture_attempts chat_capture_attempts_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT chat_capture_attempts_backend_id_fkey FOREIGN KEY (backend_id) REFERENCES public.storage_backends(id);


--
-- Name: chat_capture_attempts chat_capture_attempts_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT chat_capture_attempts_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id);


--
-- Name: chat_capture_attempts chat_capture_attempts_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT chat_capture_attempts_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE SET NULL;


--
-- Name: chat_capture_attempts chat_capture_attempts_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT chat_capture_attempts_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: chat_catalogue_pins chat_catalogue_pins_inventory_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_catalogue_pins
    ADD CONSTRAINT chat_catalogue_pins_inventory_id_fkey FOREIGN KEY (inventory_id) REFERENCES public.chat_inventories(id) ON DELETE RESTRICT;


--
-- Name: chat_catalogue_pins chat_catalogue_pins_object_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_catalogue_pins
    ADD CONSTRAINT chat_catalogue_pins_object_id_fkey FOREIGN KEY (object_id) REFERENCES public.chat_blob_objects(id) ON DELETE RESTRICT;


--
-- Name: chat_inventories chat_inventories_capture_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventories
    ADD CONSTRAINT chat_inventories_capture_attempt_id_fkey FOREIGN KEY (capture_attempt_id) REFERENCES public.chat_capture_attempts(id);


--
-- Name: chat_inventories chat_inventories_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventories
    ADD CONSTRAINT chat_inventories_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: chat_inventory_items chat_inventory_items_inventory_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventory_items
    ADD CONSTRAINT chat_inventory_items_inventory_id_fkey FOREIGN KEY (inventory_id) REFERENCES public.chat_inventories(id) ON DELETE CASCADE;


--
-- Name: chat_inventory_items chat_inventory_items_version_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_inventory_items
    ADD CONSTRAINT chat_inventory_items_version_id_fkey FOREIGN KEY (version_id) REFERENCES public.chat_item_versions(id) ON DELETE RESTRICT;


--
-- Name: chat_item_versions chat_item_versions_object_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_item_versions
    ADD CONSTRAINT chat_item_versions_object_id_fkey FOREIGN KEY (object_id) REFERENCES public.chat_blob_objects(id) ON DELETE RESTRICT;


--
-- Name: chat_item_versions chat_item_versions_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_item_versions
    ADD CONSTRAINT chat_item_versions_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: chat_presentation_drafts chat_presentation_drafts_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_presentation_drafts
    ADD CONSTRAINT chat_presentation_drafts_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: chat_presentation_drafts chat_presentation_drafts_workflow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_presentation_drafts
    ADD CONSTRAINT chat_presentation_drafts_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES public.copy_workflows(id) ON DELETE CASCADE;


--
-- Name: chat_presentation_plans chat_presentation_plans_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_presentation_plans
    ADD CONSTRAINT chat_presentation_plans_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: chat_thread_messages chat_thread_messages_chat_thread_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_thread_messages
    ADD CONSTRAINT chat_thread_messages_chat_thread_id_fkey FOREIGN KEY (chat_thread_id) REFERENCES public.chat_threads(id) ON DELETE RESTRICT;


--
-- Name: chat_threads chat_threads_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_threads
    ADD CONSTRAINT chat_threads_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE RESTRICT;


--
-- Name: chat_url_cache chat_url_cache_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_url_cache
    ADD CONSTRAINT chat_url_cache_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: copy_work_inputs copy_work_inputs_task_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_inputs
    ADD CONSTRAINT copy_work_inputs_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.copy_work_tasks(id) ON DELETE CASCADE;


--
-- Name: copy_work_items copy_work_items_source_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_items
    ADD CONSTRAINT copy_work_items_source_snapshot_id_fkey FOREIGN KEY (source_snapshot_id) REFERENCES public.snapshots(id) ON DELETE RESTRICT;


--
-- Name: copy_work_items copy_work_items_task_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_items
    ADD CONSTRAINT copy_work_items_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.copy_work_tasks(id) ON DELETE CASCADE;


--
-- Name: copy_work_tasks copy_work_tasks_queue_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_tasks
    ADD CONSTRAINT copy_work_tasks_queue_key_fkey FOREIGN KEY (queue_key) REFERENCES public.copy_work_queues(key);


--
-- Name: copy_work_tasks copy_work_tasks_resource_queue_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_tasks
    ADD CONSTRAINT copy_work_tasks_resource_queue_key_fkey FOREIGN KEY (resource_queue_key) REFERENCES public.copy_work_queues(key);


--
-- Name: copy_work_tasks copy_work_tasks_tenant_queue_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_tasks
    ADD CONSTRAINT copy_work_tasks_tenant_queue_key_fkey FOREIGN KEY (tenant_queue_key) REFERENCES public.copy_work_queues(key);


--
-- Name: copy_work_tasks copy_work_tasks_workflow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_work_tasks
    ADD CONSTRAINT copy_work_tasks_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES public.copy_workflows(id) ON DELETE CASCADE;


--
-- Name: copy_workflows copy_workflows_job_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.jobs(id) ON DELETE CASCADE;


--
-- Name: copy_workflows copy_workflows_partition_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_partition_id_fkey FOREIGN KEY (partition_id) REFERENCES public.snapshot_partitions(id) ON DELETE CASCADE;


--
-- Name: copy_workflows copy_workflows_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: copy_workflows copy_workflows_target_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_target_snapshot_id_fkey FOREIGN KEY (target_snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: copy_workflows copy_workflows_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.copy_workflows
    ADD CONSTRAINT copy_workflows_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: discovery_runs discovery_runs_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.discovery_runs
    ADD CONSTRAINT discovery_runs_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: chat_capture_attempts fk_chat_attempt_staged_inventory; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.chat_capture_attempts
    ADD CONSTRAINT fk_chat_attempt_staged_inventory FOREIGN KEY (staged_inventory_id) REFERENCES public.chat_inventories(id) DEFERRABLE INITIALLY DEFERRED;


--
-- Name: snapshot_items fk_snapshot_items_chat_version; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_items
    ADD CONSTRAINT fk_snapshot_items_chat_version FOREIGN KEY (chat_version_id) REFERENCES public.chat_item_versions(id) ON DELETE RESTRICT;


--
-- Name: group_policy_assignments group_policy_assignments_group_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.group_policy_assignments
    ADD CONSTRAINT group_policy_assignments_group_id_fkey FOREIGN KEY (group_id) REFERENCES public.resource_groups(id) ON DELETE CASCADE;


--
-- Name: group_policy_assignments group_policy_assignments_policy_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.group_policy_assignments
    ADD CONSTRAINT group_policy_assignments_policy_id_fkey FOREIGN KEY (policy_id) REFERENCES public.sla_policies(id) ON DELETE CASCADE;


--
-- Name: job_logs job_logs_job_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.job_logs
    ADD CONSTRAINT job_logs_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.jobs(id);


--
-- Name: jobs jobs_pre_toggle_job_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.jobs
    ADD CONSTRAINT jobs_pre_toggle_job_id_fkey FOREIGN KEY (pre_toggle_job_id) REFERENCES public.jobs(id);


--
-- Name: jobs jobs_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.jobs
    ADD CONSTRAINT jobs_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id);


--
-- Name: jobs jobs_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.jobs
    ADD CONSTRAINT jobs_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: mail_attachment_contents mail_attachment_contents_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_attachment_contents
    ADD CONSTRAINT mail_attachment_contents_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: mail_folder_delta mail_folder_delta_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_folder_delta
    ADD CONSTRAINT mail_folder_delta_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: mail_folder_fingerprint mail_folder_fingerprint_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_folder_fingerprint
    ADD CONSTRAINT mail_folder_fingerprint_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: mail_message_bodies mail_message_bodies_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.mail_message_bodies
    ADD CONSTRAINT mail_message_bodies_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE RESTRICT;


--
-- Name: onedrive_file_retries onedrive_file_retries_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.onedrive_file_retries
    ADD CONSTRAINT onedrive_file_retries_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: onedrive_file_retries onedrive_file_retries_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.onedrive_file_retries
    ADD CONSTRAINT onedrive_file_retries_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: onedrive_file_retries onedrive_file_retries_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.onedrive_file_retries
    ADD CONSTRAINT onedrive_file_retries_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: platform_users platform_users_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.platform_users
    ADD CONSTRAINT platform_users_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: platform_users platform_users_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.platform_users
    ADD CONSTRAINT platform_users_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: protected_size_event_snapshots protected_size_event_snapshots_event_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_event_snapshots
    ADD CONSTRAINT protected_size_event_snapshots_event_id_fkey FOREIGN KEY (event_id) REFERENCES public.protected_size_journal(id);


--
-- Name: protected_size_retired protected_size_retired_event_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_retired
    ADD CONSTRAINT protected_size_retired_event_id_fkey FOREIGN KEY (event_id) REFERENCES public.protected_size_journal(id);


--
-- Name: protected_size_targets protected_size_targets_event_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.protected_size_targets
    ADD CONSTRAINT protected_size_targets_event_id_fkey FOREIGN KEY (event_id) REFERENCES public.protected_size_journal(id);


--
-- Name: provider_work provider_work_job_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.jobs(id) ON DELETE CASCADE;


--
-- Name: provider_work provider_work_partition_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_partition_id_fkey FOREIGN KEY (partition_id) REFERENCES public.snapshot_partitions(id) ON DELETE CASCADE;


--
-- Name: provider_work provider_work_policy_queue_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_policy_queue_key_fkey FOREIGN KEY (policy_queue_key) REFERENCES public.provider_work_queues(key);


--
-- Name: provider_work provider_work_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: provider_work provider_work_resource_queue_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_resource_queue_key_fkey FOREIGN KEY (resource_queue_key) REFERENCES public.provider_work_queues(key);


--
-- Name: provider_work provider_work_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: provider_work provider_work_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: provider_work provider_work_tenant_queue_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work
    ADD CONSTRAINT provider_work_tenant_queue_key_fkey FOREIGN KEY (tenant_queue_key) REFERENCES public.provider_work_queues(key);


--
-- Name: provider_work_units provider_work_units_work_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.provider_work_units
    ADD CONSTRAINT provider_work_units_work_id_fkey FOREIGN KEY (work_id) REFERENCES public.provider_work(id) ON DELETE CASCADE;


--
-- Name: report_configs report_configs_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.report_configs
    ADD CONSTRAINT report_configs_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: report_history report_history_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.report_history
    ADD CONSTRAINT report_history_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: report_history report_history_report_config_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.report_history
    ADD CONSTRAINT report_history_report_config_id_fkey FOREIGN KEY (report_config_id) REFERENCES public.report_configs(id);


--
-- Name: resource_content_rollup resource_content_rollup_child_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_content_rollup
    ADD CONSTRAINT resource_content_rollup_child_resource_id_fkey FOREIGN KEY (child_resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: resource_discovery_staging resource_discovery_staging_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_discovery_staging
    ADD CONSTRAINT resource_discovery_staging_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.discovery_runs(id) ON DELETE CASCADE;


--
-- Name: resource_discovery_staging resource_discovery_staging_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_discovery_staging
    ADD CONSTRAINT resource_discovery_staging_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: resource_groups resource_groups_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_groups
    ADD CONSTRAINT resource_groups_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: resource_protected_bytes resource_protected_bytes_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resource_protected_bytes
    ADD CONSTRAINT resource_protected_bytes_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: resources resources_parent_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resources
    ADD CONSTRAINT resources_parent_resource_id_fkey FOREIGN KEY (parent_resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: resources resources_sla_policy_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resources
    ADD CONSTRAINT resources_sla_policy_id_fkey FOREIGN KEY (sla_policy_id) REFERENCES public.sla_policies(id);


--
-- Name: resources resources_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.resources
    ADD CONSTRAINT resources_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: sharepoint_drive_delta sharepoint_drive_delta_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sharepoint_drive_delta
    ADD CONSTRAINT sharepoint_drive_delta_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id) ON DELETE CASCADE;


--
-- Name: sla_exclusions sla_exclusions_policy_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sla_exclusions
    ADD CONSTRAINT sla_exclusions_policy_id_fkey FOREIGN KEY (policy_id) REFERENCES public.sla_policies(id) ON DELETE CASCADE;


--
-- Name: sla_policies sla_policies_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sla_policies
    ADD CONSTRAINT sla_policies_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: snapshot_chat_inventories snapshot_chat_inventories_capture_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_inventories
    ADD CONSTRAINT snapshot_chat_inventories_capture_attempt_id_fkey FOREIGN KEY (capture_attempt_id) REFERENCES public.chat_capture_attempts(id);


--
-- Name: snapshot_chat_inventories snapshot_chat_inventories_inventory_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_inventories
    ADD CONSTRAINT snapshot_chat_inventories_inventory_id_fkey FOREIGN KEY (inventory_id) REFERENCES public.chat_inventories(id) ON DELETE RESTRICT;


--
-- Name: snapshot_chat_inventories snapshot_chat_inventories_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_inventories
    ADD CONSTRAINT snapshot_chat_inventories_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: snapshot_chat_inventories snapshot_chat_inventories_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_inventories
    ADD CONSTRAINT snapshot_chat_inventories_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: snapshot_chat_presentations snapshot_chat_presentations_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_chat_presentations
    ADD CONSTRAINT snapshot_chat_presentations_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: snapshot_items snapshot_items_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_items
    ADD CONSTRAINT snapshot_items_backend_id_fkey FOREIGN KEY (backend_id) REFERENCES public.storage_backends(id);


--
-- Name: snapshot_items snapshot_items_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_items
    ADD CONSTRAINT snapshot_items_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id);


--
-- Name: snapshot_items snapshot_items_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_items
    ADD CONSTRAINT snapshot_items_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);


--
-- Name: snapshot_overlay_removals snapshot_overlay_removals_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_overlay_removals
    ADD CONSTRAINT snapshot_overlay_removals_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: snapshot_partitions snapshot_partitions_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshot_partitions
    ADD CONSTRAINT snapshot_partitions_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- Name: snapshots snapshots_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_backend_id_fkey FOREIGN KEY (backend_id) REFERENCES public.storage_backends(id);


--
-- Name: snapshots snapshots_job_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.jobs(id);


--
-- Name: snapshots snapshots_overlay_base_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_overlay_base_id_fkey FOREIGN KEY (overlay_base_id) REFERENCES public.snapshots(id) ON DELETE RESTRICT;


--
-- Name: snapshots snapshots_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.resources(id);


--
-- Name: snapshots snapshots_reuse_chain_root_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_reuse_chain_root_id_fkey FOREIGN KEY (reuse_chain_root_id) REFERENCES public.snapshots(id) ON DELETE RESTRICT;


--
-- Name: snapshots snapshots_reuse_of_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.snapshots
    ADD CONSTRAINT snapshots_reuse_of_snapshot_id_fkey FOREIGN KEY (reuse_of_snapshot_id) REFERENCES public.snapshots(id) ON DELETE RESTRICT;


--
-- Name: storage_toggle_events storage_toggle_events_from_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.storage_toggle_events
    ADD CONSTRAINT storage_toggle_events_from_backend_id_fkey FOREIGN KEY (from_backend_id) REFERENCES public.storage_backends(id);


--
-- Name: storage_toggle_events storage_toggle_events_to_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.storage_toggle_events
    ADD CONSTRAINT storage_toggle_events_to_backend_id_fkey FOREIGN KEY (to_backend_id) REFERENCES public.storage_backends(id);


--
-- Name: system_config system_config_active_backend_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.system_config
    ADD CONSTRAINT system_config_active_backend_id_fkey FOREIGN KEY (active_backend_id) REFERENCES public.storage_backends(id);


--
-- Name: tenant_secrets tenant_secrets_tenant_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tenant_secrets
    ADD CONSTRAINT tenant_secrets_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id) ON DELETE CASCADE;


--
-- Name: tenants tenants_org_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tenants
    ADD CONSTRAINT tenants_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id);


--
-- Name: user_roles user_roles_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_roles
    ADD CONSTRAINT user_roles_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.platform_users(id);


--
-- Name: vm_file_index vm_file_index_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.vm_file_index
    ADD CONSTRAINT vm_file_index_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.snapshots(id) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--


