"""Exception triage: workspaces, members, triage state, notes and an audit log.

A new ``triage`` schema holds what signed-in users record about the rows
of ``marts.exception_list``: an acknowledgement, a status and notes, per
workspace. Rows are keyed by the mart's natural key (flag date, store,
rule) with no foreign key to the mart, because dbt rebuilds the mart by
date (delete and insert) and a foreign key would block or erase triage
rows on every rebuild. ``triage.orphaned_triage()`` lists the triage rows
whose flag the mart no longer holds.

Row-level security decides what each user may read and write. The API
connects as ``ks_app``, which owns nothing here and has no BYPASSRLS, and
names the user for one transaction with
``set_config('app.user_id', <user id>, true)``. Roles (viewer or analyst)
live in ``triage.members``, which only the functions below write. Audit
rows are written by triggers that run as the table owner, so the API
role can neither skip nor forge them; an audit row cannot be updated or
deleted, except when its workspace is purged.

Demo workspaces: ``triage.start_demo('analyst')`` gives a signed-in user
with no workspace a sandbox that expires after 24 hours, at most 50 at a
time, each capped at 300 triage rows, 100 notes and 500 audit rows.
``triage.purge_expired_demos()`` deletes expired demo workspaces and
returns the user ids that no longer belong to any workspace.

Grants to ``ks_app`` are made only when that role exists, so a database
without it (local, CI) still migrates. ``SELECT triage.grant_app_role()``,
run as the owner, makes them later.

Revision ID: 0008
Revises: 0007
Create Date: 2026-12-20
"""

from __future__ import annotations

from alembic import op

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | None = None
depends_on: str | None = None

# Plain tokens only: a Clerk user id (user_...), a test id, a rule id.
USER_ID = r"^[A-Za-z0-9_]{1,64}$"
RULE_ID = r"^[A-Za-z0-9_]{1,64}$"

STATEMENTS: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS triage",
    "REVOKE ALL ON SCHEMA triage FROM PUBLIC",
    # Workspaces: one main workspace with no expiry, and demo sandboxes
    # that always expire.
    f"""
    CREATE TABLE triage.workspaces (
        workspace_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        kind TEXT NOT NULL CONSTRAINT workspaces_kind_check CHECK (kind IN ('main', 'demo')),
        created_by TEXT NOT NULL
            CONSTRAINT workspaces_created_by_check
            CHECK (created_by ~ '{USER_ID}' OR created_by = 'migration'),
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        expires_at TIMESTAMPTZ,
        CONSTRAINT workspaces_expiry_check CHECK ((kind = 'main') = (expires_at IS NULL))
    )
    """,
    "CREATE UNIQUE INDEX workspaces_one_main ON triage.workspaces (kind) WHERE kind = 'main'",
    "CREATE INDEX workspaces_demo_expiry ON triage.workspaces (expires_at) WHERE kind = 'demo'",
    f"""
    CREATE TABLE triage.members (
        workspace_id UUID NOT NULL REFERENCES triage.workspaces (workspace_id) ON DELETE CASCADE,
        user_id TEXT NOT NULL CONSTRAINT members_user_id_check CHECK (user_id ~ '{USER_ID}'),
        role TEXT NOT NULL CONSTRAINT members_role_check CHECK (role IN ('viewer', 'analyst')),
        added_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (workspace_id, user_id)
    )
    """,
    "CREATE INDEX members_user_id ON triage.members (user_id)",
    f"""
    CREATE TABLE triage.exception_triage (
        workspace_id UUID NOT NULL REFERENCES triage.workspaces (workspace_id) ON DELETE CASCADE,
        flag_date DATE NOT NULL,
        store_id INTEGER NOT NULL,
        rule_id TEXT NOT NULL
            CONSTRAINT exception_triage_rule_id_check CHECK (rule_id ~ '{RULE_ID}'),
        status TEXT NOT NULL DEFAULT 'open'
            CONSTRAINT exception_triage_status_check
            CHECK (status IN ('open', 'investigating', 'resolved', 'not_an_issue')),
        acknowledged_by TEXT,
        acknowledged_at TIMESTAMPTZ,
        updated_by TEXT NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        version INTEGER NOT NULL DEFAULT 1
            CONSTRAINT exception_triage_version_check CHECK (version >= 1),
        PRIMARY KEY (workspace_id, flag_date, store_id, rule_id),
        CONSTRAINT exception_triage_acknowledged_check
            CHECK ((acknowledged_by IS NULL) = (acknowledged_at IS NULL))
    )
    """,
    """
    CREATE TABLE triage.exception_notes (
        note_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        workspace_id UUID NOT NULL,
        flag_date DATE NOT NULL,
        store_id INTEGER NOT NULL,
        rule_id TEXT NOT NULL,
        author_id TEXT NOT NULL,
        body TEXT NOT NULL
            CONSTRAINT exception_notes_body_check CHECK (char_length(body) BETWEEN 1 AND 1000),
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        FOREIGN KEY (workspace_id, flag_date, store_id, rule_id)
            REFERENCES triage.exception_triage (workspace_id, flag_date, store_id, rule_id)
            ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX exception_notes_key
        ON triage.exception_notes (workspace_id, flag_date, store_id, rule_id)
    """,
    """
    CREATE TABLE triage.audit_log (
        audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        workspace_id UUID NOT NULL REFERENCES triage.workspaces (workspace_id) ON DELETE CASCADE,
        occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        actor_id TEXT NOT NULL,
        action TEXT NOT NULL
            CONSTRAINT audit_log_action_check
            CHECK (action IN ('created', 'acknowledged', 'status_changed', 'note_added')),
        flag_date DATE NOT NULL,
        store_id INTEGER NOT NULL,
        rule_id TEXT NOT NULL,
        old_value JSONB,
        new_value JSONB,
        request_id TEXT
    )
    """,
    """
    CREATE INDEX audit_log_key
        ON triage.audit_log (workspace_id, flag_date, store_id, rule_id, audit_id)
    """,
    "INSERT INTO triage.workspaces (kind, created_by) VALUES ('main', 'migration')",
    # Identity helpers. The user id lives in a transaction setting the API
    # sets with set_config(..., true); unset or empty is no user.
    """
    CREATE FUNCTION triage.current_user_id() RETURNS TEXT
        LANGUAGE sql STABLE
        SET search_path = pg_catalog, pg_temp
    AS $$ SELECT nullif(current_setting('app.user_id', true), '') $$
    """,
    """
    CREATE FUNCTION triage.has_role(ws UUID, roles TEXT[]) RETURNS BOOLEAN
        LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
        SELECT EXISTS (
            SELECT 1
            FROM triage.members m
            JOIN triage.workspaces w ON w.workspace_id = m.workspace_id
            WHERE m.workspace_id = ws
              AND m.user_id = triage.current_user_id()
              AND m.role = ANY (roles)
              AND (w.expires_at IS NULL OR w.expires_at > now())
        )
    $$
    """,
    # Who a write is recorded against: the signed-in user, or for a
    # maintenance write by a database role, that role's name.
    """
    CREATE FUNCTION triage.actor_id() RETURNS TEXT
        LANGUAGE sql STABLE
        SET search_path = pg_catalog, pg_temp
    AS $$ SELECT coalesce(triage.current_user_id(), 'db:' || session_user) $$
    """,
    # Demo caps: a write past a cap fails with SQLSTATE KS001. The lock on
    # the workspace row makes concurrent writes to one demo take turns, so
    # two of them cannot both pass a count.
    """
    CREATE FUNCTION triage.check_demo_cap(ws UUID, what TEXT, cap INTEGER) RETURNS VOID
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    DECLARE
        used INTEGER;
    BEGIN
        PERFORM 1 FROM triage.workspaces
            WHERE workspace_id = ws AND kind = 'demo' FOR NO KEY UPDATE;
        IF NOT FOUND THEN
            RETURN;
        END IF;
        IF what = 'triage' THEN
            SELECT count(*) INTO used FROM triage.exception_triage WHERE workspace_id = ws;
        ELSIF what = 'notes' THEN
            SELECT count(*) INTO used FROM triage.exception_notes WHERE workspace_id = ws;
        ELSE
            SELECT count(*) INTO used FROM triage.audit_log WHERE workspace_id = ws;
        END IF;
        IF used >= cap THEN
            RAISE EXCEPTION 'this demo workspace has reached its limit of % %', cap,
                CASE what WHEN 'triage' THEN 'triaged exceptions'
                          WHEN 'notes' THEN 'notes' ELSE 'audit entries' END
                USING ERRCODE = 'KS001';
        END IF;
    END
    $$
    """,
    # Triage rows: the trigger, not the caller, sets who and when, keeps
    # the first acknowledgement, and bumps the version on every update
    # that changes something. An update that changes nothing is a no-op.
    # A new row must name a flag the mart holds now.
    r"""
    CREATE FUNCTION triage.exception_triage_before() RETURNS TRIGGER
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    DECLARE
        actor TEXT := triage.actor_id();
    BEGIN
        IF TG_OP = 'INSERT' THEN
            IF to_regclass('marts.exception_list') IS NULL OR NOT EXISTS (
                SELECT 1 FROM marts.exception_list e
                WHERE e.date = NEW.flag_date AND e.store_id = NEW.store_id
                  AND e.rule_id = NEW.rule_id
            ) THEN
                RAISE EXCEPTION 'no exception for % store % rule %',
                    NEW.flag_date, NEW.store_id, NEW.rule_id
                    USING ERRCODE = 'KS003';
            END IF;
            PERFORM triage.check_demo_cap(NEW.workspace_id, 'triage', 300);
            NEW.version := 1;
            IF NEW.acknowledged_by IS NOT NULL THEN
                IF NEW.acknowledged_by IS DISTINCT FROM triage.current_user_id() THEN
                    RAISE EXCEPTION 'an acknowledgement is recorded for the signed-in user only'
                        USING ERRCODE = '42501';
                END IF;
                NEW.acknowledged_at := now();
            ELSE
                NEW.acknowledged_at := NULL;
            END IF;
        ELSE
            IF (NEW.workspace_id, NEW.flag_date, NEW.store_id, NEW.rule_id)
                IS DISTINCT FROM (OLD.workspace_id, OLD.flag_date, OLD.store_id, OLD.rule_id) THEN
                RAISE EXCEPTION 'a triage row keeps its workspace and flag'
                    USING ERRCODE = '22023';
            END IF;
            NEW.version := OLD.version + 1;
            IF OLD.acknowledged_by IS NOT NULL THEN
                NEW.acknowledged_by := OLD.acknowledged_by;
                NEW.acknowledged_at := OLD.acknowledged_at;
            ELSIF NEW.acknowledged_by IS NOT NULL THEN
                IF NEW.acknowledged_by IS DISTINCT FROM triage.current_user_id() THEN
                    RAISE EXCEPTION 'an acknowledgement is recorded for the signed-in user only'
                        USING ERRCODE = '42501';
                END IF;
                NEW.acknowledged_at := now();
            ELSE
                NEW.acknowledged_at := NULL;
            END IF;
            -- Nothing a caller may change has changed: skip the row, so
            -- the version, writer and time stay and no audit row is owed.
            -- The update reports no row changed.
            IF NEW.status IS NOT DISTINCT FROM OLD.status
                AND NEW.acknowledged_by IS NOT DISTINCT FROM OLD.acknowledged_by THEN
                RETURN NULL;
            END IF;
        END IF;
        NEW.updated_by := actor;
        NEW.updated_at := now();
        RETURN NEW;
    END
    $$
    """,
    """
    CREATE TRIGGER exception_triage_before
        BEFORE INSERT OR UPDATE ON triage.exception_triage
        FOR EACH ROW EXECUTE FUNCTION triage.exception_triage_before()
    """,
    """
    CREATE FUNCTION triage.exception_notes_before() RETURNS TRIGGER
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    BEGIN
        IF TG_OP = 'UPDATE' THEN
            RAISE EXCEPTION 'notes cannot be changed' USING ERRCODE = '42501';
        END IF;
        PERFORM triage.check_demo_cap(NEW.workspace_id, 'notes', 100);
        NEW.author_id := triage.actor_id();
        NEW.created_at := now();
        RETURN NEW;
    END
    $$
    """,
    """
    CREATE TRIGGER exception_notes_before
        BEFORE INSERT OR UPDATE ON triage.exception_notes
        FOR EACH ROW EXECUTE FUNCTION triage.exception_notes_before()
    """,
    # The audit log takes inserts from the triggers below and nothing
    # else changes it. A delete is allowed only as the cascade from its
    # workspace's delete (a trigger depth of 2 or more).
    """
    CREATE FUNCTION triage.audit_log_guard() RETURNS TRIGGER
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    BEGIN
        IF TG_OP = 'INSERT' THEN
            PERFORM triage.check_demo_cap(NEW.workspace_id, 'audit', 500);
            RETURN NEW;
        END IF;
        IF TG_OP = 'DELETE' AND pg_trigger_depth() > 1 THEN
            RETURN OLD;
        END IF;
        RAISE EXCEPTION 'the audit log cannot be changed' USING ERRCODE = '42501';
    END
    $$
    """,
    """
    CREATE TRIGGER audit_log_guard
        BEFORE INSERT OR UPDATE OR DELETE ON triage.audit_log
        FOR EACH ROW EXECUTE FUNCTION triage.audit_log_guard()
    """,
    r"""
    CREATE FUNCTION triage.write_audit(
        ws UUID, act TEXT, d DATE, store INTEGER, rule TEXT, old_v JSONB, new_v JSONB
    ) RETURNS VOID
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    DECLARE
        rid TEXT := current_setting('app.request_id', true);
    BEGIN
        IF rid IS NULL OR rid !~ '^[A-Za-z0-9._:-]{1,64}$' THEN
            rid := NULL;
        END IF;
        INSERT INTO triage.audit_log
            (workspace_id, actor_id, action, flag_date, store_id, rule_id,
             old_value, new_value, request_id)
        VALUES (ws, triage.actor_id(), act, d, store, rule, old_v, new_v, rid);
    END
    $$
    """,
    """
    CREATE FUNCTION triage.exception_triage_audit() RETURNS TRIGGER
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    BEGIN
        IF TG_OP = 'INSERT' THEN
            PERFORM triage.write_audit(NEW.workspace_id, 'created', NEW.flag_date, NEW.store_id,
                NEW.rule_id, NULL,
                jsonb_build_object('status', NEW.status, 'acknowledged_by', NEW.acknowledged_by));
            RETURN NULL;
        END IF;
        IF NEW.acknowledged_by IS DISTINCT FROM OLD.acknowledged_by THEN
            PERFORM triage.write_audit(NEW.workspace_id, 'acknowledged', NEW.flag_date,
                NEW.store_id, NEW.rule_id,
                jsonb_build_object('acknowledged_by', OLD.acknowledged_by),
                jsonb_build_object('acknowledged_by', NEW.acknowledged_by));
        END IF;
        IF NEW.status IS DISTINCT FROM OLD.status THEN
            PERFORM triage.write_audit(NEW.workspace_id, 'status_changed', NEW.flag_date,
                NEW.store_id, NEW.rule_id,
                jsonb_build_object('status', OLD.status),
                jsonb_build_object('status', NEW.status));
        END IF;
        RETURN NULL;
    END
    $$
    """,
    """
    CREATE TRIGGER exception_triage_audit
        AFTER INSERT OR UPDATE ON triage.exception_triage
        FOR EACH ROW EXECUTE FUNCTION triage.exception_triage_audit()
    """,
    """
    CREATE FUNCTION triage.exception_notes_audit() RETURNS TRIGGER
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    BEGIN
        PERFORM triage.write_audit(NEW.workspace_id, 'note_added', NEW.flag_date, NEW.store_id,
            NEW.rule_id, NULL, jsonb_build_object('note_id', NEW.note_id));
        RETURN NULL;
    END
    $$
    """,
    """
    CREATE TRIGGER exception_notes_audit
        AFTER INSERT ON triage.exception_notes
        FOR EACH ROW EXECUTE FUNCTION triage.exception_notes_audit()
    """,
    # Row-level security. Every policy requires a role in the row's
    # workspace; with no user set, has_role is false and nothing shows.
    "ALTER TABLE triage.workspaces ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE triage.members ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE triage.exception_triage ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE triage.exception_notes ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE triage.audit_log ENABLE ROW LEVEL SECURITY",
    """
    CREATE POLICY workspaces_read ON triage.workspaces FOR SELECT
        USING (triage.has_role(workspace_id, ARRAY['viewer', 'analyst']))
    """,
    """
    CREATE POLICY members_read_own ON triage.members FOR SELECT
        USING (user_id = triage.current_user_id()
               AND triage.has_role(workspace_id, ARRAY['viewer', 'analyst']))
    """,
    """
    CREATE POLICY exception_triage_read ON triage.exception_triage FOR SELECT
        USING (triage.has_role(workspace_id, ARRAY['viewer', 'analyst']))
    """,
    """
    CREATE POLICY exception_triage_insert ON triage.exception_triage FOR INSERT
        WITH CHECK (triage.has_role(workspace_id, ARRAY['analyst'])
                    AND updated_by = triage.current_user_id())
    """,
    """
    CREATE POLICY exception_triage_update ON triage.exception_triage FOR UPDATE
        USING (triage.has_role(workspace_id, ARRAY['analyst']))
        WITH CHECK (triage.has_role(workspace_id, ARRAY['analyst'])
                    AND updated_by = triage.current_user_id())
    """,
    """
    CREATE POLICY exception_notes_read ON triage.exception_notes FOR SELECT
        USING (triage.has_role(workspace_id, ARRAY['viewer', 'analyst']))
    """,
    """
    CREATE POLICY exception_notes_insert ON triage.exception_notes FOR INSERT
        WITH CHECK (triage.has_role(workspace_id, ARRAY['analyst'])
                    AND author_id = triage.current_user_id())
    """,
    """
    CREATE POLICY audit_log_read ON triage.audit_log FOR SELECT
        USING (triage.has_role(workspace_id, ARRAY['viewer', 'analyst']))
    """,
    # Triage rows whose flag the mart no longer holds (a rule changed or a
    # date was reloaded). A function, not a view: this migration runs
    # before dbt creates the mart on an empty database, and dbt's table
    # swap on a full refresh would drop a view that depends on it. It runs
    # as the caller, so row-level security limits it to their workspaces.
    """
    CREATE FUNCTION triage.orphaned_triage()
        RETURNS TABLE (
            workspace_id UUID, flag_date DATE, store_id INTEGER, rule_id TEXT,
            status TEXT, updated_at TIMESTAMPTZ
        )
        LANGUAGE plpgsql STABLE
        SET search_path = pg_catalog, pg_temp
    AS $$
    #variable_conflict use_column
    BEGIN
        RETURN QUERY
        SELECT t.workspace_id, t.flag_date, t.store_id, t.rule_id, t.status, t.updated_at
        FROM triage.exception_triage t
        WHERE NOT EXISTS (
            SELECT 1 FROM marts.exception_list e
            WHERE e.date = t.flag_date AND e.store_id = t.store_id AND e.rule_id = t.rule_id
        )
        ORDER BY t.flag_date DESC, t.store_id, t.rule_id;
    END
    $$
    """,
    # The one way into a demo workspace. Idempotent for a user who already
    # has a live demo; refused (KS004) for a member of another workspace
    # and (KS002) when 50 demos are live. Seeds up to five recent flags
    # with example statuses and two notes.
    """
    CREATE FUNCTION triage.start_demo(mode TEXT) RETURNS UUID
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    DECLARE
        uid TEXT := triage.current_user_id();
        ws UUID;
        live INTEGER;
    BEGIN
        IF uid IS NULL THEN
            RAISE EXCEPTION 'no signed-in user' USING ERRCODE = '42501';
        END IF;
        IF mode IS DISTINCT FROM 'analyst' THEN
            RAISE EXCEPTION 'the demo is an analyst sandbox only' USING ERRCODE = '22023';
        END IF;
        PERFORM pg_advisory_xact_lock(hashtext('triage.start_demo'));

        SELECT w.workspace_id INTO ws
        FROM triage.members m JOIN triage.workspaces w ON w.workspace_id = m.workspace_id
        WHERE m.user_id = uid AND w.kind = 'demo' AND w.expires_at > now()
        LIMIT 1;
        IF FOUND THEN
            RETURN ws;
        END IF;
        IF EXISTS (
            SELECT 1
            FROM triage.members m
            JOIN triage.workspaces w ON w.workspace_id = m.workspace_id
            WHERE m.user_id = uid AND (w.expires_at IS NULL OR w.expires_at > now())
        ) THEN
            RAISE EXCEPTION 'this user already belongs to a workspace' USING ERRCODE = 'KS004';
        END IF;
        SELECT count(*) INTO live FROM triage.workspaces
            WHERE kind = 'demo' AND expires_at > now();
        IF live >= 50 THEN
            RAISE EXCEPTION 'all 50 demo workspaces are in use; try again later'
                USING ERRCODE = 'KS002';
        END IF;

        INSERT INTO triage.workspaces (kind, created_by, expires_at)
            VALUES ('demo', uid, now() + interval '24 hours')
            RETURNING workspace_id INTO ws;
        INSERT INTO triage.members (workspace_id, user_id, role) VALUES (ws, uid, 'analyst');

        IF to_regclass('marts.exception_list') IS NOT NULL THEN
            INSERT INTO triage.exception_triage
                (workspace_id, flag_date, store_id, rule_id, status, acknowledged_by)
            SELECT ws, s.date, s.store_id, s.rule_id,
                   (ARRAY['investigating', 'resolved', 'not_an_issue', 'open', 'open'])[s.n],
                   CASE WHEN s.n <= 3 THEN uid END
            FROM (
                SELECT e.date, e.store_id, e.rule_id,
                       row_number() OVER (
                           ORDER BY e.date DESC, e.severity_score DESC, e.store_id, e.rule_id
                       )::INTEGER AS n
                FROM marts.exception_list e
                ORDER BY e.date DESC, e.severity_score DESC, e.store_id, e.rule_id
                LIMIT 5
            ) s;
            INSERT INTO triage.exception_notes (workspace_id, flag_date, store_id, rule_id, body)
            SELECT t.workspace_id, t.flag_date, t.store_id, t.rule_id, x.body
            FROM (
                SELECT workspace_id, flag_date, store_id, rule_id,
                       row_number() OVER (ORDER BY flag_date DESC, store_id, rule_id) AS n
                FROM triage.exception_triage
                WHERE workspace_id = ws AND status IN ('investigating', 'resolved')
            ) t
            JOIN (VALUES
                (1, 'Example note: compared the day with the same weekday last month.'),
                (2, 'Example note: the store confirmed a one-off delivery delay.')
            ) AS x (n, body) ON x.n = t.n;
        END IF;
        RETURN ws;
    END
    $$
    """,
    # How many demo workspaces can still start, so the portal can say the
    # demo is full before it creates a sign-in account. Needs no user.
    """
    CREATE FUNCTION triage.demo_seats_left() RETURNS INTEGER
        LANGUAGE sql STABLE SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
        SELECT greatest(0, 50 - count(*))::INTEGER
        FROM triage.workspaces
        WHERE kind = 'demo' AND expires_at > now()
    $$
    """,
    # Run by the daily job as the owner. Deletes expired demo workspaces
    # (their members, triage rows, notes and audit rows go with them) and
    # returns the user ids left with no workspace, for deletion in Clerk.
    """
    CREATE FUNCTION triage.purge_expired_demos() RETURNS SETOF TEXT
        LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, pg_temp
    AS $$
    DECLARE
        expired UUID[];
    BEGIN
        -- The lock start_demo takes: a user restarting a demo waits until
        -- this purge commits, so they are never both kept and returned.
        PERFORM pg_advisory_xact_lock(hashtext('triage.start_demo'));
        SELECT coalesce(array_agg(workspace_id), ARRAY[]::UUID[]) INTO expired
        FROM triage.workspaces
        WHERE kind = 'demo' AND expires_at < now();

        RETURN QUERY
        SELECT DISTINCT m.user_id
        FROM triage.members m
        WHERE m.workspace_id = ANY (expired)
          AND NOT EXISTS (
              SELECT 1 FROM triage.members o
              WHERE o.user_id = m.user_id AND NOT (o.workspace_id = ANY (expired))
          )
        ORDER BY m.user_id;

        DELETE FROM triage.workspaces
        WHERE workspace_id = ANY (expired) AND kind = 'demo';
    END
    $$
    """,
    # Grants for the API's triage role. Safe to run again. Refuses
    # (KS005) a role that could step around row-level security: one that
    # is, or can act as, a superuser or a BYPASSRLS role, or that owns, or
    # can act as the owner of, anything in the triage schema.
    """
    CREATE FUNCTION triage.grant_app_role() RETURNS VOID
        LANGUAGE plpgsql
        SET search_path = pg_catalog, pg_temp
    AS $$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_app') THEN
            RAISE NOTICE 'role ks_app does not exist; no grants made';
            RETURN;
        END IF;
        IF EXISTS (
            SELECT 1 FROM pg_roles r
            WHERE (r.rolsuper OR r.rolbypassrls) AND pg_has_role('ks_app', r.oid, 'MEMBER')
        ) THEN
            RAISE EXCEPTION 'ks_app is or can act as a superuser or BYPASSRLS role; no grants made'
                USING ERRCODE = 'KS005';
        END IF;
        IF EXISTS (
            SELECT 1 FROM pg_namespace n
            WHERE n.nspname = 'triage' AND pg_has_role('ks_app', n.nspowner, 'MEMBER')
        ) OR EXISTS (
            SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'triage' AND pg_has_role('ks_app', c.relowner, 'MEMBER')
        ) OR EXISTS (
            SELECT 1 FROM pg_proc f JOIN pg_namespace n ON n.oid = f.pronamespace
            WHERE n.nspname = 'triage' AND pg_has_role('ks_app', f.proowner, 'MEMBER')
        ) THEN
            RAISE EXCEPTION 'ks_app owns, or can act as the owner of, the triage schema; %',
                'no grants made' USING ERRCODE = 'KS005';
        END IF;
        GRANT USAGE ON SCHEMA triage TO ks_app;
        GRANT SELECT ON triage.workspaces, triage.members, triage.audit_log TO ks_app;
        GRANT SELECT ON triage.exception_triage, triage.exception_notes TO ks_app;
        GRANT INSERT (workspace_id, flag_date, store_id, rule_id, status, acknowledged_by)
            ON triage.exception_triage TO ks_app;
        GRANT UPDATE (status, acknowledged_by) ON triage.exception_triage TO ks_app;
        GRANT INSERT (workspace_id, flag_date, store_id, rule_id, body)
            ON triage.exception_notes TO ks_app;
        GRANT EXECUTE ON FUNCTION triage.current_user_id(), triage.has_role(UUID, TEXT[]),
            triage.start_demo(TEXT), triage.demo_seats_left(), triage.orphaned_triage()
            TO ks_app;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_reader') THEN
            GRANT ks_reader TO ks_app;
        END IF;
    END
    $$
    """,
)

FUNCTIONS: tuple[str, ...] = (
    "triage.current_user_id()",
    "triage.has_role(UUID, TEXT[])",
    "triage.actor_id()",
    "triage.check_demo_cap(UUID, TEXT, INTEGER)",
    "triage.exception_triage_before()",
    "triage.exception_notes_before()",
    "triage.audit_log_guard()",
    "triage.write_audit(UUID, TEXT, DATE, INTEGER, TEXT, JSONB, JSONB)",
    "triage.exception_triage_audit()",
    "triage.exception_notes_audit()",
    "triage.orphaned_triage()",
    "triage.start_demo(TEXT)",
    "triage.demo_seats_left()",
    "triage.purge_expired_demos()",
    "triage.grant_app_role()",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)
    # Functions are executable by PUBLIC by default; only the grants above
    # (and the owner) may run them.
    for function in FUNCTIONS:
        op.execute(f"REVOKE ALL ON FUNCTION {function} FROM PUBLIC")
    op.execute("SELECT triage.grant_app_role()")


def downgrade() -> None:
    # Drops every triage row and the audit history: for dev and CI only.
    op.execute("DROP SCHEMA IF EXISTS triage CASCADE")
