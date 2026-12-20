"""Exception triage (revision 0008) on a real PostgreSQL.

The API reaches the triage tables only as ``ks_app``, a role that owns
nothing and has no BYPASSRLS, after naming the user for one transaction
with ``set_config('app.user_id', ..., true)``. These tests do the same:
every read and write below that stands for the API runs under
``SET LOCAL ROLE ks_app``, so row-level security, the column grants and
the triggers are what is tested, not the test's own superuser.

``marts.exception_list`` is built by dbt, which these tests do not run;
a table with the mart's contract columns stands in for it.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError

from src.db import create_db_engine
from src.migrate import downgrade_database, upgrade_database
from tests.postgres_support import reset_database, url_or_skip

pytestmark = pytest.mark.postgres

VIEWER, ANALYST, OUTSIDER = "user_viewer", "user_analyst", "user_outsider"
SECOND_ANALYST = "user_analyst_two"
IDENTITIES = {"viewer": VIEWER, "analyst": ANALYST, "non-member": OUTSIDER, "unset": None}

DAY = date(2026, 12, 18)
FLAGS = [(DAY, 1, "sales_low"), (DAY, 2, "basket_high"), (DAY - timedelta(days=1), 3, "labor_high")]
TRIAGED = FLAGS[0]
UNTRIAGED = FLAGS[1]


def _create_role(conn: Connection, name: str) -> None:
    """Roles are shared by every database of the cluster, and parallel
    workers may race to create one, so an existing role is fine."""
    conn.execute(text(f"""
        DO $$
        BEGIN
            CREATE ROLE {name} NOLOGIN NOBYPASSRLS;
        EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
        END $$
    """))


def pgcode(exc: DBAPIError) -> str | None:
    return getattr(exc.orig, "pgcode", None)


@pytest.fixture(scope="module")
def engine() -> Iterator[Engine]:
    url = url_or_skip()
    eng = create_db_engine(url)
    reset_database(eng)
    with eng.begin() as conn:
        _create_role(conn, "ks_reader")
        _create_role(conn, "ks_app")
        superuser = conn.execute(text(
            "SELECT rolsuper FROM pg_roles WHERE rolname = current_user"
        )).scalar()
        if not superuser:
            conn.execute(text("GRANT ks_app, ks_reader TO CURRENT_USER"))
    upgrade_database(url)
    with eng.begin() as conn:
        conn.execute(text("CREATE SCHEMA marts"))
        conn.execute(text("""
            CREATE TABLE marts.exception_list (
                date DATE NOT NULL, store_id INTEGER NOT NULL, rule_id TEXT NOT NULL,
                actual_value DOUBLE PRECISION NOT NULL, expected_low DOUBLE PRECISION NOT NULL,
                expected_high DOUBLE PRECISION NOT NULL,
                distance_from_band DOUBLE PRECISION NOT NULL,
                severity_score DOUBLE PRECISION NOT NULL, severity_level TEXT NOT NULL,
                load_id BIGINT NOT NULL,
                PRIMARY KEY (date, store_id, rule_id)
            )
        """))
        conn.execute(text("GRANT USAGE ON SCHEMA marts TO ks_reader"))
        conn.execute(text("GRANT SELECT ON marts.exception_list TO ks_reader"))
    yield eng
    reset_database(eng)
    eng.dispose()


def _main_workspace(conn: Connection) -> str:
    return str(conn.execute(text(
        "SELECT workspace_id FROM triage.workspaces WHERE kind = 'main'"
    )).scalar_one())


def _set_mart(conn: Connection, flags: list[tuple[date, int, str]]) -> None:
    conn.execute(text("DELETE FROM marts.exception_list"))
    for i, (d, store, rule) in enumerate(flags):
        conn.execute(text(
            "INSERT INTO marts.exception_list VALUES (:d, :s, :r, 1, 2, 3, 1, :score, 'warning', 1)"
        ), {"d": d, "s": store, "r": rule, "score": 10 - i})


@pytest.fixture
def main_ws(engine: Engine) -> str:
    """The main workspace with a viewer and an analyst, one triaged flag
    with one note (so one created and one note_added audit row), and the
    stand-in mart holding three flags."""
    with engine.begin() as conn:
        conn.execute(text(
            "TRUNCATE triage.audit_log, triage.exception_notes, triage.exception_triage, "
            "triage.members"
        ))
        conn.execute(text("DELETE FROM triage.workspaces WHERE kind = 'demo'"))
        _set_mart(conn, FLAGS)
        ws = _main_workspace(conn)
        conn.execute(text(
            "INSERT INTO triage.members (workspace_id, user_id, role) VALUES "
            "(:ws, :v, 'viewer'), (:ws, :a, 'analyst'), (:ws, :a2, 'analyst')"
        ), {"ws": ws, "v": VIEWER, "a": ANALYST, "a2": SECOND_ANALYST})
    with session(engine, ANALYST, commit=True) as conn:
        _triage(conn, ws, TRIAGED)
        _note(conn, ws, TRIAGED, "First look")
    return ws


@contextmanager
def session(
    engine: Engine, user: str | None, *, request_id: str | None = None, commit: bool = False,
) -> Iterator[Connection]:
    """One transaction as the API would run it: role ks_app, the user and
    request id set for this transaction only. Rolled back unless commit."""
    with engine.connect() as conn:
        tx = conn.begin()
        try:
            conn.execute(text("SET LOCAL ROLE ks_app"))
            if user is not None:
                conn.execute(text("SELECT set_config('app.user_id', :u, true)"), {"u": user})
            if request_id is not None:
                conn.execute(
                    text("SELECT set_config('app.request_id', :r, true)"), {"r": request_id},
                )
            yield conn
        except BaseException:
            tx.rollback()
            raise
        else:
            tx.commit() if commit else tx.rollback()


def _triage(conn: Connection, ws: str, flag, status: str = "open", ack: str | None = None) -> None:
    d, store, rule = flag
    conn.execute(text(
        "INSERT INTO triage.exception_triage "
        "(workspace_id, flag_date, store_id, rule_id, status, acknowledged_by) "
        "VALUES (:ws, :d, :s, :r, :st, :ack)"
    ), {"ws": ws, "d": d, "s": store, "r": rule, "st": status, "ack": ack})


def _note(conn: Connection, ws: str, flag, body: str) -> None:
    d, store, rule = flag
    conn.execute(text(
        "INSERT INTO triage.exception_notes (workspace_id, flag_date, store_id, rule_id, body) "
        "VALUES (:ws, :d, :s, :r, :b)"
    ), {"ws": ws, "d": d, "s": store, "r": rule, "b": body})


def _count(conn: Connection, table: str) -> int:
    return conn.execute(text(f"SELECT count(*) FROM triage.{table}")).scalar_one()


# The matrix: what each identity may do to each table, through ks_app.
# "rows" is how many rows a read returns; "ok" a write that succeeds;
# "none" an update the policy filters to zero rows; "deny" an error.

READ_TABLES = ("workspaces", "members", "exception_triage", "exception_notes", "audit_log")
VISIBLE = {
    "viewer": {"workspaces": 1, "members": 1, "exception_triage": 1, "exception_notes": 1,
               "audit_log": 2},
    "analyst": {"workspaces": 1, "members": 1, "exception_triage": 1, "exception_notes": 1,
                "audit_log": 2},
    "non-member": dict.fromkeys(READ_TABLES, 0),
    "unset": dict.fromkeys(READ_TABLES, 0),
}


@pytest.mark.parametrize("identity", list(IDENTITIES))
@pytest.mark.parametrize("table", READ_TABLES)
def test_reads_follow_workspace_membership(engine, main_ws, identity, table):
    with session(engine, IDENTITIES[identity]) as conn:
        assert _count(conn, table) == VISIBLE[identity][table]


def _write(conn: Connection, ws: str, table: str, action: str) -> int | None:
    """Run one write and return the rows it touched."""
    d, store, rule = TRIAGED
    key = {"ws": ws, "d": d, "s": store, "r": rule}
    where = "workspace_id = :ws AND flag_date = :d AND store_id = :s AND rule_id = :r"
    if table == "exception_triage" and action == "insert":
        _triage(conn, ws, UNTRIAGED)
        return 1
    if table == "exception_notes" and action == "insert":
        _note(conn, ws, TRIAGED, "Second look")
        return 1
    statements = {
        ("exception_triage", "update"):
            f"UPDATE triage.exception_triage SET status = 'investigating' WHERE {where}",
        ("exception_triage", "delete"): f"DELETE FROM triage.exception_triage WHERE {where}",
        ("exception_notes", "update"): "UPDATE triage.exception_notes SET body = 'x'",
        ("exception_notes", "delete"): "DELETE FROM triage.exception_notes",
        ("audit_log", "insert"):
            "INSERT INTO triage.audit_log (workspace_id, actor_id, action, flag_date, store_id, "
            "rule_id) VALUES (:ws, 'user_analyst', 'created', :d, :s, :r)",
        ("audit_log", "update"): "UPDATE triage.audit_log SET actor_id = 'someone'",
        ("audit_log", "delete"): "DELETE FROM triage.audit_log",
        ("workspaces", "insert"):
            "INSERT INTO triage.workspaces (kind, created_by, expires_at) "
            "VALUES ('demo', 'user_analyst', now() + interval '1 day')",
        ("workspaces", "update"): "UPDATE triage.workspaces SET created_by = 'user_analyst'",
        ("workspaces", "delete"): "DELETE FROM triage.workspaces",
        ("members", "insert"):
            "INSERT INTO triage.members (workspace_id, user_id, role) "
            "VALUES (:ws, 'user_outsider', 'analyst')",
        ("members", "update"): "UPDATE triage.members SET role = 'analyst'",
        ("members", "delete"): "DELETE FROM triage.members",
    }
    return conn.execute(text(statements[(table, action)]), key).rowcount


WRITE_CASES = [
    # (table, action, analyst, viewer, non-member, unset)
    ("exception_triage", "insert", "ok", "deny", "deny", "deny"),
    ("exception_triage", "update", "ok", "none", "none", "none"),
    ("exception_triage", "delete", "deny", "deny", "deny", "deny"),
    ("exception_notes", "insert", "ok", "deny", "deny", "deny"),
    ("exception_notes", "update", "deny", "deny", "deny", "deny"),
    ("exception_notes", "delete", "deny", "deny", "deny", "deny"),
    ("audit_log", "insert", "deny", "deny", "deny", "deny"),
    ("audit_log", "update", "deny", "deny", "deny", "deny"),
    ("audit_log", "delete", "deny", "deny", "deny", "deny"),
    ("workspaces", "insert", "deny", "deny", "deny", "deny"),
    ("workspaces", "update", "deny", "deny", "deny", "deny"),
    ("workspaces", "delete", "deny", "deny", "deny", "deny"),
    ("members", "insert", "deny", "deny", "deny", "deny"),
    ("members", "update", "deny", "deny", "deny", "deny"),
    ("members", "delete", "deny", "deny", "deny", "deny"),
]


@pytest.mark.parametrize(
    "table,action,identity,expected",
    [
        (table, action, identity, outcome)
        for table, action, *outcomes in WRITE_CASES
        for identity, outcome in zip(("analyst", "viewer", "non-member", "unset"), outcomes,
                                     strict=True)
    ],
)
def test_writes_follow_role_and_grants(engine, main_ws, table, action, identity, expected):
    with session(engine, IDENTITIES[identity]) as conn:
        if expected == "deny":
            with pytest.raises(DBAPIError) as err:
                _write(conn, main_ws, table, action)
            assert pgcode(err.value) == "42501"
        else:
            assert _write(conn, main_ws, table, action) == (1 if expected == "ok" else 0)


def test_the_user_setting_does_not_outlive_its_transaction(engine, main_ws):
    """set_config(..., true) is transaction-local, so a pooled connection
    never carries one request's user into the next request."""
    with engine.connect() as conn:
        with conn.begin():
            conn.execute(text("SET LOCAL ROLE ks_app"))
            conn.execute(text("SELECT set_config('app.user_id', :u, true)"), {"u": ANALYST})
            assert _count(conn, "exception_triage") == 1
        with conn.begin():
            conn.execute(text("SET LOCAL ROLE ks_app"))
            assert conn.execute(text("SELECT triage.current_user_id()")).scalar() is None
            assert _count(conn, "exception_triage") == 0


def _audit(conn: Connection) -> list[tuple]:
    return [tuple(r) for r in conn.execute(text(
        "SELECT action, actor_id, old_value, new_value, request_id FROM triage.audit_log "
        "ORDER BY audit_id"
    ))]


def test_each_write_records_one_audit_row_with_actor_and_request(engine, main_ws):
    d, store, rule = UNTRIAGED
    key = {"ws": main_ws, "d": d, "s": store, "r": rule}
    with session(engine, ANALYST, request_id="req-42", commit=True) as conn:
        _triage(conn, main_ws, UNTRIAGED)
        conn.execute(text(
            "UPDATE triage.exception_triage SET acknowledged_by = :a "
            "WHERE workspace_id = :ws AND flag_date = :d AND store_id = :s AND rule_id = :r"
        ), {**key, "a": ANALYST})
        conn.execute(text(
            "UPDATE triage.exception_triage SET status = 'resolved' "
            "WHERE workspace_id = :ws AND flag_date = :d AND store_id = :s AND rule_id = :r"
        ), key)
        _note(conn, main_ws, UNTRIAGED, "Fixed at the store")
    with session(engine, VIEWER) as conn:
        rows = _audit(conn)[2:]
    note_id = rows[3][3]["note_id"]
    assert rows == [
        ("created", ANALYST, None, {"status": "open", "acknowledged_by": None}, "req-42"),
        ("acknowledged", ANALYST, {"acknowledged_by": None}, {"acknowledged_by": ANALYST},
         "req-42"),
        ("status_changed", ANALYST, {"status": "open"}, {"status": "resolved"}, "req-42"),
        ("note_added", ANALYST, None, {"note_id": note_id}, "req-42"),
    ]


def test_a_request_id_that_is_not_a_plain_token_is_not_recorded(engine, main_ws):
    with session(engine, ANALYST, request_id="id with spaces; drop", commit=True) as conn:
        _triage(conn, main_ws, UNTRIAGED)
        assert _audit(conn)[-1][4] is None


def test_the_audit_log_cannot_be_changed_even_by_the_owner(engine, main_ws):
    with engine.connect() as conn:
        for statement in ("UPDATE triage.audit_log SET actor_id = 'someone'",
                          "DELETE FROM triage.audit_log"):
            with conn.begin(), pytest.raises(DBAPIError) as err:
                conn.execute(text(statement))
            assert pgcode(err.value) == "42501"
            assert "audit log cannot be changed" in str(err.value)


def test_notes_cannot_be_changed_even_by_the_owner(engine, main_ws):
    with engine.connect() as conn, conn.begin(), pytest.raises(DBAPIError) as err:
        conn.execute(text("UPDATE triage.exception_notes SET body = 'rewritten'"))
    assert pgcode(err.value) == "42501"


def test_the_trigger_sets_who_and_when_and_the_version(engine, main_ws):
    d, store, rule = TRIAGED
    key = {"ws": main_ws, "d": d, "s": store, "r": rule}
    where = "workspace_id = :ws AND flag_date = :d AND store_id = :s AND rule_id = :r"
    with session(engine, SECOND_ANALYST) as conn:
        changed = conn.execute(text(
            f"UPDATE triage.exception_triage SET status = 'investigating' "
            f"WHERE {where} AND version = 1 RETURNING version, updated_by"
        ), key).one()
        assert tuple(changed) == (2, SECOND_ANALYST)
        stale = conn.execute(text(
            f"UPDATE triage.exception_triage SET status = 'resolved' WHERE {where} AND version = 1"
        ), key)
        assert stale.rowcount == 0
        author = conn.execute(text("SELECT author_id FROM triage.exception_notes")).scalar_one()
        assert author == ANALYST


def test_an_update_that_changes_nothing_is_a_no_op(engine, main_ws):
    """The same status again, or a second acknowledgement, is skipped:
    the row keeps its version, writer and time and owes no audit row."""
    d, store, rule = TRIAGED
    key = {"ws": main_ws, "d": d, "s": store, "r": rule}
    where = "workspace_id = :ws AND flag_date = :d AND store_id = :s AND rule_id = :r"
    with session(engine, SECOND_ANALYST) as conn:
        before = conn.execute(text(
            f"SELECT status, version, updated_by, updated_at, acknowledged_by, acknowledged_at "
            f"FROM triage.exception_triage WHERE {where}"
        ), key).one()
        audit_before = _count(conn, "audit_log")
        same = conn.execute(text(
            f"UPDATE triage.exception_triage SET status = :st WHERE {where} AND version = :v"
        ), {**key, "st": before.status, "v": before.version})
        assert same.rowcount == 0
        assert conn.execute(text(
            f"SELECT status, version, updated_by, updated_at, acknowledged_by, acknowledged_at "
            f"FROM triage.exception_triage WHERE {where}"
        ), key).one() == before
        assert _count(conn, "audit_log") == audit_before
        conn.execute(text(
            f"UPDATE triage.exception_triage SET acknowledged_by = :me WHERE {where}"
        ), {**key, "me": SECOND_ANALYST})
        conn.execute(text(
            f"UPDATE triage.exception_triage SET acknowledged_by = :me WHERE {where}"
        ), {**key, "me": SECOND_ANALYST})
        after_ack = conn.execute(text(
            f"SELECT version, acknowledged_by FROM triage.exception_triage WHERE {where}"
        ), key).one()
        if before.acknowledged_by is None:
            # The first acknowledgement is a change; the second is not.
            assert tuple(after_ack) == (before.version + 1, SECOND_ANALYST)
            assert _count(conn, "audit_log") == audit_before + 1
        else:
            assert tuple(after_ack) == (before.version, before.acknowledged_by)
            assert _count(conn, "audit_log") == audit_before


def test_who_and_when_cannot_be_written_by_the_api_role(engine, main_ws):
    """ks_app holds column grants that leave out updated_by, version and
    author_id, so a caller cannot name someone else as the writer."""
    statements = [
        "UPDATE triage.exception_triage SET updated_by = 'user_viewer'",
        "UPDATE triage.exception_triage SET version = 1",
        "INSERT INTO triage.exception_notes (workspace_id, flag_date, store_id, rule_id, body, "
        "author_id) SELECT workspace_id, flag_date, store_id, rule_id, 'x', 'user_viewer' "
        "FROM triage.exception_triage",
    ]
    for statement in statements:
        with session(engine, ANALYST) as conn, pytest.raises(DBAPIError) as err:
            conn.execute(text(statement))
        assert pgcode(err.value) == "42501", statement


def test_an_acknowledgement_names_the_signed_in_user_and_the_first_one_stays(engine, main_ws):
    d, store, rule = TRIAGED
    key = {"ws": main_ws, "d": d, "s": store, "r": rule}
    where = "workspace_id = :ws AND flag_date = :d AND store_id = :s AND rule_id = :r"
    with session(engine, ANALYST) as conn, pytest.raises(DBAPIError) as err:
        conn.execute(text(f"UPDATE triage.exception_triage SET acknowledged_by = :o WHERE {where}"),
                     {**key, "o": VIEWER})
    assert pgcode(err.value) == "42501"
    with session(engine, ANALYST, commit=True) as conn:
        conn.execute(text(f"UPDATE triage.exception_triage SET acknowledged_by = :a WHERE {where}"),
                     {**key, "a": ANALYST})
    with session(engine, SECOND_ANALYST) as conn:
        conn.execute(text(f"UPDATE triage.exception_triage SET acknowledged_by = :a WHERE {where}"),
                     {**key, "a": SECOND_ANALYST})
        row = conn.execute(text(
            f"SELECT acknowledged_by, acknowledged_at IS NOT NULL FROM triage.exception_triage "
            f"WHERE {where}"
        ), key).one()
        assert tuple(row) == (ANALYST, True)


def test_a_triage_row_must_name_a_flag_the_mart_holds(engine, main_ws):
    with session(engine, ANALYST) as conn, pytest.raises(DBAPIError) as err:
        _triage(conn, main_ws, (DAY, 99, "sales_low"))
    assert pgcode(err.value) == "KS003"


def test_a_date_rebuild_keeps_triage_rows_and_lists_the_orphans(engine, main_ws):
    """dbt rebuilds a date by deleting and inserting its flags. Triage
    rows are kept; one whose flag did not come back is an orphan."""
    with session(engine, ANALYST, commit=True) as conn:
        _triage(conn, main_ws, UNTRIAGED)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM marts.exception_list WHERE date = :d"), {"d": DAY})
        _set_mart(conn, [TRIAGED, FLAGS[2]])
    with session(engine, VIEWER) as conn:
        assert _count(conn, "exception_triage") == 2
        orphans = conn.execute(text(
            "SELECT flag_date, store_id, rule_id FROM triage.orphaned_triage()"
        )).all()
        assert [tuple(r) for r in orphans] == [UNTRIAGED]
    with session(engine, OUTSIDER) as conn:
        assert conn.execute(text("SELECT count(*) FROM triage.orphaned_triage()")).scalar_one() == 0


def test_the_read_role_and_the_public_cannot_see_triage(engine, main_ws):
    """The owner's default read grants do not cover the triage schema."""
    with engine.connect() as conn, conn.begin():
        conn.execute(text("SET LOCAL ROLE ks_reader"))
        with pytest.raises(DBAPIError) as err:
            conn.execute(text("SELECT count(*) FROM triage.exception_triage"))
        assert pgcode(err.value) == "42501"


def test_the_api_role_bypasses_nothing_and_owns_nothing(engine, main_ws):
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT rolbypassrls OR rolsuper FROM pg_roles WHERE rolname = 'ks_app'"
        )).scalar_one() is False
        owned = conn.execute(text(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'triage' AND pg_get_userbyid(c.relowner) = 'ks_app'"
        )).scalar_one()
        assert owned == 0
        assert conn.execute(text(
            "SELECT pg_has_role('ks_app', 'ks_reader', 'USAGE')"
        )).scalar_one() is True


UNSAFE_APP_ROLE = {
    "bypassrls": ["ALTER ROLE ks_app BYPASSRLS"],
    "member_of_bypassrls_role": [
        "CREATE ROLE ks_test_bypass NOLOGIN BYPASSRLS",
        "GRANT ks_test_bypass TO ks_app",
    ],
    "owns_a_triage_table": [
        "CREATE TABLE triage.ks_test_owned (x INTEGER)",
        "ALTER TABLE triage.ks_test_owned OWNER TO ks_app",
    ],
    "member_of_a_triage_owner": [
        "CREATE ROLE ks_test_owner NOLOGIN",
        "CREATE TABLE triage.ks_test_owned (x INTEGER)",
        "ALTER TABLE triage.ks_test_owned OWNER TO ks_test_owner",
        "GRANT ks_test_owner TO ks_app",
    ],
}


@pytest.mark.parametrize("case", sorted(UNSAFE_APP_ROLE))
def test_granting_refuses_a_role_that_could_step_around_the_policies(engine, main_ws, case):
    """Role changes are transactional, so each case is rolled back."""
    with engine.connect() as conn:
        tx = conn.begin()
        try:
            if not conn.execute(text(
                "SELECT rolsuper FROM pg_roles WHERE rolname = current_user"
            )).scalar():
                pytest.skip("needs a superuser to make ks_app unsafe")
            for statement in UNSAFE_APP_ROLE[case]:
                conn.execute(text(statement))
            with pytest.raises(DBAPIError) as err:
                conn.execute(text("SELECT triage.grant_app_role()"))
            assert pgcode(err.value) == "KS005"
        finally:
            tx.rollback()


def test_granting_the_app_role_again_changes_nothing(engine, main_ws):
    with engine.begin() as conn:
        conn.execute(text("SELECT triage.grant_app_role()"))
    with session(engine, ANALYST) as conn:
        assert _count(conn, "exception_triage") == 1


def test_there_is_exactly_one_main_workspace(engine, main_ws):
    with engine.connect() as conn, conn.begin(), pytest.raises(DBAPIError) as err:
        conn.execute(text(
            "INSERT INTO triage.workspaces (kind, created_by) VALUES ('main', 'migration')"
        ))
    assert pgcode(err.value) == "23505"


# Demo sandboxes.

def _start_demo(conn: Connection, mode: str = "analyst") -> str:
    return str(conn.execute(text("SELECT triage.start_demo(:m)"), {"m": mode}).scalar_one())


def test_a_demo_is_a_seeded_analyst_sandbox_that_expires_in_a_day(engine, main_ws):
    with session(engine, "user_demo_one", commit=True) as conn:
        ws = _start_demo(conn)
        assert _start_demo(conn) == ws
        assert conn.execute(text("SELECT role FROM triage.members")).scalar_one() == "analyst"
        statuses = conn.execute(text(
            "SELECT status, acknowledged_by IS NOT NULL FROM triage.exception_triage "
            "ORDER BY flag_date DESC, store_id"
        )).all()
        assert sorted(tuple(s) for s in statuses) == sorted([
            ("investigating", True), ("resolved", True), ("not_an_issue", True),
        ])
        assert _count(conn, "exception_notes") == 2
        assert conn.execute(text(
            "SELECT count(DISTINCT actor_id) FROM triage.audit_log"
        )).scalar_one() == 1
        hours = conn.execute(text(
            "SELECT extract(epoch FROM expires_at - created_at) / 3600 FROM triage.workspaces"
        )).scalar_one()
        assert round(hours) == 24
    with session(engine, ANALYST) as conn:
        assert _count(conn, "exception_triage") == 1
        assert conn.execute(text(
            "SELECT count(*) FROM triage.exception_triage WHERE workspace_id = :ws"
        ), {"ws": ws}).scalar_one() == 0


@pytest.mark.parametrize("user,mode,code", [
    (ANALYST, "analyst", "KS004"),
    (None, "analyst", "42501"),
    ("user_demo_two", "viewer", "22023"),
])
def test_start_demo_refuses(engine, main_ws, user, mode, code):
    with session(engine, user) as conn, pytest.raises(DBAPIError) as err:
        _start_demo(conn, mode)
    assert pgcode(err.value) == code


def test_at_most_fifty_demos_are_live(engine, main_ws):
    for i in range(50):
        with session(engine, f"user_demo_{i}", commit=True) as conn:
            _start_demo(conn)
    with session(engine, None) as conn:
        assert conn.execute(text("SELECT triage.demo_seats_left()")).scalar_one() == 0
    with session(engine, "user_demo_50") as conn, pytest.raises(DBAPIError) as err:
        _start_demo(conn)
    assert pgcode(err.value) == "KS002"
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE triage.workspaces SET expires_at = now() - interval '1 minute' "
            "WHERE created_by = 'user_demo_0'"
        ))
    with session(engine, "user_demo_50") as conn:
        _start_demo(conn)


def test_seats_left_counts_live_demos_and_needs_no_user(engine, main_ws):
    with session(engine, None) as conn:
        assert conn.execute(text("SELECT triage.demo_seats_left()")).scalar_one() == 50
    with session(engine, "user_demo_seats", commit=True) as conn:
        _start_demo(conn)
    with session(engine, None) as conn:
        assert conn.execute(text("SELECT triage.demo_seats_left()")).scalar_one() == 49


def _demo_with_mart(engine: Engine, flags: int) -> str:
    with engine.begin() as conn:
        _set_mart(conn, [(DAY - timedelta(days=i // 26), i % 26 + 1, "sales_low")
                         for i in range(flags)])
    with session(engine, "user_demo_caps", commit=True) as conn:
        ws = _start_demo(conn)
    return ws


def test_a_demo_holds_at_most_300_triaged_flags(engine, main_ws):
    ws = _demo_with_mart(engine, 301)
    with session(engine, "user_demo_caps", commit=True) as conn:
        conn.execute(text(
            "INSERT INTO triage.exception_triage (workspace_id, flag_date, store_id, rule_id) "
            "SELECT :ws, e.date, e.store_id, e.rule_id FROM marts.exception_list e "
            "WHERE NOT EXISTS (SELECT 1 FROM triage.exception_triage t WHERE t.workspace_id = :ws "
            "AND t.flag_date = e.date AND t.store_id = e.store_id AND t.rule_id = e.rule_id) "
            "ORDER BY e.date, e.store_id LIMIT 295"
        ), {"ws": ws})
        assert _count(conn, "exception_triage") == 300
    with session(engine, "user_demo_caps") as conn, pytest.raises(DBAPIError) as err:
        conn.execute(text(
            "INSERT INTO triage.exception_triage (workspace_id, flag_date, store_id, rule_id) "
            "SELECT :ws, e.date, e.store_id, e.rule_id FROM marts.exception_list e "
            "WHERE NOT EXISTS (SELECT 1 FROM triage.exception_triage t WHERE t.workspace_id = :ws "
            "AND t.flag_date = e.date AND t.store_id = e.store_id AND t.rule_id = e.rule_id) "
            "LIMIT 1"
        ), {"ws": ws})
    assert pgcode(err.value) == "KS001"
    assert "300 triaged exceptions" in str(err.value)


def test_a_demo_holds_at_most_100_notes(engine, main_ws):
    ws = _demo_with_mart(engine, 5)
    with session(engine, "user_demo_caps", commit=True) as conn:
        flag = conn.execute(text(
            "SELECT flag_date, store_id, rule_id FROM triage.exception_triage LIMIT 1"
        )).one()
        for i in range(98):
            _note(conn, ws, tuple(flag), f"note {i}")
        assert _count(conn, "exception_notes") == 100
    with session(engine, "user_demo_caps") as conn, pytest.raises(DBAPIError) as err:
        _note(conn, ws, tuple(flag), "one too many")
    assert pgcode(err.value) == "KS001"


def test_a_demo_holds_at_most_500_audit_rows(engine, main_ws):
    _demo_with_mart(engine, 5)
    flip = ("UPDATE triage.exception_triage SET status = CASE status WHEN 'open' THEN "
            "'investigating' ELSE 'open' END WHERE status IN ('open', 'investigating') "
            "AND store_id = (SELECT min(store_id) FROM triage.exception_triage)")
    with session(engine, "user_demo_caps", commit=True) as conn:
        while _count(conn, "audit_log") < 500:
            conn.execute(text(flip))
    with session(engine, "user_demo_caps") as conn, pytest.raises(DBAPIError) as err:
        conn.execute(text(flip))
    assert pgcode(err.value) == "KS001"


def test_an_expired_demo_shows_nothing_and_takes_no_writes(engine, main_ws):
    with session(engine, "user_demo_late", commit=True) as conn:
        ws = _start_demo(conn)
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE triage.workspaces SET expires_at = now() - interval '1 minute' "
            "WHERE workspace_id = :ws"
        ), {"ws": ws})
    with session(engine, "user_demo_late") as conn:
        assert _count(conn, "exception_triage") == 0
        update = conn.execute(text("UPDATE triage.exception_triage SET status = 'open'"))
        assert update.rowcount == 0


def test_purge_removes_only_expired_demos_and_returns_their_users(engine, main_ws):
    with session(engine, "user_demo_old", commit=True) as conn:
        old = _start_demo(conn)
    with session(engine, "user_demo_new", commit=True) as conn:
        _start_demo(conn)
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE triage.workspaces SET expires_at = now() - interval '1 minute' "
            "WHERE workspace_id = :ws"
        ), {"ws": old})
        removed = conn.execute(text("SELECT * FROM triage.purge_expired_demos()")).scalars().all()
        assert removed == ["user_demo_old"]
        left = conn.execute(text(
            "SELECT kind, created_by FROM triage.workspaces ORDER BY kind"
        )).all()
        assert [tuple(r) for r in left] == [("demo", "user_demo_new"), ("main", "migration")]
        for table in ("members", "exception_triage", "exception_notes", "audit_log"):
            assert conn.execute(text(
                f"SELECT count(*) FROM triage.{table} WHERE workspace_id = :ws"
            ), {"ws": old}).scalar_one() == 0, table
        again = conn.execute(text("SELECT count(*) FROM triage.purge_expired_demos()"))
        assert again.scalar_one() == 0


def test_purge_waits_for_a_demo_being_started(engine, main_ws):
    """The purge takes start_demo's lock: while a start is in flight the
    purge cannot run, so it never returns a user who is restarting."""
    with session(engine, "user_demo_racing") as starting:
        _start_demo(starting)
        with engine.connect() as purging, purging.begin():
            purging.execute(text("SET LOCAL lock_timeout = '200ms'"))
            with pytest.raises(DBAPIError) as err:
                purging.execute(text("SELECT * FROM triage.purge_expired_demos()"))
            assert pgcode(err.value) == "55P03"


def test_the_api_role_cannot_purge_or_grant(engine, main_ws):
    for statement in ("SELECT triage.purge_expired_demos()", "SELECT triage.grant_app_role()"):
        with session(engine, ANALYST) as conn, pytest.raises(DBAPIError) as err:
            conn.execute(text(statement))
        assert pgcode(err.value) == "42501", statement


def test_the_triage_schema_comes_and_goes_with_its_revision(engine, main_ws):
    url = engine.url.render_as_string(hide_password=False)
    try:
        downgrade_database(url, "0007")
        with engine.connect() as conn:
            assert conn.execute(text("SELECT to_regnamespace('triage')")).scalar() is None
            assert conn.execute(text("SELECT to_regclass('ops.dbt_builds')")).scalar() is not None
    finally:
        upgrade_database(url)
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT count(*) FROM triage.workspaces WHERE kind = 'main'"
        )).scalar_one() == 1
