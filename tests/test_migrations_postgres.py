"""The Alembic migrations create exactly the database contract.

The API and the platform check read these tables, so the column names,
types, order and nullability are pinned here against
``information_schema``, not against the migration code.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

from src.db import create_db_engine
from src.migrate import downgrade_database, upgrade_database
from tests.postgres_support import reset_database, url_or_skip

pytestmark = pytest.mark.postgres

D, INT, B, F, T = "date", "integer", "bigint", "double precision", "text"

CONTRACT: dict[str, list[tuple[str, str, bool]]] = {
    "grocery.store_daily_metrics": [
        ("date", D, False), ("store_id", INT, False), ("total_sales", F, False),
        ("transaction_count", INT, False), ("avg_basket_size", F, True),
        ("labor_cost_pct", F, True), ("load_id", B, False), ("line_no", INT, False),
    ],
    "grocery.department_daily_metrics": [
        ("date", D, False), ("store_id", INT, False), ("department_id", INT, False),
        ("net_sales", F, False), ("transactions", INT, False), ("units_sold", INT, False),
        ("gross_margin_pct", F, False), ("load_id", B, False), ("line_no", INT, False),
    ],
    "grocery.anomaly_flags": [
        ("date", D, False), ("store_id", INT, False), ("rule_id", T, False),
        ("actual_value", F, False), ("expected_low", F, False),
        ("expected_high", F, False), ("distance_from_band", F, False),
        ("severity_score", F, False), ("severity_level", T, False),
        ("load_id", B, False), ("line_no", INT, False),
    ],
    "grocery.dim_stores": [
        ("store_id", INT, False), ("store_name", T, True), ("street", T, True),
        ("city", T, True), ("zip", T, True), ("county_fips", T, True),
        ("trade_area_profile", T, True), ("sqft", INT, True), ("open_date", D, True),
        ("base_daily_revenue", F, True), ("subdivision", T, True), ("close_date", D, True),
        ("region", T, True),
    ],
    "grocery.promotions": [
        ("department_id", INT, False), ("start_date", D, False), ("end_date", D, False),
        ("load_id", B, False),
    ],
    "ops.pipeline_runs": [
        ("run_id", B, False), ("started_at", "timestamp with time zone", False),
        ("finished_at", "timestamp with time zone", True), ("status", T, False),
        ("business_date_from", D, True), ("business_date_to", D, True),
        ("rows_store", INT, True), ("rows_department", INT, True), ("rows_flags", INT, True),
        ("macro_status", T, True), ("detail", T, True), ("trigger", T, True),
        ("chain_id", T, True),
    ],
    "ops.dbt_builds": [
        ("build_id", B, False), ("invocation_id", "uuid", False), ("load_id", B, True),
        ("started_at", "timestamp with time zone", False),
        ("finished_at", "timestamp with time zone", False), ("status", T, False),
        ("tests_pass", INT, False), ("tests_warn", INT, False), ("tests_fail", INT, False),
        ("tests_error", INT, False), ("tests_skipped", INT, False), ("models_ok", INT, False),
        ("models_error", INT, False), ("models_skipped", INT, False), ("dbt_version", T, False),
        ("recorded_at", "timestamp with time zone", False),
    ],
    "ops.dbt_test_results": [
        ("build_id", B, False), ("test_id", T, False), ("test_name", T, False),
        ("model", T, True), ("status", T, False), ("failures", INT, True), ("seconds", F, False),
    ],
    "triage.workspaces": [
        ("workspace_id", "uuid", False), ("kind", T, False), ("created_by", T, False),
        ("created_at", "timestamp with time zone", False),
        ("expires_at", "timestamp with time zone", True),
    ],
    "triage.members": [
        ("workspace_id", "uuid", False), ("user_id", T, False), ("role", T, False),
        ("added_at", "timestamp with time zone", False),
    ],
    "triage.exception_triage": [
        ("workspace_id", "uuid", False), ("flag_date", D, False), ("store_id", INT, False),
        ("rule_id", T, False), ("status", T, False), ("acknowledged_by", T, True),
        ("acknowledged_at", "timestamp with time zone", True), ("updated_by", T, False),
        ("updated_at", "timestamp with time zone", False), ("version", INT, False),
    ],
    "triage.exception_notes": [
        ("note_id", B, False), ("workspace_id", "uuid", False), ("flag_date", D, False),
        ("store_id", INT, False), ("rule_id", T, False), ("author_id", T, False),
        ("body", T, False), ("created_at", "timestamp with time zone", False),
    ],
    "triage.audit_log": [
        ("audit_id", B, False), ("workspace_id", "uuid", False),
        ("occurred_at", "timestamp with time zone", False), ("actor_id", T, False),
        ("action", T, False), ("flag_date", D, False), ("store_id", INT, False),
        ("rule_id", T, False), ("old_value", "jsonb", True), ("new_value", "jsonb", True),
        ("request_id", T, True),
    ],
    "raw.fact_economic_observations": [
        ("series_id", T, False), ("series_name", T, False), ("date", T, False),
        ("value", F, True), ("source", T, False),
    ],
    "raw.dim_series": [
        ("series_id", T, False), ("series_name", T, False), ("source", T, False),
        ("frequency", T, True),
    ],
    "staging.stg_economic_observations": [
        ("series_id", T, False), ("series_name", T, False),
        ("observation_date", D, False), ("value", F, True), ("source", T, False),
    ],
    "public_analytics.mart_economic_summary": [
        ("series_id", T, False), ("series_name", T, False), ("source", T, True),
        ("latest_date", D, True), ("latest_value", F, True),
    ],
}
for _mart in ("mart_inflation", "mart_labor_market", "mart_gdp"):
    CONTRACT[f"public_analytics.{_mart}"] = [
        ("series_id", T, False), ("observation_date", D, False),
        ("series_name", T, False), ("value", F, True), ("source", T, True),
    ]


@pytest.fixture
def engine():
    url = url_or_skip()
    eng = create_db_engine(url)
    reset_database(eng)
    yield eng
    reset_database(eng)
    eng.dispose()


def _columns(conn, qualified: str) -> list[tuple[str, str, bool]]:
    schema, table = qualified.split(".")
    rows = conn.execute(text(
        "SELECT column_name, data_type, is_nullable = 'YES' "
        "FROM information_schema.columns "
        "WHERE table_schema = :s AND table_name = :t ORDER BY ordinal_position"
    ), {"s": schema, "t": table}).fetchall()
    return [(r[0], r[1], bool(r[2])) for r in rows]


def _indexes(conn, qualified: str) -> set[str]:
    schema, table = qualified.split(".")
    rows = conn.execute(text(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = :s AND tablename = :t"
    ), {"s": schema, "t": table}).fetchall()
    return {r[0].split(" USING btree ")[1] for r in rows}


def test_upgrade_creates_every_contract_table_exactly(engine):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with engine.connect() as conn:
        for qualified, expected in CONTRACT.items():
            assert _columns(conn, qualified) == expected, qualified


def _unique_indexes(conn, qualified: str) -> set[str]:
    schema, table = qualified.split(".")
    rows = conn.execute(text(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = :s AND tablename = :t "
        "AND indexdef LIKE 'CREATE UNIQUE INDEX%'"
    ), {"s": schema, "t": table}).fetchall()
    return {r[0].split(" USING btree ")[1] for r in rows}


# The unique keys revision 0009 adds. Department rows have no natural
# key: the sim's exact duplicates land as they are.
UNIQUE_KEYS = {
    "grocery.store_daily_metrics": {"(date, store_id)", "(date, line_no)"},
    "grocery.department_daily_metrics": {"(date, line_no)"},
    "grocery.anomaly_flags": {"(date, store_id, rule_id)", "(date, line_no)"},
}


def test_daily_tables_are_indexed_on_date_and_store_date(engine):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with engine.connect() as conn:
        for table in ("store_daily_metrics", "anomaly_flags"):
            qualified = f"grocery.{table}"
            assert _indexes(conn, qualified) == {
                "(date)", "(store_id, date)", *UNIQUE_KEYS[qualified],
            }, table
        assert _indexes(conn, "grocery.department_daily_metrics") == {
            "(date)", "(store_id, date)", "(department_id, date)", "(date, line_no)",
        }
        assert _indexes(conn, "grocery.dim_stores") == {"(store_id)"}


def test_unique_keys_are_exactly_the_contract_keys(engine):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with engine.connect() as conn:
        for qualified, keys in UNIQUE_KEYS.items():
            assert _unique_indexes(conn, qualified) == keys, qualified
        assert _unique_indexes(conn, "grocery.promotions") == set()


def test_unique_keys_come_and_go_with_their_revision(engine):
    """Rolling back revision 0009 removes the five unique indexes and
    nothing else; upgrading again restores them."""
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    downgrade_database(url, "0008")
    with engine.connect() as conn:
        for qualified in UNIQUE_KEYS:
            assert _unique_indexes(conn, qualified) == set(), qualified
        assert _indexes(conn, "grocery.department_daily_metrics") == {
            "(date)", "(store_id, date)", "(department_id, date)",
        }
    upgrade_database(url)
    with engine.connect() as conn:
        for qualified, keys in UNIQUE_KEYS.items():
            assert _unique_indexes(conn, qualified) == keys, qualified


def _run_id(conn) -> int:
    return int(conn.execute(text(
        "INSERT INTO ops.pipeline_runs (started_at, status) "
        "VALUES (now(), 'running') RETURNING run_id"
    )).scalar_one())


STORE_ROW = (
    "INSERT INTO grocery.store_daily_metrics VALUES "
    "('2024-01-01', :store, 100.0, 10, 10.0, 0.1, :run, :line)"
)
FLAG_ROW = (
    "INSERT INTO grocery.anomaly_flags VALUES "
    "('2024-01-01', :store, :rule, 1.0, 2.0, 3.0, 1.0, 1.0, 'info', :run, :line)"
)


@pytest.mark.parametrize(
    ("statement", "first", "second", "key"),
    [
        (STORE_ROW, {"store": 1, "line": 0}, {"store": 1, "line": 1},
         "store_daily_metrics_date_store_key"),
        (STORE_ROW, {"store": 1, "line": 0}, {"store": 2, "line": 0},
         "store_daily_metrics_date_line_key"),
        (FLAG_ROW, {"store": 1, "rule": "revenue_band", "line": 0},
         {"store": 1, "rule": "revenue_band", "line": 1}, "anomaly_flags_date_store_rule_key"),
        (FLAG_ROW, {"store": 1, "rule": "revenue_band", "line": 0},
         {"store": 2, "rule": "yoy_comp", "line": 0}, "anomaly_flags_date_line_key"),
    ],
)
def test_a_second_row_with_the_same_key_is_refused(engine, statement, first, second, key):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with pytest.raises(Exception, match=key):
        with engine.begin() as conn:
            run = _run_id(conn)
            conn.execute(text(statement), {**first, "run": run})
            conn.execute(text(statement), {**second, "run": run})


def test_a_date_written_twice_is_refused_in_the_department_table(engine):
    """Department rows have no natural key, but a second copy of a whole
    date repeats its line numbers."""
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with pytest.raises(Exception, match="department_daily_metrics_date_line_key"):
        with engine.begin() as conn:
            run = _run_id(conn)
            for _copy in range(2):
                conn.execute(text(
                    "INSERT INTO grocery.department_daily_metrics VALUES "
                    "('2024-01-01', 1, 3, 10.5, 2, 4, 0.3, :run, 0)"
                ), {"run": run})


def test_upgrade_refuses_existing_duplicates_and_rolls_back(engine):
    """Revision 0009 deletes nothing: with a duplicate store-day in place
    the upgrade fails on that key and the database stays at 0008."""
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url, "0008")
    with engine.begin() as conn:
        run = _run_id(conn)
        for line in (0, 1):
            conn.execute(text(STORE_ROW), {"store": 1, "line": line, "run": run})
    with pytest.raises(Exception, match="store_daily_metrics_date_store_key"):
        upgrade_database(url)
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT version_num FROM alembic_version"
        )).scalar_one() == "0008"
        for qualified in UNIQUE_KEYS:
            assert _unique_indexes(conn, qualified) == set(), qualified
        assert conn.execute(text(
            "SELECT count(*) FROM grocery.store_daily_metrics"
        )).scalar_one() == 2


def test_department_date_index_comes_and_goes_with_its_revision(engine):
    """The department drilldown filters one department over every date;
    the (department_id, date) index serves it. Rolling back one revision
    removes only that index."""
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    downgrade_database(url, "0002")
    with engine.connect() as conn:
        assert _indexes(conn, "grocery.department_daily_metrics") == {
            "(date)", "(store_id, date)",
        }
    upgrade_database(url)
    with engine.connect() as conn:
        assert "(department_id, date)" in _indexes(conn, "grocery.department_daily_metrics")


def test_trigger_column_comes_and_goes_with_its_revision(engine):
    """Rolling back one revision removes only the trigger column; rows
    written before it keep everything else."""
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO ops.pipeline_runs (started_at, status, trigger) "
            "VALUES (now(), 'succeeded', 'schedule')"
        ))
    downgrade_database(url, "0003")
    with engine.connect() as conn:
        assert [c[0] for c in _columns(conn, "ops.pipeline_runs")][-1] == "detail"
        assert conn.execute(text("SELECT count(*) FROM ops.pipeline_runs")).scalar_one() == 1
    upgrade_database(url)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT trigger FROM ops.pipeline_runs")).scalar_one() is None


def test_chain_columns_come_and_go_with_their_revision(engine):
    """Revision 0005 gives stores a street without a house number, a
    subdivision, a close date and a region, and runs the chain they
    loaded. A store's street is cleared on the way up (the old column held
    house numbers; the next load fills it). Rolling back keeps every row."""
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    downgrade_database(url, "0004")
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO grocery.dim_stores (store_id, store_name, address, open_date) "
            "VALUES (1, 'Kirkwood', '100 Example St', '2009-04-15')"
        ))
        conn.execute(text(
            "INSERT INTO ops.pipeline_runs (started_at, status) VALUES (now(), 'succeeded')"
        ))
    upgrade_database(url)
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT store_name, street, subdivision, close_date, region FROM grocery.dim_stores"
        )).one()
        assert tuple(row) == ("Kirkwood", None, None, None, None)
        assert conn.execute(text("SELECT chain_id FROM ops.pipeline_runs")).scalar_one() is None
    downgrade_database(url, "0004")
    with engine.connect() as conn:
        assert [c[0] for c in _columns(conn, "grocery.dim_stores")][2] == "address"
        assert "region" not in [c[0] for c in _columns(conn, "grocery.dim_stores")]
        assert [c[0] for c in _columns(conn, "ops.pipeline_runs")][-1] == "trigger"
        assert conn.execute(text("SELECT count(*) FROM grocery.dim_stores")).scalar_one() == 1
    upgrade_database(url)


def test_dbt_result_tables_come_and_go_with_their_revision(engine):
    """Rolling back one revision drops only the two dbt tables; the run
    log they point at stays."""
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    downgrade_database(url, "0006")
    with engine.connect() as conn:
        assert _columns(conn, "ops.dbt_builds") == []
        assert _columns(conn, "ops.dbt_test_results") == []
        assert _columns(conn, "ops.pipeline_runs") == CONTRACT["ops.pipeline_runs"]
    upgrade_database(url)
    with engine.connect() as conn:
        assert _columns(conn, "ops.dbt_builds") == CONTRACT["ops.dbt_builds"]


def test_a_store_cannot_close_before_it_opens(engine):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with pytest.raises(Exception, match="dim_stores_close_after_open"):
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO grocery.dim_stores (store_id, open_date, close_date) "
                "VALUES (1, '2024-04-22', '2024-04-22')"
            ))


@pytest.mark.parametrize("value", ["", "Knot Shore", "-knot", "x" * 65])
def test_chain_ids_are_the_simulators_tokens(engine, value):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with pytest.raises(Exception, match="pipeline_runs_chain_id_check"):
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO ops.pipeline_runs (started_at, status, chain_id) "
                "VALUES (now(), 'running', :c)"
            ), {"c": value})


@pytest.mark.parametrize("value", ["", "Schedule", "cloud scheduler", "x" * 33, "a;drop"])
def test_trigger_values_are_short_safe_tokens(engine, value):
    """The database refuses a trigger the CLI would refuse, so a writer
    that skips the CLI cannot store something the run history cannot show."""
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with pytest.raises(Exception, match="pipeline_runs_trigger_check"):
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO ops.pipeline_runs (started_at, status, trigger) "
                "VALUES (now(), 'running', :t)"
            ), {"t": value})


def test_landing_tables_accept_exact_duplicate_rows(engine):
    """The sim injects exact duplicate department rows on purpose, so the
    landing table must hold both copies."""
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with engine.begin() as conn:
        run_id = conn.execute(text(
            "INSERT INTO ops.pipeline_runs (started_at, status) "
            "VALUES (now(), 'running') RETURNING run_id"
        )).scalar_one()
        row = {"run": run_id}
        for line_no in (0, 1):
            conn.execute(text(
                "INSERT INTO grocery.department_daily_metrics VALUES "
                "('2024-01-01', 1, 3, 10.5, 2, 4, 0.3, :run, :line)"
            ), {**row, "line": line_no})
        count = conn.execute(text(
            "SELECT count(*) FROM grocery.department_daily_metrics"
        )).scalar_one()
    assert count == 2


def test_run_status_values_are_constrained(engine):
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with pytest.raises(Exception, match="pipeline_runs_status_check"):
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO ops.pipeline_runs (started_at, status) VALUES (now(), 'done')"
            ))
    with pytest.raises(Exception, match="pipeline_runs_macro_status_check"):
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO ops.pipeline_runs (started_at, status, macro_status) "
                "VALUES (now(), 'running', 'maybe')"
            ))


def test_upgrade_adopts_macro_tables_the_pipeline_already_created(engine):
    """A database the macro pipeline has run against keeps its rows."""
    from src.load import ensure_tables_exist
    from src.marts import build_marts

    ensure_tables_exist(engine)
    build_marts(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw.fact_economic_observations VALUES "
            "('UNRATE', 'UNRATE', '2024-01-01', 3.7, 'FRED')"
        ))
    upgrade_database(engine.url.render_as_string(hide_password=False))
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT count(*) FROM raw.fact_economic_observations"
        )).scalar_one() == 1


def test_upgrade_twice_is_a_no_op_and_downgrade_removes_the_grocery_schemas(engine):
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    upgrade_database(url)
    downgrade_database(url, "base")
    with engine.connect() as conn:
        schemas = {r[0] for r in conn.execute(text(
            "SELECT schema_name FROM information_schema.schemata"
        ))}
    assert not {"grocery", "ops"} & schemas


def test_downgrade_leaves_the_macro_warehouse_and_its_rows_alone(engine):
    """Revision 0001 adopts macro tables that may predate it, with rows
    and with objects it never created, so rolling it back must not drop
    them."""
    from src.load import ensure_tables_exist

    ensure_tables_exist(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw.fact_economic_observations VALUES "
            "('UNRATE', 'UNRATE', '2024-01-01', 3.7, 'FRED')"
        ))
        conn.execute(text("CREATE VIEW staging.someone_elses_view AS SELECT 1 AS x"))
    url = engine.url.render_as_string(hide_password=False)
    upgrade_database(url)
    downgrade_database(url, "base")
    with engine.connect() as conn:
        assert conn.execute(text(
            "SELECT count(*) FROM raw.fact_economic_observations"
        )).scalar_one() == 1
        assert conn.execute(text("SELECT x FROM staging.someone_elses_view")).scalar_one() == 1
