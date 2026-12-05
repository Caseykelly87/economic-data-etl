"""The guard and the per-worker database naming for the Postgres tests,
without a database."""

from __future__ import annotations

import pytest

from tests.postgres_support import is_test_database_name, worker_database_name


@pytest.mark.parametrize("base", ["etl_test", "test_etl", "economic_data_test"])
def test_each_parallel_worker_gets_its_own_throwaway_database(base):
    """Parallel workers must not drop each other's schemas, and every
    name they get must still pass the throwaway-name guard."""
    names = {worker_database_name(base, f"gw{i}") for i in range(4)}
    assert len(names) == 4
    assert base not in names
    assert all(is_test_database_name(name) for name in names)


def test_a_serial_run_uses_the_named_database_itself():
    assert worker_database_name("etl_test", None) == "etl_test"
