"""CLI-layer tests for src.sim_cli.

Exercises the runnable entry point against the on-disk fixtures:
happy-path parquet write, idempotent repeat runs (byte-identical),
and non-zero exit codes on corrupt and partial inputs.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd
import pytest

from src import sim_cli
from src.schemas import DIM_STORES_FULL_COLUMNS, STORE_DAILY_METRICS_COLUMNS


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_cli_writes_parquet_on_happy_path(tmp_path, sim_happy_root):
    exit_code = sim_cli.main(
        [
            "--input-root",
            str(sim_happy_root),
            "--output-dir",
            str(tmp_path),
        ]
    )
    assert exit_code == 0
    assert (tmp_path / sim_cli.OUTPUT_FILENAME).is_file()


def test_cli_parquet_has_target_schema_and_values(tmp_path, sim_happy_root):
    """The written parquet must carry the target schema *and* the correct
    transformed values for a known store-day, not just the right shape.

    Store 1 on 2024-06-15 in the happy fixture's store_summary.csv has
    net_sales_total 87400.00, transactions_total 2300, labor_cost_pct
    0.1050; avg_basket_size is the derived quotient.
    """
    sim_cli.main(
        [
            "--input-root",
            str(sim_happy_root),
            "--output-dir",
            str(tmp_path),
        ]
    )
    df = pd.read_parquet(tmp_path / sim_cli.OUTPUT_FILENAME)
    assert tuple(df.columns) == STORE_DAILY_METRICS_COLUMNS
    assert len(df) == 24

    store_1 = df[(df["store_id"] == 1) & (df["date"].astype(str) == "2024-06-15")]
    assert len(store_1) == 1
    row = store_1.iloc[0]
    assert row["total_sales"] == pytest.approx(87400.00)
    assert row["transaction_count"] == 2300
    assert row["avg_basket_size"] == pytest.approx(87400.00 / 2300)
    assert row["labor_cost_pct"] == pytest.approx(0.1050)


def test_cli_repeat_runs_are_byte_identical(tmp_path, sim_happy_root):
    """Full-rebuild semantics: identical input gives identical parquet bytes."""
    first = tmp_path / "run_1"
    second = tmp_path / "run_2"

    assert (
        sim_cli.main(
            ["--input-root", str(sim_happy_root), "--output-dir", str(first)]
        )
        == 0
    )
    assert (
        sim_cli.main(
            ["--input-root", str(sim_happy_root), "--output-dir", str(second)]
        )
        == 0
    )

    assert _sha256(first / sim_cli.OUTPUT_FILENAME) == _sha256(
        second / sim_cli.OUTPUT_FILENAME
    )


def test_cli_exits_nonzero_on_corrupt_input(tmp_path, sim_corrupt_root):
    exit_code = sim_cli.main(
        [
            "--input-root",
            str(sim_corrupt_root),
            "--output-dir",
            str(tmp_path),
        ]
    )
    assert exit_code == 1


def test_cli_exits_nonzero_on_partial_input(tmp_path, sim_partial_root):
    exit_code = sim_cli.main(
        [
            "--input-root",
            str(sim_partial_root),
            "--output-dir",
            str(tmp_path),
        ]
    )
    assert exit_code == 1


def test_cli_overwrites_existing_output(tmp_path, sim_happy_root):
    """A second run in the same directory replaces, not appends to, the file."""
    sim_cli.main(
        ["--input-root", str(sim_happy_root), "--output-dir", str(tmp_path)]
    )
    first_hash = _sha256(tmp_path / sim_cli.OUTPUT_FILENAME)

    sim_cli.main(
        ["--input-root", str(sim_happy_root), "--output-dir", str(tmp_path)]
    )
    second_hash = _sha256(tmp_path / sim_cli.OUTPUT_FILENAME)

    assert first_hash == second_hash


class TestDimStoresArtifact:
    """sim_cli writes dim_stores.parquet alongside the other canonical
    artifacts. Always written; no opt-out flag."""

    def test_main_writes_dim_stores_parquet(self, tmp_path, sim_happy_root):
        exit_code = sim_cli.main(
            [
                "--input-root",
                str(sim_happy_root),
                "--output-dir",
                str(tmp_path),
            ]
        )
        assert exit_code == 0
        assert (tmp_path / sim_cli.DIM_STORES_OUTPUT_FILENAME).is_file()

    def test_dim_stores_parquet_has_full_schema(self, tmp_path, sim_happy_root):
        sim_cli.main(
            [
                "--input-root",
                str(sim_happy_root),
                "--output-dir",
                str(tmp_path),
            ]
        )
        df = pd.read_parquet(tmp_path / sim_cli.DIM_STORES_OUTPUT_FILENAME)
        assert tuple(df.columns) == DIM_STORES_FULL_COLUMNS
        assert len(df) == 8

    def test_dim_stores_parquet_sorted_by_store_id(self, tmp_path, sim_happy_root):
        """Rows are deterministically sorted by store_id for byte-identical output."""
        sim_cli.main(
            [
                "--input-root",
                str(sim_happy_root),
                "--output-dir",
                str(tmp_path),
            ]
        )
        df = pd.read_parquet(tmp_path / sim_cli.DIM_STORES_OUTPUT_FILENAME)
        store_ids = df["store_id"].tolist()
        assert store_ids == sorted(store_ids)

    def test_dim_stores_parquet_byte_identical_repeat_runs(
        self, tmp_path, sim_happy_root
    ):
        """Two consecutive runs against identical input produce identical bytes."""
        first = tmp_path / "run_1"
        second = tmp_path / "run_2"
        for out in (first, second):
            assert (
                sim_cli.main(
                    [
                        "--input-root",
                        str(sim_happy_root),
                        "--output-dir",
                        str(out),
                    ]
                )
                == 0
            )
        assert _sha256(first / sim_cli.DIM_STORES_OUTPUT_FILENAME) == _sha256(
            second / sim_cli.DIM_STORES_OUTPUT_FILENAME
        )

    def test_dim_stores_parquet_written_with_no_departments_flag(
        self, tmp_path, sim_happy_root
    ):
        """--no-departments skips department_daily_metrics.parquet but still
        writes dim_stores.parquet; the artifact is unrelated to the
        department grain and is always produced."""
        exit_code = sim_cli.main(
            [
                "--input-root",
                str(sim_happy_root),
                "--output-dir",
                str(tmp_path),
                "--no-departments",
            ]
        )
        assert exit_code == 0
        assert (tmp_path / sim_cli.DIM_STORES_OUTPUT_FILENAME).is_file()
        assert not (tmp_path / sim_cli.DEPARTMENT_OUTPUT_FILENAME).is_file()


def test_dim_stores_missing_an_output_column_fails_with_exit_1(
    tmp_path, sim_happy_root, capsys,
):
    """A dim_stores.csv without base_daily_revenue cannot produce the
    canonical dim_stores.parquet; the run must stop with a schema error
    naming the column rather than a raw KeyError traceback."""
    import shutil

    root = tmp_path / "sim_output"
    shutil.copytree(sim_happy_root, root)
    dim_path = root / "dimensions" / "dim_stores.csv"
    df = pd.read_csv(dim_path).drop(columns=["base_daily_revenue"])
    df.to_csv(dim_path, index=False)

    out = tmp_path / "out"
    assert sim_cli.main(["--input-root", str(root), "--output-dir", str(out)]) == 1
    logged = capsys.readouterr().out
    assert "SchemaValidationError" in logged
    assert "base_daily_revenue" in logged
    assert not out.exists()
