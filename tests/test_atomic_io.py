"""src.atomic_io: a failed write must leave the destination as it was."""

from __future__ import annotations

import pandas as pd
import pytest

from src.atomic_io import write_parquet_atomic, write_text_atomic


def test_failed_write_keeps_the_old_file_and_leaves_no_temp_file(tmp_path, monkeypatch):
    target = tmp_path / "flags.parquet"
    write_parquet_atomic(pd.DataFrame({"a": [1]}), target)
    before = target.read_bytes()

    def broken_to_parquet(self, path, **kwargs):
        with open(path, "wb") as f:
            f.write(b"partial")
        raise OSError("disk full")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", broken_to_parquet)
    with pytest.raises(OSError):
        write_parquet_atomic(pd.DataFrame({"a": [2]}), target)

    assert target.read_bytes() == before
    assert [p.name for p in tmp_path.iterdir()] == ["flags.parquet"]


def test_write_replaces_the_destination(tmp_path):
    target = tmp_path / "flags.parquet"
    write_parquet_atomic(pd.DataFrame({"a": [1]}), target)
    write_parquet_atomic(pd.DataFrame({"a": [2]}), target)
    assert pd.read_parquet(target)["a"].tolist() == [2]
    assert [p.name for p in tmp_path.iterdir()] == ["flags.parquet"]


def test_failed_text_write_keeps_the_old_file_and_leaves_no_temp_file(tmp_path, monkeypatch):
    target = tmp_path / "FRED_TEST_metadata.json"
    write_text_atomic('{"last_hash": "abc123"}', target)

    def broken_replace(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr("src.atomic_io.os.replace", broken_replace)
    with pytest.raises(OSError):
        write_text_atomic('{"last_hash": "def456"}', target)

    assert target.read_text(encoding="utf-8") == '{"last_hash": "abc123"}'
    assert [p.name for p in tmp_path.iterdir()] == ["FRED_TEST_metadata.json"]


def test_text_write_replaces_the_destination(tmp_path):
    target = tmp_path / "FRED_TEST_metadata.json"
    write_text_atomic("one", target)
    write_text_atomic("two", target)
    assert target.read_text(encoding="utf-8") == "two"
    assert [p.name for p in tmp_path.iterdir()] == ["FRED_TEST_metadata.json"]
