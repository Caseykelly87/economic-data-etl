"""Write files so a reader never sees a half-written one.

Each helper writes to a temporary file in the destination's own
directory, then moves it over the destination with :func:`os.replace`,
which is atomic on the same filesystem on both POSIX and Windows. If
the write fails, the temporary file is removed and the destination is
left exactly as it was.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pandas as pd


def _temp_path_beside(path: Path) -> Path:
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(fd)
    return Path(tmp)


def write_parquet_atomic(df: pd.DataFrame, path: Path) -> Path:
    """Write ``df`` to ``path`` as parquet (pyarrow, no index), atomically."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _temp_path_beside(path)
    try:
        df.to_parquet(tmp, engine="pyarrow", index=False)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return path


def write_text_atomic(text: str, path: Path) -> Path:
    """Write ``text`` to ``path`` as UTF-8, atomically."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _temp_path_beside(path)
    try:
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return path
