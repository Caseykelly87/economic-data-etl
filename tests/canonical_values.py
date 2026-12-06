"""Compare canonical frames by value, not by file bytes.

Parquet bytes carry library versions and row order; what the canonical
files promise is their values. A frame's digest is the SHA-256 of its
rows sorted on every column, each value written exactly (``float.hex``
for floats), so two frames with the same multiset of rows give the same
digest whatever their order, and any change to any bit of any value
gives another.
"""

from __future__ import annotations

import hashlib
import math
from datetime import date

import pandas as pd


def _cell(value: object) -> str:
    if isinstance(value, float):
        return "nan" if math.isnan(value) else float.hex(value)
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def value_digest(frame: pd.DataFrame) -> str:
    """SHA-256 of the frame's rows, sorted, every value written exactly."""
    rows = sorted(
        "|".join(_cell(v) for v in row)
        for row in frame.astype(object).itertuples(index=False, name=None)
    )
    digest = hashlib.sha256()
    digest.update("|".join(frame.columns).encode())
    for row in rows:
        digest.update(b"\n" + row.encode())
    return digest.hexdigest()
