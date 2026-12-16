"""Canonical encodings and table helpers shared by Metrology producers and readers."""
import json
from numbers import Real

import numpy as np
import pandas as pd

EXACT = {"kg": ("kg", 1.), "g": ("kg", .001), "tonne": ("kg", 1000.),
         "L": ("L", 1.), "ml": ("L", .001)}


def _canonical(obj):
    return json.dumps(obj, allow_nan=False, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def _table(df):
    data = df.astype(object).where(df.notna(), None)
    return dict(columns=list(data), data=data.to_numpy().tolist())


def _numeric(series, key, *, count=False):
    values = series.dropna()
    if any(not isinstance(v, Real) or isinstance(v, (bool, np.bool_))
           for v in values):
        raise ValueError(f"Supply real numeric {key} values")
    if count:
        # A support count is an integer. Routing it through float64 would
        # silently round counts above 2**53 before hashing the catalogue.
        if any(not 0 <= v < 2**63 or v % 1 for v in values):
            raise ValueError(f"Invalid count {key}")
        if values.empty:
            return pd.Series(pd.NA, index=series.index, name=series.name, dtype="Int64")
        return series.astype("Int64")
    if values.empty:
        # A wholly missing lot can arrive as datetime64[ns] filled with NaT.
        return pd.Series(np.nan, index=series.index, name=series.name)
    return pd.to_numeric(series, errors="raise").astype(float)


def _subset(df, countries, waves):
    for key, labels in (("country", countries), ("t", waves)):
        if labels is not None:
            if isinstance(labels, (str, bytes)):
                raise TypeError(f"Pass a sequence of {key} labels")
            level = df[key] if key in df.columns else df.index.get_level_values(key)
            df = df[level.isin(labels)]
    return df.copy()
