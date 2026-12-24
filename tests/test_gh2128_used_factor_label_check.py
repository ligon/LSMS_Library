"""GH #2128: the factor a crop row is SERVED, against its label's stated mass.

Report only.  ``harvest_kg_factors`` names a row whose ``kg_per_unit`` is
outside ``SURVEY_KG_LABEL_BAND`` of the mass its unit's own label states,
whichever layer served it; the report itself moves nothing.  Since GH #2216 the
screen refuses a reported or shipped factor outside that band first.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import (
    KG_USED_OFF_LABEL_ATTR, SURVEY_KG_LABEL_BAND,
    harvest_kg, harvest_kg_factors)

IDX = ["t", "i", "plot", "j", "u"]


def _frame(rows):
    """rows: (i, u, Quantity, KgFactor, Quantity_kg)."""
    df = pd.DataFrame(rows, columns=["i", "u", "Quantity", "KgFactor", "Quantity_kg"])
    df = df.assign(t="2009-10", plot=lambda d: d.i + "-1", j="Maize",
                   Price=np.arange(len(df), dtype=float) + 1.0)
    return df.set_index(IDX)[["Quantity", "KgFactor", "Quantity_kg", "Price"]]


ROWS = [
    ("g1", "Gram", 5.0, 100.0, np.nan),        # 1e5 x the label: refused (GH #2216)
    ("k1", "Kg", 5.0, 1.0, np.nan),            # an ordinary kilogram
    ("s1", "Sack", 2.0, 80.0, np.nan),         # an unsized container
    ("b1", "Sack (100 kg)", 2.0, 3.0, np.nan), # 3 kg per 100 kg sack: refused
    ("b2", "Sack (100 kg)", 2.0, 95.0, np.nan),
    ("l1", "Litre", 1.0, 200.0, np.nan),       # a volume states no mass
    ("v1", "Sack (50 kg)", 4.0, np.nan, 2.0),  # survey_kg: judged elsewhere
]


def test_the_served_factor_is_judged_against_the_label():
    f = harvest_kg_factors(_frame(ROWS))
    by = dict(zip(f.index.get_level_values("i"), f.itertuples()))
    for i, mass in (("g1", 0.001), ("b1", 100.0)):
        assert by[i].KgFactorSource == "metric" and by[i].kg_label == pytest.approx(mass)
        assert by[i].kg_label_ratio == pytest.approx(1.0) and not by[i].kg_used_off_label
        assert by[i].kg_reported_refused_reason == "off_label"
    assert by["b2"].kg_label_ratio == pytest.approx(0.95) and not by["b2"].kg_used_off_label
    for quiet in ("k1", "s1", "l1"):
        assert not by[quiet].kg_used_off_label, quiet
    assert by["k1"].kg_label_ratio == pytest.approx(1.0)
    assert np.isnan(by["s1"].kg_label) and np.isnan(by["s1"].kg_label_ratio)
    assert np.isnan(by["l1"].kg_label)                 # volume excluded
    assert by["v1"].KgFactorSource == "survey_kg"      # left to kg_survey_off_label
    assert np.isnan(by["v1"].kg_label_ratio) and not by["v1"].kg_used_off_label
    assert by["v1"].kg_survey_off_label                # 0.5 kg per 50 kg sack


def test_the_record_counts():
    rec = harvest_kg_factors(_frame(ROWS)).attrs[KG_USED_OFF_LABEL_ATTR]
    assert rec["band"] == list(SURVEY_KG_LABEL_BAND)
    assert rec["sized"] == 4                       # g1, k1, b1, b2
    assert (rec["low"], rec["high"]) == (0, 0)
    assert rec["by_source"] == {}
    assert rec["by_wave"] == {"2009-10": {"sized": 4, "low": 0, "high": 0}}


def test_the_report_changes_nothing():
    df = _frame(ROWS)
    before = df.copy()
    f = harvest_kg_factors(df)
    pd.testing.assert_frame_equal(df, before)           # input untouched
    pd.testing.assert_index_equal(f.index, df.index)    # every coordinate kept
    used = f.kg_per_unit.to_numpy()
    np.testing.assert_allclose(used, [0.001, 1.0, 80.0, 100.0, 95.0, 200.0, 0.5])
    assert harvest_kg(df)["Harvest_kg"].sum() == pytest.approx(
        5 * 0.001 + 5 * 1 + 2 * 80 + 2 * 100 + 2 * 95 + 1 * 200 + 2.0)
