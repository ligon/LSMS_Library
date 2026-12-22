"""GH #2214, ruling P8 (2026-12-21): Mali 2017-18's s7b purchase on its own Farm-level row.

s7b ("eaci17_s07bp2.dta") records the household's input purchases by TYPE, with no plot:
bought? (s7bq02), quantity (s7bq09a), unit (s7bq09b) and value (s7bq09c).  Until P8 the
type total was copied onto every plot row that applied the input, so a sum of
``Quantity_purchased`` over plots counted one purchase once per plot.  It is now served
once, on ONE ``plot_id='Farm-level'`` row per ``(i, input)`` (the EHCVM s16b convention),
carrying ``Purchased``, ``Quantity_purchased`` and ``Value_purchased``; a plot row keeps
its application and its own paid-for / acquisition answers only.

``TestScript`` reads the build script only.  ``TestOracle`` (``requires_s3``) compares the
served rows with s7b through ``get_dataframe``; it pins no count.
"""
from __future__ import annotations

import ast
import sys
import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root

ROOT = countries_root() / "Mali"
SCRIPT = ROOT / "2017-18" / "_" / "plot_inputs.py"
FARM = "Farm-level"
CODES = [99, 999, 9999, 99999]     # plot_inputs_finalize's quantity sentinels


class TestScript:

    def test_the_household_purchase_is_not_merged_onto_plot_rows(self):
        src = SCRIPT.read_text(encoding="utf-8")
        assert "Purchased_hh" not in src and "Quantity_purchased_hh" not in src
        assert "df.merge(hh_purch" not in src

    def test_it_reads_the_value_paid(self):
        tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
        literals = {n.value for n in ast.walk(tree)
                    if isinstance(n, ast.Constant) and isinstance(n.value, str)}
        assert "s7bq09c" in literals


def _s7b_type():
    src = SCRIPT.read_text(encoding="utf-8")
    start = src.index("def _s7b_type(label):")
    ns = {"pd": pd}
    exec(src[start:src.index("\n\n\n", start)], ns)
    return ns["_s7b_type"]


@pytest.mark.requires_s3
class TestOracle:

    @pytest.fixture(scope="class")
    def frames(self):
        import lsms_library as ll
        from lsms_library.local_tools import get_dataframe
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = ll.Country("Mali").plot_inputs(waves=["2017-18"]).reset_index()
        raw = get_dataframe(str(ROOT / "2017-18" / "Data" / "eaci17_s07bp2.dta"))
        raw["input"] = raw["s7bq01"].astype("string").map(_s7b_type())
        raw = raw[raw["input"].notna()].copy()
        sys.path.insert(0, str(ROOT / "_"))
        try:
            from mali import eaci17_i
        finally:
            sys.path.remove(str(ROOT / "_"))
        raw["i"] = [eaci17_i(pd.Series([g, e])) for g, e in zip(raw["grappe"], raw["exploitation"])]
        raw["qty"] = pd.to_numeric(raw["s7bq09a"], errors="coerce")
        raw["value"] = pd.to_numeric(raw["s7bq09c"], errors="coerce")
        return served, raw

    def test_one_farm_level_row_per_household_input(self, frames):
        served, _ = frames
        farm = served[served["plot_id"].eq(FARM)]
        assert len(farm) > 0
        assert not farm.duplicated(["i", "input"]).any()
        assert farm["Quantity"].isna().all()

    def test_no_plot_row_carries_the_household_purchase(self, frames):
        served, _ = frames
        plots = served[served["plot_id"].ne(FARM) & served["input"].ne("Seed")]
        assert plots["Quantity_purchased"].isna().all()
        assert plots["Value_purchased"].isna().all()

    def test_the_household_purchase_is_counted_once(self, frames):
        served, raw = frames
        per = raw.groupby(["i", "input"])["qty"].sum(min_count=1)
        per = per.where(~per.isin(CODES))
        want = per.groupby(level="i").sum(min_count=1).dropna()
        plots = served[served["input"].ne("Seed")]
        got = plots.groupby("i")["Quantity_purchased"].sum(min_count=1).dropna()
        pd.testing.assert_series_equal(got.sort_index().astype(float), want.sort_index(),
                                       check_names=False, check_index_type=False)

    def test_the_value_paid_is_the_recorded_total(self, frames):
        served, raw = frames
        raw = raw.assign(bought=raw["s7bq02"].astype("string").str.strip().eq("Oui"))
        slot = raw.groupby(["i", "input"]).agg(bought=("bought", "max"),
                                               qty=("qty", lambda s: s.sum(min_count=1)),
                                               value=("value", lambda s: s.sum(min_count=1)))
        # The finalizer keeps a slot that was bought or holds a (non-sentinel) quantity.
        kept = slot["bought"] | slot["qty"].where(~slot["qty"].isin(CODES)).notna()
        want = slot.loc[kept, "value"].groupby(level="i").sum(min_count=1).dropna()
        farm = served[served["plot_id"].eq(FARM)]
        got = farm.groupby("i")["Value_purchased"].sum(min_count=1).dropna()
        pd.testing.assert_series_equal(got.sort_index().astype(float), want.sort_index(),
                                       check_names=False, check_index_type=False)
