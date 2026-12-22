"""GH #2214, ruling P8 (2026-12-21): Mali 2017-18's s7b purchase on its own Farm-level row.

s7b ("eaci17_s07bp2.dta") records the household's input purchases by TYPE, with no plot:
bought? (s7bq02), quantity (s7bq09a), unit (s7bq09b) and value (s7bq09c).  Until P8 the
type total was copied onto every plot row that applied the input, so a sum of
``Quantity_purchased`` over plots counted one purchase once per plot.  It is now served
once, on ONE ``plot_id='Farm-level'`` row per ``(i, input)`` (the EHCVM s16b convention),
carrying ``Purchased``, ``Quantity_purchased`` and ``Value_purchased``; a plot row keeps
its application and its own paid-for / acquisition answers only.  Ruling @ligon 2026-12-21:
a recorded "did not buy" (s7bq02 Non) is served too, on its Farm-level row with
``Purchased`` False, where the household applied that input on some plot.

``TestScript`` reads the build script only.  ``TestOracle`` (``requires_s3``) compares the
served rows with s7b through ``get_dataframe``; it pins no count.
"""
from __future__ import annotations

import ast
import os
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

    def test_a_recorded_no_is_marked_as_content(self):
        src = SCRIPT.read_text(encoding="utf-8")
        assert "'_recorded_answer': (_did_not_buy & _applied_somewhere)" in src

    def test_it_reads_the_value_paid(self):
        tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
        literals = {n.value for n in ast.walk(tree)
                    if isinstance(n, ast.Constant) and isinstance(n.value, str)}
        assert "s7bq09c" in literals


class TestFinalize:
    """``mali.plot_inputs_finalize`` on synthetic rows: the ``_recorded_answer`` marker."""

    @pytest.fixture
    def mali(self, monkeypatch):
        import importlib.util
        from pathlib import Path
        import lsms_library as ll
        top = Path(__file__).resolve().parents[1]
        assert Path(ll.__file__).resolve().is_relative_to(top), ll.__file__
        source = top / "lsms_library/countries/Mali/_/mali.py"
        spec = importlib.util.spec_from_file_location("mali_gh2214_source", source)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        monkeypatch.chdir(source.parent)      # categorical tables resolve from here
        return module

    @staticmethod
    def row(input_code, **changes):
        out = dict(t="2017-18", i="h1", plot_id=FARM, input=input_code, crop=pd.NA, u=pd.NA,
                   Quantity=pd.NA, Quantity_purchased=pd.NA, Purchased=pd.NA, Improved=pd.NA)
        out.update(changes)
        return out

    def test_a_marked_no_is_kept_and_the_marker_is_not_served(self, mali):
        frame = pd.DataFrame([self.row("npk", Purchased=False, _recorded_answer=True),
                              self.row("urea", Purchased=False, _recorded_answer=False),
                              self.row("dap", Purchased=True, _recorded_answer=False)])
        got = mali.plot_inputs_finalize(frame)
        assert "_recorded_answer" not in got.columns
        # The marked no and the purchase are served; the unmarked no is not content.
        assert len(got) == 2
        assert sorted(got["Purchased"].astype(bool).tolist()) == [False, True]

    def test_an_unmarked_no_alone_is_still_not_content(self, mali):
        frame = pd.DataFrame([self.row("npk", Purchased=False)])
        assert len(mali.plot_inputs_finalize(frame)) == 0

    def test_a_missing_marker_answer_is_not_content(self, mali):
        frame = pd.DataFrame([self.row("npk", Purchased=False, _recorded_answer=pd.NA)])
        got = mali.plot_inputs_finalize(frame)
        assert len(got) == 0 and "_recorded_answer" not in got.columns


def _s7b_type():
    src = SCRIPT.read_text(encoding="utf-8")
    start = src.index("def _s7b_type(label):")
    ns = {"pd": pd}
    exec(src[start:src.index("\n\n\n", start)], ns)
    return ns["_s7b_type"]


def _slots(served, raw):
    """Per (i, input): bought?, recorded no?, quantity, value, applied on a served plot row?"""
    slot = raw.groupby(["i", "input"]).agg(oui=("oui", "max"), non=("non", "max"),
                                           qty=("qty", lambda s: s.sum(min_count=1)),
                                           value=("value", lambda s: s.sum(min_count=1)))
    # Applied: a served plot row of the input with a quantity (the finalizer serves a
    # sentinel quantity as NA), or one whose recorded tonne quantity is withheld (GH #1482:
    # the application was recorded; only its amount is not served).
    withheld = served["Derivation"].astype("string").str.contains("tonne-code-withheld")
    plots = served[served["plot_id"].ne(FARM) & served["input"].ne("Seed")
                   & (served["Quantity"].notna() | withheld.fillna(False))]
    applied = pd.MultiIndex.from_frame(plots[["i", "input"]].astype(str).drop_duplicates())
    key = pd.MultiIndex.from_arrays([slot.index.get_level_values(0).astype(str),
                                     slot.index.get_level_values(1).astype(str)])
    slot["applied"] = key.isin(applied)
    slot["recorded_no"] = slot["non"] & ~slot["oui"] & slot["applied"]
    return slot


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
            from mali import eaci17_i, _input_labels
        finally:
            sys.path.remove(str(ROOT / "_"))
        raw["i"] = [eaci17_i(pd.Series([g, e])) for g, e in zip(raw["grappe"], raw["exploitation"])]
        here = os.getcwd()
        os.chdir(ROOT / "_")          # the categorical tables resolve from the script dir
        try:
            raw["input"] = _input_labels(raw["input"])
        finally:
            os.chdir(here)
        raw["qty"] = pd.to_numeric(raw["s7bq09a"], errors="coerce")
        raw["value"] = pd.to_numeric(raw["s7bq09c"], errors="coerce")
        answer = raw["s7bq02"].astype("string").str.strip()
        raw["oui"] = answer.eq("Oui").fillna(False).astype(bool)
        raw["non"] = answer.eq("Non").fillna(False).astype(bool)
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
        slot = _slots(served, raw)
        # The finalizer keeps a slot that was bought, holds a (non-sentinel) quantity, or
        # records a "did not buy" for an input applied on some plot.
        kept = (slot["oui"] | slot["qty"].where(~slot["qty"].isin(CODES)).notna()
                | slot["recorded_no"])
        want = slot.loc[kept, "value"].groupby(level="i").sum(min_count=1).dropna()
        farm = served[served["plot_id"].eq(FARM)]
        got = farm.groupby("i")["Value_purchased"].sum(min_count=1).dropna()
        pd.testing.assert_series_equal(got.sort_index().astype(float), want.sort_index(),
                                       check_names=False, check_index_type=False)

    def test_a_recorded_no_is_served_where_the_input_was_applied(self, frames):
        served, raw = frames
        slot = _slots(served, raw)
        farm = served[served["plot_id"].eq(FARM)]
        no = farm[farm["Purchased"].eq(False).fillna(False)]
        got = set(map(tuple, no[["i", "input"]].astype(str).values))
        # Kept: a "did not buy" for an input applied on some plot, or one that still
        # records a (non-sentinel) quantity.
        quantity = slot["qty"].where(~slot["qty"].isin(CODES)).notna()
        keep = slot["recorded_no"] | (slot["non"] & ~slot["oui"] & quantity)
        want = {(str(i), str(k)) for i, k in slot.index[keep.to_numpy()]}
        assert got == want
        assert slot["recorded_no"].sum() > 0
        # A "did not buy" for an input applied on no plot, with no quantity, is not served.
        unapplied = slot["non"] & ~slot["oui"] & ~slot["applied"] & ~quantity
        keys = {(str(i), str(k)) for i, k in slot.index[unapplied.to_numpy()]}
        assert unapplied.sum() > 0 and not keys & got
