"""GH #2214, ruling P8 (2026-12-21): Mali 2017-18's s7b purchase on its own Farm-level row.

s7b ("eaci17_s07bp2.dta") records the household's inputs by TYPE, with no plot: used?
(s7bq02, "Avez vous utilisé ..."), then, for a type used, bought? (s7bq08, "Avez-vous
acheté ..."), quantity (s7bq09a), unit (s7bq09b) and value (s7bq09c).  Until P8 the type
total was copied onto every plot row that applied the input, so a sum of
``Quantity_purchased`` over plots counted one purchase once per plot.  It is now served
once, on ONE ``plot_id='Farm-level'`` row per ``(i, input)`` (the EHCVM s16b convention),
carrying ``Purchased``, ``Quantity_purchased`` and ``Value_purchased``; a plot row keeps
its application and its own paid-for / acquisition answers only.  GH #2299 adds the unit,
s7bq09b, as ``Unit_purchased`` by 2014-15's rule: through Mali's u table, the one unit every
line of the pair carrying an amount gives, NA where they disagree.

``Purchased`` is the PURCHASE answer, s7bq08 (ruling @ligon 2026-12-22; it read the use
answer s7bq02 from 8d6aa0feb until then).  A recorded "did not buy" is served on its
Farm-level row with ``Purchased`` False where the household applied that input on some
plot: a plot row with a POSITIVE quantity (rulings 2026-12-21 / 2026-12-22; a recorded 0
is not an application).

Mali 2014-15's s2d ("EACIS2D_p2.dta") is served the same way (ruling (c), @ligon
2026-12-22): one Farm-level row per ``(i, input)`` carrying the purchase answer s2dq08,
the quantity s2dq09a, the unit s2dq09b (``Unit_purchased``) and the value s2dq09c, with
each line's missing-value code blanked BEFORE the lines are summed.  Until then the
answer and quantity were copied onto the plot rows of the type.

``TestScript`` reads the build scripts only.  ``TestLabels``, ``TestOracle`` and
``TestOracle2014`` (``requires_s3``) read the released files; they pin no count.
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
SCRIPT_2014 = ROOT / "2014-15" / "_" / "plot_inputs.py"
FARM = "Farm-level"
CODES = [99, 999, 9999, 99999]     # plot_inputs_finalize's quantity sentinels
S2D = "2014-15/Data/EACIS2D_p2.dta"
# Mali/_/missing_codes.yml's s2d decisions (ruling 2, 2026-12-22), pinned here so the
# oracle below does not read them from the file it checks.
S2D_DECISIONS = {"s2dq07a": [9999], "s2dq07c": [999999],
                 "s2dq09a": [9999], "s2dq09c": [99999, 999998, 999999]}
VALUE_CODES_2014 = S2D_DECISIONS["s2dq09c"]
# The codes of s2c's plot quantities, three of them in single precision, and their columns
# (GH #2482; tests/test_gh2482_mali_2014_missing_answers.py).
PLOT_CODES_2014 = [9999.0, 9999.900390625, 9999.7998046875, 999.7999877929688]
PLOT_QUANTITY_2014 = {"Manure": "s2cq08a", "Compost": "s2cq14a", "Other organic": "s2cq20a",
                      "Urea": "s2cq25a", "DAP": "s2cq25c", "NPK": "s2cq25e",
                      "Other inorganic": "s2cq25g"}


class TestScript:

    def test_the_household_purchase_is_not_merged_onto_plot_rows(self):
        src = SCRIPT.read_text(encoding="utf-8")
        assert "Purchased_hh" not in src and "Quantity_purchased_hh" not in src
        assert "df.merge(hh_purch" not in src

    def test_a_recorded_no_is_marked_as_content(self):
        src = SCRIPT.read_text(encoding="utf-8")
        assert "'_recorded_answer': (_did_not_buy & _applied_somewhere)" in src

    def test_purchased_reads_the_purchase_question(self):
        src = SCRIPT.read_text(encoding="utf-8")
        assert "purch['bought'] = _yes(purch['s7bq08'])" in src
        assert "_yes(purch['s7bq02'])" not in src
        src = SCRIPT_2014.read_text(encoding="utf-8")
        assert "bought = _yes(s2d['s2dq08'])" in src
        assert "_yes(s2d['s2dq02'])" not in src

    def test_applied_needs_a_positive_quantity(self):
        src = SCRIPT.read_text(encoding="utf-8")
        assert "_applied = df.loc[_plot_q.gt(0) & ~_plot_q.isin([99, 999, 9999, 99999])" in src

    def test_2014_purchase_is_not_merged_onto_plot_rows(self):
        src = SCRIPT_2014.read_text(encoding="utf-8")
        assert "Purchased_hh" not in src and "Quantity_purchased_hh" not in src
        assert "df.merge(hh_purch" not in src
        assert "'_recorded_answer': (_did_not_buy & _applied_somewhere)" in src
        # The same "applied" rule as 2017-18: positive, net of the quantity sentinels.
        assert "_applied = df.loc[_plot_q.gt(0) & ~_plot_q.isin([99, 999, 9999, 99999])" in src

    def test_2014_an_unanswered_positive_quantity_is_bought(self):
        src = SCRIPT_2014.read_text(encoding="utf-8")
        assert "hh_purch.loc[_unanswered & _positive, 'Purchased'] = True" in src
        assert "_unanswered = hh_purch['Purchased'].isna()" in src
        assert ".gt(0).fillna(False)" in src

    def test_2014_codes_are_decoded_per_line_at_the_read(self):
        """The s2d codes are tier-B decisions (ruling 2, 2026-12-22), so ``get_dataframe``
        blanks them on each line before the script sums a pair; the script masks nothing."""
        from lsms_library import missing_codes as mc
        decisions = [d for d in mc.load_decisions(ROOT / "_" / mc.CURATED_FILE)
                     if d.file == S2D]
        assert {d.variable: sorted(d.codes) for d in decisions} == S2D_DECISIONS
        assert all(d.tier == "B" and set(d.meanings) == {"missing"} for d in decisions)
        src = SCRIPT_2014.read_text(encoding="utf-8")
        assert "s2d, coded_gift = _read('../Data/EACIS2D_p2.dta')" in src
        assert "with missing_codes.collect_masks() as masks:" in src
        assert "df = get_dataframe(fn).copy()" in src
        assert "missing_codes=False" not in src
        assert "purch['qty'] = pd.to_numeric(purch['s2dq09a'], errors='coerce')" in src
        assert "purch['value'] = pd.to_numeric(purch['s2dq09c'], errors='coerce')" in src

    def test_it_reads_the_value_paid(self):
        tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
        literals = {n.value for n in ast.walk(tree)
                    if isinstance(n, ast.Constant) and isinstance(n.value, str)}
        assert "s7bq09c" in literals
        tree = ast.parse(SCRIPT_2014.read_text(encoding="utf-8"))
        literals = {n.value for n in ast.walk(tree)
                    if isinstance(n, ast.Constant) and isinstance(n.value, str)}
        assert {"s2dq09a", "s2dq09b", "s2dq09c"} <= literals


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
    src = (SCRIPT.parent / "mapping.py").read_text(encoding="utf-8")
    start = src.index("def _s7b_type(label):")
    ns = {"pd": pd}
    exec(src[start:src.index("\n\n\n", start)], ns)
    return ns["_s7b_type"]


def _slots(served, raw):
    """Per (i, input): used?, bought?, recorded no?, quantity, value, applied on a plot?"""
    slot = raw.groupby(["i", "input"]).agg(used=("used", "max"), oui=("oui", "max"),
                                           non=("non", "max"),
                                           qty=("qty", lambda s: s.sum(min_count=1)),
                                           value=("value", lambda s: s.sum(min_count=1)))
    # Applied: a served plot row of the input with a POSITIVE quantity (the finalizer
    # serves a sentinel quantity as NA; a recorded 0 is not an application, ruling
    # 2026-12-22), or one whose recorded tonne quantity is withheld (GH #1482: the
    # application was recorded; only its amount is not served).
    withheld = served["Derivation"].astype("string").str.contains("tonne-code-withheld")
    plots = served[served["plot_id"].ne(FARM) & served["input"].ne("Seed")
                   & (served["Quantity"].gt(0).fillna(False) | withheld.fillna(False))]
    applied = pd.MultiIndex.from_frame(plots[["i", "input"]].astype(str).drop_duplicates())
    key = pd.MultiIndex.from_arrays([slot.index.get_level_values(0).astype(str),
                                     slot.index.get_level_values(1).astype(str)])
    slot["applied"] = key.isin(applied)
    slot["recorded_no"] = slot["non"] & ~slot["oui"] & slot["applied"]
    return slot


def _keyed(slot):
    """``_slots`` re-indexed on one string key, ``"i|input"``."""
    slot = slot.copy()
    slot.index = pd.Index([f"{i}|{k}" for i, k in slot.index])
    return slot


def _purchase_scope(served, raw, slot, wave):
    """Prove the former purchase universe is intact and isolate new gift keys."""
    old = slot["oui"] | slot["recorded_no"] | slot["qty"].where(~slot["qty"].isin(CODES)).notna()
    if wave == "2014-15":
        old |= raw.groupby(["i", "input"])["manquant"].any()
    prefix = "s2dq" if wave == "2014-15" else "s7bq"
    details = raw[prefix + "05"].astype("string").isin(["Oui", "Manquant"])
    details |= raw[[prefix + "07a", prefix + "07b"]].notna().any(axis=1)
    gifts = raw[details].groupby(["i", "input"]).size().index
    original = slot.index[old]
    additions = gifts.difference(original)
    keys = pd.MultiIndex.from_frame(served[["i", "input"]])
    farm = served["plot_id"].eq(FARM)
    assert not keys[farm].has_duplicates
    supplement = farm & ~keys.isin(original)
    assert set(keys[farm & ~supplement]) == set(original)
    extra = served[supplement]
    phyt = extra["input"].isin(["Produits phytosanitaires", "Other phytosanitary"]) & (wave == "2014-15")
    assert set(pd.MultiIndex.from_frame(extra.loc[~phyt, ["i", "input"]])) == set(additions)
    assert extra.loc[~phyt, "Purchased"].eq(False).fillna(False).all()
    assert extra.loc[phyt, "Purchased"].isna().all()
    assert extra[["Quantity_purchased", "Unit_purchased", "Value_purchased", "Quantity"]].isna().all(axis=None)
    assert (len(original), len(additions), phyt.sum()) == (
        (3267, 13, 62) if wave == "2014-15" else (11447, 25, 0))
    return served[~supplement]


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
            from mali import eaci17_i, _input_labels, _unit_labels
        finally:
            sys.path.remove(str(ROOT / "_"))
        raw["i"] = [eaci17_i(pd.Series([g, e])) for g, e in zip(raw["grappe"], raw["exploitation"])]
        here = os.getcwd()
        os.chdir(ROOT / "_")          # the categorical tables resolve from the script dir
        try:
            raw["input"] = _input_labels(raw["input"])
            raw["unit"] = _unit_labels(raw["s7bq09b"])
        finally:
            os.chdir(here)
        raw["qty"] = pd.to_numeric(raw["s7bq09a"], errors="coerce")
        raw["value"] = pd.to_numeric(raw["s7bq09c"], errors="coerce")
        used = raw["s7bq02"].astype("string").str.strip()
        answer = raw["s7bq08"].astype("string").str.strip()      # the PURCHASE answer
        raw["used"] = used.eq("Oui").fillna(False).astype(bool)
        raw["oui"] = answer.eq("Oui").fillna(False).astype(bool)
        raw["non"] = answer.eq("Non").fillna(False).astype(bool)
        return _purchase_scope(served, raw, _slots(served, raw), "2017-18"), raw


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

    def test_served_purchased_is_the_purchase_answer(self, frames):
        """Served Farm-level ``Purchased`` against raw s7bq08, by (i, input): the diagonal."""
        served, raw = frames
        slot = _keyed(_slots(served, raw))
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm["key"] = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        joined = farm.merge(slot, left_on="key", right_index=True, how="left",
                            validate="one_to_one")
        assert joined["oui"].notna().all()          # every Farm-level row has an s7b slot
        purchased = joined["Purchased"]
        assert purchased.notna().all()
        true, false = purchased.eq(True).to_numpy(), purchased.eq(False).to_numpy()
        assert true.any() and false.any()
        assert joined.loc[true, "oui"].all()                         # True <=> bought Oui
        assert (joined.loc[false, "non"] & ~joined.loc[false, "oui"]).all()
        bought = {k for k, v in slot["oui"].items() if v}
        assert bought == set(joined.loc[true, "key"])                # every purchase served

    def test_the_unit_is_the_one_the_amount_lines_agree_on(self, frames):
        """GH #2299: s7bq09b through Mali's u table, 2014-15's rule."""
        served, raw = frames
        assert raw["unit"].notna().sum() == raw["s7bq09b"].notna().sum()   # all mapped
        lines = raw[raw["qty"].notna()]
        agreed = lines.groupby(["i", "input"])["unit"].agg(
            lambda u: u.iloc[0] if u.notna().all() and u.nunique() == 1 else pd.NA)
        agreed.index = pd.Index([f"{i}|{k}" for i, k in agreed.index])
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm.index = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        got = farm["Unit_purchased"]
        want = agreed.reindex(farm.index)
        # #2451 changes just the inferred purchase units. Account for
        # precisely these 90 rows and prove every recorded unit underneath.
        marked = farm["Derivation"].eq("Mali::plot_inputs::purchase-sac-as-kilogram").fillna(False)
        assert marked.sum() == 90 and want[marked].eq("Sac").all() and got[marked].eq("Kg").all()
        want = want.mask(marked, "Kg")
        assert (got.isna().to_numpy() == want.isna().to_numpy()).all()
        both = got.notna().to_numpy()
        assert both.any()
        assert (got[both].astype(str).to_numpy() == want[both].astype(str).to_numpy()).all()
        units = set(got.dropna())
        assert "Kg" in units and "Kilogramme" not in units and "Charette asine" not in units
        # A pair whose amount lines disagree on the unit keeps its summed quantity, unit NA.
        split = farm["Quantity_purchased"].notna() & got.isna()
        assert split.any() and (farm.loc[split, "input"] == "Other inorganic").all()
        # No plot row carries it.
        plots = served[served["plot_id"].ne(FARM)]
        assert plots["Unit_purchased"].isna().all()

    def test_a_served_false_was_used(self, frames):
        """s7bq08 is asked only of a type the household used, so a served False is
        "used, not bought" -- the meaning of a Farm-level False in 2018-19 / 2021-22."""
        served, raw = frames
        slot = _keyed(_slots(served, raw))
        farm = served[served["plot_id"].eq(FARM) & served["Purchased"].eq(False).fillna(False)]
        keys = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        assert len(keys) and slot.loc[keys, "used"].astype(bool).all()


@pytest.mark.requires_s3
class TestLabels:
    """The released variable labels: 02 asks about USE, 08 about PURCHASE, in both waves."""

    @staticmethod
    def _labels(rel):
        from lsms_library.data_access import get_data_file
        path = get_data_file(f"Mali/{rel}")
        with pd.io.stata.StataReader(str(path)) as reader:
            return {k: v.lower() for k, v in reader.variable_labels().items()}

    def test_2017_18(self):
        labels = self._labels("2017-18/Data/eaci17_s07bp2.dta")
        assert "utilis" in labels["s7bq02"] and "achet" not in labels["s7bq02"]
        assert "achet" in labels["s7bq08"] and "utilis" not in labels["s7bq08"]

    def test_2014_15(self):
        labels = self._labels("2014-15/Data/EACIS2D_p2.dta")
        assert "utilis" in labels["s2dq02"] and "achet" not in labels["s2dq02"]
        assert "achet" in labels["s2dq08"] and "utilis" not in labels["s2dq08"]
        assert "quantit" in labels["s2dq09a"] and "unit" in labels["s2dq09b"]
        assert "valeur" in labels["s2dq09c"]


def _achat_by_plot(s2c, eaci14_i):
    """Organic plot rows' own acquisition answer ('Achat' -> True), per (i, plot, input).

    'Manquant' is no answer (NA), and a line whose quantity is a code of the round keeps its
    row (GH #2482).  Over the s2c lines the finalizer keeps (a quantity other than its own
    99 / 999, or an 'Achat'), then its collapse of lines sharing a plot key (the any-True max).
    *s2c* is read natively."""
    s2c = s2c.copy()
    s2c["i"] = [eaci14_i(pd.Series([g, m])) for g, m in zip(s2c["grappe"], s2c["menage"])]
    f = s2c["s2cq01"].astype("Int64").astype("string")
    p = s2c["s2cq02"].astype("Int64").astype("string")
    s2c["plot_id"] = (f + "_" + p).where(f.notna() & p.notna(), pd.NA)
    out = []
    for label, col, qcol in (("Manure", "s2cq07", "s2cq08a"), ("Compost", "s2cq13", "s2cq14a"),
                             ("Other organic", "s2cq19", "s2cq20a")):
        answer = s2c[col].astype("string").str.strip()
        said = (s2c[col].notna() & answer.ne("Manquant")).fillna(False).astype(bool)
        achat = answer.eq("Achat").astype("boolean").where(said, pd.NA)
        qty = pd.to_numeric(s2c[qcol], errors="coerce")
        kept = (qty.notna() & ~qty.isin([99, 999])) | achat.eq(True).fillna(False)
        out.append(pd.DataFrame({"i": s2c["i"].astype(str), "plot_id": s2c["plot_id"],
                                 "input": label, "achat": achat})[kept.to_numpy()])
    frame = pd.concat(out, ignore_index=True).dropna(subset=["plot_id"])
    frame["plot_id"] = frame["plot_id"].astype(str)
    return frame.groupby(["i", "plot_id", "input"])["achat"].max()


@pytest.mark.requires_s3
class TestOracle2014:
    """Mali 2014-15 (ruling (c), 2026-12-22): s2d served once per (household, input), on a
    Farm-level row, from the raw lines with each line's missing-value code blanked."""

    INORGANIC = ("Urea", "DAP", "NPK", "Other inorganic")
    ORGANIC = ("Manure", "Compost", "Other organic")

    @pytest.fixture(scope="class")
    def frames(self):
        import lsms_library as ll
        from lsms_library.local_tools import get_dataframe
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = ll.Country("Mali").plot_inputs(waves=["2014-15"]).reset_index()
        src = SCRIPT_2014.read_text(encoding="utf-8")
        tree = ast.parse(src)
        node, = [n for n in tree.body if isinstance(n, ast.Assign)
                 and any(getattr(t, "id", None) == "_S2D_TYPE" for t in n.targets)]
        types = ast.literal_eval(node.value)
        # Natively, with the codes blanked below from this file's own lists, so the oracle
        # does not take its codes from the decisions it checks.
        raw = get_dataframe(str(ROOT / S2D), missing_codes=False)
        raw["input"] = raw["s2dq01"].astype("string").str.strip().map(types)
        raw = raw[raw["input"].notna()].copy()
        sys.path.insert(0, str(ROOT / "_"))
        try:
            from mali import eaci14_i, _input_labels, _unit_labels
        finally:
            sys.path.remove(str(ROOT / "_"))
        raw["i"] = [eaci14_i(pd.Series([g, m])) for g, m in zip(raw["grappe"], raw["menage"])]
        here = os.getcwd()
        os.chdir(ROOT / "_")
        try:
            raw["input"] = _input_labels(raw["input"])
            # The unit through Mali's u table, as the plot u is read (ruling 3,
            # 2026-12-22); 'Manquant' is not in it -> NA.
            raw["unit"] = _unit_labels(raw["s2dq09b"])
        finally:
            os.chdir(here)
        # Each LINE's code blanked, from this file's lists, then summed (the ruling); the
        # library decodes the same codes at the read (test_the_read_blanks_exactly_the_
        # decided_codes).  The finalizer's own
        # pair-level sentinel mask applies after the sum, so it is emulated in _slots'
        # callers, and test_no_pair_sum_is_itself_a_code shows it changes nothing here.
        qty = pd.to_numeric(raw["s2dq09a"], errors="coerce")
        raw["qty"] = qty.where(~qty.isin(CODES))
        value = pd.to_numeric(raw["s2dq09c"], errors="coerce")
        raw["value"] = value.where(~value.isin(VALUE_CODES_2014))
        used = raw["s2dq02"].astype("string").str.strip()
        answer = raw["s2dq08"].astype("string").str.strip()
        raw["used"] = used.eq("Oui").fillna(False).astype(bool)
        raw["oui"] = answer.eq("Oui").fillna(False).astype(bool)
        raw["non"] = answer.eq("Non").fillna(False).astype(bool)
        raw["manquant"] = answer.eq("Manquant").fillna(False).astype(bool)
        # Natively: a plot line whose quantity is a code keeps its row (GH #2482).
        s2c = get_dataframe(str(ROOT / "2014-15" / "Data" / "EACIS2C_p2.dta"),
                            missing_codes=False)
        ids = pd.Series([eaci14_i(pd.Series([g, m]))
                         for g, m in zip(s2c["grappe"], s2c["menage"])], index=s2c.index)
        coded = {(str(i), kind) for kind, column in PLOT_QUANTITY_2014.items()
                 for i in ids[pd.to_numeric(s2c[column], errors="coerce").isin(PLOT_CODES_2014)]}
        raw["coded_plot"] = [(str(i), str(k)) in coded for i, k in zip(raw["i"], raw["input"])]
        original = _purchase_scope(served, raw, self._slots(served, raw), "2014-15")
        return original, raw, _achat_by_plot(s2c, eaci14_i)

    @staticmethod
    def _slots(served, raw):
        if "Derivation" not in served.columns:
            served = served.assign(Derivation=pd.NA)
        slot = _slots(served, raw)
        # A plot row whose quantity was a code is an application too (GH #2482, 2026-12-24):
        # its amount is missing, its row is served.
        slot["applied"] |= raw.groupby(["i", "input"])["coded_plot"].max()
        slot["recorded_no"] = slot["non"] & ~slot["oui"] & slot["applied"]
        return slot

    def test_the_read_blanks_exactly_the_decided_codes(self):
        """Decoded against native: ``get_dataframe`` blanks the decided codes of s2dq09a and
        s2dq09c and nothing else, and each decided code occurs in the file."""
        from lsms_library.local_tools import get_dataframe
        native = get_dataframe(str(ROOT / S2D), missing_codes=False)
        decoded = get_dataframe(str(ROOT / S2D))
        for variable, codes in S2D_DECISIONS.items():
            n = pd.to_numeric(native[variable], errors="coerce")
            d = pd.to_numeric(decoded[variable], errors="coerce")
            assert all(n.eq(c).any() for c in codes), variable
            want = n.mask(n.isin(codes))
            assert ((d == want) | (d.isna() & want.isna())).all(), variable

    def test_one_farm_level_row_per_household_input(self, frames):
        served, _, _ = frames
        farm = served[served["plot_id"].eq(FARM)]
        assert len(farm) > 0
        assert not farm.duplicated(["i", "input"]).any()
        assert farm["Quantity"].isna().all()
        assert set(farm["input"]) <= set(self.INORGANIC + self.ORGANIC)

    def test_no_plot_row_carries_the_household_purchase(self, frames):
        served, _, achat = frames
        plots = served[served["plot_id"].ne(FARM) & served["input"].ne("Seed")]
        assert plots["Quantity_purchased"].isna().all()
        assert plots["Value_purchased"].isna().all()
        assert plots["Unit_purchased"].isna().all()
        assert plots.loc[plots["input"].isin(self.INORGANIC), "Purchased"].isna().all()
        # An organic plot row's Purchased is its own acquisition answer, nothing else.
        organic = plots[plots["input"].isin(self.ORGANIC)]
        key = pd.MultiIndex.from_frame(organic[["i", "plot_id", "input"]].astype(str))
        want = achat.reindex(key)
        got = organic["Purchased"].astype("boolean").to_numpy()
        assert len(organic) and (pd.isna(got) == want.isna().to_numpy()).all()
        both = ~pd.isna(got)
        assert (got[both] == want.to_numpy()[both].astype(bool)).all()

    def test_no_pair_sum_is_itself_a_code(self, frames):
        _, raw, _ = frames
        per = raw.groupby(["i", "input"])["qty"].sum(min_count=1)
        assert not per.isin(CODES).any()

    def test_the_household_purchase_is_counted_once(self, frames):
        served, raw, _ = frames
        per = raw.groupby(["i", "input"])["qty"].sum(min_count=1)
        per = per.where(~per.isin(CODES))
        want = per.groupby(level="i").sum(min_count=1).dropna()
        plots = served[served["input"].ne("Seed")]
        got = plots.groupby("i")["Quantity_purchased"].sum(min_count=1).dropna()
        pd.testing.assert_series_equal(got.sort_index().astype(float), want.sort_index(),
                                       check_names=False, check_index_type=False)

    def test_each_purchase_is_its_line_masked_total(self, frames):
        served, raw, _ = frames
        slot = _keyed(self._slots(served, raw))
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm.index = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        bought = slot.index[slot["oui"].to_numpy()]
        # Every purchase is served, once, with the lines' total.
        assert set(bought) <= set(farm.index)
        want = slot.loc[bought, "qty"].where(~slot.loc[bought, "qty"].isin(CODES))
        got = farm.loc[bought, "Quantity_purchased"].astype(float)
        assert ((got == want) | (got.isna() & want.isna())).all()

    def test_the_value_paid_is_the_line_masked_total(self, frames):
        served, raw, _ = frames
        slot = _keyed(self._slots(served, raw))
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm.index = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        want = slot.loc[farm.index, "value"]
        got = farm["Value_purchased"].astype(float)
        assert ((got == want) | (got.isna() & want.isna())).all()
        assert not got.isin(VALUE_CODES_2014).any()

    def test_a_coded_value_line_adds_nothing(self, frames):
        """R1 of the round-3 review of PR #2260: a line valued 999,998 (10 carts of manure,
        bought) was served as paid.  A line whose s2dq09c is a decided code adds nothing to
        its pair's ``Value_purchased``; a pair with no other value line serves none."""
        served, raw, _ = frames
        native = pd.to_numeric(raw["s2dq09c"], errors="coerce")
        coded = raw[native.isin(VALUE_CODES_2014)]
        assert native.eq(999998).any() and len(coded)
        want = raw.groupby(["i", "input"])["value"].sum(min_count=1)
        keys = coded[["i", "input"]].drop_duplicates()
        want = want.reindex(pd.MultiIndex.from_frame(keys))
        want.index = pd.Index([f"{i}|{k}" for i, k in want.index])
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm.index = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        held = want.index.intersection(farm.index)
        assert len(held)
        got = farm.loc[held, "Value_purchased"].astype(float)
        assert ((got == want[held]) | (got.isna() & want[held].isna())).all()
        assert not farm["Value_purchased"].astype(float).isin(VALUE_CODES_2014).any()

    def test_the_unit_is_the_one_the_amount_lines_agree_on(self, frames):
        served, raw, _ = frames
        lines = raw[raw["qty"].notna()]
        agreed = lines.groupby(["i", "input"])["unit"].agg(
            lambda u: u.iloc[0] if u.notna().all() and u.nunique() == 1 else pd.NA)
        agreed.index = pd.Index([f"{i}|{k}" for i, k in agreed.index])
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm.index = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        want = agreed.reindex(farm.index)
        got = farm["Unit_purchased"]
        assert got.notna().any()
        # Through Mali's u table (ruling 3): 'Kg', not the file's 'Kilogramme', the
        # spelling the wave's plot rows serve as u.  s2d's unqualified 'Charretée' and its
        # 'Tonne' have no plot-row counterpart (the plot rows record donkey or ox carts);
        # that residual is recorded in Mali/_/CONTENTS.org.
        units = set(got.dropna())
        assert "Kg" in units and "Kilogramme" not in units
        plot_u = set(served.loc[served["plot_id"].ne(FARM), "u"].dropna().astype(str))
        assert "Kg" in plot_u and units - plot_u <= {"Charretée", "Tonne"}, units - plot_u
        assert (got.isna().to_numpy() == want.isna().to_numpy()).all()
        both = got.notna().to_numpy()
        assert (got[both].astype(str).to_numpy() == want[both].astype(str).to_numpy()).all()

    def test_served_purchased_is_the_purchase_answer(self, frames):
        served, raw, _ = frames
        slot = _keyed(self._slots(served, raw))
        farm = served[served["plot_id"].eq(FARM)].copy()
        farm["key"] = farm["i"].astype(str) + "|" + farm["input"].astype(str)
        joined = farm.merge(slot, left_on="key", right_index=True, how="left",
                            validate="one_to_one")
        assert joined["oui"].notna().all()
        purchased = joined["Purchased"]
        true, false = purchased.eq(True).fillna(False).to_numpy(), purchased.eq(False).fillna(False).to_numpy()
        assert true.any() and false.any()
        oui = joined["oui"].to_numpy(dtype=bool)
        no_answer = (~joined["oui"] & ~joined["non"]).to_numpy(dtype=bool)
        positive = joined["qty"].gt(0).fillna(False).to_numpy(dtype=bool)
        # True <=> an Oui line, or no answer on any line and a positive quantity bought
        # (ruling 2026-12-22); both kinds occur.
        assert (true == (oui | (no_answer & positive))).all()
        assert (true & no_answer).any()
        assert (joined.loc[false, "non"] & ~joined.loc[false, "oui"]).all()
        # Still NA: no answer and no positive quantity.  Served for a recorded 0, or because
        # the answer is 'Manquant': the line stays, with no quantity and no value (GH #2482).
        unanswered = purchased.isna().to_numpy()
        assert (unanswered == (no_answer & ~positive)).all()
        missing = raw.groupby(["i", "input"])["manquant"].max()
        missing = {f"{i}|{k}" for (i, k), m in missing.items() if m}
        empty = joined[unanswered & joined["qty"].isna().to_numpy()]
        assert joined.loc[unanswered, "qty"].dropna().eq(0).all()
        assert (int(unanswered.sum()), len(empty)) == (49, 30)
        assert missing <= set(joined["key"]) and set(empty["key"]) <= missing
        assert empty[["Quantity_purchased", "Value_purchased", "Unit_purchased"]].isna().all(axis=None)

    def test_a_recorded_no_is_served_where_the_input_was_applied(self, frames):
        served, raw, _ = frames
        slot = self._slots(served, raw)
        farm = served[served["plot_id"].eq(FARM)]
        no = farm[farm["Purchased"].eq(False).fillna(False)]
        got = set(map(tuple, no[["i", "input"]].astype(str).values))
        quantity = slot["qty"].where(~slot["qty"].isin(CODES)).notna()
        keep = slot["recorded_no"] | (slot["non"] & ~slot["oui"] & quantity)
        want = {(str(i), str(k)) for i, k in slot.index[keep.to_numpy()]}
        assert got == want and slot["recorded_no"].sum() > 0
        unapplied = slot["non"] & ~slot["oui"] & ~slot["applied"] & ~quantity
        keys = {(str(i), str(k)) for i, k in slot.index[unapplied.to_numpy()]}
        assert unapplied.sum() > 0 and not keys & got
