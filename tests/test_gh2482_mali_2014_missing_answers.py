"""Mali EAC-I 2014-15 ``plot_inputs``: missing answers and seed payments (GH #2482).

The maintainer's rule for the round (2026-12-24, quoted in ``Mali/_/CONTENTS.org``): the
number codes and "Manquant" always mean missing, only that answer becomes missing, and the
line stays.  ``get_dataframe`` decodes the codes (``Mali/_/missing_codes.yml``); the script
reads "Manquant" as no answer and marks the lines, because ``plot_inputs_finalize`` drops a
row that records nothing.

What was spent on seed (``s1eq06``) is ``Value_purchased`` on the row of that seed.

``TestDecisions`` reads the config.  ``TestLines`` and ``TestSeedPayments`` (``requires_s3``)
compare the served table with the released files, read with ``missing_codes=False``.
"""
from __future__ import annotations

import sys
import warnings

import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

ROOT = countries_root() / "Mali"
SEED_FILE = "2014-15/Data/EACIS1E_p2.dta"
PLOT_FILE = "2014-15/Data/EACIS2C_p2.dta"
PURCHASE_FILE = "2014-15/Data/EACIS2D_p2.dta"
FARM = "Farm-level"
# As the files hold them, in single precision, and as one writes them.
SPELLED = {9999.0: 9999, 9999.900390625: 9999.9, 9999.7998046875: 9999.8,
           999.7999877929688: 999.8}
NOT_IN_THE_RULE = [99, 999]                 # blanked by plot_inputs_finalize, as before
# The type slots of the plot roster that hold a code, by served input label.
PLOT_SLOTS = {"Manure": "s2cq08a", "Compost": "s2cq14a", "Other organic": "s2cq20a",
              "Urea": "s2cq25a", "DAP": "s2cq25c", "NPK": "s2cq25e",
              "Other inorganic": "s2cq25g", "Other phytosanitary": "s2cq29g"}
#: input -> code -> lines of the file
LINES = {"Seed": {9999: 299, 9999.9: 81}, "Manure": {9999: 8, 9999.9: 19},
         "Compost": {9999: 3, 9999.9: 4}, "Other organic": {9999: 10, 9999.9: 13},
         "Urea": {9999: 5, 9999.9: 2}, "DAP": {9999: 1, 9999.8: 1, 9999.9: 3},
         "NPK": {9999: 2, 9999.8: 3, 9999.9: 1},
         "Other inorganic": {999.8: 1, 9999: 2, 9999.8: 2, 9999.9: 2},
         "Other phytosanitary": {9999: 1}}
OBTAINED = {"Manure": "s2cq07", "Compost": "s2cq13", "Other organic": "s2cq19"}


class TestDecisions:

    def test_the_quantities(self):
        variables = {**PLOT_SLOTS, "Seed": "s1eq05a"}
        got = {d.variable: d for d in mc.load_decisions(ROOT / "_" / mc.CURATED_FILE)
               if d.file in (SEED_FILE, PLOT_FILE) and d.variable != "s1eq06"}
        assert set(got) == set(variables.values())
        stored = {v: k for k, v in SPELLED.items()}
        for label, variable in variables.items():
            d = got[variable]
            assert set(d.codes) == {x for c in LINES[label] for x in (c, stored[c])}, variable
            assert d.file == (SEED_FILE if label == "Seed" else PLOT_FILE)
            assert d.tier == "B" and set(d.meanings) == {"missing"}, variable
            assert any(e["kind"] == "issue" for e in d.evidence), variable

    def test_the_seed_payment(self):
        got = [d for d in mc.load_decisions(ROOT / "_" / mc.CURATED_FILE)
               if d.file == SEED_FILE and d.variable == "s1eq06"]
        assert sorted(tuple(d.codes) for d in got) == [(1, 2), (99999, 999998, 999999)]
        assert all(d.tier == "B" and set(d.meanings) == {"missing"} for d in got)

    def test_1_and_2_are_missing_in_the_seed_payment_only(self):
        """No document explains them, and they are not in the rule for the round."""
        others = [(d.file, d.variable) for d in mc.load_decisions(ROOT / "_" / mc.CURATED_FILE)
                  if {1, 2} & set(d.codes)]
        assert others == [(SEED_FILE, "s1eq06")]


@pytest.fixture(scope="module")
def frames():
    """``(served, seed lines, plot lines, purchase lines)`` of 2014-15, the lines natively."""
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served = ll.Country("Mali").plot_inputs(waves=["2014-15"]).reset_index()
    sys.path.insert(0, str(ROOT / "_"))
    try:
        from mali import eaci14_i
    finally:
        sys.path.remove(str(ROOT / "_"))

    def read(file, field=None, parcel=None):
        raw = get_dataframe(str(ROOT / file), missing_codes=False)
        raw = raw.assign(i=[str(eaci14_i(pd.Series([g, m])))
                            for g, m in zip(raw["grappe"], raw["menage"])])
        if field:
            raw["plot_id"] = (raw[field].astype("Int64").astype("string") + "_"
                              + raw[parcel].astype("Int64").astype("string"))
        return raw

    served["i"] = served["i"].astype(str)
    served["plot_id"] = served["plot_id"].astype(str)
    return (served, read(SEED_FILE, "s1eq01", "s1eq02"), read(PLOT_FILE, "s2cq01", "s2cq02"),
            read(PURCHASE_FILE))


def _text(column):
    return column.astype("string").str.strip()


@pytest.mark.requires_s3
class TestLines:

    def test_uncultivated_seed_lines_keep_their_blank_variety(self, frames):
        served, s1e, *_ = frames
        keys = ["i", "plot_id"]
        raw = s1e[s1e["s1eq04"].isna()]
        assert len(raw) == 35 and _text(raw["s1eq03b"]).eq("Non-Exploitée").all()
        assert raw[["s1eq05a", "s1eq05b", "s1eq06"]].isna().all().all()
        seed = served[served["input"].eq("Seed")]
        rows = seed[seed["crop"].eq("Non-Exploitée")]
        assert len(rows) == len(raw)
        assert set(map(tuple, rows[keys].values)) == set(map(tuple, raw[keys].values))
        assert rows["u"].eq("Unknown").all()
        assert rows[["Improved", "Quantity", "Value_purchased", "Purchased"]].isna().all().all()

    @pytest.mark.parametrize("column,label,count", [
        ("s2cq21", "Inorganic Fertilizer?", 129),
        ("s2cq26", "Phytosanitary products?", 33),
    ])
    def test_group_answers_keep_manquant_and_exclude_unasked(self, frames, column, label, count):
        served, _, s2c, _ = frames
        keys = ["i", "plot_id"]
        answer = _text(s2c[column])
        assert set(answer.dropna()) == {"Oui", "Non", "Manquant"}
        assert answer.isna().sum() == 210 and answer.eq("Manquant").sum() == count
        flags = answer.map({"Oui": True, "Non": False}).astype("boolean")
        # The repeated lines on five plots have separate answers. Any Yes wins.
        want = s2c.assign(Applied=flags).loc[answer.notna()].groupby(keys)["Applied"].max()
        rows = served[served["input"].eq(label)].set_index(keys, verify_integrity=True)
        assert rows["Applied"].isna().sum() == count
        pd.testing.assert_series_equal(rows["Applied"].sort_index(), want.sort_index(),
                                       check_index_type=False)
        assert rows["u"].eq("Unknown").all() and rows["crop"].eq("(not crop-specific)").all()
        assert rows[["Quantity", "Improved", "Purchased", "Quantity_purchased",
                     "Unit_purchased", "Value_purchased"]].isna().all().all()

    def test_type_quantities_survive_an_unanswered_group_question(self, frames):
        served, _, s2c, _ = frames
        keys = ["i", "plot_id"]
        plots = s2c.set_index(keys)
        types = served[served["plot_id"].ne(FARM)].set_index(keys + ["input"])
        for question, stem, labels, counts in [
            ("s2cq21", "s2cq25", ["Urea", "DAP", "NPK", "Other inorganic"], (455, 42, 19)),
            ("s2cq26", "s2cq29", ["Pesticide", "Fungicide", "Herbicide", "Other phytosanitary"],
             (132, 0, 0)),
        ]:
            group = plots.loc[_text(plots[question]).eq("Manquant")]
            assert group.index.is_unique
            quantities = []
            for suffix, label in zip("aceg", labels):
                raw = group[stem + suffix].astype(float)
                want = raw.mask(raw.isin(list(SPELLED)))
                rows = types.xs(label, level="input").loc[group.index]
                assert rows["Applied"].isna().all()
                pd.testing.assert_series_equal(rows["Quantity"].astype(float), want,
                                               check_names=False, check_index_type=False)
                quantities.append(want)
            block = pd.concat(quantities)
            assert (block.eq(0).sum(), block.gt(0).sum(), block.isna().sum()) == counts

    @staticmethod
    def _slots(s1e, s2c):
        """``(input, lines, variable)`` of the nine quantities."""
        return [("Seed", s1e, "s1eq05a")] + [(k, s2c, v) for k, v in PLOT_SLOTS.items()]

    def _coded(self, s1e, s2c):
        """One row per coded line: household, plot, input and code."""
        rows = []
        for label, raw, variable in self._slots(s1e, s2c):
            code = pd.to_numeric(raw[variable], errors="coerce").map(SPELLED)
            rows.append(raw.loc[code.notna(), ["i", "plot_id"]].assign(
                input=label, code=code[code.notna()]))
        return pd.concat(rows, ignore_index=True)

    def test_the_lines_that_hold_a_code(self, frames):
        _, s1e, s2c, _ = frames
        coded = self._coded(s1e, s2c)
        got = {k: g["code"].value_counts().to_dict() for k, g in coded.groupby("input")}
        assert got == LINES and len(coded) == 463

    def test_no_code_is_served(self, frames):
        served, *_ = frames
        for column in ("Quantity", "Quantity_purchased"):
            amount = served[column].astype(float)
            assert not amount.isin([*SPELLED, *SPELLED.values()]).any(), column
        assert served["Quantity"].astype(float).max() == 8750

    def test_every_coded_line_keeps_its_row_without_an_amount(self, frames):
        """Counted per plot and input: a plot can plant several coded crops."""
        served, s1e, s2c, _ = frames
        want = self._coded(s1e, s2c)[["i", "plot_id", "input"]].value_counts()
        empty = served[served["Quantity"].isna()]
        got = empty[["i", "plot_id", "input"]].value_counts().reindex(want.index).fillna(0)
        assert (got >= want).all(), got[got < want]
        # A plot has one line per type of input, so one empty row, exactly.
        plot = want[want.index.get_level_values("input") != "Seed"]
        assert (got[plot.index] == plot).all() and plot.eq(1).all() and len(plot) == 83
        # Every line of the seed roster has its row; three plots list one crop twice or more.
        assert (served["input"].eq("Seed").sum()
                == len(s1e.drop_duplicates(["i", "plot_id", "s1eq03b"])) == 10014)

    def test_the_other_amounts_are_the_recorded_ones(self, frames):
        """Household by household, the served plot amounts sum to the recorded lines."""
        served, s1e, s2c, _ = frames
        for label, raw, column in self._slots(s1e, s2c):
            amount = pd.to_numeric(raw[column], errors="coerce")
            amount = amount.where(~amount.isin([*NOT_IN_THE_RULE, *SPELLED]))
            want = amount.groupby(raw["i"]).sum(min_count=1).dropna()
            rows = served[served["input"].eq(label) & served["plot_id"].ne(FARM)]
            got = rows["Quantity"].astype(float).groupby(rows["i"]).sum(min_count=1).dropna()
            pd.testing.assert_series_equal(got.sort_index(), want.sort_index(),
                                           check_names=False, check_index_type=False)

    def test_99_and_999_are_left_as_they_were(self, frames):
        """Not in the rule: an amount of 99 or 999 with nothing else recorded has no row."""
        served, _, s2c, _ = frames
        have = set(map(tuple, served[["i", "plot_id", "input"]].astype(str).values))
        found = {}
        for label, column in PLOT_SLOTS.items():
            lines = s2c[pd.to_numeric(s2c[column], errors="coerce").isin(NOT_IN_THE_RULE)]
            assert not {(i, p, label) for i, p in zip(lines["i"], lines["plot_id"])} & have
            found[label] = len(lines)
        assert {k: n for k, n in found.items() if n} == {
            "Manure": 4, "Urea": 1, "Other phytosanitary": 1}

    def test_manquant_is_not_a_no(self, frames):
        """How a plot's manure, compost or other organic fertilizer was obtained: "Achat" is
        bought, another answer is not bought, "Manquant" is no answer.  It stays no answer
        where the purchase file says that the household bought the input."""
        served, _, s2c, s2d = frames
        rows = served[served["plot_id"].ne(FARM)].set_index(["i", "plot_id", "input"])
        bought = served[served["plot_id"].eq(FARM) & served["Purchased"].eq(True).fillna(False)]
        bought = set(zip(bought["i"], bought["input"]))
        lines, beside = {}, {}
        for label, column in OBTAINED.items():
            answer = _text(s2c[column])
            asked = s2c.assign(answer=answer)[answer.eq("Manquant").fillna(False)]
            keys = pd.MultiIndex.from_frame(asked[["i", "plot_id"]].assign(input=label))
            assert rows.loc[keys, "Purchased"].isna().all() and keys.is_unique
            lines[label] = len(keys)
            beside[label] = sum((i, label) in bought for i in asked["i"])
            other = s2c[answer.notna() & answer.ne("Manquant").fillna(False)
                        & ~pd.to_numeric(s2c[PLOT_SLOTS[label]]).isin(
                            NOT_IN_THE_RULE)]
            keys = pd.MultiIndex.from_frame(other[["i", "plot_id"]].assign(input=label))
            assert rows.loc[keys, "Purchased"].notna().all()
        assert lines == {"Manure": 156, "Compost": 45, "Other organic": 92}
        assert beside == {"Manure": 28, "Compost": 10, "Other organic": 10}

    def test_a_purchase_line_without_an_answer_keeps_its_row(self, frames):
        """s2d: 61 lines whose "did you buy" is "Manquant", all of an input the household
        used.  Each pair has its Farm-level row, bought unknown unless a line says more."""
        served, _, _, s2d = frames
        farm = served[served["plot_id"].eq(FARM)]
        kind = _text(s2d["s2dq01"]).str
        plant = ~(kind.startswith("Prod") | kind.contains("phyto")).fillna(False).astype(bool)
        lines = s2d[_text(s2d["s2dq08"]).eq("Manquant").fillna(False) & plant]
        assert len(lines) == 61 and _text(lines["s2dq02"]).eq("Oui").all()
        assert set(lines["i"]) <= set(farm["i"])
        empty = farm[farm["Purchased"].isna() & farm["Quantity_purchased"].isna()]
        gifts = empty["input"].isin(["Produits phytosanitaires", "Other phytosanitary"])
        assert gifts.sum() == 62
        assert empty.loc[gifts, ["Value_purchased", "Unit_purchased"]].isna().all(axis=None)
        empty = empty[~gifts]
        assert len(empty) == 31 and set(empty["i"]) <= set(lines["i"])
        assert empty["input"].astype("string").value_counts().to_dict() == {
            "Urea": 9, "DAP": 9, "NPK": 6, "Other inorganic": 4, "Complexe (céréale or coton)": 3}
        assert empty[["Value_purchased", "Unit_purchased"]].isna().all(axis=None)

    def test_a_coded_application_still_carries_the_household_no(self, frames):
        """A "did not buy" is served where the input was applied on some plot.  Three manure
        pairs have only a coded line; all three say manure was used on that plot (s2cq04)."""
        served, _, s2c, _ = frames
        manure = s2c[pd.to_numeric(s2c["s2cq08a"], errors="coerce").isin(SPELLED)]
        amounts = served[served["input"].eq("Manure") & served["plot_id"].ne(FARM)
                         & served["Quantity"].gt(0).fillna(False)]
        only_coded = set(manure["i"]) - set(amounts["i"])
        farm = served[served["input"].eq("Manure") & served["plot_id"].eq(FARM)
                      & served["Purchased"].eq(False).fillna(False)]
        held = only_coded & set(farm["i"])
        assert len(held) == 3
        used = manure[manure["i"].isin(held)]["s2cq04"].astype("string").str.strip()
        assert used.eq("Oui").all()


@pytest.mark.requires_s3
class TestSeedPayments:
    """``s1eq06``, "Combien avez vous dépensez pour l'achat des semences?"."""
    MISSING = {999999.0: 734, 999998.0: 13, 99999.0: 2, 1.0: 30, 2.0: 20}

    @staticmethod
    def _seed(served):
        return served[served["input"].eq("Seed")]

    def test_the_file(self, frames):
        _, s1e, _, _ = frames
        paid = pd.to_numeric(s1e["s1eq06"], errors="coerce")
        assert {k: int(paid.eq(k).sum()) for k in self.MISSING} == self.MISSING
        real = paid[paid.gt(0) & ~paid.isin(list(self.MISSING))]
        assert (len(s1e), int(paid.isna().sum()), int(paid.eq(0).sum())) == (10018, 35, 5808)
        assert (len(real), real.sum(), real.min(), real.max()) == (3376, 17345167, 6, 180000)

    def test_every_payment_is_served_once_on_its_own_row(self, frames):
        """Per household, plot and crop: the lines of the file added up, each once.  A 0 stays
        0, and a blank or a code stays missing."""
        served, s1e, _, _ = frames
        paid = pd.to_numeric(s1e["s1eq06"], errors="coerce")
        paid = paid.mask(paid.isin(list(self.MISSING)))
        want = paid.groupby([s1e["i"], s1e["plot_id"].astype(str), _text(s1e["s1eq03b"]).astype(str)]
                            ).sum(min_count=1)
        rows = self._seed(served)
        got = rows["Value_purchased"].astype(float)
        assert (int(got.gt(0).sum()), int(got.eq(0).sum()), int(got.isna().sum())) == (3373, 5807, 834)
        assert got.sum() == want.sum() == 17345167
        # The served crop is a harmonised label, so rows are compared by plot, sorted.
        by = [rows["i"], rows["plot_id"]]
        a = got.fillna(-1).groupby(by).agg(lambda s: tuple(sorted(s)))
        b = want.fillna(-1).groupby(level=[0, 1]).agg(lambda s: tuple(sorted(s)))
        b.index.names = a.index.names
        pd.testing.assert_series_equal(a.sort_index(), b.sort_index(), check_names=False,
                                       check_index_type=False)

    def test_repeated_lines_are_added_once_each(self, frames):
        served, s1e, *_ = frames
        rows = self._seed(served).set_index(["i", "plot_id"])
        paid = pd.to_numeric(s1e["s1eq06"], errors="coerce")
        paid = paid.mask(paid.isin(list(self.MISSING)))
        by_crop = paid.groupby([s1e["i"], s1e["plot_id"].astype(str), _text(s1e["s1eq03b"])])
        repeated = by_crop.sum(min_count=1)[by_crop.size().gt(1)]
        assert sorted(repeated.tolist()) == [0, 3000, 8500]
        for (home, plot, _), amount in repeated.items():
            on_plot = rows.loc[[(home, plot)], "Value_purchased"].astype(float)
            assert on_plot.eq(amount).sum() == 1

    def test_no_seed_row_says_how_much_was_bought(self, frames):
        """The amount beside the payment is what was used, so nothing here makes a price."""
        served, *_ = frames
        rows = self._seed(served)
        assert rows[["Purchased", "Quantity_purchased", "Unit_purchased"]].isna().all(axis=None)

    def test_the_household_purchases_are_as_before(self, frames):
        served, *_ = frames
        farm = served[served["plot_id"].eq(FARM)]
        assert farm["Value_purchased"].astype(float).sum() == 72570213
        plots = served[served["plot_id"].ne(FARM) & served["input"].ne("Seed")]
        assert plots["Value_purchased"].isna().all()
