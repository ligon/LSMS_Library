"""``planned_crop_sales`` (GH #2209): the EHCVM's planned sale and expected price.

The first classes need no microdata: the ``Response`` rules (a stock kept for sale can have
no answer at all), what is refused, the build hash, and the registration.  The
``requires_s3`` classes build Burkina Faso, Mali and Niger, pin the counts of the guide and
of each ``CONTENTS.org``, compare the served amounts with a separate read of the raw files,
and take the issue's two cases through ``Feature()``: a planned sale with no actual sale,
and a planned and an actual sale in different units.
"""
from __future__ import annotations

import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library.planned_crop_sales as ps

ROOT = Path(__file__).resolve().parent.parent / "lsms_library"
INFO = yaml.safe_load((ROOT / "data_info.yml").read_text(encoding="utf-8"))
COLUMNS = INFO["Columns"]["planned_crop_sales"]
FILES = {
    ("Burkina_Faso", "2018-19"): "s16c_me_bfa2018.dta",
    ("Burkina_Faso", "2021-22"): "Panel/s16d_me_bfa2021.dta",
    ("Mali", "2018-19"): "s16c_me_mli2018.dta",
    ("Mali", "2021-22"): "s16d_me_mli2021.dta",
    ("Niger", "2018-19"): "s16c_me_ner2018.dta",
    ("Niger", "2021-22"): "s16d_me_ner2021.dta",
}
COUNTRIES = ("Burkina_Faso", "Mali", "Niger")


def _yaml(path):
    class _Loader(yaml.SafeLoader):
        pass
    _Loader.add_constructor("!make", lambda loader, node: {"__make__": True})
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_Loader)


# ---------------------------------------------------------------------------
# The rules
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("stock, plan, purpose, forecast, want", [
    (False, None, None, False, "no-stock"),
    (True, False, "seed", False, "no"),
    (True, False, "sale-for-other-needs", False, "no"),      # a No is a No
    (True, True, "own-consumption", True, "planned"),
    (True, True, "own-consumption", False, "planned"),       # Yes, amounts blank
    (True, None, "sale-for-other-needs", True, "planned"),   # the skip the form prints
    (True, None, "sale-at-higher-price", False, "sale-purpose-no-forecast"),
    (None, None, None, False, None),                         # says nothing: no row
])
def test_response(stock, plan, purpose, forecast, want):
    got = ps.responses([stock], [plan], [purpose], [forecast])[0]
    assert (pd.isna(got) if want is None else got == want)


@pytest.mark.parametrize("stock, plan, purpose, forecast", [
    (True, False, "seed", True),              # a forecast behind a No
    (True, None, "seed", False),              # unanswered, not kept for sale
    (True, None, None, False),
    (False, None, None, True),                # a forecast with no stock
    (None, True, None, False),
])
def test_an_answer_no_rule_covers_is_refused(stock, plan, purpose, forecast):
    with pytest.raises(ps.PlannedCropSalesError):
        ps.responses([stock], [plan], [purpose], [forecast])


def _records(**over):
    """Four s16d records: planned, planned with a code for a price, no, no stock."""
    num = pd.DataFrame({
        "grappe": [1, 1, 2, 3], "menage": [1, 1, 1, 1], "s16dq01": [1, 2, 1, 1],
        "s16dq12": [1, 1, 1, 2], "s16dq14": [2, 1, 4, np.nan],
        "s16dq15": [np.nan, 1, 2, np.nan], "s16dq16": [np.nan, np.nan, 3, np.nan],
        "s16dq17a": [5, np.nan, np.nan, np.nan], "s16dq17b": [1, 7, np.nan, np.nan],
        "s16dq17c": [2, 2, np.nan, np.nan], "s16dq18": [250, 9999, np.nan, np.nan]})
    for name, values in over.items():
        num[name] = values
    lab = num.astype(object).where(num.notna(), None)
    for name, table in (("s16dq12", {1: "Oui", 2: "Non"}), ("s16dq15", {1: "Oui", 2: "Non"}),
                        ("s16dq14", dict(enumerate(ps.PURPOSES, 1))),
                        ("s16dq16", dict(enumerate(ps.REASONS, 1))),
                        ("s16dq17b", {1: "Kg"}), ("s16dq17c", {2: "Grain"})):
        lab[name] = [table.get(v, v) for v in num[name]]
    lab["s16dq17b_autre"] = [None, "boîte", None, None]
    return lab, num


def _serve(lab, num, **kw):
    keys = pd.DataFrame({"t": "2021-22", "i": num["grappe"].astype(str) + num["menage"].astype(str),
                         "plot_id": ps.FARM_LEVEL, "crop": num["s16dq01"].astype(str)})
    return ps.planned_sales(
        keys, lab, num, ps.EHCVM2,
        units=lambda f: num[f].map({1: "Kg", 7: "Autre"}),
        conditions=lambda f: num[f].map({2: "shelled"}),
        condition_labels=lambda f: lab[f], **kw)


def test_rows_and_columns():
    out = _serve(*_records(), quantity_codes=(9999,), price_codes=(9999,))
    # No key on any record, so no Derivation column.
    assert list(out.columns) == [c for c in ps.COLUMNS if c != "Derivation"]
    assert out["Response"].tolist() == ["planned", "planned", "no", "no-stock"]
    # A No and a missing stock carry no quantity: never 0.
    assert out["Quantity_planned"].isna().tolist() == [False, True, True, True]
    assert out["Price_expected"].isna().tolist() == [False, True, True, True]
    assert out["Quantity_response"].fillna("-").tolist() == ["reported", "blank", "-", "-"]
    assert out["Price_response"].fillna("-").tolist() == ["reported", "coded", "-", "-"]
    assert out["u_native"].fillna("-").tolist() == ["Kg", "UML=7: boîte", "-", "-"]
    assert out["Stock_purpose"].fillna("-").tolist() == [
        "sale-at-higher-price", "own-consumption", "seed", "-"]
    assert out["Reason_not_selling"].fillna("-").tolist() == ["-", "-", "seed", "-"]


@pytest.mark.parametrize("left", ["s16dq17a", "s16dq17b", "s16dq17c", "s16dq18"])
def test_any_part_of_a_forecast_makes_a_blank_answer_a_plan(left):
    blank = {c: [np.nan] * 4 for c in ("s16dq17a", "s16dq17b", "s16dq17c", "s16dq18") if c != left}
    lab, num = _records(**blank)
    assert _serve(lab, num)["Response"].iloc[0] == "planned"


def test_a_code_is_a_price_where_the_round_declares_none():
    out = _serve(*_records())
    assert out["Price_expected"].iloc[1] == 9999 and out["Price_response"].iloc[1] == "reported"


def test_a_blank_stock_question_gets_no_row():
    lab, num = _records(s16dq12=[1, 1, 1, np.nan])
    assert len(_serve(lab, num)) == 3


def test_an_unknown_label_and_a_repeated_record_are_refused():
    lab, num = _records()
    lab.loc[0, "s16dq14"] = "Vente"
    with pytest.raises(ps.PlannedCropSalesError, match="s16dq14"):
        _serve(lab, num)
    lab, num = _records(s16dq01=[1, 1, 1, 1])
    with pytest.raises(ps.PlannedCropSalesError, match="twice"):
        _serve(lab, num)


def test_a_release_can_word_its_answers_differently():
    lab, num = _records()
    lab["s16dq12"] = lab["s16dq12"].map({"Oui": "Sim", "Non": "Não"})
    with pytest.raises(ps.PlannedCropSalesError, match="s16dq12"):
        _serve(lab, num)
    lab["s16dq15"] = lab["s16dq15"].map({"Oui": "Sim", "Non": "Não"})
    assert len(_serve(lab, num, yes_no={"Sim": True, "Não": False})) == 4


def _keys(num, **over):
    keys = pd.DataFrame({"t": "2021-22", "i": num["grappe"].astype(str), "plot_id": ps.FARM_LEVEL,
                         "crop": num["s16dq01"].astype(str)})
    return keys.assign(**over)


def _plain(keys, lab, num, questions=ps.EHCVM2):
    def column(field):
        return lab[field]
    return ps.planned_sales(keys, lab, num, questions, units=column, conditions=column,
                            condition_labels=column)


@pytest.mark.parametrize("level", ["t", "i", "crop"])
def test_a_blank_key_is_refused(level):
    lab, num = _records()
    keys = _keys(num)
    assert len(_plain(keys, lab, num)) == 4
    keys.loc[2, level] = None
    with pytest.raises(ps.PlannedCropSalesError, match="blank key"):
        _plain(keys, lab, num)


def test_keys_and_reads_that_do_not_line_up_are_refused():
    lab, num = _records()
    for keys, a, b in ((_keys(num).iloc[:3], lab, num),               # a key short
                       (_keys(num), lab.iloc[:3], num),               # a labelled row short
                       (_keys(num), lab, num.iloc[[1, 0, 2, 3]])):    # same rows, another order
        with pytest.raises(ps.PlannedCropSalesError, match="two reads differ"):
            _plain(keys, a, b)


@pytest.mark.parametrize("over, match", [
    ({"s16dq16": [1, np.nan, 3, np.nan]}, "reason"),          # a reason on a plan
    ({"s16dq16": [np.nan, np.nan, 3, 1]}, "reason"),          # a reason with no stock
    ({"s16dq12": [1, 1, 1, np.nan], "s16dq16": [np.nan, np.nan, 3, 1]}, "reason"),  # stock blank
    ({"s16dq17a": [0, np.nan, np.nan, np.nan]}, "zero or less"),
    ({"s16dq17a": [-5, np.nan, np.nan, np.nan]}, "zero or less"),
    ({"s16dq18": ["250 F", 9999, None, None]}, "not a number"),
])
def test_an_answer_no_file_holds_today_is_refused(over, match):
    lab, num = _records(**over)
    with pytest.raises(ps.PlannedCropSalesError, match=match):
        _plain(_keys(num), lab, num)


def test_other_questions_and_a_plot_in_2021_22_are_refused():
    lab, num = _records()
    with pytest.raises(ps.PlannedCropSalesError, match="unknown questions"):
        _plain(_keys(num), lab, num, ps.EHCVM2._replace(price="s16dq17a"))
    with pytest.raises(ps.PlannedCropSalesError, match="household and crop"):
        _plain(_keys(num, plot_id="1_1"), lab, num)


#: Module constants no build reads: the closed lists the schema tests compare.
LISTS_ONLY = {"RESPONSES", "AMOUNT_RESPONSES"}
CONSTANTS = sorted(n for n in vars(ps) if n.isupper() and n not in LISTS_ONLY)


def _edited(value):
    if isinstance(value, ps.Questions):
        return value._replace(price=value.price + "x")
    if isinstance(value, dict):
        first = next(iter(value))
        return {**value, first: not value[first] if isinstance(value[first], bool) else "edited"}
    return value + (("edited",) if isinstance(value, tuple) else "x")


class TestBuildHash:
    """A correction to a constant reaches a cached copy only if it moves the build hash
    (review of PR #2401, B2)."""

    HOOKS = {cell: ROOT / "countries" / cell[0] / cell[1] / "_" / "mapping.py" for cell in FILES}

    def _hashes(self):
        from lsms_library import _build_registry
        _build_registry.clear_caches()
        return {cell: _build_registry.framework_imports_fingerprint((str(path),))
                for cell, path in self.HOOKS.items()}

    def test_the_constants_are_all_here(self):
        assert {"EHCVM1", "EHCVM2", "YES_NO", "PURPOSES", "REASONS", "SALE_PURPOSES",
                "FARM_LEVEL"} <= set(CONSTANTS)

    @pytest.mark.parametrize("name", CONSTANTS)
    def test_an_edit_to_a_constant_moves_every_hook(self, name):
        before = self._hashes()
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(ps, name, _edited(getattr(ps, name)))
            after = self._hashes()
        assert [cell for cell in FILES if before[cell] == after[cell]] == []
        assert self._hashes() == before


class TestRepeats:
    """Niger 2021-22 repeats a record; 212 repeats differ in the amount consumed."""

    def _num(self, **over):
        _, num = _records()
        num = pd.concat([num, num.iloc[[3]]], ignore_index=True)
        num["s16dq02a"] = [1, 1, 1, 1, 2]
        for name, value in over.items():
            num.loc[4, name] = value
        return num

    def test_a_repeat_with_nothing_to_say_here_is_dropped(self):
        assert ps.one_record_per_crop(self._num(), ps.EHCVM2, "s16dq01").tolist() == [
            True, True, True, True, False]

    def test_an_exact_copy_of_a_forecast_is_dropped(self):
        num = self._num()
        num = pd.concat([num, num.iloc[[0]]], ignore_index=True)
        assert ps.one_record_per_crop(num, ps.EHCVM2, "s16dq01").sum() == 4

    @pytest.mark.parametrize("over", [
        {"s16dq12": 1}, {"s16dq14": 2}, {"s16dq15": 1}, {"s16dq17a": 3}, {"s16dq17b": 1},
        {"s16dq17c": 2}, {"s16dq18": 100}])
    def test_a_repeat_that_answers_stops_the_build(self, over):
        with pytest.raises(ps.PlannedCropSalesError, match="differ"):
            ps.one_record_per_crop(self._num(**over), ps.EHCVM2, "s16dq01")


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------

def test_vocabularies_are_closed_and_this_tables_own():
    def words(table, column):
        return set(INFO["Columns"][table][column]["spellings"])
    assert words("planned_crop_sales", "Response") == set(ps.RESPONSES)
    for column in ("Quantity_response", "Price_response"):
        assert words("planned_crop_sales", column) == set(ps.AMOUNT_RESPONSES)
    assert words("planned_crop_sales", "Stock_purpose") == set(ps.PURPOSES.values())
    assert words("planned_crop_sales", "Reason_not_selling") == set(ps.REASONS.values())
    note = COLUMNS["Response"]["note"]
    for other in ("crop_disposition", "farm_participation"):
        assert words(other, "Response") != set(ps.RESPONSES)
        assert other in note


def test_an_expected_price_shares_no_name_with_another_price():
    """The one money column is called what no other table calls anything."""
    from lsms_library.currency import _monetary_columns
    assert _monetary_columns("planned_crop_sales") == {"Price_expected"}
    for table, columns in INFO["Columns"].items():
        if table != "planned_crop_sales" and isinstance(columns, dict):
            assert not {"Price_expected", "Quantity_planned"} & set(columns), table
    assert not {"Price", "Quantity", "Value", "Sale_price", "Value_sold",
                "Quantity_sold"} & set(COLUMNS)


@pytest.mark.parametrize("country", COUNTRIES)
def test_scheme(country):
    scheme = _yaml(ROOT / "countries" / country / "_" / "data_scheme.yml")["Data Scheme"]
    entry = dict(scheme["planned_crop_sales"])
    assert entry.pop("index") == "(t, i, plot_id, crop)"
    # Derivation is never declared here (tests/test_derivations.py); only Burkina Faso serves it.
    assert set(entry) == set(ps.COLUMNS) - {"Derivation"} == set(COLUMNS) - {"Derivation"}
    assert INFO["Index Info"]["index_info"]["planned_crop_sales"] == "(t, v, i, plot_id, j)"


@pytest.mark.parametrize("country, wave", FILES)
def test_wave_block_declares_the_hooked_file(country, wave):
    folder = ROOT / "countries" / country / wave / "_"
    assert _yaml(folder / "data_info.yml")["planned_crop_sales"]["file"] == FILES[country, wave]
    assert Path(FILES[country, wave]).name in (folder / "mapping.py").read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# The three countries
# ---------------------------------------------------------------------------

#: (planned, no, no-stock, sale-purpose-no-forecast)
COUNTS = {
    ("Burkina_Faso", "2018-19"): (520, 6199, 8078, 262),
    ("Burkina_Faso", "2021-22"): (888, 4249, 1466, 0),
    ("Mali", "2018-19"): (211, 3135, 3968, 72),
    ("Mali", "2021-22"): (355, 2915, 1797, 1),
    ("Niger", "2018-19"): (71, 2756, 10435, 78),
    ("Niger", "2021-22"): (293, 4114, 4284, 0),
}
#: Planned rows without a usable amount: (quantity blank, price blank, price coded).
UNUSABLE = {("Burkina_Faso", "2021-22"): (14, 1, 16), ("Mali", "2018-19"): (1, 3, 0)}
#: The guide's screen for a "unit" price that looks like a total, kilogram rows:
#: (rows, above 2,000 FCFA, of these 50 to 2,000 once divided by the quantity).
TOTALS = {("Burkina_Faso", "2018-19"): (85, 58, 48), ("Burkina_Faso", "2021-22"): (116, 25, 16),
          ("Mali", "2018-19"): (40, 1, 1), ("Mali", "2021-22"): (150, 12, 9),
          ("Niger", "2018-19"): (0, 0, 0), ("Niger", "2021-22"): (16, 8, 7)}


def _quiet(fn):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return fn()


@pytest.fixture(scope="module")
def served():
    import lsms_library as ll
    cache = {}

    def get(country):
        if country not in cache:
            cache[country] = _quiet(lambda: ll.Country(country).planned_crop_sales())
        return cache[country]
    return get


@pytest.mark.requires_s3
@pytest.mark.parametrize("country, wave", FILES)
class TestServed:
    @pytest.fixture
    def rows(self, served, country, wave):
        return served(country).xs(wave, level="t", drop_level=False).reset_index()

    def test_counts(self, rows, country, wave):
        n = rows["Response"].value_counts()
        assert tuple(int(n.get(r, 0)) for r in ("planned", "no", "no-stock",
                                                "sale-purpose-no-forecast")) == COUNTS[country, wave]

    def test_amounts_only_on_a_plan(self, rows, country, wave):
        planned = rows["Response"].eq("planned")
        for amount, response in (("Quantity_planned", "Quantity_response"),
                                 ("Price_expected", "Price_response")):
            assert rows.loc[~planned, [amount, response]].isna().all().all()
            assert rows.loc[planned, response].notna().all()
            assert rows[amount].notna().equals(rows[response].eq("reported").fillna(False).astype(bool))
        assert rows.loc[~planned, ["u", "u_native", "condition"]].isna().all().all()
        assert rows.loc[planned, ["u", "u_native", "condition", "condition_native"]].notna().all().all()
        blank = (int(rows["Quantity_response"].eq("blank").sum()),
                 int(rows["Price_response"].eq("blank").sum()),
                 int(rows["Price_response"].eq("coded").sum()))
        assert blank == UNUSABLE.get((country, wave), (0, 0, 0))
        skipped = rows[rows["Response"].eq("sale-purpose-no-forecast")]
        assert skipped["Stock_purpose"].isin(ps.SALE_PURPOSES).all()

    def test_reporting_level(self, rows, country, wave):
        farm = rows["plot_id"].eq("Farm-level")
        assert farm.all() if wave == "2021-22" else not farm.any()

    def test_amounts_are_the_files_own(self, rows, country, wave):
        """A read of the raw file that shares nothing with the hook: each cluster's
        forecast amounts, with the 9999 prices blanked in Burkina Faso 2021-22 only."""
        from lsms_library.local_tools import get_dataframe
        from lsms_library.paths import countries_root
        raw = _quiet(lambda: get_dataframe(
            str(countries_root() / country / wave / "Data" / FILES[country, wave]),
            convert_categoricals=False))
        q, p, crop, stem = (("s16cq26", "s16cq27", "s16cq04", "s16cq26") if wave == "2018-19"
                            else ("s16dq17", "s16dq18", "s16dq01", "s16dq17"))
        raw = raw.drop_duplicates()
        raw = raw[raw[[q + "a", q + "b", q + "c", p]].notna().any(axis=1) & raw[crop].notna()]
        planned = rows[rows["Response"].eq("planned")]
        assert set(rows["source_variable"]) == {stem}
        if (country, wave) == ("Burkina_Faso", "2021-22"):
            code = raw[p].eq(9999)
            assert int(code.sum()) == 16 and int(raw.loc[code, q + "a"].isna().sum()) == 13
            raw[p] = raw[p].mask(code)

        def triples(frame, *columns):
            values = frame[list(columns)].astype("float64").fillna(-1).to_numpy()
            return sorted(map(tuple, values))
        planned = planned.reset_index()
        cluster = next(c for c in raw if c.lower() == "grappe")
        assert (triples(planned, "v", "Quantity_planned", "Price_expected")
                == triples(raw, cluster, q + "a", p))

    def test_totals_screen_of_the_guide(self, rows, country, wave):
        kg = rows[rows["Price_response"].eq("reported") & rows["u"].eq("Kg")]
        price = kg["Price_expected"].astype("float64")
        per_unit = price / kg["Quantity_planned"].astype("float64")
        high = price > 2000
        assert (len(kg), int(high.sum()),
                int((high & per_unit.between(50, 2000)).sum())) == TOTALS[country, wave]


@pytest.mark.requires_s3
def test_mali_2021_22_forecasts_behind_a_blank_answer(served):
    """Seven households, one crop: the yes/no is blank, the forecast is there."""
    d = served("Mali").xs("2021-22", level="t").reset_index()
    assert int((d["Response"].eq("planned")).sum()) == 348 + 7


#: 2018-19 stocks kept for sale, from the raw file: (vague, purpose) -> (said yes, said no,
#: no answer to any plan question).  Purpose 2 is a higher price, 3 other needs.
KEPT_FOR_SALE = {
    "Burkina_Faso": {(1, 2): (30, 10, 0), (1, 3): (52, 14, 0),
                     (2, 2): (224, 21, 0), (2, 3): (0, 0, 262)},
    "Mali": {(1, 2): (35, 3, 0), (1, 3): (27, 9, 0), (2, 2): (29, 6, 0), (2, 3): (0, 0, 72)},
    "Niger": {(1, 2): (3, 0, 0), (1, 3): (0, 0, 13), (2, 2): (22, 2, 0), (2, 3): (0, 0, 65)},
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("country", COUNTRIES)
def test_the_unanswered_stocks_are_whole_vagues_of_one_purpose(country):
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    raw = _quiet(lambda: get_dataframe(
        str(countries_root() / country / "2018-19" / "Data" / FILES[country, "2018-19"]),
        convert_categoricals=False, missing_codes=False))
    kept = raw[raw["s16cq21"].eq(1) & raw["s16cq23"].isin([2, 3])]
    blank = kept[["s16cq24", "s16cq25", "s16cq26a", "s16cq26b", "s16cq26c", "s16cq27"]
                 ].isna().all(axis=1)
    said = pd.DataFrame({"yes": kept["s16cq24"].eq(1), "no": kept["s16cq24"].eq(2), "none": blank})
    assert said.sum(axis=1).eq(1).all()
    got = {(int(v), int(p)): tuple(int(n) for n in d.sum())
           for (v, p), d in said.groupby([kept["vague"], kept["s16cq23"]])}
    assert got == KEPT_FOR_SALE[country]
    assert sum(none for *_, none in got.values()) == COUNTS[country, "2018-19"][3]


@pytest.mark.requires_s3
def test_niger_2021_22_reads_the_states_of_its_own_round(served):
    """The two rounds number the crop states differently, and one plan shows it."""
    d = served("Niger").xs("2021-22", level="t")
    # code 3 is "na" here and "Décortiqué" (shelled) in 2018-19
    assert list(d.loc[d["condition_native"].eq("na"), "condition"]) == ["shell_not_applicable"]


@pytest.mark.requires_s3
def test_burkina_crop_label_key_joins_its_inputs(served):
    import lsms_library as ll
    key = "Burkina_Faso::planned_crop_sales::crop-code-from-roster-text"
    d = served("Burkina_Faso")
    keyed = d[d["Derivation"].notna()]
    assert set(keyed["Derivation"]) == {key} and len(keyed) == 105
    levels = ["t", "i", "plot_id", "crop"]
    inputs = _quiet(lambda: ll.Country("Burkina_Faso").derivation_inputs(key))
    assert len(inputs) == len(keyed)
    have = keyed.reset_index().set_index(levels).index
    assert have.sort_values().equals(inputs.reset_index().set_index(levels).index.sort_values())


#: One plan with no sale of the crop, and one planned in a unit it was not sold in:
#: (t, i, plot_id, j) -> (planned unit, sold unit or None).
CASES = {
    "Burkina_Faso": {("2018-19", "62015", "1_2", "Niébé"): ("Plat yorouba", None),
                     ("2018-19", "163041", "4_1", "Maïs"): ("Sac gros", "Plat yorouba")},
    "Mali": {("2018-19", "1007", "1_1", "Maïs"): ("Sac (100 Kg)", None),
             ("2018-19", "453011", "1_3", "Maïs"): ("Cart (donkey)", "Sac (100 Kg)")},
    "Niger": {("2018-19", "E_47008", "1_2", "Blé"): ("Sac Moyen", None),
              ("2018-19", "E_74008", "1_1", "Sésame"): ("Tiya", "Gros sac")},
}


@pytest.mark.requires_s3
class TestFeature:
    @pytest.fixture(scope="class")
    def frames(self):
        import lsms_library as ll
        return {t: _quiet(lambda t=t: ll.Feature(t)(list(COUNTRIES)))
                for t in ("planned_crop_sales", "crop_production")}

    def test_index(self, frames):
        d = frames["planned_crop_sales"]
        assert list(d.index.names) == ["country", "t", "v", "i", "plot_id", "j", "currency"]
        assert d.index.is_unique and set(d.index.get_level_values("currency")) == {"XOF"}
        assert not d.index.to_frame().isna().any().any()
        want = {c: sum(sum(n) for (k, _), n in COUNTS.items() if k == c) for c in COUNTRIES}
        assert d.groupby(level="country").size().to_dict() == want
        assert set(d["Response"]) == set(ps.RESPONSES)

    @pytest.mark.parametrize("country", COUNTRIES)
    def test_the_issues_two_cases(self, frames, country):
        """The plan has its own row, unit and amounts; the harvest line keeps its own
        harvest and sale and gains nothing from the plan."""
        level = ["t", "i", "plot_id", "j"]
        plans = frames["planned_crop_sales"].loc[country].reset_index().set_index(level).sort_index()
        crops = frames["crop_production"].loc[country].reset_index().set_index(level).sort_index()
        assert not {"Quantity_planned", "Price_expected"} & set(crops.columns)
        for key, (unit, sold_in) in CASES[country].items():
            plan, line = plans.loc[[key]].iloc[0], crops.loc[[key]].iloc[0]
            assert plan["Response"] == "planned" and plan["u"] == unit
            assert plan["Quantity_planned"] > 0 and plan["Price_expected"] > 0
            if sold_in is None and country == "Mali":
                # GH #2847 (rulings of 2026-12-31): this line answers "Non" to 16C.15,
                # so it is 0 sold to date, marked; the plan beside it is the sale to come.
                assert line["Quantity_sold"] == 0 and line["Value_sold"] == 0
                assert line["Sale_response"] == "gate-no" and pd.isna(line["Unit_sold"])
            elif sold_in is None:
                assert pd.isna(line["Quantity_sold"]) and pd.isna(line["Value_sold"])
            else:
                assert line["Quantity_sold"] > 0 and line["Unit_sold"] == sold_in != unit

    def test_parquet_round_trip(self, frames, tmp_path):
        path = tmp_path / "planned_crop_sales.parquet"
        frames["planned_crop_sales"].to_parquet(path)
        assert pd.read_parquet(path).equals(frames["planned_crop_sales"])
