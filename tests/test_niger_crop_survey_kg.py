"""GH #1436, option (A): Niger's own harvest kilograms on ``crop_production``.

``Quantity_kg`` is a total for the line, in three waves of four: 2011-12 ``as02eq07c``
and, for section 3E, ``as03eq09c`` x ``as03eq06``; 2014-15 ``AS02EQ07C``; 2021-22
``s16cq16c``, an "Estimation" that carries a registered key.  2018-19's ``s16cq16c`` is the
sold state. GH #1555 borrows the food NSU Tiya weight for 2018-19 Tia of Grain
only. ``TestRules`` and ``TestDeclared`` need no microdata.  ``TestServed`` does
(``requires_s3``); its oracle reads the ``.dta`` files and imports nothing from ``Niger/_/``.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import MULTI_SEP, records_for, resolve_callable
from lsms_library.paths import countries_root
from lsms_library.transformations import KG_FACTOR_LAYERS, harvest_kg, harvest_kg_factors, yield_kg
from lsms_library.yaml_utils import load_yaml

COUNTRY = "Niger"
TABLE = "crop_production"
ESTIMATE = "Niger::crop_production::survey-kg-estimate"
TIA = "Niger::crop_production::tia-grain-nsu"
TOTAL = "Niger::crop_production::dry-season-cycle-total"
RAINY_2011 = "NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta"
DRY_2011 = "NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta"
FILE_2014 = "NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta"
FILE_2018 = "s16c_me_ner2018.dta"
NSU = "ehcvm_nsu_ner2021.dta"
FILE_2021 = "s16c_me_ner2021.dta"
ROOT = countries_root() / COUNTRY


@pytest.fixture(scope="module")
def niger():
    record = records_for(COUNTRY, TABLE)[ESTIMATE]
    resolve_callable(record["function"])
    import sys
    return sys.modules[resolve_callable(record["function"]).__module__]


class TestRules:
    def test_tia_requires_the_native_unit_state_quantity_and_weight(self):
        derive = records_for(COUNTRY, TABLE)[TIA].resolve()
        rows = pd.DataFrame({
            "s16cq12a": [2.] * 6 + [0., -1., None, np.inf, 2., 2.],
            "s16cq12b_label": ["Tia", "Tia", "Tia", "Tia", "Tiya", "Botte"] + ["Tia"] * 6,
            "s16cq12c_label": ["Grain", "Décortiqué", "Non-décortiqué", None] + ["Grain"] * 8,
            "nsu_kg_per_unit": [3.] * 10 + [None, 0.],
            "condition": "shelled",
            "s16cq16c": 2,  # sold state, separate from the harvest
        })
        got = derive(rows)
        assert got.iloc[0] == 6 and got.iloc[1:].isna().all()

    def test_tia_size_priority_precedes_the_product_median(self):
        import sys
        wave = sys.modules[records_for(COUNTRY, TABLE)[TIA].resolve().__module__]
        table = pd.DataFrame([
            (10, 512, 6, 2018, 1000), (10, 512, 6, 2021, 2000),
            (10, 512, 6, 2021, 4000), (10, 512, 6, 2022, 0),
            (10, 512, 0, 2021, 9000), (10, 512, 2, 2021, 7000),
            (20, 512, 0, 2018, 4000), (20, 512, 2, 2021, 1000),
            (30, 512, 2, 2018, 5000), (30, 512, 1, 2021, 1000),
            (40, 512, 1, 2018, 1000), (40, 512, 3, 2018, 3000),
            (41, 512, 6, 2018, 10000),
            (50, 110, 6, 2018, 11000), (51, 512, 6, 2018, 2500),
        ], columns=["produit", "unite", "taille", "annee", "mu"])
        crops = {1: "Mil", 2: "Sorgho", 3: "Fonio", 4: "Gombo", 5: "Maïs", 6: "Absent"}
        products = {10: "Mil", 20: "Sorgho", 30: "Fonio", 40: "Gombo",
                    41: "Gombo", 50: "Maïs", 51: "Maïs en grain"}
        food = pd.DataFrame({"Original Label": ["Maïs"], "Preferred Label": ["Maïs en grain"]})
        got = wave._tia_weights(table, crops, products, food)
        assert got.loc[[1, 2, 3, 4], "nsu_kg_per_unit"].tolist() == [3., 4., 5., 6.]
        assert got.loc[4, "nsu_products"] == (40, 41)
        # A direct product match without a Tiya weighing stays visible and
        # cannot fall through to a harmonized product with a weighing.
        assert got.loc[5, "nsu_join"] == "label" and pd.isna(got.loc[5, "nsu_kg_per_unit"])
        assert 6 not in got.index
        other_unit = wave._tia_weights(table[table["unite"] != 512], crops, products, food)
        assert other_unit["nsu_kg_per_unit"].isna().all()

    def test_the_estimate_is_the_identity(self, niger):
        got = niger.derive_survey_kg_estimate(pd.Series([2.5, None, 0.0]))
        assert got.dtype == "float64"
        assert got.iloc[0] == 2.5 and np.isnan(got.iloc[1]) and got.iloc[2] == 0.0

    def test_the_stamp_is_where_a_value_is(self, niger):
        frame = pd.DataFrame({"Quantity_kg": pd.array([1.0, None, 0.0], dtype="Float64")})
        got = niger.stamp_survey_kg_estimate(frame)
        assert got.dtype == "string"
        assert got.tolist()[0] == ESTIMATE and pd.isna(got.tolist()[1]) and got.tolist()[2] == ESTIMATE

    def test_the_stamp_appends_to_a_key_already_there(self, niger):
        """Another key on this wave's rows must survive, whichever stamp runs second."""
        other = "Niger::crop_production::another-key"
        frame = pd.DataFrame({"Quantity_kg": pd.array([1.0, None, 2.0], dtype="Float64"),
                              "Derivation": pd.array([other, other, pd.NA], dtype="string")})
        got = niger.stamp_survey_kg_estimate(frame).tolist()
        assert got[0] == MULTI_SEP.join(sorted((other, ESTIMATE)))
        assert got[1] == other
        assert got[2] == ESTIMATE

    def test_the_tail_keeps_the_column_and_supplies_it(self, niger):
        frame = pd.DataFrame({"i": ["1"], "plot_id": ["1_1"], "crop": ["Mil"], "u": ["Tiya"],
                              "Quantity": [4.0], "Quantity_sold": [1.0], "Value_sold": [5.0],
                              "Quantity_kg": [10.0]})
        got = niger._finish_crop_production(frame, "2011-12")["Quantity_kg"]
        assert got.dtype == "Float64" and got.tolist() == [10.0]
        got = niger._finish_crop_production(frame.drop(columns="Quantity_kg"), "2018-19")["Quantity_kg"]
        assert got.dtype == "Float64" and got.isna().all()

    def test_a_zero_beside_a_positive_harvest_is_no_answer(self, niger):
        frame = pd.DataFrame({"i": ["1", "2", "3"], "plot_id": ["1_1"] * 3, "crop": ["Mil"] * 3,
                              "u": ["Tiya"] * 3, "Quantity": [4.0, 0.0, None],
                              "Quantity_sold": [None] * 3, "Value_sold": [None] * 3,
                              "Quantity_kg": [0.0, 0.0, 0.0]})
        got = niger._finish_crop_production(frame, "2014-15").reset_index().set_index("i")["Quantity_kg"]
        assert pd.isna(got["1"])
        assert got["2"] == 0.0 and got["3"] == 0.0

    def test_a_kilogram_total_takes_the_cycle_product_and_keeps_its_zero(self, niger):
        got = niger.derive_dry_season_cycle_total(pd.Series([50.0, 0.0, None, 7.0]),
                                                  pd.Series([2, 3, 2, 0]))
        assert got.iloc[0] == 100.0 and got.iloc[1] == 0.0
        assert np.isnan(got.iloc[2]) and np.isnan(got.iloc[3])


class TestDeclared:
    def test_tia_discloses_partial_coverage_and_post_selection(self):
        record = records_for(COUNTRY, TABLE)[TIA]
        assert list(record.waves) == ["2018-19"] and list(record.columns) == ["Quantity_kg"]
        assert {"s16cq04", "s16cq12a", "s16cq12b", "s16cq12c", "mu", "annee"} <= set(record.raw_variables)
        assert "partial" in record.rule
        assert "post-selection" in str(record.assumptions)
        assert "modelling-choice" in record.bases
        with pytest.raises(ValueError, match="2018-19"):
            record.resolve("inputs")("2021-22")

    def test_nsu_sidecar_moves_the_2018_harvest_hash_and_its_parent(self, monkeypatch):
        from lsms_library import country
        c = country.Country(COUNTRY, preload_panel_ids=False)
        source = (ROOT / "2021-22" / "Data" / NSU).resolve()
        fingerprint = country.source_fingerprint
        assert fingerprint(source).startswith("dvc:")
        before = {wave: c[wave]._input_hash(TABLE) for wave in c.waves}
        parent = c._table_cache_hash(TABLE, c.waves)

        def changed(path):
            return fingerprint(path) + (":changed" if path.resolve() == source else "")

        monkeypatch.setattr(country, "source_fingerprint", changed)
        assert {wave for wave in c.waves if c[wave]._input_hash(TABLE) != before[wave]} == {"2018-19"}
        assert c._table_cache_hash(TABLE, c.waves) != parent

    def test_the_column_is_optional_and_never_an_index_level(self):
        entry = load_yaml(ROOT / "_" / "data_scheme.yml")["Data Scheme"][TABLE]
        assert entry["Quantity_kg"] == {"type": "float", "optional": True}
        assert "Quantity_kg" not in entry["index"]

    def test_the_estimate_is_registered_for_its_wave(self):
        record = records_for(COUNTRY, TABLE)[ESTIMATE]
        assert list(record["waves"]) == ["2021-22"]
        assert list(record["columns"]) == ["Quantity_kg"]
        assert callable(resolve_callable(record["inputs"]))
        assert "s16cq16c" in record["raw_variables"]
        assert "Estimation" in str(record["assumptions"])

    def test_the_cycle_product_names_the_kilograms(self):
        record = records_for(COUNTRY, TABLE)[TOTAL]
        assert "Quantity_kg" in record["columns"]
        assert "as03eq09c" in record["raw_variables"]

    def test_no_wave_turns_the_total_into_a_factor(self):
        """The ruling: line totals are served as totals, never as ``KgFactor``."""
        entry = load_yaml(ROOT / "_" / "data_scheme.yml")["Data Scheme"][TABLE]
        assert "KgFactor" not in entry
        for wave in ("2011-12", "2014-15", "2018-19", "2021-22"):
            assert "KgFactor" not in (ROOT / wave / "_" / "crop_production.py").read_text(encoding="utf-8")


def _read(wave, name, **kw):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(ROOT / wave / "Data" / name), **kw)


def _numeric(frame, name):
    return pd.to_numeric(frame[name], errors="coerce").astype("float64")


def _id(series):
    return series.map(lambda x: str(int(x)) if pd.notna(x) else "")


def _plot(frame, field, parcel):
    return _id(frame[field]) + "_" + _id(frame[parcel])


@pytest.fixture(scope="module")
def built():
    # No skip on a failed build: TestServed is `requires_s3`.
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        country = ll.Country(COUNTRY)
        df = country.crop_production()
    return country, df


def _wave(built, wave):
    return built[1].xs(wave, level="t").reset_index()


def _totals(served):
    return served.astype({"Quantity_kg": "float64"})


def _tia_source():
    """Read 16C and NSU by code, independent of the build and EHCVM helpers."""
    raw = _read("2018-19", FILE_2018, convert_categoricals=False)
    tia = raw[raw["s16cq12a"].gt(0) & raw["s16cq12b"].eq(8)]
    assert tia["s16cq12c"].value_counts().to_dict() == {1: 62, 2: 2611, 3: 1263, 4: 192, 5: 39}
    grain = tia[tia["s16cq12c"].eq(2)].copy()
    assert grain["s16cq12a"].sum() == 81900
    # The held harvest's crop codes -> served names and NSU produit numbers.
    names = {1: "Mil", 2: "Sorgho", 3: "Riz Paddy", 4: "Maïs en grain", 5: "Souchet",
             7: "Fonio", 8: "Niébé/Haricots secs", 9: "Voandzou", 10: "Arachide",
             11: "Gombo frais", 12: "Oseille", 13: "Sésame", 37: "Haricot vert", 56: "Autre crop"}
    products = {1: 7, 2: 8, 4: 6, 7: 10, 8: 112, 11: 98, 13: 120, 37: 91}
    assert set(grain["s16cq04"]) == set(names)
    grain["i"] = "E_" + _id(grain["grappe"]) + "0" + _id(grain["menage"]).str.zfill(2)
    grain["plot_id"] = _plot(grain, "s16cq02", "s16cq03")
    grain["crop"] = grain["s16cq04"].map(names)

    table = _read("2021-22", NSU, convert_categoricals=False)
    factors = {}
    for crop, product in products.items():
        rows = table[table["produit"].eq(product) & table["unite"].eq(512) & table["mu"].gt(0)]
        weights = {}
        for size, part in rows.groupby("taille"):
            weights[size] = part.loc[part["annee"] == part["annee"].max(), "mu"].median() / 1000
        factors[crop] = next((weights[size] for size in (6, 0, 2) if size in weights),
                             np.median(list(weights.values())))
    grain["weight"] = grain["s16cq04"].map(factors)
    grain["kg"] = grain["s16cq12a"] * grain["weight"]
    assert grain.loc[grain["kg"].notna(), "s16cq12a"].sum() == 80602
    assert grain["kg"].count() == 2549 and grain["kg"].isna().sum() == 62
    result = grain.set_index(["i", "plot_id", "crop"]).sort_index()
    assert result.index.is_unique
    return result


@pytest.mark.requires_s3
class TestServed:
    def test_2011_12_rainy_is_as02eq07c_with_its_code_masked(self, built):
        raw = _read("2011-12", RAINY_2011, convert_categoricals=False, missing_codes=False)
        want = _numeric(raw, "as02eq07c").where(lambda s: s != 999999)
        assert int((_numeric(raw, "as02eq07c") == 999999).sum()) == 11
        key = pd.MultiIndex.from_arrays([_id(raw["hid"]),
                                         "reported:" + _id(raw["as02eq0"])], names=["i", "production_obs"])
        want = pd.Series(want.to_numpy(), index=key)
        got = _totals(_wave(built, "2011-12"))
        got = got[got["plot_id"] != "Farm-level"].set_index(["i", "production_obs"])["Quantity_kg"]
        pd.testing.assert_series_equal(got.sort_index(), want.reindex(got.index).sort_index(),
                                       check_names=False, check_index=False)
        assert np.isclose(float(got.sum()), float(want.sum()))

    def test_2011_12_dry_is_as03eq09c_times_the_cycles(self, built):
        raw = _read("2011-12", DRY_2011, convert_categoricals=False, missing_codes=False)
        raw = raw[~raw.duplicated()]
        per_cycle = _numeric(raw, "as03eq09c")
        harvest = _numeric(raw, "as03eq09a")
        assert int((per_cycle == 99999).sum()) == 42
        no_answer = (per_cycle == 0) & (harvest > 0)
        assert int(no_answer.sum()) == 74
        want = per_cycle.where((per_cycle != 99999) & ~no_answer) * _numeric(raw, "as03eq06")
        key = pd.MultiIndex.from_arrays([_id(raw["hid"]), "reported:3E:" + _id(raw["as03eq01"])],
                                        names=["i", "production_obs"])
        want = pd.Series(want.to_numpy(), index=key)
        got = _totals(_wave(built, "2011-12"))
        got = got[got["plot_id"] == "Farm-level"].set_index(["i", "production_obs"])["Quantity_kg"]
        pd.testing.assert_series_equal(got.sort_index(), want.reindex(got.index).sort_index(),
                                       check_names=False, check_index=False)
        # Neither a code nor a 0 kg for a positive harvest is served.
        assert float(got.max()) < 99999
        assert int((got == 0).sum()) == 0

    def test_2014_15_is_as02eq07c_with_both_its_codes_masked(self, built):
        raw = _read("2014-15", FILE_2014, convert_categoricals=False, missing_codes=False)
        recorded = _numeric(raw, "AS02EQ07C")
        assert int((recorded == 999999).sum()) == 23 and int((recorded == 999998).sum()) == 1
        no_answer = (recorded == 0) & (_numeric(raw, "AS02EQ07A") > 0)
        assert int(no_answer.sum()) == 101
        want = recorded.where(~recorded.isin([999999, 999998]) & ~no_answer)
        got = _totals(_wave(built, "2014-15"))["Quantity_kg"]
        assert int(got.notna().sum()) == int(want.notna().sum())
        assert np.isclose(float(got.sum()), float(want.sum()))
        assert float(got.max()) < 999998

    def test_2018_19_asks_no_kg_and_estimates_only_tia_of_grain(self, built):
        """The file asks no kilograms. Its s16cq16c is the sold state."""
        from lsms_library.data_access import get_data_file
        path = get_data_file(f"{COUNTRY}/2018-19/Data/s16c_me_ner2018.dta")
        with pd.io.stata.StataReader(str(path)) as reader:
            labels = reader.variable_labels()
        assert not [v for v, text in labels.items() if "kg" in text.lower().split()
                    or "kgs" in text.lower().split() or "UML en kg" in text]
        assert "Etat du produit" in labels["s16cq16c"]
        expected = _tia_source()
        served = _totals(_wave(built, "2018-19"))
        # GH #2203: a partial harvest also carries harvest-to-date, beside TIA or alone.
        keys = served["Derivation"].map(lambda d: set() if pd.isna(d) else set(d.split(MULTI_SEP)))
        keyed = keys.map(lambda k: TIA in k).astype(bool)
        assert keyed.sum() == 2549
        assert served.loc[~keyed, "Quantity_kg"].isna().all()
        assert keys.map(lambda k: k <= {TIA, "Niger::crop_production::harvest-to-date"}).all()
        assert served.loc[keyed, "condition_native"].eq("Grain").all()
        assert served.loc[keyed, "u"].eq("Tiya").all()
        got = served[keyed].set_index(expected.index.names).sort_index()
        assert got.index.is_unique
        pd.testing.assert_series_equal(got["Quantity_kg"], expected["kg"].dropna(),
                                       check_names=False, check_index_type=False, check_exact=True)
        # 36 directly reported metric lines retain their own rung. The total
        # is partial and includes no extrapolation to other Tia or Botte.
        wave = built[1].xs("2018-19", level="t", drop_level=False)
        factors = harvest_kg_factors(wave)
        assert factors["KgFactorSource"].value_counts().to_dict() == {
            "survey_kg": 2549, "metric": 36, "none": 11132}
        assert np.isclose(harvest_kg(wave)["Harvest_kg"].sum(), expected["kg"].sum() + 36695)
        other = built[1].drop(index="2018-19", level="t")
        assert not other["Derivation"].astype("string").str.contains(TIA, regex=False).any()

    def test_tia_inputs_replay_the_line_totals_and_show_the_unmatched_crops(self, built):
        country, _ = built
        source = _tia_source()
        rows = country.derivation_inputs(TIA).xs("2018-19", level="t").sort_index()
        fields = ["s16cq04", "s16cq12a", "s16cq12b", "s16cq12c"]
        pd.testing.assert_frame_equal(rows[fields], source[fields], check_index_type=False)
        assert rows["nsu_join"].value_counts().to_dict() == {"harmonized": 1544, "label": 1005}
        assert rows.loc[source["kg"].isna(), ["nsu_join", "nsu_products", "nsu_kg_per_unit"]].isna().all().all()
        pd.testing.assert_series_equal(rows["nsu_kg_per_unit"], source["weight"],
                                       check_index_type=False, check_names=False, check_exact=True)
        replay = country.derivations()[TIA].resolve()(rows)
        pd.testing.assert_series_equal(replay, source["kg"], check_index_type=False,
                                       check_names=False, check_exact=True)

    def test_no_positive_harvest_is_served_a_zero(self, built):
        _, df = built
        kg = df["Quantity_kg"].astype("float64").to_numpy()
        q = df["Quantity"].astype("float64").to_numpy()
        assert not ((kg == 0) & (q > 0)).any()
        assert harvest_kg_factors(df).attrs["kg_factor_sources"]["survey_kg_zero"] == 0

    def test_the_low_sacks_are_served_as_recorded(self, built):
        """38 rows at about 7 kg per 100 kg sack look wrong and are not trimmed."""
        raw = _read("2011-12", DRY_2011, convert_categoricals=True)
        num = _read("2011-12", DRY_2011, convert_categoricals=False)
        keep = ~num.duplicated().to_numpy()
        raw, num = raw[keep], num[keep]
        q, k, cycles = _numeric(num, "as03eq09a"), _numeric(num, "as03eq09c"), _numeric(num, "as03eq06")
        sack = (raw["as03eq09b"].astype("string").str.strip().str.lower().eq("sac de 100 kg")
                .fillna(False).to_numpy(dtype=bool))
        source = (sack & (k > 0).to_numpy() & (k != 99999).to_numpy()
                  & (q > 0).to_numpy() & ((k / q) < 20).to_numpy())
        got = _totals(_wave(built, "2011-12"))
        dry = got[got["plot_id"] == "Farm-level"]
        sacks = dry[dry["u"] == "Sac de 100 kg"].astype({"Quantity": "float64"})
        low = sacks[(sacks["Quantity_kg"] > 0) & (sacks["Quantity_kg"] / sacks["Quantity"] < 20)]
        assert len(low) == int(source.sum()) > 0
        assert np.isclose(float(low["Quantity_kg"].sum()), float((k * cycles).to_numpy()[source].sum()))

    def test_2021_22_is_s16cq16c_row_by_row(self, built):
        raw = _read("2021-22", FILE_2021, convert_categoricals=False)
        got = _totals(_wave(built, "2021-22"))
        # Only a row of s16c has a position.  A Farm-level row would hold no kilograms.
        lines = got["production_obs"].str.startswith("row:").fillna(False)
        assert got.loc[~lines, "Quantity_kg"].isna().all()
        got = got[lines]
        position = got["production_obs"].str.rsplit(":", n=1).str[-1].astype(int).to_numpy()
        want = _numeric(raw, "s16cq16c").to_numpy()[position]
        np.testing.assert_array_equal(got["Quantity_kg"].to_numpy(), want)

    def test_the_estimate_key_is_exactly_where_2021_22_has_a_total(self, built):
        got = _wave(built, "2021-22")
        keyed = got["Derivation"].astype("string").str.contains(ESTIMATE, regex=False).fillna(False)
        assert (keyed == got["Quantity_kg"].notna()).all()
        for wave in ("2011-12", "2014-15", "2018-19"):
            other = _wave(built, wave)["Derivation"].astype("string").fillna("")
            assert not other.str.contains(ESTIMATE, regex=False).any()

    def test_the_registered_inputs_join_to_the_served_rows(self, built):
        country, _ = built
        raw = country.derivation_inputs(ESTIMATE).reset_index()
        # The inputs are read natively; GH #2161 (maintainer ruling 2026-12-21)
        # decodes s16cq16c = 999 at the read, so that row serves no kilograms.
        assert "s16cq16c" in raw
        raw = raw[~raw["s16cq16c"].eq(999)]
        got = _wave(built, "2021-22")
        got = got[got["Quantity_kg"].notna()]
        on = ["i", "plot_id", "production_obs"]
        assert sorted(map(tuple, raw[on].to_numpy())) == sorted(map(tuple, got[on].to_numpy()))

    def test_a_tiya_is_exactly_2_5_on_most_2021_22_rows(self, built):
        """Why the key exists: the file's own ratio, and the column reproduces it."""
        raw = _read("2021-22", FILE_2021, convert_categoricals=True)
        tiya = raw["s16cq16b"].astype("string").str.strip().eq("Tiya")
        ratio = (_numeric(raw, "s16cq16c") / _numeric(raw, "s16cq16a"))[tiya].dropna().round(4)
        assert (ratio == 2.5).mean() > 0.5
        got = _totals(_wave(built, "2021-22"))
        served = got[(got["u"] == "Tiya") & (got["Quantity_kg"] > 0)]
        served = (served["Quantity_kg"] / served["Quantity"].astype("float64")).round(4)
        assert len(served) == len(ratio) and int((served == 2.5).sum()) == int((ratio == 2.5).sum())

    def test_a_harvest_kg_reader_can_see_the_estimate(self, built):
        country, df = built
        res = harvest_kg(df)
        assert res.attrs["derivations"]["Niger"][ESTIMATE]["rows"] == int(
            _wave(built, "2021-22")["Quantity_kg"].notna().sum())
        by_wave = res.attrs["survey_kg_rows_by_wave"]
        assert by_wave["2018-19"] == 2549 and by_wave["2021-22"] > 0
        assert res.attrs["derivations"]["Niger"][TIA]["rows"] == 2549
        assert sum(by_wave.values()) == harvest_kg_factors(df).attrs["kg_factor_sources"]["survey_kg"]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            yields = yield_kg(
                df, country.plot_features(), on="plot")
        assert yields.attrs["derivations"] == res.attrs["derivations"]
        assert yields.attrs["survey_kg_rows_by_wave"] == by_wave

    def test_the_off_label_screen_agrees_with_an_oracle_on_the_frame(self, built):
        """Report only: the count equals one taken by hand, and every named row is served."""
        _, df = built
        got = harvest_kg_factors(df)
        q, k = df["Quantity"].astype("float64"), df["Quantity_kg"].astype("float64")
        label = pd.Series(np.asarray(df.index.get_level_values("u")), index=df.index).map(
            {"Kg": 1.0, "Sac de 50 kg": 50.0, "Sac de 100 kg": 100.0, "Gramme": 0.001})
        ratio = (k / q / label).where((k > 0) & (q > 0))
        named = (ratio < 0.1) | (ratio > 10)
        record = got.attrs["survey_kg_off_label"]
        assert record["sized"] == int(ratio.notna().sum())
        assert record["low"] + record["high"] == int(named.sum())
        assert (got["kg_survey_off_label"].to_numpy() == named.to_numpy()).all()
        assert (got.loc[got["kg_survey_off_label"], "KgFactorSource"] == "survey_kg").all()

    def test_every_positive_total_is_served_by_the_rung(self, built):
        _, df = built
        factors = harvest_kg_factors(df)
        positive = df["Quantity_kg"].astype("float64").gt(0).to_numpy()
        assert (factors["KgFactorSource"].to_numpy()[positive] == "survey_kg").all()
        assert not (factors["KgFactorSource"].to_numpy()[~positive] == "survey_kg").any()
        counts = factors.attrs["kg_factor_sources"]
        assert sum(counts[layer] for layer in KG_FACTOR_LAYERS) == len(df)

    @pytest.mark.parametrize("wave", ["2011-12", "2014-15", "2018-19", "2021-22"])
    def test_harvest_kg_is_the_survey_where_it_speaks(self, built, wave):
        _, df = built
        got = df.xs(wave, level="t", drop_level=False)
        total = float(harvest_kg(got)["Harvest_kg"].sum())
        survey = got["Quantity_kg"].astype("float64")
        survey = float(survey[survey > 0].sum())
        rest = harvest_kg_factors(got)
        rest = rest[rest["KgFactorSource"] != "survey_kg"]
        qty = got["Quantity"].astype("float64").reindex(rest.index)
        assert np.isclose(total, survey + float((qty * rest["kg_per_unit"]).sum()))
