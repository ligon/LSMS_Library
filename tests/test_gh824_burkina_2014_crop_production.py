"""GH #824 (a), ruling @ligon 2026-12-01: Burkina Faso 2014 (EMC) ``crop_production``.

"Approve the proposed source-only crop table for Burkina Faso 2014 (EMC), as measured on
2026-11-26."  The adapter is ``Burkina_Faso/2014/_/mapping.py::adapt_emc_crops`` and the
driver ``2014/_/crop_production.py``: one served row per recorded crop line (Y01 present)
of ``emc2014_agri_caracteristiques_cultures.dta``, every value as recorded.

``TestAdapter`` and ``TestDeclared`` need no microdata (invented frames).  ``TestServed``
reads the held crop file through ``get_dataframe`` as its oracle and imports nothing from
the wave's mapping or builder; it pins the ruling's measured counts.
"""
from __future__ import annotations

import importlib.util
import pathlib
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import records_for, resolve_callable
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


def _tests_conftest():
    path = pathlib.Path(__file__).with_name("conftest.py")
    spec = importlib.util.spec_from_file_location("lsms_tests_conftest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


requires_s3 = _tests_conftest().requires_s3

COUNTRY = "Burkina_Faso"
TABLE = "crop_production"
WAVE = "2014"
ROOT = countries_root() / COUNTRY
WAVE_DIR = ROOT / WAVE / "_"
SOURCE = "emc2014_agri_caracteristiques_cultures.dta"
KEY_TO_DATE = "Burkina_Faso::crop_production::harvest-to-date"
INDEX = ["t", "i", "plot_id", "crop", "u", "condition", "production_obs"]


@pytest.fixture(scope="module")
def mapping():
    spec = importlib.util.spec_from_file_location("bfa_2014_mapping_crops", WAVE_DIR / "mapping.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---------------------------------------------------------------------- invented

UNITS = {1: "Kilogramme", 3: "Plat Yoruba", 6: "Sac gros (100kg)", 7: "Autre"}
SERVED = {"Kilogramme": "Kg", "Plat Yoruba": "Plat yorouba"}


def _invented():
    """Seven rows of the crop file's shape: five lines and two cover-only rows.

    Line 0 and 1 repeat Y01/Y02 in one household (kept, distinct tokens); line 2 has a
    bare crop code 50 and a bare unit code 0; line 3 a blank crop and unit; line 4 is
    unfinished with a recorded harvest and a sale whose unit differs from the harvest's.
    """
    nan = np.nan
    codes = pd.DataFrame({
        "zd":     [7, 7, 7, 12, 12, 30, 31],
        "menage": [3, 3, 3, 105, 105, 1, 2],
        "A6":     [4, 4, 4, 0, 4, 4, 4],
        "Y00":    [3, 4, 4, 2, 2, nan, nan],
        "Y01":    [1, 1, 2, 1, 2, nan, nan],
        "Y02":    [1, 1, 2, 1, 1, nan, nan],
        "Y03":    [1, 2, 6, nan, 1, nan, nan],
        "Y04B":   [4, 4, 50, nan, 2, nan, nan],
        "Y07":    [1, 1, 1, nan, 2, nan, nan],
        "Y09A":   [12, 3, 99, 2, 4, nan, nan],
        "Y09B":   [6, 1, 0, nan, 3, nan, nan],
        "Y09C":   [100, 1, 120, nan, 3, nan, nan],
        "Y21":    [2, 2, 2, 2, 1, nan, nan],
        "Y22A":   [nan, nan, nan, nan, 2, nan, nan],
        "Y22B":   [nan, nan, nan, nan, 1, nan, nan],
        "Y22C":   [nan, nan, nan, nan, 1, nan, nan],
        "Y23":    [nan, nan, nan, nan, 500, nan, nan],
    })
    labelled = codes.copy().astype(object)
    labelled["Y04B"] = ["Ma\u00efs", "Ma\u00efs", 50.0, nan, "Sorgho", nan, nan]
    labelled["Y09B"] = [UNITS[6], UNITS[1], 0.0, nan, UNITS[3], nan, nan]
    labelled["Y22B"] = [nan, nan, nan, nan, UNITS[1], nan, nan]
    labelled["Y03"] = ["Pure", "Association de cultures", 6.0, nan, "Pure", nan, nan]
    labelled["Y07"] = ["Oui", "Oui", "Oui", nan, "Non", nan, nan]
    obs = pd.Series([f"row:dvc:test:{n}" for n in range(len(codes))])
    return labelled, codes, obs


def _adapt(mapping, labelled=None, codes=None, obs=None):
    if labelled is None:
        labelled, codes, obs = _invented()
    return mapping.adapt_emc_crops(
        labelled, codes, obs, crop_map={"Ma\u00efs": "Ma\u00efs", "Sorgho": "Sorgho"},
        served_units=lambda labels: np.array([SERVED.get(x, x) for x in labels], dtype=object))


class TestAdapter:
    def test_one_row_per_line_and_no_cover_row(self, mapping):
        got = _adapt(mapping)
        assert list(got.index.names) == INDEX
        assert len(got) == 5 and got.index.is_unique
        obs = got.index.get_level_values("production_obs").tolist()
        assert obs == [f"row:dvc:test:{n}" for n in range(5)], "the tokens of the file's rows"
        # The native codes: Y01 on every line, Y07 as recorded.
        assert got["Y01"].tolist() == [1, 1, 2, 1, 2]
        assert got["Y07"].isna().tolist() == [False, False, False, True, False]
        assert got["Y07"].dropna().tolist() == [1, 1, 1, 2]

    def test_a_blank_line_keeps_a_non_null_column(self, mapping):
        """A line with no crop, harvest, sale or flag is still a line: Y01 is recorded, so the
        finaliser's all-null drop cannot take it (three such lines in the held file)."""
        labelled, codes, obs = _invented()
        for field in ("Y03", "Y04B", "Y07", "Y09A", "Y09B", "Y09C"):
            codes.loc[3, field] = np.nan
            labelled.loc[3, field] = np.nan
        got = _adapt(mapping, labelled, codes, obs)
        assert len(got) == 5
        assert got.notna().any(axis=1).all()
        assert got.iloc[3].drop("Y01").isna().all() and got["Y01"].iloc[3] == 1

    def test_a_cover_row_with_a_line_answer_is_refused(self, mapping):
        labelled, codes, obs = _invented()
        codes.loc[5, "Y09A"] = 1.0
        labelled.loc[5, "Y09A"] = 1.0
        with pytest.raises(ValueError, match="without Y01"):
            _adapt(mapping, labelled, codes, obs)

    def test_household_and_parcel_identity(self, mapping):
        got = _adapt(mapping).index.to_frame(index=False)
        assert got["i"].tolist() == ["EMC_7003"] * 3 + ["EMC_12105"] * 2
        assert got["plot_id"].tolist() == ["Y02=1", "Y02=1", "Y02=2", "Y02=1", "Y02=1"]
        assert got["t"].eq(WAVE).all() and got["condition"].eq("unknown_condition").all()

    def test_missing_and_bare_crops_stay_distinct(self, mapping):
        crop = _adapt(mapping).index.get_level_values("crop").tolist()
        assert crop == ["Ma\u00efs", "Ma\u00efs", "Unknown [Burkina_Faso 2014 Y04B=50]",
                        "unknown_crop", "Sorgho"]

    def test_units_by_code_and_as_served(self, mapping):
        got = _adapt(mapping)
        assert got.index.get_level_values("u").tolist() == [
            "Sac gros (100kg)", "Kg", "Unknown [Burkina_Faso 2014 Y09B=0]", "Unknown",
            "Plat yorouba"]
        # A blank sold unit stays NA, never the sentinel.
        assert got["Unit_sold"].isna().tolist() == [True] * 4 + [False]
        assert got["Unit_sold"].iloc[4] == "Kg"

    def test_amounts_and_factors_as_recorded_never_crossed(self, mapping):
        got = _adapt(mapping)
        f = lambda col: got[col].astype("float64").tolist()
        assert f("Quantity") == [12, 3, 99, 2, 4]
        assert f("KgFactor")[:3] == [100, 1, 120] and f("KgFactor")[4] == 3
        assert np.isnan(f("KgFactor")[3])
        assert f("KgFactor_sold")[4] == 1 and np.isnan(f("KgFactor_sold")[:4]).all()
        assert f("Quantity_sold")[4] == 2 and f("Value_sold")[4] == 500
        # Y21 'Non' leaves the sale as recorded: NA, not 0.
        assert np.isnan(f("Quantity_sold")[:4]).all() and np.isnan(f("Value_sold")[:4]).all()
        assert got["harvest_month"].isna().all()

    def test_unfinished_with_a_recorded_harvest_is_keyed(self, mapping):
        got = _adapt(mapping)
        assert got["Derivation"].isna().tolist() == [True] * 4 + [False]
        assert got["Derivation"].iloc[4] == KEY_TO_DATE
        labelled, codes, obs = _invented()
        codes.loc[4, "Y09A"] = np.nan
        assert _adapt(mapping, labelled, codes, obs)["Derivation"].isna().all()

    def test_intercropped_and_flag_cards(self, mapping):
        got = _adapt(mapping)
        assert got["intercropped"].tolist()[:2] == [False, True]
        assert got["intercropped"].isna().tolist() == [False, False, True, True, False]
        labelled, codes, obs = _invented()
        labelled["Y07"] = ["Non", "Non", "Non", np.nan, "Oui", np.nan, np.nan]
        with pytest.raises(ValueError, match="Y07"):
            _adapt(mapping, labelled, codes, obs)

    def test_dtypes_match_the_ehcvm_builders(self, mapping):
        got = _adapt(mapping)
        index = got.index.to_frame(index=False)
        for level in ("crop", "u", "condition", "production_obs"):
            assert str(index[level].dtype) == "string", level
        assert str(index["plot_id"].dtype) == "str", "as 2018-19 and 2021-22 write it"
        for col in ("Quantity", "KgFactor", "Quantity_sold", "KgFactor_sold", "Value_sold",
                    "harvest_month"):
            assert got[col].dtype == "Float64", col
        assert got["intercropped"].dtype == "boolean"
        assert got["Y01"].dtype == "Int64" and got["Y07"].dtype == "Int64"

    def test_columns_follow_the_served_order_and_unasked_are_na(self, mapping):
        """2014 is concatenated first, so its column order is the country table's."""
        got = _adapt(mapping)
        assert list(got.columns) == [
            "Quantity", "Quantity_sold", "Value_sold", "Unit_sold", "harvest_month",
            "intercropped", "condition_native", "Condition_sold", "condition_sold_native",
            "Quantity_kg", "Quantity_sold_kg", "Derivation", "KgFactor", "KgFactor_sold",
            "Y01", "Y07"]
        for col in ("condition_native", "Condition_sold", "condition_sold_native",
                    "Quantity_kg", "Quantity_sold_kg"):
            assert got[col].isna().all(), col


class TestDeclared:
    def test_the_two_factors_are_optional_floats_and_not_levels(self):
        entry = load_yaml(ROOT / "_" / "data_scheme.yml")["Data Scheme"][TABLE]
        for col in ("KgFactor", "KgFactor_sold"):
            assert entry[col] == {"type": "float", "optional": True}
            assert col not in entry["index"]
        for col in ("Y01", "Y07"):
            assert entry[col] == {"type": "int", "optional": True}
        assert entry["materialize"] == "make"

    def test_the_wave_has_a_builder_reading_only_the_crop_file(self):
        body = (WAVE_DIR / "crop_production.py").read_text(encoding="utf-8").split('"""', 2)[-1]
        assert SOURCE in body and "parcelles" not in body and "agri_gps" not in body
        assert "adapt_emc_crops(" in body and "to_parquet(" in body

    def test_the_key_spans_both_waves(self):
        record = records_for(COUNTRY, TABLE)[KEY_TO_DATE]
        # GH #2203 added 2018-19, whose gate is s16cq10.
        assert list(record["waves"]) == [WAVE, "2018-19", "2021-22"]
        assert {"Y07", "Y09A"} <= set(record["raw_variables"])
        assert {"s16cq11", "s16cq16a"} <= set(record["raw_variables"])
        assert callable(resolve_callable(record["function"]))
        assert callable(resolve_callable(record["inputs"]))


# ----------------------------------------------------------------------- data

def _read():
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(ROOT / WAVE / "Data" / SOURCE), convert_categoricals=False)


@pytest.fixture(scope="module")
def built():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        country = ll.Country(COUNTRY)
        df = country.crop_production()
        sample = country.sample()
    return country, df, sample


def _row_numbers(frame):
    obs = frame.index.get_level_values("production_obs").astype(str)
    return pd.Series(obs).str.rsplit(":", n=1).str[-1].astype(int).to_numpy()


@requires_s3
class TestServed:
    def test_every_line_once_as_recorded(self, built):
        raw = _read()
        line = raw["Y01"].notna()
        assert len(raw) == 35_264 and int(line.sum()) == 31_875
        _, df, _ = built
        got = df.xs(WAVE, level="t", drop_level=False)
        assert len(got) == 31_875 and got.index.is_unique
        n = _row_numbers(got)
        assert sorted(n) == sorted(np.flatnonzero(line.to_numpy()))
        oracle = raw.iloc[n]
        for col, field in (("Quantity", "Y09A"), ("KgFactor", "Y09C"),
                           ("Quantity_sold", "Y22A"), ("KgFactor_sold", "Y22C"),
                           ("Value_sold", "Y23")):
            served = got[col].astype("float64").to_numpy()
            want = pd.to_numeric(oracle[field], errors="coerce").astype("float64").to_numpy()
            assert np.array_equal(served, want, equal_nan=True), col
        hh = ("EMC_" + oracle["zd"].astype(int).astype(str)
              + oracle["menage"].astype(int).astype(str).str.zfill(3))
        assert (got.index.get_level_values("i").astype(str) == hh.to_numpy()).all()
        assert (got.index.get_level_values("plot_id").astype(str)
                == ("Y02=" + oracle["Y02"].astype(int).astype(str)).to_numpy()).all()

    def test_the_ruled_counts(self, built):
        _, df, _ = built
        got = df.xs(WAVE, level="t")
        crop = pd.Series(got.index.get_level_values("crop"), dtype="string")
        assert got.index.get_level_values("i").nunique() == 7_410
        assert int((got["Quantity"].astype("float64") > 0).sum()) == 31_498
        sale = (got["Quantity_sold"].astype("float64") > 0) | (got["Value_sold"].astype("float64") > 0)
        assert int(sale.sum()) == 2_378
        assert int((crop == "unknown_crop").sum()) == 26
        assert got["Y01"].notna().all()
        payload = got.drop(columns=["Y01"]).notna().any(axis=1)
        assert int((~payload).sum()) == 3, "the three blank lines are served"
        assert int((crop == "Unknown [Burkina_Faso 2014 Y04B=50]").sum()) == 4
        keyed = got["Derivation"].astype("string").eq(KEY_TO_DATE).fillna(False).to_numpy()
        assert int(keyed.sum()) == 661
        converted = got["Quantity"].astype("float64") * got["KgFactor"].astype("float64")
        assert int((keyed & (converted > 0).to_numpy()).sum()) == 485
        assert got.index.get_level_values("condition").unique().tolist() == ["unknown_condition"]

    def test_lines_without_a_sample_cluster_stay(self, built):
        _, df, sample = built
        got = df.xs(WAVE, level="t").reset_index()
        known = set(sample.xs(WAVE, level="t").index.get_level_values("i"))
        out = got[~got["i"].isin(known)]
        assert len(out) == 69 and out["i"].nunique() == 20
        assert out["v"].isna().all()

    def test_the_ehcvm_waves_keep_their_lines(self, built):
        _, df, _ = built
        counts = df.index.get_level_values("t").value_counts().to_dict()
        assert counts == {WAVE: 31_875, "2018-19": 15_587, "2021-22": 9_118}
        other = df[df.index.get_level_values("t") != WAVE]
        for col in ("KgFactor", "KgFactor_sold"):
            assert other[col].isna().all(), col

    def test_inputs_join_to_the_keyed_rows(self, built):
        country, df, _ = built
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = country.derivation_inputs(KEY_TO_DATE, wave=WAVE)
        assert list(got.index.names) == ["t", "i", "plot_id", "crop"] and len(got) == 661
        assert got.index.is_unique, "the served line's grain, as in 2021-22"
        assert got.index.droplevel("crop").duplicated(keep=False).sum() == 52
        assert (pd.to_numeric(got["Y07"]) == 2).all() and got["Y09A"].notna().all()
        flat = df.xs(WAVE, level="t", drop_level=False).reset_index()
        keyed = flat[flat["Derivation"].astype("string").eq(KEY_TO_DATE).fillna(False)]
        assert got["Y09A"].astype("float64").sum() == pytest.approx(
            keyed["Quantity"].astype("float64").sum())
        levels = ["t", "i", "plot_id", "crop"]
        want = set(zip(*(keyed[n].astype(str) for n in levels)))
        assert set(zip(*(got.index.get_level_values(n).astype(str) for n in levels))) == want

    def test_usable_sale_prices_through_the_resolver(self, built):
        """The ruled 2,229 usable observed sale prices, through median_price_valuation's own
        sold-quantity resolver (KgFactor_sold first, screened)."""
        from lsms_library import transformations as tr
        _, df, _ = built
        got = df.xs(WAVE, level="t", drop_level=False)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            factor, conv = tr._sold_kg_factors(got)
        sold_kg = got["Quantity_sold"].astype("float64") * factor
        with np.errstate(divide="ignore", invalid="ignore"):
            price = got["Value_sold"].astype("float64") / sold_kg
        price = price.replace([np.inf, -np.inf], np.nan)
        assert int((price > 0).sum()) == 2_229
        assert (conv["supplied_factor"], conv["supplied_factor_rejected"],
                conv["supplied_factor_invalid"]) == (2_202, 166, 2)
        # (2,204, 164) until GH #2216 refused two more, each far from its sack's mass;
        # both rows still get a price, from their unit's label.

    def test_disclosed_totals_and_pseudo_parcel(self, built):
        """Y09C / Y22C are sometimes the line's total (ruling 2026-12-02, "Serve, disclose
        the counts"): the counts CONTENTS.org states.  And Y02=99 is served as a parcel."""
        _, df, _ = built
        got = df.xs(WAVE, level="t")
        mass = {"Sac gros (100kg)": 100.0, "Sac moyen (50kg)": 50.0, "Kg": 1.0}
        u = pd.Series(got.index.get_level_values("u"), dtype="string")
        q = got["Quantity"].astype("float64").to_numpy()
        k = got["KgFactor"].astype("float64").to_numpy()
        m = u.map(mass).astype("float64").to_numpy()
        pos = (q > 0) & (k > 0)
        assert int(pos.sum()) == 31_414
        total = pos & ~np.isnan(m) & np.isclose(k, q * m) & (q != 1)
        assert int(total.sum()) == 399
        assert u[total].value_counts().to_dict() == {
            "Sac gros (100kg)": 263, "Sac moyen (50kg)": 72, "Kg": 64}
        qs = got["Quantity_sold"].astype("float64").to_numpy()
        ks = got["KgFactor_sold"].astype("float64").to_numpy()
        ms = got["Unit_sold"].astype("string").map(mass).astype("float64").to_numpy()
        sold_total = (qs > 0) & (ks > 0) & ~np.isnan(ms) & np.isclose(ks, qs * ms) & (qs != 1)
        assert int(sold_total.sum()) == 38
        plot = pd.Series(got.index.get_level_values("plot_id"), dtype="string")
        households = pd.Series(got.index.get_level_values("i"), dtype="string")
        assert int(plot.eq("Y02=99").sum()) == 48
        assert households[plot.eq("Y02=99").to_numpy()].nunique() == 13
