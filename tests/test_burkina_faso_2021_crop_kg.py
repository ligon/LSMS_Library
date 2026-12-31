"""Burkina Faso EHCVM crop kg. GH #1722 direct totals and GH #1963 plate estimates.

Recorded ``Quantity_kg`` is ``s16cq16c``, the line's harvest in kg, a TOTAL, kept labelled
``harvest-to-date`` (every positive answer is on an unfinished line with a recorded
quantity). Recorded ``Quantity_sold_kg`` is ``s16dq05c``, the sale's kilograms, a literal TOTAL
riding with the sale, never a factor, read by no consumer by default.  Eligibility is
Mali's and Niger's (PR #1711): a 0 beside a positive quantity (on a sale, for the sold
kilograms) is NA, and so is the module's code: 9999 is NA in every s16d quantity (ruling
2026-12-01, "Mask 9999 throughout s16d"), the sold quantity included, and a household-crop
with a coded disposition gets no harvest-from-dispositions total.  2018-19's ``s16cq16c`` is
the sold state. GH #1963 covers crop unit 3. GH #1976 adds missing harvest totals
for units 4 and 6 in both EHCVM waves.
The served-data oracles read EMC and EHCVM through ``get_dataframe``.
"""
from __future__ import annotations

import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import MULTI_SEP, records_for, resolve_callable
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml
from tests._held_checks import private_held_check

COUNTRY = "Burkina_Faso"
TABLE = "crop_production"
WAVE = "2021-22"
ROOT = countries_root() / COUNTRY
WAVE_DIR = ROOT / WAVE / "_"
KEY_SURVEY = "Burkina_Faso::crop_production::survey-kg-estimate"
KEY_SOLD = "Burkina_Faso::crop_production::sold-kg-estimate"
KEY_TO_DATE = "Burkina_Faso::crop_production::harvest-to-date"
KEY_SALE = "Burkina_Faso::crop_production::hh-crop-sale-single-row"
KEY_DISP = "Burkina_Faso::crop_production::harvest-from-dispositions"
KEY_PLATE = "Burkina_Faso::crop_production::emc-plate-kg"
KEY_CONTAINER = "Burkina_Faso::crop_production::harvest-container-kg"
PLATE = "Plat yorouba"
EARLY = "2018-19"


@pytest.fixture(scope="module")
def mapping():
    spec = importlib.util.spec_from_file_location("bfa_2021_mapping_kg", WAVE_DIR / "mapping.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestRules:
    def test_plate_rate_is_role_specific_and_preserves_other_keys(self):
        module = "lsms_library.countries.Burkina_Faso._.burkina_faso:"
        add = resolve_callable(module + "add_emc_plate_kg")
        frame = pd.DataFrame({
            "t": [WAVE] * 5, "crop": ["Arachide", "Oseille", "Gombo", "Other", "Mil"],
            "u": [PLATE, PLATE, "Tine", PLATE, "Yorouba"],
            "Quantity": [4, 2, 1, 0.5, 3], "Quantity_sold": [2, 3, 4, -1, np.inf],
            "Unit_sold": [PLATE, PLATE, PLATE, PLATE, PLATE],
            "Quantity_kg": [42., np.nan, np.nan, np.nan, np.nan],
            "Quantity_sold_kg": [np.nan, 17., np.nan, np.nan, np.nan],
            "Derivation": [KEY_SURVEY, KEY_SOLD, KEY_SALE, None, None],
        }).set_index(["t", "crop", "u"])
        got = add(frame)
        np.testing.assert_allclose(got["Quantity_kg"], [42, 3, np.nan, 1.5, np.nan])
        np.testing.assert_allclose(got["Quantity_sold_kg"], [4, 17, 8, np.nan, np.nan])
        assert got["Derivation"].iloc[:4].tolist() == [
            KEY_PLATE + "+" + k for k in (KEY_SURVEY, KEY_SOLD, KEY_SALE)] + [KEY_PLATE]
        assert pd.isna(got["Derivation"].iloc[4])
        pd.testing.assert_frame_equal(add(got), got)
        with pytest.raises(ValueError, match="EHCVM"):
            add(frame.rename(index={WAVE: "2014"}, level="t"))

    @pytest.mark.parametrize("code, unit", [(3, "Tine"), (4, PLATE), (None, PLATE)])
    def test_refuse_plate_code_label_drift(self, code, unit):
        check = resolve_callable("lsms_library.countries.Burkina_Faso._.burkina_faso:check_plate_codes")
        with pytest.raises(ValueError, match="code 3"):
            check(pd.Series([code]), pd.Series([unit]))

    def test_a_zero_beside_a_positive_harvest_is_no_answer(self, mapping):
        got = mapping.derive_survey_kg_estimate(pd.Series([0.0, 0.0, 450.0, np.nan, 9999.0]),
                                                pd.Series([4.0, np.nan, 5.0, 2.0, 3.0]))
        assert got.dtype == "float64"
        assert np.isnan(got.iloc[0]) and got.iloc[1] == 0.0 and got.iloc[2] == 450.0
        assert np.isnan(got.iloc[3])
        # s16cq16c has no code: a large value is served as recorded.
        assert got.iloc[4] == 9999.0

    def test_the_sold_code_and_a_zero_on_a_sale_are_no_answer(self, mapping):
        assert mapping.S16D_CODES == (9999,)
        got = mapping.derive_sold_kg_estimate(
            pd.Series([9999.0, 0.0, 0.0, 9.0, 192000.0, np.nan, 9998.0, 0.0, 0.0]),
            pd.Series([20.0, 40.0, np.nan, 3.0, 320.0, 1.0, 2.0, 9999.0, np.nan]),
            pd.Series([1.0, 5.0, np.nan, 1.0, 1.0, 1.0, 1.0, 46000.0, 0.0]))
        assert got.dtype == "float64"
        assert np.isnan(got.iloc[0]) and np.isnan(got.iloc[1]) and got.iloc[2] == 0.0
        assert got.iloc[3] == 9.0 and got.iloc[4] == 192000.0
        assert np.isnan(got.iloc[5]) and got.iloc[6] == 9998.0
        # A 0 beside a coded quantity is still on a sale (its value), so no answer.
        assert np.isnan(got.iloc[7])
        # Not a sale at all: the 0 stays (it reaches no served row).
        assert got.iloc[8] == 0.0

    def test_every_s16d_quantity_reads_the_code_as_na(self, mapping):
        assert set(mapping.S16D_QUANTITIES) == {"s16dq02a", "s16dq03a", "s16dq05a", "s16dq05c",
                                                "s16dq13a", "s16dq17a"}
        got = mapping._s16d_quantity(pd.Series([9999.0, 9998.0, 99999.0, 0.0, np.nan]))
        assert got.dtype == "float64"
        assert np.isnan(got.iloc[0]) and got.iloc[1] == 9998.0 and got.iloc[2] == 99999.0
        assert got.iloc[3] == 0.0 and np.isnan(got.iloc[4])

    def test_a_coded_disposition_leaves_its_crop_out_of_the_sum(self, mapping):
        records = pd.DataFrame({
            "grappe": [2, 2, 2], "menage": [1, 2, 3], "s16dq01": [43, 43, 32],
            "s16dq02a": [9999.0, 5.0, 4.0], "s16dq02b": [2, 2, 2],
            "s16dq03a": [np.nan, np.nan, np.nan], "s16dq03b": [np.nan] * 3,
            "s16dq05a": [3.0, 9999.0, 1.0], "s16dq05b": [2, 2, 2],
            "s16dq05c": [np.nan, np.nan, 9999.0],
            "s16dq12": [2, 2, 2],   # no stock (GH #2202 reads it)
            "s16dq13a": [np.nan] * 3, "s16dq13b": [np.nan] * 3})
        got = mapping._dispositions(records, records, {2: "Unit\u00e9"})
        # The two records with a coded disposition are left out; a coded sold kg is not one.
        assert got["i"].tolist() == ["2003"]
        assert got["s16dq02a"].tolist() == [4.0] and got["s16dq05a"].tolist() == [1.0]


class TestDeclared:
    def test_both_columns_are_optional_floats_and_not_levels(self):
        entry = load_yaml(ROOT / "_" / "data_scheme.yml")["Data Scheme"][TABLE]
        for col in ("Quantity_kg", "Quantity_sold_kg"):
            assert entry[col] == {"type": "float", "optional": True}
            assert col not in entry["index"]
        # The country declares KgFactor / KgFactor_sold for the 2014 EMC factors (GH #824
        # (a)); the 2021-22 kilograms are totals, and its builder writes neither factor.
        builder = (WAVE_DIR / "crop_production.py").read_text(encoding="utf-8")
        assert "KgFactor" not in builder.split('"""', 2)[-1]

    def test_the_estimate_keys_are_registered(self):
        records = records_for(COUNTRY, TABLE)
        for key, col, var in ((KEY_SURVEY, "Quantity_kg", "s16cq16c"),
                              (KEY_SOLD, "Quantity_sold_kg", "s16dq05c")):
            record = records[key]
            assert list(record["waves"]) == [WAVE] and list(record["columns"]) == [col]
            assert var in record["raw_variables"] and "Estimation" in str(record["rule"])
            assert callable(resolve_callable(record["function"]))
            assert callable(resolve_callable(record["inputs"]))

    def test_the_existing_keys_name_the_kilograms(self):
        records = records_for(COUNTRY, TABLE)
        assert "Quantity_sold_kg" in records[KEY_SALE]["columns"]
        assert "s16dq05c" in records[KEY_SALE]["raw_variables"]
        assert "Quantity_kg" in records[KEY_TO_DATE]["columns"]
        assert "s16cq16c" in records[KEY_TO_DATE]["raw_variables"]

    def test_only_the_2021_22_builder_reads_the_kilograms(self):
        """2018-19's s16cq16c is the sold state (GH #1528): the wiring is wave-specific."""
        new = (WAVE_DIR / "crop_production.py").read_text(encoding="utf-8")
        body = new.split('"""', 2)[-1]
        assert "derive_survey_kg_estimate(codes['s16cq16c']" in body
        assert "derive_sold_kg_estimate(sold_codes['s16dq05c']" in body
        old = (ROOT / "2018-19" / "_" / "crop_production.py").read_text(encoding="utf-8")
        assert "derive_survey_kg_estimate" not in old and "derive_sold_kg_estimate" not in old
        assert "_crop_sold_conditions(src_codes['s16cq16c'])" in old
        assert "add_emc_plate_kg(" in old and "add_emc_plate_kg(" in body

    def test_the_common_plate_rule_is_registered(self):
        record = records_for(COUNTRY, TABLE)[KEY_PLATE]
        assert list(record["waves"]) == [EARLY, WAVE]
        assert list(record["columns"]) == ["Quantity_kg", "Quantity_sold_kg"]
        assert callable(record.resolve()) and callable(record.resolve("inputs"))
        assert {"s16cq12a", "s16cq12b", "s16cq16a", "s16cq16b", "s16cq16c",
                "s16dq05c"} <= set(record["raw_variables"])

    def test_site_q_screens_both_columns(self):
        from lsms_library import quantity_audit
        for col in ("Quantity_kg", "Quantity_sold_kg"):
            assert col in quantity_audit._SCREENED_COLUMNS[TABLE]


# ----------------------------------------------------------------------- data

def _read(name):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(ROOT / WAVE / "Data" / "Panel" / name), convert_categoricals=False)


@pytest.fixture(scope="module")
@private_held_check
def built():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        country = ll.Country(COUNTRY)
        df = country.crop_production()
    return country, df


def _keyed(frame, key):
    keys = frame["Derivation"].astype("string").str.split("+")
    return keys.map(lambda ks: isinstance(ks, list) and key in ks).astype(bool).to_numpy()


@pytest.fixture(scope="module")
@private_held_check
def emc_rates():
    """Reconstruct the calibration from the held release, independently of the builders."""
    from lsms_library.local_tools import get_dataframe
    raw = get_dataframe(ROOT / "2014" / "Data" / "emc2014_agri_caracteristiques_cultures.dta")
    plate = raw.loc[raw["Y09B"].astype(str).eq("Plat Yoruba")
                    & raw["Y09A"].gt(0) & raw["Y09C"].gt(0)]
    assert len(plate) == 4476 and plate["Y09C"].median() == 3
    by_crop = plate.groupby(plate["Y04B"].astype(str).str.strip())["Y09C"].agg(["size", "median"])
    return by_crop.loc[by_crop["size"] >= 30, "median"].to_dict()


@pytest.mark.requires_s3
class TestServed:
    @private_held_check
    def test_frozen_plate_rates_are_exactly_the_supported_emc_medians(self, emc_rates):
        spec = importlib.util.spec_from_file_location("bfa_crop_kg", ROOT / "_" / "burkina_faso.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        assert len(emc_rates) == 10 and module.EMC_PLATE_KG == emc_rates
        assert {k: v for k, v in emc_rates.items() if v != 3} == {
            "Arachide": 2, "Gombo": 2, "Oseille": 1.5}
        # Autre has 20 reports and Piment fewer. Both get the pooled median.
        rates = module.derive_emc_plate_kg(pd.Series([2., 2.]), pd.Series(["Autre (à préciser)", "Piment"]))
        assert rates.tolist() == [6., 6.]

    @private_held_check
    def test_harvest_kg_is_s16cq16c_line_by_line(self, built):
        """Each served line names its raw row (production_obs = row:<fingerprint>:<n>)."""
        raw = _read("s16c_me_bfa2021.dta")
        kg = pd.to_numeric(raw["s16cq16c"], errors="coerce")
        q = pd.to_numeric(raw["s16cq16a"], errors="coerce")
        assert int(kg.notna().sum()) == 116 and int((kg > 0).sum()) == 108
        assert int(((kg == 0) & (q > 0)).sum()) == 8 and int((kg < 0).sum()) == 0
        want = kg[kg > 0]
        _, df = built
        got = df.xs(WAVE, level="t").reset_index()
        has = _keyed(got, KEY_SURVEY)
        assert int(has.sum()) == 108
        n = got.loc[has, "production_obs"].astype(str).str.rsplit(":", n=1).str[-1].astype(int)
        served = pd.Series(got.loc[has, "Quantity_kg"].astype("float64").to_numpy(), index=n.to_numpy())
        assert served.sort_index().equals(want.astype("float64").sort_index())
        assert not (got["Quantity_kg"].astype("float64") <= 0).any()

    @private_held_check
    def test_each_harvest_kg_is_recorded_and_partial_or_a_keyed_estimate(self, built):
        _, df = built
        got = df.xs(WAVE, level="t")
        has = _keyed(got, KEY_SURVEY)
        plate = np.asarray(got.index.get_level_values("u") == PLATE)
        assert (has & plate).sum() == 23
        totals = _keyed(got, KEY_DISP) & plate
        # 1231 until GH #2202 withheld two Plat yorouba totals with a blank stock.
        assert totals.sum() == 1229 and _keyed(got, KEY_PLATE)[totals].all()
        containers = _keyed(got, KEY_CONTAINER)
        assert containers.sum() == 1424 + 162
        assert _keyed(got, KEY_DISP)[containers].all()
        assert not (containers & (totals | has)).any()
        assert np.array_equal(got["Quantity_kg"].notna(), has | totals | containers)
        assert _keyed(got, KEY_TO_DATE)[has].all()
        assert not (_keyed(got, KEY_DISP) & has).any()
        assert got.loc[has, "Quantity"].notna().all()

    @private_held_check
    def test_sold_kg_is_s16dq05c_on_its_sale_or_a_missing_plate_total(self, built, emc_rates):
        """Each served sale is its own s16d record, one to one by (grappe, menage, crop code):
        the code is read off the served lines' production_obs (row:<fingerprint>:<n>, the raw
        s16c row), a Farm-level sale through the lines of its (i, crop)."""
        raw = _read("s16d_me_bfa2021.dta")
        raw = raw[~raw.duplicated() & raw["s16dq01"].notna()]
        q = pd.to_numeric(raw["s16dq05a"], errors="coerce")
        v = pd.to_numeric(raw["s16dq06"], errors="coerce")
        kg = pd.to_numeric(raw["s16dq05c"], errors="coerce")
        q = q.mask(q == 9999)
        sale = (q > 0) | (v > 0)
        assert int(sale.sum()) == 1548 and int(kg.notna().sum()) == int((kg.notna() & sale).sum())
        assert int((kg == 9999).sum()) == 4 and int(((kg == 0) & sale).sum()) == 11
        eligible = kg.mask((kg == 9999) | ((kg == 0) & sale))
        key = list(zip(raw["grappe"].astype(int), raw["menage"].astype(int),
                       raw["s16dq01"].astype(int)))
        from lsms_library.local_tools import get_dataframe
        labels = get_dataframe(ROOT / WAVE / "Data" / "Panel" / "s16d_me_bfa2021.dta")
        rate = labels.loc[raw.index, "s16dq01"].astype(str).map(emc_rates).fillna(3.)
        estimate = eligible.isna() & q.gt(0) & raw["s16dq05b"].eq(3)
        assert kg[estimate].value_counts().to_dict() == {0.: 2, 9999.: 2}
        expected = eligible.mask(estimate, q * rate)
        want = pd.DataFrame({"q": q.to_numpy(), "v": v.to_numpy(), "kg": expected.to_numpy(),
                             "recorded": eligible.notna().to_numpy()},
                            index=pd.MultiIndex.from_tuples(key))[sale.to_numpy()]
        c = _read("s16c_me_bfa2021.dta")
        line_key = dict(enumerate(zip(c["grappe"].astype("Int64"), c["menage"].astype("Int64"),
                                      c["s16cq04"].astype("Int64"))))
        _, df = built
        got = df.xs(WAVE, level="t")
        flat = got.reset_index()
        obs = flat["production_obs"].astype(str)
        n = obs.where(obs.str.startswith("row:")).str.rsplit(":", n=1).str[-1]
        flat["key"] = [line_key[int(x)] if isinstance(x, str) else None for x in n]
        keys = flat.dropna(subset=["key"]).groupby(["i", "crop"])["key"].agg(set)
        assert keys.map(len).eq(1).all(), "an (i, crop) spans two households or codes"
        keys = keys.map(lambda ks: tuple(int(k) for k in next(iter(ks))))
        on = flat[flat["Quantity_sold"].notna() | flat["Value_sold"].notna()]
        have = pd.DataFrame({"q": on["Quantity_sold"].astype("float64").to_numpy(),
                             "v": on["Value_sold"].astype("float64").to_numpy(),
                             "kg": on["Quantity_sold_kg"].astype("float64").to_numpy(),
                             "recorded": _keyed(on, KEY_SOLD)},
                            index=pd.MultiIndex.from_tuples(
                                [keys[(i, j)] for i, j in zip(on["i"], on["crop"])]))
        assert have.index.is_unique and want.index.is_unique
        assert set(have.index) == set(want.index)
        pd.testing.assert_frame_equal(have.sort_index(), want.sort_index(), check_names=False)
        served = got["Quantity_sold_kg"].astype("float64")
        assert int(served.notna().sum()) == 1533 + 4
        assert float(served[_keyed(got, KEY_SOLD)].sum()) == pytest.approx(float(eligible.sum()))
        assert float(served.sum()) == pytest.approx(float(eligible.sum()) + 270)
        assert not (served <= 0).any()
        off_sale = got["Quantity_sold"].isna() & got["Value_sold"].isna()
        assert served[off_sale.to_numpy()].isna().all()

    @private_held_check
    def test_the_code_is_na_in_every_served_s16d_quantity(self, built):
        """3 sales carry s16dq05a = 9999: still sales (by value), with Quantity_sold NA."""
        _, df = built
        got = df.xs(WAVE, level="t")
        for col in ("Quantity", "Quantity_sold", "Quantity_sold_kg"):
            assert not got[col].astype("float64").eq(9999).any(), col
        sale = (got["Quantity_sold"].notna() | got["Value_sold"].notna()).to_numpy()
        unknown = sale & got["Quantity_sold"].isna().to_numpy()
        assert int(sale.sum()) == 1548 and int(unknown.sum()) == 3
        assert (got.loc[unknown, "Value_sold"].astype("float64") > 0).all()

    @private_held_check
    def test_sold_kg_carries_its_key_wherever_the_sale_goes(self, built):
        _, df = built
        got = df.xs(WAVE, level="t")
        has = got["Quantity_sold_kg"].notna().to_numpy()
        direct = _keyed(got, KEY_SOLD)
        assert direct.sum() == 1533
        assert np.array_equal(has, direct | got["Unit_sold"].eq(PLATE).fillna(False).to_numpy())
        farm = got.index.get_level_values("plot_id") == "Farm-level"
        assert int((has & farm).sum()) > 0 and int((has & ~farm).sum()) > 0
        assert (_keyed(got, KEY_SALE) | farm)[has].all()

    @private_held_check
    def test_2018_19_carries_only_estimated_plate_and_harvest_container_kilograms(self, built):
        _, df = built
        old = df.xs("2018-19", level="t")
        assert len(old) == 15_587
        containers = _keyed(old, KEY_CONTAINER)
        assert containers.sum() == 7464 + 653
        assert old.loc[containers, "Quantity_kg"].sum() == 6804612.
        assert int(old.loc[~containers, "Quantity_kg"].count()) == 1968
        assert int(old["Quantity_sold_kg"].count()) == 783
        assert old.loc[~containers, "Quantity_kg"].sum() == 223933.75
        assert old["Quantity_sold_kg"].sum() == 121225.
        # GH #2203: a partial harvest carries harvest-to-date, beside the plate key or alone.
        keys = set().union(*(set(d.split(MULTI_SEP)) for d in old["Derivation"].dropna()))
        assert keys == {KEY_PLATE, KEY_TO_DATE, KEY_CONTAINER}

    @private_held_check
    def test_plate_sales_keep_their_own_unit_when_kg_exceeds_the_harvest(self, built, emc_rates):
        """#824 treats an inconsistent unit as a flag. #1963 preserves both answers."""
        _, df = built
        old = df.xs(EARLY, level="t").reset_index()
        sold = old.loc[old["Unit_sold"].eq(PLATE)]
        pooled = sold.loc[~sold["crop"].isin(emc_rates)]
        assert len(pooled) == 14 and pooled["Quantity_sold_kg"].sum() == 43542
        kg = sold.loc[sold["u"].eq("Kg")]
        higher = kg.loc[kg["Quantity_sold_kg"] > kg["Quantity"]]
        assert len(kg) == 17 and len(higher) == 10
        assert higher["Quantity_sold_kg"].sum() == 47650
        assert higher["Quantity"].sum() == 17535
        fallback = higher.loc[~higher["crop"].isin(emc_rates)]
        assert len(fallback) == 8 and fallback["Quantity_sold_kg"].sum() == 42930
        assert fallback["Quantity_sold"].eq(fallback["Quantity"]).sum() == 5

    @private_held_check
    def test_no_total_becomes_a_factor(self, built):
        """The EHCVM waves carry no factor; 2014's reported factors are its own (GH #824)."""
        _, df = built
        ehcvm = df[df.index.get_level_values("t").isin(["2018-19", WAVE])]
        for col in ("KgFactor", "KgFactor_sold"):
            assert col not in ehcvm.columns or ehcvm[col].isna().all()

    @private_held_check
    def test_plate_inputs_reproduce_exactly_the_estimated_roles(self, built, emc_rates):
        country, df = built
        inp = country.derivation_inputs(KEY_PLATE)
        levels = ["t", "i", "plot_id", "crop"]
        assert list(inp.index.names) == levels + ["role"] and inp.index.is_unique
        assert inp.groupby(level=["t", "role"]).size().to_dict() == {
            (EARLY, "harvest"): 1968, (EARLY, "sale"): 783,
            (WAVE, "harvest"): 1229, (WAVE, "sale"): 4}   # 1231 before GH #2202
        assert len(inp) == 3984   # 3986 before GH #2202
        assert df.attrs["derivations"][COUNTRY][KEY_PLATE]["rows"] == 3408   # 3410 before GH #2202
        rows = df.reset_index()
        estimated = np.zeros(len(rows), dtype=bool)
        for role, unit, field, recorded in [("harvest", "u", "Quantity", KEY_SURVEY),
                                            ("sale", "Unit_sold", "Quantity_sold", KEY_SOLD)]:
            direct = _keyed(rows, recorded)
            need = (rows["t"].isin([EARLY, WAVE]).to_numpy()
                    & rows[unit].eq(PLATE).fillna(False).to_numpy(dtype=bool)
                    & rows[field].gt(0).fillna(False).to_numpy(dtype=bool) & ~direct)
            estimated |= need
            container = _keyed(rows, KEY_CONTAINER) if role == "harvest" else False
            assert np.array_equal(rows[field + "_kg"].notna(), direct | need | container)
            got = rows.loc[need].set_index(levels).sort_index()
            raw = inp.xs(role, level="role").sort_index()
            assert got.index.is_unique and got.index.tolist() == raw.index.tolist()
            rates = got.index.get_level_values("crop").map(emc_rates).fillna(3.)
            np.testing.assert_array_equal(raw["kg_per_plate"], rates)
            np.testing.assert_array_equal(raw["plates"], got[field])
            np.testing.assert_array_equal(raw["plates"] * rates, got[field + "_kg"])
            early = raw.xs(EARLY, level="t")
            question = "s16cq12" if role == "harvest" else "s16cq16"
            assert early[question + "b"].eq(3).all()
            np.testing.assert_array_equal(early["plates"], early[question + "a"])
        assert np.array_equal(_keyed(rows, KEY_PLATE), estimated)
        # Each eligible disposition total is a sum of positive plate counts.
        disp = inp.xs((WAVE, "harvest"), level=("t", "role"))
        parts = []
        for name in ("s16dq02", "s16dq03", "s16dq05", "s16dq13"):
            q = disp[name + "a"]
            assert not q.eq(9999).any() and disp.loc[q.gt(0), name + "b"].eq(3).all()
            parts.append(q.where(q.gt(0), 0))
        np.testing.assert_array_equal(disp["plates"], sum(parts))
        sales = inp.xs((WAVE, "sale"), level=("t", "role"))
        assert sales["s16dq05b"].eq(3).all() and sales["s16dq05c"].isin([0, 9999]).all()
        np.testing.assert_array_equal(sales["plates"], sales["s16dq05a"])

    @private_held_check
    def test_harvest_kg_reads_the_survey_total_first(self, built):
        from lsms_library.transformations import harvest_kg_factors
        _, df = built
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            factors = harvest_kg_factors(df)
        source = factors["KgFactorSource"].groupby(factors.index.get_level_values("t")).agg(
            lambda s: int((s == "survey_kg").sum()))
        # 2014 (GH #824 (a)) asks a factor per unit, never the line's total kilograms.
        assert source.to_dict() == {
            "2014": 0, EARLY: 1968 + 8117, WAVE: 108 + 1229 + 1586}  # GH #2202, #1976
        assert np.array_equal(factors["KgFactorSource"].eq("survey_kg"), df["Quantity_kg"].notna())

    @pytest.mark.parametrize("key", [KEY_SURVEY, KEY_SOLD])
    @private_held_check
    def test_inputs_join_to_the_keyed_rows(self, built, key):
        country, df = built
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = country.derivation_inputs(key, wave=WAVE)
        levels = ["t", "i", "plot_id", "crop"]
        assert list(got.index.names) == levels and got.index.is_unique
        flat = df.xs(WAVE, level="t", drop_level=False).reset_index()
        keyed = flat[_keyed(flat, key)]
        want = set(zip(*(keyed[n].astype(str) for n in levels)))
        have = set(zip(*(got.index.get_level_values(n).astype(str) for n in levels)))
        assert len(got) == len(keyed) and have == want
        raw = "s16cq16c" if key == KEY_SURVEY else "s16dq05c"
        col = "Quantity_kg" if key == KEY_SURVEY else "Quantity_sold_kg"
        assert got[raw].astype("float64").sum() == pytest.approx(keyed[col].astype("float64").sum())
