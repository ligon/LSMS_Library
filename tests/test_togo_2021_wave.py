"""GH #1697: Togo 2021-22 (EHCVM-2, WB 6279) is wired, under ids of its own.

Since GH #2748 the 4,044 linked panel households (``ehcvm_ponderations.panel == 1``
with a recurring 2018 key) are served under their bare 2018 id: the oracle's ``_i``
applies the link's rule, read from the raw cover and weights files (``_linked``).

The first class needs no microdata.  ``TestServed`` builds real tables and carries
``requires_s3``; its ORACLE reads the ``.dta`` files through ``get_dataframe``,
imports nothing from ``Togo/_/`` or ``Togo/2021-22/_/``, spells the household id
itself and decodes values from the CODES in the file, with its own tables.
"""
from __future__ import annotations

import functools
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from tests._held_checks import private_held_check

WAVE = "2021-22"
OLD = "2018"
ROOT = countries_root() / "Togo" / WAVE / "Data"
OLD_ROOT = countries_root() / "Togo" / OLD / "Data1"
PREFIX = "E2_"
KEYS = ["grappe", "menage"]


def _raw(name, labels=False, root=ROOT, *, columns=None):
    return get_dataframe(root / name, convert_categoricals=labels, columns=columns)


@functools.lru_cache(maxsize=1)
def _linked():
    """The (grappe, menage) keys the panel link serves (GH #2748), by its rule, read
    here from the raw files and not from the committed crosswalk: panel == 1 in
    ehcvm_ponderations_tgo2021.dta and the same (grappe, menage) on the 2018 cover."""
    weights = _raw("ehcvm_ponderations_tgo2021.dta", columns=KEYS + ["panel"])
    old = _raw("s00_me_tgo2018.dta", root=OLD_ROOT, columns=KEYS)
    old_keys = set(zip(old.grappe, old.menage))
    return frozenset(
        (int(g), int(m))
        for g, m, p in zip(weights["grappe"], weights["menage"], weights["panel"])
        if p == 1 and (g, m) in old_keys
    )


def _i(grappe, menage):
    """The SERVED id: a linked household's 2018 id, else this wave's prefixed id."""
    bare = f"{int(grappe)}0{int(menage):02d}"
    return bare if (int(grappe), int(menage)) in _linked() else f"{PREFIX}{bare}"


def _ids(frame):
    return [_i(g, m) for g, m in zip(frame["grappe"], frame["menage"])]


def _served(table):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return getattr(ll.Country("Togo"), table)(waves=[WAVE])


#: The eight answers of s16cq16d, by code, written out here so a wrong table cannot
#: agree with itself.  GH #1697 item 4 adds three bare forms to the GH #1436 fold.
CONDITION = {1: "unshelled", 2: "shelled", 3: "tuber", 4: "pod", 5: "bunch",
             6: "shelled", 7: "unshelled", 8: "shell_not_applicable"}
CONDITION_LABEL = {1: "Epis", 2: "Grain", 3: "Tubercule", 4: "Gousse", 5: "Régime",
                   6: "Décortiqué", 7: "Non-décortiqué", 8: "Non concerné"}

#: The producer's factor on s07bq03a by cover region (doc search T-TGO-1/-4), written out
#: here so a wrong table cannot agree with itself.  Grand Lomé rows with own production or
#: a gift carry 1.2 instead.
FACTOR = {"Centrale": 1.6725, "Savanes": 1.338, "Plateaux": 1.2265, "Kara": 1.0035,
          "Maritime": 1.0035, "Grand Lomé": 0.9143}


class TestSaleRules:
    """The shared EHCVM-2 functions on synthetic frames, through the registry."""

    KEY = "Togo::crop_production::hh-crop-sale-single-row"

    def _harvest(self):
        return pd.DataFrame({"i": ["a", "a", "b", "c"], "crop": ["x", "x", "x", "z"],
                             "plot_id": ["1_1", "1_2", "1_1", "1_1"],
                             "Quantity": [1.0, 2.0, 3.0, np.nan]})

    def _sales(self):
        return pd.DataFrame({"i": ["a", "b"], "crop": ["x", "x"], "Quantity_sold": [5.0, 6.0],
                             "Unit_sold": ["Kg", "Tas"], "Value_sold": [50.0, 60.0]})

    def test_one_harvest_row_takes_the_sale_and_the_key(self):
        from lsms_library.ehcvm import derive_hh_crop_sale_attachment

        out = derive_hh_crop_sale_attachment(self._harvest(), self._sales(), self.KEY)
        row = out[(out["i"] == "b") & (out["plot_id"] == "1_1")].iloc[0]
        assert row["Quantity_sold"] == 6.0 and row["Unit_sold"] == "Tas"
        assert row["Derivation"] == self.KEY
        assert out[out["i"] == "c"]["Derivation"].isna().all()

    def test_two_harvest_rows_send_the_sale_to_one_farm_level_row(self):
        from lsms_library.ehcvm import FARM_LEVEL, derive_hh_crop_sale_attachment

        out = derive_hh_crop_sale_attachment(self._harvest(), self._sales(), self.KEY)
        a = out[out["i"] == "a"]
        assert a["Value_sold"].sum() == 50.0 and a["Value_sold"].notna().sum() == 1
        farm = a[a["plot_id"] == FARM_LEVEL].iloc[0]
        assert pd.isna(farm["Quantity"]) and pd.isna(farm["Derivation"])

    def test_a_second_sale_of_a_pair_raises(self):
        from lsms_library.ehcvm import derive_hh_crop_sale_attachment

        sales = pd.concat([self._sales(), self._sales().iloc[:1]])
        with pytest.raises(ValueError):
            derive_hh_crop_sale_attachment(self._harvest(), sales, self.KEY)

    def test_records_drop_exact_repeats_and_refuse_a_conflict(self):
        from lsms_library.ehcvm import hh_crop_records

        frame = pd.DataFrame({"grappe": [9904, 9904], "menage": [2, 2], "s16dq01": [3, 3],
                              "s16dq06": [10.0, 10.0]})
        assert len(hh_crop_records(frame)) == 1
        frame.loc[1, "s16dq06"] = 11.0
        with pytest.raises(ValueError):
            hh_crop_records(frame)

    def test_the_window_key_joins_the_sale_key_and_needs_a_quantity(self):
        from lsms_library.derivations import MULTI_SEP
        from lsms_library.ehcvm import stamp_harvest_to_date

        frame = pd.DataFrame({"Quantity": [1.0, np.nan, 2.0], "finished": ["Non", "Non", "Oui"],
                              "Derivation": pd.array([self.KEY, pd.NA, pd.NA], dtype="string")})
        out = stamp_harvest_to_date(frame, "Togo::crop_production::harvest-to-date")
        assert out["Derivation"].iloc[0] == MULTI_SEP.join(
            sorted([self.KEY, "Togo::crop_production::harvest-to-date"]))
        assert out["Derivation"].iloc[1:].isna().all()


class TestRecoveryRules:
    """The registered s07bq03a functions on synthetic rows, through the registry."""

    RECOVERED = "Togo::food_acquired::s07bq03a-floored-count-recovered"
    WITHHELD = "Togo::food_acquired::s07bq03a-floored-count-withheld"

    def test_a_count_that_recovers_to_zero_is_withheld(self):
        """Ruling 2026-11-12, "Recover; a 0 becomes NA": a filed 0 outside Grand Lomé is the
        floor of a count below 1 / f, a fraction, so it is withheld, never served as 0."""
        from lsms_library.derivations import derivation_records

        recs = derivation_records("Togo")
        recover, classify = recs[self.RECOVERED].resolve(), recs[self.WITHHELD].resolve()
        q3 = pd.Series([0.0, 1.0, 3.0, 0.0, 2.5])
        unit = pd.Series(["unité"] * 4 + ["Kg"])
        region = pd.Series(["Centrale", "Centrale", "Kara", "Grand Lomé", "Centrale"])
        zero = pd.Series([0.0] * 5)
        assert list(classify(q3, unit, region, zero, zero)) == [
            "withheld", "count-recovered", "count-recovered", "withheld", "divided"]
        got = recover(q3, unit, region, zero, zero)
        assert np.isnan(got[0]) and np.isnan(got[3])
        assert got[1] == 1.0 and got[2] == 3.0
        assert got[4] == pytest.approx(2.5 / 1.6725)

    def test_a_recovered_zero_with_own_production_or_a_gift_gets_no_purchased_row(self):
        """Ruling 2026-11-12, "NA row only for the 11": a withheld count that recovers to 0
        is served a purchased row NA only when it reports neither own production nor a
        gift.  With either, its filed residual 0 - s07bq04 - s07bq05 is negative, so no
        purchase is implied and it stays represented by its own-production or gift rows."""
        from lsms_library.derivations import resolve_callable

        implied = resolve_callable(
            "lsms_library.countries.Togo.2021-22._.mapping:_purchase_implied")
        q3 = np.array([0.0, 0.0, 0.0, 3.0])
        q4 = np.array([0.0, 0.5, 0.0, 1.0])
        q5 = np.array([0.0, 0.0, 0.25, 0.0])
        assert list(implied(q4, q5, q3 - q4 - q5)) == [True, False, False, True]


def _same_harvest_answers(left, right):
    """Compare both answers at each harvest key, independent of row order."""
    def indexed(frame):
        keys = ["t", "i", "plot_id", "crop"]
        fields = ["condition", "condition_native"]
        return frame[keys + fields].astype("string").set_index(keys)[fields].sort_index()

    a, b = indexed(left), indexed(right)
    return a.index.is_unique and b.index.is_unique and a.equals(b)


class TestDeclared:
    def test_harvest_comparison_detects_displaced_answer_pairs(self):
        frame = pd.DataFrame({
            "t": WAVE, "i": "house", "plot_id": ["1_1", "1_2", "2_1"], "crop": "Test",
            "condition": ["pod", "bunch", "unknown_condition"],
            "condition_native": ["Gousse", "Régime", pd.NA],
        })
        assert _same_harvest_answers(frame, frame.iloc[::-1])
        for a, b in [(0, 1), (0, 2)]:
            moved = frame.copy()
            moved.loc[[a, b], "plot_id"] = frame.loc[[b, a], "plot_id"].to_numpy()
            assert not _same_harvest_answers(frame, moved)
        repeated = pd.concat([frame, frame.iloc[:1]])
        assert not _same_harvest_answers(repeated, repeated)
        assert not _same_harvest_answers(frame, frame.iloc[:-1])

    def test_crop_state_card_keeps_the_waves_own_eight_answers(self):
        from lsms_library.local_tools import df_from_orgfile

        card = df_from_orgfile(countries_root() / "Togo" / WAVE / "_" / "categorical_mapping.org",
                               name="harmonize_crop_condition_ehcvm2").set_index("Code")
        card.index = card.index.astype(int)
        assert card.index.is_unique
        assert card["Source Label"].to_dict() == CONDITION_LABEL
        assert card["Preferred Label"].to_dict() == CONDITION

    def test_all_eight_crop_states_including_unobserved_gousse(self, monkeypatch):
        """Exercise the wave producer with invented harvests and one separate sale."""
        import runpy
        import sys
        from types import SimpleNamespace

        from lsms_library import local_tools as tools
        from lsms_library.diagnostics import _check_declared_spellings

        # A second code 4 with invented wording tests that only the code drives the fold.
        codes = pd.Series([*CONDITION, 4, np.nan, 99])
        answers = codes.map(CONDITION_LABEL).mask(codes.eq(99), "Invented form")
        answers.iloc[len(CONDITION)] = "Invented wording"
        plots = range(1, len(codes) + 1)

        def source(path, *, convert_categoricals):
            if path == "../Data/s16d_me_tgo2021.dta":
                return pd.DataFrame({"grappe": [1], "menage": [1], "s16dq01": ["Test crop"],
                                     "s16dq05a": [2], "s16dq05b": ["Kg"], "s16dq06": [10]})
            assert path == "../Data/s16c_me_tgo2021.dta"
            return pd.DataFrame({
                "grappe": 1, "menage": 1, "s16cq02": 1, "s16cq03": plots, "s16cq04": "Test crop",
                "s16cq07": "Pure", "s16cq11": "Oui", "s16cq16a": plots, "s16cq16b": "Kg",
                "s16cq16d": answers if convert_categoricals else codes,
            })

        saved = {}
        monkeypatch.chdir(countries_root() / "Togo" / WAVE / "_")
        monkeypatch.setattr(sys, "path", sys.path.copy())  # the producer appends to it
        monkeypatch.setattr(tools, "get_dataframe", source)
        monkeypatch.setattr(tools, "to_parquet", lambda df, name: saved.update({name: df}))
        monkeypatch.setitem(sys.modules, "mapping", SimpleNamespace(**runpy.run_path("mapping.py")))
        runpy.run_path("crop_production.py")
        cp = saved["crop_production.parquet"]
        assert cp.index.is_unique
        got = cp.reset_index().sort_values("Quantity", ignore_index=True)
        assert got["plot_id"].tolist() == [f"1_{p}" for p in plots] + ["Farm-level"]
        assert got["condition"].tolist() == [*CONDITION.values(), "pod"] + ["unknown_condition"] * 3
        native = pd.Series([*answers, pd.NA], dtype="string")
        assert got["condition_native"].equals(native)
        assert _check_declared_spellings(cp, "crop_production").status == "pass"

    def test_a_split_good_does_not_take_2018s_bundle_label(self):
        """#833's rule.  2018's `Fromage local` is 20x this wave's `Fromage` per small
        unit and 1x its soy cheese; `Piment frais` is the one recorded exception."""
        from lsms_library.local_tools import df_from_orgfile

        table = df_from_orgfile(countries_root() / "Togo" / "_" / "categorical_mapping.org",
                                name="harmonize_food")
        label = dict(zip(table["Original Label"].astype(str).str.strip(),
                         table["Preferred Label"].astype(str).str.strip()))
        assert label["Fromage local"] == "Fromage"
        assert label["Fromage"] == "Fromage (hors soja)"
        assert label["Fromage à base de soja"] == "Fromage à base de soja"
        assert label["Arachides décortiquées"] == "Arachides décortiquées (hors pilées)"
        assert label["Arachides pilées"] == "Arachides pilées"
        assert label["Piment"] == label["Piment frais"] == "Piment frais"

    def test_every_script_of_the_wave_uses_the_waves_id(self):
        """A script on 2018's bare i would orphan its table from sample."""
        import ast

        for path in sorted((countries_root() / "Togo" / WAVE / "_").glob("*.py")):
            if path.name == "mapping.py":
                continue
            source = path.read_text(encoding="utf-8")
            names = {a.name for node in ast.walk(ast.parse(source))
                     if isinstance(node, ast.ImportFrom) and node.module == "mapping"
                     for a in node.names}
            assert names & {"household_ids", "ID_PREFIX"}, path.name

    def test_the_wave_reads_its_own_nonfood_table(self):
        """Its codes are not 2018's: 415 was Perfume there and is a mask here."""
        from lsms_library.local_tools import df_from_orgfile

        table = df_from_orgfile(countries_root() / "Togo" / WAVE / "_" / "categorical_mapping.org",
                                name="nonfood_items").set_index("Code")["Preferred Label"]
        table.index = table.index.astype(int)
        assert table[415] == "Washable Face Masks (COVID-19)"
        assert table[417] == "Perfume"
        assert table.is_unique

    def test_this_wave_prefixes_and_2018_does_not(self):
        fns = ll.Country("Togo")
        new = fns[WAVE].formatting_functions["i"]
        old = fns["2018"].formatting_functions["i"]
        # An invented cluster checked against both samples by the #2748 tests.
        assert new(pd.Series([9904, 1])) == "E2_9904001"
        assert old(pd.Series([9904, 1])) == "9904001"

    def test_the_person_id_is_one_number_in_this_wave(self):
        pid = ll.Country("Togo")[WAVE].formatting_functions["pid"]
        assert pid(3) == "3"


def _same_weights(served, expected):
    """Preserve the series tolerance and compare every key without rendering a diff."""
    actual = served.astype(float).sort_index()
    expected = expected.sort_index()
    return (actual.index.rename(None).identical(expected.index.rename(None))
            and actual.dtype == expected.dtype and actual.flags == expected.flags
            and np.allclose(actual.to_numpy(), expected.to_numpy(), rtol=1e-5, atol=1e-8))


@pytest.mark.requires_s3
class TestServed:
    @private_held_check
    def test_only_linked_households_share_their_2018_id(self):
        """GH #2748: exactly the 4,044 linked households (ehcvm_ponderations.panel == 1
        with a 2018 key) are served under their bare 2018 id; the 2,418 unlinked
        households, the 1,397 recurring keys with panel == 2 included, keep this wave's
        E2_ prefix and meet no 2018 id."""
        served = set(_served("sample").index.get_level_values("i"))
        complete = len(served) == 6462
        assert complete
        c18 = _raw("s00_me_tgo2018.dta", root=OLD_ROOT, columns=KEYS)
        bare = {f"{int(g)}0{int(m):02d}" for g, m in zip(c18["grappe"], c18["menage"])}
        linked = {f"{g}0{m:02d}" for g, m in _linked()}
        unlinked = served - linked
        correct = (len(linked) == 4044 and len(unlinked) == 2418 and served & bare == linked
                   and all(i.startswith(PREFIX) for i in unlinked)
                   and not any(i.startswith(PREFIX) for i in linked))
        assert correct
        weights = _raw("ehcvm_ponderations_tgo2021.dta", columns=KEYS + ["panel"])
        non_panel = {
            f"{int(g)}0{int(m):02d}"
            for g, m, p in zip(weights["grappe"], weights["menage"], weights["panel"])
            if int(p) != 1
        }
        recurring_non_panel = non_panel & bare
        separate = (len(recurring_non_panel) == 1397 and recurring_non_panel.isdisjoint(served)
                    and {PREFIX + i for i in recurring_non_panel} <= unlinked)
        assert separate

    @private_held_check
    def test_sample_is_the_cover_and_the_weights(self):
        cover = _raw("s00_me_tgo2021.dta", columns=KEYS + ["s00q01", "s00q04"])
        weights = _raw("ehcvm_ponderations_tgo2021.dta", columns=KEYS + ["poids"])
        s = _served("sample").droplevel("t")
        complete = (s.index.is_unique and len(s) == len(cover) == len(weights) == 6462
                    and set(s.index) == set(_ids(cover)) == set(_ids(weights)))
        assert complete
        region = {1: "Maritime", 2: "Plateaux", 3: "Centrale", 4: "Kara", 5: "Savanes",
                  6: "Grand Lomé"}
        milieu = {1: "Urbain", 2: "Rural"}
        # GH #1575's region x milieu, extended to this wave on 2026-11-12: this file's own
        # labels, so code 6 is `Grand Lomé`, never 2018's `Lomé commune`.
        by_id = dict(zip(_ids(cover), cover["s00q01"].map(region) + " " + cover["s00q04"].map(milieu)))
        # Check every household's value (#1575) without printing keys on failure.
        strata = s["strata"].to_dict()
        same_strata = strata == by_id
        stamped = s["Derivation"].eq("Togo::sample::region-milieu-stratum").all()
        assert same_strata and stamped
        # Weights come back at mean 1 in the wave, each household keeping its share.
        raw = pd.Series(weights["poids"].to_numpy() / weights["poids"].mean(), index=_ids(weights))
        cross_section = _same_weights(s["weight"], raw)
        assert cross_section
        # The proxy is normalized over the links only. Check coverage before lookup.
        linked = [f"{g}0{m:02d}" for g, m in _linked()]
        covered = len(linked) == 4044 and set(linked) <= set(s.index)
        assert covered
        on = raw.loc[linked] / raw.loc[linked].mean()
        proxy = _same_weights(s.loc[linked, "panel_weight"], on)
        unlinked = s.drop(index=linked)
        masked = len(unlinked) == 2418 and unlinked["panel_weight"].isna().all()
        assert proxy and masked

    @private_held_check
    def test_the_registered_inputs_rederive_the_served_strata(self):
        key = "Togo::sample::region-milieu-stratum"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            inputs = ll.Country("Togo").derivation_inputs(key, wave=WAVE)
        rec = ll.Country("Togo").derivations()[key]
        rebuilt = pd.Series([rec.resolve()(r, m) for r, m in zip(inputs["s00q01"], inputs["s00q04"])],
                            index=inputs.index.droplevel("t"))
        served = _served("sample").droplevel("t")["strata"]
        matches = len(rebuilt) == len(served) and (rebuilt.reindex(served.index) == served).all()
        assert matches

    @private_held_check
    def test_the_cluster_point_is_constant_within_a_grappe(self):
        cover = _raw("s00_me_tgo2021.dta")
        points = cover.groupby("grappe")[["GPS__Latitude", "GPS__Longitude"]].nunique()
        assert (points == 1).all(axis=None)
        c = _served("cluster_features")
        assert len(c) == cover["grappe"].nunique() == 540
        expected = cover.groupby("grappe")["GPS__Latitude"].first()
        expected.index = expected.index.astype(str)
        got = c.droplevel("t")["Latitude"].astype(float)
        pd.testing.assert_series_equal(got.sort_index(), expected.sort_index(),
                                       check_names=False, check_index_type=False)

    @private_held_check
    def test_roster_people_sex_and_relationship_are_the_files(self):
        s01 = _raw("s01_me_tgo2021.dta")
        r = _served("household_roster").reset_index()
        assert len(r) == len(s01) == 28815
        key = pd.MultiIndex.from_arrays([_ids(s01), s01["membres__id"].astype(str)])
        sex = pd.Series(s01["s01q01"].map({1: "M", 2: "F"}).to_numpy(), index=key)
        got = pd.Series(r["Sex"].astype(str).to_numpy(),
                        index=pd.MultiIndex.from_arrays([r["i"], r["pid"]]))
        assert got.sort_index().equals(sex.sort_index())
        assert (r.groupby("i")["Generation"].apply(lambda g: (g == 0).any())).all()

    @private_held_check
    def test_age_agrees_with_the_surveys_own_derived_age(self):
        ind = _raw("ehcvm_individu_tgo2021.dta")
        own = pd.Series(ind["age"].to_numpy(dtype=float),
                        index=pd.MultiIndex.from_arrays([_ids(ind), ind["numind"].astype(str)]))
        r = _served("household_roster").reset_index()
        age = pd.Series(pd.to_numeric(r["Age"], errors="coerce").to_numpy(dtype=float),
                        index=pd.MultiIndex.from_arrays([r["i"], r["pid"]]))
        both = pd.concat({"own": own, "age": age}, axis=1).dropna()
        assert len(both) >= 28800
        assert ((both["own"] - both["age"]).abs() <= 1).mean() > 0.98

    @private_held_check
    def test_people_join_across_tables(self):
        r = _served("household_roster").reset_index()
        e = _served("individual_education").reset_index()
        assert set(zip(r["i"], r["pid"])) == set(zip(e["i"], e["pid"]))

    @private_held_check
    def test_step_follows_the_label_not_the_code(self):
        s20 = _raw("s20a_me_tgo2021.dta")
        # The file's codes run the other way from the served step.
        step = s20["s20aq05"].map({1: 4, 2: 3, 3: 2, 4: 1})
        expected = pd.Series(step.to_numpy(), index=_ids(s20)).dropna().astype(int)
        got = _served("subjective_well_being").reset_index().set_index("i")["Own Step"]
        pd.testing.assert_series_equal(got.astype(int).sort_index(), expected.sort_index(),
                                       check_names=False, check_dtype=False)

    @private_held_check
    def test_housing_reads_the_roof_and_floor_of_this_wave(self):
        s11 = _raw("s11_me_tgo2021.dta")
        h = _served("housing").reset_index().set_index("i")
        roof = {1: "Concrete", 2: "Clay Tiles", 3: "Iron Sheets", 4: "Thatch", 5: "Mud",
                6: "Thatch", 7: "Mats", 8: "Other"}
        expected = pd.Series(s11["s11q19"].map(roof).to_numpy(), index=_ids(s11))
        assert h["Roof"].astype(str).sort_index().equals(expected.sort_index())

    @private_held_check
    def test_assets_are_the_owned_lines_of_the_file(self):
        s12 = _raw("s12_me_tgo2021.dta")
        a = _served("assets")
        assert len(a) == len(s12) == 33619
        assert a["Quantity"].astype(float).sum() == pytest.approx(s12["s12q03"].sum())
        assert a["Value"].astype(float).sum() == pytest.approx(s12["s12q09"].sum())
        # Every label in the file has a harmonized name in Togo's table.
        labels = set(_raw("s12_me_tgo2021.dta", labels=True)["s12q01"].astype(str))
        assert not labels & set(a.index.get_level_values("j"))

    @private_held_check
    def test_a_shock_row_is_a_shock_the_household_reported(self):
        s14 = _raw("s14b_me_tgo2021.dta")
        s = _served("shocks")
        hit = s14[s14["s14bq02"] == 1]
        assert set(s.index.get_level_values("i")) <= set(_ids(hit))
        # The first coping strategy of a row is the column ranked 1 in the file.
        ranked = hit.filter(regex=r"s14bq05__\d+$")
        assert len(s) > 0
        assert s["HowCoped0"].notna().sum() <= (ranked == 1).any(axis=1).sum()

    @private_held_check
    def test_food_effects_read_purchases_and_stock_not_the_herd(self):
        """Ruling GH #1556 / #1561: AffectedConsumption is food purchases (s14bq04f),
        AffectedFoodStock food stocks (s14bq04e); s14bq04d is the herd."""
        s14 = _raw("s14b_me_tgo2021.dta", labels=True)
        answered = s14[s14["s14bq04a"].notna()]
        effect = {"Diminué": True, "Augmenté": True, "Inchangé": False, "Non-concerné": False}
        purchases = answered["s14bq04f"].astype(str).map(effect).astype(bool)
        stock = answered["s14bq04e"].astype(str).map(effect).astype(bool)
        herd = answered["s14bq04d"].astype(str).map(effect).astype(bool)
        s = _served("shocks")
        # GH #1958: every reported shock is a row; the effects are on the answered ones.
        assert len(s) == (s14["s14bq02"].astype(str) == "Oui").sum() == 7229
        assert s["AffectedIncome"].notna().sum() == len(answered) == 2666
        assert s["AffectedConsumption"].astype("boolean").sum() == purchases.sum()
        assert s["AffectedFoodStock"].astype("boolean").sum() == stock.sum()
        assert len({purchases.sum(), stock.sum(), herd.sum()}) == 3

    @private_held_check
    def test_other_strategy_is_served_though_its_column_says_oui(self):
        s14 = _raw("s14b_me_tgo2021.dta", labels=True)
        answered = s14[s14["s14bq04a"].notna()]
        oui = (answered["s14bq05__25"].astype(str) == "Oui").sum()
        s = _served("shocks")
        assert oui == 26
        assert (s["HowCoped0"].astype("string") == "Autre stratégie").sum() == oui
        # Every followed-up shock has a first strategy (GH #1958 adds rows with none).
        assert s["HowCoped0"].notna().sum() == len(answered)
        # GH #1731: all 26 choose option 25 alone, so none carries the inferred-rank key,
        # and the hook writes no Derivation column (as Mali; PR #2172 review).
        assert "Derivation" not in s.columns

    @private_held_check
    def test_only_column_25_of_the_coping_grid_is_not_ranked(self):
        s14 = _raw("s14b_me_tgo2021.dta", labels=True)
        ranks = {"Non", "Première stratégie", "Deuxième strategie", "Troisième stratégie"}
        off = [n for n in range(1, 27)
               if not set(s14[f"s14bq05__{n}"].dropna().astype(str)) <= ranks]
        assert off == [25]

    @private_held_check
    def test_fies_score_counts_the_yes_answers(self):
        s08 = _raw("s08a_me_tgo2021.dta")
        items = s08[[f"s08aq0{n}" for n in range(1, 9)]]
        yes = pd.Series((items == 1).sum(axis=1).to_numpy(), index=_ids(s08))
        got = _served("food_security").reset_index().set_index("i")["FIES_score"].astype(int)
        pd.testing.assert_series_equal(got.sort_index(), yes.reindex(got.index).sort_index(),
                                       check_names=False, check_dtype=False)

    @private_held_check
    def test_interview_dates_are_the_covers(self):
        cover = _raw("s00_me_tgo2021.dta")
        d = _served("interview_date").xs(1, level="visit").reset_index().set_index("i")
        expected = pd.Series(pd.to_datetime(cover["s00q23a"]).to_numpy(), index=_ids(cover))
        got = pd.to_datetime(d["Interview start"])
        assert (got.sort_index() == expected.reindex(got.index).sort_index()).all()

    def _answer(self):
        """The oracle's own inversion of the producer's factor (ruling 2026-11-12, "Invert,
        registered"), from the codes and the cover's labels, with its own factor table."""
        s07 = _raw("s07b_me_tgo2021.dta")
        cover = _raw("s00_me_tgo2021.dta", labels=True)[["grappe", "menage", "s00q01"]]
        s07 = s07.merge(cover, on=["grappe", "menage"], how="left", validate="many_to_one")
        q3 = s07["s07bq03a"].astype(float)
        q4 = s07["s07bq04"].fillna(0).astype(float)
        q5 = s07["s07bq05"].fillna(0).astype(float)
        region = s07["s00q01"].astype(str)
        own_or_gift = (q4 > 0) | (q5 > 0)
        lome = region == "Grand Lomé"
        f = region.map(FACTOR).where(~(lome & own_or_gift), 1.2)
        count = s07["s07bq03b"] == 147
        k = np.ceil(q3 / f - 1e-9)
        floors = np.isclose(np.floor(k * f + 1e-9), q3) & np.isclose(q3, q3.round())
        quarter = np.isclose(q3 / f * 4, (q3 / f * 4).round())
        answer = (q3 / f).where(~count, k)
        # A count outside Grand Lomé that recovers to 0 (filed 0) is withheld too: ruling
        # 2026-11-12, "Recover; a 0 becomes NA".  It is served a purchased row NA only when
        # it reports neither own production nor a gift (ruling 2026-11-12, "NA row only for
        # the 11"): a filed 0 with own production or a gift has a negative filed residual,
        # so no purchase is implied and none is invented.
        zero = count & ~lome & (q3 == 0)
        withheld = count & ((lome & ~own_or_gift) | (~lome & ~floors) | zero
                            | (lome & own_or_gift & ((q3 <= 0) | ~quarter)))
        answer = answer.where(~(count & lome & own_or_gift), q3 / 1.2).where(~withheld)
        answer = answer.where(~np.isclose(answer, q4 + q5, rtol=1e-6, atol=1e-6), q4 + q5)
        implied = withheld & ((~own_or_gift) | (q3 - q4 - q5 > 1e-6))
        return s07, answer, withheld, implied, q4, q5

    @private_held_check
    def test_food_acquired_sums_are_the_files(self):
        s07, answer, withheld, implied, q4, q5 = self._answer()
        qty = (answer - q4 - q5).clip(lower=0)
        same = ((s07["s07bq03b"] == s07["s07bq07b"]) & (s07["s07bq03c"] == s07["s07bq07c"])
                & (s07["s07bq07a"] > 0))
        value = (qty * s07["s07bq08"] / s07["s07bq07a"]).where(same)
        f = _served("food_acquired")
        side = f.groupby(level="s")[["Quantity", "Expenditure"]].sum()
        assert side.loc["purchased", "Quantity"] == pytest.approx(qty.sum())
        assert side.loc["purchased", "Expenditure"] == pytest.approx(value.sum())
        assert side.loc["produced", "Quantity"] == pytest.approx(s07["s07bq04"].fillna(0).sum())
        assert side.loc["inkind", "Quantity"] == pytest.approx(s07["s07bq05"].sum())
        assert f.loc[f.index.get_level_values("s") != "purchased", "Expenditure"].isna().all()
        purchased = f.xs("purchased", level="s")
        assert int(purchased["Quantity"].isna().sum()) == int(implied.sum()) > 3000
        assert purchased.loc[purchased["Quantity"].isna(), "Expenditure"].isna().all()
        assert f.index.is_unique

    @private_held_check
    def test_the_factor_is_gone_from_the_residual(self):
        """11,952 of 12,963 Jamais rows had a positive residual as filed (2018: 166); the
        recovered answer leaves the genuine ones, each at least 0.01."""
        s07, answer, withheld, implied, q4, q5 = self._answer()
        jamais = s07["s07bq06"] == 5
        filed = s07["s07bq03a"] - q4 - q5
        assert int((jamais & (filed > 0)).sum()) > 11000
        left = jamais & ((answer - q4 - q5) > 0)
        assert int(left.sum()) < 400
        assert ((answer - q4 - q5)[left] >= 0.01).all()

    @private_held_check
    def test_the_new_keys_are_on_the_rows_they_name(self):
        f = _served("food_acquired")
        d = f["Derivation"].fillna("")
        s = f.index.get_level_values("s")
        for name in ("regional-factor-divided-out", "floored-count-recovered",
                     "floored-count-withheld"):
            on = d.str.contains(f"Togo::food_acquired::s07bq03a-{name}", regex=False)
            assert on.any() and (s[on.to_numpy()] == "purchased").all(), name
        held = d.str.contains("floored-count-withheld", regex=False).to_numpy()
        assert f.loc[held, "Quantity"].isna().all() and f.loc[held, "Expenditure"].isna().all()
        assert f.loc[~held, "Quantity"].notna().all()

    @private_held_check
    def test_the_deletion_entry_returns_the_rows_the_division_removed(self):
        """Red team r2, N4: a row with a positive filed residual and none after the division
        has no purchased row to carry a key, so the `rows: 0` entry's inputs are exactly
        those source rows, and no served row carries the key."""
        s07, answer, withheld, implied, q4, q5 = self._answer()
        filed = s07["s07bq03a"] - q4 - q5
        removed = (~withheld & (filed > 0) & ~((answer - q4 - q5) > 0)).to_numpy()
        c = ll.Country("Togo")
        key = "Togo::food_acquired::s07bq03a-purchase-removed-by-division"
        assert c.derivations()[key].rows == 0
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            raw = c.derivation_inputs(key, wave=WAVE)
        assert len(raw) == int(removed.sum()) > 20000
        expected = sorted(np.asarray(_ids(s07), dtype=object)[removed])
        assert sorted(raw.index.get_level_values("i").astype(str)) == expected
        served = _served("food_acquired")["Derivation"].fillna("")
        assert not served.str.contains(key, regex=False).any()

    @private_held_check
    def test_the_inputs_rederive_the_recovered_quantity(self):
        c = ll.Country("Togo")
        key = "Togo::food_acquired::s07bq03a-regional-factor-divided-out"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            raw = c.derivation_inputs(key, wave=WAVE)
        fn = c.derivations()[key].resolve()
        got = fn(raw["s07bq03a"], raw["s07bq03b"], raw["s00q01"], raw["s07bq04"], raw["s07bq05"])
        # The producer's value is recoverable: filed over recovered is the factor.
        ratio = pd.Series(raw["s07bq03a"].to_numpy() / got).round(4)
        assert set(ratio.unique()) <= set(FACTOR.values()) | {1.2}

    @private_held_check
    def test_the_purchase_unit_reads_as_the_code_says(self):
        """Without the wave's map, 15,412 rows read as another unit (all sachets)."""
        from lsms_library.ehcvm import unit_match

        labels = _raw("s07b_me_tgo2021.dta", labels=True)
        codes = _raw("s07b_me_tgo2021.dta")
        by_code = ((codes["s07bq03b"] == codes["s07bq07b"])
                   & (codes["s07bq03c"] == codes["s07bq07c"])).to_numpy()
        fn = ll.Country("Togo")[WAVE].formatting_functions["LastPurchaseUnitCode"]
        last = labels["s07bq07b"].map(fn)
        got = unit_match(labels["s07bq03b"], labels["s07bq03c"],
                         last, labels["s07bq07c"]).to_numpy()
        assert (got == by_code).all()
        raw = unit_match(labels["s07bq03b"], labels["s07bq03c"],
                         labels["s07bq07b"], labels["s07bq07c"]).to_numpy()
        assert (raw != by_code).sum() > 15000

    @private_held_check
    def test_unit_labels_are_the_codes_ehcvm_units_name(self):
        """u agrees with 2018's across the file's lower-case labels; the size rides."""
        f = _served("food_acquired")
        bases = {u.split(" (")[0] for u in f.index.get_level_values("u").unique()}
        assert {"Sachet", "Tas", "Unité", "Boîte", "Morceau", "Panier"} <= bases
        assert not bases & {"sachet", "tas", "unité", "boîte", "morceau", "panier"}
        assert not {u for u in f.index.get_level_values("u").unique() if u.startswith("Kg (")}
        # The file labels three codes 2018's has no name for.
        assert {"Main", "Tête"} <= bases

    @private_held_check
    def test_every_item_label_of_the_file_is_mapped(self):
        from lsms_library.local_tools import df_from_orgfile

        table = df_from_orgfile(countries_root() / "Togo" / "_" / "categorical_mapping.org",
                                name="harmonize_food")
        keys = set(table["Original Label"].astype(str).str.strip())
        labels = set(_raw("s07b_me_tgo2021.dta", labels=True)["s07bq01"].astype(str).str.strip())
        assert not labels - keys

    @private_held_check
    def test_crop_production_is_the_harvest_rows_and_each_sale_once(self):
        s16c = _raw("s16c_me_tgo2021.dta")
        s16c = s16c[s16c["s16cq04"].notna()]
        s16d = _raw("s16d_me_tgo2021.dta").drop_duplicates()
        sales = s16d[(s16d["s16dq05a"] > 0) | (s16d["s16dq06"] > 0)]
        keys = pd.Series(1, index=pd.MultiIndex.from_arrays([_ids(sales), sales["s16dq01"]]))
        assert keys.index.is_unique and len(sales) == 5976
        cp = _served("crop_production")
        assert cp.index.is_unique
        plots = cp[cp.index.get_level_values("plot_id") != "Farm-level"]
        assert len(plots) == len(s16c) == 10877
        assert plots["Quantity"].astype(float).sum() == pytest.approx(s16c["s16cq16a"].sum())
        assert cp["Value_sold"].astype(float).sum() == pytest.approx(sales["s16dq06"].sum())
        assert cp["Quantity_sold"].astype(float).sum() == pytest.approx(sales["s16dq05a"].sum())
        assert cp["Value_sold"].notna().sum() == len(sales)

    @private_held_check
    def test_a_sale_is_on_its_single_row_or_on_one_farm_level_row(self):
        s16c = _raw("s16c_me_tgo2021.dta")
        s16c = s16c[s16c["s16cq04"].notna()]
        s16d = _raw("s16d_me_tgo2021.dta").drop_duplicates()
        sales = s16d[(s16d["s16dq05a"] > 0) | (s16d["s16dq06"] > 0)]
        lines = s16c.groupby(["grappe", "menage", "s16cq04"]).size()
        count = lines.reindex(pd.MultiIndex.from_frame(
            sales[["grappe", "menage", "s16dq01"]])).fillna(0).to_numpy()
        cp = _served("crop_production").reset_index()
        farm = cp[cp["plot_id"] == "Farm-level"]
        assert len(farm) == (count > 1).sum()
        assert farm["Quantity"].isna().all() and farm["Value_sold"].notna().all()
        assert (farm["u"] == "Unknown").all() and farm["Derivation"].isna().all()
        keyed = cp["Derivation"].astype("string").str.contains("hh-crop-sale-single-row",
                                                               regex=False).fillna(False)
        assert keyed.sum() == (count == 1).sum()
        assert (count == 0).sum() == 0

    @private_held_check
    def test_the_window_key_is_on_the_unfinished_rows_that_record_a_quantity(self):
        s16c = _raw("s16c_me_tgo2021.dta")
        expected = ((s16c["s16cq11"] == 2) & s16c["s16cq16a"].notna()).sum()
        cp = _served("crop_production")
        keyed = cp["Derivation"].astype("string").str.contains("harvest-to-date",
                                                               regex=False).fillna(False)
        assert keyed.sum() == expected == 111

    @private_held_check
    def test_the_inputs_join_to_the_keyed_rows(self):
        c = ll.Country("Togo")
        cp = _served("crop_production").reset_index()
        for name, count in (("hh-crop-sale-single-row", None), ("harvest-to-date", 111)):
            key = f"Togo::crop_production::{name}"
            raw = c.derivation_inputs(key, wave=WAVE)
            keyed = cp[cp["Derivation"].astype("string").str.contains(name, regex=False).fillna(False)]
            assert set(zip(keyed["i"], keyed["crop"])) <= set(raw.index.droplevel("t"))
            if count:
                assert len(raw) == count

    @private_held_check
    def test_plot_inputs_read_the_purchase_not_the_gift(self):
        s16b = _raw("s16b_me_tgo2021.dta")
        from tests.s16b_oracle import reviewed_answers
        s16b = reviewed_answers(s16b, "Togo", "2021-22")
        s16b = s16b[s16b["s16bq02"] == 1]
        p = _served("plot_inputs")
        assert len(p) == len(s16b)
        assert p["Purchased"].astype("boolean").sum() == (s16b["s16bq08"] == 1).sum()
        assert p["Received_as_gift"].astype("boolean").sum() == (s16b["s16bq05"] == 1).sum()
        # GH #2343 (ruling 2026-12-23): the organic totals of 98 under corralling and the named 99 are
        # served unknown, keyed; derivation_inputs returns the released values.
        keyed = p["Derivation"].astype("string").str.contains(
            "Togo::plot_inputs::organic-total-98-unknown", regex=False).fillna(False)
        released = ll.Country("Togo").derivation_inputs(
            "Togo::plot_inputs::organic-total-98-unknown", wave=WAVE)["s16bq03a"]
        assert int(keyed.sum()) == len(released) == 8 and p.loc[keyed, "Quantity"].isna().all()
        assert p["Quantity"].astype(float).sum() == pytest.approx(
            s16b["s16bq03a"].astype(float).sum() - released.astype(float).sum())
        assert p["Quantity_purchased"].astype(float).sum() == pytest.approx(s16b["s16bq09a"].sum())
        assert p["Quantity_received_as_gift"].astype(float).sum() == pytest.approx(s16b["s16bq07a"].sum())
        # The two seed slots 2018's table did not name are not lost in a catch-all.
        crops = p.index.get_level_values("crop").to_series()
        assert crops.eq("Arachide").sum() == (s16b["s16bq01"] == 19).sum()
        assert crops.eq("Hévéa, teck").sum() == (s16b["s16bq01"] == 21).sum()

    @private_held_check
    def test_plot_features_area_prefers_the_measure(self):
        s16a = _raw("s16a_me_tgo2021.dta")
        f = _served("plot_features").reset_index()
        assert len(f) == len(s16a) == 9182
        estimate = s16a["s16aq09a"].where(s16a["s16aq09b"] == 1, s16a["s16aq09a"] / 10000)
        area = s16a["s16aq47"].astype(float).where(s16a["s16aq45"] == 1, estimate)
        area = area.where(area > 0)
        assert f["Area"].astype(float).sum() == pytest.approx(area.sum())

    @private_held_check
    def test_plot_labor_totals_are_the_grids(self):
        s16a = _raw("s16a_me_tgo2021.dta")
        family = s16a.filter(regex=r"^s16aq(33|35|37)b_\d+$").fillna(0).to_numpy().sum()
        hired = 0.0
        wage = 0.0
        for base in ("s16aq39", "s16aq41", "s16aq43"):
            for n in range(1, 5):
                hired += (s16a[f"{base}a_{n}"] * s16a[f"{base}b_{n}"]).sum()
                wage += s16a[f"{base}c_{n}"].fillna(0).sum()
        got = _served("plot_labor").groupby(level="source")[["PersonDays", "Wage"]].sum()
        assert got.loc["family", "PersonDays"] == pytest.approx(family)
        assert got.loc["hired", "PersonDays"] == pytest.approx(hired)
        assert got.loc["hired", "Wage"] == pytest.approx(wage)

    @private_held_check
    def test_livestock_is_the_roster(self):
        s17 = _raw("s17_me_tgo2021.dta")
        got = _served("livestock")
        assert len(got) == len(s17)
        assert got["HeadCount"].astype(float).sum() == pytest.approx(s17["s17q06"].sum())
        assert got["HeadSold"].astype(float).sum() == pytest.approx(s17["s17q10"].sum())
        cattle = got.xs("Cattle", level="animal")["HeadCount"].astype(float).sum()
        assert cattle == pytest.approx(s17.loc[s17["s17q01"] == 1, "s17q06"].sum())

    @private_held_check
    def test_people_last7days_carries_every_member(self):
        s04 = _raw("s04a_me_tgo2021.dta")
        got = _served("people_last7days")
        assert len(got) == len(s04) == 28815
        assert got["farm_work"].astype("boolean").sum() == (s04["s04q06"] == 1).sum()
        assert got["wage_work"].astype("boolean").sum() == (s04["s04q08"] == 1).sum()

    @private_held_check
    def test_every_nonfood_label_is_in_the_waves_own_table(self):
        from lsms_library.local_tools import df_from_orgfile

        table = df_from_orgfile(countries_root() / "Togo" / WAVE / "_" / "categorical_mapping.org",
                                name="nonfood_items")
        got = set(_served("nonfood_expenditures").index.get_level_values("j"))
        assert got <= set(table["Preferred Label"].astype(str).str.strip())

    @private_held_check
    def test_nonfood_items_follow_the_label_not_the_code(self):
        got = _served("nonfood_expenditures")
        assert got.index.is_unique
        by_window = got.groupby("RecallWindow")["Expenditure"].sum()
        for letter, window in dict(b="7 days", c="30 days", d="3 months", e="6 months",
                                   f="12 months").items():
            raw = _raw(f"s09{letter}_me_tgo2021.dta")
            assert by_window[window] == pytest.approx(raw[f"s09{letter}q03"].sum())
        s09d = _raw("s09d_me_tgo2021.dta")
        mask = got.xs("Washable Face Masks (COVID-19)", level="j")["Expenditure"].astype(float).sum()
        assert mask == pytest.approx(s09d.loc[s09d["s09dq01"] == 415, "s09dq03"].sum())

    def _harvest_rows(self):
        s16c = _raw("s16c_me_tgo2021.dta")
        return s16c[s16c["s16cq04"].notna()]

    @private_held_check
    def test_condition_and_the_answer_are_the_files_by_code(self):
        labels = get_dataframe(ROOT / "s16c_me_tgo2021.dta", categories_only=True)
        labelled = labels["s16cq16d"] == CONDITION_LABEL
        assert labelled, "harvest condition codebook changed"
        harvest = self._harvest_rows()
        codes = harvest["s16cq16d"]
        observed = set(codes.dropna()) == set(CONDITION) - {4}
        assert observed, "harvest condition code coverage changed"
        cp = _served("crop_production")
        plots = cp[cp.index.get_level_values("plot_id") != "Farm-level"]

        from lsms_library.local_tools import df_from_orgfile
        table = df_from_orgfile(countries_root() / "Togo" / "_" / "categorical_mapping.org",
                                name="harmonize_food")
        preferred = dict(zip(table["Original Label"].str.strip(),
                             table["Preferred Label"].str.strip()))
        crop = harvest["s16cq04"].map(labels["s16cq04"]).astype("string").str.strip()
        want = pd.DataFrame({
            "t": WAVE, "i": _ids(harvest),
            "plot_id": [f"{int(f)}_{int(p)}"
                        for f, p in zip(harvest["s16cq02"], harvest["s16cq03"])],
            "crop": crop.map(lambda name: preferred.get(name, name)),
            "condition": codes.map(CONDITION).fillna("unknown_condition"),
            "condition_native": codes.map(CONDITION_LABEL),
        })
        matches = _same_harvest_answers(plots.reset_index(), want)
        assert matches, "a harvest key, state or native answer differs from the survey"

    @private_held_check
    def test_promoted_states_keep_their_native_answers(self):
        cp = _served("crop_production").reset_index()
        for answer, rows in (("Tubercule", 1008), ("Régime", 24)):
            count_matches = cp["condition_native"].eq(answer).sum() == rows
            assert count_matches
        for code in (3, 4, 5):
            native = cp["condition_native"].eq(CONDITION_LABEL[code]).fillna(False)
            canonical = cp["condition"].eq(CONDITION[code])
            same_rows = native.astype(bool).equals(canonical.astype(bool))
            assert same_rows, "a promoted crop state and its native answer disagree"

    @private_held_check
    def test_a_farm_level_row_has_no_state(self):
        cp = _served("crop_production").reset_index()
        farm = cp[cp["plot_id"] == "Farm-level"]
        assert (farm["condition"] == "unknown_condition").all()
        assert farm["condition_native"].isna().all()

    @private_held_check
    def test_a_null_harvest_stays_na_with_an_unknown_unit(self):
        """As ruled for Mali: `Recolte nulle` is not written in as a zero."""
        s16c = self._harvest_rows()
        null = s16c["s16cq11"] == 3
        assert null.sum() == 258
        assert s16c.loc[null, "s16cq16a"].isna().all() and s16c.loc[null, "s16cq16b"].isna().all()
        cp = _served("crop_production")
        assert not (pd.to_numeric(cp["Quantity"], errors="coerce") == 0).sum() > (s16c["s16cq16a"] == 0).sum()
