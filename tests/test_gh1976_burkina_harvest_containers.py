"""GH #1976: Out-of-sample & R32 valuation cross-check for Burkina Faso harvest containers.

Offline tests verify the audit metrics, line-total / single-unit-as-total
detectors, R32 valuation cross-check math, acceptance-bar verdict logic,
non-mutating impact simulator and the exclusion of audit code from builds.
The registered harvest conversion has its own unit and provenance tests.

``@requires_s3`` tests run directly against the projected L1 Burkina Faso
sources (2014 EMC, 2018-19 EHCVM, 2021-22 Panel & Cross_Section) and pin the
pre-ruling measurements and confirm the 31 December 2026 harvest decision.
Only missing harvest kg in EHCVM Sac gros and Tine receive a weight.
"""
from __future__ import annotations

import ast
import importlib.util
import pathlib
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _burkina_harvest_container_audit as audit
from lsms_library.derivations import records_for, resolve_callable
from lsms_library.paths import countries_root

COUNTRY = "Burkina_Faso"
KEY = "Burkina_Faso::crop_production::harvest-container-kg"
MODULE = "lsms_library.countries.Burkina_Faso._.burkina_faso:"


class TestOfflineAuditLogic:
    def test_audit_emc_y09c_separates_line_totals_and_builds_crop_medians(self):
        emc = pd.DataFrame({
            "Y09A": [1, 2, 3, 5, 1, 2, 1, 4, 2, 3],
            "Y09B": [
                "Sac gros (100kg)", "Sac gros (100kg)", "Sac gros (100kg)",
                "Sac gros (100kg)", "Sac moyen (50kg)", "Sac moyen (50kg)",
                "Tine", "Tine", "Tine", "Tine",
            ],
            "Y09C": [100, 100, 300, 500, 50, 100, 20, 80, 16, 16],
            "crop": [
                "Sorgho", "Sorgho", "Sorgho", "Sorgho",
                "Niébé", "Niébé",
                "Niébé", "Niébé", "Arachide", "Arachide",
            ],
        })
        unit_df, crop_df, clean_medians = audit.audit_emc_y09c(emc, min_crop_n=2)
        u = unit_df.set_index("unit")
        # Sac gros: rows 2 (3*100=300) and 3 (5*100=500) are exact line totals and >250
        assert int(u.loc["Sac gros", "n"]) == 4
        assert int(u.loc["Sac gros", "exact_line_total_n"]) == 2
        assert int(u.loc["Sac gros", "above_250_n"]) == 2
        assert int(u.loc["Sac gros", "n_clean"]) == 2
        assert u.loc["Sac gros", "med_clean"] == pytest.approx(100.0)
        # Sac moyen: row 5 (2*50=100) is an exact line total
        assert int(u.loc["Sac moyen", "exact_line_total_n"]) == 1
        assert int(u.loc["Sac moyen", "n_clean"]) == 1
        # Tine: row 7 (4*20=80) is an exact line total; Arachide clean median is 16
        assert int(u.loc["Tine", "exact_line_total_n"]) == 1
        assert clean_medians["Tine"]["Arachide"] == pytest.approx(16.0)
        assert not crop_df.empty

    def test_evaluate_oos_kg_per_unit_excludes_9999_and_flags_single_unit_entries(self):
        df = pd.DataFrame({
            "qty_sold": [1, 2, 5, 4, 3, 2, 4],
            "kg_sold": [100, 200, 100, 9999, 60, 40, 20],
            "unit": ["Sac gros", "Sac gros", "Sac gros", "Sac gros", "Tine", "Tine", "Tine"],
            "crop": ["Maïs", "Maïs", "Maïs", "Maïs", "Niébé", "Niébé", "Arachide"],
            "condition": ["shelled", "shelled", "shelled", "shelled", "shelled", "shelled", "unshelled"],
        })
        res = audit.evaluate_oos_kg_per_unit(df, qty_col="qty_sold", kg_col="kg_sold", min_group_n=2)
        ov = res["overall"].set_index("unit")
        # Sac gros: 9999 excluded -> n=3; row (qty=5, kg=100) flagged as single-unit-as-total
        assert int(ov.loc["Sac gros", "n"]) == 3
        assert int(ov.loc["Sac gros", "looks_single_unit_n"]) == 1
        assert int(ov.loc["Sac gros", "exact_nom_on_qty_gt1_n"]) == 1
        assert int(ov.loc["Sac gros", "excl_single_n"]) == 2
        assert ov.loc["Sac gros", "excl_single_in_075_133_pct"] == pytest.approx(100.0)
        # Tine: row (qty=4, kg=20) flagged as single-unit-as-total
        assert int(ov.loc["Tine", "n"]) == 3
        assert int(ov.loc["Tine", "looks_single_unit_n"]) == 1
        assert ov.loc["Tine", "excl_single_med_obs"] == pytest.approx(20.0)

    def test_r32_valuation_crosscheck_unweighted_and_kg_weighted(self):
        # Crop A kg price = 200 FCFA/kg (5 sales)
        # Sac gros: 2 sales at 20,000/sac (ratio 1.0), plus 1 huge mis-coded sale qty=100 at 200/unit (ratio 0.01)
        # Sac moyen: 2 sales at 15,000/sac (implied 75 kg -> ratio 1.5)
        sales = pd.DataFrame({
            "crop": ["A"] * 10,
            "condition": ["shelled"] * 10,
            "unit": ["Kg"] * 5 + ["Sac gros", "Sac gros", "Sac gros", "Sac moyen", "Sac moyen"],
            "qty_sold": [10, 20, 15, 25, 30, 1, 2, 100, 1, 2],
            "val_sold": [2000, 4000, 3000, 5000, 6000, 20000, 40000, 20000, 15000, 30000],
        })
        by_u, by_c = audit.r32_valuation_crosscheck(sales, min_kg_n=5, match_condition=False)
        u = by_u.set_index("unit")
        # Sac gros unweighted median is 1.0, but kg-weighted collapses because qty=100 adds 10,000 cand kg
        assert u.loc["Sac gros", "r32_med"] == pytest.approx(1.0)
        expected_kw = (80000.0 / 200.0) / (103.0 * 100.0)
        assert u.loc["Sac gros", "kg_weighted_ratio"] == pytest.approx(expected_kw)
        # Sac moyen implied kg = 75, r32_med = 1.5, kg_weighted_ratio = 1.5
        assert u.loc["Sac moyen", "med_implied_kg"] == pytest.approx(75.0)
        assert u.loc["Sac moyen", "r32_med"] == pytest.approx(1.5)
        assert u.loc["Sac moyen", "kg_weighted_ratio"] == pytest.approx(1.5)
        assert set(by_c["unit"]) == {"Sac gros", "Sac moyen"}

    def test_evaluate_against_bar_scores_pass_and_fail_containers(self):
        oos = pd.DataFrame([
            {"unit": "Sac gros", "med_log_ratio": 0.0, "med_abs_log": 0.0, "in_075_133_pct": 77.2, "in_05_20_pct": 89.2},
            {"unit": "Sac moyen", "med_log_ratio": 0.0, "med_abs_log": 0.223, "in_075_133_pct": 54.0, "in_05_20_pct": 76.4},
            {"unit": "Tine", "med_log_ratio": 0.0, "med_abs_log": 0.182, "in_075_133_pct": 66.5, "in_05_20_pct": 80.2},
        ])
        r18 = pd.DataFrame([
            {"unit": "Sac gros", "r32_med": 0.889, "kg_weighted_ratio": 0.823, "in_05_20_pct": 90.9},
            {"unit": "Sac moyen", "r32_med": 1.270, "kg_weighted_ratio": 1.295, "in_05_20_pct": 78.5},
            {"unit": "Tine", "r32_med": 0.987, "kg_weighted_ratio": 0.979, "in_05_20_pct": 85.6},
        ])
        r21 = pd.DataFrame([
            {"unit": "Sac gros", "r32_med": 1.067, "kg_weighted_ratio": 0.843, "in_05_20_pct": 93.8},
            {"unit": "Sac moyen", "r32_med": 1.600, "kg_weighted_ratio": 1.375, "in_05_20_pct": 68.5},
            {"unit": "Tine", "r32_med": 0.889, "kg_weighted_ratio": 0.886, "in_05_20_pct": 85.5},
        ])
        verdict = audit.evaluate_against_bar(oos, r18, r21).set_index("unit")
        assert bool(verdict.loc["Sac gros", "pass_all_universal"]) is True
        assert bool(verdict.loc["Sac moyen", "pass_all_universal"]) is False
        assert bool(verdict.loc["Sac moyen", "pass_r32_2018"]) is False
        assert bool(verdict.loc["Sac moyen", "pass_r32_2021"]) is False
        assert bool(verdict.loc["Tine", "pass_r32_2018"]) is True
        assert bool(verdict.loc["Tine", "pass_r32_2021"]) is True
        assert bool(verdict.loc["Tine", "pass_oos_precision"]) is False
        assert bool(verdict.loc["Tine", "pass_all_universal"]) is False

    def test_simulate_harvest_and_yield_impact_preserves_input_and_existing_kg(self):
        cp = pd.DataFrame({
            "t": ["2018-19", "2018-19", "2021-22", "2021-22"],
            "i": ["1", "2", "3", "4"],
            "plot_id": ["1_1", "1_1", "1_1", "1_1"],
            "crop": ["Maïs", "Arachide", "Maïs", "Niébé"],
            "u": ["Sac gros", "Tine", "Sac gros", "Sac gros"],
            "condition": ["shelled", "unshelled", "shelled", "shelled"],
            "production_obs": ["u1", "u2", "u3", "u4"],
            "Quantity": pd.Series([2.0, 5.0, 3.0, 4.0], dtype="Float64"),
            "Quantity_kg": pd.Series([pd.NA, pd.NA, 250.0, pd.NA], dtype="Float64"),
        }).set_index(["t", "i", "plot_id", "crop", "u", "condition", "production_obs"])
        cp.attrs["country"] = "Burkina_Faso"
        pf = pd.DataFrame({
            "t": ["2018-19", "2018-19", "2021-22", "2021-22"],
            "i": ["1", "2", "3", "4"],
            "plot_id": ["1_1", "1_1", "1_1", "1_1"],
            "Area": [0.5, 0.5, 1.0, 1.0],
        }).set_index(["t", "i", "plot_id"])
        pf.attrs["country"] = "Burkina_Faso"

        before = cp.copy(deep=True)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            hk_sim, yk_sim = audit.simulate_harvest_and_yield_impact(cp, pf)
        # Input frame untouched
        pd.testing.assert_frame_equal(cp, before)
        hk = hk_sim.set_index(["wave", "scenario"])
        # Existing 250 kg on 2021-22 row 3 is preserved, not overwritten to 300
        assert hk.loc[("2021-22", "a_current"), "total_kg"] == pytest.approx(250.0)
        assert hk.loc[("2021-22", "b2_sg_only"), "total_kg"] == pytest.approx(250.0 + 400.0)
        # 2018-19: Sac gros 2*100=200; Tine nominal 5*20=100 vs EMC Arachide 5*16=80
        assert hk.loc[("2018-19", "b2_sg_tine_nom"), "total_kg"] == pytest.approx(300.0)
        assert hk.loc[("2018-19", "b2_sg_tine_emc"), "total_kg"] == pytest.approx(280.0)
        yk = yk_sim.set_index(["wave", "scenario"])
        assert int(yk.loc[("2018-19", "b2_sg_tine_nom"), "n_parcels"]) == 2

    def test_audit_module_not_imported_by_runtime_or_burkina_builders(self):
        """Zero-build-closure / zero-cache-hash movement guard for Tier-C GH #1976."""
        pkg_root = pathlib.Path(audit.__file__).resolve().parent
        target_name = "_burkina_harvest_container_audit"
        importers = []
        for py in pkg_root.rglob("*.py"):
            if py.name == f"{target_name}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(target_name in alias.name for alias in node.names):
                        importers.append(str(py))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    names = [alias.name for alias in node.names]
                    if target_name in mod or target_name in names:
                        importers.append(str(py))
        assert importers == [], f"Runtime code must not import {target_name}: {importers}"

    def test_no_burkina_cache_hash_depends_on_audit_module(self):
        """Verify build-transform closures and Burkina Faso cache hashes exclude the audit module."""
        import lsms_library as ll
        from lsms_library import _build_registry as reg

        target_mod = "lsms_library._burkina_harvest_container_audit"
        for ep in reg.registered_entry_points():
            parts = reg._closure_parts(ep, set())
            assert not any(target_mod in p for p in parts), f"Build closure reaches {target_mod}: {ep}"

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            bf = ll.Country("Burkina_Faso")
        assert bf._table_cache_hash("crop_production", bf.waves)
        for wave in bf.waves:
            assert bf[wave]._input_hash("crop_production")


class TestHarvestWeights:
    def test_registry_limits_and_scope(self):
        record = records_for(COUNTRY, "crop_production")[KEY]
        assert list(record.waves) == ["2018-19", "2021-22"]
        assert list(record["columns"]) == ["Quantity_kg"]
        assert "66.5%" in record.validated_against and "70%" in record.validated_against
        assert "unshelled groundnuts" in record.validated_against
        # The crop that missed the pre-stated crop-level check, and who chose the rate.
        assert "Piment" in record.validated_against
        assert "The maintainer chose 100 kg" in record.validated_against
        assert {"s16cq12b", "s16cq16c", "s16dq13a"} <= set(record.raw_variables)
        with pytest.raises(ValueError, match="does not cover"):
            resolve_callable(record.inputs)("2014")

    def test_only_finite_positive_harvest_amounts_in_the_ruled_units(self):
        rule = resolve_callable(records_for(COUNTRY, "crop_production")[KEY].function)
        q = pd.Series([2, 0.25, 3, 7, 1, 0, -1, np.inf, 1e308, None, "bad", 4, 5])
        u = pd.Series(["Sac gros", "Tine", "Sac moyen", "Autres (à préciser)", "Kg",
                       "Tine", "Sac gros", "Tine", "Sac gros", "Tine", "Tine",
                       "Sac gros (100kg)", pd.NA], dtype="string")
        got = rule(q, u)
        assert got.iloc[:2].tolist() == [200, 5]
        assert got.iloc[2:].isna().all()

    @pytest.mark.parametrize("wave", ["2018-19", "2021-22"])
    def test_addition_preserves_prior_totals_sales_and_keys(self, wave):
        add = resolve_callable(MODULE + "add_harvest_container_kg")
        plate = "Burkina_Faso::crop_production::emc-plate-kg"
        partial = "Burkina_Faso::crop_production::harvest-to-date"
        measured = "Burkina_Faso::crop_production::survey-kg-estimate"
        frame = pd.DataFrame({
            "t": [wave] * 6, "i": ["h"] * 6, "crop": ["Mil"] * 6,
            "plot_id": ["A", "Farm-level", "C", "D", "E", "F"],
            "u": ["Tine", "Sac gros", "Sac moyen", "Sac gros", "Tine", "Kg"],
            "Quantity": [2, 3, 4, 5, 6, 7],
            "Quantity_kg": pd.array([None, None, None, 120., 0., None], dtype="Float64"),
            "Unit_sold": ["Plat yorouba", "Sac gros", "Tine", "Tine", "Tine", "Sac gros"],
            "Quantity_sold": [80., 1., 2., 1., 1., 6.],
            "Quantity_sold_kg": [240., np.nan, np.nan, 5., 24., np.nan],
            "Derivation": pd.array([plate + "+" + partial, None, None, measured, None, None],
                                   dtype="string"),
        }).set_index(["t", "i", "plot_id", "crop", "u"])
        original = frame.copy()
        expected = frame.copy()
        expected["Quantity_kg"] = pd.array([40., 300., None, 120., 0., None], dtype="Float64")
        expected["Derivation"] = pd.array(
            ["+".join([plate, KEY, partial]), KEY, None, measured, None, None], dtype="string")
        got = add(frame)
        pd.testing.assert_frame_equal(frame, original)
        pd.testing.assert_frame_equal(got, expected)
        pd.testing.assert_frame_equal(add(got), expected)
        with pytest.raises(ValueError, match="EHCVM"):
            add(frame.rename(index={wave: "2014"}, level="t"))

    @pytest.mark.parametrize("code, unit", [(6, "Tine"), (4, "Sac moyen"), (5, "Sac gros"),
                                             (None, "Tine"), (6, None)])
    def test_refuses_relabelled_codes_in_both_directions(self, code, unit):
        check = resolve_callable(MODULE + "check_harvest_container_codes")
        with pytest.raises(ValueError, match="crop unit code"):
            check(pd.Series([code]), pd.Series([unit]))


MAP21 = "lsms_library.countries.Burkina_Faso.2021-22._.mapping:"
SIX = {"s16cq16b": "Sac gros", "s16dq02b": "Sac gros", "s16dq03b": "Sac gros",
       "s16dq05b": "Sac gros", "s16dq13b": "Sac gros"}


def _panel_files(codes=(), labels=()):
    """Invented 2021-22 s16c and s16d, one household and crop, every unit code 6."""
    codes, labels = {**dict.fromkeys(SIX, 6.0), **dict(codes)}, {**SIX, **dict(labels)}
    num = {f: pd.DataFrame({k: [v] for k, v in codes.items() if k.startswith(f)})
           for f in ("s16c", "s16d")}
    lab = {f: pd.DataFrame({k: [v] for k, v in labels.items() if k.startswith(f)})
           for f in ("s16c", "s16d")}
    for frame, value in ((num, 1.0), (lab, "Mil")):
        frame["s16c"]["s16cq04"] = [value]
        frame["s16d"]["s16dq01"] = [value]
    return lab["s16c"], num["s16c"], lab["s16d"], num["s16d"]


class TestFutureReleaseStops:
    """The independent review's counterexamples. No held release has any of them."""

    def test_an_agreeing_unit_card_is_read_as_one(self):
        _, units = resolve_callable(MAP21 + "_crop_tables")(*_panel_files())
        assert units == {6: "Sac gros"}

    def test_the_known_plate_spellings_are_one_unit(self):
        plates = {k: "Plat Yoruba" if k == "s16cq16b" else "Yorouba" for k in SIX}
        _, units = resolve_callable(MAP21 + "_crop_tables")(
            *_panel_files(codes=dict.fromkeys(SIX, 3.0), labels=plates))
        assert units == {3: "Plat Yoruba"}

    @pytest.mark.parametrize("field", list(SIX))
    def test_two_fields_labelling_one_code_differently_are_refused(self, field):
        with pytest.raises(ValueError, match="unit code 6.*Sac moyen|unit code 6.*Sac gros"):
            resolve_callable(MAP21 + "_crop_tables")(*_panel_files(labels={field: "Sac moyen"}))

    @pytest.mark.parametrize("field", [*SIX, "s16cq04", "s16dq01"])
    def test_a_fractional_code_is_refused_not_truncated(self, field):
        files = _panel_files()
        for frame in (files[1], files[3]):
            if field in frame:
                frame[field] = [6.5]
        with pytest.raises(ValueError, match=f"{field}.*not whole numbers.*6.5"):
            resolve_callable(MAP21 + "_crop_tables")(*files)

    def test_a_fractional_2018_19_code_is_refused(self):
        with pytest.raises(ValueError, match="not whole numbers.*6.5"):
            resolve_callable(MODULE + "check_harvest_container_codes")(
                pd.Series([6.0, 6.5, None]), pd.Series(["Sac gros", "6.5", pd.NA]))

    @pytest.fixture
    def early_file(self, monkeypatch):
        """The 2018-19 inputs on an invented s16c, one line per (code, label)."""
        inputs = resolve_callable(MODULE + "inputs_harvest_container_kg")

        def install(*units):
            n = len(units)
            num = pd.DataFrame({"grappe": [1] * n, "menage": [1] * n, "s16cq02": [1] * n,
                                "s16cq03": [1] * n, "s16cq04": [1] * n, "s16cq12a": [2.0] * n,
                                "s16cq12b": [code for code, _ in units],
                                "s16cq16a": [None] * n, "s16cq16b": [None] * n})
            lab = num.assign(s16cq04="Mil", s16cq12b=[label for _, label in units])
            monkeypatch.setattr(inputs.__globals__["tools"], "get_dataframe",
                                lambda path, convert_categoricals: lab if convert_categoricals else num)
            return inputs

        return install

    def test_the_2018_19_builder_checks_harvest_codes_before_adding_kilograms(self):
        """Without this only the script's hash pin would notice the call going."""
        import ast
        from lsms_library.paths import countries_root

        script = countries_root() / "Burkina_Faso/2018-19/_/crop_production.py"
        calls = {node.func.id: node for node in ast.walk(ast.parse(script.read_text(encoding="utf-8")))
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)}
        check = calls["check_harvest_container_codes"]
        assert [ast.unparse(arg) for arg in check.args] == ["src_codes['s16cq12b']", "df['u']"]
        assert check.lineno < calls["add_harvest_container_kg"].lineno

    def test_the_2018_19_inputs_run_the_builders_code_check(self, early_file):
        got = early_file((6.0, "Sac gros"))("2018-19")
        assert (got.containers * got.kg_per_container).tolist() == [200.0]
        with pytest.raises(ValueError, match="crop unit code"):
            early_file((6.0, "Sac moyen"))("2018-19")

    @pytest.mark.parametrize("wave", ["2018-19", "2021-22"])
    def test_two_estimates_on_one_plot_crop_stop_the_build(self, wave):
        add = resolve_callable(MODULE + "add_harvest_container_kg")
        frame = pd.DataFrame({"t": wave, "i": "h", "plot_id": ["1_1", "1_1"], "crop": "Mil",
                              "u": ["Sac gros", "Tine"], "Quantity": [2.0, 3.0],
                              "Quantity_kg": pd.array([None, None], dtype="Float64")})
        levels = ["t", "i", "plot_id", "crop", "u"]
        with pytest.raises(ValueError, match="more than one estimate"):
            add(frame.set_index(levels))
        # One estimate beside a harvest that needs none is still a single match.
        apart = add(frame.assign(u=["Sac gros", "Kg"]).set_index(levels))
        assert apart["Quantity_kg"].tolist() == [200.0, pd.NA]

    def test_two_estimates_on_one_plot_crop_stop_the_inputs(self, early_file):
        with pytest.raises(ValueError, match="more than one estimate"):
            early_file((6.0, "Sac gros"), (4.0, "Tine"))("2018-19")


@pytest.mark.requires_s3
class TestHeldDataGH1976:
    @pytest.fixture(scope="class")
    def results(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return audit.run_full_audit()

    def test_2014_emc_y09c_audit_counts_and_medians(self, results):
        u = results["emc_units"].set_index("unit")
        assert int(u.loc["Sac gros", "n"]) == 19107
        assert u.loc["Sac gros", "med_clean"] == pytest.approx(100.0)
        assert int(u.loc["Sac gros", "exact_line_total_n"]) == 263
        assert int(u.loc["Sac moyen", "n"]) == 3429
        assert u.loc["Sac moyen", "med_clean"] == pytest.approx(50.0)
        assert int(u.loc["Sac moyen", "exact_line_total_n"]) == 72
        assert int(u.loc["Tine", "n"]) == 2072
        assert u.loc["Tine", "med_clean"] == pytest.approx(20.0)
        assert results["emc_crop_medians"]["Tine"]["Arachide"] == pytest.approx(16.0)
        assert results["emc_crop_medians"]["Tine"]["Niébé"] == pytest.approx(20.0)

    def test_2021_oos_s16d_sales_and_s16c_gap_diagnosis(self, results):
        comb = results["oos_s16d_combined"]["overall"].set_index("unit")
        assert int(comb.loc["Sac gros", "n"]) == 2031
        assert comb.loc["Sac gros", "med_obs"] == pytest.approx(100.0)
        assert comb.loc["Sac gros", "in_075_133_pct"] == pytest.approx(77.203348, abs=0.05)
        assert comb.loc["Sac gros", "in_05_20_pct"] == pytest.approx(89.217134, abs=0.05)
        assert int(comb.loc["Sac gros", "looks_single_unit_n"]) == 104

        assert int(comb.loc["Sac moyen", "n"]) == 415
        assert comb.loc["Sac moyen", "in_075_133_pct"] < 60.0
        assert comb.loc["Sac moyen", "in_05_20_pct"] < 80.0

        assert int(comb.loc["Tine", "n"]) == 248
        assert comb.loc["Tine", "med_obs"] == pytest.approx(20.0)
        assert comb.loc["Tine", "in_075_133_pct"] == pytest.approx(66.5, abs=0.05)
        tine_cond = results["oos_s16d_combined"]["by_condition"]
        tine_sh = tine_cond[(tine_cond["unit"] == "Tine") & (tine_cond["condition"] == "shelled")].iloc[0]
        assert tine_sh["in_075_133_pct"] > 70.0 and tine_sh["in_05_20_pct"] > 85.0

        # s16c diagnosis: Panel Tine has n=4 (median 12.5); CS Tine has n=13 (median 20.0)
        c_pan = results["oos_s16c_panel"]["overall"].set_index("unit")
        c_cs = results["oos_s16c_cs"]["overall"].set_index("unit")
        assert int(c_pan.loc["Tine", "n"]) == 4
        assert c_pan.loc["Tine", "med_obs"] == pytest.approx(12.5)
        assert int(c_cs.loc["Tine", "n"]) == 13
        assert c_cs.loc["Tine", "med_obs"] == pytest.approx(20.0)
        # CS Sac gros: excluding 15 single-unit-as-total rows restores median 77.5 -> 100.0
        assert int(c_cs.loc["Sac gros", "looks_single_unit_n"]) == 15
        assert c_cs.loc["Sac gros", "excl_single_med_obs"] == pytest.approx(100.0)

    def test_piment_is_the_one_qualifying_crop_outside_the_band(self, results):
        """Check 3 of the pre-stated bar, which the pooled verdict does not apply."""
        low, high = audit.PRE_STATED_BAR["oos_crop_state_ratio_band"]
        crops = results["oos_s16d_combined"]["by_crop"].query("n >= 20").set_index(["unit", "crop"])
        ruled = crops.loc[["Sac gros", "Tine"]]
        outside = ruled[~ruled["med_ratio"].between(low, high)]
        assert outside.index.tolist() == [("Sac gros", "Piment")]
        assert int(outside["n"].iloc[0]) == 21 and outside["med_obs"].iloc[0] == pytest.approx(50.0)

    def test_r32_valuation_crosscheck_and_bar_verdict(self, results):
        r18 = results["r32_2018_unit"].set_index("unit")
        r21 = results["r32_2021_combined_unit"].set_index("unit")
        # Sac gros passes both waves
        assert r18.loc["Sac gros", "r32_med"] == pytest.approx(0.888889, abs=0.005)
        assert r18.loc["Sac gros", "kg_weighted_ratio"] == pytest.approx(0.823108, abs=0.005)
        assert r21.loc["Sac gros", "r32_med"] == pytest.approx(1.066667, abs=0.005)
        assert r21.loc["Sac gros", "kg_weighted_ratio"] == pytest.approx(0.843270, abs=0.005)
        # Sac moyen fails both waves (>1.20)
        assert r18.loc["Sac moyen", "r32_med"] > 1.25
        assert r21.loc["Sac moyen", "r32_med"] > 1.50
        # Tine passes R32 in both waves
        assert 0.95 <= r18.loc["Tine", "r32_med"] <= 1.02
        assert 0.85 <= r21.loc["Tine", "r32_med"] <= 0.95

        verdict = results["bar_verdict"].set_index("unit")
        assert bool(verdict.loc["Sac gros", "pass_all_universal"]) is True
        assert bool(verdict.loc["Sac moyen", "pass_all_universal"]) is False
        assert bool(verdict.loc["Tine", "pass_r32_2018"]) is True
        assert bool(verdict.loc["Tine", "pass_r32_2021"]) is True
        assert bool(verdict.loc["Tine", "pass_all_universal"]) is False

    def test_served_totals_match_the_ruled_scenario(self, results):
        import lsms_library as ll

        # Recover the pre-ruling counterfactual for #2707 by removing only
        # the new estimates on a copy. Keep measured totals and plates.
        country = ll.Country(COUNTRY)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            prior = country.crop_production().copy()
            mask = prior.Derivation.str.contains(KEY, regex=False, na=False)
            prior.loc[mask, "Quantity_kg"] = pd.NA
            before, yields = audit.simulate_harvest_and_yield_impact(prior, country.plot_features())
        for name, simulated in (("harvest_kg_sim", before), ("yield_kg_sim", yields)):
            current = results[name].set_index(["wave", "scenario"]).xs("a_current", level="scenario")
            chosen = simulated.set_index(["wave", "scenario"]).xs("b2_sg_tine_nom", level="scenario")
            pd.testing.assert_frame_equal(current, chosen)
        hk = before.set_index(["wave", "scenario"])
        assert hk.loc[("2018-19", "b2_sg_tine_nom"), "n_plot_crops"] == 11691
        assert hk.loc[("2021-22", "b2_sg_tine_nom"), "n_plot_crops"] == 3508
        assert int(hk.loc[("2018-19", "a_current"), "n_plot_crops"]) == 3574
        assert hk.loc[("2018-19", "a_current"), "total_kg"] == pytest.approx(1859487.7, abs=1.0)
        assert int(hk.loc[("2021-22", "a_current"), "n_plot_crops"]) == 1922
        assert hk.loc[("2021-22", "a_current"), "total_kg"] == pytest.approx(1063726.9, abs=1.0)
        # Sac gros alone delivers >84% of the 2021-22 and >91% of the 2018-19 total kg gain
        gain_sg_18 = hk.loc[("2018-19", "b2_sg_only"), "total_kg"] - hk.loc[("2018-19", "a_current"), "total_kg"]
        gain_all_18 = hk.loc[("2018-19", "b1_nominal_all3"), "total_kg"] - hk.loc[("2018-19", "a_current"), "total_kg"]
        assert gain_sg_18 / gain_all_18 > 0.91
        gain_sg_21 = hk.loc[("2021-22", "b2_sg_only"), "total_kg"] - hk.loc[("2021-22", "a_current"), "total_kg"]
        gain_all_21 = hk.loc[("2021-22", "b1_nominal_all3"), "total_kg"] - hk.loc[("2021-22", "a_current"), "total_kg"]
        assert gain_sg_21 / gain_all_21 > 0.84

    def test_source_inputs_reproduce_every_estimate_and_only_estimates(self):
        import lsms_library as ll

        country = ll.Country(COUNTRY)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = country.crop_production()
            inputs = country.derivation_inputs(KEY).sort_index()
        marked = served.Derivation.str.contains(KEY, regex=False, na=False)
        want = (served.index.get_level_values("t").isin(["2018-19", "2021-22"])
                & served.index.get_level_values("u").isin(["Sac gros", "Tine"])
                & served.Quantity.gt(0).fillna(False)
                & ~served.Derivation.str.contains("::survey-kg-estimate", regex=False, na=False))
        assert (marked == want).all()
        assert int(marked.sum()) == served.attrs["derivations"][COUNTRY][KEY]["rows"] == 9703
        levels = ["t", "i", "plot_id", "crop"]
        got = served.loc[marked].reset_index().set_index(levels).sort_index()
        assert inputs.index.is_unique and got.index.is_unique
        assert inputs.index.tolist() == got.index.tolist()
        assert (inputs["container_unit"].to_numpy() == got["u"].to_numpy()).all()
        np.testing.assert_array_equal(inputs.containers, got.Quantity)
        rates = inputs.container_unit.map({"Sac gros": 100., "Tine": 20.})
        np.testing.assert_array_equal(inputs.kg_per_container, rates)
        np.testing.assert_array_equal(inputs.containers * rates, got.Quantity_kg)

        early = inputs.xs("2018-19", level="t")
        assert early.s16cq12b.value_counts().to_dict() == {6: 7464, 4: 653}
        assert (early.s16cq12b == early.container_unit.map({"Sac gros": 6, "Tine": 4})).all()
        np.testing.assert_array_equal(early.s16cq12a, early.containers)
        late = inputs.xs("2021-22", level="t")
        codes = late.container_unit.map({"Sac gros": 6, "Tine": 4})
        assert codes.value_counts().to_dict() == {6: 1424, 4: 162}
        # The released Panel uses only #1437 totals here, preserving the
        # #1722 and #2202 exclusions. Check the underlying parts directly.
        assert late.s16dq01.notna().all() and late.s16cq04.isna().all()
        assert not (late.s16dq12.eq(1) & late.s16dq13a.isna()).any()
        parts = []
        for name in ("s16dq02", "s16dq03", "s16dq05", "s16dq13"):
            q = late[name + "a"]
            assert not q.eq(9999).any()
            assert (late.loc[q.gt(0), name + "b"] == codes[q.gt(0)]).all()
            parts.append(q.where(q.gt(0), 0))
        np.testing.assert_array_equal(sum(parts), late.containers)
