"""GH #1145: GhanaLSS Section 8H blank-screener audit & counterfactual tests.

Two tiers:
  * Part A (offline synthetic): screener × payload classification across all
    four wave schemas (1998-99, 2005-06, 2012-13, 2016-17), counterfactual
    produced-row simulation and downstream delta computation, plus AST,
    ``_BUILD_TRANSFORMS``, and deterministic 64-hex zero-hash-coupling proof
    (no hardcoded 64-hex cache digests).
  * Part B (``@pytest.mark.requires_s3``): held-data verification against
    GhanaLSS 1998-99, 2005-06, 2012-13, and 2016-17 (GH #1140 control), pinning
    exact aggregate raw counts, sums, simulation parity, and downstream
    counterfactual deltas with zero real household identifiers.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _ghanalss_8h_screener_audit as audit
from lsms_library.paths import countries_root
from tests._held_checks import private_held_check

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Synthetic fixtures for offline unit tests (invented IDs & values only)
# ---------------------------------------------------------------------------

def _synthetic_wave_inputs(wave: str) -> tuple[pd.DataFrame, pd.DataFrame | None, dict]:
    """Construct a 6-row synthetic Section 8H frame covering every screener × payload cell.

    Rows (in order):
      0: screener='yes'   with real qty, unit, price, months -> kept by both rules
      1: screener='no'    with stray qty & price             -> dropped by both rules (#1140 drops No)
      2: screener='blank' with real qty, unit, price, months -> dropped by eq_yes, kept by ne_no
      3: screener='blank' with all-NA payload                -> kept by ne_no at raw grain, 0 served rows
      4: screener='blank' with price-only (no qty)           -> served only in 2016-17 on u='Unknown'
      5: screener='other' (unrecognized code 9 / 'maybe')    -> dropped by eq_yes, kept by ne_no
    """
    if wave == "1998-99":
        df_num = pd.DataFrame(
            {
                "clust": [4001, 4001, 4001, 4001, 4001, 4001],
                "nh": [1, 2, 3, 4, 5, 6],
                "homagrcd": [10, 10, 10, 10, 10, 10],
                "s8hq1": [1.0, 2.0, np.nan, np.nan, np.nan, 9.0],
                "s8hq2": [6.0, 4.0, 5.0, np.nan, np.nan, 3.0],
                "s8hq3": [2.0, 7.0, 3.0, np.nan, np.nan, 1.0],
                "s8hq4": [1.0, 0.0, 2.0, np.nan, np.nan, 0.0],
                "s8hq5": [0.0, 0.0, 0.0, np.nan, np.nan, 0.0],
                "s8hq6": [0.0, 0.0, 0.0, np.nan, np.nan, 0.0],
                "s8hq7": [0.0, 0.0, 0.0, np.nan, np.nan, 0.0],
                "s8hq8": [0.0, 0.0, 0.0, np.nan, np.nan, 0.0],
                "s8hq9": [2.0, 2.0, 2.0, np.nan, np.nan, 2.0],
                "s8hq10": [100.0, 50.0, 200.0, np.nan, 75.0, 40.0],
            }
        )
        maps = {
            "food_8h": {10: "Cassava"},
            "wave_to_country": {"Cassava": "Cassava"},
            "unit_map": {"Kilogram": "Kg"},
            "s8hq9_map": {2.0: "Kilogram"},
        }
        return df_num, None, maps

    if wave == "2005-06":
        df_num = pd.DataFrame(
            {
                "hhid": [500101, 500102, 500103, 500104, 500105, 500106],
                "foodcd": [10, 10, 10, 10, 10, 10],
                "s8hq1": [1, 2, np.nan, np.nan, np.nan, 9],
                "s8hq2": [6.0, 4.0, 5.0, np.nan, np.nan, 3.0],
                "s8hq3": [2.0, 7.0, 3.0, np.nan, np.nan, 1.0],
                "s8hq4": [1.0, 0.0, 2.0, np.nan, np.nan, 0.0],
                **{f"s8hq{v}": [0.0, 0.0, 0.0, np.nan, np.nan, 0.0] for v in range(5, 13)},
                "s8hq13": [14.0, 14.0, 14.0, np.nan, np.nan, 14.0],
                "s8hq14": [100.0, 50.0, 200.0, np.nan, 75.0, 40.0],
            }
        )
        df_cat = df_num.copy()
        df_cat["s8hq1"] = pd.Series(["yes", "no", pd.NA, pd.NA, pd.NA, "maybe"], dtype="object")
        df_cat["s8hq13"] = pd.Series(
            ["kilogram", "kilogram", "kilogram", pd.NA, pd.NA, "kilogram"], dtype="object"
        )
        maps = {
            "food_8h": {10: "Cassava"},
            "wave_to_country": {"Cassava": "Cassava"},
            "unit_map": {"kilogram": "Kg"},
        }
        return df_num, df_cat, maps

    if wave == "2012-13":
        df_num = pd.DataFrame(
            {
                "hid": ["6001/01", "6001/02", "6001/03", "6001/04", "6001/05", "6001/06"],
                "foodcd": [10, 10, 10, 10, 10, 10],
                "s8hq1": [1.0, 2.0, np.nan, np.nan, np.nan, 9.0],
                "s8hq2": [6.0, 4.0, 5.0, np.nan, np.nan, 3.0],
                "s8hq3": [2.0, 7.0, 3.0, np.nan, np.nan, 1.0],
                "s8hq4": [1.0, 0.0, 2.0, np.nan, np.nan, 0.0],
                **{f"s8hq{v}": [0.0, 0.0, 0.0, np.nan, np.nan, 0.0] for v in range(5, 9)},
                "s8hq9": [20.0, 20.0, 20.0, np.nan, np.nan, 20.0],
                "s8hq10": [100.0, 50.0, 200.0, np.nan, 75.0, 40.0],
            }
        )
        df_cat = df_num.copy()
        df_cat["s8hq1"] = pd.Series(["yes", "no", pd.NA, pd.NA, pd.NA, "maybe"], dtype="object")
        df_cat["foodcd"] = pd.Series(["cassava-tubers"] * 6, dtype="object")
        df_cat["s8hq9"] = pd.Series(
            ["kilogram", "kilogram", "kilogram", pd.NA, pd.NA, "kilogram"], dtype="object"
        )
        maps = {
            "food_8h": {10: "Cassava (fresh)"},
            "wave_to_country": {"Cassava (fresh)": "Cassava"},
            "unit_map": {"kilogram": "Kg"},
        }
        return df_num, df_cat, maps

    # 2016-17
    df_num = pd.DataFrame(
        {
            "clust": [7001, 7001, 7001, 7001, 7001, 7001],
            "nh": [1, 2, 3, 4, 5, 6],
            "foodcd": [10, 10, 10, 10, 10, 10],
            "s8hq1": [1.0, 2.0, np.nan, np.nan, np.nan, 9.0],
            "s8hq2": [6.0, 4.0, 5.0, np.nan, np.nan, 3.0],
            "s8hq3q": [2.0, 7.0, 3.0, np.nan, np.nan, 1.0],
            "s8hq3u": [20.0, 20.0, 20.0, np.nan, np.nan, 20.0],
            "s8hq3p": [100.0, 50.0, 200.0, np.nan, 75.0, 40.0],
            "s8hq4q": [1.0, np.nan, 2.0, np.nan, np.nan, np.nan],
            "s8hq4u": [20.0, np.nan, 20.0, np.nan, np.nan, np.nan],
            "s8hq4p": [100.0, np.nan, 200.0, np.nan, np.nan, np.nan],
            **{f"s8hq{v}q": [np.nan] * 6 for v in range(5, 9)},
            **{f"s8hq{v}u": [np.nan] * 6 for v in range(5, 9)},
            **{f"s8hq{v}p": [np.nan] * 6 for v in range(5, 9)},
        }
    )
    df_cat = df_num.copy()
    df_cat["s8hq1"] = pd.Series(
        ["1. Yes", "2. No", pd.NA, pd.NA, pd.NA, "9. Other"], dtype="object"
    )
    df_cat["s8hq3u"] = pd.Series(
        ["20. Kilogram", "20. Kilogram", "20. Kilogram", pd.NA, pd.NA, "20. Kilogram"],
        dtype="object",
    )
    df_cat["s8hq4u"] = pd.Series(
        ["20. Kilogram", pd.NA, "20. Kilogram", pd.NA, pd.NA, pd.NA], dtype="object"
    )
    for v in range(5, 9):
        df_cat[f"s8hq{v}u"] = pd.Series([pd.NA] * 6, dtype="object")
    maps = {
        "food_8h": {"10": "Cassava (fresh)"},
        "wave_to_country": {"Cassava (fresh)": "Cassava"},
        "unit_map": {"Kilogram": "Kg"},
    }
    return df_num, df_cat, maps


# ---------------------------------------------------------------------------
# Part A — Offline synthetic unit tests
# ---------------------------------------------------------------------------

class TestGH1145OfflineClassificationAndCounterfactual:
    @pytest.mark.parametrize("wave", audit.AUDIT_WAVES)
    def test_screener_payload_classification_and_summary(self, wave):
        df_num, df_cat, maps = _synthetic_wave_inputs(wave)
        classified = audit.classify_8h_screener_rows(df_num, wave, df_cat=df_cat, maps=maps)

        assert classified["screener_status"].tolist() == [
            "yes", "no", "blank", "blank", "blank", "other"
        ]
        assert classified["payload_class"].tolist() == [
            "qty_positive",
            "qty_positive",
            "qty_positive",
            "no_positive_payload",
            "price_only",
            "qty_positive",
        ]
        # eq_yes keeps only row 0; ne_no drops only row 1 ('no')
        assert classified["kept_by_eq_yes"].tolist() == [True, False, False, False, False, False]
        assert classified["kept_by_ne_no"].tolist() == [True, False, True, True, True, True]

        # Blank all-NA row (row 3) never yields a served row; price-only blank (row 4) yields one only in 2016-17
        assert bool(classified["would_yield_served_row"].iloc[2]) is True
        assert bool(classified["would_yield_served_row"].iloc[3]) is False
        assert bool(classified["would_yield_served_row"].iloc[4]) is (wave == "2016-17")

        summary = audit.summarize_8h_screener_partition(classified, wave)
        assert summary["total_rows"] == 6
        assert summary["raw_inputs_eq_yes"] == 1
        assert summary["raw_inputs_ne_no"] == 5
        assert summary["raw_inputs_delta_ne_no_minus_eq_yes"] == 4

        # Blank with payload: row 2 (qty=3+2=5, E=5*200=1000) + row 4 (price-only)
        bwp = summary["blank_with_payload"]
        assert bwp["rows"] == 2
        assert bwp["households"] == 2
        assert bwp["qty_pos_rows"] == 1
        assert bwp["price_only_rows"] == 1
        assert bwp["qty_cells"] == 2
        assert bwp["priced_qty_cells"] == 2
        assert bwp["complete_price_unit_months_rows"] == 1
        assert bwp["sum_Q"] == pytest.approx(5.0)
        assert bwp["sum_E"] == pytest.approx(1000.0)
        assert list(bwp["by_item"].index) == ["Cassava"]

        # Blank all rows includes the all-NA row 3
        assert summary["blank_all"]["rows"] == 3
        assert summary["blank_all"]["any_pos_payload_rows"] == 2

        # Explicit 'no' with stray answers (row 1: qty=7, price=50 -> E=350)
        nwp = summary["explicit_no_with_payload"]
        assert nwp["rows"] == 1
        assert nwp["households"] == 1
        assert nwp["qty_pos_rows"] == 1
        assert nwp["sum_Q"] == pytest.approx(7.0)
        assert nwp["sum_E"] == pytest.approx(350.0)

    @pytest.mark.parametrize("mode", ["eq_yes", "ne_no"])
    @pytest.mark.parametrize("unmapped", [np.nan, 10.5, 9901])
    def test_glss6_rejects_bad_codes_on_affirmative_lines(self, mode, unmapped):
        raw, labelled, maps = _synthetic_wave_inputs("2012-13")
        raw["foodcd"] = raw["foodcd"].astype(float)
        raw.loc[labelled["s8hq1"].eq("no"), "foodcd"] = unmapped
        args = dict(df_cat=labelled, maps=maps, screener_mode=mode)
        assert not audit.simulate_wave_produced_counterfactual(raw, "2012-13", **args).empty
        raw.loc[labelled["s8hq1"].eq("yes"), "foodcd"] = unmapped
        with pytest.raises(ValueError, match="affirmative foodcd"):
            audit.simulate_wave_produced_counterfactual(raw, "2012-13", **args)

    @pytest.mark.parametrize("wave", audit.AUDIT_WAVES)
    def test_simulate_wave_produced_eq_yes_vs_ne_no(self, wave):
        df_num, df_cat, maps = _synthetic_wave_inputs(wave)
        sim_yes = audit.simulate_wave_produced_counterfactual(
            df_num, wave, df_cat=df_cat, screener_mode="eq_yes", maps=maps
        )
        sim_ne_no = audit.simulate_wave_produced_counterfactual(
            df_num, wave, df_cat=df_cat, screener_mode="ne_no", maps=maps
        )

        # Row 0 ('yes'): 2 visits (qty 2 + 1 = 3, E = 300)
        assert len(sim_yes) == 2
        assert float(sim_yes["Quantity"].sum()) == pytest.approx(3.0)
        assert float(sim_yes["Expenditure"].sum()) == pytest.approx(300.0)
        assert (sim_yes["Derivation"] == audit.DERIVATION_8H).all()

        # Under ne_no: row 1 ('no', qty=7) MUST STAY DROPPED; row 3 (blank all-NA) produces 0 rows;
        # row 2 (blank qty=3+2=5, E=1000) and row 5 (other qty=1, E=40) ARE retained;
        # row 4 (blank price-only) adds 1 extra u='Unknown' row in 2016-17 only.
        expected_rows = 6 if wave == "2016-17" else 5
        assert len(sim_ne_no) == expected_rows
        assert float(sim_ne_no["Quantity"].sum()) == pytest.approx(9.0)  # 3 + 5 + 1 (never +7 from 'no')
        assert float(sim_ne_no["Expenditure"].sum()) == pytest.approx(1340.0)  # 300 + 1000 + 40

        if wave == "2016-17":
            u_vals = sim_ne_no.index.get_level_values("u").tolist()
            assert "Unknown" in u_vals

    def test_blank_all_na_only_yields_exact_zero_downstream_delta(self):
        """Reproduces GLSS6 (2012-13): adding blank screeners with all-NA payload moves 0 downstream."""
        df_num, df_cat, maps = _synthetic_wave_inputs("2012-13")
        # Keep only row 0 ('yes'), row 1 ('no'), and row 3 (blank all-NA)
        sub_num = df_num.iloc[[0, 1, 3]].copy()
        sub_cat = df_cat.iloc[[0, 1, 3]].copy()

        sim_yes = audit.simulate_wave_produced_counterfactual(
            sub_num, "2012-13", df_cat=sub_cat, screener_mode="eq_yes", maps=maps
        )
        sim_ne_no = audit.simulate_wave_produced_counterfactual(
            sub_num, "2012-13", df_cat=sub_cat, screener_mode="ne_no", maps=maps
        )
        pd.testing.assert_frame_equal(sim_yes, sim_ne_no)

    def test_downstream_counterfactual_delta_on_synthetic_multiwave_frame(self):
        """Positive blank-screener answers move total expenditures, kg quantities, and nutrition."""
        def _mk_fa(include_blank_row: bool) -> pd.DataFrame:
            rows = [
                # Purchased row in Kg (unchanged across before/after)
                ("2016-17", "7001", "7001/01", "Cassava", "Kg", "purchased", 2, 4.0, 400.0, np.nan, pd.NA),
                # Produced row from screener='yes'
                ("2016-17", "7001", "7001/01", "Cassava", "Kg", "produced", 2, 2.0, 200.0, 100.0, audit.DERIVATION_8H),
            ]
            if include_blank_row:
                rows.append(
                    ("2016-17", "7001", "7001/02", "Cassava", "Kg", "produced", 2, 5.0, 1000.0, 200.0, audit.DERIVATION_8H)
                )
            df = pd.DataFrame(
                rows,
                columns=["t", "v", "i", "j", "u", "s", "visit", "Quantity", "Expenditure", "Price", "Derivation"],
            ).set_index(["t", "v", "i", "j", "u", "s", "visit"])
            df["Expenditure"] = df["Expenditure"].astype("Float64")
            df["Derivation"] = df["Derivation"].astype("string")
            return df.sort_index()

        fct = pd.DataFrame({"Energy": [1600.0], "Protein": [14.0]}, index=pd.Index(["02_001"], name="FCT Code"))
        by_wave = pd.DataFrame([("2016-17", "Cassava", "Cassava", "02_001")], columns=["t", "j", "Preferred Label", "FCT Code"])
        by_label = {"Cassava": "02_001"}

        # Case 1: nonzero counterfactual change
        cf = audit.compare_downstream_counterfactual(
            _mk_fa(False), _mk_fa(True), fct=fct, by_wave=by_wave, by_label=by_label
        )
        assert cf["food_acquired"]["delta"]["rows"] == 1
        assert cf["food_acquired"]["delta"]["stamped_8h_rows"] == 1
        assert cf["food_acquired"]["delta"]["sum_Q_produced"] == pytest.approx(5.0)
        assert cf["food_acquired"]["delta"]["sum_E_produced"] == pytest.approx(1000.0)
        assert cf["food_expenditures_purchased"]["delta"]["rows"] == 0
        assert cf["food_expenditures_purchased"]["delta"]["sum_E"] == pytest.approx(0.0)
        assert cf["food_expenditures_total"]["delta"]["rows"] == 1
        assert cf["food_expenditures_total"]["delta"]["sum_E"] == pytest.approx(1000.0)
        assert cf["food_quantities_kgs"]["delta"]["kg_rows"] == 1
        assert cf["food_quantities_kgs"]["delta"]["sum_kg"] == pytest.approx(5.0)
        assert cf["nutrition"]["delta"]["rows"] == 1
        assert cf["nutrition"]["delta"]["kg_entering_fct"] == pytest.approx(5.0)
        assert cf["nutrition"]["delta"]["sum_energy_kcal"] == pytest.approx(8000.0)
        assert cf["nutrition"]["max_abs_cell_diff"] == pytest.approx(8000.0)

        # Case 2: identical frames yield exact zero deltas
        cf_zero = audit.compare_downstream_counterfactual(
            _mk_fa(False), _mk_fa(False), fct=fct, by_wave=by_wave, by_label=by_label
        )
        assert cf_zero["food_acquired"]["delta"]["rows"] == 0
        assert cf_zero["food_quantities_kgs"]["delta"]["sum_kg"] == 0.0
        assert cf_zero["nutrition"]["delta"]["sum_energy_kcal"] == 0.0
        assert cf_zero["nutrition"]["max_abs_cell_diff"] == 0.0

    def test_validation_guards_raise_loudly(self):
        df_num, df_cat, _ = _synthetic_wave_inputs("2012-13")
        with pytest.raises(ValueError, match="1991-92"):
            audit.classify_8h_screener_rows(df_num, "1991-92")
        with pytest.raises(ValueError, match="misaligned"):
            audit.classify_8h_screener_rows(df_num, "2012-13", df_cat=df_cat.iloc[::-1])
        with pytest.raises(ValueError, match="screener_mode"):
            audit.simulate_wave_produced_counterfactual(
                df_num, "2012-13", df_cat=df_cat, screener_mode="all_rows"
            )


class TestGH1145ZeroBuildClosureAndZeroHashCoupling:
    def test_audit_module_not_imported_by_any_runtime_module(self):
        """AST-verify zero imports of _ghanalss_8h_screener_audit anywhere under lsms_library/."""
        pkg_root = Path(ll.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.resolve() == audit_path or "__pycache__" in py.parts:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_ghanalss_8h_screener_audit" in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_ghanalss_8h_screener_audit" in mod or any(
                        a.name == "_ghanalss_8h_screener_audit" for a in node.names
                    ):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == []

    def test_build_transforms_and_ghanalss_hashes_are_uncoupled_and_deterministic(self):
        """Verify _BUILD_TRANSFORMS closures and deterministic 64-hex GhanaLSS hashes."""
        for qname, (fn, _) in _build_registry._BUILD_TRANSFORMS.items():
            assert "_ghanalss_8h_screener_audit" not in qname
            parts = _build_registry._closure_parts(fn, set())
            assert all("_ghanalss_8h_screener_audit" not in p for p in parts), qname

        gh_root = countries_root() / "GhanaLSS"
        scripts = (
            str(gh_root / "_" / "ghanalss.py"),
            *(str(gh_root / w / "_" / "food_acquired.py") for w in audit.AUDIT_WAVES),
        )
        fp_fw = _build_registry.framework_imports_fingerprint(scripts)
        fp_tr = _build_registry.build_transforms_fingerprint("food_acquired")
        assert fp_fw and fp_tr

        gh = ll.Country("GhanaLSS", preload_panel_ids=False)
        waves = list(audit.AUDIT_WAVES)
        country_h1 = gh._table_cache_hash("food_acquired", waves)
        country_h2 = gh._table_cache_hash("food_acquired", waves)
        assert isinstance(country_h1, str) and _HEX64.fullmatch(country_h1)
        assert country_h1 == country_h2

        for w in waves:
            wh1 = gh[w]._input_hash("food_acquired")
            wh2 = gh[w]._input_hash("food_acquired")
            assert isinstance(wh1, str) and _HEX64.fullmatch(wh1), w
            assert wh1 == wh2


# ---------------------------------------------------------------------------
# Part B — Held-data verification (@pytest.mark.requires_s3, aggregate only)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
@private_held_check
def held_audit():
    return audit.audit_ghanalss_8h_blank_screeners_held()


@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
# nightly: raw 8H screener counts and counterfactuals from _ghanalss_8h_screener_audit (off the
# build path, TestGH1145ZeroBuildClosureAndZeroHashCoupling). The served 8H derivation is checked
# per pull request by test_ghanalss_8h_farmgate and test_ghanalss_8h_inputs; the audit logic by
# the offline class above.
@pytest.mark.nightly
class TestGH1145HeldGhanaLSS8HBlankScreeners:
    @private_held_check
    def test_wave_simulation_matches_served_produced_rows_exactly(self, held_audit):
        expected_rows = {
            "1998-99": 98_440,
            "2005-06": 170_291,
            "2012-13": 199_125,  # #2793 restores priced visits by Code_8h
            "2016-17": 139_683,
        }
        for wave, n_rows in expected_rows.items():
            pc = held_audit["parity_checks"][wave]
            assert pc["served_rows"] == n_rows
            assert pc["simulated_rows"] == n_rows
            assert pc["index_equal"] is True
            assert pc["max_abs_Q_diff"] == 0.0
            assert pc["max_abs_E_diff"] == 0.0
            assert pc["max_abs_P_diff"] == 0.0
            assert pc["derivation_equal"] is True

    @private_held_check
    def test_step1_raw_8h_screener_and_blank_counts_all_four_waves(self, held_audit):
        s98 = held_audit["step1"]["1998-99"]
        assert s98["total_rows"] == 44_603
        assert s98["raw_inputs_eq_yes"] == 44_257
        assert s98["raw_inputs_ne_no"] == 44_257
        assert s98["blank_all"]["rows"] == 0
        assert s98["blank_with_payload"]["rows"] == 0
        assert s98["blank_with_payload"]["sum_Q"] == 0.0
        assert s98["blank_with_payload"]["sum_E"] == 0.0
        assert s98["explicit_no_with_payload"]["rows"] == 346
        assert s98["explicit_no_with_payload"]["households"] == 272
        assert s98["explicit_no_with_payload"]["qty_pos_rows"] == 346
        assert s98["explicit_no_with_payload"]["qty_cells"] == 578
        assert s98["explicit_no_with_payload"]["priced_qty_cells"] == 482
        assert s98["explicit_no_with_payload"]["served_eligible_rows"] == 306
        assert s98["explicit_no_with_payload"]["sum_Q"] == pytest.approx(5_380.52)
        assert s98["explicit_no_with_payload"]["sum_E"] == pytest.approx(1_822_907.0)

        s05 = held_audit["step1"]["2005-06"]
        assert s05["total_rows"] == 424_052
        assert s05["raw_inputs_eq_yes"] == 48_270
        assert s05["raw_inputs_ne_no"] == 48_270
        assert s05["blank_all"]["rows"] == 0
        assert s05["blank_with_payload"]["rows"] == 0
        assert s05["blank_with_payload"]["sum_Q"] == 0.0
        assert s05["blank_with_payload"]["sum_E"] == 0.0
        assert s05["explicit_no_with_payload"]["rows"] == 785
        assert s05["explicit_no_with_payload"]["households"] == 404
        assert s05["explicit_no_with_payload"]["qty_pos_rows"] == 422
        assert s05["explicit_no_with_payload"]["qty_pos_households"] == 240
        assert s05["explicit_no_with_payload"]["qty_cells"] == 1_148
        assert s05["explicit_no_with_payload"]["priced_qty_cells"] == 1_070
        assert s05["explicit_no_with_payload"]["served_eligible_rows"] == 366
        assert s05["explicit_no_with_payload"]["sum_Q"] == pytest.approx(8_285.0, abs=1e-4)
        assert s05["explicit_no_with_payload"]["sum_E"] == pytest.approx(38_131_910.0074, abs=1e-2)

        s12 = held_audit["step1"]["2012-13"]
        assert s12["total_rows"] == 1_056_270
        assert s12["raw_inputs_eq_yes"] == 76_980
        assert s12["raw_inputs_ne_no"] == 77_040
        assert s12["raw_inputs_delta_ne_no_minus_eq_yes"] == 60
        assert s12["blank_all"]["rows"] == 60
        assert s12["blank_all"]["households"] == 6
        assert s12["blank_all"]["item_mapped_rows"] == 55  # every nonblank code (#2793; was 53)
        assert s12["blank_all"]["any_nonnull_payload_rows"] == 0
        assert s12["blank_with_payload"]["rows"] == 0
        assert s12["blank_with_payload"]["sum_Q"] == 0.0
        assert s12["blank_with_payload"]["sum_E"] == 0.0
        assert s12["explicit_no_with_payload"]["rows"] == 704
        assert s12["explicit_no_with_payload"]["households"] == 601
        assert s12["explicit_no_with_payload"]["qty_pos_rows"] == 212
        assert s12["explicit_no_with_payload"]["qty_pos_households"] == 153
        assert s12["explicit_no_with_payload"]["qty_cells"] == 504
        assert s12["explicit_no_with_payload"]["priced_qty_cells"] == 496
        assert s12["explicit_no_with_payload"]["served_eligible_rows"] == 212  # #2793 (was 211)
        assert s12["explicit_no_with_payload"]["sum_Q"] == pytest.approx(1_926.30, abs=1e-3)
        assert s12["explicit_no_with_payload"]["sum_E"] == pytest.approx(4_029.54, abs=1e-2)

        # GLSS7 (2016-17) #1140 reference control
        s16 = held_audit["step1"]["2016-17"]
        assert s16["total_rows"] == 934_584
        assert s16["raw_inputs_eq_yes"] == 65_609
        assert s16["raw_inputs_ne_no"] == 66_329
        assert s16["raw_inputs_delta_ne_no_minus_eq_yes"] == 720
        assert s16["blank_all"]["rows"] == 720
        assert s16["blank_all"]["households"] == 77
        assert s16["blank_with_payload"]["rows"] == 48
        assert s16["blank_with_payload"]["households"] == 14
        assert s16["blank_with_payload"]["qty_pos_rows"] == 39
        assert s16["blank_with_payload"]["qty_pos_households"] == 11
        assert s16["blank_with_payload"]["qty_pos_items"] == 22
        assert s16["blank_with_payload"]["price_only_rows"] == 9
        assert s16["blank_with_payload"]["qty_cells"] == 109
        assert s16["blank_with_payload"]["priced_qty_cells"] == 108
        assert s16["blank_with_payload"]["price_only_cells"] == 17
        assert s16["blank_with_payload"]["sum_Q"] == pytest.approx(285.0)
        assert s16["blank_with_payload"]["sum_E"] == pytest.approx(1_009.05)
        assert s16["explicit_no_with_payload"]["qty_pos_rows"] == 0
        assert s16["explicit_no_with_payload"]["price_only_rows"] == 12_038
        assert s16["explicit_no_with_payload"]["unit_or_months_only_rows"] == 13
        assert s16["explicit_no_with_payload"]["sum_Q"] == 0.0
        assert s16["explicit_no_with_payload"]["sum_E"] == 0.0

    @private_held_check
    def test_step3_pre_glss7_alignment_has_exact_zero_downstream_delta(self, held_audit):
        cf = held_audit["counterfactual_pre_glss7_alignment"]
        assert cf["food_acquired"]["delta"]["rows"] == 0
        assert cf["food_acquired"]["delta"]["produced_rows"] == 0
        assert cf["food_acquired"]["delta"]["stamped_8h_rows"] == 0
        assert cf["food_acquired"]["delta"]["sum_Q"] == 0.0
        assert cf["food_acquired"]["delta"]["sum_E"] == 0.0
        assert cf["food_expenditures_purchased"]["delta"]["rows"] == 0
        assert cf["food_expenditures_purchased"]["delta"]["sum_E"] == 0.0
        assert cf["food_expenditures_total"]["delta"]["rows"] == 0
        assert cf["food_expenditures_total"]["delta"]["sum_E"] == 0.0
        assert cf["food_quantities_kgs"]["delta"]["rows"] == 0
        assert cf["food_quantities_kgs"]["delta"]["kg_rows"] == 0
        assert cf["food_quantities_kgs"]["delta"]["sum_kg"] == 0.0
        assert cf["nutrition"]["delta"]["rows"] == 0
        assert cf["nutrition"]["delta"]["kg_entering_fct"] == 0.0
        assert cf["nutrition"]["delta"]["sum_energy_kcal"] == 0.0
        assert cf["nutrition"]["max_abs_cell_diff"] == 0.0

    @private_held_check
    def test_step3_glss7_1140_control_detects_exact_nonzero_deltas(self, held_audit):
        ctrl = held_audit["counterfactual_glss7_1140_control"]
        assert ctrl["food_acquired"]["delta"]["rows"] == 126
        assert ctrl["food_acquired"]["delta"]["produced_rows"] == 126
        assert ctrl["food_acquired"]["delta"]["stamped_8h_rows"] == 108
        assert ctrl["food_acquired"]["delta"]["by_wave"]["2016-17"]["sum_Q_produced"] == pytest.approx(285.0)
        assert ctrl["food_acquired"]["delta"]["by_wave"]["2016-17"]["sum_E_produced"] == pytest.approx(1_009.05)

        assert ctrl["food_expenditures_purchased"]["delta"]["rows"] == 0
        assert ctrl["food_expenditures_purchased"]["delta"]["sum_E"] == 0.0
        assert ctrl["food_expenditures_total"]["delta"]["rows"] == 38
        assert ctrl["food_expenditures_total"]["delta"]["by_wave"]["2016-17"]["sum_E"] == pytest.approx(1_009.05)

        assert ctrl["food_quantities_kgs"]["delta"]["rows"] == 39
        assert ctrl["food_quantities_kgs"]["delta"]["kg_rows"] == 38
        assert ctrl["food_quantities_kgs"]["delta"]["by_wave"]["2016-17"]["sum_kg"] == pytest.approx(
            241.080556145, abs=1e-4
        )
        for pre_w in audit.PRE_GLSS7_WAVES:
            assert ctrl["food_quantities_kgs"]["delta"]["by_wave"][pre_w]["sum_kg"] == 0.0

        # The replica applies no_kg_factor.yml as _/nutrition.py does since #1072.
        # Without it these two were 241.087756 kg and 480,240.99 kcal, the
        # difference being 0.0072 kg of refused eggs.
        assert ctrl["nutrition"]["delta"]["rows"] == 0
        assert ctrl["nutrition"]["delta"]["by_wave"]["2016-17"]["kg_entering_fct"] == pytest.approx(
            241.080556144, abs=1e-4
        )
        assert ctrl["nutrition"]["delta"]["by_wave"]["2016-17"]["sum_energy_kcal"] == pytest.approx(
            480_230.1899, abs=1e-2
        )
        assert ctrl["nutrition"]["max_abs_cell_diff"] == pytest.approx(379_130.8447, abs=1e-2)
