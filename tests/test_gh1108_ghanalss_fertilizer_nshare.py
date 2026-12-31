"""GH #1108 pre-ruling diagnostic tests for ``GhanaLSS`` ``plot_inputs``
``'Fertilizer'`` (1,091 rows): kind verification, unit/unit-value breakdown,
mass-conversion bottlenecks, Option A vs Option B ``nitrogen_kg`` simulations,
and zero build-closure / cache-hash coupling.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
import subprocess
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, _build_registry, transformations
from lsms_library._ghanalss_fertilizer_nshare_audit import (
    audit_fertilizer_units_and_unit_values,
    audit_ghanalss_fertilizer_nshare_held,
    audit_raw_y09d1b_y09d1c,
    simulate_option_a_documented_refusal,
    simulate_option_b_nominal_share,
)
from lsms_library.paths import countries_root

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _synthetic_plot_inputs(rows: list[tuple[str, str, str, str, str, float, str, float]]) -> pd.DataFrame:
    df = pd.DataFrame(
        rows,
        columns=["t", "i", "plot_id", "input", "j", "Quantity", "u", "Cost"],
    ).set_index(["t", "i", "plot_id", "input", "j"])
    df.attrs["country"] = "GhanaLSS"
    df.attrs["unit_kg"] = {"GhanaLSS": {"quintal": 100.0}}
    return df


# ---------------------------------------------------------------------------
# Offline synthetic unit tests
# ---------------------------------------------------------------------------


def test_raw_y09d1b_y09d1c_audit_separates_chemical_from_organic_and_drops_na_crop():
    fert_87 = pd.DataFrame([
        {"HID": 1001, "FERTCR": 22, "FERTQNT": 2.0, "FERTQNTU": 4, "FERTAMT": 2800.0, "FERTHAR": 1, "FERTOB": 4, "FERTOBC": 2},
        {"HID": 1001, "FERTCR": 25, "FERTQNT": 20.0, "FERTQNTU": 2, "FERTAMT": 600.0, "FERTHAR": 1, "FERTOB": 1, "FERTOBC": 1},
        {"HID": 1002, "FERTCR": np.nan, "FERTQNT": 6.0, "FERTQNTU": 4, "FERTAMT": 9600.0, "FERTHAR": 1, "FERTOB": 1, "FERTOBC": 2},
        {"HID": 1003, "FERTCR": 22, "FERTQNT": 0.0, "FERTQNTU": 4, "FERTAMT": 400.0, "FERTHAR": 2, "FERTOB": 8, "FERTOBC": 2},
    ])
    man_87 = pd.DataFrame([
        {"HID": 1001, "MANUCR": 24, "MANUQNT": 5.0, "MANUQNTU": 7, "MANUAMT": 0.0, "MANUHAR": 1, "MANUOB": 1},
        {"HID": 1004, "MANUCR": 24, "MANUQNT": 10.0, "MANUQNTU": 7, "MANUAMT": 0.0, "MANUHAR": 1, "MANUOB": 2},
        {"HID": 1005, "MANUCR": np.nan, "MANUQNT": 2.0, "MANUQNTU": 7, "MANUAMT": 0.0, "MANUHAR": 1, "MANUOB": 1},
    ])
    out = audit_raw_y09d1b_y09d1c(
        {"1987-88": fert_87},
        {"1987-88": man_87},
        unit_map={2: "Kilogram", 4: "Mini Bag", 7: "Basket"},
        crop_map={22: "Maize", 24: "Sorghum/Millet/Guinea Corn", 25: "Tomato"},
    )
    w = out["by_wave"]["1987-88"]
    assert w["fert_raw_rows"] == 4
    assert w["fert_dropped_missing_crop"] == 1
    assert w["fert_served_rows"] == 3
    assert w["fert_public_agency_rows"] == 2
    assert w["fert_private_source_rows"] == 1
    assert w["fert_zero_quantity_rows"] == 1
    assert w["fert_dropped_records"][0]["unit_label"] == "Mini Bag"
    assert w["fert_dropped_records"][0]["cost"] == 9600.0
    assert w["manure_raw_rows"] == 3
    assert w["manure_dropped_missing_crop"] == 1
    assert w["manure_served_rows"] == 2
    assert w["manure_zero_cost_rows"] == 2
    assert w["fertilizer_households"] == 2
    assert w["manure_households"] == 2
    assert w["both_households"] == 1
    assert w["union_households"] == 3
    assert w["fertilizer_zero_qty_only_households"] == 1


def test_unit_value_audit_flags_bag_parity_pounds_gap_and_ton_anomaly():
    pi = _synthetic_plot_inputs([
        ("1987-88", "hh1", "Farm-level", "Fertilizer", "Maize", 10.0, "Kg", 300.0),
        ("1987-88", "hh2", "Farm-level", "Fertilizer", "Maize", 2.0, "Mini Bag", 3000.0),
        ("1987-88", "hh3", "Farm-level", "Fertilizer", "Tomato", 1.0, "Maxi Bag", 1500.0),
        ("1987-88", "hh4", "Farm-level", "Fertilizer", "Pepper", 5.0, "Pounds", 150.0),
        ("1987-88", "hh5", "Farm-level", "Fertilizer", "Maize", 20.0, "Ton", 1000.0),
        ("1987-88", "hh6", "Farm-level", "Fertilizer", "Rice", 1.0, "Litre", 40.0),
        ("1987-88", "hh1", "Farm-level", "Manure", "Maize", 4.0, "Basket", 0.0),
    ])
    res = audit_fertilizer_units_and_unit_values(pi)
    s = res["summary"]
    assert s["fertilizer_rows_total"] == 6
    assert s["direct_metric_rows_vam_true"] == 2   # Kg + Litre
    assert s["direct_metric_rows_vam_false"] == 1  # Kg only
    assert s["kg_baseline_by_wave"]["1987-88"]["median_cedis_per_kg"] == pytest.approx(30.0)
    assert s["anomalies"]["pounds_plural_missing_known_metric_rows"] == 1
    assert s["anomalies"]["ton_missing_known_metric_rows"] == 1
    assert s["anomalies"]["ton_suspicious_low_unit_value_rows"] == 1
    assert s["anomalies"]["maxibag_vs_minibag_uv_ratio_by_wave"]["1987-88"] == pytest.approx(1.0)

    bwu = res["by_wave_unit"].set_index("u")
    assert bwu.loc["Mini Bag", "implied_kg_median"] == pytest.approx(50.0)
    assert bwu.loc["Maxi Bag", "implied_kg_median"] == pytest.approx(50.0)
    assert bwu.loc["Ton", "implied_kg_median"] == pytest.approx(50.0 / 30.0)


def test_option_a_separates_unproducted_inorganic_refusal_from_organic_and_unknown_gap():
    pi = _synthetic_plot_inputs([
        ("1987-88", "hh1", "Farm-level", "Fertilizer", "Maize", 20.0, "Kg", 600.0),
        ("1987-88", "hh2", "Farm-level", "Manure", "Maize", 5.0, "Basket", 0.0),
        ("1987-88", "hh3", "Farm-level", "Mystery Fertilizer", "Maize", 10.0, "Kg", 300.0),
        ("1987-88", "hh1", "Farm-level", "Seed", "Maize", np.nan, pd.NA, 200.0),
    ])
    opt_a = simulate_option_a_documented_refusal(pi)
    assert opt_a["served_plots"] == 0
    assert opt_a["total_nitrogen_kg"] == 0.0
    assert opt_a["current_warning_count"] == 1
    assert opt_a["refused_organic_labels"] == {"Manure": 1}
    assert opt_a["refused_unproducted_inorganic_labels"] == {"Fertilizer": 1}
    assert opt_a["unmapped_gap_labels"] == {"Mystery Fertilizer": 1}
    assert "unproducted inorganic class, refused a share by policy (GH #1108): 'Fertilizer' (1 rows)" in opt_a["proposed_option_a_warning"]
    assert "no share keyed (a gap): 'Mystery Fertilizer' (1 rows)" in opt_a["proposed_option_a_warning"]
    assert "organic, refused a share by policy (GH #867): 'Manure' (1 rows)" in opt_a["proposed_option_a_warning"]


def test_option_b_discloses_partial_plots_when_container_units_lack_kg_factor():
    pi = _synthetic_plot_inputs([
        # hh1 has both Kg and Packet/bag -> partial plot when Packet/bag lacks a kg factor
        ("1987-88", "hh1", "Farm-level", "Fertilizer", "Maize", 10.0, "Kg", 300.0),
        ("1987-88", "hh1", "Farm-level", "Fertilizer", "Tomato", 2.0, "Packet/bag", 2800.0),
        # hh2 has Mini Bag only -> plots_none without Mini Bag=50 kg, served with Mini Bag=50 kg
        ("1987-88", "hh2", "Farm-level", "Fertilizer", "Maize", 1.0, "Mini Bag", 1400.0),
        # hh3 has Litre only -> served under volume_as_mass=True, omitted under False
        ("1987-88", "hh3", "Farm-level", "Fertilizer", "Rice", 2.0, "Litre", 80.0),
        # hh4 has Manure only -> refused_organic
        ("1987-88", "hh4", "Farm-level", "Manure", "Maize", 3.0, "Basket", 0.0),
    ])
    scenarios = (
        ("current", 0.20, True, None),
        ("mass_only", 0.20, False, None),
        ("with_bags_50kg", 0.20, True, {"Mini Bag": 50.0, "Packet/bag": 50.0}),
    )
    opt_b = simulate_option_b_nominal_share(pi, scenarios=scenarios)

    cur = opt_b["scenarios"]["current"]
    assert cur["served_plots"] == 2
    assert cur["total_nitrogen_kg"] == pytest.approx((10.0 + 2.0) * 0.20)
    assert cur["lines_used"] == 2
    assert cur["lines_omitted"]["no_unit_factor"] == 2
    assert cur["lines_omitted"]["refused_organic"] == 1
    assert cur["plots_partial"] == 1
    assert cur["plots_none"] == 2  # hh2 (Mini Bag) + hh4 (Manure)

    mass_only = opt_b["scenarios"]["mass_only"]
    assert mass_only["served_plots"] == 1
    assert mass_only["total_nitrogen_kg"] == pytest.approx(10.0 * 0.20)
    assert mass_only["lines_omitted"]["no_unit_factor"] == 3

    bags = opt_b["scenarios"]["with_bags_50kg"]
    assert bags["served_plots"] == 3
    assert bags["total_nitrogen_kg"] == pytest.approx((10.0 + 100.0 + 50.0 + 2.0) * 0.20)
    assert bags["lines_omitted"]["no_unit_factor"] == 0
    assert bags["plots_partial"] == 0
    assert bags["plots_none"] == 1  # hh4 (Manure only)


def test_zero_runtime_import_build_closure_and_cache_hash_coupling(fresh_process_fingerprints):
    """Verify the audit module is unimported at runtime and moves zero hashes."""
    pkg_root = Path(transformations.__file__).resolve().parent
    target_mod = "_ghanalss_fertilizer_nshare_audit"

    # 1. AST scan over all lsms_library/**/*.py except the audit module itself
    for py_path in sorted(pkg_root.rglob("*.py")):
        if py_path.name == f"{target_mod}.py":
            continue
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert target_mod not in alias.name, f"{py_path} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert target_mod not in mod, f"{py_path} imports from {mod}"
                for alias in node.names:
                    assert alias.name != target_mod, f"{py_path} imports {alias.name}"

    # 2. _BUILD_TRANSFORMS closures (exact required unpacking) & GhanaLSS plot_inputs fingerprints
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f"Empty closure for {name}"
        assert all(target_mod not in part for part in parts), f"{name} closure references {target_mod}"

    scripts = (
        str(countries_root() / "GhanaLSS/1987-88/_/plot_inputs.py"),
        str(countries_root() / "GhanaLSS/1988-89/_/plot_inputs.py"),
    )
    fp = _build_registry.framework_imports_fingerprint(scripts)
    assert isinstance(fp, str) and _HEX64_RE.match(fp)

    # 3. Fresh subprocess confirms audit module is absent from sys.modules and
    #    GhanaLSS plot_inputs cache hashes are deterministic 64-hex before & after import.
    code = (
        "import sys\n"
        "import lsms_library as ll\n"
        "from lsms_library import Country, _build_registry\n"
        "assert 'lsms_library._ghanalss_fertilizer_nshare_audit' not in sys.modules\n"
        "c = Country('GhanaLSS', preload_panel_ids=False)\n"
        "h_before = c._table_cache_hash('plot_inputs', ['1987-88', '1988-89'])\n"
        "w87_before = c['1987-88']._input_hash('plot_inputs')\n"
        "w88_before = c['1988-89']._input_hash('plot_inputs')\n"
        "bt_before = _build_registry.build_transforms_fingerprint()\n"
        "import lsms_library._ghanalss_fertilizer_nshare_audit as _audit\n"
        "assert 'lsms_library._ghanalss_fertilizer_nshare_audit' in sys.modules\n"
        "h_after = c._table_cache_hash('plot_inputs', ['1987-88', '1988-89'])\n"
        "w87_after = c['1987-88']._input_hash('plot_inputs')\n"
        "w88_after = c['1988-89']._input_hash('plot_inputs')\n"
        "bt_after = _build_registry.build_transforms_fingerprint()\n"
        "assert h_before == h_after and len(h_before) == 64\n"
        "assert w87_before == w87_after and len(w87_before) == 64\n"
        "assert w88_before == w88_after and len(w88_before) == 64\n"
        "assert bt_before == bt_after and len(bt_before) == 64\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


# ---------------------------------------------------------------------------
# Held-data tests (@pytest.mark.requires_s3)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_ghanalss_audit():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pi = Country("GhanaLSS").plot_inputs()
    return audit_ghanalss_fertilizer_nshare_held(plot_inputs=pi)


@pytest.mark.requires_s3
class TestGH1108GhanaLSSHeldData:
    def test_raw_y09d1b_y09d1c_counts_and_public_agency_provenance(self, held_ghanalss_audit):
        raw = held_ghanalss_audit["raw"]
        w87 = raw["by_wave"]["1987-88"]
        w88 = raw["by_wave"]["1988-89"]
        tot = raw["totals"]

        assert w87["fert_raw_rows"] == 530
        assert w87["fert_dropped_missing_crop"] == 1
        assert w87["fert_served_rows"] == 529
        assert w87["fert_duplicate_hid_crop"] == 0
        assert w87["fert_public_agency_rows"] == 301
        assert w87["fert_private_source_rows"] == 228

        assert w88["fert_raw_rows"] == 562
        assert w88["fert_dropped_missing_crop"] == 0
        assert w88["fert_served_rows"] == 562
        assert w88["fert_duplicate_hid_crop"] == 0
        assert w88["fert_public_agency_rows"] == 315
        assert w88["fert_private_source_rows"] == 247
        assert w88["fert_zero_quantity_rows"] == 2
        assert w88["fertilizer_zero_qty_only_households"] == 1

        assert tot["fert_served_rows"] == 1_091
        assert tot["fert_public_agency_rows"] == 616
        assert tot["fert_private_source_rows"] == 475
        assert tot["fert_positive_cost_rows"] == 1_062
        assert tot["fert_zero_cost_rows"] == 29

        assert w87["manure_raw_rows"] == 178
        assert w87["manure_served_rows"] == 178
        assert w88["manure_raw_rows"] == 266
        assert w88["manure_dropped_missing_crop"] == 1
        assert w88["manure_served_rows"] == 265
        assert tot["manure_served_rows"] == 443
        assert tot["manure_zero_cost_rows"] == 422

    def test_served_plot_inputs_fertilizer_units_unit_values_and_anomalies(self, held_ghanalss_audit):
        u = held_ghanalss_audit["units"]
        s = u["summary"]

        assert s["total_plot_inputs_rows"] == 11_282
        assert s["fertilizer_rows_total"] == 1_091
        assert s["fertilizer_rows_by_wave"] == {"1987-88": 529, "1988-89": 562}
        assert s["input_counts_total"]["Manure"] == 443
        assert s["fertilizer_qty_nonnull"] == 1_091
        assert s["fertilizer_qty_positive"] == 1_089
        assert s["fertilizer_qty_zero"] == 2
        assert s["fertilizer_hh_waves_total"] == 706
        assert s["fertilizer_hh_waves_by_wave"] == {"1987-88": 338, "1988-89": 368}

        expected_units = {
            "Mini Bag": 728,
            "Kg": 198,
            "Maxi Bag": 61,
            "American Tin": 44,
            "Bowl": 22,
            "Pounds": 13,
            "Gallon": 12,
            "All": 4,
            "Litre": 4,
            "Beer Bottle": 2,
            "Bunch": 1,
            "Fruit": 1,
            "Ton": 1,
        }
        assert s["fertilizer_unit_counts"] == expected_units

        # Mass-conversion bottleneck: only 202/1091 rows (4.42% of spend) convert today
        assert s["direct_metric_rows_vam_true"] == 202
        assert s["direct_metric_rows_vam_false"] == 198
        assert s["direct_metric_hh_waves_vam_true"] == 103
        assert s["direct_metric_hh_waves_vam_false"] == 101
        assert s["direct_metric_cost_pct_vam_true"] == pytest.approx(4.42, abs=0.01)
        assert s["minibag_cost_pct"] == pytest.approx(88.81, abs=0.01)
        assert s["bags_combined_cost_pct"] == pytest.approx(94.57, abs=0.01)

        # Unit-value implied masses confirm Mini Bag ~ 50 kg and Maxi Bag ~ 50 kg (not 100 kg)
        bwu = u["by_wave_unit"].set_index(["t", "u"])
        assert bwu.loc[("1987-88", "Mini Bag"), "implied_kg_median"] == pytest.approx(1400.0 / 28.8, rel=1e-4)
        assert bwu.loc[("1987-88", "Maxi Bag"), "implied_kg_median"] == pytest.approx(1350.0 / 28.8, rel=1e-4)
        assert bwu.loc[("1988-89", "Mini Bag"), "implied_kg_median"] == pytest.approx(2000.0 / (140.0 / 3.0), rel=1e-3)
        assert bwu.loc[("1988-89", "Maxi Bag"), "implied_kg_median"] == pytest.approx(2500.0 / (140.0 / 3.0), rel=1e-3)
        assert s["anomalies"]["pounds_plural_missing_known_metric_rows"] == 13
        assert s["anomalies"]["ton_missing_known_metric_rows"] == 1
        assert s["anomalies"]["ton_suspicious_low_unit_value_rows"] == 1

    def test_current_nitrogen_kg_warning_and_option_a_partition(self, held_ghanalss_audit):
        opt_a = held_ghanalss_audit["option_a"]
        assert opt_a["served_plots"] == 0
        assert opt_a["total_nitrogen_kg"] == 0.0
        assert opt_a["current_warning_count"] == 1
        msg = opt_a["current_warnings"][0]
        assert "'Fertilizer' (1,091 rows)" in msg
        assert "'Manure' (443 rows)" in msg
        assert opt_a["refused_unproducted_inorganic_labels"] == {"Fertilizer": 1_091}
        assert opt_a["refused_organic_labels"] == {"Manure": 443}
        assert opt_a["unmapped_gap_labels"] == {}

        pp = opt_a["partial_plots_summary"]
        assert pp["lines"] == 1_534
        assert pp["lines_used"] == 0
        assert pp["lines_nil"]["zero_quantity"] == 2
        assert pp["lines_omitted"]["no_share"] == 1_089
        assert pp["lines_omitted"]["refused_organic"] == 443
        assert pp["plots_none"] == 896
        assert pp["by_wave"]["1987-88"]["plots_none"] == 412
        assert pp["by_wave"]["1988-89"]["plots_none"] == 484

    def test_option_b_mass_conversion_coverage_and_ton_blowup(self, held_ghanalss_audit):
        sc = held_ghanalss_audit["option_b"]["scenarios"]

        cur = sc["nominal_020_current_u_kg"]
        assert cur["served_plots"] == 103
        assert cur["lines_used"] == 202
        assert cur["lines_omitted"]["no_unit_factor"] == 887
        assert cur["lines_omitted"]["refused_organic"] == 443
        assert cur["plots_partial"] == 18
        assert cur["plots_none"] == 793
        assert cur["total_nitrogen_kg"] == pytest.approx(885.90, abs=1e-4)

        mass_only = sc["nominal_020_current_u_kg_mass_only"]
        assert mass_only["served_plots"] == 101
        assert mass_only["lines_used"] == 198
        assert mass_only["total_nitrogen_kg"] == pytest.approx(885.10, abs=1e-4)

        # Naive Ton=1000 kg adds 4,000 kg N from a single miscoded 1,000-cedi row
        ton_naive = sc["nominal_020_plus_pounds_and_ton_naive"]
        assert ton_naive["served_plots"] == 114
        assert ton_naive["total_nitrogen_kg"] == pytest.approx(4_890.4359, abs=1e-3)

        mb50 = sc["nominal_020_plus_minibag_50kg"]
        assert mb50["served_plots"] == 598
        assert mb50["lines_used"] == 930
        assert mb50["lines_omitted"]["no_unit_factor"] == 161
        assert mb50["total_nitrogen_kg"] == pytest.approx(21_005.90, abs=1e-4)

        both50 = sc["nominal_020_plus_minibag_50kg_maxibag_50kg"]
        assert both50["served_plots"] == 642
        assert both50["lines_used"] == 991
        assert both50["lines_omitted"]["no_unit_factor"] == 100
        assert both50["total_nitrogen_kg"] == pytest.approx(22_145.90, abs=1e-4)
        assert both50["fertilizer_spend_coverage_pct"] == pytest.approx(98.96, abs=0.01)
