"""GH #2255: Cross-country measurement & counterfactual audit of field kilogram estimates.

Two test tiers:
- Fast offline synthetic & cache-hash tests (``-m "not requires_s3"``): verify
  non-mutating counterfactual rung fallthrough, ``u == 'Kg'`` and container
  consistency calculations, import isolation, and ``0`` cache-hash movement
  across Niger, Mali, and Ethiopia.
- Held-data tests (``@pytest.mark.requires_s3``): pin verbatim Stata variable
  labels, per-wave ``crop_production`` / ``harvest_kg`` / ``yield_kg`` counts,
  ``survey_kg`` row and mass shares, ``u == 'Kg'`` & container consistency, and
  exact counterfactual deltas across Niger, Mali, and Ethiopia.
"""
from __future__ import annotations

import importlib.util
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _field_kg_estimate_audit as audit
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Offline synthetic & hygiene tests (no S3 / L1 microdata required)
# ---------------------------------------------------------------------------


def test_audit_module_not_imported_by_runtime_or_builders():
    """The #2255 audit module must stay unimported by builders so 0 hashes move."""
    pkg_root = countries_root().parent
    checked = [
        pkg_root / "__init__.py",
        pkg_root / "country.py",
        pkg_root / "transformations.py",
        pkg_root / "feature.py",
    ]
    for country in ("Niger", "Mali", "Ethiopia"):
        checked.extend((countries_root() / country).rglob("*.py"))
    for path in checked:
        text = path.read_text(encoding="utf-8")
        assert "_field_kg_estimate_audit" not in text, f"Unexpected import in {path}"


def test_zero_cache_hash_movement_niger_mali_ethiopia():
    """0 cache hashes moved across Niger, Mali, and Ethiopia crop_production."""
    diffs = audit.verify_zero_cache_hash_movement()
    assert diffs == {}, f"Unexpected cache hash movement: {diffs}"


def _synthetic_crop_production() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Synthetic multi-wave crop_production + plot_features covering every rung."""
    rows = [
        # Wave 1: field kg totals in Quantity_kg across Kg (exact & discrepant),
        # sized sack, declared Quintal, reported KgFactor, and unsized Botte/Tiya.
        ("2021-22", "h1", "1_1", "Millet", "Kg", 100.0, 100.0, np.nan),
        ("2021-22", "h2", "1_1", "Millet", "Kg", 50.0, 65.0, np.nan),
        ("2021-22", "h3", "1_1", "Millet", "Sac de 100 kg", 2.0, 180.0, np.nan),
        ("2021-22", "h4", "1_1", "Millet", "Quintal", 3.0, 270.0, np.nan),
        ("2021-22", "h5", "1_1", "Millet", "Botte", 10.0, 125.0, np.nan),
        ("2021-22", "h6", "1_1", "Millet", "Tiya", 20.0, 50.0, np.nan),
        ("2021-22", "h7", "1_1", "Millet", "Panier", 4.0, 90.0, 20.0),
        # Wave 2: field estimate stored only in Quantity_kg_estimate (unconsumed)
        ("2018-19", "h1", "1_1", "Millet", "Kg", 40.0, np.nan, np.nan),
        ("2018-19", "h2", "1_1", "Millet", "Botte", 5.0, np.nan, np.nan),
    ]
    cp = pd.DataFrame(
        rows,
        columns=["t", "i", "plot_id", "j", "u", "Quantity", "Quantity_kg", "KgFactor"],
    ).set_index(["t", "i", "plot_id", "j", "u"])
    cp["Quantity_kg_estimate"] = pd.array(
        [pd.NA] * 7 + [40.0, 55.0], dtype="Float64"
    )
    cp.attrs["country"] = "Testland"
    cp.attrs["unit_kg"] = {"Testland": {"quintal": 100.0}}

    pf = pd.DataFrame(
        [
            ("2021-22", f"h{k}", "1_1", 0.5) for k in range(1, 8)
        ] + [
            ("2018-19", "h1", "1_1", 0.5),
            ("2018-19", "h2", "1_1", 0.5),
        ],
        columns=["t", "i", "plot_id", "Area"],
    ).set_index(["t", "i", "plot_id"])
    return cp, pf


def test_wave_harvest_kg_summary_synthetic():
    cp, pf = _synthetic_crop_production()
    s = audit.wave_harvest_kg_summary(cp, pf)
    w21 = s.loc["2021-22"]
    assert w21["cp_rows"] == 7
    assert w21["qty_pos_rows"] == 7
    assert w21["kg_col_pos_rows"] == 7
    assert w21["harvest_kg_rows"] == 7
    assert w21["harvest_kg_total"] == pytest.approx(880.0)
    assert w21["rung_rows_survey_kg"] == 7
    assert w21["survey_kg_row_share_all"] == pytest.approx(1.0)
    assert w21["survey_kg_mass_share"] == pytest.approx(1.0)
    assert w21["yield_kg_rows"] == 7

    w18 = s.loc["2018-19"]
    assert w18["rung_rows_survey_kg"] == 0
    assert w18["rung_rows_metric"] == 1
    assert w18["rung_rows_none"] == 1
    assert w18["harvest_kg_total"] == pytest.approx(40.0)


def test_counterfactual_move_to_estimate_rung_fallthrough_and_non_mutation():
    cp, pf = _synthetic_crop_production()
    snapshot = cp.copy(deep=True)
    res = audit.counterfactual_move_to_estimate(cp, ["2021-22"], plot_features=pf)

    # Input DataFrame and attrs must never be mutated.
    pd.testing.assert_frame_equal(cp, snapshot)
    assert cp.attrs == {"country": "Testland", "unit_kg": {"Testland": {"quintal": 100.0}}}

    w = res["per_wave"].loc["2021-22"]
    assert w["survey_kg_rows_removed"] == 7
    assert w["survey_kg_mass_removed"] == pytest.approx(880.0)
    # Kg (2), Sac de 100 kg (1), declared Quintal (1) -> metric (4 rows)
    assert w["fell_to_metric_rows"] == 4
    # Before metric-bound rows: 100 + 65 + 180 + 270 = 615
    # After metric-bound rows:  100 + 50 + 200 + 300 = 650 (delta +35)
    assert w["fell_to_metric_kg_delta"] == pytest.approx(35.0)
    # Botte (1) + Tiya (1) -> none (2 rows, 175 kg lost)
    assert w["fell_to_none_rows"] == 2
    assert w["fell_to_none_kg_lost"] == pytest.approx(175.0)
    # Panier (1) had KgFactor=20 -> reported (4 * 20 = 80 vs 90 before, delta -10)
    assert w["harvest_kg_rows_before"] == 7
    assert w["harvest_kg_rows_after"] == 5
    assert w["harvest_kg_total_before"] == pytest.approx(880.0)
    assert w["harvest_kg_total_after"] == pytest.approx(730.0)
    assert w["yield_kg_rows_before"] == 7
    assert w["yield_kg_rows_after"] == 5

    trans = res["transitions"].set_index(["after_source", "u"])
    # Specifically verify u == 'Kg' delta when Quantity_kg != Quantity (65 -> 50 = -15)
    assert trans.loc[("metric", "Kg"), "rows"] == 2
    assert trans.loc[("metric", "Kg"), "mass_delta"] == pytest.approx(-15.0)
    assert trans.loc[("metric", "Quintal"), "mass_delta"] == pytest.approx(30.0)
    assert trans.loc[("reported", "Panier"), "mass_after"] == pytest.approx(80.0)
    assert trans.loc[("none", "Botte"), "mass_before"] == pytest.approx(125.0)
    assert trans.loc[("none", "Tiya"), "mass_before"] == pytest.approx(50.0)


def test_instrument_agreement_summary_synthetic():
    # Build deterministic Tiya (exact 2.5 kg) vs dispersed Botte (5..20 kg) + Kg pairs
    rows = []
    for k in range(6):
        rows.append(("2021-22", f"t{k}", "1_1", "Millet", "Tiya", float(k + 1), 2.5 * (k + 1)))
    for k, w in enumerate([5.0, 8.0, 10.0, 12.0, 15.0, 20.0]):
        rows.append(("2021-22", f"b{k}", "1_1", "Millet", "Botte", 2.0, 2.0 * w))
    rows.append(("2021-22", "k1", "1_1", "Millet", "Kg", 10.0, 10.0))
    rows.append(("2021-22", "k2", "1_1", "Millet", "Kg", 10.0, 30.0))  # >2x apart
    cp = pd.DataFrame(
        rows, columns=["t", "i", "plot_id", "j", "u", "Quantity", "Quantity_kg"]
    ).set_index(["t", "i", "plot_id", "j", "u"])

    diag = audit.instrument_agreement_summary(cp, min_cell_rows=5, min_unit_rows=5)
    kg = diag["kg_unit"].loc["2021-22"]
    assert kg["kg_unit_rows"] == 2
    assert kg["exact_eq_1"] == 1
    assert kg["gt_2x_apart"] == 1
    assert kg["net_delta_kg"] == pytest.approx(20.0)

    cons = diag["container_consistency"].loc["2021-22"]
    assert cons["cells_ge_min"] == 2
    assert cons["exact_constant_cells"] == 1  # Tiya is exact constant; Botte is dispersed
    pu = diag["per_unit"].set_index("u")
    assert pu.loc["Tiya", "mode_share"] == pytest.approx(1.0)
    assert pu.loc["Tiya", "iqr_over_median"] == pytest.approx(0.0)
    assert pu.loc["Botte", "iqr_over_median"] > 0.3


def test_counterfactual_promote_estimate_to_survey_kg_synthetic():
    rows = [
        ("2018-19", "h1", "1_1", "Teff", "Kg", 10.0, 10.0),
        ("2018-19", "h2", "1_1", "Teff", "Esir", 4.0, 16.0),
        ("2018-19", "h3", "1_1", "Teff", "Kg", 20.0, 0.0),  # 0 beside q>0 -> masked -> metric 20
    ]
    cp = pd.DataFrame(
        rows, columns=["t", "i", "plot_id", "j", "u", "Quantity", "Quantity_kg_estimate"]
    ).set_index(["t", "i", "plot_id", "j", "u"])
    before = cp.copy(deep=True)
    res = audit.counterfactual_promote_estimate_to_survey_kg(cp)
    pd.testing.assert_frame_equal(cp, before)
    w = res.loc["2018-19"]
    assert w["harvest_kg_rows_before"] == 2
    assert w["harvest_kg_total_before"] == pytest.approx(30.0)
    assert w["harvest_kg_rows_after"] == 3
    assert w["harvest_kg_total_after"] == pytest.approx(46.0)


# ---------------------------------------------------------------------------
# Held-data tests (verified directly against node-local projected L1 cache)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_tables():
    import lsms_library as ll

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = {}
        for cname in ("Niger", "Mali", "Ethiopia"):
            c = ll.Country(cname)
            out[cname] = (c, c.crop_production(), c.plot_features())
    return out


@pytest.fixture(scope="module")
def eth_shipped_factors():
    eth_path = countries_root() / "Ethiopia" / "_" / "ethiopia.py"
    sys.path.insert(0, str(eth_path.parent))
    try:
        spec = importlib.util.spec_from_file_location("eth_2255_mod", eth_path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return mod.crop_conversion_factors()
    finally:
        sys.path.remove(str(eth_path.parent))


@pytest.mark.requires_s3
def test_verbatim_stata_variable_labels():
    labels = audit.extract_stata_kg_labels().set_index(["country", "wave", "variable"])["label"]
    # Niger: 2011-12 rainy & dry + 2014-15 ask "quantité en kgs récoltée" (no "Estimation");
    # 2018-19 s16cq16c is sold state ("Etat du produit"); 2021-22 prints "Estimation".
    assert labels[("Niger", "2011-12", "as02eq07c")] == "quantité en kgs récoltée"
    assert labels[("Niger", "2011-12", "as03eq09c")] == "quantité en kgs récoltée"
    assert labels[("Niger", "2014-15", "AS02EQ07C")] == "Quantité en Kgs récoltée"
    assert "Etat du produit" in labels[("Niger", "2018-19", "s16cq16c")]
    assert labels[("Niger", "2021-22", "s16cq16c")] == "16C.16c. Estimation Quantité totale UML en kg"
    # Mali: 2017-18 s7fq13d is per-unit KgFactor; 2018-19 s16cq16c is sold state;
    # 2021-22 s16cq16c is "Estimation Quantité totale UML en kg".
    assert "Equivalent en KG" in labels[("Mali", "2017-18", "s7fq13d")]
    assert "Etat du produit" in labels[("Mali", "2018-19", "s16cq16c")]
    assert labels[("Mali", "2021-22", "s16cq16c")] == "16C.16c. Estimation Quantité totale UML en kg"
    # Ethiopia: W1 records kilos directly; W2/W4/W5 explicitly label estimate in kg.
    assert "KILOS" in labels[("Ethiopia", "2011-12", "ph_s9q12_a")]
    assert labels[("Ethiopia", "2013-14", "ph_s9q05")] == "Record estimate of [CROP] harvest given in Q4 in kgs"
    assert labels[("Ethiopia", "2015-16", "ph_s9q05")] == "How much [CROP] did you harvest from this [FIELD]?"
    assert labels[("Ethiopia", "2018-19", "s9q06")] == "6.RECORD THE ESTIMATE OF [CROP] HARVEST GIVEN IN Q4 IN KILOGRAMS."
    assert labels[("Ethiopia", "2021-22", "s9q06")] == "6.RECORD THE ESTIMATE OF [CROP] HARVEST GIVEN IN Q4 IN KILOGRAMS."


@pytest.mark.requires_s3
def test_niger_per_wave_summary_and_survey_kg_shares(held_tables):
    _, cp, pf = held_tables["Niger"]
    s = audit.wave_harvest_kg_summary(cp, pf)

    # Confirm 2014-15 and 2018-19 are NOT absent from Quantity_kg / survey_kg!
    expected = {
        "2011-12": (12542, 9371, 9258, 2115842.06, 9260, 2168146.06, 9258, 30, 5070),
        "2014-15": (9297, 8426, 8324, 2447341.00, 8339, 2455341.00, 8324, 15, 4062),
        "2018-19": (13717, 13280, 2549, 192294.07, 2585, 228989.07, 2549, 36, 2059),
        "2021-22": (13486, 11942, 11941, 2953597.86, 10889, 2953597.86, 11941, 0, 5546),
    }
    for wave, (cp_n, q_pos, qkg_n, qkg_sum, hk_n, hk_tot, sv_n, met_n, yk_n) in expected.items():
        r = s.loc[wave]
        assert int(r["cp_rows"]) == cp_n
        assert int(r["qty_pos_rows"]) == q_pos
        assert int(r["kg_col_pos_rows"]) == qkg_n
        assert r["kg_col_sum"] == pytest.approx(qkg_sum, abs=0.05)
        assert int(r["harvest_kg_rows"]) == hk_n
        assert r["harvest_kg_total"] == pytest.approx(hk_tot, abs=0.05)
        assert int(r["rung_rows_survey_kg"]) == sv_n
        assert int(r["rung_rows_metric"]) == met_n
        assert int(r["yield_kg_rows"]) == yk_n
    assert s.loc["2011-12", "survey_kg_mass_share"] == pytest.approx(2115842.06 / 2168146.06, abs=1e-4)
    assert s.loc["2021-22", "survey_kg_mass_share"] == pytest.approx(1.0, abs=1e-6)


@pytest.mark.requires_s3
def test_mali_per_wave_summary_and_survey_kg_shares(held_tables):
    _, cp, pf = held_tables["Mali"]
    s = audit.wave_harvest_kg_summary(cp, pf)

    assert int(s.loc["2014-15", "kg_col_pos_rows"]) == 0
    assert int(s.loc["2017-18", "kg_col_pos_rows"]) == 0
    assert int(s.loc["2017-18", "rung_rows_reported"]) == 21039
    assert int(s.loc["2017-18", "rung_rows_survey_median"]) == 1636
    assert int(s.loc["2018-19", "kg_col_pos_rows"]) == 0
    assert int(s.loc["2018-19", "rung_rows_metric"]) == 5617

    w21 = s.loc["2021-22"]
    assert int(w21["cp_rows"]) == 7498
    assert int(w21["qty_pos_rows"]) == 3669
    assert int(w21["kg_col_pos_rows"]) == 306
    assert w21["kg_col_sum"] == pytest.approx(346373.0, abs=0.05)
    assert int(w21["harvest_kg_rows"]) == 3098
    assert w21["harvest_kg_total"] == pytest.approx(7062290.50, abs=0.05)
    assert int(w21["rung_rows_survey_kg"]) == 306
    assert int(w21["rung_rows_metric"]) == 2792
    assert w21["survey_kg_mass_share"] == pytest.approx(346373.0 / 7062290.50, abs=1e-4)
    assert int(w21["yield_kg_rows"]) == 2814


@pytest.mark.requires_s3
def test_ethiopia_per_wave_summary_bare_and_shipped(held_tables, eth_shipped_factors):
    _, cp, pf = held_tables["Ethiopia"]
    bare = audit.wave_harvest_kg_summary(cp, pf)
    shipped = audit.wave_harvest_kg_summary(cp, pf, shipped_factors=eth_shipped_factors)

    # No Ethiopia wave consumes Quantity_kg_estimate on the survey_kg rung.
    assert (bare["rung_rows_survey_kg"] == 0).all()
    assert (shipped["rung_rows_survey_kg"] == 0).all()

    expected_bare = {
        "2011-12": (13033, 7084, 0, 7084, 997101.34, 5305),
        "2013-14": (28692, 26147, 26136, 14213, 3275676.00, 11699),
        "2015-16": (28164, 25924, 25747, 7782, 2137217.41, 6981),
        "2018-19": (15345, 14102, 14016, 5480, 1445215.41, 4970),
        "2021-22": (13116, 11622, 11578, 5298, 1288649.69, 4711),
    }
    for wave, (cp_n, q_pos, est_pos, hk_n, hk_tot, yk_n) in expected_bare.items():
        r = bare.loc[wave]
        assert int(r["cp_rows"]) == cp_n
        assert int(r["qty_pos_rows"]) == q_pos
        assert int(r["kg_col_pos_rows"]) == est_pos
        assert int(r["harvest_kg_rows"]) == hk_n
        assert r["harvest_kg_total"] == pytest.approx(hk_tot, abs=0.1)
        assert int(r["yield_kg_rows"]) == yk_n

    # Official Crop_CF shipped_factors resolves W2-W5 without touching Quantity_kg_estimate.
    assert int(shipped.loc["2013-14", "harvest_kg_rows"]) == 19362
    assert int(shipped.loc["2015-16", "harvest_kg_rows"]) == 23191
    assert int(shipped.loc["2018-19", "harvest_kg_rows"]) == 12180
    assert int(shipped.loc["2021-22", "harvest_kg_rows"]) == 10139


@pytest.mark.requires_s3
def test_instrument_agreement_and_container_consistency(held_tables):
    ner_diag = audit.instrument_agreement_summary(
        held_tables["Niger"][1],
        kg_column="Quantity_kg",
        waves=["2011-12", "2014-15", "2021-22"],
        split_farm_level_waves=["2011-12"],
    )
    n11 = ner_diag["kg_unit"].loc["2011-12"]
    assert (int(n11["kg_unit_rows"]), int(n11["exact_eq_1"]), int(n11["gt_2x_apart"])) == (1396, 1391, 2)
    assert n11["net_delta_kg"] == pytest.approx(216.0)
    n21 = ner_diag["kg_unit"].loc["2021-22"]
    assert (int(n21["kg_unit_rows"]), int(n21["exact_eq_1"]), int(n21["gt_2x_apart"])) == (148, 139, 6)
    assert n21["net_delta_kg"] == pytest.approx(358.0)
    # Niger 2021-22 Tiya is standardized at 2.5 kg on 65.4% of rows (iqr/med=0.04)
    n21_u = ner_diag["per_unit"].query("slice == '2021-22'").set_index("u")
    assert n21_u.loc["Tiya", "mode_kg_per_unit"] == pytest.approx(2.5)
    assert n21_u.loc["Tiya", "mode_share"] == pytest.approx(2881 / 4402, abs=1e-3)

    mli_diag = audit.instrument_agreement_summary(
        held_tables["Mali"][1], kg_column="Quantity_kg", waves=["2021-22"]
    )
    m21 = mli_diag["kg_unit"].loc["2021-22"]
    assert (int(m21["kg_unit_rows"]), int(m21["exact_eq_1"]), int(m21["gt_2x_apart"])) == (129, 129, 0)
    assert m21["net_delta_kg"] == pytest.approx(0.0)
    m21_sz = mli_diag["sized_units"].set_index("u")
    assert int(m21_sz.loc["Sac (100 Kg)", "rows"]) == 81
    assert int(m21_sz.loc["Sac (100 Kg)", "gt_2x_apart"]) == 40
    assert int(m21_sz.loc["Sac (100 Kg)", "off_0p1_to_10x"]) == 26

    eth_diag = audit.instrument_agreement_summary(
        held_tables["Ethiopia"][1],
        kg_column="Quantity_kg_estimate",
        waves=["2013-14", "2015-16", "2018-19", "2021-22"],
    )
    e13 = eth_diag["kg_unit"].loc["2013-14"]
    assert (int(e13["kg_unit_rows"]), int(e13["exact_eq_1"]), int(e13["gt_2x_apart"])) == (9147, 8773, 272)
    e18 = eth_diag["kg_unit"].loc["2018-19"]
    assert (int(e18["kg_unit_rows"]), int(e18["exact_eq_1"]), int(e18["gt_2x_apart"])) == (2580, 2555, 18)
    # GH #2254: W2 Quintal has 5,064 pairs and 272 > 2x apart (Kurbet kept distinct)
    e13_q = eth_diag["sized_units"].query("slice == '2013-14' and u == 'Quintal'").iloc[0]
    assert (int(e13_q["rows"]), int(e13_q["gt_2x_apart"])) == (5064, 272)


@pytest.mark.requires_s3
def test_counterfactual_niger_2011_2021_and_2014_sensitivity(held_tables):
    _, cp, pf = held_tables["Niger"]
    res = audit.counterfactual_move_to_estimate(cp, ["2011-12", "2021-22"], plot_features=pf)

    w11 = res["per_wave"].loc["2011-12"]
    assert int(w11["survey_kg_rows_removed"]) == 9258
    assert int(w11["fell_to_metric_rows"]) == 2184
    assert int(w11["fell_to_none_rows"]) == 7074
    assert int(w11["harvest_kg_rows_before"]) == 9260
    assert int(w11["harvest_kg_rows_after"]) == 2202
    assert w11["harvest_kg_total_before"] == pytest.approx(2168146.06, abs=0.05)
    assert w11["harvest_kg_total_after"] == pytest.approx(1285568.50, abs=0.05)
    assert int(w11["yield_kg_rows_before"]) == 5070
    assert int(w11["yield_kg_rows_after"]) == 1409

    w21 = res["per_wave"].loc["2021-22"]
    assert int(w21["survey_kg_rows_removed"]) == 11941
    assert int(w21["fell_to_metric_rows"]) == 2144
    assert int(w21["fell_to_none_rows"]) == 9797
    assert int(w21["harvest_kg_rows_before"]) == 10889
    assert int(w21["harvest_kg_rows_after"]) == 2046
    assert w21["harvest_kg_total_before"] == pytest.approx(2953597.86, abs=0.05)
    assert w21["harvest_kg_total_after"] == pytest.approx(814859.00, abs=0.05)
    assert int(w21["yield_kg_rows_before"]) == 5546
    assert int(w21["yield_kg_rows_after"]) == 1402

    # Check exact u == 'Kg' mass delta when falling back to metric
    trans = res["transitions"].set_index(["wave", "after_source", "u"])
    assert trans.loc[("2011-12", "metric", "Kg"), "mass_delta"] == pytest.approx(-216.0)
    assert trans.loc[("2021-22", "metric", "Kg"), "mass_delta"] == pytest.approx(-358.0)

    # Sensitivity: Niger 2014-15 (same ECVMA AS02EQ07C question)
    s14 = audit.counterfactual_move_to_estimate(cp, ["2014-15"], plot_features=pf)["per_wave"].loc["2014-15"]
    assert int(s14["harvest_kg_rows_before"]) == 8339
    assert int(s14["harvest_kg_rows_after"]) == 1093
    assert int(s14["yield_kg_rows_before"]) == 4062
    assert int(s14["yield_kg_rows_after"]) == 903


@pytest.mark.requires_s3
def test_counterfactual_mali_2021(held_tables):
    _, cp, pf = held_tables["Mali"]
    res = audit.counterfactual_move_to_estimate(cp, ["2021-22"], plot_features=pf)
    w = res["per_wave"].loc["2021-22"]
    assert int(w["survey_kg_rows_removed"]) == 306
    assert int(w["fell_to_metric_rows"]) == 236
    assert int(w["fell_to_none_rows"]) == 70
    assert int(w["harvest_kg_rows_before"]) == 3098
    assert int(w["harvest_kg_rows_after"]) == 3028
    assert w["harvest_kg_total_before"] == pytest.approx(7062290.50, abs=0.05)
    assert w["harvest_kg_total_after"] == pytest.approx(6977513.50, abs=0.05)
    assert w["harvest_kg_total_delta"] == pytest.approx(-84777.00, abs=0.05)
    assert int(w["yield_kg_rows_before"]) == 2814
    assert int(w["yield_kg_rows_after"]) == 2753

    trans = res["transitions"].set_index(["wave", "after_source", "u"])
    assert trans.loc[("2021-22", "metric", "Kg"), "mass_delta"] == pytest.approx(0.0)
    assert trans.loc[("2021-22", "metric", "Sac (100 Kg)"), "mass_delta"] == pytest.approx(-32023.0)


@pytest.mark.requires_s3
def test_ethiopia_reverse_counterfactual(held_tables):
    _, cp, pf = held_tables["Ethiopia"]
    rev = audit.counterfactual_promote_estimate_to_survey_kg(cp, plot_features=pf)
    # Promoting Quantity_kg_estimate in Ethiopia W4 blows up bare harvest_kg from 1.45M -> 24.87M kg
    w18 = rev.loc["2018-19"]
    assert int(w18["harvest_kg_rows_before"]) == 5480
    assert int(w18["harvest_kg_rows_after"]) == 14009
    assert w18["harvest_kg_total_before"] == pytest.approx(1445215.41, abs=0.1)
    assert w18["harvest_kg_total_after"] == pytest.approx(24867789.03, abs=0.1)
