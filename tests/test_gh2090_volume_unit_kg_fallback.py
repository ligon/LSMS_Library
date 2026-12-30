"""Tests for GH #2090: ``volume_as_mass=False`` price-ratio kg fallback on
explicit-volume unit labels (Uganda 2019-20 oil sachets & cross-country audit).

Offline tests (``-m "not requires_s3"``) use well-supported price data so both
``(j, u)`` (``item_unit``) and pooled ``unit`` fallbacks are active, confirming:
- current ``volume_as_mass=False`` inflates explicit-volume containers above
  2.4 kg/L via small-pack retail markups and cross-item staple-basket ratios;
- Policy Option A declines price-inferred kg on explicit-volume units while
  preserving ``survey_kg``, declared ``metric``, and non-volume units;
- Policy Option B stops pooled ``unit`` fallbacks but still leaves ``item_unit``
  packaging-markup density inflation active;
- ``units='iu'`` preserves exact litres and default ``volume_as_mass=True``
  plus all cache hashes remain completely untouched.

Held-data tests (``@pytest.mark.requires_s3``) pin the exact Uganda 2019-20
oil sachet reproduction (443 rows, 62.89 L vs 165.727 kg) and cross-country
explicit-volume fallback tables on the projected L1 cache.
"""

from __future__ import annotations

import subprocess
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library._food_iu import annotate_food, annotate_reported
from lsms_library._volume_unit_kg_fallback_audit import (
    audit_explicit_volume_units,
    explicit_volume_litres,
    explicit_volume_mask,
    scan_corpus_explicit_volume_units,
    simulate_food_quantities_policy,
    simulate_volume_fallback_policy,
)
from lsms_library.transformations import (
    food_kg_factors,
    food_quantities_from_acquired,
)


def _well_supported_volume_frame() -> pd.DataFrame:
    """Synthetic ``food_acquired`` frame with dense priced ``Kg`` anchors and sachets.

    Structured so BOTH ``item_unit`` and pooled ``unit`` fallbacks are active:
    - 15 households buy Maize (flour) at 2,500 UGX/kg and Beans at 3,500 UGX/kg
      (household median ``pkg`` = 3,000 UGX/kg across staple foods).
    - Cooking Oil (refined) has NO ``Kg`` anchor rows (mirroring Uganda 2019-20)
      and is purchased in 25/50/100 ml sachets at retail prices of 220 / 360 /
      720 UGX per sachet (8,800 / 7,200 / 7,200 UGX/L) -> pooled ``unit`` rung
      infers 2.933 / 2.400 / 2.400 kg/L.
    - Cooking Oil (bottled) HAS 15 ``Kg`` anchor rows at 5,000 UGX/kg AND 15
      ``Sachet (25 ml)`` rows at a 2.5x small-pack retail markup (312.5 UGX =
      12,500 UGX/L) -> ``item_unit`` rung STILL infers 0.0625 kg/sachet = 2.50 kg/L.
    - ``5 Litre Bucket(Chigoba)`` carries a direct ``Quantity_kg`` (3.9 kg/bucket,
      0.78 kg/L -> ``survey_kg``).
    - ``Heap (Small)`` of Maize (flour) (1,250 UGX/heap -> 0.50 kg) and dual
      mass/volume ``Packet(1/2lt / 1/2kg)`` act as non-volume controls.
    """
    rows = []
    for k in range(15):
        hh = f"H{k:02d}"
        # Staple Kg anchors -> household median pkg = 3,000 UGX/kg
        rows.append(("2019-20", hh, "Maize (flour)", "Kg", "purchased", 2.0, 5000.0, np.nan))
        rows.append(("2019-20", hh, "Beans", "Kg", "purchased", 2.0, 7000.0, np.nan))
        # Non-volume local unit (must stay untouched by volume policies)
        rows.append(("2019-20", hh, "Maize (flour)", "Heap (Small)", "purchased", 2.0, 2500.0, np.nan))
        # Dual mass/volume unit (mass token stays active under volume_as_mass=False)
        rows.append(("2019-20", hh, "Sugar", "Packet(1/2lt / 1/2kg)", "purchased", 1.0, 2000.0, np.nan))

        # Cooking Oil (refined): NO Kg rows -> falls to pooled `unit` rung
        rows.append(("2019-20", hh, "Cooking Oil (refined)", "Sachet (25 ml)", "purchased", 4.0, 880.0, np.nan))
        rows.append(("2019-20", hh, "Cooking Oil (refined)", "Sachet (50 ml)", "purchased", 2.0, 720.0, np.nan))
        rows.append(("2019-20", hh, "Cooking Oil (refined)", "Sachet (100 ml)", "purchased", 1.0, 720.0, np.nan))

        # Cooking Oil (bottled): WELL-SUPPORTED Kg rows + 2.5x small-pack sachet markup
        # -> exercises `(j, u)` `item_unit` rung directly
        rows.append(("2019-20", hh, "Cooking Oil (bottled)", "Kg", "purchased", 1.0, 5000.0, np.nan))
        rows.append(("2019-20", hh, "Cooking Oil (bottled)", "Sachet (25 ml)", "purchased", 2.0, 625.0, np.nan))

        # Direct measured/published survey_kg on an explicit-volume container
        rows.append(("2019-20", hh, "Maize (grain)", "5 Litre Bucket(Chigoba)", "purchased", 1.0, 4000.0, 3.9))

    df = pd.DataFrame(
        rows,
        columns=["t", "i", "j", "u", "s", "Quantity", "Expenditure", "Quantity_kg"],
    ).set_index(["t", "i", "j", "u", "s"])
    return df


@pytest.mark.parametrize("label, expected", [
    ("Litre", 1.0),
    ("ml", 0.001),
    ("Millilitre", 0.001),
    ("Sachet (25 ml)", 0.025),
    ("Sachet (50 ml)", 0.050),
    ("Sachet (100 ml)", 0.100),
    ("Bouteille de 1,5 L", 1.5),
    ("Bouteille de 25 cl", 0.25),
    ("5 Litre Bucket(Chigoba)", 5.0),
    ("Tin (Debe) (20 lts)", 20.0),
    ("Kg", None),
    ("500 g packet", None),
    ("Packet(1/2lt / 1/2kg)", None),
    ("Heap (Small)", None),
    ("Value", None),
    ("Unknown", None),
    (None, None),
])
def test_explicit_volume_litres_classification(label, expected):
    got = explicit_volume_litres(label)
    if expected is None:
        assert got is None
    else:
        assert got == pytest.approx(expected)


def test_well_supported_price_data_inflates_sachets_and_compares_policies():
    df = _well_supported_volume_frame()

    # 1. Default volume_as_mass=True remains completely unchanged (1 L = 1 kg)
    kf_default = food_kg_factors(df, volume_as_mass=True)
    for ml in (25, 50, 100):
        sub = kf_default.xs(f"Sachet ({ml} ml)", level="u")
        assert (sub["KgFactorSource"] == "metric").all()
        assert np.allclose(sub["kg_per_unit"], ml / 1000.0)
    # Direct survey_kg beats metric on 5 Litre Bucket(Chigoba)
    bucket_def = kf_default.xs("5 Litre Bucket(Chigoba)", level="u")
    assert (bucket_def["KgFactorSource"] == "survey_kg").all()
    assert np.allclose(bucket_def["kg_per_unit"], 3.9)

    # 2. units='iu' preserves exact litres regardless of sachet prices
    iu = annotate_food(df)
    for ml, count_per_row in [(25, 4.0), (50, 2.0), (100, 1.0)]:
        sub = iu.xs(("Cooking Oil (refined)", f"Sachet ({ml} ml)"), level=("j", "u"))
        assert (sub["iu"] == "L").all()
        assert (sub["iu_source"] == "exact").all()
        assert np.allclose(sub["Quantity_iu_se"], 0.0)
        assert np.allclose(sub["Quantity_iu"], count_per_row * (ml / 1000.0))

    # 3. Baseline volume_as_mass=False: BOTH pooled `unit` and `item_unit` inflate > 2.4 kg/L
    kf_base = simulate_volume_fallback_policy(df, "baseline")
    ref_25 = kf_base.xs(("Cooking Oil (refined)", "Sachet (25 ml)"), level=("j", "u"))
    ref_50 = kf_base.xs(("Cooking Oil (refined)", "Sachet (50 ml)"), level=("j", "u"))
    ref_100 = kf_base.xs(("Cooking Oil (refined)", "Sachet (100 ml)"), level=("j", "u"))
    bot_25 = kf_base.xs(("Cooking Oil (bottled)", "Sachet (25 ml)"), level=("j", "u"))

    assert (ref_25["KgFactorSource"] == "unit").all()
    assert (ref_50["KgFactorSource"] == "unit").all()
    assert (ref_100["KgFactorSource"] == "unit").all()
    assert (bot_25["KgFactorSource"] == "item_unit").all()

    # Household median pkg across the 4 Kg-known rows (1025.64, 2500, 3500, 5000) is 3,000 UGX/kg.
    # For Sachet (25 ml), the pooled `unit` rung also pools across refined (220 UGX) and bottled
    # (312.5 UGX) within each household -> median 266.25 / 3000 = 0.08875 kg/sachet = 3.55 kg/L!
    # For Sachet (50 ml) and (100 ml), 360/3000 = 0.12 (2.40 kg/L) and 720/3000 = 0.24 (2.40 kg/L).
    # For Cooking Oil (bottled) Sachet (25 ml), `item_unit` gives 312.5/5000 = 0.0625 (2.50 kg/L).
    assert np.allclose(ref_25["kg_per_unit"] / 0.025, (266.25 / 3000.0) / 0.025)
    assert (ref_25["kg_per_unit"] / 0.025 > 2.4).all()
    assert np.allclose(ref_50["kg_per_unit"] / 0.050, 2.4)
    assert np.allclose(ref_100["kg_per_unit"] / 0.100, 2.4)
    assert np.allclose(bot_25["kg_per_unit"] / 0.025, 2.5)

    # 4. Policy Option A: declines ALL price-inferred explicit-volume rows (unit & item_unit),
    # preserves survey_kg, dual mass/volume metric, and non-volume units.
    kf_a = simulate_volume_fallback_policy(df, "option_a")
    for item, u_lbl in [
        ("Cooking Oil (refined)", "Sachet (25 ml)"),
        ("Cooking Oil (refined)", "Sachet (50 ml)"),
        ("Cooking Oil (refined)", "Sachet (100 ml)"),
        ("Cooking Oil (bottled)", "Sachet (25 ml)"),
    ]:
        sub = kf_a.xs((item, u_lbl), level=("j", "u"))
        assert (sub["KgFactorSource"] == "none").all()
        assert sub["kg_per_unit"].isna().all()
    assert kf_a.attrs["volume_rows_declined"] == 60
    # Preserved rows: survey_kg bucket, dual mass/volume packet, non-volume Heap
    assert (kf_a.xs("5 Litre Bucket(Chigoba)", level="u")["KgFactorSource"] == "survey_kg").all()
    assert np.allclose(kf_a.xs("5 Litre Bucket(Chigoba)", level="u")["kg_per_unit"], 3.9)
    assert (kf_a.xs("Packet(1/2lt / 1/2kg)", level="u")["KgFactorSource"] == "metric").all()
    assert np.allclose(kf_a.xs("Packet(1/2lt / 1/2kg)", level="u")["kg_per_unit"], 0.5)
    assert (kf_a.xs("Heap (Small)", level="u")["KgFactorSource"] == "item_unit").all()
    assert np.allclose(kf_a.xs("Heap (Small)", level="u")["kg_per_unit"], 0.5)

    # Carry rule in food_quantities under Option A keeps native sachet units
    qty_a = simulate_food_quantities_policy(df, "option_a")
    assert set(qty_a.xs("Cooking Oil (refined)", level="j").index.get_level_values("u")) == {
        "Sachet (25 ml)", "Sachet (50 ml)", "Sachet (100 ml)"
    }
    assert "Sachet (25 ml)" in set(
        qty_a.xs("Cooking Oil (bottled)", level="j").index.get_level_values("u")
    )

    # 5. Policy Option B: blocks pooled `unit` on Cooking Oil (refined), but leaves
    # `item_unit` on Cooking Oil (bottled) inflated at 2.50 kg/L!
    kf_b = simulate_volume_fallback_policy(df, "option_b")
    assert (kf_b.xs(("Cooking Oil (refined)", "Sachet (25 ml)"), level=("j", "u"))["KgFactorSource"] == "none").all()
    bot_b = kf_b.xs(("Cooking Oil (bottled)", "Sachet (25 ml)"), level=("j", "u"))
    assert (bot_b["KgFactorSource"] == "item_unit").all()
    assert np.allclose(bot_b["kg_per_unit"] / 0.025, 2.5)
    assert kf_b.attrs["volume_rows_declined"] == 45

    # 6. Policy Option B+density: applies documented 0.92 kg/L to oil while keeping survey_kg
    densities = {"Cooking Oil (refined)": 0.92, "Cooking Oil (bottled)": 0.92}
    kf_bd = simulate_volume_fallback_policy(df, "option_b_density", item_densities=densities)
    for ml in (25, 50, 100):
        sub = kf_bd.xs(("Cooking Oil (refined)", f"Sachet ({ml} ml)"), level=("j", "u"))
        assert (sub["KgFactorSource"] == "physical_density").all()
        assert np.allclose(sub["kg_per_unit"], (ml / 1000.0) * 0.92)
    assert (kf_bd.xs("5 Litre Bucket(Chigoba)", level="u")["KgFactorSource"] == "survey_kg").all()

    # 7. Audit summary agrees across tables
    audit = audit_explicit_volume_units(df, item_densities=densities)
    s = audit["summary"]
    assert s["explicit_volume_rows"] == 75
    assert s["option_a_declined_rows"] == 60
    assert s["option_b_declined_rows"] == 45
    assert s["implausible_item_unit_rows"] == 15
    assert s["implausible_pooled_unit_rows"] == 45
    assert audit["by_unit"].loc["Sachet (25 ml)", "implausible_density"]
    assert not audit["by_unit"].loc["5 Litre Bucket(Chigoba)", "implausible_density"]


def test_audit_module_not_imported_at_runtime_and_default_unchanged():
    """Verify 0 runtime import coupling -> 0 cache-hash movement."""
    code = (
        "import sys\n"
        "import lsms_library as ll\n"
        "from lsms_library import Country\n"
        "from lsms_library._build_registry import build_transforms_fingerprint\n"
        "assert 'lsms_library._volume_unit_kg_fallback_audit' not in sys.modules\n"
        "fp = build_transforms_fingerprint()\n"
        "assert isinstance(fp, str) and len(fp) == 64\n"
        "c = Country('Uganda', preload_panel_ids=False)\n"
        "h = c._table_cache_hash('food_acquired', c.waves)\n"
        "assert isinstance(h, str) and len(h) == 64\n"
        "assert 'lsms_library._volume_unit_kg_fallback_audit' not in sys.modules\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    # Verify default food_quantities_from_acquired equals explicit volume_as_mass=True
    df = _well_supported_volume_frame()
    q_default = food_quantities_from_acquired(df, units="kgs")
    q_true = food_quantities_from_acquired(df, units="kgs", volume_as_mass=True)
    pd.testing.assert_frame_equal(q_default, q_true)


def test_static_corpus_scan_covers_expected_countries_and_labels():
    corpus = scan_corpus_explicit_volume_units()
    assert len(corpus) >= 80
    gated = corpus[corpus["gated_by_volume_as_mass"]]
    by_country = gated.groupby("country")["label"].apply(set).to_dict()

    assert {"Sachet (25 ml)", "Sachet (50 ml)", "Sachet (100 ml)", "Litre"} <= by_country["Uganda"]
    assert {"Bidon de 1,5 L", "Bidon de 0,5 L", "Litre"} <= by_country["Benin"]
    assert {"Bouteille de 1,5 L", "Bouteille de 25 cl", "Bouteille de 19 L", "Litre"} <= by_country["Senegal"]
    assert {"5 Litre Bucket(Chigoba)", "Litre", "Millilitre"} <= by_country["Malawi"]

    # Named fractions handled by _food_iu but NOT gated by transformations parser
    iu_only = corpus[~corpus["gated_by_volume_as_mass"]]
    assert {"Demi-litre", "Quart de litre"} <= set(
        iu_only.loc[iu_only["country"] == "Senegal", "label"]
    )


# ---------------------------------------------------------------------------
# Held L1 data tests (run against node-local projected L1 cache)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
def test_uganda_2019_20_oil_sachets_reproduction():
    """Pin exact Uganda 2019-20 oil sachet figures reported in GH #1990 / #2090."""
    ug = Country("Uganda", preload_panel_ids=False)
    fa19 = ug["2019-20"].food_acquired()
    audit = audit_explicit_volume_units(
        fa19,
        unit_kg=ug._unit_kg_factors(),
        no_kg=ug._no_kg_factor_cells(),
    )
    bu = audit["by_unit"]

    # Exact sachet row counts, litres, baseline kg, and apparent densities
    expected_sachets = {
        "Sachet (25 ml)": (246, 28.075, 82.17073170731707, 0.07317073170731707 / 0.025),
        "Sachet (50 ml)": (112, 18.340, 44.016, 2.40),
        "Sachet (100 ml)": (85, 16.475, 39.540, 2.40),
    }
    for u_lbl, (rows, litres, kg_f, dens) in expected_sachets.items():
        r = bu.loc[u_lbl]
        assert int(r["rows"]) == rows
        assert r["stated_L"] == pytest.approx(litres, abs=1e-6)
        assert r["iu_L"] == pytest.approx(litres, abs=1e-6)
        assert r["default_kg"] == pytest.approx(litres, abs=1e-6)
        assert r["baseline_kg"] == pytest.approx(kg_f, rel=1e-5)
        assert r["apparent_density"] == pytest.approx(dens, rel=1e-4)
        assert bool(r["implausible_density"]) is True
        assert int(r["rung_unit"]) == rows
        assert int(r["rung_item_unit"]) == 0
        assert r["option_a_kg"] == 0.0
        assert int(r["option_a_declined_rows"]) == rows
        assert r["option_b_kg"] == 0.0
        assert int(r["option_b_declined_rows"]) == rows

    sachet_slice = bu.loc[list(expected_sachets)]
    assert int(sachet_slice["rows"].sum()) == 443
    assert sachet_slice["stated_L"].sum() == pytest.approx(62.89, abs=1e-6)
    assert sachet_slice["iu_L"].sum() == pytest.approx(62.89, abs=1e-6)
    assert sachet_slice["default_kg"].sum() == pytest.approx(62.89, abs=1e-6)
    assert sachet_slice["baseline_kg"].sum() == pytest.approx(165.72673170731707, rel=1e-5)

    # Whole Uganda 2019-20 explicit-volume summary
    s = audit["summary"]
    assert s["explicit_volume_units"] == 29
    assert s["explicit_volume_rows"] == 6485
    assert s["total_stated_L"] == pytest.approx(30774.13125, rel=1e-6)
    assert s["baseline_kg"] == pytest.approx(15145.466183, rel=1e-5)
    assert s["option_a_declined_rows"] == 6485
    assert s["option_b_declined_rows"] == 4383
    assert s["implausible_item_unit_rows"] == 75
    assert s["implausible_pooled_unit_rows"] == 1922


@pytest.mark.requires_s3
def test_held_cross_country_explicit_volume_audit():
    """Pin cross-country explicit-volume behavior on Uganda 2018-19 and Malawi 2019-20."""
    # Uganda 2018-19
    ug = Country("Uganda", preload_panel_ids=False)
    fa18 = ug["2018-19"].food_acquired()
    ug18_audit = audit_explicit_volume_units(
        fa18,
        unit_kg=ug._unit_kg_factors(),
        no_kg=ug._no_kg_factor_cells(),
    )
    us = ug18_audit["summary"]
    assert us["explicit_volume_units"] == 26
    assert us["explicit_volume_rows"] == 6658
    assert us["total_stated_L"] == pytest.approx(30341.685, rel=1e-6)
    assert us["baseline_kg"] == pytest.approx(16635.053225, rel=1e-5)
    assert us["option_a_declined_rows"] == 6658
    assert us["option_b_declined_rows"] == 4112
    assert us["implausible_item_unit_rows"] == 45
    assert ug18_audit["by_unit"].loc["Tot (50 ml)", "apparent_density"] == pytest.approx(3.0, rel=1e-4)

    # Malawi 2019-20: direct survey_kg on 5 Litre Bucket(Chigoba) survives Option A,
    # while price-inferred Litre / Litres / Millilitre (including item_unit outliers) decline.
    mw = Country("Malawi", preload_panel_ids=False)
    mw19 = mw["2019-20"].food_acquired()
    mw_audit = audit_explicit_volume_units(
        mw19,
        unit_kg=mw._unit_kg_factors(),
        no_kg=mw._no_kg_factor_cells(),
    )
    ms = mw_audit["summary"]
    assert ms["explicit_volume_units"] == 9
    assert ms["explicit_volume_rows"] == 20671
    assert ms["baseline_rung_counts"]["survey_kg"] == 3321
    assert ms["option_a_kg"] == pytest.approx(18247.057403, rel=1e-5)
    assert ms["option_a_declined_rows"] == 17325
    assert ms["option_b_declined_rows"] == 8351
    assert ms["implausible_item_unit_rows"] == 245

    mbu = mw_audit["by_unit"]
    assert int(mbu.loc["5 Litre Bucket(Chigoba)", "rung_survey_kg"]) == 3233
    assert int(mbu.loc["5 Litre Bucket(Chigoba)", "option_a_declined_rows"]) == 0
    assert mbu.loc["Litres", "apparent_density"] == pytest.approx(14.510077, rel=1e-4)
    assert mbu.loc["Millilitre", "apparent_density"] == pytest.approx(1.540477, rel=1e-4)

    # Item-unit implausible densities in Malawi prove Option B alone is insufficient
    mbju = mw_audit["by_item_unit"]
    assert mbju.loc[("Cooking Oil", "Millilitre"), "dominant_rung"] == "item_unit"
    assert mbju.loc[("Cooking Oil", "Millilitre"), "apparent_density"] == pytest.approx(1.62, rel=1e-3)
    assert mbju.loc[("Tea", "Litre"), "apparent_density"] == pytest.approx(0.00125, rel=1e-3)
    assert mbju.loc[("Yoghurt", "Millilitre"), "apparent_density"] == pytest.approx(163.0, rel=1e-3)
