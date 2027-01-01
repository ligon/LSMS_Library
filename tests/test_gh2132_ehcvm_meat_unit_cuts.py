"""Audit tests for GH #2132: EHCVM bone-in (103/104) vs boneless (140/141) meat units.

Two tiers:
* Offline synthetic + static config + build-closure isolation tests (no S3 / L1 data).
* Held-data L1 tests (``@pytest.mark.requires_s3``) pinning the ``58 / 13 / 7``
  cut-switch table across Burkina_Faso, Mali, and Niger (2018-19 & 2021-22),
  Burkina Faso 2018-19's asymmetric ``Avec os en tas`` serving, and empirical
  bone-in vs boneless price/weight gaps.
"""
from __future__ import annotations

import ast
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry, ehcvm, food_audit
from lsms_library import _ehcvm_meat_unit_cut_audit as audit
from lsms_library.country import Country
from lsms_library.metrology._fit_food import _native_units
from lsms_library.paths import countries_root

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


def _synthetic_s7b_row(
    menage: int,
    product: int,
    *,
    cons: tuple[int, int],
    last: tuple[int, int],
    qty: float = 2.0,
    produced: float = 0.0,
    gift: float = 0.0,
    recency: int = 1,
    count: float = 1.0,
    bill: float = 500.0,
    grappe: int = 1,
    vague: float = 1.0,
) -> dict[str, object]:
    return {
        "vague": vague,
        "grappe": grappe,
        "menage": menage,
        "s07bq01": product,
        "s07bq03a": qty,
        "s07bq03b": cons[0],
        "s07bq03c": cons[1],
        "s07bq04": produced,
        "s07bq05": gift,
        "s07bq06": recency,
        "s07bq07a": count,
        "s07bq07b": last[0],
        "s07bq07c": last[1],
        "s07bq08": bill,
    }


_SYNTH_UNIT_LABELS = {
    100: "Kg",
    103: "Avec os au Kg",
    104: "Avec os en tas",
    140: "Sans os au Kg",
    141: "Sans os au tas",
    143: "Tas",
}
_SYNTH_SIZE_LABELS = {0: "Taille unique", 1: "Petit", 2: "Moyen", 3: "Grand"}


def _synthetic_labels(frame: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "s07bq03b": frame["s07bq03b"].map(_SYNTH_UNIT_LABELS),
            "s07bq03c": frame["s07bq03c"].map(_SYNTH_SIZE_LABELS),
            "s07bq07b": frame["s07bq07b"].map(_SYNTH_UNIT_LABELS),
            "s07bq07c": frame["s07bq07c"].map(_SYNTH_SIZE_LABELS),
        },
        index=frame.index,
    )


def _synthetic_food_acquired(*, folded: bool) -> pd.DataFrame:
    """Synthetic meat ``food_acquired`` frame comparing folded ``Tas`` vs distinct cuts.

    Ten bone-in heap purchases at 300 FCFA (0.15 kg each -> 2,000 FCFA/kg),
    ten boneless heap purchases at 500 FCFA (0.15 kg each -> 3,333 FCFA/kg),
    plus 10 kg-anchored purchases at 2,000 FCFA/kg, one unvalued boneless heap
    purchase (representing a ``cut_switch`` / unmatched last purchase), and one
    boneless heap gift.
    """
    u_bone = "Tas (Moyen)" if folded else "Avec os au tas (Moyen)"
    u_boneless = "Tas (Moyen)" if folded else "Sans os au tas (Moyen)"
    rows = []
    # Anchor Kg purchases (for food_kg_factors item_unit baseline)
    for idx in range(1, 11):
        rows.append(("2021-22", "v1", f"syn_kg_{idx}", "Viande de bœuf", "Kg", "purchased", 1.0, 2000.0))
    # 12 bone-in heap purchases at 300 FCFA/heap (majority of pooled Tas donors)
    for idx in range(1, 13):
        rows.append(("2021-22", "v1", f"syn_bi_{idx}", "Viande de bœuf", u_bone, "purchased", 2.0, 600.0))
    # 5 boneless heap purchases at 500 FCFA/heap (minority of pooled Tas donors)
    for idx in range(1, 6):
        rows.append(("2021-22", "v1", f"syn_bl_{idx}", "Viande de bœuf", u_boneless, "purchased", 2.0, 1000.0))
    # 1 unvalued boneless heap purchase (cut_switch -> #876 Expenditure is NA)
    rows.append(("2021-22", "v1", "syn_gap_1", "Viande de bœuf", u_boneless, "purchased", 2.0, np.nan))
    # 1 boneless heap gift (inkind -> Expenditure is NA)
    rows.append(("2021-22", "v1", "syn_gift_1", "Viande de bœuf", u_boneless, "inkind", 2.0, np.nan))

    df = pd.DataFrame(rows, columns=["t", "v", "i", "j", "u", "s", "Quantity", "Expenditure"])
    return df.set_index(["t", "v", "i", "j", "u", "s"])


# ---------------------------------------------------------------------------
# 1. Offline synthetic unit tests: #876 native non-collision & cut switches
# ---------------------------------------------------------------------------

class TestNativeUnitMatchAndCutSwitch:
    def test_unit_match_never_equates_opposing_cuts_even_under_mali_or_niger_spellings(self):
        size = ["Taille unique"] * 4
        bone_in = ["       Avec os en tas", "Avec os au tas", "104. Avec os au tas", "Avec os au Kg"]
        boneless = ["       Sans os au tas", "Sans os au tas", "141. Sans os au tas", "Sans os au Kg"]
        assert not ehcvm.unit_match(bone_in, size, boneless, size).any()
        assert not ehcvm.unit_match(boneless, size, bone_in, size).any()
        out = ehcvm.derive_ehcvm_purchase_value(
            [2.0] * 4, bone_in, size, [1.0] * 4, boneless, size, [500.0] * 4
        )
        assert np.isnan(out).all()

    def test_detect_cut_switches_and_physical_check_gating(self):
        frame = pd.DataFrame([
            # 0: beef both_heaps (141(2) vs 104(2)), ordered NSU -> passes physical check
            _synthetic_s7b_row(1, 27, cons=(141, 2), last=(104, 2), bill=500.0),
            # 1: mutton both_heaps (141(2) vs 104(2)), 104 inverted -> fails physical check
            _synthetic_s7b_row(2, 29, cons=(141, 2), last=(104, 2), bill=500.0),
            # 2: beef both_kg (103(0) vs 140(0)) -> cut_switch, not both_heaps
            _synthetic_s7b_row(3, 27, cons=(103, 0), last=(140, 0), bill=3000.0),
            # 3: beef heap_vs_kg (103(0) vs 141(2)) -> cut_switch, not both_heaps
            _synthetic_s7b_row(4, 27, cons=(103, 0), last=(141, 2), bill=500.0),
            # 4: zero purchased remainder (all produced) -> paid switch, excluded from with_remainder
            _synthetic_s7b_row(5, 27, cons=(141, 1), last=(104, 1), qty=2.0, produced=2.0, bill=500.0),
            # 5: excluded by #1707-style mask (missing vague)
            _synthetic_s7b_row(6, 27, cons=(141, 1), last=(104, 1), vague=np.nan, bill=500.0),
            # 6: matching bone-in heap (not a cut_switch, valued by #876)
            _synthetic_s7b_row(7, 27, cons=(104, 2), last=(104, 2), bill=400.0),
        ])
        nsu_table = pd.DataFrame([
            # Product 27 (beef): ordered sizes on both 104 and 141
            (27, 104, 1, 130.0), (27, 104, 2, 210.0), (27, 104, 3, 300.0),
            (27, 141, 1, 140.0), (27, 141, 2, 220.0), (27, 141, 3, 320.0),
            (27, 103, 0, 1000.0), (27, 140, 0, 1000.0),
            # Product 29 (mutton): inverted sizes on 104 (Petit 231g > Moyen 212g)
            (29, 104, 1, 231.0), (29, 104, 2, 212.0), (29, 104, 3, 336.0),
            (29, 141, 1, 200.0), (29, 141, 2, 233.0), (29, 141, 3, 522.0),
        ], columns=["p", "u", "z", "w"])
        nsu_weights = ehcvm.nsu_unit_weights(nsu_table, product="p", unit="u", size="z", weight="w")
        nsu_spread = food_audit.unit_weight_spread(nsu_table, product="p", unit="u", size="z", weight="w")

        res = audit.detect_cut_switches(
            frame,
            _synthetic_labels(frame),
            exclude_mask=frame["vague"].isna(),
            nsu_weights=nsu_weights,
            nsu_spread=nsu_spread,
            product_walk={27: [27], 29: [29]},
        )
        assert res.summary == {
            "paid_cut_switches": 5,
            "with_remainder": 4,
            "both_heaps": 2,
            "both_kg": 1,
            "heap_vs_kg": 1,
            "both_heaps_physical_ok": 1,
            "both_heaps_physical_unknown": 0,
            "valued_876": 0,
        }
        assert bool(res.rows.loc[0, "physical_check_passed"]) is True
        assert bool(res.rows.loc[1, "physical_check_passed"]) is False
        assert bool(res.rows.loc[6, "valued_876"]) is True

    def test_physical_check_reads_flags_through_the_walk_and_reports_unknown(self):
        """Weights are keyed on the wave's code, flags on the table's: never by number."""
        frame = pd.DataFrame([
            _synthetic_s7b_row(1, 23, cons=(141, 2), last=(104, 2)),
            _synthetic_s7b_row(2, 29, cons=(141, 2), last=(104, 2)),
        ])
        # Table product 27 is the wave's 23.  Table product 23 is something else, and its
        # sizes are out of order.  Table product 29 is not what the wave calls 29.
        table = pd.DataFrame(
            [(q, u, z, w) for q in (27, 29) for u in (104, 141) for z, w in ((1, 130.0), (2, 210.0))]
            + [(23, u, z, w) for u in (104, 141) for z, w in ((1, 300.0), (2, 100.0))],
            columns=["p", "u", "z", "w"],
        )
        cols = dict(product="p", unit="u", size="z", weight="w")
        spread = food_audit.unit_weight_spread(table, **cols)
        weights = pd.concat([
            ehcvm.nsu_unit_weights(table[table["p"] == 27].assign(p=code), **cols) for code in (23, 29)
        ])

        def check(spread=spread, walk={23: [27]}, weights=weights):
            res = audit.detect_cut_switches(
                frame, _synthetic_labels(frame), nsu_weights=weights, nsu_spread=spread, product_walk=walk
            )
            return res.rows["physical_check_passed"].tolist(), res.summary

        rows, summary = check()
        assert rows[0] is True and rows[1] is pd.NA
        assert (summary["both_heaps_physical_ok"], summary["both_heaps_physical_unknown"]) == (1, 1)
        # Reading the flags by the wave's own number would have failed the first line.
        assert check(walk={23: [23], 29: [29]})[0] == [False, True]
        # No walk, no flags, or a cell the flags do not cover: unknown, not a pass.
        for kwargs in ({"walk": None}, {"spread": None}, {"spread": spread.drop((27, 104, 2))},
                       {"weights": weights.drop((23, 141, 2))}):
            assert check(**kwargs)[0][0] is pd.NA, kwargs
        # One bad side settles it, whatever the other side lacks.
        flagged = spread.assign(several_scales=[k == (27, 104, 2) for k in spread.index])
        assert check(spread=flagged.drop((27, 141, 2)))[0][0] is False

    def test_unit_codes_and_exclusion_columns_are_not_guessed(self):
        assert audit.classify_meat_unit_cut(103) == "bone_in"
        assert audit.classify_meat_unit_cut("141.0") == "boneless"
        for bad in (103.5, float("inf"), pd.NA, None, "x", 143):
            assert audit.classify_meat_unit_cut(bad) is None
        rows = pd.DataFrame({"s07bq08": [9999, 500], "vague": [np.nan, 1], "component": ["Panel", "Panel"]})
        assert audit._exclusion_mask_for("Mali", "2018-19", rows).tolist() == [True, False]
        assert audit._exclusion_mask_for("Burkina_Faso", "2021-22", rows).tolist() == [True, False]
        with pytest.raises(KeyError):
            audit._exclusion_mask_for("Mali", "2018-19", rows.drop(columns="vague"))
        with pytest.raises(KeyError):
            audit._exclusion_mask_for("Burkina_Faso", "2021-22", rows.drop(columns="component"))

    def test_rows_without_a_stratum_are_not_paired(self):
        paid = pd.DataFrame(
            [("Beef", 103, 0, pd.NA, 2000.0, 1.0), ("Beef", 140, 0, pd.NA, 2600.0, 1.0)],
            columns=["product", "unit", "size", "stratum", "unit_value", "nsu_kg"],
        )
        gap = audit.measure_cut_price_and_weight_gap(paid)
        assert gap.paired_kg["cells"] == 0 and gap.by_kg["n"].sum() == 2

    def test_measure_cut_price_and_weight_gap_synthetic(self):
        paid = pd.DataFrame([
            # Stratum S1: beef 103 = 2000 FCFA/kg, 140 = 2600 FCFA/kg (+600, 1.3x)
            ("Beef", 103, 0, "S1", 2000.0, 1.0),
            ("Beef", 140, 0, "S1", 2600.0, 1.0),
            # Stratum S1: beef heaps 104(2) = 500 FCFA / 0.35 kg (1428.6 FCFA/kg),
            # 141(2) = 500 FCFA / 0.25 kg (2000 FCFA/kg) -> same FCFA/heap, 1.4x FCFA/kg
            ("Beef", 104, 2, "S1", 500.0, 0.35),
            ("Beef", 141, 2, "S1", 500.0, 0.25),
        ], columns=["product", "unit", "size", "stratum", "unit_value", "nsu_kg"])
        gap = audit.measure_cut_price_and_weight_gap(paid)
        assert gap.paired_kg["cells"] == 1
        assert gap.paired_kg["median_diff_fcfa_kg"] == pytest.approx(600.0)
        assert gap.paired_kg["median_ratio"] == pytest.approx(1.3)
        assert gap.paired_heap["cells"] == 1
        assert gap.paired_heap["median_diff_fcfa_heap"] == pytest.approx(0.0)
        assert gap.paired_heap["median_ratio_heap"] == pytest.approx(1.0)
        assert gap.paired_heap["median_ratio_kg"] == pytest.approx(1.4)


# ---------------------------------------------------------------------------
# 2. Offline synthetic tests: downstream Tas-fold pooling consequences
# ---------------------------------------------------------------------------

class TestPostFoldTasPoolingAndMetrology:
    def test_tas_fold_pools_unitvalue_median_imputation_kg_factors_and_metrology_keys(self):
        fa_folded = _synthetic_food_acquired(folded=True)
        fa_split = _synthetic_food_acquired(folded=False)

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            pooled = audit.assess_tas_fold_pooling(fa_folded, threshold=5)
            separated = audit.assess_tas_fold_pooling(fa_split, threshold=5)

        # 1. food_prices(units='unitvalue') pools 12 bone-in (300) + 5 boneless (500) -> 300!
        uv_p = pooled.unitvalue_cells.set_index("u")
        assert uv_p.loc["Tas (Moyen)", "n"] == 17
        assert uv_p.loc["Tas (Moyen)", "median_price"] == pytest.approx(300.0)

        uv_s = separated.unitvalue_cells.set_index("u")
        assert uv_s.loc["Avec os au tas (Moyen)", "median_price"] == pytest.approx(300.0)
        assert uv_s.loc["Sans os au tas (Moyen)", "median_price"] == pytest.approx(500.0)

        # 2. in this frame, folding values the boneless rows at 300 and not 500
        pg_p = pooled.purchase_gap_imputed.set_index("u")
        pg_s = separated.purchase_gap_imputed.set_index("u")
        assert pg_p.loc["Tas (Moyen)", "median_valuation_price"] == pytest.approx(300.0)
        assert pg_s.loc["Sans os au tas (Moyen)", "median_valuation_price"] == pytest.approx(500.0)

        mp_p = pooled.nonpurchase_imputed.set_index("u")
        mp_s = separated.nonpurchase_imputed.set_index("u")
        assert mp_p.loc["Tas (Moyen)", "median_valuation_price"] == pytest.approx(300.0)
        assert mp_s.loc["Sans os au tas (Moyen)", "median_valuation_price"] == pytest.approx(500.0)

        # 3. food_kg_factors (when Quantity_kg is absent) estimates ONE pooled kg factor (0.15)
        # under Tas (Moyen) vs distinct implied factors (0.15 vs 0.25) when separated!
        kg_p = pooled.kg_factor_sources.set_index(["u", "KgFactorSource"])
        kg_s = separated.kg_factor_sources.set_index(["u", "KgFactorSource"])
        assert kg_p.loc[("Tas (Moyen)", "item_unit"), "median_kg"] == pytest.approx(0.15)
        assert kg_s.loc[("Avec os au tas (Moyen)", "item_unit"), "median_kg"] == pytest.approx(0.15)
        assert kg_s.loc[("Sans os au tas (Moyen)", "item_unit"), "median_kg"] == pytest.approx(0.25)

        # 4. Metrology's _native_units keys on served `u`, collapsing cuts when folded!
        m_folded = set(_native_units(fa_folded).dropna().unique())
        m_split = set(_native_units(fa_split).dropna().unique())
        assert "Tas (Moyen)" in m_folded and len(m_folded) == 2
        assert {"Avec os au tas (Moyen)", "Sans os au tas (Moyen)"} <= m_split
        assert len(m_split) == 3


# ---------------------------------------------------------------------------
# 3. Static config audit across all 8 EHCVM countries & ehcvm_units.org
# ---------------------------------------------------------------------------

class TestStaticEhcvmUnitMappingConfig:
    def test_ehcvm_units_org_defines_meat_cut_codes_as_kg_and_heap_not_morceau(self):
        path = countries_root().parent / "categorical_mapping" / "ehcvm_units.org"
        text = path.read_text(encoding="utf-8")
        expected = {
            "100": "Kg",
            "103": "Avec os au Kg",
            "104": "Avec os en tas",
            "126": "Morceau",
            "140": "Sans os au Kg",
            "141": "Sans os au tas",
            "143": "Tas",
        }
        found = {}
        for line in text.splitlines():
            m = re.match(r"^\|\s*(\d+)\s*\|\s*(.+?)\s*\|$", line.strip())
            if m and m.group(1) in expected:
                found[m.group(1)] = m.group(2)
        assert found == expected

    def test_all_eight_ehcvm_countries_u_table_folding_policies(self):
        summary = audit.audit_all_ehcvm_u_tables().set_index("country")
        assert set(summary.index) == set(ehcvm.EHCVM_COUNTRIES)

        # Mali folds 103/140 -> Kg and 104 (en tas)/141 -> Tas (native spelling is 'en tas')
        assert bool(summary.loc["Mali", "folds_kg_cuts"]) is True
        assert summary.loc["Mali", "served_104_en"] == "Tas"
        assert summary.loc["Mali", "served_141"] == "Tas"
        assert summary.loc["Mali", "served_103"] == "Kg"
        assert summary.loc["Mali", "served_140"] == "Kg"

        # Burkina_Faso folds 103/140 -> Kg and 104 (au tas)/141 -> Tas,
        # but leaves ehcvm_units.org's 'Avec os en tas' UN-FOLDED (2018-19 asymmetry!)
        assert bool(summary.loc["Burkina_Faso", "folds_kg_cuts"]) is True
        assert summary.loc["Burkina_Faso", "served_104_au"] == "Tas"
        assert summary.loc["Burkina_Faso", "served_104_en"] == "Avec os en tas"
        assert summary.loc["Burkina_Faso", "served_141"] == "Tas"
        assert bool(summary.loc["Burkina_Faso", "asymmetric_104_en_vs_au"]) is True

        # The six other tables fold none of these spellings (Guinea-Bissau's files are in
        # Portuguese, so for it this shows only that French labels pass through)
        for country in ("Benin", "CotedIvoire", "Guinea-Bissau", "Niger", "Senegal", "Togo"):
            assert bool(summary.loc[country, "folds_kg_cuts"]) is False, country
            assert bool(summary.loc[country, "folds_heap_cuts_all"]) is False, country
            assert summary.loc[country, "heap_policy"] == "preserves_distinct_cuts", country


# ---------------------------------------------------------------------------
# 4. Build-closure isolation
# ---------------------------------------------------------------------------

class TestBuildClosureIsolation:
    def test_audit_module_is_not_imported_by_any_library_or_country_module(self):
        pkg_root = Path(audit.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        importers = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.resolve() == audit_path:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_ehcvm_meat_unit_cut_audit" in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    names = [a.name for a in node.names]
                    if "_ehcvm_meat_unit_cut_audit" in mod or "_ehcvm_meat_unit_cut_audit" in names:
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected build/package imports: {importers}"

    def test_no_build_transform_registered_from_audit_module(self):
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        offenders = [
            name
            for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items()
            if getattr(fn, "__module__", "") == audit.__name__
        ]
        assert offenders == []

    @pytest.mark.parametrize("country", audit.AUDIT_COUNTRIES)
    def test_cache_hashes_are_deterministic_64_hex_without_hardcoded_pins(self, country):
        co = Country(country)
        th1 = co._table_cache_hash("food_acquired", list(co.waves))
        th2 = co._table_cache_hash("food_acquired", list(co.waves))
        assert _HEX64.fullmatch(th1), th1
        assert th1 == th2
        for wave in audit.AUDIT_WAVES:
            wh1 = co[wave]._input_hash("food_acquired")
            wh2 = co[wave]._input_hash("food_acquired")
            assert _HEX64.fullmatch(wh1), wh1
            assert wh1 == wh2


# ---------------------------------------------------------------------------
# 5. Held-data L1 tests (node-local L1 cache)
# ---------------------------------------------------------------------------

EXPECTED_2132_TABLE = {
    ("Burkina_Faso", "2018-19"): dict(excluded_rows=0, with_remainder=0, both_heaps=0, both_heaps_physical_ok=0),
    ("Burkina_Faso", "2021-22"): dict(excluded_rows=2, with_remainder=2, both_heaps=0, both_heaps_physical_ok=0),
    ("Mali", "2018-19"): dict(excluded_rows=3357, with_remainder=33, both_heaps=11, both_heaps_physical_ok=5),
    ("Mali", "2021-22"): dict(excluded_rows=0, with_remainder=21, both_heaps=1, both_heaps_physical_ok=1),
    ("Niger", "2018-19"): dict(excluded_rows=0, with_remainder=0, both_heaps=0, both_heaps_physical_ok=0),
    ("Niger", "2021-22"): dict(excluded_rows=0, with_remainder=2, both_heaps=1, both_heaps_physical_ok=1),
}


@pytest.fixture(scope="module")
def held_audit_results():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return audit.run_meat_cut_audit()


@pytest.mark.requires_s3
# nightly: census counts from an audit module off the build path (TestBuildClosureIsolation). Per
# pull request: the detection rules in TestNativeUnitMatchAndCutSwitch, and the served u in
# test_held_served_food_acquired_u_folding_asymmetry_and_niger_preservation below. No pull-request
# test recounts the census.
@pytest.mark.nightly
def test_held_58_13_7_cut_switch_census(held_audit_results):
    summary_df, _ = held_audit_results
    indexed = summary_df.set_index(["country", "wave"])
    for key, expected in EXPECTED_2132_TABLE.items():
        row = indexed.loc[key]
        assert int(row["excluded_rows"]) == expected["excluded_rows"], key
        assert int(row["with_remainder"]) == expected["with_remainder"], key
        assert int(row["both_heaps"]) == expected["both_heaps"], key
        assert int(row["both_heaps_physical_ok"]) == expected["both_heaps_physical_ok"], key
        assert int(row["valued_876"]) == 0, key
        assert int(row["both_heaps_physical_unknown"]) == 0, key
        assert int(row["paid_meat_rows_no_stratum"]) == 0, key
    assert int(summary_df["with_remainder"].sum()) == 58
    assert int(summary_df["both_heaps"].sum()) == 13
    assert int(summary_df["both_heaps_physical_ok"].sum()) == 7
    assert int(summary_df["valued_876"].sum()) == 0


@pytest.mark.requires_s3
# nightly: as the census above: audit measurements, with
# test_measure_cut_price_and_weight_gap_synthetic per pull request.
@pytest.mark.nightly
def test_held_mali_burkina_niger_bonein_vs_boneless_price_and_weight_gaps(held_audit_results):
    _, gaps = held_audit_results

    # Boneless over bone-in, median ratio within product x Region|Rural (x size) cells:
    # by the kilogram, by the heap, and by the heap's weighed kilograms.
    expected = {  # kg cells, kg ratio, heap cells, FCFA/heap ratio, FCFA/kg ratio
        ("Burkina_Faso", "2018-19"): (7, 1.000, 28, 1.000, 1.235),
        ("Burkina_Faso", "2021-22"): (17, 1.111, 25, 1.000, 1.300),
        ("Mali", "2018-19"): (29, 1.000, 53, 1.000, 1.079),
        ("Mali", "2021-22"): (15, 1.000, 39, 1.125, 1.323),
        ("Niger", "2018-19"): (4, 1.200, 4, 1.083, 0.914),
        ("Niger", "2021-22"): (6, 1.045, 16, 1.225, 0.935),
    }
    for key, want in expected.items():
        kg, heap = gaps[key].paired_kg, gaps[key].paired_heap
        assert (kg["cells"], heap["cells"], heap["kg_cells"]) == (want[0], want[2], want[2]), key
        got = (kg["median_ratio"], heap["median_ratio_heap"], heap["median_ratio_kg"])
        assert got == pytest.approx((want[1], want[3], want[4]), abs=6e-4), key

    # Weights of beef heaps (g), Petit / Moyen / Grand: boneless lighter in Burkina Faso,
    # heavier in Mali, and heavier in Niger except Grand.
    def grams(key, unit):
        beef = gaps[key].by_heap
        beef = beef[beef["product"].str.contains("Viande de b") & beef["unit"].eq(unit) & beef["size"].gt(0)]
        return beef.sort_values("size")["nsu_median_g"].round(1).tolist()

    assert grams(("Burkina_Faso", "2018-19"), 104) == pytest.approx([277.5, 351.0, 537.75], abs=0.06)
    assert grams(("Burkina_Faso", "2018-19"), 141) == pytest.approx([237.0, 270.0, 484.25], abs=0.06)
    assert grams(("Mali", "2021-22"), 104) == pytest.approx([133.6, 210.2, 303.0], abs=0.1)
    assert grams(("Mali", "2021-22"), 141) == pytest.approx([141.4, 219.6, 322.3], abs=0.1)
    assert grams(("Niger", "2018-19"), 104) == pytest.approx([151.2, 388.7, 692.0], abs=0.1)
    assert grams(("Niger", "2018-19"), 141) == pytest.approx([202.4, 519.6, 688.8], abs=0.1)

    # Pooled over strata, boneless beef by the kilogram has the higher median in Mali
    # 2021-22 (2,500 and 3,000), where the paired ratio is 1.
    m21 = gaps[("Mali", "2021-22")]
    beef21 = m21.by_kg[m21.by_kg["product"].str.contains("bœuf|boeuf", case=False)].set_index("unit")
    assert beef21.loc[103, "median_fcfa_kg"] == pytest.approx(2500.0)
    assert beef21.loc[140, "median_fcfa_kg"] == pytest.approx(3000.0)
    n21 = gaps[("Niger", "2021-22")]
    n21_beef = n21.by_kg[n21.by_kg["product"].str.contains(r"Viande de b(?:œ|oe)uf", case=False)].set_index("unit")
    assert float(n21_beef.loc[103, "median_fcfa_kg"]) == pytest.approx(2500.0)
    assert float(n21_beef.loc[140, "median_fcfa_kg"]) == pytest.approx(3000.0)


@pytest.mark.requires_s3
def test_held_product_walk_matches_labels_not_numbers():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        mali = audit._product_walk("Mali", "2018-19")
        burkina = audit._product_walk("Burkina_Faso", "2018-19")
        own = audit._product_walk("Mali", "2021-22")
    assert mali[23] == [27]  # beef is 23 in 2018-19 and 27 in the weight table
    assert 33 not in burkina  # no weighed product under its label, so its flags are unknown
    assert own[27] == [27]


@pytest.mark.requires_s3
def test_held_served_food_acquired_u_folding_asymmetry_and_niger_preservation():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        bf18 = Country("Burkina_Faso").food_acquired(waves=["2018-19"])
        bf21 = Country("Burkina_Faso").food_acquired(waves=["2021-22"])
        ml = Country("Mali").food_acquired(waves=["2018-19", "2021-22"])
        ne = Country("Niger").food_acquired(waves=["2018-19", "2021-22"])

    # Burkina 2018-19 serves code 104 UN-FOLDED as 'Avec os en tas (<Size>)' (756 rows),
    # whereas Burkina 2021-22 folds all 4 meat-cut units (0 rows containing 'os')!
    u_bf18 = pd.Series(bf18.index.get_level_values("u").astype(str))
    os_bf18 = u_bf18[u_bf18.str.contains("os", case=False)].value_counts().to_dict()
    assert os_bf18 == {
        "Avec os en tas (Petit)": 372,
        "Avec os en tas (Moyen)": 320,
        "Avec os en tas (Grand)": 64,
    }
    u_bf21 = pd.Series(bf21.index.get_level_values("u").astype(str))
    assert not u_bf21.str.contains("os", case=False).any()

    # Mali folds all 4 meat-cut units in both waves (0 rows containing 'os')
    u_ml = pd.Series(ml.index.get_level_values("u").astype(str))
    assert not u_ml.str.contains("os", case=False).any()

    # Niger preserves all 4 meat-cut units in both waves
    u_ne = set(ne.index.get_level_values("u").astype(str))
    for expected_u in (
        "Avec os au Kg",
        "Sans os au Kg",
        "Avec os au tas (Petit)",
        "Avec os au tas (Moyen)",
        "Avec os au tas (Grand)",
        "Sans os au tas (Petit)",
        "Sans os au tas (Moyen)",
        "Sans os au tas (Grand)",
    ):
        assert expected_u in u_ne, expected_u
