"""GH #1729 -- Pre-ruling diagnostic audit tests for Guinea-Bissau ``Tonelada`` & ``Litro``.

Tiers:
- Offline synthetic & static isolation tests (always run, no S3/L1):
  - ``u_kg`` org table reading via ``country._categorical_key_column``;
  - ``input x unit`` cross-tabulation across all three unit columns;
  - ``#1482`` ``Tonelada`` adjudication classifications & zero household IDs;
  - ``Litro`` ``plot_inputs`` characterization and ``nitrogen_kg`` counterfactuals
    (including the ``unit_kg`` vs ``volume_as_mass=False`` bypass);
  - ``food_acquired`` ``Litro`` price-ratio vs 1:1 vs physical-density audit;
  - AST import isolation, ``_BUILD_TRANSFORMS`` closure isolation, and
    deterministic 64-hex cache-hash stability (zero hardcoded hash literals).
- Held-data L1 tests (``@pytest.mark.requires_s3``):
  - Pin exact ``2018-19`` & ``2021-22`` ``plot_inputs`` ``Tonelada``/``Litro``
    breakdowns, purchase unit-value ratios, and ``nitrogen_kg`` counterfactuals;
  - Pin exact ``2018-19`` & ``2021-22`` ``food_acquired`` ``Litro`` conversion
    factors, rung counts, withheld zeros, ``volume_as_mass=False`` no-op, and
    exact mass/price deltas.
"""
from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _guinea_bissau_litro_tonelada_audit as audit
from lsms_library.country import Country
from lsms_library.paths import countries_root

_AUDIT_MOD_NAME = "_guinea_bissau_litro_tonelada_audit"
_HEX_CHARS = frozenset("0123456789abcdef")


def _is_64_hex(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in _HEX_CHARS for c in value)


# ---------------------------------------------------------------------------
# Synthetic builders (zero real household identifiers)
# ---------------------------------------------------------------------------

def _synthetic_s16b_and_s16a() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build synthetic raw numeric/labelled s16b and s16a frames."""
    # Unit codes: 1=Grama, 2=Quilograma, 3=Tonelada, 4=Litro, 5=Carroça, 6=Outras
    unit_map = {1: "Grama", 2: "Quilograma", 3: "Tonelada", 4: "Litro", 5: "Carroça", 6: "Outras"}
    input_map = {
        1: "Adubos orgânicos - estrume animal",
        3: "Adubos inorgânicos - ureia",
        4: "Adubos inorgânicos - fosfatos",
        7: "Produtos fitossanitários - Pesticidas",
        14: "Sementes de arroz",
    }

    records = [
        # 1: kg peer for rice seed (250 XOF/kg)
        dict(grappe=9001, menage=1, s16bq01=14, s16bq02=1, s16bq03a=20.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=20.0, s16bq09b=2, s16bq09c=5000.0),
        # 2: kg peer for phosphate (490 XOF/kg)
        dict(grappe=9001, menage=2, s16bq01=4, s16bq02=1, s16bq03a=10.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=10.0, s16bq09b=2, s16bq09c=4900.0),
        # 3: kg peer for urea (500 XOF/kg)
        dict(grappe=9001, menage=3, s16bq01=3, s16bq02=1, s16bq03a=10.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=10.0, s16bq09b=2, s16bq09c=5000.0),
        # 4: Litro peer for pesticide (6000 XOF/L)
        dict(grappe=9001, menage=4, s16bq01=7, s16bq02=1, s16bq03a=2.0, s16bq03b=4,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=2.0, s16bq09b=4, s16bq09c=12000.0),
        # 5: miscoded_kilogram_purchase_uv (used 25 kg, bought 25 Tonelada @ 200 XOF/u)
        dict(grappe=9002, menage=1, s16bq01=14, s16bq02=1, s16bq03a=25.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=25.0, s16bq09b=3, s16bq09c=5000.0),
        # 6: miscoded_kilogram_use_vs_purchase (used 50 Tonelada phosphate, bought 50 kg @ 340 XOF/u)
        dict(grappe=9002, menage=2, s16bq01=4, s16bq02=1, s16bq03a=50.0, s16bq03b=3,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=50.0, s16bq09b=2, s16bq09c=17000.0),
        # 7: miscoded_litre_use_vs_purchase (used 1.5 Tonelada pesticide, bought 1.5 Litro)
        dict(grappe=9002, menage=3, s16bq01=7, s16bq02=1, s16bq03a=1.5, s16bq03b=3,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=1.5, s16bq09b=4, s16bq09c=5000.0),
        # 8: implausible_seed_tonne (used 4 Tonelada rice seed on 0.1 ha -> 40,000 kg/ha)
        dict(grappe=9002, menage=4, s16bq01=14, s16bq02=1, s16bq03a=4.0, s16bq03b=3,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # 9: plausible_organic_or_ambiguous (1 Tonelada manure on 2 ha -> 500 kg/ha; also gifted)
        dict(grappe=9002, menage=5, s16bq01=1, s16bq02=1, s16bq03a=1.0, s16bq03b=3,
             s16bq05=1, s16bq07a=1.0, s16bq07b=3, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # 10: implausible_organic_rate (45 Tonelada manure on 0.5 ha -> 90,000 kg/ha)
        dict(grappe=9002, menage=6, s16bq01=1, s16bq02=1, s16bq03a=45.0, s16bq03b=3,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # 11: missing_quantity_tonne (NaN qty in Tonelada)
        dict(grappe=9002, menage=7, s16bq01=1, s16bq02=1, s16bq03a=np.nan, s16bq03b=3,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # 12: inorganic Urea in Litro (2 L @ 10,000 XOF/L -> 20x kg median)
        dict(grappe=9002, menage=8, s16bq01=3, s16bq02=1, s16bq03a=2.0, s16bq03b=4,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=2.0, s16bq09b=4, s16bq09c=20000.0),
        # 13: non-applied row (s16bq02=2) -- must be ignored
        dict(grappe=9002, menage=9, s16bq01=3, s16bq02=2, s16bq03a=99.0, s16bq03b=3,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
    ]
    raw_num = pd.DataFrame(records)
    raw_lbl = raw_num.copy()
    raw_lbl["s16bq01"] = raw_num["s16bq01"].map(input_map).astype("string")
    for uc in ("s16bq03b", "s16bq07b", "s16bq09b"):
        raw_lbl[uc] = raw_num[uc].map(unit_map).astype("string")

    s16a_num = pd.DataFrame(
        [
            {"grappe": 9002, "menage": 1, "s16aq09a": 500.0, "s16aq09b": 2, "s16aq45": 2, "s16aq47": np.nan},
            {"grappe": 9002, "menage": 2, "s16aq09a": 11.0, "s16aq09b": 1, "s16aq45": 1, "s16aq47": 50.0},
            {"grappe": 9002, "menage": 3, "s16aq09a": 140.0, "s16aq09b": 2, "s16aq45": 2, "s16aq47": np.nan},
            {"grappe": 9002, "menage": 4, "s16aq09a": 1000.0, "s16aq09b": 2, "s16aq45": 2, "s16aq47": np.nan},
            {"grappe": 9002, "menage": 5, "s16aq09a": 2.0, "s16aq09b": 1, "s16aq45": 2, "s16aq47": np.nan},
            {"grappe": 9002, "menage": 6, "s16aq09a": 0.5, "s16aq09b": 1, "s16aq45": 2, "s16aq47": np.nan},
            {"grappe": 9002, "menage": 7, "s16aq09a": 1.0, "s16aq09b": 1, "s16aq45": 2, "s16aq47": np.nan},
        ]
    )
    return raw_num, raw_lbl, s16a_num


def _synthetic_food_acquired() -> pd.DataFrame:
    """Build synthetic two-wave food_acquired frame with Kg and Litro rows."""
    rows = []
    # Anchor Kg items at 750 FCFA/kg across both waves (enough households for unit-rung inference)
    for w in ("2018-19", "2021-22"):
        for k in range(15):
            hh = f"syn_{w}_{k}"
            rows.append((w, "v1", hh, "Riz", "Kg", "purchased", 2.0, 1500.0))
        # Litro purchases at 1000 FCFA/L -> unit-rung price ratio = 1000 / 750 = 4/3 = 1.3333...
        # (Items never purchased in Kg so they fall to the pooled `unit` rung)
        for k in range(6):
            hh = f"syn_{w}_{k}"
            rows.append((w, "v1", hh, "Huile de soja", "Litro", "purchased", 2.0, 2000.0))
            rows.append((w, "v1", hh, "Eau minérale/ filtrée", "Litro", "purchased", 2.0, 2000.0))
        rows.append((w, "v1", f"syn_{w}_6", "Miel", "Litro", "purchased", 2.0, 2000.0))
    # One withheld NA Litro row in 2021-22 (mirroring KEY_ZERO_WITHHELD)
    rows.append(("2021-22", "v1", "syn_2021-22_99", "Huile de soja", "Litro", "purchased", np.nan, np.nan))

    df = pd.DataFrame(
        rows,
        columns=["t", "v", "i", "j", "u", "s", "Quantity", "Expenditure"],
    ).set_index(["t", "v", "i", "j", "u", "s"])
    df.attrs["country"] = "Guinea-Bissau"
    return df


# ---------------------------------------------------------------------------
# Offline synthetic unit tests
# ---------------------------------------------------------------------------

def test_load_country_u_kg_table_reads_guinea_bissau_u_kg():
    ukg = audit.load_country_u_kg_table()
    assert ukg == {"Quilograma": 1.0, "Grama": 0.001}
    assert "Tonelada" not in ukg
    assert "Litro" not in ukg


def test_tabulate_input_by_units_covers_all_three_unit_columns_non_mutating():
    raw_num, raw_lbl, _ = _synthetic_s16b_and_s16a()
    before = raw_lbl.copy(deep=True)
    applied = raw_num["s16bq02"].eq(1)
    tabs = audit.tabulate_input_by_units(
        raw_lbl,
        input_col="s16bq01",
        unit_cols=audit.RAW_UNIT_COLS,
        applied_mask=applied,
    )
    pd.testing.assert_frame_equal(raw_lbl, before)
    assert set(tabs) == set(audit.RAW_UNIT_COLS)
    assert int(tabs["s16bq03b"].loc["All", "Tonelada"]) == 6
    assert int(tabs["s16bq09b"].loc["All", "Tonelada"]) == 1
    assert int(tabs["s16bq07b"].loc["All", "Tonelada"]) == 1
    assert int(tabs["s16bq03b"].loc["All", "All"]) == 12  # non-applied row excluded


def test_adjudicate_tonelada_rows_synthetic_classifications_and_no_hh_ids():
    raw_num, raw_lbl, s16a_num = _synthetic_s16b_and_s16a()
    res = audit.adjudicate_tonelada_rows(raw_num, raw_lbl, s16a_num, wave="2018-19")
    assert len(res) == 7
    assert "grappe" not in res.columns
    assert "menage" not in res.columns
    assert "i" not in res.columns

    by_rec = res.set_index("record_pos")
    assert by_rec.loc[5, "classification"] == "miscoded_kilogram_purchase_uv"
    assert by_rec.loc[5, "ratio_purchase_uv_to_kg_median"] == pytest.approx(0.8)
    assert by_rec.loc[6, "classification"] == "miscoded_kilogram_use_vs_purchase"
    assert by_rec.loc[6, "implied_xof_per_kg_if_tonne"] == pytest.approx(0.34)
    assert by_rec.loc[6, "implied_xof_per_kg_if_1kg"] == pytest.approx(340.0)
    assert by_rec.loc[7, "classification"] == "miscoded_litre_use_vs_purchase"
    assert by_rec.loc[8, "classification"] == "implausible_seed_tonne"
    assert by_rec.loc[8, "implied_use_kg_per_ha_if_tonne"] == pytest.approx(40000.0)
    assert by_rec.loc[9, "classification"] == "plausible_organic_or_ambiguous"
    assert bool(by_rec.loc[9, "tonelada_on_gift"]) is True
    assert by_rec.loc[10, "classification"] == "implausible_organic_rate"
    assert by_rec.loc[11, "classification"] == "missing_quantity_tonne"


def test_audit_litro_plot_inputs_synthetic_and_validation():
    raw_num, raw_lbl, _ = _synthetic_s16b_and_s16a()
    res = audit.audit_litro_plot_inputs(raw_num, raw_lbl, wave="2018-19")
    assert res["total_applied_rows"] == 12
    assert res["litro_use_total"] == 2
    assert res["litro_purchase_total"] == 3
    assert res["litro_gift_total"] == 0

    inorg = res["inorganic_litro_detail"]
    assert len(inorg) == 1
    assert int(inorg.iloc[0]["record_pos"]) == 12
    assert inorg.iloc[0]["purchase_uv_xof"] == pytest.approx(10000.0)
    assert inorg.iloc[0]["ratio_purchase_uv_to_kg_median"] == pytest.approx(20.0)

    with pytest.raises(ValueError, match="missing required columns"):
        audit.audit_litro_plot_inputs(raw_num.drop(columns=["s16bq03b"]), raw_lbl)
    with pytest.raises(ValueError, match="identical row counts"):
        audit.audit_litro_plot_inputs(raw_num, raw_lbl.iloc[:-1])


def test_nitrogen_kg_counterfactuals_synthetic_and_volume_bypass():
    pi = pd.DataFrame(
        [
            ("2018-19", "syn_1", "Urea", "(not crop-specific)", "Quilograma", 10.0),
            ("2018-19", "syn_2", "Urea", "(not crop-specific)", "Tonelada", 1.0),
            ("2018-19", "syn_3", "Urea", "(not crop-specific)", "Litro", 5.0),
            ("2018-19", "syn_4", "Phosphate", "(not crop-specific)", "Tonelada", 50.0),
        ],
        columns=["t", "i", "input", "crop", "u", "Quantity"],
    ).set_index(["t", "i", "input", "crop", "u"])
    cf = audit.nitrogen_kg_counterfactuals(pi, base_unit_kg={"quilograma": 1.0, "grama": 0.001}).set_index("scenario")
    # Baseline: syn_1 only -> 10 * 0.46 = 4.60 kg N
    assert int(cf.loc["baseline_excluded", "households"]) == 1
    assert cf.loc["baseline_excluded", "total_nitrogen_kg"] == pytest.approx(4.60)
    # Tonelada=1000 adds syn_2 (+460 kg N) and syn_4 (Phosphate, 0 N -> +1 HH, +0 kg N)
    assert int(cf.loc["tonelada_1000kg", "households"]) == 3
    assert cf.loc["tonelada_1000kg", "total_nitrogen_kg"] == pytest.approx(464.60)
    # Tonelada=1 adds syn_2 (+0.46 kg N) and syn_4 (+0 kg N)
    assert cf.loc["tonelada_1kg", "total_nitrogen_kg"] == pytest.approx(5.06)
    # Litro=1 via unit_kg adds syn_3 (+2.30 kg N) under BOTH volume_as_mass=True AND False!
    assert cf.loc["litro_1kg_vol_true", "total_nitrogen_kg"] == pytest.approx(6.90)
    assert cf.loc["litro_1kg_unit_kg_vol_false", "total_nitrogen_kg"] == pytest.approx(6.90)


def test_audit_food_litro_synthetic_price_ratio_vs_1to1_vs_physical_density():
    fa = _synthetic_food_acquired()
    before = fa.copy(deep=True)
    res = audit.audit_food_litro(fa, unit_kg={"quilograma": 1.0, "grama": 0.001})
    pd.testing.assert_frame_equal(fa, before)

    assert res["litro_in_known_metric"] is False
    assert res["litro_in_fluid_units"] is False
    assert res["litro_in_unit_kg"] is False
    assert res["food_iu_explicit_litro"] is None
    assert res["volume_as_mass_false_identical"] is True
    assert res["litro_unit_labels"] == ["Litro"]
    assert res["total_litro_rows"] == 27  # 13 in 2018-19 + 14 (13 pos + 1 NA) in 2021-22
    assert res["total_litro_pos_rows"] == 26
    assert res["total_litro_na_rows"] == 1
    assert res["total_litro_sum_L"] == pytest.approx(52.0)
    assert res["pooled_litro_rung_counts"] == {"unit": 27}
    assert res["non_litro_rows_changed_if_litro_1to1"] == 0
    # 1000 / 750 = 4/3 kg/L inferred on unit rung -> 52 * 4/3 = 69.3333 kg vs 52.0 kg at 1:1
    assert res["total_litro_kg_current"] == pytest.approx(52.0 * 4.0 / 3.0)
    assert res["total_litro_kg_1to1"] == pytest.approx(52.0)
    assert res["total_delta_kg_1to1"] == pytest.approx(-52.0 / 3.0)
    # Physical density: 24 L oil * 0.92 + 24 L water * 1.00 + 4 L honey * 1.42 = 51.76 kg
    assert res["total_litro_kg_phys"] == pytest.approx(24.0 * 0.92 + 24.0 * 1.00 + 4.0 * 1.42)


# ---------------------------------------------------------------------------
# Static AST isolation, _BUILD_TRANSFORMS closure, & 0-hash-coupling proof
# ---------------------------------------------------------------------------

def test_audit_module_unimported_by_runtime_and_guinea_bissau_builders():
    """Confirm the audit module is never imported by any runtime or country builder."""
    pkg_root = Path(audit.__file__).resolve().parent
    gnb_root = countries_root() / "Guinea-Bissau"
    targets = [
        pkg_root / "country.py",
        pkg_root / "transformations.py",
        pkg_root / "ehcvm.py",
        pkg_root / "s16b_corrections.py",
        pkg_root / "_build_registry.py",
        pkg_root / "_food_iu.py",
        *sorted(gnb_root.rglob("*.py")),
    ]
    assert len(targets) >= 8
    for path in targets:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert _AUDIT_MOD_NAME not in alias.name, f"unexpected import in {path}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert _AUDIT_MOD_NAME not in mod, f"unexpected from-import in {path}"
                for alias in node.names:
                    assert _AUDIT_MOD_NAME not in alias.name, f"unexpected import name in {path}"


def test_build_transforms_closure_isolated_and_hashes_deterministic():
    """Verify zero _BUILD_TRANSFORMS closure coupling and deterministic 64-hex hashes."""
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        assert _AUDIT_MOD_NAME not in (getattr(fn, "__module__", "") or ""), name
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        for part in parts:
            assert _AUDIT_MOD_NAME not in str(part), (name, part)

    gnb = Country("Guinea-Bissau", preload_panel_ids=False)
    for table in ("plot_inputs", "food_acquired", "sample"):
        h1 = gnb._table_cache_hash(table, gnb.waves)
        h2 = gnb._table_cache_hash(table, gnb.waves)
        assert _is_64_hex(h1) and h1 == h2, table

    for wave, table in (("2018-19", "plot_inputs"), ("2018-19", "food_acquired"), ("2021-22", "food_acquired")):
        wh1 = gnb[wave]._input_hash(table)
        wh2 = gnb[wave]._input_hash(table)
        assert _is_64_hex(wh1) and wh1 == wh2, (wave, table)


# ---------------------------------------------------------------------------
# Held-data L1 tests (zero real household IDs)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_held_plot_inputs_2018_and_2021_tonelada_and_litro_pins():
    pa = audit.audit_held_plot_inputs()
    assert pa["u_kg_table"] == {"Quilograma": 1.0, "Grama": 0.001}
    assert pa["unit_kg_factors"] == {"quilograma": 1.0, "grama": 0.001, "quintal": 100.0}
    assert pa["served_waves"] == ["2018-19"]
    assert pa["served_rows"] == 5534

    # Served 2018-19 unit totals across all three columns (post-#2214)
    st = pa["served_unit_tabs"]
    assert int(st["u"].loc["All", "Tonelada"]) == 14
    assert int(st["u"].loc["All", "Litro"]) == 601
    assert int(st["Unit_purchased"].loc["All", "Tonelada"]) == 4
    assert int(st["Unit_purchased"].loc["All", "Litro"]) == 176
    assert int(st["Unit_received_as_gift"].loc["All", "Tonelada"]) == 1
    assert int(st["Unit_received_as_gift"].loc["All", "Litro"]) == 45

    # Raw 2018-19 Tonelada & Litro pins
    r18 = pa["raw_by_wave"]["2018-19"]
    assert r18["total_rows"] == 5534 and r18["applied_rows"] == 5534
    t18 = r18["tonelada_rows"]
    assert len(t18) == 20
    assert "grappe" not in t18.columns and "menage" not in t18.columns
    assert t18["classification"].value_counts().to_dict() == {
        "plausible_organic_or_ambiguous": 5,
        "implausible_seed_tonne": 5,
        "miscoded_kilogram_purchase_uv": 4,
        "implausible_organic_rate": 2,
        "unverified_seed_tonne": 2,
        "miscoded_litre_use_vs_purchase": 1,
        "miscoded_kilogram_use_vs_purchase": 1,
    }
    # All 4 Unit_purchased == Tonelada rows are proven mis-coded Quilograma seed purchases
    pur18 = t18[t18["tonelada_on_purchase"]].set_index("record_pos")
    assert set(pur18.index) == {993, 2361, 3205, 4806}
    assert (pur18["unit_used"] == "Quilograma").all()
    assert pur18["purchase_uv_xof"].between(150.0, 334.0).all()

    l18 = r18["litro_audit"]
    assert l18["litro_use_total"] == 600
    assert l18["litro_purchase_total"] == 176
    assert l18["litro_gift_total"] == 45
    assert len(l18["inorganic_litro_detail"]) == 7

    # Raw 2021-22 Tonelada & Litro pins (unwired s16b)
    r21 = pa["raw_by_wave"]["2021-22"]
    assert r21["total_rows"] == 117722 and r21["applied_rows"] == 5487
    t21 = r21["tonelada_rows"]
    assert len(t21) == 15
    assert int(t21["tonelada_on_purchase"].sum()) == 0
    assert int(t21["tonelada_on_gift"].sum()) == 2
    assert int((t21["input_class"] == "inorganic_fertilizer").sum()) == 0
    assert t21["classification"].value_counts().to_dict() == {
        "unverified_seed_tonne": 5,
        "implausible_seed_tonne": 4,
        "plausible_organic_or_ambiguous": 3,
        "implausible_organic_rate": 2,
        "missing_quantity_tonne": 1,
    }

    l21 = r21["litro_audit"]
    assert l21["litro_use_total"] == 585
    assert l21["litro_purchase_total"] == 164
    assert l21["litro_gift_total"] == 45
    assert len(l21["inorganic_litro_detail"]) == 8

    # Exact nitrogen_kg counterfactuals
    s_cf = pa["served_nitrogen_counterfactuals"].set_index("scenario")
    assert int(s_cf.loc["baseline_excluded", "households"]) == 189
    assert int(s_cf.loc["baseline_excluded", "households_positive_n"]) == 182
    assert s_cf.loc["baseline_excluded", "total_nitrogen_kg"] == pytest.approx(1012.51406)
    assert s_cf.loc["tonelada_1000kg", "delta_nitrogen_kg"] == pytest.approx(0.0)
    assert s_cf.loc["tonelada_1kg", "delta_nitrogen_kg"] == pytest.approx(0.0)
    assert int(s_cf.loc["litro_1kg_vol_true", "households"]) == 191
    assert int(s_cf.loc["litro_1kg_vol_true", "households_positive_n"]) == 186
    assert s_cf.loc["litro_1kg_vol_true", "delta_nitrogen_kg"] == pytest.approx(13.8)
    assert s_cf.loc["litro_1kg_unit_kg_vol_false", "delta_nitrogen_kg"] == pytest.approx(13.8)

    p_cf = pa["pre2214_nitrogen_counterfactuals"].set_index("scenario")
    assert int(p_cf.loc["baseline_excluded", "households"]) == 188
    assert int(p_cf.loc["tonelada_1000kg", "households"]) == 189
    assert p_cf.loc["tonelada_1000kg", "delta_nitrogen_kg"] == pytest.approx(0.0)

    r_cf = pa["raw2021_nitrogen_counterfactuals"].set_index("scenario")
    assert int(r_cf.loc["baseline_excluded", "households"]) == 218
    assert int(r_cf.loc["baseline_excluded", "households_positive_n"]) == 214
    assert r_cf.loc["baseline_excluded", "total_nitrogen_kg"] == pytest.approx(2256.51552)
    assert r_cf.loc["tonelada_1000kg", "delta_nitrogen_kg"] == pytest.approx(0.0)
    assert int(r_cf.loc["litro_1kg_vol_true", "households"]) == 221
    assert r_cf.loc["litro_1kg_vol_true", "delta_nitrogen_kg"] == pytest.approx(4.14)


@pytest.mark.requires_s3
def test_held_food_acquired_litro_2018_and_2021_pins():
    pb = audit.audit_held_food_litro()
    assert pb["litro_in_known_metric"] is False
    assert pb["litro_in_fluid_units"] is False
    assert pb["litro_in_unit_kg"] is False
    assert pb["food_iu_explicit_litro"] is None
    assert pb["volume_as_mass_false_identical"] is True
    assert pb["litro_unit_labels"] == ["Litro"]
    assert pb["non_litro_rows_changed_if_litro_1to1"] == 0

    assert pb["total_litro_rows"] == 11929
    assert pb["total_litro_pos_rows"] == 10247
    assert pb["total_litro_na_rows"] == 1682
    assert pb["total_litro_sum_L"] == pytest.approx(31060.50, abs=1e-4)
    assert pb["total_litro_kg_current"] == pytest.approx(41395.333333, abs=1e-2)
    assert pb["total_litro_kg_1to1"] == pytest.approx(31060.50, abs=1e-4)
    assert pb["total_litro_kg_phys"] == pytest.approx(31614.6648, abs=1e-2)
    assert pb["total_delta_kg_1to1"] == pytest.approx(-10334.833333, abs=1e-2)

    assert pb["pooled_litro_rung_counts"] == {
        "unit": 11847,
        "item_unit": 65,
        "item_unit_tight": 17,
    }
    assert pb["pooled_litro_kg_unit_values"] == [pytest.approx(4.0 / 3.0)]
    assert pb["single_wave_litro_factors"]["2018-19"]["kg_unit_values"] == [pytest.approx(1.25)]
    assert pb["single_wave_litro_factors"]["2021-22"]["kg_unit_values"] == [pytest.approx(10.0 / 7.0)]

    bw = pb["by_wave_summary"].set_index("wave")
    assert int(bw.loc["2018-19", "litro_rows"]) == 5397
    assert int(bw.loc["2018-19", "litro_na_rows"]) == 0
    assert int(bw.loc["2018-19", "litro_items"]) == 15
    assert bw.loc["2018-19", "litro_sum_L"] == pytest.approx(14308.50, abs=1e-4)
    assert bw.loc["2018-19", "litro_kg_current"] == pytest.approx(19090.666667, abs=1e-2)
    assert bw.loc["2018-19", "delta_litro_kg_1to1"] == pytest.approx(-4782.166667, abs=1e-2)
    assert bw.loc["2018-19", "litro_kg_phys"] == pytest.approx(14235.4448, abs=1e-2)

    assert int(bw.loc["2021-22", "litro_rows"]) == 6532
    assert int(bw.loc["2021-22", "litro_pos_rows"]) == 4850
    assert int(bw.loc["2021-22", "litro_na_rows"]) == 1682
    assert int(bw.loc["2021-22", "litro_items"]) == 25
    assert bw.loc["2021-22", "litro_sum_L"] == pytest.approx(16752.00, abs=1e-4)
    assert bw.loc["2021-22", "litro_kg_current"] == pytest.approx(22304.666667, abs=1e-2)
    assert bw.loc["2021-22", "delta_litro_kg_1to1"] == pytest.approx(-5552.666667, abs=1e-2)
    assert bw.loc["2021-22", "litro_kg_phys"] == pytest.approx(17379.22, abs=1e-2)
