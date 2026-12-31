"""Tests for GH #2048: Tajikistan 2007 Sughd re-collection (sm*) union across 2007 loaders."""
from __future__ import annotations

import importlib.util

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

COUNTRY = "Tajikistan"
WAVE = "2007"
WAVE_DIR = countries_root() / COUNTRY / WAVE / "_"

ALL_TABLES = (
    "sample",
    "household_roster",
    "household_characteristics",
    "cluster_features",
    "interview_date",
    "individual_education",
    "housing",
    "life_satisfaction",
    "food_security_hfias",
    "plot_features",
)


def _load_wave_module(script_name: str):
    """Load a wave script module without executing its __main__ block."""
    path = WAVE_DIR / script_name
    spec = importlib.util.spec_from_file_location(f"tj2007_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Offline synthetic unit tests (synthetic 'syn_hh_*' IDs only)
# ---------------------------------------------------------------------------


def test_data_info_declares_sughd_sources():
    cfg = yaml.safe_load((WAVE_DIR / "data_info.yml").read_text(encoding="utf-8"))
    assert cfg["household_roster"]["file"] == ["../Data/r1m1.dta", "../Data/sm1.dta"]
    assert cfg["cluster_features"]["file"] == ["../Data/r1m0.dta", "../Data/sm0.dta"]
    assert cfg["individual_education"]["file"] == ["../Data/r1m3b.dta", "../Data/sm3b.dta"]
    assert cfg["housing"]["df_a"]["file"] == ["../Data/r1m7a.dta", "../Data/sm7a.dta"]
    assert cfg["housing"]["df_b"]["file"] == ["../Data/r1m7b.dta", "../Data/sm7b.dta"]
    assert cfg["housing"]["df_c"]["file"] == ["../Data/r1m7c.dta", "../Data/sm7c.dta"]
    assert cfg["sample"]["df_weights"]["file"] == "../Data/weights.dta"
    assert cfg["sample"]["df_pov"]["file"] == "../Data/Pov_final.dta"


def test_life_satisfaction_synthetic_disjoint_union_and_overlap_guard():
    mod = _load_wave_module("life_satisfaction.py")
    r1 = pd.DataFrame({
        "hhid": ["syn_hh_01", "syn_hh_02"],
        "m9aq10": ["satisfied", "unsatisfied"],
        "m9aq2": ["rather satisfied", "don't know"],
    })
    sm = pd.DataFrame({
        "hhid": ["syn_hh_03", "syn_hh_04"],
        "m9aq10": ["very unsatisfied", "neither unsatisfied nor satisfied"],
        "m9aq2": ["fully satisfied", "less than satisfied"],
    })

    out = mod.build_life_satisfaction([r1, sm], wave=WAVE)
    assert out.index.names == ["t", "i", "Domain"]
    assert out.index.is_unique
    # syn_hh_02 Finances is "don't know" (dropped), leaving 7 rows across 4 HHs.
    assert len(out) == 7
    assert set(out.index.get_level_values("i")) == {
        "syn_hh_01", "syn_hh_02", "syn_hh_03", "syn_hh_04"
    }
    assert out.loc[(WAVE, "syn_hh_01", "Overall"), "Satisfaction"] == "satisfied"
    assert out.loc[(WAVE, "syn_hh_03", "Finances"), "Satisfaction"] == "fully satisfied"
    assert (WAVE, "syn_hh_02", "Finances") not in out.index

    dup = pd.DataFrame({
        "hhid": ["syn_hh_01"],
        "m9aq10": ["satisfied"],
        "m9aq2": ["rather satisfied"],
    })
    with pytest.raises(ValueError, match="Overlapping household IDs"):
        mod.build_life_satisfaction([r1, dup], wave=WAVE)


def test_food_security_hfias_synthetic_union_and_scoring():
    mod = _load_wave_module("food_security_hfias.py")

    def _row(hhid, responses):
        rec = {"hhid": hhid}
        for (occ_col, freq_col), (occ, freq) in zip(mod.PAIRS, responses):
            rec[occ_col] = occ
            rec[freq_col] = freq
        return rec

    no_all = [("no", pd.NA)] * 9
    mild = [("yes", "sometimes (3-10 times)")] + [("no", pd.NA)] * 8
    moderate = [("no", pd.NA)] * 2 + [("yes", "sometimes (3-10 times)")] + [("no", pd.NA)] * 6
    severe = [("no", pd.NA)] * 6 + [("yes", "rarely (1-2 times)")] + [("no", pd.NA)] * 2

    r1 = pd.DataFrame([_row("syn_hh_01", no_all), _row("syn_hh_02", mild)])
    sm = pd.DataFrame([_row("syn_hh_03", moderate), _row("syn_hh_04", severe)])

    out = mod.build_food_security_hfias([r1, sm], wave=WAVE)
    assert out.index.names == ["t", "i"]
    assert out.index.is_unique
    assert len(out) == 4
    assert out.loc[(WAVE, "syn_hh_01"), "HFIAS_score"] == 0
    assert out.loc[(WAVE, "syn_hh_01"), "HFIAS_category"] == "Food secure"
    assert out.loc[(WAVE, "syn_hh_02"), "HFIAS_score"] == 2
    assert out.loc[(WAVE, "syn_hh_02"), "HFIAS_category"] == "Mildly food insecure"
    assert out.loc[(WAVE, "syn_hh_03"), "HFIAS_score"] == 2
    assert out.loc[(WAVE, "syn_hh_03"), "HFIAS_category"] == "Moderately food insecure"
    assert out.loc[(WAVE, "syn_hh_04"), "HFIAS_score"] == 1
    assert out.loc[(WAVE, "syn_hh_04"), "HFIAS_category"] == "Severely food insecure"

    with pytest.raises(ValueError, match="Overlapping household IDs"):
        mod.build_food_security_hfias([r1, r1.iloc[:1]], wave=WAVE)


def test_interview_date_synthetic_union_and_invalid_drop():
    mod = _load_wave_module("interview_date.py")
    r1 = pd.DataFrame(
        {"day": [15, 31], "month": [9, 9]},
        index=pd.MultiIndex.from_tuples([(WAVE, "syn_hh_01"), (WAVE, "syn_hh_02")], names=["t", "i"]),
    )
    sm = pd.DataFrame(
        {"day": [14], "month": [11]},
        index=pd.MultiIndex.from_tuples([(WAVE, "syn_hh_03")], names=["t", "i"]),
    )

    out = mod.build_interview_date([r1, sm], year=2007)
    assert out.index.names == ["t", "i"]
    assert out.index.is_unique
    assert len(out) == 2
    assert out.loc[(WAVE, "syn_hh_01"), "Int_t"] == pd.Timestamp("2007-09-15")
    assert out.loc[(WAVE, "syn_hh_03"), "Int_t"] == pd.Timestamp("2007-11-14")
    assert (WAVE, "syn_hh_02") not in out.index

    with pytest.raises(ValueError, match="Overlapping"):
        mod.build_interview_date([r1, r1.iloc[:1]], year=2007)


def test_plot_features_synthetic_case_normalization_and_dup_plotcode():
    mod = _load_wave_module("plot_features.py")
    r1_owned = pd.DataFrame({
        "hhid": ["syn_hh_01"],
        "plotcode": [1],
        "m12a1q3": [25],
        "m12a1q4": ["ANNUAL CROP LAND"],
        "m12a1q6": ["Yes"],
        "m12a1q9": ["CERTIFICATE"],
    })
    sm_owned = pd.DataFrame({
        "hhid": ["syn_hh_02"],
        "plotcode": [1],
        "m12a1q3": [40],
        "m12a1q4": ["tree crop land"],
        "m12a1q6": ["no"],
        "m12a1q9": ["act (sealed document)"],
    })
    sm_rented = pd.DataFrame({
        "hhid": ["syn_hh_03", "syn_hh_03"],
        "plotcode": [4, 4],
        "m12a2q3": [22, 16],
        "m12a2q4": ["annual crop land", "annual crop land"],
        "m12a2q6": ["yes", "yes"],
    })

    pieces = [
        mod.build_plot_subsection(r1_owned, "owned", "m12a1q3", "m12a1q4", "m12a1q6", title="m12a1q9"),
        mod.build_plot_subsection(sm_owned, "owned", "m12a1q3", "m12a1q4", "m12a1q6", title="m12a1q9"),
        mod.build_plot_subsection(sm_rented, "rented_in", "m12a2q3", "m12a2q4", "m12a2q6"),
    ]
    out = mod.build_plot_features(pieces, wave=WAVE)
    assert out.index.names == ["t", "i", "plot_id"]
    assert out.index.is_unique
    assert len(out) == 4
    assert out.loc[(WAVE, "syn_hh_01", "owned-1"), "Area"] == pytest.approx(0.25)
    assert out.loc[(WAVE, "syn_hh_02", "owned-1"), "Area"] == pytest.approx(0.40)
    assert out.loc[(WAVE, "syn_hh_02", "owned-1"), "SoilType"] == "TREE CROP LAND"
    assert out.loc[(WAVE, "syn_hh_02", "owned-1"), "LandTitleDocument"] == "sealed_act"
    assert bool(out.loc[(WAVE, "syn_hh_02", "owned-1"), "Irrigated"]) is False
    assert out.loc[(WAVE, "syn_hh_03", "rented_in-4"), "Area"] == pytest.approx(0.22)
    assert out.loc[(WAVE, "syn_hh_03", "rented_in-4-2"), "Area"] == pytest.approx(0.16)
    assert (out["AreaUnit"] == "sotka").all()


# ---------------------------------------------------------------------------
# Held-data integration tests (module-scoped fixture loads each table ONCE)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def tajikistan_tables():
    """Load all Tajikistan Country tables once for in-memory assertions."""
    country = ll.Country(COUNTRY, verbose=False)
    frames = {t: getattr(country, t)() for t in ALL_TABLES}
    markets = {
        "Region": country.sample(market="Region"),
        "Rural": country.sample(market="Rural"),
    }
    return frames, markets


@pytest.mark.requires_s3
def test_2007_source_partition_disjoint_4644_plus_216_equals_4860():
    base = countries_root() / COUNTRY / WAVE / "Data"

    def _hh_set(fn: str) -> set[str]:
        return set(get_dataframe(str(base / fn))["hhid"].apply(format_id))

    weights_df = get_dataframe(str(base / "weights.dta"))
    assert len(weights_df) == 4860
    assert (weights_df["weight"] > 0).all()

    w_ids = set(weights_df["hhid"].apply(format_id))
    p_ids = _hh_set("Pov_final.dta")
    assert w_ids == p_ids

    for r1_fn, sm_fn in (
        ("r1m0.dta", "sm0.dta"),
        ("r1m1.dta", "sm1.dta"),
        ("r1m3b.dta", "sm3b.dta"),
        ("r1m7a.dta", "sm7a.dta"),
        ("r1m7b.dta", "sm7b.dta"),
        ("r1m7c.dta", "sm7c.dta"),
        ("r1m9.dta", "sm9.dta"),
    ):
        r1_ids = _hh_set(r1_fn)
        sm_ids = _hh_set(sm_fn)
        assert len(r1_ids) == 4644
        assert len(sm_ids) == 216
        assert r1_ids.isdisjoint(sm_ids)
        assert (r1_ids | sm_ids) == w_ids

    r2m9_ids = _hh_set("r2m9.dta")
    r1m9_ids = _hh_set("r1m9.dta")
    sm9_ids = _hh_set("sm9.dta")
    assert len(r2m9_ids) == 4490
    assert r2m9_ids <= r1m9_ids
    assert r2m9_ids.isdisjoint(sm9_ids)


@pytest.mark.requires_s3
def test_2007_full_4860_household_and_270_cluster_coverage(tajikistan_tables):
    frames, markets = tajikistan_tables
    sample07 = frames["sample"].xs(WAVE, level="t")
    sample_ids = set(sample07.index.get_level_values("i"))
    assert len(sample_ids) == 4860

    # (expected_2007_rows, expected_2007_unique_units)
    expected = {
        "sample": (4860, 4860),
        "household_roster": (30323, 4860),
        "household_characteristics": (4860, 4860),
        "cluster_features": (270, 270),
        "interview_date": (4859, 4859),
        "individual_education": (24729, 4845),
        "housing": (4860, 4860),
        "life_satisfaction": (9683, 4860),
        "food_security_hfias": (4860, 4860),
        "plot_features": (4262, 3088),
    }

    for table, (exp_rows, exp_units) in expected.items():
        df07 = frames[table].xs(WAVE, level="t", drop_level=False)
        assert df07.index.is_unique, f"Duplicate index keys in 2007 {table}"
        assert len(df07) == exp_rows, f"2007 {table}: expected {exp_rows} rows, got {len(df07)}"

        if "v" in df07.index.names:
            assert pd.notna(df07.index.get_level_values("v")).all(), f"Null v in 2007 {table}"
        elif "v" in df07.columns:
            assert df07["v"].notna().all(), f"Null v in 2007 {table}"

        if "i" in df07.index.names:
            ids = set(df07.index.get_level_values("i"))
            assert ids <= sample_ids, f"Orphan HH IDs in 2007 {table}"
            assert len(ids) == exp_units, f"2007 {table}: expected {exp_units} HHs, got {len(ids)}"
        else:
            n_clusters = int(df07.index.get_level_values("v").nunique())
            assert n_clusters == exp_units

    # All 4,860 2007 households now resolve both Region and Rural markets (0 missing).
    for mkt_name in ("Region", "Rural"):
        m07 = markets[mkt_name].xs(WAVE, level="t")
        assert len(m07) == 4860
        assert pd.notna(m07.index.get_level_values("m")).all()

    # All 4,859 2007 interview dates fall within calendar year 2007 (Sep-Nov 2007).
    dates07 = frames["interview_date"].xs(WAVE, level="t")["Int_t"]
    assert (dates07.dt.year == 2007).all()
    assert dates07.min() == pd.Timestamp("2007-09-01")
    assert dates07.max() == pd.Timestamp("2007-11-29")


@pytest.mark.requires_s3
def test_2007_plot_features_tenure_and_casing(tajikistan_tables):
    frames, _ = tajikistan_tables
    pf07 = frames["plot_features"].xs(WAVE, level="t")
    assert pf07["Tenure"].value_counts().to_dict() == {
        "owned": 3872,
        "rented_in": 370,
        "rented_out": 20,
    }
    assert (pf07["AreaUnit"] == "sotka").all()
    assert float(pf07["Area"].sum()) == pytest.approx(955.68, abs=1e-6)
    soil_vals = set(pf07["SoilType"].dropna())
    assert all(s == s.upper() for s in soil_vals)
    doc_vals = set(pf07["LandTitleDocument"].dropna())
    assert doc_vals <= {"certificate", "sealed_act", "sales_receipt", "no_document", "other_document"}


@pytest.mark.requires_s3
def test_2007_country_vs_feature_parity(tajikistan_tables):
    frames, _ = tajikistan_tables
    for table in ALL_TABLES:
        direct = frames[table]
        pooled = ll.Feature(table)([COUNTRY]).droplevel("country")
        extra_levels = [lvl for lvl in pooled.index.names if lvl not in direct.index.names]
        for lvl in extra_levels:
            pooled = pooled.droplevel(lvl)
        pooled = pooled.reorder_levels(direct.index.names)[direct.columns]
        pd.testing.assert_frame_equal(direct.sort_index(), pooled.sort_index(), check_exact=True)
