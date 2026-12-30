"""GH #2290 (1b + 2b): Tanzania displaced coordinates on household_geovariables.

Fast offline synthetic tests verify:
- WB 2862 npsy4.ea.offset.dta cluster join onto R4 Refresh only (never Extended);
- 1-step 2012-13 -> 2014-15 Extended `same location` carry-forward via ha_09
  (including the published Round 3 UPD correction 1875-105 -> 1877-001);
- 2-step 2012-13 -> 2014-15 -> 2019-20 transitivity check (refusing carry-forward
  when the household moved, split off, or was unknown in 2014-15);
- 2014-15 Refresh -> 2020-21 carry-forward via raw y4_hhid recovering households
  whose panel ID followed a departing head into a split-off;
- exact (0, 0) coordinate pair withholding via coordinates.withhold_zero_pairs;
- derivation_inputs schema and registry consistency.

Held-data (@pytest.mark.requires_s3) tests pin exact per-wave and per-arm counts,
W1-W3 non-coordinate invariance, Feature('household_geovariables') assembly,
derivation_inputs coverage, and LSMS_READ_STRICT=1 cleanliness.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import Country, Feature, coordinates, null_read_audit
from lsms_library.countries.Tanzania._ import tanzania_geovariables as geo
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.derivations import records_for
from lsms_library.paths import countries_root


# --- synthetic offline tests (no native IO) ----------------------------------

def _upd_r4(rows):
    return pd.DataFrame(
        rows,
        columns=["round", "r_hhid", "clusterid", "ha_07_1", "ha_09", "ha_10", "ha_11"],
    )


def _ea_offset(rows):
    return pd.DataFrame(rows, columns=["clusterid", "lat_modified", "lon_modified"])


def _w3_admitted(rows):
    df = pd.DataFrame(rows, columns=["i", "lat_dd_mod", "lon_dd_mod"]).assign(t="2012-13")
    return df.set_index(["t", "i"])


def test_r4_refresh_cluster_join_excludes_extended_and_rejects_unmatched():
    upd = _upd_r4([
        (4, "1001-001", 4001, 2, pd.NA, pd.NA, pd.NA),  # Refresh
        (4, "1001-002", 4001, 2, pd.NA, pd.NA, pd.NA),  # Refresh same cluster
        (4, "2001-001", 4001, 1, "0010-001", 1, 2),     # Extended mover: must NOT join EA offset
        (4, "2001-002", 4001, 1, "0010-002", 2, 1),     # Extended split-off: must NOT join EA offset
    ])
    off = _ea_offset([(4001, -6.12, 39.25)])
    got = geo.build_r4_refresh_coordinates(upd, off, {})
    assert list(got.index) == [("2014-15", "1001-001"), ("2014-15", "1001-002")]
    assert got["Latitude"].tolist() == [-6.12, -6.12]
    assert got["Longitude"].tolist() == [39.25, 39.25]
    assert got["OffsetBasis"].tolist() == ["enumeration area", "enumeration area"]
    assert got["SourceMember"].tolist() == ["2862/npsy4.ea.offset.dta"] * 2
    assert got["Derivation"].isna().all()

    # Missing Refresh cluster raises loudly rather than silently dropping.
    upd_missing = _upd_r4([(4, "1001-003", 9999, 2, pd.NA, pd.NA, pd.NA)])
    with pytest.raises(ValueError, match="no EA offset match"):
        geo.build_r4_refresh_coordinates(upd_missing, off, {})


def test_r4_extended_carry_forward_stayers_only_and_w3_correction(monkeypatch):
    monkeypatch.setattr(plots, "Y3_HHID_CORRECTIONS", {"1875-105": "1877-001"})
    upd = _upd_r4([
        # Extended stayer matching exact W3 key
        (4, "0100-001", 5001, 1, "1000-001", 1, 1),
        # Extended stayer whose form still carries pre-correction W3 key (0419-001 pattern)
        (4, "0419-001", 5002, 1, "1875-105", 1, 1),
        # Extended stayer whose W3 household has no geovariables point
        (4, "0240-001", 5003, 1, "1050-002", 1, 1),
        # Extended local mover: must be excluded (never follow WB TZA_NPS4.do rule)
        (4, "0101-001", 5001, 1, "1001-001", 1, 2),
        # Extended distance mover: must be excluded
        (4, "0102-001", 5001, 1, "1002-001", 1, 3),
        # Extended split-off: must be excluded
        (4, "0103-002", 5001, 1, "1003-001", 2, 1),
        # Two Extended rows claiming the same W3 original -> both unknown -> excluded
        (4, "0104-001", 5001, 1, "1004-001", 1, 1),
        (4, "0104-002", 5001, 1, "1004-001", 1, 1),
    ])
    w3 = _w3_admitted([
        ("1000-001", -3.40, 36.70),
        ("1877-001", -4.50, 35.80),
        ("1001-001", -3.41, 36.71),
        ("1002-001", -3.42, 36.72),
        ("1003-001", -3.43, 36.73),
        ("1004-001", -3.44, 36.74),
    ])
    got = geo.derive_point_carried_from_2012_13(upd, w3, {})
    assert list(got.index) == [("2014-15", "0100-001"), ("2014-15", "0419-001")]
    assert got["Latitude"].tolist() == [-3.40, -4.50]
    assert got["Longitude"].tolist() == [36.70, 35.80]
    assert got["SourceMember"].tolist() == ["2252/HouseholdGeovars_Y3.dta"] * 2
    assert got["OffsetBasis"].isna().all()
    assert got["Derivation"].tolist() == [geo.CARRIED_FROM_2012_13] * 2


def test_2019_carry_forward_enforces_strict_two_step_transitivity():
    upd = _upd_r4([
        # Stayed 2012-13 -> 2014-15 (eligible for 2019-20)
        (4, "0100-001", 5001, 1, "1000-001", 1, 1),
        # Moved in 2014-15, then stayed at that unlocated 2014-15 dwelling in 2019-20 -> MUST REFUSE!
        (4, "0101-001", 5001, 1, "1001-001", 1, 2),
        # Split-off in 2014-15, then stayed in 2019-20 -> MUST REFUSE!
        (4, "0102-002", 5001, 1, "1002-001", 2, 1),
        # Stayed in 2014-15, but had no W3 point -> MUST REFUSE!
        (4, "0240-001", 5003, 1, "1050-002", 1, 1),
    ])
    w3 = _w3_admitted([
        ("1000-001", -3.40, 36.70),
        ("1001-001", -3.41, 36.71),
        ("1002-001", -3.42, 36.72),
    ])
    c19 = pd.DataFrame([
        ("0100-001-001", "0100-001", 1, 1, 1),  # 2-step stayer -> ADMIT
        ("0101-001-001", "0101-001", 1, 1, 1),  # moved in 2014-15 -> REFUSE
        ("0102-002-001", "0102-002", 1, 1, 1),  # split-off in 2014-15 -> REFUSE
        ("0240-001-001", "0240-001", 1, 1, 1),  # no W3 donor -> REFUSE
        ("0100-001-002", "0100-001", 2, pd.NA, pd.NA),  # split-off in 2019-20 -> REFUSE
    ], columns=["sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info"])
    got = geo.derive_point_carried_from_2012_13(upd, w3, {}, cover_2019=c19)
    assert list(got.index) == [("2019-20", "0100-001-001")]
    assert got["Latitude"].tolist() == [-3.40]
    assert got["Longitude"].tolist() == [36.70]
    assert got["Derivation"].tolist() == [geo.CARRIED_FROM_2012_13]
    assert got["OffsetBasis"].isna().all()


def test_2020_carry_forward_via_raw_y4_hhid_recovers_head_walked_households():
    upd = _upd_r4([
        (4, "1001-001", 4001, 2, pd.NA, pd.NA, pd.NA),  # Refresh
        (4, "1002-001", 4002, 2, pd.NA, pd.NA, pd.NA),  # Refresh (head later left into split-off)
    ])
    off = _ea_offset([(4001, -6.10, 39.20), (4002, -7.20, 38.30)])
    # Panel walk gives 2014-15 ID "1002-001" to the 2020-21 split-off ("2002-002"),
    # while the dwelling-staying original ("2002-001") gets a new panel ID ("2002-001-orig").
    walk = {"2020-21": {"2002-002": "1002-001", "2002-001": "2002-001-orig"}}
    c20 = pd.DataFrame([
        ("2001-001", "1001-001", 1, 1, 1, 1),    # same location -> ADMIT
        ("2002-001", "1002-001", 1, 1, 1, 1),    # head-walked same location -> ADMIT via raw y4_hhid!
        ("2002-002", "1002-001", 2, 4, pd.NA, 1),  # split-off -> REFUSE
        ("2003-001", pd.NA, 1, 6, pd.NA, 1),     # booster -> REFUSE
        ("2004-001", "1001-001", 1, 1, 1, 2),    # conflicting loc_info -> unknown -> REFUSE (also breaks 2001-001!)
    ], columns=["y5_hhid", "y4_hhid", "hh_a10", "tracking_class", "hh_tracking_status", "loc_info"])
    # Because 2004-001 also claims 1001-001 as original, BOTH 2001-001 and 2004-001 become unknown!
    got = geo.derive_point_carried_from_2014_15(upd, off, c20, walk)
    assert list(got.index) == [("2020-21", "2002-001")]
    assert got["Latitude"].tolist() == [-7.20]
    assert got["Longitude"].tolist() == [38.30]
    assert got["OffsetBasis"].tolist() == ["enumeration area"]
    assert got["SourceMember"].tolist() == ["2862/npsy4.ea.offset.dta"]
    assert got["Derivation"].tolist() == [geo.CARRIED_FROM_2014_15]


def test_zero_pair_coordinates_withheld_by_finalizer_on_household_geovariables():
    coordinates._clear_zero_pair_reports()
    frame = pd.DataFrame({
        "SourceMember": pd.array(["76/HH.Geovariables_Y1.dta"] * 3, dtype="string"),
        "Latitude": pd.array([0.0, 0.0, -6.5], dtype="Float64"),
        "Longitude": pd.array([0.0, 35.0, 39.2], dtype="Float64"),
        "OffsetBasis": pd.array(["enumeration area"] * 3, dtype="string"),
    }, index=pd.MultiIndex.from_tuples(
        [("2008-09", "h1"), ("2008-09", "h2"), ("2008-09", "h3")], names=["t", "i"]
    ))
    c = Country("Tanzania", preload_panel_ids=False)
    c._updated_ids_cache = {}
    c._panel_ids_attempted = True
    out = c._finalize_result(frame, {"index": "(t, i)"}, "household_geovariables")
    out = out.reorder_levels(["t", "i"])
    # (0, 0) withheld to NA; lone zero (0, 35) kept; normal point kept.
    assert pd.isna(out.loc[("2008-09", "h1"), "Latitude"])
    assert pd.isna(out.loc[("2008-09", "h1"), "Longitude"])
    assert out.loc[("2008-09", "h2"), "Latitude"] == 0.0
    assert out.loc[("2008-09", "h2"), "Longitude"] == 35.0
    assert out.loc[("2008-09", "h3"), "Latitude"] == -6.5
    assert out.attrs["coordinates_withheld"]["Tanzania"]["rows"] == 1
    assert out.attrs["coordinates_withheld"]["Tanzania"]["table"] == "household_geovariables"
    coordinates._clear_zero_pair_reports()


def test_schema_and_derivations_registration_offline():
    info = yaml.safe_load((countries_root().parent / "data_info.yml").read_text())
    cols = info["Columns"]["household_geovariables"]
    for name in ("Latitude", "Longitude", "OffsetBasis", "Derivation"):
        assert cols[name].get("optional") is True
    assert set(cols["OffsetBasis"]["spellings"]) == {"household", "enumeration area"}
    recs = records_for("Tanzania", "household_geovariables")
    assert set(recs) >= {
        geo.HHID_CORRECTION, geo.CARRIED_FROM_2012_13, geo.CARRIED_FROM_2014_15,
    }
    assert list(recs[geo.CARRIED_FROM_2012_13].waves) == ["2014-15", "2019-20"]
    assert list(recs[geo.CARRIED_FROM_2014_15].waves) == ["2020-21"]


# --- held-data tests (@pytest.mark.requires_s3) ------------------------------

def _quiet(call):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return call()


@pytest.fixture(scope="module")
def country():
    return ll.Country("Tanzania")


@pytest.fixture(scope="module")
def served(country):
    return _quiet(country.household_geovariables).reorder_levels(["t", "i"])


@pytest.mark.requires_s3
def test_held_exact_per_wave_counts_and_arms(served):
    assert served.index.is_unique
    assert "v" not in served.index.names and "v" not in served.columns
    by_wave = served.groupby(level="t").size().to_dict()
    assert by_wave == {
        "2008-09": 2990,
        "2010-11": 3917,
        "2012-13": 4988,
        "2014-15": 3965,  # 3,352 Refresh + 613 Extended same-location
        "2019-20": 446,   # 2-step verified same-location Extended
        "2020-21": 1754,  # Refresh verified same-location
    }
    assert len(served) == 18060
    assert served["Latitude"].notna().all() and served["Longitude"].notna().all()
    # Bounding box for Tanzania
    assert served["Latitude"].between(-12.0, -0.5).all()
    assert served["Longitude"].between(29.0, 41.0).all()
    # 2014-15 arm breakdown
    w4 = served.loc["2014-15"]
    assert w4["SourceMember"].value_counts().to_dict() == {
        "2862/npsy4.ea.offset.dta": 3352,
        "2252/HouseholdGeovars_Y3.dta": 613,
    }
    assert w4["OffsetBasis"].fillna("<NA>").value_counts().to_dict() == {
        "enumeration area": 3352,
        "<NA>": 613,
    }
    assert w4["Derivation"].fillna("<NA>").value_counts().to_dict() == {
        "<NA>": 3352,
        geo.CARRIED_FROM_2012_13: 613,
    }
    # Distinct points per wave
    pts = {
        w: g[["Latitude", "Longitude"]].drop_duplicates().shape[0]
        for w, g in served.groupby(level="t")
    }
    assert pts["2008-09"] == 409
    assert pts["2010-11"] == 750
    assert pts["2012-13"] == 1602
    assert w4[w4["SourceMember"] == "2862/npsy4.ea.offset.dta"][
        ["Latitude", "Longitude"]
    ].drop_duplicates().shape[0] == 419
    # OffsetBasis per wave
    assert (served.loc["2008-09", "OffsetBasis"] == "enumeration area").all()
    assert served.loc["2010-11", "OffsetBasis"].isna().all()
    assert served.loc["2012-13", "OffsetBasis"].isna().all()
    assert served.loc["2019-20", "OffsetBasis"].isna().all()
    assert (served.loc["2020-21", "OffsetBasis"] == "enumeration area").all()


@pytest.mark.requires_s3
def test_held_derivation_inputs_and_strict_read_clean(country, served, monkeypatch):
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    null_read_audit._clear_null_read_reports()
    strict_df = _quiet(country.household_geovariables)
    assert len(strict_df) == 18060
    assert null_read_audit.null_read_reports("Tanzania", "household_geovariables") == []

    for key, expected_n in [
        (geo.HHID_CORRECTION, 2),
        (geo.CARRIED_FROM_2012_13, 613 + 446),
        (geo.CARRIED_FROM_2014_15, 1754),
    ]:
        inp = _quiet(lambda k=key: country.derivation_inputs(k)).reorder_levels(["t", "i"])
        stamped = served[served["Derivation"].eq(key).fillna(False)]
        assert len(inp) == len(stamped) == expected_n
        assert set(inp.index) == set(stamped.index)
        # Never leak ward/name fields in derivation_inputs
        assert not [c for c in inp.columns if "ward" in c.lower() or "name" in c.lower()]


@pytest.mark.requires_s3
def test_held_feature_assembly_tanzania(served):
    f = Feature("household_geovariables")
    assert "Tanzania" in f.countries and "Uganda" in f.countries
    ft = _quiet(lambda: f(["Tanzania"], currency=None))
    ours = ft.xs("Tanzania", level="country").reorder_levels(["t", "i"]).sort_index()
    pd.testing.assert_frame_equal(ours, served.sort_index(), check_exact=True, check_index_type=False)
