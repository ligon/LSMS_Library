"""GH #2291: Malawi's IHPS households by distance from their 2010 location.

Ruling 24 of 2026-12-23: bands, not kilometres.  2019-20 has labels of its own, because
its field cannot say whether a household is within 1 km (last tests below).
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.countries.Malawi._ import malawi_household_residence as mwi
from lsms_library.derivations import records_for
from lsms_library.paths import countries_root

NEAR, MIDDLE, FAR = "at most 1 km", "over 1 to 5 km", "over 5 km"
UNDER, OVER = "under 5 km", "5 km or more"
MISSING, NONE = "unrecorded", "not applicable"
WAVES = ["2013-14", "2016-17", "2019-20"]
COUNTS = {
    "2013-14": {NEAR: 2660, MIDDLE: 511, FAR: 829},
    "2016-17": {NEAR: 1443, MIDDLE: 366, FAR: 697, MISSING: 2, NONE: 12447},
    "2019-20": {UNDER: 2136, OVER: 1040, MISSING: 2, NONE: 11434},
}


def _frame(wave, rows):
    """rows: (id, component, km)"""
    ids, component, km = zip(*rows)
    return pd.DataFrame({"_component": component, "_dist_to_IHS3location": km},
                        index=pd.MultiIndex.from_product([[wave], ids], names=["t", "i"]))


def _bands(wave, rows):
    return mwi.household_residence(_frame(wave, rows)).BaselineDistance.tolist()


# --- the rule, on invented households ----------------------------------------

def test_a_limit_belongs_to_the_nearer_band():
    km = [0, 0.3, 1.0, np.nextafter(np.float32(1), np.float32(2)), 1.01, 5.0, 5.01, 675]
    got = mwi.derive_distance_band(pd.Series(km, dtype="float32"), "2016-17").tolist()
    assert got == [NEAR] * 3 + [MIDDLE] * 3 + [FAR] * 2
    assert mwi.derive_distance_band(pd.Series(km), "2013-14").tolist() == got


def test_2019_20_is_cut_at_5_km_only():
    assert mwi.derive_distance_band(pd.Series([0.0, 5, 6, np.nan]), "2019-20").tolist() == [
        UNDER, OVER, OVER, MISSING]
    for km in (0.5, 1.0, 4.9):
        with pytest.raises(mwi.MalawiResidenceError, match="between 0 and 5"):
            mwi.derive_distance_band(pd.Series([0.0, km]), "2019-20")


def test_the_1_km_line_is_the_one_cluster_features_uses():
    from lsms_library.countries.Malawi._.malawi import IHPS_STAYER_KM, ihps_baseline_status
    for wave in ("2013-14", "2016-17"):
        assert mwi.BANDS[wave][0] == (IHPS_STAYER_KM, NEAR)
        for km in (0.0, 1.0, 1.01, 7.0, np.nan):
            status = ihps_baseline_status(pd.Series([km]))
            band = mwi.derive_distance_band(pd.Series([km]), wave)[0]
            assert (status == "stayer") == (band == NEAR)
            assert (status == "unrecorded") == (band == MISSING)


def test_a_missing_panel_answer_is_not_a_cross_section_household():
    out = mwi.household_residence(_frame("2016-17", [
        ("0001-001", "IHPS", 0.2), ("0001-002", "IHPS", 9.0), ("0002-001", "IHPS", np.nan),
        ("cs-17-101010160001", "IHS", np.nan)]))
    assert out.BaselineDistance.tolist() == [NEAR, FAR, MISSING, NONE]
    assert out.Arm.tolist() == ["panel"] * 3 + ["cross-section"]
    assert out.BaselineWave.fillna("").tolist() == ["2010-11"] * 3 + [""]
    assert out.Derivation.fillna("").tolist() == [mwi.KEY] * 2 + [""] * 2
    assert list(out) == ["Arm", "BaselineWave", "BaselineDistance", "Derivation"]


def test_2013_14_has_no_cross_section():
    wide = _frame("2013-14", [("0001-001", "", 0.2), ("0001-002", "", 3.0)])
    out = mwi.household_residence(wide.drop(columns="_component"))
    assert out.BaselineDistance.tolist() == [NEAR, MIDDLE] and set(out.Arm) == {"panel"}


@pytest.mark.parametrize("rows, match", [
    ([("0001-001", "IHPS", np.nan), ("cs-17-1", "IHS", np.nan)], "renamed"),
    ([("0001-001", "IHPS", 1.0), ("cs-17-1", "IHS", 2.0)], "has a distance"),
    ([("0001-001", "IHPS", 1.0), ("cs-17-1", "IHPS", 2.0)], "disagree"),
    ([("0001-001", "IHPS", 1.0), ("0001-002", "IHS", np.nan)], "disagree"),
    ([("0001-001", "IHPS", 1.0), ("0001-002", np.nan, 1.0)], "disagree"),
    ([("0001-001", "IHPS", -1.0)], "negative"),
])
def test_a_cover_that_changed_stops_the_build(rows, match):
    with pytest.raises(mwi.MalawiResidenceError, match=match):
        _bands("2016-17", rows)


def test_what_else_is_refused():
    assert mwi.MalawiResidenceError.__bases__ == (Exception,)
    with pytest.raises(mwi.MalawiResidenceError, match="not declared"):
        _bands("2024-25", [("0001-001", "IHPS", 1.0)])
    with pytest.raises(mwi.MalawiResidenceError, match="did not arrive"):
        mwi.household_residence(_frame("2013-14", [("0001-001", "IHPS", 1.0)])
                                .drop(columns="_dist_to_IHS3location"))
    with pytest.raises(ValueError, match="2024-25"):
        mwi.inputs_distance_band("2024-25")


# --- configuration -----------------------------------------------------------

def test_the_blocks_read_the_panel_covers():
    malawi = countries_root() / "Malawi"
    blocks = {p.parents[1].name: b for p in malawi.glob("*/_/data_info.yml")
              if (b := yaml.safe_load(p.read_text()).get("household_residence"))}
    assert sorted(blocks) == WAVES == sorted(mwi.BANDS) == sorted(mwi.COVERS)
    for wave, (file, hhid) in mwi.COVERS.items():
        block = blocks[wave]
        if wave == "2013-14":
            read, ids = block["file"], block["idxvars"]
            fields = block["myvars"]
        else:
            (read, fields), = block["file"][1].items()
            ids = fields
            assert "_dist_to_IHS3location" not in block["myvars"]
        assert read == file and ids["i"] == hhid
        assert fields["_dist_to_IHS3location"] == "dist_to_IHS3location"


def test_the_shared_vocabulary_holds_every_label():
    info = yaml.safe_load((countries_root().parent / "data_info.yml").read_text())
    assert info["Index Info"]["index_info"]["household_residence"] == "(t, i)"
    columns = info["Columns"]["household_residence"]
    served = {label for bands in mwi.BANDS.values() for _, label in bands} | {MISSING, NONE}
    assert set(columns["BaselineDistance"]["spellings"]) == served
    # Tanzania (GH #2290) shares the table: each country's own columns are optional
    assert columns["BaselineDistance"]["optional"] is True
    scheme = ll.Country("Malawi", preload_panel_ids=False).resources["Data Scheme"][
        "household_residence"]
    assert set(scheme) == {"index", "Arm", "BaselineWave", "BaselineDistance"}
    assert set(scheme) - {"index"} <= set(columns)
    assert all(columns[c]["optional"] is True for c in set(columns) - {"Arm"})
    assert {"panel", "cross-section"} <= set(columns["Arm"]["spellings"])
    record = records_for("Malawi", "household_residence")[mwi.KEY]
    assert list(record.waves) == WAVES


# --- the released covers and the served table --------------------------------

def _quiet(call):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return call()


@pytest.fixture(scope="module")
def served():
    d = _quiet(lambda: ll.Country("Malawi").household_residence())
    assert sorted(d.index.names) == ["i", "t"]      # Country serves (i, t), as for `sample`
    return d.reorder_levels(["t", "i"])


@pytest.fixture(scope="module")
def km():
    country = ll.Country("Malawi")
    return _quiet(lambda: pd.concat(
        [country.derivation_inputs(mwi.KEY, wave=w) for w in WAVES])).iloc[:, 0].astype(float)


@pytest.mark.requires_s3
def test_counts_by_wave(served):
    assert served.index.is_unique
    counts = {w: d.BaselineDistance.value_counts().to_dict()
              for w, d in served.groupby(level="t")}
    assert counts == COUNTS
    panel = served.Arm.eq("panel")
    assert panel.tolist() == served.BaselineDistance.ne(NONE).tolist()
    assert panel.tolist() == served.BaselineWave.notna().tolist()
    # no column carries the distance itself
    assert not any(pd.api.types.is_numeric_dtype(served[c]) for c in served)


@pytest.mark.requires_s3
def test_every_band_is_its_households_own_distance(served, km):
    panel = served[served.Arm.eq("panel")]
    assert km.index.is_unique and set(km.index) == set(panel.index)
    km = km.loc[panel.index]
    limits = {NEAR: (0, 1), MIDDLE: (1, 5), FAR: (5, np.inf), UNDER: (0, 0), OVER: (5, np.inf)}
    for band, (low, high) in limits.items():
        d = km[panel.BaselineDistance.eq(band)]
        above = d.ge(low) if band in (NEAR, UNDER, OVER) else d.gt(low)
        assert (above & d.le(high)).all(), band
    assert km[panel.BaselineDistance.eq(MISSING)].isna().all()
    assert km.isna().sum() == 4
    assert km.notna().tolist() == panel.Derivation.eq(mwi.KEY).fillna(False).tolist()
    exactly_1 = panel.BaselineDistance[km.eq(1)]
    assert exactly_1.groupby(level="t").size().to_dict() == {"2013-14": 4, "2016-17": 2}
    assert set(exactly_1) == {NEAR}
    exactly_5 = panel.BaselineDistance[km.eq(5)].groupby(level="t").value_counts().to_dict()
    assert exactly_5 == {("2013-14", MIDDLE): 2, ("2019-20", OVER): 29}


@pytest.mark.requires_s3
def test_one_area_holds_both_sides_of_the_line(served):
    """The reason it cannot sit on `cluster_features`."""
    sample = _quiet(lambda: ll.Country("Malawi").sample())
    v = sample["v"].reset_index().set_index(["t", "i"])["v"]
    assert served.index.isin(v.index).all()
    panel = served[served.Arm.eq("panel") & served.BaselineDistance.ne(MISSING)]
    near = panel.BaselineDistance.isin([NEAR, UNDER]).rename("near")
    sides = near.to_frame().join(v).groupby(["t", "v"]).near.nunique()
    assert sides.groupby(level="t").size().to_dict() == {
        "2013-14": 204, "2016-17": 102, "2019-20": 102}
    assert sides.eq(2).groupby(level="t").sum().to_dict() == {
        "2013-14": 203, "2016-17": 102, "2019-20": 102}


@pytest.mark.requires_s3
def test_feature_serves_the_same_households(served):
    feature = _quiet(lambda: ll.Feature("household_residence")(["Malawi"]))
    assert sorted(feature.index.names) == ["country", "i", "t"]
    left = feature.xs("Malawi", level="country").reorder_levels(["t", "i"]).sort_index()
    right = served.sort_index()
    for column in right:
        assert left[column].fillna("").tolist() == right[column].fillna("").tolist(), column
    assert left.index.equals(right.index)


@pytest.mark.requires_s3
def test_why_2019_20_does_not_say_at_most_1_km():
    """Households that did not move after 2016 and were 1 to 5 km out read 0 in 2019-20."""
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / "Malawi"
    y3 = get_dataframe(str(data / "2016-17/Data/Panel/hh_mod_a_filt_16.dta"))
    y4 = get_dataframe(str(data / "2019-20/Data/Panel/hh_mod_a_filt_19.dta"))
    km = y4.dist_to_IHS3location.dropna()
    assert km.mod(1).eq(0).all() and not km.between(0, 5, inclusive="neither").any()
    both = y4[y4.dist_to_IHPS2016location.eq(0)].merge(
        y3[["y3_hhid", "dist_to_IHS3location"]], on="y3_hhid", suffixes=("", "_16"))
    out = both.dist_to_IHS3location_16
    then_1_to_5 = both.dist_to_IHS3location[out.gt(1) & out.le(5)]
    assert (len(then_1_to_5), int(then_1_to_5.eq(0).sum())) == (381, 362)
    # and the two covers contradict each other here: over 5 km out in 2016, then 0
    assert int((out.gt(5) & both.dist_to_IHS3location.eq(0)).sum()) == 72
