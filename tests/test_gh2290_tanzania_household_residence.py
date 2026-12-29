"""GH #2290: Tanzania, whether a household is recorded where it was, and where it lives.

The status compares the household the form calls original with its own previous round.
Nothing here may be decided by a match of ids, clusters or districts.
"""
from __future__ import annotations

import itertools
import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_residence as tza
from lsms_library.derivations import records_for
from lsms_library.paths import countries_root

SAME, NEW, UNKNOWN, NONE = "same location", "new location", "unknown", "not applicable"
WAVES = ["2010-11", "2012-13", "2014-15", "2019-20", "2020-21"]
COUNTS = {
    ("2010-11", "panel"): {SAME: 2699, NEW: 402, UNKNOWN: 23, NONE: 800},
    ("2012-13", "panel"): {SAME: 3111, NEW: 532, UNKNOWN: 16, NONE: 1351},
    ("2014-15", "extended"): {SAME: 614, NEW: 120, UNKNOWN: 10, NONE: 245},
    ("2014-15", "refresh"): {NONE: 3352},
    ("2019-20", "extended"): {SAME: 611, NEW: 148, UNKNOWN: 99, NONE: 326},
    ("2020-21", "refresh"): {SAME: 1754, NEW: 504, UNKNOWN: 768, NONE: 1138},
    ("2020-21", "booster"): {NONE: 545},
}


# --- the rule, on invented households ----------------------------------------

def _status(wave, rows, previous=None):
    answers = pd.DataFrame(rows, columns=tza.QUESTIONS[wave])
    previous = previous or [f"h{n}" for n in range(len(rows))]
    return tza.derive_residence_status(answers, pd.Series(previous, dtype="string"), wave)


def test_two_answers_that_disagree_are_unknown():
    got = _status("2019-20", [(1, 1, 1), (1, 1, 2), (1, 2, 1), (1, 2, 2), (2, -1, -1)])
    assert got.ResidenceStatus.tolist() == [SAME, UNKNOWN, UNKNOWN, NEW, NONE]
    assert got.ResidenceBasis.tolist()[1:3] == [
        "original location, address re-entered", "new location, address verified"]


def test_same_location_needs_every_answer_in_2020_21():
    for combination, (_, status, _) in tza.ANSWERS["2020-21"].items():
        assert (status == SAME) == (combination == (1, 1, 1, 1))


def test_the_two_statements_on_original_or_split_off_must_agree():
    for (orig, cls, *_), (household, status, _) in tza.ANSWERS["2020-21"].items():
        if cls == 6:
            assert (household, status) == ("new sample", NONE)
        elif (orig == 1) != (cls in (1, 2, 3)):
            assert (household, status) == ("unclear", UNKNOWN)
        else:
            assert household == {1: "original", 2: "split-off"}[orig]


def test_two_rows_claiming_one_household_are_not_decided():
    got = _status("2012-13", [(1, 1), (1, 2), (1, 1), (2, 1)], ["a", "a", "b", "b"])
    assert got.ResidenceStatus.tolist() == [UNKNOWN, UNKNOWN, SAME, NONE]
    assert got.HouseholdStatus.tolist() == ["original"] * 3 + ["split-off"]
    # A row whose two answers conflict (class 4) still claims the household.
    got = _status("2020-21", [(1, 1, 1, 1), (1, 4, -1, 1)], ["a", "a"])
    assert got.ResidenceStatus.tolist() == [UNKNOWN, UNKNOWN]
    assert got.ResidenceBasis.tolist() == ["several original households", tza.CONFLICT]


def test_an_answer_nobody_reviewed_stops_the_build():
    assert tza.TanzaniaResidenceError.__bases__ == (Exception,)
    with pytest.raises(tza.TanzaniaResidenceError, match="not reviewed"):
        _status("2019-20", [(1, 3, 1)])          # "not found": no household has it
    with pytest.raises(tza.TanzaniaResidenceError, match="names no previous"):
        _status("2012-13", [(1, 1)], [pd.NA])


def test_a_new_location_with_the_old_address_verified_gets_no_address():
    frame = pd.DataFrame({
        "hh_a10": [1, 1, 1, 2], "hh_tracking_status": [1, 2, 2, None],
        "loc_info": [1, 1, 2, None],
        "t0_region": ["A", "A", "A", ""], "t0_district": ["a", "a", "a", ""],
        "hh_a01_1": ["", "", "B", "C"], "hh_a02_1": ["", "", "b", "c"]})
    address, verified = tza.derive_current_address(frame)
    assert address.Region.fillna("-").tolist() == ["A", "-", "B", "C"]
    assert address.District.fillna("-").tolist() == ["a", "-", "b", "c"]
    assert verified.tolist() == [True, False, False, False]
    assert tza.derive_old_address_only(frame).tolist() == [False, True, False, False]


def test_tracking_at_a_distance_keeps_the_verified_address():
    wave = "2020-21"
    rows = [(1, 1, 2, 1), (1, 2, 2, 1), (1, 3, 2, 1), (1, 1, 2, 2),
            (1, 2, 1, 1), (2, 1, 2, 1), (1, 4, 2, 1), (2, 4, 2, 1)]
    answers = pd.DataFrame(rows, columns=tza.QUESTIONS[wave])
    assert tza.derive_old_address_only(answers).tolist() == [
        True, True, False, False, False, False, False, False]
    assert _status(wave, rows).ResidenceStatus.tolist() == [
        UNKNOWN, NEW, NEW, NEW, UNKNOWN, UNKNOWN, UNKNOWN, NONE]


def test_district_code_uses_the_households_own_cell():
    names = {41: "LUSHOTO", 42: "KOROGWE"}
    got = tza.derive_district_name(
        pd.Series([4.0, 4, 4, 4]), pd.Series([1.0, 2, 9, 2]),
        pd.Series(["4215001", "4115001", "4115001", "4115002"]), names)
    assert got.fillna("-").tolist() == ["LUSHOTO", "KOROGWE", "-", "-"]
    from lsms_library.countries.Tanzania._._upd_district import UPD_DISTRICT_DIGIT_CLUSTERS
    assert tza.CODE_NOT_TRUSTED == UPD_DISTRICT_DIGIT_CLUSTERS


def test_the_distance_has_two_bands():
    got = tza.derive_distance_band(pd.Series([0.0, 5, 80, None]))
    assert got.tolist() == ["under 5 km", "5 km or more", "5 km or more", "unrecorded"]
    for km in (-1.0, 0.4, 4.9):
        with pytest.raises(tza.TanzaniaResidenceError, match="between 0 and 5"):
            tza.derive_distance_band(pd.Series([0.0, km]))


# --- configuration -----------------------------------------------------------

def test_every_label_is_in_the_shared_vocabulary():
    info = yaml.safe_load((countries_root().parent / "data_info.yml").read_text())
    columns = info["Columns"]["household_residence"]
    served = list(itertools.chain.from_iterable(t.values() for t in tza.ANSWERS.values()))
    assert {s[0] for s in served} == set(columns["HouseholdStatus"]["spellings"])
    assert {s[1] for s in served} == set(columns["ResidenceStatus"]["spellings"])
    assert {arm for _, arm in COUNTS} <= set(columns["Arm"]["spellings"])
    scheme = ll.Country("Tanzania", preload_panel_ids=False).resources
    assert scheme["Logical Table Waves"]["household_residence"] == WAVES == list(tza.ANSWERS)
    table = set(scheme["Data Scheme"]["household_residence"]) - {"index", "materialize"}
    assert table <= set(columns)
    assert not [c for c in table if "ward" in c.lower() or "itude" in c]


def test_the_registry_says_what_the_words_do_not_claim():
    info = yaml.safe_load((countries_root().parent / "data_info.yml").read_text())
    notes = {c: " ".join(v.get("note", "").split())
             for c, v in info["Columns"]["household_residence"].items()}
    assert "does not prove that the household never left" in notes["ResidenceStatus"]
    assert "panel id `i` follows the former household head" in notes["ResidenceStatus"]
    # GH #2290: one name, one meaning.  cluster_features' names are the sampled cluster's.
    assert not {"Region", "District"} & set(notes)
    assert "`cluster_features.Region` describes the cluster" in notes["ResidenceRegion"]
    assert "sampled cluster's" in notes["ResidenceDistrict"]
    assert "always 2010-11 in Malawi" in notes["BaselineWave"]


# --- the released covers and the served table --------------------------------

def _quiet(call):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return call()


@pytest.fixture(scope="module")
def country():
    return ll.Country("Tanzania")


@pytest.fixture(scope="module")
def served(country):
    return _quiet(country.household_residence).reorder_levels(["t", "i"])


@pytest.fixture(scope="module")
def sample(country):
    return _quiet(country.sample).reorder_levels(["t", "i"])


@pytest.mark.requires_s3
def test_counts_by_wave_and_sample(served):
    got = {k: d.ResidenceStatus.value_counts().to_dict()
           for k, d in served.groupby(["t", "Arm"])}
    assert got == COUNTS and len(served) == 19168
    unknown = served[served.ResidenceStatus.eq(UNKNOWN)]
    basis = unknown.loc["2020-21"].ResidenceBasis.replace(
        "no usable answer", "several original households")
    assert basis.value_counts().to_dict() == {
        "original location, address re-entered": 468, "new location, address verified": 55,
        "tracked household, original location": 48, tza.CONFLICT: 187,
        "several original households": 10}


@pytest.mark.requires_s3
def test_every_interviewed_household_and_no_cluster(served, sample):
    assert served.index.is_unique and "v" not in served.columns
    later = sample[sample.index.get_level_values("t") != "2008-09"]
    assert set(served.index) == set(later.index)


@pytest.mark.requires_s3
def test_baseline_wave(served):
    pairs = {w: set(s) for w, s in served.BaselineWave.fillna("").groupby(level="t")}
    assert pairs == {"2010-11": {"2008-09"}, "2012-13": {"2010-11"},
                     "2014-15": {"2012-13", ""}, "2019-20": {"2014-15"},
                     "2020-21": {"2014-15", ""}}
    assert (served.BaselineWave.isna().tolist()
            == served.HouseholdStatus.eq("new sample").tolist())


@pytest.mark.requires_s3
def test_the_current_place_is_not_the_clusters(country, served, sample):
    cluster = _quiet(country.cluster_features).reset_index()[["t", "v", "Region", "District"]]
    d = served.join(sample["v"]).reset_index().merge(
        cluster, on=["t", "v"], how="left")
    # Four 2012-13 write-ins now match the sampled district (#2608).
    for column, expected in (("Region", [245, 565, 162, 102, 351]),
                             ("District", [446, 1001, 293, 302, 655])):
        own = f"Residence{column}"
        both = d[[own, column]].notna().all(axis=1)
        differ = both & d[own].astype(str).ne(d[column].astype(str))
        assert differ.groupby(d.t).sum().tolist() == expected, column
    assert served.ResidenceRegion.isna().groupby(level="t").sum().tolist() == [0, 0, 0, 31, 58]
    assert served.ResidenceDistrict.isna().groupby(level="t").sum().tolist() == [29, 0, 0, 32, 58]


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", ["2019-20", "2020-21"])
def test_old_addresses_are_withheld_independently_of_status(country, served, wave):
    raw = _quiet(lambda: country.derivation_inputs(tza.OLD_ADDRESS_KEY, wave=wave))
    d = served.loc[wave]
    raw = raw.xs(wave, level="t")
    assert raw.index.is_unique and set(raw.index) == set(d.index)
    raw = raw.loc[d.index]
    verified = raw.hh_a10.eq(1) & raw.hh_tracking_status.eq(2) & raw.loc_info.eq(1)
    place = d[["ResidenceRegion", "ResidenceDistrict"]]
    if wave == "2019-20":
        withheld = verified
        assert d.loc[withheld].ResidenceStatus.value_counts().to_dict() == {UNKNOWN: 31}
        preloaded = d.Derivation.str.contains(tza.ADDRESS_KEY, regex=False, na=False)
        assert preloaded.sum() == 611 and not preloaded[withheld].any()
    else:
        assert raw.loc[verified].tracking_class.value_counts().to_dict() == {1: 55, 2: 3, 3: 4}
        withheld = verified & raw.tracking_class.isin([1, 2])
        assert d.loc[verified & raw.tracking_class.eq(1)].ResidenceStatus.eq(UNKNOWN).all()
        assert d.loc[verified & raw.tracking_class.isin([2, 3])].ResidenceStatus.eq(NEW).all()
        assert place[verified & raw.tracking_class.eq(3)].notna().all(axis=None)
    stamped = d.Derivation.str.contains(tza.OLD_ADDRESS_KEY, regex=False, na=False)
    assert stamped.tolist() == withheld.tolist() == place.isna().all(axis=1).tolist()
    assert d.loc[withheld].Derivation.str.contains(tza.STATUS_KEY, regex=False, na=False).all()


@pytest.mark.requires_s3
def test_round_2_district_code_evidence_uses_only_named_households(country, served):
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / "Tanzania/2008-15/Data/upd4_hh_a.dta"
    cover = get_dataframe(str(path), convert_categoricals=False, missing_codes=False)
    cover = cover.drop_duplicates(["round", "r_hhid"])
    # The form may name a previous household more than once, before the status rule.
    ids = _quiet(lambda: country.derivation_inputs(tza.STATUS_KEY, wave="2010-11"))
    named = served.loc["2010-11"].ResidenceDistrict.dropna().index
    r2 = ids.xs("2010-11", level="t").loc[named, "r_hhid"]
    before = cover[cover["round"].eq(2) & cover.r_hhid.isin(r2)].set_index("r_hhid")
    later = cover[cover["round"].eq(3) & cover.ha_10.eq(1) & cover.ha_11.eq(1)
                  & cover.ha_09.isin(before.index)]
    assert (len(before), len(later), later.ha_09.nunique()) == (3895, 3098, 3096)
    codes = ["ha_01_1", "ha_02_1"]
    assert (later[codes].to_numpy() == before.loc[later.ha_09, codes].to_numpy()).all(
        axis=1).sum() == 3077


@pytest.mark.requires_s3
def test_the_2010_11_distance(served):
    d = served.loc["2010-11"]
    assert d.BaselineDistance.value_counts().to_dict() == {
        "under 5 km": 3497, "5 km or more": 420, "unrecorded": 7}
    # The reason 0 is not "did not move": 334 households the cover records at a new
    # location, 7 of them served `unknown` because two rows claim one earlier household.
    assert int((d.ResidenceBasis.eq("in new location")
                & d.BaselineDistance.eq("under 5 km")).sum()) == 327
    assert served.drop("2010-11", level="t").BaselineDistance.isna().all()


@pytest.mark.requires_s3
def test_the_two_places_use_the_countrys_label_tables(country, served):
    """The read path labels a column only by a table of its own name; the build does it."""
    for column in ("Region", "District"):
        table = country.categorical_mapping[column]
        names = set(served[f"Residence{column}"].dropna())
        assert not names & (set(table["Original Label"]) - set(table["Preferred Label"]))


@pytest.mark.requires_s3
def test_mjini_region_has_one_spelling_across_waves(country, served):
    name = "Mjini/Magharibi Unguja"
    cluster = _quiet(country.cluster_features)
    for region, counts in [(cluster.Region, [26, 26, 26, 40, 6, 41]),
                           (served.ResidenceRegion, [224, 242, 305, 54, 361])]:
        assert not region.eq(name.upper()).any()
        assert region.eq(name).groupby(level="t").sum().tolist() == counts


@pytest.mark.requires_s3
def test_market_is_the_clusters_region_not_the_households(country, served):
    d = _quiet(lambda: country.household_residence(waves=["2012-13"], market="Region"))
    assert len(d) == 5010 and "m" in d.index.names and "Region" not in d.columns
    m = d.index.get_level_values("m").astype(str)
    assert int((m != d.ResidenceRegion.astype(str)).sum()) == 565
    assert (m == "Mjini/Magharibi Unguja").sum() == 259
    assert "MJINI/MAGHARIBI UNGUJA" not in m
    # GH #2591 adds explicit household markets alongside the cluster's Region.
    region = served.ResidenceRegion.astype("string")
    pair = region + " / " + served.ResidenceDistrict.astype("string")
    for market, expected in [("ResidenceRegion", region), ("ResidenceDistrict", pair)]:
        current = _quiet(lambda: country.household_residence(market=market))
        assert current.droplevel("m").reorder_levels(["t", "i"]).equals(served)
        labels = pd.Series(current.index.get_level_values("m"), index=served.index,
                           dtype="string")
        assert labels.equals(expected)


@pytest.mark.requires_s3
def test_the_forms_previous_id_finds_the_households_the_panel_id_does_not(
        country, served, sample):
    stay = served.loc["2020-21"].query("ResidenceStatus == 'same location'")
    before = set(sample.loc["2014-15"].index)
    assert (len(stay), int(stay.index.isin(before).sum())) == (1754, 1723)
    raw = _quiet(lambda: country.derivation_inputs(tza.STATUS_KEY, wave="2020-21"))
    raw = raw.reset_index().set_index("i")
    assert set(raw.index) == set(served.loc["2020-21"].index)
    previous = raw.y4_hhid.loc[stay.index]
    from lsms_library.local_tools import get_dataframe
    cover = get_dataframe(str(countries_root() / "Tanzania/2008-15/Data/NPS-R4/hh_sec_a.dta"))
    assert previous.isin(set(cover.y4_hhid)).all() and previous.is_unique


@pytest.mark.requires_s3
def test_how_many_that_stayed_have_an_id_of_the_previous_round(served, sample):
    """CONTENTS.org has the table: 2 of these 8,537 are another household's id."""
    stay = served[served.ResidenceStatus.eq(SAME)]
    found = {}
    for t, rows in stay.groupby(level="t"):
        (base,) = set(rows.BaselineWave)
        found[t] = int(rows.index.get_level_values("i").isin(sample.loc[base].index).sum())
    assert found == {"2010-11": 2616, "2012-13": 3000, "2014-15": 592,
                     "2019-20": 606, "2020-21": 1723}


@pytest.mark.requires_s3
@pytest.mark.parametrize("name", ["STATUS_KEY", "ADDRESS_KEY", "OLD_ADDRESS_KEY", "DISTRICT_KEY",
                                  "DISTANCE_KEY"])
def test_each_key_and_its_inputs(country, served, name):
    key = getattr(tza, name)
    record = records_for("Tanzania", "household_residence")[key]
    rows = served[served.Derivation.str.contains(key, regex=False).fillna(False)]
    assert set(rows.index.get_level_values("t")) == set(record.waves)
    for wave, d in rows.groupby(level="t"):
        got = _quiet(lambda: country.derivation_inputs(key, wave=wave)).reset_index()
        assert set(d.index.get_level_values("i")) <= set(got.i)
        assert not [c for c in got if "ward" in c.lower() or "name" in c.lower()]


#: Every column a registered key may return.  A new one must be reviewed here: the covers
#: also hold ward and place-name fields, which are not served.
ROUND = {"r_hhid", "ha_09", "ha_10", "ha_11"}
INPUTS = {
    "status-from-several-answers": {
        "2010-11": ROUND, "2012-13": ROUND, "2014-15": ROUND,
        "2019-20": {"sdd_hhid", "y4_hhid", "hh_a10", "hh_tracking_status", "loc_info"},
        "2020-21": {"y5_hhid", "y4_hhid", "hh_a10", "tracking_class",
                    "hh_tracking_status", "loc_info"}},
    "verified-2014-15-address": {
        "2019-20": {"t0_region", "t0_district", "hh_a01_1", "hh_a02_1",
                    "hh_tracking_status", "loc_info"}},
    "old-address-withheld": {
        "2019-20": {"hh_a10", "hh_tracking_status", "loc_info", "t0_region", "t0_district",
                    "hh_a01_1", "hh_a02_1"},
        "2020-21": {"hh_a10", "tracking_class", "hh_tracking_status", "loc_info",
                    "hh_a01_1", "hh_a02_1"}},
    "district-name-from-round-3": {"2010-11": {"ha_01_1", "ha_02_1", "clusterid"}},
    "baseline-distance-band": {"2010-11": {"dist_Y1Y2"}},
}


@pytest.mark.requires_s3
def test_the_inputs_return_these_columns_and_no_others(country):
    for key, record in records_for("Tanzania", "household_residence").items():
        if not key.startswith("Tanzania::household_residence::"):
            continue
        expected = INPUTS[key.rsplit("::", 1)[1]]
        assert set(record.waves) == set(expected)
        for wave, columns in expected.items():
            got = _quiet(lambda: country.derivation_inputs(key, wave=wave)).reset_index()
            assert set(got) - {"t", "i"} == columns, (key, wave)


@pytest.mark.requires_s3
def test_feature_with_malawi(served):
    d = _quiet(lambda: ll.Feature("household_residence")(["Malawi", "Tanzania"]))
    ours = d.xs("Tanzania", level="country").reorder_levels(["t", "i"]).sort_index()
    base = served.sort_index()
    assert ours.index.equals(base.index)
    for column in base:
        assert ours[column].fillna("").tolist() == base[column].fillna("").tolist(), column
    malawi = d.xs("Malawi", level="country")
    assert set(malawi.index.get_level_values("t")) == {"2013-14", "2016-17", "2019-20"}
    # blank, not `unknown`: Malawi does not say
    assert malawi[["ResidenceStatus", "HouseholdStatus", "ResidenceRegion"]].isna().all(axis=None)
    assert set(malawi.BaselineWave.dropna()) == {"2010-11"}


@pytest.mark.requires_s3
def test_one_wave_and_the_first_round(country, served):
    one = _quiet(lambda: country.household_residence(waves=["2019-20"]))
    assert len(one) == 1184 and set(one.index.get_level_values("t")) == {"2019-20"}
    first = _quiet(lambda: country.household_residence(waves=["2008-09"]))
    assert first.empty
