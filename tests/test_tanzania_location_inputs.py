"""GH #2622. Source checks for the opt-in Tanzania location lookup."""
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._.tanzania_location_inputs import location_inputs
from lsms_library.countries.Tanzania._.tanzania_residence import STATUS_KEY
from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root


CLUSTER = "cluster_features"
HOME = "household_residence"
WAVES = ("2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21")
CODES = ["RegionCode", "DistrictCode"]
NAMES = ["Region", "District", "ReportedRegion", "ReportedDistrict",
         "SourceRegion", "SourceDistrict"]
FLAGS = ["Preloaded", "AddressWithheld", "DistrictFromCode", "DistrictFromClusterId",
         "CodeNotTrusted", "CodesDisagree"]


def test_requires_the_correct_country_and_index_and_accepts_empty_residence():
    country = SimpleNamespace(name="Tanzania")
    empty = pd.DataFrame(index=pd.MultiIndex.from_arrays([[], []], names=["i", "t"]))
    got = location_inputs(country, HOME, empty)
    assert got.empty and got.index.names == ["i", "t"]
    assert got[CODES].dtypes.astype(str).tolist() == ["Int64", "Int64"]
    with pytest.raises(ValueError):
        location_inputs(country, CLUSTER, empty)
    with pytest.raises(ValueError):
        location_inputs(country, "sample", empty)
    with pytest.raises(ValueError):
        location_inputs(SimpleNamespace(name="Malawi"), HOME, empty)


@pytest.fixture(scope="module")
def country():
    return ll.Country("Tanzania")


@pytest.fixture(scope="module")
def results(country):
    out = {}
    for name in (CLUSTER, HOME):
        served = getattr(country, name)()
        info = location_inputs(country, name, served)
        same_keys = info.index.equals(served.index) and info.index.names == served.index.names
        assert same_keys and info.index.is_unique
        assert set(info) == set(CODES + NAMES + FLAGS)
        assert info[CODES].dtypes.astype(str).tolist() == ["Int64", "Int64"]
        assert info[FLAGS].dtypes.eq(bool).all()
        out[name] = info
    return out


@pytest.fixture(scope="module")
def covers():
    """Read the three released covers independently of the builders."""
    root = countries_root() / "Tanzania"
    tables = {}
    for name in ("2008-15/Data/upd4_hh_a.dta", "2019-20/Data/HH_SEC_A.dta",
                 "2020-21/Data/hh_sec_a.dta"):
        raw = get_dataframe(root / name, convert_categoricals=False, missing_codes=False)
        labels = get_dataframe(root / name)
        if name.startswith("2008-15/"):
            for n, wave in enumerate(WAVES[:4], 1):
                take = raw["round"].eq(n)
                tables[wave] = raw[take], labels[take], "r_hhid", "clusterid"
        elif name.startswith("2019-20/"):
            tables[WAVES[4]] = raw, labels, "sdd_hhid", "clusterid"
        else:
            tables[WAVES[5]] = raw, labels, "y5_hhid", "y5_cluster"
    return tables


def _same(left, right):
    # Neither a failed comparison nor a message needs to show individual records.
    x, y = left.reset_index(drop=True), right.reset_index(drop=True)
    if x.dtype == "Int64":
        y = y.astype("Int64")
    blanks = x.isna().ne(y.isna()).sum()
    changed = x.ne(y).fillna(False).sum()
    assert blanks == changed == 0


def _source(covers, wave, fields):
    raw, labels, hh, cluster = covers[wave]
    data = pd.DataFrame({"i": raw[hh].map(format_id), "v": raw[cluster].map(format_id)})
    for col, field in zip(("Region", "District"), fields):
        name = "ha_02_2" if field == "ha_02_1" else field
        data[col + "Code"] = raw[field]
        data["Reported" + col] = labels[name].astype("string").str.strip().replace("", pd.NA)
        data["Source" + col] = field
    return data


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_sampled_answers_on_the_original_winning_cover(country, results, covers, wave):
    fields = (("ha_01_1", "ha_02_1") if wave in WAVES[:4] else
              ("t0_region", "t0_district") if wave == "2019-20" else ("hh_a01_1", "hh_a02_1"))
    reports = _source(covers, wave, fields).drop_duplicates(["i", "v"])
    f = country[wave].grab_data(CLUSTER).reset_index()
    assert len(f) == (3265, 3465, 4023, 4129, 679, 2863)[WAVES.index(wave)]
    # Score only the original survey attributes. Sorting stably by score keeps
    # the original first row on every tie, including the disputed answers.
    f["score"] = f[["Region", "District", "Rural"]].notna().sum(axis=1)
    candidates = f[["v", "i", "score"]].merge(reports, on=["i", "v"], how="left",
                                               validate="one_to_one", sort=False)
    picked = candidates.sort_values("score", ascending=False, kind="stable").drop_duplicates("v")
    got = results[CLUSTER].xs(wave, level="t")
    chosen = picked.set_index("v").reindex(got.index)
    assert got[CODES].notna().all(axis=None)
    for col in CODES + NAMES[2:]:
        _same(got[col], chosen[col])
    counts = candidates.drop_duplicates(["v", *CODES]).groupby("v").size()
    _same(got.CodesDisagree, counts.reindex(got.index).gt(1))
    assert got.CodesDisagree.sum() == (0, 1, 1, 4, 35, 32)[WAVES.index(wave)]
    assert got.Preloaded.eq(wave == "2019-20").all()
    assert not got.AddressWithheld.any()


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES[1:])
def test_current_codes_follow_the_interviews_own_address(country, results, covers, wave):
    raw, _, hh, _ = covers[wave]
    fields = ("ha_01_1", "ha_02_1") if wave in WAVES[:4] else ("hh_a01_1", "hh_a02_1")
    source = _source(covers, wave, fields)
    source["AddressWithheld"] = False
    source["Preloaded"] = False
    places = CODES + NAMES[2:]
    if wave in WAVES[4:]:
        verified = raw.loc_info.eq(1)
        old = verified & raw.hh_a10.eq(1) & raw.hh_tracking_status.eq(2)
        if wave == "2019-20":
            use_frame = verified & raw.hh_tracking_status.eq(1)
            earlier = _source(covers, wave, ("t0_region", "t0_district"))
            source.loc[use_frame, places] = earlier.loc[use_frame, places]
            source["Preloaded"] = use_frame
            assert use_frame.sum() == 611 and old.sum() == 31
        else:
            assert (old & raw.tracking_class.eq(3)).sum() == 4
            old &= raw.tracking_class.isin([1, 2])
            assert old.sum() == 58
        source["AddressWithheld"] = old
        source.loc[old, places] = pd.NA

    # The registered status inputs already carry the panel walk, including
    # overlapping household identifiers in the two final UPD rounds.
    got = results[HOME].xs(wave, level="t")
    keys = country.derivation_inputs(STATUS_KEY, wave=wave).xs(wave, level="t")
    original = keys[hh].reindex(got.index).map(format_id)
    expected = source.drop_duplicates("i").set_index("i").reindex(original)
    for col in places + ["Preloaded", "AddressWithheld"]:
        _same(got[col], expected[col])
    assert got.loc[got.AddressWithheld, NAMES + CODES].isna().all(axis=None)
    assert not got[["CodesDisagree", "DistrictFromClusterId"]].any(axis=None)
    if wave == "2019-20":
        assert (got.RegionCode.notna() & got.DistrictCode.isna()).sum() == 1


@pytest.mark.requires_s3
def test_early_district_provenance_and_ordinary_spellings(results):
    sampled, home = results[CLUSTER], results[HOME]
    assert len(sampled) == 2387 and len(home) == 19168
    early = sampled[sampled.index.get_level_values("t").isin(WAVES[:2])]
    assert early.ReportedDistrict.isna().all()
    assert early.DistrictFromCode.sum() == 815
    assert early.DistrictFromClusterId.sum() == 2 and early.CodeNotTrusted.sum() == 3
    from_id = early[early.DistrictFromClusterId]
    assert from_id.DistrictCode.eq(2).all() and from_id.CodeNotTrusted.all()
    assert set(from_id.District) == {"Lushoto", "Namtumbo"}
    assert early.loc[early.District.isna(), "DistrictCode"].item() == 8
    arusha = early.RegionCode.eq(2) & early.DistrictCode.eq(3)
    assert arusha.sum() == 8 and early.loc[arusha, "District"].eq("Arusha").all()
    second = home.xs("2010-11", level="t")
    assert second.ReportedDistrict.isna().all() and second.DistrictFromCode.sum() == 3895
    assert second.District.isna().sum() == 29 and second.CodeNotTrusted.sum() == 16
    assert second[CODES].notna().all(axis=None)

    ordinary = countries_root() / "Tanzania/_/categorical_mapping.org"
    for col in ("Region", "District"):
        table = df_from_orgfile(ordinary, name=col)
        names = dict(zip(table["Original Label"], table["Preferred Label"]))
        for frame in results.values():
            recorded = frame["Reported" + col]
            y5 = frame.index.get_level_values("t") == "2020-21"
            expected = recorded.mask(y5, recorded.str.upper()).replace(names)
            keep = recorded.notna()
            _same(frame.loc[keep, col], expected[keep])


@pytest.mark.requires_s3
@pytest.mark.parametrize("table", [CLUSTER, HOME])
def test_wave_and_row_subsets_ignore_subsequent_renames(country, results, table):
    part = getattr(country, table)(waves=["2010-11", "2019-20"]).iloc[::-3].copy()
    for col in part:
        part[col] = pd.NA
    got = location_inputs(country, table, part)
    expected = results[table].reindex(part.index)
    same = got.equals(expected)
    assert same
    with pytest.raises(ValueError):
        location_inputs(country, table, pd.concat([part, part]))
