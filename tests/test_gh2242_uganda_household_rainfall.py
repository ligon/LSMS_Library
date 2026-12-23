"""GH #2242, #2240, #2236: Uganda's household rainfall and released-point facts.

The design and the counts tested here are in ``SkunkWorks/household_geovariables.org``.
Failure messages carry counts only: no household id and no coordinate.
"""
from __future__ import annotations

import re
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import household_rainfall as hr
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.derivations import records_for
from lsms_library.paths import countries_root

WAVES = ("2009-10", "2010-11", "2011-12")
YEAR = {"2009-10": 2009, "2010-11": 2010, "2011-12": 2011}
KEY = "Uganda::cluster_features::point-from-2009-10"
QUARTER, SECOND = "wettest quarter", "second-season wettest quarter"
#: households in the file, of them bimodal, and with no regime (and no rainfall)
FILE = {"2009-10": (2975, 2213, 24), "2010-11": (2716, 1965, 47), "2011-12": (2850, 2002, 92)}
#: household offset, enumeration-area offset, no fix (issue 2240)
OFFSETS = {"2009-10": (285, 2666, 24), "2010-11": (247, 2424, 45), "2011-12": (335, 2426, 89)}
NAME = {"2009-10": "UNPS_Geovars_0910.dta", "2010-11": "UNPS_Geovars_1011.dta",
        "2011-12": "UNPS_Geovars_1112.dta"}
COORDINATE = re.compile(r"(^|_)(lat|lon|gps)|latitude|longitude|coord", re.I)


def _scheme():
    return ll.Country("Uganda", preload_panel_ids=False).resources["Data Scheme"]


def _yaml(*parts):
    return yaml.safe_load((countries_root().joinpath(*parts)).read_text())


# --- the melt and the hooks, on invented rows --------------------------------

def _wide(year=2010, wave="2010-11"):
    """Four households: bimodal, unimodal, no fix, and a bimodal one with one blank."""
    rows = {
        "rf_regime": ["bimodal", "unimodal", "", "bimodal"],
        "anntot_avg": [1000, 900, np.nan, 1010], "wetQ_avg": [400, 500, np.nan, 410],
        "wetQ_avgstart": [7, 20, np.nan, 8], "wetQ2_avg": [300, np.nan, np.nan, 310],
        "wetQ2_avgstart": [25, np.nan, np.nan, 26], f"anntot_{year}": [1100, 950, np.nan, np.nan],
        f"wetQ_{year}": [420, 510, np.nan, 430], f"wetQstart_{year}": [6, 21, np.nan, 7],
        f"wetQ2_{year}": [320, np.nan, np.nan, 330], f"wetQ2start_{year}": [24, np.nan, np.nan, 25]}
    index = pd.MultiIndex.from_product([[wave], ["a", "b", "c", "d"]], names=["t", "i"])
    return pd.DataFrame(rows, index=index)


def test_the_three_absences_stay_apart():
    out = ug.household_rainfall(_wide())
    assert out.index.names == ["t", "i", "Period", "Window"] and out.index.is_unique
    assert out.groupby(level="i").size().to_dict() == {"a": 6, "b": 4, "c": 4, "d": 6}
    # a blank in the file is a row, beside its filled neighbours
    blank = out.loc[("2010-11", "d", "2010-01/2010-12", "year")]
    assert pd.isna(blank.Rainfall) and blank.RainfallRegime == "bimodal"
    assert out.xs("d", level="i").Rainfall.notna().sum() == 5
    # a season the regime does not have is no row; nor is one nobody established
    assert SECOND not in out.xs("b", level="i").index.get_level_values("Window")
    assert SECOND not in out.xs("c", level="i").index.get_level_values("Window")
    # no regime: the quarter's window is unknown, the year's is not
    c = out.xs("c", level="i")
    assert c.Rainfall.isna().all() and c.RainfallRegime.isna().all()
    assert c.xs(QUARTER, level="Window").SearchWindow.isna().all()
    assert set(c.xs("year", level="Window").SearchWindow) == {"Jan-Dec"}


def test_amounts_starts_and_windows_come_from_their_own_fields():
    out = ug.household_rainfall(_wide()).xs(("2010-11", "a"))
    got = {k: (r.SourceField, float(r.Rainfall), None if pd.isna(r.StartDekad) else int(r.StartDekad),
               r.SearchWindow) for k, r in out.iterrows()}
    assert got == {
        ("average", "year"): ("anntot_avg", 1000, None, "Jan-Dec"),
        ("average", QUARTER): ("wetQ_avg", 400, 7, "Jan-Jun"),
        ("average", SECOND): ("wetQ2_avg", 300, 25, "Jul-Dec"),
        ("2010-01/2010-12", "year"): ("anntot_2010", 1100, None, "Jan-Dec"),
        ("2010-01/2010-12", QUARTER): ("wetQ_2010", 420, 6, "Jan-Jun"),
        ("2010-01/2010-12", SECOND): ("wetQ2_2010", 320, 24, "Jul-Dec")}
    assert set(ug.household_rainfall(_wide()).xs(("2010-11", "b")).xs(
        QUARTER, level="Window").SearchWindow) == {"Jan-Dec"}


def test_what_the_guide_states_is_on_its_own_rows():
    out = ug.household_rainfall(_wide())
    average = out.index.get_level_values("Period") == hr.AVERAGE
    assert set(out.NormalPeriod[average]) == {"2001-2010"} and out.NormalPeriod[~average].isna().all()
    assert set(out.LocationBasis) == {"unmodified household location"}
    first = ug.household_rainfall(_wide(2009, "2009-10"))      # its guide is not held
    assert set(first.LocationBasis) == {"not stated"}
    assert first.Product.isna().all() and first.NormalPeriod.isna().all()


@pytest.mark.parametrize("change, message", [
    (lambda d: d.assign(wetQ2_2010=[320, 1, np.nan, 330]), "declared not to exist"),
    (lambda d: d.assign(wetQ2start_2010=[24, 1, np.nan, 25]), "declared not to exist"),
    (lambda d: d.assign(wetQstart_2010=[0, 21, np.nan, 7]), "dekads 1-36"),
    (lambda d: d.assign(wetQstart_2010=[37, 21, np.nan, 7]), "dekads 1-36"),
    (lambda d: d.assign(wetQstart_2010=[6.5, 21, np.nan, 7]), "dekads 1-36"),
    (lambda d: d.assign(anntot_2010=[-1, 1, 1, 1]), "negative"),
    (lambda d: d.assign(rf_regime=["bimodal", "trimodal", "", "bimodal"]), "undeclared regime"),
    (lambda d: d.drop(columns="wetQ_2010"), "fields differ"),
    (lambda d: d.assign(lat_mod=1.0), "fields differ"),
    (lambda d: pd.concat([d, d.iloc[[0]]]), "repeated"),
])
def test_a_file_that_breaks_the_declaration_is_refused(change, message):
    with pytest.raises(hr.HouseholdRainfallError, match=message):
        ug.household_rainfall(change(_wide()))


@pytest.mark.parametrize("change", [
    dict(period="2010"), dict(period="2010-01/2011-12"), dict(window="quarter"),
    dict(search="Jan-Mar"), dict(start=None), dict(window="year")])
def test_a_series_outside_the_vocabulary_is_refused(change):
    good = hr.RainfallSeries("wetQ_2010", "wetQstart_2010", "2009-07/2010-06", QUARTER, "Jul-Jun")
    hr._check_series([good], None)
    with pytest.raises(hr.HouseholdRainfallError):
        hr._check_series([good._replace(**change)], None)


def test_two_weather_years_on_one_interview():
    """Malawi's shape, which `(t, i)` could not hold; no regime, a July clock."""
    df = pd.DataFrame({"h2009": [800.0], "h2010": [900.0]},
                      index=pd.MultiIndex.from_tuples([("w", "a")], names=["t", "i"]))
    out = hr.melt_rainfall(
        df, [hr.RainfallSeries("h2009", None, "2009-07/2010-06", "year", "Jul-Jun"),
             hr.RainfallSeries("h2010", None, "2010-07/2011-06", "year", "Jul-Jun")],
        member="1/x.dta", location_basis="not stated", clock_start="July")
    assert out.Rainfall.tolist() == [800, 900] and "RainfallRegime" not in out


def test_an_error_is_not_read_as_a_failed_build():
    for error in (hr.HouseholdRainfallError, ug.GeovariablesError):
        assert error.__bases__ == (Exception,)


def _released(**change):
    data = {"source": ["Household", "EA", pd.NA], "nogps": [np.nan, np.nan, 1.0]} | change
    return pd.DataFrame(data, index=pd.MultiIndex.from_product(
        [["2011-12"], ["a", "b", "c"]], names=["t", "i"]))


def test_offset_basis_and_point_status():
    out = ug.household_geovariables(_released())
    assert out.OffsetBasis.fillna("-").tolist() == ["household", "enumeration area", "-"]
    assert out.PointStatus.tolist() == ["released", "released", "no GPS fix"]
    assert set(out.SourceMember) == {"2059/UNPS_Geovars_1112.dta"}


@pytest.mark.parametrize("change", [
    dict(source=["Household", "EA", "EA"]), dict(source=["Household", pd.NA, pd.NA]),
    dict(source=["Household", "Parish", pd.NA]), dict(nogps=[np.nan, np.nan, 2.0])])
def test_offset_and_missing_fix_must_agree(change):
    with pytest.raises(ug.GeovariablesError):
        ug.household_geovariables(_released(**change))


def test_nothing_is_built_under_2005_06():
    frame = _wide(2009, "2005-06")
    for hook in (ug.household_rainfall, ug.household_geovariables):
        with pytest.raises(ug.GeovariablesError, match="not declared"):
            hook(frame)


def _clusters(t="2005-06", **extra):
    return pd.DataFrame({"Latitude": [1.0, np.nan], "Longitude": [2.0, np.nan]} | extra,
                        index=pd.MultiIndex.from_product([[t], ["x", "y"]], names=["t", "v"]))


def test_only_a_row_serving_a_borrowed_point_is_keyed():
    before = _clusters()
    out = ug.derive_borrowed_cluster_point(before)
    assert out.Derivation.fillna("-").tolist() == [KEY, "-"]
    pd.testing.assert_frame_equal(out.drop(columns="Derivation"), before)
    pd.testing.assert_frame_equal(ug.derive_borrowed_cluster_point(_clusters("2009-10")),
                                  _clusters("2009-10"))
    held = "Uganda::cluster_features::unlocated-identity"
    both = ug.derive_borrowed_cluster_point(_clusters(Derivation=[held, held])).Derivation
    assert both.tolist() == [f"{KEY}+{held}", held]


# --- configuration -----------------------------------------------------------

def test_no_coordinate_is_read_or_declared():
    scheme = _scheme()
    for table in ("household_rainfall", "household_geovariables"):
        assert not [c for c in scheme[table] if COORDINATE.search(c)]
        for wave in WAVES:
            block = _yaml("Uganda", wave, "_", "data_info.yml")[table]
            assert block["file"] == f"../Data/{NAME[wave]}"
            assert not [v for v in block["myvars"].values() if COORDINATE.search(v)]
        assert table not in _yaml("Uganda", "2005-06", "_", "data_info.yml")


def test_canonical_vocabularies_are_the_builds():
    info = yaml.safe_load((countries_root().parent / "data_info.yml").read_text())
    columns = info["Columns"]["household_rainfall"]
    spelled = {c: tuple(columns[c]["spellings"]) for c in columns if "spellings" in columns[c]}
    assert spelled == {"ClockStart": hr.CLOCK_STARTS, "SearchWindow": hr.SEARCH_WINDOWS,
                       "LocationBasis": hr.LOCATION_BASES}
    released = info["Columns"]["household_geovariables"]
    assert set(released["OffsetBasis"]["spellings"]) == set(ug._OFFSET_BASIS.values())
    assert set(released["PointStatus"]["spellings"]) == {"released", "no GPS fix"}
    assert info["Index Info"]["index_info"]["household_rainfall"] == "(t, i, Period, Window)"
    scheme = _scheme()["household_rainfall"]
    assert set(scheme) - {"index"} == set(columns)


def test_the_key_is_registered_for_2005_06_alone():
    record = records_for("Uganda", "cluster_features")[KEY]
    assert list(record.waves) == ["2005-06"] and list(record.columns) == ["Latitude", "Longitude"]
    assert set(ug._BORROWED_POINT_FILES) == {"2005-06"}


# --- the released files and the served tables --------------------------------

def _raw(wave, name=None):
    from lsms_library.local_tools import get_dataframe
    d = get_dataframe(str(countries_root() / "Uganda" / wave / "Data" / (name or NAME[wave])))
    return d.assign(i=d["HHID"].map(ug.format_id)).set_index("i")


@pytest.fixture(scope="module")
def uganda():
    c, cache = ll.Country("Uganda"), {}

    def get(table):
        if table not in cache:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                cache[table] = getattr(c, table)()
        return cache[table]
    return get


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_period_clock_and_search_are_what_the_labels_say(wave):
    from lsms_library.data_access import get_data_file
    with pd.io.stata.StataReader(str(get_data_file(f"Uganda/{wave}/Data/{NAME[wave]}"))) as r:
        labels = r.variable_labels()
    year = YEAR[wave]
    for s in ug.RAINFALL_RELEASES[wave][0]:
        text = labels[s.rainfall]
        assert "mm" in text or s.window == SECOND        # that average's label omits the unit
        assert ("Avg" in text) == (s.period == "average")
        if s.period != "average":
            assert s.period == f"{year}-01/{year}-12" and str(year) in text
        if s.window == "year":
            assert "12-month total" in text and "Jan-Dec" in text and s.search == "Jan-Dec"
            continue
        assert "wettest quarter" in text and "dekads" in labels[s.start]
        if s.window == QUARTER:
            assert "Jan-Dec" in text and "Jan-Jun for bimodal" in text
            assert s.search == {"bimodal": "Jan-Jun", "unimodal": "Jan-Dec"}
            assert re.search(r"first week of January( \d{4})? = 1", labels[s.start])
        else:
            assert "second growing season" in text and "bimodal only" in text
            assert s.regimes == ("bimodal",) and s.search == "Jul-Dec"
    assert labels["rf_regime"].startswith("District-level assignment")


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_every_released_amount_is_served_once_and_unchanged(uganda, wave):
    raw, served = _raw(wave), uganda("household_rainfall").xs(wave, level="t")
    households, bimodal, blank = FILE[wave]
    assert len(raw) == households and raw.index.is_unique
    # 4 rows a household, 2 more for a bimodal one; before and after id mapping
    assert len(served) == 4 * households + 2 * bimodal
    assert served.index.get_level_values("i").nunique() == households
    assert int(served.xs("year", level="Window").Rainfall.isna().sum()) == 2 * blank
    walk = (ll.Country("Uganda").updated_ids or {}).get(wave, {})
    raw.index = raw.index.map(lambda x: walk.get(x, x))
    for s in ug.RAINFALL_RELEASES[wave][0]:
        rows = served.xs((s.period, s.window), level=("Period", "Window"))
        assert set(rows.SourceField) == {s.rainfall}
        want = raw.loc[rows.index]
        np.testing.assert_array_equal(rows.Rainfall.astype(float), want[s.rainfall].astype(float))
        if s.start:
            np.testing.assert_array_equal(rows.StartDekad.astype(float), want[s.start].astype(float))
            assert rows.StartDekad.dropna().between(1, 36).all()
        else:
            assert rows.StartDekad.isna().all()
        missing = raw.index.difference(rows.index)
        assert raw.loc[missing, s.rainfall].isna().all()


@pytest.mark.requires_s3
def test_a_quarter_starts_inside_the_window_searched(uganda):
    """Nine dekads: Jan-Jun cannot start after 10, Jan-Dec or Jul-Dec after 28."""
    d = uganda("household_rainfall").dropna(subset=["StartDekad", "SearchWindow"])
    for window, (first, last) in {"Jan-Jun": (1, 10), "Jan-Dec": (1, 28), "Jul-Dec": (19, 28)}.items():
        starts = d.StartDekad[d.SearchWindow == window]
        assert len(starts) and starts.between(first, last).all(), window


@pytest.mark.requires_s3
def test_the_rainfall_is_the_households_not_the_clusters(uganda):
    rain = uganda("household_rainfall").xs("year", level="Window")
    rain = rain[rain.index.get_level_values("Period") != "average"].Rainfall.dropna()
    v = uganda("sample")["v"]
    joined = rain.reset_index("Period", drop=True).to_frame().join(v, how="inner").dropna()
    assert len(joined) == len(rain)
    varying = joined.groupby(["t", "v"]).Rainfall.nunique().gt(1).groupby(level="t").sum()
    assert varying.to_dict() == {"2009-10": 396, "2010-11": 314, "2011-12": 309}


@pytest.mark.requires_s3
def test_no_second_season_in_a_unimodal_district(uganda):
    d = uganda("household_rainfall")
    assert set(d.xs(SECOND, level="Window").RainfallRegime) == {"bimodal"}


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_offset_counts_reproduce_the_issue(uganda, wave):
    d = uganda("household_geovariables").xs(wave, level="t")
    counts = d.OffsetBasis.fillna("none").value_counts()
    assert (counts["household"], counts["enumeration area"], counts["none"]) == OFFSETS[wave]
    raw = _raw(wave)
    assert int(raw["lat_mod"].isna().sum()) == int((d.PointStatus == "no GPS fix").sum())
    assert (raw["lat_mod"].isna() == raw["nogps"].eq(1)).all()
    if "loc_type" in raw:                                   # 2010-11's own cross-check
        words = raw["loc_type"].replace("", pd.NA).dropna()
        named = raw.loc[words.index, "source"].astype(str)
        assert (words.str.split("-").str[0].str.lower() == named.str.lower()).all()


@pytest.mark.requires_s3
def test_every_household_is_in_sample_and_none_is_in_2005_06(uganda):
    sample = uganda("sample").index
    for table in ("household_rainfall", "household_geovariables"):
        d = uganda(table)
        assert set(d.index.get_level_values("t")) == set(WAVES)
        households = d.index.droplevel([n for n in d.index.names if n not in ("t", "i")]).unique()
        assert households.reorder_levels(sample.names).isin(sample).all()
        served = [*d.index.names, *d.columns]
        assert not [c for c in served if COORDINATE.search(c)] and "v" not in served


@pytest.mark.requires_s3
def test_the_borrowed_points_are_named(uganda):
    d = uganda("cluster_features")
    keyed = d.Derivation.fillna("").str.split("+").map(lambda k: KEY in k)
    early = d.index.get_level_values("t") == "2005-06"
    assert early.sum() == 322 and keyed.sum() == 251
    assert (keyed == (early & d.Latitude.notna())).all()
    inputs = ll.Country("Uganda").derivation_inputs(KEY, wave="2005-06")
    clusters = inputs.index.droplevel([n for n in inputs.index.names if n not in ("t", "v")]).unique()
    served = d.index[keyed]
    assert set(clusters.reorder_levels(["t", "v"])) == set(served.reorder_levels(["t", "v"]))
    assert set(inputs["year"]) == {2009} and set(inputs["source"].astype(str)) == {"EA"}


@pytest.mark.requires_s3
def test_the_2005_06_file_is_a_copy_of_the_2009_10_points():
    early = _raw("2005-06", "2009_UNPS_Geovars_0910.dta")
    late = _raw("2009-10").loc[early.index]
    points = ["lat_mod", "lon_mod"]
    assert set(early["year"]) == {2009} and len(early) == len(late) == 2975
    assert (early[points].isna() == late[points].isna()).all().all()
    assert np.allclose(early[points], late[points], equal_nan=True, atol=1e-6)


@pytest.mark.requires_s3
@pytest.mark.parametrize("table", ["household_rainfall", "household_geovariables"])
def test_through_feature(uganda, table):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        got = ll.Feature(table)(["Uganda"]).xs("Uganda", level="country")
    want = uganda(table).reorder_levels(got.index.names)
    kept = [c for c in want.columns if want[c].notna().any()]
    assert set(got.columns) == set(kept)
    pd.testing.assert_frame_equal(got.sort_index()[kept], want.sort_index()[kept],
                                  check_dtype=False)
