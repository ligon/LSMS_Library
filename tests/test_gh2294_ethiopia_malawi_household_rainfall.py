"""GH #2294, #2292: household rainfall for Ethiopia and for Malawi's panel households.

Uganda's tests (``test_gh2242_uganda_household_rainfall.py``) cover the shared melt.
Tests on the released files compare through ``tests/released_data.py``: a bool or a
plain count before each assert, and the id sets before any row is selected by id.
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
from lsms_library.countries.Ethiopia._ import ethiopia_household_rainfall as eth
from lsms_library.countries.Malawi._ import malawi_household_rainfall as mwi
from lsms_library.derivations import records_for
from lsms_library.paths import countries_root
from tests.released_data import names_no_household, same_ids, same_numbers

QUARTER, AVERAGE = "wettest quarter", hr.AVERAGE
MODULE = {"Ethiopia": eth, "Malawi": mwi}
#: country, wave -> (file under Data/, its id, households in it)
FILES = {
    ("Ethiopia", "2011-12"): ("Pub_ETH_HouseholdGeovariables_Y1.dta", "household_id", 3917),
    ("Ethiopia", "2015-16"): ("ETH_HouseholdGeovars_y3.dta", "household_id2", 4954),
    ("Ethiopia", "2018-19"): ("ETH_HouseholdGeovariables_Y4.dta", "household_id", 6804),
    ("Ethiopia", "2021-22"): ("eth_householdgeovariables_y5.dta", "household_id", 4890),
    ("Malawi", "2016-17"): ("Panel/HouseholdGeovariablesIHPSY3.dta", "y3_hhid", 2508),
    ("Malawi", "2019-20"): ("Panel/householdgeovariables_y4.dta", "y4_hhid", 3178),
}
CELLS = sorted(FILES)
#: the weather years each interview wave serves, beside the average
YEARS = {
    ("Ethiopia", "2011-12"): {"2011-01/2011-12"},
    ("Ethiopia", "2015-16"): {"2015-01/2015-12"},
    ("Ethiopia", "2018-19"): {"2018-01/2018-12", "2019-01/2019-12"},
    ("Ethiopia", "2021-22"): {"2021-01/2021-12"},
    ("Malawi", "2016-17"): {"2014-07/2015-06", "2015-07/2016-06"},
    ("Malawi", "2019-20"): {"2017-07/2018-06", "2018-07/2019-06"},
}
CATALOGUE = {("Ethiopia", "2011-12"): 2053, ("Ethiopia", "2015-16"): 2783,
             ("Ethiopia", "2018-19"): 3823, ("Ethiopia", "2021-22"): 6161,
             ("Malawi", "2016-17"): 3819, ("Malawi", "2019-20"): 3819}
START, NOT_SERVED = eth.KEY_START_WITHHELD, eth.KEY_2013_WITHHELD
WITHHELD = {("Ethiopia", "2011-12"), ("Ethiopia", "2018-19")}


def _wide(country, wave):
    """Three households: whole, one amount blank, all blank.  Every value differs."""
    rows, n = {}, 100.0
    for s in MODULE[country].RELEASES[wave][0]:
        rows[s.rainfall], n = [n, n + 1, np.nan], n + 10
        if s.start:
            rows[s.start] = [n % 28 + 1, n % 27 + 1, np.nan]
    rows[next(f for f in rows if f.endswith("_tot"))][1] = np.nan
    return pd.DataFrame(rows, index=pd.MultiIndex.from_product(
        [[wave], ["a", "b", "c"]], names=["t", "i"]))


# --- the hooks, on invented rows ---------------------------------------------

@pytest.mark.parametrize("country, wave", CELLS)
def test_each_field_lands_on_its_own_period_and_window(country, wave):
    wide = _wide(country, wave)
    out = MODULE[country].household_rainfall(wide)
    assert out.index.names == ["t", "i", "Period", "Window"] and out.index.is_unique
    per_household = 2 + 2 * len(YEARS[country, wave])
    assert out.groupby(level="i").size().to_dict() == dict.fromkeys("abc", per_household)
    assert set(out.index.unique("Period")) == YEARS[country, wave] | {AVERAGE}
    for (_, i, period, window), row in out.iterrows():
        # the field names spelled out again, so a swap in the declaration shows
        year = period[:4] if country == "Ethiopia" else period[8:12]
        amount = {(True, "year"): "anntot_avg", (True, QUARTER): "wetQ_avg",
                  (False, "year"): f"h{year}_tot", (False, QUARTER): f"h{year}_wetQ"}[
                      period == AVERAGE, window]
        assert row.SourceField == amount
        want = [wide.at[(wave, i), amount], np.nan]
        if window == QUARTER and (country, wave) not in WITHHELD:
            want[1] = wide.at[(wave, i), amount + "start"]
        got = [np.nan if pd.isna(x) else float(x) for x in (row.Rainfall, row.StartDekad)]
        assert same_numbers(got, want)


@pytest.mark.parametrize("country, wave", CELLS)
def test_a_blank_amount_is_a_row_beside_its_neighbours(country, wave):
    out = MODULE[country].household_rainfall(_wide(country, wave))
    assert out.xs("b", level="i").Rainfall.isna().sum() == 1
    assert out.xs("c", level="i").Rainfall.isna().all()
    assert out.xs("a", level="i").Rainfall.notna().all()


def test_a_recorded_zero_stays_zero():
    wide = _wide("Malawi", "2016-17").assign(h2016_tot=[0.0, 5.0, np.nan])
    rain = mwi.household_rainfall(wide).Rainfall.xs(("2015-07/2016-06", "year"),
                                                    level=("Period", "Window"))
    assert rain.iloc[0] == 0 and rain.iloc[1] == 5 and pd.isna(rain.iloc[2])


def test_starts_are_withheld_and_keyed_only_where_released():
    for wave in eth.RELEASES:
        wide = _wide("Ethiopia", wave)
        out = eth.household_rainfall(wide)
        quarter = out.index.get_level_values("Window") == QUARTER
        blank = out.index.get_level_values("i") == "c"
        if wave in ("2011-12", "2018-19"):
            assert out.StartDekad.isna().all()
            assert out.Derivation.eq(START).fillna(False).tolist() == (quarter & ~blank).tolist()
        else:
            assert out.StartDekad.notna().tolist() == (quarter & ~blank).tolist()
            assert "Derivation" not in out


def test_a_withheld_start_is_still_checked():
    wide = _wide("Ethiopia", "2011-12").assign(h2011_wetQstart=[37, 1, np.nan])
    with pytest.raises(hr.HouseholdRainfallError, match="dekads 1-36"):
        eth.household_rainfall(wide)


def test_what_the_guides_state():
    got = {}
    for country, wave in CELLS:
        out = MODULE[country].household_rainfall(_wide(country, wave))
        average = out.index.get_level_values("Period") == AVERAGE
        assert out.NormalPeriod[~average].isna().all()
        assert set(out.ClockStart) == {"January" if country == "Ethiopia" else "July"}
        assert set(out.SearchWindow) == {"Jan-Dec" if country == "Ethiopia" else "Jul-Jun"}
        assert set(out.SourceMember) == {
            f"{CATALOGUE[country, wave]}/{FILES[country, wave][0].split('/')[-1]}"}
        got[wave if country == "Ethiopia" else "Malawi " + wave] = tuple(
            next(iter(set(c.fillna("")))) for c in
            (out.LocationBasis, out.Product, out.NormalPeriod[average]))
    rfe = "NOAA CPC Rainfall Estimates (RFE), 0.1 degree"
    assert got == {
        "2011-12": ("not stated", "", ""),
        "2015-16": ("unmodified household location", rfe, "2001-2015"),
        "2018-19": ("unmodified household location", "", ""),
        "2021-22": ("anonymised location", rfe, "2001-2021"),
        "Malawi 2016-17": ("unmodified household location", "", ""),
        "Malawi 2019-20": ("not stated", "", "")}


def test_two_panel_households_of_one_baseline_area_keep_their_own_rain():
    """Malawi: a mover keeps its baseline area's `v`; rain is by household, both years."""
    wide = _wide("Malawi", "2016-17").iloc[:2].assign(
        h2015_tot=[900.0, 1200.0], h2016_tot=[600.0, np.nan], h2016_wetQstart=[17.0, 28.0])
    out = mwi.household_rainfall(wide)
    year = out.xs("year", level="Window").Rainfall
    assert year[("2016-17", "a", "2014-07/2015-06")] == 900
    assert year[("2016-17", "b", "2014-07/2015-06")] == 1200
    assert year[("2016-17", "a", "2015-07/2016-06")] == 600
    assert pd.isna(year[("2016-17", "b", "2015-07/2016-06")])
    assert out.StartDekad[("2016-17", "b", "2015-07/2016-06", QUARTER)] == 28


@pytest.mark.parametrize("hook, error, wave", [
    (eth.household_rainfall, eth.EthiopiaRainfallError, "2013-14"),
    (mwi.household_rainfall, mwi.MalawiRainfallError, "2010-11")])
def test_an_undeclared_wave_is_refused(hook, error, wave):
    assert error.__bases__ == (Exception,)
    frame = pd.DataFrame({"anntot_avg": [1.0]}, index=pd.MultiIndex.from_tuples(
        [(wave, "a")], names=["t", "i"]))
    with pytest.raises(error, match="not declared"):
        hook(frame)


# --- configuration -----------------------------------------------------------

def _households(table):
    """The (t, i) pairs of a served frame."""
    pairs = table.index.to_frame(index=False)[["t", "i"]].drop_duplicates()
    return pd.MultiIndex.from_frame(pairs)


def test_the_blocks_read_the_declared_file_and_no_other():
    blocks = {}
    for country in MODULE:
        for path in sorted((countries_root() / country).glob("*/_/data_info.yml")):
            block = yaml.safe_load(path.read_text()).get("household_rainfall")
            if block:
                blocks[country, path.parents[1].name] = block
    assert set(blocks) == set(FILES)
    for (country, wave), block in blocks.items():
        file, hhid, _ = FILES[country, wave]
        assert block["file"] == file and block["idxvars"] == {"i": hhid}
        fields = {f for s in MODULE[country].RELEASES[wave][0] for f in (s.rainfall, s.start) if f}
        assert block["myvars"] == {f: f for f in fields}


def test_the_catalogue_numbers_are_the_waves_own():
    for (country, wave), number in CATALOGUE.items():
        source = (countries_root() / country / wave / "Documentation" / "SOURCE.org").read_text()
        ids = re.search(r"^#\+CATALOG_ID:(.*)$", source, re.M)[1].replace(" ", "").split(",")
        assert str(number) in ids
        if country == "Malawi":
            assert f"#+CATALOG_SUBDIR: {number} Panel" in source


def test_declared_columns_are_the_canonical_ones():
    canonical = yaml.safe_load((countries_root().parent / "data_info.yml").read_text())
    canonical = canonical["Columns"]["household_rainfall"]
    assert canonical["Derivation"]["optional"] is True      # and no scheme names it
    for country in MODULE:
        scheme = ll.Country(country, preload_panel_ids=False).resources["Data Scheme"][
            "household_rainfall"]
        assert set(scheme) - {"index"} == set(canonical) - {"RainfallRegime", "Derivation"}
        assert scheme["index"] == "(t, i, Period, Window)"


def test_the_registry_says_what_is_withheld():
    records = {k: r for k, r in records_for("Ethiopia", "household_rainfall").items()
               if r.table == "household_rainfall"}
    assert set(records) == {START, NOT_SERVED}
    assert tuple(records[START].waves) == eth.START_WITHHELD == ("2011-12", "2018-19")
    assert list(records[NOT_SERVED].waves) == ["2013-14"] and records[NOT_SERVED].rows == 0
    assert eth.rows_2013_not_served(_wide("Ethiopia", "2015-16")).empty


# --- the released files and the served tables --------------------------------

def _raw(country, wave):
    from lsms_library.local_tools import format_id, get_dataframe
    file, hhid, _ = FILES[country, wave]
    d = get_dataframe(str(countries_root() / country / wave / "Data" / file))
    walk = (ll.Country(country).updated_ids or {}).get(wave, {})
    return d.set_axis([walk.get(x, x) for x in d[hhid].map(format_id)], axis=0)


@pytest.fixture(scope="module")
def served():
    cache = {}

    def get(country, table="household_rainfall"):
        if (country, table) not in cache:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                cache[country, table] = getattr(ll.Country(country), table)()
        return cache[country, table]
    return get


@pytest.mark.requires_s3
@pytest.mark.parametrize("country, wave", CELLS)
@names_no_household
def test_period_and_clock_are_what_the_labels_say(country, wave):
    from lsms_library.data_access import get_data_file
    path = get_data_file(f"{country}/{wave}/Data/{FILES[country, wave][0]}")
    with pd.io.stata.StataReader(str(path)) as reader:
        labels = reader.variable_labels()
    for s in MODULE[country].RELEASES[wave][0]:
        text, start = labels[s.rainfall], labels.get(s.start, "")
        quarter = s.window == QUARTER
        assert ("wettest quarter" in text) == quarter and ("dekads 1-36" in start) == quarter
        assert ("Avg" in text) == (s.period == AVERAGE)
        # some quarter labels omit the unit; the year's always gives it
        assert "mm" in text or quarter
        if s.period == AVERAGE:
            if country == "Malawi":
                assert "July-June" in text and (not quarter or "first week of July" in start)
            else:
                # 2018-19 and 2021-22 say "annual" and, of the quarter, nothing
                assert "Jan-Dec" in text or wave in ("2018-19", "2021-22")
                assert not quarter or re.search(r"first (week of January|dekad of year) ?=", start)
            continue
        first, last = s.period[:4], s.period[8:12]
        if country == "Malawi":
            assert f"July {first}" in text or f"ending June {last}" in text
            assert not quarter or f"of July {first} =1" in start
        else:
            assert first == last
            assert first in text or text.rstrip().endswith("starting January 1") \
                or text.rstrip().endswith("starting January 2")      # cut at 80 characters
            assert not quarter or re.search(rf"first (week of January|dekad of) {first} ?=", start)


@pytest.mark.requires_s3
@pytest.mark.parametrize("country, wave", CELLS)
@names_no_household
def test_every_released_amount_is_served_once_and_unchanged(served, country, wave):
    raw, table = _raw(country, wave), served(country)
    present = wave in set(table.index.get_level_values("t"))
    assert present
    rows = table.xs(wave, level="t")
    households = FILES[country, wave][2]
    counts = (len(raw), raw.index.nunique(), rows.index.get_level_values("i").nunique())
    assert counts == (households,) * 3
    n_rows = len(rows)
    assert n_rows == households * (2 + 2 * len(YEARS[country, wave]))
    withheld = (country, wave) in WITHHELD
    for s in MODULE[country].RELEASES[wave][0]:
        d = rows.xs((s.period, s.window), level=("Period", "Window"))
        ids_agree = same_ids(d.index, raw.index)
        assert ids_agree, s.rainfall
        want, fields = raw.loc[d.index], set(d.SourceField)
        amounts = same_numbers(d.Rainfall, want[s.rainfall])
        assert amounts and fields == {s.rainfall}, s.rainfall
        released = want[s.start] if s.start and not withheld else pd.Series(np.nan, index=d.index)
        starts = same_numbers(d.StartDekad, released)
        assert starts, s.rainfall
        if country == "Ethiopia":
            due = want[s.start].notna() if s.start and withheld else pd.Series(False, index=d.index)
            keyed = same_numbers(d.Derivation.eq(START).fillna(False), due)
            assert keyed, s.rainfall


@pytest.mark.requires_s3
@names_no_household
def test_what_is_served_can_be_rain(served):
    for country in MODULE:
        d = served(country)
        rain = d.Rainfall.unstack("Window")
        within = bool((rain[QUARTER].dropna() <= rain["year"].dropna()).all())
        assert within, country
        # nine dekads inside a twelve-month window start by dekad 28
        starts = d.StartDekad.dropna()
        some, fits = len(starts) > 0, bool(starts.between(1, 28).all())
        assert some and fits, country


@pytest.mark.requires_s3
@names_no_household
def test_why_ethiopian_fields_are_withheld():
    first = eth.inputs_start_withheld("2011-12")
    one_start, average_starts = first.h2011_wetQstart.nunique(), first.wetQ_avgstart.nunique()
    assert one_start == 1 and average_starts > 10
    fourth = eth.inputs_start_withheld("2018-19")
    too_late = round(float((fourth.h2019_wetQstart > 28).mean()), 2)
    assert too_late == 0.24
    w2 = eth.inputs_2013_not_served("2013-14").dropna()
    above = bool((w2.h2013_tot > w2.anntot_avg).all())
    ratio = round(float((w2.h2013_tot / w2.anntot_avg).median()), 2)
    share = round(float(w2.h2013_wetQ.value_counts(normalize=True).iloc[0]), 2)
    assert above and (ratio, share) == (1.86, 0.70)


@pytest.mark.requires_s3
@names_no_household
def test_the_withheld_starts_join_the_served_rows(served):
    country, d = ll.Country("Ethiopia"), served("Ethiopia")
    households = _households(d)
    for wave in eth.START_WITHHELD:
        ids = _households(country.derivation_inputs(START, wave=wave))
        every_one = len(ids) == FILES["Ethiopia", wave][2] and bool(ids.isin(households).all())
        assert every_one, wave
    waves = set(households.get_level_values("t"))
    assert waves == set(eth.RELEASES)


@pytest.mark.requires_s3
@names_no_household
def test_only_malawis_panel_households_have_panel_rain(served):
    rain = served("Malawi")
    waves = set(rain.index.get_level_values("t"))
    assert waves == {"2016-17", "2019-20"}
    sample = _households(served("Malawi", "sample"))
    cross = sample[sample.isin(waves, level="t")
                   & sample.get_level_values("i").str.startswith("cs-")]
    households = _households(rain)
    n_cross = len(cross)
    assert n_cross > 20000
    inherited = int(cross.isin(households).sum())
    assert inherited == 0
    in_sample = bool(households.isin(sample).all())
    assert in_sample


@pytest.mark.requires_s3
@names_no_household
def test_rain_differs_inside_a_malawi_baseline_area(served):
    """The reason it cannot sit on `cluster_features`: movers keep their old area."""
    year = served("Malawi").Rainfall.xs("year", level="Window").drop(AVERAGE, level="Period")
    v = served("Malawi", "sample")["v"].droplevel(
        [n for n in served("Malawi", "sample").index.names if n not in ("t", "i")])
    joined = year.reset_index("Period").join(v, how="inner").dropna()
    all_join = len(joined) == int(year.notna().sum())
    assert all_join
    areas = joined.groupby(["Period", "v"]).Rainfall.nunique()
    count, differ = areas.groupby(level="Period").size().tolist(), bool(areas.gt(1).all())
    assert count == [102] * 4 and differ


@pytest.mark.requires_s3
@names_no_household
def test_one_value_per_area_in_ethiopia_2018_19(served):
    """The guide says unmodified household locations; the data hold one value an area."""
    year = served("Ethiopia").Rainfall.xs(("2018-19", "2019-01/2019-12", "year"),
                                         level=("t", "Period", "Window"))
    v = served("Ethiopia", "sample").xs("2018-19", level="t")["v"]
    values = year.to_frame().join(v, how="inner").groupby("v").Rainfall.nunique()
    areas, most = len(values), int(values.max())
    assert areas == 535 and most == 1
