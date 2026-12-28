"""GH #1577. Check the geographic field and the households it reaches."""
import runpy

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


NAME = "EthiopiaRHS"
# File, geography, household number and total including food-only households.
SOURCES = {
    "1989": ("demog89_1.dta", "site", "hhid", 338),
    "1994a": ("demo123.dta", "q1c", "hhid", 1480),
    "1994b": ("demo123.dta", "q1c", "hhid", 1483),
    "1995": ("demo123.dta", "q1c", "hhid", 1492),
    "1997": ("age_sex_r4.dta", "q1c", "q1d", 1475),
    "1999": ("roster.tab", "q1c", "hh", 1475),
    "2004": ("consumptionaggregates_123456.tab", "paid", "hhid", 1368),
    "2009": ("consumptionAggrgates_r7.tab", "pa", "hhid", 1357),
}
FOOD = {"1994b": "food2.dta", "1995": "food3.dta"}


def test_geographic_proxies_follow_sample_sources():
    country = ll.Country(NAME, preload_panel_ids=False)
    assert set(country.waves) == set(country.sampling) == set(SOURCES)
    for wave, (file, field, _, _) in SOURCES.items():
        spec = country[wave].resources["sample"]
        assert spec["myvars"]["v"] == field
        assert spec["converted_categoricals"] is False
        if wave in FOOD:
            main, extra = spec["file"]
            assert main == file and extra[FOOD[wave]]["food_row"] == field
            file += " and " + FOOD[wave]
        else:
            assert spec["file"] == file
        record = country.sampling[wave]
        assert record.design_tag is None and not record.documented
        assert record.strata_holds == "geographic-proxy"
        assert record.served_strata["variable"] == f"{field} ({file})"
        assert record.served_strata["source_type"] == "derived-from-data"
        assert "derivation" not in record.served_strata
    warning = country.sampling["1999"].served_strata["note"]
    assert "1997" in warning and "Round 5" in warning and "#2565" in warning


def _geography(wave, file, field, household):
    root = countries_root() / NAME / wave / "Data"
    columns = [field, household] + (["cons6"] if wave == "2004" else [])
    source = get_dataframe(root / file, columns=columns, convert_categoricals=False,
                           missing_codes=False)
    if wave == "2004":
        assert len(source) == 1598 and source.cons6.isna().sum() == 230
        source = source.dropna(subset=["cons6"])
    source = source.dropna(subset=[household])
    village = source[field].astype(int).astype(str)
    number = source[household].map(format_id)
    keys = number if wave == "1989" else village + "_" + number
    return pd.DataFrame({"i": keys, "v": village}).drop_duplicates().set_index("i").v


@pytest.mark.requires_s3
def test_each_code_matches_the_source_for_that_household():
    sample = ll.Country(NAME).sample()
    assert sample.index.is_unique and len(sample) == 10468
    assert set(sample.attrs["sampling"][NAME]) == set(SOURCES)
    for wave, (file, field, household, size) in SOURCES.items():
        expected = _geography(wave, file, field, household)
        assert expected.index.is_unique
        unweighted = pd.Index([])
        if wave in FOOD:
            food = _geography(wave, FOOD[wave], "q1c", "q2")
            if wave == "1995":
                # GH #1883 puts five food numbers back with existing households.
                script = countries_root() / NAME / wave / "_" / "mapping.py"
                repairs = runpy.run_path(str(script))["RENUMBERED"]
                assert len(repairs) == 5
                assert all(src in food.index and dst in expected.index
                           and food[src] == expected[dst]
                           for src, (dst, _, _) in repairs.items())
                food = food.drop(index=list(repairs))
            added = food[~food.index.isin(expected.index)]
            assert len(added) == (3 if wave == "1994b" else 12)
            unweighted = added.index
            expected = pd.concat([expected, added], verify_integrity=True)
        served = sample.xs(wave, level="t")
        assert len(served) == len(expected) == size
        assert served.index.isin(expected.index).all()
        expected = expected.reindex(served.index).astype("string")
        assert expected.notna().all() and expected.nunique() == (5 if wave == "1989" else 18)
        assert expected.equals(served.v.astype("string"))
        assert expected.equals(served.strata.astype("string"))
        for column in ("weight", "panel_weight"):
            assert served[column].isna().eq(served.index.isin(unweighted)).all()
            assert served[column].dropna().eq(1).all()


@pytest.mark.requires_s3
def test_1999_source_repeats_the_round_four_fields():
    """Recheck the caveat in #2565 if a verified Round 5 roster replaces this file."""
    columns = ["q1a", "q1b", "q1c", "q1d", "pid", "sex", "age4", "reltn4"]
    early, later = [
        get_dataframe(countries_root() / NAME / wave / "Data" / SOURCES[wave][0],
                      columns=columns, convert_categoricals=False, missing_codes=False)
        for wave in ("1997", "1999")
    ]
    assert len(early) == len(later) == 10788
    assert len(early[["q1c", "q1d"]].drop_duplicates()) == 1475
    assert not early.duplicated(["q1c", "q1d", "pid"]).any()
    assert early.isna().equals(later.isna())
    assert (early.eq(later).fillna(False) | early.isna()).all().all()
