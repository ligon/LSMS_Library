"""Reproduce the GhanaAHIES sample label from the two person-file fields."""
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.derivations import resolve_callable
from lsms_library.paths import countries_root


NAME = "GhanaAHIES"
KEY = "GhanaAHIES::sample::region-locality-stratum"
YEARS = ("2022", "2023", "2024")
SIZES = dict(zip(
    [f"{year}Q{q}" for year in YEARS for q in range(1, 5)],
    [10761, 10628, 10422, 10309, 10131, 10113, 10085, 9924, 9890, 9875, 9834, 9699],
))


def test_every_quarter_names_the_same_registered_construction():
    country = ll.Country(NAME, preload_panel_ids=False)
    entry = country.derivations("sample")[KEY]
    assert entry.waves == "all" and entry.columns == ["strata"]
    assert entry.raw_variables == ["region", "urbrur"]
    assert {a["basis"] for a in entry.assumptions} == {"derived-from-data", "modelling-choice"}
    assert set(country.sampling) == set(country.waves) == set(SIZES)
    for wave, record in country.sampling.items():
        assert record.strata_holds == "constructed"
        assert record.served_strata["derivation"] == KEY
        assert record.served_strata["source_type"] == "derived-from-data"
        assert f"{wave[:4]}/_/sample.py" in record.served_strata["locator"]
        assert "variable" not in record.served_strata
        assert record.design_tag is None and not record.documented
    with pytest.raises(ValueError, match="quarter"):
        country.derivation_inputs(KEY, wave="2023")


def _people(year, labels=True):
    """Two people per household, quarter-specific weights and deliberately unsorted keys."""
    rows = [(9000 + j, 77, f"{year}Q{q}", q / 2, 17 + j % 3, 9 + j % 2)
            for q in (4, 2, 1, 3) for j in range(600) for _ in range(2)]
    data = pd.DataFrame(rows, columns=["cluster", "HholdID", "quarter", "hh_weight",
                                       "region", "urbrur"])
    if labels:
        data["region"] = data["region"].map({17: " A-B", 18: "C", 19: "D "})
        data["urbrur"] = data["urbrur"].map({9: "Urban ", 10: " Rural"})
        return data
    return data.iloc[::-1].reset_index(drop=True)


def test_year_scripts_match_inputs_in_any_quarter_order(monkeypatch):
    country = ll.Country(NAME, preload_panel_ids=False)
    derive = resolve_callable(country.derivations("sample")[KEY].function)
    reads, outputs = [], []

    def read(path, *, columns=None, convert_categoricals=True):
        name = Path(path).name
        year = name[:4]
        revision = "" if year == "2024" else "Rev_"
        assert name == f"{year} AHIES Q1-Q4_{revision}20250827.dta"
        reads.append((year, convert_categoricals))
        people = _people(year, convert_categoricals)
        return people if columns is None else people[columns]

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", lambda frame, path: outputs.append(frame))
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(sys.modules, "ghanaahies", sys.modules[derive.__module__])
    for year in YEARS:
        runpy.run_path(str(countries_root() / NAME / year / "_" / "sample.py"))
    sample = pd.concat(outputs, verify_integrity=True).reorder_levels(["t", "i"]).sort_index()
    assert reads == [(y, True) for y in YEARS]
    assert len(sample) == 12 * 600
    assert sample.Derivation.eq(KEY).fillna(False).all()
    assert sample.weight.equals(sample.panel_weight)
    assert sample.xs("2023Q3").weight.eq(1.5).all()
    assert sample.xs("2023Q4").weight.eq(2).all()
    assert sample.loc[("2023Q3", "9000-77"), "strata"] == "A-B-Urban"

    reads.clear()
    inputs = country.derivation_inputs(KEY)
    assert reads == [(y, decode) for y in YEARS for decode in (True, False)]
    assert inputs.index.is_unique and inputs.index.equals(sample.index)
    assert set(inputs.columns) == {"region", "urbrur", "region_code", "urbrur_code"}
    assert inputs.region_code.map({17: " A-B", 18: "C", 19: "D "}).equals(inputs.region)
    assert inputs.urbrur_code.map({9: "Urban ", 10: " Rural"}).equals(inputs.urbrur)
    restored = derive(inputs.region, inputs.urbrur)
    pd.testing.assert_series_equal(restored, sample.strata, check_names=False)

    reads.clear()
    for quarter in ("2023Q4", "2022Q1", "2023Q1", "2024Q2"):
        part = country.derivation_inputs(KEY, wave=quarter)
        pd.testing.assert_frame_equal(part, inputs.xs(quarter, drop_level=False))
        assert reads[-2:] == [(quarter[:4], True), (quarter[:4], False)]
    assert len(reads) == 8


@pytest.mark.parametrize("field", ["region", "urbrur", "hh_weight", "HholdID"])
def test_inconsistent_person_lines_cannot_silently_supply_a_household(field, monkeypatch):
    build = resolve_callable("lsms_library.countries.GhanaAHIES._.ghanaahies:build_sample")
    people = _people("2023")
    people.loc[0, field] = None
    with pytest.raises(ValueError, match="household"):
        build(people)
    if field != "hh_weight":
        monkeypatch.setattr(local_tools, "get_dataframe", lambda path, **kw: people[kw["columns"]])
        with pytest.raises(ValueError, match="household"):
            ll.Country(NAME, preload_panel_ids=False).derivation_inputs(KEY, wave="2023Q4")


def test_different_code_and_label_keys_are_refused(monkeypatch):
    def read(path, *, columns, convert_categoricals):
        df = _people("2022", convert_categoricals)
        if not convert_categoricals:
            df.loc[df.cluster == 9000, "HholdID"] += 1
        return df[columns]

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    with pytest.raises(ValueError, match="different keys"):
        ll.Country(NAME, preload_panel_ids=False).derivation_inputs(KEY, wave="2022Q2")


@pytest.mark.requires_s3
# nightly: row counts and a replay of the released files. The same comparison runs per pull
# request on invented rows through the real year scripts
# (test_year_scripts_match_inputs_in_any_quarter_order), and the refusals in the tests above.
@pytest.mark.nightly
def test_all_household_quarters_replay_and_keep_their_weights():
    country = ll.Country(NAME)
    sample = country.sample()
    assert sample.attrs["derivations"][NAME][KEY]["rows"] == len(sample) == 121671
    assert set(sample.attrs["sampling"][NAME]) == set(SIZES)
    assert sample.Derivation.eq(KEY).fillna(False).all()
    assert sample.index.is_unique and sample.groupby(level="t").size().to_dict() == SIZES
    assert sample.groupby(level="t").strata.nunique().eq(32).all()
    assert sample.groupby(level="t").v.nunique().eq(600).all()
    assert sample.weight.notna().all() and sample.panel_weight.equals(sample.weight)
    assert sample.groupby(level="t").weight.mean().sub(1).abs().lt(1e-6).all()

    inputs = country.derivation_inputs(KEY)
    sample = sample.reorder_levels(["t", "i"]).sort_index()
    assert inputs.index.is_unique and inputs.index.equals(sample.index)
    assert inputs.notna().all().all()
    for label, count in (("region", 16), ("urbrur", 2)):
        code = label + "_code"
        assert inputs[label].nunique() == inputs[code].nunique() == count
        assert len(inputs[[label, code]].drop_duplicates()) == count
    assert inputs.urbrur.astype("string").equals(sample.Rural.astype("string"))
    expected = inputs.region.astype("string") + "-" + inputs.urbrur.astype("string")
    assert expected.equals(sample.strata.astype("string"))
    derive = resolve_callable(country.derivations("sample")[KEY].function)
    assert derive(inputs.region, inputs.urbrur).astype("string").equals(expected)
