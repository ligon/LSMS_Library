"""Exercise the shipped sample mappings on synthetic survey inputs (GH #977)."""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
import lsms_library.country as country_module
from lsms_library import local_tools
from lsms_library.paths import countries_root, data_root


PANAMA = "Panama"
SCG = "Serbia and Montenegro"
WEIGHTS = ["weight", "panel_weight"]


@pytest.fixture
def sources(monkeypatch, tmp_path):
    """Keep real YAML, formatters, caches and finalization. Replace only source reads."""
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.setattr(country_module, "_BUILD_DROP_LEDGER", {})
    monkeypatch.setattr(country_module, "_DEGRADED_ATTEMPTED", set())
    for flag in ("LSMS_GRAIN_STRICT", "LSMS_READ_STRICT"):
        monkeypatch.setenv(flag, "1")

    tables = {}

    def read(path, *, convert_categoricals=True, **kwargs):
        key = Path(path).resolve().relative_to(countries_root()).as_posix()
        if key.endswith("demography.dta"):
            assert not convert_categoricals  # 998 and 0 have Stata labels
        return tables[key].copy()

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    return tables


def _panama(tables):
    tables["Panama/1997/Data/INFORM.DTA"] = pd.DataFrame({
        "form": [9, 3, 7, 4, 1, 6, 5, 2, 8, 10],
        "upm": [1., 2., 1., 2., 2., 1., 2., 1., 1., 1.],
    })
    tables["Panama/1997/Data/E97BASE2.DTA"] = pd.DataFrame({
        "form": [7, 9, 3], "upm": [1, 1, 2],
        "factor2": [90, 30, 60], "factor3": [180, 90, 60],
    })
    for year, file, key in [("2003", "E03BASE.DTA", "form"), ("2008", "02hogar.dta", "hogar")]:
        tables[f"Panama/{year}/Data/{file}"] = pd.DataFrame({
            key: [3, 1], "upm": [3, 8], "factor": [45, 15],
        })


def _serbia(tables):
    # Reuse rbd across clusters. Only the last six keys are new in 2003.
    n = np.arange(2548)
    hh = pd.DataFrame({"mesto": n % 10 + 1, "rbd": n // 10 + 1})
    old = hh.iloc[:-6]
    regions = hh.assign(stratum="West", tip=np.where(n % 2, "Other", "Urban"))
    tables[f"{SCG}/2002/Data/2002 incomeconsumption.dta"] = regions.iloc[:-6].assign(
        pobder=n[:-6] + 20, ponclanp=(n[:-6] + 20) * 2)
    tables[f"{SCG}/2003/Data/2003 incomeconsumption.dta"] = regions.assign(
        ponder=n + 10, ponderl=(n + 10) * np.where(n < 2460, 2, 1))
    tables[f"{SCG}/2002/Data/2002 1 demography.dta"] = pd.concat(
        [old.assign(clan=1), old.assign(clan=2)], ignore_index=True)
    # The first person is new or unconnected. Only the second points back.
    tables[f"{SCG}/2003/Data/2003 1 demography.dta"] = pd.concat([
        hh.assign(clan=1, lane_cla=np.where(n < 2460, 0, 998)),
        hh.iloc[:2460].assign(clan=2, lane_cla=1),
    ], ignore_index=True).iloc[::-1]


def _check_wave(country, wave, expected):
    """Check both raw caches and the independently scaled API values by key."""
    for path in (data_root(country) / wave / "_", data_root(country) / "var"):
        raw = pd.read_parquet(path / "sample.parquet").xs(wave, level="t")
        assert raw.index.is_unique and set(raw) == set(expected)
        # The income files' numeric mesto is cast to string at API time.
        pd.testing.assert_frame_equal(raw[expected.columns].astype({"v": "string"}), expected,
                                      check_dtype=False, check_index_type=False)
    served = ll.Country(country).sample(waves=[wave]).xs(wave, level="t")
    scaled = expected.copy()
    scaled[WEIGHTS] = (expected[WEIGHTS] / expected[WEIGHTS].mean()).astype("Float64")
    pd.testing.assert_frame_equal(served.loc[:, expected.columns], scaled,
                                  check_dtype=False, check_index_type=False)


def test_strict_cold_single_wave_then_pooled_and_warm(sources):
    _panama(sources)
    _serbia(sources)
    # Roster key parts can be zero-padded. Match the income file's
    # household formatter even when the earlier file stores text.
    old = sources[f"{SCG}/2002/Data/2002 1 demography.dta"]
    for field in ("mesto", "rbd", "clan"):
        old[field] = old[field].astype(str).str.zfill(3)
    cold = {}
    for country, wave in [(PANAMA, "1997"), (SCG, "2003")]:
        alone = ll.Country(country).sample(waves=[wave])
        cold[country] = ll.Country(country).sample()
        part = cold[country].xs(wave, level="t", drop_level=False)
        assert set(alone) == set(part)
        pd.testing.assert_frame_equal(alone, part[alone.columns], check_index_type=False)

    # A real cache hit cannot rely on any source still being readable.
    sources.clear()
    panama = pd.DataFrame({
        "v": list("1212212111"), "weight": [30, 60, 90] + [np.nan] * 7,
    }, index=pd.Index("9 3 7 4 1 6 5 2 8 10".split(), name="i"))
    _check_wave(PANAMA, "1997", panama.assign(panel_weight=panama.weight))
    later = pd.DataFrame({"v": ["3", "8"], "weight": [45, 15], "panel_weight": [45, 15]},
                         index=pd.Index(["3", "1"], name="i"))
    for wave in ("2003", "2008"):
        _check_wave(PANAMA, wave, later)

    for wave, count, offset in [("2002", 2542, 20), ("2003", 2548, 10)]:
        n = np.arange(count)
        expected = pd.DataFrame({
            "v": (n % 10 + 1).astype(str), "weight": n + offset, "panel_weight": n + offset,
            "strata": "West", "Rural": np.where(n % 2, "Rural", "Urban"),
        }, index=pd.Index([f"{x % 10 + 1}-{x // 10 + 1}" for x in n], name="i"))
        if wave == "2003":
            expected.loc[expected.index[2460:], "panel_weight"] = np.nan
        _check_wave(SCG, wave, expected)

    baseline, followup = (cold[SCG].xs(w, level="t") for w in ("2002", "2003"))
    blank = followup[followup.panel_weight.isna()]
    assert len(blank) == 88 and blank.index.isin(baseline.index).sum() == 82
    assert blank.weight.gt(0).all()
    pooled = ll.Feature("sample")([PANAMA, SCG])
    assert pooled.index.is_unique and len(pooled) == sum(map(len, cold.values()))
    for name, expected in cold.items():
        assert pooled.attrs["sampling"][name] == expected.attrs["sampling"][name]
        part = pooled.xs(name, level="country")
        pd.testing.assert_frame_equal(part[expected.columns], expected, check_dtype=False,
                                      check_index_type=False)
        pd.testing.assert_frame_equal(ll.Country(name, assume_cache_fresh=True).sample(), expected)


@pytest.mark.parametrize("defect", ["duplicate cover", "duplicate factor", "wrong PSU"])
def test_panama_refuses_an_ambiguous_form_or_conflicting_cluster(sources, defect):
    _panama(sources)
    field = "INFORM" if defect == "duplicate cover" else "E97BASE2"
    frame = sources[f"Panama/1997/Data/{field}.DTA"]
    if defect == "wrong PSU":
        frame.loc[0, "upm"] = 99
    else:
        frame.loc[len(frame)] = frame.iloc[0]
    with pytest.raises(ValueError, match="Panama 1997 sample"):
        ll.Country(PANAMA)["1997"].sample()


def test_previous_serial_must_exist_in_this_household(sources):
    _serbia(sources)
    roster = sources[f"{SCG}/2003/Data/2003 1 demography.dta"]
    previous = sources[f"{SCG}/2002/Data/2002 1 demography.dta"]
    # Household 1-1 reports only a new person and serial 2. That serial
    # exists elsewhere in the same cluster and for the same rbd elsewhere.
    target = (roster.mesto == 1) & (roster.rbd == 1)
    roster.loc[target & (roster.clan == 2), "lane_cla"] = 2
    previous.loc[(previous.mesto == 1) & (previous.rbd == 1) & (previous.clan == 2), "clan"] = 3
    sample = ll.Country(SCG).sample(waves=["2003"]).xs("2003", level="t")
    assert pd.isna(sample.at["1-1", "panel_weight"])
    assert sample.panel_weight.count() == 2459 and sample.weight.count() == 2548


def test_baseline_does_not_depend_on_followup_or_rosters(sources):
    sources[f"{SCG}/2002/Data/2002 incomeconsumption.dta"] = pd.DataFrame({
        "mesto": [5, 5], "rbd": [2, 1], "stratum": ["West", "West"],
        "tip": ["Urban", "Other"], "pobder": [10, 30], "ponclanp": [40, 30],
    })
    cold = ll.Country(SCG).sample(waves=["2002"])
    assert cold.weight.tolist() == cold.panel_weight.tolist() == [0.5, 1.5]
    sources.clear()
    pd.testing.assert_frame_equal(ll.Country(SCG).sample(waves=["2002"]), cold)


def test_no_member_links_still_retains_every_followup(sources):
    _serbia(sources)
    roster = sources[f"{SCG}/2003/Data/2003 1 demography.dta"]
    roster.loc[roster.lane_cla == 1, "lane_cla"] = np.nan
    # Even a coincident serial in 2002 must not turn a sentinel into a link.
    old = sources[f"{SCG}/2002/Data/2002 1 demography.dta"]
    old["clan"] = old.clan.map({1: 0, 2: 998})
    sample = ll.Country(SCG)["2003"].sample()
    assert len(sample) == sample.weight.count() == 2548
    assert sample.panel_weight.isna().all()


@pytest.mark.parametrize("country,year,source,field,used_by,outputs", [
    (PANAMA, "1997", "E97BASE2.DTA", "factor2", "1997", WEIGHTS),
    (SCG, "2002", "2002 incomeconsumption.dta", "pobder", "2002", WEIGHTS),
    (SCG, "2003", "2003 incomeconsumption.dta", "ponder", "2003", WEIGHTS),
    (SCG, "2002", "2002 1 demography.dta", "clan", "2003", ["_baseline"]),
    (SCG, "2003", "2003 1 demography.dta", "lane_cla", "2003", ["_previous"]),
])
def test_sources_are_declared_and_invalidate_sample(
        monkeypatch, country, year, source, field, used_by, outputs):
    owner = ll.Country(country)
    uses = owner[year].sources.uses(file=source, variable=field)
    sample = uses[(uses.feature == "sample") & (uses.feature_wave == used_by)]
    assert set(sample.output) == set(outputs)

    wave = owner[used_by]
    before = wave._input_hash("sample")
    target = owner[year].file_path / "Data" / source
    original = country_module.source_fingerprint
    monkeypatch.setattr(country_module, "source_fingerprint",
                        lambda p: "changed" if p == target else original(p))
    assert wave._input_hash("sample") != before


@pytest.mark.parametrize("country,year,missing", [
    (PANAMA, "1997", "E97BASE2.DTA"),
    (SCG, "2003", "2002 1 demography.dta"),
    (SCG, "2003", "2003 1 demography.dta"),
])
def test_unavailable_input_preserves_cover_and_marks_cache(sources, monkeypatch, country,
                                                          year, missing):
    (_panama if country == PANAMA else _serbia)(sources)
    read = local_tools.get_dataframe

    def interrupt(path, **kwargs):
        if Path(path).name == missing:
            raise FileNotFoundError(missing)
        return read(path, **kwargs)

    monkeypatch.setattr(local_tools, "get_dataframe", interrupt)
    monkeypatch.setattr(country_module, "_probe_source", lambda path: False)
    with pytest.warns(UserWarning, match="could not load"):
        wave = ll.Country(country)[year].sample()
    drop, = local_tools.read_parquet_build_drops(data_root(country) / year / "_/sample.parquet")
    assert drop["kind"] == "unavailable"
    assert "panel_weight" not in wave
    if country == PANAMA:
        assert len(wave) == wave.v.count() == 10 and set(wave) == {"v"}
        assert set(drop["missing_required"]) == set(WEIGHTS)
    else:
        assert len(wave) == wave.weight.count() == 2548
        assert set(wave) == {"v", "weight", "strata", "Rural"}
        assert drop["coverage_unknown_required"] == ["panel_weight"]


@pytest.mark.requires_s3
def test_followup_blanks_are_exactly_the_households_without_a_member_match():
    """Independently match released person keys, including the 82 shared keys."""
    owner = ll.Country(SCG)
    old = owner["2002"].sources.read("2002 1 demography.dta", ["mesto", "rbd", "clan"])
    new = owner["2003"].sources.read("2003 1 demography.dta", ["mesto", "rbd", "lane_cla"])
    for frame in (old, new):
        keys = frame[["mesto", "rbd"]].astype("int64").astype("string")
        frame.index = keys.mesto + "-" + keys.rbd
    earlier = pd.MultiIndex.from_arrays([old.index, pd.to_numeric(old.clan)])
    serial = pd.to_numeric(new.lane_cla)
    reported = pd.MultiIndex.from_arrays([new.index, serial])
    linked = serial.notna() & ~serial.isin([0, 998]) & reported.isin(earlier)
    assert int(linked.sum()) == 7402
    any_link = linked.groupby(level=0).any()
    all_998 = serial.eq(998).groupby(level=0).all()
    followup = owner.sample(waves=["2003"]).xs("2003", level="t")
    blank = followup.panel_weight.isna()
    assert len(followup) == followup.weight.count() == 2548
    assert followup.index.is_unique and len(any_link) == len(followup)
    assert blank.sum() == 88 and blank[blank.index.isin(old.index)].sum() == 82
    assert blank.equals((~any_link).reindex(blank.index))
    assert blank.equals(all_998.reindex(blank.index))
