"""GH #140, item 1. GhanaSPS markets follow household geography when available."""
import os
import subprocess
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools, transformations
from lsms_library.absent_columns import site_b_absent_columns
from lsms_library.country import GrainCollapseError, MarketFallbackWarning, Wave
from lsms_library.null_index_audit import NullIndexKeyWarning
from tests._held_checks import private_held_check

FIRST, GAP, LAST = "2009-10", "2013-14", "2017-18"


def test_only_baseline_declares_clusters_and_only_middle_lacks_region():
    owner = ll.Country("GhanaSPS")
    assert owner.waves == [FIRST, GAP, LAST]
    assert [w for w in owner.waves if "cluster_features" in owner[w].data_scheme] == [FIRST]
    scheme = owner.resources["Data Scheme"]
    assert scheme["sample"]["Region"] == "str"
    assert "District" not in scheme["sample"]
    assert set(scheme["cluster_features"]) == {"index", "Region", "Rural"}
    sources = [owner[w].resources["sample"]["myvars"] for w in owner.waves]
    assert [s.get("Region") for s in sources] == ["id1", None, "region"]
    assert all("District" not in s for s in sources)
    # No evidence about whether households were asked. Keep the audit active.
    missing = site_b_absent_columns(owner.name, "sample")
    assert "Region" not in missing.get(GAP, {})


def test_baseline_wave_reuses_sample_key_and_checks_within_ea_agreement(monkeypatch):
    # Exercise the actual YAML and scalar formatters with invented records.
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    monkeypatch.setenv("LSMS_GRAIN_STRICT", "1")
    # Keep the invented conflict out of subsequent cache audit reports.
    monkeypatch.setattr("lsms_library.country._GRAIN_LEDGER", {})
    source = pd.DataFrame({
        "hhno": ["oak", "elm", "ash"], "id3": [8, 8, 999],
        "id1": ["Amber", "Amber", "Blue"], "urbrur": [1, 1, 2],
    })

    def read_key(path, **kwargs):
        assert Path(path).name == "key_hhld_info.dta"
        return source.copy()

    monkeypatch.setattr(local_tools, "get_dataframe", read_key)
    wave = ll.Country("GhanaSPS")[FIRST]
    result = wave.cluster_features()
    assert result.index.names == ["t", "v"]
    assert result.index.is_unique
    assert result["Region"].droplevel("t").to_dict() == {"008": "Amber", "999": "Blue"}
    source.loc[1, "id1"] = "Blue"
    with pytest.raises(GrainCollapseError):
        wave.cluster_features()
    source.pop("id1")
    with pytest.raises(KeyError, match="id1"):
        wave.cluster_features()


def test_region_lookup_distinguishes_households_and_waves_in_one_ea(monkeypatch):
    owner = ll.Country("GhanaSPS")
    monkeypatch.setattr("lsms_library.country._NULL_INDEX_LEDGER", {})
    sample = pd.DataFrame(
        {"v": "grove", "Region": [pd.NA, pd.NA, "Amber", "Blue"]},
        index=pd.MultiIndex.from_tuples(
            [("oak", FIRST), ("oak", GAP), ("oak", LAST), ("ash", LAST)], names=["i", "t"]
        ),
    )
    baseline = pd.DataFrame(
        {"Region": ["Green"]},
        index=pd.MultiIndex.from_tuples([(FIRST, "grove")], names=["t", "v"]),
    )
    monkeypatch.setattr(owner, "sample", lambda: sample)
    monkeypatch.setattr(
        Wave, "cluster_features", lambda wave: baseline if wave.year == FIRST else pd.DataFrame()
    )
    with pytest.warns(NullIndexKeyWarning, match="market="):
        result = owner._add_market_index(sample[["v"]], column="Region")
    assert result.index.droplevel("m").equals(sample.index)
    markets = result.index.get_level_values("m").astype("string")
    assert markets.equals(pd.Index(["Green", pd.NA, "Amber", "Blue"], dtype="string"))
    assert "market_fallback" not in result.attrs


@pytest.mark.parametrize("failure", ["loader", "mapper", "column"])
@pytest.mark.parametrize("other_label", [pd.NA, "Amber"])
def test_missing_household_region_does_not_hide_lookup_errors(monkeypatch, failure, other_label):
    owner = ll.Country("GhanaSPS")
    sample = pd.DataFrame(
        {"v": ["tree", "tree"], "Region": [other_label, pd.NA]},
        index=pd.MultiIndex.from_tuples([("oak", FIRST), ("elm", GAP)], names=["i", "t"]),
    )
    clusters = pd.DataFrame(
        {"Rural" if failure == "column" else "Region": ["Blue"]},
        index=pd.MultiIndex.from_tuples([(FIRST, "tree")], names=["t", "v"]),
    )
    error = KeyError("invented lookup failure")

    def fail(*args):
        raise error

    # An empty declared script wave makes _market_lookup call the Country loader.
    wave = SimpleNamespace(
        data_scheme=["cluster_features"], resources={},
        cluster_features=lambda: pd.DataFrame() if failure == "loader" else clusters,
    )
    monkeypatch.setattr(ll.Country, "__getitem__", lambda self, year: wave)
    monkeypatch.setattr(owner, "sample", lambda: sample)
    monkeypatch.setattr(owner, "cluster_features", fail)
    monkeypatch.setattr(owner, "_apply_categorical_mappings", fail)
    with pytest.raises(KeyError) as caught:
        owner._add_market_index(sample, column="Region")
    if failure == "column":
        assert "Region" in str(caught.value)
    else:
        assert caught.value is error


def _keys(frame, names=("i", "t")):
    return pd.MultiIndex.from_arrays(
        [frame.index.get_level_values(k) for k in names], names=names
    )


def _check_members(actual, expected):
    # Reindexing alone gives both legitimate gaps and substituted keys a blank.
    same = (actual.is_unique and expected.is_unique and
            actual.isin(expected).all() and expected.isin(actual).all())
    assert same, "source membership differs"


def _check_sample(sample, source):
    _check_members(sample.index, source.index)
    aligned = source.reindex(sample.index)
    for field in ("v", "Region"):
        matches = sample[field].astype("string").equals(aligned[field].astype("string"))
        assert matches, "sample field differs from cover"


@pytest.mark.parametrize("wave", [FIRST, GAP, LAST])
def test_blank_market_or_equal_ea_counts_cannot_hide_a_substitution(monkeypatch, wave):
    keys = pd.MultiIndex.from_product([["oak", "elm"], [wave]], names=["i", "t"])
    source = pd.DataFrame({"v": "grove", "Region": pd.NA if wave == GAP else "Blue"}, index=keys)
    _check_sample(source.iloc[::-1], source)
    substitute = source.rename(index={"oak": "ash"}, level="i")
    with pytest.raises(AssertionError, match="source membership"):
        _check_sample(substitute, source)
    with pytest.raises(AssertionError, match="source membership"):
        _check_members(keys.take([1, 1]), keys)

    def characteristics(**options):
        return substitute.set_index("v", append=True)

    owner = SimpleNamespace(household_characteristics=characteristics)
    monkeypatch.setattr(ll, "Country", lambda name: owner)
    with pytest.raises(AssertionError, match="source membership"):
        _check_markets("household_characteristics", {"waves": [wave]}, source, keys)


def test_food_only_households_need_their_own_source_evidence(monkeypatch):
    # Only oak is covered by the sample. Both elm and ash would lack Region.
    rows = pd.DataFrame({"i": ["oak", "elm"], "t": FIRST, "s": "purchased"})
    members = pd.MultiIndex.from_frame(rows)
    cover = rows.iloc[:1].set_index(["i", "t"]).assign(v="grove", Region="Blue")

    def acquired(market=None, **options):
        level = "m" if market else "v"
        if market:
            warnings.warn("market='Region' missing", NullIndexKeyWarning)
        out = rows.assign(Quantity=1)
        out[level] = ["Blue" if market else "grove", pd.NA]
        return out.set_index(["i", "t", level, "s"])

    monkeypatch.setattr(ll, "Country", lambda name: SimpleNamespace(food_acquired=acquired))
    _check_markets("food_acquired", {"waves": [FIRST]}, cover, members)
    rows.loc[1, "i"] = "ash"
    with pytest.raises(AssertionError, match="source membership"):
        _check_markets("food_acquired", {"waves": [FIRST]}, cover, members)


def test_held_entry_points_hide_reader_errors_in_rendered_failures(tmp_path):
    """Exercise a real fixture and a real test under rewriting, using invented errors."""
    probe = tmp_path / "test_private.py"
    probe.write_text("""
from tests.test_gh140_ghanasps_cluster_features import (
    ll, source_households, test_last_wave_household_labels_agree_with_the_separate_region_codes,
)

def fail(*args):
    raise ValueError("invented-private-reader-detail")

ll.Country = fail

def test_read(source_households):
    pass
""", encoding="utf-8")
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, "PYTHONPATH": str(root), "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
    for key in ("PYTEST_ADDOPTS", "PYTEST_PLUGINS"):
        env.pop(key, None)
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--noconftest", "--color=no",
         "--showlocals", "--tb=long", probe.name],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60,
    )
    report = run.stdout + run.stderr
    assert run.returncode == 1
    assert "1 failed" in report and "1 error" in report
    assert "source_households failed during a held comparison" in report
    assert "region_codes failed during a held comparison" in report
    assert "invented-private-reader-detail" not in report


@pytest.fixture(scope="module")
@private_held_check
def source_households():
    owner = ll.Country("GhanaSPS")
    parts = []
    for wave, file, key, field, count in [
        (FIRST, "key_hhld_info.dta", "hhno", "id1", 5009),
        (GAP, "01a_consent.dta", "FPrimary", None, 4774),
        (LAST, "00_hh_info.dta", "FPrimary", "region", 5669),
    ]:
        columns = [key] + ([field] if field else []) + (["id3"] if wave == FIRST else [])
        raw = local_tools.get_dataframe(owner[wave].file_path / "Data" / file, columns=columns)
        ids = raw[key].map(local_tools.format_id)
        ea = (raw.id3.map(lambda x: local_tools.format_id(x, 3))
              if wave == FIRST else ids.str[-6:-3])
        labels = raw[field].astype("string") if field else pd.NA
        part = pd.DataFrame({"i": ids, "t": wave, "Region": labels, "v": ea}).set_index(["i", "t"])
        valid = (len(part) == count and part.index.is_unique and ids.notna().all() and
                 ea.notna().all() and ea.nunique() == 334)
        assert valid, "unexpected household cover"
        if field:
            complete = labels.notna().all() and labels.nunique() == 10
            assert complete, "incomplete source labels"
        parts.append(part)
    return pd.concat(parts)


@pytest.mark.requires_s3
@private_held_check
def test_last_wave_household_labels_agree_with_the_separate_region_codes():
    data = ll.Country("GhanaSPS")[LAST].file_path / "Data"
    names = local_tools.get_dataframe(
        data / "00_comm_info.dta", columns=["regioncode", "regionname"], convert_categoricals=False
    ).drop_duplicates().set_index("regioncode").regionname
    unique = names.index.is_unique and len(names) == names.nunique() == 10
    assert unique, "ambiguous code lookup"
    households = local_tools.get_dataframe(data / "00_hh_info.dta", columns=["r_code", "region"])
    expected = households.r_code.map(names).astype("string")
    matches = expected.notna().all() and households.region.astype("string").equals(expected)
    assert matches, "household region and code differ"


@pytest.mark.requires_s3
@private_held_check
def test_sample_and_cluster_coverage_at_their_declared_grains(source_households):
    owner = ll.Country("GhanaSPS")
    sample = owner.sample()
    _check_sample(sample, source_households)
    _check_sample(owner.sample(waves=[GAP]), source_households.xs(GAP, level="t", drop_level=False))
    later = sample.xs(LAST, level="t")
    mixed = later.groupby("v").Region.nunique().gt(1).sum() == 215
    assert mixed, "unexpected within-EA variation"

    clusters = owner.cluster_features()
    correct_grain = (clusters.index.names == ["t", "v"] and clusters.index.is_unique and
                     set(clusters.columns) == {"Region", "Rural"} and
                     set(clusters.index.get_level_values("t")) == {FIRST} and len(clusters) == 334)
    assert correct_grain, "unexpected cluster projection"
    baseline = sample.xs(FIRST, level="t")
    by_ea = clusters.droplevel("t")
    all_eas = sample.v.isin(by_ea.index).all()
    assert all_eas, "sample EA absent from baseline"
    for column in clusters:
        matches = baseline[column].astype("string").equals(baseline.v.map(by_ea[column]).astype("string"))
        assert matches, "cluster and baseline sample disagree"
    differences = later.Region.ne(later.v.map(by_ea.Region)).sum() == 443
    assert differences, "household and baseline geography comparison differs"
    absent = owner.cluster_features(waves=[GAP, LAST]).empty
    assert absent, "unexpected later-wave clusters"
    combined = ll.Feature("cluster_features")(["GhanaSPS"])
    matches = combined.xs("GhanaSPS", level="country").equals(clusters)
    assert matches, "Feature and Country disagree"
    with pytest.raises(KeyError, match="District"):
        owner.sample(market="District")


@pytest.fixture(scope="module")
@private_held_check
def eligible_households(source_households):
    """Check the roster keys before applying GhanaSPS residence and demographic filters."""
    owner = ll.Country("GhanaSPS")
    roster = owner.household_roster()
    _check_members(_keys(roster).unique(), source_households.index)
    for wave, count in [(FIRST, 18889), (GAP, 16356), (LAST, 19006)]:
        file, key = ("S1D.dta", "hhno") if wave == FIRST else ("01b2_roster.dta", "FPrimary")
        raw = local_tools.get_dataframe(
            owner[wave].file_path / "Data" / file, columns=[key, "hhmid"], convert_categoricals=False
        )
        correct_size = len(raw) == count
        assert correct_size, "unexpected source roster size"
        people = pd.MultiIndex.from_arrays(
            [raw[k].map(local_tools.format_id) for k in (key, "hhmid")], names=["i", "pid"]
        )
        _check_members(_keys(roster.xs(wave, level="t"), ("i", "pid")), people)
    age = pd.to_numeric(roster.Age, errors="coerce")
    away = pd.to_numeric(roster.MonthsAway, errors="coerce")
    residents = away.notna() & (away.lt(12) | age.lt(1))
    eligible = residents & age.notna() & roster.Sex.notna()
    members = _keys(roster.loc[eligible]).unique()
    coverage = members.get_level_values("t").value_counts().to_dict()
    complete = coverage == {FIRST: 5007, GAP: 4762, LAST: 5661}
    assert complete, "eligible household coverage changed"
    return members


def _source_food_keys(owner):
    """Read household membership independently of the sample, by source."""
    parts = []
    for wave, file in [
        (FIRST, "S11A.dta"),
        (GAP, "11a_foodcomsumption_prod_purch.dta"),
        (LAST, "11a_foodconsumption_prod_purch.dta"),
    ]:
        key = "hhno" if wave == FIRST else "FPrimary"
        fields = {
            "purchased": ("s11a_ci", "s11a_cii", "s11a_ciii"),
            "produced": ("s11a_bi", "s11a_bii", "s11a_biii"),
            "inkind": ("s11a_di", "s11a_dii", "s11a_diii"),
        } if wave == FIRST else {
            "purchased": ("purchasedquant", "purchasedcedis"),
            "produced": ("producedquant", "producedcedis"),
            "inkind": ("receivedgiftquant", "receivedgiftcedis"),
        }
        columns = [key] + [name for group in fields.values() for name in group]
        raw = local_tools.get_dataframe(
            owner[wave].file_path / "Data" / file, columns=columns, convert_categoricals=False
        )
        for source, (quantity, money, *minor) in fields.items():
            value = raw[money].fillna(0)
            if minor:
                value = value + raw[minor[0]].fillna(0) / 100
            keep = raw[quantity].fillna(0).ne(0) | value.ne(0)
            ids = raw.loc[keep, key].drop_duplicates().map(local_tools.format_id)
            parts.append(pd.DataFrame({"i": ids, "t": wave, "s": source}))
    return pd.MultiIndex.from_frame(pd.concat(parts))


@pytest.fixture(scope="module")
@private_held_check
def food_members(source_households):
    owner = ll.Country("GhanaSPS")
    acquired = owner.food_acquired()
    names = ("i", "t", "s")
    members = _keys(acquired, names).unique()
    _check_members(members, _source_food_keys(owner))
    households = _keys(acquired)
    orphan = ~households.isin(source_households.index)
    expected_gap = (orphan.sum() == 690 and len(households[orphan].unique()) == 29 and
                    (households[orphan].get_level_values("t") == FIRST).all())
    assert expected_gap, "unexpected gap between food and cover households"
    # Derived methods filter acquisitions differently. Take the exact membership
    # for each requested mode from the checked input before either market call.
    expected = {"food_acquired": members}
    for table, derive, options in [
        ("food_expenditures", transformations.food_expenditures_from_acquired, {}),
        ("food_prices", transformations.food_prices_from_acquired, {"units": "unitvalue"}),
        ("food_quantities", transformations.food_quantities_from_acquired, {"units": "units"}),
    ]:
        expected[table] = _keys(derive(acquired, **options), names).unique()
    return expected


def _check_markets(table, options, source, members):
    method = getattr(ll.Country("GhanaSPS"), table)
    plain = method(**options)
    waves = options.get("waves", [FIRST, GAP, LAST])
    complete = set(plain.index.get_level_values("t")) == set(waves)
    assert complete, "requested wave coverage differs"
    members = members[members.get_level_values("t").isin(waves)]
    keys = _keys(plain, members.names)
    _check_members(keys.unique() if "s" in members.names else keys, members)
    expected = source.reindex(_keys(plain))
    clusters = pd.Series(plain.index.get_level_values("v"), index=expected.index, dtype="string")
    matches = clusters.equals(expected.v.astype("string"))
    assert matches, "cluster assignment differs from household cover"
    # Keep one hash per row so the test needs only one full table at a time.
    control = pd.util.hash_pandas_object(plain.droplevel("v"), index=True)
    del plain
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        result = method(market="Region", **options)
    fallback = ("market_fallback" in result.attrs or
                any(issubclass(w.category, MarketFallbackWarning) for w in seen))
    assert not fallback, "unexpected country market"
    preserved = pd.util.hash_pandas_object(result.droplevel("m"), index=True).equals(control)
    assert preserved, "market changed rows or measurements"
    actual = pd.Series(result.index.get_level_values("m"), index=_keys(result), dtype="string")
    matches = actual.equals(expected.Region.astype("string"))
    assert matches, "market differs from source"
    reported = any(issubclass(w.category, NullIndexKeyWarning) and "market=" in str(w.message)
                   for w in seen)
    correct_warning = reported == actual.isna().any()
    assert correct_warning, "unexpected missing market warning status"


@pytest.mark.requires_s3
@pytest.mark.parametrize("options", [{}, {"waves": [GAP]}, {"waves": [GAP, LAST]}])
@private_held_check
def test_household_markets_match_source_and_preserve_every_row(options, source_households,
                                                              eligible_households):
    _check_markets("household_characteristics", options, source_households, eligible_households)


@pytest.mark.requires_s3
@pytest.mark.parametrize("table,options", [
    ("food_acquired", {}),
    ("food_expenditures", {}),
    ("food_expenditures", {"waves": [FIRST, LAST]}),
    ("food_prices", {"units": "unitvalue"}),
    ("food_quantities", {"units": "units"}),
])
@private_held_check
def test_food_markets_match_source_and_preserve_every_row(table, options, source_households,
                                                         food_members):
    _check_markets(table, options, source_households, food_members[table])
