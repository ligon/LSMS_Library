"""Ruling A5 (@ligon 2026-12-20): sold above harvested, on declared comparable sets.

A read-time, report-only screen beside Site Q (GH #2140, #2139, #2144).  It
judges only the pairs a country declares comparable in
``countries/<C>/_/comparable_sets.yml``, counts per wave what it cannot judge,
files its reports on Site Q's ledger (``quantity_reports``) under site
``'sale-above-harvest'``, warns ``SaleAboveHarvestWarning`` and raises under
``LSMS_QUANTITY_STRICT``.  It returns its input unchanged and is in no build
fingerprint.

The synthetic tests build a country config in a temporary root.  What the
screen names on the four countries' served frames is pinned at the bottom,
cache-gated.
"""
from __future__ import annotations

import math
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import _build_registry as R
from lsms_library import comparable_sets as CS
from lsms_library import quantity_audit as Q
from lsms_library.comparable_sets import audit_comparable_sets
from lsms_library.paths import countries_root
from lsms_library.quantity_audit import (
    QuantityImplausibleError,
    QuantityImplausibleWarning,
    SaleAboveHarvestWarning,
    check_quantities,
    quantity_reports,
)

SITE = "sale-above-harvest"
INDEX = ["t", "i", "plot_id", "crop", "u", "condition", "production_obs"]

BASE_SET = {
    "name": "test-set",
    "waves": ["2020"],
    "units": ["Kg", "Bag"],
    "conditions": ["dry", "fresh"],
    "crops": ["Maize", "Beans"],
    "obs": [r"reported:G:\d+"],
    "exclude_obs": ["reported:G:48"],
    "require_value": True,
    "evidence": "A test set.",
}


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    Q._clear_quantity_reports()
    CS._registry.cache_clear()
    yield
    Q._clear_quantity_reports()
    CS._registry.cache_clear()


@pytest.fixture
def root(tmp_path, monkeypatch):
    """A countries root holding Testland, with a writer for its file."""
    monkeypatch.setattr(CS, "countries_root", lambda: tmp_path)

    def write(data, country="Testland", raw=None):
        d = tmp_path / country / "_"
        d.mkdir(parents=True, exist_ok=True)
        text = raw if raw is not None else yaml.safe_dump(data, sort_keys=False)
        (d / CS.REGISTRY_FILE).write_text(text)
        CS._registry.cache_clear()
    write({SITE: [dict(BASE_SET)]})
    return write


def _row(i, *, t="2020", plot="1", crop="Maize", u="Kg", cond="dry", obs="reported:G:1",
         q=10.0, sold=5.0, value=100.0, unit_sold=None, cond_sold=None):
    return {"t": t, "i": i, "plot_id": plot, "crop": crop, "u": u, "condition": cond,
            "production_obs": obs, "Quantity": q, "Quantity_sold": sold,
            "Value_sold": value,
            "Unit_sold": u if unit_sold is None else unit_sold,
            "Condition_sold": cond if cond_sold is None else cond_sold}


def _frame(rows, nullable=False):
    df = pd.DataFrame(rows).set_index(INDEX)
    for c in ("Quantity", "Quantity_sold", "Value_sold"):
        df[c] = df[c].astype("Float64" if nullable else "float64")
    if nullable:
        for c in ("Unit_sold", "Condition_sold"):
            df[c] = df[c].astype("string")
    return df


#: One row per bucket, each named for the bucket it must land in.
BUCKET_ROWS = [
    _row("farm_level", plot="Farm-level", q=np.nan, u="Kg", cond="dry"),
    _row("outside_wave", t="2021"),
    _row("outside_crop", crop="Cassava"),
    _row("outside_obs", obs="reported:P:3"),
    _row("outside_obs_excluded", obs="reported:G:48"),
    _row("no_whole", q=0.0),
    _row("no_part", sold=np.nan, value=50.0),
    _row("unit_unrecorded", u="Unknown", unit_sold="Unknown"),
    _row("unit_unrecorded_na", unit_sold=pd.NA),
    _row("unit_mismatch", u="Bag", unit_sold="Kg"),
    _row("unit_outside_set", u="Basket", unit_sold="Basket"),
    _row("condition_unrecorded", cond="unknown_condition", cond_sold="unknown_condition"),
    _row("condition_mismatch", cond="dry", cond_sold="fresh"),
    _row("condition_outside_set", cond="green", cond_sold="green"),
    _row("no_value", value=np.nan),
    _row("checked_below", crop="Beans", cond="fresh", q=10.0, sold=5.0),
    _row("checked_equal", q=10.0, sold=10.0),
    _row("checked_at_tolerance", q=10.0, sold=10.0 * (1 + 5e-7)),
    _row("checked_above", q=10.0, sold=12.0),
    _row("checked_above_twice", u="Bag", q=2.0, sold=5.0),
    _row("no_sale", sold=np.nan, value=np.nan),
    _row("no_sale_zero", sold=0.0, value=0.0),
]
EXPECTED = {
    "farm_level": "farm_level", "outside_wave": "outside_set", "outside_crop": "outside_set",
    "outside_obs": "outside_set", "outside_obs_excluded": "outside_set",
    "no_whole": "no_whole", "no_part": "no_part", "unit_unrecorded": "unit_unrecorded",
    "unit_unrecorded_na": "unit_unrecorded", "unit_mismatch": "unit_mismatch",
    "unit_outside_set": "unit_outside_set", "condition_unrecorded": "condition_unrecorded",
    "condition_mismatch": "condition_mismatch",
    "condition_outside_set": "condition_outside_set", "no_value": "no_value",
    "checked_below": "checked", "checked_equal": "checked", "checked_at_tolerance": "checked",
    "checked_above": "checked", "checked_above_twice": "checked",
}


def _buckets(df, country="Testland"):
    p = CS._partition(df, CS.KINDS[SITE], CS.comparable_sets(country, SITE))
    i = p.labels["i"]
    ids = df.index.get_level_values("i").to_numpy()[p.pos]
    return {str(x): CS.BUCKETS[b] for x, b in zip(ids, p.bucket)}, p, i


# ---------------------------------------------------------------------------
# The partition
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("nullable", [False, True])
def test_every_sale_lands_in_exactly_one_bucket(root, nullable):
    df = _frame(BUCKET_ROWS, nullable=nullable)
    got, p, _ = _buckets(df)
    assert got == EXPECTED                      # no_sale rows are not sale rows
    assert (p.bucket >= 0).all()
    above = {str(x) for x, a in zip(df.index.get_level_values("i").to_numpy()[p.pos], p.above) if a}
    twice = {str(x) for x, a in zip(df.index.get_level_values("i").to_numpy()[p.pos],
                                    p.above_twice) if a}
    assert above == {"checked_above", "checked_above_twice"}
    assert twice == {"checked_above_twice"}


def test_coverage_counts_partition_the_rows(root):
    df = _frame(BUCKET_ROWS)
    cov = CS.comparable_set_coverage(df, country="Testland")
    assert list(cov.index) == ["2020", "2021"]
    for t, row in cov.iterrows():
        assert sum(int(row[b]) for b in CS.BUCKETS) == int(row["rows"])
        assert sum(int(row[f"outside_set_{r}"]) for r in CS.OUTSIDE_REASONS) == int(row["outside_set"])
    assert pd.isna(cov.loc["2021", "set"]) and cov.loc["2021", "outside_set_wave"] == 1
    assert cov.loc["2020", "checked"] == 5 and cov.loc["2020", "above"] == 2
    assert cov.loc["2020", "above_twice"] == 1
    assert (cov.loc["2020", "outside_set_crop"], cov.loc["2020", "outside_set_obs"]) == (1, 2)


def test_conditions_not_recorded_and_all(root):
    rows = [_row("a", cond=None, cond_sold=None, sold=12.0),
            _row("b", cond="dry", cond_sold="fresh", sold=12.0),
            _row("c", cond="other", cond_sold="other", sold=12.0)]
    root({SITE: [dict(BASE_SET, conditions="not-recorded")]})
    got, _, _ = _buckets(_frame(rows))
    assert got == {"a": "checked", "b": "checked", "c": "checked"}
    root({SITE: [dict(BASE_SET, conditions="all", exclude_conditions=["other"])]})
    got, _, _ = _buckets(_frame(rows))
    assert got == {"a": "condition_unrecorded", "b": "condition_mismatch",
                   "c": "condition_outside_set"}


def test_units_all_compares_label_equality_only(root):
    rows = [_row("a", u="Basket", sold=12.0), _row("b", u="Others specify", sold=12.0),
            _row("c", u="Bag", unit_sold="Basket")]
    root({SITE: [dict(BASE_SET, units="all", exclude_units=["Others specify"])]})
    got, _, _ = _buckets(_frame(rows))
    assert got == {"a": "checked", "b": "unit_outside_set", "c": "unit_mismatch"}


def test_a_declared_shortfall_makes_a_close_pair_indeterminate_never_a_flag(root):
    rows = [_row("equal", q=50.0, sold=50.0), _row("close", q=50.0, sold=49.5),
            _row("below", q=50.0, sold=49.0), _row("above", q=50.0, sold=51.0)]
    root({SITE: [dict(BASE_SET, understated_by_up_to=0.999)]})
    got, p, _ = _buckets(_frame(rows))
    assert got == {"equal": "indeterminate", "close": "indeterminate",
                   "below": "checked", "above": "checked"}
    assert p.above.sum() == 1


def test_require_value_false_judges_a_sale_with_no_value(root):
    root({SITE: [dict(BASE_SET, require_value=False)]})
    got, _, _ = _buckets(_frame([_row("a", value=np.nan, sold=12.0)]))
    assert got == {"a": "checked"}


# ---------------------------------------------------------------------------
# The read path: Site Q's channels, report only
# ---------------------------------------------------------------------------

@pytest.mark.usefixtures("site_q_detail")
def test_check_quantities_files_a_report_and_changes_nothing(root):
    df = _frame(BUCKET_ROWS)
    before = df.copy()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = check_quantities(df, country="Testland", table="crop_production")
    assert out is df
    pd.testing.assert_frame_equal(df, before)
    reports = [r for r in quantity_reports(country="Testland", table="crop_production")
               if r.get("site") == SITE]
    assert len(reports) == 1
    r = reports[0]
    assert (r["wave"], r["column"], r["compared_to"], r["direction"]) == (
        "2020", "Quantity_sold", "Quantity", "high")
    assert (r["n_judged"], r["n_implausible"], r["n_above_twice"]) == (5, 2, 1)
    assert [o["i"] for o in r["offenders"]] == ["checked_above_twice", "checked_above"]
    assert r["counts"]["rows"] == 19 and r["counts"]["farm_level"] == 1
    for key in ("site", "table", "column", "direction", "wave", "rows", "n_judged",
                "n_implausible"):                 # what bench/feature_audit/scan.py exports
        assert key in r
    ours = [w for w in caught if issubclass(w.category, SaleAboveHarvestWarning)]
    assert len(ours) == 1 and issubclass(ours[0].category, QuantityImplausibleWarning)
    text = str(ours[0].message)
    assert "NOTHING HAS BEEN CHANGED" in text and "LSMS_QUANTITY_STRICT" in text
    assert "1 held at Farm-level" in text and "1 in two different units" in text


def test_a_wave_with_nothing_above_files_no_report(root):
    df = _frame([_row("a"), _row("b", u="Bag", crop="Beans", cond="fresh", q=4.0, sold=4.0)])
    with warnings.catch_warnings():
        warnings.simplefilter("error", SaleAboveHarvestWarning)
        check_quantities(df, country="Testland", table="crop_production")
    assert not [r for r in quantity_reports(country="Testland") if r.get("site") == SITE]


@pytest.mark.usefixtures("site_q_detail")
def test_strict_raises(root, monkeypatch):
    monkeypatch.setenv("LSMS_QUANTITY_STRICT", "1")
    with pytest.raises(QuantityImplausibleError, match="record more sold than harvested"):
        check_quantities(_frame(BUCKET_ROWS), country="Testland", table="crop_production")


def test_a_country_with_no_file_and_another_table_are_untouched(root):
    df = _frame(BUCKET_ROWS)
    with warnings.catch_warnings():
        warnings.simplefilter("error", SaleAboveHarvestWarning)
        assert CS.audit_comparable_sets(df, country="Nowhere", table="crop_production") == []
        assert CS.audit_comparable_sets(df, country="Testland", table="plot_inputs") == []
        check_quantities(df, country="Nowhere", table="crop_production")
    assert CS.comparable_set_coverage(df, country="Nowhere").empty


def test_a_refused_file_fails_the_read_rather_than_could_not_run(root):
    root(None, raw=f"{SITE}:\n  - name: x\n    colour: red\n")
    with pytest.raises(CS.ComparableSetError, match="unknown field"):
        check_quantities(_frame(BUCKET_ROWS), country="Testland", table="crop_production")
    assert not issubclass(CS.ComparableSetError, (ValueError, KeyError, RuntimeError))


def test_a_screen_that_cannot_run_says_so(root):
    df = _frame(BUCKET_ROWS).drop(columns=["Value_sold"])
    with pytest.warns(SaleAboveHarvestWarning, match="could not run"):
        out = check_quantities(df, country="Testland", table="crop_production")
    assert out is df


def test_a_declaration_matching_nothing_warns(root):
    root({SITE: [dict(BASE_SET, units=["Kg", "Bagg"], obs=[r"reported:G:\d+", "nothing:.*"])]})
    df = _frame([_row("a")])
    um = CS.unmatched_declarations(df, country="Testland")
    assert {(u["field"], u["value"]) for u in um} == {("units", "Bagg"), ("obs", "nothing:.*"),
                                                      ("crops", "Beans"),
                                                      ("conditions", "fresh")}
    with pytest.warns(SaleAboveHarvestWarning, match="match nothing"):
        CS.audit_comparable_sets(df, country="Testland", table="crop_production")
    # A declared wave the frame does not hold is not reported (a waves= subset).
    assert CS.unmatched_declarations(_frame([_row("a", t="2021")]), country="Testland") == []


# ---------------------------------------------------------------------------
# The loader refuses what it does not know
# ---------------------------------------------------------------------------

def _set(**change):
    s = dict(BASE_SET)
    for k, v in change.items():
        if v is _DROP:
            s.pop(k)
        else:
            s[k] = v
    return s


_DROP = object()

REFUSALS = [
    ({"price-above-cost": [_set()]}, "unknown comparison kind"),
    ({SITE: [_set(colour="red")]}, "unknown field"),
    ({SITE: [_set(evidence=_DROP)]}, "lacks required"),
    ({SITE: [_set(), _set(waves=["2021"])]}, "two sets are named"),
    ({SITE: [_set(), _set(name="other")]}, "also in set"),
    ({SITE: [_set(units=["Kg", 50])]}, "quote numbers"),
    ({SITE: [_set(waves=[2020])]}, "quote numbers"),
    ({SITE: [_set(units=["Kg", "Kg"])]}, "twice"),
    ({SITE: [_set(units=["Kg", "Unknown"])]}, "never comparable"),
    ({SITE: [_set(conditions=["dry", "unknown_condition"])]}, "never comparable"),
    ({SITE: [_set(exclude_units=["Kg"])]}, "only with units: all"),
    ({SITE: [_set(exclude_conditions=["dry"])]}, "only with conditions: all"),
    ({SITE: [_set(obs=["reported:(G"])]}, "not a regular expression"),
    ({SITE: [_set(crops="some")]}, "non-empty list"),
    ({SITE: [_set(conditions="none")]}, "non-empty list"),
    ({SITE: [_set(require_value="yes")]}, "require_value"),
    ({SITE: [_set(understated_by_up_to=-1)]}, "understated_by_up_to"),
    ({SITE: [_set(understated_by_up_to=math.inf)]}, "understated_by_up_to"),
    ({SITE: [_set(understated_by_up_to=True)]}, "understated_by_up_to"),
    ({SITE: [_set(evidence="  ")]}, "no evidence"),
    ({SITE: []}, "non-empty list of sets"),
    ([_set()], "top level must be a mapping"),
]


@pytest.mark.parametrize("data,message", REFUSALS)
def test_the_loader_refuses(root, data, message):
    root(data)
    with pytest.raises(CS.ComparableSetError, match=message):
        CS.comparable_sets("Testland")


def test_invalid_yaml_is_refused(root):
    root(None, raw=f"{SITE}: [\n")
    with pytest.raises(CS.ComparableSetError, match="not valid YAML"):
        CS.comparable_sets("Testland")


#: The served waves each shipped file declares.  The cache-gated class below
#: checks that every one of them is held and matched on the served frame.
SHIPPED = {
    "Malawi": {"2010-11", "2013-14", "2016-17", "2019-20"},
    "Ethiopia": {"2013-14", "2015-16", "2018-19", "2021-22"},
    "Nigeria": {"2011Q1", "2013Q1"},
    "Uganda": {"2015-16", "2019-20"},
}


def test_every_shipped_file_loads():
    files = sorted(countries_root().glob(f"*/_/{CS.REGISTRY_FILE}"))
    assert {f.parent.parent.name for f in files} == set(SHIPPED)
    for f in files:
        country = f.parent.parent.name
        sets = CS.comparable_sets(country, SITE)
        assert {w for s in sets for w in s.waves} == SHIPPED[country]


def test_the_file_is_not_a_build_input():
    from lsms_library.country import _BUILD_INPUT_SUFFIXES
    assert CS.REGISTRY_FILE.rsplit(".", 1)[1] not in {s.lstrip(".") for s in _BUILD_INPUT_SUFFIXES}


# ---------------------------------------------------------------------------
# The cache: report-only code on the read path, in no build fingerprint
# ---------------------------------------------------------------------------

_ENTRY_POINTS = (
    "lsms_library.comparable_sets.audit_comparable_sets",
    "lsms_library.comparable_sets.screen_comparable_sets",
    "lsms_library.comparable_sets.comparable_set_coverage",
    "lsms_library.comparable_sets.unmatched_declarations",
    "lsms_library.comparable_sets.comparable_sets",
    "lsms_library.comparable_sets.format_report",
    "lsms_library.comparable_sets._partition",
    "lsms_library.comparable_sets._registry",
    "lsms_library.comparable_sets._parse_registry",
    "lsms_library.quantity_audit.check_quantities",
)
_TOKEN = "lsms_library.comparable_sets."


def _a_future_build_callable(df):
    """A module-level build-path caller of the screen, the call site the exclusion
    defends against."""
    return audit_comparable_sets(df, country="X", table="crop_production")


def test_the_entry_points_are_excluded():
    for name in _ENTRY_POINTS:
        assert name in R._EXCLUDED_CALLABLES, name


def test_the_exclusion_keeps_the_screen_out_and_this_test_can_fail(monkeypatch):
    with_exclusion = R._closure_parts(_a_future_build_callable, set())
    assert not [p for p in with_exclusion if p.startswith(_TOKEN)]
    monkeypatch.setattr(R, "_EXCLUDED_CALLABLES",
                        R._EXCLUDED_CALLABLES - set(_ENTRY_POINTS))
    # Without the exclusion the walk enters the module: it either folds it, or
    # refuses KINDS (a dict of dataclasses) as an un-serialisable constant.
    try:
        without = R._closure_parts(_a_future_build_callable, set())
    except TypeError as exc:
        assert "'Kind'" in str(exc), exc
    else:
        assert [p for p in without if p.startswith(_TOKEN)], "the probe is vacuous"


def test_no_shipped_fingerprint_contains_the_screen():
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    assert parts
    assert not [p.split("=")[0] for p in parts
                if p.startswith(_TOKEN) or "_SALE_ABOVE_HARVEST_SITE" in p]


# ---------------------------------------------------------------------------
# The real data, cache-gated
# ---------------------------------------------------------------------------

#: Per country and wave: (pairs judged, rows above, rows above twice,
#: indeterminate).  Measured cold at base 04325397a with this screen (node steps
#: a5-m3 and the head build); the issues' own counts are in the ledger
#: (.coder/ledger/a5-sale-screen-20261220.md).  A movement here is a data change
#: to explain, not a pin to bump.
PINNED = {
    "Malawi": {"2010-11": (2878, 70, 50, 0), "2013-14": (1001, 15, 10, 0),
               "2016-17": (2989, 75, 43, 0), "2019-20": (4289, 101, 70, 0)},
    # Ethiopia W2 (142, 12, 10, 13) -> (155, 13, 10, 0), GH #1959 (a), 2026-12-21:
    # the W2 section 11 grams are read, so no pair is indeterminate; the 13 are judged
    # and one, a Barley sale of 50 kg + 1 g beside a 50 kg harvest, is above.
    "Ethiopia": {"2013-14": (155, 13, 10, 0), "2015-16": (39, 1, 1, 0),
                 "2018-19": (15, 1, 1, 0), "2021-22": (40, 2, 1, 0)},
    # GH #2218 adds 1,242 and 2,266 same-size A3 pairs. The original pairs and
    # both additions are pinned separately in test_gh2218_nigeria_sale_sizes.
    "Nigeria": {"2011Q1": (3446, 108, 72, 0), "2013Q1": (3317, 60, 32, 0)},
    # 2015-16: GH #2146's own pairs, 3,634 + 2,802 judged, 48 + 5 above, 27 + 2 twice.
    "Uganda": {"2015-16": (6436, 53, 29, 0), "2019-20": (5777, 4, 2, 0)},
}


@pytest.fixture(scope="module", params=sorted(PINNED))
def served(request):
    import lsms_library as ll
    country = request.param
    Q._clear_quantity_reports()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df = ll.Country(country).crop_production()
    reports = [r for r in quantity_reports(country=country, table="crop_production")
               if r.get("site") == SITE]
    return country, df, caught, reports


@pytest.mark.requires_s3
class TestServed:
    def test_the_screen_ran_and_every_declaration_matches(self, served):
        country, df, caught, _ = served
        assert not [w for w in caught if issubclass(w.category, SaleAboveHarvestWarning)
                    and ("could not run" in str(w.message) or "match nothing" in str(w.message))]
        assert CS.unmatched_declarations(df, country=country) == []

    def test_the_counts_are_pinned(self, served):
        country, df, _, reports = served
        cov = CS.comparable_set_coverage(df, country=country)
        got = {t: (int(r["checked"]), int(r["above"]), int(r["above_twice"]),
                   int(r["indeterminate"]))
               for t, r in cov.iterrows() if pd.notna(r["set"])}
        assert got == PINNED[country]
        assert {r["wave"]: r["n_implausible"] for r in reports} == {
            t: v[1] for t, v in PINNED[country].items()}
