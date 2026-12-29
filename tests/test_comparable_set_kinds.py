"""The comparable-set kinds after the first: #2112's sale value and #2123's purchase.

Ruling A5 (@ligon 2026-12-20) and ruling U11 (2026-12-19).  Both kinds use the
one screen of ``lsms_library/comparable_sets.py``; the sale-above-harvest kind
is tested in ``test_a5_sale_above_harvest.py``.  What is new here is what a kind
can lack: a unit pair (two amounts of money) or the unit of the part (Uganda's
``plot_inputs`` serves one ``u``, ruling U5(i)).  The counts on the served
frames are the issues' own, cache-gated at the bottom.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import _build_registry as R
from lsms_library import comparable_sets as CS
from lsms_library import quantity_audit as Q
from lsms_library.quantity_audit import (
    PurchaseAboveUseWarning,
    QuantityImplausibleError,
    QuantityImplausibleWarning,
    SaleAboveHarvestWarning,
    SaleValueAboveHarvestValueWarning,
    check_quantities,
    quantity_reports,
)

VALUE = "sale-value-above-harvest-value"
USE = "purchase-above-use"
SALE = "sale-above-harvest"

VALUE_SET = {
    "name": "values", "waves": ["2020"], "units": "not-applicable",
    "conditions": "not-recorded", "crops": "all", "obs": "all",
    "require_value": False, "evidence": "A test set."}
PEST_SET = {
    "name": "pesticide", "waves": ["2020"], "units": ["Kg", "Litre"],
    "part_unit": "same-as-whole", "conditions": "not-recorded",
    "crops": ["Fungicide"], "obs": "all", "require_value": True,
    "evidence": "A test set."}
FERT_SET = dict(PEST_SET, name="fertilizer", units=["Kg"], crops=["Mixed Fertilizer"])
SALE_SET = {
    "name": "sales", "waves": ["2020"], "units": ["Kg"], "conditions": "not-recorded",
    "crops": "all", "obs": "all", "require_value": False, "evidence": "A test set."}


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
    monkeypatch.setattr(CS, "countries_root", lambda: tmp_path)

    def write(data):
        d = tmp_path / "Testland" / "_"
        d.mkdir(parents=True, exist_ok=True)
        (d / CS.REGISTRY_FILE).write_text(yaml.safe_dump(data, sort_keys=False))
        CS._registry.cache_clear()
    write({VALUE: [VALUE_SET], USE: [PEST_SET, FERT_SET]})
    return write


def _crop(i, *, t="2020", q=10.0, sold=5.0, sale=100.0, worth=200.0, unit_sold="Bag",
          plot="1"):
    return {"t": t, "i": i, "plot_id": plot, "crop": "Maize", "u": "Kg",
            "production_obs": "row:1", "Quantity": q, "Quantity_sold": sold,
            "Unit_sold": unit_sold, "Value_sold": sale, "Value_harvested": worth}


def _crops(rows):
    return pd.DataFrame(rows).set_index(
        ["t", "i", "plot_id", "crop", "u", "production_obs"])


def _input(i, *, t="2020", what="Fungicide", u="Litre", used=2.0, bought=1.0, paid=50.0,
           purchased=True):
    return {"t": t, "i": i, "plot_id": "1", "input": what, "u": u, "input_obs": "one",
            "Quantity": used, "Quantity_purchased": bought, "Value_purchased": paid,
            "Purchased": purchased}


def _inputs(rows):
    df = pd.DataFrame(rows).set_index(["t", "i", "plot_id", "input", "u", "input_obs"])
    df["Purchased"] = df["Purchased"].astype("boolean")
    return df


def _buckets(df, kind):
    p = CS._partition(df, CS.KINDS[kind], CS.comparable_sets("Testland", kind))
    ids = df.index.get_level_values("i").to_numpy()[p.pos]
    return ({str(x): CS.BUCKETS[b] for x, b in zip(ids, p.bucket)},
            {str(x) for x, a in zip(ids, p.above) if a})


CROP_ROWS = [
    _crop("below"), _crop("equal", sale=200.0),
    # Unlike quantity units: money is compared, so the row is still judged.
    _crop("above", sale=300.0), _crop("twice", sale=900.0, unit_sold=pd.NA),
    _crop("no_harvest", q=0.0, sale=300.0), _crop("no_worth", worth=np.nan),
    _crop("quantity_only", sale=np.nan), _crop("no_sale", sold=np.nan, sale=np.nan),
    _crop("other_wave", t="2021", sale=900.0),
    _crop("farm", plot="Farm-level", worth=np.nan),
]
INPUT_ROWS = [
    _input("below"), _input("equal", bought=2.0), _input("above", bought=3.0),
    _input("twice", what="Mixed Fertilizer", u="Kg", bought=30.0),
    _input("fert_litre", what="Mixed Fertilizer", bought=30.0),
    _input("unit_unknown", u="Unknown", bought=30.0),
    _input("other_type", what="Other Pesticide", bought=30.0),
    _input("seed", what="Seed", u="Kg", bought=np.nan),
    _input("said_no", bought=30.0, purchased=False),
    _input("no_answer", bought=30.0, purchased=pd.NA),
    _input("unpaid", bought=30.0, paid=np.nan),
    _input("no_use", used=np.nan), _input("no_quantity", bought=np.nan),
    _input("not_bought", bought=np.nan, paid=np.nan, purchased=False),
    _input("other_wave", t="2021", bought=30.0),
]


# ---------------------------------------------------------------------------
# The partition of each kind
# ---------------------------------------------------------------------------

def test_sale_value_against_harvest_value(root):
    got, above = _buckets(_crops(CROP_ROWS), VALUE)
    assert got == {
        "below": "checked", "equal": "checked", "above": "checked", "twice": "checked",
        "no_harvest": "no_whole", "no_worth": "no_whole", "quantity_only": "no_part",
        "other_wave": "outside_set", "farm": "farm_level"}
    assert above == {"above", "twice"}


def test_purchase_against_use(root):
    got, above = _buckets(_inputs(INPUT_ROWS), USE)
    assert got == {
        "below": "checked", "equal": "checked", "above": "checked", "twice": "checked",
        "fert_litre": "unit_outside_set", "unit_unknown": "unit_unrecorded",
        "other_type": "outside_set", "seed": "outside_set", "said_no": "no_part",
        "no_answer": "no_part", "unpaid": "no_value", "no_use": "no_whole",
        "no_quantity": "no_part", "other_wave": "outside_set"}
    assert above == {"above", "twice"}


def test_sets_sharing_a_wave_judge_each_item_by_its_own_set(root):
    # In either order in the file: the item, not the order, picks the set.
    rows = _inputs([_input("p", bought=3.0), _input("f", what="Mixed Fertilizer", bought=3.0)])
    for sets in ([PEST_SET, FERT_SET], [FERT_SET, PEST_SET]):
        root({USE: sets})
        got, _ = _buckets(rows, USE)
        assert got == {"p": "checked", "f": "unit_outside_set"}
        p = CS._partition(rows, CS.KINDS[USE], CS.comparable_sets("Testland", USE))
        assert set(p.set_name) == {"pesticide", "fertilizer"}
        cov = CS.comparable_set_coverage(rows, country="Testland", kind=USE)
        assert cov.loc["2020", "set"] == " + ".join(s["name"] for s in sets)


@pytest.mark.parametrize("kind,frame", [(VALUE, _crops(CROP_ROWS)), (USE, _inputs(INPUT_ROWS))])
def test_coverage_partitions_the_rows(root, kind, frame):
    cov = CS.comparable_set_coverage(frame, country="Testland", kind=kind)
    assert list(cov.index) == ["2020", "2021"]
    assert (cov[list(CS.BUCKETS)].sum(axis=1) == cov["rows"]).all()
    assert cov.loc["2020", "above"] == 2 and cov.loc["2020", "above_twice"] == 1
    assert pd.isna(cov.loc["2021", "set"])


# ---------------------------------------------------------------------------
# The read path
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("kind,table,frame,category,words", [
    (VALUE, "crop_production", _crops(CROP_ROWS), SaleValueAboveHarvestValueWarning,
     ["record more sale value than estimated harvest value", "the survey's currency",
      "rows recording a sale", "1 with no sale value.",
      "2 with no estimated harvest value (or no positive Quantity),"]),
    (USE, "plot_inputs", _inputs(INPUT_ROWS), PurchaseAboveUseWarning,
     ["record more purchased than used", "comparing like units only", "'pesticide + fertilizer'",
      "rows recording a purchase", "1 with no purchase value",
      "3 with no purchased quantity (or Purchased not answered yes)", "keep part of an input"]),
])
@pytest.mark.usefixtures("site_q_detail")
def test_a_report_on_site_q_and_an_unchanged_frame(root, kind, table, frame, category, words):
    before = frame.copy()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = check_quantities(frame, country="Testland", table=table)
    assert out is frame
    pd.testing.assert_frame_equal(frame, before)
    (report,) = [r for r in quantity_reports(country="Testland", table=table)
                 if r.get("site") == kind]
    assert [o["i"] for o in report["offenders"]] == ["twice", "above"]
    assert (report["n_judged"], report["n_implausible"], report["n_above_twice"]) == (4, 2, 1)
    ours = [w for w in caught if w.category is category]
    assert len(ours) == 1 and issubclass(category, QuantityImplausibleWarning)
    text = str(ours[0].message)
    for w in [*words, "NOTHING HAS BEEN CHANGED"]:
        assert w in text, (w, text)
    assert "None" not in text and "{" not in text


def test_a_purchase_report_names_its_own_axes(root):
    (report,) = CS.audit_comparable_sets(_inputs(INPUT_ROWS), country="Testland",
                                         table="plot_inputs")
    first = report["offenders"][0]
    assert (first["j"], first["input_obs"], first["purchase_value"], first["set"]) == (
        "Mixed Fertilizer", "one", 50.0, "fertilizer")
    assert first["ratio"] == 15.0


@pytest.mark.parametrize("table,frame,words", [
    ("crop_production", _crops(CROP_ROWS), "more sale value than"),
    ("plot_inputs", _inputs(INPUT_ROWS), "more purchased than used")])
@pytest.mark.usefixtures("site_q_detail")
def test_strict_raises(root, monkeypatch, table, frame, words):
    monkeypatch.setenv("LSMS_QUANTITY_STRICT", "1")
    with pytest.raises(QuantityImplausibleError, match=words):
        check_quantities(frame, country="Testland", table=table)


def test_the_warnings_are_siblings():
    classes = (SaleAboveHarvestWarning, SaleValueAboveHarvestValueWarning,
               PurchaseAboveUseWarning)
    assert not [(a, b) for a in classes for b in classes if a is not b and issubclass(a, b)]


def test_one_kind_that_cannot_run_does_not_silence_the_other(root):
    root({SALE: [SALE_SET], VALUE: [VALUE_SET]})
    df = _crops([_crop("x", sold=30.0, unit_sold="Kg", sale=900.0)])
    for drop, dead, alive in (("Value_harvested", SaleValueAboveHarvestValueWarning, SALE),
                              ("Unit_sold", None, VALUE)):
        Q._clear_quantity_reports()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            check_quantities(df.drop(columns=[drop]), country="Testland",
                             table="crop_production")
        sites = {r.get("site") for r in quantity_reports(country="Testland")}
        assert alive in sites and sites & {SALE, VALUE} == {alive}
        said = [w for w in caught if "screen could not run" in str(w.message)]
        assert [w.category for w in said] == ([dead] if dead else [])
        if dead:
            assert VALUE in str(said[0].message)


def test_a_declaration_matching_nothing_is_read_on_the_kinds_own_axis(root):
    root({USE: [dict(PEST_SET, crops=["Fungicide", "Fungicyde"], obs=["one", "two"])]})
    got = CS.unmatched_declarations(_inputs([_input("a"), _input("b", u="Kg")]),
                                    country="Testland", table="plot_inputs")
    assert {(u["kind"], u["field"], u["value"]) for u in got} == {
        (USE, "crops", "Fungicyde"), (USE, "obs", "two")}


# ---------------------------------------------------------------------------
# The loader: a file cannot stay silent about a column the kind lacks
# ---------------------------------------------------------------------------

def _without(entry, field):
    return {k: v for k, v in entry.items() if k != field}


@pytest.mark.parametrize("data,message", [
    ({USE: [_without(PEST_SET, "part_unit")]}, "serves no unit for Quantity_purchased"),
    ({USE: [dict(PEST_SET, part_unit="Kg")]}, "part_unit must be 'same-as-whole'"),
    ({SALE: [dict(SALE_SET, part_unit="same-as-whole")]}, "part_unit goes only"),
    ({VALUE: [dict(VALUE_SET, part_unit="same-as-whole")]}, "part_unit goes only"),
    ({VALUE: [dict(VALUE_SET, units=["Kg"])]}, "units must be 'not-applicable'"),
    ({VALUE: [dict(VALUE_SET, units="all")]}, "units must be 'not-applicable'"),
    ({VALUE: [dict(VALUE_SET, exclude_units=["Kg"])]}, "exclude_units needs a unit"),
    ({VALUE: [dict(VALUE_SET, understated_by_up_to=1)]}, "understated_by_up_to needs a unit"),
    ({SALE: [dict(SALE_SET, units="not-applicable")]}, "amounts of money"),
    ({USE: [dict(PEST_SET, conditions="all")]}, "conditions must be 'not-recorded'"),
    ({VALUE: [dict(VALUE_SET, conditions=["dry"])]}, "conditions must be 'not-recorded'"),
    ({VALUE: [dict(VALUE_SET, require_value=True)]}, "require_value must be false"),
    ({USE: [PEST_SET, dict(FERT_SET, crops=["Fungicide", "Mixed Fertilizer"])]}, "also in set"),
    ({USE: [PEST_SET, dict(FERT_SET, crops="all")]}, "also in set"),
    ({USE: [dict(PEST_SET, crops="all"), FERT_SET]}, "also in set"),
])
def test_the_loader_refuses(root, data, message):
    root(data)
    with pytest.raises(CS.ComparableSetError, match=message):
        CS.comparable_sets("Testland")


def test_the_shipped_declarations():
    uganda = CS.comparable_sets("Uganda", USE)
    waves = ["2009-10", "2010-11", "2011-12", "2013-14", "2015-16", "2018-19", "2019-20"]
    for what in ("Fungicide", "Organic Fertilizer"):
        assert sorted(w for s in uganda if what in s.crops for w in s.waves) == waves
    # A fertilizer purchase is asked in kg; only the pesticide question names the use unit.
    assert {s.units for s in uganda if "Organic Fertilizer" in s.crops} == {("Kg",)}
    assert not [s for s in uganda for c in s.crops if c in ("Seed", "Other Pesticide")]
    # GH #2123 counts pesticide types 1 to 6; no 2009-10 record has the last.
    types = {"Insecticide", "Miticide/Acaricide", "Fungicide", "Growth Regulator",
             "Nematicide/Molluscicide", "Rodenticide"}
    for w in waves:
        (pest,) = [s for s in uganda if w in s.waves and "Fungicide" in s.crops]
        assert set(pest.crops) == (types - {"Rodenticide"} if w == "2009-10" else types)
        assert set(pest.units) == {"Kg", "Litre"} and pest.require_value
    # GH #2146.  Code 99 has no label in 2015-16 and one in 2019-20.
    sales = {s.waves: s for s in CS.comparable_sets("Uganda", "sale-above-harvest")}
    assert set(sales) == {("2015-16",), ("2019-20",)}
    assert sales[("2015-16",)].exclude_conditions == ("other_condition",)
    assert not sales[("2019-20",)].exclude_conditions
    assert all(s.exclude_units == ("Others specify",) and s.require_value
               for s in sales.values())
    (nigeria,) = CS.comparable_sets("Nigeria", VALUE)
    assert set(nigeria.waves) == {"2011Q1", "2013Q1"}


def test_the_new_code_is_in_no_fingerprint():
    assert "lsms_library.comparable_sets._check_shape" in R._EXCLUDED_CALLABLES
    parts, seen = [], set()
    for fn, _tables in R._BUILD_TRANSFORMS.values():
        parts += R._closure_parts(fn, seen)
    assert parts
    assert not [p.split("=")[0] for p in parts
                if "comparable_set" in p or "_PURCHASE_ABOVE_USE" in p
                or "_SALE_VALUE_ABOVE" in p or "_COMPARABLE_SET_SITES" in p]


# ---------------------------------------------------------------------------
# The real data, cache-gated
# ---------------------------------------------------------------------------

#: Per wave: (pairs judged, above, above twice).  A movement is a data change to
#: explain, not a pin to bump.  Ledger: .coder/ledger/comparable-sets-20261223.md.
PINNED = {
    # GH #2112's own counts.
    ("Nigeria", "crop_production", VALUE): {"2011Q1": (3535, 127, 63), "2013Q1": (3457, 83, 40)},
    # Pesticide and fertilizer together; the pesticide sets alone are GH #2123's
    # own 4,132 / 64 / 32 (test_the_pesticide_pairs_are_the_issues).
    ("Uganda", "plot_inputs", USE): {
        "2009-10": (797, 35, 25), "2010-11": (646, 15, 6), "2011-12": (821, 0, 0),
        "2013-14": (764, 1, 0), "2015-16": (723, 5, 2), "2018-19": (1123, 21, 11),
        "2019-20": (1032, 10, 2)},
}


@pytest.fixture(scope="module", params=sorted(PINNED))
def served(request):
    import lsms_library as ll
    country, table, kind = request.param
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df = getattr(ll.Country(country), table)()
    return country, table, kind, df, caught


@pytest.mark.requires_s3
class TestServed:
    def test_the_screen_ran_and_every_declaration_matches(self, served):
        country, table, kind, df, caught = served
        ours = [str(w.message) for w in caught if w.category is CS.KINDS[kind].warning]
        assert len(ours) == sum(v[1] > 0 for v in PINNED[country, table, kind].values())
        assert not [m for m in ours if "could not run" in m or "match nothing" in m]
        assert CS.unmatched_declarations(df, country=country, table=table) == []

    def test_the_counts_are_pinned(self, served):
        country, table, kind, df, _ = served
        cov = CS.comparable_set_coverage(df, country=country, kind=kind)
        got = {t: (int(r["checked"]), int(r["above"]), int(r["above_twice"]))
               for t, r in cov.iterrows() if pd.notna(r["set"])}
        assert got == PINNED[country, table, kind]

    def test_the_pesticide_pairs_are_the_issues(self, served):
        country, _, kind, df, _ = served
        if kind != USE:
            pytest.skip("GH #2123 is the purchase kind")
        p = CS._partition(df, CS.KINDS[kind], CS.comparable_sets(country, kind))
        checked = p.bucket == CS.BUCKETS.index("checked")
        pesticide = np.array(["pesticide" in str(s) for s in p.set_name]) & checked
        assert (pesticide.sum(), (pesticide & p.above).sum(),
                (pesticide & p.above_twice).sum()) == (4132, 64, 32)
