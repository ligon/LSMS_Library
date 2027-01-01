"""Conditional price checks and in-memory sensitivities for ERHS 1989 (GH #1044)."""
from __future__ import annotations

import ast
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry, _erhs_1989_food_units_audit as audit
from lsms_library import transformations as T
from lsms_library.country import Wave


def _check_aggregate(value):
    """Look inside the result, including DataFrame metadata and unused levels."""
    private = {"hhid", "i", "pid", "q2", "foodcode", "quantity", "value", "mrg_bulk"}
    if isinstance(value, dict):
        assert not private.intersection(value)
        for key, child in value.items():
            _check_aggregate(key)
            _check_aggregate(child)
    elif isinstance(value, (pd.DataFrame, pd.Series)):
        if isinstance(value, pd.DataFrame):
            assert not private.intersection(value.columns)
        else:
            assert value.name not in private
        for axis in value.axes:
            assert not private.intersection(axis.names)
            for level in axis.levels if isinstance(axis, pd.MultiIndex) else [axis]:
                _check_aggregate(level.tolist())
        _check_aggregate(value.attrs)
        _check_aggregate(value.to_numpy().tolist())
    elif isinstance(value, (list, tuple)):
        for child in value:
            _check_aggregate(child)
    elif isinstance(value, str):
        assert not value.startswith("imagined-")
        assert not re.fullmatch(r"\d{5}", value)
    elif isinstance(value, (int, float, np.number)):
        assert not 98001 <= value <= 98010


def _quotes(*cells):
    """Five distinct, invented purchasing households at each imaginary site."""
    return pd.DataFrame(
        [(f"imagined-{site}-{n}", site, item, unit, price, "purchased")
         for site, item, unit, price in cells for n in range(5)],
        columns=["i", "site", "j", "u", "Price", "s"],
    )


def _screen(prices, code, reference, prediction="1", context="1994a_item", source="purchased"):
    table = prices["support"]
    row = table.loc[table.context.eq(context) & table.source.eq(source) &
                    table.code.eq(code) & table.reference.eq(reference) &
                    table.prediction.eq(prediction)]
    assert len(row) == 1
    return row.iloc[0]


def test_d8_scales_can_fit_together_without_a_weekly_kg_anchor():
    weekly = _quotes(*[(site, "Demo grain", code, value) for site in (91, 92)
                       for code, value in (("1", 1300), ("4", 650), ("5", 17), ("15", 13))])
    before = weekly.copy()
    later = _quotes((97, "Demo grain", "Kg", 13), (97, "Demo grain", "Ensira", 17))
    bulk = _quotes(*[(site, "Demo grain", "kg", 13) for site in (91, 92)])
    prices = audit._price_checks(weekly, later, bulk)
    pd.testing.assert_frame_equal(weekly, before)
    _check_aggregate(prices)
    pair = _screen(prices, "1", "4", "1-2", "weekly")
    assert (pair.both_5, pair.median_ratio, pair.result) == (2, 2, "within")
    assert _screen(prices, "1", "4", "100", "weekly").result == "below"
    assert _screen(prices, "1", "15", "100", "weekly").result == "within"
    assert _screen(prices, "4", "15", "50-100", "weekly").result == "within"
    for context in ("1994a_item", "1994a_site", "bulk_kg_if_label"):
        assert _screen(prices, "1", "kg", "100", context).result == "within"
        assert _screen(prices, "4", "kg", "50-100", context).result == "within"
        assert _screen(prices, "4", "kg", "1", context).result == "above"
    assert _screen(prices, "5", "ensira").result == "within"
    assert _screen(prices, "5", "tassa").result == "unresolved"
    assert _screen(prices, "15", "kg").result == "within"


@pytest.mark.parametrize("reference", [0.665, 0.667])
def test_absent_unpriced_or_unmapped_rows_cannot_support_a_scale(reference):
    weekly = _quotes((91, "Demo", "1", 100), (91, "Demo", "4", 1),
                     (92, "Demo liquid", "14", pd.NA), (92, "Demo", "15", 0),
                     (93, "Demo liquid", "14", np.inf), (93, "Demo", "15", np.nan))
    excluded = _quotes((91, "Demo", "5", 11), (92, "Demo", "15", 1)).assign(s=None)
    later = _quotes((97, "Demo", "kg", reference), (97, "Demo", "Tassa", 11),
                    (97, "Demo liquid", "litre", 14))
    prices = audit._price_checks(pd.concat([weekly, excluded]), later, weekly.iloc[:0])
    assert _screen(prices, "4", "kg").result == "within"
    assert _screen(prices, "4", "kg", "50-100").result == "below"
    for code, unit in (("5", "tassa"), ("14", "litre"), ("15", "kg")):
        row = _screen(prices, code, unit)
        assert row.result == "unresolved" and row.both_5 == 0 and pd.isna(row.median_ratio)


def test_reference_units_and_sources_are_independent_and_sites_can_disagree():
    weekly = _quotes((91, "Demo liquid", "14", 29), (91, "Demo paste", "4", 11),
                     (92, "Demo paste", "4", 1100))
    produced = _quotes((91, "Demo liquid", "14", 2900)).assign(s="produced")
    weekly = pd.concat([weekly, produced], ignore_index=True)
    later = _quotes((97, "Demo liquid", "litre", 29), (97, "Demo liquid", "kg", 2900),
                    (97, "Demo paste", "kg", 11))
    prices = audit._price_checks(weekly, later, weekly.iloc[:0])
    assert _screen(prices, "14", "litre").result == "within"
    assert _screen(prices, "14", "litre", source="produced").result == "above"
    assert _screen(prices, "14", "litre", source="inkind").result == "unresolved"
    site = _screen(prices, "4", "kg", context="1994a_site")
    assert (site.within, site.above, site.result) == (1, 1, "unresolved")
    pooled = _screen(prices, "4", "kg")
    assert (pooled.wide, pooled.result) == (1, "unresolved")
    later.loc[later.u.eq("litre"), "Price"] *= 100
    moved = audit._price_checks(weekly, later, weekly.iloc[:0])
    assert _screen(moved, "14", "litre").result == "below"
    assert _screen(moved, "14", "litre").median_ratio == pytest.approx(.01)
    pd.testing.assert_series_equal(site, _screen(moved, "4", "kg", context="1994a_site"))


def test_repeated_household_or_other_item_cannot_supply_a_reference():
    weekly = _quotes((91, "Demo meal", "15", 13), (91, "Demo spice", "15", 13))
    later = _quotes((97, "Demo meal", "kg", 13)).assign(i="imagined-single")
    result = audit._price_checks(weekly, later, weekly.iloc[:0])
    screen = _screen(result, "15", "kg")
    assert (screen.cells, screen.matched, screen.both_3, screen.result) == (2, 1, 0, "unresolved")
    assert result["comparisons"].empty


def test_no_later_prices_keeps_the_weekly_comparison_conditional():
    weekly = _quotes((91, "Demo meal", "1", 1300), (91, "Demo meal", "4", 13))
    result = audit._price_checks(weekly, _quotes(), _quotes())
    assert _screen(result, "1", "4", "100", "weekly").result == "within"
    assert _screen(result, "1", "4", "1-2", "weekly").result == "above"
    for prediction in ("1", "50-100"):
        assert _screen(result, "4", "kg", prediction).result == "unresolved"


def test_linkage_counts_households_once_and_preserves_ambiguity():
    # Fictitious 98xxx range, two invented sites and fictitious later keys.
    food = pd.DataFrame({"hhid": range(98001, 98011), "site": [91] * 9 + [92]})
    roster = food.iloc[[0, 1, 2, 3, 6]]
    demo = pd.DataFrame([
        (-98001, 88, 9001), (98001, 88, 9001),  # same link twice
        (98002, 88, 9002), (98002, 88, 9003),   # two keys, same name
        (98003, 88, 9004), (98003, 89, 9004),   # competing names
        (98004.5, 88, 9005),                     # would match if truncated
        (98005, 88, 9006), (98006, 88, 9006),   # one key, two targets
        (98007, 88, 9007), (98008, 88, 9008), (98009, 88, 9009),
    ], columns=["q2", "q1c", "hhid"])
    edges = audit._backlinks(demo, {88: "North", 89: "South"})
    link = audit._site_links(pd.concat([food, food]), roster, edges)
    _check_aggregate(link)
    sites = link["sites"]
    assert sites.households.tolist() == [9, 1]
    assert sites.linked.tolist() == [8, 0]
    assert sites.one_to_one.tolist() == [4, 0]
    assert sites.named_households.tolist() == [7, 0]
    assert sites.names.tolist() == [("North",), ()]
    assert sites.named_areas.tolist() == [1, 0]
    assert link["distinct_links"] == 10 and link["conflicting_names"] == 1
    assert link["multiple_later_keys"] == 2 and link["multiple_earlier_keys"] == 1
    assert link["linked_in_roster"] == 4 and link["one_to_one_in_roster"] == 2
    with pytest.raises(ValueError, match="integral"):
        audit._site_links(food.assign(hhid=food.hhid + .25), roster, edges)


def test_linked_prices_use_only_the_households_own_unambiguous_area():
    weekly = _quotes((91, "Demo grain", "4", 13)).assign(i=range(98001, 98006))
    later = _quotes((87, "Demo grain", "kg", 13), (88, "Demo grain", "kg", 1300))
    later["v"] = later.site
    roster = pd.DataFrame({"hhid": weekly.i})
    demo = pd.DataFrame({"q2": weekly.i, "q1c": 87, "hhid": range(9001, 9006)})
    edges = audit._backlinks(demo, {87: "North", 88: "South"})
    same = audit._linked_areas(weekly, later, edges, roster)
    assert _screen(same, "4", "kg", context="1994a_area").median_ratio == 1
    # Both a missing roster member and an ambiguous link cost support.
    ambiguous = pd.concat([demo, demo.iloc[:1].assign(q1c=88)])
    for fewer in (audit._linked_areas(weekly, later, edges, roster.iloc[1:]),
                  audit._linked_areas(weekly, later, audit._backlinks(ambiguous, {}), roster)):
        assert fewer["households"] == 4
        assert _screen(fewer, "4", "kg", context="1994a_area").result == "unresolved"


def test_document_checks_bind_to_the_active_command_and_variable():
    noise = """* RECODE q16_5d (1=9).
               COMMENT GET FILE='r1p1s6.sav'. MATCH FILES /FILE=* /BY wrong.
               /* RECODE q16_5d (2=9). */ RECODE another (3=9)."""
    assert audit._credit_recode(noise) == {}
    assert audit._credit_merge(noise) == {}
    assert audit._credit_recode("TITLE 'Notes. RECODE q16_5d (1=9). End'.") == {}
    command = "RECODE q16_5d (1 = 2) (3=5)"
    assert audit._credit_recode(noise + "\n" + command + ".") == {1: 2, 3: 5}
    assert audit._credit_recode(command + " (1=7).") == {}
    assert audit._credit_recode(command + " INTO other.", "into unit1234") == {}
    merge = "MATCH FILES /FILE=* /TABLE='lookup.sav' /RENAME (p1989 = x) /BY item1234 q1b."
    assert audit._credit_merge("GET FILE='other_r1p1s6.sav'. " + merge) == {}
    assert audit._credit_merge("GET FILE='r1p1s6.sav'. MATCH FILES /FILE=* /TABLE='/BY x'.") == {}
    assert audit._credit_merge("GET FILE='r1p1s6.sav'. " + merge) == {
        "by": ["item1234", "q1b"], "renames_p1989": True,
    }


def _acquisitions():
    """A shared item, distinct hypothetical weights, one unknown and two waves."""
    rows = []
    for wave, unit, n, quantity, price in (
        ("1989", "4", 8, 2, 13), ("1989", "5", 8, 3, 6.5),
        ("1989", "1", 2, .2, 1300), ("1989", T.U_UNKNOWN, 1, 7, 13),
        ("1994a", "Kg", 8, 2, 13), ("1994a", "Tassa", 8, 3, 19.5),
    ):
        for k in range(n):
            rows.append((f"imagined-{wave}-{k}", wave, "91", "Demo meal", unit, "purchased",
                         quantity, price * quantity))
    idx = ["i", "t", "v", "j", "u", "s"]
    result = pd.DataFrame(rows, columns=[*idx, "Quantity", "Expenditure"]).set_index(idx)
    result.attrs["country"] = "EthiopiaRHS"
    return result


def test_inventory_reconciles_each_key_and_measure_and_withholds_anomalies():
    acquired = _acquisitions()
    early = acquired.xs("1989", level="t").reset_index()
    raw = pd.DataFrame({
        "hhid": early.i, "site": 91, "j": early.j, "source": 1,
        "unitcode": pd.to_numeric(early.u.replace(T.U_UNKNOWN, "0")),
        "quantity": early.Quantity, "value": early.Expenditure, "mrg_bulk": 1,
    })
    fraction = raw.iloc[:1].assign(unitcode=23.75, source=np.nan)
    raw = pd.concat([raw, raw.iloc[:1], fraction], ignore_index=True)
    before = raw.copy()
    inventory = audit._inventory(raw, acquired)
    _check_aggregate(inventory)
    pd.testing.assert_frame_equal(raw, before)
    assert inventory["by_code"].loc[23.75].tolist() == [1, 0, 0]
    assert inventory["by_code"].loc[4].tolist() == [9, 9, 8]
    with pytest.raises(ValueError, match="unitcode"):
        audit._inventory(raw.drop(columns="unitcode"), acquired)
    with pytest.raises(ValueError, match="fractional"):
        audit._inventory(raw.fillna({"source": 2}), acquired)
    # A permutation can preserve every count while changing the weekly keys.
    swapped = raw.copy()
    swapped.loc[[1, 18], "hhid"] = swapped.loc[[18, 1], "hhid"].to_numpy()
    with pytest.raises(ValueError, match="acquisition keys"):
        audit._inventory(swapped, acquired)
    with pytest.raises(ValueError, match="values or observed clusters"):
        audit._inventory(raw.assign(value=raw.value + 1), acquired)
    with pytest.raises(ValueError, match="values or observed clusters"):
        audit._inventory(raw.assign(site=92), acquired)


def test_simulation_checks_coverage_by_key_and_pooling_by_value():
    frame = _acquisitions()
    before = frame.copy()
    metric = {"1": "100 kg", "4": "kg"}
    result = audit._simulations(frame, {
        "one": {"1": "100 kg"}, "metric": metric, "shared": {**metric, "5": "Tassa"},
    }, {})
    pd.testing.assert_frame_equal(frame, before)
    _check_aggregate(result)
    scenarios = result["scenarios"]
    raw = scenarios["raw"]
    assert raw["sources_1989"] == {"none": 19}
    assert raw["kgvalue_rows"] == raw["kg_rows"] == 0
    assert raw["carried_by_unit"] == {"4": 16, "5": 24}
    assert raw["later_kg"] == pytest.approx(52)
    one = scenarios["one"]
    assert one["kgvalue_rows"] == 2 and not one["all_native_keys"]
    assert one["missing_native_keys"] == 16
    full = scenarios["metric"]
    assert full["kg_1989"] == pytest.approx(16 + 12 + 40)
    assert full["inferred_kg"] == pytest.approx(12)
    assert full["kg_rows"] == 8 and full["kgvalue_rows"] == 18
    assert full["all_native_keys"] and full["later_kg_change"] == 0
    assert not any(full["later_change"]["prices"].values())
    shared = scenarios["shared"]
    assert shared["later_change"]["prices"] == {"lost": 0, "added": 0, "changed": 8}
    assert shared["later_kg_change"] != 0
    # Equal lengths alone can hide simultaneous losses, additions and changes.
    a = pd.Series([2., 4., np.nan], index=["a", "b", "c"])
    b = pd.Series([np.nan, 8., 2.], index=["c", "b", "d"])
    assert audit._difference(a, b) == {"lost": 1, "added": 1, "changed": 1}
    # Values at identical keys are checked after undoing the kg conversion.
    key = pd.MultiIndex.from_tuples([("1989", "91", "4")], names=["t", "v", "u"])
    weights = pd.Series([2.], index=key)
    unit = pd.Series([6.], index=key.droplevel("v"))
    with pytest.raises(ValueError, match="Price times weight"):
        audit._coverage(unit, unit, unit, weights, {})


def test_reject_stale_baselines_and_nonreversible_changes():
    frame = _acquisitions()
    with pytest.raises(ValueError, match="single-country"):
        audit._relabel(frame.reset_index(), {})
    with pytest.raises(ValueError, match="raw 1989"):
        audit._relabel(frame.rename(index={"4": "Kg"}, level="u"), {})
    with pytest.raises(ValueError, match="observed codes"):
        audit._relabel(frame, {"15": "kg"})
    with pytest.raises(ValueError, match="observed codes"):
        audit._relabel(frame, {T.U_UNKNOWN: "kg"})
    with pytest.raises(ValueError, match="own new label"):
        audit._relabel(frame, {"4": "kg", "5": "kg"})
    with pytest.raises(ValueError, match="cannot be overridden"):
        audit._simulations(frame, {"raw": {"4": "kg"}}, {})


def test_country_factor_and_exclusion_are_both_honored():
    options = {"unit_kg": {"Demo measure": 31.}, "no_kg": [("Demo meal", "5")]}
    scenario = {"declared": {"1": "Demo measure", "4": "kg"}}
    run = audit._simulations(_acquisitions(), scenario, options)["scenarios"]["declared"]
    assert run["sources_1989"] == {"metric": 10, "none": 9}
    assert run["kg_1989"] == pytest.approx(16 + .4 * 31)
    assert run["kgvalue_rows"] == 10 and run["carried_by_unit"] == {"5": 24}


def test_diagnostic_remains_outside_build_code():
    name = "_erhs_1989_food_units_audit"
    root = Path(ll.__file__).resolve().parent
    for path in root.rglob("*.py"):
        if path.resolve() == Path(audit.__file__).resolve():
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                assert name not in (getattr(node, "module", "") or ""), path
                assert all(name not in alias.name for alias in node.names), path
    assert _build_registry._BUILD_TRANSFORMS
    for key, (fn, _) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert parts and name not in repr(parts) and name not in repr(fn), key


def test_repeat_fingerprints_in_this_process():
    country = ll.Country("EthiopiaRHS", preload_panel_ids=False)
    for wave_name in ("1989", "1994a", "1997"):
        wave = Wave(wave_name, wave_name, country)
        for table in ("food_acquired", "sample"):
            first = wave._input_hash(table)
            assert re.fullmatch("[0-9a-f]{64}", first) and first == wave._input_hash(table)
    for table in ("food_acquired", "sample", "community_prices"):
        first = country._table_cache_hash(table, country.waves)
        assert re.fullmatch("[0-9a-f]{64}", first)
        assert first == country._table_cache_hash(table, country.waves)


@pytest.mark.requires_s3
# nightly: source inventory and simulations from a diagnostic kept outside build code
# (test_diagnostic_remains_outside_build_code). The served EthiopiaRHS units are pinned per pull
# request by test_ethiopiarhs_units_1044.py, the diagnostic's rules by the synthetic tests above.
# No pull-request test repeats the source inventory.
@pytest.mark.nightly
class TestHeldData:
    @pytest.fixture(scope="class")
    def res(self):
        return audit.audit_erhs_1989_food_units()

    def test_full_source_reconciliation_and_disclosure(self, res):
        _check_aggregate(res)
        inv = res["inventory"]
        assert (inv["raw_rows"], inv["bulk_only"], inv["served_households"]) == (2755, 328, 414)
        assert inv["missing_cluster"] == 436
        assert inv["by_source"].to_dict("index") == {
            "purchased": {"coded": 1627, "positive": 1605},
            "produced": {"coded": 412, "positive": 374},
            "inkind": {"coded": 30, "positive": 28},
            "missing": {"coded": 349, "positive": 341},
            "unmapped": {"coded": 9, "positive": 7},
        }
        counts = inv["by_code"]
        assert counts.index.tolist() == [0, .5, 1, 2, 3, 4, 5, 6, 7, 8, 9, 13, 14, 15, 17, 21]
        assert counts.raw.tolist() == [
            20, 1, 32, 1, 152, 536, 822, 74, 69, 315, 272, 3, 82, 27, 11, 10,
        ]
        assert counts.eligible.tolist() == [
            14, 0, 32, 0, 145, 486, 716, 64, 41, 242, 209, 3, 75, 27, 7, 8,
        ]
        assert (counts.eligible - counts.served).loc[lambda x: x.ne(0)].to_dict() == {9: 1}
        assert inv["raw_by_site"] == dict(enumerate([618, 394, 223, 398, 396, 199, 199], 1))
        for code, site in ((1, 1), (15, 7), (21, 6)):
            assert inv["site_counts"][code] == 1 and (code, site) in inv["supported_sites"]
        assert all(inv["site_counts"][code] == 7 for code in (4, 5, 9))
        assert inv["cereals_at_1"] == 32 and inv["oil_or_milk_at_14"] == (76, 69)
        for name in ("supported_sites", "supported_items"):
            assert min(inv[name].values()) >= 5

    def test_credit_syntax_is_specific_to_its_variable(self, res):
        docs = res["documents"]
        assert docs["credit"] == {1: 2, 2: 4, 3: 5, 4: 9, 5: 22, 6: 3, 8: 24, 9: 31, 10: 10, 34: 34}
        assert docs["unified"][31] == 95
        assert [docs["credit_labels"][i] for i in (1, 2, 3, 4, 5, 6, 8)] == [
            "100 kg", "Dawla", "Kunna", "Akmada", "Ensira", "Chinet", "Tassa",
        ]
        assert docs["merges"] == {
            "Mergeconvfac": {"by": ["q1a", "q1b", "q1c", "item1234", "unit1234"],
                             "renames_p1989": False},
            "Mergepricekg": {"by": ["item1234", "q1b"], "renames_p1989": False},
            "Mergepricenumber": {"by": ["item1234", "q1b", "unit1234"], "renames_p1989": True},
        }

    def test_partial_backlinks_and_roster_denominators(self, res):
        link = res["linkage"]
        sites = link["sites"]
        assert sites.index.tolist() == list(range(1, 8))
        assert sites.households.tolist() == [68, 55, 99, 59, 63, 100, 39]
        assert sites.linked.tolist() == [64, 54, 88, 44, 56, 8, 0]
        assert sites.linked.equals(sites.named_households)
        assert sites.one_to_one.tolist() == [54, 51, 83, 44, 41, 8, 0]
        assert sites.unmatched.sum() == 169
        assert sites.names.tolist() == [
            ("-Bokafia", "-Karafino", "-Kormargefia", "D.B. -Milki"),
            ("Dinki",), ("Korodegaga",), ("Adele Keke",), ("Gara Godo",), ("Doma",), (),
        ]
        assert (link["distinct_links"], link["conflicting_names"]) == (349, 0)
        assert (link["multiple_later_keys"], link["multiple_earlier_keys"]) == (31, 2)
        assert (link["roster_households"], link["food_in_roster"]) == (338, 279)
        assert (link["linked_in_roster"], link["one_to_one_in_roster"]) == (213, 185)

    def test_purchase_scales_and_limits_of_self_valuations(self, res):
        prices = res["prices"]
        assert prices["site_1"]["purchases_1"] == pytest.approx((9, 52))
        assert prices["site_1"]["bulk_4"] == pytest.approx((123, .53))
        assert _screen(prices, "1", "kg", "100").median_ratio == pytest.approx(47.27273)
        bulk = _screen(prices, "1", "kg", "100", "bulk_kg_if_label")
        assert bulk.both_5 == 1 and bulk.median_ratio == pytest.approx(110.6383)
        four = _screen(prices, "4", "kg", "50-100")
        assert (four.cells, four.matched, four.both_3, four.both_5) == (28, 16, 11, 7)
        assert (four.reports, four.used_reports, four.below) == (432, 353, 7)
        ratios = [four.min_ratio, four.median_ratio, four.max_ratio]
        assert ratios == pytest.approx([.350877, 4 / 7, 1])
        sites = _screen(prices, "4", "kg", context="1994a_site")
        assert (sites.below, sites.within, sites.result) == (4, 13, "unresolved")
        assert (sites.cells, sites.matched, sites.used_reports) == (48, 31, 351)
        details = prices["comparisons"]
        assert details[["n", "n_ref"]].min().min() >= 5
        liquid = details.query("context == '1994a_item' and source == 'purchased' and code == '14'")
        assert liquid.set_index("j").ratio.to_dict() == pytest.approx(
            {"Milk": 1.236667, "Cooking Oil": .75})
        assert prices["birr_17"] == {"priced": 5, "equal": 0}
        assert prices["codes_without_purchases"] == ["21"]
        for code, ref in (("3", "kunna"), ("4", "akmada"), ("5", "ensira"), ("5", "tassa"),
                          ("6", "chinet"), ("7", "kg"), ("8", "tassa"), ("9", "sini"),
                          ("13", "packets"), ("15", "kg"), ("17", "boxes")):
            assert _screen(prices, code, ref).result == "unresolved"
        assert _screen(prices, "15", "kg").both_3 == 0
        assert _screen(prices, "1", "4", "1-2", "weekly").both_3 == 0
        own = _screen(prices, "1", "4", "1-2", "weekly", "produced")
        assert own.median_ratio == pytest.approx(83)
        assert prices["overlap_with_4"]["produced"] == {
            "matched": 19, "singleton": 9, "both_3": 4, "varies": 5,
        }

    def test_same_association_check_on_roster_backed_unique_links(self, res):
        linked = res["prices"]["linked_areas"]
        assert (linked["households"], linked["reports"]) == (149, 919)
        sack = _screen(linked, "4", "kg", "50-100", "1994a_area")
        assert sack.below == 18
        assert [sack.min_ratio, sack.median_ratio, sack.max_ratio] == pytest.approx(
            [.4, .5958, 1.7316], abs=.0001)
        for code in ("1", "15"):
            assert _screen(linked, code, "kg", context="1994a_area").result == "unresolved"

    def test_simulated_kg_and_full_factor_partitions(self, res):
        sim = res["simulation"]
        inv = res["inventory"]
        assert (inv["positive_quantity"], inv["positive_both"]) == (2060, 2006)
        assert sim["native_prices"] == 2003
        assert sim["native_by_source"] == {"purchased": 1601, "produced": 374, "inkind": 28}
        assert (sim["unknown_price_drops"], sim["unknown_quantity_drops"]) == (3, 6)
        runs = sim["scenarios"]
        assert runs["raw"]["later_kg"] == pytest.approx(216751.39, abs=.01)
        assert runs["raw"]["later_price_rows"] == 35544
        assert runs["raw"]["kg_rows"] == 0
        assert runs["1_4_14"]["kg_rows"] == runs["1_4"]["kg_rows"] == 2054
        assert runs["1_4_14"]["inferred_kg"] == pytest.approx(8724.82, abs=.01)
        assert set(runs["raw"]["warnings"]) == {
            "StatedVsInferredKgWarning", "UnpriceableRowsWarning",
        }
        d8 = runs["D8"]["mapping"]
        assert runs["D8_without_15"]["mapping"] == {k: v for k, v in d8.items() if k != "15"}
        assert runs["D9"]["mapping"] == {**d8, "17": "Value"}
        # Changed rows, kg, priced keys, median and the full 1989 source
        # partition in FOOD_KG_FACTOR_LAYERS order.
        expected = {
            "raw":          (0, 0, 0, None, (0, 0, 0, 0, 0, 0, 0, 2068)),
            "only_1":       (32, 875, 32, .722, (0, 32, 0, 0, 0, 0, 0, 2036)),
            "1_as_kg":      (32, 362.50, 1866, 52., (0, 32, 19, 0, 0, 1853, 0, 164)),
            "only_4":       (486, 11798.94, 2003, 1.44, (0, 486, 545, 122, 7, 893, 1, 14)),
            "only_14":      (75, 156.44, 69, 4.8, (0, 75, 0, 0, 0, 0, 0, 1993)),
            "only_15":      (27, 10502.96, 1820, 1.217, (0, 27, 5, 0, 0, 1834, 0, 202)),
            "1_4":          (518, 12229.09, 2003, 1.44, (0, 518, 545, 92, 7, 891, 1, 14)),
            "1_4_14":       (593, 12144.23, 2003, 1.44, (0, 593, 545, 92, 7, 816, 1, 14)),
            "share_3":      (738, 12308.14, 2003, 1.316, (0, 593, 643, 81, 7, 729, 1, 14)),
            "share_5":      (1309, 11522.68, 2003, 1.4, (0, 593, 842, 11, 7, 600, 1, 14)),
            "share_9":      (801, 12141.54, 2003, 1.44, (0, 593, 577, 92, 7, 784, 1, 14)),
            "share_3_5_9":  (1662, 11683.89, 2003, 1.316, (0, 593, 972, 0, 7, 481, 1, 14)),
            "D8":           (2046, 19107.89, 1997, .811, (0, 134, 355, 0, 0, 1557, 0, 22)),
            "D8_without_15": (2019, 26939.62, 1488, .533, (0, 107, 350, 0, 0, 1069, 0, 542)),
            "D9":           (2046, 19100.94, 1991, .811, (0, 134, 355, 0, 0, 1550, 0, 29)),
            "later_lookup": (2054, 51316.11, 1997, 12., (0, 32, 500, 0, 0, 1515, 0, 21)),
        }
        # Only item_unit, unit and none change counts in the later waves.
        later = {
            "share_5": (25948, 13098, 831), "share_3_5_9": (25948, 13098, 831),
            "D8": (25947, 13144, 786), "D9": (25947, 13139, 791),
            "later_lookup": (25943, 13143, 791),
        }
        assert runs.keys() == expected.keys()
        for name, (changed, kg, n, median, early) in expected.items():
            run = runs[name]
            assert run["changed_rows"] == changed
            assert run["kg_1989"] == pytest.approx(kg, abs=.01)
            assert run["kgvalue_rows"] == n
            estimate = None if median is None else pytest.approx(median, abs=.001)
            assert run["kgvalue_median"] == estimate
            assert (run["missing_native_keys"], run["extra_keys"]) == (2003 - n, 0)
            assert run["all_native_keys"] == (n == 2003)
            lost = 6 if name == "D9" else 0
            assert run["native_change"] == {"lost": lost, "added": 0, "changed": 0}
            assert tuple(run["sources_1989"].get(k, 0) for k in T.FOOD_KG_FACTOR_LAYERS) == early
            item, pooled, missing = later.get(name, (25943, 13103, 831))
            total = np.add(early, (0, 12430, item, 530, 0, pooled, 0, missing))
            assert run["kg_factor_sources"] == dict(zip(T.FOOD_KG_FACTOR_LAYERS, total))

    def test_later_effects_even_when_price_counts_are_unchanged(self, res):
        # Kg delta, changed factors, changed prices on common keys, new prices.
        moves = {
            "share_3": (2279.35, 1189, 170, 0), "share_5": (247.92, 1808, 1246, 0),
            "share_9": (56.78, 2293, 2094, 0), "share_3_5_9": (2584.04, 5290, 3510, 0),
            "D8": (-847.72, 1567, 697, 14), "D9": (-854.66, 1562, 697, 13),
            "later_lookup": (-1202.31, 1082, 166, 13),
        }
        for name, run in res["simulation"]["scenarios"].items():
            delta, factors, prices, added = moves.get(name, (0, 0, 0, 0))
            assert run["later_kg_change"] == pytest.approx(delta, abs=.01)
            changes = run["later_change"]
            assert changes["factors"] == {"lost": 0, "added": 0, "changed": factors}
            assert changes["prices"] == {"lost": 0, "added": added, "changed": prices}
            if name not in moves:
                assert not any(count for diff in changes.values() for count in diff.values())
