"""#1951 GhanaLSS independent visit evidence and measurement controls.

Synthetic records drive every exact count assertion. Held checks use broad
aggregate patterns and grade invariants only. No household conversion.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, _build_registry
from lsms_library import _ghanalss_visit_status_audit as audit


# ---------------------------------------------------------------------------
# Fast offline synthetic unit tests (no S3 / no L1 blobs required)
# ---------------------------------------------------------------------------


def test_wave_cover_schema_inventory_covers_all_seven_waves():
    inv = audit.wave_cover_schema_inventory()
    assert list(inv["wave"]) == list(audit.GHANALSS_WAVES)
    by_w = inv.set_index("wave")

    assert by_w.loc["1987-88", "evidence_tier"] == "round_dates_only_no_visit_result"
    assert bool(by_w.loc["1987-88", "has_per_visit_result"]) is False
    assert bool(by_w.loc["1987-88", "own_prod_separate_recall"]) is True

    assert by_w.loc["1988-89", "evidence_tier"] == "section_result_only"
    assert bool(by_w.loc["1988-89", "has_section_result"]) is True
    assert bool(by_w.loc["1988-89", "own_prod_separate_recall"]) is True

    assert bool(by_w.loc["1991-92", "stratified_schedule"]) is True
    assert pd.isna(by_w.loc["1991-92", "scheduled_consumption_asks"])

    for w in ("1998-99", "2005-06", "2012-13"):
        assert bool(by_w.loc[w, "has_per_visit_result"]) is True
        assert bool(by_w.loc[w, "has_per_visit_date"]) is True
        assert bool(by_w.loc[w, "stratified_schedule"]) is False

    assert by_w.loc["1998-99", "recall_basis_expected"] == "config-comment"
    assert by_w.loc["2012-13", "recall_basis_expected"] == "config-comment"

    assert by_w.loc["2016-17", "evidence_tier"] == "hh_binary_summary_only"
    assert bool(by_w.loc["2016-17", "has_per_visit_result"]) is False
    assert bool(by_w.loc["2016-17", "has_per_visit_date"]) is False
    assert bool(by_w.loc["2016-17", "has_hh_final_status"]) is True


def _ids(*names):
    return pd.Index(names, dtype="string", name="i")


def _dates(*day):
    return pd.to_datetime([f"2040-03-{d:02d}" if d else None for d in day])


def _sheet(ids, visits, dates, results=None):
    rows = pd.DataFrame({"i": ids, "visit": visits, "date": _dates(*dates)})
    if results is not None:
        rows["result"] = results
    return rows


def _readings(*names, visits=(2, 3)):
    df = pd.DataFrame({"i": list(names), **{str(v): 0.0 for v in visits}})
    values = audit._measurement(df, {str(v): v for v in visits})
    return {"food_purchase_expenditure": values, "food_own_quantity": values}


def test_duplicate_household_rows_unknown_and_absence_are_distinct():
    hh = _ids("left", "right", "missing", "blank")
    page = pd.DataFrame({
        "i": ["left", "left", "right", "right", "blank"],
        "status": ["done", "done", "done", None, None],
    })
    seen = audit._household_status(page.i, page.status, hh)
    assert seen.to_list() == ["duplicate_agree", "duplicate_conflict", "no_page", "unknown"]
    shuffled = page.iloc[::-1]
    pd.testing.assert_series_equal(seen, audit._household_status(shuffled.i, shuffled.status, hh))


def test_round_dates_increasing_or_not_never_stand_for_acceptance():
    first = _dates(3, 3, 3, 3, 3, None, None)
    second = _dates(3, 2, 6, 21, None, 3, None)
    assert audit._round_status(first.to_series(index=range(7)), second.to_series(index=range(7))).tolist() == [
        "same_day", "reversed", "outside_fortnight_band", "ordered_in_band",
        "no_second", "no_first", "both_missing_or_invalid",
    ]
    parts = pd.DataFrame({"d": [1, 31, 2.5, 1, None], "m": [4, 4, 4, 4, 4],
                          "y": [55, 55, 55, 0, 55]})
    dates = audit._parse_dmy(parts, "d", "m", "y", short=True)
    assert dates.notna().to_list() == [True, False, False, False, False]


def test_section_result_can_exist_without_second_date_or_y00a(monkeypatch):
    """A missing Round 2 date cannot erase a Y00B result."""
    a = pd.DataFrame({
        "i": ["undated", "no_section"], "DAY1": 12, "MO1": 5, "YR1": 53,
        "DAY2": [np.nan, 22], "MO2": 5, "YR2": 53,
    })
    b = pd.DataFrame({
        "i": ["undated", "no_a", "blank", "no_section"],
        "SECTION": [12, 12, 12, 11], "RESULT1": [1, 2, np.nan, 1],
        "RESULT2": [np.nan, 1, np.nan, np.nan],
    })
    b = b.assign(DAY1=22, MO1=5, YR1=53, DAY2=np.nan, MO2=np.nan, YR2=np.nan)
    c = pd.DataFrame({"i": ["only_c"]})
    pages = {"Data/Y00A.DAT": a, "Data/Y00B.DAT": b, "Data/Y00C.DAT": c}
    monkeypatch.setattr(audit, "_read", lambda w, f: pages[f])
    monkeypatch.setattr(audit, "_read_dct_variable_names", lambda *args: ["HID"])
    readings = _readings("no_a", visits=[1])
    readings["food_own_value_per_occasion"] = readings.pop("food_own_quantity")
    monkeypatch.setattr(audit, "_source_measurements", lambda *args: (readings, {}))
    monkeypatch.setattr(audit, "_release", lambda x: x)
    out = audit.audit_wave_1988_89()
    assert out["households"] == 5
    assert out["section_by_round"]["complete/no_second"] == 1
    assert out["section_by_round"]["partial/no_page"] == 1
    assert out["section_by_round"]["no_page/ordered_in_band"] == 1
    assert out["section_by_round"]["blank/no_page"] == 1
    assert out["section_by_checkup"]["partial/complete"] == 1
    assert out["section_result2_date"]["complete_undated"] == 1
    assert out["dispositions"]["food_own_value_per_occasion"] == {"withhold_nonrecall": 5}
    assert out["dispositions"]["food_purchase_expenditure"] == {"withhold_no_visit_result": 5}


def test_measurements_distinguish_absence_blank_zero_and_other_payloads():
    ids = ["zero", "absent", "blank", "positive", "negative", "bad", "marker", "mixed"]
    hh = _ids(*ids)
    df = pd.DataFrame({
        "i": ["zero", "blank", "positive", "negative", "bad", "marker", "mixed", "mixed"],
        "v": [0, np.nan, 7.5, -9, "non-numeric", 1e100, 0, 14.75],
    })
    before = df.copy(deep=True)
    data = audit._measurement(df, {"v": 2})
    flags = audit._observed(data.cells.reindex(audit._grid(hh, [2]), fill_value=0))
    for key, expected in [
        ("zero", "only_zero_among_reported"), ("absent", "no_source_row"),
        ("blank", "all_blank"), ("negative", "negative"), ("positive", "positive"),
        ("bad", "invalid"), ("marker", "marker"),
    ]:
        assert flags.loc[(key, 2), expected]
    assert flags.loc[("mixed", 2), ["zero", "positive"]].all()
    assert not flags.loc[("mixed", 2), "only_zero_among_reported"]
    assert not flags.loc[("marker", 2), "positive"]
    assert flags["zero"].sum() == 2
    pd.testing.assert_frame_equal(df, before)


def test_both_directions_by_measurement_with_independent_cover():
    hh = _ids("blank", "absent", "partial", "na", "clear", "unknown", "dup", "undated")
    df = _sheet(["blank", "partial", "na", "clear", "unknown", "dup", "dup", "undated"],
                [2] * 8, [3] * 7 + [None], [None, 2, 3, 1, 11, 1, 2, 1])
    before = df.copy(deep=True)
    page = audit._page(df, hh, [2], third="not_applicable")
    pur = pd.DataFrame({"i": hh.drop("clear"), "v": 2.75})
    own = pd.DataFrame({"i": ["na", "clear"], "v": [0.75, 0]})
    readings = {"purchase": audit._measurement(pur, {"v": 2}),
                "own": audit._measurement(own, {"v": 2})}
    result, outside = audit._compare(readings, hh, [2], pages={"source": page})
    assert not outside.any()
    p = result["purchase"]["source"]
    assert p["complete_dated"]["no_source_row"] == 1
    assert p["complete_dated"]["zero"] == 0
    for name in ("no_page_unlinked", "blank_dated", "partial_dated", "not_applicable_dated",
                 "duplicate_unlinked", "unknown_dated", "complete_unlinked"):
        assert p[name]["positive"] == 1
    assert result["own"]["source"]["complete_dated"]["zero"] == 1
    assert result["own"]["source"]["partial_dated"]["positive"] == 0
    pd.testing.assert_frame_equal(df, before)


def test_blank_markers_and_malformed_numbers_remain_separate():
    df = pd.DataFrame({"i": ["x"] * 4, "v": [None, "  ", ".", "unreadable"]})
    cells = audit._measurement(df, {"v": 2}).cells
    assert cells.loc[("x", 2), "blank"] == 3
    assert cells.loc[("x", 2), "invalid"] == 1
    states = audit._result(df.v)
    assert states.to_list() == ["blank", "blank", "blank", "unknown"]


def test_reports_extra_status_and_food_without_approving_subset():
    hh = _ids("wrong_code", "only_food", "unknown_code", "valid")
    rows = _sheet([name for name in hh for _ in (2, 3)], [2, 3] * len(hh),
                  [1, 4] * len(hh), [1] * (2 * len(hh)))
    extras = _sheet(["wrong_code", "unknown_code"], [9, None], [7, 8], [2, 1])
    page = audit._page(pd.concat([rows, extras], ignore_index=True), hh, [2, 3])
    food = pd.DataFrame({"i": ["only_food"], "v": [12.5]})
    readings = {"food_purchase_expenditure": audit._measurement(food, {"v": 9})}
    out = audit._assess({"main": page}, [], {}, readings, hh, [2, 3], "main", {})
    assert out["pages"]["main"]["unexpected_or_null_rows"] == 2
    assert out["household_blockers"]["unexpected_measurement"] == 1
    assert out["measurements"]["food_purchase_expenditure"]["outside_calendar_cells"]["positive"] == 1
    assert out["dispositions"]["food_purchase_expenditure"] == {
        "withhold_unresolved_cover": 3, "complete_cover_pending_ruling": 1,
    }


def test_missing_cover_or_measurement_identity_fails_closed():
    with pytest.raises(ValueError, match="Unkeyed"):
        audit._universe(pd.Series(["alpha", pd.NA]))
    df = pd.DataFrame({"i": ["unexpected"], "x": 0})
    with pytest.raises(ValueError, match="outside household"):
        audit._compare({"test": audit._measurement(df, {"x": 2})}, _ids("first"), [2])


def test_nonfood_and_screen_exclusions_and_glss7_distinct_payloads(monkeypatch):
    table = pd.DataFrame({"Preferred Label": ["dish", ""], "Code_9b": [71, 82],
                          "Code_8h": [53, np.nan]})
    monkeypatch.setattr(audit, "df_from_orgfile", lambda *args, **kwargs: table)
    p = pd.DataFrame({"i": list("abcd"), "freqcd": [71, 82, 71, 35],
                      "s9bq1a": [0.0, 1.25, 4.25, 6.75], "s9bq1b": [3.5, np.nan, np.nan, 7]})
    o = pd.DataFrame({"i": list("abc"), "foodcd": 53, "s8hq1": [1, 2, np.nan],
                      "s8hq3q": [2.25, 3.75, 1.5]})
    monkeypatch.setattr(audit, "_read", lambda w, path, **kw: p if "9b" in path else o)
    reads, counts = audit._source_measurements("2016-17", [2])
    assert counts["purchase"]["unknown_item"] == 1
    assert reads["module_purchase_expenditure"].cells.positive.sum() == 3
    assert reads["nonfood_purchase_expenditure"].cells.positive.sum() == 1
    assert reads["food_purchase_expenditure"].cells.positive.sum() == 1
    assert reads["food_purchase_quantity"].cells.positive.sum() == 1
    assert reads["food_purchase_quantity"].cells.loc[("a", 2), "positive"] == 1
    assert reads["food_purchase_expenditure"].cells.loc[("a", 2), "positive"] == 0
    assert reads["food_own_quantity"].cells.positive.sum() == 2
    assert reads["screen_excluded_own_quantity"].cells.positive.sum() == 1
    assert audit._food_selection("2005-06", o, purchases=False)["food_selected"].sum() == 1
    with pytest.raises(ValueError, match="Unexpected questionnaire"):
        audit._source_measurements("2016-17", [2, 3])


@pytest.fixture
def glss6_inputs(monkeypatch):
    """A shared 9B/8H table, changed item text and a nonstandard yes code."""
    items = pd.DataFrame({
        "Preferred Label": ["fruit", "grain", "snack", ""],
        "Code_9b": [701., np.nan, 703., 704.],
        "Code_8h": [701., 702., np.nan, np.nan],
        "Label_8h": ["obsolete spelling", "stable", None, None],
    })
    dictionaries = {"s8hq1": {71: "yes", 1: "no"},
                    "foodcd": {701: "current spelling", 702: "stable"}}
    own = pd.DataFrame({
        "hid": ["first", "second", "third", "fourth", "fifth"],
        "foodcd": [701., 702., 701., np.nan, 799.],
        "s8hq1": [71., 71., 1., np.nan, 1.],
        **{f"s8hq{q}": [0. if q == 3 else 8., np.nan, 11., 11., 11.]
           for q in range(3, 9)},
    })
    purchases = pd.DataFrame({
        "hid": ["first", "second", "third"],
        "freqcd": [701., 703., 704.],
        **{f"s9bq{q}": [2., 4., 7.] for q in range(1, 7)},
    })

    def read(path, *, categories_only=False, convert_categoricals=True):
        if categories_only:
            assert path.endswith("sec8h.dta")
            return dictionaries
        assert not convert_categoricals
        return own if path.endswith("sec8h.dta") else purchases

    monkeypatch.setattr(audit, "get_dataframe", read)
    monkeypatch.setattr(audit, "df_from_orgfile", lambda *args, **kwargs: items)
    return own, items, dictionaries


def test_glss6_numeric_items_labelled_screener_and_separate_visit_states(glss6_inputs):
    own, items, _ = glss6_inputs
    original = items.copy()
    readings, rows = audit._source_measurements("2012-13", range(2, 8))
    assert rows["own"] == {
        "module_rows": 5, "food_selected": 2, "known_blank_label": 0,
        "screen_excluded": 1, "unknown_item": 0, "unknown_item_screen_excluded": 2,
    }
    assert rows["purchase"]["food_selected"] == 2
    assert rows["purchase"]["known_blank_label"] == 1
    assert items.equals(original)
    assert own["s8hq1"].iloc[0] == 71
    slots = readings["food_own_quantity"].cells
    assert slots.loc[("first", 2), "zero"] == 1
    assert slots.loc["first", "positive"].sum() == 5
    assert slots.loc["second", "blank"].sum() == 6
    assert set(slots.index.get_level_values("visit")) == set(range(2, 8))
    assert readings["module_own_quantity"].cells.positive.sum() == 23
    assert readings["screen_excluded_own_quantity"].cells.positive.sum() == 6


@pytest.mark.parametrize("field, invalid", [
    ("Code_8h", 701.), ("Code_8h", 702.5), ("Preferred Label", " "),
])
def test_glss6_rejects_invalid_shared_dictionary_keys(glss6_inputs, field, invalid):
    _, items, _ = glss6_inputs
    items.loc[1, field] = invalid
    with pytest.raises(ValueError, match="Ambiguous food lookup|integer Code_8h"):
        audit._source_measurements("2012-13", range(2, 8))


@pytest.mark.parametrize("invalid", [np.nan, 701.5, 799.])
def test_glss6_rejects_unknown_affirmative_items(glss6_inputs, invalid):
    own, _, _ = glss6_inputs
    own.loc[0, "foodcd"] = invalid
    with pytest.raises(ValueError, match="^GLSS6 affirmative foodcd missing from Code_8h$"):
        audit._source_measurements("2012-13", range(2, 8))


def test_glss6_requires_the_stata_affirmative_label(glss6_inputs):
    _, _, dictionaries = glss6_inputs
    dictionaries["s8hq1"].clear()
    with pytest.raises(ValueError, match="lacks the affirmative label"):
        audit._source_measurements("2012-13", range(2, 8))


def test_glss3_locality_uses_cluster_field_not_id_prefix_or_inferred_protocol():
    # Deliberately share the household-key prefix across separate clusters.
    hh = _ids("SYN_first", "SYN_second", "SYN_absent", "SYN_unknown")
    pov = pd.DataFrame({"i": hh[:3], "clust": [12, 12345, 75]})
    local = pd.Series(["urban", "urban", "urban", "no_page"], index=hh)
    first = _sheet([hh[0]] * 11, range(1, 12), list(range(1, 12)), [1] * 11)
    second = _sheet([hh[1]] * 8, range(1, 9), list(range(1, 9)), [1] * 8)
    b = pd.concat([first, second], ignore_index=True)
    page = audit._page(b, hh, range(1, 12), third="not_applicable")
    profiles = audit._date_patterns(pov, b, page, local)
    assert profiles["urban_cluster_pattern"] == {
        "no_grid": 1, "no_valid_late_date": 1, "late_date_seen": 1,
    }
    # Repeated positives can produce several rows in a single slot.
    f = pd.DataFrame({"i": [hh[0], hh[0], hh[1]],
                      "late_a": [4.5, 3.5, 1e92], "late_b": [9, 3.5, np.nan]})
    readings = {"food_own_quantity": audit._measurement(f, {"late_a": 9, "late_b": 10})}
    late = audit._late_evidence(readings, local)["food_own_quantity"]["urban"]
    assert late == {"positive_rows": 2, "positive_cells": 4, "positive_slots": 2,
                    "positive_households": 1, "marker_cells": 1}
    refused = audit._withhold(readings, hh, "withhold_stratified_protocol")
    assert refused["food_own_quantity"] == {"withhold_stratified_protocol": 4}


def test_exact_numbering_cannot_be_inferred_from_endpoints():
    variants = {
        "complete": [6, 3, 1, 5, 4, 2],
        "calendar": [5, 4, 2, 7, 6, 3],
        "gap": [1, 2, 4, 5, 6],
        "repeated": [1, 2, 2, 4, 5, 6],
        "extra": [1, 2, 3, 4, 5, 6, 7],
        "blank": [2, 3, 4, 5, 6, 7, np.nan],
        "fraction": [1, 2, 3.5, 4, 5, 6],
    }
    b = pd.DataFrame([(i, n) for i, numbers in variants.items() for n in numbers],
                     columns=["i", "reported"])
    group = audit._numbering(b, _ids(*variants, "absent"))
    assert group["complete"] == "exact_1_to_6"
    assert group["calendar"] == "exact_2_to_7"
    assert group["absent"] == "no_page"
    assert group[["gap", "repeated", "extra", "blank", "fraction"]].eq("other_or_incomplete").all()


def _glss4_inputs(*, shifted=False, conflict=False):
    records = []
    for source, days in (("SEC0A.DTA", [1]), ("SEC0C.DTA", [1, 2, 3]),
                         ("SEC0B.DTA", [2, 3, 4, 5, 6, 7])):
        for d in days:
            is_b = source == "SEC0B.DTA"
            number = d - 1 if shifted and is_b else d
            result = 2 if source == "SEC0C.DTA" and d == 2 and conflict else 1
            records.append({
                "i": "fiction", "source": source, "visitcd": number, "s0result": result,
                "parsed_date": _dates(d)[0], "s0rsltck": np.nan, "s0chkrst": np.nan,
            })
    return pd.DataFrame(records)


def _run_four(rows):
    key = ["t", "i", "source", "source_record"]
    original = rows.assign(t="1998-99", source_record=range(len(rows))).set_index(key)
    _, linked = audit.visit_dates._reconcile(original, "1998-99")
    readings = _readings("fiction", visits=range(2, 8))
    return audit._glss4(linked.reset_index(), audit._universe(rows.i), readings, {})


@pytest.mark.parametrize("shifted", [False, True])
def test_conflict_compared_on_common_event_even_when_raw_codes_differ(shifted):
    clean = _run_four(_glss4_inputs(shifted=shifted))
    assert clean["overlap"]["B_C"] == {"result_agree": 2}
    assert clean["dispositions"]["food_purchase_expenditure"]["complete_cover_pending_ruling"] == 1
    conflict = _run_four(_glss4_inputs(shifted=shifted, conflict=True))
    assert conflict["overlap"]["B_C"] == {"result_agree": 1, "result_conflict": 1}
    assert conflict["household_blockers"]["B_C"] == 1
    for refusal in conflict["dispositions"].values():
        assert refusal["complete_cover_pending_ruling"] == 0


def test_missing_anchor_and_c_only_cover_veto_and_stay_in_universe():
    rows = _glss4_inputs()
    c = rows.loc[rows.source.eq("SEC0C.DTA")].assign(i="only_c")
    no_a = rows.loc[rows.source.ne("SEC0A.DTA")]
    raw = pd.concat([no_a, c], ignore_index=True)
    out = _run_four(raw)
    assert out["only_c"] == 1
    assert out["household_blockers"]["A"] == 2
    assert out["dispositions"]["food_own_quantity"]["withhold_unresolved_cover"] == 2
    assert out["overlap"]["B_C"] == {"unresolved": 4}


def test_duplicate_date_or_result_cannot_change_evidence_with_order():
    rows = _glss4_inputs()
    extra = rows.loc[rows.source.eq("SEC0B.DTA") & rows.visitcd.eq(3)].assign(s0result=2)
    raw = pd.concat([rows, extra], ignore_index=True)
    one = _run_four(raw)
    assert _run_four(raw.iloc[::-1]) == one
    assert one["pages"]["B"]["duplicate_reported"]["conflict"] == 1
    assert one["pages"]["B"]["adjacent_gaps"]["pairs"] == 3
    assert one["overlap"]["B_C"] == {"result_agree": 1, "unresolved": 1}
    assert one["dispositions"]["food_purchase_expenditure"]["complete_cover_pending_ruling"] == 0
    extra = extra.assign(s0result=1)
    agree = _run_four(pd.concat([rows, extra], ignore_index=True))
    assert agree["pages"]["B"]["duplicate_reported"]["agree"] == 1
    assert agree["dispositions"]["food_purchase_expenditure"]["complete_cover_pending_ruling"] == 0


def test_different_days_are_unresolved_as_outcomes_and_bad_gaps_veto():
    a = _sheet(["story"] * 3, [1, 2, 3], [3, 4, 6], [1, 1, 1])
    b = _sheet(["story"] * 3, [1, 2, 3], [3, 5, 2], [1, 2, 1])
    hh = _ids("story")
    left = audit._page(a, hh, [1, 2, 3])
    right = audit._page(b, hh, [1, 2, 3])
    overlap, unresolved = audit._overlap(left, right, results=True)
    assert overlap == {"result_agree": 1, "different_dates": 2}
    assert unresolved.all()
    assert right.problems["nonincreasing"].all()
    assert right.report["adjacent_gaps"]["reversed"] == 1


def test_same_day_observed_but_not_linked_or_usable_for_completion():
    hh = _ids("repeat")
    raw = _sheet(["repeat"] * 3, [1, 2, 3], [1, 1, 2], [1, 1, 1])
    page = audit._page(raw, hh, range(1, 4))
    assert page.report["adjacent_gaps"]["same_day"] == 1
    assert page.report["adjacent_gaps"]["pairs"] == 2
    assert page.slots.linked.sum() == 1
    assert page.problems["repeated_date"].all()
    assert page.problems["nonincreasing"].all()


def test_unresolved_and_repeat_in_reported_numbers_even_when_assigned_dates_distinct():
    b = _sheet(["story"] * 3, [2, 3, 4], [3, 4, 5], [1, 1, 1])
    b["reported"] = [2, 2, np.nan]
    hh = _ids("story")
    page = audit._page(b, hh, [2, 3, 4])
    assert page.report["duplicate_reported"]["conflict"] == 1
    assert page.report["unexpected_or_null_rows"] == 1
    assert page.report["adjacent_gaps"]["pairs"] == 0
    assert page.slots["linked"].sum() == 0
    assert page.problems["duplicate"].all()


def test_glss5_b1_only_and_absent_b2_are_not_absent_from_part_b():
    hh = _ids("A_B1", "B1", "only_A")
    a = pd.DataFrame({"i": ["A_B1", "only_A"]})
    b1 = pd.DataFrame({"i": ["A_B1", "B1"]})
    empty = pd.DataFrame({"i": []})
    evidence = audit._part_b_coverage(hh, a, empty, b1, empty)
    assert evidence == {"a_without_b2": 2, "a_without_any_part_b_cover": 1,
                        "b1_without_b2": 2, "only_b1_cover": 1}


def test_glss6_checkup_is_never_a_primary_result():
    hh = _ids("skipped", "partial", "unknown", "complete")
    rows = _sheet(hh, [2] * 4, [1] * 4, [3, 2, np.nan, 1])
    rows["check"] = [1, 1, 1, 2]
    page = audit._page(rows, hh, [2], third="discontinued")
    assert page.report["slot_states"] == {"discontinued": 1, "partial": 1, "blank": 1, "complete": 1}
    assert page.problems["unclear_checkup"].sum() == 1
    assert page.problems.any(axis=1).all()


def test_release_is_banded_and_rejects_keyed_frames():
    assert audit._release({"example": {"none": 0, "little": 6, "more": 427}}) == {
        "example": {"none": "none", "little": "under 100", "more": "400–499"}
    }
    for invalid in (pd.DataFrame({"i": ["fiction"]}), 2.0, "unexpected", -1):
        with pytest.raises(TypeError, match="aggregate cover"):
            audit._release({"slots": invalid})
    assert audit._release({"positive_median_days": 1.5})["positive_median_days"] == 1.5


def test_nullable_and_plain_flags_still_release_only_banded_counts():
    hh = _ids("test")
    rows = _sheet(["test"], [2], [1], [1])
    page = audit._page(rows, hh, [2])
    flags = {"nullable": pd.Series(True, index=hh, dtype="boolean")}
    out = audit._assess({"main": page}, [], flags, _readings("test", visits=[2]),
                        hh, [2], "main", {})
    assert audit._release(out)["household_blockers"]["nullable"] == "under 100"


class TestZeroCacheHashCoupling:
    def test_audit_module_unimported_and_unregistered_in_build_transforms(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_ghanalss_visit_status_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if target in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected production import(s) of {target}: {importers}"

        # Unpack every registered build transform and check its full closure.
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            assert target not in name
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0
            assert not any(target in part for part in parts), (
                f"Audit module leaked into _BUILD_TRANSFORMS closure of {name}"
            )

    def test_ghanalss_table_and_wave_hashes_are_deterministic_64_hex(self):
        gh = Country("GhanaLSS", preload_panel_ids=False)
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for table in ("sample", "food_acquired", "interview_date"):
            h1 = gh._table_cache_hash(table, gh.waves)
            h2 = gh._table_cache_hash(table, gh.waves)
            assert hex64.match(h1), f"{table} country hash not 64-hex: {h1!r}"
            assert h1 == h2
        for wave_name in audit.GHANALSS_WAVES:
            wave_obj = gh[wave_name]
            for table in ("sample", "food_acquired", "interview_date"):
                wh1 = wave_obj._input_hash(table)
                wh2 = wave_obj._input_hash(table)
                assert hex64.match(wh1), f"{wave_name}/{table} wave hash not 64-hex: {wh1!r}"
                assert wh1 == wh2



@pytest.fixture(scope="module")
def held_ghanalss_audit():
    return audit.audit_ghanalss_visit_status_all_waves()


@pytest.mark.requires_s3
# nightly: one pass of _ghanalss_visit_status_audit over seven waves with shape-only assertions;
# the module is off the build path (TestZeroCacheHashCoupling) and its rules are tested per pull
# request by the 22 synthetic tests above.
@pytest.mark.nightly
class TestReleasedAggregates:
    @pytest.mark.parametrize("wave", audit.GHANALSS_WAVES)
    def test_independent_waves_are_banded_and_have_no_keyed_output(self, held_ghanalss_audit, wave):
        report = held_ghanalss_audit["waves"][wave]
        assert report["wave"] == wave
        assert report["households"] != "none"
        assert report["measurements"]["module_purchase_expenditure"]["slots"]["positive"] != "none"
        assert report["measurements"]["food_purchase_expenditure"]["slots"]["positive"] != "none"
        assert "households" in report and "dispositions" in report

        def walk(item):
            if isinstance(item, dict):
                assert not ({"i", "HID", "clust", "nh", "slot_frame", "source_record"} & set(item))
                for key, child in item.items():
                    if key == "positive_median_days":
                        assert child is None or isinstance(child, float)
                    else:
                        walk(child)
            else:
                assert isinstance(item, str)

        walk(report)

    def test_rounds_and_section_results_are_distinct(self, held_ghanalss_audit):
        waves = held_ghanalss_audit["waves"]
        for wave in ("1987-88", "1988-89"):
            out = waves[wave]
            assert "round_interval" in out["household_evidence"]
            assert "withhold_nonrecall" in out["dispositions"]["food_own_value_per_occasion"]
            assert "withhold_no_visit_result" in out["dispositions"]["food_purchase_expenditure"]
        assert "section12" not in waves["1987-88"]["household_evidence"]
        assert "section12_checkup" in waves["1988-89"]["household_evidence"]

    def test_glss3_strata_remain_open(self, held_ghanalss_audit):
        out = held_ghanalss_audit["waves"]["1991-92"]
        for name in ("food_purchase_expenditure", "food_own_quantity"):
            evidence = out["late_slots_by_locality"][name]
            assert {"urban", "rural"}.issubset(evidence)
            assert evidence["urban"]["positive_slots"] != "none"
            assert "withhold_stratified_protocol" in out["dispositions"][name]

    def test_glss4_overlap_and_exact_grid(self, held_ghanalss_audit):
        out = held_ghanalss_audit["waves"]["1998-99"]
        assert {"exact_1_to_6", "exact_2_to_7", "other_or_incomplete"}.issubset(
            out["b_reported_numbering"]
        )
        assert {"unresolved", "result_agree", "result_conflict"}.issubset(out["overlap"]["B_C"])
        assert out["household_blockers"]["b_not_confirmed_by_chronology"] != "none"

    def test_glss5_and_glss6_compare_all_part_b_pages(self, held_ghanalss_audit):
        for wave in ("2005-06", "2012-13"):
            out = held_ghanalss_audit["waves"][wave]
            assert "a_without_any_part_b_cover" in out["part_b_coverage"]
            assert "B1_B2" in out["overlap"]
            assert "nonfood_purchase_expenditure" in out["measurements"]
            assert "screen_excluded_own_quantity" in out["measurements"]
            assert "food_purchase_quantity" not in out["measurements"]
            assert "partial_dated" in out["measurements"]["food_purchase_expenditure"]["B2"]
        assert "A04_B2" in held_ghanalss_audit["waves"]["2012-13"]["overlap"]

    def test_glss6_has_no_unmatched_affirmative_items(self, held_ghanalss_audit):
        out = held_ghanalss_audit["waves"]["2012-13"]
        assert out["source_rows"]["own"]["unknown_item"] == "none"
        assert "unmapped_own_quantity" not in out["measurements"]
        assert out["measurements"]["food_own_quantity"]["slots"]["positive"] != "none"

    def test_glss7_has_independent_summary_and_physical_quantity(self, held_ghanalss_audit):
        out = held_ghanalss_audit["waves"]["2016-17"]
        for name in ("food_purchase_quantity", "food_purchase_expenditure", "food_own_quantity"):
            assert {"all_visits", "not_all_visits"}.issubset(out["measurements"][name]["hhstatus"])
            assert "withhold_no_visit_result" in out["dispositions"][name]

    def test_spacing_keeps_configuration_grade(self, held_ghanalss_audit):
        checks = held_ghanalss_audit["empirical_spacing_comparison"]
        assert set(checks) == {"1998-99", "2012-13"}
        for check in checks.values():
            assert check["basis"] == "config-comment"
            assert check["declared_asks"] == 6
            assert check["declared_days"] == 5
            assert check["observed_adjacent_gaps"]["positive_median_days"] == check["declared_days"]
