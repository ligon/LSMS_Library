"""GH #828: the disclosure is counts, not a new expenditure model.

All acquisitions, sample rows, and requested variant inputs are invented.
Use the generated Country method, real post-processing, and Feature assembly.
"""
from __future__ import annotations

from collections import Counter
import importlib
import json
from unittest.mock import patch
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import conversion as FX
from lsms_library import transformations as T
from lsms_library.errors import (
    FoodExpenditureCoverageWarning, LabelUnavailableError, PeriodUnavailableError,
)

R = importlib.import_module("lsms_library.recall")
C = ll.Country
F = ll.Feature
KEY = "food_expenditure_coverage"
OLD = "2018-19"
NEW = "2021-22"



def _valuation_sources(got, args):
    """``attrs['valuation_sources']`` for Niger: flat on a ``Country`` result,
    keyed by country on a ``Feature`` result (ruling Q-2084r-F, 2026-12-21:
    the carrier re-attaches it keyed, as it does ``labels_unmatched``)."""
    record = got.attrs["valuation_sources"]
    return record["Niger"] if args else record

def _row(wave, role, qty, value, *, item="fixture-grain", unit="Kg", hh="fixture-hh"):
    return (wave, "fixture-cluster", hh, item, unit, role, qty, value)


def _acquired(*rows):
    names = ["t", "v", "i", "j", "u", "s", "Quantity", "Expenditure"]
    return pd.DataFrame(rows, columns=names).astype(
        {"Quantity": "float64", "Expenditure": "float64"}).set_index(names[:6])


def _partition(wave=NEW):
    return [
        _row(wave, "purchased", 3, 60),
        _row(wave, "produced", 2, None),
        _row(wave, "inkind", 4, None, item="fixture-gift"),
    ]


@pytest.fixture
def reads(monkeypatch):
    frames, calls = {}, Counter()
    original_relabel = C._relabel_j

    def load(self, waves, table, **kw):
        calls[self.name, table] += 1
        # A trusted reader can request both maps before finalizing the
        # invented rows. Keep this fixture independent of installed IDs.
        if table in {"panel_ids", "updated_ids"}:
            assert waves is None
            return {}
        data = frames[self.name]
        if isinstance(data, Exception):
            raise data
        flat = data.index.to_frame(index=False)
        if table == "sample":
            return flat[["t", "i", "v"]].drop_duplicates(["t", "i"]).set_index(
                ["i", "t"]).assign(Region="fixture-region")
        if table == "cluster_features":
            return flat[["t", "v"]].drop_duplicates().set_index(
                ["t", "v"]).assign(Region="fixture-region")
        assert table == "food_acquired", (self.name, table, waves, kw)
        if waves is not None:
            data = data.loc[data.index.get_level_values("t").isin(waves)]
        return data.copy()

    # Only block nonexistent derived-build fallback and replace source leaves.
    monkeypatch.setattr(C, "_aggregate_wave_data", load)
    monkeypatch.setattr(C, "_legacy_can_build", lambda *args: False)
    monkeypatch.setattr(C, "categorical_mapping", property(lambda self: {
        "food_items": pd.DataFrame({"Preferred Label": ["fixture-grain", "fixture-gift"],
                                    "Group Label": ["fixture-group", "fixture-group"]})
    }))
    monkeypatch.setattr(F, "countries", property(lambda self: list(frames)))
    return frames, calls, original_relabel


def _invoke(method, *args, **opts):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = method(*args, **opts)
    return result, caught


def _coverage_warnings(caught):
    return [w for w in caught if issubclass(w.category, FoodExpenditureCoverageWarning)]


@pytest.mark.parametrize("preload", [False, True])
def test_trusted_food_fixture_limits_the_panel_lookups(reads, preload):
    frames, calls, _ = reads
    name = "Burkina_Faso"
    frames[name] = _acquired(*_partition(NEW))
    country = C(name, preload_panel_ids=preload, assume_cache_fresh=True)
    maps = ("panel_ids", "updated_ids")
    assert all(calls[name, table] == int(preload) for table in maps)
    got, caught = _invoke(country.food_expenditures, basis="total")
    assert got["Expenditure"].tolist() == [60]
    assert KEY not in got.attrs and not _coverage_warnings(caught)
    assert all(calls[name, table] == 1 for table in maps)
    assert country.panel_ids == country.updated_ids == {}
    with pytest.raises(AssertionError, match="unexpected_table"):
        country._aggregate_wave_data(None, "unexpected_table")


def _assert_old_contract(method, *args, **opts):
    """Compare exact ordinary results and warnings with the observer inactive."""
    module = importlib.import_module("lsms_library._food_expenditure_coverage")
    got, caught = _invoke(method, *args, **opts)
    counts = got.attrs.pop(KEY, None)
    purchases = got.attrs.pop(PURCHASE_KEY, None)
    with patch.object(module, "_observe_expenditure", return_value={}):
        expected, old_warnings = _invoke(method, *args, **opts)
    pd.testing.assert_frame_equal(got, expected, check_exact=True)
    assert got.attrs == expected.attrs
    assert [(w.category, str(w.message)) for w in caught if w not in _coverage_warnings(caught)] == [
        (w.category, str(w.message)) for w in old_warnings]
    if purchases is not None:
        got.attrs[PURCHASE_KEY] = purchases
    if counts is not None:
        got.attrs[KEY] = counts
    return got, caught


def _cell(df, country="Niger", wave=NEW):
    return df.attrs[KEY][country][wave]


@pytest.mark.parametrize("rule", ["own_price", "median_price", ("own_price", "median_price")])
def test_unknown_units_stay_in_remaining_coverage(reads, rule):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        _row(NEW, "purchased", 1, 20, unit="Unknown"),
        _row(NEW, "produced", 50, None, unit="Unknown"),
        _row(NEW, "purchased", 1, 7),
        _row(NEW, "produced", 2, None),
    )
    for method, args in [(C("Niger").food_expenditures, ()),
                         (F("food_expenditures"), (["Niger"],))]:
        purchases, _ = _invoke(method, *args)
        assert purchases.Expenditure.sum() == 27
        got, caught = _invoke(method, *args, basis="total", valuation=rule)
        assert got.Expenditure.sum() == 41
        assert len(_coverage_warnings(caught)) == 1
        counts = _cell(got)["roles"]["produced"]
        assert counts["observed_missing_input"] == 2
        assert counts["imputed"] == counts["remaining_unvalued"] == 1
        assert _valuation_sources(got, args)["candidates_without_unit"] == 1


PURCHASE_KEY = "food_purchase_coverage"


@pytest.mark.parametrize("options", [
    {}, {"basis": "purchased"}, {"basis": "total"},
    {"basis": "total", "valuation": "median_price"},
    {"basis": "total", "valuation": ("own_price", "median_price")},
])
def test_purchase_coverage_precedes_aggregation_and_valuation(reads, options):
    frames, calls, _ = reads
    # Exactly one positive purchase, a blank and a zero for A's one item.
    # B has a gap and no bill. C paid cash without a quantity. D has only
    # a gift. E has a value-only amount copied into both columns.
    frames["Niger"] = _acquired(
        _row(NEW, "purchased", 1, 20, hh="A"),
        _row(NEW, "purchased", 2, None, hh="A", unit="Unknown"),
        _row(NEW, "purchased", 2, 0, hh="A"),
        _row(NEW, "purchased", 3, None, hh="B"),
        _row(NEW, "purchased", None, 17, hh="C"),
        _row(NEW, "inkind", 2, None, hh="D"),
        _row(NEW, "purchased", 11, 11, hh="E", unit="Value"),
        _row(NEW, "purchased", 5, None, hh="E", unit="VALUE"),
        _row(NEW, "purchased", 0, None, hh="F"),
    )
    frames["Niger"]["Derivation"] = [
        None, "Niger::food_acquired::rule-a+Niger::food_acquired::rule-b",
        None, "Niger::food_acquired::rule-b", None, None, None, None, None,
    ]
    for method, args in [(C("Niger").food_expenditures, ()),
                         (F("food_expenditures"), (["Niger"],))]:
        before = calls["Niger", "food_acquired"]
        result, caught = _invoke(method, *args, **options)
        assert calls["Niger", "food_acquired"] == before + 1
        assert result.xs("purchased", level="s").Expenditure.sum() == 48
        cell = result.attrs[PURCHASE_KEY]["Niger"][NEW]
        assert cell["result"] == "served"
        assert cell["roles"]["purchased"] == {
            "acquisition_rows": 8,
            "input_blank": 4, "input_zero": 1, "positive_payments": 3,
            "value_only": 2, "positive_quantity": 4,
            "positive_quantity_blank": 2, "positive_quantity_zero": 1,
            "paid_without_positive_quantity": 1,
            "households_with_purchases": 5,
            "households_with_purchases_and_no_payment": 2,
            "households_with_payment": 3, "households_without_purchase_rows": 1,
            "households_with_payment_and_gap": 1,
            "households_with_gap_and_no_payment": 1,
            "unidentified_household_rows": 0,
            "gap_derivations": {"Niger::food_acquired::rule-a": 1,
                                "Niger::food_acquired::rule-b": 2},
        }
        json.dumps(cell, allow_nan=False)
        if options.get("basis") != "total":
            assert KEY not in result.attrs
            assert not _coverage_warnings(caught)
        elif not options.get("valuation"):
            assert set(_cell(result)["roles"]) == {"produced", "inkind"}


def test_purchase_counts_no_bill_no_purchases_and_no_read(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        _row(OLD, "purchased", 2, None),
        _row(NEW, "produced", 1, None),
    )
    frames["Mali"] = _acquired(_row(NEW, "purchased", 1, 7))
    subset, _ = _invoke(C("Niger").food_expenditures, waves=[OLD])
    assert subset.empty
    assert set(subset.attrs[PURCHASE_KEY]["Niger"]) == {OLD}
    for names in [["Niger"], ["Mali", "Niger"], ["Niger", "Mali"]]:
        got, _ = _invoke(F("food_expenditures"), names)
        coverage = got.attrs[PURCHASE_KEY]
        assert set(coverage) == set(names)
        assert coverage["Niger"][OLD]["result"] == "no_expenditure_rows"
        old = coverage["Niger"][OLD]["roles"]["purchased"]
        assert old["households_with_gap_and_no_payment"] == old["positive_quantity_blank"] == 1
        new = coverage["Niger"][NEW]["roles"]["purchased"]
        assert new["acquisition_rows"] == 0
        assert new["households_without_purchase_rows"] == 1
        assert KEY not in got.attrs


def test_unknown_households_are_not_a_household_and_no_source_is_not_a_purchase():
    from lsms_library._food_expenditure_coverage import _purchase_counts

    data = _acquired(_row(NEW, "purchased", 1, None, hh=None),
                     _row(NEW, "purchased", 1, 9, hh=None))
    result = _purchase_counts(data)[NEW]
    assert result["unidentified_household_rows"] == 2
    assert result["households_with_purchases"] == 0
    assert result["positive_quantity_blank"] == 1
    assert _purchase_counts(data.droplevel("s")) == {}


def test_unitless_and_currency_only_purchases_are_distinct():
    data = _acquired(
        _row(NEW, "purchased", 1, None, unit=None),
        _row(NEW, "purchased", 1, None, unit=" value "),
        _row(NEW, "purchased", 0, 15, unit="Value"),
    )
    from lsms_library._food_expenditure_coverage import _purchase_counts
    counts = _purchase_counts(data)[NEW]
    assert counts["value_only"] == 2
    assert counts["positive_quantity_blank"] == counts["positive_payments"] == 1
    assert counts["paid_without_positive_quantity"] == 0
    assert _purchase_counts(data.droplevel("u"))[NEW]["positive_quantity_blank"] == 2


def test_country_counts_acquisitions_not_aggregate_keys(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        *_partition(),
        _row(NEW, "produced", 1, None, unit="Litre"),
        _row(NEW, "inkind", None, 19, unit="Value"),
        _row(NEW, "inkind", 2, 0, hh="fixture-zero"),
        _row(NEW, "purchased", 2, None, hh="fixture-missing-purchase"),
    )
    got, caught = _assert_old_contract(C("Niger").food_expenditures, basis="total")
    cell = _cell(got)
    assert cell["result"] == "served"
    assert cell["roles"]["produced"] == {
        "source": {
            "file": "2021-22/Data/s07b_me_ner2021.dta", "section": "7B",
            "quantity_question": "asked", "quantity_field": "s07bq04",
            "value_question": "not_asked", "producer_value": "unvalued",
            "producer": "2021-22/_/mapping.py::food_acquired",
        },
        "acquisition_rows": 2, "input_value_present": 0, "input_zero": 0,
        "observed_missing_input": 2, "imputed": 0,
        "imputed_from_input_zero": 0, "remaining_unvalued": 2,
    }
    gift = cell["roles"]["inkind"]
    assert gift["source"]["quantity_field"] == "s07bq05"
    assert (gift["acquisition_rows"], gift["input_value_present"], gift["input_zero"],
            gift["remaining_unvalued"]) == (3, 2, 1, 1)
    assert sorted(got["Expenditure"].tolist()) == [19, 60]
    warning, = _coverage_warnings(caught)
    assert "Niger 2021-22 produced: 2" in str(warning.message)
    serialized = json.dumps(got.attrs[KEY], allow_nan=False)
    assert "fixture-" not in serialized + str(warning.message)
    assert "19.0" not in serialized + str(warning.message)


@pytest.mark.parametrize("kwargs", [{}, {"basis": "purchased"}])
def test_default_and_explicit_purchased_do_not_disclose(reads, kwargs):
    frames, _, _ = reads
    frames["Niger"] = _acquired(*_partition())
    got, caught = _invoke(C("Niger").food_expenditures, **kwargs)
    assert got["Expenditure"].tolist() == [60]
    assert not _coverage_warnings(caught)
    assert KEY not in got.attrs


@pytest.mark.parametrize("endpoint", ["country", "feature"])
@pytest.mark.parametrize("rows", [
    pytest.param([], id="nonpurchase-absent"),
    pytest.param([_row(NEW, "produced", 3, 0)], id="input-zero"),
    pytest.param([_row(NEW, "produced", 3, 45), _row(NEW, "inkind", 2, 19)],
                 id="already-valued"),
    pytest.param([_row(NEW, "produced", 0, None), _row(NEW, "inkind", None, None),
                  _row(NEW, "produced", float("inf"), None),
                  _row(NEW, "inkind", 2, None, unit="Value")], id="nonphysical"),
    pytest.param([_row(NEW, "inkind", None, 19, unit="Value")], id="money-only"),
    pytest.param([_row(NEW, "inkind", 2, None, unit="value"),
                  _row(NEW, "produced", 1, None, unit=" VALUE ")], id="money-spellings"),
    pytest.param([_row(NEW, "purchased", 3, None, hh="fixture-missing-purchased")],
                 id="missing-purchase"),
])
def test_no_remaining_gap_controls(reads, rows, endpoint):
    frames, _, _ = reads
    frames["Niger"] = _acquired(_partition()[0], *rows)
    method, args = (C("Niger").food_expenditures, ()) if endpoint == "country" else (
        F("food_expenditures"), (["Niger"],))
    got, caught = _assert_old_contract(method, *args, basis="total")
    assert not _coverage_warnings(caught)
    assert KEY not in got.attrs


def test_no_remaining_gap_in_empty_results_preserves_no_data_warnings(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(_row(NEW, "produced", 2, 0))
    frames["Mali"] = _acquired(_row(OLD, "inkind", 1, 0))
    country, caught = _assert_old_contract(C("Niger").food_expenditures, basis="total")
    assert country.empty and KEY not in country.attrs and not _coverage_warnings(caught)
    feature, caught = _assert_old_contract(F("food_expenditures"), list(frames), basis="total")
    assert feature.empty and KEY not in feature.attrs and not _coverage_warnings(caught)
    assert sum("No data" in str(w.message) for w in caught) == 2


def test_surviving_gap_preserves_neutral_wave_and_country_context(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(*_partition(), _row(OLD, "produced", 2, 0))
    frames["Mali"] = _acquired(_partition()[0])
    for method, args in ((C("Niger").food_expenditures, ()),
                         (F("food_expenditures"), (list(frames),))):
        got, caught = _assert_old_contract(method, *args, basis="total")
        neutral = _cell(got, wave=OLD)
        assert neutral["result"] == "no_expenditure_rows"
        produced = neutral["roles"]["produced"]
        assert produced["input_zero"] == 1
        assert produced["observed_missing_input"] == produced["remaining_unvalued"] == 0
        warning, = _coverage_warnings(caught)
        assert OLD not in str(warning.message) and "Mali" not in str(warning.message)
        if args:
            assert _cell(got, "Mali")["roles"]["inkind"]["acquisition_rows"] == 0


@pytest.mark.parametrize("axis", ["t", "s", "u", "Quantity"])
def test_missing_evidence_is_not_zero_coverage(reads, axis):
    frames, _, _ = reads
    frame = _acquired(*_partition())
    if axis == "Quantity":
        frame = frame.drop(columns=axis)
    else:
        frame = frame.droplevel(axis)
    frames["Niger"] = frame
    got, caught = _invoke(C("Niger").food_expenditures, basis="total")
    assert got["Expenditure"].tolist() == [60]
    assert not _coverage_warnings(caught)
    assert KEY not in got.attrs


def test_same_scope_selection_and_unsupported_bypasses(reads):
    frames, _, _ = reads
    frames["Burkina_Faso"] = _acquired(
        *_partition("2014"), *_partition(NEW),
        _row("2014", "inkind", None, 29, unit="Unknown"),
    )
    c = C("Burkina_Faso")
    older, caught = _invoke(c.food_expenditures, waves=["2014"], basis="total")
    assert older["Expenditure"].sum() == 89
    assert KEY not in older.attrs and not _coverage_warnings(caught)
    got, caught = _invoke(c.food_expenditures, basis="total")
    assert set(got.attrs[KEY]["Burkina_Faso"]) == {NEW}
    source = _cell(got, "Burkina_Faso")["roles"]["produced"]["source"]
    # Both components of the round (GH #1276), in the binding's order.
    assert source["file"] == ["2021-22/Data/Panel/s07b_me_bfa2021.dta",
                              "2021-22/Data/Cross_Section/s07b_me_bfa2021.dta"]
    assert len(_coverage_warnings(caught)) == 1
    # Same shape/labels alone do not establish review on the bare transform
    # or on the unchecked-cache path.
    data = frames["Burkina_Faso"].assign()
    data.attrs["country"] = "Burkina_Faso"
    for method, args in (
        (T.food_expenditures_from_acquired, [data]),
        (C("Burkina_Faso", assume_cache_fresh=True).food_expenditures, []),
    ):
        out, caught = _invoke(method, *args, basis="total")
        assert KEY not in out.attrs and not _coverage_warnings(caught)


def test_reviewed_scope_matches_the_shipped_wave_bindings():
    from lsms_library._food_expenditure_coverage import _SOURCE_FILES

    assert set(_SOURCE_FILES) == {"Burkina_Faso", "Mali", "Niger"}
    for country, files in _SOURCE_FILES.items():
        assert set(files) == {OLD, NEW}
        for wave, file in files.items():
            binding = C(country)[wave].resources["food_acquired"]
            declared = binding["file"]
            if not isinstance(declared, str):   # a list, with per-file overrides
                declared = tuple(next(iter(f)) if isinstance(f, dict) else f for f in declared)
            assert declared == file
            assert binding["myvars"]["Produced"] == "s07bq04"
            assert binding["myvars"]["GiftQuantity"] == "s07bq05"
            assert "ProducedValue" not in binding["myvars"]
            assert "GiftValue" not in binding["myvars"]



def test_registry_keeps_the_ehcvm_records_and_their_key_order():
    """R6 generalised the scope to a registry; the #1891 records are unchanged."""
    from lsms_library import _food_expenditure_coverage as M

    for country, files in M._SOURCE_FILES.items():
        assert set(files) <= set(M._REVIEWED_SOURCES[country])
        for wave, file in files.items():
            cell = M._REVIEWED_SOURCES[country][wave]
            assert list(cell) == ["produced", "inkind"]
            for role, field in M._QUANTITY_FIELDS.items():
                assert json.dumps(cell[role]) == json.dumps({
                    "file": (f"{wave}/Data/{file}" if isinstance(file, str)
                             else [f"{wave}/Data/{f}" for f in file]),
                    "section": "7B",
                    "quantity_question": "asked", "quantity_field": field,
                    "value_question": "not_asked",
                    "producer": f"{wave}/_/mapping.py::food_acquired",
                    "producer_value": "unvalued",
                })


def test_value_question_vocabulary_is_closed():
    from lsms_library import _food_expenditure_coverage as M

    assert M.VALUE_QUESTIONS == ("not_asked", "no_released_value_field")
    with pytest.raises(ValueError):
        M._role("file", "S", "q", "producer", "asked_but_unreleased")
    for cells in M._REVIEWED_SOURCES.values():
        for roles in cells.values():
            assert set(roles) <= {"produced", "inkind"}
            for source in roles.values():
                assert source["value_question"] in M.VALUE_QUESTIONS
                assert source["producer_value"] == "unvalued"


def test_reported_source_is_a_copy_of_the_registry(reads):
    from lsms_library import _food_expenditure_coverage as M

    frames, _, _ = reads
    frames["Niger"] = _acquired(*_partition())
    got, _ = _invoke(C("Niger").food_expenditures, basis="total")
    _cell(got)["roles"]["produced"]["source"]["file"] = "mutated"
    assert M._REVIEWED_SOURCES["Niger"][NEW]["produced"]["file"] == (
        "2021-22/Data/s07b_me_ner2021.dta")

def test_opt_in_valuation_and_explicit_input_zero_with_surviving_gap(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        *_partition(),
        _row(NEW, "inkind", 0.5, 0),
        _row(NEW, "purchased", 1, 30, item="fixture-gift", hh="fixture-neighbor"),
    )
    got, caught = _assert_old_contract(
        C("Niger").food_expenditures, basis="total", valuation="own_price")
    roles = _cell(got)["roles"]
    assert roles["produced"]["observed_missing_input"] == roles["produced"]["imputed"] == 1
    assert roles["produced"]["remaining_unvalued"] == 0
    assert roles["inkind"]["input_zero"] == roles["inkind"]["imputed_from_input_zero"] == 1
    assert roles["inkind"]["observed_missing_input"] == 1
    assert roles["inkind"]["remaining_unvalued"] == 1
    assert roles["inkind"]["imputed"] == 1
    assert len(_coverage_warnings(caught)) == 1
    assert any(isinstance(w.message, T.ValuationLadderWarning) for w in caught)
    assert got.attrs["valuation_sources"]["own_price"] == 2
    assert 10 in got["Expenditure"].tolist()


@pytest.mark.parametrize("endpoint", ["country", "feature"])
def test_all_missing_origin_rows_priced_after_opt_in(reads, endpoint):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        *_partition(),
        _row(NEW, "inkind", 0.5, 0),
        _row(NEW, "purchased", 1, 30, item="fixture-gift", hh="fixture-neighbor"),
    )
    method, args = (C("Niger").food_expenditures, ()) if endpoint == "country" else (
        F("food_expenditures"), (["Niger"],))
    got, caught = _assert_old_contract(
        method, *args, basis="total", valuation=("own_price", "median_price"))
    assert KEY not in got.attrs and not _coverage_warnings(caught)
    assert any(isinstance(w.message, T.ValuationLadderWarning) for w in caught)
    assert _valuation_sources(got, args)["own_price"] == 2
    assert sorted(got["Expenditure"].tolist()) == [10, 30, 40, 60, 120]


@pytest.mark.parametrize("endpoint", ["country", "feature"])
@pytest.mark.parametrize("item, rung, outlays", [
    ("fixture-grain", "own_price", [40, 60]),
    ("fixture-no-donor", "none", [60]),
])
def test_input_zero_is_not_a_gap_after_opt_in(reads, endpoint, item, rung, outlays):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        _partition()[0], _row(NEW, "produced", 2, 0, item=item),
    )
    method, args = (C("Niger").food_expenditures, ()) if endpoint == "country" else (
        F("food_expenditures"), (["Niger"],))
    got, caught = _assert_old_contract(method, *args, basis="total", valuation="own_price")
    assert KEY not in got.attrs
    assert _valuation_sources(got, args)[rung] == 1
    assert sorted(got["Expenditure"].tolist()) == outlays
    assert not _coverage_warnings(caught)


def test_country_empty_and_feature_single_mixed_and_all_empty(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(_partition()[1])
    frames["Mali"] = _acquired(*_partition())
    country, w = _assert_old_contract(C("Niger").food_expenditures, basis="total")
    assert country.empty and _cell(country)["result"] == "no_expenditure_rows"
    assert len(_coverage_warnings(w)) == 1

    feature = F("food_expenditures")
    single, w = _assert_old_contract(feature, ["Niger"], basis="total")
    assert single.empty and _cell(single)["result"] == "no_expenditure_rows"
    assert single.index.names[0] == "country"
    assert len(_coverage_warnings(w)) == 1
    assert sum("No data" in str(x.message) for x in w) == 1

    mixed, w = _assert_old_contract(feature, ["Mali", "Niger"], basis="total")
    assert not mixed.empty and _cell(mixed)["result"] == "no_expenditure_rows"
    assert _cell(mixed, "Mali")["result"] == "served"
    assert len(_coverage_warnings(w)) == 1
    assert mixed.index.get_level_values("country").unique().tolist() == ["Mali"]

    frames["Mali"] = _acquired(_partition()[2])
    empty, w = _assert_old_contract(feature, ["Mali", "Niger"], basis="total")
    assert empty.empty and set(empty.attrs[KEY]) == {"Niger", "Mali"}
    assert all(_cell(empty, c)["result"] == "no_expenditure_rows" for c in frames)
    assert len(_coverage_warnings(w)) == 1
    assert sum("No data" in str(x.message) for x in w) == 2


@pytest.mark.parametrize("kept_gap", [True, False], ids=["kept-gap", "no-kept-gap"])
@pytest.mark.parametrize("rejection", ["build", "label", "shape", "required"])
def test_feature_only_discloses_kept_or_valid_empty_scopes(reads, monkeypatch, rejection, kept_gap):
    frames, _, relabel = reads
    for c in ["Niger", "Mali", "Burkina_Faso"]:
        frames[c] = _acquired(*(_partition() if c == "Niger" or kept_gap else _partition()[:1]))
    if rejection == "build":
        frames["Niger"] = FileNotFoundError("invented source failure")
    else:
        def finish(self, df, *args, **kwargs):
            if self.name != "Niger":
                return relabel(self, df, *args, **kwargs)
            if rejection == "label":
                raise LabelUnavailableError("fixture label unavailable")
            return df.droplevel({"shape": "s", "required": "j"}[rejection])
        monkeypatch.setattr(C, "_relabel_j", finish)
    out, w = _assert_old_contract(
        F("food_expenditures"), list(frames), currency=None, basis="total")
    if kept_gap:
        assert set(out.attrs[KEY]) == {"Mali", "Burkina_Faso"}
        warning, = _coverage_warnings(w)
        assert "Niger" not in str(warning.message)
    else:
        assert KEY not in out.attrs and not _coverage_warnings(w)
    assert set(out.attrs[PURCHASE_KEY]) == {"Mali", "Burkina_Faso"}
    assert "Niger" not in out.index.get_level_values("country")
    assert any("Niger" in str(x.message) for x in w)
    if rejection == "label":
        assert out.attrs["labels_unavailable"] == ["Niger"]
    if rejection == "required":
        assert set(out.attrs["index_unavailable"]) == {"Niger"}


@pytest.mark.parametrize("mode", ["rejected_gap", "kept_gap", "empty_gap"])
def test_period_continuation_prunes_only_rejected_waves(reads, monkeypatch, mode):
    frames, calls, _ = reads
    good = "2014" if mode == "empty_gap" else NEW
    rejected = NEW if mode == "empty_gap" else OLD
    nonempty = [_row(good, "purchased", 1, 70), _row(rejected, "purchased", 1, 140)]
    gap = {"rejected_gap": rejected, "kept_gap": good, "empty_gap": OLD}[mode]
    frames["Burkina_Faso"] = _acquired(*nonempty, _row(gap, "produced", 2, None))
    monkeypatch.setattr(R, "recall_records", lambda country: {
        good: R.RecallRecord(country=country, wave=good, basis="questionnaire",
                             ask_count_basis="declared", recall_days=7, n_asks=1)
    })
    c = C("Burkina_Faso")
    with warnings.catch_warnings(record=True) as strict_warnings:
        warnings.simplefilter("always")
        with pytest.raises(PeriodUnavailableError):
            c.food_expenditures(basis="total", period="day")
    assert not _coverage_warnings(strict_warnings)
    assert calls["Burkina_Faso", "food_acquired"] == 1

    calls.clear()
    out, w = _invoke(F("food_expenditures"), ["Burkina_Faso"], basis="total", period="day")
    assert calls["Burkina_Faso", "food_acquired"] == 1
    assert out["Expenditure"].tolist() == [10]
    assert out.attrs["period_unavailable"] == {"Burkina_Faso": [rejected]}
    assert set(out.attrs["period"]["Burkina_Faso"]["waves"]) == {good}
    purchase = out.attrs[PURCHASE_KEY]["Burkina_Faso"]
    assert rejected not in purchase
    assert purchase[good]["roles"]["purchased"]["positive_payments"] == 1
    if mode == "rejected_gap":
        assert KEY not in out.attrs and not _coverage_warnings(w)
        return
    assert rejected not in out.attrs[KEY]["Burkina_Faso"]
    if mode == "empty_gap":
        assert _cell(out, "Burkina_Faso", OLD)["result"] == "no_expenditure_rows"
    assert len(_coverage_warnings(w)) == 1


def test_output_empty_does_not_extend_period_validation(reads, monkeypatch):
    frames, _, _ = reads
    frames["Niger"] = _acquired(_partition()[1])
    monkeypatch.setattr(R, "recall_records", lambda country: {})
    c = C("Niger")
    got, w = _assert_old_contract(c.food_expenditures, basis="total", period="day")
    assert got.empty and got.attrs["period"]["Niger"]["waves"] == {}
    assert _cell(got)["result"] == "no_expenditure_rows"
    assert len(_coverage_warnings(w)) == 1
    got, w = _assert_old_contract(F("food_expenditures"), ["Niger"], basis="total", period="day")
    assert got.empty and "period" not in got.attrs and "period_unavailable" not in got.attrs
    assert _cell(got)["result"] == "no_expenditure_rows"
    assert len(_coverage_warnings(w)) == 1


def test_no_period_survivor_does_not_publish_unfinished_coverage(reads, monkeypatch):
    frames, calls, _ = reads
    frames["Niger"] = _acquired(*_partition(), _row(OLD, "inkind", 3, None))
    monkeypatch.setattr(R, "recall_records", lambda country: {})
    got, caught = _invoke(F("food_expenditures"), ["Niger"], basis="total", period="day")
    assert calls["Niger", "food_acquired"] == 1
    assert got.empty and got.attrs["period_unavailable"] == {"Niger": [NEW]}
    assert PURCHASE_KEY not in got.attrs
    assert KEY not in got.attrs and not _coverage_warnings(caught)


def test_prior_rejected_gap_does_not_leak_into_later_calls(reads, monkeypatch):
    frames, calls, _ = reads
    frames["Niger"] = _acquired(*_partition())
    monkeypatch.setattr(R, "recall_records", lambda country: {})
    c = C("Niger")
    feature = F("food_expenditures")
    with pytest.raises(PeriodUnavailableError):
        c.food_expenditures(basis="total", period="day")
    rejected, caught = _invoke(feature, ["Niger"], basis="total", period="day")
    assert rejected.empty and rejected.attrs["period_unavailable"] == {"Niger": [NEW]}
    assert KEY not in rejected.attrs and not _coverage_warnings(caught)
    frames["Niger"] = _acquired(_partition()[0])
    for method, args in ((c.food_expenditures, ()), (feature, (["Niger"],))):
        before = calls["Niger", "food_acquired"]
        final, caught = _invoke(method, *args, basis="total")
        assert calls["Niger", "food_acquired"] == before + 1
        assert final["Expenditure"].tolist() == [60]
        assert KEY not in final.attrs and not _coverage_warnings(caught)


def test_warnings_as_errors_are_not_caught_as_build_failures(reads):
    frames, _, _ = reads
    frames["Niger"] = _acquired(*_partition())
    for method, args in ((C("Niger").food_expenditures, ()),
                         (F("food_expenditures"), (["Niger"],))):
        with warnings.catch_warnings():
            warnings.simplefilter("error", FoodExpenditureCoverageWarning)
            with pytest.raises(FoodExpenditureCoverageWarning):
                method(*args, basis="total")
    out, caught = _invoke(C("Niger").food_expenditures, basis="total")
    assert _cell(out)["result"] == "served"
    assert len(_coverage_warnings(caught)) == 1


@pytest.mark.parametrize("kwargs", [
    {"labels": "Group", "market": "Region", "currency": "column"},
    {"labels": "Group", "market": "Region", "numeraire": "PPP-2017", "period": "week"},
])
def test_real_currency_market_period_relabel_poststeps_are_unchanged(reads, monkeypatch, kwargs):
    frames, _, _ = reads
    frames["Niger"] = _acquired(
        *_partition(), _row(NEW, "purchased", 1, 17, item="fixture-gift"),
        _row(NEW, "purchased", 1, 5, item="fixture-unlabelled"),
    )
    monkeypatch.setattr(FX, "_interview_dates", lambda country, waves, strict: {})
    monkeypatch.setattr(FX, "_load_factors", lambda: pd.DataFrame({
        "Country": ["Niger"], "_date": [pd.Timestamp("2018-01-01")],
        "PPP-2017": [2.0],
    }))
    got, w = _assert_old_contract(C("Niger").food_expenditures, **kwargs, basis="total")
    assert set(got.index.get_level_values("j")) == {"fixture-group", "fixture-unlabelled"}
    assert set(got.index.get_level_values("m")) == {"fixture-region"}
    assert got.attrs["labels_unmatched"]
    assert len(_coverage_warnings(w)) == 1
    assert _cell(got)["roles"]["inkind"]["remaining_unvalued"] == 1
    if "numeraire" in kwargs:
        assert got["Expenditure"].sum() == 41.0
        assert got.attrs["conversion"]["to"] == "PPP-2017"


# --- GH #828 R6: cells added after the census ---------------------------

def _r6_cells():
    from lsms_library import _food_expenditure_coverage as M

    return [(country, wave) for country, cells in M._REVIEWED_SOURCES.items()
            for wave in cells if wave not in M._SOURCE_FILES.get(country, {})]


@pytest.mark.parametrize("country,wave", _r6_cells())
def test_r6_cells_disclose_through_country_and_feature(reads, country, wave):
    """Each R6 cell reports its registry record, warns once, changes nothing else."""
    from lsms_library import _food_expenditure_coverage as M

    frames, _, _ = reads
    frames[country] = _acquired(*_partition(wave))
    expected = M._REVIEWED_SOURCES[country][wave]
    got, caught = _assert_old_contract(C(country).food_expenditures, basis="total")
    assert got["Expenditure"].tolist() == [60]
    cell = _cell(got, country, wave)
    assert cell["result"] == "served" and list(cell["roles"]) == list(expected)
    for role, source in expected.items():
        reported = cell["roles"][role]
        assert json.dumps(reported["source"]) == json.dumps(source)
        assert (reported["acquisition_rows"], reported["remaining_unvalued"]) == (1, 1)
    warning, = _coverage_warnings(caught)
    assert f"{country} {wave} produced: 1" in str(warning.message)
    pooled, caught = _assert_old_contract(F("food_expenditures"), [country], basis="total")
    assert _cell(pooled, country, wave) == cell
    assert len(_coverage_warnings(caught)) == 1
    lone, caught = _assert_old_contract(C(country).food_expenditures, waves=[wave],
                                        basis="total")
    assert list(lone.attrs[KEY][country]) == [wave]
    silent, caught = _invoke(C(country, assume_cache_fresh=True).food_expenditures,
                             basis="total")
    assert KEY not in silent.attrs and not _coverage_warnings(caught)


def test_ethiopia_cells_match_the_wave_scripts():
    """Files and fields are the ones each ESS wave script hands the producer."""
    from pathlib import Path
    import re
    from lsms_library import _food_expenditure_coverage as M

    root = Path(M.__file__).resolve().parent / "countries" / "Ethiopia"
    cells = M._REVIEWED_SOURCES["Ethiopia"]
    assert list(cells) == ["2011-12", "2013-14", "2015-16", "2018-19", "2021-22"]
    for wave, roles in cells.items():
        script = (root / wave / "_" / "food_acquired.py").read_text()
        assert re.search(r"from ethiopia import .*\bfood_acquired\b", script)
        assert "df = food_acquired(fn,myvars)" in script
        for role, source in roles.items():
            assert source["producer"] == "_/ethiopia.py::food_acquired"
            assert source["file"].startswith(f"{wave}/Data/")
            assert f"fn='../Data/{source['file'].split('/Data/', 1)[1]}'" in script
            assert re.search(rf"quantity_{role}\s*=\s*'{source['quantity_field']}'", script)
            assert f"value_{role}" not in script
    assert {w: r["produced"]["value_question"] for w, r in cells.items()} == {
        "2011-12": "not_asked", "2013-14": "not_asked", "2015-16": "not_asked",
        "2018-19": "no_released_value_field", "2021-22": "not_asked"}

def test_malawi_cells_match_the_wave_scripts():
    """Files and fields are the ones each Malawi wave script reads."""
    from pathlib import Path
    from lsms_library import _food_expenditure_coverage as M

    root = Path(M.__file__).resolve().parent / "countries" / "Malawi"
    cells = M._REVIEWED_SOURCES["Malawi"]
    assert list(cells) == ["2004-05", "2010-11", "2013-14", "2016-17", "2019-20", "2024-25"]
    for wave, roles in cells.items():
        script = (root / wave / "_" / "food_acquired.py").read_text()
        if wave == "2024-25":
            assert "derive_borrowed_food(read_food_wide()" in script
            script = (root / wave / "_" / "food_borrowing.py").read_text()
            assert "'produced': 'hh_g06', 'gifted': 'hh_g07'" in script
            assert "f'{stem}a': f'quantity_{source}'" in script
        else:
            stem = "i0" if wave == "2004-05" else "hh_g0"
            assert f"'{stem}6a': 'quantity_produced'" in script
            assert f"'{stem}7a': 'quantity_gifted'" in script
        assert "food_acquired_to_canonical" in script
        files = roles["produced"]["file"]
        files = files if isinstance(files, list) else [files]
        for file in files:
            assert file.startswith(f"{wave}/Data/")
            assert file.split("/Data/", 1)[1] in script
        assert [s["quantity_field"] for s in roles.values()] == (
            ["i06a", "i07a"] if wave == "2004-05" else ["hh_g06a", "hh_g07a"])
    assert {w: r["inkind"]["value_question"] for w, r in cells.items()} == {
        "2004-05": "no_released_value_field", "2010-11": "not_asked",
        "2013-14": "not_asked", "2016-17": "no_released_value_field",
        "2019-20": "not_asked", "2024-25": "not_asked"}
    producer = (root / "_" / "malawi.py").read_text()
    assert "def food_acquired_to_canonical" in producer

def test_mali_2014_15_cell_matches_the_yaml_binding():
    from lsms_library import _food_expenditure_coverage as M

    roles = M._REVIEWED_SOURCES["Mali"]["2014-15"]
    assert list(M._REVIEWED_SOURCES["Mali"]) == ["2014-15", OLD, NEW]
    binding = C("Mali")["2014-15"].resources["food_acquired"]
    assert binding["file"] == ["EACIALI_p1.dta", "EACIALI_p2.dta"]
    assert roles["produced"]["file"] == [f"2014-15/Data/{f}" for f in binding["file"]]
    assert binding["myvars"]["QuantityProduced"] == roles["produced"]["quantity_field"] == "s13q04a"
    assert binding["myvars"]["QuantityInkind"] == roles["inkind"]["quantity_field"] == "s13q05a"
    assert binding["myvars"]["ExpenditurePurchased"] == "s13q03c"
    assert not {"ExpenditureProduced", "ExpenditureInkind"} & set(binding["myvars"])
    assert {r["value_question"] for r in roles.values()} == {"not_asked"}

def test_nigeria_cells_match_the_wave_scripts():
    """Each round's file and fields are the ones its wave script passes on."""
    from pathlib import Path
    import re
    from lsms_library import _food_expenditure_coverage as M

    root = Path(M.__file__).resolve().parent / "countries" / "Nigeria"
    cells = M._REVIEWED_SOURCES["Nigeria"]
    assert list(cells) == ["2010Q3", "2011Q1", "2012Q3", "2013Q1",
                           "2015Q3", "2016Q1", "2018Q3", "2019Q1",
                           "2023Q3", "2024Q1"]
    for t, roles in cells.items():
        file = roles["produced"]["file"]
        folder, name = file.split("/Data/", 1)
        script = (root / folder / "_" / "food_acquired.py").read_text()
        call = re.search(rf"food_acquired_for_wave\(\s*'\.\./Data/{re.escape(name)}', '{t}'"
                         r"(.*?)expenditure=", script, re.S)
        assert call, (t, file)
        for role, source in roles.items():
            assert source["file"] == file and source["producer"] == (
                "_/nigeria.py::food_acquired_for_wave")
            assert re.search(rf"'{role}':\s*\{{'quantity': '{source['quantity_field']}'",
                             call.group(1)), (t, role)
            assert source["value_question"] == (
                "not_asked" if folder in ("2015-16", "2018-19", "2023-24")
                else "no_released_value_field")

def test_tanzania_cells_match_the_wave_scripts():
    """Files and fields are the ones each Tanzania wave script reads."""
    from pathlib import Path
    import re
    from lsms_library import _food_expenditure_coverage as M

    root = Path(M.__file__).resolve().parent / "countries" / "Tanzania"
    cells = M._REVIEWED_SOURCES["Tanzania"]
    assert list(cells) == ["2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"]
    for t, roles in cells.items():
        files = roles["produced"]["file"]
        many = isinstance(files, list)
        files = files if many else [files]
        folder = files[0].split("/Data/", 1)[0]
        script = (root / folder / "_" / "food_acquired.py").read_text()
        assert re.search(r"\bfood_acquired_to_canonical\(df\)", script)
        for n, file in enumerate(files):
            assert file.split("/Data/", 1)[0] == folder
            assert f"fn='../Data/{file.split('/Data/', 1)[1]}'" in script
            for role, key in (("produced", "quant_own"), ("inkind", "quant_inkind")):
                field = roles[role]["quantity_field"]
                field = field[n] if many else field
                assert re.search(rf"{key}\s*=\s*'{field}'", script), (t, role, file)
                assert roles[role]["file"] == roles["produced"]["file"]
                section = roles[role]["section"]
                assert (section[n] if many else section) == ("J1A" if "_ja1" in file else "J1")
        assert (roles["produced"]["value_question"], roles["inkind"]["value_question"]) == (
            "not_asked", "no_released_value_field")
        assert "value_own" not in script and "value_inkind" not in script
    # GH #1972: 2020-21 is built from both of its forms, J1 and the alternate J1A.
    assert cells["2020-21"]["produced"]["file"] == [
        "2020-21/Data/hh_sec_j1.dta", "2020-21/Data/hh_sec_ja1.dta"]
    assert cells["2020-21"]["inkind"]["quantity_field"] == ["hh_j06_2", "hh_ja06_2"]


def test_purchase_disclosure_does_not_merge_large_or_blank_ids():
    from lsms_library._food_expenditure_coverage import _purchase_counts

    def count(ids):
        rows = pd.DataFrame(dict(i=ids, t='1', j='grain', s='purchased', u='Kg',
                                 Quantity=1., Expenditure=[1., None, None]))
        return _purchase_counts(rows.set_index(['i', 't', 'j', 's', 'u']))['1']

    # get_level_values on a plain integer level with a missing code can
    # lose the low bit. The two input IDs refer to different households.
    ids = pd.Series([2**53, 2**53 + 1, None], dtype=object)
    for case in [ids, ids.astype('Int64'), ['a', 'b', '   ']]:
        p = count(case)
        assert p['households_with_purchases'] == 2
        assert p['households_with_payment_and_gap'] == 0
        assert p['households_with_gap_and_no_payment'] == 1
        assert p['unidentified_household_rows'] == 1
        assert p['positive_quantity_blank'] == 2

def test_inherited_coverage_cannot_replace_unavailable_evidence(reads):
    frames, _, _ = reads
    src = _acquired(_row(NEW, "purchased", 1, 10)).droplevel("s")
    src.attrs.update({KEY: {"stale": True}, PURCHASE_KEY: {"stale": True}})
    frames["Niger"] = src
    country, _ = _invoke(C("Niger").food_expenditures)
    feature, _ = _invoke(F("food_expenditures"), ["Niger"])
    for result in (country, feature):
        assert KEY not in result.attrs and PURCHASE_KEY not in result.attrs
        assert result.Expenditure.sum() == 10
    assert src.attrs[PURCHASE_KEY] == {"stale": True}


def test_nonfinite_payment_does_not_cover_a_purchase():
    from lsms_library._food_expenditure_coverage import _purchase_counts
    data = _acquired(_row(NEW, "purchased", 1, float("inf")))
    counts = _purchase_counts(data)[NEW]
    assert counts["positive_payments"] == counts["households_with_payment"] == 0
    assert counts["households_with_purchases_and_no_payment"] == 1
    assert data.Expenditure.item() == float("inf")
