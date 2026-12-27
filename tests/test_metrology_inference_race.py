"""Data-free checks on the food ladder vs HCD comparison."""
import numpy as np
import pandas as pd
import pytest

from bench.research import metrology_inference as trial


def purchases():
    return pd.DataFrame({
        "i": ["a", "b", "c", "d"], "v": ["x", "x", "y", "x"],
        "t": ["one", "one", "one", "two"], "j": "food", "s": "purchased",
        "u": ["Kg", "box", "Kg", "Kg"], "Quantity": [1., 2., 1., 1.],
        "Expenditure": [10., 160., 40., 100.], "Region": "r", "Woreda": "w",
    }).set_index(["i", "t", "v", "j", "u", "s"])


def test_benchmark_rejects_survey_weights_and_nonpurchase_bills():
    frame = purchases()
    with pytest.raises(ValueError, match="without survey"):
        trial._buyers(frame.assign(Quantity_kg=1.))
    with pytest.raises(ValueError, match="Only purchases"):
        trial._buyers(frame.rename(index={"purchased": "produced"}, level="s"))
    assert len(trial._buyers(frame)) == 4


def test_equal_buyers_are_matched_before_aggregation():
    frame = purchases()
    estimates = pd.DataFrame({"a": [1., 2., 1., 1.], "b": [1., np.nan, 1., 1.]},
                             index=frame.index)
    all_buyers = trial._prices(frame, estimates, "v")
    common = trial._prices(frame, estimates, "v", common=True)
    # Per-kg prices 10 and 40. The local price is the geometric mean.
    np.testing.assert_allclose(all_buyers.loc["food", "one", "x"], [20., 10.])
    np.testing.assert_allclose(common.loc["food", "one", "x"], [10., 10.])


def test_price_only_smoothing_respects_offsets_and_never_pools_time():
    frame = purchases()
    kg = pd.Series([1., 8., 1., 1.], index=frame.index)
    a = trial._smooth(frame, kg, "v")
    # Both x bills imply 10 in wave one. Pool toward y, never toward wave two.
    assert 10. < a["food", "one", "x"] < a["food", "one", "y"] < 40.
    assert a["food", "two", "x"] == pytest.approx(100.)
    frame.iloc[-1, frame.columns.get_loc("Expenditure")] = 1000.
    b = trial._smooth(frame, kg, "v")
    np.testing.assert_allclose(a.xs("one", level="t"), b.xs("one", level="t"))
    assert b["food", "two", "x"] == pytest.approx(1000.)


def test_no_household_or_harvest_value_leaks_into_a_training_fold():
    frame = purchases().reset_index().rename(columns={"Woreda": "District"})
    ask = frame.iloc[[0]].assign(s="request", t="two", target=7., Expenditure=np.nan)
    rows = pd.concat([frame, ask], ignore_index=True)
    split = trial._fold(rows, rows.s.eq("request"))
    assert "target" not in split
    assert split.xs("request", level="s").Expenditure.isna().all()
    assert set(split.xs("purchased", level="s").index.unique("i")) == {"b", "c", "d"}


def test_uganda_comparison_holds_out_the_household_even_for_other_foods(monkeypatch):
    buyers = pd.DataFrame({
        "i": np.arange(10), "t": "one", "Region": "north", "District": "a",
        "v": "x", "j": "grain", "u": "Kg", "s": "purchased",
        "Quantity": 1., "Expenditure": 10.,
    })
    boxes = buyers.assign(u="basket", Expenditure=50.)
    targets = boxes.assign(s="request", Expenditure=np.nan, target=np.log(5.))
    rows = pd.concat([buyers, boxes, targets], ignore_index=True)
    full = pd.concat([rows, buyers.assign(j="another")], ignore_index=True)
    monkeypatch.setattr(trial, "_uganda_inputs", lambda: (rows, full))
    original = trial._read
    observed = []

    def check(frame, country, inference):
        ask = frame.xs("request", level="s").index.unique("i")
        training = frame.xs("purchased", level="s")
        assert not training.index.unique("i").isin(ask).any()
        if "another" in training.index.unique("j"):
            observed.extend(ask)
        return original(frame, country, inference)

    scores = []
    monkeypatch.setattr(trial, "_read", check)
    monkeypatch.setattr(trial, "_show", lambda title, errors, **kw: scores.append(errors))
    trial.uganda()
    assert sorted(observed) == list(range(10))
    assert set(scores[0]) == {"ratio", "wide", "hcd", "spatial", "item_hcd", "item_spatial"}
    np.testing.assert_allclose(scores[0], 0., atol=1e-8)


def test_supplied_comparison_keeps_report_mass_out_of_the_fit_and_never_infers():
    # At the first two reports one Tiya has mass 1.4 kg and 2.8 is a total.
    # The second area supplies no mass. No ratio should fill it here.
    rows = purchases().reset_index().iloc[:3].assign(
        u=trial.race.WHOLE, Quantity_kg=[1.4, 2.8, np.nan],
        Rural=["Rural", "Rural", "Urban"])
    native = rows.set_index(["i", "t", "v", "j", "u", "s"])
    last = native.drop(columns="Quantity_kg")
    ref = rows.groupby(trial.race.STRATUM).size().to_frame("reports").assign(mass=1.4)
    errors = trial._supplied_tiya(native, last, ref)
    assert errors.loc["food", "r", "Rural"] == pytest.approx(0.)
    assert pd.isna(errors.loc["food", "r", "Urban"])
    assert "Quantity_kg" not in last
