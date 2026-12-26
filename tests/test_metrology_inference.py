"""Changing live price inference must keep physical priorities and native rows."""
from functools import partial

import numpy as np
import pandas as pd
import pytest

from lsms_library import Metrology


def reports(units, quantity=1., bill=10., **columns):
    frame = pd.DataFrame(dict(t="2019-20", v="A", i=range(len(units)), j="grain",
                              u=units, s="purchased", Quantity=quantity, Expenditure=bill))
    frame = frame.assign(**columns).set_index(["i", "t", "v", "j", "u", "s"])
    frame.attrs["country"] = "Uganda"
    return frame


def test_custom_estimates_cannot_displace_definitions_or_resurrect_bad_reports():
    frame = reports(["Kg", "L", "declared", "basket", "basket", "Unknown", "Value",
                     "forbidden", "1-2 kg", "basket", "basket", "basket", "basket"],
                    quantity=[2., 2., 2., 2., 2., 2., 2., 2., 2., 2., -1., np.nan, 0.],
                    Quantity_kg=[3., 1., None, 11., None, None, None, None, None,
                                 -3., None, None, None])
    before = frame.copy()

    def constant(food):
        assert set(food.index.unique("i")) == {2, 3, 4, 12}
        food["Quantity"] = 100.
        return pd.Series(3., index=food.index)

    result = Metrology.ladder(inference=constant).apply(
        frame, unit_kg={"declared": 4.}, no_kg=[("grain", "forbidden")])
    pd.testing.assert_frame_equal(before, frame)
    pd.testing.assert_frame_equal(result[frame.columns], frame)
    assert result.iu_source.iloc[:5].tolist() == [
        "exact", "exact", "declared", "survey_kg", "price_equivalent"]
    assert result.iu_rung.iloc[0] == "metric_vs_survey_kg"
    assert result.iu.iloc[1] == "L"
    assert result.Quantity_iu.iloc[:5].tolist() == [2., 2., 8., 11., 6.]
    assert result.Quantity_iu.iloc[5:12].isna().all()
    assert result.Quantity_iu.iloc[-1] == 0.
    assert result.Quantity_iu_se.iloc[2:].isna().all()


def test_do_not_dispatch_when_disabled_or_already_complete():
    def never(frame):
        pytest.fail("an unnecessary estimator was run")

    method = Metrology.ladder(inference=never)
    a = reports(["Kg", "basket"])
    assert method.apply(a, allow_inferred=False).Quantity_iu.count() == 1
    assert method.apply(a.iloc[:1]).Quantity_iu.item() == 1.
    assert method.apply(a, no_kg=[("grain", None)]).Quantity_iu.count() == 1
    assert method.apply(a.iloc[:0]).empty
    assert method.apply(a.drop(columns="Quantity")).Quantity_iu.isna().all()
    assert method.apply(a.droplevel("u")).Quantity_iu.isna().all()
    full = Metrology.ladder(inference=[lambda d: pd.Series(3., index=d.index), never])
    assert full.apply(a).Quantity_iu.tolist() == [1., 3.]


def test_distinct_visits_with_the_same_keys_do_not_multiply_or_swap():
    frame = reports(["basket", "basket"], quantity=[2., 3.], i="one")
    assert not frame.index.is_unique

    def one_per_visit(d):
        assert d.index.is_unique
        return pd.Series([3., 4.], index=d.index)

    result = Metrology.ladder(inference=one_per_visit).apply(frame)
    assert result.Quantity_iu.tolist() == [6., 12.]
    assert result.index.identical(frame.index)


def test_a_user_can_ask_for_just_the_item_specific_purchase_ratio():
    frame = reports(["Kg"] * 8 + ["basket"] * 8 + ["crate"],
                    bill=[10.] * 8 + [70.] * 8 + [30.])
    actual = Metrology.ladder(inference="item_unit").apply(frame)
    assert actual.iu_rung.iloc[8:-1].eq("item_unit").all()
    assert actual.Quantity_iu.iloc[8:-1].eq(7.).all()
    assert pd.isna(actual.Quantity_iu.iloc[-1])


@pytest.mark.parametrize("bad", [0., -1., np.inf, True, "2"])
def test_invalid_factors_fail_instead_of_triggering_a_fallback(bad):
    method = Metrology.ladder(inference=[lambda d: pd.Series([bad], index=d.index),
                                         "median_price_ratio"])
    with pytest.raises(ValueError, match="kg per native unit"):
        method.apply(reports(["basket"]))


def test_require_an_explicit_selector_and_aligned_results():
    for choice in ("foo", False, [None], {"name": "foo"}):
        with pytest.raises(TypeError, match="inference"):
            Metrology.ladder(inference=choice)
    frame = reports(["box", "bag"])
    with pytest.raises(ValueError, match="index and order"):
        Metrology.ladder(inference=lambda d: d.Quantity.iloc[::-1]).apply(frame)
    with pytest.raises(TypeError, match="Series"):
        Metrology.ladder(inference=lambda d: [1., 2.]).apply(frame)


@pytest.mark.parametrize("hcd", [False, True])
def test_accept_the_existing_fitters_preserving_labels_and_available_uncertainty(hcd):
    frame = reports(["Kg", "Kg", "basket", "basket", "basket"],
                    bill=[8., 12.5, 40., 62.5, np.nan], quantity=[1., 1., 1., 1., 2.])
    fitter = (partial(Metrology.hierarchical_capeau_dercon, penalties=[(1., None)])
              if hcd else Metrology.capeau_dercon)
    result = Metrology.ladder(inference=fitter).apply(frame)
    np.testing.assert_allclose(result.Quantity_iu, [1., 1., 5., 5., 10.])
    assert result.iu_rung.iloc[-1].endswith("capeau_dercon")
    if hcd:
        assert pd.isna(result.Quantity_iu_se.iloc[-1])
    else:
        assert result.Quantity_iu_se.iloc[-1] > 0


def test_different_snapshot_cannot_masquerade_as_a_fresh_fit():
    frame = reports(["Kg", "basket"], bill=[10., 30.])
    stale = Metrology.capeau_dercon(frame)
    with pytest.raises(ValueError, match="different Expenditure"):
        Metrology.ladder(inference=lambda d: stale).apply(
            frame.assign(Expenditure=frame.Expenditure * 2))


def test_missing_village_can_fall_through_to_a_nonlocal_ratio():
    frame = reports(["Kg"] * 8 + ["basket"] * 9, bill=[10.] * 8 + [70.] * 9,
                    v=["A"] * 16 + [None], Region="North")
    hcd = partial(Metrology.hierarchical_capeau_dercon, hierarchy=["Region"],
                  penalties=[(1., None)])
    no_backup = Metrology.ladder(inference=hcd).apply(frame)
    assert pd.isna(no_backup.Quantity_iu.iloc[-1])
    result = Metrology.ladder(inference=[hcd, "median_price_ratio"]).apply(frame)
    assert result.iu_rung.iloc[-2:].tolist() == ["inference/hierarchical_capeau_dercon",
                                                "item_unit"]
    assert result.Quantity_iu.iloc[-1] == pytest.approx(7.)
    pd.testing.assert_frame_equal(result[frame.columns], frame)


def test_fit_with_currency_index_and_repeated_reports():
    frame = reports(["Kg", "basket", "basket"], bill=[10., 50., 50.],
                    i="a", currency="UGX").set_index("currency", append=True)
    result = Metrology.ladder(inference=Metrology.capeau_dercon).apply(frame)
    np.testing.assert_allclose(result.Quantity_iu, [1., 5., 5.])
    assert result.index.identical(frame.index)


def test_one_shot_veto_and_partial_series_survive_an_ordered_fill():
    frame = reports(["basket", "crate", "bag"])
    veto = iter([("grain", "bag")])

    def first(d):
        return pd.Series([2., pd.NA], index=d.index, dtype="Float64")

    def second(d):
        return pd.Series(3., index=d.index)

    method = Metrology.ladder(inference=[first, second, "median_price_ratio"])
    table = method.apply(frame, no_kg=veto)
    assert table.iu_rung.tolist() == ["inference/first", "inference/second", "none"]
    np.testing.assert_allclose(table.Quantity_iu, [2., 3., np.nan])
    with pytest.raises(ValueError, match="one country"):
        method.apply(pd.concat({"Uganda": frame}, names=["country"]))


def test_changed_donor_evidence_requires_refitting_even_when_amounts_agree():
    frame = reports(["Kg", "basket"], bill=[10., 30.], Derivation="reported")
    stale = Metrology.capeau_dercon(frame)
    with pytest.raises(ValueError, match="different Derivation"):
        Metrology.ladder(inference=lambda d: stale).apply(frame.assign(Derivation="changed"))


def test_panel_support_with_a_free_local_price_and_no_market_in_the_other_wave():
    # A and B do not coexist. Kg and basket in A identify a ratio of 5.
    # B has only a basket purchase to identify its current price.
    frame = reports(["Kg", "basket", "basket", "basket"], bill=[10., 50., 100., None],
                    t=["2018-19"] * 2 + ["2019-20"] * 2, v=["A", "A", "B", "B"])
    hcd = partial(Metrology.hierarchical_capeau_dercon, penalties=[(None, None)])
    method = Metrology.ladder(inference=hcd)
    panel = method.apply(frame, serve_waves=["2019-20"])
    np.testing.assert_allclose(panel.Quantity_iu, [5., 5.])
    assert method.apply(frame.iloc[2:]).Quantity_iu.isna().all()
    pd.testing.assert_frame_equal(panel, method.apply(frame).iloc[2:])
