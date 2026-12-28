"""GH #2484. Exercise the shipped IHS3 schedule without survey microdata."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.metrology._published import _ihs3

WAVE = "2004-05"
RATIO = "median_price_ratio"
BORROW = "published"
SOURCE = "published/2010-11"


def _reports(items, units="Bunch", region="North", **columns):
    frame = pd.DataFrame(dict(i="repeat", v="v", s="purchased", t=WAVE, j=items, u=units,
                              Region=region, Quantity=2.0, Derivation="original answer"))
    frame = frame.assign(**columns).set_index(["i", "t", "v", "j", "u", "s"])
    frame.attrs["country"] = "Malawi"
    return frame


def _read(food, steps=BORROW, **kwargs):
    return ll.Metrology.ladder(inference=steps).apply(food, **kwargs)


def test_source_codes_and_regions_from_ihs3_appendix_d():
    weights = _ihs3()
    assert weights.index.is_unique
    assert set(weights.index.unique("u")) == {"Bunch", "Piece", "Heap", "Basin", "Cup", "Tin"}
    # North, Central, Southern. In particular the last two must not
    # be exchanged (#2369). Use the source, even for an unobserved cell.
    for (item, unit), kg in {
        ("Tanaposi Rape", "Bunch"): [.35, .42, .28],
        ("Onion", "Bunch"): [.25, .31, .29],
        ("Banana", "Piece"): [.17, .16, .18],
    }.items():
        food = _reports([item] * 3, unit, ["North", "Central", "Southern"])
        assert not food.index.is_unique
        result = _read(food)
        pd.testing.assert_frame_equal(result[food.columns], food)
        np.testing.assert_allclose(result.Quantity_iu, 2 * np.array(kg))
        assert result.iu_source.eq("borrowed").all()
        assert result.iu_rung.eq(SOURCE).all()
        assert result.Quantity_iu_se.isna().all()
        assert "Quantity_kg" not in result


def test_mixed_shapes_sources_and_wave_selection_preserve_native_rows():
    food = _reports(["Onion"] * 4, t=[WAVE, "2010-11", WAVE, WAVE],
                    s=["produced", "purchased", "inkind", "purchased"],
                    Quantity_kg=[np.nan, .01, 12., np.nan])
    food = food.reset_index(["t", "j", "u"])
    result = _read(food)
    assert result.iu_source.tolist() == ["borrowed", "survey_kg", "survey_kg", "borrowed"]
    np.testing.assert_allclose(result.Quantity_iu, [.5, .01, 12., .5])
    sub = _read(food, serve_waves=[WAVE])
    pd.testing.assert_frame_equal(sub, result.loc[food.t.eq(WAVE)])
    assert sub.attrs == food.attrs


def test_respect_higher_evidence_opt_out_and_vetoes():
    food = _reports(["Onion"] * 5, ["Bunch", "Kg", "Litre", "Bunch", "Bunch"],
                    Quantity_kg=[np.nan, np.nan, 9., 1., -10.])
    assert _read(food, unit_kg={"Bunch": 3.}).iu_source.tolist() == [
        "declared", "exact", "exact", "survey_kg", "unsupported"]
    for kwargs in [dict(allow_inferred=False), dict(no_kg=[("Onion", "Bunch")])]:
        result = _read(food, **kwargs)
        assert result.iu_source.tolist() == [
            "unsupported", "exact", "exact", "survey_kg", "unsupported"]
        assert result.iu.iloc[2] == "L"
    assert _read(food, None).equals(_read(food, allow_inferred=False))


def test_no_guessing_by_item_unit_region_or_source():
    food = _reports(["Onion", "Odd", "Onion", None, "Onion", "Onion", "Onion",
                     "Onion", "Onion", "Onion", "Onion"],
                    ["Bunch (Small)", "Bunch", "Bunch", "Bunch", "Bunch", "Unknown",
                     "Other", "Bunch", "Bunch", "Bunch", "Bunch"],
                    ["North"] * 2 + ["Elsewhere", "Central", None] + ["Southern"] * 6,
                    t=[WAVE] * 7 + ["2024-25", "2019-20", WAVE, WAVE],
                    Quantity=[2.] * 9 + [np.nan, -1.])
    assert _read(food).iu_source.eq("unsupported").all()
    valid = _reports(["Onion"])
    for frame in (valid.drop(columns="Region"), valid.droplevel("t"),
                  valid.droplevel("j"), valid.rename(columns={"Region": "market"})):
        assert _read(frame).Quantity_iu.isna().all()
    valid.attrs["country"] = "Mali"
    assert _read(valid).Quantity_iu.isna().all()
    with pytest.raises(ValueError, match="matching country"):
        _read(valid, country="Malawi")


def test_order_is_explicit_and_the_default_and_fit_inputs_do_not_change():
    # A 3 kg price ratio for a bunch vs the schedule's 0.25. The last
    # line has no purchase price or matching entry in the schedule.
    food = _reports(["Onion"] * 12 + ["new food"], ["Kg"] * 6 + ["Bunch"] * 7,
                    i=list(range(13)), Expenditure=[10.] * 6 + [30.] * 6 + [np.nan])
    default = ll.Metrology.ladder().apply(food)
    pd.testing.assert_frame_equal(default, _read(food, RATIO))
    assert default.iu_rung.iloc[6] == "item_unit"
    ratios = _read(food, ["item_unit", BORROW, RATIO])
    pd.testing.assert_frame_equal(default, ratios)
    earlier = _read(food, [BORROW, RATIO])
    np.testing.assert_allclose(earlier.Quantity_iu.iloc[6:12], .5)
    assert earlier.iu_rung.iloc[6:12].eq(SOURCE).all()

    def fallback(frame):
        assert "Quantity_kg" not in frame and "Quantity_iu" not in frame
        assert len(frame) == len(food)
        return pd.Series(4., index=frame.index)

    later = _read(food, [BORROW, fallback])
    assert later.iu_rung.iloc[-1] == "inference/fallback"
    assert later.iu_rung.iloc[6:12].eq(SOURCE).all()
    assert later.Quantity_iu.iloc[-1] == 8.


def test_item_first_borrows_before_across_foods_and_keeps_the_same_price_donors():
    # The priced Bunch of Onion anchors the generic Bunch price. Even
    # when its own factor is borrowed it still contributes to the price
    # prediction for an unlisted food.
    food = _reports(["Onion"] * 20 + ["Tanaposi Rape", "unlisted"],
                    ["Kg"] * 10 + ["Bunch"] * 12, i=list(range(10)) * 2 + [10, 11],
                    Expenditure=[10.] * 10 + [30.] * 10 + [np.nan] * 2)
    default = _read(food, RATIO)
    assert default.iu_rung.iloc[-2:].tolist() == ["unit", "unit"]
    preferred = _read(food, ["item_unit", BORROW, RATIO])
    assert preferred.iu_rung.iloc[10:].tolist() == ["item_unit"] * 10 + [SOURCE, "unit"]
    assert preferred.Quantity_iu.iloc[-2] == pytest.approx(.7)
    first = _read(food, [BORROW, RATIO])
    assert first.iu_rung.iloc[10:].tolist() == [SOURCE] * 11 + ["unit"]
    for result in (preferred, first):
        assert result.Quantity_iu.iloc[-1] == default.Quantity_iu.iloc[-1]


def test_no_eligible_borrowing_leaves_default_prices_alone():
    food = _reports(["Onion"] * 20, ["Kg"] * 10 + ["Bunch"] * 10,
                    i=list(range(20)), Expenditure=[10.] * 10 + [30.] * 10)
    for country in ("Malawi", "Nigeria", "Burkina_Faso"):
        frame = food.drop(columns="Region") if country == "Malawi" else food.copy()
        frame.attrs["country"] = country
        pd.testing.assert_frame_equal(_read(frame, [BORROW, RATIO]), _read(frame, RATIO))


def test_country_uses_household_region_only_when_requested(monkeypatch):
    survey = ll.Country("Malawi", preload_panel_ids=False)
    food = _reports(["Onion"] * 4, i=["a", "b", "absent", None]).drop(columns="Region")
    calls = []

    def sample(waves):
        calls.append(waves)
        return pd.DataFrame({"i": ["b", "a", None], "t": WAVE,
                             "Region": ["North", "Central", "Southern"]}).set_index(["i", "t"])

    monkeypatch.setattr(survey, "sample", sample)
    monkeypatch.setattr(survey, "_aggregate_wave_data", lambda *a, **k: food)
    monkeypatch.setattr(survey, "_no_kg_factor_cells", lambda: ())
    p = ll.Metrology.ladder(inference=BORROW)
    assert p.apply(food, country=survey, allow_inferred=False).Quantity_iu.isna().all()
    assert not calls
    with p.as_default():
        result = survey.food_acquired(units="iu")
        assert result.iu_source.tolist() == ["borrowed"] * 2 + ["unsupported"] * 2
        np.testing.assert_allclose(result.Quantity_iu, [.62, .5, np.nan, np.nan])
        totals = survey.food_quantities(units="iu")
    assert calls == [[WAVE], [WAVE]]
    assert totals.Quantity.sum() == pytest.approx(1.12)
    assert totals.attrs["iu_coverage"]["by_source"] == {"borrowed": 2, "unsupported": 2}
