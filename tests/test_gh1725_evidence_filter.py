"""Guinea-Bissau #1725. Rounded reports can use a factor without estimating it."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import transformations as T

COUNTRY = "Guinea-Bissau"
OLD, NEW = "2018-19", "2021-22"
KEY = "Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even"
ZERO = "Guinea-Bissau::food_acquired::s07bq03a-rounded-to-zero-withheld"
BILL = "Guinea-Bissau::food_acquired::7day-purchase-at-last-purchase-unit-value"


def reports(t, key, bill, source="purchased", bunch="Bunch"):
    # Odd quantities on purpose. Only the registry key identifies rounded rows.
    index = pd.MultiIndex.from_product(
        [[t], range(10), ["fruit"], ["kg", bunch], [source]],
        names=["t", "i", "j", "u", "s"],
    )
    return pd.DataFrame({
        "Quantity": 1.0, "Expenditure": [100.0, float(bill)] * 10, "Derivation": key,
    }, index=index)


def waves(source="purchased", key=KEY):
    return pd.concat([reports(OLD, BILL, 300, source), reports(NEW, key, 700)])


def record(result):
    return result.attrs["kg_factor_evidence"]["rounded"]


@pytest.mark.parametrize("key", [KEY, KEY + "+" + BILL, BILL + "+" + KEY, BILL + " + " + KEY])
def test_only_clean_prices_vote_and_both_waves_receive_the_factor(key):
    df = waves(key=key)
    df["Derivation"] = df.Derivation.astype("category")
    before = df.copy()
    both = T.food_kg_factors(df)
    assert both.xs("Bunch", level="u").kg_per_unit.eq(3).all()
    assert both.xs("Bunch", level="u").kg_item_n_waves.eq(1).all()
    assert both.attrs["kg_factor_evidence"]["priced_rows_read"] == 20
    for t in [OLD, NEW]:
        part = T.food_kg_factors(df, serve_waves=iter([t]))
        pd.testing.assert_frame_equal(part, both.xs(t, level="t", drop_level=False))
        rec = record(part)
        assert rec["key"] == KEY and rec["unit"] == "kg"
        assert rec["rows_excluded"] == rec["priced_rows_excluded"] == 20
        assert rec["eligible_price_waves"] == [OLD]
        assert rec["positive_reports"] == (20 if t == NEW else 0)
        assert rec["direct"] == rec["inferred"] == (10 if t == NEW else 0)
        assert rec["without_factor"] == 0
        assert rec["borrowed_from"] == ({OLD: 10} if t == NEW else {})
    pd.testing.assert_frame_equal(df, before)


@pytest.mark.parametrize("key", [
    KEY + "-near", "prefix-" + KEY, KEY.replace(COUNTRY, "Other"),
    KEY.replace("food_acquired", "another_table"), KEY + "|" + BILL, ZERO, None,
])
def test_no_matching_token_leaves_every_price_in_the_fit(key):
    df = waves(key=key)
    got = T.food_kg_factors(df)
    control = T.food_kg_factors(df.drop(columns="Derivation"))
    pd.testing.assert_frame_equal(got, control)
    assert got.attrs == control.attrs
    assert "rounded" not in got.attrs["kg_factor_evidence"]
    assert got.xs("Bunch", level="u").kg_per_unit.eq(5).all()


@pytest.mark.parametrize("source,rung", [
    ("purchased", "item_unit"), ("produced", "item_unit_nonpurchase"),
])
@pytest.mark.parametrize("min_reports", [5, 100])
def test_both_price_regimes_and_fallback_eligibility(source, rung, min_reports):
    # The excluded purchases cannot veto an eligible non-purchase fallback.
    df = pd.concat([waves(source), reports(NEW, KEY, 900, "inkind")])
    f = T.food_kg_factors(df, min_reports=min_reports, serve_waves=[NEW])
    bunch = f.xs("Bunch", level="u")
    assert bunch.kg_per_unit.eq(3).all()
    assert bunch.kg_cell_has_purchase.eq(source == "purchased").all()
    assert bunch.KgFactorSource.eq(rung if min_reports == 5 else rung.removeprefix("item_")).all()
    evidence = f.attrs["kg_factor_evidence"]
    assert evidence["priced_rows_read"] == (20 if source == "purchased" else 0)
    assert evidence["fallback"]["priced_rows_read"] == (
        {} if source == "purchased" else {"produced": 20})
    assert record(f)["borrowed_from"] == {OLD: 20}


def test_no_new_wave_prices_or_purchase_cells_in_size_pool_or_source_free_input():
    df = pd.concat([reports(OLD, BILL, 300), reports(NEW, KEY, 700, bunch="Bunch (Inteiro)")])
    bare = df.droplevel("s")
    f = T.food_kg_factors(bare)
    assert f.xs("Bunch", level="u").kg_per_unit.eq(3).all()
    assert f.xs("Bunch (Inteiro)", level="u").kg_per_unit.isna().all()
    assert f.attrs["kg_factor_evidence"]["source_level"] is False
    assert record(f)["without_factor"] == 10


def test_standalone_target_preserves_direct_mass_without_lending_it():
    df = reports(NEW, KEY, 700)
    df["Quantity_kg"] = np.nan
    df.iloc[1, df.columns.get_loc("Quantity_kg")] = 2.0
    df.iloc[3, df.columns.get_loc("Quantity_kg")] = 4.0
    df.iloc[3, df.columns.get_loc("Quantity")] = np.nan
    f = T.food_kg_factors(df)
    assert f.KgFactorSource.iloc[1] == f.KgFactorSource.iloc[3] == "survey_kg"
    assert f.kg_per_unit.iloc[1] == 2.0
    assert f.xs("kg", level="u").KgFactorSource.eq("metric").all()
    assert f.xs("Bunch", level="u").KgFactorSource.eq("none").sum() == 8
    assert record(f)["borrowed_from"] == {}
    assert record(f)["eligible_price_waves"] == []
    assert record(f)["positive_reports"] == 19
    assert record(f)["direct"] == 11
    q = T.food_quantities_from_acquired(df)
    assert q.xs("kg", level="u").Quantity.sum() == 16.0
    assert q.xs("Bunch", level="u").Quantity.sum() == 8.0


def test_native_prices_and_served_bills_stay_on_the_original_rows():
    df = waves()
    df["Price"] = df["Expenditure"] / 2
    expected = {"unitvalue": 700, "unitprice": 350, "kgvalue": 700 / 3, "kgprice": 350 / 3}
    for mode, price in expected.items():
        out = T.food_prices_from_acquired(df, units=mode, serve_waves=[NEW])
        if mode.startswith("kg"):
            assert record(out)["borrowed_from"] == {OLD: 10}
        else:
            assert "kg_factor_evidence" not in out.attrs
        values = out.xs("Bunch", level="u").Price
        assert np.allclose(values, price)
    amounts = T.food_quantities_from_acquired(df, serve_waves=[NEW])
    assert amounts.Quantity.sum() == 40
    assert record(amounts)["borrowed_from"] == {OLD: 10}
    assert T.food_quantities_from_acquired(df, units="units").Quantity.sum() == 40


def test_unpriced_rows_and_vetoes_still_follow_serving_precedence():
    df = waves()
    df.loc[df.index.get_level_values("t") == NEW, "Expenditure"] = np.nan
    borrowed = T.food_kg_factors(df, serve_waves=[NEW])
    assert record(borrowed)["priced_rows_excluded"] == 0
    assert record(borrowed)["borrowed_from"] == {OLD: 10}
    vetoed = T.food_kg_factors(df, no_kg=[("fruit", None)], serve_waves=[NEW])
    assert vetoed.xs("kg", level="u").kg_per_unit.eq(1).all()
    assert vetoed.xs("Bunch", level="u").kg_per_unit.isna().all()
    assert record(vetoed)["borrowed_from"] == {}
    declared = T.food_kg_factors(df, unit_kg={"bunch": 8}, serve_waves=[NEW])
    assert declared.xs("Bunch", level="u").kg_per_unit.eq(8).all()
    assert record(declared)["direct"] == 20
    volume = reports(NEW, KEY, 700, bunch="litre").drop(columns="Expenditure")
    litres = T.food_kg_factors(volume, volume_as_mass=False)
    assert litres.xs("litre", level="u").kg_per_unit.isna().all()
    assert record(litres)["eligible_price_waves"] == []


@pytest.mark.parametrize("column", [False, True])
def test_rows_scope_the_key_even_in_a_shared_pool(column):
    data = pd.concat({COUNTRY: waves(), "Other": waves()}, names=["country"])
    if column:
        data = data.reset_index("country")
    data.attrs["country"] = "Other"
    separate = T.food_kg_factors(data)
    bunch = separate.xs("Bunch", level="u")
    assert bunch.kg_per_unit.tolist() == [3] * 20 + [5] * 20
    evidence = separate.attrs["kg_factor_evidence"]
    assert evidence[COUNTRY]["rounded"]["borrowed_from"] == {OLD: 10}
    assert "rounded" not in evidence["Other"]
    shared = T.food_kg_factors(data, pool_countries=True)
    assert shared.attrs["kg_factor_evidence"]["priced_rows_read"] == 60
    assert record(shared)["rows_excluded"] == 20
    assert record(shared)["borrowed_from"] == {}
    reduced = T.food_quantities_from_acquired(data)
    assert "rounded" not in reduced.attrs["kg_factor_evidence"]["Other"]
    assert reduced.attrs["kg_factor_evidence"][COUNTRY]["rounded"]["borrowed_from"] == {OLD: 10}


def test_several_price_waves_are_eligible_but_the_donor_is_ambiguous():
    df = pd.concat([waves(), reports("another", BILL, 500)])
    result = T.food_kg_factors(df, serve_waves=[NEW])
    assert result.xs("Bunch", level="u").kg_per_unit.eq(4).all()
    assert record(result)["eligible_price_waves"] == [OLD, "another"]
    assert record(result)["inferred"] == 10
    assert record(result)["borrowed_from"] == {}


def test_duplicate_labels_and_untagged_prices_in_the_same_wave():
    # Interleaved duplicates must stay aligned with their own evidence flags.
    clean = reports(NEW, BILL, 300)
    marked = reports(NEW, KEY, 700)
    df = pd.concat([clean, marked]).sort_index()
    f = T.food_kg_factors(df)
    assert f.index.equals(df.index)
    assert f.xs("Bunch", level="u").kg_per_unit.eq(3).all()
    assert record(f)["eligible_price_waves"] == [NEW]
    assert record(f)["inferred"] == 10
    assert record(f)["borrowed_from"] == {}
    empty = T.food_kg_factors(df, serve_waves=[])
    assert record(empty)["positive_reports"] == 0
    assert record(empty)["rows_excluded"] == 20


def test_measured_baseline_on_an_unpriced_native_quantity_cannot_vote():
    clean = reports(OLD, BILL, 300)
    measured = reports(OLD, KEY, 700, bunch="Basket")
    measured["Quantity_kg"] = 0.125
    measured["Quantity"] = np.nan
    f = T.food_kg_factors(pd.concat([clean, measured]))
    assert f.xs("Bunch", level="u").kg_per_unit.eq(3).all()
    assert f.KgFactorSource.eq("survey_kg").sum() == 20
    assert record(f)["positive_reports"] == record(f)["priced_rows_excluded"] == 0


def test_zero_bills_cannot_obscure_the_donor_and_an_unrun_fit_reports_no_prices():
    zero = reports("another", BILL, 100).assign(Expenditure=0.0)
    f = T.food_kg_factors(pd.concat([waves(), zero]))
    assert record(f)["eligible_price_waves"] == [OLD]
    assert record(f)["borrowed_from"] == {OLD: 10}
    no_fit = T.food_kg_factors(waves().reset_index(["i", "t"]))
    assert record(no_fit)["priced_rows_excluded"] == 0
    assert record(no_fit)["borrowed_from"] == {}


def test_positive_coverage_and_international_units_keep_the_underlying_reports():
    from lsms_library._food_iu import annotate_food

    df = waves().assign(Category="fruit")
    df.iloc[20:23, df.columns.get_loc("Quantity")] = [0, -2, np.nan]
    f = T.food_kg_factors(df)
    assert record(f)["positive_reports"] == 17
    assert record(f)["direct"] == 8
    assert record(f)["borrowed_from"] == {OLD: 9}
    iu = annotate_food(df, serve_waves=[NEW])
    pd.testing.assert_frame_equal(iu[df.columns], df.xs(NEW, level="t", drop_level=False))
    assert iu.xs("Bunch", level="u").Quantity_iu.dropna().tolist() == [3] * 9


def _same_groups(left, right, column):
    """Check keys and values without printing any survey rows on a mismatch."""
    left = left.reorder_levels(right.index.names)
    if (len(left) != len(right) or not left.index.is_unique or not right.index.is_unique
            or not left.index.isin(right.index).all()):
        pytest.fail("Group keys differ", pytrace=False)
    if not np.allclose(left[column].reindex(right.index).to_numpy(dtype=float),
                       right[column].to_numpy(dtype=float),
                       equal_nan=True, rtol=1e-12, atol=1e-15):
        pytest.fail("Group values differ", pytrace=False)


class _HeldFood:
    """Keep survey values out of the default pytest fixture representation."""

    def __init__(self):
        self.frame = ll.Country(COUNTRY).food_acquired()


@pytest.mark.requires_s3
class TestReleasedReports:
    @pytest.fixture(scope="class")
    def acquired(self):
        return _HeldFood()

    def test_direct_estimates_and_provenance(self, acquired):
        df = acquired.frame
        before = df.copy()
        f = T.food_kg_factors(df)
        later = df.index.get_level_values("t") == NEW
        positive = later & df.Quantity.gt(0).fillna(False).to_numpy(dtype=bool)
        withheld = later & df.Quantity.isna().to_numpy()
        # Reduce to scalars before asserting. Rewriting a failed chained
        # assertion can display every intermediate Series and its index.
        n_positive, n_withheld = int(positive.sum()), int(withheld.sum())
        assert n_positive == 129_384
        assert n_withheld == 3_945
        if not df.Expenditure[withheld].isna().all():
            pytest.fail("Zero-withheld reports contributed a bill")
        converted = int(f.kg_per_unit[positive].notna().sum())
        metric = int(f.KgFactorSource[positive].eq("metric").sum())
        unresolved = int(f.KgFactorSource[positive].eq("none").sum())
        assert converted == 99_760
        assert metric == 11_856
        assert unresolved == 29_624
        rec = record(f)
        assert rec["rows_excluded"] == rec["positive_reports"] == 129_384
        assert rec["priced_rows_excluded"] == 80_647
        assert rec["direct"] == 11_856
        assert rec["inferred"] == 87_904
        assert rec["without_factor"] == 29_624
        assert rec["eligible_price_waves"] == [OLD]
        assert rec["borrowed_from"] == {OLD: 87_904}
        priced = f.attrs["kg_factor_evidence"]["priced_rows_read"]
        assert priced == 77_155
        earlier = df[~later]
        alone = T.food_kg_factors(earlier)
        paired = f[~later]
        if not paired.equals(alone):
            pytest.fail("Older factors changed when the new wave was added")
        if not df.equals(before):
            pytest.fail("Factor estimation changed the reports")

    @pytest.mark.parametrize("method,mode,column", [
        ("food_quantities", "kgs", "Quantity"), ("food_prices", "kgvalue", "Price"),
    ])
    def test_country_and_feature_use_the_same_factors(self, acquired, method, mode, column):
        country = ll.Country(COUNTRY)
        read = getattr(country, method)
        all_waves = read(units=mode)
        old = all_waves.xs(OLD, level="t", drop_level=False)
        new = all_waves.xs(NEW, level="t", drop_level=False)
        alone = getattr(T, method + "_from_acquired")(
            acquired.frame.xs(OLD, level="t", drop_level=False), units=mode)
        _same_groups(old.droplevel("v"), alone, column)
        old_count, new_count = len(old), len(new)
        if column == "Quantity":
            old_kg = old.xs("kg", level="u").Quantity.sum()
            new_kg = new.xs("kg", level="u").Quantity.sum()
            native = int((new.index.get_level_values("u") != "kg").sum())
            assert old_count == 126_925
            assert old_kg == pytest.approx(226_906.88, rel=0, abs=0.01)
            assert new_kg == pytest.approx(179_147.86, rel=0, abs=0.01)
            assert native == 29_624
        else:
            price_sum = old.Price.sum()
            assert old_count == 77_155
            assert price_sum == pytest.approx(64_909_901.59, rel=0, abs=0.01)
            assert new_count == 62_744
        for t, rows in [(OLD, old), (NEW, new)]:
            one = read(waves=[t], units=mode)
            _same_groups(one, rows, column)
            metadata = record(one)
            assert metadata["eligible_price_waves"] == [OLD]
            assert metadata["borrowed_from"] == ({OLD: 87_904} if t == NEW else {})
        feature = ll.Feature(method)([COUNTRY], units=mode)
        if column == "Price":
            currencies = set(feature.index.get_level_values("currency"))
            assert currencies == {"XOF"}
            feature = feature.droplevel("currency")
        _same_groups(feature.droplevel("country"), all_waves, column)
        carried, expected = record(feature), record(all_waves)
        assert carried == expected
        assert carried["borrowed_from"] == {OLD: 87_904}
