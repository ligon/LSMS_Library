"""Price evidence at the exact acquisition grain, GH #1998."""
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as tr
from lsms_library.food_audit import valuation_support


def _food(*rows):
    return pd.DataFrame(rows, columns=[
        't', 'i', 'v', 'j', 'u', 's', 'Quantity', 'Expenditure'
    ]).set_index(['t', 'i', 'v', 'j', 'u', 's'])


def buy(hh, price, *, v='A', t='1', u='kg', q=1):
    return (t, hh, v, 'rice', u, 'purchased', q, price)


def own(q=1, *, v='B', t='1', u='kg', bill=None):
    return (t, 'owner', v, 'rice', u, 'produced', q, bill)


def test_repeated_donors_and_duplicate_indices_preserve_amounts_and_rows():
    a = _food(buy('a', 2), buy('a', 4), buy('b', 6),
              own(2), own(3), own(bill=15), own(1, u='unknown'),
              buy('c', 19, q=0), buy('a', 55, u='unknown'),
              buy('d', None), own(0), own(3, u='bag'))
    before = a.copy()
    expected = tr.food_acquired_valued(a, 'median_price')
    audit = valuation_support(a, national_minima=(1, 3, 4))
    pd.testing.assert_frame_equal(before, a, check_exact=True)
    rows = audit.rows
    pd.testing.assert_frame_equal(expected, rows[expected.columns], check_exact=True)
    chosen = rows.loc[rows.ValuationSource.eq('median_price')]
    assert chosen.valuation_price.tolist() == [4, 4]
    assert chosen.donor_prices.tolist() == [3, 3]
    assert chosen.donor_households.tolist() == [2, 2]
    assert chosen.donor_clusters.tolist() == [1, 1]
    assert chosen.valuation_level.tolist() == ['national', 'national']
    assert rows.loc[~rows.ValuationSource.eq('median_price'), 'donor_prices'].isna().all()
    assert rows.valuation_status.tolist()[-6:] == [
        'missing_unit', 'reported', 'reported', 'missing_payment', 'missing_quantity', 'no_donor']
    assert len(audit.by_support) == 1
    cell = audit.by_support.iloc[0]
    assert cell.share == 1 and cell.imputed == 20 and cell.acquisitions == 2
    scenarios = audit.sensitivity
    assert scenarios.national_min_prices.tolist() == [1, 3, 4]
    assert scenarios.imputed.tolist() == [20, 20, 0]
    assert scenarios.unvalued.tolist() == [3, 3, 5]
    assert scenarios.withheld.tolist() == [0, 0, 2]
    assert scenarios.total.tolist() == [121, 121, 101]
    assert scenarios.reported.eq(101).all()
    assert scenarios.purchases.eq(86).all()


def test_exact_local_boundary_and_geography_selection():
    a = _food(buy('a', 3), buy('b', 5, v='B'), buy('c', 101, v='C'),
              own(v='A'), own(v='C'), own(v='D'))
    geo = pd.DataFrame({'t': ['1'] * 4, 'v': list('ABCD'),
                        'Region': ['X', 'X', 'Y', 'Z']}).set_index(['t', 'v'])
    audit = valuation_support(a, geo=geo, threshold=2, national_minima=(4,))
    chosen = audit.rows.iloc[3:]
    assert chosen.valuation_level.tolist() == ['Region', 'national', 'national']
    assert chosen.donor_prices.tolist() == [2, 3, 3]
    assert chosen.donor_clusters.tolist() == [2, 3, 3]
    assert chosen.valuation_price.tolist() == [4, 5, 5]
    assert audit.sensitivity.national_min_prices.tolist() == [1, 4]
    assert audit.sensitivity.imputed.tolist() == [14, 4]
    assert audit.sensitivity.withheld.tolist() == [0, 2]
    assert audit.by_support.share.sum() == pytest.approx(1)
    assert audit.by_support.loc[audit.by_support.valuation_level.eq('Region'),
                                'share'].item() == pytest.approx(4 / 14)
    local = valuation_support(a, threshold=1).rows.iloc[3:]
    assert local.valuation_level.tolist() == ['v', 'v', 'national']
    assert local.donor_prices.tolist() == [1, 1, 3]


def test_single_donor_missing_ids_and_unpriced_wave():
    a = _food(buy(None, 100, v=None), own(v=None), own(2, t='2'))
    audit = valuation_support(a, threshold=1)
    row = audit.rows.iloc[1]
    assert (row.valuation_level, row.donor_prices, row.donor_households,
            row.donor_clusters) == ('national', 1, 0, 0)
    assert audit.sensitivity.unvalued.tolist() == [0, 1, 1, 1, 1, 1]
    assert audit.sensitivity.imputed.tolist() == [100, 0, 0, 0, 0, 0]
    assert audit.by_support.t.tolist() == ['1']
    anonymous = valuation_support(a.droplevel(['i', 'v'])).rows.iloc[1]
    assert pd.isna(anonymous.donor_households) and pd.isna(anonymous.donor_clusters)


@pytest.mark.parametrize('bad', [0, -1, 1.5, True, '2'])
def test_invalid_minimum(bad):
    with pytest.raises(ValueError, match='positive integer'):
        valuation_support(_food(own()), national_minima=(bad,))


def test_country_request_uses_identical_scope_and_ladder():
    acquired = _food(buy(2**55, 1), buy(2**55 + 1, 3), own())
    geo = pd.DataFrame({'t': ['1', '1'], 'v': ['A', 'B'], 'Region': ['R', 'R']})
    geo = geo.set_index(['t', 'v'])

    class Survey:
        def food_acquired(self, waves):
            assert waves == ['1']
            return acquired

        def _valuation_geo(self, waves):
            assert waves == ['1']
            return geo

    selected = valuation_support(Survey(), waves=['1'], threshold=2).rows.iloc[-1]
    assert selected.donor_households == 2
    assert selected.valuation_level == 'Region'
    with pytest.raises(ValueError, match='custom geography'):
        valuation_support(Survey(), geo=geo)
    with pytest.raises(ValueError, match='reserved'):
        valuation_support(acquired, geo=geo.rename(columns={'Region': 'national'}))
    with pytest.raises(ValueError, match='waves'):
        valuation_support(acquired, waves=['2'])


def test_currency_period_and_country_boundaries():
    a = _food(buy('a', 2), own(), own(t='2'))
    with pytest.raises(ValueError, match='currency'):
        valuation_support(a.assign(currency=['A', 'B', 'B']))
    with pytest.raises(ValueError, match='country'):
        valuation_support(pd.concat([a, a], keys=['x', 'y'], names=['country']))
    audit = valuation_support(a.assign(currency=['X', 'X', 'Y']))
    assert audit.sensitivity.currency.tolist() == ['X'] * 3 + ['Y'] * 3
    assert audit.by_support.currency.tolist() == ['X']
    empty = valuation_support(a.loc[a.Expenditure.isna()])
    assert empty.by_support.empty and empty.sensitivity.imputed.eq(0).all()
    assert empty.sensitivity.unvalued.eq(1).all()

@pytest.mark.parametrize("key", ["t", "j", "u", "v"])
def test_distinct_raw_keys_must_not_pool_after_string_conversion(key):
    a = _food(buy("a", 40), buy("b", 200, q=2), own(3)).reset_index()
    a[key] = [2020, 2020, "2020"]
    with pytest.raises(ValueError, match="same string"):
        valuation_support(a)
    if key == "t":
        with pytest.raises(ValueError, match="currency"):
            valuation_support(a.assign(currency=["A", "A", "B"]))


@pytest.mark.parametrize("key", ["period", "recall_days", "currency", "size", "UnitSize"])
@pytest.mark.parametrize("other", ["B", "  ", None])
def test_incompatible_recall_or_size_prevents_a_combined_total(key, other):
    a = _food(buy("a", 40), buy("b", 200, q=2), own(3)).assign(**{key: ["A", "A", other]})
    with pytest.raises(ValueError, match=key):
        valuation_support(a)


def test_size_can_vary_by_food_unit_or_wave():
    a = _food(buy("a", 40), buy("b", 200, u="bag"), own(3), own(t="2"))
    audit = valuation_support(a.assign(size=["A", "B", "A", "B"]))
    assert audit.rows.Expenditure.iloc[2] == 120


@pytest.mark.parametrize("key", ["country", "currency", "t", "s", "j", "u", "i", "v"])
def test_duplicate_key_on_different_axes_is_ambiguous(key):
    a = _food(buy("a", 2), own())
    if key not in a.index.names:
        a = a.assign(**{key: "A"}).set_index(key, append=True)
    with pytest.raises(ValueError, match="Ambiguous"):
        valuation_support(a.assign(**{key: ["A", "B"]}))


@pytest.mark.parametrize("key", ["country", "t", "j", "s"])
def test_missing_scope_and_identity_are_not_price_keys(key):
    a = _food(buy("a", 40), own()).reset_index()
    a[key] = "   "
    with pytest.raises(ValueError, match="known"):
        valuation_support(a)


@pytest.mark.parametrize("flat", [True, False])
def test_nullable_large_ids_blank_ids_and_duplicate_labels(flat):
    a = _food(buy("a", 40), buy("b", 200, q=2), own(3)).reset_index()
    a.index = pd.Index([7, 7, 7], name="line")
    ids = pd.array([2**53, 2**53 + 1, pd.NA], dtype="Int64")
    for blank, n in ((False, 2), (True, 0)):
        data = a.assign(i=" " if blank else ids, v=None if blank else ids.fillna(12))
        if not flat:
            data = data.set_index(list("tivjus"))
        rows = valuation_support(data).rows
        pd.testing.assert_index_equal(rows.index, data.index, exact=True)
        assert rows.Expenditure.tolist() == [40, 200, 210]
        assert rows.donor_households.iloc[2] == rows.donor_clusters.iloc[2] == n


def test_geography_names_cannot_disguise_a_coarser_cell_as_a_cluster():
    a = _food(buy("a", 1), buy("b", 2, v="B"), own(v="C"))
    idx = pd.MultiIndex.from_product([["1"], list("ABC")], names=["t", "v"])
    for columns in (["v"], ["national"], [12, "12"]):
        with pytest.raises(ValueError, match="reserved|distinct"):
            valuation_support(a, threshold=2, geo=pd.DataFrame("area", index=idx, columns=columns))


def test_infinite_money_is_not_a_sensitivity_total():
    a = _food(buy("a", np.inf), buy("b", -np.inf), own())
    with pytest.raises(ValueError, match="infinite"):
        valuation_support(a)
    assert np.isposinf(a.Expenditure.iloc[0]) and np.isneginf(a.Expenditure.iloc[1])

@pytest.mark.parametrize("key", ["u", "v"])
@pytest.mark.parametrize("flat", [True, False])
def test_low_bits_survive_the_price_ladder(key, flat):
    """GH #2038: the ladder keeps exact integer keys, so a nullable integer
    spelling values the row as its text spelling does (it used to be refused
    here, because the ladder rounded the codes above 2**53 together)."""
    a = _food(buy("a", 40), buy("b", 200, q=2), own(3), buy("d", 2000)).reset_index()
    a[key] = pd.array([2**53, 2**53 + 1, 2**53, pd.NA], dtype="Int64")
    text = a.assign(**{key: a[key].astype("string")})
    if not flat:
        a = a.set_index(list("tivjus"))
        text = text.set_index(list("tivjus"))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        exact = valuation_support(a, threshold=2).rows
        spelled = valuation_support(text, threshold=2).rows
    assert exact.Expenditure.iloc[2] == spelled.Expenditure.iloc[2]
    assert exact.valuation_level.iloc[2] == spelled.valuation_level.iloc[2]


@pytest.mark.parametrize("labels", [["", "", ""], ["  ", "  ", "  "],
                                    [1, "1", 1], ["__nogeo_2__", "__nogeo_2__", None]])
@pytest.mark.parametrize("cluster", [False, True])
def test_uncertain_market_cannot_claim_local_support(labels, cluster):
    a = _food(buy("a", 40), buy("b", 200, v="B", q=2), own(3, v="C"))
    geo = None
    if cluster:
        a = a.reset_index().assign(v=labels)
    else:
        idx = pd.MultiIndex.from_product([["1"], list("ABC")], names=["t", "v"])
        geo = pd.DataFrame({"Area": labels}, index=idx)
    with pytest.raises(ValueError, match="geography|same string"):
        valuation_support(a, geo=geo, threshold=2)

@pytest.mark.parametrize("dtype", ["int64", "Int64"])
def test_incomplete_geography_cannot_merge_area_codes_on_join(dtype):
    a = _food(buy("a", 40), buy("b", 200, q=2, v="B"), own(3, v="C"),
              buy("d", 2000, q=4, v="D"))
    idx = pd.MultiIndex.from_product([["1"], list("ABC")], names=["t", "v"])
    ids = pd.array([2**53, 2**53 + 1, 2**53], dtype=dtype)
    geo = pd.DataFrame({"Area": ids}, index=idx)
    # GH #2038: the join keeps the codes exact, so the numeric map values the
    # row as its text spelling does (it used to be refused here).
    for area in (geo, geo.astype(str)):
        with pytest.warns(UserWarning, match="resolved to nothing"):
            result = valuation_support(a, threshold=2, geo=area)
        assert result.rows.valuation_level.iloc[2] == "national"
        assert result.rows.Expenditure.iloc[2] == 300
        assert result.sensitivity.withheld.tolist() == [0, 1, 1]


@pytest.mark.parametrize("flat", [False, True])
@pytest.mark.parametrize("offset", [0, 1])
def test_geography_checks_exact_cluster_before_join(flat, offset):
    # 2**53 + 1 is the only large acquisition key. No other *acquisition*
    # can collide with it, but a different key in the map can still match.
    x = 2**53
    a = _food(buy("a", 40), buy("b", 200, q=2), own(3), buy("d", 2000, q=4)).reset_index()
    a["v"] = pd.array([1, 2, x + 1, None], dtype="Int64")
    if not flat:
        a = a.set_index(list("tivjus"))
    idx = pd.MultiIndex.from_product([["1"], [1, 2, x + offset]], names=["t", "v"])
    geo = pd.DataFrame({"Area": ["A"] * 3}, index=idx)
    # GH #2038: the integer join is now exact; check_geography still guards
    # it, and the result must equal the text-keyed one below.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", tr.ValuationLadderWarning)
        exact = valuation_support(a, geo=geo, threshold=2, national_minima=[10])

    # String keys retain all digits. Only an actual match can grant the
    # recipient the two donors in area A and escape a national minimum.
    labels = a.reset_index() if not flat else a.copy()
    labels["v"] = labels.v.astype("string")
    geo.index = geo.index.set_levels(geo.index.levels[1].astype(str), level="v")
    # Only an unmatched known cluster triggers a warning.
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", tr.ValuationLadderWarning)
        result = valuation_support(labels, geo=geo, threshold=2, national_minima=[10])
    missing = [w for w in caught if issubclass(w.category, tr.ValuationLadderWarning)]
    assert len(missing) == 1 - offset
    assert result.rows.valuation_level.iloc[2] == ("Area" if offset else "national")
    assert result.rows.Expenditure.iloc[2] == (210 if offset else 300)
    assert exact.rows.valuation_level.iloc[2] == result.rows.valuation_level.iloc[2]
    assert exact.rows.Expenditure.iloc[2] == result.rows.Expenditure.iloc[2]
    assert result.sensitivity.withheld.tolist() == [0, 1 - offset]


def test_geography_checks_wave_identity_across_the_lookup():
    a = _food(buy("a", 40, t=1), buy("b", 200, q=2, t=1, v="B"),
              own(3, t=1, v="C"), buy("d", 2000, q=4, t=1, v="D"))
    idx = pd.MultiIndex.from_product([[1], list("ABCD")], names=["t", "v"])
    geo = pd.DataFrame({"Area": list("AAAB")}, index=idx)
    # The valuation ladder looks up the text "1", losing an integer
    # wave that was available on both sides of the join.
    with pytest.raises(ValueError, match="exact .*geography"):
        valuation_support(a, geo=geo, threshold=2)


@pytest.mark.parametrize("extra", [False, True])
def test_geography_keeps_agreeing_copies_and_rejects_conflicts(extra):
    a = _food(buy("a", 40), buy("b", 200, q=2, v="B"), own(3, v="C"),
              buy("d", 2000, q=4, v="D"))
    geo = pd.DataFrame({"v": list("ABCCD"), "t": "1", "passage": [1, 1, 1, 2, 1],
                        "Area": list("AAAAB"), "Region": [None] * 5})
    keys = ["v", "t", "passage"] if extra else ["v", "t"]
    geo = geo.set_index(keys)[["Area", "Region"]]
    with pytest.warns(UserWarning, match="resolved to nothing"):
        kept = valuation_support(a, geo=geo, threshold=2)
    assert kept.rows.Expenditure.iloc[2] == 210
    for other in ("B", None):
        geo.iloc[3, 0] = other
        for table in (geo, geo.iloc[::-1]):
            with pytest.raises(ValueError, match="conflicting geography"):
                valuation_support(a, geo=table, threshold=2)


@pytest.mark.parametrize("missing", [None, "", "  "])
def test_unlocated_cluster_cannot_gain_a_market_from_the_map(missing):
    a = _food(buy("a", 40), buy("b", 200, q=2, v="B"), own(3, v=None),
              buy("d", 2000, q=4, v="D"))
    idx = pd.MultiIndex.from_product([["1"], ["A", "B", missing, "D"]], names=["t", "v"])
    geo = pd.DataFrame({"Area": list("AAAB")}, index=idx)
    with pytest.raises(ValueError, match="known .*geography"):
        valuation_support(a, geo=geo, threshold=2)
    with warnings.catch_warnings():
        warnings.simplefilter("error", tr.ValuationLadderWarning)
        audit = valuation_support(a, geo=geo.iloc[[0, 1, 3]], threshold=2)
    assert audit.rows.Expenditure.iloc[2] == 300
    assert audit.rows.valuation_level.iloc[2] == "national"
