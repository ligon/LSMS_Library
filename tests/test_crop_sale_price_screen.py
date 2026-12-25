"""The sale-price comparison of ``crop_disposition(valuation='sale_price')``.

Maintainer ruling, 2026-12-24 (issue 2015): a sale priced more than 10 times above or
below the median of at least three other households prices nothing, neither its own
household's uses (left blank, not given the median) nor anybody else's; a use priced
from fewer than three sellers keeps its value and is marked.  A sale within 3 times of
the median of at least three other households of its cluster is kept (ruled the same day).
"""
import json

import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from tests.test_gh2015_crop_valuation import (
    E1, S12, W, EthiopiaLike, FakeCountry, eth_row, frame, row, sellers, value)

HIGH, LOW, UNSEEN = V.SALE_PRICE_CAUTIONS
FEW, OWN_UNSEEN = V.USE_CAUTIONS


def valued(rows, country=None, **kw):
    return V.value_disposition(country or FakeCountry(), frame(rows), **kw)


def counts(out, name='Mali', wave=W):
    return out.attrs[V.ATTRS_KEY][name]['waves'][wave]


@pytest.mark.parametrize('price,caution', [(1001.0, HIGH), (1000.0, None), (10.0, None), (9.9, LOW)])
def test_a_sale_outside_the_band_prices_none_of_its_households_uses(price, caution):
    rows = sellers(12, price=100.0) + [row('h1', 'sold', 1.0, 'Tas', value=price),
                                       row('h1', 'stored', 3.0, 'Tas')]
    out = valued(rows)
    sale, use = value(out, 'h1', 'sold'), value(out, 'h1', 'stored')
    assert sale['Value'] == price and sale['ValuationSource'] == 'reported'   # as recorded
    if caution is None:
        assert pd.isna(sale['valuation_caution'])
        assert use['Value'] == pytest.approx(3 * price) and use['ValuationSource'] == 'own_sale_unit'
        return
    assert sale['valuation_caution'] == caution
    assert pd.isna(use['Value'])                       # blank, not the 12 sellers' median
    assert use['ValuationSource'] == 'none'
    assert use['valuation_withheld'] == 'own_sale_price_implausible'
    got = counts(out)
    assert got['donors']['excluded_sale_price'] == 1 and got['donors']['excluded_site_q'] == 0
    assert got['donors']['sales_priced'] == 13 and got['donors']['per_unit'] == 12
    assert got['caution'][caution] == {'rows': 1, 'value': price}


def chat(n, *, price=440.0, v='E', start=50, **kw):
    """n sellers of one cluster, away from the country's price."""
    return sellers(n, price=price, v=v, start=start, **kw)


def test_a_cluster_whose_ten_sales_all_fail_comes_back():
    """Ethiopia 2013-14, chat in cluster 130101088801304: ten sellers near 440 birr a kilogram,
    about 27 in the country.  Each supports the others, though the country rule fails all."""
    rows = sellers(30, price=27.0, u='Kg') + chat(10, u='Kg')
    rows += [row('s50', 'stored', 3.0, 'Kg', v='E'), row('h1', 'stored', 3.0, 'Kg', v='E')]
    out = valued(rows)
    assert pd.isna(value(out, 's50', 'sold')['valuation_caution'])
    use = value(out, 's50', 'stored')
    assert (use['ValuationSource'], use['Value']) == ('own_sale_unit', 1320.0)
    # and they price a neighbour that sold nothing, at the cluster's own median
    assert value(out, 'h1', 'stored')['Value'] == 1320.0
    donors = counts(out)['donors']
    assert donors['kept_by_neighbours'] == 10 and donors['excluded_sale_price'] == 0
    assert donors['sales_priced'] == donors['per_unit'] == 40


@pytest.mark.parametrize('neighbours,price,kept', [
    (3, 440.0, True), (2, 440.0, False),                  # three others, not two
    (3, 147.0, True), (3, 146.0, False),                  # within 3 times of them
    (3, 1319.0, True), (3, 1321.0, False)])
def test_how_many_neighbours_and_how_close(neighbours, price, kept):
    rows = (sellers(20, price=1.0) + chat(neighbours, price=price)
            + [row('h1', 'sold', 1.0, 'Tas', value=440.0, v='E'),
               row('h1', 'stored', 3.0, 'Tas', v='E')])
    out = valued(rows)
    assert pd.isna(value(out, 'h1', 'sold')['valuation_caution']) == kept
    assert pd.isna(value(out, 'h1', 'stored')['Value']) != kept


@pytest.mark.parametrize('price,neighbours,country', [(1320.0, 440.0, 1.0), (100.0, 300.0, 5000.0)])
def test_exactly_three_times_its_neighbours_price_is_kept(price, neighbours, country):
    rows = (sellers(20, price=country) + chat(3, price=neighbours)
            + [row('h1', 'sold', 1.0, 'Tas', value=price, v='E')])
    out = valued(rows)
    assert pd.isna(value(out, 'h1', 'sold')['valuation_caution'])
    # the three support one another, each with the two others and h1
    assert counts(out)['donors']['kept_by_neighbours'] == 4


@pytest.mark.parametrize('other', [dict(v='F'), dict(v=None), dict(condition='Epis'),
                                   dict(u='Plat')])
def test_support_is_from_the_same_cluster_state_and_unit(other):
    """h1 is alone in the country with its price in its own cluster, state and unit."""
    v = other.get('v', 'E')
    rows = sellers(20, price=1.0) + [row('h1', 'sold', 1.0, 'Tas', value=440.0,
                                         v=None if v is None else 'E'),
                                     row('h1', 'stored', 3.0, 'Tas', v=None if v is None else 'E')]
    rows += chat(3, **other)
    assert value(valued(rows), 'h1', 'sold')['valuation_caution'] == HIGH


def test_the_households_own_sales_are_no_neighbours():
    rows = sellers(20, price=1.0) + chat(2)
    rows += [dict(row('h1', 'sold', 1.0, 'Tas', value=440.0, v='E'), source_variable=str(k),
                  production_obs=str(k)) for k in range(4)]
    out = valued(rows)
    assert counts(out)['donors']['kept_by_neighbours'] == 0
    assert counts(out)['donors']['excluded_sale_price'] == 6


def test_support_is_on_the_basis_that_failed():
    """h1 fails per kilogram (nobody else sold its unit).  Three neighbours at its price per
    kilogram, in other sacks, support it; three at an ordinary price do not."""
    def out(price, country=()):
        near = [r for k, size in enumerate((20, 30, 40)) for r in
                chat(1, price=price * size, u=f'Sac ({size} Kg)', start=60 + k)]
        return valued(sellers(20, price=1.0, u='Kg') + list(country) + near + [
            row('h1', 'sold', 1.0, 'Sac (50 Kg)', value=22000.0, v='E'),
            row('h1', 'stored', 1.0, 'Sac (50 Kg)', v='E')])
    assert value(out(440.0), 'h1', 'stored')['Value'] == 22000.0
    assert value(out(1.0), 'h1', 'sold')['valuation_caution'] == HIGH
    # sold in the same sack elsewhere, it fails per sack, and nobody near sold that sack
    elsewhere = sellers(4, price=50.0, u='Sac (50 Kg)', start=80)
    assert value(out(440.0, elsewhere), 'h1', 'sold')['valuation_caution'] == HIGH


def test_a_sale_with_an_impossible_quantity_is_not_judged():
    """Its price is as unreliable as its quantity: Site Q leaves it out, unjudged and
    no vote, and by the earlier ruling its household's use gets the median."""
    rows = sellers(40, price=5.0) + [row('h1', 'sold', 5000.0, 'Tas', value=50.0),
                                     row('h1', 'stored', 3.0, 'Tas')]
    out = valued(rows)
    assert pd.isna(value(out, 'h1', 'sold')['valuation_caution'])
    use = value(out, 'h1', 'stored')
    assert (use['ValuationSource'], use['Value']) == ('median_sale_unit', 15.0)
    donors = counts(out)['donors']
    assert donors['excluded_site_q'] == 1 and donors['excluded_sale_price'] == 0


@pytest.mark.parametrize('other', [{'t': '2018-19'}, {'condition': 'Cob'}, {'crop': 'Riz'}])
def test_other_rounds_conditions_and_crops_judge_no_sale_by_the_unit(other):
    rows = [{**r, **other} for r in sellers(5, price=5.0)]
    rows += [row('h1', 'sold', 1.0, 'Tas', value=500.0)]
    assert value(valued(rows), 'h1', 'sold')['valuation_caution'] == UNSEEN


def test_a_frame_of_several_countries_is_refused():
    both = pd.concat({c: frame(sellers(4, price=5.0)) for c in ('Mali', 'Uganda')},
                     names=['country'])
    with pytest.raises(ValueError, match='2 countries .*Mali, Uganda'):
        V.value_disposition(FakeCountry(), both)
    assert len(V.value_disposition(FakeCountry(), both.xs('Mali', level='country'))) == 4


def test_a_withheld_neighbour_supports_nobody():
    rows = (sellers(20, price=1.0) + chat(3)
            + [row('h1', 'sold', 1.0, 'Tas', value=440.0, v='E'),
               row('h1', 'stored', 3.0, 'Tas', v='E')])
    assert value(valued(rows), 'h1', 'stored')['Value'] == 1320.0
    assert pd.isna(value(valued(rows, holdout=['s50']), 'h1', 'stored')['Value'])


def test_another_own_sale_still_prices_the_use():
    rows = sellers(12, price=100.0) + [
        row('h1', 'sold', 1.0, 'Tas', value=5000.0),
        dict(row('h1', 'sold', 2.0, 'Tas', value=300.0), v='B'),
        row('h1', 'stored', 3.0, 'Tas')]
    use = value(valued(rows), 'h1', 'stored')
    assert (use['ValuationSource'], use['Value']) == ('own_sale_unit', 450.0)


def test_an_implausible_sale_leaves_the_medians():
    """Three sellers at 1, 2 and 3 and one at 1,000: the median is 2, not 2.5."""
    rows = [row(f's{k}', 'sold', 1.0, 'Tas', value=p) for k, p in enumerate((1.0, 2.0, 3.0, 1000.0))]
    use = value(valued(rows + [row('h1', 'stored', 1.0, 'Tas')]), 'h1', 'stored')
    assert (use['ValuationSource'], use['Value']) == ('median_sale_unit_thin', 2.0)
    assert pd.isna(use['valuation_caution'])           # three sellers


def test_a_use_only_implausible_sales_could_price_is_blank():
    """The 17 millet uses of Uganda 2013-14: one sale in a unit nobody else sold in,
    200 times the price per kilogram of the crop in another state."""
    rows = (sellers(4, price=10.0, u='Kg', condition='Epis')
            + [row('s9', 'sold', 2.0, 'Sac (50 Kg)', value=200000.0),
               row('h1', 'stored', 3.0, 'Sac (50 Kg)')])
    out = valued(rows)
    use = value(out, 'h1', 'stored')
    assert pd.isna(use['Value']) and use['valuation_withheld'] == 'only_implausible_sale_prices'
    assert value(out, 's9', 'sold')['valuation_caution'] == HIGH
    assert counts(out)['sale_prices_compared'] == {'unit_same_state': 4, 'kg_any_state': 1}


def test_the_other_state_judges_a_price_and_never_supplies_one():
    rows = sellers(12, price=10.0, u='Kg', condition='Epis') + [row('h1', 'stored', 3.0, 'Kg')]
    use = value(valued(rows), 'h1', 'stored')
    assert pd.isna(use['Value']) and use['valuation_withheld'] == 'no_sale_in_state'


def test_too_few_other_sellers_leave_the_price_and_say_so():
    """Two others are not three; the seller's own second sale is no other seller."""
    rows = sellers(2, price=100.0) + [
        row('h1', 'sold', 1.0, 'Tas', value=5000.0),
        dict(row('h1', 'sold', 1.0, 'Tas', value=5000.0), v='B'),
        row('h1', 'stored', 3.0, 'Tas')]
    out = valued(rows)
    use = value(out, 'h1', 'stored')
    assert (use['ValuationSource'], use['Value']) == ('own_sale_unit', 15000.0)
    assert use['valuation_caution'] == OWN_UNSEEN
    got = counts(out)
    assert got['caution'][UNSEEN]['rows'] == 4 and got['caution'][OWN_UNSEEN]['rows'] == 1
    assert got['donors']['excluded_sale_price'] == 0


def test_one_vote_per_household():
    """Five sales of one household are one seller."""
    many = [dict(row('s0', 'sold', 1.0, 'Tas', value=1.0), v=f'C{k}') for k in range(5)]
    rows = many + sellers(1, price=1.0, start=1) + [row('h1', 'sold', 1.0, 'Tas', value=500.0),
                                                    row('h1', 'stored', 1.0, 'Tas')]
    assert value(valued(rows), 'h1', 'stored')['Value'] == 500.0


@pytest.mark.parametrize('n,caution', [(1, FEW), (2, FEW), (3, None)])
def test_a_price_from_fewer_than_three_sellers_is_kept_and_marked(n, caution):
    out = valued(sellers(n, price=100.0) + [row('h1', 'stored', 3.0, 'Tas')])
    use = value(out, 'h1', 'stored')
    assert (use['ValuationSource'], use['Value']) == ('median_sale_unit_thin', 300.0)
    assert (use['valuation_caution'] == caution) if caution else pd.isna(use['valuation_caution'])
    inputs = V.valuation_inputs(country='Mali')
    assert inputs.set_index('i').loc['h1', 'valuation_sellers'] == n
    assert counts(out)['caution'].get(FEW) == ({'rows': 1, 'value': 300.0} if caution else None)


def test_ten_sales_of_two_households_are_two_sellers():
    rows = [dict(row(f's{k % 2}', 'sold', 1.0, 'Tas', value=100.0, crop='Mais'), use='sold',
                 v='A', source_variable=str(k)) for k in range(10)]
    df = frame(rows + [row('h1', 'stored', 3.0, 'Tas')])
    out = V.value_disposition(FakeCountry(), df)
    use = value(out, 'h1', 'stored')
    assert (use['ValuationSource'], use['valuation_level']) == ('median_sale_unit', 'v')
    assert use['valuation_caution'] == FEW


def test_a_withheld_household_neither_votes_nor_is_judged():
    rows = sellers(3, price=100.0) + [row('h1', 'sold', 1.0, 'Tas', value=5000.0),
                                      row('h1', 'stored', 3.0, 'Tas')]
    out = valued(rows, holdout=['h1'])
    assert pd.isna(value(out, 'h1', 'sold')['valuation_caution'])
    assert value(out, 'h1', 'stored')['Value'] == 300.0      # predicted, not left blank
    donors = counts(out)['donors']
    assert donors['excluded_holdout'] == 1 and donors['excluded_sale_price'] == 0
    # A withheld seller is no vote: two others remain, so h1's price stands.
    out = valued(rows, holdout=['s0'])
    assert value(out, 'h1', 'stored')['ValuationSource'] == 'own_sale_unit'


def test_a_shipped_factor_moves_no_verdict():
    rows = (sellers(4, price=10.0, u='Kg') + [row('h1', 'sold', 1.0, 'Tas', value=5000.0),
                                              row('h1', 'stored', 3.0, 'Tas')])
    table = pd.DataFrame({'u': ['Tas'], 'KgFactor': [1.0]}).set_index('u')
    plain, passed = valued(rows), valued(rows, shipped_factors=table)
    for out in (plain, passed):
        assert value(out, 'h1', 'sold')['valuation_caution'] == UNSEEN
        assert value(out, 'h1', 'stored')['Value'] == 15000.0


def test_the_implied_weight_reads_no_implausible_sale():
    """A use whose only weight came from implausible sales has none."""
    kilos, use = sellers(6, price=2.0, u='Kg'), [row('h1', 'stored', 3.0, 'Tas')]
    out = valued(kilos + sellers(6, price=50.0, start=20) + use)
    assert value(out, 'h1', 'stored')['KgSource'] == 'price_implied'
    out = valued(kilos + sellers(4, price=50.0, start=20) + sellers(2, price=9000.0, start=60) + use)
    assert counts(out)['donors']['excluded_sale_price'] == 2
    assert value(out, 'h1', 'stored')['KgSource'] == 'none'      # four sales, not five


def test_the_implied_weight_is_from_the_sales_that_pass():
    """Eleven Tas at 40 and nine at 60, a median of 40; a kilogram at 2: 20 kg.  Two at
    9,000 would make the median 50, and would not make the spread too wide."""
    rows = (sellers(6, price=2.0, u='Kg') + sellers(11, price=40.0, start=20)
            + sellers(9, price=60.0, start=40) + sellers(2, price=9000.0, start=60)
            + [row('h1', 'stored', 3.0, 'Tas')])
    use = value(valued(rows), 'h1', 'stored')
    assert (use['KgSource'], use['Quantity_kg']) == ('price_implied', pytest.approx(60.0))


def test_a_sack_whose_kilograms_are_not_its_total_does_not_vote_per_kilogram():
    """Ten sacks of 100 kg recorded as 100 kg (the F4 signature): 1,000 a kilogram by
    the record, 100 in truth.  h1's 100 a kilogram is not held against them."""
    rows = [row(f's{k}', 'sold', 10.0, 'Sac (100 Kg)', value=100000.0, kg=100.0) for k in range(4)]
    rows += [row('h1', 'sold', 50.0, 'Kg', value=4000.0, kg=50.0),
             row('h1', 'stored', 3.0, 'Kg')]
    out = valued(rows)
    assert counts(out)['donors']['f4_signature'] == 4
    assert value(out, 'h1', 'sold')['valuation_caution'] == UNSEEN
    assert value(out, 'h1', 'stored')['Value'] == 240.0


def test_ethiopias_section_12_sales_are_compared_once():
    cp = pd.DataFrame([dict(t=E1, v='A', i=f's{k}', j='Avocado', production_obs='reported:s12:1:1',
                            Quantity_sold=1.0, Unit_sold='Kg', Value_sold=p, Derivation=S12)
                       for k, p in enumerate((5.0, 5.0, 5.0, 900.0))]).set_index(['t', 'v', 'i', 'j'])
    rows = [eth_row('s3', 'consumed', 2.0), eth_row('h1', 'consumed', 2.0)]
    with pytest.warns(V.SalePriceScreenWarning, match='^Ethiopia/.*: 1 sales'):
        out = V.value_disposition(EthiopiaLike(cp), frame(rows))
    got = out.reset_index().set_index('i')
    assert got.loc['s3', 'valuation_withheld'] == 'own_sale_price_implausible'
    assert got.loc['h1', 'Value'] == 10.0
    extra = out.attrs[V.ATTRS_KEY]['Ethiopia']['extra_sale_donors']['waves'][E1]
    assert extra['sales_priced'] == 4 and extra['per_unit'] == 3
    assert extra['excluded_sale_price'] == extra[HIGH] == 1 and extra['excluded_site_q'] == 0


def test_ethiopias_section_12_sales_kept_by_neighbours_are_counted_apart():
    """2013-14's chat sellers are section 12 sales: the count of the table's own is 0."""
    cp = pd.DataFrame([dict(t=E1, v=v, i=f'{v}{k}', j='Avocado', production_obs='reported:s12:1:1',
                            Quantity_sold=1.0, Unit_sold='Kg', Value_sold=p, Derivation=S12)
                       for v, n, p in (('A', 20, 1.0), ('E', 4, 440.0)) for k in range(n)]
                      ).set_index(['t', 'v', 'i', 'j'])
    out = V.value_disposition(EthiopiaLike(cp), frame([eth_row('E0', 'consumed', 2.0)]))
    assert out['Value'].tolist() == [880.0]
    record = out.attrs[V.ATTRS_KEY]['Ethiopia']
    extra = record['extra_sale_donors']['waves'][E1]
    assert extra['kept_by_neighbours'] == 4 and extra['excluded_sale_price'] == 0
    assert record['waves'][E1]['donors']['kept_by_neighbours'] == 0


def test_the_warning_uses_the_columns_names_and_is_silent_when_nothing_is_found():
    import warnings
    rows = sellers(12, price=100.0) + [row('h1', 'sold', 1.0, 'Tas', value=5000.0),
                                       row('h1', 'stored', 3.0, 'Tas'),
                                       row('h2', 'stored', 3.0, 'Tas', condition='Epis'),
                                       row('s90', 'sold', 1.0, 'Tas', value=90.0, condition='Epis')]
    with pytest.warns(V.SalePriceScreenWarning) as caught:
        out = valued(rows)
    said = str(caught[0].message)
    for label in (HIGH, LOW, 'own_sale_price_implausible', FEW, V.ATTRS_KEY):
        assert label in said
    json.dumps(out.attrs[V.ATTRS_KEY])
    with warnings.catch_warnings():
        warnings.simplefilter('error', V.SalePriceScreenWarning)
        valued(sellers(12, price=100.0) + [row('h1', 'stored', 3.0, 'Tas')])


def test_the_labels_are_documented():
    from lsms_library.paths import countries_root
    package = countries_root().parent
    info = (package / 'data_info.yml').read_text()
    for label in (*V.VALUATION_CAUTIONS, *V.WITHHELD_REASONS):
        assert f'`{label}`' in info, label
    guide = package.parent / 'docs' / 'guide' / 'feature.md'
    if guide.exists():
        text = guide.read_text()
        for label in (HIGH, LOW, FEW, OWN_UNSEEN, UNSEEN, 'own_sale_price_implausible',
                      'only_implausible_sale_prices'):
            assert f'`{label}`' in text, label
