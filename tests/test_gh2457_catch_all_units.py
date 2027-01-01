"""Issue 2457: a catch-all unit ("other, specify") takes no average.

Rule, decisions A and B (maintainer, 2026-12-24): in every country, a unit that
says only "other" gets no weight averaged over other households' reports and
none implied by prices.  It keeps every weight of its own: the survey's
kilograms, its reported factor, a metric label, a published table.

The two food median prices skip such a unit as well (maintainer, 2026-12-24).

Five parts: the one shared list, the food ladder, the food valuation, the crop
ladder (harvest and sale side), and two checks that find a NEW "other" label nobody has classified,
one on the unit tables in the repository and one on the served tables.
"""
from __future__ import annotations

import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import crop_valuation
from lsms_library import transformations as T
from lsms_library.paths import countries_root

ATTR = 'kg_factor_catch_all'

#: Labels that read like "other" and are not a catch-all: the size of a NAMED
#: unit, and three Nigeria codes named "other" in one wave and a sack or a
#: basin in another (never served).  A new label goes here or in
#: ``transformations.CATCH_ALL_UNITS``; there is no default.
NOT_CATCH_ALL = {
    'Nigeria': {'other specify (131)', 'other specify (151)', 'other specify (152)'},
    'Uganda': {'Bundle (Unspecified)', 'Cluster (Unspecified)', 'Heap (unspecified)',
               'Sack (unspecified)', 'Tot (Unspecified)'},
    'Malawi': {'Otherbucket', 'Pail (Unspecified)', 'Packet Unspecified'},
}
#: Reads like "other": the word in the survey languages, or a request to specify.
LOOKS = re.compile(r'\b(other\w*|autres?|outr[ao]s?)|specif|spécif|précis', re.I)
#: ... unless it is "another size" of the unit it follows: ``Tas (Autre taille)``.
OTHER_SIZE = re.compile(r'.+\((autre taille|outro tamanho)\)$', re.I)


def quiet(fn, *a, **k):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return fn(*a, **k)


def unclassified(country, labels):
    known = {x.casefold() for x in T.catch_all_units(country)}
    known |= {x.casefold() for x in NOT_CATCH_ALL.get(country, ())}
    return sorted({x for x in map(str.strip, labels) if LOOKS.search(x)
                   and not OTHER_SIZE.match(x) and x.casefold() not in known})


# ---------------------------------------------------------------------------
# the list
# ---------------------------------------------------------------------------

def test_there_is_one_list_and_it_holds_the_later_name_for_every_country():
    assert T.PRICE_IMPLIED_CATCH_ALL_UNITS is T.CATCH_ALL_UNITS
    for country in [*T.CATCH_ALL_UNITS, 'Tanzania', 'A country not listed']:
        assert 'Other (Specify)' in T.catch_all_units(country)
        assert crop_valuation._catch_all_units(country) == (T.catch_all_units(country), True)


def test_a_country_is_judged_by_its_own_list():
    def mask(labels, **country):
        df = pd.DataFrame({'u': labels})
        df.attrs = country
        return T._unit_catch_all_mask(df).tolist()
    labels = ['Autre', ' other (specify) ', 'Tas (Autre taille)', 'Otherbucket',
              'Unknown', None]
    assert mask(labels, country='Mali') == [True, True, False, False, False, False]
    assert mask(labels, country='Tanzania') == [False, True, False, False, False, False]
    # A frame that names no country is refused on any country's label.
    assert mask(labels) == [True, True, False, False, False, False]
    pooled = pd.DataFrame({'country': ['Mali', 'Uganda'], 'u': ['Autre', 'Autre']})
    assert T._unit_catch_all_mask(pooled).tolist() == [True, False]


def test_other_is_an_answer_and_not_a_missing_unit():
    df = pd.DataFrame({'u': ['Autre', 'Other (Specify)', 'Unknown']})
    assert T._unit_sentinel_mask(df).tolist() == [False, False, True]


# ---------------------------------------------------------------------------
# food
# ---------------------------------------------------------------------------

def food(unit, *, country=None, s='purchased', own_kg=False):
    """Ten households buy yam by the kg at 100, by *unit* at 300, by Heap at 500."""
    rows = []
    for t in ('2010', '2014'):
        for k in range(10):
            rows += [(t, f'h{k}', 'yam', 'kg', s, 2., 200., np.nan),
                     (t, f'h{k}', 'yam', unit, s, 1., 300., 4. if own_kg and k == 0 else np.nan),
                     (t, f'h{k}', 'yam', 'Heap', s, 1., 500., np.nan)]
    df = pd.DataFrame(rows, columns=['t', 'i', 'j', 'u', 's', 'Quantity', 'Expenditure',
                                     'Quantity_kg'])
    if not own_kg:
        df = df.drop(columns='Quantity_kg')
    df = df.set_index(['t', 'i', 'j', 'u', 's'])
    if country:
        df.attrs['country'] = country
    return df


@pytest.mark.parametrize('s', ['purchased', 'produced'])
@pytest.mark.parametrize('country,unit', [
    (c, u) for c in sorted(T.CATCH_ALL_UNITS) for u in T.catch_all_units(c)]
    + [('Tanzania', 'Other (Specify)'), (None, 'Autre')])
def test_food_gives_a_catch_all_no_average_and_moves_no_other_row(country, unit, s):
    df = food(unit, country=country, s=s)
    f = quiet(T.food_kg_factors, df)
    at = df.index.get_level_values('u') == unit
    assert (f.loc[at, 'KgFactorSource'] == 'none').all()
    assert f.loc[at, ['kg_per_unit', 'kg_item_unit', 'kg_unit', 'kg_item_unit_nonpurchase',
                      'kg_unit_nonpurchase']].isna().all(axis=None)
    assert f.attrs[ATTR] == {
        'rows_matched': 20, 'rows_refused': 20,
        'by_wave': {t: {unit: {'rows_matched': 10, 'rows_refused': 10}}
                    for t in ('2010', '2014')}}
    fallback = f.attrs['kg_factor_evidence']['fallback']['none_by_reason']
    assert fallback['catch_all_unit'] == 20 == sum(fallback.values())
    # The same frame under a named unit: that unit IS averaged (3 kg), and every
    # other row of the two frames is served alike.
    named = quiet(T.food_kg_factors, food('Basket', country=country, s=s))
    assert named.loc[at, 'kg_per_unit'].to_numpy() == pytest.approx(3.0)
    pd.testing.assert_frame_equal(named[~at], f[~at])
    assert named.attrs[ATTR] == {'rows_matched': 0, 'rows_refused': 0, 'by_wave': {}}


def test_food_keeps_the_rows_own_kilograms():
    df = food('other specify', country='Nigeria', own_kg=True)
    f = quiet(T.food_kg_factors, df)
    at = df.index.get_level_values('u') == 'other specify'
    own = f[at & df['Quantity_kg'].notna().to_numpy()]
    assert (own['KgFactorSource'] == 'survey_kg').all() and (own['kg_per_unit'] == 4).all()
    assert f.attrs[ATTR]['rows_matched'] == 20 and f.attrs[ATTR]['rows_refused'] == 18


def test_the_derived_food_tables_carry_the_rows_and_the_count():
    df = food('Other', country='GhanaSPS')
    q = quiet(T.food_quantities_from_acquired, df)
    other = q.xs('Other', level='u')
    assert len(other) == 20 and (other['Quantity'] == 1).all()      # native, not lost
    assert q.attrs[ATTR]['rows_refused'] == 20
    for units in ('kgvalue', 'kgprice'):
        p = quiet(T.food_prices_from_acquired, df.assign(Price=df['Expenditure']), units)
        assert 'Other' not in p.index.get_level_values('u')
        assert p.attrs[ATTR]['rows_refused'] == 20
    # A price per the unit itself needs no weight.
    v = quiet(T.food_prices_from_acquired, df, 'unitvalue')
    assert len(v.xs('Other', level='u')) == 20


def test_a_waves_request_counts_the_waves_it_serves():
    f = quiet(T.food_kg_factors, food('Other', country='GhanaSPS'), serve_waves=['2014'])
    assert f.attrs[ATTR]['rows_matched'] == 10
    assert list(f.attrs[ATTR]['by_wave']) == ['2014']


# ---------------------------------------------------------------------------
# food valuation: no median price crosses households on "other"
# ---------------------------------------------------------------------------

GAP = 'purchase_gap_median'


def bills(unit):
    """Ten households buy yam at 300 per *unit* and at 500 per Heap; three more
    grew it, were left without an amount, or did both, in each unit."""
    rows = []
    for u, price in ((unit, 300.), ('Heap', 500.)):
        rows += [('2010', 'v1', f'h{k}', 'yam', u, 'purchased', 1., price) for k in range(10)]
        rows += [('2010', 'v1', 'grew', 'yam', u, 'produced', 2., np.nan),
                 ('2010', 'v1', 'blank', 'yam', u, 'purchased', 2., np.nan),
                 ('2010', 'v1', 'both', 'yam', u, 'purchased', 1., 70.),
                 ('2010', 'v1', 'both', 'yam', u, 'produced', 2., np.nan)]
    df = pd.DataFrame(rows, columns=['t', 'v', 'i', 'j', 'u', 's', 'Quantity', 'Expenditure'])
    df = df.set_index(['t', 'v', 'i', 'j', 'u', 's'])
    df.attrs['country'] = 'Mali'
    return df


def amount(out, i, u, s):
    return out.loc[('2010', 'v1', i, 'yam', u, s)]


@pytest.mark.parametrize('unit', ['Autre', 'Other (Specify)'])
def test_no_median_price_is_taken_from_or_given_to_other(unit):
    out = quiet(T.food_acquired_valued, bills(unit), ('median_price', GAP))
    for i, s in (('grew', 'produced'), ('both', 'produced'), ('blank', 'purchased')):
        row = amount(out, i, unit, s)
        assert row['ValuationSource'] == 'none' and np.isnan(row['Expenditure'])
        assert amount(out, i, 'Heap', s)['Expenditure'] == 1000.
    assert amount(out, 'blank', unit, 'purchased')['valuation_withheld'] == 'unit_catch_all'
    assert out['valuation_withheld'].notna().sum() == 1
    counts = out.attrs['valuation_sources']
    assert counts['candidates_unit_catch_all'] == 2
    assert counts['purchases_unit_catch_all'] == 11
    assert counts['purchase_gaps_unit_catch_all'] == 1
    assert counts['candidates_without_unit'] == counts['purchase_gaps_without_unit'] == 0
    assert out.attrs['valuation_purchase_gaps']['donors'] == 11
    assert out.attrs['valuation_prior_donors']['donor_rows'] == 11
    assert sum(counts[x] for x in T.ALL_VALUATION_SOURCES) == len(out)


def test_own_price_still_values_a_household_from_its_own_purchase():
    df = bills('Autre')
    own = quiet(T.food_acquired_valued, df, 'own_price')
    assert amount(own, 'both', 'Autre', 'produced')['Expenditure'] == 140.
    assert not any('unit_catch_all' in k for k in own.attrs['valuation_sources'])
    assert own.attrs['valuation_prior_donors']['donor_rows'] == 22
    both = quiet(T.food_acquired_valued, df, ('own_price', 'median_price'))
    assert amount(both, 'both', 'Autre', 'produced')['ValuationSource'] == 'own_price'
    assert amount(both, 'grew', 'Autre', 'produced')['ValuationSource'] == 'none'


def test_another_unit_is_priced_as_before():
    """Renaming "other" to a real unit moves its own rows only."""
    a = quiet(T.food_acquired_valued, bills('Autre'), ('median_price', GAP))
    b = quiet(T.food_acquired_valued, bills('Sac'), ('median_price', GAP))
    heap = a.index.get_level_values('u') == 'Heap'
    pd.testing.assert_frame_equal(a[heap], b[heap])
    assert (b['ValuationSource'] != 'none').all()


def test_pooled_food_uses_the_actual_country_of_each_row():
    """Autre is a catch-all in Mali. Its spelling alone has no such effect elsewhere."""
    def pool(frame):
        return pd.concat({'Mali': frame, 'Tanzania': frame}, names=['country'])

    weights = quiet(T.food_kg_factors, pool(food('Autre')))
    assert weights.attrs[ATTR]['Mali']['rows_refused'] == 20
    assert weights.attrs[ATTR]['Tanzania']['rows_matched'] == 0
    for country, source in [('Mali', 'none'), ('Tanzania', 'item_unit')]:
        other = weights.loc[country].xs('Autre', level='u')
        assert other['KgFactorSource'].eq(source).all()

    quoted = quiet(T.food_acquired_valued, pool(bills('Autre')), ('median_price', GAP))
    for country, count in [('Mali', 1), ('Tanzania', 0)]:
        assert quoted.attrs['valuation_sources'][country]['purchase_gaps_unit_catch_all'] == count
        gap = amount(quoted.loc[country], 'blank', 'Autre', 'purchased')
        assert gap['ValuationSource'] == ('none' if count else GAP)


def test_the_skipped_gaps_are_counted_per_round():
    from lsms_library._food_expenditure_coverage import _purchase_counts
    df = bills('Autre')
    block = _purchase_counts(df, quiet(T.food_acquired_valued, df, GAP))['2010']['after_valuation']
    assert block['withheld_unit_catch_all'] == 1 and block['remaining_gaps'] == 1


def test_a_skipped_gap_with_an_impossible_quantity_is_counted_once():
    """Thirty bills set Site Q's scale; the gap of 5,000 is "other" first."""
    df = pd.concat([bills('Autre')] + [
        pd.DataFrame({'Quantity': [q], 'Expenditure': [x]}, index=pd.MultiIndex.from_tuples(
            [('2010', 'v1', i, 'yam', 'Autre', 'purchased')], names=bills('Autre').index.names))
        for i, q, x in [(f'more{k}', 1., 300.) for k in range(30)] + [('big', 5000., np.nan)]])
    df.attrs['country'] = 'Mali'
    out = quiet(T.food_acquired_valued, df, GAP)
    assert amount(out, 'big', 'Autre', 'purchased')['valuation_withheld'] == 'unit_catch_all'
    counts = out.attrs['valuation_sources']
    assert counts['purchase_gaps_unit_catch_all'] == 2
    assert counts['purchase_gaps_quantity_implausibly_high'] == 0


@pytest.mark.parametrize('rungs', [
    ('own_price', 'median_price', GAP),
    (GAP, 'median_price', 'own_price'),
])
def test_catch_all_keeps_the_quantity_and_prior_screens_on_own_price(rungs):
    """A household can supply its own price only from a usable purchase."""
    unit = 'Autre'
    prior = 'Niger::food_acquired::flagged-purchase-local-median'
    extra = [(f'hh{k}', 'purchased', 1., 300., None) for k in range(30)]
    extra += [
        ('extreme', 'purchased', 5000., 90., None),
        ('extreme', 'produced', 2., np.nan, None),
        ('prior', 'purchased', 1., 90., prior),
        ('prior', 'produced', 2., np.nan, None),
        ('hh0', 'produced', 5000., np.nan, None),
        ('gap', 'purchased', 5000., np.nan, None),
        ('kept', 'produced', 5000., 42., None),
    ]
    df = bills(unit)
    extra = pd.DataFrame([('2010', 'v1', i, 'yam', unit, s, q, e, d)
                          for i, s, q, e, d in extra],
                         columns=[*df.index.names, 'Quantity', 'Expenditure', 'Derivation'])
    df = pd.concat([df, extra.set_index(list(df.index.names))])
    df.attrs['country'] = 'Niger'
    # Site Q must use the requested column even when Quantity also exists.
    supplied = df.rename(columns={'Quantity': 'Servings'}).assign(Quantity=1.)
    out = quiet(T.food_acquired_valued, supplied, rungs, quantity_col='Servings')
    high = T.PURCHASE_GAP_WITHHELD['high']
    assert amount(out, 'both', unit, 'produced')['Expenditure'] == 140.
    assert amount(out, 'kept', unit, 'produced')['Expenditure'] == 42.
    for i in ('prior', 'extreme', 'hh0'):
        assert amount(out, i, unit, 'produced')['ValuationSource'] == 'none'
    assert amount(out, 'hh0', unit, 'produced')['valuation_withheld'] == high
    assert amount(out, 'gap', unit, 'purchased')['valuation_withheld'] == 'unit_catch_all'
    candidates = out.attrs['valuation_withheld_candidates'][high]
    assert candidates['rungs'] == {'own_price': 1, 'median_price': 0}
    assert candidates['amount'] == 5000. * 300.
    donors = out.attrs['valuation_prior_donors']
    assert donors['donor_rows'] == 52
    assert donors['withheld_rows'] == 2
    assert donors['withheld_by_key'] == {prior: 1}
    assert donors['donors_excluded_implausible_quantity'] == 1
    assert out.attrs['valuation_purchase_gaps']['donors'] == 11
    assert out.attrs['valuation_sources']['purchase_gaps_' + high] == 0


def test_the_support_report_names_the_reason():
    from lsms_library.food_audit import valuation_support
    rows = quiet(valuation_support, bills('Autre')).rows
    assert amount(rows, 'grew', 'Autre', 'produced')['valuation_status'] == 'unit_catch_all'
    assert amount(rows, 'grew', 'Heap', 'produced')['ValuationSource'] == 'median_price'


# ---------------------------------------------------------------------------
# crops: harvest and sale
# ---------------------------------------------------------------------------

def crops(unit, *, country='Mali', factor=20.0, gap=np.nan):
    """Eight reports of *factor* kg on *unit* and on Heap, and two rows with none.

    *gap* is what those two rows report: missing, or a weight the screen refuses.
    """
    rows = [('2017-18', f'h{k}', 'p', 'Mil', u, 2.0, factor if k < 8 else gap)
            for u in (unit, 'Heap') for k in range(10)]
    df = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'crop', 'u', 'Quantity', 'KgFactor'])
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u'])
    df.attrs['country'] = country
    return df


@pytest.mark.parametrize('gap,refused', [(np.nan, 0), (1000.0, 2)])
def test_the_harvest_median_neither_takes_from_nor_serves_a_catch_all(gap, refused):
    """*gap* 1000 is Mali 2017-18 and Burkina Faso 2014 ``Autre``: a weight above
    the 250 kg limit stays refused, and since issue 2457 the row has no weight."""
    df = crops('Autre', gap=gap)
    f = quiet(T.harvest_kg_factors, df)
    at = df.index.get_level_values('u') == 'Autre'
    assert f.loc[at, 'KgFactorSource'].tolist() == ['reported'] * 8 + ['none'] * 2
    assert f.loc[~at, 'KgFactorSource'].tolist() == ['reported'] * 8 + ['survey_median'] * 2
    assert f.loc[at, 'kg_survey_median'].isna().all()
    assert f['kg_reported_refused'].notna()[at].sum() == refused
    record = {'rows_matched': 10, 'rows_refused': 2,
              'by_wave': {'2017-18': {'Autre': {'rows_matched': 10, 'rows_refused': 2}}}}
    assert f.attrs[ATTR] == record
    h = quiet(T.harvest_kg, df)
    assert h['Harvest_kg'].sum() == 8 * 2 * 20 + 10 * 2 * 20
    assert h.attrs[ATTR] == record
    assert ATTR in T._KG_DISCLOSURE_ATTRS                            # yield_kg


def test_a_published_weight_for_other_still_serves():
    df = crops('Autre')
    table = pd.DataFrame({'KgFactor': [33.0]}, index=pd.Index(['Autre'], name='u'))
    f = quiet(T.harvest_kg_factors, df, shipped_factors=table)
    at = df.index.get_level_values('u') == 'Autre'
    assert f.loc[at, 'KgFactorSource'].tolist() == ['reported'] * 8 + ['shipped'] * 2
    assert f.attrs[ATTR]['rows_refused'] == 0
    f = quiet(T.harvest_kg_factors, df, unit_kg={'autre': 7.0})
    assert f.loc[at, 'kg_per_unit'].tolist() == [20.0] * 8 + [7.0] * 2


def test_a_pooled_frame_counts_each_country():
    df = pd.concat({'Mali': crops('Autre'), 'Uganda': crops('Others specify')},
                   names=['country'])
    f = quiet(T.harvest_kg_factors, df)
    assert f.attrs[ATTR]['by_wave'] == {
        'Mali': {'2017-18': {'Autre': {'rows_matched': 10, 'rows_refused': 2}}},
        'Uganda': {'2017-18': {'Others specify': {'rows_matched': 10, 'rows_refused': 2}}}}


@pytest.mark.parametrize('kind', ['Seed', 'Urea'])
def test_input_weights_keep_declarations_and_report_missing_contributions(kind):
    """A usable price on a named input unit is no reason to infer one for Autre."""
    rows = [('2018', f'h{k}', 'p', kind, 'Mil', unit, qty, expenditure)
            for k in range(10) for unit, qty, expenditure in
            [('Kg', 2., 200.), ('Autre', 1., 300.)]]
    df = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'input', 'crop', 'u',
                                     'Quantity', 'Expenditure'])
    df = df.set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])
    df.attrs['country'] = 'Mali'
    if kind == 'Seed':
        fn, key, share, measure = T.seed_kg, 'seed_partial_plots', 1., 'Seed_kg'
    else:
        fn, key, share, measure = T.nitrogen_kg, 'nitrogen_partial_plots', .46, 'Nitrogen_kg'
    result = quiet(fn, df)
    assert result[measure].sum() == pytest.approx(20 * share)
    assert result.attrs[key]['plots_partial'] == 10
    known = quiet(fn, df, unit_kg={'autre': 5.0})
    assert known[measure].sum() == pytest.approx(70 * share)
    assert known.attrs[key]['plots_partial'] == 0
    named = quiet(fn, df.rename(index={'Autre': 'Basket'}, level='u'))
    assert named[measure].sum() == pytest.approx(50 * share)


@pytest.mark.parametrize('country,unit,want', [
    ('Mali', 'Autre', 'none'), ('Mali', 'Other (Specify)', 'none'),
    ('Mali', 'Basket', 'sold_unit'),
    ('Senegal', 'Autre (à préciser)', 'none'),
    ('Senegal', 'Sac (25 Kg)', 'sold_unit'),
])
def test_a_sale_in_a_catch_all_takes_no_inferred_weight(country, unit, want):
    """No served crop table carries the ``Expenditure`` this inference reads, so
    no sale has had an averaged weight; the guard keeps it so."""
    rows = [('2018', f'h{k}', 'Mil', u, q, e) for k in range(10)
            for u, q, e in (('Kg', 2., 200.), (unit, 1., 300.))]
    df = pd.DataFrame(rows, columns=['t', 'i', 'crop', 'u', 'Quantity', 'Expenditure'])
    df = df.assign(Unit_sold=df['u'], Quantity_sold=df['Quantity']).set_index(['t', 'i', 'crop'])
    df.attrs['country'] = country
    f = quiet(T.sold_kg_factors, df)
    at = (df['Unit_sold'] == unit).to_numpy()
    assert set(f.loc[at, 'KgFactorSoldSource']) == {want}
    assert set(f.loc[~at, 'KgFactorSoldSource']) == {'sold_unit'}
    # The household's own weight for its sale is kept.
    f = quiet(T.sold_kg_factors, df.assign(KgFactor_sold=12.0))
    assert set(f.loc[at, 'KgFactorSoldSource']) == {'supplied'}


@pytest.mark.parametrize('unit', ['Autre', 'Other (Specify)'])
def test_prices_give_a_catch_all_no_weight_under_either_name(unit):
    """The rename to ``Other (Specify)`` must not reopen this gap."""
    def sale(i, u, price):
        return ('2018', i, 'p', 'Mil', u, 1.0, 1.0, price, u)
    rows = [sale(f'k{k}', 'Kg', 200.0) for k in range(10)]
    rows += [sale(f'o{k}', unit, 500.0) for k in range(10)]
    rows += [sale(f'b{k}', 'Basket', 500.0) for k in range(10)]
    df = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'crop', 'u', 'Quantity',
                                     'Quantity_sold', 'Value_sold', 'Unit_sold'])
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u'])
    df.attrs['country'] = 'Niger'
    f = quiet(T.harvest_kg_factors, df, price_implied=True)
    u = df.index.get_level_values('u')
    assert set(f.loc[u == unit, 'KgFactorSource']) == {'none'}
    assert set(f.loc[u == unit, 'kg_price_refused_reason']) == {'catch_all'}
    assert set(f.loc[u == 'Basket', 'KgFactorSource']) == {'price_implied'}


# ---------------------------------------------------------------------------
# a label nobody has classified
# ---------------------------------------------------------------------------

#: The tables that name quantity units (not areas, wages or items).
UNIT_TABLES = re.compile(r'^(u|units?|harvest_units|harmonize_(\w+_)?unit(_\w+)?)$')
NOT_QUANTITY = {'harmonize_area_unit'}


def _unit_labels():
    from lsms_library.local_tools import all_dfs_from_orgfile
    root = countries_root()
    files = sorted({*root.glob('*/**/categorical_mapping.org'),
                    *root.glob('*/**/categorical_mapping/*.org')})
    out = {}
    for path in files:
        for name, table in quiet(all_dfs_from_orgfile, path).items():
            if (UNIT_TABLES.match(str(name)) and name not in NOT_QUANTITY
                    and 'Preferred Label' in table):
                out.setdefault(path.relative_to(root).parts[0], set()).update(
                    table['Preferred Label'].dropna().astype(str))
    return out


def test_every_unit_table_label_that_reads_like_other_is_classified():
    labels = _unit_labels()
    assert {'Mali', 'Niger', 'Uganda', 'Malawi', 'Nigeria'} <= set(labels)
    new = {c: got for c, x in labels.items() if (got := unclassified(c, x))}
    assert not new, (f"unit labels that read like 'other': {new}.  Add each to "
                     "transformations.CATCH_ALL_UNITS, or to NOT_CATCH_ALL here if it "
                     "is a size of a named unit.")


def test_the_new_label_check_finds_a_planted_label():
    assert unclassified('Mali', ['Autre', 'Sac', 'Tas (Autre taille)']) == []
    assert unclassified('Mali', ['Autre unité', 'Other']) == ['Autre unité', 'Other']
    assert unclassified('Guinea-Bissau', ['Outra', 'Outro', 'Monte (outro tamanho)']) == ['Outro']


OWN = {'survey_kg', 'metric', 'reported', 'shipped', 'none'}
#: Every served table with a catch-all unit: the rows an average weighed before
#: the rule and none weighs now.
REFUSED = {('Burkina_Faso', 'food_acquired'): 1839, ('Burkina_Faso', 'crop_production'): 659,
           ('Ethiopia', 'food_acquired'): 2600, ('GhanaLSS', 'food_acquired'): 20161,
           ('GhanaSPS', 'food_acquired'): 5049, ('Mali', 'food_acquired'): 11117,
           ('Mali', 'crop_production'): 534, ('Niger', 'food_acquired'): 3196,
           ('Nigeria', 'food_acquired'): 14762, ('Uganda', 'food_acquired'): 688,
           ('Uganda', 'crop_production'): 741,
           **{(c, 'crop_production'): 0 for c in (
               'Benin', 'CotedIvoire', 'Ethiopia', 'GhanaSPS', 'Guinea-Bissau', 'Malawi',
               'Niger', 'Nigeria', 'Senegal', 'Togo')}}


# nightly: six of the eight food_acquired cells of the served sweep, each a
# whole-country read and a run of the kilogram ladder (about 300 s together).
# Per pull request the sweep still runs on Mali and Uganda food_acquired and on
# every crop_production cell, and the rule itself has the synthetic tests above.
# The pinned counts of these six are checked nightly only.
SWEPT_NIGHTLY = {(country, 'food_acquired') for country in (
    'Burkina_Faso', 'Ethiopia', 'GhanaLSS', 'GhanaSPS', 'Niger', 'Nigeria')}
assert SWEPT_NIGHTLY < set(REFUSED)


@pytest.mark.requires_s3
# nightly: the SWEPT_NIGHTLY cells; Mali, Uganda and every crop_production cell stay.
@pytest.mark.parametrize('country,table', [
    pytest.param(*cell, marks=pytest.mark.nightly) if cell in SWEPT_NIGHTLY else cell
    for cell in sorted(REFUSED)])
def test_the_served_table_averages_no_catch_all(country, table):
    """On the delivered table: no average, the pinned count, and no new label."""
    import lsms_library as ll
    c = ll.Country(country)
    df = quiet(getattr(c, table))
    if table == 'food_acquired':
        f = quiet(T.food_kg_factors, df, unit_kg=c._unit_kg_factors(),
                  no_kg=c._no_kg_factor_cells())
    else:
        f = quiet(T.harvest_kg_factors, df, unit_kg=c._unit_kg_factors())
    units = pd.Series(T._level_or_column(df, 'u')).dropna().astype(str)
    at = T._unit_catch_all_mask(df)
    assert at.any() and set(f.loc[at, 'KgFactorSource']) <= OWN
    assert f.attrs[ATTR]['rows_refused'] == REFUSED[country, table]
    if (country, table) == ('Mali', 'food_acquired'):
        # GH #2466 had already withheld estimated weights on 2014–15 tea.
        tea = at & (df.index.get_level_values('j') == 'Thé')
        assert tea.sum() == 59
        assert f.attrs[ATTR]['rows_matched'] == int(at.sum()) == 11_176
        assert df.index.get_level_values('t')[tea].unique().tolist() == ['2014-15']
        assert f.loc[at, 'KgFactorSource'].eq('none').all()
    assert not unclassified(country, set(units))
    if 'Unit_sold' in df:
        assert not unclassified(country, set(df['Unit_sold'].dropna().astype(str)))
        if (country, table) == ('Senegal', 'crop_production'):
            generic = df.Unit_sold.eq('Autre (à préciser)').fillna(False)
            # #2747 excludes three records with both sale amount and value coded.
            assert generic.groupby(level='t').sum().to_dict() == {
                '2018-19': 414, '2021-22': 105,
            }
            sold = quiet(T.sold_kg_factors, df)
            assert sold.loc[generic, 'KgFactorSoldSource'].eq('none').all()


@pytest.mark.requires_s3
def test_mali_autre_alone_explains_the_change_to_the_2014_15_bill():
    """Reproduce the previous median by treating Autre as a named unit."""
    import lsms_library as ll
    mali = ll.Country('Mali')
    waves = ['2014-15']
    food = mali.food_acquired(waves=waves)
    geo = mali._valuation_geo(waves, rungs=('median_price',))
    labels = food.index.get_level_values('u')
    assert 'test lot' not in labels
    control = food.rename(index={'Autre': 'test lot'}, level='u')
    before = T.food_acquired_valued(control, 'median_price', geo=geo)
    now = T.food_acquired_valued(food, 'median_price', geo=geo)
    before.index = food.index
    other = np.asarray(labels == 'Autre') & before.ValuationSource.eq('median_price').to_numpy()
    assert other.sum() == 2_084
    assert now.Expenditure[other].isna().all()
    assert now.ValuationSource[other].eq('none').all()
    assert before[~other].equals(now[~other])

    def bills_at_served_grain(rows):
        return (rows.Expenditure.replace(0, np.nan).dropna()
                .groupby(level=['t', 'i', 'j', 's'], observed=True).sum().sort_index())

    previous = bills_at_served_grain(before)
    expected = bills_at_served_grain(before[~other])
    assert len(previous) == 108_505
    assert previous.sum() == pytest.approx(223_528_523.96558446, abs=.01)
    assert len(previous.index.difference(expected.index)) == 1_747
    assert (previous.reindex(expected.index) > expected).sum() == 337
    assert expected.equals(bills_at_served_grain(now))
