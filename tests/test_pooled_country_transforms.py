"""Every public transform, called on a frame that holds two countries.

Ids, round labels, units and prices are local to a country, so a transform given
a ``Feature()`` frame must serve each country what that country alone gives, or
refuse.  Every public function of ``MODULES`` is listed in ``KEEPS``, ``REFUSES``
or ``OTHER``, and every module in ``MODULES`` or ``ELSEWHERE``; a new one
fails here, with a message that says what to add.

The two synthetic countries share wave, households, clusters, plots, items and
units, and differ in prices and in what a container weighs.
Ledger: ``.coder/ledger/pooled-country-transforms.md``.
"""
import ast
import importlib
import inspect
import textwrap
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library._pooled import UnmatchedCountryWarning
from lsms_library import (cluster_agreement, crop_disposition, crop_valuation, demands,
                          farm_participation, food_audit, local_tools,
                          quantity_audit, transformations as T, visualizations)
from tests.test_gh2015_crop_valuation import FakeCountry

MODULES = ('transformations', 'crop_valuation', 'crop_disposition',
           'farm_participation', 'food_audit', 'demands', 'visualizations',
           'conversion', 'quantity_audit', 'ethiopia_gross_output',
           'cluster_agreement')

#: Every other module, so that a new one has to be placed too.  Their functions are
#: NOT classified one by one: a new public transform belongs in a module above.
ELSEWHERE = {
    'build one country\'s tables': '''build_transforms calendars consumption coping
        crop_disposition_uses datetime_parse ehcvm ehcvm_employee_pay ehcvm_plantings
        household_rainfall labor_days local_tools
        missing_codes nigeria_harvest planned_crop_sales s16b_corrections
        shock_events recall_table coordinates ehcvm_transfers crop_sale_response''',
    'given the country by name, called by Country on its own frame': '''comparable_sets
        crop_expenditures currency derivations diagnostics null_index_audit null_read_audit population recall
        sampling unknown_age_audit absent_columns''',
    'take a pooled frame, tested in test_gh2210_metrology_sales and test_food_iu_api':
        'metrology',
    'build one country\'s farm participation table from EHCVM sections':
        'ehcvm_participation',
    'take a Tanzania Country and a table name to look up map links':
        'geography',
    'no transform of a served table': '''capability catalog catalog_relations cli
        config country coverage_matrix data_access dvc_permissions errors feature notes paths
        provenance source_access util yaml_utils''',
}
ADD_A_FUNCTION = '''
{names} (in lsms_library) are not listed in tests/test_pooled_country_transforms.py.
A Feature() frame holds several countries, whose household ids, waves, units and prices
mean different things.  Give each function one entry there:
  KEEPS    it returns, for each country, what that country alone gives.  Add
           'name': [(maker, call)], where maker(k) builds one country's frame (reuse food,
           crop, roster, labor, ... above).  _pooled.per_country does the splitting.
  REFUSES  it raises on several countries: 'name': (maker, call).  See _pooled.refuse_pooled.
  OTHER    it never receives a frame of several countries, or another test covers that:
           'name': 'the reason' or 'tests/file.py::test_name'.
'''
GONE = '''
{names}: listed in tests/test_pooled_country_transforms.py, but not a public function of
MODULES any more.  If it was removed, delete its entry; if it was renamed, give the entry
the new name.
'''
ADD_A_MODULE = '''
lsms_library modules {names} are not listed in tests/test_pooled_country_transforms.py.
If a user can hand a served table to one of the module's functions, add the module to
MODULES; its public functions then each need an entry too.  Otherwise add its name to the
line of ELSEWHERE that says why not (for example "build one country's tables").
'''
WAVE = '2010-11'

pytestmark = pytest.mark.filterwarnings('ignore')


# --- two countries' tables -------------------------------------------------
# *k* is 1 in country A and 7 in country B: its price level.

def _frame(rows, index):
    return pd.DataFrame(rows).set_index(index)


def food(k):
    rows = []
    for h in range(12):
        key = dict(t=WAVE, v=f'v{h % 2}', i=f'h{h}')
        for j, price in (('Rice', 1.), ('Beans', 2.)):
            for u, kg in (('Kg', 1.), ('Tas', 2.5 if k == 1 else 7.5), ('Bol', .4 * k)):
                q = 1. + h % 3
                rows.append(dict(key, j=j, u=u, s='purchased', Quantity=q,
                                 Expenditure=q * kg * price * k * (1 + .01 * h),
                                 Price=kg * price * k))
                rows.append(dict(key, j=j, u=u, s='produced', Quantity=q,
                                 Expenditure=np.nan, Price=np.nan))
        # One amount is missing in A and three in B, so their counts differ.
        rows.append(dict(key, j='Rice', u='Tin', s='purchased', Quantity=2.,
                         Expenditure=np.nan if h < (1 if k == 1 else 3) else 5. * k,
                         Price=np.nan))
    return _frame(rows, ['t', 'v', 'i', 'j', 'u', 's'])


def food_days(k):
    df = food(k).assign(Days=float(min(k, 5)))
    return df if k == 1 else df.xs('Rice', level='j', drop_level=False)


def demand(k):
    df = food(k).groupby(level=['t', 'i', 'j', 's'])[['Expenditure']].sum()
    return df.assign(m='x').set_index('m', append=True)


def crop(k):
    """Sales in sacks and kilograms; B's sack is heavier, and only ``Price`` tells."""
    rows = [dict(t=WAVE, v=f'v{h % 2}', i=f'h{h}', plot_id=p, j='Maize', u=u,
                 Quantity=1. + h % 3, Expenditure=(1. + h % 3) * kg * k,
                 Quantity_sold=1. + h % 3, Unit_sold=u, Value_sold=(1. + h % 3) * kg * k)
            for h in range(12) for p in ('p1', 'p2')
            for u, kg in (('Kg', 1.), ('Tas', 2. * k))]
    return _frame(rows, ['t', 'v', 'i', 'plot_id', 'j', 'u'])


def crop_factor(k):
    df = crop(k)
    given = np.where(df.index.get_level_values('u') == 'Tas', 2. * k, 1.)
    return df.assign(KgFactor=np.where(np.arange(len(df)) % 5 == 0, np.nan, given),
                     Quantity_kg=np.nan)


def crop_survey(k):
    return crop(k).assign(Quantity_kg=lambda d: d.Quantity * 3)


def uses(k):
    return _frame([dict(t=WAVE, v=f'v{h % 2}', i=f'h{h}', crop='Maize', use=use, Quantity=2.,
                        u='Tas', condition='Grain', Quantity_kg=np.nan, Response='reported',
                        Value=2. * k if use == 'sold' else np.nan, source_variable='q')
                   for h in range(12) for use in ('sold', 'stored')],
                  ['t', 'v', 'i', 'crop', 'use'])


def inputs(k):
    return _frame([dict(t=WAVE, i=f'h{h}', plot_id=p, input=x, j='Maize', u=u,
                        Quantity=1. + h % 3, Expenditure=(1. + h % 3) * kg * k)
                   for h in range(12) for p in ('p1', 'p2') for x in ('Urea', 'Seed')
                   for u, kg in (('Kg', 1.), ('Tas', 2. * k))],
                  ['t', 'i', 'plot_id', 'input', 'j', 'u'])


def plots(k):
    return _frame([dict(t=WAVE, i=f'h{h}', plot_id=p, Area=k * (h + 1.))
                   for h in range(12)
                   for p in (('p1', 'p2') if k == 1 else ('p1', 'p2', 'p3'))],
                  ['t', 'i', 'plot_id'])


def plots_given_up(k):
    """B reports plots it no longer holds (all of h1's); A does not ask."""
    df = plots(k)
    if k == 1:
        return df
    i, p = df.index.get_level_values('i'), df.index.get_level_values('plot_id')
    return df.assign(StillHeld=pd.array(~((i == 'h1') | (p == 'p3')), dtype='boolean'))


def labor(k):
    return _frame([dict(t=WAVE, i=f'h{h}', plot_id='p1', source=s, PersonDays=k * (h + 1.))
                   for h in range(3) for s in ('family', 'hired')],
                  ['t', 'i', 'plot_id', 'source'])


def livestock(k):
    return _frame([dict(t=WAVE, i=f'h{h}', animal=a, HeadCount=k * (h + 1.), HeadSold=k,
                        ValuePerAnimal=100. * k) for h in range(3) for a in ('Cattle', 'Goat')],
                  ['t', 'i', 'animal'])


def roster(k):
    """B's wave never asked about residence: every member of B counts."""
    df = pd.DataFrame([dict(t=WAVE, v='v0', i=f'h{h}', pid=str(p), Sex='FM'[p % 2],
                            Age=5 + 12 * p) for h in range(4) for p in range(4)])
    df['MonthsSpent'] = [0. if p == '3' else 12. for p in df.pid] if k == 1 else np.nan
    return df.set_index(['t', 'v', 'i', 'pid'])


def coping(k):
    return _frame([dict(t=WAVE, i=f'h{h}', Strategy=s, Days=float((h + int(k)) % 8))
                   for h in range(3) for s in T._RCSI_WFP_WEIGHTS], ['t', 'i', 'Strategy'])


def assets(k):
    """B records what an asset is worth and not how many there are."""
    own = [dict(t=WAVE, i=f'h{h}', j=j,
                own=float((h * (n + 2) * (1 if k == 1 else 3) + h * h * n) % 7 > 2))
           for h in range(15) for n, j in enumerate(['Radio', 'Bike', 'Hoe', 'TV', 'Bed'])]
    return _frame(own, ['t', 'i', 'j']).rename(columns={'own': 'Quantity' if k == 1 else 'Value'})


def bodies(k):
    return _frame([dict(t=WAVE, i='h0', pid=str(p), Weight=10. + k / 5, Height=80. + p,
                        Age_months=20. + p, Sex='M') for p in range(3)], ['t', 'i', 'pid'])


def uses(k):
    return _frame([dict(t=WAVE, i=f'h{h}', plot_id='p', j='Maize', u='Kg', use=use,
                        Response='yes', Quantity=k, Quantity_kg=k if k == 1 else 2 * k,
                        condition='x') for h in range(3) for use in ('sold', 'eaten')],
                  ['t', 'i', 'plot_id', 'j', 'u', 'use'])


def farm_answers(k):
    return _frame([dict(t=WAVE, i='h0', activity='crops', reference='now',
                        instrument=f'I{k}', visit=1, Response='yes' if k == 1 else 'no')],
                  ['t', 'i', 'activity', 'reference', 'instrument', 'visit'])


def slip(k):
    """2000 is a slip where households report 1 to 5, and ordinary in B."""
    rows = [dict(t=WAVE, i=f'h{h}', plot_id='p', j='x', u='Kg', s='purchased',
                 Quantity=2000. if h == 0 else (1. + h % 5) * (1 if k == 1 else 300))
            for h in range(40)]
    return _frame(rows, ['t', 'i', 'plot_id', 'j', 'u', 's'])


def bought(k):
    """2000 is a slip where households buy 1 to 5, and ordinary in B."""
    return slip(k).rename(columns={'Quantity': 'Quantity_purchased'}).assign(
        input='Urea', Unit_purchased='Kg').set_index('input', append=True)


def _pool(make):
    return pd.concat({'A': make(1.), 'B': make(7.)}, names=['country'])


HDDS = {**{g: [] for g in T.HDDS_GROUPS}, T.HDDS_GROUPS[0]: ['Rice'], T.HDDS_GROUPS[1]: ['Beans']}
FCS = {**{g: [] for g in T.FCS_WFP_WEIGHTS}, 'Main staples': ['Rice'], 'Pulses': ['Beans']}


# --- the registry ----------------------------------------------------------

#: name -> [(makers, call)]: the pooled call equals the separate calls, concatenated.
KEEPS = {
    'roster_to_characteristics': [(roster, T.roster_to_characteristics)],
    'food_acquired_valued': [
        (food, lambda d: T.food_acquired_valued(d, 'median_price', threshold=3)),
        (food, lambda d: T.food_acquired_valued(d, 'own_price')),
        (food, lambda d: T.food_acquired_valued(d, 'purchase_gap_median'))],
    'food_expenditures_from_acquired': [
        (food, T.food_expenditures_from_acquired),
        (food, lambda d: T.food_expenditures_from_acquired(
            d, basis='total', valuation=('median_price', 'purchase_gap_median'), threshold=3))],
    'food_kg_factors': [
        (food, T.food_kg_factors),
        (food, lambda d: T.food_kg_factors(d, no_kg=[('Rice', 'Tas')], unit_kg={'bol': 2.})
            if 'country' not in d.index.names else T.food_kg_factors(
                d, no_kg=dict.fromkeys('AB', [('Rice', 'Tas')]),
                unit_kg=dict.fromkeys('AB', {'bol': 2.})))],
    'food_quantities_from_acquired': [
        (lambda k: food(k).assign(Quantity=lambda d: d['Quantity'] * k),
         lambda d, u=u: T.food_quantities_from_acquired(d, u)) for u in ('kgs', 'units')],
    'food_prices_from_acquired': [
        (food, lambda d, u=u: T.food_prices_from_acquired(d, u))
        for u in ('kgvalue', 'unitvalue', 'kgprice', 'unitprice')],
    'harvest_kg_factors': [
        (crop, lambda d: T.harvest_kg_factors(d)),
        (crop_factor, lambda d: T.harvest_kg_factors(d, min_reports=3)),
        (crop, lambda d: T.harvest_kg_factors(d.drop(columns='Expenditure'), price_implied=True))],
    'harvest_kg': [(crop, T.harvest_kg)],
    'yield_kg': [((crop, plots), T.yield_kg),
                 ((crop, plots), lambda c, p: T.yield_kg(c, p, on='plot'))],
    'total_labor_days': [(labor, T.total_labor_days)],
    'total_family_labor_days': [(labor, T.total_family_labor_days)],
    'total_hired_labor_days': [(labor, T.total_hired_labor_days)],
    'nitrogen_kg': [(inputs, T.nitrogen_kg)],
    'seed_kg': [(inputs, T.seed_kg)],
    'tlu': [(livestock, T.tlu)],
    'livestock_engaged': [(livestock, T.livestock_engaged)],
    'dependency_ratio': [(roster, T.dependency_ratio)],
    'rcsi': [(coping, T.rcsi)],
    'rcsi_phase': [(coping, lambda d: T.rcsi_phase(d['Days']).to_frame())],
    'farm_size': [(plots, T.farm_size)],
    'nb_plots': [(plots, T.nb_plots), (plots_given_up, T.nb_plots)],
    'gross_crop_revenue': [(crop, T.gross_crop_revenue)],
    'livestock_sales_value': [(livestock, T.livestock_sales_value)],
    'hdds': [(food_days, lambda d: T.hdds(d, groups=HDDS))],
    'fcs': [(food_days, lambda d: T.fcs(d, groups=FCS, days='Days'))],
    'fertilizer_rate': [((inputs, plots), T.fertilizer_rate),
                        ((inputs, plots), lambda d, p: T.fertilizer_rate(d, p, on='plot'))],
    'crop_diversity': [(crop, T.crop_diversity)],
    'sold_kg_factors': [(crop, T.sold_kg_factors)],
    'median_price_valuation': [
        (crop, lambda d: T.median_price_valuation(d, ['v'], threshold=2)),
        (crop, lambda d: T.median_price_valuation(d, [], pool_waves=True))],
    'asset_index': [(assets, T.asset_index)],
    'anthropometry_zscores': [(bodies, lambda d: T.anthropometry_zscores(
        d, lambda ind, sex, x: (1., 80. if ind == 'haz' else 11., .1), flag=False))],
    'sale_kg_check': [(uses, lambda d: crop_valuation.sale_kg_check(
        d, country=None if 'country' in d.index.names else 'Togo'))],
    'summary': [(uses, crop_disposition.summary)],
    'implausible_quantities': [
        (slip, lambda d, t=t: pd.DataFrame({'x': quantity_audit.implausible_quantities(
            d, 'Quantity', table=t)}, index=d.index))
        for t in ('food_acquired', 'crop_production')],
    'implausible_purchases': [
        (bought, lambda d: pd.DataFrame({'x': quantity_audit.implausible_purchases(d)}, index=d.index))],
    'survey_kg_price_factors': [(crop_survey, quantity_audit.survey_kg_price_factors)],
    'reported_kg_factor_price_factors': [
        (crop_factor, quantity_audit.reported_kg_factor_price_factors)],
}

#: name -> (makers, call): several countries are refused, out loud.
REFUSES = {
    'conversion_to_kgs': (food, lambda d: T.conversion_to_kgs(d, index=['t', 'i'])),
    'valuation_support': (food, food_audit.valuation_support),
    'purchase_influence': (food, food_audit.purchase_influence),
    'prepare_demand_inputs': (demand, lambda d: demands.prepare_demand_inputs(
        d, d.groupby(level=[n for n in d.index.names if n not in 'js']).first()
        .rename(columns={'Expenditure': 'log HSize'}))),
    'disagreements': (farm_answers, farm_participation.disagreements),
    'population_pyramid': (roster, lambda d: visualizations.population_pyramid(d, weights=False)),
    'lorenz_curve': (food, lambda d: visualizations.lorenz_curve(d, per='household', weights=False)),
    'count_agreement': (roster, lambda d: cluster_agreement.count_agreement(
        d.assign(Latitude=1., Longitude=2.))),
    'panel_attrition': (labor, lambda d: local_tools.panel_attrition(d, [WAVE])),   # local_tools
    'value_disposition': (uses, lambda d: crop_valuation.value_disposition(
        FakeCountry('Mali'), d)),
}

#: name -> why no pooled call is made here.
OTHER = {
    'catch_all_units': 'takes a country name, not a frame',
    # tested on several countries elsewhere: 'tests/<file>::<test>'
    'convert': 'tests/test_gh1045_conversion_date_scope.py::'
               'test_valid_mixed_countries_lookup_uses_each_own_waves',
    'household_crop_check': 'tests/test_gh2298_ethiopia_gross_output.py::'
                            'test_another_countrys_rows_are_not_read',
    'past_use_comparison': 'tests/test_gh2298_ethiopia_gross_output.py::'
                           'test_past_uses_exclude_plans_shares_other_periods_and_other_countries',
    'audit_survey_kg_prices': 'tests/test_gh1559_survey_kg_price_screen.py::'
                              'test_a_feature_frame_keeps_countries_apart',
    'audit_reported_kg_factor_prices': 'tests/test_gh1755_reported_kg_factor_price_screen.py::'
                                       'test_a_feature_frame_keeps_countries_apart',
    'audit_quantities': 'tests/test_pooled_country_transforms.py::test_site_q_reports_by_country',
    'audit_near_zero': 'tests/test_pooled_country_transforms.py::test_site_q_reports_by_country',
    'audit_uneven_plot_areas': 'tests/test_gh2293_uganda_plantings.py::'
                               'test_the_uneven_screen_keeps_countries_apart',
    'check_quantities': 'tests/test_pooled_country_transforms.py::test_site_q_reports_by_country',
    'gross_output_check': 'keyed by country in its own code; equal on the real Mali and '
                          'Burkina Faso frame (ledger), no synthetic test',
    # each row stands alone
    'validate_acquisition_source': 'checks each row, returns nothing',
    'coordinate_map': 'draws a frame row by row; its wave rule is for a Country only',
    'cluster_coordinate_agreement': 'one country, named',
    'purchase_gap_fill_columns': 'splits each row of an already valued frame',
    # one country by its arguments, a scalar, a vocabulary, a raw file or a build step
    **dict.fromkeys(['age_intervals', 'dummies', 'format_interval', 'is_use_answer_label'],
                    'no survey table'),
    **dict.fromkeys(['legacy_area_output', 'legacy_locality', 'pp_ph_area_t', 'main',
                     'unlist_derivations', 'settle_derivations',
                     'last_purchase_screen', 'section_7b_unit_labels', 'attach_attrs',
                     'ehcvm_unit_weight_spread', 'load_spine', 'load_not_served',
                     'report_not_served'], 'one country, named'),
    'merge_valuation_attrs': 'tests/test_pooled_country_transforms.py::'
                             'test_valuation_records_stay_with_their_country',
    **dict.fromkeys(['merge_unit_kg_attrs', 'merge_attrs', 'valuation_inputs',
                     'quantity_reports', 'conversion_targets'], 'records, keyed by country'),
    **dict.fromkeys(['read_holdout', 'check_shipped_factors', 'check_valuation',
                     'f4_signature', 'factor_table_digest', 'summarize'], 'checks an argument'),
    **dict.fromkeys(['responses', 'use_rows', 'assemble', 'yes_no', 'native_units', 'keyed',
                     'ehcvm2_answers', 'label_class', 'code_str', 'route', 'read_labels',
                     'read_screen', 'assert_copies_equal', 'bridge_ids', 'classify', 'build',
                     'check_spine', 'screen_last_purchases', 'unit_weight_spread'],
                    "one country's raw file, at build time"),
}


def _public(module):
    mod = importlib.import_module(f'lsms_library.{module}')
    return {n for n, f in vars(mod).items()
            if inspect.isfunction(f) and f.__module__ == mod.__name__ and not n.startswith('_')}


def test_every_public_function_is_classified():
    public = {module: _public(module) for module in MODULES}
    names = set().union(*public.values())
    listed = [*KEEPS, *REFUSES, *OTHER]
    new = sorted(f'{module}.{name}' for module, found in public.items()
                 for name in found - set(listed))
    assert not new, ADD_A_FUNCTION.format(names=', '.join(new))
    # panel_attrition lives in local_tools, which is not one of MODULES.
    gone = sorted(set(listed) - names - {'panel_attrition'})
    assert not gone, GONE.format(names=', '.join(gone))
    assert len(listed) == len(set(listed))


@pytest.mark.parametrize('key', sorted(T.VALUATION_CARRIED_ATTRS))
def test_valuation_records_stay_with_their_country(key):
    """Feature merges country records from frames and plain attrs mappings."""
    first = pd.DataFrame()
    first.attrs[key] = {'A': {'rows': 3}}
    second = {key: {'B': {'rows': 7}}}
    expected = {'A': {'rows': 3}, 'B': {'rows': 7}}
    assert T.merge_valuation_attrs([first, {}, second], key) == expected
    assert T.merge_valuation_attrs([second, first], key) == expected


def test_every_module_is_placed():
    package = Path(T.__file__).parent
    found = {p.stem for p in package.glob('*.py')} | {
        p.parent.name for p in package.glob('*/__init__.py')}
    placed = [*MODULES, *' '.join(ELSEWHERE.values()).split()]
    new = sorted({m for m in found if not m.startswith('_')} - set(placed) - {'countries'})
    assert not new, ADD_A_MODULE.format(names=', '.join(new))
    assert len(placed) == len(set(placed))


def test_a_pointer_names_a_test_that_exists():
    for where in OTHER.values():
        if where.startswith('tests/'):
            path, name = where.split('::')
            text = (Path(__file__).parents[1] / path).read_text()
            assert f'def {name}(' in text, where


# --- pooled against separate ----------------------------------------------

def _makers(makers):
    return makers if isinstance(makers, tuple) else (makers,)


def _calls(table):
    return [pytest.param(makers, fn, id=f'{name}-{n}')
            for name, calls in table.items()
            for n, (makers, fn) in enumerate(calls if isinstance(calls, list) else [calls])]


def _separate(makers, fn):
    return pd.concat({c: fn(*(m(k) for m in _makers(makers)))
                      for c, k in (('A', 1.), ('B', 7.))}, names=['country'])


def _same(got, want):
    """Equal values, dtypes and row keys; rows and columns in any order."""
    assert got.index.names[0] == 'country'
    assert set(got.index.names) == set(want.index.names)
    got = got.reorder_levels(want.index.names)
    counts = [c for c in want if 'log HSize' in want and c != 'log HSize']
    want = want.fillna({c: 0 for c in counts}).astype({c: 'int64' for c in counts})
    pd.testing.assert_frame_equal(got.sort_index()[list(want.columns)], want.sort_index(),
                                  check_index_type=False, check_names=False)


@pytest.mark.parametrize('makers, fn', _calls(KEEPS))
def test_pooled_equals_separate(makers, fn):
    want = _separate(makers, fn)
    assert len(want)
    frames = [_pool(m) for m in _makers(makers)]
    before = [f.copy(deep=True) for f in frames]
    _same(fn(*frames), want)
    for frame, old in zip(frames, before):
        pd.testing.assert_frame_equal(frame, old)


@pytest.mark.parametrize('makers, fn', _calls(KEEPS))
def test_types_and_column_order_are_a_single_countrys(makers, fn):
    alone = fn(*(m(7.) for m in _makers(makers)))
    got = fn(*(_pool(m).loc[['B']] for m in _makers(makers)))
    assert list(got.columns) == list(alone.columns)
    both = fn(*(_pool(m) for m in _makers(makers)))
    for frame in (got, both):
        assert frame.dtypes[list(alone.columns)].equals(alone.dtypes)
        for name in alone.index.names:
            assert (frame.index.get_level_values(name).dtype
                    == alone.index.get_level_values(name).dtype)


@pytest.mark.parametrize('makers, fn', _calls(KEEPS))
def test_categorical_waves_items_and_units(makers, fn):
    def cast(frame):
        for n in {'t', 'j', 'u'} & set(frame.index.names):
            level = frame.index.names.index(n)
            values = frame.index.levels[level]
            frame.index = frame.index.set_levels(
                pd.CategoricalIndex(values, categories=[*values, 'unused']), level=level)
        return frame

    def plain(frame):
        for level, values in enumerate(frame.index.levels):
            frame.index = frame.index.set_levels(values.astype(object), level=level)
        return frame
    got = fn(*(cast(_pool(m)) for m in _makers(makers)))
    want = _separate(makers, fn)
    assert len(got) == len(want)
    _same(plain(got), plain(want))


@pytest.mark.parametrize('makers, fn', _calls(KEEPS))
def test_the_two_countries_differ(makers, fn):
    """Guards the test: a function that dropped B, or gave B A's answer, must show."""
    want = _separate(makers, fn)
    a, b = (want.xs(c, level='country') for c in 'AB')
    if fn is crop_disposition.summary or fn in (T.livestock_engaged, T.dependency_ratio,
                                                T.crop_diversity):
        return                                      # the same by nature here
    assert not a.equals(b)


@pytest.mark.parametrize('makers, fn', _calls(KEEPS))
def test_categorical_labels_with_an_unused_country(makers, fn):
    frames = []
    for m in _makers(makers):
        f = _pool(m)
        f.index = f.index.set_levels(
            pd.CategoricalIndex(f.index.levels[0], categories=['A', 'B', 'Empty']), level=0)
        frames.append(f)
    got = fn(*frames)
    assert sorted(set(got.index.get_level_values('country'))) == ['A', 'B']
    got.index = got.index.set_levels(got.index.levels[0].astype(str), level=0)
    _same(got, _separate(makers, fn))


@pytest.mark.parametrize('makers, fn', _calls(REFUSES))
def test_several_countries_are_refused(makers, fn):
    pytest.importorskip('matplotlib').use('Agg')
    fn(makers(1.))
    with pytest.raises(ValueError, match='countr'):
        fn(_pool(makers))


# --- the splitter ----------------------------------------------------------

SPLIT = [(labor, T.total_labor_days), (plots, T.farm_size), (roster, T.dependency_ratio),
         (food, T.food_expenditures_from_acquired), (livestock, T.livestock_sales_value)]


@pytest.mark.parametrize('make, fn', SPLIT)
def test_country_may_be_a_column_and_anywhere_in_the_index(make, fn):
    frame = _pool(make)
    want = fn(frame)
    names = list(frame.index.names)
    pd.testing.assert_frame_equal(fn(frame.reset_index('country')), want)
    pd.testing.assert_frame_equal(fn(frame.reorder_levels(names[1:] + names[:1])), want)
    pd.testing.assert_frame_equal(fn(frame.sample(frac=1, random_state=1)), want)


@pytest.mark.parametrize('make, fn', SPLIT)
def test_one_labelled_country_keeps_its_label(make, fn):
    got = fn(_pool(make).loc[['B']])
    pd.testing.assert_frame_equal(got.droplevel('country'), fn(make(7.)))


@pytest.mark.parametrize('make, fn', SPLIT)
def test_a_missing_country_label_raises(make, fn):
    frame = _pool(make).reset_index('country')
    frame.iloc[0, frame.columns.get_loc('country')] = None
    with pytest.raises(ValueError, match='non-null'):
        fn(frame)


@pytest.mark.parametrize('make, fn', SPLIT)
def test_no_rows_at_all(make, fn):
    got = fn(_pool(make).iloc[:0])
    assert len(got) == 0 and got.index.names[0] == 'country'


def test_a_country_with_nothing_to_give_has_no_rows():
    frame = _pool(labor)
    frame.loc['A', 'PersonDays'] = np.nan
    assert set(T.total_labor_days(frame).index.get_level_values('country')) == {'B'}


def test_a_row_keeping_result_stays_in_the_input_order():
    frame = _pool(food).sample(frac=1, random_state=0)
    got = T.food_acquired_valued(frame, 'own_price')
    assert got.index.equals(frame.index)
    want = pd.concat({c: T.food_acquired_valued(food(k), 'own_price')
                      for c, k in (('A', 1.), ('B', 7.))}, names=['country'])
    pd.testing.assert_series_equal(got['Expenditure'].sort_index(),
                                   want['Expenditure'].sort_index())


def test_what_a_function_records_is_kept_by_country():
    frame = _pool(food)
    frame.attrs['population'] = {'A': 1, 'B': 2}
    got = T.food_expenditures_from_acquired(frame, basis='total', valuation='own_price')
    assert got.attrs['population'] == {'A': 1, 'B': 2} and 'country' not in got.attrs
    want = {c: T.food_expenditures_from_acquired(
        food(k), basis='total', valuation='own_price').attrs['valuation_sources']
        for c, k in (('A', 1.), ('B', 7.))}
    assert want['A'] != want['B']
    assert got.attrs['valuation_sources'] == want


def test_only_the_country_that_gave_up_plots_says_so():
    got = T.nb_plots(_pool(plots_given_up)).attrs
    assert got['given_up_excluded'] == {'B': {'plots': 14, 'households_lost': 1}}
    assert set(got['farm_level_excluded']) == {'A', 'B'}


def test_an_error_names_its_country():
    frame = _pool(coping)
    frame = frame.drop(index=[k for k in frame.index if k[0] == 'B' and k[3] == 'BorrowFood'])
    with pytest.raises(ValueError, match='BorrowFood') as caught:
        T.rcsi(frame)
    assert "'B'" in caught.value.__notes__[0]


def test_every_option_is_handed_on():
    """A kwarg left out of the per-country call would silently take its default."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(T)))
    seen = 0
    for fn in [n for n in tree.body if isinstance(n, ast.FunctionDef)]:
        for call in ast.walk(fn):
            if not (isinstance(call, ast.Call) and getattr(call.func, 'id', '') == 'per_country'):
                continue
            seen += 1
            assert call.args[0].id == fn.name
            options = {a.arg for a in fn.args.args[1:] + fn.args.kwonlyargs}
            own = {'rows', 'data', 'definitions', 'records', 'absent', 'served', 'what'}
            assert {k.arg for k in call.keywords} - own == options, fn.name
    assert seen >= 16


# --- side inputs -----------------------------------------------------------

def test_a_price_list_must_say_whose_it_is():
    frame, prices = _pool(livestock), pd.Series({'Cattle': 5., 'Goat': 1.})
    with pytest.raises(ValueError, match='does not say which one'):
        T.livestock_sales_value(frame, price=prices)
    prices.index.name = 'animal'
    by_country = pd.concat({'A': prices, 'B': prices * 9}, names=['country'])
    got = T.livestock_sales_value(frame, price=by_country)
    for c, k, times in (('A', 1., 1), ('B', 7., 9)):
        pd.testing.assert_frame_equal(got.xs(c, level='country'),
                                      T.livestock_sales_value(livestock(k), price=prices * times))
    with pytest.raises(ValueError, match="no rows for 'B'"):
        T.livestock_sales_value(frame, price=by_country.loc[['A']])


def test_geography_is_a_countrys_own():
    def geo(region):
        return pd.DataFrame({'Region': region}, index=pd.MultiIndex.from_product(
            [[WAVE], ['v0', 'v1']], names=['t', 'v']))
    frame, by_country = _pool(food), pd.concat({'A': geo('N'), 'B': geo('S')}, names=['country'])
    with pytest.raises(ValueError, match='does not say which one'):
        T.food_acquired_valued(frame, 'median_price', geo=geo('N'))
    got = T.food_acquired_valued(frame, 'median_price', geo=by_country, threshold=3)
    _same(got, _separate(food, lambda d: T.food_acquired_valued(
        d, 'median_price', geo=geo('N'), threshold=3)))
    one = T.food_acquired_valued(frame.loc[['B']], 'median_price', geo=by_country, threshold=3)
    pd.testing.assert_frame_equal(one, got.loc[['B']], check_dtype=False)


def test_empty_food_slice_needs_no_geography():
    frame = _pool(food).iloc[:0]
    geo = pd.DataFrame({'Region': ['N']}, index=pd.MultiIndex.from_tuples(
        [('A', WAVE, 'v0')], names=['country', 't', 'v']))
    got = T.food_acquired_valued(frame, 'median_price', geo=geo)
    pd.testing.assert_frame_equal(got, T.food_acquired_valued(frame, 'median_price'))

    # A reducer drops the country level before calling the single-country
    # function. Its empty result still reports the declared valuation levels.
    total = T.food_expenditures_from_acquired(
        frame, basis='total', valuation='median_price', geo=geo)
    assert total.empty
    assert total.attrs['valuation_geo_levels'] == ['v', 'Region']


@pytest.mark.parametrize('call', [T.food_kg_factors, T.food_quantities_from_acquired,
                                  T.food_prices_from_acquired])
@pytest.mark.parametrize('declaration', [
    {'unit_kg': {'A': {'bol': 2.}}},
    {'unit_kg': {'A': None}},
    {'no_kg': {'B': [('Rice', None)]}},
])
def test_empty_food_slice_has_no_country_to_declare(call, declaration):
    frame = _pool(food).iloc[:0]
    expected = call(frame)
    with warnings.catch_warnings():
        warnings.simplefilter('error', UnmatchedCountryWarning)
        got = call(frame, **declaration)
    pd.testing.assert_frame_equal(got, expected)
    assert got.attrs == expected.attrs


def test_a_definition_is_shared_or_given_by_country():
    frame = _pool(food_days)
    weights = {g: 1. for g in FCS}
    shared = T.fcs(frame, groups=FCS, days='Days', weights=weights)
    keyed = T.fcs(frame, groups=FCS, days='Days',
                  weights={'A': weights, 'B': {g: 2. for g in FCS}})
    pd.testing.assert_frame_equal(keyed.loc[['A']], shared.loc[['A']])
    pd.testing.assert_frame_equal(keyed.loc[['B']], shared.loc[['B']] * 2)


def test_final_index_may_still_name_the_country():
    got = T.roster_to_characteristics(_pool(roster), final_index=['t', 'country', 'i'])
    assert got.index.names == ['t', 'country', 'i']


def test_unit_declarations_must_say_whose_they_are():
    frame = _pool(food)
    for call in (T.food_kg_factors, T.food_quantities_from_acquired, T.food_prices_from_acquired):
        for plain in (dict(unit_kg={'bol': 2.}), dict(no_kg=[('Rice', None)])):
            with pytest.raises(ValueError, match='does not say which one'):
                call(frame, **plain)
            call(food(1.), **plain)
            call(frame.loc[['A']], **plain)
    # A country the record does not name declares nothing.
    got = T.food_kg_factors(frame, unit_kg={'B': {'bol': 2.}}, no_kg={'A': [('Rice', None)]})
    pd.testing.assert_frame_equal(got.xs('A', level='country'),
                                  T.food_kg_factors(food(1.), no_kg=[('Rice', None)]))
    pd.testing.assert_frame_equal(got.xs('B', level='country'),
                                  T.food_kg_factors(food(7.), unit_kg={'bol': 2.}))
    one = T.food_kg_factors(frame.loc[['B']], unit_kg={'B': {'bol': 2.}})
    pd.testing.assert_frame_equal(one.droplevel('country'),
                                  T.food_kg_factors(food(7.), unit_kg={'bol': 2.}))


def test_a_declaration_does_not_reach_the_next_country():
    """A comes first and declares; B, which declares nothing, is served as without it."""
    frame = _pool(food)
    for call in (T.food_kg_factors, T.food_quantities_from_acquired, T.food_prices_from_acquired):
        for declared in (dict(unit_kg={'bol': 2.}), dict(no_kg=[('Rice', None)])):
            plain = {'A': call(food(1.), **declared), 'B': call(food(7.))}
            for other in ({}, {'B': None}, {'B': type(*declared.values())()}):
                got = call(frame, **{k: {'A': v, **other} for k, v in declared.items()})
                pd.testing.assert_frame_equal(got, pd.concat(plain, names=['country']))
            assert not plain['A'].equals(call(food(1.)))
            one = call(frame.loc[['A']], **{k: {'A': None} for k in declared})
            pd.testing.assert_frame_equal(one.droplevel('country'), call(food(1.)))


def test_units_named_like_the_countries_are_still_a_plain_table():
    frame = _pool(food)
    for call in (T.food_kg_factors, T.food_quantities_from_acquired, T.food_prices_from_acquired):
        with pytest.raises(ValueError, match='does not say which one'):
            call(frame, unit_kg={'A': 2., 'B': 3., 'bol': 2.})
        call(frame.loc[['A']], unit_kg={'A': 2.})


@pytest.mark.parametrize('call', [T.food_kg_factors, T.food_quantities_from_acquired,
                                  T.food_prices_from_acquired])
@pytest.mark.parametrize('several', [True, False])
def test_a_misspelt_country_is_reported(call, several):
    frame = _pool(food) if several else _pool(food).loc[['B']]
    for name, declared in (('unit_kg', {'bol': 2.}), ('no_kg', [('Rice', None)])):
        with pytest.warns(UnmatchedCountryWarning, match=f"{name}= names 'Bee'") as caught:
            got = call(frame, **{name: {'Bee': declared}})
        ours = [w for w in caught if w.category is UnmatchedCountryWarning]
        assert len(ours) == 1 and ours[0].filename == __file__
        pd.testing.assert_frame_equal(got, call(frame))
        with warnings.catch_warnings():
            warnings.simplefilter('error', UnmatchedCountryWarning)
            call(frame, **{name: {'B': declared}})


@pytest.mark.parametrize('attrs', [{}, {'country': 'A'}])
def test_unmatched_cell_reports_the_country_of_the_rows(attrs):
    frame = _pool(food).loc[['B']]
    frame.attrs = attrs.copy()
    with pytest.warns(T.UnmatchedNoKgCellWarning, match='^B: ') as caught:
        T.food_kg_factors(frame, no_kg=[('Missing', None)])
    assert caught[0].message.country == 'B'
    assert frame.attrs == attrs


def test_the_warnings_name_their_country():
    def odd(k):
        """A gram priced as if it weighed a kilogram contradicts its own label."""
        frame = food(k)
        more = frame.xs('Kg', level='u', drop_level=False).rename({'Kg': 'Gramme'}, level='u')
        return pd.concat([frame, more])

    def messages(fn, frame, category):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            fn(frame)
        return [str(w.message) for w in caught if w.category is category]

    alone = {c: odd(k) for c, k in (('A', 1.), ('B', 7.))}
    for fn in (T.food_kg_factors, T.food_quantities_from_acquired, T.food_prices_from_acquired):
        plain = messages(fn, alone['A'], T.StatedVsInferredKgWarning)
        assert len(plain) == 1 and plain[0].startswith('food_kg_factors: ')
        got = messages(fn, _pool(odd), T.StatedVsInferredKgWarning)
        assert [m.split(':')[0] for m in got] == ['A', 'B']

    # A single country selected from a pool need not have a country attribute.
    one = _pool(odd).loc[['B']]
    for attrs in ({}, {'country': 'A'}):
        one.attrs = attrs.copy()
        got = messages(T.food_kg_factors, one, T.StatedVsInferredKgWarning)
        assert len(got) == 1 and got[0].startswith('B: ')
        assert one.attrs == attrs

    def gaps(frame):
        lost = frame.index.get_level_values('j') == 'Beans'
        return T.food_prices_from_acquired(frame.assign(Quantity=frame.Quantity.mask(lost)))
    got = messages(gaps, _pool(food), T.UnpriceableRowsWarning)
    assert [m.split('(')[0] for m in got] == ['A: food_prices', 'B: food_prices']
    assert messages(gaps, food(1.), T.UnpriceableRowsWarning)[0].startswith('food_prices(')

    def harvest(k):
        frame = odd(k).xs('purchased', level='s')
        return frame.assign(plot_id='p').set_index('plot_id', append=True)
    got = messages(T._crop_inferred_kg_factors, _pool(harvest), T.StatedVsInferredKgWarning)
    assert [m.split(':')[0] for m in got] == ['A', 'B']


def test_a_wave_subset_of_a_pooled_frame_is_a_slice():
    def two(k):
        return pd.concat([food(k), food(k * 1.5).rename({WAVE: '2012-13'}, level='t')])
    frame = _pool(two).sample(frac=1, random_state=2)
    whole = T.food_kg_factors(frame)
    part = T.food_kg_factors(frame, serve_waves=['2012-13'])
    kept = frame.index.get_level_values('t') == '2012-13'
    pd.testing.assert_frame_equal(part, whole[kept])
    q = T.food_quantities_from_acquired(frame)
    pd.testing.assert_frame_equal(
        T.food_quantities_from_acquired(frame, serve_waves=['2012-13']),
        q[q.index.get_level_values('t') == '2012-13'])


def test_a_donor_key_cannot_stand_for_the_country():
    with pytest.raises(ValueError, match="another country's"):
        T.median_price_valuation(_pool(crop).reset_index('country'), [],
                                 item_keys=('country', 'j'), donor_keys={'country': 'v'})


def test_a_chart_split_by_country_is_drawn():
    pytest.importorskip('matplotlib').use('Agg')
    visualizations.population_pyramid(_pool(roster), weights=False, by='country')


# --- Site Q ----------------------------------------------------------------

@pytest.mark.parametrize('table', ['food_acquired', 'crop_production'])
def test_site_q_reports_by_country(table, monkeypatch):
    frame = _pool(slip)
    small = frame.copy()                                  # one near-zero amount in B
    small.iloc[-1, 0] = .001
    for audit, f in ((quantity_audit.audit_quantities, frame),
                     (quantity_audit.audit_near_zero, small)):
        got = audit(f, 'Quantity', country='pooled', table=table)
        want = [r for c in 'AB' for r in audit(f.xs(c, level='country'), 'Quantity',
                                               country=c, table=table)]
        assert want
        assert got == want
    monkeypatch.setenv('LSMS_QUANTITY_STRICT', '1')
    quantity_audit.check_quantities(frame.loc[['B']], country='B', table=table)
    with pytest.raises(quantity_audit.QuantityImplausibleError, match='A/'):
        quantity_audit.check_quantities(frame, country='pooled', table=table)


def test_a_frame_with_no_country_is_never_split(monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError('split')
    monkeypatch.setattr(T, 'per_country', refuse)
    for name, calls in KEEPS.items():
        for makers, fn in calls:
            fn(*(m(1.) for m in _makers(makers)))
