"""Malawi: a No sale answer shows on every harvest row of its crop (GH #2775).

Ruling of 2026-12-31. A household that sold none of a crop sold none from any
plot and in any unit. An unanswered question, a Yes without amounts and a mix
of Yes and No keep what they had, and a zero sale is never a price.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import gross_crop_revenue, harvest_kg_factors, median_price_valuation
from tests.test_gh1457_malawi_farm_level_sales import BAG, KG, _harvest, malawi

ROOT = countries_root() / 'Malawi'
SALE = ['Quantity_sold', 'Value_sold', 'Sale_gate', 'Sale_coverage', 'Unit_sold',
        'Condition_sold', 'Derivation']


def _lines(rows):
    """Sale-module lines: household, crop code, gate, unit code, quantity, value."""
    return pd.DataFrame(rows, columns=['hhid', 'code', 'gate', 'unit', 'q', 'v']).astype(
        {c: 'float64' for c in ('code', 'gate', 'unit', 'q', 'v')})


def _block(mw, rows, perennial=False):
    return mw._sale_block(_lines(rows), hhid='hhid', cropcode='code', sold_flag='gate',
                          qty_sold='q', value_sold='v', unit_sold='unit', perennial=perennial)


def _build(mw, harvest, *pieces, trees=None, **kwargs):
    blocks = [_harvest([(i, plot, 'Crop', code, unit, state, 10.)
                        for i, plot, code, unit, state in harvest])]
    if trees:
        blocks.append(_harvest([(i, plot, 'Tree', code, unit, state, 10.)
                                for i, plot, code, unit, state in trees]).assign(
            perennial=pd.array([True] * len(trees), dtype='boolean'),
            production_obs=lambda d: 'reported:P:' + d._crop_code.where(d._crop_code.le(1000), d._crop_code - 1000).astype(str)))
    return mw.assemble_crop_production('2010-11', blocks, list(pieces), **kwargs).reset_index()


N = None
SPREAD = [('h', 'R1', 1, KG, 'shelled'), ('h', 'R1', 1, BAG, 'unshelled'),
          ('h', 'R2', 1, KG, 'shelled'), ('h', 'unknown_plot', 1, KG, 'shelled'),
          ('h', 'R3', 1, pd.NA, 'unknown_condition')]


@pytest.mark.filterwarnings('ignore')
def test_a_no_reaches_every_plot_unit_and_state(malawi):
    rows = _build(malawi, SPREAD, _block(malawi, [('h', 1, 2, N, N, N)]))
    assert len(rows) == len(SPREAD)
    # Lists, because ``.eq(...).all()`` passes on missing values.
    assert rows.Quantity_sold.tolist() == rows.Value_sold.tolist() == [0] * len(rows)
    assert rows.Sale_gate.tolist() == ['no'] * len(rows)
    assert rows.Sale_coverage.tolist() == ['blank'] * len(rows)
    # A zero sale claims no unit, no state and no derivation.
    assert rows[['Unit_sold', 'Condition_sold', 'Derivation', 'Quantity_sold_kg']].isna().all(axis=None)
    assert rows.Quantity.eq(10).all()


@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('lines', [
    [(N, N, N, N)],                             # not answered
    [(1, N, N, N)],                             # Yes, no amounts
    [(2, N, N, N), (N, N, N, N)],               # No beside a blank answer
    [(2, N, N, N), (1, N, N, N)],               # No beside a Yes without amounts
    [(2, 1, 3, 40)],                            # No beside an amount
    [(3, N, N, N)],                             # a code that is neither
], ids=['blank', 'yes-blank', 'no-and-blank', 'no-and-yes', 'no-with-amount', 'other-code'])
def test_anything_but_a_plain_no_is_left_alone(malawi, lines):
    harvest = SPREAD[:3]
    block = _block(malawi, [('h', 1, *line) for line in lines])
    rows = _build(malawi, harvest, block)
    on_harvest = rows[rows.plot_id.ne('Farm-level')]
    assert len(on_harvest) == len(harvest)
    assert on_harvest[SALE].isna().all(axis=None)


@pytest.mark.filterwarnings('ignore')
def test_yes_and_no_for_one_crop_keep_the_real_sale_only(malawi):
    rows = _build(malawi, [('h', 'R1', 1, KG, 'shelled'), ('h', 'R1', 1, BAG, 'shelled')],
                  _block(malawi, [('h', 1, 2, N, N, N), ('h', 1, 1, 1, 3, 40)]))
    held = rows.set_index('u')
    assert held.loc[KG, ['Quantity_sold', 'Value_sold', 'Sale_gate']].tolist() == [3, 40, 'yes']
    assert held.loc[[BAG], SALE].isna().all(axis=None)


@pytest.mark.filterwarnings('ignore')
def test_a_no_stays_with_its_household_crop_and_season(malawi):
    harvest = [('h', 'R1', 1, KG, 'shelled'), ('h', 'R1', 2, KG, 'shelled'),
               ('other', 'R1', 1, KG, 'shelled'), ('h', 'R1', 39, KG, 'shelled')]
    # Code 39 (sugar cane) is one code in both sale modules.
    trees = [('h', 'R1', 39, KG, 'shelled'), ('h', 'R1', 1004, KG, 'shelled')]
    rows = _build(malawi, harvest, _block(malawi, [('h', 1, 2, N, N, N), ('h', 39, 2, N, N, N)]),
                  trees=trees)
    no = rows[rows.Sale_gate.eq('no')]
    assert set(zip(no.i, no.crop, no.perennial, no.production_obs)) == {
        ('h', 'Crop', False, 'reported:G:1'), ('h', 'Crop', False, 'reported:G:39')}
    assert rows[~rows.index.isin(no.index)][SALE].isna().all(axis=None)


def test_a_no_never_overwrites_a_row_that_holds_a_report(malawi):
    """The ladder places no such row today. If it ever does, the sale stays."""
    rows = _harvest([('h', plot, 'Crop', 1, KG, 'shelled', 10.) for plot in ('R1', 'R2')]).assign(
        Quantity_sold=pd.array([3, N], dtype='Float64'), Value_sold=pd.array([40, N], dtype='Float64'),
        Sale_gate=pd.array(['yes', N], dtype='string'), Sale_coverage=pd.array(['complete', N], dtype='string'))
    out = malawi._serve_no_sales(rows, [_block(malawi, [('h', 1, 2, N, N, N)])])
    assert out[['Quantity_sold', 'Value_sold', 'Sale_gate', 'Sale_coverage']].to_numpy().tolist() == [
        [3, 40, 'yes', 'complete'], [0, 0, 'no', 'blank']]


@pytest.mark.filterwarnings('ignore')
def test_a_zero_sale_is_no_price_and_no_weight(malawi):
    harvest = [(f'h{n}', 'R1', 1, KG, 'shelled') for n in range(12)]
    harvest += [('no', 'R1', 1, KG, 'shelled'), ('no', 'R2', 1, BAG, 'shelled')]
    yes = [(f'h{n}', 1, 1, 1, 2, 100 + n) for n in range(12)]
    frames = []
    for lines in (yes + [('no', 1, 2, N, N, N)], yes):
        d = _build(malawi, harvest, _block(malawi, lines))
        d = d.set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs'])
        d.attrs['country'] = 'Malawi'
        frames.append(d)
    with_no, without = frames
    assert with_no.Sale_gate.eq('no').sum() == 2 and without.Sale_gate.eq('no').sum() == 0
    price = [median_price_valuation(d, [], item_keys=('crop', 'u'), threshold=1) for d in frames]
    assert price[0]['_unit_price'].notna().any()
    pd.testing.assert_frame_equal(*price)
    pd.testing.assert_frame_equal(*(harvest_kg_factors(d, price_implied=True) for d in frames))
    revenue = [gross_crop_revenue(d)['Gross_crop_revenue'] for d in frames]
    assert revenue[0].xs('no', level='i').tolist() == [0]
    pd.testing.assert_series_equal(revenue[0].drop('no', level='i'), revenue[1])


# --- the released files, read without the library's crop code ----------------

A, X, P = 'Data/Full_Sample/Agriculture/', 'Data/Cross_Sectional/', 'Data/Panel/'
#: wave: (harvest file, crop, sale file, crop, household, prefix), rows served 0/0.
FILES = {
    '2010-11': ([(A + 'ag_mod_g.dta', 'ag_g0d', A + 'ag_mod_i.dta', 'ag_i0b', 'case_id', ''),
                 (A + 'ag_mod_p.dta', 'ag_p0d', A + 'ag_mod_q.dta', 'ag_q0b', 'case_id', '')], 24742),
    '2013-14': ([('Data/AG_MOD_G_13.dta', 'ag_g0b', 'Data/AG_MOD_I_13.dta', 'ag_i0b', 'y2_hhid', ''),
                 ('Data/AG_MOD_P_13.dta', 'ag_p0c', 'Data/AG_MOD_Q_13.dta', 'ag_q0b', 'y2_hhid', '')], 9421),
    **{wave: ([(d + f'ag_mod_{h}{x}.dta', None, d + f'ag_mod_{s}{x}.dta', 'crop_code', hh, pre)
               for d, x, hh, pre in ((X, '', 'case_id', pre), (P, tail, panel, ''))
               for h, s in (('g', 'i'), ('p', 'q'))], n)
       for wave, tail, panel, pre, n in (('2016-17', '_16', 'y3_hhid', 'cs-17-', 27772),
                                         ('2019-20', '_19', 'y4_hhid', 'cs-19-', 37454))},
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', FILES)
def test_the_earlier_waves_against_the_released_files(wave):
    files, count = FILES[wave]
    ids = Country('Malawi').updated_ids.get(wave, {})
    want = set()
    for harvest, hcrop, sale, scrop, hh, prefix in files:
        h, s = (get_dataframe(str(ROOT / wave / f), convert_categoricals=False) for f in (harvest, sale))
        m = 'i' if '_i' in sale.lower().rsplit('mod', 1)[1] else 'q'
        hcrop = hcrop or ('ag_p0c' if 'ag_p0c' in h else 'crop_code')
        # Q writes cassava as 1 and the later P files as 100; likewise 18 and 21.
        same = {100: 1, 21: 18} if m == 'q' and wave in ('2016-17', '2019-20') else {}
        s = s[s[scrop].notna()]
        line = pd.DataFrame({'i': prefix + s[hh].map(format_id), 'crop': s[scrop].map(format_id),
                             'plain': s[f'ag_{m}01'].eq(2) & s[f'ag_{m}02a'].isna() & s[f'ag_{m}03'].isna()})
        plain = line.groupby(['i', 'crop']).plain.all()
        h = h[h[hcrop].notna()]
        grown = pd.MultiIndex.from_arrays([prefix + h[hh].map(format_id),
                                           h[hcrop].replace(same).map(format_id)])
        for i, crop in plain[plain].index.intersection(grown):
            want.add((ids.get(i, i), 'GP'[m == 'q'], crop))
    out = Country('Malawi').crop_production(waves=[wave]).reset_index()
    out = out[out.plot_id.ne('Farm-level')]
    token = out.production_obs.str.extract(r'^reported:([GP]):(\d+)')
    code = token[1].mask(token[0].eq('P') & token[1].eq('100'), '1').mask(
        token[0].eq('P') & token[1].eq('21'), '18')
    key = pd.Series(list(zip(out.i, token[0], code)), index=out.index)
    no = (out.Sale_gate.eq('no') & out.Sale_coverage.eq('blank')).fillna(False).astype(bool)
    # GH #2847 (ruling of 2027-01-01): a No recorded under a SIBLING code of the crop is
    # served too, under its own key; those rows have no line for their own code
    # (tests/test_gh2847_malawi_sibling_code_no.py).  This test is the own-code No.
    sibling = out.Derivation.astype('string').str.contains(
        'Malawi::crop_production::no-sale-sibling-code', regex=False).fillna(False).astype(bool)
    assert (no | ~sibling).all() and not key[sibling].isin(want).any()
    no = no & ~sibling
    assert set(key[no]) == want
    # Every row of such a crop, and no other row.
    assert (no == key.isin(want)).all() and no.sum() == count
    assert out.loc[no, ['Quantity_sold', 'Value_sold']].fillna(-1).eq(0).all(axis=None)
    assert out.loc[no, ['Unit_sold', 'Condition_sold', 'Quantity_sold_kg']].isna().all(axis=None)
