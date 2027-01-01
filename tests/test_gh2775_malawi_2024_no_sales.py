"""Malawi 2024-25 explicit No sale answers follow the earlier waves (GH #2775).

The rule of the four earlier waves: a No becomes a 0/0 pair on the one harvest
row it matches, and a No records no unit, so that row has no unit either.
Everything else stays missing, an unanswered question above all.
"""
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.derivations import resolve_callable
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.transformations import gross_crop_revenue, median_price_valuation
from tests.test_gh1724_malawi_modern_crop import (
    MALAWI, PN, XS, _g, _i, _p, _q, modern_crop, perennial_inputs)

WAVE = '2024-25'
SALE = ['Quantity_sold', 'Value_sold', 'Sale_gate', 'Sale_coverage',
        'Unit_sold', 'Condition_sold', 'Derivation']


def _answer(frame, key, code, gate, module):
    """Replace one line's answers by a bare gate, as the released files record it."""
    at = frame.iloc[:, 0].eq(key) & frame['crop_code'].eq(code)
    assert at.sum() == 1
    a = f'ag_{module}'
    frame[f'{a}02b_oth'] = frame[f'{a}02b_oth'].astype(object)
    frame.loc[at, [f'{a}02a', f'{a}03', f'{a}02b', f'{a}02c', f'{a}02b_oth']] = None
    frame[f'{a}01'] = frame[f'{a}01'].astype('float64')
    frame.loc[at, f'{a}01'] = gate


#: (crop code, harvest unit, plots, sale gate); None is a blank answer.
CASES = [(1, None, ['a'], 2), (5, 1, ['a'], 2), (11, None, ['a', 'b'], 2),
         (17, None, ['a'], None), (27, None, ['a'], 1), (48, None, ['a'], 2)]


@pytest.fixture
def answers(modern_crop):
    files, _, build = modern_crop
    g, i = XS + 'ag_mod_g.dta', XS + 'ag_mod_i.dta'
    files[g] = _g('case_id', [('xs', plot, code, 0, unit)
                              for code, unit, plots, _ in CASES for plot in plots]
                  + [('shared', 'a', 50, 0, None)])
    files[i] = _i('case_id', [('xs', code, None, None, None) for code, *_ in CASES]
                  + [('shared', 50, 2, 9, None)])
    files[g]['ag_g13c'] = None
    files[g]['ag_g13b_oth'] = None
    for code, _, _, gate in CASES:
        _answer(files[i], 'xs', code, gate, 'i')
    files[i]['ag_i02b_oth'] = None
    return files, build


def _row(rows, code, module='G'):
    return rows[rows.production_obs.eq(f'reported:{module}:{code}')]


def test_a_rainy_no_is_zero_only_where_the_earlier_waves_match_it(answers):
    _, build = answers
    rows = build().reset_index()
    for code in (1, 48):
        row, = _row(rows, code).to_dict('records')
        assert (row['Quantity_sold'], row['Value_sold']) == (0, 0)
        assert (row['Sale_gate'], row['Sale_coverage']) == ('no', 'blank')
        assert all(pd.isna(row[c]) for c in ('Unit_sold', 'Condition_sold', 'Derivation'))
    # A harvest in a stated unit, and a crop on two plots, have no match.
    for code in (5, 11):
        assert _row(rows, code)[SALE].isna().all(axis=None), code
    # A No never takes a Farm-level row.
    assert rows.loc[rows.plot_id.eq('Farm-level') & rows.i.eq('cs-24-xs')].empty


def test_an_unanswered_question_stays_missing(answers):
    _, build = answers
    rows = build().reset_index()
    for code in (17, 27):   # blank gate, then Yes with neither amount
        assert len(_row(rows, code)) == 1
        assert _row(rows, code)[SALE].isna().all(axis=None), code
    assert rows['Sale_gate'].value_counts().to_dict() == {'no': 2, 'yes': 2}


def test_a_positive_rainy_sale_is_still_not_put_on_a_plot(answers):
    _, build = answers
    rows = build().reset_index()
    rows = rows[rows.i.eq('cs-24-shared')]
    assert _row(rows, 50)[SALE].isna().all(axis=None)
    sale, = _row(rows, 50, 'I').to_dict('records')
    assert sale['plot_id'] == 'Farm-level'
    assert (sale['Quantity_sold'], sale['Value_sold'], sale['Sale_gate']) == (2, 9, 'yes')


def test_the_same_lines_through_the_earlier_waves_route(answers):
    """The same G and I lines, assembled the way 2019-20 does, serve the same No rows."""
    from lsms_library.countries.Malawi._ import malawi as mw
    files, build = answers
    g = files[XS + 'ag_mod_g.dta'].assign(hhid=lambda d: 'cs-24-' + d.case_id)
    g['plotkey'] = g.gardenid + '_' + g.plotid
    i = files[XS + 'ag_mod_i.dta'].assign(hhid=lambda d: 'cs-24-' + d.case_id)
    old = mw.assemble_crop_production(
        WAVE, [mw._harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code',
                                 qty='ag_g13a', unit='ag_g13b', condition='ag_g13c', t=WAVE)],
        [mw._sale_block(i, hhid='hhid', cropcode='crop_code', sold_flag='ag_i01',
                        qty_sold='ag_i02a', value_sold='ag_i03', unit_sold='ag_i02b',
                        condition='ag_i02c')]).reset_index()
    key, cols = ['i', 'plot_id', 'production_obs'], SALE
    new = build().reset_index()
    old, new = (d[d.Sale_gate.eq('no')].set_index(key)[cols].sort_index() for d in (old, new))
    assert len(new) == 2
    pd.testing.assert_frame_equal(old, new)


def test_the_repeated_panel_copy_of_a_no_is_left_out(answers):
    files, build = answers
    before = build()
    files[PN + 'ag_mod_g_24.dta'] = pd.concat([files[PN + 'ag_mod_g_24.dta'], _g(
        'y5_hhid', [('refresh', 'c', 5, 0, None)])], ignore_index=True)
    extra = _i('y5_hhid', [('refresh', 5, None, None, None)]).assign(ag_i01=2)
    files[PN + 'ag_mod_i_24.dta'] = pd.concat([files[PN + 'ag_mod_i_24.dta'], extra],
                                              ignore_index=True)
    pd.testing.assert_frame_equal(build(), before)


def test_a_panel_households_no_is_served(answers):
    """A panel household that was not refreshed keeps its rainy No answers."""
    files, build = answers
    for name, extra in (
            ('ag_mod_g_24.dta', _g('y5_hhid', [('retained', 'a', 5, 0, None)])
             .assign(ag_g13c=None, ag_g13b_oth=None)),
            ('ag_mod_i_24.dta', _i('y5_hhid', [('retained', 5, None, None, None)])
             .assign(ag_i01=2, ag_i02c=None, ag_i02b_oth=None))):
        files[PN + name] = pd.concat([files[PN + name], extra], ignore_index=True)
    row, = _row(build().reset_index(), 5).query("i == 'retained'").to_dict('records')
    assert (row['Quantity_sold'], row['Value_sold']) == (0, 0)
    assert (row['Sale_gate'], row['Sale_coverage']) == ('no', 'blank')


def test_a_perennial_no_and_a_no_for_no_crop(modern_crop, perennial_inputs):
    files, _, build = modern_crop
    files[XS + 'ag_mod_p.dta'] = _p('case_id', 'ag_p0c', [
        ('xs', 'a', 2, 0, None, None), ('xs', 'a', 3, 5, 1, None),
        ('xs', 'a', 100, 0, None, None), ('xs', 'a', 4, 0, None, None),
        ('xs', 'a', 6, 5, 1, None)])
    q = _q('case_id', [('xs', code, None, None, None, None) for code in (2, 3, 1, 4)]
           + [('xs', None, None, None, None, None), ('xs', None, None, None, None, None),
              ('xs', 6, 2, 30, 1, None)])
    q['ag_q01'] = [2, 2, 2, None, 2, 2, 1]
    q.loc[:5, 'ag_q02c'] = None
    files[XS + 'ag_mod_q.dta'] = q
    rows = build().reset_index()
    tree = rows[rows.perennial].set_index('production_obs')
    # Q writes cassava as 1 and P as 100; they are one crop (GH #869).
    for obs in ('reported:P:2', 'reported:P:100'):
        assert tree.loc[obs, ['Quantity_sold', 'Value_sold']].tolist() == [0, 0]
        assert tree.loc[obs, ['Sale_gate', 'Sale_coverage']].tolist() == ['no', 'blank']
    assert tree.loc[['reported:P:3', 'reported:P:4'], SALE].isna().all(axis=None)
    assert tree.loc['reported:P:6', 'Value_sold'] == 30
    assert len(tree) == 5       # the two Nos with no crop code make no row
    # The wildcard's inputs are sales. A No is not one of them.
    assert perennial_inputs()['ag_q01'].tolist() == [1]


@pytest.mark.parametrize('module', ['i', 'q'])
def test_a_no_beside_a_positive_amount_is_refused(modern_crop, module):
    files, _, build = modern_crop
    files[XS + 'ag_mod_q.dta'] = _q('case_id', [('xs', 2, 3, 40, 1, None)])
    files[XS + f'ag_mod_{module}.dta'][f'ag_{module}01'] = 2
    with pytest.raises(ValueError, match='without Sale Yes'):
        build()


def test_a_no_never_enters_a_price_but_is_a_zero_receipt(answers):
    files, build = answers
    with_no = build()
    files[XS + 'ag_mod_i.dta'] = files[XS + 'ag_mod_i.dta'].query('ag_i01 != 2')
    without = build()
    prices = []
    for d in (with_no, without):
        d = d.set_index(['u', 'condition', 'production_obs'], append=True)
        d.attrs['country'] = 'Malawi'
        prices.append(median_price_valuation(d, [], item_keys=('crop', 'u'), threshold=1))
    assert prices[0]['_unit_price'].notna().any() or prices[0]['Value'].notna().any()
    pd.testing.assert_frame_equal(*prices)
    zero = gross_crop_revenue(with_no)['Gross_crop_revenue']
    assert zero.xs('cs-24-xs', level='i').tolist() == [0]
    assert 'cs-24-xs' not in gross_crop_revenue(without).index.get_level_values('i')


# --- the released files, counted without the library's crop code -------------

#: Harvest rows served 0/0 from an explicit No: module G, module P.
SERVED = {'G': 2480, 'P': 821}


def _raw(module, half):
    name = {'xs': f'Cross_Sectional/ag_mod_{module}.dta', 'panel': f'Panel/ag_mod_{module}_24.dta'}
    d = get_dataframe(str(MALAWI / WAVE / 'Data' / name[half]), convert_categoricals=False)
    field, prefix = ('case_id', 'cs-24-') if half == 'xs' else ('y5_hhid', '')
    ids = d[field].map(format_id)
    if half == 'panel':
        refreshed = resolve_callable('lsms_library.countries.Malawi._.malawi:ihps24_refreshed')()
        d, ids = d[~ids.isin(refreshed)], ids[~ids.isin(refreshed)]
    return d.assign(i=prefix + ids)


@pytest.mark.requires_s3
@pytest.mark.parametrize('harvest,sale', [('g', 'i'), ('p', 'q')])
def test_every_released_no_and_every_blank(harvest, sale):
    rows = []
    for half in ('xs', 'panel'):
        s = _raw(sale, half)
        s = s[s.crop_code.notna()]
        assert not s.duplicated(['i', 'crop_code']).any()
        h = _raw(harvest, half)
        code = 'ag_p0c' if 'ag_p0c' in h else 'crop_code'
        h = h[h[code].notna()].assign(native=lambda d: d[code].map(format_id))
        h['crop_code'] = h[code].replace({100: 1, 21: 18} if harvest == 'p' else {})
        h['blank_plot'] = h.gardenid.map(format_id).isna() | h.plotid.map(format_id).isna()
        h['plot'] = h.gardenid.map(format_id) + '_' + h.plotid.map(format_id)
        h['no_unit'] = h[f'ag_{harvest}{"13" if harvest == "g" else "09"}b'].isna()
        rows.append(h.merge(s[['i', 'crop_code', f'ag_{sale}01', f'ag_{sale}02a', f'ag_{sale}03']],
                            on=['i', 'crop_code'], how='left')
                    [['i', 'crop_code', 'native', 'plot', 'blank_plot', 'no_unit',
                      f'ag_{sale}01', f'ag_{sale}02a', f'ag_{sale}03']]
                    .set_axis(['i', 'code', 'native', 'plot', 'blank_plot', 'no_unit',
                               'gate', 'q', 'v'], axis=1))
    raw = pd.concat(rows, ignore_index=True)
    assert not (raw.gate.eq(2) & (raw.q.notna() | raw.v.notna())).any()
    raw['one'] = raw.groupby(['i', 'code'])['plot'].transform('nunique').eq(1) & ~raw.blank_plot
    no = raw[raw.gate.eq(2) & raw.one & raw.no_unit].drop_duplicates(['i', 'native'])

    out = Country('Malawi').crop_production(waves=[WAVE]).reset_index()
    out = out[out.production_obs.str.startswith(f'reported:{harvest.upper()}:')]
    zero = out[out.Sale_gate.eq('no')]
    assert len(zero) == len(no) == SERVED[harvest.upper()]
    ids = Country('Malawi').updated_ids.get(WAVE, {})
    expected = set(zip(no.i.map(lambda x: ids.get(x, x)), 'reported:' + harvest.upper() + ':' + no.native))
    assert set(zip(zero.i, zero.production_obs)) == expected
    assert zero.Quantity_sold.eq(0).all() and zero.Value_sold.eq(0).all()
    assert zero.Sale_coverage.eq('blank').all()
    assert zero[['Unit_sold', 'Condition_sold', 'Derivation', 'Quantity_sold_kg']].isna().all(axis=None)
    # No row whose crop was asked and not answered holds anything.
    blank = raw[raw.gate.isna() | (raw.gate.eq(1) & raw.q.isna() & raw.v.isna())]
    held = set(zip(out.i[out.Sale_gate.notna()], out.production_obs[out.Sale_gate.notna()]))
    assert len(blank) and not held & set(zip(
        blank.i.map(lambda x: ids.get(x, x)), 'reported:' + harvest.upper() + ':' + blank.native))
