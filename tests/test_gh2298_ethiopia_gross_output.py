"""Ethiopia's gross-output report (issue 2298; rulings of 2026-12-23).

1. The check uses household-crops *not known unfinished*, never "finished".
2. 2011-12 is not checked: a consumption share is not a gross output.
3. 2013-14 and 2015-16 are left out for now: their uses include planned ones.

A report: every household-crop has a status, the ones that cannot be compared are
counted by reason, and no count is a verdict.
"""
import json
import warnings
from collections import Counter

import numpy as np
import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from lsms_library import ethiopia_gross_output as G

W2, W3, W4, W5 = '2013-14', '2015-16', '2018-19', '2021-22'
FACTORS = pd.DataFrame(
    [(w, 'Maize', 'Esir', 12.0) for w in (W4, W5)],
    columns=['t', 'j', 'u', 'KgFactor']).set_index(['t', 'j', 'u'])


class FakeEthiopia:
    name = 'Ethiopia'
    updated_ids: dict = {}

    def __init__(self, *args, **kwargs):
        pass

    def _unit_kg_factors(self):
        return {'Quintal': 100.0}


def use(i, q, u='Kg', *, j='Maize', t=W5, use='consumed', response='reported', kg=None,
        source=None, value=None, vsource='none', obs='a', caution=None):
    return dict(t=t, i=i, j=j, production_obs=obs, use=use, Quantity=q, u=u, Quantity_kg=kg,
                KgSource=source, Value=value, ValuationSource=vsource, Response=response,
                valuation_caution=caution)


def harvest(i, q, u='Kg', *, j='Maize', t=W5, plot='1_1_1', obs='1'):
    return dict(t=t, i=i, plot_id=plot, j=j, u=u, production_obs=obs, Quantity=q)


def run(monkeypatch, uses, crops, *, unfinished=(), blank=(), not_harvested=(), lines=None,
        quantity=None, shipped=None, valued_with=None, frame=False, condition=None):
    """The report on synthetic frames.  Section 9 is one line per harvest row, plus
    *blank* (harvested, no quantity) and *not_harvested* keys."""
    import lsms_library.country as country
    monkeypatch.setattr(country, 'Country', FakeEthiopia)
    keys = ['t', 'i', 'j']
    s9 = pd.DataFrame(
        [dict(t=r['t'], i=r['i'], j=r['j'], q=pd.notna(r['Quantity']), b=False, n=False,
              a=0.0 if pd.isna(r['Quantity']) else r['Quantity'])
         for r in crops if r['plot_id'] != 'Farm-level']
        + [dict(zip(keys, k), q=False, b=True, n=False) for k in blank]
        + [dict(zip(keys, k), q=False, b=False, n=True) for k in not_harvested],
        columns=[*keys, 'q', 'b', 'n', 'a']).fillna({'a': 0.0})
    s9 = s9.assign(u=[tuple(k) in set(unfinished) for k in s9[keys].to_numpy()])
    g = s9.groupby(keys)
    table = pd.DataFrame({
        'lines': g.size(), 'fields_not_harvested': g['n'].sum().astype(int),
        'lines_with_quantity': g['q'].sum().astype(int), 'quantity': g['a'].sum().astype(float),
        'lines_harvested_without_quantity': g['b'].sum().astype(int), 'unfinished': g['u'].any()})
    state = pd.Series([(condition or {}).get(i, 'threshed') for i in
                       table.index.get_level_values('i')], index=table.index)
    table = table.assign(harvest_condition=state, state_unconverted=state.isin(['cut', 'unthreshed']))
    if lines is not None:
        table['lines_with_quantity'] = lines
    if quantity is not None:
        table['quantity'] = quantity
    asked = []
    monkeypatch.setattr(G, '_section9', lambda c, waves: asked.append(list(waves)) or table[
        table.index.get_level_values('t').isin(waves)])
    cd = pd.DataFrame(uses)
    for col in ('Quantity', 'Quantity_kg', 'Value'):
        cd[col] = pd.to_numeric(cd[col]).astype('Float64')
    cd = cd.set_index(['t', 'i', 'j', 'production_obs', 'use'])
    if valued_with is not None:                             # as the valuation records it
        valued_with = {'table_digest': V.factor_table_digest(
            FACTORS if shipped is None else shipped, 'Ethiopia'), **valued_with}
    cd.attrs[V.ATTRS_KEY] = {'Ethiopia': {'shipped_factors': valued_with or 'not passed'}}
    cp = pd.DataFrame(crops)
    cp['Quantity'] = pd.to_numeric(cp['Quantity']).astype('Float64')
    cp = cp.set_index(['t', 'i', 'plot_id', 'j', 'u', 'production_obs'])
    if frame:
        return cd, cp
    out = G.household_crop_check(cd, cp, shipped_factors=shipped)
    json.dumps(out.attrs)                                   # parquet-safe
    return out


def one(out, i, t=W5, j='Maize'):
    return out.loc[(t, i, j)]


def test_uses_in_the_harvests_own_unit_are_compared_without_a_conversion(monkeypatch):
    out = run(monkeypatch,
              [use('kg', 30.0, kg=30.0, source='metric'),
               use('kg', 50.0, use='stored', kg=50.0, source='metric'),
               use('es', 2.0, 'Esir', source='none'), use('es', 3.0, 'Esir', obs='b')],
              [harvest('kg', 60.0), harvest('kg', 40.0, plot='1_1_2'), harvest('es', 4.0, 'Esir')])
    a, b = one(out, 'kg'), one(out, 'es')
    assert (a['status'], a['basis'], a['harvest'], a['uses'], a['unit']) == (
        'compared', 'recorded_kg', 100.0, 80.0, 'Kg')
    assert (a['uses_minus_harvest'], a['uses_over_harvest']) == (-20.0, 0.8)
    assert (b['basis'], b['harvest'], b['uses'], b['unit']) == ('same_unit', 4.0, 5.0, 'Esir')
    assert pd.isna(b['harvest_layer']) and pd.isna(b['use_layer'])
    assert a['population'] == 'not known unfinished'
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]
    assert rec['compared']['uses_less'] == 1 and rec['compared']['uses_more'] == 1


def test_nothing_is_ever_called_finished(monkeypatch):
    out = run(monkeypatch, [use('a', 1.0), use('b', 1.0)], [harvest('a', 1.0), harvest('b', 1.0)],
              unfinished=[(W5, 'b', 'Maize')])
    assert set(out['population']) == {'not known unfinished', 'known unfinished'}
    assert not {'finished', 'agrees', 'matches'} & (set(out['population']) | set(out['status'])
                                                    | set(out.columns))


def test_a_conversion_is_named_by_the_weakest_factor(monkeypatch):
    offered = {'rows_served': 1}
    out = run(monkeypatch,
              [use('s', 24.0, kg=24.0, source='metric'),
               use('m', 2.0, 'Quintal', kg=200.0, source='metric'),
               use('p', 5.0, 'Tasa', kg=4.0, source='price_implied'),
               use('p', 1.0, use='stored', kg=1.0, source='metric')],
              [harvest('s', 2.0, 'Esir'), harvest('m', 250.0), harvest('p', 1.0, 'Esir')],
              shipped=FACTORS, valued_with=offered)
    s, m, p = one(out, 's'), one(out, 'm'), one(out, 'p')
    assert (s['basis'], s['harvest'], s['uses'], s['unit']) == ('shipped', 24.0, 24.0, 'Kg')
    assert (s['harvest_layer'], s['use_layer']) == ('shipped', 'metric')
    assert (m['basis'], m['harvest'], m['uses']) == ('stated_mass', 250.0, 200.0)
    assert (p['basis'], p['harvest_layer'], p['use_layer'], p['harvest'], p['uses']) == (
        'price_implied', 'shipped', 'price_implied', 12.0, 5.0)
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]
    assert {b: r['household_crops'] for b, r in rec['by_basis'].items()} == {
        'recorded_kg': 0, 'same_unit': 0, 'stated_mass': 1, 'shipped': 1, 'price_implied': 1}
    assert rec['layers'] == {'metric / metric': 1, 'shipped / metric': 1,
                             'shipped / price_implied': 1}


def test_a_farm_level_row_is_not_part_of_the_harvest(monkeypatch):
    out = run(monkeypatch, [use('a', 10.0, kg=10.0, source='metric')],
              [harvest('a', 10.0),
               harvest('a', 5.0, plot='Farm-level', obs='reported:s11:1:1')])
    assert one(out, 'a')['status'] == 'compared' and one(out, 'a')['harvest'] == 10.0


def test_a_table_repeating_the_stated_weight_is_not_what_a_comparison_rests_on(monkeypatch):
    table = pd.DataFrame([(W5, 'Maize', 'Quintal', 100.0), (W5, 'Teff', 'Quintal', 90.0)],
                         columns=['t', 'j', 'u', 'KgFactor']).set_index(['t', 'j', 'u'])
    out = run(monkeypatch, [use('a', 100.0, kg=100.0, source='metric'),
                            use('b', 1.0, 'Quintal', kg=100.0, source='shipped'),
                            use('c', 90.0, j='Teff', kg=90.0, source='metric')],
              [harvest('a', 1.0, 'Quintal'), harvest('b', 100.0),
               harvest('c', 1.0, 'Quintal', j='Teff')], shipped=table,
              valued_with={'rows_served': 1})
    assert [one(out, 'a')['basis'], one(out, 'b')['basis'], one(out, 'c', j='Teff')['basis']] == [
        'stated_mass', 'stated_mass', 'shipped']
    assert (out['uses_over_harvest'] == 1).all()


def test_a_harvest_takes_a_price_implied_weight_from_the_sales(monkeypatch):
    """Ten sales at 10 a kilogram and ten at 20 a Tasa make a Tasa 2 kg."""
    sales = [use(f's{k}', 1.0, 'Kg', use='sold', kg=1.0, source='metric', value=10.0,
                 vsource='reported') for k in range(10)]
    sales += [use(f't{k}', 1.0, 'Tasa', use='sold', source='none', value=20.0,
                  vsource='reported') for k in range(10)]
    out = run(monkeypatch, [*sales, use('a', 5.0, kg=5.0, source='metric')],
              [harvest('a', 3.0, 'Tasa')])
    got = one(out, 'a')
    assert (got['basis'], got['harvest_layer'], got['harvest'], got['uses']) == (
        'price_implied', 'price_implied', 6.0, 5.0)


def test_every_household_crop_that_cannot_be_compared_has_one_reason(monkeypatch):
    out = run(monkeypatch,
              [use('ok', 1.0), use('unf', 1.0), use('no9', 1.0), use('none', 1.0),
               use('blank', 1.0), use('coded', 1.0),
               use('coded', np.nan, None, use='lost', response='coded'),
               use('unit', 1.0, 'Tasa'), use('other', 1.0, 'Other (Specify)')],
              [harvest('ok', 1.0), harvest('unf', 1.0), harvest('no11', 1.0),
               harvest('blank', 1.0), harvest('coded', 1.0), harvest('unit', 1.0),
               harvest('other', 1.0, 'Other (Specify)'),
               harvest('no9', np.nan, 'Unknown', plot='Farm-level', obs='reported:s11:1:1')],
              unfinished=[(W5, 'unf', 'Maize')], blank=[(W5, 'blank', 'Maize')],
              not_harvested=[(W5, 'none', 'Maize')])
    assert out['reason'].droplevel(['t', 'j']).dropna().to_dict() == {
        'unf': 'known_unfinished', 'no9': 'no_harvest_line', 'none': 'nothing_harvested',
        'no11': 'no_use_line', 'blank': 'harvest_amount_unknown', 'coded': 'use_amount_unknown',
        'unit': 'no_common_unit', 'other': 'no_common_unit'}
    assert (out['status'] == 'compared').sum() == 1
    bad = out[out['status'] != 'compared']
    assert bad[['harvest', 'uses', 'basis', 'uses_over_harvest']].isna().all().all()
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]
    assert sum(rec['not_comparable'].values()) + rec['compared']['household_crops'] == 9
    assert rec['household_crops'] == 9
    assert set(rec['not_comparable']) == set(G.NOT_COMPARABLE_REASONS)


@pytest.mark.parametrize('response', V.UNKNOWN_RESPONSES)
def test_an_unknown_use_makes_the_sum_unknown(monkeypatch, response):
    out = run(monkeypatch, [use('a', 1.0), use('a', np.nan, None, use='lost', response=response)],
              [harvest('a', 1.0)])
    assert one(out, 'a')['reason'] == 'use_amount_unknown'


def test_a_share_row_is_no_use_even_when_blank(monkeypatch):
    """Issue 2125: a share_* row is a proportion.  A blank one does not make the uses unknown."""
    uses = [use('h1', 6.0), use('h1', None, None, use='share_consumed', response='blank'),
            use('h1', None, None, use='share_sold')]
    got = one(run(monkeypatch, uses, [harvest('h1', 10.0)]), 'h1')
    assert (got['status'], got['uses'], got['uses_positive']) == (G.COMPARED, 6.0, 1)


@pytest.mark.parametrize('differs', [{'lines': 2}, {'quantity': 3.0},
                                     {'quantity': 1.2}])
def test_a_flag_or_line_that_does_not_join_is_counted_not_passed_over(monkeypatch, differs):
    out = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], **differs)
    assert one(out, 'a')['reason'] == 'harvest_lines_do_not_match'


def test_nothing_harvested_with_a_use_is_counted(monkeypatch):
    out = run(monkeypatch, [use('a', 1.0), use('b', 0.0)], [harvest('c', 1.0)],
              not_harvested=[(W5, 'a', 'Maize'), (W5, 'b', 'Maize')])
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]
    assert (rec['not_comparable']['nothing_harvested'], rec['nothing_harvested_with_uses']) == (2, 1)


def test_the_32_bit_gram_is_the_stated_gram(monkeypatch):
    """The World Bank tables' gram is 0.0010000000475 kg.  1 kg harvested and twice
    500 g used are the same amount, by the unit's own weight; 1.005 kg is not."""
    gram = float(np.float32(0.001))
    assert gram != 0.001
    table = pd.DataFrame([(W5, 'Maize', 'Gram', gram)],
                         columns=['t', 'j', 'u', 'KgFactor']).set_index(['t', 'j', 'u'])
    out = run(monkeypatch, [use(i, q, 'Gram', kg=q * gram, source='shipped', obs=o)
                            for i, q, o in (('a', 500.0, 'a'), ('a', 500.0, 'b'),
                                            ('b', 1005.0, 'a'))],
              [harvest('a', 1.0), harvest('b', 1.0)], shipped=table, valued_with={})
    assert set(out['basis']) == {'stated_mass'}
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]['by_basis']['stated_mass']
    assert (rec['uses_equal'], rec['uses_more'], rec['uses_less']) == (1, 1, 0)


def test_a_sale_site_q_flags_gives_the_harvest_no_weight(monkeypatch):
    """Twenty Tasa sold at 20 and twenty at 40, a median of 30; a kilogram at 10: 3 kg.
    The 1,000 Tasa sold at 100 each are flagged, or the median would be 40."""
    sales = [use(f's{k}', 1.0, use='sold', kg=1.0, source='metric', value=10.0,
                 vsource='reported') for k in range(10)]
    sales += [use(f't{k}', 1.0, 'Tasa', use='sold', source='none', value=20.0 + 20.0 * (k % 2),
                  vsource='reported') for k in range(40)]
    sales += [use('big', 1000.0, 'Tasa', use='sold', source='none', value=100000.0,
                  vsource='reported')]
    out = run(monkeypatch, [*sales, use('a', 5.0, kg=5.0, source='metric')],
              [harvest('a', 3.0, 'Tasa')])
    assert one(out, 'a')['harvest'] == pytest.approx(9.0)


def test_a_sale_whose_price_was_left_out_gives_the_harvest_no_weight(monkeypatch):
    """A kilogram at 10.  Six Tasa at 20 and six at 40, a median of 30 (3 kg); with the
    six at 40 left out by the valuation, 20 (2 kg), as the uses were weighed."""
    def harvest_of(caution):
        sales = [use(f's{k}', 1.0, use='sold', kg=1.0, source='metric', value=10.0,
                     vsource='reported') for k in range(10)]
        sales += [use(f't{k}', 1.0, 'Tasa', use='sold', source='none',
                      value=20.0 + 20.0 * (k % 2), vsource='reported',
                      caution=caution if k % 2 else None) for k in range(12)]
        return one(run(monkeypatch, [*sales, use('a', 5.0, kg=5.0, source='metric')],
                       [harvest('a', 3.0, 'Tasa')]), 'a')['harvest']
    assert harvest_of('sale_price_not_compared') == pytest.approx(9.0)
    assert harvest_of('sale_price_implausibly_high') == pytest.approx(6.0)


def test_a_value_the_valuation_filled_does_not_hide_a_flagged_sale(monkeypatch):
    """The 50 Tasa sold at 2,000 each are flagged against the values recorded (90% of
    them at most 40), not against thirty filled values of 5,000: 3 kg, not 4.  The
    valuation fills no sale today, and the screen judges sales by themselves."""
    rows = [use(f's{k}', 1.0, use='sold', kg=1.0, source='metric', value=10.0,
                vsource='reported') for k in range(10)]
    rows += [use(f't{k}', 1.0, 'Tasa', use='sold', source='none', value=20.0 + 20.0 * (k % 2),
                 vsource='reported') for k in range(40)]
    rows += [use('big', 50.0, 'Tasa', use='sold', source='none', value=100000.0,
                 vsource='reported')]
    rows += [use(f'f{k}', np.nan, 'Tasa', use='sold', source='none', value=5000.0,
                 vsource='sale_price') for k in range(30)]
    out = run(monkeypatch, [*rows, use('a', 5.0, kg=5.0, source='metric')],
              [harvest('a', 3.0, 'Tasa')])
    assert one(out, 'a')['harvest'] == pytest.approx(9.0)


def test_amounts_two_parts_in_a_million_apart_differ(monkeypatch):
    """The closest unequal pair in the data is 1.7 parts in a million apart; the World
    Bank tables' rounding is 5 in 10^8."""
    out = run(monkeypatch, [use('a', 1.0000017), use('b', 1.0 + 5e-8)],
              [harvest('a', 1.0), harvest('b', 1.0)])
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]['by_basis']['recorded_kg']
    assert (rec['uses_equal'], rec['uses_more']) == (1, 1)


def test_an_amount_site_q_flags_is_counted_and_kept(monkeypatch):
    out = run(monkeypatch, [*(use(f'o{k}', 1.0) for k in range(40)), use('a', 5000.0)],
              [harvest('a', 5000.0)])
    got = one(out, 'a')
    assert (got['status'], got['uses'], got['flagged_amounts']) == ('compared', 5000.0, 1)


def test_a_harvest_measured_cut_or_unthreshed_is_not_compared(monkeypatch):
    """Section 11 records no condition and no conversion between conditions is held."""
    states = {'a': 'cut', 'b': 'unthreshed', 'c': 'picked', 'd': 'not recorded', 'z': 'cut'}
    out = run(monkeypatch, [*(use(i, 1.0) for i in 'abcd'), use('z', 0.0)],
              [harvest(i, 1.0) for i in 'abcdz'], condition=states)
    assert out['reason'].droplevel(['t', 'j']).dropna().to_dict() == dict.fromkeys(
        'abz', 'harvest_state_unconverted')              # z: with nothing used either
    assert out['harvest_condition'].droplevel(['t', 'j']).to_dict() == states
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]['by_harvest_condition']
    assert {k: v['household_crops'] for k, v in rec.items()} == {
        'picked': 1, 'not recorded': 1}


def test_section_9_is_read_once_per_line_and_keyed_as_served(monkeypatch):
    """Repeat records drop, codes sharing a label fold, ids are walked, any field's
    answer marks the crop, and conditions are read off harvested fields only."""
    import lsms_library.local_tools as tools
    raw = pd.DataFrame(
        # household, code, harvested, quantity, reason, condition, line
        [(7, 2, 1, 5.0, np.nan, 4, 1), (7, 2, 1, 5.0, np.nan, 4, 1),
         (7, 2, 1, 6.0, 1, 4, 2), (7, 2, 2, np.nan, np.nan, 3, 3),
         (8, 56, 1, 1.0, 2, 4, 1), (8, 69, 1, np.nan, 1, np.nan, 2), (8, 69, 1, 2.0, 2, 3, 3)],
        columns=['household_id', 's9q00b', 's9q04', 's9q05a', 's9q12g', 's9q07', 'line']).assign(
            s9q07_os='')
    monkeypatch.setattr(tools, 'get_dataframe', lambda *a, **k: raw)
    monkeypatch.setattr(tools, 'get_formatting_functions', lambda *a, **k: {
        '_eth_crop_label_map_for_wave': lambda w: {2: 'Maize', 56: 'Greens', 69: 'Greens'}})
    country = FakeEthiopia()
    country.updated_ids = {W5: {'8': 'old'}}
    got = G._section9(country, [W5])
    assert list(got.index) == [(W5, '7', 'Maize'), (W5, 'old', 'Greens')]
    a, b = got.iloc[0], got.iloc[1]
    assert (a['lines'], a['fields_not_harvested'], a['lines_with_quantity']) == (3, 1, 2)
    assert (a['unfinished'], a['harvest_condition'], a['state_unconverted']) == (
        True, 'threshed', False)
    assert (b['lines'], b['lines_harvested_without_quantity'], b['unfinished']) == (3, 1, True)
    assert (b['harvest_condition'], b['state_unconverted']) == ('several', True)


def _section9_of(monkeypatch, wave, rows, columns):
    import lsms_library.local_tools as tools
    raw = pd.DataFrame(rows, columns=['household_id', *columns])
    for column in ('s9q12', 's9q12g', 's9q12_os', 's9q14_os', 's9q07_os'):
        if column not in raw:
            raw[column] = '' if column.endswith('_os') else np.nan
    raw = raw.assign(s9q00b=2, s9q04=1, s9q05a=1.0, **({} if 's9q07' in raw else {'s9q07': 5}))
    monkeypatch.setattr(tools, 'get_dataframe', lambda *a, **k: raw)
    monkeypatch.setattr(tools, 'get_formatting_functions', lambda *a, **k: {
        '_eth_crop_label_map_for_wave': lambda w: {2: 'Maize'}})
    return G._section9(FakeEthiopia(), [wave]).droplevel(['t', 'j'])


def test_the_write_in_not_finished_is_the_answer_not_finished(monkeypatch):
    """2018-19: exactly this text counts beside either reason, too little harvested (8
    lines) or damage (10 lines).  No part of it, no longer text, and no other column."""
    same = 'NOT READY/NOT FINISHED'
    got = _section9_of(monkeypatch, W4, [
        (1, 8, same, '', ''), (2, 8, 'FROST', '', ''), (3, 7, '', '', ''),
        (4, np.nan, '', same, ''), (5, 8, 'Not harvested', '', ''),
        (6, 8, 'NOT READY', '', ''), (7, np.nan, '', same + ' BECAUSE OF FROST', ''),
        (8, np.nan, '', '', same)],
        ['s9q12', 's9q12_os', 's9q14_os', 's9q07_os'])['unfinished']
    assert got[got].index.tolist() == ['1', '3', '4']


@pytest.mark.parametrize('wave', [W4, W5])
def test_a_harvest_still_on_the_field_is_known_unfinished(monkeypatch, wave):
    """Those texts beside the crop's condition, whole; not part of one, nor elsewhere.
    The 2021-22 file has a space after it."""
    texts = [*G.STILL_ON_THE_FIELD, 'Not harvested', 'Sold while in the field before harvested',
             G.STILL_ON_THE_FIELD[0] + ' or later', '', G.STILL_ON_THE_FIELD[0] + ' ']
    got = _section9_of(monkeypatch, wave, [
        *((k, x, '') for k, x in enumerate(texts)), (99, '', G.STILL_ON_THE_FIELD[0])],
        ['s9q07_os', 's9q14_os'])['unfinished']
    assert len(G.STILL_ON_THE_FIELD) == 3
    assert got[got].index.tolist() == ['0', '1', '2', '7']


@pytest.mark.parametrize('wave, column', [
    (W4, 's9q12_os'), (W4, 's9q14_os'), (W4, 's9q07_os'), (W5, 's9q07_os')])
def test_a_missing_write_in_column_is_an_error(monkeypatch, wave, column):
    """Skipped, it would put its unfinished harvests back in the comparison."""
    import lsms_library.local_tools as tools
    _section9_of(monkeypatch, wave, [(1, '')], ['s9q07_os'])
    raw = tools.get_dataframe().drop(columns=column)
    monkeypatch.setattr(tools, 'get_dataframe', lambda *a, **k: raw)
    with pytest.raises(KeyError, match=column):
        G._section9(FakeEthiopia(), [wave])


def test_a_listed_condition_written_in_words_is_that_condition(monkeypatch):
    cut, piled = 'CUT (BUT NOT YET PILED)', 'PILED/UNSHELLED/NOT YET THRESHED'
    got = _section9_of(monkeypatch, W4, [
        (1, 5, cut), (2, 5, piled), (3, 5, 'Consumed/Sold'), (4, 4, cut), (5, 5, 'CUT'),
        (6, 5, 'SHELLED/THRESHED')], ['s9q07', 's9q07_os'])
    assert got['harvest_condition'].tolist() == [
        'cut', 'unthreshed', 'other', 'threshed', 'other', 'threshed']
    assert got['state_unconverted'].tolist() == [True, True, False, False, False, False]


def test_a_recorded_zero_is_an_amount_and_needs_no_unit(monkeypatch):
    out = run(monkeypatch,
              [use('a', 0.0, None, kg=0.0, source='zero'), use('b', 0.0, None, response='gate-no'),
               use('c', 2.0)],
              [harvest('a', 4.0, 'Esir'), harvest('b', 4.0), harvest('c', 0.0)])
    assert (one(out, 'a')['uses_over_harvest'], one(out, 'a')['basis']) == (0.0, 'same_unit')
    assert (one(out, 'b')['uses'], one(out, 'b')['status']) == (0.0, 'compared')
    assert pd.isna(one(out, 'c')['uses_over_harvest'])
    assert one(out, 'c')['uses_minus_harvest'] == 2.0


def test_the_other_waves_are_not_checked_and_say_why(monkeypatch):
    waves = ['2011-12', '2013-14', '2015-16']
    out = run(monkeypatch, [use('a', 1.0, t=w) for w in waves],
              [harvest('b', 1.0, t=w) for w in waves])
    assert len(out) == 6 and set(out['status']) == {'not checked'}
    assert out['population'].isna().all() and out['harvest'].isna().all()
    got = {w: set(out.loc[[w], 'reason']) for w in waves}
    assert got == {'2011-12': {'consumption_share_only'}, '2013-14': {'planned_uses'},
                   '2015-16': {'planned_uses'}}
    for w in waves:
        rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][w]
        assert rec['household_crops'] == 2 and rec['status'] == {'not checked': 2}
        assert rec['not_checked']['code'] in ('consumption_share_only', 'planned_uses')
        assert 'compared' not in rec
    assert set(G.CHECKED_WAVES) | set(G.UNCHECKED_WAVES) == {*waves, W4, W5}


def test_the_use_classes_are_gross_output_checks(monkeypatch):
    out = run(monkeypatch,
              [use('a', 1.0, kg=1.0, source='metric', value=5.0, vsource='median_sale_unit'),
               use('a', 2.0, use='stored', kg=2.0, source='metric')], [harvest('a', 3.0)])
    got = one(out, 'a')
    assert (got['value_class'], got['kg_class'], got['Value_known']) == ('partial', 'full', 5.0)
    assert (got['parts'], got['parts_valued'], got['parts_kg']) == (2, 1, 2)


def test_one_factor_table_or_none_on_both_sides(monkeypatch):
    uses, crops = [use('a', 1.0)], [harvest('a', 1.0)]
    with pytest.raises(V.GrossOutputCheckError, match='pass the same table'):
        run(monkeypatch, uses, crops, valued_with={'rows_served': 0})
    with pytest.raises(V.GrossOutputCheckError, match='does not say which.*value the frame again'):
        run(monkeypatch, uses, crops, shipped=FACTORS, valued_with={'table_digest': None})
    with pytest.raises(V.GrossOutputCheckError, match='valued without it'):
        run(monkeypatch, uses, crops, shipped=FACTORS)


@pytest.mark.parametrize('other', [
    FACTORS * 2, FACTORS.assign(KgFactor=[12.0, 12.5]), FACTORS.iloc[:1], FACTORS.iloc[:0],
    FACTORS.rename(index={'Esir': 'Tasa'}), FACTORS.assign(country='ethiopia'),
    FACTORS.assign(country='Mali')],
    ids=['doubled', 'one-changed', 'half', 'empty', 'another-unit', 'lower-case-country',
         'another-country'])
def test_another_factor_table_is_refused(monkeypatch, other):
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], frame=True, valued_with={})
    with pytest.raises(V.GrossOutputCheckError, match='not the table the uses were valued with'):
        G.household_crop_check(cd, cp, shipped_factors=other)


def test_a_table_the_valuation_leaves_out_is_not_the_real_one(monkeypatch):
    """``country='ethiopia'`` serves no row, so the digest must not read it as Ethiopia's."""
    lower = FACTORS.assign(country='ethiopia')
    assert V._scoped_shipped_factors(lower, 'Ethiopia')[0] is None
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], frame=True, valued_with={},
                 shipped=lower)
    with pytest.raises(V.GrossOutputCheckError, match='not the table the uses were valued with'):
        G.household_crop_check(cd, cp, shipped_factors=FACTORS)
    for table in (lower, lower.set_index('country', append=True), FACTORS.iloc[:0]):
        assert len(G.household_crop_check(cd, cp, shipped_factors=table)) == 1


def test_a_valued_wave_with_no_rows_records_the_digest():
    empty = pd.DataFrame(
        {'Quantity': pd.array([], dtype='Float64'), 'u': pd.array([], dtype='string'),
         'Response': pd.array([], dtype='string')},
        index=pd.MultiIndex.from_arrays([[]] * 5, names=['t', 'i', 'j', 'production_obs', 'use']))
    out = V.value_disposition(FakeEthiopia(), empty, shipped_factors=FACTORS)
    got = out.attrs[V.ATTRS_KEY]['Ethiopia']['shipped_factors']['table_digest']
    assert got == V.factor_table_digest(FACTORS, 'Ethiopia')


@pytest.mark.parametrize('same', [
    FACTORS, FACTORS.iloc[::-1], FACTORS.reset_index(),
    FACTORS.reset_index().assign(Source='x')[['u', 'KgFactor', 'Source', 'j', 't']],
    pd.concat([FACTORS.assign(country='Ethiopia'), (FACTORS * 9).assign(country='Mali')])],
    ids=['same', 'reordered', 'columns', 'with-source', 'keyed-on-country'])
def test_the_same_table_in_another_shape_is_accepted(monkeypatch, same):
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], frame=True, valued_with={})
    assert one(G.household_crop_check(cd, cp, shipped_factors=same), 'a')['status'] == 'compared'


@pytest.mark.parametrize('table', [None, FACTORS], ids=['no-table', 'table'])
def test_a_frame_that_lost_its_valuation_record_is_refused(monkeypatch, table):
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], frame=True,
                 valued_with=None if table is None else {})
    unlike = cd.copy()
    unlike.attrs = {}
    lost = pd.concat([cd, unlike.iloc[:0]])
    assert not lost.attrs
    with pytest.raises(V.GrossOutputCheckError, match='no valuation record'):
        G.household_crop_check(lost, cp, shipped_factors=table)


def test_a_frame_valued_with_a_holdout_is_refused(monkeypatch):
    """#2289: the withheld sales price no use, and would still weigh the harvest."""
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], frame=True)
    record = cd.attrs[V.ATTRS_KEY]['Ethiopia']
    record['holdout'] = {'households': 0}
    assert len(G.household_crop_check(cd, cp)) == 1
    record['holdout'] = {'households': 3, 'households_found': 0}
    with pytest.raises(V.GrossOutputCheckError, match='valued with holdout='):
        G.household_crop_check(cd, cp)


def test_a_frame_it_cannot_judge_is_refused(monkeypatch):
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 1.0)], frame=True)
    with pytest.raises(V.GrossOutputCheckError, match='valued frame'):
        G.household_crop_check(cd.drop(columns='ValuationSource'), cp)
    with pytest.raises(V.GrossOutputCheckError, match='no rows for'):
        G.household_crop_check(cd, cp.iloc[0:0])
    other = cd.rename(index={W5: '2025-26'}, level='t')
    with pytest.raises(V.GrossOutputCheckError, match='no ruling covers'):
        G.household_crop_check(other, cp)


def test_gross_output_check_carries_the_summary_and_leaves_mali_alone(monkeypatch):
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 2.0)], frame=True)
    with pytest.warns(V.GrossOutputNotBuiltWarning, match='household_crop_check'):
        out = V.gross_output_check(cd, cp)
    assert len(out) == 0
    assert out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]['compared']['uses_less'] == 1
    rec = out.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Ethiopia']
    assert rec['summary_missing'] is None and rec['waves_reported'] == [W4, W5]
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        bare = V.gross_output_check(cd)
    assert bare.attrs[V.GROSS_OUTPUT_ATTRS_KEY] == {}
    assert 'crop_production' in bare.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Ethiopia'][
        'summary_missing']


def test_another_countrys_rows_are_not_read(monkeypatch):
    """A Feature frame holds other countries' 2021-22 rows too, under the same crop."""
    cd, cp = run(monkeypatch, [use('a', 1.0)], [harvest('a', 2.0)], frame=True)
    both = [pd.concat({'Ethiopia': x, 'Mali': x}, names=['country']) for x in (cd, cp)]
    both[0].attrs = dict(cd.attrs)
    out = G.household_crop_check(*both)
    assert len(out) == 1
    assert (one(out, 'a')['harvest'], one(out, 'a')['uses']) == (2.0, 1.0)


def test_gross_output_check_hands_on_the_factor_table(monkeypatch):
    cd, cp = run(monkeypatch, [use('a', 12.0, kg=12.0, source='metric')],
                 [harvest('a', 1.0, 'Esir')], frame=True, valued_with={'rows_served': 0})
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        out = V.gross_output_check(cd, cp, shipped_factors=FACTORS)
    rec = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'][W5]
    assert rec['by_basis']['shipped']['household_crops'] == 1
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        out = V.gross_output_check(cd, cp)
    assert 'pass the same table' in out.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Ethiopia'][
        'summary_missing']


def _past_line(i, t=W2, *, obs='reported:s11:1:2', **answers):
    """An answered section 11 line. Amounts the test omits are explicit zeros."""
    rows = []
    for name in ('sold', 'seed', 'lost', 'stored'):
        amount = dict(q=0., kg=0., source='zero')
        amount.update(answers.get(name, {}))
        rows.append(dict(use(i, t=t, obs=obs, use=name, **amount),
                         use_timing='realised', Percent=np.nan))
    return rows


def _past_frames(monkeypatch, uses, crops, **kwargs):
    monkeypatch.setattr(V, '_extra_sale_donors', lambda *args: None)
    cd, cp = run(monkeypatch, uses, crops, frame=True, **kwargs)
    return cd.assign(v='v'), cp


def test_past_uses_exclude_plans_shares_other_periods_and_other_countries(monkeypatch):
    line = _past_line('a', sold=dict(q=2., kg=2., source='metric'),
                      seed=dict(q=1., u='Tasa', kg=3., source='survey_kg'),
                      lost=dict(q=1., kg=1., source='metric'),
                      stored=dict(q=0., response='gate-no'))
    for name in ('consumed', 'given', 'input_repayment', 'animal_feed', 'share_sold'):
        line.append(dict(use('a', 1000., t=W2, use=name, obs='reported:s11:1:2'),
                         use_timing='realised-or-planned'))
    line.append(dict(use('a', 999., t=W2, use='stored', obs='reported:s12:1:2'),
                     use_timing='realised'))
    cd, cp = _past_frames(monkeypatch, line, [harvest('a', 8., t=W2)])
    pooled = [pd.concat({'Ethiopia': x, 'Mali': x}, names=['country']) for x in (cd, cp)]
    pooled[0].attrs = dict(cd.attrs)
    got = G.past_use_comparison(*pooled)
    assert len(got) == 1
    a = one(got, 'a', W2)
    assert (a['harvest'], a['past_uses'], a['unit'], a['basis']) == (8., 6., 'Kg', 'survey_kg')
    assert (a['past_uses_minus_harvest'], a['past_uses_over_harvest']) == (-2., .75)
    assert (a['past_use_layer'], a['past_parts'], a['past_parts_kg']) == ('survey_kg', 3, 3)
    assert (a['past_value_class'], a['past_kg_class']) == ('none', 'full')
    record = got.attrs[G.PAST_USE_ATTRS_KEY]['Ethiopia'][W2]
    assert record['excluded'] == dict(section_12=1, section_11_shares=1,
                                      other_section_11_amounts=4)
    assert record['compared']['past_uses_less'] == 1
    assert one(G.household_crop_check(cd, cp), 'a', W2)['reason'] == 'planned_uses'


@pytest.mark.parametrize('answer', [
    dict(Quantity=np.nan, Quantity_kg=np.nan, Percent=10.),  # percentage only
    dict(Quantity=1., Response='contradicts-gate'),
    dict(Quantity=np.nan, Response='blank'),
    dict(Quantity=np.nan, Response='coded'),
    dict(Quantity=np.nan, Response='gate-yes-blank'),
    dict(Quantity=999., use_timing='realised-or-planned'),
])
def test_a_partial_past_subtotal_is_never_compared(monkeypatch, answer):
    rows = _past_line('a', W3)
    rows[2].update(answer)
    rows += _past_line('a', W3, obs='reported:s11:1:2:#2', seed=dict(q=1., kg=1., source='metric'))
    got = G.past_use_comparison(*_past_frames(monkeypatch, rows, [harvest('a', 7., t=W3)]))
    a = one(got, 'a', W3)
    assert a['reason'] == 'use_amount_unknown'
    assert pd.isna(a['past_uses']) and pd.isna(a['past_uses_over_harvest'])


@pytest.mark.parametrize('answer,reason', [
    (dict(Quantity=0., Quantity_kg=5., KgSource='survey_kg'), 'use_zero_kg_positive'),
    (dict(Quantity=0., Percent=10.), 'loss_zero_percent_positive'),
    (dict(Quantity=1., Quantity_kg=2., KgSource='survey_kg'), 'use_weight_conflict'),
    (dict(Quantity=1., u='Quintal', Quantity_kg=99., KgSource='survey_kg'),
     'use_weight_conflict'),
])
def test_past_comparison_names_a_conflict_even_with_a_common_unit(monkeypatch, answer, reason):
    rows = _past_line('a')
    rows[2].update(answer)
    rows += _past_line('a', obs='reported:s11:1:2:#2')
    crop = harvest('a', 1., answer.get('u', 'Kg'), t=W2)
    cd, cp = _past_frames(monkeypatch, rows, [crop])
    before = cd.copy()
    a = one(G.past_use_comparison(cd, cp), 'a', W2)
    assert a['reason'] == reason
    assert pd.isna(a['harvest']) and pd.isna(a['past_uses'])
    assert cd.equals(before)


def test_past_uses_keep_gated_zeros_and_refuse_duplicates_or_inconsistent_inputs(monkeypatch):
    rows = _past_line('a', W2, sold=dict(response='gate-no'), stored=dict(response='gate-no'))
    cd, cp = _past_frames(monkeypatch, rows, [harvest('a', 4., t=W2)])
    assert one(G.past_use_comparison(cd, cp), 'a', W2)['past_uses'] == 0.
    with pytest.raises(V.GrossOutputCheckError, match='twice'):
        G.past_use_comparison(pd.concat([cd, cd]), cp)
    with pytest.raises(V.GrossOutputCheckError, match='past_use_comparison: shipped_factors='):
        G.past_use_comparison(cd, cp, shipped_factors=FACTORS)
    with pytest.raises(V.GrossOutputCheckError, match='no crop_production'):
        G.past_use_comparison(cd, cp.iloc[:0])
    cd.attrs[V.ATTRS_KEY]['Ethiopia']['holdout'] = {'households': 1}
    with pytest.raises(V.GrossOutputCheckError, match='holdout'):
        G.past_use_comparison(cd, cp)


def test_past_use_comparison_needs_the_full_set_of_potential_sales(monkeypatch):
    rows = _past_line('a') + _past_line('b')
    cd, cp = _past_frames(monkeypatch, rows, [harvest('a', 4., t=W2)])
    cd.attrs[V.ATTRS_KEY]['Ethiopia']['waves'] = {W2: {'rows': {'reported': len(rows)}}}
    with pytest.raises(V.GrossOutputCheckError, match='whole valued frame'):
        G.past_use_comparison(cd.iloc[:4], cp)
    with pytest.raises(V.GrossOutputCheckError, match='Percent'):
        G.past_use_comparison(cd.drop(columns='Percent'), cp)
    cd.attrs = {}
    with pytest.raises(V.GrossOutputCheckError, match='valuation record'):
        G.past_use_comparison(cd, cp)


def test_past_use_comparison_accepts_only_the_two_partly_planned_waves(monkeypatch):
    cd, cp = _past_frames(monkeypatch, _past_line('a', W5), [harvest('a', 10., t=W5)])
    out = G.past_use_comparison(cd, cp)
    assert out.empty and list(out.index.names) == ['t', 'i', 'j']
    assert 'past_uses' in out and out.attrs[G.PAST_USE_ATTRS_KEY]['Ethiopia'] == {}


def test_past_prices_need_the_original_cluster_and_birr(monkeypatch):
    rows = _past_line('a', sold=dict(q=2., value=50., vsource='reported'))
    cd, cp = _past_frames(monkeypatch, rows, [harvest('a', 7., t=W2)])
    cd.attrs[V.ATTRS_KEY]['Ethiopia']['waves'] = {W2: {'value': {'reported': 50.}}}
    target = G.past_use_comparison(cd, cp)
    with pytest.raises(V.GrossOutputCheckError, match='market='):
        G.past_use_comparison(cd.rename(columns={'v': 'm'}), cp)

    def labelled(token, level):
        labelled = cd.assign(currency=token)
        return labelled.set_index('currency', append=True) if level else labelled

    for level in (False, True):
        assert G.past_use_comparison(labelled('ETB', level), cp).equals(target)
        # A pooled frame can have lost the conversion attribute.
        with pytest.raises(V.GrossOutputCheckError, match='ETB'):
            G.past_use_comparison(labelled('PPP-2017', level), cp)
    converted = cd.copy()
    converted.attrs['conversion'] = {'to': 'PPP-2017'}
    with pytest.raises(V.GrossOutputCheckError, match='numeraire='):
        G.past_use_comparison(converted, cp)
    with pytest.raises(V.GrossOutputCheckError, match='ETB'):
        G.past_use_comparison(cd.assign(Value=cd.Value / 10), cp)


@pytest.mark.parametrize('wave', [W2, W3])
def test_either_past_reason_counts_after_the_full_repeat_rule(monkeypatch, wave):
    import lsms_library.local_tools as tools
    raw = pd.DataFrame([(1, 1, 7., 7, 1, 1), (1, 1, 7., 7, 1, 1),
                        (2, 1, 8., 1, 7, 4), (3, 1, 9., 1, 2, 3)],
                       columns=['household_id2', 'ph_s9q03', 'ph_s9q04_a',
                                'ph_s9q10_a', 'ph_s9q10_b', 'ph_s9q06']).assign(crop_code=2)
    raw = raw.assign(ph_s9q06_other='', ph_s9qo6_other='', ph_s9q10_a_other='')
    monkeypatch.setattr(tools, 'get_dataframe', lambda *a, **k: raw)
    monkeypatch.setattr(tools, 'get_formatting_functions', lambda *a, **k: {
        '_eth_crop_label_map_for_wave': lambda w: {2: 'Maize'}})
    got = G._section9(FakeEthiopia(), [wave])
    assert got['unfinished'].tolist() == [True, True, False]
    assert got['state_unconverted'].tolist() == [False, False, True]
    assert got['lines'].tolist() == [1, 1, 1]


def test_past_harvest_reads_only_whole_listed_answers_and_keeps_amounts(monkeypatch):
    import lsms_library.local_tools as tools
    ready = G.CHECKED_WAVES[W4]['write_in']['s9q12_os'][0]
    unthreshed = next(k for k, v in G.CONDITION_WRITE_INS.items() if v == 'unthreshed')
    raw = pd.DataFrame(dict(
        household_id2=range(1, 6), crop_code=2, ph_s9q03=[1, 1, np.nan, np.nan, 2],
        ph_s9q04_a=[2., 2., 2., np.nan, 2.], ph_s9q10_a=8, ph_s9q10_b=1, ph_s9q06=5,
        ph_s9q10_a_other=[ready, '', ready + '?', '', ''],
        ph_s9q06_other=['', unthreshed, unthreshed + '?', '', '']))
    monkeypatch.setattr(tools, 'get_dataframe', lambda *a, **k: raw)
    monkeypatch.setattr(tools, 'get_formatting_functions', lambda *a, **k: {
        '_eth_crop_label_map_for_wave': lambda w: {2: 'Maize'}})
    s9 = G._section9(FakeEthiopia(), [W2])
    rows = [r for i in range(1, 6) for r in _past_line(str(i))]
    cd, cp = _past_frames(monkeypatch, rows, [harvest(str(i), 2., t=W2) for i in (1, 2, 3, 5)])
    monkeypatch.setattr(G, '_section9', lambda *args: s9)
    got = G.past_use_comparison(cd, cp)
    assert got.reason.dropna().tolist() == ['known_unfinished', 'harvest_state_unconverted',
                                            'harvest_amount_unknown', 'harvest_gate_conflict']
    assert one(got, '3', W2)['harvest'] == 2.


def test_past_harvest_prices_count_only_eligible_section_12_sales_once(monkeypatch):
    # The ten 10-Birr per kg donors come from production. The disposition
    # copies and unattached section 12 sales should not change that price.
    rows = _past_line('a', W3, seed=dict(q=5., kg=5., source='metric'))
    for k in range(10):
        rows += _past_line(f's{k}', W3, sold=dict(
            q=1., u='Tasa', kg=np.nan, source='none', value=20., vsource='reported'))
    for k in range(20):
        rows.append(dict(use(f'c{k}', 1., t=W3, use='sold', kg=1., source='metric',
                             value=50., vsource='reported', obs='reported:s12:1:2'),
                         use_timing='realised'))
    cd, cp = _past_frames(monkeypatch, rows, [harvest('a', 3., 'Tasa', t=W3)])
    extra = dict(t=[W3] * 12, i=[f'c{k}' for k in range(12)], crop=['Maize'] * 12,
                 u=['Kg'] * 12, Quantity=[1.] * 12, Value=[10.] * 10 + [50., 2000.],
                 v=['v'] * 12, state=['NA'] * 12,
                 flagged=np.array([False] * 10 + [True, False]))
    monkeypatch.setattr(V, '_extra_sale_donors', lambda *args: extra)
    donors = G._past_sale_donors(FakeEthiopia(), cd.reset_index())
    assert donors.groupby('u').size().to_dict() == {'Kg': 10, 'Tasa': 10}
    got = G.past_use_comparison(cd, cp)
    assert len(got) == 11     # section 12 households alone add no household-crop
    a = one(got, 'a', W3)
    assert (a['harvest_layer'], a['harvest'], a['past_uses']) == ('price_implied', 6., 5.)


def _ethiopia(shipped):
    import lsms_library as ll
    from lsms_library.local_tools import get_formatting_functions
    from lsms_library.paths import countries_root
    c = ll.Country('Ethiopia')
    table = None
    if shipped:
        eth = get_formatting_functions(countries_root() / 'Ethiopia' / '_' / 'ethiopia.py', 'eth')
        table = eth['crop_conversion_factors'](by_code=False)
    kwargs = {} if table is None else {'shipped_factors': table}
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        cd = c.crop_disposition(valuation='sale_price', **kwargs)
        return cd, c.crop_production(), table


# nightly: the held-data tests a second time, with the shipped factor table
# passed (one more valued Ethiopia crop_disposition, about 70 s).  'no-table',
# the default call, stays per pull request; what a passed table changes is
# tested on invented rows above (the `shipped=` cases of `run`).
@pytest.fixture(scope='module', params=[False, pytest.param(True, marks=pytest.mark.nightly)],
                ids=['no-table', 'shipped'])
def served(request):
    try:
        cd, cp, table = _ethiopia(request.param)
    except FileNotFoundError as exc:              # no microdata; anything else fails
        pytest.skip(f'Ethiopia: a source file is not held here: {exc}')
    return request.param, cd, cp, table, G.household_crop_check(cd, cp, shipped_factors=table)


def _raw(wave):
    """Sections 9 and 11 from the source files, not through the module's reader."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    n = {W2: 2, W3: 3, W4: 4, W5: 5}[wave]
    base = countries_root() / 'Ethiopia' / wave / 'Data'
    return [get_dataframe(str(base / f'{s}_ph_w{n}.dta'), convert_categoricals=False,
                          missing_codes=False) for s in ('sect9', 'sect11')]


@pytest.mark.requires_s3
def test_past_subtotals_at_the_recorded_household_crops(served):
    """Reconstruct the population from both files and the subtotal by question."""
    from lsms_library.country import Country
    from lsms_library.local_tools import format_id, get_formatting_functions, id_walk
    from lsms_library.paths import countries_root
    shipped, cd, cp, table, ordinary = served
    country = Country('Ethiopia')
    helpers = get_formatting_functions(countries_root() / 'Ethiopia' / '_' / 'ethiopia.py',
                                       '_past_use_test')
    got = G.past_use_comparison(cd, cp, shipped_factors=table)
    summary = got.attrs[G.PAST_USE_ATTRS_KEY]['Ethiopia']
    json.dumps(summary)
    assert list(summary) == [W2, W3]
    assert len(got) == 18036 + 17860
    assert bool(got.index.is_unique)
    for wave, lines, shares, other in ((W2, 9474, 56400, 74002), (W3, 8167, 49002, 73350)):
        rec = summary[wave]
        assert rec['included'] == dict(sold=lines, seed=lines, lost=lines, stored=lines)
        assert rec['excluded'] == dict(section_12=other, section_11_shares=shares,
                                       other_section_11_amounts=4 * lines)
        s9, s11 = _raw(wave)
        s9 = s9.drop_duplicates()
        unkeyed = s9.household_id2.map(format_id).isna()
        assert int(unkeyed.sum()) == rec['unkeyed_fields'] == {W2: 0, W3: 1}[wave]
        assert int((unkeyed & (s9.ph_s9q03.ne(2) | s9.ph_s9q04_a.notna())).sum()) == 0
        field_count = int(got.loc[[wave], 'fields'].sum())
        assert field_count + rec['unkeyed_fields'] == len(s9)
        s9 = s9[~unkeyed]
        labels = helpers['_eth_crop_label_map_for_wave'](wave)

        def keys(frame):
            crop = frame.crop_code.map(
                lambda k: 'unknown_crop' if pd.isna(k) else labels.get(int(k), str(int(k))))
            rows = pd.DataFrame(dict(t=wave, i=frame.household_id2.map(format_id), j=crop))
            return id_walk(rows.set_index(['t', 'i', 'j']), country.updated_ids, state='raw').index

        fields = keys(s9)
        all_crops = fields.unique().union(keys(s11).unique())
        here = got.loc[[wave]]
        same = here.index.sort_values().equals(all_crops.sort_values())
        assert same                             # do not print identifiers on failure
        assert field_count == len(s9)
        unidentified = here.index.get_level_values('j') == 'unknown_crop'
        assert int(here.loc[unidentified, 'status'].eq('compared').sum()) == 0
        first, second = (s9[col].eq(7) for col in ('ph_s9q10_a', 'ph_s9q10_b'))
        either = fields[first | second].unique()
        assert len(either.difference(fields[first])) == {W2: 20, W3: 18}[wave]
        assert int(here.loc[either, 'reason'].eq('known_unfinished').sum()) == len(either)
        assert rec['population']['known unfinished'] == {W2: 421, W3: 336}[wave]
        assert int(here.reason.eq('harvest_gate_conflict').sum()) == {W2: 2, W3: 0}[wave]
        assert set(ordinary.loc[[wave], 'reason']) == {'planned_uses'}

        # Re-sum the four question stems, irrespective of the use or timing
        # labels. Use recorded amounts on both sides when the unit is common.
        d = cd.xs(wave, level='t', drop_level=False).reset_index()
        past = d[d.source_variable.isin(['ph_s11q03', 'ph_s11q14', 'ph_s11q15', 'ph_s11q19'])]
        assert len(past) == 4 * len(s11)
        assert set(past.use_timing) == {'realised'}
        sums = past.groupby(['t', 'i', 'j'], observed=True)[['Quantity', 'Quantity_kg']].sum()
        compared = here[here.status.eq('compared')]
        sums = sums.reindex(compared.index)
        native = compared.basis.isin(['same_unit', 'recorded_kg'])
        expected = sums.Quantity.where(native, sums.Quantity_kg)
        matches = np.allclose(compared.past_uses.astype(float), expected.astype(float), rtol=1e-9)
        assert matches
        amounts = pd.Series(s9.ph_s9q04_a.to_numpy(float), index=fields)
        harvest = amounts.groupby(level=[0, 1, 2]).sum()
        same = np.allclose(compared.harvest[native].astype(float),
                           harvest.reindex(compared.index[native]), rtol=1e-9)
        assert same
        assert len(compared) + sum(rec['not_comparable'].values()) == len(here)
        assert int(here.past_uses.notna().sum()) == len(compared)

        # Before GH #2254 the W2 code 6 alias implied 100 kg per unit.
        # Only one comparison depended on it, a shortfall.
        if wave == W2:
            affected = fields[s9.ph_s9q04_b.eq(6)]
            units = cp.xs(W2, level='t').index.get_level_values('u')
            kurbet = int(pd.Series(units).eq('Kurbet').sum())
            assert kurbet in (0, 3)
            prior = int(kurbet == 0)
            legacy = compared[compared.index.isin(affected)]
            assert len(affected) == 3 and len(legacy) == prior
            assert int(legacy.past_uses_minus_harvest.lt(0).sum()) == prior
            counts = (6098 + prior, 780) if shipped else (5252 + prior, 564)
        else:
            counts = (6851, 998) if shipped else (5583, 679)
        scale = np.maximum(compared.harvest, compared.past_uses)
        higher = int((compared.past_uses_minus_harvest > 1e-6 * scale).sum())
        assert (len(compared), higher) == counts


@pytest.mark.requires_s3
def test_the_past_comparison_shares_the_valuations_sales_and_unit_weights(served):
    """Section 12 sales can support a unit weight but cannot vote twice."""
    from lsms_library.country import Country
    shipped, cd, cp, table, _ = served
    country = Country('Ethiopia')
    d, h = (x[x.index.get_level_values('t').isin([W2, W3])].reset_index() for x in (cd, cp))
    h = h[h['plot_id'].astype(str) != 'Farm-level'].reset_index(drop=True)
    sales = G._past_sale_donors(country, d)
    meta = cd.attrs[V.ATTRS_KEY]['Ethiopia']
    for wave in (W2, W3):
        sources = (meta['waves'][wave]['donors'], meta['extra_sale_donors']['waves'][wave])
        expected = sum(s['sales_priced'] - s['excluded_site_q'] - s['excluded_sale_price']
                       for s in sources)
        assert int(sales.t.eq(wave).sum()) == expected
    kg, layer = G._harvest_kilograms(country, sales, h, table, screened_sales=True)
    sides = {}
    for name, rows, mass, source in (
            ('harvest', h, kg, layer),
            ('use', d, V._floats(d, 'Quantity_kg'), V._strings(d['KgSource']))):
        amount = V._floats(rows, 'Quantity')
        f = rows[['t', 'j', 'u']].assign(factor=mass / np.where(amount > 0, amount, np.nan),
                                         layer=source)
        f = f[np.isfinite(f.factor) & f.layer.isin(V.KG_DERIVED_LAYERS)]
        sides[name] = f.groupby(['t', 'j', 'u', 'layer'], observed=True)['factor'].first()
    both = pd.concat(sides, axis=1).dropna()
    # In W2/W3 the shipped table covers even Kg and Quintal. The report
    # calls an unchanged factor a stated mass only after this step.
    layers = {'price_implied', 'shipped' if shipped else 'metric'}
    assert set(both.index.get_level_values('layer')) == layers
    np.testing.assert_allclose(both.harvest, both.use, rtol=1e-9)


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', [W4, W5])
def test_the_population_is_every_household_crop_in_the_source_files(served, wave):
    *_, out = served
    s9, s11 = _raw(wave)
    code11 = {W4: 's11q01', W5: 's11q01b'}[wave]
    var, code = {W4: ('s9q12', 7), W5: ('s9q12g', 1)}[wave]
    a = set(zip(s9['household_id'], s9['s9q00b']))
    blank = s11[code11].isna()
    b = set(zip(s11.loc[~blank, 'household_id'], s11.loc[~blank, code11]))
    said = pd.to_numeric(s9[var], errors='coerce') == code
    for column, words, lines in {W4: (
            ('s9q12_os', 'NOT READY/NOT FINISHED', 8), ('s9q14_os', 'NOT READY/NOT FINISHED', 10),
            ('s9q07_os', 'STILL ON THE FIELD', 370), ('s9q07_os', 'ESKE YEKATIT', 1)),
            W5: (('s9q07_os', 'STILL ON THE FIELD', 2),)}[wave]:
        written = s9[column].astype(str).str.upper().str.contains(words, regex=False)
        assert int(written.sum()) == lines
        said = said | written
    flagged = s9[said]
    bad = set(zip(flagged['household_id'], flagged['s9q00b']))
    got = out.loc[[wave]]
    raw = PINNED_RAW[wave]
    assert (len(a | b), int(blank.sum()), len(bad)) == (raw['crops'], raw['blank'], raw['bad'])
    # codes sharing a label (Leafy Greens) fold; a line with no crop code records no use
    # either, is not served, and is no household-crop
    assert len(got) == raw['crops'] - raw['folded']
    unknown = 'unknown_crop' in set(got.index.get_level_values('j'))
    unfinished = int((got['population'] == 'known unfinished').sum())
    assert not unknown                       # plain values: a failure prints no household
    assert unfinished == raw['bad_served']


@pytest.mark.requires_s3
def test_the_statuses_and_reasons_partition_the_household_crops(served):
    shipped, cd, cp, table, out = served
    unique = bool(out.index.is_unique)
    assert unique
    summary = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Ethiopia']
    assert list(summary) == ['2011-12', '2013-14', '2015-16', W4, W5]
    for w in (W4, W5):
        rec = summary[w]
        n = rec['compared']['household_crops']
        assert n + sum(rec['not_comparable'].values()) == rec['household_crops']
        assert sum(r['household_crops'] for r in rec['by_basis'].values()) == n
        assert rec['not_comparable']['harvest_lines_do_not_match'] == 0
        assert sum(r['household_crops'] for r in rec['by_harvest_condition'].values()) <= n
        assert not {'cut', 'unthreshed'} & set(rec['by_harvest_condition'])
        assert (rec['household_crops'], rec['not_comparable'],
                {b: r['household_crops'] for b, r in rec['by_basis'].items()}) == PINNED[shipped][w]
    json.dumps(out.attrs)


@pytest.mark.requires_s3
def test_both_sides_convert_a_unit_alike(served):
    """A price-implied or shipped weight of a crop's unit is one number, whichever side."""
    shipped, cd, cp, table, out = served
    from lsms_library.country import Country
    d = G._flat(cd, 'cd')
    h = G._flat(cp, 'cp')
    d, h = (x[x['t'].isin(G.CHECKED_WAVES)].reset_index(drop=True) for x in (d, h))
    h = h[h['plot_id'].astype(str) != 'Farm-level'].reset_index(drop=True)
    kg, layer = G._harvest_kilograms(Country('Ethiopia'), d, h, table)
    q = pd.to_numeric(h['Quantity'], errors='coerce').to_numpy(dtype=float)
    side = {}
    for name, frame, k, lay in (('h', h, kg, layer), ('d', d, V._floats(d, 'Quantity_kg'),
                                                      V._strings(d['KgSource']))):
        qty = q if name == 'h' else V._floats(d, 'Quantity')
        f = frame[['t', 'j', 'u']].astype(str).assign(factor=k / np.where(qty > 0, qty, np.nan),
                                                      layer=lay)
        f = f[np.isfinite(f['factor']) & f['layer'].isin(G._LAYERS)]
        side[name] = f.groupby(['t', 'j', 'u', 'layer'])['factor'].first()
    both = pd.concat(side, axis=1).dropna()
    assert {'price_implied', 'metric'} <= set(both.index.get_level_values('layer'))
    np.testing.assert_allclose(both['h'], both['d'], rtol=1e-9)


@pytest.mark.requires_s3
def test_the_report_changes_neither_table(served):
    shipped, cd, cp, table, out = served
    before = cd.copy(), cp.copy()
    G.household_crop_check(cd, cp, shipped_factors=table)
    same = cd.equals(before[0]) and cp.equals(before[1])
    assert same                              # a failure prints no household


#: From the source files, by household id and crop code.
PINNED_RAW: dict = {
    W4: dict(crops=10349, blank=2, bad=518, folded=19, bad_served=518),
    W5: dict(crops=8262, blank=0, bad=345, folded=21, bad_served=345)}

def _pin(crops, reasons, bases):
    """(household-crops, reasons in their order, bases in theirs)."""
    return crops, dict(zip(G.NOT_COMPARABLE_REASONS, reasons)), dict(zip(G.BASES, bases))


#: ``{shipped table passed: {wave: (household-crops, not comparable, by basis)}}``.
#: Only ``no_common_unit`` and the bases move with the table.
PINNED: dict = {
    False: {W4: _pin(10330, (518, 81, 0, 0, 1111, 154, 1, 1437, 2143), (1116, 3031, 483, 0, 255)),
            W5: _pin(8241, (345, 69, 0, 4, 1038, 416, 5, 454, 1894), (1370, 1982, 451, 0, 213))},
    True: {W4: _pin(10330, (518, 81, 0, 0, 1111, 154, 1, 1437, 838), (1116, 3031, 483, 1554, 6)),
           W5: _pin(8241, (345, 69, 0, 4, 1038, 416, 5, 454, 719), (1370, 1982, 451, 1355, 33))}}
