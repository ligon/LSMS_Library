"""Malawi ``crop_production.Value_harvested`` and its check column (GH #2011, #2034).

Module G of IHS5 (2019-20) and IHS6 (2024-25) asks ``ag_g13_1``, "What is the estimated
value of [CROP] harvested from [PLOT]?", in kwacha.  It is served on its own harvest line
as entered, and ``Value_harvested_check`` marks amounts far too low for the count.

``TestBlock`` and ``TestCheck`` run on invented rows.  ``TestServed`` (``requires_s3``)
compares the built table with the raw files; it pins no count.
"""
import importlib.util
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.currency import _all_monetary_columns, _monetary_columns
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Malawi'
WAVES = ('2019-20', '2024-25')


@pytest.fixture(scope='module')
def mw():
    path = ROOT / '_' / 'malawi.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('malawi_gh2011', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def _lines(mw, values, *, quantities=None, plots=None, asked=True):
    n = len(values)
    src = pd.DataFrame({'hhid': ['h'] * n, 'pk': plots or [f'R{k}' for k in range(n)],
                        'code': [1.0] * n, 'q': quantities or [2.0] * n, 'unit': [2] * n,
                        'val': values})
    return mw._harvest_block(src, hhid='hhid', plotkey='pk', cropcode='code', qty='q',
                             unit='unit', t='2019-20', value='val' if asked else None)


def _sale(mw, value=900.0):
    src = pd.DataFrame({'hhid': ['h'], 'code': [1.0], 'sold': [1], 'q': [1.0], 'val': [value],
                        'unit': [2]})
    return mw._sale_block(src, hhid='hhid', cropcode='code', sold_flag='sold', qty_sold='q',
                          value_sold='val', unit_sold='unit')


class TestBlock:

    def test_zero_blank_and_amount_stay_apart(self, mw):
        got = _lines(mw, [0.0, None, 5.0])['Value_harvested']
        assert got.iloc[0] == 0 and pd.isna(got.iloc[1]) and got.iloc[2] == 5

    def test_a_module_that_does_not_ask_is_na(self, mw):
        assert _lines(mw, [5.0], asked=False)['Value_harvested'].isna().all()

    def test_a_named_column_the_file_lacks_raises(self, mw):
        with pytest.raises(KeyError):
            mw._harvest_block(pd.DataFrame({'hhid': ['h'], 'pk': ['R1'], 'code': [1.0], 'q': [1.0],
                                            'unit': [2]}),
                              hhid='hhid', plotkey='pk', cropcode='code', qty='q', unit='unit',
                              value='absent')

    def test_summed_lines_add_and_an_all_blank_group_stays_blank(self, mw):
        got = mw.assemble_crop_production(
            '2019-20', [_lines(mw, [10.0, 5.0, None], plots=['R1', 'R1', 'R2'])], []).reset_index()
        got = got.set_index('plot_id')['Value_harvested']
        assert got['R1'] == 15 and pd.isna(got['R2'])

    @pytest.mark.parametrize('plots', [['R1'], ['R1', 'R2']])
    def test_a_sale_neither_moves_nor_repeats_the_value(self, mw, plots):
        """One plot: the sale joins the harvest row.  Two: it goes to a Farm-level row."""
        values = [700.0, 300.0][:len(plots)]
        got = mw.assemble_crop_production(
            '2019-20', [_lines(mw, values, plots=plots)], [_sale(mw)]).reset_index()
        assert got['Value_harvested'].sum() == sum(values)
        assert got['Value_sold'].sum() == 900
        farm = got['plot_id'].eq('Farm-level')
        assert farm.sum() == len(plots) - 1
        assert got.loc[farm, ['Value_harvested', 'Value_harvested_check']].isna().all(axis=None)

    def test_a_household_with_no_sale_keeps_its_value(self, mw):
        got = mw.assemble_crop_production('2019-20', [_lines(mw, [700.0])], [])
        assert got['Value_harvested'].tolist() == [700.0]


def _rows(values, counts, *, crop='Maize', u='50 kg Bag'):
    return pd.DataFrame({'crop': crop, 'u': u, 'Quantity': pd.array(counts, dtype='Float64'),
                         'Value_harvested': pd.array(values, dtype='Float64')})


#: 40 ordinary lines at 300 per unit, so the limit is 10 per unit.
USUAL = ([600.0] * 40, [2.0] * 40)


class TestCheck:

    def _mark(self, mw, values, counts):
        got = mw.harvest_value_check(_rows(USUAL[0] + values, USUAL[1] + counts))
        assert got.iloc[:40].isna().all()
        return got.iloc[40:].tolist()

    def test_the_words(self, mw):
        got = self._mark(mw, [4.0, 5.0, 10.0, 9.99, 0.0, None], [4.0, 4.0, 1.0, 1.0, 4.0, 4.0])
        assert got[:2] == ['low_per_unit_equals_count', 'low_per_unit']
        assert pd.isna(got[2])                       # exactly 1/30 is not below it
        assert got[3] == 'low_per_unit'
        assert pd.isna(got[4]) and pd.isna(got[5])   # a zero, a blank

    def test_equality_alone_and_a_high_value_are_not_marked(self, mw):
        cheap = _rows([50.0] * 40 + [20.0, 50_000.0], [2.0] * 40 + [20.0, 1.0])
        assert mw.harvest_value_check(cheap).isna().all()

    @pytest.mark.parametrize('u, n', [('50 kg Bag', 29), ('Other (Specify)', 40), (pd.NA, 40)])
    def test_no_usable_median_is_not_judged(self, mw, u, n):
        got = mw.harvest_value_check(_rows([600.0] * n, [2.0] * n, u=u))
        assert got.tolist() == ['not_judged'] * len(got)

    @pytest.mark.parametrize('low', [13, 27])
    def test_a_cell_whose_median_may_be_low_is_not_judged(self, mw, low):
        """13 of 40 low: the share is too large.  27 of 40: the median is itself low, and the
        ordinary lines are the far ones."""
        got = mw.harvest_value_check(_rows([2.0] * low + [600.0] * (40 - low), [2.0] * 40))
        assert got.tolist() == ['not_judged'] * len(got)

    def test_cells_are_one_crop_and_unit(self, mw):
        two = pd.concat([_rows(*USUAL), _rows([2.0] * 40, [1.0] * 40, crop='Nkwani')],
                        ignore_index=True)
        assert mw.harvest_value_check(two).isna().all()

    def test_values_are_not_edited(self, mw):
        rows = _rows([600.0] * 40 + [4.0], [2.0] * 40 + [4.0])
        before = rows.copy(deep=True)
        mw.harvest_value_check(rows)
        pd.testing.assert_frame_equal(rows, before)


def test_registered_as_money():
    """``numeraire=`` reads the first set, which knows no table or country."""
    assert 'Value_harvested' in _all_monetary_columns()
    assert 'Value_harvested' in _monetary_columns('crop_production')


#: wave -> (module G file, its household id, the prefix the served id carries).
FILES = {'2019-20': [('Cross_Sectional/ag_mod_g.dta', 'case_id', 'cs-19-'),
                     ('Panel/ag_mod_g_19.dta', 'y4_hhid', '')],
         '2024-25': [('Cross_Sectional/ag_mod_g.dta', 'case_id', None),
                     ('Panel/ag_mod_g_24.dta', 'y5_hhid', '')]}


@pytest.fixture(scope='module')
def served():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return ll.Country('Malawi').crop_production()


@pytest.mark.requires_s3
class TestServed:

    def _raw(self, mw, wave):
        """Module G as released, one frame, without the IHPS copies of refreshed households."""
        out = []
        for name, hh, prefix in FILES[wave]:
            d = get_dataframe(str(ROOT / wave / 'Data' / name), convert_categoricals=False)
            d['hh'] = d[hh].apply(format_id)
            if wave == '2024-25' and hh == 'y5_hhid':
                d = d[~d['hh'].isin(set(mw.ihps24_refreshed()))]
            d['half'] = hh
            out.append(d[['half', 'hh', 'ag_g13a', 'ag_g13_1']])
        return pd.concat(out, ignore_index=True)

    @pytest.mark.parametrize('wave', WAVES)
    def test_every_answer_is_served_once(self, mw, served, wave):
        raw = self._raw(mw, wave)
        got = served[served.index.get_level_values('t') == wave]
        ours = got['Value_harvested'].dropna().astype(float).sort_values().to_numpy()
        theirs = raw['ag_g13_1'].dropna().astype(float).sort_values().to_numpy()
        np.testing.assert_array_equal(ours, theirs)
        # Household totals, by size: the served id is recoded, so compare the totals' multiset.
        a = got['Value_harvested'].dropna().astype(float).groupby(level='i').sum().sort_values()
        b = raw.dropna(subset=['ag_g13_1']).groupby(['half', 'hh'])['ag_g13_1'].sum().sort_values()
        np.testing.assert_allclose(a.to_numpy(), b.to_numpy())

    def test_only_harvest_lines_of_the_two_waves_have_a_value(self, served):
        r = served.reset_index()
        has = r['Value_harvested'].notna()
        assert set(r.loc[has, 't']) == set(WAVES)
        assert r.loc[has, 'production_obs'].str.startswith('reported:G:').all()
        assert r.loc[has, 'Quantity'].gt(0).all()      # the form skips it at no harvest
        assert r.loc[r['Value_harvested_check'].notna(), 'Value_harvested'].gt(0).all()

    def test_households_that_sold_nothing_have_values(self, served):
        for wave in WAVES:
            hh = served[served.index.get_level_values('t') == wave].groupby(level='i')[
                ['Value_harvested', 'Value_sold']].sum()
            assert ((hh['Value_harvested'] > 0) & (hh['Value_sold'] == 0)).any()

    @pytest.mark.parametrize('wave', WAVES)
    def test_one_wave_alone_has_the_marks_of_all_waves(self, served, wave):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            alone = ll.Country('Malawi').crop_production(waves=[wave])
        keys = [n for n in served.index.names]
        cols = ['Value_harvested', 'Value_harvested_check']
        want = served[served.index.get_level_values('t') == wave]
        pd.testing.assert_frame_equal(alone.reset_index().set_index(keys)[cols].sort_index(),
                                      want[cols].sort_index())

    @pytest.mark.parametrize('wave', WAVES)
    def test_the_marks_follow_from_the_wave_s_own_rows(self, mw, served, wave):
        """A lone build has only its own wave's rows, so this is also its answer."""
        r = served[served.index.get_level_values('t') == wave].reset_index()
        again = mw.harvest_value_check(r)
        assert again.fillna('').tolist() == r['Value_harvested_check'].astype('string').fillna('').tolist()
        assert {'low_per_unit', 'low_per_unit_equals_count', 'not_judged'} == set(again.dropna())
