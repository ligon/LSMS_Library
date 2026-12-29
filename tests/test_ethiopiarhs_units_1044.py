"""EthiopiaRHS food units (GH #1044): float-stringified codes, missing units,
and 1989.

Three leaks in the unit axis ``u`` of ``EthiopiaRHS.food_acquired``:

* **1994a-1997, unlisted codes.**  The q36 unit columns are MYVARS, so
  ``format_id`` is never auto-applied (CLAUDE.md: "format_id is auto-applied to
  idxvars but NOT to myvars").  ``harmonize_unit`` decodes a listed code and
  passes an unlisted one through as the raw float, which was stringified
  ``'31.0'``.  We serve the four unlisted codes as integer strings.
  Under #2457 we exclude 31 and 95 from weight and median price estimates
  in the rounds below. Reading 95 as Other in 1994b and 1995 is an
  inference (#1061). The older #962 treatment still applies to 37 and 83.

* **1994a-1997, missing units.**  A row that carries an item and a quantity or
  value but no unit used to be DROPPED (212 served rows, 492.65 Birr; 214 /
  494.4 before two rows equal on the melted grain (i,j,u,s,Quantity,
  Expenditure) are removed by ``_drop_double_punched``).  Under #1041 a missing
  unit is ``U_UNKNOWN``, never a silent drop, and the kg ladder serves it
  ``none``.

* **1989.**  ``food89.dta`` carries no unit value labels and its scheme is NOT
  the 1994+ one.  The one 1989 instrument held prints several unit lists:
  the cereal/pulse page E3.1 ``1 = Quintal ... 9 = Other``; the other weekly
  food pages E3.2/E3.3 ``1 = Packets ... 7 = Kilogrammes ... 13 = Ensira``;
  and the D8/D9/D10 lists, 18-19 codes with ``14 = Litres``,
  ``15 = Kilogrammes``.  Which list the data were entered on is not settled
  (cooking oil, an E3.2 item, is coded 14 in 49 of its 59 unit-coded rows).
  Code 0 is on no list and is the missing-unit sentinel -> ``U_UNKNOWN``
  (#1041).  Code 1 stays raw.  It is a QUINTAL on every list that can apply to
  its rows (all cereals), not a kilogram: its 9 purchases (7 barley, 1 wheat,
  1 sorghum) price at a median 52 Birr/unit, and 1994a barley is 1.10 Birr/kg.
  So decoding it through ``harmonize_unit`` (``| 1 | kg |``) would mint
  kilograms onto quintal rows.

The first block is config-only; ``TestBuilt`` reads the built table.
"""
import importlib.util
import re

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import transformations as T
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root
from lsms_library.transformations import U_UNKNOWN, food_kg_factors

ERHS = countries_root() / 'EthiopiaRHS'
UNLISTED = ('31', '37', '83', '95')
FLOAT_CODE = re.compile(r'^-?\d+\.\d+$')


def _erhs():
    spec = importlib.util.spec_from_file_location(
        'erhs_1044', ERHS / '_' / 'ethiopiarhs.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _wide(units):
    """A 1994+-shaped hook input: one purchased row per decoded unit value,
    exactly as ``df_data_grabber`` hands it over (labels for listed codes,
    raw floats for unlisted ones)."""
    n = len(units)
    return pd.DataFrame({
        'i': [f'v_{k}' for k in range(n)], 'j': ['Teff'] * n,
        'q_purch': [1.0] * n, 'u_purch': units, 'e_purch': [2.0] * n,
        'q_prod': [np.nan] * n, 'u_prod': [np.nan] * n,
        'q_inkind': [np.nan] * n, 'u_inkind': [np.nan] * n,
    }).set_index(['i', 'j'])


def test_unlisted_codes_are_served_as_integer_codes():
    labels = ['kg', '100 kg', 'Value', 'Kettle/Jebena/Pot', "Bere'lei"]
    out = _erhs().food_acquired(
        _wide([31.0, 37.0, 83.0, 95.0] + labels + ['', np.nan]))
    u = out.index.get_level_values('u')
    # the blank and the NaN unit are the two missing-unit rows (#1041)
    assert sorted(u) == sorted(list(UNLISTED) + labels + [U_UNKNOWN] * 2)
    assert not [x for x in u if FLOAT_CODE.match(x)], list(u)


def test_missing_unit_on_a_measured_row_is_unknown_not_dropped():
    """#1041 in the 1994+ wide path: a row with an item and a quantity or a
    value but no unit is served ``U_UNKNOWN``.  It used to be dropped (GH
    #1044, residual c).  Rows with no measurement, no household or no item
    are still dropped -- a unit sentinel cannot place those."""
    df = pd.DataFrame({
        'i': ['a', 'b', 'c', 'd', None, 'f'],
        'j': ['Teff', 'Teff', 'Salt', 'Salt', 'Teff', None],
        'q_purch': [2.0, 0.0, np.nan, np.nan, 1.0, 1.0],
        'u_purch': [np.nan, np.nan, np.nan, 'kg', np.nan, np.nan],
        'e_purch': [3.0, 1.5, np.nan, np.nan, 1.0, 1.0],
        'q_prod': [np.nan, np.nan, 4.0, np.nan, np.nan, np.nan],
        'u_prod': [np.nan, np.nan, '', np.nan, np.nan, np.nan],
        'q_inkind': [np.nan] * 6, 'u_inkind': [np.nan] * 6,
    }).set_index(['i', 'j'])
    out = _erhs().food_acquired(df).reset_index()
    got = sorted(zip(out['i'], out['u'], out['s']))
    assert got == [('a', U_UNKNOWN, 'purchased'),   # quantity + value
                   ('b', U_UNKNOWN, 'purchased'),   # value only
                   ('c', U_UNKNOWN, 'produced')]    # blank unit code
    assert out['Expenditure'].sum() == 4.5


def test_the_four_codes_really_are_unlisted():
    """The premise of serving them as codes.  If a maintainer adds a row for
    one of these (31 and 95 are ``Other`` in the source), the label reaches
    ``u`` without any code change -- revisit CONTENTS.org's #1044 entry and
    ``tests/test_u_code_leak.py``'s ledger when that happens."""
    table = df_from_orgfile(str(ERHS / '_' / 'categorical_mapping.org'),
                            name='harmonize_unit')
    listed = {str(int(c)) for c in table['Code']}
    assert not listed & set(UNLISTED)


def test_1989_code_0_is_unknown_and_code_1_stays_raw():
    flat = pd.DataFrame({
        'i': ['1', '2', '3', '4'], 'j': ['Barley'] * 4,
        'u': ['0', '1', '5', '0'], 's': ['purchased', 'produced', 'purchased',
                                         'produced'],
        'Quantity': [0.0, 0.25, 1.0, 2.0], 'Expenditure': [1.0, 13.0, 0.5, 0.0],
    }).set_index(['i', 'j', 'u', 's'])
    out = _erhs().food_acquired(flat)
    u = out.index.get_level_values('u').tolist()
    assert u == [U_UNKNOWN, '1', '5', U_UNKNOWN]
    assert len(out) == len(flat), 'the missing-unit rows must be kept, not dropped'


def test_1989_does_not_decode_through_the_1994_table():
    """Applying ``harmonize_unit`` to 1989's ``unitcode`` would turn the
    quintal (code 1) into ``kg`` and every other code into a 1994+ name the
    1989 instrument contradicts (its 5 is Ensira or Bars, not Kunna)."""
    info = yaml.safe_load((ERHS / '1989' / '_' / 'data_info.yml').read_text())
    assert info['food_acquired']['idxvars']['u'] == 'unitcode'


def test_other_codes_need_the_food_survey_and_round():
    df = pd.DataFrame({
        'country': ['EthiopiaRHS'] * 8 + ['Ethiopia', None],
        't': ['1994a', '1994b', '1995', '1994b', '1995', '1997',
              '1989', None, '1997', '1994a'],
        'u': ['31', '31', '31', '95', '95', '95', '31', '95', '95', '31'],
    })
    df.attrs['country'] = 'EthiopiaRHS'  # Explicit country takes precedence.
    for rows in (df, df.set_index(['country', 't', 'u'])):
        assert T._food_unit_catch_all_mask(rows).tolist() == [True] * 6 + [False] * 4
        assert not T._unit_catch_all_mask(rows).any()  # e.g. crop units
    anonymous = df[['t', 'u']].copy()
    anonymous.attrs.clear()
    assert not T._food_unit_catch_all_mask(anonymous).any()
    anonymous.attrs['country'] = 'EthiopiaRHS'
    assert not T._food_unit_catch_all_mask(anonymous[['u']]).any()


def test_missing_integer_unit_does_not_change_the_other_code():
    df = pd.DataFrame({
        't': '1994a', 'v': 'a', 'i': ['a', 'b', 'c'], 'j': 'Grain',
        'u': pd.array([31, 31, None], dtype='Int64'),
        's': ['purchased', 'produced', 'purchased'],
        'Quantity': 1., 'Expenditure': [5., np.nan, 3.],
    })
    df.attrs['country'] = 'EthiopiaRHS'
    for rows in (df, df.set_index(['i', 't', 'v', 'j', 'u', 's'])):
        valued = T.food_acquired_valued(rows, 'median_price')
        assert pd.isna(valued['Expenditure'].iloc[1])
        counts = food_kg_factors(rows).attrs[T.KG_CATCH_ALL_ATTR]
        assert counts['by_wave']['1994a']['31']['rows_matched'] == 2


@pytest.mark.requires_s3
class TestBuilt:
    @pytest.fixture(scope='class')
    def fa(self):
        import warnings
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return ll.Country('EthiopiaRHS', preload_panel_ids=False).food_acquired()

    @pytest.fixture(scope='class')
    def idx(self, fa):
        return fa.index.to_frame(index=False).astype({'u': str, 't': str})

    def test_no_float_stringified_unit_in_any_wave(self, idx):
        bad = idx.loc[idx['u'].str.match(FLOAT_CODE.pattern), ['t', 'u']]
        assert bad.empty, bad.value_counts().to_dict()

    def test_unlisted_codes_keep_their_rows(self, idx):
        counts = idx.loc[idx['u'].isin(UNLISTED), 'u'].value_counts().to_dict()
        assert counts == {'31': 98, '37': 3, '83': 21, '95': 57}

    def test_1989_missing_unit_is_unknown(self, idx):
        w89 = idx[idx['t'] == '1989']
        assert (w89['u'] == '0').sum() == 0
        assert (w89['u'] == U_UNKNOWN).sum() == 14
        # code 1 is the quintal: still raw, and never kilograms
        assert (w89['u'] == '1').sum() == 32
        assert not w89['u'].str.lower().isin(['kg', '100 kg']).any()

    def test_missing_units_after_1989_are_unknown_not_dropped(self, fa, idx):
        """GH #1044 residual c, measured 2026-10-19: 214 measured rows had a
        NaN unit (494.4 Birr); 2 are equal on the melted grain (i,j,u,s,
        Quantity,Expenditure) and removed by ``_drop_double_punched``, so 212
        are served."""
        unk = (idx['u'] == U_UNKNOWN).to_numpy()
        rows = idx.loc[unk, 't'].value_counts().to_dict()
        assert rows == {'1989': 14, '1994a': 78, '1994b': 37, '1995': 79,
                        '1997': 18}
        birr = fa.loc[unk, 'Expenditure'].groupby(idx.loc[unk, 't'].values).sum()
        assert birr.round(2).to_dict() == {
            '1989': 17.85, '1994a': 139.3, '1994b': 114.55, '1995': 232.3,
            '1997': 6.5}

    def test_unknown_rows_get_no_kg_factor_by_rule(self, fa, idx):
        src = food_kg_factors(fa)['KgFactorSource'].to_numpy()
        assert set(src[(idx['u'] == U_UNKNOWN).to_numpy()]) == {'none'}

    def test_other_codes_keep_native_reports_and_bills(self, fa, idx):
        other = idx['u'].isin(['31', '95']).to_numpy()
        factors = food_kg_factors(fa)
        assert factors['kg_per_unit'].loc[other].isna().all()
        assert factors.attrs[T.KG_CATCH_ALL_ATTR]['rows_refused'] == 155
        assert factors.loc[idx['u'].eq('83').to_numpy(), 'kg_per_unit'].notna().all()
        assert factors.loc[idx['u'].eq('37').to_numpy(), 'kg_per_unit'].isna().all()
        valued = T.food_acquired_valued(fa, 'median_price')
        assert valued.index.equals(fa.index)
        bills = fa.loc[other, 'Expenditure']
        assert bills.notna().sum() == 85 and bills.sum() == pytest.approx(580.80)
        np.testing.assert_array_equal(
            valued.loc[other, 'Expenditure'].to_numpy(float, na_value=np.nan),
            bills.to_numpy(float, na_value=np.nan))
