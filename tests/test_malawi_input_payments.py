"""GH #2395 step 1 -- Malawi ``plot_inputs.Value_purchased``: what a household paid.

Fertilizer, manure and chemicals bought without a coupon (Module F) are ``Farm-level``
rows, one per recorded purchase: Module F asks what the household bought, not for which
plot.  ``Quantity`` is missing there.  A blank payment is missing and a recorded 0 is 0.
A purchase recorded after "No, did not buy" keeps that No and is marked.  Seed purchases
(Module H) already had rows; ``Value_purchased`` repeats their ``Acquisition_value``.

``TestConfig`` and ``TestSynthetic`` read no survey file.  ``TestReleased``
(``requires_s3``) finds every purchase in the released files again, without the builder,
and compares it with the served row that names its release row and field.
"""
from __future__ import annotations

import functools
import importlib.util
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root() / 'Malawi'
ROLE, SEED_ROLE = 'reported_F_purchase', 'reported_H_component'
AFTER_NO = 'recorded_after_No_to_purchase'

# wave -> [(release file, household field, served prefix)].
FILES = {
    '2010-11': [('Full_Sample/Agriculture/ag_mod_f.dta', 'case_id', '')],
    '2013-14': [('AG_MOD_F_13.dta', 'y2_hhid', '')],
    '2016-17': [('Cross_Sectional/ag_mod_f.dta', 'case_id', 'cs-17-'),
                ('Panel/ag_mod_f_16.dta', 'y3_hhid', '')],
    '2019-20': [('Cross_Sectional/ag_mod_f.dta', 'case_id', 'cs-19-'),
                ('Panel/ag_mod_f_19.dta', 'y4_hhid', '')],
    '2024-25': [('Cross_Sectional/ag_mod_f.dta', 'case_id', 'cs-24-'),
                ('Panel/ag_mod_f_24.dta', 'y5_hhid', '')]}
WAVES = list(FILES)
# (quantity, unit, value) of each source a file can hold; the third has no value question.
SOURCES = [('ag_f07a', 'ag_f07b', 'ag_f10'), ('ag_f16a', 'ag_f16b', 'ag_f19'),
           ('ag_f26a', 'ag_f26b', 'ag_f29'), ('ag_f36a', 'ag_f36b', None)]
INPUTS = {0: 'Organic Fertilizer', 1: 'NPK 23:21:0+4S Fertilizer', 2: 'DAP Fertilizer',
          3: 'CAN Fertilizer', 4: 'Urea Fertilizer', 5: 'D Compound Fertilizer',
          6: 'Other Fertilizer', 7: 'Insecticide', 8: 'Herbicide', 9: 'Fungicide',
          10: 'Fumigant', 11: 'Other Pesticide'}
UNITS = {1: 'Gram', 2: 'Kilogramme', 3: '2 kg Bag', 4: '3 kg Bag', 5: '5 kg Bag',
         6: '10 kg Bag', 7: '50 kg Bag', 8: 'Litre', 9: 'Millilitre', 10: 'Bucket',
         11: 'Wheelbarrow', 12: 'Ox-Cart', 13: 'Other (Specify)'}
# wave -> (rows, rows with a payment, payments of 0, kwacha, "Yes" with nothing recorded,
#          recorded after a No).  Counted in the released files, not in the build.
COUNTS = {'2010-11': (6849, 6833, 0, 53324612.0, 0, 2),
          '2013-14': (2488, 2481, 33, 43168695.0, 3, 4),
          '2016-17': (9300, 8770, 103, 207440004.0, 524, 1558),
          '2019-20': (10593, 10590, 119, 269140614.0, 1, 0),
          '2024-25': (10061, 10059, 78, 891658418.0, 0, 0)}


def _module():
    spec = importlib.util.spec_from_file_location('_mwi2395', ROOT / '_' / 'malawi.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestConfig:

    def test_declared_optional_float(self):
        spec = load_yaml(ROOT / '_' / 'data_scheme.yml')['Data Scheme']['plot_inputs']
        assert spec['Value_purchased'] == {'type': 'float', 'optional': True}

    def test_monetary(self):
        from lsms_library import currency
        assert 'Value_purchased' in currency._DEFAULT_MONETARY['plot_inputs']

    @pytest.mark.parametrize('wave', WAVES)
    def test_each_driver_names_exactly_these_files(self, wave):
        text = (ROOT / wave / '_' / 'plot_inputs.py').read_text(encoding='utf-8')
        named = set(re.findall(r"'\.\./Data/([^']*(?:ag_mod_f|AG_MOD_F)[^']*)'", text))
        assert named == {f for f, _, _ in FILES[wave]}

    def test_make_rebuilds_2024_25_when_a_purchase_file_changes(self):
        text = (ROOT / '_' / 'Makefile').read_text(encoding='utf-8')
        block = text.split('inputs_2024_sidecars :=')[1].split('$(LSMS_DATA_ROOT)')[0]
        assert all(f'../2024-25/Data/{f}.dvc' in block for f, _, _ in FILES['2024-25'])


@pytest.fixture
def mwi(monkeypatch):
    mod = _module()
    table = {**{k: v for k, v in INPUTS.items() if k}, 20: INPUTS[0]}
    monkeypatch.setattr(mod, '_malawi_code_map', lambda name: table)
    return mod


def _purchases(mod, *lines, fields=('ag_f16a', 'ag_f16b', 'ag_f19', 'ag_f26a', 'ag_f26b', 'ag_f29')):
    """``lines`` = [(input code, F04, *fields)] of household H."""
    df = pd.DataFrame([dict(zip(('code', 'ag_f04', *fields), x)) for x in lines])
    df['hhid'] = 'H'
    return mod._input_purchase_block(df, t='2016-17', source_ref='f:0', code=df['code'],
                                     row_positions=range(10, 10 + len(df)))


class TestSynthetic:

    def test_one_row_per_recorded_purchase(self, mwi):
        out = _purchases(mwi, (4, 1, 50, 2, 9000, 1, 7, 9500)).reset_index()
        assert out['input_obs'].tolist() == ['row:f:0:10/field:ag_f16a', 'row:f:0:10/field:ag_f26a']
        assert out['Quantity_purchased'].tolist() == [50, 1]
        assert out['Unit_purchased'].tolist() == ['Kilogramme', '50 kg Bag']
        assert out['Value_purchased'].tolist() == [9000, 9500]
        assert out['plot_id'].eq('Farm-level').all() and out['input'].eq('Urea Fertilizer').all()
        assert out['u'].eq('Unknown').all() and out['crop'].eq('(not crop-specific)').all()
        assert 'Quantity' not in out and out['Purchased'].all() and out['Binding_status'].isna().all()

    def test_a_zero_payment_is_zero_and_a_blank_one_is_missing(self, mwi):
        out = _purchases(mwi, (4, 1, 50, 2, 0, None, None, None), (1, 1, 50, 2, None, None, None, None))
        assert out['Value_purchased'].iloc[0] == 0 and pd.isna(out['Value_purchased'].iloc[1])

    def test_a_payment_alone_is_a_row_without_quantity_or_unit(self, mwi):
        out, = _purchases(mwi, (4, 1, None, None, 700, None, None, None)).itertuples()
        assert pd.isna(out.Quantity_purchased) and pd.isna(out.Unit_purchased) and out.Value_purchased == 700

    def test_a_purchase_after_no_keeps_the_no_and_is_marked(self, mwi):
        out = _purchases(mwi, (4, 2, 50, 2, 9000, None, None, None), (1, 1, 50, 2, 9000, None, None, None),
                         (3, None, 50, 2, 9000, None, None, None), (2, 2, None, None, None, None, None, None))
        assert len(out) == 3                                 # a plain No is not a purchase
        assert out['Purchased'].tolist() == [False, True, pd.NA]
        assert out['Binding_status'].tolist() == [AFTER_NO, pd.NA, pd.NA]

    def test_yes_with_nothing_recorded_is_one_row(self, mwi):
        out = _purchases(mwi, (4, 1, None, None, None, None, None, None))
        assert len(out) == 1 and out['Purchased'].all()
        assert out[['Quantity_purchased', 'Unit_purchased', 'Value_purchased']].isna().all(axis=None)

    def test_input_and_unit_codes(self, mwi):
        out = _purchases(mwi, (0, 1, 2, 12, 5, None, None, None), (17, 1, 2, 2, 5, None, None, None),
                         (4, 1, 2, 0, 5, None, None, None), (4, 1, 2, None, 5, None, None, None)).reset_index()
        assert out['input'].tolist() == ['Organic Fertilizer', 'Urea Fertilizer', 'Urea Fertilizer']
        assert out['Unit_purchased'].tolist() == ['Ox-Cart', 'Input unit code 0', 'Unknown']

    def test_the_third_source_has_no_payment(self, mwi):
        out = _purchases(mwi, (4, 1, 50, 2, 9000, 5, 2), fields=('ag_f16a', 'ag_f16b', 'ag_f19',
                                                                 'ag_f36a', 'ag_f36b'))
        assert out['Value_purchased'].notna().tolist() == [True, False]

    def test_appending_moves_no_row_value_or_dtype(self, mwi):
        new = _purchases(mwi, (4, 1, 50, 2, 9000, None, None, None))
        old = pd.DataFrame({'Quantity': [1.0], 'Purchased': pd.array([True], dtype='boolean'),
                            'Quantity_purchased': [2.0], 'Unit_purchased': pd.array(['Gram'], dtype='string'),
                            'Value_purchased': pd.array([3.0], dtype='Float64'),
                            'Carrier_role': pd.array([pd.NA], dtype='string'),
                            'Binding_status': pd.array([pd.NA], dtype='string')},
                           index=pd.MultiIndex.from_tuples([('2016-17', 'H', 'p', 'Seed', 'Maize', 'kg', 'g')],
                                                           names=new.index.names))
        out = mwi._append_input_purchases(old, [new])
        pd.testing.assert_frame_equal(out.iloc[:1], old)
        assert pd.isna(out['Quantity'].iloc[1]) and out['Carrier_role'].iloc[1] == ROLE
        with pytest.raises(ValueError, match='colliding'):
            mwi._append_input_purchases(out, [new])


def _raw(wave, name):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(ROOT / wave / 'Data' / name), convert_categoricals=False)


def _ids(col):
    from lsms_library.local_tools import format_id
    return col.map(format_id).astype(object)


def _num(df, col):
    return pd.to_numeric(df[col], errors='coerce') if col in df else pd.Series(np.nan, index=df.index)


@functools.lru_cache(maxsize=None)
def _purchases_in_the_files(wave):
    """{(file, release row, quantity field): (household, input, F04, quantity, unit, value)}."""
    want = {}
    for name, hhid, prefix in FILES[wave]:
        raw = _raw(wave, name)
        take = pd.Series(True, index=raw.index)
        if wave == '2010-11':
            take = ~raw.duplicated()                    # 26 repeated records
        if name == 'Panel/ag_mod_f_24.dta':             # the interviews the cross-section also holds
            cover = _raw(wave, 'Panel/hh_mod_a_filt_24.dta')
            again = set(_ids(cover.loc[_ids(cover['y4_hhid']).isna(), 'y5_hhid']))
            take = ~_ids(raw['y5_hhid']).isin(again)
        code = _num(raw, 'ag_f0c')
        if wave == '2013-14':
            code = _num(raw, 'ag_f0d').where(_num(raw, 'ag_f0b') != 101, 0)
        held = [s for s in SOURCES if s[0] in raw]
        some = pd.concat([_num(raw, c) for s in held for c in (s[0], s[2]) if c], axis=1).notna().any(axis=1)
        for n, (q, u, v) in enumerate(held):
            qty, unit, paid = _num(raw, q), _num(raw, u), _num(raw, v or '')
            here = qty.notna() | paid.notna()
            if n == 0:
                here |= _num(raw, 'ag_f04').eq(1) & ~some
            x = pd.DataFrame({'i': _ids(raw[hhid]).radd(prefix), 'code': code, 'f04': _num(raw, 'ag_f04'),
                              'q': qty, 'u': unit, 'v': paid})[here & take & code.isin(INPUTS)]
            for row in x.itertuples():
                label = None if pd.isna(row.q) else UNITS.get(row.u, 'Unknown' if pd.isna(row.u) else row.u)
                want[name, row.Index, q] = (row.i, INPUTS[row.code], {1: True, 2: False}.get(row.f04),
                                            row.q, label, row.v)
    return want


@pytest.fixture(scope='module')
def country():
    import lsms_library as ll
    return ll.Country('Malawi')


@pytest.fixture(scope='module')
def served(country):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return country.plot_inputs()


def _same(a, b):
    return (pd.isna(a) and pd.isna(b)) or (pd.notna(a) and pd.notna(b) and float(a) == float(b))


@pytest.mark.requires_s3
class TestReleased:

    @pytest.mark.parametrize('wave', WAVES)
    def test_every_recorded_purchase_is_one_row_and_as_recorded(self, served, country, wave):
        rows = served[served['Carrier_role'].eq(ROLE).fillna(False)].xs(wave, level='t').reset_index()
        moved, want = country.updated_ids.get(wave, {}), _purchases_in_the_files(wave)
        got = {}
        for r in rows.itertuples():
            path, row, field = re.fullmatch(
                rf'row:Malawi/{wave}/Data/(.+)@dvc:[^:]+:[0-9a-f]{{64}}:(\d+)/field:(\w+)', r.input_obs).groups()
            assert (path, int(row), field) not in got        # a purchase is on one row
            got[path, int(row), field] = r
        assert set(got) == set(want)
        for key, (i, name, f04, qty, unit, paid) in want.items():
            r = got[key]
            assert (r.i, r.input) == (moved.get(i, i), name), key
            assert _same(r.Quantity_purchased, qty) and _same(r.Value_purchased, paid), key
            assert (pd.isna(r.Unit_purchased) if unit is None else
                    r.Unit_purchased == (unit if isinstance(unit, str) else f'Input unit code {unit:.0f}')), key
            assert pd.isna(r.Purchased) if f04 is None else r.Purchased == f04, key
            assert (r.Binding_status == AFTER_NO) if f04 is False else pd.isna(r.Binding_status), key

    @pytest.mark.parametrize('wave', WAVES)
    def test_counts(self, served, wave):
        rows = served[served['Carrier_role'].eq(ROLE).fillna(False)].xs(wave, level='t')
        paid = rows['Value_purchased']
        nothing = rows[['Quantity_purchased', 'Value_purchased']].isna().all(axis=1)
        assert (len(rows), int(paid.notna().sum()), int(paid.eq(0).sum()), float(paid.sum()),
                int(nothing.sum()), int(rows['Binding_status'].eq(AFTER_NO).sum())) == COUNTS[wave]

    def test_purchase_rows_hold_nothing_else(self, served):
        rows = served[served['Carrier_role'].eq(ROLE).fillna(False)]
        filled = {c for c in rows if rows[c].notna().any()}
        assert filled == {'Purchased', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
                          'Carrier_role', 'Binding_status'}
        flat = rows.index.to_frame(index=False)
        assert flat['plot_id'].eq('Farm-level').all() and flat['u'].eq('Unknown').all()
        assert flat['crop'].eq('(not crop-specific)').all() and served.index.is_unique

    def test_the_seed_payment_is_the_acquisition_value(self, served):
        # The same money in two columns; free seed and the third source have none.
        rows = served[served['Carrier_role'].ne(ROLE).fillna(True)]
        paid = rows['Value_purchased']
        assert paid.notna().sum() == 40670 and paid.gt(0)[paid.notna()].all()
        seed = rows['Carrier_role'].eq(SEED_ROLE).fillna(False)
        assert paid[~seed].isna().all()
        pd.testing.assert_series_equal(paid[seed].astype(float), rows.loc[seed, 'Acquisition_value'].astype(float),
                                       check_names=False)
        assert set(rows.loc[paid.notna(), 'Acquisition_kind']) == {'purchase:first', 'purchase:second'}

    def test_household_totals_need_no_care_for_plots(self, served):
        # Module F records nothing by plot, and no payment is on a plot row.
        flat = served.reset_index()
        assert set(flat.loc[flat['Value_purchased'].notna(), 'plot_id']) == {'Farm-level'}

    def test_the_amounts_used_do_not_count_the_purchases(self, served):
        from lsms_library.transformations import nitrogen_kg
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            frames = [nitrogen_kg(x) for x in (
                served, served[served['Carrier_role'].ne(ROLE).fillna(True)])]
        pd.testing.assert_frame_equal(*(pd.DataFrame(f) for f in frames))
