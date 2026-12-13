"""GH #1696 item 2: Mali 2018-19 s16a parcel inorganic fertilizer on plot_inputs.

Ruling (@ligon, 2026-12-01): serve the s16a parcel fertilizer amounts as plot
rows of the existing ``plot_inputs`` table, on their own household x field x
parcel keys, beside the s16b ``plot_id='Farm-level'`` household rows, never
summed with them and never allocated from them.

``TestRules`` and ``TestTransforms`` use invented frames and need no data.
``TestServed`` (``requires_s3``) builds the real table and checks it against an
ORACLE that reads ``s16a``/``s16b`` itself and imports nothing from ``Mali/_``:
it spells ``i`` and ``plot_id`` itself and decodes the s16a unit codes with its
own table.  Counts are the decision packet's (issue body, November 25).
"""
from __future__ import annotations

import importlib.util
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import transformations as T
from lsms_library.local_tools import get_dataframe

ROOT = Path(__file__).resolve().parents[1]
MALI = ROOT / 'lsms_library/countries/Mali'
FARM = 'Farm-level'
CROP_NA = '(not crop-specific)'
USE = 'Inorganic Fertilizer?'
#: s16aq29 a-d -> the s16b public label of the same category (16A.29 asks uree,
#: phosphates, NPK/Formule unique, "DAP ou d'autres engrais chimiques").
SLOTS = {'s16aq29a': ('Urea', 'Engrais inorganiques - Ur\u00e9e'),
         's16aq29b': ('Engrais inorganiques - Phosphates', 'Engrais inorganiques - Phosphates'),
         's16aq29c': ('NPK', 'Engrais inorganiques - NPK/Formule unique'),
         's16aq29d': ('DAP et autres engrais inorganiques', 'DAP et autres engrais inorganiques')}


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def mali(monkeypatch):
    assert Path(ll.__file__).resolve().is_relative_to(ROOT), ll.__file__
    module = _load('mali_gh1696_source', MALI / '_/mali.py')
    # The categorical helpers resolve their tables from the wave script's cwd.
    monkeypatch.chdir(MALI / '2018-19/_')
    return module


def s16a(*rows):
    """Invented s16a rows, decoded as get_dataframe(convert_categoricals=True)."""
    base = dict(grappe=1, menage=2, s16aq02=1, s16aq03=1, s16aq27=None)
    for stem in SLOTS:
        base[stem + '1'] = np.nan
        base[stem + '2'] = None
    return pd.DataFrame([{**base, **row} for row in rows])


def flat(frame):
    return frame.reset_index()


class TestRules:

    @pytest.mark.parametrize('answer, applied', [('Oui', True), ('Non', False)])
    def test_use_answer_row_yes_and_no(self, mali, answer, applied):
        got = mali.ehcvm_parcel_inorganic_inputs(s16a(dict(s16aq27=answer)))
        assert len(got) == 1
        row = flat(got).iloc[0]
        assert (row['t'], row['i'], row['plot_id'], row['input'], row['crop']) == (
            '2018-19', '1002', '1_1', USE, CROP_NA)
        assert row['Applied'] is applied or row['Applied'] == applied
        assert pd.isna(row['Quantity']) and row['u'] == 'Unknown'

    def test_missing_answer_and_no_amount_is_no_row(self, mali):
        assert len(mali.ehcvm_parcel_inorganic_inputs(s16a({}))) == 0

    def test_type_rows_keep_zero_map_units_and_leave_applied_na(self, mali):
        got = flat(mali.ehcvm_parcel_inorganic_inputs(s16a(dict(
            s16aq27='Oui', s16aq29a1=2.5, s16aq29a2='Kilogramme', s16aq29b1=0.0,
            s16aq29c1=1.0, s16aq29c2='Sac', s16aq29d1=0.5, s16aq29d2='Tonne'))))
        types = got[got['input'] != USE].set_index('input')
        assert types.loc['Urea', ['Quantity', 'u']].tolist() == [2.5, 'Kg']
        # A zero is the form's "type not used" and is served, as in the EAC-I waves.
        assert types.loc['Engrais inorganiques - Phosphates', ['Quantity', 'u']].tolist() == [0.0, 'Unknown']
        assert types.loc['NPK', ['Quantity', 'u']].tolist() == [1.0, 'Sac']
        assert types.loc['DAP et autres engrais inorganiques', ['Quantity', 'u']].tolist() == [0.5, 'Tonne']
        assert types['Applied'].isna().all()
        assert set(got['plot_id']) == {'1_1'} and set(got['crop']) == {CROP_NA}
        for name in ('Purchased', 'Quantity_purchased', 'Improved'):
            assert got[name].isna().all(), name

    def test_generic_sack_and_other_get_no_kg_factor(self, mali):
        got = flat(mali.ehcvm_parcel_inorganic_inputs(s16a(dict(
            s16aq27='Oui', s16aq29d1=3.0, s16aq29d2='Sac', s16aq29a1=1.0, s16aq29a2='Autre'))))
        assert set(got['u']) == {'Unknown', 'Sac', 'Autre'}
        assert T.nitrogen_kg(got.set_index(['t', 'i', 'plot_id', 'input', 'crop'])).empty

    def test_unit_without_amount_is_not_a_row(self, mali):
        got = flat(mali.ehcvm_parcel_inorganic_inputs(s16a(dict(
            s16aq27='Oui', s16aq29a2='Sac', s16aq29d1=4.0, s16aq29d2='Kilogramme'))))
        assert sorted(got['input']) == sorted([USE, 'DAP et autres engrais inorganiques'])

    def test_plot_id_is_plot_features_spelling(self, mali):
        src = s16a(dict(grappe=12, menage=3, s16aq02=2, s16aq03=10, s16aq27='Non'))
        features = src.assign(s16aq47=np.nan, s16aq45=np.nan, s16aq09a=np.nan, s16aq09b=np.nan)
        colmap = dict(grappe='grappe', menage='menage', field_no='s16aq02', parcel_no='s16aq03',
                      area_gps='s16aq47', gps_measured='s16aq45', area_est='s16aq09a',
                      area_est_unit='s16aq09b')
        pf = mali.plot_features_for_wave('2018-19', features, colmap)
        got = mali.ehcvm_parcel_inorganic_inputs(src)
        key = ['t', 'i', 'plot_id']
        assert flat(got)[key].values.tolist() == flat(pf)[key].values.tolist() == [['2018-19', '12003', '2_10']]

    def test_labels_are_the_s16b_public_labels(self, mali):
        adapter = _load('mali_gh1696_s16b', MALI / '_/s16b_header_adapter.py')
        assert [(a + '1', a + '2', public) for a, (public, _) in SLOTS.items()] == [
            tuple(slot) for slot in mali.EHCVM_PARCEL_INORGANIC]
        for public, native in SLOTS.values():
            assert adapter.PUBLIC_LABELS[native] == (public, CROP_NA)

    @pytest.mark.parametrize('row, match', [
        (dict(s16aq27='Peut-etre'), 'not Oui/Non'),
        (dict(s16aq27='Oui', s16aq29a1=1.0, s16aq29a2='Boite'), 'u table'),
        (dict(s16aq02=np.nan, s16aq27='Oui'), 'no field/parcel'),
    ])
    def test_refusals(self, mali, row, match):
        with pytest.raises(ValueError, match=match):
            mali.ehcvm_parcel_inorganic_inputs(s16a(row))

    def test_keyless_empty_placeholder_is_dropped(self, mali):
        got = mali.ehcvm_parcel_inorganic_inputs(s16a(dict(s16aq02=np.nan, s16aq03=np.nan),
                                                     dict(s16aq27='Non')))
        assert flat(got)['plot_id'].tolist() == ['1_1']


def household_rows():
    """Invented s16b Farm-level rows with the s16b public column set and dtypes."""
    index = pd.MultiIndex.from_arrays([
        pd.array(['2018-19'] * 2, dtype='string'), pd.array(['1002'] * 2, dtype='string'),
        pd.array([FARM] * 2, dtype='string'),
        pd.array(['Urea', 'DAP et autres engrais inorganiques'], dtype='string'),
        pd.array([CROP_NA] * 2, dtype='string')], names=['t', 'i', 'plot_id', 'input', 'crop'])
    frame = pd.DataFrame({
        'Quantity': np.array([100.0, 10.0]), 'u': pd.array(['Kilogramme'] * 2, dtype='string'),
        'Purchased': pd.array([True, False], dtype='boolean'),
        'Quantity_purchased': np.array([100.0, np.nan]),
        'Improved': pd.array([pd.NA] * 2, dtype='boolean'),
        'Applied': pd.array([True, True], dtype='boolean'),
        'Unit_purchased': pd.array(['Kilogramme', pd.NA], dtype='string'),
        'Received_as_gift': pd.array([False, True], dtype='boolean'),
        'Quantity_received_as_gift': np.array([np.nan, 10.0]),
        'Unit_received_as_gift': pd.array([pd.NA, 'Kilogramme'], dtype='string'),
        'Input_native': pd.array(['Engrais inorganiques - Ur\u00e9e',
                                  'DAP et autres engrais inorganiques'], dtype='string'),
        'input_code_native': pd.array([3, 6], dtype='Int64')}, index=index)
    frame.attrs = {'invented': True}
    return frame


class TestCombine:

    @pytest.fixture
    def parcels(self, mali):
        return mali.ehcvm_parcel_inorganic_inputs(s16a(
            dict(s16aq27='Oui', s16aq29a1=30.0, s16aq29a2='Kilogramme', s16aq29d1=1.0, s16aq29d2='Sac'),
            dict(s16aq03=2, s16aq27='Oui', s16aq29a1=20.0, s16aq29a2='Kilogramme')))

    def test_household_rows_unchanged_and_nothing_allocated(self, mali, parcels):
        household = household_rows()
        got = mali.ehcvm_plot_inputs_with_parcels(household, parcels)
        assert len(got) == len(household) + len(parcels)
        pd.testing.assert_frame_equal(got.iloc[:len(household)], household)
        assert got.attrs == household.attrs
        on_parcels = got[got.index.get_level_values('plot_id') != FARM]
        for name in ('Purchased', 'Quantity_purchased', 'Received_as_gift',
                     'Quantity_received_as_gift', 'Unit_purchased', 'Unit_received_as_gift',
                     'Input_native', 'input_code_native', 'Improved'):
            assert on_parcels[name].isna().all(), name
        assert (got.dtypes == household.dtypes).all()
        # The household's 100 kg urea is not on any parcel; the parcels keep 30 and 20.
        urea = got.xs('Urea', level='input')['Quantity']
        assert urea.to_dict() == {('2018-19', '1002', FARM, CROP_NA): 100.0,
                                  ('2018-19', '1002', '1_1', CROP_NA): 30.0,
                                  ('2018-19', '1002', '1_2', CROP_NA): 20.0}

    def test_refuses_mixed_grains(self, mali, parcels):
        household = household_rows()
        with pytest.raises(ValueError, match='never be plot_id Farm-level'):
            mali.ehcvm_plot_inputs_with_parcels(household, household)
        with pytest.raises(ValueError, match='must all be plot_id Farm-level'):
            mali.ehcvm_plot_inputs_with_parcels(parcels.reindex(columns=household.columns), parcels)


class TestTransforms:
    """The combined frame keeps the grains apart in the existing transforms."""

    @pytest.fixture
    def combined(self, mali):
        parcels = mali.ehcvm_parcel_inorganic_inputs(s16a(
            dict(s16aq27='Oui', s16aq29a1=30.0, s16aq29a2='Kilogramme'),
            dict(s16aq03=2, s16aq27='Oui', s16aq29a1=20.0, s16aq29a2='Kilogramme')))
        # Urea only: the expected N then owes nothing to whatever share the DAP
        # catch-all carries (item 1 of the same issue sets it separately).
        household = household_rows().iloc[:1].assign(u=pd.array(['Kg'], dtype='string'))
        return mali.ehcvm_plot_inputs_with_parcels(household, parcels)

    def test_nitrogen_kg_does_not_sum_the_grains(self, combined):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            got = T.nitrogen_kg(combined)['Nitrogen_kg']
        urea = T._NITROGEN_CONTENT['urea']
        assert got.round(6).to_dict() == {('2018-19', '1002', FARM): round(100 * urea, 6),
                                          ('2018-19', '1002', '1_1'): round(30 * urea, 6),
                                          ('2018-19', '1002', '1_2'): round(20 * urea, 6)}

    def test_fertilizer_rate_never_reaches_farm_level(self, combined):
        index = pd.MultiIndex.from_tuples([('2018-19', '1002', '1_1'), ('2018-19', '1002', '1_2')],
                                          names=['t', 'i', 'plot_id'])
        features = pd.DataFrame({'Area': [0.5, 0.25]}, index=index)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            got = T.fertilizer_rate(combined, features, on='plot')['Nitrogen_kg_per_ha']
        urea = T._NITROGEN_CONTENT['urea']
        assert got.round(6).to_dict() == {('2018-19', '1002', '1_1'): round(30 * urea / 0.5, 6),
                                          ('2018-19', '1002', '1_2'): round(20 * urea / 0.25, 6)}


# --------------------------------------------------------------------------- served

UNIT_BY_CODE = {1: 'Kg', 2: 'Tonne', 3: 'Sac', 4: 'Autre'}   # own card, then the u table


def _hh(frame):
    return (frame['grappe'].astype(int).astype(str) + '0'
            + frame['menage'].astype(int).map('{:02d}'.format))


@pytest.mark.requires_s3
class TestServed:

    @pytest.fixture(scope='class')
    def built(self):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return ll.Country('Mali').plot_inputs()

    @pytest.fixture(scope='class')
    def raw(self):
        wave = MALI / '2018-19/Data'
        return (get_dataframe(wave / 's16a_me_mli2018.dta', convert_categoricals=False),
                get_dataframe(wave / 's16b_me_mli2018.dta', convert_categoricals=False))

    @pytest.fixture(scope='class')
    def wave(self, built):
        return built.xs('2018-19', level='t').reset_index()

    @pytest.fixture
    def inorganic(self, wave):
        labels = {USE, *(public for public, _ in SLOTS.values())}
        return wave[wave['plot_id'].ne(FARM) & wave['input'].isin(labels)]

    def test_counts_match_the_decision_packet(self, wave, raw, inorganic):
        _, b = raw
        parcels = inorganic
        answers = parcels[parcels['input'] == USE]
        assert len(wave[wave['plot_id'] == FARM]) == len(b) == 12507
        assert len(answers) == answers[['i', 'plot_id']].drop_duplicates().shape[0] == 7323
        assert answers['i'].nunique() == 3215
        assert answers['Applied'].value_counts().to_dict() == {False: 4107, True: 3216}
        positive = parcels[parcels['Quantity'].gt(0).fillna(False)]
        assert positive[['i', 'plot_id']].drop_duplicates().shape[0] == 3216
        assert len(parcels) == 7323 + 12859

    def test_every_inorganic_parcel_row_matches_the_oracle(self, inorganic, raw):
        a, _ = raw
        hh, plot = _hh(a), a['s16aq02'].astype(int).astype(str) + '_' + a['s16aq03'].astype(int).astype(str)
        rows = []
        for k in range(len(a)):
            answer = a['s16aq27'].iloc[k]
            rows.append((hh.iloc[k], plot.iloc[k], USE, np.nan, 'Unknown', answer == 1))
            for stem, (public, _) in SLOTS.items():
                q = a[stem + '1'].iloc[k]
                if pd.notna(q):
                    c = a[stem + '2'].iloc[k]
                    rows.append((hh.iloc[k], plot.iloc[k], public, float(q),
                                 UNIT_BY_CODE[int(c)] if pd.notna(c) else 'Unknown', pd.NA))
        expected = pd.DataFrame(rows, columns=['i', 'plot_id', 'input', 'Quantity', 'u', 'Applied'])
        got = inorganic[expected.columns.tolist() + ['crop']]
        assert set(got['crop']) == {CROP_NA}
        key = ['i', 'plot_id', 'input']
        merged = expected.merge(got, on=key, how='outer', suffixes=('_x', '_y'), indicator=True)
        assert merged['_merge'].eq('both').all()
        assert np.allclose(merged['Quantity_x'].astype(float), merged['Quantity_y'].astype(float),
                           equal_nan=True, rtol=0, atol=0)
        assert (merged['u_x'] == merged['u_y']).all()
        def spelled(values):
            return [None if pd.isna(v) else bool(v) for v in values]
        assert spelled(merged['Applied_x']) == spelled(merged['Applied_y'])

    def test_catchall_is_reported_at_both_grains(self, raw):
        a, b = raw
        parcel = set(_hh(a)[a['s16aq29d1'] > 0])
        house = set(_hh(b)[(b['s16bq01'] == 6) & (b['s16bq02'] == 1) & (b['s16bq03a'] > 0)])
        assert (len(parcel & house), len(parcel - house), len(house - parcel)) == (989, 262, 2)
        assert int((a['s16aq29d2'] == 3).sum()) == 1173

    def test_parcel_keys_are_plot_features_keys(self, wave):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            pf = ll.Country('Mali').plot_features().xs('2018-19', level='t').reset_index()
        parcels = wave[wave['plot_id'] != FARM]
        assert set(map(tuple, parcels[['i', 'plot_id']].values)) == set(
            map(tuple, pf[['i', 'plot_id']].values))
