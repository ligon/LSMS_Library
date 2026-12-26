"""GH #2126 (U15) -- Uganda 2018-19 plot_features: the unchanged-household carry.

2018-19 preloads an unchanged parcel's size from 2015-16 and does not release it,
so those parcels are served with ``Area`` NA.  Ruled 2026-12-20 (G5, G11 option
(a')): a household whose whole 2015-16 parcel set is accounted for by its
unchanged parcels carries the 2015-16 total on ONE ``plot_id='Farm-level'`` row,
a registered derivation; ``transformations.nb_plots`` and Site Q's
``plot_features.Area`` screen leave Farm-level rows out.

Tiers: config, static and synthetic (always run); held 2015-16 / 2018-19 sources
(credential gated).
"""
from __future__ import annotations

import ast
import importlib
import importlib.util
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import quantity_audit as qa
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.local_tools import scan_script_data_refs
from lsms_library.paths import countries_root
from lsms_library.transformations import farm_size, nb_plots
from tests.released_data import equal_frames, names_no_household, same_ids, same_numbers

derivations = importlib.import_module('lsms_library.derivations')

KEY = 'Uganda::plot_features::unchanged-household-carry'
NOT_CARRIED = 'Uganda::plot_features::unchanged-parcel-area-not-carried'
WAVE = '2018-19'
UGANDA = countries_root() / 'Uganda'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2126', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC2A/2B and GSEC1')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


# ---------------------------------------------------------------------------
# Synthetic households, at least one per gate.
#   1 carries: parcels 1_A, 2_A, 1_B unchanged, 3_A new with an area; parent H1
#     has three parcels (1 + 3 + 2 acres = 6 acres; 1's estimate, 9, loses to its GPS).
#   2 some_parcel_changed: 2_A increased.        3 no_gsec1_link: not in GSEC1.
#   4 count_differs: one held parcel, two in 2015-16.
#   5, 6 parent_shared.     7 parent_has_no_parcels.
#   8 parent_parcel_without_area: H8's second parcel has no area.
#   9 unchanged_parcel_has_area: an unchanged parcel served an area of its own.
#   10 size_change_unanswered: 2_A has a blank answer and nothing that shows it is
#     new; 1_A alone would match H10's one parcel.
#   11 count_differs the other way: two held parcels, one in 2015-16.
#   12 parent_shared with 13, which is in GSEC1 and has no parcel at all.
# ---------------------------------------------------------------------------

#: Location, tenure, soil, topography: preloaded for a parcel held before.
NEW_ONLY = {'A': ('s2aq6', 's2aq7', 's2aq16', 's2aq19'),
            'B': ('s2aq06', 's2aq07', 's2aq16', 's2aq19')}


def _frames():
    nan = np.nan
    a18 = pd.DataFrame(
        [(1, 1, nan, nan, 2), (1, 2, nan, nan, 2), (1, 3, 2.0, nan, nan),
         (2, 1, nan, nan, 2), (2, 2, nan, 1.0, 1), (3, 1, nan, nan, 2), (4, 1, nan, nan, 2),
         (5, 1, nan, nan, 2), (6, 1, nan, nan, 2), (7, 1, nan, nan, 2), (8, 1, nan, nan, 2),
         (9, 1, 4.0, nan, 2), (10, 1, nan, nan, 2), (10, 2, nan, nan, nan),
         (11, 1, nan, nan, 2), (11, 2, nan, nan, 2), (12, 1, nan, nan, 2)],
        columns=['hhid', 'parcelID', 's2aq4', 's2aq5', 's2aq3_1a'])
    b18 = pd.DataFrame({'hhid': [1, 8], 'parcelID': [1, 2], 's2aq04': [nan, nan],
                        's2aq05': [nan, nan], 's2aq03_1': [2, 2]})
    for src, cols in ((a18, NEW_ONLY['A']), (b18, NEW_ONLY['B'])):
        src['t0_hhid'] = 'H' + src['hhid'].astype(str)
        src[list(cols)] = nan
    gsec = pd.DataFrame({'hhid': [1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
                         't0_hhid': ['H1', 'H2', 'H4', 'H5', 'H5', 'H7', 'H8', 'H9', 'H10',
                                     'H11', 'H12', 'H12']})
    a16 = pd.DataFrame({
        'HHID':     ['H1', 'H1', 'H2', 'H2', 'H3', 'H4', 'H4', 'H5', 'H8', 'H8', 'H9', 'H10',
                     'H11', 'H12'],
        'parcelID': [1, 2, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1, 1, 1],
        'a2aq4':    [1.0, nan, 1, 1, 1, 1, 1, 1, 1, nan, 1, 1, 1, 1],
        'a2aq5':    [9.0, 3.0, 1, 1, 1, 1, 1, 1, 1, nan, 1, 1, 1, 1]})
    b16 = pd.DataFrame({'HHID': ['H1'], 'parcelID': [7], 'a2bq4': [nan], 'a2bq5': [2.0]})
    return a18, b18, gsec, a16, b16


def _gates(a18, b18, gsec, a16, b16):
    return ug._unchanged_carry({'A': a18, 'B': b18}, lambda: gsec, lambda: (a16, b16))


def _served(a18, b18):
    ca = dict(hhid='hhid', parcel_id='parcelID', area_gps='s2aq4', area_est='s2aq5')
    cb = dict(hhid='hhid', parcel_id='parcelID', area_gps='s2aq04', area_est='s2aq05')
    out = pd.concat([ug.plot_features_for_wave(WAVE, a18, None, ca),
                     ug.plot_features_for_wave(WAVE, None, b18, cb)])
    # Every parcel has another answer, except household 7's: an all-NA row.
    out['Irrigated'] = pd.array([False] * len(out), dtype='boolean')
    out.loc[(WAVE, '7', '1_A'), :] = pd.NA
    return out


def _carry():
    a18, b18, gsec, a16, b16 = _frames()
    served = _served(a18, b18)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        out = ug.unchanged_household_carry(served, {'A': a18, 'B': b18},
                                           lambda: gsec, lambda: (a16, b16))
    return served, out, [w for w in caught if issubclass(w.category, ug.UnchangedCarryWarning)]


def test_each_gate_and_the_one_carried_household():
    a18, b18, gsec, a16, b16 = _frames()
    rows, gates = ug._unchanged_carry({'A': a18, 'B': b18}, lambda: gsec, lambda: (a16, b16))
    assert gates.to_dict() == {
        '1': 'carried', '2': 'some_parcel_changed', '3': 'no_gsec1_link',
        '4': 'count_differs', '5': 'parent_shared', '6': 'parent_shared',
        '7': 'parent_has_no_parcels', '8': 'parent_parcel_without_area',
        '9': 'unchanged_parcel_has_area', '10': 'size_change_unanswered',
        '11': 'count_differs', '12': 'parent_shared'}
    assert set(gates) == {*ug.PLOT_CARRY_GATES, 'carried'}
    # The inputs: H1's three 2015-16 parcels, raw columns, keyed to 2018-19 household 1.
    assert rows.index.tolist() == [(WAVE, '1')] * 3
    assert sorted(rows['_source']) == ['AGSEC2A.dta', 'AGSEC2A.dta', 'AGSEC2B.dta']
    assert set(rows['HHID']) == {'H1'}


@pytest.mark.parametrize('letter,column', [
    (letter, column) for letter, own in (('A', ('s2aq4', 's2aq5')), ('B', ('s2aq04', 's2aq05')))
    for column in own + NEW_ONLY[letter]])
def test_any_sign_of_a_new_parcel_lets_the_household_carry(letter, column):
    # Household 10's second parcel, in either roster: refused with nothing recorded,
    # carried once it has an area or one answer asked only of a new parcel.
    a18, b18, *rest = _frames()
    if letter == 'B':
        a18 = a18[~(a18['hhid'].eq(10) & a18['parcelID'].eq(2))]
        b18 = pd.concat([b18, pd.DataFrame({'hhid': [10], 'parcelID': [2]})], ignore_index=True)
    src = {'A': a18, 'B': b18}[letter]
    row = src.index[src['hhid'].eq(10) & src['parcelID'].eq(2)]
    assert _gates(a18, b18, *rest)[1]['10'] == 'size_change_unanswered'
    src.loc[row, column] = 1.0
    assert _gates(a18, b18, *rest)[1]['10'] == 'carried'


@pytest.mark.parametrize('letter', ['A', 'B'])
@pytest.mark.parametrize('which,value', [
    *[(n, v) for n in (0, 1) for v in (0.0, -1.0, 2500.5)],       # GPS, estimate
    (2, 0), (2, 5), (3, 5), (4, 5), (5, 7), *[(n, 99) for n in (2, 3, 4, 5)]])
def test_an_unusable_value_does_not_show_a_new_parcel(letter, which, value):
    # GH #2126, review of PR #2308 (R3): a recorded 0, an undecoded code or an
    # implausible area is not a sign of a new parcel.  None occurs in the release.
    a18, b18, *rest = _frames()
    if letter == 'B':
        a18 = a18[~(a18['hhid'].eq(10) & a18['parcelID'].eq(2))]
        b18 = pd.concat([b18, pd.DataFrame({'hhid': [10], 'parcelID': [2]})], ignore_index=True)
    src = {'A': a18, 'B': b18}[letter]
    row = src.index[src['hhid'].eq(10) & src['parcelID'].eq(2)]
    own = {'A': ('s2aq4', 's2aq5'), 'B': ('s2aq04', 's2aq05')}[letter]
    src.loc[row, (own + NEW_ONLY[letter])[which]] = value
    assert _gates(a18, b18, *rest)[1]['10'] == 'size_change_unanswered'


def test_where_the_unanswered_gate_stands():
    # After some_parcel_changed, before count_differs.
    a18, b18, *rest = _frames()
    blank = pd.DataFrame({'hhid': [2, 4], 'parcelID': [9, 9]})
    _, gates = _gates(pd.concat([a18, blank], ignore_index=True), b18, *rest)
    assert gates['2'] == 'some_parcel_changed' and gates['4'] == 'size_change_unanswered'


def test_a_blank_link_in_gsec1_is_no_link():
    a18, b18, gsec, a16, b16 = _frames()
    gsec.loc[gsec['hhid'].eq(1), 't0_hhid'] = ''
    assert _gates(a18, b18, gsec, a16, b16)[1]['1'] == 'no_gsec1_link'


def test_the_carried_row_and_nothing_else_moves():
    served, out, caught = _carry()
    farm = out.index.get_level_values('plot_id') == 'Farm-level'
    assert farm.sum() == 1 and out.index.is_unique
    row = out.loc[(WAVE, '1', 'Farm-level')]
    assert row['Area'] == pytest.approx(6 * ug.HECTARES_PER_ACRE)
    assert row['AreaUnit'] == 'acres' and row['Derivation'] == KEY
    other = [c for c in out.columns if c not in ('Area', 'AreaUnit', 'Derivation')]
    assert row[other].isna().all()
    # Every served row is unchanged, dtypes included; the unchanged parcels keep Area NA.
    pd.testing.assert_frame_equal(out.loc[~farm].drop(columns='Derivation'), served)
    # Keyed: every unchanged parcel with no area in a household that carries nothing.
    # Not 9's, which 2018-19 serves an area of its own; not 2_A of household 2, which grew;
    # not 10's 2_A, whose answer is blank; not 7's, an empty row the library does not serve and a key would bring back.
    keyed = out.index[out['Derivation'].eq(NOT_CARRIED).fillna(False)]
    assert {k[1:] for k in keyed} == {
        ('2', '1_A'), ('3', '1_A'), ('4', '1_A'), ('5', '1_A'), ('6', '1_A'), ('8', '1_A'),
        ('8', '2_B'), ('10', '1_A'), ('11', '1_A'), ('11', '2_A'), ('12', '1_A')}
    assert out.loc[(WAVE, '7', '1_A')].isna().all()
    assert out.loc[keyed, 'Area'].isna().all()
    assert out['Derivation'].notna().sum() == len(keyed) + 1
    assert out.loc[(WAVE, '1'), 'Area'].drop('Farm-level').notna().sum() == 1  # the new 3_A


def test_the_refused_households_are_counted():
    served, out, caught = _carry()
    report = out.attrs['unchanged_household_carry']
    assert report['households_with_unchanged_parcel'] == 12 and report['carried'] == 1
    assert report['carried_parcels_2015_16'] == 3
    assert report['left_na'] == {g: {'parent_shared': 3, 'count_differs': 2}.get(g, 1)
                                 for g in ug.PLOT_CARRY_GATES}
    # Unchanged parcels: household 1 has three (carried), 8 and 11 two, the other nine one
    # each; 9's has an area of its own, so it is not left without one.
    assert report['unchanged_parcels'] == 16 and report['unchanged_parcels_left_na'] == 12
    assert report['unchanged_parcels_left_na_no_answer'] == 1
    assert len(caught) == 1 and '11 of 12 households' in str(caught[0].message)
    assert '12 of 16 unchanged parcels' in str(caught[0].message)


def test_the_not_carried_inputs_are_the_keyed_rows_and_say_why():
    a18, b18, gsec, a16, b16 = _frames()
    current = {'A': a18, 'B': b18}
    _, gates = ug._unchanged_carry(current, lambda: gsec, lambda: (a16, b16))
    inputs = ug._not_carried_inputs(current, gsec, gates)
    _, out, _ = _carry()
    keyed = out.index[out['Derivation'].eq(NOT_CARRIED).fillna(False)]
    assert inputs.index.names == ['t', 'i', 'plot_id'] and inputs.index.is_unique
    assert set(inputs.index) == set(keyed) | {(WAVE, '7', '1_A')}
    assert inputs['reason'].droplevel('t').to_dict() == {
        ('2', '1_A'): 'some_parcel_changed', ('3', '1_A'): 'no_gsec1_link',
        ('4', '1_A'): 'count_differs', ('5', '1_A'): 'parent_shared',
        ('6', '1_A'): 'parent_shared', ('7', '1_A'): 'parent_has_no_parcels',
        ('8', '1_A'): 'parent_parcel_without_area', ('8', '2_B'): 'parent_parcel_without_area',
        ('10', '1_A'): 'size_change_unanswered', ('11', '1_A'): 'count_differs',
        ('11', '2_A'): 'count_differs', ('12', '1_A'): 'parent_shared'}
    # Raw answers as stored: 8's second parcel is AGSEC2B's, under that file's names.
    row = inputs.loc[(WAVE, '8', '2_B')]
    assert row['_source'] == 'AGSEC2B.dta' and row['s2aq03_1'] == 2 and row['t0_hhid'] == 'H8'
    assert pd.isna(row['s2aq04']) and pd.isna(row['s2aq05'])
    # Household 3 is not in GSEC1, although the parcel file has a key for it.
    row = inputs.loc[(WAVE, '3', '1_A')]
    assert row['t0_hhid'] == 'H3' and pd.isna(row['GSEC1_t0_hhid'])
    assert inputs['GSEC1_t0_hhid'].drop('3', level='i').notna().all()


def test_the_not_carried_key_moves_no_consumer():
    _, out, _ = _carry()
    bare = out.drop(columns='Derivation')
    pd.testing.assert_frame_equal(farm_size(out), farm_size(bare))
    pd.testing.assert_frame_equal(nb_plots(out), nb_plots(bare))
    for tail in ('high', 'low'):
        a, b = (qa.implausible_quantities(f, 'Area', table='plot_features', tail=tail)
                for f in (out, bare))
        assert np.array_equal(np.asarray(a), np.asarray(b))


def test_derive_from_inputs_is_the_served_area():
    a18, b18, gsec, a16, b16 = _frames()
    rows, _ = ug._unchanged_carry({'A': a18, 'B': b18}, lambda: gsec, lambda: (a16, b16))
    served, out, _ = _carry()
    derived = ug.derive_unchanged_household_carry(rows)
    farm = out.xs('Farm-level', level='plot_id')['Area']
    pd.testing.assert_series_equal(derived, farm, check_names=False)


def test_no_unchanged_parcel_reads_nothing_and_adds_nothing():
    a18, b18, *_ = _frames()
    a18['s2aq3_1a'] = np.nan
    b18['s2aq03_1'] = np.nan

    def refuse():
        raise AssertionError('read a source with nothing to carry')

    served = _served(a18, b18)
    out = ug.unchanged_household_carry(served, {'A': a18, 'B': b18}, refuse, refuse)
    pd.testing.assert_frame_equal(out, served)
    assert 'Derivation' not in out.columns


@pytest.mark.parametrize('column', ['s2aq3_1a', 's2aq7'])
def test_a_release_without_a_column_the_carry_reads_raises(column):
    a18, b18, gsec, a16, b16 = _frames()
    served = _served(a18, b18)
    with pytest.raises(KeyError, match=column):
        ug.unchanged_household_carry(served, {'A': a18.drop(columns=column), 'B': b18},
                                     lambda: gsec, lambda: (a16, b16))


def test_a_repeated_gsec1_household_raises():
    a18, b18, gsec, a16, b16 = _frames()
    gsec = pd.concat([gsec, gsec.iloc[:1].assign(t0_hhid='H2')])
    with pytest.raises(ValueError, match='repeats'):
        ug._unchanged_carry({'A': a18, 'B': b18}, lambda: gsec, lambda: (a16, b16))


# ---------------------------------------------------------------------------
# Static: the scripts, the pins and the registry.
# ---------------------------------------------------------------------------

def _script_colmaps(path):
    found = {}
    for node in ast.walk(ast.parse(path.read_text())):
        if (isinstance(node, ast.Assign) and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id in ('colmap_2a', 'colmap_2b')):
            found[node.targets[0].id[-1].upper()] = {
                k.arg: k.value.value for k in node.value.keywords}
    return found


@pytest.mark.parametrize('wave,table', [('2018-19', ug._PLOT_CARRY_CURRENT),
                                        ('2015-16', ug._PLOT_CARRY_PARENT)])
def test_the_carry_reads_the_columns_each_wave_serves(wave, table):
    script = _script_colmaps(UGANDA / wave / '_' / 'plot_features.py')
    for letter, cols in table.items():
        for k in ('hhid', 'parcel_id', 'area_gps', 'area_est'):
            assert cols[k] == script[letter][k], (wave, letter, k)


def test_the_2018_19_script_names_every_source_it_reads():
    # String literals are what Wave._input_hash folds (scan_script_data_refs).
    refs = set(scan_script_data_refs(UGANDA / WAVE / '_' / 'plot_features.py'))
    assert {'../Data/AGSEC2A.dta', '../Data/AGSEC2B.dta', '../Data/GSEC1.dta',
            '../../2015-16/Data/AGSEC2A.dta', '../../2015-16/Data/AGSEC2B.dta'} <= refs


def test_the_derivation_is_registered():
    rec = derivations.records_for('Uganda', 'plot_features')[KEY]
    assert rec.waves == [WAVE] and rec.columns == ['Area']
    assert rec.rows == {'plot_id': 'Farm-level'}
    assert derivations.resolve_callable(rec.function).__name__ == 'derive_unchanged_household_carry'
    assert derivations.resolve_callable(rec.inputs).__name__ == 'inputs_unchanged_household_carry'
    assert ug._PLOT_CARRY_KEY == KEY


def test_the_not_carried_key_is_registered_as_a_missing_value():
    rec = derivations.records_for('Uganda', 'plot_features')[NOT_CARRIED]
    assert rec.waves == [WAVE] and rec.columns == ['Area'] and rec.rows is None
    assert derivations.resolve_callable(rec.function).__name__ == 'unchanged_parcels_not_carried'
    assert (derivations.resolve_callable(rec.inputs).__name__
            == 'inputs_unchanged_parcel_not_carried')
    assert ug._PLOT_NOT_CARRIED_KEY == NOT_CARRIED
    assert 'hold no constructed value' in rec.rule
    assert all(g in rec.rule for g in ug.PLOT_CARRY_GATES)


def test_the_inputs_serve_only_2018_19():
    with pytest.raises(ValueError, match='2018-19'):
        ug.inputs_unchanged_household_carry('2019-20')
    with pytest.raises(ValueError, match='2018-19'):
        ug.inputs_unchanged_parcel_not_carried('2019-20')


# ---------------------------------------------------------------------------
# Consumers: nb_plots and Site Q leave Farm-level rows out; farm_size sums them.
# ---------------------------------------------------------------------------

def _pf(rows):
    idx = pd.MultiIndex.from_tuples([r[:3] for r in rows], names=['t', 'i', 'plot_id'])
    return pd.DataFrame({'Area': pd.array([r[3] for r in rows], dtype='Float64')}, index=idx)


def test_nb_plots_drops_farm_level_rows_and_says_so():
    pf = _pf([('w', 'a', '1_A', 1.0), ('w', 'a', '2_A', None), ('w', 'a', 'Farm-level', 3.0),
              ('w', 'b', '1_A', 2.0), ('w', 'c', 'Farm-level', 5.0)])
    out = nb_plots(pf)
    assert out['Nb_plots'].to_dict() == {('w', 'a'): 2, ('w', 'b'): 1}
    assert out.attrs['farm_level_excluded'] == {'rows': 2, 'households_lost': 1}
    legacy = nb_plots(pf.rename_axis(['t', 'i', 'plot']))
    pd.testing.assert_frame_equal(legacy, out)
    assert legacy.attrs == out.attrs


def test_nb_plots_without_farm_level_rows_is_the_row_count():
    pf = _pf([('w', 'a', '1_A', 1.0), ('w', 'a', '2_A', None), ('w', 'b', '1_A', 2.0)])
    out = nb_plots(pf)
    pd.testing.assert_frame_equal(out, pf.groupby(['t', 'i']).size().to_frame('Nb_plots'))
    assert out.attrs['farm_level_excluded'] == {'rows': 0, 'households_lost': 0}


def test_nb_plots_farm_level_beside_seasons_and_missing_keys():
    # GH #2097 counts a plot once over its seasons and a missing key once per row;
    # GH #2126 leaves Farm-level rows out.  One frame needs both.
    idx = pd.MultiIndex.from_tuples(
        [('w', 'a', '1', 'long'), ('w', 'a', '1', 'short'), ('w', 'a', '2', 'long'),
         ('w', 'a', None, 'long'), ('w', 'a', None, 'short'),
         ('w', 'a', 'Farm-level', 'long'), ('w', 'a', 'Farm-level', 'short'),
         ('w', 'b', 'Farm-level', 'long')], names=['t', 'i', 'plot_id', 'season'])
    out = nb_plots(pd.DataFrame({'Area': 1.0}, index=idx))
    assert out['Nb_plots'].to_dict() == {('w', 'a'): 4}
    assert out['Nb_plots'].dtype == 'int64'
    assert out.attrs['farm_level_excluded'] == {'rows': 3, 'households_lost': 1}


def test_farm_size_sums_the_farm_level_area():
    pf = _pf([('w', 'a', '1_A', 1.0), ('w', 'a', '2_A', None), ('w', 'a', 'Farm-level', 3.0)])
    assert farm_size(pf)['Farm_size'].to_dict() == {('w', 'a'): 4.0}


def test_site_q_upper_tail_leaves_farm_level_out_of_the_scale_and_the_verdict():
    # 40 parcels near half a hectare and one at 150 ha: the line is 100 x max(p90, 1)
    # = 100 ha, so 150 is named.  60 Farm-level totals of 2 ha would lift p90 to 2
    # and the line to 200, and a 500 ha total would be named itself.
    rows = [('w', f'h{k}', '1_A', 0.5 if k < 36 else 0.6) for k in range(40)]
    rows += [('w', 'big', '1_A', 150.0)]
    rows += [('w', f'f{k}', 'Farm-level', 2.0) for k in range(60)]
    rows += [('w', 'fbig', 'Farm-level', 500.0)]
    pf = _pf(rows)
    flagged = qa.implausible_quantities(pf, 'Area', table='plot_features', tail='high')
    named = {pf.index[k] for k in np.flatnonzero(flagged)}
    assert named == {('w', 'big', '1_A')}


def test_site_q_lower_tail_leaves_farm_level_out_of_the_scale_and_the_verdict():
    # 40 parcels of 1 ha and one of 0.5 ha: p10 is 1, the line 0.01, nothing named.
    # 400 Farm-level totals of 100 ha would lift p10 to 100 and name the 0.5 ha
    # parcel; a 0.0001 ha total would be named itself.
    rows = [('w', f'h{k}', '1_A', 1.0) for k in range(40)] + [('w', 'small', '1_A', 0.5)]
    rows += [('w', f'f{k}', 'Farm-level', 100.0) for k in range(400)]
    rows += [('w', 'ftiny', 'Farm-level', 0.0001)]
    pf = _pf(rows)
    flagged = qa.implausible_quantities(pf, 'Area', table='plot_features', tail='low')
    assert not flagged.any()
    assert qa.audit_near_zero(pf, 'Area', country='X', table='plot_features') == []


def test_site_q_without_farm_level_rows_is_unchanged():
    rows = [('w', f'h{k}', '1_A', 0.5) for k in range(40)] + [('w', 'big', '1_A', 150.0)]
    pf = _pf(rows)
    flagged = qa.implausible_quantities(pf, 'Area', table='plot_features', tail='high')
    assert {pf.index[k] for k in np.flatnonzero(flagged)} == {('w', 'big', '1_A')}


# ---------------------------------------------------------------------------
# Held sources.
# ---------------------------------------------------------------------------

#: Every 2018-19 household with a parcel that "remained the same", by its first
#: failed gate (2026-12-22).  Before ``size_change_unanswered`` was a gate, 145 of
#: its 191 households failed count_differs and 46 carried.
HELD_GATES = {'no_gsec1_link': 37, 'parent_has_no_parcels': 134, 'parent_shared': 3,
              'some_parcel_changed': 115, 'size_change_unanswered': 191,
              'count_differs': 594, 'parent_parcel_without_area': 1,
              'unchanged_parcel_has_area': 0, 'carried': 846}


@needs_data
@names_no_household
def test_held_gates_and_carried_total():
    current = {'A': ug._uganda_cover('2018-19/Data/AGSEC2A.dta'),
               'B': ug._uganda_cover('2018-19/Data/AGSEC2B.dta')}
    rows, gates = ug._unchanged_carry(
        current, lambda: ug._uganda_cover('2018-19/Data/GSEC1.dta'),
        lambda: (ug._uganda_cover('2015-16/Data/AGSEC2A.dta'),
                 ug._uganda_cover('2015-16/Data/AGSEC2B.dta')))
    counts = gates.value_counts().to_dict()
    assert {g: counts.get(g, 0) for g in HELD_GATES} == HELD_GATES
    parcels, acres = len(rows), float(ug.derive_unchanged_household_carry(rows).sum())
    assert parcels == 1565
    assert acres == pytest.approx(1235.02, abs=0.01)


@needs_data
@names_no_household
def test_held_served_rows_join_their_inputs():
    from lsms_library import Country
    c = Country('Uganda')
    pf = c.plot_features(waves=[WAVE])
    plots = set(pf.index.get_level_values('plot_id'))
    has_farm_rows = 'Farm-level' in plots
    assert has_farm_rows
    farm = pf.xs('Farm-level', level='plot_id')
    farm_rows, unique = len(farm), bool(pf.index.is_unique)
    assert farm_rows == 846 and unique
    keyed = bool(farm['Derivation'].eq(KEY).fillna(False).all())
    assert keyed
    rest = pf.drop('Farm-level', level='plot_id')
    other_keys = set(rest['Derivation'].dropna())
    assert other_keys == {NOT_CARRIED}
    derived = ug.derive_unchanged_household_carry(c.derivation_inputs(KEY, wave=WAVE))
    served = farm['Area'].droplevel([n for n in farm.index.names if n not in ('t', 'i')])
    served = served.reorder_levels(['t', 'i'])
    ids_agree = same_ids(derived.index, served.index)
    assert ids_agree
    areas_agree = same_numbers(derived.loc[served.index], served, atol=1e-8)
    assert areas_agree
    excluded = nb_plots(pf).attrs['farm_level_excluded']
    assert excluded == {'rows': 846, 'households_lost': 0}


#: The 2,097 parcels by their household's reason: ``{reason: (parcels, households)}``.
HELD_NOT_CARRIED = {
    'no_gsec1_link': (60, 37), 'parent_has_no_parcels': (187, 134),
    'parent_shared': (5, 3), 'some_parcel_changed': (185, 115),
    'size_change_unanswered': (375, 191), 'count_differs': (1283, 594),
    'parent_parcel_without_area': (2, 1)}


def _keyed(pf):
    return pf[pf['Derivation'].eq(NOT_CARRIED).fillna(False)]


@needs_data
@names_no_household
def test_held_not_carried_parcels_are_counted_on_every_read():
    from lsms_library import Country, Feature
    first = Country('Uganda').plot_features()       # builds where the cache is cold
    warm = Country('Uganda').plot_features()
    one = Country('Uganda').plot_features(waves=[WAVE])
    feature = Feature('plot_features')(['Uganda'])
    for name, pf in {'first': first, 'warm': warm, 'one wave': one, 'Feature': feature}.items():
        summary = pf.attrs['derivations']['Uganda']
        # 2,097 less two parcels with no answer in any column, which are not served.
        stated = (summary[NOT_CARRIED]['rows'], summary[KEY]['rows'])
        assert stated == (2095, 846), name
        keyed = _keyed(pf)
        rows, no_area = len(keyed), bool(keyed['Area'].isna().all())
        assert rows == 2095 and no_area, name
        waves = set(keyed.index.get_level_values('t'))
        assert waves == {WAVE}, name
        parcels = pf.index.get_level_values('plot_id') != 'Farm-level'
        served = int(((pf.index.get_level_values('t') == WAVE) & parcels).sum())
        assert served == 5799, name   # the key adds no row
    same = equal_frames(first, warm)
    assert same


@needs_data
@names_no_household
def test_held_reasons_partition_the_not_carried_parcels():
    from lsms_library import Country
    c = Country('Uganda')
    pf = c.plot_features(waves=[WAVE])
    keyed = _keyed(pf)
    inputs = c.derivation_inputs(NOT_CARRIED, wave=WAVE)
    extra = [n for n in keyed.index.names if n not in ('t', 'i', 'plot_id')]
    served = set(keyed.index.droplevel(extra).reorder_levels(['t', 'i', 'plot_id']))
    every = set(inputs.index)
    unique, contained = bool(inputs.index.is_unique), served < every
    assert unique and contained
    unserved = every - served
    n_unserved = len(unserved)
    assert n_unserved == 2
    absent = unserved.isdisjoint(pf.index.droplevel(extra).reorder_levels(['t', 'i', 'plot_id']))
    assert absent
    no_area = bool(inputs[['s2aq4', 's2aq5', 's2aq04', 's2aq05']].isna().all(axis=None))
    assert no_area
    hh = inputs.reset_index().groupby('reason')['i'].agg(['size', 'nunique'])
    counts = {reason: (int(size), int(n)) for reason, size, n in hh.itertuples()}
    assert counts == HELD_NOT_CARRIED
    refused = {g: n for g, n in HELD_GATES.items() if n and g != 'carried'}
    households = {reason: n for reason, (_, n) in counts.items()}
    parcels = sum(size for size, _ in counts.values())
    assert households == refused and parcels == 2097
