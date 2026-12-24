"""Malawi GH #1967. Plot units, other livestock and individual seven-day hours."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import quantity_audit as q
from lsms_library.countries.Malawi._ import malawi as mw
from lsms_library.feature import _load_global_columns
from lsms_library.local_tools import data_root, get_dataframe


AREA = 'Malawi::plot_features::blank-area-unit-acres'
HOURS = 'Malawi::people_last7days::partial-sum-hours'
WAVES = ['2010-11', '2013-14', '2016-17', '2019-20', '2024-25']


def _plots(rows):
    frame = pd.DataFrame(rows, columns=['plotkey', 'ag_c04a', 'ag_c04b', 'ag_c04c'])
    colmap = dict(area_est='ag_c04a', area_unit='ag_c04b', area_gps='ag_c04c')
    out = mw.plot_features_for_wave('2010-11', frame.assign(hhid='h'), None, colmap)
    return out.droplevel(['t', 'i'])


def test_plot_estimate_and_unit_follow_their_own_sources():
    out = _plots([
        ('gps', 3, None, 2), ('zero GPS', 10, 2, 0), ('blank', 1, ' ', None),
        ('zero estimate', 0, None, None), ('acre', 1, 1, None), ('ha', 1, 2, None),
        ('square', 2500, 3, None), ('bad GPS', 1, 2, 2501),
        ('other', 1, 4, None), ('malformed', 1, 'bad', None), ('unknown', 1, 99, None),
        ('limit', 2500, None, 2500), ('empty', None, None, None),
    ])
    acre = mw.ACRES_TO_HECTARES
    assert out.loc['gps', 'Area'] == 2 * acre
    assert out.loc['gps', 'AreaSelfReported'] == 3 * acre
    assert out.loc['zero GPS', 'Area'] == 0
    assert out.loc['zero GPS', 'AreaSelfReported'] == 10
    assert out.loc['limit', 'Area'] == 2500 * acre
    assert pd.isna(out.loc['limit', 'AreaSelfReported'])
    for key, area, unit in [('blank', acre, 'acres'), ('zero estimate', 0, 'acres'),
                            ('acre', acre, 'acres'), ('ha', 1, 'hectares'),
                            ('square', 0.25, 'square meters'), ('bad GPS', 1, 'hectares')]:
        assert out.loc[key, 'Area'] == out.loc[key, 'AreaSelfReported'] == area
        assert out.loc[key, 'AreaUnit'] == unit
    assert out.loc[['gps', 'zero GPS', 'limit'], 'AreaUnit'].eq('acres').all()
    assert out.loc[['other', 'malformed', 'unknown', 'empty'],
                   ['Area', 'AreaSelfReported', 'AreaUnit']].isna().all().all()
    assert out.Derivation.dropna().to_dict() == {
        'gps': AREA, 'blank': AREA, 'zero estimate': AREA}


def test_plot_stamp_and_trace_follow_first_usable_estimate(monkeypatch):
    rows = [('a', None, None, 1), ('a', 2, None, None),
            ('b', 3, 2, None), ('b', 4, None, None),
            ('c', 1001, 2, None), ('c', 5, ' ', 7), ('c', 6, None, None)]
    out = _plots(rows)
    assert out.loc['a', 'Derivation'] == AREA
    assert out.loc['b', 'AreaSelfReported'] == 3
    assert pd.isna(out.loc['b', 'Derivation'])
    raw = pd.DataFrame(rows, columns=['plot_id', 'ag_c04a', 'ag_c04b', 'ag_c04c'])
    raw = raw.assign(t='2010-11', i='h').set_index(['t', 'i', 'plot_id'])
    monkeypatch.setattr(mw, '_plot_hours_sources', lambda *args: [(raw, 'C')])
    inputs = mw.inputs_blank_area_unit_acres('2010-11').droplevel(['t', 'i'])
    assert inputs.index.equals(out.Derivation.dropna().index)
    assert inputs.ag_c04a.to_dict() == {'a': 2, 'c': 5}
    assert pd.isna(inputs.loc['a', 'ag_c04c'])
    assert inputs.loc['c', 'ag_c04c'] == 7


def test_other_uses_the_same_gate_as_every_other_species():
    raw = pd.DataFrame({
        'hhid': ['owner', 'sold', 'prior', 'zero', 'unmapped'],
        'ag_r0a': [318, 318, 318, 318, 999], 'ag_r01': [1, 2, 2, 2, 1],
        'ag_r16': [None, 1, None, 0, None], 'ag_r07': [None, None, 2, 0, 1],
    })
    block = mw._livestock_block(raw, hhid='hhid', animalcode='ag_r0a', t='2010-11')
    rows = mw.assemble_livestock('2010-11', [block]).droplevel('t')
    assert set(rows.index) == {('owner', 'Other'), ('sold', 'Other')}
    assert rows.HeadCount.isna().all()
    assert rows.loc[('owner', 'Other'), 'RaisedOrOwned']
    assert rows.loc[('sold', 'Other'), 'HeadSold'] == 1


def test_modern_hours_sum_partial_complete_and_zero_with_unknown_age():
    labor = pd.DataFrame({
        'id': 'h', 'pid': [1, 2, 3, 4], 'hh_e07a': [0, 1, None, None],
        'hh_e07b': [None, 2, None, None], 'hh_e07c': [None, 3, None, None],
        'hh_e08': [None, 1, None, None], 'hh_e09': [None, 2, 5, None],
        'hh_e10': [None, 7000, None, None], 'hh_e11': [None, 2, None, None],
    })
    roster = pd.DataFrame({'id': 'h', 'pid': [1, 2, 3], 'hh_b05a': [None, 5, 4]})
    block = mw._people_last7days_block(
        labor, hhid='id', pid='pid', t='2016-17', layout='modern',
        roster=roster, roster_hhid='id', roster_pid='pid')
    out = mw.assemble_people_last7days('2016-17', [block]).droplevel(['t', 'i'])
    assert out.loc['1', 'farm_hrs'] == 0 and not out.loc['1', 'farm_work']
    assert pd.isna(out.loc['1', 'working_age']) and pd.isna(out.loc['4', 'working_age'])
    assert out.loc['2', 'working_age'] and not out.loc['3', 'working_age']
    assert out.loc['2', ['farm_hrs', 'SB_hrs', 'wage_hrs']].tolist() == [6, 3, 7002]
    assert out.loc['3', 'SB_hrs'] == 5 and out.loc['4'].isna().all()
    assert out.Derivation.dropna().to_dict() == dict.fromkeys(['1', '2', '3'], HOURS)


@pytest.mark.parametrize('wave,hhid,pid,prefix', [
    ('2016-17', 'case_id', 'pid', 'cs-17-'),
    ('2016-17', 'y3_hhid', 'id_code', None),
    ('2019-20', 'case_id', 'PID', 'cs-19-'),
    ('2019-20', 'y4_hhid', 'id_code', None),
])
def test_modern_roster_requires_the_age_column_even_when_all_ages_are_blank(
        wave, hhid, pid, prefix):
    roster = pd.DataFrame({hhid: ['h'], pid: [1], 'hh_b05a': [None]})
    labor = roster[[hhid, pid]].assign(
        hh_e07a=1, hh_e07b=0, hh_e07c=0, hh_e08=0, hh_e09=0, hh_e10=0, hh_e11=0)

    def block(half):
        return mw._people_last7days_block(
            labor, t=wave, hhid=hhid, pid=pid, layout='modern', i_prefix=prefix,
            roster=half, roster_hhid=hhid, roster_pid=pid)

    result = block(roster)
    assert pd.isna(result.working_age.item()) and result.farm_hrs.item() == 1
    with pytest.raises(KeyError, match='hh_b05a'):
        block(roster.drop(columns='hh_b05a'))


def test_the_visit_2_age_decides_only_where_visit_1_is_blank():
    roster = pd.DataFrame({'id': 'h', 'pid': [1, 2, 3, 4, 5], 'hh_b05a': [4, 5, None, None, None],
                           'hh_b06_3a': [5, 4, 5, 4, None]})
    labor = roster[['id', 'pid']].assign(
        hh_e07a=1, hh_e07b=0, hh_e07c=0, hh_e08=0, hh_e09=0, hh_e10=0, hh_e11=0)

    def working_age(half, **kwargs):
        return mw._people_last7days_block(
            labor, t='2016-17', hhid='id', pid='pid', layout='modern', roster=half,
            roster_hhid='id', roster_pid='pid', **kwargs).working_age.tolist()

    visit2 = dict(roster_age_visit2='hh_b06_3a')
    assert working_age(roster, **visit2) == [False, True, True, False, pd.NA]
    assert working_age(roster) == [False, True, pd.NA, pd.NA, pd.NA]
    with pytest.raises(KeyError, match='hh_b06_3a'):
        working_age(roster.drop(columns='hh_b06_3a'), **visit2)
    with pytest.raises(ValueError, match='people_last7days: no Visit 2 age was read .hh_b06_3a'):
        working_age(roster.assign(hh_b06_3a=None), **visit2)


@pytest.mark.parametrize('layout,columns', [
    ('legacy', ['hh_e07', 'hh_e08', 'hh_e10', 'hh_e11']),
    ('modern', ['hh_e07a', 'hh_e07b', 'hh_e07c', 'hh_e08', 'hh_e09', 'hh_e10', 'hh_e11']),
])
def test_hours_require_each_source_column_but_allow_unanswered_cells(layout, columns):
    labor = pd.DataFrame({c: [None] for c in columns})
    labor['hh_e10'] = 2
    assert mw.derive_partial_sum_hours(labor, layout).wage_hrs.item() == 2
    for field in columns:
        with pytest.raises(KeyError, match=field):
            mw.derive_partial_sum_hours(labor.drop(columns=field), layout)


def test_legacy_single_answers_do_not_trigger_the_multi_activity_key():
    labor = pd.DataFrame({
        'id': 'h', 'pid': [1, 2, 3, 4], 'hh_e02': ['', 'X', None, ''],
        'hh_e07': [3, None, None, None], 'hh_e08': [4, None, None, None],
        'hh_e10': [None, None, 0, 2], 'hh_e11': [None, None, None, 5],
    })
    block = mw._people_last7days_block(labor, hhid='id', pid='pid', t='2013-14', layout='legacy')
    out = mw.assemble_people_last7days('2013-14', [block]).droplevel(['t', 'i'])
    assert out.loc['1', 'working_age'] and not out.loc['2', 'working_age']
    assert pd.isna(out.loc['3', 'working_age'])
    assert out.loc['1', ['farm_hrs', 'SB_hrs']].tolist() == [3, 4]
    assert out.loc['3', 'wage_hrs'] == 0 and out.loc['4', 'wage_hrs'] == 7
    assert out.Derivation.dropna().to_dict() == {'3': HOURS, '4': HOURS}


@pytest.mark.parametrize('column', ['farm_hrs', 'SB_hrs', 'wage_hrs'])
@pytest.mark.usefixtures("site_q_detail")
def test_site_q_individual_hours_are_report_only_and_strict_audits_redact(monkeypatch, column):
    monkeypatch.delenv('LSMS_QUANTITY_STRICT', raising=False)
    monkeypatch.setattr(q, '_QUANTITY_LEDGER', {})
    frame = pd.DataFrame({
        'i': 'private-household', 't': 'wave', 'pid': ['private-person', *range(31)],
        column: [7000, 0, 0.000001, *([20] * 29)], 'age': [9999, *([2] * 31)],
    }).set_index(['t', 'i', 'pid'])
    before = frame.copy(deep=True)
    context = dict(table='people_last7days', country='Malawi')
    with pytest.warns(q.QuantityImplausibleWarning, match='pid=private-person') as raised:
        assert q.check_quantities(frame, **context) is frame
    assert 'positive reports of hours' in str(raised[0].message)
    assert 'reference period' in str(raised[0].message)
    [report] = q.quantity_reports(**context)
    assert report['column'] == column and report['direction'] == 'high'
    [offender] = report['offenders']
    assert offender['pid'] == 'private-person' and offender['reference'] == 20
    monkeypatch.setenv('LSMS_QUANTITY_STRICT', '1')
    with pytest.raises(q.QuantityImplausibleError, match='pid=private-person'):
        q.check_quantities(frame, **context)
    with q._site_q_strict_audit_summary(), pytest.raises(q.QuantityImplausibleError) as strict:
        q.check_quantities(frame, **context)
    assert 'private-' not in str(strict.value) and '7,000' not in str(strict.value)
    pd.testing.assert_frame_equal(frame, before, check_exact=True)


def test_hours_screen_names_only_finite_outliers():
    hours = pd.array([float('inf'), -float('inf'), None, 7000, *([5] * 30)],
                     dtype='Float64')
    frame = pd.DataFrame({'farm_hrs': hours})
    [report] = q.audit_quantities(frame, 'farm_hrs', table='people_last7days',
                                  country='Malawi')
    assert report['rows'] == len(frame)
    assert [o['value'] for o in report['offenders']] == [7000]
    assert report['max_ratio'] == 1400


@pytest.mark.parametrize('axis', ['country', 't', 'period', 'season', 'visit'])
def test_site_q_does_not_pool_thin_hours_groups(axis):
    frame = pd.DataFrame({axis: ['thin'] * 29 + ['other'] * 31,
                          'farm_hrs': [7000] + [10] * 59})
    assert q.audit_quantities(frame, 'farm_hrs', table='people_last7days', country='Malawi') == []


@pytest.mark.parametrize('table,key', [('plot_features', AREA), ('people_last7days', HOURS)])
def test_registry_and_optional_schema(table, key):
    declaration = _load_global_columns()[table]['Derivation']
    assert declaration['type'] == 'str' and declaration['optional'] is True
    record = ll.Country('Malawi', preload_panel_ids=False).derivations()[key]
    assert record.table == table and list(record.waves) == WAVES
    assert callable(record.resolve()) and callable(record.resolve('inputs'))


def _differing(served, expected):
    """How many rows differ, or None where the dtypes do: a count, never the rows."""
    if served.dtype != expected.dtype:
        return None
    same = served.eq(expected).fillna(False) | (served.isna() & expected.isna())
    return int((~same).sum())


# The served tests compare counts and plain true/false values.
@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('table,key', [('plot_features', AREA), ('people_last7days', HOURS)])
def test_exact_native_inputs_join_every_keyed_row(table, key):
    country = ll.Country('Malawi')
    frame = getattr(country, table)().droplevel('v')
    raw = country.derivation_inputs(key)
    sound = bool(raw.index.is_unique), bool(raw.source.notna().all())
    assert sound == (True, True), 'input rows: unique, with a source'
    keyed = frame.loc[frame.Derivation.notna()].reorder_levels(raw.index.names)
    keys, waves = keyed.Derivation.unique().tolist(), sorted(raw.index.unique('t'))
    assert keys == [key] and waves == WAVES
    n_raw, n_keyed, unserved = len(raw), len(keyed), int((~raw.index.isin(keyed.index)).sum())
    assert n_raw == n_keyed and unserved == 0
    if key == AREA:
        with_unit, sizes = int(raw.ag_c04b.notna().sum()), raw.groupby(level='t').size().tolist()
        assert with_unit == 0 and sizes == [28, 16, 8, 7, 5]
        estimates = raw.ag_c04a.astype('Float64') * 0.404686
        gps = raw.ag_c04c.astype('Float64') * 0.404686
        rows = keyed.reindex(raw.index)
        wrong = (int(((rows.AreaSelfReported - estimates).abs() > 1e-9).sum()),
                 int(((rows.Area - gps.fillna(estimates)).abs() > 1e-9).sum()),
                 int((~rows.AreaUnit.eq('acres').fillna(False)).sum()))
        blank = (int((rows.AreaSelfReported.isna() != estimates.isna()).sum()),
                 int((rows.Area.isna() != gps.fillna(estimates).isna()).sum()))
        assert wrong == (0, 0, 0) and blank == (0, 0)
    else:
        for wave, group in raw.groupby(level='t'):
            rows = keyed.reindex(group.index)
            farm = ['hh_e07'] if wave in WAVES[:2] else ['hh_e07a', 'hh_e07b', 'hh_e07c']
            business = ['hh_e08'] if wave in WAVES[:2] else ['hh_e08', 'hh_e09']
            for column, names in [('farm_hrs', farm), ('SB_hrs', business),
                                  ('wage_hrs', ['hh_e11', 'hh_e10'])]:
                total = group[names].astype('Float64').sum(axis=1, min_count=1)
                differ = _differing(rows[column], total)
                assert differ == 0, (wave, column)


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_only_people_with_no_payload_leave_the_served_table():
    # The former False for an unknown age was the sole answer on 1 + 3
    # older rows. The same all-null policy already omits two 2024-25 rows.
    # 260 more 2016-17 rows were empty until their Visit 2 age was used (2026-12-23).
    served = ll.Country('Malawi').people_last7days()
    stored = get_dataframe(str(data_root() / 'Malawi' / 'var' / 'people_last7days.parquet'))
    empty = stored.isna().all(axis=1)
    dropped = stored[empty].groupby(level='t').size().to_dict()
    assert dropped == {'2016-17': 1, '2019-20': 3, '2024-25': 2}
    n_served, n_kept = len(served), int((~empty).sum())
    assert n_served == n_kept
    dtype, unknown = str(served.working_age.dtype), int(served.working_age.isna().sum())
    # Everybody with a row has a known age since then: 674 had not, all with hours.
    assert dtype == 'boolean' and unknown == 0
    for column in ['farm_hrs', 'SB_hrs', 'wage_hrs']:
        before, after = (f[column].dropna().sort_values(ignore_index=True)
                         for f in (stored, served))
        same = len(before) == len(after) and _differing(after, before) == 0
        assert same, column
