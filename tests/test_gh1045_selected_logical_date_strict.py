"""Cold child reports are evidence for the selected Country date request."""
import warnings

import pandas as pd
import pytest

from lsms_library import datetime_parse as dates


MAP = {'2015Q3': '2015-16', '2016Q1': '2015-16'}
COUNTRY, TABLE = 'Nigeria', 'interview_date'


@pytest.fixture
def strict(monkeypatch):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.delenv(dates._DATE_SCRIPT_RECEIPTS, raising=False)
    dates._clear_datetime_reports()
    yield
    dates._clear_datetime_reports()


def _components():
    idx = pd.Index(list(MAP), name='t')
    return pd.DataFrame({'y': [2015, 2016], 'm': [8, 2], 'd': [9, 30]}, index=idx)


def _parse(**overrides):
    params = dict(calendar='gregorian', country=COUNTRY, table=TABLE,
                  column='int_t', wave_folder='2015-16')
    params.update(overrides)
    return dates.parse_datetime(_components(), **params)


def _child_reports(monkeypatch):
    env = {}
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2015Q3'], MAP):
        dates._date_script_receipts(env, COUNTRY, TABLE, '2015-16')
    assert dates._DATE_SCRIPT_RECEIPTS in env
    with monkeypatch.context() as child:
        child.setenv(dates._DATE_SCRIPT_RECEIPTS, env[dates._DATE_SCRIPT_RECEIPTS])
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            result = _parse()
        assert not caught
    assert result.values.iloc[0] == pd.Timestamp('2015-08-09')
    assert pd.isna(result.values.iloc[1])
    assert [x['wave'] for x in result.reports] == list(MAP)
    assert dates.datetime_reports(COUNTRY, TABLE) == result.reports
    return result.reports


def test_child_fills_both_reports_but_strict_reader_uses_consumer_waves(strict, monkeypatch):
    with pytest.raises(dates.DatetimeParseError, match='2016Q1.*out_of_range=1'):
        _parse()  # normal parser invocation is still strict
    dates._clear_datetime_reports()
    reports = _child_reports(monkeypatch)
    dates._clear_datetime_reports()
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2015Q3'], MAP):
        dates.replay_datetime_audit(reports, COUNTRY, TABLE, waves=['2015Q3'])
        # A #891 union can build this unrequested logical sibling. Its report
        # belongs in the candidate's future stamp but cannot fail this caller.
        dates.replay_datetime_audit(reports, COUNTRY, TABLE, waves=['2016Q1'])
    filed = dates.datetime_reports(COUNTRY, TABLE)
    assert [(r['wave'], r['from_cache']) for r in filed] == [('2015Q3', True), ('2016Q1', True)]
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2016Q1'], MAP):
        with pytest.raises(dates.DatetimeParseError, match='2016Q1.*out_of_range=1'):
            dates.replay_datetime_audit(filed, COUNTRY, TABLE, waves=['2016Q1'])


@pytest.mark.parametrize('fault', ('missing', 'unscoped', 'malformed', 'other-folder'))
def test_selected_strict_receipt_must_be_real_and_complete(strict, monkeypatch, fault):
    good, bad = _child_reports(monkeypatch)
    bad_witness = {
        'missing': None,
        'unscoped': [{**good, 'wave': None}, bad],
        'malformed': [{**good, 'n': 7}, bad],
        'other-folder': [{**good, 'wave_folder': '2012-13'}, bad],
    }[fault]
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2015Q3'], MAP):
        with pytest.raises(dates.DatetimeParseError, match='no usable date-parse report for 2015Q3'):
            dates.replay_datetime_audit(bad_witness, COUNTRY, TABLE, waves=['2015Q3'])


def test_private_child_deferral_does_not_soften_other_reports(strict, monkeypatch):
    env = {}
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2015Q3'], MAP):
        dates._date_script_receipts(env, COUNTRY, TABLE, '2015-16')
    monkeypatch.setenv(dates._DATE_SCRIPT_RECEIPTS, env[dates._DATE_SCRIPT_RECEIPTS])
    for change in ({'table': 'sample'}, {'column': 'another_date'}, {'wave_folder': '2012-13'}):
        with pytest.raises(dates.DatetimeParseError, match='out_of_range=1'):
            _parse(**change)
    with pytest.raises(dates.DatetimeSpecError):
        _parse(calendar=None)


def test_w5_shared_visit_receipt_keeps_its_own_second_precision(strict, monkeypatch):
    wave_map = {'2023Q3': '2023-24', '2024Q1': '2023-24'}
    operands = pd.Series(['2023-11-05T23:59:59', '2024-02-30T01:02:03'],
                         index=pd.Index(list(wave_map), name='t'))
    env = {}
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2023Q3'], wave_map):
        dates._date_script_receipts(env, COUNTRY, TABLE, '2023-24')
    with monkeypatch.context() as child:
        child.setenv(dates._DATE_SCRIPT_RECEIPTS, env[dates._DATE_SCRIPT_RECEIPTS])
        result = dates.parse_datetime(
            operands, calendar='gregorian', format='%Y-%m-%dT%H:%M:%S',
            country=COUNTRY, table=TABLE, column='int_t', wave_folder='2023-24')
    assert result.values.iloc[0] == pd.Timestamp('2023-11-05T23:59:59')
    assert result.values.dt.tz is None and pd.isna(result.values.iloc[1])
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2023Q3'], wave_map):
        dates.replay_datetime_audit(result.reports, COUNTRY, TABLE, waves=['2023Q3'])
    with dates._strict_date_consumer(COUNTRY, TABLE, ['2024Q1'], wave_map):
        with pytest.raises(dates.DatetimeParseError, match='2024Q1.*unparsed=1'):
            dates.replay_datetime_audit(result.reports, COUNTRY, TABLE, waves=['2024Q1'])


@pytest.mark.parametrize(
    'country,wave,builder,yaml_owner,enabled,probed',
    [
        ('Tanzania', '2008-09', False, False, True, True),
        ('Tanzania', '2008-09', True, False, False, True),
        ('Tanzania', '2008-09', False, True, False, False),
        ('Tanzania', '2019-20', False, False, False, False),
        ('Nigeria', '2008-09', False, False, False, False),
    ],
)
def test_explicit_make_scope_is_only_tanzania_wave_owner(
    strict, monkeypatch, tmp_path, country, wave, builder, yaml_owner, enabled, probed,
):
    from types import SimpleNamespace
    from lsms_library import Country

    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'make')
    script = tmp_path/'2008-15/_/interview_date.py'
    script.parent.mkdir(parents=True)
    script.touch()
    checks = []

    class Route:
        name = country
        file_path = tmp_path
        wave_folder_map = {'2008-09': '2008-15', '2019-20': '2019-20'}

        def __getitem__(self, wave):
            return SimpleNamespace(resources={'interview_date': yaml_owner})

        def _has_country_builder(self, table):
            checks.append(table)
            return builder

        def _proven_visit_candidates(self, table, selected):
            return []

        def _aggregate_wave_data(self, selected, table, currency=None):
            return dates._STRICT_DATE_REQUEST.get()

    scope = Country._serve_with_proven_empty_visits(Route(), [wave], 'interview_date')
    assert (scope is not None) == enabled
    if enabled:
        assert scope.required == {'2008-09': '2008-15'}
    assert checks == (['interview_date'] if probed else [])
    assert dates._STRICT_DATE_REQUEST.get() is None
