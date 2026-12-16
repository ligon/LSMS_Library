"""Common membership evidence, component bounds and warning transport."""
import pickle
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as registry
from lsms_library import _parallel_waves as parallel
from lsms_library import datetime_parse as dates
from lsms_library import local_tools
from lsms_library import shock_events
from lsms_library.shock_events import (
    ShockDateWarning, ShockMembershipError, any_recorded, recorded,
    _shock_date_consumer, serve_shock_dates, shock_component,
)


@pytest.fixture(autouse=True)
def fresh_ledger(monkeypatch):
    monkeypatch.setattr(dates, '_DATETIME_LEDGER', {})


def test_followup_cells_and_records_are_positional():
    cells = [False, 0, 9, 99, 'Dont know', '  ', '', pd.NA, None, np.nan]
    first = pd.Series(cells, index=[0] * len(cells))
    second = pd.Categorical([None] * 5 + ['\t', 'other', None, None, ' '])
    assert recorded(first).tolist() == [True] * 5 + [False] * 5
    table = pd.DataFrame({'a': first, 'b': second})
    expected = [True] * 5 + [False, True, False, False, False]
    assert any_recorded(table).tolist() == expected
    assert not any_recorded(table[[]]).any()
    assert not any_recorded(table.iloc[:0]).size


def test_worker_can_restore_the_actual_exception_and_warning_class():
    error = ShockMembershipError('unserved answer')
    payload, *_ = parallel._pack_exception(error)
    restored = pickle.loads(payload)
    assert type(restored) is ShockMembershipError and restored.args == error.args
    assert not isinstance(restored, (KeyError, ValueError, RuntimeError))
    assert pickle.loads(pickle.dumps(ShockDateWarning)) is ShockDateWarning


def test_repeated_keys_and_partial_components_survive_a_wave_stamp(tmp_path):
    frame = pd.DataFrame({
        't': ['2008-09'] * 3 + ['2010-11'] * 4,
        'Year': [1905, 2006, 2009, 2090, '2010', 9999, ''],
        'Month': ['June', None, ' ', 4, 13, "DON'T KNOW", 0],
    }, index=[1] * 7)
    with warnings.catch_warnings():
        warnings.simplefilter('error', ShockDateWarning)
        served = serve_shock_dates(frame, 'Example', earliest={'2008-09': 2006},
                                   wave_folder='2008-15', emit=False)
    assert served.Year.tolist() == [1905, 2006, 2009, pd.NA, 2010, pd.NA, pd.NA]
    assert served.Month.tolist() == [6, pd.NA, pd.NA, 4, pd.NA, pd.NA, pd.NA]
    reports = dates.wave_datetime_audit('Example', 'shocks', '2008-15')
    assert len(reports) == 4 and all(map(dates._valid_date_report_counts, reports))
    assert sum(r['sentinel'] for r in reports) == 2
    path = tmp_path / 'shocks.parquet'
    local_tools.to_parquet(served, path, absolute_path=True, datetime_audit=reports)
    stamp = local_tools.read_parquet_datetime_audit(path)
    dates._clear_datetime_reports()
    with pytest.warns(ShockDateWarning, match='1 recorded year.*kept') as early:
        dates.replay_datetime_audit(stamp, 'Example', 'shocks', waves=['2008-09'])
    assert len(early) == 1
    selected = dates.datetime_reports('Example', 'shocks')
    assert len(selected) == 2 and {r['wave'] for r in selected} == {'2008-09'}
    assert all(r['from_cache'] for r in selected)
    assert dates.wave_datetime_audit('Example', 'shocks', '2008-15') is None
    with pytest.warns(ShockDateWarning) as later:
        dates.replay_datetime_audit(stamp, 'Example', 'shocks', waves=['2010-11'])
    assert len(later) == 2
    assert '1 recorded year(s)' in str(later[0].message)
    assert '2 recorded month(s)' in str(later[1].message)


def test_no_invented_window_or_implicit_vocabulary():
    with warnings.catch_warnings():
        warnings.simplefilter('error', ShockDateWarning)
        years = shock_component([1700, 1904, 2000], country='T', wave='1999-00',
                                column='Year')
    assert years.tolist() == [1700, 1904, 2000]
    assert not dates.datetime_reports()[0]['outside_window']
    args = dict(country='T', wave='2021-22', column='Month', unknown_labels=(),
                month_labels={'mai': 5, 'ne sait pas': None}, sentinels=(9999,),
                error=ShockMembershipError)
    with pytest.raises(ShockMembershipError, match='unrecognised month'):
        shock_component(['May'], **args)
    with pytest.warns(ShockDateWarning, match='2 recorded month'):
        months = shock_component(['Mai', 'Ne sait pas', '13', 9999, 2.5, '12'], **args)
    assert months.tolist() == [5, pd.NA, pd.NA, pd.NA, pd.NA, 12]
    assert dates.datetime_reports()[-1]['sentinel'] == 2


def test_nonanswer_vocabulary_is_a_build_input(tmp_path, monkeypatch):
    # Names used only in a function signature escape the closure walk.
    leaf = tmp_path / 'shocks.py'
    leaf.write_text('from lsms_library.shock_events import shock_component\n')
    args = dict(country='T', wave='2021-22', column='Month')
    try:
        registry.clear_caches()
        before = registry.framework_imports_fingerprint((leaf,))
        assert before and shock_component(['May'], **args)[0] == 5
        with monkeypatch.context() as patch:
            patch.setattr(shock_events, '_DONT_KNOW', shock_events._DONT_KNOW | {'may'})
            registry.clear_caches()
            after = registry.framework_imports_fingerprint((leaf,))
            assert after and after != before
            assert pd.isna(shock_component(['May'], **args)[0])
            assert shock_component(['May'], unknown_labels=(), **args)[0] == 5
    finally:
        registry.clear_caches()


def test_malformed_wave_or_date_is_loud():
    args = dict(country='T', column='Year')
    with pytest.raises(ValueError, match='calendar year'):
        shock_component([2001], wave='2001-99', **args)
    for bad in ['next year', True, 'NaN', 'Inf', '2_021']:
        with pytest.raises(ValueError, match='unrecognised year'):
            shock_component([bad], wave='2021-22', **args)
    with pytest.raises(ValueError, match='needs its wave'):
        serve_shock_dates(pd.DataFrame({'Year': [2001]}), 'T')


def test_subset_files_the_union_and_emits_only_the_consumed_waves():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always', ShockDateWarning)
        with _shock_date_consumer('T', ['2008-09']):
            # A probe and the actual visit read the same report.
            for _ in range(2):
                shock_component([2090], country='T', wave='2008-09', column='Year')
            shock_component([13], country='T', wave='2010-11', column='Month')
            stamp = dates.datetime_reports('T', 'shocks')
            assert len(stamp) == 2 and not caught
        assert len(caught) == 1 and '2008-09' in str(caught[0].message)
        assert [r['wave'] for r in dates.datetime_reports('T', 'shocks')] == ['2008-09']
        with _shock_date_consumer('T', ['2010-11']):
            dates.replay_datetime_audit(stamp, 'T', 'shocks', waves=['2010-11'])
        assert len(caught) == 2 and '2010-11' in str(caught[1].message)


def test_failure_unwinds_the_consumer_without_replaying_an_earlier_call():
    args = dict(country='T', wave='2010-11', column='Year')
    with pytest.raises(ValueError, match='unrecognised'):
        with _shock_date_consumer('T', ['2010-11']):
            shock_component(['bad label'], **args)
    with pytest.warns(ShockDateWarning, match='2010-11'):
        shock_component([2090], **args)
    with warnings.catch_warnings():
        warnings.simplefilter('error', ShockDateWarning)
        with _shock_date_consumer('T', ['2010-11']):
            pass
