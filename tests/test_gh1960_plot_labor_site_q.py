"""Site Q screens ``plot_labor.PersonDays`` (issue 1960).

Malawi's IHS5 cross-section serves case 104011740093 with 15,000 hired
person-days on one plot (``Malawi/_/CONTENTS.org``, GH #1934), and until this
entry nothing said a word about it.  The screen counts and names; it never
clips, drops or NaNs.  Family, hired and other labour are separate questions on
separate scales, so a comparison cell never pools labour sources, nor seasons;
stage and worker are kept where that finer cell holds enough rows.
"""

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import quantity_audit as q

CONTEXT = dict(table='plot_labor', country='Malawi')


def _frame(rows, index=('t', 'i', 'plot_id', 'source')):
    frame = pd.DataFrame(rows)
    frame['PersonDays'] = frame['PersonDays'].astype('Float64')
    return frame.set_index([c for c in index if c in frame.columns])


def _labour(hired_days, family_days, *, wave='2019-20', extra=None):
    rows = []
    for n, d in enumerate(hired_days):
        rows.append(dict(t=wave, i=f'h{n}', plot_id='P1', source='hired', PersonDays=d))
    for n, d in enumerate(family_days):
        rows.append(dict(t=wave, i=f'f{n}', plot_id='P1', source='family', PersonDays=d))
    for row in rows:
        row.update(extra or {})
    return rows


def test_registry_entry_is_person_days_upper_tail_only():
    assert q._SCREENED_COLUMNS['plot_labor'] == ('PersonDays',)
    assert 'plot_labor' not in q._NEAR_ZERO_COLUMNS


@pytest.mark.usefixtures("site_q_detail")
def test_a_large_hired_plot_is_named_report_only_and_strict(monkeypatch):
    monkeypatch.delenv('LSMS_QUANTITY_STRICT', raising=False)
    monkeypatch.setattr(q, '_QUANTITY_LEDGER', {})
    rows = _labour([15000] + [20] * 35, [100] * 35)
    rows[0]['i'] = '104011740093'
    rows[0]['plot_id'] = 'RG02_R01'
    frame = _frame(rows)
    before = frame.copy(deep=True)
    with pytest.warns(q.QuantityImplausibleWarning, match='source=hired') as raised:
        assert q.check_quantities(frame, **CONTEXT) is frame
    message = str(raised[0].message)
    assert 'labour source' in message and 'person-days' in message
    [report] = q.quantity_reports(**CONTEXT)
    assert (report['column'], report['direction'], report['wave']) == ('PersonDays', 'high', '2019-20')
    [offender] = report['offenders']
    assert offender['i'] == '104011740093' and offender['plot'] == 'RG02_R01'
    assert offender['source'] == 'hired' and offender['rung'] == 't,source'
    assert offender['reference'] == 20 and offender['ratio'] == 750
    monkeypatch.setenv('LSMS_QUANTITY_STRICT', '1')
    with pytest.raises(q.QuantityImplausibleError, match='source=hired'):
        q.check_quantities(frame, **CONTEXT)
    pd.testing.assert_frame_equal(frame, before, check_exact=True)


def test_sources_are_never_pooled_in_either_direction():
    # Hired days on their own scale: 2,000 is 200x the hired p90 of 10, though
    # only 20x a pooled p90 of 100.  Named.
    frame = _frame(_labour([2000] + [10] * 35, [100] * 300))
    [report] = q.audit_quantities(frame, 'PersonDays', **CONTEXT)
    assert [o['value'] for o in report['offenders']] == [2000]
    # A thin hired cell borrows no family scale: unjudged, so silent.
    thin = _frame(_labour([7000] + [10] * 28, [10] * 300))
    assert q.audit_quantities(thin, 'PersonDays', **CONTEXT) == []


@pytest.mark.parametrize('axis', ['country', 't', 'season', 'source'])
def test_site_q_does_not_pool_thin_labour_groups(axis):
    frame = pd.DataFrame({axis: ['thin'] * 29 + ['other'] * 31,
                          'PersonDays': [7000] + [10] * 59})
    assert q.audit_quantities(frame, 'PersonDays', **CONTEXT) == []


@pytest.mark.parametrize('axis', ['stage', 'worker'])
def test_stage_and_worker_kept_where_thick_else_source_and_season(axis):
    thick = [dict(t='w', i=f'a{n}', plot_id='P', source='hired', **{axis: 'harvest'},
                  PersonDays=d) for n, d in enumerate([5000] + [40] * 100)]
    thin = [dict(t='w', i=f'b{n}', plot_id='P', source='hired', **{axis: 'weeding'},
                 PersonDays=d) for n, d in enumerate([9000] + [5] * 5)]
    frame = _frame(thick + thin, index=('t', 'i', 'plot_id', axis, 'source'))
    [report] = q.audit_quantities(frame, 'PersonDays', **CONTEXT)
    by_value = {o['value']: o for o in report['offenders']}
    assert by_value[5000]['rung'] == f't,{axis},source'
    assert by_value[5000][axis] == 'harvest' and by_value[5000]['reference'] == 40
    # The thin cell falls to its source and season, never across sources.
    assert by_value[9000]['rung'] == 't,source' and by_value[9000]['reference'] == 40
    assert sorted(by_value) == [5000, 9000]


def test_only_finite_person_days_are_judged():
    days = pd.array([float('inf'), -float('inf'), None, 7000, *([5] * 30)], dtype='Float64')
    frame = pd.DataFrame({'source': 'hired', 'PersonDays': days})
    [report] = q.audit_quantities(frame, 'PersonDays', **CONTEXT)
    assert report['rows'] == len(frame)
    assert [o['value'] for o in report['offenders']] == [7000]
    assert report['max_ratio'] == 1400


@pytest.mark.usefixtures("site_q_detail")
def test_labor_obs_names_the_row_and_never_splits_the_cell():
    # Two observation numbers, each with 36 positive hired rows (above the
    # 30-row floor), on scales 10x apart, so a cell keyed on labor_obs would be
    # thick enough to use.  Pooled in (t, source) the hired p90 is 10: 9,000 is
    # named (900x) and 500 is not (50x).  Split by labor_obs, obs1's p90 would
    # be 1 and 500 would be named too, on another rung.  (PR #2169 review: with
    # 18 rows per value the old fixture could not tell the two apart.)
    hired = [('obs0', d) for d in [9000] + [10] * 35] + [('obs1', d) for d in [500] + [1] * 35]
    rows = [dict(t='2019-20', i=f'h{n}', plot_id='P1', source='hired', labor_obs=obs,
                 PersonDays=d) for n, (obs, d) in enumerate(hired)]
    rows += [dict(t='2019-20', i=f'f{n}', plot_id='P1', source='family', labor_obs=f'obs{n % 2}',
                  PersonDays=80) for n in range(35)]
    frame = _frame(rows, index=('t', 'i', 'plot_id', 'source', 'labor_obs'))
    [report] = q.audit_quantities(frame, 'PersonDays', **CONTEXT)
    [offender] = report['offenders']
    assert offender['value'] == 9000 and offender['reference'] == 10
    assert offender['labor_obs'] == 'obs0' and offender['rung'] == 't,source'
    assert 'labor_obs=obs0' in q._format_quantity_report(report)


@pytest.mark.requires_s3
def test_malawi_15000_hired_days_are_named():
    q._clear_quantity_reports()
    frame = ll.Country('Malawi').plot_labor(waves=['2019-20'])
    reports = q.quantity_reports(country='Malawi', table='plot_labor')
    named = [(o['i'], o['plot'], o['source'], o['value'])
             for r in reports for o in r['offenders']]
    assert ('cs-19-104011740093', 'RG02_R01', 'hired', 15000.0) in named
    row = frame.xs(('cs-19-104011740093', 'RG02_R01', 'hired'),
                   level=['i', 'plot_id', 'source'])
    assert np.isclose(row['PersonDays'].iloc[0], 15000.0)
