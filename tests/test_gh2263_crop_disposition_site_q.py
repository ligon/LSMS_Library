"""Site Q screens ``crop_disposition`` (issue 2263; ruling Q8, @ligon 2026-12-22).

``Quantity``, ``Quantity_kg`` and ``Value`` take the upper screen, ``Quantity``
and ``Quantity_kg`` the lower; ``Percent`` is never screened.  A use is its own
question on its own scale, so no comparison cell pools uses: the ladder is
``(t, use, u, j)`` -> ``(t, use, u)`` -> ``(t, use)``.  Report-only: the frame
comes back unchanged, by contract.
"""

import numpy as np
import pandas as pd
import pytest

from lsms_library import quantity_audit as q

CONTEXT = dict(table='crop_disposition', country='Mali')
INDEX = ['t', 'i', 'crop', 'use']


def _frame(rows):
    frame = pd.DataFrame(rows)
    for col in ('Quantity', 'Quantity_kg', 'Value', 'Percent'):
        if col in frame:
            frame[col] = frame[col].astype('Float64')
    return frame.set_index(INDEX)


def _rows(use, values, *, crop='Mais', u='Kg', start=0, **extra):
    return [dict(t='2021-22', i=f'{use}{start + k}', crop=crop, use=use, u=u,
                 Quantity=v, **extra) for k, v in enumerate(values)]


def test_registry_entries_follow_ruling_q8():
    assert q._SCREENED_COLUMNS['crop_disposition'] == ('Quantity', 'Quantity_kg', 'Value')
    assert q._NEAR_ZERO_COLUMNS['crop_disposition'] == ('Quantity', 'Quantity_kg')
    assert 'Percent' not in q._SCREENED_COLUMNS['crop_disposition']


def test_uses_are_never_pooled(monkeypatch):
    """150 is 150x the consumed p90 of 1 and named; pooled with 40 stored rows
    of 200 the p90 would be 200 and it would not be."""
    monkeypatch.delenv('LSMS_QUANTITY_STRICT', raising=False)
    frame = _frame(_rows('consumed', [150.0] + [1.0] * 39) + _rows('stored', [200.0] * 40))
    [report] = q.audit_quantities(frame, 'Quantity', **CONTEXT)
    [offender] = report['offenders']
    assert offender['value'] == 150 and offender['use'] == 'consumed'
    assert offender['rung'] == 't,use,u,j' and offender['reference'] == 1
    # A thin use borrows no other use's scale: unjudged, so silent.
    thin = _frame(_rows('given', [9000.0] + [1.0] * 20) + _rows('stored', [1.0] * 300))
    assert q.audit_quantities(thin, 'Quantity', **CONTEXT) == []


def test_crop_then_unit_is_dropped_where_the_cell_is_thin():
    thick = _rows('consumed', [5000.0] + [10.0] * 40, crop='Mais')
    thin_crop = _rows('consumed', [8000.0] + [10.0] * 3, crop='Fonio', start=100)
    thin_unit = _rows('consumed', [3000.0] + [1.0] * 3, crop='Fonio', u='Tas', start=200)
    thin_unit += _rows('consumed', [1.0] * 40, crop='Mil', u='Bol', start=300)
    frame = _frame(thick + thin_crop + thin_unit)
    [report] = q.audit_quantities(frame, 'Quantity', **CONTEXT)
    by_value = {o['value']: o for o in report['offenders']}
    assert by_value[5000]['rung'] == 't,use,u,j'
    assert by_value[8000]['rung'] == 't,use,u' and by_value[8000]['reference'] == 10
    assert by_value[3000]['rung'] == 't,use'


@pytest.mark.usefixtures("site_q_detail")
def test_both_tails_report_only_and_the_frame_is_unchanged(monkeypatch):
    monkeypatch.delenv('LSMS_QUANTITY_STRICT', raising=False)
    monkeypatch.setattr(q, '_QUANTITY_LEDGER', {})
    rows = _rows('sold', [100.0] * 40 + [90000.0, 0.01], Value=1000.0)
    rows[0]['Value'] = 5e9
    rows += _rows('consumed', [50.0] * 40, start=500)
    for row in rows:
        row['Quantity_kg'] = row['Quantity']
        row['Percent'] = 1e9
    frame = _frame(rows)
    before = frame.copy(deep=True)
    with pytest.warns(q.QuantityImplausibleWarning, match='use=sold'):
        assert q.check_quantities(frame, **CONTEXT) is frame
    pd.testing.assert_frame_equal(frame, before, check_exact=True)
    found = {(r['column'], r['direction']): [o['value'] for o in r['offenders']]
             for r in q.quantity_reports(**CONTEXT)}
    assert found[('Quantity', 'high')] == [90000]
    assert found[('Quantity', 'low')] == [0.01]
    assert found[('Quantity_kg', 'high')] == [90000]
    assert found[('Quantity_kg', 'low')] == [0.01]
    assert found[('Value', 'high')] == [5e9]
    assert not any(column == 'Percent' for column, _ in found)
    assert ('Value', 'low') not in found
    monkeypatch.setenv('LSMS_QUANTITY_STRICT', '1')
    with pytest.raises(q.QuantityImplausibleError):
        q.check_quantities(frame, **CONTEXT)


def test_the_verdict_is_the_screen():
    """``implausible_quantities`` names exactly the rows the audit names, the
    predicate crop_valuation reads to decline a flagged row (ruling Q6)."""
    frame = _frame(_rows('consumed', [150.0, 0.001] + [1.0] * 39))
    high = q.implausible_quantities(frame, 'Quantity', table='crop_disposition', tail='high')
    low = q.implausible_quantities(frame, 'Quantity', table='crop_disposition', tail='low')
    assert np.flatnonzero(high).tolist() == [0]
    assert np.flatnonzero(low).tolist() == [1]
    with pytest.raises(ValueError):
        q.implausible_quantities(frame, 'Value', table='crop_disposition', tail='low')
