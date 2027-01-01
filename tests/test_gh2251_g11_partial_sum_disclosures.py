"""GH #2251 -- Pre-ruling prototype & held-data sizing tests for G11 partial-sum
disclosures across all 7 read-path reductions:
``harvest_kg``, ``yield_kg``, ``fertilizer_rate``, ``total_labor_days``,
``farm_size``, ``gross_crop_revenue``, and ``tlu``.

Offline tests use synthetic frames and static AST / ``_build_registry`` closure
probes (no microdata).  Held-data tests are marked ``@pytest.mark.requires_s3``
and pin counts on Senegal (2018-19; 2021-22 for the two plot tables it declares)
and Guinea-Bissau (2018-19).  In both, ``plot_inputs`` names no plot, so six of
the seven reductions are measured and the fertilizer rate is unavailable.
"""
from __future__ import annotations

import ast
import copy
import json
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry as _br
from lsms_library import _partial_sum_disclosure_audit as audit
from lsms_library import transformations as T

NAN = np.nan
_HEX64 = re.compile(r'^[0-9a-f]{64}$')


# ---------------------------------------------------------------------------
# 1. Unified helper core contract (partial_sum_record, anonymize, merge)
# ---------------------------------------------------------------------------


def test_partial_sum_record_waterfall_partition_frozen_and_parquet(tmp_path):
    idx = pd.DataFrame({
        't': ['2019', '2019', '2019', '2019', '2019', '2019', '2020'],
        'i': ['h1', 'h1', 'h2', 'h3', 'h4', None, 'h1'],
    })
    used = np.array([True, False, False, False, False, True, False])
    nil = {'inactive': np.array([False, False, False, True, False, False, False])}
    # Both r1 and r2 match row 1; waterfall must assign it ONLY to r1.
    om = {
        'r1': np.array([False, True, False, False, True, False, True]),
        'r2': np.array([False, True, True, False, False, False, False]),
    }
    rec = audit.partial_sum_record(
        idx, ['t', 'i'], used,
        nil_reasons=nil,
        omission_reasons=om,
        excluded_counts={'structural': 3},
        entity_prefix='households',
        served_index=pd.MultiIndex.from_tuples([('2019', 'h1')], names=['t', 'i']),
    )
    assert audit.verify_partition_invariant(rec)
    assert rec['lines'] == 7
    assert rec['lines_used'] == 1
    assert rec['lines_unkeyed'] == 1
    assert rec['lines_nil'] == {'inactive': 1}
    assert rec['lines_omitted'] == {'r1': 3, 'r2': 1}
    assert rec['lines_excluded'] == {'structural': 3}
    assert (rec['households_total'], rec['households_served'],
            rec['households_complete'], rec['households_partial'],
            rec['households_none'], rec['households_nil_only']) == (5, 1, 0, 1, 3, 1)
    assert rec['partial'] == {'r1': [['2019', 'h1']], 'r2': []}
    assert rec['none'] == {'r1': [['2019', 'h4'], ['2020', 'h1']], 'r2': [['2019', 'h2']]}

    # Frozen O(1) deepcopy & JSON + parquet round-trip.
    r1_list = rec['partial']['r1']
    assert copy.deepcopy(rec)['partial']['r1'] is r1_list
    with pytest.raises(TypeError):
        r1_list.append(['x', 'y'])
    json.dumps(rec)
    df = pd.DataFrame({'x': [1.0]})
    df.attrs['test_rec'] = rec
    pq = tmp_path / 'rec.parquet'
    df.to_parquet(pq)
    assert pd.read_parquet(pq).attrs['test_rec'] == rec

    # Anonymization drops raw key lists while preserving all counts.
    anon = audit.anonymize_partial_sum_record(rec)
    assert 'partial' not in anon and 'none' not in anon
    assert anon['partial_reason_counts'] == {'r1': 1, 'r2': 0}
    assert anon['none_reason_counts'] == {'r1': 2, 'r2': 1}
    json.dumps(anon)


def test_partial_sum_record_rejects_unclassified_dropped_line():
    idx = pd.DataFrame({'t': ['2019'], 'i': ['h1']})
    with pytest.raises(ValueError, match='matched neither nil_reasons nor omission_reasons'):
        audit.partial_sum_record(
            idx, ['t', 'i'], np.array([False]),
            nil_reasons={'nil_a': np.array([False])},
            omission_reasons={'om_a': np.array([False])},
        )


def test_balanced_totals_alone_do_not_pass():
    """Counts that add up say nothing about which lines were summed."""
    idx = pd.DataFrame({'t': ['2019', '2019'], 'i': ['h1', 'h2']})
    kwargs = dict(omission_reasons={'gone': np.array([True, True])})
    used = np.array([True, False])
    names = ['t', 'i']
    right = pd.MultiIndex.from_tuples([('2019', 'h1')], names=names)
    wrong = pd.MultiIndex.from_tuples([('2019', 'h2')], names=names)

    rec = audit.partial_sum_record(idx, names, used, served_index=right, **kwargs)
    assert rec['served_keys'] == 'matched' and audit.verify_partition_invariant(rec)
    # Same number of served groups, a different household: refused.
    with pytest.raises(ValueError, match='served groups'):
        audit.partial_sum_record(idx, names, used, served_index=wrong, **kwargs)
    # Never compared with a reduction: balanced, and still not verified.
    rec = audit.partial_sum_record(idx, names, used, **kwargs)
    assert rec['served_keys'] == 'not_compared'
    assert not audit.verify_partition_invariant(rec)


def test_reductions_that_group_differently_are_refused():
    sales = pd.DataFrame(
        {'Value_sold': [100.0, 50.0]},
        index=pd.MultiIndex.from_tuples(
            [('2019', 'h1', 'p1', 'Maize', 'Kg'), ('2019', 'h1', 'p1', NAN, 'Kg')],
            names=['t', 'i', 'plot_id', 'j', 'u']),
    )
    assert len(T.gross_crop_revenue(sales, by='j')) == 2  # a null crop is a group there
    with pytest.raises(ValueError, match='served groups'):
        audit.audit_gross_crop_revenue(sales, by='j')

    harvest = sales.rename(columns={'Value_sold': 'Quantity'})
    area = pd.DataFrame(
        {'Area': [1.0]},
        index=pd.MultiIndex.from_tuples([('2019', 'h1', 'p1')], names=['t', 'i', 'plot_id']),
    )
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served, rec = audit.audit_yield_kg(harvest, area, on='plot')
    # harvest_kg drops the line with no crop name, so the yield is a partial 100.
    assert served.iloc[0, 0] == 100.0
    assert rec['lines_omitted']['missing_crop'] == 1
    assert rec['plots_partial_numerator'] == 1

    labor = pd.DataFrame(
        {'PersonDays': [1.0], 'Other': [NAN]},
        index=pd.MultiIndex.from_tuples(
            [('2019', 'h1', 'p1', 'family')], names=['t', 'i', 'plot_id', 'source']),
    )
    with pytest.raises(ValueError, match='PersonDays'):
        audit.audit_total_labor_days(labor, days_col='Other')


def test_merge_refuses_a_native_or_ratio_record():
    idx = pd.DataFrame({'t': ['2019'], 'i': ['h1']})
    rec = audit.partial_sum_record(
        idx, ['t', 'i'], np.array([True]), omission_reasons={'gone': np.array([False])})
    native = {k: v for k, v in rec.items() if k != 'entity_prefix'}
    ratio = {**rec, 'plots_partial_numerator': 0}
    other = audit.partial_sum_record(
        idx, ['t', 'i'], np.array([True]), omission_reasons={'lost': np.array([False])})
    for bad in (native, ratio, other):
        with pytest.raises(ValueError, match='merge_partial_sum_records'):
            audit.merge_partial_sum_records({'A': rec, 'B': bad})


def test_merge_partial_sum_records_matches_single_pass_pooled():
    df_a = pd.DataFrame(
        {'PersonDays': [10.0, NAN, NAN]},
        index=pd.MultiIndex.from_tuples(
            [('2019', 'h1', 'p1', 'family'),
             ('2019', 'h1', 'p1', 'hired'),
             ('2019', 'h2', 'p1', 'family')],
            names=['t', 'i', 'plot_id', 'source'],
        ),
    )
    df_b = pd.DataFrame(
        {'PersonDays': [5.0, NAN]},
        index=pd.MultiIndex.from_tuples(
            [('2019', 'h1', 'p1', 'family'),
             ('2019', 'h3', 'p1', 'hired')],
            names=['t', 'i', 'plot_id', 'source'],
        ),
    )
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        _, rec_a = audit.audit_total_labor_days(df_a)
        _, rec_b = audit.audit_total_labor_days(df_b)
        pooled = pd.concat({'A': df_a, 'B': df_b}, names=['country'])
        _, rec_pooled = audit.audit_total_labor_days(pooled)

    merged = audit.merge_partial_sum_records({'A': rec_a, 'B': rec_b})
    assert audit.verify_partition_invariant(merged)
    assert merged == rec_pooled
    assert merged['levels'] == ['country', 't', 'i']
    assert sorted(merged['by_wave']) == ['A', 'B']
    assert ['A', '2019', 'h1'] in merged['partial']['missing_person_days']
    assert ['B', '2019', 'h3'] in merged['none']['missing_person_days']


# ---------------------------------------------------------------------------
# 2. Offline synthetic tests for all 7 reductions
# ---------------------------------------------------------------------------


def test_audit_harvest_kg_partial_none_nil_and_unknown_plot():
    rows = [
        ('2019', 'h1', 'p1', 'Maize', 'Kg', 100.0),          # used -> p1 Maize partial
        ('2019', 'h1', 'p1', 'Maize', 'Sac gros', 2.0),      # no_unit_factor
        ('2019', 'h1', 'p2', 'Rice', 'Kg', 0.0),             # zero_quantity -> nil_only
        ('2019', 'h2', 'p1', 'Millet', 'Kg', NAN),           # missing_quantity -> none
        ('2019', 'h2', 'p2', 'Millet', 'Unknown', 5.0),      # missing_unit -> none
        ('2019', 'h2', 'p3', 'Millet', 'Value', 500.0),      # currency_unit -> none
        ('2019', 'h3', 'unknown_plot', 'Maize', 'Kg', 20.0), # excluded unknown_plot
    ]
    df = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'crop', 'u', 'Quantity'])
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u'])

    res, rec = audit.audit_harvest_kg(df)
    assert audit.verify_partition_invariant(rec)
    assert len(res) == rec['groups_served'] == 1
    assert rec['levels'] == ['t', 'i', 'plot_id', 'j']
    assert rec['lines'] == 6
    assert rec['lines_used'] == 1
    assert rec['lines_nil'] == {'zero_quantity': 1}
    assert rec['lines_omitted'] == {
        'missing_quantity': 1, 'missing_unit': 1,
        'currency_unit': 1, 'no_unit_factor': 1,
    }
    assert rec['lines_excluded'] == {'unknown_plot': 1}
    assert (rec['groups_complete'], rec['groups_partial'],
            rec['groups_none'], rec['groups_nil_only']) == (0, 1, 3, 1)
    assert rec['partial']['no_unit_factor'] == [['2019', 'h1', 'p1', 'Maize']]


def test_audit_yield_kg_multi_crop_numerator_and_subplot_area_denominator():
    # Uganda-style parcel projection: h1 parcel 1 has 2 crops (1 Kg, 1 Sac -> partial numerator);
    # h2 parcel 1 has 1 Kg crop and 2 sub-plots (1_A valid Area, 1_B NA Area -> partial denominator);
    # h3 parcel 1 has 1 Sac crop and valid Area -> none (no_unit_factor);
    # h4 parcel 1 has 1 Kg crop and NA Area -> none (missing_area).
    cp = pd.DataFrame([
        ('2019', 'h1', 'h1-1-1', 'Maize', 'Kg', 200.0),
        ('2019', 'h1', 'h1-1-2', 'Beans', 'Sac gros', 3.0),
        ('2019', 'h2', 'h2-1-1', 'Maize', 'Kg', 100.0),
        ('2019', 'h3', 'h3-1-1', 'Maize', 'Sac gros', 4.0),
        ('2019', 'h4', 'h4-1-1', 'Maize', 'Kg', 50.0),
    ], columns=['t', 'i', 'plot_id', 'j', 'u', 'Quantity']).set_index(['t', 'i', 'plot_id', 'j', 'u'])
    cp.attrs['country'] = 'Uganda'

    pf = pd.DataFrame([
        ('2019', 'h1', '1_A', 2.0),
        ('2019', 'h2', '1_A', 1.0),
        ('2019', 'h2', '1_B', NAN),
        ('2019', 'h3', '1_A', 1.5),
        ('2019', 'h4', '1_A', NAN),
        ('2019', 'h9', '9_A', NAN),  # fallow uncropped plot: outside yield universe
    ], columns=['t', 'i', 'plot_id', 'Area']).set_index(['t', 'i', 'plot_id'])
    pf.attrs['country'] = 'Uganda'

    res, rec = audit.audit_yield_kg(cp, pf, on='parcel')
    assert audit.verify_partition_invariant(rec)
    assert len(res) == rec['plots_served'] == 2
    assert rec['plots_partial'] == 2
    assert rec['plots_partial_numerator'] == 1
    assert rec['plots_partial_denominator'] == 1
    assert rec['plots_none'] == 2
    assert rec['partial']['no_unit_factor'] == [['2019', 'h1', '1']]
    assert rec['partial']['missing_area'] == [['2019', 'h2', '1']]
    assert rec['none']['no_unit_factor'] == [['2019', 'h3', '1']]
    assert rec['none']['missing_area'] == [['2019', 'h4', '1']]
    # Fallow plot h9 must not appear as a yield omission.
    assert rec['plots_total'] == 4
    assert rec['plots_unmatched'] == 0


def test_a_used_harvest_without_an_area_row_is_unmatched_not_nil():
    names = ['t', 'i', 'plot_id', 'j', 'u']
    cp = pd.DataFrame([
        ('2019', 'h1', 'p1', 'Maize', 'Kg', 200.0),
        ('2019', 'h2', 'p1', 'Maize', 'Kg', 100.0),   # no area row at all
        ('2019', 'h3', 'p1', 'Maize', 'Kg', 0.0),     # nothing harvested
        ('2019', 'h4', 'Farm-level', 'Maize', 'Kg', 5.0),
    ], columns=[*names, 'Quantity']).set_index(names)
    pf = pd.DataFrame([
        ('2019', 'h1', 'p1', 2.0),
        ('2019', 'h3', 'p1', 1.0),
        ('2019', 'h4', 'Farm-level', 1.0),
        ('2019', 'h4', 'unknown_plot', 1.0),
    ], columns=['t', 'i', 'plot_id', 'Area']).set_index(['t', 'i', 'plot_id'])
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        res, rec = audit.audit_yield_kg(cp, pf, on='plot')
    assert len(res) == rec['plots_served'] == 1
    assert rec['plots_unmatched'] == 1
    assert rec['plots_nil_only'] == 1
    assert rec['plots_total'] == 3
    assert rec['by_wave']['2019']['plots_unmatched'] == 1
    assert audit.verify_partition_invariant(rec)
    # A count of keys is not a count of lines, and an unknown plot is not the farm.
    assert rec['lines_excluded'] == {'unknown_plot': 0, 'farm_level': 2, 'unknown_area_plot': 1}


def test_audit_fertilizer_rate_parcel_rollup_and_household_grain_fallback():
    # Parcel-grain rollup (Uganda style):
    # - h1 parcel 1: plot h1-1-1 uses Urea 100 Kg (served) + plot h1-1-2 uses Manure (none)
    #   -> parcel 1 is PARTIAL via plot-to-parcel rollup!
    # - h2 parcel 1: plot h2-1-1 uses Urea 50 Kg (served); area sub-plots 1_A=1ha, 1_B=NA
    #   -> parcel 1 is PARTIAL via denominator missing_area!
    # - h3 parcel 1: plot h3-1-1 uses Urea in Sac (no_unit_factor) -> NONE!
    # - h4 Farm-level acquisition row with Carrier_role -> excluded from omissions!
    pi = pd.DataFrame([
        ('2019', 'h1', 'h1-1-1', 'Urea', 'none', 'Kg', 100.0, pd.NA),
        ('2019', 'h1', 'h1-1-2', 'Organic manure', 'none', 'Kg', 50.0, pd.NA),
        ('2019', 'h2', 'h2-1-1', 'Urea', 'none', 'Kg', 50.0, pd.NA),
        ('2019', 'h3', 'h3-1-1', 'Urea', 'none', 'Sac', 2.0, pd.NA),
        ('2019', 'h4', 'Farm-level', 'Urea', 'none', 'Unknown', NAN, 'reported_F_purchase'),
    ], columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity', 'Carrier_role'])
    pi['Carrier_role'] = pi['Carrier_role'].astype('string')
    pi = pi.set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])
    pi.attrs['country'] = 'Uganda'

    pf = pd.DataFrame([
        ('2019', 'h1', '1_A', 2.0),
        ('2019', 'h2', '1_A', 1.0),
        ('2019', 'h2', '1_B', NAN),
        ('2019', 'h3', '1_A', 1.0),
    ], columns=['t', 'i', 'plot_id', 'Area']).set_index(['t', 'i', 'plot_id'])
    pf.attrs['country'] = 'Uganda'

    res, info = audit.audit_fertilizer_rate(pi, pf, nutrient='N', on='parcel')
    assert info['status'] == 'projected_to_land_key'
    # Whatever the live rate does with the numerator's record, the audit says so.
    assert info['currently_dropped_by_fertilizer_rate'] is (
        'nitrogen_partial_plots' not in res.attrs)

    proj = info['fertilizer_partial_plots']
    assert audit.verify_partition_invariant(proj)
    assert len(res) == proj['plots_served'] == 2
    assert proj['plots_partial'] == 2
    assert proj['plots_partial_numerator'] == 1
    assert proj['plots_partial_denominator'] == 1
    assert proj['plots_none'] == 1
    assert proj['partial']['refused_organic'] == [['2019', 'h1', '1']]
    assert proj['partial']['missing_area'] == [['2019', 'h2', '1']]
    assert proj['none']['no_unit_factor'] == [['2019', 'h3', '1']]
    assert proj['lines_excluded']['acquisition_only'] == 1

    # Household-grain fallback (EHCVM s16b shape without plot_id).
    pi_hh = pd.DataFrame([
        ('2019', 'h1', 'Urea', 'none', 'Kg', 100.0),
        ('2019', 'h1', 'Organic manure', 'none', 'Kg', 50.0),
    ], columns=['t', 'i', 'input', 'crop', 'u', 'Quantity']).set_index(['t', 'i', 'input', 'crop', 'u'])
    res_hh, info_hh = audit.audit_fertilizer_rate(pi_hh, pf)
    assert res_hh is None
    assert info_hh['status'] == 'unavailable_no_plot_id'
    # No rate, so nothing to say about what the rate drops; the error is the live one.
    assert info_hh['currently_dropped_by_fertilizer_rate'] is None
    assert info_hh['fertilizer_partial_plots'] is None
    with pytest.raises(ValueError) as live:
        T.fertilizer_rate(pi_hh, pf)
    assert info_hh['fertilizer_rate_error'] == f'ValueError: {live.value}'
    assert info_hh['numerator_nitrogen_partial_plots']['plots_partial'] == 1


def test_audit_total_labor_days_gate_zero_used_false_and_missing():
    # h1: family=10, hired=0 (gate-zero -> USED, NOT omitted!) -> complete
    # h2: family=8, hired=NA with Used=False -> nil (not_used), complete
    # h3: family=6, hired=NA with Used=True -> partial (missing_person_days)
    # h4: hired=NA with Used=NA -> none (missing_person_days)
    # h5: hired=NA with Used=False -> nil_only
    df = pd.DataFrame([
        ('2019', 'h1', 'p1', 'family', 10.0, True, '::plot_labor::member-day-sum'),
        ('2019', 'h1', 'p1', 'hired', 0.0, False, '::plot_labor::gate-zero'),
        ('2019', 'h2', 'p1', 'family', 8.0, True, pd.NA),
        ('2019', 'h2', 'p1', 'hired', NAN, False, pd.NA),
        ('2019', 'h3', 'p1', 'family', 6.0, True, pd.NA),
        ('2019', 'h3', 'p1', 'hired', NAN, True, pd.NA),
        ('2019', 'h4', 'p1', 'hired', NAN, pd.NA, pd.NA),
        ('2019', 'h5', 'p1', 'hired', NAN, False, pd.NA),
    ], columns=['t', 'i', 'plot_id', 'source', 'PersonDays', 'Used', 'Derivation'])
    df['Used'] = df['Used'].astype('boolean')
    df = df.set_index(['t', 'i', 'plot_id', 'source'])

    res, rec = audit.audit_total_labor_days(df)
    assert audit.verify_partition_invariant(rec)
    assert len(res) == rec['households_served'] == 3
    assert rec['lines_used'] == 4  # includes gate-zero 0.0!
    assert rec['lines_nil'] == {'not_used': 2}
    assert rec['lines_omitted'] == {'missing_person_days': 2}
    assert (rec['households_complete'], rec['households_partial'],
            rec['households_none'], rec['households_nil_only']) == (2, 1, 1, 1)
    assert rec['partial']['missing_person_days'] == [['2019', 'h3']]
    assert rec['none']['missing_person_days'] == [['2019', 'h4']]


def test_audit_farm_size_missing_nonpositive_and_given_up():
    # h1: valid plot + missing-area plot -> partial (missing_area)
    # h2: valid plot + 0.0-area plot -> partial (nonpositive_area)
    # h3: valid plot + StillHeld=False missing-area plot -> complete (nil: given_up)
    # h4: only missing-area plot -> none (missing_area)
    # h5: only StillHeld=False missing-area plot -> nil_only
    df = pd.DataFrame([
        ('2019', 'h1', 'p1', 1.5, True),
        ('2019', 'h1', 'p2', NAN, True),
        ('2019', 'h2', 'p1', 2.0, True),
        ('2019', 'h2', 'p2', 0.0, True),
        ('2019', 'h3', 'p1', 3.0, True),
        ('2019', 'h3', 'p2', NAN, False),
        ('2019', 'h4', 'p1', NAN, pd.NA),
        ('2019', 'h5', 'p1', NAN, False),
    ], columns=['t', 'i', 'plot_id', 'Area', 'StillHeld'])
    df['StillHeld'] = df['StillHeld'].astype('boolean')
    df = df.set_index(['t', 'i', 'plot_id'])

    res, rec = audit.audit_farm_size(df)
    assert audit.verify_partition_invariant(rec)
    assert len(res) == rec['households_served'] == 3
    assert rec['lines_nil'] == {'given_up': 2}
    assert rec['lines_omitted'] == {'missing_area': 2, 'nonpositive_area': 1}
    assert (rec['households_complete'], rec['households_partial'],
            rec['households_none'], rec['households_nil_only']) == (1, 2, 1, 1)
    assert rec['partial']['missing_area'] == [['2019', 'h1']]
    assert rec['partial']['nonpositive_area'] == [['2019', 'h2']]
    assert rec['none']['missing_area'] == [['2019', 'h4']]
    assert rec['households_partial_farm_level_unresolved'] == 0

    # A Farm-level total may already hold the blank plots' area (Uganda 2018-19).
    carried = pd.DataFrame(
        [('2019', 'h1', 'Farm-level', 4.0), ('2019', 'h1', 'p1', NAN)],
        columns=['t', 'i', 'plot_id', 'Area'],
    ).set_index(['t', 'i', 'plot_id'])
    _, rec = audit.audit_farm_size(carried)
    assert rec['households_partial'] == 1
    assert rec['households_partial_farm_level_unresolved'] == 1


def test_audit_gross_crop_revenue_distinguishes_nonsale_from_unvalued_sale():
    # h1: Maize sold (Value_sold=5000) + Beans unsold (Sold=False, qty=0, val=NA) -> complete
    # h2: Maize sold (Value_sold=4000) + Beans sold qty=10, val=NA -> partial (qty_pos)
    # h3: Maize Sold=True, qty=NA, val=NA -> none (indicated)
    # h4: Maize Unit_sold='Kg', qty=NA, val=NA -> none (indicated)
    # h5: Maize all NA -> nil_only
    # h6: Maize Value_sold=0 -> used (complete, served at 0.0)
    df = pd.DataFrame([
        ('2019', 'h1', 'p1', 'Maize', 'Kg', True, 20.0, 'Kg', 5000.0),
        ('2019', 'h1', 'p2', 'Beans', 'Kg', False, 0.0, pd.NA, NAN),
        ('2019', 'h2', 'p1', 'Maize', 'Kg', True, 15.0, 'Kg', 4000.0),
        ('2019', 'h2', 'p2', 'Beans', 'Kg', True, 10.0, 'Kg', NAN),
        ('2019', 'h3', 'p1', 'Maize', 'Kg', True, NAN, pd.NA, NAN),
        ('2019', 'h4', 'p1', 'Maize', 'Kg', pd.NA, NAN, 'Kg', NAN),
        ('2019', 'h5', 'p1', 'Maize', 'Kg', pd.NA, NAN, pd.NA, NAN),
        ('2019', 'h6', 'p1', 'Maize', 'Kg', True, 0.0, 'Kg', 0.0),
    ], columns=['t', 'i', 'plot_id', 'crop', 'u', 'Sold', 'Quantity_sold', 'Unit_sold', 'Value_sold'])
    df['Sold'] = df['Sold'].astype('boolean')
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u'])

    res, rec = audit.audit_gross_crop_revenue(df, by=None)
    assert audit.verify_partition_invariant(rec)
    assert len(res) == rec['groups_served'] == 3
    assert rec['lines_used'] == 3
    assert rec['lines_nil'] == {'not_sold': 2}
    assert rec['lines_omitted'] == {
        'missing_sale_value_qty_pos': 1,
        'missing_sale_value_indicated': 2,
    }
    assert (rec['groups_complete'], rec['groups_partial'],
            rec['groups_none'], rec['groups_nil_only']) == (2, 1, 2, 1)
    assert rec['partial']['missing_sale_value_qty_pos'] == [['2019', 'h2']]
    assert rec['none']['missing_sale_value_indicated'] == [['2019', 'h3'], ['2019', 'h4']]

    # Also verify by='j' crop grain.
    res_j, rec_j = audit.audit_gross_crop_revenue(df, by='j')
    assert audit.verify_partition_invariant(rec_j)
    assert len(res_j) == rec_j['groups_served'] == 3
    assert rec_j['groups_partial'] == 0
    assert rec_j['groups_none'] == 3


def test_audit_tlu_unmapped_positive_vs_zero_headcount_and_reason_order():
    # h1: Cattle=2 (used) + Guinea Fowl=0 (nil: zero_headcount) -> complete
    # h2: Cattle=1 (used) + Guinea Fowl=5 (omitted: no_tlu_factor) -> partial
    # h3: Cattle=0 (used at 0.0!) + Sheep=NA (omitted: missing_headcount) -> partial
    # h4: Guinea Fowl=NA (BOTH missing_headcount AND no_tlu_factor!) -> none
    # h5: Camels=NA with RaisedOrOwned=False -> nil_only (not_owned)
    df = pd.DataFrame([
        ('2019', 'h1', 'Cattle', 2.0, True),
        ('2019', 'h1', 'Guinea Fowl', 0.0, False),
        ('2019', 'h2', 'Cattle', 1.0, True),
        ('2019', 'h2', 'Guinea Fowl', 5.0, True),
        ('2019', 'h3', 'Cattle', 0.0, True),
        ('2019', 'h3', 'Sheep', NAN, True),
        ('2019', 'h4', 'Guinea Fowl', NAN, True),
        ('2019', 'h5', 'Camels', NAN, False),
    ], columns=['t', 'i', 'animal', 'HeadCount', 'RaisedOrOwned'])
    df['RaisedOrOwned'] = df['RaisedOrOwned'].astype('boolean')
    df = df.set_index(['t', 'i', 'animal'])

    with warnings.catch_warnings():
        warnings.simplefilter('ignore', T.TLUCoverageWarning)
        res_hf, rec_hf = audit.audit_tlu(df, reason_order='headcount_first')
        res_ff, rec_ff = audit.audit_tlu(df, reason_order='factor_first')

    pd.testing.assert_frame_equal(res_hf, res_ff)
    assert audit.verify_partition_invariant(rec_hf)
    assert audit.verify_partition_invariant(rec_ff)
    assert len(res_hf) == rec_hf['households_served'] == 3
    assert rec_hf['lines_used'] == 3  # Cattle=2, Cattle=1, Cattle=0
    assert rec_hf['lines_nil'] == {'not_owned': 2, 'zero_headcount': 0}  # h1 Guinea Fowl has RaisedOrOwned=False first
    assert (rec_hf['households_complete'], rec_hf['households_partial'],
            rec_hf['households_none'], rec_hf['households_nil_only']) == (1, 2, 1, 1)

    # Headcount-first vs factor-first diverge cleanly on h4 (both missing).
    assert rec_hf['lines_omitted'] == {'missing_headcount': 2, 'no_tlu_factor': 1}
    assert rec_ff['lines_omitted'] == {'no_tlu_factor': 2, 'missing_headcount': 1}
    assert rec_hf['none']['missing_headcount'] == [['2019', 'h4']]
    assert rec_ff['none']['no_tlu_factor'] == [['2019', 'h4']]


# ---------------------------------------------------------------------------
# 3. Static reachability: AST imports and _BUILD_TRANSFORMS closures
# ---------------------------------------------------------------------------


def test_audit_module_is_unimported_by_production_library():
    pkg_dir = Path(ll.__file__).resolve().parent
    importers: list[str] = []
    for py in sorted(pkg_dir.rglob('*.py')):
        if py.name == '_partial_sum_disclosure_audit.py':
            continue
        src = py.read_text(encoding='utf-8')
        if '_partial_sum_disclosure_audit' not in src:
            continue
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and '_partial_sum_disclosure_audit' in node.module:
                importers.append(str(py.relative_to(pkg_dir)))
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if '_partial_sum_disclosure_audit' in alias.name:
                        importers.append(str(py.relative_to(pkg_dir)))
    assert importers == [], f"Prototype module must remain unimported: {importers}"


def test_zero_build_transforms_and_framework_imports_closure_coupling():
    # Mandatory explicit _BUILD_TRANSFORMS unpack check.
    assert len(_br._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _br._BUILD_TRANSFORMS.items():
        parts = _br._closure_parts(fn, set())
        assert len(parts) > 0, f"Empty closure for {name}"
        assert not any('_partial_sum_disclosure_audit' in p for p in parts)

    probe = audit.probe_cache_hash_blast_radius()
    assert probe['zero_blast_radius_for_all_7_targets'] is True
    assert probe['build_transforms_transformations_hits'] == {}
    assert probe['build_transforms_audit_module_hits'] == []
    assert probe['framework_imports_audit_module_countries'] == []
    for sym, owners in probe['target_reduction_closure_owners'].items():
        assert owners == [], f"{sym} unexpectedly entered build closure of {owners}"
    # Known positive control: Ethiopia/_/ethiopia.py imports harvest_kg_factors.
    assert 'Ethiopia' in probe['shared_helper_closure_owners']['lsms_library.transformations.harvest_kg_factors']

    # The hashes repeat within one tree.  This compares no two revisions.
    for cname in ('Senegal', 'Guinea-Bissau'):
        c = ll.Country(cname)
        for tbl in ('crop_production', 'plot_features', 'plot_inputs', 'plot_labor', 'livestock'):
            h1 = c._table_cache_hash(tbl, c.waves)
            h2 = c._table_cache_hash(tbl, c.waves)
            assert _HEX64.match(h1) and h1 == h2


# ---------------------------------------------------------------------------
# 4. Held-data empirical sizing tests (Senegal & Guinea-Bissau)
# ---------------------------------------------------------------------------


@pytest.fixture(scope='module')
def held_sizing():
    return audit.run_country_sizing_audit(('Senegal', 'Guinea-Bissau'))


@pytest.mark.requires_s3
def test_senegal_held_data_7_reduction_sizing(held_sizing):
    sen = held_sizing['Senegal']

    # 1. harvest_kg (2018-19 & 2021-22).  crop_production serves 2021-22 since
    #    GH #2747 (6,719 rows); the 2018-19 cell is what the whole country was
    #    before that, so it is pinned by wave and must not move.
    hk = sen['harvest_kg']['record']
    assert sen['harvest_kg']['served_rows'] == hk['groups_served'] == 7317
    assert (hk['groups_total'], hk['groups_complete'], hk['groups_partial'],
            hk['groups_none'], hk['groups_nil_only']) == (15135, 7317, 0, 7207, 611)
    assert hk['lines_omitted'] == {
        'missing_quantity': 1638, 'missing_unit': 4,
        'currency_unit': 0, 'no_unit_factor': 5565,
    }
    hk18, hk21 = hk['by_wave']['2018-19'], hk['by_wave']['2021-22']
    assert (hk18['groups_total'], hk18['groups_complete'], hk18['groups_partial'],
            hk18['groups_none'], hk18['groups_nil_only']) == (8416, 2366, 0, 5467, 583)
    assert hk18['lines_omitted'] == {
        'missing_quantity': 7, 'missing_unit': 2,
        'currency_unit': 0, 'no_unit_factor': 5458,
    }
    assert (hk21['groups_total'], hk21['groups_complete'], hk21['groups_partial'],
            hk21['groups_none'], hk21['groups_nil_only']) == (6719, 4951, 0, 1740, 28)
    assert hk21['lines_omitted'] == {
        'missing_quantity': 1631, 'missing_unit': 2,
        'currency_unit': 0, 'no_unit_factor': 107,
    }

    # 2. yield_kg (2018-19 & 2021-22, literal land key -> on='parcel' == on='plot')
    yk = sen['yield_kg_parcel']['record']
    assert sen['yield_kg_parcel']['served_rows'] == yk['plots_served'] == 7016
    assert (yk['plots_total'], yk['plots_complete'], yk['plots_partial'],
            yk['plots_none'], yk['plots_nil_only']) == (13819, 6750, 266, 6301, 501)
    assert (yk['plots_partial_numerator'], yk['plots_partial_denominator']) == (266, 0)
    assert (yk['households_partial'], yk['households_none']) == (224, 3103)
    assert yk['partial_reason_counts']['no_unit_factor'] == 204
    assert yk['partial_reason_counts']['missing_quantity'] == 66
    assert yk['plots_unmatched'] == 1
    yk18, yk21 = yk['by_wave']['2018-19'], yk['by_wave']['2021-22']
    assert (yk18['plots_total'], yk18['plots_served'], yk18['plots_complete'], yk18['plots_partial'],
            yk18['plots_none'], yk18['plots_nil_only']) == (7712, 2280, 2089, 191, 4955, 477)
    assert (yk18['households_partial'], yk18['households_none']) == (162, 2286)
    assert (yk21['plots_total'], yk21['plots_served'], yk21['plots_complete'], yk21['plots_partial'],
            yk21['plots_none'], yk21['plots_nil_only']) == (6107, 4736, 4661, 75, 1346, 24)
    assert (yk21['households_partial'], yk21['households_none']) == (62, 817)
    assert sen['yield_kg_plot']['served_rows'] == 7016

    # 3. fertilizer_rate (household-grain s16b -> no plot_id; upstream nitrogen_partial_plots)
    fr = sen['fertilizer_rate']
    assert fr['status'] == 'unavailable_no_plot_id'
    assert fr['served_rows'] is None and fr['fertilizer_partial_plots'] is None
    assert fr['currently_dropped_by_fertilizer_rate'] is None
    npp = fr['numerator_nitrogen_partial_plots']
    # 2021-22 moved with GH #2485 (4,625 'Sac Gros' uses read as Kg): before it
    # the country was (984, 529, 2950) and 2021-22 was 52 partial, 1,842 none.
    # Then the second #2485 ruling of 2026-12-31 stated 50 kg for 761 sacks of
    # mineral fertiliser: before it (1699, 871, 2236), 2018-19 477 partial and
    # 1,108 none, 2021-22 394 and 1,128.
    assert (npp['plots_served'], npp['plots_partial'], npp['plots_none']) == (2447, 1244, 1490)
    # 646 until the #2485 guard left household 486004's urea line unstated.
    assert npp['by_wave']['2018-19']['plots_partial'] == 647
    assert npp['by_wave']['2018-19']['plots_none'] == 724
    # 439 and 1,042 (country (2171, 1086, 1766)) until medium and small sacks of
    # mineral fertiliser were given 50 and 25 kg (ruling of 2026-12-31).
    assert npp['by_wave']['2021-22']['plots_partial'] == 597
    assert npp['by_wave']['2021-22']['plots_none'] == 766

    # 4. total_labor_days (2018-19)
    tld = sen['total_labor_days']['record']
    assert sen['total_labor_days']['served_rows'] == tld['households_served'] == 2853
    assert (tld['households_total'], tld['households_complete'],
            tld['households_partial'], tld['households_none']) == (2854, 2852, 1, 1)
    assert tld['lines_omitted'] == {'missing_person_days': 2}

    # 5. farm_size (2018-19 & 2021-22)
    fs = sen['farm_size']['record']
    assert sen['farm_size']['served_rows'] == fs['households_served'] == 5533
    assert (fs['households_total'], fs['households_complete'],
            fs['households_partial'], fs['households_none']) == (5542, 5524, 9, 9)
    assert (fs['by_wave']['2018-19']['households_partial'],
            fs['by_wave']['2018-19']['households_none']) == (7, 3)
    assert (fs['by_wave']['2021-22']['households_partial'],
            fs['by_wave']['2021-22']['households_none']) == (2, 6)

    # 6. gross_crop_revenue (2018-19 & 2021-22; in 2018-19 the 9 qty_pos ==
    #    GH #2161 9,999 decodes; 2021-22, served since GH #2747, adds 2)
    gcr = sen['gross_crop_revenue_hh']['record']
    assert sen['gross_crop_revenue_hh']['served_rows'] == gcr['groups_served'] == 2820
    assert (gcr['groups_total'], gcr['groups_complete'], gcr['groups_partial'],
            gcr['groups_none'], gcr['groups_nil_only']) == (5541, 2811, 9, 4, 2717)
    assert gcr['lines_omitted'] == {
        'missing_sale_value_qty_pos': 11,
        'missing_sale_value_indicated': 6,
    }
    g18, g21 = gcr['by_wave']['2018-19'], gcr['by_wave']['2021-22']
    assert (g18['groups_total'], g18['groups_served'], g18['groups_complete'], g18['groups_partial'],
            g18['groups_none'], g18['groups_nil_only']) == (2892, 1755, 1746, 9, 2, 1135)
    assert g18['lines_omitted'] == {
        'missing_sale_value_qty_pos': 9,
        'missing_sale_value_indicated': 6,
    }
    assert (g21['groups_total'], g21['groups_served'], g21['groups_complete'], g21['groups_partial'],
            g21['groups_none'], g21['groups_nil_only']) == (2649, 1065, 1065, 0, 2, 1582)
    assert g21['lines_omitted'] == {
        'missing_sale_value_qty_pos': 2,
        'missing_sale_value_indicated': 0,
    }
    gcr_j = sen['gross_crop_revenue_by_j']['record']
    assert (gcr_j['groups_served'], gcr_j['groups_partial'], gcr_j['groups_none']) == (4223, 2, 13)
    j18, j21 = gcr_j['by_wave']['2018-19'], gcr_j['by_wave']['2021-22']
    assert (j18['groups_served'], j18['groups_partial'], j18['groups_none']) == (2753, 2, 11)
    assert (j21['groups_served'], j21['groups_partial'], j21['groups_none']) == (1470, 0, 2)

    # 7. tlu (2018-19)
    tlu = sen['tlu_headcount_first']['record']
    assert sen['tlu_headcount_first']['served_rows'] == tlu['households_served'] == 3843
    assert (tlu['households_total'], tlu['households_complete'],
            tlu['households_partial'], tlu['households_none']) == (3879, 3714, 129, 36)
    assert tlu['lines_nil'] == {'not_owned': 0, 'zero_headcount': 1}
    assert tlu['lines_omitted'] == {'missing_headcount': 85, 'no_tlu_factor': 90}


@pytest.mark.requires_s3
def test_guinea_bissau_held_data_7_reduction_sizing(held_sizing):
    gnb = held_sizing['Guinea-Bissau']

    # 1. harvest_kg (2018-19)
    hk = gnb['harvest_kg']['record']
    assert gnb['harvest_kg']['served_rows'] == hk['groups_served'] == 731
    assert (hk['groups_total'], hk['groups_complete'], hk['groups_partial'],
            hk['groups_none'], hk['groups_nil_only']) == (12188, 731, 0, 9862, 1595)
    assert hk['lines_omitted'] == {
        'missing_quantity': 0, 'missing_unit': 1,
        'currency_unit': 0, 'no_unit_factor': 9861,
    }

    # 2. yield_kg (2018-19): held on 'parcel' (GH #1531), active on 'plot'
    yk_p = gnb['yield_kg_parcel']['record']
    assert gnb['yield_kg_parcel']['served_rows'] == yk_p['plots_served'] == 0
    # 545 usable harvests with no usable area row and nothing omitted.  A plot that
    # also omits a harvest line is in plots_none.
    assert yk_p['plots_unmatched'] == 545
    assert audit.verify_partition_invariant({**yk_p})

    yk = gnb['yield_kg_plot']['record']
    assert gnb['yield_kg_plot']['served_rows'] == yk['plots_served'] == 473
    assert (yk['plots_total'], yk['plots_complete'], yk['plots_partial'],
            yk['plots_none'], yk['plots_nil_only']) == (9873, 379, 94, 8487, 913)
    assert (yk['plots_partial_numerator'], yk['plots_partial_denominator']) == (94, 0)
    assert (yk['households_partial'], yk['households_none']) == (91, 3407)
    assert yk['lines_omitted']['missing_area'] == 2299

    # 3. fertilizer_rate (household-grain s16b -> no plot_id; upstream nitrogen_partial_plots)
    fr = gnb['fertilizer_rate']
    assert fr['status'] == 'unavailable_no_plot_id'
    assert fr['served_rows'] is None and fr['fertilizer_partial_plots'] is None
    assert fr['currently_dropped_by_fertilizer_rate'] is None
    npp = fr['numerator_nitrogen_partial_plots']
    assert (npp['plots_served'], npp['plots_partial'], npp['plots_none']) == (189, 121, 330)
    assert npp['lines_omitted'] == {
        'refused_organic': 515, 'no_share': 41, 'missing_quantity': 0,
        'missing_unit': 0, 'currency_unit': 0, 'no_unit_factor': 29,
    }

    # 4. total_labor_days (2018-19): clean control (0 missing PersonDays)
    tld = gnb['total_labor_days']['record']
    assert gnb['total_labor_days']['served_rows'] == tld['households_served'] == 3599
    assert (tld['households_total'], tld['households_complete'],
            tld['households_partial'], tld['households_none']) == (3599, 3599, 0, 0)
    assert tld['lines_omitted'] == {'missing_person_days': 0}

    # 5. farm_size (2018-19): 2,299 missing-area plots -> 387 partial, 727 none
    fs = gnb['farm_size']['record']
    assert gnb['farm_size']['served_rows'] == fs['households_served'] == 2888
    assert (fs['households_total'], fs['households_complete'],
            fs['households_partial'], fs['households_none']) == (3615, 2501, 387, 727)
    assert fs['lines_omitted'] == {'missing_area': 2299, 'nonpositive_area': 0}

    # 6. gross_crop_revenue (2018-19; 3 qty_pos == GH #2161 9,999 decodes)
    gcr = gnb['gross_crop_revenue_hh']['record']
    assert gnb['gross_crop_revenue_hh']['served_rows'] == gcr['groups_served'] == 2667
    assert (gcr['groups_total'], gcr['groups_complete'], gcr['groups_partial'],
            gcr['groups_none'], gcr['groups_nil_only']) == (3615, 2664, 3, 0, 948)
    assert gcr['lines_omitted'] == {
        'missing_sale_value_qty_pos': 3,
        'missing_sale_value_indicated': 0,
    }
    gcr_j = gnb['gross_crop_revenue_by_j']['record']
    assert (gcr_j['groups_served'], gcr_j['groups_partial'], gcr_j['groups_none']) == (4418, 0, 3)

    # 7. tlu (2018-19): 3 Guinea Fowl rows missing BOTH HeadCount and factor
    tlu_hf = gnb['tlu_headcount_first']['record']
    tlu_ff = gnb['tlu_factor_first']['record']
    assert gnb['tlu_headcount_first']['served_rows'] == tlu_hf['households_served'] == 3493
    assert (tlu_hf['households_total'], tlu_hf['households_complete'],
            tlu_hf['households_partial'], tlu_hf['households_none']) == (3521, 3222, 271, 28)
    assert tlu_hf['lines_nil'] == {'not_owned': 0, 'zero_headcount': 12}
    assert tlu_hf['lines_omitted'] == {'missing_headcount': 27, 'no_tlu_factor': 279}
    assert tlu_ff['lines_omitted'] == {'no_tlu_factor': 282, 'missing_headcount': 24}
