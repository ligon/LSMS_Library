"""GH #1083 -- Pre-ruling diagnostic and design audit tests for GhanaLSS 1991-92
(GLSS3) stratum-varying food recall windows (urban 30 d vs rural 14 d).

Tiers:
- Offline synthetic & static wiring tests (always run):
  * Per-row RecallDays stamping, visit-collapse propagation, and period=
    rescaling ('day', 'week', 'month', 'year') on food_expenditures and
    food_quantities(units='units'), verifying exact 30/14 (2.142857x)
    urban/rural distortion elimination and JSON-serializable attrs['period'].
  * Loud conflict refusal when a household (t, i) carries mixed RecallDays,
    missing exposure, non-positive/non-finite RecallDays, or unsupported
    tables (food_prices / food_acquired -> TypeError).
  * Synthetic end-to-end tests of coverage, S0B schedule (including an
    urban-coded 8-visit anomaly cluster), S9B/S8H visit-slot audit,
    EXP10/EXP7/POV_GH annualization benchmark, and Rule A vs Rule B
    period= simulation.
  * Static AST isolation + _BUILD_TRANSFORMS closure isolation + deterministic
    64-char hex cache-hash verification (0 cache hashes moved).
- Held-data L1 tests (``@pytest.mark.requires_s3``):
  * Strictly single-wave GhanaLSS 1991-92 checks pinning exact urban/rural
    household & row counts, S0B.DTA visit-span medians (30.0 d urban /
    14.0 d rural), S9B/S8H visit 9..11 rural exceptions and 11 urban-coded
    8-visit cluster emptiness, EXP10/EXP7/POV_GH exact annualization ratios,
    Rule A vs Rule B period='week' distortion elimination, and current
    PeriodUnavailableError on development.
"""
from __future__ import annotations

import ast
import json
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _ghanalss_1991_stratum_recall_audit as audit
from lsms_library.errors import PeriodUnavailableError
from lsms_library.paths import countries_root
from lsms_library.recall import PERIOD_ATTRS_KEY, PERIOD_DAYS

REPO_ROOT = countries_root().parent.parent
GHANA_ROOT = countries_root() / 'GhanaLSS'
HEX64 = re.compile(r'^[0-9a-f]{64}$')


# ---------------------------------------------------------------------------
# Synthetic fixtures
# ---------------------------------------------------------------------------

def _synthetic_food_acquired() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Synthetic 2-urban (30 d) + 2-rural (14 d) households across visits.

    Uses cluster IDs >= 9000 (outside GLSS3's real 3002..3796 cluster range).
    """
    # Households U1 (11-visit urban), U2 (urban-coded 8-visit anomaly),
    # R1 & R2 (8-visit rural).  Each spends 100/day so true weekly spend = 700.
    rows = []
    # U1: 10 asks x 300 = 3,000 over 30 days (100/day)
    for v in range(2, 12):
        rows.append(('1991-92', '900101', 'Maize', 'Value', 'purchased', v, 300.0, 300.0, np.nan))
    # U2 (urban-coded 8-visit anomaly): 7 asks x 200 = 1,400 over 14 days (100/day)
    for v in range(2, 9):
        rows.append(('1991-92', '900201', 'Maize', 'Value', 'purchased', v, 200.0, 200.0, np.nan))
    # R1: 7 asks x 200 = 1,400 over 14 days (100/day) + produced cassava 14 bowls
    for v in range(2, 9):
        rows.append(('1991-92', '910001', 'Maize', 'Value', 'purchased', v, 200.0, 200.0, np.nan))
        rows.append(('1991-92', '910001', 'Cassava', 'Bowl', 'produced', v, 2.0, np.nan, 50.0))
    # R2: 7 asks x 200 = 1,400 over 14 days (100/day)
    for v in range(2, 9):
        rows.append(('1991-92', '910002', 'Maize', 'Value', 'purchased', v, 200.0, 200.0, np.nan))

    df = pd.DataFrame(
        rows,
        columns=['t', 'i', 'j', 'u', 's', 'visit', 'Quantity', 'Expenditure', 'Price'],
    ).set_index(['t', 'i', 'j', 'u', 's', 'visit'])

    sample = pd.DataFrame([
        {'t': '1991-92', 'i': '900101', 'v': '9001', 'Rural': 'Urban'},
        {'t': '1991-92', 'i': '900201', 'v': '9002', 'Rural': 'Urban'},
        {'t': '1991-92', 'i': '910001', 'v': '9100', 'Rural': 'Rural'},
        {'t': '1991-92', 'i': '910002', 'v': '9100', 'Rural': 'Rural'},
    ]).set_index(['t', 'i'])
    return df, sample


def _synthetic_raw_glss3():
    """Synthetic minimal S0A/S0B/S9B/S8H/POV_GH/EXP10/EXP7 with 3 clusters >= 9000."""
    # Cluster 9001 (loc2=1, 11 visits, 3d step -> 30d span)
    # Cluster 9002 (loc2=1, 8 visits, 2d step -> 14d span; urban-coded 8-visit anomaly)
    # Cluster 9100 (loc2=2, 8 visits, 2d step -> 14d span)
    hh_specs = [
        (9001.0, 1.0, 1.0, 11, 3),
        (9002.0, 1.0, 1.0, 8, 2),
        (9100.0, 1.0, 2.0, 8, 2),
    ]
    s0a_rows, s0b_rows, s9b_rows, s8h_rows, pov_rows, exp10_rows, exp7_rows = (
        [], [], [], [], [], [], []
    )
    base_date = pd.Timestamp('1992-03-01')
    for cl, nh, loc2, n_vis, step in hh_specs:
        s0a_rows.append({'clust': cl, 'nh': nh, 'dd': 1.0, 'mm': 3.0, 'yy': 92.0})
        s0b_r = {'clust': cl, 'nh': nh}
        for k in range(1, 12):
            if k <= n_vis:
                dt = base_date + pd.Timedelta(days=(k - 1) * step)
                s0b_r[f'vd{k}'] = float(dt.day)
                s0b_r[f'vm{k}'] = float(dt.month)
                s0b_r[f'vy{k}'] = float(dt.year - 1900)
            else:
                s0b_r[f'vd{k}'] = np.nan
                s0b_r[f'vm{k}'] = np.nan
                s0b_r[f'vy{k}'] = np.nan
        s0b_rows.append(s0b_r)

        # S9B: q1..q10 for 11-visit, q1..q7 for 8-visit (q1=150, later=100)
        n_asks = n_vis - 1
        s9b_r = {'clust': cl, 'nh': nh, 'fdexpcd': 1.0}
        for k in range(1, 11):
            s9b_r[f's9bq{k}'] = (150.0 if k == 1 else 100.0) if k <= n_asks else 0.0
        s9b_rows.append(s9b_r)

        q2_sum = sum(s9b_r[f's9bq{k}'] for k in range(2, 11))
        is_11 = n_vis == 11
        e10_factor = audit.GSS_EXP10_URBAN_FACTOR if is_11 else audit.GSS_EXP10_RURAL_FACTOR
        adj = audit.GSS_EXPFOODC_URBAN_ADJ if is_11 else audit.GSS_EXPFOODC_RURAL_ADJ
        foodexp = q2_sum * e10_factor
        exp10_rows.append({'clust': cl, 'nh': nh, 'fdexpcd': 1.0, 'foodexp': foodexp})

        # S8H & EXP7
        s8h_r = {'clust': cl, 'nh': nh, 'homagrcd': 10.0, 's8hq14': 20.0}
        for k in range(3, 13):
            ask_idx = k - 2
            s8h_r[f's8hq{k}'] = 2.0 if ask_idx <= n_asks else 0.0
        s8h_rows.append(s8h_r)
        val_q2_10 = sum(s8h_r[f's8hq{k}'] for k in range(4, 13)) * 20.0
        e7_factor = (
            audit.GSS_EXP7_URBAN_MONTH_FACTOR if is_11 else audit.GSS_EXP7_RURAL_MONTH_FACTOR
        )
        hp = val_q2_10 * 6.0 * e7_factor
        exp7_rows.append({'clust': cl, 'nh': nh, 'homagrcd': 10.0, 'months': 6.0, 'hp': hp})

        pov_rows.append({
            'clust': cl, 'nh': nh, 'loc2': loc2,
            'expfoodc': foodexp * adj,
            'impfoodc': hp * adj,
        })

    # Add 1 extra S0A-only household absent from POV_GH / S9B / S8H
    s0a_rows.append({'clust': 9999.0, 'nh': 1.0, 'dd': 1.0, 'mm': 3.0, 'yy': 92.0})
    return (
        pd.DataFrame(s0a_rows),
        pd.DataFrame(s0b_rows),
        pd.DataFrame(s9b_rows),
        pd.DataFrame(s8h_rows),
        pd.DataFrame(pov_rows),
        pd.DataFrame(exp10_rows),
        pd.DataFrame(exp7_rows),
    )


# ---------------------------------------------------------------------------
# Offline synthetic unit tests (always run)
# ---------------------------------------------------------------------------

def test_stratum_stamped_period_rescaling_across_visit_collapse():
    """Per-row RecallDays survives visit collapse and eliminates the 30/14 distortion."""
    fa, _ = _synthetic_food_acquired()
    # Give urban household U1 30 d, rural R1 14 d (pure 1-to-1 urban/rural pair)
    fa_pair = fa.loc[fa.index.get_level_values('i').isin(['900101', '910001'])]
    stamped = audit.stamp_recall_days(fa_pair, {'900101': 30.0, '910001': 14.0})

    fe = audit.collapse_visit_with_recall_days(stamped, target='food_expenditures')
    assert list(fe.columns) == ['Expenditure', 'RecallDays']
    assert 'visit' not in fe.index.names

    # Unadjusted urban / rural expenditure ratio is inflated by 30/14 = 2.142857x
    raw_u = fe.xs('900101', level='i')['Expenditure'].sum()
    raw_r = fe.xs('910001', level='i')['Expenditure'].sum()
    assert raw_u == pytest.approx(3000.0)
    assert raw_r == pytest.approx(1400.0)
    assert raw_u / raw_r == pytest.approx(30.0 / 14.0)

    # Rescaling across all four canonical periods equalizes both to exact target_days * 100
    for period, target_days in PERIOD_DAYS.items():
        scaled = audit.rescale_row_recall_to_period(fe, period, table='food_expenditures')
        u_val = scaled.xs('900101', level='i')['Expenditure'].sum()
        r_val = scaled.xs('910001', level='i')['Expenditure'].sum()
        assert u_val == pytest.approx(100.0 * target_days)
        assert r_val == pytest.approx(100.0 * target_days)
        assert u_val / r_val == pytest.approx(1.0)
        # attrs['period'] must be plain JSON-serializable for to_parquet
        meta = scaled.attrs[PERIOD_ATTRS_KEY]['GhanaLSS']
        assert json.loads(json.dumps(meta)) == meta
        assert meta['period'] == period
        assert meta['waves']['1991-92']['exposures']['30d']['factor'] == pytest.approx(target_days / 30.0)
        assert meta['waves']['1991-92']['exposures']['14d']['factor'] == pytest.approx(target_days / 14.0)

    # Same contract on food_quantities(units='units') including produced Cassava bowls
    fq = audit.collapse_visit_with_recall_days(
        stamped, target='food_quantities', units='units'
    )
    fq_wk = audit.rescale_row_recall_to_period(fq, 'week', table='food_quantities')
    cassava_wk = fq_wk.xs(('910001', 'Cassava', 'Bowl', 'produced'),
                          level=('i', 'j', 'u', 's'))['Quantity'].iloc[0]
    assert cassava_wk == pytest.approx(14.0 * (7.0 / 14.0))


def test_mixed_recall_days_and_invalid_inputs_refuse_loudly():
    """Conflict within a household (t, i), missing exposure, or non-flow table raises."""
    fa, _ = _synthetic_food_acquired()
    stamped = audit.stamp_recall_days(
        fa, {'900101': 30.0, '900201': 14.0, '910001': 14.0, '910002': 14.0}
    )

    # Inject a conflict: give household 900101 two different RecallDays across visits
    bad = stamped.copy()
    mask = (bad.index.get_level_values('i') == '900101') & (bad.index.get_level_values('visit') == 2)
    bad.loc[mask, 'RecallDays'] = 14.0
    with pytest.raises(ValueError, match='Conflicting'):
        audit.validate_single_valued_recall_days(bad)
    with pytest.raises(ValueError, match='Conflicting'):
        audit.collapse_visit_with_recall_days(bad, target='food_expenditures')

    # Missing household in exposure map raises when require_complete=True
    with pytest.raises(ValueError, match='missing exposure'):
        audit.stamp_recall_days(fa, {'900101': 30.0}, require_complete=True)

    # Non-positive or NaN RecallDays raises
    bad_zero = stamped.copy()
    bad_zero.iloc[0, bad_zero.columns.get_loc('RecallDays')] = 0.0
    with pytest.raises(ValueError, match='non-positive'):
        audit.validate_single_valued_recall_days(bad_zero)

    # Non-flow tables refuse period= with TypeError (same contract as recall.py)
    fe = audit.collapse_visit_with_recall_days(stamped, target='food_expenditures')
    for refused in ('food_prices', 'food_acquired'):
        with pytest.raises(TypeError):
            audit.rescale_row_recall_to_period(fe, 'week', table=refused)
    with pytest.raises(ValueError, match='period='):
        audit.rescale_row_recall_to_period(fe, 'fortnight', table='food_expenditures')


def test_synthetic_end_to_end_diagnostics_and_rule_a_vs_rule_b():
    """Verify pure audit helpers detect the urban-coded 8-visit cluster anomaly."""
    s0a, s0b, s9b, s8h, pov, exp10, exp7 = _synthetic_raw_glss3()
    cov = audit.audit_stratum_coverage(s0a, s0b, s9b, s8h, pov)
    assert cov['s9b_households_missing_pov_gh'] == 0
    assert cov['s8h_households_missing_pov_gh'] == 0
    assert cov['s0a_missing_pov_gh_total'] == 1
    assert cov['pov_gh_mixed_loc2_clusters'] == 0

    s0b_sum, cl_11v = audit.audit_s0b_visit_schedule(s0a, s0b, pov)
    assert cl_11v == {9001.0: True, 9002.0: False, 9100.0: False}
    assert s0b_sum['clusters_by_stratum_and_schedule']['urban_8visit_anomaly_clusters'] == 1
    assert s0b_sum['elapsed_span']['Urban_11visit_clusters']['median'] == 30.0
    assert s0b_sum['elapsed_span']['Urban_8visit_anomaly_clusters']['median'] == 14.0
    assert s0b_sum['elapsed_span']['Rural_all']['median'] == 14.0

    slots = audit.audit_visit_slots(s9b, s8h, pov, cl_11v)
    assert slots['S9B']['Urban_8visit_anomaly']['q8_to_q10_positive_rows'] == 0
    assert slots['S8H']['Urban_8visit_anomaly']['v9_to_v11_positive_rows'] == 0
    assert slots['S9B']['Rural']['q8_to_q10_positive_rows'] == 0

    bench = audit.audit_pov_gh_annualization(s9b, s8h, pov, exp10, exp7, s0b, cl_11v)
    assert bench['by_group']['Urban_11visit']['exp10_over_s9b_q2_10_exact_365_27'] == 1
    assert bench['by_group']['Urban_8visit_anomaly']['exp10_over_s9b_q2_10_exact_365_12'] == 1
    assert bench['by_group']['Rural']['exp10_over_s9b_q2_10_exact_365_12'] == 1
    assert bench['by_group']['Urban_8visit_anomaly']['expfoodc_over_exp10_exact_rural_adj'] == 1

    # Compare Rule A (misclassifies 900201 as 30d -> -53.33% error) vs Rule B (exact 700/wk)
    fa, sample = _synthetic_food_acquired()
    sim = audit.simulate_period_conversion(fa, sample, cl_11v, periods=('week',))
    rule_a_anom = sim['rules']['rule_a_loc2']['food_expenditures']['periods']['week']['by_group']['Urban_8visit_anomaly']
    rule_b_anom = sim['rules']['rule_b_cluster_schedule']['food_expenditures']['periods']['week']['by_group']['Urban_8visit_anomaly']
    assert rule_b_anom['scaled_mean'] == pytest.approx(700.0)
    assert rule_a_anom['scaled_mean'] == pytest.approx(700.0 * (14.0 / 30.0), rel=1e-4)

    # Design matrix sanity
    opts = audit.design_options_matrix()
    assert len(opts) == 3
    assert sum(1 for o in opts if o['recommended']) == 1


def test_audit_module_statically_unimported_by_production_and_ghanalss():
    """AST check: production framework and GhanaLSS builders never import this audit."""
    module_name = '_ghanalss_1991_stratum_recall_audit'
    core_files = [
        REPO_ROOT / 'lsms_library' / name
        for name in (
            '__init__.py', 'country.py', 'feature.py',
            'recall.py', 'transformations.py', '_build_registry.py',
        )
    ]
    ghana_files = sorted(GHANA_ROOT.rglob('*.py'))
    assert ghana_files
    for path in core_files + ghana_files:
        tree = ast.parse(path.read_text(encoding='utf-8'))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert module_name not in alias.name, path
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ''
                assert module_name not in mod, path
                for alias in node.names:
                    assert alias.name != module_name, path


def test_zero_build_transform_closure_coupling_and_deterministic_hashes():
    """0 cache hashes moved: audit module is absent from _BUILD_TRANSFORMS closures
    and GhanaLSS cache/input hashes are deterministic 64-char hex digests.
    """
    audit_mod = 'lsms_library._ghanalss_1991_stratum_recall_audit'
    assert _build_registry._BUILD_TRANSFORMS
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        assert getattr(fn, '__module__', '') != audit_mod, name
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        for part in parts:
            assert audit_mod not in str(part), (name, part)

    from lsms_library import Country

    gh = Country('GhanaLSS', preload_panel_ids=False)
    for table in ('food_acquired', 'sample'):
        th1 = gh._table_cache_hash(table, ['1991-92'])
        th2 = gh._table_cache_hash(table, ['1991-92'])
        assert HEX64.match(th1) and th1 == th2
        wh1 = gh['1991-92']._input_hash(table)
        wh2 = gh['1991-92']._input_hash(table)
        assert HEX64.match(wh1) and wh1 == wh2


# ---------------------------------------------------------------------------
# Held-data L1 tests (strictly single-wave GhanaLSS 1991-92)
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def held_audit():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return audit.run_held_audit(include_kgs=True)


@pytest.mark.requires_s3
def test_held_1991_stratum_coverage_pins(held_audit):
    cov = held_audit['coverage']
    assert cov['file_counts']['S0A'] == {'rows': 4552, 'households': 4552, 'clusters': 366}
    assert cov['file_counts']['S0B'] == {'rows': 4522, 'households': 4522, 'clusters': 365}
    assert cov['file_counts']['S9B'] == {'rows': 104068, 'households': 4520, 'clusters': 365}
    assert cov['file_counts']['S8H'] == {'rows': 32052, 'households': 3070, 'clusters': 328}
    assert cov['file_counts']['POV_GH'] == {'rows': 4523, 'households': 4523, 'clusters': 365}

    assert cov['pov_gh_loc2_counts'] == {'Urban': 1578, 'Rural': 2945, 'Null': 0}
    assert cov['pov_gh_mixed_loc2_households'] == 0
    assert cov['pov_gh_mixed_loc2_clusters'] == 0
    # 100% of S9B and S8H households have a POV_GH / sample stratum
    assert cov['s9b_households_missing_pov_gh'] == 0
    assert cov['s8h_households_missing_pov_gh'] == 0
    assert cov['s0a_missing_pov_gh_total'] == 29
    assert cov['s0a_missing_pov_gh_in_pov_clusters'] == 19
    assert cov['s0a_missing_pov_gh_in_absent_clusters'] == 10
    assert cov['s0a_missing_pov_gh_absent_cluster_count'] == 1
    assert cov['s0a_has_locality_column'] is False
    assert cov['sample_summary']['matches_pov_gh_exactly'] is True
    assert cov['sample_summary']['rural_counts'] == {'Rural': 2945, 'Urban': 1578}

    from lsms_library import Country
    from lsms_library.local_tools import get_dataframe

    real_sample = Country('GhanaLSS', preload_panel_ids=False).sample(waves=['1991-92'])
    real_hhids = set(real_sample.index.get_level_values('i').astype(str))
    s0a_df = get_dataframe(str(GHANA_ROOT / '1991-92' / 'Data' / 'S0A.DTA'), convert_categoricals=False)
    real_hhids |= set(audit.make_hhid(s0a_df).astype(str))
    _, syn_sample = _synthetic_food_acquired()
    syn_hhids = set(syn_sample.index.get_level_values('i').astype(str))
    assert syn_hhids.isdisjoint(real_hhids)


@pytest.mark.requires_s3
def test_held_1991_s0b_visit_schedule_and_urban_8visit_anomaly_pins(held_audit):
    s0b = held_audit['s0b_schedule']
    cl = s0b['clusters_by_stratum_and_schedule']
    assert cl['urban_11visit_clusters'] == 89
    assert cl['urban_11visit_households'] == 1468
    assert cl['urban_8visit_anomaly_clusters'] == 11
    assert cl['urban_8visit_anomaly_households'] == 110
    assert cl['urban_8visit_anomaly_all_take_10'] is True
    assert cl['urban_8visit_anomaly_with_s0b_dates_clusters'] == 9
    assert cl['urban_8visit_anomaly_blank_s0b_clusters'] == 2
    assert cl['rural_clusters'] == 265
    assert cl['rural_households'] == 2945
    assert cl['rural_clusters_with_any_v9_11'] == 0
    assert s0b['rural_households_with_s0b_v9_11'] == 0

    # Visit-span medians match nominal protocol exactly
    spans = s0b['elapsed_span']
    assert spans['Urban_all']['median'] == 30.0
    assert spans['Urban_all']['exact_nominal_n'] == 1412
    assert spans['Urban_11visit_clusters']['median'] == 30.0
    assert spans['Urban_11visit_clusters']['exact_nominal_n'] == 1412
    assert spans['Urban_8visit_anomaly_clusters']['median'] == 14.0
    assert spans['Urban_8visit_anomaly_clusters']['exact_nominal_n'] == 86
    assert spans['Rural_all']['median'] == 14.0
    assert spans['Rural_all']['exact_nominal_n'] == 2590

    # Every step median gap is exactly 3.0 d (Urban) / 2.0 d (Rural)
    for k in range(2, 12):
        assert s0b['step_gaps']['Urban'][f'{k - 1}->{k}']['median_days'] == 3.0
    for k in range(2, 9):
        assert s0b['step_gaps']['Rural'][f'{k - 1}->{k}']['median_days'] == 2.0


@pytest.mark.requires_s3
def test_held_1991_s9b_s8h_visit_slot_pins(held_audit):
    s9b = held_audit['visit_slots']['S9B']
    s8h = held_audit['visit_slots']['S8H']

    # Rural S9B visits 9..11 (s9bq8..s9bq10): only 14 rows / 9 hh in s9bq8, 0 in q9..q10
    assert s9b['Rural']['q8_to_q10_positive_rows'] == 14
    assert s9b['Rural']['q8_to_q10_positive_households'] == 9
    assert s9b['Rural']['positive_rows_by_q']['s9bq9'] == 0
    assert s9b['Rural']['positive_rows_by_q']['s9bq10'] == 0
    assert s9b['Rural']['q8_to_q10_share_of_expenditure_pct'] < 0.01

    # Rural S8H visits 9..11 (s8hq10..s8hq12): 14 rows / 13 hh (0 in s8hq12)
    assert s8h['Rural']['v9_to_v11_positive_rows'] == 14
    assert s8h['Rural']['v9_to_v11_positive_households'] == 13
    assert s8h['Rural']['positive_rows_by_q']['s8hq12'] == 0

    # The 11 urban-coded 8-visit anomaly clusters have ZERO visits 9..11 in BOTH modules
    assert s9b['Urban_8visit_anomaly']['households'] == 110
    assert s9b['Urban_8visit_anomaly']['q8_to_q10_positive_rows'] == 0
    assert s8h['Urban_8visit_anomaly']['v9_to_v11_positive_rows'] == 0


@pytest.mark.requires_s3
def test_held_1991_pov_gh_annualization_alignment_pins(held_audit):
    bg = held_audit['pov_gh_benchmark']['by_group']

    # EXP10 uses exact 365/27 for Urban_11visit and exact 365/12 for Rural + Urban_8visit_anomaly
    assert bg['Urban_11visit']['exp10_over_s9b_q2_10_exact_365_27'] == 1435
    assert bg['Urban_11visit']['exp10_over_s9b_q2_10_exact_365_12'] == 0
    assert bg['Urban_8visit_anomaly']['exp10_over_s9b_q2_10_exact_365_12'] == 107
    assert bg['Urban_8visit_anomaly']['exp10_over_s9b_q2_10_exact_365_27'] == 0
    assert bg['Rural']['exp10_over_s9b_q2_10_exact_365_12'] == 2891
    assert bg['Rural']['exp10_over_s9b_q2_10_exact_365_27'] == 0

    # POV_GH.expfoodc / sum(EXP10.foodexp) is 100% constant by field schedule (zero exceptions)
    assert bg['Urban_11visit']['expfoodc_over_exp10_exact_urban_adj'] == 1465
    assert bg['Urban_8visit_anomaly']['expfoodc_over_exp10_exact_rural_adj'] == 110
    assert bg['Rural']['expfoodc_over_exp10_exact_rural_adj'] == 2944
    assert bg['Urban_11visit']['expfoodc_over_exp10_min'] == pytest.approx(audit.GSS_EXPFOODC_URBAN_ADJ, abs=1e-7)
    assert bg['Urban_8visit_anomaly']['expfoodc_over_exp10_min'] == pytest.approx(audit.GSS_EXPFOODC_RURAL_ADJ, abs=1e-7)
    assert bg['Rural']['expfoodc_over_exp10_min'] == pytest.approx(audit.GSS_EXPFOODC_RURAL_ADJ, abs=1e-7)

    # EXP7 own-production matches the exact same schedule split
    assert bg['Urban_11visit']['exp7_exact_urban_month_factor'] == 1317
    assert bg['Urban_8visit_anomaly']['exp7_exact_rural_month_factor'] == 266
    assert bg['Rural']['exp7_exact_rural_month_factor'] == 15005

    # Nominal vs actual elapsed-span: median ratio stays flat across span buckets
    nva = held_audit['pov_gh_benchmark']['nominal_vs_actual_span']
    assert abs(nva['Urban_11visit']['exact_nominal']['median_expfoodc_over_s9b']
               - nva['Urban_11visit']['lt_nominal']['median_expfoodc_over_s9b']) < 0.2
    assert abs(nva['Rural']['exact_nominal']['median_expfoodc_over_s9b']
               - nva['Rural']['lt_nominal']['median_expfoodc_over_s9b']) < 0.5


@pytest.mark.requires_s3
def test_held_1991_period_simulation_and_current_refusal_pins(held_audit):
    sim = held_audit['simulation']
    assert sim['food_acquired']['rows'] == 682547
    assert sim['food_acquired']['households'] == 4521
    assert sim['food_acquired']['purchased_rows'] == 394835
    assert sim['food_acquired']['produced_rows'] == 287712
    assert sim['food_acquired']['produced_quantity_notna_rows'] == 80419
    assert sim['food_acquired']['produced_price_only_padding_rows'] == 207293

    rule_a = sim['rules']['rule_a_loc2']
    rule_b = sim['rules']['rule_b_cluster_schedule']
    assert rule_a['food_expenditures']['rows'] == 103821
    assert rule_a['food_expenditures']['households'] == 4520
    assert rule_a['food_quantities_units']['rows'] == 122287
    assert rule_a['food_quantities_units']['households'] == 4521

    wk_a = rule_a['food_expenditures']['periods']['week']
    wk_b = rule_b['food_expenditures']['periods']['week']
    assert wk_a['mean_ratio_correction_factor'] == pytest.approx(30.0 / 14.0, abs=1e-6)
    assert wk_b['mean_ratio_correction_factor'] == pytest.approx(2.07647, abs=1e-5)
    # Rule A understates the 110 urban-coded 8-visit households by exactly 14/30 (-53.33%)
    anom_a = wk_a['by_group']['Urban_8visit_anomaly']['scaled_mean']
    anom_b = wk_b['by_group']['Urban_8visit_anomaly']['scaled_mean']
    assert anom_a / anom_b == pytest.approx(14.0 / 30.0, rel=1e-5)

    # Current development behavior: PeriodUnavailableError for within_wave_variation='stratum'
    ref = held_audit['current_period_refusal']
    assert ref['error_type'] == PeriodUnavailableError.__name__
    assert ref['country'] == 'GhanaLSS'
    assert ref['table'] == 'food_expenditures'
    assert ref['period'] == 'week'
    assert '1991-92' in ref['unavailable']
    assert 'stratum' in ref['unavailable']['1991-92']
    assert ref['convertible'] == {}
