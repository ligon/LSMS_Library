"""GH #2449 -- Exclude acquisition-only ``Farm-level`` rows from partial-plot notes
and ``nitrogen_input_match``.

Acquisition-only household/farm summary rows (Malawi Modules H/F/E, Ethiopia §5
seed purchases, Mali EAC-I 2014-15 s2d and 2017-18 s7b) carry an explicit
``Carrier_role`` and ``Quantity = NA``.  ``seed_kg`` and ``nitrogen_kg`` exclude
them from ``seed_partial_plots``, ``nitrogen_partial_plots``, and
``nitrogen_input_match`` (reporting their count separately on
``lines_acquisition_only`` and ``acquisition_only_rows``) without changing any
served kilogram total.

Household-grain application modules (EHCVM ``s16b`` in Côte d'Ivoire 2018-19 and
Mali 2018-19 / 2021-22) carry no such role and remain counted in the partial-plot
notes when ``Quantity`` is missing.
"""
from __future__ import annotations

import importlib.util
import json
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T
from lsms_library.paths import countries_root

NAN = np.nan
SEED = 'seed_partial_plots'
NITRO = 'nitrogen_partial_plots'
MATCH = 'nitrogen_input_match'


def _frame(rows, *, role=None, applied=None, purchased=None, plot='plot_id'):
    names = ['t', 'i', plot, 'input', 'crop', 'u', 'Quantity']
    df = pd.DataFrame(rows, columns=names)
    if role is not None:
        df['Carrier_role'] = pd.array(role, dtype='string')
    if applied is not None:
        df['Applied'] = pd.array(applied, dtype='boolean')
    if purchased is not None:
        df['Purchased'] = pd.array(purchased, dtype='boolean')
    return df.set_index(names[:5])


def _run(fn, frame):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', T.NutrientCoverageWarning)
        return fn(frame)


def _partition(rec):
    return (rec['lines_used'] + sum(rec['lines_nil'].values())
            + sum(rec['lines_omitted'].values()) + rec['lines_unkeyed'])


# --------------------------------------------------------------------------- offline unit tests


@pytest.mark.parametrize('role', sorted(T._ACQUISITION_ONLY_CARRIER_ROLES))
def test_seed_excludes_acquisition_role_but_keeps_unmarked_farm_level(role):
    """One acquisition-only Farm-level row with Carrier_role is excluded and
    counted separately; an unmarked s16b Farm-level row with missing Quantity
    stays in seed_partial_plots."""
    base_rows = [
        ('2018-19', 'h1', 'p1', 'Seed', 'Maize', 'Kg', 10.0),          # used
        ('2018-19', 'h2', 'Farm-level', 'Seed', 'Maize', 'Kg', NAN),   # unmarked s16b -> none
    ]
    acq_row = [('2018-19', 'h3', 'Farm-level', 'Seed', 'Maize', 'Kg', NAN)]

    plain = _frame(base_rows, purchased=[True, True])
    with_acq = _frame(base_rows + acq_row, role=[pd.NA, pd.NA, role],
                      purchased=[True, True, True])

    a, b = T.seed_kg(plain), T.seed_kg(with_acq)
    pd.testing.assert_frame_equal(a, b, check_exact=True)
    ra, rb = a.attrs[SEED], b.attrs[SEED]
    assert (ra['plots_none'], ra['households_none']) == (1, 1)
    assert (rb['plots_none'], rb['households_none']) == (1, 1)
    assert rb['none']['missing_quantity'] == [['2018-19', 'h2', 'Farm-level']]
    assert ra['lines_acquisition_only'] == 0
    assert rb['lines_acquisition_only'] == 1
    assert _partition(rb) == rb['lines'] == 2
    json.dumps(b.attrs)


@pytest.mark.parametrize('role', sorted(T._ACQUISITION_ONLY_CARRIER_ROLES))
def test_nitrogen_excludes_acquisition_role_from_both_notes_and_reports_separately(role):
    base_rows = [
        ('2018-19', 'h1', 'p1', 'Urea', '(not crop-specific)', 'Kg', 100.0),       # used: 46 kg N
        ('2018-19', 'h2', 'Farm-level', 'Urea', '(not crop-specific)', 'Kg', NAN), # unmarked s16b -> none
    ]
    acq_rows = [
        ('2018-19', 'h3', 'Farm-level', 'Urea', '(not crop-specific)', 'Unknown', NAN),
        ('2018-19', 'h3', 'Farm-level', 'Manure', '(not crop-specific)', 'Unknown', NAN),
        ('2018-19', 'h3', 'Farm-level', 'Herbicide', '(not crop-specific)', 'Unknown', NAN),
    ]
    plain = _frame(base_rows, purchased=[True, True])
    with_acq = _frame(base_rows + acq_rows, role=[pd.NA, pd.NA, role, role, role],
                      purchased=[True, True, True, True, True])

    a, b = _run(T.nitrogen_kg, plain), _run(T.nitrogen_kg, with_acq)
    pd.testing.assert_frame_equal(a, b, check_exact=True)

    # nitrogen_input_match: matched/unmatched unchanged; all 3 acquisition rows counted separately
    ma, mb = a.attrs[MATCH], b.attrs[MATCH]
    assert (ma['matched_rows'], ma['unmatched_rows'], ma['acquisition_only_rows']) == (2, 0, 0)
    assert (mb['matched_rows'], mb['unmatched_rows'], mb['acquisition_only_rows']) == (2, 0, 3)
    assert mb['matched_rows'] + mb['unmatched_rows'] + mb['use_answer_rows'] + mb['acquisition_only_rows'] == len(with_acq)

    # nitrogen_partial_plots: only unmarked h2 stays; Urea + Manure (2 in-scope) reported separately
    pa, pb = a.attrs[NITRO], b.attrs[NITRO]
    assert (pa['plots_none'], pa['households_none']) == (1, 1)
    assert (pb['plots_none'], pb['households_none']) == (1, 1)
    assert pb['none']['missing_quantity'] == [['2018-19', 'h2', 'Farm-level']]
    assert pb['none']['refused_organic'] == []
    assert pa['lines_acquisition_only'] == 0
    assert pb['lines_acquisition_only'] == 2   # Urea + Manure; Herbicide is not nitrogen-in-scope
    assert _partition(pb) == pb['lines'] == 2
    assert set(b.attrs) == {MATCH, NITRO}
    json.dumps(b.attrs)


@pytest.mark.parametrize('role', sorted(T._ACQUISITION_ONLY_CARRIER_ROLES - {'reported_H_component'}))
def test_defensive_guard_keeps_non_h_acquisition_row_carrying_quantity(role):
    """If a non-H acquisition-role row ever carried a real Quantity, neither
    seed_kg nor nitrogen_kg drops it from served totals."""
    seed_df = _frame([('2018-19', 'h1', 'Farm-level', 'Seed', 'Maize', 'Kg', 5.0)], role=[role])
    s = T.seed_kg(seed_df)
    assert s['Seed_kg'].tolist() == [5.0]
    assert s.attrs[SEED]['lines_used'] == 1
    assert s.attrs[SEED]['lines_acquisition_only'] == 0

    nitro_df = _frame([('2018-19', 'h1', 'Farm-level', 'Urea', '(not crop-specific)', 'Kg', 10.0)],
                      role=[role])
    n = _run(T.nitrogen_kg, nitro_df)
    assert n['Nitrogen_kg'].tolist() == [pytest.approx(4.6)]
    assert n.attrs[MATCH]['acquisition_only_rows'] == 0
    assert n.attrs[NITRO]['lines_used'] == 1
    assert n.attrs[NITRO]['lines_acquisition_only'] == 0


def test_ethiopia_builder_stamps_reported_s5_purchase_on_farm_level_only(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        '_eth2449', countries_root() / 'Ethiopia' / '_' / 'ethiopia.py')
    eth = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(eth)
    monkeypatch.setattr(eth, '_eth_crop_label_map_for_wave', lambda t: {1: 'Maize'})

    planting = pd.DataFrame({
        'hh': ['H', 'H'], 'holder_id': [7, 7], 'parcel_id': [1, 1],
        'field_id': [1, 2], 'crop': [1, 1], 'qty': [4.0, np.nan],
    })
    seeds = pd.DataFrame({
        'hh': ['H'], 'holder_id': [7], 'crop': [1], 'bought': [1], 'kg': [5.0], 'paid': [60.0],
    })
    out = eth.plot_inputs_for_wave('2013-14', None, planting, seeds, dict(
        hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
        seed_src='planting', seed_crop_code='crop', seed_qty='qty',
        p_holder_id='holder_id', p_crop_code='crop', p_purch_flag='bought',
        p_purch_qty='kg', p_purch_value='paid'))

    farm = out.index.get_level_values('plot_id') == 'Farm-level'
    assert int(farm.sum()) == 1
    assert out['Carrier_role'].dtype == pd.StringDtype()
    assert out.loc[farm, 'Carrier_role'].tolist() == ['reported_s5_purchase']
    assert out.loc[~farm, 'Carrier_role'].isna().all()

    s = T.seed_kg(out)
    rec = s.attrs[SEED]
    assert s['Seed_kg'].tolist() == [4.0]
    assert rec['plots_none'] == 0 and rec['lines_acquisition_only'] == 1


def test_mali_eaci_stamps_acquisition_role_without_admitting_empty_rows(monkeypatch):
    root = countries_root() / 'Mali' / '_'
    spec = importlib.util.spec_from_file_location('_mali2449', root / 'mali.py')
    mali = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mali)
    monkeypatch.chdir(root)

    # Empty No row with Carrier_role must STILL be dropped (Carrier_role is not content).
    farm = pd.DataFrame([
        dict(i='h1', input='urea', Purchased=False, Quantity_purchased=pd.NA,
             Value_purchased=pd.NA, Quantity=pd.NA, crop=pd.NA, u=pd.NA,
             Improved=pd.NA, Carrier_role=mali.S2D_ACQUISITION_ROLE, _recorded_answer=False),
        dict(i='h2', input='urea', Purchased=True, Quantity_purchased=50.0,
             Value_purchased=15000.0, Quantity=pd.NA, crop=pd.NA, u=pd.NA,
             Improved=pd.NA, Carrier_role=mali.S2D_ACQUISITION_ROLE, _recorded_answer=False),
    ])
    # Gift-only row added via outer join inside eaci_farm_gifts must also receive Carrier_role.
    roster = pd.DataFrame([
        dict(i='h3', input='dap', s2dq05='Oui', s2dq07a=10.0, s2dq07b='Kilogramme', s2dq07c=2000.0),
    ])
    farm_with_gifts = mali.eaci_farm_gifts(farm, roster, '2014-15')
    plot_row = pd.DataFrame([
        dict(t='2014-15', i='h2', plot_id='1_1', input='urea', crop=pd.NA, u='Kilogramme',
             Quantity=25.0, Purchased=pd.NA, Quantity_purchased=pd.NA,
             Value_purchased=pd.NA, Improved=pd.NA, _recorded_answer=False),
    ])
    out = mali.plot_inputs_finalize(pd.concat([plot_row, farm_with_gifts], ignore_index=True))
    assert len(out) == 3  # h1 dropped, h2 plot + h2 farm + h3 gift farm kept
    fl = out.index.get_level_values('plot_id') == 'Farm-level'
    assert out['Carrier_role'].dtype == pd.StringDtype()
    assert out.loc[fl, 'Carrier_role'].eq('reported_s2d_acquisition').all()
    assert out.loc[~fl, 'Carrier_role'].isna().all()

    n = _run(T.nitrogen_kg, out)
    assert n['Nitrogen_kg'].tolist() == [pytest.approx(25.0 * 0.46)]
    assert n.attrs[NITRO]['plots_none'] == 0
    assert n.attrs[NITRO]['lines_acquisition_only'] == 2
    assert n.attrs[MATCH]['acquisition_only_rows'] == 2


# --------------------------------------------------------------------------- real-data integration tests


@pytest.mark.requires_s3
def test_malawi_excludes_f_e_h_from_partial_plots_and_nitrogen_match():
    import lsms_library as ll
    pi = ll.Country('Malawi').plot_inputs()
    s = _run(T.seed_kg, pi)
    n = _run(T.nitrogen_kg, pi)

    sp = s.attrs[SEED]
    np_ = n.attrs[NITRO]
    nm = n.attrs[MATCH]

    # Full Malawi (including 2004-05 IHS2 and #2457 written units)
    assert (sp['plots_none'], sp['households_none']) == (1984, 1547)
    assert sp['lines_acquisition_only'] == 68496
    assert _partition(sp) == sp['lines']

    assert (np_['plots_none'], np_['households_none']) == (6201, 5242)
    assert np_['lines_acquisition_only'] == 57011
    assert _partition(np_) == np_['lines']

    assert nm['matched_rows'] == 84443
    assert nm['acquisition_only_rows'] == 127990
    assert nm['matched_rows'] + nm['unmatched_rows'] + nm['use_answer_rows'] + nm['acquisition_only_rows'] == len(pi)

    # 2010-11..2024-25 (the five Module E/F/H waves from the Dec 25 census)
    pi_mod = pi[pi.index.get_level_values('t') != '2004-05']
    n_mod = _run(T.nitrogen_kg, pi_mod)
    assert (n_mod.attrs[NITRO]['plots_none'], n_mod.attrs[NITRO]['households_none']) == (6190, 5234)
    assert n_mod.attrs[MATCH]['matched_rows'] == 70243

    # Removing acquisition-only rows explicitly gives identical served kilogram frames.
    no_acq = pi[pi['Carrier_role'].isna()]
    pd.testing.assert_frame_equal(s, _run(T.seed_kg, no_acq), check_exact=True)
    pd.testing.assert_frame_equal(n, _run(T.nitrogen_kg, no_acq), check_exact=True)


@pytest.mark.requires_s3
def test_ethiopia_excludes_s5_farm_level_seed_purchases():
    import lsms_library as ll
    pi = ll.Country('Ethiopia').plot_inputs()
    farm = pi.index.get_level_values('plot_id') == 'Farm-level'
    assert int(farm.sum()) == 3834
    assert pi.loc[farm, 'Carrier_role'].eq('reported_s5_purchase').all()
    assert pi.loc[~farm, 'Carrier_role'].isna().all()

    s = _run(T.seed_kg, pi)
    n = _run(T.nitrogen_kg, pi)
    sp, np_, nm = s.attrs[SEED], n.attrs[NITRO], n.attrs[MATCH]

    assert (sp['plots_none'], sp['households_none']) == (24997, 6346)
    assert sp['lines_acquisition_only'] == 3834
    assert _partition(sp) == sp['lines']

    # Nitrogen partial plots keep Other Inorganic Fertilizer plot rows; 0 acquisition-only nitrogen lines
    assert np_['plots_none'] == 24427
    assert np_['lines_omitted']['no_share'] == 1382
    assert np_['lines_acquisition_only'] == 0
    assert nm['acquisition_only_rows'] == 3834
    assert nm['matched_rows'] + nm['unmatched_rows'] + nm['use_answer_rows'] + nm['acquisition_only_rows'] == len(pi)

    no_acq = pi[pi['Carrier_role'].isna()]
    pd.testing.assert_frame_equal(s, _run(T.seed_kg, no_acq), check_exact=True)
    pd.testing.assert_frame_equal(n, _run(T.nitrogen_kg, no_acq), check_exact=True)


@pytest.mark.requires_s3
def test_mali_excludes_eaci_acquisitions_but_keeps_ehcvm_s16b_farm_level():
    import lsms_library as ll
    pi = ll.Country('Mali').plot_inputs()

    for wave, expected_role in (('2014-15', 'reported_s2d_acquisition'),
                                ('2017-18', 'reported_s7b_acquisition')):
        w_farm = pi.xs((wave, 'Farm-level'), level=('t', 'plot_id'))
        assert w_farm['Carrier_role'].eq(expected_role).all()
    for wave in ('2018-19', '2021-22'):
        w_farm = pi.xs((wave, 'Farm-level'), level=('t', 'plot_id'))
        assert w_farm['Carrier_role'].isna().all()
    plots = pi.index.get_level_values('plot_id') != 'Farm-level'
    assert pi.loc[plots, 'Carrier_role'].isna().all()

    s = _run(T.seed_kg, pi)
    n = _run(T.nitrogen_kg, pi)
    sp, np_, nm = s.attrs[SEED], n.attrs[NITRO], n.attrs[MATCH]

    # Seed: EAC-I s2d/s7b have no seed rows; EHCVM s16b seed partial plots stay intact
    assert sp['lines_acquisition_only'] == 0
    assert sp['by_wave']['2018-19']['plots_none'] == 9
    assert sp['by_wave']['2021-22']['plots_none'] == 3

    # Nitrogen: EAC-I s2d/s7b excluded; EHCVM s16b 2018-19 & 2021-22 stay intact
    assert (np_['plots_none'], np_['households_none']) == (22530, 9441)
    assert np_['lines_acquisition_only'] == 11064
    assert np_['by_wave']['2014-15']['plots_none'] == 3307
    assert np_['by_wave']['2017-18']['plots_none'] == 11704
    assert np_['by_wave']['2018-19']['plots_none'] == 4234
    assert np_['by_wave']['2021-22']['plots_none'] == 3285
    assert _partition(np_) == np_['lines']

    assert nm['matched_rows'] == 51950
    assert nm['acquisition_only_rows'] == 14815
    assert nm['matched_rows'] + nm['unmatched_rows'] + nm['use_answer_rows'] + nm['acquisition_only_rows'] == len(pi)

    no_acq = pi[pi['Carrier_role'].isna()]
    pd.testing.assert_frame_equal(s, _run(T.seed_kg, no_acq), check_exact=True)
    pd.testing.assert_frame_equal(n, _run(T.nitrogen_kg, no_acq), check_exact=True)


@pytest.mark.requires_s3
def test_cotedivoire_2018_19_s16b_missing_quantities_stay_counted():
    import lsms_library as ll
    pi = ll.Country('CotedIvoire')['2018-19'].plot_inputs()
    assert 'Carrier_role' not in pi.columns

    s = _run(T.seed_kg, pi)
    n = _run(T.nitrogen_kg, pi)
    sp, np_, nm = s.attrs[SEED], n.attrs[NITRO], n.attrs[MATCH]

    assert sp['lines_acquisition_only'] == 0
    assert (sp['plots_partial'], sp['plots_none'], sp['households_none']) == (87, 1041, 1041)
    assert sp['lines_omitted']['missing_quantity'] == 1804

    assert np_['lines_acquisition_only'] == 0
    assert (np_['plots_partial'], np_['plots_none'], np_['households_none']) == (392, 1184, 1184)
    assert np_['lines_omitted']['missing_quantity'] == 1737
    assert nm['acquisition_only_rows'] == 0

    # Even when shaped with plot_id='Farm-level' (as in Feature('plot_inputs')),
    # every household with (Quantity NA, Purchased True) remains counted.
    flat = pi.reset_index().assign(plot_id='Farm-level')
    pi_fl = flat.set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])
    s_fl, n_fl = _run(T.seed_kg, pi_fl), _run(T.nitrogen_kg, pi_fl)
    assert s_fl.attrs[SEED]['households_none'] == 1041
    assert n_fl.attrs[NITRO]['households_none'] == 1184
    assert s_fl.attrs[SEED]['lines_acquisition_only'] == 0
    assert n_fl.attrs[NITRO]['lines_acquisition_only'] == 0
