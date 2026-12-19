"""GH #1957. Exercise the actual UPD Make boundary and both country rules."""
import subprocess
import warnings

import pandas as pd
import pytest

from lsms_library import Country, country, local_tools
from lsms_library.country import datetime_reports
from lsms_library.paths import countries_root
from lsms_library.shock_events import ShockDateWarning
from tests.test_gh1275_malawi_shocks import IHS_U, IHPS_U, modules  # noqa: F401
from tests.test_gh1834_tanzania_coping_slots import stock_shocks  # noqa: F401
from tests.test_gh1834_unranked_shocks import (  # noqa: F401
    _labels, _mw_module, _public, _tz_section_r, malawi_wave, run_tz, tz_yaml_wave,
)


@pytest.mark.parametrize('column, filler', [
    ('ab07a', 'Dont know'), ('ab07b', 'No other response given'),
])
def test_ihs2_coping_nonanswer_counts_before_slot_cleanup(malawi_wave, column, filler):
    raw = _mw_module('2004-05')
    raw.loc[raw.ab02.eq('Earthquakes'), column] = filler
    built = malawi_wave('2004-05', raw)
    row = _public('Malawi', built).loc[('2004-05', 'a', 'Earthquakes')]
    assert row.Experienced == False  # noqa: E712
    assert row.filter(like='HowCoped').isna().all()


def test_ihs6_uses_the_joint_form_and_counts_only_owned_records(modules):
    wave, sources, _ = modules
    # U01 p. 85 says five years, despite the three-year export labels.
    # The last entry on the Panel is a refresh copy of the first IHS6 row.
    sources[IHS_U]['hh_u01_2b'] = [2019, None, 2020]
    sources[IHPS_U]['hh_u01_2b'] = [2018, None, None, 1905]
    with pytest.warns(ShockDateWarning, match='1 recorded year.*2019.*kept') as seen:
        out = wave.grab_data('shocks')
    assert len([w for w in seen if w.category is ShockDateWarning]) == 1
    assert sorted(out.Year.dropna()) == [2018, 2019, 2020]


def test_modern_tanzania_raw_effect_is_evidence_on_both_routes(run_tz, tz_yaml_wave):
    wave = '2020-21'
    raw = _tz_section_r(wave, *_labels(wave))
    raw['hh_r03'] = raw.hh_r03.astype(object)
    raw.loc[raw.shockid.eq('Fire'), 'hh_r03'] = 'UNMAPPED'
    yaml = tz_yaml_wave(wave, raw)
    script = run_tz(wave, raw)
    for frame in (script, yaml):
        assert not any(c.startswith('_followup_') for c in frame)
        row = frame.loc[(wave, 'h1', 'Fire')]
        assert row.Experienced == False  # noqa: E712
    # Only the script uses Series.map, losing the unmapped label. The
    # original Q3 answer must still have been seen when deciding membership.
    effect = script.loc[(wave, 'h1', 'Fire'), ['AffectedIncome', 'AffectedAssets']]
    assert effect.isna().all()


def test_upd_must_agree_before_even_impossible_dates_are_blanked(run_tz):
    raw = _tz_section_r('2008-15', *_labels('2008-15'))
    raw['round'] = 2
    raw.loc[raw.hr_00.eq('Floods'), 'hr_05_1'] = [2090, 2091]
    with pytest.raises(ValueError, match='UPHI lines disagree'):
        run_tz('2008-15', raw)


def _write_upd(stock_shocks, month='MAY'):
    """Three reported events per descendant line, one per logical round."""
    rows = pd.DataFrame({
        'round': [1, 2, 4], 'r_hhid': ['first', 'second', 'fourth'],
        'hr_00': 'Drought', 'hr_01': 'YES', 'hr_02': 'MOST SEVERE',
        'hr_03': 'INCOME LOSS', 'hr_04': float('nan'),
        'hr_05_1': [1905, 2090, float('nan')], 'hr_05_2': ['APRIL', month, ''],
        'hr_06_1': 'SOLD ASSETS', 'hr_06_2': 'RELIED ON OWN-SAVINGS',
        'hr_06_3': float('nan'),
    })
    lines = pd.concat([rows.assign(UPHI=1), rows.assign(UPHI=2)], ignore_index=True)
    root = stock_shocks.parent / 'countries'
    assert root == countries_root()
    source = root / 'Tanzania' / '2008-15' / 'Data' / 'upd4_hh_r.dta'
    lines.to_stata(source, write_index=False, version=118)


def test_upd_reports_are_scoped_after_make_on_cold_and_warm_reads(stock_shocks, capfd):
    _write_upd(stock_shocks)
    wave = '2010-11'
    selected = ['2008-09', wave, '2014-15']
    for waves in (selected, [wave], ['2014-15']):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always', ShockDateWarning)
            out = Country('Tanzania', preload_panel_ids=False).shocks(waves=waves)
        messages = [str(w.message) for w in caught if w.category is ShockDateWarning]
        assert len(out) == len(waves)
        assert len(messages) == len(set(waves) - {'2014-15'})
        assert 'ShockDateWarning' not in capfd.readouterr().err
        reports = datetime_reports('Tanzania', 'shocks')
        assert {r['wave'] for r in reports} == set(waves)
        assert len(reports) == 2 * len(waves)
        assert all(r['n'] == 1 for r in reports)
        if wave in waves:
            assert any(wave in m and '1 recorded year(s) cannot be one' in m for m in messages)
            row = out.xs(wave, level='t').iloc[0]
            assert pd.isna(row.Year) and row.Month == 5
        if '2008-09' in waves:
            assert any('2008-09' in m and '1 recorded year(s) precede' in m for m in messages)
            assert out.xs('2008-09', level='t').Year.item() == 1905
    for path in ('2008-15/_', 'var'):
        stamp = local_tools.read_parquet_datetime_audit(
            stock_shocks / 'Tanzania' / path / 'shocks.parquet')
        assert len(stamp) == 6
        assert sum(r['out_of_range'] for r in stamp) == 1
        assert sum(r['outside_window'] for r in stamp) == 1


def test_upd_expanding_coverage_does_not_warn_for_a_previous_round(stock_shocks, capfd):
    _write_upd(stock_shocks)
    c = Country('Tanzania', preload_panel_ids=False)
    with pytest.warns(ShockDateWarning, match='2010-11') as seen:
        c.shocks(waves=['2010-11'])
    assert len([w for w in seen if w.category is ShockDateWarning]) == 1
    with warnings.catch_warnings():
        warnings.simplefilter('error', ShockDateWarning)
        out = c.shocks(waves=['2014-15'])
    assert len(out) == 1 and out.index.get_level_values('t').item() == '2014-15'
    assert 'ShockDateWarning' not in capfd.readouterr().err
    # The wider country cache still carries the earlier round's evidence.
    with pytest.warns(ShockDateWarning, match='2010-11') as seen:
        c.shocks(waves=['2010-11'])
    assert len([w for w in seen if w.category is ShockDateWarning]) == 1


def test_upd_unknown_month_is_loud_through_make(stock_shocks, capfd):
    _write_upd(stock_shocks, month='SMARCH')
    # The singleton public request may first enter the #1829 direct script
    # proof. Exercise the Make recipe as well as the public call.
    cwd = countries_root() / 'Tanzania' / '_'
    with pytest.raises(subprocess.CalledProcessError) as make:
        subprocess.run(['make', '-s', '../2008-15/_/shocks.parquet'], cwd=cwd,
                       env=country._script_subprocess_env(countries_root()),
                       check=True, capture_output=True, text=True)
    assert 'ValueError: Tanzania shocks: unrecognised month' in make.value.stderr
    assert 'SMARCH' in make.value.stderr
    with pytest.raises(subprocess.CalledProcessError) as caught:
        Country('Tanzania', preload_panel_ids=False).shocks(waves=['2010-11'])
    stderr = capfd.readouterr().err + str(caught.value.stderr or '')
    assert 'ValueError: Tanzania shocks: unrecognised month' in stderr
    assert 'SMARCH' in stderr
    assert not (stock_shocks / 'Tanzania' / 'var' / 'shocks.parquet').exists()
