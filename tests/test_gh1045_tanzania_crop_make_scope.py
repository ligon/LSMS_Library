"""Private Tanzania crop Make admits only physical end-month receipts."""
import os
from pathlib import Path
import shutil
import subprocess

import pandas as pd
import pytest

from lsms_library import country as C, datetime_parse as D, local_tools as L
from lsms_library.paths import countries_root


TABLE = 'crop_production'
WAVES = ('2019-20', '2020-21')
OPERANDS = ('ag4a_24_2', 'ag6a_07_4', 'ag6b_07_4', 'ag4b_24_2')  # 4B: GH #2097
FLAG = 'LSMS_TANZANIA_CROP_MONTH_PRIVATE_MAKE'


def audit(wave, column, *, n=1, bad=0):
    return {**dict.fromkeys((*D._PARTITION, *D._SUBSETS), 0),
            'site': 'parse_datetime', 'country': 'Tanzania', 'table': TABLE,
            'wave': wave, 'wave_folder': wave, 'kind': 'month',
            'calendar': 'gregorian', 'column': column, 'n': n,
            'parsed': n - bad, 'out_of_range': bad}


@pytest.mark.parametrize('case', ['empty', 'bad', 'missing', 'foreign', 'duplicate', 'malformed'])
def test_prepared_month_reports_must_come_from_the_naming_wave(tmp_path, monkeypatch, case):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.setattr(D, '_DATETIME_LEDGER', {})
    a, b = WAVES
    owners = {Path('Tanzania') / w / '_' / (TABLE + '.parquet'): ([w], False)
              for w in WAVES}
    prepared = [tmp_path / path for path in owners]
    left = [audit(a, column, n=int(c != 1)) for c, column in enumerate(OPERANDS)]
    right = [audit(b, column, bad=int(c == 1)) for c, column in enumerate(OPERANDS)]
    if case in ('foreign', 'missing'):
        report = left.pop(1)
        if case == 'foreign':
            right.append(report)
    elif case == 'duplicate':
        left.append(dict(left[1]))
    elif case == 'malformed':
        left[1]['n'] = False
    for path, reports in zip(prepared, (left, right)):
        path.parent.mkdir(parents=True)
        L.to_parquet(pd.DataFrame({'fixture': [1]}), path, absolute_path=True,
                     datetime_audit=reports)
    selected = [b] if case == 'bad' else [a]
    with D._strict_date_consumer('Tanzania', TABLE, selected, {}):
        if case in ('foreign', 'missing', 'duplicate', 'malformed'):
            with pytest.raises(D.DatetimeParseError, match='2019-20/ag6a_07_4'):
                C._tanzania_prepared_crop_month_reports(tmp_path, prepared, owners)
        else:
            reports = C._tanzania_prepared_crop_month_reports(tmp_path, prepared, owners)
            assert reports == left + right
            if case == 'bad':
                with pytest.raises(D.DatetimeParseError, match='2020-21/ag6a_07_4.*out_of_range=1'):
                    D.replay_datetime_audit(reports, 'Tanzania', TABLE, waves=selected)
            else:
                D.replay_datetime_audit(reports, 'Tanzania', TABLE, waves=selected)
                assert {r['wave'] for r in D.datetime_reports('Tanzania', TABLE)} == {a}
                empty, = [r for r in D.datetime_reports('Tanzania', TABLE) if r['n'] == 0]
                assert empty['column'] == 'ag6a_07_4'


@pytest.mark.parametrize('wave', WAVES)
def test_short_rains_month_is_a_strict_receipt(tmp_path, monkeypatch, wave):
    """GH #2097 (ruling 2026-12-22): the modern short rains' month, ag4b_24_2,
    is a receipt column like 4A, 6A and 6B; a wave that files no report for
    it fails a strict read."""
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.setattr(D, '_DATETIME_LEDGER', {})
    owners = {Path('Tanzania') / w / '_' / (TABLE + '.parquet'): ([w], False)
              for w in WAVES}
    prepared = [tmp_path / path for path in owners]
    for path, w in zip(prepared, WAVES):
        path.parent.mkdir(parents=True)
        reports = [audit(w, column) for column in OPERANDS
                   if not (w == wave and column == 'ag4b_24_2')]
        L.to_parquet(pd.DataFrame({'fixture': [1]}), path, absolute_path=True,
                     datetime_audit=reports)
    with D._strict_date_consumer('Tanzania', TABLE, [wave], {}):
        with pytest.raises(D.DatetimeParseError, match=f'{wave}/ag4b_24_2'):
            C._tanzania_prepared_crop_month_reports(tmp_path, prepared, owners)


def test_empty_module_and_deferral_are_bounded(monkeypatch):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.setattr(D, '_DATETIME_LEDGER', {})
    a, b = WAVES
    column = OPERANDS[1]
    D._record_empty_tanzania_crop_month(pd.Series([], dtype='Int64'), a, column)
    # GH #2097: 2014-15 is a registered logical wave now; the physical
    # folder 2008-15 that holds it is not an owner.
    D._record_empty_tanzania_crop_month(pd.Series([], dtype='Int64'), '2008-15', column)
    D._record_empty_tanzania_crop_month(pd.Series([], dtype='Int64'), a, 'not_a_source_operand')
    report, = D.datetime_reports('Tanzania', TABLE)
    assert report == audit(a, column, n=0)
    env = {}
    with D._strict_date_consumer('Tanzania', TABLE, [a], {}):
        D._date_script_receipts(env, 'Tanzania', TABLE, b)
        assert env[D._DATE_SCRIPT_RECEIPTS] == f'Tanzania/{TABLE}/{b}'
        D._date_script_receipts(env, 'Tanzania', TABLE, None)
        assert D._DATE_SCRIPT_RECEIPTS not in env
    monkeypatch.setenv(D._DATE_SCRIPT_RECEIPTS, f'Tanzania/{TABLE}/{b}')
    assert D._date_report_is_deferred(audit(b, column, bad=1))
    assert not D._date_report_is_deferred(audit(a, column, bad=1))
    assert not D._date_report_is_deferred(audit(b, 'not_an_operand', bad=1))
    assert not D._date_report_is_deferred({**audit(b, column, bad=1), 'from_cache': True})
    assert D._DATE_SCRIPT_RECEIPTS not in C._script_subprocess_env()
    # The Country request maps the logical round to its folder, which names
    # no receipt column, so a strict read of 2014-15 demands no receipt.
    with D._strict_date_consumer('Tanzania', TABLE, ['2014-15'], {'2014-15': '2008-15'}):
        D._require_scoped_date_reports([], 'Tanzania', TABLE, {'2014-15'})
    # Receipt handoff is named by physical folder, and the round folder
    # 2008-15 names no receipt column: its child gets no handoff, so a
    # registered round's bad report is never deferred to a reader and fails
    # where it is filed (control: 2019-20 gets one).
    monkeypatch.delenv(D._DATE_SCRIPT_RECEIPTS)
    with D._strict_date_consumer('Tanzania', TABLE, [a, '2014-15'], {'2014-15': '2008-15'}):
        env = {}
        D._date_script_receipts(env, 'Tanzania', TABLE, '2008-15')
        assert D._DATE_SCRIPT_RECEIPTS not in env
        D._date_script_receipts(env, 'Tanzania', TABLE, a)
        assert env[D._DATE_SCRIPT_RECEIPTS] == f'Tanzania/{TABLE}/{a}'
        monkeypatch.setenv(D._DATE_SCRIPT_RECEIPTS, f'Tanzania/{TABLE}/2008-15')
        for c in ('ag4a_24_2', 'ag4b_24_2', 'ag6a_07_4', 'ag6b_07_4'):
            assert not D._date_report_is_deferred(audit('2014-15', c, bad=1))


@pytest.mark.skipif(shutil.which('make') is None, reason='requires GNU Make')
def test_only_private_country_target_consumes_prepared_month_inputs(tmp_path):
    tz = tmp_path / 'checkout/Tanzania'
    cwd = tz / '_'
    cwd.mkdir(parents=True)
    shutil.copyfile(countries_root()/'Tanzania/_/Makefile', cwd/'Makefile')
    (cwd/'crop_production.py').touch()
    assert C._tanzania_private_crop_make(tz)
    data = tmp_path / 'data'
    managed = data / 'Tanzania'
    for w in WAVES:
        script = tz/w/'_'
        output = managed/w/'_'
        script.mkdir(parents=True)
        output.mkdir(parents=True)
        (script/'crop_production.py').touch()
        (output/'crop_production.parquet').touch()
    target = managed/'var/crop_production.parquet'
    env = dict(os.environ)
    env.pop('MAKEFLAGS', None)
    env.pop('MFLAGS', None)
    env[FLAG] = '1'  # Environment-only flag does not select the private recipe.

    def commands(output, *, private=False):
        cmd = ['make', '-n', f'LSMS_DATA_ROOT={data}', f'VAR_DIR={managed/"var"}']
        if private:
            cmd.append(f'{FLAG}=1')
        proc = subprocess.run([*cmd, str(output)], cwd=cwd, env=env, text=True,
                              capture_output=True, check=True)
        return proc.stdout.splitlines()

    normal = commands(target)
    assert normal[-1] == 'python crop_production.py'
    assert sorted(normal[:-1]) == sorted(f'(cd ../{w}/_ && python crop_production.py)' for w in WAVES)
    assert commands(target, private=True) == ['python crop_production.py']
    relative = '../2019-20/_/crop_production.parquet'
    assert commands(relative) == commands(relative, private=True)
    (cwd/'GNUmakefile').symlink_to(cwd/'not-here')
    assert not C._tanzania_private_crop_make(tz)
