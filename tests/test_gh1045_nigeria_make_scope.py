"""Nigeria private Make graph and the authority of its physical date receipts."""

import os
from pathlib import Path
import shutil
import subprocess

import pandas as pd
import pytest

from lsms_library import country as C, datetime_parse as D, local_tools as L
from lsms_library.paths import countries_root


TABLE = 'interview_date'
PP, PH = '2015Q3', '2016Q1'
FOLDERS = ('2010-11', '2012-13', '2015-16', '2018-19')
FLAG = 'LSMS_NIGERIA_DATE_PRIVATE_MAKE'


def audit(visit, folder, bad=0):
    return {**dict.fromkeys((*D._PARTITION, *D._SUBSETS), 0),
            'country': 'Nigeria', 'table': TABLE, 'n': 1,
            'wave': visit, 'wave_folder': folder, 'site': 'parse_datetime',
            'column': 'int_t', 'kind': 'date', 'calendar': 'gregorian',
            'parsed': 1-bad, 'out_of_range': bad}


@pytest.mark.parametrize('selected,result', [
    (PP, 'pass'), (PH, 'typed-bad'), (PP, 'missing'), (PP, 'wrong-file')])
def test_prepared_date_receipts_are_physical(tmp_path, monkeypatch, selected, result):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.setattr(D, '_DATETIME_LEDGER', {})
    folder_map = {PP: '2015-16', PH: '2015-16', '2010Q3': '2010-11'}
    w1 = Path('Nigeria/2010-11/_/interview_date.parquet')
    w3 = Path('Nigeria/2015-16/_/interview_date.parquet')
    owners = {w1: (['2010Q3'], False), w3: ([PP, PH], False)}
    prepared = [tmp_path / relative for relative in owners]
    left = [audit('2010Q3', '2010-11')]
    right = [audit(PH, '2015-16', 1)]
    if result in {'pass', 'typed-bad'}:
        right.append(audit(PP, '2015-16'))
    if result == 'wrong-file':
        left.append(audit(PP, '2015-16'))
    for path, reports in zip(prepared, (left, right)):
        path.parent.mkdir(parents=True)
        L.to_parquet(pd.DataFrame({'fixture': [1]}), path, absolute_path=True,
                     datetime_audit=reports)
    with D._strict_date_consumer('Nigeria', TABLE, [selected], folder_map):
        if result in {'wrong-file', 'missing'}:
            with pytest.raises(D.DatetimeParseError, match='no usable date-parse report for 2015Q3'):
                C._nigeria_prepared_date_reports(tmp_path, prepared, owners, [selected])
        else:
            reports = C._nigeria_prepared_date_reports(tmp_path, prepared, owners, [selected])
            assert reports == left + right
            if result == 'typed-bad':
                with pytest.raises(D.DatetimeParseError, match='2016Q1.*out_of_range=1'):
                    D.replay_datetime_audit(reports, 'Nigeria', TABLE, waves=[selected])
            else:
                D.replay_datetime_audit(reports, 'Nigeria', TABLE, waves=[selected])
            assert [r['wave'] for r in D.datetime_reports('Nigeria', TABLE)] == [selected]


@pytest.mark.skipif(shutil.which('make') is None, reason='requires GNU Make')
def test_private_make_graph_keeps_ordinary_targets(tmp_path):
    code = tmp_path / 'checkout/Nigeria'
    cwd = code / '_'
    cwd.mkdir(parents=True)
    shutil.copyfile(countries_root()/'Nigeria/_/Makefile', cwd/'Makefile')
    (cwd/'interview_date.py').touch()
    data = tmp_path / 'data'
    managed = data / 'Nigeria'
    for folder in FOLDERS:
        source = code/folder/'_'
        output = managed/folder/'_'
        source.mkdir(parents=True)
        output.mkdir(parents=True)
        (source/'interview_date.py').touch()
        (output/'interview_date.parquet').touch()
    target = managed/'var/interview_date.parquet'
    env = dict(os.environ)
    env.pop('MAKEFLAGS', None)
    env.pop('MFLAGS', None)
    env[FLAG] = '1'  # Ambient environment is not graph authority.

    def commands(output, *, private=False):
        cmd = ['make', '-n', f'LSMS_DATA_ROOT={data.as_posix()}',
               f'VAR_DIR={(managed/"var").as_posix()}']
        if private:
            cmd.append(f'{FLAG}=1')
        result = subprocess.run([*cmd, str(output)], cwd=cwd, env=env,
                                capture_output=True, text=True, check=True)
        return result.stdout.splitlines()

    normal = commands(target)
    assert normal[-1] == 'python interview_date.py'
    assert sorted(normal[:-1]) == sorted(
        f'(cd ../{folder}/_; python interview_date.py)' for folder in FOLDERS)
    relative = ['(cd ../2015-16/_; python interview_date.py)']
    assert commands('../2015-16/_/interview_date.parquet') == relative
    assert commands(target, private=True) == ['python interview_date.py']
    assert commands('../2015-16/_/interview_date.parquet', private=True) == relative
