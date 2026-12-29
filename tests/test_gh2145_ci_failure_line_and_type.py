"""GH #2145: the credentialed-CI wrapper publishes, for a failing checked-in
test, the line in that file where it failed and the exception's class name.

Both are validated against the checked-in source before they are printed: the
line must fall within the committed blob, the class must be a builtin
exception, pytest's ``Failed``, a standard-library exception, or a class the
revision's Python sources define.  The trace and message stay private.  No
credentialed replay is involved; the JUnit here is invented or comes from a
throwaway pytest child.
"""
from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts/private_ci_check.py'
SECRET = 'FAKE_PRIVATE_ROW_2145'
spec = importlib.util.spec_from_file_location('private_ci_details_2145', SCRIPT)
wrapper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wrapper)
pytestmark = pytest.mark.skipif(shutil.which('git') is None, reason='Git not installed')


def _git(root, *args):
    return subprocess.run(['git', '-c', 'core.fsmonitor=false', '-C', str(root), *args],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          check=True).stdout.decode().strip()


def _commit(root):
    _git(root, 'add', '.')
    _git(root, '-c', 'user.name=Invented', '-c', 'user.email=invented@example.invalid',
         '-c', 'commit.gpgsign=false', 'commit', '-qm', 'public source')
    return _git(root, 'rev-parse', 'HEAD')


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / 'public-repository'
    (root / 'tests').mkdir(parents=True)
    (root / 'pkg').mkdir()
    _git(root, 'init', '-q')
    (root / 'tests/test_visible.py').write_text(
        'def test_top():\n    pass\n\nclass TestPublic:\n'
        '    def test_method(self):\n        pass\n')
    (root / 'pkg/errors.py').write_text('class InventedError(Exception):\n    pass\n')
    return root, _commit(root)


def _report(tmp_path, root, revision, body, message=SECRET, tag='failure',
            classname='tests.test_visible', name='test_top'):
    path = tmp_path / 'private.xml'
    path.write_text(f'<testsuite><testcase classname="{classname}" name="{name}[{SECRET}]">'
                    f'<{tag} message="{message}">{body}</{tag}></testcase></testsuite>')
    report = wrapper._junit_failure_report(path, root, revision)
    assert SECRET not in repr(report)
    return report


def _short(line, exception, where='tests/test_visible.py'):
    return (f'{where}:{line}: in test_top\n    assert False, {SECRET}\n'
            f'E   {exception}: {SECRET}\nE   {SECRET}: 7')


@pytest.mark.parametrize('body,line,exception', [
    # --tb=short, as the data suite runs: the last E block names the class.
    (_short(2, 'AssertionError'), 2, 'AssertionError'),
    # Long style: the test frame, then a library frame that raised.
    (f'tests/test_visible.py:5: \n    helper()\n\npkg/x.py:9: KeyError', 5, 'KeyError'),
    # An absolute path to the same checked-in file.
    (_short(1, 'ValueError', '/home/runner/work/r/r/tests/test_visible.py'), 1, 'ValueError'),
    # Standard library, pytest, and a class the revision defines.
    (_short(2, 'subprocess.TimeoutExpired'), 2, 'TimeoutExpired'),
    (_short(2, 'Failed'), 2, 'Failed'),
    (_short(2, 'pkg.errors.InventedError'), 2, 'InventedError'),
    # An importable exception outside the standard library is never imported
    # to check it; the revision defines no class of that name, so it is withheld.
    (_short(2, '_pytest.outcomes.Exit'), 2, None),
    # A line outside the blob, and a name nothing defines.
    (_short(99, 'AssertionError'), None, 'AssertionError'),
    (_short(2, SECRET + 'Error'), 2, None),
])
def test_line_and_exception_are_published_only_when_validated(repo, tmp_path, body, line,
                                                              exception):
    root, revision = repo
    locations, unmapped, details = _report(tmp_path, root, revision, body)
    assert locations == {('failures', 'tests/test_visible.py', 'test_top'): 1}
    assert details == {('failures', 'tests/test_visible.py', 'test_top', line, exception): 1}


def test_a_message_only_failure_reads_the_message_head(repo, tmp_path):
    root, revision = repo
    _, _, details = _report(tmp_path, root, revision, '', message=f'ZeroDivisionError: {SECRET}')
    assert details == {('failures', 'tests/test_visible.py', 'test_top', None,
                        'ZeroDivisionError'): 1}
    _, _, details = _report(tmp_path, root, revision, '', message=f'{SECRET}: 3')
    assert details == {('failures', 'tests/test_visible.py', 'test_top', None, None): 1}


def test_an_error_in_a_method_names_its_line(repo, tmp_path):
    root, revision = repo
    body = (f'tests/test_visible.py:6: in test_method\n    pass\n'
            f'E   RuntimeError: {SECRET}')
    _, _, details = _report(tmp_path, root, revision, body, tag='error',
                            classname='tests.test_visible.TestPublic', name='test_method')
    assert details == {('errors', 'tests/test_visible.py', 'test_method', 6, 'RuntimeError'): 1}


def test_the_locations_contract_is_unchanged(repo, tmp_path):
    root, revision = repo
    path = tmp_path / 'x.xml'
    path.write_text('<testsuite><testcase classname="tests.test_visible" name="test_top">'
                    f'<failure>{_short(2, "AssertionError")}</failure></testcase></testsuite>')
    assert wrapper._junit_failure_locations(path, root, revision) == (
        {('failures', 'tests/test_visible.py', 'test_top'): 1}, {'failures': 0, 'errors': 0})


def test_real_pytest_child_through_the_wrapper(repo, tmp_path):
    root, _ = repo
    script = root / 'scripts' / SCRIPT.name
    script.parent.mkdir()
    shutil.copyfile(SCRIPT, script)
    (root / 'pytest.ini').write_text('[pytest]\n')
    (root / 'tests/test_real.py').write_text(
        f'SECRET = {SECRET!r}\n\n'
        'def test_assert():\n'
        '    assert False, SECRET\n\n'
        'def test_value():\n'
        '    raise ValueError(SECRET)\n')
    _commit(root)
    private = tmp_path / 'private-temp'
    private.mkdir()
    env = dict(os.environ, TMPDIR=str(private), TMP=str(private), TEMP=str(private),
               PYTEST_DISABLE_PLUGIN_AUTOLOAD='1', GITHUB_ACTIONS='false')
    result = subprocess.run(
        [sys.executable, str(script), '--stage', 'data-tests', '--junit', 'results.xml',
         '--public-test-failures', '--', sys.executable, '-m', 'pytest', '-c', 'pytest.ini',
         '-p', 'no:cacheprovider', 'tests/test_real.py', '--tb=short', '--assert=plain',
         '--disable-warnings', '--junitxml={junit}'],
        cwd=root, env=env, capture_output=True, text=True, timeout=120)
    assert result.returncode == 1 and result.stderr == ''
    assert SECRET not in result.stdout
    lines = result.stdout.splitlines()
    assert 'junit failures tests/test_real.py::test_assert count=1' in lines
    assert ('junit failures tests/test_real.py::test_assert line=4 '
            'exception=AssertionError count=1') in lines
    assert ('junit failures tests/test_real.py::test_value line=7 '
            'exception=ValueError count=1') in lines
    assert lines[-1] == 'junit unmapped failures=0 errors=0'
    assert list(private.iterdir()) == []
