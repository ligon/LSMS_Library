"""Static public CI failure names, invented JUnit; never import survey code."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts/private_ci_check.py'
SECRET = 'FAKE_PRIVATE_PARAMETER_MESSAGE_932'
spec = importlib.util.spec_from_file_location('private_ci_locations_932', SCRIPT)
wrapper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wrapper)
pytestmark = pytest.mark.skipif(shutil.which('git') is None, reason='Git not installed')


def _git(root, *args, input=None):
    result = subprocess.run(['git', '-c', 'core.fsmonitor=false', '-C', str(root), *args],
        input=input, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True)
    return result.stdout.decode().strip()


def _commit(root):
    _git(root, 'add', 'tests')
    _git(root, '-c', 'user.name=Invented', '-c', 'user.email=invented@example.invalid',
         '-c', 'commit.gpgsign=false', 'commit', '-qm', 'public test source')
    return _git(root, 'rev-parse', 'HEAD')


@pytest.fixture
def public_repo(tmp_path):
    root = tmp_path / 'public-repository'
    (root / 'tests').mkdir(parents=True)
    _git(root, 'init', '-q')
    source = root / 'tests/test_visible.py'
    source.write_text('def test_top():\n    pass\n\nclass TestPublic:\n'
                      '    def test_method(self):\n        pass\n')
    return root, _commit(root), source


def _xml(tmp_path, cases):
    path = tmp_path / 'private.xml'
    path.write_text('<testsuite>' + cases + '</testsuite>')
    return path


def test_only_exact_declared_file_function_names_and_numeric_outcomes(public_repo, tmp_path):
    root, revision, _ = public_repo
    path = _xml(tmp_path, f'''
      <testcase classname="tests.test_visible" name="test_top[{SECRET}]"><failure message="{SECRET}">{SECRET}</failure></testcase>
      <testcase file="tests/test_visible.py" classname="tests.test_visible" name="test_top"><failure/></testcase>
      <testcase classname="tests.test_visible.TestPublic" name="test_method[{SECRET}]"><error>{SECRET}</error></testcase>
      <testcase classname="tests.test_visible" name="test_top"><skipped message="{SECRET}"/></testcase>
      <testcase name="test_visible"><error message="{SECRET}"/></testcase>
    ''')
    locations, unknown = wrapper._junit_failure_locations(path, root, revision)
    assert locations == {('failures', 'tests/test_visible.py', 'test_top'): 2,
                         ('errors', 'tests/test_visible.py', 'test_method'): 1}
    assert unknown == {'failures': 0, 'errors': 1}
    assert SECRET not in repr((locations, unknown))


@pytest.mark.parametrize('attributes', [
    'file="../tests/test_visible.py" name="test_top"',
    'file="/tests/test_visible.py" name="test_top"',
    'file="tests\\test_visible.py" name="test_top"',
    'file="tests/test_missing.py" name="test_top"',
    'file="tests/test_visible.py" classname="other.test_visible" name="test_top"',
    'classname="tests.test_visible.MissingClass" name="test_method"',
    'classname="tests.test_visible" name="test_missing"',
    'classname="tests.test_visible" name="test_top&#10;' + SECRET + '"',
    'classname="tests.test_visible.' + SECRET + '" name="test_method"',
])
def test_untrusted_or_mismatched_identities_are_count_only(public_repo, tmp_path, attributes):
    root, revision, _ = public_repo
    path = _xml(tmp_path, '<testcase ' + attributes + '><failure/></testcase>')
    assert wrapper._junit_failure_locations(path, root, revision) == (
        {}, {'failures': 1, 'errors': 0})


def test_committed_symlink_is_not_a_static_test_source(public_repo, tmp_path):
    root, revision, _ = public_repo
    # A valid Python blob in mode120000 would fool a content-only AST check.
    blob = _git(root, 'hash-object', '-w', '--stdin', input=b'def test_link():\n    pass\n')
    _git(root, 'update-index', '--add', '--cacheinfo', '120000,' + blob + ',tests/test_link.py')
    _git(root, '-c', 'user.name=Invented', '-c', 'user.email=invented@example.invalid',
         '-c', 'commit.gpgsign=false', 'commit', '-qm', 'invented symlink entry')
    revision = _git(root, 'rev-parse', 'HEAD')
    path = _xml(tmp_path, '<testcase classname="tests.test_link" name="test_link"><failure/></testcase>')
    assert wrapper._junit_failure_locations(path, root, revision) == ({}, {'failures': 1, 'errors': 0})


def test_fixed_revision_ignores_worktree_and_later_head_changes(public_repo, tmp_path):
    root, original, source = public_repo
    assert wrapper._source_head(root) == original
    source.write_text('def test_added_after_child_started():\n    pass\n')
    newer = _commit(root)
    assert newer != original
    path = _xml(tmp_path, '<testcase classname="tests.test_visible" name="test_added_after_child_started"><failure/></testcase>')
    assert wrapper._junit_failure_locations(path, root, original) == ({}, {'failures': 1, 'errors': 0})
    assert wrapper._junit_failure_locations(path, root, newer)[0] == {
        ('failures', 'tests/test_visible.py', 'test_added_after_child_started'): 1}


@pytest.mark.parametrize('limit', ['source', 'xml'])
def test_source_and_xml_limits_fail_closed(public_repo, tmp_path, monkeypatch, limit):
    root, revision, _ = public_repo
    path = _xml(tmp_path, '<testcase classname="tests.test_visible" name="test_top"><failure/></testcase>')
    if limit == 'source':
        monkeypatch.setattr(wrapper, '_MAX_SOURCE_BYTES', 1)
        assert wrapper._junit_failure_locations(path, root, revision) == ({}, {'failures': 1, 'errors': 0})
    else:
        monkeypatch.setattr(wrapper, '_MAX_XML_BYTES', 1)
        assert wrapper._junit_failure_locations(path, root, revision) is None


@pytest.mark.parametrize('xml', ['', '<broken', '<unexpected/>',
    '<!DOCTYPE testsuite [<!ENTITY x "' + SECRET + '">]><testsuite/>'])
def test_malformed_or_dtd_diagnostics_never_forward_xml(public_repo, tmp_path, xml, capsys):
    root, revision, _ = public_repo
    path = tmp_path / 'private.xml';path.write_text(xml)
    assert wrapper._junit_failure_locations(path, root, revision) is None
    output = capsys.readouterr()
    assert output.out == output.err == ''


def test_location_budget_keeps_numeric_unmapped_counts(public_repo, tmp_path, monkeypatch):
    root, revision, source = public_repo
    source.write_text('def test_one(): pass\ndef test_two(): pass\ndef test_three(): pass\n')
    revision = _commit(root)
    monkeypatch.setattr(wrapper, '_MAX_PUBLIC_LOCATIONS', 2)
    path = _xml(tmp_path, ''.join('<testcase classname="tests.test_visible" name="test_' + name + '"><failure/></testcase>'
                                 for name in ['one', 'two', 'three', 'one']))
    locations, unknown = wrapper._junit_failure_locations(path, root, revision)
    assert locations == {('failures', 'tests/test_visible.py', 'test_one'): 2,
                         ('failures', 'tests/test_visible.py', 'test_two'): 1}
    assert unknown == {'failures': 1, 'errors': 0}


def test_missing_git_identity_is_count_only(public_repo, tmp_path):
    root, _, _ = public_repo
    path = _xml(tmp_path, '<testcase classname="tests.test_visible" name="test_top"><failure/><error/></testcase>')
    assert wrapper._junit_failure_locations(path, root, None) == ({}, {'failures': 0, 'errors': 1})


def test_ast_warnings_are_private(public_repo, tmp_path, capsys):
    root, _, source = public_repo
    source.write_text('def test_warning():\n    return (1 is "' + SECRET + '")\n')
    revision = _commit(root)
    path = _xml(tmp_path, '<testcase classname="tests.test_visible" name="test_warning"><failure/></testcase>')
    assert wrapper._junit_failure_locations(path, root, revision)[0] == {
        ('failures', 'tests/test_visible.py', 'test_warning'): 1}
    output = capsys.readouterr()
    assert output.out == output.err == ''


@pytest.mark.parametrize('operation', [
    ('rev-parse',), ('ls-tree',), ('cat-file', '-s'), ('cat-file', 'blob'),
], ids=['revision', 'tree', 'blob-size', 'blob-data'])
def test_git_lookup_timeout_is_count_only(public_repo, tmp_path, monkeypatch, operation):
    root, _, _ = public_repo
    path = _xml(tmp_path, '<testcase classname="tests.test_visible" name="test_top"><failure/></testcase>')
    run = subprocess.run
    timed_out = []

    def run_with_timeout(argv, *args, **kwargs):
        command = argv[argv.index('-C') + 2:]
        if tuple(command[:len(operation)]) == operation:
            timed_out.append(operation)
            raise subprocess.TimeoutExpired(argv, kwargs['timeout'])
        return run(argv, *args, **kwargs)

    monkeypatch.setattr(wrapper.subprocess, 'run', run_with_timeout)
    revision = wrapper._source_head(root)
    assert wrapper._junit_failure_locations(path, root, revision) == (
        {}, {'failures': 1, 'errors': 0})
    assert timed_out == [operation]


def test_slowest_tests_are_named_from_the_checked_in_source_only(public_repo, tmp_path):
    root, revision, _ = public_repo
    path = _xml(tmp_path, f'''
      <testcase classname="tests.test_visible" name="test_top[{SECRET}]" time="12.900"><failure message="{SECRET}">{SECRET}</failure></testcase>
      <testcase classname="tests.test_visible" name="test_top[other]" time="700.1"><system-out>{SECRET}</system-out></testcase>
      <testcase classname="tests.test_visible.TestPublic" name="test_method" time="1.000"/>
      <testcase classname="tests.test_visible" name="test_{SECRET}" time="99.5"/>
      <testcase classname="tests.{SECRET}" name="test_top" time="98"/>
      <testcase file="../tests/test_visible.py" name="test_top" time="97"/>
      <testcase classname="tests.test_visible" name="test_top" time="{SECRET}"/>
      <testcase classname="tests.test_visible" name="test_top" time="nan"/>
      <testcase classname="tests.test_visible" name="test_top" time="1e5"/>
      <testcase classname="tests.test_visible" name="test_top" time="-5"/>
    ''')
    # One line per test, at its slowest case; what the revision does not declare shares one.
    assert wrapper._junit_slowest(path, root, revision) == [
        (700, 'tests/test_visible.py::test_top'), (99, '(unnamed)'),
        (1, 'tests/test_visible.py::test_method')]
    assert wrapper._junit_slowest(path, root, None) == [(700, '(unnamed)')]


def test_slowest_tests_stop_at_ten_and_at_one_second(public_repo, tmp_path):
    root, _, source = public_repo
    source.write_text(''.join(f'def test_n{n}(): pass\n' for n in range(12)))
    revision = _commit(root)
    def slowest(*seconds):
        return wrapper._junit_slowest(_xml(tmp_path, ''.join(
            f'<testcase classname="tests.test_visible" name="test_n{n}" time="{t}"/>'
            for n, t in enumerate(seconds))), root, revision)
    assert slowest(*range(20, 32)) == [
        (20 + n, f'tests/test_visible.py::test_n{n}') for n in range(11, 1, -1)]
    assert slowest(0.999, 0) == []
    path = tmp_path / 'private.xml'
    path.write_text('<broken')
    assert wrapper._junit_slowest(path, root, revision) == []


@pytest.mark.parametrize("github_actions", [False, True])
def test_real_wrapper_optin_preserves_stream_privacy_cleanup_status_and_static_names(
    public_repo, tmp_path, github_actions,
):
    root, _, _ = public_repo
    # Keep the actual wrapper and its Git proof. Make the checked-in test
    # source local to the fixture so a timeout in the caller checkout's
    # object store cannot turn this positive control into a count-only read.
    isolated_script = root / 'scripts' / SCRIPT.name
    isolated_script.parent.mkdir()
    shutil.copyfile(SCRIPT, isolated_script)

    private = tmp_path / 'private-temp'
    private.mkdir()
    xml = (f'<testsuite><testcase classname="tests.test_visible" name="test_top[{SECRET}]" time="61.5">'
           f'<failure message="{SECRET}">{SECRET}</failure></testcase>'
           f'<testcase classname="{SECRET}" name="{SECRET}" time="7"><error/></testcase></testsuite>')
    code = ('import pathlib,sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2]); '
            f'print({SECRET!r}); print({SECRET!r},file=sys.stderr); sys.exit(7)')
    env = os.environ.copy()
    env.update(TMPDIR=str(private), TMP=str(private), TEMP=str(private))
    env["GITHUB_ACTIONS"] = "true" if github_actions else "false"
    result = subprocess.run([sys.executable, str(isolated_script), '--stage', 'data-tests',
        '--junit', 'results.xml', '--public-test-failures', '--', sys.executable,
        '-c', code, '{junit}', xml], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 7 and result.stderr == '' and SECRET not in result.stdout
    expected = [
        'private-ci-check stage=data-tests exit=7',
        'junit tests=2 passed=0 failures=1 errors=1 skipped=0',
        'junit failures tests/test_visible.py::test_top count=1',
        'junit unmapped failures=0 errors=1',
    ]
    lines = result.stdout.splitlines()
    assert lines[:len(expected)] == expected
    slowest, lines = lines[len(expected):len(expected) + 2], lines[:len(expected)] + lines[len(expected) + 2:]
    assert slowest == ['junit slowest 61s tests/test_visible.py::test_top', 'junit slowest 7s (unnamed)']
    if github_actions:
        notice, = lines[len(expected):]
        title = "::notice title=LSMS protected test summary::"
        assert notice.startswith(title) and json.loads(notice[len(title):]) == expected
    else:
        assert lines == expected
    assert list(private.iterdir()) == []


@pytest.mark.parametrize(("stage", "status", "opted_in", "notice_expected"), [
    ("data-tests", 0, True, False),
    ("data-tests", 1, False, False),
    ("data-prebuild", 1, True, False),
    ("windows-script-build", 1, True, False),
    ("data-tests", 1, True, True),
])
def test_github_notice_is_only_for_failed_opted_in_data_tests(
    tmp_path, stage, status, opted_in, notice_expected,
):
    env = dict(os.environ, GITHUB_ACTIONS="true")
    args = ["--public-test-failures"] if opted_in else []
    result = subprocess.run([sys.executable, str(SCRIPT), "--stage", stage,
        "--junit", "results.xml", *args, "--", sys.executable, "-c",
        "import sys; print(" + repr(SECRET) + "); sys.exit(" + str(status) + ")"],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == status and result.stderr == ""
    assert SECRET not in result.stdout
    stage_line = f"private-ci-check stage={stage} exit={status}"
    assert result.stdout.splitlines()[:2] == [stage_line, "junit unavailable"]
    extra = result.stdout.splitlines()[2:]
    if notice_expected:
        notice, = extra
        title = "::notice title=LSMS protected test summary::"
        assert notice.startswith(title)
        assert json.loads(notice[len(title):]) == [stage_line, "junit unavailable"]
    else:
        assert extra == []


def test_optin_requires_junit_before_child_executes(tmp_path):
    marker = tmp_path / 'must-not-run'
    result = subprocess.run([sys.executable, str(SCRIPT), '--stage', 'data-tests',
        '--public-test-failures', '--', sys.executable, '-c',
        'from pathlib import Path;Path(' + repr(str(marker)) + ').touch()'],
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 125 and not marker.exists()
    assert result.stdout == 'private-ci-check stage=data-tests exit=125\n' and result.stderr == ''
