"""The nightly-only rule: one marker, one rule, the same on every route.

``@pytest.mark.nightly`` marks an expensive test that need not guard every pull
request.  ``conftest.runs_nightly`` (the root conftest) is the one rule: such a
test is DESELECTED unless ``--run-nightly``, ``LSMS_RUN_NIGHTLY=1`` or a GitHub
``schedule`` event says otherwise.  These tests run the real root conftest and
the real shard plugin on an invented suite, and pin

* that the rule deselects on the pull-request routes (plain pytest as the
  ``unit`` job runs it, xdist, the shard plugin as GitHub's legs and the local
  certified job run it, and the plain ``--collect-only`` of that job) and runs
  everything on the nightly route;
* that a deselected test is reported as deselected, never skipped or passed;
* that the shard receipt counts the pull-request set (``tests == all_tests ==
  executed``), which needs the rule to act BEFORE the plugin counts;
* how the certifier's collection rule treats a demoted test;
* that no test file uses a marker name nobody registered (the repository does
  not run with ``--strict-markers``, so a typo would otherwise run every time).
"""
from __future__ import annotations

import ast
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
JOB = (ROOT / 'bin/local_suite_full.sbatch').read_text(encoding='utf-8')
WORKFLOWS = ROOT / '.github/workflows'

SUITE = '''import pytest
def test_plain(): pass
@pytest.mark.nightly
def test_night(): pass
@pytest.mark.nightly
class TestHeld:
    def test_one(self): pass
    def test_two(self): pass
@pytest.mark.parametrize('x', [1, pytest.param(2, marks=pytest.mark.nightly)])
def test_param(x): pass
@pytest.mark.slow
def test_slow(): pass
@pytest.mark.skip(reason='declared')
def test_marked_skip(): pass
'''
OTHER = 'def test_other(): pass\n'
ALWAYS = ['tests/test_a.py::test_plain', 'tests/test_a.py::test_param[1]', 'tests/test_a.py::test_slow',
          'tests/test_a.py::test_marked_skip', 'tests/test_b.py::test_other']
NIGHTLY = ['tests/test_a.py::test_night', 'tests/test_a.py::TestHeld::test_one',
           'tests/test_a.py::TestHeld::test_two', 'tests/test_a.py::test_param[2]']


@pytest.fixture(scope='module')
def suite(tmp_path_factory):
    """Two test files under the REAL root conftest, shard plugin and shard configuration."""
    root = tmp_path_factory.mktemp('nightly')
    for name in ('tests', 'scripts', '.github'):
        (root / name).mkdir()
    for name in ('conftest.py', 'scripts/pr_data_shards.py', 'scripts/private_ci_check.py',
                 '.github/pr_data_shards.json'):
        (root / name).write_bytes((ROOT / name).read_bytes())
    (root / 'tests/test_a.py').write_text(SUITE)
    (root / 'tests/test_b.py').write_text(OTHER)
    return root


def run(root, *args, **env):
    clean = {k: v for k, v in os.environ.items()
             if k not in ('PYTEST_ADDOPTS', 'PYTEST_XDIST_WORKER', 'PYTEST_XDIST_WORKER_COUNT', 'PYTEST_CURRENT_TEST',
                          'GITHUB_EVENT_NAME', 'GITHUB_ACTIONS', 'LSMS_RUN_NIGHTLY')}
    done = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '--rootdir', str(root), *args],
                          cwd=root, env={**clean, 'PYTHONPATH': str(root), **env},
                          capture_output=True, text=True, timeout=180)
    return done


def collected(done):
    return [text for text in done.stdout.splitlines() if text.startswith('tests/')]


# ------------------------------------------------------------------ the rule, route by route

def test_a_pull_request_route_deselects_the_marked_tests_and_says_so(suite):
    done = run(suite, '--collect-only', '-q')
    assert done.returncode == 0, done.stdout + done.stderr
    assert collected(done) == ALWAYS
    assert '5/9 tests collected (4 deselected) in ' in done.stdout
    assert 'nightly-only: 4 tests deselected, not run and not counted as passed' in done.stdout


@pytest.mark.parametrize('how', [
    {'args': ('--run-nightly',)},
    {'env': {'LSMS_RUN_NIGHTLY': '1'}}, {'env': {'LSMS_RUN_NIGHTLY': 'true'}}, {'env': {'LSMS_RUN_NIGHTLY': 'Yes'}},
    {'env': {'GITHUB_EVENT_NAME': 'schedule'}},        # the nightly cron, whatever master's workflow file passes
], ids=['flag', 'env-1', 'env-true', 'env-yes', 'schedule'])
def test_the_nightly_route_and_the_opt_in_collect_everything(suite, how):
    done = run(suite, '--collect-only', '-q', *how.get('args', ()), **how.get('env', {}))
    assert sorted(collected(done)) == sorted(ALWAYS + NIGHTLY)
    assert '9 tests collected in ' in done.stdout and 'deselected' not in done.stdout


@pytest.mark.parametrize('env', [
    {}, {'GITHUB_EVENT_NAME': 'pull_request'}, {'GITHUB_EVENT_NAME': 'push'}, {'GITHUB_EVENT_NAME': 'merge_group'},
    {'LSMS_RUN_NIGHTLY': '0'}, {'LSMS_RUN_NIGHTLY': ''}, {'LSMS_RUN_NIGHTLY': 'no'},
], ids=['local', 'pull_request', 'push', 'merge_group', 'env-0', 'env-empty', 'env-no'])
def test_nothing_else_opens_the_rule(suite, env):
    assert collected(run(suite, '--collect-only', '-q', **env)) == ALWAYS


@pytest.mark.parametrize('workers', [(), ('-n', '2', '--dist=loadfile')], ids=['one-process', 'xdist'])
def test_a_run_reports_them_deselected_not_skipped_or_passed(suite, workers, tmp_path):
    """The ``unit`` job's form.  With xdist the workers deselect; the count still reaches the last line."""
    junit = tmp_path / 'r.xml'
    done = run(suite, '-q', '-rs', f'--junitxml={junit}', *workers)
    assert done.returncode == 0, done.stdout + done.stderr
    last = done.stdout.strip().splitlines()[-1]
    assert re.match(r'4 passed, 1 skipped, 4 deselected in ', last), last
    assert 'nightly-only: 4 tests deselected' in done.stdout
    # JUnit, which the GitHub wrapper counts from, has no case for a deselected test.
    names = re.findall(r'<testcase classname="[^"]*" name="([^"]*)"', junit.read_text())
    assert sorted(names) == sorted(name.rsplit('::', 1)[1] for name in ALWAYS)
    everything = run(suite, '-q', '--run-nightly', *workers)
    assert re.match(r'8 passed, 1 skipped in ', everything.stdout.strip().splitlines()[-1])
    assert 'nightly-only' not in everything.stdout


def test_the_marker_alone_selects_nothing_and_with_the_flag_only_the_demoted(suite):
    alone = run(suite, '-q', '-m', 'nightly')
    assert alone.returncode == 5 and '9 deselected' in alone.stdout       # pytest: no tests ran
    only = run(suite, '--collect-only', '-q', '--run-nightly', '-m', 'nightly')
    assert sorted(collected(only)) == sorted(NIGHTLY)


def shard(root, tmp_path, k, n, *extra):
    receipt = tmp_path / f'receipt-{k}-{n}-{len(extra)}.json'
    done = run(root, '-q', '-p', 'scripts.pr_data_shards', '--data-shard', f'{k}/{n}',
               f'--data-shard-receipt={receipt}', '-n', '2', '--dist=loadfile', *extra)
    assert done.returncode == 0, done.stdout + done.stderr
    return json.loads(receipt.read_text()), done


def test_the_shard_receipt_counts_the_pull_request_set(suite, tmp_path):
    """GitHub's legs and the local certified job.  The certifier requires
    ``executed == tests == all_tests``; the rule therefore has to deselect
    before the plugin counts, and the plugin's hook is ``tryfirst``."""
    record, done = shard(suite, tmp_path, 1, 1)
    assert record['tests'] == record['all_tests'] == record['executed'] == len(ALWAYS)
    assert record['files'] == ['tests/test_a.py', 'tests/test_b.py'] and record['marked_skips'] == 1
    assert record['skips'] == {} and record['collection_skips'] == []
    assert re.match(r'4 passed, 1 skipped, 4 deselected in ', done.stdout.strip().splitlines()[-1])
    both = [shard(suite, tmp_path, k, 2)[0] for k in (1, 2)]
    assert sum(r['tests'] for r in both) == sum(r['executed'] for r in both) == len(ALWAYS)
    assert {r['all_tests'] for r in both} == {len(ALWAYS)}
    night, _ = shard(suite, tmp_path, 1, 1, '--run-nightly')
    assert night['tests'] == night['all_tests'] == night['executed'] == len(ALWAYS + NIGHTLY)


def test_the_plugins_builds_serve_the_nightly_only_job(suite, tmp_path):
    """Only the marked tests, by hand: the plugin for its builds, ``-m nightly`` for the selection."""
    done = run(suite, '-q', '-p', 'scripts.pr_data_shards', '--data-shard', '1/1', '--run-nightly', '-m', 'nightly',
               '-n', '2', '--dist=loadfile')
    assert done.returncode == 0 and re.match(r'4 passed in ', done.stdout.strip().splitlines()[-1]), done.stdout


# ------------------------------------------------------------------ the routes as written

def _runs_of(workflow, job):
    return ' '.join(step.get('run', '') for step in
                    yaml.safe_load((WORKFLOWS / workflow).read_text(encoding='utf-8'))['jobs'][job]['steps'])


def test_no_pull_request_route_passes_the_flag_and_the_nightly_shards_do():
    for workflow, job in (('ci.yml', 'unit'), ('ci.yml', 'windows-smoke'), ('pr-data-validation.yml', 'shard')):
        text = _runs_of(workflow, job)
        assert 'pytest' in text and '--run-nightly' not in text and 'LSMS_RUN_NIGHTLY' not in text
        assert '--noconftest' not in text           # the rule lives in the root conftest
    assert '--run-nightly' not in JOB and 'LSMS_RUN_NIGHTLY' not in JOB and 'GITHUB_EVENT_NAME' not in JOB
    assert '--noconftest' not in JOB
    # The night is the pull request's four shards with the flag (test_nightly_shards.py pins the rest).
    nightly = _runs_of('ci.yml', 'nightly-shard')
    assert ' --run-nightly ' in nightly and '-p scripts.pr_data_shards --data-shard ${{ matrix.shard }}/4 ' in nightly
    assert ' -m nightly' not in nightly             # the whole suite, not only the marked tests
    jobs = yaml.safe_load((WORKFLOWS / 'ci.yml').read_text(encoding='utf-8'))['jobs']
    assert "github.event.schedule == '41 10 * * *'" in jobs['nightly-ref']['if']
    assert jobs['nightly-ref']['steps'][0]['with']['ref'] == (
        "${{ github.event_name == 'schedule' && 'development' || '' }}")
    # The serial whole-suite job passes no flag and no longer runs on the cron, so it never runs them.
    assert '--run-nightly' not in _runs_of('ci.yml', 'data-tests')
    assert 'schedule' not in jobs['data-tests']['if']


def _per_file():
    """The collection parser of the local job, as written in its heredoc."""
    source = JOB.split("<<'PY' || rm -f", 1)[1].split('\n', 1)[1].split('\nPY\n', 1)[0]
    scope = {}
    exec(compile(source.split('json.dump(', 1)[0], 'per_file', 'exec'), scope)    # noqa: S102
    return scope['per_file']


def test_the_local_jobs_collection_record_reads_both_forms(suite, tmp_path):
    per_file = _per_file()
    for name, args, expected in (('pr', (), {'tests/test_a.py': 4, 'tests/test_b.py': 1}),
                                 ('all', ('--run-nightly',), {'tests/test_a.py': 8, 'tests/test_b.py': 1})):
        path = tmp_path / name
        path.write_text(run(suite, '--collect-only', '-q', *args).stdout)
        assert per_file(str(path)) == expected
    short = tmp_path / 'short'
    short.write_text('tests/test_a.py::test_plain\n\n5/9 tests collected (4 deselected) in 0.01s\n')
    with pytest.raises(SystemExit):
        per_file(str(short))


# ------------------------------------------------------------------ the certifier's collection rule

def _certify():
    spec = importlib.util.spec_from_file_location('_certify_local_nightly', ROOT / 'scripts/certify_local.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _commit(repo, message):
    git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.com', '-C', str(repo)]
    subprocess.run([*git, 'add', '-A'], check=True, capture_output=True, timeout=30)
    subprocess.run([*git, 'commit', '-qm', message], check=True, capture_output=True, timeout=30)
    return subprocess.run([*git, 'rev-parse', 'HEAD'], check=True, capture_output=True, text=True,
                          timeout=30).stdout.strip()


@pytest.mark.parametrize('where', ['in-the-test-file', 'from-another-file'])
def test_a_demotion_is_accepted_only_where_the_test_file_changed(tmp_path, where):
    """A mark added in a test file changes that file, so the certifier accepts
    that it now collects fewer tests.  The same demotion arranged from another
    file (here a helper the test file imports) leaves the test file unchanged,
    and is refused: the collection record is of the pull-request set."""
    certify, per_file = _certify(), _per_file()
    root = tmp_path / 'repo'
    for name in ('tests', 'scripts', '.github'):
        (root / name).mkdir(parents=True)
    (root / 'conftest.py').write_bytes((ROOT / 'conftest.py').read_bytes())
    (root / 'tests/helper_marks.py').write_text('import pytest\nheld = pytest.mark.usefixtures()\n')
    (root / 'tests/test_a.py').write_text(
        'import pytest\nfrom helper_marks import held\n'
        'def test_plain(): pass\n@held\ndef test_held(): pass\n')
    subprocess.run(['git', 'init', '-q', str(root)], check=True, capture_output=True, timeout=30)
    base = _commit(root, 'development')
    if where == 'in-the-test-file':
        text = (root / 'tests/test_a.py').read_text().replace('@held\n', '@held\n@pytest.mark.nightly\n')
        (root / 'tests/test_a.py').write_text(text)
    else:
        (root / 'tests/helper_marks.py').write_text('import pytest\nheld = pytest.mark.nightly\n')
    head = _commit(root, 'demote')
    counts = {}
    for name, commit in (('parent_tests', base), ('tested', head)):
        subprocess.run(['git', '-C', str(root), 'checkout', '-q', commit], check=True, capture_output=True, timeout=30)
        listing = tmp_path / name
        listing.write_text(run(root, '--collect-only', '-q', '-p', 'no:cacheprovider').stdout)
        counts[name] = per_file(str(listing))
    assert counts == {'parent_tests': {'tests/test_a.py': 2}, 'tested': {'tests/test_a.py': 1}}
    collection = {'commit': head, 'parent': base, **counts}
    receipt = {'files': ['tests/test_a.py'], 'tests': 1}
    if where == 'in-the-test-file':
        assert certify.collection_kept(collection, receipt, root, head, base) == 2
    else:
        with pytest.raises(certify.Refused, match='collect fewer tests than on development'):
            certify.collection_kept(collection, receipt, root, head, base)


# ------------------------------------------------------------------ marker names

#: pytest's own, the plugins' (pytest-timeout, pytest-xdist), and the three this repository registers.
BUILTIN = {'parametrize', 'skip', 'skipif', 'xfail', 'usefixtures', 'filterwarnings', 'timeout', 'xdist_group'}
REGISTERED = {'rebuild', 'slow', 'nightly', 'requires_s3'}


def marker_names(source):
    """Every ``NAME`` in ``pytest.mark.NAME`` / ``mark.NAME`` the source uses, with its line."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Attribute):
            owner = node.value
            if (isinstance(owner, ast.Attribute) and owner.attr == 'mark' and isinstance(owner.value, ast.Name)
                    and owner.value.id in ('pytest', '_pytest')):
                found.append((node.attr, node.lineno))
    return found


def test_the_registered_names_are_the_ones_the_conftests_register():
    text = (ROOT / 'conftest.py').read_text() + (ROOT / 'tests/conftest.py').read_text()
    assert set(re.findall(r'"markers",\s*"(\w+):', text)) == REGISTERED


def test_a_typo_in_a_marker_name_is_found():
    assert marker_names('import pytest\n@pytest.mark.nigthly\ndef test_x(): pass\n') == [('nigthly', 2)]
    assert marker_names('import pytest\nx = pytest.param(1, marks=pytest.mark.nightly)\n') == [('nightly', 2)]


def test_no_test_file_uses_an_unregistered_marker():
    """Without ``--strict-markers`` an unknown mark is a warning and the test
    runs: ``@pytest.mark.nigthly`` would stay on every pull-request route."""
    unknown = []
    for path in sorted((ROOT / 'tests').glob('*.py')):
        for name, lineno in marker_names(path.read_text(encoding='utf-8')):
            if name not in BUILTIN | REGISTERED:
                unknown.append(f'{path.name}:{lineno}: pytest.mark.{name}')
    assert not unknown, unknown


def test_every_demotion_says_what_still_covers_the_code():
    """A ``nightly`` mark with no reason beside it is how a test gets retired by
    accident.  The reason is a comment on the mark's line or the lines above it."""
    bare = []
    for path in sorted((ROOT / 'tests').glob('test_*.py')):
        if path.name == Path(__file__).name:
            continue
        lines = path.read_text(encoding='utf-8').splitlines()
        for name, lineno in marker_names('\n'.join(lines)):
            if name != 'nightly':
                continue
            nearby = lines[max(0, lineno - 12):lineno]
            if not any('nightly:' in text.lower() and '#' in text for text in nearby):
                bare.append(f'{path.name}:{lineno}')
    assert not bare, f'add a "# nightly: <what still covers this per pull request>" comment: {bare}'
