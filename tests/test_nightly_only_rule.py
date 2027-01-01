"""The nightly-only rule: one marker, one rule, the same on every route.

``@pytest.mark.nightly`` marks an expensive test that need not guard every pull
request.  ``conftest.runs_nightly`` (the root conftest) is the one rule: such a
test is DESELECTED unless ``--run-nightly``, ``LSMS_RUN_NIGHTLY=1`` or a GitHub
``schedule`` event says otherwise.  These tests run the real root conftest and
the real shard plugin on an invented suite, and pin

* that the rule deselects on the pull-request routes (plain pytest as the
  ``unit`` job runs it, xdist, the shard plugin as GitHub's legs run it) and
  runs everything on the nightly route and in the local whole-suite job, which
  opens the rule unless it is given ``--no-nightly``;
* that a deselected test is reported as deselected, never skipped or passed,
  and is counted in the shard receipt (``nightly_deselected``), in the shard's
  public lines and in the certifier's output;
* that the shard receipt counts the set the route runs (``tests == all_tests
  == executed``), which needs the rule to act BEFORE the plugin counts;
* how the certifier's collection rule treats a demoted test;
* that the mark is written ``pytest.mark.nightly`` and in no other way, and
  how many tests each file marks (``NIGHTLY_TESTS``): a new mark edits the pin;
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


def shard(root, tmp_path, k, n, *extra, **env):
    receipt = tmp_path / f"receipt-{k}-{n}-{len(extra)}-{'-'.join(env.values())}.json"
    receipt.unlink(missing_ok=True)
    done = run(root, '-q', '-p', 'scripts.pr_data_shards', '--data-shard', f'{k}/{n}',
               f'--data-shard-receipt={receipt}', '-n', '2', '--dist=loadfile', *extra, **env)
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
    assert record['nightly_deselected'] == record['nightly_marked'] == len(NIGHTLY)   # in none of the other numbers
    assert re.match(r'4 passed, 1 skipped, 4 deselected in ', done.stdout.strip().splitlines()[-1])
    both = [shard(suite, tmp_path, k, 2)[0] for k in (1, 2)]
    assert sum(r['tests'] for r in both) == sum(r['executed'] for r in both) == len(ALWAYS)
    assert {r['all_tests'] for r in both} == {len(ALWAYS)}
    assert [r['nightly_deselected'] for r in both] == [len(NIGHTLY)] * 2     # of the whole collection, in each
    assert [r['nightly_marked'] for r in both] == [len(NIGHTLY)] * 2
    night, _ = shard(suite, tmp_path, 1, 1, '--run-nightly')
    assert night['tests'] == night['all_tests'] == night['executed'] == len(ALWAYS + NIGHTLY)
    assert night['nightly_deselected'] == 0 and night['nightly_marked'] == len(NIGHTLY)   # run, and still counted
    nights = [shard(suite, tmp_path, k, 2, '--run-nightly')[0] for k in (1, 2)]
    assert [r['nightly_marked'] for r in nights] == [len(NIGHTLY)] * 2 and sum(r['tests'] for r in nights) == 9


def _wrapper():
    spec = importlib.util.spec_from_file_location('_wrapper_nightly', ROOT / 'scripts/private_ci_check.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_count_is_in_the_shards_public_lines(suite, tmp_path, monkeypatch):
    """What a reader of a GitHub shard's log sees, through the wrapper."""
    monkeypatch.delenv('GITHUB_OUTPUT', raising=False)       # on a runner this would add to the REAL shard's outputs
    module = _wrapper()
    assert {'nightly_marked', 'nightly_deselected'} < set(module._RECEIPT_COUNTS)
    for args, left in (((), len(NIGHTLY)), (('--run-nightly',), 0)):
        record, _ = shard(suite, tmp_path, 1, 1, *args)
        lines = module._publish_receipt(record)
        assert (f'tests marked nightly: {len(NIGHTLY)}, of them deselected and not run on this route: {left}'
                in lines)


@pytest.mark.parametrize('route', [(), ('--run-nightly',)], ids=['pull-request', 'night'])
def test_one_mark_more_than_recorded_fails_the_shard_on_every_route(suite, tmp_path, route):
    """The limit is ``nightly.most`` in the shard configuration of the tested
    commit, applied by the wrapper where it applies the skip limits: to the
    whole collection, whether the route runs the marked tests or not, and
    however a test came by its mark.  The real file records the real number."""
    module = _wrapper()
    real = json.loads((ROOT / '.github/pr_data_shards.json').read_text(encoding='utf-8'))
    assert real['nightly']['most'] == sum(NIGHTLY_TESTS.values()) and real['nightly']['why']
    root = tmp_path / 'repo'
    for name in ('tests', '.github'):
        (root / name).mkdir(parents=True)
    (root / 'tests/test_a.py').write_text(SUITE)
    config = root / '.github/pr_data_shards.json'
    record, _ = shard(suite, tmp_path, 1, 1, *route)
    subprocess.run(['git', 'init', '-q', str(root)], check=True, capture_output=True, timeout=30)
    for most, refused in ((len(NIGHTLY), False), (len(NIGHTLY) - 1, True), (None, True)):
        config.write_text(json.dumps({'skips': {}, **({} if most is None else {'nightly': {'most': most}})}))
        over = module._undeclared_skips({**record, 'merge': _commit(root, f'most {most}')}, root)
        assert bool(over) == refused, (most, over)
        if refused:
            assert over == [f'{len(NIGHTLY)} tests are marked nightly, {most or 0} allowed. A new mark is recorded '
                            f'under "nightly" in .github/pr_data_shards.json: '
                            + json.dumps({'most': len(NIGHTLY), 'why': 'the reason'})]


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
    assert '--noconftest' not in JOB and 'GITHUB_EVENT_NAME' not in JOB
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


def test_the_local_whole_suite_job_runs_the_marked_tests_unless_told_not_to():
    """Until the nightly shards are in the default branch's workflow file, this
    job is where the marked tests finish; so it opens the rule by default, for
    the run AND for both collection records (one environment serves all three),
    and ``--no-nightly``, first after the commit, leaves them out.  Either way
    the run is ``scope=full``."""
    code = '\n'.join(line for line in JOB.splitlines() if not line.startswith('#'))
    assert '--run-nightly' not in code                       # the variable: a parent older than the rule has no such option
    assert code.count('LSMS_RUN_NIGHTLY') == 1 and ' LSMS_BUILD_WORKERS=1 LSMS_RUN_NIGHTLY=$NIGHTLY)\n' in code
    assert code.count('"${E0[@]}"') == 4                     # make, shocks, the run, the collections
    parse = code[code.index('TAG=$1; SHA=$2; shift 2'):code.index('LIMIT=${LSMS_CI_TIMEOUT')]
    assert parse.index('NIGHTLY=1;') < parse.index('SCOPE=full')
    for args, expected in (((), '1 full'), (('--no-nightly',), '0 full'), (('-k', 'x'), '1 partial'),
                           (('--no-nightly', '-k', 'x'), '0 partial -k x'), (('-k', 'x', '--no-nightly'), '1 partial')):
        done = subprocess.run(['bash', '-c', parse + 'echo "$NIGHTLY $SCOPE $*"', 'job', 'tag', 'a' * 40, *args],
                              capture_output=True, text=True, timeout=30)
        assert done.returncode == 0 and done.stdout.strip().startswith(expected), (args, done.stdout, done.stderr)


@pytest.mark.parametrize('value,ran', [('1', len(ALWAYS + NIGHTLY)), ('0', len(ALWAYS))])
def test_the_local_jobs_variable_decides_the_run_and_the_collection_alike(suite, tmp_path, value, ran):
    """The run's receipt and the collection record are made under one
    environment, and the certifier requires them to agree."""
    record, _ = shard(suite, tmp_path, 1, 1, LSMS_RUN_NIGHTLY=value)
    listing = tmp_path / f'listing-{value}'
    listing.write_text(run(suite, '--collect-only', '-q', LSMS_RUN_NIGHTLY=value).stdout)
    counts = _per_file()(str(listing))
    assert record['tests'] == record['executed'] == sum(counts.values()) == ran
    assert record['nightly_deselected'] == len(ALWAYS + NIGHTLY) - ran and sorted(counts) == record['files']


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


def _receipt(**changes):
    return {'shard': 1, 'shards': 1, 'files': ['tests/test_a.py'], 'tests': 50, 'all_files': 1, 'all_tests': 50,
            'all_names': 'f' * 64, 'collection_skips': [], 'executed': 50, 'skips': {}, 'failed_builds': [],
            'marked_skips': 0, 'nightly_marked': 102, 'nightly_deselected': 0, **changes}


def test_the_certifier_says_what_the_run_did_with_the_marked_tests(tmp_path):
    """A certificate covers the marked tests when the run had them (0
    deselected).  A run that left them out can be certified too, as GitHub's
    own full route leaves them out, but never silently and never more than the
    pinned number."""
    certify = _certify()
    result = {'tree': 'a' * 40, 'passed': 50, 'skipped': 0, 'other': 0, 'timeout': 600}
    repo = tmp_path / 'repo'
    (repo / '.github').mkdir(parents=True)
    (repo / '.github/pr_data_shards.json').write_bytes((ROOT / '.github/pr_data_shards.json').read_bytes())
    subprocess.run(['git', 'init', '-q', str(repo)], check=True, capture_output=True, timeout=30)
    result['tree'] = subprocess.run(['git', '-C', str(repo), 'rev-parse', _commit(repo, 'tree') + '^{tree}'],
                                    check=True, capture_output=True, text=True, timeout=30).stdout.strip()
    assert certify.MAX_NIGHTLY == sum(NIGHTLY_TESTS.values()) == 102
    with_them = certify.complete(result, _receipt(), repo)
    assert with_them['nightly'] == 0 and certify.nightly_line(with_them) == (
        'tests marked nightly: 102 (at most 102), 0 deselected; the run included every one, '
        'and the certificate covers them')
    without = certify.complete(result, _receipt(nightly_deselected=102), repo)
    assert certify.nightly_line(without).startswith(
        'tests marked nightly: 102 (at most 102), 102 deselected and NOT run (--no-nightly)')
    # One mark more than recorded: refused whether the run had the marked tests or left them out ...
    for left in (0, 103):
        with pytest.raises(certify.Refused, match='the tested tree marks 103 tests nightly; at most 102'):
            certify.complete(result, _receipt(nightly_marked=103, nightly_deselected=left), repo)
    # ... and by the tested tree's own limit too, where that is lower than the certifier's.
    config = repo / '.github/pr_data_shards.json'
    config.write_text(json.dumps({**json.loads(config.read_text()), 'nightly': {'most': 101}}))
    lower = {**result, 'tree': subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', _commit(repo, 'lower') + '^{tree}'],
        check=True, capture_output=True, text=True, timeout=30).stdout.strip()}
    with pytest.raises(certify.Refused, match='102 tests are marked nightly, 101 allowed'):
        certify.complete(lower, _receipt(), repo)
    for bad in ({'nightly_deselected': -1}, {'nightly_deselected': '0'}, {'nightly_deselected': None},
                {'nightly_deselected': True}, {'nightly_marked': None}, {'nightly_marked': 1, 'nightly_deselected': 2}):
        with pytest.raises(certify.Refused, match='malformed'):
            certify.complete(result, _receipt(**bad), repo)
    # The receipt of a tree older than the rule has neither count: certified as before, and said.
    old = {key: value for key, value in _receipt().items() if not key.startswith('nightly')}
    assert certify.nightly_line(certify.complete(result, old, repo)).startswith('tests marked nightly: not recorded')
    half = {key: value for key, value in _receipt().items() if key != 'nightly_marked'}
    with pytest.raises(certify.Refused, match='malformed'):
        certify.complete(result, half, repo)
    # Both printed before anything is posted, for one pull request and for a train.
    source = (ROOT / 'scripts/certify_local.py').read_text(encoding='utf-8')
    assert source.count('    print(nightly_line(counts))\n') == 2


# ------------------------------------------------------------------ how many, and in which form

#: Tests marked ``nightly``, per file: what ``pytest --run-nightly -m nightly``
#: collects there.  A new mark, a new case of a marked parametrization or a new
#: test in a marked class changes a number here, and MAX_NIGHTLY in
#: scripts/certify_local.py is their sum.  Raise one only with the reason a
#: reviewer can read beside the mark (``# nightly:``): what still covers the
#: code on every pull request.  A test that pins served values no unmarked test
#: repeats is not a candidate.
NIGHTLY_TESTS = {
    'test_burkina_faso_2014_passages.py': 1,
    'test_coverage_matrix.py': 1,
    'test_food_kg_size_pool.py': 3,
    'test_gh1044_erhs_1989_food_units.py': 7,
    'test_gh1048_ghanalss_1998_8h_units.py': 4,
    'test_gh1072_ghanalss_nutrition_no_kg.py': 1,
    'test_gh1073_ghanalss_egg_units_nokg.py': 3,
    'test_gh1145_ghanalss_8h_blank_screener.py': 4,
    'test_gh1452_older_rows.py': 1,
    'test_gh1454_1451_ehcvm_sized_units_nonisa.py': 3,
    'test_gh1455_no_cache_reducer.py': 4,
    'test_gh1482_tonne_plot_inputs_burkina_nonisa.py': 4,
    'test_gh1562_coping_build.py': 2,
    'test_gh1577_ghanaahies_strata.py': 1,
    'test_gh1598_togo_civ_nsu_weights.py': 4,
    'test_gh1699_ghanalss_community_price_quantity.py': 4,
    'test_gh1951_ghanalss_visit_status.py': 14,
    'test_gh2086_ehcvm_package_weight_discrepancies.py': 2,
    'test_gh2132_ehcvm_meat_unit_cuts.py': 2,
    'test_gh2289_crop_disposition_holdout.py': 1,
    'test_gh2298_ethiopia_gross_output.py': 7,
    'test_gh2301_crop_sale_fit_siteq_screen.py': 4,
    'test_gh866_stale_country_parquet_not_laundered.py': 4,
    'test_ghanalss_8h_farmgate.py': 1,
    'test_ghanalss_aggregate.py': 1,
    'test_purchase_gap_valuation.py': 19,
}
#: The tests of the rule: their invented suites carry marks of every form.
ABOUT_THE_RULE = {'test_nightly_only_rule.py', 'test_nightly_shards.py'}
#: Files that write the NAMES OF WORKFLOW JOBS (`nightly`, `nightly-shard`) in strings, and mark nothing.
JOB_NAMES = {'test_ci_draft_prs.py', 'test_gh932_pr_data_validation.py'}


def test_the_pin_counts_102_tests():
    assert sum(NIGHTLY_TESTS.values()) == 102 and len(NIGHTLY_TESTS) == 26


def _test_sources():
    return [path for path in sorted((ROOT / 'tests').rglob('*.py')) if path.name not in ABOUT_THE_RULE]


def test_the_files_that_mark_a_test_are_the_pinned_ones():
    marking = {path.name for path in _test_sources()
               if any(name == 'nightly' for name, _ in marker_names(path.read_text(encoding='utf-8')))}
    assert marking == set(NIGHTLY_TESTS)
    assert not (ROOT / 'tests').joinpath('nightly').exists()


def test_each_file_marks_as_many_tests_as_the_pin_says():
    """A real collection of the marking files (no test runs): what the nightly
    route runs there beyond a pull request.  A mark on a class or on a case of a
    parametrization counts what pytest makes of it, so a test added to a marked
    class shows here."""
    clean = {k: v for k, v in os.environ.items()
             if k not in ('PYTEST_ADDOPTS', 'PYTEST_XDIST_WORKER', 'PYTEST_XDIST_WORKER_COUNT', 'PYTEST_CURRENT_TEST',
                          'GITHUB_EVENT_NAME', 'GITHUB_ACTIONS', 'LSMS_RUN_NIGHTLY')}
    done = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '--collect-only', '-q',
                           '--run-nightly', '-m', 'nightly', *(f'tests/{name}' for name in sorted(NIGHTLY_TESTS))],
                          cwd=ROOT, env={**clean, 'PYTHONPATH': str(ROOT)}, capture_output=True, text=True, timeout=540)
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    counts = {}
    for text in collected(done):
        name = text.split('::', 1)[0].rsplit('/', 1)[1]
        counts[name] = counts.get(name, 0) + 1
    assert counts == NIGHTLY_TESTS
    # The same files under the default rule leave exactly those out.
    plain = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '--collect-only', '-q',
                            *(f'tests/{name}' for name in sorted(NIGHTLY_TESTS))],
                           cwd=ROOT, env={**clean, 'PYTHONPATH': str(ROOT)}, capture_output=True, text=True, timeout=540)
    assert plain.returncode == 0, plain.stdout[-3000:] + plain.stderr[-3000:]
    assert 'nightly-only: 102 tests deselected, not run and not counted as passed' in plain.stdout
    assert not any('nightly' in text.split('::', 1)[0] for text in collected(plain))


def nightly_forms(source):
    """Every way the source could mark a test ``nightly`` that is not a plain
    ``pytest.mark.nightly`` used as a decorator, in ``marks=`` or as
    ``pytestmark``: [(line, what)].  ``marker_names`` sees ``pytest.mark.X`` and
    nothing else, so every other spelling is refused here."""
    tree = ast.parse(source)
    parent = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}

    def is_mark(node):               # pytest.mark
        return (isinstance(node, ast.Attribute) and node.attr == 'mark' and isinstance(node.value, ast.Name)
                and node.value.id == 'pytest')

    def placed(node):                # decorator, marks=..., pytestmark = ...
        up = parent.get(node)
        while isinstance(up, (ast.List, ast.Tuple)):
            node, up = up, parent.get(up)
        if isinstance(up, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return node in up.decorator_list
        if isinstance(up, ast.keyword):
            return up.arg == 'marks'
        return (isinstance(up, ast.Assign) and len(up.targets) == 1 and isinstance(up.targets[0], ast.Name)
                and up.targets[0].id == 'pytestmark')

    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and (node.module or '').split('.')[0] in ('pytest', '_pytest'):
            found += [(node.lineno, f'from {node.module} import {alias.name}') for alias in node.names
                      if alias.name in ('mark', '*', 'MarkDecorator', 'Mark', 'MARK_GEN', 'param')]
        elif isinstance(node, ast.Import):
            found += [(node.lineno, f'import {alias.name} as {alias.asname}') for alias in node.names
                      if alias.name.split('.')[0] in ('pytest', '_pytest') and (alias.asname or 'pytest') != 'pytest']
        elif isinstance(node, ast.Attribute) and node.attr == 'nightly':
            if not is_mark(node.value):
                found.append((node.lineno, 'a .nightly that is not pytest.mark.nightly'))
            elif not placed(node):
                found.append((node.lineno, 'pytest.mark.nightly kept under another name'))
        elif is_mark(node) and not isinstance(parent.get(node), ast.Attribute):
            found.append((node.lineno, 'pytest.mark kept under another name'))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and re.search(r'\bnightly\b', node.value) \
                and not isinstance(parent.get(node), ast.Expr):
            found.append((node.lineno, 'the name in a string'))
    return sorted(set(found))


@pytest.mark.parametrize('source', [
    'from pytest import mark as _m\n@_m.nightly\ndef test_x(): pass\n',
    'from pytest import mark\n@mark.nightly\ndef test_x(): pass\n',
    'import pytest as pt\n@pt.mark.nightly\ndef test_x(): pass\n',
    'import pytest\nm = pytest.mark\n@m.nightly\ndef test_x(): pass\n',
    'import pytest\nNIGHT = pytest.mark.nightly\n@NIGHT\ndef test_x(): pass\n',
    'import pytest\n@getattr(pytest.mark, "nightly")\ndef test_x(): pass\n',
    'import pytest\n@getattr(pytest.mark, "night" "ly")\ndef test_x(): pass\n',
    'import pytest\ndef test_x(request): request.node.add_marker("nightly")\n',
    'from _pytest.mark import MARK_GEN\n@MARK_GEN.nightly\ndef test_x(): pass\n',
    'import pytest\nx = [pytest.param(1, id=pytest.mark.nightly)]\n',
])
def test_a_mark_in_any_other_form_is_found(source):
    assert nightly_forms(source), source


@pytest.mark.parametrize('source', [
    'import pytest\n@pytest.mark.nightly\ndef test_x(): pass\n',
    'import pytest\n@pytest.mark.nightly\nclass TestX:\n    def test_x(self): pass\n',
    'import pytest\nx = [pytest.param(1, marks=pytest.mark.nightly)]\n',
    'import pytest\nx = [pytest.param(1, marks=[pytest.mark.slow, pytest.mark.nightly])]\n',
    'import pytest\npytestmark = pytest.mark.nightly\n',
    'import pytest\npytestmark = [pytest.mark.requires_s3, pytest.mark.nightly]\n',
    'import pytest\n_data = pytest.mark.requires_s3\n"Runs nightly."\n',
])
def test_the_three_plain_forms_are_accepted(source):
    assert nightly_forms(source) == []


def test_every_mark_in_the_suite_is_in_a_plain_form():
    """So that ``marker_names``, and through it the pin above and the rule
    that a demotion gives its reason, see every mark there is."""
    odd = [f'{path.relative_to(ROOT)}:{line}: {what}' for path in _test_sources()
           for line, what in nightly_forms(path.read_text(encoding='utf-8'))
           if not (path.name in JOB_NAMES and what == 'the name in a string')]
    assert not odd, odd
    for name in JOB_NAMES:               # a string there names a job; nothing there can attach a mark by name
        text = (ROOT / 'tests' / name).read_text(encoding='utf-8')
        assert 'add_marker' not in text and 'getattr' not in text and 'pytestmark' not in text, name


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
