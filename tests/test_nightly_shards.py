"""The nightly run of the whole suite, as the four shards a pull request uses.

The serial nightly job was cancelled at its time limit on 34 of 35 nights, so
the nightly is now ``nightly-shard`` in ``.github/workflows/ci.yml``: the shard
plugin and plan of ``pr-data-validation.yml``, with ``--run-nightly``.  These
tests pin, on the workflow files as written and on an invented suite run
through the real root conftest, shard plugin and wrapper:

* there is one sharding: the night's pytest line is the pull request's line
  plus ``--run-nightly``, over the same matrix, steps and environment;
* every test marked ``nightly`` is collected by exactly one nightly shard;
* no pull-request shard collects a test marked ``nightly``;
* the nightly shards together collect what the old nightly did (plain pytest
  under a ``schedule`` event), each test once;
* one failing shard does not stop the others, and the verdict job runs anyway
  and refuses anything but four successes whose receipts add up, by the rule
  of the pull-request gate.

No data, credentials or network.
"""
from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import textwrap

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import pr_data_shards as shards                            # noqa: E402
from tests.test_gh932_pr_data_validation import _inline                 # noqa: E402
from tests.test_pr_data_shards import _checkout, _records, MERGE        # noqa: E402

CI = ROOT / '.github/workflows/ci.yml'
PR = ROOT / '.github/workflows/pr-data-validation.yml'
CRON = '41 10 * * *'
FLAG = '--run-nightly'


def _jobs(path):
    return yaml.load(path.read_text(encoding='utf-8'), Loader=yaml.BaseLoader)['jobs']


def _step(job, name):
    found = [step for step in job['steps'] if step.get('name') == name]
    assert len(found) == 1, name
    return found[0]


def _nightly_gate():
    text = CI.read_text(encoding='utf-8')
    body = text.split('# BEGIN_NIGHTLY_SHARD_GATE\n', 1)[1].split('# END_NIGHTLY_SHARD_GATE', 1)[0]
    lines = textwrap.dedent(body).strip().splitlines()
    assert lines[0] == "python3 -I -S -B - <<'PY'" and lines[-1] == 'PY'
    namespace = {'__name__': 'nightly_gate'}
    exec(compile('\n'.join(lines[1:-1]) + '\n', str(CI), 'exec'), namespace)     # noqa: S102
    return namespace['require_nightly']


# ------------------------------------------------------------------ the workflow as written

def test_the_night_uses_the_pull_requests_sharding_and_adds_one_flag():
    night, pull, serial = _jobs(CI)['nightly-shard'], _jobs(PR)['shard'], _jobs(CI)['data-tests']
    assert night['strategy']['matrix'] == pull['strategy']['matrix'] == {'shard': ['1', '2', '3', '4']}
    assert night['env'] == pull['env'] == serial['env']
    ours = _step(night, 'Run full test suite')['run'].split()
    theirs = _step(pull, 'Run full test suite')['run'].split()
    assert ours.count(FLAG) == 1 and FLAG not in theirs
    assert [word for word in ours if word != FLAG] == theirs
    # A pytest option, not the wrapper's: after the `--` that ends the wrapper's own.
    assert ours.index(FLAG) > ours.index('pytest') > ours.index('--')
    assert '-p scripts.pr_data_shards --data-shard ${{ matrix.shard }}/4' in ' '.join(ours)
    # No second plan, no marker selection, and the rule is not switched off.
    text = ' '.join(step.get('run', '') for step in night['steps'])
    assert ' -m ' not in text.replace('python -m ', '') and ' -k ' not in text and '--noconftest' not in text
    assert 'pr_data_shards.json' not in text


def test_the_night_keeps_every_step_of_the_serial_nightly():
    """Credentials, the open ``requires_s3`` gate, the Uganda prebuild and the
    shocks finalisation: what the serial job did besides running pytest."""
    night, serial = _jobs(CI)['nightly-shard'], _jobs(CI)['data-tests']
    assert night['steps'][1:-1] == serial['steps'][1:-1]
    assert [step.get('name', step.get('uses')) for step in night['steps'][1:-1]] == [
        'actions/setup-python@v5', 'Install Poetry', 'Install dependencies', 'Configure S3 read credentials',
        'Assert the requires_s3 gate is open', 'Build Uganda tables',
        'Finalize Uganda shocks cache for invariance']
    assert [step.get('name') for step in night['steps'] if 'secrets.' in str(step)] == [
        'Configure S3 read credentials']
    assert 'continue-on-error' not in str(night)


def test_all_four_shards_test_one_named_commit_of_development():
    jobs = _jobs(CI)
    ref, night = jobs['nightly-ref'], jobs['nightly-shard']
    # A scheduled run would otherwise test the default branch (master).
    assert ref['steps'][0]['with']['ref'] == "${{ github.event_name == 'schedule' && 'development' || '' }}"
    assert ref['outputs'] == {'sha': '${{ steps.head.outputs.sha }}'}
    assert 'git rev-parse HEAD' in ref['steps'][1]['run'] and ref['steps'][1]['id'] == 'head'
    assert night['needs'] == 'nightly-ref'
    # Not `development` four times, which can be four commits; not `github.sha`, which is master's at night.
    assert night['steps'][0] == {'uses': 'actions/checkout@v4',
                                 'with': {'ref': '${{ needs.nightly-ref.outputs.sha }}'}}
    verdict = _step(jobs['nightly'], 'Require every shard, and the whole collection')
    assert verdict['env']['COMMIT'] == '${{ needs.nightly-ref.outputs.sha }}'
    assert 'github.sha' not in str(night) + str(jobs['nightly'])


def test_a_failing_shard_stops_no_other_and_the_verdict_runs_anyway():
    jobs = _jobs(CI)
    night, verdict = jobs['nightly-shard'], jobs['nightly']
    assert night['strategy']['fail-fast'] == 'false'
    assert 'if' not in night                       # only its need can skip it
    assert verdict['needs'] == ['nightly-ref', 'nightly-shard']
    assert verdict['if'].startswith('${{ always() && (') and CRON in verdict['if']
    assert "github.event_name == 'workflow_dispatch'" in verdict['if']
    step = _step(verdict, 'Require every shard, and the whole collection')
    assert step['env'] == {
        'REF_RESULT': '${{ needs.nightly-ref.result }}', 'SHARDS_RESULT': '${{ needs.nightly-shard.result }}',
        'COMMIT': '${{ needs.nightly-ref.outputs.sha }}',
        **{f'RECEIPT_{k}': '${{ needs.nightly-shard.outputs.receipt_%d }}' % k for k in range(1, 5)}}
    assert night['outputs'] == {f'receipt_{k}': '${{ steps.tests.outputs.receipt_%d }}' % k for k in range(1, 5)}
    assert _step(night, 'Run full test suite')['id'] == 'tests'
    # The verdict has no checkout, secret or token permission.
    assert verdict['permissions'] == {} and len(verdict['steps']) == 1 and 'secrets.' not in str(verdict)
    assert 'continue-on-error' not in str(verdict)


def test_the_nightly_cron_and_a_manual_run_start_the_shards_and_nothing_else_does():
    jobs = _jobs(CI)
    start = jobs['nightly-ref']['if']
    assert start.split() == f"github.event_name == 'workflow_dispatch' || github.event.schedule == '{CRON}'".split()
    workflow = yaml.load(CI.read_text(encoding='utf-8'), Loader=yaml.BaseLoader)
    assert {'cron': CRON} in workflow['on']['schedule']
    # The serial job no longer runs at night, and a manual run starts it only when asked:
    # `gh workflow run ci.yml --ref BRANCH` rehearses the shards alone.
    assert 'schedule' not in jobs['data-tests']['if']
    assert jobs['data-tests']['if'].split()[:4] == [
        "(github.event_name", '==', "'workflow_dispatch'", '&&']
    assert jobs['data-tests']['if'].split()[4] == 'inputs.run_serial_data_tests)'
    assert 'workflow_dispatch' not in jobs['data-tests']['if'].split('inputs.run_serial_data_tests)', 1)[1]
    assert workflow['on']['workflow_dispatch']['inputs']['run_serial_data_tests']['default'] == 'false'
    assert workflow['on']['workflow_dispatch']['inputs']['run_serial_data_tests']['type'] == 'boolean'
    assert 'inputs.' not in start and all('inputs.' not in jobs[name].get('if', '')
                                          for name in ('nightly-shard', 'nightly'))
    for name, job in jobs.items():
        text = ' '.join(step.get('run', '') for step in job['steps'])
        assert (FLAG in text) == (name == 'nightly-shard'), name
        assert 'LSMS_RUN_NIGHTLY' not in str(job), name
    assert all(FLAG not in str(job) and 'LSMS_RUN_NIGHTLY' not in str(job) for job in _jobs(PR).values())


@pytest.mark.parametrize('path', sorted((ROOT / '.github/workflows').glob('*.y*ml')), ids=lambda path: path.name)
def test_no_workflow_file_opens_the_rule_from_its_environment(path):
    """``env:`` at the top of a workflow reaches every job of it, the
    pull-request shards and ``unit`` included, and a job-by-job reading of the
    steps does not see it.  So the whole text of every workflow file, comments
    included, is free of the variable, and sets no event name; the one way a
    workflow runs the marked tests is the flag on the ``nightly-shard`` line."""
    text = path.read_text(encoding='utf-8')
    assert 'LSMS_RUN_NIGHTLY' not in text
    assert 'RUN_NIGHTLY' not in text.upper().replace('--RUN-NIGHTLY', '')
    assert not re.search(r'GITHUB_EVENT_NAME\s*[:=]', text)            # read, in one place; never set
    code = '\n'.join(line for line in text.splitlines() if not line.lstrip().startswith('#'))
    assert code.count('--run-nightly') == (1 if path.name == 'ci.yml' else 0)
    assert 'PYTEST_ADDOPTS' not in text and 'addopts' not in text


def test_each_shard_has_room_and_a_hang_does_not_run_to_githubs_limit():
    """A pull-request shard took at most 113 minutes in the 17 successful runs
    of 2026-12-31 and 2027-01-01 (68 shards), before any test was marked, so
    those shards ran what a nightly shard runs."""
    night, pull = _jobs(CI)['nightly-shard'], _jobs(PR)['shard']
    limit, slowest_seen, github = int(night['timeout-minutes']), 113, 360
    assert limit == 210 and int(pull['timeout-minutes']) <= limit
    assert limit >= 1.5 * slowest_seen and github - limit >= 120
    prebuild = [int(step['timeout-minutes']) for step in night['steps']
                if '--stage data-prebuild' in step.get('run', '')]
    assert prebuild == [30, 15] and limit - sum(prebuild) >= slowest_seen
    assert int(_jobs(CI)['nightly']['timeout-minutes']) == 10
    assert int(_jobs(CI)['nightly-ref']['timeout-minutes']) == 5


# ------------------------------------------------------------------ the tests in the repository

def _marks(node):
    return {ast.unparse(d) for d in getattr(node, 'decorator_list', ())}


def _has_a_test_not_marked(tree):
    """A test function or class of the module that no ``nightly`` decorator covers."""
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, 'id', '') == 'pytestmark' for t in node.targets):
            if 'nightly' in ast.unparse(node.value):
                return False
    for node in tree.body:
        named = (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith('test')
                 or isinstance(node, ast.ClassDef) and node.name.startswith('Test'))
        if named and not any(mark.endswith('mark.nightly') for mark in _marks(node)):
            return True
    return False


def test_every_file_with_a_marked_test_belongs_to_one_nightly_shard():
    """The plan is a function of the set of test files, and gives every file a
    shard.  While every file with a marked test also has one that is not, both
    routes collect the same files, and shard K of the night owns the files shard
    K of a pull request owns, plus their marked tests.  That is so today (no
    file is nightly-only) and is not a rule: a nightly-only file runs in exactly
    one nightly shard all the same (the invented suite below has one), and only
    the two plans would differ.  This test says which case holds."""
    marked, only = [], []
    for path in sorted((ROOT / 'tests').rglob('test_*.py')):
        text = path.read_text(encoding='utf-8')
        if 'mark.nightly' not in text or path.name in ('test_nightly_only_rule.py', Path(__file__).name):
            continue
        marked.append(path.name)
        if not _has_a_test_not_marked(ast.parse(text)):
            only.append(path.name)
    assert len(marked) == 26            # tests/test_nightly_only_rule.py pins the tests in each
    files = sorted(path.relative_to(ROOT).as_posix() for path in (ROOT / 'tests').rglob('test_*.py'))
    config = shards.load_config()
    night = shards.plan(files, 4, config)
    assert all(night['tests/' + name] in {1, 2, 3, 4} for name in marked)
    # A pull request does not collect a nightly-only file; every other file keeps its shard
    # exactly when there is none.  With some, the plans may differ and each is still whole.
    pull = shards.plan([name for name in files if name[len('tests/'):] not in only], 4, config)
    if not only:
        assert pull == night
    assert set(pull) == set(files) - {'tests/' + name for name in only}


# ------------------------------------------------------------------ an invented suite, really run

MIXED = '''import pytest
def test_plain(): pass
@pytest.mark.nightly
def test_night(): pass
@pytest.mark.nightly
class TestHeld:
    def test_one(self): pass
    def test_two(self): pass
@pytest.mark.parametrize('x', [1, pytest.param(2, marks=pytest.mark.nightly)])
def test_param(x): pass
'''
ALL_NIGHT = 'import pytest\npytestmark = pytest.mark.nightly\ndef test_a(): pass\ndef test_b(): pass\n'
MARKED = sorted(['tests/test_mixed.py::test_night', 'tests/test_mixed.py::TestHeld::test_one',
                 'tests/test_mixed.py::TestHeld::test_two', 'tests/test_mixed.py::test_param[2]',
                 'tests/test_mixed1.py::test_night', 'tests/test_mixed1.py::TestHeld::test_one',
                 'tests/test_mixed1.py::TestHeld::test_two', 'tests/test_mixed1.py::test_param[2]',
                 'tests/test_only_at_night.py::test_a', 'tests/test_only_at_night.py::test_b'])


@pytest.fixture(scope='module')
def suite(tmp_path_factory):
    """Seven plain files, two with marked and unmarked tests, and one whose
    tests are all marked, under the REAL root conftest, plugin and wrapper."""
    return _checkout(tmp_path_factory.mktemp('night'), {
        'conftest.py': (ROOT / 'conftest.py').read_text(encoding='utf-8'),
        'tests/test_mixed.py': MIXED, 'tests/test_mixed1.py': MIXED, 'tests/test_only_at_night.py': ALL_NIGHT})


def _environment(root, **extra):
    clean = {k: v for k, v in os.environ.items()
             if k not in ('PYTEST_ADDOPTS', 'PYTEST_XDIST_WORKER', 'PYTEST_XDIST_WORKER_COUNT', 'PYTEST_CURRENT_TEST',
                          'GITHUB_EVENT_NAME', 'GITHUB_ACTIONS', 'GITHUB_OUTPUT', 'LSMS_RUN_NIGHTLY')}
    return {**clean, 'PYTHONPATH': str(root), **extra}


def _collect(root, *args, **env):
    done = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '--rootdir', str(root),
                           '--collect-only', '-q', *args], cwd=root, env=_environment(root, **env),
                          capture_output=True, text=True, timeout=300)
    assert done.returncode in (0, 5), done.stdout + done.stderr      # 5: a shard that owns nothing here
    return sorted(text for text in done.stdout.splitlines() if text.startswith('tests/'))


@pytest.fixture(scope='module')
def collections(suite):
    root, _ = suite
    plugin = lambda k: ('-p', 'scripts.pr_data_shards', '--data-shard', f'{k}/4')      # noqa: E731
    return {'old nightly': _collect(root, GITHUB_EVENT_NAME='schedule'),    # the serial job on the cron
            'pull request': _collect(root),
            'night': [_collect(root, *plugin(k), FLAG) for k in range(1, 5)],
            'pull': [_collect(root, *plugin(k)) for k in range(1, 5)]}


def test_the_marked_tests_are_what_the_old_nightly_ran_beyond_a_pull_request(collections):
    old, pull = collections['old nightly'], collections['pull request']
    assert sorted(set(old) - set(pull)) == MARKED and set(pull) < set(old)
    assert len(old) == len(set(old)) == len(pull) + len(MARKED)


def test_every_marked_test_is_collected_by_exactly_one_nightly_shard(collections):
    for name in MARKED:
        assert sum(name in shard for shard in collections['night']) == 1, name
    # Not all in one place: the marked tests go with their files.
    assert sum(any(name in shard for name in MARKED) for shard in collections['night']) >= 2


def test_no_pull_request_shard_collects_a_marked_test(collections):
    for shard in collections['pull']:
        assert not set(shard) & set(MARKED)
    assert sorted(sum(collections['pull'], [])) == collections['pull request']


def test_the_nightly_shards_together_collect_what_the_old_nightly_did_each_test_once(collections):
    together = sorted(sum(collections['night'], []))
    assert together == collections['old nightly']          # equal as lists: nothing missing, nothing twice
    assert all(collections['night'])                       # four shards, four shares


def test_a_file_both_routes_collect_is_in_the_same_shard_when_the_file_sets_agree(collections, suite):
    """Without the nightly-only file the two routes see one set of files, and so one plan."""
    root, _ = suite
    config = json.loads((root / '.github/pr_data_shards.json').read_text())
    files = {name.split('::')[0] for name in collections['pull request']}
    assert {name.split('::')[0] for name in collections['old nightly']} == files | {'tests/test_only_at_night.py'}
    owner = shards.plan(files, 4, config)
    for k, shard in enumerate(collections['pull'], 1):
        assert {name.split('::')[0] for name in shard} == {name for name in files if owner[name] == k}


def _line(path, job, **replace):
    """The job's pytest step as the runner would execute it here."""
    text = _step(_jobs(path)[job], 'Run full test suite')['run']
    text = text.replace('${{ matrix.shard }}', '{shard}')
    words = shlex.split(text)
    assert words[:2] == ['python', 'scripts/private_ci_check.py']
    at = words.index('poetry')
    assert words[at:at + 3] == ['poetry', 'run', 'pytest']
    return [sys.executable, *words[1:at], sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', *words[at + 3:]]


def _run_route(root, path, job, tmp_path):
    receipts, lines = [], []
    for shard in range(1, 5):
        output = tmp_path / f'{job}-output{shard}'
        output.write_text('')
        command = [word.replace('{shard}', str(shard)) for word in _line(path, job)]
        done = subprocess.run(command, cwd=root, env=_environment(root, GITHUB_OUTPUT=str(output)),
                              capture_output=True, text=True, timeout=600)
        assert done.returncode == 0, done.stdout + done.stderr
        text = output.read_text()
        assert text.startswith(f'receipt_{shard}=') and text.count('\n') == 1
        receipts.append(text.split('=', 1)[1].strip())
        lines.append(done.stdout)
    return receipts, lines


def test_the_two_workflow_lines_really_run_and_the_verdict_adds_the_night_up(suite, collections, tmp_path):
    """Each route's pytest step, word for word from its workflow file, through
    the wrapper, four times.  The night runs every test; a pull request runs
    every test but the marked ones; each verdict accepts its own four receipts."""
    root, head = suite
    night, _ = _run_route(root, CI, 'nightly-shard', tmp_path)
    pull, _ = _run_route(root, PR, 'shard', tmp_path)
    everything, unmarked = len(collections['old nightly']), len(collections['pull request'])
    records = [json.loads(receipt) for receipt in night]
    assert sum(r['tests'] for r in records) == sum(r['executed'] for r in records) == everything
    assert {r['all_tests'] for r in records} == {everything} and {r['merge'] for r in records} == {head}
    assert sorted(name for r in records for name in r['files']) == sorted(
        {name.split('::')[0] for name in collections['old nightly']})
    assert {r['all_tests'] for r in map(json.loads, pull)} == {unmarked}
    assert sum(r['executed'] for r in map(json.loads, pull)) == unmarked == everything - len(MARKED)
    message = _nightly_gate()('success', 'success', head, night)
    assert message.startswith(f'{everything} tests in 10 files, each in exactly one of 4 shards; ')
    assert _inline('PR_DATA_SHARD_GATE')['require_shards'](
        'success', 'validate', 'success', head, ['full'] * 4, pull).startswith(f'{unmarked} tests in 9 files, ')
    # A night that left the marked tests out is a different collection: its
    # receipts do not pass for the night's, shard by shard.
    with pytest.raises(ValueError, match='collected different suites'):
        _nightly_gate()('success', 'success', head, [night[0], *pull[1:]])
    # Each receipt counts what its route left out, and the night's verdict reads it.
    assert {r['nightly_deselected'] for r in records} == {0}
    assert {r['nightly_deselected'] for r in map(json.loads, pull)} == {len(MARKED)}
    assert {r['nightly_marked'] for r in [*records, *map(json.loads, pull)]} == {len(MARKED)}
    with pytest.raises(ValueError, match=f'Shard 1 left out {len(MARKED)} tests marked nightly'):
        _nightly_gate()('success', 'success', head, pull)


# ------------------------------------------------------------------ the verdict

def _night(result='success', records=None, named='success', commit=MERGE):
    # A nightly shard's receipt says that it left no marked test out; the shared cases do not carry the key.
    receipts = [json.dumps({'nightly_deselected': 0, **r}) if isinstance(r, dict) else r
                for r in (_records() if records is None else records)]
    return _nightly_gate()(named, result, commit, receipts)


def _pull(result='success', records=None):
    receipts = [json.dumps(r) if isinstance(r, dict) else r for r in (_records() if records is None else records)]
    return _inline('PR_DATA_SHARD_GATE')['require_shards'](
        'success', 'validate', result, MERGE, ['full'] * 4, receipts)


def _answer(call, **how):
    try:
        return call(**how)
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        return type(error).__name__, str(error)


def _changed(index, **fields):
    records = _records()
    records[index] = {**records[index], **fields}
    return records


CASES = {
    'whole': {},
    'failure': {'result': 'failure'}, 'cancelled': {'result': 'cancelled'}, 'skipped': {'result': 'skipped'},
    'timed-out-is-cancelled-or-failure': {'result': 'timed_out'}, 'missing': {'result': ''}, 'none': {'result': None},
    'three-receipts': {'records': _records()[:3]}, 'empty-receipt': {'records': [*_records()[:3], '']},
    'no-receipt': {'records': [*_records()[:3], None]}, 'not-json': {'records': [*_records()[:3], '{']},
    'other-commit': {'records': _changed(1, merge='d' * 40)},
    'other-shard': {'records': _changed(1, shard=3)}, 'of-five': {'records': _changed(2, shards=5)},
    'ran-fewer': {'records': _changed(0, executed=9)}, 'ran-none': {'records': _changed(0, tests=0, executed=0)},
    'another-suite': {'records': _changed(3, all_tests=101)},
    'file-twice': {'records': _changed(1, files=['tests/test_a.py'])},
    'file-missing': {'records': _changed(0, files=['tests/test_a.py'])},
    'different-collection-skips': {'records': _changed(2, collection_skips=[])},
    'skipped-file-also-run': {'records': [{**r, 'collection_skips': ['tests/test_b.py']} for r in _records()]},
    'tests-do-not-add-up': {'records': [{**r, 'all_tests': 99} for r in _records()]},
    'missing-key': {'records': [{k: v for k, v in r.items() if k != 'skips'} for r in _records()]},
}


@pytest.mark.parametrize('case', CASES)
def test_the_nightly_verdict_is_the_full_route_of_the_pull_request_gate(case):
    """One rule, twice written: on the same four receipts the two say the same
    thing, the same message or the same refusal."""
    assert _answer(_night, **CASES[case]) == _answer(_pull, **CASES[case])
    if case != 'whole':
        assert isinstance(_answer(_night, **CASES[case]), tuple)


def test_the_nightly_verdict_accepts_a_whole_night():
    assert _night() == ('100 tests in 5 files, each in exactly one of 4 shards; '
                        '10 tests skipped, as declared, in 4 files, and 8 by a mark; '
                        '1 files skipped at collection, not run: tests/test_plot.py')


@pytest.mark.parametrize('left', [1, 102, None, '0', True, 'absent'])
def test_the_nightly_verdict_refuses_a_shard_that_left_marked_tests_out(left):
    """What the night has and the pull-request gate has not: a receipt that
    counts deselected nightly tests, or does not say, is not a night."""
    records = [{'nightly_deselected': 0, **r} for r in _records()]
    if left == 'absent':
        del records[2]['nightly_deselected']
    else:
        records[2]['nightly_deselected'] = left
    answer = _answer(_nightly_gate(), named='success', result='success', commit=MERGE,
                     receipts=[json.dumps(r) for r in records])
    assert isinstance(answer, tuple), answer
    if left != 'absent':
        assert answer == ('ValueError', f'Shard 3 left out {left} tests marked nightly')
    assert _answer(_pull, records=records) == _answer(_pull)          # the pull-request gate does not read it


@pytest.mark.parametrize('how', [
    {'named': 'failure'}, {'named': 'skipped'}, {'named': None}, {'commit': ''}, {'commit': None},
    {'commit': 'development'}, {'commit': MERGE[:39]}, {'commit': MERGE.upper()}])
def test_the_nightly_verdict_needs_the_commit_the_shards_were_given(how):
    with pytest.raises(ValueError, match='No commit was named'):
        _night(**how)


def test_the_verdict_step_fails_the_job_in_one_public_line(tmp_path):
    text = CI.read_text(encoding='utf-8')
    body = text.split('# BEGIN_NIGHTLY_SHARD_GATE\n', 1)[1].split('# END_NIGHTLY_SHARD_GATE', 1)[0]
    source = '\n'.join(textwrap.dedent(body).strip().splitlines()[1:-1]) + '\n'

    def step(**env):
        return subprocess.run([sys.executable, '-I', '-S', '-B', '-'], input=source, env=env, cwd=tmp_path,
                              capture_output=True, text=True, timeout=60)

    whole = {'REF_RESULT': 'success', 'SHARDS_RESULT': 'success', 'COMMIT': MERGE,
             **{f'RECEIPT_{k}': json.dumps({'nightly_deselected': 0, **r}) for k, r in enumerate(_records(), 1)}}
    done = step(**whole)
    assert done.returncode == 0 and done.stdout.startswith(
        f'Nightly data tests complete, commit {MERGE}, tests marked nightly included: 100 tests in 5 files')
    for broken in ({**whole, 'SHARDS_RESULT': 'failure'}, {**whole, 'RECEIPT_3': ''}, {}):
        done = step(**broken)
        assert done.returncode == 1 and done.stderr.startswith('Nightly data tests refused: ')
        assert done.stdout == '' and done.stderr.count('\n') == 1
