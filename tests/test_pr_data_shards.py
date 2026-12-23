"""The PR suite's split: whole, disjoint, deterministic, and proven by the gate.

Pure checks on invented suites; no data, credentials or network.
"""
from collections import deque
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import types

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import pr_data_shards as shards            # noqa: E402
from tests.test_gh932_pr_data_validation import _inline, _run_inline    # noqa: E402

FILES = sorted(str(path.relative_to(ROOT).as_posix()) for path in (ROOT / 'tests').rglob('test_*.py'))
MERGE = 'c' * 40


# ---------------------------------------------------------------- the plan

def test_the_plan_covers_every_file_once_and_ignores_input_order():
    config = shards.load_config()
    owner = shards.plan(FILES, 4, config)
    assert sorted(owner) == FILES and set(owner.values()) == {1, 2, 3, 4}
    shuffled = FILES + FILES[:5]
    random.Random(0).shuffle(shuffled)
    assert shards.plan(shuffled, 4, config) == owner


def test_a_new_file_is_assigned_without_touching_the_configuration():
    new = 'tests/test_written_tomorrow.py'
    assert shards.plan([*FILES, new], 4, shards.load_config())[new] in {1, 2, 3, 4}


def test_the_recorded_weights_balance_the_shards():
    config = shards.load_config()
    load = dict.fromkeys(range(1, 5), 0)
    for name, shard in shards.plan(FILES, 4, config).items():
        load[shard] += config['seconds'].get(name, config['default_seconds'])
    assert max(load.values()) <= 1.05 * min(load.values()), load


def test_files_listed_together_share_a_shard():
    config = shards.load_config()
    owner = shards.plan(FILES, 4, config)
    for group in config['together']:
        assert set(group) <= set(FILES), 'a renamed or deleted file is still listed'
        assert len({owner[name] for name in group}) == 1, group


# ------------------------------------------------- a real split, end to end

@pytest.fixture(scope='module')
def suite(tmp_path_factory):
    """Seven small files in a Git checkout, run whole and in four shards."""
    root = tmp_path_factory.mktemp('suite')
    (root / 'tests').mkdir()
    (root / 'scripts').mkdir()
    (root / '.github').mkdir()
    for name in ('scripts/pr_data_shards.py', 'scripts/private_ci_check.py', '.github/pr_data_shards.json'):
        (root / name).write_bytes((ROOT / name).read_bytes())
    for i in range(7):
        (root / f'tests/test_part{i}.py').write_text(
            'import pytest\n@pytest.mark.parametrize("x", ["private-%d"])\n'
            'def test_one(x): pass\ndef test_two(): pytest.skip("private reason")\n' % i
            + 'def test_more(): pass\n' * (i == 3))
    git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.com', '-C', str(root)]
    for args in (['init', '-q'], ['add', '-A'], ['commit', '-qm', 'suite']):
        subprocess.run([*git, *args], check=True, capture_output=True, timeout=30)
    head = subprocess.run([*git, 'rev-parse', 'HEAD'], check=True, capture_output=True,
                          text=True, timeout=30).stdout.strip()
    return root, head


def run_shard(root, shard, tmp_path, *extra, wrapper=('--public-shard-receipt',)):
    output = tmp_path / f'output{shard}'
    output.write_text('')
    env = dict(os.environ, PYTHONPATH=str(root), GITHUB_OUTPUT=str(output))
    for name in ('PYTEST_ADDOPTS', 'PYTEST_XDIST_WORKER', 'GITHUB_ACTIONS'):
        env.pop(name, None)
    run = subprocess.run(
        [sys.executable, 'scripts/private_ci_check.py', '--stage', 'data-tests', '--junit', 'r.xml',
         *wrapper, '--', sys.executable, '-m', 'pytest', '-p', 'scripts.pr_data_shards',
         '--data-shard', f'{shard}/4', '--data-shard-receipt={receipt}', '-n', '2',
         '--dist=loadfile', '--junitxml={junit}', *extra],
        cwd=root, env=env, capture_output=True, text=True, timeout=180)
    return run, output.read_text()


def test_four_real_shards_add_up_and_the_gate_accepts_them(suite, tmp_path):
    root, head = suite
    receipts = []
    for shard in range(1, 5):
        run, output = run_shard(root, shard, tmp_path)
        assert run.returncode == 0, run.stdout + run.stderr
        assert 'private' not in (run.stdout + run.stderr + output).replace('private-ci-check', '')
        assert output.startswith(f'receipt_{shard}=') and output.count('\n') == 1
        receipts.append(output.split('=', 1)[1].strip())
    records = [json.loads(receipt) for receipt in receipts]
    assert sorted(f for r in records for f in r['files']) == [f'tests/test_part{i}.py' for i in range(7)]
    assert {r['all_tests'] for r in records} == {15} and sum(r['tests'] for r in records) == 15
    gate = _inline('PR_DATA_SHARD_GATE')['require_shards']
    assert gate('success', 'validate', 'success', head, ['full'] * 4, receipts) == (
        '15 tests in 7 files, each in exactly one of 4 shards')


def test_a_failing_shard_keeps_its_status(suite, tmp_path):
    run, _ = run_shard(suite[0], 1, tmp_path, '--maxfail=1', '-W', 'error::NoSuchWarning')
    assert run.returncode != 0


def test_success_without_a_receipt_is_a_failure(tmp_path):
    env = dict(os.environ, GITHUB_OUTPUT=str(tmp_path / 'output'))
    run = subprocess.run(
        [sys.executable, str(ROOT / 'scripts/private_ci_check.py'), '--stage', 'data-tests', '--junit',
         'r.xml', '--public-shard-receipt', '--', sys.executable, '-c', 'pass', '{receipt}'],
        env=env, capture_output=True, text=True, timeout=60)
    assert run.returncode == 1 and 'shard receipt unavailable' in run.stdout
    assert not (tmp_path / 'output').exists()


def test_test_code_cannot_reach_the_published_step_output(tmp_path):
    env = dict(os.environ, GITHUB_OUTPUT=str(tmp_path / 'output'), GITHUB_STEP_SUMMARY=str(tmp_path / 'sum'))
    code = ('import os,sys; sys.exit(9 if any(k in os.environ for k in '
            '("GITHUB_OUTPUT","GITHUB_ENV","GITHUB_STEP_SUMMARY")) else 0)')
    run = subprocess.run(
        [sys.executable, str(ROOT / 'scripts/private_ci_check.py'), '--stage', 'data-tests', '--junit',
         'r.xml', '--public-shard-receipt', '--', sys.executable, '-c', code, '{receipt}'],
        env=env, capture_output=True, text=True, timeout=60)
    assert 'exit=1' in run.stdout       # the missing receipt, not the child's 9


# ------------------------------------------- what the wrapper will publish

def _wrapper():
    import importlib.util
    spec = importlib.util.spec_from_file_location('private_ci_check_shards', ROOT / 'scripts/private_ci_check.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _child(**changes):
    return {'shard': 1, 'shards': 4, 'files': ['tests/test_part0.py'], 'tests': 2, 'executed': 2,
            'all_files': 7, 'all_tests': 15, 'all_names': '0' * 64, **changes}


@pytest.mark.parametrize('changes', [
    {'files': ['tests/test_not_committed.py']}, {'files': ['tests/test_part0.py::test_one[private]']},
    {'files': ['../secret']}, {'files': [3]}, {'files': 'tests/test_part0.py'},
    {'files': ['tests/test_part1.py', 'tests/test_part0.py']}, {'files': ['tests/test_part0.py'] * 2},
    {'note': 'private'}, {'tests': '2'}, {'tests': True}, {'tests': 2.0}, {'all_tests': -1},
    {'all_tests': 10**9}, {'all_names': 'private'}, {'executed': 3},
])
def test_an_unexpected_receipt_is_never_published(suite, tmp_path, changes):
    root, head = suite
    path = tmp_path / 'receipt.json'
    wrapper, counts = _wrapper(), {'tests': 2}
    path.write_text(json.dumps(_child()))
    assert wrapper._shard_receipt(path, root, head, counts) == {'merge': head, **_child()}
    path.write_text(json.dumps(_child(**changes)))
    assert wrapper._shard_receipt(path, root, head, counts) is None
    assert wrapper._shard_receipt(tmp_path / 'absent', root, head, counts) is None


# ---------------------------------------------------------------- the gate

def _records():
    files = [['tests/test_a.py', 'tests/test_e.py'], ['tests/test_b.py'], ['tests/test_c.py'], ['tests/test_d.py']]
    names = hashlib.sha256('\n'.join(sorted(sum(files, []))).encode()).hexdigest()
    return [{'merge': MERGE, 'shard': k, 'shards': 4, 'tests': 10 * k, 'executed': 10 * k,
             'all_files': 5, 'all_tests': 100, 'all_names': names, 'files': files[k - 1]} for k in range(1, 5)]


def gate(classification='success', request='validate', result='success', routes=None, records=None):
    receipts = [json.dumps(r) if isinstance(r, dict) else r for r in (_records() if records is None else records)]
    return _inline('PR_DATA_SHARD_GATE')['require_shards'](
        classification, request, result, MERGE, ['full'] * 4 if routes is None else routes, receipts)


def test_the_gate_accepts_a_whole_suite_and_a_docs_only_run():
    assert gate() == '100 tests in 5 files, each in exactly one of 4 shards'
    assert gate(routes=['docs'] * 4, records=[''] * 4).startswith('docs-only')


@pytest.mark.parametrize('result', ['failure', 'cancelled', 'skipped', '', None, 'SUCCESS'])
def test_the_gate_refuses_any_other_upstream_result(result):
    for upstream in ('classification', 'result'):
        for route, records in ((['full'] * 4, None), (['docs'] * 4, [''] * 4)):
            with pytest.raises(ValueError):
                gate(**{upstream: result}, routes=route, records=records)
    with pytest.raises(ValueError):
        gate(request=result)


def _edit(k, **changes):
    records = _records()
    records[k].update(changes)
    return records


@pytest.mark.parametrize('routes,records', [
    (['full'] * 3, _records()[:3]),                             # a shard removed
    (['full'] * 3 + [None], [*_records()[:3], None]),           # a shard that said nothing
    (['full'] * 4, [*_records()[:3], '']),                      # no receipt
    (['full'] * 4, [*_records()[:3], _records()[0]]),           # one shard twice
    (['full', 'full', 'full', 'docs'], None),                   # legs disagree on the route
    (['docs'] * 4, None),                                       # tests under a docs route
    (['unknown'] * 4, None),
    (None, _edit(1, files=['tests/test_a.py'])),                # overlap
    (None, _edit(0, files=['tests/test_a.py'])),                # a file nobody ran
    (None, _edit(2, files=['tests/test_z.py'])),                # another file in its place
    (None, _edit(2, tests=29, executed=29)),                    # one test short
    (None, _edit(2, executed=29)),                              # selected, not executed
    (None, _edit(2, tests=0, executed=0)),
    (None, _edit(2, all_tests=101)),                            # different collections
    (None, _edit(2, merge='d' * 40)),
    (None, _edit(2, shards=5)),
])
def test_the_gate_refuses_an_incomplete_or_overlapping_suite(routes, records):
    with pytest.raises((ValueError, KeyError, TypeError)):
        gate(routes=routes, records=records)


@pytest.mark.parametrize('fault', [None, 'failure', 'missing'])
def test_the_gate_entrypoint_exit_status(tmp_path, fault):
    env = {'CLASSIFICATION_RESULT': 'success', 'REQUEST_MODE': 'validate', 'MERGE': MERGE,
           'SHARDS_RESULT': 'failure' if fault == 'failure' else 'success'}
    for k, record in enumerate(_records(), 1):
        env |= {f'ROUTE_{k}': 'full', f'RECEIPT_{k}': json.dumps(record)}
    if fault == 'missing':
        env['RECEIPT_4'] = ''       # what an unset job output renders as
    run = _run_inline('PR_DATA_SHARD_GATE', tmp_path, **env)
    assert (run.returncode == 0) == (fault is None), run.stderr
    assert run.stderr.startswith('PR data validation refused: ') == (fault is not None)


# ------------------------------------------- a dead worker must not stall it

class _Worker:
    """xdist's worker rule: the last queued test waits for more, or a shutdown."""

    def __init__(self, name):
        self.queue, self.shutting_down = deque(), False
        self.gateway = types.SimpleNamespace(id=name)

    def send_runtest_some(self, indices):
        self.queue.extend(indices)

    def shutdown(self):
        self.shutting_down = True

    def ready(self):
        return len(self.queue) > 1 or bool(self.queue and self.shutting_down)


def _simulate(make, seed, crashes):
    """True when the session ends having run every surviving test once."""
    from xdist.remote import Producer
    rng = random.Random(seed)
    tests = [f'tests/test_{i:02}.py::t{j}' for i in range(20) for j in range(rng.randint(1, 4))]
    config = types.SimpleNamespace(getvalue=lambda key: ['popen'] * 2 if key == 'tx' else None,
                                   option=types.SimpleNamespace(loadscopereorder=False))
    scheduler, workers, ran, dead = make(config, Producer('sim', enabled=False)), [], [], []
    killers = set(rng.sample(tests, crashes))

    def start():
        workers.append(_Worker(f'gw{len(workers) + len(dead)}'))
        scheduler.add_node(workers[-1])
        scheduler.add_node_collection(workers[-1], list(tests))

    start()
    start()
    scheduler.schedule()
    while True:
        if scheduler.tests_finished:
            for worker in workers:
                worker.shutdown()
        ready = [worker for worker in workers if worker.ready()]
        if not ready:
            return not scheduler.workqueue and sorted(ran + dead) == sorted(tests)
        worker = rng.choice(ready)
        index = worker.queue.popleft()
        if tests[index] in killers and tests[index] not in dead:
            workers.remove(worker)
            assert scheduler.remove_node(worker) == tests[index]
            dead.append(tests[index])
            start()
            scheduler.schedule()
        else:
            ran.append(tests[index])
            scheduler.mark_test_complete(worker, index)


@pytest.mark.parametrize('crashes', [0, 1, 3])
def test_a_dead_worker_neither_stalls_nor_repeats_the_session(crashes):
    pytest.importorskip('xdist')
    assert all(_simulate(shards._scheduler, seed, crashes) for seed in range(100))


def test_the_simulation_still_shows_the_xdist_defect():
    """If this fails, xdist fixed it: drop ``CrashSafeLoadFile``."""
    scheduler = pytest.importorskip('xdist.scheduler')
    assert not all(_simulate(scheduler.LoadFileScheduling, seed, 1) for seed in range(100))
