"""The PR suite's split: whole, disjoint, deterministic, and proven by the gate.

Pure checks on invented suites; no data, credentials or network.
"""
from collections import deque
import hashlib
import json
import os
from pathlib import Path
import random
import re
import shutil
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
    load, built = dict.fromkeys(range(1, 5), 0), set()
    for name, shard in shards.plan(FILES, 4, config).items():
        load[shard] += config['seconds'].get(name, config['default_seconds'])
        built |= {(shard, need) for need in config['builds'].get(name, ())}
    for shard, need in built:
        load[shard] += config['build_seconds'][need]
    assert max(load.values()) <= 1.05 * min(load.values()), load


def test_files_listed_together_share_a_shard():
    config = shards.load_config()
    owner = shards.plan(FILES, 4, config)
    for group in config['together']:
        assert set(group) <= set(FILES), 'a renamed or deleted file is still listed'
        assert len({owner[name] for name in group}) == 1, group
    # The shipped list may be empty, so also show that a group is kept together.
    group = [name for shard in (1, 2, 3, 4) for name in [f for f in FILES if owner[f] == shard][:2]]
    owner = shards.plan(FILES, 4, {**config, 'together': [group]})
    assert len({owner[name] for name in group}) == 1 and sorted(owner) == FILES


# ------------------------------------------------- a real split, end to end

def _checkout(root, extra, commit=True):
    """Seven small files plus ``extra`` ``{path: text}``, committed in Git."""
    root.mkdir(exist_ok=True)
    (root / 'tests').mkdir()
    (root / 'scripts').mkdir()
    (root / '.github').mkdir()
    for name in ('scripts/pr_data_shards.py', 'scripts/private_ci_check.py'):
        (root / name).write_bytes((ROOT / name).read_bytes())
    allowed = {f'tests/test_part{i}.py': {'most': 1, 'why': 'test_two'} for i in range(7)}
    (root / '.github/pr_data_shards.json').write_text(json.dumps(
        {**shards.load_config(), 'together': [], 'builds': {}, 'build_seconds': {}, 'skips': allowed}))
    for i in range(7):
        (root / f'tests/test_part{i}.py').write_text(
            'import pytest\n@pytest.mark.parametrize("x", ["private-%d"])\n'
            'def test_one(x): pass\ndef test_two(): pytest.skip("private reason")\n' % i
            + 'def test_more(): pass\n' * (i == 3))
    return _commit(root, extra) if commit else (root, None)


def _commit(root, extra):
    for name, text in extra.items():
        (root / name).write_text(text)
    git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.com', '-C', str(root)]
    for args in (['init', '-q'], ['add', '-A'], ['commit', '-qm', 'suite']):
        subprocess.run([*git, *args], check=True, capture_output=True, timeout=30)
    head = subprocess.run([*git, 'rev-parse', 'HEAD'], check=True, capture_output=True,
                          text=True, timeout=30).stdout.strip()
    return root, head


SKIPPED = 'tests/test_needs_plotting.py'
MODULE_SKIP = 'import pytest\npytest.importorskip("no_such_private_package")\ndef test_never(): pass\n'


@pytest.fixture(scope='module')
def suite(tmp_path_factory):
    """Seven files that run and one that skips itself at collection, as
    ``tests/test_visualizations.py`` does where matplotlib is missing."""
    return _checkout(tmp_path_factory.mktemp('suite'), {SKIPPED: MODULE_SKIP})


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
        assert f'shard file skipped at collection, not run: {SKIPPED}\n' in run.stdout
        # JUnit counts the skipped file as a case; the receipt does not.
        record = json.loads(receipts[-1])
        assert f'junit tests={record["executed"] + 1} ' in run.stdout
        assert record['skips'] == {name: [1, 2 + (name == 'tests/test_part3.py')] for name in record['files']}
        assert record['collection_skips'] == [SKIPPED] and SKIPPED not in record['files']
    records = [json.loads(receipt) for receipt in receipts]
    assert sorted(f for r in records for f in r['files']) == [f'tests/test_part{i}.py' for i in range(7)]
    assert {r['all_tests'] for r in records} == {15} and sum(r['tests'] for r in records) == 15
    gate = _inline('PR_DATA_SHARD_GATE')['require_shards']
    assert gate('success', 'validate', 'success', head, ['full'] * 4, receipts) == (
        '15 tests in 7 files, each in exactly one of 4 shards; '
        f'7 tests skipped, as declared, in 7 files, and 0 by a mark; 1 files skipped at collection, not run: {SKIPPED}')


def _dies_once(when):
    return ('import os\n'
            f'def {when}:\n'
            '    if os.environ.get("PYTEST_XDIST_WORKER") == "gw0": os._exit(3)\n')


SAME_SKIP = 'from skipper import leave\nleave()\n'


@pytest.mark.parametrize('extra', [
    pytest.param({'tests/test_broken.py': 'raise RuntimeError("private")\n'}, id='collection-error'),
    pytest.param({'conftest.py': _dies_once('pytest_runtest_call(item)')}, id='worker-dies-in-a-test'),
    # xdist reports two skips raised on one line of a helper as one.
    pytest.param({'skipper.py': 'import pytest\ndef leave(): pytest.skip("x", allow_module_level=True)\n',
                  'tests/test_s1.py': SAME_SKIP, 'tests/test_s2.py': SAME_SKIP}, id='two-skips-seen-as-one'),
    pytest.param({'conftest.py': 'import os, pytest\ndef pytest_ignore_collect(collection_path):\n'
                                 '    if os.environ.get("PYTEST_XDIST_WORKER") == "gw0" and '
                                 'collection_path.name == "test_part6.py": return True\n'},
                 id='workers-disagree-on-a-file-of-another-shard'),
])
def test_a_run_that_does_not_add_up_fails(tmp_path, extra):
    root, _ = _checkout(tmp_path / 'suite', extra)
    run, output = run_shard(root, 1, tmp_path)
    assert run.returncode != 0, run.stdout
    assert not output and 'private"' not in run.stdout


def test_duplicate_node_ids_reach_the_gate_as_tests_not_run(tmp_path):
    """xdist runs two equal ids once; the gate refuses ``executed < tests``."""
    root, _ = _checkout(tmp_path / 'suite', {
        'conftest.py': 'import pytest\n@pytest.hookimpl(wrapper=True)\n'
                       'def pytest_collection_modifyitems(items):\n    items += list(items)\n    return (yield)\n'})
    record = json.loads(run_shard(root, 1, tmp_path)[1].split('=', 1)[1])
    assert record['tests'] == 2 * record['executed'] > 0
    with pytest.raises(ValueError, match='Shard 3 ran'):
        gate(records=_edit(2, tests=2 * _records()[2]['tests']))


def test_a_real_session_uses_the_crash_safe_scheduler(tmp_path):
    root, _ = _checkout(tmp_path / 'suite', {
        'conftest.py': 'import pathlib, pytest\n@pytest.hookimpl(wrapper=True, optionalhook=True)\n'
                       'def pytest_xdist_make_scheduler(config, log):\n    made = yield\n'
                       '    pathlib.Path("scheduler").write_text(type(made).__name__)\n    return made\n'})
    assert run_shard(root, 1, tmp_path)[0].returncode == 0
    assert (root / 'scheduler').read_text() == 'CrashSafeLoadFile'


def test_a_worker_that_dies_while_collecting_loses_nothing(tmp_path):
    root, _ = _checkout(tmp_path / 'suite', {'conftest.py': _dies_once('pytest_collection_finish(session)')})
    run, output = run_shard(root, 1, tmp_path)
    if run.returncode == 0:         # xdist replaced it
        record = json.loads(output.split('=', 1)[1])
        assert record['executed'] == record['tests'] > 0 and record['all_tests'] == 15
    else:
        assert not output


WARM = 'tests/test_part0.py'      # the plan gives it to shard 1
READER = ('import os, pathlib, pytest\n'
          'table = pathlib.Path(os.environ["TOY_ROOT"], "Mali/var/sample.parquet")\n'
          'def test_reads():\n    if not table.exists(): pytest.skip("MESSAGE")\n')
LIBRARY = {     # just enough of the API for the plugin to build through
    'lsms_library/__init__.py':
        '''import os, pathlib, signal, time
import pandas as pd
root = pathlib.Path(os.environ["TOY_ROOT"])
class Country:
    def __init__(self, name): self.name = name
    def sample(self):
        how = os.environ.get("TOY_BUILD")
        with open(root / "calls", "a") as f: f.write("called\\n")
        time.sleep(60 if how == "hangs" else 2 if how == "slow" else 0)
        if how == "raises": raise OSError("private reason")
        if how == "is killed": os.kill(os.getpid(), signal.SIGKILL)
        if how == "writes nothing": return
        path = root / self.name / "var/sample.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"x": [] if how == "writes no rows" else [1]}).to_parquet(path)
''',
    'lsms_library/paths.py': 'from lsms_library import root\ndef data_root(): return root\n'
                             'def countries_root(): return root\n'}


def _reader_suite(tmp_path, message='not warm', files=(WARM,), **config):
    root, _ = _checkout(tmp_path / 'suite', {}, commit=False)
    path = root / '.github/pr_data_shards.json'
    full = json.loads(path.read_text())
    for name in files:
        full['skips'].pop(name, None)
    path.write_text(json.dumps({**full, **config}))
    (root / 'lsms_library').mkdir()
    return _commit(root, {**LIBRARY, **{name: READER.replace('MESSAGE', message) for name in files}})[0]


def test_a_declared_table_is_built_once_before_its_readers_run(tmp_path, monkeypatch):
    (tmp_path / 'data').mkdir()
    monkeypatch.setenv('TOY_ROOT', str(tmp_path / 'data'))
    monkeypatch.setenv('TOY_BUILD', 'slow')     # so that the workers do meet at the lock
    readers = [WARM, 'tests/test_part4.py', 'tests/test_part5.py']      # on both workers of one shard
    root = _reader_suite(tmp_path, files=readers, together=[readers], build_seconds={'Mali/sample': 1},
                         builds={name: ['Mali/sample'] for name in readers})
    run, output = run_shard(root, 1, tmp_path)
    assert run.returncode == 0, run.stdout
    record = json.loads(output.split('=', 1)[1])
    assert set(readers) <= set(record['files']) and not set(readers) & set(record['skips'])
    assert (tmp_path / 'data/calls').read_text() == 'called\n'


@pytest.mark.parametrize('how', ['raises', 'is killed', 'writes nothing', 'writes no rows', 'hangs'])
def test_a_failed_build_fails_the_shard_even_if_the_skip_is_allowed(tmp_path, monkeypatch, how):
    (tmp_path / 'data').mkdir()
    monkeypatch.setenv('TOY_ROOT', str(tmp_path / 'data'))
    allowed = {f'tests/test_part{i}.py': {'most': 1, 'why': 'spare'} for i in range(7)}
    root = _reader_suite(tmp_path, build_seconds={'Mali/sample': 1}, builds={WARM: ['Mali/sample']}, skips=allowed)
    run, output = run_shard(root, 1, tmp_path)
    assert run.returncode == 0 and output, run.stdout       # the same suite, with a good build
    shutil.rmtree(tmp_path / 'data')
    (tmp_path / 'data').mkdir()
    monkeypatch.setenv('TOY_BUILD', how)
    if how == 'hangs':
        plugin = root / 'scripts/pr_data_shards.py'
        text = plugin.read_text()
        assert text.count('BUILD_LIMIT = 1800 ') == 1
        plugin.write_text(text.replace('BUILD_LIMIT = 1800 ', 'BUILD_LIMIT = 5 '))
    run, output = run_shard(root, 1, tmp_path)
    assert run.returncode == 1 and not output
    assert 'shard receipt unavailable: build failed: Mali/sample\n' in run.stdout
    assert 'private reason' not in run.stdout + run.stderr


def test_only_a_declared_build_is_named(tmp_path):
    root = _reader_suite(tmp_path, builds={WARM: ['Mali/sample']})
    head = _wrapper()._source_head(root)
    path, seen = tmp_path / 'receipt.json', ({'tests': 3}, [], 1)
    for failed, reason in ((['Mali/sample'], 'build failed: Mali/sample'), (['Mali/private'], 'malformed'),
                           ('Mali/sample', 'malformed'), ([['Mali/sample']], 'malformed'), (['Mali/sample'] * 2, 'malformed')):
        path.write_text(json.dumps(_child(collection_skips=[], failed_builds=failed)))
        assert _wrapper()._shard_receipt(path, root, head, *seen) == reason


def test_a_finished_build_is_repeated_if_its_table_is_gone(tmp_path, monkeypatch):
    (tmp_path / 'data').mkdir()
    monkeypatch.setenv('TOY_ROOT', str(tmp_path / 'data'))
    root = _reader_suite(tmp_path)
    for calls in (1, 1, 2):
        subprocess.run([sys.executable, '-m', 'scripts.pr_data_shards', '--build', 'Mali/sample'], cwd=root,
                       env=dict(os.environ, PYTHONPATH=str(root)), check=True, capture_output=True, timeout=60)
        assert (tmp_path / 'data/calls').read_text() == 'called\n' * calls
        if (tmp_path / 'data/seen').exists():
            (tmp_path / 'data/Mali/var/sample.parquet').unlink(missing_ok=True)
        (tmp_path / 'data/seen').touch()


@pytest.mark.parametrize('message', ['not warm', 'worded in some new way'])
def test_a_skip_nobody_declared_fails_the_shard(tmp_path, monkeypatch, message):
    """A table dropped from ``builds``, or a new file that needs one."""
    (tmp_path / 'data').mkdir()
    monkeypatch.setenv('TOY_ROOT', str(tmp_path / 'data'))
    run, output = run_shard(_reader_suite(tmp_path, message), 1, tmp_path)
    assert run.returncode == 1 and not output
    assert 'shard receipt unavailable: undeclared skips, see .github/pr_data_shards.json\n' in run.stdout
    assert (f'shard file {WARM} skipped 1 of 1 tests while running, 0 allowed. If it needs a table, add that to '
            '"builds" in .github/pr_data_shards.json; if the skip is intended, put this under "skips" there: '
            f'"{WARM}": {{"most": 1, "why": "the reason"}}\n') in run.stdout
    assert message not in run.stdout


def test_only_a_skip_decided_during_the_run_needs_an_entry(tmp_path):
    """The marks are settled at import; a fixture's skip and a string condition are not."""
    root, _ = _checkout(tmp_path / 'suite', {WARM: '''import pytest
@pytest.fixture
def table(): pytest.skip('not warm')
@pytest.mark.skip(reason='x')
def test_mark(): pass
@pytest.mark.skipif(True, reason='x')
def test_true(): pass
@pytest.mark.skipif(condition=1, reason='x')
def test_keyword(): pass
@pytest.mark.skipif(False, reason='x')
def test_false_mark_and_fixture(table): pass
@pytest.mark.skipif('True', reason='x')
def test_string(): pass
def test_fixture(table): pass
def test_body(): pytest.skip('not warm')
@pytest.mark.xfail
def test_expected(): assert False
'''})
    run, output = run_shard(root, 1, tmp_path)
    assert f'shard file {WARM} skipped 4 of 8 tests while running, 1 allowed. ' in run.stdout
    assert run.returncode == 1 and not output


def test_the_skip_limits(suite):
    wrapper, (root, head) = _wrapper(), suite
    over = lambda skips: wrapper._undeclared_skips({'merge': head, 'skips': skips}, root)   # noqa: E731
    assert over({WARM: [1, 2]}) == [] and len(over({WARM: [2, 2]})) == 1
    assert len(over({'tests/test_unlisted.py': [1, 9]})) == 1
    wrapper._git = lambda *a, **k: json.dumps({'skips': {WARM: {'run': 3}}}).encode()
    assert over({WARM: [90, 93]}) == [] and len(over({WARM: [91, 93]})) == 1
    wrapper._git = lambda *a, **k: None          # no configuration: nothing is allowed
    assert len(over({WARM: [1, 2]})) == 1


def test_the_shipped_configuration_is_complete():
    config = shards.load_config()
    assert set(config['builds']) <= set(FILES), 'a renamed or deleted file is still listed'
    # An entry in ``skips`` may name a file that another PR has yet to add.
    assert shards.CONFIG.read_text() == shards.format_config(config), (
        'run: python scripts/pr_data_shards.py --format')
    for rule in config['skips'].values():
        assert set(rule) in ({'most', 'why'}, {'run', 'why'}) and len(rule['why']) > 10
    needs = {need for names in config['builds'].values() for need in names}
    assert needs == set(config['build_seconds'])
    for need in needs:
        country, _, rest = need.partition('/')
        folder = ROOT / 'lsms_library/countries' / country
        assert (folder / f'{rest}.dvc').exists() if '/' in rest else (folder / '_/data_scheme.yml').exists(), need


def test_uganda_invariance_needs_no_incidental_builds_or_skips():
    """Only eight pinned country tables already exist after make and shocks()."""
    config = shards.load_config()
    check = 'tests/test_uganda_invariance.py'
    baseline = json.loads((ROOT / 'tests/fixtures/uganda_baseline.json').read_text())
    pinned = {'Uganda/' + Path(key).stem for key in baseline if key.startswith('var/')}
    prebuilt = {'Uganda/' + name for name in (
        'earnings', 'enterprise_income', 'fct', 'food_acquired',
        'income', 'nutrition', 'sample', 'shocks')}
    assert set(config['builds'][check]) == pinned - prebuilt
    # The other reader must acquire the same build lock on a shared shard.
    earnings = 'tests/test_gh2182_uganda_earnings_set_rate.py'
    assert 'Uganda/labor' in config['builds'][earnings]
    assert check not in config['skips']


def test_built_tables_count_once_per_group():
    config = {'seconds': {}, 'default_seconds': 1, 'together': [['a', 'b']], 'skips': {},
              'builds': {'a': ['X/t'], 'b': ['X/t']}, 'build_seconds': {'X/t': 5}}
    # a+b cost 2 + one build of 5, so they outweigh c (6) and take shard 1.
    assert shards.plan('abc', 2, {**config, 'seconds': {'c': 6}}) == {'a': 1, 'b': 1, 'c': 2}
    assert shards.plan('abc', 2, {**config, 'seconds': {'c': 8}}) == {'a': 2, 'b': 2, 'c': 1}


def test_a_failing_shard_keeps_its_status(suite, tmp_path):
    run, _ = run_shard(suite[0], 1, tmp_path, '--maxfail=1', '-W', 'error::NoSuchWarning')
    assert run.returncode != 0


def test_success_without_a_receipt_is_a_failure(tmp_path):
    env = dict(os.environ, GITHUB_OUTPUT=str(tmp_path / 'output'))
    run = subprocess.run(
        [sys.executable, str(ROOT / 'scripts/private_ci_check.py'), '--stage', 'data-tests', '--junit',
         'r.xml', '--public-shard-receipt', '--', sys.executable, '-c', 'pass', '{receipt}'],
        env=env, capture_output=True, text=True, timeout=60)
    assert run.returncode == 1 and 'shard receipt unavailable: no JUnit counts\n' in run.stdout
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


def test_every_committed_test_file_name_can_be_published():
    """A name the wrapper refuses would fail its shard after a full run."""
    listed = subprocess.run(['git', '-C', str(ROOT), 'ls-files', '-z', '--', 'tests'],
                            check=True, capture_output=True, text=True, timeout=30).stdout.split('\0')
    names = [name for name in listed if re.fullmatch(r'(test_.*|.*_test)\.py', name.rsplit('/', 1)[-1])]
    pattern = _wrapper()._PUBLIC_TEST_PATH
    assert len(names) > 900 and [n for n in names if len(n) > 240 or not pattern.fullmatch(n)] == []


def test_the_reason_for_a_refusal_reaches_the_annotation(suite, tmp_path):
    """And it is a fixed phrase, whatever the receipt holds."""
    code = ('import pathlib,sys; pathlib.Path(sys.argv[1]).write_text("private");'
            'pathlib.Path(sys.argv[2]).write_text("<testsuites><testsuite/></testsuites>")')
    env = dict(os.environ, GITHUB_ACTIONS='true', GITHUB_OUTPUT=str(tmp_path / 'output'))
    run = subprocess.run(
        [sys.executable, 'scripts/private_ci_check.py', '--stage', 'data-tests', '--junit', 'r.xml',
         '--public-test-failures', '--public-shard-receipt', '--', sys.executable, '-c', code,
         '{receipt}', '{junit}'],
        cwd=suite[0], env=env, capture_output=True, text=True, timeout=60)
    notice = next(line for line in run.stdout.splitlines() if line.startswith('::notice '))
    assert run.returncode == 1 and '"shard receipt unavailable: malformed"' in notice
    assert 'private' not in (run.stdout + run.stderr).replace('private-ci-check', '')


def _child(**changes):
    return {'failed_builds': [], 'shard': 1, 'shards': 4, 'files': ['tests/test_part0.py'], 'tests': 2, 'executed': 2,
            'marked_skips': 0, 'skips': {'tests/test_part0.py': [1, 2]}, 'collection_skips': [SKIPPED],
            'all_files': 7, 'all_tests': 15, 'all_names': '0' * 64, **changes}


@pytest.mark.parametrize('changes', [
    {'files': ['tests/test_not_committed.py']}, {'files': ['tests/test_part0.py::test_one[private]']},
    {'files': ['../secret']}, {'files': [3]}, {'files': 'tests/test_part0.py'},
    {'files': ['tests/test_part1.py', 'tests/test_part0.py']}, {'files': ['tests/test_part0.py'] * 2},
    {'note': 'private'}, {'tests': '2'}, {'tests': True}, {'tests': 2.0}, {'all_tests': -1},
    {'all_tests': 10**9}, {'all_names': 'private'}, {'executed': 3},
    {'executed': 1}, {'collection_skips': []}, {'collection_skips': ['tests/test_part3.py']},
    {'collection_skips': [SKIPPED, 'tests/test_part3.py']}, {'collection_skips': [SKIPPED] * 2},
    {'collection_skips': ['tests/test_not_committed.py']}, {'collection_skips': None},
    {'files': [SKIPPED]}, {'marked_skips': 1}, {'marked_skips': None}, {'skips': {}}, {'skips': None}, {'skips': {'tests/test_part0.py': [2, 2]}},
    {'skips': {'tests/test_part1.py': [1, 2]}}, {'skips': {'tests/test_part0.py': [1, 0]}},
    {'skips': {'tests/test_part0.py': [True, 2]}}, {'skips': {'tests/test_part0.py': 'private'}},
])
def test_an_unexpected_receipt_is_never_published(suite, tmp_path, changes):
    root, head = suite
    path = tmp_path / 'receipt.json'
    # JUnit shows three cases: two tests, and the file skipped at collection.
    wrapper, seen = _wrapper(), ({'tests': 3}, [SKIPPED[:-3].replace('/', '.')], 2)
    path.write_text(json.dumps(_child()))
    published = {key: value for key, value in _child().items() if key != 'failed_builds'}
    assert wrapper._shard_receipt(path, root, head, *seen) == {'merge': head, **published}
    path.write_text(json.dumps(_child(**changes)))
    assert wrapper._shard_receipt(path, root, head, *seen) in REASONS


REASONS = {'malformed', 'skipped tests differ from JUnit', 'a file name is not publishable', 'executed tests differ from JUnit',
           'files skipped at collection differ from JUnit'}


def test_an_absent_linked_or_oversized_receipt_is_refused(suite, tmp_path):
    wrapper, seen = _wrapper(), ({'tests': 3}, [SKIPPED[:-3].replace('/', '.')], 2)
    path, link = tmp_path / 'receipt.json', tmp_path / 'link.json'
    assert wrapper._shard_receipt(path, *suite, *seen) == 'none written'
    path.write_text(json.dumps(_child()))
    link.symlink_to(path)
    assert wrapper._shard_receipt(link, *suite, *seen) == 'none written'
    path.write_text(json.dumps(_child()) + ' ' * wrapper._MAX_RECEIPT_BYTES)
    assert wrapper._shard_receipt(path, *suite, *seen) == 'malformed'


@pytest.mark.parametrize('seen', [
    (None, None, None), ({'tests': 3}, None, 2), ({'tests': 3}, [], 1), ({'tests': 2}, [], 1),
    ({'tests': 4}, ['tests.test_needs_plotting'] * 2, 3), ({'tests': 3}, ['tests.test_part3'], 2),
    ({'tests': 2}, ['tests.test_needs_plotting'], 2), ({'tests': 4}, ['tests.test_needs_plotting'], 2),
    ({'tests': 3}, ['tests.test_needs_plotting'], None), ({'tests': 3}, ['tests.test_needs_plotting'], 3),
])
def test_the_receipt_must_match_junit_case_for_case(suite, tmp_path, seen):
    path = tmp_path / 'receipt.json'
    path.write_text(json.dumps(_child()))
    assert _wrapper()._shard_receipt(path, *suite, *seen) in REASONS | {'no JUnit counts'}


def test_a_skipped_file_must_be_committed_even_if_junit_names_it(suite, tmp_path):
    path = tmp_path / 'receipt.json'
    path.write_text(json.dumps(_child(collection_skips=['tests/test_not_committed.py'])))
    assert _wrapper()._shard_receipt(path, *suite, {'tests': 3}, ['tests.test_not_committed'], 2) == (
        'a file name is not publishable')


def test_expected_failures_are_not_skips(tmp_path):
    path = tmp_path / 'r.xml'
    path.write_text('<testsuites><testsuite><testcase><skipped type="pytest.xfail"/></testcase>'
                    '<testcase><skipped type="pytest.skip"/></testcase><testcase/></testsuite></testsuites>')
    assert _wrapper()._junit_skips(path) == 1 and _wrapper()._junit_skips(tmp_path / 'absent') is None


def test_only_a_file_skipped_at_collection_is_counted_apart(tmp_path):
    path = tmp_path / 'r.xml'
    path.write_text('<testsuites><testsuite>'
                    '<testcase classname="" name="tests.test_a"><skipped message="collection skipped"/></testcase>'
                    '<testcase classname="" name="tests.test_b"><error message="collection failure"/></testcase>'
                    '<testcase classname="tests.test_c" name="test_x"><skipped message="collection skipped"/></testcase>'
                    '<testcase classname="" name="tests.test_d"><skipped message="other"/></testcase>'
                    '</testsuite></testsuites>')
    assert _wrapper()._junit_collection_skips(path) == ['tests.test_a']
    assert _wrapper()._junit_collection_skips(tmp_path / 'absent') is None


# ---------------------------------------------------------------- the gate

def _records():
    files = [['tests/test_a.py', 'tests/test_e.py'], ['tests/test_b.py'], ['tests/test_c.py'], ['tests/test_d.py']]
    names = hashlib.sha256('\n'.join(sorted(sum(files, []))).encode()).hexdigest()
    return [{'merge': MERGE, 'shard': k, 'shards': 4, 'tests': 10 * k, 'executed': 10 * k,
             'all_files': 5, 'all_tests': 100, 'all_names': names, 'files': files[k - 1],
             'collection_skips': ['tests/test_plot.py'], 'skips': {files[k - 1][0]: [k, 9]},
             'marked_skips': 2} for k in range(1, 5)]


def gate(classification='success', request='validate', result='success', routes=None, records=None):
    receipts = [json.dumps(r) if isinstance(r, dict) else r for r in (_records() if records is None else records)]
    return _inline('PR_DATA_SHARD_GATE')['require_shards'](
        classification, request, result, MERGE, ['full'] * 4 if routes is None else routes, receipts)


def test_the_gate_accepts_a_whole_suite_and_a_docs_only_run():
    assert gate() == ('100 tests in 5 files, each in exactly one of 4 shards; '
                      '10 tests skipped, as declared, in 4 files, and 8 by a mark; 1 files skipped at collection, not run: tests/test_plot.py')
    assert gate(records=[{**r, 'collection_skips': []} for r in _records()]).endswith(
        '0 files skipped at collection, not run: none')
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
    (None, _edit(2, collection_skips=[])),                      # one shard could load the file
    (None, _edit(2, collection_skips=['tests/test_other.py'])),
    (None, [{k: v for k, v in r.items() if k != 'collection_skips'} for r in _records()]),
    (None, [{k: v for k, v in r.items() if k != 'skips'} for r in _records()]),
    (None, [{**r, 'collection_skips': ['tests/test_a.py']} for r in _records()]),   # run and skipped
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
    collecting = []         # started, and known to the scheduler, but not ready for work
    killers = set(rng.sample(tests, crashes))

    def start():
        collecting.append(_Worker(f'gw{len(workers) + len(collecting) + len(dead)}'))
        scheduler.add_node(collecting[-1])

    start()
    start()
    while True:
        if scheduler.tests_finished:
            for worker in workers + collecting:
                worker.shutdown()
        ready = [worker for worker in workers if worker.ready()] + collecting
        if not ready:
            return not scheduler.workqueue and sorted(ran + dead) == sorted(tests)
        worker = rng.choice(ready)
        if worker in collecting:
            collecting.remove(worker)
            workers.append(worker)
            scheduler.add_node_collection(worker, list(tests))
            if scheduler.collection_is_completed:
                scheduler.schedule()
            continue
        index = worker.queue.popleft()
        if tests[index] in killers and tests[index] not in dead:
            workers.remove(worker)
            assert scheduler.remove_node(worker) == tests[index]
            dead.append(tests[index])
            start()
        else:
            ran.append(tests[index])
            scheduler.mark_test_complete(worker, index)


@pytest.mark.parametrize('crashes', [0, 1, 3, 9])
def test_a_dead_worker_neither_stalls_nor_repeats_the_session(crashes):
    pytest.importorskip('xdist')
    assert all(_simulate(shards._scheduler, seed, crashes) for seed in range(100))


def test_two_workers_dying_together_do_not_end_the_session(tmp_path):
    """A real session: both die at once, so both replacements collect together."""
    names = [f'tests/test_part{i}.py' for i in range(40)]
    owner = shards.plan(names, 4, {'seconds': {}, 'default_seconds': 1, 'together': [], 'builds': {}})
    mine = sorted(name for name in names if owner[name] == 1)
    text = dict.fromkeys(names, 'def test_a(): pass\ndef test_b(): pass\n')
    text |= dict.fromkeys(mine[:2], 'import os, time\ndef test_a(): time.sleep(1); os._exit(3)\ndef test_b(): pass\n')
    root, _ = _checkout(tmp_path / 'suite', {
        **text, 'conftest.py': 'import os, time\ndef pytest_collection(session):\n'
                               '    time.sleep(3 * (os.environ.get("PYTEST_XDIST_WORKER") == "gw3"))\n'})
    run, output = run_shard(root, 1, tmp_path)
    # Every selected test is accounted for: the two killers fail, the rest pass.
    assert run.returncode == 1 and not output
    assert f'junit tests={2 * len(mine)} passed={2 * len(mine) - 2} ' in run.stdout


def test_the_simulation_still_shows_the_xdist_defect():
    """If this fails, xdist fixed it: drop ``CrashSafeLoadFile``."""
    scheduler = pytest.importorskip('xdist.scheduler')
    assert not all(_simulate(scheduler.LoadFileScheduling, seed, 1) for seed in range(100))
