"""The certified route of the PR data workflow (GH #2846), with invented inputs.

No token, no data, no call to GitHub.  The workflow's own inline scripts and
the binding script it reads from development are executed against invented
status lists and invented Git merges; the certifier runs with --dry-run.

What must hold: a certified route is reached only by a verified certificate
that names exactly the merge under test.  A skip, a refusal, a failed lookup,
another head, another base, another tree, a status that is not a success or
was not posted by a person with write access all give `full` (or a red check),
never green.
"""
from copy import deepcopy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import textwrap

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / '.github/workflows/pr-data-validation.yml'
BINDING = '.github/scripts/pr_certified_route.py'
DOCS_LANE = '.github/scripts/pr_docs_lane.py'
DOC = 'docs/guide/feature.md'
CHECKOUT = '.github/scripts/pr_data_checkout.py'
HEAD, BASE, TREE = 'a' * 40, 'b' * 40, 'c' * 40
COUNTS = 'tests=37158 passed=33823 skipped=3331'
DESCRIPTION = f'v1 base={BASE} tree={TREE} {COUNTS}'
NATIVE = ('DATA_DEPENDENCIES', 'DATA_CREDENTIALS', 'DATA_READER', 'DATA_PREBUILD', 'DATA_FINALIZE', 'DATA_RECIPE')


def _inline_source(marker):
    text = WORKFLOW.read_text(encoding='utf-8')
    body = text.split('# BEGIN_' + marker + '\n', 1)[1].split('# END_' + marker, 1)[0]
    lines = textwrap.dedent(body).strip().splitlines()
    assert lines[0] == "python3 -I -S -B - <<'PY'" and lines[-1] == 'PY'
    return '\n'.join(lines[1:-1]) + '\n'


def _inline(marker):
    namespace = {'__name__': 'source_bound_guard'}
    exec(compile(_inline_source(marker), str(WORKFLOW), 'exec'), namespace)
    return namespace


def _workflow():
    return yaml.load(WORKFLOW.read_text(encoding='utf-8'), Loader=yaml.BaseLoader)


def _load(path, name):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---- the lookup: which statuses are a certificate ---------------------------------------

def status(identity=7, state='success', description=DESCRIPTION, login='writer', kind='User',
           context='local-certified', head=HEAD):
    return {'id': identity, 'state': state, 'description': description, 'context': context,
            'url': f'https://api.github.com/repos/owner/project/statuses/{head}',
            'creator': {'login': login, 'type': kind}}


def permissions(**known):
    def lookup(login):
        level = known.get(login, 'none')
        kind = 'Bot' if login.endswith('bot') else 'User'
        return {'permission': level, 'user': {'login': login, 'type': kind}}
    return lookup


WRITER = permissions(writer='write', owner='admin', reader='read', triager='triage')


@pytest.fixture(scope='module')
def lookup():
    return _inline('PR_DATA_CERTIFICATE_LOOKUP')


def test_a_success_by_a_writer_on_the_head_is_a_certificate(lookup):
    assert lookup['read_certificate']([status()], WRITER, HEAD) == {
        'certificate': 'verified', 'certificate_base': BASE, 'certificate_tree': TREE,
        'certificate_id': '7', 'certificate_counts': COUNTS}
    assert lookup['read_certificate']([status(login='owner')], WRITER, HEAD)['certificate'] == 'verified'


@pytest.mark.parametrize('statuses', [
    [],                                                               # no status at all
    [status(context='ci/other')],                                     # another context
    [status(context='local-certified ')], [status(context='Local-Certified')],
    [status(state='failure')], [status(state='error')], [status(state='pending')], [status(state=None)],
    # A later failure revokes an earlier success, whatever the list order.
    [status(8, 'failure'), status(7)], [status(7), status(8, 'error')],
    [status(login='reader')], [status(login='triager')], [status(login='stranger')],
    # The Actions bot, or an app, even one the permission lookup would call a writer.
    [status(login='github-actions[bot]', kind='Bot')], [status(login='writer', kind='Bot')],
    [status(login='writer', kind='Organization')], [status(login=None)], [status(login='a/../b')],
    [status(head='d' * 40)],                                          # a status of another commit
    [status(description=None)], [status(description='')], [status(description='all tests passed')],
    [status(description=DESCRIPTION + ' ')], [status(description=DESCRIPTION + '\nmode=certified')],
    [status(description=DESCRIPTION.replace('v1', 'v2'))],
    [status(description=DESCRIPTION.replace(BASE, 'B' * 40))],
    [status(description=DESCRIPTION.replace(TREE, 'c' * 39))],
    [status(description=DESCRIPTION.replace('passed=33823', 'passed=0'))],
    [status(description=DESCRIPTION.replace('tests=37158', 'tests=37153'))],      # more ran than were held
    [status(description=f'v1 base={BASE} tree={TREE} tests=1 passed=1')],
    [status(description=f'v1 base={BASE} tree={TREE} unit=29141/9413 data=9400/12')],   # the form of the first draft
    [status(identity='7')], [status(identity=None)],
    'not a list', None, {'message': 'Not Found'},
    [status(k, context='ci/other') for k in range(100)],              # a full page: the newest is not certain
    [status(k) for k in range(100)],
])
def test_everything_else_is_no_certificate(lookup, statuses):
    with pytest.raises(lookup['NoCertificate']):
        lookup['read_certificate'](statuses, WRITER, HEAD)


def test_the_permission_record_must_be_about_the_poster(lookup):
    read, refuse = lookup['read_certificate'], lookup['NoCertificate']
    for record in ({'permission': 'write', 'user': {'login': 'another', 'type': 'User'}},
                   {'permission': 'write', 'user': {'login': 'writer', 'type': 'Bot'}},
                   {'permission': 'write'},
                   # The API reports maintain as `write` and triage as `read`; anything else is unknown.
                   {'permission': 'read', 'user': {'login': 'writer', 'type': 'User'}},
                   {'permission': 'none', 'user': {'login': 'writer', 'type': 'User'}},
                   {'permission': 'maintain', 'user': {'login': 'writer', 'type': 'User'}},
                   {'user': {'login': 'writer', 'type': 'User'}}, None, 'write', []):
        with pytest.raises(refuse):
            read([status()], lambda login: record, HEAD)


def test_a_failed_permission_lookup_is_not_swallowed_into_a_certificate(lookup):
    def broken(login):
        raise OSError('network unreachable')
    with pytest.raises(OSError):
        lookup['read_certificate']([status()], broken, HEAD)


def _run_lookup(tmp_path, **env):
    output = tmp_path / 'output'
    output.write_text('mode=validate\n', encoding='utf-8')
    env = {'GITHUB_OUTPUT': str(output), **env}
    if os.name == 'nt':
        env['SystemRoot'] = os.environ['SystemRoot']
    run = subprocess.run([sys.executable, '-I', '-'], input=_inline_source('PR_DATA_CERTIFICATE_LOOKUP'),
                         cwd=tmp_path, env=env, capture_output=True, encoding='utf-8', timeout=120)
    return run, output.read_text(encoding='utf-8')


@pytest.mark.parametrize('fault', ['unreachable', 'no-token', 'no-api', 'bad-head', 'bad-repository'])
def test_a_lookup_that_cannot_complete_succeeds_with_no_certificate(tmp_path, fault):
    """The step never fails the classifier and never writes a certificate."""
    env = {'GITHUB_API_URL': 'http://127.0.0.1:9', 'GH_TOKEN': 'invented', 'HEAD_SHA': HEAD,
           'GITHUB_REPOSITORY': 'owner/project'}
    if fault == 'no-token': del env['GH_TOKEN']
    elif fault == 'no-api': del env['GITHUB_API_URL']
    elif fault == 'bad-head': env['HEAD_SHA'] = 'refs/heads/topic'
    elif fault == 'bad-repository': env['GITHUB_REPOSITORY'] = 'owner/project/../../x'
    run, output = _run_lookup(tmp_path, **env)
    assert run.returncode == 0, run.stderr
    assert output == 'mode=validate\ncertificate=none\n'           # the earlier output is kept
    assert run.stdout.startswith('Local certificate: none (') and 'invented' not in run.stdout


def test_the_lookup_runs_once_after_the_event_gate_and_holds_only_a_status_token():
    """Fork, draft, other base: the event gate fails first, so no lookup runs."""
    job = _workflow()['jobs']['classify']
    gate, step = job['steps']
    assert gate['id'] == 'event' and 'PR_DATA_EVENT_GATE' in gate['run']
    assert set(step) == {'name', 'id', 'env', 'run'}            # no `if`: it needs the gate's success
    assert step['env'] == {'GH_TOKEN': '${{ github.token }}', 'HEAD_SHA': '${{ steps.event.outputs.head }}'}
    assert job['permissions'] == {'statuses': 'read'}
    # Writer-chosen text never enters a script through an expression.
    assert '${{' not in step['run']
    assert job['outputs'] == {
        **{k: '${{ steps.event.outputs.%s }}' % k for k in ('mode', 'head', 'base')},
        'certificate': '${{ steps.certificate.outputs.certificate }}',
        **{f'certificate_{k}': '${{ steps.certificate.outputs.certificate_%s }}' % k
           for k in ('base', 'tree', 'id', 'counts')}}


@pytest.mark.parametrize('fault', ['fork', 'draft', 'other-base'])
def test_fork_draft_and_other_base_never_reach_the_lookup(fault):
    classify = _inline('PR_DATA_EVENT_GATE')['classify_event']
    event = {'action': 'opened', 'repository': {'full_name': 'owner/project'},
             'pull_request': {'number': 17, 'draft': fault == 'draft',
                              'head': {'sha': HEAD, 'repo': {'full_name': 'fork/project' if fault == 'fork' else 'owner/project'}},
                              'base': {'sha': BASE, 'ref': 'master' if fault == 'other-base' else 'development',
                                       'repo': {'full_name': 'owner/project'}}}}
    with pytest.raises(ValueError):
        classify(event, 'owner/project', 'pull_request')
    # And a draft starts neither job: the only condition on either is the draft flag.
    jobs = _workflow()['jobs']
    assert jobs['classify']['if'] == '${{ github.event.pull_request.draft != true }}'
    assert jobs['shard']['needs'] == 'classify' and 'if' not in jobs['shard']


# ---- the binding: does the certificate cover this exact merge ---------------------------

def test_the_certificate_must_name_this_merge_parent_and_tree():
    binding = _load(BINDING, 'pr_certified_route')
    merge = 'd' * 40
    assert binding.covers(merge, BASE, HEAD, TREE, BASE, TREE) is True
    for certified_base, certified_tree in ((merge, TREE), (BASE, merge), (HEAD, TREE), ('', TREE),
                                           (BASE, ''), (BASE, TREE[:39]), (None, TREE), (BASE.upper(), TREE)):
        with pytest.raises(binding.Mismatch):
            binding.covers(merge, BASE, HEAD, TREE, certified_base, certified_tree)
    # Equal is not enough: every identity must be an exact one.
    for odd in ('', 'refs/heads/development', 'B' * 40, 'b' * 39, None):
        with pytest.raises(binding.Mismatch):
            binding.covers(merge, odd, HEAD, TREE, odd, TREE)
        with pytest.raises(binding.Mismatch):
            binding.covers(merge, BASE, HEAD, odd, BASE, odd)
        with pytest.raises(binding.Mismatch):
            binding.covers(odd, BASE, HEAD, TREE, BASE, TREE)
        with pytest.raises(binding.Mismatch):
            binding.covers(merge, BASE, odd, TREE, BASE, TREE)


@pytest.mark.parametrize(('paths', 'refused'), [
    (['lsms_library/country.py', 'tests/test_x.py', 'docs/guide/feature.md'], []),
    (['pyproject.toml.orig', 'tests/conftest_helpers.py', 'github/x', 'scripts/pr_data_shards_notes.md'], []),
    (['poetry.lock'], ['poetry.lock']), (['pyproject.toml'], ['pyproject.toml']),
    (['tests/conftest.py'], ['tests/conftest.py']), (['conftest.py'], ['conftest.py']),
    (['.github/workflows/ci.yml'], ['.github/workflows/ci.yml']),
    (['.github/pr_data_shards.json'], ['.github/pr_data_shards.json']),
    (['.github/scripts/pr_certified_route.py'], ['.github/scripts/pr_certified_route.py']),
    (['scripts/private_ci_check.py', 'a.py'], ['scripts/private_ci_check.py']),
    (['scripts/pr_data_shards.py'], ['scripts/pr_data_shards.py']),
    (['scripts/certify_local.py'], ['scripts/certify_local.py']),
    (['bin/local_suite_full.sbatch'], ['bin/local_suite_full.sbatch']),
    (['bin/savio_venv.sh'], ['bin/savio_venv.sh']),
])
def test_a_merge_that_changes_what_the_local_run_trusts_is_not_certifiable(paths, refused):
    assert _load(BINDING, 'pr_certified_route_paths').uncertifiable(paths) == refused


STEPS = yaml.load(WORKFLOW.read_text(encoding='utf-8'), Loader=yaml.BaseLoader)['jobs']['shard']['steps']
ROUTE = next(s['run'] for s in STEPS if s.get('id') == 'route')
VERDICT = next(s['run'] for s in STEPS if s.get('id') == 'verdict')
needs_shell = pytest.mark.skipif(
    not Path('/usr/bin/git').exists() or any(shutil.which(x) is None for x in ('bash', 'jq', 'python3')),
    reason='requires the Linux shell tools used in protected PR CI')
MARKER = 'untrusted-import'
PYTHON_MARKER = ("import os\nfrom pathlib import Path\n"
                 f"Path(os.environ['RUNNER_TEMP'], '{MARKER}').write_text('candidate')\n")


def git(repo, *args):
    env = dict(os.environ, GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL='/dev/null',
               GIT_AUTHOR_NAME='CI test', GIT_AUTHOR_EMAIL='ci@example.com',
               GIT_COMMITTER_NAME='CI test', GIT_COMMITTER_EMAIL='ci@example.com')
    return subprocess.run(['/usr/bin/git', '-C', str(repo), *args], env=env,
                          text=True, capture_output=True, check=True, timeout=10).stdout.strip()


def write(root, path, content):
    target = root / path
    target.parent.mkdir(exist_ok=True, parents=True)
    target.write_text(content)


def simulate(tmp_path, variant):
    """An invented development commit, a code change on top, and GitHub's merge of the two."""
    repo, runner = tmp_path / 'src', tmp_path / 'runner'
    repo.mkdir()
    runner.mkdir()
    git(repo, 'init', '-q')
    write(repo, CHECKOUT, (ROOT / CHECKOUT).read_text())
    write(repo, 'lsms_library/country.py', 'real_runtime = False\n')
    write(repo, DOC, '# Reference\n\nExisting text.\n')
    write(repo, 'poetry.lock', 'locked\n')
    if variant == 'docs-only':
        write(repo, DOCS_LANE, (ROOT / DOCS_LANE).read_text())
    if variant != 'base-without-route':
        write(repo, BINDING, (ROOT / BINDING).read_text())
    # A development script that answers wrongly: each half of the step's check must hold alone.
    if variant == 'right-words-but-refusing':
        write(repo, BINDING, "import sys\nprint('certified', *sys.argv[2:5], sys.argv[6])\nraise SystemExit(1)\n")
    elif variant == 'accepting-but-other-words':
        write(repo, BINDING, "import sys\nprint('certified', *sys.argv[2:5])\n")
    if variant == 'base-route-is-a-link':
        (repo / BINDING).unlink()
        write(repo, 'marker_policy.py', PYTHON_MARKER)
        (repo / BINDING).symlink_to('../../marker_policy.py')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development')
    base = git(repo, 'rev-parse', 'HEAD')
    if variant == 'docs-only':
        write(repo, DOC, '# Reference\n\nNew prose.\n')
    elif variant.startswith('touches:'):
        write(repo, variant.split(':', 1)[1], 'changed by the pull request\n')
    else:
        write(repo, 'lsms_library/country.py', 'real_runtime = True\n')
    if variant in ('head-replaces-route', 'base-without-route'):
        # The pull request brings its own "binding script" that accepts anything.
        write(repo, BINDING, PYTHON_MARKER + "import sys\nprint('certified', *sys.argv[2:5], sys.argv[6])\n")
        write(repo, 'sitecustomize.py', PYTHON_MARKER)
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'head')
    head = git(repo, 'rev-parse', 'HEAD')
    tree = git(repo, 'rev-parse', 'HEAD^{tree}')
    merge = git(repo, 'commit-tree', tree, '-p', base, '-p', head, '-m', 'merge')
    git(repo, 'checkout', '--quiet', '--detach', merge)
    certificate = {'CERTIFICATE': 'verified', 'CERTIFICATE_BASE': base, 'CERTIFICATE_TREE': tree}
    if variant == 'no-certificate': certificate = {'CERTIFICATE': 'none'}
    elif variant == 'lookup-skipped': certificate = {'CERTIFICATE': ''}
    elif variant == 'unset': certificate = {}
    elif variant == 'unverified-fields': certificate['CERTIFICATE'] = 'none'
    elif variant == 'wrong-base': certificate['CERTIFICATE_BASE'] = head
    elif variant == 'older-base': certificate['CERTIFICATE_BASE'] = 'f' * 40
    elif variant == 'wrong-tree': certificate['CERTIFICATE_TREE'] = git(repo, 'rev-parse', base + '^{tree}')
    elif variant == 'empty-fields': certificate.update(CERTIFICATE_BASE='', CERTIFICATE_TREE='')
    elif variant == 'injected': certificate['CERTIFICATE_TREE'] = tree + '\nmode=certified'
    env = dict(os.environ, RUNNER_TEMP=str(runner), PYTHONPATH=str(repo), GITHUB_OUTPUT=str(runner / 'output'),
               EXPECTED_MERGE=merge, EVENT_BASE=base, EXPECTED_HEAD=head, **certificate)
    for name in ('CERTIFICATE', 'CERTIFICATE_BASE', 'CERTIFICATE_TREE'):
        if name not in certificate:
            env.pop(name, None)
    if variant == 'wrong-head':
        env['EXPECTED_HEAD'] = 'e' * 40
    return repo, runner, env, merge, base, head


@needs_shell
@pytest.mark.parametrize(('variant', 'expected'), [
    ('certified', 'certified'),
    # Development's script decides, not the pull request's; and it sends a merge that changes it to `full`.
    ('head-replaces-route', 'full'),
    ('no-certificate', 'full'), ('lookup-skipped', 'full'), ('unset', 'full'), ('unverified-fields', 'full'),
    ('wrong-base', 'full'), ('older-base', 'full'), ('wrong-tree', 'full'), ('empty-fields', 'full'),
    ('injected', 'full'),
    ('base-without-route', 'full'),             # the pull request that introduces the route
    ('base-route-is-a-link', 'full'),
    # A docs-only merge keeps the docs route and its strict build, certificate or not.
    ('docs-only', 'docs'),
    ('right-words-but-refusing', 'full'), ('accepting-but-other-words', 'full'),
    # The local run did not install from this lock, and trusts development's CI machinery.
    ('touches:poetry.lock', 'full'), ('touches:pyproject.toml', 'full'), ('touches:tests/conftest.py', 'full'),
    ('touches:.github/workflows/ci.yml', 'full'), ('touches:.github/pr_data_shards.json', 'full'),
    ('touches:scripts/pr_data_shards.py', 'full'), ('touches:scripts/private_ci_check.py', 'full'),
    ('touches:bin/local_suite_full.sbatch', 'full'), ('touches:scripts/certify_local.py', 'full'),
    ('touches:tests/test_new.py', 'certified'),
    ('wrong-head', None),                       # the exact-checkout guard refuses first, as before
])
def test_actual_route_step_certifies_only_the_exact_merge(tmp_path, variant, expected):
    repo, runner, env, merge, base, head = simulate(tmp_path, variant)
    result = subprocess.run(['bash', '--noprofile', '--norc', '-eo', 'pipefail', '-c', ROUTE],
                            cwd=repo, env=env, capture_output=True, text=True, timeout=30)
    output = runner / 'output'
    assert not (runner / MARKER).exists()       # nothing from the pull request was executed
    if expected is None:
        assert result.returncode != 0 and not output.exists()
        return
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert output.read_text() == f'mode={expected}\n'
    assert f'Exact checkout validation route: {expected}\n' in result.stdout
    receipts = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
    assert receipts == [{'tested_source': {'merge': merge, 'base': base, 'head': head}}]


@needs_shell
def test_a_changed_checkout_is_not_certified(tmp_path):
    repo, runner, env, merge, base, head = simulate(tmp_path, 'certified')
    binding = _load(BINDING, 'pr_certified_route_dirty')
    policy = tmp_path / 'policy'
    policy.mkdir()
    for name in (BINDING, CHECKOUT):
        shutil.copy(ROOT / name, policy / Path(name).name)
    tree = git(repo, 'rev-parse', 'HEAD^{tree}')
    command = [sys.executable, '-I', str(policy / 'pr_certified_route.py'), str(repo), merge, base, head, base, tree]
    clean = subprocess.run(command, capture_output=True, text=True, timeout=30)
    assert (clean.returncode, clean.stdout) == (0, f'certified {merge} {base} {head} {tree}\n')
    write(repo, 'untracked.py', 'x = 1\n')
    dirty = subprocess.run(command, capture_output=True, text=True, timeout=30)
    assert dirty.returncode == 1 and not dirty.stdout
    assert binding.SHA.fullmatch(tree)
    (repo / 'untracked.py').unlink()
    # The script checks the checkout itself: another head, base or merge is refused here too.
    for position in (4, 5, 6):         # merge, base, head
        wrong = [*command[:position], 'e' * 40, *command[position + 1:]]
        if position == 5:
            wrong[7] = 'e' * 40            # even when the certificate names the same wrong base
        other = subprocess.run(wrong, capture_output=True, text=True, timeout=30)
        assert other.returncode == 1 and not other.stdout, position


# ---- the verdict of a leg, and the required gate ----------------------------------------

SKIPPED2, SKIPPED6 = ('skipped',) * 2, ('skipped',) * 6


@pytest.mark.parametrize('shard', ['1', '2', '3', '4'])
def test_a_certified_leg_needs_three_positive_facts(shard):
    require = _inline('PR_DATA_ROUTE_VERDICT')['require_route']
    good = ('success', 'success', 'certified', SKIPPED2, SKIPPED6, shard, 'verified', SKIPPED2)
    assert require(*good)
    # Everything skipped is also what a refusal looks like: each fact is needed.
    for position, values in ((0, ('failure', 'cancelled', 'skipped', '', None)),
                             (1, ('failure', 'cancelled', 'skipped', '', None)),
                             (2, ('', None, 'refused', 'Certified')),
                             (6, ('none', '', None, 'found', 'success')),
                             (7, (('success',) * 2, ('skipped', 'success'), ('failure',) * 2, None, ()))):
        for value in values:
            with pytest.raises(ValueError):
                require(*good[:position], value, *good[position + 1:])
    # No step of another route may have run or failed.
    for k in range(2):
        for fault in ('success', 'failure', 'cancelled', None):
            with pytest.raises(ValueError):
                require(*good[:3], (*SKIPPED2[:k], fault, *SKIPPED2[k + 1:]), *good[4:])
    for k in range(6):
        for fault in ('success', 'failure', 'cancelled', None):
            with pytest.raises(ValueError):
                require(*good[:4], (*SKIPPED6[:k], fault, *SKIPPED6[k + 1:]), *good[5:])
    # A verified certificate does not excuse the full route from running.
    with pytest.raises(ValueError):
        require('success', 'success', 'full', SKIPPED2, SKIPPED6, shard, 'verified', SKIPPED2)
    # And the older call, without the two new facts, can never be certified.
    with pytest.raises(ValueError):
        require('success', 'success', 'certified', SKIPPED2, SKIPPED6, shard)


@needs_shell
@pytest.mark.parametrize(('change', 'code'), [
    ({}, 0), ({'CERTIFICATE': 'none'}, 1), ({'CERTIFICATE': ''}, 1), ({'EXACT_ROUTE': 'failure'}, 1),
    ({'ELIGIBILITY': 'failure'}, 1), ({'ROUTE': ''}, 1), ({'DATA_RECIPE': 'success'}, 1),
    ({'SETUP_POETRY': 'success'}, 1), ({'DOC_RECIPE': 'failure'}, 1),
])
def test_actual_verdict_step_on_the_certified_route(tmp_path, change, code):
    env = {'PATH': os.environ['PATH'], 'GITHUB_OUTPUT': str(tmp_path / 'output'), 'SHARD': '2',
           'ELIGIBILITY': 'success', 'EXACT_ROUTE': 'success', 'ROUTE': 'certified', 'CERTIFICATE': 'verified',
           'SETUP_PYTHON': 'skipped', 'SETUP_POETRY': 'skipped', 'DOC_DEPENDENCIES': 'skipped',
           'DOC_RECIPE': 'skipped', **{name: 'skipped' for name in NATIVE}, **change}
    result = subprocess.run(['bash', '--noprofile', '--norc', '-eo', 'pipefail', '-c', VERDICT],
                            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=20)
    assert result.returncode == code, (result.stdout, result.stderr)
    assert (tmp_path / 'output').exists() == (code == 0)
    if code == 0:
        assert (tmp_path / 'output').read_text() == 'route_2=certified\n'


def test_the_verdict_step_reads_the_new_facts_from_the_right_places():
    env = next(s for s in STEPS if s.get('id') == 'verdict')['env']
    assert env['CERTIFICATE'] == '${{ needs.classify.outputs.certificate }}'
    assert env['SETUP_PYTHON'] == '${{ steps.python.outcome }}'
    assert env['SETUP_POETRY'] == '${{ steps.poetry.outcome }}'
    route = next(s for s in STEPS if s.get('id') == 'route')
    assert {k: v for k, v in route['env'].items() if k.startswith('CERT')} == {
        'CERTIFICATE': '${{ needs.classify.outputs.certificate }}',
        'CERTIFICATE_BASE': '${{ needs.classify.outputs.certificate_base }}',
        'CERTIFICATE_TREE': '${{ needs.classify.outputs.certificate_tree }}'}
    # Every native step still runs on `full` and only there; none learned of `certified`.
    assert all(step['if'] == "${{ steps.route.outputs.mode == 'full' }}"
               for step in STEPS if step.get('id', '').startswith('native_'))
    assert 'continue-on-error' not in str(STEPS)


CERTIFICATE = {'certificate': 'verified', 'base': BASE, 'tree': TREE, 'id': '7', 'counts': COUNTS}


def _gate(routes, receipts=('',) * 4, certificate=CERTIFICATE, classification='success', request='validate',
          result='success'):
    return _inline('PR_DATA_SHARD_GATE')['require_shards'](
        classification, request, result, 'd' * 40, list(routes), list(receipts), certificate)


def test_the_gate_accepts_four_certified_legs_and_says_what_did_not_run():
    line = _gate(['certified'] * 4)
    assert line == (f'certified route, on every shard: local certificate 7 for this merge (development {BASE}, '
                    f'tree {TREE}; the whole suite in one local run, {COUNTS}); no survey-file test ran on GitHub')
    assert _gate(['certified'] * 4, receipts=[None] * 4) == line


@pytest.mark.parametrize('kwargs', [
    {'routes': ['certified', 'certified', 'certified', 'full']},      # the legs disagree
    {'routes': ['certified', 'certified', 'certified', 'docs']},
    {'routes': ['certified', 'certified', 'certified', '']},
    {'routes': ['certified', 'certified', 'certified', None]},
    {'routes': ['certified'] * 3}, {'routes': ['certified'] * 5},
    {'routes': ['certified'] * 4, 'receipts': ['', '', '', '{}']},
    {'routes': ['certified'] * 4, 'certificate': None},
    {'routes': ['certified'] * 4, 'certificate': {**CERTIFICATE, 'certificate': 'none'}},
    {'routes': ['certified'] * 4, 'certificate': {**CERTIFICATE, 'certificate': ''}},
    {'routes': ['certified'] * 4, 'certificate': {**CERTIFICATE, 'tree': ''}},
    {'routes': ['certified'] * 4, 'certificate': {**CERTIFICATE, 'id': None}},
    {'routes': ['certified'] * 4, 'result': 'failure'}, {'routes': ['certified'] * 4, 'result': 'skipped'},
    {'routes': ['certified'] * 4, 'result': 'cancelled'}, {'routes': ['certified'] * 4, 'result': ''},
    {'routes': ['certified'] * 4, 'classification': 'failure'},
    {'routes': ['certified'] * 4, 'classification': 'skipped'},
    {'routes': ['certified'] * 4, 'request': ''},
    # A verified certificate never excuses a full route that reported nothing.
    {'routes': ['full'] * 4}, {'routes': [''] * 4}, {'routes': [None] * 4},
])
def test_the_gate_refuses_every_doubtful_certified_run(kwargs):
    with pytest.raises((ValueError, TypeError)):
        _gate(**kwargs)


def test_the_gate_step_fails_closed_when_the_certificate_fields_are_missing(tmp_path):
    env = {'CLASSIFICATION_RESULT': 'success', 'REQUEST_MODE': 'validate', 'SHARDS_RESULT': 'success',
           'MERGE': 'd' * 40, **{f'ROUTE_{k}': 'certified' for k in range(1, 5)},
           **{f'RECEIPT_{k}': '' for k in range(1, 5)}}
    if os.name == 'nt':
        env['SystemRoot'] = os.environ['SystemRoot']
    whole = {**env, 'CERTIFICATE': 'verified', 'CERTIFICATE_BASE': BASE, 'CERTIFICATE_TREE': TREE,
             'CERTIFICATE_ID': '7', 'CERTIFICATE_COUNTS': 'tests=1 passed=1 skipped=0'}
    for given, code in ((whole, 0), (env, 1), ({**whole, 'CERTIFICATE': 'none'}, 1)):
        run = subprocess.run([sys.executable, '-I', '-'], input=_inline_source('PR_DATA_SHARD_GATE'),
                             cwd=tmp_path, env=given, capture_output=True, encoding='utf-8', timeout=30)
        assert run.returncode == code, run.stderr
        assert run.stdout.startswith('PR data validation complete: certified route') == (code == 0)


def test_required_names_and_jobs_are_unchanged():
    workflow = _workflow()
    assert set(workflow['jobs']) == {'classify', 'shard', 'validation'}
    assert workflow['jobs']['classify']['name'] == 'Classify PR data request'
    assert workflow['jobs']['shard']['name'] == 'Data shard ${{ matrix.shard }} of 4'
    assert "'pr-data-validation'" in workflow['jobs']['validation']['name']
    assert workflow['jobs']['validation']['permissions'] == {}
    assert workflow['jobs']['shard']['permissions'] == {'contents': 'read'}
    assert workflow['permissions'] == {}


# ---- the certifier ----------------------------------------------------------------------

@pytest.fixture(scope='module')
def certify():
    return _load('scripts/certify_local.py', 'certify_local')


def line(sha, tree, tail='33823 passed, 3331 skipped, 4 xfailed, 1798 warnings in 2700.10s (0:45:00)',
         rc=0, scope='scope=full', make=0, shocks=0):
    return (f'tag {sha} rc={rc} {scope} tree={tree} prebuild make rc={make} prebuild shocks rc={shocks}  {tail}')


TESTED = {'tests/test_a.py': 400, 'tests/test_table_structure.py': 36718, 'tests/test_touched.py': 40}


def receipt(**changes):
    """What the shard plugin writes for shard 1 of 1 of a 37,158-test collection."""
    value = {'shard': 1, 'shards': 1, 'files': sorted(TESTED),
             'tests': 37158, 'all_files': 3, 'all_tests': 37158, 'all_names': 'f' * 64, 'collection_skips': [],
             'executed': 37158, 'skips': {'tests/test_table_structure.py': [3117, 3264], 'tests/test_a.py': [195, 400]},
             'failed_builds': [], 'marked_skips': 19}
    value.update(changes)
    return value


RULES = {'skips': {'tests/test_table_structure.py': {'run': 147, 'why': 'only the Uganda prebuild is there'},
                   'tests/test_a.py': {'most': 195, 'why': 'no microdata'}}}


def test_the_certifier_and_the_workflow_agree_on_the_form(certify, lookup):
    assert certify.DESCRIPTION.pattern == lookup['DESCRIPTION'].pattern
    assert certify.CONTEXT == lookup['CONTEXT'] == 'local-certified'
    text = certify.describe(BASE, TREE, {'tests': 999_999, 'passed': 999_998, 'skipped': 1})
    assert len(text) <= certify.MAX_DESCRIPTION == 140 and lookup['DESCRIPTION'].fullmatch(text)
    assert certify.workflow_lookup()['read_certificate']([status(description=text)], WRITER, HEAD)
    with pytest.raises(certify.Refused):
        certify.describe(BASE, TREE, {'tests': 10_000_000, 'passed': 1, 'skipped': 1})


def test_a_full_passing_line_is_read(certify):
    assert certify.parse_result(line(HEAD, TREE)) == {
        'sha': HEAD, 'tree': TREE, 'passed': 33823, 'skipped': 3331, 'other': 4}


@pytest.mark.parametrize('text', [
    line(HEAD, TREE, rc=1), line(HEAD, TREE, rc=137), line(HEAD, TREE, make=2), line(HEAD, TREE, shocks=1),
    line(HEAD, TREE, scope='scope=partial'),
    line(HEAD, TREE, scope=''),                              # a line that names no scope is not full
    line(HEAD, TREE, scope='scope=full scope=partial'), line(HEAD, TREE, scope='scope=unit'),
    line(HEAD, TREE[:39]), line(HEAD, ''), line(HEAD[:39], TREE),
    line(HEAD, TREE, tail='3 failed, 33820 passed, 3331 skipped in 9s'),
    line(HEAD, TREE, tail='33823 passed, 3331 skipped, 1 error in 9s'),
    line(HEAD, TREE, tail='33823 passed, 3331 skipped, 2 errors in 9s'),
    line(HEAD, TREE, tail='no tests ran in 0.1s'), line(HEAD, TREE, tail=''),
    # The lines the two earlier job scripts wrote: neither is a whole-suite result.
    f'green8 {HEAD} rc=0 29141 passed, 9413 skipped, 4 xfailed, 1798 warnings in 923.95s (0:15:23)',
    f'dev {HEAD} rc=0 prebuild make rc=0 prebuild shocks rc=0  9400 passed, 12 skipped in 5s',
    f'dev {HEAD} rc=0 scope=full prebuild make rc=0 prebuild shocks rc=0  9400 passed, 12 skipped in 5s',
    '', 'tag ' + HEAD,
])
def test_every_other_line_is_refused(certify, text):
    with pytest.raises(certify.Refused):
        certify.parse_result(text)


@pytest.fixture
def tested(tmp_path):
    """development, a head, a moved development, a results directory and a writer of results."""
    repo, results = tmp_path / 'repo', tmp_path / 'results'
    repo.mkdir()
    results.mkdir()
    git(repo, 'init', '-q', '-b', 'development')
    write(repo, 'a.py', 'a = 1\n')
    write(repo, 'tests/test_touched.py', 'def test_one(): pass\n')
    write(repo, '.github/pr_data_shards.json', json.dumps(RULES))
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development')
    base = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', '-b', 'topic')
    write(repo, 'b.py', 'b = 1\n')
    write(repo, 'tests/test_touched.py', 'def test_other(): pass\n')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'head')
    head = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', 'development')
    write(repo, 'c.py', 'c = 1\n')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development moves')
    moved = git(repo, 'rev-parse', 'HEAD')

    def result(tag, text, record=None, collection='same', **changes):
        (results / f'full-{tag}.result').write_text(text + '\n')
        if record is not None:
            (results / f'full-{tag}.receipt.json').write_text(json.dumps(record))
        if collection is not None:
            sha = text.split()[1]
            parent = subprocess.run(['git', '-C', str(repo), 'rev-parse', sha + '^1'], capture_output=True, text=True)
            value = {'commit': sha, 'parent': parent.stdout.strip(), 'tested': dict(TESTED),
                     'parent_tests': dict(TESTED, **{'tests/test_touched.py': 50, 'tests/test_a.py': 390})}
            value.update(changes)
            (results / f'full-{tag}.collection.json').write_text(json.dumps(value))
    return repo, results, base, head, moved, result


def test_the_merge_commit_is_githubs_merge_and_is_reproducible(certify, tested):
    repo, results, base, head, moved, result = tested
    commit, tree = certify.merge_commit(repo, moved, head)
    assert git(repo, 'show', '-s', '--format=%P', commit).split() == [moved, head]     # GitHub's parent order
    assert git(repo, 'rev-parse', commit + '^{tree}') == tree == git(repo, 'merge-tree', '--write-tree', moved, head)
    assert sorted(git(repo, 'ls-tree', '--name-only', commit).split()) == ['.github', 'a.py', 'b.py', 'c.py', 'tests']
    assert certify.merge_commit(repo, moved, head) == (commit, tree)      # same inputs, same commit
    assert certify.merge_commit(repo, base, head)[1] == git(repo, 'rev-parse', head + '^{tree}')
    assert 'local-certified' in git(repo, 'show', '-s', '--format=%an %ae', commit)
    assert git(repo, 'status', '--porcelain') == '' and git(repo, 'rev-parse', 'HEAD') == moved   # nothing checked out


def test_the_certificate_is_for_the_merge_with_the_named_development_commit(certify, tested):
    repo, results, base, head, moved, result = tested
    commit, tree = certify.merge_commit(repo, moved, head)
    # A run on the bare head tested the merge with the OLD development, not with the tip.
    head_tree = git(repo, 'rev-parse', head + '^{tree}')
    result('head', line(head, head_tree), receipt())
    with pytest.raises(certify.Refused, match='no full-suite result'):
        certify.certificate(repo, results, head, moved)
    assert certify.certificate(repo, results, head, base) == f'v1 base={base} tree={head_tree} {COUNTS}'
    result('merge', line(commit, tree), receipt())
    assert certify.certificate(repo, results, head, moved) == f'v1 base={moved} tree={tree} {COUNTS}'


@pytest.mark.parametrize(('fault', 'message'), [
    ('no-result', 'no full-suite result'), ('other-tree', 'no full-suite result'),
    ('failed', 'pytest exited'), ('partial', 'scope=full'), ('no-scope', 'scope=full'),
    ('no-receipt', 'left no receipt'), ('bad-json', 'not JSON'), ('newer-failure', 'pytest reported'),
    ('fewer-ran', '37000 of 37158 collected tests ran'), ('one-shard-of-four', 'one shard of several'),
    ('deselected', '30000 of 37158'), ('failed-build', 'table build failed'),
    ('collection-skip', 'skipped themselves at collection'),
    ('one-more-skip', 'more tests skipped than GitHub allows'), ('undeclared-skip', 'more tests skipped'),
    ('line-skips-differ', 'the receipt 3331'), ('does-not-add-up', 'add up to'),
    ('marked-skip', 'skipped by a skip or skipif mark'),
    # What ran is the commit the line names, whatever its `tree=` says.
    ('token-lies', 'is not the tree of this merge'), ('unknown-commit', 'is not in this repository'),
    ('other-parent', 'not a merge onto the named development commit'),
    ('no-collection', 'left no collection record'), ('collection-other-commit', 'of another commit'),
    ('collection-other-parent', 'another development commit'), ('collection-other-run', 'does not match the run'),
    ('collection-other-files', 'does not match the run'), ('collection-extra-key', 'not one the job writes'),
    ('fewer-collected', 'tests/test_a.py: 400, was 401'), ('vanished-file', 'tests/test_gone.py: 0, was 7'),
    ('missing-key', 'not one the shard plugin writes'), ('extra-key', 'not one the shard plugin writes'),
    ('no-rules', 'more tests skipped'),
])
def test_the_certifier_refuses_an_incomplete_run(certify, tested, fault, message):
    repo, results, base, head, moved, result = tested
    commit, tree = certify.merge_commit(repo, moved, head)
    text, record = line(commit, tree), receipt()
    if fault == 'other-tree': text = line(commit, git(repo, 'rev-parse', head + '^{tree}'))
    elif fault == 'failed': text = line(commit, tree, rc=1)
    elif fault == 'partial': text = line(commit, tree, scope='scope=partial')
    elif fault == 'no-scope': text = line(commit, tree, scope='')
    elif fault == 'no-receipt': record = None
    elif fault == 'fewer-ran': record['executed'] = 37000
    elif fault == 'one-shard-of-four': record.update(shard=1, shards=4)
    elif fault == 'deselected': record.update(tests=30000, executed=30000)
    elif fault == 'failed-build': record['failed_builds'] = ['Malawi/livestock']
    elif fault == 'collection-skip': record['collection_skips'] = ['tests/test_optional.py']
    elif fault == 'one-more-skip':
        record['skips']['tests/test_a.py'] = [196, 400]
        text = line(commit, tree, tail='33822 passed, 3332 skipped, 4 xfailed in 9s')
    elif fault == 'undeclared-skip':
        record['skips']['tests/test_b.py'] = [1, 9]
        text = line(commit, tree, tail='33822 passed, 3332 skipped, 4 xfailed in 9s')
    elif fault == 'line-skips-differ': text = line(commit, tree, tail='33824 passed, 3330 skipped, 4 xfailed in 9s')
    elif fault == 'does-not-add-up': text = line(commit, tree, tail='33000 passed, 3331 skipped, 4 xfailed in 9s')
    elif fault == 'marked-skip':
        record['marked_skips'] = 20
        text = line(commit, tree, tail='33822 passed, 3332 skipped, 4 xfailed in 9s')
    elif fault == 'token-lies': text = line(head, tree)
    elif fault == 'unknown-commit': text = line('e' * 40, tree)
    elif fault == 'other-parent':
        text = line(git(repo, 'commit-tree', tree, '-p', head, '-p', moved, '-m', 'the other way round'), tree)
    elif fault == 'missing-key': del record['failed_builds']
    elif fault == 'extra-key': record['note'] = 'x'
    changes = {'no-collection': {'collection': None}, 'collection-other-commit': {'commit': head},
               'collection-other-parent': {'parent': base}, 'collection-extra-key': {'note': 'x'},
               'collection-other-run': {'tested': dict(TESTED, **{'tests/test_a.py': 399})},
               'collection-other-files': {'tested': {'tests/test_a.py': 37158}},
               'fewer-collected': {'parent_tests': dict(TESTED, **{'tests/test_a.py': 401})},
               'vanished-file': {'parent_tests': dict(TESTED, **{'tests/test_gone.py': 7})}}.get(fault, {})
    if fault != 'no-result':
        result('one', text, record, **changes)
    if fault == 'bad-json':
        (results / 'full-one.receipt.json').write_text('{')
    if fault == 'newer-failure':
        result('two', line(commit, tree, tail='1 failed, 33822 passed, 3331 skipped, 4 xfailed in 9s'), receipt())
        os.utime(results / 'full-two.result', (2_000_000_000, 2_000_000_000))
    if fault == 'no-rules':        # a tree without the limits allows no run-time skip at all
        git(repo, 'checkout', '-q', 'topic')
        git(repo, 'rm', '-q', '.github/pr_data_shards.json')
        git(repo, 'commit', '-qm', 'no limits')
        head = git(repo, 'rev-parse', 'HEAD')
        git(repo, 'checkout', '-q', 'development')
        commit, tree = certify.merge_commit(repo, moved, head)
        result('one', line(commit, tree), record)
    with pytest.raises(certify.Refused, match=message):
        certify.certificate(repo, results, head, moved)


def _refused(certify, repo, results, head, base, message):
    with pytest.raises(certify.Refused, match=message):
        certify.certificate(repo, results, head, base)


def test_a_changed_test_file_may_collect_fewer_and_the_rest_may_grow(certify, tested, capsys):
    """The fixture's head rewrites tests/test_touched.py (50 -> 40) and test_a.py grows (390 -> 400)."""
    repo, results, base, head, moved, result = tested
    commit, tree = certify.merge_commit(repo, moved, head)
    result('one', line(commit, tree), receipt())
    assert certify.certificate(repo, results, head, moved) == f'v1 base={moved} tree={tree} {COUNTS}'
    assert f'collected 37158 tests; development {moved} collects 37158' in capsys.readouterr().out
    # The same loss in a file the merge does not touch is refused, and so is a file that disappears.
    result('one', line(commit, tree), receipt(),
           parent_tests=dict(TESTED, **{'tests/test_table_structure.py': 36719}))
    _refused(certify, repo, results, head, moved, 'tests/test_table_structure.py: 36718, was 36719')
    # A pull request that deletes a test file says so in its diff.
    git(repo, 'checkout', '-q', 'topic')
    git(repo, 'rm', '-q', 'tests/test_touched.py')
    git(repo, 'commit', '-qm', 'delete a test file')
    head = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', 'development')
    commit, tree = certify.merge_commit(repo, moved, head)
    fewer = {name: n for name, n in TESTED.items() if name != 'tests/test_touched.py'}
    fewer['tests/test_table_structure.py'] += 40
    result('one', line(commit, tree), receipt(files=sorted(fewer)), tested=fewer, parent_tests=dict(TESTED))
    assert certify.certificate(repo, results, head, moved).startswith(f'v1 base={moved} tree={tree} tests=37158')


def test_the_recorded_expectations(certify):
    assert certify.MAX_MARKED_SKIPS == 19 and not hasattr(certify, 'MIN_TESTS')
    assert 'scripts/certify_local.py' in _load(BINDING, 'pr_certified_route_limits').UNCERTIFIABLE


def test_the_skip_rule_is_the_one_github_applies_to_a_shard(certify):
    """Not a copy: the certifier calls the function the output wrapper uses."""
    module = _load('scripts/private_ci_check.py', 'private_ci_check_for_rule')
    assert certify.skip_rules().__code__.co_code == module._undeclared_skips.__code__.co_code
    assert certify.SHARD_CONFIG == module._SHARD_CONFIG


@pytest.mark.parametrize('fault', ['unknown-commit', 'short-sha', 'conflict'])
def test_the_certifier_refuses_a_merge_it_cannot_build(certify, tested, fault):
    repo, results, base, head, moved, result = tested
    target = {'unknown-commit': 'e' * 40, 'short-sha': head[:12]}.get(fault, head)
    if fault == 'conflict':
        git(repo, 'checkout', '-q', '-b', 'clash', base)
        write(repo, 'c.py', 'c = 2\n')
        git(repo, 'add', '--all')
        git(repo, 'commit', '-qm', 'clash')
        target = git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(certify.Refused):
        certify.merge_commit(repo, moved, target)


def test_a_dry_run_posts_nothing_and_shows_only_identities_and_counts(certify, tested, monkeypatch, capsys):
    repo, results, base, head, moved, result = tested
    commit, tree = certify.merge_commit(repo, moved, head)
    result('one', line(commit, tree), receipt())
    calls = []
    real = certify.run

    def only_git(*args, **kwargs):
        if args[0] != 'git':
            calls.append(args)
            raise AssertionError('a dry run must not call out')
        return real(*args, **kwargs)
    monkeypatch.setattr(certify, 'run', only_git)
    monkeypatch.setattr(certify, 'gh_json', lambda *args: (_ for _ in ()).throw(AssertionError(args)))
    arguments = [head, '--results', str(results), '--repo', 'owner/project', '--base', moved, '--git-dir', str(repo)]
    code = certify.main([*arguments, '--dry-run'])
    out = capsys.readouterr().out
    assert code == 0 and calls == []
    assert f"'description=v1 base={moved} tree={tree} {COUNTS}'" in out
    assert 'repos/owner/project/statuses/' + head in out and 'context=local-certified' in out
    assert 'state=success' in out and 'dry run, nothing posted' in out
    # Nothing about the machine, the directories, the job or the person.
    posted = out.split('Would run:')[1]
    for private in (str(results), str(repo), os.environ.get('USER') or 'no-user-name', 'full-one'):
        assert private not in posted
    # Without --dry-run the same call posts exactly one status, on the head.
    monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: real(*args, **kwargs) if args[0] == 'git'
                        else calls.append(args) or '')
    assert certify.main(arguments) == 0
    assert calls == [('gh', 'api', '-X', 'POST', f'repos/owner/project/statuses/{head}', '-f', 'state=success',
                      '-f', 'context=local-certified', '-f', f'description=v1 base={moved} tree={tree} {COUNTS}')]


def test_a_refusal_posts_nothing(certify, tested, monkeypatch, capsys):
    repo, results, base, head, moved, result = tested
    calls = []
    real = certify.run
    monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: real(*args, **kwargs) if args[0] == 'git'
                        else calls.append(args) or '')
    code = certify.main([head, '--results', str(results), '--repo', 'owner/project', '--base', moved,
                         '--git-dir', str(repo)])
    assert code == 2 and calls == []
    assert 'refused: no full-suite result' in capsys.readouterr().err


def test_revoking_posts_an_error_status_on_the_head(certify, monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: calls.append(args) or '')
    assert certify.main([HEAD, '--repo', 'owner/project', '--revoke']) == 0
    assert calls == [('gh', 'api', '-X', 'POST', f'repos/owner/project/statuses/{HEAD}', '-f', 'state=error',
                      '-f', 'context=local-certified', '-f', 'description=v1 revoked')]
    # And that status is no certificate to the workflow, and outranks an older success.
    lookup = certify.workflow_lookup()
    with pytest.raises(lookup['NoCertificate']):
        lookup['read_certificate']([status(7), status(8, 'error', 'v1 revoked')], WRITER, HEAD)
    assert certify.main([HEAD, '--repo', 'owner/project', '--revoke', '--dry-run']) == 0 and len(calls) == 1
    assert 'prospective' in certify.__doc__ and 'Re-run all jobs' in certify.__doc__


def test_prepare_publishes_the_merge_commit_and_names_the_job(certify, tested, monkeypatch, capsys, tmp_path):
    repo, results, base, head, moved, result = tested
    source = tmp_path / 'source.git'
    git(tmp_path, 'init', '-q', '--bare', str(source))
    commit, tree = certify.merge_commit(repo, moved, head)
    arguments = [head, '--repo', 'owner/project', '--base', moved, '--git-dir', str(repo), '--tag', 'pr17']
    monkeypatch.setenv('LSMS_CI_SOURCE', str(source))
    monkeypatch.setenv('LSMS_CI_SBATCH', '-A account -p partition')
    assert certify.main([*arguments, '--prepare', '--dry-run']) == 0
    out = capsys.readouterr().out
    assert f'merge {commit}' in out and f'tree  {tree}' in out and 'nothing published or submitted' in out
    assert git(source, 'for-each-ref') == ''
    assert certify.main([*arguments, '--prepare']) == 0
    out = capsys.readouterr().out
    assert git(source, 'rev-parse', 'refs/ci/pr17') == commit
    assert f'sbatch -A account -p partition -J full-pr17 bin/local_suite_full.sbatch pr17 {commit}' in out
    # --submit starts exactly that job, on the merge commit, never on the bare head.
    calls = []
    real = certify.run
    monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: real(*args, **kwargs) if args[0] == 'git'
                        else calls.append(args) or 'Submitted batch job 1')
    assert certify.main([*arguments, '--submit']) == 0
    assert calls == [('sbatch', '-A', 'account', '-p', 'partition', '-J', 'full-pr17',
                      'bin/local_suite_full.sbatch', 'pr17', commit)]
    # A remote is never pushed to, whatever the variable says.
    for remote in ('https://github.com/owner/project.git', 'git@github.com:owner/project.git', 'ssh://host/x.git',
                   'file://' + str(source), str(tmp_path / 'absent')):
        monkeypatch.setenv('LSMS_CI_SOURCE', remote)
        calls.clear()
        monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: real(*args, **kwargs)
                            if args[:2] != ('git', '-C') or 'push' not in args else calls.append(args) or '')
        assert certify.main([*arguments, '--prepare']) == 0 and calls == []
        assert 'not a local directory' in capsys.readouterr().out
    monkeypatch.delenv('LSMS_CI_SOURCE')
    assert certify.main([*arguments, '--prepare']) == 0 and 'LSMS_CI_SOURCE is not set' in capsys.readouterr().out


@pytest.mark.parametrize('pr', [
    {'state': 'closed'}, {'base': {'ref': 'master', 'repo': {'full_name': 'owner/project'}}},
    {'head': {'sha': HEAD, 'repo': {'full_name': 'fork/project'}}}, {'head': {'sha': HEAD, 'repo': None}},
])
def test_only_an_open_same_repository_pull_request_into_development_is_certified(certify, monkeypatch, pr):
    record = {'state': 'open', 'base': {'ref': 'development', 'repo': {'full_name': 'owner/project'}},
              'head': {'sha': HEAD, 'repo': {'full_name': 'owner/project'}}}
    monkeypatch.setattr(certify, 'gh_json', lambda *args: deepcopy(record))
    assert certify.resolve_target('17', 'owner/project') == HEAD
    monkeypatch.setattr(certify, 'gh_json', lambda *args: {**deepcopy(record), **pr})
    with pytest.raises(certify.Refused):
        certify.resolve_target('17', 'owner/project')


JOB = (ROOT / 'bin/local_suite_full.sbatch').read_text(encoding='utf-8')


def test_one_job_runs_the_whole_suite_as_the_full_route_does():
    """The certificate rests on this job alone; it has no site name in it."""
    assert not (ROOT / 'bin/local_suite_data.sbatch').exists()
    assert not [text for text in JOB.splitlines()
                if text.startswith('#SBATCH') and any(word in text for word in ('account', 'partition', 'qos'))]
    assert '/global/' not in JOB and 'savio3' not in JOB and 'co_' not in JOB
    for name in ('LSMS_CI_RESULTS', 'LSMS_CI_SOURCE', 'LSMS_CI_S3_CREDS', 'LSMS_CI_L1'):
        assert name in JOB
    native = next(s for s in STEPS if s.get('id') == 'native_recipe')['run']     # GitHub's full route
    pytest_line = next(text for text in JOB.splitlines() if ' -m pytest ' in text) + next(
        text for text in JOB.splitlines() if text.lstrip().startswith('-n "$N"'))
    # conftest loaded, no marker selection, GitHub's plugin as the only shard, GitHub's limits.
    assert '--noconftest' not in JOB and ' -m requires_s3' not in JOB and 'unshare' not in JOB
    # GitHub's test step does not set it, and 95 tests skip themselves when it is set.
    assert 'LSMS_SKIP_AUTH=' not in JOB and 'LSMS_SKIP_AUTH' not in native and 'LSMS_' not in native
    assert '-p scripts.pr_data_shards --data-shard 1/1 --data-shard-receipt="$B/receipt.json"' in pytest_line
    assert '--dist=loadfile --timeout=600 --timeout-method=thread' in pytest_line
    for setting in ('LSMS_BUILD_WORKERS=1', 'OPENBLAS_NUM_THREADS=1', 'make -j4', "ll.Country('Uganda').shocks()",
                    'install -m 600 "$CREDS" "$CONFIG/s3_creds"', 'DATA=$B/rt/home/.local/share/lsms_library',
                    'CONFIG=$B/rt/config/lsms_library', 'XDG_CONFIG_HOME="$B/rt/config"', 'HOME="$B/rt/home"'):
        assert setting in JOB
    # The run's environment sets no LSMS_* variable but the one GitHub's job sets: the library
    # finds its data root and the credentials at their default places, as on a runner, so a test
    # that starts a child without those variables behaves as it does there.
    import re
    assert set(re.findall(r'\b(LSMS_[A-Z0-9_]+)=', JOB.split('E0=(env -i', 1)[1])) == {'LSMS_BUILD_WORKERS'}
    assert '"$C/full-$TAG.result"' in JOB and '"$C/full-$TAG.receipt.json"' in JOB
    assert 'rc=$rc scope=$SCOPE tree=$TREE' in JOB
    # The tree and the parent are read from the checkout that ran, after the commit is verified.
    assert 'git -C "$W" checkout -q --detach "$SHA"\ntest "$(git -C "$W" rev-parse HEAD)" = "$SHA"\n' \
           "TREE=$(git -C \"$W\" rev-parse 'HEAD^{tree}')\n" in JOB
    assert 'PARENT=$(git -C "$W" rev-parse -q --verify "$SHA^1^{commit}")' in JOB
    assert '--collect-only -q' in JOB and '"$C/full-$TAG.collection.json"' in JOB
    assert '-p scripts.pr_data_shards' in native and '--dist=loadfile' in native and '--timeout=600' in native


@needs_shell
@pytest.mark.parametrize(('arguments', 'scope'), [((), 'full'), (('-k', 'togo'), 'partial'), (('tests/test_a.py',), 'partial')])
def test_the_job_calls_a_narrowed_run_partial(arguments, scope):
    rule = next(text for text in JOB.splitlines() if text.startswith('if [ $# -eq 0 ]'))
    assert rule == 'if [ $# -eq 0 ]; then SCOPE=full; else SCOPE=partial; fi'
    assert JOB.index('shift 2') < JOB.index(rule)             # after the tag and the commit are taken off
    run = subprocess.run(['bash', '-c', rule + '; echo $SCOPE', 'job', *arguments],
                         capture_output=True, text=True, timeout=10)
    assert run.stdout.strip() == scope
