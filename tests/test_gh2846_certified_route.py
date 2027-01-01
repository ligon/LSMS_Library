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
    [status(description=DESCRIPTION.replace('v1', 'v3'))], [status(description=DESCRIPTION.replace('v1', 'V2'))],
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
           for k in ('kind', 'base', 'onto', 'tree', 'id', 'counts')}}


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
        'CERTIFICATE_ONTO': '${{ needs.classify.outputs.certificate_onto }}',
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
         rc=0, scope='scope=full', make=0, shocks=0, limit='timeout=600'):
    return (f'tag {sha} rc={rc} {scope} tree={tree} {limit} prebuild make rc={make} prebuild shocks rc={shocks}  {tail}')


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
        'sha': HEAD, 'tree': TREE, 'passed': 33823, 'skipped': 3331, 'other': 4, 'timeout': 600}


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
    # GitHub's time limit unless the site sets a longer one; the result line records which.
    assert '--dist=loadfile --timeout="$LIMIT" --timeout-method=thread' in pytest_line
    assert 'LIMIT=${LSMS_CI_TIMEOUT:-600}; [[ "$LIMIT" =~ ^[1-9][0-9]{0,5}$ ]]\n' in JOB
    assert JOB.count('--timeout=') == 1 and JOB.index('LIMIT=${LSMS_CI_TIMEOUT:-600}') < JOB.index('--timeout="$LIMIT"')
    assert 'rc=$rc scope=$SCOPE tree=$TREE timeout=$LIMIT $(tr' in JOB
    for setting in ('LSMS_BUILD_WORKERS=1', 'OPENBLAS_NUM_THREADS=1', 'make -j4', "ll.Country('Uganda').shocks()",
                    'install -m 600 "$CREDS" "$CONFIG/s3_creds"', 'DATA=$B/rt/home/.local/share/lsms_library',
                    'CONFIG=$B/rt/config/lsms_library', 'XDG_CONFIG_HOME="$B/rt/config"', 'HOME="$B/rt/home"'):
        assert setting in JOB
    # The run's environment sets no LSMS_* variable but the one GitHub's job sets: the library
    # finds its data root and the credentials at their default places, as on a runner, so a test
    # that starts a child without those variables behaves as it does there.  And LSMS_RUN_NIGHTLY:
    # this job runs the tests marked `nightly` unless told --no-nightly (tests/test_nightly_only_rule.py).
    import re
    assert set(re.findall(r'\b(LSMS_[A-Z0-9_]+)=', JOB.split('E0=(env -i', 1)[1])) == {
        'LSMS_BUILD_WORKERS', 'LSMS_RUN_NIGHTLY'}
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


# ---- a train: several pull requests certified by one run (ruling of 2026-12-31) ---------
#
# One run on the tree the members give together.  Member 1's status names the
# development commit the train starts from; a later member's names the TREE
# development has once the members before it have merged, because GitHub has
# not made that commit yet.  What must hold: a member is certified only when
# GitHub's merge for it is exactly the train's step, and everything else
# (another order, a missing predecessor, a foreign merge, a moved head, altered
# trees) is `full`.

ONTO = 'd' * 40
FIRST = f'v2 base={BASE} tree={TREE} {COUNTS}'
LATER = f'v2 onto={ONTO} tree={TREE} {COUNTS}'


def test_a_train_member_is_a_certificate_of_its_own_kind(lookup):
    read = lookup['read_certificate']
    assert read([status(description=FIRST)], WRITER, HEAD) == {
        'certificate': 'verified', 'certificate_kind': 'train', 'certificate_base': BASE,
        'certificate_tree': TREE, 'certificate_id': '7', 'certificate_counts': COUNTS}
    # A later member names a tree of development, and no commit.
    assert read([status(description=LATER)], WRITER, HEAD) == {
        'certificate': 'verified', 'certificate_kind': 'train', 'certificate_onto': ONTO,
        'certificate_tree': TREE, 'certificate_id': '7', 'certificate_counts': COUNTS}
    # A single certificate is what it was: no kind, no `onto`.
    assert set(read([status()], WRITER, HEAD)) == {'certificate', 'certificate_base', 'certificate_tree',
                                                   'certificate_id', 'certificate_counts'}
    # The newest status decides across the forms, and a revocation outranks a member's status.
    assert read([status(7), status(8, description=LATER)], WRITER, HEAD)['certificate_kind'] == 'train'
    assert 'certificate_kind' not in read([status(9), status(8, description=LATER)], WRITER, HEAD)
    with pytest.raises(lookup['NoCertificate']):
        read([status(8, description=LATER), status(9, 'error', 'v1 revoked')], WRITER, HEAD)


@pytest.mark.parametrize('description', [
    f'v2 base={BASE} onto={ONTO} tree={TREE} {COUNTS}',          # a commit and a tree: one or the other
    f'v2 onto={ONTO} base={BASE} tree={TREE} {COUNTS}',
    f'v2 tree={TREE} {COUNTS}', f'v2 onto={ONTO} {COUNTS}', f'v2 onto= tree={TREE} {COUNTS}',
    f'v2 onto={TREE} tree={TREE} {COUNTS}',                      # a member that changes nothing has no place
    f'v2 onto={ONTO[:39]} tree={TREE} {COUNTS}', f'v2 onto={ONTO.upper()} tree={TREE} {COUNTS}',
    f'v2 onto={ONTO} tree={TREE} tests=37158 passed=0 skipped=3331',
    f'v2 onto={ONTO} tree={TREE} tests=37153 passed=33823 skipped=3331',
    f'v1 onto={ONTO} tree={TREE} {COUNTS}',                      # v1 never names a tree for development
    f'v2 onto={ONTO} tree={TREE} {COUNTS} 2/3', f'v2 onto={ONTO},{BASE} tree={TREE} {COUNTS}',
    LATER + ' ', ' ' + LATER, LATER + '\ncertificate_base=' + BASE, LATER.replace('v2', 'v3'),
    f'v2 onto={ONTO} trees={TREE},{BASE} {COUNTS}',             # no list is read from a description
])
def test_every_other_train_description_is_no_certificate(lookup, description):
    with pytest.raises(lookup['NoCertificate']):
        lookup['read_certificate']([status(description=description)], WRITER, HEAD)


@pytest.mark.parametrize('change', [
    {'state': 'failure'}, {'state': 'pending'}, {'login': 'reader'}, {'login': 'stranger'},
    {'login': 'github-actions[bot]', 'kind': 'Bot'}, {'login': 'writer', 'kind': 'Bot'},
    {'head': 'e' * 40},                                       # posted on another commit: the head moved
    {'context': 'local-certified/train'}, {'identity': '7'},
])
def test_a_train_member_needs_everything_a_single_certificate_needs(lookup, change):
    for description in (FIRST, LATER):
        with pytest.raises(lookup['NoCertificate']):
            lookup['read_certificate']([status(description=description, **change)], WRITER, HEAD)


def test_the_binding_of_a_later_member_compares_two_trees():
    binding = _load(BINDING, 'pr_certified_route_train')
    merge, base_tree = 'e' * 40, ONTO
    assert binding.covers_train(merge, BASE, HEAD, TREE, base_tree, ONTO, TREE) is True
    for onto, tree in ((TREE, TREE), (ONTO, ONTO), (BASE, TREE), (merge, TREE), (ONTO, merge), ('', TREE),
                       (ONTO, ''), (None, TREE), (ONTO[:39], TREE), (ONTO.upper(), TREE), (TREE, ONTO)):
        with pytest.raises(binding.Mismatch):
            binding.covers_train(merge, BASE, HEAD, TREE, base_tree, onto, tree)
    # Development has another tree than the train had before this member.
    with pytest.raises(binding.Mismatch, match='before this member'):
        binding.covers_train(merge, BASE, HEAD, TREE, 'f' * 40, ONTO, TREE)
    # A member that changes nothing: the two trees agree with the checkout and still place nothing.
    with pytest.raises(binding.Mismatch, match='changes nothing'):
        binding.covers_train(merge, BASE, HEAD, TREE, TREE, TREE, TREE)
    for odd in ('', 'refs/heads/development', 'B' * 40, None):
        with pytest.raises(binding.Mismatch):
            binding.covers_train(merge, BASE, HEAD, TREE, odd, odd, TREE)


def test_the_route_step_hands_a_later_member_to_the_script_as_a_train():
    """`onto` is used only when no commit is named; the old seven-argument call is untouched."""
    assert ('if [ -n "${CERTIFICATE_ONTO:-}" ] && [ -z "${CERTIFICATE_BASE:-}" ]; then\n'
            '      binding=(train "$CERTIFICATE_ONTO" "${CERTIFICATE_TREE:-}")\n'
            '    else\n'
            '      binding=("${CERTIFICATE_BASE:-}" "${CERTIFICATE_TREE:-}")\n'
            '    fi\n') in ROUTE
    assert ROUTE.count('pr_certified_route.py" "$PWD" "$EXPECTED_MERGE" "$EXPECTED_BASE" "$EXPECTED_HEAD" "${binding[@]}")') == 1
    assert ROUTE.index('if [ "$mode" = full ] && [ "${CERTIFICATE:-}" = verified ]; then') < ROUTE.index('binding=(train')


TRAIN_MEMBER = {'certificate': 'verified', 'kind': 'train', 'onto': ONTO, 'tree': TREE, 'id': '7', 'counts': COUNTS}


def test_the_gate_says_that_a_train_member_did_not_itself_run_the_suite():
    line = _gate(['certified'] * 4, certificate=TRAIN_MEMBER)
    assert line == (f'certified route, on every shard: local certificate 7, a member of a train (development tree '
                    f"{ONTO}, tree {TREE}); the whole suite passed in one local run on the train's LAST tree, "
                    f"{COUNTS}; this merge's own tree did not run the suite, and no survey-file test ran on GitHub")
    first = _gate(['certified'] * 4, certificate={**TRAIN_MEMBER, 'onto': '', 'base': BASE})
    assert f'a member of a train (development {BASE}, tree {TREE})' in first and 'did not run the suite' in first
    # A single certificate's line is the old one, whether `kind` and `onto` are absent or empty.
    single = _gate(['certified'] * 4)
    assert _gate(['certified'] * 4, certificate={**CERTIFICATE, 'kind': '', 'onto': ''}) == single
    assert 'train' not in single and 'for this merge' in single


@pytest.mark.parametrize('certificate', [
    {**TRAIN_MEMBER, 'base': BASE},                       # a commit and a tree
    {**TRAIN_MEMBER, 'onto': ''}, {**TRAIN_MEMBER, 'onto': None},          # neither
    {**TRAIN_MEMBER, 'kind': ''}, {**TRAIN_MEMBER, 'kind': None},          # a tree, but not called a train
    {**TRAIN_MEMBER, 'kind': 'single'}, {**TRAIN_MEMBER, 'kind': 'Train'}, {**TRAIN_MEMBER, 'kind': 1},
    {**TRAIN_MEMBER, 'onto': 1}, {**TRAIN_MEMBER, 'tree': ''}, {**TRAIN_MEMBER, 'id': ''},
    {**TRAIN_MEMBER, 'counts': None}, {**TRAIN_MEMBER, 'certificate': 'none'},
    {**CERTIFICATE, 'onto': ONTO}, {**CERTIFICATE, 'base': ''}, {**CERTIFICATE, 'kind': 'other'},
])
def test_the_gate_refuses_a_train_member_it_cannot_place(certificate):
    with pytest.raises((ValueError, TypeError)):
        _gate(['certified'] * 4, certificate=certificate)
    for routes in (['certified', 'certified', 'certified', 'full'], ['full'] * 4):
        with pytest.raises((ValueError, TypeError)):
            _gate(routes, certificate=TRAIN_MEMBER)


def test_the_gate_step_reads_a_train_member_from_the_classifier(tmp_path):
    env = {'CLASSIFICATION_RESULT': 'success', 'REQUEST_MODE': 'validate', 'SHARDS_RESULT': 'success',
           'MERGE': 'd' * 40, **{f'ROUTE_{k}': 'certified' for k in range(1, 5)},
           **{f'RECEIPT_{k}': '' for k in range(1, 5)}, 'CERTIFICATE': 'verified', 'CERTIFICATE_TREE': TREE,
           'CERTIFICATE_ID': '7', 'CERTIFICATE_COUNTS': 'tests=1 passed=1 skipped=0'}
    if os.name == 'nt':
        env['SystemRoot'] = os.environ['SystemRoot']
    member = {**env, 'CERTIFICATE_KIND': 'train', 'CERTIFICATE_ONTO': ONTO, 'CERTIFICATE_BASE': ''}
    for given, code in ((member, 0), ({**member, 'CERTIFICATE_BASE': BASE}, 1), ({**member, 'CERTIFICATE_KIND': ''}, 1),
                        ({**member, 'CERTIFICATE_ONTO': ''}, 1), (env, 1)):
        run = subprocess.run([sys.executable, '-I', '-'], input=_inline_source('PR_DATA_SHARD_GATE'),
                             cwd=tmp_path, env=given, capture_output=True, encoding='utf-8', timeout=30)
        assert run.returncode == code, run.stderr
        assert ('a member of a train' in run.stdout) == (code == 0)


def test_the_certifier_and_the_workflow_agree_on_the_form_of_a_member(certify, lookup):
    assert certify.TRAIN.pattern == lookup['TRAIN'].pattern
    widest = {'tests': 999_999, 'passed': 999_998, 'skipped': 1}
    for text in (certify.describe_member(BASE, ONTO, TREE, widest), certify.describe_member(None, ONTO, TREE, widest),
                 certify.describe_member(None, ONTO, TREE, {'tests': 999_999, 'passed': 500_000, 'skipped': 499_999})):
        assert len(text) <= certify.MAX_DESCRIPTION == 140 and lookup['TRAIN'].fullmatch(text)
        assert not lookup['DESCRIPTION'].fullmatch(text)
        assert certify.workflow_lookup()['read_certificate']([status(description=text)], WRITER, HEAD)
    assert certify.describe_member(BASE, ONTO, TREE, widest).startswith(f'v2 base={BASE} tree={TREE} ')
    assert certify.describe_member(None, ONTO, TREE, widest).startswith(f'v2 onto={ONTO} tree={TREE} ')
    for onto, tree, counts in ((ONTO, TREE, {'tests': 10_000_000, 'passed': 1, 'skipped': 1}),
                               (TREE, TREE, widest), (ONTO, TREE[:39], widest)):
        with pytest.raises(certify.Refused):
            certify.describe_member(None, onto, tree, widest if counts is widest else counts)


@pytest.fixture
def group(tmp_path):
    """development, three heads that touch different files, and heads that do not fit a train."""
    repo, results = tmp_path / 'repo', tmp_path / 'results'
    repo.mkdir()
    results.mkdir()
    git(repo, 'init', '-q', '-b', 'development')
    for name in (CHECKOUT, BINDING):                    # the route step reads both from development
        write(repo, name, (ROOT / name).read_text())
    write(repo, 'lsms_library/country.py', 'real_runtime = False\n')
    write(repo, 'shared.py', 'value = 0\n')
    write(repo, 'poetry.lock', 'locked\n')
    write(repo, 'tests/test_touched.py', 'def test_one(): pass\n')
    write(repo, '.github/pr_data_shards.json', json.dumps(RULES))
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development')
    base = git(repo, 'rev-parse', 'HEAD')
    heads = {}
    for name, path, content in (('one', 'one.py', 'one = 1\n'), ('two', 'two.py', 'two = 2\n'),
                                ('three', 'three.py', 'three = 3\n'), ('clash', 'one.py', 'one = -1\n'),
                                ('lock', 'poetry.lock', 'relocked\n'), ('shared', 'shared.py', 'value = 1\n'),
                                ('unshared', 'shared.py', 'value = 0\n'), ('stacked', 'stacked.py', 's = 1\n'),
                                ('foreign', 'foreign.py', 'x = 1\n'),
                                ('comment', 'tests/test_touched.py', 'def test_one(): pass\n# a comment\n'),
                                ('pyproject', 'pyproject.toml', '[project]\n')):
        git(repo, 'checkout', '-q', '-b', name, heads['shared'] if name in ('unshared', 'stacked') else base)
        write(repo, path, content)
        git(repo, 'add', '--all')
        git(repo, 'commit', '-qm', name)
        heads[name] = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', 'two')
    write(repo, 'two.py', 'two = 22\n')
    git(repo, 'commit', '-qam', 'the head of two moves')
    heads['two-moved'] = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', 'development')

    def result(tag, sha, tree, record='pass', parent=None, parent_tests=None, **line_changes):
        (results / f'full-{tag}.result').write_text(line(sha, tree, **line_changes) + '\n')
        if record is not None:
            (results / f'full-{tag}.receipt.json').write_text(json.dumps(receipt()))
        first = parent or git(repo, 'rev-parse', sha + '^1')
        (results / f'full-{tag}.collection.json').write_text(json.dumps(
            {'commit': sha, 'parent': first, 'tested': dict(TESTED), 'parent_tests': dict(parent_tests or TESTED)}))
    return repo, results, base, heads, result


def github_merge(repo, tip, head):
    """The merge GitHub builds: its own commit (another identity and message), parents (tip, head)."""
    tree = git(repo, 'merge-tree', '--write-tree', tip, head)
    return git(repo, 'commit-tree', tree, '-p', tip, '-p', head, '-m', 'Merge pull request'), tree


def route_of(repo, tmp_path, lookup, merge, head, description, status_head=None):
    """The workflow, end to end, for one event: the lookup on the head, then the real route step on the merge."""
    try:
        found = lookup['read_certificate']([status(description=description, head=status_head or head)], WRITER, head)
    except lookup['NoCertificate']:
        found = {'certificate': 'none'}
    runner = tmp_path / f'runner-{len(list(tmp_path.glob("runner-*")))}'
    runner.mkdir()
    git(repo, 'checkout', '--quiet', '--detach', merge)
    env = dict(os.environ, RUNNER_TEMP=str(runner), PYTHONPATH=str(repo), GITHUB_OUTPUT=str(runner / 'output'),
               EXPECTED_MERGE=merge, EVENT_BASE=git(repo, 'rev-parse', merge + '^1'), EXPECTED_HEAD=head)
    for name in ('CERTIFICATE', 'CERTIFICATE_BASE', 'CERTIFICATE_ONTO', 'CERTIFICATE_TREE'):
        env.pop(name, None)
        if name.lower() in found:
            env[name] = found[name.lower()]
    done = subprocess.run(['bash', '--noprofile', '--norc', '-eo', 'pipefail', '-c', ROUTE],
                          cwd=repo, env=env, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, (done.stdout, done.stderr)
    return (runner / 'output').read_text().strip()


def _train(certify, group, names=('one', 'two', 'three')):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in names]
    steps, commit = certify.train_plan(repo, base, chosen)
    result('train', commit, steps[-1][2])
    return chosen, steps, commit, dict(certify.train_certificates(repo, results, chosen, base))


def test_the_chain_is_the_chain_of_githubs_merges_and_the_job_runs_its_last_tree(certify, group):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'two', 'three')]
    steps, commit = certify.train_plan(repo, base, chosen)
    tip, before = base, git(repo, 'rev-parse', base + '^{tree}')
    for head, (member, onto, tree) in zip(chosen, steps):
        tip, built = github_merge(repo, tip, head)
        assert (member, onto, tree) == (head, before, built)
        before = built
    # The commit the job runs: the last tree, development first (the job collects `SHA^1`), then the heads.
    assert git(repo, 'rev-parse', commit + '^{tree}') == steps[-1][2] == git(repo, 'rev-parse', tip + '^{tree}')
    assert git(repo, 'show', '-s', '--format=%P', commit).split() == [base, *chosen]
    assert sorted(git(repo, 'ls-tree', '--name-only', commit).split())[-3:] == ['tests', 'three.py', 'two.py']
    assert certify.train_plan(repo, base, chosen) == (steps, commit)              # same inputs, same commit
    assert certify.train_plan(repo, base, chosen[::-1])[1] != commit              # the order is part of it
    assert 'local-certified' in git(repo, 'show', '-s', '--format=%an %ae', commit)
    assert git(repo, 'status', '--porcelain') == '' and git(repo, 'rev-parse', 'HEAD') == base
    # Each step is merged on the step before it, not on development: a later member may build on an earlier one.
    stacked, _ = certify.train_plan(repo, base, [heads['shared'], heads['stacked'], heads['one']])
    assert stacked[1][1:] == (git(repo, 'rev-parse', heads['shared'] + '^{tree}'),
                              git(repo, 'rev-parse', heads['stacked'] + '^{tree}'))


def test_one_run_certifies_every_member_and_names_each_step_by_tree(certify, group, capsys):
    repo, results, base, heads, result = group
    chosen, steps, commit, members = _train(certify, group)
    assert list(members) == chosen
    trees = [step[2] for step in steps]
    assert members[chosen[0]] == f'v2 base={base} tree={trees[0]} {COUNTS}'          # as v1 names its merge
    assert members[chosen[1]] == f'v2 onto={trees[0]} tree={trees[1]} {COUNTS}'
    assert members[chosen[2]] == f'v2 onto={trees[1]} tree={trees[2]} {COUNTS}'
    assert 'the trees between were not tested' in capsys.readouterr().out
    # The first member's step is the very merge a single certificate would name.
    assert certify.merge_tree(repo, base, chosen[0]) == trees[0]


@needs_shell
def test_members_landing_in_order_are_each_certified_and_nothing_else_is(certify, group, lookup, tmp_path):
    repo, results, base, heads, result = group
    chosen, steps, commit, members = _train(certify, group)
    one, two, three = chosen

    def route(merge, head, member=None, **more):
        return route_of(repo, tmp_path, lookup, merge, head, members[member or head], **more)
    landed_one, _ = github_merge(repo, base, one)
    landed_two, _ = github_merge(repo, landed_one, two)
    landed_three, tree = github_merge(repo, landed_two, three)
    # In order, each on the merge GitHub made for the member before it.
    assert route(landed_one, one) == 'mode=certified'
    assert route(landed_two, two) == 'mode=certified'
    assert route(landed_three, three) == 'mode=certified'
    assert tree == steps[-1][2]                                   # development ends on the tree that ran
    # A predecessor that has not landed: the member's merge sits on another tree of development.
    assert route(github_merge(repo, base, two)[0], two) == 'mode=full'
    assert route(github_merge(repo, base, three)[0], three) == 'mode=full'
    assert route(github_merge(repo, landed_one, three)[0], three) == 'mode=full'       # the second is missing
    # A foreign merge into development: before the train, and between two members.
    beside = github_merge(repo, base, heads['foreign'])[0]
    assert route(github_merge(repo, beside, one)[0], one) == 'mode=full'
    between = github_merge(repo, landed_one, heads['foreign'])[0]
    assert route(github_merge(repo, between, two)[0], two) == 'mode=full'
    after = github_merge(repo, github_merge(repo, between, two)[0], three)[0]
    assert route(after, three) == 'mode=full'                       # and every member after it
    # A head that moved after certification: its statuses stayed on the old commit ...
    moved = github_merge(repo, landed_one, heads['two-moved'])[0]
    assert route(moved, heads['two-moved'], member=two, status_head=two) == 'mode=full'
    # ... and even a status copied to the new head names a tree this merge does not have.
    assert route(moved, heads['two-moved'], member=two) == 'mode=full'
    # Altered trees: another member's status, or a status whose two trees are exchanged.
    assert route(landed_two, two, member=three) == 'mode=full'
    assert route(landed_three, three, member=two) == 'mode=full'
    assert route(landed_two, two, member=one) == 'mode=full'       # the first member's, naming the starting commit
    onto, tree = lookup['TRAIN'].fullmatch(members[two]).group(2, 3)
    for tampered in (members[two].replace(onto, 'X' * 40).replace(tree, onto).replace('X' * 40, tree),
                     members[two].replace(tree, steps[-1][2]), members[two].replace(onto, steps[-1][2]),
                     members[two].replace('onto=' + onto, 'base=' + landed_one),      # a commit, as a single names it:
                     members[two].replace(onto, git(repo, 'rev-parse', base + '^{tree}'))):
        expected = 'mode=certified' if 'base=' + landed_one in tampered else 'mode=full'
        assert route_of(repo, tmp_path, lookup, landed_two, two, tampered) == expected
    # (the one accepted above is no tampering: it names the exact commit and the exact tree of this merge.)


@needs_shell
def test_another_order_is_refused_until_development_is_on_a_tree_of_the_train(certify, group, lookup, tmp_path):
    """Order is known by tree.  Out of order, each member is `full`; the next is certified only if
    development has arrived, all the same, on exactly the tree the train had before it."""
    repo, results, base, heads, result = group
    chosen, steps, commit, members = _train(certify, group)
    one, two, three = chosen
    two_first, _ = github_merge(repo, base, two)
    assert route_of(repo, tmp_path, lookup, two_first, two, members[two]) == 'mode=full'
    then_one, tree = github_merge(repo, two_first, one)
    assert route_of(repo, tmp_path, lookup, then_one, one, members[one]) == 'mode=full'
    # The members touch different files, so development now has the tree the train has after two members.
    assert tree == steps[1][2]
    assert route_of(repo, tmp_path, lookup, github_merge(repo, then_one, three)[0], three, members[three]) == 'mode=certified'
    # With only the second member landed, development is on no tree of the train.
    assert route_of(repo, tmp_path, lookup, github_merge(repo, two_first, three)[0], three, members[three]) == 'mode=full'


@needs_shell
def test_a_development_commit_whose_script_predates_trains_validates_a_member_in_full(certify, group, lookup, tmp_path):
    repo, results, base, heads, result = group
    chosen, steps, commit, members = _train(certify, group)
    landed_one, _ = github_merge(repo, base, chosen[0])
    # Development as it was before trains: a binding script that knows the six-value call only.
    git(repo, 'checkout', '-q', '--detach', landed_one)
    write(repo, BINDING, "import sys\nif len(sys.argv) != 7:\n    raise SystemExit(1)\n"
                         "print('certified', *sys.argv[2:5], sys.argv[6])\n")
    git(repo, 'commit', '-qam', 'the older script')
    older = git(repo, 'rev-parse', 'HEAD')
    assert git(repo, 'rev-parse', older + '^{tree}') != steps[0][2]
    merge = git(repo, 'commit-tree', steps[1][2], '-p', older, '-p', chosen[1], '-m', 'merge')
    assert route_of(repo, tmp_path, lookup, merge, chosen[1], members[chosen[1]]) == 'mode=full'


@needs_shell
def test_the_script_checks_a_later_member_against_the_checkout_itself(certify, group, tmp_path):
    repo, results, base, heads, result = group
    chosen, steps, commit, members = _train(certify, group)
    landed_one, _ = github_merge(repo, base, chosen[0])
    merge, tree = github_merge(repo, landed_one, chosen[1])
    git(repo, 'checkout', '-q', '--detach', merge)
    policy = tmp_path / 'policy'
    policy.mkdir()
    for name in (BINDING, CHECKOUT):
        shutil.copy(ROOT / name, policy / Path(name).name)
    onto = steps[0][2]
    command = [sys.executable, '-I', str(policy / 'pr_certified_route.py'), str(repo), merge, landed_one, chosen[1]]
    good = subprocess.run([*command, 'train', onto, tree], capture_output=True, text=True, timeout=30)
    assert (good.returncode, good.stdout) == (0, f'certified {merge} {landed_one} {chosen[1]} {tree}\n')
    for arguments in (['train', tree, tree], ['train', onto, onto], ['train', tree, onto], ['train', landed_one, tree],
                      ['train', onto], ['train', onto, tree, tree], ['Train', onto, tree], ['tree', onto, tree],
                      [onto, tree], [onto, tree, 'train'], ['train', tree], [landed_one, onto, tree]):
        refused = subprocess.run([*command, *arguments], capture_output=True, text=True, timeout=30)
        assert refused.returncode == 1 and not refused.stdout, arguments
    # The single form still answers for this merge, by commit.
    single = subprocess.run([*command, landed_one, tree], capture_output=True, text=True, timeout=30)
    assert (single.returncode, single.stdout) == (0, good.stdout)
    write(repo, 'untracked.py', 'x = 1\n')
    dirty = subprocess.run([*command, 'train', onto, tree], capture_output=True, text=True, timeout=30)
    assert dirty.returncode == 1 and not dirty.stdout
    (repo / 'untracked.py').unlink()
    # A later member whose merge changes a file the local run takes on trust: both trees are the
    # checkout's, and it is still not covered.  The certifier refuses such a train, but a status
    # can be posted by hand, and this is the check that is enforced.
    for name in ('pyproject', 'lock'):
        merge, tree = github_merge(repo, landed_one, heads[name])
        git(repo, 'checkout', '-q', '--detach', merge)
        call = [*command[:4], merge, landed_one, heads[name], 'train', onto, tree]
        trusted = subprocess.run(call, capture_output=True, text=True, timeout=30)
        assert trusted.returncode == 1 and not trusted.stdout
        assert 'changes what the local run takes on trust' in trusted.stderr


@needs_shell
def test_a_later_member_that_changes_a_trusted_file_is_validated_in_full(certify, group, lookup, tmp_path):
    repo, results, base, heads, result = group
    landed_one, before = github_merge(repo, base, heads['one'])
    for name, expected in (('pyproject', 'mode=full'), ('lock', 'mode=full'), ('two', 'mode=certified')):
        merge, tree = github_merge(repo, landed_one, heads[name])
        description = f'v2 onto={before} tree={tree} {COUNTS}'
        assert route_of(repo, tmp_path, lookup, merge, heads[name], description) == expected
    # The first member, named by commit, is held to the same.
    merge, tree = github_merge(repo, base, heads['pyproject'])
    assert route_of(repo, tmp_path, lookup, merge, heads['pyproject'], f'v2 base={base} tree={tree} {COUNTS}') == 'mode=full'


@pytest.mark.parametrize(('names', 'message'), [
    (('one',), 'at least two members'),
    (('one', 'two', 'one'), 'same head commit twice'),
    (('one', 'clash', 'two'), r'member 2 \([0-9a-f]{40}\) cannot be merged after the members before it'),
    (('two', 'one', 'clash'), r'member 3 \([0-9a-f]{40}\) cannot be merged'),
    (('one', 'lock', 'two'), r'member 2 \([0-9a-f]{40}\) changes what the local run takes on trust \(poetry.lock\)'),
    (('shared', 'unshared'), r'member 2 \([0-9a-f]{40}\) leaves development on a tree it already had'),
    (('one', 'shared', 'unshared'), r'member 3 \([0-9a-f]{40}\) leaves development on a tree it already had'),
    (('one', 'unknown'), 'member 2 .* is not in this repository'),
    (('one', 'short'), 'member 2 .* full 40-character'),
])
def test_a_train_that_cannot_be_built_is_refused_before_any_run(certify, group, names, message):
    repo, results, base, heads, result = group
    heads = {**heads, 'unknown': 'e' * 40, 'short': heads['two'][:12]}
    with pytest.raises(certify.Refused, match=message):
        certify.train_plan(repo, base, [heads[name] for name in names])
    # A head that is already in development changes nothing either.
    with pytest.raises(certify.Refused, match='member 2 .* already had'):
        certify.train_plan(repo, heads['one'], [heads['two'], heads['one']])


@pytest.mark.parametrize(('fault', 'message'), [
    ('no-result', 'no full-suite result'), ('failed', 'pytest exited'), ('partial', 'scope=full'),
    ('a-test-failed', 'pytest reported 1 failed'), ('prebuild', 'prebuild did not exit 0'),
    ('no-receipt', 'left no receipt'), ('newer-failure', 'pytest exited'),
    # Only the last tree counts: a pass of a tree between, or of one member alone, certifies nobody.
    ('ran-a-step-between', 'no full-suite result'), ('ran-the-first-member', 'no full-suite result'),
    # The chain's own last merge has the right tree, but the job compared its collection with the step before.
    ('ran-the-chain-tip', 'not a merge onto the named development commit'),
    ('collection-other-parent', 'another development commit'),
    ('head-moved', 'no full-suite result'), ('development-moved', 'no full-suite result'),
    ('member-added', 'no full-suite result'), ('member-dropped', 'no full-suite result'),
])
def test_a_train_is_certified_only_by_a_complete_run_of_its_last_tree(certify, group, fault, message):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'two', 'three')]
    steps, commit = certify.train_plan(repo, base, chosen)
    last = steps[-1][2]
    asked, onto = list(chosen), base
    if fault == 'failed': result('train', commit, last, rc=1)
    elif fault == 'partial': result('train', commit, last, scope='scope=partial')
    elif fault == 'a-test-failed': result('train', commit, last, tail='1 failed, 33822 passed, 3331 skipped, 4 xfailed in 9s')
    elif fault == 'prebuild': result('train', commit, last, shocks=1)
    elif fault == 'no-receipt': result('train', commit, last, record=None)
    elif fault == 'newer-failure':
        result('train', commit, last)
        result('again', commit, last, rc=1)
        os.utime(results / 'full-again.result', (2_000_000_000, 2_000_000_000))
    elif fault == 'ran-a-step-between':
        between = certify.train_plan(repo, base, chosen[:2])[1]
        result('train', between, steps[1][2])
    elif fault == 'ran-the-first-member':
        result('train', *certify.merge_commit(repo, base, chosen[0]))
    elif fault == 'ran-the-chain-tip':
        tip = base
        for head in chosen:
            tip, tree = certify.merge_commit(repo, tip, head)
        assert tree == last
        result('train', tip, last)
    elif fault == 'collection-other-parent': result('train', commit, last, parent=chosen[0])
    elif fault != 'no-result':
        result('train', commit, last)
    if fault == 'head-moved': asked[1] = heads['two-moved']
    elif fault == 'development-moved': onto = github_merge(repo, base, heads['foreign'])[0]
    elif fault == 'member-added': asked.append(heads['shared'])
    elif fault == 'member-dropped': asked.pop()
    with pytest.raises(certify.Refused, match=message):
        certify.train_certificates(repo, results, asked, onto)


def test_in_a_train_a_file_that_collects_fewer_tests_must_be_changed_by_a_member_and_named(certify, group, capsys):
    """One member can lose tests in a file only another member touches: neither diff shows it."""
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'comment', 'two')]       # `one` changes no test file
    steps, commit = certify.train_plan(repo, base, chosen)
    last = steps[-1][2]
    more = dict(TESTED, **{'tests/test_touched.py': 50})               # the file collects 40 in the train
    result('train', commit, last, parent_tests=more)
    with pytest.raises(certify.Refused, match=r'tests/test_touched.py: 40, was 50; changed by member 2\b'):
        certify.train_certificates(repo, results, chosen, base)
    assert len(certify.train_certificates(repo, results, chosen, base, ('tests/test_touched.py',))) == 3
    assert ('fewer tests collected, allowed by --allow-fewer: tests/test_touched.py: 40, was 50; changed by member 2\n'
            in capsys.readouterr().out)
    # The other direction: no member changes the file.  Naming it does not help.
    others = [heads[name] for name in ('one', 'two', 'three')]
    steps, commit = certify.train_plan(repo, base, others)
    result('train', commit, steps[-1][2], parent_tests=more)
    for allow in ((), ('tests/test_touched.py',)):
        with pytest.raises(certify.Refused, match='no member changes collect fewer.*\n.*tests/test_touched.py: 40, was 50'):
            certify.train_certificates(repo, results, others, base, allow)
    # A file that vanished is a loss too; and a name that excuses nothing is refused.
    result('train', commit, steps[-1][2], parent_tests=dict(TESTED, **{'tests/test_gone.py': 7}))
    with pytest.raises(certify.Refused, match='tests/test_gone.py: 0, was 7'):
        certify.train_certificates(repo, results, others, base)
    result('train', commit, steps[-1][2])
    with pytest.raises(certify.Refused, match='--allow-fewer names files that collect no fewer tests: tests/test_a.py'):
        certify.train_certificates(repo, results, others, base, ('tests/test_a.py',))
    # Several members change it: all are named.
    both = [heads['comment'], heads['one'], heads['two']]
    steps, commit = certify.train_plan(repo, base, both)
    result('train', commit, steps[-1][2], parent_tests=more)
    with pytest.raises(certify.Refused, match='changed by member 1\n|changed by member 1$'):
        certify.train_certificates(repo, results, both, base)


def test_allow_fewer_is_given_on_the_command_line_and_only_for_a_train(certify, group, monkeypatch, capsys):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'comment', 'two')]
    steps, commit = certify.train_plan(repo, base, chosen)
    result('train', commit, steps[-1][2], parent_tests=dict(TESTED, **{'tests/test_touched.py': 50}))
    calls = _calls(certify, monkeypatch)
    arguments = ['--results', str(results), '--repo', 'owner/project', '--base', base, '--git-dir', str(repo)]
    assert certify.main(['--train', *chosen, *arguments]) == 2 and calls == []
    assert '--allow-fewer FILE' in capsys.readouterr().err
    assert certify.main(['--train', *chosen, *arguments, '--allow-fewer', 'tests/test_touched.py']) == 0
    assert len(calls) == 3
    out = capsys.readouterr().out
    assert 'allowed by --allow-fewer: tests/test_touched.py: 40, was 50; changed by member 2' in out
    # The one command that withdraws the train is printed with the statuses.
    assert f"withdraw every member at once:\n  scripts/certify_local.py --train {' '.join(chosen)} --revoke" in out
    calls.clear()
    assert certify.main([chosen[0], *arguments, '--allow-fewer', 'tests/test_touched.py']) == 2 and calls == []
    assert '--allow-fewer is for a train' in capsys.readouterr().err


def _calls(certify, monkeypatch, fail_after=None):
    calls, real = [], certify.run

    def run(*args, **kwargs):
        if args[0] == 'git':
            return real(*args, **kwargs)
        if fail_after is not None and len(calls) >= fail_after:
            raise certify.Refused('gh api -X ... failed: HTTP 502')
        calls.append(args)
        return 'Submitted batch job 1'
    monkeypatch.setattr(certify, 'run', run)
    return calls


def test_a_train_posts_one_status_on_each_head_last_member_first(certify, group, monkeypatch, capsys):
    repo, results, base, heads, result = group
    chosen, steps, commit, members = _train(certify, group)
    capsys.readouterr()
    monkeypatch.setattr(certify, 'gh_json', lambda *args: (_ for _ in ()).throw(AssertionError(args)))
    arguments = ['--train', *chosen, '--results', str(results), '--repo', 'owner/project', '--base', base,
                 '--git-dir', str(repo)]
    calls = _calls(certify, monkeypatch)
    assert certify.main([*arguments, '--dry-run']) == 0 and calls == []
    out = capsys.readouterr().out
    assert out.count('dry run, nothing posted') == 3 and 'the trees between were not tested' in out
    for head in chosen:
        assert f'repos/owner/project/statuses/{head}' in out and f"'description={members[head]}'" in out
    posted = ''.join(out.split('Would run:')[1:])
    for private in (str(results), str(repo), os.environ.get('USER') or 'no-user-name', 'full-train', commit):
        assert private not in posted
    assert certify.main(arguments) == 0
    assert calls == [('gh', 'api', '-X', 'POST', f'repos/owner/project/statuses/{head}', '-f', 'state=success',
                      '-f', 'context=local-certified', '-f', f'description={members[head]}')
                     for head in reversed(chosen)]
    # Posting that stops half way leaves the LAST members certified, which nobody reaches before the first.
    calls = _calls(certify, monkeypatch, fail_after=1)
    assert certify.main(arguments) == 2
    assert [call[4] for call in calls] == [f'repos/owner/project/statuses/{chosen[2]}']
    assert 'posted on 1 of 3 heads' in capsys.readouterr().err


@pytest.mark.parametrize(('targets', 'flags', 'message'), [
    (('17', '18', '17'), ['--train'], 'same pull request twice'),
    (('17', '18'), [], 'only with --train'),
    (('17',), ['--train'], 'at least two members'),
    (('17', 'seventeen'), ['--train'], 'pull request number or a full commit id'),
])
def test_a_train_names_each_member_once_and_says_that_it_is_a_train(certify, group, monkeypatch, capsys,
                                                                    targets, flags, message):
    repo, results, base, heads, result = group
    numbers = {'17': heads['one'], '18': heads['two']}
    monkeypatch.setattr(certify, 'resolve_target', lambda target, name, landed=False: numbers.get(target) or
                        (_ for _ in ()).throw(certify.Refused('give a pull request number or a full commit id')))
    calls = _calls(certify, monkeypatch)
    code = certify.main([*targets, *flags, '--results', str(results), '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo)])
    assert code == 2 and calls == [] and message in capsys.readouterr().err


def test_two_pull_requests_with_one_head_are_one_member(certify, group, monkeypatch, capsys):
    repo, results, base, heads, result = group
    monkeypatch.setattr(certify, 'resolve_target', lambda target, name, landed=False: heads['one'])
    calls = _calls(certify, monkeypatch)
    assert certify.main(['17', '18', '--train', '--prepare', '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo)]) == 2
    assert calls == [] and 'same head commit twice' in capsys.readouterr().err


def test_a_refused_train_posts_nothing(certify, group, monkeypatch, capsys):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'two', 'three')]
    steps, commit = certify.train_plan(repo, base, chosen)
    result('train', commit, steps[-1][2], rc=1)
    calls = _calls(certify, monkeypatch)
    assert certify.main(['--train', *chosen, '--results', str(results), '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo)]) == 2
    assert calls == [] and 'is not a complete pass: pytest exited with rc=1' in capsys.readouterr().err


def test_a_train_is_revoked_whole_or_one_head_at_a_time(certify, monkeypatch, capsys):
    calls = _calls(certify, monkeypatch)
    heads = ['a' * 40, 'b' * 40, 'c' * 40]
    assert certify.main(['--train', *heads, '--repo', 'owner/project', '--revoke']) == 0
    assert calls == [('gh', 'api', '-X', 'POST', f'repos/owner/project/statuses/{head}', '-f', 'state=error',
                      '-f', 'context=local-certified', '-f', 'description=v1 revoked') for head in heads]
    calls.clear()
    assert certify.main([heads[1], '--repo', 'owner/project', '--revoke']) == 0 and len(calls) == 1
    assert calls[0][4] == f'repos/owner/project/statuses/{heads[1]}'
    # A revoked member is no certificate; the members after it then meet a development they do not name.
    lookup = certify.workflow_lookup()
    with pytest.raises(lookup['NoCertificate']):
        lookup['read_certificate']([status(7, description=LATER), status(8, 'error', 'v1 revoked')], WRITER, HEAD)
    assert certify.main(['--train', *heads, '--repo', 'owner/project', '--revoke', '--dry-run']) == 0 and len(calls) == 1
    for words in ('Only the last tree was tested', 'with nothing else merging in between', 'validated in\n  full',
                  'REVOKE THE WHOLE TRAIN', 'A status is a standing offer', '--allow-fewer FILE',
                  'bin/local_suite_full.sbatch TAG <tip>', 'GitHub\'s full route would kill at 600 s'):
        assert words in certify.__doc__, words


def test_a_train_is_revoked_by_number_after_its_first_members_have_landed(certify, monkeypatch, capsys):
    """Merged pull requests are closed; withdrawing the train must still reach every head."""
    heads = {'17': 'a' * 40, '18': 'b' * 40, '19': 'c' * 40}

    def gh_json(path):
        number = path.rsplit('/', 1)[1]
        return {'state': 'closed' if number in ('17', '18') else 'open',
                'base': {'ref': 'development', 'repo': {'full_name': 'owner/project'}},
                'head': {'sha': heads[number], 'repo': {'full_name': 'owner/project'}}}
    monkeypatch.setattr(certify, 'gh_json', gh_json)
    calls = _calls(certify, monkeypatch)
    assert certify.main(['--train', '17', '18', '19', '--repo', 'owner/project', '--revoke']) == 0
    assert [(call[4], call[6]) for call in calls] == [
        (f'repos/owner/project/statuses/{head}', 'state=error') for head in heads.values()]
    # Only revoking reaches a closed pull request: nothing is prepared, certified or checked for one.
    calls.clear()
    for flags in (['--prepare'], ['--submit'], [], ['--dry-run'], ['--check']):
        assert certify.main(['--train', '17', '18', '19', '--repo', 'owner/project', *flags]) == 2
    assert calls == [] and 'pull request #17 is not open' in capsys.readouterr().err
    # A fork or another base is refused for revoking too.
    monkeypatch.setattr(certify, 'gh_json', lambda path: {
        'state': 'closed', 'base': {'ref': 'development', 'repo': {'full_name': 'owner/project'}},
        'head': {'sha': 'a' * 40, 'repo': {'full_name': 'fork/project'}}})
    assert certify.main(['17', '--repo', 'owner/project', '--revoke']) == 2 and calls == []


def test_preparing_a_train_publishes_one_commit_and_names_one_job(certify, group, monkeypatch, capsys, tmp_path):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'two', 'three')]
    steps, commit = certify.train_plan(repo, base, chosen)
    source = tmp_path / 'source.git'
    git(tmp_path, 'init', '-q', '--bare', str(source))
    monkeypatch.setenv('LSMS_CI_SOURCE', str(source))
    monkeypatch.setenv('LSMS_CI_SBATCH', '-A account -p partition')
    arguments = ['--train', *chosen, '--repo', 'owner/project', '--base', base, '--git-dir', str(repo)]
    assert certify.main([*arguments, '--prepare', '--dry-run']) == 0
    out = capsys.readouterr().out
    assert git(source, 'for-each-ref') == '' and 'nothing published or submitted' in out
    assert f'train {commit}' in out and f'tree  {steps[-1][2]}' in out and 'the trees between are not tested' in out
    for place, (head, onto, tree) in enumerate(steps, 1):
        assert f'member {place}: head {head}\n          onto tree {onto}\n          tree      {tree}' in out
    tag = f'train3-{commit[:9]}-{base[:9]}'
    calls = _calls(certify, monkeypatch)
    assert certify.main([*arguments, '--submit']) == 0
    assert git(source, 'rev-parse', f'refs/ci/{tag}') == commit           # the heads come with it, as its parents
    assert git(source, 'show', '-s', '--format=%P', commit).split() == [base, *chosen]
    assert calls == [('sbatch', '-A', 'account', '-p', 'partition', '-J', f'full-{tag}',
                      'bin/local_suite_full.sbatch', tag, commit)]            # one job, on the last tree
    assert certify.main([*arguments, '--prepare', '--tag', 'x/y']) == 2
    # A train that cannot be built publishes nothing and starts nothing.
    calls.clear()
    assert certify.main(['--train', heads['one'], heads['clash'], '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo), '--submit']) == 2
    assert calls == [] and 'member 2' in capsys.readouterr().err


def test_checking_a_train_reads_every_head(certify, monkeypatch, capsys):
    heads = ['a' * 40, 'b' * 40]
    described = {heads[0]: FIRST.replace(BASE, 'e' * 40), heads[1]: LATER}
    seen = []

    def gh_json(path):
        seen.append(path)
        if '/commits/' in path:
            head = path.split('/commits/')[1].split('/')[0]
            return [status(description=described[head], head=head)]
        return {'permission': 'write', 'user': {'login': 'writer', 'type': 'User'}}
    monkeypatch.setattr(certify, 'gh_json', gh_json)
    assert certify.main(['--train', *heads, '--repo', 'owner/project', '--check']) == 0
    out = capsys.readouterr().out
    assert f'{heads[1]}: certificate=verified certificate_kind=train certificate_onto={ONTO}' in out
    assert f'{heads[0]}: certificate=verified certificate_kind=train certificate_base={"e" * 40}' in out
    assert [path for path in seen if '/commits/' in path] == [
        f'repos/owner/project/commits/{head}/statuses?per_page=100' for head in heads]
    described[heads[1]] = 'v1 revoked'
    assert certify.main(['--train', *heads, '--repo', 'owner/project', '--check']) == 1


def test_the_job_is_the_single_job_and_compares_with_the_first_parent():
    """A train needs no other job: its commit's first parent is the development commit it starts from."""
    assert 'PARENT=$(git -C "$W" rev-parse -q --verify "$SHA^1^{commit}")' in JOB
    assert "the\n# commit of the train's LAST tree, whose first parent is the development commit" in JOB


# ---- the per-test time limit is a site setting, never below GitHub's -------------------

@pytest.mark.parametrize(('limit', 'seconds'), [('timeout=600', 600), ('timeout=601', 601), ('timeout=1200', 1200),
                                                ('timeout=999999', 999999)])
def test_a_run_with_githubs_time_limit_or_a_longer_one_is_read(certify, limit, seconds):
    assert certify.parse_result(line(HEAD, TREE, limit=limit))['timeout'] == seconds
    assert certify.MIN_TIMEOUT == 600
    native = next(s for s in STEPS if s.get('id') == 'native_recipe')['run']
    assert f'--timeout={certify.MIN_TIMEOUT}' in native                      # GitHub's own limit


@pytest.mark.parametrize('limit', ['timeout=599', 'timeout=60', 'timeout=1', 'timeout=0', 'timeout=-1', 'timeout=',
                                   'timeout=600s', 'timeout=6e2', 'timeout=0600', 'timeout=1000000',
                                   'timeout=600 timeout=600', 'timeout=1200 timeout=60', 'timeout=60 timeout=1200',
                                   # The limit must be named: a line of the job as first merged, or a field the
                                   # reader does not know, is not read as GitHub's 600.
                                   '', 'Timeout=30', 'TIMEOUT=600', 'timeout:600', 'xtimeout=600', '--timeout=600',
                                   'limit=600', 'timeout=600.0', 'timeout=+600', 'timeout=inf'])
def test_a_run_with_a_shorter_unnamed_or_unreadable_time_limit_is_refused(certify, limit):
    with pytest.raises(certify.Refused, match='time limit'):
        certify.parse_result(line(HEAD, TREE, limit=limit))


def test_the_certifier_shows_the_limit_and_refuses_a_short_one(certify, tested, capsys):
    repo, results, base, head, moved, result = tested
    commit, tree = certify.merge_commit(repo, moved, head)
    result('one', line(commit, tree, limit='timeout=1200'), receipt())
    assert certify.certificate(repo, results, head, moved) == f'v1 base={moved} tree={tree} {COUNTS}'
    assert 'per-test time limit of the run: 1200 s (GitHub: 600 s)' in capsys.readouterr().out
    result('one', line(commit, tree, limit='timeout=300'), receipt())
    _refused(certify, repo, results, head, moved, 'the per-test time limit was 300 s')
    # The limit is not part of what is posted: a status holds identities and counts only.
    assert 'timeout' not in certify.describe(BASE, TREE, {'tests': 3, 'passed': 2, 'skipped': 1, 'timeout': 1200})


def test_a_train_shows_the_limit_and_refuses_a_short_one(certify, group, capsys):
    repo, results, base, heads, result = group
    chosen = [heads[name] for name in ('one', 'two', 'three')]
    steps, commit = certify.train_plan(repo, base, chosen)
    last = steps[-1][2]
    (results / 'full-train.result').write_text(line(commit, last, limit='timeout=900') + '\n')
    (results / 'full-train.receipt.json').write_text(json.dumps(receipt()))
    (results / 'full-train.collection.json').write_text(json.dumps(
        {'commit': commit, 'parent': base, 'tested': dict(TESTED), 'parent_tests': dict(TESTED)}))
    assert len(certify.train_certificates(repo, results, chosen, base)) == 3
    assert 'per-test time limit of the run: 900 s' in capsys.readouterr().out
    (results / 'full-train.result').write_text(line(commit, last, limit='timeout=599') + '\n')
    with pytest.raises(certify.Refused, match='the per-test time limit was 599 s'):
        certify.train_certificates(repo, results, chosen, base)


@needs_shell
@pytest.mark.parametrize(('setting', 'limit'), [(None, '600'), ('1200', '1200'), ('600', '600'), ('0', None),
                                                ('', '600'), ('12m', None), ('-1', None), ('600 -x', None)])
def test_the_job_takes_its_time_limit_from_the_site_and_refuses_what_is_not_a_number(setting, limit):
    rule = next(text for text in JOB.splitlines() if text.startswith('LIMIT='))
    env = {'PATH': os.environ['PATH'], **({} if setting is None else {'LSMS_CI_TIMEOUT': setting})}
    run = subprocess.run(['bash', '-euo', 'pipefail', '-c', rule + '; echo "$LIMIT"'], env=env,
                         capture_output=True, text=True, timeout=10)
    assert (run.stdout.strip() or None, run.returncode == 0) == (limit, limit is not None)
