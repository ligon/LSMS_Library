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
CHECKOUT = '.github/scripts/pr_data_checkout.py'
HEAD, BASE, TREE = 'a' * 40, 'b' * 40, 'c' * 40
DESCRIPTION = f'v1 base={BASE} tree={TREE} unit=29141/9413 data=9400/12'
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
        'certificate_id': '7', 'certificate_counts': 'unit=29141/9413 data=9400/12'}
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
    [status(description=DESCRIPTION.replace('unit=29141', 'unit=0'))],
    [status(description=DESCRIPTION.replace('data=9400', 'data=0'))],
    [status(description=f'v1 base={BASE} tree={TREE} unit=1/1')],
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
                   {'permission': 'write'}, {'permission': 'maintain', 'user': {'login': 'writer', 'type': 'User'}},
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
    if variant != 'base-without-route':
        write(repo, BINDING, (ROOT / BINDING).read_text())
    if variant == 'base-route-is-a-link':
        (repo / BINDING).unlink()
        write(repo, 'marker_policy.py', PYTHON_MARKER)
        (repo / BINDING).symlink_to('../../marker_policy.py')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development')
    base = git(repo, 'rev-parse', 'HEAD')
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
    ('head-replaces-route', 'certified'),       # development's script decides, not the pull request's
    ('no-certificate', 'full'), ('lookup-skipped', 'full'), ('unset', 'full'), ('unverified-fields', 'full'),
    ('wrong-base', 'full'), ('older-base', 'full'), ('wrong-tree', 'full'), ('empty-fields', 'full'),
    ('injected', 'full'),
    ('base-without-route', 'full'),             # the pull request that introduces the route
    ('base-route-is-a-link', 'full'),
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


CERTIFICATE = {'certificate': 'verified', 'base': BASE, 'tree': TREE, 'id': '7', 'counts': 'unit=29141/9413 data=9400/12'}


def _gate(routes, receipts=('',) * 4, certificate=CERTIFICATE, classification='success', request='validate',
          result='success'):
    return _inline('PR_DATA_SHARD_GATE')['require_shards'](
        classification, request, result, 'd' * 40, list(routes), list(receipts), certificate)


def test_the_gate_accepts_four_certified_legs_and_says_what_did_not_run():
    line = _gate(['certified'] * 4)
    assert line == (f'certified route, on every shard: local certificate 7 for this merge (development {BASE}, '
                    f'tree {TREE}; passed/skipped unit=29141/9413 data=9400/12); no survey-file test ran on GitHub')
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
             'CERTIFICATE_ID': '7', 'CERTIFICATE_COUNTS': 'unit=1/0 data=1/0'}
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


UNIT = 'rc=0 29141 passed, 9413 skipped, 4 xfailed, 1798 warnings in 923.95s (0:15:23)'
DATA = 'rc=0 scope=full prebuild make rc=0 prebuild shocks rc=0  9400 passed, 12 skipped in 5000.10s (1:23:20)'


def test_the_certifier_and_the_workflow_agree_on_the_form(certify, lookup):
    assert certify.DESCRIPTION.pattern == lookup['DESCRIPTION'].pattern
    assert certify.CONTEXT == lookup['CONTEXT'] == 'local-certified'
    text = certify.describe(BASE, TREE, {'passed': 9_999_999, 'skipped': 9_999_999},
                            {'passed': 9_999_999, 'skipped': 9_999_999})
    assert len(text) <= certify.MAX_DESCRIPTION == 140 and lookup['DESCRIPTION'].fullmatch(text)
    assert certify.workflow_lookup()['read_certificate']([status(description=text)], WRITER, HEAD)


@pytest.mark.parametrize(('kind', 'line', 'counts'), [
    ('unit', 'green8 ' + HEAD + ' ' + UNIT, (29141, 9413)),
    ('unit', 'green8 ' + HEAD + ' rc=0 scope=full 29141 passed in 9.0s', (29141, 0)),
    ('data', 'dev ' + HEAD + ' ' + DATA, (9400, 12)),
    ('data', 'dev ' + HEAD + ' rc=0 prebuild make rc=0 prebuild shocks rc=0  9400 passed, 12 skipped in 5s', (9400, 12)),
])
def test_passing_results_are_read(certify, kind, line, counts):
    result = certify.parse_result(kind, line)
    assert (result['sha'], result['passed'], result['skipped']) == (HEAD, *counts)


@pytest.mark.parametrize(('kind', 'line'), [
    ('unit', 'tag ' + HEAD + ' rc=1 3 failed, 29138 passed in 9s'),
    ('unit', 'tag ' + HEAD + ' rc=0 3 failed, 29138 passed in 9s'),
    ('unit', 'tag ' + HEAD + ' rc=0 29138 passed, 1 error in 9s'),
    ('unit', 'tag ' + HEAD + ' rc=0 29138 passed, 2 errors in 9s'),
    ('unit', 'tag ' + HEAD + ' rc=0 no tests ran in 0.1s'),
    ('unit', 'tag ' + HEAD + ' rc=0'), ('unit', 'tag ' + HEAD), ('unit', ''),
    ('unit', 'tag ' + HEAD[:39] + ' ' + UNIT), ('unit', 'tag ' + HEAD + ' rc=137 Killed'),
    ('unit', 'tag ' + HEAD + ' rc=0 scope=partial 12 passed in 9s'),
    ('data', 'tag ' + HEAD + ' ' + DATA.replace('scope=full', 'scope=partial')),
    ('data', 'tag ' + HEAD + ' ' + DATA.replace('make rc=0', 'make rc=2')),
    ('data', 'tag ' + HEAD + ' ' + DATA.replace('shocks rc=0', 'shocks rc=1')),
    ('data', 'tag ' + HEAD + ' ' + UNIT),                             # an ordinary result is not a data result
    ('data', 'tag ' + HEAD + ' ' + DATA.replace('rc=0 scope', 'rc=1 scope')),
    ('data', 'tag ' + HEAD + ' ' + DATA.replace('9400 passed', '9399 passed, 1 failed')),
])
def test_everything_else_is_not_a_pass(certify, kind, line):
    with pytest.raises(certify.Refused):
        certify.parse_result(kind, line)


@pytest.fixture
def tested(tmp_path):
    """development, a head that contains it, a head that does not, and result files."""
    repo, results = tmp_path / 'repo', tmp_path / 'results'
    repo.mkdir()
    results.mkdir()
    git(repo, 'init', '-q', '-b', 'development')
    write(repo, 'a.py', 'a = 1\n')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development')
    base = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', '-b', 'topic')
    write(repo, 'b.py', 'b = 1\n')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'head')
    head = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'checkout', '-q', 'development')
    write(repo, 'c.py', 'c = 1\n')
    git(repo, 'add', '--all')
    git(repo, 'commit', '-qm', 'development moves')
    moved = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'merge', '-q', '--no-ff', '-m', 'local merge', 'topic')
    merged = git(repo, 'rev-parse', 'HEAD')

    def result(kind, tag, sha, tail):
        (results / f"{'suite' if kind == 'unit' else 'data'}-{tag}.result").write_text(f'{tag} {sha} {tail}\n')
    return repo, results, base, head, moved, merged, result


def test_the_certificate_names_the_tested_merge(certify, tested):
    repo, results, base, head, moved, merged, result = tested
    result('unit', 'one', head, UNIT)
    result('data', 'one', head, DATA)
    tree = git(repo, 'rev-parse', head + '^{tree}')
    assert certify.certificate(repo, results, head, base) == (
        f'v1 base={base} tree={tree} unit=29141/9413 data=9400/12')
    # Development moved: the head alone was not tested merged with the new tip ...
    with pytest.raises(certify.Refused, match='no unit result'):
        certify.certificate(repo, results, head, moved)
    # ... until the local merge of the two is tested.
    result('unit', 'two', merged, UNIT)
    with pytest.raises(certify.Refused, match='no data result'):
        certify.certificate(repo, results, head, moved)
    result('data', 'two', merged, DATA)
    merged_tree = git(repo, 'rev-parse', merged + '^{tree}')
    assert certify.certificate(repo, results, head, moved) == (
        f'v1 base={moved} tree={merged_tree} unit=29141/9413 data=9400/12')


@pytest.mark.parametrize('fault', ['unit-missing', 'data-missing', 'unit-failed', 'data-failed', 'data-partial',
                                   'other-commit', 'newer-failure', 'too-few-unit', 'too-few-data',
                                   'unknown-commit', 'short-sha', 'conflict'])
def test_the_certifier_refuses(certify, tested, fault):
    repo, results, base, head, moved, merged, result = tested
    unit, data, unit_sha, data_sha = UNIT, DATA, head, head
    if fault == 'unit-failed': unit = 'rc=1 1 failed, 29140 passed in 9s'
    elif fault == 'data-failed': data = DATA.replace('rc=0 scope', 'rc=1 scope')
    elif fault == 'data-partial': data = DATA.replace('scope=full', 'scope=partial')
    elif fault == 'other-commit': data_sha = moved
    elif fault == 'too-few-unit': unit = 'rc=0 12 passed in 9s'
    elif fault == 'too-few-data': data = DATA.replace('9400 passed', '40 passed')
    if fault != 'unit-missing': result('unit', 'one', unit_sha, unit)
    if fault != 'data-missing': result('data', 'one', data_sha, data)
    if fault == 'newer-failure':
        result('data', 'two', head, DATA.replace('9400 passed', '9399 passed, 1 failed'))
        os.utime(results / 'data-two.result', (2_000_000_000, 2_000_000_000))
    target, against = head, base
    if fault == 'unknown-commit': target = 'e' * 40
    elif fault == 'short-sha': target = head[:12]
    elif fault == 'conflict':
        git(repo, 'checkout', '-q', '-b', 'clash', base)
        write(repo, 'c.py', 'c = 2\n')
        git(repo, 'add', '--all')
        git(repo, 'commit', '-qm', 'clash')
        target, against = git(repo, 'rev-parse', 'HEAD'), moved
    with pytest.raises(certify.Refused):
        certify.certificate(repo, results, target, against)


def test_a_dry_run_posts_nothing_and_shows_only_identities_and_counts(certify, tested, monkeypatch, capsys):
    repo, results, base, head, moved, merged, result = tested
    result('unit', 'one', head, UNIT)
    result('data', 'one', head, DATA)
    calls = []

    def no_network(*args, **kwargs):
        calls.append(args)
        raise AssertionError('a dry run must not call out')
    monkeypatch.setattr(certify, 'run', no_network)
    monkeypatch.setattr(certify, 'gh_json', no_network)
    code = certify.main([head, '--results', str(results), '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo), '--dry-run'])
    out = capsys.readouterr().out
    assert code == 0 and calls == []
    tree = git(repo, 'rev-parse', head + '^{tree}')
    assert f"'description=v1 base={base} tree={tree} unit=29141/9413 data=9400/12'" in out
    assert 'repos/owner/project/statuses/' + head in out and 'context=local-certified' in out
    assert 'dry run, nothing posted' in out
    # Nothing about the machine, the directories or the person.
    for private in (str(results), str(repo), os.environ.get('USER') or 'no-user-name', 'one'):
        assert private not in out.split('Would run:')[1].replace(head, '').replace(base, '').replace(tree, '')
    # Without --dry-run the same call would post exactly one status.
    monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: calls.append(args) or '')
    assert certify.main([head, '--results', str(results), '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo)]) == 0
    assert calls == [('gh', 'api', '-X', 'POST', f'repos/owner/project/statuses/{head}', '-f', 'state=success',
                      '-f', 'context=local-certified',
                      '-f', f'description=v1 base={base} tree={tree} unit=29141/9413 data=9400/12')]


def test_a_refusal_posts_nothing(certify, tested, monkeypatch, capsys):
    repo, results, base, head, moved, merged, result = tested
    result('unit', 'one', head, UNIT)                    # no survey-file result
    calls = []
    monkeypatch.setattr(certify, 'run', lambda *args, **kwargs: calls.append(args) or '')
    code = certify.main([head, '--results', str(results), '--repo', 'owner/project', '--base', base,
                         '--git-dir', str(repo)])
    assert code == 2 and calls == []
    assert 'refused: no data result' in capsys.readouterr().err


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


def test_the_job_scripts_write_the_lines_the_certifier_reads():
    """The two job scripts are in the repository, with no site name in them."""
    for name, kind in (('bin/local_suite.sbatch', 'suite'), ('bin/local_suite_data.sbatch', 'data')):
        text = (ROOT / name).read_text(encoding='utf-8')
        assert f'"$C/{kind}-$TAG.result"' in text and 'LSMS_CI_RESULTS' in text and 'LSMS_CI_SOURCE' in text
        assert not [line for line in text.splitlines()
                    if line.startswith('#SBATCH') and ('account' in line or 'partition' in line or 'qos' in line)]
        assert '/global/' not in text and 'savio3' not in text
    data = (ROOT / 'bin/local_suite_data.sbatch').read_text(encoding='utf-8')
    assert '--noconftest -m requires_s3' in data and 'unshare -rn' in data and 'scope=$SCOPE' in data
