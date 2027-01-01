"""Source-bound PR guards with invented events; no tokens, data or API calls."""
from copy import deepcopy
import importlib.util
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import textwrap

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / '.github/workflows/pr-data-validation.yml'


def _inline_source(marker):
    text = WORKFLOW.read_text()
    body = text.split('# BEGIN_' + marker + '\n', 1)[1].split('# END_' + marker, 1)[0]
    lines = textwrap.dedent(body).strip().splitlines()
    assert lines[0] == "python3 -I -S -B - <<'PY'" and lines[-1] == 'PY'
    return '\n'.join(lines[1:-1]) + '\n'


def _inline(marker):
    namespace = {'__name__': 'source_bound_guard'}
    exec(compile(_inline_source(marker), str(WORKFLOW), 'exec'), namespace)
    return namespace


def _run_inline(marker, directory, **env):
    # Use only the invented runner inputs and the Windows process prerequisite.
    if os.name == 'nt':
        env['SystemRoot'] = os.environ['SystemRoot']
    return subprocess.run([sys.executable, '-I', '-'], input=_inline_source(marker),
                          cwd=directory, env=env, capture_output=True, encoding='utf-8',
                          timeout=30)


@pytest.fixture
def classify():
    return _inline('PR_DATA_EVENT_GATE')['classify_event']


def event(action='opened'):
    return {'action': action, 'repository': {'full_name': 'owner/project'},
            'pull_request': {'number': 17, 'draft': False,
                             'head': {'sha': 'a' * 40, 'repo': {'full_name': 'owner/project'}},
                             'base': {'sha': 'b' * 40, 'ref': 'development',
                                      'repo': {'full_name': 'owner/project'}}}}


@pytest.mark.parametrize('fault', [None, 'draft', 'invalid-json'])
def test_event_entrypoint_exit_and_output(tmp_path, fault):
    value = event('ready_for_review')
    if fault == 'draft':
        value['pull_request']['draft'] = True
    event_path = tmp_path / 'event.json'
    event_path.write_text('{' if fault == 'invalid-json' else json.dumps(value),
                          encoding='utf-8')
    output = tmp_path / 'output'
    initial = 'previous=preserved\n'
    output.write_text(initial, encoding='utf-8')

    run = _run_inline('PR_DATA_EVENT_GATE', tmp_path,
                      GITHUB_EVENT_PATH=str(event_path), GITHUB_OUTPUT=str(output),
                      GITHUB_REPOSITORY='owner/project', GITHUB_EVENT_NAME='pull_request')
    if fault is None:
        assert run.returncode == 0, run.stderr
        assert output.read_text(encoding='utf-8') == (
            initial + f"mode=validate\nhead={'a' * 40}\nbase={'b' * 40}\n")
        assert run.stdout == 'PR data request classification: validate\n'
    else:
        assert run.returncode == 1
        assert not run.stdout
        assert run.stderr.startswith('PR data request refused before checkout: ')
        assert output.read_text(encoding='utf-8') == initial


@pytest.mark.parametrize('result,mode,error', [
    ('success', 'validate', None),
    ('failure', 'validate', 'Event classification failed; no data validation claimed'),
    ('success', 'metadata', 'Event classification failed; no data validation claimed'),
    ('success', None, "'REQUEST_MODE'"),
])
def test_result_entrypoint_exit_and_output(tmp_path, result, mode, error):
    output = tmp_path / 'output'
    env = {'CLASSIFICATION_RESULT': result, 'GITHUB_OUTPUT': str(output)}
    if mode is not None:
        env['REQUEST_MODE'] = mode

    run = _run_inline('PR_DATA_RESULT_GATE', tmp_path, **env)
    if error is None:
        assert run.returncode == 0, run.stderr
        assert run.stdout == 'Eligible ready development PR: validating the exact synthetic merge\n'
    else:
        assert run.returncode == 1
        assert not run.stdout
        assert run.stderr == error + '\n'
    assert not output.exists()


@pytest.mark.parametrize('action', ['opened', 'synchronize', 'reopened', 'ready_for_review'])
def test_ready_source_events_require_validation(classify, action):
    assert classify(event(action), 'owner/project', 'pull_request') == {
        'mode': 'validate', 'head': 'a' * 40, 'base': 'b' * 40}


@pytest.mark.parametrize('changes', [
    # GH #1714 (ruling 2026-11-13, option a): the workflow no longer runs on
    # `edited`, and no edited event selects any mode, well formed or not.  A
    # text edit can neither stand in for a validation nor, as a newer run on
    # the same head, hide one (#1711: required check "Expected").
    {'title': {'from': 'before'}}, {'body': {'from': None}},
    {'title': {'from': 'before'}, 'body': {'from': 'before'}},
    {'base': {'ref': {'from': 'master'}, 'sha': {'from': 'd' * 40}}},
    {'base': {'ref': {'from': 'master'}, 'sha': {'from': 'd' * 40}},
     'title': {'from': 'before'}, 'body': {'from': None}},
    {'title': {'from': []}}, {'title': {'from': None}}, {'body': {'from': False}},
    {'title': {}}, {'body': {}}, {'base': {}}, {'base': {'ref': {'from': 'master'}}},
    {'base': {'ref': {'from': 'master'}, 'sha': {'from': 'd' * 40}},
     'future_source_field': {'from': 'old'}},
    {}, None,
])
def test_every_edited_event_is_refused_and_selects_no_mode(classify, changes):
    value = event('edited')
    if changes is not None:
        value['changes'] = changes
    before = deepcopy(value)
    with pytest.raises(ValueError, match='Unsupported pull_request action'):
        classify(value, 'owner/project', 'pull_request')
    assert value == before


def test_no_edit_of_title_body_or_base_triggers_a_run():
    """A run whose jobs all skip is still a run, so `edited` must not trigger."""
    triggers = _workflow()['on']['pull_request']
    assert triggers['types'] == ['opened', 'synchronize', 'reopened',
                                 'ready_for_review', 'converted_to_draft']
    assert 'edited' not in triggers['types']
    # The documented ways to re-validate after a retarget without a push.
    assert {'synchronize', 'reopened', 'ready_for_review'} <= set(triggers['types'])
    # This pins only the workflow's WRITTEN statement that reusing an earlier
    # validation after a retarget relies on the ruleset's strict setting, so
    # the statement is not deleted silently.  It does not check the ruleset
    # itself: that lives in GitHub settings, which tests cannot read (it was
    # read from the rulesets API on 2026-11-13).
    assert 'strict_required_status_checks_policy: true' in WORKFLOW.read_text()


@pytest.mark.parametrize('fault', [
    'draft', 'unknown_draft', 'fork', 'foreign_base', 'wrong_base', 'foreign_event',
    'unknown_action', 'missing_head', 'non_sha_head', 'missing_changes',
    'empty_changes', 'unknown_changes', 'malformed_text', 'malformed_base',
])
def test_ineligible_and_uncertain_events_refuse_before_any_checkout(classify, fault):
    value = event()
    if fault == 'draft': value['pull_request']['draft'] = True
    elif fault == 'unknown_draft': del value['pull_request']['draft']
    elif fault == 'fork': value['pull_request']['head']['repo']['full_name'] = 'fork/project'
    elif fault == 'foreign_base': value['pull_request']['base']['repo']['full_name'] = 'other/project'
    elif fault == 'wrong_base': value['pull_request']['base']['ref'] = 'master'
    elif fault == 'foreign_event': value['repository']['full_name'] = 'other/project'
    elif fault == 'unknown_action': value['action'] = 'closed'
    elif fault == 'missing_head': del value['pull_request']['head']['sha']
    elif fault == 'non_sha_head': value['pull_request']['head']['sha'] = 'refs/heads/topic'
    else:
        value['action'] = 'edited'
        if fault == 'empty_changes': value['changes'] = {}
        elif fault == 'unknown_changes': value['changes'] = {'future_source_field': {'from': 'old'}}
        elif fault == 'malformed_text': value['changes'] = {'title': 'untyped'}
        elif fault == 'malformed_base': value['changes'] = {'base': None}
    before = deepcopy(value)
    with pytest.raises(ValueError):
        classify(value, 'owner/project', 'pull_request')
    assert value == before


def test_dispatch_cannot_impersonate_a_pr_event(classify):
    with pytest.raises(ValueError, match='pull_request event'):
        classify(event(), 'owner/project', 'workflow_dispatch')


@pytest.mark.parametrize('result', ['failure', 'cancelled', 'skipped', '', None])
def test_classifier_failure_never_becomes_required_success(result):
    guard = _inline('PR_DATA_RESULT_GATE')['guard_mode']
    with pytest.raises(ValueError):
        guard(result, 'validate')


@pytest.mark.parametrize('mode', ['', 'unexpected', None, 'metadata'])
def test_missing_unknown_or_retired_mode_is_refused(mode):
    # 'metadata' was the title/body-edit mode, retired with `edited` (GH #1714).
    guard = _inline('PR_DATA_RESULT_GATE')['guard_mode']
    with pytest.raises(ValueError):
        guard('success', mode)


def test_only_validation_mode_reaches_credentialed_steps():
    assert _inline('PR_DATA_RESULT_GATE')['guard_mode']('success', 'validate') is True


def _checkout():
    spec = importlib.util.spec_from_file_location('pr_data_checkout', ROOT / '.github/scripts/pr_data_checkout.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.verify_checkout


def test_exact_synthetic_merge_is_the_only_accepted_checkout():
    merge, base, head = 'c' * 40, 'b' * 40, 'a' * 40
    assert _checkout()(merge, [base, head], merge, base, head) == {
        'merge': merge, 'base': base, 'head': head}


@pytest.mark.parametrize('fault', ['bare_head', 'wrong_merge', 'advanced_base',
                                   'new_head', 'one_parent', 'three_parents',
                                   'swapped_parents', 'moving_ref'])
def test_wrong_checkout_head_base_or_parent_shape_refuses(fault):
    merge, base, head = 'c' * 40, 'b' * 40, 'a' * 40
    actual, parents = merge, [base, head]
    if fault == 'bare_head': actual, parents = head, [base]
    elif fault == 'wrong_merge': actual = 'd' * 40
    elif fault == 'advanced_base': parents[0] = 'd' * 40
    elif fault == 'new_head': parents[1] = 'd' * 40
    elif fault == 'one_parent': parents = [base]
    elif fault == 'three_parents': parents.append('d' * 40)
    elif fault == 'swapped_parents': parents.reverse()
    elif fault == 'moving_ref': actual = 'refs/pull/17/merge'
    with pytest.raises(ValueError):
        _checkout()(actual, parents, merge, base, head)


def _workflow():
    return yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)


def test_required_job_always_runs_under_its_name_unless_the_pr_is_a_draft():
    workflow = _workflow()
    assert set(workflow['on']) == {'pull_request'}
    assert workflow['on']['pull_request']['branches'] == ['development']
    assert 'edited' not in workflow['on']['pull_request']['types']
    assert 'concurrency' not in workflow
    assert set(workflow['jobs']) == {'classify', 'shard', 'validation'}
    classify_job, validation = workflow['jobs']['classify'], workflow['jobs']['validation']
    # GH #2846: the classifier may also READ commit statuses, in a second step
    # that looks for a local certificate.  Still no checkout and no action.
    assert classify_job['permissions'] == {'statuses': 'read'}
    assert [step.get('id') for step in classify_job['steps']] == ['event', 'certificate']
    assert all(set(step) == {'name', 'id', 'run'} | ({'env'} if step['id'] == 'certificate' else set())
               for step in classify_job['steps'])
    # A job skipped by a conditional counts as a passing required check, so the
    # required job must run even when the classifier fails, and then fail.
    # Only the draft flag skips it, and then renames it (test_ci_draft_prs.py).
    assert validation['if'] == '${{ always() && github.event.pull_request.draft != true }}'
    assert validation['needs'] == ['classify', 'shard']
    # GH #1714: no event renames the required job, and no other job may carry
    # the name branch protection looks for.
    assert validation['name'] == ("${{ github.event.pull_request.draft == true && "
                                  "'pr-data-validation (draft, not run)' || 'pr-data-validation' }}")
    assert [job for job, spec in workflow['jobs'].items()
            if 'pr-data-validation' in job + spec.get('name', '')] == ['validation']
    # A cancelled gate would leave the required check without a verdict.
    assert 'concurrency' not in validation


def test_the_gate_holds_no_checkout_secret_or_permission():
    gate = _workflow()['jobs']['validation']
    assert gate['permissions'] == {} and len(gate['steps']) == 1
    step = gate['steps'][0]
    assert set(step) == {'name', 'env', 'run'}      # no `uses`, `if` or `continue-on-error`
    assert 'continue-on-error' not in gate and 'env' not in gate
    assert step['env'] == {
        'CLASSIFICATION_RESULT': '${{ needs.classify.result }}',
        'REQUEST_MODE': '${{ needs.classify.outputs.mode }}',
        'SHARDS_RESULT': '${{ needs.shard.result }}', 'MERGE': '${{ github.sha }}',
        **{f'{kind.upper()}_{k}': '${{ needs.shard.outputs.%s_%d }}' % (kind, k)
           for kind in ('route', 'receipt') for k in range(1, 5)},
        # GH #2846: the classifier's checked certificate fields, for the report.
        'CERTIFICATE': '${{ needs.classify.outputs.certificate }}',
        **{f'CERTIFICATE_{k.upper()}': '${{ needs.classify.outputs.certificate_%s }}' % k
           for k in ('kind', 'base', 'onto', 'tree', 'id', 'counts')}}


def test_credentials_reach_only_the_guarded_shard_step():
    workflow = _workflow()
    assert workflow['permissions'] == {}
    holders = [(name, step.get('id')) for name, job in workflow['jobs'].items()
               for step in job['steps'] if re.search(r'secrets\b|github\.token', str(step))]
    # GH #2846: the classifier's lookup step holds the run's own token, with
    # read access to statuses only; it is in a job with no checkout.  The data
    # credentials still reach one step of the shard job, and that job no token.
    assert holders == [('classify', 'certificate'), ('shard', 'native_credentials')]
    assert 'secrets' not in str(workflow['jobs']['classify'])
    assert workflow['jobs']['classify']['steps'][1]['env'] == {
        'GH_TOKEN': '${{ github.token }}', 'HEAD_SHA': '${{ steps.event.outputs.head }}'}
    assert 'github.token' not in str(workflow['jobs']['shard']) + str(workflow['jobs']['validation'])
    for name, job in workflow['jobs'].items():
        # Not in a job's env, outputs, strategy, container or services either.
        rest = {key: value for key, value in job.items() if key != 'steps'}
        assert not re.search(r'secrets\b|github\.token', str(rest)), name
        assert 'inherit' not in str(rest) and 'uses' not in rest, name
    assert not re.search(r'secrets\b|github\.token', str(workflow['env']))
    assert workflow['jobs']['shard']['permissions'] == {'contents': 'read'}
    # Nothing leaves a shard except the eight checked outputs: no artifact, no cache.
    used = {step['uses'] for job in workflow['jobs'].values() for step in job['steps'] if 'uses' in step}
    assert used == {'actions/checkout@v4', 'actions/setup-python@v5'}


def test_each_of_four_shards_repeats_the_guards_and_keeps_its_own_outputs():
    shard = _workflow()['jobs']['shard']
    assert shard['needs'] == 'classify' and 'if' not in shard
    assert shard['strategy'] == {'fail-fast': 'false', 'matrix': {'shard': ['1', '2', '3', '4']}}
    assert shard['concurrency']['group'] == "pr-data-${{ github.event.pull_request.number }}-${{ needs.classify.result == 'success' && needs.classify.outputs.mode == 'validate' && 'validation' || format('refused-{0}', github.run_id) }}-shard-${{ matrix.shard }}"
    assert shard['concurrency']['cancel-in-progress'] == 'true'
    assert shard['outputs'] == {
        **{f'route_{k}': '${{ steps.verdict.outputs.route_%d }}' % k for k in range(1, 5)},
        **{f'receipt_{k}': '${{ steps.native_recipe.outputs.receipt_%d }}' % k for k in range(1, 5)}}
    steps = shard['steps']
    assert steps[0]['id'] == 'guard' and 'uses' not in steps[0]
    assert steps[1]['uses'] == 'actions/checkout@v4'
    assert steps[1]['with'] == {'ref': '${{ github.sha }}', 'fetch-depth': '2',
                              'persist-credentials': 'false'}
    assert 'pr_data_checkout.py' in steps[2]['run']
    assert steps[2]['id'] == 'route' and 'if' not in steps[2]
    assert 'secrets.' not in str(steps[:3])
    assert steps[-1]['if'] == '${{ always() }}'
    guarded = {step['id']: step['if'] for step in steps[3:-1] if 'if' in step}
    # GH #2846: a certified leg installs nothing, so the two setup steps skip
    # there; they still run on the docs and full routes.
    assert guarded == ({key: "${{ steps.route.outputs.mode != 'certified' }}" for key in ('python', 'poetry')}
                       | {key: "${{ steps.route.outputs.mode == 'docs' && matrix.shard == 1 }}"
                        for key in ('docs_dependencies', 'docs_recipe')}
                       | {key: "${{ steps.route.outputs.mode == 'full' }}"
                          for key in ('native_dependencies', 'native_credentials', 'native_reader',
                                      'native_prebuild', 'native_finalize', 'native_recipe')})
    assert [step.get('id') for step in steps if 'secrets.' in str(step)] == ['native_credentials']
    assert 'continue-on-error' not in str(shard)
    assert steps[-1]['id'] == 'verdict'
    assert all('.outcome' in value or value in ('${{ steps.route.outputs.mode }}', '${{ matrix.shard }}',
                                                '${{ needs.classify.outputs.certificate }}')
               for value in steps[-1]['env'].values())
    docs = next(step for step in steps if step.get('id') == 'docs_recipe')
    assert 'env -i HOME=' in docs['run'] and 'LSMS_SKIP_AUTH=1' in docs['run']
    assert 'mkdocs build --strict' in docs['run'] and 'test_api_discoverability.py' in docs['run']


def test_existing_data_recipe_is_reused_without_weaker_test_or_credential_gate():
    workflow = _workflow()
    existing = yaml.load((ROOT / '.github/workflows/ci.yml').read_text(), Loader=yaml.BaseLoader)
    shard = workflow['jobs']['shard']
    tail = shard['steps'][3:-1]
    reused = deepcopy([step for step in tail
                       if step.get('uses') == 'actions/setup-python@v5'
                       or step.get('name') == 'Install Poetry'
                       or step.get('id', '').startswith('native_')])
    for step in reused:
        step.pop('id', None)
        step.pop('if', None)
    flag = '--public-test-failures'
    full = next(step for step in reused if step.get('name') == 'Run full test suite')
    assert full['run'].split().count(flag) == 1
    assert sum(step.get('run', '').split().count(flag)
               for job in workflow['jobs'].values() for step in job.get('steps', [])) == 1
    assert all(flag not in step.get('run', '').split() for step in reused if step is not full)
    # In ci.yml only the nightly shards use it: they run this same line (test_nightly_shards.py).
    assert {name for name, job in existing['jobs'].items() for step in job.get('steps', [])
            if flag in step.get('run', '').split()} == {'nightly-shard'}
    # This wrapper-only diagnostic option changes no child command or gate.
    assert full['run'].count(' ' + flag + ' ') == 1
    full['run'] = full['run'].replace(' ' + flag + ' ', ' ', 1)
    # The four legs differ only in which files they own, and must say which.
    receipt = '--public-shard-receipt '
    chosen = ('-p scripts.pr_data_shards --data-shard ${{ matrix.shard }}/4 '
              '--data-shard-receipt={receipt} ')
    for option in (receipt, chosen):
        assert full['run'].count(option) == 1
        full['run'] = full['run'].replace(option, '', 1)
    # Only the dedicated PR workflow uses bounded, file-grouped workers.
    parallel = 'poetry run pytest -n 2 --dist=loadfile '
    assert full['run'].count(parallel) == 1
    full['run'] = full['run'].replace(parallel, 'poetry run pytest ', 1)
    assert reused == existing['jobs']['data-tests']['steps'][1:]
    assert shard['env'] == existing['jobs']['data-tests']['env']
    # A hang must not run for six hours; the workflow gives the reasons for the
    # number.  It must leave the tests of a slow leg (90 minutes in all) room
    # even if both prebuild steps run to their own limits.
    assert shard['timeout-minutes'] == '150'
    prebuild = [int(step['timeout-minutes']) for step in shard['steps']
                if '--stage data-prebuild' in step.get('run', '')]
    assert prebuild == [30, 15] and 150 - sum(prebuild) >= 90


@pytest.mark.parametrize('shard', ['1', '2', '3', '4'])
@pytest.mark.parametrize('mode', ['docs', 'full'])
def test_exactly_the_selected_route_must_report_all_steps_successful(mode, shard):
    require = _inline('PR_DATA_ROUTE_VERDICT')['require_route']
    docs = ('success' if mode == 'docs' and shard == '1' else 'skipped',) * 2
    native = ('success' if mode == 'full' else 'skipped',) * 6
    assert require('success', 'success', mode, docs, native, shard)
    for fault in ('failure', 'cancelled', 'skipped', None):
        with pytest.raises(ValueError):
            require(fault, 'success', mode, docs, native, shard)
        with pytest.raises(ValueError):
            require('success', fault, mode, docs, native, shard)
    for fault in ('failure', 'cancelled', 'skipped', 'success', None):
        for steps, other in ((docs, native), (native, docs)):
            for i in range(len(steps)):
                if steps[i] == fault:
                    continue
                invalid = (*steps[:i], fault, *steps[i + 1:])
                with pytest.raises(ValueError):
                    require('success', 'success', mode,
                            invalid if steps is docs else docs,
                            invalid if steps is native else native, shard)
    for unknown in ('refused', 'unknown', None):
        with pytest.raises(ValueError):
            require('success', 'success', unknown, docs, native, shard)


def _render_job_field(field, result, mode, run_id, number=17, shard=2):
    """Evaluate this workflow's string/boolean subset, not arbitrary Actions syntax."""
    values = {'needs.classify.result': result, 'needs.classify.outputs.mode': mode,
              'github.run_id': run_id, 'github.event.pull_request.number': number, 'matrix.shard': shard,
              'github.event.pull_request.draft': False}
    template = _workflow()['jobs']['validation'][field] if field == 'name' else (
        _workflow()['jobs']['shard']['concurrency']['group'])

    def expression(match):
        text = re.sub(r"(?:needs|github|matrix)\.[A-Za-z_.]+",
                      lambda key: repr(values[key.group()]), match.group(1))
        text = text.replace('&&', ' and ').replace('||', ' or ').replace('== true', '== True')
        return str(eval(text, {'__builtins__': {},
                              'format': lambda template, *args: template.format(*args)}))

    return re.sub(r"\$\{\{ (.*?) \}\}", expression, template)


def test_late_draft_refusal_cannot_cancel_ready_validation(classify):
    # The incident's late event was an edit of a draft; `edited` no longer
    # triggers (GH #1714), and converted_to_draft is the draft event that does.
    draft = event('converted_to_draft')
    draft['pull_request']['draft'] = True
    with pytest.raises(ValueError, match='draft'):
        classify(draft, 'owner/project', 'pull_request')
    ready = classify(event('ready_for_review'), 'owner/project', 'pull_request')
    ready_group = _render_job_field('group', 'success', ready['mode'], 200)
    # Older event's dependent job arrives after the ready job, as in the incident.
    late_refusal = _render_job_field('group', 'failure', '', 199)
    assert ready_group == 'pr-data-17-validation-shard-2'
    assert late_refusal == 'pr-data-17-refused-199-shard-2'
    assert late_refusal != ready_group
    assert _render_job_field('name', 'failure', '', 199) == 'pr-data-validation'
    with pytest.raises(ValueError):
        _inline('PR_DATA_RESULT_GATE')['guard_mode']('failure', '')


@pytest.mark.parametrize('result,mode', [
    ('failure', ''), ('failure', 'validate'), ('failure', 'metadata'), ('cancelled', ''),
    ('skipped', ''), ('', ''), (None, None), ('success', ''),
    ('success', 'unexpected'), ('success', 'metadata'),
])
def test_refused_or_uncertain_requests_have_run_specific_groups_and_fail(result, mode):
    group = _render_job_field('group', result, mode, 199)
    assert group == 'pr-data-17-refused-199-shard-2'
    assert _render_job_field('name', result, mode, 199) == 'pr-data-validation'
    assert group != _render_job_field('group', result, mode, 200)
    assert group != _render_job_field('group', 'success', 'validate', 200)
    with pytest.raises(ValueError):
        _inline('PR_DATA_RESULT_GATE')['guard_mode'](result, mode)


@pytest.mark.parametrize('change', ['head', 'base'])
def test_new_valid_head_or_base_retains_same_validation_cancellation_group(classify, change):
    earlier = event('synchronize')
    later = deepcopy(earlier)
    later['pull_request'][change]['sha'] = 'c' * 40
    first = classify(earlier, 'owner/project', 'pull_request')
    second = classify(later, 'owner/project', 'pull_request')
    assert first[change] != second[change]
    assert _render_job_field('group', 'success', first['mode'], 199) == (
        _render_job_field('group', 'success', second['mode'], 200))
    assert _workflow()['jobs']['shard']['concurrency']['cancel-in-progress'] == 'true'


def test_the_shards_of_one_run_never_share_a_cancellation_group():
    groups = {_render_job_field('group', 'success', 'validate', 199, shard=k) for k in range(1, 5)}
    assert len(groups) == 4


@pytest.mark.parametrize('result,mode', [
    ('success', 'validate'), ('success', 'metadata'), ('failure', ''), (None, None),
])
def test_every_run_of_a_ready_pr_reports_the_required_name(result, mode):
    """GH #1714: no run on a ready PR names its job anything else, so no newer
    run on the same head can leave pr-data-validation 'Expected'."""
    assert _render_job_field('name', result, mode, 199) == 'pr-data-validation'
