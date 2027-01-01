"""A draft PR runs no CI job, and its skipped jobs cannot satisfy the ruleset.

GitHub counts a skipped required job as passed.  So every job that skips on a
draft must also drop the required name there.  Config only: the workflow files
are read and their conditions evaluated; nothing here calls GitHub.
"""
import re
from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / '.github/workflows'
FILES = ('ci.yml', 'docs-check.yml', 'pr-data-validation.yml')
#: The ruleset requires the first two (read 2026-12-24); docs-check.yml asks for the third.
REQUIRED = {'unit-tests': ('ci.yml', 'unit'),
            'pr-data-validation': ('pr-data-validation.yml', 'validation'),
            'docs-check': ('docs-check.yml', 'documentation')}
#: What an opened, pushed-to or ready PR has always run.
PR_JOBS = {'ci.yml': {'unit', 'windows-smoke'}, 'docs-check.yml': {'documentation'},
           'pr-data-validation.yml': {'classify', 'shard', 'validation'}}


def _load(name):
    return yaml.load((WORKFLOWS / name).read_text(encoding='utf-8'), Loader=yaml.BaseLoader)


def _github(event_name, ref='refs/pull/17/merge', schedule=None, **pr):
    """The part of the `github` context the workflows read; a missing key is null."""
    return {'github.event_name': event_name, 'github.ref': ref, 'github.workflow': 'CI',
            'github.run_id': 199, 'github.event.schedule': schedule,
            **{f'github.event.pull_request.{k}': v for k, v in pr.items()}}


def _pr(draft):
    return _github('pull_request', number=17, draft=draft)


def _value(expression, context):
    """Evaluate the subset of Actions expressions these fields use."""
    text = re.sub(r"'[^']*'|\b(?:github|needs|inputs|matrix)(?:\.[\w-]+)+",
                  lambda m: m[0] if m[0][0] == "'" else repr(context.get(m[0])), expression)
    text = text.replace('&&', ' and ').replace('||', ' or ').replace('\n', ' ')
    return eval(text, {'__builtins__': {}, 'true': True, 'always': lambda: True,   # noqa: S307
                       'format': lambda template, *args: template.format(*args)})


def _render(template, context):
    return re.sub(r'\$\{\{(.*?)\}\}', lambda m: str(_value(m[1].strip(), context)), template)


def _runs(workflow, context):
    """The jobs that run.  A job whose needed job skips is skipped too, unless
    its condition calls always()."""
    ran, jobs = set(), workflow['jobs']
    for name, job in jobs.items():                # each file lists a job after its needs
        needs = job.get('needs', [])
        needs = [needs] if isinstance(needs, str) else needs
        condition = job.get('if', '')
        bare = re.fullmatch(r'\s*\$\{\{(.*)\}\}\s*', condition, re.S)
        condition = (bare[1] if bare else condition).strip()
        if 'always()' not in condition and not set(needs) <= ran:
            continue
        if not condition or _value(condition, context):
            ran.add(name)
    return ran


def _check_name(name, job, context):
    return _render(job.get('name', name), context)


@pytest.mark.parametrize('file', FILES)
def test_a_draft_runs_nothing(file):
    assert _runs(_load(file), _pr(True)) == set()


@pytest.mark.parametrize('file', FILES)
@pytest.mark.parametrize('draft', [False, None])         # None: the flag is missing
def test_a_ready_or_unclear_pr_runs_every_job_it_ran_before(file, draft):
    assert _runs(_load(file), _pr(draft)) == PR_JOBS[file]


@pytest.mark.parametrize('required', REQUIRED)
def test_only_a_run_on_a_ready_pr_carries_the_required_name(required):
    file, key = REQUIRED[required]
    job = _load(file)['jobs'][key]
    assert _check_name(key, job, _pr(False)) == _check_name(key, job, _pr(None)) == required
    # On a draft: not the value of the expression, nor its raw text (what
    # GitHub showed for a skipped job), nor the job id is the required name.
    assert key not in REQUIRED
    assert _check_name(key, job, _pr(True)) == f'{required} (draft, not run)'
    assert '${{' in job['name'] and job['name'].strip() != required


def test_only_the_draft_flag_can_skip_the_unit_tests():
    """Any further condition could skip them on a ready PR, and GitHub counts a
    skipped job as passed.  The other gate is pinned in test_gh932_pr_data_validation."""
    assert _load('ci.yml')['jobs']['unit']['if'] == '${{ github.event.pull_request.draft != true }}'


@pytest.mark.parametrize('file', FILES)
def test_no_job_skipped_on_a_draft_carries_a_required_name(file):
    names = {_check_name(name, job, _pr(True)) for name, job in _load(file)['jobs'].items()}
    assert not names & set(REQUIRED)


@pytest.mark.parametrize('file,types', [
    ('ci.yml', ['opened', 'synchronize', 'reopened', 'ready_for_review']),
    ('docs-check.yml', ['opened', 'synchronize', 'reopened', 'ready_for_review']),
    ('pr-data-validation.yml', ['opened', 'synchronize', 'reopened', 'ready_for_review', 'converted_to_draft']),
])
def test_marking_a_pr_ready_starts_every_workflow(file, types):
    assert _load(file)['on']['pull_request']['types'] == types


def test_other_events_run_what_they_ran():
    ci, docs = _load('ci.yml'), _load('docs-check.yml')
    both = {'unit', 'windows-smoke'}
    push = both | {'windows-script-build', 'dvc-remote-reachability'}
    dev, master = 'refs/heads/development', 'refs/heads/master'
    assert _runs(ci, _github('push', dev)) == push
    assert _runs(ci, _github('push', master)) == push | {'dvc-lock-check', 'docs', 'data-tests'}
    # The night is the four shards (one matrix job), the job that names their commit and the verdict;
    # the serial `data-tests` no longer runs then.  See test_nightly_shards.py.
    nightly = {'nightly-ref', 'nightly-shard', 'nightly'}
    assert _runs(ci, _github('schedule', master, '41 10 * * *')) == both | {'dvc-remote-reachability'} | nightly
    assert _runs(ci, _github('schedule', master, '17 6 * * 1')) == both | {'dvc-remote-reachability'}
    # A manual run is the nightly shards; the serial six-hour job only when asked for.
    dispatch = _github('workflow_dispatch', 'refs/heads/topic')
    assert _runs(ci, dispatch) == both | nightly
    assert _runs(ci, {**dispatch, 'inputs.run_serial_data_tests': False}) == both | nightly
    assert _runs(ci, {**dispatch, 'inputs.run_serial_data_tests': True}) == both | {'data-tests'} | nightly
    assert _runs(ci, _github('merge_group', 'refs/heads/gh-readonly-queue/x')) == both | {'data-tests'}
    assert _runs(docs, _github('merge_group', 'refs/heads/gh-readonly-queue/x')) == {'documentation'}
    for context in (_github('push', dev), _github('schedule', master), _github('merge_group')):
        assert _check_name('unit', ci['jobs']['unit'], context) == 'unit-tests'
        assert _check_name('documentation', docs['jobs']['documentation'], context) == 'docs-check'


def test_a_draft_run_never_cancels_a_real_one():
    workflow = _load('ci.yml')
    assert workflow['concurrency']['cancel-in-progress'] == 'true'
    group = lambda context: _render(workflow['concurrency']['group'], context)
    ready, draft = group(_pr(False)), group(_pr(True))
    assert ready == 'ci-CI-pull_request-17'               # unchanged: a push still replaces the run before it
    assert draft == ready + '-draft'
    assert group(_github('push', 'refs/heads/development')) == 'ci-CI-push-refs/heads/development'
    # Converting to a draft starts no run of these two, so it cannot cancel one.
    for file in ('ci.yml', 'docs-check.yml'):
        assert 'converted_to_draft' not in _load(file)['on']['pull_request']['types']
    assert 'concurrency' not in _load('pr-data-validation.yml')
