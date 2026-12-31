#!/usr/bin/env python3
"""Certify that a pull request's exact merge passed every test locally (GH #2846).

A certificate is a commit status with the context ``local-certified`` on the
pull request's head commit.  ``.github/workflows/pr-data-validation.yml`` looks
for it and, when it covers exactly the merge GitHub built, takes the
``certified`` route: the four data machines verify the certificate and stop.

What the certificate claims, and what this script checks before it posts:

* **the tree.**  The local suites ran on a commit whose tree is the merge of
  the head with a named ``development`` commit (``git merge-tree``, the same
  tree GitHub's merge has).  Usually that commit is the head itself, with
  development already merged in.
* **the ordinary suite** (``bin/local_suite.sbatch``) passed on that tree:
  exit status 0, no failure, no error.
* **the survey-file suite** (``bin/local_suite_data.sbatch``) passed on that
  tree: both prebuild steps and pytest exited 0, the run was not narrowed, no
  failure, no error.

It refuses unless both results exist, and takes the newest result of each kind.
The status description holds only commit and tree identities and four counts::

    v1 base=<development sha> tree=<merge tree> unit=<passed>/<skipped> data=<passed>/<skipped>

GitHub records who posted it; the workflow accepts it only from a person with
write access.  Nothing about the machine, the paths or the person is posted.

    scripts/certify_local.py 2850 --results DIR --dry-run     # show, post nothing
    scripts/certify_local.py 2850 --results DIR               # post
    scripts/certify_local.py 2850 --revoke                    # withdraw (posts `error`)
    scripts/certify_local.py 2850 --check                     # what would the workflow read?

Development moves.  The certificate names the development commit it was tested
with, and the workflow accepts it only while the merge GitHub built sits on
that same commit.  After development moves, a new event (a push) validates in
full unless the new merge is tested and certified again.

Posting a status starts no workflow run.  Certify first and then open the pull
request or mark it ready; or re-run the workflow run ("Re-run all jobs").
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import textwrap

CONTEXT = 'local-certified'
SHA = re.compile(r'[0-9a-f]{40}')
#: Must stay equal to DESCRIPTION in the workflow's certificate lookup; a test compares them.
DESCRIPTION = re.compile(r'v1 base=([0-9a-f]{40}) tree=([0-9a-f]{40})'
                         r' unit=([0-9]{1,7})/([0-9]{1,7}) data=([0-9]{1,7})/([0-9]{1,7})')
#: GitHub truncates a status description at 140 characters.
MAX_DESCRIPTION = 140
#: Fewest passed tests for a result to count as the whole suite.  Guards
#: against certifying a run that collected almost nothing.  On development
#: 180eb57bc (2026-12-31) the ordinary suite passed 29,141 tests.
MIN_UNIT, MIN_DATA = 20_000, 5_000
KINDS = {'unit': 'suite-*.result', 'data': 'data-*.result'}
WORKFLOW = Path(__file__).resolve().parents[1] / '.github/workflows/pr-data-validation.yml'


class Refused(Exception):
    """The certificate cannot be issued; the message says why."""


def run(*args, cwd=None):
    done = subprocess.run(args, cwd=cwd, text=True, capture_output=True, timeout=120)
    if done.returncode:
        raise Refused(f"{' '.join(args[:3])} ... failed: {done.stderr.strip() or done.returncode}")
    return done.stdout.strip()


def count(word, tail):
    found = re.search(r'(?<![\w.])([0-9]+) ' + word + r'\b', tail)
    return int(found[1]) if found else 0


def parse_result(kind, line):
    """One result line -> {'sha', 'passed', 'skipped'}; Refused if it is not a pass.

    ``TAG SHA rc=N [scope=full|partial] [prebuild make rc=N prebuild shocks rc=N] <pytest tail>``
    """
    fields = line.split()
    if len(fields) < 4 or not SHA.fullmatch(fields[1]) or not re.fullmatch(r'rc=-?[0-9]+', fields[2]):
        raise Refused('not a result line')
    tail = ' '.join(fields[3:])
    if fields[2] != 'rc=0':
        raise Refused(f'pytest exited with {fields[2]}')
    if 'scope=partial' in fields:
        raise Refused('the run was narrowed by extra pytest arguments')
    if kind == 'data':
        for step in ('make', 'shocks'):
            if not re.search(rf'\bprebuild {step} rc=0\b', tail):
                raise Refused(f'the {step} prebuild did not exit 0')
    for word in ('failed', 'error', 'errors'):
        if count(word, tail):
            raise Refused(f'pytest reported {count(word, tail)} {word}')
    passed = count('passed', tail)
    if not passed:
        raise Refused('no passed count in the result line')
    return {'sha': fields[1], 'passed': passed, 'skipped': count('skipped', tail)}


def tree_of(repo, commit):
    done = subprocess.run(['git', '-C', str(repo), 'rev-parse', '--verify', '--quiet', commit + '^{tree}'],
                          text=True, capture_output=True, timeout=60)
    return done.stdout.strip() if done.returncode == 0 else None


def merge_tree(repo, base, head):
    """The tree of merging `head` into `base`, as GitHub's test merge has it."""
    for commit in (base, head):
        if tree_of(repo, commit) is None:
            raise Refused(f'commit {commit} is not in this repository; fetch it first')
    done = subprocess.run(['git', '-C', str(repo), 'merge-tree', '--write-tree', base, head],
                          text=True, capture_output=True, timeout=120)
    tree = done.stdout.split('\n', 1)[0].strip()
    if done.returncode or not SHA.fullmatch(tree):
        raise Refused('the head does not merge cleanly with that development commit')
    return tree


def newest_result(kind, results, repo, tree):
    """The newest result of `kind` whose commit has `tree`; it must be a pass."""
    found = []
    for path in sorted(Path(results).glob(KINDS[kind])):
        line = path.read_text(encoding='utf-8', errors='replace').strip()
        fields = line.split()
        if len(fields) > 1 and SHA.fullmatch(fields[1]) and tree_of(repo, fields[1]) == tree:
            found.append((path.stat().st_mtime, path.name, line))
    if not found:
        raise Refused(f'no {kind} result ({KINDS[kind]}) for a commit with tree {tree}')
    _, name, line = max(found)
    try:
        return parse_result(kind, line)
    except Refused as error:
        raise Refused(f'the newest {kind} result for this tree ({name}) is not a pass: {error}') from None


def describe(base, tree, unit, data):
    text = (f"v1 base={base} tree={tree} unit={unit['passed']}/{unit['skipped']}"
            f" data={data['passed']}/{data['skipped']}")
    if not DESCRIPTION.fullmatch(text) or len(text) > MAX_DESCRIPTION:
        raise Refused('the certificate does not fit the v1 form')
    return text


def certificate(repo, results, head, base, min_unit=MIN_UNIT, min_data=MIN_DATA):
    """The status description for (head, base), or Refused."""
    for value in (head, base):
        if not SHA.fullmatch(value):
            raise Refused('expected full 40-character commit ids')
    tree = merge_tree(repo, base, head)
    unit = newest_result('unit', results, repo, tree)
    data = newest_result('data', results, repo, tree)
    for kind, result, least in (('unit', unit, min_unit), ('data', data, min_data)):
        if result['passed'] < least:
            raise Refused(f"the {kind} result passed {result['passed']} tests; at least {least} are expected")
    return describe(base, tree, unit, data)


# ---- GitHub, through the `gh` command -------------------------------------------------

def gh_json(*args):
    return json.loads(run('gh', 'api', *args))


def repository(repo):
    for remote in ('github', 'origin', 'upstream'):
        done = subprocess.run(['git', '-C', str(repo), 'remote', 'get-url', remote],
                              text=True, capture_output=True, timeout=60)
        found = re.search(r'github\.com[:/]([\w.-]+/[\w.-]+?)(?:\.git)?$', done.stdout.strip())
        if done.returncode == 0 and found:
            return found[1]
    raise Refused('no GitHub remote found; pass --repo OWNER/NAME')


def resolve_target(target, name):
    """A pull request number or a commit id -> the head commit to certify."""
    if SHA.fullmatch(target):
        return target
    if not re.fullmatch(r'[1-9][0-9]*', target):
        raise Refused('give a pull request number or a full commit id')
    pr = gh_json(f'repos/{name}/pulls/{target}')
    if pr.get('state') != 'open':
        raise Refused(f'pull request #{target} is not open')
    if pr['base']['ref'] != 'development' or pr['base']['repo']['full_name'] != name:
        raise Refused('only pull requests into development of this repository are certified')
    if pr['head']['repo'] is None or pr['head']['repo']['full_name'] != name:
        raise Refused('a pull request from a fork cannot be certified')
    return pr['head']['sha']


def development_tip(name):
    return gh_json(f'repos/{name}/git/ref/heads/development')['object']['sha']


def post(name, head, state, description, dry_run):
    command = ['gh', 'api', '-X', 'POST', f'repos/{name}/statuses/{head}',
               '-f', f'state={state}', '-f', f'context={CONTEXT}', '-f', f'description={description}']
    if dry_run:
        print('dry run, nothing posted. Would run:\n  ' + ' '.join(
            repr(part) if ' ' in part else part for part in command))
        return
    run(*command)
    print(f'posted {CONTEXT}={state} on {head}')


def workflow_lookup():
    """The workflow's own certificate reader, so --check cannot drift from it."""
    text = WORKFLOW.read_text(encoding='utf-8')
    body = text.split('# BEGIN_PR_DATA_CERTIFICATE_LOOKUP\n', 1)[1].split('# END_PR_DATA_CERTIFICATE_LOOKUP', 1)[0]
    lines = textwrap.dedent(body).strip().splitlines()[1:-1]
    namespace = {'__name__': 'certificate_lookup'}
    exec(compile('\n'.join(lines) + '\n', str(WORKFLOW), 'exec'), namespace)   # noqa: S102
    return namespace


def check(name, head):
    """Read-only: what the workflow's classifier would read on `head` now."""
    lookup = workflow_lookup()
    try:
        found = lookup['read_certificate'](
            gh_json(f"repos/{name}/commits/{head}/statuses?per_page={lookup['PAGE']}"),
            lambda login: gh_json(f'repos/{name}/collaborators/{login}/permission'), head)
    except lookup['NoCertificate'] as error:
        print(f'{head}: no certificate ({error}); the workflow validates in full')
        return 1
    print(f'{head}: ' + ' '.join(f'{k}={v}' for k, v in found.items()))
    print('The route is `certified` only if the merge GitHub built sits on that development '
          'commit and has that tree.')
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n', 1)[0])
    parser.add_argument('target', help='pull request number, or the full head commit id')
    parser.add_argument('--results', default=os.environ.get('LSMS_CI_RESULTS'),
                        help='directory of suite-*.result and data-*.result (default: $LSMS_CI_RESULTS)')
    parser.add_argument('--repo', help='OWNER/NAME on GitHub (default: from the git remotes)')
    parser.add_argument('--base', help='development commit the tree was tested with '
                                       '(default: the tip of development on GitHub now)')
    parser.add_argument('--git-dir', default='.', help='a clone holding the commits (default: .)')
    parser.add_argument('--min-unit', type=int, default=MIN_UNIT)
    parser.add_argument('--min-data', type=int, default=MIN_DATA)
    parser.add_argument('--dry-run', action='store_true', help='verify everything, post nothing')
    action = parser.add_mutually_exclusive_group()
    action.add_argument('--revoke', action='store_true', help='post an `error` status that withdraws a certificate')
    action.add_argument('--check', action='store_true', help='read-only: show what the workflow would read')
    args = parser.parse_args(argv)
    try:
        name = args.repo or repository(args.git_dir)
        if not re.fullmatch(r'[\w.-]+/[\w.-]+', name):
            raise Refused('--repo must be OWNER/NAME')
        head = resolve_target(args.target, name)
        if args.check:
            return check(name, head)
        if args.revoke:
            post(name, head, 'error', 'v1 revoked', args.dry_run)
            return 0
        if not args.results or not Path(args.results).is_dir():
            raise Refused('give the results directory with --results or $LSMS_CI_RESULTS')
        base = args.base or development_tip(name)
        description = certificate(args.git_dir, args.results, head, base, args.min_unit, args.min_data)
        print(f'head {head}\n{description}')
        post(name, head, 'success', description, args.dry_run)
    except Refused as error:
        print(f'refused: {error}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
