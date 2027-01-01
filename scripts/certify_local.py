#!/usr/bin/env python3
"""Certify that a pull request's exact merge passed the whole suite locally (GH #2846).

A certificate is a commit status with the context ``local-certified`` on the
pull request's head commit.  ``.github/workflows/pr-data-validation.yml`` looks
for it and, when it covers exactly the merge GitHub built, takes the
``certified`` route: the four data machines confirm the certificate and stop.

Three steps::

    scripts/certify_local.py 2850 --prepare      # build the merge commit, publish it, print the job command
    #   ... run that job (bin/local_suite_full.sbatch); or let --submit start it
    scripts/certify_local.py 2850 --dry-run      # check the result, show what would be posted
    scripts/certify_local.py 2850                # post

    scripts/certify_local.py 2850 --check        # read-only: what would the workflow read?
    scripts/certify_local.py 2850 --revoke       # withdraw (see below)

What a certificate attests, and what this script checks before it posts:

* **The tree.**  The job ran on the merge of the head with a named
  ``development`` commit: the commit ``--prepare`` builds with ``git
  merge-tree``, whose tree is the tree of GitHub's test merge.  The result line
  names that tree.
* **The whole suite, as GitHub's full route runs it**, in one job
  (``bin/local_suite_full.sbatch``; its header lists what is the same and what
  is not).  The result must say ``scope=full``, ``rc=0``, both prebuild steps
  ``rc=0``, no failure and no error.
* **Complete, by GitHub's own accounting.**  The job runs the shard plugin as
  shard 1 of 1 and leaves its receipt.  The receipt must show that every
  collected test ran (``executed == tests == all_tests``), that no table build
  failed, that no file skipped itself at collection, and that no file skipped
  more tests than ``.github/pr_data_shards.json`` *of the tested tree* allows:
  the rule ``scripts/private_ci_check.py`` applies to each GitHub shard.  The
  result line's passed, skipped and xfailed counts must add up to the receipt's.
  Skips by a ``skip``/``skipif`` mark may not exceed GitHub's count
  (``MAX_MARKED_SKIPS``).
* **The commit and its collection.**  The commit the job ran is one this clone
  holds, its tree is the merge tree (the result line's ``tree=`` is not taken
  on trust) and its first parent is the named ``development`` commit.  The job
  also collects that parent; no test file may collect fewer tests in the merge
  than in the parent unless the merge changes that file.

The newest result for the tree decides; an older pass does not outvote a newer
failure, and a rerun that passes does.  The status description holds only
identities and counts::

    v1 base=<development sha> tree=<merge tree> tests=<n> passed=<n> skipped=<n>

GitHub records who posted it; the workflow accepts it only from a person with
write access.  Nothing about the machine, the paths or the person is posted.

**Development moves.**  The certificate names the development commit it was
tested with, and the workflow accepts it only while the merge GitHub built
sits on that same commit.  After a merge into development, every other open
certificate is spent: prepare, run and certify again on the new tip.

**Posting starts no run.**  Certify, then open the pull request or mark it
ready; or use "Re-run all jobs" on the workflow run.

**--revoke is prospective.**  It posts an ``error`` status, which stops later
lookups.  A check that is already green stays green; "Re-run all jobs" (not
"Re-run failed jobs") or a push re-reads the status.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import textwrap

CONTEXT = 'local-certified'
SHA = re.compile(r'[0-9a-f]{40}')
#: Must stay equal to DESCRIPTION in the workflow's certificate lookup; a test compares them.
DESCRIPTION = re.compile(r'v1 base=([0-9a-f]{40}) tree=([0-9a-f]{40})'
                         r' tests=([0-9]{1,6}) passed=([0-9]{1,6}) skipped=([0-9]{1,6})')
#: GitHub truncates a status description at 140 characters.
MAX_DESCRIPTION = 140
RESULTS = 'full-*.result'
JOB = 'bin/local_suite_full.sbatch'
ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / '.github/workflows/pr-data-validation.yml'
SHARD_CONFIG = '.github/pr_data_shards.json'
COLLECTION_KEYS = {'commit', 'parent', 'tested', 'parent_tests'}
RECEIPT_KEYS = {'shard', 'shards', 'files', 'tests', 'all_files', 'all_tests', 'all_names',
                'collection_skips', 'executed', 'skips', 'failed_builds', 'marked_skips'}
#: Recorded expectations, from GitHub's own accounting on 2026-12-31 (see
#: CONTRIBUTING.org).  This file is one the workflow will not certify a change
#: to, so a pull request that loosens them validates in full on GitHub.
#:
#: Tests skipped by a `skip` mark, or a `skipif` whose condition was already
#: true at import (what the shard plugin counts apart as `marked_skips`).
#: GitHub's four shards reported 19, and so did the local run on development.
#: No per-file limit covers these; every other skip is held to the per-file
#: limits (the 95 tests that skipped under LSMS_SKIP_AUTH were caught there).
MAX_MARKED_SKIPS = 19
#: The merge commit is built with a fixed identity and the base's date, so the
#: same head and base always give the same commit id.
IDENTITY = {'GIT_AUTHOR_NAME': 'local-certified', 'GIT_AUTHOR_EMAIL': 'local-certified@invalid',
            'GIT_COMMITTER_NAME': 'local-certified', 'GIT_COMMITTER_EMAIL': 'local-certified@invalid'}


class Refused(Exception):
    """The certificate cannot be issued; the message says why."""


def run(*args, cwd=None, env=None):
    done = subprocess.run(args, cwd=cwd, env=env, text=True, capture_output=True, timeout=300)
    if done.returncode:
        raise Refused(f"{' '.join(args[:3])} ... failed: {done.stderr.strip() or done.returncode}")
    return done.stdout.strip()


def git(repo, *args, env=None):
    return run('git', '-C', str(repo), *args, env=env)


# ---- the merge under test ---------------------------------------------------------------

def merge_tree(repo, base, head):
    """The tree of merging `head` into `base`, as GitHub's test merge has it."""
    for commit in (base, head):
        if not SHA.fullmatch(commit):
            raise Refused('expected full 40-character commit ids')
        done = subprocess.run(['git', '-C', str(repo), 'cat-file', '-e', commit + '^{commit}'],
                              capture_output=True, timeout=60)
        if done.returncode:
            raise Refused(f'commit {commit} is not in this repository; fetch it first')
    done = subprocess.run(['git', '-C', str(repo), 'merge-tree', '--write-tree', base, head],
                          text=True, capture_output=True, timeout=300)
    tree = done.stdout.split('\n', 1)[0].strip()
    if done.returncode or not SHA.fullmatch(tree):
        raise Refused('the head does not merge cleanly with that development commit')
    return tree


def merge_commit(repo, base, head):
    """(commit, tree): the merge of `head` into `base`, parents in GitHub's order."""
    tree = merge_tree(repo, base, head)
    date = git(repo, 'show', '-s', '--format=%cI', base)
    env = {**os.environ, **IDENTITY, 'GIT_AUTHOR_DATE': date, 'GIT_COMMITTER_DATE': date}
    commit = git(repo, 'commit-tree', tree, '-p', base, '-p', head,
                 '-m', f'Test merge of {head} into development {base}', env=env)
    if not SHA.fullmatch(commit):
        raise Refused('could not build the merge commit')
    return commit, tree


# ---- the result of the local run --------------------------------------------------------

def count(word, tail):
    found = re.search(r'(?<![\w.])([0-9]+) ' + word + r'\b', tail)
    return int(found[1]) if found else 0


def parse_result(line):
    """One result line -> its commit, tree and counts; Refused unless it is a full pass.

    ``TAG SHA rc=N scope=full tree=TREE prebuild make rc=N prebuild shocks rc=N <pytest tail>``
    """
    fields = line.split()
    if len(fields) < 5 or not SHA.fullmatch(fields[1]) or not re.fullmatch(r'rc=-?[0-9]+', fields[2]):
        raise Refused('not a result line')
    tail = ' '.join(fields[3:])
    scopes = [field for field in fields[3:] if field.startswith('scope=')]
    if scopes != ['scope=full']:
        raise Refused('the line does not say scope=full: the run was narrowed, or is of an older kind')
    trees = [field[5:] for field in fields[3:] if field.startswith('tree=')]
    if len(trees) != 1 or not SHA.fullmatch(trees[0]):
        raise Refused('the line does not name the tree it tested')
    if fields[2] != 'rc=0':
        raise Refused(f'pytest exited with {fields[2]}')
    for step in ('make', 'shocks'):
        if len(re.findall(rf'\bprebuild {step} rc=0\b', tail)) != 1:
            raise Refused(f'the {step} prebuild did not exit 0')
    for word in ('failed', 'error', 'errors'):
        if count(word, tail):
            raise Refused(f'pytest reported {count(word, tail)} {word}')
    passed = count('passed', tail)
    if not passed:
        raise Refused('no passed count in the result line')
    return {'sha': fields[1], 'tree': trees[0], 'passed': passed, 'skipped': count('skipped', tail),
            'other': count('xfailed', tail) + count('xpassed', tail)}


def skip_rules():
    """GitHub's per-file skip rule, from the script that applies it to each shard."""
    spec = importlib.util.spec_from_file_location('_private_ci_check', ROOT / 'scripts/private_ci_check.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module._undeclared_skips


def tested_commit(repo, sha, base, tree):
    """Refused unless `sha` is here, has the merge tree, and sits on the named development commit."""
    done = subprocess.run(['git', '-C', str(repo), 'show', '-s', '--format=%T %P', sha + '^{commit}'],
                          text=True, capture_output=True, timeout=60)
    fields = done.stdout.split()
    if done.returncode or not fields:
        raise Refused(f'the commit the job ran ({sha}) is not in this repository; run --prepare here, or fetch it')
    if fields[0] != tree:
        raise Refused(f'the commit the job ran has tree {fields[0]}, which is not the tree of this merge')
    if fields[1:2] != [base]:
        raise Refused('the commit the job ran is not a merge onto the named development commit')


def collection_kept(collection, receipt, repo, sha, base):
    """Refused if a test file the merge does not change collects fewer tests than on `base`.

    Returns the number of tests `base` collects.
    """
    if not isinstance(collection, dict) or set(collection) != COLLECTION_KEYS:
        raise Refused('the collection record is not one the job writes')
    tested, before = collection['tested'], collection['parent_tests']
    for counts in (tested, before):
        if type(counts) is not dict or not counts or any(
                type(name) is not str or type(n) is not int or n < 1 for name, n in counts.items()):
            raise Refused('the collection record is malformed')
    if collection['commit'] != sha:
        raise Refused('the collection record is of another commit')
    if collection['parent'] != base:
        raise Refused('the collection record compares with another development commit')
    if sorted(tested) != receipt['files'] or sum(tested.values()) != receipt['tests']:
        raise Refused('the collection record does not match the run: '
                      f"{sum(tested.values())} tests in {len(tested)} files, the run had "
                      f"{receipt['tests']} in {len(receipt['files'])}")
    changed = set(git(repo, 'diff', '--no-renames', '--name-only', '-z', base, sha, '--').split('\0'))
    lost = [f'{name}: {tested.get(name, 0)}, was {n}' for name, n in sorted(before.items())
            if tested.get(name, 0) < n and name not in changed]
    if lost:
        raise Refused('test files the merge does not change collect fewer tests than on development:\n  '
                      + '\n  '.join(lost[:20]))
    return sum(before.values())


def complete(result, receipt, repo):
    """Refused unless the receipt shows the whole collection ran, within the declared skips."""
    if not isinstance(receipt, dict) or set(receipt) != RECEIPT_KEYS:
        raise Refused('the receipt is not one the shard plugin writes')
    numbers = ('shard', 'shards', 'tests', 'all_tests', 'all_files', 'executed', 'marked_skips')
    if any(type(receipt[key]) is not int or receipt[key] < 0 for key in numbers):
        raise Refused('the receipt is malformed')
    if (receipt['shard'], receipt['shards']) != (1, 1):
        raise Refused('the receipt is of one shard of several, not of the whole suite')
    if not receipt['tests'] or not (receipt['tests'] == receipt['all_tests'] == receipt['executed']):
        raise Refused(f"{receipt['executed']} of {receipt['all_tests']} collected tests ran")
    if receipt['marked_skips'] > MAX_MARKED_SKIPS:
        raise Refused(f"{receipt['marked_skips']} tests were skipped by a skip or skipif mark; GitHub skips "
                      f"{MAX_MARKED_SKIPS}. The log's SKIPPED lines name them (-rs)")
    if receipt['failed_builds']:
        raise Refused('a table build failed: ' + ', '.join(map(str, receipt['failed_builds'])))
    if receipt['collection_skips']:
        raise Refused('files skipped themselves at collection, so their tests ran nowhere: '
                      + ', '.join(map(str, receipt['collection_skips'])))
    per_file = receipt['skips']
    files = receipt['files']
    if type(files) is not list or any(type(name) is not str for name in files) or files != sorted(set(files)):
        raise Refused('the receipt is malformed')
    if type(per_file) is not dict or any(
            type(pair) is not list or [type(n) for n in pair] != [int, int] or not 0 < pair[0] <= pair[1]
            for pair in per_file.values()):
        raise Refused('the receipt is malformed')
    over = skip_rules()({'merge': result['tree'], 'skips': per_file}, Path(repo))
    if over:
        raise Refused('more tests skipped than GitHub allows:\n  ' + '\n  '.join(over))
    skipped = sum(pair[0] for pair in per_file.values()) + receipt['marked_skips']
    if result['skipped'] != skipped:
        raise Refused(f"the result line counts {result['skipped']} skipped tests, the receipt {skipped}")
    if result['passed'] + result['skipped'] + result['other'] != receipt['tests']:
        raise Refused(f"passed, skipped and xfailed add up to {result['passed'] + result['skipped'] + result['other']}"
                      f", not to the {receipt['tests']} tests collected")
    return {'tests': receipt['tests'], 'passed': result['passed'], 'skipped': skipped}


def read_json(path, what):
    if not path.is_file():
        raise Refused(f'the run left no {what}')
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except ValueError:
        raise Refused(f'the {what} is not JSON') from None


def newest_result(results, repo, base, tree):
    """The newest full-suite result naming `tree`; it must be a complete pass of that merge."""
    found = []
    for path in sorted(Path(results).glob(RESULTS)):
        line = path.read_text(encoding='utf-8', errors='replace').strip()
        if f'tree={tree}' in line.split():
            found.append((path.stat().st_mtime, path.name, path, line))
    if not found:
        raise Refused(f'no full-suite result ({RESULTS}) for tree {tree}; run {JOB} on the merge commit')
    _, name, path, line = max(found)
    try:
        result = parse_result(line)
        # The line's own `tree=` only selected it; what ran is the commit it names.
        tested_commit(repo, result['sha'], base, tree)
        stem = path.name[:-len('.result')]
        receipt = read_json(path.with_name(stem + '.receipt.json'),
                            'receipt (the workers disagreed, or the shard plugin did not run)')
        counts = complete({**result, 'tree': tree}, receipt, repo)
        collection = read_json(path.with_name(stem + '.collection.json'),
                               'collection record (a collection failed, or the commit has no parent)')
        counts['before'] = collection_kept(collection, receipt, repo, result['sha'], base)
        return counts
    except Refused as error:
        raise Refused(f'the newest result for this tree ({name}) is not a complete pass: {error}') from None


def describe(base, tree, counts):
    text = (f"v1 base={base} tree={tree} tests={counts['tests']} passed={counts['passed']}"
            f" skipped={counts['skipped']}")
    if not DESCRIPTION.fullmatch(text) or len(text) > MAX_DESCRIPTION:
        raise Refused('the certificate does not fit the v1 form')
    return text


def certificate(repo, results, head, base):
    """The status description for (head, base), or Refused."""
    tree = merge_tree(repo, base, head)
    counts = newest_result(results, repo, base, tree)
    print(f"collected {counts['tests']} tests; development {base} collects {counts['before']}; "
          'no unchanged test file collects fewer')
    return describe(base, tree, counts)


# ---- GitHub, through the `gh` command ---------------------------------------------------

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
        print('dry run, nothing posted. Would run:\n  ' + ' '.join(map(shlex.quote, command)))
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
          'commit, has that tree, and changes none of the files the local run takes on trust.')
    return 0


def prepare(repo, head, base, tag, submit, dry_run):
    """Build the merge commit, publish it where the job clones from, and name the job."""
    commit, tree = merge_commit(repo, base, head)
    source, extra = os.environ.get('LSMS_CI_SOURCE'), shlex.split(os.environ.get('LSMS_CI_SBATCH', ''))
    job = ['sbatch', *extra, '-J', f'full-{tag}', JOB, tag, commit]
    print(f'head  {head}\nbase  {base}\nmerge {commit}\ntree  {tree}')
    if not source:
        print('LSMS_CI_SOURCE is not set: publish the merge commit where the job clones from, then run\n  '
              + ' '.join(map(shlex.quote, job)))
        return 0
    # Only ever into a repository on this machine: the merge commit is never sent to a remote.
    if re.match(r'[A-Za-z][A-Za-z0-9+.-]*:|[^/]*@', source) or not Path(source).is_dir():
        print('LSMS_CI_SOURCE is not a local directory, so nothing is published. Make the merge commit '
              'reachable from it, then run\n  ' + ' '.join(map(shlex.quote, job)))
        return 0
    publish = ['git', '-C', str(repo), 'push', '--quiet', source, f'{commit}:refs/ci/{tag}']
    if dry_run:
        print('dry run, nothing published or submitted. Would run:\n  ' + ' '.join(map(shlex.quote, publish))
              + '\n  ' + ' '.join(map(shlex.quote, job)))
        return 0
    run(*publish)
    print(f'published as refs/ci/{tag} in the job source')
    if submit:
        print(run(*job, cwd=str(ROOT)))
    else:
        print('run:\n  ' + ' '.join(map(shlex.quote, job)))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n', 1)[0])
    parser.add_argument('target', help='pull request number, or the full head commit id')
    parser.add_argument('--results', default=os.environ.get('LSMS_CI_RESULTS'),
                        help='directory of full-*.result and their receipts (default: $LSMS_CI_RESULTS)')
    parser.add_argument('--repo', help='OWNER/NAME on GitHub (default: from the git remotes)')
    parser.add_argument('--base', help='development commit to test and certify with '
                                       '(default: the tip of development on GitHub now)')
    parser.add_argument('--git-dir', default='.', help='a clone holding the commits (default: .)')
    parser.add_argument('--tag', help='name of the job and its result (default: from the target and commits)')
    parser.add_argument('--dry-run', action='store_true', help='check everything, publish and post nothing')
    action = parser.add_mutually_exclusive_group()
    action.add_argument('--prepare', action='store_true',
                        help='build the merge commit, publish it to $LSMS_CI_SOURCE and print the job command')
    action.add_argument('--submit', action='store_true', help='--prepare, then start the job with sbatch $LSMS_CI_SBATCH')
    action.add_argument('--revoke', action='store_true',
                        help='post an `error` status: later lookups find no certificate; a check that is '
                             'already green stays green until "Re-run all jobs" or a push')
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
        base = args.base or development_tip(name)
        if args.prepare or args.submit:
            tag = args.tag or f"{'pr' + args.target if args.target.isdigit() else 'c'}-{head[:9]}-{base[:9]}"
            if not re.fullmatch(r'[A-Za-z0-9._-]+', tag):
                raise Refused('--tag may hold letters, digits, dot, underscore and hyphen')
            return prepare(args.git_dir, head, base, tag, args.submit, args.dry_run)
        if not args.results or not Path(args.results).is_dir():
            raise Refused('give the results directory with --results or $LSMS_CI_RESULTS')
        description = certificate(args.git_dir, args.results, head, base)
        print(f'head {head}\n{description}')
        post(name, head, 'success', description, args.dry_run)
    except Refused as error:
        print(f'refused: {error}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
