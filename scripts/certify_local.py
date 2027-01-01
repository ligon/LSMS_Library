#!/usr/bin/env python3
"""Certify that a pull request's exact merge passed the whole suite locally (GH #2846).

A certificate is a commit status with the context ``local-certified`` on the
pull request's head commit.  ``.github/workflows/pr-data-validation.yml`` looks
for it and, when it covers exactly the merge GitHub built, takes the
``certified`` route: the four data machines confirm the certificate and stop.

Three steps (for several pull requests at once, see "A train" below)::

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
  ``rc=0``, no failure and no error, and a per-test time limit of at least
  GitHub's 600 s, named in the line.  A site may set a longer one
  (``LSMS_CI_TIMEOUT``).  That cannot turn a failing assertion into a pass, but
  it can pass a test that GitHub's full route would kill at 600 s: the site
  accepts this where its machine is the slower one.
* **Complete, by GitHub's own accounting.**  The job runs the shard plugin as
  shard 1 of 1 and leaves its receipt.  The receipt must show that every
  collected test ran (``executed == tests == all_tests``), that no table build
  failed, that no file skipped itself at collection, and that no file skipped
  more tests than ``.github/pr_data_shards.json`` *of the tested tree* allows:
  the rule ``scripts/private_ci_check.py`` applies to each GitHub shard.  The
  result line's passed, skipped and xfailed counts must add up to the receipt's.
  Skips by a ``skip``/``skipif`` mark may not exceed GitHub's count
  (``MAX_MARKED_SKIPS``).
* **The tests marked ``nightly`` too, unless the job was told otherwise.**  The
  job runs them by default (GitHub's pull-request shards do not), so a
  certificate normally covers MORE than GitHub's full route.  With
  ``--no-nightly`` the job leaves them out, as GitHub does; the receipt counts
  them (``nightly_deselected``), and this script prints the number before it
  posts.  Either way it refuses a tree that marks more than ``MAX_NIGHTLY``
  tests.  The posted description has no field
  for it: ``tests=`` is what ran.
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

**A train: several pull requests, one run.**  Because every merge spends the
other certificates, N pull requests certified one by one cost N runs in
series.  ``--train`` certifies an ORDERED group with one run (ruling of
2026-12-31)::

    scripts/certify_local.py --train 2851 2852 2853 --submit     # build the chain, run the suite once
    scripts/certify_local.py --train 2851 2852 2853 --dry-run    # check the result, show the statuses
    scripts/certify_local.py --train 2851 2852 2853              # post one status on each head
    scripts/certify_local.py --train 2851 2852 2853 --revoke     # withdraw all of them (or one head alone)

It builds development -> development + PR1 -> (development + PR1) + PR2 -> ...,
each step with ``git merge-tree`` on a merge commit whose parents are the
previous step and the head, as GitHub's ``--merge`` makes them, and runs the
job ONCE, on the last tree.  Every check above applies to that run, against the
development commit the train starts from.  The statuses::

    v2 base=<development commit> tree=<tree after member 1> tests= passed= skipped=      (member 1)
    v2 onto=<tree after member k-1> tree=<tree after member k> tests= passed= skipped=   (member k > 1)

* **Only the last tree was tested.**  The trees development has between the
  first and the last landing did not run the suite, alone or at all.  Land the
  members in order, with nothing else merging in between, and all of them: a
  train that stops half way leaves development on a tree no run
  covered.  The counts in every member's status are those of the one run.
* **A status is a standing offer: REVOKE THE WHOLE TRAIN when it will not land
  whole.**  A member is accepted whenever development has the tree before it,
  whether or not the members after it ever land.  If a head moves, a member is
  closed, GitHub calls a member conflicting, or anything else merges, the
  members that still hold a status would carry development further along a
  chain whose tested end will never arrive.  Withdraw them all with the one
  command the certifier prints (``--train <heads> --revoke``; it reaches
  members that have already merged), then certify what remains from the new
  tip.  To test the tree development was left on:
  ``sbatch $LSMS_CI_SBATCH -J full-TAG bin/local_suite_full.sbatch TAG <tip>``
  (no certificate comes of it).
* **What the workflow checks for a member.**  GitHub's merge commits are not
  the local ones, so a later member cannot name the commit it lands on.  It
  names two TREES, and the workflow compares both with what GitHub built: the
  tree of the development commit the merge sits on (``onto``) and the tree of
  the merge (``tree``).  Member 1 names the starting commit itself, as v1
  does.  A member whose predecessor has not landed, or that follows a merge
  which is no part of the train, fails the comparison and is validated in
  full.  There is no list of the train on GitHub and nothing else to trust:
  each status holds its own two trees, and the whole chain can be read back
  from the members' statuses.  Order is known by tree only: if members land
  in another order and development still arrives at a tree the train names
  (possible when they touch different files), the next member is accepted,
  because the merge it makes is the very tree the train planned.
* **Fewer tests in a file.**  One pull request may lose tests only in a file
  it changes.  In a train the member that changes a file need not be the one
  that loses its tests, so every such file is refused until it is named with
  ``--allow-fewer FILE``; it is printed with the members that change it.  A
  file no member changes is refused whatever is named.
* **Refused before any run**: the same pull request or head twice, a member
  that does not merge cleanly after those before it, a member that leaves the
  tree unchanged or returns it to an earlier one (its place could not be told
  by tree), and a member that changes a file the local run takes on trust
  (``UNCERTIFIABLE`` in ``.github/scripts/pr_certified_route.py``: the later
  members would be accepted on a run that never installed it).
* **Each member needs a new run after the one before it has landed** (draft to
  ready, or close and reopen): a run started earlier tested a merge onto the
  older development and validates in full.
* Statuses are posted last member first, so if posting stops half way the
  members without one are validated in full before any certified member can
  be reached.  A moved head or a moved development changes the last tree, and
  there is then no result for it: nothing is posted.  (Members that touch
  different files give the same last tree in any order; the statuses then
  name the trees of the order given when posting.)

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
#: A member of a train.  Must stay equal to TRAIN in the workflow's lookup; a test compares them.
TRAIN = re.compile(r'v2 (?:base=([0-9a-f]{40})|onto=([0-9a-f]{40})) tree=([0-9a-f]{40})'
                   r' tests=([0-9]{1,6}) passed=([0-9]{1,6}) skipped=([0-9]{1,6})')
#: GitHub truncates a status description at 140 characters.
MAX_DESCRIPTION = 140
RESULTS = 'full-*.result'
JOB = 'bin/local_suite_full.sbatch'
ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / '.github/workflows/pr-data-validation.yml'
BINDING = ROOT / '.github/scripts/pr_certified_route.py'
SHARD_CONFIG = '.github/pr_data_shards.json'
COLLECTION_KEYS = {'commit', 'parent', 'tested', 'parent_tests'}
#: Absent from the receipt of a tree older than the nightly-only rule; both or neither.
NIGHTLY_KEYS = {'nightly_marked', 'nightly_deselected'}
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
#: Tests marked `nightly` (conftest.py: `runs_nightly`).  The local job runs
#: them unless it is given `--no-nightly`.  A run of a tree that marks more
#: than this many is not certified, whether it ran them or not; the tested
#: tree's own limit (`nightly` in .github/pr_data_shards.json) is applied as
#: well, as on GitHub.  tests/test_nightly_only_rule.py pins the same number,
#: so a new mark has to edit all three.
MAX_NIGHTLY = 102
#: GitHub's per-test time limit, in seconds.  The job's is LSMS_CI_TIMEOUT and
#: is recorded in the result line; a run with a shorter limit, or a line that
#: does not name one, is not certified.
MIN_TIMEOUT = 600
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


# ---- a train: several heads, merged in order ------------------------------------------

def tree_of(repo, commit):
    tree = git(repo, 'rev-parse', commit + '^{tree}')
    if not SHA.fullmatch(tree):
        raise Refused(f'{commit} has no tree')
    return tree


def on_trust():
    """Which changed paths rule the certified route out: the workflow's own rule, not a copy."""
    spec = importlib.util.spec_from_file_location('_pr_certified_route', BINDING)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.uncertifiable


def train_plan(repo, base, heads):
    """(steps, commit) for the heads merged in this order onto the development commit `base`.

    `steps` is one (head, tree before, tree after) per member: the tree
    development has when the member merges, and the tree its merge gives.
    Each merge is built on a commit whose parents are the previous step and
    the head, as GitHub's `--merge` makes them, so the merge bases are
    GitHub's.  `commit` is what the job runs: the LAST tree, with `base` as
    first parent (the job and the checks compare with the first parent) and
    the heads, in order, as the others.
    """
    if len(heads) < 2:
        raise Refused('a train has at least two members; certify one pull request without --train')
    if len(set(heads)) != len(heads):
        raise Refused('the train names the same head commit twice')
    trees, tip, steps, trusted = [tree_of(repo, base)], base, [], on_trust()
    for place, head in enumerate(heads, 1):
        try:
            tip, tree = merge_commit(repo, tip, head)
        except Refused as error:
            raise Refused(f'member {place} ({head}) cannot be merged after the members before it: {error}') from None
        if tree in trees:
            raise Refused(f'member {place} ({head}) leaves development on a tree it already had '
                          '(it changes nothing, or undoes an earlier member): its place cannot be told by tree')
        touched = trusted([path for path in git(
            repo, 'diff', '--no-renames', '--name-only', '-z', trees[-1], tree, '--').split('\0') if path])
        if touched:
            raise Refused(f'member {place} ({head}) changes what the local run takes on trust ('
                          + ' '.join(touched[:5]) + '): the members after it would be accepted on a run that '
                          'never installed it. Land it alone, by the full route')
        steps.append((head, trees[-1], tree))
        trees.append(tree)
    date = git(repo, 'show', '-s', '--format=%cI', base)
    env = {**os.environ, **IDENTITY, 'GIT_AUTHOR_DATE': date, 'GIT_COMMITTER_DATE': date}
    parents = [word for commit in (base, *heads) for word in ('-p', commit)]
    commit = git(repo, 'commit-tree', trees[-1], *parents,
                 '-m', f'Train of {len(heads)} heads onto development {base}', env=env)
    if not SHA.fullmatch(commit):
        raise Refused('could not build the commit of the train')
    return steps, commit


# ---- the result of the local run --------------------------------------------------------

def count(word, tail):
    found = re.search(r'(?<![\w.])([0-9]+) ' + word + r'\b', tail)
    return int(found[1]) if found else 0


def parse_result(line):
    """One result line -> its commit, tree and counts; Refused unless it is a full pass.

    ``TAG SHA rc=N scope=full tree=TREE timeout=N prebuild make rc=N prebuild shocks rc=N <pytest tail>``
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
    limits = [field[8:] for field in fields[3:] if field.startswith('timeout=')]
    if len(limits) != 1 or not re.fullmatch(r'[1-9][0-9]{0,5}', limits[0]):
        raise Refused('the line does not name one per-test time limit (timeout=N); a line without it is of '
                      'an older job script')
    limit = int(limits[0])
    if limit < MIN_TIMEOUT:
        raise Refused(f"the per-test time limit was {limit} s; GitHub's is {MIN_TIMEOUT} s, and a shorter one is not certified")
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
            'other': count('xfailed', tail) + count('xpassed', tail), 'timeout': limit}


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


def fewer_in_a_train(repo, tested, before, steps, allow):
    """Refused unless every test file that collects fewer tests is changed by a member AND named in `allow`.

    For one pull request a file may collect fewer tests if the pull request
    changes it: its own diff shows the loss.  In a train that excuse would come
    from ANY member: member A can lose tests in a file that only member B
    touches, and neither diff shows it.  Which member lost them cannot be told
    without collecting every step.  So the loss is named, with the members
    whose own step changes the file, and is accepted only when the certifier's
    user names the file too (--allow-fewer).  A file no member changes is
    refused whatever is named.
    """
    touched = [set(git(repo, 'diff', '--no-renames', '--name-only', '-z', onto, tree, '--').split('\0'))
               for _, onto, tree in steps]
    orphans, unnamed, allowed = [], [], []
    for name, n in sorted(before.items()):
        if tested.get(name, 0) >= n:
            continue
        members = [str(place) for place, paths in enumerate(touched, 1) if name in paths]
        text = f'{name}: {tested.get(name, 0)}, was {n}'
        if not members:
            orphans.append(text)
        else:
            (allowed if name in allow else unnamed).append(f"{text}; changed by member {', '.join(members)}")
    if orphans:
        raise Refused('test files no member changes collect fewer tests than on development:\n  '
                      + '\n  '.join(orphans[:20]))
    if unnamed:
        raise Refused('test files collect fewer tests than on development. In a train the member that changes '
                      'a file need not be the one that loses its tests: check each, then name it with '
                      '--allow-fewer FILE:\n  ' + '\n  '.join(unnamed[:20]))
    idle = sorted(set(allow) - {text.split(':', 1)[0] for text in allowed})
    if idle:
        raise Refused('--allow-fewer names files that collect no fewer tests: ' + ' '.join(idle))
    for text in allowed:
        print('fewer tests collected, allowed by --allow-fewer: ' + text)


def collection_kept(collection, receipt, repo, sha, base, steps=None, allow=()):
    """Refused if a test file the merge does not change collects fewer tests than on `base`.

    With `steps` (a train) the rule is per member and by name: fewer_in_a_train.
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
    if steps is not None:
        fewer_in_a_train(repo, tested, before, steps, allow)
        return sum(before.values())
    changed = set(git(repo, 'diff', '--no-renames', '--name-only', '-z', base, sha, '--').split('\0'))
    lost = [f'{name}: {tested.get(name, 0)}, was {n}' for name, n in sorted(before.items())
            if tested.get(name, 0) < n and name not in changed]
    if lost:
        raise Refused('test files the merge does not change collect fewer tests than on development:\n  '
                      + '\n  '.join(lost[:20]))
    return sum(before.values())


def complete(result, receipt, repo):
    """Refused unless the receipt shows the whole collection ran, within the declared skips."""
    # `nightly_deselected` is absent from the receipt of a tree older than the nightly-only rule.
    if not isinstance(receipt, dict) or set(receipt) - NIGHTLY_KEYS != RECEIPT_KEYS:
        raise Refused('the receipt is not one the shard plugin writes')
    numbers = ('shard', 'shards', 'tests', 'all_tests', 'all_files', 'executed', 'marked_skips')
    if any(type(receipt[key]) is not int or receipt[key] < 0 for key in numbers):
        raise Refused('the receipt is malformed')
    counted = set(receipt) & NIGHTLY_KEYS
    if counted not in (set(), NIGHTLY_KEYS) or any(
            type(receipt[key]) is not int or receipt[key] < 0 for key in counted):
        raise Refused('the receipt is malformed')
    nightly, marked = receipt.get('nightly_deselected'), receipt.get('nightly_marked')
    if counted and nightly > marked:
        raise Refused('the receipt is malformed')
    if counted and marked > MAX_NIGHTLY:
        raise Refused(f'the tested tree marks {marked} tests nightly; at most {MAX_NIGHTLY} are recorded as '
                      'nightly-only (MAX_NIGHTLY)')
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
    over = skip_rules()({'merge': result['tree'], 'skips': per_file, 'nightly_marked': marked or 0}, Path(repo))
    if over:
        raise Refused('more tests skipped than GitHub allows:\n  ' + '\n  '.join(over))
    skipped = sum(pair[0] for pair in per_file.values()) + receipt['marked_skips']
    if result['skipped'] != skipped:
        raise Refused(f"the result line counts {result['skipped']} skipped tests, the receipt {skipped}")
    if result['passed'] + result['skipped'] + result['other'] != receipt['tests']:
        raise Refused(f"passed, skipped and xfailed add up to {result['passed'] + result['skipped'] + result['other']}"
                      f", not to the {receipt['tests']} tests collected")
    return {'tests': receipt['tests'], 'passed': result['passed'], 'skipped': skipped, 'timeout': result['timeout'],
            'nightly': nightly, 'nightly_marked': marked}


def nightly_line(counts):
    """What the run did with the tests marked `nightly`: always printed, never posted."""
    left = counts.get('nightly')
    if left is None:
        return 'tests marked nightly: not recorded (the tested tree is older than the nightly-only rule)'
    marked = counts['nightly_marked']
    if left == 0:
        return (f'tests marked nightly: {marked} (at most {MAX_NIGHTLY}), 0 deselected; the run included '
                'every one, and the certificate covers them')
    return (f'tests marked nightly: {marked} (at most {MAX_NIGHTLY}), {left} deselected and NOT run '
            '(--no-nightly); the certificate does not cover them, as GitHub\'s pull-request shards do not')


def read_json(path, what):
    if not path.is_file():
        raise Refused(f'the run left no {what}')
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except ValueError:
        raise Refused(f'the {what} is not JSON') from None


def newest_result(results, repo, base, tree, steps=None, allow=()):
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
        counts['before'] = collection_kept(collection, receipt, repo, result['sha'], base, steps, allow)
        return counts
    except Refused as error:
        raise Refused(f'the newest result for this tree ({name}) is not a complete pass: {error}') from None


def describe(base, tree, counts):
    text = (f"v1 base={base} tree={tree} tests={counts['tests']} passed={counts['passed']}"
            f" skipped={counts['skipped']}")
    if not DESCRIPTION.fullmatch(text) or len(text) > MAX_DESCRIPTION:
        raise Refused('the certificate does not fit the v1 form')
    return text


def describe_member(base, onto, tree, counts):
    """The status of one train member: the first names the commit, the others a tree."""
    text = (f"v2 {'onto=' + onto if base is None else 'base=' + base} tree={tree} tests={counts['tests']}"
            f" passed={counts['passed']} skipped={counts['skipped']}")
    if not TRAIN.fullmatch(text) or len(text) > MAX_DESCRIPTION or onto == tree:
        raise Refused('the certificate does not fit the v2 form')
    return text


def train_certificates(repo, results, heads, base, allow=()):
    """[(head, status description)] in the train's order, or Refused.

    One result decides for all: the newest for the train's LAST tree, held to
    every rule of a single certificate against the starting development commit.
    """
    steps, _ = train_plan(repo, base, heads)
    counts = newest_result(results, repo, base, steps[-1][2], steps, allow)
    print(f"collected {counts['tests']} tests; development {base} collects {counts['before']}; "
          'no test file collects fewer but those named above')
    print(f"per-test time limit of the run: {counts['timeout']} s (GitHub: {MIN_TIMEOUT} s)")
    print(nightly_line(counts))
    print("the suite ran on the train's last tree only; the trees between were not tested")
    return [(head, describe_member(None if place else base, onto, tree, counts))
            for place, (head, onto, tree) in enumerate(steps)]


def certificate(repo, results, head, base):
    """The status description for (head, base), or Refused."""
    tree = merge_tree(repo, base, head)
    counts = newest_result(results, repo, base, tree)
    print(f"collected {counts['tests']} tests; development {base} collects {counts['before']}; "
          'no unchanged test file collects fewer')
    print(f"per-test time limit of the run: {counts['timeout']} s (GitHub: {MIN_TIMEOUT} s)")
    print(nightly_line(counts))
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


def resolve_target(target, name, landed=False):
    """A pull request number or a commit id -> the head commit to certify.

    `landed` (for --revoke only): the pull request need not be open, so a train
    can be withdrawn whole after its first members have merged.
    """
    if SHA.fullmatch(target):
        return target
    if not re.fullmatch(r'[1-9][0-9]*', target):
        raise Refused('give a pull request number or a full commit id')
    pr = gh_json(f'repos/{name}/pulls/{target}')
    if not landed and pr.get('state') != 'open':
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
    print('The route is `certified` only if the merge GitHub built sits on that development commit '
          '(certificate_base) or on a development commit with that tree (certificate_onto, a later member '
          'of a train), has that tree, and changes none of the files the local run takes on trust.')
    return 0


def prepare(repo, head, base, tag, submit, dry_run):
    """Build the merge commit, publish it where the job clones from, and name the job."""
    commit, tree = merge_commit(repo, base, head)
    print(f'head  {head}\nbase  {base}\nmerge {commit}\ntree  {tree}')
    return publish(repo, commit, tag, submit, dry_run)


def prepare_train(repo, heads, base, tag, submit, dry_run):
    """Build the chain of merges, publish the commit of its last tree, and name the one job."""
    steps, commit = train_plan(repo, base, heads)
    print(f'base  {base}')
    for place, (head, onto, tree) in enumerate(steps, 1):
        print(f'member {place}: head {head}\n          onto tree {onto}\n          tree      {tree}')
    print(f"train {commit}\ntree  {steps[-1][2]}\nthe job runs on the last tree only; the trees between are not tested")
    return publish(repo, commit, tag or f'train{len(heads)}-{commit[:9]}-{base[:9]}', submit, dry_run)


def publish(repo, commit, tag, submit, dry_run):
    if not re.fullmatch(r'[A-Za-z0-9._-]+', tag):
        raise Refused('--tag may hold letters, digits, dot, underscore and hyphen')
    source, extra = os.environ.get('LSMS_CI_SOURCE'), shlex.split(os.environ.get('LSMS_CI_SBATCH', ''))
    job = ['sbatch', *extra, '-J', f'full-{tag}', JOB, tag, commit]
    if not source:
        print('LSMS_CI_SOURCE is not set: publish the merge commit where the job clones from, then run\n  '
              + ' '.join(map(shlex.quote, job)))
        return 0
    # Only ever into a repository on this machine: the merge commit is never sent to a remote.
    if re.match(r'[A-Za-z][A-Za-z0-9+.-]*:|[^/]*@', source) or not Path(source).is_dir():
        print('LSMS_CI_SOURCE is not a local directory, so nothing is published. Make the merge commit '
              'reachable from it, then run\n  ' + ' '.join(map(shlex.quote, job)))
        return 0
    push = ['git', '-C', str(repo), 'push', '--quiet', source, f'{commit}:refs/ci/{tag}']
    if dry_run:
        print('dry run, nothing published or submitted. Would run:\n  ' + ' '.join(map(shlex.quote, push))
              + '\n  ' + ' '.join(map(shlex.quote, job)))
        return 0
    run(*push)
    print(f'published as refs/ci/{tag} in the job source')
    if submit:
        print(run(*job, cwd=str(ROOT)))
    else:
        print('run:\n  ' + ' '.join(map(shlex.quote, job)))
    return 0


def train(args, name, heads, base):
    """--train: prepare the one run, or post one status on every head."""
    if args.prepare or args.submit:
        return prepare_train(args.git_dir, heads, base, args.tag, args.submit, args.dry_run)
    if not args.results or not Path(args.results).is_dir():
        raise Refused('give the results directory with --results or $LSMS_CI_RESULTS')
    members = train_certificates(args.git_dir, args.results, heads, base, tuple(args.allow_fewer))
    for place, (head, description) in enumerate(members, 1):
        print(f'member {place}: head {head}\n          {description}')
    # Last member first: if posting stops half way, the members left without a
    # status are validated in full before any certified member can be reached.
    posted = []
    for head, description in reversed(members):
        try:
            post(name, head, 'success', description, args.dry_run)
        except Refused as error:
            raise Refused(f'{error}\nposted on {len(posted)} of {len(members)} heads (the last members); '
                          'run the same command again, or withdraw them with --train ... --revoke') from None
        posted.append(head)
    # A member's status is a standing offer: it is accepted whenever development has the tree
    # before it, whether or not the rest of the train ever lands.
    print('if the train will not land whole as certified (a head moves, a member is closed or conflicts, '
          'something else merges), withdraw every member at once:\n  scripts/certify_local.py --train '
          + ' '.join(heads) + ' --revoke')
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n', 1)[0])
    parser.add_argument('target', nargs='+', help='pull request number, or the full head commit id; '
                                                  'with --train, two or more, in the order they will merge')
    parser.add_argument('--train', action='store_true',
                        help='certify the targets together, in this order, by ONE run on the tree they give '
                             'together; the trees development has between the landings are not tested')
    parser.add_argument('--results', default=os.environ.get('LSMS_CI_RESULTS'),
                        help='directory of full-*.result and their receipts (default: $LSMS_CI_RESULTS)')
    parser.add_argument('--repo', help='OWNER/NAME on GitHub (default: from the git remotes)')
    parser.add_argument('--base', help='development commit to test and certify with '
                                       '(default: the tip of development on GitHub now)')
    parser.add_argument('--git-dir', default='.', help='a clone holding the commits (default: .)')
    parser.add_argument('--tag', help='name of the job and its result (default: from the target and commits)')
    parser.add_argument('--dry-run', action='store_true', help='check everything, publish and post nothing')
    parser.add_argument('--allow-fewer', action='append', default=[], metavar='FILE',
                        help='with --train: a test file that may collect fewer tests than on development. It must '
                             'be changed by a member; check that the member changing it is the one losing the tests')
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
        if len(args.target) > 1 and not args.train:
            raise Refused('several targets are certified together only with --train, in the order they will merge')
        if args.allow_fewer and not args.train:
            raise Refused('--allow-fewer is for a train; one pull request may lose tests only in a file it changes')
        if len(set(args.target)) != len(args.target):
            raise Refused('the train names the same pull request twice')
        heads = [resolve_target(target, name, landed=args.revoke) for target in args.target]
        if args.check:
            return max(check(name, head) for head in heads)
        if args.revoke:
            for head in heads:
                post(name, head, 'error', 'v1 revoked', args.dry_run)
            return 0
        base = args.base or development_tip(name)
        if args.train:
            return train(args, name, heads, base)
        target, head = args.target[0], heads[0]
        if args.prepare or args.submit:
            tag = args.tag or f"{'pr' + target if target.isdigit() else 'c'}-{head[:9]}-{base[:9]}"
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
