"""Bind a local certificate to the exact merge in this checkout (GH #2846).

Run by the PR data workflow from the DEVELOPMENT commit the merge sits on,
never from the pull request, and only after the classifier job verified a
`local-certified` commit status on the head commit (who posted it, its state,
its form).  This script has no network and no token.  It answers one question:
does that certificate cover exactly the merge checked out here?

It does when both hold:

* the development commit the certificate names is this merge's first parent;
* the tree the certificate names, the tree the local suites ran on, is this
  merge's tree.

The head needs no separate comparison: the status was read from the head
commit, and the checkout guard below requires that commit as the merge's
second parent.

On success it prints one line, ``certified MERGE BASE HEAD TREE``, and exits 0.
Anything else exits 1, and the workflow then validates in full.
"""
import importlib.util
from pathlib import Path
import re
import subprocess
import sys

SHA = re.compile(r"[0-9a-f]{40}")


class Mismatch(Exception):
    pass


def git(repo, *args):
    return subprocess.run(
        ["/usr/bin/git", "--no-optional-locks", "--no-replace-objects", "-c", "core.fsmonitor=false",
         "-C", str(repo), *args],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        check=True, timeout=10, text=True,
        env={"PATH": "/usr/bin:/bin", "LANG": "C", "GIT_CONFIG_NOSYSTEM": "1",
             "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_OPTIONAL_LOCKS": "0"},
    ).stdout


def read_guard():
    path = Path(__file__).resolve().with_name("pr_data_checkout.py")
    spec = importlib.util.spec_from_file_location("_trusted_checkout_verifier", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.verify_checkout


def covers(merge, base, head, tree, certified_base, certified_tree):
    """True when the certificate names this merge's base and tree; else Mismatch."""
    values = (merge, base, head, tree, certified_base, certified_tree)
    if any(not isinstance(value, str) or not SHA.fullmatch(value) for value in values):
        raise Mismatch("expected exact commit and tree identities")
    if certified_base != base:
        raise Mismatch("certified against another development commit")
    if certified_tree != tree:
        raise Mismatch("the certified tree is not this merge's tree")
    return True


def main(argv):
    if len(argv) != 7:
        raise Mismatch("usage: REPO MERGE BASE HEAD CERTIFIED_BASE CERTIFIED_TREE")
    repo, merge, base, head, certified_base, certified_tree = argv[1:]
    actual = git(repo, "rev-parse", "HEAD").strip()
    parents = git(repo, "show", "-s", "--format=%P", "HEAD").split()
    read_guard()(actual, parents, merge, base, head)
    if git(repo, "status", "--porcelain", "--untracked-files=all").strip():
        raise Mismatch("the checkout differs from the merge")
    tree = git(repo, "rev-parse", "HEAD^{tree}").strip()
    covers(merge, base, head, tree, certified_base, certified_tree)
    return f"certified {merge} {base} {head} {tree}"


if __name__ == "__main__":
    try:
        print(main(sys.argv))
    except (Mismatch, ValueError, OSError, subprocess.SubprocessError) as error:
        print("no certified route: " + (str(error) or type(error).__name__), file=sys.stderr)
        raise SystemExit(1)
