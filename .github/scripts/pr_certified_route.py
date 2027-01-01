"""Bind a local certificate to the exact merge in this checkout (GH #2846).

Run by the PR data workflow from the DEVELOPMENT commit the merge sits on,
never from the pull request, and only after the classifier job verified a
`local-certified` commit status on the head commit (who posted it, its state,
its form).  This script has no network and no token.  It answers one question:
does that certificate cover exactly the merge checked out here?

It does when both hold:

* the development commit the certificate names is this merge's first parent;
* the tree the certificate names, the tree the local suite ran on, is this
  merge's tree;
* the merge changes none of the files the local run takes on trust
  (``UNCERTIFIABLE``).  The local job uses the site's installed environment,
  not a fresh install from ``poetry.lock``, and the certified route skips the
  one GitHub job that installs from the lock and reads survey files.  It also
  relies on the workflows, the shard plugin and its limits, the output wrapper,
  the conftests, the job script and the certifier being development's.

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
#: A merge that changes any of these validates in full.  Exact paths, and
#: everything under a directory named with a trailing slash.
UNCERTIFIABLE = (
    "poetry.lock", "pyproject.toml", "environment-windows.yml",
    ".github/",
    "conftest.py", "tests/conftest.py",
    "scripts/private_ci_check.py", "scripts/pr_data_shards.py", "scripts/certify_local.py",
    "bin/local_suite_full.sbatch", "bin/savio_venv.sh",
)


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


def uncertifiable(paths):
    """The changed paths that rule the certified route out, sorted."""
    return sorted(path for path in paths
                  if any(path == rule or (rule.endswith("/") and path.startswith(rule))
                         for rule in UNCERTIFIABLE))


def changed_paths(repo, base, merge):
    """Every path that differs between the development parent and the merge."""
    raw = git(repo, "diff", "--no-renames", "--name-only", "-z", base, merge, "--")
    return [path for path in raw.split("\0") if path]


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
    touched = uncertifiable(changed_paths(repo, base, merge))
    if touched:
        raise Mismatch("the merge changes what the local run takes on trust: " + " ".join(touched[:5]))
    return f"certified {merge} {base} {head} {tree}"


if __name__ == "__main__":
    try:
        print(main(sys.argv))
    except (Mismatch, ValueError, OSError, subprocess.SubprocessError) as error:
        print("no certified route: " + (str(error) or type(error).__name__), file=sys.stderr)
        raise SystemExit(1)
