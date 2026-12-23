"""Exercise the actual workflow's trusted loader against invented Git merges."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/pr-data-validation.yml"
POLICY = ".github/scripts/pr_docs_lane.py"
CHECKOUT = ".github/scripts/pr_data_checkout.py"
DOC = "docs/guide/feature.md"
NOTE = "lsms_library/countries/Tanzania/_/CONTENTS.org"
MARKER = "untrusted-import"
PYTHON_MARKER = (
    "import os\nfrom pathlib import Path\n"
    f"Path(os.environ['RUNNER_TEMP'], '{MARKER}').write_text('candidate')\n"
)
STEPS = yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)["jobs"]["shard"]["steps"]
ROUTE = next(s["run"] for s in STEPS if s.get("id") == "route")
VERDICT = next(s["run"] for s in STEPS if s.get("id") == "verdict")
pytestmark = pytest.mark.skipif(
    not Path("/usr/bin/git").exists() or any(shutil.which(x) is None for x in ("bash", "jq", "python3")),
    reason="requires the Linux shell tools used in protected PR CI")


def git(repo, *args):
    env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null",
               GIT_AUTHOR_NAME="CI test", GIT_AUTHOR_EMAIL="ci@example.com",
               GIT_COMMITTER_NAME="CI test", GIT_COMMITTER_EMAIL="ci@example.com")
    return subprocess.run(["/usr/bin/git", "-C", str(repo), *args], env=env,
                          text=True, capture_output=True, check=True, timeout=10).stdout.strip()


def write(root, path, content):
    target = root / path
    target.parent.mkdir(exist_ok=True, parents=True)
    target.write_text(content)
    return target


def simulate(tmp_path, variant):
    repo = tmp_path / "src"
    repo.mkdir()
    runner = tmp_path / "runner"
    runner.mkdir()
    git(repo, "init", "-q")
    write(repo, CHECKOUT, (ROOT / CHECKOUT).read_text())
    write(repo, DOC, "# Reference\n\nExisting text.\n")
    write(repo, NOTE, "* Note\n\nPublished note only.\n")
    write(repo, "lsms_library/country.py", "real_runtime = False\n")
    if variant == "invalid-policy":
        write(repo, "marker_policy.py", PYTHON_MARKER)
        (repo / POLICY).symlink_to("../../marker_policy.py")
    elif variant == "mismatched-receipt":
        write(repo, POLICY, "print('{\"mode\":\"docs\",\"tested_source\":{}}')\n")
    elif variant != "bootstrap":
        write(repo, POLICY, (ROOT / POLICY).read_text())
    git(repo, "add", "--all")
    git(repo, "commit", "-qm", "base")
    base = git(repo, "rev-parse", "HEAD")

    write(repo, DOC, "# Reference\n\nNew prose.\n")
    if variant in {"bootstrap", "head-replaced"}:
        write(repo, CHECKOUT, PYTHON_MARKER)
        write(repo, POLICY, PYTHON_MARKER)
        write(repo, "sitecustomize.py", PYTHON_MARKER)
    if variant == "mixed":
        write(repo, "lsms_library/country.py", "real_runtime = True\n")
    if variant == "snippet":
        write(repo, DOC, "# Reference\n\n--8<--\nsection.txt\n--8<--\n")
    if variant == "babel":
        write(repo, NOTE, "* Note\n:PROPERTIES:\n:header-args: :results value\n:END:\n")
    if variant == "anchor":
        write(repo, NOTE, "* Note\n:PROPERTIES:\n:CUSTOM_ID: stable-link\n:END:\n")
    git(repo, "add", "--all")
    git(repo, "commit", "-qm", "head")
    head = git(repo, "rev-parse", "HEAD")
    tree = git(repo, "rev-parse", "HEAD^{tree}")
    merge = git(repo, "commit-tree", tree, "-p", base, "-p", head, "-m", "merge")
    git(repo, "checkout", "--quiet", "--detach", merge)
    if variant == "dirty":
        write(repo, DOC, "worktree differs from exact tested commit\n")
    env = dict(os.environ, RUNNER_TEMP=str(runner), PYTHONPATH=str(repo),
               GITHUB_OUTPUT=str(runner / "output"), EXPECTED_MERGE=merge,
               EVENT_BASE=base, EXPECTED_HEAD="e" * 40 if variant == "wrong-head" else head)
    return repo, runner, env, merge, base, head


@pytest.mark.parametrize(("variant", "expected"), [
    ("bootstrap", "full"),
    ("head-replaced", "full"),
    ("docs", "docs"),
    ("anchor", "docs"),
    ("mixed", "full"),
    ("snippet", "full"),
    ("babel", "full"),
    ("mismatched-receipt", None),
    ("invalid-policy", None),
    ("dirty", None),
    ("wrong-head", None),
])
def test_actual_workflow_verifies_and_reads_only_the_event_base(tmp_path, variant, expected):
    repo, runner, env, merge, base, head = simulate(tmp_path, variant)
    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", ROUTE],
                            cwd=repo, env=env, capture_output=True, text=True, timeout=30)
    receipt_file = runner / "output"
    assert not (runner / MARKER).exists()
    if expected is None:
        assert result.returncode != 0 and not receipt_file.exists()
        return
    assert result.returncode == 0, (result.stdout, result.stderr)
    receipts = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert receipts == [{"tested_source": {"merge": merge, "base": base, "head": head}}]
    assert receipt_file.read_text() == f"mode={expected}\n"


def test_final_verdict_does_not_import_candidate_python(tmp_path):
    repo, runner, env, *_ = simulate(tmp_path, "bootstrap")
    env.update(ELIGIBILITY="success", EXACT_ROUTE="success", ROUTE="full", SHARD="3",
               DOC_DEPENDENCIES="skipped", DOC_RECIPE="skipped")
    env.update({name: "success" for name in (
        "DATA_DEPENDENCIES", "DATA_CREDENTIALS", "DATA_READER",
        "DATA_PREBUILD", "DATA_FINALIZE", "DATA_RECIPE")})
    for status, expected in (("success", 0), ("skipped", 1)):
        env["DATA_RECIPE"] = status
        result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", VERDICT],
                                cwd=repo, env=env, capture_output=True, text=True, timeout=20)
        assert result.returncode == expected
        # Written once, by the success; a leg that failed names no route.
        assert (runner / "output").read_text() == "route_3=full\n"
        assert not (runner / MARKER).exists()


def commit_all(repo, message, date):
    env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null",
               GIT_AUTHOR_NAME="CI test", GIT_AUTHOR_EMAIL="ci@example.com",
               GIT_COMMITTER_NAME="CI test", GIT_COMMITTER_EMAIL="ci@example.com",
               GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date)
    subprocess.run(["/usr/bin/git", "-C", str(repo), "add", "--all"], env=env, check=True, timeout=10)
    subprocess.run(["/usr/bin/git", "-C", str(repo), "commit", "-q", "--allow-empty", "-m", message], env=env,
                   check=True, timeout=10)
    return git(repo, "rev-parse", "HEAD")


def shallow_stale_base(tmp_path, variant):
    """Replay the 2026-12-21 failure: an event base older than the merge's parent.

    GitHub's test merge (github.sha) sits on the development tip, while the
    event still names the base the pull request was opened against.  The
    runner holds a depth-2 fetch of the merge, so the event base is absent.
    The event base carries no lane script and the merge parent does, so a
    `docs` verdict also shows the policy was read from the merge parent.
    """
    origin = tmp_path / "origin"
    origin.mkdir()
    git(origin, "init", "-q", "-b", "development")
    git(origin, "config", "uploadpack.allowAnySHA1InWant", "true")
    write(origin, CHECKOUT, (ROOT / CHECKOUT).read_text())
    write(origin, DOC, "# Reference\n\nExisting text.\n")
    write(origin, "lsms_library/country.py", "real_runtime = False\n")
    commit_all(origin, "old development", "2026-11-01T00:00:00Z")
    event_base = commit_all(origin, "event base", "2026-12-20T14:05:41Z")
    git(origin, "checkout", "-q", "-b", "topic")
    write(origin, DOC, "# Reference\n\nNew prose.\n")
    head = commit_all(origin, "head", "2026-12-20T20:00:00Z")
    git(origin, "checkout", "-q", "development")
    write(origin, POLICY, (ROOT / POLICY).read_text())
    commit_all(origin, "development adds the lane", "2026-12-20T23:38:57Z")
    write(origin, "unrelated.txt", "development moved again\n")
    parent = commit_all(origin, "development tip", "2026-12-21T14:08:25Z")
    if variant == "not-development":
        # GitHub would never build this; the step must still refuse it.
        git(origin, "checkout", "-q", "-b", "elsewhere", event_base)
        write(origin, POLICY, (ROOT / POLICY).read_text())
        parent = commit_all(origin, "not on development", "2026-12-21T14:08:25Z")
        git(origin, "checkout", "-q", "development")
    git(origin, "merge", "-q", "--no-ff", "--no-commit", "topic")
    tree = git(origin, "write-tree")
    git(origin, "merge", "--abort")
    merge = git(origin, "commit-tree", tree, "-p", parent, "-p", head, "-m", "merge")
    if variant == "moved-after-merge":
        write(origin, "later.txt", "development moved after the event\n")
        commit_all(origin, "later development", "2026-12-21T15:00:00Z")
    elif variant == "no-development":
        git(origin, "branch", "-q", "-m", "development", "renamed")

    repo = tmp_path / "work"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "remote", "add", "origin", origin.as_uri())
    git(repo, "-c", "protocol.version=2", "fetch", "-q", "--no-tags", "--depth=2", "origin", merge)
    git(repo, "checkout", "-q", "--detach", merge)
    with pytest.raises(subprocess.CalledProcessError):
        git(repo, "cat-file", "-e", event_base)
    runner = tmp_path / "runner"
    runner.mkdir()
    env = dict(os.environ, RUNNER_TEMP=str(runner), GITHUB_OUTPUT=str(runner / "output"),
               EXPECTED_MERGE=merge, EVENT_BASE=event_base, EXPECTED_HEAD=head)
    return repo, runner, env, merge, parent, head


@pytest.mark.parametrize(("variant", "expected"), [
    ("stale-base", "docs"),
    ("moved-after-merge", "docs"),
    ("not-development", None),
    ("no-development", None),
])
def test_stale_event_base_uses_a_verified_development_parent(tmp_path, variant, expected):
    repo, runner, env, merge, parent, head = shallow_stale_base(tmp_path, variant)
    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", ROUTE],
                            cwd=repo, env=env, capture_output=True, text=True, timeout=60)
    receipt_file = runner / "output"
    if expected is None:
        assert result.returncode != 0 and not receipt_file.exists()
        assert '"tested_source"' not in result.stdout
        return
    assert result.returncode == 0, (result.stdout, result.stderr)
    receipts = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert receipts == [{"tested_source": {"merge": merge, "base": parent, "head": head}}]
    assert f"Event base {env['EVENT_BASE']} is stale" in result.stdout
    assert receipt_file.read_text() == f"mode={expected}\n"
    assert git(repo, "status", "--porcelain", "--untracked-files=all") == ""
