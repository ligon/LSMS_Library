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
STEPS = yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)["jobs"]["validation"]["steps"]
ROUTE = next(s["run"] for s in STEPS if s.get("id") == "route")
VERDICT = STEPS[-1]["run"]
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
               EXPECTED_BASE=base, EXPECTED_HEAD="e" * 40 if variant == "wrong-head" else head)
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
    env.update(ELIGIBILITY="success", EXACT_ROUTE="success", ROUTE="full",
               DOC_DEPENDENCIES="skipped", DOC_RECIPE="skipped")
    env.update({name: "success" for name in (
        "DATA_DEPENDENCIES", "DATA_CREDENTIALS", "DATA_READER",
        "DATA_PREBUILD", "DATA_FINALIZE", "DATA_RECIPE")})
    for status, expected in (("success", 0), ("skipped", 1)):
        env["DATA_RECIPE"] = status
        result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", VERDICT],
                                cwd=repo, env=env, capture_output=True, text=True, timeout=20)
        assert result.returncode == expected
        assert not (runner / MARKER).exists()
