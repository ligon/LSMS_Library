"""The advisory data job needs time for one uninterrupted pytest session."""
from pathlib import Path
import shlex

import yaml


WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml"


def test_advisory_job_allows_the_full_serial_suite():
    workflow = yaml.safe_load(WORKFLOW.read_text())
    job = workflow["jobs"]["data-tests"]
    steps = {step["name"]: step for step in job["steps"] if "name" in step}
    full = steps["Run full test suite"]

    # The two-hour job limit interrupted consecutive releases. The PR
    # parity test (#932) only caps this budget from above.
    assert job["timeout-minutes"] == 360
    assert steps["Build Uganda tables"]["timeout-minutes"] == 30
    assert steps["Finalize Uganda shocks cache for invariance"]["timeout-minutes"] == 15

    # The separate PR gate uses xdist. Keep this session sequential and
    # bound individual tests even under the longer overall deadline.
    for scope in (workflow, job, full):
        assert "PYTEST_ADDOPTS" not in scope.get("env", {})
    command = shlex.split(full["run"])
    args = command[command.index("pytest") + 1:]
    assert not any(arg.startswith(("-n", "--numprocesses")) for arg in args)
    assert "--timeout=600" in args
    assert "--timeout-method=thread" in args
