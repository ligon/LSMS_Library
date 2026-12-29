"""The private Uganda reference pair is only available to the existing check."""

from pathlib import Path

import yaml


REPO = Path(__file__).resolve().parents[1]
REFERENCE = "LSMS_UGANDA_WINDOWS_V3"


def test_windows_private_reference_is_scoped_to_the_existing_check():
    workflow = yaml.load(
        (REPO / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"),
        Loader=yaml.BaseLoader,
    )
    windows = workflow["jobs"]["windows-script-build"]
    gate = " ".join(windows["if"].split())
    assert gate == (
        "github.event_name == 'push' || "
        "(github.event_name == 'workflow_dispatch' && inputs.run_windows_script_build)"
    )

    assert "LSMS_UGANDA_ASSETS_WINDOWS_V2" not in str(workflow)
    bindings = []
    assert REFERENCE not in workflow.get("env", {})
    for job_id, job in workflow["jobs"].items():
        assert REFERENCE not in job.get("env", {})
        for step in job.get("steps", []):
            if REFERENCE in step.get("env", {}):
                bindings.append((job_id, step))
    [(job_id, check)] = bindings
    assert job_id == "windows-script-build"
    assert check["name"] == "Cold-build and compare with Linux"
    assert check["env"][REFERENCE] == "${{ secrets.LSMS_UGANDA_WINDOWS_V3 }}"
    assert "EXPECT" not in check["env"]
    assert " ".join(check["run"].split()) == (
        r'python "%GITHUB_WORKSPACE%\scripts\private_ci_check.py" '
        "--stage windows-script-build --private-uganda-windows-pins"
    )
