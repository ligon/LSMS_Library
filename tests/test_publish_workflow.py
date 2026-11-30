"""The publish job's historical exception stays scoped, without a release build."""
import os
from pathlib import Path
import re
import subprocess

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
PUBLISH = yaml.load((ROOT / ".github/workflows/publish.yml").read_text(), Loader=yaml.BaseLoader)
BUILD = PUBLISH["jobs"]["build"]["steps"]
DOCS = next(s for s in BUILD if s.get("name") == "Verify documentation from the release tag")
TAG_EXPRESSION = "${{ github.event.release.tag_name || inputs.tag }}"
RECENT = ("v0.18.0", "556837f4fceca6f60b394121dac1c401527ccc1b")
PREVIOUS = ("v0.17.0", "cf09ea6b4148719bcc5edf30fc6e31eed7f26d68")
FUTURE = ("v0.19.0", "a" * 40)
MANUAL_FALLBACK = ("v0.7.4", "d981c91873f9433f4c74c47e950af7071ceb8b6e")
FIRST = ("0.4.0", "57b76d131b49d8afef0f9fdb32be65ceff558af6")
RUN_DOCS = ["poetry install --no-root --with docs", "make docs-check"]


def _run_docs(tmp_path, tag, head, *, poetry_exit=0, make_exit=0, git_exit=0):
    def stub(name, body):
        p = tmp_path / name
        p.write_text("#!/bin/sh\n" + body)
        p.chmod(0o700)

    stub(
        "git",
        'test "$*" = "rev-parse --verify HEAD" || exit 99\n'
        'test "$TEST_GIT_EXIT" = 0 || exit "$TEST_GIT_EXIT"\n'
        'printf "%s\\n" "$TEST_HEAD"\n',
    )
    for tool in ("poetry", "make"):
        stub(
            tool,
            f'printf "{tool} %s\\n" "$*" >> "$TEST_CALLS"\n'
            f'exit "$TEST_{tool.upper()}_EXIT"\n',
        )
    log = tmp_path / "calls"
    log.write_text("")
    result = subprocess.run(
        ["/bin/bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", DOCS["run"]],
        cwd=tmp_path,
        env={
            "PATH": os.fspath(tmp_path),
            "RELEASE_TAG": tag,
            "TEST_HEAD": head,
            "TEST_CALLS": os.fspath(log),
            "TEST_POETRY_EXIT": str(poetry_exit),
            "TEST_MAKE_EXIT": str(make_exit),
            "TEST_GIT_EXIT": str(git_exit),
        },
        capture_output=True, text=True, check=False,
    )
    return result, log.read_text().splitlines()


@pytest.mark.parametrize("tag,head", [RECENT, PREVIOUS, MANUAL_FALLBACK, FIRST])
def test_exact_legacy_tag_recovers_without_a_docs_target(tmp_path, tag, head):
    result, calls = _run_docs(tmp_path, tag, head, make_exit=2)
    assert result.returncode == 0, result.stderr
    assert "pre-policy tag" in result.stdout and tag in result.stdout
    assert not calls


def test_snapshot_contains_only_existing_versioned_legacy_tags(tmp_path):
    rows = re.findall(r"(?m)^\s*((?:v)?\d+\.\d+\.\d+):([a-f0-9]{40})(?:\|\\|\))$", DOCS["run"])
    expected = {"0.4.0", "v0.5.0", "v0.6.0", "v0.6.1",
                "v0.7.0", "v0.7.1", "v0.7.2", "v0.7.3", "v0.7.4",
                "v0.8.0", "v0.9.0", "v0.9.1", "v0.10.0", "v0.10.1", "v0.10.2",
                "v0.11.0", "v0.11.1", *(f"v0.{minor}.0" for minor in range(12, 19))}
    assert len(rows) == len(expected) and {tag for tag, _ in rows} == expected
    for tag, head in rows:
        result, calls = _run_docs(tmp_path, tag, head, make_exit=2)
        assert result.returncode == 0 and not calls


@pytest.mark.parametrize("tag,head", [
    FUTURE,
    (FUTURE[0], RECENT[1]),
    (RECENT[0], FUTURE[1]),
    (RECENT[0], PREVIOUS[1]),
    (PREVIOUS[0], MANUAL_FALLBACK[1]),
    ("pin/use_parquet", RECENT[1]),
    (RECENT[0] + "'; printf injected > injected; #", RECENT[1]),
])
def test_missing_docs_target_fails_for_every_nonmatching_pair(tmp_path, tag, head):
    result, calls = _run_docs(tmp_path, tag, head, make_exit=2)
    assert result.returncode == 2
    assert calls == RUN_DOCS
    assert not (tmp_path / "injected").exists()


def test_future_tag_runs_both_checks_and_propagates_docs_install_failure(tmp_path):
    result, calls = _run_docs(tmp_path, *FUTURE)
    assert result.returncode == 0 and calls == RUN_DOCS
    result, calls = _run_docs(tmp_path, *FUTURE, poetry_exit=4)
    assert result.returncode == 4 and calls == RUN_DOCS[:1]


def test_invalid_checkout_cannot_get_to_packaging(tmp_path):
    result, calls = _run_docs(tmp_path, *RECENT, git_exit=128)
    assert result.returncode == 128
    assert not calls


def test_tag_resolution_build_order_and_oidc_boundary():
    first = BUILD[0]
    assert first["uses"] == "actions/checkout@v4"
    assert first["with"] == {"ref": "refs/tags/" + TAG_EXPRESSION, "fetch-depth": "0"}
    assert DOCS["env"] == {"RELEASE_TAG": TAG_EXPRESSION}
    steps = [s.get("name", s.get("uses")) for s in BUILD]
    path = [
        "Resolve & sanity-check version",
        DOCS["name"],
        "Build sdist + wheel",
        "actions/upload-artifact@v4",
    ]
    assert [step for step in steps if step in path] == path
    version = BUILD[steps.index(path[0])]
    assert 'if [ "$VERSION" = "0.0.0" ]; then' in version["run"]
    assert all("if" not in s and "continue-on-error" not in s
               for s in (BUILD[steps.index(step)] for step in path))
    assert PUBLISH["on"]["release"]["types"] == ["published"]
    manual = PUBLISH["on"]["workflow_dispatch"]["inputs"]["tag"]
    assert manual["required"] == "true" and manual["type"] == "string"
    assert PUBLISH["permissions"] == {"contents": "read"}
    assert "permissions" not in PUBLISH["jobs"]["build"]
    publish = PUBLISH["jobs"]["publish"]
    assert publish["needs"] == "build" and publish["permissions"] == {"id-token": "write"}
    assert publish["steps"][-1]["uses"] == "pypa/gh-action-pypi-publish@release/v1"
