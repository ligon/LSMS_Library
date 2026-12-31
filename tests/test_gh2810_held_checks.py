"""Invented inputs for checking pytest failure handling. No survey access."""
import inspect
import os
from pathlib import Path
import subprocess
import sys

import pytest

from tests._held_checks import private_held_check


def test_signature_success_and_deliberate_skip():
    def check(case, *, enabled=True):
        if not enabled:
            pytest.skip("deliberate test skip")
        return case

    guarded = private_held_check(check)
    assert inspect.signature(guarded) == inspect.signature(check)
    item = object()
    assert guarded(item) is item
    with pytest.raises(pytest.skip.Exception, match="deliberate test skip"):
        guarded(item, enabled=False)


def test_a_new_failure_has_no_exception_chain():
    @private_held_check
    def compare():
        try:
            raise KeyError("invented-input")
        except KeyError as error:
            raise ValueError("invented-cause") from error

    with pytest.raises(pytest.fail.Exception) as failure:
        compare()
    assert str(failure.value) == "compare failed during a held comparison"
    assert failure.value.__context__ is None and failure.value.__cause__ is None
    assert failure.value.pytrace is False


def test_pytest_reports_every_failure_without_reader_values(tmp_path):
    """Use real rewriting, fixture injection, parametrization and long tracebacks."""
    probe = tmp_path / "test_invented.py"
    probe.write_text("""
import pytest
from tests._held_checks import private_held_check

@pytest.fixture
@private_held_check
def source():
    try:
        raise KeyError("mock-private-key")
    except KeyError as exc:
        raise ValueError("mock-private-message") from exc

def test_read(source):
    pass

@pytest.mark.parametrize("kind", ["assertion", "explicit"])
@private_held_check
def test_compare(kind):
    values = ["mock-private-value"]
    if kind == "explicit":
        pytest.fail(values[0])
    assert values == []
""", encoding="utf-8")
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, "PYTHONPATH": str(root), "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
    for key in ("PYTEST_ADDOPTS", "PYTEST_PLUGINS"):
        env.pop(key, None)
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--noconftest", "--color=no",
         "--tb=long", "--showlocals", probe.name],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60,
    )
    report = completed.stdout + completed.stderr
    assert completed.returncode == 1
    assert "2 failed, 1 error" in report
    assert "source failed during a held comparison" in report
    assert "test_compare failed during a held comparison" in report
    assert "mock-private-" not in report
