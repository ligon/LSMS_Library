"""Render actual held CS07 failures using only invented input."""
import os
from pathlib import Path
import subprocess
import sys


def test_cs07_failures_stay_private_in_pytest_and_junit(tmp_path):
    probe = tmp_path / "test_invented.py"
    probe.write_text("""
import logging
import sys
import warnings
import pandas as pd
import pytest
import lsms_library as ll
from tests import test_community_prices_variety as variety
from tests import test_gh1087_niger_second_entries as entries
from tests import test_gh2636_niger_tiya_grams as grams

def reader(*args, **kwargs):
    print("invented-cs07-out")
    print("invented-cs07-err", file=sys.stderr)
    logging.getLogger("mock.reader").critical("invented-cs07-log")
    warnings.simplefilter("always")
    warnings.warn("invented-cs07-warning")
    raise ValueError("invented-cs07-reader")

@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    monkeypatch.setattr(ll, "Country", reader)
    monkeypatch.setattr(grams, "Country", reader)
    monkeypatch.setattr(entries, "_raw", reader)

def test_build():
    variety._build("Niger")

def test_fixture():
    entries.served.__wrapped__()

def test_warning_is_still_fatal(monkeypatch):
    class Source:
        def community_prices(self):
            warnings.warn("invented-cs07-as-error", RuntimeWarning)
            return object()
    monkeypatch.setattr(ll, "Country", lambda country: Source())
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        entries.served.__wrapped__()

def test_empty_is_not_a_skip(monkeypatch):
    class Empty:
        def community_prices(self):
            return None
    monkeypatch.setattr(ll, "Country", lambda country: Empty())
    variety._build("Niger")

def test_slot_counts(monkeypatch):
    frame = pd.DataFrame({"t": ["2014-15"] * 27709 + ["other"] * (144490 - 27709),
                          "visit": [2] * 14033 + [1] * (144490 - 14033),
                          "j": "Cereal", "v": "invented-cs07-site",
                          "u": "Gramme", "u_native": pd.NA}).set_index("t")
    monkeypatch.setattr(variety, "_build", lambda country: frame)
    variety.TestBuilt().test_rows_and_cells_are_the_measured_ones("Niger")

def test_first_visit():
    frame = pd.DataFrame({"Derivation": [entries.GRAMS] * 40,
                          "t": "2014-15", "visit": 1}).set_index(["t", "visit"])
    frame.attrs["derivations"] = {"Niger": {entries.GRAMS: {"rows": 83}}}
    entries.TestServed().test_only_reviewed_kg_slots_change_unit_and_return_raw_answers(
        (None, frame), "2014-15", {1: 20})

def test_second_visit():
    entries.TestServed().test_2014_visit2_keeps_every_priced_slot_and_its_original_basis(
        (None, None))

def test_comparison():
    grams.test_niger_held_cs07_bases()
""", encoding="utf-8")
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, "PYTHONPATH": str(root), "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"}
    for key in ("PYTEST_ADDOPTS", "PYTEST_PLUGINS"):
        env.pop(key, None)
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "--noconftest",
         "-q", "--color=no", "--tb=long", "--showlocals", "--junitxml=results.xml",
         "-o", "junit_logging=all", probe.name],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=90,
    )
    report = completed.stdout + completed.stderr
    xml = (tmp_path / "results.xml").read_text(encoding="utf-8")
    assert completed.returncode == 1 and "8 failed" in report
    for name in ("_build", "served", "test_rows_and_cells_are_the_measured_ones",
                 "test_only_reviewed_kg_slots_change_unit_and_return_raw_answers",
                 "test_2014_visit2_keeps_every_priced_slot_and_its_original_basis",
                 "test_niger_held_cs07_bases"):
        assert f"{name} failed during a held comparison" in xml
    assert "invented-cs07-" not in report + xml
