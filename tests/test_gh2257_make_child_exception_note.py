"""Wave-script build failures attach the child's original exception as a note (issue 2257)."""
from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import warnings

import pytest
import yaml

import lsms_library as ll
from lsms_library import country as C
from lsms_library.feature import Feature
from lsms_library.paths import countries_root, data_root


NAME = "Uganda"
WAVE = "2010-11"


@pytest.fixture
def failing_wave_country(tmp_path, monkeypatch):
    conf = tmp_path / "countries"
    data = tmp_path / "data"
    own = conf / NAME
    (own / "_").mkdir(parents=True)
    (own / WAVE / "_").mkdir(parents=True)

    (own / "_/data_scheme.yml").write_text(yaml.safe_dump({
        "Country": NAME,
        "Waves": [WAVE],
        "Data Scheme": {
            "shocks": {
                "index": "(t, i)",
                "Experienced": "bool",
                "materialize": "make",
            }
        },
    }))
    (own / "_/Makefile").write_text(
        "../%/shocks.parquet: ../%/shocks.py\n"
        "\tcd $(@D) && $(PYTHON) ./shocks.py\n"
    )
    (own / WAVE / "_/data_info.yml").write_text(f"Wave: '{WAVE}'\n")
    (own / WAVE / "_/shocks.py").write_text(
        "raise KeyError('missing_survey_col_2257')\n"
    )

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(conf))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    countries_root.cache_clear()
    data_root.cache_clear()
    yield own
    countries_root.cache_clear()
    data_root.cache_clear()


@pytest.mark.parametrize("use_make", [True, False])
def test_wave_script_failure_attaches_child_exception_note_and_reemits_stderr(
        failing_wave_country, monkeypatch, capfd, use_make):
    if use_make and shutil.which("make") is None:
        pytest.skip("GNU make is not installed")
    if not use_make:
        monkeypatch.setattr(C.shutil, "which", lambda cmd, **kw: None if cmd == "make" else shutil.which(cmd, **kw))

    with pytest.raises(subprocess.CalledProcessError) as caught:
        ll.Country(NAME, preload_panel_ids=False).shocks(waves=[WAVE])

    notes = getattr(caught.value, "__notes__", ())
    assert any("KeyError: 'missing_survey_col_2257'" in n for n in notes), notes
    err = capfd.readouterr().err
    assert "KeyError: 'missing_survey_col_2257'" in err


def test_feature_warning_names_child_exception_from_note(failing_wave_country, capfd):
    feat = Feature("shocks")
    feat._countries = [NAME]
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        result = feat([NAME], waves=[WAVE])
    assert result.empty
    failed = [str(w.message) for w in seen if str(w.message).startswith("Failed to load shocks for Uganda:")]
    assert len(failed) == 1
    assert "CalledProcessError" in failed[0]
    assert "KeyError: 'missing_survey_col_2257'" in failed[0]
    assert "KeyError: 'missing_survey_col_2257'" in capfd.readouterr().err
