"""missing_codes._PENDING stays scoped to its own script execution (issue 2429)."""
from __future__ import annotations

import os
from pathlib import Path
import runpy
import subprocess
import sys
import warnings

import pytest

import lsms_library as ll
from lsms_library import _build_registry as br, local_tools as lt, missing_codes as mc
from lsms_library.local_tools import read_parquet_missing_code_audit as read_stamp
from lsms_library.paths import countries_root, data_root


ASSETS_SCRIPT = """from lsms_library.local_tools import get_dataframe, to_parquet
df = get_dataframe('../Data/b.csv')
{body}
df = df.rename(columns={{'hh': 'i', 'amount': 'Value'}}).assign(t='2011-12', j='Bed').astype({{'i': str}})
to_parquet(df.set_index(['t', 'i', 'j']), 'assets.parquet')
{extra}
"""


@pytest.fixture
def synthetic_niger(tmp_path, monkeypatch):
    root = tmp_path / "countries"
    data = tmp_path / "data"
    c = root / "Niger"
    w = c / "2011-12"
    for d in (c / "_", w / "_", w / "Data"):
        d.mkdir(parents=True, exist_ok=True)
    (c / "_" / "data_scheme.yml").write_text(
        "Country: Niger\n"
        "Waves: ['2011-12']\n"
        "Data Scheme:\n"
        "  housing:\n"
        "    index: (t, i)\n"
        "    Roof: str\n"
        "  assets:\n"
        "    index: (t, i, j)\n"
        "    Value: float\n"
        "    materialize: make\n"
    )
    (c / "_" / "Makefile").write_text(
        "../%/assets.parquet: ../%/assets.py\n"
        "\tcd $(@D) && $(PYTHON) ./assets.py\n"
    )
    (c / "_" / "niger.py").write_text("Waves = {'2011-12': ()}\n")
    (c / "_" / "missing_codes_tier_a.yml").write_text(
        'schema: 1\n'
        'files:\n'
        '  "2011-12/Data/b.csv":\n'
        '    "amount": {role: decode, labels: 1, codes: {9999: missing}}\n'
    )
    (w / "_" / "data_info.yml").write_text(
        "Country: Niger\n"
        "Wave: '2011-12'\n"
        "housing:\n"
        "  file: a.csv\n"
        "  idxvars:\n"
        "    i: hh\n"
        "  myvars:\n"
        "    Roof: roof\n"
    )
    (w / "Data" / "a.csv").write_text("hh,roof\n1,Grass\n2,Iron\n")
    (w / "Data" / "b.csv").write_text("hh,amount\n1,5\n2,9999\n")

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(root))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    mc._clear_missing_code_reports()
    mc._load_country.cache_clear()
    countries_root.cache_clear()
    data_root.cache_clear()
    yield root, data, c, w
    mc._clear_missing_code_reports()
    mc._load_country.cache_clear()
    countries_root.cache_clear()
    data_root.cache_clear()


@pytest.mark.parametrize("mode", [
    "control",
    "two_tables",
    "runpy_writes",
    "runpy_fails",
    "country_script_calls_api",
])
def test_pending_reports_never_leak_into_another_table(synthetic_niger, monkeypatch, mode):
    root, data, c, w = synthetic_niger
    (w / "_" / "assets.py").write_text(
        ASSETS_SCRIPT.format(
            body="raise RuntimeError('before the write')" if mode == "runpy_fails" else "",
            extra="",
        )
    )
    if mode.startswith("runpy"):
        monkeypatch.chdir(w / "_")
        if mode == "runpy_fails":
            with pytest.raises(RuntimeError, match="before the write"):
                runpy.run_path(str(w / "_" / "assets.py"), run_name="__main__")
        else:
            runpy.run_path(str(w / "_" / "assets.py"), run_name="__main__")
            written = data / "Niger" / "2011-12" / "_" / "assets.parquet"
            assert [(r["file"], r["variable"], r["cells"]) for r in read_stamp(written) or []] == [
                ("2011-12/Data/b.csv", "amount", 1)
            ]
    elif mode == "two_tables":
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            assets = ll.Country("Niger", preload_panel_ids=False).assets()
        assert assets.attrs.get("missing_codes") == {
            "Niger": {
                "scope": "source files read",
                "cells": 1,
                "by_tier": {"A": 1},
                "by_meaning": {"missing": 1},
                "variables": 1,
            }
        }
        assert mc._PENDING == []
    elif mode == "country_script_calls_api":
        (c / "_" / "nested.py").write_text(
            "from lsms_library.local_tools import get_dataframe, to_parquet\n"
            "from lsms_library import Country\n"
            "df = get_dataframe('../2011-12/Data/b.csv')\n"
            "h = Country('Niger', preload_panel_ids=False).housing()\n"
            "assert h.attrs.get('missing_codes') is None, h.attrs.get('missing_codes')\n"
            "out = df.rename(columns={'hh': 'i', 'amount': 'Value'}).assign(t='2011-12', j='Bed').astype({'i': str})\n"
            "to_parquet(out.set_index(['t', 'i', 'j']), '../2011-12/_/assets.parquet')\n"
        )
        env = dict(os.environ)
        repo_root = str(Path(ll.__file__).resolve().parent.parent)
        env["PYTHONPATH"] = repo_root + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        completed = subprocess.run(
            [sys.executable, "nested.py"],
            cwd=c / "_",
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        # The outer script's own subsequent write still kept its pending report.
        assets_pq = data / "Niger" / "2011-12" / "_" / "assets.parquet"
        assert [(r["file"], r["variable"], r["cells"]) for r in read_stamp(assets_pq) or []] == [
            ("2011-12/Data/b.csv", "amount", 1)
        ]

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cold = ll.Country("Niger", preload_panel_ids=False).housing()
        warm = ll.Country("Niger", preload_panel_ids=False).housing()

    assert cold.attrs.get("missing_codes") is None
    assert warm.attrs.get("missing_codes") is None
    assert mc._PENDING == []
    housing_parquets = sorted(data.rglob("housing.parquet"))
    assert housing_parquets
    for pq_path in housing_parquets:
        assert (read_stamp(pq_path) or []) == [], pq_path


def test_multi_parquet_script_stamps_all_its_outputs_and_not_next_script(synthetic_niger, monkeypatch):
    _, data, _, w = synthetic_niger
    (w / "_" / "assets.py").write_text(
        ASSETS_SCRIPT.format(
            body="",
            extra="to_parquet(df.set_index(['t', 'i', 'j']), 'companion.parquet')\n",
        )
    )
    (w / "_" / "clean.py").write_text(
        "import pandas as pd\n"
        "from lsms_library.local_tools import get_dataframe, to_parquet\n"
        "df = get_dataframe('../Data/a.csv')\n"
        "df = df.rename(columns={'hh': 'i', 'roof': 'Roof'}).assign(t='2011-12').astype({'i': str})\n"
        "to_parquet(df.set_index(['t', 'i']), 'clean.parquet')\n"
    )
    monkeypatch.chdir(w / "_")
    runpy.run_path(str(w / "_" / "assets.py"), run_name="__main__")
    runpy.run_path(str(w / "_" / "clean.py"), run_name="__main__")

    for name in ("assets.parquet", "companion.parquet"):
        stamped = read_stamp(data / "Niger" / "2011-12" / "_" / name)
        assert [(r["file"], r["variable"], r["cells"]) for r in stamped or []] == [
            ("2011-12/Data/b.csv", "amount", 1)
        ]
    assert (read_stamp(data / "Niger" / "2011-12" / "_" / "clean.parquet") or []) == []


def test_pending_sync_helpers_remain_outside_get_dataframe_build_closure():
    names = {p.split("=", 1)[0] for p in br._closure_parts(lt.get_dataframe, set())}
    assert "lsms_library.missing_codes._sync_pending" not in names
    assert "lsms_library.missing_codes._PENDING_OWNER" not in names
