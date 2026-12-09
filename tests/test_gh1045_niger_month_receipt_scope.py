"""Niger's harvest-start report only certifies its own prepared Wave."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import country as engine
from lsms_library import datetime_parse as dt


NIGER = "Niger"
TABLE = "crop_production"
OWNER = "2014-15"
UNOWNED = "2018-19"
COLUMN = "AS02EQ06A"
FOLDERS = {w: w for w in ("2011-12", OWNER, UNOWNED, "2021-22")}


def report(data=None, **overrides):
    params = dict(country=NIGER, table=TABLE, calendar="gregorian", kind="month",
                  column=COLUMN, wave=OWNER, wave_folder=OWNER)
    return dt.parse_datetime(
        pd.Series([1.0] if data is None else data), **dict(params, **overrides)
    ).reports[0]


@pytest.fixture(autouse=True)
def private_report_ledger(monkeypatch):
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    monkeypatch.delenv(dt._DATE_SCRIPT_RECEIPTS, raising=False)
    monkeypatch.setattr(dt, "_DATETIME_LEDGER", {})


@pytest.mark.parametrize("fault", ["absent", "wrong-wave", "wrong-folder", "end-month",
                                   "duplicate", "bad-count"])
def test_selected_owner_demands_unique_complete_stamp(monkeypatch, fault):
    good = report()
    variants = {
        "absent": None,
        "wrong-wave": [{**good, "wave": UNOWNED}],
        "wrong-folder": [{**good, "wave_folder": UNOWNED}],
        "end-month": [{**good, "column": "AS02EQ06B"}],
        "duplicate": [good, good],
        "bad-count": [{**good, "n": 99}],
    }
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with dt._strict_date_consumer(NIGER, TABLE, [OWNER], FOLDERS):
        with pytest.raises(dt.DatetimeParseError, match="no unique usable month-parse report"):
            dt.replay_datetime_audit(variants[fault], NIGER, TABLE, waves=[OWNER])
        dt.replay_datetime_audit([good], NIGER, TABLE, waves=[OWNER])
    assert dt.datetime_reports(NIGER, TABLE)[-1]["from_cache"] is True


def test_unowned_selection_binds_only_the_real_sibling(monkeypatch):
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with dt._strict_date_consumer(NIGER, TABLE, [UNOWNED], FOLDERS):
        # The request doesn't serve AS02EQ06A, but its compiler or a prior
        # coverage union may build that very Wave to keep wider evidence.
        env = {dt._DATE_SCRIPT_RECEIPTS: "inherited"}
        dt._date_script_receipts(env, NIGER, TABLE, UNOWNED)
        assert env == {}
        dt._date_script_receipts(env, NIGER, TABLE, OWNER)
        assert env == {dt._DATE_SCRIPT_RECEIPTS: "Niger/crop_production/2014-15"}
        invalid = report([4.5])
        dt.replay_datetime_audit([invalid], NIGER, TABLE, waves=[OWNER])
        assert dt.datetime_reports(NIGER, TABLE)[-1]["from_cache"] is True
        with pytest.raises(dt.DatetimeParseError, match="AS02EQ06B"):
            report([4.5], column="AS02EQ06B")


def test_prepared_receipt_cannot_move_between_physical_wave_files(tmp_path, monkeypatch):
    good = report()
    ownership = {Path(NIGER, wave, "_", f"{TABLE}.parquet"): ([wave], False)
                 for wave in FOLDERS}
    paths = [tmp_path / path for path in ownership]
    from_owner = tmp_path / NIGER / OWNER / "_" / f"{TABLE}.parquet"
    decoy = tmp_path / NIGER / UNOWNED / "_" / f"{TABLE}.parquet"
    fixtures = {decoy: [good], from_owner: None}
    monkeypatch.setattr(engine, "read_parquet_datetime_audit", fixtures.get)
    with pytest.raises(dt.DatetimeParseError, match="no unique usable month-parse report"):
        engine._prepared_crop_month_reports(tmp_path, paths, ownership, NIGER)
    fixtures[from_owner] = [good]
    assert engine._prepared_crop_month_reports(tmp_path, paths, ownership, NIGER) == [good]


def test_foreign_request_does_not_admit_bare_missing_wave_stamp(monkeypatch):
    class Footer:
        _country_grain_stamp = staticmethod(lambda: None)
        _country_datetime_stamp = staticmethod(lambda: None)

    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with dt._strict_date_consumer("Tanzania", TABLE, ["2020-21"], {"2020-21": "2020-21"}):
        with pytest.raises(dt.DatetimeParseError, match="no unique usable month-parse report"):
            engine._replay_wave_stamp(Path("unused"), NIGER, TABLE, OWNER, footer=Footer())


@pytest.mark.skipif(sys.platform != "linux" or shutil.which("make") is None,
                    reason="reviewed inherited-descriptor Make handoff is Linux only")
@pytest.mark.parametrize("case", ["valid", "success", "no-writer", "bad-utf8",
                                  "oversize", "end-month", "non-refusing"])
def test_cold_parse_error_crosses_only_with_its_own_complete_report(
        tmp_path, monkeypatch, case):
    # The subprocess uses real Make and a generated writer. The ordinary
    # stock Wave regression separately exercises the actual crop producer.
    with nullcontext() if case == "non-refusing" else pytest.warns(dt.DatetimeParseWarning):
        bad = report() if case == "non-refusing" else report([4.5, None])
    if case == "end-month":
        bad = {**bad, "column": "AS02EQ06B"}
    payload = {
        "no-writer": b"", "bad-utf8": b"\xff", "oversize": b" " * 8193,
    }.get(case, json.dumps([bad]).encode("utf-8"))
    child = tmp_path / "child.py"
    child.write_text(
        "import os\n"
        f"fd = int(os.environ[{engine._NIGER_COLD_MONTH_ERROR!r}].split(':')[0])\n"
        + (f"os.write(fd, {payload!r})\n" if payload else "")
        + f"raise SystemExit({0 if case == 'success' else 7})\n", encoding="utf-8")
    (tmp_path / "Makefile").write_text(
        'all:\n\t"$(PYTHON)" child.py\n', encoding="utf-8")
    cmd = [shutil.which("make"), "-s", f"PYTHON={sys.executable}"]
    env = os.environ.copy()
    for key in ("MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"):
        env.pop(key, None)
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    dt._DATETIME_LEDGER.clear()

    if case == "valid":
        with pytest.raises(dt.DatetimeParseError, match="2014-15/AS02EQ06A") as raised:
            engine._run_wave_script_command(cmd, tmp_path, env, niger_cold_month=True)
        assert isinstance(raised.value.__cause__, subprocess.CalledProcessError)
        assert dt.datetime_reports(NIGER, TABLE) == [bad]
    elif case == "success":
        engine._run_wave_script_command(cmd, tmp_path, env, niger_cold_month=True)
        assert dt.datetime_reports(NIGER, TABLE) == []
    else:
        with pytest.raises(subprocess.CalledProcessError) as raised:
            engine._run_wave_script_command(cmd, tmp_path, env, niger_cold_month=True)
        assert raised.value.returncode == 2
        assert dt.datetime_reports(NIGER, TABLE) == []
