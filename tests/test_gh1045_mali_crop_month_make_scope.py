"""Own prepared Mali Make leaves, not a compiler or sibling's footer."""
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lsms_library import country as engine, datetime_parse as dt
from lsms_library.local_tools import _DATETIME_AUDIT_KEY, _MALI_PREPARED_CROP_MONTHS_KEY


WAVES = ("2014-15", "2017-18", "2018-19", "2021-22")
FIELDS = {WAVES[0]: ("s3aq07b", "s1cq11b"), WAVES[1]: ("s7fq12b", "s11cq14b")}
TABLE = "crop_production"
OWNERSHIP = {Path("Mali") / w / "_" / f"{TABLE}.parquet": ([w], False) for w in WAVES}


def _reports(wave, *, invalid=False):
    return [dt.parse_datetime(
        pd.Series([4.5 if invalid else 3]), calendar="gregorian", kind="month",
        country="Mali", table=TABLE, column=field, wave=wave, wave_folder=wave,
    ).reports[0] for field in FIELDS[wave]]


def _write(path, stamp, *, marker=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    metadata = {} if stamp is None else {_DATETIME_AUDIT_KEY: json.dumps(stamp).encode()}
    if marker is not None:
        metadata[_MALI_PREPARED_CROP_MONTHS_KEY] = marker
    pq.write_table(pa.table({"fixture": [1]}).replace_schema_metadata(metadata), path)


@pytest.mark.parametrize("fault", ["absent", "stripped", "foreign", "ambiguous", "cached", "moved"])
def test_only_the_selected_physical_owner_can_make_its_receipts(tmp_path, monkeypatch, fault):
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    monkeypatch.setattr(dt, "_DATETIME_LEDGER", {})
    paths = [tmp_path / relative for relative in OWNERSHIP]
    with pytest.warns(dt.DatetimeParseWarning):
        unselected_bad = _reports(WAVES[0], invalid=True)
    wanted = _reports(WAVES[1])
    variants = {
        "absent": None,
        "stripped": wanted[1:],
        "foreign": [dict(wanted[0], country="Niger"), wanted[1]],
        "ambiguous": wanted + wanted[:1],
        "cached": [dict(wanted[0], from_cache=True), wanted[1]],
        "moved": [],
    }
    _write(paths[0], unselected_bad)
    _write(paths[1], variants[fault])
    _write(paths[2], wanted)  # convincing same-shape metadata, wrong physical owner
    _write(paths[3], None)
    _write(tmp_path / "Mali/var/crop_production.parquet", wanted)
    collect = engine._mali_prepared_crop_month_reports
    with pytest.raises(dt.DatetimeParseError, match="no unique usable month-parse report"):
        collect(tmp_path, paths, OWNERSHIP, {WAVES[1]})

    reports = collect(tmp_path, paths, OWNERSHIP, {WAVES[2]})
    assert reports == unselected_bad  # no owner proof borrowed or manufactured
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with dt._strict_date_consumer("Mali", TABLE, [WAVES[2]], {w: w for w in WAVES}):
        dt.replay_datetime_audit(reports, "Mali", TABLE, waves=[WAVES[2]])
    with dt._strict_date_consumer("Mali", TABLE, [WAVES[0]], {w: w for w in WAVES}):
        with pytest.raises(dt.DatetimeParseError, match="s3aq07b"):
            dt.replay_datetime_audit(reports, "Mali", TABLE, waves=[WAVES[0]])


def test_original_prepared_owners_are_complete_and_unambiguous(tmp_path, monkeypatch):
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    monkeypatch.setattr(dt, "_DATETIME_LEDGER", {})
    paths = [tmp_path / relative for relative in OWNERSHIP]
    a, b = _reports(WAVES[0]), _reports(WAVES[1])
    for path, stamp in zip(paths, (a, b, None, None), strict=True):
        _write(path, stamp)
    collect = engine._mali_prepared_crop_month_reports
    assert collect(tmp_path, paths, OWNERSHIP, {WAVES[1]}) == a + b
    with pytest.raises(dt.DatetimeParseError, match="incomplete prepared Wave ownership"):
        collect(tmp_path, [paths[0], *paths[:-1]], OWNERSHIP, {WAVES[1]})
    # The marker discriminates changed audit lists on the same current hash.
    assert engine._mali_crop_month_make_stamp(a + b) != engine._mali_crop_month_make_stamp(a + b[:-1])
