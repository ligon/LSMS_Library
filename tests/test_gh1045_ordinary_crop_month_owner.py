"""Ordinary aggregates cannot re-label non-owning Wave month evidence."""
import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lsms_library import country as engine, datetime_parse as dt
from lsms_library.local_tools import _DATETIME_AUDIT_KEY


TABLE = "crop_production"
OWNER = "2014-15"
OTHER = "2018-19"
FOLDERS = {w: w for w in (OWNER, OTHER)}


def _original_reports(country, monkeypatch, *, malformed=False):
    monkeypatch.setattr(dt, "_DATETIME_LEDGER", {})
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    columns = dt._date_receipt_columns(country, TABLE, OWNER)
    assert columns
    reports = [dt.parse_datetime(
        pd.Series([3]), calendar="gregorian", kind="month", country=country,
        table=TABLE, column=column, wave=OWNER, wave_folder=OWNER,
    ).reports[0] for column in columns]
    if malformed:
        reports[0].update(parsed=0, unparsed=1)
    dt._DATETIME_LEDGER.clear()
    return reports


def _write(path, reports):
    metadata = {_DATETIME_AUDIT_KEY: json.dumps(reports).encode()}
    pq.write_table(pa.table({"fixture": [1]}).replace_schema_metadata(metadata), path)


def _read_wave(path, country, *, open_payload=True):
    if not open_payload:
        return engine._replay_wave_stamp(path, country, TABLE, OWNER)
    with path.open("rb") as stream:
        assert pq.read_table(stream).to_pydict() == {"fixture": [1]}
        engine._replay_wave_stamp(path, country, TABLE, OWNER,
                                  footer=engine._CountryCacheFooter(stream))


@pytest.mark.parametrize("country", ["Mali", "Niger"])
@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("fault", ["foreign", "already-replayed", "incomplete", "path-only"])
def test_non_owner_cannot_be_replayed_into_ordinary_union(tmp_path, monkeypatch,
                                                        country, strict, fault):
    reports = _original_reports(country, monkeypatch)
    if fault == "foreign":
        reports[0]["country"] = "Burkina_Faso"
    elif fault == "already-replayed":
        reports[0]["from_cache"] = True
    elif fault == "incomplete":
        reports.pop()
    if strict:
        monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    path = tmp_path / "wave.parquet"
    _write(path, reports)
    with dt._strict_date_consumer(country, TABLE, [OTHER], FOLDERS):
        _read_wave(path, country, open_payload=fault != "path-only")
    # This is the ledger the ordinary Country writer would persist. A
    # nonstrict publisher must not prepare a false success for a strict reader.
    country_reports = dt.datetime_reports(country, TABLE)
    assert not country_reports
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with dt._strict_date_consumer(country, TABLE, [OWNER], FOLDERS):
        with pytest.raises(dt.DatetimeParseError, match="no unique usable month-parse report"):
            dt.replay_datetime_audit(country_reports, country, TABLE, waves=[OWNER])


@pytest.mark.parametrize("country", ["Mali", "Niger"])
@pytest.mark.parametrize("malformed", [False, True])
def test_own_sibling_receipt_survives_and_refuses_only_if_selected(tmp_path, monkeypatch,
                                                                 country, malformed):
    reports = _original_reports(country, monkeypatch, malformed=malformed)
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    path = tmp_path / "wave.parquet"
    _write(path, reports)
    with dt._strict_date_consumer(country, TABLE, [OTHER], FOLDERS):
        _read_wave(path, country)
    country_reports = dt.datetime_reports(country, TABLE)
    assert country_reports == [dict(r, from_cache=True) for r in reports]
    with dt._strict_date_consumer(country, TABLE, [OWNER], FOLDERS):
        if malformed:
            with pytest.raises(dt.DatetimeParseError, match=reports[0]["column"]):
                dt.replay_datetime_audit(country_reports, country, TABLE, waves=[OWNER])
        else:
            dt.replay_datetime_audit(country_reports, country, TABLE, waves=[OWNER])
