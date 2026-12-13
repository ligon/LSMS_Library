"""Requested-only strict roster clock audits with real Wave/Country cache paths."""
from collections import Counter
from pathlib import Path
import socket
import warnings

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library import datetime_parse as dates, local_tools as tools
from lsms_library.paths import data_root


TABLE = "household_roster"
BAD, CLEAN = "2018-19", "2021-22"


def _person(tag, multi, panel=False):
    record = {
        "grappe": [91], "menage": [1], "s01q01": ["Homme"],
        "s01q02": ["Chef de ménage"], "s01q04a": [None],
        "s01q03a": [1], "s01q03b": ["Janvier"], "s01q03c": [2000],
        "s01q12": ["Oui"],
    }
    if multi:
        record.update(pid=[1], s01q00aa=["OUI" if panel else None])
        if panel:
            record["s01q00b"] = [None]
    else:
        record["s01q00a" if tag == "2018" else "membres__id"] = [1]
    return pd.DataFrame(record)


def _scoped_sources(country):
    if country == "Mali":
        legacy = "2014-15"
        old = dict(grappe=[91], menage=[50], s01q00=[1], s01q01=["Masculin"],
                   s01q02=["Chef de ménage"], s01q04a=[33], s01q11=[12])
        files = {(legacy, "EACIIND_p1.dta"): pd.DataFrame(old)}
        for wave, tag, text in [(BAD, "2018", "04/07/2018"),
                                (CLEAN, "2021", "2021-07-04T10:00:00")]:
            files[wave, f"s01_me_mli{tag}.dta"] = _person(tag, False)
            files[wave, f"s00_me_mli{tag}.dta"] = pd.DataFrame(
                dict(grappe=[91], menage=[1], s00q23a=[text]))
        return legacy, files, (BAD, "s00_me_mli2018.dta")

    legacy = "2014"
    old = dict(zd=[91], menage=[50], numind=[1], B2=["Masculin"], B4=[33],
               B5=["Chef de ménage"], B3A=["6 mois ou plus"])
    files = {(legacy, "emc2014_p1_individu_27022015.dta"): pd.DataFrame(old)}
    files[BAD, "s01_me_bfa2018.dta"] = _person("2018", False)
    files[BAD, "s00_me_bfa2018.dta"] = pd.DataFrame(
        dict(grappe=[91], menage=[1], s00q23a=["04/07/2018"]))
    for component, value in [("Panel", "2021-07-04T10:00:00"),
                             ("Cross_Section", "2021-09-14T09:00:00")]:
        files[CLEAN, f"{component}/s01_me_bfa2021.dta"] = _person(
            "2021", True, panel=component == "Panel")
        files[CLEAN, f"{component}/s00_me_bfa2021.dta"] = pd.DataFrame(
            dict(grappe=[91], menage=[1], s00q23a=[value]))
    return legacy, files, (BAD, "s00_me_bfa2018.dta")


@pytest.mark.parametrize("country", ["Mali", "Burkina_Faso"])
@pytest.mark.parametrize("rebuild_bad", [False, True], ids=["warm-sibling", "cold-sibling"])
def test_strict_subset_replays_only_selected_roster_clock(country, rebuild_bad, monkeypatch, tmp_path):
    legacy, sources, bad_cover = _scoped_sources(country)
    reads = Counter()

    def denied(*args, **kwargs):
        pytest.fail("generated source scope does not use network")

    def get_generated(path, **kwargs):
        parts = Path(path).parts
        cut = parts.index("Data")
        role = (parts[cut - 1], "/".join(parts[cut + 1:]))
        assert role in sources, role
        reads[role] += 1
        return sources[role].copy(deep=True)

    monkeypatch.setattr(socket.socket, "connect", denied)
    monkeypatch.setattr(socket, "getaddrinfo", denied)
    monkeypatch.setattr(tools, "get_dataframe", get_generated)
    # Neither age fixture owns a real Sample. The year-month, scopes,
    # reports, covered-cache refresh, and final Country results are stock.
    monkeypatch.setattr(Country, "_join_v_from_sample", lambda self, frame: frame)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    data_root.cache_clear()
    dates._clear_datetime_reports()

    def result(wave):
        c = Country(country, preload_panel_ids=False)
        frame = c.household_roster(waves=[wave])
        assert list(frame.index.get_level_values("t").unique()) == [wave]
        assert "interview_date" not in frame.columns
        return frame

    parent = tmp_path / country / "var" / f"{TABLE}.parquet"
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", dates.DatetimeParseWarning)
            assert result(BAD).Age.tolist() == [18.0]
        assert tools.read_parquet_cache_waves(parent) == [BAD]
        bad_report, = tools.read_parquet_datetime_audit(parent)
        assert bad_report["wave"] == BAD and bad_report["unparsed"] == 1
        if rebuild_bad:
            wave_out = tmp_path / country / BAD / "_" / f"{TABLE}.parquet"
            wave_out.replace(wave_out.with_suffix(".kept"))
        reads.clear()
        monkeypatch.setenv("LSMS_DATE_STRICT", "1")
        assert result(legacy).Age.tolist() == [33.0]
        assert set(tools.read_parquet_cache_waves(parent)) == {legacy, BAD}
        assert (reads[bad_cover] > 0) is rebuild_bad
        clean = result(CLEAN)
        assert clean.Age.notna().all()
        assert len(clean) == (1 if country == "Mali" else 2)
        if country == "Burkina_Faso":
            assert set(clean.index.get_level_values("i")) == {"91001", "CS_91001"}
        coverage = set(tools.read_parquet_cache_waves(parent))
        assert coverage == {legacy, BAD, CLEAN}
        reports = tools.read_parquet_datetime_audit(parent)
        assert {r["wave"] for r in reports} == {BAD, CLEAN}
        assert all(r["unparsed"] == (r["wave"] == BAD) for r in reports)
        reads.clear()
        pd.testing.assert_frame_equal(result(CLEAN), clean)
        with pytest.raises(dates.DatetimeParseError, match=r"2018-19/interview_date"):
            result(BAD)
        assert not reads
    finally:
        data_root.cache_clear()
        dates._clear_datetime_reports()
