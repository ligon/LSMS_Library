"""Offline PIHS checks for the source distinctions in Pakistan/_/CONTENTS.org."""

from io import StringIO
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pytest

import lsms_library as ll
from bench.sentinel_audit import containers
from lsms_library import country, local_tools


@pytest.fixture
def sample_sources(tmp_path, monkeypatch):
    """Exercise the wave mappings with distinct roster, cover and region keys."""
    # These strings distinguish zero-prefixed keys from their numeric lookalikes.
    cover = pd.DataFrame({"clust": ["07", "7"], "hid": ["01", "1"]})
    region = pd.DataFrame({"province": [2, 3], "hhcode": ["1", "2"], "urbrural": [1, 2]})
    cover.to_stata(tmp_path / "F00A.DTA", write_index=False)
    region.to_stata(tmp_path / "REGIONS.DTA", write_index=False)
    pd.DataFrame({"hid": [1, 2], "pid": [1, 1], "clust": [7, 9]}).to_stata(
        tmp_path / "F01A.DTA", write_index=False)
    (tmp_path / "WEIGHTS.DAT").write_bytes(b"CLUST,WEIGHT\r\n7,88\r\n9,112\r\n\r\n\x1a")
    # Same fields in a different order, and a list missing a Stata field (#2043).
    (tmp_path / "F00A.VAR").write_bytes(b"d HID\r\nd CLUST\r\n")
    (tmp_path / "REGIONS.VAR").write_bytes(b"d HHCODE\r\nd URBRURAL\r\n")

    def cache_root(name=None):
        return tmp_path / name if name else tmp_path

    calls = []
    read = local_tools.get_dataframe

    def read_fixture(path, *args, **kwargs):
        if Path(path).name in {"F01A.DTA", "WEIGHTS.DAT"}:
            path = tmp_path / Path(path).name
        return read(path, *args, **kwargs)

    def grab(path, *args, **kwargs):
        source = tmp_path / Path(path).name
        assert source.is_file()
        calls.append(source.name)
        return local_tools.df_data_grabber(source, *args, **kwargs)

    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv("LSMS_BUILD_BACKEND", raising=False)
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setattr(country, "data_root", cache_root)
    monkeypatch.setattr(local_tools, "data_root", cache_root)
    monkeypatch.setattr(country, "df_data_grabber", grab)
    monkeypatch.setattr(local_tools, "get_dataframe", read_fixture)
    return calls


def test_stata_fields_and_unmatched_households_survive_incompatible_lists(
    tmp_path, sample_sources
):
    assert list(local_tools.get_dataframe(tmp_path / "F00A.DTA")) == ["clust", "hid"]
    wave = ll.Country("Pakistan")["1991"]
    result = wave.sample().xs("1991", level="t").sort_index()
    assert result.index.tolist() == ["01", "1", "2"]
    assert result.loc[["01", "1"], "v"].tolist() == ["07", "7"]
    assert pd.isna(result.at["2", "v"])
    assert result.loc["01", ["Rural", "strata"]].isna().all()
    assert result.loc[["1", "2"], "strata"].tolist() == ["2", "3"]
    assert result.loc[["1", "2"], "Rural"].tolist() == ["Urban", "Rural"]


def test_synthetic_factors_keep_their_scale_until_country_finalization(tmp_path, sample_sources):
    # Only '1' and '2' are on F01A. The separate '01' keeps its original key.
    for _ in range(2):
        stacked = ll.Feature("sample")(["Pakistan"]).xs("Pakistan", level="country")
        served = ll.Country("Pakistan").sample()
        pd.testing.assert_frame_equal(stacked, served)
        by_id = served.xs("1991", level="t").sort_index()
        assert by_id.index.tolist() == ["01", "1", "2"]
        assert by_id.weight.isna().tolist() == [True, False, False]
        assert by_id.loc[["1", "2"], "weight"].tolist() == pytest.approx([0.88, 1.12])
        assert by_id.v.isna().tolist() == [False, False, True]

    raw = ll.Country("Pakistan")["1991"].sample()
    base = tmp_path / "Pakistan"
    for path in (base / "1991/_/sample.parquet", base / "var/sample.parquet"):
        cached = local_tools.get_dataframe(path)
        pd.testing.assert_series_equal(cached.weight, raw.weight, check_dtype=False)
    weights = raw.xs("1991", level="t").sort_index().weight
    assert weights.isna().tolist() == [True, False, False]
    assert weights.loc[["1", "2"]].tolist() == [88, 112]
    assert sorted(sample_sources) == ["F00A.DTA", "REGIONS.DTA"]


def test_stata_counterpart_does_not_fill_an_unread_income_input(tmp_path):
    """#2041. Coverage of one archive member conveys nothing about its namesake."""
    stata = tmp_path / "income.dta"
    pd.DataFrame({"amount": [1, 2]}).to_stata(stata, write_index=False)
    archive = tmp_path / "bundle.zip"
    with ZipFile(archive, "w") as bundle:
        bundle.write(stata, stata.name)
        bundle.writestr("income.SD2", b"synthetic unreadable placeholder")

    record = dict(
        file=archive.name,
        country="Pakistan",
        folder="1991",
        rounds=["1991"],
        raw_md5=containers._raw_md5(archive),
    )
    report = containers._Report(StringIO(), StringIO())
    report.archive(archive, record, containers._Budget(), depth=1)
    assert report.counts["examined"] == report.counts["examined_fields"] == 1
    assert report.counts["unsupported_format"] == 1
    assert not record["traversal_complete"]
