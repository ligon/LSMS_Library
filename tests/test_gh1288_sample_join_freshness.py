"""The public roster v join must see a replaced, current Sample."""
import pandas as pd

from lsms_library import Country, local_tools
from lsms_library.paths import data_root


def test_same_tanzania_instance_joins_same_key_sample_replacement(tmp_path, monkeypatch):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    data_root.cache_clear()
    try:
        _verify_replacement(tmp_path, monkeypatch)
    finally:
        data_root.cache_clear()


def _verify_replacement(tmp_path, monkeypatch):
    country = Country("Tanzania", preload_panel_ids=False)
    country._panel_ids_attempted = True
    country._updated_ids_cache = {}
    wave = "2019-20"
    directory = tmp_path / "Tanzania" / "var"
    directory.mkdir(parents=True)
    sample_path = directory / "sample.parquet"
    roster_path = directory / "household_roster.parquet"

    def refuse_build(*args, **kwargs):
        raise AssertionError("the generated current parquets must serve warm")

    monkeypatch.setattr(country, "_report_rebuild", refuse_build)
    expected = {table: country._table_cache_hash(table, country.waves)
                for table in ("sample", "household_roster")}
    assert all(expected.values())
    household = "invented-household"
    roster = pd.DataFrame({"Age": [28], "Sex": ["M"], "Relationship": ["Head"],
                           "MonthsAway": [0]}, index=pd.MultiIndex.from_tuples(
        [(wave, household, "1")], names=["t", "i", "pid"]))
    local_tools.to_parquet(roster, roster_path, absolute_path=True,
                           cache_hash=expected["household_roster"], cache_waves=[wave])
    roster_bytes = roster_path.read_bytes()

    def publish(cluster):
        sample = pd.DataFrame({"v": [cluster], "weight": [1.0],
                               "panel_weight": [1.0], "strata": ["s"], "Rural": ["Rural"]},
                              index=pd.MultiIndex.from_tuples([(household, wave)],
                                                             names=["i", "t"]))
        local_tools.to_parquet(sample, sample_path, absolute_path=True,
                               cache_hash=expected["sample"], cache_waves=country.waves)
        return country.household_roster(waves=[wave]).index.get_level_values("v").tolist()

    assert publish("first") == ["first"]
    source_inode = sample_path.stat().st_ino
    assert local_tools.read_parquet_cache_hash(sample_path) == expected["sample"]
    assert publish("second") == ["second"]
    assert sample_path.stat().st_ino != source_inode
    assert local_tools.read_parquet_cache_hash(sample_path) == expected["sample"]
    assert roster_path.read_bytes() == roster_bytes
