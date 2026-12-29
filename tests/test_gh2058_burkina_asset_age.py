"""The two Burkina Faso 2021–22 Section 12 releases share an age question."""
from pathlib import Path

import numpy as np
import pandas as pd

from lsms_library import Country, local_tools, missing_codes


def _section12():
    # Include a price pair and an age with neither price code. Neither
    # price nor quantity is a proxy for how long an item has been held.
    return pd.DataFrame({
        "grappe": 8,
        "menage": 2,
        "s12q01": list("ABCDEFG"),
        "s12q03": [1, 2, 9999, 3, 1, 1, 1],
        "s12q07": [9999, 9999, -1, 0, 12, np.nan, 9998],
        "s12q08": [9999, 250, 300, 9999, 9999, 400, 10000],
        "s12q09": [9999, 150, 200, 100, 9999, 250, 10000],
    })


def test_burkina_asset_age_before_wave_cache(monkeypatch, tmp_path):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    raw = _section12()
    reads = []

    def source(path, **kwargs):
        assert Path(path).name == "s12_me_bfa2021.dta"
        reads.append(Path(path).parent.name)
        # As get_dataframe reads it: 9,999 years is decoded at the read
        # (GH #1983, Burkina_Faso/_/missing_codes.yml).
        return missing_codes.apply_on_read(raw.copy(), path)

    monkeypatch.setattr(local_tools, "get_dataframe", source)
    wave = Country("Burkina_Faso", preload_panel_ids=False)["2021-22"]
    frame = wave.grab_data("assets")
    assert sorted(reads) == ["Cross_Section", "Panel"]
    assert len(frame) == 2 * len(raw) and frame.index.is_unique
    for household in ["8002", "CS_8002"]:
        block = frame.xs(household, level="i").sort_index()
        assert block.index.get_level_values("j").tolist() == raw.s12q01.tolist()
        np.testing.assert_equal(block["Age"].to_numpy(),
                                [np.nan, np.nan, -1, 0, 12, np.nan, 9998])
        np.testing.assert_equal(block["Quantity"].to_numpy(), raw["s12q03"].to_numpy())
        # 9,999 amounts are decoded too, each field on its own (GH #2062).
        np.testing.assert_equal(block["Purchase Price"].to_numpy(),
                                [np.nan, 250, 300, np.nan, np.nan, 400, 10000])
        np.testing.assert_equal(block["Value"].to_numpy(),
                                [np.nan, 150, 200, 100, np.nan, 250, 10000])
    pd.testing.assert_frame_equal(raw, _section12())
    cached = pd.read_parquet(tmp_path / "Burkina_Faso/2021-22/_/assets.parquet")
    pd.testing.assert_frame_equal(cached, frame)


def test_burkina_earlier_section12_still_reports_age(monkeypatch, tmp_path):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    raw = _section12()
    monkeypatch.setattr(local_tools, "get_dataframe", lambda *a, **kw: raw)
    earlier = Country("Burkina_Faso", preload_panel_ids=False)["2018-19"]
    frame = earlier.grab_data("assets").sort_index()
    np.testing.assert_equal(frame["Age"].to_numpy(), raw.s12q07.to_numpy())
