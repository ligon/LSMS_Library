"""Section 12 resale estimates survive the default assets read (#1566)."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools, missing_codes


@pytest.mark.parametrize("country, wave, source, missing_purchase, missing_resale", [
    ("Togo", "2021-22", "s12_me_tgo2021.dta", False, True),  # #2161
    ("Benin", "2021-22", "s12_me_ben2021.dta", True, True),  # #2062
    ("CotedIvoire", "2021-22", "s12_me_civ2021.dta", False, False),
    ("Togo", "2018", "s12_me_tgo2018.dta", False, False),
    ("Benin", "2018-19", "s12_me_ben2018.dta", False, False),
    ("CotedIvoire", "2018-19", "s12_me_CIV2018.dta", False, False),
])
def test_keep_resale_precision_and_pairing(
    country, wave, source, missing_purchase, missing_resale, monkeypatch, tmp_path
):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)

    # Invented amounts. One fraction is very near a multiple of 25, another
    # would reach the grid if multiplied by Quantity. Neither may be rounded.
    near = 825 * float(np.float32(2 / 11))
    raw = pd.DataFrame({
        "grappe": 7, "menage": 2,
        "s12q01": ["Appareil photo", "Caméra Vidéo", "Tablette", "Ordinateur"],
        "s12q03": [1, 2, 3, 4],
        "s12q07": [4, 3, 2, 1],
        "s12q08": [825., 475., 9999., 625.],
        "s12q09": [near, 137.5, 321., 9999.],
    })
    reads = []

    def read(path, **kwargs):
        reads.append(Path(path).name)
        assert reads[-1] == source
        return missing_codes.apply_on_read(raw.copy(), path)

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    # Distinct original items can acquire the same j (#1710). Compare every
    # line and its companion fields, without a join or a total by served key.
    for _ in range(2):
        api = Country(country)
        frame = api.assets(waves=[wave]).sort_values("Quantity")
        names = api.categorical_mapping["harmonize_assets"].set_index("Original Label")
        assert set(frame.index.get_level_values("t")) == {wave}
        assert frame.index.get_level_values("i").nunique() == 1
        assert frame.index.get_level_values("j").tolist() == (
            raw["s12q01"].map(names["Preferred Label"]).tolist()
        )
        assert frame["Quantity"].tolist() == [1, 2, 3, 4]
        assert frame["Age"].tolist() == [4, 3, 2, 1]
        np.testing.assert_array_equal(
            frame["Value"].to_numpy(dtype=float, na_value=np.nan),
            [near, 137.5, 321., np.nan if missing_resale else 9999.],
        )
        np.testing.assert_array_equal(
            frame["Purchase Price"].to_numpy(dtype=float, na_value=np.nan),
            [825., 475., np.nan if missing_purchase else 9999., 625.],
        )
    assert reads == [source]
