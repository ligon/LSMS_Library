"""Niger 2014–15 MS01Q06A reports one age group at 95 and above (#2073)."""

from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import data_root
from lsms_library.transformations import roster_to_characteristics


@pytest.mark.parametrize("labelled", [True, False], ids=["labels", "codes"])
def test_ecvma2_roster_age_lower_bound(monkeypatch, tmp_path, request, labelled):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)

    # Same dwelling and person line in two different households (#679).
    ages = ["95 ans & plus", "NSP", "Manquant"] if labelled else [95, 98, 99]
    source = pd.DataFrame({
        "GRAPPE": [2] * 6, "MENAGE": [1] * 6, "EXTENSION": [0, 2, 2, 2, 2, 2],
        "MS01Q00": [1, 1, 2, 3, 4, 5], "MS01Q01": ["F"] * 6,
        "MS01Q02": ["Chef"] * 6, "MS01Q19": [12] * 6,
        "MS01Q06A": [94, *ages, None, 0],
    })
    reads = []

    def reader(path, **kwargs):
        assert Path(path).name == "ECVMA2_MS01P1.dta"
        reads.append(path)
        return source.copy()

    monkeypatch.setattr(local_tools, "get_dataframe", reader)
    wave = Country("Niger", preload_panel_ids=False)["2014-15"]
    uses = wave.sources.uses(file="ECVMA2_MS01P1.dta", variable="MS01Q06A")
    assert ("household_roster", "Age") in set(zip(uses.feature, uses.output))
    roster = wave.grab_data("household_roster")
    age = roster.reset_index().set_index(["i", "pid"])["Age"].sort_index()
    assert age.index.is_unique
    assert age.loc["20010", "1"] == 94
    split = age.loc["20012"]
    assert split.loc["1"] == 95
    assert split.loc[["2", "3", "4"]].isna().all()
    assert split.loc["5"] == 0

    warm = Country("Niger", preload_panel_ids=False)["2014-15"]
    pd.testing.assert_frame_equal(roster, warm.grab_data("household_roster"), check_exact=True)
    assert len(reads) == 1

    # The source cannot distinguish someone aged exactly 95 from someone older.
    usual = roster_to_characteristics(roster)
    assert usual["F 51+"].sum() == 2
    custom = roster_to_characteristics(roster, age_cuts=(6, 95))
    assert custom.xs("20012", level="i")["F 95+"].item() == 1
    assert custom["F 00-05"].sum() == 1
    assert custom["F 06-94"].sum() == 1
