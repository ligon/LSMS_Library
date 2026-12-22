"""Tanzania NPS crop_production, stage 2 of GH #2097.

Rulings of 2026-12-22 (S2-Q1 to S2-Q10) are recorded in
``Tanzania/_/CONTENTS.org`` and ``.coder/ledger/sweep-tanzania-nps-crop-20261222.md``.
"""
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

TZ = countries_root() / "Tanzania"


def _harmonize_crop():
    table = df_from_orgfile(str(TZ / "_" / "categorical_mapping.org"), name="harmonize_crop",
                            to_numeric=False)
    return table.assign(Code=table["Code"].astype(str).str.strip()).set_index("Code")


def test_code_212_is_vanilla_in_every_wave():
    # Ruling S2-Q8: every release that labels 212 calls it vanilla; it read
    # "Other Fruits | Other Fruit" here until 2026-12-22.
    row = _harmonize_crop().loc["212"]
    assert (row["Preferred Label"], row["Crop"]) == ("Spices (crop)", "Vanilla")
    assert str(row["2019-20"]).strip() == "212" and str(row["2020-21"]).strip() == "212"


@pytest.mark.requires_s3
def test_served_vanilla_rows():
    # Cold build 2026-12-22: 13 permanent-crop (6A) records carry code 212,
    # two of them with a sale (3 kg and 2 kg, 2020-21).  All moved from
    # "Other Fruits" to "Spices (crop)"; nothing else changed.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        f = ll.Country("Tanzania").crop_production().reset_index()
    code = f["production_obs"].astype("string").str.extract(r"^reported:[^:]+:(\d+)")[0]
    v = f[code == "212"]
    assert set(v["j"]) == {"Spices (crop)"}
    assert v.groupby("t").size().to_dict() == {"2019-20": 1, "2020-21": 12}
    assert sorted(pd.to_numeric(v["Quantity_sold"]).dropna().tolist()) == [2.0, 3.0]
