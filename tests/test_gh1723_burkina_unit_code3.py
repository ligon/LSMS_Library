"""GH #1723: Burkina Faso crop unit code 3 has one served spelling across waves.

Ruling @ligon 2026-12-01: "This is a job for the 'Preferred' labels in
categorical_mapping."  Section 16 crop unit code 3 is labelled ``Plat yorouba`` in
2018-19 (s16cq12b, s16cq16b), ``Plat Yoruba`` on the 2021-22 harvest (s16cq16b) and
``Yorouba`` on the 2021-22 dispositions (s16dq02b/03b/05b/13b).  The country ``u`` table
serves ``Plat Yoruba`` as 2018-19's ``Plat yorouba``.  Codes and quantities are
unchanged; the food / input unit ``Yorouba`` (a separate card) is untouched.

Pure tests need no data.  The served tests carry ``requires_s3``; their oracle reads the
held files' value labels through ``get_dataframe``.
"""
from __future__ import annotations

import importlib.util
import pathlib
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


def _tests_conftest():
    path = pathlib.Path(__file__).with_name("conftest.py")
    spec = importlib.util.spec_from_file_location("lsms_tests_conftest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


requires_s3 = pytest.mark.requires_s3  # registered marker: -m "not requires_s3" deselects

COUNTRY = "Burkina_Faso"
ROOT = countries_root() / COUNTRY
SERVED = "Plat yorouba"
HARVEST_2021 = "Plat Yoruba"
DISPOSITIONS_2021 = "Yorouba"


# ----------------------------------------------------------------------- config

def test_the_u_table_gives_code_3_one_preferred_label():
    u = ll.Country(COUNTRY).categorical_mapping["u"].set_index("Original Label")["Preferred Label"]
    assert u[HARVEST_2021] == SERVED
    assert u.get(SERVED, SERVED) == SERVED


def test_the_build_path_serves_one_spelling():
    """2021-22 crop_production decodes its units at build time through the merged table
    (ehcvm.served_unit_labels); 2018-19's label passes through."""
    got = served_unit_labels(COUNTRY, [HARVEST_2021, SERVED])
    assert list(got) == [SERVED, SERVED]


def test_the_food_and_input_yorouba_is_untouched():
    """Section 7 and 16B cards are separate (CONTENTS.org, 2026-11-27): no fold."""
    got = served_unit_labels(COUNTRY, [DISPOSITIONS_2021, "Demi-Yorouba", "yoruba"])
    assert list(got) == ["Yorouba", "Demi-Yorouba", "Yorouba"]


# ----------------------------------------------------------------------- served

def _card(path, var):
    return {int(k): str(v).strip() for k, v in
            get_dataframe(path, categories_only=True)[var].items()}


@requires_s3
def test_the_held_releases_label_code_3_three_ways():
    """6224 v01 by content (s16c md5 98820dee..., s16d md5 0e53576e...) and 4290's s16c."""
    c21 = ROOT / "2021-22" / "Data" / "Panel" / "s16c_me_bfa2021.dta"
    d21 = ROOT / "2021-22" / "Data" / "Panel" / "s16d_me_bfa2021.dta"
    c18 = ROOT / "2018-19" / "Data" / "s16c_me_bfa2018.dta"
    assert _card(c21, "s16cq16b")[3] == HARVEST_2021
    for var in ("s16dq02b", "s16dq03b", "s16dq05b", "s16dq13b"):
        assert _card(d21, var)[3] == DISPOSITIONS_2021, var
    for var in ("s16cq12b", "s16cq16b"):
        assert _card(c18, var)[3] == SERVED, var


@requires_s3
def test_crop_production_serves_one_spelling_in_both_waves():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cp = ll.Country(COUNTRY).crop_production(waves=["2018-19", "2021-22"]).reset_index()
    for t, frame in cp.groupby("t"):
        units = set(frame["u"].dropna()) | set(frame["Unit_sold"].dropna())
        assert SERVED in units, t
        assert not units & {HARVEST_2021, DISPOSITIONS_2021}, t
    # 2018-19: one served row per harvest line on code 3, as before (oracle: the file).
    c18 = get_dataframe(ROOT / "2018-19" / "Data" / "s16c_me_bfa2018.dta",
                        convert_categoricals=False)
    old = cp[cp["t"] == "2018-19"]
    assert int((old["u"] == SERVED).sum()) == int(pd.to_numeric(c18["s16cq12b"]).eq(3).sum())
