"""GH #1918: Burkina Faso crop unit code 7 has one served spelling across the EHCVM waves.

The #1723 ruling (@ligon 2026-12-01, "This is a job for the 'Preferred' labels in
categorical_mapping") extended to code 7 (@ligon 2026-12-11).  Section 16 crop unit code 7
is labelled ``Autres (à préciser)`` in 2018-19 (s16cq12b, s16cq16b) and ``Autres`` on the
2021-22 harvest (s16cq16b).  The country ``u`` table serves ``Autres`` as 2018-19's
``Autres (à préciser)``.  Codes and quantities are unchanged.  The 2014 EMC card's ``Autre``
(Y09B, Y22B) and the food ``autre unité`` -> ``Autre`` row are a different card and stay apart.

Pure tests need no data.  The served tests carry ``requires_s3``; their oracle reads the
held files' value labels and codes through ``get_dataframe``.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

requires_s3 = pytest.mark.requires_s3  # registered marker: -m "not requires_s3" deselects

COUNTRY = "Burkina_Faso"
ROOT = countries_root() / COUNTRY
SERVED = "Autres (à préciser)"
HARVEST_2021 = "Autres"
EMC_2014 = "Autre"


# ----------------------------------------------------------------------- config

def test_the_u_table_gives_code_7_one_preferred_label():
    u = ll.Country(COUNTRY).categorical_mapping["u"].set_index("Original Label")["Preferred Label"]
    assert u[HARVEST_2021] == SERVED
    assert u.get(SERVED, SERVED) == SERVED
    # Precomposed accents, as 2018-19's card spells them (no NFD variant to drift).
    assert SERVED.encode("utf-8") == b"Autres (\xc3\xa0 pr\xc3\xa9ciser)"


def test_the_build_path_serves_one_spelling():
    """2021-22 crop_production decodes its units at build time through the merged table
    (ehcvm.served_unit_labels); 2018-19's label passes through."""
    got = served_unit_labels(COUNTRY, [HARVEST_2021, SERVED])
    assert list(got) == [SERVED, SERVED]


def test_the_emc_and_food_catch_alls_are_untouched():
    """The 2014 EMC card (Y09B/Y22B) says ``Autre``; the food row ``autre unité`` serves
    ``Autre``.  Neither folds onto Section 16's code 7."""
    got = served_unit_labels(COUNTRY, [EMC_2014, "autre unité"])
    assert list(got) == [EMC_2014, EMC_2014]


def test_no_other_u_key_serves_the_code_7_label():
    """Only code 7's two spellings reach ``Autres (à préciser)``: a third key would fold a
    different unit onto it before the disposition same-unit check."""
    u = ll.Country(COUNTRY).categorical_mapping["u"]
    keys = set(u.loc[u["Preferred Label"] == SERVED, "Original Label"])
    assert keys == {HARVEST_2021, SERVED}


# ----------------------------------------------------------------------- served

def _card(path, var):
    return {int(k): str(v).strip() for k, v in
            get_dataframe(path, categories_only=True)[var].items()}


@requires_s3
def test_the_held_releases_label_code_7():
    """6224 v01 by content (s16c md5 98820dee...) and 4290's s16c; the EMC crop file."""
    c21 = ROOT / "2021-22" / "Data" / "Panel" / "s16c_me_bfa2021.dta"
    c18 = ROOT / "2018-19" / "Data" / "s16c_me_bfa2018.dta"
    emc = ROOT / "2014" / "Data" / "emc2014_agri_caracteristiques_cultures.dta"
    assert _card(c21, "s16cq16b")[7] == HARVEST_2021
    for var in ("s16cq12b", "s16cq16b"):
        assert _card(c18, var)[7] == SERVED, var
    for var in ("Y09B", "Y22B"):
        assert _card(emc, var)[7] == EMC_2014, var


@requires_s3
def test_crop_production_serves_one_spelling_in_both_waves():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cp = ll.Country(COUNTRY).crop_production().reset_index()
    for t, frame in cp.groupby("t"):
        units = set(frame["u"].dropna()) | set(frame["Unit_sold"].dropna())
        assert HARVEST_2021 not in units, t
        if t == "2014":
            assert SERVED not in units and EMC_2014 in units, t
        else:
            assert SERVED in units, t
    # 2018-19: one served row per harvest line on code 7, as before (oracle: the file).
    c18 = get_dataframe(ROOT / "2018-19" / "Data" / "s16c_me_bfa2018.dta",
                        convert_categoricals=False)
    old = cp[cp["t"] == "2018-19"]
    assert int((old["u"] == SERVED).sum()) == int(pd.to_numeric(c18["s16cq12b"]).eq(7).sum())
