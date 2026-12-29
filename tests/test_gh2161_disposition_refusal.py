"""Harvest from dispositions refuses a decoded operand (GH #2161, Benin and CIV 2021-22).

Maintainer ruling 2026-12-21 (ledger ``sweep-missing-code-decisions-20261221`` §6
item 2): the s16d disposition quantities that hold 9,999 are decoded (Benin
``s16dq02a`` and ``s16dq05a``; Côte d'Ivoire ``s16dq02a``, ``s16dq05a`` and
``s16dq13a``), and the harvest-from-dispositions derivation serves NA for a
(household, crop) when any operand was decoded: the sum of the others would leave
out a part the household reported.  ``ehcvm.harvest_totals`` reads the optional
column ``CODED_OPERAND`` and counts the refusals in ``attrs``.
"""
import warnings

import numpy as np
import pandas as pd
import pytest

KEY = "Test::crop_production::harvest-from-dispositions"


def _lines():
    return pd.DataFrame({
        "i": ["a", "b", "c", "c", "d", "e"],
        "crop": ["x"] * 6,
        "plot_id": ["1_1", "1_1", "1_1", "1_2", "1_1", "1_1"],
        "u": pd.array([pd.NA] * 6, dtype="string"),
        "Quantity": [np.nan] * 6,
        "finished": ["Oui"] * 6,
        "Derivation": pd.array([pd.NA] * 6, dtype="string"),
    })


def _dispositions(coded=True):
    nan = np.nan
    rows = [
        # a: one line; the decoded sale was Kg like the rest -> refused (would be 3).
        dict(i="a", s16dq02a=1.0, s16dq02b="Kg", s16dq03a=2.0, s16dq03b="Kg",
             s16dq05a=nan, s16dq05b="Kg", s16dq13a=0.0, s16dq13b=pd.NA, coded=True),
        # b: one line; the decoded stock was in another unit -> refused (would be 4 Sac).
        dict(i="b", s16dq02a=4.0, s16dq02b="Sac", s16dq03a=0.0, s16dq03b=pd.NA,
             s16dq05a=0.0, s16dq05b=pd.NA, s16dq13a=nan, s16dq13b="Kg", coded=True),
        # c: two lines; refused -> no Farm-level row is created.
        dict(i="c", s16dq02a=1.0, s16dq02b="Kg", s16dq03a=nan, s16dq03b="Kg",
             s16dq05a=1.0, s16dq05b="Kg", s16dq13a=0.0, s16dq13b=pd.NA, coded=True),
        # d: decoded, and nothing positive left -> no total either way; not counted.
        dict(i="d", s16dq02a=nan, s16dq02b="Kg", s16dq03a=0.0, s16dq03b=pd.NA,
             s16dq05a=nan, s16dq05b="Tonne", s16dq13a=nan, s16dq13b=pd.NA, coded=True),
        # e: no decoded operand -> served.
        dict(i="e", s16dq02a=1.0, s16dq02b="Kg", s16dq03a=2.0, s16dq03b="Kg",
             s16dq05a=3.0, s16dq05b="Kg", s16dq13a=0.0, s16dq13b=pd.NA, coded=False),
    ]
    frame = pd.DataFrame(rows).assign(crop="x")
    for var in ("s16dq02b", "s16dq03b", "s16dq05b", "s16dq13b"):
        frame[var] = frame[var].astype("string")
    from lsms_library.ehcvm import CODED_OPERAND
    frame = frame.rename(columns={"coded": CODED_OPERAND})
    if not coded:
        frame = frame.drop(columns=CODED_OPERAND)
    return frame


def test_a_decoded_operand_refuses_the_total():
    from lsms_library.ehcvm import FARM_LEVEL, HARVEST_REFUSED_ATTR, derive_hh_crop_harvest_total

    out = derive_hh_crop_harvest_total(_lines(), _dispositions(), KEY)
    for i in "abcd":
        rows = out[out["i"] == i]
        assert rows["Quantity"].isna().all(), i
        assert rows["Derivation"].isna().all(), i
    assert not (out["i"].eq("c") & out["plot_id"].eq(FARM_LEVEL)).any()
    e = out[out["i"] == "e"].iloc[0]
    assert e["Quantity"] == 6.0 and e["u"] == "Kg" and e["Derivation"] == KEY
    assert out.attrs[HARVEST_REFUSED_ATTR] == {
        "records_with_decoded_operand": 4, "refused": 3,
        "refused_single_line": 2, "refused_farm_level": 1}


def test_without_the_column_the_rule_is_unchanged():
    """A caller that marks nothing (Burkina Faso, which drops a coded record
    itself) gets the partial sums and no count."""
    from lsms_library.ehcvm import HARVEST_REFUSED_ATTR, harvest_totals

    totals = harvest_totals(_lines(), _dispositions(coded=False))
    assert totals["Quantity"].to_dict() == {("a", "x"): 3.0, ("b", "x"): 4.0,
                                           ("c", "x"): 2.0, ("e", "x"): 6.0}
    assert HARVEST_REFUSED_ATTR not in totals.attrs


def test_the_count_is_on_harvest_totals_too():
    from lsms_library.ehcvm import HARVEST_REFUSED_ATTR, harvest_totals

    totals = harvest_totals(_lines(), _dispositions())
    assert list(totals.index) == [("e", "x")]
    assert totals.attrs[HARVEST_REFUSED_ATTR]["refused"] == 3


def _benin_mapping():
    import importlib.util
    import sys

    from lsms_library.paths import countries_root
    path = countries_root() / "Benin" / "2021-22" / "_" / "mapping.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("benin_2021_mapping_gh2161", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return module


@pytest.mark.requires_s3
@pytest.mark.parametrize("native", [False, True], ids=["build", "native"])
def test_benin_marks_the_records_whose_disposition_was_decoded(native):
    """The mark is judged on the stored values, so a native read
    (derivation_inputs) marks the same two records as the build."""
    from contextlib import nullcontext

    from lsms_library import missing_codes as mc
    from lsms_library.ehcvm import CODED_OPERAND

    mapping = _benin_mapping()
    with warnings.catch_warnings(), (mc.native() if native else nullcontext()):
        warnings.simplefilter("ignore")
        records = mapping.sale_records("2021-22")
        marked = records[records[CODED_OPERAND]]
        assert set(zip(marked["i"], marked["crop"])) == {
            ("E2_139005", "Ananas"), ("E2_503124", "Maïs en grain")}
        assert mapping.dispositions(records)[CODED_OPERAND].sum() == 2
        pineapple = marked[marked["i"] == "E2_139005"].iloc[0]
        stored = pd.to_numeric(pineapple[["s16dq02a", "s16dq05a"]])
        if native:
            assert stored.tolist() == [9999.0, 9999.0]
        else:
            assert stored.isna().all()
