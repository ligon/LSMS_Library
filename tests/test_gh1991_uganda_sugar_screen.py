"""GH #1991. A released all-No sugar screen differs from missing purchases.

See Uganda/_/CONTENTS.org under "Sugar in Section 15B". This is an
aggregate check of the released instruments. It cannot infer consumption
or resolve how the field questionnaire was routed.
"""

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


def _positive(amounts):
    positive = amounts[amounts.gt(0)]
    return len(positive), float(positive.sum()) if len(positive) else None


def _screen(raw):
    """Read Section 15B before the acquisition reader drops blank details."""
    sugar = raw.loc[raw["CEB01"].eq(147)]
    answer = sugar["CEB03"]
    yes = int(answer.eq(1).sum())
    no = int(answer.eq(2).sum())
    detail = [c for c in sugar if c.startswith("CEB") and c not in ("CEB01", "CEB03")]
    if sugar.empty:
        status = "absent"
    elif (
        len(sugar) != raw["hhid"].nunique()
        or sugar["hhid"].nunique() != len(sugar)
        or yes + no != len(sugar)
    ):
        status = "incomplete"
    elif sugar.loc[answer.eq(2), detail].notna().any().any():
        status = "No with details"
    elif no == len(sugar):
        status = "all-No"
    else:
        status = "present"

    paid = sugar[["CEB07", "CEB09"]].astype(float).sum(axis=1, min_count=1)
    return dict(status=status, rows=len(sugar), yes=yes, no=no,
                purchases=_positive(paid))


def _check_purchases(screen, served):
    """Positive purchase lines and their UGX sum, independent of screen status."""
    assert _positive(served) == screen["purchases"], "Sugar purchase count or UGX changed"


def _raw(*rows):
    return pd.DataFrame(rows, columns=["hhid", "CEB01", "CEB03", "CEB07", "CEB09"])


def test_all_no_is_distinct_from_item_absence_or_a_missing_answer():
    frame = _raw(("a", 147, 2, None, None), ("b", 147, 2, None, None))
    assert _screen(frame) == dict(status="all-No", rows=2, yes=0, no=2, purchases=(0, None))
    assert _screen(frame.assign(CEB01=1472))["status"] == "absent"
    assert _screen(frame.assign(CEB01=[147, 1472]))["status"] == "incomplete"
    for code in [pd.NA, 0, 9]:
        answers = pd.array([2, code], dtype="Int64")
        assert _screen(frame.assign(CEB03=answers))["status"] == "incomplete"


def test_duplicate_screen_or_recorded_follow_up_is_not_a_clean_all_no():
    frame = _raw(("a", 147, 2, None, None), ("a", 147, 2, None, None))
    assert _screen(frame)["status"] == "incomplete"
    for column in ["CEB03C", "CEB04", "CEB07", "CEB11", "CEB013", "CEB19"]:
        assert _screen(frame.iloc[:1].assign(**{column: 0}))["status"] == "No with details"


def test_yes_can_be_nonpurchase_and_missing_home_does_not_hide_away():
    frame = _raw(("a", 147, 1, 10, 20), ("b", 147, 1, None, 5),
                 ("c", 147, 1, None, None), ("c", 1472, 1, 12, None))
    frame = frame.assign(CEB013=[None, None, 90, None])
    result = _screen(frame)
    assert result == dict(status="present", rows=3, yes=3, no=0, purchases=(2, 35))
    _check_purchases(result, pd.Series([30, 5]))
    for bad in [[30], [30, 2], [35]]:
        with pytest.raises(AssertionError, match="Sugar purchase count or UGX changed"):
            _check_purchases(result, pd.Series(bad))


@pytest.mark.requires_s3
def test_released_sugar_screens():
    """Report aggregate facts from both files and check for lost purchases."""
    files = {"2018-19": "GSEC15B.dta", "2019-20": "HH/gsec15b.dta"}
    expected = {
        "2018-19": dict(status="present", rows=3172, yes=2120, no=1052,
                        purchases=(2023, 7123380)),
        "2019-20": dict(status="all-No", rows=3059, yes=0, no=3059,
                        purchases=(0, None)),
    }
    country = Country("Uganda")
    purchases = country.food_expenditures(waves=list(files)).reset_index()
    for wave, file in files.items():
        path = countries_root() / "Uganda" / wave / "Data" / file
        screen = _screen(get_dataframe(path, convert_categoricals=False))
        print(wave, "CEB01 147", screen)
        assert screen == expected[wave]
        match = purchases["t"].eq(wave) & purchases["j"].eq("Sugar")
        paid = purchases.loc[match, "Expenditure"]
        _check_purchases(screen, paid)

    acquired = country.food_acquired(waves=["2019-20"])
    assert "Sugar" not in acquired.index.get_level_values("j")
