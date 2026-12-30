"""GH #2278 -- Uganda 2018-19 GSEC8 under-16 omission audit and regression pins.

Section 8 of the 2018-19 Uganda UNPS household questionnaire (``unps_hhq.pdf``,
pp. 27-32) covers "all household members 10 years and above (usual and
regular)", matching 2013-14, 2015-16, and 2019-20.  In the held 2018-19 release
(``UGA_2018_UNPS_v02_M``, catalog 3795), ``GSEC8.dta`` holds zero rows under
stated age 16 (minimum age 16), and no other held ``2018-19/Data/*.dta`` file
carries Section 8 household labour responses for ages 10..15.

Tiers:
- Offline synthetic & documentation tests: always run (``-m "not requires_s3"``).
- Held-source integration tests: marked ``@pytest.mark.requires_s3`` (skipped
  at collection time by ``tests/conftest.py`` when S3 credentials are absent;
  never calls runtime ``pytest.skip``).
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library._uganda_2018_gsec8_audit import (
    audit_gsec8_age_floor,
    classify_dta_for_section8_labor,
    roster_keys_in_age_band,
    scan_release_for_section8_labor,
)
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

NA = np.nan
UGANDA = countries_root() / "Uganda"


def _synthetic_wave_frames(
    wave: str,
    members: list[tuple[str, str, float | None, float, bool, float, float]],
):
    """Build synthetic GSEC2 + GSEC8 frames for ``wave``.

    Each member tuple is:
    ``(hhid, pid, age, h2q7, in_gsec8, s8_screen, s8_amount)``.
    """
    p7 = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    esrc = ug.EARNINGS_SOURCES[wave]

    roster = pd.DataFrame(
        {
            p7["r_hhid"]: [m[0] for m in members],
            p7["r_pid"]: [m[1] for m in members],
            p7["age"]: [NA if m[2] is None else float(m[2]) for m in members],
            "h2q7": [float(m[3]) for m in members],
        }
    )

    g8_members = [m for m in members if m[4]]
    g8_data: dict[str, list] = {
        esrc["hhid"]: [m[0] for m in g8_members],
        esrc["pid"]: [m[1] for m in g8_members],
        esrc["screen"]: [float(m[5]) if m[5] is not None else NA for m in g8_members],
        esrc["main_status"]: [NA] * len(g8_members),
        esrc["second_status"]: [NA] * len(g8_members),
        p7["sob"][0]: [2.0] * len(g8_members),
        p7["sob"][1]: [2.0] * len(g8_members),
        p7["farm"][0]: [2.0] * len(g8_members),
    }
    for idx, amt_col in enumerate(esrc["amounts"]):
        g8_data[amt_col] = [
            (float(m[6]) if idx == 0 and m[6] is not None else NA) for m in g8_members
        ]
    sr = ug.SET_RATE_SOURCES.get(wave)
    if sr is not None:
        for col in [
            sr["pay_type"],
            sr["rate"],
            sr["period"],
            sr["weeks"],
            *sr["hours"],
            sr["second_pay_type"],
        ]:
            g8_data[col] = [NA] * len(g8_members)
    return roster, pd.DataFrame(g8_data)


# ---------------------------------------------------------------------------
# Offline synthetic unit tests (always run under `-m "not requires_s3"`)
# ---------------------------------------------------------------------------


def test_offline_control_wave_includes_ages_10_to_15():
    """2019-20-like control: ages 10..15 present in GSEC8, zero age-floor truncation."""
    roster, gsec8 = _synthetic_wave_frames(
        "2019-20",
        [
            # HH1: all No -> gate-zero, all >=10 present in GSEC8
            ("H1", "1", 35, 1, True, 2, NA),
            ("H1", "2", 14, 1, True, 2, NA),
            ("H1", "3", 15, 1, True, 2, NA),
            ("H1", "4", 7, 1, False, NA, NA),
            # HH2: reported earnings, 10-year-old present in GSEC8
            ("H2", "1", 40, 1, True, 1, 150000),
            ("H2", "2", 10, 1, True, 2, NA),
        ],
    )
    rule = ug.earnings_household_rule(gsec8, "2019-20", gsec8, roster)
    summary = audit_gsec8_age_floor(roster, gsec8, wave="2019-20", earnings_rule_df=rule)

    assert summary.floor == 10 and summary.cutoff == 16
    assert summary.gsec8_min_age == 10.0
    assert summary.gsec8_max_age == 40.0
    assert summary.gsec8_lt_cutoff == 3
    assert summary.gsec8_10_14 == 2
    assert summary.gsec8_10_15 == 3
    assert summary.gsec8_ge_cutoff == 2
    assert summary.roster_ge_floor == 5
    assert summary.missing_ge_floor == 0
    assert summary.missing_10_14 == 0
    assert summary.missing_10_15 == 0
    assert summary.missing_15 == 0
    assert summary.missing_ge_cutoff == 0
    assert summary.gate_zero_households == 1
    assert summary.gate_zero_hh_with_missing_ge_floor == 0
    assert summary.gate_zero_hh_with_missing_10_15 == 0


def test_offline_truncated_wave_detects_under16_omission_and_gate_zero_split():
    """2018-19-like truncated release: zero <16 in GSEC8, separates 10..14, 15, >=16."""
    roster, gsec8 = _synthetic_wave_frames(
        "2018-19",
        [
            # HH1 (gate-zero): has missing 10..14 (age 12) and missing 15 (age 15)
            ("H1", "1", 38, 1, True, 2, NA),
            ("H1", "2", 12, 1, False, NA, NA),
            ("H1", "3", 15, 3, False, NA, NA),
            ("H1", "4", 6, 1, False, NA, NA),
            # HH2 (gate-zero): has missing 15 ONLY plus missing >=16 (overlap HH)
            ("H2", "1", 42, 1, True, 2, NA),
            ("H2", "2", 15, 2, False, NA, NA),
            ("H2", "3", 19, 1, False, NA, NA),
            # HH3 (gate-zero): has missing >=16 ONLY (no 10..15)
            ("H3", "1", 50, 1, True, 2, NA),
            ("H3", "2", 22, 1, False, NA, NA),
            # HH4 (reported earnings): has missing 10..14 (not gate-zero)
            ("H4", "1", 33, 1, True, 1, 80000),
            ("H4", "2", 11, 1, False, NA, NA),
            # HH5 (gate-zero): clean adult-only household
            ("H5", "1", 28, 1, True, 2, NA),
        ],
    )
    rule = ug.earnings_household_rule(gsec8, "2018-19", gsec8, roster)
    summary = audit_gsec8_age_floor(roster, gsec8, wave="2018-19", earnings_rule_df=rule)

    assert summary.gsec8_min_age == 28.0
    assert summary.gsec8_lt_cutoff == 0
    assert summary.gsec8_10_14 == 0
    assert summary.gsec8_10_15 == 0
    assert summary.gsec8_ge_cutoff == 5
    # Roster >=10: 11 members (5 in GSEC8, 6 missing: two 10..14, two 15, two >=16)
    assert summary.roster_ge_floor == 11
    assert summary.roster_10_14 == 2
    assert summary.roster_15 == 2
    assert summary.roster_10_15 == 4
    assert summary.roster_ge_cutoff == 7
    assert summary.missing_ge_floor == 6
    assert summary.missing_10_14 == 2
    assert summary.missing_15 == 2
    assert summary.missing_10_15 == 4
    assert summary.missing_ge_cutoff == 2
    # Gate-zero exposure: H1, H2, H3, H5 are gate-zero (4 total).
    # H1, H2, H3 have missing >=10 (3 HH, 5 members);
    # H1, H2 have missing 10..15 (2 HH, 3 members, all h2q7 in 1..4);
    # H1 has missing 10..14 (1 HH, 1 member);
    # H2, H3 have missing >=16 (2 HH, 2 members; H2 overlaps 10..15 and >=16).
    assert summary.gate_zero_households == 4
    assert summary.gate_zero_hh_with_missing_ge_floor == 3
    assert summary.gate_zero_members_missing_ge_floor == 5
    assert summary.gate_zero_hh_with_missing_10_15 == 2
    assert summary.gate_zero_members_missing_10_15 == 3
    assert summary.gate_zero_hh_with_missing_10_15_res14 == 2
    assert summary.gate_zero_members_missing_10_15_res14 == 3
    assert summary.gate_zero_hh_with_missing_10_14 == 1
    assert summary.gate_zero_members_missing_10_14 == 1
    assert summary.gate_zero_hh_with_missing_ge_cutoff == 2
    assert summary.gate_zero_members_missing_ge_cutoff == 2


def test_offline_release_scanner_positive_and_negative_controls():
    """Scanner flags a synthetic file carrying s8q* for ages 10..15 and ignores non-labor files."""
    roster = pd.DataFrame(
        {
            "hhid": ["H1", "H1", "H2"],
            "PID": ["1", "2", "1"],
            "h2q8": [12.0, 18.0, 15.0],
        }
    )
    keys_10_15 = roster_keys_in_age_band(roster, wave="2018-19", low=10, high=15)
    assert keys_10_15 == {("H1", "1"), ("H2", "1")}

    # Positive control: a supplemental file holding Section 8 labour answers for a 12-year-old
    supplement = pd.DataFrame(
        {"hhid": ["H1", "H2"], "PID": ["1", "1"], "s8q04": [2.0, 1.0], "s8q12": [1.0, 2.0]}
    )
    hit = classify_dta_for_section8_labor("GSEC8_YOUTH.dta", supplement, keys_10_15)
    assert hit.carries_under16_section8_labor is True
    assert hit.matched_10_15 == 2
    assert hit.section8_labor_columns == ("s8q04", "s8q12")

    # Negative control 1: AGSEC8A-style livestock products (s8aq* has letter after 8, no PID)
    livestock = pd.DataFrame({"hhid": ["H1"], "AGroup_ID": [1], "s8aq01": [2], "s8aq05": [50000]})
    ag_scan = classify_dta_for_section8_labor("AGSEC8A.dta", livestock, keys_10_15)
    assert ag_scan.carries_under16_section8_labor is False
    assert ag_scan.section8_labor_columns == ()
    assert ag_scan.matched_10_15 == 0

    # Negative control 2: GSEC4-style education file (matches ages 10..15, no s8q*/h8q*)
    education = pd.DataFrame({"hhid": ["H1", "H2"], "PID": ["1", "1"], "s4q05": [3, 3]})
    edu_scan = classify_dta_for_section8_labor("GSEC4.dta", education, keys_10_15)
    assert edu_scan.carries_under16_section8_labor is False
    assert edu_scan.matched_10_15 == 2
    assert edu_scan.section8_labor_columns == ()

    # Negative control 3: GSEC8 itself restricted to >=16 (has s8q*, zero 10..15 matches)
    adults_only = pd.DataFrame({"hhid": ["H1"], "PID": ["2"], "s8q04": [2.0]})
    adult_scan = classify_dta_for_section8_labor("GSEC8.dta", adults_only, keys_10_15)
    assert adult_scan.carries_under16_section8_labor is False
    assert adult_scan.matched_10_15 == 0
    assert adult_scan.section8_labor_columns == ("s8q04",)


def test_offline_contents_org_records_gh2278_audit():
    """Uganda/_/CONTENTS.org documents the GH #2278 held-release verification and exact counts."""
    contents = (UGANDA / "_" / "CONTENTS.org").read_text(encoding="utf-8")
    for token in (
        "GH #2278",
        "UGA_2018_UNPS_v02_M",
        "3,087",
        "2,612",
        "3,252",
        "1,092",
        "1,095",
        "108",
    ):
        assert token in contents, f"missing {token!r} in Uganda/_/CONTENTS.org"


# ---------------------------------------------------------------------------
# Held-source integration tests (marked requires_s3; zero runtime skips)
# ---------------------------------------------------------------------------

EXPECTED_WAVE_SUMMARIES = {
    "2013-14": {
        "gsec8_rows": 14751,
        "gsec8_min_age": 5.0,
        "gsec8_10_14": 2636,
        "gsec8_10_15": 3089,
        "roster_ge_floor": 11875,
        "roster_10_14": 2636,
        "roster_10_15": 3089,
        "roster_15": 453,
        "roster_ge_cutoff": 8786,
        "missing_ge_floor": 0,
        "missing_10_14": 0,
        "missing_10_15": 0,
        "missing_15": 0,
        "missing_ge_cutoff": 0,
        "gate_zero_households": 1855,
        "gate_zero_hh_with_missing_ge_floor": 0,
        "gate_zero_hh_with_missing_10_15": 0,
    },
    "2015-16": {
        "gsec8_rows": 11504,
        "gsec8_min_age": 10.0,
        "gsec8_10_14": 2424,
        "gsec8_10_15": 2930,
        "roster_ge_floor": 11506,
        "roster_10_14": 2424,
        "roster_10_15": 2930,
        "roster_15": 506,
        "roster_ge_cutoff": 8576,
        "missing_ge_floor": 2,
        "missing_10_14": 0,
        "missing_10_15": 0,
        "missing_15": 0,
        "missing_ge_cutoff": 2,
        "gate_zero_households": 2060,
        "gate_zero_hh_with_missing_ge_floor": 1,
        "gate_zero_hh_with_missing_10_15": 0,
    },
    "2018-19": {
        "gsec8_rows": 8723,
        "gsec8_min_age": 16.0,
        "gsec8_lt_cutoff": 0,
        "gsec8_10_14": 0,
        "gsec8_10_15": 0,
        "gsec8_ge_cutoff": 8723,
        "roster_ge_floor": 11975,
        "roster_10_14": 2612,
        "roster_10_15": 3087,
        "roster_15": 475,
        "roster_ge_cutoff": 8888,
        "missing_ge_floor": 3252,
        "missing_10_14": 2612,
        "missing_10_15": 3087,
        "missing_15": 475,
        "missing_ge_cutoff": 165,
        "gate_zero_households": 1953,
        "gate_zero_hh_with_missing_ge_floor": 1095,
        "gate_zero_members_missing_ge_floor": 1930,
        "gate_zero_hh_with_missing_10_15": 1092,
        "gate_zero_members_missing_10_15": 1921,
        "gate_zero_hh_with_missing_10_15_res14": 1092,
        "gate_zero_members_missing_10_15_res14": 1921,
        "gate_zero_hh_with_missing_10_14": 1026,
        "gate_zero_members_missing_10_14": 1633,
        "gate_zero_hh_with_missing_ge_cutoff": 7,
        "gate_zero_members_missing_ge_cutoff": 9,
    },
    "2019-20": {
        "gsec8_rows": 11193,
        "gsec8_min_age": 10.0,
        "gsec8_lt_cutoff": 2905,
        "gsec8_10_14": 2465,
        "gsec8_10_15": 2905,
        "gsec8_ge_cutoff": 8288,
        "roster_ge_floor": 11239,
        "roster_10_14": 2476,
        "roster_10_15": 2917,
        "roster_15": 441,
        "roster_ge_cutoff": 8322,
        "missing_ge_floor": 46,
        "missing_10_14": 11,
        "missing_10_15": 12,
        "missing_15": 1,
        "missing_ge_cutoff": 34,
        "gate_zero_households": 1764,
        "gate_zero_hh_with_missing_ge_floor": 1,
        "gate_zero_members_missing_ge_floor": 1,
        "gate_zero_hh_with_missing_10_15": 1,
        "gate_zero_members_missing_10_15": 1,
        "gate_zero_hh_with_missing_10_14": 1,
        "gate_zero_hh_with_missing_ge_cutoff": 0,
    },
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", ["2013-14", "2015-16", "2018-19", "2019-20"])
def test_held_uganda_gsec8_age_floor_and_gate_zero_counts(wave):
    """Pin exact GSEC2/GSEC8, people_last7days, and #2182 gate-zero counts across 4 waves."""
    from lsms_library.local_tools import get_dataframe

    g2_path = str(UGANDA / wave / "Data" / ug.GSEC2_FILES[wave])
    g8_path = str(UGANDA / wave / "Data" / ug.EARNINGS_FILES[wave])
    roster = get_dataframe(g2_path, convert_categoricals=False)
    gsec8 = get_dataframe(g8_path, convert_categoricals=False)
    native = get_dataframe(g8_path, convert_categoricals=False, missing_codes=False)

    rule = ug.earnings_household_rule(gsec8, wave, native, roster)
    summary = audit_gsec8_age_floor(roster, gsec8, wave=wave, earnings_rule_df=rule)
    for field, expected in EXPECTED_WAVE_SUMMARIES[wave].items():
        assert getattr(summary, field) == expected, (wave, field, getattr(summary, field), expected)

    p7 = ug.people_last7days_for_wave(wave, gsec8, roster)
    assert len(p7) == EXPECTED_WAVE_SUMMARIES[wave]["gsec8_rows"]
    if wave == "2018-19":
        assert int(p7["working_age"].eq(True).sum()) == 8723
        lab = ug.labor_for_wave(gsec8, wave)
        assert len(lab) == 6706
        stated = ug._stated_ages(wave, roster)
        lab_ages = stated.reindex(lab.index.droplevel(["t", "job"]))
        assert float(lab_ages.min()) == 16.0
        assert int((lab_ages < 16).sum()) == 0
    elif wave == "2019-20":
        assert int(p7["working_age"].eq(True).sum()) == 11193
        lab = ug.labor_for_wave(gsec8, wave)
        assert len(lab) == 7855
        stated = ug._stated_ages(wave, roster)
        lab_ages = stated.reindex(lab.index.droplevel(["t", "job"]))
        assert float(lab_ages.min()) == 10.0
        assert int(lab_ages.between(10, 15).sum()) == 1217


@pytest.mark.requires_s3
def test_held_2018_19_no_other_dta_holds_section8_under16_labor_rows():
    """Every non-GSEC8 .dta file in held 2018-19/Data/ has zero s8q*/h8q* rows for ages 10..15."""
    from lsms_library.local_tools import get_dataframe

    data_dir = UGANDA / "2018-19" / "Data"
    roster = get_dataframe(str(data_dir / "GSEC2.dta"), convert_categoricals=False)
    scans = scan_release_for_section8_labor(data_dir, roster, wave="2018-19", exclude=("GSEC8.dta",))

    # 108 total .dta.dvc sidecars in 2018-19/Data/, minus GSEC8.dta = 107 scanned
    assert len(scans) == 107
    offending = [s for s in scans if s.carries_under16_section8_labor]
    assert offending == [], offending
    # None of the other 107 files carries any s8q* / h8q* column at all.
    with_s8_cols = [s for s in scans if s.section8_labor_columns]
    assert with_s8_cols == [], with_s8_cols
    # Confirm person-level files (e.g. GSEC2, GSEC4, GSEC5) DO contain the 10..15 cohort
    # while GSEC7_4 (explicitly 16+ in unps_hhq.pdf pp. 40-41) also drops <16.
    by_name = {s.filename: s for s in scans}
    assert by_name["GSEC2.dta"].matched_10_15 == 3087
    assert by_name["GSEC4.dta"].matched_10_15 == 3036
    assert by_name["GSEC5.dta"].matched_10_15 == 3035
    assert by_name["GSEC7_4.dta"].matched_10_15 == 0
