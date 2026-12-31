"""GH #2215 -- Pre-ruling diagnostic census of ``household_characteristics``
residence vs. explicit membership vs. blank-age filtering.

Tiers:
- Offline synthetic unit tests, source-free 38-country static schema inventory,
  and static checks that no build path reaches the module: always run
  (``-m "not requires_s3"``).
- Held-data 8-wave Uganda empirical verification tests: marked
  ``@pytest.mark.requires_s3`` (skipped at collection time by
  ``tests/conftest.py`` when S3 credentials / L1 cache are absent; zero
  undeclared runtime skips).  Pins aggregate counts only; zero real household
  identifiers appear anywhere in this file.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _household_membership_characteristics_audit as audit
from lsms_library.country import Country
from lsms_library.transformations import roster_to_characteristics

NA = np.nan


def _make_synthetic_roster(rows: list[dict]) -> pd.DataFrame:
    """Build a synthetic ``household_roster`` indexed by ``(t, v, i, pid)``."""
    df = pd.DataFrame(rows)
    return df.set_index(["t", "v", "i", "pid"])


# ---------------------------------------------------------------------------
# Offline synthetic unit tests: membership vs residence vs age-unknown HSize
# ---------------------------------------------------------------------------


class TestOfflineMembershipVsResidenceCounterfactual:
    def test_departed_with_months_spent_admitted_today_but_excluded_by_explicit_filter(self):
        """Current ``roster_to_characteristics`` admits a departed member who has
        ``MonthsSpent > 0`` and non-null ``Age``; explicit membership filtering
        excludes them and counts genuinely age-unknown current members in HSize.
        """
        roster = _make_synthetic_roster(
            [
                # HH_A: 2 current members (1 known age, 1 unknown age) + 1 departed w/ MonthsSpent=5 & Age=30
                {"t": "2011-12", "v": "C1", "i": "HH_A", "pid": "1", "Sex": "M", "Age": 40.0, "MonthsSpent": 12.0, "Departed": False, "h2q7": 1},
                {"t": "2011-12", "v": "C1", "i": "HH_A", "pid": "2", "Sex": "F", "Age": NA, "MonthsSpent": 12.0, "Departed": False, "h2q7": 1},
                {"t": "2011-12", "v": "C1", "i": "HH_A", "pid": "3", "Sex": "M", "Age": 30.0, "MonthsSpent": 5.0, "Departed": True, "h2q7": 7},
                # HH_B: 1 current member + 1 guest with MonthsSpent=3 & Age=25 + 1 departed blank-age w/ MonthsSpent=4
                {"t": "2011-12", "v": "C1", "i": "HH_B", "pid": "1", "Sex": "F", "Age": 35.0, "MonthsSpent": 12.0, "Departed": False, "h2q7": 1},
                {"t": "2011-12", "v": "C1", "i": "HH_B", "pid": "2", "Sex": "M", "Age": 25.0, "MonthsSpent": 3.0, "Departed": False, "h2q7": 5},
                {"t": "2011-12", "v": "C1", "i": "HH_B", "pid": "3", "Sex": "F", "Age": NA, "MonthsSpent": 4.0, "Departed": True, "h2q7": 7},
                # HH_C: ONLY member is a current usual member whose Age is unknown
                {"t": "2011-12", "v": "C1", "i": "HH_C", "pid": "1", "Sex": "F", "Age": NA, "MonthsSpent": 12.0, "Departed": False, "h2q7": 1},
                # HH_D: current infant (Age=0, MonthsSpent=0) + adult
                {"t": "2011-12", "v": "C1", "i": "HH_D", "pid": "1", "Sex": "F", "Age": 28.0, "MonthsSpent": 12.0, "Departed": False, "h2q7": 1},
                {"t": "2011-12", "v": "C1", "i": "HH_D", "pid": "2", "Sex": "M", "Age": 0.0, "MonthsSpent": 0.0, "Departed": False, "h2q7": 1},
            ]
        )

        # Baseline today: does NOT inspect Departed or h2q7; drops all Age==NA.
        base = roster_to_characteristics(roster)
        base_hsize = np.round(np.exp(base["log HSize"])).astype(int)
        # HH_A gets pid=1 + pid=3 (departed!) = 2; HH_B gets pid=1 + pid=2 (guest!) = 2;
        # HH_C vanishes entirely; HH_D gets 2 (infant exception).
        assert base_hsize.loc[("2011-12", "C1", "HH_A")] == 2
        assert int(base.loc[("2011-12", "C1", "HH_A"), "M 19-30"]) == 1  # departed 30yo admitted today!
        assert base_hsize.loc[("2011-12", "C1", "HH_B")] == 2
        assert int(base.loc[("2011-12", "C1", "HH_B"), "M 19-30"]) == 1  # guest 25yo admitted today!
        assert ("2011-12", "C1", "HH_C") not in base_hsize.index
        assert base_hsize.loc[("2011-12", "C1", "HH_D")] == 2

        # Counterfactual: explicit h2q7 in 1..4 + Departed exclusion + count age-unknown members
        cf = audit.counterfactual_roster_characteristics(
            roster,
            membership_col="h2q7",
            current_member_values=audit.UGANDA_CURRENT_MEMBER_CODES,
            exclude_departed=True,
            apply_residence_filter=True,
            count_age_unknown_members=True,
        )
        cf_hsize = np.round(np.exp(cf["log HSize"])).astype(int)
        bracket_cols = [c for c in cf.columns if c != "log HSize"]

        # HH_A: departed pid=3 removed (-1), age-unknown current member pid=2 counted (+1) -> HSize=2, brackets sum=1!
        assert cf_hsize.loc[("2011-12", "C1", "HH_A")] == 2
        assert int(cf.loc[("2011-12", "C1", "HH_A"), bracket_cols].sum()) == 1
        assert "M 19-30" not in cf.columns  # both departed 30yo and guest 25yo excluded!

        # HH_B: guest pid=2 excluded, departed blank-age pid=3 excluded -> HSize=1
        assert cf_hsize.loc[("2011-12", "C1", "HH_B")] == 1
        assert int(cf.loc[("2011-12", "C1", "HH_B"), bracket_cols].sum()) == 1

        # HH_C: survives with HSize=1 (log HSize=0.0) and 0 in every age-sex bracket
        assert ("2011-12", "C1", "HH_C") in cf.index
        assert cf_hsize.loc[("2011-12", "C1", "HH_C")] == 1
        assert np.isclose(cf.loc[("2011-12", "C1", "HH_C"), "log HSize"], 0.0)
        assert int(cf.loc[("2011-12", "C1", "HH_C"), bracket_cols].sum()) == 0

        # HH_D: infant exception still keeps Age=0, MonthsSpent=0 current member -> HSize=2
        assert cf_hsize.loc[("2011-12", "C1", "HH_D")] == 2

    def test_count_everyone_wave_excludes_departed_even_without_residence_column(self):
        """On a count-everyone wave (like Nigeria, with no MonthsSpent column),
        current ``roster_to_characteristics`` admits Departed==True rows that carry
        a non-null Age; explicit Departed filtering removes them cleanly.
        """
        roster = _make_synthetic_roster(
            [
                {"t": "2015Q3", "v": "E1", "i": "HH1", "pid": "1", "Sex": "M", "Age": 45.0, "Departed": False},
                {"t": "2015Q3", "v": "E1", "i": "HH1", "pid": "2", "Sex": "F", "Age": 22.0, "Departed": True},
                {"t": "2015Q3", "v": "E1", "i": "HH1", "pid": "3", "Sex": "F", "Age": NA, "Departed": True},
                {"t": "2015Q3", "v": "E1", "i": "HH1", "pid": "4", "Sex": "M", "Age": NA, "Departed": False},
            ]
        )
        base = roster_to_characteristics(roster)
        assert int(np.round(np.exp(base.loc[("2015Q3", "E1", "HH1"), "log HSize"]))) == 2  # pid 1 + departed pid 2
        assert int(base.loc[("2015Q3", "E1", "HH1"), "F 19-30"]) == 1  # departed pid 2 admitted today!

        cf = audit.counterfactual_roster_characteristics(
            roster,
            exclude_departed=True,
            count_age_unknown_members=True,
        )
        assert int(np.round(np.exp(cf.loc[("2015Q3", "E1", "HH1"), "log HSize"]))) == 2  # pid 1 + age-unknown current pid 4
        assert "F 19-30" not in cf.columns  # departed pid 2 removed
        assert int(cf.loc[("2015Q3", "E1", "HH1"), "M 31-50"]) == 1  # current pid 1 kept

    @staticmethod
    def _missing_status_frames():
        """Invented 2018-19 frames: mixed missing codes, a death in ``h2q6``."""
        raw = pd.DataFrame(
            {
                "hhid": ["A", "A", "A", "B", "B", "B"],
                "PID": ["1", "2", "3", "1", "2", "3"],
                "h2q3": [1, 2, 1, 2, 1, 2],
                "h2q5": [12.0, 7.0, 0.0, 12.0, 6.0, NA],
                "h2q6": [NA, 10.0, 10.0, NA, 2.0, NA],
                "h2q7": [1.0, NA, NA, 2.0, NA, 7.0],
                "h2q8": [40.0, NA, NA, 33.0, 21.0, 50.0],
            }
        )
        cat = raw.copy()
        cat["h2q7"] = pd.array(
            ["Present", pd.NA, pd.NA, "Absent", pd.NA, "Left permanently"], dtype="string"
        )
        roster = pd.DataFrame(
            {
                "i": raw["hhid"], "v": "V", "pid": raw["PID"],
                "Sex": ["M", "F", "M", "F", "M", "F"],
                "Age": raw["h2q8"], "MonthsSpent": raw["h2q5"],
            }
        ).set_index(["i", "v", "pid"])
        return raw, cat, roster

    def test_missing_status_is_one_reconciled_group(self):
        """Mixed missing and numeric codes: the NA group is kept, once, in full."""
        raw, cat, roster = self._missing_status_frames()
        res = audit.audit_uganda_wave_frames("2018-19", raw, cat, roster)
        got = {r.status_code: r.total_rows for r in res.status_rows}
        assert got == {1: 1, 2: 1, 7: 1, None: 3}
        assert len(res.status_rows) == 4
        assert sum(r.total_rows for r in res.status_rows) == res.raw_rows == 6
        na = next(r for r in res.status_rows if r.status_code is None)
        assert (na.ms_zero, na.ms_1_to_11, na.pass_res_served, na.admitted_today) == (1, 2, 2, 1)

        # Deaths come from h2q6, not from the missing status alone.
        rec = res.reconciliation
        assert rec["status_missing"] == 3
        assert rec["h2q6_deceased"] == 2
        assert rec["h2q6_deceased_status_missing"] == 2
        assert rec["h2q6_deceased_status_missing_ms_gt_0"] == 1

    def test_status_labels_follow_the_key_not_the_row_order(self):
        raw, cat, roster = self._missing_status_frames()
        want = audit.audit_uganda_wave_frames("2018-19", raw, cat, roster)
        got = audit.audit_uganda_wave_frames("2018-19", raw, cat.iloc[::-1], roster)
        assert got.status_rows == want.status_rows
        with pytest.raises(ValueError, match="labelled read"):
            audit.audit_uganda_wave_frames("2018-19", raw, cat.iloc[1:], roster)

    def test_baseline_parity_is_checked_household_by_household(self):
        """Two households whose errors cancel keep both totals and must still raise."""
        raw, cat, roster = self._missing_status_frames()
        good = pd.DataFrame(
            {"log HSize": np.log([1.0, 2.0])},
            index=pd.MultiIndex.from_tuples([("V", "A"), ("V", "B")], names=["v", "i"]),
        )
        audit.audit_uganda_wave_frames("2018-19", raw, cat, roster, served_wave_hc=good)
        swapped = good.assign(**{"log HSize": np.log([2.0, 1.0])})
        with pytest.raises(AssertionError, match="baseline mismatch"):
            audit.audit_uganda_wave_frames("2018-19", raw, cat, roster, served_wave_hc=swapped)

    def test_counterfactual_refuses_a_frame_of_several_countries(self):
        one = _make_synthetic_roster(
            [{"t": "2011-12", "v": "C1", "i": "HH", "pid": "1", "Sex": "M", "Age": 40.0, "MonthsSpent": 12.0}]
        )
        pooled = pd.concat({"Aland": one, "Bland": one}, names=["country"])
        with pytest.raises(ValueError):
            audit.counterfactual_roster_characteristics(pooled)

    def test_synthetic_uganda_wave_frames_audit_and_reconciliation(self):
        """End-to-end synthetic check of ``audit_uganda_wave_frames`` for 2011-12."""
        raw_df = pd.DataFrame(
            {
                "HHID": ["H1", "H1", "H1", "H2", "H2", "H3"],
                "PID": ["1", "2", "3", "1", "2", "1"],
                "h2q3": [1, 2, 1, 2, 1, 1],
                "h2q5": [12.0, 5.0, 4.0, 12.0, 3.0, 2.0],
                "h2q7": [1.0, 7.0, 7.0, 1.0, 5.0, 7.0],
                "h2q8": [40.0, 25.0, NA, NA, NA, 30.0],
            }
        )
        cat_df = raw_df.copy()
        cat_df["h2q7"] = pd.Series(
            [
                "Usual member present",
                "Left permanently",
                "Left permanently",
                "Usual member present",
                "Guest",
                "Left permanently",
            ]
        )
        served_roster = pd.DataFrame(
            {
                "i": ["H1", "H1", "H1", "H2", "H2", "H3"],
                "v": ["V1", "V1", "V1", "V1", "V1", "V2"],
                "pid": ["1", "2", "3", "1", "2", "1"],
                "Sex": ["M", "F", "M", "F", "M", "M"],
                # pid 3 of H1: stated age blank, served Age 18; H2 pid 1 stayed NA
                "Age": [40.0, 25.0, 18.0, NA, NA, 30.0],
                "MonthsSpent": [12.0, 5.0, 4.0, 12.0, 3.0, 2.0],
            }
        ).set_index(["i", "v", "pid"])

        res = audit.audit_uganda_wave_frames("2011-12", raw_df, cat_df, served_roster)
        rec = res.reconciliation
        assert rec["left_perm_total"] == 3
        assert rec["left_perm_raw_age_present"] == 2
        assert rec["left_perm_raw_age_na_served_age_present"] == 1
        assert rec["left_perm_served_age_present"] == 3
        assert rec["left_perm_admitted_today"] == 3
        assert rec["guest_raw_age_na_ms_gt_0"] == 1
        assert rec["current_members_pass_res_served_age_na"] == 1

        cf = res.counterfactuals["strict_member_1_to_4_plus_ms"]
        # Base served: H1 (3: pid 1,2,3) and H3 (1: pid 1) -> 2 HH, 4 persons
        # Counterfactual: H1 (1: pid 1) and H2 (1: pid 1 age-unknown member); H3 dropped!
        assert cf.base_households == 2
        assert cf.cf_households == 2
        assert cf.households_dropped == 1
        assert cf.households_added == 1
        assert cf.moved_out == 3
        assert cf.moved_in == 1
        assert cf.net_persons == -2


# ---------------------------------------------------------------------------
# Offline source-free corpus static inventory test
# ---------------------------------------------------------------------------


class TestOfflineCorpusRosterSchemaInventory:
    def test_static_corpus_inventory_classifies_all_countries_without_reading_dta(self):
        """Source-free scan over ``countries_root()`` reproduces exact counts."""
        schemas, summary = audit.audit_corpus_roster_schemas()
        assert summary["countries_with_data_scheme"] == 38
        assert summary["countries_declaring_roster"] == 37
        assert summary["countries_supplying_roster_waves"] == 36  # Nepal: data pending
        assert summary["countries_without_roster"] == ("Panama",)
        assert summary["declared_waves"] == 118
        assert summary["undeclared_waves"] == 27
        assert summary["departed_waves"] == (
            ("Benin", "2021-22"),
            ("Burkina_Faso", "2021-22"),
            ("Guinea-Bissau", "2021-22"),
            ("Senegal", "2021-22"),
        )
        assert summary["months_spent_waves"] == 34
        assert summary["months_away_waves"] == 40
        assert summary["weeks_away_waves"] == 3
        assert len(summary["count_everyone_waves"]) == 41
        assert len(summary["count_everyone_countries"]) == 12
        assert "Nigeria" in summary["count_everyone_countries"]
        assert "GhanaAHIES" in summary["count_everyone_countries"]
        # Exact tier-A decode rule check on residence duration: Serbia and Montenegro mesecpri
        assert summary["residence_missing_code_waves"] == (
            ("Serbia and Montenegro", "2002"),
            ("Serbia and Montenegro", "2003"),
        )
        # Partition check: every declared wave is accounted for once
        assert (
            summary["months_spent_waves"]
            + summary["months_away_waves"]
            + summary["weeks_away_waves"]
            + len(summary["count_everyone_waves"])
            == summary["declared_waves"]
        )
        assert len(schemas) == summary["declared_waves"] + summary["undeclared_waves"]


# ---------------------------------------------------------------------------
# Static reachability: no build path folds the audit module in
# ---------------------------------------------------------------------------


class TestZeroCacheHashCoupling:
    def test_audit_module_unimported_and_outside_build_transforms_closures(self):
        """No package module imports the audit and no build closure names it."""
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_household_membership_characteristics_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if target in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected production import(s) of {target}: {importers}"

        # Unpack _BUILD_TRANSFORMS and verify every closure is non-empty and uncoupled.
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            assert target not in name, f"Audit module registered in _BUILD_TRANSFORMS: {name}"
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f"Empty closure parts for {name}"
            assert all(target not in str(p) for p in parts), (
                f"Audit module leaked into _BUILD_TRANSFORMS closure of {name}"
            )

    def test_uganda_roster_and_sample_hashes_are_deterministic_64_hex(self):
        """The hashes repeat within one tree.  This compares no two revisions."""
        uga = Country("Uganda", preload_panel_ids=False)
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for table in ("household_roster", "sample"):
            h1 = uga._table_cache_hash(table, uga.waves)
            h2 = uga._table_cache_hash(table, uga.waves)
            assert hex64.match(h1), f"{table} hash not 64-hex: {h1!r}"
            assert h1 == h2
        for w in audit.UGANDA_WAVES:
            wh1 = uga[w]._input_hash("household_roster")
            wh2 = uga[w]._input_hash("household_roster")
            assert hex64.match(wh1), f"{w}/household_roster hash not 64-hex: {wh1!r}"
            assert wh1 == wh2


# ---------------------------------------------------------------------------
# Held-data L1 verification tests on all 8 Uganda waves (zero household IDs)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def uganda_all_waves_audit():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return audit.audit_uganda_all_waves()


@pytest.mark.requires_s3
class TestGH2215HeldUgandaAllWavesCensus:
    def test_2011_12_exact_reconciliation_pins_contents_and_gh2215_counts(
        self, uganda_all_waves_audit
    ):
        """Pins Uganda 2011-12 exact blank-age, Left-permanently, and Guest counts."""
        res = uganda_all_waves_audit["2011-12"]
        rec = res.reconciliation

        # Matches Uganda/_/CONTENTS.org:9981-9986 exact raw GSEC2 counts
        assert res.raw_rows == 21487
        assert res.served_roster_rows == 21487
        assert res.served_hc_households == 2843
        assert res.served_hc_persons == 17186
        assert rec["raw_age_na_total"] == 3320
        assert rec["raw_age_na_ms_gt_0"] == 1297
        assert rec["raw_age_na_ms_1_to_11"] == 1248
        assert rec["left_perm_raw_age_na_ms_gt_0"] == 1165
        assert rec["guest_raw_age_na_ms_gt_0"] == 81
        assert rec["left_6m_raw_age_na_ms_gt_0"] == 49

        # 1,297 - 76 whose served age is present + 35 U14 = 1,256
        assert rec["served_age_na_pass_res"] == 1256

        # Left permanently: 1,532 raw - 93 U14 = 1,439; + 136 blank stated, served present = 1,575
        assert rec["left_perm_total"] == 4359
        assert rec["left_perm_raw_age_present"] == 1532
        assert rec["left_perm_raw_age_present_served_age_present"] == 1439
        assert rec["left_perm_raw_age_na_served_age_present"] == 136
        assert rec["left_perm_served_age_present"] == 1575

        # GH #2215's exact unmeasured question: non-members WITH non-null age admitted today!
        assert rec["left_perm_admitted_today"] == 836
        assert rec["guest_admitted_today"] == 157
        assert rec["left_6m_admitted_today"] == 66
        assert rec["deceased_admitted_today"] == 0
        assert rec["explicit_nonmembers_admitted_today"] == 1059
        assert rec["current_members_pass_res_served_age_na"] == 2

    def test_all_8_waves_admitted_nonmembers_and_age_unknown_members(
        self, uganda_all_waves_audit
    ):
        """Pins per-wave admitted non-members and genuinely age-unknown current members."""
        expected_2009_to_2019 = {
            # wave: (hc_hh, hc_p, left_perm_adm, guest_adm, left_6m_adm, dec_adm, total_nonmem_adm, cur_mem_age_na)
            "2009-10": (2975, 17607, 0, 0, 3, 0, 3, 8),
            "2010-11": (2685, 16834, 1303, 168, 73, 68, 1612, 5),
            "2011-12": (2843, 17186, 836, 157, 66, 0, 1059, 2),
            "2013-14": (3117, 17361, 0, 0, 0, 0, 0, 4),
            "2015-16": (3305, 15813, 0, 0, 0, 0, 0, 0),
            "2018-19": (3241, 16930, 0, 0, 0, 0, 0, 0),
            "2019-20": (3076, 15759, 0, 0, 0, 0, 0, 0),
        }
        tot_left_perm_adm = 0
        tot_nonmem_adm = 0
        tot_cur_age_na = 0
        for w, (hh, p, lp, g, l6, dec, nonm, cmna) in expected_2009_to_2019.items():
            res = uganda_all_waves_audit[w]
            rec = res.reconciliation
            assert (res.served_hc_households, res.served_hc_persons) == (hh, p), w
            assert rec["left_perm_admitted_today"] == lp, w
            assert rec["guest_admitted_today"] == g, w
            assert rec["left_6m_admitted_today"] == l6, w
            assert rec["deceased_admitted_today"] == dec, w
            assert rec["explicit_nonmembers_admitted_today"] == nonm, w
            assert rec["current_members_pass_res_served_age_na"] == cmna, w
            tot_left_perm_adm += lp
            tot_nonmem_adm += nonm
            tot_cur_age_na += cmna

        assert tot_left_perm_adm == 2139
        assert tot_nonmem_adm == 2674
        assert tot_cur_age_na == 19

        # 2005-06 baseline: h2q3 omitted (only codes 1-4 released), 0 blank ages;
        # Visit-2 stillmbr/mbr2vst records 621 Visit-2 leavers (614 admitted today).
        r05 = uganda_all_waves_audit["2005-06"]
        assert (r05.served_hc_households, r05.served_hc_persons) == (3122, 16703)
        assert r05.reconciliation["raw_age_na_total"] == 0
        assert r05.reconciliation["current_members_pass_res_served_age_na"] == 0
        assert r05.reconciliation["v2_left_total"] == 621
        assert r05.reconciliation["v2_left_admitted_today"] == 614

    def test_all_8_waves_counterfactual_household_and_person_deltas(
        self, uganda_all_waves_audit
    ):
        """Pins exact household and person counterfactual deltas across all 8 waves."""
        # Strict h2q7 in {1..4} + existing MonthsSpent filter + count age-unknown members
        expected_strict = {
            # wave: (base_hh, cf_hh, drop, add, chg, moved_out, moved_in, net)
            "2009-10": (2975, 2975, 0, 0, 8, 7, 8, 1),
            "2010-11": (2685, 2683, 2, 0, 825, 1622, 5, -1617),
            "2011-12": (2843, 2842, 1, 0, 589, 1061, 2, -1059),
            "2013-14": (3117, 3117, 0, 0, 4, 0, 4, 4),
            "2015-16": (3305, 3305, 0, 0, 0, 0, 0, 0),
            "2018-19": (3241, 3241, 0, 0, 0, 0, 0, 0),
            "2019-20": (3076, 3076, 0, 0, 0, 0, 0, 0),
        }
        for w, (bhh, chh, drp, add, chg, mout, min_, net) in expected_strict.items():
            cf = uganda_all_waves_audit[w].counterfactuals["strict_member_1_to_4_plus_ms"]
            assert (
                cf.base_households,
                cf.cf_households,
                cf.households_dropped,
                cf.households_added,
                cf.households_changed,
                cf.moved_out,
                cf.moved_in,
                cf.net_persons,
            ) == (bhh, chh, drp, add, chg, mout, min_, net), w

        # 2018-19: excluding only {5, 6, 7, 10} admits 13 people whom strict 1..4
        # leaves out.  They are the 13 with months recorded, no h2q7 and h2q6 == 10:
        # nobody else without an h2q7 has months, and no current member lacks an age.
        cf18_excl = uganda_all_waves_audit["2018-19"].counterfactuals[
            "exclude_explicit_nonmembers_plus_ms"
        ]
        assert (cf18_excl.moved_out, cf18_excl.moved_in, cf18_excl.net_persons) == (0, 13, 13)
        rec18 = uganda_all_waves_audit["2018-19"].reconciliation
        assert rec18["h2q6_deceased"] == rec18["h2q6_deceased_status_missing"] == 39
        assert rec18["status_missing"] == 2959
        assert rec18["status_missing_ms_gt_0"] == 13
        assert rec18["h2q6_deceased_status_missing_ms_gt_0"] == 13
        assert rec18["current_members_pass_res_served_age_na"] == 0

    def test_status_rows_account_for_every_person_in_every_wave(
        self, uganda_all_waves_audit
    ):
        for w, res in uganda_all_waves_audit.items():
            assert sum(r.total_rows for r in res.status_rows) == res.raw_rows, w
            assert sum(r.admitted_today for r in res.status_rows) == res.served_hc_persons, w
            missing = sum(r.total_rows for r in res.status_rows if r.status_code is None)
            assert missing == res.reconciliation["status_missing"], w

        # 2005-06: Visit-1 baseline moves 0; Visit-2 stillmbr==No removes 614 across 382 HH (15 dropped).
        cf05_v1 = uganda_all_waves_audit["2005-06"].counterfactuals["v1_baseline_plus_age_unknown"]
        cf05_v2 = uganda_all_waves_audit["2005-06"].counterfactuals["v2_still_member_plus_ms"]
        assert (cf05_v1.households_changed, cf05_v1.net_persons) == (0, 0)
        assert (
            cf05_v2.base_households,
            cf05_v2.cf_households,
            cf05_v2.households_dropped,
            cf05_v2.households_changed,
            cf05_v2.moved_out,
            cf05_v2.net_persons,
        ) == (3122, 3107, 15, 382, 614, -614)
