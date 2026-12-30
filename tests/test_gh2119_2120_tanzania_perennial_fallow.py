"""GH #2119 & #2120: Tanzania NPS perennial-crop dates and plot fallow routing.

Two tiers:
1. Offline synthetic unit tests (always run, no microdata):
   - #2119: independent year x month classification for Q3/Q7 (``9999``/``99``,
     valid month paired with ``9999`` year, valid year paired with ``99`` month,
     ``both_years_9999`` vs ``end_year_only_9999`` regimes, ``Q3 == 1900``,
     other sentinel detection), non-mutation of native columns, and served
     ``crop_production`` column-selection isolation.
   - #2120: Q3 ``FALLOW (4) -> Q23`` and ``FOREST (5) -> Q24`` skip routing vs
     true off-route violations (non-fallow Q23 without Q22, ``Q22 == 0`` or
     ``98`` with Q23, fallow missing Q23), 3B continuing-plot rows, non-mutation
     of native Q22/Q23/Q24 fields, and served ``plot_features.Fallow`` isolation.
   - Zero cache-hash coupling proof via AST import scan across Tanzania and
     framework builders, ``_BUILD_TRANSFORMS`` non-registration, and
     deterministic 64-hex hash computation (no hardcoded hashes).
2. Held-data L1 verification tests (``@pytest.mark.requires_s3``):
   - Aggregate counts only (zero household identifiers emitted); pins all
     #2119 and #2120 counts across WB 2252, 2862, and 3455 plus cross-round
     panel linkage ruling out carry-forward.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _tanzania_perennial_fallow_audit as audit
from lsms_library import missing_codes
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.country import Country
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Part A — GH #2119 offline synthetic tests
# ---------------------------------------------------------------------------


class TestGH2119PerennialDatesSynthetic:
    def _synthetic_6a(self) -> pd.DataFrame:
        return pd.DataFrame(
            [
                # 0: ordinary valid dates, positive harvest
                dict(zaocode=71, ag6a_03=2005, ag6a_07_1=2014, ag6a_07_2=3, ag6a_07_3=2014, ag6a_07_4=7, ag6a_09=120.0),
                # 1: both years 9999 & both months 99, qty == 0 (manual p.142 immature trees)
                dict(zaocode=71, ag6a_03=2014, ag6a_07_1=9999, ag6a_07_2=99, ag6a_07_3=9999, ag6a_07_4=99, ag6a_09=0.0),
                # 2: valid start year/month, end 9999/99, qty > 0 (ongoing harvest)
                dict(zaocode=72, ag6a_03=1900, ag6a_07_1=2014, ag6a_07_2=10, ag6a_07_3=9999, ag6a_07_4=99, ag6a_09=45.0),
                # 3: year 9999 paired with valid calendar end month (independent!)
                dict(zaocode=73, ag6a_03=9999, ag6a_07_1=9999, ag6a_07_2=99, ag6a_07_3=9999, ag6a_07_4=1, ag6a_09=0.0),
                # 4: year 9999 paired with missing month
                dict(zaocode=74, ag6a_03=2008, ag6a_07_1=9999, ag6a_07_2=np.nan, ag6a_07_3=9999, ag6a_07_4=np.nan, ag6a_09=0.0),
                # 5: valid calendar year paired with month 99 (independent!)
                dict(zaocode=75, ag6a_03=2000, ag6a_07_1=2014, ag6a_07_2=99, ag6a_07_3=2014, ag6a_07_4=99, ag6a_09=30.0),
                # 6: non-9999/non-99 out-of-range sentinel candidates (9998 / 98)
                dict(zaocode=76, ag6a_03=9998, ag6a_07_1=2013, ag6a_07_2=98, ag6a_07_3=2014, ag6a_07_4=5, ag6a_09=10.0),
                # 7: uncoded blank row (no zaocode)
                dict(zaocode=np.nan, ag6a_03=np.nan, ag6a_07_1=np.nan, ag6a_07_2=np.nan, ag6a_07_3=np.nan, ag6a_07_4=np.nan, ag6a_09=np.nan),
            ]
        )

    def test_independent_year_month_classification_and_non_mutation(self):
        raw = self._synthetic_6a()
        before = raw.copy(deep=True)

        out = audit.classify_perennial_dates(raw, prefix="ag6a", max_year=2015)
        pd.testing.assert_frame_equal(raw, before)
        for col in ("ag6a_03", "ag6a_07_1", "ag6a_07_2", "ag6a_07_3", "ag6a_07_4", "ag6a_09"):
            assert out[col].equals(before[col])

        assert out["q3_status"].tolist() == [
            "valid_year", "valid_year", "valid_year", "sentinel_9999",
            "valid_year", "valid_year", "other_out_of_range", "missing",
        ]
        assert out["start_pair_class"].tolist() == [
            "valid_pair", "year_9999_month_99", "valid_pair", "year_9999_month_99",
            "year_9999_missing_month", "valid_year_month_99", "other", "both_missing",
        ]
        assert out["end_pair_class"].tolist() == [
            "valid_pair", "year_9999_month_99", "year_9999_month_99", "year_9999_valid_month",
            "year_9999_missing_month", "valid_year_month_99", "valid_pair", "both_missing",
        ]
        assert out["q7_period_regime"].tolist() == [
            "no_year_9999", "both_years_9999", "end_year_only_9999", "both_years_9999",
            "both_years_9999", "no_year_9999", "no_year_9999", "no_year_9999",
        ]

        s = audit.summarize_perennial_dates(out, prefix="ag6a")
        assert s["rows"] == 8
        assert s["coded_rows"] == 7
        assert s["q3_9999"] == 1
        assert s["q3_1900"] == 1
        assert s["q7_start_9999"] == 3
        assert s["q7_end_9999"] == 4
        assert s["q7_total_9999"] == 7
        assert s["total_9999"] == 8
        assert s["year_9999_month_99"] == 4
        assert s["year_9999_valid_month"] == 1
        assert s["year_9999_valid_month_start"] == 0
        assert s["year_9999_valid_month_end"] == 1
        assert s["year_9999_missing_month"] == 2
        assert s["valid_year_month_99"] == 2
        assert s["both_years_9999"] == 3
        assert s["both_years_9999_qty_zero"] == 3
        assert s["end_year_only_9999"] == 1
        assert s["end_year_only_9999_qty_pos"] == 1
        assert s["other_year_sentinels"] == {"q3": {9998.0: 1}}
        assert s["other_month_sentinels"] == {"start_month": {98.0: 1}}

    def test_served_crop_production_reads_only_end_month_and_masks_99(self):
        """Confirm crop_production never reads Q3/Q7 years and masks end-month 99."""
        for source in plots.SOURCES[2:]:  # R3, R4-Refresh, R4-Extended
            cols = crops._round_columns(source.round)
            for sec, pfx in (("6A", "ag6a"), ("6B", "ag6b")):
                needed = set(crops._round_columns_needed(source, sec, cols[sec]))
                assert f"{pfx}_07_4" in needed
                assert needed.isdisjoint({f"{pfx}_03", f"{pfx}_07_1", f"{pfx}_07_2", f"{pfx}_07_3"})
                assert cols[sec].month_codes == (99,)

        # End month 99 is masked to NA while valid calendar month beside year 9999 survives.
        synth = pd.DataFrame(
            [
                dict(i="HH_S1", plot_id="P1", _code=71, _corrected=False, ag6a_09=0.0, ag6a_07_4=99, ag6a_05=2),
                dict(i="HH_S1", plot_id="P2", _code=72, _corrected=False, ag6a_09=0.0, ag6a_07_4=1, ag6a_05=2),
            ]
        )
        synth["_code"] = synth["_code"].astype("Int64")
        hrows, rep = crops.harvest_rows(synth, "6A", crops._round_columns(3)["6A"], "2012-13", "synth/6A")
        assert rep["month_masked"] == {"99": 1}
        assert pd.isna(hrows["harvest_month"].iloc[0])
        assert int(hrows["harvest_month"].iloc[1]) == 1

    def test_r3_r4_perennial_files_have_no_missing_code_decode_rules(self):
        """Verify missing_codes.decode leaves R3/R4 6A/6B 9999 and 99 untouched."""
        synth = pd.DataFrame(
            [dict(ag6a_03=9999, ag6a_07_1=9999, ag6a_07_2=99, ag6a_07_3=9999, ag6a_07_4=99)]
        )
        for cat in (2252, 2862, 3455):
            rel = audit.PERENNIAL_RELEASES[cat].sec6a_rel
            decoded, _, reports = missing_codes.decode(synth, "Tanzania", rel)
            assert reports == []
            pd.testing.assert_frame_equal(decoded, synth)

    def test_missing_columns_guard(self):
        with pytest.raises(ValueError, match="missing required columns"):
            audit.classify_perennial_dates(pd.DataFrame({"ag6a_03": [2010]}), prefix="ag6a")


# ---------------------------------------------------------------------------
# Part B — GH #2120 offline synthetic tests
# ---------------------------------------------------------------------------


class TestGH2120FallowRoutingSynthetic:
    def _synthetic_3a(self) -> pd.DataFrame:
        return pd.DataFrame(
            [
                # 0: cultivated, never fallow (Q22=0 -> Q24)
                dict(y3_hhid="HH_S1", plotnum="M1", ag3a_03=1, ag3a_22=0, ag3a_23=np.nan, ag3a_24=500000.0),
                # 1: cultivated, don't know last fallow year (Q22=98 -> Q24)
                dict(y3_hhid="HH_S1", plotnum="M2", ag3a_03=1, ag3a_22=98, ag3a_23=np.nan, ag3a_24=400000.0),
                # 2: cultivated, valid last fallow year + duration
                dict(y3_hhid="HH_S1", plotnum="M3", ag3a_03=1, ag3a_22=2010, ag3a_23=2, ag3a_24=300000.0),
                # 3: CURRENTLY FALLOW (Q3=4 -> Q23): intended skip of Q22, positive Q23
                dict(y3_hhid="HH_S2", plotnum="M1", ag3a_03=4, ag3a_22=np.nan, ag3a_23=3, ag3a_24=250000.0),
                # 4: CURRENTLY FALLOW (Q3=4 -> Q23): intended skip of Q22, zero Q23
                dict(y3_hhid="HH_S2", plotnum="M2", ag3a_03=4, ag3a_22=np.nan, ag3a_23=0, ag3a_24=200000.0),
                # 5: CURRENTLY FALLOW (Q3=4 -> Q23): missing Q23 anomaly
                dict(y3_hhid="HH_S2", plotnum="M3", ag3a_03=4, ag3a_22=np.nan, ag3a_23=np.nan, ag3a_24=150000.0),
                # 6: FOREST (Q3=5 -> Q24): intended skip of Q22 and Q23
                dict(y3_hhid="HH_S3", plotnum="M1", ag3a_03=5, ag3a_22=np.nan, ag3a_23=np.nan, ag3a_24=100000.0),
                # 7: OFF-ROUTE: cultivated with missing Q22 and positive Q23
                dict(y3_hhid="HH_S3", plotnum="M2", ag3a_03=1, ag3a_22=np.nan, ag3a_23=1, ag3a_24=25000.0),
                # 8: OFF-ROUTE: cultivated with Q22=0 (never) and positive Q23
                dict(y3_hhid="HH_S3", plotnum="M3", ag3a_03=1, ag3a_22=0, ag3a_23=1, ag3a_24=500000.0),
                # 9: OFF-ROUTE: cultivated with Q22=98 (dk) and positive Q23
                dict(y3_hhid="HH_S3", plotnum="M4", ag3a_03=1, ag3a_22=98, ag3a_23=2, ag3a_24=100000.0),
                # 10: incomplete plot key (blank plotnum) — excluded from complete plot denominator
                dict(y3_hhid="HH_S4", plotnum="", ag3a_03=np.nan, ag3a_22=np.nan, ag3a_23=np.nan, ag3a_24=np.nan),
            ]
        )

    def test_q3_fallow_skip_vs_off_route_classification_and_non_mutation(self):
        raw = self._synthetic_3a()
        before = raw.copy(deep=True)

        out = audit.classify_fallow_routing(raw, household_col="y3_hhid", plot_col="plotnum", prefix="ag3a")
        pd.testing.assert_frame_equal(raw, before)
        for col in ("ag3a_03", "ag3a_22", "ag3a_23", "ag3a_24"):
            assert out[col].equals(before[col])

        assert out["routing_class"].tolist() == [
            "non_fallow_consistent_never",
            "non_fallow_consistent_unknown",
            "non_fallow_consistent_year_with_q23",
            "current_fallow_q3_skip_q23_positive",
            "current_fallow_q3_skip_q23_zero",
            "current_fallow_missing_q23",
            "forest_q3_skip",
            "off_route_non_fallow_q23_without_q22",
            "off_route_q22_never_with_q23",
            "off_route_q22_unknown_with_q23",
            "incomplete_key",
        ]

        s = audit.summarize_fallow_routing(out, prefix="ag3a")
        assert s["raw_rows"] == 11
        assert s["complete_plots"] == 10
        assert s["q23_reported"] == 6
        assert s["q23_without_q22"] == 3
        assert s["q23_positive_without_q22"] == 2
        assert s["q23_zero_without_q22"] == 1
        assert s["q23_without_q22_current_fallow_use4"] == 2
        assert s["q23_without_q22_non_fallow"] == 1
        assert s["q22_zero_with_positive_q23"] == 1
        assert s["q22_98_with_q23"] == 1
        assert s["current_fallow_plots"] == 3
        assert s["current_fallow_missing_q23"] == 1
        assert s["forest_plots_skipped"] == 1
        assert s["q24_reported"] == 10
        assert s["q24_without_q23"] == 4

    def test_3b_continuing_plots_classified_as_not_asked(self):
        raw = pd.DataFrame(
            [
                dict(y4_hhid="HH_S1", plotnum="M1", ag3b_03=np.nan, ag3b_22=np.nan, ag3b_23=np.nan, ag3b_24=np.nan),
                dict(y4_hhid="HH_S1", plotnum="V1", ag3b_03=1, ag3b_22=2013, ag3b_23=1, ag3b_24=100000.0),
            ]
        )
        out = audit.classify_fallow_routing(raw, household_col="y4_hhid", plot_col="plotnum", prefix="ag3b")
        assert out["routing_class"].tolist() == [
            "not_asked_continuing_plot",
            "non_fallow_consistent_year_with_q23",
        ]

    def test_served_plot_features_fallow_reads_only_use_code_4(self):
        """Confirm plot_features.Fallow derives solely from ag3a_03 == 4, never Q22/Q23."""
        for source in plots.SOURCES[2:]:  # R3, R4-Refresh, R4-Extended
            for detail in (source.detail3a, source.detail3b):
                used_vars = {var for _, var in detail}
                assert used_vars.isdisjoint({"ag3a_22", "ag3a_23", "ag3a_24", "ag3b_22", "ag3b_23", "ag3b_24"})

        codes = plots.plot_codes()
        frame = pd.DataFrame(
            [
                dict(ag3a_03=4, ag3a_10=np.nan, ag3a_15=np.nan, ag3a_18=np.nan, ag3a_25=1, ag3a_28=11, ag3a_22=np.nan, ag3a_23=3),
                dict(ag3a_03=1, ag3a_10=1, ag3a_15=2, ag3a_18=2, ag3a_25=1, ag3a_28=11, ag3a_22=2011, ag3a_23=2),
                dict(ag3a_03=5, ag3a_10=np.nan, ag3a_15=np.nan, ag3a_18=np.nan, ag3a_25=1, ag3a_28=11, ag3a_22=np.nan, ag3a_23=np.nan),
            ]
        )
        attrs = plots.plot_attributes(frame, plots.SOURCES[2].detail3a, plots.SOURCES[2].coding, codes)
        assert attrs["Fallow"].tolist() == [True, False, False]

    def test_missing_columns_guard(self):
        with pytest.raises(ValueError, match="missing required columns"):
            audit.classify_fallow_routing(pd.DataFrame({"y3_hhid": ["HH_S1"]}), prefix="ag3a")


# ---------------------------------------------------------------------------
# Zero cache-hash coupling proof (AST + _BUILD_TRANSFORMS + deterministic hash)
# ---------------------------------------------------------------------------


class TestZeroCacheHashCoupling:
    def test_audit_module_is_unimported_by_all_builders_and_unregistered(self):
        """AST scan: no production module in lsms_library imports the audit module."""
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_tanzania_perennial_fallow_audit"
        importers = []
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

        # Confirm zero entries in _BUILD_TRANSFORMS come from the audit module.
        registered = [
            qn for qn in _build_registry._BUILD_TRANSFORMS
            if target in qn
        ]
        assert registered == []

    def test_tanzania_table_cache_hashes_are_deterministic_64_hex(self):
        """Deterministic 64-hex hash computation without hardcoding hash strings."""
        tz = Country("Tanzania", preload_panel_ids=False)
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for table in ("crop_production", "plot_features"):
            h1 = tz._table_cache_hash(table, tz.waves)
            h2 = tz._table_cache_hash(table, tz.waves)
            assert hex64.match(h1), f"{table} hash not 64-hex: {h1!r}"
            assert h1 == h2
        for wave_name in ("2012-13", "2014-15"):
            w = tz[wave_name]
            for table in ("crop_production", "plot_features"):
                wh1 = w._input_hash(table)
                wh2 = w._input_hash(table)
                assert hex64.match(wh1), f"{wave_name}/{table} hash not 64-hex: {wh1!r}"
                assert wh1 == wh2


# ---------------------------------------------------------------------------
# Held-data L1 verification tests (aggregate counts only, zero household IDs)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
class TestGH2119HeldTanzaniaPerennialDates:
    def test_exact_9999_and_99_counts_across_r3_r4_refresh_and_extended(self):
        res = audit.audit_perennial_dates(catalogs=(2252, 2862, 3455))
        by_sec = res["by_section"]
        by_cat = res["by_catalog"]
        comb = res["r3_r4_refresh_combined"]

        # Exact per-release 9999 totals
        assert by_cat[2252]["total_9999"] == 6887
        assert by_cat[2862]["total_9999"] == 3692
        assert by_cat[3455]["total_9999"] == 1088

        # Per-section breakdown (6A / 6B)
        assert (by_sec[(2252, "6A")]["q3_9999"], by_sec[(2252, "6B")]["q3_9999"]) == (5, 14)
        assert (by_sec[(2252, "6A")]["q7_start_9999"], by_sec[(2252, "6B")]["q7_start_9999"]) == (1270, 1856)
        assert (by_sec[(2252, "6A")]["q7_end_9999"], by_sec[(2252, "6B")]["q7_end_9999"]) == (1561, 2181)

        assert (by_sec[(2862, "6A")]["q3_9999"], by_sec[(2862, "6B")]["q3_9999"]) == (10, 2)
        assert (by_sec[(2862, "6A")]["q7_start_9999"], by_sec[(2862, "6B")]["q7_start_9999"]) == (670, 992)
        assert (by_sec[(2862, "6A")]["q7_end_9999"], by_sec[(2862, "6B")]["q7_end_9999"]) == (834, 1184)

        assert (by_sec[(3455, "6A")]["q3_9999"], by_sec[(3455, "6B")]["q3_9999"]) == (0, 3)
        assert (by_sec[(3455, "6A")]["q7_start_9999"], by_sec[(3455, "6B")]["q7_start_9999"]) == (204, 306)
        assert (by_sec[(3455, "6A")]["q7_end_9999"], by_sec[(3455, "6B")]["q7_end_9999"]) == (235, 340)

        # Combined R3 + R4 Refresh (#2119 headline counts)
        assert comb["total_9999"] == 10579
        assert comb["q3_9999"] == 31
        assert comb["q7_total_9999"] == 10548
        assert comb["year_9999_month_99"] == 10534
        assert comb["year_9999_valid_month"] == 6
        assert comb["year_9999_valid_month_start"] == 1
        assert comb["year_9999_valid_month_end"] == 5
        assert comb["year_9999_missing_month"] == 8
        assert comb["year_9999_other_month"] == 0
        assert comb["valid_year_month_99"] == 188
        assert comb["valid_year_month_99_start"] == 81
        assert comb["valid_year_month_99_end"] == 107
        assert comb["missing_year_month_99"] == 0
        assert comb["other_year_month_99"] == 0

        # Extended (WB 3455) independent pairing counts
        ext = by_cat[3455]
        assert ext["q3_9999"] == 3
        assert ext["q7_total_9999"] == 1085
        assert ext["year_9999_month_99"] == 1079
        assert ext["year_9999_valid_month"] == 4
        assert ext["year_9999_missing_month"] == 2
        assert ext["valid_year_month_99"] == 19

        # Zero non-9999 / non-99 out-of-range sentinel codes across all 3 releases
        assert comb["has_other_year_sentinels"] is False
        assert comb["has_other_month_sentinels"] is False
        assert ext["has_other_year_sentinels"] is False
        assert ext["has_other_month_sentinels"] is False

        # Documentary Q7 regimes: immature/non-bearing (both 9999, ~99.6% qty == 0)
        # vs ongoing/uncompleted harvest (end-only 9999, ~99.2% qty > 0)
        assert comb["both_years_9999"] == 4786
        assert comb["both_years_9999_qty_zero"] == 4766
        assert comb["end_year_only_9999"] == 974
        assert comb["end_year_only_9999_qty_pos"] == 966
        assert comb["start_year_only_9999"] == 2

        # UPD contains no agriculture modules (6A/6B absent from UPD)
        upd_files = sorted((countries_root() / "Tanzania/2008-15/Data").glob("upd*.dvc"))
        assert upd_files and all("_ag" not in p.name.lower() for p in upd_files)


@pytest.mark.requires_s3
class TestGH2120HeldTanzaniaFallowRouting:
    def test_exact_3a_and_3b_fallow_counts_and_q3_skip_mechanism(self):
        res = audit.audit_fallow_routing(catalogs=(2252, 2862, 3455))
        by_sec = res["by_section"]

        # 2012-13 (WB 2252) 3A
        r3 = by_sec[(2252, "3A")]
        assert r3["complete_plots"] == 7447
        assert r3["q23_reported"] == 1084
        assert r3["q23_without_q22"] == 780
        assert r3["q23_positive_without_q22"] == 778
        assert r3["q23_zero_without_q22"] == 2
        assert r3["q22_zero_with_positive_q23"] == 1
        assert r3["q22_98_with_q23"] == 0
        assert r3["q24_reported"] == 7441
        assert r3["q24_without_q23"] == 6357
        # Q3 == 4 (FALLOW -> Q23) explains 779 of 780!
        assert r3["q23_without_q22_current_fallow_use4"] == 779
        assert r3["q23_without_q22_non_fallow"] == 1
        assert r3["current_fallow_plots"] == 779
        assert r3["current_fallow_missing_q23"] == 0
        assert r3["forest_plots_skipped"] == 114

        # 2014-15 Refresh (WB 2862) 3A
        ref = by_sec[(2862, "3A")]
        assert ref["complete_plots"] == 4275
        assert ref["q23_reported"] == 341
        assert ref["q23_without_q22"] == 203
        assert ref["q23_positive_without_q22"] == 203
        assert ref["q23_zero_without_q22"] == 0
        assert ref["q22_zero_with_positive_q23"] == 0
        assert ref["q22_98_with_q23"] == 0
        assert ref["q24_reported"] == 4274
        assert ref["q24_without_q23"] == 3933
        # Q3 == 4 (FALLOW -> Q23) explains 203 of 203 (100%)!
        assert ref["q23_without_q22_current_fallow_use4"] == 203
        assert ref["q23_without_q22_non_fallow"] == 0
        assert ref["current_fallow_plots"] == 204
        assert ref["current_fallow_missing_q23"] == 1
        assert ref["forest_plots_skipped"] == 44

        # 2014-15 Extended (WB 3455) 3A
        ext = by_sec[(3455, "3A")]
        assert ext["complete_plots"] == 1359
        assert ext["q23_reported"] == 152
        assert ext["q23_without_q22"] == 114
        assert ext["q23_positive_without_q22"] == 113
        assert ext["q23_zero_without_q22"] == 1
        assert ext["q22_zero_with_positive_q23"] == 0
        assert ext["q22_98_with_q23"] == 0
        assert ext["q24_reported"] == 1359
        assert ext["q24_without_q23"] == 1207
        # Q3 == 4 (FALLOW -> Q23) explains 114 of 114 (100%)!
        assert ext["q23_without_q22_current_fallow_use4"] == 114
        assert ext["q23_without_q22_non_fallow"] == 0
        assert ext["current_fallow_plots"] == 114
        assert ext["current_fallow_missing_q23"] == 0
        assert ext["forest_plots_skipped"] == 10

        # Section 3B across all 3 releases: 5 / 1 / 0 Q23 answers, 0 without Q22
        assert (by_sec[(2252, "3B")]["q23_reported"], by_sec[(2252, "3B")]["q23_without_q22"]) == (5, 0)
        assert (by_sec[(2862, "3B")]["q23_reported"], by_sec[(2862, "3B")]["q23_without_q22"]) == (1, 0)
        assert (by_sec[(3455, "3B")]["q23_reported"], by_sec[(3455, "3B")]["q23_without_q22"]) == (0, 0)

    def test_cross_round_panel_links_rule_out_carry_forward(self):
        links = audit.audit_cross_round_fallow_links()
        r23 = links["r2_to_r3"]
        r34 = links["r3_to_r4_ext"]

        # Most linked Q23-without-Q22 plots were cultivated (not fallow) in the prior round.
        assert r23["q23_without_q22_total"] == 780
        assert r23["linked_to_prior_3a"] == 517
        assert r23["prior_use_cultivated_1"] == 331
        assert r23["prior_use_fallow_4"] == 143
        assert r23["prior_duration_reported"] == 190

        assert r34["q23_without_q22_total"] == 114
        assert r34["linked_to_prior_3a"] == 84
        assert r34["prior_use_cultivated_1"] == 52
        assert r34["prior_use_fallow_4"] == 22
        assert r34["prior_duration_reported"] == 24
