"""GH #1977: can same-crop yields (or any GPS-free classifier) choose a reading of
Malawi's code 2 / code 3 plot areas?  Measurement only.

Two tiers, as in ``test_gh1977_malawi_plot_area_units.py``:
1. Offline synthetic tests of the frozen rule, the bars and the classifiers.
2. Held-data pins (``@pytest.mark.requires_s3``) of the headline results.
"""
from __future__ import annotations

import ast
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _malawi_plot_area_yield_test as yt

A2H = yt.ACRES_TO_HECTARES


# ---------------------------------------------------------------------------
# Synthetic world: reference yield 1,000 kg/ha on code 1 plots, scale chosen
# ---------------------------------------------------------------------------

def _world(scale=0.3, n_ref=400, seed=0, n_test=60):
    rng = np.random.default_rng(seed)
    plots, crops = [], []
    for k in range(n_ref):
        gps = float(rng.uniform(0.3, 3.0))
        t = "2010-11" if k % 2 else "2013-14"
        plots.append(dict(t=t, i=f"r{k}", plot_id="1", file_label=f"{t} X", region=1.0 + k % 3,
                          district_name=f"D{k % 6}", ea=f"ea{k % 40}", enum_key=f"{t} X::e{k % 10}",
                          unit=1.0, est=gps, gps_acres=gps, gps_pos=True, gps_usable=True,
                          est_ha_served=gps * A2H, served_area_ha=gps * A2H))
        crops.append(dict(t=t, i=f"r{k}", plot_id="1", j="Maize",
                          kg=1000.0 * gps * A2H * math.exp(rng.normal(0, scale)), direct=True))
    for k in range(n_test):
        gps = float(rng.uniform(0.3, 3.0))
        t = "2010-11" if k % 2 else "2013-14"
        acres = (k // 2) % 2 == 0                # half miskeyed acres, half true hectares
        est = gps if acres else gps * A2H
        has_gps = k % 6 != 5
        plots.append(dict(t=t, i=f"h{k}", plot_id="1", file_label=f"{t} X", region=1.0 + k % 3,
                          district_name=f"D{k % 6}", ea=f"tea{k}", enum_key=f"{t} X::e{k % 7}",
                          unit=2.0, est=est, gps_acres=gps if has_gps else np.nan, gps_pos=has_gps,
                          gps_usable=has_gps, est_ha_served=est,
                          served_area_ha=gps * A2H if has_gps else est))
        crops.append(dict(t=t, i=f"h{k}", plot_id="1", j="Maize",
                          kg=1000.0 * gps * A2H * math.exp(rng.normal(0, scale)), direct=True))
    return pd.DataFrame(plots), pd.DataFrame(crops)


class TestFrozenConstantsAndCandidates:
    def test_pre_registered_constants(self):
        assert yt.DECISIVE_MARGIN == 2.0
        assert yt.MIN_CELL == 30
        assert yt.MAD_SCALE == 1.4826
        assert (yt.BAR_DECISIVE_ACCURACY, yt.BAR_WILSON_LOWER, yt.BAR_SHARE_DECISIVE) == (0.85, 0.80, 0.50)
        assert (yt.BAR_CODE2_GAIN, yt.BAR_CODE3_WITHIN2) == (0.05, 0.60)
        assert (yt.BAR_COMPONENT_FLOOR, yt.BAR_COMPONENT_MIN_DECISIVE) == (0.70, 30)
        assert (yt.CLASSIFY_THRESHOLD, yt.BAR_CLASSIFIER_ACCURACY, yt.BAR_CLASSIFIER_COVERAGE) == (0.85, 0.85, 0.50)
        assert yt.ABSTAIN_THRESHOLDS == (0.7, 0.8, 0.85, 0.9)
        assert yt.SIZE_PATTERN_CUT == 1.0
        assert yt.HA_ACRE_LOG_GAP == pytest.approx(0.9046, abs=1e-4)
        assert yt.PACE_M == pytest.approx(0.6362, abs=1e-4)
        doc = yt.__doc__
        for phrase in ("at least 2.0", "1.4826 × MAD", "Wilson 95% lower bound ≥ 80%",
                       "by ≥ 5 percentage points", "overall share within a factor of two ≥ 60%",
                       "≥ 30 decisive plots", "accuracy among classified ≥ 85% with ≥ 50% coverage"):
            assert phrase in " ".join(doc.split())

    def test_candidates_in_frozen_order(self):
        c2 = yt.candidate_areas(2, 2.0)
        assert list(c2) == ["hectares", "acres"]
        assert float(c2["acres"]) == pytest.approx(2.0 * 0.404686)
        c3 = yt.candidate_areas(3, 20.0)
        assert list(c3) == ["literal_m2", "square_side_m", "perimeter_4s", "semi_perimeter_2s",
                            "square_side_yd"]
        assert float(c3["literal_m2"]) == pytest.approx(0.002)
        assert float(c3["square_side_m"]) == pytest.approx(0.04)
        assert float(c3["perimeter_4s"]) == pytest.approx(0.0025)
        assert float(c3["semi_perimeter_2s"]) == pytest.approx(0.01)
        assert float(c3["square_side_yd"]) == pytest.approx(0.04 * 0.9144 ** 2)
        assert list(yt.candidate_areas(3, 1.0, "code3_merged"))[-1] == "semi_perimeter_2s"
        assert list(yt.candidate_areas(3, 1.0, "code3_two_readings")) == ["literal_m2", "square_side_m"]
        # the (ii)/(v) gap that makes the code 3 bar ill-posed as written
        assert 2 * math.log(yt.YARD_M) == pytest.approx(-0.179, abs=1e-3)

    def test_wilson_lower(self):
        assert yt.wilson_lower(90, 100) == pytest.approx(0.8256, abs=1e-4)
        assert yt.wilson_lower(0, 10) == pytest.approx(0.0, abs=1e-12)
        assert math.isnan(yt.wilson_lower(0, 0))


class TestReferenceCells:
    def _ref(self):
        rows = []
        for k in range(40):   # crop A, wave w1, region 1: 40 plots, 10 of them in ea 'x'
            rows.append(dict(j="A", t="w1", region=1.0, i=f"a{k}", ea="x" if k < 10 else f"e{k}",
                             ly=float(k)))
        for k in range(25):   # crop A, wave w1, region 2
            rows.append(dict(j="A", t="w1", region=2.0, i=f"b{k}", ea=f"f{k}", ly=100.0 + k))
        for k in range(20):   # crop B: 20 plots only
            rows.append(dict(j="B", t="w1", region=1.0, i=f"c{k}", ea=f"g{k}", ly=5.0))
        for k in range(35):   # crop C: zero spread everywhere
            rows.append(dict(j="C", t="w1", region=1.0, i=f"d{k}", ea=f"h{k}", ly=7.0))
        return yt.Reference(pd.DataFrame(rows))

    def test_region_cell_then_exclusion_forces_widening(self):
        ref = self._ref()
        med, sc, level, n = ref.stats("A", "w1", 1.0, "nobody", "nowhere")
        assert (level, n) == ("crop_wave_region", 40)
        assert med == pytest.approx(19.5)
        assert sc == pytest.approx(1.4826 * 10.0)
        # the plot's own EA holds 10 of the 40: the floor applies AFTER removal (30 left)
        _, _, level, n = ref.stats("A", "w1", 1.0, "nobody", "x")
        assert (level, n) == ("crop_wave_region", 30)
        # and the own household on top leaves 29 -> widen to crop x wave (29 + 25)
        _, _, level, n = ref.stats("A", "w1", 1.0, "a10", "x")
        assert (level, n) == ("crop_wave", 54)
        # region 2 holds 25 -> widens; another wave has nothing -> crop level
        assert ref.stats("A", "w1", 2.0, "q", "q")[2] == "crop_wave"
        assert ref.stats("A", "w9", 1.0, "q", "q")[2:] == ("crop", 65)
        assert ref.stats("A", "w1", float("nan"), "q", "q")[2] == "crop_wave"

    def test_thin_crop_zero_scale_and_unknown_crop_are_unusable(self):
        ref = self._ref()
        assert ref.stats("B", "w1", 1.0, "q", "q")[2] is None
        assert ref.stats("C", "w1", 1.0, "q", "q")[2] is None   # MAD == 0 at every level
        assert ref.stats("Z", "w1", 1.0, "q", "q")[2] is None


class TestRuleSynthetic:
    def _one(self, kgs, est, unit=2, median=math.log(1000.0), scale=0.3):
        tp = pd.DataFrame([dict(t="w", i="h", plot_id="1", unit=float(unit), est=est)])
        pc = pd.DataFrame([dict(t="w", i="h", plot_id="1", j=f"c{k}", kg=kg, ref_median=median,
                                ref_scale=scale, ref_level="crop_wave_region", ref_n=50)
                           for k, kg in enumerate(kgs)])
        return yt.choose(tp, pc).iloc[0]

    def test_miskeyed_acres_plot_is_chosen_and_decisive(self):
        # 1 acre recorded as "1 hectare"; harvest is what 0.4047 ha gives at the reference
        r = self._one([1000.0 * A2H], 1.0)
        assert r["choice"] == "acres"
        assert r["S_acres"] == pytest.approx(0.0, abs=1e-12)
        assert r["S_hectares"] == pytest.approx((yt.HA_ACRE_LOG_GAP / 0.3) ** 2)
        assert r["margin"] == pytest.approx(9.093, abs=1e-3) and bool(r["decisive"])

    def test_wide_cell_is_not_decisive_and_more_crops_add(self):
        r = self._one([1000.0 * A2H], 1.0, scale=1.0)
        assert r["choice"] == "acres" and r["margin"] == pytest.approx(0.8183, abs=1e-3)
        assert not bool(r["decisive"])
        r3 = self._one([1000.0 * A2H] * 3, 1.0, scale=1.0)
        assert r3["margin"] == pytest.approx(3 * 0.8183, abs=3e-3) and bool(r3["decisive"])
        assert r3["n_crops_used"] == 3

    def test_tie_goes_to_first_candidate_with_zero_margin(self):
        mid = math.exp(math.log(1000.0) - yt.HA_ACRE_LOG_GAP / 2.0) / 1.0  # halfway in logs
        r = self._one([mid / A2H * A2H], 1.0)
        assert r["choice"] == "hectares"
        assert r["margin"] == pytest.approx(0.0, abs=1e-9) and not bool(r["decisive"])

    def test_no_usable_crop_gets_no_choice(self):
        tp = pd.DataFrame([dict(t="w", i="h", plot_id="1", unit=2.0, est=1.0)])
        pc = pd.DataFrame([dict(t="w", i="h", plot_id="1", j="c", kg=5.0, ref_median=np.nan,
                                ref_scale=np.nan, ref_level=None, ref_n=0)])
        r = yt.choose(tp, pc).iloc[0]
        assert pd.isna(r["choice"]) and not bool(r["decisive"]) and r["n_crops_used"] == 0
        assert r["n_crops"] == 1

    def test_code3_square_versus_yards_can_rarely_be_decisive(self):
        # a 20 m side plot (0.04 ha) reported as "20", harvest exactly at the reference
        r = self._one([1000.0 * 0.04], 20.0, unit=3, scale=0.3)
        assert r["choice"] == "square_side_m"
        assert r["margin"] == pytest.approx((0.179 / 0.3) ** 2, abs=2e-3)   # 0.356 < 2.0
        assert not bool(r["decisive"])
        tp = pd.DataFrame([dict(t="w", i="h", plot_id="1", unit=3.0, est=20.0)])
        pc = pd.DataFrame([dict(t="w", i="h", plot_id="1", j="c", kg=40.0, ref_median=math.log(1000.0),
                                ref_scale=0.3, ref_level="crop", ref_n=50)])
        merged = yt.choose(tp, pc, "code3_merged").iloc[0]
        assert merged["choice"] == "square_side_m" and bool(merged["decisive"])


class TestEndToEndSynthetic:
    def test_tight_yields_recover_the_reading_and_meet_the_code2_bar(self):
        plots, crops = _world(scale=0.25, n_test=240, seed=1)
        arm = yt.run_arm(plots, crops)
        s2 = arm["code2"]["summary"]
        assert s2["n_test_plots"] == 200 and s2["n_gps_positive_est_positive"] == 200
        assert s2["truth_counts"] == {"acres": 100, "hectares": 100}
        assert s2["pooled"]["accuracy_decisive"] > 0.95
        assert s2["pooled"]["share_decisive"] > 0.5
        assert s2["pooled"]["baselines"]["labelled"]["share_within_2x"] == pytest.approx(0.5)
        assert s2["bar"]["decisive_accuracy_ge_85"] and s2["bar"]["share_decisive_ge_50"]
        assert s2["bar"]["gain_ge_5pp"]
        assert arm["code2"]["summary"]["spread"]["scale_median"] == pytest.approx(0.25, abs=0.08)
        # own household / EA never enter the reference of a code 2 plot (code 1 only)
        assert set(arm["reference"].frame["i"].str[0]) == {"r"}

    def test_wide_yields_fail_the_bar(self):
        plots, crops = _world(scale=1.2, n_test=240, seed=2)
        s2 = yt.run_arm(plots, crops)["code2"]["summary"]
        assert s2["pooled"]["share_decisive"] < 0.5
        assert not s2["bar"]["met"]

    def test_bar_logic_on_constructed_metrics(self):
        def comp(acc, nd):
            return {"accuracy_decisive": acc, "n_decisive": nd}

        pooled = {"accuracy_decisive": 0.9, "wilson_lower_decisive": 0.86, "share_decisive": 0.6,
                  "rule": {"share_within_2x": 0.70},
                  "baselines": {b: {"share_within_2x": 0.60} for b in yt.BASELINES + ("size_alt",)}}
        res = {"pooled": pooled, "by_component": {"a": comp(0.9, 40), "b": comp(0.5, 10)}}
        assert yt.evaluate_bar(res, 2)["met"]
        res["by_component"]["b"] = comp(0.69, 30)
        bar = yt.evaluate_bar(res, 2)
        assert not bar["no_component_below_70"] and not bar["met"]
        res["by_component"]["b"] = comp(0.9, 30)
        pooled["baselines"]["enum_loo"] = {"share_within_2x": 0.66}
        bar = yt.evaluate_bar(res, 2)
        assert bar["gain_over_best_baseline"] == pytest.approx(0.04) and not bar["met"]
        res3 = {"pooled": {"rule": {"share_within_2x": 0.59}},
                "among_any_within_2x": {"accuracy_decisive": 0.9, "wilson_lower_decisive": 0.85,
                                        "share_decisive": 0.55},
                "among_any_within_2x_by_component": {"a": comp(0.9, 40)}}
        bar3 = yt.evaluate_bar(res3, 3)
        assert not bar3["overall_within_2x_ge_60"] and not bar3["met"]

    def test_classifiers_run_and_tight_yields_help(self):
        plots, crops = _world(scale=0.25, n_test=240, seed=3)
        ref = yt.build_reference(plots, crops)
        tot = crops.groupby(["t", "i", "plot_id"])["kg"].sum()
        c = yt.run_classifiers(plots, crops, ref, 2, tot)
        assert c["n"] == 200 and c["class_counts"] == {"hectares": 100, "acres": 100}
        assert set(c["n_folds"]) == {"leave_one_component_out", "leave_one_district_out"}
        assert set(c["models"]) == {"cut", "tree|number", "tree|context", "tree|context_enum",
                                    "tree|all", "logit|number", "logit|context",
                                    "logit|context_enum", "logit|all", "yield_rule"}
        for scheme in yt.SCHEMES:
            assert c["models"]["logit|all"]["schemes"][scheme]["accuracy"] > 0.9
            acc_all = c["models"]["tree|all"]["schemes"][scheme]["accuracy"]
            acc_ctx = c["models"]["tree|context"]["schemes"][scheme]["accuracy"]
            assert acc_all > 0.9 and acc_all > acc_ctx
        assert c["models"]["yield_rule"]["schemes"]["leave_one_component_out"]["abstain"]["0.85"]["accuracy"] > 0.95
        assert c["best"]["name"] in yt.BEST_CANDIDATES
        assert c["without_gps"]["n"] == 40
        assert c["without_gps"]["n_classified"] + c["without_gps"]["n_abstained"] == 40
        assert not any(col.startswith("gps") for cols in c["feature_sets"].values() for col in cols)


class TestSquareReadingSynthetic:
    def _c3(self, kind, n=300, seed=0):
        rng = np.random.default_rng(seed)
        m2 = np.exp(rng.uniform(math.log(100), math.log(8000), n))
        est = np.sqrt(m2) if kind == "side" else m2
        return pd.DataFrame({"est": est, "gps_m2": m2, "t": np.where(np.arange(n) % 2, "w1", "w2"),
                             "file_label": np.where(np.arange(n) % 2, "w1 X", "w2 X"),
                             "enum_key": [f"e{k % 12}" for k in range(n)],
                             "district_name": [f"D{k % 4}" for k in range(n)]})

    def test_sides_give_slope_two_and_literal_gives_slope_one(self):
        side = yt.square_reading_analysis(self._c3("side"), bootstrap=False)
        assert side["hypothesis"] == "(ii) square_side_m"
        assert side["pooled"]["squared"]["median"] == pytest.approx(1.0)
        assert side["pooled"]["squared"]["share_within_1_25x"] == pytest.approx(1.0)
        assert side["pooled"]["share_squared_nearer"] == pytest.approx(1.0)
        assert side["elasticity"]["pooled"]["ols"]["slope"] == pytest.approx(2.0)
        assert side["elasticity"]["pooled"]["lad"]["slope"] == pytest.approx(2.0, abs=1e-3)
        assert side["elasticity"]["pooled"]["rma_slope"] == pytest.approx(2.0)
        assert side["variant_ranking"][0] == "side_metres"
        assert side["free_scale"]["k_median_fit"] == pytest.approx(1.0)
        lit = yt.square_reading_analysis(self._c3("literal"), bootstrap=False)
        assert lit["elasticity"]["pooled"]["ols"]["slope"] == pytest.approx(1.0)
        assert lit["pooled"]["share_squared_nearer"] == pytest.approx(0.0)
        assert lit["variant_ranking"][0] == "literal_m2"

    def test_cut_separates_a_mixture_out_of_wave(self):
        a, b = self._c3("side", seed=1), self._c3("literal", seed=2)
        mix = pd.concat([a, b], ignore_index=True)
        res = yt.square_reading_analysis(mix, bootstrap=False)
        assert res["pooled"]["n_squared_nearer"] == 300
        assert res["cut"]["cv_accuracy"] > 0.95                 # sides <= 89.4 < literal >= 100
        assert 89.0 < res["cut"]["full_sample_cut"] < 101.0
        assert yt._best_cut(np.array([1.0, 2.0, 3.0]), np.array([True, True, False])) == (2.5, 1.0)
        assert yt._best_cut(np.array([1.0, 2.0]), np.array([False, False]))[0] == -np.inf

    def test_admitted_readings_and_labels(self):
        c = self._c3("side")
        adm = yt.admitted_code3_readings(c["est"], c["gps_m2"])
        # metres first; yards (0.84 of the area) is the same class; the 4x-apart readings
        # are admitted only if they beat the literal reading's share within 2x
        assert adm[:2] == ("literal_m2", "square_side_m") and "square_side_yd" not in adm
        plots = pd.DataFrame({"est": [20.0, 20.0, 20.0], "unit": 3.0,
                              "gps_acres": [400.0 / 4046.8564224, 20.0 / 4046.8564224, 5.0]})
        lab = yt.class_labels(plots, 3, ("literal_m2", "square_side_m"))
        assert lab.tolist() == ["square_side_m", "literal_m2", "none"]
        p2 = pd.DataFrame({"est": [1.0, 1.0], "unit": 2.0, "gps_acres": [1.0, 2.471]})
        assert yt.class_labels(p2, 2, ("hectares", "acres")).tolist() == ["acres", "hectares"]


class TestZeroBuildClosure:
    def test_module_is_imported_by_no_runtime_module(self):
        pkg_root = Path(ll.__file__).resolve().parent
        me = Path(yt.__file__).resolve()
        importers = []
        for py in pkg_root.rglob("*.py"):
            if py.resolve() == me:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    names = [node.module or ""] + [a.name for a in node.names]
                else:
                    continue
                if any("_malawi_plot_area_yield_test" in n for n in names):
                    importers.append(str(py.relative_to(pkg_root)))
        assert importers == []


# ---------------------------------------------------------------------------
# Held data: the headline results (pinned AFTER the freeze commit fbbce2c2d;
# a pin records what was measured, it is not a target)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def held():
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return yt.run_malawi_plot_area_yield_test()


@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
class TestGH1977HeldYieldTest:
    def test_join_and_sample_sizes(self, held):
        ck = held["checks"]
        assert ck["n_served_owned"] == 89_996 and ck["n_joined_to_pf"] == ck["n_pf"] == 89_993
        assert ck["n_keys_duplicated"] == 0 and ck["n_area_mismatch"] == 0
        assert ck["n_unjoined_with_area"] == 0
        # per-crop kilograms over Area reproduce the default yield_kg(on='plot') exactly
        assert ck["n_yield_kg"] == ck["n_yield_reproduced"] == 71_662
        assert ck["yield_max_rel_diff"] == 0.0
        assert ck["kg_factor_sources"] == {"metric": 124_032, "none": 72_657, "survey_kg": 319}
        s2, s3 = held["main"]["code2"]["summary"], held["main"]["code3"]["summary"]
        # the request's 537 / 1,123 are GPS-positive plots BEFORE the harvest restriction
        assert (s2["n_gps_positive_est_positive"], s2["n_test_plots"]) == (537, 436)
        assert (s3["n_gps_positive_est_positive"], s3["n_test_plots"]) == (1_123, 919)
        assert held["classifier"]["code2"]["class_counts"] == {"hectares": 217, "acres": 320}
        assert s2["truth_counts"] == {"acres": 265, "hectares": 171}
        assert held["shipped"]["code2"]["summary"]["n_test_plots"] == 463
        assert held["shipped"]["code3"]["summary"]["n_test_plots"] == 1_006

    def test_reference_spread_is_wider_than_the_hectare_acre_gap(self, held):
        sp = held["main"]["code2"]["summary"]["spread"]
        assert sp["n_reference_plot_crops"] == 98_843 and sp["n_cells_ge_30"] == 181
        assert sp["scale_median"] == pytest.approx(1.0657, abs=1e-3)
        assert sp["scale_p10"] == pytest.approx(0.828, abs=1e-3)
        assert sp["n_cells_scale_below_gap_half"] == 0
        assert sp["maize_scale_median"] == pytest.approx(0.950, abs=1e-3)
        assert sp["used"]["levels"] == {"crop_wave_region": 653, "crop_wave": 10, "crop": 1}

    def test_code2_bar_is_not_met(self, held):
        s = held["main"]["code2"]["summary"]
        p, bar = s["pooled"], s["bar"]
        assert (p["n_with_choice"], p["n_correct"]) == (436, 307)
        assert (p["n_decisive"], p["n_decisive_correct"]) == (216, 163)
        assert p["wilson_lower_decisive"] == pytest.approx(0.6931, abs=1e-4)
        assert p["rule"]["n_within_2x"] == 243 and p["rule_always"]["n_within_2x"] == 272
        assert {b: v["n_within_2x"] for b, v in p["baselines"].items()} == {
            "labelled": 208, "all_acres": 243, "size": 229, "enum_loo": 274, "size_alt": 229}
        assert p["n_any_within_2x"] == 360
        assert not bar["decisive_accuracy_ge_85"] and not bar["wilson_lower_ge_80"]
        assert not bar["share_decisive_ge_50"] and not bar["gain_ge_5pp"]
        assert bar["gain_over_best_baseline"] == pytest.approx(-0.0711, abs=1e-4)
        assert not bar["no_component_below_70"] and not bar["met"]
        assert {k: (v["n"], v["n_decisive"], v["n_decisive_correct"]) for k, v in s["by_component"].items()} == {
            "2010-11 Full": (39, 19, 17), "2013-14 Panel": (18, 8, 3), "2016-17 CS": (92, 56, 45),
            "2016-17 Panel": (35, 18, 13), "2019-20 CS": (107, 44, 31), "2019-20 Panel": (25, 14, 12),
            "2024-25 CS": (107, 48, 33), "2024-25 Panel": (13, 9, 9)}
        assert {k: (v["n"], v["n_decisive"], v["n_decisive_correct"]) for k, v in s["by_size"].items()} == {
            "gps_lt_1_ac": (201, 94, 80), "gps_1_to_2_5_ac": (124, 64, 51), "gps_ge_2_5_ac": (111, 58, 32)}
        assert {k: (v["n"], v["n_decisive"], v["n_decisive_correct"]) for k, v in s["by_crops"].items()} == {
            "1": (283, 108, 83), "2": (95, 65, 47), "3+": (58, 43, 33)}

    def test_code3_bar_is_not_met(self, held):
        s = held["main"]["code3"]["summary"]
        p, a, bar = s["pooled"], s["among_any_within_2x"], s["bar"]
        assert (p["n_with_choice"], p["n_correct"], p["n_decisive"], p["n_decisive_correct"]) == (912, 317, 144, 28)
        assert p["n_any_within_2x"] == 573
        assert (a["n"], a["n_decisive"], a["n_decisive_correct"]) == (573, 60, 28)
        assert p["rule"]["n_within_2x"] == 53 and p["baselines"]["enum_loo"]["n_within_2x"] == 283
        assert not bar["decisive_accuracy_ge_85"] and not bar["share_decisive_ge_50"]
        assert not bar["overall_within_2x_ge_60"] and not bar["met"]
        # the ill-posedness declared before the data: dropping (v) lifts decisiveness, not accuracy
        assert int(held["code3_merged"]["scored"]["decisive"].sum()) == 636
        two = held["two_reading_agreement"]
        assert (two["n_with_choice"], two["n_agree"], two["n_decisive"], two["n_agree_decisive"]) == (912, 775, 867, 748)

    def test_no_sensitivity_arm_meets_a_bar(self, held):
        got = {(arm, u): (held[arm][f"code{u}"]["summary"]["n_test_plots"],
                          held[arm][f"code{u}"]["summary"]["pooled"]["n_decisive"],
                          held[arm][f"code{u}"]["summary"]["pooled"]["n_decisive_correct"],
                          held[arm][f"code{u}"]["summary"]["bar"]["met"])
               for arm in ("direct_test_only", "direct_both", "shipped") for u in (2, 3)}
        assert got == {("direct_test_only", 2): (76, 47, 35, False), ("direct_test_only", 3): (341, 41, 11, False),
                       ("direct_both", 2): (76, 27, 21, False), ("direct_both", 3): (341, 14, 2, False),
                       ("shipped", 2): (463, 229, 180, False), ("shipped", 3): (1_006, 161, 34, False)}

    def test_frozen_rule_on_the_plots_without_gps(self, held):
        w2, w3 = held["without_gps"]["code2"], held["without_gps"]["code3"]
        assert (w2["n_without_gps"], w2["n_with_kg"], w2["n_decisive"]) == (109, 85, 41)
        assert w2["decisive_choice_counts"] == {"hectares": 26, "acres": 15}
        assert (w3["n_without_gps"], w3["n_with_kg"], w3["n_decisive"]) == (34, 28, 3)
        assert w3["decisive_choice_counts"] == {"perimeter_4s": 2, "literal_m2": 1}
        assert w3["yield_labelled_all"]["median"] == pytest.approx(33_541.67, abs=0.01)
        assert w2["yield_labelled_all"]["median"] == pytest.approx(625.0)
        assert w2["yield_rule_all"]["median"] == pytest.approx(691.89, abs=0.01)

    def test_square_of_the_answer_does_not_line_up_with_gps(self, held):
        sq = held["square"]
        assert sq["n"] == 1_123
        assert sq["pooled"]["squared"]["n_within_2x"] == 320 and sq["pooled"]["squared"]["n_within_1_25x"] == 117
        assert sq["pooled"]["literal"]["n_within_2x"] == 52 and sq["pooled"]["literal"]["n_within_1_25x"] == 21
        assert sq["pooled"]["squared"]["median"] == pytest.approx(1.0982, abs=1e-4)
        assert sq["pooled"]["n_squared_nearer"] == 880
        el = sq["elasticity"]["pooled"]
        assert el["ols"]["slope"] == pytest.approx(0.2522, abs=1e-4)
        assert (el["ols"]["lo"], el["ols"]["hi"]) == pytest.approx((0.1774, 0.3270), abs=1e-4)
        assert el["lad"]["slope"] == pytest.approx(0.341, abs=2e-3)
        # percentile bootstrap, 999 draws, seed 1977: the interval pins the seed
        assert (el["lad"]["lo"], el["lad"]["hi"]) == pytest.approx((0.2675, 0.4260), abs=1e-3)
        # Both intervals sit below 1 (areas) and 2 (distances).  Noise in the
        # answer biases the slope toward 0, so this rules out neither story.
        assert el["lad"]["hi"] < 1.0 and el["ols"]["hi"] < 1.0
        assert el["rma_slope"] == pytest.approx(1.098, abs=1e-3)
        assert sq["elasticity"]["by_wave"]["2019-20"]["ols"]["slope"] == pytest.approx(0.4298, abs=1e-4)
        assert sq["cut"]["full_sample_cut"] == pytest.approx(85.5)
        assert sq["cut"]["cv_accuracy"] == pytest.approx(0.8513, abs=1e-4)
        assert sq["cut"]["majority_class_accuracy"] == pytest.approx(0.7836, abs=1e-4)
        assert sq["variant_ranking"] == ["side_metres", "side_yards", "side_paces", "semi_perimeter_2s",
                                         "side_feet", "perimeter_4s", "literal_m2"]
        assert sq["free_scale"]["share_within_2x_at_k_best"] == pytest.approx(0.3045, abs=1e-4)
        ns = sq["number_shape"]
        assert (ns["n_integer_ge_1"], ns["n_perfect_square"], ns["n_prime_gt_5"]) == (1_100, 116, 27)
        assert ns["expected_share_perfect_square_smooth"] == pytest.approx(0.1222, abs=1e-4)
        en = sq["enumerators"]
        assert (en["n_with_ge_5"], en["n_ge5_squared_share_ge_80"], en["n_ge5_squared_share_le_20"],
                en["n_ge5_mixed"]) == (53, 35, 3, 15)

    def test_no_classifier_is_worth_proposing(self, held):
        c2, c3 = held["classifier"]["code2"], held["classifier"]["code3"]
        assert c2["n_folds"] == {"leave_one_component_out": 8, "leave_one_district_out": 35}
        assert c3["n_folds"] == {"leave_one_component_out": 8, "leave_one_district_out": 37}
        assert c3["readings"] == ["literal_m2", "square_side_m", "square_side_pace", "square_side_ft"]
        assert c3["class_counts"] == {"literal_m2": 52, "square_side_m": 276, "square_side_pace": 200,
                                      "square_side_ft": 150, "none": 445}
        for c in (c2, c3):
            assert not any(m["bar"]["met"] for m in c["models"].values())
            for m in c["models"].values():           # nothing reaches 50% coverage at 0.85
                for sch in m["schemes"].values():
                    assert sch["abstain"]["0.85"]["coverage"] < 0.5
        assert c2["best"] == {"name": "logit|all", "selected_by": "overall_accuracy"}
        assert c3["best"] == {"name": "tree|all", "selected_by": "overall_accuracy"}

        def at85(c, name):
            return {k: (v["abstain"]["0.85"]["n_classified"], round(v["accuracy"], 4))
                    for k, v in c["models"][name]["schemes"].items()}

        assert at85(c2, "logit|all") == {"leave_one_component_out": (97, 0.6965),
                                         "leave_one_district_out": (105, 0.6983)}
        assert at85(c2, "logit|number") == {"leave_one_component_out": (0, 0.5791),
                                            "leave_one_district_out": (0, 0.594)}
        assert at85(c2, "yield_rule")["leave_one_component_out"] == (216, 0.6574)
        assert at85(c3, "tree|all") == {"leave_one_component_out": (155, 0.4978),
                                        "leave_one_district_out": (174, 0.5361)}
        assert at85(c3, "yield_rule")["leave_one_component_out"] == (548, 0.268)
        assert (c2["without_gps"]["n"], c2["without_gps"]["n_classified"]) == (109, 26)
        assert c2["without_gps"]["classified_counts"] == {"acres": 17, "hectares": 9}
        assert (c3["without_gps"]["n"], c3["without_gps"]["n_classified"]) == (34, 3)
        assert c3["without_gps"]["classified_counts"] == {"none": 3}
