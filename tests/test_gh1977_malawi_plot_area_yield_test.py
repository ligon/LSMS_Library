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
