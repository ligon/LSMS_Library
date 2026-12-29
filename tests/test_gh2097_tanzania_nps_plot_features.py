"""Tanzania plot_features for both seasons and NPS rounds 1-4 (GH #2097, ruling A2).

The config tier runs the builder's pure functions on invented frames.  The
served tier (S3) pins the cold build's counts by round, sample and season.
"""
import ast
import csv
import importlib.util
import inspect
from pathlib import Path
import re
import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.paths import countries_root
from lsms_library.transformations import nb_plots
from lsms_library.yaml_utils import load_yaml
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as T

ROOT = Path(__file__).resolve().parents[1]
TZ = countries_root() / "Tanzania"
HA = 1.0 / 2.471053814671653
AREA, FIX = T.AREA_ESTIMATE, T.HHID_CORRECTION
R1, R2, R3, R4, EXT = T.SOURCES


def _canonical():
    return yaml.safe_load((ROOT / "lsms_library/data_info.yml").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def codes():
    return T.plot_codes()


# --- registration and manifest --------------------------------------------------

def test_season_is_a_registered_index_level():
    info = _canonical()["Index Info"]
    assert info["index_info"]["plot_features"] == "(t, v, i, plot_id, season)"
    assert info["missing_level_sentinels"]["plot_features"] == {"season": "unknown_season"}
    scheme = load_yaml(TZ / "_/data_scheme.yml")
    assert scheme["Data Scheme"]["plot_features"]["index"] == "(t, i, plot_id, season)"
    assert "Derivation" not in scheme["Data Scheme"]["plot_features"]
    # Every physical folder is an owned leaf (#1831), 2008-15 included, with
    # no absent alias and no logical-wave filter.
    leaves = scheme["Independent Wave Leaves"]["plot_features"]
    assert set(leaves["scripts"]) == {"2008-15", "2019-20", "2020-21"}
    assert "absent_alias_groups" not in leaves
    assert "plot_features" not in scheme["Logical Table Waves"]
    assert T.SEASONS == ("long rains", "short rains")


def test_sources_match_the_release_member_manifest():
    with (ROOT / "examples/tanzania_nps/members.tsv").open(encoding="utf-8", newline="") as fp:
        manifest = {(int(r["study"]), r["file"]): r["checksum"] for r in csv.DictReader(fp, delimiter="\t")}
    seen = set()
    for s in T.SOURCES:
        for m in s.members:
            folder = "NPS-R%d" % s.round if s.folder == "2008-15" else Path(m.path).parent.name
            key = (s.catalog, f"Data/{folder}/{Path(m.path).name}")
            assert manifest[key] == m.md5, key
            seen.add(key)
    assert len(seen) == 20
    assert [s.catalog for s in T.SOURCES] == [76, 1050, 2252, 2862, 3455]
    script = (TZ / "2008-15/_/plot_features.py").read_text(encoding="utf-8")
    nodes = [n for n in ast.walk(ast.parse(script))
             if isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value.lower().endswith(".dta")]
    literals = [n.value for n in sorted(nodes, key=lambda n: (n.lineno, n.col_offset))]
    expected = [m.path if s.folder == "2008-15" else f"../../{s.folder}/Data/{m.path}"
                for s in T.SOURCES for m in s.members]
    # The short-rains year answers (issue 2284) follow the cover member.
    assert literals == expected + [T.COVER.path] + list(T.year_manifest())
    with pytest.raises(ValueError, match="sealed manifest"):
        T.build_round_plot_features(tuple(expected[:-1]), T.COVER.path, T.year_manifest())


def test_tenure_status_codes_map_to_canonical_spellings(codes):
    assert codes["harmonize_tenure_status"] == {
        1: "owned", 2: "use_right", 3: "rented_in", 4: "sharecropped_in", 5: "part_owned"}
    # Round 4 to 2020-21 ask how the plot was acquired.  6 USED FREE OF CHARGE and
    # 9 SHARED - OWN read as rounds 1-3 read the same answers (ruling of 2026-12-22).
    assert codes["harmonize_tenure"] == {
        1: "inherited", 2: "inherited", 3: "other_tenure", 4: "communal", 5: "owned", 6: "use_right",
        7: "rented_in", 8: "sharecropped_in", 9: "part_owned", 10: "communal", 11: "other_tenure"}
    allowed = set(_canonical()["Columns"]["plot_features"]["Tenure"]["spellings"])
    for table in ("harmonize_tenure", "harmonize_tenure_status"):
        assert set(codes[table].values()) <= allowed, table


def _same(spec, fn):
    # The registry loads country modules by path, under its own module name.
    got = resolve_callable(spec)
    return (got.__qualname__ == fn.__qualname__
            and Path(inspect.getsourcefile(got)).resolve() == Path(inspect.getsourcefile(fn)).resolve())


def test_both_derivations_are_registered():
    records = derivation_records("Tanzania")
    assert _same(records[AREA].function, T.derive_plot_area)
    assert _same(records[AREA].inputs, T.inputs_plot_area)
    assert list(records[AREA].waves) == ["2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"]
    assert _same(records[FIX].function, T.derive_corrected_y3_hhid)
    assert _same(records[FIX].inputs, T.inputs_y3_hhid_correction)
    assert list(records[FIX].waves) == ["2012-13"]


# --- the area rule ---------------------------------------------------------------

def test_area_is_gps_else_the_screened_estimate():
    est = [2.0, 3.0, 1.0, -1.0, 5.0, 2600.0, None]
    gps = [1.5, None, 0.0, None, 2501.0, None, None]
    area, used = T.derive_plot_area(est, gps)
    assert area.tolist() == [1.5, 3.0, 1.0, pd.NA, 5.0, pd.NA, pd.NA]
    assert used.tolist() == [False, True, True, False, True, False, False]


# --- one round, both seasons ------------------------------------------------------

def _round2():
    nan = float("nan")
    a2 = pd.DataFrame({"y2_hhid": ["h1", "h1", "h2", "h2"], "plotnum": ["M1", "M2", "M1", ""],
                       "ag2a_04": [2.0, 3.0, 1.0, 9.0], "ag2a_09": [1.5, nan, 0.0, nan]})
    b2 = pd.DataFrame({"y2_hhid": ["h1", "h3"], "plotnum": ["M5", "M1"],
                       "ag2b_15": [0.5, 1.0], "ag2b_20": [nan, nan]})
    detail = {
        "y2_hhid": ["h1", "h1", "h2", "h2"], "plotnum": ["M1", "M2", "M1", "M3"],
        "ag3a_03": [1, 4, 2, 1], "ag3a_09": [1, 2, 3, 4], "ag3a_14": [1, 2, 1, 2],
        "ag3a_17": [2, 1, 2, 2], "ag3a_24": [1, 2, 5, 3], "ag3a_27": [1, 1, 2, nan],
        "ag3a_28": [1, 2, nan, nan],
    }
    a3 = pd.DataFrame(detail)
    b3 = pd.DataFrame({
        "y2_hhid": ["h1", "h1", "h1", "h2", "h2"], "plotnum": ["M1", "M2", "M5", "M6", "M7"],
        "ag3b_1b": [1, 1, 2, 2, nan], "ag3b_38": [1, 2, 1, 2, nan],
        "ag3b_03": [nan, nan, 1, 4, nan], "ag3b_09": [nan, nan, 3, nan, nan],
        "ag3b_14": [nan, nan, 1, nan, nan], "ag3b_17": [nan, nan, 2, nan, nan],
        "ag3b_24": [nan, nan, 3, 1, nan], "ag3b_27": [nan, nan, 2, 2, nan],
        "ag3b_28": [nan] * 5,
    })
    return a2, b2, a3, b3


def test_a_round_gets_long_rows_and_cultivated_or_new_short_rows(codes):
    out, report = T.round_plot_features(R2, *_round2(), {"h1", "h2"}, codes)
    assert out.index.names == list(T.INDEX) and out.index.is_unique
    assert list(out.columns) == list(T.COLUMNS)
    long = out.xs("long rains", level="season").droplevel("t")
    short = out.xs("short rains", level="season").droplevel("t")
    assert list(long.index) == [("h1", "M1"), ("h1", "M2"), ("h2", "M1"), ("h2", "M3")]
    # Q2: cultivated (M1) plus new (M5 in 2B, M6 new in 3B though not cultivated).
    # h3 is outside the cover; h2's line with no plot number is not a plot.
    assert list(short.index) == [("h1", "M5"), ("h2", "M6"), ("h1", "M1")]
    assert report["short_new_answered_not_cultivated"] == 1
    assert report["sections"]["2a"]["no_plot_key"] == 1
    assert report["sections"]["2b"]["not_in_cover"] == 1
    # Area once, on the roster that measured the plot (Q3); Q4 key on estimates.
    assert long["Area"].tolist() == [1.5 * HA, 3.0 * HA, 1.0 * HA, pd.NA]
    assert long["Derivation"].tolist() == [pd.NA, AREA, AREA, pd.NA]
    assert short["Area"].tolist() == [0.5 * HA, pd.NA, pd.NA]
    assert short["Derivation"].tolist() == [AREA, pd.NA, pd.NA]
    assert short["SourceMember"].tolist() == ["1050/AG_SEC2B.dta", "1050/AG_SEC3B.dta", "1050/AG_SEC3B.dta"]
    assert long["SourceMember"].tolist() == ["1050/AG_SEC2A.dta"] * 3 + ["1050/AG_SEC3A.dta"]
    # Lasting attributes on a continuing plot's short row are not copied from 3A.
    assert short.loc[("h1", "M1"), list(T.ATTRIBUTES)].isna().all()
    assert long.loc[("h1", "M1"), "Tenure"] == "owned"
    assert short.loc[("h1", "M5"), "Tenure"] == "rented_in" and short.loc[("h1", "M5"), "SoilType"] == "clay"
    assert short.loc[("h2", "M6"), "Fallow"] == True  # noqa: E712
    # WB ownership (TZA_NPS2.do): owned = status 1 or 5; no certificate unless owned.
    assert long["Owned"].tolist() == [True, False, True, False]
    assert long["Certificate"].tolist() == [True, False, False, False]
    assert long["Tenure"].tolist() == ["owned", "use_right", "rented_out", "rented_in"]
    assert long["TenureSystem"].tolist() == ["granted_right_of_occupancy", "customary", pd.NA, pd.NA]


def test_ownership_follows_each_rounds_world_bank_code(codes):
    nan = float("nan")
    r3 = pd.DataFrame({"ag3a_03": [1, 1, 1, 1, 1], "ag3a_10": [1] * 5, "ag3a_15": [1] * 5,
                       "ag3a_18": [1] * 5, "ag3a_25": [1, 1, 1, 2, nan], "ag3a_28": [1, 9, 11, 1, nan]})
    got = T.plot_attributes(r3, R3.detail3a, R3.coding, codes)
    assert got["Owned"].tolist() == [True, True, True, False, pd.NA]
    assert got["Certificate"].tolist() == [True, False, False, False, pd.NA]
    r4 = pd.DataFrame({"ag3a_03": [1] * 6, "ag3a_10": [1] * 6, "ag3a_15": [1] * 6, "ag3a_18": [1] * 6,
                       "ag3a_25": [1, 9, 11, 7, 2, nan], "ag3a_28a": [3, 1, 1, 1, 3, nan],
                       "ag3a_28d": [2, nan, nan, nan, 6, nan]})
    got = T.plot_attributes(r4, R4.detail3a, R4.coding, codes)
    # TZA_NPS4.do: recode ag3a_25 (1 2 5 9 = 1)(11=.)(.=.)(else=0).
    assert got["Owned"].tolist() == [True, True, pd.NA, False, True, pd.NA]
    assert got["Certificate"].tolist() == [True, True, True, False, False, pd.NA]
    # Ruling of 2026-12-22: 9 SHARED - OWN is part_owned, as status 5 in rounds 1-3.
    assert got["Tenure"].tolist() == ["inherited", "part_owned", "other_tenure", "rented_in", "inherited", pd.NA]


def test_round3_rows_under_an_old_key_are_served_under_the_corrected_key(codes):
    assert dict(T.Y3_HHID_CORRECTIONS) == {"1875-105": "1877-001", "2431-105": "2432-006"}
    assert T.derive_corrected_y3_hhid("1875-105") == "1877-001"
    assert T.derive_corrected_y3_hhid("0001-001") == "0001-001"
    frame = pd.DataFrame({"y3_hhid": ["1875-105", "0001-001"], "plotnum": ["M1", "M1"],
                          "ag2a_04": [1.0, 2.0], "ag2a_09": [float("nan"), 2.0]})
    cover = {"1877-001", "0001-001"}
    keyed = T.key_rows(frame, R3, R3.sec2a, cover)
    assert list(keyed.rows.index) == [("1877-001", "M1"), ("0001-001", "M1")]
    assert keyed.corrected == {("1877-001", "M1")}
    # Round 2 does not correct: the old key has no household in that round's cover.
    r2 = frame.rename(columns={"y3_hhid": "y2_hhid"})
    assert T.key_rows(r2, R2, R2.sec2a, cover).report["not_in_cover"] == 1
    empty = pd.DataFrame({c: pd.Series(dtype=float) for c in
                          ("y3_hhid", "plotnum") + tuple(v for _, v in R3.detail3a)})
    empty_b = pd.DataFrame({c: pd.Series(dtype=float) for c in
                            ("y3_hhid", "plotnum", "ag2b_15", "ag2b_20")})
    empty_3b = pd.DataFrame({c: pd.Series(dtype=float) for c in
                             ("y3_hhid", "plotnum", R3.listed, R3.cultivated) + tuple(v for _, v in R3.detail3b)})
    out, report = T.round_plot_features(R3, frame, empty_b, empty, empty_3b, cover, codes)
    assert out.loc[("2012-13", "1877-001", "M1", "long rains"), "Derivation"] == f"{AREA}+{FIX}"
    assert pd.isna(out.loc[("2012-13", "0001-001", "M1", "long rains"), "Derivation"])
    assert report["rows_under_corrected_key"] == 1


# --- the modern waves -------------------------------------------------------------

@pytest.fixture
def plot_features_for_wave(monkeypatch):
    # tanzania.py reads its code tables relative to a wave's _/ directory.
    monkeypatch.chdir(TZ / "2019-20" / "_")
    spec = importlib.util.spec_from_file_location("tanzania_for_2097", TZ / "_/tanzania.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.plot_features_for_wave


COLMAP = dict(hhid="sdd_hhid", plot="plotnum", area_est="ag2a_04", area_gps="ag2a_09", use="ag3a_03",
              soil_type="ag3a_10", irrigated="ag3a_18", erosion="ag3a_15", acquire="ag3a_25",
              legal_cert="ag3a_28a", cert_other="ag3a_28d")
COLMAP3B = {**{k: v.replace("ag3a", "ag3b") for k, v in COLMAP.items() if k not in ("area_est", "area_gps")}}


def _modern():
    nan = float("nan")
    # Plot 2: roster yes, no 3B row.  Plot 4: roster yes, a 3B row with no answer.
    sec02 = pd.DataFrame({"sdd_hhid": ["s1"] * 4, "plotnum": [1, 2, 3, 4], "ag2a_04": [2.0, 3.0, 4.0, 1.0],
                          "ag2a_09": [1.0, nan, nan, nan], "ag2a_05a": [1, 1, 2, 1]})
    sec3a = pd.DataFrame({"sdd_hhid": ["s1"] * 4, "plotnum": [1, 2, 3, 4], "ag3a_03": [1, 1, 4, 1],
                          "ag3a_10": [1, 2, 3, 1], "ag3a_18": [2, 2, 2, 2], "ag3a_15": [1, 1, 1, 1],
                          "ag3a_25": [5, 1, 7, 5], "ag3a_28a": [1, 3, 3, 3], "ag3a_28d": [nan] * 4})
    sec3b = pd.DataFrame({"sdd_hhid": ["s1"] * 3, "plotnum": [1, 3, 4], "ag3b_03": [1, 1, nan],
                          "ag3b_10": [2, 2, nan], "ag3b_18": [1, 1, nan], "ag3b_15": [2, 2, nan],
                          "ag3b_25": [7, 7, nan], "ag3b_28a": [3, 3, nan], "ag3b_28d": [nan] * 3})
    return sec02, sec3a, sec3b


RB, MB = "3885/AG_SEC_02.dta", "3885/AG_SEC_3B.dta"  # roster, module
MEMBERS = ("AG_SEC_02.dta", "AG_SEC_3A.dta", "AG_SEC_3B.dta")
CONTROL = ["SeasonUse", "StillHeld", "NoLongerHeldReason"]  # issue 2427


def test_modern_short_rows_take_3b_answers_and_no_area(plot_features_for_wave):
    sec02, sec3a, sec3b = _modern()
    # 2019-20 has no 3B gate question: any 3B answer is the module's yes.
    out, report = T.modern_plot_features("2019-20", 3885, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                                         ("ag2a_05a", None), plot_features_for_wave, MEMBERS)
    long = out.xs("long rains", level="season").droplevel("t")
    short = out.xs("short rains", level="season").droplevel("t")
    base = plot_features_for_wave("2019-20", sec02, sec3a, COLMAP).droplevel("t")
    pd.testing.assert_frame_equal(
        long.drop(columns=["SourceMember", "Derivation", "season_year", *CONTROL]), base, check_dtype=False)
    # Issue 2427: 3A's use on the long row; 2019-20 has no plot history.
    assert long["SeasonUse"].tolist() == ["cultivated", "cultivated", "fallow", "cultivated"]
    assert short[CONTROL].isna().all().all() and long[CONTROL[1:]].isna().all().all()
    assert long["Derivation"].tolist() == [pd.NA, AREA, AREA, AREA]
    # 3B decides (ruling S2-Q9, 2026-12-22): 3B answers on 1 and 3.  The roster's
    # yes on 2 and 4 serves nothing (it was the union of 2026-12-21).
    assert sorted(short.index) == [("s1", "1"), ("s1", "3")]
    assert str(out["season_year"].dtype) == "Int64" and out["season_year"].isna().all()  # issue 2284
    assert short["Area"].isna().all() and short["SelfReportedArea"].isna().all()
    assert short["SourceMember"].to_dict() == {("s1", "1"): f"{RB}+{MB}", ("s1", "3"): MB}
    for plot in ("1", "3"):
        assert short.loc[("s1", plot), "Tenure"] == "rented_in"
        assert short.loc[("s1", plot), "Irrigated"] == True  # noqa: E712
    assert {k: report[k] for k in ("roster_yes", "module_yes", "both", "roster_only", "module_only",
                                   "short_rows", "3b_answers_not_served", "short_rows_without_3b_answer",
                                   "short_rows_masked_unanswered", "module_rule")} == {
        "roster_yes": 3, "module_yes": 2, "both": 1, "roster_only": 2, "module_only": 1,
        "short_rows": 2, "3b_answers_not_served": 0, "short_rows_without_3b_answer": 0,
        "short_rows_masked_unanswered": 0, "module_rule": "any 3B answer"}

    def drifted(*args):
        frame = plot_features_for_wave(*args)
        return frame.assign(Area=frame["Area"] * 2)

    with pytest.raises(ValueError, match="derive_plot_area disagrees"):
        T.modern_plot_features("2019-20", 3885, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                               ("ag2a_05a", None), drifted, MEMBERS)


def test_modern_3b_gate_decides_and_names_the_roster(plot_features_for_wave):
    sec02, sec3a, sec3b = _modern()
    nan = float("nan")
    # Plot 5: the roster says no, the module's gate says yes.
    sec02 = pd.concat([sec02, pd.DataFrame({"sdd_hhid": ["s1"], "plotnum": [5], "ag2a_04": [1.0],
                                            "ag2a_09": [nan], "ag2a_05a": [2]})], ignore_index=True)
    sec3a = pd.concat([sec3a, sec3a.iloc[[0]].assign(plotnum=5)], ignore_index=True)
    sec3b = pd.concat([sec3b, sec3b.iloc[[0]].assign(plotnum=5)], ignore_index=True)
    # Plot 3 answers 3B but its gate says no: not served.  Plot 4's gate says yes
    # and its 3B row answers nothing: served, attributes NA.  Plot 2 (roster yes,
    # no 3B row) is not served (ruling S2-Q9, 2026-12-22: 3B decides).
    sec3b = sec3b.assign(ag3b_00=[1, 2, 1, 1])
    out, report = T.modern_plot_features("2020-21", 3885, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                                         ("ag2a_05a", "ag3b_00"), plot_features_for_wave, MEMBERS)
    short = out.xs("short rains", level="season").droplevel("t")
    assert short["SourceMember"].to_dict() == {
        ("s1", "1"): f"{RB}+{MB}", ("s1", "4"): f"{RB}+{MB}", ("s1", "5"): MB}
    assert short.loc[("s1", "5"), "Tenure"] == "rented_in"
    # Unasked is NA: the coding alone would serve plot 4 Certificate False.
    assert short.loc[("s1", "4"), list(T.ATTRIBUTES)].isna().all()
    assert {k: report[k] for k in ("both", "roster_only", "module_only", "3b_answers_not_served",
                                   "short_rows_masked_unanswered", "module_rule")} == {
        "both": 2, "roster_only": 1, "module_only": 1, "3b_answers_not_served": 1,
        "short_rows_masked_unanswered": 1, "module_rule": "ag3b_00 == 1"}


# --- use and control of a plot (issue 2427) -----------------------------------------

def _history():
    """Plots 1, 2, 4 were listed before; 2 was given up, 4 has no answer, 3 is new."""
    nan = float("nan")
    sec02, sec3a, sec3b = _modern()
    earlier = ["M1", "M2", "", "M4"]
    sec02, sec3a = sec02.assign(ag2a_05=earlier), sec3a.assign(prevplot_id=earlier)
    sec02.loc[1, ["ag2a_04", "ag2a_09"]] = nan
    sec3a.loc[1, [c for c in sec3a if c.startswith("ag3a_")]] = nan
    # Another row order than the roster's, and NA for the blank earlier number.
    history = pd.DataFrame({"sdd_hhid": ["s1"] * 4, "plotnum": [4, 3, 2, 1],
                            "ag01_01": ["M4", pd.NA, "M2", "M1"], "ag01_04": [nan, nan, 2, 1],
                            "ag01_11": [nan, nan, 5, nan]})
    return history, sec02, sec3a, sec3b


def test_control_answers_reach_their_own_long_row(plot_features_for_wave):
    history, sec02, sec3a, sec3b = _history()
    # 3A in another order than the roster: values must follow the plot, not the row.
    out, _ = T.modern_plot_features("2020-21", 5639, sec02, sec3a.iloc[::-1], sec3b, COLMAP, COLMAP3B,
                                    ("ag2a_05a", None), plot_features_for_wave, MEMBERS, history=history)
    assert [str(out[c].dtype) for c in CONTROL] == ["string", "boolean", "string"]
    long = out.xs("long rains", level="season").droplevel(["t", "i"])
    assert long.index.is_unique and len(long) == 4  # the plot given up keeps its row
    got = {k: [None if pd.isna(v) else v for v in long.loc[k, CONTROL]] for k in long.index}
    assert got == {"1": ["cultivated", True, None], "2": [None, False, "given_away"],
                   "3": ["fallow", None, None], "4": ["cultivated", None, None]}
    assert out.xs("short rains", level="season")[CONTROL].isna().all().all()
    # The plot given up was asked no title question: NA there, not False.
    # Plot 1 has a title, plot 3 is rented and plot 4 answers "no certificate".
    want = pd.Series([True, pd.NA, False, False, False, False], index=out.index, dtype="boolean",
                     name="Certificate")
    pd.testing.assert_series_equal(out["Certificate"], want)
    # A plot with no title answer that was not given up is NA too, with or
    # without the plot history (2019-20 has none); every other value is kept.
    blank = sec3a.copy()
    blank.loc[blank["plotnum"].eq(4), [c for c in blank if c.startswith("ag3a_")]] = float("nan")
    want[("2020-21", "s1", "4", "long rains")] = pd.NA
    for past in (history, None):
        kept, _ = T.modern_plot_features("2020-21", 5639, sec02, blank, sec3b, COLMAP, COLMAP3B,
                                         ("ag2a_05a", None), plot_features_for_wave, MEMBERS, history=past)
        assert pd.isna(kept.loc[("2020-21", "s1", "4", "long rains"), "StillHeld"])
        pd.testing.assert_series_equal(kept["Certificate"], want)


def test_a_plot_given_up_keeps_a_recorded_certificate_answer(plot_features_for_wave):
    history, sec02, sec3a, sec3b = _history()
    history.loc[history["plotnum"].eq(1), ["ag01_04", "ag01_11"]] = [2, 1]  # plot 1 answers in 3A
    out, _ = T.modern_plot_features("2020-21", 5639, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                                    ("ag2a_05a", None), plot_features_for_wave, MEMBERS, history=history)
    long = out.xs("long rains", level="season").droplevel(["t", "i"])
    assert long.loc[["1", "2"], "StillHeld"].tolist() == [False, False]
    assert long.loc["1", "Certificate"] and pd.isna(long.loc["2", "Certificate"])


def test_village_council_land_has_no_certificate_answer_in_2020_21(plot_features_for_wave):
    nan = float("nan")
    history, sec02, sec3a, sec3b = _history()
    # Plots 1, 3: code 4, 28a blank, a document (4) or none (8) in 28d.  Plot 4:
    # code 4 with a recorded "no certificate".  In 3B, plot 1 is code 4.
    sec3a = sec3a.assign(ag3a_25=[4, nan, 4, 4], ag3a_28a=[nan, nan, nan, 3], ag3a_28d=[4, nan, 8, 8])
    sec3b = sec3b.assign(ag3b_25=[4, 7, nan], ag3b_28a=[nan] * 3, ag3b_28d=[8, 8, nan])

    def certificate(catalog):
        out, _ = T.modern_plot_features("2020-21", catalog, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                                        ("ag2a_05a", None), plot_features_for_wave, MEMBERS, history=history)
        return {(k[2], k[3].split()[0]): (None if pd.isna(v) else bool(v))
                for k, v in out["Certificate"].items()}

    assert certificate(5639) == {("1", "long"): None, ("2", "long"): None, ("3", "long"): None,
                                 ("4", "long"): False, ("1", "short"): None, ("3", "short"): False}
    # 2019-20's form does not send code 4 to the certificate question.
    assert certificate(3885) == {("1", "long"): False, ("2", "long"): None, ("3", "long"): False,
                                 ("4", "long"): False, ("1", "short"): False, ("3", "short"): False}


def test_use_and_reason_words_are_declared():
    columns = _canonical()["Columns"]["plot_features"]
    scheme = load_yaml(TZ / "_/data_scheme.yml")["Data Scheme"]["plot_features"]
    for column in CONTROL:
        assert columns[column]["optional"] is True and scheme[column]["optional"] is True
        assert columns[column]["type"] == scheme[column]["type"]
    assert list(columns["SeasonUse"]["spellings"]) == list(T.SEASON_USE.values())
    assert list(columns["NoLongerHeldReason"]["spellings"]) == list(T.NO_LONGER_HELD_REASON.values())


@pytest.mark.parametrize("member, change, match", [
    ("history", lambda f: pd.concat([f, f.iloc[[0]]]), "duplicate plots in ag_sec_01"),
    ("history", lambda f: f.iloc[1:], "hold different plots"),
    ("roster", lambda f: f.assign(plotnum=[1, 2, 3, 9]), "ag_sec_02 hold different plots"),
    ("detail", lambda f: f.assign(prevplot_id=["M2", "M1", "", "M4"]), "ag_sec_3a disagree on the earlier"),
    ("roster", lambda f: f.assign(ag2a_05=["M1", "", "", "M4"]), "ag_sec_02 disagree on the earlier"),
    ("history", lambda f: f.assign(ag01_04=[1, 1, 2, 1]), "no earlier number"),
    ("history", lambda f: f.assign(ag01_11=[5, float("nan"), 5, float("nan")]), "not reported as given up"),
    ("history", lambda f: f.assign(ag01_04=[3, float("nan"), 2, 1]), "ag01_04 has codes"),
    ("history", lambda f: f.assign(ag01_11=[float("nan"), float("nan"), 7, float("nan")]), "ag01_11 has codes"),
])
def test_control_refuses_members_that_do_not_match(member, change, match):
    history, sec02, sec3a, _ = _history()
    frames = {"history": history, "roster": sec02, "detail": sec3a}
    T.plot_control(**frames, household="sdd_hhid", plot="plotnum")
    frames[member] = change(frames[member])
    with pytest.raises(ValueError, match=match):
        T.plot_control(**frames, household="sdd_hhid", plot="plotnum")


@pytest.mark.parametrize("t", ["2019-20", "2020-21"])
def test_a_plot_twice_in_3a_is_refused_by_name(plot_features_for_wave, t):
    history, sec02, sec3a, sec3b = _history()
    twice = pd.concat([sec3a, sec3a.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError, match=f"plot_features {t}: duplicate 3A keys"):
        T.modern_plot_features(t, 5639, sec02, twice, sec3b, COLMAP, COLMAP3B, ("ag2a_05a", None),
                               plot_features_for_wave, MEMBERS, history=history if t == "2020-21" else None)


def test_an_unknown_use_code_is_refused():
    assert T.season_use(pd.Series([1.0, None, 6.0], name="ag3a_03")).tolist() == ["cultivated", pd.NA, "other"]
    with pytest.raises(ValueError, match="ag3a_03 has codes"):
        T.season_use(pd.Series([1, 7], name="ag3a_03"))


def test_modern_acquisition_code_11_is_unknown_ownership(plot_features_for_wave):
    nan = float("nan")
    n = 5
    sec02 = pd.DataFrame({"sdd_hhid": ["s1"] * n, "plotnum": list(range(1, n + 1)),
                          "ag2a_04": [1.0] * n, "ag2a_09": [nan] * n})
    sec3a = pd.DataFrame({"sdd_hhid": ["s1"] * n, "plotnum": list(range(1, n + 1)),
                          "ag3a_03": [1] * n, "ag3a_10": [1] * n, "ag3a_18": [2] * n, "ag3a_15": [1] * n,
                          "ag3a_25": [11, 11, 7, nan, 1], "ag3a_28a": [nan, nan, 3, nan, 1],
                          "ag3a_28d": [8, 4, nan, nan, nan]})
    got = plot_features_for_wave("2019-20", sec02, sec3a, COLMAP)
    # Ruling 2026-12-21: 11 (other) is NA in every round.  That follows TZA_NPS4.do;
    # TZA_NPS5.do and TZA_NPS5_refresh.do code it 0 (not owned).  A
    # code-11 plot keeps its title answers (28d in 1-5 is a document).  A blank
    # acquisition answer is still served Certificate False (kept; residual).
    assert got["Owned"].tolist() == [pd.NA, pd.NA, False, pd.NA, True]
    assert got["Certificate"].tolist() == [pd.NA, True, False, False, True]
    assert got["Tenure"].tolist()[:2] == ["other_tenure", "other_tenure"]


# --- served (S3) -------------------------------------------------------------------

SERVED = {  # (t, season, catalog): (rows, households), cold build 2026-12-22 (3B decides, S2-Q9)
    ("2008-09", "long rains", "76"): (5128, 2284), ("2008-09", "short rains", "76"): (1407, 797),
    ("2010-11", "long rains", "1050"): (6038, 2630), ("2010-11", "short rains", "1050"): (1408, 770),
    ("2012-13", "long rains", "2252"): (7447, 3300), ("2012-13", "short rains", "2252"): (1692, 957),
    ("2014-15", "long rains", "2862"): (4275, 2090), ("2014-15", "short rains", "2862"): (1608, 960),
    ("2014-15", "long rains", "3455"): (1359, 622), ("2014-15", "short rains", "3455"): (466, 274),
    ("2019-20", "long rains", "3885"): (2305, 1087), ("2019-20", "short rains", "3885"): (215, 156),
    ("2020-21", "long rains", "5639"): (6560, 2929), ("2020-21", "short rains", "5639"): (845, 581),
}


@pytest.fixture(scope="module")
def served():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        frame = ll.Country("Tanzania").plot_features()
    out = frame.reset_index()
    out["catalog"] = out["SourceMember"].str.split("/").str[0]
    return frame, out


@pytest.mark.requires_s3
def test_served_rows_by_round_sample_and_season(served):
    frame, f = served
    assert frame.index.names == ["i", "t", "v", "plot_id", "season"] and frame.index.is_unique
    got = {k: (len(g), g["i"].nunique()) for k, g in f.groupby(["t", "season", "catalog"])}
    assert got == SERVED


# (Irrigated, ErosionProtection, Fallow) as (True, False, NA), then rows served
# rented_out; cold build 2026-12-22.  Each round's use, irrigation and erosion
# columns are its own (stage-1 review F2: a swap of round 2's 3B erosion and
# irrigation columns, GIVEN OUT not overriding to rented_out, and FOREST read as
# fallow all passed the tests before these pins).
SERVED_FLAGS = {
    ("2008-09", "long rains", "76"): ((108, 4144, 876), (659, 3593, 876), (524, 4602, 2), 68),
    ("2008-09", "short rains", "76"): ((6, 78, 1323), (12, 72, 1323), (1, 84, 1322), 0),
    ("2010-11", "long rains", "1050"): ((103, 4886, 1049), (511, 4477, 1050), (864, 5174, 0), 116),
    ("2010-11", "short rains", "1050"): ((3, 22, 1383), (4, 21, 1383), (1, 30, 1377), 0),
    ("2012-13", "long rains", "2252"): ((117, 6195, 1135), (478, 5836, 1133), (779, 6668, 0), 132),
    ("2012-13", "short rains", "2252"): ((2, 19, 1671), (1, 20, 1671), (0, 26, 1666), 0),
    ("2014-15", "long rains", "2862"): ((80, 3912, 283), (481, 3510, 284), (204, 4071, 0), 62),
    ("2014-15", "long rains", "3455"): ((16, 1212, 131), (110, 1118, 131), (114, 1245, 0), 37),
    ("2014-15", "short rains", "2862"): ((1, 15, 1592), (3, 13, 1592), (0, 16, 1592), 0),
    ("2014-15", "short rains", "3455"): ((0, 6, 460), (2, 4, 460), (0, 6, 460), 0),
    ("2019-20", "long rains", "3885"): ((10, 1062, 1233), (55, 1017, 1233), (216, 1814, 275), 41),
    ("2019-20", "short rains", "3885"): ((0, 212, 3), (6, 206, 3), (2, 213, 0), 0),
    ("2020-21", "long rains", "5639"): ((65, 3922, 2573), (324, 3663, 2573), (848, 4755, 957), 150),
    ("2020-21", "short rains", "5639"): ((35, 795, 15), (41, 789, 15), (7, 838, 0), 1),
}


@pytest.mark.requires_s3
def test_served_flags_and_rented_out_by_round_sample_and_season(served):
    _, f = served

    def tri(x):
        x = x.astype("boolean")
        return int((x == True).sum()), int((x == False).sum()), int(x.isna().sum())  # noqa: E712

    got = {k: (tri(g["Irrigated"]), tri(g["ErosionProtection"]), tri(g["Fallow"]),
               int((g["Tenure"] == "rented_out").sum()))
           for k, g in f.groupby(["t", "season", "catalog"])}
    assert got == SERVED_FLAGS


# Certificate True / False / NA.  Rounds 1-4 are as before issue 2427.  2019-20
# has 275 long rows NA that were False (acquisition and title questions blank);
# 2020-21 has 961 (951 plots given up and 10 others), and 187 long and 33 short
# rows of land allocated by the village council (certificate question blank).
SERVED_CERTIFICATE = {
    ("2008-09", "long rains"): (377, 4749, 2), ("2008-09", "short rains"): (3, 82, 1322),
    ("2010-11", "long rains"): (639, 5399, 0), ("2010-11", "short rains"): (2, 29, 1377),
    ("2012-13", "long rains"): (1034, 6411, 2), ("2012-13", "short rains"): (0, 26, 1666),
    ("2014-15", "long rains"): (921, 4701, 12), ("2014-15", "short rains"): (1, 21, 2052),
    ("2019-20", "long rains"): (315, 1638, 352), ("2019-20", "short rains"): (19, 194, 2),
    ("2020-21", "long rains"): (1123, 4240, 1197), ("2020-21", "short rains"): (139, 668, 38),
}


@pytest.mark.requires_s3
def test_served_certificate(served):
    _, f = served
    c = f["Certificate"].astype("boolean")
    got = {k: (int(g.eq(True).sum()), int(g.eq(False).sum()), int(g.isna().sum()))
           for k, g in c.groupby([f["t"], f["season"]])}
    assert got == SERVED_CERTIFICATE


@pytest.mark.requires_s3
def test_certificate_groups_in_the_released_answers():
    """Rows with no acquisition or title answer, then village-council land with no 28a answer."""
    from lsms_library.local_tools import get_dataframe

    def read(path, *columns):
        return get_dataframe(str(TZ / path), convert_categoricals=False)[list(columns)]

    got = {}
    for name, path, keys, q, catalog, gate in (
            ("2019-20 long", "2019-20/Data/AG_SEC_3A.dta", ["sdd_hhid", "plotnum"], "ag3a", 3885, []),
            ("2020-21 long", "2020-21/Data/ag_sec_3a.dta", ["y5_hhid", "plot_id"], "ag3a", 5639, []),
            ("2020-21 short", "2020-21/Data/ag_sec_3b.dta", ["y5_hhid", "plot_id"], "ag3b", 5639, ["ag3b_00"])):
        d = read(path, *keys, *gate, f"{q}_25", f"{q}_28a", f"{q}_28d").set_index(keys)
        if gate:
            d = d[d["ag3b_00"] == 1]
        colmap = {"acquire": f"{q}_25", "legal_cert": f"{q}_28a", "cert_other": f"{q}_28d"}
        blank = T.certificate_unknown(d, colmap)
        land = T.certificate_unknown(d, colmap, T.CERTIFICATE_UNANSWERED.get(catalog, frozenset())) & ~blank
        assert d.loc[land, f"{q}_25"].eq(4).all() and d.loc[land, f"{q}_28d"].notna().all()
        got[name] = (int(blank.sum()), int(land.sum()))
        if name == "2020-21 long":
            asked = read("2020-21/Data/ag_sec_01.dta", *keys, "ag01_04").set_index(keys)["ag01_04"]
            gone = asked.eq(2).reindex(d.index)
            assert int((blank & gone).sum()) == int(gone.sum()) == 951 and not (land & gone).any()
    assert got == {"2019-20 long": (275, 0), "2020-21 long": (961, 187), "2020-21 short": (0, 33)}


# Issue 2427, long-rains rows: SeasonUse, then StillHeld and its reasons.
SEASON_USE = {
    "2019-20": {"cultivated": 1031, "other": 719, "fallow": 216, "rented_out": 25, "forest": 23,
                "given_out": 16, "<NA>": 275},
    "2020-21": {"cultivated": 3838, "other": 617, "fallow": 848, "rented_out": 70, "forest": 150,
                "given_out": 80, "<NA>": 957},
}
REASONS = {"taken": 303, "given_away": 208, "stopped_renting": 185, "sold": 170, "abandoned": 71,
           "redistributed_by_village": 11, "<NA>": 3}


def _counts(x):
    return x.astype("string").fillna("<NA>").value_counts().to_dict()


@pytest.mark.requires_s3
def test_served_use_and_control(served):
    _, f = served
    long = f["season"] == "long rains"
    for t, want in SEASON_USE.items():
        assert _counts(f.loc[long & (f["t"] == t), "SeasonUse"]) == want
    assert f.loc[~(long & f["t"].isin(SEASON_USE)), CONTROL].isna().all().all()
    y5 = f[long & (f["t"] == "2020-21")]
    assert _counts(y5["StillHeld"]) == {"True": 2834, "False": 951, "<NA>": 2775}
    assert f.loc[f["t"] != "2020-21", CONTROL[1:]].isna().all().all()
    gone = y5["StillHeld"].astype("boolean").eq(False).fillna(False)
    assert _counts(y5.loc[gone, "NoLongerHeldReason"]) == REASONS
    assert y5.loc[~gone, "NoLongerHeldReason"].isna().all()
    # A plot given up has neither an area nor a use; it keeps its row.
    assert y5.loc[gone, ["Area", "SelfReportedArea", "SeasonUse"]].isna().all().all()
    assert y5.loc[gone, "Certificate"].isna().all()
    # The same question as Fallow and as Tenure's rented_out override.
    modern = f[long & f["t"].isin(SEASON_USE)]
    assert (modern["SeasonUse"].eq("fallow").fillna(False)
            == modern["Fallow"].astype("boolean").fillna(False)).all()
    assert (modern["SeasonUse"].isin(["rented_out", "given_out"]).fillna(False)
            == modern["Tenure"].eq("rented_out").fillna(False)).all()
    # 2019-20: earlier plots with neither area nor use, and four new plots.  The
    # release does not say why, so nothing marks them.
    y4 = f[long & (f["t"] == "2019-20")]
    assert int((y4["Area"].isna() & y4["SeasonUse"].isna()).sum()) == 274


# Served Tenure by wave, cold build 2026-12-22, after the rulings of that day
# (round 4 to 2020-21: 6 USED FREE OF CHARGE -> use_right, 9 SHARED - OWN ->
# part_owned; 1,338 rows were other_tenure and 30 sharecropped_out).
SERVED_TENURE = {
    "2008-09": {"owned": 4232, "part_owned": 30, "rented_in": 296, "rented_out": 68, "sharecropped_in": 6,
                "use_right": 579, "<NA>": 1324},
    "2010-11": {"owned": 4992, "part_owned": 48, "rented_in": 218, "rented_out": 116, "sharecropped_in": 3,
                "use_right": 692, "<NA>": 1377},
    "2012-13": {"owned": 6156, "part_owned": 40, "rented_in": 303, "rented_out": 132, "sharecropped_in": 4,
                "use_right": 837, "<NA>": 1667},
    "2014-15": {"communal": 299, "inherited": 2360, "other_tenure": 96, "owned": 1651, "part_owned": 22,
                "rented_in": 471, "rented_out": 99, "use_right": 658, "<NA>": 2052},
    "2019-20": {"communal": 96, "inherited": 812, "other_tenure": 173, "owned": 720, "part_owned": 4,
                "rented_in": 197, "rented_out": 41, "use_right": 202, "<NA>": 275},
    "2020-21": {"communal": 404, "inherited": 2342, "other_tenure": 314, "owned": 2177, "part_owned": 4,
                "rented_in": 573, "rented_out": 151, "sharecropped_in": 2, "use_right": 478, "<NA>": 960},
}


@pytest.mark.requires_s3
def test_served_tenure_by_wave(served):
    _, f = served
    got = {t: g["Tenure"].astype("string").fillna("<NA>").value_counts().to_dict() for t, g in f.groupby("t")}
    assert got == SERVED_TENURE
    # Ownership comes from the code, not the label: part_owned is owned, use_right is not.
    assert f.loc[f["Tenure"] == "part_owned", "Owned"].astype("boolean").eq(True).all()
    assert f.loc[f["Tenure"] == "use_right", "Owned"].astype("boolean").eq(False).all()


def test_nb_plots_counts_a_plot_once_per_household_and_wave():
    # Ruling S2-Q10 (2026-12-22): distinct plot_id per (t, i), so a plot described
    # in both seasons counts once.  A row with no plot key still counts once.
    idx = pd.MultiIndex.from_tuples([
        ("h1", "2008-09", "1", "long rains"), ("h1", "2008-09", "1", "short rains"),
        ("h1", "2008-09", "2", "long rains"), ("h2", "2008-09", "1", "short rains"),
        ("h2", "2010-11", "1", "long rains"), ("h3", "2010-11", None, "long rains"),
        ("h3", "2010-11", None, "short rains")], names=["i", "t", "plot_id", "season"])
    got = nb_plots(pd.DataFrame({"Area": range(7)}, index=idx))
    assert got.index.names == ["t", "i"] and str(got["Nb_plots"].dtype) == "int64"
    assert got["Nb_plots"].to_dict() == {
        ("2008-09", "h1"): 2, ("2008-09", "h2"): 1, ("2010-11", "h2"): 1, ("2010-11", "h3"): 2}
    # Without a plot level the count is of rows, as before.
    flat = pd.DataFrame({"Area": range(3)}, index=pd.MultiIndex.from_tuples(
        [("h1", "2008-09"), ("h1", "2008-09"), ("h2", "2008-09")], names=["i", "t"]))
    assert nb_plots(flat)["Nb_plots"].tolist() == [2, 1]


def _held(values, keys):
    return pd.DataFrame({"StillHeld": pd.array(values, dtype="boolean")}, index=pd.MultiIndex.from_tuples(
        keys, names=["i", "t", "plot_id", "season"]))


def test_nb_plots_leaves_out_plots_given_up():
    # Issue 2427.  NA counts; False does not, in any season; h2 gave up its only plot.
    df = _held([True, False, None, None, None, False], [
        ("h1", "w", "1", "long rains"), ("h1", "w", "2", "long rains"), ("h1", "w", "2", "short rains"),
        ("h1", "w", "3", "long rains"), ("h3", "w", None, "long rains"), ("h2", "w", "1", "long rains")])
    got = nb_plots(df)
    assert got["Nb_plots"].to_dict() == {("w", "h1"): 2, ("w", "h3"): 1}  # no row for h2, not 0
    assert str(got["Nb_plots"].dtype) == "int64"
    assert got.attrs["given_up_excluded"] == {"plots": 2, "households_lost": 1}
    assert got.attrs["farm_level_excluded"] == {"rows": 0, "households_lost": 0}
    pd.testing.assert_frame_equal(got, nb_plots(df.astype({"StillHeld": object})))


def test_nb_plots_reads_still_held_saved_as_text():
    keys = [("h1", "w", "1", "long rains"), ("h1", "w", "2", "long rains"), ("h1", "w", "3", "long rains")]
    df = _held([True, False, None], keys)
    want = nb_plots(df)
    assert want["Nb_plots"].tolist() == [2]
    for text in (["True", "False", None], ["true", " FALSE ", ""], ["1.0", "0.0", "nan"]):
        pd.testing.assert_frame_equal(nb_plots(df.assign(StillHeld=text)), want)
    with pytest.raises(ValueError, match="StillHeld has values.*no"):
        nb_plots(df.assign(StillHeld=["yes", "no", None]))


def test_nb_plots_missing_plot_key_given_up_takes_no_other_row_with_it():
    # Two rows of h1 have no plot key: only the one that says False goes.
    df = _held([False, None, True], [("h1", "w", None, "long rains"), ("h1", "w", None, "short rains"),
                                     ("h1", "w", "1", "long rains")])
    assert nb_plots(df)["Nb_plots"].tolist() == [2]


def _guide_blocks():
    text = (ROOT / "docs/guide/tanzania-plots.md").read_text()
    return re.findall(r"```python\n(.*?)```", text, flags=re.S)


def _run_guide_zeros():
    block = next(b for b in _guide_blocks() if "fill_value=0" in b)
    names = {"ll": ll}
    exec(block, names)  # carries its own assertion that the total stays the same
    return names


def test_guide_zero_example_keeps_the_total(monkeypatch):
    plots = _held([True, False, None, False], [
        ("h1", "w", "1", "long rains"), ("h1", "w", "2", "long rains"),
        ("h2", "w", "1", "long rains"), ("h3", "w", "1", "long rains")])
    sample = pd.DataFrame({"weight": 1.0}, index=pd.MultiIndex.from_product(
        [["h1", "h2", "h3", "h4"], ["w"]], names=["i", "t"]))  # as served

    class Fake:
        def __init__(self, name):
            assert name == "Tanzania"

        def plot_features(self):
            return plots

        def sample(self):
            return sample

    monkeypatch.setattr(ll, "Country", Fake)
    names = _run_guide_zeros()
    # h3 gave up its only plot and h4 lists none.
    assert names["with_zeros"]["Nb_plots"].to_dict() == {
        ("w", "h1"): 1, ("w", "h2"): 1, ("w", "h3"): 0, ("w", "h4"): 0}
    # What the guide warns about: sample()'s own order gives 0 everywhere.
    assert names["counts"].reindex(sample.index, fill_value=0)["Nb_plots"].sum() == 0


@pytest.mark.requires_s3
def test_guide_zero_example_on_served_tables():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        got = _run_guide_zeros()["with_zeros"]["Nb_plots"].xs("2020-21", level="t")
    assert (int(got.sum()), int(got.eq(0).sum())) == (5609, 1880)


def test_nb_plots_without_a_false_answer_is_unchanged():
    df = _held([True, None, None], [("h1", "w", "1", "long rains"), ("h1", "w", "1", "short rains"),
                                    ("h2", "w", "1", "long rains")])
    got, plain = nb_plots(df), nb_plots(df.drop(columns="StillHeld"))
    pd.testing.assert_frame_equal(got, plain)
    assert got.attrs == plain.attrs == {"farm_level_excluded": {"rows": 0, "households_lost": 0}}


def test_nb_plots_farm_level_row_beside_a_plot_given_up():
    df = _held([None, False, False], [("h1", "w", "Farm-level", "long rains"), ("h1", "w", "1", "long rains"),
                                      ("h2", "w", "1", "long rains")])
    got = nb_plots(df)
    assert got.empty
    assert got.attrs["farm_level_excluded"] == {"rows": 1, "households_lost": 1}
    assert got.attrs["given_up_excluded"] == {"plots": 2, "households_lost": 2}


# Sum of nb_plots by wave over served plot_features, cold build 2026-12-22 (S2-Q9
# and S2-Q10): 40,753 plot-seasons, 33,286 plots.  Counting rows gave 6,535,
# 7,446, 9,139, 7,708, 2,520 and 7,405.
NB_PLOTS = {"2008-09": 5215, "2010-11": 6076, "2012-13": 7474, "2014-15": 5656,
            "2019-20": 2305, "2020-21": 5609}
# 2020-21 listed 6,560; 951 were given up, all the plots of 100 households (issue 2427).


@pytest.mark.requires_s3
def test_served_nb_plots_counts_each_plot_once(served):
    frame, _ = served
    got = nb_plots(frame)
    assert len(got) == 14874
    assert got.attrs["given_up_excluded"] == {"plots": 951, "households_lost": 100}
    assert got.groupby(level="t")["Nb_plots"].sum().to_dict() == NB_PLOTS


@pytest.mark.requires_s3
def test_served_area_sits_once_per_plot(served):
    _, f = served
    assert f[f["Area"].notna()].groupby(["t", "i", "plot_id"]).size().max() == 1
    keyed = f["Derivation"].fillna("").str.contains(AREA, regex=False)
    assert (f.loc[keyed, "Area"] == f.loc[keyed, "SelfReportedArea"]).all()


@pytest.mark.requires_s3
def test_served_households_are_in_sample(served):
    _, f = served
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sample = ll.Country("Tanzania").sample().reset_index()
    keys = set(zip(sample["t"], sample["i"]))
    assert all(k in keys for k in zip(f["t"], f["i"]))


@pytest.mark.requires_s3
@pytest.mark.parametrize("key, wave", [(AREA, "2010-11"), (AREA, "2014-15"), (AREA, "2019-20"), (FIX, None)])
def test_derivation_inputs_join_the_keyed_rows(served, key, wave):
    _, f = served
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        x = ll.Country("Tanzania").derivation_inputs(key, wave=wave).reset_index()
    keyed = f[f["Derivation"].fillna("").str.contains(key, regex=False)]
    if wave:
        keyed = keyed[keyed["t"] == wave]
    assert len(keyed)
    inputs = set(zip(x["t"], x["i"], x["plot_id"], x["season"]))
    assert set(zip(keyed["t"], keyed["i"], keyed["plot_id"], keyed["season"])) <= inputs
