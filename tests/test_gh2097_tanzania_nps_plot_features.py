"""Tanzania plot_features for both seasons and NPS rounds 1-4 (GH #2097, ruling A2).

The config tier runs the builder's pure functions on invented frames.  The
served tier (S3) pins the cold build's counts by round, sample and season.
"""
import ast
import csv
import importlib.util
import inspect
from pathlib import Path
import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.paths import countries_root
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
    assert literals == expected + [T.COVER.path]
    with pytest.raises(ValueError, match="sealed manifest"):
        T.build_round_plot_features(tuple(expected[:-1]), T.COVER.path)


def test_tenure_status_codes_map_to_canonical_spellings(codes):
    assert codes["harmonize_tenure_status"] == {
        1: "owned", 2: "use_right", 3: "rented_in", 4: "sharecropped_in", 5: "part_owned"}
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
    assert got["Tenure"].tolist() == ["inherited", "sharecropped_out", "other_tenure", "rented_in", "inherited", pd.NA]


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
    # Plot 2: selected, no 3B row.  Plot 4: selected, a 3B row with no answer.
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


def test_modern_short_rows_take_3b_answers_and_no_area(plot_features_for_wave):
    sec02, sec3a, sec3b = _modern()
    # 2019-20 has no 3B gate question: any 3B answer is the module's yes.
    out, report = T.modern_plot_features("2019-20", 3885, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                                         ("ag2a_05a", None), plot_features_for_wave, MEMBERS)
    long = out.xs("long rains", level="season").droplevel("t")
    short = out.xs("short rains", level="season").droplevel("t")
    base = plot_features_for_wave("2019-20", sec02, sec3a, COLMAP).droplevel("t")
    pd.testing.assert_frame_equal(long.drop(columns=["SourceMember", "Derivation"]), base,
                                  check_dtype=False)
    assert long["Derivation"].tolist() == [pd.NA, AREA, AREA, AREA]
    # Union (ruling 2026-12-21): roster yes on 1, 2, 4; 3B answers on 1 and 3.
    assert sorted(short.index) == [("s1", "1"), ("s1", "2"), ("s1", "3"), ("s1", "4")]
    assert short["Area"].isna().all() and short["SelfReportedArea"].isna().all()
    assert short["SourceMember"].to_dict() == {
        ("s1", "1"): f"{RB}+{MB}", ("s1", "2"): RB, ("s1", "3"): MB, ("s1", "4"): RB}
    for plot in ("1", "3"):
        assert short.loc[("s1", plot), "Tenure"] == "rented_in"
        assert short.loc[("s1", plot), "Irrigated"] == True  # noqa: E712
    # Unasked is NA: the coding alone would serve plot 4 Certificate False.
    assert short.loc[[("s1", "2"), ("s1", "4")], list(T.ATTRIBUTES)].isna().all().all()
    assert {k: report[k] for k in ("roster_yes", "module_yes", "both", "roster_only", "module_only",
                                   "short_rows", "3b_answers_not_served", "short_rows_without_3b_answer",
                                   "short_rows_masked_unanswered", "module_rule")} == {
        "roster_yes": 3, "module_yes": 2, "both": 1, "roster_only": 2, "module_only": 1,
        "short_rows": 4, "3b_answers_not_served": 0, "short_rows_without_3b_answer": 2,
        "short_rows_masked_unanswered": 2, "module_rule": "any 3B answer"}

    def drifted(*args):
        frame = plot_features_for_wave(*args)
        return frame.assign(Area=frame["Area"] * 2)

    with pytest.raises(ValueError, match="derive_plot_area disagrees"):
        T.modern_plot_features("2019-20", 3885, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                               ("ag2a_05a", None), drifted, MEMBERS)


def test_modern_union_names_the_instruments_that_said_yes(plot_features_for_wave):
    sec02, sec3a, sec3b = _modern()
    nan = float("nan")
    # Plot 5: the roster says no, the module's gate says yes.
    sec02 = pd.concat([sec02, pd.DataFrame({"sdd_hhid": ["s1"], "plotnum": [5], "ag2a_04": [1.0],
                                            "ag2a_09": [nan], "ag2a_05a": [2]})], ignore_index=True)
    sec3a = pd.concat([sec3a, sec3a.iloc[[0]].assign(plotnum=5)], ignore_index=True)
    sec3b = pd.concat([sec3b, sec3b.iloc[[0]].assign(plotnum=5)], ignore_index=True)
    # Plot 3 answers 3B but both instruments say no: not served.
    sec3b = sec3b.assign(ag3b_00=[1, 2, nan, 1])
    out, report = T.modern_plot_features("2020-21", 3885, sec02, sec3a, sec3b, COLMAP, COLMAP3B,
                                         ("ag2a_05a", "ag3b_00"), plot_features_for_wave, MEMBERS)
    short = out.xs("short rains", level="season").droplevel("t")
    assert short["SourceMember"].to_dict() == {
        ("s1", "1"): f"{RB}+{MB}", ("s1", "2"): RB, ("s1", "4"): RB, ("s1", "5"): MB}
    assert short.loc[("s1", "5"), "Tenure"] == "rented_in"
    assert {k: report[k] for k in ("both", "roster_only", "module_only", "3b_answers_not_served",
                                   "module_rule")} == {
        "both": 1, "roster_only": 2, "module_only": 1, "3b_answers_not_served": 1,
        "module_rule": "ag3b_00 == 1"}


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
    # Ruling 2026-12-21: 11 (other) is NA in every round, as TZA_NPS4.do.  A
    # code-11 plot keeps its title answers (28d in 1-5 is a document).  A blank
    # acquisition answer is still served Certificate False (kept; residual).
    assert got["Owned"].tolist() == [pd.NA, pd.NA, False, pd.NA, True]
    assert got["Certificate"].tolist() == [pd.NA, True, False, False, True]
    assert got["Tenure"].tolist()[:2] == ["other_tenure", "other_tenure"]


# --- served (S3) -------------------------------------------------------------------

SERVED = {  # (t, season, catalog): (rows, households), cold build 2026-12-21 (union gate)
    ("2008-09", "long rains", "76"): (5128, 2284), ("2008-09", "short rains", "76"): (1407, 797),
    ("2010-11", "long rains", "1050"): (6038, 2630), ("2010-11", "short rains", "1050"): (1408, 770),
    ("2012-13", "long rains", "2252"): (7447, 3300), ("2012-13", "short rains", "2252"): (1692, 957),
    ("2014-15", "long rains", "2862"): (4275, 2090), ("2014-15", "short rains", "2862"): (1608, 960),
    ("2014-15", "long rains", "3455"): (1359, 622), ("2014-15", "short rains", "3455"): (466, 274),
    ("2019-20", "long rains", "3885"): (2305, 1087), ("2019-20", "short rains", "3885"): (412, 277),
    ("2020-21", "long rains", "5639"): (6560, 2929), ("2020-21", "short rains", "5639"): (1573, 1014),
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
