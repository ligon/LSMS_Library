"""GH #2187: Niger ECVMA (2011-12, 2014-15) Section 1 parcel areas in ``plot_features``.

Ruling @ligon 2026-12-21 (P7 (a)): Niger's EHCVM area rule -- GPS where the
parcel is flagged measured, else the farmer's estimate, then the (0, 1000] ha
clamp -- with three changes: 999999 in either area (and 2014-15's one GPS
999998, ruled the same day, and its 39 GPS 999s, ruled 2026-12-22) is
decoded as missing at the read (tier B,
``Niger/_/missing_codes.yml``); a GPS 0 on a parcel flagged
measured is no reading; ``MeasuredArea`` and ``GPSMeasured`` are served beside
``Area``.  Passage 1 only, one row per parcel.

1. the rule, on synthetic rosters (data-free; ``niger.py`` is import-safe);
2. the wiring: scripts, registry, decisions, scheme (data-free);
3. the decode and the section 2E ``{field}_{parcel}`` correspondence,
   split households included, on the held files (data-gated);
4. the served table (data-gated; warm cache only, never cold-builds).
"""
from __future__ import annotations

import ast
import hashlib
import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

NIGER = countries_root() / "Niger"
OLD = ("2011-12", "2014-15")
COLMAP = dict(passage="passage", field_no="f", parcel_no="p",
              area_est="est", area_gps="gps", gps_measured="flag",
              tenure="ten", document="doc", soil="soil",
              water_rain="rain", water_dry="dry", water_dry2="dry2")
#: Section 1 attribute answers for a synthetic 2011-12 parcel: owned, no
#: document, sandy, rain-fed with no contre-saison source.
ATTRS = dict(ten=1, doc=5, soil=1, rain=5, dry=6, dry2=np.nan)

#: Per wave: Section 1 roster, its colmap, section 2E (crop_production's plot
#: key), 2E's field / parcel columns.
SOURCES = {
    "2011-12": ("Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p1_en.dta",
                dict(passage="passage", field_no="as01q03", parcel_no="as01q05",
                     area_est="as01q08", area_gps="as01q09", gps_measured="as01q13",
                     tenure="as01q16", document="as01q18", soil="as01q23",
                     water_rain="as01q39", water_dry="as01q34a", water_dry2="as01q38a"),
                "Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta", ("as02eq01", "as02eq03")),
    "2014-15": ("Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS1P1.dta",
                dict(passage="PASSAGE", field_no="AS01Q01", parcel_no="AS01Q03",
                     area_est="AS01Q06", area_gps="AS01Q07", gps_measured="AS01Q11",
                     tenure="AS01Q14", document="AS01Q15", soil="AS01Q23",
                     water_main="AS01Q31", water_other_used="AS01Q35", water_second="AS01Q36"),
                "Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta", ("AS02EQ01", "AS02EQ03")),
}


def _niger():
    spec = importlib.util.spec_from_file_location("niger_2187", NIGER / "_" / "niger.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def niger():
    return _niger()


COLMAP_2014 = {**{k: v for k, v in COLMAP.items() if not k.startswith("water_")},
               "water_main": "main", "water_other_used": "other", "water_second": "second"}
ATTRS_2014 = dict(ten=1, doc=5, soil=1, main=5, other=2, second=np.nan)


def _build(niger, rows, t="2011-12", **attrs):
    """rows: (hh, passage, field, parcel, estimate m2, gps m2, flag); every
    parcel gets the Section 1 answers ATTRS (2014-15: ATTRS_2014), as
    overridden by ``attrs`` (scalars or one value per row)."""
    colmap = COLMAP if t == "2011-12" else COLMAP_2014
    base = ATTRS if t == "2011-12" else ATTRS_2014
    area_cols = [colmap[k] for k in ("passage", "field_no", "parcel_no", "area_est",
                                     "area_gps", "gps_measured")]
    src = pd.DataFrame([r[1:] for r in rows], columns=area_cols,
                       index=range(100, 100 + len(rows)))
    for col, value in {**base, **attrs}.items():
        src[col] = value
    hh = pd.Series([r[0] for r in rows], index=src.index)
    return niger.plot_features_for_ecvma(t, src, hh, colmap)


def _row(df, i, plot):
    return df.loc[(df.index.get_level_values("i") == i)
                  & (df.index.get_level_values("plot_id") == plot)].iloc[0]


# --------------------------------------------------------------------------
# 1. the rule (data-free)
# --------------------------------------------------------------------------

def test_measured_reading_is_area_and_measured_area(niger):
    r = _row(_build(niger, [("1", 1, 1, 1, 5000, 12345, 1)]), "1", "1_1")
    assert r["Area"] == pytest.approx(1.2345) and r["MeasuredArea"] == pytest.approx(1.2345)
    assert r["AreaSelfReported"] == pytest.approx(0.5)
    assert bool(r["GPSMeasured"])
    assert r["AreaUnit"] == "square metres"


def test_measured_zero_is_no_reading_and_area_takes_the_estimate(niger):
    r = _row(_build(niger, [("1", 1, 1, 1, 5000, 0, 1)]), "1", "1_1")
    assert r["Area"] == pytest.approx(0.5)
    assert pd.isna(r["MeasuredArea"]) and bool(r["GPSMeasured"])


def test_decoded_code_on_a_measured_parcel_falls_back(niger):
    # 999999 arrives as NA (decoded at the read).
    r = _row(_build(niger, [("1", 1, 1, 1, 5000, np.nan, 1)]), "1", "1_1")
    assert r["Area"] == pytest.approx(0.5) and pd.isna(r["MeasuredArea"])


def test_unmeasured_parcel_does_not_use_a_positive_reading(niger):
    r = _row(_build(niger, [("1", 1, 1, 1, 5000, 8000, 2)]), "1", "1_1")
    assert r["Area"] == pytest.approx(0.5) and pd.isna(r["MeasuredArea"])
    assert not pd.isna(r["GPSMeasured"]) and not bool(r["GPSMeasured"])


def test_flag_code_9_is_NA(niger):
    r = _row(_build(niger, [("1", 1, 1, 1, 5000, 8000, 9)]), "1", "1_1")
    assert pd.isna(r["GPSMeasured"]) and pd.isna(r["MeasuredArea"])
    assert r["Area"] == pytest.approx(0.5)


def test_no_area_at_all_is_NA_with_no_unit(niger):
    df = _build(niger, [("1", 1, 1, 1, np.nan, 0, 1), ("1", 1, 2, 1, 0, np.nan, 2)])
    assert df["Area"].isna().all() and df["AreaUnit"].isna().all()
    assert df["AreaSelfReported"].isna().all()  # a zero estimate is clamped


def test_clamp_applies_after_the_choice(niger):
    # 10,000,001 m^2 is just over 1000 ha: NA, and no fallback (EHCVM rule).
    r = _row(_build(niger, [("1", 1, 1, 1, 5000, 10_000_001, 1)]), "1", "1_1")
    assert pd.isna(r["Area"]) and pd.isna(r["MeasuredArea"])


@pytest.mark.parametrize("code", [999999, 999998])
@pytest.mark.parametrize("column", ["est", "gps"])
def test_an_undecoded_code_raises(niger, column, code):
    row = {"est": 5000, "gps": 8000}
    row[column] = code
    with pytest.raises(ValueError, match="did not fire"):
        _build(niger, [("1", 1, 1, 1, row["est"], row["gps"], 1)])


@pytest.mark.parametrize("t,column,raises", [
    ("2014-15", "gps", True),       # the 2014-15 GPS field's code (ruling 2026-12-22)
    ("2014-15", "est", False),      # a 999 m^2 estimate is an area
    ("2011-12", "gps", False),      # 2011-12's GPS field has no such code
    ("2011-12", "est", False)])
def test_999_is_a_code_in_the_2014_gps_field_only(niger, t, column, raises):
    row = {"est": 5000, "gps": 8000}
    row[column] = 999
    rows = [("1", 1, 1, 1, row["est"], row["gps"], 1)]
    if raises:
        with pytest.raises(ValueError, match="did not fire"):
            _build(niger, rows, t=t)
    else:
        r = _build(niger, rows, t=t).iloc[0]
        assert r["Area"] == pytest.approx(0.0999 if column == "gps" else 0.8)


@pytest.mark.parametrize("t,raises", [("2011-12", True), ("2014-15", False)])
def test_1_is_a_code_in_the_2011_gps_field_only(niger, t, raises):
    """GH #2364, ruling 2026-12-23."""
    rows = [("1", 1, 1, 1, 13375, 1, 1)]
    if raises:
        with pytest.raises(ValueError, match="did not fire"):
            _build(niger, rows, t=t)
    else:
        assert _build(niger, rows, t=t).iloc[0]["Area"] == pytest.approx(0.0001)


def test_a_row_outside_passage_1_raises(niger):
    with pytest.raises(ValueError, match="passage 1"):
        _build(niger, [("1", 1, 1, 1, 5000, 8000, 1), ("1", 2, 1, 2, 5000, 8000, 1)])


def test_a_repeated_parcel_raises(niger):
    with pytest.raises(ValueError, match="repeated"):
        _build(niger, [("1", 1, 1, 1, 5000, 8000, 1), ("1", 1, 1, 1, 6000, 9000, 1)])


def test_declared_dtypes_and_soil_fertility_NA(niger):
    df = _build(niger, [("1", 1, 1, 1, 5000, 8000, 1), ("2", 1, 3, 2, 7000, 0, 2)], t="2014-15")
    assert list(df.index.names) == ["t", "i", "plot_id"]
    assert df.index.get_level_values("plot_id").tolist() == ["1_1", "3_2"]
    for col in ("Tenure", "TenureSystem", "SoilType", "SoilFertility"):
        assert str(df[col].dtype) == "string"
    assert df["SoilFertility"].isna().all()  # neither ECVMA wave asks it
    for col in ("PlotCertificate", "Irrigated", "GPSMeasured"):
        assert str(df[col].dtype) == "boolean"
    for col in ("Area", "AreaSelfReported", "MeasuredArea"):
        assert str(df[col].dtype) == "float64"


# --------------------------------------------------------------------------
# 1b. Section 1 attributes (data-free; second ruling 2026-12-21)
# --------------------------------------------------------------------------

ONE = [("1", 1, 1, 1, 5000, 8000, 1)]


def _one(niger, t="2011-12", **attrs):
    return _build(niger, ONE, t=t, **attrs).iloc[0]


@pytest.mark.parametrize("code,label", [(1, "owned"), (2, "rented_in"), (3, "other_tenure"),
                                        (4, "use_right"), (5, "other_tenure")])
def test_tenure_2011_uses_the_questionnaire_codes_not_the_french_labels(niger, code, label):
    # 2 is Location and 4 Pret gratuit (questionnaire, English labels, the
    # Q1.22 skip); the French release's labels swap them.
    assert _one(niger, ten=code)["Tenure"] == label


@pytest.mark.parametrize("code,label", [(1, "owned"), (2, "owned"), (3, "rented_in"),
                                        (4, "other_tenure"), (5, "use_right"), (6, "other_tenure")])
def test_tenure_2014(niger, code, label):
    assert _one(niger, t="2014-15", ten=code)["Tenure"] == label


@pytest.mark.parametrize("code,certificate,system", [
    (1, True, "freehold"), (2, True, "customary"), (3, True, None),
    (4, None, None),                # autre document: NA, as EHCVM's Autre (2026-12-22)
    (5, False, None), (9, None, None), (np.nan, None, None)])
@pytest.mark.parametrize("t", OLD)
def test_land_document(niger, t, code, certificate, system):
    r = _one(niger, t=t, doc=code)
    assert (None if pd.isna(r["PlotCertificate"]) else bool(r["PlotCertificate"])) == certificate
    assert (None if pd.isna(r["TenureSystem"]) else r["TenureSystem"]) == system


@pytest.mark.parametrize("code,label", [(1, "sandy"), (2, "loam"), (3, "clay"),
                                        (4, "hardpan"), (5, "other"), (9, None)])
@pytest.mark.parametrize("t", OLD)
def test_soil(niger, t, code, label):
    r = _one(niger, t=t, soil=code)
    assert (None if pd.isna(r["SoilType"]) else r["SoilType"]) == label


@pytest.mark.parametrize("rain,dry,dry2,expected", [
    (5, 6, np.nan, False),          # rain-fed, no contre-saison source
    (2, 6, np.nan, True),           # a well in the rainy season
    (5, 1, np.nan, True),           # a river in the contre-saison
    (7, 4, 2, True),                # contre-saison only, from a dam
    (5, 5, 3, True),                # second contre-saison source a borehole
    # Matched to EHCVM (ruling 2026-12-22):
    (5, 5, np.nan, True),           # "autre" contre-saison source: an irrigation source
    (7, 5, np.nan, True),           # the same, the parcel not cropped in the rains
    (5, 6, 5, True),                # "autre" as the second contre-saison source
    (6, 6, np.nan, None),           # "autre" rainy-season source: no follow-up says
    (6, 1, np.nan, True),           # ... unless a contre-saison source is a source
    (7, 6, np.nan, False),          # non concerne in both seasons
    (9, 6, np.nan, None),           # manquant
    (5, 9, np.nan, None),
])
def test_irrigated_2011(niger, rain, dry, dry2, expected):
    r = _one(niger, rain=rain, dry=dry, dry2=dry2)
    assert (None if pd.isna(r["Irrigated"]) else bool(r["Irrigated"])) is expected


@pytest.mark.parametrize("main,other,second,expected", [
    (5, 2, np.nan, False),          # rain, no other source
    (1, np.nan, np.nan, True),      # a river
    (4, 2, np.nan, True),           # a dam
    (5, 1, 3, True),                # rain, and a borehole as well
    # Matched to EHCVM (ruling 2026-12-22); 2014-15 routes "autre" past the
    # irrigation-method question, so it does not say:
    (5, 1, 5, None),                # rain, and an "autre" second source
    (2, 1, 5, True),                # a well, and an "autre" second source
    (6, np.nan, np.nan, None),      # "autre" main source
    (7, np.nan, np.nan, False),     # non concerne (parcel not worked)
    (7, 2, np.nan, False),
    (5, 9, np.nan, None),           # manquant
    (9, 9, 9, None),
])
def test_irrigated_2014(niger, main, other, second, expected):
    r = _one(niger, t="2014-15", main=main, other=other, second=second)
    assert (None if pd.isna(r["Irrigated"]) else bool(r["Irrigated"])) is expected


@pytest.mark.parametrize("t,column,code", [
    ("2011-12", "ten", 6), ("2014-15", "ten", 7), ("2011-12", "doc", 6), ("2014-15", "soil", 6),
    ("2011-12", "rain", 8), ("2011-12", "dry", 7), ("2011-12", "dry2", 6),
    ("2014-15", "main", 8), ("2014-15", "other", 3), ("2014-15", "second", 6),
    ("2011-12", "ten", 1.5)])
def test_a_code_outside_its_map_raises(niger, t, column, code):
    with pytest.raises(ValueError, match="outside its map"):
        _build(niger, ONE, t=t, **{column: code})


def test_a_wave_without_maps_raises(niger):
    src = pd.DataFrame([(1, 1, 1, 5000, 8000, 1)],
                       columns=["passage", "f", "p", "est", "gps", "flag"], index=[100])
    for col, value in ATTRS.items():
        src[col] = value
    with pytest.raises(ValueError, match="no ECVMA Section 1 code maps"):
        niger.plot_features_for_ecvma("2018-19", src, pd.Series(["1"], index=[100]), COLMAP)


def test_ecvma_and_ehcvm_frames_concat_and_round_trip_through_parquet(niger, tmp_path):
    """A frame without GPSMeasured / MeasuredArea (the EHCVM waves until the
    second ruling) concatenated with one that has them must still serialise
    (pyarrow) with a Boolean flag."""
    old = _build(niger, [("1", 1, 1, 1, 5000, 8000, 1), ("2", 1, 1, 1, 5000, 8000, 9)])
    new = old.drop(columns=["MeasuredArea", "GPSMeasured"]).rename(
        index={"2011-12": "2018-19"}, level="t")
    both = pd.concat([old, new])
    both.to_parquet(tmp_path / "pf.parquet")
    back = pd.read_parquet(tmp_path / "pf.parquet")
    assert back["GPSMeasured"].dropna().map(bool).tolist() == [True]
    assert back["MeasuredArea"].notna().sum() == 1


#: An EHCVM s16a roster (2018-19 / 2021-22 column names), one row per parcel:
#: (menage, field, parcel, estimate, estimate unit, GPS ha, GPS flag).
EHCVM_COLMAP = dict(grappe="grappe", menage="menage", field_no="s16aq02",
                    parcel_no="s16aq03", area_gps="s16aq47", gps_measured="s16aq45",
                    area_est="s16aq09a", area_est_unit="s16aq09b")


def _build_ehcvm(niger, rows, t="2018-19"):
    # The harmonize_* tables resolve from a wave script's cwd.
    import os
    here = os.getcwd()
    os.chdir(NIGER / t / "_")
    try:
        return _build_ehcvm_frame(niger, rows, t)
    finally:
        os.chdir(here)


def _build_ehcvm_frame(niger, rows, t):
    src = pd.DataFrame([(1,) + r for r in rows],
                       columns=["grappe", "menage", "s16aq02", "s16aq03", "s16aq09a",
                                "s16aq09b", "s16aq47", "s16aq45"])
    src["s16aq45"] = src["s16aq45"].astype("Int64")
    src["s16aq09b"] = src["s16aq09b"].astype("Int64")
    return niger.plot_features_for_wave(t, src, EHCVM_COLMAP)


def test_ehcvm_measured_area_is_the_gps_reading_alone(niger):
    """Ruling 2026-12-21: the EHCVM waves serve GPSMeasured (s16aq45) and
    MeasuredArea (s16aq47 on a parcel flagged measured), under Area's own
    GH #327 clamp; Area is computed as before."""
    df = _build_ehcvm(niger, [
        (1, 1, 1, 2.0, 1, 1.5, 1),         # measured: the reading
        (2, 1, 1, 2.0, 1, np.nan, 1),      # flagged, no reading: Area from the estimate
        (3, 1, 1, 2.0, 1, 0.0, 1),         # a 0 reading: the clamp rejects it
        (4, 1, 1, 2.0, 1, 1500.0, 1),      # above 1,000 ha: rejected
        (5, 1, 1, 5000, 2, np.nan, 2),     # not measured: m^2 estimate
        (6, 1, 1, 2.0, 1, np.nan, pd.NA),  # flag blank
    ])
    area, measured, flag = df["Area"], df["MeasuredArea"], df["GPSMeasured"]
    assert area.iloc[0] == 1.5 and measured.iloc[0] == 1.5 and bool(flag.iloc[0])
    assert area.iloc[1] == 2.0 and pd.isna(measured.iloc[1]) and bool(flag.iloc[1])
    assert pd.isna(area.iloc[2]) and pd.isna(measured.iloc[2])
    assert pd.isna(area.iloc[3]) and pd.isna(measured.iloc[3])
    assert area.iloc[4] == pytest.approx(0.5) and pd.isna(measured.iloc[4])
    assert pd.notna(flag.iloc[4]) and not bool(flag.iloc[4])
    assert pd.isna(flag.iloc[5]) and pd.isna(measured.iloc[5])
    assert int(measured.notna().sum()) == 1
    assert str(flag.dtype) == "boolean" and str(measured.dtype) == "float64"


def test_ehcvm_measured_area_is_area_wherever_served(niger):
    df = _build_ehcvm(niger, [(k, 1, 1, 1.0 + k, 1, 0.5 * k, 1 if k % 2 else 2)
                              for k in range(1, 9)])
    m = df["MeasuredArea"].notna()
    assert int(m.sum()) == 4
    assert (df.loc[m, "Area"] == df.loc[m, "MeasuredArea"]).all()
    assert (df.loc[~m, "Area"] == df.loc[~m, "AreaSelfReported"]).all()


# --------------------------------------------------------------------------
# 2. the wiring (data-free)
# --------------------------------------------------------------------------

@pytest.mark.parametrize("wave", OLD)
def test_wave_script_reads_section_1_with_its_colmap(wave):
    rel, colmap, _, _ = SOURCES[wave]
    tree = ast.parse((NIGER / wave / "_" / "plot_features.py").read_text())
    reads = {n.targets[0].id: n.value for n in ast.walk(tree) if isinstance(n, ast.Assign)
             and getattr(getattr(n.value, "func", None), "id", None) == "get_dataframe"}
    assert ast.literal_eval(reads["src"].args[0]) == f"../{rel}"
    # The default read: missing codes decoded (no missing_codes=False).  The
    # native reads serve ecvma_parcel_answers only (GH #2361-#2363).
    assert "missing_codes" not in {k.arg for k in reads["src"].keywords}
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and getattr(n.func, "id", None) == "plot_features_for_ecvma"]
    assert len(calls) == 1
    assert ast.literal_eval(calls[0].args[0]) == wave
    assert {k.arg: ast.literal_eval(k.value) for k in calls[0].args[3].keywords} == colmap
    assert calls[0].args[1].id == "src"


def test_registry_enrolls_every_visit_and_declares_no_absence():
    with (NIGER / "_" / "data_scheme.yml").open() as fh:
        scheme = load_yaml(fh)
    entry = scheme["Independent Wave Leaves"]["plot_features"]
    assert "absent_physical_waves" not in entry
    assert set(entry["scripts"]) == set(scheme["Waves"])
    for wave, digest in entry["scripts"].items():
        assert hashlib.sha256((NIGER / wave / "_" / "plot_features.py").read_bytes()).hexdigest() == digest
    pf = scheme["Data Scheme"]["plot_features"]
    assert pf["MeasuredArea"] == {"type": "float", "optional": True}
    assert pf["GPSMeasured"] == {"type": "bool", "optional": True}


def test_soil_fertility_stays_required():
    """Ruling 2026-12-22: SoilFertility stays REQUIRED although neither ECVMA
    questionnaire asks soil quality, so every read with an ECVMA wave warns
    (NullReadWarning) and an ECVMA-only read under LSMS_READ_STRICT=1 raises.
    Read through the framework's own reading of "required" (the one Site B and
    the built-column guard use), so a scheme edit to ``optional: true`` fails
    here (review of PR #2271, F1)."""
    from lsms_library.country import _required_scheme_columns
    with (NIGER / "_" / "data_scheme.yml").open() as fh:
        pf = load_yaml(fh)["Data Scheme"]["plot_features"]
    assert "SoilFertility" in _required_scheme_columns(pf)


def _section_1_area_decisions():
    from lsms_library.missing_codes import load_decisions
    decisions = load_decisions(NIGER / "_" / "missing_codes.yml")
    fields = {(f"{w}/{SOURCES[w][0]}", SOURCES[w][1][k])
              for w in OLD for k in ("area_est", "area_gps")}
    return fields, [d for d in decisions if (d.file, d.variable) in fields]


def test_tier_b_decisions_decode_999999_in_all_four_fields():
    fields, decisions = _section_1_area_decisions()
    found = {(d.file, d.variable): d for d in decisions if 999999 in d.codes}
    assert set(found) == fields
    for d in found.values():
        assert d.codes == (999999,) and d.tier == "B" and d.when is None
        assert d.meanings == ("missing",)
        assert {"issue", "field-maximum", "mass-point"} <= {e["kind"] for e in d.evidence}


def test_tier_b_decision_decodes_the_one_999998():
    """Ruling 2026-12-21: 2014-15 AS01Q07's single 999,998 is missing.  Its own
    entry, in that field only, without the mass-point evidence of 999999."""
    _, decisions = _section_1_area_decisions()
    (d,) = [d for d in decisions if 999998 in d.codes]
    assert (d.file, d.variable) == (f"2014-15/{SOURCES['2014-15'][0]}", "AS01Q07")
    assert d.codes == (999998,) and d.tier == "B" and d.when is None
    assert d.meanings == ("missing",)
    kinds = {e["kind"] for e in d.evidence}
    assert {"issue", "field-maximum", "documentation"} <= kinds and "mass-point" not in kinds
    # The decisions on these four fields are exactly seven (GH #2364's 1 m^2
    # in 2011-12's GPS field is the seventh).
    assert len(decisions) == 7


def test_tier_b_decision_decodes_999_in_the_2014_gps_field_only():
    """Ruling 2026-12-22: 2014-15 AS01Q07's 999 m^2 is missing, decoded only
    because it spikes against its neighbours (mass-point evidence); no other
    Section 1 area field carries a 999 decision."""
    _, decisions = _section_1_area_decisions()
    (d,) = [d for d in decisions if 999 in d.codes]
    assert (d.file, d.variable) == (f"2014-15/{SOURCES['2014-15'][0]}", "AS01Q07")
    assert d.codes == (999,) and d.tier == "B" and d.when is None
    assert d.meanings == ("missing",)
    assert {"issue", "mass-point"} <= {e["kind"] for e in d.evidence}


# --------------------------------------------------------------------------
# 3. the decode and the 2E correspondence (data-gated)
# --------------------------------------------------------------------------

#: Raw counts on the held files (native read), per field and code.
NATIVE_CODES = {"as01q08": {999999: 114, 999998: 0}, "as01q09": {999999: 1610, 999998: 0, 1: 8},
                "AS01Q06": {999999: 29, 999998: 0},
                "AS01Q07": {999999: 286, 999998: 1, 999: 39}}
#: A 999 that is not a code: counted native and kept by the decode.
NATIVE_KEPT_999 = {"as01q08": 0, "as01q09": 0, "AS01Q06": 0}

#: Section 2E keys (crop_production's plot key) and how many Section 1 lacks.
#: 2014-15 adds the split-off households (EXTENSION 2, GH #679).
CORRESPONDENCE = {"2011-12": (6011, 5), "2014-15": (4378, 97)}
SPLIT_2E_KEYS, SPLIT_2E_KEYS_IN_S1 = 51, 47


def _read(wave, rel, **kw):
    from lsms_library.local_tools import get_dataframe
    try:
        return get_dataframe(str(NIGER / wave / rel), convert_categoricals=False, **kw)
    except Exception as exc:  # noqa: BLE001 -- data-gated
        pytest.skip(f"Niger {wave} source unavailable: {exc}")


def _hh(niger, df, wave):
    if wave == "2011-12":
        return df["hid"].apply(lambda x: niger.i(x) if pd.notna(x) else pd.NA)
    return df.apply(lambda r: niger.i(pd.Series([r["GRAPPE"], r["MENAGE"], r["EXTENSION"]],
                                                index=["GRAPPE", "MENAGE", "EXTENSION"])), axis=1)


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", OLD)
def test_the_code_is_decoded_at_the_read(wave):
    rel, colmap, _, _ = SOURCES[wave]
    native = _read(wave, rel, missing_codes=False)
    decoded = _read(wave, rel)
    for key in ("area_est", "area_gps"):
        col = colmap[key]
        for code, n in NATIVE_CODES[col].items():
            assert int((pd.to_numeric(native[col]) == code).sum()) == n, (col, code)
            assert int((pd.to_numeric(decoded[col]) == code).sum()) == 0, (col, code)
        if col in NATIVE_KEPT_999:
            assert int((pd.to_numeric(native[col]) == 999).sum()) == NATIVE_KEPT_999[col]
        # The decode touches nothing else in the field.
        kept = ~pd.to_numeric(native[col]).isin(list(NATIVE_CODES[col]))
        assert pd.to_numeric(native[col])[kept].astype("float64").equals(
            pd.to_numeric(decoded[col])[kept].astype("float64"))


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", OLD)
def test_section_2e_plot_key_corresponds_to_section_1(niger, wave):
    from lsms_library.local_tools import format_id
    rel, colmap, rel2e, (fcol, pcol) = SOURCES[wave]
    s1 = _read(wave, rel)
    e2 = _read(wave, rel2e)
    built = niger.plot_features_for_ecvma(wave, s1, _hh(niger, s1, wave), colmap)
    assert len(built) == len(s1)  # one row per parcel, passage 1
    s1_keys = set(zip(built.index.get_level_values("i"), built.index.get_level_values("plot_id")))
    e2_plot = e2[fcol].apply(format_id).astype(str) + "_" + e2[pcol].apply(format_id).astype(str)
    e2_keys = set(zip(_hh(niger, e2, wave), e2_plot))
    n_keys, n_missing = CORRESPONDENCE[wave]
    assert (len(e2_keys), len(e2_keys - s1_keys)) == (n_keys, n_missing)
    if wave == "2014-15":
        split = set(_hh(niger, e2, wave)[e2["EXTENSION"].values == 2])
        split_keys = {k for k in e2_keys if k[0] in split}
        assert (len(split_keys), len(split_keys & s1_keys)) == (SPLIT_2E_KEYS, SPLIT_2E_KEYS_IN_S1)


# --------------------------------------------------------------------------
# 4. the served table (data-gated; warm cache only)
# --------------------------------------------------------------------------

#: Served per ECVMA wave (cold build): rows; Area, MeasuredArea, GPSMeasured
#: non-null; Area from the estimate.  All 5,634 2014-15 parcels are served
#: since the Section 1 attributes (four with no area and flag code 9 carried
#: no content before and were dropped by the read's dropna(how='all')).
SERVED = {"2011-12": (6664, 6590, 3139, 6645, 3451),
          "2014-15": (5634, 5526, 3706, 5615, 1820)}  # the 999,998 and 999 parcels: estimate

SECOND_VISIT_AREA = "Niger::plot_features::second-visit-gps-area"

#: Section 1 attributes served per ECVMA wave (cold build, second ruling).
SECTION_1_SERVED = {
    "2011-12": {"Tenure": {"owned": 5371, "use_right": 915, "other_tenure": 240, "rented_in": 138},
                "PlotCertificate": (364, 4913, 1387),
                "TenureSystem": {"freehold": 182, "customary": 82},
                "SoilType": {"sandy": 4706, "clay": 1019, "hardpan": 623, "loam": 307, "other": 7},
                "Irrigated": (599, 6034, 31)},
    "2014-15": {"Tenure": {"owned": 4876, "use_right": 563, "other_tenure": 98, "rented_in": 97},
                "PlotCertificate": (240, 4578, 816),
                "TenureSystem": {"customary": 122, "freehold": 56},
                "SoilType": {"sandy": 4054, "clay": 783, "loam": 451, "hardpan": 334, "other": 4},
                "Irrigated": (379, 5250, 5)},
}


def _warm_frame():
    from lsms_library.local_tools import data_root, read_parquet_cache_hash
    path = data_root() / "Niger" / "var" / "plot_features.parquet"
    if not path.exists():
        pytest.skip("no warm Niger plot_features parquet")
    import lsms_library as ll
    country = ll.Country("Niger")
    if read_parquet_cache_hash(path) != country._table_cache_hash("plot_features", country.waves):
        pytest.skip("warm Niger plot_features parquet is stale for this checkout")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Niger", assume_cache_fresh=True).plot_features()


@pytest.mark.requires_s3
def test_served_ecvma_parcels():
    df = _warm_frame()
    t = np.asarray(df.index.get_level_values("t"))
    for wave, (rows, area, measured, flag, estimate) in SERVED.items():
        s = df.loc[t == wave]
        assert (len(s), int(s["Area"].notna().sum()), int(s["MeasuredArea"].notna().sum()),
                int(s["GPSMeasured"].notna().sum())) == (rows, area, measured, flag)
        fb = s["MeasuredArea"].isna() & s["Area"].notna()
        assert int(fb.sum()) == estimate
        assert (s.loc[fb, "Area"] == s.loc[fb, "AreaSelfReported"]).all()
        # Area is MeasuredArea except on the ten parcels whose Area is the
        # second visit's figure (GH #2364), and on every one of those it is not.
        ruled = s["Derivation"].eq(SECOND_VISIT_AREA).fillna(False).astype(bool)
        assert int(ruled.sum()) == (10 if wave == "2011-12" else 0)
        gps = s["MeasuredArea"].notna()
        assert gps[ruled].all()
        assert (s.loc[gps & ~ruled, "Area"] == s.loc[gps & ~ruled, "MeasuredArea"]).all()
        assert (s.loc[ruled, "Area"] != s.loc[ruled, "MeasuredArea"]).all()
        assert set(s["AreaUnit"].dropna()) == {"square metres"}
        assert s["Area"].max() < 100  # no 999999 m^2 served as 100 ha
    # EHCVM (ruling 2026-12-21): MeasuredArea is Area wherever it is served,
    # and only on a parcel flagged measured.
    new = df.loc[~np.isin(t, OLD)]
    m = new["MeasuredArea"].notna()
    assert int(m.sum()) > 0 and new["GPSMeasured"].notna().any()
    assert (new.loc[m, "Area"] == new.loc[m, "MeasuredArea"]).all()
    assert new.loc[m, "GPSMeasured"].fillna(False).all()


def _true_false_na(series):
    return (int((series == True).sum()), int((series == False).sum()),  # noqa: E712
            int(series.isna().sum()))


@pytest.mark.requires_s3
def test_served_section_1_attributes():
    df = _warm_frame()
    t = np.asarray(df.index.get_level_values("t"))
    for wave, expected in SECTION_1_SERVED.items():
        s = df.loc[t == wave]
        for col in ("Tenure", "TenureSystem", "SoilType"):
            assert s[col].value_counts().to_dict() == expected[col], (wave, col)
        for col in ("PlotCertificate", "Irrigated"):
            assert _true_false_na(s[col]) == expected[col], (wave, col)
        assert s["SoilFertility"].isna().all()
