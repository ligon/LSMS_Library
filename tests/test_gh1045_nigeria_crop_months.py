"""Nigeria ``crop_production`` months (GH #1045, ruling @ligon 2026-12-11, A5).

W4 (2019Q1) and W5 (2024Q1) ask, on the post-harvest crop line, "When did
household START THE HARVEST of [CROP]" -- W4 ``sa3iq4a1/a2`` (secta3i) and
``sa3iiiq8a/b`` (secta3iii), W5 ``sa3iq5a/b`` and ``sa3iiiq18a/b``.  Those pairs
used to be served as ``planting_month``.  They are the canonical optional
``harvest_start_month`` now, in the same 'YYYY-MM' text, and ``planting_month``
no longer carries them.  Pinned here:

1. the wiring (data-free): ``crop_production_for_wave`` serves a frame's
   ``harv_start_m/y`` as ``harvest_start_month`` and never as ``planting_month``;
2. the config (data-free): the four W4/W5 frames name the four pairs, the
   canonical schema declares the column as text, and Nigeria's scheme declares
   both month columns optional;
3. the identification (data-gated): each named column's Stata label is the
   harvest-START question;
4. the built table (data-gated, warm cache only): the moved counts per wave.

Part "+" of the same ruling: ``planting_month`` on the W4/W5 ANNUAL lines is the
post-planting crop roster's answer (sect11f: W4 ``s11fq3_1/s11fq3_2``, W5
``s11fq11_month/_year``), joined on the wave's raw ``(hhid, plotid, cropcode)``
and served only where it is unambiguous (5).
"""
from __future__ import annotations

import ast
import importlib.util
import re
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.country import _enforce_canonical_dtypes
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

NIGERIA = countries_root() / "Nigeria"
TABLE = "crop_production"

#: Per wave dir: (file relative to the wave dir, month column, year column).
HARVEST_START = {
    # GH #1045 R5: W3 asks it too, worded "WHEN DID YOU START HARVEST?".
    "2015-16": [("Data/secta3i_harvestw3.dta", "sa3iq4a1", "sa3iq4a2")],
    "2018-19": [("Data/secta3i_harvestw4.dta", "sa3iq4a1", "sa3iq4a2"),
                ("Data/secta3iii_harvestw4.dta", "sa3iiiq8a", "sa3iiiq8b")],
    "2023-24": [("Data/Post Harvest Wave 5/Agriculture/secta3i_harvestw5.dta",
                 "sa3iq5a", "sa3iq5b"),
                ("Data/Post Harvest Wave 5/Agriculture/secta3iii_harvestw5.dta",
                 "sa3iiiq18a", "sa3iiiq18b")],
}
PH_T = {"2010-11": "2011Q1", "2012-13": "2013Q1", "2015-16": "2016Q1",
        "2018-19": "2019Q1", "2023-24": "2024Q1"}

#: Served non-null ``harvest_start_month`` per PH quarter.  W4/W5: exactly the
#: rows that served ``planting_month`` before the ruling (cold build of
#: 9eccf3c16, the base, compared row for row).  W3: R5 (cold build).
SERVED_HARVEST_START = {"2016Q1": 10277, "2019Q1": 11726, "2024Q1": 8619}


def _load_nigeria_module():
    spec = importlib.util.spec_from_file_location("nigeria", NIGERIA / "_" / "nigeria.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("nigeria", mod)
    spec.loader.exec_module(mod)
    return mod


def _frame_dicts_by_wave():
    """``{wave_dir: [{keyword: literal}]}`` for each frame ``dict(...)`` (one
    carrying ``qty=``) in the country script, read with ``ast`` -- the script is
    never imported, it runs data reads.  ``__keywords__`` names every keyword,
    literal or not."""
    source = (NIGERIA / "_" / "crop_production.py").read_text()
    tree = ast.parse(source)
    lines = source.splitlines()
    out = {}
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "dict"):
            continue
        kws = {kw.arg: kw.value for kw in node.keywords}
        if "qty" not in kws:
            continue
        wave = None
        for ln in range(node.lineno - 1, -1, -1):
            wave = next((w for w in PH_T if f"../{w}/" in lines[ln]), None)
            if wave:
                break
        assert wave is not None, f"frame dict at line {node.lineno} has no wave path above it"
        lit = {k: v.value for k, v in kws.items() if isinstance(v, ast.Constant)}
        lit["__keywords__"] = set(kws)
        out.setdefault(wave, []).append(lit)
    return out


def _frame(months, years, **extra):
    n = len(months)
    df = pd.DataFrame({
        "hhid": [f"h{k}" for k in range(n)],
        "plotid": ["1"] * n,
        "cropcode": [1080] * n,
        "q": [10.0] * n,
        "unit": [1] * n,
        "m": months,
        "y": years,
    })
    dec = df.copy()
    dec["unit"] = "1. KILOGRAMS"
    return dict(df=df, dec=dec, hhid="hhid", plot="plotid", crop="cropcode",
                qty="q", unit="unit", perennial=False, **extra)


# --------------------------------------------------------------------------
# 1. wiring (data-free)
# --------------------------------------------------------------------------

class TestWiring:
    def test_harvest_start_is_its_own_column(self):
        ng = _load_nigeria_module()
        out = ng.crop_production_for_wave(
            "2019Q1",
            [_frame([11, 9, np.nan, 13], [2018, 2018, 2018, 2018],
                    harv_start_m="m", harv_start_y="y")],
            {1080: "Maize"})
        got = out.reset_index().sort_values("i")
        assert got["harvest_start_month"].tolist()[:2] == ["2018-11", "2018-09"]
        # A missing or impossible month stays missing; nothing is rolled.
        assert got["harvest_start_month"].iloc[2:].isna().all()
        assert out["harvest_start_month"].dtype == "string"
        # Never a planting month.
        assert out["planting_month"].isna().all()
        assert out["planting_month"].dtype == "string"

    def test_a_frame_naming_none_serves_text_na(self):
        ng = _load_nigeria_module()
        out = ng.crop_production_for_wave(
            "2016Q1", [_frame([5, 6], [2015, 2015])], {1080: "Maize"})
        for col in ("planting_month", "harvest_start_month", "harvest_month"):
            assert out[col].isna().all(), col
            assert out[col].dtype == "string", (col, out[col].dtype)

    def test_column_sits_between_the_other_two_months(self):
        ng = _load_nigeria_module()
        out = ng.crop_production_for_wave(
            "2019Q1", [_frame([5], [2018])], {1080: "Maize"})
        cols = list(out.columns)
        assert cols.index("planting_month") + 1 == cols.index("harvest_start_month")
        assert cols.index("harvest_start_month") + 1 == cols.index("harvest_month")


# --------------------------------------------------------------------------
# 2. config (data-free)
# --------------------------------------------------------------------------

class TestConfig:
    def test_w3_w5_frames_name_the_harvest_start_pairs(self):
        frames = _frame_dicts_by_wave()
        for wave, specs in HARVEST_START.items():
            named = sorted((f.get("harv_start_m"), f.get("harv_start_y"))
                           for f in frames[wave])
            assert named == sorted((m, y) for _, m, y in specs), (wave, named)
        for wave in set(PH_T) - set(HARVEST_START):
            assert all("harv_start_m" not in f for f in frames[wave]), wave

    def test_no_frame_serves_a_post_harvest_pair_as_planting(self):
        for wave, frames in _frame_dicts_by_wave().items():
            for f in frames:
                assert not {"plant_m", "plant_y"} & f["__keywords__"], (wave, f)

    def test_nigeria_scheme_declares_both_months_optional_text(self):
        scheme = load_yaml(NIGERIA / "_" / "data_scheme.yml")["Data Scheme"][TABLE]
        for col in ("planting_month", "harvest_start_month"):
            assert scheme[col] == {"type": "str", "optional": True}, (col, scheme[col])
        assert scheme["harvest_month"] == "str"

    def test_canonical_schema_declares_the_text_carrier(self):
        canon = load_yaml(countries_root().parent / "data_info.yml")["Columns"][TABLE]
        entry = canon["harvest_start_month"]
        assert entry["type"] == "str" and entry["optional"] is True
        assert "planting_month" in entry["note"]

    @pytest.mark.parametrize("dtype,values,expected", [
        ("Float64", [6., 12., pd.NA], ["6.0", "12.0", pd.NA]),
        ("Int64", [6, 12, pd.NA], ["6", "12", pd.NA]),
        ("string", ["2018-11", "2024-01", pd.NA], ["2018-11", "2024-01", pd.NA]),
    ])
    def test_same_carrier_contract_as_harvest_month(self, dtype, values, expected):
        frame = pd.DataFrame({"harvest_start_month": pd.array(values, dtype=dtype),
                              "harvest_month": pd.array(values, dtype=dtype)})
        _enforce_canonical_dtypes(frame, TABLE)
        for col in frame.columns:
            pd.testing.assert_series_equal(
                frame[col], pd.Series(expected, name=col, dtype="string"))


# --------------------------------------------------------------------------
# 3. identification (data-gated)
# --------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", sorted(HARVEST_START))
def test_named_columns_ask_when_the_harvest_started(wave):
    pyreadstat = pytest.importorskip("pyreadstat")
    from lsms_library.data_access import get_data_file
    for rel, m, y in HARVEST_START[wave]:
        path = get_data_file(str(NIGERIA / wave / rel))
        assert path is not None, f"raw Nigeria harvest file unavailable: {wave}/{rel}"
        _, meta = pyreadstat.read_dta(str(path), metadataonly=True)
        labels = dict(zip(meta.column_names, meta.column_labels))
        for col in (m, y):
            label = (labels.get(col) or "").lower()
            assert re.search(r"start (the )?harvest", label), (wave, col, label)
            assert "plant" not in label.replace("[plot]", ""), (wave, col, label)


# --------------------------------------------------------------------------
# 4. the built table (data-gated; warm cache only, never cold-builds)
# --------------------------------------------------------------------------

def _warm_frame():
    from lsms_library.local_tools import data_root, read_parquet_cache_waves
    path = data_root() / "Nigeria" / "var" / f"{TABLE}.parquet"
    try:
        cached = pd.read_parquet(path)
    except FileNotFoundError:
        pytest.skip("no warm Nigeria crop_production parquet (absent, or mid-rebuild)")
    if "harvest_start_month" not in cached.columns:
        pytest.skip("warm Nigeria crop_production parquet predates GH #1045 A5 (re-warm needed)")
    coverage = read_parquet_cache_waves(path)
    if coverage is not None and set(PH_T.values()) - set(coverage):
        pytest.skip(f"partial warm cache: lacks {sorted(set(PH_T.values()) - set(coverage))}")
    import lsms_library as ll
    from lsms_library.local_tools import read_parquet_cache_hash
    country = ll.Country("Nigeria")
    if read_parquet_cache_hash(path) != country._table_cache_hash(TABLE, country.waves):
        # Built by another checkout (the (a) commit alone serves no planting month).
        pytest.skip("warm Nigeria crop_production parquet is stale for this checkout")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Nigeria", assume_cache_fresh=True).crop_production()


@pytest.mark.requires_s3
def test_served_harvest_start_counts():
    df = _warm_frame()
    t = np.asarray(df.index.get_level_values("t"))
    served = df["harvest_start_month"].notna().groupby(t).sum()
    for q in PH_T.values():
        assert int(served.get(q, 0)) == SERVED_HARVEST_START.get(q, 0), (q, served.get(q, 0))
    assert str(df["harvest_start_month"].dtype) == "string"


# --------------------------------------------------------------------------
# 5. the planting month from the post-planting round (GH #1045 A5 "+")
# --------------------------------------------------------------------------

#: Per wave dir: the post-planting roster, its month and year columns.
PLANTING = {
    "2018-19": ("Data/sect11f_plantingw4.dta", "s11fq3_1", "s11fq3_2"),
    "2023-24": ("Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta",
                "s11fq11_month", "s11fq11_year"),
}

#: Served post-harvest ANNUAL lines by how they stand against the post-planting
#: roster (cold build; oracle re-implemented from source, see _/CONTENTS.org).
SERVED_PLANTING = {
    "2019Q1": {"matched_with_month": 14127, "matched_month_missing": 20,
               "ambiguous": 0, "unmatched": 35},
    "2024Q1": {"matched_with_month": 10057, "matched_month_missing": 0,
               "ambiguous": 0, "unmatched": 0},
}


def _pp(rows):
    return pd.DataFrame(rows, columns=["hhid", "plotid", "cropcode", "m", "y"])


class TestPlantingJoin:
    def test_one_line_per_key_serves_its_month(self):
        ng = _load_nigeria_module()
        got = ng._pp_planting_months(
            _pp([(1.0, 1, 1080, 5, 2018), (1.0, 2, 1080, np.nan, 2018),
                 (2.0, 1, 1080, 13, 2018)]), month="m", year="y")
        assert got.loc[("1", "1", 1080), "planting_month"] == "2018-05"
        assert pd.isna(got.loc[("1", "2", 1080), "planting_month"])
        assert pd.isna(got.loc[("2", "1", 1080), "planting_month"])
        assert not got["ambiguous"].any()

    def test_duplicates_serve_only_an_agreed_month(self):
        ng = _load_nigeria_module()
        got = ng._pp_planting_months(_pp([
            (1, 1, 1080, 5, 2018), (1, 1, 1080, 5, 2018),          # agree
            (2, 1, 1080, 5, 2018), (2, 1, 1080, 6, 2018),          # disagree
            (3, 1, 1080, 5, 2018), (3, 1, 1080, np.nan, 2018),     # a month beside none
            (4, 1, 1080, np.nan, 2018), (4, 1, 1080, np.nan, 2018),  # no month at all
        ]), month="m", year="y")
        assert got.loc[("1", "1", 1080), "planting_month"] == "2018-05"
        for hh in ("2", "3"):
            assert got.loc[(hh, "1", 1080), "ambiguous"], hh
            assert pd.isna(got.loc[(hh, "1", 1080), "planting_month"]), hh
        assert not got.loc[("4", "1", 1080), "ambiguous"]
        assert pd.isna(got.loc[("4", "1", 1080), "planting_month"])
        assert got["pp_lines"].tolist() == [2, 2, 2, 2]

    def test_align_partitions_the_lines_and_serves_only_matches(self):
        ng = _load_nigeria_module()
        pp = ng._pp_planting_months(_pp([
            (1, 1, 1080, 5, 2018), (2, 1, 1080, 5, 2018), (2, 1, 1080, 6, 2018),
            (3, 1, 1080, np.nan, np.nan), (5, 1, np.nan, 4, 2018)]), month="m", year="y")
        ph = pd.DataFrame({"hhid": [1.0, 2.0, 3.0, 4.0, 1.0, 5.0],
                           "plotid": [1, 1, 1, 1, 1, 1],
                           "cropcode": [1080, 1080, 1080, 1080, 1010, np.nan]},
                          index=[10, 11, 12, 13, 14, 15])
        month, match = ng._align_pp_planting_month(ph, pp)
        assert month.index.equals(ph.index) and match.index.equals(ph.index)
        assert match.tolist() == ["matched_with_month", "ambiguous", "matched_month_missing",
                                  "unmatched", "unmatched", "unmatched"]
        assert month.tolist()[0] == "2018-05" and month.iloc[1:].isna().all()
        assert set(match) <= set(ng._PLANTING_MATCH)
        assert month.dtype == "string"

    def test_builder_serves_the_aligned_month_as_planting(self):
        ng = _load_nigeria_module()
        fr = _frame([11, 10], [2018, 2018], harv_start_m="m", harv_start_y="y")
        fr["planting"] = pd.Series(["2018-05", pd.NA], index=fr["df"].index, dtype="string")
        out = ng.crop_production_for_wave("2019Q1", [fr], {1080: "Maize"})
        got = out.reset_index().sort_values("i")
        assert got["planting_month"].iloc[0] == "2018-05"
        assert pd.isna(got["planting_month"].iloc[1])
        assert got["harvest_start_month"].tolist() == ["2018-11", "2018-10"]

    def test_only_the_w4_w5_annual_frames_carry_a_planting_month(self):
        carrying = {(wave, f["qty"]) for wave, frames in _frame_dicts_by_wave().items()
                    for f in frames if "planting" in f["__keywords__"]}
        assert carrying == {("2018-19", "sa3iq6i"), ("2023-24", "sa3iq9a")}, carrying


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", sorted(PLANTING))
def test_planting_columns_ask_when_the_crop_was_planted(wave):
    pyreadstat = pytest.importorskip("pyreadstat")
    from lsms_library.data_access import get_data_file
    rel, m, y = PLANTING[wave]
    path = get_data_file(str(NIGERIA / wave / rel))
    assert path is not None, f"raw Nigeria planting file unavailable: {wave}/{rel}"
    _, meta = pyreadstat.read_dta(str(path), metadataonly=True)
    labels = dict(zip(meta.column_names, meta.column_labels))
    for col in (m, y):
        label = (labels.get(col) or "").lower()
        # W4's month label is misspelt "palnted" in the held release.
        assert "plant" in label or "palnted" in label, (wave, col, label)
        assert "harvest" not in label, (wave, col, label)


@pytest.mark.requires_s3
def test_served_planting_month_counts():
    df = _warm_frame()
    t = np.asarray(df.index.get_level_values("t"))
    served = df["planting_month"].notna().groupby(t).sum()
    for q in PH_T.values():
        want = SERVED_PLANTING.get(q, {}).get("matched_with_month", 0)
        assert int(served.get(q, 0)) == want, (q, served.get(q, 0))
    assert df.loc[df["perennial"].fillna(False).astype(bool), "planting_month"].isna().all()
    assert str(df["planting_month"].dtype) == "string"
