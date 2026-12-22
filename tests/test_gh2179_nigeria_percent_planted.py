"""GH #2179: Nigeria W4/W5 reported percent of the plot planted to each field crop.

Ruling @ligon 2026-12-21: an optional reported ``crop_production`` column,
``percent_planted``, from the post-planting roster's "Approximately what percent
of [PLOT] is planted with [CROP]?" (W4 ``s11fq1``, W5 ``s11fq3``), joined to the
post-harvest annual lines on the key ``intercropped`` already uses, the raw
``(hhid, plotid, cropcode)``.  Served as reported and never renormalised (plot
sums of 200 occur).  NA on tree-crop and Farm-level rows; a roster crop with no
post-harvest line (a failed harvest) is not served.

1. the join, on synthetic rosters (data-free; the script's function is lifted
   out with ``ast`` -- the script itself runs data reads);
2. the wiring, read from the script with ``ast``;
3. identification of the two questions in the held files (data-gated);
4. the served table (data-gated; warm cache only, never cold-builds).
"""
from __future__ import annotations

import ast
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.local_tools import format_id
from lsms_library.paths import countries_root

NIGERIA = countries_root() / "Nigeria"
SCRIPT = NIGERIA / "_" / "crop_production.py"
TABLE = "crop_production"

#: Per wave dir: post-planting roster, the percent question, the field/tree flag.
QUESTION = {
    "2018-19": ("Data/sect11f_plantingw4.dta", "s11fq1", "s11fq0"),
    "2023-24": ("Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta",
                "s11fq3", "s11fq2"),
}
PH_T = {"2010-11": "2011Q1", "2012-13": "2013Q1", "2015-16": "2016Q1",
        "2018-19": "2019Q1", "2023-24": "2024Q1"}

#: Served non-null ``percent_planted`` per PH quarter (cold build): every
#: annual line whose roster partner is a field crop -- the lines ``intercropped``
#: answers (GH #1045 R4: 2019Q1 10,188 + 3,939; 2024Q1 7,041 + 3,016).
SERVED = {"2019Q1": 14127, "2024Q1": 10057}


def _align():
    """``_align_percent_planted``, compiled from the script's source with
    ``get_dataframe`` replaced by a reader returning the synthetic roster."""
    tree = ast.parse(SCRIPT.read_text())
    keep = [n for n in tree.body if isinstance(n, ast.FunctionDef)
            and n.name == "_align_percent_planted"]
    assert len(keep) == 1

    def build(roster):
        ns = {"pd": pd, "format_id": format_id,
              "get_dataframe": lambda path, convert_categoricals: roster.copy()}
        exec(compile(ast.Module(body=keep, type_ignores=[]), str(SCRIPT), "exec"), ns)
        return ns["_align_percent_planted"]
    return build


def _roster(rows):
    """rows: (hhid, plotid, cropcode, field flag, percent)."""
    return pd.DataFrame(rows, columns=["hhid", "plotid", "cropcode", "s11fq0", "s11fq1"])


def _ph(rows):
    """rows: (hhid, plotid, cropcode); index offset so alignment is tested."""
    return pd.DataFrame(rows, columns=["hhid", "plotid", "cropcode"],
                        index=range(500, 500 + len(rows)))


def _call(roster, ph):
    fn = _align()(roster)
    return fn(ph, "hhid", "plotid", "cropcode", "pp.dta", percent="s11fq1", field="s11fq0")


# --------------------------------------------------------------------------
# 1. the join (data-free)
# --------------------------------------------------------------------------

def test_mixed_plot_is_served_as_reported_never_renormalised():
    roster = _roster([(1.0, 1, 1080, 1, 100.0), (1.0, 1, 1010, 1, 100.0),
                      (1.0, 2, 1080, 1, 100.0)])
    got = _call(roster, _ph([(1.0, 1, 1080), (1.0, 1, 1010), (1.0, 2, 1080)]))
    # Plot 1 sums to 200 and is served so.
    assert got.tolist() == [100.0, 100.0, 100.0]
    assert str(got.dtype) == "float64"


def test_off_card_values_kept():
    roster = _roster([(1.0, 1, 1080, 1, 17.0), (1.0, 1, 1010, 1, 3.0)])
    assert _call(roster, _ph([(1.0, 1, 1080), (1.0, 1, 1010)])).tolist() == [17.0, 3.0]


def test_tree_crop_is_NA():
    # A tree line is not asked the field-crop question; even a stray value on it
    # is not served.
    roster = _roster([(1.0, 1, 3040, 2, np.nan), (1.0, 2, 3160, 2, 50.0),
                      (1.0, 1, 1080, 1, 50.0)])
    got = _call(roster, _ph([(1.0, 1, 3040), (1.0, 2, 3160), (1.0, 1, 1080)]))
    assert got.iloc[:2].isna().all() and got.iloc[2] == 50.0


def test_failed_harvest_is_not_served_and_moves_nothing():
    # Sorghum was planted on plot 1 but has no post-harvest line: no row is
    # made for it, and the harvested lines read their own answers.
    roster = _roster([(1.0, 1, 1080, 1, 50.0), (1.0, 1, 1070, 1, 50.0)])
    ph = _ph([(1.0, 1, 1080)])
    got = _call(roster, ph)
    assert got.index.equals(ph.index) and got.tolist() == [50.0]


def test_unmatched_line_is_NA_and_alignment_kept():
    roster = _roster([(1.0, 1, 1080, 1, 75.0)])
    ph = _ph([(2.0, 1, 1080), (1.0, 1, 1080), (1.0, 3, 1080)])
    got = _call(roster, ph)
    assert got.index.equals(ph.index)
    assert pd.isna(got.iloc[0]) and got.iloc[1] == 75.0 and pd.isna(got.iloc[2])


def test_repeated_roster_key_raises():
    roster = _roster([(1.0, 1, 1080, 1, 50.0), (1.0, 1, 1080, 1, 25.0)])
    with pytest.raises(ValueError, match="repeated"):
        _call(roster, _ph([(1.0, 1, 1080)]))


def test_missing_question_raises():
    roster = _roster([(1.0, 1, 1080, 1, 50.0)]).drop(columns="s11fq1")
    with pytest.raises(KeyError, match="s11fq1"):
        _call(roster, _ph([(1.0, 1, 1080)]))


# --------------------------------------------------------------------------
# 2. the wiring (data-free)
# --------------------------------------------------------------------------

def _calls():
    """{roster path: (percent, field)} for every ``_align_percent_planted`` call
    in the script."""
    out = {}
    for node in ast.walk(ast.parse(SCRIPT.read_text())):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "_align_percent_planted":
            path = node.args[4].value
            kw = {k.arg: k.value.value for k in node.keywords}
            out[path] = (kw["percent"], kw["field"])
    return out


def test_w4_and_w5_read_their_own_questions():
    calls = _calls()
    assert calls == {f"../{w}/{rel}": (q, f) for w, (rel, q, f) in QUESTION.items()}


def test_annual_frames_carry_it_and_tree_frames_do_not():
    src = SCRIPT.read_text()
    tree = ast.parse(src)
    carried = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "dict":
            kws = {k.arg: k.value for k in node.keywords}
            if "qty" in kws:
                perennial = kws.get("perennial")
                carried.append((getattr(perennial, "value", None),
                                "percent_planted" in kws))
    assert (True, True) not in carried
    assert carried.count((False, True)) == 2


# --------------------------------------------------------------------------
# 2b. the builder, on synthetic frames (data-free; review of PR #2271, F3):
#     the aligned Series reaches the served column, and a Farm-level row and a
#     tree frame carry NA.  Before this, both breaks were caught only by the
#     warm served pin, which skips without a current parquet.
# --------------------------------------------------------------------------

LABELS = {1010: "Maize", 1080: "Sorghum", 3040: "Cocoa"}


@pytest.fixture(scope="module")
def ng():
    """``Nigeria/_/nigeria.py`` imported by path (it is not a package; the
    module runs no data reads at import, unlike the script)."""
    import importlib.util
    import sys
    spec = importlib.util.spec_from_file_location("nigeria", NIGERIA / "_" / "nigeria.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("nigeria", mod)
    spec.loader.exec_module(mod)
    return mod


def _frame(rows, percent=None, perennial=False):
    """One synthetic plot-crop frame; rows are ``(hhid, plotid, cropcode, qty)``."""
    df = pd.DataFrame(rows, columns=["hhid", "plotid", "cropcode", "qty"])
    df["unit"] = 1
    dec = df.copy()
    dec["unit"] = "1. KILOGRAMS"
    fr = dict(df=df, dec=dec, hhid="hhid", plot="plotid", crop="cropcode",
              qty="qty", unit="unit", perennial=perennial)
    if percent is not None:
        fr["percent_planted"] = pd.Series(percent, index=df.index, dtype="float64")
    return fr


def _sales(rows):
    """Household-crop sale records (``_hh_crop_sale_frame``); rows are
    ``(hhid, cropcode, qty, value)``, sold in kilograms."""
    raw = pd.DataFrame(rows, columns=["hhid", "cropcode", "q", "v"])
    raw["sold"], raw["unit"], raw["size"], raw["cond"], raw["conv"] = 1, 1, None, None, np.nan
    dec = raw.copy()
    dec["cropcode"] = raw["cropcode"].map(lambda c: f"{c}. A CROP")
    dec["unit"] = "1. KILOGRAMS"
    spec = dict(fn="synthetic", sold="sold", qty="q", unit="unit", size="size",
                condition="cond", conv="conv", value="v")
    return raw, dec, spec


def _build(ng):
    raw, dec, spec = _sales([("h3", 1010, 2.0, 100.0)])   # h3 has no line: Farm-level
    records = ng._hh_crop_sale_frame(raw, dec, spec, LABELS)
    annual = _frame([("h1", "1", 1010, 9.0), ("h1", "1", 1080, 4.0), ("h2", "1", 1010, 5.0)],
                    percent=[60.0, 70.0, np.nan])
    tree = _frame([("h1", "2", 3040, 3.0)], perennial=True)
    out = ng.crop_production_for_wave("2019Q1", [annual, tree], LABELS, hh_sales=records)
    return out.droplevel("production_obs")


def test_the_builder_serves_the_aligned_percent_as_reported(ng):
    pp = _build(ng)["percent_planted"]
    assert pp.dtype == "float64"
    assert pp.loc[("2019Q1", "h1", "1", "Maize")] == 60.0
    assert pp.loc[("2019Q1", "h1", "1", "Sorghum")] == 70.0, "130 on one plot: not renormalised"
    assert pd.isna(pp.loc[("2019Q1", "h2", "1", "Maize")]), "an unmatched line stays NA"


def test_tree_and_farm_level_rows_carry_no_percent(ng):
    out = _build(ng)
    assert pd.isna(out.loc[("2019Q1", "h1", "2", "Cocoa"), "percent_planted"])
    farm = out.loc[("2019Q1", "h3", "Farm-level", "Maize")]
    assert farm["Value_sold"] == 100.0, "the sale made its Farm-level row"
    assert pd.isna(farm["percent_planted"])
    assert out["percent_planted"].notna().sum() == 2


# --------------------------------------------------------------------------
# 3. identification (data-gated)
# --------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", sorted(QUESTION))
def test_the_question_asks_percent_of_plot_planted(wave):
    pyreadstat = pytest.importorskip("pyreadstat")
    from lsms_library.data_access import get_data_file
    rel, col, field = QUESTION[wave]
    path = get_data_file(str(NIGERIA / wave / rel))
    assert path is not None, f"raw Nigeria planting file unavailable: {wave}/{rel}"
    _, meta = pyreadstat.read_dta(str(path), metadataonly=True, encoding="latin1")
    labels = dict(zip(meta.column_names, meta.column_labels))
    assert labels[col] == "Approximately what percent of [PLOT] is planted with [CROP]?"
    flag = meta.value_labels[meta.variable_to_label[field]]
    assert {k: v.upper() for k, v in flag.items()} == {1: "1. FIELD CROP", 2: "2. TREE CROP"}


# --------------------------------------------------------------------------
# 4. the served table (data-gated; warm cache only)
# --------------------------------------------------------------------------

def _warm_frame():
    from lsms_library.local_tools import (data_root, read_parquet_cache_hash,
                                          read_parquet_cache_waves)
    path = data_root() / "Nigeria" / "var" / f"{TABLE}.parquet"
    if not path.exists():
        pytest.skip("no warm Nigeria crop_production parquet")
    coverage = read_parquet_cache_waves(path)
    if coverage is not None and set(PH_T.values()) - set(coverage):
        pytest.skip("partial warm Nigeria crop_production parquet")
    import lsms_library as ll
    country = ll.Country("Nigeria")
    if read_parquet_cache_hash(path) != country._table_cache_hash(TABLE, country.waves):
        pytest.skip("warm Nigeria crop_production parquet is stale for this checkout")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Nigeria", assume_cache_fresh=True).crop_production()


@pytest.mark.requires_s3
def test_served_percent_planted():
    df = _warm_frame()
    # The API serves the declared float as nullable Float64.
    assert pd.api.types.is_float_dtype(df["percent_planted"])
    t = np.asarray(df.index.get_level_values("t"))
    for q, n in SERVED.items():
        s = df.loc[t == q]
        assert int(s["percent_planted"].notna().sum()) == n, q
        # The same lines intercropped answers: both read the field-crop partner.
        assert s["percent_planted"].notna().equals(s["intercropped"].notna()), q
    assert df.loc[~np.isin(t, list(SERVED)), "percent_planted"].isna().all()
    # Tree lines and Farm-level rows (perennial NA) are never served.
    assert df.loc[df["perennial"].fillna(True).astype(bool), "percent_planted"].isna().all()
    # Never renormalised: some intercropped plot sums pass 100.
    w4 = df.loc[t == "2019Q1", "percent_planted"].groupby(
        level=["i", "plot_id"]).sum(min_count=1)
    assert (w4 > 102).any()
