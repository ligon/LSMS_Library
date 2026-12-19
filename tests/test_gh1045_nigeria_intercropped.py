"""GH #1045 R4: Nigeria W4/W5 ``intercropped`` from the post-planting roster.

``_align_intercropped`` (``Nigeria/_/crop_production.py``) decodes the
post-planting crop roster's cropping question and joins it to the post-harvest
annual lines on the wave's raw ``(hhid, plotid, cropcode)``.  It decoded W1-W3's
``s11fq2`` ("What was the method of cropping?") everywhere.  W4's roster has no
``s11fq2`` (its question is ``s11fq2a``), so the read returned ``None`` and every
2019Q1 line was served NA; W5 was not wired at all, and there ``s11fq2`` means
"field crop or tree crop" (the cropping question is ``s11fq4``).  The roster
read also swallowed every exception into ``None``: a failure read as absence.

1. the decoder and the join, on synthetic rosters (data-free; the script's two
   functions are lifted out with ``ast`` -- the script itself runs data reads);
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

#: Per wave dir: post-planting roster and its cropping question.
QUESTION = {
    "2018-19": ("Data/sect11f_plantingw4.dta", "s11fq2a"),
    "2023-24": ("Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta", "s11fq4"),
}
PH_T = {"2010-11": "2011Q1", "2012-13": "2013Q1", "2015-16": "2016Q1",
        "2018-19": "2019Q1", "2023-24": "2024Q1"}

#: Served ``intercropped`` per PH quarter, {True, False} (cold build; W1-W3 are
#: unchanged from the base, W4/W5 were all NA there).
SERVED = {
    "2011Q1": (8323, 1935), "2013Q1": (9017, 1934), "2016Q1": (8373, 2334),
    "2019Q1": (10188, 3939), "2024Q1": (7041, 3016),
}


def _script_functions(reader):
    """``_intercropped_from_planting`` and ``_align_intercropped``, compiled
    from the script's source with ``get_dataframe`` replaced by ``reader``."""
    tree = ast.parse(SCRIPT.read_text())
    keep = [n for n in tree.body if isinstance(n, ast.FunctionDef)
            and n.name in ("_intercropped_from_planting", "_align_intercropped")]
    assert len(keep) == 2
    ns = {"pd": pd, "format_id": format_id, "get_dataframe": reader}
    exec(compile(ast.Module(body=keep, type_ignores=[]), str(SCRIPT), "exec"), ns)
    return ns


def _roster(column, codes):
    n = len(codes)
    return pd.DataFrame({"hhid": [float(k + 1) for k in range(n)], "plotid": [1] * n,
                         "cropcode": [1080] * n, column: codes})


def _ph(n):
    return pd.DataFrame({"hhid": [float(k + 1) for k in range(n)], "plotid": [1] * n,
                         "cropcode": [1080] * n}, index=range(100, 100 + n))


# --------------------------------------------------------------------------
# 1. the decoder and the join (data-free)
# --------------------------------------------------------------------------

class TestDecoder:
    def test_purestand_question_w4_w5(self):
        pp = _roster("s11fq2a", [1, 2, np.nan, 3])
        ns = _script_functions(lambda path, convert_categoricals: pp.copy())
        got = ns["_align_intercropped"](_ph(5), "hhid", "plotid", "cropcode", "pp.dta",
                                        method="s11fq2a", intercropped_codes=(2,))
        # 1 PURESTAND, 2 INTER-CROPPING, a tree line's blank, an undocumented
        # code, and a post-harvest line with no roster partner.
        assert got.tolist()[:2] == [False, True]
        assert got.iloc[2:].isna().all()
        assert got.index.equals(_ph(5).index) and str(got.dtype) == "boolean"

    def test_method_of_cropping_question_w1_w3_unchanged(self):
        pp = _roster("s11fq2", [1, 2, 3, 4, 5, 6, 7, 8, np.nan])
        ns = _script_functions(lambda path, convert_categoricals: pp.copy())
        got = ns["_align_intercropped"](_ph(9), "hhid", "plotid", "cropcode", "pp.dta")
        assert got.iloc[:7].tolist() == [False] + [True] * 6
        assert got.iloc[7:].isna().all()           # an undocumented code, a blank

    def test_a_roster_without_the_question_raises(self):
        pp = _roster("s11fq2", [1, 2])
        ns = _script_functions(lambda path, convert_categoricals: pp.copy())
        with pytest.raises(KeyError, match="s11fq2a"):
            ns["_align_intercropped"](_ph(2), "hhid", "plotid", "cropcode", "pp.dta",
                                      method="s11fq2a", intercropped_codes=(2,))

    def test_an_unreadable_roster_raises(self):
        def reader(path, convert_categoricals):
            raise FileNotFoundError(path)
        ns = _script_functions(reader)
        with pytest.raises(FileNotFoundError):
            ns["_align_intercropped"](_ph(2), "hhid", "plotid", "cropcode", "pp.dta")


# --------------------------------------------------------------------------
# 2. the wiring (data-free)
# --------------------------------------------------------------------------

def _align_calls():
    """``{roster path: keywords}`` for every ``_align_intercropped`` call."""
    out = {}
    for node in ast.walk(ast.parse(SCRIPT.read_text())):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "_align_intercropped"):
            path = node.args[4].value
            out[path] = {kw.arg: ast.literal_eval(kw.value) for kw in node.keywords}
    return out


def test_every_wave_decodes_its_own_question():
    calls = _align_calls()
    assert len(calls) == 5
    for wave, (rel, question) in QUESTION.items():
        kw = calls[f"../{wave}/{rel}"]
        assert kw == {"method": question, "intercropped_codes": (2,)}, (wave, kw)
    others = [kw for path, kw in calls.items()
              if not any(path == f"../{w}/{r}" for w, (r, _) in QUESTION.items())]
    assert others == [{}, {}, {}]           # W1-W3: s11fq2, codes 2..7 (the default)


def test_no_exception_is_swallowed_around_the_roster_read():
    tree = ast.parse(SCRIPT.read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
              and n.name == "_intercropped_from_planting")
    assert not any(isinstance(n, ast.Try) for n in ast.walk(fn))
    assert not any(isinstance(n, ast.Return) and isinstance(n.value, ast.Constant)
                   and n.value.value is None for n in ast.walk(fn))


# --------------------------------------------------------------------------
# 3. identification (data-gated)
# --------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", sorted(QUESTION))
def test_the_question_asks_purestand_or_intercropped(wave):
    pyreadstat = pytest.importorskip("pyreadstat")
    from lsms_library.data_access import get_data_file
    rel, col = QUESTION[wave]
    path = get_data_file(str(NIGERIA / wave / rel))
    assert path is not None, f"raw Nigeria planting file unavailable: {wave}/{rel}"
    _, meta = pyreadstat.read_dta(str(path), metadataonly=True, encoding="latin1")
    label = dict(zip(meta.column_names, meta.column_labels))[col].lower()
    assert "purestand" in label and "inter-cropped" in label, (wave, label)
    values = meta.value_labels[meta.variable_to_label[col]]
    assert {k: v.upper() for k, v in values.items()} == {
        1: "1. PURESTAND", 2: "2. INTER-CROPPING"}, values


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
def test_served_intercropped_counts():
    df = _warm_frame()
    t = np.asarray(df.index.get_level_values("t"))
    for q, (yes, no) in SERVED.items():
        s = df.loc[t == q, "intercropped"]
        assert (int((s == True).sum()), int((s == False).sum())) == (yes, no), q  # noqa: E712
    # Asked of field crops only: a tree line, and a Farm-level row, is NA.
    assert df.loc[df["perennial"].fillna(True).astype(bool), "intercropped"].isna().all()
    assert str(df["intercropped"].dtype) == "boolean"
