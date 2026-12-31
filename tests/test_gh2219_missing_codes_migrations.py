"""GH #2219: remaining local missing-code migrations and audits.

Covers the four items queued by PR #2155 (.coder/ledger/1983-missing-codes.md §9.3):

1. Niger ``community_prices`` (#1088): 14 CS07 price/quantity missing-code
   decisions moved from ``niger.py`` into ``Niger/_/missing_codes.yml`` while
   keeping the positivity rule (``Price > 0``, ``Quantity > 0``) in
   ``_community_price_slots``.
2. Niger ``crop_production`` (#865, #1436, #1462, #1560) and ``plot_inputs``
   (#865): 16 unlabelled all-nines decisions moved from the wave scripts
   (``2011-12/_/crop_production.py``, ``2014-15/_/crop_production.py``,
   ``2021-22/_/plot_inputs.py``) into ``Niger/_/missing_codes.yml``.
3. Mali ``people_last7days`` hours (``2014-15`` and ``2017-18``): audited and
   kept out of ``Mali/_/missing_codes.yml`` — ``2014-15`` code 99 is already
   Tier A ``role: decode`` in ``Mali/_/missing_codes_tier_a.yml`` (2,231 cells),
   while 999/9999 and all ``2017-18`` codes never occur.
4. Côte d'Ivoire ``shocks`` ``stata_missing_map``: audited and kept out of
   ``CotedIvoire/_/missing_codes.yml`` — Stata extended ``.d`` tags (10,404
   mapped cells in ``2018-19`` ``s14q04a/b/c/e/f``, 6,463 unmapped on
   ``s14q04d``; 0 in ``2021-22``) are format tags handled at the read.
"""
from __future__ import annotations

import ast
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root


F32_9999_9 = float(np.float32(9999.9))

# (file relative to Niger/, variable, expected codes, expected native cell counts)
NIGER_CS07_MIGRATED = [
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta", "cs07q04", (9999,), {9999: 1768}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta", "cs07q07", (9999,), {9999: 2045}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta", "cs07q10", (9999,), {9999: 2168}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", "cs07q03", (99999,), {99999: 2156}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", "cs07q06", (99999,), {99999: 2495}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", "cs07q09", (99999,), {99999: 2710}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", "cs07q04", (9999,), {9999: 2183}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", "cs07q07", (9999,), {9999: 2495}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta", "cs07q10", (9999,), {9999: 2699}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta", "cs07q06", (99999,), {99999: 2}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta", "cs07q08", (99999,), {99999: 3}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta", "cs07q05", (9999.9, F32_9999_9), {F32_9999_9: 43}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta", "cs07q07", (9999, 9999.9, F32_9999_9), {9999: 2, F32_9999_9: 32}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta", "cs07q09", (9999, 9999.9, F32_9999_9), {9999: 3, F32_9999_9: 1}),
]

NIGER_AG_MIGRATED = [
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta", "as02eq07a", (999999,), {999999: 11}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta", "as02eq07c", (999999,), {999999: 11}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta", "as02eq12a", (999999,), {999999: 3}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta", "as02eq12c", (9999,), {9999: 10}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta", "as02eq13", (9999999,), {9999999: 2}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta", "as03eq09a", (99999,), {99999: 1}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta", "as03eq09c", (99999,), {99999: 42}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta", "as03eq11c", (99999,), {99999: 39}),
    ("2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta", "as03eq12", (9999999,), {9999999: 1}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta", "AS02EQ07A", (9999,), {9999: 23}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta", "AS02EQ07C", (999999,), {999999: 23}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta", "AS02EQ07C", (999998,), {999998: 1}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E2P2.dta", "AS02EQ12A", (9999,), {9999: 7}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E2P2.dta", "AS02EQ12C", (9999,), {9999: 11}),
    ("2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E2P2.dta", "AS02EQ13", (9999999,), {9999999: 7}),
    ("2021-22/Data/s16b_me_ner2021.dta", "s16bq03a", (9999,), {9999: 1}),
]

MALI_2014_HOURS = {
    "s04q24": 605, "s04q25": 567, "s04q26": 531,
    "s04q47": 177, "s04q48": 203, "s04q49": 148,
}
MALI_2017_HOURS = ("s4q15", "s4q16", "s4q17", "s4q30", "s4q31", "s4q32")
CIV_2018_DOT_D = {
    "s14q04a": 904, "s14q04b": 1724, "s14q04c": 3440,
    "s14q04d": 6463, "s14q04e": 2516, "s14q04f": 1820,
}


# ---------------------------------------------------------------------------
# Fast offline config / unit tests (no microdata)
# ---------------------------------------------------------------------------

def test_niger_cs07_and_ag_decisions_present_in_missing_codes_yml():
    mc._load_country.cache_clear()
    specs = mc.country_specs("Niger")
    for rel, var, codes, _ in NIGER_CS07_MIGRATED + NIGER_AG_MIGRATED:
        assert rel in specs, rel
        matched = [d for d in specs[rel].decisions if d.variable == var and d.codes == codes]
        assert len(matched) == 1, (rel, var, codes)
        d = matched[0]
        assert d.tier == "B" and d.evidence
        # Must not collide with GH #2161 manifest selection.
        assert not any(e["kind"] == "issue" and e["locator"].startswith("GH #2161")
                       for e in d.evidence)


def test_niger_local_sentinel_constants_removed_from_scripts_and_niger_py():
    root = countries_root() / "Niger"
    niger_src = (root / "_" / "niger.py").read_text(encoding="utf-8")
    tree = ast.parse(niger_src)
    assigned = {t.id for node in tree.body if isinstance(node, ast.Assign)
                for t in node.targets if isinstance(t, ast.Name)}
    for removed in ("_COMMUNITY_PRICE_SENTINELS", "_COMMUNITY_QUANTITY_SENTINELS",
                    "_DRY_SOLD_KG_CODES", "_DRY_VALUE_CODES"):
        assert removed not in assigned, f"niger.py still defines {removed}"

    for rel in ("2011-12/_/crop_production.py", "2014-15/_/crop_production.py",
                "2021-22/_/plot_inputs.py"):
        text = (root / rel).read_text(encoding="utf-8")
        assert "_na_exact(" not in text, f"{rel} still calls _na_exact"
        for name in ("QTY_SENTINELS", "VALUE_SENTINELS", "DRY_QTY_SENTINELS",
                     "KG_SENTINELS", "SOLD_KG_SENTINELS"):
            assert name not in text, f"{rel} still mentions {name}"


def test_niger_cs07_synthetic_decode_matches_float32_promoted_9999_9():
    rel = "2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta"
    raw = pd.DataFrame({
        "cs07q05": [9999.9, F32_9999_9, 9997.0, 9998.0, 1000.0],
        "cs07q06": [99999.0, 9999.0, 100.0, 0.0, 500.0],
        "cs07q07": [9999.0, 9999.9, F32_9999_9, 9998.5, 500.0],
        "cs07q08": [99999.0, 500.0, 500.0, 500.0, 500.0],
        "cs07q09": [9999.0, 9999.9, F32_9999_9, 10000.0, 250.0],
    })
    out, _, _ = mc.decode(raw, "Niger", rel)
    assert out["cs07q05"].isna().tolist() == [True, True, True, False, False]
    assert out["cs07q06"].isna().tolist() == [True, False, False, False, False]
    assert out["cs07q07"].isna().tolist() == [True, True, True, False, False]
    assert out["cs07q08"].isna().tolist() == [True, False, False, False, False]
    assert out["cs07q09"].isna().tolist() == [True, True, True, False, False]


def test_mali_hours_2014_is_tier_a_decode_and_neither_wave_is_curated():
    mc._load_country.cache_clear()
    specs = mc.country_specs("Mali")
    p1 = specs["2014-15/Data/EACIIND_p1.dta"]
    tier_a_vars = {e.variable: e for e in p1.tier_a}
    for var in MALI_2014_HOURS:
        assert var in tier_a_vars, var
        assert tier_a_vars[var].role == "decode"
        assert tier_a_vars[var].codes == {99: ("missing",)}
        assert not [d for d in p1.decisions if d.variable == var]
    # 2017-18 hours have no entry in Mali/_/missing_codes.yml either.
    s04_17 = specs.get("2017-18/Data/eaci17_s04p1.dta")
    if s04_17 is not None:
        assert not [d for d in s04_17.decisions if d.variable in MALI_2017_HOURS]


def test_cotedivoire_shocks_has_no_curated_missing_codes_decision():
    mc._load_country.cache_clear()
    specs = mc.country_specs("CotedIvoire")
    for rel in ("2018-19/Data/Menage/s14_me_CIV2018.dta", "2021-22/Data/s14b_me_civ2021.dta"):
        spec = specs.get(rel)
        assert spec is None or not spec.decisions, rel


# ---------------------------------------------------------------------------
# End-to-end held-data verification (requires_s3)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_niger_migrated_codes_match_held_counts_and_decode_to_na():
    from lsms_library.local_tools import get_dataframe
    croot = countries_root() / "Niger"
    cache = {}
    for rel, var, codes, counts in NIGER_CS07_MIGRATED + NIGER_AG_MIGRATED:
        if rel not in cache:
            path = str(croot / rel)
            cache[rel] = (
                get_dataframe(path, convert_categoricals=False, missing_codes=False),
                get_dataframe(path, convert_categoricals=False),
                get_dataframe(path, convert_categoricals=True),
            )
        raw, dec_code, dec_lab = cache[rel]
        raw_num = pd.to_numeric(raw[var], errors="coerce")
        for code, expected in counts.items():
            hit = raw_num == code
            assert int(hit.sum()) == expected, (rel, var, code)
            assert dec_code.loc[hit, var].isna().all(), (rel, var, code)
            assert dec_lab.loc[hit, var].isna().all(), (rel, var, code)


@pytest.mark.requires_s3
def test_niger_served_tables_and_derivation_inputs_report_migrated_codes():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        niger = ll.Country("Niger")
        cp = niger.community_prices()
        crop = niger.crop_production()
        inputs = niger.plot_inputs()
    # No sentinel leaks into served frames.
    assert not cp["Price"].isin([9999.0, 99999.0]).any()
    assert not cp["Quantity"].isin([9999.0, 99999.0, 9999.9, F32_9999_9]).any()
    assert not crop["Quantity"].isin([9999, 99999, 999999]).any()
    assert not crop["Value_sold"].isin([9999999]).any()
    assert not inputs.xs("2021-22", level="t")["Quantity"].isin([9999]).any()
    # Missing-codes audit summaries reflect the migrated tier-B cells.
    assert cp.attrs["missing_codes"]["Niger"]["by_tier"]["B"] >= 20000
    assert crop.attrs["missing_codes"]["Niger"]["by_tier"]["B"] >= 200
    assert inputs.attrs["missing_codes"]["Niger"]["by_tier"]["B"] >= 84
    # derivation_inputs still read natively and return expected row counts.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert len(niger.derivation_inputs("Niger::community_prices::first-entry-of-duplicate")) == 30
        assert len(niger.derivation_inputs("Niger::community_prices::inferred-grams")) == 83
        assert len(niger.derivation_inputs("Niger::crop_production::dry-season-sold-kg-no-sale")) == 7
        assert len(niger.derivation_inputs("Niger::crop_production::hh-crop-sale-single-row")) == 1848


@pytest.mark.requires_s3
def test_mali_hours_held_counts_and_2017_no_sentinels():
    from lsms_library.local_tools import get_dataframe
    croot = countries_root() / "Mali"
    p1_path = str(croot / "2014-15/Data/EACIIND_p1.dta")
    raw14 = get_dataframe(p1_path, convert_categoricals=False, missing_codes=False)
    dec14 = get_dataframe(p1_path, convert_categoricals=False)
    for var, n99 in MALI_2014_HOURS.items():
        s = pd.to_numeric(raw14[var], errors="coerce")
        assert int((s == 99).sum()) == n99, var
        assert int(s.isin([999, 9999]).sum()) == 0, var
        assert dec14.loc[s == 99, var].isna().all(), var

    p17_path = str(croot / "2017-18/Data/eaci17_s04p1.dta")
    raw17 = get_dataframe(p17_path, convert_categoricals=False, missing_codes=False)
    for var in MALI_2017_HOURS:
        s = pd.to_numeric(raw17[var], errors="coerce")
        assert int(s.isin([99, 999, 9999]).sum()) == 0, var
        assert float(s.max()) <= 31.0, var


@pytest.mark.requires_s3
def test_cotedivoire_shocks_extended_missing_tag_counts():
    from lsms_library.data_access import get_data_file
    p18 = get_data_file("CotedIvoire/2018-19/Data/Menage/s14_me_CIV2018.dta")
    with pd.io.stata.StataReader(str(p18), convert_categoricals=False, convert_missing=True) as r:
        df18 = r.read(columns=list(CIV_2018_DOT_D))
    for col, expected_d in CIV_2018_DOT_D.items():
        s = df18[col]
        is_mv = s.map(lambda x: isinstance(x, pd.io.stata.StataMissingValue))
        tags = s[is_mv].map(lambda x: x.string).value_counts().to_dict()
        assert tags == {".": 272046, ".d": expected_d}, (col, tags)

    p21 = get_data_file("CotedIvoire/2021-22/Data/s14b_me_civ2021.dta")
    cols21 = [f"s14bq04{x}" for x in "abcdef"]
    with pd.io.stata.StataReader(str(p21), convert_categoricals=False, convert_missing=True) as r:
        df21 = r.read(columns=cols21)
    for col in cols21:
        s = df21[col]
        is_mv = s.map(lambda x: isinstance(x, pd.io.stata.StataMissingValue))
        tags = s[is_mv].map(lambda x: x.string).value_counts().to_dict()
        assert tags == {".": 299224}, (col, tags)
