"""GH #2280 -- 40-country disjunction & age-threshold derivation census tests.

Tiers:
- Offline synthetic, AST, corpus-inventory, and zero-hash-coupling tests: always
  run under ``-m "not requires_s3"``.
- Held-data empirical sizing tests on ``Uganda`` (8 waves) and ``Togo`` (2 waves):
  marked ``@pytest.mark.requires_s3`` (collection-time gated by ``conftest.py``;
  zero runtime skip calls, zero hardcoded 64-char hex hashes, and
  zero real household identifiers).
"""
from __future__ import annotations

import ast
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, _build_registry
from lsms_library._disjunction_derivation_audit import (
    audit_togo_people_last7days_held,
    audit_uganda_people_last7days_held,
    build_corpus_census,
    compare_policy_options,
    decompose_binary_disjunction,
    decompose_working_age,
    kleene_or,
    lossy_fillna_or,
)
from lsms_library.catalog import countries as catalog_countries


# ---------------------------------------------------------------------------
# Offline synthetic unit tests: 3-valued Kleene OR vs lossy fillna(False) OR
# ---------------------------------------------------------------------------

def test_kleene_or_vs_lossy_fillna_or_full_9cell_truth_table():
    """Pin all 9 truth-table cells for strict 3-valued Kleene OR vs lossy OR."""
    qa = pd.Series(
        [True, True, True, False, False, False, pd.NA, pd.NA, pd.NA],
        dtype="boolean",
    )
    qb = pd.Series(
        [True, False, pd.NA, True, False, pd.NA, True, False, pd.NA],
        dtype="boolean",
    )

    k = kleene_or(qa, qb)
    l = lossy_fillna_or(qa, qb)

    expected_kleene = pd.Series(
        [True, True, True, True, False, pd.NA, True, pd.NA, pd.NA],
        dtype="boolean",
    )
    expected_lossy = pd.Series(
        [True, True, True, True, False, False, True, False, pd.NA],
        dtype="boolean",
    )

    pd.testing.assert_series_equal(k, expected_kleene)
    pd.testing.assert_series_equal(l, expected_lossy)

    # Exact divergence is on (False, NA) and (NA, False) only
    bd = decompose_binary_disjunction(qa, qb)
    assert bd.n_rows == 9
    assert (bd.tt, bd.tf, bd.ft, bd.ff) == (1, 1, 1, 1)
    assert (bd.t_na, bd.na_t) == (1, 1)
    assert (bd.f_na, bd.na_f) == (1, 1)
    assert bd.na_na == 1
    assert bd.kleene_absorbed == 2
    assert bd.partial_nonresponse == 2
    assert bd.second_input_only == 2
    assert bd.total_true == 5
    assert bd.kleene_false == 1
    assert bd.kleene_na == 3


def test_kleene_or_3way_matches_malawi_modern_farm_case():
    """3-way Kleene OR preserves NA on (0, NA, NA), whereas lossy OR yields False."""
    a = pd.Series([False, True, False, pd.NA], dtype="boolean")
    b = pd.Series([pd.NA, pd.NA, False, pd.NA], dtype="boolean")
    c = pd.Series([pd.NA, False, False, pd.NA], dtype="boolean")

    k = kleene_or(a, b, c)
    l = lossy_fillna_or(a, b, c)

    assert pd.isna(k.iloc[0]) and bool(l.iloc[0]) is False
    assert bool(k.iloc[1]) is True and bool(l.iloc[1]) is True
    assert bool(k.iloc[2]) is False and bool(l.iloc[2]) is False
    assert pd.isna(k.iloc[3]) and pd.isna(l.iloc[3])


def test_decompose_working_age_synthetic():
    """Working-age breakdown separates under-cutoff answers, skips, and missing roster."""
    wa = pd.Series([True, True, False, False, pd.NA, pd.NA], dtype="boolean")
    any_ans = pd.Series([True, False, True, False, True, False], dtype=bool)
    roster_ages = pd.Series([25.0, 12.0, 4.0, None], index=["p1", "p2", "p3", "p4"])
    in_act = pd.Series([True, False, False, False], index=["p1", "p2", "p3", "p4"])

    bd = decompose_working_age(
        wa, any_ans, cutoff=10, roster_ages=roster_ages, in_activity=in_act
    )
    assert bd.n_built == 6
    assert bd.n_served_after_dropna_all == 5
    assert (bd.wa_true_answered, bd.wa_true_all_blank) == (1, 1)
    assert (bd.wa_false_answered, bd.wa_false_all_blank) == (1, 1)
    assert (bd.wa_na_answered, bd.wa_na_all_blank) == (1, 1)
    assert bd.roster_ge_cutoff_missing == 1
    assert bd.roster_lt_cutoff_missing == 1
    assert bd.roster_na_missing == 1


# ---------------------------------------------------------------------------
# Offline corpus-wide static & AST inventory tests
# ---------------------------------------------------------------------------

def test_corpus_census_covers_every_catalog_country_and_flags_ast_bugs():
    """Every catalog country is accounted for, and every people_last7days country is classified."""
    census = build_corpus_census()
    expected_catalog = tuple(catalog_countries())
    assert census.catalog_countries == expected_catalog
    assert len(census.catalog_countries) == 38

    # Every country declaring people_last7days must have farm_work, SOB_work, wage_work, working_age
    for country in census.people_last7days_countries:
        cols = {
            r.column for r in census.constructions
            if r.country == country and r.table == "people_last7days"
        }
        assert {"farm_work", "SOB_work", "wage_work", "working_age"} <= cols, (country, cols)

    # Every country declaring labor must appear in the labor inventory
    labor_covered = {r.country for r in census.constructions if r.table == "labor"}
    assert set(census.labor_countries) == labor_covered

    # Exactly 14 people_last7days countries and 9 labor countries on this tree
    assert len(census.people_last7days_countries) == 14
    assert len(census.labor_countries) == 9

    # Malawi modern farm_work and SOB_work are flagged as lossy 2-valued fillna OR
    lossy_pairs = {(r.country, r.column) for r in census.lossy_disjunctions}
    assert lossy_pairs == {("Malawi", "farm_work"), ("Malawi", "SOB_work")}

    # Kleene disjunctions in people_last7days: Malawi wage_work, Nigeria W5 farm/SOB, Uganda SOB
    kleene_pairs = {(r.country, r.column) for r in census.kleene_disjunctions}
    assert kleene_pairs == {
        ("Malawi", "wage_work"),
        ("Nigeria", "farm_work"),
        ("Nigeria", "SOB_work"),
        ("Uganda", "SOB_work"),
    }

    # All 6 AST checks must detect their verified codebase patterns
    ast_by_name = {c.check_name: c for c in census.ast_checks}
    assert len(ast_by_name) == 6
    for name, chk in ast_by_name.items():
        assert chk.detected is True, (name, chk.summary)


def test_zero_build_transforms_closure_coupling_and_deterministic_cache_hashes():
    """Prove _disjunction_derivation_audit is unimported and moves zero cache hashes."""
    # 1. No runtime module under lsms_library/ imports _disjunction_derivation_audit
    pkg_root = Path("lsms_library")
    importers = []
    for py_path in sorted(pkg_root.rglob("*.py")):
        if py_path.name == "_disjunction_derivation_audit.py":
            continue
        text = py_path.read_text(encoding="utf-8")
        if "_disjunction_derivation_audit" in text:
            tree = ast.parse(text, filename=str(py_path))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module and "_disjunction_derivation_audit" in node.module:
                    importers.append(str(py_path))
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_disjunction_derivation_audit" in alias.name:
                            importers.append(str(py_path))
    assert importers == [], f"Unexpected runtime importers: {importers}"

    # 2. Zero _BUILD_TRANSFORMS closure coupling (required unpacking idiom)
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        for part in parts:
            assert "_disjunction_derivation_audit" not in str(part), (name, part)

    # 3. Deterministic 64-hex cache hashes on Uganda and Togo (never hardcode hex literals!)
    for country_name in ("Uganda", "Togo"):
        co = Country(country_name, preload_panel_ids=False)
        h1 = co._table_cache_hash("people_last7days", co.waves)
        h2 = co._table_cache_hash("people_last7days", co.waves)
        assert h1 == h2
        assert len(h1) == 64
        assert all(ch in "0123456789abcdef" for ch in h1)


# ---------------------------------------------------------------------------
# Held-data empirical sizing tests (Uganda 8 waves & Togo 2 waves)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def uganda_held_audits():
    return audit_uganda_people_last7days_held()


@pytest.fixture(scope="module")
def togo_held_audits():
    return audit_togo_people_last7days_held()


EXPECTED_UGANDA_SOB = {
    # wave: (n_built, tf, ft, tt, ff, t_na, na_t, f_na, na_f, na_na)
    "2009-10": (13805, 1297, 327, 102, 12001, 0, 0, 3, 0, 75),
    "2010-11": (12598, 1157, 287, 53, 11049, 0, 0, 0, 0, 52),
    "2011-12": (13595, 1111, 242, 63, 12175, 0, 0, 1, 0, 3),
    "2013-14": (14751, 1299, 199, 66, 10225, 0, 0, 1, 0, 2961),
    "2015-16": (11504, 1299, 194, 28, 9955, 0, 0, 0, 0, 28),
    "2018-19": (8723, 1377, 112, 12, 7222, 0, 0, 0, 0, 0),
    "2019-20": (11193, 1236, 116, 10, 9831, 0, 0, 0, 0, 0),
}

EXPECTED_UGANDA_WA = {
    # wave: (n_served, floor, waT_ans, waT_blk, waF_ans, waF_blk, waNA_ans, waNA_blk, ros_miss_ge)
    "2005-06": (13423, 5, 13421, 0, 2, 0, 0, 0, 414),
    "2009-10": (13804, 5, 13736, 67, 0, 0, 1, 1, 1049),
    "2010-11": (12589, 5, 12502, 32, 12, 11, 32, 9, 2106),
    "2011-12": (13594, 5, 13524, 1, 6, 0, 63, 1, 1831),
    "2013-14": (14748, 10, 11783, 92, 6, 2866, 1, 3, 0),
    "2015-16": (11504, 10, 11476, 28, 0, 0, 0, 0, 2),
    "2018-19": (8723, 10, 8723, 0, 0, 0, 0, 0, 3252),
    "2019-20": (11193, 10, 11193, 0, 0, 0, 0, 0, 46),
}


@pytest.mark.requires_s3
def test_held_uganda_sob_and_working_age_decomposition(uganda_held_audits):
    """Pin exact 8-wave Uganda SOB_work truth table and working_age agreement counts."""
    assert len(uganda_held_audits) == 8
    by_wave = {a.wave: a for a in uganda_held_audits}

    # 2005-06 is 1:1 hh7q4
    w05 = by_wave["2005-06"]
    assert w05.sob_is_disjunction is False
    assert w05.sob_breakdown is None
    assert w05.sob_single_counts == (1540, 11883, 0)

    # 2009-10..2019-20 are 2-question Kleene disjunctions (Q6 | Q8)
    for w, exp in EXPECTED_UGANDA_SOB.items():
        a = by_wave[w]
        assert a.sob_is_disjunction is True
        bd = a.sob_breakdown
        assert bd is not None
        got = (
            bd.n_rows, bd.tf, bd.ft, bd.tt, bd.ff,
            bd.t_na, bd.na_t, bd.f_na, bd.na_f, bd.na_na,
        )
        assert got == exp, (w, got, exp)

    # Total partial-nonresponse rows across 2009-10..2019-20 = 5 (3 + 1 + 1)
    assert sum(by_wave[w].sob_breakdown.partial_nonresponse for w in EXPECTED_UGANDA_SOB) == 5
    assert sum(by_wave[w].sob_breakdown.kleene_absorbed for w in EXPECTED_UGANDA_SOB) == 0
    assert sum(by_wave[w].sob_breakdown.second_input_only for w in EXPECTED_UGANDA_SOB) == 1477

    # working_age vs Section 8/7A responses and roster omissions
    for w, exp in EXPECTED_UGANDA_WA.items():
        a = by_wave[w]
        wb = a.working_age_breakdown
        got = (
            a.n_served, wb.cutoff,
            wb.wa_true_answered, wb.wa_true_all_blank,
            wb.wa_false_answered, wb.wa_false_all_blank,
            wb.wa_na_answered, wb.wa_na_all_blank,
            wb.roster_ge_cutoff_missing,
        )
        assert got == exp, (w, got, exp)
        assert wb.n_served_after_dropna_all == a.n_served

    assert sum(a.n_served for a in uganda_held_audits) == 99578


@pytest.mark.requires_s3
def test_held_togo_flags_and_working_age_cutoff_gap(togo_held_audits):
    """Pin Togo 2018 & 2021-22 1:1 flags and Age>=6 vs EHCVM floor>=5 gap."""
    assert len(togo_held_audits) == 2
    by_wave = {a.wave: a for a in togo_held_audits}

    # 2018
    w18 = by_wave["2018"]
    assert w18.sob_is_disjunction is False
    assert w18.sob_single_counts == (4102, 19047, 2133)
    assert w18.n_served == 25282
    assert w18.s04_not_in_roster == 2
    wb18 = w18.working_age_breakdown
    assert (wb18.wa_true_answered, wb18.wa_true_all_blank) == (22182, 55)
    assert (wb18.wa_false_answered, wb18.wa_false_all_blank) == (965, 2078)
    assert (wb18.wa_na_answered, wb18.wa_na_all_blank) == (2, 0)
    assert (w18.alt_cutoff_age_band_total, w18.alt_cutoff_age_band_answered, w18.alt_cutoff_age_band_any_yes) == (915, 913, 14)
    assert w18.alt_cutoff_wa_false_answered == 52

    # 2021-22
    w21 = by_wave["2021-22"]
    assert w21.sob_is_disjunction is False
    assert w21.sob_single_counts == (4172, 20704, 3939)
    assert w21.n_served == 28815
    assert w21.s04_not_in_roster == 0
    wb21 = w21.working_age_breakdown
    assert (wb21.wa_true_answered, wb21.wa_true_all_blank) == (23934, 34)
    assert (wb21.wa_false_answered, wb21.wa_false_all_blank) == (942, 3905)
    assert (wb21.wa_na_answered, wb21.wa_na_all_blank) == (0, 0)
    assert (w21.alt_cutoff_age_band_total, w21.alt_cutoff_age_band_answered, w21.alt_cutoff_age_band_any_yes) == (869, 865, 1)
    assert w21.alt_cutoff_wa_false_answered == 77


@pytest.mark.requires_s3
def test_held_policy_option_comparison_metrics(uganda_held_audits, togo_held_audits):
    """Pin Option 1A vs Option 1B vs Option 2 row-density and re-warm blast radius."""
    census = build_corpus_census()
    opt_1a, opt_1b, opt_2 = compare_policy_options(
        census, uganda_held_audits, togo_held_audits
    )

    # Option 1A: 12 countries, ~100% of Uganda & Togo rows stamped, breaks sparsity
    assert opt_1a.countries_rewarmed == 12
    assert opt_1a.country_tables_rewarmed == 335
    assert opt_1a.uganda_stamped_share_all_eval == pytest.approx(1.0)
    assert opt_1a.togo_stamped_share_all_eval > 0.999
    assert opt_1a.breaks_derivation_sparsity is True

    # Option 1B: 3 countries, 86.5% Uganda unconditional / 10.6% True-only, 0% Togo
    assert opt_1b.countries_rewarmed == 3
    assert opt_1b.country_tables_rewarmed == 103
    assert opt_1b.uganda_stamped_rows_all_eval == 86155
    assert opt_1b.uganda_stamped_rows_true_only == 10587
    assert opt_1b.togo_stamped_rows_all_eval == 0

    # Option 2: 0 re-warmed countries, preserves sparsity
    assert opt_2.countries_rewarmed == 0
    assert opt_2.country_tables_rewarmed == 0
    assert opt_2.breaks_derivation_sparsity is False
