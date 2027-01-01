"""Tests for GH #1121 plot_labor.source taxonomy & Tier-C containment audit.

Two tiers:
  1. Offline unit tests (data-free):
     - Static 40-country ``plot_labor.source`` vocabulary inventory across
       ``countries_root()`` (15 declaring countries, post-PR #1186 lowercase
       labels, GhanaSPS 7-value & GhanaLSS ``{exchange, hired}``,
       ISA free/exchange ``'other'`` vs. GhanaSPS residual ``'other'``).
     - Containment classification & aggregation invariants on synthetic frames
       using strictly non-numeric prefixed IDs (``syn_hh_*``, ``syn_ea_*``,
       ``syn_plot_*``): conservation of ``PersonDays``/``Cost``, zero within-key
       collisions after reaggregation, explicit refusal on flat rename without
       reaggregation, non-conflation of ``'exchange/hired'`` into pure
       ``hired_paid`` or ``communal_exchange``, non-additive wage-rate guards,
       GhanaSPS 2009-10 ``family`` wave-scope disclosure, and
       the difference between ``transformations.total_*_labor_days`` and the
       proposed buckets.  Unsafe layouts are refused.
     - Import & sanctioned IO check: AST scan that
       ``_plot_labor_source_taxonomy_audit`` is unimported by package code,
       ``_BUILD_TRANSFORMS`` closure check, and deterministic 64-hex hash
       stability checks (zero hardcoded hex digests).
  2. Held-data L1 tests (``@pytest.mark.requires_s3``):
     - Single-load module-scoped fixtures for ``GhanaSPS`` (2009-10, 2013-14,
       2017-18) and ``GhanaLSS`` (1987-88, 1988-89) pinning exact per-wave
       ``source`` row/household/day/cost/wage-rate distributions, collision
       counts, ``total_labor_days`` warning and selector differences, and
       disjointness of synthetic test IDs against real ``Country.sample()`` IDs
       across all waves.
"""
from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _plot_labor_source_taxonomy_audit as audit
from lsms_library.country import Country, Wave
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


REPO_ROOT = Path(__file__).resolve().parents[1]
PKG_ROOT = REPO_ROOT / "lsms_library"

SYNTHETIC_HH_IDS: tuple[str, ...] = ("syn_hh_01", "syn_hh_02", "syn_hh_03")
SYNTHETIC_EA_IDS: tuple[str, ...] = ("syn_ea_01", "syn_ea_02")


def _synthetic_ghanasps_frame() -> pd.DataFrame:
    """Multi-wave synthetic GhanaSPS-like frame (2009-10 + 2013-14) with prefixed IDs."""
    rows = [
        # 2009-10: casual + permanent + family (all on same plot-stage -> hired collision!)
        ("syn_hh_01", "2009-10", "syn_ea_01", "syn_plot_01", "major", "land_preparation", "casual",
         10.0, 6.0, np.nan, np.nan, np.nan, pd.NA, "::plot_labor::workers-times-days"),
        ("syn_hh_01", "2009-10", "syn_ea_01", "syn_plot_01", "major", "land_preparation", "permanent",
         5.0, 8.0, np.nan, np.nan, np.nan, pd.NA, "::plot_labor::workers-times-days"),
        ("syn_hh_01", "2009-10", "syn_ea_01", "syn_plot_01", "major", "land_preparation", "family",
         20.0, 5.0, np.nan, np.nan, np.nan, pd.NA, "::plot_labor::workers-times-days"),
        # 2013-14: self + family on same plot-stage (collision!) + communal + hired + other
        ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "self",
         6.0, np.nan, np.nan, np.nan, np.nan, pd.NA, pd.NA),
        ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "family",
         14.0, np.nan, np.nan, np.nan, np.nan, pd.NA, "::plot_labor::workers-times-days"),
        ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "communal",
         8.0, np.nan, np.nan, np.nan, np.nan, pd.NA, "::plot_labor::workers-times-days"),
        ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "hired",
         12.0, np.nan, 10.0, 7.0, 5.0, "Day", "::plot_labor::workers-times-days"),
        ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "other",
         4.0, np.nan, np.nan, np.nan, np.nan, pd.NA, "::plot_labor::workers-times-days"),
        # 2013-14: household with ONLY self labor (omitted entirely by total_family_labor_days!)
        ("syn_hh_02", "2013-14", "syn_ea_02", "syn_plot_02", "last", "harvesting", "self",
         9.0, np.nan, np.nan, np.nan, np.nan, pd.NA, pd.NA),
    ]
    idx = pd.MultiIndex.from_tuples(
        [r[:7] for r in rows],
        names=["i", "t", "v", "plot_id", "season", "stage", "source"],
    )
    df = pd.DataFrame(
        [r[7:] for r in rows],
        index=idx,
        columns=[
            "PersonDays", "Hours", "WageRateMen", "WageRateWomen",
            "WageRateChildren", "WageUnit", "Derivation",
        ],
    )
    df.attrs["country"] = "GhanaSPS"
    return df


def _synthetic_ghanalss_frame() -> pd.DataFrame:
    """Synthetic GhanaLSS-like frame with hired (Cost) and exchange (PersonDays)."""
    rows = [
        ("1987-88", "syn_hh_01", "Farm-level", "clearing_and_land_preparation", "hired", "male", 5000.0, np.nan),
        ("1987-88", "syn_hh_01", "Farm-level", "harvesting", "hired", "female", 1500.0, np.nan),
        ("1987-88", "syn_hh_01", "Farm-level", "Farm-level", "exchange", "Farm-level", np.nan, 12.0),
        ("1987-88", "syn_hh_02", "Farm-level", "Farm-level", "exchange", "Farm-level", np.nan, 8.0),
    ]
    idx = pd.MultiIndex.from_tuples(
        [r[:6] for r in rows],
        names=["t", "i", "plot_id", "stage", "source", "worker"],
    )
    df = pd.DataFrame([r[6:] for r in rows], index=idx, columns=["Cost", "PersonDays"])
    df.attrs["country"] = "GhanaLSS"
    return df


class TestCorpusVocabularyInventoryOffline:
    def test_static_40_country_plot_labor_inventory(self):
        inv = audit.inventory_corpus_plot_labor_sources()

        assert inv["countries_with_scheme"] == 38
        assert inv["n_plot_labor_countries"] == 15
        assert inv["plot_labor_countries"] == [
            "Benin", "Burkina_Faso", "CotedIvoire", "Ethiopia",
            "GhanaLSS", "GhanaSPS", "Guinea-Bissau", "Malawi",
            "Mali", "Niger", "Nigeria", "Senegal",
            "Tanzania", "Togo", "Uganda",
        ]
        # Post-PR #1186 invariant: strictly lowercase across all 15 countries
        assert inv["all_lowercase"] is True
        assert inv["corpus_source_union"] == (
            "casual", "communal", "exchange", "family",
            "hired", "other", "permanent", "self",
        )
        assert inv["extended_vocabulary_countries"] == ["GhanaLSS", "GhanaSPS"]
        assert len(inv["core_three_countries"]) == 13

        # GhanaSPS: 7-value vocabulary
        gsps = inv["per_country"]["GhanaSPS"]
        assert gsps["served_sources"] == list(audit.GHANASPS_ALL_SOURCES)
        assert gsps["has_harmonize_labor_source_org"] is True
        assert gsps["other_semantics"] == "residual_specify"

        # GhanaLSS: 'exchange' and 'hired', no combined 'exchange/hired'
        glss = inv["per_country"]["GhanaLSS"]
        assert glss["served_sources"] == ["exchange", "hired"]
        assert "exchange/hired" not in glss["served_sources"]
        assert glss["other_semantics"] == "absent"

        # Semantic overload of 'other': 6 ISA free/exchange vs 1 GhanaSPS residual
        overloads = inv["semantic_overloads"]["other"]
        assert overloads["free_or_exchange_countries"] == [
            "Ethiopia", "Malawi", "Mali", "Niger", "Nigeria", "Uganda",
        ]
        assert overloads["residual_specify_countries"] == ["GhanaSPS"]

        # Vocabulary matrix shape & completeness
        vm = inv["vocabulary_matrix"]
        assert len(vm) == 15
        assert bool(vm["all_lowercase"].all()) is True

    def test_explicit_utf8_encoding_discipline_and_c_locale_inventory(self):
        # 1. Static AST check: every text/org file read in both the audit module
        #    and this test module passes encoding='utf-8' explicitly.
        target_files = [
            PKG_ROOT / "_plot_labor_source_taxonomy_audit.py",
            Path(__file__).resolve(),
        ]
        violations: list[str] = []
        for path in target_files:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func_name: str | None = None
                if isinstance(node.func, ast.Name) and node.func.id in (
                    "open",
                    "all_dfs_from_orgfile",
                ):
                    func_name = node.func.id
                elif isinstance(node.func, ast.Attribute) and node.func.attr in (
                    "open",
                    "read_text",
                ):
                    func_name = node.func.attr
                if func_name is None:
                    continue
                enc_kw = next((kw for kw in node.keywords if kw.arg == "encoding"), None)
                if (
                    enc_kw is None
                    or not isinstance(enc_kw.value, ast.Constant)
                    or str(enc_kw.value.value).lower().replace("_", "-") != "utf-8"
                ):
                    violations.append(f"{path.name}:{node.lineno}:{func_name}")
        assert not violations, f"Text/org reads missing explicit encoding='utf-8': {violations}"

        # 2. Subprocess check under strict ASCII/C locale (LC_ALL=C LANG=C PYTHONUTF8=0).
        env = dict(os.environ)
        env.update({
            "LC_ALL": "C",
            "LANG": "C",
            "PYTHONUTF8": "0",
            "PYTHONPATH": str(REPO_ROOT),
            "LSMS_COUNTRIES_ROOT": str(countries_root()),
        })
        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import locale; "
                    "from lsms_library._plot_labor_source_taxonomy_audit import "
                    "inventory_corpus_plot_labor_sources; "
                    "inv = inventory_corpus_plot_labor_sources(); "
                    "assert locale.getpreferredencoding(False).upper() in ('ANSI_X3.4-1968', 'ASCII', 'US-ASCII'), "
                    "locale.getpreferredencoding(False); "
                    "assert inv['n_plot_labor_countries'] == 15; "
                    "assert inv['per_country']['GhanaSPS']['served_sources'] == "
                    "['casual', 'communal', 'family', 'hired', 'other', 'permanent', 'self']"
                ),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        assert proc.returncode == 0, f"C-locale inventory failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"


class TestContainmentAndAggregationInvariantsOffline:
    def test_conflated_exchange_hired_never_misfiled(self):
        for raw_label in ("exchange/hired", "hired/exchange", "exchange_or_hired", "hired_or_exchange"):
            res = audit.classify_labor_source(raw_label, country="SyntheticSurvey", wave="2020")
            assert res["bucket"] == "conflated_nonfamily"
            assert res["is_conflated"] is True
            assert res["bucket"] not in ("hired_paid", "communal_exchange")

        idx = pd.MultiIndex.from_tuples(
            [
                ("2020", "syn_hh_01", "syn_plot_01", "family"),
                ("2020", "syn_hh_01", "syn_plot_01", "exchange/hired"),
                ("2020", "syn_hh_02", "syn_plot_02", "hired"),
            ],
            names=["t", "i", "plot_id", "source"],
        )
        df = pd.DataFrame({"PersonDays": [10.0, 7.0, 5.0]}, index=idx)
        proj = audit.project_labor_source_containment(df, country="SyntheticSurvey", reaggregate=True)
        assert proj.index.is_unique
        assert proj.xs("conflated_nonfamily", level="source")["PersonDays"].sum() == pytest.approx(7.0)
        assert proj.xs("hired_paid", level="source")["PersonDays"].sum() == pytest.approx(5.0)
        assert proj.attrs["source_containment_disclosure"]["conflated_rows"] == 1
        assert proj.attrs["source_containment_disclosure"]["person_days_conserved"] is True

    def test_other_disambiguates_isa_exchange_vs_ghanasps_residual(self):
        for ctry in sorted(audit.CORPUS_ISA_EXCHANGE_OTHER_COUNTRIES):
            assert audit.classify_labor_source("other", country=ctry)["bucket"] == "communal_exchange"
        assert audit.classify_labor_source("other", country="GhanaSPS")["bucket"] == "residual_other"
        # Unknown/missing country must NOT assume ISA free/exchange semantics
        anon = audit.classify_labor_source("other", country=None)
        assert anon["bucket"] == "residual_other"
        assert anon["wave_scope_caveat"] is not None

        with pytest.raises(ValueError, match="Unrecognized"):
            audit.classify_labor_source("phantom_source", country="GhanaSPS")

    def test_ghanasps_containment_conservation_collisions_and_wave1_caveat(self):
        df = _synthetic_ghanasps_frame()
        before = df.copy(deep=True)

        # Flat rename without reaggregation MUST refuse colliding keys (casual+permanent & self+family)
        with pytest.raises(ValueError, match="2 colliding key"):
            audit.project_labor_source_containment(df, country="GhanaSPS", reaggregate=False)
        assert df.equals(before)

        # With reaggregation: unique index, exact PersonDays conservation, weighted Hours, W1 caveat
        proj = audit.project_labor_source_containment(df, country="GhanaSPS", reaggregate=True)
        assert proj.index.is_unique
        disc = proj.attrs["source_containment_disclosure"]
        assert disc["rows_in"] == 9
        assert disc["rows_out"] == 7
        assert disc["colliding_groups"] == 2
        assert disc["colliding_rows"] == 4
        assert disc["person_days_conserved"] is True
        assert any("2009-10" in c and "A362" in c for c in disc["wave_scope_caveats"])

        # 2009-10 casual(10d @ 6h) + permanent(5d @ 8h) -> hired_paid(15d @ (60+40)/15 h)
        row_h09 = proj.loc[("syn_hh_01", "2009-10", "syn_ea_01", "syn_plot_01", "major", "land_preparation", "hired_paid")]
        assert row_h09["PersonDays"] == pytest.approx(15.0)
        assert row_h09["Hours"] == pytest.approx(100.0 / 15.0)

        # 2013-14 self(6d) + family(14d) -> own_household(20d); other stays residual_other(4d)
        row_own13 = proj.loc[("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "own_household")]
        assert row_own13["PersonDays"] == pytest.approx(20.0)
        row_res13 = proj.loc[("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "residual_other")]
        assert row_res13["PersonDays"] == pytest.approx(4.0)

    @pytest.mark.parametrize("level", ["country", "t", "i", "plot_id", "season", "stage"])
    def test_a_key_dimension_left_as_a_column_is_refused(self, level):
        """Grouping on the index alone would add up different countries, waves, plots."""
        df = pd.concat({"GhanaSPS": _synthetic_ghanasps_frame()}, names=["country"])
        assert audit.project_labor_source_containment(df).index.is_unique
        with pytest.raises(ValueError, match=level):
            audit.project_labor_source_containment(df.reset_index(level))
        with pytest.raises(ValueError, match=level):
            audit.simulate_total_labor_days_audit(df.reset_index(level))

    def test_unnamed_level_and_missing_household_are_refused(self):
        df = _synthetic_ghanasps_frame()
        unnamed = df.rename_axis(index={"v": None})
        with pytest.raises(ValueError, match="named"):
            audit.project_labor_source_containment(unnamed, country="GhanaSPS")
        with pytest.raises(ValueError, match="'i'"):
            audit.project_labor_source_containment(df.droplevel("i"), country="GhanaSPS")

    @pytest.mark.parametrize("dtype", ["float64", "Float64"])
    def test_a_total_over_nothing_recorded_is_nan(self, dtype):
        assert np.isnan(audit._total(pd.Series([None, None], dtype=dtype)))
        assert audit._total(pd.Series([None, 0], dtype=dtype)) == 0.0

    def test_two_countries_with_the_same_local_keys_stay_apart(self):
        one = _synthetic_ghanasps_frame()
        pooled = pd.concat({"GhanaSPS": one, "Mali": one}, names=["country"])
        proj = audit.project_labor_source_containment(pooled)
        by_country = proj["PersonDays"].groupby(level="country").sum()
        assert by_country.to_dict() == {
            "GhanaSPS": one["PersonDays"].sum(), "Mali": one["PersonDays"].sum(),
        }
        # 'other' is residual in one and exchange in the other
        assert "residual_other" not in proj.xs("Mali", level="country").index.get_level_values("source")
        with pytest.raises(ValueError, match="one country"):
            audit.simulate_total_labor_days_audit(pooled)

    def test_rates_in_different_units_do_not_survive_side_by_side(self):
        idx = pd.MultiIndex.from_tuples(
            [("syn_hh_01", "2013-14", "syn_plot_01", s) for s in ("casual", "permanent")],
            names=["i", "t", "plot_id", "source"],
        )
        df = pd.DataFrame(
            {"PersonDays": [4.0, 6.0], "WageRateMen": [10.0, np.nan],
             "WageRateWomen": [np.nan, 8.0], "WageUnit": ["Day", "Acres"],
             "Derivation": ["::a::x+::a::y", "::a::x"]},
            index=idx,
        )
        with pytest.raises(ValueError, match="non-additive rate column"):
            audit.project_labor_source_containment(df, country="GhanaSPS")
        got = audit.project_labor_source_containment(
            df, country="GhanaSPS", on_rate_collision="null_and_count"
        ).iloc[0]
        assert got[["WageRateMen", "WageRateWomen", "WageUnit"]].isna().all()
        assert got["Derivation"] == "::a::x+::a::y"

    def test_non_additive_wage_rates_never_summed_on_collision(self):
        idx = pd.MultiIndex.from_tuples(
            [
                ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "casual"),
                ("syn_hh_01", "2013-14", "syn_ea_01", "syn_plot_01", "last", "weeding", "permanent"),
            ],
            names=["i", "t", "v", "plot_id", "season", "stage", "source"],
        )
        df = pd.DataFrame(
            {"PersonDays": [4.0, 6.0], "WageRateMen": [10.0, 15.0], "WageUnit": ["Day", "Day"]},
            index=idx,
        )
        with pytest.raises(ValueError, match="non-additive rate column"):
            audit.project_labor_source_containment(df, country="GhanaSPS", reaggregate=True, on_rate_collision="refuse")

        proj = audit.project_labor_source_containment(
            df, country="GhanaSPS", reaggregate=True, on_rate_collision="null_and_count"
        )
        assert proj.index.is_unique and len(proj) == 1
        assert proj["PersonDays"].iloc[0] == pytest.approx(10.0)
        assert pd.isna(proj["WageRateMen"].iloc[0])
        assert proj.attrs["source_containment_disclosure"]["rate_collisions_nulled"] == 1

    def test_transformations_selector_audit_on_synthetic_ghanasps_and_ghanalss(self):
        gsps_res = audit.simulate_total_labor_days_audit(_synthetic_ghanasps_frame(), country="GhanaSPS")
        w09 = gsps_res["per_wave"]["2009-10"]
        assert np.isnan(w09["exact_hired_days"])  # no 'hired' row, not a zero
        assert w09["own_household_includes_exchange"] is True
        assert w09["hired_paid_days"] == pytest.approx(15.0)
        assert w09["hired_selector_omitted_days"] == pytest.approx(15.0)
        assert w09["hired_selector_omitted_share"] == pytest.approx(1.0)

        w13 = gsps_res["per_wave"]["2013-14"]
        assert w13["exact_family_days"] == pytest.approx(14.0)
        assert w13["own_household_days"] == pytest.approx(29.0)  # 6 + 14 + 9
        assert w13["family_selector_omitted_days"] == pytest.approx(15.0)  # 6 + 9
        assert w13["family_selector_omitted_hhs"] == 1  # syn_hh_02 omitted entirely!

        glss_res = audit.simulate_total_labor_days_audit(_synthetic_ghanalss_frame(), country="GhanaLSS")
        assert glss_res["exact_family_error"] is not None and "KeyError" in glss_res["exact_family_error"]
        assert len(glss_res["coverage_warnings"]) == 1
        assert glss_res["coverage_warnings"][0]["rounds"] == {("GhanaLSS", "1987-88"): ("exchange",)}
        w87 = glss_res["per_wave"]["1987-88"]
        assert w87["total_labor_days"] == pytest.approx(20.0)
        assert np.isnan(w87["exact_hired_days"])  # hired rows carry a cost, no days
        assert w87["bucket_days"]["communal_exchange"] == pytest.approx(20.0)


class TestZeroHashCouplingAndSanctionedIOOffline:
    def test_audit_module_unimported_sanctioned_and_zero_build_closure_coupling(self):
        audit_path = PKG_ROOT / "_plot_labor_source_taxonomy_audit.py"
        assert audit_path.is_file()

        # 1. AST scan: no other module under lsms_library/ imports _plot_labor_source_taxonomy_audit.
        importers: list[str] = []
        for py_file in PKG_ROOT.rglob("*.py"):
            if py_file.resolve() == audit_path.resolve():
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_plot_labor_source_taxonomy_audit" in alias.name:
                            importers.append(str(py_file.relative_to(REPO_ROOT)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_plot_labor_source_taxonomy_audit" in mod or any(
                        a.name == "_plot_labor_source_taxonomy_audit" for a in node.names
                    ):
                        importers.append(str(py_file.relative_to(REPO_ROOT)))
        assert not importers, f"Audit module imported by package code: {importers}"

        # 2. Sanctioned read-only IO check on the audit module itself.
        audit_src = audit_path.read_text(encoding="utf-8")
        for forbidden in ("read_stata", "pyreadstat", "dvc.api", "to_parquet"):
            assert forbidden not in audit_src, f"Forbidden IO token {forbidden!r} in audit module"

        # 3. Absent from _BUILD_TRANSFORMS and every build closure walk.
        assert all("_plot_labor_source_taxonomy_audit" not in qn for qn in _build_registry._BUILD_TRANSFORMS)
        leaked: list[str] = []
        for _name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0
            leaked.extend(p.split("=")[0] for p in parts if "_plot_labor_source_taxonomy_audit" in p)
        assert not leaked, f"Audit module leaked into build closure: {leaked}"

        # 4. Deterministic 64-hex cache-hash computation (no hardcoded hex digests).
        for ctry_name, sample_wave in (("GhanaSPS", "2013-14"), ("GhanaLSS", "1987-88")):
            c = Country(ctry_name, preload_panel_ids=False)
            ch1 = c._table_cache_hash("plot_labor", c.waves)
            ch2 = c._table_cache_hash("plot_labor", c.waves)
            assert ch1 == ch2 and re.fullmatch(r"[0-9a-f]{64}", ch1)
            w = Wave(sample_wave, sample_wave, c)
            wh1 = w._input_hash("plot_labor")
            wh2 = w._input_hash("plot_labor")
            assert wh1 == wh2 and re.fullmatch(r"[0-9a-f]{64}", wh1)


# ---------------------------------------------------------------------------
# Held-data L1 tests (module-scoped single load per country)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def held_ghanasps_audit():
    pl = audit.load_ghanasps_plot_labor(("2009-10", "2013-14", "2017-18"))
    croot = Path(countries_root())
    raw_stage = {
        w: get_dataframe(str(croot / "GhanaSPS" / w / "Data" / "04m_aglabourquestions.dta"))
        for w in ("2013-14", "2017-18")
    }
    raw_pay13 = get_dataframe(str(croot / "GhanaSPS" / "2013-14" / "Data" / "04m_aglabour.dta"))
    return pl, audit.audit_ghanasps_plot_labor(pl, raw_stage_by_wave=raw_stage, raw_pay_2013=raw_pay13)


@pytest.fixture(scope="module")
def held_ghanalss_audit():
    pl = audit.load_ghanalss_plot_labor(("1987-88", "1988-89"))
    croot = Path(countries_root())
    raw = {
        w: get_dataframe(str(croot / "GhanaLSS" / w / "Data" / "Y09D3B.DAT"))
        for w in ("1987-88", "1988-89")
    }
    return pl, audit.audit_ghanalss_plot_labor(pl, raw_y09d3b_by_wave=raw)


@pytest.mark.requires_s3
class TestHeldGhanaPlotLaborSourceTaxonomy:
    def test_ghanasps_per_wave_source_counts_days_and_selector_differences(self, held_ghanasps_audit):
        pl, res = held_ghanasps_audit
        assert len(pl) == 89887
        assert list(pl.index.names) == ["i", "t", "v", "plot_id", "season", "stage", "source"]
        assert sorted(set(pl.index.get_level_values("source").astype(str))) == list(
            audit.GHANASPS_ALL_SOURCES
        )
        assert res["waves_audited"] == ["2009-10", "2013-14", "2017-18"]

        # 2009-10 exact counts (casual, permanent, family; Hours populated; no WageRate*)
        w09 = res["per_wave"]["2009-10"]
        assert w09["total_rows"] == 30864
        assert w09["total_households"] == 2655
        assert w09["total_plots"] == 5103
        assert w09["total_person_days"] == pytest.approx(867250.0)
        assert w09["sources_present"] == ["casual", "family", "permanent"]
        assert {k: v["rows"] for k, v in w09["by_source"].items()} == {
            "casual": 7775, "family": 19291, "permanent": 3798,
        }
        assert {k: v["households"] for k, v in w09["by_source"].items()} == {
            "casual": 1908, "family": 2418, "permanent": 525,
        }
        assert {k: v["person_days_sum"] for k, v in w09["by_source"].items()} == {
            "casual": 223970.0, "family": 551779.0, "permanent": 91501.0,
        }
        assert {k: v["Hours_nonnull"] for k, v in w09["by_source"].items()} == {
            "casual": 7767, "family": 19281, "permanent": 3792,
        }
        assert w09["by_source"]["casual"]["WageRateMen_nonnull"] == 0
        assert w09["by_source"]["permanent"]["WageRateMen_nonnull"] == 0
        assert w09["cooccurrence"]["casual_and_permanent_colliding_keys"] == 1253
        assert w09["cooccurrence"]["naive_self_to_family_colliding_keys"] == 0

        # 2013-14 exact counts
        w13 = res["per_wave"]["2013-14"]
        assert w13["total_rows"] == 27874
        assert w13["total_households"] == 2516
        assert w13["total_person_days"] == pytest.approx(485331.0)
        assert w13["sources_present"] == ["communal", "family", "hired", "other", "self"]
        assert {k: v["rows"] for k, v in w13["by_source"].items()} == {
            "communal": 975, "family": 8894, "hired": 3831, "other": 256, "self": 13918,
        }
        assert {k: v["person_days_sum"] for k, v in w13["by_source"].items()} == {
            "communal": 33070.0, "family": 217516.0, "hired": 93086.0, "other": 4573.0, "self": 137086.0,
        }
        assert w13["by_source"]["hired"]["WageRateMen_nonnull"] == 3418
        assert w13["by_source"]["hired"]["WageRateWomen_nonnull"] == 1365
        assert w13["by_source"]["hired"]["WageRateChildren_nonnull"] == 119
        assert w13["hired_wage_by_unit"]["Day"]["men_median"] == pytest.approx(10.0)
        assert w13["cooccurrence"]["naive_self_to_family_colliding_keys"] == 6828
        assert w13["cooccurrence"]["naive_w1_family_fold_colliding_keys"] == 7278
        assert w13["raw_instrument_notes"]["whoworkedother_nonempty"] == 424

        # 2017-18 exact counts
        w17 = res["per_wave"]["2017-18"]
        assert w17["total_rows"] == 31149
        assert w17["total_households"] == 2799
        assert w17["total_person_days"] == pytest.approx(459549.0)
        assert w17["sources_present"] == ["communal", "family", "hired", "other", "self"]
        assert {k: v["rows"] for k, v in w17["by_source"].items()} == {
            "communal": 948, "family": 11292, "hired": 3832, "other": 180, "self": 14897,
        }
        assert {k: v["person_days_sum"] for k, v in w17["by_source"].items()} == {
            "communal": 19546.0, "family": 248438.0, "hired": 72264.0, "other": 2097.0, "self": 117204.0,
        }
        assert w17["by_source"]["hired"]["WageRateMen_nonnull"] == 3378
        assert w17["by_source"]["hired"]["WageRateWomen_nonnull"] == 532
        assert w17["by_source"]["hired"]["WageRateChildren_nonnull"] == 0
        assert w17["hired_wage_by_unit"]["Day"]["men_median"] == pytest.approx(20.0)
        assert w17["cooccurrence"]["naive_self_to_family_colliding_keys"] == 9000
        assert w17["cooccurrence"]["naive_w1_family_fold_colliding_keys"] == 9388
        assert w17["raw_instrument_notes"]["whoworkedother_nonempty"] == 191

        # Counterfactual selector audit across all 3 pooled waves:
        # - 2009-10 has no 'hired' label: its casual+permanent days are 315,471.0 (2,034 HHs)
        # - 2013-14 & 2017-18: 'family' leaves out 'self'
        sa = res["selector_audit"]
        assert sa["disclosure"]["rows_in"] == 89887
        assert sa["disclosure"]["rows_out"] == 72806
        assert sa["disclosure"]["colliding_groups"] == 17081
        assert sa["disclosure"]["person_days_conserved"] is True
        assert any("2009-10" in c and "A362" in c for c in sa["disclosure"]["wave_scope_caveats"])
        assert np.isnan(sa["per_wave"]["2009-10"]["exact_hired_days"])
        assert sa["per_wave"]["2009-10"]["hired_paid_days"] == pytest.approx(315471.0)
        assert sa["per_wave"]["2009-10"]["hired_selector_omitted_days"] == pytest.approx(315471.0)
        assert sa["per_wave"]["2009-10"]["hired_selector_omitted_share"] == pytest.approx(1.0)
        assert sa["per_wave"]["2009-10"]["hired_selector_omitted_hhs"] == 2034
        assert sa["per_wave"]["2013-14"]["family_selector_omitted_days"] == pytest.approx(137086.0)
        assert sa["per_wave"]["2013-14"]["family_selector_omitted_hhs"] == 535
        assert sa["per_wave"]["2017-18"]["family_selector_omitted_days"] == pytest.approx(117204.0)
        assert sa["per_wave"]["2017-18"]["family_selector_omitted_hhs"] == 500

    def test_ghanalss_per_wave_hired_and_exchange_counts(self, held_ghanalss_audit):
        pl, res = held_ghanalss_audit
        assert len(pl) == 6042
        assert list(pl.index.names) == ["i", "t", "v", "plot_id", "stage", "source", "worker"]

        w87 = res["per_wave"]["1987-88"]
        assert w87["total_rows"] == 2997
        assert w87["sources_present"] == ["exchange", "hired"]
        assert w87["has_conflated_exchange_hired_label"] is False
        assert w87["hired_is_cost_only"] is True
        assert w87["exchange_is_days_only"] is True
        assert w87["cross_source_key_collisions"] == 0
        assert w87["by_source"]["hired"]["rows"] == 2241
        assert w87["by_source"]["hired"]["households"] == 1570
        assert w87["by_source"]["hired"]["cost_sum"] == pytest.approx(11131768.0)
        assert w87["by_source"]["exchange"]["rows"] == 756
        assert w87["by_source"]["exchange"]["households"] == 756
        assert w87["by_source"]["exchange"]["person_days_sum"] == pytest.approx(17309.0)
        assert w87["both_hired_and_exchange_households"] == 550
        assert w87["raw_y09d3b"]["n_raw_households"] == 2111
        assert w87["raw_y09d3b"]["CREXLABD_Q46_pos_rows"] == 756

        w88 = res["per_wave"]["1988-89"]
        assert w88["total_rows"] == 3045
        assert w88["sources_present"] == ["exchange", "hired"]
        assert w88["has_conflated_exchange_hired_label"] is False
        assert w88["hired_is_cost_only"] is True
        assert w88["exchange_is_days_only"] is True
        assert w88["cross_source_key_collisions"] == 0
        assert w88["by_source"]["hired"]["rows"] == 2310
        assert w88["by_source"]["hired"]["households"] == 1690
        assert w88["by_source"]["hired"]["cost_sum"] == pytest.approx(16577382.0)
        assert w88["by_source"]["exchange"]["rows"] == 735
        assert w88["by_source"]["exchange"]["households"] == 735
        assert w88["by_source"]["exchange"]["person_days_sum"] == pytest.approx(15952.0)
        assert w88["both_hired_and_exchange_households"] == 475
        assert w88["raw_y09d3b"]["n_raw_households"] == 2306
        assert w88["raw_y09d3b"]["CREXLABD_Q46_pos_rows"] == 735

        sa = res["selector_audit"]
        assert sa["exact_family_error"] is not None and "KeyError" in sa["exact_family_error"]
        assert len(sa["coverage_warnings"]) == 1
        assert sa["coverage_warnings"][0]["rounds"] == {
            ("GhanaLSS", "1987-88"): ("exchange",),
            ("GhanaLSS", "1988-89"): ("exchange",),
        }
        assert sa["per_wave"]["1987-88"]["total_labor_days"] == pytest.approx(17309.0)
        assert sa["per_wave"]["1988-89"]["total_labor_days"] == pytest.approx(15952.0)
        assert np.isnan(sa["per_wave"]["1987-88"]["exact_hired_days"])
        assert np.isnan(sa["per_wave"]["1988-89"]["exact_hired_days"])

    def test_synthetic_ids_are_not_real_sample_ids(self):
        gsps_sample = Country("GhanaSPS", preload_panel_ids=False).sample()
        real_gsps_i = set(gsps_sample.index.get_level_values("i").astype(str))
        real_gsps_v = set(gsps_sample["v"].dropna().astype(str))
        assert real_gsps_i.isdisjoint(SYNTHETIC_HH_IDS)
        assert real_gsps_v.isdisjoint(SYNTHETIC_EA_IDS)

        glss_sample = Country("GhanaLSS", preload_panel_ids=False).sample()
        real_glss_i = set(glss_sample.index.get_level_values("i").astype(str))
        real_glss_v = set(glss_sample["v"].dropna().astype(str))
        assert len(real_glss_i) == 55622
        assert len(real_glss_v) == 3791
        assert real_glss_i.isdisjoint(SYNTHETIC_HH_IDS)
        assert real_glss_v.isdisjoint(SYNTHETIC_EA_IDS)
