"""GH #1134 — Structural sampling design-tag inventory & freeze-rule audit tests.

100% source-free (no microdata reads, no network/DVC/S3 calls, no runtime skips,
no hardcoded 64-char hex cache hashes). Pins:

1. Full registered-corpus (38 countries, 148 waves) ``sampling.yml`` coverage
   breakdown and exact bidirectional ``DESIGN_TAGS`` freeze compliance.
2. Verbatim ``CONTENTS.org`` quote-locator integrity for every ranked Option B
   candidate structural ``design_tag``.
3. Option B admission semantics: refusal under current ``DESIGN_TAGS``,
   acceptance + JSON round-trip + ``documented`` check under simulated widened
   ``DESIGN_TAGS``, bidirectional refusal of unused tags, and ``not-stated``
   source-type restrictions.
4. Negative-evidence pins for ``single-stage-cluster``, unstratified
   ``two-stage-cluster``, and unclustered ``stratified-random`` (including
   Tajikistan 2003's clustered fingerprint).
5. Zero cache-hash coupling: AST non-import check, ``_BUILD_TRANSFORMS``
   closure verification, deterministic 64-char hex hashes, and no in-tree
   parquets under ``countries_root()``.
"""

from __future__ import annotations

import ast
import os
import re
from pathlib import Path

import pytest

import lsms_library as ll
from lsms_library import _build_registry, sampling
from lsms_library import _sampling_structural_tags_audit as audit
from lsms_library.paths import countries_root

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# 1. Corpus coverage matrix & live bidirectional freeze compliance
# ---------------------------------------------------------------------------

class TestCorpusSamplingCoverageAndFreeze:

    def test_package_resolves_from_active_checkout(self):
        repo_root = Path(__file__).resolve().parent.parent
        assert os.path.realpath(ll.__file__).startswith(
            os.path.realpath(repo_root) + os.sep
        )

    def test_live_corpus_coverage_counts_and_unrecorded_breakdown(self):
        report = audit.audit_sampling_coverage()
        assert len(report.countries) == 38
        assert report.total_waves == 148
        assert report.status_counts == {
            audit.STATUS_CURATED_DESIGN: 8,
            audit.STATUS_NOT_STATED: 1,
            audit.STATUS_SELF_VOUCHING_ONLY: 113,
            audit.STATUS_UNRECORDED: 26,
        }
        assert sum(report.status_counts.values()) == report.total_waves
        assert report.unrecorded_by_country == {
            "Armenia": 18,
            "Liberia": 2,
            "Nepal": 3,
            "Peru": 3,
        }
        assert "Afghanistan" in report.non_scheme_with_population

    def test_live_bidirectional_freeze_is_100_percent_compliant(self):
        report = audit.audit_sampling_coverage()
        assert report.freeze.compliant
        assert report.freeze.unused_tags == frozenset()
        assert report.freeze.unknown_tags == frozenset()
        assert report.freeze.used_tags == sampling.DESIGN_TAGS == frozenset({
            "two-stage-stratified-cluster",
            "two-stage-stratified-cluster-rotating-panel",
            "not-stated",
        })

    def test_every_existing_tag_ready_wave_exists_in_registered_corpus(self):
        report = audit.audit_sampling_coverage()
        known_cells = {(r.country, r.wave) for r in report.rows}
        for tag, cells in audit.EXISTING_TAG_READY_WAVES.items():
            assert tag in sampling.DESIGN_TAGS
            assert len(cells) >= 1
            for country, wave in cells:
                assert (country, wave) in known_cells, (tag, country, wave)


# ---------------------------------------------------------------------------
# 2. Verbatim CONTENTS.org evidence & Option B candidate admission
# ---------------------------------------------------------------------------

class TestCandidateStructuralTagEvidenceAndAdmission:

    def test_every_candidate_quote_exists_verbatim_at_cited_contents_lines(self):
        checks = audit.verify_evidence_quotes()
        assert len(checks) == 5
        assert all(checks.values()), checks

    @pytest.mark.parametrize(
        "candidate",
        audit.CANDIDATE_STRUCTURAL_TAGS,
        ids=lambda c: c.design_tag,
    )
    def test_candidate_structural_tag_admission_and_freeze_rules(self, candidate):
        result = audit.validate_candidate_admission(candidate)
        assert result.rejected_under_current_vocab
        assert result.accepted_under_widened_vocab
        assert result.record_documented
        assert result.json_round_trip_equal
        assert result.freeze_with_record.compliant
        assert result.freeze_with_record.unused_tags == frozenset()
        assert not result.freeze_without_record.compliant
        assert result.freeze_without_record.unused_tags == frozenset({
            candidate.design_tag
        })
        assert result.global_vocab_unchanged

    def test_not_stated_source_type_restrictions_and_document_claim_refusal(self):
        for ok_src in sorted(sampling.NOT_STATED_SOURCE_TYPES):
            rec = sampling.SamplingRecord.from_config(
                "Tajikistan",
                "2009",
                {
                    "design_tag": "not-stated",
                    "source_type": ok_src,
                    "confidence": "low",
                    "locator": "Tajikistan/_/CONTENTS.org L356-L374",
                },
            )
            assert rec.design_tag == "not-stated"
            assert not rec.documented

        for bad_src in sorted(sampling.DOCUMENTED_SOURCE_TYPES):
            with pytest.raises(ValueError, match="says nothing states a design"):
                sampling.SamplingRecord.from_config(
                    "Tajikistan",
                    "2009",
                    {
                        "design_tag": "not-stated",
                        "source_type": bad_src,
                        "confidence": "low",
                    },
                )

        with pytest.raises(ValueError, match="never be readable as documentation"):
            sampling.SamplingRecord.from_config(
                "Tajikistan",
                "2009",
                {
                    "design_tag": "not-stated",
                    "source_type": "not-found",
                    "confidence": "low",
                    "design_statement": "Should be refused on non-document source",
                },
            )

    def test_unsupported_mentioned_tags_have_zero_verified_waves_and_tajikistan_2003_is_clustered(self):
        by_tag = {f.design_tag: f for f in audit.UNSUPPORTED_MENTIONED_TAGS}
        assert set(by_tag) == {
            "single-stage-cluster",
            "two-stage-cluster",
            "stratified-random",
        }
        assert all(f.verified_wave_count == 0 for f in by_tag.values())

        report = audit.audit_sampling_coverage()
        tjk_2003 = next(
            r for r in report.rows if r.country == "Tajikistan" and r.wave == "2003"
        )
        assert tjk_2003.fingerprint_n_hh == 4160.0
        assert tjk_2003.fingerprint_n_psu == 208.0


# ---------------------------------------------------------------------------
# 3. Zero cache-hash coupling & _BUILD_TRANSFORMS closure isolation
# ---------------------------------------------------------------------------

class TestZeroCacheHashCoupling:

    def test_no_framework_module_imports_the_audit_module(self):
        pkg_dir = Path(ll.__file__).resolve().parent
        importers: list[str] = []
        for py in sorted(pkg_dir.glob("*.py")):
            if py.name == "_sampling_structural_tags_audit.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any("_sampling_structural_tags_audit" in a.name for a in node.names):
                        importers.append(py.name)
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_sampling_structural_tags_audit" in mod or any(
                        a.name == "_sampling_structural_tags_audit" for a in node.names
                    ):
                        importers.append(py.name)
        assert importers == []

    def test_build_transforms_closures_have_zero_audit_coupling(self):
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            joined = "\n".join(str(p) for p in parts)
            assert "_sampling_structural_tags_audit" not in joined, name

    def test_cache_hashes_are_deterministic_64_hex_and_no_intree_parquets(self):
        from lsms_library.country import Wave

        for country_name in ("Uganda", "Albania", "China", "EthiopiaRHS"):
            country = ll.Country(country_name)
            table = "sample" if "sample" in country.data_scheme else sorted(country.data_scheme)[0]
            h1 = country._table_cache_hash(table, country.waves)
            h2 = country._table_cache_hash(table, country.waves)
            assert h1 == h2
            assert _HEX64.fullmatch(h1), (country_name, table, h1)

            w_label = country.waves[0]
            w_folder = country.wave_folder_map.get(w_label, w_label)
            wave_obj = Wave(w_label, w_folder, country)
            wh1 = wave_obj._input_hash(table)
            wh2 = wave_obj._input_hash(table)
            assert wh1 == wh2
            assert _HEX64.fullmatch(wh1), (country_name, w_label, table, wh1)

        intree_parquets = list(Path(countries_root()).rglob("*.parquet"))
        assert intree_parquets == []
