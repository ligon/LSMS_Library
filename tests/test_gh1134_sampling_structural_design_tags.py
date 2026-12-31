"""Source-free controls for the GH #1134 inventory and proposal simulation.

Production metadata can establish registry membership and the vocabulary in
use. The design blocks supplied to the simulator here are invented.
"""

from __future__ import annotations

import ast
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

import lsms_library as ll
from lsms_library import _build_registry, sampling
from lsms_library import _sampling_structural_tags_audit as audit
from lsms_library.paths import countries_root

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


class TestCorpusSamplingCoverageAndFreeze:

    def test_package_resolves_from_active_checkout(self):
        repo_root = Path(__file__).resolve().parent.parent
        assert os.path.realpath(ll.__file__).startswith(
            os.path.realpath(repo_root) + os.sep
        )

    def test_live_corpus_coverage_counts_and_unrecorded_breakdown(self):
        report = audit.audit_sampling_coverage()
        assert report.countries == tuple(ll.countries())
        assert len(report.countries) == 38
        assert {(r.country, r.wave) for r in report.rows} == {
            (country, wave) for country in ll.countries() for wave in ll.Country(country).waves
        }
        assert report.total_waves == len(report.rows) == 148
        assert all(
            row.documented == (row.source_type in sampling.DOCUMENTED_SOURCE_TYPES)
            for row in report.rows
        )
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
        assert not set(report.countries).intersection(report.non_scheme_directories)

    def test_design_status_is_independent_of_documentation(self, monkeypatch):
        sources = ("derived-from-data", "not-found", "local-documentation", "wb-catalog")
        records = {
            source: sampling.SamplingRecord.from_config(
                "Example", source,
                dict(design_tag="two-stage-stratified-cluster",
                     source_type=source, confidence="low"),
            )
            for source in sources
        }
        monkeypatch.setattr(audit, "_registered_records", lambda: {"Example": records})
        monkeypatch.setattr(audit.population, "population_records", lambda country: {})
        result = audit.audit_sampling_coverage()
        assert result.status_counts["curated_design"] == len(sources)
        assert {row.status for row in result.rows} == {"curated_design"}
        assert {row.source_type for row in result.rows if row.documented} == {
            "local-documentation", "wb-catalog",
        }

    def test_live_bidirectional_freeze(self):
        report = audit.audit_sampling_coverage()
        assert report.freeze.compliant
        assert report.freeze.unused_tags == frozenset()
        assert report.freeze.unknown_tags == frozenset()
        assert report.freeze.used_tags == sampling.DESIGN_TAGS == frozenset({
            "two-stage-stratified-cluster",
            "two-stage-stratified-cluster-rotating-panel",
            "not-stated",
        })

    def test_manual_leads_are_distinct_registered_cells_without_design_tags(self):
        rows = {(r.country, r.wave): r for r in audit.audit_sampling_coverage().rows}
        groups = audit.EXISTING_TAG_REVIEW_LEADS
        assert groups.keys() == sampling.DESIGN_TAGS
        assert {tag: len(group) for tag, group in groups.items()} == {
            "two-stage-stratified-cluster": 56,
            "two-stage-stratified-cluster-rotating-panel": 11,
            "not-stated": 1,
        }
        cells = [key for group in groups.values() for key in group]
        assert len(cells) == len(set(cells)) == 68
        assert all(rows[key].design_tag is None for key in cells)

        for candidate in audit.CANDIDATE_STRUCTURAL_TAGS:
            assert candidate.design_tag not in sampling.DESIGN_TAGS
            assert rows[candidate.first_country, candidate.first_wave].design_tag is None
            assert all(rows[key].design_tag is None for key in candidate.comparison_waves)
        for question in audit.OPEN_TAG_QUESTIONS + audit.EDITORIAL_BOUNDARY_CANDIDATES:
            assert all(key in rows for key in question.example_waves)

    def test_freeze_compares_actual_values_in_both_directions(self):
        record = sampling.SamplingRecord.from_config(
            "Example", "one", dict(design_tag="not-stated", source_type="not-found",
                                   confidence="low")
        )
        check = audit.verify_bidirectional_freeze
        assert check([record]).allowed_tags == sampling.DESIGN_TAGS
        assert check([record], frozenset({"not-stated"})).compliant
        assert check([record], frozenset()).unknown_tags == {"not-stated"}
        result = check([record], frozenset({"unused"}))
        assert not result.compliant
        assert result.unused_tags == {"unused"}
        assert result.unknown_tags == {"not-stated"}
        with pytest.raises(ValueError, match="Duplicate sampling record"):
            check([record, record])

    @pytest.mark.parametrize("waves,key,error", [
        (["one"], "stray", "unregistered sampling waves"),
        (["one"], "one", "key mismatch"),
        (["stray", "stray"], "stray", "Duplicate registry"),
    ])
    def test_invalid_registry_cannot_supply_a_missing_tag(self, monkeypatch, waves, key, error):
        record = sampling.SamplingRecord.from_config(
            "Example", "stray", dict(design_tag="not-stated", source_type="not-found",
                                     confidence="low")
        )
        monkeypatch.setattr(audit, "ll", SimpleNamespace(
            countries=lambda: ["Example"], Country=lambda _: SimpleNamespace(waves=waves),
        ))
        monkeypatch.setattr(audit, "sampling", SimpleNamespace(
            sampling_records=lambda _: {key: record},
        ))
        with pytest.raises(ValueError, match=error):
            audit.audit_sampling_coverage()


def _proposal(candidate, **changes):
    return {
        "design_tag": candidate.design_tag,
        "source_type": "local-documentation",
        "confidence": "medium",
        "locator": "Invented example for checking schema only",
        **changes,
    }


@pytest.fixture
def synthetic_candidate(monkeypatch):
    """Provide a small registry for overlap and refusal controls."""
    candidate = audit.CandidateTagEvidence("proposed", "Example", "new", (), "Synthetic")
    records = {"new": None}
    for tag in sampling.DESIGN_TAGS:
        source = "not-found" if tag == "not-stated" else "local-documentation"
        records[tag] = sampling.SamplingRecord.from_config(
            "Example", tag, _proposal(candidate, design_tag=tag, source_type=source)
        )
    monkeypatch.setattr(audit, "_registered_records", lambda: {"Example": records})
    return candidate


class TestCandidateStructuralTagEvidenceAndAdmission:

    def test_all_five_leads_have_matching_passages_in_the_named_sections(self):
        checks = audit.verify_evidence_quotes()
        assert len(checks) == 5
        assert all(checks.values()), checks
        assert audit.verify_evidence_quotes(()) == {}

    def test_anchor_check_requires_contiguous_text_in_the_right_section(self):
        notes = "* First\nWords    spread\nover lines.\n** Second\nAnother passage."
        anchor = (("First", "Words spread over lines."),)
        assert audit._anchors_match(notes, anchor)
        assert not audit._anchors_match(notes + "\n* First\nRepeated heading.", anchor)
        for anchors in ((), (("First", "  "),), (("Second", "Words spread"),),
                        (("First", "Words lines."),), (("First", "lines. Another"),)):
            assert not audit._anchors_match(notes, anchors)

    def test_quote_results_cannot_hide_a_bad_wave_or_overwrite_another_lead(self):
        china, other = audit.CANDIDATE_STRUCTURAL_TAGS[:2]
        wrong = replace(china, anchors=(("PSU identification", china.anchors[0][1]),))
        assert audit.verify_evidence_quotes([wrong]) == {china.design_tag: False}
        with pytest.raises(ValueError, match="Unregistered"):
            audit.verify_evidence_quotes([replace(china, first_wave="missing")])
        for duplicate in (replace(other, design_tag=china.design_tag),
                          replace(china, design_tag=other.design_tag)):
            with pytest.raises(ValueError, match="Duplicate candidate"):
                audit.verify_evidence_quotes([china, duplicate])

    @pytest.mark.parametrize(
        "candidate", audit.CANDIDATE_STRUCTURAL_TAGS, ids=lambda c: c.design_tag,
    )
    def test_one_merged_record_keeps_all_independent_blocks(self, candidate):
        country, wave = candidate.first_country, candidate.first_wave
        shipped = sampling.sampling_records(country)[wave]
        before = json.loads(json.dumps(shipped))
        fields = {"geography", "served_strata"}
        if country == "GhanaLSS":
            fields.add("panel")
        assert before.keys() == fields | {"country", "wave"}
        original = sampling.DESIGN_TAGS
        proposed = _proposal(candidate)
        result = audit.validate_candidate_admission(candidate, proposed)
        assert result.record == {**before, **proposed}
        assert result.record.documented  # reflects our invented source_type only
        assert json.loads(json.dumps(result.record)) == result.record
        assert result.current_with_record.unknown_tags == {candidate.design_tag}
        assert result.current_with_record.unused_tags == set()
        assert not result.current_with_record.compliant
        assert result.freeze_with_record.compliant
        assert result.freeze_with_record.allowed_tags == original | {candidate.design_tag}
        assert not result.freeze_without_record.compliant
        assert result.freeze_without_record.unused_tags == {candidate.design_tag}
        assert not result.freeze_without_record.unknown_tags
        assert sampling.DESIGN_TAGS is original
        assert sampling.sampling_records(country)[wave] == before
        block = {**{name: before[name] for name in fields}, **proposed}
        with pytest.raises(ValueError, match=f"design_tag='{candidate.design_tag}'"):
            sampling.SamplingRecord.from_config(country, wave, block)

    def test_cannot_overwrite_even_an_identical_or_null_independent_block(self):
        candidate = next(
            c for c in audit.CANDIDATE_STRUCTURAL_TAGS if c.first_country == "GhanaLSS"
        )
        record = sampling.sampling_records(candidate.first_country)[candidate.first_wave]
        for field, value in (("geography", record.geography), ("panel", None),
                             ("served_strata", {"holds": "absent"})):
            with pytest.raises(ValueError, match=f"duplicate sampling fields.*{field}"):
                proposal = _proposal(candidate, **{field: value})
                audit.validate_candidate_admission(candidate, proposal)

    def test_mixed_wave_preserves_metadata_and_exposes_existing_freeze_gaps(self, monkeypatch):
        evidence = dict(source_type="derived-from-data", confidence="high", locator="Synthetic")
        existing = sampling.SamplingRecord.from_config("Example", "mixed", {
            "location": dict(evidence, linkage="absent"),
            "served_strata_by_component": {
                "IHS": dict(evidence, holds="absent"),
                "IHPS": dict(evidence, holds="native-code", variable="invented"),
            },
        })
        registry = {"Example": {"mixed": existing}}
        monkeypatch.setattr(audit, "_registered_records", lambda: registry)
        lead = audit.CandidateTagEvidence("proposed", "Example", "mixed", (), "Synthetic")
        result = audit.validate_candidate_admission(lead, _proposal(lead))
        assert result.record == {**existing, **_proposal(lead)}
        assert registry["Example"]["mixed"] is existing
        # This registry has no users of the original vocabulary.
        assert result.freeze_with_record.unused_tags == sampling.DESIGN_TAGS
        assert not result.freeze_with_record.compliant

    @pytest.mark.parametrize("change,error", [
        ({"first_country": "Elsewhere"}, "Unregistered"),
        ({"first_wave": "missing"}, "Unregistered"),
        ({"first_wave": "two-stage-stratified-cluster"}, "already has"),
        ({"first_wave": "not-stated"}, "already has"),
        ({"design_tag": "two-stage-stratified-cluster"}, "new structural"),
        ({"design_tag": sampling.UNRECORDED_TAG}, "new structural"),
        ({"design_tag": ""}, "new structural"),
        ({"design_tag": " not-stated "}, "new structural"),
    ])
    def test_first_use_requires_a_new_tag_and_an_eligible_wave(
        self, synthetic_candidate, change, error,
    ):
        lead = replace(synthetic_candidate, **change)
        with pytest.raises(ValueError, match=error):
            audit.validate_candidate_admission(lead, _proposal(lead))

    @pytest.mark.parametrize("changes,error", [
        ({"design_tag": "another"}, "must match"),
        ({"confidence": None}, "must travel together"),
        ({"source_type": "high"}, "source_type='high'"),
        ({"confidence": "wb-catalog"}, "confidence='wb-catalog'"),
        ({"country": "Elsewhere"}, "unknown sampling field"),
        ({"wave": "another"}, "unknown sampling field"),
        ({"selection": {"confidence": "high"}}, "unknown field"),
        ({"design_statement": "Synthetic", "source_type": "not-found"}, "not documentation"),
    ])
    def test_widening_only_changes_the_tag_check(self, synthetic_candidate, changes, error):
        original = sampling.DESIGN_TAGS
        with pytest.raises(ValueError, match=error):
            audit.validate_candidate_admission(
                synthetic_candidate, _proposal(synthetic_candidate, **changes)
            )
        assert sampling.DESIGN_TAGS is original

    def test_proposal_needs_its_own_provenance(self, synthetic_candidate):
        with pytest.raises(ValueError, match="must be a mapping"):
            audit.validate_candidate_admission(synthetic_candidate, None)
        with pytest.raises(ValueError, match="must travel together"):
            audit.validate_candidate_admission(
                synthetic_candidate, {"design_tag": synthetic_candidate.design_tag}
            )

    @pytest.mark.parametrize("fail_second", [False, True])
    def test_overlapping_checks_keep_tags_private(self, synthetic_candidate, fail_second):
        original = sampling.DESIGN_TAGS
        candidates = [synthetic_candidate, replace(synthetic_candidate, design_tag="another")]
        entered, resume = [Event(), Event()], [Event(), Event()]

        class PauseAfterVocabularyCheck(list):
            # from_config iterates oversamples only after it has checked the triple.
            def __init__(self, index):
                self.index = index
                super().__init__([{"status": "invalid"}] if index and fail_second else [])

            def __iter__(self):
                entered[self.index].set()
                assert resume[self.index].wait(10)
                return super().__iter__()

        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = []
            try:
                for index, lead in enumerate(candidates):
                    block = _proposal(lead, oversamples=PauseAfterVocabularyCheck(index))
                    calls.append(pool.submit(audit.validate_candidate_admission, lead, block))
                    assert entered[index].wait(10)
                    assert sampling.DESIGN_TAGS is original
                    with pytest.raises(ValueError, match=f"design_tag='{lead.design_tag}'"):
                        sampling.SamplingRecord.from_config("Example", "new", _proposal(lead))
                # The first call returns while the second is still validating.
                resume[0].set()
                assert calls[0].result(timeout=10).freeze_with_record.compliant
                assert sampling.DESIGN_TAGS is original
            finally:
                for gate in resume:
                    gate.set()
            if fail_second:
                with pytest.raises(ValueError, match=r"oversamples\[0\]\.status"):
                    calls[1].result(timeout=10)
            else:
                assert calls[1].result(timeout=10).freeze_with_record.compliant
        assert sampling.DESIGN_TAGS is original

    def test_not_stated_source_type_restrictions_and_document_claim_refusal(self):
        for ok_src in sorted(sampling.NOT_STATED_SOURCE_TYPES):
            rec = sampling.SamplingRecord.from_config(
                "Example",
                "one",
                {
                    "design_tag": "not-stated",
                    "source_type": ok_src,
                    "confidence": "low",
                    "locator": "Synthetic locator",
                },
            )
            assert rec.design_tag == "not-stated"
            assert not rec.documented

        for bad_src in sorted(sampling.DOCUMENTED_SOURCE_TYPES):
            with pytest.raises(ValueError, match="says nothing states a design"):
                sampling.SamplingRecord.from_config(
                    "Example",
                    "one",
                    {
                        "design_tag": "not-stated",
                        "source_type": bad_src,
                        "confidence": "low",
                    },
                )

        with pytest.raises(ValueError, match="never be readable as documentation"):
            sampling.SamplingRecord.from_config(
                "Example",
                "one",
                {
                    "design_tag": "not-stated",
                    "source_type": "not-found",
                    "confidence": "low",
                    "design_statement": "Should be refused on non-document source",
                },
            )

    def test_review_examples_include_an_undeclared_panel_boundary(self):
        assert {q.label for q in audit.OPEN_TAG_QUESTIONS} == {
            "single-stage-cluster", "two-stage-cluster", "stratified-random",
        }
        assert any(("Senegal", "2021-22") in q.example_waves
                   for q in audit.EDITORIAL_BOUNDARY_CANDIDATES)
        assert "panel" not in sampling.sampling_records("Senegal")["2021-22"]

    def test_tajikistan_screen_reports_aggregate_counts_and_no_design_tag(self):
        row = next(r for r in audit.audit_sampling_coverage().rows
                   if (r.country, r.wave) == ("Tajikistan", "2003"))
        assert (row.fingerprint_n_hh, row.fingerprint_n_psu) == (4160, 208)
        assert row.fingerprint_n_hh / row.fingerprint_n_psu == 20
        assert row.design_tag is None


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
        for country_name in ("Uganda", "Albania", "China", "EthiopiaRHS"):
            country = ll.Country(country_name)
            table = "sample"
            assert table in country.data_scheme
            h1 = country._table_cache_hash(table, country.waves)
            h2 = country._table_cache_hash(table, country.waves)
            assert h1 == h2
            assert _HEX64.fullmatch(h1), (country_name, table, h1)

            w_label = country.waves[0]
            wave_obj = country[w_label]
            wh1 = wave_obj._input_hash(table)
            wh2 = wave_obj._input_hash(table)
            assert wh1 == wh2
            assert _HEX64.fullmatch(wh1), (country_name, w_label, table, wh1)

        intree_parquets = list(Path(countries_root()).rglob("*.parquet"))
        assert intree_parquets == []
