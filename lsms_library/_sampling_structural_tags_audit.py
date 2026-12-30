"""Read-only diagnostic & Option B admission validator for GH #1134.

Unimported helper module (never imported by ``lsms_library/__init__.py``,
``country.py``, ``sampling.py``, ``feature.py``, ``local_tools.py`` or
``transformations.py``), guaranteeing zero ``_BUILD_TRANSFORMS`` closure
coupling and zero cache-hash movement.

Purpose
-------
Under the 2026-10-19 maintainer ruling on GH #1134 (``#793`` residual):

* **Option A** (``not-stated`` sentinel, valid only with ``source_type`` in
  ``{"not-found", "derived-from-data"}``) landed in PR #1541 (``Albania 2008``).
* **Option B** (remaining): widen ``sampling.DESIGN_TAGS`` one structural tag
  at a time, *only together with the first evidenced record that uses it*, with
  its reason recorded in ``lsms_library/sampling.py``. The bidirectional freeze
  invariant stays: every allowed tag is used by at least one shipped record,
  and every shipped record uses an allowed tag.

This module provides:

1. :func:`audit_sampling_coverage` -- deterministic read-only inventory of
   every ``(country, wave)`` across all registered countries
   (``lsms_library.countries()``) plus non-``data_scheme.yml`` directories
   under ``countries_root()``, classifying each wave's ``sampling.yml`` state
   and verifying bidirectional ``DESIGN_TAGS`` freeze compliance.
2. :data:`CANDIDATE_STRUCTURAL_TAGS` -- ranked catalogue of ready-to-land
   Option B structural ``design_tag`` candidates paired with their first
   evidenced ``(country, wave)`` records and verbatim ``CONTENTS.org`` quote
   locators.
3. :data:`UNSUPPORTED_MENTIONED_TAGS` -- negative-evidence catalogue for
   structural tags discussed in #1134 (``single-stage-cluster``, unstratified
   ``two-stage-cluster``, unclustered ``stratified-random``) that currently
   have zero verified qualifying records across the corpus.
4. :data:`EDITORIAL_BOUNDARY_CANDIDATES` & :data:`EXISTING_TAG_READY_WAVES` --
   borderline design questions for maintainer review, plus waves already ready
   to curate under existing ``DESIGN_TAGS`` without widening the vocabulary.
5. :func:`verify_evidence_quotes` and :func:`validate_candidate_admission` --
   automated verification that every cited ``CONTENTS.org`` quote exists
   verbatim at its declared file/line range and that every candidate record is
   refused under current ``DESIGN_TAGS`` yet validates cleanly (and satisfies
   both-directions freeze compliance) under a simulated widened ``DESIGN_TAGS``
   without mutating global state.
"""

from __future__ import annotations

import csv
import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

import lsms_library as ll
from lsms_library import population, sampling
from lsms_library.paths import countries_root

STATUS_CURATED_DESIGN = "curated_documented_design"
STATUS_NOT_STATED = "not_stated"
STATUS_SELF_VOUCHING_ONLY = "self_vouching_only"
STATUS_UNRECORDED = "unrecorded"

ALL_WAVE_STATUSES: frozenset[str] = frozenset({
    STATUS_CURATED_DESIGN,
    STATUS_NOT_STATED,
    STATUS_SELF_VOUCHING_ONLY,
    STATUS_UNRECORDED,
})


@dataclass(frozen=True)
class WaveSamplingAuditRow:
    """Current ``sampling.yml`` state of one ``(country, wave)`` cell."""

    country: str
    wave: str
    status: str
    design_tag: str | None
    source_type: str | None
    confidence: str | None
    documented: bool
    has_sampling_yml: bool
    self_vouching_blocks: tuple[str, ...]
    has_population_record: bool
    population_source_type: str | None
    fingerprint_n_hh: float | None
    fingerprint_n_psu: float | None
    fingerprint_wt_distinct: float | None


@dataclass(frozen=True)
class FreezeAuditResult:
    """Bidirectional freeze check between ``allowed_tags`` and used tags."""

    allowed_tags: frozenset[str]
    used_tags: frozenset[str]
    unused_tags: frozenset[str]
    unknown_tags: frozenset[str]
    compliant: bool


@dataclass(frozen=True)
class SamplingCoverageAudit:
    """Complete corpus ``sampling.yml`` coverage and freeze-rule audit."""

    countries: tuple[str, ...]
    non_scheme_directories: tuple[str, ...]
    non_scheme_with_population: tuple[str, ...]
    total_waves: int
    status_counts: Mapping[str, int]
    unrecorded_by_country: Mapping[str, int]
    freeze: FreezeAuditResult
    rows: tuple[WaveSamplingAuditRow, ...]


@dataclass(frozen=True)
class CandidateTagEvidence:
    """One Option B candidate structural ``design_tag`` paired with evidence."""

    rank: int
    design_tag: str
    first_country: str
    first_wave: str
    companion_waves: tuple[tuple[str, str], ...]
    source_type: str
    confidence: str
    contents_relpath: str
    contents_line_start: int
    contents_line_end: int
    verbatim_quote_anchor: str
    reason_for_sampling_py: str
    proposed_record: Mapping[str, Any]


@dataclass(frozen=True)
class UnsupportedTagFinding:
    """A structural tag discussed in #1134 with zero verified records today."""

    design_tag: str
    verified_wave_count: int
    near_miss_waves: tuple[str, ...]
    why_not_admitted: str


@dataclass(frozen=True)
class EditorialBoundaryCandidate:
    """A structural pattern requiring a maintainer granularity decision."""

    label: str
    example_waves: tuple[tuple[str, str], ...]
    option_reuse_existing: str
    option_new_tag: str
    recommendation: str


@dataclass(frozen=True)
class AdmissionValidationResult:
    """Result of simulating Option B admission of one candidate structural tag."""

    design_tag: str
    country: str
    wave: str
    rejected_under_current_vocab: bool
    accepted_under_widened_vocab: bool
    record_documented: bool
    json_round_trip_equal: bool
    freeze_with_record: FreezeAuditResult
    freeze_without_record: FreezeAuditResult
    global_vocab_unchanged: bool


def _repo_root() -> Path:
    return Path(countries_root()).parent.parent


def _load_fingerprint_index() -> dict[tuple[str, str], dict[str, float | None]]:
    """Read ``.coder/sampling/fingerprint.csv`` if present (screen only)."""
    fp_path = _repo_root() / ".coder" / "sampling" / "fingerprint.csv"
    if not fp_path.exists():
        return {}
    out: dict[tuple[str, str], dict[str, float | None]] = {}
    with fp_path.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            country = (row.get("country") or "").strip()
            wave = (row.get("wave") or "").strip()
            if not country or not wave:
                continue

            def _opt_float(key: str) -> float | None:
                raw = (row.get(key) or "").strip()
                if not raw:
                    return None
                try:
                    return float(raw)
                except ValueError:
                    return None

            out[(country, wave)] = {
                "n_hh": _opt_float("n_hh"),
                "n_psu": _opt_float("n_psu"),
                "wt_distinct": _opt_float("wt_distinct"),
            }
    return out


def verify_bidirectional_freeze(
    records: Sequence[sampling.SamplingRecord],
    allowed_tags: frozenset[str] | None = None,
) -> FreezeAuditResult:
    """Check the GH #1134 bidirectional freeze invariant over *records*."""
    allowed = sampling.DESIGN_TAGS if allowed_tags is None else frozenset(allowed_tags)
    used = frozenset(
        rec.design_tag
        for rec in records
        if rec.design_tag is not None and rec.design_tag != sampling.UNRECORDED_TAG
    )
    unused = allowed - used
    unknown = used - allowed
    return FreezeAuditResult(
        allowed_tags=allowed,
        used_tags=used,
        unused_tags=unused,
        unknown_tags=unknown,
        compliant=(not unused and not unknown),
    )


def audit_sampling_coverage() -> SamplingCoverageAudit:
    """Scan all registered countries' waves and verify ``DESIGN_TAGS`` freeze."""
    cr = Path(countries_root())
    registered = tuple(ll.countries())
    registered_set = set(registered)

    non_scheme = tuple(
        sorted(
            p.name
            for p in cr.iterdir()
            if p.is_dir() and not p.name.startswith(".") and p.name not in registered_set
        )
    )
    non_scheme_pop = tuple(
        name for name in non_scheme if (cr / name / "_" / "population.yml").exists()
    )

    fp_index = _load_fingerprint_index()
    rows: list[WaveSamplingAuditRow] = []
    shipped_records: list[sampling.SamplingRecord] = []
    status_counts: Counter[str] = Counter()
    unrecorded_by_country: Counter[str] = Counter()

    for country in registered:
        has_yml = (cr / country / "_" / "sampling.yml").exists()
        recs = sampling.sampling_records(country)
        shipped_records.extend(recs.values())
        pop_recs = population.population_records(country)
        waves = list(ll.Country(country).waves)

        for wave in waves:
            rec = recs.get(wave)
            if rec is None:
                status = STATUS_UNRECORDED
                design_tag = None
                source_type = None
                confidence = None
                documented = False
                sv_blocks: tuple[str, ...] = ()
                unrecorded_by_country[country] += 1
            else:
                sv_blocks = tuple(
                    sorted(k for k in sampling.SamplingRecord._SELF_VOUCHING if k in rec)
                )
                design_tag = rec.design_tag
                source_type = rec.source_type
                confidence = rec.confidence
                documented = rec.documented
                if design_tag is None:
                    status = STATUS_SELF_VOUCHING_ONLY
                elif design_tag == "not-stated":
                    status = STATUS_NOT_STATED
                else:
                    status = STATUS_CURATED_DESIGN

            status_counts[status] += 1
            pop_rec = pop_recs.get(wave)
            fp = fp_index.get((country, wave), {})
            rows.append(
                WaveSamplingAuditRow(
                    country=country,
                    wave=wave,
                    status=status,
                    design_tag=design_tag,
                    source_type=source_type,
                    confidence=confidence,
                    documented=documented,
                    has_sampling_yml=has_yml,
                    self_vouching_blocks=sv_blocks,
                    has_population_record=(pop_rec is not None),
                    population_source_type=(pop_rec.source_type if pop_rec else None),
                    fingerprint_n_hh=fp.get("n_hh"),
                    fingerprint_n_psu=fp.get("n_psu"),
                    fingerprint_wt_distinct=fp.get("wt_distinct"),
                )
            )

    freeze = verify_bidirectional_freeze(shipped_records)
    return SamplingCoverageAudit(
        countries=registered,
        non_scheme_directories=non_scheme,
        non_scheme_with_population=non_scheme_pop,
        total_waves=len(rows),
        status_counts={s: status_counts.get(s, 0) for s in sorted(ALL_WAVE_STATUSES)},
        unrecorded_by_country=dict(sorted(unrecorded_by_country.items())),
        freeze=freeze,
        rows=tuple(rows),
    )


#: Ranked ready-to-land Option B structural ``design_tag`` additions.
#: Every entry is paired with its first evidenced ``(country, wave)`` record,
#: verbatim ``CONTENTS.org`` quote locator, and a complete schema-valid
#: ``SamplingRecord`` block ready for review.
CANDIDATE_STRUCTURAL_TAGS: tuple[CandidateTagEvidence, ...] = (
    CandidateTagEvidence(
        rank=1,
        design_tag="purposive-cluster-random-household",
        first_country="China",
        first_wave="1995-97",
        companion_waves=(
            ("EthiopiaRHS", "1989"),
            ("EthiopiaRHS", "1994a"),
            ("EthiopiaRHS", "1994b"),
            ("EthiopiaRHS", "1995"),
            ("EthiopiaRHS", "1997"),
            ("EthiopiaRHS", "1999"),
            ("EthiopiaRHS", "2004"),
            ("EthiopiaRHS", "2009"),
        ),
        source_type="local-documentation",
        confidence="high",
        contents_relpath="lsms_library/countries/China/_/CONTENTS.org",
        contents_line_start=74,
        contents_line_end=240,
        verbatim_quote_anchor=(
            "The CLSS sample is not a rigorous random sample drawn from a "
            "well-defined population."
        ),
        reason_for_sampling_py=(
            "First-stage clusters (counties/villages or Peasant Associations) "
            "are purposively chosen rather than probability-drawn; only "
            "within-cluster household selection is random, and no design "
            "probability weights exist. First record: China 1995-97 "
            "(chnbinfo.pdf sec. 3, pp. 10-11); companion: EthiopiaRHS 1989+."
        ),
        proposed_record={
            "design_tag": "purposive-cluster-random-household",
            "source_type": "local-documentation",
            "confidence": "high",
            "survey": "China Living Standards Survey (CLSS) 1995-1997",
            "stages": 3,
            "stages_note": (
                "Counties (6) and villages (31) were selected purposively; "
                "only within-village household selection was systematic random."
            ),
            "stage_units": ["county", "village", "household"],
            "psu": "county (purposive; village serves as library cluster v)",
            "frame": "Six counties surveyed in the 1930s plus village-leader household lists",
            "stratification": {
                "variable": None,
                "basis": "none (purposive site selection across Hebei and Liaoning)",
                "explicit_labels": None,
                "implicit": None,
                "n_stated_in_document": None,
                "_status": "BID sec. 3 states non-random county and village selection; no design strata.",
            },
            "selection": {
                "psu": "purposive",
                "ssu": "systematic-random-within-village",
                "pps": False,
                "_status": "County and village stages purposive; households drawn systematically with random start from village-leader lists.",
            },
            "take_per_psu": None,
            "allocation": "50 HH in each of 6 main 1930s villages; 20 HH in each of 24-25 other villages; intended 780 HH (130 per county).",
            "oversamples": [
                {
                    "what": "Six main 1930s-survey villages sampled at 50 HH vs 20 HH in other villages (unweighted)",
                    "status": "attested",
                    "treatment": "none (no sampling weights exist in distributed data)",
                    "_status": "BID sec. 3, p. 10.",
                }
            ],
            "source_file": "lsms_library/countries/China/1995-97/Documentation/chnbinfo.pdf",
            "locator": "Section 3 'Sample', pp. 10-11 (quoted in China/_/CONTENTS.org L74-L240)",
            "design_statement": (
                "The CLSS sample is not a rigorous random sample drawn from a "
                "well-defined population. Unlike county and village selection, "
                "the selection of households within each village was done "
                "according to standard sample selection procedures."
            ),
            "documentation_status": "wave-specific",
            "notes": "No sampling weights exist; village-level v is served for clustering only.",
            "record_source": "China/_/CONTENTS.org 'Sampling Design' and 'Sampling universe, exclusions and sub-samples'",
        },
    ),
    CandidateTagEvidence(
        rank=2,
        design_tag="two-stage-stratified-cluster-self-weighting",
        first_country="GhanaLSS",
        first_wave="1991-92",
        companion_waves=(
            ("South Africa", "1993"),
            ("Armenia", "1996"),
            ("Tajikistan", "1999"),
        ),
        source_type="local-documentation",
        confidence="high",
        contents_relpath="lsms_library/countries/GhanaLSS/_/CONTENTS.org",
        contents_line_start=365,
        contents_line_end=440,
        verbatim_quote_anchor=(
            "Because of the sample design used, and the very high response rate "
            "achieved, the sample can be considered as being self-weighting"
        ),
        reason_for_sampling_py=(
            "Two-stage stratified cluster design constructed to yield equal "
            "overall household selection probabilities (self-weighting by "
            "design, explicitly named in the #1134 ruling). First record: "
            "GhanaLSS 1991-92 (GLSS3, G3report.pdf p. 1 & App. 1 pp. 109-113; "
            "PovProf.pdf App. 4 p. 57). Companions: South Africa 1993 "
            "(designed self-weighting, post-hoc weighted), Armenia 1996, "
            "Tajikistan 1999."
        ),
        proposed_record={
            "design_tag": "two-stage-stratified-cluster-self-weighting",
            "source_type": "local-documentation",
            "confidence": "high",
            "survey": "Ghana Living Standards Survey Round 3 (GLSS3, 1991-92)",
            "stages": 2,
            "stages_note": (
                "Workloads allocated among selected EAs via Scott & Amenuvegbe "
                "(1991) procedure to restore a self-weighting sample; take is "
                "fixed per workload (15 urban / 10 rural), not per EA."
            ),
            "stage_units": ["enumeration-area", "household"],
            "psu": "enumeration-area",
            "frame": "1984 Population Census Enumeration Areas (407 workloads across 366 EAs)",
            "stratification": {
                "variable": "region (geographic proxy in sample.strata)",
                "basis": "ecological-zone-and-urban-rural / administrative-region",
                "explicit_labels": None,
                "implicit": None,
                "n_stated_in_document": None,
                "_status": "G3report.pdf App. 1 pp. 109-113; sample.strata serves 10 regions (geographic-proxy).",
            },
            "selection": {
                "psu": "pps-to-census-households",
                "ssu": "fixed-workload-take",
                "pps": True,
                "_status": "Self-weighting restored via Scott and Amenuvegbe (1991) procedure (PovProf.pdf App. 4 p. 57).",
            },
            "take_per_psu": None,
            "allocation": "407 workloads (15 HH urban, 10 HH rural); 4,565 selected, 4,552 achieved (99.72% response).",
            "oversamples": [],
            "source_file": "lsms_library/countries/GhanaLSS/1991-92/Documentation/pdf/G3report.pdf",
            "locator": "Main report printed p. 1 / PDF p. 19; Appendix 1 printed pp. 109-113 (quoted in GhanaLSS/_/CONTENTS.org L368-L440)",
            "design_statement": (
                "Because of the sample design used, and the very high response "
                "rate achieved, the sample can be considered as being "
                "self-weighting, though in the case of expenditure data (as "
                "discussed below) weighting of the expenditure values is required."
            ),
            "documentation_status": "wave-specific",
            "notes": "Expenditure-weighting caveat is a monthly CPI deflator to March 1992 prices, not a sampling weight. POV_GH.DTA ships constant weight 1.0.",
            "record_source": "GhanaLSS/_/CONTENTS.org 'GLSS3 self-weighting -- the citations'",
        },
    ),
    CandidateTagEvidence(
        rank=3,
        design_tag="three-stage-stratified-cluster",
        first_country="Timor-Leste",
        first_wave="2001",
        companion_waves=(("India", "1997-98"),),
        source_type="local-documentation",
        confidence="high",
        contents_relpath="lsms_library/countries/Timor-Leste/_/CONTENTS.org",
        contents_line_start=125,
        contents_line_end=135,
        verbatim_quote_anchor="3-stage PPS/PPS/EP",
        reason_for_sampling_py=(
            "Three-stage stratified cluster selection across the core sample "
            "(not a localized exception like Uganda 2005-06 IDP camps). First "
            "record: Timor-Leste 2001 (ddi-documentation-english_microdata-75.pdf "
            "pp. 2-3: 3-stage PPS/PPS/EP suco -> aldeia -> household outside "
            "Urban Dili, 2-stage in Urban Dili). Companion: India 1997-98 "
            "(3-stage district -> village -> household in strata 3-4 plus "
            "certainty qualitative-phase strata 1-2)."
        ),
        proposed_record={
            "design_tag": "three-stage-stratified-cluster",
            "source_type": "local-documentation",
            "confidence": "high",
            "survey": "Timor-Leste Living Standards Measurement Survey (TLSS) 2001",
            "stages": 3,
            "stages_note": "3-stage PPS/PPS/EP outside Urban Dili (suco -> aldeia -> household); 2-stage in Urban Dili.",
            "stage_units": ["suco", "aldeia", "household"],
            "psu": "suco (100 sucos; 300 aldeias x 6 households)",
            "frame": "Suco and aldeia household listing (PLD)",
            "stratification": {
                "variable": "strata (WEIGHT.DTA)",
                "basis": "urban-hierarchy-x-rural",
                "explicit_labels": ["Dili", "Baucau", "Other urban", "Rural"],
                "implicit": None,
                "n_stated_in_document": None,
                "_status": "Major Urban Centers (Dili 378 HH, Baucau 72 HH), Other Urban (252 HH), Rural (1,098 HH).",
            },
            "selection": {
                "psu": "pps",
                "ssu": "equal-probability",
                "pps": True,
                "_status": "3-stage PPS/PPS/EP outside Urban Dili; approximately self-weighted within stratum (DDI pp. 2-3).",
            },
            "take_per_psu": None,
            "allocation": "1,800 households across 100 sucos / 300 aldeias (6 households per aldeia).",
            "oversamples": [],
            "source_file": "lsms_library/countries/Timor-Leste/2001/Documentation/ddi-documentation-english_microdata-75.pdf",
            "locator": "PDF pp. 2-3, 'Sampling > Sampling Procedure > SAMPLE SIZE AND ANALYTIC DOMAINS' and 'SAMPLING STRATEGY' (quoted in Timor-Leste/_/CONTENTS.org L90-L135)",
            "design_statement": (
                "This implies that the sample is approximately selfweighted "
                "within the stratum: all households in the stratum had the "
                "same chance of being visited by the survey."
            ),
            "documentation_status": "wave-specific",
            "notes": "Three-stage PPS/PPS/EP outside Urban Dili and two-stage in Urban Dili.",
            "record_source": "Timor-Leste/_/CONTENTS.org 'Sub-samples' and 'Nearest documented coverage statements'",
        },
    ),
    CandidateTagEvidence(
        rank=4,
        design_tag="multi-stage-stratified-cluster",
        first_country="Peru",
        first_wave="1994",
        companion_waves=(("Pakistan", "1991"),),
        source_type="local-documentation",
        confidence="high",
        contents_relpath="lsms_library/countries/Peru/_/CONTENTS.org",
        contents_line_start=350,
        contents_line_end=370,
        verbatim_quote_anchor=(
            "probabilística, polietápica e independiente en cada dominio de estudio."
        ),
        reason_for_sampling_py=(
            "Documentation explicitly specifies a multi-stage ('polietápica' / "
            "'multi-stage') stratified design without fixing a single uniform "
            "2-stage or 3-stage count; guessing a stage count would invent "
            "undocumented structure. First record: Peru 1994 (m-encues.pdf and "
            "WB catalog 617). Companion: Pakistan 1991 (WB catalog 543 "
            "sampling_procedure, 'multi-stage stratified sampling procedure')."
        ),
        proposed_record={
            "design_tag": "multi-stage-stratified-cluster",
            "source_type": "local-documentation",
            "confidence": "high",
            "survey": "Peru ENNIV 1994 (Encuesta Nacional de Hogares sobre Medición de Niveles de Vida)",
            "stages": None,
            "stages_note": "Source explicitly states 'polietápica' (multi-stage) and 'autoponderada' (self-weighting) within each of 7 independent study domains; combines ENNIV-1991 dwellings with fresh draws in areas not studied in 1991.",
            "stage_units": None,
            "psu": "segmento / conglomerado",
            "frame": "ENNIV-1991 dwellings plus fresh draw in areas not studied in 1991",
            "stratification": {
                "variable": "dominio (7 study domains)",
                "basis": "natural-region-x-urban-rural",
                "explicit_labels": [
                    "Costa Urbana",
                    "Costa Rural",
                    "Sierra Urbana",
                    "Sierra Rural",
                    "Selva Urbana",
                    "Selva Rural",
                    "Lima Metropolitana",
                ],
                "implicit": None,
                "n_stated_in_document": 7,
                "_status": "Seven study domains listed in catalog 617 Weighting table (Peru/_/CONTENTS.org L406-L416).",
            },
            "selection": {
                "psu": None,
                "ssu": None,
                "pps": None,
                "_status": "Source states probabilistic, multi-stage, self-weighting, and independent in each domain without detailing per-stage probabilities.",
            },
            "take_per_psu": None,
            "allocation": "3,544 dwellings (820 Lima Metropolitana, 1,380 other urban, 1,344 rural).",
            "oversamples": [],
            "source_file": "lsms_library/countries/Peru/1994/Documentation/m-encues.pdf",
            "locator": "Manual del Encuestador (identical to WB catalog 617 Sampling Procedure; quoted in Peru/_/CONTENTS.org L350-L370)",
            "design_statement": (
                "La muestra ha considerado las viviendas seleccionadas de la "
                "ENNIV-1991 y siguiendo la misma metodología, se han "
                "seleccionado las unidades muestrales en las áreas no "
                "estudiadas en 1991, por lo que la muestra es autoponderada , "
                "probabilística, polietápica e independiente en cada dominio "
                "de estudio."
            ),
            "documentation_status": "wave-specific",
            "notes": "Partly a panel on ENNIV-1991 plus fresh draws in areas unstudied in 1991.",
            "record_source": "Peru/_/CONTENTS.org 'Sub-sample: 1994 is partly a panel on 1991'",
        },
    ),
    CandidateTagEvidence(
        rank=5,
        design_tag="two-stage-stratified-cluster-quota",
        first_country="Kazakhstan",
        first_wave="1996",
        companion_waves=(),
        source_type="local-documentation",
        confidence="high",
        contents_relpath="lsms_library/countries/Kazakhstan/_/CONTENTS.org",
        contents_line_start=195,
        contents_line_end=245,
        verbatim_quote_anchor="These quotas have been inserted on a supervisor's list.",
        reason_for_sampling_py=(
            "Two-stage stratified cluster design whose second stage uses "
            "non-probabilistic dwelling-type quotas across all 24 "
            "self-representing large cities (45.2% of sample households), "
            "with no sampling weights distributed. First record: Kazakhstan "
            "1996 (finrep1.pdf sec. 2.1, pp. IX-X)."
        ),
        proposed_record={
            "design_tag": "two-stage-stratified-cluster-quota",
            "source_type": "local-documentation",
            "confidence": "high",
            "survey": "Kazakhstan Living Standards Measurement Survey 1996",
            "stages": 2,
            "stages_note": "Three strata (24 self-representing large cities, small/middle cities, rural); within large cities (45.2% of households), stage 2 uses dwelling-type quotas assigned by supervisor.",
            "stage_units": ["primary-selection-unit", "household"],
            "psu": "area of interview (200 PSUs)",
            "frame": "May 1996 GOSCOMSTAT lists (2,534 agricultural regions, 263 villages/small-middle cities, 24 large cities)",
            "stratification": {
                "variable": None,
                "basis": "settlement-size-class",
                "explicit_labels": [
                    "Large cities (24 self-representing)",
                    "Villages, small and middle-size cities",
                    "Rural agricultural regions",
                ],
                "implicit": None,
                "n_stated_in_document": 3,
                "_status": "Table 2 (finrep1.pdf p. VIII): 90 / 38 / 72 PSUs allocated by household share; sample() serves no strata column.",
            },
            "selection": {
                "psu": "certainty-large-cities-and-probability-elsewhere",
                "ssu": "dwelling-type-quota-in-large-cities",
                "pps": None,
                "_status": "finrep1.pdf sec. 2.1 pp. IX-X specifies dwelling-type quotas (municipal/private/cooperative/company) inside large cities.",
            },
            "take_per_psu": 10,
            "allocation": "2,000 target households (1,996 realized) across 200 PSUs (90 large cities, 38 small/middle cities, 72 rural).",
            "oversamples": [],
            "source_file": "lsms_library/countries/Kazakhstan/1996/Documentation/finrep1.pdf",
            "locator": "Section 2 'Sampling' and 2.1 'Selection in large cities', pp. VIII-X / PDF pp. 9-11 (quoted in Kazakhstan/_/CONTENTS.org L195-L245)",
            "design_statement": (
                "Once the number of interviews in one city has been defined, "
                "per cent portions of interviews in separate segments have "
                "been specified using table of type of living distribution, "
                "i.e. municipal houses, cooperative houses, private houses, "
                "etc. ... These quotas have been inserted on a supervisor's list."
            ),
            "documentation_status": "wave-specific",
            "notes": "Approximately self-weighting by design across the three strata; no weight variable is distributed.",
            "record_source": "Kazakhstan/_/CONTENTS.org '1996 -- oversamples and sub-samples'",
        },
    ),
)


#: Structural tags mentioned in GH #1134 that currently have ZERO verified
#: evidenced records across all 38 registered countries and MUST NOT be added
#: under Option B's bidirectional freeze rule.
UNSUPPORTED_MENTIONED_TAGS: tuple[UnsupportedTagFinding, ...] = (
    UnsupportedTagFinding(
        design_tag="single-stage-cluster",
        verified_wave_count=0,
        near_miss_waves=(),
        why_not_admitted=(
            "Zero waves across all 38 registered countries document a "
            "single-stage cluster census (taking all households in each "
            "selected PSU). Adding this tag today would violate the "
            "bidirectional freeze invariant."
        ),
    ),
    UnsupportedTagFinding(
        design_tag="two-stage-cluster",
        verified_wave_count=0,
        near_miss_waves=("Armenia 2001", "Armenia 2002", "Armenia 2003"),
        why_not_admitted=(
            "No country wave has verified documentation of an unstratified "
            "two-stage cluster design. Armenia 2001-2003 WB catalog DDI "
            "summaries say only 'a two-stage random sample selected "
            "settlements and then households', but Armenia/_/CONTENTS.org "
            "L310 explicitly records that the local per-wave methodology PDFs "
            "have not been read yet; admitting unstratified two-stage-cluster "
            "from an unread PDF gap would violate the repo evidence rule."
        ),
    ),
    UnsupportedTagFinding(
        design_tag="stratified-random",
        verified_wave_count=0,
        near_miss_waves=("Tajikistan 2003",),
        why_not_admitted=(
            "Tajikistan 2003 'Notes for Users' p. 1 describes TLSS 2003 as "
            "'a stratified random probability sample' (Tajikistan/_/CONTENTS.org "
            "L187), but .coder/sampling/fingerprint.csv shows n_hh=4160, "
            "n_psu=208, hh_per_psu=20.0 (208 clusters of 20 households) and "
            "the note footnotes the full Poverty Assessment Update report. "
            "Admitting unclustered stratified-random on that summary would "
            "misclassify a clustered design."
        ),
    ),
)


#: Editorial-boundary design questions surfaced by the 38-country sweep.
EDITORIAL_BOUNDARY_CANDIDATES: tuple[EditorialBoundaryCandidate, ...] = (
    EditorialBoundaryCandidate(
        label="multi-frame-stratified-cluster",
        example_waves=(("Azerbaijan", "1995"),),
        option_reuse_existing=(
            "Use multi-stage-stratified-cluster once admitted and record the "
            "three separate frames (Baku / outside-Baku / registered IDPs, "
            "each self-weighted internally, combined via 3-value weight W) in "
            "frame, oversamples, and notes."
        ),
        option_new_tag=(
            "Add multi-frame-stratified-cluster for surveys drawing separate "
            "frames for distinct sub-populations (Azerbaijan 1995; compare "
            "also Kosovo 2000 separate Serb frame)."
        ),
        recommendation=(
            "Defer dedicated multi-frame tag unless Azerbaijan 1995 + Kosovo "
            "2000 + South Africa 1993 hostel list warrant a uniform multi-frame "
            "axis; otherwise capture in frame/oversamples."
        ),
    ),
    EditorialBoundaryCandidate(
        label="two-stage-stratified-cluster-panel-subsample",
        example_waves=(
            ("Albania", "2003"),
            ("Albania", "2004"),
            ("Serbia and Montenegro", "2003"),
            ("Tanzania", "2019-20"),
            ("Malawi", "2013-14"),
        ),
        option_reuse_existing=(
            "Follow Uganda 2009-10 exemplar: keep two-stage-stratified-cluster "
            "and record the parent-wave frame in frame + panel.role."
        ),
        option_new_tag=(
            "Add two-stage-stratified-cluster-panel-subsample to flag waves "
            "drawn as a subsample of an earlier wave's respondents rather than "
            "from a fresh population frame."
        ),
        recommendation=(
            "Follow Uganda 2009-10 exemplar (reuse two-stage-stratified-cluster "
            "+ frame + panel.role). Note Tajikistan 2009 is distinct: its "
            "1,500-of-4,860 selection rule is undocumented, making it a "
            "candidate for existing not-stated (source_type: not-found)."
        ),
    ),
    EditorialBoundaryCandidate(
        label="two-stage-stratified-cluster-panel-revisit",
        example_waves=(
            ("Benin", "2021-22"),
            ("CotedIvoire", "2021-22"),
            ("Guinea-Bissau", "2021-22"),
            ("Mali", "2021-22"),
            ("Niger", "2021-22"),
            ("Senegal", "2021-22"),
            ("Togo", "2021-22"),
        ),
        option_reuse_existing=(
            "Reuse two-stage-stratified-cluster-rotating-panel (matching "
            "panel.household_continuity='rotating-panel' already recorded for "
            "EHCVM-2 waves in sampling.yml)."
        ),
        option_new_tag=(
            "Add two-stage-stratified-cluster-panel-revisit to distinguish "
            "same-EA revisit with household top-up to 12 from formal 1/3 PSU "
            "rotation (Uganda 2013-14+)."
        ),
        recommendation=(
            "Maintainer choice; reusing two-stage-stratified-cluster-rotating-panel "
            "keeps DESIGN_TAGS compact while recording top-up rules in panel.rotation."
        ),
    ),
)


#: Uncurated waves whose verbatim ``CONTENTS.org`` / ``population.yml``
#: evidence ALREADY fits an existing ``sampling.DESIGN_TAGS`` value (zero
#: vocabulary widening required).
EXISTING_TAG_READY_WAVES: Mapping[str, tuple[tuple[str, str], ...]] = {
    "two-stage-stratified-cluster": (
        ("Albania", "2002"),
        ("Albania", "2005"),
        ("Albania", "2012"),
        ("Benin", "2018-19"),
        ("Burkina_Faso", "2014"),
        ("Burkina_Faso", "2018-19"),
        ("Cambodia", "2019-20"),
        ("CotedIvoire", "2018-19"),
        ("Ethiopia", "2011-12"),
        ("Ethiopia", "2013-14"),
        ("Ethiopia", "2015-16"),
        ("Ethiopia", "2018-19"),
        ("Ethiopia", "2021-22"),
        ("GhanaLSS", "1998-99"),
        ("GhanaLSS", "2005-06"),
        ("GhanaLSS", "2012-13"),
        ("GhanaLSS", "2016-17"),
        ("GhanaSPS", "2009-10"),
        ("Guatemala", "2000"),
        ("Guinea-Bissau", "2018-19"),
        ("Guyana", "1992"),
        ("Iraq", "2006-07"),
        ("Iraq", "2012"),
        ("Kosovo", "2000"),
        ("Liberia", "2018-19"),
        ("Malawi", "2004-05"),
        ("Malawi", "2010-11"),
        ("Malawi", "2016-17"),
        ("Malawi", "2019-20"),
        ("Mali", "2014-15"),
        ("Mali", "2017-18"),
        ("Mali", "2018-19"),
        ("Nepal", "1995-96"),
        ("Nepal", "2003-04"),
        ("Nepal", "2010-11"),
        ("Niger", "2011-12"),
        ("Niger", "2014-15"),
        ("Niger", "2018-19"),
        ("Nigeria", "2010Q3"),
        ("Nigeria", "2011Q1"),
        ("Nigeria", "2012Q3"),
        ("Nigeria", "2013Q1"),
        ("Nigeria", "2015Q3"),
        ("Nigeria", "2016Q1"),
        ("Panama", "1997"),
        ("Panama", "2003"),
        ("Panama", "2008"),
        ("Senegal", "2018-19"),
        ("Serbia", "2007"),
        ("Serbia and Montenegro", "2002"),
        ("Tajikistan", "2007"),
        ("Tanzania", "2008-09"),
        ("Tanzania", "2010-11"),
        ("Tanzania", "2012-13"),
        ("Timor-Leste", "2007-08"),
        ("Togo", "2018"),
    ),
    "two-stage-stratified-cluster-rotating-panel": (
        ("CotedIvoire", "1985-86"),
        ("CotedIvoire", "1986-87"),
        ("CotedIvoire", "1987-88"),
        ("CotedIvoire", "1988-89"),
        ("Malawi", "2024-25"),
        ("Nigeria", "2018Q3"),
        ("Nigeria", "2019Q1"),
        ("Nigeria", "2023Q3"),
        ("Nigeria", "2024Q1"),
        ("Tanzania", "2014-15"),
        ("Tanzania", "2020-21"),
    ),
    "not-stated": (
        ("Tajikistan", "2009"),
    ),
}


def verify_evidence_quotes(
    candidates: Sequence[CandidateTagEvidence] = CANDIDATE_STRUCTURAL_TAGS,
) -> dict[str, bool]:
    """Verify every candidate's verbatim quote anchor exists at its cited lines."""
    root = _repo_root()
    results: dict[str, bool] = {}
    for cand in candidates:
        path = root / cand.contents_relpath
        lines = path.read_text(encoding="utf-8").splitlines()
        lo = max(1, cand.contents_line_start)
        hi = min(len(lines), cand.contents_line_end)
        window = " ".join(" ".join(lines[lo - 1 : hi]).split())
        anchor = " ".join(cand.verbatim_quote_anchor.split())
        results[cand.design_tag] = anchor in window
    return results


def validate_candidate_admission(
    candidate: CandidateTagEvidence,
) -> AdmissionValidationResult:
    """Validate Option B admission of *candidate* without mutating global state.

    Proves four invariants:
    1. Current ``sampling.DESIGN_TAGS`` refuses ``candidate.proposed_record``.
    2. Widening ``DESIGN_TAGS`` to include ``candidate.design_tag`` accepts
       the record, producing an immutable JSON-serialisable ``SamplingRecord``
       with ``documented is True``.
    3. Bidirectional freeze holds when the new record is included, and FAILS
       (``unused_tags == {candidate.design_tag}``) if the tag is widened
       without its first evidenced record.
    4. ``sampling.DESIGN_TAGS`` is restored verbatim on exit.
    """
    original_tags = sampling.DESIGN_TAGS
    shipped = [
        rec
        for c in ll.countries()
        for rec in sampling.sampling_records(c).values()
    ]

    rejected_current = False
    try:
        sampling.SamplingRecord.from_config(
            candidate.first_country, candidate.first_wave, candidate.proposed_record
        )
    except ValueError as exc:
        if "controlled vocabulary" in str(exc):
            rejected_current = True

    widened_tags = original_tags | frozenset({candidate.design_tag})
    accepted_widened = False
    record_documented = False
    json_ok = False
    freeze_with = verify_bidirectional_freeze(shipped, widened_tags)
    freeze_without = verify_bidirectional_freeze(shipped, widened_tags)

    try:
        sampling.DESIGN_TAGS = widened_tags
        rec = sampling.SamplingRecord.from_config(
            candidate.first_country, candidate.first_wave, candidate.proposed_record
        )
        accepted_widened = (rec.design_tag == candidate.design_tag)
        record_documented = rec.documented
        round_tripped = json.loads(json.dumps(rec))
        json_ok = (rec == round_tripped)
        freeze_with = verify_bidirectional_freeze([*shipped, rec], widened_tags)
    finally:
        sampling.DESIGN_TAGS = original_tags

    return AdmissionValidationResult(
        design_tag=candidate.design_tag,
        country=candidate.first_country,
        wave=candidate.first_wave,
        rejected_under_current_vocab=rejected_current,
        accepted_under_widened_vocab=accepted_widened,
        record_documented=record_documented,
        json_round_trip_equal=json_ok,
        freeze_with_record=freeze_with,
        freeze_without_record=freeze_without,
        global_vocab_unchanged=(sampling.DESIGN_TAGS == original_tags),
    )
