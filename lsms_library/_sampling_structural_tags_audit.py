"""Read-only sampling inventory and review leads for GH #1134.

Option A shipped in #1541 (Albania 2008, ``not-stated``). The October 19
ruling calls for one new structural tag at a time with its first evidenced
record and a rationale in ``sampling.py``. A real addition must also revisit
the Uganda exemplar assertion in ``tests/test_sampling.py`` and retain the
two-way freeze across all shipped records.

The inventory describes registered waves. The manual lists suggest places
to read. Matching a passage in the country notes does not verify a design,
its provenance or any comparison wave. The admission simulation checks a
caller's proposal separately, leaving the shipped vocabulary and records
unchanged.
"""

from __future__ import annotations

import csv
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from types import FunctionType
from typing import Any, Iterable, Mapping, Sequence

import lsms_library as ll
from lsms_library import population, sampling
from lsms_library.paths import countries_root

# The tag alone says nothing about source quality. See the separate
# SamplingRecord.documented flag, including on structural designs.
STATUS_CURATED_DESIGN = "curated_design"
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
    """One wave's config. ``documented`` reflects only its declared source type."""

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
    """A possible first use and passages to review, with no confidence assigned."""

    design_tag: str
    first_country: str
    first_wave: str
    anchors: tuple[tuple[str, str], ...]  # Org heading and contiguous excerpt
    review_note: str
    comparison_waves: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class TagReviewQuestion:
    """An open question limited to the listed examples, if any."""

    label: str
    example_waves: tuple[tuple[str, str], ...]
    question: str


@dataclass(frozen=True)
class AdmissionValidationResult:
    """Schema-checked proposal and three independent vocabulary comparisons."""

    record: sampling.SamplingRecord
    current_with_record: FreezeAuditResult
    freeze_with_record: FreezeAuditResult
    freeze_without_record: FreezeAuditResult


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
    records: Iterable[sampling.SamplingRecord],
    allowed_tags: frozenset[str] | None = None,
) -> FreezeAuditResult:
    """Compare a single record per wave against the supplied or live vocabulary."""
    allowed = sampling.DESIGN_TAGS if allowed_tags is None else frozenset(allowed_tags)
    cells = set()
    tags = set()
    for rec in records:
        key = (rec.country, rec.wave)
        if key in cells:
            raise ValueError(f"Duplicate sampling record for {key}")
        cells.add(key)
        if rec.design_tag not in (None, sampling.UNRECORDED_TAG):
            tags.add(rec.design_tag)
    used = frozenset(tags)
    unused = allowed - used
    unknown = used - allowed
    return FreezeAuditResult(
        allowed_tags=allowed,
        used_tags=used,
        unused_tags=unused,
        unknown_tags=unknown,
        compliant=(not unused and not unknown),
    )


def _registered_records() -> dict[str, dict[str, sampling.SamplingRecord | None]]:
    """Keep unrecorded waves in scope. Reject stray records before counting tags."""
    registry = {}
    for country in ll.countries():
        waves = ll.Country(country).waves
        wave_names = set(waves)
        if country in registry or len(waves) != len(wave_names):
            raise ValueError(f"Duplicate registry entry for {country}")
        records = sampling.sampling_records(country)
        extra = records.keys() - wave_names
        if extra:
            raise ValueError(f"{country}: unregistered sampling waves {sorted(extra)}")
        for wave, record in records.items():
            if (record.country, record.wave) != (country, wave):
                raise ValueError(f"{country}/{wave}: sampling record key mismatch")
        registry[country] = {wave: records.get(wave) for wave in waves}
    return registry


def audit_sampling_coverage() -> SamplingCoverageAudit:
    """Scan all registered countries' waves and verify ``DESIGN_TAGS`` freeze."""
    cr = Path(countries_root())
    registry = _registered_records()
    registered = tuple(registry)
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

    for country, records in registry.items():
        has_yml = (cr / country / "_" / "sampling.yml").exists()
        pop_recs = population.population_records(country)

        for wave, rec in records.items():
            if rec is None:
                status = STATUS_UNRECORDED
                design_tag = None
                source_type = None
                confidence = None
                documented = False
                sv_blocks: tuple[str, ...] = ()
                unrecorded_by_country[country] += 1
            else:
                shipped_records.append(rec)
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


# Each name is a hypothesis. Comparison waves are further reading only.
CANDIDATE_STRUCTURAL_TAGS: tuple[CandidateTagEvidence, ...] = (
    CandidateTagEvidence(
        design_tag="purposive-cluster-random-household",
        first_country="China",
        first_wave="1995-97",
        anchors=(
            ("Not a probability sample",
             "The CLSS sample is not a rigorous random sample drawn from a "
             "well-defined population."),
            ("Not a probability sample", "County and village selection was purposive"),
            ("PSU identification", "Villages are the PSUs."),
            ("Oversamples and sub-samples",
             "Systematic selection with a random start, from a village-leader-supplied "
             "household list."),
            ("Where the statement lives, and why the catalog is not a second witness",
             "The catalog does carry the same language, but it is not independent "
             "corroboration"),
        ),
        review_note=(
            "Distinguish purposive county and village selection from household "
            "selection within villages. The notes call villages the PSUs. The "
            "catalog repeats the Basic Information Document's sampling procedure."
        ),
        comparison_waves=(
            ("EthiopiaRHS", "1989"),
            ("EthiopiaRHS", "1994a"),
            ("EthiopiaRHS", "1994b"),
            ("EthiopiaRHS", "1995"),
            ("EthiopiaRHS", "1997"),
            ("EthiopiaRHS", "1999"),
            ("EthiopiaRHS", "2004"),
            ("EthiopiaRHS", "2009"),
        ),
    ),
    CandidateTagEvidence(
        design_tag="two-stage-stratified-cluster-self-weighting",
        first_country="GhanaLSS",
        first_wave="1991-92",
        anchors=(
            ("GLSS3 self-weighting -- the citations",
             "Because of the sample design used, and the very high response rate "
             "achieved, the sample can be considered as being self-weighting, "
             "though in the case of expenditure data (as discussed below) "
             "weighting of the expenditure values is required."),
            ("GLSS3 self-weighting -- the citations",
             "the carve-out is a CPI deflator, not a sampling weight"),
        ),
        review_note=(
            "GLSS3's report conditions self-weighting on design and response rate. "
            "The notes identify the expenditure adjustment as price deflation. "
            "Check stage count and stratification against this round's appendix. "
            "The served region is a geographic proxy in sampling.yml."
        ),
        comparison_waves=(
            ("South Africa", "1993"),
            ("Armenia", "1996"),
            ("Tajikistan", "1999"),
        ),
    ),
    CandidateTagEvidence(
        design_tag="three-stage-stratified-cluster",
        first_country="Timor-Leste",
        first_wave="2001",
        anchors=(
            ("Sub-samples", "3-stage PPS/PPS/EP selection outside Urban Dili "
             "and 2-stage in Urban Dili"),
        ),
        review_note=(
            "Outside Urban Dili the notes describe probability proportional to "
            "size at the first and second stages, then equal probability at the "
            "final stage. Urban Dili has two stages. Check how to represent both."
        ),
        comparison_waves=(("India", "1997-98"),),
    ),
    CandidateTagEvidence(
        design_tag="multi-stage-stratified-cluster",
        first_country="Peru",
        first_wave="1994",
        anchors=(
            ("Sub-sample: 1994 is partly a panel on 1991",
             "probabilística, polietápica e independiente en cada dominio de estudio."),
            ("1991 vs. 1994: the domain list changes",
             'The 1994 catalog\'s "Weighting" section prints expansion factors over '
             '*seven* domains'),
        ),
        review_note=(
            "The manual describes multistage sampling by study domain. Verify "
            "the PSU and design strata separately from the seven weighting domains."
        ),
        comparison_waves=(("Pakistan", "1991"),),
    ),
    CandidateTagEvidence(
        design_tag="two-stage-stratified-cluster-quota",
        first_country="Kazakhstan",
        first_wave="1996",
        anchors=(
            ("1996 -- oversamples and sub-samples",
             "All 24 large cities are self-representing"),
            ("1996 -- oversamples and sub-samples",
             "Within a large city, households were selected by DWELLING-TYPE QUOTA"),
            ("1996 -- oversamples and sub-samples",
             "These quotas have been inserted on a supervisor's list."),
        ),
        review_note=(
            "The large cities were included with certainty. The dwelling-type "
            "quotas concern selection within those cities. Verify stage counts "
            "and selection elsewhere before proposing a wave-wide description."
        ),
    ),
)


# These examples leave questions open. No exhaustive search is implied.
OPEN_TAG_QUESTIONS: tuple[TagReviewQuestion, ...] = (
    TagReviewQuestion(
        label="single-stage-cluster",
        example_waves=(),
        question=(
            "Which primary record documents a single selection stage and "
            "complete enumeration within selected clusters?"
        ),
    ),
    TagReviewQuestion(
        label="two-stage-cluster",
        example_waves=(("Armenia", "2001"), ("Armenia", "2002"), ("Armenia", "2003")),
        question=(
            "Was selection unstratified? Armenia's ILCS registration note describes "
            "settlements then households in 2001–03. Its unread PDF caveat "
            "applies to the population records only."
        ),
    ),
    TagReviewQuestion(
        label="stratified-random",
        example_waves=(("Tajikistan", "2003"),),
        question=(
            "What units were drawn within strata? The TLSS 2003 wording "
            "‘a stratified random probability sample’ is compatible with "
            "clustering. The fingerprint gives a mean take and cannot "
            "establish uniform take or the selection procedure."
        ),
    ),
)


EDITORIAL_BOUNDARY_CANDIDATES: tuple[TagReviewQuestion, ...] = (
    TagReviewQuestion(
        label="multi-frame-stratified-cluster",
        example_waves=(("Azerbaijan", "1995"),),
        question="Should multiple frames have a distinct tag or be detailed in frame notes?",
    ),
    TagReviewQuestion(
        label="two-stage-stratified-cluster-panel-subsample",
        example_waves=(
            ("Albania", "2003"),
            ("Albania", "2004"),
            ("Serbia and Montenegro", "2003"),
            ("Tanzania", "2019-20"),
            ("Malawi", "2013-14"),
        ),
        question="How should a panel subsample relate to the parent design tag?",
    ),
    TagReviewQuestion(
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
        question=(
            "When would a cluster revisit with household top-ups merit a distinct "
            "tag? Check each panel boundary separately. Senegal's sampling.yml "
            "explicitly leaves the 2021-22 boundary undeclared."
        ),
    ),
)


# Manual reading list grouped by an existing tag to investigate. Membership
# establishes neither a matching design nor a completed search for a design.
EXISTING_TAG_REVIEW_LEADS: Mapping[str, tuple[tuple[str, str], ...]] = {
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


def _anchors_match(notes: str, anchors: Sequence[tuple[str, str]]) -> bool:
    """Require unambiguous headings and nonempty, contiguous passages."""
    sections: dict[str, list[str]] = {}
    for section in re.split(r"(?m)^\*+ ", notes)[1:]:
        title, _, body = section.partition("\n")
        sections.setdefault(title.strip(), []).append(body)
    for heading, excerpt in anchors:
        bodies = sections.get(heading, [])
        text = " ".join(excerpt.split())
        if len(bodies) != 1 or not text or text not in " ".join(bodies[0].split()):
            return False
    return bool(anchors)


def verify_evidence_quotes(
    candidates: Sequence[CandidateTagEvidence] = CANDIDATE_STRUCTURAL_TAGS,
) -> dict[str, bool]:
    """Check whitespace-normalized excerpts in the named country notes only."""
    results = {}
    cells = set()
    for candidate in candidates:
        key = (candidate.first_country, candidate.first_wave)
        if candidate.design_tag in results or key in cells:
            raise ValueError(f"Duplicate candidate tag or wave for {key}")
        cells.add(key)
        country = ll.Country(candidate.first_country)
        if candidate.first_wave not in country.waves:
            raise ValueError(f"Unregistered candidate wave {key}")
        notes = country.notes_path.read_text(encoding="utf-8")
        results[candidate.design_tag] = _anchors_match(notes, candidate.anchors)
    return results


def _load_proposal(
    country: str, wave: str, block: Mapping[str, Any], allowed_tags: frozenset[str],
) -> sampling.SamplingRecord:
    """Run the existing schema checks with a private global name binding.

    ``from_config`` reads DESIGN_TAGS directly. Reuse its code with a separate
    namespace so even a concurrent ordinary load always sees the real vocabulary.
    """
    loader = sampling.SamplingRecord.from_config.__func__
    isolated = FunctionType(
        loader.__code__, {**loader.__globals__, "DESIGN_TAGS": allowed_tags},
        name=loader.__name__, argdefs=loader.__defaults__, closure=loader.__closure__,
    )
    return isolated(sampling.SamplingRecord, country, wave, block)


def validate_candidate_admission(
    candidate: CandidateTagEvidence, proposed_record: Mapping[str, Any],
) -> AdmissionValidationResult:
    """Simulate one proposed design on a registered wave, preserving its metadata.

    The caller supplies the design fields, including provenance and confidence.
    Passing the schema and freeze checks cannot establish documentary support.
    """
    country, wave = candidate.first_country, candidate.first_wave
    tag = candidate.design_tag
    current = sampling.DESIGN_TAGS
    if (not isinstance(tag, str) or not tag or tag != tag.strip()
            or tag in current or tag == sampling.UNRECORDED_TAG):
        raise ValueError("A first use requires a new structural design_tag")
    if not isinstance(proposed_record, Mapping):
        raise ValueError("A proposed sampling record must be a mapping")
    proposal = dict(proposed_record)
    if proposal.get("design_tag") != tag:
        raise ValueError("The proposed design_tag must match the candidate")

    registry = _registered_records()
    if country not in registry or wave not in registry[country]:
        raise ValueError(f"Unregistered candidate wave {(country, wave)}")
    shipped = {
        (name, label): record
        for name, records in registry.items()
        for label, record in records.items()
        if record is not None
    }
    existing = shipped.get((country, wave))
    if existing is not None and existing.design_tag is not None:
        raise ValueError(f"{country}/{wave} already has a design_tag")
    retained = {k: v for k, v in (existing or {}).items() if k not in {"country", "wave"}}
    collisions = retained.keys() & proposal.keys()
    if collisions:
        raise ValueError(f"{country}/{wave}: duplicate sampling fields {sorted(collisions)}")

    widened = current | {tag}
    record = _load_proposal(country, wave, {**retained, **proposal}, widened)
    without = verify_bidirectional_freeze(shipped.values(), widened)
    shipped[country, wave] = record
    return AdmissionValidationResult(
        record=record,
        current_with_record=verify_bidirectional_freeze(shipped.values(), current),
        freeze_with_record=verify_bidirectional_freeze(shipped.values(), widened),
        freeze_without_record=without,
    )
