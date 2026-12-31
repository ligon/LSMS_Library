# Prior-Art Ledger — #1134 structural sampling design tags

**Search tier used** — Git history, ripgrep and local Python inspection at
`f91e3d3e6`. This is a review of the private #2744 diagnostic. It inherits
[STANDING.md](STANDING.md) and uses the repository ledger template.

## §1 Task, restated

Inventory registered waves and the two directions of the design-tag freeze.
Keep the manual lists as questions for primary-source review. Simulate one
design addition on a registered wave without changing shared state, shipped
metadata, the vocabulary or production code. #1134 remains open.

## §2 Existing machinery

| Machinery | Source and control | Reuse |
|---|---|---|
| Registry and notes | `catalog.py::countries`, `country.py::Country.waves` and `Country.notes_path` | Use the public country and wave names and the active config root. |
| Shipped records | `sampling.sampling_records`, `SamplingRecord.from_config` in `sampling.py`, `tests/test_gh1743_sampling_duplicate_keys.py` | Keep one record per key and the loader's triple, field and value checks. |
| Freeze | `sampling.DESIGN_TAGS`, `tests/test_sampling.py::TestTheVocabularyIsFrozenFromUganda` | Compare sets explicitly. The separate Uganda assertion at lines 164–178 must be revisited with any real widening. |
| Independent metadata | `SamplingRecord._SELF_VOUCHING`, ledgers for #1577, #1743 and #2619 | Retain panel, served strata, location and geography wherever present. |
| Source leads | `scripts/extract_sampling_evidence.py`, `.coder/sampling/README.org`, `scripts/sampling_fingerprint.py` | Locate passages by heading. The aggregate screen divides row count by distinct cluster count. |
| Build inputs | `_build_registry._closure_parts`, `Wave._input_hash`, `Country._table_cache_hash` | Check import isolation and compare the same focused keys before and after. |

## §3 Definitions and conventions in force

See STANDING §3, `CLAUDE.md` §Site C and §`sample()` and Cluster Identity,
and `lsms_library/data_info.yml`. The October 19 ruling on #1134 requires
a rationale in `sampling.py` and the first evidenced record with the tag,
source and confidence. #1541 added `not-stated` for Albania 2008. See
`sampling.NOT_STATED_SOURCE_TYPES` and `SamplingRecord.documented`. The
latter reports a declared source type. It cannot authenticate a passage.

## §4 Invariants and assumptions

- STANDING §4 applies. Only public config, tracked notes and aggregate
  metadata are in scope. No production import of the diagnostic.
- Neither a proposal nor a failing check may change the loader's vocabulary
  or a cached record. A duplicate or off-register key cannot supply a use.
- GhanaLSS `CONTENTS.org` under “GLSS3 self-weighting -- the citations”
  qualifies self-weighting. Its `sampling.yml` labels the served region a
  geographic proxy. Ethiopia’s “Strata” describes a constructed label.
  Tanzania’s “Oversamples and sub-samples” separates Extended and Refresh.
  These observations cannot supply missing selection rules.
- China’s “PSU identification” says “Villages are the PSUs.” Timor-Leste
  2001 has different stage counts inside and outside Urban Dili. Peru's
  1994 weighting domains alone cannot name a PSU. Kazakhstan distinguishes
  certainty cities from dwelling quotas within them. Senegal's
  `sampling.yml` leaves its 2021–22 panel boundary undeclared.
- Tajikistan's “TLSS 2003” description of stratified random sampling is
  compatible with clustering. A mean take cannot prove constant take.
  Armenia’s ILCS note scopes the unread PDFs to the population records.

## §5 Reuse decision

Extend the existing diagnostic and its tests only. Use explicit tag sets
for the freeze and an isolated invocation of the existing schema checks for
a proposed design. Update a local copy of the keyed inventory. Keep the
proposal's provenance separate from the review leads. An anchor check
only establishes the presence of whitespace-normalized text in a section.

## §6 Open questions for the human

Only granularity remains editorial here. Consider how to describe multiple
frames, panel subsamples, revisits with top-ups and differing stage counts
within one wave when primary evidence is available. #1136 already sequences
one evidenced tag at a time after the defect queue. #1752 concerns served
strata and #1856 concerns Niger population coverage.

### Phase 3 — verification

- **OK (§§2–4)** — `_registered_records`, `audit_sampling_coverage` and
  `verify_bidirectional_freeze` agree with the 38 registries and 148 waves.
  Eight designs and one sentinel use exactly the three shipped tags. The
  other waves have independent blocks only (113) or no record (26).
- **OK (§§3–5)** — `CandidateTagEvidence`, `TagReviewQuestion` and the
  review lists preserve the five suggested first uses, 13 comparison waves,
  68 distinct untagged leads and the open questions. `_anchors_match` and
  `verify_evidence_quotes` located 13 excerpts across the five suggestions.
  Primary document review and assessment of each field remain outstanding.
- **OK (§§2–5)** — `_load_proposal`, `validate_candidate_admission` and
  `AdmissionValidationResult` retain all existing blocks in five simulated
  merges. The isolated loader uses the current `from_config` code with a
  private namespace. Overlapping calls left the ordinary loader's vocabulary
  unchanged during validation, on return and on a nested validation error.
  Controls cover duplicate keys, conflicting fields, invalid values,
  off-register claims and both directions of the freeze.
- **OK (§§2, 4)** — 140 focused tests passed, including #1134 and #1966.
  The strict API audit passed. No diagnostic reference appeared in the 18
  registered build closures. Against `f91e3d3e6`, zero changes in two
  transform fingerprints (all and `sample`), ten country and 45 wave
  `sample` hashes. Three Peru waves lacked a wave-specific config directory
  on both sides and returned no hash. No survey was built.

### Follow-up review of source labels

- §2. `sampling.SamplingRecord.from_config` accepts a structural tag
  with any of four sources, but `SamplingRecord.documented` recognizes
  only `local-documentation` and `wb-catalog`. See `sampling.py` at
  `DOCUMENTED_SOURCE_TYPES` and the validation of `_DOCUMENT_ONLY`.
- §4. The status must identify structural records independently of
  evidence strength. The shipped eight happen to cite documents. An
  invented `derived-from-data` or `not-found` record can satisfy the
  tag freeze while adding nothing to the documentary count.
- §5. Keep the existing flag and give the category the neutral name
  `curated_design`. Keep the `not-stated` sentinel in its own category.
- Verification. The invented structural records initially failed at the
  new category check. All four share the neutral status and exactly the
  two documentary sources set the flag. The sampling and subprocess
  suites passed 474 tests, with 146 skips. The strict API audit passed.
