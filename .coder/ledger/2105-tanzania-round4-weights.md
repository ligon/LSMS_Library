# Prior-art ledger for Tanzania round 4 (#2105, #2121)

Search tier was Git and ripgrep at `37a201d2b`. The GitNexus tools and
shared ledger skill were unavailable. This follows [README](README.md),
[TEMPLATE](TEMPLATE.md) and [STANDING](STANDING.md). Paths starting with
`T/` are relative to `lsms_library/countries/Tanzania/`.

## §1 Task

Separate the 2014-15 interview weight comparison from what the library
serves in `sample()`. Preserve both weights and all interviews. Review
the separate Refresh documentation question at the metadata level only.

## §2 Existing machinery

| Source at base | Scope and tests | Decision |
|---|---|---|
| `T/2008-15/_/sample.py:13–39,52–108` | UPD weight, Refresh mask, replicate agreement and ambiguous clusters. `tests/test_tanzania_grain_gh323.py:75–108` checks the result. `tests/test_sampling.py:2732–2785` exercises the producer for strata. | Reuse the real producer on invented lines. |
| `lsms_library/country.py:6667–6675,14254–14349` | Read-time normalization, tested across waves by `tests/test_sample.py:466–593,668–684`. The [scale ledger](weight-normalisation.md) and both `slurm_logs/weight_normalisation/corpus_*.csv` record the earlier sweep. | Check each denominator separately. |
| `T/_/sampling.yml:139–181`, `T/_/panel_ids.py:168–292,481–492` | The [link repair](2425-tanzania-panel-repair.md) follows the head. `tests/test_gh2425_tanzania_panel_links.py:459–486` checks links against shared people. | Use the reviewed mapping once, after the native comparison. |
| `T/2008-15/_/consumption.py:130–140` | #2212 loads the Extended aggregate and a separate Refresh series. `tests/test_consumption_stage2.py:265` covers the former. | Check the native household weight separately from consumption totals. |
| `examples/tanzania_nps_agriculture.py:41–76,137–172`, `lsms_library/source_access.py:225–242,369–397` | Pinned native reads and interview counts, tested by `tests/test_gh2097_tanzania_nps_agriculture.py:81–121`. | Reuse the verified source API, extend the private comparisons to weights. |
| `T/2008-15/_/household_roster.py:10–41`, `lsms_library/country.py:13621–13689` | Person grain and existing kinship mapping. | Count roster evidence for the age and relationship screen. It cannot certify eligibility for a weight. |
| `T/2008-15/_/farm_participation.py:115–135`, `T/_/tanzania_nps_plots.py:95–109,403–423` | Extended routing, corrected prior keys and valid plot keys. | Check routing and complete keys independently of weight presence. |

## §3 Definitions and conventions

Use STANDING §3, CLAUDE.md “`sample()` and Cluster Identity”,
`lsms_library/data_info.yml` (sample), `T/_/data_scheme.yml:60–66`,
`T/_/population.yml` (2014-15) and `T/_/CONTENTS.org` “Sampling universe”
and “Extended weights”. The [December 18 review](sweep-tanzania-20261218.md)
records a comparison and an open ruling. Its counts are historical
benchmarks. The [native inventory](2097-tanzania-nps-agriculture.md)
distinguishes WB3814, WB3455 and WB2862.

## §4 Invariants

- Follow STANDING §4, the Tanzania panel and multi-round skills, and
  `T/_/CONTENTS.org` “Survey design”, WAITING #114 and #2425. One
  `(round, r_hhid)` may have several UPHI lines. Check agreement including
  missingness first. Reused numbers across rounds do not establish links.
  An ambiguous sampling cluster does not remove the interview.
- Compare cover and aggregate membership separately. A missing source,
  absent row, blank weight and excluded panel weight are different events.
  Keep the two samples disjoint. The Extended directory is a source view.
- #2121 stays separate from #449, #450 and #2105. Limit review to existing
  documentation and the archive inventory in `T/2008-15/Documentation/SOURCE.org`.
  No spatial data access or location inference.

## §5 Reuse decision

Add a source-free regression for the joint behavior of the wave producer
and the reader. Existing assertions on strata, nonnegativity and mean one
alone can pass with the wrong component or a filled gap. Leave data,
weights, ID maps, registries, API and existing tests untouched.

## §6 Open questions for the human

- #2105 needs release-specific construction and revision evidence, the
  eligibility and status of the gaps, and an explicit choice for each
  weight before any replacement. A changed pooled mean could rescale even
  unchanged Refresh inputs.
- #2121 needs an authoritative record for a separate derived product,
  explicitly covering WB2862, its access terms and native grain.

### Phase 3 — verification

The new test runs the producer and finalizer on invented tracking
lines. It checks both denominators, a reused number, split and Refresh
interviews, a repeated blank, the #323 warning and three conflicts.
All 69 selected source-free tests passed with no skips. The country
and six wave fingerprints for `sample` remained byte-identical.

The two historical sweeps have the same 4,341 interviews and different
nonmissing counts for the two columns. Both means become one. This
explains the scale distinction without assigning a reason to either
missing weight.

A private recheck on 2026-12-29 compared the pinned wave reader with the
original Stata columns. Both households lacking a UPD weight appear in
the Extended 2A roster. Only one has a plot number, confirmed in 3A.
The other has an empty string that passes a null check. The complete
2A and 3A keys match exactly, with 1,359 plots across 622 households.
The other 367 households have only a placeholder in each file.
The earlier country note overstated plot coverage. All 3,352 Refresh
weights agree with the WB2862 cover. The producer interpretation and
any change to either weight still require a separate decision.

For #2121 all 23 selected WB2862 member names match the tracked sidecar
names. The two #449 tables are declared only in rounds 1–3. This
inventory cannot establish whether a separate product exists.
