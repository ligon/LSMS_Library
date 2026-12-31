# Prior-Art Ledger — 792-sample-weight-absence-docs

> GH #792, weight documentation in PR #2759. Inherits §0 in
> `.coder/ledger/STANDING.md`. References below use the paths at `9d3a1fbbb`.

**Search tier used:** ripgrep + git floor.

## §1 Task, restated

The handle repair is in `e6c87feba`. Document what is known about household
weights for GhanaSPS 2013-14 and 2017-18 and Tajikistan 1999. Distinguish the
Ghana inventory from public releases and the TLSS weight documentation from
sample membership. Keep unavailable weights missing. Preserve the existing
sample mappings, eligibility, column metadata and warning policy.

## §2 Existing machinery (this task's area)

| Symbol | Path and line | Role | Tests | Decision |
|---|---|---|---|---|
| `SamplingRecord.from_config`, `sampling_records`, `attach`, `merge_attrs` | `lsms_library/sampling.py` 722–757, 1393–1544 | Validate and attach per-wave sampling metadata | `test_sampling.py` | reuse |
| `absent_columns`, `site_b_absent_columns`, `check_against_scheme`, `report_arrivals` | `lsms_library/absent_columns.py` 119–173 | Validate required columns and report arrivals | `test_required_column_absent.py`, `test_gh2281_wave_absent_columns_site_b.py` | reuse |
| `_serve_absent_required`, `_normalise_sample_weights` | `lsms_library/country.py` 6914–6983, 14262–14358 | Supply typed empty columns and skip all-null weight groups | `test_gh792_sample_weight_absence.py` | extend tests |
| `_input_hash`, `_table_cache_hash`, `_script_wave_key` | `lsms_library/country.py` 2531, 7026, 15450 | Hash raw configuration bytes, including comments | `test_build_transform_hash.py`, `test_sampling.py` | reuse |

## §3 Definitions & conventions in force

- Per `STANDING.md` §3, `CLAUDE.md` and `lsms_library/data_info.yml`, distinguish
  household `weight` from longitudinal `panel_weight`. GhanaSPS 2009-10 uses
  `hhweight3` for the household weight and repeats it as a baseline panel
  proxy. `ppweight3` expands people. Rows 17–18 of `key_hhinfo_panel.xlsx`
  compare waves 1 and 2 only.
- `slurm_logs/ghana_audit/FINDINGS_ghanasps_weights_clusters.org` (2026-08-19,
  lines 10–29, 282–309, 442–452) and `GhanaSPS/_/CONTENTS.org` 456–472 describe 189
  follow-up Stata files then held, 89 for 2013-14 and 100 for 2017-18.
  The search identified no sampling or panel weight. The inventory at
  `5a4041ca3` precedes ten Harvard Dataverse v1.2 additions in `c0b73a577`
  (`2017-18/Documentation/SOURCE.org` 14–29). The 89 and 110 Stata sidecars at
  `9d3a1fbbb` establish file counts only. Separately, #140 reported
  no published sampling weights for waves 2 and 3 on 2026-07-22, as quoted in
  `slurm_logs/ghana_audit/FINDINGS_ghanasps_provenance.org` row 23.
- `Tajikistan/_/CONTENTS.org` 64, 104–142 and 426–427 distinguish the design
  from the files. The TLSS 1999 Basic Information Document (WB catalog 279,
  “Weights”) says “there are no weighting variables.” The 2,000 households
  and 125 population points reported for `SHLDDTA.DTA` match the main design
  totals. Dangara/Varzob oversample membership remains unverified.
  Appendix C's transcribed ranges disagree with the counts.
  `_/population.yml` 24–39 records the design. The 16-file search in
  `_/sampling.yml`'s 1999 locator concerns a released stratum field.

## §4 Invariants & assumptions

- Per `STANDING.md` §4 and `tests/test_sampling.py` 2591–2612, these records
  describe served columns only. Retain the existing design and panel status.
- For Tajikistan 1999 keep `i = (pop_pt, hhid)` and `v = pop_pt`. List only
  required `weight` and `strata`. Optional `panel_weight` is ineligible.
  A reason alone leaves Site B active (`null_read_audit.py` 308–367).
- `sampling.yml` and `absent_columns.yml` are read-time inputs. Comments in
  1999 `data_info.yml` change wave keys. The country scheme also contributes
  to all country keys and script launch stamps even if parsed YAML is equal.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Weight provenance | Extend `served_strata.note` and the existing sample comments | Retain the validated column-only records and mappings |
| Missing columns | Reuse the 1999 declaration in PR #2759 | Explain the separate evidence for weights and strata without suppressing warnings |
| Regression coverage | Extend `tests/test_gh792_sample_weight_absence.py` | Check evidence boundaries and the typed missing values on invented inputs |

## §6 Open questions for the human

- Before making a 1999 membership claim, verify Appendix C against the original
  document and compare the verified points with the extract in an authorized
  analysis. The weight documentation requires no selection decision.
- A claim covering all Ghana vintages would need a version-specific metadata
  inventory, including the ten additions. Keep uncovered non-ISA strata and
  Rural gaps distinct from the work already tracked in #977 and #1577.

---
### Phase 3 — verification

- **OK (§3–4)** Both `sampling.yml` files change only `served_strata.note`
  in the four intended waves. The ten additions match the list in
  `SOURCE.org`. Neither the inventory nor the publication finding was
  repeated against survey files.
- **OK (§2–4)** Only the reason changes in `absent_columns.yml` relative to
  `9d3a1fbbb`. Invented single-wave, pooled and cached subset reads kept
  `weight` and `strata` missing in 1999 with dtypes `Float64` and `string`.
  Site B warned for both columns and strict mode raised. On a deliberately
  reordered wide subset, the PR declaration already moved the empty fields
  to the end and restored their types. A simulated arrival still warned.
- **OK (§4)** The Tajikistan scheme and 1999 wave YAML parse identically to
  both `fc42f3ab4` and `9d3a1fbbb`. Compared with either, raw comment edits
  change 6 of 28 declared Tajikistan wave/table keys (all six in 1999),
  9 of 9 country keys and 9 of 9 script launch keys. No GhanaSPS keys or
  framework fingerprints changed in this two-country comparison.
- **OK (§5)** Four focused checks failed on the original notes and passed
  after correction. The source-free #792 and #1966 run passed 14 tests.
  Another 71 focused sampling and #2619 tests passed. The strict API
  audit passed. No held-data tests or survey builds were run.

### Verification boundary for the sampling train

Under §§2 and 4, keep weight and metadata checks at their original
precision. Each held check has a single consumer. Load its frame inside
a helper so pytest only sees summary counts, booleans or a public wave
label on failure. Reuse `tests.released_data.names_no_household` for
reader exceptions. The aggregate facts cover the separately loaded
1999 frame, too. No oversample or classification decision is implied.

The #2810 guard also keeps warning text and Python logs out of the
terminal and JUnit output, including for successful tests. The inner
captures still classify expected and forbidden warnings. The reader
checks use UTF-8 on all test files, even with a different system locale.
