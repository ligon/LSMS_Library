# Prior-art ledger — Niger 2014–15 repeated Section 2A labour (#2249)

**Search tier used** — ripgrep and Git history on `a09e8c22f`, per
`AGENTS.md` (local substitutes for GitNexus). Inherits `STANDING.md` §0.

## §1 Task, restated

Apply the maintainer's 2026-12-31 #2249 ruling to repeated sowing and
upkeep reports in ECVMA2's second visit. Keep the `plot_labor` grain,
register the operation and make the original lines recoverable. Preserve
the first visit and the entire harvest stage including hired 2A.43.
The original #2718 SUM and MEAN comparisons remain historical controls.

Revision 2 carries the net implementation at `0b37bc77f` onto the
`fbc265d46` held-check guard. Preserve the original explicit household
projection on both passages and test the resulting index with invented
households. The extension guard in #679 must continue to detect an
omitted extension. Exercise the revised held checks with invented errors.

## §2 Existing machinery

Paths below are relative to `lsms_library/` unless noted.

| Symbol or control | Source on entry | Test and decision |
| --- | --- | --- |
| `TestKeyIsDeclared`, `niger.i` | repo `tests/test_niger_2014_15_extension_key.py:141–146`, `countries/Niger/_/niger.py:24–56`, `d0ec4b32f` | Keep the static control and exercise GRAPPE, MENAGE and EXTENSION separately in both passages. Omitting the third series element would silently select a two-component key. |
| `private_held_check` | repo `tests/_held_checks.py` and `tests/test_gh2810_held_checks.py` | Protect each synchronous fixture and comparison. Check exceptions, warnings, logs and output separately. |
| `_rows`, PP and PH blocks | `countries/Niger/2014-15/_/plot_labor.py:39–105`, `b8fc94491`, `7eddbd70c` | Extend the PH sequence. #2013 checks gates, columns and harvest. |
| `i`, `_coerce_days`, `_coerce_wage`, `ecvma_labor_line_keys`, `_finish_plot_labor` | `countries/Niger/_/niger.py:24,2658–2671,2771–2841` | Reuse the #679 household key, sentinel handling, #2142 origin logic and final sum in all four waves. |
| `union_line_keys`, `union_keys`, `call_inputs` | `labor_days.py:279`, `derivations.py:201,780`, `country.py:4835` | Reuse distinct origin union, post-collapse stamping and the single panel walk. #2142 checks both directions. |
| `parcel_labour_intensity_table` | `_niger_2014_2a_labour_audit.py:503–580`, `7baa05286` | Preserve #2718's opt-in diagnostic and its tests. Its historical scenarios combine stages too. No build imports. |
| `_niger_ecvma_lines`, `_expected`, `audit_niger_ecvma_wave` | repo `tests/test_plot_labor_keys_ehcvm.py:635,696`, `_plot_labor_gate_zero_audit.py:647` | #2142 independently sums every line. #2256 checks whole-string gate keys and pins means. Update the affected Niger expectations and exact token handling per coordinator approval. |
| `_labor_days_by_source`, `Feature` | `transformations.py:8714`, `feature.py` | Downstream totals consume the served days. Check Niger assembly and provenance, leave transformations alone. |

## §3 Definitions and conventions in force

- `STANDING.md` §§3–4, `AGENTS.md` “Derived Values”, `data_info.yml`
  “plot_labor” and `countries/Niger/_/data_scheme.yml:687–734`.
- `countries/Niger/_/CONTENTS.org` sections #679, #2013, #2249, #2142,
  and repo ledgers `2249-niger-2014-2a-repeated-labour.md` §§3–6,
  `sweep-nigeria-niger-20261220.md`, `sweep-plot-labor-keys-20261221.md` §15
  and `2256-plot-labor-gate-zero.md` §4. The audit's “served
  =plot_labor= remains unchanged” predates the explicit ruling.
- Raw household identity includes `EXTENSION`. The PH parcel is
  `AS02AQ01_AS02AQ03`. `AS02AQA` identifies the household's entry line.
  It does not establish how work was allocated among crops.
- #2249, comment 8243792949 and coordinator clarification, 2026-12-31.
  Average family 28–33B line sums, mutual aid 34B–D and hired 35B–D
  separately. Hired 35E takes its own nonmissing mean including reported
  zero. No gate imputes pay. Keep 34E and 42E outlays out of Wage.

## §4 Invariants and assumptions

- The original private verification found 5,139 PH lines, 4,632 parcel keys, 405
  repeated keys and 912 lines on them. Household orders are unique, the
  repeated headers agree, and PP keys are unique. Independent sums match
  the original 15,935 served rows in aggregate at 417,944 days and
  38,355,100 FCFA. Mixed gate-zero and positive siblings occur. Day and
  pay denominators differ. Guard the evidence and traceability.
- Clean each cell before computing a line sum. Rule (c) gives No over
  blank days a zero. Recorded days win, a No beside a positive retains
  the overruled key, and an unknown contributes nothing. Preserve the
  existing gate-only vs recorded origin after combining passages.
- Use the mean of all valid line totals, including ties. Mark 2+ valid
  contributions to either ruled endpoint even when the result is zero.
  Keep single reports, missing groups, plot IDs and the other waves intact.
- No acquisition, generic policy or crosswalk changes. Compare Niger
  country, wave and actual script keys before and after. Use private
  held checks on fixtures and tests per repo ledger `2810-held-test-failures.md`.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Household identity | Reuse the #679 projection in `_parcels` | Project the same three labelled values for PP, PH and the registered input reader. Retain the static check and test different components and missing columns on both visits. |
| PP, 36–43, origins | Reuse | Existing sentinels, gates and final within-source addition apply unchanged. |
| PH pre-harvest totals | New wave-local registered reduction | The shared finisher only adds. The diagnostic models alternatives and must remain independent. Split the family line before averaging. |
| Traceability | Extend through a scoped inputs reader | The existing #2142 reader supplies gates and day cells but omits order. Preserve field, parcel and original orders at input grain. |
| Checks | Extend #2013, #2142 and #2256, add #2249 | Require comparisons with and without repeats and reconcile directly with both source files. |

## §6 Open questions for the human

The maintainer left hired harvest 2A.43 open. Keep its sum and the other
harvest components unchanged pending a separate ruling. #2256's cross-wave
gate policy remains open. The coordinator confirmed the wage denominator
and companion stamping, including repeated gate zeros, on 2026-12-31.

---
### Phase 3 — original verification before revision 2

The previous owner verified implementation `3c2c41331` against `a09e8c22f`.

- `_parcels`, `inputs_preharvest` — OK (anchored on §§2–4).
  Reuse `niger.i`, `format_id` and the registry panel walk. Require complete
  integer headers, valid EXTENSION, unique household orders and agreement
  across pages. Each of 5,139 orders joined back to its original answers
  and expected linked parcel, including orders with no contribution.
- `_rows`, `derive_preharvest`, `_build` — OK (anchored on §§2–5).
  Reuse the Niger cleaners, `member_day_sum`, rule (c), line origins and
  the common finisher. Split the family questions before averaging.
  Independent survey-column sums and means reproduce the two endpoints
  and all changes. First visit and harvest stay additive, including
  2A.43 at 5,335 days and 7,180,403 FCFA.
- `Niger::plot_labor::preharvest-parcel-mean` — OK (anchored on §§3–5).
  Registered on the wave script, importable without a build. Union the
  key after collapse on 1,137 rows. Neither the 15,935 target keys nor
  missingness moved. Days changed on 526 rows, pay on 77. The new wave
  totals are 393,348⅔ days and 36,439,605⅔ FCFA. The earlier audit's
  percentages measure the share on repeated parcels, including PP.
  The stage rule lowers full-wave days by 5.88% and pay by 4.99%.
- `_run_script`, `_ph_blocks`, #2249 controls and #2718 pins — OK (anchored
  on §§2, 4–5). The same invented producer run covers the split family
  blocks, ties, blanks, disagreement, mixed gates and wage-only reports.
  The original diagnostic stays independent. Raw, Wave, Country and
  Niger-only Feature comparisons pass, including all four waves and both
  currency modes. The 53,041-row Country and Feature results agree.
- `_niger_preharvest`, `_expected`, `audit_niger_ecvma_wave` and census pins
  — OK (anchored on §§2, 4–5). #2142 subtracts the sowing excess from its
  own historical sums and checks the full key union. #2256 counts the
  gate token alongside the new key. All six ECVMA source/wave counts and
  conservation checks hold. The 2014–15 means and family median move.
  No change to gate policy.
- Verification on the prepared private L1 used one worker, 37 data-free
  checks including #1966, 17 protected held checks, and the three new
  held checks again under `LSMS_NO_CACHE=1`. The strict API audit passed.
  Before/after Niger fingerprints moved on 33/33 Country method names
  (28/28 explicit scheme entries), 33/132 wave inputs and 7/29 script
  stamps. Wave and stamp changes are confined to 2014–15. The wave
  hash includes every Python file in that wave's `_/`. These are
  fingerprint comparisons, with no corpus-wide extrapolation.

### Phase 3 — revision 2

Implementation `a14289b10` on `fbc265d46`. The verification here uses
invented passages and repository metadata only. The held results above
belong to the earlier verification. Recheck the release on the new head
before merging.

- OK (§§1–3, §5). Reproduced the #679 static failure on the original
  candidate. The original candidate passed a three-column frame to
  `niger.i`, but the projection did not satisfy the existing script
  check. `_parcels` again spells out all three values and labels. The
  existing check passes unchanged. Invented PP and PH orders distinguish
  neighbours differing in one component, including all three extensions.
  Dropping any one of the three columns on either passage is refused.
- OK (§§3–4, §6). The earlier “sibling lines answer No” description
  was too strong. The #2718 counts establish that some positive 2A.43 lines
  have no positive sibling. Independent review found both blank and No
  sibling gates. The note now distinguishes that observation from the
  unresolved allocation. No harvest rule changed.
- OK (§§2–5). A separate scalar comparison using 1,440 invented first-visit
  reports and 4,945 shuffled second-visit orders reproduced the 4,314
  served keys, both measures (absolute tolerance 1e-10), missingness and
  the exact sets of origin tokens. This included ties, pay-only reports,
  mixed gates, sentinels and deliberately varied household components.
- OK (§§2, 4–5). `private_section2a_check` combines the #2817 guard with
  synchronous Python stream redirection. The two module fixtures and
  twelve comparisons failed safely on invented reader errors or a key
  mismatch. Both stream markers leaked before redirection. Afterwards,
  ordinary and long tracebacks with locals and JUnit logging contained
  no markers. This covers synchronous Python output, warnings and logs.
  It makes no claim about writes to raw file descriptors or child processes.
  Removed sample keys and answers from #2142's failure messages.
- OK (§§2, 4–5). The focused offline suite passed 61 checks, including
  #679, #1288, #1966, #2013, #2142, #2249, #2256 and #2817 controls.
  The strict API audit passed. Against `fbc265d46`, 33 of 33 Niger
  Country hashes, 33 of 132 wave hashes and 7 of 29 script stamps move.
  All affected waves and stamps are 2014–15. No cache files were cleared.
