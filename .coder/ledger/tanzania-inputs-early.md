# Tanzania plot inputs from the first four NPS rounds (GH #2097, #2395)

**Search tier used** — ripgrep and Git. Continuation of
`sweep-tanzania-input-payments-short-20261224.md` (Q38a), with
Q38b and the 2026-12-26 decisions for the original releases.

## §1 Task, restated

Cover both seasons in rounds 1–4, including both round-4 samples.
Preserve reported inputs, amounts, source, year, voucher receipt and
the original answers behind each agreed inference. Keep the recent
waves’ observations and corrections intact.

## §2 Existing machinery

| Symbol in Tanzania’s country directory | Reuse | Verification |
|---|---|---|
| `tanzania_nps_plots.SOURCES`, `key_rows`, `read_season_years`, `add_season_year` | Read pinned plot members and carry the original interview and season keys | #449, #2097, #2284 |
| `tanzania_nps_crops.members`, `key_records`, `_token`, `_suffix`, `crop_labels` | Seed observations use the same native ID and release-order suffix as crop harvest rows | #637, #1119 |
| `tanzania._SEED_UNIT_LABELS`, `_unit_preferred_labels` | Keep the purchase unit independent of the quantity used | #637, #1188 |
| `plot_inputs.py` and independent wave leaves | Add the shared four-round leaf to the existing three-folder recipe | #1287, #1831 |
| `tanzania_input_payments.modern_plot_inputs` | Preserve the two recent wave builders, including the twelve reviewed payment changes | #2395 |

## §3 Definitions and conventions

Follow `STANDING.md` §§3–4, `lsms_library/data_info.yml` for
`plot_inputs`, `Tanzania/_/CONTENTS.org` for the original survey
releases and `docs/guide/derivations.md` for the trace. Identify
inputs on the household as interviewed before the panel walk. A
split-off in the UPD can repeat one early interview (#114).
R4 Refresh and Extended have separate members under one wave.

## §4 Invariants and assumptions

Keep all 15,480 recorded seed purchase answers in R1–2, including
the 10,894 No answers. Neither quantity was asked. Distinguish
the two fertilizer slots on the same plot even if their amounts
add on one product row. Receipt of a voucher or certificate has
no payment effect. Keep the short-rains year blank where the
household's reports disagree or no answer exists.

The maintainer's rulings cover 24 specific answers across the
original survey files. Eleven fertilizer amounts are inferred
as grams, seven payments as thousands of shillings, and four
99-shilling payments as missing. Withhold two unconfirmed
fertilizer purchases. Preserve access to the original answers.
There is no general threshold. The three seed payments have
no matching purchase quantity that would verify a price.

## §5 Reuse decisions and evidence

Use the pinned original members and the same release, cover and year
logic as the plot and crop readers. The script names the input files
literally for cache invalidation. The country compiler visits the
shared 2008–15 folder once. The shared script now owns four visits
under #1831, alongside the two recent scripts. Its file digest replaces
the reviewed absence. The Make recipe is unchanged.

Read the original questions by round. In the first two rounds the seed
question asks about type purchased and uses the reverse of the later
improved and traditional codes. Round 3 asks the amount used. Only
round 4 provides a separate quantity and unit bought. For organic
fertilizer keep the 99 R2 Q42 purchase quantities without a unit because
the questionnaire and variable label disagree (#2111). Use both R4
herbicide and pesticide gates despite older 3B labels (#2118).

Keep the established fertilizer product labels and resolve a confirmed
but unnamed product as Other Fertilizer, with a mark. Preserve the
missing type alongside the original answers. The eight explicit Other
reports retain their separate meaning. For early inputs without a
purchase gate, a positive payment or quantity purchased gives True.
An observed zero with no positive answer gives False. Two blanks
stay blank. Paired fertilizer answers combine by nullable OR and
amounts by sum over reported answers only.

The source census found 16,940 positive payments and 7,016 zeros.
After the decisions and 22 matching fertilizer pairs, the first four
rounds serve 43,244 rows, including 16,916 positive payments and
7,012 zeros. Payments total 458,887,345 + 442 × 999 − 396 − 32,000
= 459,296,507 shillings. A separate reconstruction compared every
key and all twelve value columns. All 1,081 positive receipt answers
remain on 1,079 rows, including two mixed pairs. The receipt
questions measure a different event from voucher redemption.

## §6 Open questions for the human

No further judgement was applied. The survey cannot verify the
inferred purchase prices. The quantities used can include inputs
that were not bought. In 2014–15 the existing quantity diagnostic
flags five quantities used and two bought. The reported amounts
remain available. See the country note for the repeated modern
payments, unresolved units, inconsistent year reports and missing
Extended cluster keys.

### Phase 3 — verification

- OK (§§2–4). `_section`, `_round`, `_read`, `build_round_plot_inputs`
  and the two compilers use the shared cover, crop occurrence suffix,
  year and sample identities. For short rains, the years agree on
  2,829 interviews shared with crops and 2,897 shared with plots.
  All 226 rows missing a cluster belong to 48 Extended households
  missing one in the sample, so strict index checks reject an all-wave
  read. The default path retains those rows.
- OK (§§3–5). `_slot`, `_receipt`, `_combine`, `fertilizer_products`
  and `modern_plot_inputs` preserve the payment questions and units.
  The two recent waves match the prior implementation on keys,
  amounts, existing columns, derivation marks and annual rates.
  The new fields give their original members, leave the year blank
  and mark direct receipt unasked.
- OK (§§3–5). `_decisions`, the four `derive_*` functions, `_original`
  and the six `inputs_*` readers preserve the original fields, even
  when all responses are blank for a question. Release members,
  one-based row positions and digests bind each of the 24 decisions.
  Key matches and source comparisons cover the reported answers.
  The seventh trace reuses the 77 household-year conflicts from #2284.
- OK (§§2–5). The publication, source, payment, unit, occurrence and
  season-year suite passed 511 checks during development. The new file
  took 75.4 and 71.0 seconds in two CI selections, for a rounded mean
  of 73 seconds. All 34 planted faults triggered test failures. Both
  unchanged and comment-only controls passed. The direct checks also
  compared Make and no-cache results for the first round, a mixed
  subset and the full table.

### Installation paths and cache keys

The early producer imports `fertilizer_products`. The build registry
follows this function and includes its referenced constants. Reading
the absolute directory from a module constant put the install location
in all 30 Tanzania table keys. Resolve the same directory at lookup
time. The source files and the product mapping stay the same.
The regression checks the lookup's serialized dependencies for this
path, following `test_no_absolute_path_or_dunder_leak`.
