# Nigeria W4 own-production and gifts/other quantity view (#1840)

## §1 Task, restated

Implement the explicitly opted-in fixed seven-day physical-quantity view
authorized by [the Dec 1 maintainer ruling](https://github.com/ligon/LSMS_Library/issues/1840#issuecomment-7323196548).
Select W4 own production and gifts/other from the native source before
aggregation and disclose incomplete or unavailable operands. Do not change
ordinary mixed-W4 Country refusal, Feature degradation, or the unscaled
purchase transaction and its #881 derivation.

## §2 Existing machinery

Search floor git history, ripgrep and review of actual shipped routes at exact
hosted development `1123ff278a988a77447e02d8a1921cec8a3b6e23`. No matching
landed implementation or linked PR was found with the issue number and
own/gift/source-selected vocabulary. The prior queue had stale decision status.

| Existing site | Contract to reuse or preserve |
| --- | --- |
| `Nigeria/2018-19/_/food_acquired.py:63–96` | The existing PP and PH source/path and code bindings, and the downstream #881 stamp. Do not route the new view through already-canonicalized mixed food. |
| `Nigeria/_/nigeria.py:643`, `:3725`, `:3767` | Reuse quarter-aware food labels, quarter-specific unit labels and existing sized-unit semantics, including recorded vs unknown unit. Do not invent or standardize a new quantity unit. |
| `Nigeria/_/nigeria.py:4448–4615` and `build_transforms.py:144` | Existing full-grain food builder and duplicate collapse. The shared tail requires cash as well as quantity, drops nonpositive-only rows, and does not represent missing operands. Test suitability on the new data path rather than call it without a null/coverage oracle. Do not change its default. |
| `Nigeria/_/CONTENTS.org:107–145`, `Nigeria/_/recall.yml:70–85`, `recall.py:822` | Default mixed W4 is not an admissible temporal normalization. Existing #851 period guards and warnings tested in `tests/test_recall_period.py`; do not exempt the existing table. |
| `Nigeria/2018-19/_/mapping.py`, `Nigeria/_/derivations.yml`, `tests/test_gh881_nigeria_w4_purchase_window.py` | Purchase event quantity/cash/factor are q9/q10 and own purchase factor. Its established identity stamp remains exact. |
| `Nigeria/2018-19/Documentation/SOURCE.org` | Tracked catalog 3557 is GHS-Panel W4 v03, never similarly dated NLSS catalog 3827. NBS v03 and later WB v04 public dictionaries are documentary, not proof of held archive byte equality. |

## §3 Definitions and conventions in force

Inherit `STANDING.md` §§3–4, `CLAUDE.md` and
`lsms_library/data_info.yml`. The v03 released
[PP Section 7B](https://microdata.nigerianstat.gov.ng/index.php/catalog/81/data-dictionary/F14)
and [PH Section 10B](https://microdata.nigerianstat.gov.ng/index.php/catalog/81/data-dictionary/F55?file_name=sect10b_harvestw4)
identify own q6a, and q7a gifts **and other source**, as portions of the
same q2 consumption quantity. Each round has the seven-day item screen q1
and its own q2b native unit, q2c recorded size and q2_cvn Kg/L factor.
The v04 [PP](https://microdata.worldbank.org/catalog/3557/data-dictionary/F14?file_name=sect7b_plantingw4)
and [PH](https://microdata.worldbank.org/catalog/3557/data-dictionary/F55)
dictionaries independently retain these field meanings. They differ in other
fields and should not replace the held objects. The question describes
consumption *from* a source, not acquisition or transfers during seven days.
q5a is consumption from purchases, expressly outside the authorized view,
even though q5a is also in the q2 unit. q8–q10 are neither part of the view nor
a source of replacement value. The quarter, item, unit and source axes are not
interchangeable. Q1 is an item screen, not evidence for per-source asks or
household exposure.

## §4 Invariants and assumptions

- W4 only, separate PP `2018Q3` and PH `2019Q1`; no W1–W3/W5, no
  alternate sector/source, no annualization or inferred weights. `s` uses
  `produced` and `inkind`; the latter is the native combined gifts/other
  answer, not gifts alone. Keep sources distinct through grouping.
- Accept only held-report physical quantities supported by the released
  operands. A genuine recorded zero, inapplicable item screen, blank or
  invalid operand, absent file/field, and unknown unit must not become the
  same state. The analyst must be able to see incompleteness even in a
  partially usable visit. No manufactured physical amounts or currency.
  Do not substitute the last-purchase unit, use consumption total minus
  purchase, drop a missing visit without disclosure, or treat nominal 7 days
  as an exposure denominator.
- Choose exact screened/Q2 handling and zero/missing disclosures against
  separate held-field census. Report any apparent positive q6/q7 despite
  a negative/missing screen rather than silently inventing interpretation.
  A missing optional metric factor cannot erase a usable native amount or
  justify inferring kilograms. If metric data are served, do not label
  partial duplicate contributor sums as totals; document the Kg/L caveat.
- Unavailable required visit/headers must refuse or otherwise disclose
  the missing operand with visit identity, including on warm/assembled
  calls. Provide ordinary API regressions for default quantities, prices,
  expenditures, Country rejection and Feature degradation. Prove q5/q8–q10
  cannot affect the new view by omitting those columns in at least one
  fixture. Do not use only transient DataFrame attrs for required disclosure.
- For source access use the repo-supported runtime loader, literal
  fingerprinted held sources and existing output/cache rules. A separate
  native admission can project just the two own food objects. Do not reuse
  community or purchase data from #1903 and do not export raw rows.

## §5 Reuse decision

A distinct, explicitly invoked W4 quantity view is the initial candidate so
the generic `period=` flag cannot select partial data by accident. Choose a
repo-native serving entry point after checking whether it can stay Nigeria-
scoped without affecting ordinary corpus hashes. Reuse source paths, sourced
labels, sized decoder and sample/key logic as appropriate. Extend the build
step with an explicit source selector ahead of the first grouping. Keep any
native reducer/drop rules anchored to existing grain and survey semantics.
Use canonical duplicate behavior only where it preserves the selected
payload and completeness. New requirement is providing durable per-visit and
per-source incompleteness/error, not rewriting the recall framework. Test
isolated cold/warm, subset or unsupported-wave, missing and duplicate cases
and quantify exact fingerprint reach before proposing integration.

**Unresolved unit provenance.** `country.py:4376` applies the generic
Preferred mapping to bare numeric `u` keys after the wave producer. W4
code 300 is Spoon in PP but has no own PH mapping, so a bare PH fallback
becomes Spoon while still flagged unmapped. Exact invented control found
this on the public route at `40ea44c7`, unlike the held census (zero
unmapped recorded units). Preserve the native operand as a source-qualified
unresolved identity, like the explicit unplaced-code form in
`Burkina_Faso/2021-22/_/mapping.py:478`, not a guessed label or the
blank-unit sentinel. Keep the standard generic mapper, quarter decoder and
metric gate unchanged. Independent recheck uses same numeric code on both
visits, actual public subset and all-wave selection, and persisted status.

## §6 Open questions

No renewed product approval is needed for the ruled W4 view. Still establish
held Q1 and channel coverage and decide their mechanical representation after
the census. Keep structural and unavailable facts explicit. Escalate only if
observed source contradictions make a scientific rule necessary. The UI/API
name and intended supported selection behavior are design details for review.
No other scope or publication is approved by this ledger.

## §7 Census and selected implementation, December 6

The exact two-source projected census (`807a43db9fc8227bb879e05a4dc5565cf52c85b1e0c099ea1e1e3178fecf098d`,
private campaign receipt) established affirmative and negative item-screen populations and both operands separately.
Both channels record a positive amount or a zero on every affirmative row and are blank on every negative row.
There are no nonaffirmative positives, duplicate affirmative raw/canonical keys, or observed own-plus-gifts amounts above Q2.
Unknown factors remain meaningful: 150 PP / 113 PH own-production and 99 PP / 47 PH gifts/other positive quantities have no factor.
No survey row or identifier is in the receipt or fixtures.

The W4 script implements the distinct `food_own_gift_7d` view in Nigeria's existing data scheme rather than changing shared period dispatch.
The pure source projection preserves recorded zeros, retains screened blank/invalid amounts as typed NA with durable statuses, and refuses ambiguous source identity or contradictory positive routing.
It performs no duplicate sum on an uncertain observation and reports a metric quantity only with a usable recorded factor and decoded unit.
Ordinary Country and singleton Feature smoke tests use exactly two invented W4 DVC objects, invented panel JSON and a warm invented all-visit Sample.
The physical W4 builder requires both operands cold, even for a one-quarter selection. The stock Country cluster join still calls all-visit Sample under #1897 and was not exercised on held inputs.
The source-free verification passed 106 tests, with the two held-source #881 tests deselected.

Before final freeze, the projected CSV reader was made to check original selected header names before pandas can mangle duplicates.
It consumes the header on the existing stream and projects only selected positions. Missing and duplicate PH operands both make a cold ordinary PP-only call fail with its PH field and publish no partial cache.
The final header-strengthened fixtures and default regressions pass 107 tests, with two held-source tests deselected.

## §8 Installed Wave Make route, December 6

The independently admitted cold Wave control stopped at the shipped Makefile
on `d5ab4a398` before the producer ran. The original invented fixture
omitted the Makefile and therefore exercised a direct-script fallback not
available on that installed route. The exact old shipped Makefile reproduces
`No rule to make target ../2018-19/_/food_own_gift_7d.parquet` with invented
operands and no published view parquet.

Reuse Nigeria's managed-output plus legacy-target-alias Make convention.
The exact W4 rule serves the shared physical 2018-19 output for both logical
visits under the configured data root. It does not add a default, `var/`,
W3 or W5 target. The source selector, source-qualified units, disclosure,
and shared cache and recall machinery are unchanged. With the shipped
Makefile copied into the fixture, the focused suite passes 109 tests, with
only the two held-source tests deselected. The direct Wave test covers
cold PP and a fresh PH process after detaching invented L1. The ordinary
Country and Feature tests use an invented all-visit Sample.
