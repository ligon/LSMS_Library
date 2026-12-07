# Prior-art ledger - #1724 Malawi 2024-25 perennial P/Q reconstruction

Inherits [STANDING.md](STANDING.md) and the related
[rainy-course ledger](1724-malawi-modern-rainy-crop.md). Search tier: pinned
Git and ripgrep, current GitHub issue and comments, and public producer
DDI metadata. Exact development base:
`1123ff278a988a77447e02d8a1921cec8a3b6e23`. No raw-object access, package
imports, tests, or implementation in this grounding pass.

## 1. Task on the ruled scope

Add the 2024-25 perennial Module P harvest and Module Q sales, preserving
the landed IHS6/IHPS rainy G/I path. The [December 1 ruling](https://github.com/ligon/LSMS_Library/issues/1724#issuecomment-7324969765)
selects P/Q, leaves dry season unserved and leaves the historical single-text
rule unchanged. The [December 2 ruling](https://github.com/ligon/LSMS_Library/issues/1724#issuecomment-7357378634)
allows Q attachment through the older `sale-basis-unknown-wildcard` rung and
P/Q's own exact unit specify-text recovery. The private branch named in that
comment is unavailable in the inspected local/GitHub/shared refs and the
maintainer could not supply it. Reconstruct on this base; do not credit that
candidate's private validation. The published 1,479 single-P-plot / 106
multiple-P-plot / 48 no-P-plot out of 1,633 Q sales is a historical
candidate comparison, not a target for the actual wildcard count.
The [other issue comment](https://github.com/ligon/LSMS_Library/issues/1724#issuecomment-7353157248)
separates unresolved #1228 crop texts; none authorizes a modern crop recode
from text or a modern G/D identity join.

## 2. Existing machinery and regression anchors

| Code at the pin | Decision and tests |
|---|---|
| `Malawi/2024-25/_/crop_production.py:31,42,103`, `Malawi/_/malawi.py:6056-6090` | Reuse the actual covers, verified refresh bridge, IHS6 prefix and whole-record IHPS exclusion before reshaping. Keep latent IHS6 missing answers rather than fill them. `tests/test_gh1724_malawi_modern_crop.py:39-145` and shared cover/sample fixtures. |
| `Malawi/_/malawi.py:1140-1173,1562-1577,1586-1719,1722-1817` | Reuse the tested perennial code normalization, crop and variety maps, `_harvest_block`, `_sale_block`, `_UNIT_TEXT_RECODE` and per-side tally. `tests/test_malawi_unit_text_856.py:86,143,185,209`; perennial code/production_obs claims also checked by `tests/test_gh637a_malawi_native_crop.py`. |
| `Malawi/_/malawi.py:2145-2200,2392,2455,2481-2522,2523,2607-2795` | Reuse consolidated P rows, the single-known-plot, same-unit, one-to-one wildcard and the Farm-level constructor. The R1 different-unit remedy is a separate stage, not the named rung. `tests/test_malawi_sale_basis.py:487,516`, `tests/test_gh1457_malawi_farm_level_sales.py:197,440,478,576`. |
| `Malawi/_/malawi.py:2822-2859,2879,2965,3043-3056,3085`; `Malawi/_/derivations.yml:106-152`; `country.py:3437` | Existing wildcard replay reconstructs the same shaped rows through sanctioned readers and returns original inputs. Extend a 2024-25 P/Q-only replay branch using the same selector/reshape helpers as the producer. Registry currently stops at 2019-20. No new derivation key or change to other historical rules. |
| `Malawi/_/Makefile:71-92`; `Malawi/_/crop_production.py:21-49`; `local_tools.py:3648` | Extend the modern driver's literal source bindings and only its explicit source-prerequisite list. The existing wave and country Make recipes, table declaration and cache mechanisms already exist. `test_gh1724_malawi_modern_crop.py:148-164` exercises sidecar identities and Make declaration. |

## 3. Definitions and source pins

- `Malawi/_/CONTENTS.org:5900-5925` documents two overlapping catalogs,
  unlike the older split waves. Use the IHS6 copy of the 815 shared refresh
  interviews, and only the distinct retained IHPS interviews, whose
  current key is `y5_hhid`, not the retained panel cover's baseline
  `case_id`. This is upstream of `id_walk`; don't add `v` in wave output.
- The dated [country note](../../lsms_library/countries/Malawi/_/CONTENTS.org)
  at 430-451 says "Dry-season and tree harvests and sales are not
  covered" and "Neither D text nor the legacy unit-text recodes are used."
  These are the pinned rainy release and its own G/I intent, not evidence
  against the later, separate P/Q ruling. All 8,786 historical positive I
  rows were Farm-level by design, even for a single G plot. Keep G13
  zeros, blanks and reported harvest-to-date, separate Other slots 48/49
  and reported code-50 Cowpea, no G08 or G/D inference. The older note
  (1808-1810) qualifies "P asks no condition": P has a Fresh/Dry question,
  but not the comparable S/U form. 2024-25 P also contains `ag_p09_1`;
  do not repurpose it as S/U. Keep P's canonical `unknown_condition`,
  Q's own `ag_q02c`, and separate unit and condition fields.
- `data_info.yml:156` defines the Feature grain; Malawi's scheme and
  established wave output promote `u, condition, production_obs` from
  columns. Use P's native `reported:P:<code>` before the P-code alias,
  and Q's `reported:Q:<code>` on a Farm-level row. Existing
  `perennial` flags true for the new rows; no inferred `season`.
- [IHS6 P](https://microdata.worldbank.org/catalog/8507/data-dictionary/F56?file_name=ag_mod_p)
  publishes `case_id, gardenid, plotid, ag_p0c, ag_p09a, ag_p09b,
  ag_p09b_oth`; [IHPS P](https://microdata.worldbank.org/catalog/8520/data-dictionary/F58?file_name=ag_mod_p_24)
  publishes `y5_hhid` and `crop_code` with the P plot and harvest
  fields. [IHS6 Q](https://microdata.worldbank.org/catalog/8507/data-dictionary/F57?file_name=ag_mod_q)
  and [IHPS Q](https://microdata.worldbank.org/catalog/8520/data-dictionary/F60?file_name=ag_mod_q_24)
  publish each side's household identifier, `crop_code` and Q01, Q02a/b,
  Q02b specify, Q02c and Q03, not the P plot key. Do not read Q_1 labour.
  IHS6 public marginals show 14 missing P crop codes and 117 missing Q
  crop codes, not their joint relationship with plot, Sale Yes or amounts.
  The published categories support the existing perennial alias P
  100/21 versus Q 1/18, and P's 1800/1900/2000 tree classes. P's 3/11
  coded units remain legal; the Q list lacks them. Recover code-13 text
  on its own side through the exact measured older helper only.
- `Malawi/2024-25/Documentation/SOURCE.org:5-9,18` pins held IHS6
  8507 v01 and IHPS 8520 v01. The [live 8520 version notes](https://microdata.worldbank.org/catalog/8520/study-description)
  identify v02 and list a change to `hh_mod_s1_24.dta`. This is
  corroborating public metadata, not a held v01 byte or P/Q field audit.
  Do not fetch v02 or use an acquisition to make a source absent on disk
  acceptable. Use the exact declarations below if native evidence is
  separately admitted. The existing two A and four G/I pins are in the
  rainy ledger; no other release or module is in scope.

| New path, relative to `Malawi/2024-25/Data/` | Tracked DVC MD5 | Tracked bytes |
|---|---|---:|
| `Cross_Sectional/ag_mod_p.dta` | 64f16c79b4ea2226f20d57af911302c8 | 5724202 |
| `Cross_Sectional/ag_mod_q.dta` | 6cc32ceadf0a37fa4092f14312f38940 | 4834692 |
| `Panel/ag_mod_p_24.dta` | 8e511065dc1ace67bf3a5807c0d1d85f | 1014205 |
| `Panel/ag_mod_q_24.dta` | 69723012a2c2c78fe6c813771df6603f | 885805 |

## 4. Invariants and minimal implementation recommendation

1. Keep the modern rainy path and I count/identity independent. Pass the
   same verified component ownership contract into P and Q before any
   grouping or diagnostics. Explicitly pass `ag_p0c` (IHS6 P) versus
   `crop_code` (panel P and both Q). Use `_harvest_block(perennial=True)`
   with native garden/plot, P09 quantities/units and exact specify text,
   P condition unset; keep the established P month interpretation if
   carried. Use `_sale_block(perennial=True)` on Q for Sale Yes, own
   units/state, quantities and values, with Q's exact specify text.
2. Do not apply the rainy all-required `_native_key` guard to entire P
   and Q exports. The historical reshapers omit rows without crop identity
   and `_plot_ids` retains a valid-crop harvest under `unknown_plot`
   if source placement is absent. Keep these distinct. Count no-item
   exclusions by source component; stop or isolate and report a nonblank
   P harvest or positive Q report with no defined crop binding, a Q
   positive report with no Sale Yes, or a valid native code that does not
   map. Reject repeated positive Q keys as before. For P, retain every
   admitted reported line as an operand, even when native household,
   plot and crop repeat. `CONTENTS.org` ("native crop codes retained at
   the served grain", GH #637 A) already specifies same-code, same-unit,
   same-condition reported summation and first-nonmissing dates. Reuse
   `_consolidate_harvest`, keeping `reported:P:<original code>` and never
   deduplicating source lines or introducing a row/slot identifier. Verify
   that the output P keys and quantities, including zero and blank masks,
   match the full canonical-key projection, not the raw line count.
   Never combine different plots, codes, recovered units or conditions.
   No inference from crop specify text, blank plot or similar categories
   across G/I, P/Q or releases.
3. Assemble P/Q in a separate call to the shared older logic, then
   append at the existing full observation grain with exact G/I
   subframe conservation. Same-unit, unique compatible P key gets
   existing wildcard on the P observation and consumes the Q sale once.
   Multiple/no/unknown plots or a nonunique pairing never receive an
   allocation. Use the existing Farm-level constructor for a Q sale
   unadmitted by the named rung, preserving Q unit, state and amount masks.
   The wildcard inherits older same-unit and missing-unit behavior;
   verify it on controls, not by equating a missing reported unit with
   recovered mass. Don't enable an additional modern different-unit
   attachment rule by accident: `assemble_crop_production` currently
   invokes R1 `derive_other_unit_sale` after the ladder. The
   modern-only opt-out to the existing shared assembly keeps the historical
   default unchanged. Do not put P/Q through G/I or vice versa.
   Preserve the original Q answer masks for modern attachments: the
   ladder retains its one-to-one `_srow`, so the selected group's existing
   `_quantity_recorded` and `_value_recorded` recover blank amounts after
   decisions without affecting its numeric ranking or tally. Historical
   zero-from-sum behavior and Farm-level masks need no change.
4. Update only the existing wildcard rule's registry wave and source
   scope, and teach its existing replay to load just A/P/Q with these
   same ownership, normalization and raw keys; not P/Q plus G/I.
   Use a shared pure reshape seam for producer and replay; keep explicit
   literal source bindings in the wave script so static data-ref scanning
   and Make see all ten files. Include IHPS/XS source names and own raw
   Q fields/text in replay, matching post-recovery join keys and
   preserving native Q-line multiplicity. Keep P/Q per-side recovery
   counts in modern wave metadata or explicit diagnostics, without
   changing established historical tally semantics or the rainy data
   payload. Update strictly scoped coverage prose/schema comments and
   the wave Make prerequisites only. No change to canonical schema,
   source cover/data, historical scripts, generic cache or release config.

## 5. Acceptance, evidence and staging

- Data-free replay through the existing mocked `get_dataframe` wave
  driver with literal six old plus four new bindings. Surprise fields
  or wrong half fail loudly; include conflicting refresh-copy P/Q
  payloads, retained `y5_hhid` whose baseline `case_id` resembles an
  IHS6 key, explicit P/Q aliases and reserved native codes, P zeros
  and missing amount, absent crop vs a coded row on `unknown_plot`,
  matched/recovered versus unresolved code-13 units, same-unit
  single-plot/multiple/no/unknown and mismatched-unit sale cases, and
  negative Q duplicate/route/no-default-mapping controls. For repeated P
  lines, require one row per exact key, same-unit sums without dropping
  any line, first-nonmissing dates, different-unit/code/plot separation,
  and mixed/all-blank quantity and zero controls. Confirm unique declared
  output keys, exact G/I keys/payload/masks/old order, P/Q
  sold-value and native-unit quantity conservation over admitted answers
  once only, Q amount/unit/condition on fallback, wildcard keys only on
  compatible P rows, no move to or from Module I and no implied season.
- Independently replay registered `Country.derivation_inputs` for
  2024-25 and an older control. Confirm Q raw fields and code-13 text,
  decoded join keys, release component, one native line per admitted
  reported sale and no I or removed refresh copy. Prove Country and
  Feature canonical index/payload on fabricated inputs, and rerun listed
  cover, sale-basis, unit and older preservation tests. Prove all four
  new sidecars wake the modern wave Make rule, not the 2019-20 target;
  compare pinned base/candidate hashes with no real build. Country Make
  inputs may invalidate other tables, as the rainy ledger measured,
  not proof of changes in historical frame values.
- If needed for promotion, obtain a distinct read-only grant for the
  exact ten held A/G/I/P/Q files, checked privately against declared
  MD5/size before decoding under sanctioned readers. First census
  P/Q fields, route/crop/unit controls, duplicates, cover membership and
  attachment decisions, then compare exact base projected G/I, preserve
  historical output and independently replay protected/native/default,
  Make and fresh warm parity. No raw IDs/text in receipts or Git,
  no reacquisition and no shared cache writes. Tests/counts for the
  missing candidate or DDI marginals do not count as this proof.

## 6. Open decisions and held residuals

The latest comment names the wildcard. This candidate does not extend
the separate R1 different-unit attachment to modern P/Q. Any jointly
contradictory missing-identity report requires a separately documented source decision. Dry modules, #1228
historical crop-text cases, modern G/I unit/text and season, plot-feature
effects and IHPS release refresh remain outside this scope.

## 7. Source-free candidate check

The synthetic inputs exercise both current covers, the same-unit
wildcard, the modern amount masks and the native Farm-level fallback.
The phase-1 ledger commit records the grounding before implementation.
Independent synthetic review found that distinct off-map P and Q unit
codes both decoded to null and could spuriously attach. A missing P unit
column also looked like a blank response. The modern source gate now
requires each unit and specify-text header even on an empty/blank module
and rejects a nonblank unit on an admitted row unless the existing
decoder maps it. Valid code 13 remains Other unless its own exact text
recovers a known unit. Driver and registered replay share this gate.
Real blank pairs still attach under the old semantics, which have a
separate historical regression control. None of the amount masks, tally
rules or rainy paths change.

The review's fabricated Q code 21 reuses the older shared alias but is
not evidence that either held Q source admits that code. Its source
admission and native key, should it be observed, remain a separate
held-release question. No Q crop-code policy changes in this revision.

The metadata-only comparison against hosted base `1123ff278a` found
26/26 Malawi country table hashes and 102/102 declared Malawi wave/table
hashes change. The country Makefile and shared Python helper are hashed
as build inputs for Malawi. Sampled Mali and Uganda country and wave
hashes for `crop_production` and `sample` did not move. This measures
invalidation, not changes to unrelated table values.

## 8. Held native review of the original candidate

The independent read-only review of `8a274b4f0947` against the base above
found all 45,191 rainy rows strictly equal before the P path aborted
without writing. Its aggregate-only `review-summary.json` (SHA-256
`d5b7659dfa89b51426742f3cf2074eea9dc1d0ba71c02a5d3c5d0899106de130`)
authenticated ten v01 inputs. In the reviewed population, P repeated 164
cross-sectional and 13 panel household-plot-crop keys with no identical
full rows. Nineteen groups differ in recovered unit, and 237 lines are in
excess of the canonical unit/condition grain. `ag_p0_crops` still ties in
both halves and is not a valid source-line identifier. Four positive Q
sales on single P plots have multiple same-unit raw P lines. These
observations justify checking the existing reported-line consolidation
before the one-to-one rule, not dropping lines or allocating sales.

Only that sanitized receipt was read in the repair. New native P/Q
postconditions and sale conservation, cold/warm Country and Feature, Make
and older native outputs still need independent verification on the
revised exact candidate. No protected data, existing cache, CI,
publication or issue write was used in the repair. Leave #1724 open.

The source-free regression reproduces the old repeat abort. After the
repair, 181 focused tests pass under Python 3.11.6 in `unshare -rn` with
private roots, pinned single-threaded BLAS/build workers and two pytest
workers (`-n 2 --dist=loadfile -m 'not requires_s3'`). The repeated-line
fixture checks full-key amounts, first-nonmissing month, and all-blank,
mixed and zero groups. It checks each replayed Q answer against its one
served attachment and checks fallback on multiple plots or different
original codes sharing a normalized identity. It is not evidence that
both aliases occur in the held P source. Synthetic Country and Feature
tests carry the consolidated value. The exact synthetic rainy projection
and historical 2013-14 Q replay are unchanged. Injected missing P keys,
changed P quantities and a blank turned to zero all fail the modern
projection guard independently of the sale decisions.
