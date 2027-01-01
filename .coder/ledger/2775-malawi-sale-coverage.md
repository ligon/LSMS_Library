# Prior-art ledger for #2775, Malawi sale coverage

**Search tier used** — ripgrep and Git history at
`4790785935d3e3d49409c40fa5fba3d38d57fcf1`. This inherits
`STANDING.md`, `CLAUDE.md` and `lsms_library/data_info.yml`.

## §1 Task, restated

Keep the reported pieces of a sale identifiable through both reductions
in Malawi `crop_production`. Distinguish an unanswered amount from a
recorded zero and distinguish the two answer sets when a household reports
more than one line. Preserve quantities, receipts, units, states, attachment
and provenance on valid records. Check that price decisions have evidence
for the ratio. Shared price-fit changes require separate coordination.

## §2 Existing machinery

The paths below use `M` for `lsms_library/countries/Malawi`.

| Symbol | File at the starting commit | Prior checks and use |
| --- | --- | --- |
| `drop_repeated_records` | `M/_/malawi.py` line 2870 | Keep #637 full-record deduplication before the 2010–11 projection. See `test_gh637a_malawi_native_crop.py`. |
| `_sale_block` | same file, line 2246 | Extend this first sum. It already reads the sale’s unit, text and state. Its two presence flags lose which answers travel together. |
| `_attach_sales` and `derive_sale_basis` | lines 2676 and 2550 | Extend evidence through the second sum and use it before constructing price references and candidate prices. Reuse the ladder and 1:1 test in `test_malawi_sale_basis.py`. |
| `derive_other_unit_sale`, `_farm_level_sales` | lines 3060, 3102 | Keep occupied harvest rows occupied, including a match with blank amounts. Check #1457 sale provenance and the sold unit. |
| `assemble_crop_production`, `attach_sold_kg` | lines 3253, 2006 | Preserve #2457 kg and keys and #637 native coordinates. Use durable columns for diagnostics. |
| `_crop_pieces`, `sale_basis_decisions`, `_inputs_sale_basis` | lines 3707, 3798, 4024 | Replay the same rules. Keep raw I/Q multiplicity and #1457 refusal suffixes. |
| `_crop_2024_perennial_pieces`, `_sales` | line 3687 and `M/2024-25/_/crop_production.py` | #1724 retains only positive, gate-checked sales after removing refreshment overlap. I goes to Farm-level directly. Q uses P’s same-unit ladder. (Before the ruling of 31 December 2026; see the last section.) |
| `_sale_rows`, `_provenance`, `_admission` | `metrology/_fit_sales.py`, `metrology/_fit_food.py` | Shared integration must address training and validation, including explicit overrides. See #2210 and `test_metrology_sales.py`. |
| `_price_implied_offer`, `median_price_valuation`, `gross_crop_revenue` | `lsms_library/transformations.py` | Price evidence and recorded cash serve different purposes. See #1698. |
| `_input_hash`, `_table_cache_hash`, `_join_v_from_sample` | `lsms_library/country.py` | Verify five crop waves and separate sample coverage including the 2004–05 cover. |
| `test_old_helper_and_r1_r3_source_inverse_exact` | `tests/test_gh1190_selected_farm_carrier.py` | Reuse the source comparison against the unchanged historical fixture. Undo only the specific coverage edits before comparing. |

## §3 Definitions and conventions in force

- `STANDING.md` §§3–4 and `lsms_library/data_info.yml`, `Columns.crop_production`,
  particularly `production_obs`, `Quantity_sold`, `Unit_sold`, `Value_sold`.
- `M/_/data_scheme.yml`, `crop_production`, and `M/_/derivations.yml`,
  sale-basis entries and `sale-other-unit-single-row`.
- `M/_/CONTENTS.org`, sale-basis ladder, 2010–11 exact repeats, Farm-level,
  2026-11-10 sole-row other-unit ruling, 2024–25 rainy and perennial
  decisions, and 2026-12-21 missing-code ruling. The #1228 cowpea TODO
  and the #116 unit TODOs remain outside this issue.
- Prior ledgers `637-malawi-tail`, `637a-malawi-native-crop`,
  `malawi-sale-basis-pr`, `1457-malawi-r3-provenance`,
  `1724-malawi-modern-rainy-crop`, `1724-malawi-2024-perennial-reconstruction`
  and `2457-malawi-crop-other-unit`.

## §4 Invariants and evidence

1. Reduce within household, normalized native crop, sale unit and sale state,
   keeping missing keys as the current producer does. Align quantity, receipt
   and gate on the **same input position** before summing. Marginal counts
   cannot prove a pair. Keep the separate harvest and sale units and states.
2. Preserve the existing crop-key exclusions, recurring record rule, modern
   arm selection, masks in `missing_codes.yml`, and the reviewed #1702 and
   #2161 receipt answers. This issue grants no new missing-code interpretation.
3. A sale on several plots remains a single Farm-level record. Keep #1457’s
   sole-row other-unit rule, fallback, production suffix and refusal replay.
   The #1724 P/Q wildcard replay is separate from the four earlier waves.
4. At the starting commit an independent package-reader census covered all
   16 I/Q files. It found 162,504 source lines. Existing rules admitted 124,365
   to 124,004 module groups. There were 38,987 positive groups. The second
   grouping did not combine different module groups in these releases.
   One-sided positive answers, positive amounts without an affirmative gate,
   blank answers on matching keys and recorded zeros occur. The two multi-line
   counterexamples in #2775 require synthetic controls.
5. `CONTENTS.org` records “a harvest row keeps as it always did” about a
   zero from a blank sum. The historical wave builders do serve a blank
   receipt that way. A matched blank group need not mean the household
   answered No. The phrase `it is the survey's "did not sell"` in the
   derivation preamble cannot describe every such group. Preserve the dated
   history and record the resolution alongside it.

## §5 Reuse decision

Extend the two existing group operations with additive joint answer counts.
Compute the public diagnostic from that evidence and carry it through the
same one-to-one match, other-unit placement and Farm-level construction.
Keep the existing price ladder, native crop keys, reported-amount accessors,
unit-text weights and source dictionaries. Synthetic tests must include both
module and cross-piece reductions, absent inputs, zeros, genuine non-sales,
gate conflicts, incompatible bases, and two-sided and disjoint partial data.

## §6 Open questions for the human

The 31 December 2026 ruling retains the reported amounts. Supply 0/0
only when every gate answers No and neither amount was recorded. Show
both `Sale_gate` and `Sale_coverage`. Pricing requires an affirmative
answer and complete paired support with positive totals. Training and
validation in the shared code are the coordinated integration work.

### Phase 3 — verification

- `_sale_line_counts`, `_group_sales`, `_sale_pieces` and `_sale_block`
  — OK (§§4–6). Reconciled 16 released modules after their existing
  admission steps. An independent synthetic interpreter checked 1,458
  reductions, including splits of the same two-line group. Another
  98,415 checks varied three-line order, grouping and direct inputs.
  A pre-grouped summary inconsistent with a single line needs joint
  counts. Two nonmissing totals alone would otherwise imply a pair.
- `_sale_log_price` and `_attach_sales` — OK (§§4–6). The affirmative
  and complete requirement applies both to agreeing reference prices and
  to conflicting-basis decisions. Older pre-shaped input without gate
  evidence never supplies a price. The test includes read-only boolean
  masks, missing fields and nonfinite amounts. Only the early reference
  pools changed.
- `derive_other_unit_sale`, `_farm_level_sales`, `assemble_crop_production`
  and `sale_basis_decisions` — OK (§§2,4–6). Markers stay on the report.
  A matched blank still occupies the slot. All 197,008 released records,
  keys, reported amounts, weights, placement and provenance were checked
  against the prior version.
- Country scheme, registry and notes — OK (§§3–6). The two dedicated
  indicators distinguish a supplied zero pair from a recorded one, per
  `AGENTS.md` “Derived Values”. There is no additional row key.
  The seven price-dependent registry descriptions explain the new
  evidence requirement, including when only the reference needs a price.
- #1190 source comparison — OK (§§2,4–6). Require the literal sale key
  and counters, the new function signatures, the two sum calls, price
  checks, indicators and sale-slot check. Keep the pre-existing fixture
  digest and whole-tree comparison. Negative controls perturbed only
  in-memory source and all 16 mutations failed the comparison.
- Make and default reads, warm country reads, reordered subsets, Feature,
  sample joins and exactly one ID walk from raw to served keys
  reconciled across all five waves. The ordinary
  `map_index` handling of missing harvest units applies after index
  promotion (#1234). The Malawi module and scheme move country-wide
  cache fingerprints.

### 31 December follow-up on matched positive pairs

At `ab7a5e14b4866104458c6ec608292d45e73cb77f` the counter
`_sale_both` proves presence alone. Two invented Yes lines with a
positive amount opposite a recorded zero on each side yielded a price
after either grouping, even beside a third genuine pair. The statement
in `CONTENTS.org` that every line recording both amounts is complete
needs a qualification for pricing.

Reuse `_sale_line_counts` and `_group_sales` to count mismatched pairs
before either sum. For wholly recorded groups distinguish `unmatched`
whenever any line is neither a positive pair nor a double zero. A
recorded 0/0 adds nothing and is complete. Missing pieces keep their
existing coverage distinctions. Keep the gate separate. Preserve known
amounts, including zero, and supply two zeros only for wholly blank,
unanimous No groups. Keep existing admission, placement and #1702.

Use the existing numeric screen in `lsms_library/_sale_evidence.py`
for sale amounts. Refuse malformed supplied amounts with constant
diagnostics before they can count as missing or become synthetic
numbers. A Boolean gate must not look like Yes. Verify direct and
pre-summed pieces, nulls, decimals, reference prices and conflicting
targets. Extend the precise #1190 inverse for the new counter and
readers while retaining its fixture digest and full source comparison.
Review the registry, country note and canonical `Sale_coverage` wording.
Released counts for the new category need a separate replay.

### 2024–25 admission before the common reducer

Synthetic `modern_crop` cases at the same base exposed an earlier
validation step in the 2024–25 I driver (`_sales`) and in
`_crop_2024_perennial_sales` for Q. In both, the numeric conversion
error included a supplied malformed count, bill or gate. A Boolean
True also passed the required Yes screen. Reuse the sale amount
reader before the positive-row filter and the real numeric Yes test
after it. Preserve the #1724 key checks, existing constant messages
for nonaffirmative sales and the different I and Q placements. The
2024–25 `crop_production` script is outside #1831’s enrolled leaves.
No new hash exemption or Make change is needed.

### Preserve input types across pieces

A Boolean amount in one invented direct piece became numeric when
`assemble_crop_production` concatenated it with a separate ordinary
integer or floating column before checking the values. The nullable
numeric controls stayed mixed objects and were rejected as intended.
Normalize each piece through `_sale_pieces` before concatenating their
counts. Preserve the second sum, units and placement. Test both
amounts and both ordinary numeric column types.

### Rebuild cost

Of 640 country-table hashes, 71 move: Malawi's 34 and Ethiopia's 37.
Ethiopia rebuilds although its output is not expected to change; the
likely route is `ethiopia.py` importing `harvest_kg_factors`, which was
not traced. Land the shared evidence rule and the Malawi columns
together. That costs one rebuild, and the shared rule alone would leave
Malawi with no price donors.

### Test failures stay readable

The source-backed checks no longer replace a failure with a fixed
message. They skip only when a source file is absent, so a failed build
is a failure.

### 2024–25 explicit No answers (ruling of 31 December 2026)

Reuse `_attach_sales` and `_group_sales` unchanged. Only admission moves:
`_crop_2024_positive_sales` becomes `_crop_2024_reported_sales`, which also
keeps gate code 2. The Q pieces already go through the ladder. For I, the
driver splits the grouped sales: No goes to `assemble_crop_production` with
G and the positive sales keep the #1724 Farm-level route.

- The convention is narrow. The ladder joins on the unit and a No has none,
  so only a harvest row without a unit can match. This gives 3,301 rows of
  31,673. Before #824 (`85947ff52`) the four earlier waves showed a zero on
  every single-plot row; that commit removed 62,550 of them unannounced
  (both versions built and counted). Going wider again is the maintainer's
  decision.
- Only code 2 is admitted. A blank gate and a Yes without amounts are left
  out, so `Sale_gate` is missing there. Earlier waves serve `unknown` or
  `yes` on the 5 such rows that would match.
- The raw recount used `pandas.read_stata` on the released files. The served
  count equals the raw count row by row in both modules.
- Mutations: the new tests fail on `d885ae678` (5 of 9) and when a blank
  counts as a No (3 of 9). Losing the panel households' No answers fails
  `test_a_panel_households_no_is_served`, which needs no survey files. The #1190 source comparison lists the renamed
  helper.

### A No on every harvest row, all waves (second ruling of 31 December 2026)

`_serve_no_sales` runs in `assemble_crop_production` after the ladder, the
other-unit rule, the Farm-level rows and the code-49 reset. It fills only rows
without a report, so those steps and their tallies are unchanged.

- Group the line counts of `_sale_pieces` by household, crop code and module.
  All lines must be No and blank. The older `_group_sales` key includes the
  unit and state, so it cannot see a Yes in another unit.
- Join on `perennial` too. Sugar cane is code 39 in both modules.
- No `Derivation` key, no unit. `Sale_gate = no` with `Sale_coverage = blank`
  already discloses the inferred zeros, and two carriers must not mark one fact.
- Rows with a No go from 9,005 to 131,062. The total equals the raw recount
  in each wave (24,742 / 9,421 / 27,772 / 37,454 / 31,673).
- The 2024-25 driver drops blank lines and Yes lines without amounts before
  this step. A No beside such a line would pass there. It cannot happen in
  the release: no household-crop repeats in I or Q (asserted by
  `test_every_released_no_and_every_blank`).
- `crop_expenditures`, `crop_disposition` and `crop_valuation` do not cover Malawi.
- Not done: a household-season flag beside `gross_crop_revenue` for the
  unserved dry season. It needs Modules M and O.
