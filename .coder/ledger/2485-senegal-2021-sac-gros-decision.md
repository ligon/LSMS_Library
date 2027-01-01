# Prior-Art Ledger — #2485 Senegal 2021–22 16B unit decision

**Search tier used** — ripgrep and git history, starting at `56b85bb06`.
This follows the read-only `2485-senegal-2021-sac-gros-audit.md` and
`sweep-ehcvm-sack-units-20261224.md` ledgers.

## §1 Task, restated

Implement the 2026-12-31 maintainer decision on #2485. In Senegal 2021–22
`plot_inputs`, register a change of the use unit to kilograms for the
`likely_kilograms` class and a separate flag for the unresolved sack-priced
mineral purchases. Keep every original answer available. Leave all quantities,
cash, unresolved use units and the earlier round alone.

## §2 Existing machinery

Paths relative to `lsms_library/`, country paths under `countries/Senegal/`.

| Symbol | Source | Role | Tests | Decision |
|---|---|---|---|---|
| `classify_sac_gros_lines`, `find_sack_priced_mineral_purchases` | `_senegal_2021_sac_gros_audit.py:357,254` | Audited evidence tiers and inclusive purchase threshold | #2485 | Reuse on original decoded 16B and 16A |
| `s16b_rows`, `s16b_plot_inputs` | `_/s16b_2021.py:89,125` | Full transport and guarded applied projection | #1483, #1737 | Retain these boundaries |
| `build` | `2021-22/_/plot_inputs.py:19` | Reads both files and maps three unit roles | #1483, #1737 | Extend after prior corrections |
| `correct_s16b`, `stamp_s16b`, `inputs_for` | `s16b_corrections.py:320,371,446` | Reviewed decisions, restoration of original answers and raw input replay | #2214 | Reuse, follow native replay |
| `derive_unknown_manure_total` | `ehcvm.py:2264`, `_/derivations.yml:475` | Protects an unknown amount under corralling | #2343 | Preserve |
| `union_keys`, `call_inputs` | `derivations.py:201,772` | Combines evidence and delivers original inputs | derivation tests | Reuse |
| `framework_imports_fingerprint` | `_build_registry.py:852` | Includes a script's imported helper closure | #2485 | Verify the specific frame helpers now participate |
| `seed_kg`, `nitrogen_kg` | `transformations.py:9851,9597` | Physical totals and omission diagnostics | #2485 | Verify unchanged logic on the revised units |

## §3 Definitions and conventions in force

- See `STANDING.md` §§3–4, `CLAUDE.md`, `data_info.yml` and the country
  `_/data_scheme.yml` plot_inputs entry. The household key includes the use
  unit. Country adds sample cluster and applies the household ID walk.
- See `_/CONTENTS.org` under #1483, #1737, #2214, #2343 and the 2026-12-30
  #2485 audit. Code 2 is Sac Gros on the released use card and Kilogramme
  on the purchase and gift cards. The two field periods offer independent
  corroboration. The classifier omits the field period.
- “Awaiting maintainer ruling under GH #2485 item 4 before changing any
  served unit” records the previous state. The 2026-12-31 issue comment
  authorizes the two registered decisions. The earlier #1500 refusal is
  superseded by “retains *all* rows, payload and order” for the food hook.

## §4 Invariants and assumptions

- Classify all 5,452 positive applied use-code-2 lines before #2214. Match
  by `(grappe, menage, s16bq01)`, validate coverage, reject collisions and
  preserve the prior #2214 and #2343 decisions and provenance.
- Of 4,627 likely kilograms, two already have a kilogram correction. Keep
  both histories. Preserve the 199 likely sacks and 626 ambiguous uses, as
  well as missing quantities. The independent purchase screen includes the
  exact threshold and excludes the six prior purchase corrections.
- Keep the typed transport and the separate purchase and gift vocabularies
  intact. Registry replay must supply original answers at joinable keys under
  the same classification. No pricing, guessed sack capacity or new mass.
- The pre-ruling audit's zero-cache-change constraint belonged to the
  diagnostic stage. A changed production unit must invalidate old builds.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Class and purchase evidence | Reuse both exact classifiers | The ruling fixes their definitions and release membership |
| Served unit and purchase flag | Extend the 2021–22 adapter and registry | No existing registration covers this decision |
| Diagnostic comparisons | Preserve historical and current meanings explicitly | A counterfactual starting from an already corrected frame cannot measure the original shortfall |

## §6 Open questions for the human

None for this scope. The ruling leaves possible sacks and ambiguous units as
recorded. A price inconsistency alone cannot identify a mass.

### Phase 3 — verification

The Senegal checks found 9,368 distinct 2021–22 returned rows and no
coalescing keys. The 4,627 audited decisions and 16 unresolved purchases
join one for one by the native composite key to the served rows and by
served household key to their registered inputs. Prior keys remain, so the
net change in use labels is 4,625. The release check binds the classes and
purchase decisions to their source positions and native keys in one digest.
A different membership with the same class counts requires review.

The current totals are 300,673.39 kg seed and 55,094.84 kg nitrogen. (Nitrogen is 63,464.84 kg since the second ruling, below.)
The prior-unit counterfactual still gives 29,202.51 and 1,033.21 kg.
Returning only the two new fields, two new keys and the changed use unit
to the former layout recovers the previous full-row and key digest of
each wave. The two decisions leave all 4,266 payments totalling CFA
173,717,070 intact. Country and Feature agree on both waves and both
wave orders. Perturbing either frame classifier in the fingerprint changes
the wave and country hashes. Perturbing the diagnostic runner moves neither.

The synthetic checks cover the inclusive price boundary, overlap with prior
corrections, drift, incomplete keys and collisions. The #1500 check removes
only the two exact new YAML declarations and their comment before applying
its original byte pins. The #1483 driver check requires the new decision
step on the original frames. Its application is separately checked under
#2485. The #1737 script test uses an invented all-zero decision vector.
Held checks were scoped to Senegal. The earlier nine-release comparison
was outside this verification.

### Follow-up after the combined review

The review identified a cache dependency in the price calculation.
The classifier and purchase flag share the per-input median. The build
registry follows names loaded by executable code. A constant used only
in a default argument escapes this search. Read the existing observation
minimum in the median calculation, retain the explicit override and
test the wave and country keys with the minimum changed in memory.

The area denominator predates the public area screen. Keep the
approved calculation and name the difference. An input-level lookup
returns the selected evidence. Replaying its price comparison needs
all eligible purchases in the wave. Use the #2810 guard for Python
logging as well as exception protection. Retain the wave checks for
NullReadWarning. #2804 and #2816 precede this combined review.

The old minimum left both keys unchanged in the mutation control.
With the body reference, both keys change, a five-purchase slot
falls back under a raised minimum and an explicit override restores
its own price. The focused selection passed 54 tests with 15
source-gated skips.

### Replaying decisions from the public inputs

A review of the registered keys found that recomputing the medians
from the selected purchases alone changes decisions. The existing
`derivation_inputs` contract returns one row per affected line. Keep
that join. Document the full-wave `plot_inputs` call in each rule and
verify the two calls together. The public table transports the original
decoded 16B columns. Recover the #2214 row positions from its earlier
derivation keys on this slice. The selected 16A tuples suffice to check
the selected uses. The existing complete-source check remains necessary
for all other uses. No production calculation or schema changes.

## Second ruling, 2026-12-31: mineral fertiliser sacks at a stated 50 kg

"No pricing, guessed sack capacity or new mass" above was the first ruling.
The maintainer then ruled (GH #2485, same day) that a genuine large sack of
mineral fertiliser is given a stated weight of 50 kg, labelled as derived:
the 129 mineral `likely_sacks` of 2021-22 and the 632 plain `Sac` mineral
lines of 2018-19. Served as `u = 'Sac (50 kg)'` with the recorded sack count
under `Senegal::plot_inputs::fertiliser-sack-stated-50kg`. Seed, organic and
phytosanitary sacks, `Sac moyen` and the ambiguous lines keep no weight. The
classifier and its digest are unchanged. Measurements:
`Senegal/_/CONTENTS.org`, "A sack of mineral fertiliser is 50 kg".

### Guard for probable kilograms (ruling of 2026-12-31, "Accepted")

Three stated sacks of mineral fertiliser look like kilograms (2018-19 486004;
2021-22 468011, 470012). They are left unstated and unweighted under
`Senegal::plot_inputs::fertiliser-sack-probable-kilograms`. Reused, not
rebuilt: the classifier's sack-price screen (`SACK_PRICE_MEDIAN_MULTIPLE`,
`SACK_PRICE_MIN_FCFA`, `MIN_PER_INPUT_PRICE_OBS`) for the purchase rule in
2018-19, and its `vote_acq`, `rate_50kg_ha` and `RATE_UPPER_KG_HA` for the
rate rule in 2021-22. The guard sits after the class digest, which is
unchanged. The two rules select exactly the three ruled lines; no threshold
was fitted. The rate rule is not applied to 2018-19 (5 further lines there,
727.5 kg N, are not ruled). Nitrogen: 122,740.49 -> 121,590.49 kg (2018-19),
63,464.84 -> 61,464.84 kg (2021-22).

### The other input sacks (ruling of 2026-12-31)

Medium (50 kg) and small (25 kg) sacks of mineral fertiliser; seed on use
code 2 decided by Section 16C (kilograms, or sacks weighed by 16C), then by
planted area; groundnut seed likely sacks at the mean of two estimates,
78 kg. Seven registry keys in `Senegal/_/derivations.yml`, one per path.

Reused: the #2485 classifier's frame (`classification`, `input_group`,
record positions) and the large-sack mechanism (weight in the `u` label,
`_with_key`, `u_native`). `transformations._parse_explicit_metric` already
reads `Sac (N kg)`; `transformations.py` is not edited. New in
`_/s16b_2021.py`: `seed_evidence_16c`, `classify_seed_sack_lines`,
`_input_sack_decisions` (own digest, the classifier's is unchanged) and one
`derive_*` per key.

Definitions in force that this sits against, stated: the classifier does not
use `vague`; the medium and small sack rules do, because codes 3 and 4 are
sacks only on the ten-unit card of round 2. The study's 16B-to-16C crop map
matched by name fragments; the map here is one code to one crop, which
confirms the study's counts (356 kg, 39 sacks of the ambiguous lines); the
verdicts differ on two lines (335003, 511011).

2021-22 totals: nitrogen 61,464.84 -> 88,040.34 kg; seed 300,673.39 ->
322,069.90 kg. Measurements: `Senegal/_/CONTENTS.org`, "The other input
sacks of 2021-22".

### Rulings of 2027-01-01 (after the review)

(1) The guard covers the card's medium and small sacks: `card_sack_doubt`
reuses `kilogram_priced_equal_purchase` and the classifier's
`RATE_UPPER_KG_HA` / `compute_farm_area_ha`; 188001 and 192011 are unstated.
(2) Groundnut: 16C first; 78 kg only where 16C has no kilograms (1 line).
(3) `classify_seed_card_sacks` weighs round-2 seed on `Sac moyen` /
`Sac Petit` by 16C (sack band only). A kilogram line keeps the 16B number.
16C kilograms outside both bands decide nothing, and the planted-area test
is then not asked (a reading of the ruling, stated in CONTENTS with the
one-line alternative). Two flag keys, which change nothing served:
`seed-16c-kilograms-above-rate-ceiling` (reuses the classifier's
`_seed_rate_ceiling`) and `seed-16c-fits-neither-reading`. Ten #2485 sack
keys in all. Site Q's report on 404014 is gone and is not restored: that
would need a change to the shared screen; the neither flag marks the line.

2021-22 totals: nitrogen 87,140.34 kg; seed 331,869.97 kg. Measurements:
`Senegal/_/CONTENTS.org`, "Input sacks: the rulings of 2027-01-01".
