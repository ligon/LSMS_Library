# Niger 2014–15 second market visit (#2335)

**Search tier used** — ripgrep and Git on #2525 at 330fcdbc0. See also
2335-niger-community-price-units.md and the ruling of 27 December 2026.

## §1 Task

Keep all 14,033 priced observations in COMPRIXC07P2, including both
questionnaires in one community. Infer grams on the 43 reviewed slots,
retaining original answers. Preserve all 130,457 previously served rows.

## §2 Existing machinery

| Symbol | Source | Use and coverage |
| --- | --- | --- |
| `CS07_TRIPLES`, `_community_price_slots` | `Niger/_/niger.py:3299–3426` | Expand the shared unit and three price/weight pairs with #1088 missing rules. Test with #840 and #1087. |
| `_community_prices_maps`, `_CS07_VARIETY_J` | same, 3209 and 3287 | Product labels, separate rice varieties and the existing unit vocabulary. See #1090. |
| `derive_cs07_first_entry`, `_cs07_source_slots` | same, 3428 and 3478 | Retain #1087 deletion and flags for its original files only. |
| `derive_cs07_inferred_grams`, `inputs_cs07_inferred_grams` | same, 3539–3574 | Extend the same rule, provenance and source access, tested by #1087. |
| `_reviewed_answers_digest` | same, 2094 | Verify the exact approved slots and recorded amounts, independently of order. |
| `_finish_community_prices` | same, 3578 | Preserve index uniqueness, column types and visit, tested by #840. |

## §3 Definitions and conventions in force

See STANDING.md §§3–4, CLAUDE.md, data_info.yml under community_prices and
Niger's CONTENTS for #840, #1087, #1088, #1090, #2161 and #2335. The 2014
first and second price forms share 90 varieties. The second visit uses
upper-case CS07 names. The field's attached labels identify varieties
sold by the kilo, unlike the auxiliary text in the file.

## §4 Invariants

The second visit has 220 questionnaires in 219 communities. In one
community, 17 positive slots overlap across the two questionnaires.
Only three agree on price, quantity and unit. Keep all 64 prices there
and leave second_entry_disagrees unknown. Order by questionnaire number
before filtering, never infer which was interviewed first. Preserve all
999 g readings, keep four ambiguous Kg quotes and leave sacks untouched.

## §5 Reuse decision

Use the existing CS07 expansion per questionnaire ordinal. Retain the
seven-level key, using slots 4–6 for a second questionnaire. Use the
existing harmonization for the one product spelling that differs. The
43 new inferences need their own reviewed set, a one-kilogram quote in
another community and a comparable gram quote. Preserve the current
#1087 input scope. In derivation_inputs preserve the native cs07q
and CS07Q names by visit. Each visit's product, variety and unit codes
use nullable Int64. Pooled cs07q03 also carries 2011–12 prices so it
uses nullable Float64.

Independent source projections matched all 14,033 additional prices and
all 83 original gram inputs. The 130,457 previously served observations,
both #1087 input sets and 144,396 food acquisition rows match #2525.
The targeted run passed 290 tests with five existing credential skips.
Only Niger build fingerprints changed, 27 country tables and 108 wave builds.

## §6 Open questions

Whether the two questionnaires record independent observations remains
unresolved. The ruling retains both explicitly. No sack correction,
automated outlier rule or new missing code follows from these data.
