# Prior-Art Ledger — #2636 Niger CS07 cereal quantities

**Search tier used** — ripgrep and git history. Inherits `STANDING.md`.

## §1 Task, restated
Apply the 31 December 2026 decision in #2636 to exactly the reviewed
2014–15 CS07 observations in Niger `community_prices`. Preserve native data
and make the full-tiya weight lookup use the approved metric evidence.

## §2 Existing machinery

| Symbol | Path | Role | Controls | Decision |
| --- | --- | --- | --- | --- |
| `_community_price_slots`, `derive_cs07_first_entry`, `_cs07_2014_visit2` | `Niger/_/niger.py`, CS07 section | Decode quote slots and preserve visit and observation keys | #1087, #2335 | Reuse |
| `_reviewed_answers_digest`, `derive_cs07_inferred_grams`, `inputs_cs07_inferred_grams` | same module | Validate a whole reviewed set, serve a corrected unit and retrieve native source fields | #2335 | Reuse digest and extend source reconstruction |
| `screen_full_tiya_cereal_grams`, `full_tiya_cereal_lookup`, `compare_full_tiya_withholding` | `lsms_library/_niger_diagnostics.py`, part A | Reproduce #2690 diagnosis and aggregate prices | #2636 | Keep native screen and comparison, extend default lookup |
| `community_prices` | `Niger/2014-15/_/community_prices.py`, `Niger/_/data_scheme.yml` | Join visits and serve the common price interface | #840, #1087, #1091 | Extend the named wave |
| `Country.derivation_inputs` | `lsms_library/country.py` and `Niger/_/derivations.yml` | Query original responses for registered derivations | #2335 | Register the new rule |
| `_cs07_tiya_keys`, `CS07_TIYA_CEREALS` | `Niger/_/niger.py` in the first #2636 pass | Shared slot selection and Preferred products before label overrides | #2636 | Verify Q01 against Q02 before serving or returning inputs |
| `private_held_check` | `tests/_held_checks.py` | Protect fixture and comparison failures, warnings and Python logs | #2817 | Reuse at the affected held boundaries |

## §3 Definitions & conventions in force
- `STANDING.md` §§3–4 and `lsms_library/data_info.yml`, `community_prices`.
- `Niger/_/CONTENTS.org`, price denominator, #1087, #2335 and #2636.
- #2636 maintainer decision of 31 December 2026, following #2690.

## §4 Invariants & assumptions
- 2014–15 uses one unit for several quotes. Apply this ruling per slot after
  visit disambiguation. Preserve every Price, visit and observation.
- The earlier "pending a maintainer ruling" caveat in the country notes
  describes the diagnostic stage. The decision authorizes only the reviewed
  set. A screening threshold alone provides no authority.
- Keep #1087 disagreement handling and #2335 unit repairs intact. Preserve
  unreviewed observations and the native-lookback diagnostics.
- Check both directions of the input-to-quote join on `t, v, variety,
  visit, obs`. A missing product would otherwise survive in inputs and
  disappear in `_finish_community_prices`. A conflicting product would
  survive under a misleading label.
- Keep original untagged gram frames usable. Require the recorded basis
  when review markers are present. The historical sibling statistic
  pools forms at the same site, variety and visit.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Effective price and quantity | Extend #2335 | The declared denominator is Quantity units of u. An additional metric column alone would leave misleading gram prices. |
| Native evidence | Extend CS07 input reconstruction | Keep source values available both to callers and to the historical screen. |
| Full-tiya cereal weights | Extend #2690 | The approved mass can enter the lookup. Bowls and unresolved weights cannot supply metric weight. |

## §6 Open questions for the human
- None for these eight observations. Future candidates require review.

---
### Phase 3 — earlier verification at 65dd6ebe1

The results below describe the first candidate. This follow-up on the
#2817 guard repeats synthetic checks and leaves the survey replay to the
authorized reviewer.

- `derive_cs07_tiya_weights` and `_cs07_tiya_keys` — OK (§§3–5). The reviewed
  set and source evidence are checked before changing any slot.
  The two CS07 scripts retained all 60,046 observations and prices.
- `_cs07_source_observations` and the three `inputs_cs07_tiya_*` accessors —
  OK (§§2,4). The new branches rejoin on the unit-independent keys.
  Original #1087 and #2335 inputs in each wave matched the prior frames.
- `_screen_tiya_grams`, `_tiya_review` and `_tiya_medians` — OK (§§2,5).
  Both native comparisons match the prior code. The revised price
  lookup matches an independent application of the ruling to the
  previous estimator, with 2,070 eligible readings in 2014–15.
- Registry, scheme and wave hook — OK (§§3–5). The Country and Feature
  routes retain unique rows and separate derivation counts. Unrelated
  s05 source data were outside the held scope.
