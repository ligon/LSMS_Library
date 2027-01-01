# Prior-Art Ledger — #2793 GhanaLSS GLSS6 Section 8H

**Search tier used** — ripgrep + git floor at `479078593`. Paths below are
relative to `lsms_library/` and, for wave and country paths,
`lsms_library/countries/GhanaLSS/`.

## §1 Task, restated

Restore GLSS6 affirmative own-production reports lost on the way from the
Section 8H item code to `food_acquired.j`. Check the raw lookup against the
released dictionary, keep successful matches and the wave's eligibility
rules, and make the #1145 screener diagnostic reproduce the served build.

## §2 Existing machinery

| Symbol or input | Path at base | Use and evidence |
|---|---|---|
| `get_dataframe`, `df_from_orgfile` | `local_tools.py:2506,3860` | Numeric answers and Stata label dictionaries, wave Org table. Compare to the labelled read on held data. |
| `Code_8h`, `decode_food_codes` | `2012-13/_/categorical_mapping.org`, `_/ghanalss.py:912` | Reuse Ghana's numeric decoder and coverage check as in `1998-99/_/food_acquired.py:58,114`. GLSS5 uses the same axis, see `2005-06/_/food_acquired.py:48,128`. |
| `prod` and `fa` | `2012-13/_/food_acquired.py:92–211` | Change lookup only. Visit layout, reduction and valuation covered by `test_ghanalss_visit_alignment.py` and `test_ghanalss_8h_farmgate.py`. |
| `derive_produced_farmgate_value`, `inputs_produced_farmgate` | `_/ghanalss.py:664,736` | Reuse registered calculation. The tested raw input trace filters on the screener before pooling and omits `foodcd` by design (#1141). |
| `_load_wave_maps`, `_decode_item_labels`, `simulate_wave_produced_counterfactual` | `_ghanalss_8h_screener_audit.py:264,399,1000` | Match the wave's numeric lookup in the existing #1145 classifier and simulation. |
| `food_expenditures_from_acquired`, `food_quantities_from_acquired`, `food_prices_from_acquired` | `transformations.py:5186,5407,5560` | Measure through Country. Native units allow a single-wave check. Kilogram estimation pools waves (#1487). |

## §3 Definitions and conventions in force

- `STANDING.md` §3, `data_info.yml`, `_/data_scheme.yml:17,71` and
  `_/derivations.yml`, key `GhanaLSS::food_acquired::8h-farmgate`.
- `_/CONTENTS.org:1402,1485–1507,1542–1592` and ledgers
  `ghanalss-produced-qp.md` and `1141-1145-ghanalss-8h.md`. GLSS6 keeps
  labelled `yes`, aligns Q3–Q8 to visits 2–7 and averages prices at
  `(i, j, u)` before removing visits without quantities.

## §4 Invariants and assumptions

- `STANDING.md` §4 and `_/CONTENTS.org` Traps 6, 8 and 9. The outgoing
  `Label_8h` text join contradicts Trap 8. All 63 nonblank `Code_8h` keys
  are integral, unique and present in the held release. Each existing
  nonblank text resolution agrees with the code lookup. Some distinct
  codes share a preferred label.
- Exclude blank configuration keys. Reject ambiguous mappings and
  unmapped affirmative lines before grouping. Screen before decoding
  items. The source contains blank codes on excluded lines.
- Keep the native unit spelling for the existing unit and count mappings.
  Preserve the full served grain and derive expenditure only on priced
  quantities. Section 9B contains non-foods and retains its own filter.
- Verify the wave and country `food_acquired` fingerprints, other waves
  and unrelated table controls. See `AGENTS.md` on script stamps and
  cache isolation.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Section 8H item | Reuse `Code_8h` and `decode_food_codes` | The source code survives label spelling changes. A wave-local check protects the dictionary before conversion to a mapping. |
| Screen and unit | Reuse Stata labels via `get_dataframe(categories_only=True)` | Both mapped columns equal the labelled read on held data. One numeric frame avoids joining separate answer frames by position. |
| Visits, valuation and derivation inputs | Reuse existing producer and registry | The loss precedes aggregation. No new computation or eligibility decision is required. |
| #1145 diagnostics | Extend existing classification and simulation | Their GLSS6 text join reproduces the original omissions. Maintain served parity and counterfactual semantics. |

## §6 Open questions for the human

None for the code lookup. The separate screener and visit-eligibility
questions (#1145, #1951) remain outside this change.

### Follow-up, 31 December 2026

- The #1145 simulator used to discard an affirmative line whose item does
  not decode, where the producer raises. It now raises too, in both
  screener scenarios. A blank-screen line may still lack an item.
- The #1145 diagnostic's nutrition replica now passes `no_kg`, because
  `_/nutrition.py` does since #1072. Its two GLSS7 control pins were
  measured without it and moved, see `CONTENTS.org`, Step 3.
- Cold builds in private roots, `bf5036051` (the #2835 train, which has
  #1072) against this change. The seven waves' 5,446,545 existing
  `food_acquired` rows are identical, and 1,200 are added, all 2012-13,
  `produced`, keyed `8h-farmgate`, GHS 11,655.47, 290 households. They are
  the source's two misspelled items, codes 91 and 92.
- They add 308 cells to `food_expenditures(basis="total")`. Default
  (purchased) expenditure is identical.
- Kilograms +3,732.43 in all: +4,018.98 in 2012-13, and -35.71, -208.18
  and -42.67 in 1991-92, 1998-99 and 2005-06, because the pooled
  `Gallon` factor (`unit_nonpurchase`) moves from 0.976 to 0.676 kg. In an
  earlier control that withheld only the new expenditure from the
  estimator, all other contributing waves returned to their earlier
  kilogram and energy totals. Energy +1,225,924.90 kcal. `nutrition` 34,781 ->
  34,792 rows.
- Cache: 22 of 22 GhanaLSS `_table_cache_hash` values move (a wave script
  edit), 0 of 301 in ten other countries.
