# Prior-Art Ledger — #2432. Ethiopia seed purchased in grams

Search tier used — ripgrep and Git as in `AGENTS.md` §Code intelligence. GitNexus was unavailable. The 2011–12 driver and #2395 checks agree on master v0.21.0 and development at `5d46293a5`. Development's change to `ethiopia.py` concerns labor.

## §1 Task, restated

In Ethiopia's 2011–12 `plot_inputs`, correct the gram component of `Quantity_purchased` on the 960 approved Seed rows. Label the inference and return the original answers through `Country.derivation_inputs`. Leave seed used, payments, row selection, units, other inputs and later waves intact.

## §2 Existing machinery

Paths under `Ethiopia` refer to `lsms_library/countries/Ethiopia`.

| Symbol | Path | Purpose and checks | Action |
|---|---|---|---|
| W1 driver | `2011-12/_/plot_inputs.py` | §5 joined directly by field and crop, tested by `test_gh2395_ethiopia_input_payments.py` | Extend after the join |
| `plot_inputs_for_wave` | `_/ethiopia.py:4417` | All five drivers, W1 purchase join at 4614, duplicate selection at 4818. #1183, #1184, #2395 | Reuse unchanged |
| `_plot_id_from`, `_eth_crop_label_map_for_wave` | `_/ethiopia.py:4209,1369` | Plot and crop identities used by the builder, #1252 and #2395 | Reuse |
| `derive_kilos_plus_grams` | `_/ethiopia.py:1992` | Positive grams with zero for blank kilos, #1959 | Reuse for the inferred quantity |
| `inputs_seed_payment_hundredfold` | `_/ethiopia.py:4333` | Recover original answers for a payment at a different grain, #2395 | Follow its index convention |
| `records_for`, `call_inputs` | `lsms_library/derivations.py` | Registry, original names and native missing codes, `test_derivations.py` | Reuse |
| `seed_kg` | `lsms_library/transformations.py:9508` | Sums use. `test_pooled_country_transforms.py` | Check unchanged |

## §3 Definitions and conventions

Inherit [STANDING](STANDING.md) §§3–4, `AGENTS.md` §Derived Values and `lsms_library/data_info.yml` §plot_inputs. The country notes §plot_inputs distinguish the 2011–12 field and crop from later holder purchases. The December 24 #2395 payment ruling still applies. A blank gate remains unknown under #1183.

## §4 Invariants and assumptions

The December 27 decision includes the 85 mapped lines with blank kg components alongside positive grams. Require Q3 Yes, Q13 and Q17 No, no positive Q14 or Q18 amount, Q5 grams an integer from 1 to 99, Q19 grams exactly ten times Q5 grams, and matching Q5 and Q19 kg after the sub-kilogram convention. The two unmapped source lines have no delivered row. Preserve raw blanks in the evidence. No payment, price or subsequent survey enters this rule.

The post-collapse key is `(t, i, plot_id, input, j)` before the sample join. Check one unambiguous target per corrected line. Any scope drift must be conspicuous. The country has no `crop_expenditures` rules file. Verify the public boundary and the change in implied Birr per kg separately.

## §5 Reuse decision

Use the existing wave build, key functions, kg arithmetic and derivation registry. The new wave-specific operation is needed because no existing derivation tests seed sources and corroborates an apparent gram scale error. #2395's hundredfold rule changes money and would address a different claim. Stamp after the existing duplicate selection to preserve W1's row order and keep the shared builder unchanged. Expect Ethiopia country hashes and W1 wave hashes to move. Measure them.

## §6 Open questions for the human

None for the approved 960. The release does not establish the cause of the apparent scale error. The other purchases remain as reported.

### Phase 3 — verification

- `derive_seed_purchase_grams_tenfold` and `SEED_GRAMS_KEY` — OK (§§2–5). The operation tests purchase and use independently of price. It reuses #1959 for kg plus grams. The registry labels the two assumptions as modelling choices.
- `_seed_purchase_lines`, `_SEED_ANSWERS` and `inputs_seed_purchase_grams_tenfold` — OK (§§2–4). The existing crop and plot helpers give 960 unique, unambiguous keys. All original field and crop components and 11 question components agree with the source, with 43 single and 42 double kg blanks.
- `apply_seed_purchase_grams` and the 2011–12 driver — OK (§§2–5). Cold, warm and Feature calls reproduce the keyed change. Comparison with the base plus the independent adjustment matched all 185,747 ordered rows. The other 184,787 rows, all payments, seed use and all 60,530 `seed_kg` rows matched the base directly.
- `_seed_gram_lines` and tests — OK (§4). Independent source selection and reversal preserve the earlier household totals and the exact payment checks. All 155 input tests and 149 synthetic derivation and expenditure tests passed.
