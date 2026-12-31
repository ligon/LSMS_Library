# Prior-art ledger for #1976, Burkina Faso harvest weights

Search used ripgrep and git at `4790785935d3e3d49409c40fa5fba3d38d57fcf1`.
This implementation follows the completed #2707 audit, recorded separately
in `1976-burkina-harvest-containers.md`.

## §1 Task, restated

Apply the [31 December 2026 ruling](https://github.com/ligon/LSMS_Library/issues/1976#issuecomment-8243792407)
to `Burkina_Faso.crop_production` in 2018-19 and 2021-22 Panel. Register a
missing harvest total at 100 kg per Sac gros or 20 kg per Tine. Exclude Sac
moyen. Preserve recorded kg, native harvest and sale answers, status, placement
and existing provenance.

## §2 Existing machinery

Paths starting with a wave or `_/` are under `lsms_library/countries/Burkina_Faso/`.

| Existing code at base | Evidence and intended use |
| --- | --- |
| `_/burkina_faso.py:210–294` | #1963, commit `16be2f16f`. Reuse the 2018-19 source and key construction. Extend the pattern of code checks, positive finite totals and union of keys. Keep the two plate roles independent. |
| `2018-19/_/crop_production.py:195–199` | After the unit fold and index construction, preserve the separate sold unit and #2203 harvest-to-date status. |
| `2021-22/_/crop_production.py:151–285` | Preserve #1722 recorded kg, #1437 placement, #2202 blank-stock withholding and #1963 plates. Add totals after those checks. |
| `2021-22/_/mapping.py:646,854,936,1010,1085,1111` | Reuse the reported-kg mask, code tables, raw frames, plot or Farm-level placement, eligible disposition totals and trace pattern. |
| `lsms_library/derivations.py:201,780` | Use `union_keys` and the wave-scoped input contract. Test the registry both ways. |
| `lsms_library/transformations.py:7337,8055,8472` | Existing `survey_kg` route in `harvest_kg_factors`, `harvest_kg` and `yield_kg`. No new rung. |
| `_/Makefile`, `_/data_scheme.yml:6–11` | The #1742 pins bind the two relative crop leaves. Recheck their sources and renew their SHA-256 pins. |
| `lsms_library/_burkina_harvest_container_audit.py:496` | The #2707 non-mutating simulator supplies the pre-ruling counterfactual for regression tests. Keep it outside runtime imports. |

## §3 Definitions and conventions in force

- `STANDING.md` §§3–4, `AGENTS.md` §Derived Values, `SkunkWorks/derived_values.org` §What the corpus already does.
- `lsms_library/data_info.yml:3103–3148`, `_/data_scheme.yml:310–348` and
  `_/derivations.yml` entries for harvest-to-date, harvest-from-dispositions,
  survey-kg-estimate and emc-plate-kg.
- `_/CONTENTS.org` §§#1722, #1276 R34, #1963, #2202, #2203 and the
  29 December #1976 audit. Its pending status applied before the ruling.

## §4 Invariants and assumptions

- Respect `STANDING.md` §4. Crop code 6 is Sac gros and code 4 is Tine.
  Do not infer food, input or sale weights from harvest labels. Preserve
  2014 EMC and the 2021-22 Cross_Section exclusion.
- `s16cq16c` means sold product state in 2018-19 and the respondent's estimate
  of the harvest total in 2021-22. Keep every existing total after the #1722 rules. Only positive
  finite native quantities with finite products can receive a missing total.
- Use the existing quantity on a single line or Farm-level row. No additional
  disposition sums, no weighing incomplete or mixed-unit totals, no splitting
  a household total across its plots. Preserve all prior keys and discrepancies.
- The #2707 tin passes sale valuation and shelled-crop checks. Overall
  out-of-sample precision is 66.5%, below 70%, with weaker performance for
  unshelled groundnuts. The ruling includes both states.
- Budget a Burkina Faso cache refresh. Compare ordered Country and Feature
  results to the pre-ruling counterfactual and measure changes in hashes.

## §5 Reuse decision

| Quantity | Decision |
| --- | --- |
| Native answers, kg masks, placement, price evidence and status | Reuse the two existing producers unchanged up to the new harvest operation. |
| Harvest estimate | A new country rule. The #1963 plate medians vary by crop and apply to sales too. The ruling instead fixes two harvest rates across crops. A reported KgFactor or generic unit alias would misstate the evidence. |
| Provenance and inputs | Extend #1963 source recovery, call the existing registry, preserve joins and return original named answers with native counts and the effective rate. |
| Regression controls | Extend #1963, #1976 and the Burkina #2202 kg-on-derived pin. Preserve pre-ruling counterfactuals and verify the released totals, role separation and cache routing. |

## §6 Open questions for the human

None. The maintainer selected both rates and the tin qualification.

### Response to independent review

**F1, accepted.** Rerun on the declared sources: over the 2021-22 Panel and
Cross_Section sales, Piment has 21 Sac gros sales with a median of 50 kg per
sack, a ratio of 0.50 against a pre-stated band of 0.75 to 1.25 for crops with
at least 20 sales. Every other qualifying crop, by sales or by a 10% share of
harvest lines, has a median ratio of 1.00. The four flags of
`evaluate_against_bar` never apply that check. The registry and the country
note now name the crop and say that the maintainer chose the weight.

**F2, accepted.** `_unit_code_table` kept the first label it found for a code,
and `int` cut a code such as 6.5 to 6. Both now raise, in the helpers that the
builder, the inputs and the audit share. The 2018-19 inputs run the builder's
code check. The held files pass: every code in the five 2021-22 unit fields and
the two crop fields (both components) and in the two 2018-19 unit fields is a
whole number, and the five fields differ only on unit 3, `Plat Yoruba` in s16c
and `Yorouba` in s16d.

**F3, accepted.** Two container estimates at one household, plot and crop now
stop the build and the inputs. The alternative, a wider input index, would
change a public shape for a case no release holds.

**F4, rejected in part.** The survey data are public, so there is nothing to
suppress. The held-check wrapper this branch had put on the three Burkina
suites replaced every traceback with one fixed line, which is the opposite of
what a failure needs. It is gone from them. They keep the standard
`requires_s3` marker, which lets an offline run with cached sources select them.

**F5, accepted.** Do not rerun the #2707 scenarios on current code and read the
result as the pre-ruling comparison. `simulate_harvest_and_yield_impact` fills
only a missing `Quantity_kg`. Before the ruling both containers were missing.
Now they are filled, so `a_current` already is the ruled result, the gain of the
approved scenario is zero, and `b2_sg_only` still contains 76,171 kg of tins in
2018-19 and 31,050 kg in 2021-22. The shares in the 29 December table (91.8% and
84.4% of the gain from the large sack) are shares of the gain of all three
containers, Sac moyen included, over the old baseline. To recover that baseline,
blank `Quantity_kg` on a copy on the rows keyed `harvest-container-kg` and on no
others. Blanking by unit would also remove kilograms the survey recorded.
`test_served_totals_match_the_ruled_scenario` does this.
