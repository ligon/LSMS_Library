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
- `s16cq16c` means sold product state in 2018-19 and measured harvest total
  in 2021-22. Keep every existing total after the #1722 rules. Only positive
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

The four pooled checks in #2707 do not exhaust the written validation
protocol. At least one crop with the required support missed its band.
Keep the maintainer's rates while documenting that result and the tin
qualification. The audit uses 4/3 for the upper precision limit. Check
each input column before combining unit cards and protect the trace
grain when a code or label changes. New protections must reproduce the
existing 9,703 estimates on the declared sources.
