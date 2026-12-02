# Prior-Art Ledger — GH #1228: 2010-11 own Module G text `NSEULA` on code 48

> Per-task ledger. Inherits `STANDING.md` (§0). Cites `CLAUDE.md`,
> `lsms_library/data_info.yml`, `Malawi/_/CONTENTS.org`. Edit in place.

**Search tier used:** ripgrep + git (floor). gitnexus not used.
**Base:** `development` 3364ad412.

## §1 Task, restated
Ruling (@ligon, 2026-12-01, issue 1228): reopen the 2026-11-12 "local names stay
unmapped" ruling for ONE case: Malawi 2010-11 Full_Sample Module G
(`ag_mod_g.dta`) lines whose own crop specify text `ag_g0d_os` is exactly
`NSEULA` (after the existing normaliser) on native crop code 48 OTHER (SPECIFY).
Citable source: Guide to Agricultural Production, printed p.151 (§3.2.6).
First the authorized same-release cross-tab of G text by code; then relabel to
`Cowpea (Khobwe)` only if row keys, quantities and sale attachment are clean.
No global alias (it would reach the 2016-17 / 2019-20 Module D resolver), no
`MSEWULA` / `NKHOBWE`, no other codes or modules. Tables: `crop_production`
(and `plot_inputs`' seed rows of the same G line, by the existing rule that one
Module G line carries one label in both tables).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_normalise_unit_text` | `Malawi/_/malawi.py:1293` | strip, collapse whitespace, upper; blank -> NA | yes (`test_the_text_is_normalised_before_it_is_matched`) | reuse |
| `_CROP_TEXT_RECODE` | `Malawi/_/malawi.py:1315` | exact normalised spellings -> `Cowpea (Khobwe)`; shared by the 2010-11 own-G route AND the 2016-17/2019-20 Module D route | yes (`tests/test_gh1228_malawi_cowpea_label.py`) | NOT extended: adding NSEULA here is the forbidden global alias |
| `derive_cowpea_from_crop_text` | `Malawi/_/malawi.py:1329` | the registered rule; code 48 AND text in the recode -> label; returns (label, named) | yes, same file + registry test | extend (narrowly, see §5) |
| `_crop_text_labels` | `Malawi/_/malawi.py:1350` | alias the blocks call | yes | reuse |
| `module_d_other_crop_text` | `Malawi/_/malawi.py:1408` | 2016-17/2019-20 single-text D resolver; result column `D20_TEXT_COL` | yes | untouched; must NOT see NSEULA |
| `_harvest_block` | `Malawi/_/malawi.py:1572` | G/P -> long rows; relabel via `_crop_text_labels`; `attrs['crop_text_recovered']`, `['crop_text_left_other']` | yes | reuse |
| `_seed_block` | `Malawi/_/malawi.py:4080` | G seed rows; same relabel, same text | yes | reuse |
| `_consolidate_harvest` | `Malawi/_/malawi.py:2377` | sums lines on (i, plot_id, crop, u, condition, _crop_code, production_obs) -- the collision site a relabel could create | yes | reuse; collision measured in §4 |
| `_attach_sales` | `Malawi/_/malawi.py:2130` | sale ladder; attaches on (i, _crop_code, u), single-plot by `_crop_code` | yes (`tests/test_malawi_sale_basis.py`) | reuse; label enters only via price-reference cells `(crop, u)` (`_su_reference`, `:1921`) |
| `_farm_level_sales` | `Malawi/_/malawi.py:2508` | Farm-level sale takes the household's code-48 label where unanimous | yes (`test_a_farm_level_code_48_sale_follows_the_households_lines`) | reuse; spillover measured |
| `household_crop_labels` | `Malawi/_/malawi.py:1506` | same rule for the raw sale lines of `derivation_inputs` | yes | reuse |
| `assemble_crop_production` | `Malawi/_/malawi.py:2592` | grain assert; stamps `CROP_TEXT_KEYS['crop_production']` on witness rows | yes | reuse |
| `_attach_to_single_seed_observation` | `Malawi/_/malawi.py:4543` | 2010-11 Module H attaches by (i, half, native code) -- label-free | yes | reuse |
| `assemble_plot_inputs` | `Malawi/_/malawi.py:4579` | seed rows unique on `input_obs`; stamps `CROP_TEXT_KEYS['plot_inputs']` on payload rows | yes | reuse |
| `inputs_cowpea_from_crop_text` | `Malawi/_/malawi.py:2966` | registry inputs: re-reads G, calls `derive_cowpea_from_crop_text` with `gcrop_text='ag_g0d_os'` (2010-11) or the D text | source-gated test | reuse (picks up the extension automatically) |
| `_CROP_SALE_SOURCES['2010-11']` | `Malawi/_/malawi.py:2807` | `gcrop_text='ag_g0d_os'` for the one 2010-11 half | yes | reuse |
| registry entries | `Malawi/_/derivations.yml:805`, `:883` | `cowpea-from-crop-text` for both tables | `test_the_registry_names_the_rule_and_its_inputs` | extend rule text + one assumption |

## §3 Definitions & conventions in force
- `Cowpea (Khobwe)` is `harmonize_food`'s Preferred Label; no crop code carries it
  (`Malawi/_/categorical_mapping.org:619-625`; CONTENTS.org "DONE 2010-11").
- The code stays 48: `_crop_code`, `crop_variety`, `production_obs = reported:G:48`
  record what was released; only the label moves (CONTENTS.org "No crop code is reserved").
- Derived values: every relabelled row carries the registry key on `Derivation`
  (CLAUDE.md "Derived Values"; `derivations.BASES`, `lsms_library/derivations.py:137`).
- Exact strings from a measured list, never a pattern (`malawi.py:1302-1306`).
- Evidence for NSEULA identity: CONTENTS.org "2026-11-27 -- Nseula is documented as
  cowpea" (Guide p.151; Malidadi and Maass 2006). Species, not cultivar/part/unit.

## §4 Invariants & assumptions
- `_CROP_TEXT_RECODE` is read by BOTH routes; the D route hands
  `D20_TEXT_COL` (`'_d20_other_crop'`) or `'_crop_text'` (inputs callable) as the
  text column, 2010-11 hands `'ag_g0d_os'` (`Malawi/2010-11/_/crop_production.py`,
  `plot_inputs.py`; pinned by `test_each_wave_reads_the_ruled_crop_text`).
  `ag_g0d_os` exists only in IHS3 2010-11 Module G.
- crop_production grain `(t, i, plot_id, crop, u, condition, production_obs)` is
  asserted unique; `_consolidate_harvest` SUMS lines sharing it, so a relabel that
  makes an NSEULA line share a key with a COWPEAS line would silently sum them.
- Sale attach keys on the code; the label reaches the ladder only through the
  price-reference cells `(crop, u)`, so a relabel can move tier-B decisions.
- Cache: `malawi.py` is in every Malawi table's input hash (CLAUDE.md "Derived
  Values", "Cache cost"); `derivations.yml` / `CONTENTS.org` are not build inputs.

## §5 Reuse decision

Gate first (authorized cross-tab, 2026-12-02, private root, read-only): 476 valid
`ag_g0d_os` answers (= public card); exact `NSEULA` 79 = 77 on code 48 + 1 on 42
(nkhwani) + 1 on 46 (pea); normalisation adds none; no repeat record among them.
The 77 sit on 77 distinct household-plots with no other code-48 line on the plot,
so no served key is shared with a COWPEAS or other `Other` line. A simulated
2010-11 build (same module, NSEULA admitted for `ag_g0d_os` only) changes exactly
77 plot rows `Other` -> `Cowpea (Khobwe)` + key, everything else equal (34,981 rows;
all 29,055 sale decisions' outcome/rung/basis; all sale attrs incl. the price
reference). Clean, so implement.

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| the NSEULA relabel | extend `derive_cowpea_from_crop_text` | one rule, one key per table, already registered; a second rule would split provenance |
| scope to 2010-11 own G text | new constant `_OWN_G_CROP_TEXT_RECODE`, keyed by the text COLUMN `ag_g0d_os` | `_CROP_TEXT_RECODE` is read by the Module D route too; keying on the column the ruling names keeps D (`D20_TEXT_COL`, `'_crop_text'`) blind to it without new plumbing; every consumer (`_harvest_block`, `_seed_block`, `_crop_pieces`, `inputs_cowpea_from_crop_text`) already passes `'ag_g0d_os'` for 2010-11 |
| sale side / Farm-level / seed purchases | reuse unchanged | attach keys on the code; measured unchanged |
| registry entries | extend text + assumptions | `config-comment` (maintainer ruling citing the Guide) + `modelling-choice` (scope) |

## §6 Open questions for the human
- The 2 `NSEULA` on codes 42 (nkhwani) and 46 (pea) keep their codes' labels
  ("no other codes"). Same treatment as the six COWPEAS-on-coded-crop lines.
- `MSEWULA` (8, all code 48) still has no attributable interpretation.
- Not measured here: Country-level consumers (`harvest_kg`, `crop_diversity`) --
  a Country build reaches waves outside the grant. Expected direction from the
  157 precedent: `Other` -> cowpea on 77 2010-11 harvest keys.

---
### Phase 3 — verification
- `_OWN_G_CROP_TEXT_RECODE` / `derive_cowpea_from_crop_text` — OK (anchored on §2, §4):
  the D route reads `_CROP_TEXT_RECODE` only; NSEULA admitted only for `ag_g0d_os`.
- registry text — OK (§3): basis from `derivations.BASES`, key unchanged.
- No REINVENTION: no new reducer, attach rule or label table.
