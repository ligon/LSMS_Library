# Prior-Art Ledger — GH #2343: an organic total of 98 under corralling

**Search tier used:** ripgrep + git floor (GitNexus not available on this node; call sites
swept with `rg`, see §2).

## §1 Task, restated

Maintainer ruling 2026-12-23 on GH #2343, three items:

1. In 2021-22, a household organic-fertilizer total `s16bq03a` (EHCVM-2 `s16b`, input codes
   1 animal waste and 2 household refuse) of exactly 98 is unknown where at least one of the
   same household's parcel amounts `s16aq24a` (`s16a`, 16A.24) is 98.  The row stays; only the
   amount is blank.  Expected: Niger 23, Senegal 28, Togo 7, Benin 2, Mali 3 = 63.
2. Togo 2021-22 grappe 310 menage 2, 99 kg: unknown too, as a named exception for that one
   line.  No other 99.
3. Everything else is served as recorded, and recorded in each `CONTENTS.org` as looked at
   and kept.

Table: `plot_inputs` (household x input lines; Niger and Mali also carry parcel rows).  The
served `Quantity` of the named lines becomes NA; `u` and every other column stay.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `missing_codes.decode` + tier-B `missing_codes.yml` (`when: {variable, equals}`) | `lsms_library/missing_codes.py` | decodes a code to NA at the read, per file, with evidence | not used: a `when:` sees one file only, and the rule needs `s16a` |
| `niger._parcel_input_quantity` (Q24a 98 mask) | `countries/Niger/_/niger.py` | masks the PARCEL 98 silently | left as is; no per-row signal |
| `ehcvm_2021_parcel_inputs` (Q24a 98 mask) | `countries/Mali/2021-22/_/plot_inputs.py` | same, Mali | left as is |
| Derivation registry, `derivations.yml`, `Country.derivation_inputs` | `lsms_library/derivations.py` | a served construction keyed per row, with its inputs recoverable | **reused** |
| `Mali::plot_inputs::tonne-code-withheld` | `countries/Mali/_/derivations.yml` | precedent: a quantity withheld (NA), row kept, key on the row, released value in `derivation_inputs` | pattern followed |
| `ehcvm.derive_ehcvm_purchase_value` | `lsms_library/ehcvm.py` | precedent: one shared function registered once per country | pattern followed |
| `ehcvm.served_unit_labels` | `lsms_library/ehcvm.py` | already imported by the five scripts | unchanged |

Call sites of everything new: the five `2021-22/_/plot_inputs.py`, the five
`2021-22/_/mapping.py` `inputs_unknown_manure_total`, `mali.applied_s16b_lines` (Mali script
and Mali mapping only).  No existing symbol's signature changed.

## §3 Definitions & conventions in force

- 16A.24 instruction "[Inscrire 98 pour les cas de parcage diect ou indirect où le répondant
  ne peut déterminer la quantité]": NER p.72, SEN p.74, TGO p.75, BEN p.76, MLI p.76 (both
  passages).  16B.03 "Pouvez-vous rappeler la quantité totale de [INTRANT] utilisée durant la
  campagne 2021/2022 ?" prints no code: NER p.80, SEN pp.83-84, TGO p.84, BEN p.85, MLI p.85.
- `s16aq24a` value label 98 = 'Parcage directe/Ne sait pas' in the released files.
- `s16bq01` codes 1 and 2 are "Engrais organiques - déchets d'animaux" and "Engrais organiques -
  Ordures ménagères" in all five 2021-22 files (read from the files, `TestReleased`).
- A derived value is first-class and carries its key (CLAUDE.md, "Derived Values").

## §4 Invariants & assumptions

- The key goes on the row AFTER the wave's own construction and before `to_parquet`; no
  collapse runs between (household x input is unique in all five).
- Mali: the projected household frame is in the order of the applied raw lines;
  `mali.applied_s16b_lines` checks input code and total row for row and refuses otherwise.
- Niger: `_finish_with_acquisition` filters rows and re-attaches columns positionally; the
  key rides with the acquisition columns, and the script asserts every keyed line survives.
- Niger pins its wave scripts by sha256 (`Niger/_/data_scheme.yml`); the 2021-22 pin moved.
- Senegal: the projected frame keeps the raw transport (`s16bq03a` included, GH #1483); the
  rule reads it there, and does not touch it.

## §5 Reuse decision — how the blanked rows are recorded

| option | sees `s16a`? | per-row signal | released value recoverable | decision |
|---|---|---|---|---|
| tier-B `missing_codes.yml` on `s16bq03a` = 98 (with `when: s16bq01`) | no | file-level report | `missing_codes=False` read | **rejected**: cannot apply the plot condition; it would also blank Burkina 2018-19 489/81 (a real total: 20 + 32 + 46) if extended, and every kept seed/NPK 98 |
| a silent mask, as Niger's parcel 98 | yes | none | no | **rejected**: a user cannot see which rows were blanked |
| **a registered derivation** (`<C>::plot_inputs::organic-total-98-unknown`) | yes | `Derivation` on the row; `attrs['derivations']` | `derivation_inputs` returns `s16bq03a` as released, with the household's 16A.24 amounts and the reason | **chosen** |

One function, `lsms_library.ehcvm.derive_unknown_manure_total(s16b, s16a, *, exceptions=())`,
in all five; `NamedUnknownTotal(grappe, menage, input_code, recorded, reason)` passes the
Togo line by name, and the build refuses if the release stops recording that value for it.
`stamp_unknown_manure_total` blanks `Quantity` only and unions the key with any key already
on the row.

## §6 Open questions for the human

- Senegal's served frame carries the raw transport column `s16bq03a`, so a blanked row shows
  98 there beside `Quantity` NA.  Kept on purpose (lossless contract, GH #1483); say if the
  served frame should drop it instead.
- The parcel 98 masks in Niger and Mali stay silent (no key).  Out of this ruling's scope.
- `unknown_manure_total_inputs` (reached only through `derivation_inputs`) raises pandas'
  `PerformanceWarning` ("highly fragmented") on the wide `s16a` frame it assigns to.
  Cosmetic; building the three helper columns as their own frame would remove it.

---
### Phase 3 — verification

- `ehcvm.derive_unknown_manure_total` / `stamp_unknown_manure_total` /
  `unknown_manure_total_inputs` — OK (anchored on §5): one function registered once per
  country, as `derive_ehcvm_purchase_value`; no existing symbol reimplemented.
- `mali.applied_s16b_lines` — OK (§4): lines up the raw applied lines with the projected
  household rows and refuses a mismatch; it does not re-project.
- The five `inputs_unknown_manure_total` — OK (§5): read the released values natively, at
  the served key `(t, i, input)`; joins checked on the built frames (§7).
- The Niger and Mali parcel masks — not touched (§6).

### §7 Measurements (cold builds, private data roots, base `42e15c5de` = PR #2371's head)

First count (rule run on the released files, before any wiring): Niger 23 (22 animal
waste, 1 household refuse), Senegal 28, Togo 7, Benin 2, Mali 3 = **63**, the ruling's
number.  Togo also 1 by name (310/2, 99).  On the released 2021-22 data neither condition
binds alone: in every country "organic and 98" and "any input 98 beside a coded plot" pick
the same lines.  So the plot and organic conditions are guarded by synthetic cases and by
Burkina Faso 2018-19 grappe 489 menage 81 (98 beside plots of 20, 32 and 46), not by the
five 2021-22 counts.

`plot_inputs`, base -> head (`46d5252d6` for Togo and Benin, `61a53df74` for the rest):

| country | rows | keyed rows (2021-22 only) | unkeyed rows | keyed rows, other columns | new column |
|---|---|---|---|---|---|
| Niger | 97,346 (the review of PR #2394: "on current development it is 97,345, before and after this PR"; not re-measured here) | 23 | frame-equal | equal | `Derivation` |
| Senegal | 19,284 | 28 | frame-equal | equal | `Derivation` |
| Togo | 29,772 | 8 (7 + 1 named) | frame-equal | equal | `Derivation` |
| Benin | 21,973 | 2 | frame-equal | equal | `Derivation` |
| Mali | 309,317 | 3 | frame-equal | equal | (already carried) |

Every keyed `Quantity` is NA (all released 98, Togo's one 99); the index is unchanged;
no other wave has a keyed row.  `derivation_inputs` returns exactly the keyed rows (index
unique, joins to the served `(t, i, input)`), and `attrs['derivations'][C][key]['rows']`
equals the count.  Site Q reports on `plot_inputs` are identical before and after.

Household-line totals of the cells that move (`plot_id == 'Farm-level'`), before -> after:

| country | input | u | total | lines with a quantity |
|---|---|---|---|---|
| Niger | Organic manure | Charrette bovine | 9,815 -> 9,227 | 529 -> 523 |
| Niger | Organic manure | Unknown (no unit) | 1,078 -> 0 | 11 -> 0 |
| Niger | Organic manure | Kg | 1,198 -> 1,100 | 3 -> 2 |
| Niger | Organic manure | Charrette asine | 18,107 -> 17,715 | 885 -> 881 |
| Niger | Organic compost | Charrette asine | 5,082 -> 4,984 | 353 -> 352 |
| Senegal | Organic manure | Autre (à spécifier) | 3,401 -> 657 | 45 -> 17 |
| Togo | Organic manure | Kg | 22,831 -> 22,242 | 134 -> 128 |
| Togo | Organic manure | Charrette | 1,573.5 -> 1,377.5 | 174 -> 172 |
| Benin | Organic manure | Tonne | 146 -> 48 | 16 -> 15 |
| Benin | Organic manure | Charrette | 1,398 -> 1,300 | 135 -> 134 |
| Mali | Manure | Charretée | 40,338.01 -> 40,142.01 | 1,168 -> 1,166 |
| Mali | Manure | Kg | 30,383 -> 30,285 | 75 -> 74 |

Transforms that read `plot_inputs`, base -> head:

| | Niger | Senegal | Togo | Benin | Mali |
|---|---|---|---|---|---|
| `nitrogen_kg` | frame-equal (2,252) | frame-equal (982) | frame-equal (4,455) | frame-equal (3,679) | frame-equal (7,654) |
| `seed_kg` | frame-equal (1,595) | frame-equal (2,941) | frame-equal (6,102) | frame-equal (4,474) | frame-equal (36,395) |
| `fertilizer_rate` | frame-equal (783) | same ValueError both sides | same ValueError both sides | same ValueError both sides | frame-equal (1,736) |

The `ValueError` is "the fertilizer numerator has no 'plot_id' level to join area on", on
base and head alike (these three serve household lines only).

Cache hashes (corpus probe: 579 tables, 2,436 wave-tables, 51 `build_transforms_fingerprint`,
38 `framework_imports_fingerprint`):

| | tables | wave-tables | btf | fwimp |
|---|---|---|---|---|
| base -> head (`b69ebfea9`) | 125 (Benin 24, Mali 28, Niger 26, Senegal 24, Togo 23: every table of the five) | 209 (the 2021-22 wave of Benin, Niger, Senegal, Togo; every Mali wave, through `mali.py`) | 0 | 0 |
| head -> head + a no-op in `derive_unknown_manure_total` (control) | 125, the same | 125 (the five 2021-22 waves) | 0 | 0 |

Burkina Faso, Côte d'Ivoire and Guinea-Bissau, which import other `ehcvm` functions, move
in neither.  So the bill is one re-warm of each of the five countries, and a later edit of
the helper re-warms the same five.

Trial merges (`git merge-tree`): clean with #2328 (`b3e017a29`, now in development), with
development (`ead9c1d5a`), with #2380 (`e744de2d2`, once the Niger record and entry moved
above the last entry) and with #2365 (`c1236b781`), alone and chained in that order.  The
merged Niger script hashes to the pin this branch writes (`0a88843a…`).

### §8 Checks

**Every other table.**  All declared and derived tables of the five countries except
`plot_inputs` and `panel_ids`, for 2021-22, built at base (`42e15c5de`) and head
(`b69ebfea9`) in private roots (the base in two steps): **116 of 116 frame-equal** (13 are empty on both sides:
the `community_prices` of four countries, Mali `food_coping`, `livestock` and
`people_last7days`, Niger `cultivation_records` and `farm_cost_operands`, Senegal
`crop_production`, `livestock`, `people_last7days` and `plot_labor`).  Mali's other waves
were not built table by table; `mali.py` gains one function only 2021-22 calls, and the
`plot_inputs` comparison above covers every Mali wave.

**Tests with data.**  The branch changes ten test files: the new
`tests/test_gh2343_manure_total_98.py` and nine existing ones whose oracles or drivers had
to state the ruling (`test_benin_2021_wave.py`, `test_togo_2021_wave.py`,
`test_ehcvm_plot_inputs_identity.py`, `test_gh2214_value_purchased.py`,
`test_senegal_1483_s16b.py`, `test_mali_1483_header_adapter_20261110.py`,
`test_gh1751_niger_acquisition_position.py`, `test_gh1696_mali_s16a_2021.py`, and the
Senegal `2021-22/_/mapping.py` pin in `test_gh1500_senegal_missing_food_unit.py`).
- At the branch head (`16aa232f2`; only the ledger and the shard file differ at the
  tip), private root, `-n 5 --dist=loadfile`: 438 passed.  Through the CI wrapper
  (`scripts/private_ci_check.py --stage data-tests`, `-p scripts.pr_data_shards
  --data-shard 1/1`): 438 executed of 438, 0 failures, 0 skips, 0 marked skips: no
  undeclared skip.
- On the merge with development (`ead9c1d5a`, which holds #2328), then #2380
  (`e744de2d2`) and #2365 (`c1236b781`), committed in a throwaway node clone: the same ten
  files, 438 passed.  So the count is 63 (+1) under development's missing-code files too.
- The related files besides (`test_gh1742_niger_plot_inputs_owner.py`, `test_derivations.py`,
  `test_gh2299_mali_purchase_units.py`, `test_niger_value_sentinels.py`,
  `test_niger_npk_grade.py`, `test_niger_u_sentinel.py`, the two other
  `test_gh1696_mali_s16a_*`) passed at `8fa1a3637`.
- Every other data test that reads `plot_inputs` or its transforms for an EHCVM country
  (grep of `tests/`, 47 files not run above), through the CI wrapper at `16aa232f2`: 1,654
  tests, 1,639 passed, 0 failures, 15 skipped, every skip within its declared `skips`
  allowance (`test_863_transforms.py` 2, `test_867_nitrogen_content.py` 1,
  `test_comparable_set_kinds.py` 1, `test_feature_canonical_index.py` 1,
  `test_gh323_benin_togo.py` 2, `test_gh866_stale_country_parquet_not_laundered.py` 8).
- No shard weight is added for the new file (about 90-136 s here): development adds
  `tests/test_gh2325_nigeria_demand_labels.py` on the same sorted line, so an entry
  conflicts on merge, and a missing weight costs balance, never coverage.

**Unit tier** (credentials hidden: `LSMS_SKIP_AUTH=1`, no AWS variables, a missing
creds file, empty config; all of `tests/`, `-n 5 --dist=loadfile`):
- at `8fa1a3637`: 12 failures, all drivers of the three changed scripts (Niger
  `test_gh1751_niger_acquisition_position.py` x10, Mali `test_gh1696_mali_s16a_2021.py`,
  the Senegal `mapping.py` pin in `test_gh1500_senegal_missing_food_unit.py`);
- at `b0fcdd273` (the final code and tests): **22,670 passed, 7,237 skipped, 4 xfailed,
  0 failed**.

No "terminate called without an active exception" in any run.

**Mutants** (each applied to a clean clone of `49b3b9c82`; the new file's rule, config and
release classes plus the Senegal driver test; 47 pass unmutated):

| mutant | killed by |
|---|---|
| drop the plot condition | 5 synthetic `TestRule` cases, among them a Burkina-like 98 beside plots of 20, 32 and 46, **and** `TestReleased::test_burkina_2018_19_489_81_is_a_total` on the released file |
| drop the organic condition | `test_only_organic_inputs`, `test_inputs_carry_the_released_total_and_the_reason` |
| blank 99 as well as 98 | `test_only_the_value_98[99.0]`, `test_a_named_line_is_blanked_and_no_other`, `test_the_rule_names_the_ruled_lines[Togo]`, `test_inputs_carry_the_released_total_and_the_reason` |
| "every plot coded" instead of "one" | `test_an_organic_98_beside_a_coded_plot_is_unknown`, `test_the_rule_names_the_ruled_lines[Senegal]` (359/4: 2 of 3 plots coded), `test_a_label_read_refuses`, `test_inputs_carry_the_released_total_and_the_reason` |
| no key on the row | `test_the_stamp_blanks_the_quantity_only` |
| blank the unit too | `test_the_stamp_blanks_the_quantity_only` |
| drop the recorded-value check on a named line | `test_a_named_line_the_release_does_not_hold_refuses[...99.0]` |
| drop Togo's named exception | `test_the_named_exception_is_togos_one_line` (`TestServed` was not in the mutant run) |
| Senegal's script skips the rule | 4 cases of `test_actual_driver_only_one_numeric_source_and_no_write_before_gate` |

On the 2021-22 releases alone, neither the plot nor the organic condition changes a count
(§7), so no five-country data test would kill either; the synthetic cases and Burkina
2018-19 489/81 do.

### §9 Draft PR body

> **Title:** EHCVM 2021-22 plot_inputs: an organic total of 98 under corralling is unknown (GH #2343)
>
> Addresses #2343.  Builds the maintainer's ruling of 2026-12-23.
>
> **What changes.**  In Benin, Mali, Niger, Senegal and Togo 2021-22, a household
> organic-fertilizer total `s16bq03a` (input 1 animal waste or 2 household refuse) of exactly
> 98 is served with `Quantity` NA where one of the same household's parcel amounts
> `s16aq24a` is 98, the 16A.24 code for corralling ("[Inscrire 98 pour les cas de parcage
> diect ou indirect où le répondant ne peut déterminer la quantité]"; 16B.03 prints no code).
> The line stays, with its unit and every other column.  Rows: Niger 23, Senegal 28, Togo 7,
> Benin 2, Mali 3 = 63, the ruling's count, plus Togo grappe 310 menage 2's 99 kg by name
> (ruling item 2).  Everything else is served as recorded (item 3), and each country's
> `CONTENTS.org` lists the lines looked at and kept.
>
> **How it is recorded.**  Each blanked row carries
> `Derivation = <C>::plot_inputs::organic-total-98-unknown`, registered in
> `<C>/_/derivations.yml`; `Country(C).derivation_inputs(key)` returns the released
> `s16bq03a`, the unit and the household's 16A.24 amounts, at the served `(t, i, input)`.
> Not a `missing_codes.yml` decision, because that sees one file and the rule needs `s16a`
> (a per-file decision on `s16bq03a` would also blank Burkina 2018-19 489/81, whose 98 is
> 20 + 32 + 46, and the kept seed, NPK and herbicide 98s); not a silent mask like the
> parcel 98 in Niger and Mali, because a user could not see which rows moved.  One shared
> function, `lsms_library.ehcvm.derive_unknown_manure_total`, applied in each
> `2021-22/_/plot_inputs.py`; Togo's line is a `NamedUnknownTotal` with its reason, and the
> build refuses if the release stops recording 99 for it.
>
> **Measured** (cold, private roots, base `42e15c5de`): see
> `.coder/ledger/2343-manure-total-98.md` §7-§8.  Unkeyed rows frame-equal in all five;
> `nitrogen_kg`, `seed_kg` and `fertilizer_rate` unchanged; every other 2021-22 table of
> the five unchanged; hashes move in the five countries only (125 tables, 209 wave-tables,
> 0 `build_transforms_fingerprint`, 0 `framework_imports_fingerprint`), so the merge
> re-warms those five.
>
> **Builds on #2371** (both edit Mali's `s16b` code), which is merged.  Merges cleanly with
> development, #2328, #2380 and #2365.
>
> **A side effect on `attrs`.**  Benin's `plot_inputs` now reads `s16a`, so its
> `attrs['missing_codes']` counts 6 decoded cells, not 5: the extra one is a labour wage,
> `s16aq39c_1`, which this table does not serve.  That record counts the cells of the source
> files a call reads, so this is within its documented scope.
>
> **Open for the maintainer.**  Senegal's served frame keeps its raw transport columns
> (GH #1483), so a blanked row shows `s16bq03a` 98 beside `Quantity` NA.  The parcel 98
> masks in Niger and Mali stay as they were (no key).
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### §9 Review of PR #2394 (approved at `74adb7836`), fixed on `sweep/ehcvm-payments-20261223`

The review's findings 1, 4 and 5, in one commit on the payments branch (coordinator,
2026-12-23); #2394's own branch is unchanged.

- **Finding 1.**  The five registry entries said the test file checks "every other row equal
  to the released s16bq03a", but it only counted 98s and 99s; blanking every served 100 in
  Senegal passed.  `TestServed.test_every_other_line_is_served_as_released` now compares every
  served s16b line with the released file, household by household: each line is the triple
  (`s16bq03a`, `s16bq09a`, `s16bq07a`) against (`Quantity`, `Quantity_purchased`,
  `Quantity_received_as_gift`), with the ruled lines restated from the released files (not
  from the library's rule) and their used quantity missing.  The registry sentence now says
  "each household's served lines compared with its released lines".  The mutant is in the
  payments ledger (`sweep-ehcvm-payments-20261223.md`).
- **Finding 4.**  `ehcvm.UNKNOWN_MANURE_RAW_VARIABLES` (never read; five variables against
  the registry's seven) and Benin's unused `NamedUnknownTotal` import are removed.
- **Finding 5.**  The PR body no longer asks for #2371 first; Niger's row count is noted as
  97,345 on development; the Benin `attrs['missing_codes']` side effect (finding 3) is stated
  in the PR body.
- **Finding 2** (post the ruling on the issue) is a GitHub write, outside this lane.
