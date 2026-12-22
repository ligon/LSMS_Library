# Prior-Art Ledger — sweep-crop-disposition-20261221 (GH #2015, #2125; #2108 next)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md`,
> `lsms_library/data_info.yml` and the design ledger
> `.coder/ledger/crop-disposition-note-20261221.md` rather than re-copying them.
> Edit in place; git history is the journal.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server failed to
connect this session (CONNECTION_CLOSED); no index was consulted. Blast radius was
swept with `rg` over `lsms_library/` and the three countries' `_/` trees.

## §1 Task, restated
Build the cross-country table `crop_disposition` designed in
`SkunkWorks/crop_disposition.org`, under the maintainer's rulings of 2026-12-21:
one long table, one row per source record and per use the instrument asks of it,
`u` and `condition` as COLUMNS, a `Response` column (reported / gate-no / gate-yes-blank
/ coded / blank / contradicts-gate), "No" served as `Quantity` 0, sold rows included
with an identity test against `crop_production`'s sales. First PR: EHCVM-2 (Mali and
Burkina Faso 2021-22 `s16d`, #2015) and Ethiopia section 11 (#2125). Uganda (#2108)
is the second PR; EHCVM 2018-19 is the third (ruled in scope 2026-12-21, Q5).

Later rulings, 2026-12-21 (relayed by the coordinator mid-lane):
- Q2 (UNPS use unit): the harvest record's Q6 unit and condition, `u_source =
  'harvest-record'`. Uganda PR; nothing here.
- Q4 (#2202): WITHHOLD the 3 Burkina derived totals in `crop_production` (a fix in
  `sweep/agw-ehcvm-malawi-20261221`). Here the stock stays `gate-yes-blank`, Quantity
  NA, never 0; I2 and I5 skip a total whose Quantity is NA, so they hold on both
  sides of that merge (`5b90012f0`'s I5 allows 3 or 0).
- Q8: one `given` token (`given_or_paid` dropped from the vocabulary).
- Q6, Q7: Uganda questions, open.

Rulings on §6, 2026-12-21 (relayed by the coordinator after PR #2237 opened at
`7cdf5c480`):
- **Q1 (a sale's kilograms): apply crop_production's rules**, by its own functions
  ("Don't copy the logic; call the same functions"), with its keys, "extending each
  entry's table scope to `crop_disposition` if needed". The coordinator's reading of
  "crop_production's rules" also covers `Value_sold` 0 for a "No": serve `Value` 0 on a
  sold `gate-no` row (said in the PR body as the coordinator's reading). Built as new
  commits on `7cdf5c480` (no rebase): §6 Q1 below.
- **Q11: keep as built** (Q19 `paid_in_kind`, Q20 `other`); a `use_group` follow-up
  drafted below.
- **Q2 (shares): a follow-up PR**, rows with `Percent`, a `basis` column (`production` /
  `stock`) and a period column (realised vs planned). Settles Q4 (b) and Q9's follow-up.
  Drafted below, not built.
- **Q10: yes, in the crop_production lane**: crop_production serves `Quantity_sold` with
  its own `Unit_sold` on the section 9 row. (Superseded the same day: no issue; see the
  correction below.)
- Q3, Q5-Q8, Q12 stand as recommended or built (Q12's `Value` item is answered by Q1).

Correction from the coordinator, 2026-12-21 (later the same day), on Q3 and Q10:
- **#1959 was already ruled (ruling A3, 2026-12-20)**: Ethiopia's unit facts are
  registered derivations (grams / 1000, also where the kilos box is blank beside
  positive grams; the BIRR decimal as hundredths; a sale quantity served in its own unit
  on the section 9 row, with `Value` NA where no value was recorded; Q7=0 as 0 kg).
  Built on `sweep/ethiopia-followup-20261221` (head `d6cbc6b5a`, more to come), to be
  opened as a PR.
- **Q10: no issue.** That branch IS the crop_production change. Its lane reports that
  after both branches merge, `test_I3_sold_identity` fails its first assertion (5 vs 6)
  and probably its Birr and kg checks.
- **Q3: (b), both tables at once.** crop_disposition's Ethiopia rows combine kilos +
  grams and Birr + decimal with the same registered keys, by the same functions.
- **Order:** finish Q1; when the Ethiopia PR is on GitHub, merge it into this branch
  (merge commit), apply Q3 (b), rebase I3 on the new crop_production (the 6 should go to
  0 or near it; report the residual). #2237 merges after the Ethiopia PR. The Uganda PR
  (#2108) starts after that: its orientation measurements are below ("Uganda #2108:
  orientation"), and nothing is built.

## §2 Existing machinery (this task's area)
The design ledger's §2 table stands (`crop-disposition-note-20261221.md`). Added or
leaned on here:

| symbol | path | what it does | reuse / extend / new |
|--------|------|--------------|----------------------|
| `mali.ehcvm_household_ids`, `ehcvm_crop_labels`, `ehcvm_unit_labels`, `ehcvm_crop_sold_conditions`, `ehcvm_crop_condition_labels` | `countries/Mali/_/mali.py` | crop_production's s16d decoders (id, crop, unit, state) | reuse by reference, bound from the wave `mapping.py`'s existing `get_formatting_functions` namespace |
| Burkina `_raw_crop_frames`, `_served_units`, `_s16d_quantity`, `_s16d_coded`, `CROP_CODES_FROM_TEXT` | `countries/Burkina_Faso/2021-22/_/mapping.py` | crop_production's s16d records (repeats and 1,164 placeholders out), units, 9999 mask, code-from-text labels | reuse by reference |
| Burkina script-local `_fold_table` / `_conditions` | `countries/Burkina_Faso/2021-22/_/crop_production.py` | the state fold, strictly | re-stated as `mapping._disposition_states` (a script is not importable); same table, same `ehcvm.crop_condition_codes` |
| YAML `df_edit` hook dispatch | `country.py` `Wave.grab_data.get_data` | a callable named after the table runs on the grabber frame inside `build_context` | reuse: no Makefile rule, so no Independent Wave Leaves pin moves |
| nested `file:` keys | `local_tools._collect_file_paths_from_block` | every `file:` in a block is hashed (Mali `unit_weights:` precedent) | reuse: Burkina's `crop_lines: file: Panel/s16c...` |
| `ehcvm.py` | `lsms_library/ehcvm.py` | shared EHCVM code | NOT edited: eight countries import it |
| `_eth_crop_label_map_for_wave`, `_clean_unit_label` | `countries/Ethiopia/_/ethiopia.py` | crop_production's crop table (wave-keyed overrides, GH #1252) and unit cleaner | reuse by reference (`get_formatting_functions`), ethiopia.py NOT edited (PR #2228 had just landed there) |
| `_farm_level_rows` production_obs | `ethiopia.py` | `reported:s11:<holder>:<code>` for a Farm-level section 11 sale | reuse the coordinate, plus `:<line>` where (household, holder, code) repeats |
| `_leaf.load_callable` | `lsms_library/_formatting_leaf.py` | bind one callable of a country `_/` module as a hook (the Ethiopia `shocks` precedent) | reuse |
| `mali.ehcvm_sold_kilograms` | `countries/Mali/_/mali.py` | crop_production's sale kilograms (a 0 beside a sale NA) | reuse by reference (Q1), through the hook's `_MALI` namespace |
| `derive_sold_kg_estimate` | `countries/Burkina_Faso/2021-22/_/mapping.py` | crop_production's sale kilograms (9999 and a 0 on a sale NA) | reuse in place (Q1) |
| `burkina_faso.derive_emc_plate_kg` | `countries/Burkina_Faso/_/burkina_faso.py` | the 2014 EMC kilograms of a plate count | reuse through `derivations.resolve_callable` at call time (Q1); `add_emc_plate_kg` not called: it needs crop_production's frame and stamps its key |
| `derivations.union_keys` | `lsms_library/derivations.py` | join two keys on one row | reuse: a use key (`UseAnswers.derivation`) joins the record key |

## §3 Definitions & conventions in force
- `plot_id` `Farm-level` (structural), `production_obs` `unresolved_observation`,
  `season` `unknown_season`: `data_info.yml` Index Info `missing_level_sentinels`.
- `condition` vocabulary: `data_info.yml` Columns crop_production `condition`
  (`&crop_condition_vocabulary`, aliased by `crop_disposition.condition`).
- `u` is an open vocabulary: `data_info.yml` top, `u:` note.
- Derived values and their keys: `CLAUDE.md` "Derived Values".
- A failure must not read as absence: `CLAUDE.md` (hence `CropDispositionError(Exception)`).
- Missing-value codes: `CLAUDE.md` "Missing-value codes"; Mali and Burkina `s16d` state
  fields are tier A `role: keep`, nothing decoded; Burkina's 9999 is masked by its own
  `S16D_CODES` (ruling 2026-12-01, GH #1722).

## §4 Invariants & assumptions
- EHCVM-2 `s16d` is one record per (household, crop), no plot.
- The `sold` rows ARE crop_production's sales: I3 (design note §4).
- No `coded`, `gate-yes-blank` or `blank` row has a non-NA `Quantity` (I4).
- Every callable bound in a wave `mapping.py` is a formatter by name: the hooks import
  modules (`import lsms_library.crop_disposition as _crop_disposition`), never functions.
- mali.py resolves its categorical tables relative to the working directory, so the Mali
  hook runs its decoders inside `contextlib.chdir(<wave>/_)`, as the script does.
- A YAML hook sees `t` as an INDEX level (`check_adding_t`), not a column.
- `Derivation` is never declared in a country `data_scheme.yml`
  (`tests/test_derivations.py::test_nothing_in_a_data_scheme_names_a_derivation`).
- Ethiopia section 11 is one line per (household, holder, crop); a line can repeat that
  key (W2 150, W3 2, W4 12, W5 666 rows), never as an exact repeat. Section 11
  excludes tree/fruit/root crops in W1-W3 (section 12, not read).

## §5 Reuse decision
| quantity | decision | reason |
|----------|----------|--------|
| the long frame, `Response`, gate logic | new, `lsms_library/crop_disposition.py` | no existing builder serves uses as rows; a new module keeps the fingerprint to the participating countries |
| ids, crop labels, units, 9999 mask, record filter | reuse (country decoders) | the two tables must decode a record alike, or I3 fails |
| Burkina state fold | restated (two lines) | the original lives in a script |
| Burkina crop label of codes 55/58/64 | reuse `derive_crop_code_label`; new key `Burkina_Faso::crop_disposition::crop-code-from-roster-text` | a derived value carries its table's key |
| a sale's kilograms (Q1) | reuse crop_production's functions; sibling keys `<C>::crop_disposition::sold-kg-estimate` / `Burkina_Faso::crop_disposition::emc-plate-kg`, same `function:` | the key grammar has the table in its middle slot and `records_for(country, table)` filters on it, so the crop_production key on this table would list `columns: []` and be absent from `Country.derivations('crop_disposition')`; a `tables:` field would be unruled framework work (§6 Q13) |

## §6 Open questions for the human
None blocks this PR; each is built one way and named here so it can be ruled.
Q1, Q2, Q10, Q11 and Q12's `Value` item were RULED on 2026-12-21 (§1); Q13-Q16 are new
with the Q1 commits.

1. **RULED (b), built in `796886a7a`.** **A sale's kilograms: as recorded, or crop_production's rules?**
   `crop_disposition.Quantity_kg` (EHCVM-2 `s16dq05c`) is served as recorded, Burkina's
   9999 masked. `crop_production.Quantity_sold_kg` serves a 0 beside a sale as NA (Mali
   `ehcvm_sold_kilograms`, Burkina `derive_sold_kg_estimate`) and fills a plate sale's
   kilograms from the 2014 EMC (Burkina `emc-plate-kg`). The two differ on 4 Mali and
   13 Burkina sales. (a) keep as recorded (built); (b) apply crop_production's rules,
   with its keys. Recommend (a): this table serves answers, crop_production is the
   derived view; I3 names every difference by its crop_production key. Cost of (b):
   17 cells and two registry entries.
2. **RULED: (b) in a follow-up PR**, with a period column too (draft below). **Ethiopia's shares (#2125's "intended sales").** W1-W3 Q22 (share of the
   production for each use, "used (or will use)") and W4/W5 Q27 (share of the CURRENT
   STOCK the household will use for each) are not served. They are not amounts of a
   use of the harvest and they have two different denominators. (a) leave out (built);
   (b) serve as rows with `Percent`, a `basis` column (`production` / `stock`) and the
   use token; (c) a sibling table. Recommend (b) in a follow-up PR, once the vocabulary
   for `basis` is ruled. #2125 is therefore "Addresses", not "Resolves".
3. **Kilos plus grams, and the Birr decimal.** W1 (every use) and W2 (sale, stock) record
   kilos and grams; crop_production's sale reads the kilo part only, and W1's sale value
   reads `ph_s11q04_a` without the "BIRR Decimal" `_b`. Built: `Quantity` = kilos,
   `Quantity_g` = grams, `Value` = Birr, as crop_production, so I3 is exact. The gram
   part is positive on 230 W1 and 182 W2 sale lines, 707 and 297 stocks (2,401 W1 rows
   over all uses; step `cdb-gram`). Ethiopia CONTENTS.org ("W1/W2 harvest and sale
   component authority", 2026-11-09, and "Held W2-W5 sale export cards", 2026-11-26)
   records the decimal's scale and the blank-component rule as UNRESOLVED (GH #1570):
   "neither a decimal denominator, blank-as-zero nor a data-rounding rule is selected".
   (a) keep (built); (b) combine, once GH #1570 rules the scale and the blank rule, in
   both tables at once. Recommend (a) now, (b) with GH #1570.
   **RULED (b) (coordinator's correction, 2026-12-21; #1959 ruling A3, 2026-12-20):**
   pending the merge of `sweep/ethiopia-followup-20261221`, whose registered functions
   and keys this table will call. Not built against the mirror's `d6cbc6b5a`: its
   `_whole_plus_part` keeps a blank KILOS blank, and the ruling as relayed serves
   grams/1000 there too, so the functions are about to change. Questions to rule
   before building (b):
   - **Key scope.** The registered entries cover crop_production's `Quantity`,
     `Quantity_sold` and `Value_sold`; here W1 carries grams on every use and W2 on the
     sale and the stock. Sibling `Ethiopia::crop_disposition::kilos-plus-grams` /
     `birr-plus-decimal` entries with the same `function:` (as Q13), each `inputs`
     callable joining the non-sold rows too.
   - **`Quantity_g`.** Once `Quantity` is kilos + grams/1000, keep `Quantity_g` as the
     recorded grams (a reader who adds the two double-counts) or drop it to NA
     (the recorded grams then live only in `derivation_inputs`). Recommend: keep it,
     with the data_info note saying `Quantity` already includes it.
   - **Placement.** The combining goes in `Ethiopia/_/ethiopia_crop_disposition.py`,
     through `UseAnswers`, not in `lsms_library/crop_disposition.py`, so Mali and
     Burkina do not re-warm again.
   - **I3 on `Value`.** That branch serves `Value_sold` NA where no value was recorded;
     this table serves `Value` 0 on a sold No (Q14). Re-check I3's value leg after the
     merge.
4. **Planned uses in W2/W3.** Their consumption, gift, repayment, feed, seed and loss
   questions ask what "was (or will be)" used; W1 and W4/W5 ask what was. Built: served
   alike, said in CONTENTS and the module. (a) keep; (b) add a column saying what the
   question covers (#2125 asks for the "source period"). Recommend (b) with question 2.
5. **A unit recorded behind a gate No** is dropped from `u` (the instrument skipped
   it), counted in `attrs['stray_units_behind_gate_no']`. (a) keep (built); (b) serve it
   in `u_native`. Recommend (a).
6. **Which uses a wave asks** is said in data_scheme.yml / CONTENTS.org, not in the
   frame: a use not asked has no row. (a) keep; (b) an `attrs` record per wave carried
   through `Feature()` (`feature._ATTRS_CARRIERS`). Recommend (b) later; it is read-path
   only.
7. **Site Q** does not screen `crop_disposition.Quantity`. Recommend adding it to
   `quantity_audit._SCREENED_COLUMNS` on a `(t, use, u, j)` ladder in a follow-up
   (read path, 0 hashes).
8. **`Value` is monetary**, so `Feature()` adds a `currency` index level (as for every
   monetary table). Stated, not a question, unless the maintainer wants the sale value
   off this table.
9. **Ethiopia section 12 and the permanent-crop window.** W1-W3 tree/fruit/root crops
   have their own module (section 12), not read; W4/W5 permanent crops answer section 11
   over a 12-month window (GH #1256), which crop_production stamps and this table does
   not. Recommend a follow-up with question 2.
10. **RULED (b), and already built** on `sweep/ethiopia-followup-20261221` (#1959 ruling
   A3; no issue to file, coordinator 2026-12-21). **Six Ethiopia sales crop_production does not serve.** A section 11 sale with a
   quantity, no positive value, and a unit other than that of the holder-crop's one
   section 9 line (W2 1, W4 4, W5 1). Each has its section 9 row; only the sale cells
   are empty there, by the rule Ethiopia CONTENTS.org states ("=Quantity_sold= on a §9
   row stays as it is: only where the sale's unit equals =u= ... Filling those rows
   would be a separate change", GH #1457). This table serves them. (a) leave
   crop_production as is (built; I3 pins the 6); (b) that separate change: serve
   `Quantity_sold` with its own `Unit_sold` on the section 9 row (the same change fills
   the 2,163 positive quantities I3 counts). Recommend (b), in the crop_production
   owner's lane. Cost: an Ethiopia re-warm.
11. **RULED (a), keep; (c) later** (follow-up drafted below). **Ethiopia W4/W5 tokens.** W4/W5 Q19 asks in-kind payment "for land, labour, or ...
   for inputs": W1-W3 split those between `given` (Q10, with gifts) and
   `input_repayment` (Q11). W4/W5 Q20 asks "other purposes (such as animal feeds, seed,
   as gift, etc.)", which holds W1-W3's `animal_feed`, `seed` and the gift half of
   `given`. Built: Q19 `paid_in_kind`, Q20 `other`, so `given`, `input_repayment`,
   `animal_feed` and `seed` have no W4/W5 rows, and a cross-wave sum of `given` is not
   comparable. (a) keep (built; the vocabulary does not pretend to a split the form does
   not make); (b) serve Q19 as `given` (the ruled one token includes in-kind payments)
   and Q20 as `other`; (c) a `use_group` column mapping each wave's questions to a
   coarser comparable set (gifts and payments / feed and seed / other). Recommend (a)
   plus (c) later. Cost of (b): relabels 16,836 W4/W5 rows (9,302 + 7,534); no re-warm beyond Ethiopia.
12. **Smaller choices, built one way:**
   - A line that answers no use is dropped (W1 721 lines, W4 5), as `assemble` keeps
     records answering any use. Alternative: serve them all `blank`.
   - A line with no crop code is `j = 'unknown_crop'` (144 rows; crop_production drops
     them). Alternative: drop, as crop_production does.
   - A sold `gate-no` row serves `Quantity` 0 (the ruling) and `Value` NA (as
     recorded); crop_production serves `Value_sold` 0 for a "No". Alternative: `Value`
     0 too. Recommend asking with Q1. **RULED with Q1 (coordinator's reading): `Value`
     0**, built in `796886a7a` (see Q14 for its scope).
   - Burkina 2021-22's cross-section `s16d` (`Data/Cross_Section/`, 13,171 records per
     Burkina CONTENTS.org) is not read, as crop_production does not read it: its 9999s
     await the R34 ruling ("(c) crop_production: STOPPED, panel only"). Follows that
     ruling.

13. **Q1's keys: sibling entries, not the literal crop_production keys.** The ruling
   says "the same registered keys, extending each entry's table scope to
   `crop_disposition` if needed". The registry has no table-scope field: the table is
   the key's middle slot (`country::table::name`) and `records_for(country, table)`
   filters on it, so `Mali::crop_production::sold-kg-estimate` stamped here would be
   counted in `attrs['derivations']` with `columns: []`, missing from
   `Country('Mali').derivations('crop_disposition')`, and its entry would name
   `Quantity_sold_kg`, a column this table does not have (`derivation_inputs(key)`
   would still work). Built: three sibling entries,
   `Mali::crop_disposition::sold-kg-estimate`,
   `Burkina_Faso::crop_disposition::sold-kg-estimate` and
   `Burkina_Faso::crop_disposition::emc-plate-kg`, each with the SAME `function:` as
   its crop_production twin (a config test pins the equality), `columns:
   [Quantity_kg]`, and an `inputs` at this table's (t, i, crop) grain (crop_production's
   own, with `plot_id` dropped; each joins its keyed rows exactly, 1,136 / 1,533 / 4).
   As the earlier `crop-code-from-roster-text` sibling. (a) keep (built); (b) the
   literal keys with a loader change: an optional `tables: {crop_disposition:
   [Quantity_kg]}` field read by `records_for` and `summary_for_frame` (read-path, about
   15 lines in `derivations.py` plus tests; hash cost unmeasured, expected 0); (c) the
   literal keys with no loader change, accepting `columns: []`. Recommend (a); (b) if
   one key per construction across tables is wanted corpus-wide.
14. **The sold "No" `Value` 0 is applied in the shared module, so Ethiopia too.** The
   coordinator's reading arrived inside Q1 (EHCVM-2), but the rule is stated for "a sold
   `gate-no` row" and the table is one contract: `use_rows` serves `Value` 0 behind a
   No on every use that asks a value (only `sold`, in all three countries). Ethiopia:
   31,360 rows move NA -> 0 (Mali 3,928, Burkina 5,055); Ethiopia's crop_production
   serves a recorded No as 0 sold on its W1 section 12 rows (R31, GH #1570: "the 2,397
   recorded Q6=No part-A rows are served as 0 sold"), and nowhere in EHCVM-2. (a) keep
   (built); (b) EHCVM-2 only. Recommend (a).
15. **`Quantity_kg` on a sold "No" stays NA**, not 0: no file holds kilograms there
   (measured: 0 of 3,928 / 5,055 / 31,360) and crop_production serves no kilograms on a
   non-sale. (a) keep (built); (b) 0, by the same reading as `Value`. Recommend (a):
   `Quantity` 0 already says "nothing sold".
16. **#1964's `additive:` flags.** `sweep/framework-small-20261221` (#1964, ruled
   2026-12-21) declares the columns `labels=` may SUM when a relabel gives two crops one
   key, for crop_production and plot_inputs. `crop_disposition` has a crop level and
   accepts `labels=`, but declares no `additive:` flag, so after #1964 a relabel that
   merges two crops leaves the group as it is. Its `Quantity`, `Quantity_kg`,
   `Quantity_g` and `Value` would be the candidates (`Percent` is not additive). Not
   this PR's to decide; a note for that lane (merge-tree: the two branches conflict in
   `data_info.yml` only by position).

---
### Measurements

All cold, each step in its own private data root on n0168.savio4 (job 43569066),
`--export=NONE`. Lane scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-cdb/`.

**EHCVM-2 (#2015), Country API, at `b1e6f2171` (step `cdb-fr2-head`, measure_ehcvm2.py):**

| | Mali 2021-22 | Burkina Faso 2021-22 |
|---|---|---|
| records (household x crop) | 5,068 | 6,603 (1,164 crop-less placeholders out) |
| rows | 20,272 | 26,412 |
| consumed | reported 5,068 (4,071 > 0, 997 zero) | reported 6,586, coded 17 |
| given | reported 5,068 (1,975 > 0, 3,093 zero) | reported 6,601, coded 2 |
| sold | reported 1,140, gate-no 3,928 | reported 1,545, gate-no 5,055, coded 3 |
| stored | reported 3,271, gate-no 1,797 | reported 5,129, gate-no 1,466, gate-yes-blank 8 |
| I3 sold identity (one-to-one on (i, crop)) | 1,140 matched; Quantity, Unit, Value equal; 4 kg differ (crop_production's 0 -> NA) | 1,548 matched (incl. 3 coded quantities with values); 13 kg differ (0 -> NA, `emc-plate-kg`) |
| I2 derived totals = one-unit sums | 3,360 | 3,955 |
| I4 unknown never a number | 0 | 0 |
| #2015 filter (household-crops / >1 unit / one unit) | 4,528 / 1,168 / 3,360 | 6,209 / 2,257 / 3,952 |

**Every other Mali and Burkina table frame-equal to base** (`frames_dump.py` at
`8034b77db` vs `b1e6f2171`, `frames_cmp.py`, step `cdb-cmp1`): 47 of 47 existing
tables `assert_frame_equal` (Mali 23, Burkina 24, every table of their schemes, derived
ones included); the 2 others are the new `crop_disposition` tables.

**Hash footprint** (`scripts-ugr/hashprobe.py`, base development `8034b77db`):
- #2015 commits alone (`bc900bf52`): tables 51 of 561 = Mali 24/24 existing + new,
  Burkina 25/25 existing + new; waves 56 of 2,352 = Mali 24 of 96 and Burkina 25 of 75
  (every table's 2021-22 wave key) + 7 new keys; btf 1 (the new `crop_disposition` key);
  fwimp 0 of 38. No other country.
- With Ethiopia (`7abf22ba8`): tables 77 of 562 = Mali 25, Burkina 26, Ethiopia 26 (all 25
  existing + new); waves 186 of 2,357 = Mali 28, Burkina 28, Ethiopia 130 (all 125
  existing + 5 new); btf 1 of 46 (new key); fwimp 1 of 38 (Ethiopia: its new module imports
  `lsms_library.crop_disposition`). EthiopiaRHS and every other country unmoved.
- Positive control (a no-op statement inside `crop_disposition.assemble`): tables 77
  (Mali 25, Burkina 26, Ethiopia 26), waves 181, fwimp Ethiopia 1, btf 0 -- the shared
  module is in exactly the three countries' fingerprints. A module-level no-op moved
  nothing (`_build_registry._norm`).

**Mutants** (`mutants.sh`, step `cdb-mut3` at `5b90012f0`): baselines pass (config 34,
full 48). All 10 killed:

| mutant | tier | result |
|---|---|---|
| drop-use | config | 1 failed |
| gate-no-as-na | config | 3 failed |
| unit-in-index | config | 4 failed |
| coded-as-zero | config | 4 failed |
| no-record-filter | config | 1 failed |
| gate-no-as-blank | config | 4 failed |
| gate-ignored | config | 7 failed |
| bf-9999-not-coded | data | 1 failed |
| mali-stored-dropped | data | 1 failed |
| sold-value-wrong-var | data | 1 failed |

**Tests** (step `cdb-test1` at `b1e6f2171`, `-n 3 --dist=loadfile`): 592 passed, 3 failed
-- the two use x Response count tests (StringDtype NA vs nan in `assert_series_equal`;
fixed in `5b90012f0`, which compares plain dicts) and
`test_derivations.py::test_nothing_in_a_data_scheme_names_a_derivation` (a
`Derivation:` column under the country scheme; removed in `97cc51abe`). Rerun at the head
`d4e3319ca` (step `cdb-test2`, targeted data tier; step `cdb-cfg2`, the whole config
tier): see "Final runs" below.

**Ethiopia section 11 (#2125), Country API, at `e5b16f7b2` (step `cdb-eth3`,
`measure_eth.py`; I3 from the `cdb-efr-head` pickles, `i3_eth.py`, step `cdb-i3e2`):**
- 310,184 rows; records 8,505 / 9,474 / 8,167 / 9,302 / 7,534 (W1 drops 721 lines that
  answer no use, W4 5). Counts by wave, use and Response: CONTENTS.org entry and
  `ETHIOPIA_EXPECTED` in the tests. Sold gate-no = the CONTENTS "No, both blank"
  column line for line (6,709 / 6,978 / 6,181 / 6,724 / 4,768).
- I4: 0 numbers on an unknown; gate-no is 0 with no unit, 0 strays served.
- I3 at (t, i, holder, crop): 11,408 keys, Birr equal on all (37,165,521.45 both sides),
  0 crop_production section 11 sales missing here, 6 sales here not in crop_production
  (§6 question 10). Quantity equal on 9,277 of 9,278 (key, unit) cells crop_production
  serves; the 1 is a folded `Leafy Greens` label. 2,163 positive quantities here have no
  crop_production quantity (its unit rule; 942 / 381 / 363 / 477, W2-W5).
- `Feature('crop_disposition')` over the three countries: 356,868 rows (Ethiopia
  310,184, Burkina 26,412, Mali 20,272), index (country, t, v, i, plot_id, j, season,
  production_obs, use, currency), no NA index level, plot_id 'Farm-level' on every row.
- Every existing Ethiopia table frame-equal to base: 24 of 24 (`cdb-efr-base` at
  `8034b77db` vs `cdb-efr-head` at `e5b16f7b2`, step `cdb-ecmp`).
- Hash: re-probed at `d4e3319ca` (step `cdb-hash-f`), identical to `7abf22ba8`'s figures
  above (tables 77, waves 186, btf 1, fwimp 1; control 77 / 181 / 0 / 1).

**Ethiopia mutants** (`mutants_eth.sh`, step `cdb-emut` at `d4e3319ca`): baseline 12
passed; all 7 killed. Config: `eth-given-is-q11`, `eth-stock-ungated`,
`eth-w1-asks-consumed` (1 failed each). Data (`LSMS_NO_CACHE=1`): `eth-grams-added`,
`eth-w45-value-wrong-var`, `eth-household-not-holder` (1 failed each, in I3);
`eth-line-suffix-dropped` is stopped by the builder's own refusal of a repeated (record,
use), an error in the fixture rather than a test assertion. With the EHCVM-2 ten: 17
mutants, 16 killed by an assertion and 1 by the builder's refusal.

**Intermediate commits.** `0e0c1834f` and `7abf22ba8` raise on an Ethiopia build (`t`
read as a column; a W3 repeated line); fixed in `7abf22ba8` and `e5b16f7b2`. Not a
bisect target for Ethiopia `crop_disposition`.

**Final runs:**
- `cdb-test2` at `d4e3319ca` (`-n 4 --dist=loadfile`): `test_crop_disposition.py` (both
  tiers), `test_schema_consistency`, `test_derivations`, `test_feature_canonical_index`,
  `test_feature_required_index`, `test_burkina_faso_2021_crop_production`,
  `test_gh1437_mali_harvest_total`, `test_no_v_join_declarative`,
  `test_ethiopia_crop_production_1253_sect11_sales`,
  `test_ethiopia_crop_production_observations`,
  `test_gh1917_ethiopia_shocks_occurrence`: **698 passed, 3 skipped, 0 failed**.
- `cdb-der` at `547c651f5`: the new Burkina key test and the registration tests, 18 passed.
- `cdb-cfg2` at `d4e3319ca`: the whole config tier (`-m "not requires_s3"`, `-n 4`):
  21,110 passed, 43 skipped, 5 xfailed, **1 failed**:
  `test_feature_vocabulary.py::test_every_declared_source_feature_is_in_the_vocabulary_or_is_a_known_local_table`,
  the >= 3-declarers ratchet, which this table now meets. Fixed in `b52bff6d1`
  (`crop_disposition` in `Feature Vocabulary`, with its reason); `cdb-voc` at
  `b52bff6d1` (after the development merge): `test_feature_vocabulary`,
  `test_coverage_matrix`, `test_crop_disposition`, `test_schema_consistency`,
  `test_derivations`, `test_partial_input_plots` config tier, 494 passed. The coverage
  matrix gains a `crop_disposition` column (other countries `undeclared`);
  `.coder/coverage/latest.csv` is not regenerated here.
- `cdb-fin` at `e4c5c41ee` (final code head): `test_crop_disposition.py` (both tiers),
  `test_gh846_tanzania_food_price_capability`, `test_nonfood_expenditures_schema`,
  `test_capability`, `test_feature_vocabulary`: **122 passed, 1 skipped, 0 failed**.

**Merge-tree at the final head** (`git merge-tree --write-tree`, head `e4c5c41ee`, which
contains GitHub development `386659e7c`; every `origin/sweep/*` branch ahead of its
merge base that touches Mali, Burkina, Ethiopia, `data_info.yml` or this lane's files):
- clean: `agw-docs`, `agw-ehcvm-malawi` (`a8401c8e3`: #2203 only; the #2202 withhold
  has not landed there, and its Burkina 2018-19 edits touch nothing this table reads),
  `agw-nigeria-niger`, `agw-participation-note`, `agw-uganda`, `ehcvm-b`,
  `ethiopia-followup`, `framework-small`, `mali-sex-2168`, `missing-code-decisions`,
  `plot-labor-keys`, `tanzania-nps-plots`.
- conflict, this branch's doing, each trivial:
  - `agw-consumption-20261221`: `data_info.yml` `Feature Vocabulary`, both branches add
    an entry after `community_prices` (`consumption`, `crop_disposition`): keep both.
  - `framework-20261220`, `framework-g123-20261220`, `framework-g13-fix-20261221`:
    Burkina CONTENTS.org, two end-of-file appends: keep both.
  - `crop-kg-20261221`: Burkina and Mali CONTENTS.org end-of-file appends (keep both);
    its AGENTS.md and Ethiopia CONTENTS.org conflicts are with development itself.
- `followups-20261219`, `review-followups-20261219` conflict with development itself,
  in files this branch does not touch.

---
### Measurements: ruling Q1 (commits `796886a7a`, `13d93674d`, `a04efc4fa`; merge `988164471`)

All cold, private data roots, n0168.savio4 (job 43569066). Scripts `q1_dump.py`,
`q1_cmp.py`, `mutants_q1.sh` in `scripts-cdb/`.

**Before and after** (`cdb-q1-base` at `7cdf5c480`, `cdb-q1-head` at `796886a7a`,
compared by `cdb-q1-cmp`): `crop_production` frame-equal in all three countries (Mali
2021-22 7,498 rows, Burkina 2021-22 9,118, Ethiopia 98,350). `crop_disposition` keeps
its index and columns (Mali 20,272, Burkina 26,412, Ethiopia 310,184 rows; rows by use x
Response unchanged), and every cell that moved is on a `sold` row, in `Quantity_kg`,
`Value` or `Derivation`:

| | Quantity_kg | Value (gate-no, NA -> 0) | Derivation |
|---|---|---|---|
| Mali | 4 (a recorded 0 beside a sale -> NA) | 3,928 | 1,136 NA -> `sold-kg-estimate` |
| Burkina Faso | 13: 7 reported and 2 coded-quantity sales 0 -> NA; 4 plate sales filled (2 over a recorded 0, 2 over a blank) | 5,055 | 1,537: 1,460 + 1 coded `sold-kg-estimate`, 72 joined to `crop-code-from-roster-text`, 4 `emc-plate-kg` |
| Ethiopia | 0 | 31,360 | 0 |

**I3 at head** (`cdb-q1-head`): Mali 1,140 sales matched one to one, quantity, unit and
value equal, **kilograms differ on 0** (4 before); crop_production's
`sold-kg-estimate` on 1,136 sales, this table's sibling on the same 1,136, 0 disagree.
Burkina 1,548 matched, **kilograms differ on 0** (13 before); `sold-kg-estimate` 1,533 =
1,533, plate sales (crop_production: `Unit_sold` Plat yorouba with kilograms and no
`sold-kg-estimate`, carrying `emc-plate-kg`) 4 = 4, 0 disagree. No keyed sold row
outside the sales. A sold `gate-no` row carries no kilograms (0 of 3,928 / 5,055 /
31,360); no other use carries a value or a key of the sale. Each sibling's `inputs`
joins its keyed rows exactly (Mali 1,136; Burkina 1,533 and 4; unique on (t, i, crop)).

**Hash footprint** (`hashprobe.py`, base `7cdf5c480` vs `13d93674d`, steps
`cdb-hash-q1b` / `-q1h`): tables 77 of 562 (Mali 25, Burkina 26, Ethiopia 26: every
table of the three), waves 181 of 2,357 (25 / 26 / 130), btf 0 of 46, fwimp 1 of 38
(Ethiopia). Positive control (a no-op in `crop_disposition.assemble` at `13d93674d`,
`cdb-hash-q1c`): the same 77 / 181 / 0 / 1. No other country moves. The later commits
touch only CONTENTS.org, the canonical `data_info.yml`, SkunkWorks and this ledger.

**Mutants** (`mutants_q1.sh`, step `cdb-q1-mut` at `13d93674d`): baselines pass (config
48, data 16). 11 of 11 killed:

| mutant | tier | result |
|---|---|---|
| value0-dropped (no Value 0 behind a No) | config | 1 failed |
| value0-to-gate-yes-blank | config | 1 failed |
| value0-to-every-use (stored too) | config | 1 failed |
| value0-overwrites-recorded (a value behind a No) | config | 1 failed |
| use-key-replaces-record-key (no union) | config | 1 failed |
| registry-columns-drift (Mali sibling names `Quantity_sold_kg`) | config | 1 failed |
| mali-kg-mask-removed (raw `s16dq05c`) | data | 2 failed |
| bf-plate-skipped | data | 2 failed |
| bf-plate-overwrites-recorded (fill over a recorded total) | data | 1 failed |
| key-on-every-use (sale key on all four uses) | data | 1 failed |
| bf-sold-kg-unmasked (`_s16d_quantity` in place of `derive_sold_kg_estimate`) | data | 1 failed |

**Every other table, re-measured at the Q1 head** (`cdb-q1-fr`: `frames_dump.py` at
`a04efc4fa`, cold, compared by `frames_cmp.py` with the `8034b77db` base dumps
`cdb-fr2-base` and `cdb-efr-base`): Mali and Burkina 47 of 47 existing tables equal,
Ethiopia 24 of 24; `crop_disposition` new in each (Mali 20,272, Burkina 26,412,
Ethiopia 310,184 rows).

**Tests**: `cdb-q1-test` at `13d93674d`, `test_crop_disposition.py` (both tiers) and
`test_derivations.py`: **115 passed**. At the merge head `988164471`:
`cdb-q1-mtest` (`test_crop_disposition`, `test_derivations`, `test_feature_vocabulary`,
`test_burkina_faso_2021_crop_kg`, `test_mali_crop_sold_kg`): **168 passed**;
`cdb-q1-cfg` (the whole config tier, `-m 'not requires_s3'`, `-n 8 --dist=loadfile`):
**21,368 passed, 43 skipped, 4 xfailed, 0 failed** (the
`test_feature_vocabulary` failure of the `d4e3319ca` run is gone).

**Across the #2202 withhold** (`cdb-i5-agw`: `d8442b649` with
`origin/sweep/agw-ehcvm-malawi-20261221` `c762f6416`, which carries `4b77077b9`, merged
in the step's clone, built cold): Burkina I5 **0**, I2 3,952 totals compared, 0
unequal; I3 1,545 positive sales = 1,545. Mali I5 0, I2 3,360 / 0, I3 1,140 = 1,140.
`test_crop_disposition.py` both tiers on the merged tree: **68 passed**.
Before and after, measured (`withheld_check.py` + `i5_merge.py`; `cdb-wh-u` at
`1e8d4c90d` unmerged, `cdb-wh-m` at `1e8d4c90d` with `c762f6416` merged):

| Burkina 2021-22 | unmerged | merged |
|---|---|---|
| crop_production rows keyed `harvest-from-dispositions` | 3,955 | 3,952 |
| rows keyed `blank-stock-total-withheld` (all `Quantity` NA) | 0 | 3 |
| I5 (live totals past a coded or `gate-yes-blank` use) | 3 | 0 |
| I2 (totals = this table's positive sums) | 3,955, 0 unequal | 3,952, 0 unequal |

The 3 withheld rows, as served: `227017` Sorgho plot `1_2`, `2350148` Maïs `2_2`,
`393087` Niébé `2_3` (the AgW commit names them by their raw ids 227034, 235039,
393096). `i5_merge.py`'s "withheld (Quantity NA) 0" line selects on
`harvest-from-dispositions`, which the withheld rows do not carry, so it counts nothing
on either side. The AgW lane's `tests/test_gh2202_burkina_blank_stock.py` on the merged
tree: **8 passed**. The merge was clean (data_scheme.yml and the 2021-22 `mapping.py`
auto-merged; the leaf pin serves the withhold).

**Merge-tree** (`988164471`, which contains GitHub development `d84f5ee6d`; the merge's
one conflict, Burkina CONTENTS.org end-of-file, resolved keeping both; every
`origin/sweep/*` branch ahead of its merge base touching Mali, Burkina, Ethiopia, Uganda,
`data_info.yml`, the registry or this lane's files, fetched 2026-12-21 17:25):
- clean: `agw-docs`, `agw-ehcvm-malawi` (`f2e8ce709`, which now carries the #2202
  withhold, `4b77077b9`; I5 allows 0 or 3, and I2 skips a withheld (NA) total; the
  merged tree is built in `cdb-i5-agw`, above), `agw-nigeria-niger`,
  `agw-participation-note`, `agw-uganda`, `cache-20261220`, `ehcvm-b`,
  `ethiopia-followup`, `missing-code-decisions`, `plot-labor-keys`, `uganda-u15`.
- conflict, this branch's doing, each by position:
  - `agw-consumption-20261221`: `data_info.yml` `Feature Vocabulary` (keep both, as before).
  - `framework-small-20261221`: `data_info.yml` Columns, its new `crop_production`
    `additive:` block (#1964) and this table's block at the same place: keep both (§6 Q16).
  - `crop-kg-20261221`: Mali CONTENTS.org end-of-file (keep both); its AGENTS.md,
    Burkina and Ethiopia CONTENTS.org, `transformations.py` and `test_crop_kg_factor.py`
    conflicts are with development itself.
- conflict with development itself, in files this branch does not touch:
  `followups-20261219`, `review-followups-20261219` (Uganda CONTENTS, metrology),
  `framework-20261220` (its ledger), `tanzania-nps-plots` (a Tanzania test).

### Uganda #2108: orientation (measured 2026-12-21; nothing built, by the coordinator's order)

Cold, private roots, at `d8442b649`: `ug_probe.py` (step `cdb-ug-probe`) and `ug_dup.py`
(`cdb-ug-dup3`) in `scripts-cdb/`. Uganda CONTENTS.org read in full; it names no
disposition variable (only "Q3e and Q6-Q12 are not served (U16, #2108)").

- **Served crop_production keys without `u` and `condition`:** unique in every wave x
  season (2005-06 to 2019-20) except **2019-20 B: 6 rows**. No `production_obs` carries
  a `/row:` suffix anywhere.
- **The 6 are three pairs of 2019-20 `agsec5b` slot-1 records**, each one household x
  parcel x plot reporting crop codes 811 and 812, which `harmonize_crop` folds onto one
  `Coffee`; the pairs differ in harvest unit (`s5bq06b_1` 10 vs 12, 10 vs 22, 10 vs 12;
  condition `s5bq06c_1` 44 on all six). crop_production tells them apart only by `u`.
  Rows 1068/1069 (household `1d2ab5a3...`, parcel 5), 3256/3263 (`58cb595b...`, parcel
  5), 3260/3266 (same household, parcel 3). In crop_disposition `u` is a column, so the
  index repeats and `assemble` refuses. **A stop-question for the Uganda PR** (not
  patched): (a) crop_production's own rule on this table's key, the `/row:<ref>:<n>`
  suffix on the repeated records only (6 keys then differ from crop_production's; I3
  joins them on the bare token); (b) crop_production's `production_obs` made unique
  without `u` / `condition` (its lane; 6 keys move there); (c) keep the crop code
  apart in `j` for these (a `harmonize_crop` change). Recommend (a).
- **Every measured, crop-bearing record** (Q6 after the 2009-10 99999 sentinel, Q7a or
  Q8) of every wave, visit and slot is in served crop_production under
  (t, plot_id, j, season, production_obs) built from `uganda.py`'s own helpers
  (kept = found: 134,164 records, every served row of 2009-10 to 2019-20).
- **Use columns** (no tier-A decode on any): consumed Q13, given Q12, processed Q14a,
  feed Q14b (`a5?q114b` in 2011-12 A and 2015-16 A and B), seed Q15, lost % Q16.
  **Stored is Q22 in 2009-10 and 2010-11** (their Q21 is a code, max 4: the main purpose
  of storing, 1-4, by the 2010-11 form), and **Q21 from 2011-12** (Q22 is then the
  reason for no harvest, codes 1-6; 2019-20 A max 96). 2015-16 ships Q22 all blank.
  2018-19 A ships only Q12 of the uses (asked-not-distributed); 2018-19 B and 2019-20
  ship two slots each (`_1`, `_2`), the `_11` / `_21` PART slots excluded (#647).
- **Codes in the use columns:** 98 or 99 in Q13 consumed in every wave (1-6 cells),
  98/99 in a few Q14a/Q16/Q21 cells; **99999 in 2010-11 A Q15 seed, 28 cells** (Q7,
  unruled). Large given values: 2009-10 A Q12 max 80,000.
- **Crop-less records answering something** (crop_production drops a NA `j`; the same
  rule is proposed): 2009-10 A 13, B 5; 2013-14 A 6, B 8; 2015-16 A 2, B 8.
- **Use-only records** (a use answered, no Q6/Q7a/Q8; not in crop_production): provisional
  2009-10 A 27, B 20; 2010-11 A 186; 2011-12 B 1; 0 elsewhere (the 2009-10/2010-11
  figures counted the Q21 purpose code as a use; to re-measure at build).
- **Value-only sales** (Q8 with Q7a blank; all in crop_production as `Value_sold`):
  2009-10 A 1, B 3; 2010-11 A 5; 2013-14 B 29; 2015-16 B 12. `responses()` reads a value
  as no amount, so the sold row would be `blank` with `Value` served; a record answering
  nothing else would get no row (to count at build). A question for the Uganda PR.
- **The seven `crop_production.py` wave scripts** differ only in paths, `status=`
  (absent in 2009-10 and 2010-11) and **2015-16's x100 of `a5aq8` / `a5bq8` (#829),
  which lives in the script**: a disposition builder must apply it through one function
  both call (`test_gh1281_uganda_legacy_crop_wave` stubs `a5aq8`/`a5bq8` for it).
- **Pins:** Uganda's `Independent Wave Leaves` pins `_/Makefile` and the `plot_features`
  scripts, not crop_production: a YAML-path table with a hook leaves it alone.

### Draft PR body (unposted)

Title: crop_disposition: a cross-country table of what households did with their harvest

Resolves #2015. Addresses #2125. Addresses #2108.

Registers `crop_disposition` (rulings @ligon 2026-12-21): one row per source record
and per use the instrument asks of it; `u` and `condition` are columns; `Response`
says what the file holds (`reported`, `gate-no` served as Quantity 0,
`gate-yes-blank`, `coded`, `blank`, `contradicts-gate`); sold rows included and tested
against `crop_production`'s sales. Shared code in `lsms_library/crop_disposition.py`.

- **Mali and Burkina Faso 2021-22** (`s16d`, #2015): consumed, given, sold, stored.
  Reproduces #2015's filter (Mali 4,528 / 1,168; Burkina 6,209 / 2,257). Sold rows
  equal crop_production's sales one to one (Mali 1,140, Burkina 1,548): quantity,
  unit, value and kilograms, key for key. Burkina's 8 stocks answered Yes with no
  amount are `gate-yes-blank`, Quantity NA (#2202 is withheld in crop_production in
  another lane; the tests hold on both sides).
- **A sale's kilograms follow crop_production's rules** (ruling Q1, 2026-12-21), by
  crop_production's own functions: Mali `ehcvm_sold_kilograms` (a 0 beside a sale is
  NA); Burkina `derive_sold_kg_estimate` (9999 and a 0 on a sale NA), then
  `derive_emc_plate_kg` for a plate sale left without kilograms. Each value carries a
  `::crop_disposition::` key, the sibling of crop_production's
  (`sold-kg-estimate`, `emc-plate-kg`) with the same registered function: the key
  grammar ties a key to one table (ledger §6 Q13). Before this, 4 Mali and 13 Burkina
  kilograms differed from `Quantity_sold_kg`; now 0.
- **A sold "No" is worth 0.** Beside its `Quantity` 0, a `gate-no` sold row serves
  `Value` 0. This is the coordinator's reading of ruling Q1 ("crop_production's
  rules" cover `Value_sold` 0 for a "No"), applied in the shared module, so in every
  country: Mali 3,928, Burkina 5,055, Ethiopia 31,360 rows. No other use asks a value.
- **Ethiopia section 11, all five waves** (#2125): every use each wave asks, by its
  questionnaire (table in Ethiopia CONTENTS). The Birr of every sale equals
  crop_production's at its (holder, crop) grain. Not served yet: the Q22/Q27 shares
  (#2125's intended sales, ruled for a follow-up PR with `basis` and period columns),
  hence "Addresses".
- Ethiopia's kilos + grams and Birr + decimal (#1959 ruling A3) follow the merge of
  the Ethiopia unit-facts PR into this branch, as new commits here (§6 Q3).
- Uganda (#2108) is the next PR, EHCVM 2018-19 the one after.

Cache: Mali, Burkina Faso and Ethiopia re-warm (every table of each: 77 of 562
`_table_cache_hash`, 181 of 2,357 `Wave._input_hash`, Ethiopia's
`framework_imports_fingerprint`); no other country.
`lsms_library/crop_disposition.py` is in every table's fingerprint of all three (the
positive control), so a later edit to it (the Uganda and EHCVM 2018-19 PRs) re-warms
them again. Every existing table of the three is frame-equal to base (71 of 71,
re-measured at the Q1 head `a04efc4fa` against `8034b77db`), and the Q1 commits move
only `sold` rows' `Quantity_kg`, `Value` and `Derivation` (crop_production frame-equal
in all three).
Tests: `tests/test_crop_disposition.py` (config tier + `requires_s3`); 28 mutants
killed (one by the builder's refusal of a repeated record). Ledger:
`.coder/ledger/sweep-crop-disposition-20261221.md` (§6: Q1, Q2, Q10, Q11 ruled; Q13-Q16
new, none blocking).

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---
### Draft residuals (unposted)

1. **#2125 comment.** "Section 11's realized uses are served by `crop_disposition`
   (PR ...). Not yet: the shares (W1-W3 Q22 of production, W4/W5 Q27 of the current
   stock), the section 12 dispositions of W1-W3 tree and root crops, and a column
   for the W2/W3 'was (or will be)' wording. Proposal in the ledger §6 Q2, Q4, Q9."
2. **WITHDRAWN (coordinator, 2026-12-21): do not file.** The change is #1959 ruling A3,
   built on `sweep/ethiopia-followup-20261221`. Kept below only as the record of what I3
   measured before that branch.

   > Title: Ethiopia crop_production: a §11 sale in another unit than its §9 row loses
   > its quantity
   >
   > Ethiopia CONTENTS.org (GH #1457) places a §11 sale's `Quantity_sold` on the
   > holder-crop's one §9 row only where the sale's unit equals that row's `u`;
   > otherwise the row keeps the sale's `Value_sold` and its `Quantity_sold` stays
   > empty ("Filling those rows would be a separate change").  Ruling @ligon
   > 2026-12-21 (Q10 of the crop_disposition lane): make that change.  Serve
   > `Quantity_sold` with its own `Unit_sold` on the §9 row, whatever `u` is, as
   > `Unit_sold` already exists for exactly this.
   >
   > What moves, measured by `crop_disposition`'s I3 (PR #2237, cold): 2,163 positive
   > §11 sale quantities have no crop_production quantity (W2 942, W3 381, W4 363, W5
   > 477), and six §11 sales are not served at all, being quantity-only (no positive
   > value): W2 `12030100704038` Sorghum; W4 `031301088800401013` Rue,
   > `070108088800802014` Enset, `070702088802709104` Sorghum, `120401088801403013`
   > Banana; W5 `070702088802709044` Coffee (household ids as served).  After the
   > change, `tests/test_crop_disposition.py::TestServedEthiopia::test_I3_sold_identity`
   > should be tightened: `ETHIOPIA_SALES_NOT_IN_CP` to 0, and quantity equality on
   > every (key, unit).
   >
   > Cost: an Ethiopia re-warm.  Check `KgFactor_sold` / the sale kilograms where the
   > unit is not the harvest's, and the one W4 `Leafy Greens` cell where two codes fold
   > onto one crop (15 vs 16).

3. **New issue: Site Q for crop_disposition.Quantity** (§6 Q7).
4. **#2015 comment, after merge:** the counts table above, and that a sale's kilograms
   follow crop_production's rules (ruling Q1), so they equal `Quantity_sold_kg`.
5. **Follow-up PR draft (ruling Q2, 2026-12-21): the shares.**

   > Title: crop_disposition: serve the shares a use is asked as (Ethiopia §11 Q22, Q27)
   >
   > Ruling @ligon 2026-12-21: serve the share questions as rows with `Percent`, a
   > `basis` column and a period column.  Ethiopia W1-W3 Q22 asks, per use, the share
   > of the PRODUCTION "used (or will use)"; W4/W5 Q27 asks the share of the CURRENT
   > STOCK the household will use for each purpose.  Proposed:
   > - `basis` (str, closed vocabulary): `production` (W1-W3 Q22), `stock` (W4/W5 Q27);
   >   NA on an amount row (every row served today).
   > - a period column, say `period` (closed): `realised`, `planned`, and
   >   `realised-or-planned` for a question that asks both (W2/W3 "was (or will be)";
   >   this also answers §6 Q4 (b) for the amount rows: W1 and W4/W5 `realised`, W2/W3
   >   `realised-or-planned`); W4/W5 Q27 `planned`.
   > - a share row is one row per (line, use) in the use vocabulary already served,
   >   with `Percent` and no `Quantity` (NA, `Response` from the share's own answer);
   >   since an amount row and a share row of the same (line, use) would collide on the
   >   index, the index (or `production_obs`) needs a distinguishing level: decide
   >   between a `basis` INDEX level and a separate use token family. Open for the
   >   maintainer before building.
   > - Ethiopia section 12 (W1-W3 tree, fruit and root crops) and the W4/W5
   >   permanent-crop 12-month window (§6 Q9) ride with this PR.
   > Cost: an Ethiopia re-warm, and Mali/Burkina if the shared module changes.
6. **Follow-up draft (ruling Q11, 2026-12-21, "keep as built" plus later): a
   `use_group` column.**

   > Title: crop_disposition: a `use_group` column comparable across instruments
   >
   > `use` is served as each instrument asks it (Ethiopia W4/W5 Q19 `paid_in_kind` and
   > Q20 `other` regroup W1-W3's `given`, `input_repayment`, `animal_feed` and `seed`),
   > so a cross-wave or cross-country sum of one `use` token is not comparable.  Add a
   > column (not an index level) mapping each (country, wave, use) to a coarser set that
   > every instrument can be folded into without re-cutting a question, e.g.
   > `consumed`, `sold`, `stored`, `transfers and payments` (given, input_repayment,
   > paid_in_kind), `farm inputs` (seed, animal_feed), `lost`, `processing`,
   > `other`.  The mapping is per (country, wave) in data_scheme.yml or a
   > `categorical_mapping` table, so W4/W5 `other` (which holds feed, seed AND gifts)
   > can be its own group rather than a wrong one.  Read-path only if computed at
   > read time.  Vocabulary to be ruled before building.
