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

Coordinator, 2026-12-21, after the Ethiopia PR #2244 opened (head `59a212741`):
- **Q3 (b): go ahead.** Merge `59a212741`, then sibling `Ethiopia::crop_disposition::`
  entries calling the same functions, their `inputs` joining the non-sold rows too;
  `Quantity_g` stays the recorded grams; the combining code in
  `ethiopia_crop_disposition.py`. Re-base I3 (the 6 to 0, or name the residual); check
  the Value 0 vs `Value_sold` NA leg. Built: round 2 below.
- **Q13-Q16 accepted as proposed.** Q16 (`additive:` flags) waits on framework-small's
  PR B; a note there, nothing here.
- **Uganda (#2108) stop-question: (a).** crop_production's own `/row:` suffix on just
  its 6 records (2019-20 visit B, codes 811/812 to `Coffee`), said in CONTENTS and the
  PR body. Not started: the Uganda PR waits until #2237's round 2 is pushed.

Review round 1 (`ad48e421`, REQUEST_CHANGES on `7cdf5c480`), folded into round 2 with
Q1 and Q3 (b) by the coordinator's order: merge-tree; I3 pins the crop state (and the
reviewer's mutant dies); a two-country Feature test with a parquet round trip, a
mixed-plots / unfinished-crops test and the §4 recipe as a tested helper, keeping
"Resolves #2015" with Site Q and the attrs carrier listed as deferred; `Quantity_kg`
zeros by the coordinator's reading (Burkina's 2 coded sales NA, Ethiopia W2 "Kgs." 0
NA beside a positive quantity or on a blank row, the rest disclosed); the minor items.
Mapped finding by finding in "Round 2" below.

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
Q1, Q2, Q3, Q10, Q11 and Q12's `Value` item were RULED on 2026-12-21 (§1); Q13-Q16,
new with the Q1 commits, were accepted as proposed the same day (Q16 waits on
framework-small's PR B). Still open: Q5; Q4 and Q9 ride with Q2's follow-up; Q6 and Q7
are listed as deferred under #2015 in the PR body; Q8 is a statement.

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
   **BUILT in round 2 (`8d7db5ec5`), as the four bullets below propose (accepted
   2026-12-21): sibling keys, `Quantity_g` kept, the code in the Ethiopia module, I3
   re-based (6 -> 0; the 58 residual cells are crop_production's own
   `hh-crop-sale-two-units`).**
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
   only. **Filed as #2264** (the coordinator, 2026-12-22).
7. **Site Q** does not screen `crop_disposition.Quantity`. Recommend adding it to
   `quantity_audit._SCREENED_COLUMNS` on a `(t, use, u, j)` ladder in a follow-up
   (read path, 0 hashes). **Filed as #2263** (the coordinator, 2026-12-22).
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

13. **ACCEPTED (a), 2026-12-21.** **Q1's keys: sibling entries, not the literal crop_production keys.** The ruling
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
14. **ACCEPTED (a), 2026-12-21.** **The sold "No" `Value` 0 is applied in the shared module, so Ethiopia too.** The
   coordinator's reading arrived inside Q1 (EHCVM-2), but the rule is stated for "a sold
   `gate-no` row" and the table is one contract: `use_rows` serves `Value` 0 behind a
   No on every use that asks a value (only `sold`, in all three countries). Ethiopia:
   31,360 rows move NA -> 0 (Mali 3,928, Burkina 5,055); Ethiopia's crop_production
   serves a recorded No as 0 sold on its W1 section 12 rows (R31, GH #1570: "the 2,397
   recorded Q6=No part-A rows are served as 0 sold"), and nowhere in EHCVM-2. (a) keep
   (built); (b) EHCVM-2 only. Recommend (a).
15. **ACCEPTED (a), 2026-12-21.** **`Quantity_kg` on a sold "No" stays NA**, not 0: no file holds kilograms there
   (measured: 0 of 3,928 / 5,055 / 31,360) and crop_production serves no kilograms on a
   non-sale. (a) keep (built); (b) 0, by the same reading as `Value`. Recommend (a):
   `Quantity` 0 already says "nothing sold".
16. **ACCEPTED: waits on framework-small's PR B (2026-12-21); nothing here.** **#1964's `additive:` flags.** `sweep/framework-small-20261221` (#1964, ruled
   2026-12-21) declares the columns `labels=` may SUM when a relabel gives two crops one
   key, for crop_production and plot_inputs. `crop_disposition` has a crop level and
   accepts `labels=`, but declares no `additive:` flag, so after #1964 a relabel that
   merges two crops leaves the group as it is. Its `Quantity`, `Quantity_kg`,
   `Quantity_g` and `Value` would be the candidates (`Percent` is not additive). Not
   this PR's to decide; a note for that lane (merge-tree: the two branches conflict in
   `data_info.yml` only by position).

17. **Ethiopia W1 section 11 lines whose household-crop has no crop_production row.**
   3,326 2011-12 lines (3,536 over all waves) answer the sale "No" and, mostly, a
   positive stock or seed amount, for a field crop the household's crop_production does
   not carry that wave (measured in round 2, "A sold No against crop_production"). Not
   a defect of this table (it serves the lines as the file holds them); a question for
   Ethiopia's crop_production owner whether W1 section 9 misses those crops (a
   different reference period for section 11 stock, or a filter). Not investigated
   further here. **Filed as #2265** (the coordinator, 2026-12-22).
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

### Round 2: review `ad48e421` (REQUEST_CHANGES on `7cdf5c480`), rulings Q1 and Q3 (b)

New commits on the published branch, no rebase: the merge of the Ethiopia unit-facts
PR #2244 head `59a212741` (`824c5e7e8`), the merge of GitHub development `7b85e5e52`
(`3d68ca8c2`), then `8d7db5ec5`, `6cee688b8`, `46f5e65f5`, `1bb13e02d`, `30dd5eef1`,
`9344dd4b2`, `f49b1d8fb`, `108317e0c` and this ledger. Every measurement below: n0168.savio4 (job 43569066), a private data root
per step, BLAS pinned to 1, `LSMS_BUILD_WORKERS=1`. The base of every before/after is
GitHub development `7b85e5e52` with `59a212741` merged in the step's own clone (local
`72d057e85` / `382a5af1c`, one tree): development as it will be once #2244 merges,
which the coordinator merges first.

**Review finding -> commit.**

| finding | done | commit |
|---|---|---|
| 1. conflicts with development | `git merge-tree` against GitHub development `05f3ea86f` (fetched 2026-12-21 after #2239 merged at 21:21) exits 0; nothing to resolve. `7b85e5e52` is merged | `3d68ca8c2` |
| 2. sale's state unpinned | I3 compares `condition` with `Condition_sold` and `condition_native` with `condition_sold_native` on every sale, and that some sale carries a state: Mali 1,140 of 1,140 equal on both, Burkina 1,548 of 1,548. The reviewer's mutant (`s16dq05d` -> `s16dq02c`) is killed by I3 in both countries | `6cee688b8` |
| 3. "Resolves #2015" | `TestFeature` (`requires_s3`): `Feature('crop_disposition')(['Mali', 'Burkina_Faso', 'Ethiopia'])` on the canonical index plus `currency` (XOF, XOF, ETB), 20,272 / 26,412 / 310,184 rows, unique, no NA on any level, `plot_id` all `Farm-level`; units and states distinguishable (a crop with more than one `u`; Mali and Burkina more than one `condition`); a parquet round trip equal in values, columns, dtypes and index names | `6cee688b8`, `46f5e65f5`, `30dd5eef1` |
| | mixed plots and unfinished crops present and never derived (`plot_class_counts`, pinned per country) | `6cee688b8`, `46f5e65f5` |
| | the section 4 recipe as a documented helper, `overwrite_derived_total(cp, totals)`, with a test: it reproduces crop_production, doubling moves only `Quantity` on the derived rows, a kilogram total moves only `Quantity_kg`, a partial set of totals moves only those rows | `6cee688b8` |
| | deferred, listed in the PR body under #2015: Site Q coverage (§6 Q7) and the `attrs` carrier (§6 Q6) | this ledger |
| 4 (a). 2 coded Burkina sales with 0 kg | NA since Q1 (`derive_sold_kg_estimate`, `796886a7a`). I4 now pins `Quantity_kg` on coded rows: none is 0; Burkina has one coded sale with kilograms (30 kg aubergine, 90,000 CFA, keyed `sold-kg-estimate`), Mali none. Verified values of the two: 46,000 and 75,000 CFA, both `Unité` tomato | `6cee688b8`; CONTENTS `1bb13e02d` |
| 4 (b). 68 Ethiopia W2 "Kgs." cells | `derive_kgs_zero_withheld`, key `Ethiopia::crop_disposition::kgs-zero-withheld`: a 0 beside a positive quantity is NA (55), a 0 on a blank row is NA (13); the 3 blank rows with a positive "Kgs." and the 14 recorded-0 rows with a positive "Kgs." are served and disclosed; the 402 zeros beside a recorded 0 are weights and served. The coordinator's reading of the ruling | `8d7db5ec5`; pinned `46f5e65f5`; CONTENTS `1bb13e02d` |
| 4 (c). the `Quantity_kg` note | rewritten: "0 is a weight only beside a recorded 0", cross-referencing `Quantity_sold_kg` (#1711), with the Ethiopia counts | `46f5e65f5` |
| 5. Ethiopia diagnostics lost | documented, not carried: the module docstring and CONTENTS say the five-wave concat drops them and `build(t)` returns one wave with them | `8d7db5ec5`, `1bb13e02d` |
| 5. gate-no Value vs Value_sold | a CONTENTS sentence per country, with crop_production's `Value_sold` at every sold "No", by class; pinned by `test_a_sold_no_against_crop_production` and I4 | `1bb13e02d`, `46f5e65f5`, `30dd5eef1` |
| 5. 31,360 / 3,928 / 5,055 re-checked | below ("A sold No against crop_production") | measured |
| 5. `harvest-record` unreachable | the `u_source` note says so; it arrives with Uganda | `46f5e65f5` |
| 5. the `Quantity` note's NA rows | 633 now (539 percent only, 86 a grams 0 beside a blank kilos box, 8 both), not the 692 of round 1: kilos + grams moved 59 | `46f5e65f5` |
| 5. `undeclared` | the Feature Vocabulary comment uses coverage.md's "nobody has looked yet" | `46f5e65f5` |
| 5. guide feature count | `docs/guide/coverage.md` "22 features" -> 25 | `46f5e65f5` |
| 5. broken intermediates | `0e0c1834f`, `7abf22ba8` named in the PR body | this ledger |
| 3. the design note's "First PR" list | items 2 (Site Q, attrs carrier: deferred) and 5 (the recipe: a tested helper) say so; its `Quantity_kg` row covers Ethiopia's "Kgs.", and a `Quantity_g` row is added | `108317e0c` |
| (mut2, config tier) | the reviewer's mut2 was caught only by the data tier; a config test now drives a share-only and a grams-only answer through `use_rows` | `1bb13e02d` |

**Ruling Q3 (b), built.** Ethiopia's rows combine KILOS + GRAMS / 1000 and BIRR + the
decimal by crop_production's own registered functions (`ethiopia.derive_kilos_plus_grams`,
`ethiopia.derive_birr_plus_decimal`, read through the hook's helpers, so the two tables
cannot drift; a config test pins the registry `function:` equality), under sibling keys
`Ethiopia::crop_disposition::kilos-plus-grams` (W1 every use, W2 sale and stock) and
`::birr-plus-decimal` (W1 sale), whose `inputs` are exactly the section 11 lines each
keys, sold or not (`test_inputs_join_the_keyed_records`, `f49b1d8fb`; passed on the
head's root in `cdb-r2-inp`, and a mutant that admits a decimal beside a blank BIRR
adds 3 lines and is killed).
`Quantity_g` stays the recorded grams (already inside `Quantity`; the data_info note
says so). The combining sits in `ethiopia_crop_disposition.py`, so Mali and Burkina do
not re-warm for it.

**Cold re-measure** (`cdb-r2-dump`, `r2_dump.py` at `8d7db5ec5`; the later commits
change no served value): rows and `Response` counts unchanged from round 1 (Mali 20,272,
Burkina 26,412, Ethiopia 310,184; `EXPECTED` / `ETHIOPIA_EXPECTED` hold). Moved, in
Ethiopia only:

| key (rows) | 2011-12 | 2013-14 |
|---|---|---|
| `kilos-plus-grams` | 2,401 (sold 230, given 170, input_repayment 27, animal_feed 31, processed_for_sale 43, seed 1,121, lost 72, stored 707) | 479 (sold 182, stored 297) |
| `birr-plus-decimal` | sold 239 (3 decimals beside a blank BIRR stay blank) | |
| `kgs-zero-withheld` | | 68 (consumed 22, given 4, input_repayment 5, animal_feed 17, seed 11, lost 9) |

Every row with `Quantity_g` > 0 (2,880) carries `kilos-plus-grams`; a `reported` row
with NA `Quantity` is 633 (539 percent only, 86 grams 0 beside a blank kilos box, 8
both). "Kgs.": exactly the reviewer's table (55 / 13 / 3 / 14), and 402 zeros beside a
recorded 0.

**I3 re-based on #2244** (Ethiopia, at (t, i, holder, crop)): 11,415 sale keys in this
table = 11,415 in crop_production, 0 missing either way (`ETHIOPIA_SALES_NOT_IN_CP` 6
-> 0). Birr equal on every key (34 NA on both sides; total 37,165,541.63). Quantity:
crop_production serves a quantity at 11,396 cells, 0 differ; 58 positive quantities
here have none there (2,163 in round 1), all 2021-22, at 28 keys, every one of which
carries crop_production's `hh-crop-sale-two-units` (several §11 lines of one
holder-crop sold in two units: summed `Value_sold`, NA `Quantity_sold`, by #1959's
design). The residual is named, not a defect (`ETHIOPIA_TWO_UNIT_CELLS = (58, 28)`).

**A sold "No" against crop_production** (finding 5; `cdb-r2-gn`). Mali: 3,928 gate-no
rows, 3,928 keys, all in crop_production, where `Value_sold` and `Quantity_sold` are NA
on every one (crop_production serves no `Value_sold` 0 anywhere). Burkina: 5,055, the
same. Ethiopia: 31,360 rows at 31,084 (t, i, holder, crop) keys:

| crop_production at the key | keys (rows) |
|---|---|
| `Value_sold` 0 | 19,093 (19,126) |
| NA, several §9 rows of the holder-crop | 8,351 (8,550) |
| NA, one §9 row (2021-22 `Leafy Greens`, two codes folded onto one crop) | 1 (1) |
| positive: another §11 line of the key sold | 108 (147) |
| no crop_production row (3,326 of them 2011-12) | 3,531 (3,536) |

The reviewer's 29,088 is a ROW count of crop_production's `Value_sold` 0, and #2244 does
not move it (29,088 in round 1's dump and in this one; `cdb-r2-vs0`). 19,102 of those
rows sit at 19,097 of this table's sold-"No" keys (19,093 in the class above; the other 4
keys also hold a positive `Value_sold`, so they class as positive); the other 9,986 rows
are at keys where this table's sale line did not answer No (2011-12 2,787, 2013-14
3,591, 2015-16 3,601, later waves 7; 2,400 of them section 12 rows). The gap is grain
and scope, not #2244.

The 3,536 sold-"No" lines with no crop_production row at all (`cdb-r2-abs`): 3,326 are
2011-12; 2,933 of the 3,536 answer some other use with a positive amount (stored 2,511,
seed 2,377, given 378, ...), mostly field crops (maize 862, sorghum 623, teff 359); the
household is in crop_production that wave for 3,156 of them, but the household-crop is
not, under any holder (21 exceptions). Why W1 section 11 lists field crops its section 9
harvest does not serve is NOT established here; it is a remaining question (§6 Q17).

**Plot classes and the recipe** (`cdb-r2-plot`, at `6cee688b8`; household-crops, of
them with an `s16d` record here, their positive use rows): Mali unfinished crops (an
`s16c` line not "Oui" at `s16cq11`) 1,623 / 332 / 577 and mixed plots (several lines,
some recording a quantity and some not) 37 / 37 / 82, none derived in crop_production;
Burkina 739 / 206 / 307 and 22 / 22 / 38, none derived. Derived totals
3,360 (Mali; 716 carry a sale, 0 kilograms) and 3,955 (Burkina; 866 sales, 1,231
kilograms; none of the #2202 three carries a sale). The helper reproduces
crop_production exactly and moves only the cells named.

**Every other table, frame-equal to base** (`frames_dump.py`, base `cdb-r2-fbase`, head
`cdb-r2-fhead` at `30dd5eef1`, both cold; `frames_cmp.py`, step `cdb-r2-fcmp`): 71 of
71 existing tables `assert_frame_equal` (Mali 23, Burkina 24, Ethiopia 24, derived ones
included; no build error on either side); `crop_disposition` new in each (20,272 /
26,412 / 310,184). And `crop_disposition` at the head equals the `cdb-r2-dump` frames
built at `8d7db5ec5`, in all three countries: `6cee688b8` (`_as_floats`) and the later
commits change no served value.

**Hash footprint** (`hashprobe.py`, base `cdb-r2-hb`, head and control `cdb-r2-hh` at
`1bb13e02d`; every later commit, `30dd5eef1` to this ledger, touches only `tests/`,
CONTENTS.org (no hash input), `SkunkWorks/` and the ledger: `git diff --stat
1bb13e02d..HEAD`): every table of the
three countries and no other: tables 74 of 559 existing changed + 3 new (Mali 24 + 1,
Burkina 25 + 1, Ethiopia 25 + 1); waves 174 of 2,345 existing changed (Mali 24 and
Burkina 25, all 2021-22; Ethiopia 125, every wave) + 12 new (`crop_disposition` in every
wave of the three); `build_transforms_fingerprint` 0 of 45 existing (+ the new table's);
`framework_imports_fingerprint` 1 of 38 (Ethiopia). Positive control (a no-op in
`crop_disposition.assemble` at `1bb13e02d`): 77 / 181 / 0 / 1, a superset of every
changed key. No other country moves.

**Tests** (BLAS pinned, `LSMS_BUILD_WORKERS=1`, `--dist=loadfile`, output to a file):
- `cdb-r2-ftest` at `9344dd4b2`, on the head's cold-built root (`cdb-r2-fhead`), `-n 3`:
  `test_crop_disposition` (both tiers), `test_derivations`,
  `test_gh1959_ethiopia_unit_facts`, `test_mali_crop_sold_kg`,
  `test_burkina_faso_2021_crop_kg`, `test_feature_vocabulary`,
  `test_ethiopia_crop_production_1253_sect11_sales`, `test_gh1457_ethiopia_multi_plot_sales`:
  **279 passed, 0 failed**. `f49b1d8fb` adds one data test, passed on the same root
  (`cdb-r2-inp`).
- `cdb-r2-final2` at `108317e0c` (the tests of the final head), same root:
  `test_crop_disposition` (both tiers) + `test_derivations`: **132 passed, 0 failed**.
- **Across the #2202 withhold** (`cdb-r2-agw`, `-agw2`: the head merged with
  `origin/sweep/agw-ehcvm-malawi-20261221` `17fc3692f` in the step's clone, clean, built
  cold): at `287732679` the recipe test failed for Burkina (`KG_ON_DERIVED` pinned 1,231
  derived rows with kilograms; the withhold takes 3 totals out of the derived set, 2 of
  them with kilograms, so 1,229), the other 21 EHCVM2 tests passed, and the AgW lane's
  `test_gh2202_burkina_blank_stock.py` 8 passed. `108317e0c` pins the pair (derived
  rows, with kilograms), (3,955, 1,231) or (3,952, 1,229); re-run on the merged tree:
  **22 of 22 EHCVM2 tests passed**. Ethiopia: #2244 is still at `59a212741` (GitHub,
  OPEN, checked 2026-12-21 after 21:21), the head every Ethiopia number here is against.
- `cdb-r2-cfgall`: the whole config tier (`-m 'not requires_s3'`, `-n 4`) on
  `30dd5eef1` merged with `2d9753060` in the step's clone, i.e. this branch merged with
  GitHub development `05f3ea86f` (`05f3ea86f` = `7b85e5e52` + `2d9753060`; the merge
  was clean): **21,448 passed, 43 skipped, 4 xfailed, 0 failed** in 46 min.
- On the way: `cdb-r2-dtest` at `46f5e65f5` found 2 failures, both in new tests
  (`TestFeature` expected no `currency` level; the gate-no classifier coerced a masked
  boolean and read §9 rows only), fixed in `30dd5eef1` and re-run (`cdb-r2-dt2`, 4
  passed); the other 81 passed. `cdb-r2-cfg` at `6cee688b8`: `test_crop_disposition` +
  `test_derivations` config tier, 98 passed.

**Mutants** (`mutants_r2.sh`, steps `cdb-r2-mcfg` at `1bb13e02d`, `cdb-r2-mehcvm` and
`cdb-r2-meth` at `30dd5eef1`, each on its own copy of a warm root; a mutated build input
moves the hash, so the mutant is built; N11 in `cdb-r2-inp` at `f49b1d8fb`): 41
mutations, 44 runs (three run in both tiers), **every one killed**; baselines green
(config 53 at `1bb13e02d`; EHCVM and Feature 25, Ethiopia 6, at `30dd5eef1`; the inputs
test 1 at `f49b1d8fb`).

| mutant | tier | killed by |
|---|---|---|
| **reviewer mut1**: the sale's state from `s16dq02c` (consumption) | data | I3, Mali and Burkina (2 failed) |
| **reviewer mut2**: a percent no longer counts as recorded | config / data | `test_use_rows_reads_a_share_and_a_gram_part_as_recorded` (1) / Ethiopia counts (1) |
| **reviewer mut3**: `crop_disposition` in `Join v from sample: skip_extra` | data | `test_index_and_columns`, Mali and Burkina (2) |
| N1 grams not added (KILOS only) | config / data | W1 `_answers` and hook tests (2) / Ethiopia I3 and keys (2) |
| N2 the Birr decimal dropped | config | 2 |
| N3 a "Kgs." 0 served beside a positive quantity | config / data | truth table (1) / Ethiopia I4 (1) |
| N4 a "Kgs." 0 withheld beside a recorded 0 too | config | 1 |
| N5 the `kilos-plus-grams` key dropped | config | 1 |
| N6 registry drift (`birr-plus-decimal` names `Value_sold`) | config | 1 |
| N7 Burkina: a 0 kg beside a coded sale with a value served | data | I4 Burkina (1) |
| N8 Mali: unfinished crops derived (`~open` removed) | data | the mixed-plots / unfinished test (38 derived; 1) |
| N9 Mali: a recorded harvest overridden by a derived total | data | the build refuses (crop_production's own "a recorded harvest moved"; fixture error) |
| N10 Feature: the `season` sentinel dropped | data | `TestFeature` (2) |
| N11 `birr-plus-decimal` inputs admit a decimal beside a blank BIRR | data | `test_inputs_join_the_keyed_records` (3 lines inputs-only; 1) |
| round 1, config (16): drop-use, gate-no-as-na, unit-in-index, coded-as-zero, no-record-filter, gate-no-as-blank, gate-ignored, eth-given-is-q11, eth-stock-ungated, eth-w1-asks-consumed, value0-dropped, value0-to-gate-yes-blank, value0-to-every-use, value0-overwrites-recorded, use-key-replaces-record-key, registry-columns-drift | config | 1-9 each |
| round 1, EHCVM data (8): bf-9999-not-coded, mali-stored-dropped, sold-value-wrong-var, mali-kg-mask-removed, bf-plate-skipped, bf-plate-overwrites-recorded, key-on-every-use, bf-sold-kg-unmasked | data | 1-2 each |
| round 1, Ethiopia data (3): eth-line-suffix-dropped, eth-w45-value-wrong-var, eth-household-not-holder | data | the builder's refusal of a repeated (record, use) / I3 (1) / I3 (1) |

Round 1's `eth-grams-added` is retired: adding the grams is now the rule (N1 is its
inverse).

**Merge-tree** (head, against GitHub development `05f3ea86f` and every `origin/sweep/*`
not in it, last commit 2026-12-15 or later, fetched 2026-12-21 after 21:21): **development
clean** (`git merge-tree --write-tree` exits 0; development has moved past `7b85e5e52`
by #2239, plot_labor keys, which touches Mali and Burkina Faso CONTENTS, `mali.py`,
`burkina_faso.py`, `data_info.yml` and `derivations.yml`: all auto-merge). The full
config tier runs on that merge (above). Sweep branches:
- clean: `agw-consumption`, `agw-ehcvm-malawi`, `agw-framework-small`,
  `agw-nigeria-niger`, `agw-participation-note`, `agw-uganda`, `cache-20261220`,
  `crop-disposition-note`, `ehcvm-b`, `ethiopia-followup` (#2244, merged here),
  `framework-small` (round 1's positional `data_info.yml` conflict is gone),
  `merge-queue`, `missing-code-decisions`, `plot-labor-keys`, `tanzania-nps-plots`,
  `uganda-u15`.
- conflict, this branch's doing: `crop-kg-20261221`, Mali CONTENTS.org end-of-file (both
  append a 2026-12-21 entry; keep both). Its other five conflicts (AGENTS.md, Burkina
  and Ethiopia CONTENTS.org, `transformations.py`, `test_crop_kg_factor.py`) are with
  development itself.
- conflict with development itself or with #2244, in files this branch does not
  otherwise touch: `followups-20261219`, `review-followups-20261219` (Uganda CONTENTS,
  metrology), `framework-20261220` (its ledger and AGENTS.md against development; its
  Ethiopia CONTENTS.org against #2244's entries, not this branch's).

### Round 3: review `58da7e3b` (REQUEST_CHANGES on `79d073d93`)

Exit condition: tests that kill the reviewer's three new mutants (mA, mB, mC). The
maintainer made #2015 a priority on 2026-12-22: this PR merges ahead of crop-kg #2261,
and round 3 is kept to tests and text, plus finding 5's one rule (asked for by the
coordinator, frame-equal on all three countries).

**Merges.** `c14371ce0` merges GitHub development `568143654`; `c1a5377e3` merges
`dd2ed12a0` (#2244 merged into development; this branch already held its head
`59a212741`, so the merge changes no file: its tree equals `bd3bd97e3`'s).

**Follow-up after #2260 merges** (finding 3): narrow `I5_ALLOWED["Burkina_Faso"]` to
`{0}` and `KG_ON_DERIVED["Burkina_Faso"]` to `{(3952, 1229)}` in
`tests/test_crop_disposition.py`, so a return to the pre-withhold numbers fails. Both
pins accept both sides of the withhold until then (measured in round 2, and by the
reviewer: head 3,955 / 1,231 / I5 3; with #2260 3,952 / 1,229 / I5 0).

**Merge note** (finding 4; `git merge-tree --write-tree` at `c1a5377e3`, fetched
2026-12-22): crop-kg (PR #2261, head `8d40ea702`) conflicts with this branch in THREE
files, `Mali/_/CONTENTS.org`, `Burkina_Faso/_/CONTENTS.org` and
`Ethiopia/_/CONTENTS.org`. In each, both branches append an entry after the last line
of their merge base `31eea084a` (Mali 5,970, Burkina Faso 5,804, Ethiopia 6,365), so
every conflict is one end-of-file hunk: keep both (concatenate). crop-kg's other Mali
hunk (after line 5,015) and #2244's Ethiopia hunks auto-merge. Clean: GitHub
development `dd2ed12a0`, #2260 `17fc3692f`, #2244 `59a212741`. Since this PR merges
first, crop-kg resolves the three by concatenation.

**Finding by finding:**

| finding | what | commit |
|---|---|---|
| 1 (blocking). mA, mB, mC survive | tests below; kill table below | `bd3bd97e3` |
| 2. the residuals unfiled | filed by the coordinator: #2263 (Site Q), #2264 (attrs carrier); Ethiopia Q17 as #2265; cited in §6 and the PR body | `c9c8c6b97` |
| 3. the #2202 pins are disjunctive | follow-up line above (narrow after #2260 merges) | `c9c8c6b97` |
| 4. crop-kg conflicts in three CONTENTS files | merge note above, re-derived at `c1a5377e3` | `c9c8c6b97` |
| 5. a sold "No" with a positive value | `responses(positive_value=)`: a gate No with a positive value is `contradicts-gate`, served as recorded (not `gate-no` with Quantity 0 beside a price); a config test on synthetic rows (Response, the unit and state kept, not a stray); the `Response` note says a sold `gate-no` row's `Value` is 0, and the `Value` note, the design table and Ethiopia CONTENTS state the rule | `bd3bd97e3`, this commit |

**The tests** (`tests/test_crop_disposition.py`):
- mA: `TestRegistration::test_ehcvm2_state_is_suffix_c_except_the_sale` (config; #2015's
  sentence written out, not read from the module) and
  `TestServedEHCVM2::test_each_use_serves_its_own_state` (data; each use's
  `condition_native`, record for record, equals the label of its own `s16d` state
  question, `s16dq02c` / `s16dq03c` / `s16dq05d` / `s16dq13c`, NA on a `gate-no` row).
  The raw records are read and keyed as the hooks read them (Burkina
  `_raw_crop_frames`, Mali `mali.py`'s id and crop decoders, `i` walked), and merged
  one to one with the served rows of each use.
- mC: `TestRegistration::test_native_units` (config: a label, "Autre" with its text,
  an unlabelled code `UML=12` with its text, an unlabelled code alone, a blank text, an
  empty record, `autre=None`) and `TestServedEHCVM2::test_u_native_is_the_file_s_unit`
  (data: `u_native` = the unit's label, `UML=<code>` where the file does not label the
  code, the `<stem>b_autre` text appended after ': ', NA on a `gate-no` row; and the rows
  carrying a text pinned per use: Mali 31 / 18 / 5 / 6, Burkina 416 / 135 / 91 / 623,
  consumed / given / sold / stored, the reviewer's counts reproduced by a different
  count).
- mB: `TestServedEHCVM2::test_inputs_join_the_keyed_records` (every key of
  `KEYED_ROWS`: Mali `sold-kg-estimate`; Burkina `sold-kg-estimate`, `emc-plate-kg`,
  `crop-code-from-roster-text`): `derivation_inputs(key, wave='2021-22')` is unique and
  its (t, i, crop) set equals the keyed served records, row count included.

**Kill table** (`r3_mut.sh`, steps `cdb-r3-mA`, `-mB`, `-mC`, `-ctl` at `bd3bd97e3`,
whose tree `c1a5377e3` keeps; the reviewer's own patches applied with `git apply`; each
on its own copy of the warm root `cdb-r3-data-root`; selection: the config tier, the
EHCVM-2 tier and `TestFeature` of this file, plus `tests/test_derivations.py` for mB;
every failure below is the new test's own `AssertionError`, not a build or merge error):

| run | result | failing |
|---|---|---|
| control (no patch) | 95 passed | none |
| mA (`given` state from `s16dq02c`) | 3 failed, 92 passed | `test_ehcvm2_state_is_suffix_c_except_the_sale`; `test_each_use_serves_its_own_state[Mali]`, `[Burkina_Faso]` (`given`: served `Grain` where `s16dq03c` is blank) |
| mB (Burkina inputs `.iloc[:-100]`) | 1 failed, 141 passed | `test_inputs_join_the_keyed_records[Burkina_Faso]`: `sold-kg-estimate`, 0 inputs not keyed, 100 keyed records not in the inputs |
| mC (no "Autre" text) | 3 failed, 92 passed | `test_native_units` (`'Autre' != 'Autre: calebasse'`); `test_u_native_is_the_file_s_unit[Mali]`, `[Burkina_Faso]` |

**The round-2 mutants after finding 5** (`mutants_r3.sh`, at `e02aba559`): finding 5
changed the two lines mut2 rewrites (`also_positive=...` now ends in a comma, since
`positive_value=` follows), so the reviewer's `mut2.patch` no longer applies; mut1, mut3,
mA, mB and mC still `git apply --check`. Re-based mut2 (same edit, new context): killed
at the config tier (`cdb-r3-mcfg`, 1 failed) and the data tier (`cdb-r3-mr2d`,
`ServedEthiopia and counts`, 1 failed). The other 22 config mutants: 21 killed. One
SURVIVES: `value0-overwrites-recorded` (`np.where(no, 0.0, value)` for
`np.where(no & np.isnan(value), 0.0, value)`). Finding 5 made it nearly equivalent: a
`gate-no` row can no longer hold a positive value (that row is now `contradicts-gate`), so
the mutant differs from the code only on a NEGATIVE value behind a "No", which nothing
rules on and no test pins (none is added: pinning an unruled behaviour to kill a
near-equivalent mutant would be a rule made by a test). The test that killed it in round 2
(`test_value_zero_only_behind_a_no`, row "a": a "No" with 50) now pins that row as
`contradicts-gate` with its 50 kept, which the mutant also serves.

**No served value changed** (`r3_cdcmp.py`, step `cdb-r3-data` at `bd3bd97e3`, on a
copy of the round-2 root `cdb-r2-fhead`): `crop_disposition` `assert_frame_equal` to
the round-2 frames (`30dd5eef1`) in all three countries, `Response` included: Mali
20,272, Burkina Faso 26,412, Ethiopia 310,184. No Mali or Burkina row is
`contradicts-gate`; Ethiopia's are its round-2 ones (stored 115, sold 10). Ethiopia
has 3 sold rows with a positive `Value` beside `Quantity` 0; the frames being equal,
they keep their round-2 class, so none of them answers the sale "No".

**Hash footprint** (`hashprobe.py`; base `cdb-r3-hb2` at GitHub development
`dd2ed12a0`; head and control `cdb-r3-hh` at `bd3bd97e3`, the same tree as
`c1a5377e3`; later commits touch only CONTENTS.org and the ledger): unchanged from
round 2. Tables 74 of 559 existing + 3 new (Mali 24, Burkina 25, Ethiopia 25); waves 174
of 2,345 existing + 12 new (Mali 24, Burkina 25, Ethiopia 125);
`build_transforms_fingerprint` 0 of 45 existing (+ `crop_disposition`'s);
`framework_imports_fingerprint` 1 of 38 (Ethiopia). The positive control (a no-op in
`crop_disposition.assemble`) moves the identical set. So the finding-5 edit to
`crop_disposition.py` re-warms Mali, Burkina Faso and Ethiopia again, as every edit to
that module does, and nothing else.

**Tests on the head** (BLAS pinned, `LSMS_BUILD_WORKERS=1`, output to a file):
- `cdb-r3-cfg` at `bd3bd97e3`: this file's config tier, 64 passed.
- `cdb-r3-data` at `bd3bd97e3`: this file's `requires_s3` tier, 38 passed.
- `cdb-r3-eth` at `c9c8c6b97` (development `dd2ed12a0` merged), `-n 3
  --dist=loadfile`: `test_crop_disposition.py` and every `tests/*ethiopia*.py`, both
  tiers: 1,378 passed, 1 skipped, 0 failed.
- `cdb-r3-2202` at `c9c8c6b97` merged with #2260 `17fc3692f` in the step's clone
  (`cd4492364`): `test_crop_disposition.py` (both tiers) and
  `test_gh2202_burkina_blank_stock.py`: 110 passed, 0 failed.
- `cdb-r3-unit` at `c9c8c6b97`: the whole config tier (`-m 'not requires_s3'`, `-n 8
  --dist=loadfile`): 21,554 passed, 43 skipped, 4 xfailed, 0 failed, in 21 min.
- At `e02aba559` (after the Ethiopia CONTENTS.org clause and the PR body edit; no code
  since `c1a5377e3`): `cdb-r3-unit2`, the whole config tier again (`-n 14
  --dist=loadfile`), 21,554 passed, 43 skipped, 4 xfailed, 0 failed; `cdb-r3-eth3`,
  `test_crop_disposition.py` and every `tests/*ethiopia*.py`, both tiers, `-n 4
  --dist=loadfile`, 1,378 passed, 1 skipped, 0 failed. CONTENTS.org is no build input,
  so a later test can only see that text by reading it; every config-tier reader ran.
  `test_gh2202_burkina_blank_stock.py` is on neither this branch nor development: it ran
  only on the head merged with #2260 (`cdb-r3-2202`, above).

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

### Draft PR body, rounds 2 and 3 (unposted; replaces the round-1 body)

Title: crop_disposition: a cross-country table of what households did with their harvest

Addresses #2015 (stage 1: the uses exposed). Addresses #2125. Addresses #2108.

#2015 stays open after this merges (the maintainer, 2026-12-22). Its point is a check of
gross output that values each `s16d` use in its own unit and crop state; this PR exposes
the uses, but only a sale carries kilograms and a value, so the check cannot yet be run
on the household-crops whose uses are in more than one unit (Mali 1,168, Burkina
2,257). #2015 is completed by stage 2: every use row valued in its own unit and state as
registered derivations, a tested gross-output check, and #2263 and #2264 folded in
(branch `sweep/crop-disposition-value-20261222`, stacked on this one).

Registers `crop_disposition` (rulings @ligon 2026-12-21): one row per source record
and per use the instrument asks of it; `u` and `condition` are columns; `Response`
says what the file holds (`reported`, `gate-no` served as Quantity 0, `gate-yes-blank`,
`coded`, `blank`, `contradicts-gate`); sold rows included and tested against
`crop_production`'s sales. Shared code in `lsms_library/crop_disposition.py`.

- **Mali and Burkina Faso 2021-22** (`s16d`, #2015): consumed, given, sold, stored.
  Reproduces #2015's filter (Mali 4,528 / 1,168; Burkina 6,209 / 2,257). Sold rows
  equal crop_production's sales one to one (Mali 1,140, Burkina 1,548): quantity, unit,
  crop state (`condition` = `Condition_sold`, `condition_native` =
  `condition_sold_native`), value and kilograms, key for key. Mixed plots and
  unfinished crops are served use by use wherever `s16d` records them and are never
  derived (Mali: 1,623 household-crops with an unfinished line, 332 of them with
  records here, and 37 mixed, all here; Burkina 739 / 206 and 22 / 22). Burkina's 8 stocks answered Yes with no amount
  are `gate-yes-blank`, Quantity NA (#2202 is withheld in crop_production in another
  lane; the tests hold on both sides).
- **A sale's kilograms follow crop_production's rules** (ruling Q1), by
  crop_production's own functions: Mali `ehcvm_sold_kilograms`; Burkina
  `derive_sold_kg_estimate` (9999 and a 0 on a sale NA), then `derive_emc_plate_kg`.
  Each value carries a `::crop_disposition::` sibling of crop_production's key, with
  the same registered function (the key grammar ties a key to one table; ledger §6
  Q13). Burkina's 2 coded sales with `s16dq05c` = 0 (46,000 and 75,000 CFA) are NA;
  no coded row carries 0 kg.
- **A sold "No" is worth 0.** Beside its `Quantity` 0, a `gate-no` sold row serves
  `Value` 0: the coordinator's reading of ruling Q1, applied in the shared module, so in
  every country (Mali 3,928, Burkina 5,055, Ethiopia 31,360 rows). crop_production
  serves no `Value_sold` at any of Mali's or Burkina's; Ethiopia's, by class, is in
  Ethiopia CONTENTS.
- **Ethiopia section 11, all five waves** (#2125): every use each wave asks, by its
  questionnaire. KILOS + GRAMS / 1000 and BIRR + its decimal are combined by
  crop_production's own #1959 functions, with sibling keys (ruling Q3 (b)); `Quantity_g`
  keeps the recorded grams. Every sale equals crop_production's at (holder, crop): 11,415
  keys each side, Birr equal on all, quantity equal on all 11,396 cells crop_production
  quantifies; the 58 cells it leaves NA are its own `hh-crop-sale-two-units` rows (28
  keys). Not served yet: the Q22/Q27 shares (#2125's intended sales, ruled for a
  follow-up PR with `basis` and period columns), hence "Addresses".
- **`Quantity_kg` zeros** (the coordinator's reading of the ruling, said here as such):
  a 0 is a weight only beside a recorded 0 quantity. Ethiopia 2013-14's "Kgs." 0 is NA
  beside a positive quantity (55) and on a blank row (13), keyed
  `Ethiopia::crop_disposition::kgs-zero-withheld`; the 3 blank rows with a positive
  "Kgs." and the 14 recorded-0 rows with a positive "Kgs." are served and counted in
  Ethiopia CONTENTS; the `Quantity_kg` note cross-references `Quantity_sold_kg` (#1711).
- Uganda (#2108) is the next PR (its stop-question ruled (a): crop_production's `/row:`
  suffix on its 6 records, said in CONTENTS and that PR's body); EHCVM 2018-19 the one
  after.

**Deferred to stage 2 of #2015** (not in this PR; each filed, and stage 2 resolves
both):
- #2263: Site Q coverage of `crop_disposition.Quantity` (`quantity_audit._SCREENED_COLUMNS`
  on a `(t, use, u, j)` ladder; read path, 0 hashes).
- #2264: an `attrs` carrier through `Feature()` for which uses a wave asks. Ethiopia's
  per-wave diagnostics (`records`, `records_answering`, `stray_units_behind_gate_no`,
  `repeated_lines`) are lost at its five-wave concat, as documented in the module and
  CONTENTS; #2264 can carry them too.
- #2265 (Ethiopia, not a deferral of #2015): 3,536 section 11 sold-"No" lines (3,326 in
  2011-12) whose household-crop has no crop_production row; served here as the file
  holds them, a question for crop_production's section 9.

**Round 2** (review `ad48e421`, REQUEST_CHANGES on `7cdf5c480`):

| finding | commit |
|---|---|
| 1. merge with development | `3d68ca8c2` merges `7b85e5e52`; merge-tree against `05f3ea86f` is clean |
| 2. the sale's crop state unpinned | `6cee688b8` (I3 compares both state columns; your mutant is killed in both countries) |
| 3. Feature test; mixed plots and unfinished crops; the §4 recipe | `6cee688b8`, `46f5e65f5`, `30dd5eef1` (`TestFeature`, parquet round trip; `overwrite_derived_total` helper and test); Site Q and the attrs carrier deferred above |
| 4 (a) coded sales' kilograms | `796886a7a` (Q1), pinned in I4 by `6cee688b8` |
| 4 (b) Ethiopia "Kgs." | `8d7db5ec5` (rule and key), `46f5e65f5` (pins), `1bb13e02d` (counts) |
| 4 (c) the `Quantity_kg` note | `46f5e65f5` |
| 5. diagnostics, gate-no value, recounts, `harvest-record`, notes, `undeclared`, guide count | `8d7db5ec5`, `46f5e65f5`, `1bb13e02d` |
| mut2 caught only by the data tier | `1bb13e02d` (a config test through `use_rows`) |
| ruling Q3 (b): kilos + grams and the Birr decimal, sibling keys whose `inputs` join the non-sold rows too | `8d7db5ec5`, `f49b1d8fb` (the join, tested) |
| ruling Q1 (round 1's open question): sale kilograms by crop_production's functions, Value 0 on a sold "No" | `796886a7a`, `13d93674d`, `a04efc4fa` |
| CONTENTS: round 2 counts in all three countries | `1bb13e02d`, `9344dd4b2` |
| a pin that held on this side only of #2202's withhold | `108317e0c` |
| the design note's "First PR" list (built vs deferred) | `108317e0c` |

**Round 3** (review `58da7e3b`, REQUEST_CHANGES on `79d073d93`; round 3 is tests and
text, plus finding 5's one rule, which changes no served row):

| finding | commit |
|---|---|
| 1. mutants mA, mB, mC survive | `bd3bd97e3`: each use's state against its own `s16d` question (#2015's "suffix c except for sales where it is d"), `u_native` against the file, every EHCVM-2 key's `inputs` joining its rows; mA and mC at the config and the data tier, mB at the data tier only. Kill table below |
| 2. residuals unfiled | filed: #2263, #2264 (and Ethiopia's #2265); cited above |
| 3. the #2202 pins are disjunctive | a ledger follow-up: narrow both to the post-withhold values once #2260 merges |
| 4. crop-kg conflicts in three CONTENTS files | merge note below |
| 5. a sold "No" with a positive value | `bd3bd97e3`: such a row is `contradicts-gate`, served as recorded; config test on synthetic rows; the `Response` note says a sold `gate-no` row's `Value` is 0 |

| mutant (the reviewer's patch) | result |
|---|---|
| none (control) | 95 passed |
| mA, `given` state from `s16dq02c` | 3 failed: `test_ehcvm2_state_is_suffix_c_except_the_sale`, `test_each_use_serves_its_own_state[Mali]`, `[Burkina_Faso]` |
| mB, Burkina `inputs` minus 100 records | 1 failed: `test_inputs_join_the_keyed_records[Burkina_Faso]` (100 keyed records not in the inputs) |
| mC, no "Autre" text in `u_native` | 3 failed: `test_native_units`, `test_u_native_is_the_file_s_unit[Mali]`, `[Burkina_Faso]` |

Merge note: crop-kg (#2261, head `8d40ea702`) conflicts with this branch in `Mali`,
`Burkina_Faso` and `Ethiopia` `_/CONTENTS.org`. Each is one end-of-file hunk where both
branches append an entry after their base's last line: keep both. Clean against
development `dd2ed12a0` and #2260 `17fc3692f`.

Broken intermediates: `0e0c1834f` and `7abf22ba8` (round 1) raise on an Ethiopia build;
they matter only to `git bisect`.

Cache: Mali, Burkina Faso and Ethiopia re-warm, every table of each and no other
country (against development `dd2ed12a0`, round 3: 74 of 559 existing
`_table_cache_hash` + 3 new; 174 of 2,345 existing `Wave._input_hash` + 12 new; 0
existing `build_transforms_fingerprint`; Ethiopia's `framework_imports_fingerprint`). `lsms_library/crop_disposition.py` is in every table's
fingerprint of all three (the positive control), so the Uganda and EHCVM 2018-19 PRs
re-warm them again. Every existing table of the three is frame-equal to base (71 of 71:
Mali 23, Burkina 24, Ethiopia 24; base `7b85e5e52` with #2244 merged, both cold).
`crop_disposition` is frame-equal to round 2 in all three countries, `Response`
included (round 3 moved no served row).
Tests at the head (development `dd2ed12a0` merged): `test_crop_disposition.py` and every
Ethiopia test file, both tiers, 1,378 passed, 1 skipped; this file and
`test_gh2202_burkina_blank_stock.py` with #2260 merged, 110 passed; the whole config tier, 21,554 passed, 0 failed.
Round 2: with the related Mali, Burkina and Ethiopia files, 279 passed on a cold-built
root.
Mutants: the reviewer's six (round 1's three, re-based where finding 5 moved the
context, and round 2's mA, mB, mC) all killed. After finding 5 the 23 config-tier
mutants and the data-tier mut2 were re-run: all killed but one,
`value0-overwrites-recorded`, which finding 5 made near-equivalent (it differs only on a
negative value behind a "No"; ledger, round 3). The other round-2 data-tier mutants were
not re-run: finding 5 touches none of the lines they edit. Ledger: `.coder/ledger/sweep-crop-disposition-20261221.md` (§6: Q1-Q3,
Q10, Q11 ruled; Q13-Q15 accepted; Q16 waits on framework-small's PR B).

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---
### Residuals (items 3, 3b and §6 Q17 FILED by the coordinator on 2026-12-22: #2263, #2264, #2265; the rest unposted)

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

3. **FILED as #2263.** **New issue: Site Q for crop_disposition.Quantity** (§6 Q7;
   deferred under #2015 in the PR body). The draft as handed over:

   > Title: Site Q: screen crop_disposition's amounts
   >
   > `crop_disposition` (PR #2237) serves `Quantity` (and `Quantity_kg`, `Value`) per
   > use, unscreened.  Add `crop_disposition.Quantity` to
   > `quantity_audit._SCREENED_COLUMNS` on a `(t, use, u, j)` -> `(t, use, u)` ->
   > `(t, use)` ladder (a use never pools with another: a sale and a stock of one crop
   > are different scales), and `Quantity_kg` / `Value` beside it if wanted.  Read path:
   > 0 hashes by CLAUDE.md's Site Q measurements.  Report the firing per country before
   > landing, as #857 did.

3b. **FILED as #2264.** **New issue: an `attrs` carrier for the uses each wave asks**
   (§6 Q6; deferred under #2015 in the PR body). The draft as handed over:

   > Title: crop_disposition: say through Feature() which uses each wave asked
   >
   > A use the instrument does not ask has no row in `crop_disposition`, so a missing
   > use is indistinguishable from a use nobody answered without reading CONTENTS.org.
   > The design note (SkunkWorks/crop_disposition.org §3) plans a validated per-country
   > map of the uses each wave asked and shipped, beside `population.yml` (not in
   > `data_scheme.yml`), surfaced as `attrs['crop_disposition_uses']` and carried
   > through `Feature()` by one `feature._ATTRS_CARRIERS` entry.  Read path: 0 hashes
   > (a `.yml` sibling is no build input; `_finalize_result` and `feature.py` are in no
   > fingerprint).  The same carrier could take Ethiopia's per-wave diagnostics
   > (`records`, `records_answering`, `stray_units_behind_gate_no`, `repeated_lines`),
   > which its five-wave concat drops today.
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
