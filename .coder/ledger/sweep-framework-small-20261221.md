# Prior-Art Ledger — sweep-framework-small-20261221 (#2016, #2031, #2184, #1964, #1085, #1064, #2093)

> **STATUS, 2026-12-22 (PR B branch; head is this ledger commit; development `ff07199b9`, `48660b937` (#2270), `6b872f074` (#2267) and `d368d64e2` merged; B's library code unchanged since the identical-group test, its tests since then only by the creds-path fix (`tests/test_data_access.py`); the summing of `Area_ha` is settled by the maintainer's third ruling of 2026-12-22: keep summing, no cap or blank, so one 1994a household serves 2.0 ha of `Cereals` on 1.875 ha of plots).**
>
> *Done.*
> 1. Maintainer rulings on PR B, 2026-12-22, received (verbatim in §8.6):
>    an identical group is summed (option (b)), the `relabel-dedup` keys
>    retire; `Area_ha` is additive (option (ii)) once GhanaLSS is checked.
> 2. GitHub development `dec18ef52` merged into B. Conflicts
>    in `feature.py` (`_ATTRS_CARRIERS`) and
>    `tests/test_feature_attrs_carriers.py`, both sides kept:
>    `labels_collisions` stays index 12, #2212's `consumption_harmonised`
>    follows it. On the merge of `dec18ef52` (step `fws-m641`): the carrier, #1136,
>    `test_consumption.py` and both #1964 test files, 165 passed.
> 3. GhanaLSS check: **no relabel group**, so the ruling's go-ahead holds,
>    but its `Area_ha` is the case the ruling guards against. 0 groups
>    under each of the 9 text columns of its label table (`Aggregate Label`,
>    the seven wave columns, `FCT Code`; step `fws-gh1964`, on the branch
>    before the merge). Q2 "acres harvested" overlaps where a household
>    intercrops: against `Y09A.ACRFRM` (acres farmed; 31,776 of 37,280 rows
>    matched; 3,106 households with a positive crop area and a positive
>    farm), a household's crop areas sum to a median 2.00 times its farm
>    where any line is intercropped (2,370 of 2,960 above it), 1.00 where
>    none is (18 of 146 above). That is measured; "each crop of a mixed
>    field reports the field's area" is an inference, and the areas are
>    seldom the farm area repeated (all equal in 596 of 4,569 households
>    with two or more crop lines; 860 of 37,132 such lines equal the farm).
>    No group exists, so nothing sums today. A config-only
>    test now pins the premise: every GhanaLSS crop code's label maps
>    one-to-one under every label column.
> 4. The build (the summing build): identical groups take the sum
>    rule (`summed_identical` counts them; the dedup keys, inputs callables
>    and report fields are gone); `Area_ha: {optional: true, additive: true}`
>    under `crop_production` in the canonical `data_info.yml`, with the
>    GhanaLSS note; `derivations.yml` restated (`Area_ha` in the sum's
>    columns, two new assumptions with evidence); tests rewritten for the
>    new rules; `tests/test_malawi_sale_basis.py`'s registry pin drops the
>    retired key; the rules restated in `AGENTS.md` and
>    `docs/guide/label-selection.md`, whose counts are marked as measured
>    under the 2026-12-21 rules. Focused tests on the build (step
>    `fws-t22a`): 447 passed (`fws-t22a`: both #1964 files, `test_derivations.py`, `test_schema_consistency.py`, the carrier and #1136 files), and the #1964 relabel file again with the GhanaLSS pin, 43 passed (`fws-t22b`).
>
> *Re-measure: done.* Both arms ran to the end (`ALL DONE` 16:37; base
> 69 min). The head arm had been launched at 15:28 with the base, before
> the pause message, so neither was stopped. Cold private roots, 2.1G each,
> since removed from `/local`; frames kept at `out/fws-b22-{base,head}/frames`
> (169M each), records in `m.json`, comparison `out/fws-cmp22c/cmp.json`
> (`scripts-fws/cmp1964d.py`, then `scripts-fws/chk316.py`).
> - Every default frame equal (30), every control equal, every other label
>   frame equal; the four all-country `Feature` calls equal in rows and hash.
> - EthiopiaRHS `crop_production(labels='Aggregate')`: 16,831 -> 14,023
>   rows. All 2,965 groups summed (125 identical, 510 summed before, 2,330
>   left before), 0 left, 2,946 stamped `relabel-sum`; the
>   `LabelCollisionWarning` is gone and the index is unique (5,138 duplicate
>   rows before). Through `Feature` it is kept, 14,023 rows, 0 duplicates.
> - The 125 identical groups: 47 harvested (`Quantity` multiplied, and
>   `Area_ha` multiplied wherever recorded, 39, so the yield is equal in
>   those 39; the other 8 have no area, so no yield, in either arm); 78
>   with no harvest (`Quantity` unchanged, 42 NA and 36 zero; a
>   recorded `Area_ha` multiplied, 64). All 125 now carry `relabel-sum`
>   instead of `relabel-dedup`.
> - The 2,330 groups left before are summed: `Area_ha` all recorded in
>   2,150, partly blank in 180 (160 of those with two recorded harvests);
>   `Quantity` all recorded in 1,952, partly blank in 281, all blank in 97.
> - A movement the rulings imply and the brief did not list: the 510 groups
>   summed before had equal `Area_ha` on every line (it had to agree); it
>   now adds. 314 of them change `Area_ha`, and 32 gain the `relabel-sum`
>   stamp (inferred: only their areas had two recorded values). Every changed
>   row is stamped, each new area is 2, 3 or 4 times the old (390, 23 and
>   2 rows, identical groups included), none fell, and no other column
>   moved on those 316 rows.
> - Mali (per-wave label columns): the identical groups are now summed
>   (`crop_production` 229 / 217 / 224, `plot_inputs` 79 / 76 / 76); the
>   left groups are unchanged (301 / 280 / 286 and 2,278 / 2,024 / 2,024).
>   Uganda `crop_production` 2 left, Nigeria `plot_inputs` 1 summed and 1
>   left: unchanged.
> - Uganda `plot_inputs(labels='Aggregate Label')`: the 66 all-blank groups
>   have every value unchanged (all three additive columns blank) and now
>   carry no key (`relabel-dedup` before).
> - Two small gaps, not resolved: one script counts 103 identical groups
>   with an area multiplied (39 + 64) where the row check finds 101
>   (415 - 314); and 316 rows changed where 314 changed area. Zero areas
>   (0 x n = 0) would explain both; not measured.
> - The head arm ran the merge of `dec18ef52` + `scripts-fws/b1222.patch`, not the
>   published head: its `.py` files are byte-identical to the identical-group test's
>   (blob ids checked), and its two `.yml` files differ only in the
>   `Area_ha` note and the evidence and assumption text that the GhanaLSS Area_ha note
>   corrected.
> - Seen, not caused here: EthiopiaRHS is absent from the all-country
>   `Feature('crop_production')` call, default and `Aggregate`, in base and
>   head alike, although the one-country call keeps it.
>
> *Unit tier: done.* Data-free whole suite (`-m "not requires_s3"`, `-n 6
> --dist=loadfile`, step `fws-unit22`, on the identical-group test plus
> a ledger commit): 21,934 passed, 43 skipped, 4 xfailed, rc 0, 33 min 38 s.
> That run did not hide the user config, so a real user-config `s3_creds`
> was visible; that is why it passed the three `TestPushToCache` tests the
> CI-like run on the merge of `48660b937` then failed (fixed in the creds-path fix, below).
>
> *Disk.* `/local` on n0226 reached 100% (243M free) at about 16:40; my
> comparison clone failed with "No space left on device". I removed only my
> own finished step clones and roots; 22G free after.
>
> *2026-12-23: Mali's `x` / `---` are missing labels (the maintainer's
> answer, which replaced ruling A; §9).* Built in the marker build, the marker test fix
> and the dtype fix: wherever `labels=` resolves a column, an `x` or `---`
> cell is a missing label, kept at the Preferred Label and reported
> (`_relabel_j`, `_aggregate_asset_labels`; in the dictionary form after the
> mapper, in `_finalize_result`). Ruling A itself (refuse a presence-marker
> column) had stopped at the census before any code, on its own stop
> condition: `harmonize_food` `2018-19` is #1226's supported selector for
> Mali `community_prices` (§9 keeps the history). Development `23ac02291`
> merged (three conflicts, each kept from both sides:
> `country.py`'s derivation-unlisting branches, `feature.py` and the
> carriers test: `labels_collisions` 12, `crop_disposition_valuation` 13,
> `crop_disposition_uses` 14, `consumption_harmonised` 15,
> `farm_participation` 16). The #2182 paragraph approved for AGENTS.md was
> added and then taken out by a later commit (coordinator, same day:
> new wording goes in with the Uganda memo PR).
>
> *Since the report on the one household over its land (2026-12-22, evening).*
> - Ruling 3 (maintainer, relayed 2026-12-22): keep summing; recorded in
>   EthiopiaRHS's `CONTENTS.org`, the guide, `AGENTS.md` and body B.
> - Development merged: `48660b937`, then `6b872f074` (#2267)
>   (one conflict, the carrier lists in
>   `tests/test_feature_attrs_carriers.py`: `labels_collisions` 12,
>   `consumption_harmonised` 13, `farm_participation` 14), `d368d64e2`
>   (#2260, #2288, #2296, #2302, #2303), clean; files
>   changed on both sides since `6b872f074`: the Mali, Niger and Uganda
>   `CONTENTS.org` and `tests/test_malawi_sale_basis.py`.
> - `Feature` excludes EthiopiaRHS's `crop_production` beside any other
>   country (no `plot_id` sentinel). It predates B and is a recorded,
>   test-pinned decision (residual 8 says where), so no issue is drafted.
> - A CI-like unit tier (credentials hidden, private config directory) found
>   three `TestPushToCache` tests that B's #1064 change left dependent on a
>   real user-config `s3_creds`; fixed in the creds-path fix (body B, #1064).
> - GhanaLSS `Area_ha` re-checked on the merge of `48660b937`: 0 groups under all 9
>   columns, the same household figures.
> - Hashes against `6b872f074`, after its merge: 0 / 0 / 0 / 0 (body B).
> - Checks on the merged heads, all in body B: unit tier (1 failure, a
>   child-process abort that passes on rerun), focused 535, Malawi 60 at
>   each head, gh1190 and carriers 114, `crop_disposition`.
> - After the `d368d64e2` merge: hashes against `d368d64e2`
>   0 / 575, 0 / 2,411, 0 / 48, 0 / 38 (control 575 / 2,381 / 48 / 11);
>   development's 33 changed test files, CI-like: 681 passed, 237 skipped.
> - ~~OPEN: `crop_disposition` under Mali's marker columns serves repeated
>   keys silently since this PR (body B, table); needs a ruling.~~ Closed by
>   the 2026-12-23 marker ruling: Mali's three wave columns now serve the
>   Preferred view, 0 repeated keys (§9).
>
> *Next concrete actions, in order.*
> 1. ~~Re-measure~~ done (above). ~~Area check~~ done, and it found ONE
>    summed area over the household's land, so it goes to the maintainer
>    (coordinator, after the session restart: "If the area check shows sums
>    over the plot, stop and report").
>    - There is no plot to compare with. EthiopiaRHS `crop_production` is
>      household x crop: the `area_output_*` files are already summed across
>      plots (`_/data_scheme.yml`), index `(t, i, j, u)`. The comparison is
>      with the household's farmland, the sum of `plot_features.Area`
>      (hectares, `q21_1aha`) over its plots, and `plot_features` covers
>      1994a only (5,299 plots, 1,398 households). So 76 of the 314, 19 of
>      the 125 and 467 of the 2,330 are measurable; the other waves are not.
>    - Summed groups over their household's land, 1994a: identical 0 of 18
>      (12 sum to exactly their land, the other 6 to 0.33-0.67 of it); the
>      314 class 0 of 76 (median 0.5 of the land, max 1.0); left before 1
>      of 467 (median 0.5, max 1.0667).
>    - The one: one 1994a household, two plots of 1.5 and 0.375 ha (1.875, no
>      plot area missing). Its lines are Maize 0.5 ha with no harvest
>      recorded and Sorghum 1.5 ha, 50 kg; `Cereals` now serves 2.0 ha, 50
>      kg, 0.125 ha over the land. Before the ruling the group was left
>      (two rows). Its source lines already sum to more than its land.
>    - The 2 households with a blank plot area (both 1994a) are not
>      among those over.
>    - Source base rate: no single crop line exceeds its household's land
>      (0 of 3,230); the household total of all crop lines does in 4 of
>      1,369 households: that one by 0.125 ha, and three by 0.00125-0.0025 ha
>      (rounding). Median 0.77 of the land, p90 1.0. GhanaLSS's crop areas,
>      by contrast, sum to a median 2.0 times the farm where a household
>      intercrops. No source area is negative, so a
>      group's sum cannot exceed its household's total of crop lines; the
>      merge can only reach land where the source already does.
>    - Scripts `scripts-fws/area1964.py` (cold `plot_features` build on
>      the branch, step `fws-area22`, root removed at step end; its plot
>      comparison is void: it joined on `(i, t)` and kept the first plot)
>      and `scripts-fws/area1964b.py` (the household comparison above);
>      output `out/fws-area22/area_hh.json`; the household detail
>      `scripts-fws/area1964c.py`.
> 2. ~~Mutants~~ done: `scripts-fws/mut1222.py`, 8 (one per rule: identical
>    group served once, a disagreeing group summed, `min_count=0`, stamp
>    dropped, every identical group stamped, `summed_identical` uncounted,
>    `Area_ha` not declared additive, the registry without `Area_ha`),
>    through `mutants.sh` on `tests/test_gh1964_relabel_sum.py`. First run
>    (`fws-mu22`, at the GhanaLSS Area_ha note): 7 killed; "every identical group stamped"
>    survived, because a frame with an additive column recomputes the
>    stamp. A test of an identical group with no additive column was added;
>    second run (`fws-mu22b`): 8 of 8 killed, each by a test of its rule,
>    and the file passes clean (44).
> 3. ~~Hash probe~~ done: `dec18ef52` (`fws-hp2-dec`) against the identical-group test
>    (`fws-hp2-head`), so all of PR B with the rulings: table 0 of 571, wave
>    0 of 2,390 (30 `None` on both sides), `btf` 0 of 47, `fwimp` 0 of 38.
>    The `Area_ha` declaration in `data_info.yml` moves nothing, as B's
>    other `additive: true` declarations did not. Positive control on
>    `dec18ef52` (a no-op in `df_data_grabber`): 571 / 2,360 / 47 / 11.
> 4. ~~Unit tier~~ done (above); `tests/test_malawi_sale_basis.py`: below.
> 5. ~~Docs~~ done: `AGENTS.md`, the guide, the
>    CONTENTS of EthiopiaRHS, Uganda, Mali and GhanaLSS, body B (rulings
>    listed). `crop_disposition`: measured, in body B.
> 6. ~~Merge-tree~~ done at the identical-group test: clean against GitHub development
>    (`dec18ef52`). Against the 52 `sweep/*` branches dated 2026-12-19 or
>    later, B's own conflicts are two, both "keep both sides" at a list end:
>    `agw-participation-note-20261221` (`tests/test_feature_attrs_carriers.py`)
>    and `crop-disposition-value-20261222`, published 15:40 today
>    (`country.py`: each adds an `elif` unlisting its derivation entries in
>    the same place; `feature.py` and the carriers test: each appends a
>    carrier). The other five conflicts (`ehcvm-b-20261220`,
>    `followups-20261219`, `framework-20261220`, `review-followups-20261219`,
>    `uganda-u15-20261220`) are development's own: `dec18ef52` conflicts with
>    each in the same files. Nothing pushed.

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` (= `AGENTS.md`),
> `lsms_library/data_info.yml` and the touched countries' `_/CONTENTS.org`.
> Branch `sweep/framework-small-20261221`, base GitHub development
> `5b50bfdea`. Owner: Sue (framework-small owner). Measurements ran on Slurm
> job 43588411 (n0226.savio3, shared with the agwu/agwp lanes), each step in
> its own clone and PRIVATE data root (`/local/job43588411/data/<step>`);
> scripts are in `/global/scratch/users/ligon/tmp/sue-compute/scripts-fws/`,
> outputs in `.../out/fws-*`. Nothing was pushed or written to GitHub.

> **Two PRs, one ledger.** PR A (#2235: #2016, #2031, #2184) is the branch
> `sweep/agw-framework-small-20261221`; PR B (#1964, #1085, #1064, #2093) is
> stacked on it as `sweep/framework-small-20261221`. This file is committed
> on PR A's branch for the round-2 review (finding 6) and merged into PR B, so
> it describes both. The #1964, #1085, #1064 and #2093 sections, the PR B
> body and the appendix are PR B's and name commits that are not on PR A's
> branch. PR A's round 2 is §7, and its PR body is "Draft PR body A" in §6.

**Search tier used:** ripgrep + git floor. The GitNexus MCP server failed to
connect in this session, so the substitutes named in `CLAUDE.md` were used:
`rg` sweeps of each edited symbol, `git diff --stat`, hash probes and the
test suite.

## §1 Task, restated

Seven items, in the brief's priority order (the first three are for
AgWelfare):

1. **#2016.** `ll.Metrology.capeau_dercon` trained and validated on purchased
   rows whose amount was estimated from OTHER households. By ruling
   (2026-12-21) the #2147 purchase-gap donor rule governs its default
   evidence too: a purchase whose `Derivation` key is in
   `transformations.PURCHASE_GAP_NON_DONOR_CLASSES` neither trains the fit nor
   gets a validation ratio; `eligible=` overrides; the manifest counts.
2. **#2031.** Three cold/warm dtype splits, typed at the source by ruling:
   (i) `household_roster.MonthsSpent` declared canonical `float`,
   `optional: true`; (ii) Malawi's nine Module H native answers that are
   text in two waves and numbers in two served in one form by the producer;
   (iii) the `interview_date` `visit` level cast losslessly to `int64` in
   `_finalize_result`.
3. **#2184** (added by the coordinator). Nigeria serves the
   `people_last7days` work flags as float 0/1 and every other country as
   Boolean, so `Feature('people_last7days')()` held an object column that
   Arrow refuses. Typed canonically.
4. **#1964.** `labels=` on `crop_production` / `plot_inputs` was ignored
   because those tables spell `j` as `crop` (`Index Info > level_aliases`).
   By ruling: relabel the alias through `_relabel_j`'s existing contract;
   Contract B for a country without the column.
5. **#1085.** `ll.countries()` listed an entry symlinked out of
   `countries_root()` that `Country()` then refused as path traversal. By
   ruling (a): omit it, with one predicate shared with `Country()`.
6. **#1064.** `permissions()` counted the in-tree `countries/.dvc/s3_creds`
   as S3 read access, a file no read opens. By ruling: drop that READER rung;
   keep the in-tree WRITER rungs as the acquisition exception.
7. **#2093.** `ll.coverage()` raised `FileNotFoundError` from a wheel. By
   ruling: ship a versioned snapshot as wheel package data.

## §2 Existing machinery (this task's area)

| symbol | path (base) | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `transformations._purchase_gap_donors`, `PURCHASE_GAP_NON_DONOR_CLASSES` | `transformations.py` | the #2147 donor rule: registry classes, multi-key rows, empty-country keys | `test_gh2147_*` | reuse, called not copied (#2016) |
| `metrology._fit_food.fit_food` | `metrology/_fit_food.py` | builds `admit`, `evaluation`, manifest | `test_metrology*` | extend (`_provenance`) |
| `_enforce_canonical_dtypes` | `country.py:~12960` | casts declared canonical column types after the country's own; swallows `ValueError`/`TypeError` | yes | reuse by declaration (#2031 i, #2184) |
| `_load_canonical_dtypes` | `country.py:12880` | `{table: {name: type}}` from `data_info.yml` | yes | reuse (#2031 iii) |
| `_finalize_result` | `country.py:~5890` | read-path finaliser; in `_build_registry._EXCLUDED_CALLABLES` | yes | one call added (#2031 iii) |
| `malawi._seed_acquisition_block` | `Malawi/_/malawi.py` | builds the native Module H acquisition columns of `plot_inputs` | `test_gh1190_*` | extend (#2031 ii) |
| `Country._relabel_j` | `country.py:5385` | #787 label contract: rename map, pass-through and ambiguity audits, `LabelUnavailableError` | `test_food_labels.py`, `test_gh787_*` | extend (`level=`) |
| `feature._level_aliases` | `feature.py` | declared `level_aliases` per table | yes | reuse (#1964) |
| `catalog._is_country_entry` | `catalog.py:23` | the listing predicate (#915) | `test_catalog.py` | extend (#1085) |
| `data_access._check_remote_access` | `data_access.py:880` | `permissions()` rungs | `test_data_access.py` | edit (#1064) |
| `data_access._resolve_write_credentialpath` | `data_access.py:1960` | the push credential; in-tree writer rung | yes | unchanged, documented (#1064) |
| `coverage_matrix.default_snapshot_path`, `coverage` | `coverage_matrix.py:192` | env, then cwd, then beside-package journal | `test_coverage_matrix.py` | extend (`_read_snapshot_path`, #2093) |

## §3 Definitions & conventions in force

- Read-path code costs no hash when it lives in `_finalize_result` or another
  `_EXCLUDED_CALLABLES` member; the canonical `data_info.yml` is not a build
  input; a country module (`malawi.py`) is in every hash of its country
  (`CLAUDE.md`, "Derived Values", cache cost).
- `labels=` contract and Contract B: `CLAUDE.md` "Label pass-through (GH
  #787)" and `.claude/skills/add-feature/food-acquired/aggregate-labels/`.
- `countries_root()` read-only invariant and its one acquisition exception:
  `CLAUDE.md`, "`countries_root()` is READ-ONLY at runtime".
- The `visit` level is declared `int` on `interview_date` and `food_acquired`;
  NaN is not a violation (`data_info.yml`, `visit` note).
- Malawi Module H cache caveat: `Malawi/_/CONTENTS.org`, "Cache caveat for
  native Module H answers" (30,237 cells float fresh / string cached).
- Mali roster scalar types: `Mali/_/CONTENTS.org`, "Roster cache scalar types
  and presence-proxy caveat"; 2018-19 `MonthsSpent` is the binary Oui/Non
  eligibility proxy (12/0), not months.
- Nigeria `people_last7days`: `Nigeria/_/data_scheme.yml` declares the four
  flags `float` (0/1); no country-target Make rule (`CONTENTS.org`).

**Country idiosyncrasies found and named** (CONTENTS.org read before each
edit): Malawi — native H answers are text in 2010-11/2013-14 and numbers in
2016-17/2019-20 (`ag_h39b` 2019-20 already text, `.` on 3,527 rows); Mali —
the roster mixes EAC-I and EHCVM, `MonthsSpent` object cold (str 2014-15,
float 2017-18, int 2018-19, none 2021-22) and string warm; Nigeria — the flags
are float by the country's own declaration; Niger — the 15,014 2018-19
purchases computed from `s07bq07a` and the 12,227 revalued at other
households' local median (#1708) are exactly the #2147 non-donors.

## §4 Invariants & assumptions

- A dtype ruling must not blank a label: `pd.to_numeric` on `MonthsSpent` was
  censused first (0 non-numeric values in 14 countries) — the brief's STOP
  condition did not fire.
- `_enforce_canonical_dtypes` swallows cast failures, so every canonical
  declaration added here is asserted on the SERVED dtype by a test, not
  assumed.
- `_cast_declared_int_levels` touches only a nullable-integer level declared
  `int` with no NA; the only such levels in the schema are `visit`
  (`interview_date`, `food_acquired`); `shocks` `Rank`/`Year`/`Month`/`Onset`
  and roster `Generation`/`Distance` are columns.
- Feature's canonical alignment can collapse a key that a relabel makes
  repeat (Site 1, loud); the Country frame never collapses on a relabel.
- `_check_write_access` (the push gate) reads `permissions()`, and write is
  reported only beside read.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| non-donor purchase mask | reuse `_purchase_gap_donors` | the ruling names the #2147 rule; copying it would drift |
| MonthsSpent / flag dtypes | reuse `_enforce_canonical_dtypes` by declaration | "type at the source"; 0 hashes |
| visit dtype | new `_cast_declared_int_levels` (read path) | `_enforce_canonical_dtypes` casts columns, not levels; the `food_acquired` note forbids a coercing level cast, so it is lossless-only |
| Malawi H form | extend the producer | the ruling puts the type at the source; text is the form that loses nothing |
| crop relabel | extend `_relabel_j` with `level=` | ruling: "through `_relabel_j`'s existing contract" |
| containment predicate | new `catalog._resolves_within`, used by both sides | ruling: one predicate shared with `Country()` |
| snapshot in the wheel | staged ignored copy + explicit include + post-build check | a symlink cannot place the file (poetry-core resolves it to the target's path) |

## §6 Maintainer decisions, and open questions for the human

### Rulings in force (2026-12-21, as given in the lane brief)

| issue | ruling | triage (`backlog-20261218/triage/*.jsonl`) | agrees? |
|---|---|---|---|
| #2016 | #2147 donor rule is the default; `eligible=` overrides; manifest counts | open-valid, recommends (a) | yes |
| #2031 | "type at the source": MonthsSpent canonical float after a census; Malawi H one form, the one that loses nothing; lossless `visit` cast in `_finalize_result` | open-valid, recommends (b), the same option | yes |
| #2184 | canonical typing of the work flags (coordinator, 2026-12-21) | not in the 2026-12-18 triage (filed later); `agw-triage/TRIAGE.org` §2 lines 80-97 | yes |
| #1964 | relabel the declared alias under `_relabel_j`'s contract; Contract B | open-valid, (a) | yes |
| #1085 | (a): omit, one predicate shared with `Country()` | open-valid, (a) | yes |
| #1064 | drop the in-tree reader rung; keep the writer rungs | open-valid, (a) | yes |
| #2093 | ship a versioned snapshot as wheel package data | partial, (a) | yes |

#2031's triage option (b) allowed Malawi Module H as "text both ways, or
numbers with the labels in a separate column". Text was chosen because the
2010-11 and 2013-14 answers are codes such as `N03` and blank text, and
the cached read already served text. The cost, disclosed in Malawi's
`CONTENTS.org` and PR A: a comparison with a number now needs `pd.to_numeric`
on every read, not only cached ones. The triage note says the text form is
#2083's defect. That warning concerns making numbers into text by default
(option a) and does not apply to columns whose source answers are text.

### Rulings on the four stop-questions (maintainer, 2026-12-21, via the coordinator)

| question | ruling | code |
|---|---|---|
| Q1 #1964, two crops on one key | **SUM the additive columns** where a crop relabel makes two rows share a key, on the relabel / Feature read path, with a registered `Derivation` key and `derivation_inputs` returning the pre-sum rows; a disagreeing non-additive column must be reported, and stop and ask if one exists | follow-up below |
| Q2 #2093, precedence | **keep** explicit > env > cwd journal > beside-package journal > packaged copy | none |
| Q3 #2016, fit IDs of CI/GB/Togo | **accept** the fit-ID change | none |
| Q4 #1064, push gate | **accept**: a clone with only in-tree credentials cannot push; a WB key or a user-config `s3_creds` restores it (stated in the PR B body) | none |

PR A is open as #2235 (head `c0f859afe`, under independent review); its
commits are not moved.

### Q1 follow-up: STOPPED on the ruling's own stop condition (2026-12-21)

The ruling says a non-additive column that disagrees inside a summed group
must not be summed or chosen silently, and to stop and ask if such a case
exists. It exists in the ruled case itself, so nothing was implemented.
Census on the warm root `fws-base-b` at `482d5bc3e`, read-only:
`scripts-fws/coll1964.py` (`labels='Aggregate'`, full rows) and
`coll1964b.py` (every text label column), outputs `out/fws-coll1964*/`.
A group is the Country index plus `u` where `u` is a column (the key
`Feature` builds). Every group comes from distinct source crops sharing one
label; no table repeats a key without `labels=`.

| cell | groups | only additive columns differ | a non-additive column differs | identical rows |
|---|---|---|---|---|
| Nigeria `plot_inputs`, `Aggregate` (`crop`) | 2 | 1 (2015Q3 hh 80086, groundnut seed 2 + 4 Tiya) | 1: 2010Q3 hh 40089, maize seed, `Purchased` False / True (`Quantity` 6 + 6, `Quantity_purchased` NA + 6, `u` `other specify` on both) | 0 |
| Uganda `plot_inputs`, `Aggregate` (`j`) | 69 (Avocado / Pawpaw / Pineapple -> Other Fruits; Eggplant / Pumpkins -> Other Veg.; all seed) | 2 (`Quantity`, `Value_purchased`) | 1: 2010-11 hh 2081000106, `Purchased` True / False, `Improved` False / NA | 66, all with null quantities (a sum leaves NA) |
| Uganda `crop_production`, `Aggregate` (`j`) | 2 (2018-19, Avocado + Pawpaw) | 0 | 2: `Unit_sold` (Sack 100 kg / Basket 20 kg), `KgFactor` (120 / 20) | 0 |
| EthiopiaRHS `crop_production`, `Aggregate` (`j`) | 2,965 (Barley, Wheat, Maize, Sorghum) | 2,840 (`Quantity`, `Area_ha`) | 0 | 125 with values (a sum doubles what Feature's de-dup serves) |
| Mali `plot_inputs`, `2014-15` / `2018-19` / `2021-22` | 3,026 / 2,722 / 2,723 | 669 / 622 / 623 | 2,278 / 2,024 / 2,024 (`Input_native`, `Unit_purchased`, `Purchased`, gift columns, `Improved`) | 71 / 68 / 68 |
| Mali `crop_production`, the same three | 827 / 775 / 796 | 297 / 278 / 286 | 301 / 280 / 286 (`Unit_sold`, `KgFactor`, months, `intercropped`, ...) | 56 / 51 / 54 |

Uganda's 3 rows collapsed at base are this mechanism: the 3 non-identical
`plot_inputs` groups, relabelled by the pre-existing `j` branch, not by #1964's.
No other country and label column collides.

The "only additive columns differ" counts above use a provisional,
hand-written additive set (`coll1964b.py` `ADD`: for `plot_inputs`
`Quantity`, `Quantity_purchased`, `Value_purchased`, `Cost`,
`Quantity_received_as_gift`, `Acquisition_quantity`, `Acquisition_value`),
not a declared one. They move with the answer to question 1.

Questions (proposal or consequence in brackets):
1. **Which columns are additive, and where is that declared?** The ruling
   says to name them from `lsms_library/data_info.yml`, but its
   `Columns: plot_inputs` block declares only `Derivation` and
   `Value_purchased` (`monetary: true`); `Quantity` and `Quantity_purchased`
   are not declared there at all, and no entry carries an additive flag.
   [Add an `additive: true` field to the `plot_inputs` entries the sum may
   touch, starting with `Quantity`, `Quantity_purchased`, `Value_purchased`.
   `data_info.yml` is a shared file and is read by fingerprinted code, so
   that edit gets its own hash probe before anything else lands.]
2. **Flags.** May `Purchased` and `Improved` be reduced with logical OR,
   NA-skipping, on a summed group? [Yes: "some of this input was purchased"
   stays true of the sum, and `Quantity_purchased` sums with it. Without it
   Nigeria's 2010Q3 group cannot be summed, and Nigeria stays dropped under
   `LSMS_GRAIN_STRICT=1`.]
3. **Units, in two separate cases.**
   a. *Unit columns that disagree* (`Unit_purchased`, `Unit_sold`,
      `KgFactor`): only in Mali's per-wave columns and Uganda
      `crop_production`, never in Nigeria. [Leave such a group unsummed,
      count it in an attrs report; Feature's collapse stays loud for it.]
   b. *A shared placeholder `u`* (`other specify`, `Unknown`): this is the
      Nigeria 2010Q3 case. Choose:
      - sum within an identical `u` label: Nigeria is kept under strict
        (if 2 is yes). Precedent: core's `food_acquired` additive sum in
        `_normalize_dataframe_index` sums duplicate `(t, v, i, j, u, s)`
        groups with no sentinel check, `u='Unknown'` included;
      - refuse: Nigeria stays dropped under strict, so constraint 5 cannot
        be met. Precedent: `food_quantities(units='units')` drops
        `u='Unknown'` rows rather than summing them into a pseudo-unit
        (GH #1068, ruling 2026-11-12).
      The pair itself: both rows record `Quantity` 6 in `other specify`,
      and one also records 6 purchased. It may be one seed lot entered
      under two crop codes (`Maize` and `Maize (unshelled, on the cob)`),
      in which case the sum serves 12 where the household used 6. The
      groundnut pair (2 + 4 Tiya, shelled and unshelled) is not open to
      that reading.
4. **Identical rows.** A group whose rows are identical and carry values is
   de-duplicated silently by `Feature` today, serving the value once; a sum
   doubles it. None in Nigeria or Uganda `plot_inputs`; Mali `plot_inputs`
   has 71 / 68 / 68 under its per-wave columns. Only the relabel can tell
   two distinct source crops from a true duplicate (inside
   `_collapse_duplicate_index` the rows look the same), which also fixes
   the placement on the relabel path. [Sum them, since the source rows are
   distinct crops, and report the count; or leave identical groups to the
   de-dup.] And do Uganda's 66 all-NA groups (a sum leaves NA) get the
   `relabel-sum` key? [No: nothing is constructed; collapse them to one row
   without a key.]
5. **Scope.** [`plot_inputs` only, as ruled ("additive input columns"), on
   both spellings of the crop level and for every label column, which
   brings in Mali's per-wave columns. `crop_production` (Uganda,
   EthiopiaRHS, Mali above) stays as it is pending its own ruling: summing
   `Area_ha` across crops double-counts intercropped land.]
6. **Other non-additive columns** (`Input_native`, `input_code_native` and
   the rest): [leave unsummed and count, as in 3a.]

What this census is and is not: a warm read (`fws-base-b`) of two tables at
`482d5bc3e`, not the cold measurement constraint 5 asks for. Nigeria's 2
destroyed rows and Uganda's 3 reconcile with the earlier `Feature` loss
counts (`d1964`); Mali's and EthiopiaRHS's groups were not cross-checked
against a `Feature` run.

### Q1 answers (maintainer, 2026-12-21) and the column classification

The maintainer answered the five questions: (1) sum only when every
non-additive column of the group agrees, otherwise leave today's behaviour;
(2) sum only rows with the identical unit label, placeholders included;
(3) rows from distinct source crops are distinct records, so identical rows
sum too (replaced by the ruling in the next subsection), an all-NA group
stays NA (`min_count=1`), and the `Derivation` key goes only where two or
more non-NA values were summed; (4) scope is
`plot_inputs` AND `crop_production`, additive columns declared
`additive: true` in `lsms_library/data_info.yml`, areas, prices, unit
factors, `Unit_sold` and every flag non-additive; (5) placement and
provenance as before. The `crop_production` columns had to be listed and
classified before building, stopping if any was not obvious.

Served columns, every country, no `labels=` (warm `fws-base-b`,
`scripts-fws/cols1964.py`, `out/fws-cols1964/cols1964.json`).
`crop_production`, 31 columns:

| class | columns |
|---|---|
| additive (summed, `min_count=1`) | `Quantity`, `Quantity_kg`, `Quantity_sold`, `Quantity_sold_kg`, `Value_sold`, `Value_harvested` (Nigeria: the household's valuation of the row's harvest), `Value_seed`, `Value_given`, `Value_lost` (GhanaLSS: market-replacement values of the harvest kept for seed, given away, lost) |
| key | `u` where it is a column (Mali, Nigeria, Tanzania); an index level elsewhere |
| reconciled by union | `Derivation` |
| must agree, served once | `Area_ha`, `cycle_area_native` (areas); `KgFactor`, `KgFactor_raw`, `KgFactor_sold` (unit factors); `Unit_sold`; `Condition_sold`, `condition_native`, `condition_sold_native`, `crop_variety`, `LossCause`, `harvest_status` (categories); `intercropped`, `perennial` (flags); `planting_month`, `harvest_month`, `harvest_start_month`, `months_harvested` (timing; Mali's `Quantity` is per-month harvest times `months_harvested`); `Y01` (Burkina 2014 crop-line ordinal), `Y07` (its completion code) |

No classification is unclear, so the build went ahead. Two kinds of
must-agree column veto any group by construction: an identifier of the
source line (`Y01`; in `plot_inputs` Malawi's `Source_row`, `Native_crop`,
`crop_code`, and the EHCVM `s16b*` / `grappe` / `menage` answers) and a
native-label column (`Input_native`, `input_code_native`). None is exempted;
the groups they veto are counted below.

`plot_inputs`: additive as ruled, `Quantity`, `Quantity_purchased`,
`Value_purchased`; key `u` (a column in Ethiopia, GhanaLSS, Mali, Nigeria,
Uganda); `Derivation` by union; every other column must agree. Columns that
hold quantities or values but are not on the ruled list are therefore
must-agree, which errs toward leaving a group unsummed: `Quantity_received_as_gift`
(9 countries), `Acquisition_quantity` and `Acquisition_value` (Malawi), `Cost`
(GhanaLSS).

EthiopiaRHS's `crop_production` key has no `plot_id`: two crops whose
`Area_ha` agree may be separate fields, served as one area with a summed
`Quantity`. The ruling covers this, and those groups are counted below.

### Identical groups: held, then ruled (maintainer, 2026-12-21)

A reviewer noted that an exact match on every column is the strongest sign of
a double entry, and the identical-rows answer (Q1 answer 3, "sum them too")
went back to the maintainer. While it was open the code carried one switch
(summed vs served once and counted). The ruling replaced answer 3:

- A group whose rows agree in every column (every additive and every
  non-additive column; NA equal to NA) is a double entry: served once, the
  first row unchanged, nothing summed, stamped `::<table>::relabel-dedup`.
  `Derivation` is provenance, not a recorded value: it is not compared, and
  the rows' keys are unioned.
- Rows that differ only in additive columns are still summed (rule 1), with
  `::<table>::relabel-sum` where some column summed two or more recorded
  values.
- Rows that differ in a non-additive column keep the loud collapse.
- The groups served once are counted and listed (source crops, key) per
  country, table and wave in `attrs['labels_collisions']`, which rides
  through `Feature()` as a new `_ATTRS_CARRIERS` entry; they are recorded in
  the `CONTENTS.org` of each country that has them; the full pair list is
  below, so the ruling can be revisited.

Built as ruled (`f5a3c8d0f`): `lsms_library/_relabel_sum.py`, called from
both relabel branches of `_finish_legacy_result` (the `crop` alias and `j`)
on `crop_production` and `plot_inputs` only. Four framework entries in
`lsms_library/derivations.yml` (`relabel-sum` and `relabel-dedup` for each
table), `basis: modelling-choice`; each `inputs` callable returns the rows
before the merge, per country, label column and wave, from the latest call.
The derivations attach unlists the four entries from every frame on which no
row carries one (the #2147 pattern), so a default frame lists none.

The whole served row is compared, `Derivation` excepted: Mali's
`crop_production` compares 17 columns, its `plot_inputs` 12, Uganda's
`plot_inputs` 6, EthiopiaRHS's `crop_production` 2 (`Quantity`, `Area_ha`).
The source crops of every group served once, and their classification, are
in the appendix at the end of this ledger.

### The questions as asked

1. **#1964 — two crops on one key.** Relabelling renames without summing
   (`reaggregate=False`, #787's contract for every non-derived table). On
   Nigeria `plot_inputs`, 2 keys hold two crops that share an Aggregate label
   (seed of `Maize` and `Maize (unshelled, on the cob)`, hh 40089 2010Q3; the
   two groundnut forms, hh 80086 2015Q3). The Country frame keeps all 4 rows.
   `Feature` promotes Nigeria's `u` into the index, finds the key repeated and
   collapses it: 2 rows destroyed with `GrainCollapseWarning`, and Nigeria
   dropped under `LSMS_GRAIN_STRICT=1`. Uganda's `plot_inputs` already does
   this at base (3 rows). Leave as is (loud), SUM the additive input columns
   on such keys, or refuse the relabel? Blocks nothing shipped.
2. **#2093 — precedence.** `ll.coverage()` now reads explicit > env >
   cwd journal > beside-package journal > packaged copy. The issue notes that
   a cwd checkout may be a different revision from the imported library; on
   a wheel install such a checkout still outranks the version-matched
   packaged copy. Keep (the cwd rung predates this change and
   `save_snapshot` writes through it), or put the packaged copy above the
   cwd rung when the package is not a checkout?
3. **#2016 — fit IDs of countries with withheld purchases.** Cote d'Ivoire,
   Guinea-Bissau and Togo hold purchases with a withheld (blank) amount,
   which are non-donors. Their prices, conversions, observations and check
   ratios do not move, but the manifest gains the `provenance` record and
   their held-out withheld rows move `held_out` -> `unknown` (3,125, 669,
   785), so their fit IDs change. Accept, or write the record only when the
   rule removes a row the estimator could have used?
4. **#1064 — the push gate.** A clone holding the in-tree `s3_creds` and
   `s3_write_creds` but no user-config `s3_creds` now reports `None`, so
   `can_write()` and `_check_write_access` refuse a push that its writer
   credential would have made. A valid WB key (whose unlock writes the user
   file) or copying the reader file to `~/.config/lsms_library/s3_creds`
   restores it. Accept, or report write on writer credentials alone?

No item stopped on its STOP condition: the MonthsSpent census found nothing
`pd.to_numeric` would blank, and for Malawi the lossless form was clear
(text, the form the cached read already served).

---

### Measurements

All base-vs-head comparisons ran in private roots; "warm" means a second read
from the same root.

**#2016** (`fws-fit-base` at `5b50bfdea`, `fws-fit-head` at `4eb1cf2ea`; warm
roots; one household in five held out; `scripts-fws/fit2016.py`,
`fitcmp.py`):

| fit | observations | ratios | prices / conversions | fit ID |
|---|---|---|---|---|
| Niger 2018-19, default market | 23,973 -> 21,557 | 4,382 -> 3,834 | 2.2% of 10,914 prices change | moves |
| Niger 2018-19, `market='country'` | 23,973 -> 21,557 | 5,845 -> 5,242 | 15% of 80 prices change | moves |
| Niger all waves, `market='country'` | 190,519 -> 186,258 | 47,845 -> 46,764 | 2.6% of 456 prices change | moves |
| Burkina Faso, Mali, Senegal, Uganda (all, country) | equal | equal | frame-equal | same |
| Cote d'Ivoire, Guinea-Bissau, Togo (all, country) | equal | equal | frame-equal except the `fit_id` column | moves (§6 Q3) |

*Round 1 only.* Round 2 (§7) also keeps Site Q's flagged purchases out, which
moves Niger all waves, Mali, Burkina Faso and Uganda further; Niger 2018-19,
Cote d'Ivoire, Guinea-Bissau, Senegal and Togo do not move.

Niger 2018-19 census: 108,333 rows, 89,819 purchased, 15,014 non-donor (all
`computed-last-purchase-quantity`, 12,227 also `flagged-purchase-local-median`),
9,355 of them with positive quantity and amount; 12,006 removed from the
eligible set, 3,002 held-out ones lose their check. Evaluation moves in
2018-19: `in_fit -> unknown` 2,416, `held_out -> unknown` 3,002.

**#2031 / #2184** (base census `fws-census-base` at `5b50bfdea`; head
`fws-h31` = `4eb1cf2ea` + the change, cold then warm; comparison `fws-bvh1`,
`scripts-fws/bvh.py`):

- MonthsSpent in 14 countries, 0 non-numeric values. Base dtypes: Benin and
  Togo int64, Guinea-Bissau Int64, India and Serbia int8, Serbia and
  Montenegro float32, Burkina Faso, Cote d'Ivoire, Kazakhstan, Liberia,
  Niger, Senegal and Uganda float64; Mali object cold (2014-15 str 36,825,
  2017-18 float 94,070, 2018-19 int 46,014) and string warm. Head: Float64
  in all 14, cold and warm.
- `visit`: Int64 cold, int64 warm at base in 10 countries (Albania, Benin,
  Burkina Faso, Cote d'Ivoire, GhanaLSS, Guinea-Bissau, Malawi, Niger,
  Senegal, Togo); int64 on both reads at head.
- Malawi `plot_inputs`: the nine H columns object cold / string warm at
  base; head cold == base WARM exactly (strict frame equality).
- People flags: Nigeria Float64 (farm_work 92,087 zeros, 37,489 ones, 241 NA)
  at base, boolean at head; every other country boolean on both. Base
  `Feature('people_last7days')` (850,934 rows) raised `ArrowInvalid` ("Could
  not convert 0.0 with type float: tried to convert to boolean"); head
  serializes cold and warm, flags `bool` per country in the stack.
- Head cold == head warm, strict, for all 65 compared cells. Base vs head:
  49 cells strict-equal; the other 16 move in dtype only (no value, key or
  missing cell): 14 roster `MonthsSpent`, Nigeria's flags, the Feature
  flag stack, plus `visit` and Malawi H against base cold.
- The 65 cells include every derived reader of the retyped columns that
  serves rows: `household_characteristics` for all 14 MonthsSpent countries
  (it filters on `MonthsSpent` through `roster_to_characteristics`), and
  `food_acquired` (whose `visit` level is also declared `int`) for eight
  countries: the seven EHCVM countries compared and Uganda. All are
  strict-equal base vs head against both base reads, Mali's 24,786
  household-wave rows included. No
  framework code reads the work flags (`rg`: the only `working_age` outside
  the country producers is `transformations.dependency_ratio`'s age-band
  parameter), so nothing does arithmetic on Nigeria's former floats.
- **#2083's writer cast** (`5e56d7b2f`, `sweep/framework-20261220`, not yet in
  development) makes `to_parquet` store an all-number object column as
  `Int64` / `float64`. It acts at WRITE time and on columns only; this
  lane's changes act at READ time (`_enforce_canonical_dtypes`,
  `_cast_declared_int_levels`) or in Malawi's producer. Composition: Mali
  `MonthsSpent` is numeric in that branch's parquet, and the canonical
  declaration serves it `Float64` either way (that commit measured the
  same `Float64`, cold and warm). The `visit` level is an index level, which
  the writer cast leaves alone. Malawi's nine H columns hold text by the
  time they reach `to_parquet`, so they stay text. merge-tree: both PR tips
  are clean against `sweep/framework-20261220`. One documentation overlap:
  that branch's Mali `CONTENTS.org` entry calls `MonthsSpent` "undeclared";
  after both merge it is declared.

**#1964** (`fws-m1964-{base,head}` on the warm `fws-base-b` root, base
`4eb1cf2ea` — its label code is `5b50bfdea`'s; `scripts-fws/meas1964.py`,
`d1964.py`): labels='Aggregate'.

| country, table | base | head |
|---|---|---|
| Nigeria crop_production | served unrelabelled | 25,587 of 66,090 rows relabelled; 77 -> 73 values; 5 crops / 7 rows pass through |
| Nigeria plot_inputs | served unrelabelled | 23,681 of 96,620 relabelled; 1 value (`(not crop-specific)`, 34,641 rows) passes; 2 keys repeat (4 rows) |
| Malawi crop_production / plot_inputs | unrelabelled | 78,762 / 79,111 relabelled (79,111 re-counted cold on 2026-12-23); 23 of 48 / 15 of 32 values pass through (104,750 / 213,250 rows) |
| Benin, Burkina Faso, Cote d'Ivoire, Guinea-Bissau, Mali, Niger, Senegal, Togo; Tanzania plot_inputs | unrelabelled | `LabelUnavailableError` (no Aggregate column) |
| Ethiopia, GhanaSPS, Tanzania crop_production; Ethiopia plot_inputs | raise | raise (unchanged) |
| EthiopiaRHS, GhanaLSS, Uganda (level `j`) | relabel | identical |

Feature, `LSMS_GRAIN_STRICT=1`: crop_production 720,024 rows (12 countries
kept, ten of them served unrelabelled: the eight EHCVM countries, Malawi and
Nigeria) -> 456,668 (GhanaLSS, Malawi, Nigeria, Uganda); plot_inputs
1,049,132 (11 kept; Uganda and Cote d'Ivoire already dropped by the strict
collapse at base) -> 313,089 (GhanaLSS, Malawi; Nigeria now dropped by the
strict collapse, §6 Q1). The measurement script is `scripts-fws/meas1964.py`
(run by `m1964step.sh`); it was overwritten in place by the mutant list
`m1964.py` and restored verbatim from the session transcript. Without strict: Nigeria plot_inputs 96,618 rows
(2 destroyed, `GrainCollapseWarning`), Uganda 149,209 (3 destroyed, as at
base). Default calls (no `labels=`) identical at both levels. Values of every
frame that served at both: equal.

**#1964 merge, cold** (steps `fws-mc-base` at `67a0e994b` and `fws-mc-head`
at `f5a3c8d0f`, each in its own empty private root; `scripts-fws/meas1964c.py`
via `meas1964cstep.sh`, compared by `cmp1964.py` in step `fws-cmp1964b`;
`out/fws-cmp1964b/cmp.json`). The base is the parent of the code commit: the
crop relabel of `8a0e4a9e6` and the `additive: true` declarations, without
the merge. Every country declaring either table, the default frame and every
text label column of its food label table: 30 default frames and 112 label
frames per arm.

- Default frames (no `labels=`): **30 of 30 frame-equal** base vs head
  (`assert_frame_equal`, exact, and row hash). The 101 label frames in which
  no key repeats are hash-equal too.
- Controls, 19 cells (`food_acquired` default and `Aggregate`,
  `plot_features`, `plot_labor`, `household_roster` for Nigeria, Uganda,
  Mali, EthiopiaRHS where declared): all hash-equal.
- The 11 label frames where a key repeats, with three checks each, all true:
  base rows minus head rows equals the record's `rows_merged`; the rows on
  keys that do not repeat at base are frame-equal; each summed group's
  additive columns equal the base rows' sum (`min_count=1`), and each group
  served once equals its base first row.

| country, table, label column | groups | served once | summed (stamped) | rows saved | left (rows) | left because |
|---|---|---|---|---|---|---|
| EthiopiaRHS `crop_production`, `Aggregate` | 2,965 | 125 | 510 (478) | 692 | 2,330 (5,138) | `Area_ha` 2,330 |
| Mali `crop_production`, `2014-15` | 827 | 229 | 297 (297) | 592 | 301 (658) | `harvest_month` 126, `Unit_sold` 95, `planting_month` 53, ... |
| Mali `crop_production`, `2018-19` | 775 | 217 | 278 (278) | 553 | 280 (591) | the same columns |
| Mali `crop_production`, `2021-22` | 796 | 224 | 286 (286) | 573 | 286 (614) | the same columns |
| Uganda `crop_production`, `Aggregate Label` | 2 | 0 | 0 | 0 | 2 (4) | `Unit_sold` 2, `KgFactor` 2 |
| Mali `plot_inputs`, `2014-15` | 3,026 | 79 | 669 (648) | 784 | 2,278 (5,904) | `Input_native` / `input_code_native` 2,235, `Purchased` 774, `Unit_purchased` 767, ... |
| Mali `plot_inputs`, `2018-19` | 2,722 | 76 | 622 (601) | 727 | 2,024 (4,760) | `Input_native` / `input_code_native` 1,984, ... |
| Mali `plot_inputs`, `2021-22` | 2,723 | 76 | 623 (602) | 728 | 2,024 (4,760) | the same columns |
| Nigeria `plot_inputs`, `Aggregate Label` | 2 | 0 | 1 (1) | 1 | 1 (2) | `Purchased` 1 (2010Q3 hh 40089) |
| Uganda `plot_inputs`, `Aggregate Label` | 69 | 66 | 2 (2) | 68 | 1 (2) | `Purchased` 1, `Improved` 1 (2010-11 hh 2081000106) |

No group is made of rows of one source crop. Nigeria `crop_production`
(`Aggregate Label`) repeats no key. Per wave:

| country, table, label column | wave: served once / summed (stamped) / rows saved / left (rows) |
|---|---|
| EthiopiaRHS crop, `Aggregate` | 1994a 19 / 79 (63) / 105 / 467 (1,045); 1994b 13 / 138 (138) / 169 / 0; 1995 38 / 43 (34) / 89 / 474 (1,064); 1997 21 / 110 (103) / 147 / 403 (898); 2004 17 / 97 (97) / 117 / 371 (775); 2009 17 / 43 (43) / 65 / 615 (1,356) |
| Mali crop, `2014-15` | 2014-15 27 / 82 / 123 / 141 (314); 2017-18 30 / 24 / 57 / 88 (184); 2018-19 36 / 113 / 164 / 37 (84); 2021-22 136 / 78 / 248 / 35 (76) |
| Mali crop, `2018-19` | 2014-15 22 / 70 / 100 / 134 (283); 2017-18 29 / 21 / 52 / 77 (157); 2018-19 35 / 108 / 157 / 37 (83); 2021-22 131 / 79 / 244 / 32 (68) |
| Mali crop, `2021-22` | 2014-15 23 / 74 / 107 / 139 (300); 2017-18 29 / 21 / 52 / 77 (159); 2018-19 38 / 112 / 166 / 36 (82); 2021-22 134 / 79 / 248 / 34 (73) |
| Mali inputs, `2014-15` | 2014-15 66 / 369 (348) / 467 / 21 (42); 2017-18 13 / 300 / 317 / 22 (46); 2018-19 0 / 0 / 0 / 963 (2,524); 2021-22 0 / 0 / 0 / 1,272 (3,292) |
| Mali inputs, `2018-19` | 2014-15 64 / 351 (330) / 441 / 21 (42); 2017-18 12 / 271 / 286 / 19 (40); 2018-19 0 / 0 / 0 / 844 (2,002); 2021-22 0 / 0 / 0 / 1,140 (2,676) |
| Mali inputs, `2021-22` | 2014-15 64 / 352 (331) / 442 / 21 (42); 2017-18 12 / 271 / 286 / 19 (40); 2018-19 0 / 0 / 0 / 844 (2,002); 2021-22 0 / 0 / 0 / 1,140 (2,676) |
| Nigeria inputs, `Aggregate Label` | 2010Q3 0 / 0 / 0 / 1 (2); 2015Q3 0 / 1 (1) / 1 / 0 |
| Uganda inputs, `Aggregate Label` | 2009-10 14 / 0 / 14 / 0; 2010-11 25 / 0 / 25 / 1 (2); 2011-12 12 / 1 (1) / 13 / 0; 2013-14 4 / 1 (1) / 5 / 0; 2015-16 6 / 0 / 6 / 0; 2018-19 4 / 0 / 4 / 0; 2019-20 1 / 0 / 1 / 0 |
| Uganda crop, `Aggregate Label` | 2018-19 0 / 0 / 0 / 2 (4) |

**Mali's large counts are an artifact of its label table.** Its
`harmonize_food` columns `2014-15`, `2018-19`, `2021-22` hold `x` / `---`
(the label occurs in that wave or not). `labels=` accepts any text column, so
`crop_production(labels='2014-15')` serves 50,116 of 50,752 rows with crop
`x` and `plot_inputs` 41,754 of 294,636 (most of the rest is `(not
crop-specific)`); that relabel predates the merge (`8a0e4a9e6`). The merge
then treats every crop of a plot as one key. The counts measure the marker,
not a grouping of crops. Recorded in Mali's `CONTENTS.org`; residual below.

**Feature, `LSMS_GRAIN_STRICT=1`, single country, every repeating cell; and
the all-country `Aggregate` and default calls**, base vs head:

| call | base | head |
|---|---|---|
| Nigeria `plot_inputs`, `Aggregate Label` | dropped | dropped (40089 left) |
| Nigeria `crop_production`, `Aggregate` (in the all-country call) | kept, 66,090 | kept, 66,090 (no key repeats) |
| Uganda `plot_inputs`, `Aggregate Label` | dropped | dropped (2081000106 left) |
| Mali, both tables, each of the three columns | dropped | dropped |
| EthiopiaRHS `crop_production`, `Aggregate` | kept, 17,523 rows, 6,465 on a repeated index | kept, 16,831 rows, 5,138 on a repeated index, record carried |
| Uganda `crop_production`, `Aggregate Label` | kept, 156,351, 4 on a repeated index | the same, record carried |
| all countries, `crop_production`, `Aggregate` | 456,668 (GhanaLSS, Malawi, Nigeria, Uganda) | identical |
| all countries, `plot_inputs`, `Aggregate` | 313,089 (GhanaLSS, Malawi) | identical |
| all countries, default, both tables | 860,461 / 1,378,936 | identical |

So under strict only `crop_production` keeps Nigeria, before and after.
"Left groups keep today's loud collapse" holds where `Feature` must align the
index (Nigeria's and Mali's `u` column is promoted, then collapsed). It does
not hold for EthiopiaRHS and Uganda `crop_production`, whose index needs no
alignment: their left groups are served on a repeated index with no warning,
as before (residual below). EthiopiaRHS is not in the all-country
`crop_production` result at base or head. The cause is its index, not the
merge or the lever: step `fws-drop1964` (`e31df5b0f`, cold, not strict) ran
`Feature('crop_production')(['EthiopiaRHS', 'Nigeria', 'Uganda'])` with and
without `labels='Aggregate'`, and both warn "excluded 1 country frame(s)
['EthiopiaRHS'] with a divergent index shape ... (kept the canonical index
declared in data_info.yml)": its `Country` index is `(i, t, v, j, u)`, with
no `plot_id`, `condition`, `season` or `production_obs`. So its left groups
reach a user on a repeated index only through a single-country `Feature` or
`Country` call.

**#1085**: the shipped tree has 49 entries, all resolving inside the root;
`ll.countries()` unchanged.

**#2093** (`fws-whl2-{base,head}`, `scripts-fws/wheel2093.sh`, poetry-core
2.5.0 + dynamic versioning, real `poetry build`): head wheel and sdist carry
`lsms_library/coverage_snapshot.csv`, 280,109 bytes, equal to the journal
(sha256 prefix `9ec0d50329c2a000`); wheel from sdist carries it; no `.coder/`
in the wheel; `pip --target` install into an empty cwd: import identity
asserted, `packaged_snapshot_path()` is a file, `_read_snapshot_path()` is
it, `ll.coverage()` -> 2,768 x 7, 38 countries (the journal's own tiers:
`sane` 1,708, `absent` 529, `undeclared` 470, `correctly-empty` 18, six
other tiers 43). Base: no snapshot,
`FileNotFoundError`. The first design (a symlink) put
`.coder/coverage/latest.csv` at the wheel ROOT and nothing in the package:
poetry-core's `BuildIncludeFile` resolves the link. Nothing published.

### Hash probe (`scripts-ugr/hashprobe.py` / `hashcmp.py`)

| change | table | wave | btf | fwimp | positive control (`df_data_grabber` no-op) |
|---|---|---|---|---|---|
| #2016 (`fws-h2016`, base `5b50bfdea`) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 |
| #2031 + #2184 (`fws-h2031` vs `h2016`) | 26/559 (Malawi) | 156/2,345 (Malawi) | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 |
| #1085 + #1064 + #1964 + #2093 (`fws-hrh` vs `fws-hrb` at `c0f859afe`, the working-tree patch) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 |
| #2184 alone (`fws-hp5449` at `5449b1770` vs `fws-hpc0f8` at `c0f859afe`) | 0/559 | 0/2,345 | 0/45 | 0/38 | (control below) |
| PR B at its committed tips (`fws-hpc0f8` at `c0f859afe` vs `fws-hp333c` at `333ca5def`, including the `5c785ed4b` move) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 (no-op at `333ca5def`) |
| #1964 `additive: true` declarations (`fws-hpdi` at `67a0e994b` vs `fws-hp333c`) | 0/559 | 0/2,345 | 0/45 | 0/38 | (as above) |
| #1964 merge (`fws-hp1964` at `f5a3c8d0f` vs `fws-hpdi`) | 0/559 | 0/2,345 | 0/45 | 0/38 | 559 / 2,315 / 45 / 11 (no-op at `f5a3c8d0f`) |
| a no-op inside `_relabel_sum.sum_relabel_collisions` (at `f5a3c8d0f`) | 0/559 | 0/2,345 | 0/45 | 0/38 | |

Malawi moves because `malawi.py` is a country module; the `data_info.yml`
declarations and `_cast_declared_int_levels` move nothing (a no-op inside the
cast moved nothing either). #2184 is a `data_info.yml` declaration, a
Nigeria `CONTENTS.org` entry (not a build input) and a test: 0, measured.
The last two rows are measured on the published commits, not inferred.

### Tests and mutants

| item | tests | result | mutants (all killed) |
|---|---|---|---|
| #2016 | `test_gh2016_metrology_provenance.py` + metrology files | 227 passed | M2016a-e |
| #2031, #2184 | `test_gh2031_{visit_level_dtype,malawi_h_text,monthsspent_dtype}.py`, `test_gh2184_work_flag_dtype.py`, `test_gh1190_*`, roster/interview_date/schema files | 709 passed, 7 skipped (`fws-t31j`, warm head root); the four new files verbose: 33 passed, 0 skipped (all 7 ISA served-dtype cases ran) | M2031i-no-monthsspent-decl, -monthsspent-int, M2031ii-no-text-cast, -text-loses-blanks, M2031iii-no-cast-call, -cast-despite-na, -cast-any-level, M2184-no-farm-work-decl, -flags-float |
| #1964 | `test_gh1964_crop_labels.py` + label files | 202 passed | M1964-no-alias-branch, -alias-reaggregates, -alias-lookup-broken, -rename-on-j |
| #1964 merge | `test_gh1964_relabel_sum.py` (new, 23 tests; 25 from `959effcce`), `test_gh1964_crop_labels.py`, `test_feature_attrs_carriers.py` (the carrier list pinned), `test_derivations.py` | 113 passed (`fws-t1964v5`); 242 passed on the tree merged with GitHub development `d84f5ee6d` (`fws-tmerge`, adds `test_gh2032_common_grain_pairing.py`, `test_gh1499_numeric_additive.py`) | 19: no_agree, no_distinct, na_agrees, u_not_key, key_without_two, no_min_count, area_summed, identical_never, identical_ignores_additive, derivation_compared, dedup_stamped_as_sum, union_drops_existing, no_table_gate, dedup_inputs_unfiled, dedup_groups_unlisted, alias_unwired, j_unwired, no_unlisting, no_carrier (`scripts-fws/mut1964.py`, `mut1964b.py`) |
| #1964 record is plain JSON (`959effcce`) | two tests: the record through `json.dumps` with no `default=` (what pandas does on `to_parquet`) and a parquet round trip, on a group served once whose `u` is missing, a summed and a left group; and the Country and two-country Feature frames written with `to_parquet` | `fws-tjson` at `602d314b4`: both #1964 files, 33 passed | 3: numpy_int_in_record, na_in_listed_key, tuple_source (`scripts-fws/mut1964c.py`), all killed |
| #1085 | `test_catalog.py`, `test_provenance.py`, `test_cli.py`, `test_module_shadowing.py` | 72 passed | M1085-listing-ignores-containment, -constructor-ignores-containment, -predicate-unresolved-root |
| #1064 | `test_data_access.py`, `test_s3_unlock.py`, `test_s3_credential_precedence.py`, `test_gh1001_*` | 83 passed | M1064-intree-reader-restored, -intree-writer-dropped, -empty-user-reader-counts |
| #2093 | `test_gh2093_packaged_coverage_snapshot.py`, `test_coverage_matrix.py` | 91 passed | M2093-no-packaged-rung, -packaged-first, -env-replaced-by-packaged, -no-include, -build-skips-stage |

All runs `--dist=loadfile`, explicit `-n`, BLAS pinned to 1,
`LSMS_BUILD_WORKERS=1`, output to files.

Whole suite, data-free (`-m "not requires_s3"`, `-n 8`, step `fws-full-head`
at `a34e352b5`, every code item applied): **21,088 passed, 43 skipped, 5
xfailed, rc 0**, 24 min 44 s. The commits after it are two AGENTS.md
sentences and the #1964 move, which was retested on its own (202 passed,
four mutants killed; `fws-t1964c`, `fws-mu1964c`).

### Merge-tree (`git merge-tree --write-tree`, head vs each ref)

Clean against GitHub development `8034b77db` and every open `sweep/*` branch
dated 2026-12-19 to 2026-12-21, except `sweep/followups-20261219` and
`sweep/review-followups-20261219`, which conflict with `5b50bfdea` and
`8034b77db` themselves (no PR, stale). The Niger entry first appended at the
end of `Niger/_/CONTENTS.org` (`7f7278166`) collided with
`sweep/missing-code-decisions-20261221`; `5a2640f96` moved it between the two
#1708 sections. `sweep/agw-consumption-20261221` (#2212, published during
this lane) inserts its `consumption` serve between the Mali s05 block and the
`market=` step of `_finish_legacy_result`, exactly where `8a0e4a9e6` had put
the #1964 crop-alias branch; the next commit moves that branch up the same
`if`/`elif` chain, next to the `assets` branch. The move does not change
behaviour: `_j_alias_level` answers only where `j` is not an index level, so
the crop and `j` branches never both match, and no `assets` table declares a
crop alias. The #1964 tests and all four mutants were rerun on it (below).
Both PR tips were checked again after that commit: PR A (`c0f859afe`) and
PR B (HEAD) are clean against `8034b77db` and against 37 of the 39 other
sweep branches dated 2026-12-19 to 2026-12-21. The other two are the stale
2026-12-19 branches named above. `git diff --check
5b50bfdea...HEAD`: clean.

Development has since moved to `386659e7c` (PR #2223,
`sweep/input-partial-20261220`, 13 commits past `8034b77db`). That commit is
not in the local mirror, and this lane may not `git fetch`. `gh api compare`
lists its six files, and one of them is also edited here:
`tests/test_gh1190_selected_farm_carrier.py`. PR #2223 changes the
`nitrogen_kg` test, and this lane changes the native-H oracle. The merged
branch's tip `fc88c5aa4` is local. merge-tree of both PR tips against it:
clean. The merged tree was run on the node (step `fws-t2223m`, the merge
applied to `fc88c5aa4`, warm root) through
`test_gh1190_selected_farm_carrier.py`, `test_partial_input_plots.py`,
`test_1696_dap_catchall_nitrogen.py` and this lane's four dtype test files:
160 passed, 0 skipped.

Again for the #1964 merge (`f5a3c8d0f`), against a bare partial clone of
GitHub (`/local/job43405246/gh-fws.git`, development `d84f5ee6d`, PR #2213
merged): clean; and against #2235's head `c0f859afe` (an ancestor): clean.
Development since `5b50bfdea` adds a `feature.py` record (#2032,
`common_grain_pairing`) but no `_ATTRS_CARRIERS` entry, so the pinned carrier
list holds; the merged tree passes the tests named above.

At `835178ccd` (after the docs commit `62597adc5` and the move below), against
development `d84f5ee6d` (still GitHub's head, read with `gh api`), against
#2235's head `c0f859afe`, and against the 43 other `sweep/*` branches dated
2026-12-19 or later:

- `62597adc5` (the #1964 merge's docs) had added three conflicts, all moved
  away by `835178ccd`, which changes no entry's text:
  `sweep/plot-labor-keys-20261221` rewrites the `# plot_labor:` comment that
  the four relabel entries preceded in `derivations.yml` (they now open the
  file, after its header; the blank line before that comment made git place
  the block against it wherever it sat after `purchase-gap-median`);
  `sweep/crop-disposition-20261221` adds its `crop_disposition` columns at the
  end of `crop_production`'s, where the flag-only columns were (now before
  `Quantity_kg`); `sweep/agw-participation-note-20261221` extends the
  `missing_codes` import beside which `feature.py` imported the record's key
  (now with the other label-record imports).
- Left, and not removable from this side: `sweep/agw-consumption-20261221`,
  `sweep/agw-participation-note-20261221` and `sweep/framework-20261220` each
  append a carrier at the end of `_ATTRS_CARRIERS` and to the pinned lists in
  `tests/test_feature_attrs_carriers.py`, as this branch does; the three
  already conflict with each other there. The resolution keeps every entry,
  in merge order, with the index assertions renumbered.
- Left, in PR A: `sweep/agw-ehcvm-malawi-20261221` (published today) closes
  the exempt-name set in `tests/test_gh1190_selected_farm_carrier.py` on the
  line `5449b1770` (#2031 ii) extends with `'_H_TEXT_ACROSS_WAVES',
  '_as_recorded_text'`. The resolution keeps both: the set closed with the
  #2031 names, then that branch's two `added|=` lines.
- Stale, as before: `sweep/followups-20261219` and
  `sweep/review-followups-20261219` conflict with `5b50bfdea` and with
  development themselves.

`git diff --check 5b50bfdea...HEAD`: clean.

The move was rerun at `835178ccd` (step `fws-t1964v7`, `-n 2 --dist=loadfile`,
cold private root, `-m "not requires_s3" -k "not TestDelivered"`): both #1964
files, `test_feature_attrs_carriers.py`, `test_derivations.py`, the other
test files that name the framework derivations registry
(`test_gh1045_parse_datetime.py`, `test_gh1503_record_caches_do_not_cross_tests.py`,
`test_gh1578_derivation_duplicates.py`, `test_plot_labor_derivations.py`,
`test_purchase_gap_valuation.py`), and `test_schema_consistency.py`,
`test_declared_spellings.py`: 665 passed, 4 skipped, 1 xfailed. Not every
test that reads `data_info.yml`; the full suite below covers those. No reader
of `data_info.yml` orders served columns by declaration order (`rg` over
`lsms_library/`: `feature._load_global_columns`, `diagnostics`, `country`'s
spellings and dtype loaders, `currency`, `_relabel_sum` all key by name;
`Feature.columns` lists `required` columns only, and the flag-only entries
have none). Hashes: not re-probed; `fws-hp1964` measured the added text at 0
of 559 / 2,345 / 45 / 38, and the move reorders that text.

**Full suite.** `fws-full4` at `f5a3c8d0f` (`-n 6 --dist=loadfile`, cold
private root, `-m "not requires_s3"`): 21,110 passed, 43 skipped, 5 xfailed,
**1 failed**, in 46 min: `test_gh1136_roster_derived_attrs.py::
test_two_waves_carry_what_the_roster_carries`, which requires every `Feature`
carrier to be carried by the roster or listed in its `NOT_CARRIED` with a
reason. The new carrier is crop-table only; `53f2be33c` lists it (placed
after `labels_ambiguous`, clear of the two branches that append there).
`fws-full6` reran the whole suite at `53f2be33c` (same form): **21,113
passed, 43 skipped, 5 xfailed, 0 failed**, in 28 min.

Merge-tree rerun at `2457a93ab`: the same result as at `835178ccd` (clean
against development `d84f5ee6d` and `c0f859afe`; the same three carrier-tail
branches, `agw-ehcvm-malawi` against PR A's test, and the two stale branches).
The tree merged with development (`git merge-tree` in the GitHub clone, applied
as `scripts-fws/merge-dev-2457.patch` on `2457a93ab`, step `fws-tmerge2`): both
#1964 files, `test_feature_attrs_carriers.py`, `test_gh1136_roster_derived_attrs.py`,
`test_derivations.py`, `test_gh2032_common_grain_pairing.py`,
`test_gh1499_numeric_additive.py`, and the six test files development changed
that read `data_info.yml`'s `Columns` or the framework registry
(`test_crop_kg_factor.py`, `test_gh2104_food_acquired_price_schema.py`,
`test_gh2124_ethiopia_kg_estimate.py`, `test_gh2194_ethiopia_w2_unit_cf.py`,
`test_purchase_gap_valuation.py`, `test_uganda_crop_condition.py`): 453
passed, 2 skipped. None of development's 40 changed test files enumerates the
carriers. Not the whole suite on the merged tree.

### Phase 3: verification

- `_provenance` (#2016) — OK (§5): calls `_purchase_gap_donors`; no copy.
- `_cast_declared_int_levels` (#2031 iii) — OK (§4): lossless only; `visit` only.
- `malawi._as_recorded_text` (#2031 ii) — OK (§3): the cached form, not a new one.
- `data_info.yml` MonthsSpent and flags — OK (§3, §4): declarations, asserted served.
- `Country._relabel_j(level=)`, `_j_alias_level` (#1964) — OK (§5): contract unchanged.
- `catalog._resolves_within` (#1085) — OK (§5): one predicate, both callers.
- `_check_remote_access` (#1064) — OK (§3): writer rungs kept as the acquisition exception.
- `_read_snapshot_path`, `packaged_snapshot_path` (#2093) — OK (§5): nothing writes the packaged copy.

---

### PR split

Commits on `sweep/framework-small-20261221` (base `5b50bfdea`):

```
4eb1cf2ea  #2016 Metrology donor rule
5449b1770  #2031
c0f859afe  #2184
7f7278166  #2016 Niger CONTENTS entry (appended at end of file)
b789ddbb3  #1085
a48e54d31  #1064
5a2640f96  #2016 move the Niger entry (clean against missing-code-decisions)
8a0e4a9e6  #1964
a34e352b5  #2093
69df23173  #1964 AGENTS.md correction
83b0ed48d  #1964 AGENTS.md correction (Nigeria)
5c785ed4b  #1964 move the crop-alias branch (clean against agw-consumption)
4dd4131a2, e324af37b, 309332472  ledger: rulings, census, classification
67a0e994b  #1964 additive: true declarations (data_info.yml)
f5a3c8d0f  #1964 the relabel merge (sum / serve once / leave)
62597adc5  #1964 CONTENTS (EthiopiaRHS, Mali, Uganda), AGENTS.md, this ledger
835178ccd  #1964 entries moved clear of three other branches' hunks
e31df5b0f  ledger: merge-tree at 835178ccd, the registry-file tests
959effcce  #1964 tests: the record is plain JSON, survives to_parquet
602d314b4  label guide and AGENTS.md: a crop relabel now merges
c36cf119f  EthiopiaRHS's multi-country exclusion, measured (fws-drop1964)
53f2be33c  test_gh1136: labels_collisions is not a roster carrier
6ca667453, (this)  ledger: the full suite, its fix, the rerun at 53f2be33c
```

- **PR A (AgWelfare): `5b50bfdea..c0f859afe`** — #2016, #2031, #2184. Clean
  against development and every open sweep branch.
- **PR B, stacked on A: `c0f859afe..HEAD`** (plus this ledger) — #1085, #1064, #1964,
  #2093, plus the Niger #2016 measurement entry (net effect of `7f7278166` +
  `5a2640f96`, placed where nothing else edits).

### Draft PR body A

Round 2 (after the review of `c0f859afe`). Proposed title: **"Metrology
keeps the #2147 non-donors (estimated amounts, suspect lots, Site Q
quantities) out of its fit and checks; one dtype cold and warm (#2016, #2031,
#2184)"**.

> Resolves #2016, resolves #2031, resolves #2184.
>
> **#2016 — `Metrology.capeau_dercon` applies the #2147 purchase-gap donor
> rule, both halves, by default.** By rulings of 2026-12-21, a purchase the
> purchase-gap rung would refuse as a donor neither trains the fit nor gets a
> validation ratio; it stays in the attached reports with evaluation
> `unknown`. Both halves are called, not copied:
>
> - a `Derivation` key whose class in
>   `transformations.PURCHASE_GAP_NON_DONOR_CLASSES` is
>   `estimated-from-others`, `suspect-lot` or `withheld`. In Niger 2018-19 the
>   suspect lot `computed-last-purchase-quantity` marks 15,014 purchases, a
>   superset of the 12,227 revalued at other households' median (#1708);
> - a `Quantity` that Site Q flags in either tail
>   (`quantity_audit.implausible_quantities`, the predicate the rung calls),
>   judged within each country. A frame without a `Derivation` column can
>   meet only this half.
>
> Training and validation are governed separately. `eligible=` replaces the
> rule for training only. A new switch, `validate_non_donors=False`, admits
> the flagged held-out purchases as validation targets. With
> `eligible=pd.Series(True, index=food.index)` and `validate_non_donors=True`
> the fit and its checks are those of base; only the fit ID differs, because
> the manifest carries the record. `manifest['options']['provenance']` counts
> the flagged purchases by `Derivation` key and by Site Q tail: all of them,
> those kept out of (or admitted to) training, and those kept out of (or
> admitted to) validation. It is written only when the reports hold one.
>
> Measured warm, holding out every fifth household of the sorted distinct
> ids (`np.sort(pd.unique(i))[::5]`):
>
> | fit (`market` default unless stated) | base `5b50bfdea` | round 1 `c0f859afe` | this PR |
> |---|---|---|---|
> | Niger 2018-19: observations / ratios | 23,973 / 4,382 | 21,557 / 3,834 | 21,557 / 3,834 |
> | Niger 2018-19, `market='country'`: ratios | 5,845 | 5,242 | 5,242 |
> | Niger, all waves, `country`: observations / ratios | 190,519 / 47,845 | 186,258 / 46,764 | 186,118 / 46,715 |
> | Mali, all waves, `country`: observations / ratios | 157,634 / 39,228 | 157,634 / 39,228 | 157,618 / 39,221 |
> | Burkina Faso, all waves, `country`: observations | 172,043 | 172,043 | 172,042 |
> | Uganda, all waves, `country`: observations | 121,002 | 121,002 | 120,996 |
> | Cote d'Ivoire / Guinea-Bissau / Togo, `country`: held-out labels | 90,288 / 38,044 / 33,762 | 87,163 / 37,375 / 32,977 | 87,163 / 37,375 / 32,977 |
>
> Niger 2018-19: the class half marks 15,014 purchases and Site Q none; 12,006
> are kept out of training and 3,002 out of validation. Across Niger's waves
> Site Q flags 203 purchases (100 high, 103 low): 140 of them trained the
> round-1 fit and 51 were held-out targets; now none. Mali, the review's
> case: Site Q flags 64 rows, 39 of them purchases (all high); 16 trained the
> round-1 fit and 9 were held-out targets (6 with a check ratio, 7 with
> `market='country'`); now 0 and 0, and the record counts 30 kept out of
> training and 9 out of validation. Burkina Faso (5 flagged purchases) and
> Uganda (10) move by one and six training rows. Against round 1, prices
> move in these four (Niger 33 of 456 rows; Mali 7 of 390; Burkina Faso 1 of
> 250; Uganda 4 of 869; relative tolerance 1e-5); against base, Niger's
> all-waves fit moves 45 of 456 prices and 135 of 2,984 conversions
> (`out/fws-fitcmp3.json`). Cote d'Ivoire, Guinea-Bissau, Senegal and Togo keep base's prices,
> conversions, observations and ratios; their fit ID changes, and in Cote
> d'Ivoire, Guinea-Bissau and Togo the held-out non-donor purchases are
> labelled `unknown`, not `held_out`: 3,125, 669 and 785 rows with this
> holdout. (The review counts 3,049, 618 and 746: its record's
> `excluded_from_validation` under its own holdout, `hh.unique()[::5]` in
> frame order, `evidence/scripts/metro.py:33`.)
> Senegal's one flagged purchase and Togo's two trained nothing at round 1.
> With both switches every one of the ten fits equals base's in prices,
> conversions, ratios and labels; only the fit ID differs.
>
> Read path: 0 hashes (Malawi's 26 tables move for #2031, below).
>
> **#2031 — one dtype, cold and warm.** (i) `household_roster.MonthsSpent` is
> declared `float`, `optional: true`: `Float64` in all 14 countries that
> serve it (Mali was `object` cold, `string` warm; Guinea-Bissau was `Int64`,
> and its test now pins `Float64` and whole months). A census found no value
> `pd.to_numeric` would blank. (ii) Malawi's producer writes the nine Module
> H answers that are text in 2010-11 and 2013-14 and numbers later as text in
> every wave, the form the cached all-waves read already served; a cold read
> now equals base's warm read exactly. A lone late-wave request
> (`plot_inputs(waves=['2019-20'])`) used to get `float64` and now gets text
> too; `pd.to_numeric` recovers every numeric cell. (iii) `_finalize_result`
> casts the `visit` level from `Int64` to `int64` where it holds no NA (10
> countries served `Int64` cold, `int64` warm). Cold == warm for all 65
> compared cells; base vs head moves dtypes only. Hashes: Malawi re-warms (26
> tables, 156 wave tables; `malawi.py` is a country module); nothing else.
>
> **#2184 — the work flags are Boolean everywhere.** `data_info.yml` declares
> `farm_work`, `SOB_work`, `wage_work` and `working_age` `bool`,
> `optional: true`; Nigeria's float 0/1 is now served `boolean` like every
> other country. `Feature('people_last7days')()` (1,810,067 rows, 13
> countries; and the issue's eight-country call, 850,934 rows) raised
> `ArrowInvalid` on `to_parquet` at base and now serializes. Nigeria moves in
> dtype only. 0 hashes.
>
> `household_characteristics` (which filters on `MonthsSpent`) is
> strict-equal base vs head in all 14 MonthsSpent countries. The pre-existing
> oracle in `tests/test_gh1190_selected_farm_carrier.py` changes with (ii):
> those nine columns are expected as their `str()`.
>
> **Merge note, `sweep/agw-ehcvm-malawi-20261221`.** That branch and this PR
> both edit `tests/test_gh1190_selected_farm_carrier.py` at the set closed by
> `...'inputs_ihps_v_draw_ea'}`. Keep both: close the set with the #2031
> names (`'_H_TEXT_ACROSS_WAVES', '_as_recorded_text'`), then add that
> branch's two `added |=` lines, `{'UNKNOWN_CROP', 'crop_source_fingerprint'}`
> and `{'P_CONDITION_NATIVE', 'p_condition_labels', '_native_conditions'}`.
> Whichever merges second applies it.
>
> Tests: `test_gh2016_metrology_provenance.py`, `test_gh2031_*.py` (three),
> `test_gh2184_work_flag_dtype.py`, and the Guinea-Bissau roster pin; mutants
> killed for each item (11 of 11 for round 2). Ledger:
> `.coder/ledger/sweep-framework-small-20261221.md` (§6 rulings, §7 round 2,
> the holdout recipe).
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft PR body B

*Rewritten 2026-12-22 under the maintainer's rulings of that day; the line
on the one EthiopiaRHS household over its land, open while it was with the maintainer, is
closed by the third ruling of that day (keep summing). Revised 2026-12-23
for the ruling on Mali's `x` / `---` (§9), which also closes the
`crop_disposition` question.*

> Addresses #1964, #1085, #1064 and #2093.
> Stacked on PR A, which merged as #2235 (`98a72e59d`). Based on
> development `fcdb1c114`.
>
> **The maintainer's rulings this PR implements**
>
> - 2026-12-21, #1964 Q1: where a crop relabel puts rows of two source crops
>   on one key, SUM the additive columns, on the read path, with a
>   registered `Derivation` key and `derivation_inputs` returning the rows
>   before the sum. Sum only when every non-additive column agrees,
>   otherwise leave the group as it was; only rows with the identical unit
>   label; an all-blank group stays blank (`min_count=1`); stamp the key
>   only where two or more recorded values were added. Scope:
>   `crop_production` and `plot_inputs`; the additive columns are those
>   declared `additive: true` in `data_info.yml`.
> - 2026-12-21: a left group warns. Every call that serves one emits
>   `LabelCollisionWarning` (its own class, no strict lever) naming the
>   country, table and each wave with its number of groups, counted in
>   `attrs['labels_collisions']`.
> - 2026-12-23 (replacing 2026-12-21's "leave the counts, draft a
>   residual"): "The '---' label (and the 'x', which I think *should* be
>   '---' are meant to indicate that the label doesn't appear in a given
>   column (such as '2018-19') and should be parsed as missing." So an `x`
>   or `---` cell is a missing label wherever `labels=` resolves a column.
> - 2026-12-21, #1064 Q4: a clone with only in-tree credentials cannot push;
>   a user-config `s3_creds` restores it. (The question also named a WB
>   key's unlock; a plain import writes that file with or without a key,
>   #1064 below.)
> - 2026-12-21, #2093 Q2: precedence stays explicit > env > cwd journal >
>   beside-package journal > packaged copy.
> - 2026-12-22, ruling 1: an identical group is summed, like any group that
>   differs only in additive columns. The `relabel-dedup` keys of the
>   2026-12-21 serve-once rule retire. Groups with no harvest and all-blank
>   groups keep their values.
> - 2026-12-22, ruling 2: `crop_production`'s `Area_ha` is additive,
>   declared `{optional: true, additive: true}`, after a check of GhanaLSS
>   1987-88 and 1988-89 (below).
> - 2026-12-22, ruling 3: keep summing EthiopiaRHS's `Area_ha` as built,
>   with no cap and no blank where a sum exceeds the household's land. So
>   one 1994a household serves 2.0 ha of `Cereals` against 1.875 ha of
>   recorded plots; the excess is in the survey's own crop lines (below).
>
> **#1964: `labels=` relabels the `crop` level.** `crop_production` and
> `plot_inputs` spell `j` as `crop` (`Index Info > level_aliases`), so
> `labels=` was silently ignored. It now relabels the declared alias through
> `_relabel_j`'s existing contract (`level=`, no summing): a pass-through
> warns, a country without the column raises `LabelUnavailableError`, and
> `Feature` drops it. With `labels='Aggregate'`, Nigeria and Malawi relabel;
> the eight EHCVM countries (and Tanzania's `plot_inputs`) have no Aggregate
> column and are now dropped, where they were served Preferred labels.
> Where the relabel puts rows of two source crops on one key (the index, plus
> `u` where it is a column), `lsms_library/_relabel_sum.py` sums a group
> whose non-additive columns agree, identical groups included, and stamps
> `::<table>::relabel-sum` where two or more recorded values were added; any
> other group is left on a repeated index and warns. Two registered
> derivations, each with an `inputs` callable returning the rows before the
> sum; `attrs['labels_collisions']` counts the summed (`summed_identical`
> among them) and the left per country, table and wave, and rides through
> `Feature` (a new `_ATTRS_CARRIERS` entry).
>
> Measured cold in private roots, on development `dec18ef52`, before and after the build: every
> frame without `labels=` (30) is frame-equal, and so is every label frame
> with no repeated key and every control frame. EthiopiaRHS `Aggregate`: 2,965 groups, all summed,
> 125 of them identical, none left; 17,523 rows are served as 14,023 on a
> unique index (under the 2026-12-21 rules 2,330 groups were left, all
> because `Area_ha` differed). The 47 identical groups with a harvest double
> (or triple) `Quantity` and every recorded `Area_ha` (39), so their yield is
> unchanged; the 78 without keep `Quantity` (42 blank, 36 zero). The 510
> groups summed before now add their `Area_ha` too: it had to be equal on
> every line, and in 314 it now changes, to 2, 3 or 4 times the line's
> value. Uganda `plot_inputs`: 68 of 69 summed, the 66 identical ones with
> every additive value blank, so unchanged and carrying no key; 1 left.
> Nigeria `plot_inputs` on that build: 1 summed, 1 left (one 2010Q3
> household, `Purchased` differs), so under `LSMS_GRAIN_STRICT=1` Nigeria is
> still dropped there. Both groups are seed lines, which the Nigeria
> seed-line change (issue 2351) gives keys of their own, so with it Nigeria's
> `plot_inputs` forms no group.
> Mali's wave columns now relabel nothing, so they form no group (next
> section). Read path: 0 hashes (below).
>
> **`Area_ha`, checked.** GhanaLSS 1987-88 and 1988-89 (Q2, acres harvested)
> has no relabel group under any of its 9 label columns, so none of its
> areas sums; its areas overlap where a household intercrops (a median 2.0
> times its farmed acres, against 1.0 where no line is intercropped), so a
> crosswalk edit that bucketed two of its crops would sum them. A config
> test pins that no label column gives two GhanaLSS crops one label.
> EthiopiaRHS's crop table is household by crop, with no plot level, so a
> summed area can be compared only with the household's land, and only in
> 1994a, the one wave with plot areas. There the crop lines behave as each
> crop's own share of the land: no line exceeds it (0 of 3,230); a
> household's lines total a median 0.77 of it, and exceed it in 4 of 1,369
> households, three by rounding. In the fourth (plots of 1.5 and
> 0.375 ha; Maize 0.5 ha with no harvest, Sorghum 1.5 ha), the summed
> `Cereals` serves 2.0 ha, 0.125 ha over the land: the one summed group over
> its household's land (0 of the 76 equal-area groups, 0 of the 18
> identical, 1 of the 467 formerly left). The excess is in the survey's own
> crop lines, which already total 2.0 ha. By ruling 3 it is served as
> summed, with no cap or blank. The other waves cannot be checked.
>
> **Mali's `x` / `---`: a missing label (ruling of 2026-12-23).** Mali's
> wave columns (`2014-15`, `2018-19`, `2021-22` of `harmonize_food`, `u`
> and three other tables) hold `x` where an item occurs in that wave and
> `---` where it does not. A marker cell is now treated like a blank one:
> the item keeps its Preferred Label and is reported in `labels_unmatched`
> with `LabelPassThroughWarning` (`LSMS_LABELS_STRICT` makes it fatal), in
> `_relabel_j` (scalar form, crop level, `{'j': ...}`) and
> `_aggregate_asset_labels`. In the dictionary form
> (`labels={'u': '2018-19'}`) the mapper keeps null targets, so `---`
> served NaN and `x` served `x`; a repair after the mapper, in
> `_finalize_result`, now serves the Preferred Label for a marker or a null
> target. It sits there and not in the mapper because the mapper is in the
> EHCVM build closure: a no-op in it moved 197 of 575 table hashes. The
> dictionary form has no pass-through report, before or after; none was
> added. Mali's cells are not rewritten (there `x` marks the waves an item
> does occur in).
>
> Measured cold, before and after the change, Mali under each wave
> column: `food_acquired`, `community_prices`, `crop_production`,
> `plot_inputs` and `crop_disposition` equal the Preferred view, with every
> item reported. `food_expenditures` and `food_quantities` equal it after
> `sort_index` (their `reaggregate` groupby sorts, as on every `labels=`
> call); before, every food of a wave was summed into one `x` row
> (297,264 rows became 44,158 to 52,089). `crop_disposition`, which
> development's `crop: j` brought under `labels=` and which is outside the
> #1964 merge, served 14,216 to 16,620 rows on 5,476 to 6,004 repeated keys
> under these columns; it now serves 0 repeated keys under every column of
> every country that declares it (Mali `Code` 0; Burkina Faso `Original`
> 0 and Ethiopia's five wave columns 0, measured after the `d368d64e2` merge, and this
> ruling changes none of their maps). Dictionary form,
> Mali `food_acquired(labels={'u': w})`: 80,186 to 84,511 rows NaN and
> 113,995 to 118,320 `x` before, now 0 and 0, equal to the default.
> Nigeria's and Uganda's wave columns of `u`, and Niger's, serve the same
> frame before and after.
>
> **Every missing label in the dictionary form serves the Preferred Label
> (maintainer ruling, 2026-12-23: option (a), as built, in every country).**
> The repair treats any null target as missing, not only `---`, so two more
> countries move, measured on `food_acquired`: Niger under
> `labels={'u': 'Code'}`, 20,080 rows from NaN to `Gramme`, `Autre`,
> `Sac de 50 kg` or `Sac de 100 kg` (blank cells in a numeric column, which
> then mixes codes and names); and Tanzania under each of its three wave
> columns, 305,975 rows from NaN to `Kg` (a key the global `u` table adds to
> the merged table, with no wave column). The same repair fills null `u`
> targets beyond `food_acquired`, in Tanzania's `crop_production` and
> `plot_inputs` and in the derived food tables, with row counts and column
> totals equal in each (the reviewer's counts of NaN `u`, before and after):
> Tanzania `crop_production(labels={'u': '2020-21'})` 89,177 to 4,889, the
> count of the default call; `plot_inputs` 2019-20 1,427 to 0;
> `food_quantities(units='units')` 305,962 to 0 and `food_prices()` 241,483
> to 0; Niger `food_quantities(units='units')` 17,581 to 0 and
> `food_prices()` 17,553 to 0. Two tests in
> `test_label_markers.py` pin both cases with invented tables, through the
> real org reader and the real additive merge.
> Config census: `x` occurs only in Mali's 15 marker-only
> columns, so it is never a real label; `---` sits beside real labels in
> eight countries' tables, and in the dictionary form every null target
> (`---`, a blank numeric cell, a gap in a merged additive table) now
> serves the Preferred Label (ledger §9 lists them). Every other label map
> is unchanged (asset 38 of 38 columns, scalar 78 of 81, dictionary 74 of
> 155; every change is a key that served NaN or `x`).
>
> #1226's grouping of products under a shared label is still tested: the
> five `test_gh821` tests and `test_gh1226_s05_shared_variety.py`'s cold
> Mali test, which used `labels='2018-19'` for it, now inject a column of
> real shared labels, and new assertions check that `labels='2018-19'`
> equals the Preferred view. Two other pins changed with the ruling:
> `test_food_labels.py`'s ambiguity fixture used `x` as an arbitrary
> target (now `p` / `q`), and `test_label_markers.py` is new. The accessor
> doc literal in `country.py` is not edited: nothing in it is made false,
> and editing it would regenerate `docs/guide/data-methods.md`.
>
> **#1085: `countries()` omits an entry symlinked out of the root.**
> `catalog._resolves_within` is the one containment predicate, used by the
> listing and by `Country()`. The shipped tree is unaffected (49 of 49
> entries resolve inside).
>
> **#1064: the in-tree `s3_creds` is no longer S3 read access.** Read means
> the user-config `s3_creds`, the file `DVCFileSystem` is handed. The
> in-tree `s3_write_creds` rungs stay, documented as the acquisition
> exception. A clone with only in-tree reader and writer files now reports
> no access, so it cannot push (accepted by ruling). A user-config
> `s3_creds` restores push access, and a plain `import lsms_library` writes
> one: it decrypts the shipped reader credentials into the user-config
> directory, with or without a WB key (checked in a fresh config directory:
> the file is there after the import, and absent under `LSMS_SKIP_AUTH=1`).
> So the loss is real only under `LSMS_SKIP_AUTH=1`, or where that write
> fails. Three `TestPushToCache` tests wrote the in-tree reader file,
> so after the change they passed only where a real user-config `s3_creds`
> exists, and failed in a CI-like run (`LSMS_SKIP_AUTH=1`, a private config
> directory: 3 failed). They now redirect both creds
> paths into the fixture's directory, as `TestCanReadWrite` already did:
> 74 passed in the three credential test files with the user config hidden,
> and 74 with a real user config present.
>
> **#2093: the wheel ships the coverage snapshot.** A git-ignored copy of
> `.coder/coverage/latest.csv` is staged by `make package-snapshot` (run by
> `make build` and `publish.yml`), included explicitly by `pyproject.toml`,
> and checked after every build by `scripts/check_wheel_snapshot.py`.
> `ll.coverage()` falls back to it after the explicit, environment and
> checkout rungs. Verified with a real `poetry build` and an install into an
> empty directory: 2,768 cells, 38 countries; base raises
> `FileNotFoundError`. Not published. The CI installed-wheel smoke test the
> issue also asks for is a residual.
>
> **Checks** (this change on development `fcdb1c114`). Hashes against `fcdb1c114`: 0 of 579 tables, 0 of 2,436 waves
> (30 `None` on both sides), 0 of 51 `btf`, 0 of 38 `fwimp`; positive
> control, a no-op in `df_data_grabber` on `fcdb1c114`: 579 / 2,406 / 51 /
> 11. Unit tier as CI runs it, credentials hidden (`LSMS_SKIP_AUTH=1`, no
> AWS variables, private config, cache and data directories, `-n 16`,
> n0022): 22,606 passed, 7,142 skipped, 4 xfailed, 2 failed, neither in a
> file this PR changes: an xdist worker died running
> `test_gh2210_metrology_sales.py::test_malawi_sales_fit_and_withhold_a_household`,
> and `test_country_cache_dependencies.py`'s `stage-consolidation` case hit
> its child's 180 s timeout (the call took 219 s; the node's load was about
> 41 on 32 cores when sampled afterwards). Run alone, without xdist and with
> credentials hidden, the two files pass with this change and on
> development alike: 54 passed, 1 skipped each (steps `fws-iso59-head`,
> `fws-iso59-dev`, n0206, 15 min each). Focused tests with data, through the
> CI shard plugin (40 files: both #1964 files, the marker,
> #821, #1226, label-selection and food-label files, derivations, schema
> consistency, carriers, #1136, missing codes, and the test files
> development changed since `48f00fa28`; `-n 12`): 1,649 passed, 5 skipped,
> 1 failed, again an xdist worker that died, in
> `test_malawi_sale_basis.py::TestDelivered::test_derived_food_tables_do_not_carry_the_column`;
> that file alone (`-n 2`): 60 passed. The plugin's skip check finds 0
> undeclared skips against `.github/pr_data_shards.json`. Docs (API
> discoverability, docs-coverage hook, PR docs lane, doctests, the #1455
> documented-hashless files, and the marker file): 119 passed, and
> `scripts/api_surface_audit.py --strict` exits 0; mkdocs is not installed
> here. Mutants: 10 of 10 killed (ledger §9). Real data for the ruling:
> ledger §9.
>
> Also: the Niger `CONTENTS.org` measurement of #2016; AGENTS.md and
> `docs/guide/label-selection.md` on the merge, its counts and the marker
> rule; EthiopiaRHS, GhanaLSS, Mali and Uganda `CONTENTS.org` entries
> (EthiopiaRHS's source check and land check; Mali's marker entries and its
> #1226 entry); `.coder/ledger/1226-mali-optional-key.md`, whose "is
> allowed to be `x` or `---`" is corrected. One existing pin changes:
> `tests/test_malawi_sale_basis.py`'s registry test listed Malawi's
> `crop_production` keys exactly, and #1964's framework entry is listed in
> every country's registry, so it now subtracts it by name and asserts it
> is listed.
>
> Not changed here: EthiopiaRHS 1994a's `Irrigated` read the intercrop
> question; it is fixed in its own PR, #2357. Not a residual: `Feature`
> excludes EthiopiaRHS's `crop_production` beside any other country,
> which predates this PR and is a recorded, test-pinned decision (its
> table has no plot level).
> Ledger: `.coder/ledger/sweep-framework-small-20261221.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

### Residual drafts (not filed)

1. *(Resolved in PR B by the maintainer's ruling of 2026-12-23, §9: an `x`
   or `---` cell is a missing label, so no wave column renames anything;
   not to be filed. The draft is kept for the record.)*
   **`labels=` accepts a wave-presence-marker column as a label set** (from
   #1964; drafted by ruling, 2026-12-21). Mali's `harmonize_food` columns
   `2014-15`, `2018-19` and `2021-22` hold `x` / `---` (whether the label
   occurs in that wave). `labels=` accepts any text column (the #787
   contract refuses numeric ones only), so since #1964
   `crop_production(labels='2014-15')` serves 50,116 of 50,752 rows as crop
   `x` (`plot_inputs` 41,754 of 294,636), and the #1964 merge then serves
   once, sums or leaves different crops under `x`. `crop_production` has
   827, 775 and 796 such groups under the three columns, `plot_inputs`
   3,026, 2,722 and 2,723 (Mali's `CONTENTS.org`); under `2014-15`, 229 are
   served once, 297 summed and 301 left in `crop_production`, and 79, 669
   and 2,278 in `plot_inputs` (step `fws-measw`). Those counts are
   left as they are, an artifact of the marker, and each such call now warns
   `LabelCollisionWarning` for the groups it leaves. Options: refuse a column
   whose values are only presence markers (`LabelUnavailableError`, so
   `Feature` drops the country under Contract B), or declare which columns
   are label sets. The food tables rename `j` through the same table; not
   measured. Read path either way, 0 hashes expected.
1b. *(resolved in PR B by ruling, 2026-12-21: left groups now warn
   `LabelCollisionWarning`; kept here so the numbering of the close
   comments holds.)*
2. **Crop Aggregate curation** (from #1964). Malawi's Aggregate column labels
   only 47% of `crop_production` rows and 29% of `plot_inputs` rows (it was
   written for foods; `Maize`, `Beans`, `Cassava` pass through), Malawi
   serves a crop value `49` (an undecoded code), and no EHCVM country has a
   crop Aggregate column. A crop crosswalk would let `labels='Aggregate'`
   serve them.
3. **DVC CLI and the in-tree reader file** (from #1064). The `countries/.dvc/config`
   remote still names `credentialpath`, which the DVC CLI resolves inside
   the config tree when acquisition runs `dvc add` / `dvc push`. Whether
   acquisition still needs the in-tree reader file is not measured here.
4. **Installed-wheel smoke test in CI** (from #2093). `publish.yml` now checks
   the wheel's contents; it does not install the wheel into an empty
   directory and call `ll.coverage()`. The issue's third bullet (an ongoing
   installed-wheel check, and never presenting a declaration-only refresh
   as measured readiness) stays open. Also §6 Q2 (cwd before packaged).
5. **`pip install git+...` builds** (from #2093). A build that does not run
   `make package-snapshot` (a direct `poetry build`, or a VCS install) ships
   no snapshot and nothing checks it; `ll.coverage()` then raises as before.
6. **`visit` where Feature fabricates it** (from #2031). The head census
   ran `Feature('interview_date')` over the countries that carry `visit`:
   595,128 rows, `visit` int64, 0 nulls. For a country without the level,
   `Feature` fabricates it (`fabricate_missing_levels`), and that level's
   dtype in a mixed stack was not measured.
7. **EthiopiaRHS 1994a `plot_features.Irrigated` reads the intercrop
   question** (found in #1964's source check). `1994a/_/data_info.yml` maps
   `Irrigated` to `land1all.tab` `q21_7`; the 1994a questionnaire (Part II
   Section 1, column 7) asks "Do you intercrop any crops on this plot? YES 1
   NO 2", and columns 3 and 5 match the neighbouring mappings (`Tenure` =
   `q21_3`, `SoilType` = `q21_5`). Of 786 plot rows with `q21_7` = 1, 738
   list two or more crops; of 4,436 with 2, 1,079 do. Fix: serve no
   `Irrigated` for 1994a (whether R1 asks about irrigation elsewhere was not
   checked), and, if wanted, an `Intercropped` column from `q21_7`. Cost: an
   edit to a wave `data_info.yml`, so EthiopiaRHS re-warms.
8. **`Feature('crop_production')` excludes EthiopiaRHS beside any other
   country: a recorded decision, not a defect; no issue drafted.** Found
   2026-12-22 on the coordinator's question; it predates PR B. Beside any
   other country the canonical shape wins and EthiopiaRHS is dropped,
   loudly:

   ```
   UserWarning: crop_production: excluded 1 country frame(s) ['EthiopiaRHS']
   with a divergent index shape from the cross-country assembly (kept the
   canonical index declared in data_info.yml: ['country', 't', 'v', 'i',
   'plot_id', 'j', 'u', 'condition', 'season', 'production_obs', 'currency']) ...
   ```

   Its table is household by crop, `(t, i, v, j, u)`, with no plot level
   (the `area_output_*` files are summed across plots), and
   `missing_level_sentinels` gives `crop_production` no `plot_id`. That is
   by design and already recorded three times: the cross-country-features
   skill §2 ("It is still excluded from `crop_production` (no `plot_id`), by
   design"); `.coder/ledger/feature-canonical-crop-production.md` ("Filling
   `plot` for EthiopiaRHS was rejected ... It stays excluded --
   now deterministically, with the same loud warning"; its table lists
   EthiopiaRHS at 17,523 rows, "0 (no `plot`; by design)"); and the
   data-gated `tests/test_feature_canonical_index.py::test_warm_corpus_assembly_loses_no_rows`,
   which expects the exclusion until a plot axis appears.

   Measured cold, development `48660b937` against PR B merged
   with it: `Feature('crop_production')(['EthiopiaRHS', 'Senegal'])`
   and `(['Senegal', 'EthiopiaRHS'])` both serve Senegal's 8,416 rows only,
   with that warning, on both. Requested alone EthiopiaRHS is kept, 17,523
   rows by default on both; under `labels='Aggregate'` development serves
   17,523 rows of which 6,465 sit on repeated keys, and this branch 14,023
   on a unique index (the #1964 merge).

   If pooled EthiopiaRHS crop rows are wanted, that is a ruling reversing
   the recorded decision. The mechanism would be `plot_id: Farm-level` in
   `crop_production`'s sentinels, as `crop_disposition` and `plot_inputs`
   already declare; it would pool household totals across plots beside
   plot-level rows. Read path, 0 hashes expected.

### Draft close comments

- **#2016**: "Resolved by PR A (`4eb1cf2ea`, round 2 `fc15025b2`; the Niger
  `CONTENTS.org` record follows in PR B). `Metrology.capeau_dercon` applies
  both halves of the #2147 donor rule to its default evidence: a non-donor
  `Derivation` class, and a quantity Site Q flags in either tail, per
  country. `eligible=` overrides training; `validate_non_donors=True` admits
  them to validation; the manifest counts the exclusions by key and by tail.
  Niger 2018-19: 15,014 non-donor purchases, observations 23,973 -> 21,557.
  Mali: Site Q flags 39 purchases, 16 of which trained the fit and 9 were
  validated; now none. Cote d'Ivoire, Guinea-Bissau, Senegal and Togo keep
  their prices, conversions and ratios. With both switches every fit equals
  base's. 0 hashes. Sue (framework-small owner)"
- **#2031**: "Resolved by PR A (`5449b1770`). MonthsSpent is canonical
  `Float64` in all 14 countries; Malawi's nine Module H answers are text in
  every wave (cold == base warm); the `visit` level is `int64` on both reads
  in all ten visit countries. Cold == warm for 65 cells; dtype-only moves.
  Malawi re-warms (`malawi.py`). Sue (framework-small owner)"
- **#2184**: "Resolved by PR A (`c0f859afe`). The four flags are canonical
  `bool`; Nigeria's 0/1 is served `boolean`; the 850,934-row ISA stack
  serializes. 0 hashes. Sue (framework-small owner)"
- **#1964**: "Resolved by PR B (`8a0e4a9e6`, placed by `5c785ed4b`; the
  merge, the serve-once build; the warning, the warning build). `labels=` relabels the
  `crop` level under the #787 contract; Contract B for countries without the
  column. Rows the relabel puts on one key are served once (identical),
  summed (differ only in additive columns) or left and warned
  (`LabelCollisionWarning`), by the 2026-12-21 rulings; EthiopiaRHS 125 /
  510 / 2,330, Nigeria `plot_inputs` 0 / 1 / 1. Serve-once was checked
  against EthiopiaRHS's source files (its `CONTENTS.org`). 0 hashes.
  Follow-ups: <residual 1>, <residual 7>. Sue (framework-small owner)"
- **#1085**: "Resolved by PR B (`b789ddbb3`), ruling (a). One predicate,
  `catalog._resolves_within`, for listing and constructor. Sue
  (framework-small owner)"
- **#1064**: "Resolved by PR B (`a48e54d31`). The in-tree reader rung is gone
  from `permissions()`; the in-tree writer rungs remain as the acquisition
  exception. Sue (framework-small owner)"
- **#2093** (after residual 4 is filed): "Addressed by PR B (`a34e352b5`):
  the wheel ships the snapshot and `ll.coverage()` reads it from an install
  (verified with a real build and an empty-directory install). The CI
  installed-wheel check continues in <residual 4>. Sue (framework-small
  owner)"

## §7 PR A, round 2: the review of #2235 at `c0f859afe`

Review: dispatch `db306bb8`, REQUEST_CHANGES
(`/global/scratch/users/ligon/sucoder-dispatch/db306bb82f894f039762e82ae4dce71d/evidence/review.md`).
The fixes are new commits on `sweep/agw-framework-small-20261221`, on top of
`c0f859afe`; nothing was rebased or amended.

### The rulings, verbatim

Lane brief (`lane-framework-small-20261221.md`), item 1, maintainer ruling of
2026-12-21:

> **#2016 (AgWelfare).** `Metrology.capeau_dercon` should, BY DEFAULT,
> exclude purchase rows whose amount was estimated from other households,
> from both training and purchase-validation checks. This is the #2147 donor
> rule: `transformations.PURCHASE_GAP_NON_DONOR_CLASSES` /
> `PURCHASE_GAP_DONOR_CLASSES`.
>    - Use the existing registry; do not copy it.
>    - `eligible=` can override.
>    - The manifest counts the exclusions.
>    - Measure Niger 2018-19: rows excluded and how the fit moves. Show other
>      countries' fits are unchanged where no flagged rows exist.
>    - Expected 0 cache hashes: confirm with a no-op probe.

Round 2, maintainer rulings of 2026-12-21 on findings 2 and 3, as relayed by
the coordinator:

> 2. **Finding 2: a ruling (2026-12-21).**
>    - The validation exclusion is **independent of `eligible=`**, which is
>      base's division of labour: `eligible=` governs training only.
>    - Estimated, non-donor purchases stay out of validation regardless. Add a
>      separate switch, e.g. `validate_estimated=True`, to admit them; name it
>      as you see fit and say what you chose.
>    - Update the guide and the docstring.
>    - Test the narrowing mask (the reviewer's `narrow.py` case) and the
>      switch.
>    - The record counts both.
> 3. **Finding 3: a ruling.** Carry the Site Q half of the #2147 donor rule.
>    By default, also exclude purchases whose quantity Site Q flags, in either
>    tail (`quantity_audit.implausible_quantities`, the predicate the rung
>    calls), from training AND validation. Count them in the record. Mali: 64
>    flagged; give your measured in-fit and validation counts.

The #2031 rulings (lane brief item 2) and #2184's are in §6.

**The switch is `validate_non_donors=False`.** It is named for the rule, not
for "estimated" amounts: it also admits a purchase whose quantity Site Q
flags, and a flagged quantity is not an estimate. It must be a `bool`
(`TypeError` otherwise), so a mask passed by mistake cannot read as `True`.

### The holdout recipe

Every Niger and Mali number in this ledger, both rounds, holds out every
fifth household of the SORTED distinct ids:

```python
ids = food.index.get_level_values('i').astype(str)
holdout = pd.Series(np.isin(ids, np.sort(pd.unique(ids))[::5]), index=food.index)
```

The guide's example, `households.unique()[::5]`, takes households in frame
order and gives other numbers (the review: Niger 2018-19 observations
24,878 -> 22,509 with it, against 23,973 -> 21,557 here). The guide's example
is not changed: it illustrates the argument, not this measurement.

### Findings and commits

| finding | commit | change |
|---|---|---|
| 1 (high) | `496839388` | `test_gnb_2021_wave.py` pins `Float64` and whole months; docstring; `Guinea-Bissau/_/CONTENTS.org` names the ruling that closes its `Int64` line; AGENTS.md's id_walk limit (3) states the post-#2031 dtypes |
| 2 (ruling) | `fc15025b2` | `eligible=` governs training only; `validate_non_donors=False` governs validation; guide and docstring; the review's narrowing mask is a test |
| 3 (ruling) | `fc15025b2` | Site Q, both tails, judged per country, kept out of training and validation; counted by tail |
| 4 | `fc15025b2` | `unit=None` test: a flagged litre purchase must not make its good's kilogram purchases disagree on a native unit's dimension (kills M2016-r1) |
| 5 | `55d2b3cfc` | Malawi `CONTENTS.org`: a lone late-wave `plot_inputs` read serves the H answers as text too |
| 6 | this commit | this ledger, the rulings above, the holdout recipe |
| nit, `visit` note | `4e47b8a1c` | `data_info.yml`'s `food_acquired` `visit` note |
| nits, guide | `fc15025b2` | "suspect lot" (15,014 ⊇ 12,227); the no-`Derivation` clause |
| nits, body | PR body below | CIV/GNB/Togo labels; title; 1,810,067 rows / 13 countries |
| 8 | PR body below | the resolution for `sweep/agw-ehcvm-malawi-20261221` |

The stale-pin sweep (finding 1) repeated the review's: `grep -rln` over
`tests/` for `MonthsSpent`, the four work flags, the nine Malawi H columns,
`_seed_acquisition_block`, `_H_TEXT`, `malawi1190_source_baseline`, and a
quoted `'visit'` beside `Int64`/`int64`/`dtype`. No other pin names the old
dtypes. The whole suite on the development-merged tree (below) is the
check that does not depend on a grep.

**Why finding 1 slipped.** The test carries `requires_s3`. Round 1's
whole-suite run was data-free (`-m "not requires_s3"`), and its targeted
runs chose files by topic (roster, `interview_date`, schema), not by a grep
for the column. Round 2's whole-suite run has no marker filter.

### What round 2 measures

Warm, in private roots (`fws-base-a` built at `5b50bfdea`), the same frame
and holdout at `c0f859afe` (`fws-fit2-old`) and at `fc15025b2`
(`fws-fit2-new`), `scripts-fws/fit2016r2.py`, comparison
`scripts-fws/fitcmp2.py` (`out/fws-fitcmp2.json`).

Site Q's verdict is per country, both tails, on the whole `food_acquired`
frame the fit receives. "Trained" is evaluation `in_fit`; "targets" are
held-out purchases labelled `held_out`; the record is
`manifest['options']['provenance']`.

| fit | Site Q rows high / low | purchases high / low | round 1: trained / targets | now | record: out of training / out of validation, by tail | prices moved |
|---|---|---|---|---|---|---|
| Niger 2018-19 (both markets) | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 (class half: 12,006 / 3,002) | none |
| Niger, all waves, `country` | 119 / 110 | 100 / 103 | 140 / 51 | 0 / 0 | 74, 78 / 26, 25 (with the class half: 12,090 / 3,118) | 33 of 456 |
| Mali, all waves, default | 64 / 0 | 39 / 0 | 16 / 9 (6 with a ratio) | 0 / 0 | 30 / 9 | 11 of 70,895 |
| Mali, all waves, `country` | 64 / 0 | 39 / 0 | 16 / 9 (7 with a ratio) | 0 / 0 | 30 / 9 | 7 of 390 |
| Burkina Faso, `country` | 3 / 2 | 3 / 2 | 1 / 1 (0 with a ratio) | 0 / 0 | 2, 2 / 1, 0 | 1 of 250 |
| Uganda, `country` | 12 / 5 | 9 / 1 | 6 / 0 | 0 / 0 | 9, 0 / 0 | 4 of 869 |
| Cote d'Ivoire, `country` | 0 / 2 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 (class half: 0 / 3,125) | none |
| Guinea-Bissau, `country` | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 (class half: 0 / 669) | none |
| Senegal, `country` | 0 / 1 | 0 / 1 | 0 / 0 | 0 / 0 | 0, 1 / 0 | none |
| Togo, `country` | 1 / 1 | 1 / 1 | 0 / 0 | 0 / 0 | 1, 1 / 0 (class half: 0 / 785) | none |

No purchase is in both halves in any of these fits (`siteq_and_class` 0).
`excluded_from_eligible` counts the flagged purchases that would otherwise
have been handed to the estimator: not held out, and a valid, unblocked,
unconflicted report (`admit` in `fit_food`). The estimator itself still
drops a row without a positive amount, quantity and complete key, so
`observations` is the effect on the fit (Mali: 30 counted, 16 had trained).
Cote d'Ivoire's 15,769 withheld purchases have no amount, so none is a
candidate and the count is 0; all 3,125 held out are counted under
validation. Round 1 to round 2 moves only the fits with a flagged purchase
that trained or was a target: Niger all waves, Mali (both markets), Burkina
Faso and Uganda. With `eligible=` everyone and
`validate_non_donors=True`, all ten fits with a base pickle equal base's in
prices, conversions, ratios, evaluation and check status (fit ID aside);
`scripts-fws/fitcmp2.py`, `out/fws-fitcmp2.json`.

### Tests, mutants, hashes

- `fws-a2016t2` (the round-2 patch on `55d2b3cfc`, byte-identical to
  `fc15025b2`'s files): `test_gh2016_metrology_provenance.py`,
  `test_metrology_reader.py`, `test_metrology_provider.py`,
  `test_capeau_dercon.py`, `test_food_iu_ladder.py`, `test_food_iu_api.py`,
  286 passed.
- Mutants (`scripts-fws/mut2016r2.py`), 11 of 11 killed:
  M2016-r1-flagged-vote-on-dimension (the review's), -r2-flagged-held-out-validated,
  -siteq-not-carried, -siteq-high-tail-only, -siteq-pooled-across-countries,
  -siteq-training-only, -validation-recoupled-to-eligible, -switch-ignored,
  -eligible-does-not-replace-training, -validation-count-on-wrong-mask,
  -switch-not-type-checked.
- Hash probe (`fws-hpr2`): `fc15025b2` against base `5b50bfdea`, table 26 of
  559 and wave 156 of 2,345 (all Malawi), `btf` 0 of 45, `fwimp` 0 of 38,
  as in round 1; against `c0f859afe`, 0 / 0 / 0 / 0. No-op controls inside
  `_provenance` and `_implausible_quantity`: 0 / 0 / 0 / 0. Positive control
  (`df_data_grabber`): 559 / 2,315 / 45 / 11.
- Merge-tree of `fc15025b2` with GitHub development `05f3ea86f` (the merge
  of #2239, after #2233 and #2227; still development's head on 2026-12-21
  late evening, read with `gh api` before this commit): clean.
- Whole suite, no marker filter, on `fc15025b2` merged with development
  `05f3ea86f` (step `fws-fullA-dev`, `-n 4 --dist=loadfile`, cold private
  root, 1 h 52 min): 24,720 passed, 3,000 skipped, 8 xfailed, 1 failed. The
  failure is `test_table_structure.py::TestCachePopulation::test_at_least_one_country_has_cached_data`,
  which fails by design when the data root holds no parquet and the run has
  not opted into cold mode (GH #703); it reads no code this PR touches, and
  for the same reason that module's 456 structural `(country, table)`
  checks were skipped. `test_gnb_2021_wave.py` (finding 1) on the same tree,
  `-rA` (step `fws-gnbA2`): 30 passed, none skipped,
  `test_a_two_wave_roster_keeps_2018s_whole_months` among them.
- The round-2 review (`731fa738`, APPROVE on `fd40ed6ab`) built the merge
  with the later development `568143654` and found it clean; #2235 merged
  as `98a72e59d`. Four of its mutants survived (N1, N3, N4, N5: the Site Q
  reference without the produced or the held-out reports, and the record's
  counts). The follow-up branch `sweep/framework-small-fu-20261222` adds
  three tests to `test_gh2016_metrology_provenance.py`, and step `fws-fu1`
  (on `98a72e59d`) kills all four with the review's own strings, and a
  fifth, every held report out of the reference (`scripts-fws/mutfu2016.py`).
  The #2016 file with the Metrology reader and provider files: 72 passed.

### Questions for the maintainer (round 2), answered 2026-12-22

Both were answered on 2026-12-22, and the code stands as built. The answers
as the merged PR #2235's body records them (relayed through the
coordinator; the review brief `review-2235-r2.md` gives the same two):
"One switch, `validate_non_donors`, governs both halves in validation, as
built. A caller's `eligible=` replaces the training rule for both halves,
Site Q included, as built; what it admits is counted in the record." The
questions as asked:

1. **One switch for both halves.** `validate_non_donors=True` admits to
   validation both a purchase whose `Derivation` class is a non-donor and one
   whose quantity Site Q flags. Finding 2's ruling named the first ("estimated,
   non-donor purchases"); finding 3's put Site Q under the same default. Built
   as one switch, because they are the one #2147 donor rule and the rung
   applies them together. Should Site Q have its own?
2. **`eligible=` re-admits Site Q's purchases to training.** A supplied mask
   replaces the rule for training, both halves, as the lane ruling's
   "`eligible=` can override" reads; the record counts what it admits
   (`admitted_by_eligible`, by key and by tail). Finding 3's ruling says
   "from training AND validation" by default and does not say whether the
   mask should override Site Q too. Keep, or always keep Site Q's flagged
   purchases out of training?

## §8 PR B, round 2: the maintainer's rulings on its three findings

### The rulings, verbatim (2026-12-21, relayed by the coordinator)

> 1. **Serve-once: check the source first.**
>    - Keep serve-once as built for now. Before PR B merges, check the
>      EthiopiaRHS raw files and questionnaire for the 125 identical groups.
>    - For each group, establish whether the two crop lines are:
>      - one mixed-stand or intercropped harvest recorded on two lines: look
>        for a mixed-crop indicator, the same plot or field id, a shared area,
>        and the line order;
>      - or two separate harvests that happen to be equal.
>    - Read `EthiopiaRHS/_/CONTENTS.org` first, and name the idiosyncrasy
>      that governs crop lines.
>    - Measure how often equal quantity and area occurs between different
>      cereals OUTSIDE relabel collisions, i.e. the same household with two
>      crops that stay distinct under `labels=`. This base rate shows whether
>      125 is more than chance.
>    - Report the evidence with counts and file:variable references. Do not
>      change the rule; I'll put the evidence to the maintainer.
>    - Uganda's 66 all-blank groups have no effect either way. Say so.
> 2. **Left groups: warn and count.** A group that differs in a non-additive
>    column is left as the relabel served it, a repeated index. Every call
>    that serves one should emit a warning naming the country, table, wave
>    and number of groups, counted in `attrs['labels_collisions']` (already
>    carried through `Feature()`).
>    - Use a warning class of your own (e.g. `LabelCollisionWarning`). No
>      strict lever yet.
>    - This is read path only, so expect 0 hashes; confirm with the probe.
>    - Test it on Country calls and on single-country `Feature()`.
> 3. **Mali `x` / `---` markers.** Draft a residual issue: `labels=` accepts
>    a wave-presence-marker column as a label set. Leave the counts as an
>    artifact, and say so in the PR B body.

### 1. Serve-once, checked against the source (the source check; no rule changed)

**The idiosyncrasy, named.** `EthiopiaRHS/_/CONTENTS.org` already records
that this country's `crop_production` is read from the household-by-crop
aggregates `area_output_*.tab` (`<crop>prd<yy>` kg, `<crop>ha<yy>` ha), summed
over the household's plots, so the served table has no plot level. What
governs the crop lines behind them, from the questionnaires (1994a Part II
Section 1, columns 7 and 8; 1995 and 1997 the same, marking a plot's later
crops "I-CROP" with its first): the land roster asks per plot whether it is
intercropped, and an intercropped plot's area is divided equally among its
crops; the output section asks the harvest one line per crop code; no crop
code is a cereal mixture (the only mixed code is teff, 2).

**Files and variables used** (each key checked against `area_output`):
1994a `Data/land1all.tab` (`q21_7` intercrop, `q21_8a/c/e/...` codes,
`q21_8b/d/f/...` areas; key `q1c, q5`; 3,018 of 3,221 positive cells sum to
`area_output_94`), `_dataverse_archive/r1p2s4t5.tab` (1994a output: `q24_1`,
`q24_1a`, `q24_1b`); 1995 `_dataverse_archive/r3p2s1a3.tab` (`q21_10a/d/g/j/m`;
key `q1c, q2`; 1,834 of 2,225 positive cells); 1997
`_dataverse_archive/r4p2s1af.tab` (`q21a_9a1..5`, `q21a_9c2..5`,
`area1ha..area5ha`; key `q1c, q1d`; 1,749 of 1,909 cells) and
`_dataverse_archive/r4p2s2f.tab` (1997 output: `q22_1a`, `q22_1b`, `q22_1c`).
1994b asks output only; the archive holds no plot or harvest-line file for
2004; 2009's file is household by crop. Steps `fws-erhs1`, `-2`, `-3`
(`scripts-fws/erhs1964src3.py`, `out/fws-erhs3/erhs1964src3.json`).

| the 125 groups | groups | 1994a | 1994b | 1995 | 1997 | 2004 | 2009 |
|---|---|---|---|---|---|---|---|
| no harvest recorded | 78 | 13 | 7 | 38 | 7 | 1 | 12 |
| harvest; intercrop marked on a plot with both | 7 | 1 | | | 6 | | |
| harvest; both on one plot, marked not intercropped | 8 | 3 | | | 5 | | |
| harvest; the crops on different plots | 4 | 1 | | | 3 | | |
| harvest; not decidable from the files held | 28 | 1 | 6 | | | 16 | 5 |

By wave: intercropped, one 1994a household (`q21_7` = 1) and six 1997
(`q21a_9c2` = 1), all Maize/Sorghum; one plot, not intercropped, three 1994a
and five 1997; different plots (two separate harvests that happen to be
equal), one 1994a and three 1997. Where harvest lines exist
(20 of the 47), every crop has its own line with the same quantity and unit;
5 differ in another answer on the line (payment or sales). The lines are in
crop-code order and these cereals' codes are consecutive, so adjacency (19 of
20) says little. The files cannot show whether a farmer divided one harvest
between two lines as the protocol divides the area.

**Base rate** (same household, two of the six cereals; colliding pairs
against pairs that stay distinct under `labels=`, one of them teff):

| pairs | colliding | distinct |
|---|---|---|
| served rows agree, both harvested with an area | 59 / 2,619 (2.25%) | 68 / 3,401 (2.00%) |
| served rows agree, any | 191 / 4,073 (4.7%) | 187 / 5,380 (3.5%) |
| equal positive quantity | 217 / 3,129 (6.9%) | 268 / 4,102 (6.5%) |
| harvest lines, equal positive quantity and unit, 1994a | 41 / 481 (8.5%) | 45 / 619 (7.3%) |
| harvest lines, equal positive quantity and unit, 1997 | 60 / 635 (9.4%) | 65 / 784 (8.3%) |
| 1994a, the crops share all their plots, rows agree | 19 / 141 (13.5%) | 7 / 206 (3.4%) |
| ... of them both harvested with an area | 5 / 75 (6.7%) | 4 / 99 (4.0%) |

Reading: among harvested crops, equal rows are about as common between two
cereals that stay distinct as between two that collide, and the equal values
heap on round numbers (0, 100, 200 kg; 0.125, 0.25, 0.5 ha). The 125 are not
much more than chance once harvested; the excess is in rows with no harvest
and in crops sharing a plot, where the protocol makes the areas equal. On
such a plot each crop's `Area_ha` is its share, so a group served once keeps
one share of the plot. That is the evidence for the maintainer; the rule is
unchanged.

**Uganda's 66 groups served once have no effect either way.** In every one,
`Quantity`, `Quantity_purchased` and `Value_purchased` are missing and the
flags and unit agree, so serving the group once or twice changes no recorded
value; only the row count (and `relabel-dedup`'s stamp) differs.

**Found on the way** (recorded in `EthiopiaRHS/_/CONTENTS.org`, residual 7):
1994a's `plot_features.Irrigated` reads `land1all.tab` `q21_7`, the intercrop
question.

### 2. Left groups warn (the warning build, the warning's test fix)

`LabelCollisionWarning(RuntimeWarning)` in `lsms_library/_relabel_sum.py`,
re-exported by `country.py` beside the other label warnings; a sibling of
`LabelPassThroughWarning` and `LabelAmbiguousWarning`, not a subclass; no
strict lever (`LSMS_LABELS_STRICT`, `_GRAIN_`, `_READ_`, `_QUANTITY_` all
tested not to raise it). It fires on every call that serves a group of rows
of distinct source crops left on one key, and names the country, table,
label column, level, each wave with its number of groups, and the differing
columns. The record gains `left_disagree`, total and per wave; a key repeated
by rows of ONE source crop (not the relabel's doing) is counted under
`left_one_source_crop` and does not warn.

Real calls, warm root of `fws-mc-head` (step `fws-measw`, the warning's test fix,
`scripts-fws/measw.py`):

| call | warns | groups by wave | differing columns |
|---|---|---|---|
| EthiopiaRHS `crop_production(labels='Aggregate')` | yes | 1994a 467, 1995 474, 1997 403, 2004 371, 2009 615 | `Area_ha` 2,330 |
| Uganda `crop_production(labels='Aggregate')` | yes | 2018-19 2 | `Unit_sold` 2, `KgFactor` 2 |
| Uganda `plot_inputs(labels='Aggregate')` | yes | 2010-11 1 | `Purchased`, `Improved` |
| Nigeria `plot_inputs(labels='Aggregate')` | yes | 2010Q3 1 | `Purchased` |
| Mali `crop_production(labels='2014-15')` | yes | 2014-15 141, 2017-18 88, 2018-19 37, 2021-22 35 | eleven columns |
| Mali `plot_inputs(labels='2014-15')` | yes | 2014-15 21, 2017-18 22, 2018-19 963, 2021-22 1,272 | eight columns |
| Nigeria `crop_production`, Malawi both tables (`Aggregate`) | no | unique index | |
| every call without `labels=` | no | | |
| `Feature(t)([C], labels='Aggregate')`, EthiopiaRHS and Uganda `crop_production` | yes, same counts | | record carried |

- Tests: `tests/test_gh1964_relabel_sum.py`, 40 passed (with the B2 patch
  on the branch: `fws-b2t1` over it and six neighbours,
  `test_gh1964_crop_labels.py`, `test_feature_attrs_carriers.py`,
  `test_derivations.py`, `test_gh1136_roster_derived_attrs.py`,
  `test_food_labels.py`, `test_gh1710_asset_label_collision.py`: 223
  passed, 4 skipped).
- Mutants (`scripts-fws/mut1964w.py`), 10 of 10 killed: never-warns,
  warns-on-one-source-crop, warns-on-any-group, per-wave-counts-rows,
  per-wave-counts-one-source (survived the warning build's tests; killed by
  the warning's test fix), no-waves-in-message, not-a-runtime-warning, strict-lever,
  no-reexport, warn-before-record.
- Hashes (`fws-hpc6ec` with the B2 patch against `fws-hpw2` at the warning's test fix):
  table 0 of 559, wave 0 of 2,345, `btf` 0 of 45, `fwimp` 0 of 38. No-op
  probe inside `_warn_left`: 0 / 0 / 0 / 0; positive control
  (`df_data_grabber`): 559 / 2,315 / 45 / 11.

### 3. Mali's presence markers

*Superseded by §9 (ruling of 2026-12-23).* Residual 1 below, as drafted by ruling. The Mali counts (827, 775 and 796
groups in `crop_production`, 3,026, 2,722 and 2,723 in `plot_inputs`, under
`2014-15`, `2018-19` and `2021-22`) are left as an artifact of the marker,
recorded as such in Mali's `CONTENTS.org`; such calls now warn too.

### 4. The merge, and the whole suite on the merged tree

- PR A's round-2 head `fd40ed6ab` is merged into PR B (a merge
  commit; the ledger's add/add conflict resolved with A's version, which is
  this file before the merge plus A's round 2; no other conflict). Apart from
  the ledger, the merged tree equals the merge-tree of the warning's test fix and
  `fc15025b2`.
- Merge-tree of B (then) with GitHub development `05f3ea86f`: clean.
- Whole suite, no marker filter, on the warning's test fix and `fc15025b2` merged with
  development `05f3ea86f` (step `fws-fullB-dev`, `-n 4 --dist=loadfile`,
  cold private root, 1 h 45 min; the tree differs from B (then) plus
  development only in this ledger and Niger's `CONTENTS.org`): 24,790
  passed, 2,999 skipped, 8 xfailed, 2 failed.
  - `test_table_structure.py::TestCachePopulation::test_at_least_one_country_has_cached_data`:
    fails by design in a cold root (GH #703), as on PR A.
  - `test_malawi_sale_basis.py::TestDelivered::test_registry_lists_every_key`:
    a real pin. It lists Malawi's `crop_production` registry exactly, and
    #1964's two framework entries (`::crop_production::relabel-dedup`,
    `::crop_production::relabel-sum`) are listed in every country's
    registry. Fixed in the registry-pin fix: the pin subtracts them by name, like
    the cowpea label key beside them, and asserts they are listed. Step
    `fws-mwpin` (the merged tree with the fix, warm root of
    `fws-fullB-dev`): that file and both #1964 test files, 108 passed, none
    skipped. The attrs summary of a call without `labels=` does not list
    them (the same file's `test_attrs_summary_counts_the_labelled_rows_and_lists_the_deletion`
    passed unchanged).
  - Why round 1 missed it: the test is data-gated, and round 1's
    whole-suite runs were data-free (`-m "not requires_s3"`), the gap behind
    PR A's finding 1.
- A cold root is itself a filter: the cache-gated tests skip when the root
  holds nothing at collection (2,999 skips above, against 43 in round 1's
  data-free runs), and almost all of them are `test_table_structure.py`'s.
  So they were run warm (step `fws-warmB`): B (then) merged with
  development `31eea084a` (development's head now; since `05f3ea86f` it
  gained PR #2246, docs only: a ledger and the Mali and Niger
  `CONTENTS.org`, which still carry what `test_ehcvm_7day.py` reads), on
  the root `fws-fullB-dev` had warmed, `-rfEs`:
  `test_table_structure.py`, `test_malawi_sale_basis.py`,
  `test_ehcvm_7day.py`, `test_derivations.py`, `test_gnb_2021_wave.py` and
  both #1964 files, 2,091 passed, 1,110 skipped, 0 failed. Every skip is in
  `test_table_structure.py`: 1,077 `(country, table)` pairs the suite did
  not build into that root, 33 tables with no declared columns or index.
- Registry pins: `rg '\.derivations\(' tests` finds one exact comparison of a
  table's registry, the Malawi test above; every other hit looks up one key
  or tests a subset.
- Merge-tree at `fd40ed6ab` (A) and B (then): clean against
  development `31eea084a`. Against the 45 `sweep/*` branches dated
  2026-12-19 or later, only the conflicts already recorded: both heads with
  `sweep/agw-ehcvm-malawi-20261221` in `test_gh1190_selected_farm_carrier.py`
  (the resolution is in the PR A body), B with `sweep/agw-consumption-20261221`,
  `sweep/agw-participation-note-20261221` and `sweep/framework-20261220` in
  `feature.py` and `test_feature_attrs_carriers.py` (§6, merge-tree), and
  both with the two stale 2026-12-19 branches. `test_malawi_sale_basis.py`
  conflicts with none.
- Hashes at B's head are composed, not measured there: A's round 2 against
  `c0f859afe` (0, `fws-hpr2`) and B's warning with the B2 patch against
  the warning's test fix (0, `fws-hpc6ec` / `fws-hpw2`); the merge adds the ledger and
  `test_malawi_sale_basis.py`, which no hash reads, and Niger's
  `CONTENTS.org`, which the content hash excludes.

### 5. After PR A merged (2026-12-22)

- PR A merged as #2235, `98a72e59d` (development `dd2ed12a0` with A's head
  `fd40ed6ab`). B's merge base with development is `fd40ed6ab`, so B's diff
  against development is its own: 36 files, +2,556 / -109 at the time.
  Development is not merged into B (the coordinator merges). [Superseded
  2026-12-22: the coordinator asked for `dec18ef52` to be merged; §8.6.]
- Merge-tree of B (then) with `98a72e59d`: clean. With the follow-up
  branch `sweep/framework-small-fu-20261222` (`1c0216013`: review
  `731fa738`'s surviving #2016 mutants and its ledger nit, which edits §7 of
  this file in place): clean.
- Since `31eea084a`, development gained #2225 (cache) and #2244 (the
  Ethiopia follow-up), which touch `country.py`, `data_info.yml`,
  `transformations.py`, `_build_registry.py` and Ethiopia's
  `derivations.yml`. None of their new tests compares a registry exactly
  (the Malawi pin's failure mode). Step `fws-B98` (`98a72e59d` with
  B (then) merged, `scripts-fws/merge-dev-98a7-B.patch`, on the warm root
  of `fws-fullB-dev`, `-rfEs`) ran B's nine test files with
  `test_derivations.py`, `test_food_labels.py`,
  `test_gh1710_asset_label_collision.py`, `test_ehcvm_7day.py`,
  `test_gh2016_metrology_provenance.py` and development's new or changed
  tests of the shared code (`test_build_transform_hash.py`,
  `test_gh2079_script_wave_stamp.py`, `test_gh1069_dvc_cache_path_precedence.py`,
  `test_gh1040_wave_read_gates.py`, `test_gh803_intree_parquet_never_read.py`,
  `test_gh1196_wave_parquet_routes.py`): 902 passed, none
  skipped, none failed, in 20 minutes.
- Hashes, measured on the new base (development's #2225 changed
  `_build_registry.py` and `country.py`, so the zero composed in §8.4 no
  longer stood on its own): step `fws-hp98B` (`98a72e59d` with
  `merge-dev-98a7-B.patch`, 36 files) against `fws-hp98` (`98a72e59d`):
  table 0 of 559, wave 0 of 2,345 (30 `None` on both sides), `btf` 0 of 45,
  `fwimp` 0 of 38. Positive control on `98a72e59d` (a no-op in
  `df_data_grabber`): 559 / 2,315 / 45 / 11.
- Sibling merge-tree, both heads against the 49 `sweep/*` branches dated
  2026-12-19 or later (three new on 2026-12-22): B conflicts only with
  `agw-consumption-20261221`, `agw-participation-note-20261221` and
  `framework-20261220` in `feature.py` and `test_feature_attrs_carriers.py`
  (§6), and with the two stale 2026-12-19 branches; its old conflict with
  `agw-ehcvm-malawi-20261221` is gone. The follow-up's conflicts
  (`framework-20261220` and the two stale branches) are development's own:
  `98a72e59d` conflicts with those three in the same files.

### Open questions for the maintainer (serve-once, after the source check)

Ruling 1 kept serve-once "for now" and asked for the source evidence before
PR B merges; the coordinator would put it to the maintainer. §8.1 is that
evidence, and the rule is unchanged. Has that ruling come back? The evidence
raises two questions.

1. **Is an identical group a double entry?** Among harvested cereals, equal
   rows are about as common between two crops that stay distinct under
   `labels=` (2.00%) as between two that collide (2.25%); 4 of the 47
   harvested groups are crops on different plots, so two harvests; where
   harvest lines exist, each crop has its own line. The files cannot show
   whether a farmer split one harvest across two lines, and 28 of the 47
   cannot be placed on plots at all. Options:
   - (a) keep: served once, `relabel-dedup` (as built);
   - (b) sum: an identical group takes the sum rule like any group that
     differs only in additive columns. `Quantity` doubles in EthiopiaRHS's
     47 harvested groups, against the one `Area_ha` share every summed group
     keeps; the 78 groups with no harvest and Uganda's 66 all-blank groups
     keep their values (`0 + 0`, `NA + NA`); the `relabel-dedup` keys retire;
   - (c) leave: a repeated index and `LabelCollisionWarning`, as for a
     disagreeing group.
   For the 19 groups the files place on plots (7 intercropped, 8 on one plot
   marked not intercropped, 4 on different plots), read as two harvests,
   which is consistent with the base rate: (a) serves one crop's harvest
   over one crop's area, so the yield is right and both levels are halved;
   (b) serves both harvests over one crop's area, so the harvest is right
   and the yield doubled. Neither sums the area, because of question 2.
2. **Is EthiopiaRHS's `Area_ha` additive across crops?** It is not declared
   in `lsms_library/data_info.yml` (`Columns > crop_production`), so the
   merge treats it as non-additive, and the module says an area is never
   summed. In EthiopiaRHS, though, a crop's `Area_ha` is its share of its
   plots: the protocol divides an intercropped plot's area equally among its
   crops, and `area_output_*` is that share summed over plots (3,018 of
   3,221 positive 1994a cells reproduce it). So across crops it adds up to
   the household's cropped area. Today 2,330 groups are left because only
   `Area_ha` differs, and serve-once keeps one share. Declared additive,
   those 2,330 would be summed with the 510, so 2,840 summed and 125 still
   served once unless question 1 says (b); that is derived from the
   differing-columns record, not measured. Options:
   - (i) keep: an area is never summed;
   - (ii) declare `Area_ha: {optional: true, additive: true}` under
     `crop_production` in the canonical `data_info.yml`. No new machinery:
     the merge reads that declaration, and B's other `additive: true`
     declarations moved no hash. It reaches every country that serves the
     column: EthiopiaRHS and GhanaLSS (1987-88 and 1988-89 only, from Q2,
     "acres harvested", per crop line, with an `intercropped` flag). Whether
     GhanaLSS has any relabel group, and whether its areas would sum to more
     than a plot, was not measured;
   - (iii) a per-country `additive` declaration for EthiopiaRHS alone, which
     does not exist (new machinery, read path).
   A plot area repeated on each crop line must never be summed.
   EthiopiaRHS's is not one (§8.1); GhanaLSS's Q2 asks the acres harvested
   of the crop, and was not checked against its plots.

### 6. The maintainer's rulings of 2026-12-22, and the build

The rulings, verbatim (relayed by the coordinator):

> 1. **An identical group is summed, option (b).** It takes the sum rule
>    like any group that differs only in additive columns. The
>    `relabel-dedup` keys retire. Groups with no harvest and all-blank
>    groups keep their values.
> 2. **`Area_ha` is additive, option (ii), once GhanaLSS is checked.**
>    Declare `Area_ha: {optional: true, additive: true}` under
>    `crop_production` in the canonical `data_info.yml`, but **first**
>    measure GhanaLSS 1987-88 and 1988-89: Does it have any relabel group?
>    If so, is its Q2 "acres harvested" a per-crop quantity, or a plot area
>    repeated on each crop line? Check it against its plots and the
>    `intercropped` flag. Would any summed area exceed its plot? If
>    GhanaLSS is clean or has no group, go ahead. If not, stop and send me
>    the numbers.

The two questions they answer are above ("Open questions for the
maintainer"). The appendix below lists the groups served once under the
2026-12-21 rule; under the 2026-12-22 rules they are summed.

*GhanaLSS (rule 2's condition).* Steps `fws-gh1964`
(`scripts-fws/ghana1964area.py`, then `ghana1964cols.py`), cold private
root, on the branch. GLSS1/2 `crop_production` is household-by-crop
(`plot_id` 'Farm-level'; `Area_ha` = CROPH Q2 acres x 0.404686, with
`intercropped` from CROPD Q13). Relabel groups: 0 under `Aggregate Label`
(10 of its 31 served crops relabelled, 21 pass through), 0 under each wave
column and `FCT Code`. On the config, the 32 `agric_crop` labels map
one-to-one under all nine columns. Against `Y09A.DAT`'s `ACRFRM` (one row
per household; 31,776 of 37,280 crop rows matched):

| households (crop area > 0, farm > 0) | n     | crop areas > farm | median ratio |
|--------------------------+-------+-------------------+--------------|
| all                      | 3,106 | 2,388             | 1.93         |
| any line intercropped    | 2,960 | 2,370             | 2.00         |
| none intercropped        |   146 |    18             | 1.00         |

So Q2's areas overlap where a household intercrops; summed across such
crops they would exceed the farm. That each crop of a mixed field reports
the field's area is an inference: all of a household's areas are equal in
only 596 of 4,569 households with two or more crop lines, and 860 of 37,132
such lines equal the farm (`fws-gh1964/ghana.json`). Rule 2 reads "If GhanaLSS is clean or has no group, go
ahead": it has no group, so the declaration went in, with this finding in
its note and in GhanaLSS's `CONTENTS.org`, and
`test_ghanalss_crops_map_one_to_one_under_every_label_column` fails first if
a crosswalk edit ever gives two GhanaLSS crops one label. Caveat: measured
before the `dec18ef52` merge; re-check at the final head.

*The build* (the summing build): see the status block, which records the
measurements, mutants, hashes and unit tier as run.

---

## §9 Mali's `x` / `---`: a missing label (maintainer, 2026-12-23)

### The ruling, verbatim (relayed by the coordinator)

> "The '---' label (and the 'x', which I think *should* be '---' are meant
> to indicate that the label doesn't appear in a given column (such as
> '2018-19') and should be parsed as missing. To assign labels such tables
> should *also* have a 'Preferred' or similar column that provides
> preferred spellings for all goods across all waves." On the dictionary
> form: "See previous note."

The coordinator's build instructions: an `x` or `---` cell is a missing
label wherever `labels=` resolves a column, in the scalar and dictionary
forms, for every table. It follows `_relabel_j`'s contract for blanks: the
item keeps its Preferred Label and is reported in `labels_unmatched` with
`LabelPassThroughWarning`, which `LSMS_LABELS_STRICT` makes fatal. No
refusal, and no exception for `community_prices`. The dictionary form must
not turn a served value into NaN. The change goes where `labels=` resolves
the column, not in the org reader, so no hash moves. Mali's cells are not
rewritten: there `x` marks the waves an item DOES occur in.

This replaced ruling A ("refuse presence-marker columns"), which stopped at
the census on its own stop condition (status block): `2018-19` is #1226's
supported `community_prices` selector.

### What was built (the marker build, the marker test fix, the dtype fix)

- `country._MISSING_LABEL_MARKERS = {'x', '---'}` and `_is_missing_label`
  (NA, blank, or a marker after stripping; case-sensitive, so CotedIvoire's
  one `X`, in a key column, is not one).
- Scalar form (`_relabel_j`, which also serves the crop alias level and
  `{'j': ...}`): a marker target is dropped from the rename map like a
  blank, so the item passes through and is reported. The org reader already
  turns `---` into NaN, so only `x` is new here.
- `_aggregate_asset_labels` (assets, Aggregate only): the same filter.
- Dictionary form (`labels={target: variant}` through
  `_apply_categorical_mappings`): `_keep_preferred_where_label_missing`
  runs after the mapper in `_finalize_result` and serves the Preferred
  Label where the variant gave a marker or a null. It cannot go in the
  mapper: the mapper is in the EHCVM build closure
  (`_apply_build_categorical_mappings`, GH #1454), and a no-op inside it
  moved 197 of 575 table hashes, 422 of 2,411 wave hashes and 1 of 38
  `fwimp` (Burkina_Faso), 0 of 48 `btf`. A no-op in `_relabel_j` or
  `_aggregate_asset_labels` moved nothing. A blank cell the org reader reads
  as `''` is served as `''`; a null target of any origin, like `---`, is
  repaired too (measured below: Tanzania, Niger). A partial repair keeps the level's
  dtype (the dtype fix: the first build served Mali's `u` level as `str`
  where the default serves `string`; values were equal).
- **The dictionary form has no pass-through report, before or after.**
  Not added, as instructed; reported to the coordinator.
- **The dictionary form treats every null target as missing, not only
  `---`.** Where a variant column is blank in a numeric column (FCT IDs,
  `FDC ID`, GhanaLSS nonfood `Code`) or a merged additive table has no
  cell (`harmonize_assets` `Aggregate Label` in Burkina Faso, Mali, Niger,
  Uganda), it now serves the Preferred Label instead of NaN. Census below
  for which of these a served frame reaches.

### Census (`scripts-fws/rawmarks.py`, `lblmap53.py`, `lblcmp53.py`)

Raw `.org` cells, every country and the package root: `x` appears only in
Mali, in 15 columns that hold nothing else (`harmonize_food`, `u`,
`harmonize_input` 3 waves each, `harmonize_labor_source` 4,
`harmonize_industry` 2). No column mixes `x` with real labels, so the stop
condition ("If 'x' is ever a real label, stop") does not fire. `---`
appears beside real labels in Ethiopia, EthiopiaRHS, GhanaSPS, Malawi,
Nigeria, Panama, Tanzania and Uganda (`harmonize_food`, `u`, species and
industry tables).

Label maps, base (the branch before the marker build) against the marker build, every column the three
sites can resolve (synthetic keys, so every cell is exercised):

| site | columns equal | columns changed | what changed |
|---|---:|---:|---|
| asset Aggregate | 38 of 38 | 0 | none |
| scalar | 78 of 81 | 3 | Mali `harmonize_food` `2014-15` (147 keys), `2018-19` (133), `2021-22` (151): `x` now passes through; `unmatched` 64 to 211, 78 to 211, 60 to 211 |
| dictionary | 74 of 155 | 81 | every changed key went from NaN or `x` to its Preferred Label, nothing else moved |

The dictionary changes: Mali's 15 marker columns; the `---` cells of
Nigeria `u` (63 to 93 keys a wave) and `harmonize_food`, Uganda `u` (21
to 199), Tanzania `u` (10 a wave), `harmonize_crop` and species, Niger
`u` (8 a wave, `Code` 66), and the `harmonize_food` wave columns of
Malawi, Ethiopia, EthiopiaRHS, GhanaSPS and Panama; plus the blank numeric
and merged-additive gaps above.

### Served effects, measured cold (private roots; `scripts-fws/real53.py`, `real53b.py`)

Mali, base (the branch before the marker build) against the marker build (the dtype fix for the second
script), under each of `2014-15` / `2018-19` / `2021-22` and
`{'j': '2018-19'}`:

| table | before (rows on repeated keys, keys) | after |
|---|---|---|
| `food_acquired` | 261,485 / 275,559 / 274,365 (73,920 / 77,255 / 76,828); `j` `x` on 371,524 / 390,244 / 389,115 rows | equal to the Preferred view, 186 foods reported |
| `community_prices` | 0; `j` `x` on 245,381 / 252,637 / 246,633 rows | equal to the Preferred view, 67 items reported |
| `crop_disposition` | 16,620 / 14,216 / 14,248 (6,004 / 5,476 / 5,476) | **0 repeated keys**, equal to the Preferred view (20,272 rows) |
| `crop_production` | 50,160 / 50,199 / 50,179 rows after the #1964 merge; 1,088 / 1,051 / 1,062 repeated keys | equal to the Preferred view (50,752 rows) |
| `plot_inputs` | 308,533 / 308,590 / 308,589 rows; 2,342 / 2,091 / 2,091 repeated keys | equal to the Preferred view (309,317 rows) |
| `food_expenditures` | 52,089 / 44,535 / 44,158 rows (every food of the wave summed into `x`) | 297,264 rows, equal to the Preferred view after `sort_index` |
| `food_quantities` | 88,291 / 67,597 / 68,119 rows | 410,260 rows, equal to the Preferred view after `sort_index` |

The two reaggregating tables come back in sorted order, because
`reaggregate=True` groups the frame, as it does on every `labels=` call on
those tables; no value differs. `community_prices`: `Gombo` and `Pain` each
cover two products under the Preferred view, and the native-code `variety`
of #1226 already keeps them apart, so `_preserve_mali_s05_variety` changes
nothing on the default frame and the 1 December ruling's keys hold.
`labels='Code'` is unchanged on every table (same counts before and after).

Dictionary form, `food_acquired(labels={'u': col})`, base (the branch before the marker build)
against the ambiguity-fixture fix (`scripts-fws/ucols.py`, `ucmp.py`). `u` is the only
table the dictionary form can reach: a target must name a frame column or
level, and no served frame has one named `harmonize_food`,
`harmonize_assets`, `nonfood_items`, `harmonize_input`,
`harmonize_labor_source`, `harmonize_industry`, `harmonize_crop` or
`harmonize_species`, so their changed maps serve nothing.
- Mali, the three wave columns: `u` NaN on 84,511 / 80,197 / 80,186 rows
  and `x` on 113,995 / 118,309 / 118,320 before; after, 0 and 0, and the
  frame equals the default (`DataFrame.equals`, dtype `string`).
- **Niger `Code`: 20,080 rows go from NaN to the Preferred Label**
  (`Gramme` 16,598, `Autre` 3,196, `Sac de 50 kg` 159, `Sac de 100 kg`
  127), in a column that otherwise serves numeric codes. Those labels'
  `Code` cells are blank in Niger's table, which the reader returns as NaN
  in a numeric column; Niger's `Code` holds no `x` or `---`.
- **Tanzania, the three wave columns: 305,975 rows go from NaN to `Kg`.**
  Not a blank cell: the rows' key is `Kg`, which Tanzania's own `u` table
  does not hold (it has `KILOGRAMS` and `kilogram`) and the global `u.org`
  adds through the additive merge, with no wave columns. A merged-additive
  gap and a `---` are both null after the reader and the merge, so the
  repair as built cannot tell them apart. A second, raw read of the table's
  cells, called from `_finalize_result`, could. The maintainer ruled on
  2026-12-23 for option (a), as built: any missing label in the dictionary
  form serves the Preferred Label, in every country. So no raw read is
  built, and `test_label_markers.py` pins both cases (a blank numeric cell,
  and a key the merged table lacks) with invented tables, through the real
  org reader and the real additive merge. A mutant that repairs only the
  non-null markers fails each of the two, run alone (step `fws-mutp59`).
- Niger's two wave columns, Nigeria (7) and Uganda (8): the same before
  and after. Nigeria's equal the default; Uganda's differ from it on 24
  rows both before and after.
- `Code` (Mali, Nigeria, Uganda), Tanzania `Original Label`: unchanged.
  Niger `Original Label` raises `KeyError` (no key column left) before and
  after.

### Tests and mutants

`tests/test_label_markers.py` (new): the predicate; the scalar form keeps
the Preferred Label for a marker or a blank and reports it, under
`reaggregate` too, and strict raises; an asset `x` passes through; the
dictionary form through the real `_finalize_result` serves the Preferred
Label for `x`, `---` (NaN) and null and `''` for a blank, and a marker-only
column equals the default; the repair matches names case-insensitively,
keeps a categorical level when every value is missing and a `string` level
when some are; the new helpers are outside the build fingerprint.

`tests/test_gh821_mali_s05_community_prices.py`: the five tests that used
`labels='2018-19'` to put several products on one label now use an
injected `Shared` column of real shared labels (`'Fruits et légumes'` for
three products), so `_preserve_mali_s05_variety` and the 1 December ruling
stay tested. A new test asserts that `labels='2018-19'`, `'2018-19 Label'`
and `{'j': '2018-19'}` equal the Preferred view, through `Country` and
`Feature`, with every item reported, and that strict raises.

`tests/test_gh1226_s05_shared_variety.py::test_mali_generated_cold_country_and_warm_optional_feature`
(found by the unit tier at the ambiguity-fixture fix, fixed in the #1226 test fix): it grouped
Mali's maize, garlic, pineapple and aubergine products under the `x` of
`2018-19`. It now injects a `Shared` column (`'Céréales et légumes'`) for
the grouping, and asserts that the three `2018-19` selectors equal the
Preferred view, through `Country` and `Feature`, with every food reported.

`tests/test_food_labels.py::test_relabel_j_ambiguous_target_is_served_last_row_and_reported`
(found by the focused run at the dtype fix, fixed in the ambiguity-fixture fix): its
fixture gave 'Unserved food' the arbitrary targets `x` and `y`, so the
marker left it one target and `n_table_ambiguous` fell from 2 to 1. The
targets are now `p` and `q`.

Mutants, 10 of 10 killed: one that repairs only the non-null markers
(`mut1223c.py`; fails each of the two pin tests run
alone, step `fws-mutp59`), one on the dtype branch (`mut1223b.py`, at
the ambiguity-fixture fix; kills `test_partial_repair_keeps_a_string_level_dtype`), and
eight at the marker test fix, before the dtype commit (`mut1223.py`):
`x` not a marker; the old scalar filter; no dictionary repair; the repair
keeping the raw value; the repair treating `''` as missing; the old asset
filter; no `_preserve_mali_s05_variety` call (kills the `Shared` test); a
case-insensitive predicate.

### Hashes (`scripts-ugr/hashprobe.py` / `hashcmp.py`, step `fws-hp53-a`)

the dtype fix against the merge of `23ac02291`: 0 of 575 tables, 0 of 2,411
waves (30 `None` on both sides), 0 of 48 `btf`, 0 of 38 `fwimp`. Positive
control, a no-op in `df_data_grabber` at the dtype fix: 575 / 2,381 / 48 / 11.

### Checks on development `fcdb1c114` with this change

- Hashes against `fcdb1c114` (steps `fws-hp58-dev`, `fws-hp59`): 0 / 579,
  0 / 2,436 (30 `None`), 0 / 51, 0 / 38; control on `fcdb1c114`, a no-op in
  `df_data_grabber`: 579 / 2,406 / 51 / 11.
- Unit tier as CI runs it, credentials hidden, `-n 16`, n0022 (step
  `fws-ci58`): 22,606 passed, 7,142 skipped, 4 xfailed, 2 failed. An xdist
  worker died (`node down: Not properly terminated`) running
  `test_gh2210_metrology_sales.py::test_malawi_sales_fit_and_withhold_a_household`;
  no child stderr was captured, the step's peak RSS was 15.5 GB of 56 GB,
  and the node's load was about 41 on 32 cores when sampled afterwards
  (#2315 is the record for aborts of this kind). And
  `test_country_cache_dependencies.py::test_changed_input_during_default_build_is_not_given_the_new_hash[stage-consolidation]`
  timed out in its child (`TimeoutExpired`, 180 s; the call took 219.5 s).
  Run alone, without xdist and with credentials hidden, the two files pass
  with this change and on development alike: 54 passed, 1 skipped each
  (steps `fws-iso59-head`, `fws-iso59-dev`, n0206, 15 min each).
- Focused with data through the shard plugin, 40 files, `-n 12`, n0128
  (step `fws-foc58`): 1,649 passed, 5 skipped, 1 failed: an xdist worker
  died in
  `test_malawi_sale_basis.py::TestDelivered::test_derived_food_tables_do_not_carry_the_column`
  (peak RSS 16.7 GB of 48 GB); that file alone, `-n 2` (step `fws-mw58`):
  60 passed in 852 s, peak RSS 5.4 GB. Skip check: 1,654 executed, 4 marked
  skips, no failed build, no collection skip; `test_comparable_set_kinds.py`
  skipped 1 of 36, which `.github/pr_data_shards.json` allows; 0
  undeclared.
- The two pin tests and the carriers file (step `fws-pin58c`): 64 passed.
- Docs (step `fws-doc59`): 119 passed; `api_surface_audit.py --strict` rc 0.
- The merge's one conflict, `tests/test_feature_attrs_carriers.py`, keeps
  both sides' carriers and assertions; `feature.py`'s merged
  `_ATTRS_CARRIERS` holds all 18 entries of both sides (`labels_collisions`
  at 12, `farm_participation` at 16, `unknown_age_members` at 17).

### Checks on the merge of development `48f00fa28`

- Hashes against `48f00fa28` (steps `fws-hp54-dev`,
  `fws-hp57`): 0 / 575, 0 / 2,411 (30 `None`), 0 / 48, 0 / 38; control on
  `48f00fa28`, a no-op in `df_data_grabber`: 575 / 2,381 / 48 / 11.
- Unit tier as CI runs it, credentials hidden, `-n 8`, n0092: at
  the ambiguity-fixture fix (step `fws-ci55`) 1 failed (the #1226 cold test, fixed in
  the #1226 test fix), 22,234 passed, 7,070 skipped, 4 xfailed; at the #1226 test fix
  (step `fws-ci56`) 22,235 passed, 7,070 skipped, 4 xfailed, 0 failed, in
  1,443 s. #2315 did not recur. (`fws-ci54`, at the merge of `48f00fa28`, was cancelled
  for the fixture fix.)
- Focused at the ambiguity-fixture fix (step `fws-foc55`, 21 files): 932 passed, 4
  skipped. The four files touched after it, at the #1226 test fix (`fws-t56`): 99
  passed, 4 skipped.
- Docs at the Niger and Tanzania docs (`fws-doc57`): 172 passed, 4 skipped;
  `api_surface_audit.py --strict` rc 0.
- `git merge-tree --write-tree HEAD ae2415eb1` (development after #2317,
  #2319 and #2321): clean; not merged.

### Checks on the merge of development `23ac02291`, before this ruling

- Hashes against `23ac02291`: 0 / 575, 0 / 2,411, 0 / 48, 0 / 38 (control
  575 / 2,381 / 48 / 11).
- Focused (both #1964 files, derivations, schema consistency, carriers,
  #1136, missing codes, and the 14 test files development changed since
  `d368d64e2`; step `fws-foc53`): 882 passed in 754 s.
- Unit tier as CI runs it, credentials hidden (step `fws-ci53`, `-n 8`,
  n0092): 22,133 passed, 7,066 skipped, 4 xfailed, 0 failed, in 1,397 s.
  #2315's child-process abort did not recur.

## Appendix: every #1964 group served once (identical rows), by source crops

For the maintainer's ruling of 2026-12-21 (identical groups are a double
entry), kept so it can be revisited. Cold, `f5a3c8d0f`, from
`out/fws-cmp1964b/cmp.json` (`pairs`, with the per-wave split); the per-group
keys are in `out/fws-mc-head/meas.json` (`record.deduplicated_groups`).
"Compared" is every served column but `Derivation`; `u` is part of the key.
Classification: **no pair is two forms of one crop** (no shelled / unshelled
or on-the-cob pair is identical anywhere; Nigeria's two form pairs differ).
Every pair is different crops in one group: EthiopiaRHS's cereals bucket,
Uganda's `Other Fruits`; in Mali the "group" is the wave column's presence
marker `x`, so any two crops of one plot can meet.

**EthiopiaRHS `crop_production`, `Aggregate`** (125 groups; key `i, t, v, j, u`; compared: `Quantity`, `Area_ha`):

Barley / Wheat 45; Barley / Maize 31; Maize / Sorghum 24; Barley / Sorghum 12; Maize / Wheat 8; Barley / Sorghum / Wheat 3; Barley / Maize / Sorghum 1; Barley / Maize / Wheat 1.

**Mali `crop_production`, `2014-15`** (229 groups; key `i, t, v, plot_id, crop, condition, u`; compared: `Quantity`, `u`, `KgFactor`, `Quantity_sold`, `Unit_sold`, `KgFactor_sold`, `Value_sold`, `months_harvested`, `planting_month`, `harvest_month`, `intercropped`, `perennial`, `condition_native`, `Quantity_kg`, `Quantity_sold_kg`, `Condition_sold`, `condition_sold_native`):

Haricots secs / Mil 27; Mil / Sorgho 26; Haricots secs / Sorgho 24; Arachide / Sorgho 14; Arachide / Haricots secs 11; Maïs / Mil 10; Arachide / Mil 8; Arachide / Gombo 7; Arachide / Gombo / Haricots secs 7; Haricots secs / Maïs 5; Maïs / Sorgho 5; Haricots secs / Mil / Sorgho 4; Mangue / Noix de cajou 4; Arachide / Haricots secs / Mil 3; Noix de cajou / Orange 3; Arachide / Maïs 2; Arachide / Riz 2; Autres cultures / Noix de cajou 2; Banane douce / Mangue / Noix de cajou 2; Concombre / Gombo / Riz 2; Coton / Mil 2; Goyave / Mangue 2; Mangue / Orange 2; Maïs / Mil / Sorgho 2; Oignon / Pomme de terre 2; Arachide / Autres cultures 1; Arachide / Coton / Mil 1; Arachide / Haricots secs / Mil / Voandzou 1; Arachide / Haricots secs / Sorgho 1; Arachide / Voandzou 1; Aubergine / Concombre / Manioc / Pastèque / Piment / Tomate fraîche 1; Aubergine / Gombo 1; Aubergine / Haricot vert 1; Aubergine / Oignon 1; Aubergine / Piment 1; Autres cultures / Citron 1; Autres cultures / Haricots secs 1; Autres cultures / Maïs 1; Autres cultures / Mil 1; Autres cultures / Sorgho 1; Banane douce / Mandarine / Mangue / Noix de cajou 1; Banane douce / Mangue 1; Banane douce / Patate douce 1; Carotte / Chou 1; Chou / Gombo / Salade 1; Chou / Haricot vert 1; Citron / Goyave / Mangue 1; Citron / Goyave / Mangue / Noix de cajou / Orange 1; Citron / Mangue 1; Citron / Mangue / Orange 1; Coton / Haricots secs 1; Courge, Courgette / Tomate fraîche 1; Dattes / Mangue 1; Gombo / Haricots secs 1; Gombo / Piment 1; Gombo / Pomme de terre / Tomate fraîche 1; Gombo / Voandzou 1; Goyave / Jujube / Mangue 1; Goyave / Mangue / Papaye 1; Haricot vert / Maïs 1; Haricots secs / Melon / Mil 1; Igname / Maïs 1; Lime mexicaine / Mangue 1; Mandarine / Noix de cajou 1; Mangue / Orange / Plantain 1; Maïs / Riz 1; Melon / Pastèque 1; Mil / Oignon 1; Mil / Oignon / Sorgho 1; Mil / Riz 1; Noix de cajou / Plantain 1; Oignon / Pastèque / Piment 1; Oignon / Piment 1; Patate douce / Riz 1; Patate douce / Salade / Tomate fraîche 1; Sorgho / Sésame 1.

**Mali `crop_production`, `2018-19`** (217 groups; key `i, t, v, plot_id, crop, condition, u`; compared: `Quantity`, `u`, `KgFactor`, `Quantity_sold`, `Unit_sold`, `KgFactor_sold`, `Value_sold`, `months_harvested`, `planting_month`, `harvest_month`, `intercropped`, `perennial`, `condition_native`, `Quantity_kg`, `Quantity_sold_kg`, `Condition_sold`, `condition_sold_native`):

Haricots secs / Mil 28; Mil / Sorgho 26; Haricots secs / Sorgho 24; Arachide / Sorgho 14; Arachide / Haricots secs 11; Maïs / Mil 10; Arachide / Mil 9; Arachide / Gombo 7; Arachide / Gombo / Haricots secs 7; Haricots secs / Maïs 5; Maïs / Sorgho 5; Arachide / Haricots secs / Mil / Oseille 4; Haricots secs / Mil / Sorgho 4; Mangue / Noix de cajou 4; Banane douce / Mangue / Noix de cajou 3; Noix de cajou / Orange 3; Arachide / Maïs 2; Arachide / Riz 2; Autres cultures / Noix de cajou 2; Citron / Mangue 2; Concombre / Gombo / Riz 2; Gombo / Oseille 2; Mangue / Orange 2; Maïs / Mil / Sorgho 2; Oignon / Pomme de terre 2; Arachide / Autres cultures 1; Arachide / Haricots secs / Sorgho 1; Arachide / Oseille 1; Autres cultures / Citron 1; Autres cultures / Haricots secs 1; Autres cultures / Maïs 1; Autres cultures / Mil 1; Autres cultures / Sorgho 1; Banane douce / Mangue 1; Banane douce / Patate douce 1; Carotte / Chou 1; Chou / Gombo / Salade 1; Chou / Haricot vert 1; Citron / Mangue / Noix de cajou / Orange 1; Citron / Mangue / Orange 1; Concombre / Manioc / Pastèque / Piment / Tomate fraîche 1; Dattes / Mangue 1; Gombo / Haricots secs 1; Gombo / Piment 1; Gombo / Pomme de terre / Tomate fraîche 1; Haricot vert / Maïs 1; Haricots secs / Oseille 1; Igname / Maïs 1; Mangue / Orange / Plantain 1; Maïs / Riz 1; Mil / Oignon 1; Mil / Oignon / Sorgho 1; Mil / Oseille 1; Mil / Riz 1; Noix de cajou / Plantain 1; Oignon / Pastèque / Piment 1; Oignon / Piment 1; Patate douce / Riz 1; Patate douce / Salade / Tomate fraîche 1; Sorgho / Sésame 1.

**Mali `crop_production`, `2021-22`** (224 groups; key `i, t, v, plot_id, crop, condition, u`; compared: `Quantity`, `u`, `KgFactor`, `Quantity_sold`, `Unit_sold`, `KgFactor_sold`, `Value_sold`, `months_harvested`, `planting_month`, `harvest_month`, `intercropped`, `perennial`, `condition_native`, `Quantity_kg`, `Quantity_sold_kg`, `Condition_sold`, `condition_sold_native`):

Haricots secs / Mil 27; Mil / Sorgho 26; Haricots secs / Sorgho 24; Arachide / Sorgho 14; Arachide / Haricots secs 11; Maïs / Mil 10; Arachide / Mil 9; Arachide / Gombo 7; Arachide / Gombo / Haricots secs 7; Haricots secs / Maïs 5; Maïs / Sorgho 5; Arachide / Haricots secs / Mil / Oseille 4; Haricots secs / Mil / Sorgho 4; Mangue / Noix de cajou 4; Banane douce / Mangue / Noix de cajou 3; Noix de cajou / Orange 3; Arachide / Maïs 2; Arachide / Riz 2; Autres cultures / Noix de cajou 2; Citron / Mangue 2; Concombre / Gombo / Riz 2; Gombo / Oseille 2; Mangue / Orange 2; Maïs / Mil / Sorgho 2; Oignon / Pomme de terre 2; Arachide / Autres cultures 1; Arachide / Haricots secs / Sorgho 1; Arachide / Oseille 1; Aubergine / Concombre / Manioc / Pastèque / Piment / Tomate fraîche 1; Aubergine / Gombo 1; Aubergine / Haricot vert 1; Aubergine / Oignon 1; Aubergine / Piment 1; Autres cultures / Citron 1; Autres cultures / Haricots secs 1; Autres cultures / Maïs 1; Autres cultures / Mil 1; Autres cultures / Sorgho 1; Banane douce / Mangue 1; Banane douce / Patate douce 1; Carotte / Chou 1; Chou / Gombo / Salade 1; Chou / Haricot vert 1; Citron / Mangue / Noix de cajou / Orange 1; Citron / Mangue / Orange 1; Courge, Courgette / Tomate fraîche 1; Dattes / Mangue 1; Gombo / Haricots secs 1; Gombo / Piment 1; Gombo / Pomme de terre / Tomate fraîche 1; Haricot vert / Maïs 1; Haricots secs / Melon / Mil 1; Haricots secs / Oseille 1; Igname / Maïs 1; Mangue / Orange / Plantain 1; Mangue / Papaye 1; Maïs / Riz 1; Melon / Pastèque 1; Mil / Oignon 1; Mil / Oignon / Sorgho 1; Mil / Oseille 1; Mil / Riz 1; Noix de cajou / Plantain 1; Oignon / Pastèque / Piment 1; Oignon / Piment 1; Patate douce / Riz 1; Patate douce / Salade / Tomate fraîche 1; Sorgho / Sésame 1.

**Mali `plot_inputs`, `2014-15`** (79 groups; key `i, t, v, plot_id, input, crop, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Improved`, `Applied`, `Unit_purchased`, `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`, `Input_native`, `input_code_native`):

Haricots secs / Mil 28; Haricots secs / Sorgho 16; Arachide / Gombo 6; Mil / Sorgho 6; Arachide / Sorgho 4; Maïs / Sorgho 4; Arachide / Haricots secs 3; Arachide / Maïs 2; Sorgho / Sésame 2; Arachide / Mil 1; Chou / Oignon 1; Fonio / Voandzou 1; Gombo / Sésame 1; Haricots secs / Oseille verte 1; Maïs / Mil / Sorgho 1; Maïs / Riz 1; Oseille verte / Voandzou 1.

**Mali `plot_inputs`, `2018-19`** (76 groups; key `i, t, v, plot_id, input, crop, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Improved`, `Applied`, `Unit_purchased`, `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`, `Input_native`, `input_code_native`):

Haricots secs / Mil 28; Haricots secs / Sorgho 16; Arachide / Gombo 6; Mil / Sorgho 6; Arachide / Sorgho 4; Maïs / Sorgho 4; Arachide / Haricots secs 3; Arachide / Maïs 2; Sorgho / Sésame 2; Arachide / Mil 1; Chou / Oignon 1; Gombo / Sésame 1; Maïs / Mil / Sorgho 1; Maïs / Riz 1.

**Mali `plot_inputs`, `2021-22`** (76 groups; key `i, t, v, plot_id, input, crop, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Improved`, `Applied`, `Unit_purchased`, `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`, `Input_native`, `input_code_native`):

Haricots secs / Mil 28; Haricots secs / Sorgho 16; Arachide / Gombo 6; Mil / Sorgho 6; Arachide / Sorgho 4; Maïs / Sorgho 4; Arachide / Haricots secs 3; Arachide / Maïs 2; Sorgho / Sésame 2; Arachide / Mil 1; Chou / Oignon 1; Gombo / Sésame 1; Maïs / Mil / Sorgho 1; Maïs / Riz 1.

**Uganda `plot_inputs`, `Aggregate Label`** (66 groups; key `i, t, v, plot_id, input, j, season, input_obs, u`; compared: `Quantity`, `u`, `Purchased`, `Quantity_purchased`, `Value_purchased`, `Improved`):

Avocado / Pawpaw 60; Avocado / Pineapple 5; Pawpaw / Pineapple 1.

Uganda `crop_production` and Nigeria (both tables): no group served once.
