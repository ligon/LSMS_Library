# Prior-Art Ledger — mwe-followup-20261220 (review follow-up to PR #2199)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits `STANDING.md`; cites
> `CLAUDE.md` and `lsms_library/data_info.yml` rather than re-copying.
> Lane: "Sue (Malawi-Ethiopia owner)". Branch `sweep/mwe-followup-20261220`,
> base development `9b1978096` (the merge of PR #2199; same tree as
> `0d47d3c40`). The lane's own ledger is `sweep-malawi-ethiopia-20261220.md`.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server did not connect
(`CONNECTION_CLOSED`); `rg` call-site sweeps stood in for `gitnexus_impact`, and
`git diff --stat` plus the tests below for `gitnexus_detect_changes`.

## §1 Task, restated

PR #2199 (Malawi IHS4 / IHS5 FIES codes, #2078; current-area donors in
`food_audit.valuation_support`, #2085) was approved and merged. Its review
(`/global/scratch/users/ligon/sucoder-dispatch/da55babf3beb4fd3b9638895615b2d02/evidence/review.md`)
left ten findings. This follow-up does three kinds of work and changes no
behaviour:

| finding | kind | outcome |
|---|---|---|
| F1 base's integer `1` | docs | `Malawi/_/CONTENTS.org` #2078 entry corrected |
| F2 "2,762 of 2,763" | docs | 2,763 of 2,763 (any item; 2,761 all eight), CONTENTS and lane ledger |
| F3 ledger trails `0d47d3c40`; CONTENTS #2085 opening; docstring "It" | docs | lane ledger updated; entry opens with the baseline caveat; "It" -> "current=" |
| F4 wave in the `(t, i)` key | test | two-wave test, mutant shown caught |
| F5 `FiesCodeError` base class | test | `__bases__ == (Exception,)` in both waves, mutants shown caught |
| F6 real-data #2085 test pins an ordering | test | pins the issue's table, mutant shown caught |
| F7 numeric text the regex does not match | write-up | §6, residual issue draft; CONTENTS states the rule (0 hashes) |
| F8 exact labels; every column an area; `country` level | write-up | §6, residual issue draft |
| F9 unreachable column-collision guard | none | left as is (harmless dead code; not asked) |
| F10 unserved 2019-20 panel FIES | none | already recorded in CONTENTS (2016-17 FIES note, bracket of 2026-12-20); no issue drafted |

Commits are listed under "Commits" below. Nothing here touches a `mapping.py`,
so no cache hash should move (measured below).

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `_current_areas` | `lsms_library/food_audit.py` | per-acquisition area codes from a `(t, i)` table | `tests/test_gh2085_current_area_support.py` | unchanged; F4 test added |
| `_Support.attach` | `lsms_library/food_audit.py` | same / elsewhere / unknown per imputed row | same file | unchanged; F6 pin added |
| `_scope` | `lsms_library/food_audit.py` | refuses a multi-country food frame | `tests/test_food_valuation_support.py` | cited by the F8 recommendation |
| `_check_price_labels` | `lsms_library/food_audit.py` | refuses distinct ladder keys with one string spelling | same | cited by the F8 recommendation |
| `FiesCodeError`, `_fies_code`, `_fies_yesno` | `Malawi/2016-17/_/mapping.py`, `2019-20/_/mapping.py` | decode an unlabelled FIES code by the wave's codebook | `tests/test_gh2078_malawi_fies_codes.py` | unchanged; F5 pin added |

## §3 Definitions & conventions in force

- "A Failure Must Not Read as Absence" (CLAUDE.md): a subclass is a statement;
  `_GENERIC_BUILD_FAILURES` lists the four builtins a fallback may read as a
  failed build. F5 pins `FiesCodeError` outside them.
- `current=` labels are the wave's reported location, not necessarily where
  the household lived that wave (`0d47d3c40`; `docs/guide/country.md`;
  `Malawi/_/CONTENTS.org` "IHPS-2016 records =district= / =region= at
  *baseline*").
- Triage tiers (backlog `TRIAGE_BRIEF.md`): A mechanical; B silent wrong
  values, fix clear once diagnosed; C maintainer decision; D acquisition.

## §4 Invariants & assumptions — and the idiosyncrasy behind each item

- *F1, F5, F7 (Malawi FIES):* IHPS 2013 codes `hh_t13`-`hh_t20` 1 YES, 2 NO;
  IHS4 and IHS5 code them 1 NO, 2 YES, 3 DON'T KNOW, 4 REFUSED
  (`Malawi/_/CONTENTS.org`, "Food security response codes change after IHPS
  2013 (GH #2077)"). The Wave path reads value labels, so no digit reaches the
  helper on the served path. Any edit to a wave's `mapping.py`, a comment
  included, moves every Malawi table hash (CLAUDE.md, PR #900 note), so F5 is
  test-only and F7's comment wording waits (§6).
- *F2 (2024-25 module T):* both halves of 2024-25 carry the FIES battery, and
  no Malawi table declares `food_security` for 2024-25 (CONTENTS, "FIES
  (=food_security=) is cross-sectional-only in 2016-17", bracket of
  2026-12-20). A count of "answered" rows must say which rule it uses.
- *F3, F4, F6, F8 (#2085):* `v` is the sampling EA and Malawi's retained IHPS
  households can live elsewhere; 2016-17's panel cover labels are baseline,
  2024-25's retained households have no `cluster_features` row (R23 a), and a
  city and its district are separate labels (CONTENTS, #2085 entry). A panel
  household can report a different District each wave, which is why the key
  carries `t` (F4). `(t, i)` identifies a household only within one country
  (F8).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| F4 two-wave case | reuse the file's `_food` / `buy` / `own` helpers | same synthetic grammar as the other 13 data-free cases |
| F6 pin | reuse the issue's own selection (IHPS, `v` level) | the test already built it; only the assertions were weak |
| mutants | same driver shape as the lane's | one mutant per item, each run against the file it should fail |

## §6 Open questions for the human

**F7 and F8: behaviour is NOT changed here.** Options, recommendation, and one
residual issue drafted below. Probes: node step `mwf-edges` (data-free, this
tree; `scripts-mwf/f78.py`).

### F8. `current=` matching

**(iii) A `country` key, the most important.** `_current_areas` keys on
`(t, i)` and ignores any `country` index level. `(t, i)` is unique only within
a country, so a multi-country `current=` (say, `Feature('sample')(...)`)
lets another country's rows decide a Malawi verdict. Measured (`mwf-edges`;
synthetic, donors `a` (District X) and `b` (Y), recipient `r` (X), all Region
S, threshold 2):

| `current=` | verdict for `r`, District / Region | right answer |
|---|---|---|
| Malawi rows, no `country` key | same / same | same / same |
| the same rows under `country='Malawi'` | same / same | same / same |
| the same rows under `country='Tanzania'` only | same / same, no complaint | refuse when the food side is Malawi |
| Malawi rows plus Tanzania rows for `a` and `r` (other labels) | unknown / unknown: the copies conflict | same / same |
| `a` under Malawi, `b` and `r` under Tanzania | same / same, from Tanzania's rows | not located |
| `a`, `b` under Malawi, `r` under Tanzania only (T / Q) | **elsewhere / elsewhere** | not located (unknown) |
| `country` as a column | same / same, plus a `current_country_support` column | no `country` area |
| food frame under `country='Malawi'`, `current=` under `'Tanzania'` | same / same | refuse |

The false `elsewhere` is the strongest verdict the audit gives. Real ids do
collide: 23,434 of 592,668 `sample()` `(t, i)` keys occur in more than one of
35 countries, none of them Malawi's; most are EHCVM pairs (Cote d'Ivoire &
Togo 5,226) and Albania & Serbia and Montenegro 2002 (3,341) (step
`mwf-collide`, Measurements).

Options:
- (a) Refuse any `country` key (level or column) in `current=`, naming
  `current.xs(country, level='country')` in the message. Simplest; breaks a
  single-country `Feature` frame that works today.
- (b) Slice: take the food side's country (the food frame's `country` level,
  which `_scope` already holds to one value, or the `Country` object's
  `name`); keep that country's `current=` rows and drop the key; refuse when
  `current=` holds more than one country and the food side names none, or when
  the named country is absent. Treat a `country` column like the level, never
  as an area.
- (c) Key on `(country, t, i)` when both sides carry `country`. The `Country`
  path's frame has no `country` level, so this misses the common call.
- (d) Document only.

Recommendation: (b). It is `_scope`'s rule ("Pass one known country at a
time") applied to the second input and keeps working single-country `Feature`
frames. Every bad row above is then refused or, on the `Country` path, sliced
to Malawi, where `r` is not located and reads `unknown`. One case stays open:
a plain food frame with no `country` key beside a `current=` holding one other
country; nothing on the food side can name it, so (b) accepts it. Read path: `food_audit`
reaches no build fingerprint (lane ledger; review: a no-op in
`valuation_support` moves 0 of 559 / 2,345 / 44 / 186).

**(i) Exact label matching.** `'X '` against `'X'`, `'x'` against `'X'`, and
object codes `10` against `10.0` all read `elsewhere` (`mwf-edges`). No served
Malawi label has such a variant (review: 33 Districts, 3 Regions). Options:
(a) normalise (strip, casefold, numeric form) before comparing; (b) refuse a
`current=` column in which two distinct labels share a normalised spelling,
naming them, as `_check_price_labels` already refuses distinct ladder keys
with one string spelling; (c) document "labels must be spelled identically".
Recommendation: (b): it never decides on its own that two spellings are one
place, and it fires on none of Malawi's labels.

**(ii) Every non-key column is an area.** Passing `sample()` whole adds
`current_weight_support`, `current_strata_support` and so on (`mwf-edges`). The
docstring says "for each area column", so this is behaviour as documented.
Options: (a) a docs sentence ("select the area columns"); (b) an `areas=`
keyword; (c) refuse known non-area `sample()` columns (`weight`,
`panel_weight`, `strata`, `Rural`). Recommendation: (a); (b) and (c) add API
or a list to maintain for a nit.

### F7. Numeric text the helper does not parse

The comment in both `mapping.py` files says "A number the codebook does not
list raises FiesCodeError instead of reading as a missing answer". That holds
for real numbers and for text matching `[+-]?\d+(?:\.\d*)?` (`\d` is any
Unicode digit); a complex number such as `1+0j` reads as missing (the
review's `fies_diff.txt`). Measured
(`mwf-edges`, both waves alike): `'5e0'`, `'1e0'`, `'.5'`, `'inf'`, `'-inf'`
and `'1,0'` read as missing; `'0.5'`, `'-1'`, `'9'` and float `inf` raise, and
the message shows the parsed float (`'9'` gives "FIES answer 9.0"); full-width
and Arabic-Indic digits decode (`'１'` no, `'٢'` yes; base read them as
missing). None reaches the helper on the served path, which reads labels.

Options: (a) reword the comment to the rule above; (b) show the original value
in the error message; (c) parse every numeric spelling (`float()` with a
guard), so `'5e0'` raises; (d) ASCII digits only (`re.ASCII`), so full-width
digits read as missing as on base; (e) state the rule in `CONTENTS.org` only.

Cost: any of (a)-(d) edits the two `mapping.py` files, which moves every
Malawi table hash and both waves' input hashes (measured for a comment-only
edit to 2016-17's file in step `mwf-hp4`, below). (e) is free.

Recommendation: (e) now (done in this follow-up), and (a) + (b) together in
the next change that edits those two files for another reason, so the Malawi
re-warm is paid once. Not (c) or (d): no served path delivers text digits.

### Residual issue (draft)

**Title:** `valuation_support(current=)`: slice to the food's own country, and
two smaller matching nits; FIES comment wording

**Tier:** B. The `country` case gives silent wrong verdicts (a false
`elsewhere` is possible), and the fix is clear once diagnosed: the rule
`_scope` already applies to the food frame. The other parts are small
conventions with a recommendation each; take or change them. B holds if the
maintainer accepts recommendation (b) for the `country` case; if another
option is wanted, the issue is C until that is ruled.

**Body:**

> Follow-up to #2085 and #2078 (PR #2199, review findings F7 and F8; ledger
> `.coder/ledger/mwe-followup-20261220.md` §6). Behaviour was left unchanged
> there.
>
> **1. `current=` with a `country` key (most important).**
> `food_audit._current_areas` keys households on `(t, i)` and ignores a
> `country` index level; a `country` column is treated as an area. `(t, i)`
> identifies a household only within one country, so a `current=` built from
> `Feature('sample')` over several countries lets another country's rows
> decide a Malawi verdict. In a synthetic case (node step `mwf-edges`): a
> recipient present only under Tanzania reads `elsewhere` (the strongest
> verdict) against Malawi donors; donors and recipient present only under
> Tanzania read `same`; a Tanzania copy beside the Malawi one makes the
> household `unknown`; and a `current=` holding only Tanzania rows is accepted
> for a Malawi food frame with no complaint. Real ids collide: of 592,668
> `(t, i)` keys in 35 countries' `sample()`, 23,434 occur in more than one
> country (Cote d'Ivoire & Togo 5,226; Albania & Serbia and Montenegro 3,341;
> the rest mostly EHCVM; none Malawi's; step `mwf-collide`).
> Proposed: slice `current=` to the food side's country (the food frame's
> `country` level, which `_scope` already holds to one value, or the
> `Country`'s name) and drop the key; refuse when `current=` holds more than
> one country and the food side names none, or when the named country is
> absent; never treat a `country` column as an area.
>
> **2. Exact label matching.** `'X '` vs `'X'`, `'x'` vs `'X'` and object
> `10` vs `10.0` read `elsewhere`. Proposed: refuse a `current=` column in
> which two distinct labels share a normalised spelling (strip, casefold,
> numeric form), naming them, as `_check_price_labels` refuses for ladder keys.
> No served Malawi label is affected.
>
> **3. Every non-key column is an area.** Passing `sample()` whole adds
> `current_weight_support` and the like. Proposed: one sentence in the
> docstring and `docs/guide/country.md`: select the area columns.
>
> **4. FIES helper comment (Malawi 2016-17, 2019-20 `mapping.py`).** "A number
> the codebook does not list raises FiesCodeError" holds for numbers and plain
> decimal text; `'5e0'`, `'.5'`, `'inf'`, `'1,0'` read as missing, and the
> message shows the parsed float (`'9'` -> "9.0"). Unreachable on the served
> path (labels only), and `Malawi/_/CONTENTS.org` now states the rule.
> Proposed: reword the comment and quote the original value in the message,
> but only together with the next change to those files: any edit to a wave's
> `mapping.py` re-warms every Malawi table.
>
> Cost: items 1-3 are read path (`food_audit` reaches no build fingerprint);
> item 4 moves every Malawi table hash and both waves' input hashes.
>
> Acceptance: a test for each verdict in item 1's table, refused or sliced as
> proposed; a mutant per item shown caught; `valuation_support` defaults and
> every valued amount unchanged.

**Narrow or split:** narrow. Items 1-3 are one function's input contract;
item 4 rides with the next Malawi `mapping.py` change and can be dropped from
the issue if the maintainer prefers a TODO in `CONTENTS.org`.

---
### Commits

On `9b1978096`:
- `5bdb9ae27` (issue 2078): F1, F2 and the F7 rule in `Malawi/_/CONTENTS.org`;
  F5 test.
- `7b32c2e3f` (issue 2085): F3 (CONTENTS opening, docstring "It"); F4 and F6
  tests.
- `33d80b4cf` (issues 2078, 2085): the lane ledger brought up to
  `0d47d3c40` (F2, F3) and this ledger; also the step name in the F6 test's
  comment (`mwf-issue2`: the first attempt, `mwf-issue`, ran out of memory at
  4 GB during the cold build and measured nothing; both used the root
  `data/mwf-issue`).
- `3dd30aca1`: no blank line at the end of this ledger (`git diff --check`).
- the last commit (issues 2078, 2085): this ledger's final records (merge-tree
  at the final head, the merged-tree runs, the final-head run) and, in
  CONTENTS, "a real number" for "a Python number" and the Unicode-digit
  case. Since `7b32c2e3f` every commit touches only `.coder/ledger`, a test
  comment or `CONTENTS.org`, none of which any cache hash reads.

### Measurements

All on Slurm job 43595150 (n0228.savio3), private data roots under
`/local/job43595150/data/`, BLAS pinned to 1, `LSMS_BUILD_WORKERS=1`, at
`0d47d3c40` (the merged tree, identical to `9b1978096`'s; the mirror did not
hold `9b1978096` until this branch was published) with this branch's files
copied on top (`scripts-mwf/ov.sh`) where a step needs them. Scripts and logs:
`/global/scratch/users/ligon/tmp/sue-compute/scripts-mwf/`.

**F1, base against head** (`mwf-base`, `f1_base.py`, data-free; both waves
alike). Base `04325397a`: `1` -> True, `2` -> False, `'1'` -> True,
`'2'` -> False, `np.int64(1)` -> True, `np.int8(2)` -> False, `Decimal('1')`
-> True, `np.str_('1')` -> True; `1.0`, `2.0`, `'1.0'`, `'2.0'`,
`np.float32(1.0)` -> NA; `3` -> NA. Head: every 1 form -> False, every 2 form
-> True, `3` -> NA. Agrees with the review's `fies_diff.txt`.

**F2, answered rows by rule** (`mwf-codes`, `cb.py`, native read, no missing
codes decoded):

| file | rows | any item | all eight | per item |
|---|---|---|---|---|
| 2016-17 `Cross_Sectional/hh_mod_t.dta` | 12,447 | 12,446 | 12,444 | 12,445-12,446 |
| 2019-20 `Cross_Sectional/HH_MOD_T.dta` | 11,434 | 11,432 | 11,432 | 11,432 |
| 2019-20 `Panel/hh_mod_t_19.dta` | 3,178 | 1,755 | 1,755 | 1,755 |
| 2024-25 `Cross_Sectional/hh_mod_t.dta` | 12,888 | 12,884 | 12,884 | 12,884 |
| 2024-25 `Panel/hh_mod_t_24.dta` | 2,763 | **2,763** | 2,761 | 2,762 (`hh_t13`, `hh_t19`), 2,763 (others) |

2024-25 panel rows 992 and 1039 each miss one item (`hh_t19`, `hh_t13`). No
raw file landed in the tree.

**F6, the issue's table on the merged tree** (`mwf-issue2`, `meas_s3.py`, cold
root `data/mwf-issue`, 586 s): retained IHPS at `v` 1,694 acquisitions, 889
households, MWK 7,450,487.98; District `same` 1,493, `elsewhere` 201 (123
households, MWK 351,389.87); Region `same` 1,648, `elsewhere` 46 (27, MWK
98,682.92); no `unknown`. The issue's numbers exactly, as the lane's step
`mwe-a2085` and the review's `recount_2085.txt` found.

**F7 / F8 probes** (`mwf-edges`, `f78.py`, data-free): §6.

**F8, real-id overlap across countries** (`mwf-collide`, `collide.py`, cold
`sample()` for every country with a `sample` table, keys compared as
`_current_areas` compares them, `_exact_key` on `t` and `i`): 35 countries,
592,668 `(t, i)` keys, of which **23,434 occur in more than one country**.
None involves Malawi. The largest overlaps: Cote d'Ivoire & Togo 5,226;
Albania & Serbia and Montenegro 3,341 (wave `2002`, ids like `436-1`); Cote
d'Ivoire & Senegal 3,202; Cote d'Ivoire & Mali & Senegal 2,455; Cote d'Ivoire
& Mali 2,324; Mali & Senegal 2,214; Panama & Tajikistan 1,248; Guatemala &
Kosovo 576; the rest are EHCVM pairs and triples (full table in
`scripts-mwf/out/collide.json`). Not covered: GhanaAHIES (its `sample` build
was killed at the step's 6 GB limit, so the step ends `OUT_OF_MEMORY`) and
Nepal (no microdata). So the F8 `country` case is not hypothetical: a
`current=` assembled across the EHCVM countries, for instance, carries
thousands of keys that name a different household in each country.


### Hashes

Corpus probe (`hashprobe.py`): `Country._table_cache_hash` (tch),
`Wave._input_hash` (wih), `build_transforms_fingerprint` (btf),
`framework_imports_fingerprint` (fwimp). 559 / 2,345 (30 `None` on both
sides) / 45 / 38 values. The btf count is 45 because the probe adds an
`<all>` key to the 44 table names, which is the review's 44.

| from -> to | tch | wih | btf | fwimp | step |
|---|---|---|---|---|---|
| `0d47d3c40` (= `9b1978096`'s tree) -> this branch's files | 0 | 0 | 0 | 0 | `mwf-hp0` / `mwf-hp1` |
| `0d47d3c40` -> `7b32c2e3f` (both code-and-test commits, as committed) | 0 | 0 | 0 | 0 | `mwf-hp0` / `mwf-hp5` |
| positive control: this branch + one no-op in `local_tools.df_data_grabber` | 559 | 2,315 | 45 | 11 | `mwf-hp2` |
| F7 cost: this branch + a comment-only line at the end of `Malawi/2016-17/_/mapping.py` | 26 (Malawi) | 26 (Malawi 2016-17) | 0 | 0 | `mwf-hp4` |

A comment in one wave's `mapping.py` re-warms every Malawi table; both files,
as F7 options (a)-(d) need, would move 26 tables and 52 wave hashes, the cost
#2078 paid.


### Tests and mutants

Runs, output to files under `scripts-mwf/logs/`:
- `mwf-tests`: 103 files, data-free (`-m 'not requires_s3'`), `-n 2
  --dist=loadfile`, fresh root, on `0d47d3c40` with the first overlay (the
  code and tests as committed in `5bdb9ae27` / `7b32c2e3f`; CONTENTS before
  its step names were settled; neither ledger): every `tests/test_*malawi*` file, the two
  changed files, `test_gh2074_fies_wave.py`, `test_gh2077_fies_wave.py`,
  every test that names `food_audit` or names both `CONTENTS` and Malawi,
  `test_food_valuation_support.py`, `test_food_purchase_influence.py`,
  `test_food_audit_last_purchase.py`, `test_failure_is_not_absence.py`,
  `test_build_transform_hash.py`, `test_no_build_input_in_contents_org.py`,
  `test_derivations.py`, `test_missing_codes.py`, `test_schema_consistency.py`,
  `test_purchase_gap_valuation.py` (list: `scripts-mwf/tf.txt`): **3,426
  passed**, 8 skipped, 1 xfailed, 0 failed (1,682 s; skip reasons not
  captured).
- `mwf-issue2`: `meas_s3.py` measured the issue's table from a cold root
  (586 s), then the F6 test (`-m requires_s3`) ran warm in that root: 1
  passed (34 s).
- `mwf-mut`, after the mutants, unmutated: both changed files with
  `requires_s3`, root `data/mwf-issue`: **88 passed**, 0 failed (569 s).
- `mwf-final`, at `3dd30aca1` as published (no overlay), root
  `data/mwf-issue`, `-n 2 --dist=loadfile`, `requires_s3` included: the two
  changed files, `test_gh2077_fies_wave.py`, `test_food_valuation_support.py`,
  `test_no_build_input_in_contents_org.py`, `test_failure_is_not_absence.py`:
  **727 passed**, 0 skipped, 0 failed (141 s).
- `mwf-ct`, at `7157ac5d0` (the CONTENTS F7 wording), fresh root, `-n 3
  --dist=loadfile`, data-free: the 27 test files that name both `CONTENTS`
  and Malawi, `test_no_build_input_in_contents_org.py` and the #2078 file:
  **1,067 passed**, 6 skipped (sources not cached in a fresh root), 0 failed
  (642 s).
- `mwf-mg123` / `mwf-mfw`: `3dd30aca1` merged in the node clone with
  `sweep/framework-g123-20261220` (`5569ab5b8`, PR #2213; tree `652195cd7`)
  and with `sweep/framework-20261220` (`3fb99fdb8`; tree `6e009fbae`) by
  `git merge-tree --write-tree` + `git read-tree -u --reset` (no commit), each
  in its own cold root. These two lanes change `_Support` and the
  `median_price` donors (#2084: a purchase whose amount is itself an estimate
  no longer donates), so they are the lanes that could move the F6 pin or the
  `(t, i)` behaviour. The #2085 file, `requires_s3` included: **15 passed**
  in each (655 s / 647 s, cold), so the pin holds on both merged trees;
  `test_food_valuation_support.py` and the #2078 file, data-free: **143
  passed** in each. The other lanes that touch `transformations.py`,
  `country.py` or `local_tools.py` do so in plot inputs and labour
  (labor-gate, input-partial, uganda-rulings, uganda-u15), the cache
  machinery (cache) or crop-month and `Country` hooks (ehcvm-a,
  nigeria-niger); none reaches food valuation, `sample()` or Malawi food, and
  they were not run merged.

Mutants (`mutants.py`; each applied alone, then restored; the tree checked
clean of everything but the overlay afterwards):

| finding | mutant | result |
|---|---|---|
| F4 | `(_exact_key(t), _exact_key(i))` -> `(_exact_key(i),)` at both sites in `_current_areas` | caught: 1 failed (`test_a_household_is_located_in_each_wave_separately`), 13 passed |
| F5 | 2016-17 `class FiesCodeError(ValueError)` | caught: 1 failed (`[2016-17]`), 72 passed |
| F5 | 2019-20 `class FiesCodeError(ValueError)` | caught: 1 failed (`[2019-20]`), 72 passed |
| F6 | `same > 0` -> `same > 1` in `_Support.attach` (same needs two donors), run against the real-data test alone | caught: `elsewhere` 298 against 201 |

Before this branch all four survived (review `mutants/`: a1, f1; a4 survived
the `requires_s3` test).

`git diff --check 9b1978096...HEAD`: clean.


### Merge-tree

`git merge-tree --write-tree <ref> HEAD`, read-only, after `git fetch`; every
run exit 0 and 0 conflicts. First at `7b32c2e3f` (table), then again at
`3dd30aca1` against the tips then current (noted where a tip moved), and at
`7157ac5d0`, where ehcvm-b was at `4dc7ebb85`, input-partial `40e8da54c`,
labor-gate `602b24598` and uganda-u15 `deb3eb757` (their new hunks: an
`ehcvm_unit_weight_spread` hunk, plot inputs, plot labour; none in
`_Support`, `_current_areas` or the price ladder). "Shared"
lists files both this follow-up and the lane change since their merge base.

| ref | tip | merge base | shared files |
|---|---|---|---|
| `sweep/a5-sale-screen-20261220` (PR #2207) | `e43ea2f1a` | `04325397a` | `Malawi/_/CONTENTS.org` |
| `sweep/cache-20261220` | `09ebe74ab` | `04325397a` | `Malawi/_/CONTENTS.org` |
| `sweep/calendar-20261220` (PR #2222) | `e30981acd`, later `2acbc5f4a` | `04325397a` | none |
| `sweep/ehcvm-a-20261220` (PR #2205) | `b95f77bdb` | `04325397a` | none |
| `sweep/ehcvm-b-20261220` (PR #2208 at `cd7ab42e5`) | `f78c80273`, later `4f237bc19` | `04325397a` | `food_audit.py` (an `ehcvm_unit_weight_spread` hunk) |
| `sweep/ethiopia-2192-20261220` (PR #2198) | `8104131fa` | `04325397a` | none |
| `sweep/framework-20261220` | `5f00a1cf1`, later `3fb99fdb8` | `04325397a` | `food_audit.py` (`_Support`, `valuation_support`; see below) |
| `sweep/framework-g123-20261220` (PR #2213) | `5569ab5b8` (at `3dd30aca1` only) | `04325397a` | `food_audit.py` (as framework) |
| `sweep/input-partial-20261220` | `328beb80a` (at `3dd30aca1` only) | `04325397a` | none |
| `sweep/labor-gate-20261220` (PR #2200 at `82231a046`) | `e8614e36d`, later `930989fb7` | `04325397a` | none |
| `sweep/nigeria-niger-20261220` (PR #2196) | `191d146ee` | `04325397a` | none |
| `sweep/uganda-rulings-20261220` (PR #2206) | `044fd8dfb` | `04325397a` | none |
| `sweep/uganda-u15-20261220` | `25cbe727c` | `04325397a` | none |
| PR heads #2208 `cd7ab42e5`, #2200 `82231a046`, #2165 `bdb6268e6` | | | exit 0, 0 conflicts |
| `development` | `2508f0483`, later `0729410db` | | exit 0, 0 conflicts |


### Phase 3 -- verification

- New tests only; no product symbol changed. `food_audit.valuation_support`
  docstring: one word. OK (anchored on §3).
- No CONTRADICTION or REINVENTION found.

### Draft PR body

**Title:** Malawi FIES and current-area donors: review follow-up to #2199 (docs and tests)

Refs #2078, #2085

Follow-up to PR #2199 (merged as `9b1978096`) from its review's findings
F1-F10. Docs and tests only: no behaviour changes, and no cache hash moves
(0 of 559 / 2,345 / 45 / 38, against a positive control that moves
559 / 2,315 / 45 / 11).

**Docs (F1-F3)**
- `Malawi/_/CONTENTS.org`, #2078 entry: base read a value that prints as 1
  (the string `'1'`, the integer `1`, a numpy integer) as yes and one that
  prints as 2 as no; only a float or `'1.0'` read as missing. The entry said
  the integer read as missing. It now also says which numeric text raises
  `FiesCodeError` and which reads as missing (F7).
- 2024-25 `Panel/hh_mod_t_24.dta` answers the battery in 2,763 of 2,763 rows
  (any of the eight items, the rule the neighbouring counts use; 2,761 answer
  all eight), not 2,762. Corrected in CONTENTS and the lane ledger.
- The #2085 entry now opens with what `current=`'s labels are: the wave's
  reported location, which for Malawi 2016-17's panel cover is the baseline.
  The `valuation_support` docstring names `current=` where it said "It".
- The lane ledger is brought up to `0d47d3c40` (the docstring caveat, the
  merge, the review's test run there).

**Tests (F4-F6), each with a mutant that survived before and fails now**
- F4: a two-wave synthetic case; dropping `t` from the `(t, i)` key fails it.
- F5: `FiesCodeError.__bases__ == (Exception,)` in 2016-17 and 2019-20;
  `FiesCodeError(ValueError)` fails it in each wave.
- F6: the Malawi 2024-25 real-data test pins the issue's table (1,694 /
  889 households / MWK 7,450,487.98; District 201 / 123 / 351,389.87; Region
  46 / 27 / 98,682.92; nothing unknown), measured from a cold root on the
  merged tree, then the test run warm in that root;
  "same needs two donors" fails it (298 against 201). These are served
  numbers: a change to Malawi's food, `sample()` or the price ladder can move
  them, and the pin then moves with its reason.

**Not changed (F7, F8): a residual issue is drafted** in
`.coder/ledger/mwe-followup-20261220.md` §6. The main point: a `current=`
carrying several countries' rows lets another country's `(t, i)` decide a
verdict, up to a false `elsewhere`, and real ids do collide (23,434 of
592,668 `sample()` keys occur in more than one of 35 countries, mostly EHCVM;
none of them Malawi's). The recommendation is to slice
`current=` to the food side's country, as `_scope` already does for the food
frame. Then come the exact-label and area-column nits, and the FIES comment
wording, which waits for the next change to those `mapping.py` files: any
edit there, a comment included, re-warms every Malawi table (measured: 26
tables, 26 wave hashes for one file).

F9 (an unreachable guard) and F10 (the unserved 2019-20 panel FIES, already
recorded in CONTENTS) are left as they are.

**Verification** (job 43595150, private roots, BLAS pinned,
`LSMS_BUILD_WORKERS=1`, `--dist=loadfile`):
- 103 files data-free (on the code and tests as committed, before the
  ledgers): 3,426 passed, 8 skipped, 1 xfailed, 0 failed.
- The issue's table measured from a cold root, then the F6 test warm in that
  root: 1 passed.
- Four mutants, each caught.
- At `3dd30aca1` as published, six files with `requires_s3`: 727 passed.
- Merged in the node clone with the two lanes that change `_Support` and the
  `median_price` donors (framework `3fb99fdb8`, framework-g123 `5569ab5b8`,
  PR #2213), each cold: the #2085 file 15 passed (the F6 pin holds), the
  #2078 file and `test_food_valuation_support.py` 143 passed.
- `git merge-tree` against every 2026-12-20 lane, the open PR heads and
  `development` (`0729410db`): 0 conflicts. `git diff --check` clean.

Since `7b32c2e3f` the commits touch only the ledgers, a test comment and
`CONTENTS.org`, which no cache hash reads. Details, steps and scripts are in
the ledger.

Sue (Malawi-Ethiopia owner)

🤖 Generated with [Claude Code](https://claude.com/claude-code)
