# Prior-Art Ledger — sweep-trivial-20261221 (fast-track batch)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than re-copying them.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server did not
connect this session (connection closed); every blast-radius claim below comes
from `rg` over `lsms_library/` and `tests/`, and from the hash probe.

**Base:** GitHub development `2772e8a67`. **Branch:** `sweep/trivial-20261221`.
**Owner:** Sue (fast-track owner). **Brief:**
`tasks/lane-trivial-20261221.md` (one commit per issue, "(issue N)").

## §1 Task, restated

A batch of small items the maintainer approved on 2026-12-21, one commit each,
each verified against development before acting (the triage was a quick pass).
Class 1 (text and tests, 0 hashes): #2122, #740, #2162. Class 2 (prose inside
build inputs; those countries re-warm, served frames unchanged): #1122, #1454,
the Malawi FIES comment. Class 3 (small served changes): #1726, #1965. And
#2163, verify only. Mid-lane the coordinator dropped #2162 (PR #2213 resolves
it).

## §2 Existing machinery (what each item leans on)

| symbol | path | what it does | used by |
|---|---|---|---|
| `run_make_target` / `try_script` | `country.py` | with no `_/Makefile`, runs the wave script, which writes the wave parquet | #740 |
| `_collapse_to_cluster_grain`, `_audit_index_collapse`, `grain_reports` | `country.py` | Site 2 audit (GH #161); reports stamped and replayed warm | #740 |
| `Country._no_kg_factor_cells` | `country.py` | reads `no_kg_factor.yml` at read time; the ladder gets the SERVED `u` | #1454 |
| `index_info` / `missing_level_sentinels` (`plot_labor`) | `data_info.yml:174`, `:390` | GH #569 registration with sentinels | #1122 |
| `_fies_yesno`, `_fies_code`, `FiesCodeError` | `Malawi/{2016-17,2019-20}/_/mapping.py` | IHS4 / IHS5 FIES decoding (GH #2078) | FIES |
| `_UNIT_SIZE_WORDS`, `_unit_size_base` | `transformations.py:2265` | closed size vocabulary for the GH #1450 size pool | #1726 |
| `ehcvm._unit_key`, `unit_match` | `ehcvm.py:342`, `:591` | unit identity for the #876 7-day valuation | #1965 |
| `LastPurchaseUnitCode` formatters | Burkina 2021-22, Togo and Guinea-Bissau 2021-22, Senegal 2018-19 `mapping.py` | put `s07bq07b` on `s07bq03b`'s spelling of the same code | #1965, #2163 |

## §3 Definitions in force

- Build inputs: `_BUILD_INPUT_SUFFIXES` (`.py`, `.csv`, `.json`, `.txt`, `.tab`, `.tsv`) plus `*.org`, and `data_scheme.yml` / `data_info.yml` by name; a `.yml` sibling such as `no_kg_factor.yml` is not one (CLAUDE.md, "An item-level 'no kg factor'"). Wave `.py` files are hashed by raw bytes (`binp:`), so a docstring edit moves them; library modules go through `_build_registry._norm`, which drops comments and docstrings.
- A global `categorical_mapping/*.org` byte is a build input for every country (`Wave._input_hash`'s `gorg:` part).

## §4 Idiosyncrasies that bear on each item (CONTENTS.org read)

- **Pakistan (#740):** no `_/Makefile`; `cluster_features` is script-built from REGIONS.DTA; cluster `2202029` has no REGIONS.DTA row and is deliberately not imputed, so the API serves 300 of 301 clusters (`Pakistan/_/CONTENTS.org`, "The one cluster with no region data").
- **GhanaLSS (#1122, #1454):** GLSS1/GLSS2 Section 9 has no farm or plot roster, so `plot_labor` is `plot_id='Farm-level'` throughout, and the `Farm-level` sentinel is structural, not epistemic (CONTENTS, "Section 9 ... wired for GLSS1/GLSS2 only"). The egg count units' `Kilogram` rows price at the per-egg price, hence `no_kg_factor.yml` (GH #1042).
- **GhanaSPS (#1122):** `plot_labor` is a melt across column groups in all three waves (wave scripts), `v` joined at API time (CONTENTS, "Plot labour: wired for all three waves").
- **Malawi (FIES):** IHS4 / IHS5 code 1 = no, 2 = yes, the reverse of IHPS 2013; the Wave path reads labels, so no served value depends on the digits (CONTENTS, GH #2077 / #2078).
- **Guinea-Bissau (#1726):** 2021-22's sizes are the household's Portuguese words; `Inteiro` (whole) was left out of the size vocabulary because adding it re-warms GhanaLSS, Uganda and Ethiopia; `Carcaça (Inteiro)` is the only served `(Inteiro)` label (CONTENTS, "`u`").
- **EHCVM (#1965):** `s07bq03b` and `s07bq07b` label one code book twice; Burkina 2021-22, Togo and Guinea-Bissau 2021-22 (and since #2163 Senegal 2018-19) read `s07bq07b` on `s07bq03b`'s spelling in `mapping.py` (`ehcvm.py` module docstring, "Unit identity").
- **Senegal (#2163):** code 129 has three spellings across the two waves and variables (`paquet`, `paquet (250 g)`, `129. paquet (250 g)` / `129. Paquet`) (CONTENTS, 2026-12-18 entry).

## §5 Item by item

Commits on `sweep/trivial-20261221` (base `2772e8a67`), one per issue:

| commit | issue | class | files |
|---|---|---|---|
| `b19d9b3f4` | #740 | 1 | `tests/test_pakistan_cluster_features.py` |
| `0aa4dd426` | #740 | 1 | `Pakistan/_/CONTENTS.org` |
| `1c164aced` | #1454 (part) | 2 | `GhanaLSS/_/no_kg_factor.yml` |
| `9fffefef5` | #1122 | 2 | GhanaLSS 1987-88 / 1988-89 `_/plot_labor.py` docstrings, `GhanaSPS/_/data_scheme.yml` comment |
| `0b3836c30` | #1122 | 2 | the same two docstrings: no longer assert there is no canonical `Columns` entry |
| `c1fde8b2e` | #2078 follow-up (residual item 4) | 2 | Malawi 2016-17 / 2019-20 `_/mapping.py`, `tests/test_gh2078_malawi_fies_codes.py` |
| `181108d43` | #1726 | 3 | `transformations.py`, `tests/test_food_kg_size_pool.py`, `tests/test_ehcvm_7day.py`, `Guinea-Bissau/_/CONTENTS.org` |
| `44856472d` | #1454 | 1 | `AGENTS.md` line 804 (= `CLAUDE.md`); committed by the coordinator on the maintainer's own approval, my patch |
| `7289a35e3` | #1122 | 2 | the same two docstrings: the false "also have no plot level" sentence deleted (review F1) |
| `0748a747d` | #1122 | 2 | `GhanaLSS/_/data_scheme.yml` comment, `GhanaLSS/_/CONTENTS.org`: Q46 rows carry `Farm-level` on `stage` and `worker` (review N2) |
| `2029027a3` | #740 | 1 | the test module docstring, `Pakistan/_/CONTENTS.org`: "since GH #323 site 2" (review N1) |

Out of the batch: #2162 (the coordinator dropped it: PR #2213 resolves it);
#2122 (the coordinator dropped it: `bf79a0b28` in PR #2206 resolves it; no
#2122 change was ever committed on this branch); #1965 (no code, below); #2163 (verify only, below).

### Hash probe (`scripts-ugr/hashprobe.py`: 559 `_table_cache_hash`, 2,345 `Wave._input_hash`, 45 `build_transforms_fingerprint`, 38 `framework_imports_fingerprint`)

Cumulative on `b19d9b3f4` (node step `triv-hash`, private root):

| step | table | wave | btf | fwimp | countries |
|---|---|---|---|---|---|
| +#1454 | 0 | 0 | 0 | 0 | none (a `.yml` sibling is not a build input) |
| +#1122 | 35 | 44 | 0 | 0 | GhanaLSS 22 / 44, GhanaSPS 13 / 0 (`data_scheme.yml` is hashed by name at the country tier only) |
| +FIES | 26 | 52 | 0 | 0 | Malawi |
| +#1726 | 75 | 503 | 0 | 3 | Ethiopia 25 / 125, GhanaLSS 22 / 154, Uganda 28 / 224 |
| batch | 114 | 555 | 0 | 3 | Ethiopia, GhanaLSS, GhanaSPS, Malawi, Uganda |
| positive control (no-op in `food_kg_factors`) | 75 | 503 | 0 | 3 | Ethiopia, GhanaLSS, Uganda |

Class 1 and the head, against base `2772e8a67` (steps `triv-p0` / `triv-pa` / `triv-ph`): `0aa4dd426` (both #740 commits) moves 0 / 0 / 0 / 0; the head `181108d43` moves 114 / 555 / 0 / 3, and equals the cumulative `+#1726` probe above on every key (0 of 2,987 differ).  `CONTENTS.org` and the ledger are not build inputs.

No shared framework file moves another lane's country except through
`transformations.py` (#1726): Ethiopia (malawi-ethiopia lane) and Uganda
(uganda-rulings lane) re-warm, as the issue states.

### #740 (class 1)

Reconciled: the issue was narrowed 2026-10-14 to "remove the xfail, add the two
checks, keep `requires_s3`".  Idiosyncrasy: no `Pakistan/_/Makefile`, so
`materialize: make` is served by `try_script`; cluster `2202029` has no
REGIONS.DTA row and is deliberately not imputed, so the API serves 300 of 301
clusters.  The test file: xfail removed; `test_build_reports_no_grain_collapse`
(a fresh read files no `GrainCollapseWarning`, `grain_reports(country=
'Pakistan', table='cluster_features') == []`, and the read is frame-equal to
the module fixture); `test_yaml_path_agrees_on_the_clusters` (`sample()` reduced
by `v`: one `Rural` and one `strata` per cluster, the province codes
{'1': Punjab, '2': Sind, '3': NWFP, '4': Balochistan}, 300 clusters with
region data, same `Region` and `Rural` as `cluster_features`).  Cold in a
private root (step `triv-740`): 10 passed; warm, 10 passed.  Probe at the
build: `cluster_features` 300 x 2 on `(t, v)`; `sample` 4,967 rows, 301
clusters, 300 with `Rural`, 0 varying within a cluster; the wave parquet exists
(301 x 2); grain reports empty.  Mutants: a script that duplicates one cluster
with a conflicting `Rural` (uniqueness raise removed) fails
`test_extraction_is_cluster_grain` and `test_build_reports_no_grain_collapse`
rebuilt, warm and cold; swapping the Punjab / Sind labels fails only
`test_yaml_path_agrees_on_the_clusters`.  Restored: 10 passed.

**Review N1, `2029027a3`:** the commit for GH #161 (`3bb1bbd17`) added the
household -> cluster collapse, silently; the audit came with `66b2114c8`
("#323 site 2").  The two "since GH #161 ... audited" sentences (test
docstring, `Pakistan/_/CONTENTS.org`) now say "since GH #323 site 2"; the two
that say the collapse was added for GH #161 stay.  The test module's AST
without docstrings equals `44856472d`'s.  0 hashes.

### #1454 (class 2, 0 hashes)

Reconciled: #1454 is narrowed to four residuals (Senegal size synonym, Togo
code 98, bare-to-sized `u_kg`, code-prefixed metric labels); its stale-prose
item was resolved by PR #1647 (`2e154dfea` corrected global `u.org`).  The one
sentence left stale was `GhanaLSS/_/no_kg_factor.yml`'s header (lines 12-13),
which said the declared labels are the raw `u`.  It now says they are what
`food_kg_factors` sees on the Country path, the SERVED `u`, and that none of
the six declared units has a `u` row, so the raw and served spellings agree.
Idiosyncrasy: GhanaLSS's egg `Kilogram` rows price at the per-egg price (GH
#1042).  YAML parses to base's dict; 0 hashes.  Nothing served can move.  The
brief's premise that global `u.org` still carried the stale prose was itself
stale (fixed in `2e154dfea`), so this rider moved 0 hashes, not every
country's.  No GhanaLSS `CONTENTS.org` entry: its `no_kg_factor` text
(lines 2257-2268) makes no raw-versus-served claim.

**CLAUDE.md / AGENTS.md: committed as `44856472d` (2026-12-21).**  The
maintainer approved the fix directly, in their own answer to the coordinator's
question, and the coordinator committed my patch as `44856472d` on this branch
(published).  I had not committed it on the relayed approval alone: an agent's
message cannot authorize a change to CLAUDE.md.  `CLAUDE.md` is a symlink to
`AGENTS.md`, so it is one edit.  The commit's changed lines are identical to
the patch below (compared line for line).  As landed, `44856472d` against
`0b3836c30` moves **0 of 559 / 2,345 / 45 / 38** (step `triv-r1`, probe at
`44856472d` against the `triv-head` probe).  The preparation, as recorded
before the commit:

- Patch: `/global/scratch/users/ligon/tmp/sue-compute/scripts-triv/patches/1454-agents.patch`
  (md5 `b5863d84c4cb61f722b136ac5a3d1d4d`), one line of `AGENTS.md` (line 804,
  "An item-level 'no kg factor'"); `git apply --check` clean at `7f38f957a`.
- Text (one line in the file, single spaces, as the paragraph is written):

  > **`categorical_mapping/u.org` and `GhanaLSS/_/no_kg_factor.yml` say the ladder sees the served `u`** (`u.org` since PR #1647, `2e154dfea`; `no_kg_factor.yml` since the 2026-12-21 fast-track batch, GH #1454). Every byte of a global `.org` is a build input (`Wave._input_hash`'s `gorg:` part): a prose-only edit there moved 280 of 280 `Country._table_cache_hash` and 1,109 of 1,109 `Wave._input_hash` values probed across 12 countries, and no `build_transforms_fingerprint`.

- Checked against the tree: `u.org:84` says `conversion_to_kgs` is handed the
  served `u`; `2e154dfea` is inside PR #1647's merge `6d9563f7a`;
  `no_kg_factor.yml:12-16` (since `1c164aced`) says the served `u`.
- **Changed from the earlier draft:** the closing sentence "A `.yml` sibling
  such as `no_kg_factor.yml` is not [a build input]: its edit moved 0 ..." is
  dropped.  `sweep/framework-20261220` (`d842f3b81`, GH #2089) hashes
  `no_kg_factor.yml` into every L2-country hash of a country that declares one
  (`country._no_kg_factor_hash_parts`), so that sentence would be false once
  it merges.  The text above holds before and after.
- Hash proof, one node step on one clone at `7f38f957a` (step `triv-claude`):
  probe A clean; B = A + patch: **0 of 559 / 2,345 / 45 / 38**; C = B + one
  prose line in global `categorical_mapping/u.org` (positive control):
  559 / 2,315 / 0 / 0, every country -- which also re-confirms the sentence the
  patch keeps (a global `.org` byte moves every table).  `CLAUDE.md` still
  resolves to `AGENTS.md` after the patch.
- Doc checks on A + patch: `scripts/api_surface_audit.py` rc 0 and
  `--strict` rc 0 (run with the node python, not `make`, whose `poetry run`
  has hung on Savio); `tests/test_api_discoverability.py` 6 passed.  No
  `.github/` workflow or Makefile target compares CLAUDE.md with AGENTS.md.
- **Merge-tree with the patch** (a throwaway `commit-tree` object, on no
  branch): it CONFLICTS with `sweep/framework-20261220`, which edits the same
  one-line paragraph (its "**Cost, measured**" sentence, GH #2089).  The two
  edits touch different sentences of the line, so the resolution is
  mechanical: `patches/1454-agents-on-framework-20261220.patch` is the same
  sentence replacement applied to that branch's `AGENTS.md`.  Otherwise as
  before (only the two old 12-19 branches, which conflict with base).

**Consequences of GH #2089 for this batch** (once `sweep/framework-20261220`
merges): `1c164aced`'s "0 hashes" holds at base only; after #2089 the
`no_kg_factor.yml` edit moves GhanaLSS's 22 L2-country hashes, which #1122 and
#1726 already move in this batch, so the combined cost is unchanged.  And the
file's own header ("A .yml sibling of data_scheme.yml is NOT a build input, so
editing this file moves no cache hash", lines 10-11, pre-existing) becomes
false; `sweep/framework-20261220` does not edit it.  That is the framework
lane's to fix with #2089 (flagged, not changed here: it is true on this
branch's base).

### #1122 (class 2)

Reconciled: the narrowed body lists exactly the three hashed comments, to land
with each country's next authorized re-warm (the release's).  The GhanaLSS
1987-88 / 1988-89 docstrings and the GhanaSPS `data_scheme.yml` comment now
say GH #569 registered `plot_labor` in `index_info` as `(t, v, i, plot_id,
stage, source, worker, season, labor_obs)` (`data_info.yml:174`), with
sentinels, and that there is still no canonical `Columns` entry.  **Beyond the
issue, same two docstrings:** the first line said "Index `(t, i, stage,
source, worker)`. NO plot level"; the scripts and
`GhanaLSS/_/data_scheme.yml:556` index the table `(t, i, plot_id, stage,
source, worker)` with `plot_id='Farm-level'` (`FARM_LEVEL`).  It now says so;
no extra hash, the same files.  Idiosyncrasies: GLSS1/GLSS2 Section 9 has no
farm or plot roster (`Farm-level` is structural); GhanaSPS's `plot_labor` is a
melt across column groups in all three waves.  The scripts' ASTs without
docstrings equal base's; `data_scheme.yml` parses to base's dict.  Cold, base
`b19d9b3f4` against the edit: GhanaLSS `plot_labor` 6,042 rows and GhanaSPS
`plot_labor` 89,887, frame-equal with attrs.  **Follow-up `0b3836c30`:**
`9fffefef5` added "There is still no canonical `Columns` entry", true at base
but not after `sweep/labor-gate-20261220`, which adds `Columns: plot_labor`
(an optional `Derivation`, `data_info.yml:2018` there); merged later, it would
have made the docstring stale again at the cost of another GhanaLSS re-warm.
Now: "The measure columns are as each country declares them in its
`data_scheme.yml`."  Same files, no new hash.  No GhanaLSS / GhanaSPS
`CONTENTS.org` entry: `GhanaLSS/_/CONTENTS.org:5337` already records the GH
#569 registration; only the hashed comments were stale.

**Review round 1 (dispatch f23c11c4): F1 and N2.**  F1, `7289a35e3`:
`9fffefef5` had written "The EHCVM countries' `plot_inputs` and EthiopiaRHS's
`crop_production` also have no plot level."  False for Burkina Faso, Mali and
Niger, which declare `plot_id` in `plot_inputs` (the review: 125,956 of
Burkina's 161,056 rows carry a real plot id), and "also" contradicted the same
paragraph.  Deleted from both docstrings, as the review suggests.  N2,
`0748a747d`, pre-existing and not in #1122's list:
`GhanaLSS/_/data_scheme.yml:546-548` and `GhanaLSS/_/CONTENTS.org:5368` said
the Q46 exchange-labour rows carry `stage='unspecified'` / `worker='all'`, the
Niger `Unknown` pattern.  The scripts wrote that in `cc99d426c` and have
written `Farm-level` on both since `ca35289b5` (2026-09-16), whose docstrings
say `Farm-level` is structural and not Niger's epistemic `Unknown` (checked in
`git show ca35289b5`).  Both passages now say so; the CONTENTS heading is
renamed and the entry dated.  Checks at `2029027a3` (step `triv-r1`): the two
scripts' ASTs without docstrings equal base's and `44856472d`'s;
`GhanaLSS/_/data_scheme.yml` parses (tags kept) to base's and `44856472d`'s
value; GhanaLSS `plot_labor` cold, 6,042 rows, frame-equal to base with attrs.
Hashes: only GhanaLSS 22 / 44 move against `0b3836c30`, already in the batch's
set.

### Malawi FIES (class 2; item 4 of the residual drafted on `sweep/mwe-followup-20261220`)

`_fies_yesno` comment in 2016-17 and 2019-20 `_/mapping.py` reworded to the
real rule (decimal-digit text raises like a real number; `'5e0'`, `'.5'`,
`'inf'`, `'1,0'` and a complex number read as missing; no served path delivers
text digits); `_fies_code(code, raw=None)` quotes the value as read in
`FiesCodeError` (`'9'`, not `9.0`).  Idiosyncrasy: IHS4 / IHS5 code 1 = no,
the reverse of IHPS 2013; the Wave path reads labels.  AST: only `_fies_code`
and `_fies_yesno` differ from base in each file; their only callers are the
`food_security` hooks in the same modules.  Cold, base against edit: Malawi
`food_security` 27,878 rows frame-equal with attrs.  Two data-free tests;
mutant (pass the parsed float again) caught in each wave.  `Malawi/_/
CONTENTS.org` is NOT edited here: PR #2224 rewrites the very sentence (it
states the same rule), and a note on it would conflict.  When filing the
mwe-followup residual, drop its item 4.

### #1726 (class 3)

`'Inteiro'` added to `_UNIT_SIZE_WORDS`; `SIZES_NOT_YET_IN_THE_VOCABULARY`
emptied; `test_ehcvm_7day.py` comment and the Guinea-Bissau CONTENTS `u` note
updated.  The triage said Guinea-Bissau 2021-22 is not wired; it is, on this
base: the served `Inteiro` rows are 28, all `Carcaça (Inteiro)` in 2021-22 (12
purchased, 7 produced, 9 in kind).  Cold, private roots, base `b19d9b3f4`
against the edit (steps `triv-gb-base` / `triv-gb-head`): `food_acquired`
260,254, `food_quantities(units='kgs')` 256,307, `food_prices()` 157,802,
`food_expenditures()` 157,801 -- all frame-equal, attrs included
(`kg_factor_sources`, `kg_factor_size_pool`: labels Copo, Corda, Pacotinho,
Unidade, 64,002 rows, both arms); `food_prices(units='kgprice')` raises
`UnitsUnavailableError` in both (no `Price`).  The 28 rows carry kilograms in
both arms.  **Ethiopia, GhanaLSS and Uganda were NOT rebuilt.**  Why nothing
else can move: the vocabulary's one consumer is `_unit_size_base`
(`transformations.py:2276`, used at `:2348`), which acts only on a label
matching `^(.+) \(([^()]*)\)$` whose suffix is exactly a word of the set, so
the edit can change a row only where a served `u` ends `(Inteiro)`; the
pinned EHCVM size sets (`test_ehcvm_7day.SIZES`) list `Inteiro` for
Guinea-Bissau alone.  (The commit message's "`Inteiro` occurs in no other
country's config" is true but is not the evidence: Guinea-Bissau's own label is
not in config either; it comes from the raw value labels.)  Cost as the issue states: 75 / 503 / 0 / 3,
identical to the `food_kg_factors` no-op control.  Mutant (drop the word)
caught by `test_the_vocabulary_is_the_delivered_sizes`.

### #1965 (no code)

`c020fccc4` (on development) fixed the issue's 7 Burkina Faso 2021-22 rows with
a wave-level `LastPurchaseUnitCode` formatter, measured cold: +66,585 FCFA
cross-section, +8,625 panel, 7 rows, nothing else; pinned by
`tests/test_issue1965_burkina_unit_spelling.py`.  The issue's remaining ask,
"measure the served change in every EHCVM country", is answered here from
the raw files (step `triv-census`, all 17 EHCVM `s07b` files, 8 countries, before
any wave formatter): folding a space between a digit and a letter in
`_unit_key` gains matches only in Burkina 2021-22 (cross-section 6, panel 1),
loses none anywhere, and folds no two labels of one variable together.  A
cross-variable label census (`triv-census-cross`) finds same-code spelling
pairs of this kind only in Burkina 2021-22.  Dropping ALL whitespace instead
would be wrong: it folds Benin 2021-22 `sac 2 5 kg` onto `sac 25 kg` and Côte
d'Ivoire 2018-19 `sac 4 5 kg` onto `sac 45 kg` (2.5 kg and 4.5 kg sacks onto
25 kg and 45 kg ones).  So a `_unit_key` change today serves nothing new and
costs eight countries' hashes (`c020fccc4` measured 180 / 360).  Recommend
closing with no code.

### #2163 (verify only)

`9ee9091d1` (on development; parent `791cb00b2`, which differs from
`256224438` only by a ledger file) does both fixes the ruling asks: a 2018-19
`LastPurchaseUnitCode` formatter (`paquet (250 g)` -> `paquet`, code 129 only)
and the 2021-22 `u` cell `129. paquet (250 g)` -> `Paquet`.  Cold, private
roots, `256224438` against `9ee9091d1` (steps `triv-sen-a` / `triv-sen-b`):

| figure | issue / CONTENTS | measured |
|---|---|---|
| `food_acquired` rows | 436,515 | 436,515 both |
| `Expenditure` NA -> value | 5,790 rows, +4,846,122.38 FCFA | 5,790, +4,846,122.38; 0 rows of `Quantity`, `Quantity_kg`, `Derivation` differ; index identical after renaming `Paquet (250 g)` |
| 2021-22 relabel | 5,954 rows | 5,954 (`Paquet (250 g)*` -> `Paquet*`; none in 2018-19) |
| `food_expenditures` 2018-19 | 149,432 -> 155,222 rows; 147,339,570.63 -> 152,185,693.01 | same |
| `food_expenditures` 2021-22 | 170,202; 182,628,296.39 | same, unchanged |
| `food_prices` | 2018-19 149,432 -> 155,222; 2021-22 170,321 | same (also `units='unitvalue'`) |
| `units='iu'` code 129, 2021-22 | 9,070.3 -> 3,185.0 kg | 2021-22 iu kilograms 355,933.9 -> 350,048.0 (-5,885.9; the code-129 drop is -5,885.3, the rest is other rows' factors); rows 431,563 -> 431,596 (+33, 2018-19) |
| default `food_quantities` | 436,266 rows | 436,266 both; kg 2018-19 399,822.6 -> 399,883.3, 2021-22 381,486.9 -> 381,486.0; `none` 86 -> 53, `item_unit` 726 -> 752, `unit` 474 -> 485, `metric` 97,412 -> 97,408 |
| other tables | 18 frame-equal (ledger `2163-senegal-paquet.md`) | `community_prices` 126,624, `crop_production` 8,416, `plot_inputs` 19,284, `livestock` 9,404: frame-equal, attrs included (steps `triv-sen-a-o` / `triv-sen-b-o`; the tables that carry a `u` the country table could reach) |
| hashes | Senegal only: 22 / 22 table, 44 / 44 wave (22 / 547, 44 / 2,280, btf 0 / 44, fwimp 0 / 186) | not re-probed: `9ee9091d1` touches only Senegal files (two in 2018-19 `_/`, the country `categorical_mapping.org`) |

Recommend closing.

## §6 Open questions for the human

1. **CLAUDE.md / AGENTS.md line 804** (the #1454 sentence, above): done,
   committed as `44856472d` on the maintainer's own approval (0 hashes).  It
   conflicts textually with `sweep/framework-20261220` (GH #2089, tip
   `e87340a2c`) on that one line; `patches/1454-agents-on-framework-20261220.patch`
   is the resolution, and it applies cleanly to that tip's `AGENTS.md`.
2. **#1726's cost is the release's to accept.**  It serves nothing new today
   and re-warms Ethiopia, GhanaLSS and Uganda cold (75 / 503 / 0 / 3).  It
   should merge only with a release that re-warms those three anyway; if the
   release does not, hold or revert `181108d43` alone.
3. **#1965: a decision, not a closed item.**  The maintainer approved a
   `_unit_key` change (collapse a space between a digit and a letter); I made
   none, and ask to close with no code instead.  Reason: `c020fccc4` already
   serves the issue's 7 rows, and my raw-file census of all 17 EHCVM `s07b`
   files finds no other row the fold would gain, so the change would serve 0
   new rows today and re-warm eight EHCVM countries (180 / 360 hashes,
   `c020fccc4`'s measurement).  Its only value is insurance against a future
   release spelling one code two ways, which the per-wave formatter pattern
   handles where it occurs.  If you still want the fold, it is one line plus a
   test, and it belongs with a release that re-warms the EHCVM countries.
4. **The mwe-followup residual** (drafted in `.coder/ledger/mwe-followup-20261220.md`
   §6): item 4 is done here; file the residual with items 1-3 only.

## Draft PR body

> **Fast-track batch, 2026-12-21: one commit per issue (revert any alone).**
>
> - Resolves #740 -- `b19d9b3f4`, `0aa4dd426`, `2029027a3`: Pakistan `cluster_features` test: xfail removed; no grain report on a fresh read; `sample()` agrees on the 300 clusters.  The audit is dated to GH #323 site 2 (review N1).  Cold, private root: 10 passed.  0 hashes.
> - Addresses #1454 -- `1c164aced`, `44856472d`: `GhanaLSS/_/no_kg_factor.yml` now says the ladder sees the served `u` (the stale-prose item's leftover; `u.org` was fixed in PR #1647), and so does the maintainer-approved `AGENTS.md` (`CLAUDE.md`) line 804, which called both files stale.  The four residuals in the title remain open.  0 hashes.
> - Resolves #1122 -- `9fffefef5`, `0b3836c30`, `7289a35e3`, `0748a747d`: the three stale `plot_labor` registration comments (GhanaLSS 1987-88 and 1988-89 docstrings, GhanaSPS `data_scheme.yml`).  Also the same docstrings' first line, which said there was no plot level (`plot_id='Farm-level'`), and no claim that a canonical `Columns` entry is absent (`sweep/labor-gate-20261220`, now merged, adds one).  Review round 1: the docstrings' false sentence about EHCVM `plot_inputs` is deleted (F1), and `GhanaLSS/_/data_scheme.yml` / `CONTENTS.org` now say the Q46 exchange rows carry `Farm-level` on `stage` and `worker`, as the scripts write (N2).  Served frames equal.  35 table / 44 wave hashes (GhanaLSS, GhanaSPS).
> - Follow-up to #2078 (closed) -- `c1fde8b2e`: Malawi IHS4 / IHS5 FIES helpers: the comment states the real rule, and `FiesCodeError` quotes the value as read.  Item 4 of the residual drafted from the PR #2199 review.  `food_security` frame-equal.  26 table / 52 wave hashes (Malawi).
> - Resolves #1726 -- `181108d43`: `Inteiro` in `_UNIT_SIZE_WORDS`; test exception removed.  Guinea-Bissau food tables frame-equal (28 served `Carcaça (Inteiro)` rows, same kilograms).  75 table / 503 wave / 3 framework hashes (Ethiopia, GhanaLSS, Uganda), as the issue says.
>
> The `AGENTS.md` line-804 fix is committed (`44856472d`, 0 hashes).  It conflicts textually with `sweep/framework-20261220` on that one line; the resolution, `scripts-triv/patches/1454-agents-on-framework-20261220.patch`, applies cleanly to that branch's tip `e87340a2c`.
>
> Not in this PR: #2122 (in PR #2206), #2162 (PR #2213), #2163 (resolved by PR #2164; close comment drafted), #1965 (its 7 rows resolved by `c020fccc4`; closing it with no `_unit_key` change is a decision for the maintainer, ledger §6).
>
> **Served:** nothing moves.  Cold builds in private roots, base `b19d9b3f4` against each edit: GhanaLSS and GhanaSPS `plot_labor`, Malawi `food_security`, Guinea-Bissau `food_acquired` / `food_quantities(units='kgs')` / `food_prices()` / `food_expenditures()` all frame-equal, attrs included.  Again at head `2029027a3`: GhanaLSS `plot_labor` (6,042 rows) frame-equal to base, attrs included.
>
> **Cache (559 / 2,345 / 45 / 38 probed, head `2029027a3` against base `2772e8a67`):** batch 114 / 555 / 0 / 3 -- Ethiopia, GhanaLSS, GhanaSPS, Malawi, Uganda; class 1 moves 0, `44856472d` moves 0, and the review round moves only GhanaLSS's 22 / 44, already in the set.  Positive control, a no-op in `food_kg_factors`: 75 / 503 / 0 / 3.  Every moved hash is a re-warm the release pays anyway.
>
> **Tests:** at `0b3836c30`, cold in a private root, the touched and neighbouring files with their real-data tiers: 577 passed, 4 skipped, 0 failed; the Pakistan file alone 10 passed cold and warm.  At head `2029027a3`, cold: `test_api_discoverability`, `test_feature_canonical_index`, `test_ghanasps_plot_labor`, `test_pakistan_cluster_features`, `test_build_transform_hash`: 179 passed, 3 skipped (the warm-cache-gated Feature assembly checks), 0 failed; `scripts/api_surface_audit.py` rc 0, `--strict` rc 0.  No dedicated GhanaLSS labour test exists; the cold frame-equal build is the check on those scripts.  Mutants caught: FIES message (both waves), `Inteiro` removed, a Pakistan cluster with conflicting `Rural`, swapped province labels.
>
> **Merge-tree (head `2029027a3`):** clean against GitHub development `5b50bfdea` (it includes PR #2206 and PR #2200).  Against `sweep/*`: conflicts only with `sweep/framework-20261220` (the `AGENTS.md` line above), and with `sweep/followups-20261219` and `sweep/review-followups-20261219`, which conflict with base `2772e8a67` and with development itself on the same five files.
>
> Ledger: `.coder/ledger/sweep-trivial-20261221.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

## Draft close comments

**#1965** (posted and closed 2026-12-21, as drafted)

> Resolved on development by `c020fccc4` (issue 1965): a Burkina Faso 2021-22 `LastPurchaseUnitCode` formatter puts `s07bq07b` on `s07bq03b`'s spelling, so the 7 purchases are valued (+66,585 FCFA cross-section, +8,625 panel; nothing else moved -- that commit's own cold measurement), pinned by `tests/test_issue1965_burkina_unit_spelling.py`.
>
> The other ask, "measure the served change in every EHCVM country": all 17 EHCVM `s07b` files (Benin, Burkina Faso, Côte d'Ivoire, Guinea-Bissau, Mali, Niger, Senegal, Togo), read raw, before any wave formatter.  Folding a space between a digit and a letter in `_unit_key` gains matches only in Burkina 2021-22 (cross-section 6, panel 1) -- exactly the rows `c020fccc4` already serves -- loses none, and folds no two labels of one variable together.  Dropping all whitespace would be wrong: it folds Benin 2021-22 `sac 2 5 kg` onto `sac 25 kg` and Côte d'Ivoire 2018-19 `sac 4 5 kg` onto `sac 45 kg`.  A `_unit_key` change would serve nothing new and re-warm eight countries (180 table / 360 wave hashes, measured in `c020fccc4`), so none is made.  Measured 2026-12-21, fast-track batch (`.coder/ledger/sweep-trivial-20261221.md`).  Closing.

**#2163** (posted and closed 2026-12-21, as drafted)

> Done in PR #2164: `9ee9091d1` (the 2018-19 `LastPurchaseUnitCode` formatter reads code 129's `paquet (250 g)` on `s07bq03b`'s `paquet`, and the 2021-22 `u` table serves `129. paquet (250 g)` as `Paquet`), with the tests in `b3d3c4d1f` (`tests/test_issue2163_senegal_paquet.py`), the `Senegal/_/CONTENTS.org` entry in `73ccffd1f`, and review round 1 in `688b84678`.  Re-measured cold in private roots, `256224438` against `9ee9091d1` (the fix and its parent; not today's development):
> - `food_acquired` 436,515 rows both sides; `Expenditure` NA -> value on 5,790 2018-19 purchases, +4,846,122.38 FCFA; no other column differs; the 5,954 2021-22 rows are relabelled 1:1.
> - `food_expenditures` 2018-19 149,432 -> 155,222 rows, 147,339,570.63 -> 152,185,693.01 FCFA; 2021-22 unchanged (170,202; 182,628,296.39).  `food_prices` 2018-19 149,432 -> 155,222, 2021-22 170,321.
> - `units='iu'` 2021-22 kilograms 355,933.9 -> 350,048.0, -5,885.9 (the PR ledger puts code 129 at 9,070.3 -> 3,185.0, -5,885.3; I measured the wave total, not the code-129 rows); default `food_quantities` 436,266 rows both sides, 33 rows move from no factor to a factor.
> - Rebuilt and frame-equal: `community_prices`, `crop_production`, `plot_inputs`, `livestock` (4 of the 18 the PR's ledger lists).
> - Hashes not re-probed: the PR's ledger has Senegal only (22 / 22 table, 44 / 44 wave), and `9ee9091d1` touches three files, all Senegal's.
>
> Every food figure the issue asks for, as `Senegal/_/CONTENTS.org`'s 2026-12-18 entry states it, matches the rebuild.  The other two code-equal pairs (`Bouteilles`, `paquet (1 kg)`) stay undecided, as ruled.  Closing.

**#2122**: no comment from this batch; it closes with PR #2206 (`bf79a0b28`).

## Semantic check against other branches

`git grep` on `ehcvm-b`, `mwe-followup`, `framework-g123`, `labor-gate` and
`uganda-rulings` for `Inteiro`, `SIZES_NOT_YET_IN_THE_VOCABULARY`, `FIES
answer` and `_fies_code`: every hit is base content those branches do not
change.  Over every `origin/sweep/*` branch, the only ADDED line matching any
of them is mwe-followup's `test_fies_code_error_subclasses_exception_directly`
(a substring match; it asserts the class's bases, unaffected here).  No branch
pins the old behaviour.

## Tests (node, private root, BLAS pinned, `-n 2 --dist=loadfile`)

Step `triv-hash`, all patches applied on `b19d9b3f4`: `test_food_kg_size_pool`,
`test_gh2078_malawi_fies_codes`, `test_gh2077_fies_wave`,
`test_build_transform_hash`, `test_ghanasps_plot_labor`,
`test_gh1042_missing_unit_spellings`, `test_ehcvm_7day`: 412 passed, 4
skipped, 0 failed.  Mutants (step `triv-hash`, `mutants.txt`): FIES 2016-17
and 2019-20 (pass the float) both caught by
`test_the_error_quotes_the_value_as_read`; `Inteiro` removed caught by
`test_the_vocabulary_is_the_delivered_sizes`.  #740: step `triv-740` (above).
`git diff --check 2772e8a67 HEAD` clean.

**At the committed head `0b3836c30`** (step `triv-head`, cold private root,
`-n 3 --dist=loadfile`, real-data tiers included): the same seven files plus
`tests/test_pakistan_cluster_features.py`: 577 passed, 4 skipped, 0 failed
(18 min 47 s).  Head probe against base: 114 / 555 / 0 / 3, as above; against
`181108d43` only GhanaLSS's 22 / 44 move again (the follow-up's two files).

**At head `2029027a3`, after review round 1** (step `triv-r1`, cold private
root, `-n 3 --dist=loadfile`): `test_api_discoverability`,
`test_feature_canonical_index`, `test_ghanasps_plot_labor`,
`test_pakistan_cluster_features`, `test_build_transform_hash`: 179 passed, 3
skipped, 0 failed (5 min 12 s).  The 3 skips (cold rerun with `-rs`, step
`triv-r1s`, same counts) are all `test_feature_canonical_index.py:890`, which
needs at least three warm caches of `crop_production`, `plot_labor` and
`plot_inputs` respectively; a cold root has none.  **No dedicated GhanaLSS
labour test exists**, on this branch or on development `5b50bfdea`: a
recursive `git grep` for `Y09D3B`, `CREXLABD` or `GhanaLSS` together with
`plot_labor` finds only `test_feature_canonical_index` (GhanaLSS's entry in
`LABOR_SHAPES` is a declared index shape; it builds nothing),
`test_gh866_stale_country_parquet_not_laundered` (GhanaLSS `nutrition`) and,
on development only, `test_derivations` (no line names both).  What exercises
the two scripts is the cold build: GhanaLSS `plot_labor` 6,042 rows,
frame-equal to base with attrs.  N2 completeness: a repo-wide `git grep` for
`stage='unspecified'`, `worker='all'`, the old heading and `Q46` finds no
other stale mention; `lsms_library/data_info.yml:348` and
`GhanaLSS/_/CONTENTS.org:5442` already say `Farm-level`, and nothing linked
to the old heading.  `ca35289b5` changed both waves' scripts (1988-89 too:
`'unspecified'`/`'all'` -> `FARM_LEVEL`).  `git diff --check 2772e8a67 HEAD`
clean.
`scripts/api_surface_audit.py` rc 0, `--strict` rc 0.  Probes: head against
base 114 / 555 / 0 / 3 (unchanged); head against `0b3836c30` 22 / 44 / 0 / 0,
GhanaLSS only; `44856472d` against `0b3836c30` 0 / 0 / 0 / 0.

## Merge-tree (`git merge-tree --write-tree`, read-only)

Against all 60 local and `origin/` `sweep/*` refs at `181108d43` (and again
at `7f38f957a`): clean,
except `sweep/followups-20261219` and `sweep/review-followups-20261219`
(local and origin), which conflict on `AGENTS.md`, two metrology docs,
`Uganda/_/CONTENTS.org` and `tests/test_metrology_reader.py`, none touched
here; both conflict with base `2772e8a67` itself.  Clean in particular against
`sweep/mwe-followup-20261220` (Malawi `mapping.py`, the FIES test file),
`sweep/framework-g123-20261220`, `sweep/uganda-rulings-20261220` and
`sweep/input-partial-20261220` (`transformations.py`), and
`sweep/ehcvm-b-20261220` (Guinea-Bissau CONTENTS).  The uncommitted
`AGENTS.md` patch would add one conflict, with `sweep/framework-20261220`
(see #1454); `AGENTS.md` would then also be a file the two old branches
conflict on, though their hunks are elsewhere in it (neither touches line 804).

**At head `2029027a3`** (with `44856472d` committed): clean against GitHub
development `5b50bfdea` (the local `github/development` ref, not fetched by
me; it contains `3180b91e9`, PR #2206, and `5b50bfdea`, PR #2200
labor-gate).  Against every local and `origin/` `sweep/*` ref: conflicts with
`sweep/framework-20261220` (tip `e87340a2c`), one hunk, `AGENTS.md` line 804
(the resolution patch applies cleanly to that tip; `docs/guide/country.md`
auto-merges); and with the two old 12-19 branches on the same five files as
before, which conflict identically with `2772e8a67` and with `5b50bfdea`
alone.  Nothing else.
