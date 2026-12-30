# Prior-Art Ledger — GH #1738 (`Benin` unlinked `2021-22` pre-loaded panel rosters)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Strictly aggregate audit findings only; zero individual household identifiers
> and zero production panel-ID mutations.

**Search tier used:** ripgrep + git (floor); `Benin/_/CONTENTS.org`,
`Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `Benin/2021-22/_/mapping.py`,
`tests/test_benin_panel_ids.py`, and `.claude/skills/add-feature/panel-ids/SKILL.md`
inspected directly.

## §1 Task, restated
Audit the `8,032` `Benin` `2021-22` (`EHCVM-2`) households against `Benin`
`2018-19` (`EHCVM-1`) across the five `PanelHH` × `(grappe, menage)`
key-recurrence partition groups left by GH #1705, quantifying demographic and
pre-loaded-roster (`s01q00aa`) link quality for the three unlinked candidate
groups — Group A (`116` recurring `Non panel`), Group B (`96` new-key
`Non panel` carrying pre-loaded members), and Group C (`11` `Panel` with no
`2018-19` key) — plus `panel_weight` / `poids` availability and single-pass
`id_walk` collision hazards, without mutating `Benin/_/panel_ids.py`,
`panel_ids.json`, `updated_ids.json`, or any served `Benin` table (`0` cache
hashes moved).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `get_dataframe`, `format_id` | `lsms_library/local_tools.py` | Sanctioned L1/DVC file reader and zero-padded composite ID formatter (per `STANDING.md §2`) | yes | reuse |
| `countries_root` | `lsms_library/paths.py` | Config-tree root honoring `LSMS_COUNTRIES_ROOT` (per `STANDING.md §4`) | yes | reuse |
| `Benin/_/panel_ids.py` (`link`, `all_preloaded_left`, `check_single_pass`, `EXPECTED`) | `lsms_library/countries/Benin/_/panel_ids.py:114-260` | Committed GH #1705 crosswalk builder (`6,815` links, `63` `all-preloaded-left-not-linked` exception) and single-pass safety guards | `tests/test_benin_panel_ids.py` | reuse rules/definitions (do not mutate) |
| `Benin/_/benin.py:i` & `Benin/2021-22/_/mapping.py:i` | `lsms_library/countries/Benin/_/benin.py:6`, `2021-22/_/mapping.py:66` | Bare `2018-19` composite key `<grappe><menage:03d>` and `E2_`-prefixed `2021-22` household ID | `tests/test_benin_panel_ids.py` | reuse exact key format |
| `Benin/2021-22/_/mapping.py:sample` | `lsms_library/countries/Benin/2021-22/_/mapping.py:39` | Serves `poids` as `panel_weight` on the `6,815` linked households and `NA` on the `1,217` unlinked households | `tests/test_benin_panel_ids.py` | audit read-only (do not mutate) |
| `_BUILD_TRANSFORMS`, `Country._table_cache_hash`, `Wave._input_hash` | `lsms_library/_build_registry.py`, `lsms_library/country.py:2531,7026` | Build closure and content-hash cache invalidation gates | cache & closure tests | reuse for `0`-hash-movement verification |
| `_benin_unlinked_panel_rosters_audit.py` | `lsms_library/_benin_unlinked_panel_rosters_audit.py` | Read-only GH #1738 partitioner, demographic/pre-loaded-roster scorer, same-grappe candidate matcher, collision/single-pass checker, and weight auditor | `tests/test_gh1738_benin_unlinked_panel_rosters.py` | new (read-only, unimported by builders) |

## §3 Definitions & conventions in force
- **Committed Benin panel rule (GH #1705)**: `Benin/_/CONTENTS.org` ("2026-11-13 -- Benin is a panel country (GH #1705)", lines 1428–1615), `Benin/_/panel_ids.py:11-37`, and `Benin/_/derivations.yml` (`Benin::panel_ids::all-preloaded-left-not-linked`). A `2021-22` household links to the same `(grappe, menage)` `2018-19` household iff `PanelHH == 'Panel'`, the key exists in `2018-19`, and `s01_me_ben2021.dta` does not record its entire pre-loaded roster (`s01q00aa` answered) as `2` (`Non`).
- **Raw demographic age (never `ehcvm_individu.age`)**: `Benin/_/CONTENTS.org` ("2021-22 wired", lines 905–910; "Verification, on the raw files", lines 1495–1500). UEMOA back-filled `ehcvm_individu.age` from `2018-19` on `3,662` panel members; link-quality checks MUST use raw questionnaire answers (`s01q04a`, else interview year from `s00q23a` minus `s01q03c`).
- **`panel_weight` convention (GH #1705)**: `Benin/_/CONTENTS.org` (lines 919–921, 1515–1528) and `Benin/2021-22/_/mapping.py:39-53`. No longitudinal weight is shipped; `poids` (`ehcvm_ponderations_ben2021.dta`) equals `ehcvm_welfare.hhweight` on all `8,032` households, takes one value per `(grappe, PanelHH)` cell, and is served as `panel_weight` on the `6,815` linked households only (`NA` on the `1,217` unlinked).
- **Single-pass `id_walk` safety**: `CLAUDE.md` ("Panel ID Transitive Chains"), `Benin/_/panel_ids.py:181-198`, and `.claude/skills/add-feature/panel-ids/SKILL.md`. A crosswalk must be injective (no duplicate targets, no collision with existing links), have no transitive chain (`key == target`), and no rename onto an occupied raw `2021-22` ID. `panel_ids.py:check_single_pass` additionally enforces same-key identity (`cur == 'E2_' + prev`).
- **Sanctioned IO & cache isolation**: per `STANDING.md §4`, read only via `get_dataframe` and `countries_root()`; a diagnostic module outside the build closure moves `0` cache hashes.

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` apply.
- **No name fields in microdata**: `s01_me_ben2018.dta` and `s01_me_ben2021.dta` ship zero member-name columns (anonymized release); link-quality verification rests on member numbers (`membres__id` vs `s01q00a`), `s01q00aa` pre-load flags, sex (`s01q01`), relationship to head (`s01q02`), birth year (`s01q03c`), and raw age (`s01q04a` / `int_year - s01q03c`).
- **No production panel-ID change under #1738**: linking any unlinked group requires a maintainer Tier-C ruling and a separate roster-linkage PR, because it changes canonical household IDs across all Benin tables and alters `panel_weight` composition.
- **Within-grappe `(grappe, PanelHH)` weight stratification**: in all `337` of `337` grappes containing both `Panel` and `Non panel` households, `Non panel` households carry a distinct `poids` (`median Non panel / Panel = 2.183`, p10 `1.339`, p90 `3.400`), so linking `Non panel` households would mix `~2.2x` refresh weights into `panel_weight` unless `panel_weight` treatment is ruled separately.
- **Privacy / non-leakage**: tracked ledgers, modules, and tests emit aggregate counts and match rates only — never real `(grappe, menage)` / `hhid` identifiers.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Raw Stata file reads | reuse `get_dataframe` + `countries_root` | `STANDING.md §4` sanctioned IO |
| Bare & `E2_` household key formatting | reuse `local_tools.format_id` | Exact match to `Benin/_/benin.py:i` and `2021-22/_/mapping.py:i` without importing country scripts into top-level `lsms_library` |
| Benin 5-way partition & `all_preloaded_left` logic | reuse definition from `Benin/_/panel_ids.py` in pure audit helpers | Keeps audit module offline-testable and completely uncoupled from build/country paths |
| Demographic scorer, same-grappe candidate matcher, collision/single-pass auditor, weight divergence check | new (`lsms_library/_benin_unlinked_panel_rosters_audit.py`) | No existing library helper audits unlinked `PanelHH` partitions or same-grappe renumbered/split-off candidate collisions; read-only and unimported by builders |

## §6 Open questions for the human (Tier-C maintainer rulings for GH #1738)
1. **Option 0 — Keep `PanelHH` rule unchanged (`6,815` links) and close `#1738` as audited/documented** *(lowest risk, zero hash movement)*: keeps alignment with BID §7.1 ("only households marked as panel in the 'PanelHH' variable will have valid values for merging") and preserves homogeneous `Panel`-stratum `poids` inside `panel_weight`.
2. **Option 1 — Add a registered same-key roster-linkage rule for Group A (`116` recurring `Non panel`) only** *(narrowest expansion; `same_key_only = True`, `single_pass_safe = True`)*:
   - Strict tier (`45` high-confidence continuations: `still_sex = 99.2%`, `still_sex_age_+1..+5 = 82.8%`, `head_sex = 95.6%`) or broader tier (`66` high + moderate continuations: `still_sex = 98.9%`), explicitly excluding the `20` no-preload replacements, `1` `all_preloaded_left`, `3` cross-wired `preload_pid_exceeds_own_key`, and `26` weak/zero-sex-age-match households.
   - **Blocks on**: a weight ruling for `panel_weight` on linked `Non panel` households (their `poids` is `2.18x` the same-grappe `Panel` weight on median across all `337` mixed grappes: serve `poids` with disclosure, or leave `panel_weight` NA on `Non panel` links?).
3. **Option 2 — Also admit cross-key renumbered continuations from Group B (`96` new-key `Non panel` with pre-load)**:
   - Under the strict 1-to-1 rule (`pre_exact_set`, `>= 2` sex+age `+1..+5` & birth-year `±1`, `>= 50%` sex+age rate, `>= 90%` sex rate), **`29`** of `96` match an `absent_in_2021` `2018-19` household 1-to-1 (`still_sex = 99.5%`, `still_sex_age_+1..+5 = 84.7%`, `0` collisions with `6,815`, `0` multi-claim collisions, wrong-grappe false-positive control = `1` = `1.0%`). Relaxing to `probable_match` (`+11` -> `40`) introduces `1` intra-Group-B multi-claim target collision and `1` overlap with Group A (`single_pass_safe = False`), with wrong-grappe control rising to `10`.
   - **Blocks on**: relaxing `panel_ids.py:check_single_pass`'s `cur == PREFIX + prev` invariant to allow audited cross-key links, accepting a `~1%` probabilistic false-positive rate (vs deterministic `PanelHH` + same-key), and the same `panel_weight` ruling as Option 1.
4. **Group C (`11` `PanelHH = Panel` with no `2018-19` key) — Do NOT link**: `11/11` answer `s00q07d = Non`, `8/11` sit in grappes with `0` absent `2018-19` households, `0/11` have any sex+age match to an absent `2018-19` household, and the sole multi-member demographic match (`1` of `11`) collides with an already-linked `6,815` household (injective collision).

---
### Phase 3 — verification
- `lsms_library._benin_unlinked_panel_rosters_audit.partition_2021_households` — OK (anchored on §2, §3): reproduces exact `Benin/_/panel_ids.py` `PanelHH` + `all_preloaded_left` partition (`6,815 / 63 / 11 / 116 / 1,027 (96 + 931) = 8,032`) without mutating any production crosswalk.
- `lsms_library._benin_unlinked_panel_rosters_audit.prepare_roster_members` & `score_household_pair` — OK (anchored on §3, §4): uses raw `s01q04a` / `int_year - s01q03c` and raw `s01q03c`, never `ehcvm_individu.age`, and reads only via `get_dataframe` + `countries_root`.
- `lsms_library._benin_unlinked_panel_rosters_audit.classify_recurring_nonpanel` & `match_same_grappe_candidates` — OK (anchored on §3, §4): stratifies Group A (`45 / 21 / 26 / 3 / 1 / 20`), Group B (`29` strict 1-to-1 absent-origin renumberings vs `1` wrong-grappe control, `11` probable with `1` duplicate target, `21` weak, `19` unmatched, `16` all-left), and Group C (`0` absent-origin matches, `1` multi-member collision with `6,815`).
- `lsms_library._benin_unlinked_panel_rosters_audit.check_candidate_links_single_pass` — OK (anchored on §3): verifies injective uniqueness, no chains, no rename-onto-occupied, and `same_key_only` invariant matching `Benin/_/panel_ids.py:check_single_pass`.
- `lsms_library._benin_unlinked_panel_rosters_audit.summarize_weight_availability` — OK (anchored on §3, §4): confirms `0` raw `panel_weight` columns, `poids == hhweight` on all `8,032`, and `337/337` mixed-grappe Panel vs Non-panel `poids` divergence (median ratio `2.183`).
- Build-closure & cache-hash isolation — OK (anchored on §2, §3): unimported by any other `lsms_library` module and unreachable from `_BUILD_TRANSFORMS`, moving `0` cache hashes.
