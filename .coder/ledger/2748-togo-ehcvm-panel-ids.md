# Prior-Art Ledger — GH #2748: Togo EHCVM Panel IDs (`2018` -> `2021-22`)

**Original author base** — `fc42f3ab42851008a7b9e00e21a46bbed68584b4`
**Publication base** — `479078593`. Only the household linkage diagnostic from #2751 accompanies the Togo changes.
**Togo review base** — `d0fbb6b7a40bf0a9e08110bbdeb253d35cb16f83` (includes the #2817 test helper). The review covers the Togo generator, evidence and tests. Keep both maps, sampling, diagnostic code and scientific decisions fixed.
**Search tier used** — Git history and ripgrep across country hooks, diagnostics and tests. This worktree has no GitNexus index.
**Standing baseline:** `.coder/ledger/STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`
**Country documentation for the original implementation** (Togo re-read in full for this review)
- `lsms_library/countries/Togo/_/CONTENTS.org` (lines 945–975 *"Ids: no link is served, and the ids cannot meet"*, `2018/Data1/` vs `2021-22/Data/`, `#1697` `E2_` prefix, `panel` vs `PanelHH` vs `s00q07d` vs `s00q07f1/f2` measurement)
- `lsms_library/countries/Benin/_/CONTENTS.org` (lines 1428–1615 *"2026-11-13 -- Benin is a panel country (GH #1705)"*, lines 1620–1720 *"2026-12-30 -- Audit of unlinked 2021-22 pre-loaded panel rosters (GH #1738)"*)
- `lsms_library/countries/Senegal/_/CONTENTS.org` (lines 2065–2270 *"sample limits the 2021-22 panel proxy to linked households"* and GH `#2425`)

---

## §1 Scope & empirical audit summary

Wire Togo's Design-A committed household panel crosswalk (`_/panel_ids.py`, `_/panel_ids.json`, `_/updated_ids.json`, `_/Makefile`, `_/data_scheme.yml`, `_/derivations.yml`, `_/sampling.yml`, `2021-22/_/mapping.py`) across `2018` (`2018/Data1/s00_me_tgo2018.dta`, `6,171` HH) and `2021-22` (`2021-22/Data/s00_me_tgo2021.dta`, `6,462` HH).

The maintainer authorized a Design A panel with #2425 roster verification on
2026-12-31 UTC. We selected the weights-file flag plus a recurring key after
comparing the cover, weights and raw s01 rosters. The ruling did not specify
which flag should govern disagreement cases.

- `s01q00aa` has no answers on 28,815 records. The data cannot establish
  departures or support Benin's all-preloaded-left exception.
- The cover flags 4,377 households. Of those, 4,366 recur, comprising 3,935
  links and 431 exclusions. The weights file adds 109 recurring households
  with a negative cover flag. The prior-interview count is 3,938.
- The explicit 2018 fields are blank throughout vague 1. Of 1,941 complete
  pairs in vague 2, 55 differ from the current key. Some targets appear in
  both groups. Every explicit target has a baseline roster, but some current
  numbers have none. An absent comparison cannot establish a tie. The
  proposed destinations yield 29 matches among 215 eligible members. For
  the weights-panel subset the current numbers yield 77 among 160. These
  are different populations. Neither pointer nor score determines a link.
- All 1,054 `(grappe, panel)` groups have one `poids`. Grouping by
  `(grappe, PanelHH)` mixes weights in 359 groups across 323 clusters.
  The 3,935 with both flags average 249.3, the other 109 links 235.4.
  Raw means for all 4,044 links and 2,418 unlinked households are 249.0
  and 360.3 respectively. The 431 excluded cover-only households average 345.2.
- Use #2425's maximum one-to-one count per household at equal sex and at most
  one year of birth difference, summed over the pairs. Divide by all eligible
  follow-up members with sex and usable birth year through 2019. The original
  53.4% and 12.4% lacked reproducible denominators. We now measure 9,552
  matches (52.3%) against 2,295 (12.6%) for 18,247 members on each side of
  the comparison. In cover order, NumPy `default_rng(2425)` draws one other
  2018 household per link from sorted alternatives in the same cluster.
  The independent two- and five-year checks below use these same pairs.
- Head sex agrees on 96.1% of links and 63.6% of controls. Requiring a head
  age increase of one to five years as well gives 58.2% and 7.1%. See
  `Togo/_/CONTENTS.org` under #2748 for the age fallback and group totals.
  The 431 exclusions show mixed continuity. A sensitivity check in #2425
  would add 117 under a strict demographic criterion. Their IDs stay separate.

The #2425 check compares members of the same sex within two birth years. Of 4,044 linked pairs, 452 have no such match, falling to 244 at five years. The heads match within five birth years on 2,994 links. For one alternative household per link from the same cluster, the corresponding counts are 2,062, 1,393 and 612. Age error and household turnover can produce disagreement even for a continuing household. The 4,366 pairs in #2425 count recurring cover flags.

## §2 Existing machinery (see `STANDING.md` §2 and §5)

| Component | Decision | Anchor / Justification |
|---|---|---|
| ID formatters (`2018` and `2021-22`) | **reuse** `togo.i` and `2021-22/_/mapping.py:i` through `_formatting_leaf.py:18,32` | Bind each callable to this config tree without changing the import path. Covered by the #2748 generator tests. |
| Crosswalk persistence & `id_walk` | **reuse** Design-A committed JSON (`panel_ids.json`, `updated_ids.json`) + `Country._finalize_result` / `id_walk` | `STANDING.md` §2/§4; `tests/test_panel_ids_persistence.py` (GH `#894`, `#914`) |
| `panel_weight` eligibility | **extend** `ehcvm.py:884–932` (`_panel_proxy_maps`, `sample_with_linked_proxy`) | Togo links to 2018. Mali, Niger and Senegal link to 2018–19. `tests/test_ehcvm_panel_proxies.py` tests private precedence and malformed maps. |
| Sample cache dependencies | **reuse** `country.py:2609,7124,9011,10789` | The wave hash follows the membership file. The country hash also follows the rename file. A reused Country reloads both before publishing. Covered by the same proxy tests. |
| Simulation keys | **reuse** `local_tools.py:5215` (`id_walk`) on raw Togo rows in `_ehcvm_togo_civ_nsu_audit.py:940` | `tests/test_gh1598_togo_civ_nsu_weights.py:335` expects all 219,735 unambiguous positions to join the served keys. |
| Country `_/Makefile` | **reuse** `Benin/_/Makefile` design verbatim, adding `nonfood_expenditures` (Togo's 7th wave-script table) | Preserves every `materialize: make` wave script while keeping `.PHONY: all panel-ids clean` and no JSON rule targets (GH `#914`) |
| Discrepancy disclosure | **reuse** `derivations.yml` `rows: 0` `panel_ids` registry pattern | Mirrors `Benin::panel_ids::all-preloaded-left-not-linked` and Senegal `#2425` |
| Failure reporting | **reuse** `tests/_held_checks.py:private_held_check` from #2817 | Per `2810-held-test-failures.md` §4, protect synchronous fixtures as well as each comparison, below pytest decorators. |
| Availability | **reuse** the missing-alternative rule in `_ehcvm_panel_link_audit.py:audit_togo_panel_linkability` | See `2425-ehcvm-panel-recovery.md` §§4–5. A missing roster has no match count. |
| IO & caching | **reuse** `get_dataframe`, `to_parquet`, `countries_root` | `STANDING.md` §4 |
| Member agreement | **reuse** `_ehcvm_panel_link_audit.extract_members_from_s01` and `max_bipartite_member_matches` from #2751 | Count one-to-one matches in the same 4,044 pairs and seeded controls as the independent #2425 household check. Only the tests use these comparisons. |

---

## §3 Definitions and conventions

See `STANDING.md` §3–4, `CLAUDE.md` under “sample() and Cluster Identity” and “Panel ID Transitive Chains”, and `lsms_library/data_info.yml` under `Columns.sample`. Togo's “2021-22 wired” entry in `_/CONTENTS.org:936–970` describes the raw prefix and disagreeing flags. The term “panel” here means a household link. Member numbers remain wave-specific. The `panel_weight` proxy is cross-sectional `poids` restricted to those links, normalized at read time.

## §4 Invariants

1. `updated_ids['2021-22']` is a strict 1-to-1 bijection from `4,044` `E2_`-prefixed `2021-22` IDs onto `4,044` bare `2018` IDs; `updated_ids['2018'] == {}`.
2. Single-pass `id_walk` safety (`_walk_partition`): `chained == frozenset()`, `raw_only == set(links)`, `walked_only == set(links.values())`, zero targets held by any `2021-22` raw ID.
3. `2021-22` `sample().panel_weight` is non-NA on the `4,044` linked households (homogeneous `panel == 1` `poids` stratum) and NA on all `2,418` unlinked households.
4. No Make target has `panel_ids.json` or `updated_ids.json` on the LHS; `make clean` does not delete committed JSON; every Togo wave-script table (`crop_production`, `livestock`, `nonfood_expenditures`, `people_last7days`, `plot_features`, `plot_inputs`, `plot_labor`) has an explicit pattern rule.
5. Both `PanelHH` vs `ehcvm_ponderations.panel` discrepancy groups (`431` excluded, `109` linked) are registered in `Togo/_/derivations.yml` (`rows: 0`) with live `function` and `inputs` callables and `contents:` pointing to `"2026-12-30 -- Togo is a panel country (GH #2748)"` in `Togo/_/CONTENTS.org` (with superseding notes added to the earlier `#552`/`#1697` sections).
6. Corpus reconciliation completed in-branch: `"Togo"` added to `DESIGN_A` in `tests/test_panel_ids_persistence.py` (docstring updated to thirteen panel countries), and `tests/test_togo_2021_wave.py` oracle reconciled on `_linked()` (`4,044` linked bare 2018 IDs vs `2,418` `E2_`-prefixed IDs, plus masked `panel_weight`), mirroring `tests/test_benin_2021_wave.py` (`GH #1705`).
7. Check positive integral household coordinates, including the two-digit
   household suffix, before formatting. Both covers and the weights file
   must have unique keys. The bare spelling must identify one pair across
   the union of the covers. Every rename must start on the follow-up cover.
8. Keep the eight declared fields on each local disclosure. Public evidence
   omits sparse outcomes and complementary cells, including head results
   split by the two linked cover groups. Failure output uses fixed labels.

## §5 Reuse decisions

Extend the shared proxy in §2 for the earlier wave label. Keep the raw key until the standard walk, including in the #1598 simulation. The discrepancy selectors already have the cover and weights inputs, so they need no roster read. The demographic check uses the #2425 definitions as independent test evidence only. A demographic match never changes membership.

The review of `1f26d34aa` found an accidental link in an invented strata
example. Use the same out-of-range cluster set in the #1575 and #1697
examples and in the #2748 disjointness test. Use booleans for comparisons on real sources.

A release-sized invented substitution passed the original partition and
walk despite changing a raw pair. Both discrepancy selectors silently
collapsed duplicate baselines. Extend the shared Togo validation and compare
tuples before naming them. Test formatter collisions separately from width.
Keep the actual formatting callables and approved flag, and project only the
required inputs. The country Python file is hashed for both waves, even
though the generator is offline. Compare all Togo names before and after.

Invented test failures exposed keys and ordinary fields under pytest
rewriting. Reuse the #2817 wrapper, test both exception chains and assertion
failures and retain exact checks on safe pooled outcomes. The frozen #2425
screen can reward equal extended relationship codes whose labels changed.
Keep the score and record this interpretation limit.

## §6 Open questions

The maintainer's #2748 ruling authorizes a Design-A Togo panel with roster verification. No further choice is needed for this rule.

### Original implementation verification (prior revisions)

- **OK (§2, §4)** — The generator produced byte-identical crosswalks in memory. Its checks reject fractional keys and codes. Both registry calls return exactly eight fields, one row for each of 431 and 109 households.
- **OK (§2–§5)** — With the shipped maps, sample and consumption share 4,044 households across rounds. The Togo proxy test removed a private link and restored it, checking the weights and keys for fresh and reused Country instances.
- **OK (§2, §5)** — The #1598 simulation matched all 219,735 unambiguous positions after the standard walk. The existing Togo inventory and kilogram checks passed.
- **OK (§2)** — The shared helper changed the 2021–22 mapping import fingerprints of Mali, Niger, Senegal and Togo. The other five 2021–22 mappings and the global build-transform fingerprint were unchanged.
- **OK (anchored on §2 and §5)** — Against `1f26d34aa`, the executable ASTs
  of both Togo modules and parsed wave YAML were identical. The sampling and
  derivation registries differ only in the panel note and two assumption
  descriptions. File hashing moved 25 of 25 Togo names at each wave and
  country level. All 25 table-specific transform hashes and the global
  transform hash stayed fixed.
- **OK (anchored on §4 and §5)** — The invented examples have zero household,
  cluster or crosswalk collisions. All seven checked tables matched the
  sample on wave, household and cluster. Overlap was 4,044 for roster and
  consumption, 3,976 for food acquisitions, 3,898 for food expenditures,
  2,530 for plots and crop production and 4,036 for nonfood expenditures.

### Original integration with the #2425 panel audit (prior revisions)

The #2425 diagnostic checks the live Country crosswalk. Its original test
requires an empty Togo mapping, which fails with the new 4,044 links.
Keep all roster, cover and permutation checks. Report the number of links
read by Country and compare it with the count from the weights file.
That integration changed the diagnostic and its test. This review leaves both alone.

### Phase 3 — Togo review verification

- **CONTRADICTION (§1, §2)** — The previous pointer split treated missing
  current-number rosters as ties. `_explicit_pairs` checks complete, integral,
  existing targets. `_pointer_tie` distinguishes an unavailable comparison
  from an observed tie, including a tie at zero. Independent one-to-one
  matching confirmed the two different denominators in §1. Togo's two
  `s01q02` dictionaries confirm the shift at codes 8–10. Equal raw codes
  can earn a bonus in the frozen screen. No score enters the crosswalk.
- **OK (§2, §4, §5)** — `_integer` and `_pair` validate the raw keys.
  `_id_2018` and `_id_2021_22` pass exact integers to the existing formatters.
  `_validated_households` rejects ambiguous spellings for both selectors
  and `link`, which uses tuple membership. `check_single_pass` checks
  both domains. A full-size invented release exercised `main` under Python
  optimization, including an alias and a partition change rejected before
  any write. Real projected `_sources` and independently reordered inputs
  reproduced both committed byte streams in memory.
- **OK (§2–§5)** — `_inputs_for_keys` matched both independent joins on all
  eight fields. The Wave, Country and Feature checks reproduced weights,
  strata, proxy coverage and the 4,044 targets. All seven longitudinal
  tables agreed with the sample on wave, household and cluster. The private
  replacement and restoration check used invented maps and frames only.
- **OK (§2, §4, §5)** — `_committed`, `_assert_same_links`, the two fixtures,
  `_linked_and_control_keys`, the held checks, the wave oracle and the proxy
  tests now use protected entry points and precomputed comparisons.
  `_same_weights` and `_same_sample` avoid displaying pandas operands.
  Thirteen failures exposed invented keys before this change. All thirteen
  and seven additional probes failed with fixed labels and no markers
  under pytest rewriting, including fixture setup. Report linked head
  outcomes together and prior-interview answers across the full cover.
- **OK (§2, §5)** — Compared with the review base, the country Python input
  changed all 25 Togo names for each wave and all 25 country hashes.
  The 25 per-table transforms, global transform and three framework
  import fingerprints stayed fixed. A documentation-only edit left
  all hashes fixed. The focused run passed 77 ordinary checks including
  #1966, with 21 gated skips. The staged run passed 20. The remaining
  gate changes private maps and was exercised with invented inputs above.
- **Outside this review (§4)** — The linked head rates in `derivations.yml`
  and pre-crosswalk ID wording in `population.yml` need separate editorial
  work. The coordinator has the source locations and proposed wording.
- OK (§§3–5). The derivation reports one pooled head comparison and one
  pooled one-year member comparison. The population record dates the former
  wave separation. Regeneration from the canonical population statement and
  the population coverage check retained all waves and the stated universe.

### Review of 2026-12-31 (`b7bc17671..a9f4b14df`)

This entry supersedes §2 "Failure reporting" and §4 item 8. The survey files
are public, so nothing about them is withheld.

- **Published rates restored.** Head sex agrees on 102 of the 109 links that
  the cover flag denies (93.6%) and 3,786 of the other 3,935 (96.2%). Sex and
  a head age gain of one to five years hold for 59 (54.1%) and 2,295 (58.3%).
- **Pointer comparison restored.** This replaces "These are different
  populations" in §1. For the 38 linked households whose pointer names another
  household, 77 of 160 members match at the current number and 21 at the
  pointer. The current number does better in 29, the pointer in 3, and 6 tie.
  All 38 have a roster at both numbers. Of the 17 unlinked, 3 have none at the
  current number. The other 14 match 10 and 8 of 49.
- **Benchmark by country.** `_benchmark` now reports correct, false and
  unreferenced selections for each country. The 18 disagreements are Benin 4,
  Togo 4, Senegal 3, Mali 5 and Niger 2. Of the 40 selections without a
  registered link, 38 are Togo's. (Before the corrections by name below.)
- **Tests.** The Togo source tests no longer use `private_held_check`, and
  compare values directly so that a failure shows them.
- **Cache rebuild.** Editing `ehcvm.sample_with_linked_proxy` makes three other
  countries rebuild once, although their served `sample()` is unchanged (the
  review compared the frames). Against `b7bc17671`, 113 of 628
  `Country._table_cache_hash` values move: all 33 Mali tables, all 32 of Niger,
  all 24 of Senegal and all 24 of Togo. At the wave level, Mali, Niger and
  Senegal move in 2021-22 only (33, 32 and 24 `Wave._input_hash` values), so
  their earlier wave files stay valid. Togo moves in both waves (24 each).
  Benin's 24 tables do not move, nor does any other country.
- **Dead Makefile rule.** Togo has no `community_prices.py`. The rule and its
  entry in `tables` are gone.

### Corrections by name (maintainer, rulings of 2026-12-31, #2748)

The rulings keep the weights flag and correct 29 households by name, "decided
by the people rather than the number". This replaces "No further choice is
needed" in §6 and changes the committed links. Each case was recomputed from
the raw rosters first, and all hold.

- The 24 are linked to their own number.
- 48-8 is linked to 2018's 48-11, 76-15 to 76-5, 377-1 to 377-3 and 470-3 to
  470-7. 76-5 and 377-3 are not used in 2021-22.
- 2021-22's 470-7 is not linked (`E2_470007`). Its two children share only a
  birth year with 2018's, whose own children are in 470-3.
- 48-11 stays `E2_48011`. 378-15, 387-14 and 388-3 are split-offs and stay
  unlinked.

Links go from 4,044 to 4,069 and own ids from 2,418 to 2,393. The first ruling
gave 4,067 (`6a0038f1b`), and the second changes four entries of the
regenerated JSON (470-3, 470-7, 76-15, 377-1). `check_single_pass` allows no
other link between two numbers. No target is shared, occupied or chained.

`panel_weight` (third ruling, replacing point 1 of the second): every linked
household has the proxy, which is the cross-sectional `poids`, whether or not
the survey flagged it. This is the 2026-12-26 rule of Senegal, Niger and Mali.
4,069 households have one. The code is `6a0038f1b`'s, unchanged. The second
ruling had left the households linked against the flag without one, as in Benin
(#1738). On 26 links the value is the file's non-panel group's. In the same
clusters its median ratio to the panel group's is 1.06. `weight` does not
change.

The benchmark reference for Togo moved with the links: 1,265 of 1,267
selections agree, and 16 have no reference (by the flag alone, 1,241 of 1,245
and 38). The names came from the same rosters, so this does not validate them.

The valuation by crop and condition is unchanged by the links: 10,291 priced
2021-22 rows before the harvest-state change and 10,287 after, and FCFA 30,600
lost of 1,021,557,819.
