# Prior-art ledger for #2425 EHCVM household linkage

The first integration added the diagnostic after `479078593`. The
publication review starts at `d0fbb6b7a`, including the held-check helper
from #2817. Search used ripgrep and Git history per AGENTS.md, “Code intelligence”.
Inherits STANDING.md, CLAUDE.md and lsms_library/data_info.yml.

## §1 Task

Audit the EHCVM follow-up against 2018–19 (2018 in Togo), using
2021–22 raw roster answers. Check the four named Côte d’Ivoire file
headers and benchmark the existing within-cluster screen on the five
registered panels. Keep #2425 open. No change to links, weights, survey
policy, geography, thresholds, configuration or table construction.
Limit publication to the reviewed inputs, crosswalks and controls.
Keep source values out of errors and held-test failures.

## §2 Existing machinery

| Symbol or decision | Base source | Coverage and use |
|---|---|---|
| Raw projections and local admission | lsms_library/local_tools.py, `local_source_only` and `get_dataframe` | Use the package reader on held sources only. Use its column names for headers and its categorical dictionaries for flags. The latter omit unlabelled identifiers. |
| Registered reference | country.py:2703,12078,12132, `Wave.formatting_functions`, `Country.panel_ids` and `_compute_panel_ids`, ehcvm.py:905, `sample_with_linked_proxy` | Reuse the active mapping and check endpoints on both covers. Restrict Niger to EHCVM. `updated_ids` also renames unlinked households. |
| Members | _ehcvm_panel_link_audit.py, `extract_members_from_s01`, `max_bipartite_member_matches` | Keep the two direct test imports in tests/test_gh2748_togo_panel_ids.py intact. No production importer found. |
| Weighted assignment and selection | Same module, `person_similarity_weight`, `score_household_pair`, `_passes_match_tier`, `_compute_best_cluster_candidates` | Keep the #2751 screen as integrated in bf30988a0. It differs from bench/ehcvm_people_search.py, which maximizes counts separately and uses a different birth cutoff. |
| Prior adjudications | Ledgers 1738-benin-unlinked-preloaded-rosters, 2425-ehcvm-people-links, 2425-{mali-panel-people,niger-panel-unlink,senegal-panel-unlink}, 2748-togo-ehcvm-panel-ids | Roster evidence entered some reference decisions. The diagnostic does not adjudicate additional households. |
| Cache scope | _build_registry.py, country.py, `Wave._input_hash`, `Country._table_cache_hash` | Compare separate base and candidate processes on the six countries' sample and household_roster. Check imports and transform closures. |
| Held failures | tests/_held_checks.py, `private_held_check`, ledger 2810-held-test-failures | Protect both the synchronous fixture and its consumers. Keep pytest marks and static failure labels. |
| Reference provenance | country.py, `load_json_cache`, `_read_crosswalk_json`, `_compute_panel_ids`, ledger ehcvm-panel-proxies | The two files resolve independently. A valid subset can pass endpoint checks. Verify both mappings, including the renames of unlinked households. |
| Togo food simulation | _ehcvm_togo_civ_nsu_audit.py, `audit_togo_crosswalk_and_simulation`, local_tools.py, `id_walk` | Preserve the one raw walk. Its mixed-state exception can include examples of both kinds of key. |

## §3 Definitions and conventions

See STANDING.md §§3–4, CLAUDE.md “Data Access” and “Panel ID Transitive
Chains”, and the sample, panel-ids and cross-country-features skills. The relevant
country `_/CONTENTS.org` sections are as follows.

- Benin (900, 1451, 1653). Use questionnaire ages. Harmonized age can
  reflect the baseline. Departures can lack preloaded demographics.
- Côte d’Ivoire (1400, 1472). “no link is served”. The cover includes
  non-interviews. `numind` can differ from the current roster number.
- Mali (1983, 4919, 7856, 8109). The released retention item lacks
  recorded negative answers. The follow-up raw namespace is `EHCVM21_`.
- Niger (7902, 8008). Both raw EHCVM waves use `E_`. The older ECVM/A
  panel is separate. A rename need not mean continuation.
- Senegal (2086, 2173). Some links change number, including links
  chosen from the people despite the new-household flag. Use the explicit
  earlier member number for preload checks. Missing values stay unknown.
- Togo (936, 2307). The integrated #2748 rule uses the weights-file
  flag and a recurring key. Cover flags differ. The explicit fields
  cover only part of the survey and the retention item is blank.
  Use cover order for the #2748 within-cluster control.
- In all six pairs of Section 1 value dictionaries, head, spouse and
  child retain their roles. Relationship codes 8–10 change meaning.
  For example, code 8 changes from other relatives to nephews and nieces.
  Some Côte d’Ivoire `s01q16` labels also move. The frozen score rewards
  equal positive raw codes even when meanings differ. A bonus can change
  selection at the margin. It cannot establish the number of false links.
  Date components are range checked separately. A date anchor does not
  certify a possible calendar date. Togo’s production rule uses no score.
- The related search in bench/ehcvm_people_search.py documents trying
  several criteria on earlier unlinked rosters. The present exercise
  holds out the registered destinations from the fixed #2751 screen.
  These surveys have already informed related work.

## §4 Invariants and pre-specified evaluation

Freeze the existing **ultra** rule before measuring agreement against
the five crosswalks. No fitting, threshold search or selection by results.

1. In each country take interviewed `PanelHH == 1` households, including
   new numbers. In Côte d’Ivoire check interview coverage against the
   weights file and separately count candidates under the union with
   `s00q07d == 1`. Keep this sensitivity separate from the primary pool.
2. Score all baseline rosters in the same grappe. Use the base age fallback,
   current members with sex and usable year, follow-up birth year through
   2019 inclusive, and the original maximum-weight bipartite assignment
   **of members**. No crosswalk, household or member number enters that
   score. The household step ranks each follow-up's candidates separately.
3. Keep the base ultra predicate (date anchor with score at least 6.5
   and margin 5, or the existing family condition with exact-year margin
   at least 2, score at least 10 and margin 4.5). Count ties at positive
   scores as ambiguous. All-zero scores fall below the screen. Drop
   every competing claim on a multiply selected target. No reassignment.
4. Only then compare both endpoints with the live registered links for
   Benin, Togo, Senegal, Mali and Niger. A wrong destination on a selected
   registered source counts as a false match against that reference.
   Precision divides correct destinations by selected registered sources.
   Report wrong destinations on that same denominator and recovery on all
   registered sources in the candidate pool. Separate unregistered
   selections, unevaluable cases, ties, other failures and collisions.
   Flag selection excludes some registered households. Pool counts before
   dividing. Also report the share of *all* selections confirmed by
   the register, so that excluding unknowns cannot conceal the cost of
   selecting them. Report national coverage and pool sparse comparison
   outcomes across the five countries. No ground truth exists here for
   Côte d’Ivoire.
5. These are external country comparisons of a fixed rule. The panels
   have previous roster analyses and some roster-informed labels. They
   cannot establish independent physical identity or transportable
   precision. Shuffling clusters measures selection under a different
   search, never the error rate of the selected households.
6. No public matches, key vectors, record evidence or small respondent
   cross-tabs. Pool sparse outcomes and withhold complementary results
   that would give them away. Use invented records for edge cases.
   Missing inputs and invalid reference maps must fail visibly.
7. Admit only the full reviewed projections and paired reference maps.
   Preserve the fixed seed 2425 and three permutations on publication
   paths. Different subsets, seeds or shuffles could expose a result by
   subtraction. Keep arbitrary inputs and zero-denominator controls in
   private computations. No cell-size rule follows from this review.

## §5 Reuse decision

Keep the matching scores and the #2748 helper behavior. Preserve the
separation between available demographics, candidate selection and
external validation. The loose screen accepts a matched head
alone (since the review of 2026-12-31). Keep the explicit singleton branch of the separate strict
sensitivity rule. Never infer a false positive rate from the alternative
household control.

Reuse each Wave's own household formatter on the two covers, then check
unique endpoints and the baseline wave of each registered follow-up.
Do not infer the reference from matching raw numbers. Reject malformed
keys, missing required fields or unexpected changes in coverage before
comparing outcomes. Use only the approved country and wave roles.

For the separate preload comparison, count person agreement only after a
successful number lookup with usable demographics on both sides. Retain
the total and unavailable counts. A missing Togo alternative likewise
cannot count as evidence against that number. Withhold sparse comparisons
and their complements, including component numerators in Senegal.

An invented single-link private map changed the exported head comparison
with one answer, even when membership and renames agreed. Independent
checks on the covers or on the number of links cannot detect every
substitution. Fingerprint the ordered raw projections before eligibility
filters, including every roster row. Use the same fields for computation.
For the Côte d’Ivoire headers bind column names, row counts, the proxy
label and the fields used in the structural checks. Compare the two
live EHCVM maps and the formatted endpoint translation after selection.
Map order is immaterial. Keep the seeded Togo cover order. Any change
to the reviewed projections, including a change in serialization, calls
for rechecking coverage and disclosure before updating a fingerprint.
Use fixed report fields and exercise both fixture and comparison failures
with invented markers. Reuse #2817 for the test boundary.

## §6 Open questions

### Côte d’Ivoire catalogue coverage

`CotedIvoire/2021-22/Documentation/SOURCE.org` records the 4 November
2026 inventory for World Bank study 6273. The 58 tracked Stata sidecars
contain no separate Section 21 filename. The cover and the four named
held headers show no explicit previous-wave key. A panel flag or current
member number alone cannot identify the earlier household. The maintainer’s
#2425 comment describes fresh enumeration within recurring clusters.
The live World Bank and UEMOA listings, ANStat report and licensed archive
contents need independent confirmation. An opaque key or a separate
crosswalk remains possible. Keep Côte d’Ivoire unlinked.

Other panels, any interpretation of ambiguous continuity or splits and
any decision to serve new links remain separate work.

### Phase 3 — verification

- **OK (§§2–4)**. Compared with `d0fbb6b7a`, the executable syntax
  of twelve screen functions, including both #2748 helpers, the score,
  tier predicates and selection, is unchanged. The earlier ledger names
  `c5dde6f18` as the original #2751 screen. That private revision was
  unavailable for this comparison. The module was absent at `479078593`.
- **OK (§3)**. The twelve Section 1 dictionaries confirm the coding
  caveat. Across the six primary pools, 1,801 of 16,093 selections had
  a positive assignment with equal relationship code 8, 9 or 10.
  An invented pair moved from 6.25 to 6.55 across the 6.5 cutoff.
  No impossible exact date appeared in the positive assignments checked.
- **OK (§§2, 4–5)**. `_projection`, `_benchmark_rounds`, `_civ_headers`
  and `_registered` matched ten complete input projections and five
  paired EHCVM maps. `_reference_links` checked the search cluster.
  With an invented complete release, map order did not matter. Both
  coordinated and one-sided reductions, a same-size destination swap,
  a malformed rename map and a missing row failed. `_fixed_controls`
  rejected alternate public runs. Private computations still handle
  zero selections, missing denominators and competing claims.
- **OK (§4)**. `_benchmark` and `validate_registered_panels` covered
  27,471 candidates and 327,434 comparisons. The screen rejected 838
  positive ties and 22 competing claims and selected 11,769 households.
  Of 11,729 selections with a registered destination, 11,711 agreed and
  18 differed. The other 40 selections lack a reference. Recovery was
  11,711 of 26,908 registered candidates. These counts are pooled.
- **OK (§§3–5)**. All five complete reports, including every rate,
  matched the starting revision. Côte d’Ivoire retained 4,324 selections
  from 8,854 flagged interviews and no precision estimate. Togo retained
  all 4,044 reference destinations. Some differing pointers lack a
  comparable alternative. The Benin and Senegal preload denominators
  and the seeded alternatives are unchanged.
- **OK (§§2, 5)**. `_coordinates`, `_keys`, `_evaluate_link_set`,
  `_private_source_errors` and `_without_walk_examples` kept invented
  key and field markers out of errors. The NSU simulation retains the
  same computation. All 131 original held comparisons remain. With
  long pytest tracebacks and locals enabled, the deliberately broken
  fixture and all seven checks failed with fixed names only.
- **OK (§2)**. The scoped ordinary run passed 75 tests with seven
  data-gated skips. All seven held checks passed separately, as did
  two projected #2748 roster controls. Strict API audit passed. Neither
  diagnostic has a production importer or a registered build dependency.
  Across fresh processes the diagnostic source changed and the three
  build fingerprints, 12 country hashes and 24 wave hashes checked
  for `sample` and `household_roster` stayed identical.

### Review of 2026-12-31

§4 item 6 and the pooling in items 4 and 7 rested on a privacy rule that does
not apply to these public files. `validate_registered_panels` now gives each
country's correct, false and unreferenced selections:

| Country | Selected with a reference | Correct | False | Without a reference |
|---|---|---|---|---|
| Benin | 2,515 | 2,511 | 4 | 1 |
| Togo | 1,267 | 1,265 | 2 | 16 |
| Senegal | 3,976 | 3,973 | 3 | 1 |
| Mali | 1,562 | 1,557 | 5 | 0 |
| Niger | 2,431 | 2,429 | 2 | 0 |

Togo's row follows the 29 corrections by name of 2026-12-31 (#2748). Before
them it was 1,245, 1,241, 4 and 38, and the pool 11,711 correct of 11,729. The
pool is now 11,735 correct of 11,751, with 18 selections without a reference.
Benin's 45 roster continuations (#1738) are outside the candidate pool, so its
row does not move. Its reference and link report do (6,860 links).

#2835 carried a parallel version of the module and its test (`687206af5`). In
the merge this one was kept. Both treat Benin's departed members as unavailable
and draw no precision from shuffled clusters. The loose screen is now that
version's: a matched head alone passes, so every strict match is a loose one.
This version adds the Mali and Niger benchmark and the check of each registered
link. That one reports results that this one does not:

- Benin: 267 heads matched only by a departed member's number, and 273 of the
  281 links with no overlap within five years that keep a member number with
  the same sex.
- Senegal: counts for departed members.
- Côte d'Ivoire: the match rate among households not flagged as panel (under
  1%), a useful control.
- Togo: agreement in each of the six flag cells, the links projected under
  other rules, and the pointer comparison by members (33 for the household's
  own number, 8 for the pointer).

Some were left out here under the withdrawn privacy rule. None affects a served
value. Benin's 267 and the Côte d'Ivoire control are worth restoring later. The
module still accepts only the pinned inputs, seed and permutation count, and
still replaces reader errors with fixed sentences. Relaxing those is separate
work.
