# Prior-Art Ledger — Benin recurring Non panel households (GH #1738)

Search tier used was ripgrep and local Git history at
`a09e8c22fe2fb204c4cfc518b29fd62fe050e994`, per AGENTS.md “Code intelligence”.
Inherits [STANDING.md](STANDING.md), [the original audit](1738-benin-unlinked-preloaded-rosters.md),
[Design A](894-panel-ids-design-a.md) and [held checks](2810-held-test-failures.md).

## §1 Task, restated

Apply @ligon's 2026-12-31 Option 1 ruling (comment 8241740275) to the
Benin 2021-22 to 2018-19 crosswalk. Add only the 45 high-confidence
same-key continuations. Disclose the inference on the corresponding
households, expose its source observations and keep their 2021-22
`panel_weight` missing. Leave membership and #1565 alone.

## §2 Existing machinery

| Existing path and symbol at parent | Purpose and controls | Decision |
| --- | --- | --- |
| `lsms_library/_benin_unlinked_panel_rosters_audit.py:85,211,283,469` | Partition, prepare raw ages, score own key and classify Group A. `test_gh1738_benin_unlinked_panel_rosters.py` also pins isolation from builds. | Reuse as independent oracle |
| `Benin/_/panel_ids.py:121–251` | `all_preloaded_left`, `link`, both ID formatters, `check_single_pass`, inputs and Design A writer. `test_benin_panel_ids.py` and persistence tests. | Extend |
| `Benin/2021-22/_/mapping.py:32–66` | Raw ID eligibility in `sample`, stratum stamp and wave prefix. #1575 and #1705 tests. | Extend |
| `lsms_library/ehcvm.py:873,899` | Stratum stamp and a link-only proxy for other waves. Link membership alone cannot determine Benin eligibility. | Reuse stratum stamp |
| `lsms_library/derivations.py:201,640,780`, `country.py:4835,12078` | Union of keys, row counts, native input reads and a single raw-to-served walk. Panel properties return dicts. | Reuse |
| `country.py:2531,7047,10810,14283` | Wave and country fingerprints, JSON selection and within-wave weight scaling. | Measure with package helpers |
| `tests/_held_checks.py` | Withhold failures from synchronous fixtures and comparisons. | Reuse |

## §3 Definitions & conventions in force

- See STANDING.md §§3–4, CLAUDE.md “Derived Values”, “sample() and Cluster
  Identity” and “Panel ID Transitive Chains”, and `lsms_library/data_info.yml`
  (sample, panel_ids). The panel-ids and sample subskills document the
  committed crosswalk and independent weight normalization.
- `Benin/_/CONTENTS.org`, “2026-11-13 -- Benin is a panel country” and
  “2026-12-30 -- Audit of unlinked 2021-22 pre-loaded panel rosters”.
  Use the survey answers for age. Published individual age can already
  incorporate the earlier roster. The BID's “only households marked as
  panel” is in tension with the new inference, which must be visible.

## §4 Invariants & assumptions

- Match on the original pair and person number. Require all preloads to
  fit, including leavers. At least half the entire earlier roster must
  match among still-members on sex and age increasing 1–5 years, with
  at least one match and either head-sex agreement or two matches.
  The replacement indicator can coexist with a strict match. The
  decision gives it no veto. Keep it auditable.
- The 6,815 native links, 63 anti-links, exclusions of new keys, and all
  2018-19 IDs and weights stay intact. Check collisions against both
  complete covers. Only the framework walks raw prefixed IDs.
- Use the staged private runtime, sanctioned readers and aggregate
  evidence. Both JSON files are reviewed sources. The dispatch forbids
  writing them. Check their exact delta against an in-memory rebuild.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| High-confidence membership | New production predicate checked against §2 | The diagnostic is intentionally isolated. Validate identity, missing evidence and unique heads before scoring. |
| Linkage and provenance | Extend generator, registry and 2021-22 sample | A dict has no row stamps. Preserve the existing stratum key on the household carrier. |
| Weights and IDs | Reuse existing mask and framework walk, restricting proxy eligibility to native links | Adding links alone would give refresh weights to all 45. |

## §6 Open questions for the human

Implementation `40586129322e4f0ada5ae102bcb2b775ca852408` follows the ruling.
The coordinator approved the sample carrier and narrower fixture, metadata
and panel-oracle edits at 06:53:43 UTC. The replacement indication stays
visible with no additional veto. The two reviewed JSON sources remain a
coordinator integration step under separate authority.

---
### Phase 3 — verification

- **OK (§§2–4)**. `_load`, `_integer`, `_pair`, `_membership`, `_panel_flags`,
  `_members` and `_head_sex` use local formatters and original household
  and person numbers. Checks cover malformed and missing evidence, duplicate
  identities, head conflicts and reordered numeric/string inputs.
- **OK (§§2–5)**. `group_a_continuations` and `link` agree exactly with the
  isolated audit on the 116 recurring Non panel keys. The 45 additions
  leave the other 71 and every new key unlinked. The same classifier and
  implementation agreed on 2,048 invented cases spanning all six tiers.
  `all_preloaded_left` and its input reader retain the 63 exclusions.
- **OK (§§2–4)**. `_native_sources`, `_sources`, `reviewed_links`,
  `check_single_pass` and `crosswalks` check the release, counts and both
  namespaces before publication. The in-memory pair has 6,860 links,
  zero removals or retargets and no collisions on the 8,032-household cover.
  The writer was deliberately not run.
- **OK (§§2–5)**. `inputs_group_a`, the registry, `_linked_ids` and `sample`
  agree on exactly 252 preload rows for 45 stamped households. The raw Wave
  keeps the prefix. Country walks once. The carrier keeps the stratum key.
  Aligned on the original cover, only `i` and `Derivation` change on those
  45 rows. The 6,815 native proxies, both weight columns, all clusters and
  the full baseline sample agree exactly. Benin-only Feature and Country agree.
- **OK (§§2–4)**. Positive membership and paired-source checks fail on a
  same-count swap or mismatched maps. On the projected pair 23 held checks
  passed, plus seven additional weight checks and five repeated with cache
  reads off. With the original maps installed, 86 standard tests and five
  supplemental controls passed. The new entry-count check and eight of
  23 held checks correctly reject that snapshot. All six #1966 checks
  passed again after the code commit. Keep the guards through integration.
- **OK (§2)**. Strict API audit and diff checks passed. The edits moved
  25/25 Benin country and 50/50 table-wave fingerprints, including all
  39 country/wave declarations in common. Projecting both source updates
  moved them again. Framework transform fingerprints for these 25 names
  did not move. No corpus-wide build or inference.

### Paired-source integration

The reviewed selection needs both committed Design A sources. Compare
the original pair with the PR #2722 classifier first. Only the 45 strict
same-key additions may differ in either map. Rebuild with the existing
country generator in a private checkout. Verify both maps in a fresh
process before accepting any change. Retain all 6,815 native links and
the distinction between native and inferred panel weights. Update the
historical population source and its generated note together, changing
only the reference to household linkage.

### Revision 3 — Benin sample cache identity

**§§1–3.** Review of `95168001a` found a warm-cache counterexample to
the paired-source verification. A private pair can change while the
installed pair stays fixed. Benin 2021–22 `mapping._linked_ids` reads
both selected files, then `sample` masks the proxy and stamps the inferred
links before either ID walk. These are wave inputs. The earlier “PanelHH
stays the rule” in the #1705 note now has the 45 same-key exceptions
described in the #1738 entry. These continuations still receive no proxy.

| Prior path | Existing rule and reuse |
| --- | --- |
| `country.py:12078`, `Country._panel_json_source` | #1468 selects private JSON first, independently by name. Use this same selector for the wave. |
| `country.py:7151`, `Country._own_table_cache_hash` | #2816 / #2748 tracks both selected crosswalks for panel country builds. Reuse its ordered markers. |
| `country.py:2605,2655`, `Wave._input_hash` | Shipped files already enter `binp`. The 2021–22 sample check via `ehcvm._panel_proxy_maps` currently covers only three other providers, whose mask needs membership alone. Preserve that distinction. |
| `_build_registry.py:125–127` | These hash methods are already outside producer closures. Do not change the registry or its exclusions. |
| `tests/test_gh2748_panel_cache_identity.py`, `tests/test_ehcvm_panel_proxies.py`, `tests/test_gh1738_benin_group_a.py` | Reuse the invented-source pattern, same-key masks and warm replacement controls. |

**§§4–6.** Follow the committed JSON runtime and panel-cache ledgers
(#1468 and #2748), STANDING §4, and the original ruling. No new eligibility,
weight, linkage or roster decision. Keep the earlier sample and other raw
waves independent of these private edits. Include the bundled choice for
both files even when there is no override. This retires an old wave built
under an override that has since been removed. Exercise same-count
replacements, mixed private and installed selections, half updates, invalid
pairs, recovery and removal with invented maps and input frames only.
Compare independent Wave, Country and Feature results with a fresh build.
Do not read or regenerate the actual crosswalks. Separate held review
belongs to the coordinator.

### Phase 3 — revision 3 verification

Implementation `cbdaf35ec` over `95168001a`, with invented observations and
an isolated pair of invented maps. No release rows or shipped maps were
read or regenerated. The previous release results apply to the original
implementation and require separate rechecking by the coordinator.

- **OK (§§1–4)**. Before the correction, five reproductions failed. A
  same-count replacement left the previous proxy on all three read routes.
  A change to either file alone could reuse a wave without checking that
  the maps agreed. The Country walk had already adopted the new IDs.
- **OK (§§2–5)**. Extracted `Country._panel_json_hash_parts` from the
  existing Country hash. `Wave._input_hash` now uses the same pair for
  Benin 2021–22 sample. The earlier wave and the other proxy hooks retain
  their own dependencies. The registry and its exclusions did not change.
- **OK (§§3–6)**. Seven regression tests exercise Wave, Country and Feature
  reads, both eager and lazy readers, both orders of partial replacement,
  malformed inputs, removal and recovery. They pin each raw and served
  ID, both weight columns and both derivation masks. Subsequent warm reads
  reuse the result. An uncached rebuild agrees. A wave built without
  selection markers is refused after the private pair is removed.
- **OK (§§2, 4)**. In a copy of Benin's Python and YAML configuration with
  synthetic maps and source declarations, only the sample Country key
  (1/25) and 2021–22 sample wave key (1/50) changed against the base.
  The same comparison held for bundled, private, replacement and mismatched
  selections. All 25 framework transform keys stayed fixed. As before, an
  actual private pair change within a version invalidates the broader
  Country keys under #2816. These measurements do not estimate rebuild time.
- **OK (§§2–4)**. The strict API audit and 102 further offline checks
  passed, including #1468, #1966, #2748, #1738 and build-registry controls.
  Ordinary reads validate the current selection. An explicit all-cache
  trust request and concurrent edits during a build remain outside this fix.

### 2026-12-31 — the ruling on `panel_weight` was replaced

@ligon replaced "keep their 2021-22 `panel_weight` missing" (§1) the same day: the 45 get
one, equal to their `poids`, as every household linked to 2018-19 in Senegal, Niger, Mali and
Togo. `sample` now masks on the link alone: 6,860 households have a `panel_weight`, not 6,815.
Measured from the raw weights file: 12 of the 45 have linked `Panel` neighbours in their own
cluster and a median of 1.67 times their `poids`; 33 are in clusters with no `Panel` household.
The 45 hold 0.89% of the total, and every other normalised value falls by 0.23%.
Only `sample` changes. See `Benin/_/CONTENTS.org`, "Same-key roster continuations".
