# Prior-Art Ledger — #1288 Malawi 2024–25 refresh-cover generation

**Search tier used:** exact Git tree and ripgrep at hosted development
`881d9bb0d07ea0af1f80825422c20930fcfe8063`. Inherits `STANDING.md` and
its cache and identity invariants.

## §1 Task, restated

When the declared 2024–25 IHPS Panel cover changes between two builds in one
process, Malawi's overlap helper must derive IHS6 refresh ownership from the
current cover, even when an earlier cover was read at the same countries root.
Do not revise the published ownership rule or add a global cache policy.

## §2 Existing machinery

| Symbol | Pinned path | Existing behavior and evidence | Decision |
|---|---|---|---|
| `ihps24_refreshed`, `_ihps24_refreshed` | `lsms_library/countries/Malawi/_/malawi.py:6217–6236` | Builds the y5-to-IHS6 case map by filtering the declared Panel cover on blank y4. Process memo is currently keyed only by the countries root. | Extend memo key only. |
| `sample`, `interview_date` | `lsms_library/countries/Malawi/2024-25/_/mapping.py:142–181` | Both use the map. Sample drops the copy and carries the existing IHPS fields onto IHS6. Interview date verifies counterpart/date equality. Tests `test_malawi_sample_component.py`, `test_gh1275_malawi_interview_date.py`. | Keep transformations. |
| `_crop_2024_covers` | `lsms_library/countries/Malawi/_/malawi.py:2890–2914` | Compares freshly passed covers with the refresh map and refuses disagreement. Exercised by `tests/test_gh1724_malawi_modern_crop.py`. Both pending #1275 R1 variants call the same helper. | Keep checks. |
| `cached_file_hash` | `lsms_library/local_tools.py:3605–3624` | Content digest of the requested metadata file, intentionally not cached by mtime/size, returns None if unreadable. | Reuse on the literal same-cover sidecar. |
| `source_fingerprint` | `lsms_library/local_tools.py:3627–3645` | Prefers the DVC pointer but can hash the full untracked payload. | Do not call on the raw cover for every memo lookup. |
| Wave input hash and L2 read/write gate | `lsms_library/country.py`, `Wave._input_hash` and `Wave.grab_data` | The stock YAML already binds the Panel sidecar. Invented same-process, fresh-warm and empty-L2 controls isolate stale in-process ownership rather than a missed hash or concurrent write. | Preserve gates. |

## §3 Definitions & conventions in force

- Malawi `_/CONTENTS.org` around 5933–5951 distinguishes retained IHPS
  baseline case IDs from the same-round IHS6 reference on refresh interviews.
  Use `format_id` and the published blank-`y4_hhid` rule.
- Wave `2024-25/_/data_info.yml` around 121–180 names the exact two covers and
  preserves distinct IHS6 and IHPS weights and SampleComponent provenance.

## §4 Invariants & assumptions

- Keep identical keys, values, weights, ID moves, eligibility and strict
  refusal for the same cover. Same evidence for sample, interview-date and
  modern crop remains the oracle. Do not touch a different release, raw
  declaration, the #1275 318 coding choice, or #1831's concurrent publisher.
- One same-process rebuild after a stable observed generation change must not
  stamp a previous generation's ownership under the new Wave hash.
  Fresh process and formerly cached process must agree on the B fixture.
- Use sidecar content, not its mtime, as the memo generation. If a sidecar is
  missing/unreadable, do not reuse an old memo entry or hash the full raw file.
  Preserve normal loader success/failure for that route. No remote joins or
  cache invalidation outside the existing source declaration path.
- Mid-call source mutation and cross-host publication are separate. Do not
  claim the country-tier failure or a survey-data incident from a Wave fixture.

## §5 Reuse decision

| Need | Decision | Reason |
|---|---|---|
| Refresh ownership | Reuse | Existing country-local map construction and source semantics. |
| Generation | Reuse | Existing direct sidecar content digest detects an equal-size edit with its mtime restored. |
| In-process memo | Extend | Bind country-root/cover path and nonmissing digest. Use stable-generation reuse for unchanged sidecar; bypass on missing/unreadable sidecar. |
| Tests | Extend | Replay the pinned Wave failing witness, add stable memo and absent-sidecar controls, run targeted current sample/interview-date/crop tests. Compare actual prior and new metadata fingerprint footprint before proposing integration. |

## §6 Open questions for the human

No survey-policy choice is needed to reproduce or prepare this narrow fix.
The distinct #1275 R1 choice and one protected batch approval remain open.
Do not include the fix in an already frozen hosted candidate.

### Phase 3 — verification

Pending an isolated patch and independent review. The generated Wave
witness is not a fresh native build, a Country L2 test or a general race
proof.

- The exact stock parent fails both new regressions. The sample rebuild
  wrongly drops the newly retained Panel record, and unreadable-pointer
  lookup erroneously reuses the previous ownership map. An old generation
  stamp and an unchanged-generation, reused memo are different conditions.
- The candidate passes both new controls and 76 focused tests total
  (two existing behavior warnings). Both finite pointer transitions and
  unchanged-generation reuse are measured with invented inputs. Missing or
  unreadable pointers do not consult an old entry, and a distinct root
  does not reuse one with the same digest.
- The independent candidate sequence confirms four correctly owned rows
  after the same-process B rebuild, compared with three on stock. A fresh
  process serves B with no reread. Its stamped Wave parquet is byte-equal
  to the result of a fresh B rebuild in a separate empty root.
- A metadata-only comparison on the same private scoped checkouts moves
  all 26 Malawi Country fingerprints and all 108 declared Wave/table
  fingerprints (9, 21, 22, 22, 23, 11 by chronological wave). Existing
  country-module hashing is deliberately broad. These are next-access
  keys, not observed cache builds, a corpus census, or a performance
  estimate. No unscoped invalidation tuning, DVC data read, native decode,
  shared cache mutation, hosted CI, or Country L2 proof.
