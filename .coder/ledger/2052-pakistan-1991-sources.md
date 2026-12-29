# Pakistan 1991 source reconciliation for #2052, #2043 and #2041

Search tier was Git, ripgrep and Python AST inspection at `60ea6d443`.
The shared skill and GitNexus were unavailable. This ledger follows
the [repository template](TEMPLATE.md) and [standing baseline](STANDING.md).

## §1 Task

Distinguish the current household sample from the population with verified
raising factors. Check which dictionary supplies Stata field order. Trace the
community tractor question and record the remaining gap in income coverage.
Keep the empirical choices open.

## §2 Existing machinery

| Evidence or operation | Anchor at the base revision | Use |
|---|---|---|
| Released inputs and reader gaps | [#1983 ledger](1983-input-inventory.md) §§2–5, `bench/sentinel_audit/RESULTS.md` lines 14–46, 192 | Keep member, field and file counts distinct. |
| Tracked native inputs | `lsms_library/source_access.py` lines 143–161, 191–258, 321–404 and `tests/test_source_access.py` | Reuse sidecar validation, the DVC reader, native columns and declared uses. |
| Container members and end markers | `bench/sentinel_audit/containers.py` lines 1–68, 143–165 and `readers.py` lines 320–338 | Reuse bounded copies, one-based ordinals and the separate terminal marker check. |
| Stata order and types | `local_tools.py` lines 1555–1566, 2419, 2923–3030, `bench/sentinel_audit/readers.py` lines 43–66 and 148–205 | Compare native headers to the loader and match named fields. Only DAT uses a DCT companion. |
| Community evidence | `missing_codes.py` lines 252–295, `bench/sentinel_audit/containers.py` lines 158–186 and `readers.py` lines 542–577 | Check bound labels, retain unread members separately and consult the questionnaire for unit definitions. |
| Household keys, geography | `Pakistan/1991/_/data_info.yml` sample and household_roster, `mapping.py`, [#323](323-pakistan.md) §2 and [#1577](1577-asia-served-strata.md) §4 | Check both directions of the outer join. See `tests/test_gh1577_asia_strata.py` lines 155–173 and `tests/test_pakistan_cluster_features.py` lines 138–159. |
| Finalization and weight scale | `lsms_library/country.py` lines 2354–2384, 3165, 6533, 6594–6596, 14148–14241 and `feature.py` lines 1697–1784 | Follow Wave, Country and Feature. Check all-null rows. Compare `tests/test_sample.py` and `tests/test_weight_normalisation.py`. |

## §3 Definitions and conventions

Inherit STANDING.md §3, CLAUDE.md “sample() and Cluster Identity”,
`lsms_library/data_info.yml` sample and the sample skill. Use Pakistan's
`_/CONTENTS.org` sections on province codes, the income archive and raising
factors, plus `_/sampling.yml` served_strata. A province code alone cannot
recover the design strata.

## §4 Invariants

Inherit STANDING.md §4. Preserve keys including leading zeros, all blanks
and native positive factors including 88. Test uniqueness at the recorded
grain before assigning a single cluster per roster household. Keep the
guide, program text and case evidence private. Leave the original files
untouched. A program's intended output does not prove a table was read.

## §5 Reuse decision

Use WaveSources and the library's loaders. The sample uses a different
household set from the roster and cannot stand in for the published link.
A separate counts-only reconciliation can test that link without changing
sample or its consumers. Use each Stata table's recorded columns. Preserve
the #1983 distinction between examined fields and unsupported formats.

## §6 Decisions outstanding

The maintainer selected all 4,967 sample rows and both weight columns
for the 4,791 verified links. See the companion
[implementation ledger](2052-pakistan-raising-factors.md). What evidence
establishes the original purpose of the VAR companion files and any link
between the reported community answers and the SAS input?

### Phase 3 — verification

- Pakistan `_/CONTENTS.org` — OK (§§2–5). The private replay distinguishes
  4,791 supported sample rows from 4,792 supported roster households.
  A synthetic expansion loses an all-null row. All 185 pairs were checked
  and question 29 of `pakhh-com.pdf`, page 6, identifies two rate bases.
  The 24 unread SAS files remain outside examined field counts.
- `sample_sources` and `test_stata_fields_and_unmatched_households_survive_incompatible_lists`
  — OK (§§2, 4). The actual wave mappings retain zero prefixes, outer
  keys and a field absent from a synthetic dictionary.
- `test_synthetic_factors_keep_their_scale_until_country_finalization`
  — OK (§§2–5). The synthetic link exercises both cache tiers and the
  existing normalizer. The integrated test uses the actual roster hook.
- `test_stata_counterpart_does_not_fill_an_unread_income_input`
  — OK (§§2, 4). The inventory keeps a same-name unread member separate.

The initial source-only run passed 227 tests. The implementation ledger
records the subsequent hook, coverage and test changes.
