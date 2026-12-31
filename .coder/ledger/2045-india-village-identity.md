# Prior-art ledger for GH #2045, India 1997–98

Search used ripgrep and read-only Git on development at `479078593`.
GitNexus was unavailable. The proposed private diagnostic has no callers.

## §1 Task

Test whether the producer's possible village substitution affects joins
in this release. Compare both lists, the household and village modules,
and the Wave and Country results. Report only aggregate evidence. Leave
the source keys, sampling design and production loaders intact.

## §2 Existing machinery

| Source | Existing check or behavior | Reuse |
|---|---|---|
| `local_tools.py:2506`, `data_access.py:3547` | `get_dataframe` supports native numeric and labelled reads. `get_data_file` resolves the text companion. | `test_missing_codes.py:439`, `test_gh2024_offline_l1_blob.py` |
| `India/1997-98/_/data_info.yml:4–54`, `India/_/data_scheme.yml` | The sample uses HHLIST, clusters use PSULIST and Wave education reads the SECT01A village. The three scripts read SECT files. | `test_gh1577_asia_strata.py:107`, `test_gh2601_india_districts.py:31` |
| `country.py:5096,12816,14283`, `transformations.py:747,999` | The sample supplies joined clusters. Country normalizes weights and derives characteristics from the roster, filling missing index entries. | `test_gh819_vjoin_order.py`, `test_roster_to_characteristics_movers.py`, `test_sample.py` |

## §3 Definitions

See `STANDING.md §3`, `CLAUDE.md` on sample and cluster identity, and
`lsms_library/data_info.yml:115–150,523` for the assets exemption.
India's `_/CONTENTS.org` sections for #1577, #1983 and #2601 distinguish
numeric strata from their dictionaries, preserved float suffixes from
index formatting, and district spellings from village identity.

## §4 Invariants

Inherit `STANDING.md §4`. Native reads use `missing_codes=False` (#1983).
Measure multiplicity before comparing unique matches. A missing key,
an incomplete group and a conflicting identity require separate counts.
Keep all identifiers, answers and producer text within the calculation.
The documents in `CONTENTS.org` are excluded from build hashes
(`country.py:2196,2573,2590,7198`).

## §5 Reuse decision

Use the existing readers, Country and Wave unchanged. Add the cross-file
comparison privately because the list tests above do not examine reserve
numbering or compare modules. Validate integers before comparison because
`local_tools.format_id` (line 4888) strips decimal suffixes. Compare
alternative assignments by coverage, without choosing by sort order.

## §6 Questions for review

The files alone may leave the original field events and correction
history unknown. Any future use of affected village modules needs a
source-specific identity decision.

### Phase 3 — verification

- **OK (§2, §3)**. `_calculate` and its local reader use the existing
  native, Wave and Country interfaces. The joined sample preserves the
  household labels after trimming and the prescribed weight scaling.
- **OK (§4, §5)**. `_key`, `_coverage` and `_households` distinguish
  malformed or absent fields, repeated records, multiple matches and
  orphan households. The section and served orphan sets have exactly
  one member in common and no others.
- **OK (§3–§5)**. `_lists`, `_labels` and `_assignments` verify original
  fields and count possible assignments. Of six, two meet the district
  hypothesis. One of those would collide in VILL06. VILL05A alone is
  ambiguous. VILL04B2 has a separate unexplained number.
- **OK (§4)**. `audit` returns counts and predicates. Synthetic error
  tests check that the original exception and warning text stay private.
  A separate comparison across all 52 files found no overlap with the
  eight invented keys. The documented fresh-process call yielded 52.
- **OK (§1–§5)**. Nine synthetic checks, four held checks and the
  existing subprocess fingerprint tests passed in the isolated checkout.
  No production, schema or build inputs changed. Git and ripgrep found
  no existing audit of within-wave village assignments in this release.

### Portability review, 31 December

The combined offline run failed `test_core_text_io_names_its_encoding`.
The note reader passed Latin-1 as the first argument to `Path.read_text`.
Name that argument explicitly so the repository check recognizes it.
This keeps the producer note's decoding, the only reader and every
assignment decision unchanged. Recheck the portability test, #2045
and the four held comparisons.
