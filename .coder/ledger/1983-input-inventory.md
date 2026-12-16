# Prior-art ledger for #1983 — inventory of source variables

2026-12-16. Search tier used was ripgrep and git at ade1c0a45 (bfb6e16ee,
f0d9cf2ea). No usable GitNexus index here.

## §1 Task, restated

Review every available native input column before any Wave transform. Report
files, waves and variables the audit missed, including sources read only by
scripts. Keep suspected codes and codebook evidence distinct from instructions
to change data. The confirmed treatment of Mali's three quantity fields is
tracked separately under the same issue.

## §2 Existing machinery

| Symbol | Location | Use | Verification |
|---|---|---|---|
| _git_manifest and WaveSources._record | lsms_library/source_access.py L143–220, L289 | Reuse Git sidecar and DVC output verification for all formats, including files outside Data/ | tests/test_source_access.py |
| WaveSources.uses and .read | same L327–396 | Declared mappings are a subset. Do not restrict the inventory to them or invoke transport for missing blobs. | same |
| _logical_folder_visits, Country.waves | lsms_library/country.py L605, L4022 | Map physical source folders to possible logical rounds. A file can serve several visits. | multi-round tests |
| get_dataframe, _read_dat_with_dct, _stata_release | lsms_library/local_tools.py L1690, L1849, L2501 | Reuse the DAT dictionary reader on private local snapshots. Native missing tags and storage metadata require inspecting before the regular decoding. | #704, #1561 |
| audit_quantities | lsms_library/quantity_audit.py L1036 | Existing output-level warning. See L243–268 and L296 for repeated-nines failures that motivate input checks. | #1259 |
| FINDINGS_1.7498e100.org | slurm_logs/sentinel_audit | Check for the old Stata system missing representation under raw ReadStat. | #709, #976 |

## §3 Definitions and conventions in force

- STANDING.md §§3–4 and AGENTS.md, Repository Layout and Cache Behavior.
- WaveSources.files at source_access.py L319 supplies the tabular suffix
  vocabulary. Country and wave are determined by the sidecar's location,
  with logical round aliases from the library.
- #1983 acceptance checks and the #976 unavailability report require an
  explicit denominator including files and waves with no evidence.

## §4 Invariants and assumptions

- Offline. Verify a tracked sidecar and the local payload before reading.
  Leave raw inputs, native access, remote storage and both L2 tiers untouched.
- Output only field metadata, category counts and predefined missing-code
  patterns. Never publish free-text responses, row examples or sample keys.
- A candidate is a review prompt. A repeated nine can be a valid identifier,
  category, amount, year or measurement. Context and storage precision matter.
- A missing dictionary, metadata-only result or unsupported format does not
  count as a pass. Disclose partial coverage explicitly.

## §5 Reuse decision

Use the repository's identifiers, formats and DAT parsing. A new audit is
needed because the output diagnostics cannot recover uncited columns, masked
special codes or a different visit once a reducer has merged it. Run on the
sidecar inventory each time so new inputs are included without a fixed list.

## §6 Open questions for the human

None for an offline counts-only audit. Any field-level interpretation that
lacks evidence remains open, and acquiring unavailable files is separate.

### Follow-up from the first coverage review

A suffix alone misses binary Dataverse exports. Inspect the verified
header with `local_tools._is_stata_dta`, `_is_spss` and `_is_sas_xport`
before deciding how to read them. Reuse the Stata reader path, including
the earlier legacy-format check under #709. Keep the original suffix and
note the selected reader on the file record.

The tracked inventory at 54d010636 includes 34 ZIPs and a DVC directory
with 251 members. The Git and local hash checks from
`source_access._sidecar_record` (491650dff) apply to the parent as well.
Ordinary Wave file access must still reject a directory. The provider
helpers in `data_access.py` at 1637 and 1707 download and materialize
files. This audit is offline. Use local member streams or verified local
DVC blobs with generated temporary names. Bound decompression, retain
field evidence, and count only one copy of an already examined payload
in a separate summary of archive additions. Record unresolved coverage,
including unrecognized formats, without guessing a round from the name.

### Cambodian education labels (#2069, 2026-12-16)

At c70ac6f03, git and ripgrep locate the literal `DonÂ´t know` join key in
`Cambodia/_/categorical_mapping.org` L35, used for `s03q04` in
`Cambodia/2019-20/_/data_info.yml` L121–134. Preserve that key (§4).
Extend only the unknown vocabulary in `bench/sentinel_audit/signals.py` L16–36
for the damaged apostrophe and the acute accent. Reuse `_hint` for whole
words in value labels and entire stripped text answers, as exercised by
`test_portuguese_text_requires_the_full_answer`. Its other caller,
`readers._dat_real_status` L347, treats such tokens as possible missing
answers when checking competing DAT layouts. Retain the ambiguity check in
`test_possible_dat_answers_cannot_create_false_alignment`. Compare numeric
signals and label hints on the same 33 staged inputs before and after.

### Precision of long-nine candidates (#2072)

At a7bf532ea, `bench/sentinel_audit/signals.py` builds the fixed
vocabulary in `_screen` and compares the exact stored representations
in `_numeric_signals`. The original spelling of a single-precision
10,000 cannot distinguish that integer from 9999.9999. In the first
inventory, such signed powers of ten accounted for every long-nine
match in 889 direct and 152 additional field positions. The 20 source
matches across six GhanaSPS columns in #2071 illustrate the ambiguity.

Use the existing vocabulary to annotate those hits in `profile`. Retain
each signal, its count and label evidence. Expose only the representative
of a fixed candidate, just as with promoted doubles. Exercise both signs,
adjacent representable values, a double and unaffected codebook evidence
in `tests/test_native_sentinel_audit.py`. Compare the same locally held
inputs across revisions. Keep Wave and Country responses unchanged.

### Stata tags and chunked counts (#2072, #2080)

At 1386d82ca the ReadStat branch of `readers._readstat` requests
Stata missing tags and pandas output. With pyreadstat 1.3.6 the first
missing tag in an integer field can change how later ordinary missing
values are returned. This is reproducible using three synthetic integer
widths. Compare to pandas' independent Stata reader with
`convert_missing=True` and use the dictionary output of the same
pyreadstat decoder to keep each tag, zero and system missing distinct.

Keep positional columns, chunk limits, label metadata, verification and
the legacy reader paths. The tests need a full read and a chunked read,
including the first occurrence of a precision annotation after chunk one.
In `_inspect_chunks` combine these annotations as well as the counts.
Repeat the source inventory and compare its tagged integer columns to
independent evidence. No changes to the response API or native access.

### Value labels at their exact keys (#2082)

At 2ec745f90, a git and ripgrep search finds one scanner caller of
`signals.profile` in `readers._inspect_chunks` L620. In `signals.py`
L42–90, `_screen` already rounds candidate spellings to the file's
precision. Reuse those keys and preserve the #2072 aliases tested by
`test_round_number_aliases_are_evidence_only_at_source_precision`.
The label dictionary carries independent keys. Rounding 99,999,999 to
a single before lookup can attach its hint to 100,000,000.

Extend only the label check in `profile` L158–175. Match dictionary
keys to exact numeric values and keep text separate, as required by
§4 and `test_exact_dictionary_and_distinct_missing_mechanisms`.
Retain counts of hints in the dictionary even if the key was never
observed. Test both dictionary orders, both signs, promoted and
native singles, an object column and a synthetic Stata export.

**OK for #2082 (§§2, 4–5).** The same numeric frequencies and screen
supply the counts and links. A mixed column uses the original scalar
answers for label hits. On the parent, 13 of 16 focused checks failed.
All 132 native audit tests now pass. The Stata example retains the
signal in both fields and attaches a missing label only to the field
whose dictionary names exactly 100,000,000. No reader changed.

### Routine coverage of new inputs

A run of `--inventory-only` recorded all 11,673 tracked sidecars. Of these,
9,689 reached the tabular reader list, 531 were dictionaries and 1,453
were outside the direct readers. Use the existing `_git_manifest` and
`_index` to compare every regular tracked sidecar against the file list
in the ordinary suite, without inspecting a single data blob. The extra
temporary Git repository test checks that an untracked supplement stays
out, then contributes all three fields as soon as it enters the index.
It does not need a country registry entry or a `Data/` path. The native
audit and source access tests passed all 155 checks together.

### Phase 3 — verification

The focused suite passed 195 tests. Two fresh scans agreed on all six
physical reports, including the individual field records. The
[coverage snapshot](../../bench/sentinel_audit/RESULTS.md) distinguishes
9,902 examined inputs from the tracked files and reports the 67
unresolved reader gaps and seven inputs with no rows. Together the
examined inputs covered 361,624 columns and 7,687,632,254 cell positions.
All 107 mapped long-nine declarations were reviewed in 38 groups.
An unresolved interpretation stays visible.

One check of the #2082 correction found a single metadata change across
both the direct and container fields. A Stata integer dictionary key of
−999,999,999 would round to −1,000,000,000 in a float column. Neither
number occurs in the column. Removing the inexact link preserves its
dictionary hint and all signals, including 37 matches where 9,999.9999
is indistinguishable from an observed 10,000. The 374 fields with an
observed long-nine candidate linked to a label are unchanged. Two
separate readers agreed on the dictionary and all 6,602 cell positions.
See also the independently checked integer-field counts above.
