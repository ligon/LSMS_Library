# Prior-art ledger for #2053 — DOS end markers in DAT files

Search tier was Git and ripgrep at `60ea6d443`. No GitNexus index or MCP.
This follows `README.md`, `TEMPLATE.md` and `STANDING.md` in this directory.

## §1 Task

Stop a single standalone DOS end marker from becoming an observation in
the shared DAT reader. Pakistan 1991 has no dictionary for `WEIGHTS.DAT`.
The same defect occurs with a dictionary on synthetic data. Keep the
native rows in order and leave weight eligibility to #2052.

## §2 Existing machinery

Locations below refer to the base commit under `lsms_library/` unless indicated.

| Symbol | Location | Contract and tests |
|---|---|---|
| `WaveSources.read`, `_read_dat` | `source_access.py` 369, 246 | Verify the DAT and any tracked companion in isolation before calling `get_dataframe`. See `tests/test_source_access.py` 216–232, 379–390, 407–416. |
| `_load_dct_for`, `_read_dat_with_dct` | `local_tools.py` 1599, 1691 | Dictionary names, layout sample, delimited and fixed-width modes, dot missing. See `tests/test_dat_dct_reader.py`. |
| `get_dataframe` → `read_file` | `local_tools.py` 2553–2573, 2694–2720 | In the absence of a usable dictionary the ordinary text readers follow binary detection. See `tests/test_reader_sniff.py` and the two fallback cases in `tests/test_dat_dct_reader.py`. |
| `provisional_dat` | `bench/sentinel_audit/readers.py` 320–338 | The audit already checks uniqueness and a CR or LF immediately before SUB at physical EOF. See `tests/test_native_sentinel_audit.py` 946–968. |
| `probe` | `bench/sentinel_audit/hash_probe.py` 20–65 and `bench/research/crop_expenditures/hash_cost.py` 102–108 | Compare configuration-only wave, country and transform fingerprints in fresh processes. |

## §3 Definitions and conventions

- Pakistan `_/CONTENTS.org` 435–449 documents the blank line and final
  byte after 300 complete pairs. Lines 451–467 distinguish roster membership
  from the cover and region join. See also `323-pakistan.md` §2.
- `1983-input-inventory.md` §§2–5 and `1983-missing-codes.md` §§4.4, 5.2
  distinguish native file structure from interpretation of field values.
- `STANDING.md` §§3–4, `CLAUDE.md` §§Data Access and The Silent All-Null Read,
  and `lsms_library/data_info.yml` govern I/O, cache costs and schema.

## §4 Invariants

- Keep the original file and its DVC checksum convention intact. Parse
  only after verification by the source API. No writer or schema change.
- A SUB in a field, in quotes, before EOF, or anywhere else in the same
  payload disqualifies removal. Preserve the preceding record and its
  line ending. Keep the existing encodings, layout rules and missing values.
- Limit the extra work to DAT text. No scan of unrelated payloads and
  no changes to fingerprint exclusions.

## §5 Reuse decision

Reuse the ordinary decoder, dictionary parser, source snapshot and the
synthetic `sources` fixture. Apply the audit's byte rule in the production
reader before layout or type inference. The audit is a separate command
with its own limits and provisional schemas. Importing it into the reader
would couple native reads to those assumptions.

## §6 Open questions

None for the parsing correction. The private source comparison is for the
coordinator. Neither the sample join nor the community data question is
part of this change.

### Phase 3 — verification

- **OK (§§2–4)** for `_dat_dos_tail` and `_dat_record_bytes`. An explicit
  UTF-16LE field ending in the same two bytes stays intact. The byte rule
  retains blank-only inputs and never removes an earlier or repeated SUB.
- **OK (§§2, 4–5)** for `_dat_csv_input` and `get_dataframe.read_file`.
  The two-byte probe runs only for a DAT reaching CSV. Other fallback
  readers keep the original stream. The source fixture rejects a stored
  file missing the terminal byte, including under legacy CRLF verification.
- **OK (§§2–5)** for `_read_dat_with_dct`. The layout sample and final
  decoder see the same bytes. Headered, headerless and fixed-width cases
  retain the real final record, including the dictionary dot convention.
- **OK (§§1–5)** for `tests/test_dat_dos_eof.py`. The base failed 14 of
  46 cases. All 46 pass with the change, included in 373 passing focused
  tests. Synthetic results do not establish the release's contents.
- **Cache cost (§4)**. All 54 transform fingerprints, 534 country hashes
  and 2,320 available wave hashes moved. The other 18 wave entries returned
  no hash on both runs. No exclusion changed.
