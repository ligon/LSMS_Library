# Prior-art ledger for #2053 — DOS end markers in DAT files

Search tier was Git and ripgrep at `60ea6d443` and `c1dc4596d`. No GitNexus index or MCP.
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
| `_detect_dat_layout` | `local_tools.py` 1627 | GH #704, merged in #708. Compare the complete DCT name list before considering fixed width or a headerless record. The sentinel audit at `bench/sentinel_audit/readers.py` 409 also calls this helper. |
| `csv.reader` | `bench/sentinel_audit/readers.py` 267, 298 | Strict CSV tokenization. Use the standard library on a single candidate header. Do not import the separate audit. |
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
- Require some record text before SUB. A leading UTF-8 signature alone
  does not count, while the same bytes under Latin-1 can be field data.
  If the stream can rewind but cannot seek from the end, leave the
  existing CSV reader its original input at offset zero.
- Eliding SUB can turn a refused dictionary layout into a false data
  row. A UTF-8 signature or CSV quotes around the header can hide its
  field names from simple comma splitting. A marked file must match
  every name in order before such a header can be accepted. Test exact
  frames against known values. The unmarked control can itself be wrong.
  Keep unmarked layouts and the audit's existing call unchanged.
- Limit the extra work to DAT text. No scan of unrelated payloads and
  no changes to fingerprint exclusions.

## §5 Reuse decision

Reuse the ordinary decoder, dictionary parser, source snapshot and the
synthetic `sources` fixture. Apply the audit's byte rule in the production
reader before layout or type inference. The audit is a separate command
with its own limits and provisional schemas. Importing it into the reader
would couple native reads to those assumptions.

## §6 Open questions

Should unmarked dictionary inputs also recognize these headers?
On the base reader, unmarked files with a leading UTF-8 signature or
quoted header can serve the header as a record. GH #2053 concerns
only a qualifying end marker. The sample join and community data
question remain separate.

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
- **Review (§§2, 4–5)**. The base failed 14 of the initial 46 cases,
  which passed at `79c6f4d3d` along with 327 other focused tests. Four
  of five additional cases failed there. A blank UTF-8 file with a
  signature and SUB raised `EmptyDataError`. The probe also propagated
  `NotImplementedError` on an unsupported end seek. The correction
  ignores the signature only for the blank check and rewinds the stream
  on that exception. Both changes stay inside the DAT helpers. All 106
  selected tests passed, including all 51 marker cases and six checks
  of the build fingerprint machinery.
- **Contradiction (§§2, 4)** at `c1dc4596d`. A signed or quoted CSV
  header became a false record after removal of SUB. A short marked
  input previously raised `DatLayoutError`. Comparing with the unmarked
  control missed the error because it too contained the extra row.
- **OK (§§2, 4–5)** for the marked dictionary probe. Decode a UTF-8
  signature only at byte zero. Match all names case-insensitively on
  the first nonblank line using strict CSV fields. Reject ambiguous
  names, including padded and repeated names, and refuse to infer
  headerless CSV by counting commas in a quoted first record. On the
  previous reader, 29 of 87 marker cases failed. All 314 focused tests
  passed with the correction. Direct checks covered 120 exact headers,
  90 refusals, 12 quoted bodies and 560 unmarked comparisons to the base.
  These include both sides of the 50-line layout sample limit.
- **OK (§§1–4)** for the Pakistan note. Preserve the exceptional
  no-end-seek case while recording the ordinary 300-pair read.
- **Held sources (§§1–4)**. Of 535 tracked DATs verified against their
  DVC digests, only the Pakistan release contained SUB. Both native
  reads retained the 300 complete pairs in order, including the final
  pair. The file remained byte-identical. With the separate proposed
  roster link, retaining or omitting the legacy marker row before that
  hook gave identical factors for all 4,967 sample households.
- **Cache cost (§4)**. In the declared YAML schemes, all 54 transform
  fingerprints, 534 country hashes and 2,320 available wave hashes
  moved. Another 18 wave entries had no hash on either run. Including
  the five derived names in `Country.data_scheme` and the all-transforms
  probe gives 60 fingerprints, 640 country hashes and 2,737 available
  wave hashes changed, with 30 unavailable in both runs. Framework
  imports changed for 23 countries out of 38. No exclusion changed.
  These counts describe possible rebuilds on use.

### Record width after marker removal

A reviewer supplied an extra-field record under a quoted two-column
dictionary header. The BOM variant had the same problem. The previous
candidate let pandas consume the first value as an index. A short row
could also acquire a padded field. Neither interpretation is warranted.

For CSV with a dictionary and a removed end marker, check every logical
record against the dictionary before conversion. The check covers rows
past the layout sample and respects quotes, commas and embedded newlines.
An explicit empty field retains its place. Skip actual blank lines.
The unmarked, fixed-width and dictionary-free paths retain their prior
width rules. All 24 malformed examples failed the regression test on the
previous candidate. All 112 marker checks passed with the width check.
