# Audit native survey fields for possible nonresponse codes

Run this from a Git checkout with the project's dependencies. The scan
reads the current Git index of DVC sidecars and the local L1 cache. It
doesn't build a Feature, fetch files, call a provider or modify responses.
This covers columns used only in scripts, join keys, unmapped variables
and files absent from the current YAML bindings.

The [16 December 2026 results](RESULTS.md) show the coverage, reader
gaps and decisions for the available inputs. They include a short
script to recompute column counts from a completed scan.

Choose a fresh directory on private storage for each run. For a traversal
that never opens a data blob, run

```sh
make sentinel-audit SENTINEL_OUT="$PRIVATE/native-inventory" SENTINEL_ARGS=--inventory-only
```

For a full offline examination, use

```sh
make sentinel-audit SENTINEL_OUT="$PRIVATE/native-fields"
```

In an already activated environment the corresponding command for two
countries is

```sh
LSMS_SKIP_AUTH=1 PYTHONPATH="$PWD" python -m bench.sentinel_audit.scan \
    --countries Mali Niger --out-dir "$PRIVATE/two-countries"
```

A new country, wave or tracked sidecar enters the inventory on the next
run. The ordinary test suite checks every tracked sidecar against the
file list without opening any survey data. A separate synthetic test
adds a new input in Git and checks that even its unused column enters
the next scan. After adding inputs, use the [container run](#additional-inputs-in-zips-and-dvc-directories)
with an authorized local cache to examine their actual fields. Compare
the number of files **and** the number of fields with the last report. Optional Excel engines are `openpyxl` for XML
workbooks and `xlrd` for old binary workbooks. A missing reader is an
explicit gap. The ordinary library installation is sufficient to do an
inventory. The CLI suppresses automatic credential unlock before importing the
library. Set `LSMS_SKIP_AUTH=1` yourself before importing it from another
script. The full run needs space for a private copy of the largest
input under `TMPDIR` and memory for its decoded fields.

## What to inspect

- `summary.json` is written last. Its absence means the run did not
  finish. A successful command can still report unavailable and unreadable
  inputs. Inspect those counts before quoting coverage.
- `coverage.jsonl` enumerates the country's registered physical folders
  and the logical waves that may read each folder, even if a folder
  yielded no fields. A shared folder does not prove the same observations
  contribute in every round.
- `files.jsonl` records file paths, rounds, status and, for tabular
  sources, the pinned checksum when available. `raw_md5` identifies the
  snapshot bytes after verification. On older DVC sources this can differ
  from a pin computed after newline normalization. A dictionary is a companion.
  Formats outside the library's tabular readers, such as PDFs, archives and
  legacy companion files, remain listed. To examine archive members
  use the container option below.
  Missing blobs, unsupported layouts, failed checksums and decoder errors
  do not count as examined. An unread file's field count is unknown.
  A folder with only `metadata_only`, `documentation`, `uncached_formulas`
  or `single_unverified_row` files remains unexamined for survey coverage.
  These statuses retain any field evidence available. A single text
  line might be a header. A path component named `Documentation` marks
  ancillary inputs. A folder with an examined file can still have gaps.
- `fields.jsonl` has one record per physical column. Join on `file`
  for country, folder and possible rounds. Part and position start at 1.
  Excel columns use worksheet ordinal and position because forms may have
  no header. The same rule applies to delimited text without a verified
  dictionary. TAB and TSV use tabs. Other delimited files need a unique
  candidate for the delimiter and a consistent width throughout. DAT files
  fitting both fixed and comma layouts are flagged as ambiguous.
  Every nonempty record, even a potential header, contributes
  to counts there. Check the instrument for header text that might mimic
  a code. Fixed-width and delimited DAT files use the verified dictionary
  for column names and positions. A DAT containing only a matching
  comma-separated header retains its dictionary fields with zero rows
  and status `metadata_only`. A lone comma-delimited record that
  fails the header match but contains a declared name can be a partial
  or reordered header. It keeps its signals under `single_unverified_row`.
  An unquoted DAT with a matching header
  and a dictionary of character and real fields can contain stray commas.
  The audit tries assigning up to two surplus commas per row to character
  fields only. Real fields can contain a finite number (including scientific
  notation), a dot or a missing token recognized by the DAT reader, including
  an empty field. Other screened text placeholders, possible Stata tags and
  nonfinite values can make a competing layout plausible. Those uncertain
  tokens alone cannot establish a valid placement. The screen keeps the
  original text. Every row must have one unique alignment that reproduces it
  within 256 attempts. `dat_realigned_rows` counts the affected rows.
  Ambiguous matches, missing fields and exhausted limits remain gaps.
  Variable names
  and file metadata may themselves be sensitive. Keep the detailed results
  private and share only reviewed aggregates.
- For XML workbooks the audit counts formulas and records unavailable
  cached results without evaluating formulas or following links. Binary
  XLS exposes only the stored values from xlrd. Check the workbook to
  distinguish uncached formulas from blanks in that older format.

`signals` in a field record counts occurrences. In a file or the summary
it counts fields with at least one signal. Zeros, negatives, nulls and
numeric counts are recorded separately. Evidence categories are mutually
exclusive by priority. First come observed format-level missing codes,
then label hints, text hints, long nines, other screen matches and no
match. The underlying signals can overlap. A string placeholder on a row
with a missing label can count twice. `labelled_codes` links only
predefined screened codes to a coarse label category. Exact spellings,
respondent text, row identifiers and off-list values are unnecessary
for that link. Dictionary keys keep their exact values. For example,
a label for 99,999,999 gives no evidence about an observed 100,000,000
even when both would round to the same single-precision number (#2082).
A dictionary hint can exist without any observed occurrences.

The screen includes repeated 7, 8 and 9 patterns and, since the ruling of
17 December 2026 on #1983, the pattern `9+[789]` (97, 98, 997, 998, 9997,
9998 and longer, up to 12 digits), each with signs and the same decimal
forms, common small negative codes, selected English, French, Spanish and
Portuguese hints, Stata extended missings and SPSS user-missing ranges.
The signal name keeps the final digit, because 7, 8 and 9 often mark
different kinds of nonresponse. Integers below 2^24 are exact in single
precision, so 9998 never shares a value with 9999 there. From eight digits
on they can: 99999997, 99999998 and 99999999 are all 1e8 in single
precision, and the joined signal name lists every candidate.
For example, Guinea-Bissau uses `Não sei` and `Não sabe` for code 9999
on birth month in successive rounds. `Recusa` (refusal) and `Não aplicável`
(inapplicable) have their own categories. The unknown hint also recognizes
`Don´t know` and the damaged spelling `DonÂ´t know` used for Cambodian
educational attainment (#2069). The original spelling remains the key for
Cambodia's education lookup. A longer value label may contain one of these
phrases. A free-text answer must match in full after trimming whitespace.

The numeric screen compares exact representations. A single-precision
field can store both `9999.9999` and `10000` as the same number. When a
screened candidate rounds to a signed power of ten, the optional
`round_number_aliases` object maps its signal name to the integer it
shares, for example `{"code:9999.9999": 10000}`. Use the count in
`signals` once. The original spelling is unknown. The neighboring float
toward zero also matches a candidate, `9999.999`, and has its own count.

The signal `code:float32:9999.9` labels a
single-precision value promoted to double precision. It doesn't capture
adjacent doubles by a tolerance. Numeric text is parsed as a double.
Encoding retries are marked for Stata, SPSS and delimited text. The SAS reader can
already have converted special values to nulls. The DAT reader uses the
library's dictionary and layout rules with literal text fields to keep
distinct placeholders visible.

The audit checks binary headers before using the filename. This matters
for Dataverse exports called `.tab` that contain Stata or SPSS bytes.
See `reader_format` on the file record and `stata_release` where available.
The ReadStat path for Stata files reads blocks as dictionaries to
preserve ordinary system missings after an extended missing value in the
same integer field (#2080). This distinction matters when counting zeros,
other numbers and tags such as `.a` or `.z`.
Stata releases 104, 105 and 108 use the older-format parser in pandas.
Some ReadStat versions lose every value-label association in readable
release 108 files. The pandas path checks row counts and the byte layout
and looks for the exact legacy missing double in releases 104 and 105.
An unresolved Stata value-label reference adds `label_set_unavailable`
on the field. On the legacy pandas path, inconsistent label block sizes
or a truncated section make every referenced label set unavailable.
The audit still counts numeric signals when the data records are intact.

On the legacy pandas path, a name may occur more than once. Every occurrence
gets `duplicate_variable: true` and retains its native name, storage type,
missing tags and label assignment. Use file, part and position together to
identify these fields. Blank or unterminated names and incomplete records
remain gaps. This is a feature of the offline inventory only. It does not
resolve which question a repeated name represents or change library reads.

Old Lotus WK1 books are limited to checked text-only sheets with version
bytes `04 04` or `06 04` and an apostrophe or backslash label prefix.
One-row books retain their field evidence as `single_unverified_row`.
Other record types and uncertain layouts remain coverage gaps.

## Fetching, sharding and label text

The scan reads only blobs already in `data_root()/dvc-cache`. To examine
every tracked input on a fresh machine, first warm a **private** data root
through the library's lock-free reader, then scan it in shards and merge:

```sh
export LSMS_DATA_DIR="$PRIVATE/data"
python -m bench.sentinel_audit.fetch --out-dir "$PRIVATE/fetch-$K" --shard $K/$N
python -m bench.sentinel_audit.scan --out-dir "$PRIVATE/part-$K" --shard $K/$N
python -m bench.sentinel_audit.scan --out-dir "$PRIVATE/all" --containers \
    --merge "$PRIVATE"/part-*
```

`fetch` opens only the formats the scan opens and calls
`local_tools._ensure_dvc_pulled`; it never runs the `dvc` CLI. A member of a
tracked DVC directory is fetched through the same function from a temporary
sidecar naming its md5. A shard keeps every N-th sidecar in sorted order.
`--merge` requires every shard of one run and reproduces the files of an
unsharded run byte for byte; the containers run once, after the merge.

Check that `xlrd` imports before scanning. Without it every old binary
workbook is a reader error: on 17 December 2026 a node image without it
examined 9,862 inputs instead of 9,902 (40 `.xls` under `Documentation/`
plus 70 container members). `run_scan_only.sh` adds a private
`pip --target` install to `PYTHONPATH`; with it the rescan reproduced every
coverage count above.

`--label-text` also writes `labels.jsonl` (and `member_labels.jsonl`): one
row per field and value-label key that is a screened code or carries a
hint, with the label text, the substring and full-match hint categories
and the number of exactly matching stored values. This is the evidence for
the tier A decoding rule of #1983. It contains codebook text, so keep it
private with the other detailed results. `fields.jsonl` never contains it.

`census.py` turns a merged scan into the counts behind the #1983 design
ledger (`.coder/ledger/1983-missing-codes.md`): `sites` maps YAML and
literal script reads from configuration, `metadata` adds variable labels
and label-set sizes from the local L1, `report` writes aggregate JSON plus
a private label CSV, and `mappings` lists existing YAML `mapping:` keys that
already decide a nonresponse code. `hash_probe.py` measures which cache
hashes a decision-file placement would move.

## Additional inputs in ZIPs and DVC directories

```sh
make sentinel-audit SENTINEL_OUT="$PRIVATE/native-and-bundled" SENTINEL_ARGS=--containers
```

This option requires the pinned local archive, or a pinned local DVC
directory manifest plus its member blobs. The present directory sidecar
has no extension. The option checks extensionless sidecars as directories.
It does not guess a logical survey wave from a member name.

- `members.jsonl` lists the parent and member statuses. A suffix such as
  `!3!2` means entry 2 inside entry 3 of the original source. Positions
  count from 1 and include folder entries. Member names are never used as
  output paths. Follow `duplicate_of` to a prior payload or container.
  A DVC manifest describes one tree. Empty paths, duplicate normalized
  paths, a path that is both file and directory, and nonrelative paths
  invalidate the manifest. ZIP entries with the same name keep their
  separate ordinals. Both slash styles identify a Documentation component.
- A traversal that hits a limit or a member error records
  `traversal_complete: false`. A later copy is visited again, as a fresh
  source can have a larger remaining allowance or a shallower entry
  point. Successful payloads still count once. A completed traversal
  can include entries outside the supported formats. It says nothing
  about whether every field in the survey is available. Documentation
  and survey copies have separate traversal histories.
- `member_fields.jsonl` holds additional fields. The `containers` summary
  counts them separately. A payload already examined as an ordinary
  source contributes no extra fields. The comparison uses the raw bytes.
  DAT identity includes the verified dictionary's raw checksum because
  different dictionaries can change the interpretation of identical bytes.
  A DAT without a dictionary has status `no_dictionary` in both cases.
  A binary format identified by its header follows the relevant binary reader.
  Use `examined_fields` and `examined_signals` in the container counts for
  the subset contributed by examined inputs. The broader `fields` and
  `signals` counts include retained evidence from documentation and
  incomplete inputs. A documentation copy can precede a survey copy.
  The coverage table continues to measure ordinary wave files only.
- The scan never executes member scripts. ZIP support covers stored and
  deflated entries, up to four layers, 5,000 entries, 256 MiB per entry
  and 2 GiB including nested contents per outer ZIP. Unsupported, encrypted
  or exceptional members are listed as gaps. An unreadable container has
  an unknown number of fields. Check `error`, `unsupported_format` and
  layout gaps before inferring that a survey is covered.

An undocumented DAT can also supply tentative text evidence. Check the
`no_dictionary` records in `files.jsonl` and `members.jsonl`. For files up to
16 MiB and 1,024 columns that pass the delimiter and width checks, `dat_probe.columns` holds
positional screens including the first nonempty line. A single DOS end
marker on its own final line is omitted from this probe and reported as
`terminal_dos_marker`. See `dat_probe_gap` for declined layouts and
`dat_probe_of` for copies of a previously checked file. These possible
columns are excluded from the field files and all coverage and signal
totals. A valid delimited interpretation cannot rule out fixed widths.

## Review before treatment

An exact digit pattern, a round sum or agreement with a label fragment
cannot by itself identify a missing answer. Inspect the question,
codebook, label and storage type. Compare associated units, skips, related
payments and independent source files. Keep ordinary identifiers, dates,
amounts and legitimate categories, including zero. A label for refusal
on a response-code column can be the information being requested.

Record each confirmed rule in the country's notes with its source,
field, round and evidence. Implement it before aggregation in that source
reader. Test raw access, adjacent values, mixed visits, fully missing
groups, unrelated fields and downstream prices. For example, the Mali
2014–15 EAC-I rule in #1983 masks confirmed missing quantities before
adding passages. Its paired-price path preserves the separate recorded
payments. A re-scan should still find the original native codes after
that fix. The inventory measures source evidence, not how many defects
remain in the public API.
