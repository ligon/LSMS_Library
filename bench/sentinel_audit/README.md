# Audit native survey fields for possible nonresponse codes

Run this from a Git checkout with the project's dependencies. The scan
reads the current Git index of DVC sidecars and the local L1 cache. It
doesn't build a Feature, fetch files, call a provider or modify responses.
This covers columns used only in scripts, join keys, unmapped variables
and files absent from the current YAML bindings.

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
PYTHONPATH="$PWD" python -m bench.sentinel_audit.scan \
    --countries Mali Niger --out-dir "$PRIVATE/two-countries"
```

A new country, wave or tracked sidecar enters the inventory on the next
run. Re-run after adding inputs and before treating a previously unexamined
instrument as covered. Compare the number of files **and** the number of
fields with the last report. Optional Excel engines are `openpyxl` for XML
workbooks and `xlrd` for old binary workbooks. A missing reader is an
explicit gap. The ordinary library installation is sufficient to do an
inventory. The full run needs space for a private copy of the largest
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
  sources, the pinned checksum when available. A dictionary is a companion.
  Formats outside the library's tabular readers, such as PDFs, archives and
  legacy companion files, remain listed. The scan does not unpack archives.
  Missing blobs, unsupported layouts, failed checksums and decoder errors
  do not count as examined. An unread file's field count is unknown.
- `fields.jsonl` has one record per physical column. Join on `file`
  for country, folder and possible rounds. Part and position start at 1.
  Excel columns use worksheet ordinal and position because forms may have
  no header. Delimited inputs use a conservative first-row header test.
  Use the original instrument to confirm ambiguous headers. Variable names
  and file metadata may themselves be sensitive. Keep the detailed results
  private and share only reviewed aggregates.

`signals` in a field record counts occurrences. In a file or the summary
it counts fields with at least one signal. Zeros, negatives, nulls and
numeric counts are recorded separately. Evidence categories are mutually
exclusive by priority. First come observed format-level missing codes,
then label hints, text hints, long nines, other screen matches and no
match. The underlying signals can overlap. A string placeholder on a row
with a missing label can count twice. `labelled_codes` links only
predefined screened codes to a coarse label category. Exact spellings,
respondent text, row identifiers and off-list values are unnecessary
for that link.

The screen includes repeated 7, 8 and 9 patterns with signs and decimal
forms, common small negative codes, selected English, French and Spanish
hints, Stata extended missings and SPSS user-missing ranges. The numeric
screen compares exact representations. `code:float32:9999.9` labels a
single-precision value promoted to double precision. It doesn't capture
adjacent doubles by a tolerance. Encoding retries are marked. SAS and
fixed-width text use the existing library decoders, so codes normalized
by those readers can already appear in null counts.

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
