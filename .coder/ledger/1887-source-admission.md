# #1887 strict Wave source admission

## 1. Task
Admit only trusted metadata for the WaveSources payload and any DAT companion. Keep declaration lookup separate from source admission.

## 2. Existing machinery
Git/rg search. cli._git_tracked_files uses Git's index for tracked membership.
data_access verifies declared DVC output names and distinguishes md5 from md5-dos2unix.
local_tools owns DVC transport, get_dataframe, and DAT companion order and parsing.
The checked-in source-access tests provide invented Stata, CSV and DAT fixtures.

## 3. Definitions
Follow STANDING.md §2–4 for the decoder and DVC boundary. The tracked item is the
sidecar, not the uncommitted native payload or whatever sits next to it.
Git stage-zero identity and a wheel's hashed RECORD supply suitable local authority.

## 4. Invariants
No changes to ordinary reader behavior or harmonized tables. Do not hand an
ambient companion to that reader from WaveSources. Optional pinning compares
the exact bytes seen by the decoder. Output column selection is not projection
at the source. A sidecar does not grant provider access or certify a release.

## 5. Reuse decisions
Reuse DVC transport and the exact pinned decoder snapshot. Extend snapshot
isolation to DAT and its admitted companion, with the existing DVC conventions
for companion digests. Add narrowly scoped verification of Git/RECORD
metadata because the ordinary reader intentionally does not provide it.

## 6. Remaining boundaries
Plain source exports without metadata authority are unsupported for files and
read. A configured checkout or wheel installation is trusted as a whole, not
treated as a hostile concurrently rewritten filesystem. No provider footprint
or release can be inferred from the presence of a sidecar.
