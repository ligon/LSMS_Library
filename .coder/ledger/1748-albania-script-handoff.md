# Prior art for #1748 Albania script handoff

## 1. Task
Explain whether the exact #1876 protected Albania sample failure can arise
from a real script-output handoff defect. Preserve the six declared waves,
the actual coverage assertion, and all Albania sampling policy.

## 2. Existing machinery
- Search tier: Git and ripgrep. `tests/test_sample.py:140,165,250,401`
  caches the first nonempty sample and compares its observed wave labels
  with a fresh metadata-only Country's declarations.
- `Country._read_l2_country_cache` and `_read_assumed_fresh_cache` use
  same-open-file admission (#1764, snapshot ledger and tests). This does
  not protect L2-wave deletion during rebuild.
- `Country._evict_hashless_wave_caches` and `load_from_waves` (slots near
  country.py:5287,6486) evict script caches on a country miss (#479).
  `run_make_target` near country.py:6108 searches for output after a
  child exits and can return no output despite exit zero.
- Albania has six real script-only sample producers and no Makefile.
  `Wave.grab_data` can consume an existing wave cache, but a cold one is
  handed to the country-level legacy wave fallback.
- `local_tools.to_parquet` is the sanctioned atomic producer writer.
  No claim is made that the public filename survives between write and
  read. `tests/test_albania_cluster_features.py:121` is a second real
  full Albania caller that can share the same xdist cache root.

## 3. Definitions
Use STANDING.md, CLAUDE.md Cache Behavior, and Albania/`_/CONTENTS.org`.
Coverage manifests certify producer completion, not surviving row labels.
1996 EWS is not a declared wave. The 2003/04 panel design and the 2004
sentinel treatment do not exempt either from the six-wave sample contract.

## 4. Invariants
Do not weaken the coverage assertion, change weights or household and
cluster policy, assume the hosted missing wave, redefine legitimate empty
or absent results, or alter #479's stale-output eviction at large. No
protected retries, native inputs, credentials or shared caches.

## 5. Reuse
Use all six actual producer scripts, the actual Country/Wave reads and
writer, and the exact named test. Substitute invented operands only at
their source read boundary, and force the scheduler with two processes
and explicit barriers. Compare an unforced same-input run.

## 6. Limits
The protected failures on #1876 and pass on #1877 do not identify a path.
A reproduced route will be reported separately from hosted attribution.

## Verification

- OK (sections 2-5): exact #1876 code and the six actual Albania producers,
  on invented data in a no-stage configuration projection, reproduce
  5 observed/5 completed in one caller after a second ordinary default
  build unlinks its already-published 2002 wave. The named assertion fails.
  On the repaired code, the same ordinary eviction still occurs and the
  named assertion passes at 6/6. The second caller, unforced cold/warm, and
  subsequent full read are all 6/6. The invented legitimate typed-empty
  2003 wave remains 5 observed/6 completed and fails the original assertion.
- The new focused regression was red only for that publication gap on the
  base (1 failed, 3 passed). On the candidate, the full source-free selection
  was 226 passed under two loadfile workers. Zero-write, true empty,
  nonzero exit, sibling output, stamp-only, nested invocation, writer
  with/without footer metadata, and copy fallback were kept distinct.
- All six wave payloads and the country payload are exact across old/new
  unforced healthy and legitimate-empty controls, as are their footers
  excluding the new embedded hash. No native parity or hosted fix claimed.
- First adoption changes 556 country and 2,293 wave fingerprints
  (2,323 wave attempts, 30 unchanged unavailable), 42 transforms, and 21
  country framework-import digests. All 38 country selectors were measured.
  The tagged aggregate and the canonical writer are both in the closure.
  This is an invalidation census, not a count of files rewritten.
- The private scope protects sanctioned direct-script publications from the
  ordinary wave-cache eviction proved here. It is not a lock, general
  cache purge protection, source-drift proof, Make-recipe repair, or
  guarantee on launchers that do not preserve the direct parent PID.
