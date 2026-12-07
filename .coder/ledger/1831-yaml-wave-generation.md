# Prior-art ledger — #1831 ordinary YAML Wave generation

Search tier is pinned Git and ripgrep on hosted
881d9bb0d07ea0af1f80825422c20930fcfe8063. Reuse
[STANDING.md](STANDING.md) and the pinned cache guidance in CLAUDE.md.

## §1 Task, restated

Do not certify ordinary YAML Wave output under a newer generation of
its declared inputs when a persistent change happens during extraction.
A stale Wave receipt can also yield an incorrectly cached Country
subset. Prefer the existing compensated refusal pattern for a detected
change. This is not a lock, an ABA solution, a shared cache rollout,
nor a guard for strict Make or the script path.

## §2 Existing machinery

- Wave.grab_data in lsms_library/country.py at 2386–2890 loads the YAML
  block, calls the existing warm cache gate, resolves the Wave
  column mappings and finalizers, then stamps a hash calculated inside
  the call to to_parquet after extraction. The actual Uganda 2010–11
  Sample organic input switch reproduces wrong generation in a real
  Wave, then ordinary Country, with an invented CSV.
- Wave.resources at 1717–1724 reloads data_info.yml. Wave._input_hash at
  1793–1936 already captures that YAML's content and declared source
  fingerprints plus the build inputs and transformation closure.
  Existing [#1288 default country snapshot](1288-default-publication-input-snapshot.md)
  compares before and after, then retains its original digest, but
  only on the selected Country publisher path and declared siblings.
- Wave._read_l2_wave_cache at 2276+ serves warm, legacy and degraded
  receipts with the existing behavior. build_drops and #675
  availability/healing tests in test_gh1051b_multifile_healing.py and
  test_gh1051e_input_lineage.py cover successful degraded builds.
- Country.load_from_waves accepts a declared successful Wave empty as
  coverage even without a Wave artifact. Its ordinary fallback catches
  particular errors, not a dedicated Wave generation refusal.
  errors.py defines WaveWorkerError, used by the parallel relay
  when an exception cannot be deserialized. A module-level dedicated
  exception is pickleable and outside the retry/fallback classes.

## §3 Definitions and country invariants

- Read Uganda _/CONTENTS.org at 47–77 and #689/#1459, including its
  GPS, weights and historical TODO/WAITING notes. The fixture's
  2010–11 v uses the 8-digit frame EA obtained from the released
  location key, not the distinct design PSU ea or its ranking.
  Later v can represent parish/location, while ea is the design
  sampling unit a household can carry after moving. Preserve all
  source keys, v, weights and derivation tags. The existing notes
  on orphan geo rows, no 2019 GPS, strata, and panel weights do
  not authorize changing any country output or route here.
- Use the existing content generation, not mtime. The current
  source_fingerprint represents a missing source explicitly as
  missing metadata; a missing declared source does not make the
  whole generation None. Keep all #675 materialization semantics.
- A warm hit adds no input-bound write probing. LSMS_NO_CACHE still
  bypasses YAML Wave cache publication; a script never starts this
  YAML-only guard. Preserve writer failures as existing best-effort
  warnings, separate from detected generation mismatches.

## §4 Invariants and limits

- After an ordinary YAML miss obtain the generation before extraction
  and then reread the YAML block actually chosen. This prevents keeping
  an earlier YAML A read if the initial hash already observes B.
  If the block disappears or if no pre-generation can be established,
  refuse rather than selecting a different producer or writing hashless.
- Recompute after the frame is built, including valid empty results,
  because Country can certify a completed Wave even when no Wave
  artifact would be written. Refuse a mismatch outside the ordinary
  I/O warning or legacy fallback paths.
- Stamp only the captured generation. A change after comparison may
  leave an A-stamped Wave file that is stale under B, not an artifact
  newly certified under B. This is not a fix to a Country publisher
  race *after* the guard, concurrent coverage, rebound source
  descriptors, ABA or mutation not reflected in the hash.

## §5 Reuse decision

Extend the #1798 compare-before-stamp shape at the single YAML Wave
cold call site. Use the same hashing, resource parser, authorization,
cache gates, and output code as before. No global schema flag and no
degradation policy, build registry exclusion or data configuration edit.

## §6 Verification

Exact stock and successor source-free controls: persistent Org switch,
YAML reload before hashing/consumption, a post-check swap retaining the
old footer, clean A/B, warm fetch without extraction, fresh Country
recovery, no-cache behavior, stable empty/degraded and script paths.
A truly unavailable fingerprint must never produce a hashless
managed artifact on the new guarded path. Quantify conservative code
fingerprint movement without opening actual caches or native input.
Independent review and hosted authorization remain separate.

### Reread disappearance follow-up

The new second resource load, after capturing the starting Wave hash,
uses the existing Wave.resources property. That property first checks
existence and then opens data_info.yml. A removal between those calls
produces FileNotFoundError, which the ordinary Country Repo branch
interprets as unavailable storage and may retry. Protect only the
new cold reread: chain the original FileNotFoundError into the same
WaveInputGenerationError used when a formerly selected YAML block is
now absent. Do not catch the earlier resource read, source acquisition,
ordinary writer errors, or configure Country to handle FileNotFoundError
differently. Force the file disappearance after the reread existence
check, not after initial route selection or before the existence check.
Retain the earlier Wave product as the parent of the private successor.
