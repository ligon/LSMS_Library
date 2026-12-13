# Prior-art ledger — #1696 Mali 2018–19 S16A Wave receipt pilot

**Base:** `6ba4251b115d1c28087c65b13676f4b7c5e62aa9`. Search tier is exact Git and
ripgrep. Inherits `STANDING.md` and the Mali parcel-input and manure/pesticide
ledgers. Grounded against the live #1696 disposition and the independently
sealed seven-member `fertilizer-1696-s16a-proof.a1Kc0iDF`.

## §1 Task, restated

Bind each actual 2018–19 Mali Wave `plot_inputs` parcel operand and
`plot_features` area operand to the S16A input its builder decoded. A receipt
can prove a paired source/key vocabulary at this Wave scope only, and must be
transported by the actual writer/reader. Never use it to allocate a household
answer, infer grain, or change `fertilizer_rate` here. Historical, unknown,
out-of-cell, and unsupported reader routes cannot manufacture a receipt.

## §2 Existing machinery

- `Mali/2018-19/_/{plot_features,plot_inputs}.py` are the two literal S16A
  owners. The first asks `get_dataframe` for numeric codes, the second for
  categorical labels. The latter reads S16B separately with the established
  household adapter. Existing `test_1696_dap_catchall_nitrogen.py`,
  `test_gh1696_mali_s16a_parcel_inputs.py`, and
  `test_gh1696_mali_s16a_manure_phytosanitary.py` ground the grain and data.
- `local_tools.get_dataframe` owns decoding, fallback, label/encoding fixes
  (including #805), null audits and the accepted DVC L1 stream. The L1 branch
  chooses the path through `_dvc_cache_path` and opens it just before `read_file`.
  Its generic body is fingerprinted, as is `df_data_grabber` which calls it.
- `local_tools.source_fingerprint` fingerprints a declared sidecar for cache
  generation, not the decoded input. `_dvc_cache_path` identifies an existing
  location but does not attest the content used. Do not change either's meaning.
- `local_tools.to_parquet` publishes script outputs atomically, and
  `Wave.grab_data` / `_fresh_script_parquet` use the existing index-aware
  Parquet decoders. #1045 audit handling demonstrates safe cold/warm same-file
  delivery. JSON-safe `DataFrame.attrs` already persists in ordinary script
  parquets (root's pinned proof); unrelated attrs disappear in ordinary concat.
- `Wave.__getattr__` dispatches stock plot calls to `grab_data`. `Country` and
  pooled `Feature` need their own explicit carriers before concat. Not owners
  in this pilot.

## §3 Definitions and conventions in force

Use registered plot schemas in `data_info.yml`, and the exact `CONTENTS.org`
sections dated Dec 1 and Dec 6. `plot_id` for S16A is `s16aq02_s16aq03` inside
`grappe,menage`, not the S16B area fields, not a single prefix, and not a
household key. `Farm-level` is S16B and has no parcel area. A paired S16A source
receipt is an assertion about only those plot rows and the declared Wave key
vocabulary. It is not evidence about S16B, any other release, or another wave.

## §4 Invariants and assumptions

- Preserve stock row values, index, dtypes, ordering, known warnings, and
  unsupported/provider fallback behavior. Warm consumers do not read sources
  to invent a receipt. No second general decoder and no external service changes.
- Same declaration, basename or row keys is not proof: a replacement can carry
  identical keys and different observations. Distinguish actual source bytes.
  The record must describe the actual accepted decode, not a separately parsed
  sidecar or reopened data path. Never attach a positive record to an
  unverified cache, raw source or fallback route.
- Paired receipt semantics include an explicit schema/version and distinct
  operand roles. The pilot does not establish API support for arbitrary frames,
  scientific default routing, or any cross-wave behaviour.

## §5 Reuse decision

Reuse stock source admission, decoder/normalization, emit scripts, sanctioned
Parquet writer and Wave reader. Extend only if there is an honest same-input
observation seam. Reuse the established Wave DataFrame attrs transport; do not
add a second consumer metadata path unless tests show that transport fails.
If a stock-reader seam must be changed, quantify its cache blast radius before
product edits. Keep compare/validation private to this pilot's single cell.

## §6 Open questions and integration boundary

A simulation of only the stock reader body on the exact base re-keyed all 45
registered framework/aggregate fingerprints. The already sealed config-only
map composes these keys into 559 Country, 2,315 Wave-grid (1,336 declared)
keys across 38 registries. These are affected fingerprints, not measured
rebuilds. Do not release a metadata-only pilot as its own global rekey. If
the later pairing contract is adopted, coordinate with an already necessary
framework rekey rather than rolling this out separately. How a scoped receipt
is retained and validated for mixed, sliced and pooled Country and Feature
results is still open. Scientific default and protected integration remain
outside this candidate.

## Phase 3 verification

- Context-scoped DVC L1 observation — OK (§§2, 4–5). The existing decoder
  consumes a snapshot from the one selected blob open. The code records the
  full SHA-256 only after the canonical Stata decoder and stock null audit return
  and only when the bytes reproduce the observed L1 raw content address.
  Unsupported address schemes, bad inputs, local-untracked data, header-only
  reads, alternate decoders and nonselected paths leave no positive evidence.
  A repeated matching read that cannot be attested does not inherit evidence.
  On the first pilot, a correctly addressed synthetic Parquet object with a
  Stata-looking prefix passed the stock header guard and wrongly received a
  receipt after the Parquet decode. This is an observed regression control,
  not a hypothesized signature check. Bind receipt eligibility to the actual
  dedicated Stata branch, without changing how the stock reader serves the
  synthetic object.
- Two stock Make/Wave drivers, cold and detached warm — OK (§§1–5). Both
  roles attest the exact invented Stata input despite numeric versus decoded
  reads. Source A's cold outputs equal the stock typed payload after removing
  only the new private receipt. Source B has identical plot keys but different
  values and cannot look like the same paired input. A separate process
  reads two warm outputs without executing Make or opening any L1 payload.
  An existing unstamped Wave result remains unstamped. S16B rows are never
  the subject of the input receipt.
- Verification used invented files and normal type/axis/evidence assertions.
  No native payload, provider, general Country/Feature metadata behavior or
  protected gate was exercised.
