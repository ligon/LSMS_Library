# GH #1288 - Nigerian Sample pointer coverage

## 1. Task, restated

Make the five existing Nigeria script-path Sample builders' cache-input
declarations cover the exact stock files their existing Sample implementation
reads. The published sampling result must not change. This is separate from
the W5 interview_date feature and from the Malawi ownership memo in #1288.

## 2. Existing machinery

- Git and ripgrep are the search tier. Inspect hosted development 881d9bb0
  rather than mirror-only handoff history.
- lsms_library/local_tools.py:3648, scan_script_data_refs: finds complete
  supported source path literals in the actual Wave owner. Existing targeted
  precedent is tests/test_gh1288_nigeria_nonfood_sources.py (complete relative
  declarations and drift against existing effective readers) and
  tests/test_gh1288_malawi_source_literals.py (no unrelated script expansion).
- lsms_library/country.py:1793 and :5316, Wave._input_hash and
  Country._own_table_cache_hash: consume registered source generations through
  script refs and roll the distinct Wave keys into the Country key.
  Country._make_declared_inputs (:6378) is the existing Make declaration
  collection. It is not the only route by which this issue matters.
- Nigeria/_/nigeria.py:246-290 and :492-551: ROUND_COVERS and the current
  round_covers/sample_for_wave select the ownership table and read each
  visit's own household cover and roster. W2 uses one extra PP Agriculture
  cover. The labelled PH same-location path reads the same two own covers;
  it is not a separate data dependency or an interview-date substitution.
- All five existing Nigeria/<folder>/_/sample.py files call sample_for_wave
  with a literal folder but currently omit full input paths. Their shared
  helper is the product authority for ownership, geography, weights and
  per-visit labels. The 21 tracked role manifest in
  nigeria-1045-w5-public-sample-recon.HjEmeBkB/ confirms exact historic and
  current sidecars and stock replay scope without opening raw data.
- The source-only mutation witness
  nigeria-sample-1288-sidecar-control.j0eRM7Ol/ holds a clean and a one-nibble
  W5 PP pointer variant at the private date candidate with unchanged Sample
  implementation. 0/11 Sample keys move, while both W5 date Wave keys move.

## 3. Definitions and conventions

Inherit .coder/ledger/STANDING.md, CLAUDE.md and lsms_library/data_info.yml.
Follow Nigeria/_/CONTENTS.org Sampling Design and existing #1120/#1897 scope:
Country keeps all-wave Sample and the table's existing own-visit identity.
Two logical visits share each physical Sample script/parquet. A source used
in either of them affects both of that physical owner's Wave fingerprints.

## 4. Invariants

- Protect the ten own cover, ten own roster and one W2 PP supplemental roles;
  do not include geovariables, W5 clocks as a row rule, other survey modules,
  cross-visit prefill, new historical outputs or raw data.
- Do not change the Sample producer output, shared Sample cache policy,
  own-cover versus roster precedence, status semantics, label/weight mappings,
  KVP keys, the all-wave v-join or any core framework.
- Use verified complete script-relative literals and an anchored guard or
  existing tested way to make drift against the runtime ROUND_COVERS set
  explicit. Never scan generic dynamic string prefixes or parse raw data to
  discover metadata. Do not require a live nonignored data or cache file.
- Expected invalidation is the Sample graph, not every Nigeria table by
  assumption. Measure all affected Sample keys and check unrelated Nigeria
  and outside-country metadata controls. Do not claim a measured native
  incident, in-place repair, cache-file eviction, or protected validation.

## 5. Reuse decision and verification

Reuse the existing literal scanner, sidecar fingerprint and key collector.
Extend only Nigeria wave-local Sample declarations. Consider keeping shared
nigeria.py unchanged to keep other Nigerian keys stable. Confirm the exact
runtime role set for all five declarations, including the optional supplement
and reuse of existing own paths in the PH branch. Verify static/registry
parity and a narrow runtime guard refusal if declarations drift. In a fresh
private source-only negative/control, independently modify each role's valid
sidecar generation, assert the Country Sample key and each of that folder's
two logical keys change and unrelated folders/keys do not. Reuse an existing
generated Sample fixture at the unchanged producer seam for behavioral
parity instead of requiring a new survey replay merely to check declarations.

## 6. Open questions

No scientific policy question. On exact hosted development, the independent
source-only experiment nigeria-sample-1288-hosted-baseline.mTdVKvTP/ confirms
both findings. The copied W5 PP pointer change moved none of the eleven
Sample keys. The observed Make dependency collector returned an empty source
set before and after. These are separate observations. The existing stock
Sample Wave path remains a separate published behavior test; no native cache
or naturally stale output was observed.
