# Prior-Art Ledger - Burkina Faso #1710 stock asset labels

Inherits [STANDING.md](STANDING.md) and [the #1710 machinery ledger](1710-asset-aggregate.md).
Exact parent `38d7c9c8ec905077d7446bfadaf5483c5b151178`. Search tier: Git and
ripgrep, public DDI category metadata, and the sealed local counts-only census.
No survey file is an authoring input.

## §1 Task, restated

Implement the December 1 item-identity ruling for Burkina Faso's reviewed
stock-asset declarations. Update the local `harmonize_assets` curation so
Preferred does not collapse different within-wave items, and retain the old
effective coarse names in the opt-in `Aggregate` view wherever the old map
supplies one. Preserve EMC code identity, all default item payload, the asset
grain and currency. The shared #1891 warning is outside this rollout.

## §2 Existing machinery

| Source | Tested machinery to reuse |
|---|---|
| `country.py:3079`, `CLAUDE.md` country/category merge guidance | Row-additive local overlay on the global category table; local rows own their whole schema. Tests: `test_categorical_merge.py`, `test_categorical_mapping_resolution.py`. |
| `country.py:4744,4890,5177`, `feature.py:718` | Existing Preferred mapping, counts-only warning, and opt-in Value-only asset regrouping. Tests: `test_gh1710_asset_label_collision.py`, `test_gh1710_asset_aggregate_labels.py`, `test_gh1710_niger_asset_labels.py`. |
| `country.py:5612,10343`, `feature.py:105,157` | L2 cache hash and wave-manifest serve; unmatched passthrough metadata, strict option and Feature attrs. Tests: `test_gh1710_asset_aggregate_labels.py`, `test_feature_attrs_carriers.py`, `test_label_selection.py`. |
| `country.py:1790-1807,5282-5291`; `lsms_library/data_info.yml` assets | Source-key grain and conservative hashing of the whole local Org input. Pre-finalize parquets do not store the new labels, but editing that file still changes Burkina's build hashes. |

## §3 Definitions and evidence

- Grain is `(t,i,j)`; only `Value` is additive. Default stays an item
  view; age, price and quantity never become group measures. See parent ledger
  §§3-4 and `docs/guide/label-selection.md`.
- Burkina `_/CONTENTS.org` distinguishes legacy EMC 2014 from EHCVM and says
  catalog 6277 Cross_Section is still missing `s12` assets. This scope ends at
  catalog 6224 Panel for 2021-22. EMC uses its namespaced household identity and
  26 numeric codes, 201-226, with no authenticated code-to-name binding.
- The sealed census of the three original stock declarations found 50,461,
  42,215 and 20,275 payload rows with zero retained native key repeats or
  incomplete keys. Old Preferred collided on 0, 1,069, and 548 decoded keys;
  all affected EHCVM keys co-report Value on genuinely distinct native codes.
- The public `s12q01` DDI category cards (4290 V1102 and 6224 V953) each have
  45 codes. Their exact metadata hashes match those authenticated separately
  in the held headers. That agreement is about item dictionaries, not
  release or payload equivalence. The one raw-label difference is code 25:
  6224 qualifies the item as movable and 4290 does not. Keep distinct labels.
- The exact union of the two cards contains 46 strings. Existing local
  curation covers 45; code 40 (the compound recreational boat response) has
  neither a Burkina nor inherited legacy mapping and no detected payload
  in the census. Keep it verbatim and unmatched when an input contains it.
  Do not add a bucket by copying another country's coarse label.

## §4 Invariants

The Preferred mapping must be injective within each whole admitted card;
labels identifying compound responses continue to do so. Preserve order,
household representation, wave, individual payload, currency and existing
unmatched behavior. No EHCVM label or coarse edge is inferred for EMC. Do
not conflate distinct items across EHCVM waves by numeric equality. Keep
global mapping, other countries, reader code, survey files and declarations
unchanged. Any docs-only note is not used as a hash input.

## §5 Reuse decisions

- **Extend** Burkina's existing 45 local rows. The old effective Preferred
  label is the exact Aggregate target for each row. Reuse established literal
  translations from the accepted prior curation for exact French descriptions
  only, without inferring a Burkina category or coarse edge from Niger.
- **Reuse** Country and Feature serving, pass-through audit and Value-only
  aggregation unchanged. New tests use synthetic hashed L2 country
  parquets, not mocks of the serving route. Compare parent and candidate, test
  narrow/wide wave coverage, complete-card injectivity, unchanged non-item
  payload, old coarse-group Value (including zero versus missing), and EMC
  code pass-through/disclosure.
- **Reuse** the prior metadata-only fingerprint census. Check exact changed
  paths and test counts on pinned imports in privately isolated roots.

## §6 Scope remaining

Separate reviewer authorization and native/public verification are required
before any publication or warning retirement. No source claim is made for
6277 or for future assets labels present in neither admitted card.

## Verification

- **OK (§§2-5)**. The effective overlay keeps all 147 inherited rows unchanged
  and adds Aggregate targets for all 45 existing local keys, each the exact
  old effective target. The two complete source cards each go from 31 legacy
  labels to 45 distinct Preferred labels. Code 25 stays distinct between
  cards. Only code 40 lacks an old edge on either EHCVM card; all 26 EMC codes
  remain unlabelled. Preferred and Aggregate use the existing implementation.
- **OK (§§3-5)**. Same invented inputs served against exact parent and code
  commit through real Country/Feature warm caches in 24 arms. Full coverage
  retains all 143 rows and non-item coordinates, ordering, payload and
  dtypes. Legacy duplicates go from 42 excess rows to zero for Preferred;
  Aggregate has 101 rows matching the old Value sums exactly, including one
  zero and one missing group. Narrow and wide-to-subset cache paths agree.
  The 26-row EMC-only arm preserves all 26 numeric names and reports them
  unmatched in Aggregate. No cache bytes are rewritten on serving.
- **OK (§§2, 5)**. Neither exact-pin metadata pass opened source data.
  25/556 country hashes and 75/2323 wave hashes move, all Burkina Faso
  (25 in each of its three waves). 0/42 build-transform and 0/38 framework
  import fingerprints change. The Org mapping is conservatively fingerprinted
  even though these label selections run post-read.
- **OK (§6)**. 157 passed, one skipped and three deselected in the source-free
  asset, mapping and attrs regression band. `make api-audit`, generated-data
  method docs check and `git diff --check` passed. The tests prohibit joining
  Sample or building a wave. No survey weights are present in, or read by,
  the asset payload test. This is author-side verification, not independent
  native acceptance, an online integration run, or a final issue disposition.
