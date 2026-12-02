# Prior-Art Ledger — GH #1913: country as a market when geography is absent

Inherits [STANDING.md](STANDING.md). Search tier: git + ripgrep.
Baseline: #1916 head `572500dfb`, which adds the cluster-grain market path.

## §1 Task

When a country has no available market geography, `market=<column>` serves its
rows with the survey-country name as `m`. The Country and Feature results
disclose the fallback. This is the maintainer's ruling in #1913.

## §2 Existing machinery

- `Country._market_lookup` loads wave `cluster_features`, dispatches through
  the existing Country-script fallback when needed, and returns a cached
  `(t, v) -> m` lookup. The cold and warm paths, missing requested columns,
  and genuine errors are covered by `tests/test_gh1440_cold_market_loader.py`
  and `tests/test_gh1440_market_mapper_parity.py`.
- `Country._add_market_index` resolves household labels from `sample` before
  the cluster lookup. On cluster grain it keeps `v` (see the #1909 ledger).
  Partial label gaps reuse the Site I warning and strict controls in
  `tests/test_add_market_index_keeps_unlabelled.py`; sample read refusals
  use `tests/test_gh1592_market_sample_refusal.py`.
- `Feature._ATTRS_CARRIERS` captures metadata ahead of concat and reattaches
  it only for countries in the assembled result. The `labels_unmatched`
  entry shows how a flat Country record becomes a per-country Feature record.

## §3 Definitions

- See [STANDING.md](STANDING.md) §3 and CLAUDE.md's cluster identity section for
  `v`; see the #1909 ledger for the placement of `m` at the two grains.
- GhanaSPS and Panama both provide `v` via `sample` and have neither a
  `Region` in `sample` nor declared `cluster_features` (their
  `_/CONTENTS.org` release-audit entries). GhanaSPS does have partial
  `sample.Rural` geography. A fallback is a grouping label for the requested
  column, not a substitute source of observed geographic values.

## §4 Invariants

- See CLAUDE.md, "A Failure Must Not Read as Absence". A refused read and a
  requested column missing from populated `cluster_features` remain errors.
- Preserve actual sample labels and keep partially unmatched rows under the
  existing null-label policy. Returned payload, order, and the cluster-grain
  `v` do not change. The change runs after read without changing parquet
  content or fingerprints.
- Preserve diagnostic evidence even when several countries are assembled.

## §5 Reuse decision

Extend the existing lookup with a distinct clean-absence result. Reuse the
existing household/cluster indexing and Feature attrs carrier. Use a named
warning for the intentional fallback and aggregate it over kept countries.

## §6 Scope

The rule applies when `cluster_features` has no data and there are no actual
household labels for the requested column. Existing geography with a missing
requested cluster column stays under its current error contract.

## Verification

- OK (§3–§4): absent/empty wave lookups take the intentional fallback;
  failed reads, a missing requested column in populated geography, and an
  empty country loader superseding a populated wave preserve their errors.
  Existing household labels and nulls on unmatched rows are retained.
- OK (§2, §5): market attaches after read through the existing grain paths.
  The Country result identifies the fallback; Feature carries those records
  forward from its kept operands and emits one named fallback warning.
  Existing wave diagnostics still report undeclared geography inputs.
- Targeted cold-loader, mapper, cluster-grain, sample-refusal, partial-label
  and API-doc tests passed in the Savio image, in a private root and network
  namespace (113 tests on this tree). These checks use synthetic providers.
