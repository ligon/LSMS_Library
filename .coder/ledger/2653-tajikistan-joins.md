# Tajikistan cluster keys and settlement labels, GH #2653 and #2651

Search used ripgrep, git history and an independent read of the code at
60ea6d443. The baseline is the standing ledger in this directory.

## §1 Task, restated

Keep the sample cluster key consistent across wave selections and
allow the same settlement names to identify markets for clusters and
households. Test both Country and Feature in ordinary cache order.

## §2 Existing machinery

| Mechanism | Reference and check |
|---|---|
| Key conversion | `local_tools.format_id` and the `idxvars` loop in `df_data_grabber`. See GH #819 and #891 for late joins and wider reads. |
| Value conversion | `sample.v` is an ordinary field in the four Tajikistan `data_info.yml` files. A country formatter already handles this distinction for Uganda in `_/uganda.py` under GH #196. |
| Market labels | `Country._market_lookup` can use the direct wave route with `_apply_categorical_mappings`. `_enforce_canonical_spellings` is applied to the returned table later. See the GH #602 and #1440 ledgers and the Rural spelling rule in `lsms_library/data_info.yml`. |

## §3 Definitions and conventions in force

Use `Tajikistan/_/data_scheme.yml`, `sample` and `cluster_features`, the
country notes on the 2007 Sughd interviews and `STANDING.md` §3. The
2007 weights cover 270 areas. Only 267 are present on the cluster
file in use. The region disagreement in the two 1999 files is GH #2647.

## §4 Invariants and assumptions

Keep every household, cluster, weight, stratum and original survey
answer. Preserve missing identifiers and leading zeroes. The 54
households from areas outside the 2007 cluster table still have
household settlement answers. The region decision and source coverage
stay independent of display spellings.

## §5 Reuse decision

Use the same cluster key formatter as the existing index path before
numeric concatenation can change the display. Limit settlement aliases
to observed forms in the country mapping. Check for changes in other
outputs before accepting either edit.

## §6 Open questions for the human

Report changes beyond canonical spelling or restored direct links for
review. Do not extend the coverage of the cluster file here.
