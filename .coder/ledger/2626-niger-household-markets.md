# Prior-art ledger for GH #2626

Search tier used — ripgrep and git history at 11b02eb7ae.

## §1 Task

Use the recorded first-visit department and region for 2014–15 Niger
household markets. Continue to use the original grappe as the design
key. A mover can report a different department.

## §2 Existing machinery

| Symbol | Source | Check |
|---|---|---|
| `Wave.column_mapping` and `Wave.grab_data` | `lsms_library/country.py` | A list of per-file overrides builds each input on the same keys and concatenates them before the subframe hook. |
| `i` | `Niger/_/niger.py` | `test_niger_2014_15_extension_key.py` pins GRAPPE, MENAGE and EXTENSION. |
| `df_strate` | `Niger/2014-15/_/mapping.py` | `test_gh812_ehcvm_strata.py` checks reduction by grappe and refusal on disagreement. |
| `Country._add_market_index` | `lsms_library/country.py` | Prefer the household field. Consult the cluster if missing. See `test_add_market_index_keeps_unlabelled.py`. |
| `Country._valuation_geo` | `lsms_library/country.py` | Uses cluster geography for prices independently of the household market index. |
| `Region` and `District` | `Niger/_/categorical_mapping.org` | Both already handle all labels from the 2014 first cover, including the extra department. |

## §3 Definitions and conventions

See `STANDING.md` §3, `lsms_library/data_info.yml` and
`Niger/_/CONTENTS.org` on GH #679 and #812. The boundary note says
“Movers and split-offs keep their 2011 grappe as =v=.”
The first cover (ECVMA2_MS00P1, questions 10 and 11) records the
household's reported geography. The consumption modules' region follows
the draw. Neither identifies a place of purchase.

## §4 Invariants

See `STANDING.md` §4. The design cluster, roster, panel links, weights,
settlement type, strata and reported amounts remain intact. Apply the
country's panel ID walk once. Retain the cluster conflict report, other
surveys' market fallback and the GH #812 refusal on inconsistent strata.
Cover and welfare keys must agree one to one before the grappe-level join.

## §5 Reuse decisions

Use the existing variable mappings and shared key construction for the
two household files. The second subframe has a different grain. Merging
the cover by grappe would multiply household rows. Pair it inside the
first subframe on all household keys. Keep the standard stratum reduction
and household market selection. No special country branch in the framework.

## §6 Maintainer decisions

Use the first-visit household geography. Preserve the cluster and links.
Leave the second visit out of this selection. GH #2596 separately
addresses the first ECVMA wave.

### Phase 3 — verification

- Both inputs have 3,617 unique household keys. The value counts of
  EXTENSION are 3,478 / 77 / 62 for 0 / 1 / 2 on each. The formatter
  can turn a blank into zero or truncate a fraction. Check the raw
  answer on both sides before pairing the formatted keys.
- A multi-file read can pad absent columns with blanks. Require the
  welfare weight and both cover fields in the per-file selectors.
  A blank answer under an existing header remains eligible for the join.
- The first cover and the design cluster differ for four households
  on District and two of those on Region. Country and Feature show
  the same changed market assignments. The changes affect 16 / 6
  roster rows, 16 / 8 consumption rows and 94 / 29 food expenditure
  rows (District / Region).
- All 45 control comparisons and all five expenditure and valuation
  comparisons agree before and after the change. The selected district
  can affect user aggregates. Neither cover identifies a purchase site.
