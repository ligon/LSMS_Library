# #1045 Mali 2017-18 crop month source labels

## 1. Task

Recover the months represented by three documented Stata value labels in
the own 2017-18 EAC-I seasonal crop harvest and cultivation operands.
Keep the existing month representation and every other rule in force.

## 2. Reuse

The two operands are already read with the default categorical decoding in
`Mali/2017-18/_/crop_production.py`. Reuse that read, existing cultivation
record selection, and the existing `Mali/_/mali.py:crop_production_finalize`
and `_month_num` for parsing, grouping and dtype. Use the public registry's
existing month type and the Kind 3 distinction in
[the calendar inventory](1045-calendar-inventory.org).
The local audit used pinned Git blobs and ripgrep through both script paths
and the common finalizer. See [STANDING.md](STANDING.md) for the shared
parser and source/output ownership baseline.

## 3. Source authority

Catalog 3409, `MLI_2017_EAC-I_v03_M`, DOI
`10.48529/0v50-h966`, matches the tracked 2017-18 `Documentation/SOURCE.org`
and identifies the exact two filenames held by the tracked DVC declarations.
The [own harvest codebook](https://microdata.worldbank.org/catalog/3409/variable/F26/V871?name=s7fq12b)
gives `eaci17_s7fp2 / s7fq12b` codes 2, 8, 12 the labels `f`, `Ao`, `d`.
The [own planting codebook](https://microdata.worldbank.org/catalog/3409/variable/F46/V1383?name=s11cq14b)
does the same for `eaci17_s11cp1 / s11cq14b`. Their published file counts
(1/42/5092 and 7/2318/1 respectively) are not served-row counts.

Mali `_/CONTENTS.org` records the same truncations for 2018-19 **roster**
birth months under #801. This does not authorize importing roster behavior
into crop parsing. Own 2014-15 [planting](https://microdata.worldbank.org/catalog/2583/variable/F12/V235?name=s1cq11b)
and [harvest](https://microdata.worldbank.org/catalog/2583/variable/F41/V1529?name=s3aq07b)
metadata does not list these aliases. EHCVM's crop months are structurally
null per the country notes and inventory. No conflicting decision found.

## 4. Invariants

Apply exact labels only to the two named 2017-18 inputs. Retain the stock
filenames and decoder options, row and first-record selection, flags,
amounts, units, sale attachments and derivation, unrelated date/duration
paths, sentinels and prior rules for malformed numeric operands. Keep
nullable integer Wave output and existing public normalization.

## 5. Verification

Hosted baseline `881d9bb0` ran the entire 2017-18 script with four
invented Stata files and the real default decoder. Both month operands
arrived as the three exact strings and lost all three at the finalizer.
Confirm the repair against that exact script with identical inputs,
asserting the two typed calendars, unchanged ordinary/full French,
missing, sentinel and unrecognized controls, and exact equality outside
the repaired cells. No native files or served-row incidence are asserted.

## 6. Remaining

This resolves those known operand aliases only. Fractional/nonfinite input
policy and generic Kind 3 migration remain separate. Do not infer wider
month, survey or release eligibility from these three labels.
