# Prior-art ledger for #1529, Niger 2011–12 crop cycle area

**Search tier used** — ripgrep and git, including the history of #1961 and #2248.

## §1 Task, restated

Exercise the 2011–12 `crop_production` script without survey credentials.
Reconcile the comments and schema note for `cycle_area_native` with the
later missing-code decision in #2161. The survey window remains disputed.

## §2 Existing machinery

| Symbol or file | Use | Coverage |
| --- | --- | --- |
| `Niger/2011-12/_/crop_production.py` | Sections 2E and 3E, line keys, exact repeats and dry-season cycle totals | Real sources in `tests/test_gh1529_niger_3e_cycle_area.py` and #1462 |
| `local_tools.get_dataframe`, `missing_codes.apply_on_read` | Source-specific missing codes before the script sees the frame | #2161 and source-backed checks |
| `Niger/_/niger.py::_finish_crop_production` | Common tail, nullable numeric dtype | Synthetic `TestTail` |
| `tests/test_gh1045_niger_harvest_start.py` | Generated labelled Stata inputs, isolated script execution | Niger 2014–15 |

## §3 Definitions and conventions in force

See `STANDING.md` §§3–4, `lsms_library/data_info.yml` under
`Columns.crop_production.cycle_area_native` and `Niger/_/CONTENTS.org`
(R37(a), #1529, and its later qualification under #2161).
The entry for `as03eq08` in `Niger/_/missing_codes.yml` governs decoding.

## §4 Invariants and assumptions

Preserve the native line, the distinction between section 2E parcel and
3E household-crop rows and the per-cycle area even when the harvest is
expanded. Under #2161, 999 decodes as missing. Both zero and 99 remain.
Keep the logical source path intact through reader dispatch. Exercise the
production reader without reading either microdata or credentials.

## §5 Reuse decision

Reuse the real wave script, reader, missing-code policy and common tail.
Extend the #1045 generated-source approach by substituting the physical
blob path only. A pre-decoded frame would skip the policy under test.

## §6 Open questions

The first-cycle versus average-area conflict and any additional native
fields still require a separate decision. No yield or parcel link is implied.

### Phase 3 — verification

Pending the isolated test and integration checks.
