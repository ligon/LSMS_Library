# Prior-Art Ledger — Malawi IHPS 2024 stratum spellings (#1577)

Git and ripgrep search at `e80d40a56`, the geographic-proxy and remapped
label branch. Paths starting with `M` refer to
`lsms_library/countries/Malawi`. No GitNexus index was available.

## §1 Task

Move the six 2024–25 Panel-cover spellings to the country's `strata`
table as directed on 2026-12-27. Keep the producer classes, their 2013
display labels, the strict spelling check and the entire public sample
unchanged. The single and component sampling records belong to separate
work.

## §2 Existing machinery

| Source at base | Role and evidence | Decision |
|---|---|---|
| `M/2024-25/_/data_info.yml:170–219` | Panel-only overrides, IHS6 district mapping and hidden copy link | Use the same named lookup on the two Panel outputs |
| `M/2024-25/_/mapping.py:151–213` | Local dictionary, custom rejection and transfer of refreshment records (#1577, #1704) | Keep rejection and transfer, move the dictionary |
| `lsms_library/country.py:2661,2776` | `Wave.column_mapping` composes the target's formatter with a resolved lookup, including in file overrides | Reuse |
| `lsms_library/local_tools.py:2922` | `df_data_grabber` applies a function before a dictionary. Unknown dictionary keys pass through. A missing column in a multi-file read can be null on the function path. | Guard the released values before lookup |
| `lsms_library/country.py:5727,14002` | Country-wide matching by column name and within-wave normalisation of two weight columns | Check all waves and all weights |
| `test_gh1577_malawi_2024_panel_strata.py`, `test_gh1288_malawi_modern_formatter_source.py` | Validate the panel rules, missing inputs and live categorical sources | Exercise the actual YAML mapping with invented data and verify the held sources |

## §3 Definitions and conventions

See `STANDING.md` §3, `CLAUDE.md` on categorical mappings and failures,
`lsms_library/data_info.yml`, `M/_/data_scheme.yml:58–75` and the sample
skill. The recorded panel strata use region and urban/rural status. An
underscore separates the two parts on the 2024 cover and the IHS3-panel
follow-up of 2013 uses a spaced hyphen. The default IHS6 field remains
the district.

## §4 Invariants

See `STANDING.md` §4, `1577-proxy-and-remap.md` and the #1577 country
notes. The 1,948 retained panel records carry both stratum columns. The
815 shared interviews retain IHS6's district and carry the IHPS value
in `ihps_strata` beside `ihps_weight`. The latter keeps the released
scale. Reject unrecognised spellings before dropping any copy. Keep the
IHS2 stratum proof and all earlier district or panel labels.

## §5 Reuse decision

Use `mappings` for both 2024 panel fields so the spelling exists before
the refreshment transfer and in the wave parquet. The explicit reference
also reaches `ihps_strata`, which auto-discovery by `strata` cannot do.
The ordinary country-level mapping is safe only because the six source
labels are absent from the other served strata. Check this at the base
and compare all output cells.

## §6 Open questions

None for the spelling change. No additional metadata, derivation,
weighting or market rule is implied.

### Phase 3 — verification

- Compared `e80d40a56` and `7b429a990` in fresh isolated roots. The held
  cover's six value labels match the codes on all 2,763 panel records.
  The 1,948 retained records agree with the 2013–14 labels on all 51
  retained EAs. The 815 shared records carry their panel values in
  `ihps_strata` and the IHS6 district in `strata`. The remaining 12,073
  IHS6-only records keep a blank `ihps_strata`, as do all earlier rounds.
- The raw source matches `ihps_weight` exactly. The ordinary and panel
  weights reproduce their separate within-wave normalisations. A first
  private check compared the ordinary weight to the unscaled source.
  Repeating with the existing mean-one rule verified the arithmetic.
  The before/after checks allow no differences in any weight.
- Sixteen whole-frame fingerprints agree across all columns, nulls,
  types, keys and values in the wave build before finalisation, cold
  one-wave read, all-wave Country and singleton Feature and each of
  their six subsets. All 71,954 records match. Cold and warm reads agree.
- With a country-level table, the 30 Malawi country entries and 180
  Malawi wave entries have new build fingerprints. No other country
  or shared build or import fingerprint changes.
- The pooled-first cold and warm repeat matched all 15 applicable
  fingerprints. The API audit passed. With `python -m pytest -n 1
  --dist=loadfile --timeout=1200 --timeout-method=thread`, 100 tests
  passed across the Malawi #1577 and sampling checks, sample component,
  #1288 formatter and refresh hooks, #1136 and #1275. No suite-wide run.
