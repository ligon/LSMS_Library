# Prior-Art Ledger — #1737 Senegal household input columns and units

**Search tier** — Git, ripgrep and Python, at `60ea6d443`. GitNexus and the
shared ledger skill are unavailable. Follows the repository README, TEMPLATE
and STANDING, and the later sections of `1483-senegal-own2021-adapter.md`.

## §1 Task, restated

Identify what escapes the 2021-22 household 16B adapter into Senegal
`plot_inputs` and Feature. Test the existing EHCVM label lookup for the two
acquisition columns. Keep decisions on the published columns and any new
alias separate from this lookup. No changes to quantities or to #2485.

## §2 Existing machinery

Paths below are under `lsms_library/`, with Senegal relative to `countries/`.

| Code or record | Role and reuse |
|---|---|
| `country.py:2392`, `source_access.py:321–399`, `docs/guide/country.md:164–225` | `Wave.sources.files()` binds one 16B file per wave. `uses()` indexes YAML and finds no 16B uses here. `read()` preserves all source rows, original codes and pre-decode payment fields. See `tests/test_source_access.py:187–201`. |
| `Senegal/_/s16b_2021.py:18–23,43–60,89–122,134–182` | Keep the full raw inverse, separate cards, nullable diagnostics, selected-row refusal and collision guards. `tests/test_senegal_1483_s16b.py` exercises all of these and fixes the exact local registry at lines 623–647. |
| `Senegal/2021-22/_/plot_inputs.py:19–37`, `mapping.py:476–496` | Two callers of the projection. Only the wave writer needs the public acquisition labels. The second caller reconstructs evidence for #2343. |
| `ehcvm.py:2264–2345`, `s16b_corrections.py:320–420` | #2343 needs the household, slot and reported total. #2214 verifies corrected values and restores filed fields. Covered by the respective manure and correction tests. Keep both before any public projection. |
| `Senegal/2018-19/_/plot_inputs.py:106–111,179–184`, `Burkina_Faso/2021-22/_/plot_inputs.py:23–28` | Reuse the acquisition-only label step. See ledger #1740. Burkina declares 14 raw fields at `_/data_scheme.yml:509–551`. Mali selects a subset after checks in `_/s16b_header_adapter.py:67–106`. |
| `Mali/_/mali.py:1019–1038`, `Mali/2021-22/_/plot_inputs.py:94–95` | #2299 uses a local rule for a shared use/acquisition card and a documented printed spelling. Senegal has different cards, so the Mali cart ruling cannot supply the missing Senegal equivalence. |
| `ehcvm.served_unit_labels` (483), `country.py:2316,5795`, `categorical_mapping/u.org:29–42`, `Senegal/_/categorical_mapping.org:326` | Apply the existing merged vocabulary. Only the global table names Kilogramme. Neither declares a cart equivalence. See `tests/test_gh1454_served_unit_fingerprint.py`. |
| `country.py:2213,6298,13940`, `feature.py:1110–1183,1455` | Reuse required/optional distinction, actual finalization and assembly. Check optional all-null elision, currency, level aliases, sample and panel walk. |
| `quantity_audit.py:1125–1183`, `transformations.py:9565,9782`, `crop_expenditures.py:230–242,292` | Compare the purchase screen, seed and nitrogen transforms. Crop expenditures require local rules absent in Senegal. |

## §3 Definitions and conventions in force

- STANDING §§3–4, CLAUDE “Canonical Schema”, “Data Access”, “Panel ID
  Transitive Chains” and “Cache Behavior”. See `data_info.yml:241–277,398,494,4155–4202`
  and `Senegal/_/data_scheme.yml:246–287`.
- `Senegal/_/CONTENTS.org:1362–1441,1577–1613,1969–1992,2010–2016,2043–2056`.
  “Keep the household totals and each field's own labels, subject to the
  individual corrections in GH #2214.” The release and printed menus differ.
  “2021-22 serves the payment twice, and both are kept”.
- See `2343-manure-total-98.md`, `sweep-ehcvm-payments-20261223.md` and
  `sweep-ehcvm-sack-units-20261224.md` for the later rulings.

## §4 Invariants and assumptions

- STANDING §4. Keep q02 membership and identity on the native household and
  slot. Missing used units have the existing sentinel. Acquisition units may
  be missing. No conversion, substitution between roles or allocation to plots.
- Preserve every reported operand after the existing missing-code policy.
  Compare default reads with source access using `missing_codes=False`.
  Preserve #2214 and #2343 derivations even where served and filed values differ.
- `Used` is the selected q02 alias. All seven check columns are false on
  accepted applications and missing on the earlier wave. #2463 made them
  nullable. An unlisted selected answer still stops publication.

## §5 Reuse decision

Use `served_unit_labels` at the later wave boundary, retaining the pure
adapter for the all-row inverse and derivation reconstruction. No new table,
classification or shared code. Compare the present column union with optional
declarations and narrower projections privately. A new row in the country
`u` mapping could affect unrelated tables.

## §6 Open questions for the human

Should the existing transport, including the three free-text fields, be
declared, or should selected fields move to source access only? Any removal
needs an explicit compatibility decision. What evidence supports identifying
the two acquisition cart labels? Hold that alias and all sack decisions.

### Phase 3 — verification

- All 212 selected offline tests passed, including three new regression tests.
  The nine modules also contain 176 held-source tests, explicitly excluded.
  An additional 21 offline source-access tests passed. Both source
  inventories resolved their 16B sidecars. As a positive control, the
  declared lookup found six sample mappings per wave on the covers.
- On two invented waves through both drivers and parquet, the public APIs
  agree on 38 columns. Ten local declarations, the global `Derivation`, 19
  source fields, seven nullable checks and `Used` account for every column.
  Only the two acquisition units changed. Reusing the merged vocabulary
  changed neither the purchase screen nor the seed or nitrogen outputs.
- Optional declarations preserved every cell and dtype in the simulation.
  With a Burkina Faso comparator, 14 raw names still enter the union even
  after projecting all of Senegal’s raw fields out. Declaring the current
  set is a contract choice. Removing the raw payment conflicts with #2214.
- The wave module participates in all 21 local scheme fingerprints
  (`country.py:2592–2623`). Earlier wave hashes stayed fixed. No caches
  were cleared. The separate private verifier needs the authorized reader
  for the two releases. No held-source outcome is claimed here.
