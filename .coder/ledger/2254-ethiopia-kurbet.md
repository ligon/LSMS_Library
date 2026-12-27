# Prior-Art Ledger — GH #2254, Ethiopia 2013–14 harvest and use units

**Search tier used** — ripgrep and git history (AGENTS.md fallback, GitNexus unavailable).

## §1 Task, restated

Keep W2 code 6 as Kurbet in Ethiopia's registered crop_production and
crop_disposition. Retain each recorded amount, survey kg and field estimate.
Check the impact on all consumers of the unit label and kilogram ladders.

## §2 Existing machinery

| Symbol | Path at development 5d46293a5 | Use and test |
|---|---|---|
| _clean_unit_label | Ethiopia/_/ethiopia.py:1398–1468 | Title-cases recorded labels and applies synonyms. Remove one unsupported synonym from 2eb260200. |
| Harvest and sales units | Ethiopia/_/ethiopia.py:2401,2569,2588,2736,3615,3753 | Reuse existing cleaner. GH #2124 checks estimates against the recorded rows. |
| _answers | Ethiopia/_/ethiopia_crop_disposition.py:399 | Applies the same helper to uses with a recorded unit. Preserve u_native and the positive recorded kg. GH #2125 checks the underlying boxes. |
| Factor and auxiliary unit labels | Ethiopia/_/ethiopia.py:1645,4107 | Reuse the same decoding. GH #2194 preserves auxiliary values, including blanks. |
| harvest_kg_factors | lsms_library/transformations.py:7063 | Reuse unchanged. tests/test_ethiopia_shipped_factors.py pins the declaration, shipped counts and totals. |

## §3 Definitions & conventions in force

- STANDING.md §3, lsms_library/data_info.yml:197,209,2454,3265 and
  Ethiopia/_/data_scheme.yml:219,329 define the two grains. Harvest u is
  part of the key. Disposition u is a column.
- Ethiopia/_/CONTENTS.org, GH #2124 and GH #2194, records the separate
  estimate and auxiliary code fields. The note “Whether =KURBET= is a
  quintal at all is open” conflicts with the code's “ESS W2 alias of
  Kuintal/Quintal”. The 2013–14 post-harvest questionnaire (PDF pp. 4,
  11, 12, 16) lists the two units separately.

## §4 Invariants & assumptions

- STANDING.md §4. The released W2 factor file has no row for unit 6.
  The three harvests have no auxiliary unit code. The field estimate is
  a separate answer and cannot establish a conversion.
- Test the three harvests and all 176 uses from the released sources.
  Keep the historical combined checks and pin the two components.
  Include controls for actual quintals, other waves and unaffected uses.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| u | Extend the tests for the existing cleaner | Its title case already returns Kurbet before the synonym substitution. |
| kg, values, factor sources | Reuse | The current ladders honor survey kg and require evidence for a conversion. No new unit weight is warranted. |

## §6 Open questions for the human

None. On 2026-12-27 the maintainer authorized the split on all affected records without a substitute mass.

### Phase 3 — verification

- _clean_unit_label — OK (§§2–5). Removing only the synonym changed the
  unit on exactly three harvests and 176 uses across all five waves.
  The native answers, estimates and 4,157 conversion entries matched
  frozen development under the unchanged Country and Feature contracts.
- The GH #2124 and shipped tests — OK (§§3–4). A separate source replay
  matched the three section 9 keys. The default, shipped and price-implied
  options no longer give those rows kilograms. Every other row of each
  factor result matched the base. The historical combined figures are
  still tested alongside the split.
- The GH #2125 tests — OK (§§2–4). Source replay uses section 11 Q10 and
  section 12 Q10a, including two rows on repeated holder-crop keys.
  All 176 retain their recorded weight and amount. Both 2013–14 valued
  returns, with and without the label-keyed factor table, matched the
  base after the authorized label change.
