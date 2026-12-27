# Malawi crop and unit text in the 2024–25 releases, #1724

Used ripgrep and Git at `5d46293a5`. GitNexus was unavailable.

## §1 Task

Compare the two v01 releases on the same rainy-season plots. Check where
the ranked fields and the separate panel field agree with Module G. Verify
what the existing harvest and sale tables do with unit text. Keep all
decisions on crop identity, routing and ownership unchanged.

## §2 Existing machinery

| Source | Reuse |
|---|---|
| `1724-malawi-modern-rainy-crop.md`, `1724-malawi-crop-text-provenance.md` and `1724-malawi-2024-perennial-reconstruction.md` | Separate rainy G/I, perennial P/Q and the earlier crop-text rule |
| `Malawi/_/malawi.py`, `_crop_2024_covers`, `_crop_2024_select`, `_D20_SLOTS`, `_D20_TEXTS` | Compare the omitted copies separately from the owned records |
| `Malawi/2024-25/_/crop_production.py` and `tests/test_gh1724_malawi_modern_crop.py` | Existing synthetic coverage of native crop codes and G/I unit labels |
| `2457-malawi-crop-other-unit.md`, `_unit_codes` and `tests/test_gh2457_malawi_crop_unit_text.py` | Check released rainy code-13 answers alongside the existing kilogram tests |

## §3 Definitions and conventions

See `STANDING.md` §3, Malawi `CONTENTS.org` and the joint agriculture
enumerator manual pp. 11 and 19. D20 lists planted crops by plot and G
uses that plot list. A rank, a crop code and a unit code have different
meanings. Module I contains household sales. The five ranks in D20 do
not designate individual write-in fields.

## §4 Invariants

See `STANDING.md` §4 and #1704. The IHS6 half owns the 815 interviews the
releases share. Retained panel households use their own current key. Keep
the complete interview even where the other release differs on a field.
Do not infer a crop from a write-in or an export position. Keep answers,
household keys and coordinates out of reports and assertion messages.

## §5 Reuse decision

Use existing readers and the cover bridge. Check numeric fields, aggregate
text presence and equality, and the actual served unit labels. No new
resolver or product changes. The two-text ruling and dry-season exclusion
remain in force. The #2457 decision superseded the earlier G/I unit hold.

## §6 Open questions

R41 still requires an authoritative panel v01 export definition and
write-in binding. Four paired positions can establish what happened on
these four shared plots only. The retained panel plots have no second
release for the comparison.

### Phase 3 — verification

On `a2c557881`, all 216 tests passed without skips in the new
`test_gh1724_malawi_d20_sources.py` and the existing #1724 modern crop
and code 49, #1228 cowpea label, #2457 crop unit text and #856 Malawi
unit text modules. The aggregate checks include all 36,405 G harvests
and 8,786 I sales, using the country ID walk for retained panel records.
Build fingerprints matched development across 601 country tables, 2,578
wave entries (including 30 null in both), 56 transform entries and 38
framework entries. The full repository suite was outside this check.
