# Prior-art ledger — Panama ENV-97 long-nine candidates (GH #2051)

Search tier used — ripgrep and Git. Paths under `Panama/` are relative to
`lsms_library/countries/`. Inherits [STANDING.md](STANDING.md) §§2–4.

## §1 Task

Inventory the 1997 matches even when another signal takes precedence.
Identify which inputs reach the current Panama builders. Check the existing
food rule against the amounts served by key. Keep the question-level
interpretation open. No change to survey values or decoding is proposed.

## §2 Existing machinery and callers

| Source | Use in this review |
| --- | --- |
| `lsms_library/source_access.py:321–367`, `WaveSources.files` and `uses` | Tracked tabular paths and checksums, then declared file and variable pairs. Script selections need a separate check. |
| `Panama/1997/_/data_info.yml`, `1997.py` and `Panama/_/panama.py` | The cover owns the sample. The left join uses the supplementary factor for both weights. See [#977](977-household-weights.md). |
| `Panama/1997/_/food_acquired.py` lines 9–34, 52–66, 106–145, 150–246 | Eleven GAST-A inputs. Amount cutoff, unit 77, item mapping, repeated source flags, value-only purchases, prices and grouping. |
| `Panama/_/categorical_mapping.org` and `_/units.json` | Use the named `harmonize_food` table in file order and the unit translations. Three 1997 item codes appear more than once. The script's last assignment wins. |
| `lsms_library/local_tools.py:2506,4888`, `get_dataframe` and `format_id` | Read native codes, assigned value labels and decoded views. Match the producer's household formatting in memory. |
| `bench/sentinel_audit/signals.py`, `profile` and `_screen` | Use the tested precision-specific vocabulary, including numeric strings and promoted singles. See `tests/test_native_sentinel_audit.py`. |
| `bench/sentinel_audit/scan.py:158–168`, `census.py:94–132,534–546` | Inspect literal script references with `_script_sites`. Check all `code:` signals for four consecutive nines after removing the decimal point. The primary category can hide a match. |
| `tests/test_gh1992_malawi_food_units.py` | Exercise the actual wave script on invented records via `runpy` with the package reader replaced for this test. |
| `tests/test_panama_777.py`, `tests/test_gh1983_mali_food_live.py` | Existing unit and expenditure control, and precedent for paired amount checks. Mali's eligibility decision applies to Mali. |

The registered consumers are the `sample` declarations and the
`food_acquired` script. The dynamic `regional_data` helper in
`Panama/_/panama.py` has no caller in the reviewed path. The nutrition
script has no registered table. `Panama/_/Makefile:10–14` and
`Country._FOOD_DERIVED` identify the three food derivatives as runtime views.

## §3 Definitions in force

- See `CLAUDE.md` sections “Data Access”, “Missing-value codes in source
  files” and “Derived Tables”, and `lsms_library/data_info.yml` for the
  canonical food axes. The 15-day window is recorded as `config-comment`
  in `Panama/_/recall.yml`. The monthly `ga109a` overlaps `ga110a`.
- [#1983](1983-missing-codes.md) §§4.3–4.4 and `Panama/_/CONTENTS.org`
  section “ENV-97 ships at =.dta= format 104/105” document the format
  evidence. The historical typed count is 7,226,527 in 2,181 double
  columns. A reader null alone identifies neither storage type nor reason.
- Under #1983 each decision needs a file, variable, exact code and evidence.
  Preserve categorical answers. Bare NR needs review. Neither an observed
  maximum nor a display format establishes a questionnaire instruction.

## §4 Invariants

- Use the package reader and metadata. Compare candidate positions and
  reader nulls across reads. Keep aggregate reader observations separate
  from the historical typed inventory. Never infer a skip from a null.
- Test each bound match against the actual threshold. Unit 77 removes
  quantity even below the threshold. Preserve payments independently.
  Lowercase `value` is a survey unit. Capital `Value` is a construction
  when unit and quantity are missing. See [#777](700-777-landing.md).
- Keep source keys and comparisons in memory. Publish reviewed aggregate
  counts only. Do not equate raw matches with delivered losses.

## §5 Reuse decision

Keep the reader-based census in the repository test alongside the delivery
check. This permits reuse of the bench profiler without shipping a second
reader, a copy of the vocabulary or a library dependency on the bench tree.
The new comparison is specific to the 1997 food mapping and its paired
measures. An exact-value scan of transformed tables cannot test it.

## §6 Remaining evidence

For each candidate, establish the question, unit, original entry layout,
scale, allowed values, routing instructions and exceptions before deciding
its meaning. The country notes list five blank forms. No separate original
entry layout or coding manual was located in the tracked 1997 inventory.
The 2008 decision in #2161 does not adjudicate these 1997 fields.

### Phase 3 — verification

- `env97`, `_bindings` and the synthetic wave test — OK (§§2–4).
  The manifest covers the 17 reviewed inputs. Five distinct sample pairs
  and eleven selected food fields account for the current bindings.
- `_long_nines`, `_positions`, `_check_reads` and the screen and inventory
  tests — OK (§§2–5). All 28,445 matches and existing nulls in the 336
  affected fields persist across the reader views. The format baseline
  remains attributed to the earlier typed check.
- `_assert_amounts`, the swap control and the held food test — OK (§§2–5).
  All 14,474 bound matches meet the existing cutoff. Of 1,980 positive
  subthreshold quantities paired with a matched payment, 206 carry unit
  77 and 1,774 remain. The comparison checks delivery by key and source.
- `Panama/_/CONTENTS.org` — OK (§§3–6). Distinguishes the reader sum from
  delivered payments and records the unresolved question-level evidence.
