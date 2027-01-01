# Prior-Art Ledger — #1565 Benin and Senegal 2021-22 departures

**Search tier used** — ripgrep and git history on
`a09e8c22fe2fb204c4cfc518b29fd62fe050e994` per AGENTS.md §Code intelligence.
See STANDING.md, the #1565 Burkina, #1738 Benin, #2425 people links,
#603 population and #2810 held-test ledgers.

## §1 Task, restated

Apply the maintainer's 2026-12-31 #1565 ruling to the two 2021-22
`household_roster` YAML builds. Serve an explicit negative continued
membership answer with `Departed` true, missing `MonthsSpent` and the
released coded reason when available. Preserve current members and the
earlier wave. Leave household linkage, employment and weights alone.

## §2 Existing machinery

| Symbol | Base location | Use and existing tests |
| --- | --- | --- |
| `household_roster` | `Benin/2021-22/_/mapping.py:107`, `data_info.yml:122` | Extend the hook that filters Non and casts months to non-nullable integers. Retain `roster_age`. See `test_benin_2021_wave.py` and `test_infant_ages.py`. |
| `household_roster` | `Senegal/2021-22/_/mapping.py:444`, `data_info.yml:73` | Extend the age hook. Preserve the blank demographic screen for rows without explicit departure evidence. See #813 and `test_gh2425_senegal_panel_unlink.py`. |
| `departed_members` | `Burkina_Faso/2021-22/_/mapping.py:453`, `_/data_scheme.yml:60` | #1908, `4412dbc44`, and `tests/test_gh1565_burkina_leavers.py` establish the answers, refusal cases and optional reason type. |
| `Wave.grab_data`, `Country._finalize_result` | `country.py:3221,6385,6626`, `local_tools.py:3013` | Reuse extraction, mapping, kinship, canonical dtypes, null-row removal, ID walk and cluster join. |
| `_ROSTER_DERIVED`, `roster_to_characteristics` | `country.py:12801`, `transformations.py:745,839–945,1018` | Reuse residence filter before unknown-age accounting and counts. See `test_roster_residence_filter.py`. |
| `_harmonize_country_frame` | `feature.py:1121` | Check person grain, nullability, population metadata and both countries' contributions. |
| `dependency_ratio`, `_household_sizes` | `transformations.py:10131`, `visualizations.py:1131` | Check the age-based denominator and the characteristic counts behind log household size. |
| `_script_wave_key` | `country.py:15471` | Verify script launch stamps separately from the wave input hash. |
| `private_held_check` | `tests/_held_checks.py:7` | Protect held comparisons and fixtures. Keep all diagnostics aggregate. |

## §3 Definitions and conventions in force

- STANDING.md §§3–4, CLAUDE.md §§Canonical Schema, MonthsSpent,
  Derived Values, Panel ID Transitive Chains and The Population Record.
- `lsms_library/data_info.yml:116,826,880–920` defines the person index,
  nullable residence and departure columns. #1908 uses the source's own
  reason label. See `Burkina_Faso/_/CONTENTS.org:5185–5245`.
- On the base, `Benin/_/CONTENTS.org:970–975,1405–1409,1451–1527,1653–1677` and
  `Senegal/_/CONTENTS.org:783–826,2066–2138` distinguish the original
  roster filters from the separate household crosswalk decisions.

## §4 Invariants and assumptions

- Measure whether negative membership, blank demographics and coded
  reasons coincide on each release. A reason alone cannot confer departure.
  Preserve unasked people with live responses. Fail on contradictory evidence.
  In Senegal the negative set extends beyond the blank demographic screen.
  Keep the released relationship and existing kinship fields there.
- Keep the current 0/12 proxy. An answered residence field on a leaver would
  need separate review under §3. Neither a change of linkage (#1738) nor
  inheritance of a survey universe is authorized.
- Compare members, per-household counts and derived frames against base,
  including mixed waves. A nullable boolean mask must explicitly keep
  earlier missing flags. Test the raw person keys against the served keys
  without emitting them.
- Measure both countries' declared build keys using `Wave._input_hash`
  and `Country._table_cache_hash` (`country.py:2531,7047`) in fresh
  processes. The country scheme and wave YAML and module are broad inputs.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Flag | Extend the two wave hooks following #1908 | No shared production edit or dependency on another country's wave module. |
| Reason | Add country-optional string from `s01q00b` | Native label, no free text, timing or arrival substitution. |
| Age, residence and counts | Reuse §2 | No new membership, weight, scale or age rule. |
| Evidence | Add bounded regression tests | Match the native codes independently, exercise blank and conflicting answers with invented data. |

## §6 Open questions for the human

No membership decision is outstanding. The coordinator approved the
current-member comparisons in `test_benin_2021_wave.py` and
`test_gh2425_senegal_panel_unlink.py` and the separate Senegal roster
check. Flag the mixed-wave filter at `lsms_library/data_info.yml:905`
for a separate documentation correction. On a nullable boolean,
`.ne(True)` leaves an NA mask on unflagged waves. Use
`~roster["Departed"].fillna(False)` in a mixed roster with the column.

---
### Phase 3 — verification

Verified on the supplied private base and implementation `807e5c714947`.

- `household_roster.df_main` and the two country schemes — OK (§§2–5).
  Membership code 2 agrees with the released Non label. The released
  rosters contain 48,798 and 78,732 people. Their 6,138 and 15,202
  departures span 2,860 and 4,610 households. Coded reasons occur only
  on departures and cover 99.98% and 100% respectively.
- Both `household_roster` hooks — OK (§§2–5). The flag survives the
  all-null finalizer even without a reason. Direct Wave, Country and
  Feature checks cover the nullable types. A coded refusal on a leaver
  would count as present under #1983 and is refused along with an
  answered residence field. Neither occurs here.
- Senegal `Relationship`, Benin `members` and the notes — OK (§§3–4).
  The #813 “CAPI ghost rows” description misses explicit departure
  evidence. The old screen removed 15,201, fewer than the negative
  set. Keep the relationship and kinship where recorded. The two
  helpers' behavior is unchanged. Work and education still join to
  current people in Benin.
- Roster and membership tests — OK (§§2–5). The old person projection,
  current people, all household counts after residence filtering, age
  groups, log sizes, dependency ratios, scale checks, sample and population
  agree with base. Checks include single and mixed waves, source rebuilds
  and warm reads. 46 synthetic or static and 7 released checks passed,
  with private guards on held comparisons. A separate invented matrix
  checked 864 combinations per country. Strict API audit passed.
- Build inputs — OK (§4). In each country all 21 registry probes move
  at country level and in 2021-22, including a hypothetical JSON key.
  Among declared non-JSON tables this affects 20 per country at country
  level and 19 in Benin and 15 in Senegal in the later wave. No earlier
  wave input hash moves. The country schemes also change script stamps
  for 7 earlier and 6 later producers in Benin, and 9 earlier and 3
  later producers in Senegal. No wider sweep.

### Integration with Benin Group A

The #1738 household oracle still derives the native and inferred links
separately. Keep that distinction when checking leavers. The household
link does not determine a member's departure. Correct the shared field
advice as well. Pandas nullable comparisons propagate a missing flag,
so a direct negative comparison discards the whole earlier wave. The
reviewed mixed-wave test instead treats an unasked flag as no evidence
of departure. Only a recorded departure removes a person from the
current-member view. The earlier reader can omit the column entirely.
The Benin work module still covers current members only. Correcting
its header moves its script fingerprint without changing its behavior.
