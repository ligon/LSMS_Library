# Prior-Art Ledger — #1741 EthiopiaRHS equal weights

**Search tier used** — ripgrep and git history, including #1577 and #1883.

## §1 Task, restated

Register the library's existing assignment of 1.0 to both weight fields in
EthiopiaRHS `sample`. Mark only the household rows that receive it. Preserve
the food-only additions, the separate geographic proxy and the original data.

## §2 Existing machinery

| Symbol | Location | Action and test |
|---|---|---|
| `sample`, `_food_only_households`, `i` | EthiopiaRHS/_/ethiopiarhs.py | Extend only the first. Keep the deduplication, key formatting and #1883 append covered by test_gh1883_ethiopiarhs_food_only_villages.py. |
| `sampling.yml`, `resources['sample']` | EthiopiaRHS/_ and each wave's data_info.yml | Preserve the geographic source and use the declared main input. test_gh1577_ethiopiarhs_strata.py checks the source, geography and weights. |
| `derivation_inputs`, `call_inputs`, `summary_for_frame` | country.py, derivations.py | Reuse raw retrieval, household rekeying and read-time counts. test_derivations.py covers registry and carrier behavior. |
| `derive_region_rural_stratum` | Ethiopia/_/ethiopia.py | Precedent for provenance on sample only. The ESS stratum rule does not apply to ERHS. |

## §3 Definitions and conventions in force

See STANDING.md §3, AGENTS.md “Derived Values”, lsms_library/data_info.yml
`Columns.sample.Derivation` and EthiopiaRHS/_/CONTENTS.org “Universe vs. what
the weights represent” and “What =sample().strata= returns”.

## §4 Invariants and assumptions

In addition to STANDING.md §4, preserve 1989's distinct site frame, the 1999
roster caveat (#2565) and the 2004 nonmissing cons6 filter. The 3 and 12
food-only rows in 1994b and 1995 have no weights. Neither field is a survey
expansion factor. All eight geographic-proxy records remain as in #1577.
The country hook participates in every EthiopiaRHS build fingerprint.

## §5 Reuse decision

Move the two constant assignments into one replayable function. Stamp the
existing optional column after the main collapse and before the food append.
The inputs reader needs the main source's original keys and any presence
field because the served frame retains only formatted keys. Reuse the
country's key and household selection logic and unchanged Feature carriers.

## §6 Open questions for the human

None for the approved weight disclosure. No survey reweighting or new
interpretation of strata is authorized.

### Phase 3 — verification

- `_sample_households` and `sample` — OK (§§2, 4). The same presence and
  first-household filters precede the food-only append. Cold and warm
  comparisons with `60ea6d443` matched every original value, index, type
  and row order on all eight waves, the combined sample, a 1994b/1995
  request and the EthiopiaRHS Feature slice. Neither warm process rewrote
  any of the nine parquets.
- `derive_uniform_weights` and its registry key — OK (§§3, 5). Both
  columns retain 10,453 unit values and 15 blanks, with the marker on
  exactly the former. The registry names only these two fields.
- `inputs_uniform_weights` — OK (§§2, 5). Read the declared main file,
  reuse the country key formatter and return the source fields after the
  same household selection. The new test independently checks raw field
  values by wave and replays both weight columns.
- Guide and country notes — OK (§§3, 4). Distinguish the library choice
  from the survey design and identify the pre-#1883 coverage figures.
