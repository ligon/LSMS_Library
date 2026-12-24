# Prior-Art Ledger — Cote d'Ivoire 1985-89: relationship codes 7 and 10

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task
Serve the grandchildren and stepchildren that the household's own links show in code 10, and split code 7 (`beau-fils/belle-fille`). Ruled by the maintainer on 2026-12-24 after the check that followed issue 2366. No other code, column, row or table may change.

## §2 Existing machinery
| symbol | where | use |
|---|---|---|
| the table hook in a wave's `mapping.py` | `Wave.grab_data` | reused: `household_roster` in the four waves, one shared module `_/cotedivoire_roster.py` |
| `Derivation`, `derivations.yml`, `derivation_inputs` | `lsms_library/derivations.py` | reused: six keys, one per branch. The column was already declared for this table |
| `kinship.yml` | `lsms_library/categorical_mapping/` | `Grandchild` and `Stepchild` were there. Added `Stepchild Or Child-In-Law`, `[-1, 0, null]`: no country had a label for step or in-law |
| `file:` anywhere in a table's block | `_collect_file_paths_from_block` | reused: `parents: {file: F01B.DAT}` puts the second source in the cache hash |

## §3 Decisions
- `roster_to_characteristics` reads sex, age and residence only, so `household_characteristics` does not move. `Feature` fills `Derivation` with NA for countries without it.
- A parent link outweighs a spouse link.
- One grandchild's mother is in code 10 herself and names the head as her father; she counts as the head's child, which gives the 1,954 of the ruling.
- 396 people of code 7 keep their label and still carry a key: the word on the form is ambiguous, so "in-law" is a reading.

## §4 Found, not changed
- 45 people of code 7 are wives of the head's nephew (30) or brother (15). `Generation` -1 is right for the first and wrong for the second.
- 401 likely grandnephews in code 10 are left as recorded (ruled).
- Stepchildren in codes 3, 5, 6, 8 and 13 (137 people) are left as recorded.
