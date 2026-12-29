# Prior-Art Ledger — Cote d'Ivoire 1985-89: relationship codes 7 and 10

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task
Serve the grandchildren and stepchildren that the household's own links show in code 10, and split code 7 (`beau-fils/belle-fille`). Ruled by the maintainer on 2026-12-24 after the check that followed issue 2366. No other code, column, row or table may change.

## §2 Existing machinery
| symbol | where | use |
|---|---|---|
| the table hook in a wave's `mapping.py` | `Wave.grab_data` | reused: `household_roster` in the four waves, one shared module `_/cotedivoire_roster.py` |
| `Derivation`, `derivations.yml`, `derivation_inputs` | `lsms_library/derivations.py` | reused: one key per branch (six; seven since the brothers' wives). The column was already declared for this table |
| `kinship.yml` | `lsms_library/categorical_mapping/` | `Grandchild` and `Stepchild` were there. Added `Stepchild Or Child-In-Law`, `[-1, 0, null]`: no country had a label for step or in-law |
| `file:` anywhere in a table's block | `_collect_file_paths_from_block` | reused: `parents: {file: F01B.DAT}` puts the second source in the cache hash |

## §3 Decisions
- `roster_to_characteristics` reads sex, age and residence only, so `household_characteristics` does not move. `Feature` fills `Derivation` with NA for countries without it.
- A parent link outweighs a spouse link.
- One grandchild's mother is in code 10 herself and names the head as her father; she counts as the head's child, which gives the 1,954 of the ruling.
- 381 people of code 7 keep their label and still carry a key: the word on the form is ambiguous, so "in-law" is a reading.

## §4 Found, not changed
- 31 people of code 7 have a spouse of code 6 across the four waves (17, 9, 0, 5). One has a parent link in 1985-86 that takes precedence. The 30 classified by the spouse keep `Generation` -1 and `Distance` 0, where a nephew has `Distance` 1.
- 401 likely grandnephews in code 10 are left as recorded (ruled).
- Stepchildren in codes 3, 5, 6, 8 and 13 (137 people) are left as recorded.
- Two code-10 stepchild labels in 1985-86 depend on uncertain mother links. One implied age gap is ten years. The maintainer confirmed on 2026-12-26 that both recorded links and both labels should stand.

## §5 The brothers' wives, and two dead rules (2026-12-24)
- Ruled by the maintainer: the 15 people of code 7 whose spouse is the head's sibling are served as `Brother/Sister-In-Law`, under a key of their own (`code-7-sibling-spouse`), so that `derivation_inputs` returns exactly them.
- The country `Makefile` had rules for `food_acquired.py` and `shocks.py`, both deleted long ago. `Country._has_country_builder` asks `make` whether a rule exists, so a request for a round without the table went to a build that could only fail. The two country rules are gone, and with them the two rules for wave scripts of the same names, which do not exist either.
- Reuse the household links and registered inputs above. The label already maps to `[0, 1, affinal]` through the ordinary kinship expansion (`STANDING.md` §§2–4). A parent still takes precedence. A spouse linked as a child or nephew takes precedence over another linked as a sibling.
- `tests/test_civ_relationship_codes.py` checks the split, the links and the served tuple. `tests/test_civ_rounds_without_a_table.py` checks the missing waves under both backends. The later waves retain their YAML mappings for both tables.
