# Prior-Art Ledger — Cote d'Ivoire 1985-89: babies whose age is in months (issue 2342)

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task
People without an age in years (`AGEY`) take the age in months, or with neither the birth year, through `age_handler`.
Nobody else's age, and no other table, may change.

## §2 The questionnaire
All four household questionnaires, section 1A, question 6: "ANS SI 5 ANS ET PLUS, ANS ET MOIS SI <DE 5 ANS". So months are asked for everyone
under five, together with the years, not only for babies. Column B's instruction: "SI LA PERSONNE A 4 ANS 8 MOIS, METTRE 4. SI ELLE A 9 MOIS
SEULEMENT, METTRE 0". Pages are in `CotedIvoire/_/CONTENTS.org`. That file said the questionnaire check could not be run, because the PDFs have
no text; they are readable as images.

## §3 Existing machinery
| symbol | where | use |
|---|---|---|
| `age_handler` | `local_tools.py` | does the work; takes years, truncates a stated age; unchanged |
| `infant_age` | `local_tools.py` | not used: it needs the household's visit, and the months are better evidence |
| `Age` formatter | each EHCVM wave's `mapping.py` | the pattern followed: one small function per wave, not in `cotedivoire.py`, which is in every wave's hash |

## §4 Measurements
Cold, private roots, development `74a1a3f92` against `1766538a7` (later commits change tests and notes only).

- `household_roster`: same 176,279 rows, index and dtypes. `Age` goes from missing to 0 for 238 people (92, 53, 59, 34 by wave); nothing else differs.
- Of the 240 records without `AGEY`, one is blank throughout and was never served. So 239 people were served without an age; one still is.
- `household_characteristics`: same rows; 238 more people, 120 in `F 00-03` and 118 in `M 00-03`, in 211 households.
- The other 20 tables are frame-equal.
- Hashes: 22 of 579 country tables and 88 of 2,436 wave tables, Cote d'Ivoire's only, waves 1985-86 to 1988-89 only. 0 of 51 build and 0 of 38
  import fingerprints.
- A root built by development and read with this code is rebuilt and equals the cold build.
- Check of the 236 ages in months: 135 have a birth date; against the first visit it gives the recorded months to within one for 134.
  The other's birth date falls after the visit. 101 have no birth date.
- Mutants, each failing a test: months not divided by 12; `age_handler` for everyone; months ignored; birth year ignored; two-digit birth year; wrong
  survey year; one wave's configuration reverted; Uganda's `merge_how` as `inner` and as `outer`.

## §5 Decided here
- No `Derivation` key: an age in months is the survey's own answer, and the two ages from a birth year are like the 396 of #2341.
- The birth year is set against the survey's first year, as the issue says. The first visits of the people concerned were in that year.

## §6 Found, not changed
The labels given to `REL` codes 4 to 10, 12 and 13 in these four waves do not match question 3 of the form. Recorded as a TODO in `CONTENTS.org`.
