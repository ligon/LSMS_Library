# EHCVM panel links checked against household rosters (#2425)

## 1. Decisions

The maintainer approved a list of exceptions on 2026-12-24, after the first four country
repairs. The recorded answers on the covers matter. Senegal's ten new links report a previous
interview even though the household is marked new. In Niger and Mali the answers say there
was no previous interview. The positive answer there means only that the dwelling is the same.
After this distinction was checked, the maintainer approved three links in Niger and six
in Mali. The four weaker candidates remain unlinked.

| Country | New links | Link moved to another 2018-19 household | Link removed |
|---|---:|---:|---:|
| Senegal | 10 | 0 | 1 |
| Burkina Faso | 0 | 3 | 0 |
| Niger | 3 | 0 | 0 |
| Mali | 6 | 0 | 0 |

These 23 decisions are fixed. Neither this change nor the search applies a matching rule
to new data at read time. Cross-sectional components and the ECVM/A and EAC-I waves
are outside the change. Panel weights retain the existing country definitions.

## 2. Reuse

Follow `STANDING.md` and the panel-ids skill. Store the approved exceptions in the four existing
`_/panel_ids.py` generators and register their decisions in `_/derivations.yml`. Regenerate
`panel_ids.json` and `updated_ids.json` together. The library's existing `id_walk` uses the
crosswalk when serving tables. `Country.derivation_inputs` returns the cover and roster
evidence. Counts catch some mistakes but cannot detect every wrong destination. The tests
must also compare destinations and regenerate each crosswalk from its sources.

## 3. Limits of the evidence

The comparisons use one-to-one matches on sex and birth year within an enumeration area.
The search in `bench/ehcvm_people_search.py` uses the earlier links to define the pool.
The choice of thresholds followed trials of 18 combinations on the same data. Eleven
approved matches pass the written test, six were judged matches with numbers hidden,
and three were judged matches with numbers visible. The latter include one of the three
Burkina Faso decisions. The other two follow household heads when people from two earlier
households live together. The Senegal removal is a separate correction.

The rate of apparent matches to an already assigned number is a diagnostic. Neither
this rate nor agreement between two roster entries proves that the household continued.
The same reader helped construct the list and reviewed pairs with numbers hidden.
One further candidate in Mali passes the mechanical rule but has conflicting roster
evidence. It remains unlinked. The follow-up searches in Benin and the other countries
require separate decisions. No birth date or member record is needed in these notes.

## 4. Verification plan

- Compare the two crosswalks against development and the named decisions. Check current
  and earlier rosters separately. Verify all four generators, guard failures and input rows.
- Check tables and samples with new private caches, then on reread. Expect only the named
  2021-22 household substitutions. Verify the cache fingerprint scope independently.
- Preserve the corrections to the earlier Mali evidence in `2425-mali-panel-people.md`.
  A tie-aware recount splits the 88 covers into 28, 3, 40 and 17, and finds 18 of the other 160.
  Keep the unrelated downstream documentation and derivations added since that analysis.
