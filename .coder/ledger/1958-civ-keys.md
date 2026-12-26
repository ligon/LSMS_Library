# Completing Côte d’Ivoire’s household shock records (#1958)

Used ripgrep and Git. This continues the work in §6 Q1 of
`sweep-ehcvm-b-20261220.md` after #2208. The earlier decisions are in
`CotedIvoire/_/CONTENTS.org` under “shocks: the occurrence rule”.

## §1 Task

Bring the 2021–22 shock records with an affirmative occurrence and no
follow-up into `Country('CotedIvoire').shocks()`. Repeated blocks and
incomplete keys prevented that in #2208. Leave 2018–19 intact.

## §2 Existing machinery

| Function | Source | Use |
|---|---|---|
| `mark_coping_grid`, `experienced_shocks` | `CotedIvoire/_/cotedivoire_shocks.py` | Keep the #1917 membership and date rules after resolving the block identity. |
| `i`, `shocks` | `CotedIvoire/2021-22/_/mapping.py` | Keep the wave prefix and the rank of option 25. |
| `most_complete_row` | `country.py` | Select among the remaining repeated reports, preserving file order in a tie. |
| `_collect_file_paths_from_block` | `local_tools.py` | Register the cover input for the cache as in Senegal’s `unit_weights`. |
| `_normalise_index_as_served` | `ehcvm.py` | Return the source records with the public index. |

## §3 Definitions

Follow `STANDING.md` §§3–4 and `lsms_library/data_info.yml`, `shocks`.
A dated shock may have no follow-up. The questionnaire asks the effects
only within its twelve-month window. See the #1958 country entry.

## §4 Invariants

A household ID cannot cross waves here. The block comparison uses the
interview round on the household cover. Never use provenance to increase
a row’s completeness. Count discarded records, including those with
no usable household key. Retain each raw record’s order.

## §5 Reuse decision

Resume the reviewed choices in the earlier implementation after #2208.
Separate the release-specific key repair from the shared occurrence
rule. Keep the cover in the declared inputs and check the public deletion
records. Tests in `test_gh1958_civ_shock_keys_settled.py` exercise each
decision separately and `test_gh1958_civ_shocks_occurrence.py` checks the
records against the original sources.

## §6 Decisions

The maintainer selected the matching cover round where one exists,
then the most complete remaining report under G11 on 20 December 2026.
A tied score keeps the first record in the file. The counts in
`CONTENTS.org` distinguish those choices from observed answers.
