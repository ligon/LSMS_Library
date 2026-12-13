# #1281 / #1288 — Uganda script crop production must not cache an unreadable season

## §1 Task and authority

Seven released Uganda physical crop-production scripts declare four Stata
inputs each, native harvest A and B and their same-season crop rosters.
Treat an opened empty file differently from inability to read a declared
file. The separately known non-producing 2005–06 Wave is unchanged.
No survey access is needed to reproduce the library-level decision.

## §2 Prior art

Git/ripgrep/AST and exact tracked pointers identify all 28 declared files.
See Uganda/_/CONTENTS.org for A/B physical questionnaire groups, distinct
season crop-stand answers and native observation identity; A/B is not
calendar chronology. STANDING.md and data_info.yml define the canonical
grain. Existing GH #1198 tests pin both source-literal spellings and
observation identity. GH #1204 verifies no country-only assembler,
unsupported 2005–06 and actual public routing. GH #1281 says a failed
declared input is not proof a producer completed. Its earlier YAML
repair cannot see an Exception already caught by a physical script.

## §3 Existing defect and change

Each script's local _try silently turns every read failure into None.
The native assembler quite properly accepts None for a genuinely absent
operand when used by other callers and can combine all remaining raw
data. The declared script thus uses an absent-source assembly meaning
for an unreadable owned input. After writing its Wave frame, the
ordinary country cache records the requested Wave and current key
without noting the dropped season. Do not change the reusable
assembler's separate None and empty contracts. Use normal get_dataframe
directly on the already-declared sources.

## §4 Invariants and checks

Keep all exact paths, flags, sale/quantity roles, A/B roster joins,
source_refs and key formation. No new caller acquires data. Confirm the
case of an opened zero-row harvest still serves the other season.
The ordinary cache may not publish a partial result when a source is
unreadable. A clean full cold build, warm semantics and unsupported
2005–06 behavior remain. If the existing direct hashless Wave reader
can accept an older physical artifact, document that migration boundary
and do not call a clean cold check automatic repair of old files.
Do not clear a shared cache or use actual survey rows.
