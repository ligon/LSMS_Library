# #1935 — repeat warnings belong to the managed Country destination

## §1 Task
An ordinary warning for an unsuccessful/non-growing Country rebuild wrongly
leaks between active LSMS_DATA_DIR roots in one process. Exact f511 with
generated Tanzania modern livestock proves a false first-root-B repeat,
an abort under warnings-as-errors, and a real same-destination repeat.
Do not alter builders, read/publish policy, or registrations.

## §2 Existing machinery
Exact Git and rg, diagnostic packet tanzania-1831-two-root-warning.tYoGzmEL.
Country._report_rebuild is already excluded from build fingerprints.
Reuse its process-local key, generation and coverage accumulation, adding
the actual existing cache_path argument. Reuse pathlib path conventions
as in local_tools.py's best-effort physical normalization. Existing
_country_publication.py uses os.replace on the managed directory entry,
so normalize its containing directory but preserve the entry name.
Reuse test_gh920_rebuild_warning.py, test_gh1045_conversion_date_scope.py
and the stock test_gh1831_tanzania_livestock_publication fixture.

## §3 Definitions
docs/guide/caching.md defines LSMS_DATA_DIR as separate from the countries
config and an L2 Country slot as Country/var/table.parquet. Generation and
coverage do not identify a physical destination. Tanzania CONTENTS.org
1288-1315 and 3006-3026 distinguish the legacy four aliases of the same UPD
folder and its open #114 identity caveat from an actual modern producer.

## §4 Invariants
No change to accepted cache path, sources, calculation, fingerprint,
known or unknown generation, ordinary coverage union, no-cache behavior
or warning reasons. Do not reset history per Country instance. The
auxiliary Date subset partitions its own attempt and successful
nonpublishing completion exactly as in 1045-conversion-date-scope.md.
Diagnostic path lookup failure must not fail a build.

## §5 Reuse decision
Add the managed destination to the existing key inline in the excluded
reporter. Resolve the parent best-effort, falling back to lexical
absolute path and then the supplied path. Keep the path used as printed
and passed elsewhere unchanged. Convert the generated ordinary
two-root and actual same-destination failed-publication cases into
correctness regressions. Supplement with the existing stable alias
convention and synthetic path normalization failure test.

## §6 Open
No rollout, no native or shared roots, no general rewrite. An ambiguous
filesystem fallback can be conservative about alias equivalence rather
than invent physical evidence. #920 Ghana profiling remains separate.

## Phase 3 verification
- OK (§§1–2, 5). Exact f511 desired tests produce two cross-root failures
  and a passing real same-destination failure. The reporter-only runtime
  then accepts both fresh destinations, including warnings-as-errors.
- OK (§§3–4). Ordinary real publication failure warns on the second
  same-destination attempt. Path spellings still share history with
  and without physical normalization. Existing #920 quiet/stale/failure/
  growth/input cases and #1045 exact Date selection/completion pass.
  Only test isolation resets process history, never between paired calls.
- OK (§§4–6). Exact before/after metadata receipts match in all measured
  relevant Country/Wave cells and canonical framework fingerprints.
  No source, builder, publisher, declared output or cache file changed.
