# #809 rebuild of a readable hashless Country incumbent

## 1. Task

A hashless L2 Country parquet is rejected on read and rebuilt from its
producers. On exact #1928 head 57feb26d, an offline Albania check with three
held verified inputs returned rebuilt data but did not replace the hashless
parquet. The cooperative publisher classified an absent hash in a readable
footer as indistinguishable from unknown incumbent evidence.

## 2. Prior art

Exact Git and ripgrep. See the cache guide, the #809 hashless Country tests,
and the standing and #1831 ordinary Country coverage ledgers. Reuse
`_CountryCacheFooter`, `_country_publication.publish`, its same-inode native
guard and its second input-generation check. Use the generated Country
fixture in `tests/test_gh1831_ordinary_country_generation.py` for the writer
and the warm-read check. Reuse its actual two-wave build, not a mock emitter.

## 3. Definitions

An absent generation in a successfully parsed L2 Country footer is the
legacy grade under #809, which the Country read gate regards as stale. It
does not certify data or establish comparable wave coverage. An unreadable
footer, empty existing hash, or undecodable existing hash is unknown, not
positive evidence that the incumbent is stale. This decision does not
change the L2 Wave legacy policy.

## 4. Invariants

Do not bless the old data by stamping it. Only a privately prepared frame
under the independently rechecked generation may replace the readable
hashless file. Preserve same-generation coverage protection, degraded
candidate behavior, guard failure behavior, stable descriptor checks, and
all unsupported, bypass, configured-stage and legacy Make routes.

## 5. Decision

Extend the existing footer and guard to carry the distinction between a
positively absent hash and missing evidence. Do not add a serializer, a
second file probe, a lock, or a general quarantine path.

## 6. Verification

Make the actual generated build and subsequent warm read fail on 57feb26d
and pass with the change. Check that unknown incumbents are still kept.
Re-run the adjacent reader and writer invariants, and the Albania #809
test against its exact held local sources. No provider or heuristic change.

— Sue
