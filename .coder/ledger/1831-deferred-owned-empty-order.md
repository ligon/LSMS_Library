# #1831 — defer an owned-empty decision without moving serial producers

## 1. Task

On c516a9ab a serial owned-empty primary for W1 PP calls a future
W1 PH primary early to learn its proof. An intervening selected W2
operation is bypassed until after that speculative call. Retain
original requested order for all actual ordinary primary and legacy
actions while explaining how a pending owned-empty proof is resolved.

## 2. Existing machinery

Exact Git and rg. Reuse STANDING.md, 1831-owned-wave-opposite-visit.md,
1831-owned-wave-relay-identity.md and
1831-owned-empty-unqualified-sibling.md. Stage 1 already records
individual ordinary build outcomes. The #797 fork path has all captured
primary payloads at stage 2. Serial performs each ordinary primary in
the requested order. The existing managed reader, normalization,
coverage vector, and in-memory/no-stamp response remain authoritative.

## 3. Definitions and invariants

Nigeria CONTENTS GH #1898 remains PH W1/W2/W5 and PP W3/W4; no new
fielding inference. Only a proven owned empty may pend; failures or
ordinary results are never deferred for producer scheduling. No
future serial primary may be executed on the strength of an earlier
empty. A later actual failure propagates in its original order.
The completed manifest and returned frame follow the original
selected positions and duplicate policy, not replay event timing.
Legacy recovery for an unqualified empty remains Wave-only and no
Country stamp is allowed when an opaque sibling prevents proof.

## 4. Reuse decision

In the serial case defer the owned-empty stage-2 decision until all
actual selected sibling outcomes exist, without touching ordinary
work order. Replay only those deferred checks. Retain the original
per-position result slots to assemble coverage, typed empty evidence
and frames. The parallel path already has complete primary evidence
and continues to relay the same way. No scheduler, schema or data
source, old opaque/legacy, stage, custom or no-cache change.

## 5. Evidence

An independent exact c516 two-error fixture makes the first wrong
selection observable. Reproduce on both pins, test deliberate
interleaving and repeated visits in an ordinary mixed call, and
verify legacy-positive recovery returns its starting PP position
without a Country stamp. Exercise natural stable forks and the
existing typed empty, scope, and reverse opaque controls. All
inputs are generated local fixtures.

Sue
