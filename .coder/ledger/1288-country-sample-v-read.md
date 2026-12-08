# Prior-art ledger — keep the post-read Sample join current (#1288)

## §1 Task

Exact base 6ba4251b115d1c28087c65b13676f4b7c5e62aa9. Public Tanzania
roster repeats a stale per-Country v lookup despite the same Country's
Sample key and Sample output refreshing. RED also on 881d9bb0. Receipt
tanzania-1288-sample-v-memo-red.pmtdz6GE, seal
9d4d2b9af068f8c3ba1aa075553cfd1b8f94500e66ce6756fe812dec70d71018.

## §2 Existing machinery

Used exact Git and rg. STANDING.md cache invariants; Country's existing
_finalize_result / _join_v_from_sample for post-read v, #819 ID ordering,
#256 no-overlap warning, #1897 no waves argument to Sample, and #1546
warning-only for FileNotFoundError or missing v (other errors propagate).
Stock Sample already admits cache by scope/freshness/coverage and handles
#675 source healing, explicit Make, LSMS_NO_CACHE and assume_cache_fresh.
The source/output owner and original Wave and Country writers remain
Sample, not the consuming roster. No checked Tanzania raw declaration
defect or new geographical source use is implicated.

## §3 Definitions

The consumed lookup is the current served Sample v keyed by (i,t), even
when the dependent household table is sliced. It is not baked into that
household table's parquet. Do not promote or rekey that parquet based on
cover changes. Tanzania's recorded SDD split-off parent geography remains
the Wave's own producer rule. The #114 UPHI and #449 no-v contract remain.

## §4 Invariants

Keep scope, ordering, join arity, warning type/message and propagation as
before. Runtime stock Sample policies remain the only authority on which
artifact or build to serve. No new source acquisition route or backend
override. A later join can re-attempt stock Sample after unavailable inputs
or a result without v. A hash alone is not evidence for current transported
Sample: a same-hash replacement or formerly unavailable Sample can differ.
Any future reuse strategy must bind the actual served Sample generation
and preserve uncertain/degraded/assumed/no-cache behaviors.

## §5 Reuse decision

First remove the long-lived post-finalization positive and negative memo.
Delegate to the stock all-wave Sample call on every actual v-join. Use
ordinary test fixture sample() providers, no special override in product.
This uses the existing stock warm checks and can re-read cached data, so
measure bounded generated warm cost. Do not clone its admission gates to
justify a fast shortcut without evidence.

## §6 Verification

Use exact stock/modified same-instance Tanzania public A→B pointer test,
measure the dependent keys and parquet bytes, confirm same-hash valid
Sample file replacement, and cover warning-only unavailable/missing-v,
retry after healing, other stock errors, all-wave request and v-grain
behavior. Use generated-only bounded performance checkpoints. Do not
modify hosted, protected CI, normal project/sample caches, or frozen stacks.
