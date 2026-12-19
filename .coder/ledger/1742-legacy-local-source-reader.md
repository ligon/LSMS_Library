# Prior-art ledger - #1742 exact local source admission for recovery

Search tier: ripgrep and exact Git objects. Inherits [STANDING.md](STANDING.md).

## §1 Task

Provide optional, read-only access to an exact, already available raw Stata
role for ordinary Country column-evidence recovery. A current hash on an
unproved legacy output is not direct YAML evidence. Neither a stat-only
availability check nor a successful remote fetch is authority here.

## §2 Existing machinery

| Existing component | Reuse |
| --- | --- |
| `local_tools.source_tier` | Distinguishes sidecar-backed files from direct local files. |
| `local_tools._dvc_cache_path` | Resolves the canonical L1 cache layouts without a read or fetch. |
| `local_tools._refuse_intree_source` | Keeps the existing policy against unapproved workspace files. |
| `local_tools.get_dataframe` | Keep the one stock format sniff, decode, native Stata mapping, and null-read audit. |
| `local_tools._capture_dvc_l1_stata` | Share the exact L1 decoding and receipt mechanism instead of using a second decoder. |
| `local_tools.source_fetchable_fast` | Not used here. Its allowed fetch is appropriate for a degraded-source heal, not speculative proof. |

## §3 Definitions

See `STANDING.md` and existing cache tier documentation. A pathname is
not the bytes: the same local descriptor is held from admission through
decode, and an addressed L1 object is verified from its actual bytes.
No opaque output is certified by this helper.

## §4 Invariants

Never fetch, stream or use a workspace copy with a DVC sidecar. A missing,
changed, incompatible or unopenable local source declines this optional
recovery. A real error parsing a successfully opened source still
propagates. Outside the scope, all canonical reader routes remain available.
Verify the caller's input generation independently, before and after.

## §5 Reuse decision

Add one private source admission and use the canonical Stata decoder as-is.
It binds a single absolute raw role and closing observation. Tests use
invented bytes only.

## §6 Open questions

Wider Country cache recovery and exact producer authority are a separate
read protocol. No native data, networking or release behavior is inferred.

### Phase 3 verification

Target valid direct and L1 reads, workspace shadow refusal, missing cache,
invalid addressed bytes, real decoding errors, and local descriptor changes.
