# PR 1929: version the YAML wrapper guard without importing all producers

## 1. Task

Restore the per-table transform hash contract on the exact failed head
78abe02e. The stock-wrapper identity map added for #1742 was serialized
like a build lookup table. Its function values entered other tables'
closures, and a retained stock function shadowed a table's registered root.

## 2. Existing machinery

Use _build_registry._closure_parts / _EXCLUDED_CONSTANTS, the existing
@build_transform scope for Wave.food_acquired, and the #1742 stock
wrapper checks. Scope was traced with Git, ripgrep and the genuine
per-table assertions in test_gh1078_food_producer_provenance.py. Keep
test_build_transform_hash.py's real absolute-path rule.

## 3. Definitions in force

Producer bodies are per-table build inputs. The names selected by a
guard are stable inputs; the stored function objects are identity-only
sentinels and do not call either producer. The guard function bodies
and actual registered producers still contribute independently.

## 4. Invariants

Membership and runtime comparisons have the same truth values as before.
No reader, writer, cache stamp, proof admission, or returned values
change. Keep ordinary Wave producer identity checks and approved
#1742 policy; do not reintroduce a class override as trusted.

## 5. Reuse decision

Use the existing constant exclusion only for the retained identity map.
Fold its stable set of method names separately. A class method name
containing two underscores is not a module-level dunder constant.

## 6. Verification

Check the original food producer-specific hash mutation and no global
path leak, and fixture-only coverage for missing TMPDIR and grain/date
readback. The actual fresh protected runs, and any full-corpus impact
from replacing the failed framework fingerprint, remain separate.
