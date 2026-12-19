# GH-1288 — bind a categorical memo to the bytes it publishes

## 1. Task
A private option remedies a held Mali Country object's stale Roof label
after an Org edit. On that option the content fingerprint and Org parser
open the selected file independently. Generated Country evidence shows
it can memoize a third label under the still-current file's fingerprint
when the source is replaced between those opens and then restored.

## 2. Existing machinery
Git and ripgrep. Country.categorical_mapping selects the package and first
declaring country rung, memoizes a generation, and merges using
_merge_categorical_tables. local_tools.categorical_mapping_files fixes
ordered inventory. load_categorical_level and all_dfs_from_orgfile own
duplicate/empty/key declaration behavior and codec selection; existing
coverage includes test_categorical_mapping_resolution.py,
test_gh926_packaged_categorical_encoding.py and
test_gh1288_categorical_generation.py. See STANDING.md for key registry.

## 3. Definitions
Only the first country/parent level declaring any mapping is eligible.
Package resources and byte-identical copies are UTF-8. Unqualified
custom files retain default decoding. Keyed table union and Preferred
labels remain exactly the existing conventions.

## 4. Invariants
Hash and parse the same successfully opened bytes. Decoding qualification
must use the captured file identity or captured bytes, not the public
name after it changes. Maintain ordered inventory, duplicate declaration
errors, and current global-versus-local unreadable handling. Do not claim
a transaction across multiple separate input files, and do not substitute
mtime, size or sticky instances for observed content.

## 5. Reuse
Keep the loader's existing conflict and reporting policy and share the
actual Org parser between opened-path and already-captured-byte callers.
Retain field values, in particular raw carrier, supported aliases and
EHCVM build delegation. Measure BTF and keys against the immediate option
and the hosted #1928 product; consider any release timing separately.

## 6. Open
No policy choice on Roof aliases, provider or source custody. Release-wide
generation cost and public API timings need separate evidence. The current
ready PR does not include the private candidate or this follow-up.
