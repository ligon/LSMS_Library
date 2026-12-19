# GH #1288 — a held Country can serve a stale categorical map

## §1 Demonstrated boundary

Mali EHCVM1 housing YAML binds Roof to its own s11q20, emitting
`Concrete Slab` before public Country finalization. The country's
`Roof` categorical table independently maps that carrier to `Concrete`.
On exact 486066ca625a, an equal-size and equal-mtime edit of only the
latter table correctly changed the housing key and rebuilt its raw
artifact. An already-open Country served the old mapped label, whereas
a new Country served the updated label using exactly the same new raw
artifact, after its only generated L1 input was removed. This was a
normal no-stage DVC route. A separate invented Sample lookup only supplies
the unrelated cluster label. No native payload was involved.

## §2 Prior art and reuse

Reuse `categorical_mapping_files`, `cached_file_hash`,
`load_categorical_level` and `_merge_categorical_tables`. Read STANDING,
ledgers #757 (which excluded same-instance mapping freshness), #953,
#1454, and the current #1288 evidence. The categorical mapper is normally
read-time but EHCVM sized food units explicitly invoke it through a
fresh Country in `_apply_build_categorical_mappings`. Preserve that
delegation and its normal framework fingerprint reach. Audit the exact
candidate key footprint against the prior pinned metadata census.

## §3 Scope and tests

Keep first eligible country level or its parent fallback, package level,
packaged UTF-8 eligibility, key conflicts, override and merge rules.
Use content and inventory rather than mtime-only fingerprints. An
unchanged inventory should reuse its parsed maps. Test both native
public cold/normal paths and generated same-root edits, distinct root,
no-cache, unchanged memo, and fallback level selection. No vocabulary,
build transform, authority or publication policy changes. Non-atomic
concurrent administrative edits are not in this witness.
