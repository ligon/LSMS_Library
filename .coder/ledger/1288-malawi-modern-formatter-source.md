# Prior-Art Ledger — #1288 Malawi 2024–25 formatter source

Search tier: ripgrep and exact Git objects at `78abe02ecca43c182a597038717248457f0e399b`.
GitNexus was not available. Inherits [STANDING.md](STANDING.md).

## §1 Task, restated

The ordinary 2024–25 Wave YAML formatter can execute an earlier country
helper generation while writing a parquet under the current input hash.
Bind the exact mapping's local helpers to the country sources already named
by that hash. Keep the existing interview-date, ownership and sample rules.

## §2 Existing machinery

| Source | Existing behavior and verification | Decision |
| --- | --- | --- |
| `country.py::Wave.formatting_functions`, `local_tools.py::get_formatting_functions` | Re-execute the named wave mapping from its actual bytes. See `1288-declared-python-module-generation.md`. | Reuse. The bare imports inside the fresh wrapper are the defect. |
| Malawi 2013–14, 2016–17 and 2019–20 `_/mapping.py` | Anchor the IHPS functions at the lexical mapping location even when the wrapper is a file symlink. See `test_gh1288_malawi_named_ihps_source.py`. | Reuse ownership rule. |
| `_formatting_leaf.py::load_callable`, `_namespace` | Explicit formatting source, bytes-keyed compiled/executed namespace, no named-import or pyc lookup. See `test_gh1288_shocks_leaf_generation.py`. | Extend only with read-once access to a string and named callables. Preserve existing callers. |
| Malawi `_/malawi.py::CS_24, ihps24_refreshed, interview_date` | One cross-section prefix, refresh-cover generation fence, and visit melt. See `test_gh1275_malawi_interview_date.py`, `test_gh1288_malawi_refresh_generation.py`. | Reuse all three together. |
| Malawi `_/malawi_sample_component.py`, `_/malawi_shocks.py` | Own IHS/IHPS labels and experienced-shocks formatter. See `test_malawi_sample_component.py`, `test_gh1288_malawi_shock_formatter.py`. | Bind the label pair together. Keep shock logic and use the same lexical directory. |
| `Wave._input_hash`, `Country._own_table_cache_hash`, `framework_imports_fingerprint` | Whole wave mapping and country build inputs already hashed, including the imported framework callable closure. | Keep machinery. Assess mapping and loader footprint separately. |

## §3 Definitions & conventions in force

Cite `CLAUDE.md` for the dates and sample conventions and
`lsms_library/data_info.yml` for canonical outputs. Malawi `_/CONTENTS.org`
entries “2024-25 held and registered”, “Interview source for the three
stacked sample waves” and “2024-25 interview_date” distinguish the two
v01 releases. Blank `y4_hhid` marks the shared IHPS copy and its `case_id`
then identifies the IHS6 interview. IHS6 owns the whole matching interview.
Retained IHPS uses current `y5_hhid`; its `case_id` is a baseline ID.

## §4 Invariants & assumptions

Inherit [STANDING.md](STANDING.md) §§3–4. Retain all date, counterpart,
and cover-generation refusals, native declaration and mapping, weights,
and panel IDs. Keep the lexical wrapper as owner while reading the named
leaf's bytes. This is a between-build binding fix, not a transaction
over files edited during a build or a repair of unrelated named imports.
No native, shared cache or provider access is needed.

## §5 Reuse decision

Use the existing formatter namespace and both ordinary cache gates. Add
only the narrow multi-binding access needed to obtain the authoritative
prefix with both country functions and bind the two sample component
functions from one read. Do not fork the prefix, ownership memo, date melt,
or validation gates.

## §6 Open questions for the human

None for this slice. Re-anchor and independently review against the actual
#1929 landing before any hosting. Other #1288 paths and #1275 policy gates
are not part of this change.

### Phase 3 verification

- **OK (§§2, 4–5).** The pinned parent writes the old invented dates and
  sample labels under new keys, and executes the donor code when only
  the wrapper is linked. The successor uses the current bytes, serves
  the B-stamped date values read-only from warm, and refuses missing or
  malformed bindings with the path/name. The existing single-callable
  loader's code and callable-closure fingerprint are unchanged.
- **OK (§§3–4).** Unedited generated date, IHS6/retained-IHPS ownership,
  sample weight and panel-ID checks still pass. The existing date
  fixture explicitly bypasses memoization for invented covers without
  a corresponding sidecar. Separate pointer-drift tests still exercise
  the real memo and generation fence.
- **OK (§§2, 4).** Metadata-only comparison in private config roots moves
  13 of 13 declared modern Malawi Wave keys, none of the 97 earlier
  Malawi Wave keys, and all 26 exposed Malawi Country table hashes
  inspected. Only the modern wave's framework-import closure changes.
  Tanzania's 94 declared Wave keys, 27 Country keys, and the global
  build-transform fingerprint match. The whole-wave mapping already
  enters the Wave key and the Country key folds that wave even for
  earlier-wave requests. These are input-key changes, not cache rebuilds.

No native data, Country output parity, full suite, or other source-binding
route is certified by this slice.
