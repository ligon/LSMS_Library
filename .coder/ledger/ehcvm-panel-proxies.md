# EHCVM 2021–22 panel weights for Senegal, Niger and Mali

Search used ripgrep, Git history and the country notes including their task logs.

## §1 Task

Apply the maintainer’s 26 December 2026 decision to the 2021–22 `sample`
hooks. Serve the cross-sectional proxy in `panel_weight` only where the
reviewed household link reaches 2018–19. Preserve `weight` on every row.

## §2 Existing machinery

| Source | Role | Check |
|---|---|---|
| `Benin/2021-22/_/mapping.py:sample`, #1705 | Precedent for masking before normalisation | `test_benin_2021_wave.py` |
| `_/panel_ids.py` and `_/panel_ids.json` in each country, #2425 | The reviewed pairs of original household keys | Three country tests for #2425 |
| `country.py:_read_crosswalk_json` | Read the selected map and reject duplicate keys | Crosswalk format tests |
| `ehcvm.stamp_region_milieu_stratum` | Existing copy, strata and derivation | `test_gh812_ehcvm_strata.py` |
| `country._normalise_sample_weights` | Each column divided by its own nonmissing wave mean on the public read | `test_weight_normalisation.py` |

## §3 Definitions

See `STANDING.md` §3, the sample skill under “Weights”, and each country’s
`_/CONTENTS.org` under #2425. The 24 December ruling left proxy eligibility
pending. Senegal’s “Sub-samples” caveat still applies. The public value on a
link remains a cross-sectional proxy. It has no adjustment for attrition.

## §4 Invariants

See `STANDING.md` §4. The masking step sees the original `i`, before
`id_walk`. The renames in `updated_ids.json` include households assigned a
fresh identifier, so membership in that file would admit some unlinked
households. The cover flag can disagree in either direction. Niger’s other
wave pair is out of scope. Burkina Faso supplies `hhweight_panel` and has
a different rule. The committed JSON and the wave module both participate
in `Wave._input_hash`. The private JSON has precedence per
`test_gh1468_committed_json_make_backend.py`. Its bytes are a build
input when selected, even when the caller requests only 2021–22.

## §5 Reuse decision

Use the Benin order of operations. Share the three new callers’ selection
of 2021–22 source keys from `panel_ids.json`. Keep the raw proxy right
where the survey supplies it, with no scaling at build time. Use the
existing strata and public normalisation code.

## §6 Decisions

The scope is the three proxy countries only. Household link decisions,
actual panel weights and other waves stay separate.

### Phase 3 verification

- The three wave hooks and `ehcvm.sample_with_linked_proxy` follow §§2–5.
  The input is a source ID, and a link must join this wave to 2018–19.
  The mapper preserves all other fields and skips the mask when the
  weights source is unavailable.
- `test_ehcvm_panel_proxies.py` checks the hooks on invented data, then
  checks the public IDs for recurrence independently of the raw keys.
  The general one-weight fallback is superseded here. The earlier
  tests for Senegal and Niger assumed universal eligibility and now check
  each household against its actual link.
- `ehcvm._panel_proxy_maps` and `Wave._input_hash` implement §4.
  The first draft's static lookup missed a private override on warm reads.
  Tests now exercise precedence, content edits of the same length, removal
  and malformed entries. Earlier sample waves and the roster keep their keys.
- `Country._own_table_cache_hash` tracks private renames at country level.
  A reused Country must also reload a changed pair of maps before a sample
  build. Otherwise it can save updated weights under yesterday’s IDs.
  The live test changes both maps, checks the resulting rows with both a
  reused and a fresh reader, removes the overrides and checks both again.
- A joint run and a second run on this branch exposed 12 stale fixture
  expectations. The Niger #1045 and Mali #1288 tests used empty
  crosswalks with the real 2021–22 sample hook. Each fixture now supplies
  one synthetic link outside the tested households and its corresponding
  ID map. The tested households remain unlinked, with the original date
  and parcel keys. A wholly empty panel map still raises an error.
  Senegal #1500 pins the whole 2021–22 mapping module. Compared with the
  old file, only the imported sample helper, its alias and its call
  changed. The new digest still protects every byte of the food hooks.
