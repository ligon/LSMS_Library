# Prior-Art Ledger — #2585, Niger ECVMA consumption

**Search tier used** — git and ripgrep at 6c1f3c5ec. GitNexus unavailable.

## §1 Task, restated

Extend Niger’s existing `consumption` table to the 2011–12 and 2014–15
ECVMA welfare files. Preserve the producer’s amounts and sample keys.
Keep the EHCVM waves and public selection rules intact.

## §2 Existing machinery

Paths below start at `lsms_library/` unless noted.

| Symbol or source | Path and line | Tested role and reuse |
|---|---|---|
| `melt_aggregates` | `consumption.py:153` | Reuse the reshape, exact repeat accounting and conflicting-key refusal (#2166). See `tests/test_consumption.py`. |
| `check_join`, `serve`, `_select`, `harmonise`, `harmonised_inputs` | `consumption.py:301,325,360,432,592` | Keep the join guard, currency, eligibility and input records. See `tests/test_consumption_data.py`. |
| `_CONSUMPTION`, `_CONSUMPTION_EVIDENCE`, `consumption` | `countries/Uganda/2019-20/_/mapping.py:156–191` | Wave-local pattern for a producer series and an explicitly tested price inference. See `tests/test_consumption_stage2.py`. |
| `df_data_grabber`, named formatter, `_finalize_result`, `_join_v_from_sample` | `local_tools.py:2922`, `country.py:2700,6268,5016` | Use the existing key dispatch, single panel walk and sample cluster join. |
| `i`, native keys | `countries/Niger/_/niger.py:24`, `_/panel_ids.py:222`, `2011-12/_/data_info.yml:4`, `2014-15/_/data_info.yml:13` | Use the same `hid` convention as 2011 sample and the tested 2014 triple (#679, #812). |

No ECVMA welfare reshape in `transformations.py` or `local_tools.py`.
Their food valuations answer another question (#1997, #2025).

## §3 Definitions and conventions

- `STANDING.md` §§3–4 and `CLAUDE.md` “sample() and Cluster Identity”.
- `lsms_library/data_info.yml:183,4588`, Niger `_/data_scheme.yml`
  and `docs/guide/consumption.md` “The table” and “harmonised=True”.
- `sweep-agw-consumption-20261221.md`, rulings S1–S6 (#2212, #2262,
  #2418). Preserve unstated conventions as NA. Keep adjusted totals
  out of harmonisation. No new monetary conversion or fallback.
- Niger `_/CONTENTS.org` entries for #679, #812, #2212 and #2191.

## §4 Invariants and assumptions

- The 2011 welfare key is `grappe, menage` without `hid`. Both language
  editions agree. Only 3,859 of the 3,968 cover keys have an aggregate.
  The producer names `hhweight_poverty` for that subset (Basic Information
  §8, PDF p.14). Preserve ordinary sample weights.
- In 2014 all 3,617 triples are unique. Omitting `EXTENSION` reduces
  them to 3,558 pairs. A second cover would remove valid welfare keys.
- `P1P2_Conso.depan` records annual items. The welfare totals are separate
  series. Validate the visit adjustment and rounding against those lines
  only in tests. Never recompute or fill the amounts in the builder.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| 2011 `hid` | New named formatter for this block only | The welfare file omits `hid`. Lowercase pairs passed to `niger.i` select the EHCVM namespace. Check the 2011 panel convention against every cover key. |
| 2014 `i`, both waves’ `v` | Reuse | The sample mapping and standard cluster join already supply them. |
| Annual series, evidence | Extend | Two wave-local declarations and calls to the existing melt. Leave country and EHCVM hooks alone. |
| Eligibility and derivation | Reuse | The existing selection uses the price convention on each row. |

## §6 Maintainer decision

On 2026-12-28 the maintainer approved the four ECVMA series.
`dtot`, `dalim` and `pcexp` carry the partial timing adjustment to
second-visit food. The 2011 base “July/September” refers to that part
only. The 2014 adjustment is inferred and its base is unstated.
`dnali` has no stated price convention. `pcexp` adds a spatial adjustment.
Keep the six simple ConsoMen rescalings out of the table. Neither
wave supplies an eligible total for harmonisation.

---

### Phase 3 — verification

- **`welfare_hid` and both `idxvars` — OK (§§2, 4–5).** The 2011 cover
  verifies the key on all 3,968 households. The later triple preserves
  3,617 households over 3,558 pairs. The existing panel walk supplies
  3,529 links, of which 3,431 reach a 2011 welfare key. Matching by
  string would add an unrelated split-off. No missing clusters or
  collisions within either welfare wave.
- **`_CONSUMPTION` and `consumption` — OK (§§2–6).** The shared melt
  preserves all 29,904 amounts and all published sizes on the correct
  households. The 109 sample-only households have no aggregate.
  The existing 20,231 sample records, 37,938 EHCVM native rows and
  12,646 harmonised rows agree exactly with the pre-change build.
- **`_CONSUMPTION_EVIDENCE`, source checks and guide — OK (§§3–6).**
  Working at source precision, the annual items reproduce all three
  household amounts. The five-zone visit adjustment is tested on every
  key, with no official index values assumed. An independent 2011
  roster check explains the 467 half-person denominator differences.
  The spatial step reproduces both waves’ `pcexp`. The guide example
  recovers 3,431 linked pairs.
- **Test scope — OK (§§2–5).** `tests/test_consumption.py` keeps the
  EHCVM registration checks on the same releases and extends the
  evidence checks to the ECVMA series. `tests/test_consumption_data.py`
  checks original EHCVM and combined coverage, prices, keys, weights
  and counts. No changes to the shared selector, samples or crosswalks.

### Household keys in the 2014–15 configuration

CI on `5e1aeda27` caught the fixed count of eight household blocks in
`test_niger_2014_15_extension_key.py`. On development at `e702cc57f`
all eight use the three columns required by #679. The sole addition in
this patch is `consumption`, which uses the same three columns in the
same order. Check the complete set of names so that a missing block
cannot be masked by a new one. The single-column exception for the
cluster projection and the script and crosswalk checks are unchanged.
