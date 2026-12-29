# Prior-art ledger - #1226 Mali s05 optional-label keys

Inherits [STANDING.md](STANDING.md) and the [Mali s05 source
ledger](821-mali-community-prices.md). Search tier: pinned Git and ripgrep,
read-only GitHub issue/timeline/PR metadata, and an invented standard-library
key-count witness. No library import, runtime tests, or raw sources in this pass.
Developed against hosted development `1123ff278a988a77447e02d8a1921cec8a3b6e23`.

## §1 Task, restated

Complete the Mali 2018-19 portion of #1226 without losing the identity of
either reported quote. Under the approved Benin-style Preferred convention,
`variety` is the native product code only where multiple retained native
products have the same Preferred `j`, otherwise `unknown_variety`. Under
an optional item-label view, repeat the identity discrimination on the
requested `j`, using recorded native product codes where the optional label
now equates distinct products. The owner ruled this in
[comment 7323198816](https://github.com/ligon/LSMS_Library/issues/1226#issuecomment-7323198816).
Burkina's tomato-tin fold remains as ruled and Mali 2021-22 source availability
belongs to #821.

## §2 Existing machinery

| Source at the pin | Role and verification anchor | Decision |
|---|---|---|
| `lsms_library/countries/Mali/_/CONTENTS.org:1834-1915,2805-2811` | Country release, module and source-grain authority, with measured prior acceptance | Preserve newer checkpoints over explicitly historical scope. |
| `Mali/2018-19/_/community_prices.py:9-17`, `mapping.py:430-524` | Sanctioned read/write, own item and sized-unit interpretation, rank, current product code in every variety | Extend the producer only to change the ruled key representation and retain its exact code separately; reuse current read and unit paths. `tests/test_gh821_mali_s05_community_prices.py` exercises valued, missing and repeated slots. |
| `lsms_library/ehcvm.py:204-222` | Existing `community_price_slots` does pure aligned source-rank/slot expansion with no filtering, policy or unit coercion; `tests/test_gh1226_burkina_community_prices.py` | Reuse for Mali instead of a second slot loop. Set Mali quantity payload explicitly rather than borrowing another country's rule. |
| `Benin/2018-19/_/mapping.py:323-375` | Distinct native product count by served `j`; conditional native variety and existing sentinel. `tests/test_gh1226_benin_community_prices.py` | Reuse the convention, not Benin's product dictionary source, units, quantity or dtypes. |
| `Burkina_Faso/2018-19/_/mapping.py:448` | `SourceProductCode` already names recorded community-price product provenance. `tests/test_gh1226_burkina_community_prices.py` | Reuse the column convention; do not alter Burkina. |
| `lsms_library/country.py:585-615,4544-4742,9085-9096` | Scalar and dict `{'j': ...}` share the food label resolver downstream of storage; the generic non-reaggregating view keeps rows but can duplicate keys. `tests/test_food_labels.py`, `tests/test_label_selection.py` | Keep label selection, missing/strict behavior and attrs. A narrow post-relabel helper is required for Mali s05, not a change to the generic food contract. |
| `lsms_library/data_info.yml:236,364-366,396-399`, `lsms_library/feature.py:883,1175` | Canonical seven-level grain, `unknown_variety`, per-country dispatch and alignment | Reuse with no new index level, no Feature-only fix, and no in-Feature reducer. `tests/test_community_prices_variety.py`, `tests/test_gh1909_market_cluster_grain.py`. |
| `Mali/_/data_scheme.yml:506-568`, `tests/test_mali_community_price_readings.py`, `tests/test_mali_community_prices_builder.py` | Both waves share the public grain and script materialization; 2014-15 carries genuine EAC-I variety/visit/weight semantics | Scope provenance to the EHCVM wave and declare the country column optional if added. Do not make EAC-I rescope or implement a new country compiler. |

Reconciled [#1374](https://github.com/ligon/LSMS_Library/pull/1374),
[#1505](https://github.com/ligon/LSMS_Library/pull/1505),
[#1752](https://github.com/ligon/LSMS_Library/pull/1752), and the UTF-8
[#1846](https://github.com/ligon/LSMS_Library/pull/1846) /
[#1847](https://github.com/ligon/LSMS_Library/pull/1847) landings. The GitHub
issue now preserves earlier evidence under a dated residual, and all nine
comments were read. No exact private consolidation candidate is bound by the
issue, timeline, or searched reachable source history. Earlier handoff notes
or a later supplied exact private commit are evidence to recover, not code to
recreate from a synopsis. The private rehearsal has no tested equivalence to
today's public tree without that pin.

## §3 Definitions and conventions in force

- The sampled cluster is one `grappe` with one `vague` per field period in
  this EHCVM wave. `v` is `format_id(grappe)`, and `visit` preserves
  the recorded `vague`; there is no household `i`. The source has
  `s05q01` native product, `s05q02` sized unit, and `s05q03/s05q04`
  recorded FCFA quotes. It reports no quantity, kg or separate variety field
  (Mali `CONTENTS.org:1846-1879`). Keep its own label in `Description`.
- The observation key is `(t, v, j, u, variety, visit, obs)`.
  `obs = slot + 2 * source_repeat_rank` is quote identity, not a convenient
  way to break an optional-label collision. Repeated identical or irregular
  slots in this instrument are not dropped. Missing/nonpositive prices remain
  observations. Each approved unit code retains its distinctly sized label.
- The historical note says "community (market) price | 2014-15 ONLY"
  (`CONTENTS.org:767`), explicitly superseded at line 1839, and the older
  2018-19 checkpoint says the "full unit-size label is retained" (line 1868),
  explicitly replaced at lines 2808-2811 by household-sized spelling.
  "2021-22 has no equivalent" remains a historical assumption, not a
  retrospective fielding verdict (lines 1894-1909).
- `harmonize_food` in the Mali country Org file uses `Code` for its
  own existing text lookup and year flags such as `2018-19` at lines
  171-190, not the native numeric s05 `s05q01`. The optional label is
  allowed to be a label several products share, not a unique product name.
  (Corrected 2026-12-23: `x` and `---`, which this sentence named, are not
  labels. By the maintainer's ruling of that day they are missing labels, so
  `labels='2018-19'` now serves the Preferred view and every product keeps its
  own key; a real shared label still reaches the native-code `variety`.) Native
  codes are data to retain, never inferred from Description, optional label
  or another instrument's dictionary.

## §4 Invariants and failure split

Landed Mali always serves the product code as `variety` at
`Mali/2018-19/_/mapping.py:505`, so the private two-product optional-key
regression does not establish a defect in that same shape at this pin.
Changing default variety alone would introduce it. The visible 2018-19
change is the claimed sentinel rule plus independently sourced optional
provenance. Distinct products with the same optional `j` use their own
native code for that target group throughout the wave, even when their
current cluster, unit, visit, or obs already separates rows. Independent
cases keep their sentinel. Restrict to `Mali/community_prices/2018-19`
with a genuine non-Preferred `j` selector, preserve row order, all other
key coordinates and payloads, and do not aggregate, select, or renumber.
Malformed or absent provenance must not create a guessed identity. A legacy
warm frame with no SourceProductCode already carries its native code on every
2018-19 row under the old producer. Verify and explicitly preserve this
legacy shape or fail loud on a malformed sentinel/code combination.

An invented standard-library witness (not the product path) gave 10 rows in
all views, 10 unique default keys, eight unique optional keys with the
proposed default variety but no optional fix, and 10 after optional
discrimination. It includes a repeated source item, same-key colliding
products, a third product in another cluster with the same optional label,
and a noncolliding sentinel. Existing code and data are unmodified.

## §5 Reuse decision and bounded next change

1. Reuse the current Mali source map and numeric-code provenance. In
   `Mali/2018-19/_/mapping.py` compute the preferred variety from the
   retained products' actual `(j, native code)` pairs across its wave,
   preserve the existing native source order and rank, and pass to the
   existing `ehcvm.community_price_slots` with the admitted Mali payload.
   Keep the declaration `SourceProductCode` optional and scoped at
   `Mali/_/data_scheme.yml`; no wave admission or shared producer
   change required for this pair. Require a valid function from native
   product code to Preferred j, not a rescue deduplication rule.
2. Extend only the registered-accessor post-read path around
   `Country.__getattr__._finish_legacy_result`, sequenced after the same
   `_relabel_j(..., reaggregate=False)` and before market/numeraire, preserving currency
   metadata already attached.
   Reuse the label contract unchanged (missing variant, pass-through and
   strict warning/attrs). Compute distinct nonblank native product codes
   by optional `(t, j)` on the scoped wave, and insert aligned code values
   at the existing `variety` position where needed. Use positional
   assignment, since a temporarily duplicate MultiIndex is precisely the
   live intermediate. Assert unique final scoped observation keys, do not
   collapse unexpected repeats, and do not touch the EAC-I rows or unrelated
   countries. Keep runtime selection outside build fingerprints. This call
   site overlaps the assets branch, so sequence integration with explicit
   review and rerun both synthetic bands before shared CI.
3. Exact synthetic acceptance: extend
   `tests/test_gh821_mali_s05_community_prices.py` or add a dedicated
   invented fixture. Build the real Mali wave path with invented source
   code/label frames and inject that governed materialization at the
   Country I/O seam (not the product logic) for real Country and Feature
   calls. Two products with distinct Preferred labels and colliding optional
   `2018-19` flags share cluster/unit/visit/slots; a third matching target
   from another cluster still uses its code; a fourth unmatched/noncolliding
   item and a similar EAC-I key retain their prior semantics. Check suffixed
   optional selectors (`'2018-19 Label'`), dict/scalar parity, Preferred/None
   exact equality, absence/collision controls, all Price values and masks,
   Quantity NA, native SourceProductCode and Description, same obs 1/2/3/4
   and index names/order, no warning weakening, Country/Feature key and
   payload equality after ordinary Feature all-null-column pruning, and an
   unaffected companion country or mixed-wave control. Compare a
   deliberately unguarded candidate against the same fixture. Existing
   Mali s05, legacy readings/builder, generic labels, and community grain
   tests are the first band. Do not run credentialed tests in this phase.

Broader shared s05 consolidation can follow or share an integration stack,
but is not a mechanical move until the exact private candidate is recovered
and its country-specific eligibility, units, count/weight and duplicate rules
are independently reviewed. In particular, Niger's first-entry/duplicate
elision and derived count and Burkina's priced-line coordinate are not Mali
semantics. Do not split the default-key change from the matching optional-key
remedy into an independently deployable commit. Declare the remaining
helper work explicitly if only the Mali pair lands.

## §6 Open questions and verification limits

- Recover the exact private composition and test results if available.
  No current matching object ID was found in inspected refs/timeline.
- The pure post-accessor change is outside wave storage; the producer and
  Mali scheme change are real cache input changes. Measure pinned base and
  candidate metadata fingerprints separately rather than assuming that only
  this one materialization moves, and report unknown provenance and wake-up
  cost separately from an executed rebuild. No caller bypass proposed.
- Native prevalence is still unmeasured at this base. A later bounded
  source grant could admit the one Mali 2018-19 object, exact held MD5
  `458c323792c9d7d05e36ad7c6686774f` and 880,931 bytes, with exact source
  identity/custody preflight. Replay source -> cold build -> Country ->
  Feature -> independent fresh warm in private roots and reconcile by
  `v, raw product, unit, visit, repeat rank, slot`; compare exact Price and
  masks from a separately constructed witness, no paired-price averages.
  Existing 109,338 rows and 549 keyed clusters are recorded historical
  evidence, not new assertions or automatic release oracles.

## §7 Anchored verification of the paired candidate

- OK (§2-4), native adapter and shared slots. The source-free adapter tests
  retain negative, zero and missing quotes and both slots of identical
  repeat records. Default `variety` is checked against an independent
  set-of-products expectation, and the native code is kept as provenance
  without redefining the EAC-I variety/visit/weight contract.
- OK (§3-5), Country/Feature application. The invented 10-row s05 witness
  has 10 distinct preferred keys, eight unguarded optional keys, and 10
  repaired optional keys. Public calls through the real accessor and
  finalizer agree for short/suffixed/dict selectors and preserve price,
  quantity, native code, descriptions, index order, and the unrelated
  EAC-I row. Coverage is label-driven across clusters. Preferred/None
  identity, strict pass-through, valid old and mixed provenance, and
  malformed rollback-to-guess controls pass.
- OK (§4-5), typed empty requests. The first extended run had 216 passes
  and 12 failures from the added optional string in the asserted empty
  Mali schema. The revised assertion checks that declared column and type
  while keeping the no-rows/no-build/no-rewrite assertions exact. The
  local final regression used two file-based pytest workers and reports
  228 passes (23 credentialed cases omitted, none run). Exact checkout,
  package/config paths and loopback-only namespace were asserted.
- Metadata hash delta at the same base: all 23 Mali country table keys
  and 16 of 60 Mali wave table keys moved. All 16 affected wave keys are
  2018-19. Negative controls Niger were 0/24 country and 0/67 wave, and
  Burkina Faso 0/24 country and 0/46 wave. Build-transform fingerprint
  probes for community_prices, food_acquired, food_expenditures, and
  sample are unchanged. These are key estimates, not rebuilt files.
- No native bytes, protected CI, or wider helper migration were tested.
  The verified patch covers the paired Mali implementation, not the
  entire issue.

### Categorical index review correction

Independent review found that the initial paired candidate cast replacement
codes against the old categorical dtype before adding new categories.
On Parquet-restored categorical levels this discarded both native codes as
NA, and distinct clusters let the incomplete observation keys remain unique.

- The new ordered and unordered categorical round-trip regressions reproduced
  the failure on `9f3b6451b`. Both now pass through the real Country and
  Feature calls with exact native codes, payloads and unrelated coordinates.
- The read-only correction adds missing categories first, then looks up
  the original replacement values and rejects negative positions before
  updating any index codes. It preserves categorical ordering.
- The previously admitted source-free band now reports 230 passes in an
  isolated two-worker loadfile run. Re-running the prior metadata census
  gave byte-identical results. No native inputs or protected CI were used.
