# Prior-art ledger — #1226 shared S05 Preferred variety

**Base:** `881d9bb0d07ea0af1f80825422c20930fcfe8063`.
**Search:** exact Git and ripgrep, recorded issue/rulings and sealed #1226
packets, including exact optional b641100e and 3fbd5078. No source data.

## §1 Task

Extract the ruled Benin-style Preferred variety convention from its
already landed Mali implementation. This recovers the applicable
pure shared part of the S05 consolidation without redoing landed slots,
Mali optional-selector identity, Burkina's fixed coordinate, or Niger
reader/slot work. No new country or release is added.

## §2 Existing machinery

- `ehcvm.py:204–222` expands already admitted S05 price slots and
  caller-supplied observation ranks, with no eligibility policy.
- `Mali/2018-19/_/mapping.py:471–527` has the exact landed Preferred
  convention and packaged UTF-8 item mapping; `test_gh821_mali_s05_community_prices.py`
  covers quotes, missing prices, keys and optional Country/Feature.
- `Benin/2018-19/_/mapping.py:323–375` is the maintainer's default
  convention, not authority over Mali's input rules. Keep the
  out-of-scope Benin/Guinea-Bissau/Senegal callers unchanged here.
- `Burkina_Faso/2018-19/_/mapping.py:410–503` already shares slots.
  Its priced-line key contains *both* native product and unit-size
  codes. The PRICE instrument has only two price fields, unlike the
  three quantity/price FOCUS rows. Registered Quantity is one quoted
  native unit, not observed mass. Keep the reader and the December 1
  household tomato-tin fold. `test_gh1226_burkina_community_prices.py`.
- `tests/test_gh926_ehcvm_reader_callers.py` exercises packaged lookup
  callers under actual C/ASCII and UTF-8. The landed Mali sector
  grain and optional-label rule are anchored in its preceding
  `1226-mali-optional-key.md`. Neither file is reimplemented here.

## §3 Definitions

Follow STANDING.md, `data_info.yml` and the December 1 #1226 ruling.
Count distinct *retained native product codes* under the Preferred
item across its wave. For shared Preferred groups give each source
row its recorded code, else the existing `unknown_variety`. Do not
count quotes, observations or clusters as varieties. The caller, not
the helper, defines admission. Mali keeps all supplied S05 records,
including nonpositive, missing and equal quotes. Its quantity is typed
NA and its district/cluster grain is grappe plus source vague, not
a household or a passage guessed from the survey year.

## §4 Invariants

No change to numeric-code/source-label interpretation, row admission,
native indexing, units, slot values, duplicates/rank, Quantity,
Derivation, #821 or UTF-8 readers. Preserve existing checked mapping
native product to Preferred item. Preserve the separate optional
`(t, j)` public disambiguation after labels change. Burkina's original
price key is a coordinate, not a reported variety or the default rule,
and is not changed. No sanctioned raw, project cache, or hosted action.

## §5 Reuse

Consumer-neutral pure helper accepts aligned item and native code
Series prepared by the caller. Adopt it only at the existing Mali
default calculation. Reuse all current gates and slot expansion.
Use actual generated Wave readers/writers and public Country/Feature
scope plus exact stock fixture comparisons. Do not introduce any
cache-key exclusion to conceal a packaging/source change.

## §6 Limits

No currently selected broader non-ISA sharing or complete #1226
closure, and no Niger reader/upstream change. Current optional stack
targeted S05 paths match hosted; compose privately and apply actual
review/CI authorization separately.
