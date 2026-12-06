# Prior-art ledger - #1226 Niger 2018-19 shared s05 slot expansion

Inherits [STANDING.md](STANDING.md) and the
[Niger s05 source ledger](823-niger-community-prices.md). Search tier: pinned
Git and ripgrep, the #1226 tracker checkpoint, and source-free controls. Base:
`1270d0940699f2eb7bc9062873393f87ffc18c9e`. This is a Niger-only successor,
not a reconstruction of the already reviewed Mali key work in #1922.

## §1 Task, restated

Replace the duplicated slot expansion in Niger 2018-19
`_s05_community_prices` with the existing EHCVM helper. Move no price,
admission, repeat, label, quantity, provenance, column-order, or index behavior.
Do not change CS07, the shared helper itself, or another country's producer.

## §2 Existing machinery

| Symbol at base | What it does | Verification and decision |
|---|---|---|
| `ehcvm.py:204-222`, `community_price_slots` | Aligned slot-major expansion, `obs = slot + n * rank`, strict price conversion | Reuse unchanged. Existing Burkina and Mali s05 tests exercise it. |
| `Niger/_/niger.py:2523-2581`, `_s05_community_prices` | Niger admissions, source ordering, expected output order, copy and positive-price rules | Reuse local policy and remove only the duplicate expansion; extend #823 synthetic tests. |
| `Niger/_/niger.py:2073-2089,2453-2520,2584-2608` | UTF-8 packaged readers, strict D3/D4 code bridge, native given fields and registry inputs | Reuse unchanged (tested by #823 and #926). |
| `Niger/2018-19/_/community_prices.py:36-60` and own `mapping.py:617` | Sanctioned reads and writes, finish and then registered derived quantity | Unchanged (tested by #823). |
| `Niger/_/niger.py:2281-2329,2365` | Earlier CS07 selection and common finish | No change (tested by #1087 and #1091). |

## §3 Definitions in force

Niger `CONTENTS.org:1371-1472` gives `v = format_id(grappe)`, real
`visit = vague`, `unknown_variety`, and two native FCFA quote slots in
`s05q03` and `s05q04`, with no quantity answer and no household source
identifier. The producer constructs one quoted native unit after filtering
under its own derivation key; this is not a mass or reported weight.
The S05 size digit, not the contradictory Louche labels, decides size.
The earlier CS07 quantity is a reported weight; it is not a template for
S05 (`CONTENTS.org:1485-1494`). No conflicting price WAITING entry was found.

## §4 Invariants

- Normalize label/code source positions as before and admit only `Existe=1`;
  drop exactly equal raw records before price coercion and rank. Rank within
  the old native cluster/product/unit and file order.
- Coerce Niger's local price operands before invoking the strict helper.
  Missing, unreadable and nonpositive values remain unserved; no CS07
  positive sentinel mask is imported.
- Keep the native slot as a distinct coordinate during the local same-slot
  copy check, even when the numeric obs is unusable. Do not compare equal
  values across slots, renumber priced survivors or reorder output.
- D3/D4 collisions still raise; never resolve them by a new s05 variety
  convention. Maintain data inputs, registry, key/dtype/payload contract and
  other caller behavior. Follow §0 for I/O and build-fingerprint conformance.

## §5 Reuse decision

Reuse the existing slot helper with just the locally coerced price operands.
Restore the native slot coordinate positionally from its slot-major repeat
contract. All scientific and eligibility decisions remain local. Verify with
a manually specified exact frame and next to the authenticated old helper
on invented adversarial data. No raw stress case or new source evidence.

## §6 Open issues

None needed for this mechanical Niger change. A common Preferred-variety
routine spanning non-ISA adapters is separate. No changes to the guarded
Mali optional label path, Burkina price coordinate/tin decision, or Mali #821.

## Phase 3 verification

- `_s05_community_prices` — OK (§§2–5). The exact hand-enumerated
  slot/payload frame passes old and candidate producers. A separate pinned
  code differential found exact equality on 48 invented scenarios, 1,057
  returned rows, including 13 empty frames and 27 scenarios with a
  missing rank. Both arms refused the same five deliberate length mismatches.
  A helper witness observed exactly one call with the expected two aligned
  numeric slots. All six mutants failed the manual oracle.
- Evidence receipt SHA-256 `89d33df532e36bfffd14390246f6b9a3248ef41e97b8c9be28397314635407a6`. No native-source inference
  follows from these tests, and no new survey or instrument facts arose.
