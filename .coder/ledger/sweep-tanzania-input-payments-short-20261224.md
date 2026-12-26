# Tanzania plot inputs in both seasons (GH #2097, #2395)

**Search tier used** — ripgrep and Git. This follows
`sweep-tanzania-input-payments-20261224.md` and the decisions of
2026-12-24 on eleven payments (Q37) and the two recent rounds (Q38a).
The 2026-12-26 decision adds one inferred short-rains amount in 2020–21.

## §1 Task, restated

Add the short-rains sections to Tanzania's 2019–20 and 2020–21
`plot_inputs`. Preserve amounts, units, within-season placement and
reported zeroes. Multiply the eleven reviewed long-rains payments
and one 2020–21 short-rains DAP payment by 1,000. Expose the original answers through the derivation registry.
The 2008–15 folder and the separate 2014–15 Extended member remain
outside this change.

## §2 Existing machinery

Country functions below are under `lsms_library/countries/Tanzania/_/`.

|Symbol|Use|Checks|
|---|---|---|
|`tanzania.py` `plot_inputs_for_wave`, line 1446|Reuse within each season. Leave the shared whole-file digest untouched|GH #637, #1119|
|`tanzania_input_payments.py` `payment_lines`, `with_payments`|Extend the payment matching and preserve the existing refusals|Synthetic slots, absent and duplicate rows, released totals|
|`_as_long_rains`, `modern_plot_inputs`|Reuse the long-rains builder for 3B and 4B by renaming their question prefixes. Restore the native seed observation and set season before concatenating|GH #1831 synthetic and country comparisons|
|`plot_inputs.py`, `updated_ids.json`|Keep the #1287 declared-folder failure and existing post-build panel walk|GH #1287, #1831|
|`lsms_library/transformations.py` `nitrogen_kg`, `seed_kg`, `fertilizer_rate`|Reuse the existing equivalents and annual denominator|Synthetic season filter and paired builds|

## §3 Definitions and conventions

- `STANDING.md` §§3–4 and `lsms_library/data_info.yml` entries for
  `plot_inputs`, `Value_purchased`, `input_obs` and `season`.
- `Tanzania/_/CONTENTS.org` entries on GH #637, #1119, #2097,
  #2284 and #2395. Seasons are the two sections actually asked.
  The 2019–20 short-rains questions can carry copied long-rains
  labels. No calendar year is inferred. The #1119 crop marker keeps
  the plot-level crop key complete.
- A plot can carry the same input in both rains. Keep the two lines.
  The #637 sum of two slots naming the same fertilizer within a
  season also applies to their payments. Only seed and organic
  fertilizer have a purchased amount and unit.

## §4 Invariants and assumptions

- Signed answers are matched before household remapping. Each record
  has a digest of its wave and file household plus a digest binding
  the recorded plot, input, native observation, question, quantities,
  payment, purchase units and relevant gate answers. The separate
  household digest permits a subset of the survey. Each listed
  household present in either module of the relevant season must have
  one match per reviewed payment. Bind the native question name, even
  when using the common A-section builder on B-section data. An altered
  answer, an exact repeat or a conflicting copy of the same slot stops
  the build before that slot can be added. The input reader also requires complete coverage.
- Matching uses the local `harmonize_input` table by directory so the
  public reader works from outside a wave folder. There is no
  price-based rule for another answer. A recorded zero stays zero.
  Positive amounts without an eligible record, duplicate carriers
  and negatives are errors. The prior no-payment treatment of an
  unused slot reporting zero is unchanged.
- Each wave script reads its own A and B sections. The two GH #1831
  leaf digests change with those wrappers. The Makefile, publication
  policy, panel link rules and version remain unchanged.

## §5 Reuse decisions and evidence

The 21 plot and six seed variables used by the builder have matching
meanings across the two seasons in each release. The 2020–21 zero
code on purchased seed quantity says “none” in 4A and “hakuna” in 4B.
No new map is needed. A fresh comparison of both long-rains sections
found all five reviewed 2019–20 payments and all six in 2020–21.
Their totals of 353 and 432 shillings become 353,000 and 432,000.

One 2020–21 plot reports the same amount of DAP and a 1,000-fold
payment difference between seasons. The maintainer approved treating
the reported 32 shillings as 32,000 in the short rains on 2026-12-26.
This is an inference about the payment. Dividing it by the reported
kilograms used gives 1,280 shillings per kilogram. The median among
other households is 1,450 on 22 short-rains lines and 1,400 on
221 lines over both seasons. The purchase quantity is unknown.

Isolated cold builds against `cfea9c0ae` preserve the original 9,815
long-rains keys in order, every quantity and purchase unit and all
payments outside those eleven. Short-rains rows number 326 and 1,438
with reported payments totaling 1,421,807 and 20,214,381 shillings.
The 2020–21 total rises to 20,246,349 shillings after the short-rains
correction. There are 11,579 rows across both seasons and both waves.
Among 42 requests, 36 match exactly and two
raise the same missing-unit errors. Only `plot_inputs`, nitrogen kg,
seed kg and fertilizer rate differ. Nonmissing nitrogen and rate
counts rise from 725 to 763, seed counts from 4,379 to 4,829.
On the 35 plots with nitrogen rates in both seasons, adding both
amounts and dividing by the same area gives a median 77.1 kg/ha.
The individual seasonal medians are 38.5 and 51.2 kg/ha.

## §6 Open questions for the human

Five other short-rains payments remain as recorded. Whether equal
payments in two seasons represent two purchases cannot be settled
from this survey. Keep both rows. Earlier rounds and voucher
questions have a separate scope.

### Phase 3 — verification

- OK (§§2–4) — `payment_lines`, `with_payments`, `_as_long_rains`,
  `modern_plot_inputs` and both wave scripts. The independent
  comparison recovers all recorded payment lines, explicitly checking
  zeros and the duplicate-slot sums.
- OK (§4) — `_fingerprint`, `_answer_fields`, `_answer_digest`,
  `derive_payment_thousandfold` and `inputs_payment_thousandfold`.
  The four seasonal comparisons and independent test digests cover
  correction marks and held answers after ID reassignment. The
  public reader returns all twelve original answers, including the
  four original 3B columns for DAP.
- OK (§§3–5) — On the eleven-payment version all 24 deliberate changes triggered test failures.
  Unchanged and comment-only controls passed. The signature sweep
  changed only Tanzania's 30 table and 180 wave hashes out of 3,256.
- OK (§§4–5) — On the twelve-payment version, 15 checks designed to
  require the new ruling failed on the preceding implementation.
  All 58 payment tests pass with the revised guard. A paired rebuild
  against `a0b07e18c` gives identical indexes and values after undoing
  that one payment and its mark. All 80 zeroes remain. Nitrogen,
  seed and fertilizer rates match for each season and the full round.
  Total payments rise from 205,740,512 to 205,772,480 shillings.
  The set of affected build fingerprints is unchanged.
