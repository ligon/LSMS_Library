# Prior-art ledger — GH #1696 Niger EHCVM parcel inputs

Pin `56e8900145720a389eef8c70876fe9d0ff349b58`. Search tier: Git, ripgrep,
the tracker readback, own forms adjudicated in the campaign authority packet,
and aggregate/card receipts only. Inherits [STANDING.md](STANDING.md) and
the two Mali ledgers.

## §1 Task

The [Dec 1 parcel ruling](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7323194100),
[Dec 1 residual ruling](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7329666192)
and [Dec 2 unit/use-answer ruling](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7356663675)
authorize Niger's own 2018-19 and 2021-22 Q22/Q24, Q27/Q29 and Q30/Q31
parcel inputs beside the existing household rows. Protect the four old
rosters first. Use the same registered table, add `plot_id` at the full
old grain, and never allocate or sum a household line with a parcel.

## §2 Existing machinery

- Niger `_/niger.py` `i`, `plot_features_for_wave` and
  `_ecvma_input_observations` own the identity. Both EHCVM plot-features
  scripts read the same s16a field/parcel source, and each constructs
  `plot_id` from a literal `s16aq02_s16aq03`. Use the same keys and leave
  both plot-features scripts unchanged. Use the existing household formatter
  and framework panel handling, not a new crosswalk.
- `_finish_plot_inputs`, the two `_finish_with_acquisition` wrappers and
  `concat_wave_parquets` are already tested (GH #1123/#1287/#1751 and
  `tests/test_niger_1529_native3c.py`). Reuse their order, the ECVMA slot and
  EHCVM observation tokens, unit sentinels and the guarded write. Only add
  the farm coordinate and nullable answer column through the existing tail.
- Both Mali versions supply the tested pattern for checked use/amount slots
  and ordered s16a/s16b append. Their private projector dispatches Mali
  household keys and maps, and 2021 requires numeric amount columns. Use a
  Niger-specific input projection with the same guards; do not import a
  different country's adapter or change the shared framework. Niger checks
  numeric scalars rather than requiring a numeric pandas container dtype.
- Niger's `u` table already recognizes all six EHCVM household unit cards'
  precise 50/100-kg sack labels. Reuse existing `_unit_labels`,
  `ehcvm.served_unit_labels`, and the metric factor machinery in
  `transformations.py`. Do not add a factor for an unsized sack or cart.

## §3 Authorities

- `niger-1696-source-authority-and-next-dispatch.org` SHA-256
  `a6af8cd55ac071af302df713971f941a47942f149fec526c3a756d5db13abad8`,
  own cards receipt `8030942706d950f38f4583f3ee028cb6882f89421dc7faf73c719a0fefb7f7a8`,
  and manure mask receipt `ec3b604038841f3e945a6644f1b2f0803f25287249f00d28257097799638cda9`.
  Both own 2021-22 forms (PDF p. 72) mark Q24a 98 as an unknown
  corralling quantity. The receipt counts 284, all Q22 Yes with no unit.
  Mask only 2021-22 Q24a 98 and retain the separate use answer.
- Own Q24b in 2018-19 states 100/50/25 kg. The 2021-22 Q24b has three
  named sack sizes without mass. The 2018-19 Q29 cards have a generic Sack;
  each 2021-22 Q29 card explicitly states 5/10/25/50 kg. Q31 uses grams,
  kilograms, litres and sachets independently in each amount/unit pair.
- Independent slot census `ba3714a20d6bd8ef81a7248046caa5721f69b36175e882f9206db1f9e1d8163e`:
  20,052 / 17,187 use answers and 10,161 / 6,333 measured amounts with
  5,103 / 3,194 recorded zeros, before parcel key admission. The three
  2018-19 missing answers are on the same source row with no input content,
  not three separate holes (`f6b4d36f9dc456e19c46773faf26dd28b613bcca55742097bd55d7c7ad4cb36a`).
- The card inventory's nonnumeric hint was from pandas container dtype,
  not Stata storage. The separate exact-header/scalar receipt SHA-256
  `7d578cfb3d64c6472d57ceb2d7f50b2ff64f584c55dd65e2e2ce66dd41dfbae1`
  confirms the two Q29b1 fields are Stata int8 with 1,030 and 713
  integer observations (1,012 and 694 zeros), and 2021-22 Q31b1 is int16
  with 408 integer observations (188 zeros). The object containers held
  integers and missing markers, no strings. Do not add a text, decimal
  comma or amount coercion policy. A malformed field is named without
  revealing raw values.

## §4 Invariants

- ECVMA 2011-12 retains both independently gated rainy 2C and dry 3C
  rosters, including their source-qualified `as02cq02` and `as03cq02` slot
  tokens, and 3C 08b remains total FCFA, never a unit or factor. ECVMA
  2014-15 still uses uppercase `AS02CQ02` and
  `GRAPPE/MENAGE/EXTENSION`. EHCVM retains `E_` household ids, both
  all-used filters and the full old gift, purchase, seed and unit payload.
- `Applied` is optional for Niger, only populated on explicit Q22/Q27/Q30
  use answers (`Manure?`, `Inorganic Fertilizer?`, `Phytosanitary products?`).
  It does not become a second s16b gate. Amount rows keep actual zero,
  missing amounts create no amount row, and a unit alone does not qualify.
  Capturing Q23 as purchased/gift, Q25–26 household refuse and Q28
  application count is out of scope.
- S16a has no household-acquisition payload, and no area value is used here.
  Unknown unit on a retained row stays `Unknown`, and a duplicate or
  invalid retained native key refuses before any write. Use the existing
  Niger labels, including `DAP` and its pre-existing 0.18 assumptions;
  no default EHCVM parcel rate or nitrogen basis change.

## §5 Reuse and verification

Use the scoped wave scripts and existing country concatenator; read each own
s16a once with the sanctioned reader, with a literal source operand. Keep all
existing old-key components and use `Farm-level` on every original row.
Use only synthetic fixtures and tracked metadata at author time. Verify
the producer, public Country/Feature, optional columns and supported scoped
views, explicit sack conversion and unchanged old payload.

## §6 Open native work

Independent review must check the two exact own s16a/s16b pairs,
measure plot-feature key parity and repeated-key guards, verify
the existing household comparisons and item conversions, and show that
warm public reads open no underlying source. No new native coverage
or release is claimed here.

## Phase 3 — source-free verification

- OK (§§2, 4–5): the real EHCVM Wave scripts and their unchanged paired
  plot-features scripts received only invented inputs. Their exact
  `(t, i, plot_id)` keys agree. Plot amount rows retain their own units
  and zeros, use-answer rows retain No/Yes separately, and s16b
  acquisition columns are null on parcels. Historical slots and test
  expectations for the s16b-only identity guard are preserved.
- OK (§§3–4): numeric observations in object Series are retained and
  nonnumeric or infinite inputs are refused without exposing a cell.
  Q24a 98 is masked only in 2021-22, while a 2018-19 98 and known numeric
  amounts with 98/9999 in other fields are retained in invented controls.
  Generic/size-only sacks have no factor, the own mass-bearing parcel
  sacks use the existing resolver, and the existing s16b 50/100-kg
  labels and amounts remain as before.
- OK (§§4–5): default and scoped Country and Feature preserve keys and
  values. A private real L2 country cache serves both grains and the
  historical subset warm with no synthetic producer call or cache rewrite.
  Farm-level DAP nitrogen stays at the existing factor in the control.
  The explicit literal plot-rate join matches the synthetic plots; the
  default parcel route still has no match.
- Metadata-only census across all 38 countries changed 25 of 558
  country-table hash slots and 100 of 2,335 wave-table slots, all Niger
  (25 per wave). No build-transform fingerprint (0 of 44) or framework
  import fingerprint (0 of 38) changed.
- 181 tests passed with a single xdist loadfile worker, in network-isolated
  private roots in the mounted venv. Controller and worker imports were
  asserted against the exact checkout. `make api-audit` passed.
  Command/identity logs and census files are under
  `/local/job42516394/isa-niger-1696-author.5cAA4TLW/`. No native producer,
  data acquisition or publication occurred in this author lane.
