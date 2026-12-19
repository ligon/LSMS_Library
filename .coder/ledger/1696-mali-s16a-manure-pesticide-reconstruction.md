# Prior-art ledger: GH #1696 Mali 2018-19 manure and phytosanitary reconstruction

2026-12-06. Reconstruction based on `1123ff278a988a77447e02d8a1921cec8a3b6e23`.
Search tier: ripgrep, pinned git, live issue, and public INSTAT/World Bank
dictionary metadata. The named rollout branch could not be recovered and reconstruction was authorized.
The author inspected no native survey data. The coordinator supplied aggregate
v02 instrument metadata only, with receipt SHA-256
`1e5507d7a53390bbc1faecb8a79764e0bdf75cb4294412169c9c2cf0836d87b4`.
Inherits `STANDING.md` §§2–5, `CLAUDE.md`, `lsms_library/data_info.yml`, and the
two landed ledgers (`1696-dap-catchall-derivation.md` and
`1696-mali-s16a-parcel-inputs.md`).

## §1 Task and authority

- The [Dec 1 parcel ruling](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7323194100)
  separates s16a parcel and s16b household grains. The
  [Dec 1 residual ruling](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7329666192)
  adds 16A.22–24 and 16A.30–31, then separately Mali 2021-22, Burkina Faso
  and Niger. The [Dec 2 ruling](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7356663675)
  requires `Manure?`, explicitly stated sack masses, and country-specific
  Burkina/Niger decisions. The named rollout branch is not evidence of
  implementation on this pin. Do not redo the landed inorganic parcel rows
  or the recorded literal-catch-all 0.18 nitrogen choice.
- Read `Mali/_/CONTENTS.org:3824–3851` and `:4559–4624` in the full country
  history. The latter explicitly says 2018-19 manure, household refuse,
  phytosanitary and application count, plus all 2021-22 s16a, were unserved on the pin.
  Both notes agree that 2018-19 s16b has area (`s16aq09a/b`) but no field or
  parcel ID (`s16aq02/03`); 2021-22 s16b lacks both. Keep the noted possible
  household/parcel discrepancy in the catch-all unit as recorded, not as an
  implied correction or matching key. Earlier native counts in these notes
  describe historical runs, not the present evidence.
- Wording conflict: the Dec 2 comment says declare `Applied` optional for
  Burkina/Niger "as Mali does". Pinned `Mali/_/data_scheme.yml:354–372` says
  "REQUIRED" and declares `Applied: bool`, and its s16b comment says
  "EHCVM s16b Applied is the per-type Oui answer". Preserve both for Mali.
  Nullable values on parcel amount rows do not make the column optional.

## §2 Source-field authority and admission

The indexed public [Mali 2018-19 F30 variable list](https://microdata.worldbank.org/catalog/4295/data-dictionary/F30?file_name=s16a_me_mli2018)
identifies release `MLI_2018_EHCVM_v02_M` (DOI `10.48529/90e9-4e91`), named
also in `Mali/_/1483-input-source-contract.md`. It establishes these own-field
roles. The public variable cards can now report `v03_M` (DOI
`10.48529/q7pw-3548`), so cite that version separately and do not treat it as
authentication of the committed v02 blob's label dictionary or missingness.

| Source | Role | Proposed projection |
|---|---|---|
| `s16aq22` | Whether animal wastes were used on this parcel | Explicit decoded `Oui`/`Non` become one `Manure?` row with boolean `Applied`, null `Quantity`, `u='Unknown'`; missing is no row. Support the Yes-without-amount case. Its own v02 card confirms 1 Oui and 2 Non. |
| `s16aq23` | Principal mode of acquisition | Separate source field, not a binary purchase, purchase quantity or gift amount. Do not derive those attributes or repurpose `Input_native` (product identity); no acquisition-mode column in this bounded projection. |
| `s16aq24a`, `s16aq24b` | Manure quantity applied and its own unit | One `Manure` row when an amount is recorded, including zero; amount with missing unit is `Unknown`. No amount is no type row. |
| `s16aq30` | Whether phytosanitary products were used on this parcel | Its own v02 card independently confirms 1 Oui and 2 Non, label `Phytosanitary products?`; do not infer from Q22/Q27 or amount presence. |
| `s16aq31a1/a2`, `s16aq31b1/b2`, `s16aq31c1/c2`, `s16aq31d1/d2` | Four amount/unit pairs for pesticides, fungicides, herbicides, other phytosanitary products | Project `Pesticide`, `Fungicide`, `Herbicide`, `Other phytosanitary` independently, with recorded zero retained, no unit-only row and `Applied` null. Never fill one slot's unit from another. |

The v02 receipt confirms eleven Q24b labels, including exactly
`Gros sac (sac de 100 kg)`, `Sac moyen (sac 50 kg)` and
`Petit sac (sac de 25 kg)`. These map to the established sized-sack labels.
The two distinct cart labels, bucket, basket, other and dump truck do not
state a mass. Each Q31 unit independently confirms codes 1–4 as `Gramme`,
`Kg`, `Litres` and `Sachet` (serve singular `Litre`).
Use the wave's existing decoded read, and validate the labels against their
own field on emitted amount rows. No Mali amount in the receipt is 9999,
nor is 9999 a Mali missing rule. The receipt observed 2,354 Q22 Yes
(5 without amount), 4,969 No, 2,481 Q30 Yes and 4,842 No. The four Q31 slots
have 2,481 amounts each and 6,497 zeros combined, all with a missing unit.
Five Q24b units have no amount. Twenty-four Q23 values fall outside the
field's own dictionary, and the projection does not use Q23. These are
instrument counts, not a native comparison of served outputs.

## §3 Reuse and unchanged surfaces

| Pinned machinery | Decision |
|---|---|
| `Mali/2018-19/_/plot_inputs.py:15–25`; `mali.py:1021` | Reuse the same per-wave script and existing decoded s16a read, plus historic 2018 bare `ehcvm_household_ids`. Do not change the numeric s16b read or `s16b_plot_inputs_for_wave`. No additional source read for the projection. |
| `plot_features_for_wave` (`mali.py:170`); `ehcvm_parcel_inorganic_inputs` (`:1738`); `ehcvm_plot_inputs_with_parcels` (`:1810`) | Reuse the `{field}_{parcel}` formatting, parcel column/answer shape and checked concatenation. Use one private projector behind the old wrapper and lay out the old slots first. This preserves the exact old output prefix and lets the same duplicate-key guard see content from all three blocks. An answer or amount on a keyless row refuses; an empty placeholder is no record. Reject duplicates without reduction, and never call the EAC-I finalizer with its sentinels and summing. |
| `_input_labels` (`mali.py:1601`); `Mali/_/categorical_mapping.org:625–644`; `data_info.yml:183–191` | Reuse registered `?` semantics and the five existing amount labels plus `Phytosanitary products?`. Add only the missing `Manure?` mapping and annotate the 2018-19 use/type coverage. No registry or scheme change. |
| `ehcvm_unit_labels` (`mali.py:970`); `categorical_mapping.org:74–169`; `_parse_explicit_metric` (`transformations.py:1781`) | Keep the old inorganic unit adapter unchanged. A new field-local card adapter restricts what a Q24b or Q31 amount can mean; reuse the mass parser through exact aliases to existing `Sac (100 Kg)` / `Sac (50 Kg)` / `Sac (25 Kg)` for a verified sized sack, and preserve named nonmetrics without factors. Never borrow a sized bucket or a truck capacity. Align cart spellings with existing Mali carts without conjoining donkey and ox. |
| `nitrogen_kg` (`transformations.py:7160`); `fertilizer_rate` (`:8651`) | Leave both unchanged. `Manure?`/`Phytosanitary products?` are answer-only, pesticide rows do not match N shares, and organic manure deliberately has no default share. Disclose attributable match diagnostics/use-answer and organic coverage changes; require unchanged prior nitrogen numeric output, catch-all derivation and `on='plot'` join. Leave Mali's default `on='parcel'` underscore split unresolved. |

`(t,i,plot_id,input,crop)` stays unique. New records use `CROP_NA`; no crop
expansion, raw carrier, `v`, household purchase/gift, or household allocation.
Existing inorganic/household payload, attrs, other waves and order/provenance
remain unchanged. Q25–26 household-refuse and Q28 application count are
outside this add-on. Record the instrument evidence and 2018-19 scope in
country `CONTENTS.org`. Measure metadata-only fingerprints of Mali
and unrelated controls before making invalidation claims.

## §4 Explicit sacks with household effects are a separate comparison

The ruling permits kg per sack only when that unit is explicitly sized in
its own release label or questionnaire card. Do not apply the Q24b weights
to s16a Q29's plain `Sac` or any s16b unit by same word/code. This add-on can
use the existing parser for a verified parcel-specific sized label. A change
to a shared `u` mapping or household `u` adapter that reaches existing rows
needs separately scoped source proof and impact disclosure. Compare each
s16b used/gift/purchase slot and old/new household-grain kg coverage and N
results, including positive amounts that newly convert and their kg/N delta
by wave/label. No guessed factors, no change to reported amounts, and no
pooling household and parcel conversions.

## §5 Verification and remaining native gate

- **OK (§2, §3, §4), fabricated tests.** Implementation commit
  `75fb4c4546d3040fc5656a4cd86c216b83d65493` passed 200 source-free checks,
  28 new, on the pinned Python with `unshare -rn`, private roots, exact
  checkout imports, one build/BLAS thread and two loadfile workers.
  Run `pytest -n 2 --dist=loadfile -m 'not requires_s3'` on the new
  `test_gh1696_mali_s16a_manure_phytosanitary.py`, the existing
  `test_gh1696_mali_s16a_parcel_inputs.py`, `test_mali_1483_header_adapter_20261110.py`,
  `test_mali_plot_inputs_script_route.py`, `test_1696_dap_catchall_nitrogen.py`,
  `test_use_answer_convention.py`, `test_mali_input_use_flags.py`,
  `test_gh1118_mali_missing_input_units.py`, `test_mali_plot_inputs_crop_marker.py`
  and `test_gh905_mali_purchase_totals.py` under `tests/`. The API fixture
  uses the real wave configuration, private parquet write/read, Country
  finalizer and Feature assembly with invented parcel, household and sample
  inputs and no real panel mapping. Retained placeholder, malformed and
  duplicate-key controls do not allow reconstruction of missing survey facts.
- **OK (§3, §4), pinned baseline.** A separate source-free comparison
  used the base commit's actual Mali module, s16b adapter, 2018-19 writer
  and categorical table. Exact comparison of 3 prior household and 5 prior
  inorganic rows covers index/order, dtypes, values, attrs, two source reads
  and one write. The 12 appended records contribute no N, and numeric
  `nitrogen_kg`, `fertilizer_rate(on='plot')`, literal DAP derivation
  attrs and the used/gift/purchase household factor vectors are all exact.
  The diagnostic adds 4 skipped answers, 8 unmatched amounts (including 2
  refused organic rows) and 0 matched amounts on this invented fixture.
  Neither this comparison nor the receipt is an observed native API result
  or a native household kg or N impact measurement.
- **OK (§3), metadata-only cache scope.** `make api-audit` passed with 15
  applicable catalog entries listed and no untracked hashed build inputs.
  Across the two declared cache tiers, 15/15 sampled Mali fingerprints
  changed for `plot_inputs`, `plot_features` and `sample`, consistent with
  the shared Mali build module and the country categorical table being
  folded into wave and country hashes. 8/8 Burkina Faso and 10/10 Niger
  controls (`plot_inputs` and `sample`) were identical. These are hash
  comparisons and do not read cached outputs or measure rebuild times.

- Minimum separately authorized native check: authenticate only Mali
  2018-19 `s16a_me_mli2018.dta` (committed sidecar MD5
  `f509d90b4557ed049ac4d5cfb6455bb0`, 3,545,863 bytes) and
  `s16b_me_mli2018.dta` (`4c5a9f33e93b9f7655fdee856cbe8fc7`, 643,645 bytes)
  per `Mali/_/1483-input-source-contract.md:99–111`. Audit own raw and mapped
  categories separately for Q22/Q30, Q24b and each Q31 unit, authenticating
  a workbook only if needed for unlabelled codes or stated masses. Make an
  independent keyed oracle from questions, not production helpers. Compare
  added keys/Quantity/u/Applied, answer/amount/zero/missing/duplicate cases,
  Yes-without-amount and unlabelled-code counts, and exact old/new household
  and inorganic slices. Use no sample/weights/other surveys, no shared cache
  and no native public API call under that grant. A wider native API check
  needs its own dependency and execution scope; source-free parity does not.

## §6 Separate residuals

Mali 2021-22 needs its own F29 raw schema and unit cards, keyed-placeholder
handling, and the implemented `ehcvm21_i` per-wave namespace/public ID
conversion, not the 2018 parser's raw ID rules. Burkina Faso/Niger need
their own verified parcel keys, `plot_id='Farm-level'` on s16b, optional
`Applied` with household NA as ruled for those countries, and per-wave
manure/inorganic/phytosanitary field and label cards. Only Burkina 2021-22
has the specific ruling to mask Q24a `9999` and use source-qualified
literals for unlabelled Q24b `11` and Q23 `6`; no cross-country carry-over.
Neither the later rollout nor whole GH #1696 is addressed by this ledger.

The next increment should begin with Mali 2021-22's own question/label receipt
and a synthetic check of which content-free rows are placeholders before any
namespace conversion. Do not move this branch to account for the pending
integration PR or assume every native rollout revision has a resolved card.
