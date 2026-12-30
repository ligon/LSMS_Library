# Prior-Art Ledger — GH #2119 & #2120 (Tanzania NPS perennial dates & plot fallow routing)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md` and cites
> `Tanzania/_/CONTENTS.org`, `tanzania_nps_crops.py`, `tanzania_nps_plots.py`,
> and `lsms_library/missing_codes.py` directly rather than re-copying them.

**Search tier used:** ripgrep + git (floor) at `7742cbcd4`. GitNexus was not used.

## §1 Task, restated

Audit and verify two Tanzania NPS original-release agricultural data issues
without mutating any served `Country('Tanzania')` table or moving any Tanzania
wave/country cache hash:

1. **GH #2119 (`6A` Fruit Crops & `6B` Permanent Crops, `9999` years & `99`
   months)**: verify served-table exposure (`crop_production`, UPD absence),
   reproduce exact counts across R3 (`2012-13`, WB `2252`), R4 Refresh
   (`2014-15`, WB `2862`), and R4 Extended (`2014-15-EXT`, WB `3455`), check
   independent Q7 year x month pairing (`10,534 / 6 / 8` and `188` valid-year +
   month `99`), check for any other out-of-range sentinel codes, and establish
   the documentary authority status (`missing_codes.yml` Tier B vs Tier A) from
   the held R4 English/Swahili Agriculture Questionnaires and Enumerator Manual.
2. **GH #2120 (`3A` & `3B` Plot Details, fallow last year `Q22` vs consecutive
   fallow duration `Q23`)**: verify served-table exposure (`plot_features.Fallow`
   reads `ag3a_03 == 4` / `ag3b_03 == 4` only), reproduce exact counts across
   WB `2252`, `2862`, and `3455` (plus `3B`), inspect held questionnaires,
   Enumerator Manual, BIDs, and cross-round panel plot links (`R2 -> R3 -> R4
   Extended`) to determine why `780 / 1,084` (`72%`) in R3, `203 / 341` in
   Refresh, and `114 / 152` in Extended report `Q23` without `Q22`, and provide
   a read-only audit module plus synthetic and held-L1 verification tests.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `tanzania_nps_crops._round_columns`, `harvest_rows`, `_MEMBERS` | `lsms_library/countries/Tanzania/_/tanzania_nps_crops.py:98,125,244` | Builds served `crop_production` for R1-R4 + Extended; reads `ag6{a,b}_07_4` only for `harvest_month` with `month_codes=(99,)` masked in R3/R4; explicitly excludes Q3 planting year and Q7 years (`#2119`, D12/S2-Q5) | `tests/test_gh2097_tanzania_nps_crop_production.py` | reuse unchanged (preserve served `crop_production`) |
| `tanzania_nps_plots.plot_attributes`, `SOURCES`, `key_rows` | `lsms_library/countries/Tanzania/_/tanzania_nps_plots.py:157,264,347` | Builds served `plot_features` for R1-R4 + Extended; sets `Fallow = (use == 4)` from `ag3{a,b}_03` only; never reads Q22/Q23/Q24 | `tests/test_gh2097_tanzania_nps_plot_features.py` | reuse unchanged (preserve served `plot_features`) |
| `missing_codes.decode`, `missing_codes_tier_a.yml`, `missing_codes.yml` | `lsms_library/missing_codes.py`, `lsms_library/countries/Tanzania/_/missing_codes*.yml` | Tier A/B missing-code decoder; R3/R4 `6A`/`6B` have zero Tier-A entries (unlike 2020-21 Y5 `ag6{a,b}_03: {9999: unknown}`); R3/R4 `ag3{a,b}_22` have `role: keep` (`98: unknown`) | `tests/test_gh2116_2117_tanzania_original.py` | reuse unchanged (do not edit `missing_codes.yml` without ruling) |
| `local_tools.get_dataframe`, `paths.countries_root` | `lsms_library/local_tools.py`, `lsms_library/paths.py` | Sanctioned Stata reader (`convert_categoricals=False, missing_codes=False`) and country config root | `STANDING.md §2` | reuse |
| `_tanzania_perennial_fallow_audit.py` | `lsms_library/_tanzania_perennial_fallow_audit.py` | Top-level, read-only audit module for `#2119` (independent year/month classification & Q7 regime split) and `#2120` (Q3/Q22/Q23/Q24 routing classification & cross-round panel link check), unimported by any builder | `tests/test_gh2119_2120_tanzania_perennial_fallow.py` | new |

## §3 Definitions & conventions in force

- Inherit `STANDING.md §3`, `lsms_library/data_info.yml` (`crop_production`,
  `plot_features`), and `Tanzania/_/CONTENTS.org`:
  - **Original agriculture alongside UPD** (`Tanzania/_/CONTENTS.org:4-95`):
    UPD (`upd4_hh_*.dta`, 42 household files) holds no agricultural modules;
    R1-R4 agricultural tables come from `2008-15/Data/NPS-R{1..4}/` (WB `76`,
    `1050`, `2252`, `2862`) and `2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/`
    (WB `3455`).
  - **Perennial dates (`#2119`)** (`Tanzania/_/CONTENTS.org:555-559, 606-625, 7004-7013, 7106-7110`):
    `6A` (fruit trees) and `6B` (other permanent crops) ask Q3 planting year and
    Q7 begin/end year and month. Held R4 English/Swahili Agriculture
    Questionnaires (`2014-15-EXT/Documentation/nps_agriculture_qx_y4_final_english_.pdf`,
    PDF p. 27 / printed p. 24) print no `9999` or `99` sentinel on Q3 or Q7.
    Held R4 Enumerator Manual (`2014-15-EXT/Documentation/interviewer_manual_nps_y4_english_final.pdf`,
    PDF p. 143 / printed p. 142, Section 6A Q7; PDF p. 144 / printed p. 143
    for 6B) explicitly instructs: *"If ALL the trees on a plot were planted very
    recently and they are still too young to bear fruit, then write 99 in all
    columns"* (and for Q3: *"If the trees were planted before the respondent was
    born, list 1900"*).
  - **Fallow routing (`#2120`)** (`Tanzania/_/CONTENTS.org:76-78, 626-645` and
    held R4 English/Swahili Agriculture Questionnaires, PDF p. 6 & p. 8):
    Section 3A Q3 (*"How did you use this plot during the long rainy season?"*)
    prints explicit skip instructions: `CULTIVATED 1 -> 7`, `RENTED OUT 2`
    (`Q4 -> 10`), `GIVEN OUT 3 -> 10`, **`FALLOW 4 -> 23`**, **`FOREST 5 -> 24`**,
    `OTHER 6 -> 22`. Thus currently fallow plots (`ag3a_03 == 4`) skip Q4-Q22 by
    design and jump straight to Q23 (*"For how many consecutive years was this
    plot left fallow this last time?"*). On non-fallow plots reaching Q22,
    `0` (never) and `98` (don't know) skip Q23 (`-> 24`).
  - **Tier A vs Tier B missing codes** (`lsms_library/missing_codes.py:11-28`):
    Tier A requires a Stata value label matching `TIER_A_PHRASES`; R3/R4
    `6A`/`6B` year and month fields have no Stata value labels, so any
    decoding decision belongs to Tier B (`missing_codes.yml`) and requires
    maintainer adjudication.

## §4 Invariants & assumptions

- Inherit `STANDING.md §4` (sanctioned `get_dataframe` IO only; pandas 3.0 safe;
  no real household identifiers in tracked code, tests, or ledgers).
- **Zero served-table mutation and zero cache-hash movement**:
  `_tanzania_perennial_fallow_audit.py` lives at top-level `lsms_library/`, is
  unimported by any Tanzania or framework builder, and registers nothing in
  `_BUILD_TRANSFORMS`. `Tanzania/_/missing_codes.yml`, `tanzania_nps_crops.py`,
  `tanzania_nps_plots.py`, and all served parquets remain untouched.
- **Independent year and month handling (`#2119`)**: a `9999` year must never
  discard an accompanying valid calendar month (`6` Q7 pairs in R3 + R4 Refresh,
  `4` in Extended), and a `99` month must never discard an accompanying valid
  calendar year (`188` pairs in R3 + R4 Refresh, `19` in Extended).
- **Preserve Q22 and Q23 alongside Q3 (`#2120`)**: dropping or blanking `Q23`
  when `Q22` is missing would silently discard `1,096 / 1,097` (`99.91%`)
  valid spell durations on currently fallow plots (`ag3a_03 == 4 -> Q23`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|---|---|---|
| Raw 6A/6B and 3A/3B reading | reuse `local_tools.get_dataframe` (`convert_categoricals=False, missing_codes=False`) | Sanctioned lock-free reader (`STANDING.md §4`) preserving raw `9999`/`99`/`0`/`98` |
| Served `crop_production` / `plot_features` exposure check | reuse `tanzania_nps_crops` / `tanzania_nps_plots` unchanged | Confirms Q3/Q7 years and Q22/Q23/Q24 are unserved; only `ag6{a,b}_07_4` enters `crop_production.harvest_month` (with `99` masked) and only `ag3{a,b}_03 == 4` enters `plot_features.Fallow` |
| `#2119` independent year/month & Q7 regime classifier | new (`_tanzania_perennial_fallow_audit.classify_perennial_dates`, `audit_perennial_dates`) | No existing helper cross-tabulates Q3/Q7 `9999`/`99` pairings and `both_years_9999` vs `end_year_only_9999` regimes |
| `#2120` Q3/Q22/Q23/Q24 routing classifier & cross-round link check | new (`_tanzania_perennial_fallow_audit.classify_fallow_routing`, `audit_fallow_routing`, `audit_cross_round_fallow_links`) | No existing helper joins Q3 skip routing (`4 -> 23`, `5 -> 24`) with Q22/Q23/Q24 or tests `R2 -> R3 -> R4 Extended` carry-forward |

## §6 Open questions for the human

- **#2119 (`missing_codes.yml` Tier-B ruling)**: Should R3 (`2252`), R4 Refresh
  (`2862`), and R4 Extended (`3455`) `6A`/`6B` `9999` year and `99` month codes
  receive curated Tier-B entries in `Tanzania/_/missing_codes.yml` (so direct
  `get_dataframe(..., missing_codes=True)` reads decode them), or remain raw
  because (a) none of the 6 year columns are served by `Country('Tanzania')`,
  (b) `crop_production` already masks `99` on `ag6{a,b}_07_4`, and (c) Q7
  `9999`/`99` conflates at least three meanings (`skip` for immature trees per
  Enumerator Manual p. 142, `skip` for ongoing uncompleted harvests where start
  year is valid and `qty > 0`, and `unknown` for missing month/planting year)?
- **#2120 (closure)**: With `1,096 / 1,097` (`99.91%`) of `Q23 without Q22`
  rows across WB `2252`/`2862`/`3455` explained by the printed `Q3 == 4
  (FALLOW) -> Q23` skip route, and only `2` off-route non-fallow/never rows in
  R3 (`1` cultivated missing Q22 + positive Q23; `1` cultivated `Q22 == 0` +
  positive Q23), `1` fallow missing Q23 in Refresh, and `3` fallow `Q23 == 0`
  rows (`2` R3, `1` Extended), `#2120` is fully explained and ready to close
  once the proposed `Tanzania/_/CONTENTS.org` clarification is merged.

---
### Phase 3 — verification

- `_tanzania_perennial_fallow_audit.classify_perennial_dates` — OK (§§2–5):
  pure, non-mutating independent year/month classifier preserving all native
  fields and separating `both_years_9999` vs `end_year_only_9999` regimes.
- `_tanzania_perennial_fallow_audit.audit_perennial_dates` — OK (§§2–5):
  sanctioned `get_dataframe` IO only; pins `6,887 + 3,692 = 10,579` (`31` Q3 +
  `10,548` Q7), `10,534 / 6 / 8` Q7 `9999` pairings, `188` valid-year + month
  `99` cells, `1,088` on Extended (`3455`), and zero other out-of-range
  sentinels.
- `_tanzania_perennial_fallow_audit.classify_fallow_routing` — OK (§§2–5):
  pure, non-mutating Q3/Q22/Q23/Q24 routing classifier distinguishing printed
  `Q3 == 4 -> 23` and `Q3 == 5 -> 24` skips from true off-route violations.
- `_tanzania_perennial_fallow_audit.audit_fallow_routing` — OK (§§2–5):
  sanctioned `get_dataframe` IO only; pins all 3 releases' 3A counts (`7,447` /
  `4,275` / `1,359` complete plots; `780` / `203` / `114` Q23 without Q22;
  `779` / `203` / `114` on `ag3a_03 == 4`) and 3B counts (`5` / `1` / `0` Q23,
  `0` without Q22).
- `_tanzania_perennial_fallow_audit.audit_cross_round_fallow_links` — OK
  (§§2–5): aggregate-only `R2 -> R3` and `R3 -> R4 Extended` linkage ruling out
  cross-round carry-forward.
- `tests/test_gh2119_2120_tanzania_perennial_fallow.py` — OK (§§1–5): covers
  offline synthetic edge cases, AST + `_BUILD_TRANSFORMS` + deterministic
  64-hex cache-hash isolation checks (no hardcoded hashes, no real IDs, no
  undeclared skips), and `@pytest.mark.requires_s3` held-L1 verification.
