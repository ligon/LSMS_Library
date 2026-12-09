# #1045 — Malawi IHS4/IHPS 2016–17 internal crop months

## §1 Task

Teach one fully source-qualified Malawi crop Wave to audit the same Gregorian
month numbers it already serves. Keep dated decisions and source authority
separate for the other four physical crop Waves.

## §2 Prior art

The Phase 0 ledger's Kind 3 index identifies the three raw fields. The stock
`2016-17/_/crop_production.py` uses both independent halves. The country
`_harvest_block` converts exactly one numeric column at a time and masks
values outside 1–12. Tanzania's `_months_to_int` established the use of
`parse_datetime(..., kind="month")` after numeric coercion, without admitting
month names or fractional codes. `_record_empty_crop_month`,
`wave_datetime_audit` and `internal_month_operand_fingerprint` are the
existing report, footer and versioning routes. Search tier is Git and ripgrep.
See §0 in STANDING.md and tests/test_gh1045_tanzania_harvest_month.py.

## §3 Definitions and source binding

Each of the six exact survey release cards describes January through December
as 1–12 with system missing. This is not four parallel physical rounds.
2016–17 is one public Wave with the separate Cross Sectional and Panel cohort
source roles in the script.

| Role | Planting | Rainy harvest end | Perennial period end |
| --- | --- | --- | --- |
| IHS4 v04 | [G05a](https://microdata.worldbank.org/catalog/2936/variable/F43/V1639?name=ag_g05a) | [G12b](https://microdata.worldbank.org/catalog/2936/variable/F43/V1648?name=ag_g12b) | [P06c](https://microdata.worldbank.org/catalog/2936/variable/F57/V2269?name=ag_p06c) |
| IHPS v06 (2016 files) | [G05a](https://microdata.worldbank.org/catalog/3819/variable/F228/V8138?name=ag_g05a) | [G12b](https://microdata.worldbank.org/catalog/3819/variable/F228/V8155?name=ag_g12b) | [P06c](https://microdata.worldbank.org/catalog/3819/variable/F242/V8866?name=ag_p06c) |

G05b and P04 are not used to derive dates or years. P06c does not measure the
rainy harvest end. The 2010 IHS3 G12b and 2013 IHPS G05a/P06c cards contain
unlabeled numeric exceptions. The 2019 Panel G12b card separately lists
unlabeled a. The modern G12b code 13 remains unlabelled in both 2024 releases.
Do not ascribe 2016 rules or source frequency to those waves.

## §4 Invariants and acceptance

Cold nonstrict output values, keys, numeric month types and all other values
must agree with the old 2016 producer. Preserve numeric-only admission and
lossless cast before parsing. The six own source reports cannot be collapsed
into three shared field labels. If a present declared operand has zero
records it can attest zero, but a missing column cannot. Persist reports on
the same Leaf Parquet, and under strict mode refuse a malformed owned
numeric month. Keep supervised Country/Feature and explicit Country Make
admission separate until tested against the currently requested receipts,
honest legacy branches and output ownership. No changed survey quantities,
units, sale attachment, cohort keys, year defaults, or native survey reads.

## §5 Decisions and tradeoffs

Record file-role-qualified report columns and use the common parser. Add the
calendar dependency at this Wave and table rather than to global calendar
tables. Prefer an isolated, reviewable Wave donation. It is not an
all-Malawi Phase 3 or a protected release claim.
