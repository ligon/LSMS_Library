# Prior-art ledger — #1045 Ethiopia crop Wave month receipts

Inherits `STANDING.md`, the `1045-calendar-inventory.org` month rows, and
`1045-ethiopia-crop-month-codes.md`. Search tier is Git and ripgrep.

## §1 Scope

Stamp the two owned native crop-month operands on each Ethiopia Wave's
own `crop_production` parquet. Do not change the schema, source files,
Country/Make admission, parser infrastructure or the resulting crop values.

## §2 Existing evidence and machinery

- `Ethiopia/_/ethiopia.py::_greg_month`, `_ETH_MONTH_TO_GREG` and
  `crop_production_for_wave` are the sole mapping and row-selection path.
  `tests/test_gh1045_ethiopia_crop_month_codes.py` pins valid and invalid codes.
- ESS1 binds `ph_s9q13_b` and `pp_s4q12_a`, ESS2/3 bind `ph_s9q07_b` and
  `pp_s4q12_a`, and ESS4/ESPS5 bind `s9q08b` and `s4q13a`. All are own §9
  post-harvest/§4 post-planting fields, read as numerical codes, not labels.
- `datetime_parse.parse_datetime` implements typed Ethiopian MONTH 1–13.
  `wave_datetime_audit` and `to_parquet(datetime_audit=...)` already transport
  process-local evidence. A truly empty audit can use the stock report recorder
  and count fields. The existing crop empty helper is Gregorian-only.

## §3 Numerical and ownership definitions

This is the existing lossy label recode, not calendar-day conversion. Code 1
and code 13 both map to September. `CONTENTS.org` lines 2820–23 distinguish
§4 first (plot, crop) ownership from unresolved same-code line differences.
Harvest is audited after full-record duplicate removal. Planting is audited
at existing numeric intake before first-key reduction. A source count is not
an output count. Retain existing numeric token handling, invalid values and
nulls. Non-numeric present input is not a source sentinel or reported blank.

## §4 Invariants

Do not expand the stock numeric intake to named months or infer a sentinel,
year, day, date or window. A missing input is not an opened empty operand.
Do not change intercropping, perennial flags, sales, crop or line keys. Leave
ESS2 DOB/nominal timing and the conflicting unused ESS3 DOB notes alone.

## §5 Reuse

Reuse the shared typed MONTH parser and standard writer. Add a narrow local
numeric-input adapter and a typed zero report only for a present empty Series.
Opt in from the five leaf scripts, not pure callers or a Country concat.

## §6 Boundary

Strict admission, required receipts on the same descriptor, selected-vs-union
Country behavior, approved private Make graph and scoped parser dependency
admission belong to the separate framework lane. The existing crop mapper and
its test remain the oracle for output parity. No native authority is inferred.
