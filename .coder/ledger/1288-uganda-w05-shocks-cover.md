# #1288 / #1045 Uganda 2005-06 dead shocks cover dependency

## 1. Task

Stop the native baseline shocks driver from opening a cover it does not
use. Preserve the producer and its existing Year-only time evidence.
This does not add a parser, reconstrue recall or change any Country
sampling/geography requirements.

## 2. Exact dependency

At `9c88fcec`, the driver reads `GSEC16.dta`, admits the rows whose
`h16q5` is nonmissing, and reads then filters `GSEC1.dta` into a local
`date` value. Only commented-out code then refers to that value. The
cover is never merged into or used to filter the module output. The
literal source scanner still sees both registered paths. The Wave Make
recipe relies on the script, country mapping and helpers, not a separate
raw-cover prerequisite. See [STANDING.md](STANDING.md) and the reported
Year entry in [calendar inventory](1045-calendar-inventory.org).

## 3. Preserve

`h16q5` is the recorded Year and `Onset` is entirely missing, not a
reported calendar month or an interval calculated from a cover. Keep
the stock occurrence admission, grain, durations, ranked strategies,
labels and typed output. The country notes confirm the GH #1734
deliberate baseline coping folds. Keep 2005-06 out of internal month
audits and leave all later shocks and public interview dates untouched.

## 4. Separate legitimate use

2005-06 Sample still uses its own `GSEC1` for `HHID`, `comm`, weights,
strata and geography. The current Country's optional cluster join can
legitimately need Sample. Neither the cover registration nor that
path should be removed or treated as no-source proof.

## 5. Verification

Use the canonical Stata decoder with invented local addresses and actual
cold `Wave.grab_data` / GNU Make. Test matched and wholly unmatched
cover yielding exact typed stock output, a locally missing cover
blocking old Make, and new behavior with the module only under both
ordinary and strict requests. Compare exact old-script and new-script
frames and verify the sample cover and calendar inventory remain scoped.

## 6. Scope and keys

This edits the 2005-06 Wave build script and removes one false source
input. The existing Wave file fingerprint can invalidate unrelated
2005-06 Wave/table and dependent Country keys. No cache architecture
or parser scope change. No native data, cold rewarm, prevalence or
release approval asserted.
