# #1045 Tanzania crosswalk household clock admission

## 1. Task

A household clock outside its existing declared grammar must not be
evidence for a unique geography match in either active crosswalk Wave.
This is not a new public date, currency coverage, price fallback or
a change to geographical authority.

## 2. Reuse

Use the same explicit format and trim normalization as the public
Gregorian `interview_date` formatter and the same pandas coercion.
Preserve decoded datetime/ date carriers rather than converting them to
text. The optional crosswalk clock is not its public DATE parser/reporter:
do not attach audits, change strict mode or add a scoped calendar tag.
Use the current `link_community_to_cluster`, windows and two key rules.
See Tanzania `_/CONTENTS.org` #113, [calendar inventory](1045-calendar-inventory.org)
and [STANDING.md](STANDING.md).

## 3. Exact owned sources

The 2019-20 driver and public Wave both use `HH_SEC_A.dta:hh_a18`;
both 2020-21 routes use `hh_sec_a.dta:hh_a18`. Their YAML authorizes
`%Y-%m-%dT%H:%M:%S`, no day flooring and no timezone rule.
`CM_SEC_A.dta/cm_sec_a.dta:cm_start` is independent. Existing public
dictionary evidence identifies its event, not its complete admission
or timezone policy. Do not enroll or modify CM.

## 4. Preserve

2019-20 uses region/ward, 2020-21 reconstructs region/ward/EA/sequence,
ignoring incompatible district. Keep all geography candidates even if
their clocks are unusable, preserve geography-only and zero-candidate
results and the 14/7 inclusive days. Preserve already decoded naive
precision and offset values, including typed objects in an object
Series, without timezone repair. Retain current public Date/FX/strict
routing and `(t,v)` crosswalk payload.

## 5. Evidence

Exact `a43bd293` generated Stata was read by both actual public Wave and
crosswalk producers. An HH slash token is public-unparsed but produces
a unique stock match among two geographic candidates. Projecting the
actual admissible HH values or reversing the same raw row order returns
region. Unmatched and geography-only controls stay exact. This is an
invented false-link witness, not a native incidence or a CM ruling.

## 6. Fingerprint and release

The Tanzania country helper participates in the conservative country
build-input hash on every Tanzania Wave. Exact-code edits should move
crosswalk keys via the existing route, with incidental Tanzania-key
reach and no new whole-framework parser dependency. Verify sampled
current and future local-helper edits. No release approval is asserted.
