# #1742 — Niger plot_inputs synthetic Farm-level index dtype

## §1 Task

On exact #1936 review d1a74d5e, ordinary 2014–15 Niger plot_inputs serves
identical labels, values and columns but a different plot_id StringDtype
when selected cold versus narrowed warm from a current wider Country file.
Make the producer's fabricated key representation explicit. This does not
choose a general index restoration or concatenation policy.

## §2 Existing machinery

Git/rg floor. Inherit STANDING.md, 1742-niger-plot-inputs-ordinary.md,
1196-parquet-index-policy.md, and 1696-niger-s16a-parcel-inputs.md.
Niger/_/niger.py:1266–1310 constructs the candidate synthetic key in
_finish_plot_inputs. Each four plot_inputs leaf calls it for household
sources. The S16A branch at :1369–1422 constructs its own nullable-string
parcel IDs before calling it, then appends without reallocating household
observations. GH1196 reads each file's own stored index policy correctly.
Reuse tests/test_gh1742_niger_plot_inputs_warm_shape.py's ordinary,
actual retained producer, wider and fresh warm generated fixture.

## §3 Definitions

Niger/_/CONTENTS.org:479–505,4354–4375,4499–4513 and
lsms_library/data_info.yml keep independent 2011–12 rainy 2C and dry 3C
slots, the 2014–15 EXTENSION household key, the modern E_ S16B household
acquisition and S16A independent parcel grain. Farm-level is an explicit
nonmissing token for existing household records; parcel IDs are own
s16aq02_s16aq03 within E_ households. Stored index StringDtype('string')
with pd.NA matches the existing local parcel declaration.

## §4 Invariants

No identifiers, household/plot joins, source paths, rows, column order,
values, masks, units, conversions, receipt or Make changes. Preserve any
explicit plot_id unchanged by this helper. Preserve missing input row
filtering, nullable payload and an empty typed result. No read-after-cold
override, re-stamp, unrelated country changes, shared library changes,
or assumption that key transitions cost nothing.

## §5 Reuse and verification

Reuse the existing unambiguous nullable string convention only when
constructing the Farm-level column. Witness old versus modern generated
ordinary cold, wider and fresh warm with both L1 and Wave data withheld.
Check actual index dtype and wider file unchanged, shape and values as
before. Cheap helper controls for all four household visit arguments and
supplied explicit plot_id across them. Use the existing parcel, 2011
season/slot, and GH1196 tests for compatible behavior as appropriate.

## §6 Boundaries

The common Niger helper is part of many Niger build identities even when
no output is affected. Measure or disclose a broader key transition
before adoption. No protected/hosted scope, native evidence, change to
#1936, stale opaque repair or whole #1742 closure.
