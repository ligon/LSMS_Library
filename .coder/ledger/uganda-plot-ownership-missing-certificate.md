# Uganda plot flags | preserve missing certificate evidence

Search tier: ripgrep and exact Git source. Inherits STANDING.md.

## Task
The existing Uganda plot helper says only an affirmative certificate
overrides ownership from the acquisition evidence, and missing or
out-of-menu certificate data are not a reported "No document" response.
The current nullable mask turns an unknown condition into a replacement.

## Reuse
Keep plot_features_for_wave, its documented AGSEC2A and AGSEC2B roles,
the existing wave colmaps, _harmonize_acquire_table, and the existing
Boolean extension dtypes. Use ordinary pandas fillna only in the
replacement predicates, not in the stored fields.

## Existing rules
AGSEC2B uses _B parcel source suffix and does not ask the certificate
item in the stock 2015-16 mapping. Known use rights do not establish
ownership. Acquisition not reported is missing. An explicitly reported
"No document" is False on the certificate flag; not asked or unsupported
is missing. Preserve the current positive 2A certificate override and
the existing per-code acquisition and tenure rules.

## Verification and boundaries
The generated stock relative Wave run already reached a 2B use-right
row with no certificate and a positive ownership flag. Use exact stock
2015-16 colmaps to test both nullable comparisons directly, including
positive and negative certificate controls, unknown and missing
answers, and preserve both physical parcel suffixes. This patch does
not change meanings of other raw acquisition codes or estimate real
affected counts. The helper file is country-wide; measure cache impact
and review other consumers before shipping. Not the #1288 loader fix.
