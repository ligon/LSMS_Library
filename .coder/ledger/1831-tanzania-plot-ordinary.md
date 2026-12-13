# #1831 | Tanzania ordinary plot publication

**Search tier:** Git and ripgrep. Inherits [STANDING](STANDING.md).

## §1 Task

Preserve the already-published wider generation when an earlier ordinary
`Country.plot_inputs()` or `Country.plot_labor()` singleton finishes after
both modern waves have been published. On exact base `31e0befff81b29696308f0ba899f1ee99d47fbd4`
(tree `71586f9b81fb372f6b4fed9fd31ab1323cf92e6c`), the late singleton replaced
both the manifest and the file despite both callers getting the right answers.
The defect reproduced for both narrow waves, without a DVC repo and with a
local no-stage DVC repo, using the stock Wave Make targets.

## §2 Existing machinery

| Anchor | Reuse |
|---|---|
| `Country._owned_wave_contract`, `_OwnedWaveScope`, `Wave.grab_data` | Admit and decode invocation-owned bytes from pinned independent leaves. The positive modern livestock regression uses the same path. |
| `Country._aggregate_wave_data` (`normalize_wave_frame`, `finish_ordinary_waves`) | Keep the existing ID walk, declared index normalization, and parent-owned final serialization. No exception for these two tables. |
| `_country_publication.publish` | Reuse exact generation and strict completed-wave coverage checks, as in [ordinary coverage](1831-ordinary-country-coverage.md). |
| Tanzania `_/Makefile`, Wave plot scripts and separate Country compilers | Pin only the four ordinary physical producer leaves. Successful ordinary positive requests did not run the Country compilers. |
| `test_gh1196_parquet_index_policy.py:_exact`, `test_gh1831_tanzania_plot_publication.py` | Compare generated public frames, including typed axes, payload, missingness, order and attrs, with independent cold callers. |

## §3 Definitions

Follow [STANDING §3](STANDING.md), `CLAUDE.md` and `lsms_library/data_info.yml`.
See Tanzania `_/CONTENTS.org` for the two cohorts, the UPD alias boundary,
and #637/#1119/#905. SDD uses `sdd_hhid/plotnum` and roster IDs, not
recorded family days. Y5 uses `y5_hhid/plot_id` and recorded family days.
Both rely on the existing Sample join for `v`. Plot inputs retain the
internal null crop reduction key, post-reduction markers, reported total
and purchase units, and native observation grain. The signed multirow
reductions retain scalar sums. The separate singleton-only paths stay as
shipped.

## §4 Invariants

Require the same-key wider file's manifest, inode and exact bytes to survive,
with an exact warm read and no Wave descent or write. Equally require the
overlapping callers to return their own exact public answers. No trust in
legacy aliases, no Country compiler/script enrollment, no no-cache or
configured-stage extension, and no explicit Make behavior change. No native
data or shared caches. `data_scheme.yml` is a shared Tanzania build input,
so the enrollment is not key-neutral across Tanzania tables.

## §5 Decision and verification

Extend only the country registry by pinning the proven modern recipes. Stock
RED uses real GNU Make and generated Stata. The same regression then exercises
retained positive descriptors and the cooperative writer at the same final
serialization boundary, with no sleeps. The current compiler and helper
bytes, including reducers, remain unchanged. No corpus cache rewarm was
performed.

## §6 Open questions

None for the bounded generated-data publication case. Native acceptance,
mixed/older coverage policy and coordinator acceptance remain separate.
