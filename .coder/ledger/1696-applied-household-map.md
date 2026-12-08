# #1696 — bind household namespace to the actual public ID walk

## Boundary

On private `55db21a`, two generated Country/Feature results from the
same S16A object and equal returned keys produced 0.625 and 10 kg/ha
instead of 2.5 and 2.5 when their ID maps were crossed. A same-map
duplicate denominator halved the rates. See the sealed
`mali-1696-observed-map-proof.5QZaXWYH` witness. The metadata-only
addition here carries the exact *applied* map, not a new default.

## Existing machinery and scope

See `STANDING.md` and the previous carrier ledger
`1696-parcel-country-carrier.md`. Reuse `local_tools.id_walk` including
its existing single-pass, already-walked, and refusal behavior
(`Mali/_/CONTENTS.org`, #1494 and #1696). Ordinary Country stage 2
walks a Wave known to be raw when IDs are available. The actual Mali
Country input compiler is intentionally pre-walk and writes its raw
provenance to the Country parquet. The ordinary finalizer may walk
that at serve time. It must not stamp a pre-walk file with an
identity only known from the finalized copy. Modern strict Make
also stamps the original pre-finalizer copy; do not alter that.

Witness only the stock branch that actually applied a stable copy
of the provided typed map, including an explicit own-wave empty map.
Do not infer it from today's crosswalk, an absent map, already-walked
IDs, a cache key, the output key set, or `id_converted`. If a
subsequent walk changes an already attested coordinate, remove the
old token, without pretending that the second map was applied to
the original raw IDs. Final projection and the existing per-frame
Feature custody must preserve or withhold that token with the data.
Direct Wave builders prove the ordered string parcel-key vector (and its
multiplicity) against that role's actual source receipt. The ordinary
placement and explicit compiler both require this positive raw-stage
proof. A compiler records it only when the selected keys still match,
and the public finalizer rechecks it before observing the stock walk.
The private raw-stage digest is not carried into public results.

This patch builds on `bd4a10f`, which contains the initial 2018–19 Mali
receipt and five later pinned source pairs. Apply the same custody rule
where those existing receipts qualify. Explicit compiler hooks are in
Mali (both operands), Niger (both), and Burkina Faso (`plot_features`).
Do not reinterpret an old raw-only receipt as a
verified applied map. No raw files, household identifiers, provider
access, hosted changes, or fertilizer_rate policy as part of these
generated-data tests. Equal map tokens are not in themselves evidence
of injectivity across the two admitted raw domains, valid denominator
multiplicity, or permission to use the literal route automatically.
