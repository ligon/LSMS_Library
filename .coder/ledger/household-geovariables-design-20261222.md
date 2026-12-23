# Prior-Art Ledger - household location facts and producer rainfall (design)

Issues 2240, 2242, 2292, 2294, 2291, 2236; compatible with 2290. Design and
measurement only: no library code, configuration, test or served value changed.
Base `48660b937`, 2026-12-22. The note is `SkunkWorks/household_geovariables.org`.

**Search tier used:** ripgrep + git floor (GitNexus not used).

Marks: **[M]** measured on held files, **[D]** a producer document says so,
**[I]** inferred. Aggregates only.

## §1 Task, restated

Say where household-grain location facts that the `(t, v)` reduction discards
should be served, for Uganda, Malawi, Ethiopia and Tanzania, and what a schema
for the producers' household rainfall should look like.

## §2 Existing machinery

| symbol | path | what it does | decision |
|---|---|---|---|
| `household_geovariables` `(t, i)` | `lsms_library/data_info.yml`; `Tanzania/_/tanzania_geovariables.py` | undated distances, elevation, slope; 11,893 rows, released in v0.17.0 | extend with optional columns |
| `consumption` | `lsms_library/consumption.py` | long producer series; conventions as columns, NA where unstated | reuse the principle, not the `Variable` index |
| `ihps_baseline_status` | `Malawi/_/malawi.py` | stayer / moved / unrecorded at 1 km; popped before serving | reuse at household grain |
| `panel-grappe-gps-from-2018-19` | `Burkina_Faso/_/derivations.yml` | names a borrowed cluster point per row | copy the pattern for Uganda 2005-06 |
| `sampling.yml` | `lsms_library/sampling.py` | wave-level record, frozen vocabulary | possible home for the location concept |

## §3 Definitions and country notes in force (CONTENTS.org)

- **Uganda** (2240, 2242, 2236): 2005-06 predates GPS, so its points come from
  the 2009-10 file, and 368 ids of that file are not 2005-06 households. In
  2009-10, `v` is a coordinate bin for movers and split-offs, not an EA. The
  mover / split-off counts there (192, 368) reproduce. [M]
- **Malawi** (2291, 2292): panel `ea_id` is the 2010 baseline EA, and the cluster
  serves the baseline stayers' point (GH #1260); nine cross-section EAs carry
  (0, 0) points in 2019-20 (GH #1943). Their rainfall is present. [M]
- **Ethiopia** (2294): four coordinate spellings over five waves, and 2021-22 has
  no `ea_id` in the geovariables file.
- **Tanzania** (2290): GH #2098, two copies of one 2010-11 rainfall block carry
  labels two years apart; serve no dated weather until settled.

Nothing measured contradicts these.

**To add to CONTENTS.org with the builds:** the Malawi field-year flip; the
Ethiopian 18, 704 and 12-36 patterns; which releases used anonymised locations;
that 2005-06 and 2009-10 Uganda points are equal on all 2,951 rows.

## §4 Evidence not in the note

**Household point against served cluster point, Uganda** [M]: same 1,345, cluster has
no point 1,326, household has no point 45 (2010-11); 1,139, 1,622 and 89 (2011-12).
No household point differs from a cluster point that is served.

**Uganda offset type by status** [M]

| 2009-10 `hh_status` | household | EA | no fix |
|---|---|---|---|
| non-mover original | 0 | 2,415 | 0 |
| mover original | 84 | 102 | 6 |
| split-off | 201 | 149 | 18 |

In 2009-10 and 2010-11 `dist_y0` is present exactly when `source` is household,
and its minimum is 5.1 km; the guide says a tracked household more than 5 km away
gets a new offset [D]. In 2011-12 it is present for 329 household and 117 EA
rows, so it is not a substitute for `source`. `nogps` = 1 exactly where the point is missing.

**Malawi distance** [M]. The cover's `dist_to_IHS3location` and the geovariables
copy agree to within 0.5 km wherever both are positive, but the copy is blank at 5 km or less in
2013-14 and 2016-17, so only the cover supports a 1 km line. In 2013-14 and 2016-17
most distances up to 1 km lie strictly between 0 and 1; in 2019-20 all are exactly
0. In 2016-17, `mover` = 1 for about 31 percent of households within 1 km and
`mover` = 0 for about 15 percent beyond it.

**Stated precision against the data** [M/D]. "Anonymised" releases (Malawi
2019-20, Ethiopia 2021-22) have one rainfall value per released point. Ethiopia
2018-19 says "unmodified" but also has one value per EA; rainfall is present for
167 households with no released point, and for 43 in 2021-22.

**Ethiopia 2018-19 start field** [M]: average 17-28; 2018 12-35 (358 above 28);
2019 12-36 (1,653 above 28). Same households in 2021-22: median difference 7
dekads, 5th to 95th percentile 5 to 9. A July clock would give about 18 [I].

**Average stable across waves, same released point** [M]: Uganda 2010-11 to
2011-12 equal for 2,420 of 2,467 with rainfall in both waves, as one 2001-2010 average implies. Ethiopia,
2013-14 to 2015-16, equal for 13 of 4,825, as a lengthened period implies.

**Borrowed points** [M]. Method: sidecar checksums across wave directories, paths
into another wave in `data_info.yml` and scripts, `cluster_features` keys, and
equality of served points between consecutive located waves. Only Uganda 2005-06
and Burkina Faso 2021-22 draw on another wave. Guinea-Bissau is the one EHCVM
country whose points mostly differ between waves (8 of 439 equal). This run overlapped
in time with a cache probe that had added an unused table entry to the same clone's
registry; no table read here is affected by that entry, but the run was not repeated. Ethiopia
2015-16 also reads the 2013-14 cover in `cluster_features`; that file is not its source of points.

**Cache** [M], 572 tables and 2,398 wave-tables probed:

| edit | tables | wave-tables |
|---|---|---|
| new table in `lsms_library/data_info.yml` | 0 | 0 |
| new table in four `data_scheme.yml` files | 109 (30 + 26 + 26 + 27) | 0 |
| new block in one wave's `data_info.yml`, three countries | 82 (all of each country) | 82 (that wave only) |

Not probed: adding columns to the existing registry entry, and the `.yml`
siblings (`derivations.yml`, `sampling.yml`), which the hash does not read by rule.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Uganda offset type, missing fix | extend `household_geovariables` | undated, one per record |
| rainfall | new `household_rainfall` | two periods per interview; `(t, i)` cannot hold them |
| Malawi distance class | new, in 2290's `household_residence` | relative to a baseline; read from the cover |
| Malawi band | new registry key | the 1 km line is the library's own |
| Uganda 2005-06 donor wave | reuse the `Derivation` mechanism | Burkina Faso precedent |

## §6 Open questions

The eight numbered decisions in the note.

## Reproduction

Scripts `dict.py`, `meas.py`, `meas2.py`, `meas3.py`, `docs*.py`, `arm.py` and
`hashprobe.py`, with aggregate logs, are in
`/global/scratch/users/ligon/tmp/sue-compute/hhgeo/` (`scripts/`, `out/`), run on
n0226 against a clone at `48660b937`. `meas.py` printed 0 matches for the Malawi 2016-17 cross-section
because it used the wrong id prefix; `meas2.py` corrects it (`cs-17-`, 12,447 of 12,447).

---
### Phase 3 - verification

No symbol added or changed. Design checked against §2 and §3: OK. No tests run (none apply).
