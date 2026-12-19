# Prior-art ledger - GH #449 Tanzania W1-W3 geovariables reconstruction

Pinned hosted development: `1123ff278a988a77447e02d8a1921cec8a3b6e23`,
`isa/449-tanzania-geovars-20261206`, 2026-12-06. Grounding plus the approved
source-free first cut. Search tier: git + ripgrep, live issue with all three
comments, public producer metadata. No native files or archives opened, no
native builds, release calls or registration.

## §1 Task, restated

Wire separate native household and rainy-season GPS-visited plot geovariables
for Tanzania's 2008-09, 2010-11 and 2012-13 waves. Preserve source keys,
meanings, units and missingness at extraction, then match the original HH
key against `(round, r_hhid)` in the UPD cover before one committed ID walk.
Keep nonadmitted records reviewable, omit coordinates and never infer `v` from
the geo source. The [live issue](https://github.com/ligon/LSMS_Library/issues/449)
and [Dec 1 ruling](https://github.com/ligon/LSMS_Library/issues/449#issuecomment-7323197628)
close the W2 household and grain decisions, superseding the corresponding
historical questions in `CONTENTS.org:1170,3062,3413` and `449_OFFICIAL_BRIDGE.md`.

## §2 Existing machinery and source bindings

Path shorthand: `T` = `lsms_library/countries/Tanzania`; source members are
under `T/2008-15/Data/NPS-R{round}/`. All byte seals below are existing .dvc
descriptors (not newly verified blob bytes). `T/2008-15/Documentation/SOURCE.org:17`
ties the sidecars to the three original WB Stata archives. Earlier overlap
counts in `T/_/CONTENTS.org:3039-3082` are for distinct HH keys against the
same-round UPD cover, not proof of full plot-key uniqueness or plot coverage.

| Wave / source identity | Held member, source key | Sidecar md5 / bytes | Earlier counts |
| --- | --- | --- | --- |
| R1 2008-09 WB76, TZA_2008_NPS-R1_v03_M (held Stata v02 zip) | HH.Geovariables_Y1.dta, hhid | a4c17010a1f9f25101868df5502d24fc / 514092 | 2990 rows, 2990/2990 HH keys |
| R1 same release | Plot.Geovariables_Y1_revised2.dta, hhid + plotnum | c4da0c356b28ebfd745697996f2a0aa9 / 21401 | 862 rows, 418/418 HH keys |
| R2 2010-11 WB1050, TZA_2010_NPS-R2_v03_M | HH.Geovariables_Y2.dta, y2_hhid | 272ee4ce45e77c5e4786da59307af0b2 / 660387 | 3917 rows, 3917/3917 HH keys |
| R2 same release | Plot.Geovariables_Y2.dta, y2_hhid + plotnum | 53b22efb8fca37227a1844f600de290d / 156656 | 4724 rows, 2309/2309 HH keys |
| R3 2012-13 WB2252, TZA_2012_NPS-R3_v01_M | HouseholdGeovars_Y3.dta, y3_hhid | 255b31633e2b54ec44f9d7fc45ce62b5 / 904772 | 4988 rows, 4986/4988 HH keys |
| R3 same release | PlotGeovars_Y3.dta, y3_hhid + plotnum | e5766e507febbd369f45832c8fa45f72 / 164678 | 5453 rows, 2689/2690 HH keys |

- W2 plot authority is separate from the HH ruling. The [WB1050 plot card
  F120](https://microdata.worldbank.org/catalog/1050/data-dictionary/F120)
  names `Plot.Geovariables_Y2`, 4724 cases, keys `y2_hhid` and `plotnum`,
  `ea_id` as an EA field, and `dist01` as plot-to-household distance in km.
  The already attested official v2.0 `TZA_NPS2.do` geo block 928-978 names
  that exact member in the named WB pair. The pinned pointer above identifies
  the implementation operand independently. The separate
  `TZY2.PlotGeovaribales.dta` (sic) has MD5
  `58c41d50bb07bcae49536769c84888a3` and 128261 bytes, despite identical earlier
  row and matched-HH counts. [National card F24](https://microdata.nbs.go.tz/index.php/catalog/29/data-dictionary/F24?file_name=Plot)
  corroborates the four field concepts only, not which bytes or revision it describes.
- The excluded W2 HH alternate, `TZY2.HH.Geovariables.dta`, is 3924 rows / 43
  fields (MD5 `fcfd800d9ebdc661988355d2813020b9`, 546708 bytes). No evidence
  binds it to the national `HH` 49-field card or explains the seven-HH
  difference. The ruled [WB HH F189](https://microdata.worldbank.org/catalog/1050/data-dictionary/F189)
  has 3917 / 50. Preserve both alternates in storage, not as fallback inputs.
- `T/_/449_OFFICIAL_BRIDGE.md:7-24,36-80,118-129,139-172`: BID12 semantic
  authority, sealed official cleaner locators, DDI source mappings, plot
  coverage, and separate missing exact UPD-input manifest. Reuse prior
  `.coder/ledger/449-tanzania-official-bridge.md`, not the harmonised #450 dataset.
- `T/2008-15/_/sample.py:11-38,54-93`: UPD cover and logical round map, including
  R3/R4 reuse of 1,857 `r_hhid` strings, named sampling `v`, and UPHI fan-out.
  Bridge membership is the pinned WB3814 `upd4_hh_a.dta` pointer
  (MD5 `dd8133164050755f4e2e33d37f08daa3`, 17800269 bytes), read only for
  its `round,r_hhid` key projection by the pure bridge. Production canonical walk is `local_tools.py:4519`, not the historical
  same-named function at `T/_/tanzania.py:794`. Country wave aggregation calls
  the framework walk with `state='raw'` before index normalization (country.py:7505-7519).
  The finalizer only walks when not already marked, before its sample join
  (country.py:4810-4854). See `tests/test_id_walk.py:87,151,232,320`.
- Existing full-key/native-unit analogue: Ethiopia plot-geovariables #1150
  (`.coder/ledger/1150-ethiopia-plot-geovariables.md`,
  `tests/test_ethiopia_plot_geovariables_1150.py:66,87,122,144,153`).
  Its left-enrichment onto a roster is not our GPS-subset universe. Existing
  unduplicated UPD compile route and declaration tests: Tanzania food_acquired
  framework concatenation precedent in `T/_/Makefile:38-43`, and
  `tests/test_gh1287_tanzania_concatenator_refusal.py:97-132,136-199`.

## §3 Definitions and conventions

Use `STANDING.md` §§3-4, `CLAUDE.md` sections Canonical Schema and sample,
and `lsms_library/data_info.yml` Index Info. `T/_/CONTENTS.org:69-151,1204-1338`
describes back-casting. An interviewed original household is not a Round-4
descendant (UPHI), a canonical panel `i`, or a sampling cluster. The household
grain after canonicalization is `(t,i)`. Plot grain is `(t,i,plot_id)`, where
`plot_id` aliases the source plot number without claiming comparability across
rounds, roster modules or systems. `v`, if shown in the served frame, comes
only from the framework sample join *after* canonicalization. No cluster rollup.

Compile explicit (catalog, member, native field) -> (concept, unit, supported
wave) mappings. Public field evidence for initial reviewed concepts:

- HH `dist01` road km and `dist02` population centre >20,000 km in all
  three named WB household members. The W1 `dist03` nearest market is not the
  W2/W3 `dist03` nearest agricultural market. W1/W2 `dist04` is border and
  `dist05` district HQ whereas **W3 reverses them**, verified in WB2252 F77
  V2079/V2080 versus WB76 F27 V933/V934 and WB1050 F189 V4109/V4110.
  `soil01` is elevation m and `soil02` slope percent, without scaling.
- W2 national `HH` versus named WB versions shift road/population/market/
  border/HQ from `dist02..06` to `dist01..05`. The WB card's market is
  agricultural, and `land01/land02` reverse majority land cover and percent
  agriculture relative to the national card. See `449_OFFICIAL_BRIDGE.md:84-116`.
- W1 and W2 plot `dist01` is plot-to-household distance per the producer
  cleaner (W2 explicitly km in F120); W3 F79 V2134-V2137 gives `plot01` km
  to HH, `plot02` slope percent, `plot03` elevation m, and `plot04` potential
  wetness index. W2/W3 BIDs establish the rainy-season owned/cultivated plots
  visited for GPS area measurement, not the roster. WB76's study says R1
  GPS-measured a subsample, but its online roster lacks the exact released
  revised2 plot member. Keep R1 file-specific unit/universe verification explicit.
- Do not flatten richer fields by number: `crops04..` encode differing dated
  July-June windows, W2 labels the first windows 2011 then 2010, and `clim01/02`
  are degrees C times ten, not degrees C. Preserve literal labels and scales.
  Unspecified units/period inconsistencies are not silently normalized. DDI
  projections came from [WB76](https://microdata.worldbank.org/index.php/metadata/export/76/ddi),
  [WB1050](https://microdata.worldbank.org/index.php/metadata/export/1050/ddi),
  and [WB2252](https://microdata.worldbank.org/index.php/metadata/export/2252/ddi).

## §4 Invariants and acceptance contract

- At extraction, retain full original key plus source token and round in the
  native result. Losslessly preserve lexical IDs (leading zeros, hyphens,
  nulls), native values, and field metadata. Reject shapeless/missing required
  columns. Explicit per-member allowlists, not a name-pattern denylist or
  projection of all columns. No coordinate payload, including displaced GPS
  `lat_modified/lon_modified` and `lat_dd_mod/lon_dd_mod`, or geometry,
  coordinates reconstructed from other fields, or source EA reused as `v`.
  The current sanctioned `get_dataframe` has no column-select argument
  (`local_tools.py:2254,2452`). The pure extractor projects immediately.
  A separately scoped native check must distinguish exclusion from outputs
  from never decoding a coordinate: the latter requires a projected sanctioned
  reader, not a direct Stata path or an unreviewed full decode. No native read
  follows from this plan.
  No #450 dataset, UPHI, alternate W2 fallback, or current-location inference.
- Independently validate HH and plot keys. Reduce only the cover membership
  projection `(round,r_hhid)` to a set, because repeated UPD lines assert the
  same membership; never choose a UPHI row or deduplicate geovar payload.
  Null/blank/malformed keys do not participate. Count and retain rejected
  native full keys/reasons in private review, including duplicate keys even if
  payload agrees, unmatched, ambiguous mappings and post-walk grain collisions.
  Produce a one-outcome-per-native-row reconciliation, no row fan-out, no
  silent first-row selection, fuzzy/partial join, broad coercion or aggregation.
  Treat source/manifest/config error as failure, not unsupported wave.
- The bridge admits plot rows directly via their own HH key, not an inner join
  to the household geo release. Include plot-only valid HH cases in controls.
  Validate final `(t,i)` and `(t,i,plot_id)` uniqueness before any generic
  normalization that could collapse rows, including a canonical collision
  between different interviewed households with different plot numbers.
  Preserve the source masks, including a row with all relevant measures null;
  test the framework's all-null drop explicitly, not by final row counts alone.
- Test all six exact manifests with invented rows and negative decoys for both
  alternates; full selected key, columns, meaning, unit, aliases, NA, nonmissing
  values/dtypes, and no coordinate/EA leak in data, artifacts, or logs. Poison
  wrong-wave and wrong-grain `dist01`, W1 vs W2/W3 `dist03` and the W3 swapped
  border/HQ positions. Include repeated UPHI cover lines, R3/R4 equal strings,
  leading zeros, multiple plots and reuse of plot number across households,
  missing keys, duplicate source keys with equal/unequal payload, unmatched
  W3-like HH and plot records (verify counts at both HH and plot row grains),
  collision and a deliberately chained map. Instrument the real walk boundary
  to show one transition raw -> canonical, never zero or two.
- Eligibility is W1-W3 only. `wave_folder_map` (`T/_/tanzania.py:158`) also maps
  W4 to `2008-15`. `Wave.data_scheme` (`country.py:1693-1731`) declares
  discovered scripts by *physical* folder: putting two drivers there alone
  makes R4 look declared, although a filtered frame may be empty. It also
  takes a different legacy fallback for empty script results than proven
  unsupported/empty YAML results (`country.py:7387-7491`). Plan an explicit
  logical-wave declaration/filter or table-specific integration that keeps
  R4/2019-20/2020-21 off the native/Make path. Verify metadata, singletons,
  eligible+ineligible subsets, all waves, typed empty unsupported results,
  both default/Make behavior, cold/warm parity and absence vs failure. Test
  that source and own helper/manifest/pointer changes invalidate the two
  correct targets rather than unrelated tables. No new global feature index
  or use of `Feature()` is assumed by the ruling.

## §5 Reuse decision and first coding cut

Reuse existing source custody and exact producer semantics, sanctioned
`get_dataframe` / `to_parquet`, and framework canonical walk and sample join.
Do not change panel mappings or the pinned Tanzania country module. Add a
small country-local six-record manifest and pure extraction/bridge functions
taking injected frames/readers, with synthetic tests for all sources, the
reconciliation and real once-only walk. The extractor precedes the bridge
and returns no canonical IDs. Tests can drive a raw bridge frame through the
existing country aggregation boundary. Begin with the positively mapped
non-coordinate terrain/distances on both grains and explicitly held fields,
without pre-empting public covariate or names selection. For full implementation,
use two thin serving adapters with verified logical eligibility and cache
lineage. Prefer existing wave aggregation where available, with zero explicit
walk in the producer if that path already calls the real walk. Avoid a new
country Make compiler just to concat. Choose the logical metadata route before
registering the tables, since a shared-folder script alone cannot express it.
Use literal managed paths or explicitly registered inputs so dynamically
constructed paths do not hide source pointer changes from fingerprints.

## §6 Open questions and verification boundary

The named W2 WB plot file is the grounded implementation operand, not a
finding that the alternate is identical, prior, or replaced. The exact UPD
input release manifest and its `r_hhid` assignment/recode program or attributable
preservation statement, national card-to-member binding, and W2 alternate-pair
revision relationship remain provenance gaps. BID12 authorizes the *semantic*
exact-key match and successful matches do not retroactively close those gaps.
No provider contact, reacquisition or native access is needed for the first cut.

Before serving, settle the public column contract for remaining descriptive
variables, resolve W1 revised2 file-specific unit metadata and coverage evidence
at a later separately authorized scope, and keep unsupported or unit-unclear
fields explicit. W3 distinct plot HH unmatched count is one, not necessarily
one plot row. Actual reasons, complete key uniqueness, W3 dispositions and
row/mask/coverage counts require later bounded private verification. Existing
production finalizer can drop rows with all-null payload
(`country.py:4954`); specify an honest retained observation
marker or a tested contract before serving if those rows exist. Public
documentation should state source identity, observed coverage, and aggregate
reason counts, with no raw IDs or locations in public artifacts.

Grounding: checked the exact Git pin, live issue body and all three comments,
eight tracked member pointers, repository producers/tests and public metadata.

### Phase 3 - synthetic verification and serving handoff

Code `bd03c0cefa456f76e241326004b7064a05f25c04` adds only
`T/_/tanzania_geovariables.py` and `tests/test_gh449_tanzania_geovariables.py`.
OK (§§2-4): full round-qualified reconciliation partitions the projected native
frames by source position, with no rows manufactured by repeated UPHI cover
lines. Both public index grains are tested with 1) lossless leading zeros and
numeric/text decoys, 2) exact W2 path and rejected alternates, 3) distinct
W3 border/HQ mappings, 4) row/mask/dtype conservation, 5) multi-reason review
and 6) canonical collisions, including plot HHs with different plot numbers.
OK (§2): the existing finalizer calls the real framework walker once for
invented chained household and plot fixtures, then joins invented sample-only
`v`. Re-finalization does not walk again. Nothing in the native helper renames
canonical IDs. W1 plot keys are exercised without pretending its held
measurement carries an authenticated unit or coverage.

Run in the pinned `/local/job42516394/venv_img/bin/python` (Python 3.11.6), with
`unshare -rn env -i`, `LSMS_SKIP_AUTH=1`, exact checkout `PYTHONPATH` and
`LSMS_COUNTRIES_ROOT`, `LSMS_BUILD_WORKERS=1`, BLAS threads=1 and freshly created
private XDG config/data/state/cache/run, LSMS config/data (including L1), temp
and matplotlib roots. Asserted imported package and config tree and Python
prefix, private L1/L2, and worker helper path. Invoked pytest with
`-p no:cacheprovider -m 'not requires_s3' -q -n 2 --dist=loadfile` on
`tests/test_gh449_tanzania_geovariables.py`, `tests/test_id_walk.py` and
`tests/test_gh1287_tanzania_concatenator_refusal.py`. **239 passed, 1 xfailed,
2 third-party Python-version warnings**, 26.22 s. The strict xfail was replayed
alone with `--runxfail`: **1 failed**, on the intended W4 assertion after
confirming the invented driver is declared for W3. Logs are in the local
test root `/local/job42516394/gh449-final.Jby6ROlU`. No native rows,
coordinates, source/cache acquisitions, or provider calls.

Use the tested `sources_for_wave` contract for the next two table adapters.
An explicit opt-in logical-wave declaration on only these two future table
entries could filter the script declarations in `Wave.data_scheme`
(`country.py:1693-1731`); the initial declaration guard in
`Wave.grab_data` (`country.py:2346`) and Country's existing unsupported-subset
route would then see R4 as absent. Do not declare a second country Make rule
that bypasses that absence. Prove that direct W4 requests cannot descend to
Make/cache/native inputs, W1-W3 requests can, mixed requests and warm cache
are eligible-wave slices, corrupt declared sources fail loudly, and unknown
waves retain the usual error. Test logical coverage separately from physical
build scope. The current pure selector and negative control do not integrate
this public declaration or read path yet.

The ordinary sample join can trigger an all-wave sample build even when the
geo request selects one logical wave (`country.py:3681-3701`). If public
tables retain only their geo keys, use the existing `Join v from sample`
declarative exemption, not an EA substitution. If serving sample `v` is
wanted, make the dependency explicit and give it its own invented and scoped
native verification. Before public delivery, also settle output naming and
the observed-row marker needed if the real source carries all-null payload,
verify cache inputs and W1 plot authority, then conduct separately authorized
exact-member/cover and cold/warm acceptance. This first-cut commit did not register or serve the tables.

### Phase 4 - source-free public adapters

Frozen code pin `0cc67411dd4b648c3676aa717ec74aeef463d9b7`.
The collateral census was regenerated on this final W1-enabled tree from
the stage-1 baseline. The source-free probe read only tracked code, config
and DVC sidecar metadata, and asserted the isolated import/cache roots.
Its baseline/candidate receipts are `baseline.json` and `final-w1.json` in
`/local/job42516394/gh449-hashes.SqTvs7lq`.

- The table registry is Tanzania `_/data_scheme.yml` plus global
  `data_info.yml` schemas. Both are independent from `plot_features` and
  receive no `v` by default. `SourceMember` is catalogue/member provenance,
  never a measurement or an alternate source choice. This preserves an
  admitted observation even where every measurement is missing. The optional
  per-wave columns are retained by Country. Feature uses its existing policy
  of dropping/warning about an all-null column on a restricted wave request.
- The shared physical drivers declare exact literal DVC data names so the
  ordinary script fingerprint sees each pointer, and check those names
  against the manifest before IO. One typed wave parquet carries all three
  logical visits of that grain. Country and Feature handle slicing, one
  ID walk and stable country cache coverage. A cold singleton can still
  build all three eligible members of its grain, since that is the physical
  target. A build after a coverage-short mixed eligible/ineligible request
  can extend the framework's evaluated-wave manifest, without making any
  geo read for the ineligible wave. W4 is absent by declaration, not a
  producer returning an empty frame. The framework's existing Wave method
  returns the usual absent origin and warning before any source/cache read.
- The opt-in `Logical Table Waves` uses a thin subclass in
  `lsms_library/_logical_waves.py` to preserve the unmodified base Wave
  declaration fingerprint. The changed declaration code is hashed only for
  opted-in tables. A direct edit to the base Wave declaration was measured
  first and moved all 556 existing country and 1,445 declared-wave hashes
  and 41 common framework transforms, so it was removed. With the opt-in,
  25/556 country and 88/1,445 declared-wave hashes changed, all Tanzania,
  whose whole-file configuration, Makefile and local helper bytes are
  existing coarse-grain inputs. None of the 41 pre-existing framework
  transform hashes or 37 other countries' declarations moved. The only
  new declared-wave cells are the two Tanzania tables in W1-W3.
- Reviewable source-row positions stay in `read_and_bridge`'s projections
  and are not serialized. The serving producer logs per-member aggregate
  review reasons on a cold build and fails if an eligible member has no
  admitted keys, rather than treating a broken input as an unsupported wave.
  Neither cache includes coordinate columns, original EA, discarded rows,
  or the private review ledger. The script-stage cache uses raw bridged
  household keys as intended by the framework and Country caches walked
  IDs. Public plot IDs retain text spelling, including leading zeros, and
  integral numeric source IDs use their integer text spelling. A collision
  after that presentation step is refused before parquet can collapse it.
- The earlier W1 `dist01` unit hold is superseded by root's metadata-only
  receipt `tanzania-449-w1-revised2-header.json`. The exact 21,401-byte
  revised2 member (MD5 `c4da0c356b28ebfd745697996f2a0aa9`, SHA256
  `773d8b5cc48eaaf02f01fd89af1900d03cf9d9572713db81395b7c4fb16385e2`)
  labels it plot-to-household distance in kilometres and labels `plotnum`
  as Plot ID. No rows were decoded for the receipt. The original W1 Stata
  member now supplies `PlotDistanceToHousehold` directly without conversion.
  Neither the header nor a similarly named public questionnaire field fixes
  the membership of that exact member's plot universe. W2/W3 have the
  separate producer statements about rainy-season GPS visits.
- HH climates, crop/satellite time windows, land-cover/agroecology,
  soil quality and unreviewed covariates remain out of this serving cut.
  Only the original source-qualified columns listed in the manifest are
  admitted. No source version substitutions, W2 decoys, #450, or UPHI/EA
  guesses are enabled.

### Final W1-enabled synthetic tests

Private run `/local/job42516394/gh449-serving.2BmshXQ9/synthetic.log`, under
the stage-1 pinned interpreter/network/identity profile and two loadfile
workers. The suite selected `tests/test_gh449_tanzania_geovariables.py`,
`tests/test_gh449_tanzania_geovariables_serving.py`, `tests/test_id_walk.py`,
`tests/test_gh1287_tanzania_concatenator_refusal.py` and
`tests/test_schema_consistency.py` with `-m 'not requires_s3'`.
**542 passed in 84.97 s**, with two third-party Python-version warnings and
one ordinary DVC-backend coverage-short warning when a cached W3-only request
was followed by W3+W4. The #449 serving tests run the real Make/retained
wave script, standard parquet writers/readers, Country/Feature finalization
and warm fresh-process readers, replacing only the input leaf and committed
ID-map fixture. The IO trace pins one cover and three exact selected members
per cold grain, zero reads on covered replays, and no ineligible-wave or
Sample reads for the two geo tables. The native W1 value/mask control is
independent of the W2/W3 fixtures. Fingerprints change for each selected
geo source only in its own table, for the common cover in both, and for
neither excluded W2 member in either.

### Independent native acceptance plan (separate grant)

1. Start at the frozen code/ledger pin. In an isolated private root stage only
   the six geovariables members in §2 and the *single* WB3814
   `Tanzania/2008-15/Data/upd4_hh_a.dta` cover (projection `round,r_hhid`).
   Restrict comparison to logical R1-R3 while that combined file contains R4.
   Keep both tracked `_/panel_ids.json` and `_/updated_ids.json` as config
   prerequisites and start without a private JSON override, so the stock
   resolver takes the committed map. Verify all byte seals against root's
   `tanzania-449-source-stage.json`, without reacquisition or extra sources.
2. Treat byte hashing/sealing of a complete DTA as different from decoding
   its columns. The independent oracle should use a column-projected Stata
   decoder on the verified private snapshots, with an exact native column
   allowlist and no coordinate decoding. The actual production
   `Wave.sources.read(..., columns=..., checksum=...)` uses a byte-verified
   snapshot and projects its DataFrame **after** the existing decoder. A
   production replay therefore requires a grant that permits that transient
   full decode inside the private reader. Its output, cache, review and
   adapter errors must remain coordinate-free. Do not reinterpret the oracle
   grant alone as permission to run that production route.
3. Per source and round, emit only aggregate counts for source rows, distinct
   valid household and full plot keys, duplicate and malformed keys,
   nonmatching/ambiguous rows by reason, and admitted rows. Require a complete
   partition and no UPHI multiplication. Compare the historically unmatched
   two W3 household IDs and the apparent W3 plot shortfall using counts only. Do
   not assume just one plot row or overlap with the HH map's exceptions. Compare source keys and missingness in memory, assert
   exact quantitative parity to independent field/unit mappings, and report
   only aggregate mismatch counts. Verify `plotnum` lexical text or numeric
   representation and no key collisions after public shaping.
4. Independently apply the committed mapping to admitted HH IDs once per
   wave using a single substitution (no closure). Compare exact public
   household/plot grains and masks against that oracle privately. Require
   no duplicate canonical keys, survival of all-empty measurement rows via
   provenance, and no coordinate/EA/review fields in outputs or metadata.
   Exercise both Country and Feature cold/warm, verify equality, source read
   scope and zero reads on warm full/subset, and test W4 and later waves as
   undeclared. No row-level values, names, keys, coordinate columns or
   raw artifact payloads are to be exported in the acceptance report.
5. Ordinary all-wave Sample, if separately authorized and requested for an
   optional explicit join, needs the same UPD cover plus
   `2019-20/Data/HH_SEC_A.dta` and `2020-21/Data/hh_sec_a.dta`. The modern
   covers and Sample itself are NOT geovariables build dependencies. Keep
   any Sample linkage test and grant separate from this acceptance.

### Independent native acceptance result

The exact reviewed candidate `7221990e5339c07b66a860e369afec07698df090`
was accepted on development base `1123ff278a988a77447e02d8a1921cec8a3b6e23`.
The aggregate receipt has SHA-256
`a3f9c9ea56252d9a5ae7e3048090dabaa0e593831734bb8663d05aef26d063b4`.
Independent focused source-free verification passed 542 tests and found no
fingerprint changes outside Tanzania. Actual native Country, Feature and
scoped Make agreed with the independent projected oracle on 11,893 household
and 10,992 plot records. Fresh warm reads invoked no producer, native source
or ID walk. See the country Contents native acceptance section for the full
aggregate partition and limits.

The native result supersedes the apparent W3 plot household shortfall. The
47 rejected plot lines have empty household and plot keys and no projected
observations. All 2,689 valid W3 plot household keys match. The two W3
household-table absences are real and distinct. Neither finding establishes
the original UPD construction manifest, W1's exact visit universe or W2
alternate provenance. The reviewed producer code is unchanged by this note.

Sue
