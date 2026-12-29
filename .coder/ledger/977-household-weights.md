# Household sample weights in Panama and Serbia and Montenegro (#977)

Search used Git and ripgrep at `60ea6d443`. GitNexus and the shared
prior-art skill were unavailable. This ledger follows the repository
template and inherits [STANDING.md](STANDING.md).

## §1 Task

Change only the approved household factors and eligibility in the existing
`sample` tables. Preserve all observations, identifiers, source values,
geography and other waves. Correct the descriptions of the served fields.

## §2 Existing machinery

| Site at the base revision | What to use | Checks |
|---|---|---|
| `country.py:2475,2657,3165`, `local_tools.py:1211,2923` | The YAML extractor formats keys, dispatches subframe and table hooks and fingerprints every declared source | `test_dvc_caching.py`, `test_source_access.py` |
| `country.py:2903,3349` | A left merge retains the leading frame. The built-in many-to-many guard alone cannot enforce one row per form | `test_required_column_absent.py`, new join tests |
| `country.py:3539,15789`, `build_transforms.py:331` | `output_inputs` records an interrupted roster input even when the factor itself was present | `test_gh1051e_input_lineage.py`, `test_gh675_degraded_build.py` |
| `Panama/_/panama.py:7`, `Panama/{2003,2008}/_/data_info.yml` | Keep cover `upm` formatting and the two uses of the household factor | `test_gh1577_absent_strata.py` |
| `Serbia and Montenegro/2003/_/mapping.py:4`, both waves' `data_info.yml` | Composite household key on both rosters and income files. Use only general-population files | `test_gh1577_six_survey_waves.py` |
| `ehcvm.py:899` | Precedent for restricting a repeated weight to eligible rows. Its committed crosswalk and strata construction do not apply here | EHCVM sample tests |
| `country.py:5017,14148` | Keep the cluster join and independent per-wave, per-column mean-one scaling after the raw parquet read | `test_sample.py`, [weight-normalisation](weight-normalisation.md) |
| `sampling.py`, both `_/sampling.yml` files | Existing served-stratum records travel via Country and Feature | #1577 ledgers for [absent strata](1577-absent-served-strata.md) and [six waves](1577-six-survey-waves.md) |

## §3 Definitions and conventions

Follow STANDING §§3–4, CLAUDE.md “sample() and Cluster Identity”,
`lsms_library/data_info.yml` under `sample`, and the sample skill's
single-weight convention. The [#2471 ledger](2471-required-columns.md)
describes typed absence on a successful read. A partially observed factor
is a different case. Both country schemes already require both columns.

## §4 Invariants

- Panama's notes on Stata 104/105 and #2471 distinguish 4,945 covers from
  4,938 supplementary forms. The approved #977 review identifies `factor2`
  as the household factor. The seven other forms keep their cluster.
- Serbia and Montenegro's notes distinguish the general-population survey
  from MOP and Roma. The approved reading of the joint report, pp. 26,
  32 and 36–37, supersedes the notes' interpretation of `ponderl`.
  A shared household number alone cannot establish follow-up eligibility.
- Coverage checks follow `docs/guide/coverage.md`. Neither country is an
  ISA Ag case. The coordinator supplied the source and questionnaire
  findings. The worker has no survey access.

## §5 Reuse decision

Use the existing YAML source registry, left joins and local formatting
hooks. Panama needs the household supplement by form. The Serbian baseline
uses `pobder` twice. The follow-up needs a new household-level test for
overlap of `lane_cla` with 2002 `clan`, excluding new and unconnected codes.
Only the eligibility mask is new. The retained values are producer factors.
Keep raw files and household links intact, with no new public columns,
design classifications, categorical aliases or framework changes.

## §6 Open questions

Both decisions are approved. Remaining uncertainty concerns linkage quality
and the seven missing Panama records. No replacement or imputation follows
from these data.

### Phase 3 — verification

- Panama 1997 `sample` and its hook — OK (§§2, 4–5). The cover owns
  the key and cluster. Both factor columns use the supplement. A
  duplicate join or conflicting PSU fails before publication.
- Serbia and Montenegro 2002 `sample` — OK (§§3–5). Both selections
  use the same household field. The baseline needs no other wave.
- 2003 `baseline_members`, `previous_members` and `sample` — OK (§§2,
  4–5). Both source rosters are declared. The reducer and overlap test
  use the existing composite ID, keep every income row and remove the
  temporary serial sets before caching. An interrupted roster cannot
  confer eligibility. No normalization code is duplicated.
- Sampling records, country notes and checks — OK (§§2–4). The native
  territorial labels and absent-strata records are preserved. Strict
  synthetic reads exercise both cache tiers, missing-source evidence,
  Feature assembly and the exact unlinked set. Tests against the
  released files require the private reader.
