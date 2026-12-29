# GH #905 — Iraq 2012 and Albania 2002 asset sums

Baseline `60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee`. Git, ripgrep and
Python inspection per AGENTS.md §Code intelligence. No GitNexus service
or shared prior-art skill in the dispatch. Follow README.md, STANDING.md
and TEMPLATE.md here, and the add-feature, assets and profiling skills.

## §1 Task

Remove needless per-group Python sums in just the two durable-goods wave
scripts. Compare each complete producer with its own pre-change version.
Keep the existing instruments, instance grain, warnings, ordered axes and
columns, dtypes, missingness and metadata. The ceiling is four ULP even at
cancellation. No threshold based on the size or distribution of a release.

## §2 Existing machinery

Paths below are relative to `lsms_library/`.

| Baseline symbol or operation | Evidence | Reuse decision |
|---|---|---|
| Iraq `assets` | `countries/Iraq/2012/_/assets.py:24-50`, `687f2e83a`, #316 | Preserve all three sums within household and item across physical serials. Country supplies the wave. |
| Albania `assets` | `countries/Albania/2002/_/assets.py:25-45`, `9acdfdad1`, #315 | Preserve the size, sum and minimum, in that order, including the existing missing-label bucket. |
| Scalar sum and core collapse | `country.py:16130,16436-16465`, `tests/test_assets_additive.py` | Core adds Value only. It cannot supply either instrument's complete rule. |
| #905 numeric precedents | `build_transforms.py:200-215`, `tests/test_gh905_vectorised_min_count_sum.py`, `905-mali-eaci-purchase-sums.md`, `905-tanzania-public-extraction.md` here | Reuse the singleton strategy. An unrestricted grouped float sum fails the signed witness. Leave existing comparisons intact. |
| Source and cache boundaries | `local_tools.py:2419,4555`, `country.py:2475,2575-2620,6939,9420,9691` | Reuse the original reader, writer, script launch and country finalization. Measure the whole wave and country hash impact. |

## §3 Definitions

See STANDING.md §§3–4, CLAUDE.md §§Data Access, Grain Collapse, Cache
Behavior and Pandas 3.0 Targets, `lsms_library/data_info.yml:149` and the two
`_/data_scheme.yml` assets entries (Iraq line 30, Albania line 59).
The Iraq country notes distinguish Section 18 from the prospective
subsamples. The 2012 key is questid (`2012/_/data_info.yml:4-8`).
The Albania notes mark #340 resolved. Both the 2002 sample script and
roster mapping now use PSU plus within-PSU household number.

## §4 Invariants

- Iraq has a mixed registry. The 2012 script emits (i, j), the earlier
  wave stays on YAML. Albania's script already emits (t, i, j).
- Preserve grouping defaults including null-key handling, actual operand
  order, all-blank sums, overflow and refused inputs. Do not infer that a
  report is non-negative or take a tolerance relative to a large operand.
- Keep each optimized operation local to its wave. The conservative
  `binp` fold includes every wave script and the country hash folds all
  waves. No change to the shared build machinery or cache policy.

## §5 Reuse decision

Keep scalar Series.sum(min_count=1) wherever grouped reduction can
change results or warnings. Test with the real producer code, substituting
invented frames only at the IO boundaries for the source-free suite.
Check held data through the coordinator's isolated reader separately.

## §6 Open questions

No scientific decision requested. Held-source parity and timing require
the authorized private reader. Do not infer either from historical totals.
