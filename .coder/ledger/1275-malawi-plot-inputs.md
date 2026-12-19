# Malawi #1275: 2024-25 rainy plot inputs and #1174 disclosure

Exact hosted base `881d9bb0d07ea0af1f80825422c20930fcfe8063`. Search tier
Git and ripgrep. Inherit `STANDING.md` and canonical `lsms_library/data_info.yml`.

## §1 Task

Add the existing Malawi `plot_inputs` interface for the registered 2024-25
IHS6 and retained IHPS rainy Module D, G and H sources. Reuse the #1174
conditional seed deletion disclosure and existing #1190 acquisition views.
Do not extend the dry-season/other input, weight, text, or historical deletion
rules. This private candidate is verified using generated data only.

## §2 Existing machinery

| Hosted machinery | Reuse and coverage |
|---|---|
| `Malawi/_/malawi.py:2895-2930,6217-6242` modern covers/select; `2024-25/_/crop_production.py:24-48` modern crop names | Reuse current `case_id`/ `y5_hhid` validated cover bridge and whole-interview owner, proven by `test_gh1724_malawi_modern_crop.py`. Share the existing 48/49/50 names with the new producer. |
| `Malawi/_/malawi.py:4021-4191` use, D fertilizer/organic/pesticide blocks | Reuse own D38 use and enumerator totals, D36 organic and D40 pesticide gate through the proven two slots. Existing `test_gh1174_malawi_input_use.py` and 2019-20 plot_inputs driver. |
| `Malawi/_/malawi.py:4195-4468,4708-4930` source identity, G/H blocks and prefinal reducer | Reuse physical seed observation and source-sidecar keys, native crop identity, single-known-observation attachment, NA/zero/False rules, and old unit decoders. Existing `test_gh637a_malawi_native_crop.py`, `test_gh1190_malawi_seed_purchase_binding.py` and `test_gh1476_malawi_unknown_plot.py`. |
| `Malawi/_/malawi.py:4525-4657` H carrier and append | Reuse literal H component renderer with a distinct closed modern binding and a caller-projected numeric/coded H frame. Existing `test_gh1190_selected_farm_carrier.py` freezes legacy historical scope. |
| `Malawi/_/malawi.py:4658-4710`, `Malawi/_/derivations.yml:724-761` and `Country._finalize_result` | Reuse all-payload-NA Seed predicate, the rows:0 registration and original source-line coordinates. Dispatch 2024-25 to the same new driver prefinal assembly, not the old waves' replay loader. |
| `local_tools.scan_script_data_refs`, `Country._make_declared_inputs`, `Malawi/_/Makefile:98-110`, `Malawi/_/plot_inputs.py` | Eight literal sources for script-bound caches and strict GNU Make inputs. Extend the wave prerequisite list; keep the existing actual-declaration country concatenator. |

## §3 Definitions

Exact held v01 metadata receipt `malawi-1275-dgh-held-metadata.UKsEbnv6`
(`SHA256SUMS` digest `12d7167e56ee5b24cf46fb35f7ee13ca99d3ea2854f156e0707f3f71d70f1cea`)
authenticates the six D/G/H headers, not row content. Both halves use
D39a/d and D39g/j type and enumerator total kg, with distinct native b/c
and h/i and second-use D39f. D36 is the organic gate and D41d a separate
second-agrochemical gate. The old both-slot behavior does not add a
slot-2 gate. Conflicting second-use answers remain a native review point,
not grounds to suppress a recorded slot.

G04a/b and G0f provide the planted amount/unit and local/improved flag.
H07a/b plus nonzero own H10 value are one purchase slot in both halves.
H37/H38a/b are a gift flag/quantity/unit even if the recorded flag is No
or missing. H07_1 payers, H09/H40 transportation and H34–H36 supply no
quantity or value. G04_1 fields do not supply planted amount. Both halves
share D/G/H dictionaries within each question but seed unit code 5 is a
3.7 kg bag, not the fertilizer 5 kg bag.

Malawi `CONTENTS.org` #1174 says positive native amounts do not replace
a blank enumerator total; a recorded 0 or False is payload while a bare
indexed unit is not. "No payload" here means no admitted output fields,
not no information on the original source row. #1190 distinguishes
household acquisition from plot application, and directs original
survey answers be preserved where declared. The historical H text
disclosure is unmodified. Modern G/H release codes 48/49/50 are the
existing two Other labels and coded cowpea, not interpreted crop text.

## §4 Invariants

- Keep the entire IHS6 interview when duplicated, never fill an answer from
  its omitted Panel twin. All modules must belong to their own validated
  cover. Preserve original within-source positions before ownership filtering.
- Attach H only to exactly one known G observation of its same native crop
  and half, with unknown-plot sibling veto. H components also remain at
  Farm-level and never supply planted quantity. No public arbitrary H text.
- All historical shipped results and modules remain unchanged in behavior.
  The modern `Crop Production` constant can be shared without changing its
  three labels or behavior. Do not change reducer or table-wide policy.
- Use the same owned prefinal path for G deletion and writing, never mistake
  ownership omission for no payload. No count is extrapolated from generated
  fixtures or public missing-value marginals. Native validation is separate.

## §5 Decisions

Extend with one wave driver and the minimum integration into existing H
rendering and #1174 registry dispatch. Pin old cases and only allowlist
the exact additive modern raw columns. New assembly uses sanctioned
`get_dataframe` and `to_parquet`, existing raw-source identity and wave
discovery, with explicit literal bindings for hash coverage.

## §6 Open questions

No new eligibility decision requested. Native coverage, contradictions
of second-use against recorded type and the historical 15-line lead are
unmeasured. Review those only in a separately approved aggregate release
replay. No generation or linkage policy is introduced here.

Sue
