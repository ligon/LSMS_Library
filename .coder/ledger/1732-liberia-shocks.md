# Liberia NHFS forest follow-ups (GH #1732)

Git and ripgrep at `60ea6d443`. GitNexus and the shared prior-art skill
were unavailable. Follows [README](README.md), [STANDING](STANDING.md)
and the [section 17 audit](1957-shock-coverage.md), especially §6.

## §1 Task

Check whether the existing Liberia 2018-19 `shocks` producer can retain
every severe-impact Yes by carrying the two direct forest questions.
Prepare a private proposal for review. Preserve the existing screen,
event names, product positions and grain.

## §2 Existing machinery

Paths under `lsms_library/` at base unless specified.

| Symbol or location | Use and test coverage |
| --- | --- |
| `countries/Liberia/2018-19/_/data_info.yml:68–95`, `_/mapping.py:16–39` in that wave | Single-file extraction, positive filter and product filler mask. `tests/test_gh1562_coping_build.py:358` checks products and the filter. |
| `countries/Liberia/_/data_scheme.yml:50–70`, `country.py:2657,3165`, `local_tools.py:2923,4798` | Reuse YAML, the wave hook and identifier formatting. See `tests/test_shocks_malawi_iraq_food_effects.py:56` for a synthetic extraction test. |
| `country.py:6298,6400–6415,6500–6557`, `coping.py:260`, `feature.py:1110` | Finalize types, skip the cluster join, remove all-null rows and normalize coping, then align the Feature index by name. Exercise cold and warm public reads. |
| `shock_events.py:19–43`, `countries/Malawi/_/data_scheme.yml:218–234` | Follow-up evidence for occurrence instruments. The Liberia exception is explicit in the shared schema. See `tests/test_gh1917_nigeria_shocks_occurrence.py:305` for the different bare-Yes case. |
| `local_tools.py:960,2345,2419`, `data_access.py:3497`, `diagnostics.py:786` | Held source checks, local-only Stata reads, questionnaire and finalized diagnostics. |

## §3 Definitions in force

- [STANDING §3](STANDING.md), `CLAUDE.md` under Canonical Schema and
  `data_info.yml:124,1743–1771,1853–1908,1973–1977`. In particular,
  “Liberia asks about severe negative impact in the past year. A No leaves
  occurrence uncertain.”
- `countries/Liberia/_/CONTENTS.org` under #1562 and #1957, with NHFS
  household questionnaire p. 31. Q3 measures hindered forest access.
  Q4 asks about collection or use to help recover. Q5 lists products by
  importance and can disagree with Q4.

## §4 Invariants

Follow STANDING §4 and `CLAUDE.md` on data access, caches and grain
collapse. Compare every positive `(hhid, shock_name)` to the Wave,
Country and singleton Feature by name. Require valid unique keys, no
spurious positives, no panel conversion and no loss in the sample join.
Preserve independent answers and missingness. A positive left with no
content after the established product mask would still be removed by
`country.py:6533`. Such a case blocks approval of this approach.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| S17_1, S17_5_A/B/C | Reuse | The existing hook filters on severe impact and masks only the specified product filler in place. |
| S17_3, S17_4 | Extend the two Liberia YAML declarations only | No existing effect, coping or product field has either meaning. Carry the native labelled responses independently, with no recoding or derivation. |
| Index and retention | Reuse | A recorded No is data. The finalizer can keep these rows without any change to its null rule. |

## §6 Decisions pending

Review the names and representation of the two proposed fields before
public adoption. Leave the unresolved treatment of negative or missing
screens with follow-ups, including ambiguous write-ins, to the maintainer.
The #1957 audit is prior evidence, not a fresh source run.

### Phase 3 verification

- `ForestAccessHindered` and `ForestProductsForRecovery` — OK (§2–5)
  for the private proposal. Both use direct extraction. No existing
  canonical column represents the same question. Approval remains open.
- `test_liberia_section_17_sources` and
  `test_liberia_reports_survive_without_products` — OK (§3–5). Both
  failed on the earlier declarations. At `134fe81ca`, the same synthetic
  fixture gives six positive keys at the hook and six at the API. The
  product-only declarations gave two at finalization. All original product
  cells agree. Cold and warm Country, Wave and singleton Feature agree.
- Cache scope and regressions — OK (§4). Compared all nine registered
  tables against base. Nine country hashes and nine NHFS wave hashes
  changed. HIES wave and framework fingerprints stayed fixed. The
  focused offline selection passed 513 tests with no skips.
- Held data — pending (§4, §6). The uncredentialed dispatch had the four
  sidecars and no local blobs. The coordinator's separate verifier
  requires the questionnaire, section 17, sample and roster. It rejects
  an unrepresentable positive instead of counting a partial result as
  complete. No new release counts or decisions are claimed.
