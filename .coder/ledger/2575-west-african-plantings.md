# Prior-art ledger for #2575 in Burkina Faso, Mali and Niger

Search used ripgrep and Git on the #2583 tree. GitNexus was unavailable.
See STANDING.md §§2–5, CLAUDE.md and lsms_library/data_info.yml.

## §1 Task

Serve the planting rosters, stands and direct measures of crop occupation
in all eleven country-waves. Include both Burkina Faso samples in 2021–22,
six corroborated changes in Mali and both rainy and dry seasons where Niger
asked. Preserve the published land, harvest, participation and input series.

## §2 Existing machinery

| Source | Use | Check |
|---|---|---|
| Uganda/_/uganda.py, plantings_for_wave | Table key, reported code, position for every repeat | test_gh2293_uganda_plantings.py |
| local_tools.py, source_fingerprint and format_id | DVC-backed, zero-based row before filtering, complete plot spellings | #1360, #1198 |
| Burkina_Faso/2014/_/mapping.py, emc_crop_lines, emc_plot_ids, emc_crop_labels | Crop file ordinal alone, blank and bare crop answers | test_gh824_burkina_2014_crop_production.py |
| Burkina_Faso/_/burkina_faso.py, 2021-22/_/mapping.py | EMC and cross-section namespaces, panel id, crop name aliases | #1244, #1723 |
| Mali/_/mali.py | EAC-I and EHCVM household encoders and crop names | test_gh1494_mali_eaci_namespace.py, test_gh824_mali_ehcvm_crop_production.py |
| Niger/_/niger.py | ECVMA extension, EHCVM prefix and mapped crop names | #679, #1360, test_gh2187_niger_ecvma_plot_features.py |
| Country._finalize_result | Walk i once and look up v in sample on read | #2425, #2583 |

## §3 Definitions

Follow data_info.yml, index_info and Columns for plantings, and the
country CONTENTS notes under #824, #1360, #1494, #1529 and #2211. A crop
share answers a question about the whole parcel. Planted plot area is a
direct plot measure in hectares. None of the eleven waves reports it.
Agricultural campaigns can disagree with the interview year.

## §4 Invariants

- Keep every retained native line, even with a blank cluster, a contradictory
  screen, an unknown system, a failed harvest or an exact repeat.
- Burkina Faso 2014 Y02 is a crop-file ordinal. No plot-area join. The
  2021–22 panel and cross-section have different namespaced households.
- Mali's second interviews revisit the campaign. Check original codes
  across 1C, 1D and 1E. Never select a later record by harvest success.
- Keep Niger's 2010/11 subparcels and the extension in 2014. In section 2B,
  mixed rows can each repeat the entire stand. Section 3E pools plots.
  An observation token identifies a questionnaire record only.
- The Burkina Faso wave scripts declare the literal source paths used
  by the sidecar scan. Mali and Niger use the same YAML entry and
  wave-mapping approach as planned_crop_sales. Declare every source,
  including the 1D, 1E, 3B and 16A companions. Check every declared
  primary response against the complete numeric file before taking
  positions. Keep the protected crop Makefiles and scripts intact.
- Preserve nullable types when a country wave never asked a question.
  Never add a measurement to keep an unasked field in a pooled call.
  These three country schemes and their wave inputs affect existing
  cache fingerprints even when the original data stay the same.

## §5 Reuse decision

Use the existing household helpers, crop labels and mapping tables,
source reader, release fingerprints, wave writer and standard Country
and Feature machinery. One helper for the three participating countries
reads their comparable questions and computes checks before aggregation.
New local logic is needed for the two EAC-I interviews and for the
ECVMA areas. Neither the harvest loaders nor a parcel roster can recover
the full crop list. No global harvest or area transformation is modified.

## §6 Decisions

The maintainer approved both Burkina Faso samples and the principal-crop
labels, first measurements plus six corroborated changes in Mali, and
Niger's separate pure and shared areas with all 349 suspected responses
excluded from conversion. Preserve raw answers and separate the six
weaker cases. Keep complete and partial excess shares, mixed answers on
one key and repeated crop codes visible. Keep whole-plot fields blank.
The six new observations in Mali add two percentage answers to the
original 93,909. This gives 93,911 across the three countries.

For Niger 2021–22 only, check positive 16A crop counts and principal
codes on matching parcels. The two source comparisons add 1,204 keys
to the original 683 within-roster discrepancies. The five checks together
identify 772 households. Keep untestable comparisons missing. Preserve
all 16C positions, including 38 extra exact repeats, and the original
plot links. See GH #2592 for the separate harvest question.

## §7 Verification

- tests/test_gh2575_west_african_plantings.py exercises all 11 waves,
  declared sources, direct questions at their unfiltered source positions,
  sample links, six derivation records, restricted calls, measured and
  inferred codes, release-specific harvest tokens and pooled results.
  The pooled check requires the shared #2575 all-missing column handling.
- Compare the existing sample, crop_production, plot_features, plot_inputs
  and farm_participation before and after in each country. Check the hash
  scope, the unchanged strict-Make pins, warm and cold reads, restricted
  calls and the alternative backends. No survey cache is shipped here.
