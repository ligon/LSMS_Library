# #1577 Sources of sample strata in five Asian surveys

Search used Git and ripgrep. Inherit §§3–4 of [STANDING.md](STANDING.md).

## §1 Task

Describe what `sample().strata` serves in seven waves across Cambodia,
India, Iraq, Pakistan and Timor-Leste. Preserve the values, design
statements, cluster keys and weights.

## §2 Existing machinery

- `lsms_library/sampling.py` defines the vocabulary, checks each
  `served_strata` block and exposes `SamplingRecord.strata_holds`.
  The Country and Feature sampling carriers share those records.
- The wave `_/data_info.yml` sample blocks bind Cambodia's household
  province, India's household stratum and both Iraq cover fields.
  `tests/test_sampling.py::_native_config_problems` checks a bare source
  and the named file. India and Iraq express one filename as a list.
- Pakistan's 1991 cover and region subframes join by household. The
  wave formatter calls `format_id`. See the #323 country note on the
  distinct cluster treatment and [323-pakistan.md](323-pakistan.md).
- Timor-Leste 2001 joins `WEIGHT.DTA` to the cover on `id4`. In
  2007–08 the household file supplies the stratum directly.
- `Country._apply_categorical_mappings` calls `_strip_string_values`
  before lookup. See Albania's `strata` table, the India #602 note,
  and `tests/test_declared_spellings.py`.
- `Wave.grab_data` returns before Country finalization. Reuse
  `country._apply_build_categorical_mappings` in India's sample hook,
  as in `ehcvm.py`. The inherited Org table contributes to both cache
  hashes. See [757-wave-categorical-inputs.md](757-wave-categorical-inputs.md).
- `Wave.formatting_functions` and `Wave._input_hash` read both
  `1997-98.py` and `mapping.py`. Only the file with the wave folder's
  name stays out of `Wave.data_scheme` and dynamic table access.

## §3 Definitions

Use the Feature guide's “Strata Is Not One Vocabulary” and the sample
skill's “Strata variable names”. A province can act as a geographic
proxy in label or code form. The field's own binding supplies a native
label. A stratum served as a decimal code remains a native code.

## §4 Invariants

Keep all 57,975 households. Preserve the 204 missing Pakistani provinces
and ten geography records with no cover. India's state and sampling
phase carry no residence classification. Keep the 2006–07 Sulaimaniya
extra category in Iraq. Timor-Leste's 300 cluster codes in 2007–08
do not establish the number of distinct enumeration areas. See the
five country guides under `_/CONTENTS.org`.

## §5 Reuse

Add seven records to country sampling files. Move the India whitespace
cleanup to the existing categorical mapping mechanism. Accept a single
filename in list form in the source check. Keep the file, variable,
formatter and relabelling checks. Verify each declared projection
against held keys, codes and label dictionaries.

## §6 Ruling

On 2026-12-28 the maintainer approved all seven classifications with
source checks, including the India whitespace mapping. No decision
remains for these waves.

## Verification

- Compare each stratum and cluster by household against the source
  projections in `tests/test_gh1577_asia_strata.py` (§§2–4).
- Check the exact four household labels and the separate village
  dictionary in India. Verify both directions of each multi-file
  join, including the blanks in Pakistan (§4).
- Direct wave reads retain the four labels and both native weights
  in India. Check the float village values on the wave and their
  original text with the .0 suffix on Country (§4).
- Verify that India's sample formatter remains callable and neither
  module name appears as a table or a dynamic wave attribute (§2).
- Compare the Country and Feature frames and build fingerprints
  across the mapping change (§5). The direct wave path needs the same
  lookup to avoid 1,034 leading spaces before Country finalization.
