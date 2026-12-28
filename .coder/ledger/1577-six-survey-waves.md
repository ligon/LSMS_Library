# Six waves of household strata (#1577)

## §1 Task

Classify the values already returned in `sample().strata` for Guatemala,
Guyana, Serbia, Serbia and Montenegro, and South Africa. Preserve all
32,383 household-wave rows. Keep survey design and panel evidence separate.

## §2 Existing machinery

Used Git history and ripgrep at 6ee5f549a. The five country trees match
v0.21.0. The #323 ledgers explain Guatemala's composite cluster, Guyana's
segment key and Serbia's district join.

- `lsms_library/sampling.py:307` defines `STRATA_HOLDS`.
  `_check_served_strata` at line 1041 validates a column record.
  `tests/test_sampling.py` checks the vocabulary, native declarations,
  derivations registry and served values.
- `Country.sampling` in `country.py:4686` reads the same records that
  `sampling.attach` and `merge_attrs` in `sampling.py:1404` carry into
  Country and Feature results. See `tests/test_feature_attrs_carriers.py`.
  `_normalise_sample_weights` in `country.py:14002` acts on each weight
  column separately. See `tests/test_sample.py`.
- The sample declarations in each wave's `_/data_info.yml` identify the
  source below. `tests/test_guatemala_psu_grain.py`,
  `tests/test_guyana_index_uniqueness.py` and
  `tests/test_serbia_cluster_key.py` cover the corresponding keys.
  The new source tests compare every household including both waves of
  Serbia and Montenegro and the numeric South African geography.

| Survey and wave | Line | Source | Key |
| --- | ---: | --- | --- |
| Guatemala 2000 | 51 | CONSUMO5.DTA region | hogar |
| Guyana 1992 | 63 | COVERN.dta STNO | ED, SN, HH |
| Serbia 2007 | 92 | enumeration_district.dta region2 | opstina, popkrug from domacinstva.dta |
| Serbia and Montenegro 2002 | 37 | 2002 incomeconsumption.dta stratum | mesto, rbd |
| Serbia and Montenegro 2003 | 38 | 2003 incomeconsumption.dta stratum | mesto, rbd |
| South Africa 1993 | 13 | STRATA2.dta newprov | hhid |

## §3 Definitions

Inherit [STANDING.md](STANDING.md) §3, the sample skill and the Feature
guide section “Strata Is Not One Vocabulary”. The geographic fields are
`region`, `region2` and `newprov`. The producer names `STNO` as a stratum
number and supplies no labels. The earlier Serbian surveys supply six
labels on a field named `stratum`. Their separate settlement question
captures the other dimension of stratification.

## §4 Invariants

[STANDING.md](STANDING.md) §4 applies. Use `local_tools.get_dataframe`
and wave paths. Preserve the existing household source even where a
segment has several stratum numbers. Preserve all weights and gaps.
The Guyana residence interpretation is independent of this classification.

## §5 Reuse

Reuse the existing three tags and the two metadata carriers. Add only
`served_strata` to each wave in the five sampling files. No new build
step, categorical mapping or registered derivation is needed. The normal
character decoding already restores the Serbian Š.

## §6 Decision

The maintainer approved these six classifications on 28 December 2026 UTC.
Keep the separate Guyana residence correction independent. The meaning
of Serbia's conflicting settlement fields remains unresolved.
