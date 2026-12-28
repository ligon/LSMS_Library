# Prior-art ledger for #1577 — nine samples with no served stratum

Base `074d8c43e6999adb02b842e5cfc34bef47232bc7`. Search tier used was
ripgrep and git history. Inherits [STANDING.md](STANDING.md).

## §1 Task, restated

Record what `sample()` serves in nine populated waves of seven surveys.
A missing sample provides no evidence about a stratum. Leave Liberia's two
HIES waves and Peru's first three waves unclassified.

## §2 Existing machinery

| Source | Role | Check |
|---|---|---|
| `sampling.py` lines 349–361, 976–1000 | `absent` and its provenance requirements | `tests/test_sampling.py` validates the vocabulary and checks every tagged wave against the served data |
| `country.py` lines 4686, 6571 and `feature.py` lines 209–217 | Country lookup, read-time attachment and Feature merge | `TestFeatureCarriesTheRecord` |
| `tests/test_sample.py` lines 52–62 | Lists the five waves without sample wiring | Named coverage tests |
| [Mali ledger](1577-mali-current-served-strata.md) and `Mali/_/sampling.yml` | Existing distinction between design and served stratum | Mali 2014–15 precedent |

Each locator cites its wave's `_/data_info.yml` sample block and inputs.
The builders start at Azerbaijan 1995 line 72, China 1995–97 line 4,
Kazakhstan 1996 line 90, Kosovo 2000 line 87, Liberia 2018–19 line 38,
Panama 1997 and 2003 line 8 and 2008 line 7, and Peru 1994 line 142.
China's `mapping.py` line 33 and Panama's `_/panama.py` line 7 format
clusters. Peru's `mapping.py` line 180 also decodes the rural indicator.

## §3 Definitions and conventions in force

See STANDING §3, `lsms_library/data_info.yml` under `sample`,
`docs/guide/feature.md` under “`strata` Is Not One Vocabulary” and the
12 November 2026 ruling on #1577. The criterion in `sampling.py` line 349
is that “no row of the wave has a non-NA `strata`.”

## §4 Invariants and assumptions

STANDING §4 applies. The existing `sampling.yml` mechanism attaches metadata
to returned frames independently of the build. A country's first file also
makes uncurated, known waves resolve as unrecorded on other tables
(`sampling.records_for_frame`). Keep all design statements, weights, keys,
values and derivations independent of this classification. No conclusion
extends to variables elsewhere in a survey's files.

## §5 Reuse decision

Use `served_strata` with its own provenance on each observed sample. No
variable, derivation, panel record or design field is needed. Keep the
Feature test's real metadata lookup, using the same fictional country as
the existing no-file test so adding a registry cannot retire the example.

## §6 Open questions for the human

None for these waves. #1577 covers additional countries.

### Phase 3 — verification

- OK (§§2–4). Every new `served_strata` entry corresponds to a populated
  sample with no stratum. Country notes distinguish clusters, geography
  and design domains from this field.
- OK (§§4–5). The focused checks distinguish the nine records from five
  unrecorded waves. The Feature test checks all four roster rows and both
  countries in addition to its metadata and frame equality assertions.
