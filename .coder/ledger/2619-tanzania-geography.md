# Prior-art ledger for #2619, Tanzania sampling geography

Git and ripgrep at `60ea6d443`. Country paths below start under
`lsms_library/countries/Tanzania/`. Inherits [STANDING.md](STANDING.md).
The shared ledger skill was unavailable. Used the repository template.

## §1 Task

Describe the Region and District served by `cluster_features` in each
public wave. Use the geography contract of #2648 in `_/sampling.yml`.
The pinned reader predates that contract.

## §2 Existing machinery

| Evidence at base | What to reuse |
|---|---|
| `_/tanzania.py:161–162`, `_/data_scheme.yml:60–66,86–102,121–125` | Four UPD rounds share a producer. The cluster owns the two labels. The sample supplies the household's cluster. Residence has its own columns. |
| `2008-15/_/cluster_features.py:45–104`, `_/tanzania.py:294–364` | Cover fields, agreeing copies per interview and cluster, then the best available geocode match within each wave and cluster. See `test_gh323_tanzania_cluster_key.py`. |
| `_/_upd_district.py:45–149`, `2008-15/_/categorical_mapping.org` (`upd_district_code`), `_/derivations.yml:39–112` | The early labels use a round-three plurality. The named digit exceptions apply only in round two. See `test_gh1441_tanzania_district_code.py` and `test_tanzania_1441_followups.py`. |
| `2019-20/_/data_info.yml:21–29`, `mapping.py:90–130` in that folder | The SDD frame supplies preloaded geography. The sample hook handles split-offs separately. |
| `2020-21/_/data_info.yml:16–24`, `mapping.py:20–56` in that folder | Wave 5 uses cover answers and includes the booster through `y5_cluster`. |
| `lsms_library/country.py:3813–3840,16071–16179` | The framework selects an observed row per cluster. Earlier filtering can retain a whole group when no row qualifies. |
| `lsms_library/sampling.py:695–744,1292–1323`, `country.py:4724,6647`, `feature.py:219,405` | Reuse the record, attachment and slicing paths with #2648. The existing tests cover sibling records (#1577, #2236, #1135). |

## §3 Definitions

See STANDING §3, CLAUDE.md “Site C” and “sample() and Cluster Identity”,
`lsms_library/data_info.yml:738–750,958–985`, and the #2236, #1577,
#2290 and #2591 ledgers. `_/CONTENTS.org` covers back-casting (#114),
the two subpanels, renumbering (#942), selection (#323, #837) and the
difference between the household's place and the sampled cluster (#2290).
The household markets in `country.py:5267–5297` preserve that distinction.

## §4 Invariants

Inherit STANDING §4. Keep the wave keys and all existing sampling blocks.
Keep `v`, reported answers, missingness, names, derivations and row
selection. The district comparison in `upd_district_code` documents
renumbering in round four. The original forms do not establish a recode
into the UPD (see `_/1441_PUBLIC_AUTHORITY_ROUTE.md`). A shared label
or cluster id supplies no evidence of common boundaries.

## §5 Reuse decision

Add only the wave definitions, grouping guidance and a country test.
Use Region as the district parent within a wave (#2617). Leave display
aliases, administrative links, point provenance, design, strata, panel
continuity, warnings and valuation rules with their respective owners.

## §6 Open questions

None for recording the served fields. Establishing a common boundary
vintage would require separate evidence and a maintainer decision.

### Phase 3 verification

- **OK (§§2–4)**. The six new blocks describe twelve fields. Removing
  them restores the previous file byte for byte, including all seventeen
  sibling blocks. The same comparison passes for the single insertion
  in the notes. The private evidence checks the three producer paths
  and exercises both modern filters on invented inputs.
- **OK (§§3–5)**. The new source-free tests check the wave sequence,
  parent fields, coverage, breaks, registered UPD derivations and the
  different modern bindings. All four pass alongside 43 existing cases.
  No assertion freezes display spellings or the number of distinct labels.
- **Pending integration (§2)**. The base reader refuses the new field.
  The authorized replay and the public Country and Feature checks with
  #2648 are separate from these local checks. No survey file was read here.
