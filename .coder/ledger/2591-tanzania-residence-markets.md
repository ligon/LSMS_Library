# Tanzania household markets (#2591)

Search tier used — Git history and repository-wide symbol, usage and
configuration searches with ripgrep. Line references are at `e702cc57f`.

## §1 Task

Offer two explicit market choices for Tanzania household tables. Assign a
region or a region and district at the interview. Show how the choice
changes the observations available for demand estimation.

## §2 Existing machinery

| Source | Behavior and tests |
|---|---|
| Tanzania `_/CONTENTS.org:3689,7575` and `_/tanzania_residence.py:17` | The first round has a sampling cluster. Later rounds can have a different address even with the same cluster. See `test_gh2290_tanzania_household_residence.py` for withheld addresses, district names and coverage. |
| `lsms_library/country.py:4920,5267` | `_market_lookup` scans all waves by `(t,v)`. `_add_market_index` chooses a label and preserves the unit. See `test_gh1440_cold_market_loader.py`, `test_gh1592_market_sample_refusal.py` and `test_gh1909_market_cluster_grain.py`. |
| `country.py:5553` | `_report_unlabelled_markets` records missing rows and households. See `test_add_market_index_keeps_unlabelled.py`. |
| `country.py:12527,12667,12777`, `crop_expenditures.py:1104` | Generated food, demographic, ordinary and crop cost paths attach markets after building their tables. `feature.py:501,514` checks the unit for assembly. |
| `lsms_library/demands.py:31` and `.claude/skills/demand-estimation.md:12` | `prepare_demand_inputs` checks that the markets agree on each interview and that all keys are named. See `test_demand_inputs.py`. |
| `country.py:12818`, `scripts/gen_data_method_docs.py:90` | Method help and generated reference. See `test_api_discoverability.py`. |

## §3 Definitions

See [STANDING.md](STANDING.md) §3, Tanzania #323, #1441 and #2290 and
`lsms_library/data_info.yml:731–746`. Residence describes “Where the
HOUSEHOLD lives at this interview.” For the district, “One name can occur
in two regions, so use the pair.” The first NPS round predates tracking.
Both later subpanels refer back to 2014–15 on their own schedules.

## §4 Invariants

See [STANDING.md](STANDING.md) §4, `CLAUDE.md` under “The minted `m` level”
and ledgers #1592, #1909, #1913 and #1439. Preserve original `Region`,
`District`, cluster keys, rows, order, payload and attributes. Household
`m` replaces `v` and follows `t`. Keep missing markets visible, including
an entirely unnamed slice and interviews outside the cover. Preserve the
strict refusal. No matching across waves or assignment from another
household. Never substitute an old address for a missing one.

## §5 Reuse decision

- **Reuse** the public `sample` and `cluster_features` for 2008–09, then
  `household_residence` by `(i,t)`. Read only the needed survey rounds.
- **Extend** the household market path and its existing warning. The ordinary
  cluster fallback would assign movers to their old addresses.
- **New** district market label, `region + " / " + district`. In 26
  wave and district combinations a bare name pools two reported regions.
  Require both names even in the first round.
- **Reuse** the demand adapter. In the example alone, explicitly exclude
  unnamed markets on both sides and count shared interviews before fitting.

## §6 Decisions

The maintainer selected both opt-in choices and the example. The two names
are `ResidenceRegion` and `ResidenceDistrict`. No automatic change in
markets, estimator selection, panel identifiers or clusters is intended.

### Phase 3 verification

- **OK (§§2–5)**. `_tanzania_residence_market` reads finalized public
  answers. No existing lookup joins these sources by interview and uses
  the cluster only in 2008–09. The sample check compares the complete
  labels for 22,433 interviews with those assembled directly from
  `Region`, `District` and the two residence columns. The old markets
  lack 102 regions and 111 districts. The new ones lack 89 regions and
  119 complete pairs.
- **OK (§4)**. `_add_market_index` and `_report_unlabelled_markets` use
  the ordinary household index and report. The invented cases in
  `test_gh2591_tanzania_residence_markets.py` check repeated rows, duplicate
  source keys, strict reads, unavailable sources and completely unnamed
  slices. Existing cluster and other-country lookups keep their routes.
- **OK (§§2,5)**. The guide example ran against the released surveys.
  The shared food and demographic inputs cover 21,477, 21,493 and 21,465
  interviews for sampling region, residence region and paired district
  respectively. The unfiltered example had failed the adapter's missing-key
  check. The usage examples now restrict both inputs. The estimator and
  CLI retain their existing input checks.
- **OK (§2)**. The generated data-method reference matches the generator
  and points to the comparison. The help text confines the new choices
  to Tanzania household tables.
