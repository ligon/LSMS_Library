"""Read-only empirical wave-boundary audit and validated Site C ``sampling.yml``
``panel:`` / ``cluster_id_measurement:`` records for Iraq, Albania, and
Timor-Leste (GH #1247).

This module performs read-only diagnostics on served ``Country.sample()`` and
``Country.cluster_features()`` frames (plus sanctioned ``get_dataframe()``
reads of Albania's 2002-2004 panel cover/weight files) without modifying any
served table, cache key, or ``lsms_library/countries/*/`` configuration file.

Three capabilities are provided:

1. **Empirical + documentary wave-boundary audit** across every consecutive
   wave boundary of ``Iraq`` (``2006-07 -> 2012``), ``Timor-Leste``
   (``2001 -> 2007-08``), and ``Albania`` (``2002 -> 2003``, ``2003 -> 2004``,
   ``2004 -> 2005``, ``2005 -> 2008``, ``2008 -> 2012``), plus a check of the
   undeclared ``Albania/1996`` Documentation-only directory and Albania's
   ``2002 -> 2003 -> 2004`` raw panel linkage.
2. **Validated ``panel:`` + ``cluster_id_measurement:`` records** for all seven
   boundaries, verified in memory against each country's shipped
   ``_/sampling.yml`` through :class:`lsms_library.sampling.SamplingRecord`,
   the canonical-integer YAML loader ``_SamplingLoader``, and
   :class:`lsms_library.sampling.ClusterIdentityWarning` emission / first-line
   formatting.
3. **GH #1247 Item-2 candidate screen** (``screen_undeclared_cluster_collisions``)
   that scans consecutive boundaries lacking ``panel.cluster_id_continuity``
   for overlapping ``v`` with contradicting comparable geographic attributes
   while honoring ``sampling.yml`` ``geography.cluster_features.Region``
   ``comparability`` tags so coding/spelling shifts (``changed`` / ``unknown``)
   do not produce false positives.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping
from unittest.mock import patch
import warnings

import pandas as pd
import yaml

import lsms_library as ll
from lsms_library import sampling as _sampling
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


TARGET_COUNTRIES: tuple[str, ...] = ("Iraq", "Timor-Leste", "Albania")


# ---------------------------------------------------------------------------
# Proposed Site C `panel:` + `cluster_id_measurement:` records (GH #1247)
# ---------------------------------------------------------------------------

PROPOSED_BOUNDARY_PANELS: dict[str, dict[str, dict[str, Any]]] = {
    "Iraq": {
        "2012": {
            "household_continuity": "independent",
            "cluster_id_continuity": "redefined",
            "cluster_id_note": (
                "`v` is a sample cluster serial in both IHSES rounds (2006-07 "
                "`xcluster` across 2,961 clusters in 2-8054; 2012 `cluster` "
                "across 2,828 clusters in 1-2832), so 2,735 integer ids "
                "overlap across two independent draws and name unrelated "
                "clusters: on those 2,735 shared `v`, `cluster_features.Rural` "
                "disagrees on 1,182 (43.2%, near chance) and governorate "
                "`Region` disagrees on 2,072 raw / 1,943 after folding "
                "`mosul` to `NAINAWA` (129 `mosul`->`NAINAWA` pairs; both "
                "rounds number clusters in governorate order, producing "
                "partial block alignment without cluster continuity). Two "
                "separate frames and draws: IHSES-I (2006-07) drew from the "
                "1997 census plus alternative Kurdistan frames (17,822 "
                "households), while IHSES-II (2012) drew two-stage from the "
                "2009-2010 census listing frame across 118 districts (25,146 "
                "households). Zero households link across the boundary (0 "
                "shared `i` between `xhhkey` and `questid`; no `panel_ids` "
                "crosswalk). `redefined`, not `unobservable`: the serial "
                "keyspaces overlap, so grouping on `v` across waves merges "
                "2,735 unrelated cluster pairs."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": None,
            "locator": (
                'Country("Iraq").sample() and .cluster_features(); '
                'Iraq/_/CONTENTS.org ("Sampling universe, exclusions and '
                'sub-samples" and "Governorate names across IHSES rounds '
                '(GH #2598)"); 2006-07/Documentation/'
                "Vol.1_Objectives_methodology.pdf Ch. 4 pp. 15-18; "
                "2012/Documentation/IHSES_II_2012_Arabic_Reviewed.pdf Ch. 4 "
                "pp. 29-31"
            ),
            "cluster_id_measurement": {
                "linked_households": 0,
                "not_applicable": ["clusters_renumbered"],
                "note": (
                    "No household links IHSES-I (2006-07) to IHSES-II (2012): "
                    "two independent national cross-sections drawn from "
                    "different census frames (1997/alternative vs 2009-2010), "
                    "0 shared `i` (`xhhkey` vs `questid`), and no `panel_ids` "
                    "crosswalk. The hazard is the 2,735 overlapping integer "
                    "`v` serials naming unrelated clusters (1,182 Rural "
                    "disagreements; 2,072 raw / 1,943 folded governorate "
                    "disagreements), not a renumbering of linked clusters, so "
                    "`clusters_renumbered` does not apply."
                ),
                "source_type": "derived-from-data",
                "confidence": "high",
                "locator": (
                    'Country("Iraq").sample() and .cluster_features(); '
                    'Iraq/_/CONTENTS.org ("2006-07 (IHSES-I)" and "2012 '
                    '(IHSES-II)")'
                ),
            },
        },
    },
    "Timor-Leste": {
        "2007-08": {
            "household_continuity": "independent",
            "cluster_id_continuity": "redefined",
            "cluster_id_note": (
                "`v` uses two unrelated sample serial schemes whose keyspaces "
                "overlap on 90 integers (201-493): 2001 TLSS (`id4`, 300 "
                "clusters in 11-1003, encoding 100 sucos x 3 aldeias as "
                "10*suco+{1,2,3}) vs 2007-08 TLSLS-2 (`cluster`, 300 "
                "contiguous serials 201-500 across 269 distinct EAs). On the "
                "90 overlapping `v`, `cluster_features.Rural` disagrees on 43 "
                "(47.8%, matching the 45.3 chance expectation); `Region` "
                "differs on all 90 because its coding also changes from "
                "unkeyed 2001 letter codes (C/E/W) to 2007-08 numbered "
                "district groups (R1-R5, `comparability: unknown`), with no "
                "one-to-one mapping across the two schemes. Although TLSLS-2 "
                "designed a 900-household panel component from 2001, the "
                "2007-08 DDI explicitly states that the panel component was "
                "not released and is absent from the data files; the shipped "
                "extract is the 4,477-household independent cross-section (0 "
                "shared `i` between `identif` and `hh_id`; no `panel_ids` "
                "crosswalk). `redefined`, not `unobservable`: the keyspaces "
                "overlap, so grouping on `v` across waves merges 90 unrelated "
                "cluster pairs."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": None,
            "locator": (
                'Country("Timor-Leste").sample() and .cluster_features(); '
                'Timor-Leste/_/CONTENTS.org ("Two design components, only one '
                'released" and "Region codes in the cluster table (GH '
                '#2613)"); 2007-08/Documentation/'
                "ddi-documentation-english_microdata-78.pdf pp. 2-3"
            ),
            "cluster_id_measurement": {
                "linked_households": 0,
                "not_applicable": ["clusters_renumbered"],
                "note": (
                    "The 900-household 2001-2007 panel component was withheld "
                    "from release (2007-08 DDI p. 2); the shipped 2007-08 "
                    "microdata hold only the 4,477-household independent "
                    "cross-section (0 shared `i` with 2001, no `panel_ids` "
                    "crosswalk). The 90 shared `v` integers (201-493) are "
                    "serial collisions across unrelated clusters (43 of 90 "
                    "disagree on Rural), not a renumbering of linked clusters, "
                    "so `clusters_renumbered` does not apply."
                ),
                "source_type": "derived-from-data",
                "confidence": "high",
                "locator": (
                    'Country("Timor-Leste").sample() and .cluster_features(); '
                    "2007-08/Documentation/"
                    "ddi-documentation-english_microdata-78.pdf pp. 2-3 "
                    "(quoted in Timor-Leste/_/CONTENTS.org)"
                ),
            },
        },
    },
    "Albania": {
        "2003": {
            "household_continuity": "panel",
            "cluster_id_continuity": "stable",
            "cluster_id_note": (
                "Albania Panel Survey Wave 2 re-interviewed roughly half of "
                "the 2002 LSMS households and retained their original 2002 "
                "PSU code as `v`: all 449 non-null `v` in 2003 are a strict "
                "subset of 2002's 450 PSUs (1-450; 1 PSU is absent in "
                "2003). `Country('Albania').sample()` shares 0 `i` across "
                "2002 (`psu-hh`) and 2003 (`BHID`) because no `panel_ids` "
                "crosswalk is wired yet, but joining `2003/Data/w2_hh_all.dta` "
                "(`B0_Q01`, `B0_Q02`) to `2002/Data/weights.dta` links 1,717 "
                "of the 1,718 weighted 2003 households with non-null `v` "
                "(the 1 remaining row has `B0_Q02=9` in an existing 2002 PSU), "
                "and 1,717 of 1,717 keep the exact same `v` (0 renumbered). "
                "The 46 weighted 2003 households with `v=<NA>` carry "
                "administrative sentinel `B0_Q01=999` (45 moved to a new "
                "address in Albania, 1 address unknown). `cluster_features."
                "Region` differs on 437 of 449 PSUs strictly because 2002 "
                "serves 36 numeric district codes while 2003 serves 16 "
                "numeric stratum codes (`comparability: changed`, GH #2610), "
                "not because clusters changed; `Rural` is absent in 2003."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": "lsms_library/countries/Albania/2003/Data/w2_hh_all.dta",
            "locator": (
                'Country("Albania").sample() and .cluster_features(); '
                "2003/Data/w2_hh_all.dta (`BHID`, `B0_Q01`, `B0_Q02`, "
                "`B0_Q08`) matched to 2002/Data/weights.dta (`psu`, `hh`); "
                "2003/Documentation/ddi-documentation-english_microdata-87.pdf "
                "PDF p. 3 (quoted in Albania/_/CONTENTS.org)"
            ),
        },
        "2004": {
            "household_continuity": "panel",
            "cluster_id_continuity": "stable",
            "cluster_id_note": (
                "Albania Panel Survey Wave 3 continues the 2002-2003 panel "
                "and keeps the original 2002 PSU in `m0_q01` as `v`: all 448 "
                "non-null `v` in 2004 are a strict subset of 2003's 449 and "
                "2002's 450 PSUs (2 of 2002's 450 PSUs are absent, including "
                "the 1 absent in 2003). "
                "`Country('Albania').sample()` shares 0 `i` across 2003 "
                "(`BHID`) and 2004 (`chid`) because no `panel_ids` crosswalk "
                "is wired yet, but both `2004/Data/w3_hh_basic.dta` "
                "(`m0_w2_hh` -> `BHID`: 1,775 weighted rows) and person-level "
                "linkage (`w2_ind_all.PID` <-> `w3_weights.pid`: 1,863 "
                "weighted pairs) yield the exact same 1,697 linked household "
                "pairs with non-null `v` on both sides, and 1,697 of 1,697 "
                "keep the exact same `v` (0 renumbered; 1,711 of 1,712 "
                "non-null-`v` 2004 households also match 2002 `(psu, hh)` "
                "with 1,711 keeping `v`). The 172 weighted 2004 households "
                "with `v=<NA>` comprise 78 administrative sentinels "
                "`m0_q01` in {995, 999} masked to `<NA>` by GH #323 plus 94 "
                "weighted households without a cover row in `w3_hh_basic.dta`. "
                "`v` denotes the original 2002 design PSU even for movers "
                "(21 cover rows report a different current district). "
                "`cluster_features.Region` differs on all 448 PSUs strictly "
                "because 2003 serves 16 stratum codes while 2004 serves 36 "
                "district names (`comparability: changed`, GH #2610); `Rural` "
                "is absent in both waves."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": "lsms_library/countries/Albania/2004/Data/w3_hh_basic.dta",
            "locator": (
                'Country("Albania").sample() and .cluster_features(); '
                "2004/Data/w3_hh_basic.dta (`chid`, `m0_w2_hh`, `m0_q01`, "
                "`m0_q02`) and 2004/Data/w3_weights.dta (`pid`, `chid`) vs "
                "2003/Data/w2_ind_all.dta (`PID`, `BHID`); "
                "2004/Documentation/ddi-documentation-english_microdata-88.pdf "
                "PDF p. 3 and Albania/_/CONTENTS.org (GH #323, #2471)"
            ),
        },
        "2005": {
            "household_continuity": "independent",
            "cluster_id_continuity": "redefined",
            "cluster_id_note": (
                "The 2005 LSMS is a fresh national draw of 480 PSUs (1-480, "
                "3,840 households), explicitly rejecting reuse of the 2002 "
                "PSUs (`alb05bid.pdf` section 2 p. 8, hypothesis (ii)). Its "
                "serial keyspace 1-480 collides with all 448 non-null PSUs "
                "served in 2004 (subset of 1-450). Direct 2004->2005 "
                "`cluster_features.Region` comparison differs on all 448 PSUs "
                "because 2004 serves 36 district names and 2005 serves 4 "
                "broad strata (`comparability: changed`), and 2004 lacks "
                "`Rural`; anchoring 2004's 448 original-2002 PSUs to 2002's "
                "identical 4-stratum and Urban/Rural fields shows 90 of 448 "
                "overlapping `v` flip `Rural` and 50 of 448 flip broad "
                "stratum despite both draws numbering PSUs in geographic "
                "order (Tirana at 376+). Zero households link across the "
                "boundary (0 shared `i` between `chid` and `psu-hh`). "
                "`redefined`, not `unobservable`: the serial keyspaces "
                "overlap on 448 integers naming unrelated clusters."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": None,
            "locator": (
                'Country("Albania").sample() and .cluster_features(); '
                'Albania/_/CONTENTS.org ("2005 -- LSMS" > "Not a panel wave", '
                "quoting `alb05bid.pdf` section 2 p. 8)"
            ),
            "cluster_id_measurement": {
                "linked_households": 0,
                "not_applicable": ["clusters_renumbered"],
                "note": (
                    "2005 LSMS explicitly chose a brand-new sample of PSUs "
                    "and SSUs (hypothesis (ii), `alb05bid.pdf` p. 8) with no "
                    "panel continuation from 2002-2004 (0 shared `i`, no "
                    "`panel_ids` crosswalk). The 448 overlapping `v` integers "
                    "name unrelated clusters from independent draws (90 flip "
                    "Rural and 50 flip 4-stratum classification against the "
                    "2002 PSU anchor), not a renumbering of linked clusters, "
                    "so `clusters_renumbered` does not apply."
                ),
                "source_type": "derived-from-data",
                "confidence": "high",
                "locator": (
                    'Country("Albania").sample(); Albania/_/CONTENTS.org '
                    '("2005 -- LSMS" > "Not a panel wave")'
                ),
            },
        },
        "2008": {
            "household_continuity": "independent",
            "cluster_id_continuity": "redefined",
            "cluster_id_note": (
                "Both 2005 (480 PSUs, 1-480) and 2008 (450 PSUs, 1-450; no "
                "`cluster_features` table) number PSUs sequentially from 1 in "
                "geographic order (Tirana Urban at 376-480 in 2005 and "
                "376-450 in 2008), so all 450 integers 1-450 overlap and name "
                "unrelated clusters: on `sample()`'s cluster-constant fields, "
                "74 of 450 overlapping `v` flip `Rural` and 22 of 450 flip "
                "the 4-stratum `strata` label (all 74 and 22 within PSUs "
                "1-375). Do NOT measure this boundary by shared `i`: both "
                "waves format `i` as `psu-hh`, producing 3,022 colliding `i` "
                "strings that all 'keep' `v` by construction yet contradict "
                "`Rural` on 493 rows and `strata` on 145 rows -- an "
                "unnamespaced composite-key collision across independent "
                "draws, not linked households. The 2008 DDI carries no "
                "sampling text (`design_tag: not-stated`), and `poverty.sav` "
                "/ `Weight_retro_2008.sav` carry no 2005 panel pointer. "
                "`redefined`, not `unobservable`: the serial keyspaces "
                "overlap on 450 integers naming unrelated clusters."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": None,
            "locator": (
                'Country("Albania").sample(); 2005/Data/identification_cl.dta '
                "and 2008/Data/poverty.sav; Albania/_/CONTENTS.org (\"2008 -- "
                'NO STATEMENT FOUND" and "Sample labels in the two SPSS '
                'waves (GH #1577)")'
            ),
            "cluster_id_measurement": {
                "linked_households": 0,
                "not_applicable": ["clusters_renumbered"],
                "note": (
                    "No household links 2005 to 2008: `2008/Data/poverty.sav` "
                    "and `Weight_retro_2008.sav` carry no 2005 household "
                    "pointer, and `Country('Albania').panel_ids` is absent. "
                    "The 3,022 shared `i` strings in `sample()` are an "
                    "unnamespaced `psu-hh` composite-key collision across two "
                    "independent draws (493 contradict `Rural` and 145 "
                    "contradict `strata`), mirroring Burkina Faso's pre-prefix "
                    "key collisions. The 450 overlapping `v` serials name "
                    "unrelated clusters (74 Rural and 22 stratum flips), so "
                    "`clusters_renumbered` does not apply."
                ),
                "source_type": "derived-from-data",
                "confidence": "high",
                "locator": (
                    'Country("Albania").sample(); 2008/Data/poverty.sav and '
                    "Weight_retro_2008.sav; Albania/_/CONTENTS.org"
                ),
            },
        },
        "2012": {
            "household_continuity": "independent",
            "cluster_id_continuity": "redefined",
            "cluster_id_note": (
                "The 2012 LSMS is a fresh national draw of 834 PSUs (1-834, "
                "6,671 households) from the October 2011 census frame "
                "expanding domains to 12 prefectures x urban/rural (DDI 1970 "
                "p. 4; no `cluster_features` table). Its serial keyspace "
                "1-834 collides with all 450 PSUs (1-450) of 2008: on "
                "`sample()`'s cluster-constant fields across the 450 "
                "overlapping `v`, `Rural` disagrees on 243 (54.0%) and the "
                "4-region `strata` label (Central/Coastal/Mountain/Tirana) "
                "disagrees on 289 (64.2%). Zero households link across the "
                "boundary (0 shared `i` between `psu-hh` and `hhid`; no "
                "`panel_ids` crosswalk). `redefined`, not `unobservable`: "
                "the serial keyspaces overlap on 450 integers naming "
                "unrelated clusters."
            ),
            "source_type": "derived-from-data",
            "confidence": "high",
            "source_file": None,
            "locator": (
                'Country("Albania").sample(); 2012/Documentation/'
                "ddi-documentation-english_microdata-1970.pdf PDF p. 4 "
                '(quoted in Albania/_/CONTENTS.org, "2012 -- NO UNIVERSE '
                'STATEMENT FOUND" > "Domain expansion")'
            ),
            "cluster_id_measurement": {
                "linked_households": 0,
                "not_applicable": ["clusters_renumbered"],
                "note": (
                    "2012 LSMS is an independent 834-PSU draw from the "
                    "October 2011 census frame (DDI 1970 p. 4), with 0 shared "
                    "`i` against 2008 (`psu-hh` vs `hhid`) and no `panel_ids` "
                    "crosswalk. The 450 overlapping `v` integers name "
                    "unrelated clusters (243 Rural flips and 289 four-region "
                    "flips), not a renumbering of linked clusters, so "
                    "`clusters_renumbered` does not apply."
                ),
                "source_type": "derived-from-data",
                "confidence": "high",
                "locator": (
                    'Country("Albania").sample(); 2012/Documentation/'
                    "ddi-documentation-english_microdata-1970.pdf PDF p. 4"
                ),
            },
        },
    },
}


# ---------------------------------------------------------------------------
# Cached single-load helpers (respect performance rule: load once per country)
# ---------------------------------------------------------------------------

@lru_cache(maxsize=8)
def _load_country_tables(
    country: str,
) -> tuple[tuple[str, ...], pd.DataFrame, pd.DataFrame, bool]:
    """Load ``(waves, sample_df, cluster_features_df, has_panel_ids)`` once."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = ll.Country(country)
        waves = tuple(str(w) for w in c.waves)
        sample_df = c.sample().reset_index()
        cf_df = c.cluster_features().reset_index()
        has_panel_ids = getattr(c, "panel_ids", None) is not None
    sample_df["t"] = sample_df["t"].astype(str)
    cf_df["t"] = cf_df["t"].astype(str)
    return waves, sample_df, cf_df, has_panel_ids


def _normalize_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Return a shallow copy with index levels exposed as columns and string ``t``."""
    out = df.reset_index() if any(n is not None for n in df.index.names) else df.copy()
    if "t" in out.columns:
        out["t"] = out["t"].astype(str)
    return out


# ---------------------------------------------------------------------------
# Core empirical wave-boundary audit
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class BoundaryMetrics:
    """Empirical metrics for one consecutive ``(from_wave, to_wave)`` boundary."""

    country: str
    from_wave: str
    to_wave: str
    n_sample_prev: int
    n_sample_curr: int
    n_v_notna_prev: int
    n_v_notna_curr: int
    n_v_na_prev: int
    n_v_na_curr: int
    n_distinct_v_prev: int
    n_distinct_v_curr: int
    n_v_overlap: int
    n_i_overlap: int
    n_i_overlap_both_v: int
    n_i_overlap_same_v: int
    n_i_overlap_diff_v: int
    n_i_overlap_rural_disagree: int
    n_i_overlap_strata_disagree: int
    n_cf_prev: int
    n_cf_curr: int
    n_cf_v_overlap: int
    cf_region_comparability: str | None
    cf_region_both: int
    cf_region_agree: int
    cf_region_disagree: int
    cf_region_folded_agree: int | None
    cf_region_folded_disagree: int | None
    cf_rural_both: int
    cf_rural_agree: int
    cf_rural_disagree: int
    cf_rural_chance_agree: float | None
    sample_rural_ov: int
    sample_rural_agree: int
    sample_rural_disagree: int
    sample_rural_mixed_prev: int
    sample_rural_mixed_curr: int
    sample_strata_ov: int
    sample_strata_agree: int
    sample_strata_disagree: int
    sample_strata_shared_vocab: bool

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def _region_comparability(
    sampling_recs: Mapping[str, Any] | None,
    wave: str,
) -> str | None:
    if not sampling_recs:
        return None
    rec = sampling_recs.get(wave)
    if not rec:
        return None
    geo = rec.get("geography") or {}
    cf_geo = geo.get("cluster_features") or {}
    reg = cf_geo.get("Region") or {}
    val = reg.get("comparability")
    return str(val) if val is not None else None


def _cluster_constant_map(
    df: pd.DataFrame,
    col: str,
) -> tuple[dict[str, str], int]:
    """Map each ``v`` with a single non-NA value of ``col`` to that value.

    Returns ``(v_to_val, n_mixed_clusters)``.
    """
    if col not in df.columns or df.empty:
        return {}, 0
    sub = df.loc[df["v"].notna() & df[col].notna(), ["v", col]].copy()
    if sub.empty:
        return {}, 0
    sub["v"] = sub["v"].astype(str)
    sub[col] = sub[col].astype(str)
    grouped = sub.groupby("v")[col].agg(lambda s: tuple(sorted(set(s))))
    mixed = int((grouped.map(len) > 1).sum())
    single = {k: vals[0] for k, vals in grouped.items() if len(vals) == 1}
    return single, mixed


def audit_wave_boundary(
    country: str,
    from_wave: str,
    to_wave: str,
    sample_df: pd.DataFrame,
    cf_df: pd.DataFrame,
    *,
    sampling_recs: Mapping[str, Any] | None = None,
    region_fold_map: Mapping[str, str] | None = None,
) -> BoundaryMetrics:
    """Measure cluster/household overlap and geographic agreement on one boundary."""
    s = _normalize_frame(sample_df)
    cf = _normalize_frame(cf_df)

    s1 = s.loc[s["t"] == str(from_wave)]
    s2 = s.loc[s["t"] == str(to_wave)]

    v1_series = s1["v"].dropna().astype(str)
    v2_series = s2["v"].dropna().astype(str)
    v1_set = set(v1_series)
    v2_set = set(v2_series)
    v_ov = v1_set & v2_set

    # Household key overlap (note: may reflect composite-key collisions, e.g. Albania 2005->2008)
    cols_keep = [c for c in ("i", "v", "Rural", "strata") if c in s1.columns]
    s1_i = s1[cols_keep].copy()
    s1_i["i"] = s1_i["i"].astype(str)
    cols_keep2 = [c for c in ("i", "v", "Rural", "strata") if c in s2.columns]
    s2_i = s2[cols_keep2].copy()
    s2_i["i"] = s2_i["i"].astype(str)
    m_i = s1_i.merge(s2_i, on="i", suffixes=("_1", "_2"))

    n_i_ov = int(len(m_i))
    both_v = m_i.loc[m_i["v_1"].notna() & m_i["v_2"].notna()]
    n_i_both_v = int(len(both_v))
    n_i_same_v = int((both_v["v_1"].astype(str) == both_v["v_2"].astype(str)).sum())
    n_i_diff_v = n_i_both_v - n_i_same_v

    n_i_rural_dis = 0
    if "Rural_1" in m_i.columns and "Rural_2" in m_i.columns:
        br = m_i.loc[m_i["Rural_1"].notna() & m_i["Rural_2"].notna()]
        n_i_rural_dis = int((br["Rural_1"].astype(str) != br["Rural_2"].astype(str)).sum())
    n_i_strata_dis = 0
    if "strata_1" in m_i.columns and "strata_2" in m_i.columns:
        bs = m_i.loc[m_i["strata_1"].notna() & m_i["strata_2"].notna()]
        n_i_strata_dis = int((bs["strata_1"].astype(str) != bs["strata_2"].astype(str)).sum())

    # cluster_features comparison on overlapping v
    cf1 = cf.loc[cf["t"] == str(from_wave)].copy()
    cf2 = cf.loc[cf["t"] == str(to_wave)].copy()
    if not cf1.empty:
        cf1["v"] = cf1["v"].astype(str)
        cf1 = cf1.set_index("v")
    if not cf2.empty:
        cf2["v"] = cf2["v"].astype(str)
        cf2 = cf2.set_index("v")
    cf_ov = sorted(set(cf1.index) & set(cf2.index))

    reg_both = reg_agree = reg_disagree = 0
    reg_fold_agree: int | None = None
    reg_fold_disagree: int | None = None
    rur_both = rur_agree = rur_disagree = 0
    rur_chance: float | None = None

    if cf_ov:
        c1 = cf1.loc[cf_ov]
        c2 = cf2.loc[cf_ov]
        if "Region" in c1.columns and "Region" in c2.columns:
            both_reg = c1["Region"].notna() & c2["Region"].notna()
            reg_both = int(both_reg.sum())
            if reg_both:
                r1 = c1.loc[both_reg, "Region"].astype(str)
                r2 = c2.loc[both_reg, "Region"].astype(str)
                reg_agree = int((r1 == r2).sum())
                reg_disagree = reg_both - reg_agree
                if region_fold_map:
                    r1_f = r1.replace(dict(region_fold_map))
                    r2_f = r2.replace(dict(region_fold_map))
                    reg_fold_agree = int((r1_f == r2_f).sum())
                    reg_fold_disagree = reg_both - reg_fold_agree
        if "Rural" in c1.columns and "Rural" in c2.columns:
            both_rur = c1["Rural"].notna() & c2["Rural"].notna()
            rur_both = int(both_rur.sum())
            if rur_both:
                ru1 = c1.loc[both_rur, "Rural"].astype(str)
                ru2 = c2.loc[both_rur, "Rural"].astype(str)
                rur_agree = int((ru1 == ru2).sum())
                rur_disagree = rur_both - rur_agree
                p1 = float((ru1 == "Rural").mean())
                p2 = float((ru2 == "Rural").mean())
                rur_chance = round((p1 * p2 + (1.0 - p1) * (1.0 - p2)) * rur_both, 2)

    # sample-level cluster-constant Rural and strata comparison (essential when cluster_features is absent)
    sr1, sr_mix1 = _cluster_constant_map(s1, "Rural")
    sr2, sr_mix2 = _cluster_constant_map(s2, "Rural")
    sr_ov = sorted(set(sr1) & set(sr2))
    sr_agree = sum(1 for k in sr_ov if sr1[k] == sr2[k])
    sr_disagree = len(sr_ov) - sr_agree

    st1, _ = _cluster_constant_map(s1, "strata")
    st2, _ = _cluster_constant_map(s2, "strata")
    st_ov = sorted(set(st1) & set(st2))
    st_agree = sum(1 for k in st_ov if st1[k] == st2[k])
    st_disagree = len(st_ov) - st_agree
    vocab1 = set(st1.values())
    vocab2 = set(st2.values())
    # Shared stratum vocabulary: non-empty identical label sets (e.g. Albania 2005/2008/2012 4 strata)
    st_shared_vocab = bool(vocab1 and vocab1 == vocab2)

    return BoundaryMetrics(
        country=country,
        from_wave=str(from_wave),
        to_wave=str(to_wave),
        n_sample_prev=int(len(s1)),
        n_sample_curr=int(len(s2)),
        n_v_notna_prev=int(len(v1_series)),
        n_v_notna_curr=int(len(v2_series)),
        n_v_na_prev=int(s1["v"].isna().sum()),
        n_v_na_curr=int(s2["v"].isna().sum()),
        n_distinct_v_prev=len(v1_set),
        n_distinct_v_curr=len(v2_set),
        n_v_overlap=len(v_ov),
        n_i_overlap=n_i_ov,
        n_i_overlap_both_v=n_i_both_v,
        n_i_overlap_same_v=n_i_same_v,
        n_i_overlap_diff_v=n_i_diff_v,
        n_i_overlap_rural_disagree=n_i_rural_dis,
        n_i_overlap_strata_disagree=n_i_strata_dis,
        n_cf_prev=int(len(cf1)),
        n_cf_curr=int(len(cf2)),
        n_cf_v_overlap=len(cf_ov),
        cf_region_comparability=_region_comparability(sampling_recs, str(to_wave)),
        cf_region_both=reg_both,
        cf_region_agree=reg_agree,
        cf_region_disagree=reg_disagree,
        cf_region_folded_agree=reg_fold_agree,
        cf_region_folded_disagree=reg_fold_disagree,
        cf_rural_both=rur_both,
        cf_rural_agree=rur_agree,
        cf_rural_disagree=rur_disagree,
        cf_rural_chance_agree=rur_chance,
        sample_rural_ov=len(sr_ov),
        sample_rural_agree=sr_agree,
        sample_rural_disagree=sr_disagree,
        sample_rural_mixed_prev=sr_mix1,
        sample_rural_mixed_curr=sr_mix2,
        sample_strata_ov=len(st_ov),
        sample_strata_agree=st_agree,
        sample_strata_disagree=st_disagree,
        sample_strata_shared_vocab=st_shared_vocab,
    )


def audit_country_boundaries(
    country: str,
    *,
    waves: tuple[str, ...] | list[str] | None = None,
    sample_df: pd.DataFrame | None = None,
    cf_df: pd.DataFrame | None = None,
    sampling_recs: Mapping[str, Any] | None = None,
) -> list[BoundaryMetrics]:
    """Audit every consecutive wave boundary for *country*."""
    if sample_df is None or cf_df is None or waves is None:
        loaded_waves, loaded_s, loaded_cf, _ = _load_country_tables(country)
        waves = loaded_waves if waves is None else tuple(str(w) for w in waves)
        sample_df = loaded_s if sample_df is None else sample_df
        cf_df = loaded_cf if cf_df is None else cf_df
    if sampling_recs is None:
        sampling_recs = _sampling.sampling_records(country)

    fold_map = {"mosul": "NAINAWA"} if country == "Iraq" else None
    results: list[BoundaryMetrics] = []
    w_list = [str(w) for w in waves]
    for w_prev, w_curr in zip(w_list[:-1], w_list[1:]):
        results.append(
            audit_wave_boundary(
                country,
                w_prev,
                w_curr,
                sample_df,
                cf_df,
                sampling_recs=sampling_recs,
                region_fold_map=fold_map,
            )
        )
    return results


# ---------------------------------------------------------------------------
# Albania-specific checks: 1996 undeclared dir + 2002->2003->2004 panel linkage
# ---------------------------------------------------------------------------

def audit_albania_1996_directory_status() -> dict[str, Any]:
    """Inspect ``Albania/1996`` on disk vs declared ``Country('Albania').waves``."""
    alb_root = Path(countries_root()) / "Albania"
    dir_1996 = alb_root / "1996"
    declared_waves = tuple(str(w) for w in ll.Country("Albania").waves)
    disk_wave_dirs = sorted(
        d.name for d in alb_root.iterdir()
        if d.is_dir() and d.name not in {"_", "var"}
    )
    subdirs_1996 = sorted(d.name for d in dir_1996.iterdir() if d.is_dir()) if dir_1996.is_dir() else []
    files_1996 = (
        sorted(str(p.relative_to(dir_1996)) for p in dir_1996.rglob("*") if p.is_file())
        if dir_1996.is_dir()
        else []
    )
    return {
        "dir_exists": dir_1996.is_dir(),
        "declared_in_country_waves": "1996" in declared_waves,
        "declared_waves": list(declared_waves),
        "disk_wave_dirs": disk_wave_dirs,
        "subdirs_1996": subdirs_1996,
        "has_data_dir": (dir_1996 / "Data").is_dir(),
        "has_config_dir": (dir_1996 / "_").is_dir(),
        "files_1996": files_1996,
    }


def _count_strict_renumbered_clusters(v_prev: pd.Series, v_curr: pd.Series) -> int:
    """Count distinct earlier-wave cluster ids with a strict 1-to-1 different later id."""
    pairs = pd.DataFrame({"a": v_prev.astype(str), "b": v_curr.astype(str)}).drop_duplicates()
    a_to_b = pairs.groupby("a")["b"].nunique()
    b_to_a = pairs.groupby("b")["a"].nunique()
    one_to_one = pairs[
        pairs["a"].map(a_to_b).eq(1)
        & pairs["b"].map(b_to_a).eq(1)
        & (pairs["a"] != pairs["b"])
    ]
    return int(len(one_to_one))


@lru_cache(maxsize=1)
def audit_albania_panel_linkage() -> dict[str, Any]:
    """Audit Albania's 2002->2003->2004 panel linkage and 2004->2005 2002-anchor check.

    Uses sanctioned ``get_dataframe`` reads on the L1-cached cover/weight files
    plus the cached ``Country('Albania').sample()`` frame.
    """
    _, s, _, has_panel_ids = _load_country_tables("Albania")
    alb_root = Path(countries_root()) / "Albania"

    s02 = s.loc[s["t"] == "2002"].copy()
    s03 = s.loc[s["t"] == "2003"].copy()
    s04 = s.loc[s["t"] == "2004"].copy()
    s05 = s.loc[s["t"] == "2005"].copy()

    v02 = set(s02["v"].dropna().astype(str))
    v03 = set(s03["v"].dropna().astype(str))
    v04 = set(s04["v"].dropna().astype(str))

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        d02 = get_dataframe(str(alb_root / "2002/Data/weights.dta"))
        d03_ind = get_dataframe(str(alb_root / "2003/Data/w2_ind_all.dta"))
        d03_hh = get_dataframe(str(alb_root / "2003/Data/w2_hh_all.dta"))
        d04_w = get_dataframe(str(alb_root / "2004/Data/w3_weights.dta"))
        d04_b = get_dataframe(str(alb_root / "2004/Data/w3_hh_basic.dta"))

    # 2002 -> 2003 via w2_hh_all (B0_Q01, B0_Q02)
    d02_keys = set(d02["psu"].map(format_id) + "-" + d02["hh"].map(format_id))
    d03_hh = d03_hh[["BHID", "B0_Q01", "B0_Q02", "B0_Q08"]].copy()
    d03_hh["bhid_str"] = d03_hh["BHID"].map(format_id)
    d03_hh["key02"] = d03_hh["B0_Q01"].map(format_id) + "-" + d03_hh["B0_Q02"].map(format_id)

    m03 = s03.merge(d03_hh, left_on="i", right_on="bhid_str", how="left")
    m03_v = m03.loc[m03["v"].notna()]
    m03_na = m03.loc[m03["v"].isna()]
    m03_linked_02 = m03_v.loc[m03_v["key02"].isin(d02_keys)].merge(
        s02[["i", "v"]], left_on="key02", right_on="i", suffixes=("_03", "_02")
    )
    b0_q01_999_count = int((pd.to_numeric(m03_na["B0_Q01"], errors="coerce") == 999).sum())

    # 2003 -> 2004 via w3_hh_basic.m0_w2_hh
    d04_b = d04_b[["chid", "m0_w2_hh", "m0_q01", "m0_q02", "m0_orhh"]].copy()
    d04_b["chid_str"] = d04_b["chid"].map(format_id)
    d04_b["w2_str"] = d04_b["m0_w2_hh"].map(format_id)
    d04_b["key02"] = d04_b["m0_q01"].map(format_id) + "-" + d04_b["m0_q02"].map(format_id)

    m04 = s04.merge(d04_b, left_on="i", right_on="chid_str", how="left")
    m04_03_cover = m04.merge(s03[["i", "v"]], left_on="w2_str", right_on="i", suffixes=("_04", "_03"))
    c_both_v = m04_03_cover.loc[m04_03_cover["v_03"].notna() & m04_03_cover["v_04"].notna()]

    # 2003 -> 2004 via person IDs (w2_ind_all.PID <-> w3_weights.pid)
    p03 = d03_ind[["PID", "BHID", "WT_DES"]].dropna(subset=["PID", "WT_DES"]).copy()
    p03["pid_str"] = p03["PID"].map(format_id)
    p03["bhid_str"] = p03["BHID"].map(format_id)
    p04 = d04_w[["pid", "chid", "wt_des"]].dropna(subset=["pid", "wt_des"]).copy()
    p04["pid_str"] = p04["pid"].map(format_id)
    p04["chid_str"] = p04["chid"].map(format_id)
    pm = p03[["pid_str", "bhid_str"]].merge(p04[["pid_str", "chid_str"]], on="pid_str")
    pid_pairs = pm[["bhid_str", "chid_str"]].drop_duplicates()
    pid_pairs = pid_pairs.merge(
        s03[["i", "v"]].rename(columns={"i": "bhid_str", "v": "v_03"}), on="bhid_str", how="inner"
    ).merge(
        s04[["i", "v"]].rename(columns={"i": "chid_str", "v": "v_04"}), on="chid_str", how="inner"
    )
    p_both_v = pid_pairs.loc[pid_pairs["v_03"].notna() & pid_pairs["v_04"].notna()]

    # 2004 null-v breakdown (78 sentinels {995, 999} + 94 coverless)
    m04_na = m04.loc[m04["v"].isna()]
    m04_na_psu = pd.to_numeric(m04_na["m0_q01"], errors="coerce")
    n_04_sentinel = int(m04_na_psu.isin([995, 999]).sum())
    n_04_coverless = int(m04_na["chid_str"].isna().sum())

    # 2002 -> 2004 direct key check
    m04_v = m04.loc[m04["v"].notna()]
    m04_linked_02 = m04_v.loc[m04_v["key02"].isin(d02_keys)].merge(
        s02[["i", "v"]], left_on="key02", right_on="i", suffixes=("_04", "_02")
    )

    # 2004 -> 2005 via 2002 PSU anchor (since 2004 lacks Rural & strata)
    c02 = s02.dropna(subset=["v"]).drop_duplicates("v").set_index("v")
    c05 = s05.dropna(subset=["v"]).drop_duplicates("v").set_index("v")
    v04_sorted = sorted(v04, key=int)
    anchor_rural_dis = int((c02.loc[v04_sorted, "Rural"] != c05.loc[v04_sorted, "Rural"]).sum())
    anchor_strata_dis = int((c02.loc[v04_sorted, "strata"] != c05.loc[v04_sorted, "strata"]).sum())

    return {
        "country_has_panel_ids": has_panel_ids,
        "missing_from_2002_in_2003": sorted(v02 - v03, key=int),
        "missing_from_2002_in_2004": sorted(v02 - v04, key=int),
        "missing_from_2003_in_2004": sorted(v03 - v04, key=int),
        "boundary_2002_2003": {
            "sample_rows_2003": int(len(s03)),
            "v_notna_2003": int(len(m03_v)),
            "v_na_2003": int(len(m03_na)),
            "v_na_sentinel_999": b0_q01_999_count,
            "linked_households_both_v": int(len(m03_linked_02)),
            "households_same_v": int((m03_linked_02["v_03"] == m03_linked_02["v_02"]).sum()),
            "households_changed_v": int((m03_linked_02["v_03"] != m03_linked_02["v_02"]).sum()),
            "clusters_renumbered": _count_strict_renumbered_clusters(
                m03_linked_02["v_02"], m03_linked_02["v_03"]
            ),
            "unmatched_v_notna_in_2002": int(len(m03_v) - len(m03_linked_02)),
        },
        "boundary_2003_2004": {
            "sample_rows_2004": int(len(s04)),
            "v_notna_2004": int(len(m04_v)),
            "v_na_2004": int(len(m04_na)),
            "v_na_sentinels_995_999": n_04_sentinel,
            "v_na_coverless": n_04_coverless,
            "cover_m0_w2_hh_matched": int(len(m04_03_cover)),
            "cover_both_v": int(len(c_both_v)),
            "cover_same_v": int((c_both_v["v_03"] == c_both_v["v_04"]).sum()),
            "cover_changed_v": int((c_both_v["v_03"] != c_both_v["v_04"]).sum()),
            "cover_clusters_renumbered": _count_strict_renumbered_clusters(
                c_both_v["v_03"], c_both_v["v_04"]
            ),
            "pid_matched_pairs_in_sample": int(len(pid_pairs)),
            "pid_both_v": int(len(p_both_v)),
            "pid_same_v": int((p_both_v["v_03"] == p_both_v["v_04"]).sum()),
            "pid_changed_v": int((p_both_v["v_03"] != p_both_v["v_04"]).sum()),
            "pid_clusters_renumbered": _count_strict_renumbered_clusters(
                p_both_v["v_03"], p_both_v["v_04"]
            ),
            "pid_v03_notna_v04_na": int((pid_pairs["v_03"].notna() & pid_pairs["v_04"].isna()).sum()),
            "pid_v03_na_v04_notna": int((pid_pairs["v_03"].isna() & pid_pairs["v_04"].notna()).sum()),
            "pid_both_v_na": int((pid_pairs["v_03"].isna() & pid_pairs["v_04"].isna()).sum()),
        },
        "direct_2002_2004": {
            "linked_households_both_v": int(len(m04_linked_02)),
            "households_same_v": int((m04_linked_02["v_04"] == m04_linked_02["v_02"]).sum()),
            "households_changed_v": int((m04_linked_02["v_04"] != m04_linked_02["v_02"]).sum()),
            "clusters_renumbered": _count_strict_renumbered_clusters(
                m04_linked_02["v_02"], m04_linked_02["v_04"]
            ),
        },
        "anchor_2004_2005_via_2002": {
            "overlapping_v": len(v04_sorted),
            "rural_disagree": anchor_rural_dis,
            "strata_disagree": anchor_strata_dis,
        },
    }


# ---------------------------------------------------------------------------
# In-memory SamplingRecord + ClusterIdentityWarning validator
# ---------------------------------------------------------------------------

def load_merged_sampling_records(
    country: str,
    *,
    proposed_panels: Mapping[str, Mapping[str, Any]] | None = None,
    base_config: Mapping[str, Any] | None = None,
) -> dict[str, _sampling.SamplingRecord]:
    """Merge *proposed_panels* into *country*'s ``sampling.yml`` in memory and
    validate every wave through ``_SamplingLoader`` and ``SamplingRecord.from_config``.

    Never writes to disk or mutates the shipped ``sampling.yml``.
    """
    if base_config is None:
        path = Path(countries_root()) / country / "_" / "sampling.yml"
        raw_text = path.read_text(encoding="utf-8")
        data = yaml.load(raw_text, Loader=_sampling._SamplingLoader) or {}
    else:
        data = copy.deepcopy(dict(base_config))

    sampling_map = copy.deepcopy(data.get("Sampling") or {})
    panels = (
        PROPOSED_BOUNDARY_PANELS.get(country, {})
        if proposed_panels is None
        else proposed_panels
    )
    for wave, panel_block in panels.items():
        w_key = str(wave)
        entry = dict(sampling_map.get(w_key) or {})
        entry["panel"] = copy.deepcopy(dict(panel_block))
        sampling_map[w_key] = entry

    # Round-trip through YAML + _SamplingLoader to enforce canonical integers and unique keys
    rendered = yaml.safe_dump({"Sampling": sampling_map}, sort_keys=False, allow_unicode=True)
    reloaded = yaml.load(rendered, Loader=_sampling._SamplingLoader) or {}
    blocks = reloaded.get("Sampling") or {}

    return {
        str(wave): _sampling.SamplingRecord.from_config(country, str(wave), block)
        for wave, block in blocks.items()
    }


def simulate_cluster_identity_warning(
    df: pd.DataFrame,
    *,
    country: str,
    table: str,
    waves: list[str] | tuple[str, ...],
    records: Mapping[str, _sampling.SamplingRecord],
) -> dict[str, Any]:
    """Run ``audit_cluster_identity`` and ``check_cluster_identity`` against *records*
    in memory without modifying global ledger state or files on disk.
    """
    w_list = [str(w) for w in waves]
    saved_ledger = copy.deepcopy(_sampling._CLUSTER_LEDGER)
    try:
        _sampling._CLUSTER_LEDGER.clear()
        with patch.object(_sampling, "sampling_records", return_value=dict(records)):
            report = _sampling.audit_cluster_identity(
                df, country=country, table=table, waves=w_list
            )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always", _sampling.ClusterIdentityWarning)
                returned = _sampling.check_cluster_identity(
                    df, country=country, table=table, waves=w_list
                )
        ci_warnings = [
            str(w.message)
            for w in caught
            if issubclass(w.category, _sampling.ClusterIdentityWarning)
        ]
        first_line = ci_warnings[0].splitlines()[0] if ci_warnings else None
        return {
            "country": country,
            "table": table,
            "frame_waves": sorted(set(_sampling._frame_waves(df) or ())),
            "warned": bool(ci_warnings),
            "n_warnings": len(ci_warnings),
            "first_line": first_line,
            "message": ci_warnings[0] if ci_warnings else None,
            "report": report,
            "unchanged_identity": returned is df,
        }
    finally:
        _sampling._CLUSTER_LEDGER.clear()
        _sampling._CLUSTER_LEDGER.update(saved_ledger)


# ---------------------------------------------------------------------------
# GH #1247 Item-2 optional diagnostic candidate screen
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class CollisionCandidate:
    """Result of the GH #1247 Item-2 diagnostic screen on one wave boundary."""

    country: str
    from_wave: str
    to_wave: str
    declared_continuity: str | None
    status: str  # declared | disjoint_v | candidate_collision | clean_screened | unscreened_no_comparable_attribute
    n_v_overlap: int
    n_i_overlap: int
    i_collision_suspected: bool
    rural_source: str | None  # cluster_features | sample | None
    rural_compared: int
    rural_disagree: int
    rural_disagree_share: float | None
    region_comparability: str | None
    region_compared: int
    region_disagree: int
    region_suppressed_by_comparability: bool
    strata_shared_vocab: bool
    strata_compared: int
    strata_disagree: int
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        d = dict(self.__dict__)
        d["reasons"] = list(self.reasons)
        return d


def screen_undeclared_cluster_collisions(
    country: str,
    *,
    waves: tuple[str, ...] | list[str] | None = None,
    sample_df: pd.DataFrame | None = None,
    cf_df: pd.DataFrame | None = None,
    sampling_recs: Mapping[str, Any] | None = None,
    min_disagree_count: int = 5,
    min_disagree_share: float = 0.05,
) -> list[CollisionCandidate]:
    """Prototype GH #1247 Item-2 diagnostic candidate screen for undeclared boundaries.

    Rules (explicitly honoring GH #1247's comparability caveat):
      * Boundaries that already declare ``panel.cluster_id_continuity`` are
        reported as ``status="declared"`` and never re-flagged.
      * Boundaries with ``n_v_overlap == 0`` are ``status="disjoint_v"``.
      * ``cluster_features.Region`` disagreement is used as a trigger **only**
        when ``sampling.yml`` records ``geography.cluster_features.Region.
        comparability == "same-definition"``. When ``comparability`` is
        ``"changed"``, ``"unknown"``, or unrecorded, raw ``Region`` differences
        are suppressed (``region_suppressed_by_comparability=True``) so
        coding/spelling shifts never cause false positives.
      * Comparable binary ``Rural`` (from ``cluster_features.Rural`` when
        available on both sides, else cluster-constant ``sample.Rural``) and
        shared-vocabulary ``sample.strata`` are evaluated against
        ``(min_disagree_count, min_disagree_share)``.
      * When ``n_v_overlap > 0`` but zero comparable geographic attributes exist
        across the boundary (e.g., Albania ``2004 -> 2005``), the screen emits
        ``status="unscreened_no_comparable_attribute"`` rather than silently
        declaring the boundary clean.
    """
    if min_disagree_count < 1:
        raise ValueError("min_disagree_count must be >= 1")
    if not (0.0 <= min_disagree_share <= 1.0):
        raise ValueError("min_disagree_share must lie in [0, 1]")

    if sampling_recs is None:
        sampling_recs = _sampling.sampling_records(country)

    metrics_list = audit_country_boundaries(
        country,
        waves=waves,
        sample_df=sample_df,
        cf_df=cf_df,
        sampling_recs=sampling_recs,
    )

    out: list[CollisionCandidate] = []
    for m in metrics_list:
        rec = sampling_recs.get(m.to_wave) if sampling_recs else None
        declared = (rec.get("panel") or {}).get("cluster_id_continuity") if rec else None

        # Choose Rural source: prefer cluster_features when populated on both sides, else sample
        if m.cf_rural_both > 0:
            rural_src = "cluster_features"
            rural_n = m.cf_rural_both
            rural_dis = m.cf_rural_disagree
        elif m.sample_rural_ov > 0:
            rural_src = "sample"
            rural_n = m.sample_rural_ov
            rural_dis = m.sample_rural_disagree
        else:
            rural_src = None
            rural_n = 0
            rural_dis = 0
        rural_share = (rural_dis / rural_n) if rural_n > 0 else None

        reg_comp = m.cf_region_comparability
        reg_usable = (reg_comp == "same-definition") and (m.cf_region_both > 0)
        reg_suppressed = (m.cf_region_both > 0) and (reg_comp != "same-definition")

        strata_usable = m.sample_strata_shared_vocab and (m.sample_strata_ov > 0)
        i_collision = (m.n_i_overlap > 0) and (
            m.n_i_overlap_rural_disagree > 0 or m.n_i_overlap_strata_disagree > 0
        )

        reasons: list[str] = []
        if declared is not None:
            status = "declared"
            reasons.append(f"panel.cluster_id_continuity={declared}")
        elif m.n_v_overlap == 0:
            status = "disjoint_v"
            reasons.append("zero overlapping v across boundary")
        else:
            screened_any = False
            if rural_n > 0:
                screened_any = True
                if rural_dis >= min_disagree_count and (rural_dis / rural_n) >= min_disagree_share:
                    reasons.append(
                        f"{rural_src}.Rural disagrees on {rural_dis}/{rural_n} "
                        f"({100.0 * rural_dis / rural_n:.1f}%) overlapping v"
                    )
            if reg_usable:
                screened_any = True
                if m.cf_region_disagree >= min_disagree_count and (
                    m.cf_region_disagree / m.cf_region_both
                ) >= min_disagree_share:
                    reasons.append(
                        f"cluster_features.Region (same-definition) disagrees on "
                        f"{m.cf_region_disagree}/{m.cf_region_both} overlapping v"
                    )
            if strata_usable:
                screened_any = True
                if m.sample_strata_disagree >= min_disagree_count and (
                    m.sample_strata_disagree / m.sample_strata_ov
                ) >= min_disagree_share:
                    reasons.append(
                        f"sample.strata (shared vocab) disagrees on "
                        f"{m.sample_strata_disagree}/{m.sample_strata_ov} overlapping v"
                    )
            if i_collision:
                reasons.append(
                    f"sample i overlap ({m.n_i_overlap}) contradicts Rural on "
                    f"{m.n_i_overlap_rural_disagree} and strata on "
                    f"{m.n_i_overlap_strata_disagree} rows (key collision)"
                )

            if reasons:
                status = "candidate_collision"
            elif screened_any:
                status = "clean_screened"
                reasons.append("comparable attributes agree below threshold")
            else:
                status = "unscreened_no_comparable_attribute"
                if reg_suppressed:
                    reasons.append(
                        f"Region comparability={reg_comp!r} suppressed; no comparable Rural/strata"
                    )
                else:
                    reasons.append("no comparable geographic attribute across boundary")

        out.append(
            CollisionCandidate(
                country=m.country,
                from_wave=m.from_wave,
                to_wave=m.to_wave,
                declared_continuity=declared,
                status=status,
                n_v_overlap=m.n_v_overlap,
                n_i_overlap=m.n_i_overlap,
                i_collision_suspected=i_collision,
                rural_source=rural_src,
                rural_compared=rural_n,
                rural_disagree=rural_dis,
                rural_disagree_share=rural_share,
                region_comparability=reg_comp,
                region_compared=m.cf_region_both,
                region_disagree=m.cf_region_disagree,
                region_suppressed_by_comparability=reg_suppressed,
                strata_shared_vocab=m.sample_strata_shared_vocab,
                strata_compared=m.sample_strata_ov,
                strata_disagree=m.sample_strata_disagree,
                reasons=tuple(reasons),
            )
        )
    return out


def render_proposed_panel_yaml(country: str) -> str:
    """Render ready-to-paste YAML for *country*'s proposed ``panel:`` blocks."""
    panels = PROPOSED_BOUNDARY_PANELS[country]
    payload = {wave: {"panel": block} for wave, block in panels.items()}
    return yaml.safe_dump(payload, sort_keys=False, allow_unicode=True, width=92)
