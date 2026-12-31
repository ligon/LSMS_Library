"""Read-only empirical collision census and Ruling E3 split audit for GH #1710.

No library module imports this file.

Scope (GH #1710, maintainer ruling E3 of 2026-12-01):
1. Remaining Item 1: Empirical duplicate ``(t, i, j)`` asset-label collision
   census and in-memory ``Preferred`` / ``Aggregate`` split verification for
   ``Togo``, ``Benin``, and ``CotedIvoire`` (EHCVM waves).
2. Remaining Item 2: ISA global-table inheritance collision measurement on
   ``Malawi`` and ``Tanzania`` held data plus static config and vocabulary
   audit of ``Ethiopia`` and ``Nigeria`` against global
   ``categorical_mapping/harmonize_assets.org``.
   Ethiopia and Nigeria were not measured on data.
3. Item 3: Static, corpus-wide evaluation of ``AssetLabelCollisionWarning`` scope
   (``_ASSET_LABEL_COLLISION_COUNTRIES``) and retirement criteria.

The collision counts use the coarse map, ``Original Label -> Aggregate Label`` of
the proposal, which is the map served today.  They therefore still measure the
problem after a country lands its split.
"""
from __future__ import annotations

from collections import defaultdict
import functools
from pathlib import Path
from typing import Any
import warnings

import numpy as np
import pandas as pd
import yaml

from lsms_library import Country
from lsms_library.country import (
    _ASSET_LABEL_COLLISION_COUNTRIES,
    _asset_label_collision_counts,
    _categorical_key_column,
)
from lsms_library.feature import _ADDITIVE_MEASURE_COLUMNS
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root


# Proposed EHCVM country-local harmonize_assets split (Ruling E3).
# Matches the reviewed Mali (PR #1929) and Burkina Faso (PR #1924) exemplars:
# every distinct questionnaire item receives a unique Preferred Label, while
# Aggregate Label preserves the exact prior coarse bucket for opt-in
# `labels='Aggregate'` Value-only summation.
PROPOSED_EHCVM_ASSET_SPLITS: dict[str, tuple[str, str]] = {
    "Antenne parabolique / décodeur": ("Parabolic Antenna / Decoder", "Satellite Dish"),
    "Appareil TV": ("TV", "TV"),
    "Appareil photo": ("Still Camera", "Camera"),
    "Armoires et autres meubles": ("Cupboards and Other Furniture", "Furniture"),
    "Aspirateur": ("Vacuum Cleaner", "Appliances"),
    "Bicyclette": ("Bicycle", "Bicycle"),
    "Bicyclette, vélo de course": ("Bicycle / Racing Bicycle", "Bicycle"),
    "Bonbonne de gaz": ("Gas Cylinder", "Gas Cylinder"),
    "Camescope": ("Camcorder", "Camera"),
    "Caméra Vidéo": ("Video Camera", "Camera"),
    "Chaîne Hi Fi": ("Hi-Fi System", "DVD/CD Player"),
    "Climatiseurs/Splits amovibles": ("Portable Air Conditioner / Split System", "Air Conditioner"),
    "Climatiseurs/splits": ("Air Conditioner / Split System", "Air Conditioner"),
    "Congélateur": ("Freezer", "Freezer"),
    "Cuisinière à gaz ou électrique": ("Gas or Electric Cooker", "Cooker"),
    "Cyclomoteur/Vélomoteur, motocyclette": ("Moped / Motorized Bicycle / Motorcycle", "Motorcycle"),
    "Fer à repasser à charbon": ("Charcoal Iron", "Iron"),
    "Fer à repasser électrique": ("Electric Iron", "Iron"),
    "Four à micro-onde ou électrique": ("Microwave or Electric Oven", "Cooker"),
    "Foyers améliorés": ("Improved Stove", "Cooker"),
    "Fusils de chasse": ("Hunting Guns", "Other"),
    "Groupe électrogène": ("Generator", "Generator"),
    "Guitare": ("Guitar", "Musical Instrument"),
    "Immeuble/Maison": ("Building / House", "House"),
    "Imprimante/Fax": ("Printer / Fax", "Electronics"),
    "Lave-linge, sèche linge": ("Washing Machine / Clothes Dryer", "Washing Machine"),
    "Lit": ("Bed", "Bed"),
    "Magnétoscope/CD/DVD": ("Video Recorder / CD / DVD", "DVD/CD Player"),
    "Matelas simple": ("Simple Mattress", "Mattress"),
    "Mixeur/Presse-fruits non électrique": ("Manual Mixer / Juicer", "Appliances"),
    "Ordinateur": ("Computer", "Computer"),
    "Piano et autre appareil de musique": ("Piano and Other Musical Equipment", "Musical Instrument"),
    "Pirogue et hors-bord (bateaux de plaisance)": ("Canoe and Outboard Boat (Recreational)", "Boat"),
    "Radio simple/Radiocassette": ("Basic Radio / Radio Cassette", "Radio"),
    "Robot de cuisine électrique (Moulinex)": ("Electric Food Processor (Moulinex)", "Appliances"),
    "Réchaud (plaque) à gaz ou électrique": ("Gas or Electric Hotplate", "Cooker"),
    "Réfrigérateur": ("Refrigerator", "Refrigerator"),
    "Salon  (Fauteuils et table basse)": ("Living Room Set (Armchairs and Coffee Table)", "Furniture"),
    "Table à manger  (table + chaises)": ("Dining Table and Chairs", "Furniture"),
    "Tablette": ("Tablet", "Computer"),
    "Tapis": ("Carpet", "Carpet"),
    "Terrain non bâti": ("Land Without Buildings", "Land"),
    "Tondeuse à gazon et autre article de jardinage": ("Lawn Mower and Other Gardening Equipment", "Other"),
    "Téléphone fixe": ("Phone (Landline)", "Phone (Landline)"),
    "Téléphone portable": ("Phone (Mobile)", "Phone (Mobile)"),
    "Ventilateur sur pied": ("Pedestal Fan", "Fan"),
    "Voiture personnelle": ("Personal Car", "Car"),
}

# Semantic coarse merges in global categorical_mapping/harmonize_assets.org
# beyond pure capitalization/spelling/plural variants of one physical item.
GLOBAL_SEMANTIC_COARSE_TARGETS: frozenset[str] = frozenset({
    "Agricultural Tools",
    "Appliances",
    "Bednet",
    "Boat",
    "Car",
    "Carpet",
    "Computer",
    "DVD/CD Player",
    "Electronics",
    "Furniture",
    "Gas Cylinder",
    "House",
    "Jewelry",
    "Land",
    "Musical Instrument",
    "Other",
    "Other Transport",
    "Radio",
    "Satellite Dish",
    "Solar Panel",
    "TV",
    "Truck/Van",
})


def _global_harmonize_assets_path() -> Path:
    return Path(__file__).resolve().parent / "categorical_mapping" / "harmonize_assets.org"


def load_global_harmonize_assets() -> pd.DataFrame:
    """Read the packaged global ``harmonize_assets`` Org table."""
    return df_from_orgfile(_global_harmonize_assets_path(), "harmonize_assets")


def load_country_local_harmonize_assets(country_name: str) -> pd.DataFrame | None:
    """Read a country's local ``harmonize_assets`` Org table, or None if absent."""
    cm_org = countries_root() / country_name / "_" / "categorical_mapping.org"
    if not cm_org.is_file():
        return None
    text = cm_org.read_text(encoding="utf-8")
    if "harmonize_assets" not in text:
        return None
    try:
        return df_from_orgfile(cm_org, "harmonize_assets")
    except KeyError:
        return None


def build_proposed_harmonize_assets_table(country_name: str) -> pd.DataFrame:
    """Construct the proposed Ruling E3 3-column ``harmonize_assets`` table.

    Validates that every existing local ``Original Label`` in ``country_name``
    is covered, that ``Preferred Label`` is strictly injective across all local
    rows, and that ``Aggregate Label`` reproduces the coarse bucket of every row:
    the country's ``Preferred Label`` before its split, its ``Aggregate Label`` after.
    """
    local = load_country_local_harmonize_assets(country_name)
    if local is None:
        raise ValueError(f"{country_name!r} has no local harmonize_assets table")
    key_col = _categorical_key_column(local)
    if key_col is None or "Preferred Label" not in local.columns:
        raise KeyError(f"{country_name!r} local harmonize_assets missing key or Preferred Label")

    rows: list[tuple[str, str, str]] = []
    missing: list[str] = []
    agg_mismatch: list[tuple[str, str, str]] = []
    coarse_col = "Aggregate Label" if "Aggregate Label" in local.columns else "Preferred Label"
    for orig, old_pref in local[[key_col, coarse_col]].itertuples(index=False, name=None):
        if orig not in PROPOSED_EHCVM_ASSET_SPLITS:
            missing.append(str(orig))
            continue
        new_pref, new_agg = PROPOSED_EHCVM_ASSET_SPLITS[orig]
        if new_agg != old_pref:
            agg_mismatch.append((str(orig), str(old_pref), str(new_agg)))
        rows.append((str(orig), new_pref, new_agg))

    if missing:
        raise KeyError(f"{country_name!r} unmapped local labels in proposed split: {missing}")
    if agg_mismatch:
        raise ValueError(f"{country_name!r} Aggregate mismatch vs {coarse_col}: {agg_mismatch}")

    out = pd.DataFrame(rows, columns=["Original Label", "Preferred Label", "Aggregate Label"])
    if not out["Original Label"].is_unique:
        raise ValueError(f"{country_name!r} duplicate Original Label in proposed table")
    if not out["Preferred Label"].is_unique:
        raise ValueError(f"{country_name!r} non-injective Preferred Label in proposed table")
    return out


def merge_with_global_harmonize_assets(local_table: pd.DataFrame) -> pd.DataFrame:
    """Row-union a proposed local table over global ``harmonize_assets.org``."""
    global_tbl = load_global_harmonize_assets()
    key_col = _categorical_key_column(local_table) or "Original Label"
    g_key = _categorical_key_column(global_tbl) or "Original Label"
    local_keys = set(local_table[key_col])
    g_only = global_tbl[~global_tbl[g_key].isin(local_keys)].copy()
    if g_key != key_col:
        g_only = g_only.rename(columns={g_key: key_col})
    for col in local_table.columns:
        if col not in g_only.columns:
            g_only[col] = pd.NA
    return pd.concat([g_only[list(local_table.columns)], local_table], ignore_index=True)


def coarse_mapping(merged_table: pd.DataFrame) -> dict[str, str]:
    """Item -> coarse bucket: ``Aggregate Label``, or ``Preferred Label`` on a global row."""
    key_col = _categorical_key_column(merged_table) or "Original Label"
    bucket = merged_table["Aggregate Label"].where(
        merged_table["Aggregate Label"].notna(), merged_table["Preferred Label"]
    )
    return dict(zip(merged_table[key_col], bucket))


def format_proposed_org_table(country_name: str) -> str:
    """Render the proposed 3-column ``harmonize_assets`` Org table as text."""
    tbl = build_proposed_harmonize_assets_table(country_name)
    cols = ["Original Label", "Preferred Label", "Aggregate Label"]
    widths = [max(len(c), *(len(str(v)) for v in tbl[c])) for c in cols]
    header = "| " + " | ".join(c.ljust(w) for c, w in zip(cols, widths)) + " |"
    rule = "|-" + "-+-".join("-" * w for w in widths) + "-|"
    lines = ["#+name: harmonize_assets", header, rule]
    for row in tbl[cols].itertuples(index=False, name=None):
        lines.append("| " + " | ".join(str(v).ljust(w) for v, w in zip(row, widths)) + " |")
    return "\n".join(lines)


def measure_collisions_on_frame(
    df_raw: pd.DataFrame,
    mapping: dict[str, str],
) -> dict[str, Any]:
    """Measure duplicate ``(t, i, j)`` collisions before and after ``mapping``.

    Operates purely in memory on an already-loaded pre-relabel assets frame
    indexed by a MultiIndex containing ``t``, ``i``, and ``j``. Never returns
    household identifiers.
    """
    if not isinstance(df_raw.index, pd.MultiIndex):
        raise ValueError("df_raw must have a MultiIndex containing ('t', 'i', 'j')")
    required_levels = {"t", "i", "j"}
    if not required_levels.issubset(df_raw.index.names):
        raise ValueError(f"df_raw index missing required levels: {required_levels - set(df_raw.index.names)}")

    df_mapped = df_raw.rename(index=mapping, level="j") if mapping else df_raw.copy()
    j_pos = df_raw.index.names.index("j")
    coll_groups_total, coll_rows_total = _asset_label_collision_counts(
        df_mapped.index,
        df_raw.index.codes[j_pos],
        df_mapped.index.codes[j_pos],
    )

    work = pd.DataFrame({
        "t": df_raw.index.get_level_values("t").astype(str),
        "i": df_raw.index.get_level_values("i").astype(str),
        "j_raw": df_raw.index.get_level_values("j").astype(str),
        "j_srv": df_mapped.index.get_level_values("j").astype(str),
    })
    for col in ("Quantity", "Value", "Age", "Purchase Price"):
        if col in df_raw.columns:
            work[col] = pd.to_numeric(df_raw[col], errors="coerce").to_numpy()

    waves_out: dict[str, dict[str, Any]] = {}
    for wave, gw in work.groupby("t", sort=True):
        raw_vocab = sorted(gw["j_raw"].unique().tolist())
        mapped_items = {x: mapping[x] for x in raw_vocab if x in mapping}
        unmapped_items = [x for x in raw_vocab if x not in mapping]

        raw_dup_rows = int(gw.duplicated(subset=["t", "i", "j_raw"], keep=False).sum())
        raw_excess_rows = int(gw.duplicated(subset=["t", "i", "j_raw"], keep="first").sum())

        srv_dup_mask = gw.duplicated(subset=["t", "i", "j_srv"], keep=False)
        srv_affected_rows = int(srv_dup_mask.sum())
        srv_excess_rows = int(gw.duplicated(subset=["t", "i", "j_srv"], keep="first").sum())
        srv_coll_groups = (
            int(gw.loc[srv_dup_mask].groupby(["t", "i", "j_srv"], sort=False).ngroups)
            if srv_affected_rows
            else 0
        )

        val_total_wave = float(gw["Value"].sum()) if "Value" in gw.columns else 0.0
        qty_total_wave = float(gw["Quantity"].sum()) if "Quantity" in gw.columns else 0.0

        by_bucket: dict[str, dict[str, Any]] = {}
        if srv_affected_rows:
            for (_tt, _ii, jj), grp in gw.loc[srv_dup_mask].groupby(["t", "i", "j_srv"], sort=False):
                raw_set = tuple(sorted(grp["j_raw"].unique().tolist()))
                b = by_bucket.setdefault(
                    str(jj),
                    {
                        "groups": 0,
                        "affected_rows": 0,
                        "excess_rows": 0,
                        "groups_multi_val": 0,
                        "groups_multi_qty": 0,
                        "total_val": 0.0,
                        "first_val": 0.0,
                        "dropped_val": 0.0,
                        "total_qty": 0.0,
                        "first_qty": 0.0,
                        "dropped_qty": 0.0,
                        "pairs": {},
                    },
                )
                b["groups"] += 1
                b["affected_rows"] += int(len(grp))
                b["excess_rows"] += int(len(grp) - 1)
                pkey = " + ".join(raw_set)
                b["pairs"][pkey] = b["pairs"].get(pkey, 0) + 1
                if "Value" in grp.columns:
                    vs = grp["Value"].dropna()
                    if len(vs) > 1:
                        b["groups_multi_val"] += 1
                    if len(vs) > 0:
                        b["total_val"] += float(vs.sum())
                        b["first_val"] += float(vs.iloc[0])
                        b["dropped_val"] += float(vs.iloc[1:].sum())
                if "Quantity" in grp.columns:
                    qs = grp["Quantity"].dropna()
                    if len(qs) > 1:
                        b["groups_multi_qty"] += 1
                    if len(qs) > 0:
                        b["total_qty"] += float(qs.sum())
                        b["first_qty"] += float(qs.iloc[0])
                        b["dropped_qty"] += float(qs.iloc[1:].sum())

        coll_val_wave = sum(b["total_val"] for b in by_bucket.values())
        dropped_val_wave = sum(b["dropped_val"] for b in by_bucket.values())
        coll_qty_wave = sum(b["total_qty"] for b in by_bucket.values())
        dropped_qty_wave = sum(b["dropped_qty"] for b in by_bucket.values())

        waves_out[str(wave)] = {
            "total_rows": int(len(gw)),
            "n_households": int(gw["i"].nunique()),
            "n_raw_items": len(raw_vocab),
            "n_mapped_items": len(mapped_items),
            "n_unmapped_items": len(unmapped_items),
            "mapped_items": mapped_items,
            "unmapped_items": unmapped_items,
            "raw_dup_rows": raw_dup_rows,
            "raw_excess_rows": raw_excess_rows,
            "coll_groups": srv_coll_groups,
            "affected_rows": srv_affected_rows,
            "excess_rows": srv_excess_rows,
            "total_val": val_total_wave,
            "coll_val": coll_val_wave,
            "dropped_val": dropped_val_wave,
            "total_qty": qty_total_wave,
            "coll_qty": coll_qty_wave,
            "dropped_qty": dropped_qty_wave,
            "by_bucket": by_bucket,
        }

    return {
        "total_rows": int(len(df_raw)),
        "raw_is_unique": bool(df_raw.index.is_unique),
        "mapped_is_unique": bool(df_mapped.index.is_unique),
        "collision_groups": int(coll_groups_total),
        "collision_affected_rows": int(coll_rows_total),
        "excess_rows": int(df_mapped.index.duplicated(keep="first").sum()),
        "waves": waves_out,
    }


def simulate_preferred_and_aggregate(
    df_raw: pd.DataFrame,
    proposed_table: pd.DataFrame,
    *,
    current_mapping: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Simulate Ruling E3 ``Preferred`` and opt-in ``Aggregate`` views in memory.

    Checks:
    1. ``Preferred`` relabeling preserves row count, order, and all payload
       columns verbatim while achieving ``index.is_unique == True`` (0 collisions).
    2. ``Aggregate`` relabeling (``Preferred Label -> Aggregate Label``) projects
       only additive columns (``_ADDITIVE_MEASURE_COLUMNS['assets'] == ('Value',)``),
       sums ``Value`` with ``min_count=1`` (preserving real zeros vs all-NA groups),
       and matches grouping the legacy coarse-mapped frame's ``Value`` by the full
       index key.
    """
    key_col = _categorical_key_column(proposed_table) or "Original Label"
    if "Preferred Label" not in proposed_table.columns or "Aggregate Label" not in proposed_table.columns:
        raise KeyError("proposed_table must contain 'Preferred Label' and 'Aggregate Label'")

    pref_map = proposed_table.set_index(key_col)["Preferred Label"].dropna().to_dict()
    agg_pairs = proposed_table[["Preferred Label", "Aggregate Label"]].dropna()
    agg_map: dict[str, str] = {}
    for pref, agg in agg_pairs.itertuples(index=False, name=None):
        if pref in agg_map and agg_map[pref] != agg:
            raise ValueError(f"Conflicting Aggregate Label for Preferred Label {pref!r}")
        agg_map[str(pref)] = str(agg)

    df_pref = df_raw.rename(index=pref_map, level="j")
    pref_census = measure_collisions_on_frame(df_raw, pref_map)

    additive_cols = list(_ADDITIVE_MEASURE_COLUMNS["assets"])
    has_value = "Value" in df_pref.columns
    agg_rows_count = 0
    agg_is_unique = True
    agg_unmatched_count = 0
    agg_value_sum = 0.0
    agg_matches_legacy_value = None
    agg_max_abs_diff = 0.0
    agg_all_na_groups = 0
    agg_zero_groups = 0

    if has_value:
        j_pref = df_pref.index.get_level_values("j")
        seen_pref = set(j_pref.dropna().unique())
        agg_unmatched_count = len(seen_pref - set(agg_map))

        df_agg = df_pref[additive_cols].rename(index=agg_map, level="j")
        df_agg["Value"] = pd.to_numeric(df_agg["Value"], errors="coerce")
        if not df_agg.index.is_unique:
            df_agg = df_agg.groupby(
                level=list(df_agg.index.names), dropna=False, sort=False, observed=True
            ).sum(min_count=1)
        agg_rows_count = int(len(df_agg))
        agg_is_unique = bool(df_agg.index.is_unique)
        agg_value_sum = float(df_agg["Value"].sum())
        agg_all_na_groups = int(df_agg["Value"].isna().sum())
        agg_zero_groups = int((df_agg["Value"] == 0).sum())

        if current_mapping is not None:
            legacy = df_raw[additive_cols].rename(index=current_mapping, level="j")
            legacy["Value"] = pd.to_numeric(legacy["Value"], errors="coerce")
            legacy_grouped = legacy.groupby(
                level=list(legacy.index.names), dropna=False, sort=False, observed=True
            ).sum(min_count=1)
            a_s = df_agg["Value"].sort_index()
            l_s = legacy_grouped["Value"].sort_index()
            same_index = a_s.index.equals(l_s.index)
            same_na = a_s.isna().equals(l_s.isna())
            if same_index and same_na:
                both = a_s.notna()
                diff = (a_s[both] - l_s[both]).abs()
                agg_max_abs_diff = float(diff.max()) if len(diff) else 0.0
                agg_matches_legacy_value = bool(agg_max_abs_diff <= 1e-9)
            else:
                agg_matches_legacy_value = False
                agg_max_abs_diff = float("inf")

    payload_exact = all(
        df_pref[col].reset_index(drop=True).equals(df_raw[col].reset_index(drop=True))
        for col in df_raw.columns
    )

    return {
        "n_rows_input": int(len(df_raw)),
        "n_rows_preferred": int(len(df_pref)),
        "preferred_is_unique": bool(df_pref.index.is_unique),
        "preferred_collision_groups": pref_census["collision_groups"],
        "preferred_excess_rows": pref_census["excess_rows"],
        "payload_exact_preserved": payload_exact,
        "additive_columns": additive_cols,
        "aggregate_rows": agg_rows_count,
        "aggregate_is_unique": agg_is_unique,
        "aggregate_unmatched_labels": agg_unmatched_count,
        "aggregate_value_sum": agg_value_sum,
        "aggregate_all_na_groups": agg_all_na_groups,
        "aggregate_zero_groups": agg_zero_groups,
        "aggregate_matches_legacy_value": agg_matches_legacy_value,
        "aggregate_max_abs_diff": agg_max_abs_diff,
    }


def audit_global_harmonize_assets_table() -> dict[str, Any]:
    """Statically audit ``lsms_library/categorical_mapping/harmonize_assets.org``."""
    tbl = load_global_harmonize_assets()
    by_pref: dict[str, list[str]] = defaultdict(list)
    for orig, pref in tbl[["Original Label", "Preferred Label"]].itertuples(index=False, name=None):
        by_pref[str(pref)].append(str(orig))

    many_to_one = {k: v for k, v in sorted(by_pref.items()) if len(v) > 1}
    semantic_coarse = {
        k: v for k, v in many_to_one.items() if k in GLOBAL_SEMANTIC_COARSE_TARGETS
    }
    spelling_or_case_only = {
        k: v for k, v in many_to_one.items() if k not in GLOBAL_SEMANTIC_COARSE_TARGETS
    }
    return {
        "n_rows": int(len(tbl)),
        "n_distinct_preferred": len(by_pref),
        "has_aggregate_column": ("Aggregate Label" in tbl.columns or "Aggregate" in tbl.columns),
        "n_many_to_one_targets": len(many_to_one),
        "n_semantic_coarse_targets": len(semantic_coarse),
        "n_spelling_or_case_only_targets": len(spelling_or_case_only),
        "semantic_coarse_targets": semantic_coarse,
        "spelling_or_case_only_targets": spelling_or_case_only,
    }


def audit_static_isa_config(country_name: str) -> dict[str, Any]:
    """Statically audit an ISA country's ``assets`` config without reading ``.dta`` files.

    Inspects ``data_scheme.yml``, per-wave ``data_info.yml``, local
    ``categorical_mapping.org``, and inherited global ``harmonize_assets.org``.
    """
    cdir = countries_root() / country_name
    scheme_path = cdir / "_" / "data_scheme.yml"
    if not scheme_path.is_file():
        raise FileNotFoundError(f"Missing data_scheme.yml for {country_name!r}")

    # Parse YAML safely ignoring custom !make tags
    class _Loader(yaml.SafeLoader):
        pass

    _Loader.add_constructor("!make", lambda loader, node: {"_tag": "!make"})
    scheme = yaml.load(scheme_path.read_text(encoding="utf-8"), Loader=_Loader) or {}
    ds = scheme.get("Data Scheme") or {}
    assets_scheme = ds.get("assets")
    declared_cols = (
        [k for k in assets_scheme if k not in ("index", "materialize", "_tag")]
        if isinstance(assets_scheme, dict)
        else []
    )
    declares_value = "Value" in declared_cols

    local_ha = load_country_local_harmonize_assets(country_name)
    global_audit = audit_global_harmonize_assets_table()

    waves_cfg: dict[str, dict[str, Any]] = {}
    for wdir in sorted(cdir.iterdir()):
        di_path = wdir / "_" / "data_info.yml"
        if not wdir.is_dir() or wdir.name == "_" or not di_path.is_file():
            continue
        di = yaml.load(di_path.read_text(encoding="utf-8"), Loader=_Loader) or {}
        ablock = di.get("assets")
        if ablock is None:
            continue
        is_multi_df = isinstance(ablock, dict) and "dfs" in ablock
        j_vars: list[str] = []
        files: list[str] = []
        if is_multi_df:
            for sub in ablock.get("dfs", []):
                sblk = ablock.get(sub) or {}
                j = (sblk.get("idxvars") or {}).get("j")
                if j is not None:
                    j_vars.append(str(j))
                f = sblk.get("file")
                if f is not None:
                    files.append(str(f))
        elif isinstance(ablock, dict):
            j = (ablock.get("idxvars") or {}).get("j")
            if j is not None:
                j_vars.append(str(j))
            f = ablock.get("file")
            if f is not None:
                files.append(str(f))
        waves_cfg[wdir.name] = {
            "is_multi_df": is_multi_df,
            "j_vars": sorted(set(j_vars)),
            "files": files,
        }

    return {
        "country": country_name,
        "declares_assets": assets_scheme is not None,
        "declared_columns": declared_cols,
        "declares_value": declares_value,
        "aggregate_labels_supported_by_schema": declares_value,
        "has_local_harmonize_assets": local_ha is not None,
        "n_local_harmonize_assets_rows": 0 if local_ha is None else int(len(local_ha)),
        "inherits_global_only": local_ha is None,
        "in_warning_scope": country_name in _ASSET_LABEL_COLLISION_COUNTRIES,
        "waves_declaring_assets": waves_cfg,
        "global_semantic_coarse_target_count": global_audit["n_semantic_coarse_targets"],
        "global_semantic_coarse_targets": sorted(global_audit["semantic_coarse_targets"]),
    }


def audit_warning_scope_corpus() -> dict[str, Any]:
    """Audit all countries declaring ``assets`` against ``AssetLabelCollisionWarning``."""
    croot = countries_root()
    rows: list[dict[str, Any]] = []
    for cdir in sorted(croot.iterdir()):
        if not cdir.is_dir():
            continue
        ds_path = cdir / "_" / "data_scheme.yml"
        if not ds_path.is_file():
            continue
        txt = ds_path.read_text(encoding="utf-8")
        if "\n  assets:" not in txt and not txt.startswith("assets:"):
            continue
        cname = cdir.name
        local_ha = load_country_local_harmonize_assets(cname)
        has_local = local_ha is not None
        has_agg = False
        n_local = 0
        local_m2o = 0
        if has_local:
            n_local = int(len(local_ha))
            has_agg = "Aggregate Label" in local_ha.columns or "Aggregate" in local_ha.columns
            key_col = _categorical_key_column(local_ha) or "Original Label"
            by_p = local_ha.groupby("Preferred Label")[key_col].nunique()
            local_m2o = int((by_p > 1).sum())
        rows.append({
            "country": cname,
            "has_local_harmonize_assets": has_local,
            "n_local_rows": n_local,
            "has_aggregate_column": has_agg,
            "local_many_to_one_targets": local_m2o,
            "in_warning_scope": cname in _ASSET_LABEL_COLLISION_COUNTRIES,
        })

    unmonitored_local_m2o = [
        r["country"]
        for r in rows
        if r["has_local_harmonize_assets"] and not r["has_aggregate_column"] and r["local_many_to_one_targets"] > 0 and not r["in_warning_scope"]
    ]
    monitored_all_have_agg = all(
        r["has_aggregate_column"] for r in rows if r["in_warning_scope"]
    )
    global_only_countries = [r["country"] for r in rows if not r["has_local_harmonize_assets"]]
    return {
        "n_assets_countries": len(rows),
        "warning_scope": sorted(_ASSET_LABEL_COLLISION_COUNTRIES),
        "monitored_all_have_aggregate_column": monitored_all_have_agg,
        "unmonitored_local_many_to_one_countries": unmonitored_local_m2o,
        "global_only_countries": global_only_countries,
        "countries": rows,
    }


def counterfactual_casefold_global_check(raw_vocab_by_wave: dict[str, list[str]]) -> dict[str, Any]:
    """Check whether case-folding raw labels against global ``harmonize_assets`` would collide."""
    g_tbl = load_global_harmonize_assets()
    g_lower: dict[str, set[str]] = defaultdict(set)
    for orig, pref in g_tbl[["Original Label", "Preferred Label"]].itertuples(index=False, name=None):
        g_lower[str(orig).strip().lower()].add(str(pref))

    per_wave: dict[str, dict[str, Any]] = {}
    for wave, vocab in sorted(raw_vocab_by_wave.items()):
        by_target: dict[str, list[str]] = defaultdict(list)
        for lbl in vocab:
            targs = g_lower.get(str(lbl).strip().lower())
            if targs:
                for tg in sorted(targs):
                    by_target[tg].append(str(lbl))
        collisions = {tg: sorted(items) for tg, items in sorted(by_target.items()) if len(items) > 1}
        per_wave[wave] = {
            "n_raw_items": len(vocab),
            "n_casefold_hits": sum(len(v) for v in by_target.values()),
            "n_casefold_collision_targets": len(collisions),
            "casefold_collisions": collisions,
        }
    return per_wave


@functools.lru_cache(maxsize=16)
def load_country_assets_pair(
    country_name: str,
    waves: tuple[str, ...] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, str]]:
    """Load ``(df_served, df_raw, current_mapping)`` ONCE per country/waves.

    Calls ``Country(country_name).assets(...)`` once (warming or reading L2
    cache), then reads the exact pre-``harmonize_assets`` frame (post-``id_walk``
    and post-``dropna``) from a separate ``Country`` instance whose in-memory
    ``_categorical_mapping_cache`` excludes ``harmonize_assets``.
    """
    c = Country(country_name)
    orig_cm = dict(c.categorical_mapping)
    ha = orig_cm.get("harmonize_assets")
    key_col = _categorical_key_column(ha) if ha is not None else None
    current_map = (
        ha.set_index(key_col)["Preferred Label"].to_dict()
        if (ha is not None and key_col and "Preferred Label" in ha.columns)
        else {}
    )
    wave_list = list(waves) if waves is not None else None
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        df_served = c.assets(waves=wave_list) if wave_list is not None else c.assets()

    c_raw = Country(country_name)
    c_raw.__dict__["_categorical_mapping_cache"] = {
        k: v for k, v in orig_cm.items() if k != "harmonize_assets"
    }
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        df_raw = c_raw.assets(waves=wave_list) if wave_list is not None else c_raw.assets()

    return df_served, df_raw, current_map


def audit_held_country_assets(
    country_name: str,
    waves: tuple[str, ...] | None = None,
    *,
    simulate_split: bool = False,
) -> dict[str, Any]:
    """Run the full held-data collision census (and optional split simulation)."""
    df_served, df_raw, current_map = load_country_assets_pair(country_name, waves)
    current = measure_collisions_on_frame(df_raw, current_map)

    raw_vocab_by_wave = {
        w: sorted(set(winfo["mapped_items"]) | set(winfo["unmapped_items"]))
        for w, winfo in current["waves"].items()
    }
    result: dict[str, Any] = {
        "country": country_name,
        "waves_requested": list(waves) if waves is not None else None,
        "served_rows": int(len(df_served)),
        "served_is_unique": bool(df_served.index.is_unique),
        "current": current,
        "counterfactual_casefold_global": counterfactual_casefold_global_check(raw_vocab_by_wave),
    }

    if simulate_split:
        prop_local = build_proposed_harmonize_assets_table(country_name)
        prop_merged = merge_with_global_harmonize_assets(prop_local)
        coarse_map = coarse_mapping(prop_merged)
        result["coarse"] = measure_collisions_on_frame(df_raw, coarse_map)
        result["proposed_split"] = simulate_preferred_and_aggregate(
            df_raw,
            prop_merged,
            current_mapping=coarse_map,
        )
        result["proposed_local_row_count"] = int(len(prop_local))

    return result
