"""Read-only diagnostics for Burkina Faso GH #2130 (imported-rice kg-in-sack)
and GH #2131 (pasta medium-packet bimodal NSU cell & cross-unit sensitivity).

This module is strictly read-only and unimported by every library/country build
path so it moves zero ``Country._table_cache_hash`` or ``Wave._input_hash``
values.  It reuses :mod:`lsms_library.food_audit` and :mod:`lsms_library.ehcvm`
and reads raw files exclusively through sanctioned :func:`get_dataframe` /
:func:`get_categorical_mapping` / :func:`countries_root`.

Row-level outputs can contain household keys (``grappe``, ``menage``) for local
verification; keep row outputs private and publish aggregate summaries only.
"""
from __future__ import annotations

from dataclasses import dataclass
from numbers import Integral, Real
import re
import unicodedata

import numpy as np
import pandas as pd

from . import ehcvm, food_audit, transformations as tr
from .local_tools import get_categorical_mapping, get_dataframe
from .paths import countries_root

# ---------------------------------------------------------------------------
# Constants (GH #2130 & GH #2131)
# ---------------------------------------------------------------------------

COUNTRY = "Burkina_Faso"
WAVE_2018 = "2018-19"
WAVE_2021 = "2021-22"

#: GH #2130: 2021-22 imported long-grain rice product code and sack markings.
RICE_IMPORTED_CODE_2021 = 3
RICE_SACK_KG = {136: 25.0, 138: 50.0}
#: GH #2054: exact Panel s07bq08 missing-code value excluded before pricing/peers.
PANEL_2054_BILL = 9999.0

#: GH #2131: pasta product codes (2021-22 NSU table vs 2018-19 s07b) and packet unit/sizes.
PASTA_CODE_2021 = 20
PASTA_CODE_2018 = 16
PAQUET_UNIT_CODE = 129
SMALL_SIZE_CODE = 1
MEDIUM_SIZE_CODE = 2
LARGE_SIZE_CODE = 3

#: EHCVM annualisation factor used in UEMOA/INSD ``ehcvm_conso`` (``depan``).
EHCVM_WEEKS_PER_YEAR = 365.0 / 7.0

_CONSO_FILES_2021 = {
    "Panel": "2021-22/Data/Panel/ehcvm_conso_bfa2021.dta",
    "Cross_Section": "2021-22/Data/Cross_Section/ehcvm_conso_bfa2021.dta",
}
_CONSO_FILE_2018 = "2018-19/Data/ehcvm_conso_bfa2018.dta"
_COVER_FILE_2018 = "2018-19/Data/s00_me_bfa2018.dta"


def _normalize_stratum_key(label: object) -> str | None:
    """Fold accents, hyphens, case, and Burkina's Mouhoum/Mouhoun typo."""
    if label is None or (not isinstance(label, str) and pd.isna(label)):
        return None
    text = unicodedata.normalize("NFKD", str(label))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = re.sub(r"[^a-z0-9]+", " ", text.lower()).strip()
    if not text:
        return None
    return text.replace("mouhoum", "mouhoun")


# ---------------------------------------------------------------------------
# Part A — GH #2130: Imported rice kilograms-in-sack-count audit
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RiceSackAudit:
    """GH #2130 imported-rice kg-to-sack comparison results (Panel & Cross-Section)."""

    eligible_peers: pd.DataFrame
    comparisons: pd.DataFrame
    summary: dict[str, object]


def screen_rice_kg_in_sack_2021(
    rows: pd.DataFrame,
    *,
    product: int = RICE_IMPORTED_CODE_2021,
    sack_kg_map: dict[int, float] | None = None,
    exclude_panel_2054: bool = True,
    min_peers: int = 3,
    kg_unit: int = food_audit.KG_UNIT_CODE,
    size_free: int = food_audit.SIZE_FREE_CODE,
) -> RiceSackAudit:
    """Compare eligible kg-consumed / sack-bought rice rows against cluster kg peers.

    Reuses the Section 7B screen columns produced by
    :func:`lsms_library.food_audit.screen_last_purchases` (or
    :func:`lsms_library.food_audit.last_purchase_screen`), while:

    1. Applying the GH #2054 Panel exclusion (exact ``s07bq08 == 9999`` on
       ``component == 'Panel'``) before selecting eligible kg peers and sack
       comparisons;
    2. Computing leave-own-household-out same-``(component, vague, grappe)``
       kilogram peer medians for **every** eligible kg-to-sack comparison (both
       ``count_equals_sack_kg`` rows and ordinary sack-count controls), keeping
       Panel and Cross-Section strictly disjoint.

    The input DataFrame is never mutated and no source codes, counts, or bills
    are altered in the served data.
    """
    if isinstance(min_peers, bool) or not isinstance(min_peers, Integral) or min_peers < 1:
        raise ValueError("min_peers must be a positive integer.")
    sack_map = dict(RICE_SACK_KG if sack_kg_map is None else sack_kg_map)
    if not sack_map or any(float(v) <= 1.0 or not np.isfinite(float(v)) for v in sack_map.values()):
        raise ValueError("sack_kg_map values must be finite numbers strictly greater than 1.")

    required = {
        "component", "vague", "grappe", "menage", "s07bq01",
        "s07bq03a", "s07bq03b", "s07bq03c", "s07bq04", "s07bq05",
        "s07bq06", "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08",
    }
    missing = sorted(required - set(rows.columns))
    if missing:
        raise KeyError(f"screen_rice_kg_in_sack_2021 missing required columns: {missing}")

    work = rows.copy()
    for col in ("s07bq01", "s07bq03a", "s07bq03b", "s07bq03c", "s07bq04",
                "s07bq05", "s07bq06", "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08"):
        work[col] = pd.to_numeric(work[col], errors="coerce")

    panel_2054_excluded = 0
    if exclude_panel_2054:
        is_panel_9999 = (
            work["component"].astype("string").eq("Panel").fillna(False)
            & work["s07bq08"].eq(PANEL_2054_BILL).fillna(False)
        )
        panel_2054_excluded = int(is_panel_9999.sum())
        work.loc[is_panel_9999, "s07bq08"] = np.nan

    zero = lambda s: s.fillna(0.0).to_numpy(dtype=float)  # noqa: E731
    if "purchased_remainder" in work.columns:
        remainder = pd.to_numeric(work["purchased_remainder"], errors="coerce").to_numpy(dtype=float)
    else:
        remainder = np.clip(zero(work["s07bq03a"]) - zero(work["s07bq04"]) - zero(work["s07bq05"]), 0.0, None)
    work["purchased_remainder"] = remainder

    if "recent" in work.columns:
        recent = work["recent"].fillna(False).to_numpy(dtype=bool)
    else:
        recent = work["s07bq06"].isin(food_audit.RECENT_PURCHASE_CODES).to_numpy(dtype=bool)
    work["recent"] = recent

    paid = (work["s07bq07a"].gt(0) & work["s07bq08"].gt(0)).fillna(False).to_numpy(dtype=bool)
    work["paid_effective"] = paid
    with np.errstate(divide="ignore", invalid="ignore"):
        work["uv_effective"] = np.where(
            paid,
            work["s07bq08"].to_numpy(dtype=float) / np.where(paid, work["s07bq07a"].to_numpy(dtype=float), 1.0),
            np.nan,
        )

    is_product = work["s07bq01"].eq(product).fillna(False).to_numpy(dtype=bool)
    peers_mask = (
        paid
        & recent
        & is_product
        & work["s07bq07b"].eq(kg_unit).fillna(False).to_numpy(dtype=bool)
        & work["s07bq07c"].eq(size_free).fillna(False).to_numpy(dtype=bool)
    )
    eligible_peers = work.loc[peers_mask].copy()

    sack_codes = list(sack_map)
    comp_mask = (
        paid
        & recent
        & is_product
        & work["s07bq03b"].eq(kg_unit).fillna(False).to_numpy(dtype=bool)
        & work["s07bq03c"].eq(size_free).fillna(False).to_numpy(dtype=bool)
        & (remainder > 0.0)
        & work["s07bq07b"].isin(sack_codes).fillna(False).to_numpy(dtype=bool)
        & work["s07bq07c"].eq(size_free).fillna(False).to_numpy(dtype=bool)
    )
    comparisons = work.loc[comp_mask].copy()

    # Index eligible peers by (component, vague, grappe) for fast exact leave-one-household-out lookup.
    peer_groups: dict[tuple[object, object, object], tuple[np.ndarray, np.ndarray]] = {}
    if len(eligible_peers):
        for key, grp in eligible_peers.groupby(["component", "vague", "grappe"], sort=False, dropna=False):
            peer_groups[key] = (
                grp["menage"].to_numpy(),
                grp["uv_effective"].to_numpy(dtype=float),
            )

    peer_medians = np.full(len(comparisons), np.nan, dtype=float)
    peer_hh_counts = np.zeros(len(comparisons), dtype="int64")
    for pos, (comp, vag, grp, men) in enumerate(
        zip(comparisons["component"], comparisons["vague"], comparisons["grappe"], comparisons["menage"])
    ):
        bucket = peer_groups.get((comp, vag, grp))
        if bucket is None:
            continue
        p_men, p_uv = bucket
        other = p_men != men
        if other.any():
            peer_medians[pos] = float(np.median(p_uv[other]))
            peer_hh_counts[pos] = int(len(np.unique(p_men[other])))

    sack_kg = comparisons["s07bq07b"].map(sack_map).to_numpy(dtype=float)
    count = comparisons["s07bq07a"].to_numpy(dtype=float)
    bill = comparisons["s07bq08"].to_numpy(dtype=float)
    is_eq = np.isclose(count, sack_kg)

    with np.errstate(divide="ignore", invalid="ignore"):
        price_as_sack = bill / (count * sack_kg)
        price_as_kg = bill / count
        ratio_as_sack = price_as_sack / peer_medians
        ratio_as_kg = price_as_kg / peer_medians

    comparisons["sack_kg"] = sack_kg
    comparisons["count_equals_sack_kg"] = is_eq
    comparisons["peer_kg_median"] = peer_medians
    comparisons["peer_households"] = pd.array(peer_hh_counts, dtype="Int64")
    comparisons["price_as_sack"] = price_as_sack
    comparisons["price_as_kg"] = price_as_kg
    comparisons["ratio_as_sack"] = ratio_as_sack
    comparisons["ratio_as_kg"] = ratio_as_kg
    comparisons["within_2x_as_sack"] = pd.Series(ratio_as_sack, index=comparisons.index).between(0.5, 2.0)
    comparisons["within_2x_as_kg"] = pd.Series(ratio_as_kg, index=comparisons.index).between(0.5, 2.0)

    flagged = comparisons.loc[comparisons["count_equals_sack_kg"]]
    other = comparisons.loc[~comparisons["count_equals_sack_kg"]]
    other_ge_min = other.loc[other["peer_households"].ge(min_peers)]

    by_unit: dict[int, dict[str, object]] = {}
    for code in sorted(sack_map):
        sub = flagged.loc[flagged["s07bq07b"].eq(code)]
        sub_ge = sub.loc[sub["peer_households"].ge(min_peers)]
        by_unit[int(code)] = {
            "sack_kg": float(sack_map[code]),
            "n_flagged": int(len(sub)),
            "n_with_min_peers": int(len(sub_ge)),
            "median_ratio_as_sack_all": float(sub["ratio_as_sack"].median()) if len(sub) else np.nan,
            "median_ratio_as_kg_all": float(sub["ratio_as_kg"].median()) if len(sub) else np.nan,
            "median_ratio_as_sack_min_peers": float(sub_ge["ratio_as_sack"].median()) if len(sub_ge) else np.nan,
            "median_ratio_as_kg_min_peers": float(sub_ge["ratio_as_kg"].median()) if len(sub_ge) else np.nan,
        }

    summary: dict[str, object] = {
        "panel_2054_excluded": panel_2054_excluded,
        "eligible_peer_transactions": int(len(eligible_peers)),
        "eligible_peers_by_component": {
            str(k): int(v) for k, v in eligible_peers.groupby("component").size().items()
        },
        "eligible_comparisons": int(len(comparisons)),
        "eligible_comparisons_by_component": {
            str(k): int(v) for k, v in comparisons.groupby("component").size().items()
        },
        "comparisons_with_any_peer": int(comparisons["peer_households"].ge(1).sum()),
        "comparisons_with_min_peers": int(comparisons["peer_households"].ge(min_peers).sum()),
        "n_count_equals_sack_kg": int(len(flagged)),
        "flagged_by_component": {
            str(k): int(v) for k, v in flagged.groupby("component").size().items()
        },
        "flagged_distinct_clusters": int(
            flagged.groupby(["component", "vague", "grappe"], dropna=False).ngroups
        ) if len(flagged) else 0,
        "flagged_valued_876": int(flagged["valued_876"].sum()) if "valued_876" in flagged.columns else 0,
        "flagged_all_ratio_as_sack_lt_0_10": bool(
            len(flagged) and flagged["ratio_as_sack"].lt(0.10).all()
        ),
        "flagged_all_ratio_as_kg_in_0_80_1_25": bool(
            len(flagged) and flagged["ratio_as_kg"].between(0.80, 1.25).all()
        ),
        "flagged_ratio_as_sack_min": float(flagged["ratio_as_sack"].min()) if len(flagged) else np.nan,
        "flagged_ratio_as_sack_max": float(flagged["ratio_as_sack"].max()) if len(flagged) else np.nan,
        "flagged_ratio_as_kg_min": float(flagged["ratio_as_kg"].min()) if len(flagged) else np.nan,
        "flagged_ratio_as_kg_max": float(flagged["ratio_as_kg"].max()) if len(flagged) else np.nan,
        "flagged_by_unit": by_unit,
        "other_with_min_peers": int(len(other_ge_min)),
        "other_min_peers_within_2x_as_sack": int(other_ge_min["within_2x_as_sack"].sum()),
        "other_min_peers_within_2x_as_kg": int(other_ge_min["within_2x_as_kg"].sum()),
        "other_min_peers_median_ratio_as_sack": float(other_ge_min["ratio_as_sack"].median())
        if len(other_ge_min) else np.nan,
        "other_min_peers_median_ratio_as_kg": float(other_ge_min["ratio_as_kg"].median())
        if len(other_ge_min) else np.nan,
        "other_with_any_peer": int(other["peer_households"].ge(1).sum()),
        "other_any_peer_within_2x_as_sack": int(
            other.loc[other["peer_households"].ge(1), "within_2x_as_sack"].sum()
        ),
        "other_any_peer_within_2x_as_kg": int(
            other.loc[other["peer_households"].ge(1), "within_2x_as_kg"].sum()
        ),
    }
    return RiceSackAudit(eligible_peers=eligible_peers, comparisons=comparisons, summary=summary)


def _attach_ehcvm_conso_2021(comparisons: pd.DataFrame, *, product: int = RICE_IMPORTED_CODE_2021) -> pd.DataFrame:
    """Join INSD ``ehcvm_conso`` (``modep == 1``) onto 2021-22 rice comparisons."""
    root = countries_root() / COUNTRY
    conso_pieces = []
    for comp, rel in _CONSO_FILES_2021.items():
        c = get_dataframe(root / rel, convert_categoricals=False, missing_codes=False)
        achat = c.loc[(c["codpr"] == product) & (c["modep"] == 1), ["vague", "grappe", "menage", "depan"]].copy()
        achat = (
            achat.groupby(["vague", "grappe", "menage"], as_index=False)["depan"]
            .agg(conso_achat_rows="size", conso_depan="sum")
        )
        achat["component"] = comp
        conso_pieces.append(achat)
    conso = pd.concat(conso_pieces, ignore_index=True)

    out = comparisons.merge(
        conso,
        on=["component", "vague", "grappe", "menage"],
        how="left",
        validate="many_to_one",
    )
    out["conso_achat_rows"] = out["conso_achat_rows"].fillna(0).astype("int64")
    out["conso_weekly_depan"] = out["conso_depan"] / EHCVM_WEEKS_PER_YEAR
    rem = out["purchased_remainder"].to_numpy(dtype=float)
    wk_sack = rem * out["price_as_sack"].to_numpy(dtype=float)
    wk_kg = rem * out["price_as_kg"].to_numpy(dtype=float)
    wk_peer = rem * out["peer_kg_median"].to_numpy(dtype=float)
    wk_dep = out["conso_weekly_depan"].to_numpy(dtype=float)
    with np.errstate(divide="ignore", invalid="ignore"):
        out["weekly_as_sack"] = wk_sack
        out["weekly_as_kg"] = wk_kg
        out["weekly_as_peer"] = wk_peer
        out["depan_over_sack"] = wk_dep / wk_sack
        out["depan_over_kg"] = wk_dep / wk_kg
        out["depan_over_peer"] = wk_dep / wk_peer
    return out


def audit_burkina_rice_kg_in_sack_2021(
    *,
    include_conso: bool = True,
    min_peers: int = 3,
) -> RiceSackAudit:
    """Run the GH #2130 audit against held Burkina Faso 2021-22 microdata."""
    screen = food_audit.last_purchase_screen(COUNTRY, waves=[WAVE_2021])
    result = screen_rice_kg_in_sack_2021(
        screen.rows,
        exclude_panel_2054=True,
        min_peers=min_peers,
    )
    if not include_conso:
        return result

    comp = _attach_ehcvm_conso_2021(result.comparisons)
    flagged = comp.loc[comp["count_equals_sack_kg"]]
    other_ge = comp.loc[(~comp["count_equals_sack_kg"]) & comp["peer_households"].ge(min_peers)]

    summary = dict(result.summary)
    summary["conso_flagged_matched"] = int(flagged["conso_achat_rows"].gt(0).sum())
    summary["conso_flagged_median_depan_over_kg"] = float(flagged["depan_over_kg"].median()) if len(flagged) else np.nan
    summary["conso_flagged_median_depan_over_peer"] = float(flagged["depan_over_peer"].median()) if len(flagged) else np.nan
    summary["conso_flagged_median_depan_over_sack"] = float(flagged["depan_over_sack"].median()) if len(flagged) else np.nan
    summary["conso_flagged_min_depan_over_sack"] = float(flagged["depan_over_sack"].min()) if len(flagged) else np.nan
    summary["conso_flagged_max_depan_over_sack"] = float(flagged["depan_over_sack"].max()) if len(flagged) else np.nan
    summary["conso_other_min_peers_matched"] = int(other_ge["conso_achat_rows"].gt(0).sum())
    summary["conso_other_min_peers_median_depan_over_sack"] = float(other_ge["depan_over_sack"].median()) if len(other_ge) else np.nan
    summary["conso_other_min_peers_median_depan_over_peer"] = float(other_ge["depan_over_peer"].median()) if len(other_ge) else np.nan
    return RiceSackAudit(eligible_peers=result.eligible_peers, comparisons=comp, summary=summary)


@dataclass(frozen=True)
class SizedUnitAudit:
    """Broader scan across all sized container markings in Burkina 2018-19 & 2021-22."""

    by_unit: pd.DataFrame
    flagged_detail: pd.DataFrame
    container_codebook: dict[str, dict[int, str]]


def audit_burkina_sized_unit_markings(
    waves: tuple[str, ...] = (WAVE_2018, WAVE_2021),
) -> SizedUnitAudit:
    """Screen all printed-measure last-purchase units across Burkina EHCVM waves.

    Reuses :func:`lsms_library.food_audit.last_purchase_screen` and
    :func:`lsms_library.food_audit._stated_measure` to cover every sized
    container marking in ``s07bq07b`` (``Sac (5/25/50/100 Kg)``), while also
    recording Burkina's container unit codebook (noting that ``Bidon`` code
    ``106`` and ``Bouteille`` code ``113`` carry no printed volume in Burkina
    Faso's codebook, and ``259/260/261`` are ``Carton de 5/10/25 paquets``).
    """
    root = countries_root() / COUNTRY
    screen = food_audit.last_purchase_screen(COUNTRY, waves=list(waves))

    label_sources = {
        WAVE_2018: root / "2018-19/Data/s07b_me_bfa2018.dta",
        WAVE_2021: root / "2021-22/Data/Panel/s07b_me_bfa2021.dta",
    }
    codebook: dict[str, dict[int, str]] = {}
    unit_maps: dict[str, dict[int, str]] = {}
    prod_maps: dict[str, dict[int, str]] = {}
    for w in waves:
        cats = get_categorical_mapping(str(label_sources[w]))
        ulab = {int(k): str(v) for k, v in cats.get("s07bq07b", {}).items()}
        plab = {int(k): str(v) for k, v in cats.get("s07bq01", {}).items()}
        unit_maps[w] = ulab
        prod_maps[w] = plab
        codebook[w] = {
            c: lab for c, lab in sorted(ulab.items())
            if any(ch.isdigit() for ch in lab)
            or any(tok in lab.lower() for tok in ("sac", "bidon", "bouteille", "carton"))
        }

    judged = screen.rows.loc[screen.rows["count_equals_marking"].notna()].copy()
    judged["flagged"] = judged["count_equals_marking"].fillna(False).astype(bool)
    judged["unit_code"] = pd.to_numeric(judged["s07bq07b"], errors="coerce").astype("int64")
    judged["product_code"] = pd.to_numeric(judged["s07bq01"], errors="coerce").astype("int64")
    judged["unit_label"] = [
        unit_maps[w].get(int(u), str(int(u)))
        for w, u in zip(judged["t"], judged["unit_code"])
    ]
    judged["product_label"] = [
        prod_maps[w].get(int(p), str(int(p)))
        for w, p in zip(judged["t"], judged["product_code"])
    ]
    judged["pos_rem"] = judged["purchased_remainder"].gt(0)

    by_unit = (
        judged.groupby(
            ["t", "component", "unit_code", "unit_label", "package_dimension", "package_measure"],
            as_index=False,
            dropna=False,
        )
        .agg(
            judged=("flagged", "size"),
            flagged=("flagged", "sum"),
            flagged_with_remainder=("flagged", lambda s: int((s & judged.loc[s.index, "pos_rem"]).sum())),
            flagged_valued_876=("flagged", lambda s: int((s & judged.loc[s.index, "valued_876"]).sum())),
        )
        .sort_values(["t", "component", "unit_code"], ignore_index=True)
    )

    fl = judged.loc[judged["flagged"]].copy()
    if len(fl):
        fl["ratio_as_recorded"] = fl["measure_price_as_recorded"] / fl["peer_measure_price"]
        fl["ratio_as_measure"] = fl["measure_price_if_count_is_measure"] / fl["peer_measure_price"]
        fl["cons_unit_code"] = pd.to_numeric(fl["s07bq03b"], errors="coerce").astype("Int64")
        flagged_detail = (
            fl.groupby(
                ["t", "component", "unit_code", "unit_label", "product_code", "product_label", "cons_unit_code"],
                as_index=False,
                dropna=False,
            )
            .agg(
                rows=("flagged", "size"),
                with_remainder=("pos_rem", "sum"),
                valued_876=("valued_876", "sum"),
                with_any_peer=("peer_households", lambda s: int(s.fillna(0).ge(1).sum())),
                with_3_peers=("peer_households", lambda s: int(s.fillna(0).ge(3).sum())),
                median_ratio_as_recorded=("ratio_as_recorded", "median"),
                median_ratio_as_measure=("ratio_as_measure", "median"),
            )
            .sort_values(["t", "component", "unit_code", "product_code", "cons_unit_code"], ignore_index=True)
        )
    else:
        flagged_detail = pd.DataFrame(
            columns=[
                "t", "component", "unit_code", "unit_label", "product_code", "product_label",
                "cons_unit_code", "rows", "with_remainder", "valued_876",
                "with_any_peer", "with_3_peers", "median_ratio_as_recorded", "median_ratio_as_measure",
            ]
        )
    return SizedUnitAudit(by_unit=by_unit, flagged_detail=flagged_detail, container_codebook=codebook)


# ---------------------------------------------------------------------------
# Part B — GH #2131: Pasta medium packet NSU dispersion & valuation sensitivity
# ---------------------------------------------------------------------------


def screen_nsu_multiscale_cells(
    table: pd.DataFrame,
    *,
    product: str = "codpr",
    unit: str = "uniteID",
    size: str = "tailleID",
    weight: str = "poids_moyen",
    stratum: str | None = "strate",
    year: str | None = None,
    min_scale_ratio: float = 10.0,
    min_iqr_ratio: float = 3.0,
) -> pd.DataFrame:
    """Screen an EHCVM NSU conversion table for multi-scale dispersion & size inversions.

    Wraps :func:`lsms_library.food_audit.unit_weight_spread` without mutating
    ``table``, adding:

    * ``iqr_g`` = ``q75_g - q25_g``
    * ``iqr_over_median`` = ``iqr_g / median_g``
    * ``high_iqr_dispersion`` = ``iqr_over_median >= min_iqr_ratio``
    * ``medium_gt_large_stratum`` = True on medium-size (``size == 2``) cells
      whose ``strata_medium_over_large > 0`` (when ``stratum`` is supplied)
    * ``national_size_inverted`` = ``size_order == 'inverted'``
    * ``flagged_multiscale_or_inversion`` = ``several_scales | high_iqr_dispersion | medium_gt_large_stratum``
    * ``flagged_any_guard`` = ``flagged_multiscale_or_inversion | national_size_inverted``
    """
    if not isinstance(min_iqr_ratio, Real) or not np.isfinite(min_iqr_ratio) or min_iqr_ratio <= 0:
        raise ValueError("min_iqr_ratio must be finite and positive.")

    spread = food_audit.unit_weight_spread(
        table,
        product=product,
        unit=unit,
        size=size,
        weight=weight,
        stratum=stratum,
        year=year,
        min_ratio=min_scale_ratio,
    )
    out = spread.copy()
    out["iqr_g"] = out["q75_g"] - out["q25_g"]
    with np.errstate(divide="ignore", invalid="ignore"):
        out["iqr_over_median"] = out["iqr_g"] / out["median_g"]
    out["high_iqr_dispersion"] = (out["iqr_over_median"] >= float(min_iqr_ratio)).fillna(False)
    is_medium = out.index.get_level_values("size") == MEDIUM_SIZE_CODE
    if "strata_medium_over_large" in out.columns:
        out["medium_gt_large_stratum"] = is_medium & out["strata_medium_over_large"].gt(0).to_numpy(dtype=bool)
    else:
        out["medium_gt_large_stratum"] = False
    out["national_size_inverted"] = out["size_order"].eq("inverted").fillna(False)
    out["flagged_multiscale_or_inversion"] = (
        out["several_scales"].to_numpy(dtype=bool)
        | out["high_iqr_dispersion"].to_numpy(dtype=bool)
        | out["medium_gt_large_stratum"].to_numpy(dtype=bool)
    )
    out["flagged_any_guard"] = (
        out["flagged_multiscale_or_inversion"].to_numpy(dtype=bool)
        | out["national_size_inverted"].to_numpy(dtype=bool)
    )
    return out


@dataclass(frozen=True)
class NsuMultiscaleAudit:
    """Full Burkina Faso NSU multi-scale / size-inversion census and pasta stratum table."""

    cells: pd.DataFrame
    pasta_strata: pd.DataFrame
    summary: dict[str, object]


def audit_burkina_nsu_multiscale(
    *,
    min_scale_ratio: float = 10.0,
    min_iqr_ratio: float = 3.0,
) -> NsuMultiscaleAudit:
    """Audit the full held Burkina Faso 2021-22 NSU table and pasta 26-stratum grid."""
    spec = ehcvm.NSU_TABLES[COUNTRY]
    root = countries_root() / COUNTRY
    nsu_path = root / ehcvm.NSU_TABLE_WAVE / "Data" / spec["table"]
    nsu_num = get_dataframe(nsu_path, convert_categoricals=False, missing_codes=False)
    nsu_lab = get_dataframe(nsu_path, convert_categoricals=True, missing_codes=False)

    cells = screen_nsu_multiscale_cells(
        nsu_num,
        product=spec["product"],
        unit=spec["unit"],
        size=spec["size"],
        weight=spec["weight"],
        stratum="strate",
        min_scale_ratio=min_scale_ratio,
        min_iqr_ratio=min_iqr_ratio,
    )

    # Attach human-readable product/unit/size labels from 2021-22 Section 7B value labels.
    cats_21 = get_categorical_mapping(str(root / "2021-22/Data/Panel/s07b_me_bfa2021.dta"))
    p_lab = {int(k): str(v) for k, v in cats_21.get("s07bq01", {}).items()}
    u_lab = {int(k): str(v) for k, v in cats_21.get("s07bq03b", {}).items()}
    s_lab = {int(k): str(v) for k, v in cats_21.get("s07bq03c", {}).items()}
    cells["product_label"] = [p_lab.get(int(p), str(int(p))) for p in cells.index.get_level_values("product")]
    cells["unit_label"] = [u_lab.get(int(u), str(int(u))) for u in cells.index.get_level_values("unit")]
    cells["size_label"] = [s_lab.get(int(s), str(int(s))) for s in cells.index.get_level_values("size")]

    # Build the 26-stratum table for pasta (product 20, unit 129, sizes 1/2/3).
    p20 = nsu_num.loc[
        (nsu_num[spec["product"]] == PASTA_CODE_2021)
        & (nsu_num[spec["unit"]] == PAQUET_UNIT_CODE)
    ].copy()
    p20["strate_label"] = nsu_lab.loc[p20.index, "strate"].astype("string")
    pasta_strata = (
        p20.pivot_table(
            index=["strate", "strate_label"],
            columns=spec["size"],
            values=spec["weight"],
            aggfunc="median",
        )
        .reset_index()
        .rename(columns={
            SMALL_SIZE_CODE: "small_g",
            MEDIUM_SIZE_CODE: "medium_g",
            LARGE_SIZE_CODE: "large_g",
        })
        .sort_values("strate", ignore_index=True)
    )
    pasta_strata["strate"] = pasta_strata["strate"].astype("int64")
    pasta_strata["medium_gt_1kg"] = pasta_strata["medium_g"] > 1000.0
    pasta_strata["medium_gt_large"] = pasta_strata["medium_g"] > pasta_strata["large_g"]

    pasta_med = cells.loc[(PASTA_CODE_2021, PAQUET_UNIT_CODE, MEDIUM_SIZE_CODE)]
    pasta_small = cells.loc[(PASTA_CODE_2021, PAQUET_UNIT_CODE, SMALL_SIZE_CODE)]
    pasta_large = cells.loc[(PASTA_CODE_2021, PAQUET_UNIT_CODE, LARGE_SIZE_CODE)]

    pu_keys = cells.reset_index().drop_duplicates(["product", "unit"])
    med_cells = cells.xs(MEDIUM_SIZE_CODE, level="size", drop_level=False)
    summary: dict[str, object] = {
        "total_cells": int(len(cells)),
        "several_scales_cells": int(cells["several_scales"].sum()),
        "high_iqr_cells": int(cells["high_iqr_dispersion"].sum()),
        "both_scale_and_iqr_cells": int((cells["several_scales"] & cells["high_iqr_dispersion"]).sum()),
        "medium_cells_total": int(len(med_cells)),
        "medium_cells_with_stratum_gt_large": int(med_cells["medium_gt_large_stratum"].sum()),
        "flagged_multiscale_or_inversion_cells": int(cells["flagged_multiscale_or_inversion"].sum()),
        "flagged_any_guard_cells": int(cells["flagged_any_guard"].sum()),
        "total_product_unit_keys": int(len(pu_keys)),
        "graded_product_unit_keys": int(pu_keys["size_order"].notna().sum()),
        "national_inverted_product_unit_keys": int(pu_keys["size_order"].eq("inverted").sum()),
        "stratum_medium_gt_large_product_unit_keys": int(pu_keys["strata_medium_over_large"].gt(0).sum()),
        "pasta_medium_rows": int(pasta_med["rows"]),
        "pasta_medium_min_g": float(pasta_med["min_g"]),
        "pasta_medium_q25_g": float(pasta_med["q25_g"]),
        "pasta_medium_median_g": float(pasta_med["median_g"]),
        "pasta_medium_q75_g": float(pasta_med["q75_g"]),
        "pasta_medium_max_g": float(pasta_med["max_g"]),
        "pasta_medium_over_1kg": int(pasta_med["over_1kg"]),
        "pasta_medium_scale_ratio": float(pasta_med["scale_ratio"]),
        "pasta_medium_iqr_over_median": float(pasta_med["iqr_over_median"]),
        "pasta_medium_iqr_rank": int(
            (cells["iqr_over_median"] > float(pasta_med["iqr_over_median"])).sum() + 1
        ),
        "pasta_medium_strata_gt_large": int(pasta_med["strata_medium_over_large"]),
        "pasta_small_median_g": float(pasta_small["median_g"]),
        "pasta_large_median_g": float(pasta_large["median_g"]),
    }
    return NsuMultiscaleAudit(cells=cells, pasta_strata=pasta_strata, summary=summary)


@dataclass(frozen=True)
class PastaValuationSensitivity:
    """GH #2131 cross-unit valuation sensitivity for 2018-19 pasta small->medium lines."""

    target_rows: pd.DataFrame
    summary: dict[str, object]


def pasta_cross_unit_valuation_sensitivity(
    s07b_rows: pd.DataFrame,
    cover_strata: pd.DataFrame,
    nsu_table: pd.DataFrame,
    *,
    product_2018: int = PASTA_CODE_2018,
    product_nsu: int = PASTA_CODE_2021,
    unit_code: int = PAQUET_UNIT_CODE,
    small_size: int = SMALL_SIZE_CODE,
    medium_size: int = MEDIUM_SIZE_CODE,
    high_multiple: float = 10.0,
) -> PastaValuationSensitivity:
    """Compute the three hypothetical GH #2131 valuation totals on 2018-19 pasta targets.

    Parameters
    ----------
    s07b_rows : pd.DataFrame
        Section 7B rows (as returned by ``food_audit.screen_last_purchases`` or
        raw numeric Section 7B columns with ``grappe``, ``menage``, ``s07bq01``,
        ``s07bq03a/b/c``, ``s07bq04``, ``s07bq05``, ``s07bq06``, ``s07bq07a/b/c``,
        ``s07bq08``). Not mutated.
    cover_strata : pd.DataFrame
        Household stratum mapping with ``grappe``, ``menage``, and ``stratum_label``
        (e.g. ``'<region> <milieu>'``). Not mutated.
    nsu_table : pd.DataFrame
        NSU weighing table with ``codpr``, ``uniteID``, ``tailleID``, ``poids_moyen``,
        and ``strate_label`` (plus optional ``strate``). Not mutated.
    """
    required_s07b = {
        "grappe", "menage", "s07bq01", "s07bq03a", "s07bq03b", "s07bq03c",
        "s07bq04", "s07bq05", "s07bq06", "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08",
    }
    miss = sorted(required_s07b - set(s07b_rows.columns))
    if miss:
        raise KeyError(f"pasta_cross_unit_valuation_sensitivity missing s07b columns: {miss}")
    for col in ("grappe", "menage", "stratum_label"):
        if col not in cover_strata.columns:
            raise KeyError(f"cover_strata missing required column {col!r}")
    for col in ("codpr", "uniteID", "tailleID", "poids_moyen", "strate_label"):
        if col not in nsu_table.columns:
            raise KeyError(f"nsu_table missing required column {col!r}")

    r = s07b_rows.copy()
    for col in ("s07bq01", "s07bq03a", "s07bq03b", "s07bq03c", "s07bq04",
                "s07bq05", "s07bq06", "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08"):
        r[col] = pd.to_numeric(r[col], errors="coerce")
    zero = lambda s: s.fillna(0.0).to_numpy(dtype=float)  # noqa: E731
    if "purchased_remainder" in r.columns:
        rem = pd.to_numeric(r["purchased_remainder"], errors="coerce").to_numpy(dtype=float)
    else:
        rem = np.clip(zero(r["s07bq03a"]) - zero(r["s07bq04"]) - zero(r["s07bq05"]), 0.0, None)
    r["purchased_remainder"] = rem
    recent = (
        r["recent"].fillna(False).to_numpy(dtype=bool)
        if "recent" in r.columns
        else r["s07bq06"].isin(food_audit.RECENT_PURCHASE_CODES).to_numpy(dtype=bool)
    )
    paid = (r["s07bq07a"].gt(0) & r["s07bq08"].gt(0)).fillna(False).to_numpy(dtype=bool)
    with np.errstate(divide="ignore", invalid="ignore"):
        r["unit_value"] = np.where(
            paid,
            r["s07bq08"].to_numpy(dtype=float) / np.where(paid, r["s07bq07a"].to_numpy(dtype=float), 1.0),
            np.nan,
        )

    is_pasta = r["s07bq01"].eq(product_2018).fillna(False).to_numpy(dtype=bool)
    med_buy = (
        is_pasta & paid & recent
        & r["s07bq07b"].eq(unit_code).fillna(False).to_numpy(dtype=bool)
        & r["s07bq07c"].eq(medium_size).fillna(False).to_numpy(dtype=bool)
    )
    target_mask = (
        med_buy
        & r["s07bq03b"].eq(unit_code).fillna(False).to_numpy(dtype=bool)
        & r["s07bq03c"].eq(small_size).fillna(False).to_numpy(dtype=bool)
        & (rem > 0.0)
    )
    other_med_mask = med_buy & ~target_mask
    small_buy = (
        is_pasta & paid & recent
        & r["s07bq07b"].eq(unit_code).fillna(False).to_numpy(dtype=bool)
        & r["s07bq07c"].eq(small_size).fillna(False).to_numpy(dtype=bool)
    )

    # NSU national & per-stratum weights for (product_nsu, unit_code, small/medium).
    nsu = nsu_table.loc[
        (pd.to_numeric(nsu_table["codpr"], errors="coerce") == product_nsu)
        & (pd.to_numeric(nsu_table["uniteID"], errors="coerce") == unit_code)
    ].copy()
    nsu["tailleID"] = pd.to_numeric(nsu["tailleID"], errors="coerce").astype("int64")
    nsu["poids_moyen"] = pd.to_numeric(nsu["poids_moyen"], errors="coerce").astype(float)
    nsu = nsu.loc[nsu["poids_moyen"].gt(0)].copy()
    nsu["_stratum_key"] = nsu["strate_label"].map(_normalize_stratum_key)

    w_small_nat = float(nsu.loc[nsu["tailleID"].eq(small_size), "poids_moyen"].median())
    w_med_nat = float(nsu.loc[nsu["tailleID"].eq(medium_size), "poids_moyen"].median())

    strata_piv = (
        nsu.pivot_table(index="_stratum_key", columns="tailleID", values="poids_moyen", aggfunc="median")
        .rename(columns={small_size: "w_small_stratum_g", medium_size: "w_medium_stratum_g"})
        .reset_index()
    )
    for col in ("w_small_stratum_g", "w_medium_stratum_g"):
        if col not in strata_piv.columns:
            strata_piv[col] = np.nan

    cov = cover_strata[["grappe", "menage", "stratum_label"]].drop_duplicates(["grappe", "menage"]).copy()
    cov["_stratum_key"] = cov["stratum_label"].map(_normalize_stratum_key)

    small_uv_median = float(r.loc[small_buy, "unit_value"].median()) if small_buy.any() else np.nan
    other_med_uv_median = float(r.loc[other_med_mask, "unit_value"].median()) if other_med_mask.any() else np.nan

    target = r.loc[target_mask].copy().merge(cov, on=["grappe", "menage"], how="left", validate="many_to_one")
    target = target.merge(strata_piv[["_stratum_key", "w_small_stratum_g", "w_medium_stratum_g"]],
                          on="_stratum_key", how="left", validate="many_to_one")
    target["w_small_national_g"] = w_small_nat
    target["w_medium_national_g"] = w_med_nat
    target["val_national_ratio_xof"] = (
        target["purchased_remainder"] * target["unit_value"] * (w_small_nat / w_med_nat)
    )
    target["val_stratum_ratio_xof"] = (
        target["purchased_remainder"]
        * target["unit_value"]
        * (target["w_small_stratum_g"] / target["w_medium_stratum_g"])
    )
    target["val_small_median_xof"] = target["purchased_remainder"] * small_uv_median
    target = target.drop(columns=["_stratum_key"])

    summary: dict[str, object] = {
        "n_medium_recent_paid": int(med_buy.sum()),
        "n_target": int(len(target)),
        "n_other_medium": int(other_med_mask.sum()),
        "target_uv_median_xof": float(target["unit_value"].median()) if len(target) else np.nan,
        "target_uv_min_xof": float(target["unit_value"].min()) if len(target) else np.nan,
        "target_uv_max_xof": float(target["unit_value"].max()) if len(target) else np.nan,
        "other_medium_uv_median_xof": other_med_uv_median,
        "all_target_exceed_multiple": bool(
            len(target)
            and np.isfinite(other_med_uv_median)
            and (target["unit_value"] >= float(high_multiple) * other_med_uv_median).all()
        ),
        "n_small_recent_paid": int(small_buy.sum()),
        "small_uv_median_xof": small_uv_median,
        "w_small_national_g": w_small_nat,
        "w_medium_national_g": w_med_nat,
        "total_remainder_packets": float(target["purchased_remainder"].sum()),
        "total_national_ratio_xof": float(target["val_national_ratio_xof"].sum()),
        "total_stratum_ratio_xof": float(target["val_stratum_ratio_xof"].sum()),
        "total_small_median_xof": float(target["val_small_median_xof"].sum()),
    }
    return PastaValuationSensitivity(target_rows=target, summary=summary)


def audit_burkina_pasta_2018_sensitivity(*, include_conso: bool = True) -> PastaValuationSensitivity:
    """Run the GH #2131 2018-19 pasta valuation sensitivity on held Burkina data."""
    root = countries_root() / COUNTRY
    screen18 = food_audit.last_purchase_screen(COUNTRY, waves=[WAVE_2018])

    s00_num = get_dataframe(root / _COVER_FILE_2018, convert_categoricals=False, missing_codes=False)
    s00_lab = get_dataframe(root / _COVER_FILE_2018, convert_categoricals=True, missing_codes=False)
    cover = pd.DataFrame({
        "grappe": s00_num["grappe"],
        "menage": s00_num["menage"],
        "stratum_label": s00_lab["s00q01"].astype("string") + " " + s00_lab["s00q04"].astype("string"),
    })

    spec = ehcvm.NSU_TABLES[COUNTRY]
    nsu_path = root / ehcvm.NSU_TABLE_WAVE / "Data" / spec["table"]
    nsu_num = get_dataframe(nsu_path, convert_categoricals=False, missing_codes=False)
    nsu_lab = get_dataframe(nsu_path, convert_categoricals=True, missing_codes=False)
    nsu = nsu_num[[spec["product"], spec["unit"], spec["size"], spec["weight"], "strate"]].copy()
    nsu["strate_label"] = nsu_lab["strate"].astype("string")

    result = pasta_cross_unit_valuation_sensitivity(screen18.rows, cover, nsu)
    if not include_conso:
        return result

    conso18 = get_dataframe(root / _CONSO_FILE_2018, convert_categoricals=False, missing_codes=False)
    achat = (
        conso18.loc[(conso18["codpr"] == PASTA_CODE_2018) & (conso18["modep"] == 1),
                    ["grappe", "menage", "depan"]]
        .groupby(["grappe", "menage"], as_index=False)["depan"]
        .agg(conso_achat_rows="size", conso_depan="sum")
    )
    target = result.target_rows.merge(achat, on=["grappe", "menage"], how="left", validate="many_to_one")
    target["conso_achat_rows"] = target["conso_achat_rows"].fillna(0).astype("int64")
    target["conso_weekly_depan_xof"] = target["conso_depan"] / EHCVM_WEEKS_PER_YEAR
    target["conso_implied_xof_per_small_packet"] = (
        target["conso_weekly_depan_xof"] / target["purchased_remainder"]
    )
    summary = dict(result.summary)
    summary["conso_target_matched"] = int(target["conso_achat_rows"].gt(0).sum())
    summary["total_conso_weekly_depan_xof"] = float(target["conso_weekly_depan_xof"].sum())
    return PastaValuationSensitivity(target_rows=target, summary=summary)


def audit_burkina_served_pasta_medium(
    food_acquired_df: pd.DataFrame | None = None,
    *,
    waves: tuple[str, ...] = (WAVE_2018, WAVE_2021),
    item_label: str = "Pâtes alimentaires",
    unit_label: str = "Paquet (Moyen)",
    single_packet_ceiling: float = 1000.0,
    carton_price_floor: float = 2000.0,
) -> pd.DataFrame:
    """Audit how served Burkina ``food_acquired`` / ``food_kg_factors`` uses ``Paquet (Moyen)``.

    Operates on ``Country('Burkina_Faso').food_acquired(waves=list(waves))`` and
    :func:`lsms_library.transformations.food_kg_factors` directly so it never
    pulls ``2014`` into scope.  Quantifies served rows, ``Quantity_kg``,
    ``KgFactorSource``, and the split of priced purchased rows into
    single-packet-priced (``< single_packet_ceiling``), mid-range, and
    carton-priced (``>= carton_price_floor``) subsets.
    """
    if food_acquired_df is None:
        from .country import Country

        fa_df = Country(COUNTRY).food_acquired(waves=list(waves))
    else:
        fa_df = food_acquired_df

    fk_df = tr.food_kg_factors(fa_df)
    records = []
    for wave in waves:
        t_mask = fa_df.index.get_level_values("t") == wave
        j_mask = fa_df.index.get_level_values("j") == item_label
        u_mask = fa_df.index.get_level_values("u") == unit_label
        sub = fa_df.loc[t_mask & j_mask & u_mask].copy()
        fk_sub = fk_df.loc[
            (fk_df.index.get_level_values("t") == wave)
            & (fk_df.index.get_level_values("j") == item_label)
            & (fk_df.index.get_level_values("u") == unit_label)
        ]

        slices = [("all", np.ones(len(sub), dtype=bool))]
        if wave == WAVE_2021 and len(sub):
            is_cs = sub.index.get_level_values("i").astype("string").str.startswith("CS_").to_numpy(dtype=bool)
            slices.extend([("Panel", ~is_cs), ("Cross_Section", is_cs)])

        for comp, mask in slices:
            part = sub.loc[mask]
            s_vals = part.index.get_level_values("s")
            purch = part.loc[s_vals == "purchased"].copy()
            inkind = part.loc[s_vals == "inkind"]
            qty = pd.to_numeric(purch["Quantity"], errors="coerce")
            exp = pd.to_numeric(purch["Expenditure"], errors="coerce")
            with np.errstate(divide="ignore", invalid="ignore"):
                uv = exp / qty.where(qty > 0)
            priced = uv.notna() & np.isfinite(uv) & uv.gt(0)
            single = priced & uv.lt(single_packet_ceiling)
            mid = priced & uv.ge(single_packet_ceiling) & uv.lt(carton_price_floor)
            carton = priced & uv.ge(carton_price_floor)

            fk_part = fk_sub.loc[mask] if len(fk_sub) == len(sub) else fk_sub
            sources = (
                sorted(fk_part["KgFactorSource"].dropna().astype(str).unique().tolist())
                if len(fk_part) else []
            )
            factors = pd.to_numeric(fk_part["kg_per_unit"], errors="coerce").dropna() if len(fk_part) else pd.Series(dtype=float)

            records.append({
                "t": wave,
                "component": comp,
                "total_rows": int(len(part)),
                "purchased_rows": int(len(purch)),
                "inkind_rows": int(len(inkind)),
                "total_quantity": float(pd.to_numeric(part["Quantity"], errors="coerce").sum()),
                "total_quantity_kg": float(pd.to_numeric(part["Quantity_kg"], errors="coerce").sum()),
                "kg_per_unit_served": float(factors.median()) if len(factors) else np.nan,
                "kg_factor_sources": ",".join(sources),
                "priced_purchased_rows": int(priced.sum()),
                "unpriced_purchased_rows": int((~priced).sum()),
                "single_packet_priced_rows": int(single.sum()),
                "mid_range_priced_rows": int(mid.sum()),
                "carton_priced_rows": int(carton.sum()),
                "priced_uv_median_xof": float(uv.loc[priced].median()) if priced.any() else np.nan,
                "priced_uv_max_xof": float(uv.loc[priced].max()) if priced.any() else np.nan,
                "single_packet_expenditure_xof": float(exp.loc[single].sum()),
                "carton_expenditure_xof": float(exp.loc[carton].sum()),
                "carton_quantity_kg": float(pd.to_numeric(purch.loc[carton, "Quantity_kg"], errors="coerce").sum()),
            })
    return pd.DataFrame(records)
