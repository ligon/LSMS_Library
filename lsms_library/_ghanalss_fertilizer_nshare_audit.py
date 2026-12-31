"""Read-only GLSS1/2 Section 9D coverage for #1108.

From a checkout with its GhanaLSS inputs and sample sources available, run
    python -c "from lsms_library._ghanalss_fertilizer_nshare_audit import audit; print(audit()['nitrogen'])"
The current map gives no estimate. See GhanaLSS/_/CONTENTS.org, Section 9D.
"""

from collections import Counter
import warnings

import numpy as np
import pandas as pd

from . import Country, transformations as T
from .local_tools import code_label_map, format_id, get_dataframe, id_walk
from .paths import countries_root

_WAVES = ("1987-88", "1988-89")
_MIN_HOUSEHOLD_WAVES = 30  # Diagnostic disclosure choice, ledger §4.
_FIELDS = set(("CID CLUST HID NH FERTCR FERTNO FERTQNT FERTQNTU FERTAMT "
               "FERTHAR FERTOB FERTOBC").split())


def _check_source(country, inputs):
    """Check the two full crop-specific fertilizer blocks in memory (ledger §2)."""
    root = countries_root() / "GhanaLSS"
    crops = code_label_map("agric_crop", [str(root / "_")])
    units = code_label_map("agric_unit", [str(root / "_")])
    blocks = []
    for wave in _WAVES:
        raw = get_dataframe(root / wave / "Data" / "Y09D1B.DAT")
        fields = _FIELDS | ({"UNIQUEID"} if wave == _WAVES[0] else set())
        if not raw.columns.is_unique or set(raw) != fields:
            raise ValueError("Review the Section 9D fertilizer schema")
        # The builder excludes a missing crop before reducing duplicate lines.
        # A changed key or new duplicate requires a fresh reconciliation.
        kept = raw.loc[raw.FERTCR.map(format_id).notna()]
        blocks.append(pd.DataFrame({
            "t": wave, "i": kept.HID.map(format_id), "v": kept.CLUST.map(format_id),
            "j": kept.FERTCR.map(format_id).map(crops),
            "u": kept.FERTQNTU.map(format_id).map(units),
            "Quantity": kept.FERTQNT, "Cost": kept.FERTAMT,
        }))

    named = pd.concat(blocks, ignore_index=True)
    if named.isna().any().any() or set(named.t) != set(_WAVES):
        raise ValueError("Review missing fertilizer fields or codes")
    key = ["t", "i", "j"]
    expected = id_walk(named.set_index(key), country.updated_ids, state="raw")
    # In particular, the Section 9 Kilogram label is served as Kg.
    expected = country._apply_categorical_mappings(expected).sort_index()
    actual = inputs.xs("Fertilizer", level="input").reset_index().set_index(key).sort_index()
    if (not expected.index.is_unique or not expected.index.equals(actual.index)
            or not expected.eq(actual[expected.columns]).fillna(False).all().all()):
        raise ValueError("Review fertilizer keys, clusters, units, quantities or costs")


def _summary(inputs):
    """Pool both rounds. Release no amounts, named keys, unit tables or scenarios."""
    index = inputs.index.to_frame(index=False)
    if (inputs.empty or inputs.attrs.get("country") != "GhanaLSS"
            or set(inputs) != {"u", "Quantity", "Cost"}
            or set(inputs.index.names) != {"t", "i", "v", "input", "plot_id", "j"}
            or set(index.t) != set(_WAVES)
            or not inputs.index.is_unique or index.isna().any().any()
            or set(index.plot_id) != {"Farm-level"}):
        raise ValueError("Expected both native GhanaLSS input waves with cluster coverage")

    label = inputs.index.get_level_values("input")
    fertilizer = label == "Fertilizer"
    manure = label == "Manure"
    bag = fertilizer & inputs.u.isin(["Mini Bag", "Maxi Bag"])
    # Reuse the input resolver without a volume approximation (ledger §2).
    # This screens availability of a weight, independently of any N share.
    factor = T._kg_factor_series_with_declared(inputs, volume_as_mass=False)
    mass = (fertilizer & inputs.Quantity.gt(0).fillna(False)
            & np.isfinite(factor) & factor.gt(0))
    if factor[bag].notna().any():
        raise ValueError("Review the bag conversion before comparing groups")

    # Require a broad base even for the residual obtainable by subtraction.
    # Check distinct household-wave keys in each partition (ledger §4).
    keys = index[["t", "i"]]
    groups = [bag, mass, fertilizer & ~bag & ~mass, manure, ~(fertilizer | manure)]
    if any(len(keys.loc[np.asarray(mask)].drop_duplicates()) < _MIN_HOUSEHOLD_WAVES
           for mask in groups):
        return {"status": "suppressed"}

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = T.nitrogen_kg(inputs)
    match = result.attrs["nitrogen_input_match"]
    partial = result.attrs["nitrogen_partial_plots"]
    # A changed share map needs new disclosure checks. A real zero can
    # be distinguished from no estimate without releasing anyone's total.
    if not result.empty:
        if len(result) < _MIN_HOUSEHOLD_WAVES:
            return {"status": "suppressed"}
        status = "zero" if result.Nitrogen_kg.eq(0).all() else "available"
        return {"nitrogen": status, "review_required": True}
    if match["matched_rows"]:
        return {"nitrogen": "unavailable", "review_required": True}

    # Do not reveal a small excess by publishing both household-wave counts.
    fertilizer_keys = len(keys.loc[fertilizer].drop_duplicates())
    no_result = partial["households_none"]
    if (no_result < _MIN_HOUSEHOLD_WAVES
            or 0 < abs(no_result - fertilizer_keys) < _MIN_HOUSEHOLD_WAVES):
        return {"status": "suppressed"}
    return {
        "input_lines": len(inputs),
        "fertilizer_lines": int(fertilizer.sum()),
        "fertilizer_household_waves": fertilizer_keys,
        "bag_lines": int(bag.sum()),
        "positive_fertilizer_lines_with_mass_factor": int(mass.sum()),
        "nitrogen": "unavailable",
        "matched_input_lines": match["matched_rows"],
        "unmatched_fertilizer_lines": match["unmatched_labels"].get("Fertilizer", 0),
        "refused_manure_lines": match["refused_organic_labels"].get("Manure", 0),
        "household_waves_with_omissions_and_no_result": no_result,
        "coverage_warnings": sum(issubclass(w.category, T.NutrientCoverageWarning)
                                 for w in caught),
    }


def audit():
    """Check the complete Country table against both source files (ledger §5)."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            country = Country("GhanaLSS")
            inputs = country.plot_inputs(waves=list(_WAVES))
            report = _summary(inputs)
            _check_source(country, inputs)
        except Exception as exc:
            # A reader or panel error can include source values in its text.
            raise RuntimeError(
                f"GhanaLSS audit failed ({type(exc).__name__}). Check Section 9D, "
                "panel and sample inputs for both rounds."
            ) from None
    report["load_warnings"] = dict(Counter(w.category.__name__ for w in caught))
    return report
