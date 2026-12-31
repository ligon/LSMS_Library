"""Price evidence from native crop sales (GH #2775)."""
import numpy as np
import pandas as pd

from ._pooled import country_codes, has_country

SALE_DIAGNOSTICS = ("Sale_gate", "Sale_coverage")


def requires_sale_evidence(rows):
    """Return a positional mask for providers that require the sale-coverage rule.

    Malawi (also MW or MWI) needs them even on an old cache or a column slice.
    Other providers opt in by supplying a diagnostic. An empty column from
    the union of a pooled Feature frame imposes no rule on another provider.
    Existing donor, unit and provenance screens still apply independently.
    """
    if has_country(rows):
        codes, names = country_codes(rows, "crop sale evidence")
    else:
        codes = np.zeros(len(rows), dtype=int)
        names = [str(rows.attrs.get("country", ""))]
    required = np.array([name.strip().casefold() in {"malawi", "mwi", "mw"}
                         for name in names], dtype=bool)
    for field in SALE_DIAGNOSTICS:
        if field in rows:
            required[codes[rows[field].notna().to_numpy()]] = True
    return required[codes]


def supported_sale_prices(rows):
    """Admit marked sales only with positive, matched amounts and an affirmative gate."""
    needs = requires_sale_evidence(rows)
    if not needs.any() or not {*SALE_DIAGNOSTICS, "Quantity_sold", "Value_sold"} <= set(rows):
        return ~needs

    matched = rows.Sale_gate.eq("yes") & rows.Sale_coverage.eq("complete")
    support = matched.to_numpy(dtype=bool, na_value=False, copy=True)
    for field in ("Quantity_sold", "Value_sold"):
        amount = pd.to_numeric(rows[field], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        support &= np.isfinite(amount) & (amount > 0)
    return ~needs | support
