"""Price evidence from native crop sales (GH #2775)."""
from decimal import Decimal
from numbers import Real

import numpy as np
import pandas as pd

from ._pooled import country_codes, has_country

SALE_DIAGNOSTICS = ("Sale_gate", "Sale_coverage")


def _malawi(name):
    return str(name).strip().casefold() in {"malawi", "mwi", "mw"}


def sale_audit_frame(rows, country):
    """Give a stand-alone audit the same provider information as a Country read.

    A country axis identifies each provider in a pooled frame. Otherwise
    either the caller or the frame can establish that Malawi supplied it.
    """
    if (not isinstance(rows, pd.DataFrame) or has_country(rows)
            or not _malawi(country) or _malawi(rows.attrs.get("country"))):
        return rows
    scoped = rows.copy(deep=False)
    scoped.attrs["country"] = country
    return scoped


def _amount(column):
    """Keep numeric answers and numeric text. Never convert dates or flags to counts."""
    if column.dtype.kind in "bcmM":
        return np.full(len(column), np.nan)
    if column.dtype.kind not in "iuf":
        # Object columns may mix genuine amounts and non-numeric scalars.
        values = column.astype(object)
        valid = values.map(lambda x: isinstance(x, (Real, Decimal, str))
                           and not isinstance(x, (bool, np.bool_, np.timedelta64)))
        column = values.where(valid)
    return pd.to_numeric(column, errors="coerce").to_numpy(dtype=float, na_value=np.nan)


def _same_amount(supplied, native):
    """Compare finite amounts before rounding either integer to a float."""
    # Python compares an integer with a float exactly. NumPy can round
    # the integer first. The supplier's count and bill are numeric, but
    # the optional native copy may use decimal text, e.g. "0.1".
    if isinstance(supplied, np.generic):
        supplied = supplied.item()
    if isinstance(native, np.generic):
        native = native.item()
    if isinstance(native, str):
        native = Decimal(native)
        if isinstance(supplied, float) and not supplied.is_integer():
            supplied = Decimal(str(supplied))
    return supplied == native


def requires_sale_evidence(rows, *, country=None):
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
        names = [country if country is not None else rows.attrs.get("country", "")]
    required = np.array([_malawi(name) for name in names], dtype=bool)
    if country is not None:
        # A single-country fit projects away any country column and resets
        # the label. It cannot erase Malawi's rule by changing that label.
        original = rows.attrs.get("country")
        if (len(names) != 1 or required[0] != _malawi(country)
                or (isinstance(original, str) and original.strip()
                    and _malawi(original) != _malawi(country))):
            raise ValueError("Use a consistent country for crop sales or a country index")
    for field in SALE_DIAGNOSTICS:
        if field in rows:
            required[codes[rows[field].notna().to_numpy()]] = True
    return required[codes]


def supported_sale_prices(rows, *, required=None, quantity="Quantity_sold", value="Value_sold"):
    """Admit marked sales only with positive, matched amounts and an affirmative gate.

    A fit supplies the provider mask computed before projecting to the
    report rows. A supplier's count and bill can have other names. Their
    amounts must agree with the native columns wherever those are present.
    """
    needs = requires_sale_evidence(rows) if required is None else required
    if not needs.any() or not {*SALE_DIAGNOSTICS, quantity, value} <= set(rows):
        return ~needs

    matched = rows.Sale_gate.eq("yes") & rows.Sale_coverage.eq("complete")
    support = matched.to_numpy(dtype=bool, na_value=False, copy=True)
    for field, native in ((quantity, "Quantity_sold"), (value, "Value_sold")):
        amount = _amount(rows[field])
        support &= np.isfinite(amount) & (amount > 0)
        if field != native and native in rows:
            support &= np.isfinite(_amount(rows[native]))
            pos = np.flatnonzero(needs & support)
            support[pos] = [_same_amount(a, b) for a, b in
                            zip(rows[field].iloc[pos], rows[native].iloc[pos])]
    return ~needs | support
