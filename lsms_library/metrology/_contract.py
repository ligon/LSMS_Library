"""Version 1 schema and invariants for Metrology (ledger §§3–5)."""
from __future__ import annotations

import hashlib
import math

import numpy as np
import pandas as pd

from .._food_iu import explicit_unit
from ._frames import _canonical, _numeric, _table

SCHEMA = "lsms-metrology/1"
BASE = ["country", "t", "period", "market", "good", "form", "stage", "unit", "currency"]
PRICE_KEY = BASE + ["lot"]
UNIT_KEY = BASE + ["u"]
KEY = {"prices": PRICE_KEY, "conversions": UNIT_KEY}
PRICE = ["price", "price_status", "price_se_log", "price_n", "price_places", "price_periods"]
UNIT = [
    "factor", "factor_status", "factor_se_log", "price_equivalent", "equivalent_se_log",
    "factor_n", "factor_places", "factor_periods", "native_price", "native_status",
    "native_price_se_log", "native_n", "native_places", "native_periods",
    "price_equivalent_cov_log",
]
VALUES = {"prices": PRICE, "conversions": UNIT}
# Optional support counts (issue 2136): the admitted reports in a stated metric
# size in the connected component that identifies the standard price, or the
# package effect. A supplier may omit them. A reader then serves them missing,
# so results saved without them keep their content and fit ID.
OPTIONAL = {"prices": ["price_anchor_n"], "conversions": ["factor_anchor_n"]}
ANCHOR = ["anchor_price", "anchor_price_se_log"]
OUTPUT = {"prices": PRICE + OPTIONAL["prices"],
          "conversions": UNIT + OPTIONAL["conversions"] + ANCHOR}
IDS = ["fit_id", "method", "version"]
MAP = BASE[2:] + ["lot", "u", "evaluation", "group"]
MEASURES = (["table", "role", "source_id", "native_quantity", "native_value",
             "native_unit", "reference_price"] + [c for c in MAP if c != "u"]
            + PRICE[1:] + OPTIONAL["prices"] + OUTPUT["conversions"]
            + ["quantity_as_coded", "physical_quantity", "equivalent_quantity",
               "check_ratio", "check_status"] + IDS)
META = {"method", "version", "evidence_id", "domain", "domain_id", "options", "lot_rule",
        "native_rule", "uncertainty", "validation"}
MISSING = {"unanchored", "unsupported"}
_SOURCE_DTYPES = {
    "str", "string", "object", "bool", "boolean",
    "float16", "float32", "float64", "Float32", "Float64",
    *(f"{prefix}{bits}" for prefix in ("int", "Int", "uint", "UInt")
      for bits in (8, 16, 32, 64)),
}


def label(value):
    return isinstance(value, str) and bool(value) and value.strip() == value


def fields(df, expected):
    if (not isinstance(df, pd.DataFrame) or not df.columns.is_unique
            or set(df) != set(expected)):
        raise ValueError(f"Supply exactly one of each field {list(expected)}")


def _json_option(value):
    if isinstance(value, dict):
        return all(isinstance(k, str) and _json_option(v) for k, v in value.items())
    if isinstance(value, list):
        return all(_json_option(v) for v in value)
    return (value is None or type(value) in (bool, int, str)
            or (type(value) is float and math.isfinite(value)))


def metadata(m):
    if not isinstance(m, dict) or set(m) != META or not isinstance(m["options"], dict):
        raise ValueError(f"Supply manifest fields {sorted(META)} and an options dictionary")
    if not _json_option(m["options"]):
        raise ValueError("Use JSON options with string keys at every level")
    if not all(label(m[key]) for key in META - {"options", "domain"}):
        raise ValueError("Missing manifest label")
    domain = m["domain"]
    if (not isinstance(domain, dict) or not domain
            or not all(label(k) and label(v) for k, v in domain.items())
            or hashlib.sha256(_canonical(domain)).hexdigest() != m["domain_id"]):
        raise ValueError("Target definitions do not match domain_id")
    if m["lot_rule"] not in {"exact", "constant"} or m["native_rule"] not in {"one", "constant"}:
        raise ValueError("Unknown reference or native lot rule")


def _index_ok(index):
    # Integer level names can shadow positional arguments to get_level_values.
    missing = (any((codes < 0).any() for codes in index.codes)
               if isinstance(index, pd.MultiIndex) else index.hasnans)
    return index.is_unique and "fit_id" not in index.names and not missing


def definitions(units):
    """Resolve the distinct stated sizes, even without a matching price cell."""
    return {u: size for u in units.dropna().unique() if (size := explicit_unit(u))}


def targets(df, key, *, catalog=False):
    fields(df, key)
    if not catalog and not _index_ok(df.index):
        raise ValueError("Request IDs must be nonmissing and unique, with fit_id reserved")
    if catalog and (df.isna().any().any() or df.duplicated(key).any()):
        raise ValueError("Catalogue keys must be complete and unique")
    for col in key:
        if col == "lot":
            lots = _numeric(df.lot, "lot").dropna()
            if not (np.isfinite(lots) & (lots > 0)).all():
                raise ValueError("A lot must be positive and finite")
        elif not all(label(v) for v in df[col].dropna()):
            raise ValueError(f"Invalid label in {col}")
    if not df.unit.dropna().isin(["kg", "L"]).all():
        raise ValueError("Unknown standard unit")
    if "u" in key:
        for u, standard in df[["u", "unit"]].dropna().drop_duplicates().itertuples(
                index=False, name=None):
            size = explicit_unit(u)
            if size and size[0] != standard:
                raise ValueError("Incompatible dimensions")


def _extent(value, seen):
    # Results reuse immutable tuples. Validate the contents once per
    # reference table. Keep the tuple alive while its identity is a key.
    if type(value) is tuple and id(value) in seen:
        return value
    if (not isinstance(value, (tuple, list)) or not all(label(v) for v in value)
            or len(set(value)) != len(value)):
        raise ValueError("Support must list distinct place or period IDs")
    value = tuple(value)
    seen[id(value)] = value
    return value


def _supported(df, col, supported, se):
    if not df[col].notna().equals(supported.astype(bool)):
        raise ValueError(f"{col} and its status disagree")
    if (df[col].dropna() <= 0).any() or (df[se].dropna() < 0).any():
        raise ValueError(f"Invalid level or log standard error for {col}")
    if (df[se].notna() & ~supported).any():
        raise ValueError(f"Standard error without {col}")


def _scope(df, prefix, need):
    count = df[prefix + "_n"]
    status = df[prefix + "_status"]
    defined = status.eq("exact")
    if (count.isna() != defined).any():
        raise ValueError(f"Only exact definitions omit the {prefix} count")
    if (status.isin(["quoted", "weighed"]) & count.lt(1)).any():
        raise ValueError(f"A quote or weighing needs a positive {prefix} count")
    for suffix in ("_places", "_periods"):
        empty = df[prefix + suffix].map(len).eq(0)
        if (defined & ~empty).any() or ((need | count.gt(0)) & empty).any():
            raise ValueError(f"Inconsistent {prefix} support")


def _anchors(df, col, status, *, positive, zero, absent=()):
    """An anchor count describes the component behind each reported status."""
    count = df[col]
    if (count.notna() & status.isin(absent)).any():
        raise ValueError(f"Definitions omit {col}")
    # A supplied column counts every estimate. Omit the column, not a cell.
    if (count.isna() & status.isin(list(positive) + list(zero))).any():
        raise ValueError(f"Supply {col} for every estimate, or omit the column")
    if (count.lt(1).fillna(False) & status.isin(positive)).any():
        raise ValueError(f"An anchored estimate needs a positive {col}")
    if (count.gt(0).fillna(False) & status.isin(zero)).any():
        raise ValueError(f"Without an anchored estimate {col} is zero")


def with_optional(df, name):
    """Serve each optional support count, missing where a supplier omitted it."""
    for col in OPTIONAL[name]:
        if col not in df:
            df[col] = pd.Series(pd.NA, index=df.index, dtype="Int64")
    return df


def reference(df, name, manifest):
    """Normalize value dtypes, retaining null numbers even on wholly unsupported cells."""
    key, values = KEY[name], VALUES[name]
    # Keep an optional count only where supplied: the stored content, and
    # with it the fit ID of a result saved before the count existed, stays put.
    values = values + [c for c in OPTIONAL[name] if isinstance(df, pd.DataFrame) and c in df]
    fields(df, key + values)
    df = df[key + values].reset_index(drop=True).copy()
    if name == "prices":
        # Canonicalize before uniqueness tests and the content hash. JSON
        # readers may promote mixed integer and fractional lots to floats.
        df["lot"] = _numeric(df.lot, "lot")
    targets(df[key], key, catalog=True)
    seen = {}
    for c in values:
        if c.endswith(("_places", "_periods")):
            df[c] = df[c].map(lambda value: _extent(value, seen))
        elif c.endswith("_status"):
            if df[c].isna().any():
                raise ValueError(f"Missing {c}")
        elif c.endswith("_n"):
            df[c] = _numeric(df[c], c, count=True)
        else:
            v = _numeric(df[c], c)
            if np.isinf(v).any():
                raise ValueError(f"Nonfinite {c}")
            df[c] = v
    if name == "prices":
        if manifest["lot_rule"] == "constant" and not df.lot.eq(1).all():
            raise ValueError("Constant price schedules have a single reference lot of one")
        if not set(df.price_status) <= MISSING | {"estimated", "quoted"}:
            raise ValueError("Unknown price status")
        known = ~df.price_status.isin(MISSING)
        _supported(df, "price", known, "price_se_log")
        _scope(df, "price", known)
        if "price_anchor_n" in df:
            _anchors(df, "price_anchor_n", df.price_status,
                     positive=["estimated"], zero=list(MISSING))
    else:
        if not set(df.factor_status) <= MISSING | {"exact", "weighed", "price_equivalent_only"}:
            raise ValueError("Unknown factor status")
        if not set(df.native_status) <= {"estimated", "quoted", "unsupported"}:
            raise ValueError("Unknown native price status")
        exact = df.factor_status.eq("exact")
        measured = df.factor_status.eq("weighed")
        equiv = df.factor_status.eq("price_equivalent_only")
        native = df.native_status.ne("unsupported")
        _supported(df, "factor", exact | measured, "factor_se_log")
        _supported(df, "price_equivalent", equiv, "equivalent_se_log")
        _supported(df, "native_price", native, "native_price_se_log")
        _scope(df, "factor", measured | equiv)
        _scope(df, "native", native)
        if (df.price_equivalent_cov_log.notna() & ~(equiv & native)).any():
            raise ValueError("Covariance needs the joint estimates")
        if "factor_anchor_n" in df:
            _anchors(df, "factor_anchor_n", df.factor_status, positive=["price_equivalent_only"],
                     zero=list(MISSING), absent=["exact"])
        if (df.u.isin(definitions(df.u)) & ~exact).any():
            raise ValueError("Defined units require exact factors")
        for row in df[exact].itertuples():
            # A producer can also supply an explicitly sized report label.
            # The recorded magnitude, its dimension and its scale must agree.
            if (explicit_unit(row.u) != (row.unit, row.factor)
                    or row.factor_se_log != 0):
                raise ValueError("Wrong conversion for a defined unit")
    return df


def check_metric(previous, value, error):
    """Check successive log prices per standard unit, retaining any known error."""
    if previous is not None:
        old, old_error = previous
        if not math.isclose(old, value, rel_tol=0, abs_tol=1e-8):
            raise ValueError("Inconsistent prices for the same metric lot")
        if pd.notna(old_error) and pd.notna(error) and not math.isclose(
                old_error, error, rel_tol=1e-8, abs_tol=1e-12):
            raise ValueError("Inconsistent log standard errors for the same metric lot")
        if pd.isna(error):
            error = old_error
    return value, error


def metric_overlap(manifest, prices, conversions):
    """Exact codes describe the same offers at overlapping transaction sizes."""
    # With quantity discounts a quoted g and a quoted kg can differ per kg.
    # A constant native schedule, however, covers every positive count of g.
    flat = manifest["native_rule"] == "constant" or manifest["lot_rule"] == "constant"
    native = {}

    def check(row, amount, price, error, *, is_native):
        key = tuple(getattr(row, c) for c in BASE) + (None if flat else amount,)
        value = math.log(price) - (math.log(amount) if is_native else 0.)
        checked = check_metric(native.get(key), value, error)
        if is_native:
            native[key] = checked

    exact = conversions.factor_status.eq("exact") & conversions.native_price.notna()
    for row in conversions.loc[exact].itertuples():
        check(row, row.factor, row.native_price, row.native_price_se_log, is_native=True)
    for row in prices.loc[prices.price.notna()].itertuples():
        # The standard price is already expressed per standard unit.
        check(row, row.lot, row.price, row.price_se_log, is_native=False)


def check_anchor(price, equivalent, native, p, e, n, cov):
    """Check a price ratio and its log uncertainty before retaining or dropping it."""
    if pd.isna(price) or pd.isna(native):
        raise ValueError("Economic equivalent needs a one-unit price and a native price")
    if not math.isclose(math.log(native) - math.log(price),
                        math.log(equivalent), rel_tol=0, abs_tol=1e-8):
        raise ValueError("Economic equivalent disagrees with one-unit and native prices")
    if pd.isna(p) or pd.isna(e):
        if pd.notna(cov):
            raise ValueError("Covariance requires both log standard errors")
        return
    # Scale first. A nearly cancelling contrast can have an SE near zero.
    scale = max(p, e, n if pd.notna(n) else 0.) or 1.
    p, e, n = p / scale, e / scale, n / scale
    if pd.notna(n) and not abs(p - e) - 1e-8 <= n <= p + e + 1e-8:
        raise ValueError("Inconsistent log standard errors for joint prices")
    if pd.notna(cov):
        if (not p or not e) and cov != 0:
            raise ValueError("Zero log standard error requires zero covariance")
        cov = cov / scale / scale
        if abs(cov) > (1 + 1e-8) * p * e:
            raise ValueError("Covariance exceeds the product of log standard errors")
        if pd.notna(n) and abs(n * n - (p * p + e * e + 2 * cov)) > 1e-8:
            raise ValueError("Covariance and native log standard error disagree")


def with_anchors(prices, conversions):
    """An economic equivalent is a ratio using P(1), even for a tiered schedule."""
    out = conversions.copy()
    equiv = out.factor_status.eq("price_equivalent_only")
    if not equiv.any():
        return out.assign(anchor_price=np.nan, anchor_price_se_log=np.nan)
    basis = prices.loc[prices.lot.eq(1)].set_index(BASE)
    aligned = basis.reindex(pd.MultiIndex.from_frame(out[BASE]))
    aligned.index = out.index
    out["anchor_price"] = aligned.price.where(equiv)
    out["anchor_price_se_log"] = aligned.price_se_log.where(equiv)
    for r in out.loc[equiv].itertuples():
        check_anchor(r.anchor_price, r.price_equivalent, r.native_price, r.anchor_price_se_log,
                     r.equivalent_se_log, r.native_price_se_log, r.price_equivalent_cov_log)
    return out


def _raw_table(df):
    # Preserve source dtypes, including nullable integer IDs. The version 1 file
    # format deliberately has a smaller domain than arbitrary pandas objects.
    out = _table(df)
    out["dtypes"] = [str(t) for t in df.dtypes]
    if not set(out["dtypes"]) <= _SOURCE_DTYPES:
        raise ValueError("Unsupported source dtype")
    for row in out["data"]:
        for j, x in enumerate(row):
            # Object columns can retain NumPy scalars after tolist().
            if isinstance(x, (np.integer, np.floating, np.bool_)):
                x = row[j] = x.item()
            if x is not None and not isinstance(x, (str, int, float, bool)):
                raise ValueError("Source values must be scalar")
    return out


def unpack(doc, *, catalog=False):
    """Decode columns separately to keep nullable counts and source IDs exact."""
    columns, data = doc["columns"], doc["data"]
    if catalog:
        dtypes = ["object" if c.endswith("_n") else None for c in columns]
    else:
        dtypes = doc["dtypes"]
        if not set(dtypes) <= _SOURCE_DTYPES:
            raise ValueError("Unsupported source dtype")
    if (len(columns) != len(dtypes) or len(set(columns)) != len(columns)
            or any(len(row) != len(columns) for row in data)):
        raise ValueError("Invalid stored fields")
    return pd.DataFrame({c: pd.Series([row[j] for row in data], dtype=dtype)
                         for j, (c, dtype) in enumerate(zip(columns, dtypes))})


def _check_acquisition(rows, targets, quantity):
    """One acquisition has a single count and cannot change a stated size."""
    if "Quantity" in rows and quantity != "Quantity":
        raise ValueError("Use Quantity as the food acquisition count")
    if "Quantity_kg" in rows:
        _numeric(rows.Quantity_kg, "Quantity_kg")
    if "u" not in rows.index.names:
        return
    codes = targets[["u", "unit"]].assign(raw=rows.index.get_level_values("u"))
    for mapped, unit, raw in codes.drop_duplicates().itertuples(index=False, name=None):
        stated = explicit_unit(raw)
        if stated is not None and ((pd.notna(mapped) and explicit_unit(mapped) != stated)
                                   or (pd.notna(unit) and unit != stated[0])):
            raise ValueError("Acquisition mapping contradicts a stated unit or package size")


def pack_report(table, role, *, source_id, rows, targets, quantity, value):
    """A role keeps its original grain. No join or allocation by item."""
    if not all(label(v) for v in (table, role, source_id, quantity)):
        raise ValueError("Supply table, role, source ID and quantity field")
    if not isinstance(rows, pd.DataFrame) or not isinstance(rows.index, pd.MultiIndex):
        raise ValueError("Supply reports on a named MultiIndex")
    keys = list(rows.index.names)
    names = keys + list(rows)
    if (keys[:2] != ["country", "t"] or not _index_ok(rows.index)
            or not all(label(v) for v in names) or len(set(names)) != len(names)
            or set(names) & set(MEASURES)):
        raise ValueError("Use unique, complete native keys from country,t and avoid result names")
    fields(targets, MAP)
    if not targets.index.identical(rows.index):
        raise ValueError("Targets must have the exact same native index and order")
    if (table, role) == ("food_acquired", "acquisition"):
        _check_acquisition(rows, targets, quantity)
    for col in (quantity, value):
        if col is not None and (col not in rows or np.isinf(_numeric(rows[col], col)).any()):
            raise ValueError(f"Invalid report column {col}")
    if value == quantity:
        raise ValueError("A bill and a quantity are distinct fields")
    if (targets.evaluation.isna().any()
            or not set(targets.evaluation) <= {"held_out", "in_fit", "external", "unknown"}):
        raise ValueError("Invalid validation status")
    if (not all(label(v) for v in targets.group.dropna())
            or (targets.evaluation.eq("held_out") & targets.group.isna()).any()):
        raise ValueError("A held-out report needs a dependency group")
    # reset_index() can coerce an object level containing large integers
    # and fractions to float, rounding the source ID before it is saved.
    native = pd.concat([rows.index.to_frame(index=False), rows.reset_index(drop=True)], axis=1)
    return dict(table=table, role=role, source_id=source_id, keys=keys, quantity=quantity,
                value=value, rows=_raw_table(native),
                targets=_raw_table(targets[MAP].reset_index(drop=True)))
