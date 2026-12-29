"""Capéau and Dercon (2006), equation (8), for the v1 reference tables.

Based on the regression and support calculations in metrology-iu.md §§2–5.
For each matched bill V and count q, regress log V - log q on a local
log price and a log unit effect. Defined units enter as fixed offsets.
Levels are uncorrected exponentials. The model assumes a common price
within each cell, with no discount or quality adjustment. A fitted unit
effect is an economic equivalent. It provides no physical measurement.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
import math

import numpy as np
import pandas as pd

from .._food_iu import explicit_unit
from ._contract import (
    BASE, OPTIONAL, PRICE, PRICE_KEY, UNIT, UNIT_KEY, check_anchor, check_metric, fields, targets,
)
from ._frames import EXACT, _numeric

_BLOCK = ["country", "good", "form", "stage", "unit", "currency"]
_SCOPE = {
    "local": ("t", "period", "market"),
    "market": ("market",),
    "wave": ("t", "period"),
    "country": (),
}
_EMPTY = ((), ())
# Bound the actual grouped design. A 2,000-square component added about
# 246 MiB at peak with one BLAS thread, including SVD and covariance.
# See the scale checks in the metrology-iu ledger.
_MAX_DESIGN_ELEMENTS = 4_000_000


def _factor_node(row, u, scopes):
    if explicit_unit(u) is not None:
        return None
    keys = _SCOPE[scopes.get(u, "local")]
    return ("k", u, *(getattr(row, key) for key in keys))


@dataclass
class _Reports:
    """Sufficient statistics for reports with identical regressors."""
    n: int = 0
    mean: float = 0.
    ss: float = 0.

    def add(self, value):
        self.n += 1
        delta = value - self.mean
        self.mean += delta / self.n
        self.ss += delta * (value - self.mean)


def _components(edges):
    """Only shared estimated effects can connect two local price cells."""
    neighbors = {p: [] for p, _ in edges}
    for p, k in edges:
        if k is not None:
            neighbors[p].append(k)
            neighbors.setdefault(k, []).append(p)
    group = {}
    for start in neighbors:
        if start in group:
            continue
        todo = [start]
        while todo:
            node = todo.pop()
            if node not in group:
                group[node] = start
                todo.extend(neighbors[node])
    pieces = defaultdict(list)
    for (p, k), reports in edges.items():
        pieces[group[p]].append((p, k, reports))
    return pieces.values()


@dataclass
class _Solution:
    pos: dict
    anchored: bool
    beta: np.ndarray
    covariance: np.ndarray
    extent: tuple
    # Admitted reports in a stated size of the standard unit (issue 2136).
    # These alone tie the component's log prices to kg or L.
    anchors: int = 0

    def contrast(self, *nodes):
        ix = [self.pos[node] for node in nodes]
        level = math.exp(self.beta[ix].sum())
        if level == 0:
            raise ArithmeticError("Fitted price or equivalent underflows double precision")
        variance = self.covariance[np.ix_(ix, ix)].sum()
        return level, math.sqrt(max(variance, 0.))

    def cov(self, p, k):
        return self.covariance[self.pos[p], self.pos[k]]

    def equivalent(self, p, k):
        # A scope picks a single coefficient. The hierarchical supplier
        # instead evaluates a sum of coefficients at the target place/time.
        return self.contrast(k)


def _solve(edges):
    pos = {}
    anchored = any(k is None for p, k, reports in edges)
    # Count reports, not grouped rows: one market's twelve kg purchases are
    # a single row of the grouped design.
    anchors = sum(reports.n for p, k, reports in edges if k is None)
    for p, k, reports in edges:
        pos.setdefault(p, len(pos))
        if k is not None:
            pos.setdefault(k, len(pos))
    if len(edges) * len(pos) > _MAX_DESIGN_ELEMENTS:
        raise ValueError(
            f"Connected component too large for dense OLS ({len(edges)} by "
            f"{len(pos)}). Use narrower pooling scopes or fewer target cells."
        )

    # Weighted means give the report-level OLS coefficients. Retain within-
    # group residual sums of squares and the original number of reports.
    x = np.zeros((len(edges), len(pos)))
    y = np.empty(len(edges))
    for i, (p, k, reports) in enumerate(edges):
        weight = math.sqrt(reports.n)
        x[i, pos[p]] = weight
        if k is not None:
            x[i, pos[k]] = weight
        y[i] = weight * reports.mean

    # Without an exact observation fix the first log price internally to
    # zero. Only sums of price and unit effects survive this normalization.
    start = 0 if anchored else 1
    design = x[:, start:]
    u, s, vt = np.linalg.svd(design, full_matrices=False)
    if len(s) != design.shape[1] or min(s) <= max(s) * max(x.shape) * np.finfo(float).eps:
        raise ArithmeticError("Numerically singular price and unit component")
    projection = vt.T / s
    beta = np.zeros(len(pos))
    beta[start:] = projection @ (u.T @ y)
    df = sum(reports.n for p, k, reports in edges) - len(s)
    cov = np.zeros((len(pos), len(pos)))
    if df > 0:
        residual = y - x @ beta
        ss = sum(reports.ss for p, k, reports in edges) + residual @ residual
        cov[start:, start:] = (projection @ projection.T) * (ss / df)
    else:
        cov.fill(math.nan)
    places = tuple(sorted({p[3] for p, k, reports in edges}))
    periods = tuple(sorted({p[2] for p, k, reports in edges}))
    return _Solution(pos, anchored, beta, cov, (places, periods), anchors)


def _support(prefix, n, extent):
    return {prefix + "_n": n, prefix + "_places": extent[0], prefix + "_periods": extent[1]}


def _conversion(u, p, k, price, price_se, fits, counts, pairs, combined):
    a, b = fits.get(p), fits.get(k)
    factor = factor_se = equivalent = equivalent_se = native = native_se = cov = math.nan
    status = "unsupported"
    factor_n = anchor_n = 0
    factor_extent = native_extent = _EMPTY
    if k is None:
        factor, factor_se, status, factor_n = explicit_unit(u)[1], 0., "exact", None
        anchor_n = None
        if a and a.anchored:
            native, native_se = price * factor, price_se
            native_extent = a.extent
    elif b:
        if not b.anchored:
            status, factor_n, factor_extent = "unanchored", counts[k], b.extent
        elif a and a.anchored:
            # The v1 ratio requires both a local anchor and a native price.
            # The equivalent is identified within the package's component b.
            equivalent, equivalent_se = b.equivalent(p, k)
            status, factor_n, factor_extent = "price_equivalent_only", counts[k], b.extent
            anchor_n = b.anchors
        if a is b:
            native, native_se = a.contrast(p, k)
            native_extent = a.extent
            if a.anchored:
                cov = a.cov(p, k)
        elif a and a.anchored and b.anchored:
            # Independent report errors in two disjoint anchored components.
            native = price * equivalent
            if math.isfinite(price_se) and math.isfinite(equivalent_se):
                native_se, cov = math.hypot(price_se, equivalent_se), 0.
            # Both components are held by fits for the entire block. Reuse
            # their combined support across every market in the same pair.
            pair = id(a), id(b)
            if pair not in combined:
                combined[pair] = tuple(tuple(sorted(set(x + y)))
                                       for x, y in zip(a.extent, b.extent))
            native_extent = combined[pair]
    if native == 0 or math.isinf(native):
        raise ArithmeticError("Native price outside the range of positive finite values")
    return dict(
        u=u, factor=factor, factor_status=status, factor_se_log=factor_se,
        price_equivalent=equivalent, equivalent_se_log=equivalent_se,
        price_equivalent_cov_log=cov, **_support("factor", factor_n, factor_extent),
        factor_anchor_n=anchor_n,
        native_price=native, native_status="unsupported" if math.isnan(native) else "estimated",
        native_price_se_log=native_se, **_support("native", pairs[p, u], native_extent),
    )


def _price_node(row):
    # Keep sale and purchase counts distinct even when the unit coefficients
    # are shared. In the original suppliers stage is constant within a block.
    return ("p", row.t, row.period, row.market, row.stage)


def _observation(row, scopes):
    """A fixed size enters the log unit value as an offset in every fold."""
    k = _factor_node(row, row.u, scopes)
    offset = math.log(explicit_unit(row.u)[1]) if k is None else 0.
    return k, row.log_value - offset


def _collect(rows, scopes):
    """Collect equation (8) sufficient statistics, including metric offsets."""
    cells = {}
    labels = defaultdict(dict)
    edges = defaultdict(_Reports)
    counts, pairs = Counter(), Counter()
    for row in rows.itertuples(index=False):
        p = _price_node(row)
        cells.setdefault(p, row)
        if pd.notna(row.u):
            labels[p][row.u] = None
        if math.isnan(row.log_value):
            continue
        k, value = _observation(row, scopes)
        edges[p, k].add(value)
        counts[p] += 1
        if k is not None:
            counts[k] += 1
        pairs[p, row.u] += 1
    return cells, labels, edges, counts, pairs


def _fit_components(edges, solve):
    fits = {}
    for component in _components(edges):
        solution = solve(component)
        fits.update(dict.fromkeys(solution.pos, solution))
    return fits


def _estimate_block(rows, scopes, prices, conversions, hierarchy, *, report_units_only):
    # The unpenalized root of each package defines connectivity in the
    # hierarchical fit (metrology-hierarchy ledger §§4–5).
    if hierarchy is not None:
        scopes = {u: "country" for u in rows.u.dropna().unique() if not explicit_unit(u)}
    cells, labels, edges, counts, pairs = _collect(rows, scopes)
    if hierarchy is None:
        fits = _fit_components(edges, _solve)
    else:
        fits = hierarchy.fit(rows, edges, scopes, cells)
        if hierarchy.joint:
            # A fitted gap can predict the other stage in a one-sided cell.
            # A separate fit never supplies the missing stage.
            for p, row in list(cells.items()):
                other = "producer" if row.stage == "retail" else "retail"
                target = (*p[:-1], other)
                if target in fits and target not in cells:
                    cells[target] = row._replace(stage=other)

    combined = {}
    for p, row in cells.items():
        key = {name: getattr(row, name) for name in BASE}
        a = fits.get(p)
        price = price_se = math.nan
        status = "unsupported"
        if a and a.anchored:
            price, price_se = a.contrast(p)
            status = "estimated"
        elif a:
            status = "unanchored"
        prices.append(dict(
            **key, lot=1., price=price, price_status=status, price_se_log=price_se,
            **_support("price", counts[p], a.extent if a else _EMPTY),
            price_anchor_n=a.anchors if a else 0,
        ))

        # Include defined and shared units even when no one in the local
        # price cell bought them. Only evidence can supply a shared term.
        units = labels[p].copy() if report_units_only else labels[p]
        units.update(dict.fromkeys(u for u, (base, _) in EXACT.items() if base == row.unit))
        for u, scope in scopes.items():
            if scope != "local" and _factor_node(row, u, scopes) in fits:
                units[u] = None
        metric = None
        for u in units:
            k = _factor_node(row, u, scopes)
            values = _conversion(u, p, k, price, price_se, fits, counts, pairs, combined)
            # _collect records each u before admission, so even held-out
            # and unpriced targets survive. _lookup handles partial keys.
            # Check unrequested cells too. A nonzero price can still lose
            # precision when scaled to a very small package.
            if report_units_only and k is None and a and a.anchored:
                value = math.log(values["native_price"]) - math.log(values["factor"])
                metric = check_metric(metric, value, price_se)
            if not report_units_only or u in labels[p]:
                conversions.append(dict(**key, **values))
            elif values["factor_status"] == "price_equivalent_only":
                check_anchor(price, values["price_equivalent"], values["native_price"], price_se,
                             values["equivalent_se_log"], values["native_price_se_log"],
                             values["price_equivalent_cov_log"])
        if metric is not None:
            check_metric(metric, math.log(price), price_se)


def estimate(records, *, scopes=None, hierarchy=None, price_targets=None,
             report_units_only=False):
    """Return v1 prices, conversions and the actual admission mask on the report index.

    Use complete normalized target labels, matched counts and bills, and a
    boolean eligibility flag. Missing keys, missing amounts and nonpositive
    amounts exclude a report. Only complete price keys can define cells.
    Within a country each period ID must identify a single survey round.

    By default each native unit has a separate effect per market and period.
    A scope of "market" shares it over time, "wave" over space within a
    period and "country" over both. Countries, goods, forms, stages,
    currencies and standard units have separate fits. A joint hierarchy
    explicitly links the retail and producer stages within each block.

    An optional hierarchy replaces these scopes and supplies its own
    penalized fit, without classical standard errors.

    Classical log standard errors assume independent homoskedastic errors
    within a connected component. They are missing without residual degrees
    of freedom. The dense solver limits each component to 4,000,000 design
    entries after grouping identical rows.
    """
    fields(records, UNIT_KEY + ["Quantity", "Expenditure", "eligible"])
    if not records.index.is_unique:
        raise ValueError("Supply unique report IDs")
    # Source index levels may share names with the normalized key columns.
    # Apply the v1 label and dimension checks on a positional copy.
    rows = records[UNIT_KEY].reset_index(drop=True)
    targets(rows, UNIT_KEY)

    if hierarchy is not None and scopes is not None:
        raise ValueError("Choose either scopes or a hierarchy")
    if scopes is None:
        scopes = {}
    if not isinstance(scopes, Mapping):
        raise TypeError("Supply a mapping of native units to sharing rules")
    units = set(rows.u.dropna())
    for u, scope in scopes.items():
        if u not in units or explicit_unit(u) or not isinstance(scope, str) or scope not in _SCOPE:
            raise ValueError(f"Invalid sharing rule {u!r} -> {scope!r}")
    scopes = dict(sorted(scopes.items()))

    if not pd.api.types.is_bool_dtype(records.eligible) or records.eligible.isna().any():
        raise ValueError("Supply a nonmissing boolean eligible indicator")
    q = _numeric(records.Quantity, "Quantity")
    v = _numeric(records.Expenditure, "Expenditure")
    if np.isinf(q).any() or np.isinf(v).any():
        raise ValueError("Quantity and Expenditure must be finite when supplied")
    eligible = records.eligible.astype(bool) & q.gt(0) & v.gt(0)
    admitted = eligible & records[UNIT_KEY].notna().all(axis=1)
    candidates = admitted
    if hierarchy is not None and hierarchy.dimension_keys is not None:
        # A mixed kg / L vote can resolve inside a training fold. Keep
        # the potential bills through voting. The final block keys below
        # still require a resolved unit, as does the admission mask.
        keys = [k for k in UNIT_KEY if k != "unit"]
        candidates = eligible & records[keys].notna().all(axis=1)
    log_value = np.log(v[candidates]) - np.log(q[candidates])
    rows["log_value"] = math.nan
    rows.loc[candidates.to_numpy(), "log_value"] = log_value.to_numpy()
    if hierarchy is not None and hierarchy.dimension_keys is not None:
        hierarchy.index_candidates(rows.dropna(subset=["log_value"]))
    # Requested cells have no unit, outcome or report ID. Keep training
    # row positions unchanged for groups and external checks (ledger §4).
    if price_targets is not None:
        rows = pd.concat([rows, price_targets[BASE]], ignore_index=True)
    periods = rows[["country", "t", "period"]].dropna().drop_duplicates()
    if periods.duplicated(["country", "period"]).any():
        raise ValueError("Include the survey round in period IDs reused across t within a country")

    prices, conversions = [], []
    block = _BLOCK if hierarchy is None else hierarchy.block
    for _, group in rows.dropna(subset=BASE).groupby(block, observed=True, sort=True):
        _estimate_block(group, scopes, prices, conversions, hierarchy,
                        report_units_only=report_units_only)
    return (pd.DataFrame(prices, columns=PRICE_KEY + PRICE + OPTIONAL["prices"]),
            pd.DataFrame(conversions, columns=UNIT_KEY + UNIT + OPTIONAL["conversions"]),
            admitted)
