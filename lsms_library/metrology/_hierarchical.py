"""Hierarchical unit equivalents with free or spatially pooled prices.

Metrology-hierarchy ledger §§2–5. Each unit has one unpenalized country
intercept. All other effects are either omitted or have positive penalties.
Only the intercepts can pass an unidentified change of scale between cells.
With sales we check separately whether the stage intercept is identified
(metrology-sales ledger §§3–5). With spatial prices each period has
its own price intercept (metrology-spatial-prices ledger §§3–5).
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import math
from numbers import Real
import warnings

import numpy as np
from scipy import sparse
from scipy.sparse.linalg import LinearOperator, MatrixRankWarning, onenormest, splu, spsolve
from scipy.stats import median_abs_deviation

from .._food_iu import explicit_unit
from ._capeau_dercon import (
    _BLOCK, _collect, _components, _fit_components, _observation, _price_node,
)
from ._contract import definitions


def _penalties(values, size):
    """One penalty per level. None suppresses a deviation altogether."""
    if not isinstance(values, (list, tuple)):
        values = [values] * size
    if len(values) != size:
        raise ValueError(f"Expected {size} penalties in geographic order")
    for value in values:
        if value is not None and (isinstance(value, bool) or not isinstance(value, Real)
                                  or not math.isfinite(value) or value <= 0):
            raise ValueError("Use positive finite penalties or None to omit an effect")
    return [None if v is None else float(v) for v in values]


def _terms(k, p, paths):
    """Persistent effect and period deviation at each node on this path."""
    path = paths[p[3]]
    for depth in range(len(path) + 1):
        yield k, path[:depth], None
        yield k, path[:depth], p[2]


def _restrictions(columns, fixed):
    """Independent rows of C in C beta = 0 on the actual training support.

    A sibling-by-period interaction is an edge in a bipartite graph. Its
    incident sums at both endpoints must vanish. In EACH connected piece
    exactly one sum is redundant (summing either side adds the same edges).
    No dummy columns or implicit observations for missing pairs.
    """
    sums = defaultdict(list)
    panels = defaultdict(dict)
    for (k, path, period), col in columns.items():
        if period is None:
            if path:
                sums[k, path[:-1]].append(col)
        elif not path:
            sums[k, None].append(col)
        else:
            panels[k, path[:-1]][path, period] = col
    yield from sums.values()
    for panel in panels.values():
        for piece in _components(panel):
            omit = piece[0][1]
            rows = defaultdict(list)
            for child, period, col in piece:
                rows[child].append(col)
                if period != omit:
                    rows[period].append(col)
            yield from rows.values()
    # Fix one root per unanchored component. Only native contrasts
    # survive this normalization.
    for k in fixed:
        yield [columns[k, (), None]]


def _incidence(rows, size):
    """Sparse 0/1 rows specified by their column indices."""
    indices, offsets = [], [0]
    for row in rows:
        indices.extend(row)
        offsets.append(len(indices))
    return sparse.csr_matrix((np.ones(len(indices)), indices, offsets),
                             shape=(len(offsets) - 1, size))


def _elimination_order(columns, restrictions):
    """Eliminate local terms before their shared ancestors.

    Each constraint links terms at just one depth. Within that depth,
    absorb the single-place sums before those joining siblings. Eliminating
    broad effects early fills an otherwise sparse system with links between
    distant markets (metrology-hierarchy ledger §5).
    """
    paths = [path for _, path, _ in columns]
    rank = [(-len(path), 0) for path in paths]
    for indices in restrictions:
        path = paths[indices[0]]
        local = all(paths[j] == path for j in indices)
        rank.append((-len(path), 1 if local else 2))
    return np.array(sorted(range(len(rank)), key=rank.__getitem__))


def _solve_system(gram, rhs, order, penalties):
    """Reject unresolved splits between confounded unit effects.

    A small residual cannot diagnose an arbitrary split between nearly
    identical columns. When a penalty contributes less than sqrt(machine
    epsilon) of a diagonal entry, check conditioning after scaling.
    A tiny penalty can be harmless when the data identify the split.
    """
    n = len(penalties)
    ridge = np.asarray(penalties)
    diagonal = gram.diagonal()[:n]
    tol = np.sqrt(np.finfo(float).eps)
    solution = np.empty_like(rhs)
    if not np.any((ridge > 0) & (ridge < tol * diagonal)):
        # Preserve ordinary fits exactly. SuperLU can choose different
        # pivots in its explicit factorization and single-solve paths.
        with warnings.catch_warnings():
            warnings.simplefilter("error", MatrixRankWarning)
            try:
                system = gram[order, :][:, order].tocsc()
                solution[order] = spsolve(system, rhs[order], permc_spec="NATURAL")
            except MatrixRankWarning as exc:
                raise ArithmeticError("Singular constrained unit regression") from exc
        return solution

    # Scale down large variable diagonals, then normalize constraint
    # rows. Never scale up a penalty-only column with no data contrast.
    # It could overwhelm the other terms in a sibling or period sum.
    scale = np.ones_like(rhs)
    scale[:n] = 1. / np.sqrt(np.maximum(diagonal, 1.))
    if n < len(rhs):
        constraints = gram[n:, :n].multiply(scale[:n])
        scale[n:] = 1. / constraints.max(axis=1).toarray().ravel()
    gram = gram.multiply(scale).multiply(scale[:, None]).tocsc()
    system = gram[order, :][:, order].tocsc()
    try:
        factor = splu(system, permc_spec="NATURAL")
    except RuntimeError as exc:
        raise ArithmeticError("Singular constrained regression. Check the penalties.") from exc
    # Individually acceptable pivots can still give a nearly singular
    # system. Estimate its one-norm condition number via the same sparse
    # factors. One starting vector makes the check deterministic.
    inverse = LinearOperator(system.shape, matvec=factor.solve, dtype=float,
                             rmatvec=lambda x: factor.solve(x, trans="T"))
    condition = sparse.linalg.norm(system, ord=1) * onenormest(inverse, t=1)
    if (np.any(np.abs(factor.U.diagonal()) < tol)
            or not np.isfinite(condition) or condition * tol >= 1.):
        raise ArithmeticError("Unstable constrained regression. Increase the small penalties.")
    solution[order] = factor.solve((scale * rhs)[order])
    return scale * solution


def _ridge(x, y, weights, means, cell, penalties, columns, fixed):
    """Weighted FWL on observed price indicators, then constrained ridge.

    means = (D' W D)^(-1) D' W for the disjoint price indicators D.
    Indexing its output by cell applies D without forming the projector.
    """
    x = x - (means @ x)[cell]
    y = y - (means @ y)[cell]
    return _constrained_ridge(x, y, weights, penalties, columns, fixed)


def _constrained_ridge(x, y, weights, penalties, columns, fixed):
    """Solve the same sparse normal equations for either price design."""
    gram = x.T @ x.multiply(weights[:, None]) + sparse.diags(penalties)
    rhs = x.T @ (weights * y)
    restrictions = list(_restrictions(columns, fixed))
    if restrictions:
        c = _incidence(restrictions, len(columns))
        gram = sparse.bmat([[gram, c.T], [c, None]], format="csc")
        rhs = np.r_[rhs, np.zeros(len(restrictions))]
    order = _elimination_order(columns, restrictions)
    solution = _solve_system(gram, rhs, order, penalties)
    if not np.isfinite(solution).all() or not np.allclose(gram @ solution, rhs,
                                                           rtol=1e-8, atol=1e-8):
        raise ArithmeticError("Unstable constrained unit regression")
    return solution[:len(penalties)]


@dataclass(eq=False)
class _Fit:
    """One component. Its identity distinguishes unanchored package scales."""

    prices: dict
    effects: dict
    paths: dict
    anchors: int
    extent: tuple

    @property
    def pos(self):
        return self.prices.keys() | {k for k, _, _ in self.effects}

    @property
    def anchored(self):
        return self.anchors > 0

    def log_equivalent(self, p, k):
        # For a new target, borrow the trained ancestors. An absent
        # incremental effect has conditional prediction zero.
        return sum(self.effects.get(term, 0.) for term in _terms(k, p, self.paths))

    @staticmethod
    def _level(log_value):
        value = math.exp(log_value)
        if value == 0 or not math.isfinite(value):
            raise ArithmeticError("Fitted price or equivalent outside the positive finite range")
        return value, math.nan

    def equivalent(self, p, k):
        return self._level(self.log_equivalent(p, k))

    def contrast(self, p, k=None):
        return self._level(self.prices[p] + (0. if k is None else self.log_equivalent(p, k)))

    def cov(self, p, k):
        return math.nan


_GAP = ("sale_gap",)  # distinct from any package node ("k", u)


def _price_root(p, paired):
    # Period belongs in the family key, never the interaction slot.
    # Sibling sums then stay entirely inside one period (ledger §4).
    return ("price", p[1], p[2], None if paired else p[-1])


def _price_terms(p, paths, paired):
    root = _price_root(p, paired)
    path = paths[p[3]]
    for depth in range(len(path) + 1):
        yield root, path[:depth], None


def _regress(edges, paths, space, time, fixed, gap=None, price=None):
    """One row per observed price, stage and unit. Absorb only free prices."""
    prices, columns = {}, {}
    cell, weights, y, design, penalties = [], [], [], [], []
    retail = None
    if gap is not None and price is None:
        retail = {p[:-1] for p, _, _ in edges if p[-1] == "retail"}

    def include(row, term, penalty):
        if penalty is not None:
            if term not in columns:
                columns[term] = len(columns)
                penalties.append(penalty)
            row.append(columns[term])

    def add(row, k, p, spatial, temporal):
        for term in _terms(k, p, paths):
            _, path, period = term
            include(row, term, (spatial if period is None else temporal)[len(path)])

    for p, k, reports in edges:
        weights.append(reports.n)
        y.append(reports.mean)
        row = []
        if price is None:
            key = p if gap is None else p[:-1]
            cell.append(prices.setdefault(key, len(prices)))
        else:
            for depth, term in enumerate(_price_terms(p, paths, gap is not None)):
                include(row, term, 0. if depth == 0 else price[depth - 1])
        if k is not None:
            add(row, k, p, space, time)
        # A free sale-only intercept absorbs the gap. With spatial prices
        # all sales retain the gap column, including in sale-only cells.
        if gap is not None and p[-1] == "producer" and (retail is None or p[:-1] in retail):
            add(row, _GAP, p, *gap)
        design.append(row)

    weights = np.asarray(weights, dtype=float)
    y = np.asarray(y)
    if price is not None:
        # Ledger §5. Keep the period dummies explicit. Absorbing local
        # prices would annihilate the geographic price design.
        x = _incidence(design, len(columns))
        beta = _constrained_ridge(x, y, weights, penalties, columns, fixed)
        return {}, dict(zip(columns, beta))
    cell = np.asarray(cell)
    shares = weights / np.bincount(cell, weights)[cell]
    means = sparse.csr_matrix((shares, (cell, np.arange(len(edges)))),
                              shape=(len(prices), len(edges)))
    effects = {}
    if columns:
        x = _incidence(design, len(columns))
        beta = _ridge(x, y, weights, means, cell, penalties, columns, fixed)
        effects = dict(zip(columns, beta))
        y = y - x @ beta
    return dict(zip(prices, means @ y)), effects


def _extent(prices):
    return tuple(sorted({p[3] for p in prices})), tuple(sorted({p[2] for p in prices}))


def _solve(edges, paths, space, time):
    """Independent price cells, including separate stages when present."""
    anchors = sum(r.n for p, k, r in edges if k is None)
    fixed = [] if anchors else [edges[0][1]]
    prices, effects = _regress(edges, paths, space, time, fixed)
    return _Fit(prices, effects, paths, anchors, _extent(prices))


def _gap_identified(edges):
    """Does the sale dummy add rank to the unpenalized design?

    It fails exactly when z = a[cell] - b[unit] on every observed edge.
    A conflicting potential on a cycle identifies the gap. Parallel
    purchase and sale edges of the same unit are the shortest such cycle.
    All stated sizes share the metric node None after removing offsets.
    """
    neighbors = defaultdict(list)
    for p, k in edges:
        cell, z = p[:-1], int(p[-1] == "producer")
        neighbors[k].append((cell, z))
        neighbors[cell].append((k, -z))
    values = {}
    for start in neighbors:
        if start in values:
            continue
        values[start] = 0
        todo = [start]
        while todo:
            node = todo.pop()
            for other, diff in neighbors[node]:
                value = values[node] + diff
                if other not in values:
                    values[other] = value
                    todo.append(other)
                elif values[other] != value:
                    return True
    return False


def _joint_fit(edges, paths, space, time, gap, price=None, targets=None):
    """A common sale gap or a spatial price links multiple local cells.

    Require a gap to be identifiable even with free prices. Only the
    unpenalized price and package intercepts can pass an arbitrary scale
    between cells (metrology-spatial-prices ledger §§4–5).
    """
    retail = {p[:-1] for p, k in edges if p[-1] == "retail"}
    producer = {p[:-1] for p, k in edges if p[-1] == "producer"}
    mixed = len(retail & producer)
    info = dict(mixed_cells=mixed, log_gap=None, status="separate")
    if gap is not None and (not mixed or not _gap_identified(edges)):
        gap = None
        info["status"] = "unidentified"
    if price is None and gap is None:
        return _fit_components(edges, lambda e: _solve(e, paths, space, time)), info
    if not edges:
        return {}, info
    paired = gap is not None

    def root(p):
        return p[:-1] if price is None else _price_root(p, paired)

    # Resolve scale on the intercept graph. Keep the original local
    # reports in the regression and in the component support counts.
    links = defaultdict(list)
    for (p, k), reports in edges.items():
        links[root(p), k].append((p, reports))
    pieces = _components(links)
    fixed = [piece[0][1] for piece in pieces if all(k is not None for _, k, _ in piece)]
    rows = [(p, k, r) for (p, k), r in edges.items()]
    base, effects = _regress(rows, paths, space, time, fixed, gap, price)
    if paired:
        info.update(status="estimated", log_gap=float(effects[_GAP, (), None]))

    fits, roots = {}, {}
    for piece in pieces:
        anchors = sum(r.n for _, k, group in piece if k is None for _, r in group)
        extent = _extent({p for _, _, group in piece for p, _ in group})
        fit = _Fit({}, effects, paths, anchors, extent)
        for key, k, _ in piece:
            roots[key] = fit
            if k is not None:
                fits[k] = fit

    if targets is None:
        targets = (p for p, k in edges)
    for p in targets:
        key = root(p)
        fit = roots.get(key)
        if fit is None or p in fits:
            continue
        delta = fit.log_equivalent(p, _GAP) if paired else 0.
        if price is None:
            # A free sale-only intercept still includes the gap.
            value = base[key] if key in retail else base[key] - delta
        else:
            value = sum(effects.get(term, 0.) for term in _price_terms(p, paths, paired))
        if paired:
            buyer, seller = (*p[:-1], "retail"), (*p[:-1], "producer")
            fit.prices[buyer] = value
            fit.prices[seller] = value + delta
            fits[buyer] = fits[seller] = fit
        else:
            fit.prices[p] = value
            fits[p] = fit
    return fits, info


def _splits(rows, groups, folds, criterion, unchecked=None):
    """Yield the groups to withhold and the buyer positions to score."""
    from sklearn.model_selection import GroupKFold, KFold

    score = np.ones(len(rows), dtype=bool) if unchecked is None else ~unchecked[rows.index]
    if criterion == "masked_prices":
        anchors = defaultdict(list)
        for i, row in enumerate(rows.itertuples(index=False)):
            if explicit_unit(row.u) is not None:
                anchors[_price_node(row)].append(i)
        cells = sorted(p for p, buyers in anchors.items() if score[buyers].any())
        if not cells:
            return
        if len(cells) == 1:
            # Training-only reports elsewhere may still anchor a fit.
            tests = [[0]]
        else:
            # Avoid assigning entire rounds to a fold on time-sorted input.
            split = KFold(min(folds, len(cells)), shuffle=True, random_state=0)
            tests = (test for _, test in split.split(cells))
        for targets in tests:
            hidden = np.array([i for j in targets for i in anchors[cells[j]]])
            # A training-only metric bill can reveal this price. Hide
            # its whole group even though the bill cannot be scored.
            yield groups[hidden], hidden[score[hidden]]
    else:
        positions = np.flatnonzero(score)
        count = len(np.unique(groups[positions]))
        if count == 1:
            yield groups[positions], positions
        elif count >= 2:
            split = GroupKFold(min(folds, count))
            for _, check in split.split(positions, groups=groups[positions]):
                test = positions[check]
                yield groups[test], test


def _validation(rows, scopes, sizes=None):
    """Keep individual bills. Group means and counts cannot recover medians."""
    cells = defaultdict(lambda: defaultdict(list))
    for index, row in zip(rows.index, rows.itertuples(index=False)):
        k, value = _observation(row, scopes)
        if sizes is not None:
            # Independent log kg or L per package. Metric offsets are
            # known by definition and cannot validate an unknown unit.
            value = sizes[index]
            if k is None or not math.isfinite(value):
                continue
        cells[_price_node(row)][k].append(value)
    return cells


def _errors(cells, fits, criterion):
    """Log prediction minus observation, with no validation price in the fit."""
    errors, contrasts, reports = [], 0, 0
    for p, groups in cells.items():
        if criterion == "physical_quantities":
            for k, values in groups.items():
                if k in fits and fits[k].anchored:
                    size = fits[k].log_equivalent(p, k)
                    errors.extend(size - y for y in values)
                    reports += len(values)
            continue
        if criterion != "unit_contrasts":
            if p in fits and fits[p].anchored and None in groups:
                values = groups[None]
                reports += len(values)
                if criterion == "masked_prices":
                    errors.append(fits[p].prices[p] - np.mean(values))
                else:
                    errors.extend(fits[p].prices[p] - y for y in values)
            continue
        # Metric and metric-anchored units share a scale. Each other
        # component has its own arbitrary normalization, which cancels
        # in within-component contrasts only.
        by_scale = defaultdict(list)
        for k, values in groups.items():
            scale = None
            if k is None:
                effect = 0.
            elif k in fits:
                fit = fits[k]
                if not fit.anchored:
                    scale = fit
                effect = fit.log_equivalent(p, k)
            else:
                continue
            by_scale[scale].append(effect - np.asarray(values))
        for parts in by_scale.values():
            if len(parts) < 2:
                continue
            # Apply the same within-price projection to held-out comparisons.
            residuals = np.concatenate(parts)
            errors.extend(residuals - residuals.mean())
            reports += len(residuals)
            contrasts += len(parts) - 1
    return errors, reports, contrasts


def _scores(errors):
    """Separate distance from the target zero from spread around the median."""
    e = np.asarray(errors)
    return dict(mae=float(np.abs(e).mean()), mse=float(np.mean(e**2)),
                medae=float(np.median(np.abs(e))), median_error=float(np.median(e)),
                mad=float(median_abs_deviation(e, scale=1.)))


def _price_grid(values, size):
    """One vector fixes the penalties. Nest geographic vectors to tune."""
    if size == 0:
        raise ValueError("Price pooling requires a market below country")
    if not isinstance(values, (list, tuple)):
        return [_penalties(values, size)]
    if not values:
        raise ValueError("Supply one or more geographic price penalty schedules")
    if not any(isinstance(v, (list, tuple)) for v in values):
        values = [values]
    if not all(isinstance(v, (list, tuple)) for v in values):
        raise ValueError("Supply a geographic vector or a list of price penalty vectors")
    return [_penalties(v, size) for v in values]


class Hierarchy:
    """Blockwise tuning and refitting, independent of the final holdout."""

    def __init__(self, levels, paths, groups, *, penalties, folds, criterion, loss,
                 unchecked=None, dimension_keys=None, sale_gap=None, price_penalties=None,
                 price_criterion=None, price_loss=None, sizes=None):
        if not isinstance(penalties, (tuple, list)) or not penalties:
            raise ValueError("Supply one or more (space, time) penalty pairs")
        if type(folds) is not int or folds < 2:
            raise ValueError("Use at least two folds for grouped validation")
        criteria = ("metric_prices", "unit_contrasts", "masked_prices", "physical_quantities")
        if not isinstance(criterion, str) or criterion not in criteria:
            raise ValueError(f"Choose a validation criterion from {criteria}")
        losses = ("mae", "mse", "medae", "mad")
        if not isinstance(loss, str) or loss not in losses:
            raise ValueError("Choose mae, mse, medae or mad as the validation loss")
        if (criterion == "physical_quantities") != (sizes is not None):
            raise ValueError("Use criterion='physical_quantities' with validation_quantities")
        self.sizes = sizes
        grid = []
        for pair in penalties:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise ValueError("Each candidate must be a (space, time) penalty pair")
            grid.append(dict(space=_penalties(pair[0], len(levels) - 1),
                             time=_penalties(pair[1], len(levels))))
        self.paths = paths
        # Integer codes keep membership tests fast even on large panels.
        self.groups = np.unique(groups, return_inverse=True)[1]
        self.unchecked = unchecked
        self.candidates = {}
        self.tuning_only = set()
        self.options = dict(hierarchy=levels, penalties=grid, folds=folds,
                            criterion=criterion, loss=loss, selection=[])
        if price_penalties is not None:
            if price_criterion is None:
                price_criterion = "metric_prices"
            if not isinstance(price_criterion, str) or price_criterion not in (
                    "metric_prices", "masked_prices"):
                raise ValueError("Choose metric_prices or masked_prices for price_criterion")
            if price_loss is None:
                price_loss = loss
            if not isinstance(price_loss, str) or price_loss not in losses:
                raise ValueError("Choose mae, mse, medae or mad for price_loss")
            self.options.update(price_penalties=_price_grid(price_penalties, len(levels) - 1),
                                price_criterion=price_criterion, price_loss=price_loss)
        elif price_criterion is not None or price_loss is not None:
            raise ValueError("Supply price_penalties to tune prices")
        tuning = len(grid) > 1 or len(self.options.get("price_penalties", [])) > 1
        self.dimension_keys = dimension_keys if tuning else None
        self.joint = sale_gap is not None
        self.block = [c for c in _BLOCK if not self.joint or c != "stage"]
        self.gap = None
        if self.joint:
            if isinstance(sale_gap, str) and sale_gap == "separate":
                self.options["sale_gap"] = "separate"
            else:
                if isinstance(sale_gap, str) and sale_gap == "constant":
                    sale_gap = (None, None)
                if not isinstance(sale_gap, (tuple, list)) or len(sale_gap) != 2:
                    raise ValueError("Choose sale_gap='separate', 'constant' or (space, time)")
                space = _penalties(sale_gap[0], len(levels) - 1)
                time = _penalties(sale_gap[1], len(levels))
                self.gap = ([0., *space], time)
                self.options["sale_gap"] = dict(space=space, time=time)

    def index_candidates(self, rows):
        """Keep eligible bills by dimension cell, including unresolved packages."""
        reports = rows.assign(stated=rows.u.isin(definitions(rows.u)))
        cells = reports.groupby(list(self.dimension_keys), observed=True, sort=False)
        self.candidates = {key: part for key, part in cells}

    def _fold_data(self, block, rows, scopes):
        """Split on the resolved sample, refit from all potential reports."""
        train = rows.dropna(subset=["log_value"])
        source = train
        markets = set(rows.market)
        if self.dimension_keys is not None and not train.empty:
            # A fold may gain a package or market absent from the final fit.
            source = self.candidates[tuple(block[k] for k in self.dimension_keys)]
            markets.update(source.market)
            scopes = dict.fromkeys(source.loc[~source.stated, "u"].unique(), "country")
        locations = {m: self.paths[block["country"], m] for m in markets}
        return train, source, scopes, locations

    def _training(self, remaining, block):
        """Repeat the unique-dimension vote after removing held groups.

        A fold can lose the sole kg vote or lose the sole competing L
        vote. Purchase-only fits use votes across currencies. Joint
        fits use purchases and sales within a single currency.
        """
        if self.dimension_keys is None or remaining.empty:
            return remaining
        dimension = block["unit"]
        votes = remaining.loc[remaining.stated, "unit"].unique()
        local = remaining[remaining.currency.eq(block["currency"])]
        if len(votes) == 1 and votes[0] == dimension:
            self.tuning_only.update(local.index[local.unit.isna()])
            return local.assign(unit=dimension)
        return local[local.stated & local.unit.eq(dimension)]

    def _fit_one(self, data, locations, candidate, *, price=None, targets=None):
        space = [0., *candidate["space"]]  # unpenalized country intercept
        time = candidate["time"]
        if self.joint or price is not None:
            return _joint_fit(data, locations, space, time, self.gap, price, targets)
        return _fit_components(data, lambda piece: _solve(piece, locations, space, time)), None

    def _buyers(self, train):
        return train[train.stage.eq("retail")] if self.joint else train

    def _select(self, train, source, block, scopes, locations, *, prices=False):
        """Select units with free prices, then prices with fold-specific units."""
        prefix = "price_" if prices else ""
        criterion = self.options[prefix + "criterion"]
        grid = self.options[prefix + "penalties"]
        loss = self.options[prefix + "loss"]
        # Choose the very same buyer folds as purchase-only HCD. Exclude
        # their sales too, in every period (metrology-sales ledger §4).
        buyers = self._buyers(train)
        groups = self.groups[buyers.index]
        errors = [[] for _ in grid]
        folds = reports = contrasts = 0
        unit_choices = []
        if len(grid) > 1:
            for held, check in _splits(buyers, groups, self.options["folds"], criterion,
                                       self.unchecked):
                folds += 1
                remaining = source[~np.isin(self.groups[source.index], held)]
                training = self._training(remaining, block)
                _, _, fitting, _, _ = _collect(training, scopes)
                validation = _validation(buyers.iloc[check], scopes,
                                         None if prices else self.sizes)
                if prices:
                    # Never let held-out buyers choose their own unit model
                    # indirectly (metrology-spatial-prices ledger §4).
                    unit = self._select(training, remaining, block, scopes, locations)["selected"]
                    unit_choices.append(unit)
                # Changing penalties leaves the unpenalized roots and
                # the metric links in a training fold unchanged.
                for j, candidate in enumerate(grid):
                    if prices:
                        fit, _ = self._fit_one(fitting, locations, self.options["penalties"][unit],
                                               price=candidate, targets=validation)
                    else:
                        fit, _ = self._fit_one(fitting, locations, candidate)
                    e, n, comparisons = _errors(validation, fit, criterion)
                    errors[j].extend(e)
                    if j == 0:
                        reports += n
                        contrasts += comparisons

        best, scores = 0, None
        fallback = {"unit_contrasts": "no_contrasts",
                    "physical_quantities": "no_physical_quantities"}
        reason = fallback.get(criterion, "no_metric_prices")
        if len(grid) == 1:
            reason = "fixed"
        elif errors[0]:
            scores = [_scores(e) for e in errors]
            values = np.array([score[loss] for score in scores])
            tied = np.isclose(values, values.min(), rtol=1e-12, atol=1e-14)
            best, reason = int(np.flatnonzero(tied)[0]), "cross_validation"
        decision = dict(selected=best, reason=reason, folds=folds, reports=reports,
                        errors=len(errors[0]), scores=scores,
                        contrasts=contrasts if criterion == "unit_contrasts" else None)
        if prices:
            decision["unit_choices"] = unit_choices
        return decision

    def fit(self, rows, edges, scopes, cells):
        block = {col: rows[col].iloc[0] for col in self.block}
        train, source, scopes, locations = self._fold_data(block, rows, scopes)
        selection = self._select(train, source, block, scopes, locations)
        candidate = self.options["penalties"][selection["selected"]]
        price = None
        if "price_penalties" in self.options:
            decision = self._select(train, source, block, scopes, locations, prices=True)
            selection["price_selection"] = decision
            price = self.options["price_penalties"][decision["selected"]]
        fit, gap = self._fit_one(edges, locations, candidate, price=price, targets=cells)
        if self.joint:
            n = len(self._buyers(train))
            block.update(gap=gap, purchases=n, sales=len(train) - n)
        self.options["selection"].append(dict(**block, **selection))
        return fit
