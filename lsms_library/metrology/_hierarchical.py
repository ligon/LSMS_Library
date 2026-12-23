"""Hierarchical unit equivalents with unrestricted local prices.

Metrology-hierarchy ledger §§2–5. Each unit has one unpenalized country
intercept. All other effects are either omitted or have positive penalties.
Only the intercepts can pass an unidentified change of scale between cells,
so the equation (8) component and anchor logic still applies.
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


def _restrictions(columns, anchored):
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
    if not anchored:
        # Fix one root only for computing gauge-invariant native prices.
        first = next(iter(columns))[0]
        yield [columns[first, (), None]]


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


def _ridge(x, y, weights, means, cell, penalties, columns, anchored):
    """Weighted FWL on observed price indicators, then constrained ridge.

    means = (D' W D)^(-1) D' W for the disjoint price indicators D.
    Indexing its output by cell applies D without forming the projector.
    """
    x = x - (means @ x)[cell]
    y = y - (means @ y)[cell]
    gram = x.T @ x.multiply(weights[:, None]) + sparse.diags(penalties)
    rhs = x.T @ (weights * y)
    restrictions = list(_restrictions(columns, anchored))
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


def _solve(edges, paths, space, time):
    """One connected component, with one row per distinct purchase design."""
    prices, columns = {}, {}
    cell, weights, y, design, penalties = [], [], [], [], []
    anchors = 0
    for p, k, reports in edges:
        cell.append(prices.setdefault(p, len(prices)))
        weights.append(reports.n)
        y.append(reports.mean)
        row = []
        if k is None:
            anchors += reports.n
        else:
            for term in _terms(k, p, paths):
                _, path, period = term
                penalty = (space if period is None else time)[len(path)]
                if penalty is not None:
                    if term not in columns:
                        columns[term] = len(columns)
                        penalties.append(penalty)
                    row.append(columns[term])
        design.append(row)

    cell = np.asarray(cell)
    weights = np.asarray(weights, dtype=float)
    y = np.asarray(y)
    shares = weights / np.bincount(cell, weights)[cell]
    means = sparse.csr_matrix((shares, (cell, np.arange(len(edges)))),
                              shape=(len(prices), len(edges)))
    effects = {}
    if columns:
        x = _incidence(design, len(columns))
        beta = _ridge(x, y, weights, means, cell, penalties, columns, anchors)
        effects = dict(zip(columns, beta))
        y = y - x @ beta
    # Recover only the unrestricted prices actually present in training.
    extent = tuple(sorted({p[3] for p in prices})), tuple(sorted({p[2] for p in prices}))
    return _Fit(dict(zip(prices, means @ y)), effects, paths, anchors, extent)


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


def _validation(rows, scopes):
    """Keep individual bills. Group means and counts cannot recover medians."""
    cells = defaultdict(lambda: defaultdict(list))
    for row in rows.itertuples(index=False):
        k, value = _observation(row, scopes)
        cells[_price_node(row)][k].append(value)
    return cells


def _errors(cells, fits, criterion):
    """Log prediction minus observation, with no validation price in the fit."""
    errors, contrasts, reports = [], 0, 0
    for p, groups in cells.items():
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


class Hierarchy:
    """Blockwise tuning and refitting, independent of the final holdout."""

    def __init__(self, levels, paths, groups, *, penalties, folds, criterion, loss,
                 unchecked=None, dimension_keys=None):
        if not isinstance(penalties, (tuple, list)) or not penalties:
            raise ValueError("Supply one or more (space, time) penalty pairs")
        if type(folds) is not int or folds < 2:
            raise ValueError("Use at least two folds for grouped validation")
        criteria = ("metric_prices", "unit_contrasts", "masked_prices")
        if not isinstance(criterion, str) or criterion not in criteria:
            raise ValueError(f"Choose a validation criterion from {criteria}")
        if not isinstance(loss, str) or loss not in ("mae", "mse", "medae", "mad"):
            raise ValueError("Choose mae, mse, medae or mad as the validation loss")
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
        self.dimension_keys = dimension_keys if len(grid) > 1 else None
        self.candidates = {}
        self.tuning_only = set()
        self.options = dict(hierarchy=levels, penalties=grid, folds=folds,
                            criterion=criterion, loss=loss, selection=[])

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
        vote. Resolve this before splitting the bills by currency. The
        only quantities that vote are stated sizes in eligible reports.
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

    def fit(self, rows, edges, scopes):
        block = {col: rows[col].iloc[0] for col in _BLOCK}
        train, source, scopes, locations = self._fold_data(block, rows, scopes)
        grid = self.options["penalties"]
        criterion = self.options["criterion"]

        def fit_one(data, candidate):
            space = [0., *candidate["space"]]  # unpenalized country intercept
            return _fit_components(data, lambda piece: _solve(
                piece, locations, space, candidate["time"]))

        groups = self.groups[train.index]
        errors = [[] for _ in grid]
        folds = reports = contrasts = 0
        if len(grid) > 1:
            for held, check in _splits(train, groups, self.options["folds"], criterion,
                                       self.unchecked):
                folds += 1
                remaining = source[~np.isin(self.groups[source.index], held)]
                training = self._training(remaining, block)
                _, _, fitting, _, _ = _collect(training, scopes)
                validation = _validation(train.iloc[check], scopes)
                # Common support: changing penalties cannot change the
                # unpenalized roots or the metric links in a training fold.
                for j, candidate in enumerate(grid):
                    e, n, comparisons = _errors(validation, fit_one(fitting, candidate), criterion)
                    errors[j].extend(e)
                    if j == 0:
                        reports += n
                        contrasts += comparisons

        best, scores = 0, None
        metric = criterion != "unit_contrasts"
        reason = "fixed" if len(grid) == 1 else ("no_metric_prices" if metric else "no_contrasts")
        if errors[0]:
            scores = [_scores(e) for e in errors]
            values = np.array([score[self.options["loss"]] for score in scores])
            tied = np.isclose(values, values.min(), rtol=1e-12, atol=1e-14)
            best, reason = int(np.flatnonzero(tied)[0]), "cross_validation"
        self.options["selection"].append(dict(
            **block, selected=best, reason=reason, folds=folds, reports=reports,
            errors=len(errors[0]), contrasts=None if metric else contrasts, scores=scores))
        return fit_one(edges, grid[best])
