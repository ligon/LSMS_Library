"""Read, validate and compare version 1 Metrology results (ledger §§3–5).

A saved result fixes both the fitted catalogues and any attached report views.
Queries select existing answers without fitting a model or reading survey data.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd

from . import _snapshot
from ._contract import (
    IDS, KEY, MEASURES, OPTIONAL, OUTPUT, PRICE, PRICE_KEY, SCHEMA, UNIT_KEY,
    definitions, label, metadata, metric_overlap, pack_report, reference, targets as check_targets,
    unpack, with_anchors, with_optional,
)
from ._frames import _canonical, _numeric, _subset, _table

__all__ = ["Metrology", "PRICE_KEY", "UNIT_KEY"]


def _labels(values, what):
    if values is None:
        return None
    if isinstance(values, (str, bytes, dict)) or not isinstance(values, (list, tuple, pd.Index)):
        raise TypeError(f"Use a sequence of {what} labels")
    if not all(label(v) for v in values):
        raise ValueError(f"Invalid {what} label")
    return list(values)


def _mapping(rows, mapping):
    # A harvested item and its sale can have different units. The survey
    # index belongs to the source. Get the role's unit from the mapping.
    request = mapping.copy()
    for field in ("country", "t"):
        request[field] = rows.index.get_level_values(field)
    for key in KEY.values():
        check_targets(request[key], key)
    return request


def _report(doc):
    df = unpack(doc["rows"]).set_index(doc["keys"])
    mapping = unpack(doc["targets"])
    mapping.index = df.index
    return dict(source_id=doc["source_id"], rows=df, targets=mapping,
                value=doc["value"], quantity=doc["quantity"])


_HARVEST_CHECKS = (
    "kg_per_unit", "KgFactorSource", "kg_label", "kg_label_ratio", "kg_used_off_label",
    "kg_survey", "kg_survey_off_label", "kg_reported_refused", "kg_reported_refused_reason",
    "kg_shipped_refused", "kg_shipped_refused_reason", "kg_shipped_refused_source",
)


def _with_harvest_checks(report, factors, source_index):
    """Attach caller-supplied harvest diagnostics to the selected sales (GH #2128)."""
    if not isinstance(factors, pd.DataFrame):
        raise TypeError("Supply the DataFrame returned by harvest_kg_factors")
    if not factors.columns.is_unique or not {*_HARVEST_CHECKS, "kg_metric"}.issubset(factors.columns):
        raise ValueError("Expected the diagnostic columns from harvest_kg_factors")
    idx = factors.index
    if not isinstance(idx, pd.MultiIndex) or not idx.is_unique:
        raise ValueError("harvest_factors requires unique multi-level crop keys")
    keys = report.index
    if "country" not in idx.names:
        # The sale fit prepends country to a Country table. Only undo that
        # for an unambiguous source, even when the caller filters the report.
        countries = source_index.get_level_values("country").unique()
        if len(countries) != 1 or factors.attrs.get("country", countries[0]) != countries[0]:
            raise ValueError("harvest_factors must identify the same country as the sale report")
        keys = keys.droplevel("country")
    if idx.nlevels != keys.nlevels or set(idx.names) != set(keys.names):
        raise ValueError("harvest_factors must have all the original crop index levels")
    # Keep every native coordinate. A household can have several plots,
    # seasons or reports of the same crop. Unsold harvests need no sale.
    pos = idx.get_indexer(keys.reorder_levels(idx.names))
    if (pos < 0).any():
        raise ValueError("harvest_factors is missing a selected sale key")

    checks = factors.loc[:, [*_HARVEST_CHECKS, "kg_metric"]].iloc[pos].copy()
    checks.index = report.index
    # Both upstream flags use False for untested rows. Distinguish these
    # from an observed ratio inside the band. A volume states no mass.
    checks["kg_used_off_label"] = checks.kg_used_off_label.astype("boolean").where(
        checks.kg_label_ratio.notna())
    # The survey check uses kg_metric. A declared conversion can replace
    # the mass printed on the package, so that comparison has a different
    # denominator. Only display checks against the stated mass here.
    printed = checks.kg_label.notna() & checks.kg_label.eq(checks.pop("kg_metric"))
    checks["kg_survey_off_label"] = checks.kg_survey_off_label.astype("boolean").where(
        checks.kg_survey.notna() & printed)
    checks = checks.add_prefix("harvest_")
    if not report.columns.intersection(checks.columns).empty:
        raise ValueError("The sale report already contains harvest diagnostic columns")
    return report.assign(**checks)


def _record_claims(view, evidence, training, independent):
    """Check explicit groups and repeated bills even when the role name changes."""
    for idx, state, group in zip(evidence.index, evidence.evaluation, evidence.group):
        if state == "unknown":
            continue
        claims = training if state == "in_fit" else independent
        if pd.notna(group):
            claims.add(("group", group))
        if view["value"] is not None:
            key = tuple(sorted(zip(view["keys"], idx)))
            claims.add(("bill", view["source_id"], view["table"], key, view["value"]))


def _catalogues(doc, *, conversions):
    """Validate each requested catalogue once, sharing the anchor prices."""
    def read(name):
        return with_optional(reference(unpack(doc[name], catalog=True), name, doc["manifest"]),
                             name)

    prices = read("prices")
    tables = {"prices": prices}
    if conversions:
        tables["conversions"] = with_anchors(prices, read("conversions"))
    return tables


def _lookup(frame, name, request, manifest):
    """One answer per requested ID. Never truncate to common support."""
    key = KEY[name]
    check_targets(request, key)
    look = request[key].copy()
    missing = look.isna().any(axis=1)
    if name == "prices" and manifest["lot_rule"] == "constant":
        look["lot"] = 1
    indexed = frame.set_index(key)
    found = indexed.reindex(pd.MultiIndex.from_frame(look))
    found.index = request.index
    # No matching cell means zero immediate observations in this catalogue.
    # A malformed partial key cannot define a cell for which to count.
    status = "price_status" if name == "prices" else "factor_status"
    unmatched = found[status].isna() & ~missing
    if missing.any():
        found.loc[missing] = None
    for c in OUTPUT[name]:
        if c.endswith("_n"):
            found.loc[unmatched, c] = 0
        if c.endswith("_status"):
            found[c] = found[c].fillna("unsupported")
            found.loc[missing, c] = "missing_key"
        if c.endswith(("_places", "_periods")):
            found[c] = found[c].map(lambda v: v if isinstance(v, tuple) else ())
    return pd.concat([request.copy(), found], axis=1)


@dataclass(frozen=True, repr=False)
class Metrology:
    """One immutable set of prices, conversions and optional report views.

    Use ``Metrology.open(path, expected_id=pin)`` for a saved result or
    ``Metrology.from_tables(...)`` to supply validated catalogues. Selecting
    countries or waves leaves the evidence and uncertainty of each row intact.
    """

    _payload: bytes
    _digest: str | None = field(default=None, init=False, compare=False)

    @classmethod
    def from_tables(cls, manifest, *, prices, conversions, reports=None):
        """Validate and freeze two catalogues and optional native report views.

        ``prices`` and ``conversions`` must each have a unique row per
        ``PRICE_KEY`` and ``UNIT_KEY``, respectively. The manifest identifies
        the method, evidence, target definitions, options and pricing rules.
        Each optional ``reports[(table, role)]`` maps original rows to their
        exact targets on a shared index beginning with ``country, t``.
        """
        manifest = dict(manifest)
        if "domain" in manifest and "domain_id" not in manifest:
            manifest["domain_id"] = hashlib.sha256(_canonical(manifest["domain"])).hexdigest()
        metadata(manifest)
        p = reference(prices, "prices", manifest)
        k = reference(conversions, "conversions", manifest)
        metric_overlap(manifest, p, k)
        with_anchors(p, k)
        views = []
        training, independent = set(), set()
        if reports is not None and not isinstance(reports, dict):
            raise ValueError("Supply a dictionary of reports keyed by (table, role)")
        for key, spec in (reports or {}).items():
            if not isinstance(key, tuple) or len(key) != 2:
                raise ValueError("Each report key must be a (table, role) tuple")
            table, role = key
            view = pack_report(table, role, **spec)
            evidence = _mapping(spec["rows"], spec["targets"])
            _record_claims(view, evidence, training, independent)
            views.append(view)
        if independent & training:
            raise ValueError("A held-out or external group or bill appears in the fitting data")
        body = dict(schema=SCHEMA, manifest=manifest, prices=_table(p),
                    conversions=_table(k), reports=views)
        return cls(_snapshot.freeze(body))

    def _document(self, *, identify=True):
        """Decode once per query, computing the archive ID only if requested."""
        doc = json.loads(self._payload)
        if identify and self._digest is None:
            digest = hashlib.sha256()
            for chunk in _snapshot.archive(doc):
                digest.update(chunk)
            object.__setattr__(self, "_digest", digest.hexdigest())
        return _snapshot.expand(doc)

    @property
    def fit_id(self):
        """SHA-256 of the complete result, including attached reports."""
        if self._digest is None:
            self._document()
        return self._digest

    @property
    def manifest(self):
        """Return a detached copy of the method, evidence and report metadata."""
        doc = self._document()
        return dict(doc["manifest"], fit_id=self.fit_id, schema=doc["schema"],
                    reports=[{k: r[k] for k in ("table", "role", "source_id", "keys")}
                             for r in doc["reports"]])

    def __repr__(self):
        return f"Metrology(method={self.manifest['method']!r}, fit_id={self.fit_id!r})"

    def save(self, path):
        """Write a new private snapshot. It includes any attached reports."""
        doc = json.loads(self._payload)
        digest = hashlib.sha256()
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(b'{"content":')
            for chunk in _snapshot.archive(doc):
                stream.write(chunk)
                digest.update(chunk)
            stream.write(b',"fit_id":' + _canonical(digest.hexdigest()) + b"}")
        object.__setattr__(self, "_digest", digest.hexdigest())

    @classmethod
    def open(cls, path, *, expected_id=None):
        """Load one snapshot. Validate integrity and, if supplied, the caller's pin."""
        envelope = json.loads(Path(path).read_bytes())
        doc = envelope["content"]
        if doc["schema"] != SCHEMA:
            raise ValueError("Unknown Metrology schema")
        digest = hashlib.sha256(_canonical(doc)).hexdigest()
        if digest != envelope["fit_id"] or (expected_id is not None and digest != expected_id):
            raise ValueError("Fit ID mismatch")
        fit = cls.from_tables(
            doc["manifest"], prices=unpack(doc["prices"], catalog=True),
            conversions=unpack(doc["conversions"], catalog=True),
            reports={(r["table"], r["role"]): _report(r) for r in doc["reports"]})
        if digest != fit.fit_id:
            raise ValueError("Invalid or noncanonical snapshot")
        return fit

    @classmethod
    def catalog(cls, directory):
        """One row per saved file. Use a directory dedicated to these snapshots."""
        root = Path(directory).resolve(strict=True)
        if not root.is_dir():
            raise NotADirectoryError(root)
        cols = ["path", "fit_id", "method", "version", "evidence_id", "domain_id", "options"]
        rows = []
        for path in sorted(root.glob("*.json")):
            m = cls.open(path).manifest
            rows.append([str(path), *(m[k] for k in cols[1:])])
        return pd.DataFrame(rows, columns=cols)

    def _identified(self, result, meta):
        fit_id = self.fit_id
        result = result.assign(fit_id=fit_id, method=meta["method"], version=meta["version"])
        result.attrs["fit_id"] = fit_id
        return result

    def _read(self, name, request, countries, waves):
        doc = self._document()
        del doc["reports"]
        meta = doc["manifest"]
        result = _catalogues(doc, conversions=name == "conversions")[name]
        if request is not None:
            if countries is not None or waves is not None:
                raise TypeError("Filter your targets before lookup")
            result = _lookup(result, name, request, meta)
        else:
            result = _subset(result, _labels(countries, "country"),
                             _labels(waves, "wave")).reset_index(drop=True)
        return self._identified(result, meta)

    def prices(self, targets=None, *, countries=None, waves=None):
        """Prices per standard unit at the requested lot and market stage.

        Supply a DataFrame with exactly the ``PRICE_KEY`` columns to get
        one row per request ID, including unsupported or incomplete requests.
        Omit targets to read the catalogue, optionally by country and wave.
        """
        return self._read("prices", targets, countries, waves)

    def conversions(self, targets=None, *, countries=None, waves=None):
        """Physical factors, economic equivalents and prices per native unit.

        Supply ``UNIT_KEY`` targets or select rows from the catalogue. A
        price equivalent uses the price at a one-unit lot as its anchor.
        Only a definition or weighing can supply a physical factor.
        """
        return self._read("conversions", targets, countries, waves)

    @staticmethod
    def compare(fits, table, targets):
        """Stack the same requests across comparable fits. No ratios or replacements."""
        fits = list(fits)
        if table not in KEY or targets is None:
            raise ValueError("Choose prices or conversions and supply the target rows")
        ids = [f.fit_id for f in fits]
        if len(fits) < 2 or len(set(ids)) != len(ids):
            raise ValueError("Choose at least two distinct fits")
        if len({f.manifest["domain_id"] for f in fits}) != 1:
            raise ValueError("Different target domains require an explicit mapping")
        parts = [getattr(f, table)(targets).drop(columns="fit_id") for f in fits]
        return pd.concat(parts, keys=ids, names=["fit_id"])

    def measurements(self, table, *, role, countries=None, waves=None, harvest_factors=None):
        """Original records alongside predictions for one role, on the original index.

        Coded, physically measured and price-equivalent quantities occupy
        separate columns. Only held-out or external bills with a supported
        positive count and price can receive a validation ratio.

        Crop sale checks require the same line evidence as a sale fit,
        including supplier reports and older snapshots. A missing match
        yields ``check_status="unknown"`` without changing the supplier's
        evaluation claim or the saved catalogue.

        For crop sales, pass the result of ``harvest_kg_factors`` on the same
        native table as ``harvest_factors``. Columns prefixed ``harvest_``
        show the factor used, the harvest label comparison, the separate
        survey-total check and refused candidates. Untested label comparisons
        have missing flags. All selected sales must match on their full keys.
        These annotations are supplied at read time and stay outside the fit.
        """
        if harvest_factors is not None and (table, role) != ("crop_production", "sale"):
            raise ValueError("harvest_factors applies only to crop_production sales")
        return self._measurements(table, role, countries, waves, harvest_factors)

    def _measurements(self, table, role, countries=None, waves=None, harvest_factors=None,
                      *, inference=False):
        doc = self._document(identify=not inference)
        # The attached reports can dominate the file. Decode it once for
        # both lookups and release the raw records before joining annotations.
        view = next((r for r in doc.pop("reports")
                     if (r["table"], r["role"]) == (table, role)), None)
        if view is None:
            raise KeyError((table, role))
        spec = _report(view)
        del view
        rows = _subset(spec["rows"], _labels(countries, "country"), _labels(waves, "wave"))
        mapping = spec["targets"].reindex(rows.index)
        keys = _mapping(rows, mapping)
        meta = doc["manifest"]
        tables = _catalogues(doc, conversions=True)
        k = _lookup(tables["conversions"], "conversions", keys[UNIT_KEY], meta)
        if inference:
            # The live ladder consumes only equivalents. Keep every source
            # field and the target currency for its snapshot checks (§4).
            evidence = pd.concat([rows, mapping[["currency", "unit"]],
                                  k[["price_equivalent", "equivalent_se_log"]]], axis=1)
            return evidence, meta["method"]
        p = _lookup(tables["prices"], "prices", keys[PRICE_KEY], meta)
        q = _numeric(rows[spec["quantity"]], "quantity")
        v = (_numeric(rows[spec["value"]], "bill") if spec["value"] is not None
             else pd.Series(np.nan, index=rows.index))
        count = q.where(q >= 0)
        usable = count
        if ((table, role) == ("food_acquired", "acquisition")
                and "u" in rows.index.names and spec["quantity"] == "Quantity"):
            from .._food_iu import _Reports
            from ..transformations import _unit_sentinel_mask
            # A supplier's target label cannot turn a currency amount or
            # a range of sizes into a count of packages.
            reported = _Reports(rows)
            count = count.where(reported.valid & ~reported.ambiguous & ~_unit_sentinel_mask(rows))
            usable = count.where(~reported.blocked)
        scales = {u: value for u, (_, value) in definitions(mapping.u).items()}
        coded = mapping.u.map(scales).astype(float)
        coded = coded.where(mapping.unit.notna())
        # A bill used in estimation or of uncertain provenance cannot test itself.
        why = pd.Series("compared", index=rows.index)
        why.loc[k.native_price.isna()] = "unsupported"
        equivalent_count = usable
        if meta["native_rule"] == "one":
            why.loc[q.ne(1)] = "unsupported_count"
            equivalent_count = usable.where(q.eq(1))
        why.loc[~(usable.gt(0) & v.gt(0))] = "no_pair"
        for state in ("in_fit", "unknown"):
            why.loc[mapping.evaluation.eq(state)] = state
        if (table, role) == ("crop_production", "sale"):
            from .._sale_evidence import supported_sale_prices

            # A supplier may provide external bills or a historical fit.
            # Check all waves before slicing, since a provider's only
            # marker may be in another wave. Preserve its original claims.
            all_rows = spec["rows"]
            mask = supported_sale_prices(all_rows, quantity=spec["quantity"], value=spec["value"])
            supported = pd.Series(mask, index=all_rows.index).reindex(rows.index)
            why.loc[~supported & mapping.evaluation.isin(["held_out", "external"])] = "unknown"
        keep = why.eq("compared")
        with np.errstate(over="ignore", under="ignore", divide="ignore"):
            per_unit = v.where(keep) / q.where(keep)
            ratio = per_unit / k.native_price
            # A representable ratio can be lost in the intermediate
            # division. In that case form the predicted bill first.
            extreme = keep & (~np.isfinite(per_unit) | per_unit.lt(np.finfo(float).tiny))
            if extreme.any():
                ratio.loc[extreme] = v[extreme] / (q[extreme] * k.native_price[extreme])
        out = pd.concat([rows, mapping.rename(columns={"u": "native_unit"}),
                         p[PRICE + OPTIONAL["prices"]].rename(
                             columns={"price": "reference_price"}),
                         k[OUTPUT["conversions"]]], axis=1)
        out = out.assign(
            table=table, role=role, source_id=spec["source_id"],
            native_quantity=q, native_value=v, quantity_as_coded=count * coded,
            physical_quantity=usable * k.factor.where(k.factor_status.eq("weighed")),
            equivalent_quantity=equivalent_count * k.price_equivalent,
            check_status=why, check_ratio=ratio)
        report = self._identified(out, meta)[list(rows) + MEASURES]
        if harvest_factors is not None:
            return _with_harvest_checks(report, harvest_factors, spec["rows"].index)
        return report

    @staticmethod
    def ladder(*, inference="median_price_ratio"):
        """Choose how live food IU reads fill gaps after physical evidence.

        The default uses the existing price ratios. Use "item_unit" for
        purchase-based item-specific ratios only, "published" to borrow
        a compatible weight from a documented survey round, or None for
        no inference. A function of the supplied reports can return a Series
        of kg per native unit on the same index, or a Metrology fit on
        those reports. Missing predictions leave a gap. A list or tuple
        tries each estimator in order on remaining gaps.

        Use the result as the Country metrology= argument, a Feature
        provider, or in ``with ladder.as_default():`` for a local default.
        A live ladder has no saved fit ID.
        """
        from ._food import FoodLadder
        from ._inference import choices
        return FoodLadder(choices(inference))

    @staticmethod
    def capeau_dercon(food, *, unit=None, country=None, currency=None, market=None,
                      period=None, form="as_reported", stage="retail",
                      scopes=None, eligible=None, holdout=None, groups=None,
                      validate_non_donors=False):
        """Fit Capéau–Dercon (CD) equation (8) and attach the original food reports.

        Pass a native food_acquired frame. By default a local unit takes
        the dimension of eligible metric purchases of that good, form and
        stage in its country only when they agree. Otherwise its target
        stays missing. Specify ``unit='kg'``, ``unit='L'`` or an aligned
        Series for explicit targets. The country comes from the index,
        frame metadata or the country argument. Currency comes from the
        reports or the survey's per-wave currency, unless supplied explicitly.
        Market names an index level (default m, then v). Period defaults to
        t. Period, form, stage and currency can be labels or aligned Series.

        Each native package is local by default. Use e.g.
        ``scopes={'basket': 'market'}`` for an effect shared over time.
        'wave' shares across places within a period, 'country' across both.
        Prices stay local. No quality or quantity adjustment is made.

        Only matched, positive purchase bills and counts enter the fit.
        Optional eligible and holdout are aligned boolean Series. Holding
        out one row excludes its whole dependency group (country and
        household by default, or globally unique names in an aligned groups
        Series). Log standard errors assume independent report errors.

        By default a purchase the #2147 purchase-gap donor rule refuses
        neither trains the fit nor receives a validation ratio; it stays in
        the attached reports (GH #2016). The rule has two halves: a
        ``Derivation`` key of a class in
        ``transformations.PURCHASE_GAP_NON_DONOR_CLASSES`` (an amount
        estimated from other households, a suspect lot such as Niger
        2018-19's computed quantities, a withheld value), and a
        ``Quantity`` Site Q flags in either tail
        (``quantity_audit.implausible_quantities``, judged within each
        country on every report passed, held-out ones included). Without a
        ``Derivation`` column only the second half can apply. The two sides
        are separate: a supplied ``eligible`` replaces the rule for training
        only, and ``validate_non_donors=True`` admits these purchases as
        validation targets. ``manifest['options']['provenance']`` counts
        them, by key and by tail, whenever the reports hold any.
        """
        from ._fit_food import fit_food
        return fit_food(food, unit=unit, country=country, currency=currency,
                        market=market, period=period, form=form, stage=stage,
                        scopes=scopes, eligible=eligible, holdout=holdout, groups=groups,
                        validate_non_donors=validate_non_donors)

    @staticmethod
    def capeau_dercon_sales(crop, *, unit=None, country=None, currency=None, market=None,
                            period=None, form=None, stage="farmgate",
                            scopes=None, eligible=None, holdout=None, groups=None,
                            validate_non_donors=False):
        """Fit equation (8) to crop sales and attach the original sale reports.

        Pass a native crop_production frame (GH #2210). Each row recording a
        sale (a positive Quantity_sold or Value_sold) is one report of the
        ``('crop_production', 'sale')`` role: its Quantity_sold in its own
        Unit_sold, its Value_sold, and its Condition_sold as the form
        (``'unknown_condition'`` where none is recorded). The good is the
        crop. No harvest field enters a record but one: a sale recording no
        Unit_sold takes its row's harvest unit ``u`` where that names a unit
        (Q2210-2, ruling 2026-12-21), flagged per row in the report's
        ``u_source`` (``'harvest-record'``, else ``'recorded'``; missing
        where neither names a unit) and counted in ``unit_source``. A row
        recording no sale (a 0 sold for 0 included) is not a report. A sale on
        an incomplete native key is left out and counted
        (``incomplete_keys``). The report keeps the row's native index, so
        each sale links back to its row.

        Malawi sales require positive quantity and receipt, ``Sale_gate=yes``
        and ``Sale_coverage=complete`` for training and validation (GH #2775).
        A sale without this evidence stays in the report with unknown
        evaluation. Neither provenance override supplies the missing evidence.
        Rebuild old Malawi tables and keep both fields when selecting columns.
        Other countries without sale diagnostics retain their own rules.

        By default a sale unit stating no size takes the dimension holding
        the majority of the eligible sales stating one, of that crop, form and
        stage in its country (Q2210-6, ruling 2026-12-21), none on an exact
        tie (counted in ``dimension_ties``), and kg when no such sale states a
        size. A sale stating a size keeps its own dimension, so a minority
        volume is never converted to mass. Without a metric anchor the price
        per kilogram and the unit factors stay ``unanchored`` and the price per
        reported unit (``native_price``) is still estimated: a monetary price
        for a crop that cannot be converted to kilograms. A sale with no unit
        at all is kept in the report and enters no fit (``without_unit``).

        Arguments are those of :meth:`capeau_dercon`, aligned to the frame
        passed. Holding out one row, a harvest row included, withholds every
        sale of its dependency group (country and household by default), and
        a held-out sale casts no vote on its cell's dimension. The purchase
        donor rule (GH #2016) applies in its ``Derivation`` half: a sale whose
        key is in a class of ``transformations.PURCHASE_GAP_NON_DONOR_CLASSES``,
        or, for this fit only, of ``_fit_sales.SALE_DONOR_CLASSES`` (Malawi's
        sales whose own shelled/unshelled answer other households' prices
        overrule), by default neither trains the fit nor receives a
        validation ratio. As for purchases (ruling Q-S2-1, 2026-12-22), a
        supplied ``eligible`` replaces the rule for training only (the
        record counts ``admitted_by_eligible``), and
        ``validate_non_donors=True`` admits the flagged held-out sales as
        validation targets (``validation_targets``). The rule's Site Q half
        is not applied to sales (``Quantity_sold`` is not judged here); that
        question is open. ``manifest['options']`` counts the admitted sales
        (``observations``), their distinct ``sellers`` and the held-out ones.

        Own evidence may pair different windows, and still trains: the sales
        keyed ``Mali::crop_production::tree-sale-window`` and
        ``Niger::crop_production::dry-season-sale-window`` may record a
        quantity and a value from different periods (review of #2261,
        finding 1). Pass an ``eligible`` without them to leave them out.
        """
        from ._fit_sales import fit_sales
        return fit_sales(crop, unit=unit, country=country, currency=currency,
                         market=market, period=period, form=form, stage=stage,
                         scopes=scopes, eligible=eligible, holdout=holdout, groups=groups,
                         validate_non_donors=validate_non_donors)

    @staticmethod
    def hierarchical_capeau_dercon(food, *, penalties, hierarchy=(), folds=5,
                                   criterion="metric_prices", loss="mae",
                                   unit=None, country=None, currency=None, market=None,
                                   period=None, form="as_reported", stage="retail",
                                   eligible=None, holdout=None, groups=None,
                                   validate_non_donors=False,
                                   sales=None, sale_targets=None, sale_gap=None,
                                   price_penalties=None, price_criterion=None,
                                   price_loss=None, price_targets=None,
                                   validation_quantities=None):
        """Fit Hierarchical Capéau–Dercon (HCD) with optional spatial prices.

        HCD partially pools unit equivalents across places and periods.

        Use the same native reports, market, period and dependency groups as
        in ``capeau_dercon``. List intermediate index levels or columns from
        broad to narrow in ``hierarchy``, e.g. ``("region", "district")``.
        Country and the chosen market are implicit. Use stable market IDs.
        The same purchase exclusions apply as in CD. An ``eligible`` override
        controls training. Only ``validate_non_donors=True`` allows flagged
        reports as targets during tuning or in the final holdout.

        Supply a list of (space, time) ridge penalty pairs. Space applies
        below country and time at every level. Use a positive number for
        all levels, a sequence from broad to narrow, or None to omit a
        deviation. For example, ``penalties=[(1., None), (1., 4.)]``
        compares stable packages to packages with time deviations.

        A single pair fixes the model. With several, grouped cross-validation
        selects per block using held-out log prices from stated metric
        sizes. Use ``criterion="masked_prices"`` to withhold every metric
        buyer in selected cells and score one log price per cell, or
        ``criterion="unit_contrasts"`` for relative unit values within cells.
        Minimize mean absolute log error (mae), mean squared log error
        (mse), median absolute log error (medae) or median absolute
        deviation around the median log error (mad).
        MAD alone ignores systematic bias. The first pair wins ties and
        is the fallback without scorable observations.
        For ``criterion="physical_quantities"``, pass independent measured
        totals in kg or L as ``validation_quantities``, a Series on the
        exact food index. Only held-out nonstandard purchases with a
        measurement score unit candidates. Measurements never enter the
        regression. Leave unavailable totals missing.

        By default each local price is free. To pool prices within each
        period, supply one ``price_penalties`` vector from below country
        through market, e.g. ``(8., 32., 128.)``. A positive penalty
        shrinks deviations, None omits that level. A list of vectors
        selects by grouped ``price_criterion`` (metric_prices by default
        or masked_prices) and ``price_loss`` (defaults to loss). Unit
        tuning uses free prices and repeats inside each price fold.
        No price terms are shared across periods.

        With pooling, ``price_targets`` can add missing markets to the
        catalogue. Supply unique price keys (country, t, period, market,
        good, form, stage, unit, currency, lot=1) plus each intermediate
        hierarchy column. Use string labels. Omit prices and outcomes.
        A new path inherits only fitted ancestors in the same period.

        See ``manifest["options"]["selection"]`` for support and scores.
        Inferred sizes are price equivalents. Fitted standard errors
        are unavailable. Defined units keep their exact factors.

        Optionally pass a crop_production frame as ``sales`` with
        Quantity_sold and Value_sold, and a ``sale_targets`` frame with
        the identical index. As in ``capeau_dercon_sales``, a missing
        Unit_sold may use the harvest record's unit. The crosswalk's
        eligible mask overrides the sale donor rule for training only.
        ``validate_non_donors`` controls validation for both roles.
        Neither switch bypasses the sale gate and matched-coverage
        requirements of ``capeau_dercon_sales`` (GH #2775).
        Only purchases contribute to the tuning scores.
        Explicitly match good, form and u to the food vocabulary.
        Optional columns are eligible, holdout and period.
        Include period and unit when the corresponding food argument
        is a Series, and group for custom food groups. Sales and purchases
        use the same market and hierarchy fields. Keep the retail food stage.

        With sales, ``sale_gap="separate"`` (default) shares unit effects
        but fits a separate producer price. Use ``"constant"`` for one
        producer log price difference per block, or a (space, time)
        penalty pair to allow deviations from it. An unidentified gap
        falls back to separate prices. Holdouts span both roles.
        """
        from ._fit_food import fit_food
        pooling = dict(penalties=penalties, folds=folds, criterion=criterion, loss=loss,
                       price_penalties=price_penalties, price_criterion=price_criterion,
                       price_loss=price_loss)
        return fit_food(food, unit=unit, country=country, currency=currency,
                        market=market, period=period, form=form, stage=stage,
                        scopes=None, eligible=eligible, holdout=holdout, groups=groups,
                        validate_non_donors=validate_non_donors,
                        hierarchy=hierarchy, pooling=pooling, sales=sales,
                        sale_targets=sale_targets, sale_gap=sale_gap, price_targets=price_targets,
                        validation_quantities=validation_quantities)

    def bind(self, table_name):
        from ._food import FOOD_TABLES, FoodView
        if table_name in FOOD_TABLES:
            return FoodView(self, table_name)
        if table_name not in (*KEY, "measurements"):
            raise ValueError(f"Unknown Metrology table {table_name!r}")
        return _Bound(self, table_name)

    def feature(self, name):
        """Return the library Feature bound to this particular result."""
        from ..feature import Feature

        return Feature(name, provider=self)


# Only these exact functions pass the request straight through to fit_food.
# A callback, including a replacement supplied later, may keep or save its fit.
_LADDER_FITTERS = (Metrology.capeau_dercon, Metrology.hierarchical_capeau_dercon)


@dataclass(frozen=True)
class _Bound:
    """Bind one table of one pinned result to Feature (ledger §2)."""
    fit: Metrology
    name: str

    @property
    def fit_id(self):
        return self.fit.fit_id

    @property
    def description(self):
        return f"{getattr(self.fit, self.name).__doc__} Fit {self.fit_id}."

    @property
    def columns(self):
        if self.name == "measurements":
            return [c for c in MEASURES if c != "currency"]
        return OUTPUT[self.name] + IDS

    @property
    def countries(self):
        doc = json.loads(self.fit._payload)
        tables = ([r["rows"] for r in doc["reports"]] if self.name == "measurements"
                  else [doc[self.name]])
        return sorted({row[0] for frame in tables for row in frame["data"]})

    def read(self, *, countries=None, waves=None, currency="index", table=None, role=None):
        if currency not in ("index", "column"):
            raise ValueError("Keep the currency in the index or in a column")
        kwargs = dict(countries=countries, waves=waves)
        if self.name == "measurements":
            if table is None or role is None:
                raise TypeError("Specify table and role")
            result = self.fit.measurements(table, role=role, **kwargs)
            if currency == "index":
                result = result.set_index("currency", append=True)
        else:
            if table is not None or role is not None:
                raise TypeError("Only measurements take table and role")
            result = getattr(self.fit, self.name)(**kwargs)
            keys = KEY[self.name]
            result = result.set_index(keys if currency == "index" else
                                      [c for c in keys if c != "currency"])
        if not result.index.is_unique:
            raise ValueError("Duplicate feature key")
        result.attrs["fit_id"] = self.fit_id
        return result
