"""Cross-country Feature class for assembling harmonized DataFrames."""

from __future__ import annotations

import inspect
import os
import warnings
from pathlib import Path
from typing import Any, Callable, Mapping, NamedTuple


_UNSET = object()


def _method_parameters(method: Any) -> set[str]:
    """Parameter names a generated Country method accepts (for kwarg forwarding)."""
    try:
        return set(inspect.signature(method).parameters)
    except (TypeError, ValueError):
        return set()

import pandas as pd
import yaml
from importlib.resources import files

from .yaml_utils import load_yaml
from .currency import CURRENCY_LEVEL, is_monetary_table
from .paths import countries_root
from .catalog import _is_registered
from .errors import LabelUnavailableError, UnitsUnavailableError, PeriodUnavailableError
from .errors import NumeraireUnavailableWarning
from . import _parcel_operand
from . import crop_expenditures as _crop_expenditures
from . import population as _population
from . import sampling as _sampling
# NOT `from . import recall` / `from . import derivations`: the package binds
# PUBLIC CALLABLES over both submodule names (`ll.recall(...)` from
# `recall_table`, `ll.derivations(...)` = `derivations_table`), and
# `from package import name` prefers the package ATTRIBUTE over the submodule.
# This module is imported by `__init__` before those rebinds, so the submodule
# form happens to work today and would silently start importing a FUNCTION if
# `__init__`'s import order ever changed.  Name the symbols instead.
from .recall import ATTRS_KEY as _RECALL_ATTRS_KEY
from .recall import merge_attrs as _recall_merge_attrs
from .recall import PERIOD_ATTRS_KEY as _PERIOD_ATTRS_KEY
from .recall import merge_period_attrs as _period_merge_attrs
from .recall import to_period as _to_period
from .recall import attach as _recall_attach
from .recall import _period_handoff, _take_period_continuation
from .derivations import attach as _derivations_attach
from .derivations import ATTRS_KEY as _DERIVATIONS_ATTRS_KEY
from .derivations import merge_attrs as _derivations_merge_attrs
from .coordinates import ATTRS_KEY as _COORDINATES_ATTRS_KEY
from .coordinates import merge_attrs as _coordinates_merge_attrs
from .consumption import ATTRS_KEY as _CONSUMPTION_ATTRS_KEY
from .consumption import merge_attrs as _consumption_merge_attrs
from .consumption import CONVENTION_COLUMNS as _CONSUMPTION_CONVENTIONS
from .metrology._food import merge_iu_coverage as _merge_iu_coverage
# `country` is imported by `__init__` before this module, so this is not a cycle.
from .country import merge_label_pass_through_reports as _labels_merge_reports
from .country import merge_label_ambiguity_reports as _labels_ambiguity_merge_reports
# GH #1964: the `labels=` crop-relabel merge record (`_relabel_sum` imports only
# `derivations`, already loaded above).
from ._relabel_sum import ATTRS_KEY as _COLLISIONS_ATTRS_KEY
from ._relabel_sum import merge_attrs as _collisions_merge_attrs
# The generated Country method's table-gated / value refusals (GH #1911).  Read
# from the module, never through `ll.Country`, which tests replace with fakes.
from .country import Country as _Country, _check_table_kwargs, _required_scheme_columns
from .country import MarketFallbackWarning, _defer_market_fallback_warning
from .transformations import UNIT_KG_ATTRS_KEY as _UNIT_KG_ATTRS_KEY
from .transformations import merge_unit_kg_attrs as _unit_kg_merge_attrs
from .transformations import VALUATION_CARRIED_ATTRS as _VALUATION_CARRIED_ATTRS
from .transformations import merge_valuation_attrs as _valuation_merge_attrs
from ._food_expenditure_coverage import (
    _attach_coverage, _coverage_handoff, _result_coverage,
)

#: The kwargs Feature refuses up front: exactly the gate's own parameters, so
#: this module holds no second list of names, tables or values (GH #1911).
_TABLE_GATED_KWARGS = frozenset(_method_parameters(_check_table_kwargs)) - {"name"}


# ---------------------------------------------------------------------------
# attrs carriers: metadata that rides on `df.attrs` and dies at the concat
# ---------------------------------------------------------------------------
#
# `attrs` survive an operation only when every input AGREES; any disagreement
# -- including one side having none -- yields {}.  (Measured on the pinned
# pandas 3.0.2; all seven cells are pinned by
# tests/test_population.py::TestAttrsSurvival, and the table is in CLAUDE.md
# under "Panel ID Transitive Chains and the attrs Flag".)
#
# Cross-country assembly is a `pd.concat` over frames whose records DIFFER BY
# DESIGN -- one per country, which is the entire point of each record -- so it
# lands in the {} case on every call with more than one country.  The capture
# below is therefore not belt-and-braces: it is the only thing keeping these
# records alive.  Do not "simplify" it away after testing concat with matching
# inputs and watching it preserve.  Same family of hazard as the
# `id_converted` bug.
#
# This used to be hardcoded for `population` alone, and `recall` (GH #851) and
# `derivations` (SkunkWorks/derived_values.org) each shipped a `merge_attrs`
# with NO caller -- so both died here silently (GH #873).  A fourth carrier is
# now one entry in the tuple below.

class _AttrsCarrier(NamedTuple):
    """One metadata record that must be captured before, and re-attached after,
    the cross-country ``concat``.

    ``keys``
        The ``df.attrs`` keys this carrier owns.  Captured verbatim per country.
    ``attach``
        ``(result, sources) -> None``.  ``sources`` is the list of captured
        ``attrs`` sub-mappings for the KEPT countries only, in target order.
        This is the carrier module's OWN ``merge_attrs`` -- the union rule
        belongs to the module that defines the record, never here.
    ``per_country``
        ``False`` (the default) when the Country-level record is already keyed
        ``{country: ...}`` (population, recall, derivations).  ``True`` when it
        is FLAT -- one country, one record, no country name in it -- as
        ``labels_unmatched`` is (GH #787): the capture then wraps each value as
        ``{country: value}`` so the merge can be a plain union keyed by country.
    """
    name: str
    keys: tuple[str, ...]
    attach: Callable[[pd.DataFrame, list[Mapping[str, Any]]], None]
    per_country: bool = False


from .missing_codes import merge_attrs as _missing_codes_merge_attrs  # noqa: E402
from .unknown_age_audit import merge_attrs as _unknown_age_merge_attrs  # noqa: E402
from .crop_valuation import ATTRS_KEY as _CROP_VALUATION_ATTRS_KEY  # noqa: E402
from .crop_valuation import merge_attrs as _crop_valuation_merge_attrs  # noqa: E402
from .crop_disposition_uses import ATTRS_KEY as _CROP_USES_ATTRS_KEY  # noqa: E402
from .crop_disposition_uses import merge_attrs as _crop_uses_merge_attrs  # noqa: E402
from .farm_participation import (  # noqa: E402
    ATTRS_KEY as _FARM_PARTICIPATION_ATTRS_KEY,
    merge_attrs as _farm_participation_merge_attrs,
)
from .conversion import (  # noqa: E402
    ATTRS_KEY as _CONVERSION_ATTRS_KEY,
    merge_attrs as _conversion_merge_attrs,
)
from ._fies_coverage_audit import (  # noqa: E402
    ATTRS_KEY as _FIES_COVERAGE_ATTRS_KEY,
    merge_attrs as _fies_coverage_merge_attrs,
)


def _merge_into(key: str, merge: Callable[[Any], dict]) -> Callable[..., None]:
    """Adapt a ``merge_attrs(frames) -> dict`` to the ``attach`` protocol.

    ``population.merge_attrs`` already writes onto its target; ``recall`` and
    ``derivations`` return the union instead.  An empty union is not written,
    so a table with no such record keeps an absent key rather than an empty
    dict -- "no record" and "an empty record" must not become the same thing.
    """
    def _attach(result: pd.DataFrame, sources: list[Mapping[str, Any]]) -> None:
        merged = merge(sources)
        if merged:
            result.attrs[key] = merged
    return _attach


def _attach_valuation(result: pd.DataFrame, sources: list[Mapping[str, Any]]) -> None:
    """Re-attach each ``food_expenditures(valuation=...)`` record, keyed by
    country, through ``transformations.merge_valuation_attrs`` (ruling
    Q-2084r-F).  One key at a time, so a record no kept country carried stays
    absent rather than becoming an empty dict."""
    for key in _VALUATION_CARRIED_ATTRS:
        _merge_into(key, lambda sources, key=key: _valuation_merge_attrs(sources, key))(
            result, sources)


def _attach_market_fallbacks(result: pd.DataFrame, sources: list[Mapping[str, Any]]) -> None:
    fallbacks = {country: record for attrs in sources
                 for country, record in attrs.get("market_fallback", {}).items()}
    if fallbacks:
        result.attrs["market_fallback"] = fallbacks



_ATTRS_CARRIERS: tuple[_AttrsCarrier, ...] = (
    _AttrsCarrier(
        "population",
        (_population.ATTRS_KEY, _population.ATTRS_RESOLUTION_KEY),
        _population.merge_attrs,
    ),
    _AttrsCarrier(
        "recall",
        (_RECALL_ATTRS_KEY,),
        _merge_into(_RECALL_ATTRS_KEY, _recall_merge_attrs),
    ),
    _AttrsCarrier(
        "derivations",
        (_DERIVATIONS_ATTRS_KEY,),
        _merge_into(_DERIVATIONS_ATTRS_KEY, _derivations_merge_attrs),
    ),
    # GH #787 item 3: the `labels=X` pass-through report.  Flat on the Country
    # frame (`country._audit_label_pass_through`), so it is keyed by country at
    # capture and served as `{country: report}` on the assembled frame.
    _AttrsCarrier(
        "labels_unmatched",
        ("labels_unmatched",),
        _merge_into("labels_unmatched", _labels_merge_reports),
        per_country=True,
    ),
    # GH #931: each country's DECLARED unit masses (`u_kg`), already keyed
    # `{country: {u: kg}}` on `crop_production`, so `harvest_kg` on a pooled
    # frame serves every row its own country's table.  Without this the record
    # died at the concat and `Feature('crop_production')` went blind to it.
    _AttrsCarrier(
        "unit_kg",
        (_UNIT_KG_ATTRS_KEY,),
        _merge_into(_UNIT_KG_ATTRS_KEY, _unit_kg_merge_attrs),
    ),
    # GH #793: how each wave's sample was DRAWN -- the sibling of population,
    # keyed `{country: {wave: record}}` like it, and re-attached through the
    # sampling module's own merge_attrs.  Registered in the same change that
    # wrote the merge, so it is never a merge_attrs with no caller (#873).
    _AttrsCarrier(
        "sampling",
        (_sampling.ATTRS_KEY, _sampling.ATTRS_RESOLUTION_KEY),
        _sampling.merge_attrs,
    ),
    # GH #851 Phase II: the `period=` conversion record, `{country: {...}}` on
    # the Country frame (same shape as recall), so it needs no per-country wrap.
    _AttrsCarrier(
        "period",
        (_PERIOD_ATTRS_KEY,),
        _merge_into(_PERIOD_ATTRS_KEY, _period_merge_attrs),
    ),
    _AttrsCarrier(
        "market_fallback", ("market_fallback",), _attach_market_fallbacks,
        per_country=True,
    ),
    # GH #1943: exact (0, 0) coordinate pairs served NA, counted per wave,
    # already keyed `{country: record}` on the Country frame.
    _AttrsCarrier(
        "coordinates_withheld",
        (_COORDINATES_ATTRS_KEY,),
        _merge_into(_COORDINATES_ATTRS_KEY, _coordinates_merge_attrs),
    ),
    # GH #787 item 1 / #926 (ruling R15 (a)): the `labels=X` ambiguity
    # report, the pass-through report's twin -- flat on the Country frame
    # (`country._audit_label_ambiguity`), keyed by country at capture.
    _AttrsCarrier(
        "labels_ambiguous",
        ("labels_ambiguous",),
        _merge_into("labels_ambiguous", _labels_ambiguity_merge_reports),
        per_country=True,
    ),
    _AttrsCarrier(
        "iu_coverage", ("iu_coverage",),
        _merge_into("iu_coverage", _merge_iu_coverage), per_country=True,
    ),
    # GH #1983: cells decoded as missing-value codes, keyed {country: summary}.
    _AttrsCarrier(
        "missing_codes",
        ("missing_codes",),
        _merge_into("missing_codes", _missing_codes_merge_attrs),
    ),
    # GH #1964 (rulings 2026-12-21, 2026-12-22): what a `labels=` call did with
    # the rows its crop relabel put on one key (summed, left), keyed
    # `{country: {table: ...}}` on the Country frame.
    _AttrsCarrier(
        "labels_collisions",
        (_COLLISIONS_ATTRS_KEY,),
        _merge_into(_COLLISIONS_ATTRS_KEY, _collisions_merge_attrs),
    ),
    # GH #2015 stage 2: the per-wave counts of a crop_disposition(valuation=)
    # call, keyed {country: record} on the Country frame.
    _AttrsCarrier(
        "crop_disposition_valuation",
        (_CROP_VALUATION_ATTRS_KEY,),
        _merge_into(_CROP_VALUATION_ATTRS_KEY, _crop_valuation_merge_attrs),
    ),
    # GH #2264: the uses each wave of crop_disposition asks and ships,
    # {country: {wave: record}} on the Country frame.
    _AttrsCarrier(
        "crop_disposition_uses",
        (_CROP_USES_ATTRS_KEY,),
        _merge_into(_CROP_USES_ATTRS_KEY, _crop_uses_merge_attrs),
    ),
    # GH #2212: consumption(harmonised=True)'s per-wave report, {country: {t: ...}}.
    _AttrsCarrier(
        "consumption_harmonised",
        (_CONSUMPTION_ATTRS_KEY,),
        _merge_into(_CONSUMPTION_ATTRS_KEY, _consumption_merge_attrs),
    ),
    # GH #2211: farm_participation's counts, already keyed {country: {t: ...}}.
    _AttrsCarrier(
        "farm_participation",
        (_FARM_PARTICIPATION_ATTRS_KEY,),
        _merge_into(_FARM_PARTICIPATION_ATTRS_KEY, _farm_participation_merge_attrs),
    ),
    # GH #2023: members household_characteristics left out for want of an age,
    # {country: {wave: counts}}.
    _AttrsCarrier(
        "unknown_age_members",
        ("unknown_age_members",),
        _merge_into("unknown_age_members", _unknown_age_merge_attrs),
    ),
    # Ruling Q-2084r-F (maintainer 2026-12-21): the valuation counts
    # (`valuation_sources`, `valuation_withheld_candidates`,
    # `valuation_prior_donors`), flat on the Country frame, keyed by country
    # at capture.  R11's purchase-gap counts already reach every country
    # through `food_purchase_coverage`; these did not, so a pooled call lost
    # the Q-2084 and Q-2084r counts for every unreviewed country.
    _AttrsCarrier(
        "valuation",
        _VALUATION_CARRIED_ATTRS,
        _attach_valuation,
        per_country=True,
    ),
    # GH #2395: crop_expenditures' counts by step and note, {country: record}.
    _AttrsCarrier(
        "crop_expenditures",
        (_crop_expenditures.ATTRS_KEY,),
        _merge_into(_crop_expenditures.ATTRS_KEY, _crop_expenditures.merge_attrs),
    ),
    # GH #2334 / #2197: numeraire= conversion provenance and date-source counts.
    _AttrsCarrier(
        "conversion",
        (_CONVERSION_ATTRS_KEY,),
        _merge_into(_CONVERSION_ATTRS_KEY, _conversion_merge_attrs),
    ),
    # GH #2075: FIES answered-item coverage and dropped unanswered counts,
    # {country: {wave: counts}}.
    _AttrsCarrier(
        "fies_coverage",
        (_FIES_COVERAGE_ATTRS_KEY,),
        _merge_into(_FIES_COVERAGE_ATTRS_KEY, _fies_coverage_merge_attrs),
    ),
)

def _convert_convertible_waves(df: pd.DataFrame, country: str, table: str,
                               period: str, convertible, *,
                               known_waves=None, unavailable=()) -> pd.DataFrame:
    """The ``period=`` wave-grain degrade (GH #851): convert a SLICE.

    *df* is the same invocation's full unconverted, normally postprocessed
    result, handed over privately after typed availability refusal. Country's
    strict period guards remained active; no second method call occurred.
    Keep the rows whose wave is
    in *convertible* and apply :func:`recall.to_period` to them, so every
    kept row is that unconverted row times its wave's factor, exactly.

    Why not re-call the country with ``waves=convertible`` (the first
    version, red team r1, R3): ``food_quantities``' default ``units='kgs'``
    infers kg factors by pooling over the REQUESTED waves (GH #850), so a
    wave subset moved non-period numbers -- Mali 2014-15 +2.90% kg, Burkina
    Faso 2014 +0.73%, Uganda 2019-20 44% of rows.  A slice moves none.

    Exact because ``to_period`` is linear and per-``t``: the post-steps the
    slice has already been through -- the ``labels=`` re-sum (within a
    ``t``), ``market=`` (a re-key that keeps ``t``), ``numeraire=``
    (a per-row divide) -- commute with a per-``t`` multiplication.
    ``Country`` applies the same conversion BEFORE them; the two orders agree
    up to the floating arithmetic of the existing post-steps.  The degraded
    path's oracle is the unconverted full-read rows times their wave factors;
    no real-data/backend parity claim follows from these pure controls.

    The per-wave ``attrs`` records are re-attached for the slice, each by its
    own module, so they describe the rows served rather than the rows read:
    ``population``, ``recall`` and ``sampling`` (GH #793) by ``t`` --
    *known_waves* is the country's ``Country.waves``, which ``sampling.attach``
    needs to resolve an uncurated wave ``exact`` -- and ``derivations``
    recounted from the slice's ``Derivation`` column.

    NOT recomputed, and still describing the WHOLE unconverted read rather
    than the slice: ``labels_unmatched`` and ``labels_ambiguous`` (GH #787),
    and the ``kg_factor_*``
    records ``food_quantities(units='kgs')`` / ``food_prices`` write
    (``kg_factor_sources``, ``kg_factor_baseline_gate``,
    ``kg_factor_wave_spread``, ``kg_factor_declared_none``,
    ``kg_factor_catch_all`` (GH #850, #1042, #2457),
    and ``kg_factor_evidence``, GH #1509), the valuation records
    (``valuation_sources``, ``valuation_withheld_candidates``,
    ``valuation_prior_donors``; GH #2084), and ``conversion``
    (``date_sources``; GH #2334, #2197), whose counts and amounts were
    taken over the whole unconverted read.
    The kg records partition and count the rows the kg inference RAN OVER, and the
    inference pooled over every wave read -- the very reason the slice, not a
    ``waves=`` re-call, is what gets converted -- so on a degraded
    single-country call their row counts exceed the rows served (Uganda
    ``food_quantities``: ~355k rows partitioned, 46,330 served; red team r2
    §5.4).  They are left as the inference's own account of itself; a
    recount over the slice would describe a run that never happened.  The
    kg records die at a multi-country concat anyway (no carrier), so only a
    single-country ``Feature`` call sees them; the valuation records are
    carried (ruling Q-2084r-F), keyed by country.

    Nor is the per-household ask ``shortfall`` measured here (option A,
    @ligon 2026-10-20): it is read off the served ``food_acquired``'s
    ``visit`` level, which the degrade never reads, so the slice's
    ``attrs['period'][country]`` carries ``shortfall_source:
    'not-measured'`` and ``shortfall: None`` per wave; the ``Country`` call
    for the same waves carries the numbers.
    """
    t = df.index.get_level_values("t").astype("string")
    waves = [str(w) for w in convertible]
    sliced = df.loc[t.isin(waves)]
    sliced.attrs = dict(df.attrs)
    if "iu_coverage" in sliced.attrs:
        from .metrology._food import coverage_summary
        counts = df.attrs["iu_coverage"]["by_wave"]
        # A money-only wave supplies no totals for the period converter
        # to inspect. Its unresolved reports still count towards coverage.
        dropped = {str(w) for w in unavailable}
        sliced.attrs["iu_coverage"] = coverage_summary(
            {wave: sources for wave, sources in counts.items() if wave not in dropped})
    _population.attach(sliced, country)
    _recall_attach(sliced, country, table)
    _derivations_attach(sliced, country, table)
    _sampling.attach(sliced, country, known_waves=known_waves)
    out = _to_period(sliced, country, period, table=table)
    if table == "food_expenditures":
        # GH #2147: scale the Filled_* parts of Expenditure by the same
        # factor, and restate the purchase-gap record for the slice (the
        # re-attach above lists it at rows 0 on every call).
        from ._food_expenditure_coverage import _settle_purchase_gap_slice
        out = _settle_purchase_gap_slice(out, df.attrs, country, waves)
    return out


#: Every ``attrs`` key any carrier owns -- what the per-country capture keeps.
_CARRIED_ATTRS_KEYS: tuple[str, ...] = tuple(
    k for carrier in _ATTRS_CARRIERS for k in carrier.keys)


def _load_global_columns() -> dict[str, dict[str, Any]]:
    """Load the Columns section from the global data_info.yml."""
    info_path = files("lsms_library") / "data_info.yml"
    with open(info_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return data.get("Columns", {})


def _all_known_features() -> set[str]:
    """Every table any country declares in its data_scheme.yml, plus the
    runtime-derived tables -- i.e. the set of valid ``Feature(...)`` names.
    Used to reject typos with a helpful suggestion rather than silently
    returning an empty frame.
    """
    names = set(_DERIVED_FEATURES)
    try:
        for f in Path(countries_root()).glob("*/_/data_scheme.yml"):
            try:
                ds = (load_yaml(f) or {}).get("Data Scheme") or {}
                names.update(ds.keys() if isinstance(ds, dict) else ds)
            except Exception:
                continue
    except Exception:
        pass
    return names


def _index_info_section() -> dict[str, Any]:
    """The global ``Index Info`` block of data_info.yml (``{}`` if absent)."""
    info_path = files("lsms_library") / "data_info.yml"
    with open(info_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    section = (data or {}).get("Index Info") or {}
    return section if isinstance(section, dict) else {}


def _canonical_index_levels(table_name: str) -> list[str]:
    """Return the canonical index level names for *table_name*.

    Reads the global ``Index Info: index_info`` section of data_info.yml,
    whose values are tuple strings like ``(t, v, i)``.  Returns ``[]`` when
    the table is not listed (no canonical reshaping is then attempted).
    """
    spec = (_index_info_section().get("index_info") or {}).get(table_name)
    if not isinstance(spec, str):
        return []
    cleaned = spec.strip()
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = cleaned[1:-1]
    return [tok.strip() for tok in cleaned.split(",") if tok.strip()]


def _level_aliases(table_name: str) -> dict[str, str]:
    """``{country's level name: canonical level name}`` for *table_name*.

    Reads ``Index Info: level_aliases`` (GH #569).  A country that names the
    same axis differently -- Ethiopia's ``plot_id`` for Uganda's ``plot``,
    Malawi's ``crop`` for Uganda's ``j`` -- would otherwise present a divergent
    index shape and be excluded from the assembly.  Renaming is declarative on
    purpose: it is the fact ``transformations._CROP_LEVELS`` / ``_PLOT_LEVELS``
    already encode for the ``Country()`` path, stated once where the canonical
    index is stated.
    """
    aliases = (_index_info_section().get("level_aliases") or {}).get(table_name)
    if not isinstance(aliases, dict):
        return {}
    return {str(k): str(v) for k, v in aliases.items()}


def _required_index_levels(table_name: str) -> list[str]:
    """Explicit provider requirements, separate from canonical shape (GH1588).

    Canonical coordinates are not universally mandatory: some tables accept
    reduced providers or fabricate optional detail. Only declared opt-ins are
    validated; this does not change which healthy index shape wins.
    """
    spec = (_index_info_section().get("required_index_levels") or {}).get(table_name)
    return list(spec) if isinstance(spec, list) else []


def _with_market_level(levels: list[str], after_v: bool) -> list[str]:
    """*levels* with ``m`` added where ``Country._add_market_index`` puts it.

    On a cluster-grain table (``after_v``) that is right after ``v``:
    ``(t, v, m, ...)`` (GH #1909).  Otherwise ``m`` is appended, the order
    household tables have always had in a ``Feature`` assembly.
    """
    if after_v and "v" in levels:
        at = levels.index("v") + 1
        return levels[:at] + ["m"] + levels[at:]
    return levels + ["m"]


def _check_market_grain(df: pd.DataFrame, declared: str, country: str,
                        table_name: str) -> None:
    """Refuse a ``market=`` frame whose grain disagrees with the declared one.

    ``Feature`` reads the grain once, from the canonical index (``v`` and no
    ``i`` is a cluster table); ``Country._add_market_index`` decides per
    frame.  On a served frame ``i`` means household (``v`` was replaced by
    ``m``) and ``v`` without ``i`` means cluster (``v`` was kept).  If the two
    disagree, the frame cannot take the declared shape: it would be dropped
    by the kept-shape vote under a generic "divergent index" warning, or, with
    no canonical frame present, win it.  Raising here drops the country with
    a warning that says why (the per-country catch in ``Feature.__call__``).
    """
    names = list(df.index.names)
    served = ("household" if "i" in names else
              "cluster" if "v" in names else None)
    if served is not None and served != declared:
        raise ValueError(
            f"market= served {country}'s {table_name} at {served} grain "
            f"(index {names}), but data_info.yml declares {table_name} "
            f"{declared}-grain, so it cannot take the declared index "
            f"(GH #1909). Access it via Country({country!r}).{table_name}"
            f"(market=...).")


def _missing_level_sentinels(table_name: str) -> dict[str, str]:
    """``{canonical level: sentinel value}`` for *table_name*.

    Reads ``Index Info: missing_level_sentinels``.  Twin of -- and preferred
    over -- ``fabricate_missing_levels`` (#506), which fills with ``pd.NA``: a
    NULL on a declared index level is a DEFERRED SILENT DELETION, because
    ``groupby(dropna=True)`` removes the row in whichever aggregation runs
    first (CLAUDE.md "Grain Collapse" 3b; the ``u`` and ``condition`` notes in
    data_info.yml make the same argument for the same reason).

    Declaring a level here also licenses PROMOTION -- see
    :func:`_align_to_canonical_levels`.
    """
    spec = (_index_info_section().get("missing_level_sentinels") or {}).get(table_name)
    if not isinstance(spec, dict):
        return {}
    return {str(k): v for k, v in spec.items()}


def _empty_assembly(canonical_levels: list[str]) -> pd.DataFrame:
    """The frame of an assembly no country survived (GH #1456).

    Zero rows on the index a kept country would have had: ``country`` plus the
    table's canonical levels, or ``country`` alone for an unregistered table.
    A caller's ``groupby('country')`` then finds its level instead of raising
    ``KeyError``.  It has no columns, because no country built any to take them
    from.  Contract B degrades rather than raises, so this stays a return value,
    and the dropped countries stay in ``attrs``.
    """
    names = ["country", *canonical_levels]
    return pd.DataFrame(
        index=pd.MultiIndex.from_arrays([[] for _ in names], names=names))


def _rename_index_levels(df: pd.DataFrame, aliases: dict[str, str],
                         country: str, table_name: str) -> pd.DataFrame:
    """Rename this country's index levels to their canonical names (GH #569).

    A no-op when the frame declares no aliased level.  If BOTH the alias and
    its canonical target are already present the rename is skipped and warned
    about -- renaming would produce two levels with one name, and the country
    means something by the distinction that this table does not know.
    """
    if not aliases or df.index.names is None:
        return df
    names = list(df.index.names)
    todo = {src: dst for src, dst in aliases.items() if src in names}
    if not todo:
        return df
    clash = [src for src, dst in todo.items() if dst in names]
    if clash:
        warnings.warn(
            f"{table_name}: {country} carries both an aliased index level and "
            f"its canonical target {[(c, todo[c]) for c in clash]}; the rename "
            f"was skipped (it would create duplicate level names). The frame "
            f"keeps its own index shape."
        )
        return df
    return df.rename_axis(index=todo)


def _align_to_canonical_levels(
    df: pd.DataFrame, canonical_levels: list[str], sentinels: dict[str, Any],
    country: str, table_name: str, report: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Give *df* every canonical level for which a sentinel is declared.

    Three branches per declared level, in this order:

    1. **already an index level** -- nothing to do;
    2. **present as a COLUMN** -- promoted into the index, with nulls filled by
       the sentinel.  Lossless, and strictly better than fabricating a sentinel
       on top of real values: Mali, Nigeria and Tanzania each report a genuine
       harvest unit in a ``u`` column rather than in the index, and promoting it
       is what keeps them in the assembly instead of excluded;
    3. **absent entirely** -- fabricated as a constant sentinel level.

    Never ``pd.NA``: every value written here is the declared string sentinel,
    because a null on a declared index level is deleted by the next ``groupby``.

    **Branch 3 cannot make the index non-unique; BRANCH 2 CAN.**  An earlier
    version of this docstring claimed neither could, and that was wrong in the
    dangerous direction.  Adding a *constant* level distinguishes nothing, so it
    refines nothing and collides with nothing -- branch 3 is structurally safe.
    Promotion is not: a column holding BOTH a null (filled with the sentinel)
    and the LITERAL sentinel value maps two otherwise-identical rows onto one
    index tuple.  Re-measured cold on 2026-10-23 (``Country(c).<table>()``):
    no ``crop_production`` ``u`` column holds both -- Mali (1,910 null) and
    Tanzania (2,395 null; 19 since GH #637's Tanzania fix, PR #1263) carry no
    literal ``'Unknown'``, Nigeria carries
    13,138 literal and no null -- and Mali's ``plot_inputs`` ``u`` is all
    literal (108,171 ``'Unknown'``, 0 null, since GH #1118).  But Nigeria's
    ``plot_inputs`` ``u`` IS in that state (5,546 null, 178 literal
    ``'Unknown'``); no two of its rows collided on promotion (96,620 rows in,
    96,620 assembled).  So whether a collision occurs is a fact about the data,
    not a property of the code, and it can change with any wave.

    So the collision is GUARDED rather than assumed away: a non-unique index
    after ``set_index`` is routed through :func:`_collapse_duplicate_index`, the
    same audited collapse the core uses, which files a grain report and raises
    ``GrainCollapseError`` under ``LSMS_GRAIN_STRICT`` when the colliding rows
    disagree.  Never a silent collapse, and never a silent pass-through of a
    non-unique index into ``pd.concat``.

    Reporting.  With ``report`` supplied, what happened is recorded there and
    :meth:`Feature.__call__` emits ONE aggregated warning per call and puts the
    record on ``df.attrs['canonical_alignment']`` -- the same Contract-B shape
    ``labels=`` degradation uses.  Per-country warnings would fire a dozen
    times on every ``Feature('crop_production')()`` for behaviour the config
    explicitly asks for, and a warning nobody reads is how #323 survived its
    first fix.  With ``report`` omitted (direct callers, tests) it warns
    per-country instead, so the helper still describes itself.
    """
    if not canonical_levels or not sentinels:
        return df
    names = list(df.index.names)
    if any(n is None for n in names):
        # An unnamed level cannot be round-tripped through reset_index /
        # set_index, and a frame that reached here unnamed has a bigger problem
        # than a missing sentinel (the #325 collapse warning covers it).
        return df
    todo = [lvl for lvl in canonical_levels
            if lvl in sentinels and lvl not in names]
    if not todo:
        return df

    flat = df.reset_index()
    promoted, fabricated = [], []
    for lvl in todo:
        sentinel = sentinels[lvl]
        if lvl in flat.columns:
            col = flat[lvl]
            if isinstance(col.dtype, pd.CategoricalDtype):
                col = col.astype(object)
            filled = col.where(col.notna(), sentinel)
            n_filled = int(col.isna().sum())
            flat[lvl] = filled
            promoted.append((lvl, n_filled))
        else:
            flat[lvl] = sentinel
            fabricated.append(lvl)
    out = flat.set_index(names + todo)
    out.attrs = dict(df.attrs)  # single-input ops keep attrs; be explicit anyway
    if promoted and not out.index.is_unique:
        # A promoted column held a null AND the literal sentinel on rows that are
        # otherwise identical -- the one way this function can collide.  Route it
        # through the SAME audited collapse the core uses so a destructive
        # collapse is reported (and fatal under LSMS_GRAIN_STRICT) rather than
        # shipping a silently non-unique Feature index.  `attrs` are re-attached
        # because `groupby().agg()` is not a single-input op.
        collapsed = _collapse_duplicate_index(out, table_name, country)
        pairing = collapsed.attrs.get(PAIRING_ATTR)
        collapsed.attrs = dict(out.attrs)
        if pairing is not None:
            collapsed.attrs[PAIRING_ATTR] = pairing
        n_lost = len(out) - len(collapsed)
        if report is not None:
            report.setdefault("promotion_collisions", {})[country] = {
                lvl: sentinels[lvl] for lvl, _ in promoted}
        else:
            warnings.warn(
                f"{table_name}: promoting {[lvl for lvl, _ in promoted]} for "
                f"{country} made the index NON-UNIQUE -- the column holds both "
                f"nulls (filled with the sentinel) and the literal sentinel "
                f"value, so {n_lost} row(s) collided onto an existing key. "
                f"Collapsed through the audited core collapse; any destructive "
                f"loss is reported separately as a GrainCollapseWarning."
            )
        out = collapsed
    if report is not None:
        if promoted:
            report.setdefault("promoted", {})[country] = {
                lvl: n for lvl, n in promoted}
        if fabricated:
            report.setdefault("fabricated", {})[country] = {
                lvl: sentinels[lvl] for lvl in fabricated}
        return out
    if promoted:
        warnings.warn(
            f"{table_name}: promoted column(s) "
            f"{[lvl for lvl, _ in promoted]} to index level(s) for {country} "
            f"(canonical index levels carried as columns); "
            f"{ {lvl: n for lvl, n in promoted} } null value(s) filled with the "
            f"declared sentinel."
        )
    if fabricated:
        warnings.warn(
            f"{table_name}: {country} does not record "
            f"{fabricated}; added as constant sentinel index level(s) "
            f"{ {lvl: sentinels[lvl] for lvl in fabricated} } so the frame keeps "
            f"the canonical shape. No rows were added, removed or collapsed."
        )
    return out


def _select_kept_shape(
    frames: list[pd.DataFrame], canonical_levels: list[str],
) -> tuple[list[pd.DataFrame], list[pd.DataFrame], tuple[Any, ...] | None]:
    """Choose the single index shape the assembly keeps.

    pandas cannot stack frames whose index DEPTH/NAMES differ into a named
    MultiIndex -- it falls back to an unnamed object index, collapsing the WHOLE
    feature (issue #512).  So one shape has to win.  The rule, in order:

    1. the CANONICAL shape (``['country'] + canonical_levels``) if any frame has
       it -- a country that moves TOWARD the declared index must never be the one
       excluded, which is exactly the regression this fixes (a Malawi frame that
       gained the canonical ``condition`` level lost 131,379 rows to the
       pre-#775 rule);
    2. otherwise the shape carried by the most frames (the historical "modal"
       rule, kept for features with no ``index_info`` entry);
    3. ties broken by total ROWS, then
    4. by the shape's level names -- the lexicographically smallest tuple.

    Steps 3-4 are what make this independent of the ORDER the caller listed the
    countries in.  ``Counter.most_common`` breaks a tie by insertion order, so
    ``Feature(f)(['A','B','C'])`` and ``Feature(f)(['C','B','A'])`` returned
    different countries for the same data (GH #775).

    Returns ``(kept, dropped, winning_shape)``; ``winning_shape`` is ``None``
    when every frame already agrees (nothing to choose).
    """
    if len(frames) <= 1:
        return frames, [], None
    shape_of = lambda f: tuple(f.index.names)
    shapes = {shape_of(f) for f in frames}
    if len(shapes) == 1:
        return frames, [], None

    canonical_shape = tuple(["country"] + list(canonical_levels)) if canonical_levels else None
    if canonical_shape is not None and canonical_shape in shapes:
        winner = canonical_shape
    else:
        stats: dict[tuple[Any, ...], list[int]] = {}
        for f in frames:
            s = shape_of(f)
            acc = stats.setdefault(s, [0, 0])
            acc[0] += 1
            acc[1] += len(f)
        # Sort key: most frames, then most rows, then the SMALLEST level-name
        # tuple (negated ranks so a single `min` expresses all three, and so
        # the third criterion is a genuine lexicographic minimum rather than
        # whichever way `max` happened to fall).
        def _rank(s: tuple[Any, ...]) -> tuple[Any, ...]:
            n_frames, n_rows = stats[s]
            return (-n_frames, -n_rows,
                    tuple("" if n is None else str(n) for n in s))
        winner = min(stats, key=_rank)
    kept = [f for f in frames if shape_of(f) == winner]
    dropped = [f for f in frames if shape_of(f) != winner]
    return kept, dropped, winner


def _fabricates_missing_levels(table_name: str) -> bool:
    """Whether *table_name* opts into NaN-fabrication of missing canonical
    levels (``Index Info: fabricate_missing_levels`` in data_info.yml).

    When True, ``_harmonize_country_frame`` adds any missing canonical index
    levels to a reduced-index country as a ``pd.NA`` level (so every country
    shares the full canonical shape and is KEPT), instead of leaving it reduced
    to be modal-excluded.  Use only where the reduced shape is legitimate
    variation -- e.g. interview_date's single-visit countries vs per-visit
    EHCVM ones (#506).
    """
    info_path = files("lsms_library") / "data_info.yml"
    with open(info_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    lst = data.get("Index Info", {}).get("fabricate_missing_levels", []) or []
    return table_name in lst


# Tables whose measure columns are ADDITIVE across a dropped recall/visit level.
# When collapsing the duplicate index left after dropping that level, these must
# be SUMMED (a row SELECTION undercounts the cross-country total).
# Motivating case (GH #501): GhanaLSS food_acquired carries a per-visit level
# (~12 repeated visits over a month); CONTENTS.org states the visits are summed.
# Selecting one visit's row there silently kept only ~48% of total Quantity.
#
# This is the ONE reduction policy core keeps (see the NO-AGGREGATION-IN-CORE
# contract in SkunkWorks/grain_aggregation_policy.org and D1 of
# slurm_logs/DESIGN_grain_collapse_sites_2026-07-13.org).  It is legitimate only
# where the sum is provably LOSSLESS for the named column.  It is read from BOTH
# collapse sites: _collapse_duplicate_index below (Feature, cross-country) and
# country._normalize_dataframe_index (Country, per-table) -- so a table listed
# here is summed consistently on both access paths.  Do NOT add a column here to
# paper over a broken identifier or a missing index level: duplicates on a
# declared index usually mean the GRAIN IS WRONG, and a reducer would only put a
# signature on the corpse (D1).  Add a column only when the sum reconstructs
# exactly the quantity the coarser grain is DEFINED as.
#
# assets (GH #323): Nigeria W2's `sect5b_plantingw2` is a PER-UNIT ROSTER -- one
# row per individual unit owned, enumerated by `item_seq` (1..15), each with its
# own reported Value.  The canonical assets grain is (t, i, j), so those rows
# arrive as duplicates and the collapse kept ONE UNIT and discarded the rest:
# N576,299,043 true -> N429,001,558 kept -> N147,297,485 (25.6%) DESTROYED, in
# EACH of t=2012Q3 and t=2013Q1.  Summing Value is exactly lossless: the value of
# a household's holding of item j IS the sum over the units it owns (hh 10001
# owns 4 beds worth 7000+3000+6000+5000 = 21,000).
#   * `Quantity` must stay SELECTED: it comes from the SEPARATE, already-clean
#     sect5a grid (one row per (i, j)) and the wave's `dfs:` merge REPEATS it
#     across the item_seq rows -- verified, 0 groups where it varies.  Summing it
#     would multiply the unit count by itself (4 beds -> 16).
#   * `Age` also stays SELECTED.  It is genuinely per-unit (it varies within
#     7,029 groups), so NO reducer is lossless at (t, i, j) -- the four beds are
#     10, 6, 10 and 6 years old and that fact cannot be carried by one row.  The
#     collapse keeps the age of the most complete unit row (GH #871; it used to
#     be unit #1's, by per-column `first()`).  Retaining the detail needs the `item_seq` level to
#     survive, which it currently cannot: the extra idxvar is dropped by the
#     `dfs:` merge in Wave.grab_data (#323 Site 4), and Nigeria's other waves
#     have no item_seq column to declare.  Tracked as a residual, not fixed here;
#     the Age loss is now REPORTED rather than silenced (see the residual re-audit
#     in _collapse_duplicate_index and country._normalize_dataframe_index).
#
# WHERE THIS DEPARTS FROM THE RECORDED PRESCRIPTION, AND WHY.
# `Nigeria/_/data_scheme.yml` on the (unmerged) #625 branch carries a "KNOWN OPEN
# DEFECT" note that diagnoses all of the above correctly and then prescribes TWO
# edits: (1) `data_info.yml : index_info assets -> (t, i, j, item_seq)` and
# (2) this dict entry, with "Age wants mean".  Only (2) is done here.  Both
# departures were checked, not assumed:
#
#   * (1) IS INERT TODAY.  Declaring `item_seq` in Nigeria 2012-13's `assets`
#     idxvars AND in its `final_index` was measured cold (2026-07-21): the frame
#     comes back with index ['i','t','j'] regardless -- identical rows and
#     identical Value -- because the `dfs:` merge drops the extra idxvar before
#     `final_index` is applied (#323 Site 4).  Nigeria cannot EMIT `item_seq` at
#     all, so promoting it to canonical would make `item_seq` a level no country
#     supplies: `have_all_canonical` would go False for all 25 assets countries,
#     silently disabling the canonical level-reordering guard (GH #498), and
#     _collapse_duplicate_index would never fire -- making entry (2) dead code.
#     The note's own reasoning ("item_seq is exactly the missing level") is right
#     about the DATA and wrong about the PLUMBING.  Site 4 has to be fixed first.
#   * "Age wants mean" is superseded by two decisions taken after that note was
#     written (both 2026-07-13): the grain contract's P2 -- every output cell
#     holds an OBSERVED value or NA, which a mean violates by construction
#     (tests/test_gh323_grain_contract.py) -- and the retirement of the last
#     aggregation in core, the cluster-GPS `.mean()` at Site 2, after which
#     SkunkWorks/grain_aggregation_policy.org "has no exception left in it".
#     A mean Age would reintroduce exactly the exception just retired.
_ADDITIVE_MEASURE_COLUMNS = {
    "food_acquired": ("Quantity", "Expenditure"),
    "assets": ("Value",),
}


def _reduce_food_price(table_name, columns):
    """A group that sums either food measure has no single quote (#2104)."""
    return (table_name == "food_acquired" and "Price" in columns
            and any(c in columns for c in _ADDITIVE_MEASURE_COLUMNS[table_name]))


def _numeric_additive_operands(df: pd.DataFrame, columns: list[str],
                               context: str) -> pd.DataFrame:
    """Prepare consumed text operands without changing numeric inputs (GH1499).

    Reuse pandas' numeric grammar, but never turn a nonmissing token into NA.
    This is a view for the existing sums, not a schema or categorical cast;
    the caller's frame, selection and audit still describe its original rows.
    See .coder/ledger/1499-numeric-additive-collapse.md §§3–5.
    """
    if df.index.is_unique:
        return df
    converted = {}
    for column in columns:
        values = df[column]
        if pd.api.types.is_numeric_dtype(values.dtype):
            continue
        textual = any(isinstance(value, (str, bytes)) for value in values)
        if isinstance(values.dtype, pd.CategoricalDtype):
            if not values.notna().any():
                textual = any(isinstance(value, (str, bytes))
                              for value in values.cat.categories)
        else:
            textual |= (pd.api.types.is_string_dtype(values.dtype)
                        and not pd.api.types.is_object_dtype(values.dtype))
        if not textual:
            # In particular, object-carried numbers can exceed the parser's
            # range or carry decimal precision. Keep their values and errors.
            continue
        message = (f"{context}: cannot aggregate {column!r}; "
                   "nonmissing additive values must be numeric")
        text_cells = values.map(lambda value: isinstance(value, (str, bytes)))
        mixed_objects = (pd.api.types.is_object_dtype(values.dtype)
                         and (values.notna() & ~text_cells).any())
        operands = values[text_cells] if mixed_objects else values
        try:
            numeric = pd.to_numeric(operands, errors="raise")
        except (TypeError, ValueError):
            raise ValueError(message) from None
        if (numeric.isna() & operands.notna()).any():
            # errors='raise' alone accepts empty text as newly missing.
            raise ValueError(message)
        if mixed_objects:
            # Parse only the text. Re-parsing native objects (e.g. Decimal)
            # can lose precision; ordinary Series inference preserves the
            # same native/text-converted numeric counterpart's carrier.
            parsed = iter(numeric)
            numeric = pd.Series(
                [next(parsed) if is_text else value
                 for value, is_text in zip(values, text_cells)],
                index=values.index, name=values.name)
        converted[column] = numeric
    if not converted:
        return df
    out = df.copy()
    for column, values in converted.items():
        out[column] = values
    return out


#: GH #2032, report only: ``attrs`` key of the record of summed groups whose
#: Quantity / Expenditure pair no single row of the group gave.
PAIRING_ATTR = "common_grain_pairing"
_PAIRING_KEY_CAP = 50


def _pairing_record(df: pd.DataFrame, levels: list) -> dict | None:
    """GH #2032: which summed groups pair a quantity with an amount that no row
    of the group recorded together.

    A row is *quantity-only* (a Quantity and no Expenditure), *amount-only* (the
    reverse) or *paired*.  Of the groups of two or more rows,
    ``quantity_with_amount_only`` counts those holding a quantity-only AND an
    amount-only row (the summed pair was given by no respondent), and
    ``pair_with_partial`` those holding a paired row and a partial one (the sum
    moves that row's unit value).  ``keys`` lists the first
    :data:`_PAIRING_KEY_CAP` keys of the first kind.  ``None`` when the frame
    lacks either column or no group has two rows.  Totals are unchanged; a unit-value fit on the summed
    frame is not a fit on the reports (use the native Country frame).
    """
    if not {"Quantity", "Expenditure"} <= set(df.columns):
        return None
    q = pd.to_numeric(df["Quantity"], errors="coerce").notna().to_numpy()
    e = pd.to_numeric(df["Expenditure"], errors="coerce").notna().to_numpy()
    flags = pd.DataFrame({"n": 1, "q_only": q & ~e, "e_only": e & ~q,
                          "pair": q & e}, index=df.index)
    g = flags.groupby(level=levels, observed=True, dropna=False, sort=False).sum()
    summed = g["n"] > 1
    disjoint = summed & (g["q_only"] > 0) & (g["e_only"] > 0)
    partial = summed & (g["pair"] > 0) & ((g["q_only"] + g["e_only"]) > 0)
    if not summed.any():
        return None
    record = {"groups_summed": int(summed.sum()),
              "quantity_with_amount_only": int(disjoint.sum()),
              "pair_with_partial": int(partial.sum())}
    if "t" in levels:
        waves = g.index.get_level_values("t").astype(str)
        by = pd.DataFrame({"quantity_with_amount_only": disjoint.to_numpy(),
                           "pair_with_partial": partial.to_numpy()}).groupby(
                               waves.to_numpy()).sum()
        record["by_wave"] = {str(w): {k: int(v) for k, v in row.items()}
                             for w, row in by.iterrows() if row.any()}
    keys = g.index[disjoint.to_numpy()]
    record["keys"] = [[None if pd.isna(x) else str(x)
                       for x in (k if isinstance(k, tuple) else (k,))]
                      for k in keys[:_PAIRING_KEY_CAP]]
    record["keys_truncated"] = bool(len(keys) > _PAIRING_KEY_CAP)
    record["levels"] = [str(x) for x in levels]
    return record


def _collapse_duplicate_index(df: pd.DataFrame, table_name: str,
                              country: str | None = None) -> pd.DataFrame:
    """Collapse duplicate index tuples left after dropping an extra index level.

    For additive-measure tables (GH #501) sum the additive columns; a
    unit-``Price`` column is blank on each summed row (price is per-unit, NOT
    additive, and a sum of quotes is no quote: ruling Q-2104 (c), 2026-12-20)
    and every other row keeps its own.  Every other column is SELECTED rather
    than reduced: GH #871
    serves the MOST COMPLETE OBSERVED ROW of the group (``most_complete_row``),
    where this used to serve a per-column ``groupby().first()`` composite that
    existed in no country's data.

    GH #323: this is the THIRD of the core collapses named in
    SkunkWorks/grain_aggregation_policy.org.  Like the one in
    ``country._normalize_dataframe_index`` it is audited before it destroys
    anything -- a Feature() assembly must not be a place where a country quietly
    loses rows that ``Country(name).table()`` would have returned -- and it must
    select by the same rule, so the two access paths agree.
    """
    # Lazy import: country.py imports _ADDITIVE_MEASURE_COLUMNS from here, so a
    # module-level import back would cycle.
    from .country import (_audit_index_collapse, _record_grain_report,
                          most_complete_row)
    from .derivations import (COLUMN as _DERIVATION_COLUMN,
                              union_keys_by_group_read as union_keys_by_group)

    additive = _ADDITIVE_MEASURE_COLUMNS.get(table_name)
    present = [c for c in (additive or ()) if c in df.columns]
    reduce_price = _reduce_food_price(table_name, df.columns)

    report = _audit_index_collapse(df, list(df.index.names))
    if report is not None and present and not report.get("unauditable"):
        # The additive SUM is lossless over the columns it RECONCILES -- the
        # measures themselves plus a ``Price`` that is blank on a summed row by
        # ruling (Q-2104 (c); the summed rows' quotes are the ruling's loss, not
        # the audit's) -- so re-audit on what it does NOT fix rather than
        # silencing wholesale.
        # `assets` carries a per-unit `Age` no reducer preserves at (t, i, j);
        # silencing the whole report would trade a recovered `Value` for a silent
        # `Age` destruction.  Kept identical to country._normalize_dataframe_index
        # so the two access paths agree (GH #323).
        reconciled = list(present)
        if reduce_price:
            reconciled.append("Price")
        # GH #871: on the additive branch `Derivation` is reconciled as well --
        # the union of the summed rows' keys keeps every one of them.  Only here;
        # on the selection branch the served row carries its own key.
        if _DERIVATION_COLUMN in df.columns:
            reconciled.append(_DERIVATION_COLUMN)
        residual = _audit_index_collapse(df.drop(columns=reconciled),
                                         list(df.index.names))
        if residual is None:
            report = None
        elif not residual.get("unauditable"):
            # An UNAUDITABLE residual is never silenced -- "we could not check" is
            # not "it is fine".
            report = dict(report, destroyed=residual["destroyed"],
                          conflicting_groups=residual["conflicting_groups"],
                          additive_reconciled=reconciled)
    if report is not None:
        report.update(country=country, table=table_name, wave=None,
                      site="Feature._harmonize_country_frame",
                      additive=bool(present))
        _record_grain_report(report)

    levels = list(df.index.names)
    # GH #871: SELECT one observed row per group for every column core does not
    # reduce.  The reduced columns are excluded from the completeness score
    # because their served value does not come from the selected row.
    reduced = set(present)
    if _DERIVATION_COLUMN in df.columns:
        # On BOTH branches: a library-computed provenance flag must not decide
        # which survey row is served.  Same rule as
        # country._normalize_dataframe_index (GH #871).
        reduced.add(_DERIVATION_COLUMN)
    if reduce_price:
        # Blank on a summed row below (Q-2104 (c)); excluded for the same reason
        # as the additive measures (@ligon, 2026-09-12).
        reduced.add("Price")
    out = most_complete_row(df, levels, exclude=reduced)
    if not present:
        return out
    # `min_count=1`, not a bare `sum`: an all-NA group must stay NA rather than
    # become a fabricated 0.0.  Same reducers as country._normalize_dataframe_index
    # -- the two sites read one policy dict and must apply it identically (#323).
    # `sum(min_count=1)` in its cython spelling -- ~400x faster on a large frame
    # with populated `attrs`, and identical to `_sum_min_count_1` TO WITHIN ONE
    # ULP (cython sums pairwise; 392 of 161,176 GhanaLSS 1998-99 groups differ at
    # max rel 4e-16, with totals, NA pattern and dtypes unchanged).  That is a
    # behaviour change #871 did not ask for; see the full note at
    # country._normalize_dataframe_index (GH #871).
    numeric = _numeric_additive_operands(
        df, present, f"{country or '?'}/{table_name}")
    grouped = numeric.groupby(level=levels, observed=True)
    sums = grouped[present].sum(min_count=1)
    overlay = {c: sums[c] for c in present}
    if _DERIVATION_COLUMN in df.columns:
        overlay[_DERIVATION_COLUMN] = union_keys_by_group(
            df[_DERIVATION_COLUMN], levels, out.index)
    if reduce_price:
        # Ruling Q-2104 (c): blank on a summed group, a one-row group's own
        # Price otherwise.  Same rule as country._normalize_dataframe_index.
        summed = grouped.size().reindex(out.index).to_numpy() > 1
        overlay["Price"] = out["Price"].mask(summed)
    out = out.assign(**overlay)
    pairing = _pairing_record(df, levels)
    if pairing is not None:
        out.attrs[PAIRING_ATTR] = pairing
    return out


def _harmonize_country_frame(
    df: pd.DataFrame, canonical_levels: list[str], country: str, table_name: str,
    fabricate_missing: bool = False,
    aliases: dict[str, str] | None = None,
    sentinels: dict[str, Any] | None = None,
    alignment_report: dict[str, Any] | None = None,
    preserve_reports: bool = False,
    required_columns: tuple[str, ...] = (),
) -> pd.DataFrame:
    """Coerce a single country's frame toward the canonical shape before concat.

    Defensive net for cross-country assembly (GH #325): a stray extra index
    level or an all-NaN leaked column on ONE country otherwise makes
    ``pd.concat`` fall back to an unnamed object index of stringified tuples
    for the WHOLE feature.  This drops nonrequired all-NaN columns and removes index
    levels that are not part of the canonical index (only when every
    canonical level is present, so legitimately-reduced frames are left
    alone).

    By default it never fabricates missing levels.  When ``fabricate_missing``
    (a per-feature opt-in, #506), any canonical level absent from this country's
    index is added as a ``pd.NA`` level so reduced-index countries share the
    full canonical shape and are KEPT (rather than modal-excluded in __call__).

    ``aliases`` (``Index Info: level_aliases``, GH #569) renames a country's own
    level names to the canonical ones FIRST -- ``plot_id`` -> ``plot``, ``crop``
    -> ``j`` -- so alignment can proceed by name.  ``sentinels``
    (``Index Info: missing_level_sentinels``) then gives the frame any declared
    canonical level it still lacks, promoting it from a COLUMN where the country
    has one and otherwise fabricating a constant sentinel.  Both run before the
    all-NaN column drop and the #498 reorder, so a promoted column is never
    dropped as "all NaN" and the reorder sees the finished level set.
    """
    if not isinstance(df, pd.DataFrame) or df.empty:
        return df

    # Canonical NAME harmonization (#569), then canonical LEVEL-SET alignment.
    # Order matters: aliasing first, or `_align_to_canonical_levels` would see
    # `plot` as missing on a country that spells it `plot_id` and fabricate a
    # sentinel on top of a level that is right there.
    df = _rename_index_levels(df, aliases or {}, country, table_name)
    df = _align_to_canonical_levels(
        df, canonical_levels, sentinels or {}, country, table_name,
        report=alignment_report)

    # Drop columns that are entirely missing (e.g. a `date`/`v` column left
    # populated only on other countries).  Concat re-introduces them as NaN
    # where another country supplies values, so no information is lost.
    # Even a wholly unknown conversion or standard error is part of the
    # acquisition view's contract. The native columns travel with it.
    # GH #2212 (ruling S1 b): a convention the producer does not state is NA,
    # and that NA must stay visible on a pooled frame too.
    # GH #2471: a required field is part of the served schema even when
    # no other country contributes values. Keep its dtype and position.
    keep = set(required_columns)
    if table_name == "consumption":
        keep.update(_CONSUMPTION_CONVENTIONS)
    elif table_name == "plantings":
        # GH #2575. Both fields belong to the common schema. A survey
        # with only stand or share questions marks them optional locally
        # so its typed blanks are valid even when selected on its own.
        keep.update(("PlotAreaPlanted", "AreaUnit"))
    all_nan = [] if preserve_reports else [c for c in df.columns
                                           if c not in keep and df[c].isna().all()]
    if all_nan:
        warnings.warn(
            f"{table_name}: dropping all-NaN column(s) {all_nan} from {country} "
            "before cross-country concat"
        )
        df = df.drop(columns=all_nan)

    # Remove undeclared extra index levels so every country shares the same
    # MultiIndex names.  Only act when all canonical levels are present and
    # there is at least one extra (keeps single-country reductions intact).
    if canonical_levels and isinstance(df.index, pd.MultiIndex):
        names = list(df.index.names)
        # Opt-in (#506): fabricate any missing canonical level as a pd.NA index
        # level so a legitimately-reduced country keeps the full canonical shape
        # (and is KEPT, not modal-excluded).  E.g. interview_date single-visit
        # countries gain visit=NaN to stack with per-visit EHCVM countries.
        missing = [lvl for lvl in canonical_levels if lvl not in names]
        if fabricate_missing and missing:
            flat = df.reset_index()
            for lvl in missing:
                flat[lvl] = pd.NA
            df = flat.set_index(names + missing)
            names = list(df.index.names)
        have_all_canonical = all(lvl in names for lvl in canonical_levels)
        if have_all_canonical or preserve_reports:
            # Put the canonical levels in canonical ORDER (then any extras).  Do
            # this even when there is no extra level to drop, so that the
            # positional set_names in __call__ aligns levels by MEANING, not
            # position: a country whose per-country index is correctly *named*
            # but *ordered* e.g. [i, t, v] would otherwise have its t/v/i values
            # scrambled under the canonical [t, v, i] labels (GH #498).
            ordered = [lvl for lvl in canonical_levels if lvl in names] + \
                      [n for n in names if n not in canonical_levels]
            if ordered != names:
                try:
                    df = df.reorder_levels(ordered)
                    names = ordered
                except (ValueError, TypeError):
                    pass
            # Remove undeclared extra index levels so every country shares the
            # same MultiIndex names (keeps single-country reductions intact).
            extra = [n for n in names if n not in canonical_levels]
            if extra and len(names) > len(extra):
                if preserve_reports:
                    # Keep e.g. visit as a column. Two visits can use
                    # different evidence and their SEs cannot be summed.
                    return df.reset_index(level=extra)
                warnings.warn(
                    f"{table_name}: dropping extra index level(s) {extra} from "
                    f"{country} before cross-country concat"
                )
                df = df.droplevel(extra)
                if not df.index.is_unique:
                    df = _collapse_duplicate_index(df, table_name, country)

    return df


# Derived tables and the source table they require in data_scheme.yml
_DERIVED_SOURCE = {
    'household_characteristics': 'household_roster',
    'food_expenditures': 'food_acquired',
    'food_prices': 'food_acquired',
    'food_quantities': 'food_acquired',
}

# Crop costs also require country rules, so plot_inputs alone cannot
# identify providers through the single-source map.
_DERIVED_FEATURES = frozenset(_DERIVED_SOURCE) | {_crop_expenditures.TABLE}


def _discover_countries_for_table(table_name: str) -> list[str]:
    """Find all countries whose data_scheme.yml declares the given table.

    For derived tables (e.g. household_characteristics), discovers
    countries that have the source table (e.g. household_roster).
    """
    if table_name == _crop_expenditures.TABLE:
        # GH #2395: calculated, and only where the country's rules file exists.
        return _crop_expenditures.countries()
    # If this is a derived table, look for its source instead
    lookup_name = _DERIVED_SOURCE.get(table_name, table_name)

    countries_dir = Path(countries_root())
    entries = os.listdir(countries_dir)
    result = []
    for name in sorted(entries):
        # The registration predicate countries() and Country() share (GH #915).
        if not _is_registered(countries_dir, name, entries):
            continue
        scheme_path = countries_dir / name / "_" / "data_scheme.yml"
        with open(scheme_path, "r", encoding="utf-8") as f:
            data = load_yaml(f)
        if not isinstance(data, dict):
            continue
        scheme = data.get("Data Scheme", {})
        if isinstance(scheme, dict) and (table_name in scheme or lookup_name in scheme):
            result.append(name)
    return result


class Feature:
    """Assemble a single harmonized DataFrame for a table across countries.

    Parameters
    ----------
    table_name : str
        The table to load (e.g. ``'household_roster'``, ``'cluster_features'``).
    trust_cache : bool, optional
        If *True*, read existing cached parquets without validation (fast).
        Can be overridden per-call. Default ``False``.
    provider : optional, keyword-only
        A source whose ``bind(table_name)`` returns a table with
        ``fit_id``, ``description``, ``countries``, ``columns`` and a ``read``
        method. Binding happens once. That table owns the entire query,
        including the country index, currency and any additional options.
        Saved fits read their own evidence. The live food ladder uses
        country assembly. Neither accepts cache overrides or a numeraire.

    Examples
    --------
    >>> import lsms_library as ll
    >>> roster = ll.Feature('household_roster')
    >>> roster.countries          # which countries have this table
    >>> df = roster(['Mali', 'Uganda'])  # load specific countries
    >>> df = roster()                    # load all available countries
    >>> df = roster(trust_cache=True)    # fast read from cache
    """

    def __init__(self, table_name: str, trust_cache: bool = False,
                 *, provider: Any = None) -> None:
        self.table_name = table_name
        self.trust_cache = trust_cache
        self._countries: list[str] | None = None
        self._bound = None
        if provider is not None:
            if trust_cache:
                raise TypeError("trust_cache=True is unavailable with a provider")
            self._bound = provider.bind(table_name)
            if self._bound is None:
                raise ValueError(f"Provider did not bind feature {table_name!r}")

    def __repr__(self) -> str:
        if self._bound is not None:
            if self._bound.fit_id is None:
                return f"Feature({self.table_name!r}, provider=<live>)"
            return f"Feature({self.table_name!r}, provider=<fit_id={self._bound.fit_id!r}>)"
        return f"Feature({self.table_name!r})"

    def __getattribute__(self, name: str) -> Any:
        # Proxy the per-feature docstring from a representative Country method so
        # `Feature('food_expenditures').__doc__` mirrors
        # `Country(...).food_expenditures.__doc__` (GH #508).  Built lazily on
        # first access and cached; the class docstring is left intact.
        if name == "__doc__":
            cached = object.__getattribute__(self, "__dict__").get("_proxied_doc", _UNSET)
            if cached is not _UNSET:
                return cached
            doc = object.__getattribute__(self, "_build_proxied_doc")()
            object.__getattribute__(self, "__dict__")["_proxied_doc"] = doc
            return doc
        return object.__getattribute__(self, name)

    def _build_proxied_doc(self) -> str | None:
        """The underlying ``Country(...).<table>`` docstring, prefixed with the
        cross-country contract.  Falls back to the class docstring on any error."""
        if self._bound is not None:
            return self._bound.description
        try:
            from . import Country
            ctries = self.countries
            if not ctries:
                return type(self).__doc__
            base = getattr(Country(ctries[0]), self.table_name).__doc__ or ""
            return (
                f"Cross-country Feature for {self.table_name!r} -- mirrors "
                f"``Country(...).{self.table_name}`` with *waves* -> *countries* "
                f"(prepends a ``country`` index level; cross-country defaults "
                f"differ, e.g. ``currency='index'``).\n\n{base}"
            )
        except Exception:
            return type(self).__doc__

    @property
    def countries(self) -> list[str]:
        """Countries available from the bound table or country data schemes."""
        if self._bound is not None:
            return list(self._bound.countries)
        if self._countries is None:
            self._countries = _discover_countries_for_table(self.table_name)
        return self._countries

    @property
    def columns(self) -> list[str]:
        """Guaranteed columns from the bound table or global data_info.yml."""
        if self._bound is not None:
            return list(self._bound.columns)
        all_columns = _load_global_columns()
        table_cols = all_columns.get(self.table_name, {})
        return [
            col for col, meta in table_cols.items()
            if isinstance(meta, dict) and meta.get("required", False)
        ]

    def _attach_carried_attrs(self, result: pd.DataFrame,
                              captured: dict[str, dict[str, Any]]) -> None:
        """Re-attach every ``attrs`` carrier to the assembled frame (GH #873).

        Population (GH #603/#601), recall (GH #851) and derivations
        (``SkunkWorks/derived_values.org``) all die at the cross-country
        ``concat`` -- their records differ by design, so it lands in the ``{}``
        case -- and each ships its own ``merge_attrs``.  This walks
        :data:`_ATTRS_CARRIERS` and calls them; a fourth carrier is one entry
        there and no code here.

        Only the countries actually present in *result* contribute: a frame
        dropped by the modal-index-shape filter above is not in the answer, so
        it must not be in the answer's metadata or in the warning.

        Each carrier is attached under its own ``try``, so one broken record
        cannot suppress the others.  A metadata annotation must never break a
        data call -- the same rule ``population.attach`` obeys on the Country
        side -- but the failure is LOUD: a silently absent record is
        indistinguishable from a homogeneous pool, which is the one thing this
        must not look like.

        Population comparability is reported here. Market fallback is reported
        by the caller once its record has been attached. Warnings for recall
        and derivations were considered and declined on 2026-09-11 (``derived_values.org``
        §"No warning at pooling time"): at that level the ``attrs`` summary is
        itself the signal, and a warning would repeat it as noise.
        """
        try:
            kept = set(result.index.get_level_values("country").unique())
        except Exception as exc:
            # Deliberately broader than the (KeyError, ValueError) this used to
            # catch: that pair sat INSIDE an outer `except Exception` that also
            # covered this line, and the outer one is now per-carrier.  Never
            # let working out WHICH countries are kept break a data call --
            # but say so (the docstring's LOUD rule): falling back to every
            # captured country can over-report a dropped one.
            warnings.warn(
                f"{self.table_name}: could not read the country level to decide "
                f"which attrs records to re-attach ({type(exc).__name__}: "
                f"{exc}); re-attaching all {len(captured)} captured records")
            kept = set(captured)
        in_answer = [v for k, v in captured.items() if k in kept]

        for carrier in _ATTRS_CARRIERS:
            sources = [{k: src[k] for k in carrier.keys if k in src}
                       for src in in_answer]
            try:
                carrier.attach(result, sources)
            except Exception as exc:
                warnings.warn(
                    f"{self.table_name}: could not attach the {carrier.name} "
                    f"record ({type(exc).__name__}: {exc}). The result is "
                    f"unaffected, but df.attrs[{carrier.name!r}] may be "
                    f"incomplete"
                    + (" and no comparability warning was computed."
                       if carrier.name == "population" else ".")
                )
                continue
            if carrier.name != "population":
                continue
            try:
                report = _population.pool_report(
                    _population.records_from_attrs(result), self.table_name)
            except Exception as exc:
                warnings.warn(
                    f"{self.table_name}: could not attach the population record "
                    f"({type(exc).__name__}: {exc}). The result is unaffected, but "
                    f"df.attrs['population'] may be incomplete and no comparability "
                    f"warning was computed."
                )
                continue
            if report:
                warnings.warn(report,
                              _population.PopulationHeterogeneityWarning,
                              stacklevel=3)

    def __call__(self, countries: list[str] | None = None, trust_cache: bool | None = None,
                 currency: str | None = 'index', numeraire: str | None = None,
                 **kwargs: Any) -> pd.DataFrame:
        """Load and concatenate data across countries.

        Parameters
        ----------
        countries : list of str, optional
            Countries to include. Defaults to all available countries.
        trust_cache : bool, optional
            If *True*, read existing cached parquets without validation.
            Defaults to the instance-level setting from ``__init__``.
        currency : {'index', 'column', None}, optional
            Attach the ISO 4217 currency code to monetary tables.  Defaults to
            ``'index'`` here (cross-country stacking is exactly where mixed
            currencies are silently incommensurable) -- unlike single-country
            ``Country(...)`` calls, which default to ``None``.  A no-op for
            non-monetary tables (there is nothing to label).  See
            :func:`lsms_library.currency.attach_currency`.
        numeraire : str, optional
            Convert monetary columns to a comparable basis -- a target column of
            ``conversion_factors.org`` (e.g. ``'PPP-2017'``).  Supersedes
            ``currency`` (the converted frame is labelled with the target).
            If the table has no monetary columns, warn once with
            ``NumeraireUnavailableWarning`` and leave all amounts unchanged. See
            :func:`lsms_library.conversion.convert`.
        **kwargs
            Any other per-feature option the underlying
            ``Country(...).<table>`` method accepts (e.g. ``market``,
            ``labels``, ``units``, ``age_cuts``) is forwarded to each country
            (GH #508 -- ``Feature`` mirrors the ``Country`` method interface,
            swapping *waves* -> *countries*).  ``market`` adds an ``m`` index
            level across countries, in place of ``v`` on a household table and
            beside ``v`` on a cluster-grain table (``cluster_features``,
            ``community_prices``; GH #1909).  A table-gated option the table
            does not take (``units=`` on ``shocks``, ``basis=`` off
            ``food_expenditures``, ...) or an invalid value of one
            (``basis='bogus'``, ``labels=5``) is refused before any country is
            built, with the exception ``Country(...).<table>`` raises (GH
            #1911).  A name no country's method accepts at all (``foo=1``) is
            ignored with a warning.

        Returns
        -------
        pd.DataFrame
            DataFrame with a ``country`` index level prepended.  A call no
            country survives returns zero rows and no columns on the same
            index (GH #1456), so ``groupby('country')`` still works; ``attrs``
            names the countries a ``labels=`` or ``units=`` request dropped.
        """
        if "provider" in kwargs:
            raise TypeError("Pass provider= when constructing Feature")
        if self._bound is not None:
            if trust_cache:
                raise TypeError("trust_cache=True is unavailable with a provider")
            if numeraire is not None:
                raise TypeError("numeraire is unavailable with a provider")
            return self._bound.read(countries=countries, currency=currency, **kwargs)

        from . import Country

        # Reject an unknown / mistyped table name with a helpful error instead of
        # silently returning an empty DataFrame (e.g. Feature('food_expenditure')).
        # First, so a typo is named before anything about its kwargs.
        if not self.countries:
            import difflib
            sugg = difflib.get_close_matches(
                self.table_name, sorted(_all_known_features()), n=1
            )
            hint = f" Did you mean {sugg[0]!r}?" if sugg else ""
            raise ValueError(
                f"Unknown feature {self.table_name!r}: no country declares it and "
                f"it is not a runtime-derived table.{hint}"
            )
        # A table-gated kwarg the table does not take, or an invalid value,
        # is refused UP FRONT (GH #1911; GH #851 did this for period= alone).
        # Forwarding-by-signature would otherwise hand it to every country's
        # generated method, each would raise, and the broad per-country catch
        # below would turn one refusal into N "Failed to load" warnings and an
        # empty frame -- a caller error read as absence (GH #1546).  The rule
        # is the one the generated method applies, so the exception and
        # message are Country's.  Every Feature table is served by that method
        # (panel_ids / updated_ids are properties, not callable here).  It
        # runs before the currency= / numeraire= checks, as in the method, so
        # a request wrong on both counts names the same error either way.
        # Forward the values it RETURNS: it materializes a one-shot
        # valuation= / age_cuts= iterator, which every country then reads.
        gated = {k: v for k, v in kwargs.items() if k in _TABLE_GATED_KWARGS}
        checked = _check_table_kwargs(self.table_name, **gated)
        kwargs.update({k: checked[k] for k in gated})
        if checked["metrology"] is not None and self.table_name != _crop_expenditures.TABLE:
            raise TypeError("Pass provider= when constructing Feature to select a Metrology result")
        if checked["holdout"] is not None:
            checked["holdout"].require_countries()   # GH #2289
        if currency is not None and currency not in {'index', 'column'}:
            raise ValueError(
                f"currency must be 'index', 'column', or None; got {currency!r}"
            )
        monetary = is_monetary_table(self.table_name)
        if numeraire is not None and monetary:
            from .conversion import conversion_targets
            if numeraire not in conversion_targets():
                raise ValueError(
                    f"Unknown numeraire {numeraire!r}; available: {conversion_targets()}"
                )
        effective_trust_cache = trust_cache if trust_cache is not None else self.trust_cache
        period = kwargs.get("period")
        targets = countries if countries is not None else self.countries
        if checked["holdout"] is not None:
            # A country named and not read would withhold nothing, silently.
            # One that does not declare the table is not read either.
            targets = list(targets)
            checked["holdout"].require_read(c for c in targets if c in self.countries)
        if checked["units"] == "iu":
            # These are selections. Repeated country labels must not double
            # the totals, and all countries must see the same wave iterator.
            if isinstance(targets, (str, bytes)) or isinstance(kwargs.get("waves"), (str, bytes)):
                raise TypeError("Pass sequences of country and wave labels")
            targets = list(dict.fromkeys(targets))
            if kwargs.get("waves") is not None:
                kwargs["waves"] = list(kwargs["waves"])
        frames: list[pd.DataFrame] = []
        canonical_levels = _canonical_index_levels(self.table_name)
        if checked["view"] == "purchases":
            canonical_levels = canonical_levels + ["purchase_obs"]   # GH #2395
        required_levels = _required_index_levels(self.table_name)
        fabricate_missing = _fabricates_missing_levels(self.table_name)  # #506
        aliases = _level_aliases(self.table_name)                       # #569
        sentinels = _missing_level_sentinels(self.table_name)           # #569/#775
        # Structured record of every canonical level PROMOTED from a column or
        # FABRICATED as a sentinel, aggregated into one warning after the loop.
        alignment_report: dict[str, Any] = {}
        pairing_report: dict[str, Any] = {}   # GH #2032

        # A request for conversion can otherwise leave money such as labor
        # earnings in several currencies with no indication at all.
        if numeraire is not None and not monetary:
            warnings.warn(
                f"Feature({self.table_name!r}) has no declared monetary columns. "
                f"Nothing was converted to {numeraire!r}. Any amounts remain "
                "in each country's local currency.",
                NumeraireUnavailableWarning, stacklevel=2,
            )
        # On monetary tables numeraire supersedes currency.
        # Either way the output carries a `currency` index level (relabelled to
        # the basis token for numeraire), so widen the canonical index to keep it.
        use_numeraire = numeraire if monetary else None
        pass_currency = None if use_numeraire else (currency if monetary else None)
        if (use_numeraire is not None or pass_currency == 'index') and canonical_levels:
            canonical_levels = canonical_levels + [CURRENCY_LEVEL]
        # `market` (forwarded below) is applied by Country._add_market_index,
        # which DROPS the `v` level and inserts an `m` level.  Mirror that in the
        # canonical level list -- drop `v`, add `m` -- so (a) _harmonize_country_frame
        # can still reorder each frame to canonical order (with `v` gone, requiring
        # every *original* canonical level to be present would skip the reorder),
        # and (b) `expected_names` matches the real per-country nlevels, letting the
        # GH#326 set_names restoration fire instead of leaving a trailing unnamed
        # level (issue #511: food_prices(market='Region') -> [..., 's', None]).
        # EXCEPT on a cluster-grain table (canonical `v` and no `i`:
        # cluster_features, community_prices), where `v` is the unit and
        # _add_market_index keeps it (GH #1909).  Dropping it here would make
        # `v` an undeclared extra level, removed and collapsed to one row per
        # (t, m) by _harmonize_country_frame.
        # There `m` goes right after `v`, where Country puts it.  Household
        # tables keep the order they have always had here (`m` appended).
        keep_v = "v" in canonical_levels and "i" not in canonical_levels
        if kwargs.get("market") is not None and canonical_levels:
            if not keep_v:
                canonical_levels = [lvl for lvl in canonical_levels if lvl != "v"]
            if "m" not in canonical_levels:
                canonical_levels = _with_market_level(canonical_levels, keep_v)
        # This decides the table's grain once, from the declared index;
        # Country decides it per frame ('v' and no 'i').  A served frame whose
        # grain disagrees is refused by name in the loop below rather than left
        # to the kept-shape vote (see _check_market_grain).
        market_grain = None
        if kwargs.get("market") is not None and canonical_levels:
            market_grain = ("cluster" if keep_v else
                            "household" if "i" in canonical_levels else None)

        # Required identity is an opt-in contract, not a new canonical shape.
        # Keep the existing harmonizer and healthy-provider vote unchanged,
        # including food_expenditures' unregistered/optional-source shapes.
        if required_levels:
            if use_numeraire is not None or pass_currency == 'index':
                if CURRENCY_LEVEL not in required_levels:
                    required_levels.append(CURRENCY_LEVEL)
            if kwargs.get("market") is not None:
                if not keep_v:
                    required_levels = [lvl for lvl in required_levels if lvl != "v"]
                if "m" not in required_levels:
                    required_levels = _with_market_level(
                        required_levels, keep_v and "v" in required_levels)
        index_unavailable: dict[str, dict[str, Any]] = {}

        def _reject_missing_index(name: str, df: pd.DataFrame,
                                  allowed_missing: Mapping[str, Any]) -> bool:
            missing = [lvl for lvl in required_levels
                       if lvl not in df.index.names and lvl not in allowed_missing]
            if not missing:
                return False
            index_unavailable[name] = {
                "missing": missing, "required": list(required_levels),
                "index": list(df.index.names), "rows": len(df),
            }
            return True

        # Countries dropped because they cannot honour a labels=X request (no
        # curated column).  Accumulated and reported ONCE after the loop, with a
        # df.attrs marker -- distinct from genuine per-country build failures.
        labels_unavailable: list[str] = []
        # Same contract for units= (GH #828): countries whose food_acquired
        # lacks the column the requested basis needs (Price for the *price
        # modes) -- dropped, reported once, never concatenated as empties.
        units_unavailable: list[str] = []

        # Same contract for period= (GH #851), at the WAVE grain: {country:
        # [waves whose recall window is not established]}.  A country whose
        # other waves convert can be kept, restricted to those waves. The
        # final warning reports survival from the actual assembled result.
        period_unavailable: dict[str, list[str]] = {}

        # The metadata records each country's frame arrived with: population
        # (GH #603), recall (GH #851) and derivations -- see _ATTRS_CARRIERS
        # above for the rule that makes this capture load-bearing rather than
        # belt-and-braces, and GH #873 for the two that used to be dropped.
        # Captured HERE, before _harmonize_country_frame / pd.concat, and
        # re-attached after assembly for the KEPT frames only -- so `attrs`
        # describes what the caller actually receives.
        captured_attrs: dict[str, dict[str, Any]] = {}
        parcel_receipts = {}
        # Unlike the attrs carriers, expenditure coverage describes an
        # acquisition read and can be meaningful even with no output rows.
        # Keep it off concat operands so it cannot disrupt ordinary attrs.
        disclose = self.table_name == "food_expenditures"
        food_coverage: dict[str, dict] = {}
        empty_food_coverage: dict[str, dict] = {}
        empty_iu_coverage = {}

        for name in targets:
            try:
                c = Country(name, trust_cache=effective_trust_cache)
                method = getattr(c, self.table_name)
                # Build the per-country call: currency/numeraire with the monetary
                # gating above, plus any extra per-feature kwargs (market, labels,
                # units, age_cuts, ...) this country's generated method actually
                # accepts -- mirroring the Country(...).<table> interface (GH #508).
                call_kwargs: dict[str, Any] = {}
                if use_numeraire is not None:
                    call_kwargs["numeraire"] = use_numeraire
                elif pass_currency is not None:
                    call_kwargs["currency"] = pass_currency
                accepted = _method_parameters(method)
                for key, val in kwargs.items():
                    if key in accepted:
                        call_kwargs[key] = val
                    elif val is not None:
                        warnings.warn(
                            f"{self.table_name}: {name}'s method does not accept "
                            f"{key!r}; ignored for this country"
                        )
                with (_coverage_handoff(c if disclose else None) as coverage_slot,
                      _defer_market_fallback_warning()):
                    if period is None:
                        df = method(**call_kwargs)
                    else:
                        with _period_handoff(c, self.table_name, period) as handoff:
                            try:
                                df = method(**call_kwargs)
                            except PeriodUnavailableError as e:
                                # Preserve strict Country dispatch and its full
                                # inference universe. Finish this SAME unconverted
                                # read; never re-call the method with period=None
                                # or a smaller wave set.
                                period_unavailable[name] = sorted(e.unavailable)
                                if not e.convertible:
                                    continue
                                continuation = _take_period_continuation(handoff, e)
                                if continuation is None:
                                    # A foreign/custom error supplied no matching
                                    # same-call result. Refuse, never retry/serve an
                                    # unscaled frame as converted.
                                    raise
                                try:
                                    df = continuation()
                                finally:
                                    del continuation
                                df = _convert_convertible_waves(
                                    df, name, self.table_name, period, e.convertible,
                                    known_waves=c.waves, unavailable=e.unavailable)
                counts = coverage_slot.get("counts") if coverage_slot is not None else None
                if not isinstance(df, pd.DataFrame) or df.empty:
                    if (isinstance(df, pd.DataFrame) and "iu_coverage" in df.attrs
                            and self.table_name == "food_quantities" and checked["units"] == "iu"):
                        empty_iu_coverage[name] = df.attrs["iu_coverage"]
                        continue
                    warnings.warn(
                        f"No data for {self.table_name} in {name}"
                    )
                    if counts and isinstance(df, pd.DataFrame):
                        covered = _result_coverage(df, counts, excluded=period_unavailable.get(name, ()))
                        if covered:
                            empty_food_coverage[name] = covered
                    continue
                if market_grain is not None:
                    _check_market_grain(df, market_grain, name, self.table_name)
                if required_levels:
                    # Check before harmonization can project/collapse detail or
                    # fabricate missing levels (ledger1588 §§2–5). Existing
                    # declared aliases/sentinels remain permitted.
                    df = _rename_index_levels(df, aliases, name, self.table_name)
                    if _reject_missing_index(name, df, sentinels):
                        continue
                captured_attrs[name] = {
                    k: ({name: df.attrs[k]} if carrier.per_country
                        else df.attrs[k])
                    for carrier in _ATTRS_CARRIERS for k in carrier.keys
                    if k in df.attrs
                }
                parcel_piece = _parcel_operand.is_pilot(name, self.table_name)
                parcel_receipt = (_parcel_operand.capture_feature_piece(
                    df, country=name, table=self.table_name) if parcel_piece else None)
                # Providers need only expose the requested method. Don't ask
                # a proxy's __getattr__ to resolve private Country machinery.
                required = (_required_scheme_columns(c._materialization_entry(self.table_name))
                            if isinstance(c, _Country) else ())
                # Coerce toward the canonical shape so one country's stray
                # column / extra index level can't collapse the whole
                # concatenated index to object tuples (GH #325).
                df = _harmonize_country_frame(
                    df, canonical_levels, name, self.table_name, fabricate_missing,
                    aliases=aliases, sentinels=sentinels,
                    alignment_report=alignment_report,
                    required_columns=tuple(required),
                    preserve_reports=(self.table_name == "food_acquired"
                                      and checked["units"] == "iu"),
                )
                if required_levels and _reject_missing_index(name, df, {}):
                    continue
                if PAIRING_ATTR in df.attrs:
                    pairing_report[name] = df.attrs[PAIRING_ATTR]
                # Prepend country as an index level
                df = pd.concat({name: df}, names=["country"])
                if parcel_piece:
                    parcel_receipts[id(df)] = parcel_receipt
                if counts:
                    covered = _result_coverage(df, counts, excluded=period_unavailable.get(name, ()))
                    if covered:
                        food_coverage[name] = covered
                frames.append(df)
            except LabelUnavailableError:
                # Country curates no such label column -> degrade, don't conflate
                # with a build failure.  Reported once after the loop (Contract B).
                labels_unavailable.append(name)
                continue
            except UnitsUnavailableError as e:
                # Same Contract B for units= (GH #828).  Record which column
                # was missing so the aggregated warning can say so.
                units_unavailable.append((name, tuple(e.missing)))
                continue
            except PeriodUnavailableError as e:
                # No matching continuation, or represented-wave validation
                # failed again in the continuation/slice. Drop the country;
                # never retry or serve an unscaled frame.
                period_unavailable[name] = sorted(
                    set(period_unavailable.get(name, [])) | set(e.unavailable))
                continue
            except Exception as e:  # broad catch intentional: surface per-country failures as warnings
                # Cross-country aggregation must not crash on one country's
                # implementation error; the warning carries the specific type
                # and any attached exception notes (e.g. GH #2257 child stderr).
                notes = getattr(e, "__notes__", None)
                detail = f" ({'; '.join(str(n) for n in notes)})" if notes else ""
                warnings.warn(
                    f"Failed to load {self.table_name} for {name}: {type(e).__name__}: {e}{detail}"
                )

        def _mark_labels_unavailable(result: pd.DataFrame, n_kept: int) -> pd.DataFrame:
            """Contract B: one aggregated warning + a df.attrs marker for the
            countries dropped because they curate no requested label column."""
            if not labels_unavailable:
                return result
            warnings.warn(
                f"{self.table_name}: labels={kwargs.get('labels')!r} unavailable "
                f"for {len(labels_unavailable)} country(ies) {labels_unavailable} "
                f"-- they curate no such label column, or lack the target "
                f"entirely, and were dropped from the assembly (kept {n_kept}). "
                f"Add the column or pass a country subset to silence this."
            )
            result.attrs['labels_unavailable'] = list(labels_unavailable)
            return result

        def _mark_units_unavailable(result: pd.DataFrame, n_kept: int) -> pd.DataFrame:
            """Contract B for ``units=`` (GH #828): one aggregated warning + a
            ``df.attrs['units_unavailable']`` marker naming the countries whose
            ``food_acquired`` lacks the column the requested basis needs."""
            if not units_unavailable:
                return result
            names = [n for n, _ in units_unavailable]
            missing = sorted({c for _, cols in units_unavailable for c in cols})
            warnings.warn(
                f"{self.table_name}: units={kwargs.get('units')!r} unavailable "
                f"for {len(names)} country(ies) {names} -- their food_acquired "
                f"carries no {missing} column (the survey does not record it), "
                f"so they were dropped from the assembly (kept {n_kept}). "
                f"Use a units= mode whose inputs they carry, or pass a country "
                f"subset to silence this."
            )
            result.attrs['units_unavailable'] = names
            return result

        def _mark_period_unavailable(result: pd.DataFrame, n_kept: int) -> pd.DataFrame:
            """Contract B for ``period=`` (GH #851): one aggregated warning +
            ``df.attrs['period_unavailable'] = {country: [waves]}`` naming the
            (country, wave) cells dropped because their recall window is not
            established.  A country listed here may still be IN the result,
            restricted to its convertible waves."""
            if not period_unavailable:
                return result
            n_cells = sum(len(w) for w in period_unavailable.values())
            kept_names = set(result.index.get_level_values("country"))
            restricted = [c for c in period_unavailable if c in kept_names]
            dropped_whole = [c for c in period_unavailable if c not in kept_names]
            fates = []
            if restricted:
                fates.append(f"{restricted} kept their other waves, converted")
            if dropped_whole:
                fates.append(f"{dropped_whole} produced no converted result and "
                             f"were dropped whole")
            warnings.warn(
                f"{self.table_name}: period={period!r} unavailable for "
                f"{n_cells} (country, wave) cell(s) {period_unavailable} -- "
                f"their recall window is not recorded, rests on a guess, or "
                f"varies within the wave -- and those cells were dropped from "
                f"the assembly; {'; '.join(fates)} (kept {n_kept} "
                f"country(ies)).  See ll.recall() for each cell's record, or "
                f"pass a country subset to silence this."
            )
            result.attrs['period_unavailable'] = {
                c: list(w) for c, w in period_unavailable.items()}
            return result

        def _mark_unavailable(result: pd.DataFrame, n_kept: int) -> pd.DataFrame:
            if empty_iu_coverage:
                # A money-only survey has valid reports and no metric totals.
                # Its denominator still belongs in the coverage record.
                result.attrs["iu_coverage"] = {
                    **empty_iu_coverage, **result.attrs.get("iu_coverage", {})}
                if result.empty and "Quantity" not in result:
                    result["Quantity"] = pd.Series(index=result.index, dtype="Float64")
            if index_unavailable:
                warnings.warn(
                    f"{self.table_name}: missing required index level(s) for "
                    f"{len(index_unavailable)} country(ies) {index_unavailable}; "
                    f"they were dropped from the assembly (kept {n_kept}). "
                    f"See df.attrs['index_unavailable']; access the excluded "
                    f"data via Country(name).{self.table_name}()."
                )
                result.attrs['index_unavailable'] = dict(index_unavailable)
            return _mark_period_unavailable(
                _mark_units_unavailable(
                    _mark_labels_unavailable(result, n_kept), n_kept), n_kept)

        if not frames:
            result = _mark_unavailable(_empty_assembly(canonical_levels), 0)
            return _attach_coverage(result, empty_food_coverage)

        # pandas cannot stack frames whose index DEPTH/NAMES differ into a named
        # MultiIndex -- it falls back to an unnamed object index, collapsing the
        # WHOLE feature (issue #512: EthiopiaRHS's documented (t,i) reduced assets
        # stacked with item-level (t,i,j); also surfaces under labels='Aggregate'
        # when most countries KeyError-drop and a j-less survivor remains).  One
        # shape has to win; the divergent frame(s) are excluded with a loud, named
        # warning and stay available via Country(name).<table>().
        #
        # WHICH shape wins is _select_kept_shape's job: the declared canonical
        # index when a frame has it, else the historical modal rule with an
        # order-independent tie-break (GH #775).
        kept, dropped, winner = _select_kept_shape(frames, canonical_levels)
        if dropped:
            dropped_names = [f.index.get_level_values("country")[0]
                             for f in dropped if len(f)]
            canonical_shape = (tuple(["country"] + list(canonical_levels))
                               if canonical_levels else None)
            why = ("the canonical index declared in data_info.yml"
                   if winner == canonical_shape else
                   "the modal index shape among the frames built")
            warnings.warn(
                f"{self.table_name}: excluded {len(dropped)} country frame(s) "
                f"{dropped_names} with a divergent index shape from the "
                f"cross-country assembly (kept {why}: {list(winner)}); "
                f"stacking heterogeneous index depths would collapse the whole "
                f"result to an unnamed index. Access the excluded data via "
                f"Country(name).{self.table_name}()."
            )
        frames = kept

        result = pd.concat(frames)
        n_kept = result.index.get_level_values("country").nunique()
        if pairing_report:
            # GH #2032, report only, for the KEPT countries.
            kept_pairing = set(result.index.get_level_values("country").unique())
            pairing = {c: r for c, r in pairing_report.items() if c in kept_pairing}
            if pairing:
                result.attrs[PAIRING_ATTR] = pairing

        # Canonical-index alignment, reported ONCE (Contract B shape).  Only for
        # the countries actually KEPT -- a frame excluded above is not in the
        # answer, so it must not be in the answer's metadata (same rule
        # `_attach_carried_attrs` obeys).
        if alignment_report:
            try:
                kept_names = set(result.index.get_level_values("country").unique())
            except (KeyError, ValueError):
                kept_names = set(targets)
            record = {
                kind: {c: v for c, v in per_country.items() if c in kept_names}
                for kind, per_country in alignment_report.items()
            }
            record = {k: v for k, v in record.items() if v}
            if record:
                result.attrs['canonical_alignment'] = record
                promoted = record.get('promoted', {})
                fabricated = record.get('fabricated', {})
                bits = []
                if promoted:
                    bits.append(
                        f"promoted a canonical level carried as a COLUMN into "
                        f"the index for {sorted(promoted)} "
                        f"(nulls filled with the declared sentinel: {promoted})")
                if fabricated:
                    bits.append(
                        f"added constant sentinel level(s) for countries whose "
                        f"instrument does not record them: {fabricated}")
                collisions = record.get('promotion_collisions', {})
                if collisions:
                    bits.append(
                        f"PROMOTION COLLIDED for {sorted(collisions)}: the "
                        f"promoted column held both nulls and the literal "
                        f"sentinel {collisions}, so rows collapsed onto an "
                        f"existing key -- this country contributes FEWER rows "
                        f"than Country(name).{self.table_name}() returns; the "
                        f"collapse was audited (see any GrainCollapseWarning)")
                tail = (". See df.attrs['canonical_alignment']."
                        if collisions else
                        ". No rows were added, removed or collapsed; see "
                        "df.attrs['canonical_alignment'].")
                warnings.warn(
                    f"{self.table_name}: aligned country frames to the canonical "
                    f"index declared in data_info.yml -- " + "; ".join(bits) + tail
                )

        # GH #603/#601 -- SURFACE, then WARN.  Never fence: every country that
        # got this far is in `result`, and the population record is metadata
        # about it, not a filter on it.  #603 proposed excluding `specialized`
        # frames by default and @ligon declined; a default that silently drops
        # data is the same disease as one that silently pools it.  Since #873
        # the same hook carries `recall` and `derivations`, which have no
        # warning of their own by decision.
        self._attach_carried_attrs(result, captured_attrs)
        _parcel_operand.attach_feature(result, frames, parcel_receipts, table=self.table_name)
        fallbacks = result.attrs.get("market_fallback")
        if fallbacks:
            warnings.warn(
                f"Market geography is absent for {', '.join(fallbacks)}. Each survey "
                "uses its own country name as its market. See df.attrs['market_fallback'].",
                MarketFallbackWarning, stacklevel=2,
            )

        # GH #326: pd.concat can leave the (structurally-consistent) index
        # levels UNNAMED, forcing callers to index positionally instead of
        # `groupby('country')`.  When the level count matches the canonical
        # shape (country + declared levels), restore the names — the per-country
        # frames were already coerced to canonical order by
        # _harmonize_country_frame above.  The nlevels-mismatch (genuinely
        # heterogeneous) case is left to the warning below.
        expected_names = ["country"] + canonical_levels
        if (result.index.nlevels == len(expected_names)
                and list(result.index.names) != expected_names):
            result.index = result.index.set_names(expected_names)

        # Surface (rather than silently return) the pathological case where
        # heterogeneous per-country indices left an unnamed level -- either a full
        # fallback to an unnamed object index (GH #325, names == [None]) or a
        # PARTIAL collapse (e.g. ['country', None, None]) that previously slipped
        # through silently (issue #512, labels='Aggregate' variant).
        if len(frames) > 1 and None in list(result.index.names):
            shapes = {
                f.index.get_level_values(0)[0] if len(f) else "?":
                    list(f.index.names)
                for f in frames
            }
            warnings.warn(
                f"{self.table_name}: cross-country index collapsed to an "
                f"unnamed object index; per-country index names differ: {shapes}"
            )

        result = _mark_unavailable(result, n_kept)
        if food_coverage:
            kept_names = set(result.index.get_level_values("country"))
            empty_food_coverage.update(
                (name, waves) for name, waves in food_coverage.items() if name in kept_names)
        return _attach_coverage(result, empty_food_coverage)
