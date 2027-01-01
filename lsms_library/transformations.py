#!/usr/bin/env python3

"""
A collection of mappings to transform dataframes.
"""
import re
import warnings
from collections.abc import Mapping

import pandas as pd
import numpy as np
from pandas import concat, get_dummies, MultiIndex
from ._cfe import use_indices
from .local_tools import format_id
from .errors import UnitsUnavailableError
from ._pooled import (country_codes, has_country, is_pooled, is_record, per_country,
                      refuse_pooled)

# Build-path transforms live in build_transforms.py (their output is baked
# into the cached L2 parquet).  Re-exported here so the country build
# scripts that do `from lsms_library.transformations import ...` keep working.
from .build_transforms import (  # noqa: F401  (re-export for back-compat)
    food_acquired_to_canonical,
    _finalize_canonical_food_acquired,
    fill_v_with_coord_bin,
    apply_derived,
    _DERIVED_TRANSFORMERS,
    # Explicit grain helpers (GH #323).  They live in build_transforms because
    # a country's mapping.py calls them at BUILD time and their output is baked
    # into the L2 parquet; they are re-exported here because that is where the
    # country scripts import from, and because the grain policy
    # (SkunkWorks/grain_aggregation_policy.org) names transformations.py as the
    # home of caller-invoked aggregation.  Both modules are caller-invoked; only
    # the ACCESS PATH (country.py / feature.py / local_tools.py) is forbidden to
    # reduce grain, and none of these is reachable from it.
    reduce_to_agreed,
    collapse_to_cluster_grain,
    add_visit_level,
    GrainConflict,
    GrainConflictWarning,
)


# Canonical values for the food_acquired ``s`` (acquisition source) index
# level.  See ``slurm_logs/DESIGN_food_acquired_canonical_2026-05-05.org``
# and GH #169.  ``data_info.yml`` does not currently support enumerated
# value constraints on index levels, so the enumeration lives here and is
# enforced in code by :func:`validate_acquisition_source`, which runs on every
# read from :meth:`Country._finalize_result`.
#
# This is the SINGLE definition of "canonical s".  A country build that needs
# the list (e.g. to filter its raw source codes) must ``import S_VALUES`` --
# never re-spell it locally.  EthiopiaRHS did exactly that and drifted to a
# narrower 3-tuple that silently omitted 'other' (GH #537).
S_VALUES = ('purchased', 'produced', 'inkind', 'other')

# Warn when this share of the rows that *should* have produced a price
# instead get dropped as 0 / inf / NaN by ``food_prices_from_acquired``
# (GH #591).  A price that cannot be computed is data loss; dropping the
# row makes the loss invisible (the row does not come back as NaN -- it
# ceases to exist), which is how Nigeria shipped six waves of
# food_prices built on 0.5% of the data, all graded `sane`.
#
# Calibration (all 20 cached food_acquired parquets, 2026-07): the share of
# expenditure-bearing rows lost at this step is 74% for Nigeria (pre-#591),
# 7.9% for Cambodia (same Quantity==0-with-Expenditure>0 signature, tracked
# separately), 0.2-1.9% for the EHCVM family / Serbia / Uganda / Tanzania /
# GhanaSPS, and 0 elsewhere.  5% therefore fires on a genuine defect and
# stays quiet on the ordinary long tail of unpriceable rows.
PRICE_LOSS_WARN_THRESHOLD = 0.05

#: ``food_prices`` modes in which a row on a currency-denominated unit
#: (``u='Value'``) yields no price and is tallied as ``currency``: the ``kg*``
#: modes because such a unit has no kg factor (GH #770), ``unitvalue`` because
#: ``Expenditure / Quantity`` there is the amount over itself, 1.0 (GH #1129).
_CURRENCY_UNPRICEABLE_MODES = ('kgvalue', 'kgprice', 'unitvalue')

#: ``food_prices`` modes that drop a row BY ITS LABEL, whatever Price it
#: computed: a currency-denominated unit (tallied ``currency``) and a missing
#: unit (``U_UNKNOWN``, :func:`_unit_sentinel_mask`; tallied ``unknown``), GH
#: #1129 / #1068.  Ruled for ``unitvalue`` only: ``unitprice`` and the ``kg*``
#: modes keep their previous handling.
_LABEL_DROP_MODES = ('unitvalue',)


class UnpriceableRowsWarning(UserWarning):
    """Emitted when ``food_prices`` drops a large share of priceable rows.

    Subclasses ``UserWarning`` so it can be filtered / promoted to an error
    (``warnings.simplefilter('error', UnpriceableRowsWarning)``) independently
    of the library's other warnings.
    """


class ValuationLadderWarning(UserWarning):
    """The own-production valuation ladder ran on fewer geographic rungs than
    the canonical ``v`` -> ``District`` -> ``Region`` -> national one.

    Emitted by the ``Country.food_expenditures(valuation=...)`` path when the
    country's ``cluster_features`` does not carry one of the coarser rungs (or
    the frame carries no ``v`` at all), naming which rungs were available.  A
    shorter ladder is not an error -- ``median_price_valuation``'s national
    fallback is unconditional, so the missing rungs cost no row its price
    (rows the donor and Site Q rules leave unvalued, GH #2084, stay so
    whatever the ladder) -- but it means the imputed price is drawn from a
    coarser market than the caller may assume, so it is said out loud rather
    than inferred from silence.
    """


class ShippedFactorWarning(UserWarning):
    """A ``shipped_factors`` table has a join-scope or matching diagnostic.

    These situations used to be SILENT and look
    exactly like a working table from the counts alone:

    * the table matched **zero** rows -- almost always a vocabulary mismatch
      on a key (``j`` as a raw WB crop code against a decoded label, a numeric
      ``74.0`` against ``'74'``, ``t`` as an int against ``'2019-20'``);
    * the table is keyed on a level *crop_production* does not carry, so that
      level is DROPPED and the factor is applied across it -- a one-region
      table going national, a one-condition table serving every condition.
      The multi-row form of this already raised (the surviving keys become
      ambiguous); the single-row form did not, so the more careless loader
      got the weaker signal.  This makes both loud.
    * a non-empty table has no country key and is offered to rows carrying
      multiple countries, so its factors apply across those countries.

    Its own class so it can be filtered or promoted to an error
    (``warnings.simplefilter('error', ShippedFactorWarning)``) independently
    of the library's other warnings.
    """


class StatedVsInferredKgWarning(UserWarning):
    """The price-ratio inference disagrees with a unit label's OWN stated size.

    A label that names its metric content (``Sac moyen (50 kg)``, ``Gramme``,
    ``Centilitre``) is served its STATED factor -- the label is survey
    information, the inference is an estimate.  When the two disagree by more
    than :data:`STATED_VS_INFERRED_TOLERANCE`, the disagreement is evidence
    about the unit vocabulary (a broken kg baseline, a label that means two
    sizes) and was previously thrown away.  This warning names both numbers.

    Its own class so it can be filtered or promoted
    (``warnings.simplefilter('error', StatedVsInferredKgWarning)``)
    independently of the library's other warnings.
    """


class MissingLookingUnitWarning(UserWarning):
    """A ``u`` spelling that LOOKS like "no unit" was given inferred kilograms.

    ``_U_SENTINELS`` is closed on purpose: adding a spelling changes served
    kilograms, and what a raw label means is a questionnaire question, not a
    string-matching one (GH #962; @ligon 2026-10-18 chose to REPORT rather
    than decide).  So a spelling such as ``None``, ``N/A`` or ``---`` that is
    not a sentinel is still a unit to the ladder and still receives a
    price-ratio factor -- and this warning names it, with its row count and
    the kilograms it was given, so the per-country decision (remap to
    ``U_UNKNOWN``, or record it as a genuine unit) is taken on evidence.

    Carries ``country`` (from ``df.attrs``, may be ``None``) and ``spellings``
    (``{spelling: {'rows': n, 'kg': x}}``).  The same counts ride on
    ``attrs['kg_factor_missing_looking']`` of :func:`food_kg_factors`.
    """

    def __init__(self, message, *, country=None, spellings=None):
        super().__init__(message)
        self.country = country
        self.spellings = dict(spellings or {})


class UnmatchedNoKgCellWarning(UserWarning):
    """A declared "no kg factor" cell matched no row of the frame (GH #1042).

    A ``no_kg=`` cell (``countries/{C}/_/no_kg_factor.yml``) refuses inferred
    kilograms to the rows it matches, and a cell that matches nothing refuses
    nothing -- so a misspelt item (``Eggs`` for ``Egg``) or unit used to be
    accepted silently, its only trace ``rows_matched: 0`` inside
    ``attrs['kg_factor_declared_none']`` (red team r3, R4).  This warning
    names such cells.  It also fires, correctly, when a frame handed to the
    transform simply holds no rows of the cell.  A ``Country`` request cannot
    land there through ``waves=``: since GH #1487 the cell is judged against
    every wave the estimator read, not the waves served.

    Carries ``country`` (from the rows, falling back to ``df.attrs`` when
    unspecified, possibly ``None``) and ``cells``
    (the unmatched ``(item, unit)`` pairs, ``unit=None`` meaning every unit).
    """

    def __init__(self, message, *, country=None, cells=()):
        super().__init__(message)
        self.country = country
        self.cells = tuple(cells)


class UnitLabelCollisionWarning(UserWarning):
    """Two ``u`` spellings that differ only in case got DIFFERENT kg factors.

    ``conversion_to_kgs`` groups by the raw ``u`` label, so ``Calebasse`` and
    ``calebasse`` are two units; ``_get_kg_factors`` then lower-cases and
    keeps whichever it merges first.  The winner is deterministic (the
    inference returns a sorted mapping) but ARBITRARY, and the two factors
    can differ several-fold.

    Measured over the 19 cached ``food_acquired`` tables (GH #770 review):
    16 collision groups in 3 countries, and in every one the two factors
    DIFFER.  Five are INERT -- three ``kg`` and two ``litre``, keys that
    ``KNOWN_METRIC`` seeds, so neither inferred value is ever used --
    leaving **11 live groups in 3 countries**: Burkina Faso 7, Malawi 2,
    Mali 2.  Burkina Faso's ``Calebasse`` 0.35 vs ``calebasse`` 1.432 is
    4.1x; Mali's ``Unité`` 1.2 vs ``unité`` 0.286 is 4.2x.  Only the live
    groups warn.

    Panama is NOT in that list, and was the case that surfaced this:
    ``'Value' -> 0.3489`` and ``'value' -> 2.3405`` was a 6.7x
    iteration-order accident.  Both spellings are currency-denominated, so
    GH #770 removes them from the inference and the collision with them --
    which is why the corpus census above is taken AFTER that fix and still
    finds 11.

    This warns rather than merging, because merging would CHANGE the served
    factors for those countries -- a data change, not a diagnostic.  The fix
    belongs in the country's own unit vocabulary: canonicalise the spelling
    where the label is minted, exactly as GH #770 did for currency labels.
    """


def _as_float(s):
    """Series -> float64 ndarray with NaN for missing (pd.NA-safe)."""
    return pd.to_numeric(s, errors='coerce').to_numpy(dtype='float64',
                                                      na_value=np.nan)


#: Smallest group that may classify itself as money-only (GH #864).  A single
#: expenditure row with a null Quantity is item non-response, not a module
#: that fielded no quantity grid; the floor keeps a tiny group from laundering
#: its own loss.  Any real money-only occasion is thousands of rows.
MONEY_ONLY_MIN_GROUP = 30

#: Index levels a money-only recall occasion is identified on, in order;
#: whichever of them the frame carries are used.
MONEY_ONLY_GROUP_LEVELS = ('t', 'visit', 's')


def _money_only_rows(v, units, expected):
    """Boolean mask of EXPECTED rows that sit in a money-only recall occasion.

    A recall occasion is money-only when the survey recorded expenditure and
    fielded no quantity grid, so ``Quantity`` is null on EVERY row of its
    ``(t, visit, s)`` group (whichever of those levels the frame carries) --
    Burkina Faso's EMC 2014 passages 2-4 are the live instance (GH #864).
    Such rows cannot yield a unit value in any mode, so they are by design,
    not loss.  The test is deliberately structural: a group with any
    reported quantity keeps its null-Quantity rows as real, reportable loss,
    and a group smaller than :data:`MONEY_ONLY_MIN_GROUP` never qualifies.
    A mis-bound quantity column can also satisfy this structural test; it
    cannot establish questionnaire coverage. Site B is an independent
    wave-level null-column guard, but does not detect a null purchased group
    when another source in that wave still carries quantities.

    Only the ``*value`` modes are judged: in the ``*price`` modes
    ``expected`` is a REPORTED price, and a reported price on a row with no
    quantity is perfectly priceable.  Returns an all-False mask when the
    frame has no ``Quantity`` column or none of the group levels.
    """
    n = len(v)
    if units not in ('kgvalue', 'unitvalue') or 'Quantity' not in v.columns:
        return np.zeros(n, dtype=bool)
    levels = [lvl for lvl in MONEY_ONLY_GROUP_LEVELS
              if lvl in (v.index.names or [])]
    if not levels or n == 0:
        return np.zeros(n, dtype=bool)
    q_null = np.isnan(_as_float(v['Quantity']))
    keys = [v.index.get_level_values(lvl) for lvl in levels]
    grp = pd.Series(q_null).groupby(keys, dropna=False, observed=True)
    all_null = grp.transform('all').to_numpy(dtype=bool)
    big_enough = (grp.transform('size').to_numpy() >= MONEY_ONLY_MIN_GROUP)
    return all_null & big_enough & q_null & np.asarray(expected, dtype=bool)


def _rows_country(df):
    """Prefer the rows' own country to an attribute inherited from a slice."""
    if has_country(df) and len(df):
        _, labels = country_codes(df, 'unit warning')
        return labels[0] if len(labels) == 1 else None
    return df.attrs.get('country')


def _whose_rows(df):
    """Country prefix for a warning, when known."""
    country = _rows_country(df)
    return f"{country}: " if country else ""


def _drop_unpriceable(v, units, expected, threshold=PRICE_LOSS_WARN_THRESHOLD):
    """Drop rows with a 0 / +-inf / NaN Price -- loudly (GH #591).

    Splits the dropped rows by cause before discarding them, records the
    tally on ``result.attrs['price_rows_dropped']``, and emits ONE
    aggregated :class:`UnpriceableRowsWarning` per call (never one per row)
    when the loss exceeds *threshold* of the rows that ought to have
    produced a price.

    Causes
    ------
    ``inf``
        ``Price = Expenditure / 0``: the survey recorded money spent but a
        zero (or zero-after-kg-conversion) quantity.  ALWAYS a data defect
        -- either a 0-as-missing sentinel or, as in Nigeria, a quantity
        variable bound to the wrong survey question.
    ``nan``
        Quantity missing, or a unit with no kg factor (the ``kg*`` modes).
    ``zero``
        Zero Expenditure (``*value``) or a zero reported Price (``*price``).

    Currency rows are NOT one of the causes -- they get their own bucket
    ----------------------------------------------------------------------
    A currency-denominated unit (:data:`_CURRENCY_DENOMINATED_UNITS`, e.g.
    ``u='Value'``) has no per-label kg factor *by design* (GH #770), so in
    the ``kg*`` modes every such row would land in ``nan``.  Counting them
    as loss destroys the signal this warning exists to carry: measured on
    GhanaLSS ``kgvalue``, 3,492,915 of the 3,493,339 lost rows are
    by-design currency and **424** are everything else -- 79.84% reported
    versus 0.048% real.  A warning pinned at ~79.8% forever cannot report
    the next defect in its own cell (a new 10,000-row break moves it to
    80.07%), which is the repo's own GH #323 failure with a warning
    attached.

    So currency rows in the ``kg*`` modes are excluded from BOTH ``lost``
    and ``expected`` and tallied separately as ``currency``: they were
    never expected to produce a kg price.  ``expected_gross`` keeps the
    unadjusted denominator so nothing is hidden.

    ``unitvalue`` drops them too, and an ``Unknown`` unit beside them (GH
    #1129, #1068; ruling @ligon 2026-11-12, "drop and count")
    -------------------------------------------------------------------
    ``Expenditure / Quantity`` on a currency row is the currency amount over
    itself: exactly 1.0 on every such row, a constant with no survey behind it
    (GhanaLSS: 1,107,464 served rows, all seven waves).  On a missing unit
    (:func:`_unit_sentinel_mask`: ``U_UNKNOWN``, legacy ``Manquant``, a NaN
    ``u``) it is a "price per unit" of a unit nobody recorded.  Neither is a
    price, and unlike the ``kg*`` modes such a row computes a FINITE Price, so
    in ``unitvalue`` both are dropped BY LABEL, whatever Price they computed,
    and tallied by design, each with its ``*_expected`` count and each out of
    ``expected`` and ``lost`` exactly as ``currency`` is: ``currency`` (the
    same bucket the ``kg*`` modes use, every expected row on such a unit) and
    ``unknown`` beside it (the expected rows on a missing unit whose Price
    was otherwise servable).  An ``Unknown`` row whose Price was already
    ``inf``, NaN or zero keeps that cause, so a zero quantity stays the loud
    GH #591 defect.  ``unitprice`` keeps both kinds of row (a reported Price
    per unit was not ruled on), and the ``kg*`` modes keep their sentinel
    rows in the residual ``nan`` count, as before.

    **The two counts are deliberately asymmetric** (ruling @ligon
    2026-11-12, "Accept, document the asymmetry").  ``currency`` counts
    INPUT rows: every expected row on a currency-denominated unit, whether
    or not its Price would otherwise have been servable.  ``unknown``
    counts only the expected rows on a missing unit that WOULD OTHERWISE
    HAVE BEEN SERVED (a finite, non-zero Price, not money-only).  Both are
    taken before the ``(t, i, j, u, s)`` median, so neither is a count of
    returned rows: Serbia ``unitvalue`` has ``currency`` = 3,772 input rows
    against 5 served groups removed, because the rest were unpriceable
    anyway (GH #1509 red team F7).  ``food_quantities(units='units')``
    reports its own drop under ``attrs['quantity_rows_dropped']``, not
    here: it is not a price table.

    Money-only recall occasions are the second by-design bucket (GH #864)
    ----------------------------------------------------------------------
    Burkina Faso's EMC 2014 re-asks the 7-day food module in four quarterly
    passages and fields the quantity grid in passage 1 ONLY: passages 2-4
    record money and nothing else (405,127 served rows).  No unit value can
    exist for them in any mode, and before this bucket they were 64.8% of
    the country's "loss" -- a warning pinned there cannot report the next
    real break in its own cell.  :func:`_money_only_rows` identifies them
    STRUCTURALLY, as a ``(t, visit, s)`` group whose Quantity is null on
    every row (``MONEY_ONLY_MIN_GROUP`` rows or more), so a null quantity
    inside a group that does report quantities stays what it is -- real,
    reportable loss.  Judged in the ``*value`` modes only; tallied as
    ``money_only`` / ``money_only_expected``; excluded from ``lost`` and
    ``expected`` exactly as ``currency`` is.  A row is never in two buckets:
    ``currency`` first, then ``money_only``, then ``unknown``.  A money-only
    row with an ``Unknown`` unit (Burkina Faso 2014 passages 2-4) is
    ``money_only``: the missing quantity grid is why it cannot be priced in
    any mode, and the missing unit follows from it.

    Parameters
    ----------
    v : DataFrame
        Frame carrying the computed ``Price`` column.
    units : str
        The ``food_prices`` mode, for the message.
    expected : boolean ndarray
        Rows that OUGHT to have produced a price -- the denominator of the
        loss fraction.  Supplied by the caller from the *inputs* (Expenditure
        > 0 for the ``*value`` modes; a non-null REPORTED Price for the
        ``*price`` modes), never from the computed Price, so a conversion
        failure counts as a loss rather than silently shrinking the base.
    """
    price = _as_float(v['Price'])

    is_inf = np.isinf(price)
    is_nan = np.isnan(price)
    is_zero = (price == 0)

    expected = np.asarray(expected, dtype=bool)
    no_rows = np.zeros(len(v), dtype=bool)
    has_u = 'u' in (v.index.names or [])

    # Currency-denominated rows have no kg factor BY DESIGN (GH #770), so in
    # the kg* modes they are not rows that "ought to have produced a price".
    # Give them their own bucket and take them out of both sides of the
    # fraction, so what remains is the residual REAL loss -- the only number
    # a threshold can usefully bite on.  ``unitvalue`` joins them (GH #1129):
    # there the row's Price is the tautology 1.0, so it is dropped by label.
    on_currency = (_is_currency_denominated(v.index.get_level_values('u'))
                   if has_u and units in _CURRENCY_UNPRICEABLE_MODES
                   else no_rows)
    # GH #1068: in ``unitvalue`` a missing unit is dropped by label too.  The
    # same test the kg ladder uses for "no unit recorded".
    by_label = units in _LABEL_DROP_MODES
    on_unknown = (_unit_sentinel_mask(v) & ~on_currency
                  if has_u and by_label else no_rows)
    forced = (on_currency | on_unknown) if by_label else no_rows
    dropped = is_inf | is_nan | is_zero | forced
    currency = on_currency & expected

    # Money-only recall occasions are the SECOND by-design bucket (GH #864).
    # A survey module that records expenditure and fields no quantity grid
    # at all (Burkina Faso EMC 2014, passages 2-4: 405,127 rows) cannot
    # produce a unit value in any mode, and counting those rows as loss pins
    # the warning at ~65% forever -- the GH #770 failure in a second place.
    # The classifier is STRUCTURAL, not per-row: a group (over whichever of
    # `t`, `visit`, `s` the frame carries) in which Quantity is null on
    # EVERY row is money-only by construction; a group with any reported
    # quantity keeps its NaN rows as the real, reportable loss they are
    # (item non-response, a quantity variable bound to nothing, ...).
    money_only = _money_only_rows(v, units, expected) & ~currency
    # Only the rows the label rule REMOVED: one whose Price was already inf,
    # NaN or zero keeps that cause, so the GH #591 ``inf`` (a zero quantity)
    # and item non-response stay in the residual loss they report.
    servable = np.isfinite(price) & (price != 0)
    unknown = on_unknown & expected & servable & ~money_only
    by_design = currency | money_only | unknown
    effective = expected & ~by_design

    lost = int((dropped & effective).sum())
    n_expected = int(effective.sum())
    tally = {
        'units': units,
        'rows_in': int(len(v)),
        # Denominator of `lost_fraction`: expected MINUS by-design currency.
        'expected': n_expected,
        # The unadjusted denominator, so the adjustment is auditable.
        'expected_gross': int(expected.sum()),
        # Dropped by design because the unit is currency-denominated; NOT
        # counted in `dropped_expected` / `lost_fraction`.
        'currency': int((dropped & currency).sum()),
        'currency_expected': int(currency.sum()),
        # Dropped by design because the recall occasion recorded money and
        # fielded no quantity grid (GH #864); NOT counted in
        # `dropped_expected` / `lost_fraction`.
        'money_only': int((dropped & money_only).sum()),
        'money_only_expected': int(money_only.sum()),
        # Dropped by design because the unit is missing (``unitvalue`` only,
        # GH #1068); NOT counted in `dropped_expected` / `lost_fraction`.
        'unknown': int((dropped & unknown).sum()),
        'unknown_expected': int(unknown.sum()),
        'dropped_total': int(dropped.sum()),
        'dropped_expected': lost,
        'inf': int((is_inf & effective).sum()),
        'nan': int((is_nan & effective).sum()),
        'zero': int((is_zero & effective).sum()),
        'lost_fraction': (lost / n_expected) if n_expected else 0.0,
    }

    if n_expected and lost / n_expected > threshold:
        currency_why = (
            "Expenditure / Quantity on such a row is the amount over itself, "
            "exactly 1.0 (GH #1129)" if units == 'unitvalue' else
            "the factor is 1/price at (j, t, m) and no per-label constant "
            "can represent it (GH #770)")
        currency_note = (
            f"  A further {tally['currency']:,} row(s) were dropped because "
            f"their unit is CURRENCY-DENOMINATED (u='Value': the survey "
            f"deliberately elicited value, not a physical amount).  Those "
            f"are BY DESIGN -- {currency_why} -- so they are "
            f"EXCLUDED from the count and the fraction above, which report "
            f"the residual real loss."
            if tally['currency'] else ""
        )
        unknown_note = (
            f"  A further {tally['unknown']:,} row(s) were dropped because "
            f"their unit is MISSING (u='{U_UNKNOWN}' or another no-unit "
            f"sentinel): a value per unrecorded unit is not a price (GH "
            f"#1068).  Those are BY DESIGN and EXCLUDED from the count and "
            f"the fraction above."
            if tally['unknown'] else ""
        )
        money_only_note = (
            f"  A further {tally['money_only']:,} row(s) were dropped because "
            f"their recall occasion is MONEY-ONLY: every row of that "
            f"(t, visit, s) group has a null Quantity, i.e. the survey "
            f"recorded expenditure and fielded no quantity grid (Burkina "
            f"Faso EMC 2014 passages 2-4, GH #864).  Those are BY DESIGN and "
            f"EXCLUDED from the count and the fraction above."
            if tally['money_only'] else ""
        )
        warnings.warn(
            f"{_whose_rows(v)}food_prices(units={units!r}): dropped {lost:,} of "
            f"{n_expected:,} priceable rows ({lost / n_expected:.1%}) because Price was "
            f"inf ({tally['inf']:,}), NaN ({tally['nan']:,}) or zero "
            f"({tally['zero']:,}).  These rows are DROPPED, not returned as "
            f"NaN, so the gap is otherwise invisible.  The causes are "
            f"DIFFERENT and only the first is always a defect: an inf Price "
            f"means the survey recorded an Expenditure against a ZERO "
            f"Quantity -- typically a 0-as-missing sentinel or a quantity "
            f"variable mapped to the wrong survey question (GH #591).  A NaN "
            f"Price means the quantity was missing OR the unit has no kg "
            f"factor.{currency_note}{money_only_note}{unknown_note}  See GH "
            f"#591, GH #770, GH #864, GH #1068.",
            UnpriceableRowsWarning,
            stacklevel=3,
        )

    out = v[~dropped][['Price']]
    out.attrs = dict(v.attrs)
    out.attrs['price_rows_dropped'] = tally
    return out


def validate_acquisition_source(df: pd.DataFrame) -> None:
    """Raise ``ValueError`` if the ``s`` index level is non-canonical.

    No-op when ``s`` is not in the index.  Called from
    :meth:`lsms_library.country.Country._finalize_result`, so it runs on the
    frame the user actually receives, for every table carrying an ``s`` level
    (``food_acquired`` and the three ``_FOOD_DERIVED`` tables built from it).

    **What this is.**  A *post-condition regression guard*, not a bug detector.
    It passes on 100% of current data: as of 2026-07-12, all 80 (country x food
    table) frames -- 31.9M rows across the 20 countries with a ``food_acquired``
    -- are already canonical, with zero NaN.  It finds nothing today, and that
    is the expected steady state.  Do not read a green run as evidence that a
    number is right; read it as evidence that nobody has *broken* ``s`` yet.

    **Why it is worth its cost anyway.**  19 of those 20 countries set ``s`` as
    a bare string literal in a build script (``purch['s'] = 'purchased'``).  A
    single typo -- ``'Purchased'``, ``'purchase'``, ``'own-production'`` --
    would mint a phantom category and silently split rows across the
    ``(t, v, i, j, u, s)`` index, so ``food_expenditures`` would quietly drop or
    double-count a source.  That is a silently-wrong-number class of bug, and it
    is exactly what this guard turns into a loud crash.  A crash is a gift.

    **NaN is a violation, deliberately.**  The original implementation called
    ``.dropna()`` before comparing, which made it structurally blind to a NaN
    ``s`` -- the *dominant* real-world non-conformity, since an unmapped source
    code (EthiopiaRHS/1989 has 677 of them upstream) becomes NaN rather than a
    bad string.  A row whose acquisition source is unknown does not belong on
    the ``s`` axis: it must be mapped to a canonical value, mapped to ``other``,
    or dropped at the wave level -- explicitly, by the country's build.

    See ``slurm_logs/DESIGN_food_acquired_canonical_2026-05-05.org`` and GH
    #169 (which introduced ``S_VALUES``) / GH #537 (which wired this in -- it
    had zero call sites from birth despite a docstring claiming otherwise).
    """
    names = list(df.index.names or [])
    if 's' not in names:
        return

    # This runs on EVERY read (_finalize_result), including Feature(), which
    # assembles all 20 food countries in one call -- so the clean case has to be
    # cheap.  The old form, get_level_values('s').unique(), is O(#rows) and cost
    # 877 ms on GhanaLSS food_acquired (5.26M rows).  Instead:
    #
    #   * unique values come off the MultiIndex *levels*, already deduplicated
    #     -> O(#unique), microseconds;
    #   * NaN is read off the level *codes* (pandas encodes a missing entry as
    #     code -1 and never stores NaN in `levels`) -> one vectorised int
    #     compare.  This is also precisely why a levels-based scan -- and the
    #     original `.dropna()` scan -- could not see a NaN `s` at all.
    #
    # `levels` can retain entries for rows filtered out upstream, so a bad value
    # found there is only a *suspicion*; we pay the O(#rows) prune to confirm it
    # and avoid a false positive.  That cost is only ever paid on the unhappy
    # path.  Net: 877 ms -> ~10 ms on GhanaLSS when the data is clean.
    pos = names.index('s')
    allowed = set(S_VALUES)
    if isinstance(df.index, pd.MultiIndex):
        n_missing = int((np.asarray(df.index.codes[pos]) == -1).sum())
        invalid = set(df.index.levels[pos]) - allowed
        if invalid:  # suspicion only -- confirm against rows actually present
            invalid = set(df.index.remove_unused_levels().levels[pos]) - allowed
    else:
        level = df.index.get_level_values('s')
        n_missing = int(pd.isna(level).sum())
        invalid = set(level.dropna().unique()) - allowed

    problems = []
    if invalid:
        problems.append(f"non-canonical value(s) {sorted(map(repr, invalid))}")
    if n_missing:
        problems.append(f"{n_missing} row(s) with a missing (NaN) value")
    if problems:
        raise ValueError(
            f"Invalid 's' (acquisition source) index level: {'; '.join(problems)}. "
            f"Allowed values are {S_VALUES} and NaN is not permitted -- map the "
            f"offending rows to a canonical source (or to 'other') in the wave's "
            f"build, or drop them there explicitly.  See "
            f"slurm_logs/DESIGN_food_acquired_canonical_2026-05-05.org."
        )


def _age_breakpoints(age_cuts, *, warn_legacy=False):
    """Validate and normalize the interior breaks used by age_intervals."""
    cuts = list(age_cuts)
    if cuts and cuts[0] == 0:
        if warn_legacy:
            warnings.warn(
                "age_cuts with a leading 0 is deprecated; pass interior "
                "breakpoints only (the first bucket always starts at 0). "
                "Buckets are unchanged; drop the leading 0 to silence this.",
                DeprecationWarning,
                stacklevel=3,
            )
        cuts = cuts[1:]
    if not cuts:
        raise ValueError("age_cuts must contain at least one positive breakpoint")
    if any(not c > 0 for c in cuts):
        raise ValueError(f"age_cuts breakpoints must be > 0; got {age_cuts}")
    if any(a >= b for a, b in zip(cuts, cuts[1:])):
        raise ValueError(f"age_cuts must be strictly increasing; got {age_cuts}")
    return cuts


def age_intervals(age, age_cuts=(4, 9, 14, 19, 31, 51)):
    """Bucket ages into half-open intervals for household_characteristics.

    ``age_cuts`` is a strictly increasing tuple of **interior breakpoints**,
    each strictly positive.  Breakpoints may be fractional (e.g. ``0.5`` to
    separate neonates from older infants).  The tuple partitions ages into
    ``len(age_cuts) + 1`` half-open buckets:

        [0, c_0), [c_0, c_1), ..., [c_{n-1}, inf)

    The default ``(4, 9, 14, 19, 31, 51)`` reproduces the demographic
    buckets `00-03`, `04-08`, ..., `51+` used throughout the library.

    Back-compat: earlier releases took ``(0, 4, 9, ...)`` with a leading
    zero.  A leading zero is now stripped with a :class:`DeprecationWarning`
    so legacy callers keep producing identical buckets.

    Parameters
    ----------
    age : array-like
        Numeric ages.  Negative values fall outside the first bucket and
        become NaN.
    age_cuts : tuple of positive numbers, strictly increasing
        Interior breakpoints between buckets.

    Returns
    -------
    pandas.Categorical
        Half-open ``[a, b)`` intervals, one per input age.
    """
    cuts = _age_breakpoints(age_cuts, warn_legacy=True)
    bins = [0, *cuts, np.inf]
    return pd.cut(age, bins, duplicates='drop', right=False)


def dummies(df,cols,suffix=False):
    """From a dataframe df, construct an array of indicator (dummy) variables,
    with a column for every unique row df[cols]. Note that the list cols can
    include names of levels of multiindices.

    The optional argument =suffix=, if provided as a string, will append suffix
    to column names of dummy variables. If suffix=True, then the string '_d'
    will be appended.
    """
    idxcols = list(set(df.index.names).intersection(cols))
    colcols = list(set(cols).difference(idxcols))

    v = concat([use_indices(df,idxcols),df[colcols]],axis=1)

    # Keep columns iterable even when the roster has only one eligible row.
    usecols = [v[s] for s in idxcols+colcols]

    tuples = pd.Series(list(zip(*usecols)),index=v.index)

    v = get_dummies(tuples).astype(int)

    if suffix==True:
        suffix = '_d'

    if suffix!=False and len(suffix)>0:
        columns = [tuple([str(c)+suffix for c in t]) for t in v.columns]
    else:
        columns = v.columns

    v.columns = MultiIndex.from_tuples(columns,names=idxcols+colcols)

    return v

def _is_int_bound(x):
    """True if ``x`` is an integer-valued finite number."""
    try:
        return np.isfinite(x) and float(x).is_integer()
    except (TypeError, ValueError):
        return False


def _fmt_bound(x):
    """Render a numeric bound for use inside an explicit ``[a, b)`` label."""
    if _is_int_bound(x):
        return str(int(x))
    return f"{x:g}"


def format_interval(interval, compact=True):
    """Render a ``pd.Interval`` as a human-readable column-name label.

    Two styles, selected by the ``compact`` flag:

    * **Compact (default)** — matches the historical ``household_characteristics``
      column names.  Finite integer bounds span-1 apart or wider collapse to
      ``"{lo:02d}-{hi-1:02d}"`` (e.g. ``[0, 4)`` → ``"00-03"``); the
      unbounded-top bucket renders as ``"{lo:02d}+"`` (e.g. ``[51, inf)`` →
      ``"51+"``).
    * **Explicit** — half-open interval notation ``"[lo, hi)"`` with
      ``"{lo}+"`` for the unbounded top bucket.  Used whenever any bound is
      fractional (spans shorter than a year).

    :func:`roster_to_characteristics` picks ``compact=True`` when all
    ``age_cuts`` are integers and ``False`` otherwise, so column names stay
    consistent within a single call.
    """
    lo, hi = interval.left, interval.right
    if hi == np.inf:
        return f"{int(lo):02d}+" if _is_int_bound(lo) else f"{_fmt_bound(lo)}+"
    if compact and _is_int_bound(lo) and _is_int_bound(hi) and (hi - lo) >= 1:
        return f"{int(lo):02d}-{int(hi) - 1:02d}"
    return f"[{_fmt_bound(lo)}, {_fmt_bound(hi)})"

def roster_to_characteristics(df, age_cuts=(4, 9, 14, 19, 31, 51), drop='pid',
                              final_index=['t', 'v', 'i'],
                              mover_sentinel='Mover', on_members=None):
    """Collapse a household roster into household-level sex × age counts.

    Drives the derived ``household_characteristics`` table: takes a
    person-level roster indexed by (at least) ``('t', 'v', 'i', 'pid')``,
    buckets each person into a ``sex_age`` category, and returns a
    household-level DataFrame with one integer column per bucket plus a
    ``log HSize`` column (log of household size). Called automatically
    via :data:`lsms_library.country._ROSTER_DERIVED` when a user asks
    ``Country(name).household_characteristics()``.

    Parameters
    ----------
    df : pandas.DataFrame
        Household roster with ``Sex`` and ``Age`` columns (case-insensitive).
    age_cuts : tuple of positive numbers, strictly increasing
        Interior breakpoints separating age buckets.  See
        :func:`age_intervals` for the full semantics; the default
        ``(4, 9, 14, 19, 31, 51)`` produces the historical buckets
        ``00-03``, ``04-08``, ``09-13``, ``14-18``, ``19-30``, ``31-50``,
        ``51+``.  Fractional breakpoints (e.g. ``(0.5, 1, 5)``) are
        allowed and switch the label format from compact ``00-03``-style
        to explicit half-open ``[lo, hi)``-style.
    drop : str
        Index level to drop before aggregation (typically ``'pid'``).
    final_index : list[str]
        Final groupby level; defaults to the household key ``('t', 'v',
        'i')`` but ``Country._finalize_result`` can pass a different
        tuple when the roster's actual index differs.
    mover_sentinel : str or None, default ``'Mover'``
        Value to substitute for NaN entries in any ``final_index``
        level (in practice always ``v``) before the household
        groupby.  When non-None, mover / split-off households with a
        NaN cluster code survive as a distinct bucket identifiable
        by ``index.get_level_values('v') == mover_sentinel``.  Pass
        ``None`` to recover the legacy GH #197 behavior where the
        groupby silently drops these households.

        Default flipped from drop-via-NaN to keep-with-sentinel in
        GH #268.  ``sample()`` typically carries a valid ``Region``
        for movers even when ``v`` is missing, so dropping them at
        this stage loses households we /can/ still assign to a
        market.  Callers who want the strict legacy drop pass
        ``mover_sentinel=None``.
    on_members : callable, optional
        Called with the members the residence filter keeps (column names in
        lower case), just before those whose ``sex`` or ``age`` is NA are
        dropped.  The Country method counts the unknown ages with it
        (GH #2023, :mod:`lsms_library.unknown_age_audit`).  Its return value
        is ignored.

    Returns
    -------
    pandas.DataFrame
        Household-level counts with one column per sex × age bucket and
        a ``log HSize`` column.

    Notes
    -----
    **Residence filter.**  Non-resident members are dropped using whichever
    residence-duration column the roster carries — ``MonthsSpent`` (months
    present), ``MonthsAway`` (→ ``12 - value``) or ``WeeksAway``
    (→ ``12 - weeks/(52/12)``); see ``CLAUDE.md`` §"MonthsSpent /
    MonthsAway / WeeksAway".  ``df`` here is the *country-level* concat of
    every wave, so those columns are unioned across waves: a column
    supplied by one wave appears (all-NaN) on the others.  The resolution
    is therefore a **per-row coalesce** across the three sources, and a
    wave with no usable residence datum at all falls back to counting every
    roster member — the documented behaviour for a country with no
    residence column, applied per-wave.  Without those two rules an entire
    wave's ``household_characteristics`` silently vanishes while its
    ``household_roster`` is fully populated.
    """
    if has_country(df):
        # Before the per-wave residence rule: another country's answers in a
        # wave of the same name say nothing about this one's.
        order = list(final_index)
        out = per_country(roster_to_characteristics, df, age_cuts=age_cuts, drop=drop,
                          final_index=[n for n in order if n != 'country'],
                          mover_sentinel=mover_sentinel, on_members=on_members)
        # A bucket nobody in one country falls in is a count of 0 there.
        counts = [c for c in out.columns if c != 'log HSize']
        out = out[sorted(counts) + ['log HSize']]
        out = out.fillna({c: 0 for c in counts}).astype({c: 'int64' for c in counts})
        return out.reorder_levels(order) if 'country' in order else out
    roster_df = df.copy()
    roster_df.columns = roster_df.columns.str.lower()
    # Clean stringified NA sentinels that leak through from to_parquet/astype(str)
    _na_strings = {'<NA>', 'None', 'nan', ''}
    for col in ('sex', 'age'):
        if col in roster_df.columns:
            roster_df[col] = roster_df[col].replace({s: pd.NA for s in _na_strings})
    # Filter on monthsspent if available: exclude departed members
    # (NaN = question not asked, typically "Left permanently") and
    # members with 0 months of residence in the past 12 months —
    # EXCEPT infants (age < 1), who haven't lived anywhere for 12
    # months but are current household members.  age_handler() can
    # return fractional years (e.g. 0.50 for a 6-month-old) when
    # DOB is available, so the threshold is < 1 not == 0.
    # This matches the replication's lsms.tools.get_household_roster
    # which did dropna(how='any') on [HHID, sex, age, months_spent],
    # plus the stricter exclusion of non-infant zero-month members.
    # Resolve months of residence from whichever column is available.
    # Uganda uses MonthsSpent (months present, 0-12).  East African
    # surveys (Ethiopia, Tanzania, Malawi) use MonthsAway (months
    # absent, 0-12); convert to months-present for a uniform filter.
    # Ethiopia W4-W5 and Cambodia use WeeksAway instead.
    #
    # The resolution is a per-ROW coalesce, not a per-column choice: this
    # frame is the *country-level* concat of every wave, so a column
    # contributed by one wave is unioned onto all the others.  Ethiopia
    # carries BOTH MonthsAway (W1-W3) and WeeksAway (W4-W5), disjointly
    # populated -- picking the first column *present* would resolve W4-W5
    # to an all-NaN MonthsAway and delete both waves.  Priority order on
    # the (rare) rows where more than one source is populated:
    # MonthsSpent (asked directly) > MonthsAway > WeeksAway (coarser).
    # Work positionally (numpy) rather than through pandas alignment: the
    # roster index is a MultiIndex with duplicate entries in the wild.
    def _numeric(col):
        return pd.to_numeric(roster_df[col], errors='coerce').astype('float64').to_numpy()

    ms = None
    _sources = []
    if 'monthsspent' in roster_df.columns:
        _sources.append(_numeric('monthsspent'))
    if 'monthsaway' in roster_df.columns:
        # months present = 12 - months away; clip guards >12 outliers
        _sources.append(np.clip(12 - _numeric('monthsaway'), 0, None))
    if 'weeksaway' in roster_df.columns:
        _sources.append(np.clip(12 - (_numeric('weeksaway') / (52 / 12)), 0, None))
    if _sources:
        ms = _sources[0]
        for _alt in _sources[1:]:
            ms = np.where(np.isnan(ms), _alt, ms)
    if ms is not None:
        age = _numeric('age')
        # A residence answer decoded from a missing-value code (a refusal, a
        # "don't know") is NA like a skipped question, but it is an ANSWER:
        # the person was asked, so is a member, and counts as present
        # (ruling 2026-12-18, GH #1983: "a refusal is not a move-out").  The
        # read marks those people (``ResidenceMissingCode``, True only there);
        # NA or False is "not coded".  Applied after the coalesce, so a real
        # answer in another residence column still decides.
        if 'residencemissingcode' in roster_df.columns:
            coded = (roster_df['residencemissingcode'].astype('boolean')
                     .fillna(False).to_numpy(dtype=bool))
        else:
            coded = np.zeros(len(roster_df), dtype=bool)
        with np.errstate(invalid='ignore'):
            keep = (~np.isnan(ms) & ((ms > 0) | (age < 1))) | (coded & np.isnan(ms))
        # A wave can end up with a residence column that is entirely NaN
        # *within that wave* -- either because the survey never asked the
        # question (CotedIvoire 1985-89, Mali 2021-22: the column exists in
        # this frame only because the country-level concat unioned it in
        # from a later wave) or because the labels did not parse.  ``keep``
        # is then all-False for the wave and household_characteristics
        # silently returns NOTHING for it while household_roster is fully
        # populated.  Guard per ``t``: a wave with no usable residence datum
        # at all reverts to the documented pre-MonthsSpent behaviour --
        # "countries without any residence column are unaffected -- the old
        # count-everyone behavior continues" (CLAUDE.md) -- applied at wave
        # granularity.  Waves that DO have residence data are filtered
        # exactly as before, so the Uganda drift the filter was introduced
        # to fix stays fixed.
        has_ms = ~np.isnan(ms) | coded
        idx_names = roster_df.index.names or []
        if 't' in idx_names:
            t_vals = pd.Index(roster_df.index.get_level_values('t'))
            wave_has_ms = (
                pd.Series(has_ms)
                .groupby(t_vals, dropna=False)
                .transform('any')
                .to_numpy()
            )
        else:
            wave_has_ms = np.full(len(roster_df), bool(has_ms.any()))
        if not wave_has_ms.all():
            import warnings as _warnings
            if 't' in idx_names:
                _dead = sorted(
                    {str(t) for t, ok in zip(t_vals, wave_has_ms) if not ok}
                )
            else:
                _dead = ['<no-t>']
            _warnings.warn(
                f"household_characteristics: no usable residence duration "
                f"(MonthsSpent / MonthsAway / WeeksAway) for wave(s) {_dead}; "
                f"counting every roster member there instead of filtering to "
                f"resident members.  The column is present in the country-level "
                f"frame only because another wave supplies it.  Waves with "
                f"residence data are filtered as usual.",
                UserWarning,
                stacklevel=3,
            )
        keep = keep | ~wave_has_ms
        roster_df = roster_df[keep]
    if on_members is not None:
        on_members(roster_df)
    roster_df = roster_df.dropna(subset=['sex', 'age'])
    roster_df['age_interval'] = age_intervals(roster_df['age'], age_cuts)
    # All-integer breakpoints (including the 0 left edge and open inf) → compact
    # "00-03"-style labels that preserve historical column names; any fractional
    # breakpoint triggers explicit "[lo, hi)"-style labels uniformly.
    _compact = all(_is_int_bound(c) for c in age_cuts if c != 0)
    roster_df['sex_age'] = roster_df.apply(
        lambda x: f"{x['sex']} {format_interval(x['age_interval'], compact=_compact)}" if not pd.isna(x['age_interval']) else f"{x['sex']} NA",
        axis=1
    )
    roster_df = dummies(roster_df,['sex_age'])
    roster_df.index = roster_df.index.droplevel(drop)
    # Pandas' ``groupby(...)`` default is ``dropna=True``, so rows whose
    # index has NaN in any of ``final_index`` are silently excluded.
    # The NaN is almost always in ``v``: ``v`` is joined onto the
    # roster post-hoc via ``_join_v_from_sample`` and ``sample``'s
    # ``v`` column is NaN for movers / split-offs that lack a cluster
    # code.  GH #197 flagged the silent drop; GH #268 makes the
    # keep-with-sentinel path the default (movers survive as a
    # distinguishable ``v == mover_sentinel`` bucket) and turns the
    # legacy drop into an opt-in via ``mover_sentinel=None``.
    idx_df = roster_df.index.to_frame(index=False)
    nan_mask = idx_df[final_index].isna().any(axis=1)
    n_nan_rows = int(nan_mask.sum())
    if n_nan_rows > 0:
        import warnings as _warnings
        nan_idx = idx_df.loc[nan_mask]
        # Per-wave row count keyed off ``t`` (the typical user-visible
        # axis); HH count is a row-count proxy since (t, i) uniquely
        # identifies a household.
        if 't' in nan_idx.columns:
            per_wave = (
                nan_idx.assign(_one=1)
                .groupby('t', dropna=True)['_one']
                .sum()
                .sort_index()
                .to_dict()
            )
        else:
            per_wave = {'<no-t>': n_nan_rows}
        if mover_sentinel is None:
            _warnings.warn(
                f"household_characteristics: dropped {n_nan_rows} roster "
                f"rows with NaN in one of {final_index} (typically v) "
                f"-- per-wave: {per_wave}.  These are usually movers / "
                f"split-offs whose sample() row lacks a cluster code; "
                f"the groupby below silently excludes them.  To keep "
                f"them as an identifiable bucket, pass a non-None "
                f"``mover_sentinel`` (default ``'Mover'``).  See "
                f"GH #197, GH #268.",
                UserWarning,
                stacklevel=3,
            )
        else:
            # GH #268: fill NaN in every final_index level with the
            # sentinel so movers survive the household groupby as a
            # distinguishable bucket rather than getting dropped.
            for level in final_index:
                if idx_df[level].isna().any():
                    idx_df[level] = idx_df[level].fillna(mover_sentinel)
            roster_df.index = pd.MultiIndex.from_frame(idx_df)
            _warnings.warn(
                f"household_characteristics: replaced {n_nan_rows} roster "
                f"rows with NaN in one of {final_index} (typically v) by "
                f"sentinel {mover_sentinel!r} -- per-wave: {per_wave}.  "
                f"These are usually movers / split-offs whose sample() row "
                f"lacks a cluster code.  Filter on "
                f"index.get_level_values('v') == {mover_sentinel!r} to "
                f"recover the legacy drop (GH #197, GH #268).",
                UserWarning,
                stacklevel=3,
            )
    result = roster_df.groupby(level=final_index).sum()
    result['log HSize'] = np.log(result.sum(axis=1))
    result.columns = result.columns.get_level_values(0)
    return result


# Unit labels denominated in local currency rather than in a physical
# amount (GH #770).  Matched case-insensitively against the lower-cased
# ``u`` label.
#
# These are EXCLUDED from the price-ratio inference in
# :func:`conversion_to_kgs` and from the merge in :func:`_get_kg_factors`,
# so no kg factor is produced for them and ``Quantity_kg`` stays NaN.
#
# WHY -- and the name matters.  ``u='Value'`` is NOT a "non-physical" unit:
# Value = Quantity x Price, so ``Value / Price = Quantity`` and a kg factor
# for it *does* exist -- it is ``1/price``.  Prices are the units in which
# value measures quantity.  The defect is one of GRANULARITY, not of
# existence: :func:`conversion_to_kgs` returns ONE factor per unit label,
# while ``1/price`` varies over ``(j, t, m)``.  A per-label constant cannot
# represent it, so the inference must not pretend otherwise.  Calling these
# labels "non-physical" would teach the next reader the very error this
# constant fixes.
#
# NaN is therefore the honest INTERIM state, not a terminal verdict: the
# factor is recoverable per ``(j, t, m)`` from a price source, which is the
# separate ``source=`` work (Step 2 of #770), not this.
#
# THE LIBRARY RECOGNISES ONE CANONICAL SENTINEL; COUNTRIES CANONICALISE
# ONTO IT.  This set is not, and must not become, an enumeration of the
# corpus's currency-ish labels -- that would be an unbounded blocklist of
# world currencies running beside a canonical label that already exists.
# ``'Value'`` IS that label: ``country._RESERVED_U_SENTINELS`` documents it
# as the marker for LCU-only goods, amounts are in local currency units by
# default, and ``currency=`` (``lsms_library/currency.py``) is the lever for
# currency *representation*.  So the NAME of a currency is redundant with
# the country and the wave and does not belong in a ``u`` label at all.
#
# A country whose survey elicits value rather than quantity therefore emits
# ``u='Value'`` where the label is MINTED -- in its wave script or its
# ``categorical_mapping.org`` -- and needs no edit here.  Two did exactly
# that in GH #770: EthiopiaRHS's ``harmonize_unit`` code 30 (was ``Birr``)
# and Serbia 2007's ``mera == 'dinar'``.  The alternative, adding ``birr``
# and ``dinar`` here, was proposed and REJECTED.
#
# The rename must land where the label is minted, NOT in an API-time
# categorical mapping, because the two ways into ``conversion_to_kgs`` below
# see different spellings.  The derived-food dispatch is
# ``_aggregate_wave_data`` -> ``transform_fn`` -> ``_finalize_result``, and
# ``_aggregate_wave_data`` has already finalized ``food_acquired``, so on the
# Country path the ladder sees the SERVED ``u`` and an API-time rename does
# reach it (this comment used to say otherwise).  A direct call on
# ``var/food_acquired.parquet`` sees the label as written, and a table row never
# reaches that call.  Only a label minted at the source reads the same on both.
#
# Why a set at all, rather than a detector?  The obvious detector
# (``Quantity == Expenditure``) tests the SYMPTOM rather than the cause, and
# a survey that elicits value need not follow that convention: Panama 1997
# is 0.5% (99.1% of those rows carry the undecoded 7.70 sentinel of GH
# #777) and Serbia's rows carry ``Quantity`` NaN outright.  A sentinel the
# country declares is checkable; an inferred one is a guess.  If a detector
# is ever founded on the real cause, note that compiled-regex module
# constants must NOT be used: they land in the hashed import closure and are
# un-serialisable (GH #780).
#
# (An earlier version of this comment claimed the corpus holds "662 distinct
# unit labels ... only ``value`` qualifies".  Both halves were false -- the
# figure is ~1,636 across the four ``u``-bearing tables, and two countries
# were minting currency labels of their own.  The claim is not corrected
# here but RETIRED: a count of the corpus rots, whereas "one canonical
# sentinel, countries canonicalise onto it" is bounded and stays true as
# countries are added.)
#
# Kept in sync with ``lsms_library.country._RESERVED_U_SENTINELS`` (the
# capital-``V`` spelling of the same concept, GH #361) by
# ``tests/test_u_sentinel_protection.py``; a plain import would be circular
# (``country`` imports ``transformations``).
_CURRENCY_DENOMINATED_UNITS = frozenset({'value'})


def _is_currency_denominated(labels):
    """Boolean ndarray over raw ``u`` labels, matched case-insensitively.

    Accepts a Series, an Index or a plain sequence; always returns a numpy
    bool array so the caller need not care which it passed (``pd.Index.isin``
    already returns an ndarray, ``Series.isin`` a Series).
    """
    return np.asarray(
        pd.Index(labels).astype(str).str.lower().isin(
            _CURRENCY_DENOMINATED_UNITS),
        dtype=bool,
    )


#: Floor on the number of step-2 reports behind a ``(t, j, u)`` estimate
#: (GH #850, D4).  Set equal to :data:`SURVEY_MEDIAN_MIN_REPORTS` on purpose:
#: it is the same quantity on the food side that the crop side's
#: ``survey_median`` layer already gates, and the floor sweep in
#: ``slurm_logs/gh850_design/DESIGN.org`` shows coverage is nearly flat in it
#: (moving it from 3 to 20 costs one or two percent of inference rows in every
#: country), so consistency decides what the data does not.
#:
#: Spelled as a literal rather than as ``= SURVEY_MEDIAN_MIN_REPORTS`` only
#: because that constant is defined further down the module;
#: ``tests/test_food_kg_inference.py`` pins the two equal so the tie cannot rot.
FOOD_KG_MIN_REPORTS = 5

#: Floor on the number of kg-known rows behind a ``(t, j)`` price-per-kg
#: baseline (GH #850, D5).  THIS is the floor that binds -- it decides whether
#: one household's single kilogram purchase gets to set an item's price
#: nationally, and the largest price movements measured for #850 sat on the
#: thinnest baselines.  The food side gated nothing at all before #850.
FOOD_KG_MIN_BASELINE = 5

#: A baseline of :data:`FOOD_KG_MIN_BASELINE_TIGHT` to
#: :data:`FOOD_KG_MIN_BASELINE` - 1 reports is accepted WHEN THE REPORTS AGREE
#: -- max/min of the per-report price per kilogram within the ``(t, j)`` cell
#: at or below :data:`FOOD_KG_TIGHT_TOLERANCE` (GH #850, D5).
#:
#: WHY max/min AND NOT AN IQR.  Because at N = 3 or 4 an interquartile range
#: DISCARDS THE EXTREMES, and the extremes are the whole question.  With three
#: reports the interpolated quartiles sit between the points; the statistic is
#: driven by the middle of a sample too small to have a middle, and a single
#: wild report -- the exact failure the floor exists to catch -- barely moves
#: it.  ``max/min`` reads the whole spread, is scale-free, is defined
#: identically at N = 3 and at N = 400, and states the sentence the exception
#: is for: "the reports lie within 25% of each other".
#:
#: AN EARLIER VERSION OF THIS PARAGRAPH ARGUED THE POINT WITH A NUMBER, AND
#: THE NUMBER WAS A SCALE ERROR.  It said an ``IQR/median`` gate "admits 21 of
#: Uganda's 28 in-band cells at a tolerance of 1.10 and 26 at 2.00 -- a
#: statistic that barely moves ... is not discriminating".  Those counts
#: reproduce, but 1.10 and 2.00 are not the same tolerance for the two
#: statistics: ``max/min <= 1.25`` means the reports lie within about +/-12%,
#: while ``IQR/median <= 1.10`` means the interquartile range is 110% OF THE
#: MEDIAN -- an enormously looser gate.  Swept at its own scale the IQR gate
#: discriminates perfectly well: at ``IQR/median <= 0.10`` Uganda admits 2
#: cells whose ``max/min`` p90 is 1.32.  The comparison was between
#: incommensurable scales and a reviewer could falsify it in ten minutes.
#: The choice stands on the ground stated above; the evidence for it does not,
#: and is retired rather than repaired (GH #850 red team, 2026-09-10).
#:
#: WHAT IT BUYS, MEASURED.  Little, and that is the point.  The in-band cells
#: are few (10 to 33 per country, of 253 to 831), and taken UNCONDITIONALLY
#: they would lift Uganda's inference coverage by 9.5 points -- but their
#: spreads run 1.2x to 25x, so nearly all of that would come from baselines
#: whose own reports disagree by an order of magnitude.  At 1.25 the exception
#: admits 0 to 3 cells per country and 0 to +0.7 points of coverage, and the
#: admitted cells' median spread is 1.00 to 1.25.  It is a narrow, principled
#: admission, not a coverage lever; a tolerance of 2.00 would be the floor
#: giving up.
FOOD_KG_MIN_BASELINE_TIGHT = 3
FOOD_KG_TIGHT_TOLERANCE = 1.25

#: Cross-wave spread above which a delivered ``(item, unit)`` factor is
#: REPORTED as thin evidence (GH #850, D6, 2026-09-10).  A reporting
#: threshold, never a screen: no row is refused for exceeding it.
#:
#: The delivered factor has no ``t`` axis -- it is the median of the per-wave
#: estimates, because a container's weight should not move between waves.
#: That is a defensible design and an UNVERIFIED assumption on any particular
#: cell, and the corpus is not reassuring about it: for cells estimated in
#: three or more waves the median max/min across waves is 2.2 (Uganda), 2.5
#: (Malawi) and 3.1 (Nigeria).  Two is the natural place to report from --
#: below it the pooling is doing what it claims (averaging noise), above it
#: the waves are describing different objects and the median is a compromise
#: between them.
#:
#: Niger makes the case concrete: ``(Mil, Tiya)`` is estimated in ONE of the
#: two waves it serves, because 2018-19 has no kg-known millet row at all, and
#: 4,886 rows are served a factor measured on a wave they are not in.
FOOD_KG_WAVE_SPREAD_REPORT = 2.0

#: Maximum dispersion a ``(t, j)`` price-per-kg baseline may carry and still
#: set an item's kilograms -- ``p90/p10`` where the cell has 10 or more
#: reports, ``max/min`` below that (GH #850 red team; @ligon, 2026-09-10).
#:
#: WHAT IT FIXES.  ``FOOD_KG_MIN_BASELINE`` is an ABSOLUTE floor and was the
#: only gate on the strict rung, so a cell cleared it on five reports and then
#: governed every row of that item in every unit, with no relation between the
#: two counts and no check that the reports agreed.  Measured over the cells
#: the ungated rung admitted, the max/min of their own per-report price per
#: kilogram had a MEDIAN of 7.5 (Uganda), 178 (Malawi), 125 (Nigeria), 500
#: (Ethiopia) and 1,019 (GhanaLSS), running to 9e7.  A four-report baseline
#: whose reports differed by 26% was refused by the tight exception while a
#: five-report baseline differing by nine million times was admitted in
#: silence -- and the ungated rung governs 35-98% of rows against the tight
#: exception's 0-0.7.
#:
#: THE WORKED CASE.  Niger's ``(2021-22, Mil)`` baseline is nine ``Kg`` rows
#: pricing millet at 2,286 FCFA/kg against a 250-450 retail, with max/min
#: 125.0; it used to hand a 0.33 kg tiya to all 10,107 of that item's tiya
#: rows, where a tiya is about 2.5 kg.  It is refused here.
#:
#: WHY THE STATISTIC SWITCHES WITH N.  With ten or more reports a robust
#: interdecile spread exists and one wild report should not condemn the cell;
#: below ten there is no decile to take and the extremes ARE the evidence.
#: The 3-4 report exception (:data:`FOOD_KG_TIGHT_TOLERANCE`) is not re-gated:
#: its own tolerance is far stricter, so the extra condition would be a no-op
#: wearing a second name.
#:
#: WHY 10 AND NOT 3.  Swept over 3 / 5 / 10 / 30 (the table is in
#: ``.coder/ledger/850-food-kg-item-axis-impl.md`` 8): every candidate refuses
#: Niger's millet and moves Niger 14.8-19.6% toward its answer key, but the
#: tight end is expensive elsewhere -- at 3 it costs Mali 15.8% and GhanaLSS
#: 11.2% of their kilograms, movements nothing has adjudicated. At 10 the
#: corpus is within +/-3.6% except Ethiopia, Tanzania and EthiopiaRHS are
#: untouched, and the refusal is confined to cells that are genuinely
#: incoherent.  @ligon's ruling, 2026-09-10.
#:
#: A REFUSED ROW IS NOT DROPPED.  It falls to the u-pooled ``unit`` rung --
#: the factor the library served every row before #850 -- or to ``none`` where
#: even that has no factor, and it is TAGGED: see
#: ``food_kg_factors``'s ``baseline_refused_spread`` column and
#: ``attrs['kg_factor_baseline_gate']``.  Pass ``baseline_max_spread=None`` to
#: restore the ungated rung.
FOOD_KG_BASELINE_MAX_SPREAD = 10.0

#: The eight-key map that decides which rows may ANCHOR the price-per-kg
#: baseline.  Deliberately NOT :data:`KNOWN_METRIC`: no litre, ml or cl, so a
#: volume row can enter the baseline only through a survey-supplied
#: ``Quantity_kg``, and the ``1 L = 1 kg`` approximation never propagates into
#: OTHER units' factors through the reference price.
#:
#: It was a local literal inside :func:`conversion_to_kgs` until GH #850 named
#: it.  Naming it is the whole change: widening it to the metric spellings
#: #850 added to :data:`KNOWN_METRIC` (``Grams``, ``Gramme``, ``Millilitre``)
#: would enlarge the baseline and move every inferred factor, which is a
#: measured step nobody has taken -- so it is a stated follow-up, not a
#: side effect.
_BASELINE_UNIT_CONVERSION = {
    'kg': 1, 'kilogram': 1, 'gram': 1 / 1000, 'g': 1 / 1000,
    'pound': 0.453592, 'lbs': 0.453592, 'kilogramme': 1, 'gramm': 1 / 1000,
}


# These keys restate an already coded metric quantity. They add no
# independent weight to the purchase evidence (#2444).
_METRIC_PURCHASE_KEYS = frozenset({
    'Nigeria::food_acquired::w2-metric-unit',
    'Nigeria::food_acquired::w3-metric-unit',
})


def _without_metric_totals(df):
    """Keep metric restatements on the label path, including volume opt-out.

    A second copy of a litre quantity would enter the price-per-kg baseline
    as a weighed purchase and change inferred factors even for other waves.
    Genuine survey totals retain priority. Match whole keys in a key union.
    """
    if 'Quantity_kg' not in df or 'Derivation' not in df:
        return df
    from .derivations import MULTI_SEP

    names = df['Derivation']
    marked = [name for name in names.unique() if isinstance(name, str)
              and not _METRIC_PURCHASE_KEYS.isdisjoint(name.split(MULTI_SEP))]
    if not marked:
        return df
    kg = df['Quantity_kg']
    mask = names.isin(marked).to_numpy() & kg.notna().to_numpy()
    if not mask.any():
        return df
    out = df.copy(deep=False)
    out['Quantity_kg'] = kg.mask(mask)
    return out


def _kg_inference_frame(df, quantity, unit_col):
    """Shared preparation for both arms of :func:`conversion_to_kgs`.

    Returns a copy of *df* with zeros NaN-ed, currency-denominated labels
    dropped (GH #770), ``u`` restored to the index under its canonical name,
    and a ``Kgs`` column holding each row's KNOWN kilograms -- from
    :data:`_BASELINE_UNIT_CONVERSION` where the label is metric, else from a
    survey-supplied ``Quantity_kg``.
    """
    v = _without_metric_totals(df).copy()
    v = v.replace(0, np.nan)
    #convert the value type in index level 'u' to be string
    v = v.reset_index(unit_col)
    if unit_col != 'u':
        v = v.rename(columns={unit_col: 'u'})
    # Currency-denominated labels leave the computation ENTIRELY, not just
    # the ``v_infer`` step below (GH #770).  They must not contribute to the
    # ``pkg`` price-per-kg baseline either -- a ``Value`` row carrying a
    # non-null ``Quantity_kg`` would otherwise enter it through the
    # ``.where(..., Quantity_kg)`` fill and move OTHER units' factors.  The
    # acceptance criterion is that exactly one key disappears.
    v = v[~_is_currency_denominated(v['u'])]
    # Vectorize: ``astype(str)`` followed by ``.str.lower()`` handles any
    # underlying dtype (object with NaN, pyarrow string with pd.NA,
    # Categorical from a .dta read), whereas the previous row-by-row
    # ``.apply`` could surface a Python float for an NA cell despite the
    # earlier ``astype(str)`` (pandas 2.x AttributeError: 'float' object
    # has no attribute 'lower').  Unknown units map to NaN, matching the
    # original ``unit_conversion.get(..., np.nan)`` semantics.
    factors = v['u'].astype(str).str.lower().map(
        _BASELINE_UNIT_CONVERSION).astype(float)
    v['Kgs'] = v[quantity] * factors
    # Rows with an exact per-row Quantity_kg (e.g. Malawi cfactor units, GH
    # #378) serve as kg *references* for the price-per-kg baseline -- exactly
    # as they did when they were build-time-converted to u='kg' -- but they
    # are excluded from the per-unit inference below (their kg is known, not
    # inferred).  This keeps the data-driven factors for genuinely-unknown
    # units identical before/after the Quantity_kg migration.
    if 'Quantity_kg' in v.columns:
        v['Kgs'] = v['Kgs'].where(v['Kgs'].notna(), v['Quantity_kg'])
    return v.set_index('u', append=True)


#: Levels of ``conversion_to_kgs``'s ``index`` that survive into the ITEM
#: arm's baseline group.  The household level ``i`` is deliberately dropped
#: (the item replaces it), and so is the market level ``m`` -- a market axis
#: would re-thin the very cell the floors exist to protect, and ``m`` is not
#: present at derive time anyway (it is minted by ``_add_market_index``
#: inside ``_finalize_result``, after the derived transform has run).
_WAVE_LEVELS = ('country', 't')


def _level_series(df, name):
    """Index level *name* as an object Series on ``df``'s own index."""
    return pd.Series(df.index.get_level_values(name), index=df.index,
                     dtype=object)


def conversion_to_kgs(df, price = ['Expenditure'], quantity = 'Quantity',
                      index=['t','m','i'], unit_col = 'u', *, item_col=None,
                      min_reports=FOOD_KG_MIN_REPORTS,
                      min_baseline=FOOD_KG_MIN_BASELINE,
                      min_baseline_tight=FOOD_KG_MIN_BASELINE_TIGHT,
                      tight_tolerance=FOOD_KG_TIGHT_TOLERANCE,
                      baseline_max_spread=FOOD_KG_BASELINE_MAX_SPREAD,
                      pool_countries=False,
                      _detail=False):
    """Infer local-unit -> kg conversion factors from price ratios.

    For each unit that does not appear in :data:`KNOWN_METRIC`, this
    function computes a factor by assuming the *price per kilogram*
    should be roughly constant across units for the same item/market.
    That is: if a "bunch" of item j trades at roughly 2x the unit value
    of a kg of item j, the inferred factor is 2 kg per bunch.

    The mechanics, in three steps:

    1. **the baseline** -- each row's price per kilogram
       (``price / Kgs``) is medianed over a group, giving a reference
       price for a kilogram;
    2. **step 2** -- each row's price per UNIT (``price / quantity``) is
       medianed over the same group plus ``u``, over rows whose kilograms
       are not already known;
    3. **the factor** -- their ratio, medianed over the remaining axes.

    Two things about that chain were wrong before GH #850, and both are
    fixed here.

    **Step 2 used to median ``price`` itself**, not ``price / quantity``,
    while this docstring described the result as a per-unit price.  The
    factor it returned was therefore kilograms per transaction ROW, equal to
    kilograms per unit only where ``Quantity == 1`` -- between 4.6% and 41.8%
    of the corpus's rows.  The self-test is the cheap way to see it: asked
    what a kilogram weighs, the old chain answered between 0.87 and 2.0
    depending on the country, and the deviation tracked the median quantity
    on the rows it looked at.

    **No step carried the ITEM**, so one factor per unit label served a whole
    country: Malawi's ``Piece`` is shared by 133 food items, and the 72 the
    data can estimate separately run from 1 g to 1.8 kg.  Pass
    ``item_col='j'`` for the item-keyed estimate; the default ``None``
    reproduces the old keys (and the old return type), with the corrected
    arithmetic.

    Labels in :data:`_CURRENCY_DENOMINATED_UNITS` (e.g. ``u='Value'``) are
    dropped from the whole computation before anything is inferred, so they
    never appear as a key of the result: their factor is ``1/price`` at
    ``(j, t, m)`` and a per-label constant cannot represent it (GH #770).

    The item arm's grouping, and why it is not ``index + ['j']``
    ------------------------------------------------------------
    The baseline is keyed ``(t, item)`` -- the WAVE levels of *index* plus
    the item, with the household level dropped.  Appending ``j`` to *index*
    instead would ask one household to have bought item ``j`` both in
    kilograms and in bunches within one wave, which is precisely why the
    household key fails as an item key.  The precedent for dropping the
    household is on the crop side: :func:`_survey_median_factors` groups
    ``(country, t, u, condition)`` and never carries ``i``.

    Two floors gate the item arm, and they gate different things:
    *min_reports* is the number of step-2 rows behind a ``(t, item, u)``
    estimate (the twin of :data:`SURVEY_MEDIAN_MIN_REPORTS`), and
    *min_baseline* is the number of kg-known rows behind the ``(t, item)``
    price-per-kg reference.  The second is the one that binds.  Neither
    applies to the ``item_col=None`` arm, which is ungated exactly as it was
    before #850 -- it is the FALLBACK rung, and gating a fallback would
    leave rows with nothing.

    *min_reports* is applied PER WAVE, to each ``(t, item, u)`` estimate, and
    a wave that cannot clear it contributes nothing to the cross-wave median.
    It was applied to the support SUMMED over waves until the GH #850 red team
    measured it (2026-09-10), which meant one report per wave in five waves
    cleared a floor that four reports in a single wave did not.  The crop
    side's :func:`_survey_median_factors` gates per wave; so does this now.

    A THIRD gate exists on the item arm (:data:`FOOD_KG_BASELINE_MAX_SPREAD` by
    default): *baseline_max_spread* refuses a ``(t, item)`` baseline whose own
    reports disagree by more than the given factor, measured as ``p90/p10``
    where the cell has 10 or more reports and ``max/min`` below that.  Pass
    ``baseline_max_spread=None`` to disable it; see the sweep in
    ``.coder/ledger/850-food-kg-item-axis-impl.md``.

    WHAT THE ITEM ARM IS AND IS NOT.  It is exactly as good as the item's own
    kg-labelled rows.  Where those are sound it is right (Niger's cowpea comes
    back at 1.11 kg per tiya against an answer key of 1.17); where they are
    not, it is wrong AND LOCALISED, whereas the u-pooled factor it replaces
    was wrong everywhere and diluted.  Niger's millet is the worked example:
    nine ``Kg`` rows in one wave price millet at 2,286 FCFA/kg against a
    retail 250-450, and the item arm hands the resulting 0.33 kg/tiya to all
    10,107 of that item's tiya rows.  Removing a dilution is not the same
    thing as removing an error, and a movement is not a correction until
    something outside the estimate says so.

    Parameters
    ----------
    df : pandas.DataFrame
        Food-acquired frame with ``Expenditure`` and ``Quantity``
        columns and ``u`` (or ``unit_col``) in the index.
    price : list[str]
        Column(s) interpreted as expenditure for the ratio calculation.
    quantity : str
        Column interpreted as quantity.
    index : list[str]
        Groupby levels for the per-item/period median step.  At derive time
        this is ``['t', 'i']`` -- ``m`` is minted by ``_add_market_index``
        inside ``_finalize_result``, which runs AFTER the derived transform.
    unit_col : str
        Name of the unit index level; renamed to ``u`` if different.
    item_col : str or None, default None
        Index level naming the item.  ``None`` keeps the pre-#850 keys and
        the ``dict[str, float]`` return.  ``'j'`` keys the result on
        ``(item, unit)``.
    min_reports : int, default :data:`FOOD_KG_MIN_REPORTS`
        Floor on the step-2 support behind a ``(t, item, u)`` estimate.
    min_baseline : int, default :data:`FOOD_KG_MIN_BASELINE`
        Floor on the kg-known rows behind a ``(t, item)`` baseline.
    min_baseline_tight, tight_tolerance
        The dispersion-gated exception to *min_baseline*: a baseline with
        between *min_baseline_tight* and ``min_baseline - 1`` reports is
        accepted when the max/min of its per-report price per kilogram is at
        or below *tight_tolerance*.  See :data:`FOOD_KG_TIGHT_TOLERANCE` for
        why the spread is a range and not an IQR.
    baseline_max_spread : float or None, default :data:`FOOD_KG_BASELINE_MAX_SPREAD`
        When given, a ``(t, item)`` baseline whose reports disagree by more
        than this factor is REFUSED however many of them there are --
        ``p90/p10`` at N >= 10, ``max/min`` below it.  Pass ``None`` to disable;
        the tight rung is unaffected (its own tolerance is stricter).
    pool_countries : bool, default False
        When ``False`` (default), a frame carrying multiple countries is
        refused because a ``{unit: kg}`` map names no country.  When ``True``,
        ``country`` is prepended to the domestic price-ratio grouping on both
        the ``item_col=None`` arm (``(country, *index)``) and the item arm
        (``(country, [t,] item)``) so local currency cancels within each
        country before the completed dimensionless ``kg/unit`` ratios are
        pooled across countries.

    Returns
    -------
    dict[str, float] or dict[tuple[str, str], float]
        Mapping of unit label -> inferred kg factor when ``item_col is
        None``; of ``(item, unit)`` -> factor when it is given.  Keys are the
        RAW ``u`` label with its case PRESERVED -- the grouping is on the raw
        label, so ``Calebasse`` and ``calebasse`` come back as two entries
        with two factors.  (The docstring used to say "(lowercased)", which
        was false; :func:`_get_kg_factors` is where the lower-casing happens,
        and it reports the resulting clashes -- see
        :class:`UnitLabelCollisionWarning`.)  Units in :data:`KNOWN_METRIC`
        remain in the step-2 price-ratio inference pool (returning their
        price-ratio estimates when eligible under the arm's support/spread
        gates and carrying missing ``Quantity_kg`` after
        :func:`_without_metric_totals` masks designated wave-level metric
        purchase restatements and :func:`_kg_inference_frame` normalizes
        ``Quantity_kg == 0`` to ``NaN``) so downstream callers
        (:func:`_get_kg_factors`, :func:`food_kg_factors`) can check
        stated-vs-inferred agreement (:class:`StatedVsInferredKgWarning`)
        before overriding them with deterministic :func:`_seeded_kg_factors`;
        units in :data:`_CURRENCY_DENOMINATED_UNITS`, rows retaining any
        non-null ``Quantity_kg`` after masking and zero normalization, or units
        that cannot be inferred are absent from the output.

        With ``_detail=True`` the item arm returns the underlying frame
        instead -- indexed ``(item, unit)`` with columns ``kg_per_unit``,
        ``support``, ``n_waves``, ``wave_spread`` and ``baseline_tight``.
        Private: it exists so :func:`food_kg_factors` can report WHICH rung,
        WHICH baseline and HOW MANY WAVES served a row without estimating
        twice.
    """
    if not isinstance(pool_countries, bool):
        raise TypeError("pool_countries must be a boolean")
    if has_country(df):
        country_codes(df, 'conversion_to_kgs')
    if not pool_countries:
        refuse_pooled(df, 'conversion_to_kgs', 'a {unit: kg} answer cannot say whose unit it is')
    if has_country(df):
        if 'country' not in (df.index.names or []):
            df = df.set_index('country', append=True)
        elif 'country' in getattr(df, 'columns', ()):
            df = df.drop(columns='country')
    eff_index = (
        ['country'] + [k for k in index if k != 'country']
        if 'country' in (df.index.names or [])
        else list(index)
    )
    v = _kg_inference_frame(df, quantity, unit_col)
    v_infer = (v[v['Quantity_kg'].isna()] if 'Quantity_kg' in v.columns else v)

    if item_col is None:
        pkg = v[price].divide(v['Kgs'], axis=0)
        pkg = pkg.groupby(eff_index).median().median(axis=1)
        # GH #850 defect (b): the per-unit price the docstring promises.
        # ``price`` may name several columns, so divide before the groupby
        # and keep the existing "median across price columns" reduction.
        po = (v_infer[price].divide(v_infer[quantity], axis=0)
              .groupby(eff_index + ['u']).median().median(axis=1))
        kgper = (po / pkg).dropna()
        kgper = kgper.groupby('u').median()
        #convert to dict
        return kgper.to_dict()

    # --- the item arm ------------------------------------------------------
    if item_col not in (v.index.names or []):
        raise KeyError(
            f"conversion_to_kgs(item_col={item_col!r}): no such index level; "
            f"have {list(v.index.names)}")

    wave = [n for n in eff_index if n in _WAVE_LEVELS]
    base_keys = wave + [item_col]

    # ``median(axis=1)`` BEFORE the groupby rather than after it: the item arm
    # needs the per-ROW price per kilogram (for the dispersion gate), and with
    # the single ``price`` column every caller uses the two orders agree.
    ppk = v[price].divide(v['Kgs'], axis=0).median(axis=1).replace(
        [np.inf, -np.inf], np.nan)
    # ``dropna=False`` -- pandas would otherwise DELETE an NA-keyed group
    # (CLAUDE.md, "Grain Collapse" 3b) and under-report the support behind
    # the cells that remain.  NA keys are dropped from the DELIVERED map
    # below instead, so such a row falls to the unit rung rather than being
    # served a factor pooled over "no item".
    gb = ppk.groupby([_level_series(v, k) for k in base_keys], dropna=False)
    base = pd.DataFrame({'median': gb.median(), 'n': gb.count(),
                         'hi': gb.max(), 'lo': gb.min()})
    base.index.names = base_keys
    spread = base['hi'] / base['lo']
    strict = base['n'] >= min_baseline
    if baseline_max_spread is not None:
        # ON BY DEFAULT (:data:`FOOD_KG_BASELINE_MAX_SPREAD`; GH #1509, after
        # GH #850 red team 2026-09-10).  Without a dispersion gate on the
        # strict rung, a 4-report cell differing by 26% is refused while a
        # 5-report cell differing by nine million times is admitted without
        # comment -- and the strict rung governs 35-98% of rows.  Pass
        # ``baseline_max_spread=None`` to disable it.
        #
        # The statistic switches with N for the reason the tight gate does
        # not: with 10 or more reports a robust interdecile spread is
        # available and a single wild report should not condemn the cell,
        # while below 10 there are not enough points for a decile and the
        # extremes are the question.  Quantiles are computed ONLY when the
        # gate is enabled.
        lo10 = gb.quantile(0.10)
        hi90 = gb.quantile(0.90)
        lo10.index.names = hi90.index.names = base_keys
        wide = pd.Series(np.where(base['n'] >= 10, hi90 / lo10, spread),
                         index=base.index)
        strict = strict & (wide <= baseline_max_spread)
    # The tight rung is NOT re-gated: ``tight_tolerance`` (1.25) is stricter
    # than any *baseline_max_spread* worth proposing, so the extra condition
    # would be a no-op wearing a second name.
    tight = ((base['n'] >= min_baseline_tight) & (base['n'] < min_baseline)
             & (spread <= tight_tolerance))
    pkg = base['median'].where(strict | tight)

    up = v_infer[price].divide(v_infer[quantity], axis=0).median(
        axis=1).replace([np.inf, -np.inf], np.nan)
    g = up.groupby([_level_series(v_infer, k) for k in base_keys + ['u']],
                   dropna=False)
    po, n = g.median(), g.count()
    po.index.names = n.index.names = base_keys + ['u']
    # Explicit positional alignment rather than pandas's leading-level
    # broadcast, so the estimator does not depend on that behaviour.
    ref = pkg.reindex(po.index.droplevel('u')).to_numpy()
    est = (po / ref).replace([np.inf, -np.inf], np.nan)
    keep = est.notna().to_numpy()
    est, n = est[keep], n[keep]

    # *min_reports* gates the PER-WAVE estimate, which is what its docstring
    # has always said and what the crop side's ``_survey_median_factors``
    # does.  Until the GH #850 red team measured it, the screen was applied to
    # the support SUMMED over waves -- so one report per wave in five waves
    # cleared a floor that four reports in a single wave did not.  Filtering
    # here, before the cross-wave median, means a wave that cannot support an
    # estimate contributes none, rather than lending its row count to waves
    # that can.
    qualifies = (n >= min_reports).to_numpy()
    est, n = est[qualifies], n[qualifies]
    was_tight = (tight.reindex(est.index.droplevel('u'))
                 == True).to_numpy(dtype=bool)  # noqa: E712

    ju = [item_col, 'u']
    grp = est.groupby(ju)
    # D6 disclosure.  The delivered factor is a median ACROSS WAVES, and
    # nothing used to say across how many or how far apart -- so a cell
    # estimated in one of the two waves it serves, and a cell whose two
    # estimates differ threefold, were indistinguishable from a cell measured
    # the same way twice.  ``support`` answers "how many reports"; these two
    # answer "did the waves agree", which is the other half of the same
    # question and the half ``baseline_tight`` set the precedent for.
    detail = pd.DataFrame({'kg_per_unit': grp.median(),
                           'support': n.groupby(ju).sum(),
                           'n_waves': grp.size(),
                           'wave_spread': grp.max() / grp.min()})
    strict_est = est[~was_tight]
    if len(strict_est):
        strict_med = strict_est.groupby(ju).median()
        strict_ok = _valid_factor(strict_med) > 0
        strict_keys = strict_med.index[strict_ok]
    else:
        strict_keys = detail.index[:0]
    detail = detail[np.isfinite(detail['kg_per_unit'])
                    & (detail['kg_per_unit'] > 0)]
    # A factor whose evidence includes NO strict baseline exists ONLY because
    # of the dispersion-gated exception, which is the question a consumer is
    # actually asking ("would this row have fallen to the unit rung?").  The
    # looser reading -- "some contributing baseline was tight" -- was measured
    # too and flags 1.5x to 2.5x as many cells for a weaker claim.
    detail['baseline_tight'] = ~detail.index.isin(strict_keys)
    # An NA item or an NA unit is not an item or a unit: drop those keys so
    # the rows they came from fall to the coarser rung.
    ok = pd.notna(detail.index.get_level_values(item_col)) & pd.notna(
        detail.index.get_level_values('u'))
    detail = detail[ok]
    if _detail:
        return detail
    return detail['kg_per_unit'].to_dict()


# ---------------------------------------------------------------------------
# Derived food tables from food_acquired
# ---------------------------------------------------------------------------

# Column aliases: map legacy (Tanzania, etc.) names to the canonical names
# used by the transformation functions below.
_COLUMN_ALIASES = {
    'value_purchase': 'Expenditure',
    'expenditure': 'Expenditure',
    'quant_ttl_consume': 'Quantity',
    'quantity_consumed': 'Quantity',
    'quant_purchase': 'Quantity',  # fallback if quant_ttl_consume absent
}

# Column names that should be promoted to the 'u' index level
_UNIT_COLUMN_ALIASES = ['u', 'units', 'u_consumed', 'unit']


def _normalize_columns(df):
    """Rename legacy food_acquired columns to canonical names if needed.

    Also promotes a unit column to the 'u' index level when 'u' is not
    already in the index.
    """
    renames = {}
    for old, new in _COLUMN_ALIASES.items():
        if new not in df.columns and old in df.columns and new not in renames.values():
            renames[old] = new
    if renames:
        df = df.rename(columns=renames)

    # Promote unit column to 'u' index level if not already present
    if 'u' not in df.index.names:
        for col in _UNIT_COLUMN_ALIASES:
            if col in df.columns:
                df = df.rename(columns={col: 'u'}).set_index('u', append=True)
                break
            elif col in df.index.names and col != 'u':
                df.index = df.index.rename({col: 'u'})
                break

    return df

#: The largest ratio of inferred to stated kg-per-unit (in either direction)
#: at which the price-ratio inference is still taken as AGREEING with a label
#: that names its own metric content.  Beyond it the stated factor is served
#: and the disagreement is reported (:class:`StatedVsInferredKgWarning`).
#: Set BELOW Mali's ``Sac moyen`` -- stated 50 kg, inferred 26.2, a 1.91x
#: disagreement and the SMALLEST of the contradictions GH #838 names (``Sac
#: large`` is 3.0x, ``Gramme`` 708x): a tolerance of 2 (the wave-spread
#: sibling, :data:`FOOD_KG_WAVE_SPREAD_REPORT`) would let the canonical case
#: through.  50% estimation noise on a container whose size the label states
#: is already evidence about the unit vocabulary.
STATED_VS_INFERRED_TOLERANCE = 1.5

# Unit labels that STATE their own metric content, mapped to kilograms per
# one such unit.  Matched against the lower-cased ``u`` label, exactly.
#
# THESE ARE READ, NEVER INFERRED.  A label in here never reaches the
# price-ratio inference, so every spelling missing from this dict is a label
# whose kilograms the library invents when the questionnaire already stated
# them.  That is not hypothetical: before GH #850 the corpus's ``Millilitre``
# rows were served at 0.743 kg in Malawi and 0.266 kg in GhanaLSS against a
# true 0.001, ``Grams`` at 0.706 kg, and Mali's ``Gramme`` at 0.708 kg --
# 708x -- because the plural, the French spelling and the ``milli`` prefix
# were all absent (measured in ``slurm_logs/gh850_design/DESIGN.org``,
# "Ground truth A").
#
# The plural / French / abbreviated spellings below were added in GH #850 and
# are NOT a general licence to grow this dict by guessing: each one is a label
# a country in the corpus actually mints.  A spelling nobody uses costs a line
# here and buys nothing; a spelling somebody uses and is missing costs an
# invented weight.  GH #838's additions (``milligramme``, ``centilitre``,
# ``quintal``, ``tonne`` and plurals) each name a label the corpus mints:
# Mali's and Ethiopia's ``Centilitre``, GhanaLSS's ``milligramme``, Ethiopia's
# ``Quintal`` (the metric centner, 100 kg), Mali's / Niger's / GhanaSPS's
# ``Tonne``.
KNOWN_METRIC = {
    'kg': 1, 'kilogram': 1, 'kilogramme': 1,
    'kgs': 1, 'kilograms': 1, 'kilogrammes': 1, 'kilo': 1, 'kilos': 1,
    'g': 1/1000, 'gram': 1/1000, 'gramm': 1/1000,
    'grams': 1/1000, 'gramme': 1/1000, 'grammes': 1/1000,
    'gm': 1/1000, 'gms': 1/1000,
    'milligram': 1e-6, 'milligramme': 1e-6, 'milligrammes': 1e-6,
    # `quintal` USED TO BE HERE at 100 (the metric centner) and was removed in
    # GH #919: it is country-qualified, not universal -- the Spanish quintal is
    # 100 lb (45.36 kg), and the pound is itself regional.  It now lives in
    # `categorical_mapping/u.org`'s `u_kg` table, where a country can override
    # it; see that file for the full reasoning.  Nothing in KNOWN_METRIC may be
    # country-qualified, because `_seeded_kg_factors` lets an entry here beat
    # every country-level factor unconditionally.
    'tonne': 1000, 'tonnes': 1000,
    'l': 1, 'litre': 1, 'liter': 1, 'litres': 1, 'liters': 1,
    'ml': 1/1000, 'cl': 1/100,
    'millilitre': 1/1000, 'milliliter': 1/1000,
    'millilitres': 1/1000, 'milliliters': 1/1000, 'mili liter': 1/1000,
    'centilitre': 1/100, 'centilitres': 1/100,
    'pound': 0.453592, 'lbs': 0.453592,
}

# Subset of ``KNOWN_METRIC`` whose factors only hold under the implicit
# ``1 litre = 1 kg`` assumption (specific-gravity-1 approximation).
# Stripped from the factor map when ``volume_as_mass=False`` is requested
# at the public API.
#
# EVERY volume spelling added to ``KNOWN_METRIC`` must be added here too, or
# ``volume_as_mass=False`` silently keeps asserting 1 L = 1 kg for the new
# spelling while declining it for the old one.  ``tests/test_volume_as_mass_kwarg.py``
# pins the correspondence.
_FLUID_UNITS = ('l', 'litre', 'liter', 'litres', 'liters',
                'ml', 'cl',
                'millilitre', 'milliliter', 'millilitres', 'milliliters',
                'mili liter', 'centilitre', 'centilitres')

# Explicit-metric pattern triples: (regex, scale, is_volume).
# ``regex`` matches the numeric prefix; ``scale`` converts to kg (or kg-
# equivalent under ``volume_as_mass=True``); ``is_volume=True`` means the
# pattern is gated by the ``volume_as_mass`` kwarg.
#
# Order matters: kg before g (so "50 kg" doesn't first match "5" "0kg"),
# and the more specific patterns (``ml``, ``litre``) before less
# specific (``l``).  Decimal numbers (``0.5 kg``) are accepted.  Word
# boundaries on the unit token prevent ``20gallon`` from matching the
# ``g`` pattern.
#
# THE WORD BOUNDARY IS WHERE THIS WENT WRONG (GH #850).  ``\b`` after a
# literal ``kg`` or ``l`` does not merely permit the plural -- it FORBIDS it,
# so every one of Uganda's own container labels spelled with the plural
# declined to match and was sent to the price-ratio inference instead:
#
#   ``Sack (50 kgs)``       -> None, and served as 4.4 kg
#   ``Tin (Debe) (20 lts)`` -> None, and served as 3.3 kg
#   ``Cup/Mug(0.5lt)``      -> None, and served as 1.0 kg
#
# while ``Basket (10 kg)`` and ``Bottle(750ml)`` matched all along.  The
# repair is to spell the plural / abbreviated tokens INSIDE the alternation
# rather than to relax the boundary: ``\b`` is what stops ``20gallon``
# matching the ``g`` pattern, and dropping it would trade one silent error
# for another.  Longest alternative first within each group, so ``ltr`` is
# preferred to ``lt`` and ``kilogramme`` to ``kg``.
# The number group admits a FRACTION (``1/2``, ``1/4``, ``3/4``).  Without it
# the group matched only the digits ADJACENT to the unit token, so Uganda's
# ``Packet(1/2lt / 1/2kg)`` read as 2 kg and ``Packet(1/4lt / 1/4kg)`` as 4 kg
# -- 4x and 16x overstatements of a half- and quarter-kilo packet.  Same shape
# as the plural bug GH #850 fixed: a regex that reads PART of a
# self-describing label and asserts the result.
#
# The number group also admits a COMMA (GH #1143), and for the same reason.
# Without it ``Bouteille de 1,5 L`` matched the ``5`` adjacent to ``L`` and was
# served 5.0 kg, ``Sac (0,9 kg)`` 9.0 kg and ``12,5 cl`` 0.05 kg -- the
# French-style decimal comma every EHCVM unit vocabulary uses.  The regex only
# CAPTURES a comma token; :func:`_metric_number` decides what it means
# (decimal or thousands) and refuses anything else, so the parser returns
# ``None`` rather than reading a part of a number it cannot read whole.  The
# token captures separators even when malformed: validation belongs to
# _metric_number, and must see the whole token rather than a suffix after a
# repeated comma, slash or whitespace (ledger 1143-decimal-comma §3/§4).
# The left boundary forbids beginning at a digit or punctuation suffix.
_METRIC_NUMBER = r'(?<![\d.,])(\d[\d.,]*(?:\s*/+\s*[\d.,]*)*)'

_EXPLICIT_METRIC_PATTERNS = (
    (re.compile(_METRIC_NUMBER + r'\s*(?:kilogrammes?|kilograms?|kgs?)\b',
                re.IGNORECASE), 1, False),
    (re.compile(_METRIC_NUMBER + r'\s*(?:grammes?|grams?|gms?|grs?|g)\b',
                re.IGNORECASE), 1/1000, False),
    (re.compile(_METRIC_NUMBER + r'\s*milligrammes?\b',
                re.IGNORECASE), 1e-6, False),
    (re.compile(_METRIC_NUMBER + r'\s*tonnes?\b',
                re.IGNORECASE), 1000, False),
    (re.compile(_METRIC_NUMBER + r'\s*(?:lbs?|pounds?)\b',
                re.IGNORECASE), 0.453592, False),
    (re.compile(_METRIC_NUMBER + r'\s*millilitres?\b',
                re.IGNORECASE), 1/1000, True),
    (re.compile(_METRIC_NUMBER + r'\s*centilitres?\b',
                re.IGNORECASE), 1/100, True),
    (re.compile(_METRIC_NUMBER + r'\s*ml\b',
                re.IGNORECASE), 1/1000, True),
    (re.compile(_METRIC_NUMBER + r'\s*cl\b',
                re.IGNORECASE), 1/100, True),
    (re.compile(_METRIC_NUMBER + r'\s*(?:litres?|liters?|ltrs?|lts?|l)\b',
                re.IGNORECASE), 1, True),
)

# The two comma grammars (GH #1143).  Disjoint by construction: a decimal
# comma has exactly one comma and one or two digits after it; a thousands
# separator has every group after a comma exactly three digits long and no
# leading ``0,``.  A leading-zero comma is decimal at any precision, as in
# ``0,125`` (ledger 1143-decimal-comma §3). A token that is neither (``1,5000``,
# ``1,50,000``) is ambiguous and is refused, never guessed.
_DECIMAL_COMMA = re.compile(r'(?:\d+,\d{1,2}|0,\d+)')
_THOUSANDS_COMMA = re.compile(r'(?!0,)\d{1,3}(?:,\d{3})+')


def _metric_scalar(text):
    """Value of one number token (no fraction): dot-decimal or comma-aware.

    >>> _metric_scalar('1,5'), _metric_scalar('12,5'), _metric_scalar('1,25')
    (1.5, 12.5, 1.25)
    >>> _metric_scalar('1,500'), _metric_scalar('10,000')
    (1500.0, 10000.0)
    >>> _metric_scalar('0,500')
    0.5
    """
    t = str(text).strip()
    if ',' not in t:
        return float(t)
    if '.' not in t:
        if _DECIMAL_COMMA.fullmatch(t):
            return float(t.replace(',', '.'))
        if _THOUSANDS_COMMA.fullmatch(t):
            return float(t.replace(',', ''))
    raise ValueError(f"ambiguous comma in metric number {t!r}")


def _metric_number(text):
    """Value of a metric quantity token, which may be a fraction.

    ``'50'`` -> 50.0, ``'0.5'`` -> 0.5, ``'1/2'`` -> 0.5, ``'3/4'`` -> 0.75.

    Fractions are how Uganda's own container labels spell sub-unit sizes
    (``Packet(1/2lt / 1/2kg)``, ``Packet -medium (1/4kg)``).  Before this the
    pattern captured only the digits adjacent to the unit token, so those read
    as 2 kg and 4 kg -- a 4x and a 16x overstatement.

    A comma is read by :func:`_metric_scalar` (GH #1143): ``'1,5'`` -> 1.5,
    ``'1,500'`` -> 1500.0, and an ambiguous comma raises ``ValueError``.
    """
    t = str(text).strip()
    if '/' in t:
        num, _, den = t.partition('/')
        d = _metric_scalar(den)
        if d == 0:
            raise ZeroDivisionError(t)
        return _metric_scalar(num) / d
    return _metric_scalar(t)


def _parse_explicit_metric(s, *, volume_as_mass=True):
    """Extract a kg factor from a unit label that names its own metric content.

    Returns the kg-per-unit factor, or ``None`` if no metric content is
    found in *s*.  When *volume_as_mass* is False, volume-based patterns
    (litre, ml, cl) decline to match -- letting the caller (typically
    :func:`_get_kg_factors`) fall back to the price-ratio inference path
    for those units rather than asserting ``1 L = 1 kg`` by fiat.

    Examples
    --------
    >>> _parse_explicit_metric('50 kg Bag')
    50.0
    >>> _parse_explicit_metric('500 g packet')
    0.5
    >>> _parse_explicit_metric('1L Carton')
    1.0
    >>> _parse_explicit_metric('500 ml Bottle')
    0.5
    >>> _parse_explicit_metric('500 ml Bottle', volume_as_mass=False) is None
    True
    >>> _parse_explicit_metric('Heap (Small)') is None
    True
    >>> _parse_explicit_metric('2 lbs sack')
    0.907184

    The plural / abbreviated spellings Uganda's own container labels use
    (GH #850); each of these returned ``None`` before that fix.

    >>> _parse_explicit_metric('Sack (50 kgs)')
    50.0
    >>> _parse_explicit_metric('Tin (Debe) (20 lts)')
    20.0
    >>> _parse_explicit_metric('Cup/Mug(0.5lt)')
    0.5
    >>> _parse_explicit_metric('Jerrican (5 ltrs)')
    5.0
    >>> _parse_explicit_metric('Tin (Debe) (20 lts)', volume_as_mass=False) is None
    True
    >>> _parse_explicit_metric('20gallon drum') is None
    True

    Fractions.  Uganda's container labels spell sub-unit sizes this way, and
    before the fix the pattern captured only the digits ADJACENT to the unit
    token -- so a half-kilo packet read as 2 kg and a quarter-kilo as 4 kg.

    >>> _parse_explicit_metric('1/2 kg')
    0.5
    >>> _parse_explicit_metric('Packet(1/4lt / 1/4kg)')
    0.25
    >>> _parse_explicit_metric('Packet -medium (1/4kg)')
    0.25
    >>> _parse_explicit_metric('3/4 kg')
    0.75

    Decimal commas (GH #1143).  The EHCVM unit vocabularies spell sizes the
    French way; before the fix each of these read only the digits adjacent to
    the unit token (5.0, 9.0, 5.0 and 0.05).

    >>> _parse_explicit_metric('Bouteille de 1,5 L')
    1.5
    >>> _parse_explicit_metric('Sac (0,9 Kg)')
    0.9
    >>> _parse_explicit_metric('Filet (2,5Kg)')
    2.5
    >>> _parse_explicit_metric('12,5cl(demi walatt)')
    0.125

    A comma followed by three-digit groups is a thousands separator; a comma
    that fits neither grammar is refused rather than partly read.

    >>> _parse_explicit_metric('1,500 kg')
    1500.0
    >>> _parse_explicit_metric('0,125 kg')
    0.125
    """
    if not isinstance(s, str):
        return None
    for pattern, scale, is_volume in _EXPLICIT_METRIC_PATTERNS:
        if is_volume and not volume_as_mass:
            continue
        m = pattern.search(s)
        if m:
            # Refuse numeric suffixes after whitespace / exponent notation,
            # preserving numbered labels ("1001. 12,5 cl") and the existing
            # inner size in multiplier labels ("2x500g") (ledger §3/§4).
            if re.search(r'(?:[\d,]\s+|\d[eE][\s+-]*)$', s[:m.start()]):
                return None
            try:
                return _metric_number(m.group(1)) * scale
            except (ValueError, IndexError, ZeroDivisionError, TypeError):
                return None
    return None


def _seeded_kg_factors(df, *, volume_as_mass=True, unit_kg=None):
    """The kg factors that are READ rather than inferred.

    :data:`KNOWN_METRIC` plus whatever :func:`_parse_explicit_metric` can
    take off the frame's own ``u`` labels.  Split out of
    :func:`_get_kg_factors` for GH #850 so :func:`food_kg_factors` can seed
    the same way without also running the u-keyed price-ratio inference.

    Keys are lower-cased, matching the lookup in
    :func:`_apply_kg_conversion`.  ``KNOWN_METRIC`` wins over the parser --
    those are exact-match tokens that should not be re-derived from a
    substring.
    """
    factors = dict(KNOWN_METRIC)
    if not volume_as_mass:
        for u in _FLUID_UNITS:
            factors.pop(u, None)

    # GH #919: DECLARED factors outrank KNOWN_METRIC, and are the only layer a
    # country can override.  `unit_kg` arrives keyed on both the raw `u` label
    # and the Preferred Label, composed by `Country._unit_kg_factors` from the
    # country's merged `u` (raw -> Preferred Label) and `u_kg` (Preferred Label ->
    # kg) tables.  It is composed THERE rather than here because this function
    # must not assume either spelling: on the Country path `_aggregate_wave_data`
    # has already run `_finalize_result`, so the ladder sees SERVED labels (Niger
    # 2021-22 `Kg`, not `100. Kg`; this comment used to say otherwise), while a
    # direct call on `var/food_acquired.parquet` sees raw ones.  A
    # `volume_as_mass=False` caller still drops the fluid spellings
    # above; a declared row for a fluid unit is the country's own statement and
    # is left alone.
    #
    # GH #931 (@ligon, 2026-10-18): the CROP ladder reads the same declaration,
    # but not through this argument.  `harvest_kg_factors` can be handed a
    # pooled `Feature` frame, whose rows need one country's table each, so it
    # resolves the declaration per row (`_declared_kg_factors`) and lays it
    # over this function's output with the precedence it would have had here.
    # `tests/test_crop_kg_factor.py::test_crop_declared_overlay_equals_food_seeding`
    # pins that the two routes give the same number for the same unit.
    for key, kg in (unit_kg or {}).items():
        factors[str(key).lower()] = kg

    if 'u' in (df.index.names or []):
        labels = df.index.get_level_values('u').dropna().unique()
    elif 'u' in df.columns:
        labels = df['u'].dropna().unique()
    else:
        labels = ()
    for u in labels:
        key = str(u).lower()
        if key in factors:
            continue
        kg = _parse_explicit_metric(str(u), volume_as_mass=volume_as_mass)
        if kg is not None and np.isfinite(kg) and kg > 0:
            factors[key] = kg
    return factors


def _get_kg_factors(df, *, volume_as_mass=True, unit_kg=None):
    """Build a combined kg-per-unit mapping from known metric units,
    explicit-metric label parsing, and price-ratio inference on the data.

    Parameters
    ----------
    df : pd.DataFrame
        food_acquired-shaped DataFrame; expected to have ``u`` in the
        index (or columns).
    volume_as_mass : bool, default True
        When True (default), treat ``1 litre = 1 kg`` for fluid units
        (litre, ml, cl) -- a specific-gravity-1 approximation that's
        roughly right for water-based foods (milk, juice, soup) and
        moderately wrong for cooking oil and alcohol.  When False, fluid
        units are removed from the hand-coded factor map and from the
        explicit-metric label parser; their kg conversion (if any) then
        comes from data-driven price-ratio inference, which empirically
        recovers the actual specific gravity per (item, region, time)
        when enough kg-reporting households share the cell.
    """
    factors = _seeded_kg_factors(df, volume_as_mass=volume_as_mass, unit_kg=unit_kg)

    # Infer additional factors from price ratios where possible
    if 'Expenditure' in df.columns and 'Quantity' in df.columns:
        # Determine which index levels are available for grouping
        idx_names = list(df.index.names)
        group_levels = [n for n in ['t', 'm', 'i'] if n in idx_names]
        if group_levels:
            try:
                inferred = conversion_to_kgs(df, index=group_levels)
                # Inferred factors fill in where known metric doesn't cover.
                # Currency-denominated labels are already dropped inside
                # ``conversion_to_kgs``; re-checking here is belt and braces
                # against a future caller of that function with different
                # arguments, or a future inference path.
                #
                # SCOPE, stated exactly (review NIT 1): this guard is on the
                # INFERENCE only.  ``factors`` also gets entries from
                # ``KNOWN_METRIC`` and from the explicit-metric label parser
                # above, and neither is checked -- a label that both named a
                # currency and named metric content (``"Value (500g)"``)
                # would still be given 0.5 by the parser.  No such label
                # exists in the corpus, so this is a documented gap, not a
                # live defect; do not read the guard as "the key can never
                # come back".
                #
                # ``inferred`` is keyed on the RAW label, so case variants of
                # one unit arrive as two entries and the first merged wins.
                # Report that rather than resolving it silently: see
                # :class:`UnitLabelCollisionWarning` for why merging would be
                # a data change.  ``won`` records the label actually used.
                seeded = frozenset(factors)   # KNOWN_METRIC + label parser
                won: dict[str, tuple[str, float]] = {}
                collisions: dict[str, list[tuple[str, float]]] = {}
                contradicting: dict[str, set[tuple[str, float]]] = {}
                for unit, factor in inferred.items():
                    key = unit.lower()
                    if key in _CURRENCY_DENOMINATED_UNITS:
                        continue
                    if not (np.isfinite(factor) and factor > 0):
                        continue
                    # Only a key the INFERENCE decides can be a collision:
                    # if KNOWN_METRIC or the explicit-metric parser already
                    # seeded it, neither inferred value is used and the
                    # disagreement is inert (every corpus ``kg`` collision is
                    # this case).  Reporting those would be noise.
                    decided_here = key not in seeded
                    if decided_here and key in won and won[key][1] != factor:
                        collisions.setdefault(key, [won[key]]).append(
                            (unit, float(factor)))
                    elif key in seeded:
                        # GH #838: the label STATES its own metric content
                        # and the stated factor is served -- that precedence
                        # is the fix -- but an inference that contradicts the
                        # label by more than the tolerance is evidence about
                        # the unit vocabulary and was previously thrown away.
                        stated = factors[key]
                        worst = max(factor / stated, stated / factor)
                        if worst > STATED_VS_INFERRED_TOLERANCE:
                            contradicting.setdefault(key, set()).add(
                                (unit, float(factor)))
                    if key not in factors:
                        factors[key] = factor
                    if decided_here:
                        won.setdefault(key, (unit, float(factor)))
                if contradicting:
                    detail = '; '.join(
                        f"{k!r}: stated {factors[k]:.6g} kg, inferred "
                        + ', '.join(f"{lbl!r}->{f:.6g}"
                                    for lbl, f in sorted(v))
                        for k, v in sorted(contradicting.items()))
                    warnings.warn(
                        f"{_whose_rows(df)}_get_kg_factors: "
                        f"{len(contradicting)} unit label(s) "
                        f"STATE a metric content the price-ratio inference "
                        f"contradicts by more than "
                        f"{STATED_VS_INFERRED_TOLERANCE:g}x; the STATED "
                        f"factor is served.  {detail}.  Treat this as "
                        f"evidence about the unit vocabulary (a broken kg "
                        f"baseline, or a label that means two sizes) -- the "
                        f"inference is an estimate, the label is not.",
                        StatedVsInferredKgWarning,
                        stacklevel=2,
                    )
                if collisions:
                    detail = '; '.join(
                        f"{k!r}: " + ', '.join(f"{lbl!r}->{f:.6g}"
                                               for lbl, f in v)
                        + f" (using {won[k][0]!r})"
                        for k, v in sorted(collisions.items()))
                    warnings.warn(
                        f"_get_kg_factors: {len(collisions)} unit label(s) "
                        f"differ only in CASE but were inferred DIFFERENT kg "
                        f"factors; the lower-cased lookup keeps one "
                        f"arbitrarily.  {detail}.  Fix this in the country's "
                        f"unit vocabulary by canonicalising the spelling "
                        f"where the label is minted -- do not rely on which "
                        f"one wins here.",
                        UnitLabelCollisionWarning,
                        stacklevel=2,
                    )
            except (ValueError, ZeroDivisionError, KeyError):
                # Inference is best-effort; numeric / lookup failure means
                # we proceed with the known-metric factors only.  Programmer
                # bugs (TypeError, AttributeError) propagate.
                pass

    return factors


#: The layers :func:`food_kg_factors` resolves a row's kilograms through, in
#: precedence order.  ``none`` is a layer, not a failure: a row it serves
#: carries its NATIVE quantity into ``food_quantities(units='kgs')`` and is
#: COUNTED rather than silently absent.
#:
#: A SIBLING OF :data:`KG_FACTOR_LAYERS`, NOT A REPLACEMENT.  The crop
#: ladder's layers mean what they have always meant and must not be reordered,
#: renamed or merged with these; the two tuples answer the same question about
#: two different tables, and a row's provenance is only interpretable against
#: the ladder that produced it.
#:
#: - ``survey_kg``  -- the survey supplied this row's kilograms outright
#:   (``Quantity_kg``, GH #378).  It beats every inference, and always has.
#: - ``metric``     -- the LABEL states the kilograms: :data:`KNOWN_METRIC`,
#:   or :func:`_parse_explicit_metric` reading "50 kg Bag" off the label.
#: - ``item_unit``  -- the price-ratio inference for this row's OWN
#:   ``(item, unit)`` cell.  A sized label's cell is that size alone; an unsized
#:   label's cell reads every report of its base unit, whatever the size
#:   (:data:`_UNIT_SIZE_WORDS`, GH #1450).
#: - ``item_unit_tight`` -- the same, but the cell exists only because of the
#:   dispersion-gated baseline exception (:data:`FOOD_KG_TIGHT_TOLERANCE`).
#:   Separated because it is thinner evidence and a consumer is entitled to
#:   drop it without dropping the rung.
#: - ``item_unit_nonpurchase`` -- the disclosed fallback of GH #1509 (amendment,
#:   @ligon 2026-11-12, "Fallback rung, disclosed").  The ``item_unit``
#:   estimator, with the same floors and gates, run on the NON-purchase rows
#:   alone (own production, gifts and other self-valued rows, on both sides of
#:   the ratio), and served only to a row whose own ``(item, unit)`` cell has
#:   NO priced purchase in any wave.  A cell with ANY purchase evidence never
#:   reads it, even when that evidence fails a gate: such a row falls to
#:   ``unit`` or ``none`` exactly as without the rung.  Its place, above the
#:   u-pooled purchase rung ``unit``, was set by the maintainer (@ligon
#:   2026-11-12, "Item self-valued first"): for a cell with no purchase, the
#:   item's own self-valued ratio is preferred to a ratio pooled over OTHER
#:   items' purchases.  The two item rungs above it never compete with it --
#:   they need purchases in the cell, and it needs none -- so the order
#:   matters only against ``unit``.
#: - ``unit``       -- the u-keyed inference on purchases, pooled over every
#:   item sharing the label (and, for an unsized label, over every size of it,
#:   as the item rungs).  This is what the library served for EVERY row
#:   before GH #850, and between a fifth and a half of the inferred rows still
#:   land here, which is the argument for reporting it.  A cell with purchase
#:   evidence that the item rungs refuse lands here, never on a non-purchase
#:   rung.
#: - ``unit_nonpurchase`` -- the second, unit-level fallback of GH #1509
#:   (@ligon 2026-11-12, "Add a unit-level rung").  The ``unit`` estimator --
#:   u-keyed, pooled over every item sharing the label, ungated exactly as
#:   ``unit`` is -- run on the same non-purchase rows, and served under the
#:   same condition: the row's own ``(item, unit)`` cell has NO priced
#:   purchase in any wave, and no rung above serves it (the purchase ``unit``
#:   rung outranks it).  It is to ``item_unit_nonpurchase`` what ``unit`` is
#:   to ``item_unit``, so a row the item fallback's floors or dispersion gate
#:   refuse lands on ``unit`` where the label has a purchase factor, and here
#:   otherwise.
#: - ``none``       -- no factor.
FOOD_KG_FACTOR_LAYERS = ('survey_kg', 'metric', 'item_unit',
                         'item_unit_tight', 'item_unit_nonpurchase', 'unit',
                         'unit_nonpurchase', 'none')

#: The ``KgFactorSource`` of the GH #1509 item-level fallback rung (see
#: :data:`FOOD_KG_FACTOR_LAYERS`).  Named for what it is: the ``item_unit``
#: estimate (one row's own ``(item, unit)`` cell, the item arm's floors and
#: dispersion gate) on ``nonpurchase`` evidence.  Nothing is pooled across
#: items on it; the pooled twin is :data:`FOOD_KG_UNIT_NONPURCHASE_LAYER`.
#: Not ``item_unit_produced``: ``inkind`` and ``other`` rows are read too, and
#: a gift is not produced.
FOOD_KG_NONPURCHASE_LAYER = 'item_unit_nonpurchase'

#: The ``KgFactorSource`` of the GH #1509 unit-level fallback rung (ruling
#: @ligon 2026-11-12, "Add a unit-level rung").  Named by the same rule as
#: :data:`FOOD_KG_NONPURCHASE_LAYER`: the ``unit`` estimate (one factor per
#: ``u`` label, pooled over items, the household-keyed price ratio of
#: :func:`conversion_to_kgs` with ``item_col=None``) on ``nonpurchase``
#: evidence.  Not ``unit_produced``, for the same reason as above.
FOOD_KG_UNIT_NONPURCHASE_LAYER = 'unit_nonpurchase'

#: Both non-purchase rungs, in ladder order (the purchase ``unit`` rung sits
#: between them, :data:`FOOD_KG_FACTOR_LAYERS`).
FOOD_KG_NONPURCHASE_LAYERS = (FOOD_KG_NONPURCHASE_LAYER,
                              FOOD_KG_UNIT_NONPURCHASE_LAYER)


def _served_rows(df, serve_waves):
    """Row mask of *df* for a ``serve_waves=`` request, or ``None`` for every row.

    GH #1487.  ``None`` both when nothing was asked for and when *df* has no
    ``t`` level, which has nothing to filter on (the same pass-through as
    ``Country._restrict_to_waves``).  Compares ``str(t)``, also as it does.
    """
    if serve_waves is None or 't' not in (df.index.names or []):
        return None
    want = {str(w) for w in serve_waves}
    return np.asarray(df.index.get_level_values('t').astype(str).isin(want))


def _declared_no_kg_mask(df, no_kg, item_col='j'):
    """Rows of *df* on a declared "no kg factor" cell (GH #1042).

    *no_kg* is an iterable of ``(item, unit)`` pairs, ``unit=None`` meaning
    every unit of the item.  Returns the boolean row mask and a dict
    ``{(item, unit): row mask}`` for the per-cell report.  Labels are matched
    on :func:`_normalise_join_key`, the key the item arm itself joins on.
    """
    mask = np.zeros(len(df), dtype=bool)
    cells = {}
    if not no_kg:
        return mask, cells
    idx_names = list(df.index.names or [])
    if item_col in idx_names:
        items = df.index.get_level_values(item_col)
    elif item_col in df.columns:
        items = df[item_col]
    else:
        return mask, cells
    raw_u = (df.index.get_level_values('u') if 'u' in idx_names else df['u'])
    items = _normalise_join_key(items)
    units = _normalise_join_key(raw_u)
    for item, unit in no_kg:
        m = items == str(item).strip().lower()
        if unit is not None:
            m = m & (units == str(unit).strip().lower())
        cells[(item, unit)] = m
        mask |= m
    return mask, cells


#: The size words of the EHCVM instrument, spelled as ``food_acquired.u`` serves
#: them: ``Tas (Petit)``, the ``'{base} ({size})'`` of ``ehcvm.sized_unit``
#: (GH #1224).  Read by :func:`_unit_size_base`.
#:
#: WHY UNSIZED ROWS NEED THIS AT ALL (GH #1450).  A delivered factor has no
#: ``t`` axis, so an older wave that records no size (Burkina 2014, Mali
#: 2014-15) used to borrow an ``(item, unit)`` estimate from EHCVM's bare
#: labels.  #1224 moved those reports to ``Tas (Petit)`` and its siblings, which
#: left the older wave's ``Tas`` nearly alone in its cell.  A coarser FALLBACK
#: would not return it: the cross-wave median had changed for rows that kept
#: their rung (Mali 2014-15: 9,942 of 25,083 such ``item_unit`` rows and 33,144
#: of 40,307 ``unit`` rows), so the repair is to the POOL behind both inferred
#: arms, not a new layer.  An unsized label's step 2 reads every report of its
#: base, whatever the size; a sized label reads only itself.
#:
#: WHAT IT RESTORES, MEASURED COLD.  Mali 2014-15 and Burkina 2014 return to the
#: ``KgFactorSource`` partition they had at ``f6ed07ae9``, the last development
#: before #1224, and against EHCVM's own ``ehcvm_nsu`` weights Mali's median
#: ``|log error|`` goes 0.461 -> 0.752 -> 0.461 and Burkina's within-2x 76 -> 56 ->
#: 76%.  Burkina's kilograms return exactly; Mali 2014-15's differ by 681 of 12.56M
#: because 8,383 ``Tas`` rows on the ``unit`` rung differ by 0.24%, and that is
#: fully explained: #1224 keeps a household's two sizes as two reports where
#: ``f6ed07ae9`` summed them into one (strip and sum the labels, and the base code
#: reproduces ``f6ed07ae9`` on every row of all 8 countries).
#:
#: WHY A SIZE-FREE ROW IN AN EHCVM WAVE POOLS TOO.  Such a row did record something:
#: the instrument's size-free code, on 417,989 consumption rows against 5 with a
#: missing size.  It pools anyway because ``Tas`` is one label whichever wave it is
#: in, and a delivered factor is one number per ``(j, u)``: gating on the wave would
#: add the ``t`` axis the factor deliberately lacks.  It returns
#: those rows to their ``f6ed07ae9`` factors (the largest group is Togo's
#: ``Unité``: 8,599 rows, 2.03x).
#: Against ``ehcvm_nsu``, held for Niger, Senegal, Burkina and Mali, the evidence
#: is mixed and small: median error unchanged in five of the six cells that move
#: and 0.024 worse in the sixth, within-1.5x up in four cells and unchanged in two,
#: and more rows worse than better in four of the six (Niger 2021-22: 503 against
#: 80).  The repository holds no such weights for Togo, Benin, Guinea-Bissau or
#: CotedIvoire, so their rows, Togo's among them, are unscored.
#:
#: WHY A VOCABULARY AND NOT THE SHAPE OF THE LABEL.  A trailing parenthesis is
#: not a size, and no test on the shape separates the two in this corpus: it
#: states a quantity (``Sac (50 Kg)``, ``Paquet (250 g)``, Malawi's ``Loaf
#: (600G)``), glosses a name (``Motte (boule)``, ``Tin (Debe)``, ``carton
#: (brique)``), names a content (Ethiopia's ``Whole Animal (Sheep)``), counts
#: (Senegal's ``Tablette (30)``, Malawi's ``Grass Hoppers (25)``) or says
#: nothing (``Other (Specify)``).  Requiring two distinct suffixes on one base
#: would admit ``Whole Animal`` and make a label's meaning depend on which waves
#: were requested.
#:
#: WHY THESE WORDS AND NOT ``Small`` / ``Medium`` / ``Large``.  Uganda's and
#: Malawi's ``Heap (Small)`` predate #1224 and were never pooled, so #1224 took
#: nothing from them and restoring it moves nothing there: every label outside
#: this vocabulary stays its own cell, exactly as before.  Whether Malawi's bare
#: ``Heap`` should pool its sizes is a separate question with its own
#: measurement, not a side effect of this one.
#:
#: IT CANNOT DRIFT FROM ``ehcvm.py`` UNSEEN, by a chain of two tests.  ``ehcvm.py``
#: holds no closed set to import: ``size_label`` serves whatever value label a
#: file carries.  The closed list is ``SIZES`` in ``tests/test_ehcvm_7day.py``, and
#: ``test_every_size_suffix_is_the_countrys_own`` fails on any suffix a delivered
#: cell serves outside it.  ``tests/test_food_kg_size_pool.py`` fails unless this
#: set is the union of ``SIZES`` and ``ehcvm.size_label`` leaves each word alone.
#: Nothing in ``ehcvm.py`` imports this: ``tests/test_ehcvm_unit_size.py`` pins that
#: no kg symbol reaches that closure.  A word missing here costs a pool, not a
#: fabricated factor: the label stays its own cell, as it is on the base code.
_UNIT_SIZE_WORDS = frozenset({
    'Petit', 'Moyen', 'Grand', 'Quart', 'Demi', 'Entier',
    'Très petit', 'Très petite', 'Très grand', 'Autre taille',
    'Sans brassée', 'Avec 1 brassée', 'Avec 2 brassées',
    'A 2 doigts', 'A 3 doigts', 'A 5 doigts',
    'Pequeno', 'Medio', 'Grande', 'Inteiro',
    '98',       # Togo 2018's size code with no value label (GH #1224)
})
_UNIT_SIZE_SUFFIX = re.compile(r'^(.+) \(([^()]*)\)$')


def _unit_size_base(label):
    """The unit a sized ``u`` label is a size OF, else ``None`` (GH #1450).

    >>> _unit_size_base('Tas (Petit)')
    'Tas'
    >>> _unit_size_base('Sac (50 Kg) (Moyen)')
    'Sac (50 Kg)'
    >>> _unit_size_base('662 (Moyen)')
    '662'
    >>> _unit_size_base('Bouquet (98)')
    'Bouquet'

    Not a size: a stated quantity, another country's own suffix, a count, or a
    gloss.

    >>> _unit_size_base('Sac (50 Kg)') is None
    True
    >>> _unit_size_base('Heap (Small)') is None
    True
    >>> _unit_size_base('Tablette (30)') is None
    True
    >>> _unit_size_base('Motte (boule)') is None
    True

    A metric base is refused too.  ``ehcvm.carry_unit_size`` never mints one, and
    refusing it is what keeps the price-per-kg baseline out of the pool: a ``Kg
    (Petit)`` stripped to ``Kg`` would otherwise enter it.

    >>> _unit_size_base('Kg (Grand)') is None
    True
    """
    if not isinstance(label, str):
        return None
    m = _UNIT_SIZE_SUFFIX.match(label)
    if m is None or m.group(2) not in _UNIT_SIZE_WORDS:
        return None
    base = m.group(1)
    return None if base.strip().lower() in KNOWN_METRIC else base


def _size_pooled_frame(df):
    """*df* with every report of a sized family under one label, and who reads it.

    Returns ``(frame, rows)``: the relabelled frame, for the estimators to run
    on, and the boolean mask of rows whose own label is UNSIZED and names the base
    of a sized label in *df*.  ``(None, all-False)`` when no row qualifies, which
    is every frame with no size vocabulary in its ``u``.

    A family is matched on the stripped, lower-cased spelling the item arm joins
    on, and all of it is relabelled to ONE spelling of the base: the estimators
    group on the label as written, so a ``tas`` or ``Tas `` left alone would be a
    cell of its own beside the pool, and the mask would claim a pool it did not
    read.  No built country has such a variant or two spellings of one base; this
    is what keeps the mask true if one appears.

    RELIES ON SERVED LABELS.  A sized label carries the base as the country serves
    it, mapped at build time (``ehcvm.carry_unit_size``), while a bare label in a
    parquet keeps its raw spelling until ``_finalize_result`` maps it.  On the
    Country path ``_aggregate_wave_data`` has already done that, so stripping
    ``Sachet (Petit)`` gives the ``Sachet`` beside it.  A direct call on
    ``var/food_acquired.parquet`` finds ``139. Sachet`` there instead, which is no
    family's base and reads its own cell, so such a call pools fewer rows (red team
    on #1450: 1,254 against 10,885 in Senegal, 2,807 against 6,119 in Niger, 49,139
    against 56,953 in Burkina).  Nothing in the repository makes that call.
    """
    n = len(df)
    nothing = (None, np.zeros(n, dtype=bool))
    if not isinstance(df.index, pd.MultiIndex) or 'u' not in df.index.names:
        return nothing
    raw = df.index.get_level_values('u')
    codes, labels = pd.factorize(raw)
    labels = np.asarray(labels, dtype=object)
    bases = [_unit_size_base(lab) for lab in labels]
    # Sorted, so the spelling a family serves under does not depend on row order.
    family = {}
    for b in sorted(b for b in bases if b is not None):
        family.setdefault(b.strip().lower(), b)
    if not family:
        return nothing
    keys = [str(lab).strip().lower() for lab in labels]
    reads_pool = np.fromiter((b is None and k in family
                              for k, b in zip(keys, bases)),
                             dtype=bool, count=len(labels))
    if not reads_pool.any():
        return nothing
    known = codes >= 0
    rows = np.zeros(n, dtype=bool)
    rows[known] = reads_pool[codes[known]]
    pooled = np.array(
        [family[b.strip().lower()] if b is not None else family.get(k, lab)
         for lab, b, k in zip(labels, bases, keys)], dtype=object)
    new_u = np.full(n, np.nan, dtype=object)
    new_u[known] = pooled[codes[known]]
    frame = df.set_axis(pd.MultiIndex.from_arrays(
        [new_u if name == 'u' else df.index.get_level_values(name)
         for name in df.index.names], names=df.index.names))
    return frame, rows


#: What :func:`_inferred_kg_rungs` estimates per row.  The size pool (GH #1450)
#: takes all of them together, so a row's factor, its wave provenance and its
#: ``baseline_refused_spread`` come from one estimate.
_KG_RUNG_ARRAYS = ('kg_item', 'kg_tight', 'kg_waves', 'kg_wave_spread',
                   'refused', 'kg_unit', 'cell_priced')


def _priced_rows(df):
    """Row mask of the rows that could enter the food price ratio.

    A positive ``Expenditure`` and ``Quantity`` on a unit that is not
    currency-denominated (GH #770 takes those out of the estimate entirely).
    All False when *df* lacks either column.  Says nothing about ``s``: on the
    frame :func:`_purchase_evidence` returns it marks the priced PURCHASES.
    """
    if not {'Expenditure', 'Quantity'} <= set(df.columns):
        return np.zeros(len(df), dtype=bool)
    e = _as_float(df['Expenditure'])
    q = _as_float(df['Quantity'])
    priced = np.isfinite(e) & (e > 0) & np.isfinite(q) & (q > 0)
    u = _level_or_column(df, 'u')
    if u is not None:
        priced = priced & ~np.asarray(_is_currency_denominated(u), dtype=bool)
    return np.asarray(priced, dtype=bool)


def _inferred_kg_rungs(df, units, seeded, group_levels, item_col, gates, infer,
                       *, pool_countries=False):
    """The ``item_unit`` and ``unit`` candidates for every row of *df*.

    Split out of :func:`food_kg_factors` for GH #1450, so the labels as served
    and the labels with sizes pooled go through one estimator.  *units* is the
    lower-cased ``u`` of *df*, *gates* the floors of :func:`conversion_to_kgs`.
    With ``infer`` false every candidate is empty.

    ``cell_priced`` marks a row whose own ``(item, unit)`` cell -- on the join
    key the item arm uses, over every row of *df* -- holds at least one priced
    row (:func:`_priced_rows`), whether or not any estimate survived the
    floors.  On the purchase frame that is "this cell has purchase evidence",
    the eligibility test of both GH #1509 fallback rungs.  On the non-purchase
    frame the same two candidates are the fallbacks' (``item_unit_nonpurchase``
    from ``kg_item``, ``unit_nonpurchase`` from ``kg_unit``).
    """
    n = len(df)
    idx_names = list(df.index.names or [])
    kg_item = np.full(n, np.nan)
    kg_tight = np.zeros(n, dtype=bool)
    kg_waves = np.full(n, np.nan)
    kg_wave_spread = np.full(n, np.nan)
    refused = np.zeros(n, dtype=bool)
    kg_unit = np.full(n, np.nan)
    cell_priced = np.zeros(n, dtype=bool)
    contradicting = {}
    item_contradicting = None
    if infer:
        try:
            per_u = conversion_to_kgs(df, index=group_levels,
                                      pool_countries=pool_countries)
        except (ValueError, ZeroDivisionError, KeyError):
            per_u = {}
        # The u rung is keyed on the RAW label, exactly as
        # ``_get_kg_factors`` consumes it; lower-case here so a case
        # variant does not silently miss.
        lowered = {}
        for lbl, f in per_u.items():
            if np.isfinite(f) and f > 0:
                lowered.setdefault(str(lbl).lower(), float(f))
        # GH #838: the ladder already serves the seeded factor (the
        # ``metric`` rung outranks ``item_unit``/``unit``); what was
        # missing is the REPORT that the inference contradicted the
        # label's own stated size.  Same comparison as the
        # ``_get_kg_factors`` twin.
        contradicting.update({
            k: (seeded[k], f) for k, f in lowered.items()
            if k in seeded and seeded[k] > 0
            and max(f / seeded[k], seeded[k] / f)
            > STATED_VS_INFERRED_TOLERANCE})
        kg_unit = _valid_factor(pd.Series(np.asarray(units)).map(lowered))

        if item_col in idx_names or item_col in df.columns:
            items = (df.index.get_level_values(item_col)
                     if item_col in idx_names else df[item_col])
            raw_u = (df.index.get_level_values('u')
                     if 'u' in idx_names else df['u'])
            key_items = _normalise_join_key(items)
            key_units = _normalise_join_key(raw_u)
            key = pd.MultiIndex.from_arrays([key_items, key_units])
            # GH #1509 fallback eligibility: does this row's own cell hold a
            # priced row anywhere in the frame, whatever the floors made of it?
            # On integer cell codes: ``MultiIndex.isin`` would materialise a
            # tuple per row (5.3M of them in GhanaLSS).
            priced_here = _priced_rows(df)
            if priced_here.any():
                ci = pd.factorize(key_items)[0].astype(np.int64)
                cu = pd.factorize(key_units)[0].astype(np.int64)
                cell = ci * (int(cu.max()) + 1) + cu
                cell_priced = np.isin(cell, np.unique(cell[priced_here]))
            try:
                detail = conversion_to_kgs(
                    df, index=group_levels, item_col=item_col, **gates,
                    pool_countries=pool_countries, _detail=True)
                # GH #838, item arm: a ``(j, u)`` inference that
                # contradicts the label's own stated size.  Counted but
                # not warned here -- the u-rung merge below reports the
                # label ONCE, and this detail frame only adds which ITEMS
                # the contradiction came from.
                if detail is not None and len(detail):
                    us = detail.index.get_level_values('u').astype(
                        str).str.lower()
                    stated = pd.Series(us).map(seeded).to_numpy()
                    inf = detail['kg_per_unit'].to_numpy()
                    bad = (np.isfinite(stated) & (stated > 0)
                           & np.isfinite(inf) & (inf > 0)
                           & (np.maximum(inf / stated, stated / inf)
                              > STATED_VS_INFERRED_TOLERANCE))
                    if bad.any():
                        item_contradicting = int(bad.sum())
            except (ValueError, ZeroDivisionError, KeyError):
                detail = None
            if detail is not None and len(detail):
                ref = detail.copy()
                ref.index = pd.MultiIndex.from_arrays(
                    [_normalise_join_key(
                        ref.index.get_level_values(item_col)),
                     _normalise_join_key(ref.index.get_level_values('u'))])
                # Two raw labels differing only in case normalise onto one
                # key; keep the first, exactly as the lower-cased lookup
                # in ``_get_kg_factors`` does (which already reports the
                # clash -- see :class:`UnitLabelCollisionWarning`; a
                # second warning here would be the same news twice).
                ref = ref[~ref.index.duplicated()]
                hit = ref.reindex(key)
                kg_item = _valid_factor(hit['kg_per_unit'])
                kg_tight = (hit['baseline_tight'] == True).to_numpy(  # noqa: E712
                    dtype=bool)
                kg_waves = _as_float(hit['n_waves'])
                kg_wave_spread = _as_float(hit['wave_spread'])
            if detail is not None and gates['baseline_max_spread'] is not None:
                # Which rows the GATE cost their item factor, as
                # opposed to which rows never had one.  The honest
                # answer is a counterfactual -- "would this row have
                # been served by its own (j, u) cell with the gate
                # off?" -- so the ungated map is estimated once more
                # and differenced (even when len(detail) == 0 because
                # every gated item baseline was refused).
                try:
                    ungated = conversion_to_kgs(
                        df, index=group_levels, item_col=item_col,
                        **{**gates, 'baseline_max_spread': None},
                        pool_countries=pool_countries,
                        _detail=True)
                except (ValueError, ZeroDivisionError, KeyError):
                    ungated = None
                if ungated is not None and len(ungated):
                    uref = ungated.copy()
                    uref.index = pd.MultiIndex.from_arrays(
                        [_normalise_join_key(
                            uref.index.get_level_values(item_col)),
                         _normalise_join_key(
                             uref.index.get_level_values('u'))])
                    uref = uref[~uref.index.duplicated()]
                    would_have = _valid_factor(
                        uref.reindex(key)['kg_per_unit'])
                    refused = np.isnan(kg_item) & ~np.isnan(would_have)
    return {'kg_item': kg_item, 'kg_tight': kg_tight, 'kg_waves': kg_waves,
            'kg_wave_spread': kg_wave_spread, 'refused': refused,
            'kg_unit': kg_unit, 'cell_priced': cell_priced,
            'contradicting': contradicting,
            'item_contradicting': item_contradicting}


def _pooled_kg_rungs(df, units, seeded, group_levels, item_col, gates, infer,
                     *, pool_countries=False):
    """:func:`_inferred_kg_rungs`, and the rows that read their family's size pool.

    GH #1450: an UNSIZED label reads the cell of its base unit pooled over every
    size.  Sized rows keep the rungs computed on the labels as served, so they
    cannot move; a frame with no sized sibling for any bare label gets no pool, so
    nothing else can.  See :data:`_UNIT_SIZE_WORDS`.  ``cell_priced`` rides with
    the other arrays, so an unsized label's cell is judged on its pooled family.
    """
    rungs = _inferred_kg_rungs(df, units, seeded, group_levels, item_col,
                               gates, infer, pool_countries=pool_countries)
    pool_frame, size_pool_rows = _size_pooled_frame(df)
    if infer and pool_frame is not None:
        pool_units = pool_frame.index.get_level_values('u').astype(
            str).str.lower()
        pooled = _inferred_kg_rungs(pool_frame, pool_units, seeded,
                                    group_levels, item_col, gates, infer,
                                    pool_countries=pool_countries)
        for name in _KG_RUNG_ARRAYS:
            rungs[name] = np.where(size_pool_rows, pooled[name], rungs[name])
    return rungs, size_pool_rows


#: ``Derivation`` names whose ``Quantity_kg`` reads a table weighed for some waves of a
#: country and not others (GH #1452).  Any other ``Quantity_kg`` keeps its place in the
#: estimate, as a survey's answer about its own row.
_KG_WAVE_SCOPED_TABLES = ('nsu-national-unit-weight',)


def _rows_older_than_their_table(df):
    """``(mask, frame)`` for the waves a wave-scoped table did not reach, else ``(None, None)``.

    *mask* marks the rows of a wave where no row carries a name in
    :data:`_KG_WAVE_SCOPED_TABLES`, and *frame* is *df* with ``Quantity_kg`` NA on the
    rows that do.  An NA ``Quantity_kg`` is what an absent one is to the estimators, so
    *frame* estimates what *df* would have estimated with the table never wired.  A
    country with no such key, or no wave without one, gets ``(None, None)`` and one
    estimate, as before.
    """
    if not {'Quantity_kg', 'Derivation'} <= set(df.columns) or 't' not in (df.index.names or []):
        return None, None
    from .derivations import MULTI_SEP, parse_key

    def is_scoped(value):
        for key in value.split(MULTI_SEP):
            try:
                _, table, name = parse_key(key)
            except ValueError:
                continue
            if table == 'food_acquired' and name in _KG_WAVE_SCOPED_TABLES:
                return True
        return False

    names = df['Derivation'].astype('string')
    # Parse each distinct key union once.  A substring in another derivation's
    # name (or country/table slot) must not change an unrelated survey's vote.
    scoped = {value: is_scoped(value) for value in names.dropna().unique()}
    read = names.map(scoped).fillna(False).to_numpy(dtype=bool)
    if not read.any():
        return None, None
    waves = pd.Series(df.index.get_level_values('t').astype(str), index=range(len(df)))
    if has_country(df):
        ctry = (pd.Series(df.index.get_level_values('country').astype(str), index=range(len(df)))
                if 'country' in (df.index.names or [])
                else pd.Series(df['country'].astype(str).to_numpy(), index=range(len(df))))
        cells = pd.MultiIndex.from_arrays([ctry, waves])
        older = ~cells.isin(cells[read].unique())
    else:
        older = ~waves.isin(pd.unique(waves[read])).to_numpy()
    if not older.any():
        return None, None
    return np.asarray(older, dtype=bool), df.assign(Quantity_kg=df['Quantity_kg'].mask(read))


#: The acquisition source whose rows are EVIDENCE for the food price-ratio
#: inference (GH #1509; ruling @ligon 2026-11-12, "all purchase rows").  A
#: ``S_VALUES`` spelling, matched exactly: ``produced``, ``inkind``, ``other``,
#: an NA ``s`` and any non-canonical spelling are not known to be purchases.
_KG_EVIDENCE_SOURCE = 'purchased'

# GH #1725. The released quantities and their derived bills remain on
# food_acquired. This exact key makes them ineligible for kilogram estimation.
_GNB_ROUNDED_KEY = 'Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even'


def _rounded_kg_rows(df):
    """Positions carrying the registered key, or None for an unaffected frame."""
    if 'Derivation' not in df:
        return None
    country = df.attrs.get('country')
    if not has_country(df) and isinstance(country, str) and country != 'Guinea-Bissau':
        return None
    from .derivations import MULTI_SEP

    names = df['Derivation']
    # Trim the parts of a union as derivations.union_keys does.
    matches = [name for name in names.unique() if isinstance(name, str)
               and any(key.strip() == _GNB_ROUNDED_KEY for key in name.split(MULTI_SEP))]
    if not matches:
        return None
    marked = names.isin(matches).to_numpy(dtype=bool)
    if has_country(df):
        marked = marked & (_level_or_column(df, 'country') == 'Guinea-Bissau')
    return marked if marked.any() else None


def _purchase_rows(df):
    """Row mask of ``s == 'purchased'``, or ``None`` when *df* has no ``s``."""
    if 's' in (df.index.names or []):
        s = df.index.get_level_values('s')
    elif 's' in df.columns:
        s = df['s']
    else:
        return None
    return np.asarray(pd.Index(s).isin([_KG_EVIDENCE_SOURCE]), dtype=bool)


def _purchase_evidence(df):
    """*df* with ``Expenditure`` blanked on every row that is not a purchase.

    The eligibility filter of GH #1509.  The price ratio compares two prices
    of one item, so both have to come from the purchase regime: own production
    and gifts are valued, where they are valued at all, by the household
    (Uganda ``value_own``) or by a derivation (GhanaLSS ``8h-farmgate``), and
    below market on staples, so pooling them moves a cell by how often each
    regime lands on the ``kg`` rows and on the bunch rows.

    Blanked, not dropped: every row keeps its position, so a produced row is
    still SERVED the factor its ``(j, u)`` cell gets from purchases.  An NA
    price is what an absent one is to :func:`conversion_to_kgs`, so the row
    enters neither the baseline nor step 2, and the floors count purchases.
    Where a cell has no purchase at all, the two disclosed fallback rungs read
    the complement (:func:`_nonpurchase_evidence`, ``item_unit_nonpurchase``
    and ``unit_nonpurchase``).

    A frame with no ``s`` level or column is returned unchanged and every row
    stays evidence: there is nothing to filter on, and
    ``attrs['kg_factor_evidence']['source_level']`` says so.  Every served
    ``food_acquired`` carries ``s`` (``validate_acquisition_source`` refuses an
    NA one on every Country read), so only a direct call reaches this branch.
    """
    purchased = _purchase_rows(df)
    if purchased is None or purchased.all() or 'Expenditure' not in df.columns:
        return df
    return df.assign(Expenditure=df['Expenditure'].mask(~purchased))


def _nonpurchase_evidence(df):
    """*df* with ``Expenditure`` blanked on every PURCHASE row, or ``None``.

    The evidence of the GH #1509 fallback rungs (amendment, @ligon 2026-11-12,
    "Fallback rung, disclosed", and "Add a unit-level rung"): the complement of
    :func:`_purchase_evidence`, so each fallback's price ratio is self-valued on
    BOTH sides -- a produced bunch over a produced kilogram, of one item on the
    item rung and of one household on the unit rung -- rather than a
    self-valued numerator over a purchase baseline, which is the regime mixing
    #1509 removed.  ``None``
    when there is nothing to read: no ``s`` (every row is already evidence for
    the purchase rungs), or no priced row that is not a purchase (Burkina
    Faso, Malawi, Niger and Panama carry no non-purchase ``Expenditure``), so
    such a frame pays for no second estimate.
    """
    purchased = _purchase_rows(df)
    if purchased is None or 'Expenditure' not in df.columns:
        return None
    if not (_priced_rows(df) & ~purchased).any():
        return None
    return df.assign(Expenditure=df['Expenditure'].mask(purchased))


def _kg_evidence_ledger(df, *, read=True):
    """What the price ratio read of *df*, and what the GH #1509 filter left out.

    A PRICED row (:func:`_priced_rows`) has a positive ``Expenditure`` and
    ``Quantity`` on a unit that is not currency-denominated: a row that could
    enter the estimate.  ``priced_rows_excluded`` counts, by ``s``, the priced
    rows the PURCHASE rungs did not read; the fallback rung's own reading is
    added under ``fallback`` by :func:`food_kg_factors`.  With *read* false (no
    inference ran) both counts are zero.
    """
    purchased = _purchase_rows(df)
    ledger = {'source': _KG_EVIDENCE_SOURCE,
              'source_level': purchased is not None,
              'priced_rows_read': 0, 'priced_rows_excluded': {}}
    if not read or not {'Expenditure', 'Quantity'} <= set(df.columns):
        return ledger
    priced = _priced_rows(df)
    if purchased is None:
        ledger['priced_rows_read'] = int(priced.sum())
        return ledger
    ledger['priced_rows_read'] = int((priced & purchased).sum())
    s = pd.Series(_level_or_column(df, 's'), dtype=object)
    left_out = s[priced & ~purchased]
    ledger['priced_rows_excluded'] = {
        ('<NA>' if pd.isna(k) else str(k)): int(n)
        for k, n in left_out.value_counts(dropna=False).items()}
    return ledger


def _rounded_kg_record(df, marked, keep, source, *, infer, fallback_ran):
    """Count fit exclusions and conversions of served positive reports (#1725)."""
    priced = _priced_rows(df)
    eligible = ~marked
    purchases = _purchase_rows(df)
    if purchases is not None and not fallback_ran:
        eligible &= purchases
    q = _as_float(df['Quantity']) if 'Quantity' in df else np.zeros(len(df))
    positive = marked & np.isfinite(q) & (q > 0)
    if keep is not None:
        positive = positive[keep]
    direct = positive & np.isin(source, ('metric', 'survey_kg'))
    inferred = positive & ~direct & (source != 'none')

    waves, borrowed = [], {}
    if infer and 't' in df.index.names:
        t = df.index.get_level_values('t')
        waves = sorted(str(w) for w in t[eligible & priced].dropna().unique())
        # A wave with eligible prices may still fail the support gates.
        # Attribute conversions only when every possible bill came from
        # one known wave in one country, including measured-kg baselines.
        bill = _as_float(df['Expenditure'])
        possible = eligible & np.isfinite(bill) & (bill != 0)
        donors = t[possible & ~_is_currency_denominated(_level_or_column(df, 'u'))].unique()
        if (len(donors) == 1 and pd.notna(donors[0]) and inferred.any()
                and not is_pooled(df, 'food_kg_factors')):
            served = t if keep is None else t[keep]
            count = int((inferred & served.notna() & ~served.isin(donors)).sum())
            if count:
                borrowed[str(donors[0])] = count
    return {
        'key': _GNB_ROUNDED_KEY, 'unit': 'kg',
        'rows_excluded': int(marked.sum()),
        'priced_rows_excluded': int((marked & priced).sum()) if infer else 0,
        'eligible_price_waves': waves,
        'positive_reports': int(positive.sum()), 'direct': int(direct.sum()),
        'inferred': int(inferred.sum()), 'borrowed_from': borrowed,
        'without_factor': int((positive & (source == 'none')).sum()),
    }


def food_kg_factors(df, *, volume_as_mass=True, item_col='j', unit_kg=None,
                    min_reports=FOOD_KG_MIN_REPORTS,
                    min_baseline=FOOD_KG_MIN_BASELINE,
                    min_baseline_tight=FOOD_KG_MIN_BASELINE_TIGHT,
                    tight_tolerance=FOOD_KG_TIGHT_TOLERANCE,
                    baseline_max_spread=FOOD_KG_BASELINE_MAX_SPREAD,
                    no_kg=None, serve_waves=None, pool_countries=False):
    """Per-ROW kg-per-unit for a ``food_acquired`` frame, with provenance.

    The food twin of :func:`harvest_kg_factors`, and deliberately the same
    shape: one row per input row, a resolved ``kg_per_unit``, a
    ``KgFactorSource`` drawn from :data:`FOOD_KG_FACTOR_LAYERS`, the
    per-layer candidates beside it, and counts in
    ``attrs['kg_factor_sources']`` that PARTITION the frame.

    Why per-row at all (GH #850): once the inference carries an item axis, a
    factor is no longer a property of the unit label, so there is no dict to
    return.  And the ladder is now worth reporting -- a row served by its own
    ``(j, u)`` cell and a row served by the u-pooled fallback were
    indistinguishable before, and after this change they differ by more than
    they did before it.

    Parameters
    ----------
    df : pandas.DataFrame
        ``food_acquired``-shaped, with ``u`` in the index and ``Quantity`` /
        ``Expenditure`` columns.  Without ``Expenditure`` there is nothing to
        take a price ratio of, and only the ``survey_kg`` / ``metric`` layers
        can serve a row.
    item_col : str, default ``'j'``
        The item level.  Absent from the frame -> the item rungs serve
        nothing and every inferred row falls to ``unit``; the layers still
        partition.
    volume_as_mass, min_reports, min_baseline, min_baseline_tight, tight_tolerance
        Passed through; see :func:`conversion_to_kgs`.
    no_kg : iterable of ``(item, unit)`` pairs, optional
        Declared cells for which NO INFERRED kilogram is minted (GH #1042):
        matching rows lose the ``item_unit`` / ``item_unit_tight`` / ``unit``
        candidates and are served ``none`` -- carried in their native unit --
        unless the survey's own kilograms (``survey_kg``) or the label's
        stated metric content (``metric``) serve them, exactly as for a
        missing-unit sentinel.  ``unit=None`` declares every unit of the
        item.  Matched on stripped, lower-cased labels as this function sees
        them, which on the Country path are the served ones (see
        :func:`_size_pooled_frame`).  The declared rows still enter the
        estimators as evidence (the purchases among them, GH #1509): this
        refuses to SERVE a factor, it does not
        re-estimate anyone
        else's.  A country declares its cells in ``_/no_kg_factor.yml``
        (read at read time by ``Country._no_kg_factor_cells``).  A declared
        cell that matches no row emits :class:`UnmatchedNoKgCellWarning`
        (a misspelt label, or a frame without such rows).
    serve_waves : collection of wave labels, optional
        Estimate using eligible rows across *df*. Return rows whose ``t`` is
        listed (GH #1487), so a request for some waves is a slice of the
        request for all of them.  The cells and baselines read all of *df*;
        the returned frame, its ``attrs`` and the row-level warnings describe
        the served rows alone.  ``None`` serves every row.
    pool_countries : bool, default False
        When ``False`` (default) and *df* carries ``country``, estimate factors
        within each country separately (accepting ``{country: ...}`` mappings
        for *unit_kg* and *no_kg*; multi-country frames — and single-country
        frames passed a country-keyed *unit_kg* or *no_kg* mapping — key
        ``attrs`` by country, whereas single-country frames with flat
        *unit_kg* / *no_kg* keep flat ``attrs``).  When
        ``True``, form each ``(country, t, item)`` (and ``(country, t, [m,] i)``
        unit-fallback) baseline in its own local currency and pool the resulting
        dimensionless ``kg/unit`` ratios across countries; *unit_kg* and
        *no_kg* must then be shared declarations (not country-keyed records)
        and ``attrs`` are emitted as whole-frame summaries.

    Returns
    -------
    pandas.DataFrame
        Indexed like *df* (like the served rows of *df*, under
        ``serve_waves``), with columns ``kg_per_unit``, ``KgFactorSource``,
        ``kg_survey``, ``kg_metric``, ``kg_item_unit``, ``kg_item_n_waves``,
        ``kg_item_wave_spread``, ``baseline_refused_spread``, ``kg_size_pooled``
        and ``kg_unit``, then ``kg_item_unit_nonpurchase`` and
        ``kg_unit_nonpurchase`` (the two fallback rungs' candidates, NA
        wherever the row's cell has purchase evidence) and
        ``kg_cell_has_purchase`` (that eligibility test, per row; on a frame
        without ``s``, any eligible priced row).
        ``attrs['kg_factor_sources']`` maps each layer to its row count;
        ``attrs['kg_factor_wave_spread']`` reports how far the pooled waves
        disagreed; ``attrs['kg_factor_baseline_gate']`` reports how many rows
        the dispersion gate cost their own ``(item, unit)`` factor and where
        they landed instead (``rows_refused == refused_to_unit +
        refused_to_none``).  Only the first partitions the frame.
        ``attrs['kg_factor_declared_none']`` reports the *no_kg* declaration:
        ``rows_matched`` (rows on a declared cell) and ``rows_refused`` (of
        those, rows an inferred rung WOULD have served and that are now
        ``none``), per cell in ``cells``.
        ``attrs['kg_factor_catch_all']`` reports the rows on a catch-all unit
        (:data:`CATCH_ALL_UNITS`, issue 2457) the same way: ``rows_matched``,
        ``rows_refused``, and both per wave and label in ``by_wave``.
        ``attrs['kg_factor_size_pool']`` reports the rows ``kg_size_pooled``
        marks: an unsized label served by an inferred rung whose estimate pooled
        the sizes of its base (GH #1450).  ``rows_served ==
        served_by_item_rung + served_by_unit_rung``; ``labels`` names them.
        ``attrs['kg_factor_evidence']`` reports what the price ratio read (GH
        #1509): ``source`` (``'purchased'``), ``source_level`` (the frame has
        an ``s``), ``priced_rows_read`` and, by ``s``,
        ``priced_rows_excluded``, over every row the estimators read (so not
        restricted by ``serve_waves``).  On inputs carrying Guinea-Bissau's
        rounded-quantity key, ``rounded`` records the excluded rows and
        eligible price waves (#1725). It counts direct, inferred and
        unresolved positive reports in the requested waves. ``borrowed_from``
        counts inferred reports served from a uniquely identifiable other
        wave. The ``fallback`` entry is the
        fallback rungs' own account: ``layer`` (``item_unit_nonpurchase``),
        ``ran`` (the non-purchase estimate, which gives both rungs, was
        made), ``priced_rows_read`` by ``s`` (every row it read), and over the
        served rows ``rows_served`` (equal to the partition's
        ``item_unit_nonpurchase``), ``rows_served_by_s``, ``cells_served``,
        ``rows_tight`` (served through the 3-4 report baseline exception),
        ``rows_single_wave``, ``rows_over_wave_spread`` (per-wave estimates
        more than :data:`FOOD_KG_WAVE_SPREAD_REPORT` apart),
        ``rows_refused_spread`` (rows with no purchase evidence whose
        NON-purchase item baseline the dispersion gate refused, where no
        rung above the item fallback serves them; ``rows_refused_spread ==
        refused_spread_to_unit + refused_spread_to_unit_nonpurchase +
        refused_spread_to_none``, the twin of ``kg_factor_baseline_gate``),
        ``unit_rung`` (the unit-level
        rung's account: ``layer`` ``unit_nonpurchase``, ``rows_served``,
        equal to the partition's ``unit_nonpurchase``, ``rows_served_by_s``,
        ``cells_served`` and ``labels_served``) and ``none_by_reason``, which
        partitions the ``none`` rows into ``currency_unit``,
        ``missing_unit``, ``declared_no_kg``, ``catch_all_unit``,
        ``cell_has_purchase`` (a
        gated-out purchase cell: never a fallback) and ``no_estimate`` (no
        purchase evidence, and neither non-purchase estimate gives the row a
        factor).  ``attrs['kg_factor_size_pool']`` counts each fallback row
        that read a pooled family with the purchase rung it twins:
        ``item_unit_nonpurchase`` under ``served_by_item_rung``,
        ``unit_nonpurchase`` under ``served_by_unit_rung``;
        ``attrs['kg_factor_wave_spread']`` stays the purchase item rungs'
        alone.

    Notes
    -----
    WHICH ROWS ARE EVIDENCE (GH #1509; ruling @ligon 2026-11-12, "all
    purchase rows").  The inferred rungs estimate from rows whose ``s`` is
    exactly ``'purchased'`` (:func:`_purchase_evidence`), and every row is
    served: a produced or in-kind row reads the factor the purchases of its
    ``(j, u)`` give it, and falls down the ladder where they give none.  The
    floors count purchases.  ``produced``, ``inkind``, ``other`` and an NA
    ``s`` are not purchases and do not enter.  ``survey_kg`` and ``metric``
    read no price and do not move. Without ``s`` there is no source filter.
    The Guinea-Bissau rounding key still excludes a row from price
    evidence, with or without ``s`` (GH #1725).

    THE DISCLOSED FALLBACK (GH #1509 amendment, @ligon 2026-11-12, "Fallback
    rung, disclosed").  One exception, on its own rung.  A row whose own
    ``(j, u)`` cell holds NO priced purchase in ANY wave read reads
    ``item_unit_nonpurchase``: the same item estimator, with the same
    *min_reports*, *min_baseline*, tight exception and *baseline_max_spread*,
    run on the non-purchase rows alone (:func:`_nonpurchase_evidence`), so
    the ratio is self-valued on both sides rather than a self-valued price
    over a purchase baseline.  Self-valued evidence is weaker evidence --
    valued by the household or by a registered derivation, below market on
    staples -- so its rows carry their own ``KgFactorSource``.

    WHERE IT RANKS (@ligon 2026-11-12, "Item self-valued first").  The
    maintainer set the order: for a cell with no purchase evidence the item
    fallback ranks ABOVE the u-pooled purchase rung ``unit``, then comes
    ``unit_nonpurchase``, then ``none``.  The cell's own item, valued by the
    household, is preferred to a label factor pooled over OTHER items'
    purchases.  The ladder is one order,
    ``item_unit > item_unit_tight > item_unit_nonpurchase > unit >
    unit_nonpurchase > none``, because the item rungs need purchases in the
    cell and the fallbacks need none, so the first three never compete for a
    row: a cell with purchase evidence sees ``item_unit``, ``item_unit_tight``,
    ``unit``, ``none`` in the order it always had, and a cell without sees
    ``item_unit_nonpurchase``, ``unit``, ``unit_nonpurchase``, ``none``.
    Before that ruling the branch ranked ``unit`` first (an implementation
    choice, not a ruling).  Measured cold, the reorder moves 79,773 GhanaLSS
    produced rows (147 cells, 1991-92 to 2016-17) from ``unit`` to their own
    item's factor, +290,479 kg, and no row of the other ten countries
    measured.

    THE UNIT-LEVEL FALLBACK (GH #1509, @ligon 2026-11-12, "Add a unit-level
    rung").  Below ``unit``, a second, separately labelled rung,
    ``unit_nonpurchase``: the u-pooled estimator of the purchase ``unit`` rung
    (:func:`conversion_to_kgs` with ``item_col=None``: one factor per ``u``
    label, pooled over every item, each household's own price per unit over
    its own price per kilogram), run on the same non-purchase rows and served
    under the same condition -- the row's own ``(j, u)`` cell has no priced
    purchase in any wave, and no rung above serves it.  It has the purchase
    ``unit`` rung's gates and no others: currency-denominated labels leave the
    estimate, a missing-unit sentinel and a ``no_kg`` declaration refuse it,
    ``survey_kg`` and ``metric`` outrank it, a row whose kilograms the survey
    states anchors the baseline but is not estimated, an unsized label reads
    its size-pooled family, the #1452 overlay applies, and only a finite
    positive factor is served.  *min_reports*, *min_baseline*, the tight
    exception and *baseline_max_spread* are the ITEM arm's floors; the
    ``unit`` arm has never had them (:func:`conversion_to_kgs`: "it is the
    FALLBACK rung, and gating a fallback would leave rows with nothing"), so
    neither does its twin.  A row the item fallback's floors or dispersion
    gate refuse therefore falls to ``unit`` where the label has a purchase
    factor and lands here otherwise, as a refused purchase row lands on
    ``unit``.  It pools the non-purchase rows of every item sharing the
    label, including items whose own cells have purchases; only the SERVED
    row's cell must have none.  Its rows are weaker evidence than the item
    fallback's in the way ``unit`` is weaker than ``item_unit``: a label's
    factor is a median over items whose units need not weigh the same.

    A CELL WITH ANY PURCHASE EVIDENCE NEVER USES EITHER RUNG, even when that
    evidence fails a gate.  "Purchase evidence" is one priced purchase row
    (:func:`_priced_rows`) on the cell, in any wave, judged on the item arm's
    join key and, for an unsized label, on its size-pooled family; it need
    not clear any floor.  A cell whose purchases the floors or the dispersion
    gate refused falls to ``unit`` or ``none`` exactly as it would without the
    rungs (so ``kg_factor_baseline_gate``'s ``rows_refused == refused_to_unit
    + refused_to_none`` still holds).  ``survey_kg``, ``metric``, a
    missing-unit sentinel and a ``no_kg`` declaration outrank or refuse both
    as they do every inferred rung.  A frame with no ``s``, with no priced
    non-purchase row, or with no item level (the cell is ``(j, u)``) makes no
    second estimate.

    Among eligible rows the country label identifies purchases, including
    those with allocated quantities. Known case, the ``allocated-quantity``
    caveat: Cambodia 2019-20 records one total quantity and two values, so
    its purchased ``Quantity`` is ``total x spent / (spent + obtained)``
    (#108).  Its purchased unit value is then ``(spent + obtained) / total``,
    which still depends on the self-valued share; measured on the 2026-11-07
    comparison, doubling only the obtained value moves 325 purchased
    quantities and 2,574 ``Piece`` factors (0.1154 -> 0.1143 kg) even under
    this filter.  Independently measured purchase prices only, the
    alternative, was not selected.  See ``Cambodia/_/CONTENTS.org``.

    WHICH CELL A ROW READS.  A label carrying a size of the EHCVM instrument
    (``Tas (Petit)``, :func:`_unit_size_base`) reads that size alone, because a
    size is what the survey recorded.  An unsized label with sized siblings in
    the frame (``Tas``) reads the same two rungs on the frame with those sizes
    stripped, which is what it read before #1224 split the labels.  That label
    means different things by wave.  An older wave (Burkina 2014, Mali 2014-15)
    records no size at all.  An EHCVM wave does: a bare row there is the
    instrument's size-free code, on 417,989 consumption rows against 5 with a
    missing size (all Senegal 2018-19; red team on #1450).  Both pool, because a
    factor is one number per ``(j, u)`` with no wave condition, not because the
    EHCVM row lacks a size; :data:`_UNIT_SIZE_WORDS` has the measurement.  Every
    other label is its own cell and no second estimate is made.

    ONE NUMBER PER ``(j, u)`` OF THE FRAME.  The #1452 exception keeps a wave
    without NSU-table kilograms on the estimate with those kilograms removed;
    it preserves that wave's prior cross-wave pool.  Within each estimate, it
    is one number per country only
    if the frame holds the whole country, which is what ``serve_waves`` is for
    (GH #1487): ``Country`` passes every wave and names the ones it serves.

    WHAT THIS DOES NOT FIX, stated where a user will meet it.  The only
    external answer key the corpus has for a food unit is Mali's own
    questionnaire, and against it the corrected inference is BETTER and still
    WRONG: for a stated 100 / 50 / 25 kg sack it serves a median 50.0 / 34.4 /
    14.1 kg per row (0.50x / 0.69x / 0.56x of truth, up from 0.33x / 0.52x /
    0.21x).  ``Gramme`` is now exact, but only because GH #850 taught the
    label parser to READ it -- no inference was involved.  Mali's
    ``CONTENTS.org`` advice ("use native units, or ``u = 'Kg'``") therefore
    survives this change.  A price-ratio inference cannot be argued into
    being a conversion table; where a country ships one, use it (the crop
    side's ``shipped`` layer, GH #852/#854).

    ``kg_per_unit`` on a ``survey_kg`` row is the factor IMPLIED by the
    survey's own kilograms, ``Quantity_kg / Quantity``, so that
    ``Quantity * kg_per_unit`` reproduces the delivered kilograms on every
    row rather than on all but those.  Where that quotient cannot be formed
    (a missing or zero ``Quantity``) the row keeps the ladder's factor and
    still reports ``survey_kg``: the kilograms DO come from the survey, and
    the factor column is there for the price-per-kg conversion, which would
    otherwise lose a row it can serve.
    """
    if not isinstance(pool_countries, bool):
        raise TypeError("pool_countries must be a boolean")
    if has_country(df):
        country_codes(df, 'food_kg_factors')
    if not pool_countries and (
            is_pooled(df, 'food_kg_factors') or (
                has_country(df) and (is_record(unit_kg) or is_record(no_kg)))):
        return per_country(food_kg_factors, df, rows=True, records=('unit_kg', 'no_kg'),
                           served=_served_rows(df, serve_waves),
                           volume_as_mass=volume_as_mass, item_col=item_col,
                           unit_kg=unit_kg, min_reports=min_reports,
                           min_baseline=min_baseline,
                           min_baseline_tight=min_baseline_tight,
                           tight_tolerance=tight_tolerance,
                           baseline_max_spread=baseline_max_spread, no_kg=no_kg,
                           serve_waves=serve_waves,
                           pool_countries=pool_countries)
    if pool_countries and (is_record(unit_kg) or is_record(no_kg)):
        raise ValueError(
            "food_kg_factors: pool_countries=True estimates one shared factor pool "
            "across countries and cannot take country-keyed unit_kg/no_kg records; "
            "pass a shared declaration or use pool_countries=False")
    orig_index = df.index
    promoted_country_col = (
        pool_countries and 'country' in getattr(df, 'columns', ())
        and 'country' not in (df.index.names or [])
    )
    if promoted_country_col:
        attrs = dict(df.attrs)
        df = df.set_index('country', append=True)
        df.attrs = attrs
    df = _without_metric_totals(df)
    idx_names = list(df.index.names or [])
    seeded = _seeded_kg_factors(df, volume_as_mass=volume_as_mass, unit_kg=unit_kg)

    if 'u' in idx_names:
        units = df.index.get_level_values('u').astype(str).str.lower()
    elif 'u' in df.columns:
        units = df['u'].astype(str).str.lower()
    else:
        raise ValueError("food_kg_factors: expected a 'u' unit level or column")
    kg_metric = _valid_factor(pd.Series(np.asarray(units)).map(seeded))

    have_price = ('Expenditure' in df.columns and 'Quantity' in df.columns)
    local_group_levels = [n for n in ('t', 'm', 'i') if n in idx_names]
    group_levels = (['country'] + local_group_levels
                    if (pool_countries and 'country' in idx_names and local_group_levels)
                    else local_group_levels)
    gates = dict(min_reports=min_reports, min_baseline=min_baseline,
                 min_baseline_tight=min_baseline_tight,
                 tight_tolerance=tight_tolerance,
                 baseline_max_spread=baseline_max_spread)
    infer = have_price and bool(local_group_levels)
    # GH #1725. Exclude the same positions before both source filters, the
    # size pool and the older-wave overlay. Keep the originals for serving.
    marked = _rounded_kg_rows(df)
    fit = df
    if marked is not None and infer:
        fit = df.assign(**{col: df[col].mask(marked)
                           for col in ('Expenditure', 'Quantity_kg') if col in df})
    # GH #1509 (ruling @ligon 2026-11-12, "all purchase rows"): the estimators
    # read purchases only.  Every row is still served below.
    priced = _purchase_evidence(fit)
    rungs, size_pool_rows = _pooled_kg_rungs(
        priced, units, seeded, group_levels, item_col, gates, infer,
        pool_countries=pool_countries)
    # GH #1452, option B (ruling @ligon 2026-11-05): a row of a wave no
    # wave-scoped table reached reads the estimate with that table's kilograms
    # taken out, so wiring a table to the newer waves leaves an older wave's
    # factors where they were.
    older, tableless = _rows_older_than_their_table(priced)
    if infer and older is not None:
        prior, _ = _pooled_kg_rungs(
            tableless, units, seeded, group_levels, item_col, gates, infer,
            pool_countries=pool_countries)
        for name in _KG_RUNG_ARRAYS:
            rungs[name] = np.where(older, prior[name], rungs[name])
        rungs['contradicting'] = {**prior['contradicting'],
                                  **rungs['contradicting']}
    # GH #1509 amendments (@ligon 2026-11-12, "Fallback rung, disclosed",
    # "Add a unit-level rung" and "Item self-valued first"): a row whose own
    # (j, u) cell has no priced purchase in any wave may read the same two
    # estimators -- the item arm (above the purchase ``unit`` rung), then the
    # u-pooled arm (below it) -- run on the non-purchase rows alone.  One
    # estimate gives both candidates, with the
    # size pool and the #1452 overlay, exactly as the purchase estimate gives
    # ``item_unit`` and ``unit``.  Estimated only when some row's cell lacks
    # purchases and there is non-purchase evidence to read, so a
    # purchases-only country pays nothing and cannot move.  The candidates
    # are then filled for every eligible row, whichever rung serves it, so a
    # row's ``kg_item_unit_nonpurchase`` / ``kg_unit_nonpurchase`` do not
    # depend on the other rows' rungs.  The estimate's stated-vs-inferred
    # contradictions are not reported: that warning stays the purchase
    # rungs', like ``kg_factor_wave_spread``.
    have_item = item_col in idx_names or item_col in df.columns
    n_read = len(df)
    fallback = {'kg_item': np.full(n_read, np.nan),
                'kg_tight': np.zeros(n_read, dtype=bool),
                'kg_waves': np.full(n_read, np.nan),
                'kg_wave_spread': np.full(n_read, np.nan),
                'refused': np.zeros(n_read, dtype=bool),
                'kg_unit': np.full(n_read, np.nan)}
    fallback_ran = False
    fallback_read = np.zeros(n_read, dtype=bool)
    nonpurchase = _nonpurchase_evidence(fit) if (infer and have_item) else None
    if nonpurchase is not None:
        if not rungs['cell_priced'].all():
            est, _ = _pooled_kg_rungs(
                nonpurchase, units, seeded, group_levels, item_col, gates,
                infer, pool_countries=pool_countries)
            older_np, tableless_np = _rows_older_than_their_table(nonpurchase)
            if older_np is not None:
                prior_np, _ = _pooled_kg_rungs(
                    tableless_np, units, seeded, group_levels, item_col, gates,
                    infer, pool_countries=pool_countries)
                for name in _KG_RUNG_ARRAYS:
                    est[name] = np.where(older_np, prior_np[name], est[name])
            fallback = {name: est[name] for name in fallback}
            fallback_ran = True
            fallback_read = _priced_rows(nonpurchase)
    # GH #1487: the estimators above read every row; everything below reads the
    # rows a ``serve_waves=`` request serves, so the frame, the partition, the
    # other attrs and the row-level warnings all describe those rows.  What an
    # inference says about a label the request does not serve is not reported
    # (the warning's count of contradicting item cells still covers every cell
    # read); a declared no-kg cell is judged against the rows the estimators read.
    keep = _served_rows(df, serve_waves)
    evidence = df
    # GH #1509.  Over the rows the estimators READ, like the floors, so a
    # ``serve_waves=`` request reports the whole estimate.
    evidence_ledger = _kg_evidence_ledger(fit, read=infer)
    if fallback_ran:
        s_read = pd.Series(_level_or_column(evidence, 's'), dtype=object)[
            fallback_read]
        fallback_priced_read = {
            ('<NA>' if pd.isna(k) else str(k)): int(n)
            for k, n in s_read.value_counts(dropna=False).items()}
    else:
        fallback_priced_read = {}
    if keep is not None:
        served_labels = set(np.asarray(units)[keep])
        rungs['contradicting'] = {k: v for k, v in rungs['contradicting'].items()
                                  if k in served_labels}
        for name in _KG_RUNG_ARRAYS:
            rungs[name] = rungs[name][keep]
        for name in fallback:
            fallback[name] = fallback[name][keep]
        kg_metric = kg_metric[keep]
        size_pool_rows = size_pool_rows[keep]
        df = df[keep]
    kg_item = rungs['kg_item']
    kg_tight = rungs['kg_tight']
    kg_waves = rungs['kg_waves']
    kg_wave_spread = rungs['kg_wave_spread']
    refused = rungs['refused']
    kg_unit = rungs['kg_unit']
    # GH #1509: both fallbacks serve only a cell with NO priced purchase, in
    # any wave, on the cell the row reads (its size-pooled family for an
    # unsized label).  A cell whose purchases a floor or the dispersion gate
    # refused keeps that refusal and falls to ``unit`` / ``none``, never to
    # either rung.  The unit-level rung is judged on the same (j, u) cell, not
    # on the label: a label with purchases of OTHER items still serves it to a
    # cell that has none, when the purchase ``unit`` arm gave the label no
    # factor.
    cell_purchased = rungs['cell_priced']
    eligible = ~cell_purchased
    kg_np = np.where(eligible, fallback['kg_item'], np.nan)
    np_tight = fallback['kg_tight'] & eligible
    np_waves = np.where(eligible, fallback['kg_waves'], np.nan)
    np_spread = np.where(eligible, fallback['kg_wave_spread'], np.nan)
    np_refused = fallback['refused'] & eligible
    kg_unp = np.where(eligible, fallback['kg_unit'], np.nan)
    contradicting = rungs['contradicting']
    # Reported below, once it is known whether the item arm ran -- a second
    # ``conversion_to_kgs`` call can raise the warning the u-rung merge
    # already emitted, and a warning raised inside the ``try`` would be
    # swallowed by the guard meant for the estimator's numeric failures.
    item_contradicting = rungs['item_contradicting']

    # GH #838: the ladder already serves the seeded factor (the ``metric``
    # rung outranks ``item_unit``/``unit``); what was missing is the REPORT
    # that an inference contradicted the label's own stated size.  Same
    # comparison as the ``_get_kg_factors`` twin, emitted once per call,
    # OUTSIDE the estimator's ``try`` so it can never be swallowed by the
    # guard meant for numeric failures.
    if contradicting:
        detail_txt = '; '.join(
            f"{k!r}: stated {st:.6g} kg, inferred {inf:.6g}"
            for k, (st, inf) in sorted(contradicting.items()))
        items_txt = (f" (the item-keyed inference contradicts the label on "
                     f"{item_contradicting} (item, unit) cell(s))"
                     if item_contradicting else "")
        warnings.warn(
            f"{_whose_rows(df)}food_kg_factors: {len(contradicting)} unit label(s) "
            f"STATE a metric content the price-ratio inference "
            f"contradicts by more than "
            f"{STATED_VS_INFERRED_TOLERANCE:g}x; the STATED factor "
            f"is served (the ``metric`` rung).  {detail_txt}{items_txt}.  "
            f"Treat this as evidence about the unit vocabulary (a broken "
            f"kg baseline, or a label that means two sizes).",
            StatedVsInferredKgWarning,
            stacklevel=2,
        )

    # ``u='Unknown'`` / ``'Manquant'`` / a NaN label is the ABSENCE of a unit,
    # not a unit.  The crop twin has always excluded these rows from the
    # inferred layers (``harvest_kg_factors`` -> :func:`_unit_sentinel_mask`,
    # and :func:`_survey_median_factors`'s docstring states the rule: "a
    # 'group' of such rows pools containers of unrelated sizes ... such a row
    # therefore gets kilograms from its OWN reported factor or from nothing at
    # all").  The FOOD ladder did not, and nothing said so.
    #
    # Ethiopia 2011-12 (GH #874) made it loud: 22 unit-less rows -- decimal
    # slips such as a Sorghum quantity of 8,120,000 with no unit code -- were
    # served a u-pooled 0.571 kg/unit and delivered 9.88M kg of the country's
    # 12.47M.  Niger and Uganda already write this sentinel into
    # ``food_acquired``, so they have been receiving fabricated kilograms too;
    # Ethiopia only made it large enough to notice.
    #
    # Sentinel rows keep ``survey_kg`` and ``metric`` -- neither can come from
    # a pooled group, and no sentinel spelling is a metric label -- and fall
    # to ``none`` otherwise.  They POLLUTE nothing: every inferred rung groups
    # on ``u``, so sentinel rows only ever pooled with each other.
    _sentinel = _unit_sentinel_mask(df)
    if _sentinel.any():
        kg_item = np.where(_sentinel, np.nan, kg_item)
        kg_unit = np.where(_sentinel, np.nan, kg_unit)
        kg_tight = kg_tight & ~_sentinel
        kg_waves = np.where(_sentinel, np.nan, kg_waves)
        kg_wave_spread = np.where(_sentinel, np.nan, kg_wave_spread)
        refused = refused & ~_sentinel
        kg_np = np.where(_sentinel, np.nan, kg_np)
        np_tight = np_tight & ~_sentinel
        np_waves = np.where(_sentinel, np.nan, np_waves)
        np_spread = np.where(_sentinel, np.nan, np_spread)
        np_refused = np_refused & ~_sentinel
        kg_unp = np.where(_sentinel, np.nan, kg_unp)

    # GH #1042 (@ligon 2026-10-18): an item-level "no kg factor".  Some
    # (item, unit) cells have a price-ratio inference that is known to be
    # wrong -- GhanaLSS eggs: the egg 'Kilogram' rows price at the per-egg
    # price, so the (t, Egg) per-kg baseline is built from mislabelled
    # counts and (Egg, Single) comes out at 0.50 kg per egg.  A declared cell
    # is treated exactly like a sentinel row: it keeps ``survey_kg`` and
    # ``metric``, and loses every INFERRED candidate.
    no_kg = tuple((item, unit) for item, unit in (no_kg or ()))
    declared, declared_cells = _declared_no_kg_mask(df, no_kg, item_col)
    read_cells = (declared_cells if keep is None
                  else _declared_no_kg_mask(evidence, no_kg, item_col)[1])
    unmatched = [c for c in dict.fromkeys(no_kg)
                 if c not in read_cells or not read_cells[c].any()]
    if unmatched:
        country = _rows_country(df)
        where = f"{country}: " if country else ""
        desc = ', '.join(f"{item!r}/{'every unit' if unit is None else repr(unit)}"
                         for item, unit in unmatched)
        warnings.warn(UnmatchedNoKgCellWarning(
            f"{where}{len(unmatched)} declared no-kg-factor cell(s) match no "
            f"row of this frame: {desc}.  A misspelt item or unit declares "
            f"nothing; check _/no_kg_factor.yml against the frame's '{item_col}' "
            f"and 'u' labels as the wave scripts write them.  A frame "
            f"restricted to waves without such rows also lands here "
            f"(GH #1042).", country=country, cells=unmatched), stacklevel=3)
    would_infer = declared & (~np.isnan(kg_item) | ~np.isnan(kg_unit)
                              | ~np.isnan(kg_np) | ~np.isnan(kg_unp))
    if declared.any():
        kg_item = np.where(declared, np.nan, kg_item)
        kg_unit = np.where(declared, np.nan, kg_unit)
        kg_tight = kg_tight & ~declared
        kg_waves = np.where(declared, np.nan, kg_waves)
        kg_wave_spread = np.where(declared, np.nan, kg_wave_spread)
        refused = refused & ~declared
        kg_np = np.where(declared, np.nan, kg_np)
        np_tight = np_tight & ~declared
        np_waves = np.where(declared, np.nan, np_waves)
        np_spread = np.where(declared, np.nan, np_spread)
        np_refused = np_refused & ~declared
        kg_unp = np.where(declared, np.nan, kg_unp)

    # Issue 2457 (maintainer, 2026-12-24, decisions A and B): a catch-all unit
    # ("other, specify") takes no average.  Treated as a declared cell is: it
    # keeps ``survey_kg`` and ``metric`` and loses every INFERRED candidate.
    # Every inferred rung groups on ``u``, so it gives other units none either;
    # its own ``Quantity_kg`` stays evidence about the ITEM's price per kilogram.
    catch_all = _food_unit_catch_all_mask(df)
    would_average = catch_all & (~np.isnan(kg_item) | ~np.isnan(kg_unit)
                                 | ~np.isnan(kg_np) | ~np.isnan(kg_unp))
    if catch_all.any():
        kg_item = np.where(catch_all, np.nan, kg_item)
        kg_unit = np.where(catch_all, np.nan, kg_unit)
        kg_tight = kg_tight & ~catch_all
        kg_waves = np.where(catch_all, np.nan, kg_waves)
        kg_wave_spread = np.where(catch_all, np.nan, kg_wave_spread)
        refused = refused & ~catch_all
        kg_np = np.where(catch_all, np.nan, kg_np)
        np_tight = np_tight & ~catch_all
        np_waves = np.where(catch_all, np.nan, np_waves)
        np_spread = np.where(catch_all, np.nan, np_spread)
        np_refused = np_refused & ~catch_all
        kg_unp = np.where(catch_all, np.nan, kg_unp)

    kg_survey = np.full(len(df), np.nan)
    from_survey = np.zeros(len(df), dtype=bool)
    if 'Quantity_kg' in df.columns:
        qkg = _as_float(df['Quantity_kg'])
        from_survey = np.isfinite(qkg)
        with np.errstate(divide='ignore', invalid='ignore'):
            kg_survey = _valid_factor(qkg / _as_float(df['Quantity']))

    item_ok = ~np.isnan(kg_item)
    unit_ok = ~np.isnan(kg_unit)
    np_ok = ~np.isnan(kg_np)
    unp_ok = ~np.isnan(kg_unp)
    # GH #1509 (@ligon 2026-11-12, "Item self-valued first"): the item
    # fallback outranks the u-pooled purchase ``unit`` rung, which outranks the
    # unit-level fallback.  ``kg_np`` is NA wherever the cell has purchase
    # evidence (``eligible``) and ``kg_item`` is NA wherever it has none, so a
    # purchase cell's order (item rungs, ``unit``, ``none``) is unchanged.  The
    # two chains below must stay in the same order.
    resolved = np.where(
        ~np.isnan(kg_survey), kg_survey,
        np.where(~np.isnan(kg_metric), kg_metric,
                 np.where(item_ok, kg_item,
                          np.where(np_ok, kg_np,
                                   np.where(unit_ok, kg_unit, kg_unp)))))
    source = np.where(
        from_survey, 'survey_kg',
        np.where(~np.isnan(kg_metric), 'metric',
                 np.where(item_ok & ~kg_tight, 'item_unit',
                          np.where(item_ok, 'item_unit_tight',
                                   np.where(np_ok,
                                            FOOD_KG_NONPURCHASE_LAYER,
                                            np.where(unit_ok, 'unit',
                                                     np.where(
                                                         unp_ok,
                                                         FOOD_KG_UNIT_NONPURCHASE_LAYER,
                                                         'none')))))))
    on_fallback = source == FOOD_KG_NONPURCHASE_LAYER
    on_unit_fallback = source == FOOD_KG_UNIT_NONPURCHASE_LAYER

    out = pd.DataFrame({'kg_per_unit': resolved,
                        'KgFactorSource': source,
                        'kg_survey': kg_survey,
                        'kg_metric': kg_metric,
                        'kg_item_unit': kg_item,
                        'kg_item_n_waves': kg_waves,
                        'kg_item_wave_spread': kg_wave_spread,
                        'baseline_refused_spread': refused,
                        'kg_size_pooled': (size_pool_rows & np.isin(
                            source, ('item_unit', 'item_unit_tight', 'unit')
                            + FOOD_KG_NONPURCHASE_LAYERS)),
                        'kg_unit': kg_unit,
                        'kg_item_unit_nonpurchase': kg_np,
                        'kg_unit_nonpurchase': kg_unp,
                        'kg_cell_has_purchase': cell_purchased},
                       index=df.index)
    out.attrs['kg_factor_sources'] = {
        layer: int((source == layer).sum()) for layer in FOOD_KG_FACTOR_LAYERS}
    # D6's missing half.  The delivered factor is a median ACROSS WAVES, so a
    # row can be served by a cell estimated in one of the waves it covers, or
    # by one whose per-wave estimates disagree threefold -- and until the
    # GH #850 red team asked, nothing in the output said which.  Counted over
    # the rows the item rungs actually SERVE, because a spread on a cell that
    # lost the rank is not a fact about any delivered number.
    served_item = np.isin(source, ('item_unit', 'item_unit_tight'))
    wide = served_item & (kg_wave_spread > FOOD_KG_WAVE_SPREAD_REPORT)
    out.attrs['kg_factor_wave_spread'] = {
        'threshold': FOOD_KG_WAVE_SPREAD_REPORT,
        'rows_served_by_item_rung': int(served_item.sum()),
        'rows_over_threshold': int(wide.sum()),
        'rows_single_wave': int((served_item & (kg_waves == 1)).sum()),
    }
    # The dispersion gate's own ledger.  ``rows_refused`` is a COUNTERFACTUAL
    # count -- rows the gate cost their own ``(item, unit)`` factor -- and is
    # NOT a layer: those rows are served by the ladder like any others, by the
    # u-pooled ``unit`` rung (the factor the library gave every row before
    # GH #850) or by ``none`` where even that has none.  Counting them as a
    # sixth layer would double-count them and break the partition; they ride
    # alongside, exactly as ``reported_implausible`` does on the crop side.
    # Only rows the item rung could actually have SERVED: a seeded metric
    # label or a survey kilogram outranks it either way, so the gate cost
    # those rows nothing.  With this restriction the three counts satisfy
    # ``rows_refused == refused_to_unit + refused_to_none``, which is the
    # invariant a reader will check.
    refused = refused & np.isnan(kg_survey) & np.isnan(kg_metric)
    out['baseline_refused_spread'] = refused
    # A diagnostic beside the partition (the rows are counted in ``none`` --
    # or ``survey_kg`` / ``metric`` -- above), so a reader can see WHY a
    # declared row has no kilograms.
    declared_refused = would_infer & (source == 'none')
    out.attrs['kg_factor_declared_none'] = {
        'rows_matched': int(declared.sum()),
        'rows_refused': int(declared_refused.sum()),
        'cells': {
            f"{item}|{unit if unit is not None else '*'}": {
                'rows_matched': int(m.sum()),
                'rows_refused': int((m & declared_refused).sum())}
            for (item, unit), m in declared_cells.items()},
    }
    # Issue 2457: the same diagnostic for the catch-all units, by wave.
    out.attrs[KG_CATCH_ALL_ATTR] = _catch_all_record(
        df, catch_all, would_average & (source == 'none'),
        nest=(pool_countries and is_pooled(df, 'food_kg_factors')))
    # GH #1450.  A diagnostic beside the partition, like the gate's ledger: the
    # rows are counted in ``item_unit`` / ``item_unit_tight`` / ``unit`` above.
    # A row a higher rung serves, or that no rung serves, read no pooled cell
    # that matters, so it is not counted.
    pooled_served = out['kg_size_pooled'].to_numpy()
    out.attrs['kg_factor_size_pool'] = {
        'rows_served': int(pooled_served.sum()),
        # Each fallback is counted with the purchase rung it is the twin of:
        # ``item_unit_nonpurchase`` is item-keyed, ``unit_nonpurchase`` u-keyed.
        'served_by_item_rung': int(
            (pooled_served & np.isin(source, ('item_unit', 'item_unit_tight',
                                              FOOD_KG_NONPURCHASE_LAYER))
             ).sum()),
        'served_by_unit_rung': int(
            (pooled_served & np.isin(source, ('unit',
                                              FOOD_KG_UNIT_NONPURCHASE_LAYER))
             ).sum()),
        'labels': sorted(
            {str(u) for u in (df.index.get_level_values('u')[pooled_served]
                              if pooled_served.any() else ())}),
    }
    # GH #1509 amendments: the fallback rungs' own account, beside the
    # purchase rungs' ``priced_rows_read`` / ``priced_rows_excluded``.  The
    # rows they serve are counted in the partition too; ``none_by_reason``
    # partitions the ``none`` rows, which is where the rungs' limits show.
    s_served = (pd.Series(_level_or_column(df, 's'), dtype=object)
                if _level_or_column(df, 's') is not None else None)

    def _by_s(mask):
        if s_served is None or not mask.any():
            return {}
        return {('<NA>' if pd.isna(k) else str(k)): int(n) for k, n in
                s_served[mask].value_counts(dropna=False).items()}

    def _cells(mask):
        if not mask.any():
            return 0
        return int(len(pd.DataFrame({
            'j': _normalise_join_key(_level_or_column(df, item_col)[mask]),
            'u': _normalise_join_key(_level_or_column(df, 'u')[mask]),
        }).drop_duplicates()))

    cells_served = _cells(on_fallback)
    is_none = source == 'none'
    # The item fallback's dispersion-gate ledger, the twin of
    # ``kg_factor_baseline_gate``: rows with no purchase evidence whose
    # NON-purchase item baseline the gate refused, counted where they could
    # have been served by that rung (no rung above it serves them), and where
    # they landed instead.  Since "Item self-valued first" the purchase
    # ``unit`` rung is BELOW the item fallback, so a refused row it serves was
    # costed by the gate too.
    np_refused = np_refused & np.isin(
        source, ('unit', FOOD_KG_UNIT_NONPURCHASE_LAYER, 'none'))
    currency = np.asarray(_is_currency_denominated(
        _level_or_column(df, 'u')), dtype=bool)
    reason_currency = is_none & currency
    reason_missing = is_none & ~reason_currency & _sentinel
    reason_declared = is_none & ~reason_currency & ~reason_missing & declared
    reason_catch_all = (is_none & ~reason_currency & ~reason_missing
                        & ~reason_declared & catch_all)
    rest = (is_none & ~reason_currency & ~reason_missing & ~reason_declared
            & ~reason_catch_all)
    evidence_ledger = dict(evidence_ledger)
    evidence_ledger['fallback'] = {
        'layer': FOOD_KG_NONPURCHASE_LAYER,
        'ran': bool(fallback_ran),
        'priced_rows_read': fallback_priced_read,
        'rows_served': int(on_fallback.sum()),
        'rows_served_by_s': _by_s(on_fallback),
        'cells_served': cells_served,
        'rows_tight': int((on_fallback & np_tight).sum()),
        'rows_single_wave': int((on_fallback & (np_waves == 1)).sum()),
        'rows_over_wave_spread': int(
            (on_fallback & (np_spread > FOOD_KG_WAVE_SPREAD_REPORT)).sum()),
        'rows_refused_spread': int(np_refused.sum()),
        'refused_spread_to_unit': int((np_refused & (source == 'unit')).sum()),
        'refused_spread_to_unit_nonpurchase': int(
            (np_refused & on_unit_fallback).sum()),
        'refused_spread_to_none': int((np_refused & is_none).sum()),
        # The second, unit-level rung (GH #1509, "Add a unit-level rung"): the
        # u-pooled estimate on the same non-purchase rows, read by the same
        # second estimate (``ran``, ``priced_rows_read``).  It has no wave or
        # tight counts because the ``unit`` arm it twins carries none.
        'unit_rung': {
            'layer': FOOD_KG_UNIT_NONPURCHASE_LAYER,
            'rows_served': int(on_unit_fallback.sum()),
            'rows_served_by_s': _by_s(on_unit_fallback),
            'cells_served': _cells(on_unit_fallback),
            'labels_served': int(len(set(_normalise_join_key(
                _level_or_column(df, 'u')[on_unit_fallback])))),
        },
        'none_by_reason': {
            'currency_unit': int(reason_currency.sum()),
            'missing_unit': int(reason_missing.sum()),
            'declared_no_kg': int(reason_declared.sum()),
            'catch_all_unit': int(reason_catch_all.sum()),
            'cell_has_purchase': int((rest & cell_purchased).sum()),
            'no_estimate': int((rest & ~cell_purchased).sum()),
        },
    }
    if marked is not None:
        evidence_ledger['rounded'] = _rounded_kg_record(
            evidence, marked, keep, source, infer=infer, fallback_ran=fallback_ran)
    out.attrs['kg_factor_evidence'] = evidence_ledger
    out.attrs['kg_factor_baseline_gate'] = {
        'baseline_max_spread': baseline_max_spread,
        'rows_refused': int(refused.sum()),
        'refused_to_unit': int((refused & (source == 'unit')).sum()),
        'refused_to_none': int((refused & (source == 'none')).sum()),
    }
    # GH #962 (@ligon 2026-10-18): REPORT a missing-looking spelling that the
    # ladder served kilograms; never change its factor here.
    looks, raw_u = _missing_looking_unit_mask(df)
    hit = looks & (source != 'none')
    found = {}
    if hit.any():
        qty = (pd.to_numeric(df['Quantity'], errors='coerce').to_numpy(dtype=float)
               if 'Quantity' in df.columns else np.full(len(df), np.nan))
        kg = qty * np.asarray(resolved, dtype=float)
        for sp in sorted(set(raw_u[hit])):
            m = hit & (raw_u == sp)
            found[sp] = {'rows': int(m.sum()),
                         'kg': float(np.nansum(kg[m]))}
        country = df.attrs.get('country')
        where = f"{country}: " if country else ""
        desc = ', '.join(f"{sp!r} {v['rows']} rows / {v['kg']:,.0f} kg"
                         for sp, v in found.items())
        warnings.warn(MissingLookingUnitWarning(
            f"{where}unit spelling(s) that read as 'no unit' but are not "
            f"sentinels were given inferred kilograms: {desc}.  Check the "
            f"questionnaire: remap to U_UNKNOWN if they mean no unit was "
            f"recorded, or record them as genuine units in CONTENTS.org "
            f"(GH #962).", country=country, spellings=found), stacklevel=3)
    out.attrs['kg_factor_missing_looking'] = found
    if promoted_country_col:
        out.index = orig_index if keep is None else orig_index[keep]
    return out


def _apply_kg_conversion(df, factors):
    """Convert Quantity to kg using the factors dict.
    Returns a copy with a 'Quantity_kg' column added.

    An *exact, survey-provided* per-row ``Quantity_kg`` (e.g. Nigeria's
    ``s10bq2_cvn``, GH #378 / DESIGN_per_row_kg_quantity) takes precedence
    where it is present and non-null; the unit→factor map only fills the
    rows that lack it.  Carried as a summable quantity (not a factor) because
    the canonical index has no size level -- see the design doc.

    *factors* is either the ``{unit: kg}`` dict this function has always
    taken, or -- since GH #850 -- a PER-ROW Series of kg-per-unit, which is
    what a factor with an item axis has to be.  A Series is consumed
    POSITIONALLY (``to_numpy``), not by label: the canonical food index is
    not unique (a household buys the same item in the same unit from two
    sources in one wave), so label alignment would fan the frame out.  The
    caller must pass a Series built from THIS frame --
    :func:`food_kg_factors` returns one."""
    v = _without_metric_totals(df).copy()
    if 'u' in v.index.names:
        units = v.index.get_level_values('u').astype(str).str.lower()
    else:
        return v

    if isinstance(factors, pd.Series):
        if len(factors) != len(v):
            raise ValueError(
                f"_apply_kg_conversion: per-row factors have {len(factors)} "
                f"rows but the frame has {len(v)}; a Series is applied "
                f"positionally and must be built from this frame")
        per_unit = _as_float(factors)
    else:
        per_unit = pd.to_numeric(pd.Series(units.map(factors)),
                                 errors='coerce').to_numpy(dtype='float64',
                                                           na_value=np.nan)
    # Arithmetic on ndarrays, not on Series: the canonical food index is not
    # unique, and two Series sharing a non-unique index align rather than
    # multiply row by row.
    factor_kg = pd.Series(_as_float(v['Quantity']) * per_unit, index=v.index)
    if 'Quantity_kg' in v.columns:
        # Precomputed exact kg wins; fall back to the factor estimate only
        # where the survey didn't supply one.
        v['Quantity_kg'] = v['Quantity_kg'].where(v['Quantity_kg'].notna(),
                                                   factor_kg)
    else:
        v['Quantity_kg'] = factor_kg
    return v


# ---------------------------------------------------------------------------
# Own-production / in-kind valuation (GH #585).  OPT-IN, read-time, never
# stored.  See ``food_acquired_valued`` for the method and its bias.
# ---------------------------------------------------------------------------

#: Rungs :func:`food_acquired_valued` knows how to run, in the order EPAR's
#: consumption repo runs them (own price first, then the spatial ladder).
VALUATION_RUNGS = ('own_price', 'median_price')

#: Values ``ValuationSource`` can take when no purchase-gap rung runs.  The
#: four partition the input rows.
VALUATION_SOURCES = ('reported', 'own_price', 'median_price', 'none')

#: Rungs that value a PURCHASED row carrying no amount (GH #2147).  Kept apart
#: from :data:`VALUATION_RUNGS`, whose rungs value non-purchased rows and need
#: ``basis='total'``; a purchase-gap rung is valid under either basis.
PURCHASE_GAP_RUNGS = ('purchase_gap_median',)

#: Values ``ValuationSource`` can take when a purchase-gap rung runs.  The five
#: partition the input rows.  :data:`VALUATION_SOURCES` keeps its four, so a
#: call that names no purchase-gap rung returns exactly what it did before.
ALL_VALUATION_SOURCES = ('reported', 'own_price', 'median_price',
                         'purchase_gap_median', 'none')

#: Minimum number of distinct OTHER households whose purchases a
#: ``purchase_gap_median`` cell must hold, at every rung, the national one
#: included (maintainer ruling R2, 2026-12-17, "Keep national, disclosed").
#: Not a parameter: a derivation function takes no options (CLAUDE.md,
#: "Derived Values").  Another floor is a re-derivation from the served
#: ``food_acquired``, which holds the donors; the entry's ``inputs`` callable
#: returns only the rows the rung filled, so it cannot redo the floor.
PURCHASE_GAP_MIN_HOUSEHOLDS = 3

#: Ruling R11 (GH #2147, maintainer 2026-12-17, "Leave it blank, counted"):
#: ``{Site Q tail: reason}`` for a purchase gap whose quantity Site Q flags.
#: The reason is the value of ``food_acquired_valued``'s ``valuation_withheld``
#: column and the key of its detail in ``attrs['valuation_purchase_gaps']``;
#: ``'purchase_gaps_' + reason`` is its row count in
#: ``attrs['valuation_sources']``, and ``'withheld_' + reason`` its per-wave
#: count in ``after_valuation``.  Both tails, the scrum master's reading of
#: R11 (2026-12-18): the lower tail (``audit_near_zero``, GH #1493) is a Site Q
#: flag too.
PURCHASE_GAP_WITHHELD = {'high': 'quantity_implausibly_high',
                         'low': 'quantity_implausibly_low'}

#: Issue 2457 (maintainer, 2026-12-24): ``median_price`` and
#: ``purchase_gap_median`` neither price a row in a catch-all unit
#: (:data:`CATCH_ALL_UNITS`) nor take a price from one. The label alone does
#: not establish a common size. ``own_price`` can still use eligible purchases
#: within the household. A gap carries this reason in ``valuation_withheld``.
#: ``candidates_``, ``purchases_`` and ``purchase_gaps_``
#: plus the reason are row counts in ``attrs['valuation_sources']``, and
#: ``'withheld_' + reason`` the per-wave count in ``after_valuation``.
VALUATION_CATCH_ALL = 'unit_catch_all'

#: How a ``food_acquired`` ``Derivation`` key bears on whether a PURCHASED
#: row's amount may price another household's gap (GH #2147, ruling R7).  The
#: test is whether another household's data enters the amount, or whether the
#: amount is unusable as a price:
#:
#: ``own-evidence``
#:     the amount is the household's own transaction; the row donates.
#: ``estimated-from-others``
#:     the amount was estimated from other households' prices; never donates.
#: ``suspect-lot``
#:     the household's own amount, through a quantity the key flags as
#:     computed; never donates (conservative, ruling R7).
#: ``withheld``
#:     the key blanks the quantity or the amount, so a row carrying it holds
#:     no price; never donates.
#:
#: A key whose country slot is empty (``::food_acquired::name``) classifies
#: that name in every country.  A key not listed here donates and is counted
#: in ``attrs['valuation_purchase_gaps']['donors_unclassified']``;
#: ``tests/test_purchase_gap_valuation.py`` fails on any registered
#: ``food_acquired`` key whose ``columns`` include ``Expenditure`` and that is
#: not listed.
PURCHASE_GAP_DONOR_CLASSES = {
    # GH #876: the household's own last purchase, quantity x s07bq08/s07bq07a.
    # Stamped on gap rows too, so its presence alone never excludes a donor.
    '::food_acquired::7day-purchase-at-last-purchase-unit-value': 'own-evidence',
    'CotedIvoire::food_acquired::s07bq03a-outlier-replaced-withheld': 'withheld',
    # A flag on the consumed quantity; the unit value is the household's own.
    'CotedIvoire::food_acquired::s07bq03a-partial-triplet-conversion': 'own-evidence',
    # Produced rows only, valued at the household's own reported price.
    'GhanaLSS::food_acquired::12b-fortnight': 'own-evidence',
    'GhanaLSS::food_acquired::8h-farmgate': 'own-evidence',
    # Released quantities rounded; the unit value is the household's own.
    _GNB_ROUNDED_KEY: 'own-evidence',
    'Guinea-Bissau::food_acquired::s07bq03a-rounded-to-zero-withheld': 'withheld',
    # Mali EAC-I keeps a missing-code passage (#2482). Any usable price
    # on the pooled row comes from that household's own measured purchase.
    'Mali::food_acquired::coded-acquisition': 'own-evidence',
    # GH #2025: the two heaps remain, but their bill is missing.
    'Niger::food_acquired::flour-payment-missing': 'withheld',
    # GH #2026: recovered from this household's annual record. The beans
    # are own production, outside the purchase pool.
    'Niger::food_acquired::beans-own-value': 'own-evidence',
    # The last-purchase quantity s07bq07a, the price's denominator, is flagged.
    'Niger::food_acquired::computed-last-purchase-quantity': 'suspect-lot',
    # Revalued at other households' median (GH #1708, #2084).
    'Niger::food_acquired::flagged-purchase-local-median': 'estimated-from-others',
    # Only the metric total is derived. The purchase quantity and bill are reported.
    **dict.fromkeys(sorted(_METRIC_PURCHASE_KEYS), 'own-evidence'),
    # The household's own most recent purchase, its quantity and cost.
    'Nigeria::food_acquired::w4-last-purchase-30d': 'own-evidence',
    'Nigeria::food_acquired::w5-last-purchase-30d': 'own-evidence',
    # GH #1700: Price only. The purchase quantity and bill are reported.
    'Panama::food_acquired::price-total-paid-over-quantity': 'own-evidence',
    'Senegal::food_acquired::salt-per-capita-withheld': 'withheld',
    'Senegal::food_acquired::near-zero-quantity-withheld': 'withheld',
    'Togo::food_acquired::s07bq03a-floored-count-withheld': 'withheld',
    'Togo::food_acquired::s07bq03a-purchase-removed-by-division': 'withheld',
}

#: The classes of :data:`PURCHASE_GAP_DONOR_CLASSES` whose rows never donate.
PURCHASE_GAP_NON_DONOR_CLASSES = frozenset(
    {'estimated-from-others', 'suspect-lot', 'withheld'})

#: The geographic ladder the ``Country`` path asks for, finest -> coarsest.
#: ``v`` rides on ``food_acquired``'s own index; the rest come from
#: ``cluster_features``.  A national rung is always appended by
#: :func:`median_price_valuation` itself.
VALUATION_GEO_LEVELS = ('v', 'District', 'Region')


def _normalize_valuation_arg(valuation):
    """Validate ``valuation=`` and return it as a tuple of rung names."""
    if valuation is None:
        return ()
    rungs = (valuation,) if isinstance(valuation, str) else tuple(valuation)
    if not rungs:
        raise ValueError(
            "valuation= must be a rung name, a non-empty sequence of them, "
            "or None; got an empty sequence.  Pass None for no valuation."
        )
    known = VALUATION_RUNGS + PURCHASE_GAP_RUNGS
    unknown = [r for r in rungs if r not in known]
    if unknown:
        raise ValueError(
            f"valuation= rung(s) {unknown} unknown; must be drawn from "
            f"{list(known)}."
        )
    if len(set(rungs)) != len(rungs):
        raise ValueError(f"valuation= names a rung twice: {list(rungs)}.")
    return rungs


def _valuation_basis_refusal(rungs, basis):
    """The rungs of *rungs* that *basis* cannot serve, or ``[]``.

    A non-purchase rung values rows that ``basis='purchased'`` drops, so it
    needs ``basis='total'``.  A purchase-gap rung values purchased rows, which
    both bases keep (GH #2147).  ``basis=None`` is the default, ``'purchased'``.
    """
    if basis == 'total':
        return []
    return [r for r in rungs if r in VALUATION_RUNGS]


def _level_or_column(df, name):
    """``name`` as a numpy array aligned positionally to ``df``'s rows."""
    if name in (df.index.names or []):
        return np.asarray(df.index.get_level_values(name))
    if name in df.columns:
        return df[name].to_numpy()
    return None


def _key_values(df, name):
    """``name`` as an object array of EXACT identities, or ``None`` (GH #2038).

    The valuation keys' extractor.  :func:`_level_or_column` returns
    ``Index.to_numpy()``, which turns a nullable integer level holding a
    missing value into float64: unit or cluster codes above 2**53 then round
    together (2**53 and 2**53 + 1 become one key) and every code is spelled
    ``'5.0'``.  An extension dtype is returned as its Python objects instead,
    so a code keeps its identity through ``astype(str)`` and the geography
    join.  Plain numpy dtypes are returned as before.
    """
    if name in (df.index.names or []):
        values = df.index.get_level_values(name)
    elif name in df.columns:
        values = df[name]
    else:
        return None
    if isinstance(values.dtype, pd.api.extensions.ExtensionDtype):
        return np.asarray(values.astype(object), dtype=object)
    return values.to_numpy()


def _identified(values):
    """True where a key value names something: not missing, not blank text.

    GH #2038: an empty or all-blank label is no more a place (or a unit lot)
    than a null is; two clusters sharing ``''`` must not pool as one place.
    """
    arr = pd.Series(values).astype('object')
    blank = arr.map(lambda x: isinstance(x, str) and not x.strip()).to_numpy(dtype=bool)
    return arr.notna().to_numpy() & ~blank


def _geo_key_tokens(values):
    """String group keys in which every MISSING or BLANK value is UNIQUE.

    ``median_price_valuation`` stringifies its group keys, so a null cluster id
    would otherwise collapse to the literal ``'nan'`` and -- at ``threshold``
    rows or more -- qualify as a geographic cell that does not exist (Uganda
    carries 328 such ``food_acquired`` rows, 0.09%).  Giving each null its own
    token caps its cell count at 1, so it can never clear any
    ``threshold >= 2``; the row still receives the national price, exactly as a
    row with no observed price does.
    """
    arr = pd.Series(values)
    missing = ~_identified(arr)          # GH #2038: blank text is no place
    out = arr.astype('object').where(~missing)
    out = out.astype(str).to_numpy(dtype=object)
    if missing.any():
        out[missing] = [f'__nogeo_{k}__' for k in np.flatnonzero(missing)]
    return out.astype(str)


def food_acquired_valued(df, valuation, *, geo=None, threshold=10,
                         value_col='Expenditure', quantity_col='Quantity',
                         pool_countries=False, _support=None):
    """Value ``food_acquired``'s unvalued non-purchased rows, with PROVENANCE.

    METHODOLOGY transform (GH #585).  The item-grain half of
    ``food_expenditures(basis='total', valuation=...)``, exposed on its own so
    the imputation can be AUDITED row by row -- which rung served each row, and
    at what unit price.  Every row of *df* gets a row here, on the same index
    and in the same order.

    **This is opt-in and it is never the default, for a measured reason.**
    Every rung below prices own-consumption at a PURCHASE transaction, and a
    purchase sits above the farm gate by the marketing margin.  Our five-source
    price study measured the gap: in Uganda, own-consumption valued at the
    purchase price sits about **23% above what a sale actually fetched**
    (``slurm_logs/price_sources/SYNTHESIS.org:750-753``; the transitive
    223-cell set, ratio 1.234).  That number is **Uganda-only** -- GhanaLSS
    ships no sale-price source, so no comparable figure exists for it.  The
    UNPS interviewer manual is explicit that column 9 "should be valued at farm
    gate/producer price ... excludes any cost transport and marketing services"
    (``SYNTHESIS.org:732-736``), so a consumption aggregate built this way
    carries part of a margin the instrument intended to exclude.  Deaton &
    Zaidi (2002, *Guidelines for Constructing Consumption Aggregates*, LSMS
    WP 135) treat the producer/market choice as the two defensible readings and
    warn that the market one inflates the aggregate relative to purchases.
    Choose it deliberately; do not reach for it because ``basis='total'``
    looked incomplete.

    Both price rungs require a finite positive quantity and an identified
    unit on each side. A missing label, ``Unknown``, legacy ``Manquant``,
    a blank, ``---`` or the currency marker ``Value`` cannot supply or receive
    a unit price. Purchases must also carry a finite positive payment to
    supply a price. Measurability never changes an existing payment.

    ``median_price`` and ``purchase_gap_median`` also skip a unit recorded only
    as "other" (:data:`CATCH_ALL_UNITS`), as donor and as recipient. The
    label alone does not establish a common size across households (GH #2457).
    ``own_price`` can still use the household's own eligible purchases.

    Rungs, in precedence order (``ValuationSource`` records which one served)

    ``reported``
        The row already carries a non-zero ``value_col``, so this step
        leaves it in place. The amount can include an earlier estimate,
        such as a survey's valuation of ``s='inkind'`` or a purchased
        amount based on other households' prices (Niger 2018–19, GH #1708).
        Zero counts as missing, exactly
        as :func:`food_expenditures_from_acquired`'s own ``replace(0, nan)``
        does, so a zero-valued produced row IS a candidate.
    ``own_price``
        **The same household's own purchase unit value for the same
        ``(t, j, u)``**: the sum of that household's purchased ``value_col``
        over the sum of its purchased ``quantity_col``, in that wave, for that
        item, in that unit. This step looks only at that household's rows,
        and only at those the purchase-gap rung's donor rule lets donate
        (rulings Q-2084, 2026-12-20; see ``purchase_gap_median``): a purchase
        whose ``Derivation`` marks an amount estimated from other households,
        a suspect lot or a withheld value is withheld, and so is a purchase
        whose quantity Site Q flags, in either tail. This is
        EPAR's consumption repo's FIRST rung (``EthiopiaW5_...do:423``,
        ``UgandaW4_...do:693``), conditional there too on the consumed unit
        matching the purchased one.  Note that EPAR's *Ag* repo does the
        opposite -- it keeps the household's own price as a parallel
        ``value_harvest_hh`` series rather than a rung -- so "EPAR's ladder" is
        ambiguous and this docstring says which (``LEARNINGS.org`` L5 item 4).
    ``median_price``
        The geographic median-price ladder, run by :func:`median_price_valuation`
        on a price pool built **only from ``s == 'purchased'`` rows**
        (``value_col / quantity_col``), less the purchases the purchase-gap
        rung's donor rule withholds (rulings Q-2084, 2026-12-20: a
        non-purchase is never priced from an amount estimated from other
        households, a suspect lot or a withheld value, nor from a purchase
        whose quantity Site Q flags, in either tail).  The ladder walks *geo* finest ->
        coarsest and takes the median of the finest cell with at least
        *threshold* priced observations, with an unconditional national
        fallback.  Cells are ``(geo, t, j, u)``: ``t`` is in the item key
        because ``median_price_valuation`` has no wave axis of its own, and
        without it the national rung would pool currency across a decade.
    ``purchase_gap_median``
        GH #2147, opt-in.  The one rung that values PURCHASED rows: a
        purchased row with a finite positive quantity, an identified unit
        and no amount (blank, or zero, read as unreported as above) is
        valued at the median unit price that at least
        :data:`PURCHASE_GAP_MIN_HOUSEHOLDS` (3) OTHER households paid for the
        same ``(t, j, u)``, walking ``v`` -> the columns of *geo* (on the
        ``Country`` path ``District`` -> ``Region``, the ``District`` step
        keyed together with its ``Region``,
        :data:`PURCHASE_GAP_QUALIFIED_GEO`) -> national.  No pass or
        component key: above ``v``, a cell pools the survey's passes and
        components (ruling R4).  Every rung
        needs the three households, the national one included, and there is
        NO fallback: a row no cell serves is ``none`` (maintainer ruling R2,
        2026-12-17, "Keep national, disclosed").  Each donor household gives
        one price per cell; donors are the purchased rows of the input pool
        whose ``Derivation`` carries no key of a non-donor class of
        :data:`PURCHASE_GAP_DONOR_CLASSES` (an amount estimated from other
        households, a flagged quantity, a withheld value).  It never touches
        a non-purchased row, and the other rungs never touch a purchased one,
        so its position in *valuation* changes nothing.  ``threshold`` does
        not apply to it.  A row whose quantity Site Q flags, in either tail,
        is neither priced nor a donor (``valuation_withheld``; ruling R11).
        Measured
        accuracy is EHCVM-only: run through this rung on the six EHCVM
        rounds with a fifth of the households held out, about 76% of
        cluster-rung, 64% of district, 58% of region and 45% of national
        prices fall within x1.25 of the held-out purchase's own price
        (``.coder/ledger/2147-purchase-gap-valuation.md``, Phase 3, V3).
    ``none``
        No rung produced a price.  Counted, never hidden.  Without a
        purchase-gap rung this also covers every ``purchased`` row with no
        recorded outlay: only ``purchase_gap_median`` values one.

    Parameters
    ----------
    df : pd.DataFrame
        ``food_acquired``, canonical index ``(t, v, i, j, u, s)``
        (``data_info.yml:51``); ``v`` optional.  Needs ``s`` as an index level
        or column -- without an acquisition source there is nothing to value.
    valuation : str or sequence of str
        Rungs to run, IN THE ORDER GIVEN; each fills only rows still unvalued.
        A scalar means **exactly that rung** -- ``'median_price'`` runs the
        spatial ladder alone, it does NOT quietly run ``'own_price'`` first.
        The composed form ``('own_price', 'median_price')`` is EPAR's
        consumption-repo ordering and is what you want if you want theirs.
    geo : pd.DataFrame, optional
        Coarser geographic rungs, indexed by ``(t, v)`` -- i.e.
        ``cluster_features``' own grain -- with columns ordered **finest ->
        coarsest** (e.g. ``[['District', 'Region']]``).  The ``v`` level of
        *df*'s own index, when present, is prepended as the finest rung.  With
        ``geo=None`` the ladder is ``v`` (if present) then national.
    threshold : int, default 10
        Minimum priced observations for a geographic cell's median to be
        adopted; forwarded to :func:`median_price_valuation` (the WB / EPAR-Ag
        gate of >= 10).
    value_col, quantity_col : str
        Column names on *df*.
    pool_countries : bool, default False
        When ``False`` (default) and *df* carries ``country``, run the
        valuation ladder within each country separately.  When ``True``,
        preserve ``(country, i)`` household and ``(country, v)`` / ``(country,
        geo)`` sub-national geography identity while allowing the top fallback
        rung to pool unit prices across countries.  Records
        ``attrs['valuation_pool_countries'] = True`` and
        ``attrs['valuation_top_scope'] = 'pooled'`` (or ``'national'`` on a
        single-country frame) on every ``pool_countries=True`` call; when a
        purchase-gap rung runs, that top scope (``'pooled'`` on multi-country
        frames, ``'national'`` on single-country frames) is included in
        ``attrs['valuation_purchase_gaps']['levels']`` and appears in
        ``valuation_level`` on rows filled by that top rung.  Callers must
        supply comparable monetary units (e.g. via ``numeraire=``).

    Returns
    -------
    pd.DataFrame
        Indexed like *df*, with

        ``Expenditure`` (i.e. *value_col*)
            the reported value where there was one, the imputed value
            otherwise, NaN where no rung could serve.
        ``ValuationSource``
            one of :data:`VALUATION_SOURCES`, or of
            :data:`ALL_VALUATION_SOURCES` when a purchase-gap rung ran.
        ``valuation_price``
            the unit price the winning rung used, per the row's own ``u``
            (NaN for ``reported`` and ``none``).  Deliberately NOT called
            ``Price``: that name is the survey's own reported unit price, and
            this one is CONSTRUCTED.

        and, only when a purchase-gap rung ran (GH #2147):

        ``valuation_level``
            the ladder rung that served a ``purchase_gap_median`` row
            (``'v'``, a *geo* column such as ``'District'``, ``'national'``,
            or ``'pooled'`` on multi-country frames with
            ``pool_countries=True``); NA on every other row.  Ruling R9 (d1).
        ``valuation_households``
            how many OTHER households' purchases the serving cell held
            (nullable integer; NA off the filled rows).

        and, when a purchase-gap rung, ``own_price`` or ``median_price`` ran:

        ``valuation_withheld``
            ``'quantity_implausibly_high'`` or ``'quantity_implausibly_low'``
            on a row left blank because Site Q's upper or lower rule names its
            quantity (:func:`lsms_library.quantity_audit.implausible_quantities`,
            :data:`PURCHASE_GAP_WITHHELD`). This covers purchase gaps (R11)
            and non-purchase candidates (Q-2084r). A gap in a catch-all unit
            has ``'unit_catch_all'`` (GH #2457). Other rows have NA.

        Two records ride on ``.attrs``, plus one with a purchase-gap rung and
        two with ``own_price`` or ``median_price``:

        ``valuation_sources``
            ``{source: n_rows}`` over the INPUT rows.  The four
            :data:`VALUATION_SOURCES` partition the frame and sum to
            ``len(df)``. Outside that partition, ``candidates`` counts all
            non-purchases with no reported value. Of these,
            ``candidates_without_quantity`` lack a positive finite quantity.
            Among rows with such a quantity, ``candidates_without_unit`` and
            ``purchases_without_unit`` count candidates and paid purchases
            excluded from unit pricing because their unit is unidentified
            or value-only. These counts describe the input acquisitions.
            With ``own_price`` or ``median_price``,
            ``candidates_quantity_implausibly_high`` and
            ``candidates_quantity_implausibly_low`` count the candidates with
            a positive quantity and an identified unit whose quantity Site Q
            names in that tail (ruling Q-2084r; never priced, disjoint from
            the two counts before them).
            When ``median_price`` ran, ``candidates_unit_catch_all`` counts the
            candidates with a positive quantity in a catch-all unit, which
            that rung skips (``own_price``, if it also ran, may have valued
            some). This count includes candidates whose quantity Site Q
            also flags. When either median rung ran, ``purchases_unit_catch_all``
            counts paid purchases with a positive quantity in such a unit.
            They set no median.
            With a purchase-gap rung the five :data:`ALL_VALUATION_SOURCES`
            partition the frame, and ``purchase_gaps`` counts the purchased
            rows with a positive quantity and no amount, of which
            ``purchase_gaps_without_unit`` have no identified unit,
            ``purchase_gaps_quantity_implausibly_high`` and
            ``purchase_gaps_quantity_implausibly_low`` have one but a
            quantity Site Q names in that tail (ruling R11; never filled,
            disjoint from the unit count), ``purchase_gaps_unit_catch_all``
            are in a catch-all unit (never filled, disjoint from those
            three), and ``purchase_gaps_from_zero`` recorded a zero.
        ``valuation``
            the tuple of rungs actually run, and ``valuation_geo_levels`` the
            ladder they ran on.
        ``valuation_purchase_gaps``
            only with a purchase-gap rung: ``min_households``; ``levels`` and
            ``level_amounts`` (rows and amount filled per rung, in ladder
            order, every rung listed); ``filled_from_zero``;
            ``filled_amount``; ``self_excluded`` (fills whose own household
            donated to the cell and was left out); ``donors`` (rows);
            ``donors_excluded_implausible_quantity`` (rows of the pool whose
            quantity Site Q flags in either tail, which do not donate);
            ``donors_excluded`` and ``donors_unclassified`` (``{key: rows}``,
            see :data:`PURCHASE_GAP_DONOR_CLASSES`; a row carrying two keys
            counts under each, and an unclassified key donates -- a drift
            test keeps every key whose registered columns include
            ``Expenditure`` classified, so these are keys on ``Quantity``
            or ``u``, such as Nigeria's food conversions); ``gaps_by_key`` and
            ``filled_by_key`` (``{Derivation key: rows}`` over the recipients
            and the fills -- e.g. Niger 2018-19's rows that "Only previously
            valued" leaves unvalued carry
            ``Niger::food_acquired::computed-last-purchase-quantity``, and
            those whose local median failed carry
            ``...::flagged-purchase-local-median`` too); and
            ``quantity_implausibly_high`` and ``quantity_implausibly_low``,
            the gaps ruling R11 leaves blank in each tail: ``rows``,
            ``priceable`` (those a rung would have priced), ``amount`` (what
            it would have filled), ``levels`` (priceable rows by rung) and
            ``by_key``.
        ``valuation_prior_donors``
            only with ``own_price`` or ``median_price`` (GH #2084; rulings
            Q-2084, 2026-12-20): the purchases those rungs withhold as
            donors, by the purchase-gap rung's donor rule, both halves.
            ``provenance`` (``'Derivation'``, or ``'unknown'`` for a frame
            without that column, where the Derivation half withholds
            nothing); ``donor_rows`` (the purchases that donate);
            ``withheld_rows`` (purchases withheld under GH #2084). A
            catch-all unit alone is counted in ``valuation_sources`` and
            does not add to ``withheld_rows``. ``withheld_by_key``
            (pool rows whose ``Derivation`` is in a non-donor class of
            :data:`PURCHASE_GAP_DONOR_CLASSES`, e.g. Niger 2018-19's GH #1708
            local median; ``None`` when the provenance is unknown);
            ``donors_excluded_implausible_quantity`` (the rest of the
            withheld: purchases whose quantity Site Q flags, in either tail,
            counted as ``valuation_purchase_gaps`` counts them); and per rung
            ``valued``, ``from_cell_with_withheld`` (rows priced from a cell
            that lost at least one withheld purchase) and
            ``amount_from_cell_with_withheld``.  A row whose every donor was
            withheld is not priced by that rung.  ``ValuationSource == 'reported'`` means the input
            already carried an amount, which may itself be such an estimate.
        ``valuation_withheld_candidates``
            only with ``own_price`` or ``median_price`` (ruling Q-2084r,
            maintainer 2026-12-21, "Blank and count, like R11"): the
            candidates left blank because Site Q flags their own quantity,
            per tail, ``quantity_implausibly_high`` and
            ``quantity_implausibly_low``, each ``rule``, ``rows``,
            ``priceable`` (those a rung would have priced), ``amount`` (what
            the first rung in the caller's order that offered a price would
            have filled), ``rungs`` (priceable rows by that rung),
            ``by_source`` (rows by ``s``) and ``by_key``.  A non-purchase
            row that carries an amount is never withheld.

    Notes
    -----
    **Prices are per native unit.** The lookup uses the exact unit label
    once both rows have passed the eligibility check. Local measures can
    match without a kilogram conversion. The ``Value`` marker denotes an
    amount in local currency and cannot supply or receive a unit price.

    **Coverage and donor support.** In the September 2026 study for GH #585,
    94.2% of Malawi's candidates and 76.5% of Uganda's had at least ten
    purchase observations nationally on the native key. These historical
    counts predate the GH #1984 exclusions. ``median_price_valuation``'s
    national rung is an *unconditional* fallback, so ``threshold`` gates the
    geographic cells and gates nothing at the top of the ladder.  Measured on
    Malawi (red-team, 2026-09-09), by share of the imputed MONEY rather than of
    the rows: **6.48% of the imputed value is priced off fewer than ten
    purchase observations nationwide, and 2.85% off exactly one.**  The 5.8% of
    candidate rows below the gate are not a random 5.8% of the money.  The
    concrete case: a single 2016-17 purchase sets "Small Animal - Rabbit, Mice,
    Etc." (``u='Whole'``) at 100,000 MWK, which is then applied to 195 rows and
    contributes 2.12% of Malawi's entire delta.  The median pool is 533
    observations, so the bulk is well supported -- but a thin ``(t, j, u)``
    cell is thin for every household in it, so this tail is *systematic* rather
    than an outlier.  It is COUNTED here, never clipped; ``valuation_price`` is
    returned per row so a caller can gate on it.

    For actual donor counts and an optional comparison of national
    minimum counts use :func:`lsms_library.food_audit.valuation_support`
    (GH #1998). That diagnostic keeps the matching level and counts
    distinct donors on the very same pool. The national fallback here
    continues to use any positive support.

    Nothing here is cached.  ``food_expenditures`` is derived at read time
    (``Country._FOOD_DERIVED``) and this runs inside that derivation, so no
    parquet ever holds an imputed value.
    """
    if not isinstance(pool_countries, bool):
        raise TypeError("pool_countries must be a boolean")
    if has_country(df):
        country_codes(df, 'food_acquired_valued')
    if not pool_countries and (
            is_pooled(df, 'food_acquired_valued') or (
                has_country(df) and geo is not None and 'country' in geo.index.names)):
        return per_country(food_acquired_valued, df, rows=True, data=('geo',),
                           valuation=valuation, geo=geo, threshold=threshold,
                           value_col=value_col, quantity_col=quantity_col,
                           pool_countries=pool_countries,
                           _support=_support)
    rungs = _normalize_valuation_arg(valuation)
    if not rungs:
        raise ValueError("food_acquired_valued: valuation= is required; "
                         "pass a rung name or a sequence of them.")

    orig_df_attrs = dict(df.attrs)
    df = _normalize_columns(df)
    if orig_df_attrs:
        df.attrs = orig_df_attrs
    for col in (value_col, quantity_col):
        if col not in df.columns:
            raise ValueError(f"food_acquired must have a {col!r} column to "
                             f"value own-production rows")

    s = _key_values(df, 's')
    if s is None:
        raise ValueError(
            "food_acquired has no 's' (acquisition source) level, so there is "
            "no own-production row to value.  Call with valuation=None."
        )
    s = pd.Series(s).astype(str).to_numpy()

    n = len(df)
    value = pd.to_numeric(df[value_col], errors='coerce').to_numpy(
        dtype='float64', na_value=np.nan)
    zero_in = (value == 0)
    value = np.where(zero_in, np.nan, value)
    qty = pd.to_numeric(df[quantity_col], errors='coerce').to_numpy(
        dtype='float64', na_value=np.nan)

    purchased = (s == 'purchased')
    reported = ~np.isnan(value)
    # A candidate is a NON-purchased acquisition carrying no value.  A
    # purchased row with no recorded outlay is not one: only a purchase-gap
    # rung (GH #2147) values it, when the caller names one.
    candidate = (~purchased) & (~reported)

    t = pd.Series(_key_values(df, 't')).astype(str).to_numpy()
    j = pd.Series(_key_values(df, 'j')).astype(str).to_numpy()
    u_raw = _key_values(df, 'u')
    if u_raw is None:
        raise ValueError("food_acquired has no 'u' level; the purchase price "
                         "the valuation uses is per unit, so 'u' is required.")
    labels = pd.Series(u_raw).astype(str)
    u = labels.to_numpy()
    # GH #1984. Equal placeholders do not identify equal lots. Check nulls on
    # the original axis before using string keys. Only the check strips spaces,
    # so this cannot merge two distinct units. Do not guess from unfamiliar
    # local names or require a conversion to kg (GH #962).
    stripped = labels.str.strip()
    has_unit = ~(_unit_sentinel_mask(df)
                 | _is_currency_denominated(stripped)
                 | stripped.isin(['', '---']).to_numpy())
    has_quantity = np.isfinite(qty) & (qty > 0)
    measurable = has_unit & has_quantity
    paid = purchased & np.isfinite(value) & (value > 0)
    pool = paid & measurable
    eligible = candidate & measurable
    # GH #2457. "Other" identifies no common size across households.
    # `own_price` stays within a household and retains the GH #2084 screens.
    catch_all = measurable & _food_unit_catch_all_mask(df)
    if _support is not None:
        _support.prepare(candidate, has_quantity, has_unit, catch_all)

    # GH #2147.  Everything about purchase gaps is computed only when a
    # purchase-gap rung is named, so a call that names none takes the code
    # path, and returns the frame and attrs, it always did.
    run_gap = any(r in PURCHASE_GAP_RUNGS for r in rungs)
    run_prior = any(r in VALUATION_RUNGS for r in rungs)
    if run_gap or run_prior:
        # Ruling R11 (maintainer, 2026-12-17, "Leave it blank, counted"): a
        # gap whose quantity Site Q flags is not priced.  The rung would turn
        # a misrecorded quantity into a large amount (Uganda 2019-20: 10,000
        # kg of pork, UGX 100M).  The verdict is Site Q's own
        # (quantity_audit.implausible_quantities), in both tails, on the whole
        # frame, every source included, as the read-time audit sees it.  A
        # flagged row does not donate either (scrum master, 2026-12-18): its
        # Expenditure / Quantity is wrong by the same factor as its quantity,
        # and with three households one such price can move a median.  Since
        # ruling Q-2084 (full donor rule, maintainer 2026-12-20) the
        # non-purchase rungs withhold the same flagged donors, below.
        from .quantity_audit import implausible_quantities
        # Site Q identifies the measure by its schema name. Screen the
        # caller's quantity, even when a different Quantity is also present.
        screen = df if quantity_col == 'Quantity' else df.assign(Quantity=df[quantity_col])
        flags = {tail: implausible_quantities(screen, 'Quantity', table='food_acquired',
                                              tail=tail)
                 for tail in PURCHASE_GAP_WITHHELD}
        implausible = np.logical_or.reduce(list(flags.values()))
    if run_gap:
        gap = purchased & (~reported)
        gap_measurable = gap & measurable & ~catch_all
        withheld_by = {}
        claimed = np.zeros(n, dtype=bool)
        for tail, flagged in flags.items():   # the tails are disjoint anyway
            withheld_by[tail] = gap_measurable & flagged & ~claimed
            claimed |= withheld_by[tail]
        gap_withheld = gap_measurable & implausible
        gap_eligible = gap_measurable & ~implausible
        donor, donor_detail = _purchase_gap_donors(df, pool & ~catch_all)
        donor_detail['donors_excluded_implausible_quantity'] = int((donor & implausible).sum())
        donor = donor & ~implausible
        donor_detail['donors'] = int(donor.sum())
        withheld_offer = np.full(n, np.nan)
        withheld_level = np.full(n, None, dtype=object)
        gap_level = np.full(n, None, dtype=object)
        gap_households = np.zeros(n, dtype='int64')
        gap_self = np.zeros(n, dtype=bool)
        gap_levels = []

    # GH #2084, rulings Q-2084 (maintainer, 2026-12-20): the non-purchase
    # rungs take the purchase-gap rung's donor rule, both halves.  (b): a
    # purchase row whose Derivation carries a key of a non-donor class
    # (PURCHASE_GAP_NON_DONOR_CLASSES; Niger's #1708 local median is the
    # instance) holds an amount that is itself an estimate, a suspect lot or
    # a withheld value; no Derivation column, that half withholds nothing.
    # The full rule: a purchase whose quantity Site Q flags, in either tail,
    # is withheld too (R11's donor exclusion, counted the same way).  *prior*
    # marks every withheld row for the record below.
    rung_pool = pool
    prior = prior_detail = None
    # Ruling Q-2084r (maintainer, 2026-12-21, "Blank and count, like R11"):
    # a non-purchase candidate whose OWN quantity Site Q flags, in either
    # tail, is not priced by own_price or median_price, since a price times a
    # wrong quantity is a wrong amount.  R11's verdict (the flags above, on
    # the whole frame) and R11's accounting: only *eligible* rows are judged,
    # so the counts are disjoint from the unit and quantity ones; a row that
    # already carries an amount is untouched; and the offer the row would
    # have had is still computed, so the amount left blank is stated.
    cand_eligible = eligible
    if run_prior:
        cand_withheld_by = {}
        claimed_c = np.zeros(n, dtype=bool)
        for tail, flagged in flags.items():   # the tails are disjoint anyway
            cand_withheld_by[tail] = eligible & flagged & ~claimed_c
            claimed_c |= cand_withheld_by[tail]
        cand_withheld = eligible & implausible
        cand_eligible = eligible & ~implausible
        cand_offer = np.full(n, np.nan)
        cand_offer_rung = np.full(n, None, dtype=object)
        if _support is not None:
            _support.withhold({PURCHASE_GAP_WITHHELD[tail]: mask
                               for tail, mask in cand_withheld_by.items()})
        if 'Derivation' in df.columns:
            rung_pool, prior_detail = _purchase_gap_donors(df, pool)
        else:
            prior_detail = {'donors_excluded': None}
        prior_detail['donors_excluded_implausible_quantity'] = int(
            (rung_pool & implausible).sum())
        rung_pool = rung_pool & ~implausible
        prior = pool & ~rung_pool
    cell_prior = np.full(n, np.nan)

    price = np.full(n, np.nan)
    source = np.where(reported, 'reported', 'none').astype(object)

    pooled_multi = pool_countries and is_pooled(df, 'food_acquired_valued')
    top_rung_name = 'pooled' if pooled_multi else 'national'
    geo_levels_used = ()
    # IN THE ORDER GIVEN -- each rung fills only rows still unvalued, so the
    # order is the precedence.  `('own_price', 'median_price')` is EPAR's
    # consumption-repo ordering; the reverse is a different construct, not a
    # spelling of the same one.  A purchase-gap rung fills only purchased
    # rows and the others only non-purchased ones, and every rung reads the
    # donor pools fixed above, so the order BETWEEN the two classes changes
    # nothing.
    for rung in rungs:
        if rung in PURCHASE_GAP_RUNGS:
            # Offers go to the withheld gaps too, so the amount R11 leaves
            # blank is stated; no recipient changes another's offer.
            (offered, lvl, households, own,
             gap_levels) = _purchase_gap_rung(
                df, t, u, value, qty, donor, gap_measurable, geo=geo,
                warn='median_price' not in rungs, top_name=top_rung_name)
            offer_held = gap_withheld & (~np.isnan(offered))
            withheld_offer = np.where(offer_held, offered, withheld_offer)
            withheld_level = np.where(offer_held, lvl, withheld_level)
            take = gap_eligible & np.isnan(price) & (~np.isnan(offered))
            gap_level = np.where(take, lvl, gap_level)
            gap_households = np.where(take, households, gap_households)
            gap_self = np.where(take, own, gap_self)
            if not geo_levels_used:
                geo_levels_used = tuple(x for x in gap_levels if x not in {'national', 'pooled'})
        else:
            if rung == 'own_price':
                offered = _own_price_rung(t, df, j, u, value, qty, rung_pool)
                rung_prior = _own_price_cells(t, df, j, u, prior)
            else:
                # A cell is keyed on `u`, so without its donors no "other"
                # row is offered a price either.
                offered, geo_levels_used, rung_prior = _median_price_rung(
                    df, t, j, u, value, qty, rung_pool & ~catch_all, geo=geo,
                    threshold=threshold, support=_support, prior=prior)
            # Q-2084r: the first rung in the caller's order that offers a
            # withheld candidate a price states what it would have filled.
            held = cand_withheld & np.isnan(cand_offer) & (~np.isnan(offered))
            cand_offer = np.where(held, offered, cand_offer)
            cand_offer_rung = np.where(held, rung, cand_offer_rung)
            take = cand_eligible & np.isnan(price) & (~np.isnan(offered))
            cell_prior = np.where(take, rung_prior, cell_prior)
            if _support is not None and rung == 'median_price':
                _support.observe_prior(np.where(take, rung_prior, np.nan))
        price = np.where(take, offered, price)
        source = np.where(take, rung, source)

    valued = np.where(np.isnan(price), value, price * qty)

    columns = {value_col: valued,
               'ValuationSource': source.astype(str),
               'valuation_price': price}
    if run_gap:
        filled = (source == 'purchase_gap_median')
        # The serving rung of each filled row (ruling R9 (d1)), and how many
        # other households' purchases its cell held.  NA on every other row.
        columns['valuation_level'] = pd.array(
            np.where(filled, gap_level, None), dtype='string')
        columns['valuation_households'] = pd.arrays.IntegerArray(
            np.where(filled, gap_households, 0).astype('int64'), ~filled)
    if run_gap or run_prior:
        # Why a row was left blank where a rule, not the ladder, refused it:
        # a gap (R11) or a non-purchase candidate (Q-2084r).  The two sets are
        # disjoint (purchased against not purchased).
        held_by = {t: np.zeros(n, dtype=bool) for t in PURCHASE_GAP_WITHHELD}
        for t_ in PURCHASE_GAP_WITHHELD:
            if run_gap:
                held_by[t_] = held_by[t_] | withheld_by[t_]
            if run_prior:
                held_by[t_] = held_by[t_] | cand_withheld_by[t_]
        columns['valuation_withheld'] = pd.array(
            np.select([held_by[t_] for t_ in PURCHASE_GAP_WITHHELD]
                      + [gap & catch_all if run_gap else np.zeros(n, dtype=bool)],
                      [*PURCHASE_GAP_WITHHELD.values(), VALUATION_CATCH_ALL], None),
            dtype='string')
    out = pd.DataFrame(columns, index=df.index)
    sources = ALL_VALUATION_SOURCES if run_gap else VALUATION_SOURCES
    counts = {src: int((out['ValuationSource'].to_numpy() == src).sum())
              for src in sources}
    # NOT a fifth source and deliberately not part of the partition: a
    # candidate row is still SERVED by one of the four.
    counts['candidates'] = int(candidate.sum())
    counts['candidates_without_quantity'] = int((candidate & ~has_quantity).sum())
    counts['candidates_without_unit'] = int((candidate & has_quantity & ~has_unit).sum())
    counts['purchases_without_unit'] = int((paid & has_quantity & ~has_unit).sum())
    if run_prior:
        # Q-2084r: candidates left blank because Site Q flags their own
        # quantity, per tail; disjoint from the two counts above.
        for tail, reason in PURCHASE_GAP_WITHHELD.items():
            counts['candidates_' + reason] = int(cand_withheld_by[tail].sum())
    # Issue 2457.  Only where a median rung ran: `own_price` skips nothing.
    if 'median_price' in rungs:
        counts['candidates_' + VALUATION_CATCH_ALL] = int((candidate & catch_all).sum())
    if run_gap or 'median_price' in rungs:
        counts['purchases_' + VALUATION_CATCH_ALL] = int((paid & catch_all).sum())
    if run_gap:
        # Recipients: purchased rows with a positive quantity and no amount
        # (blank, or zero, which this function reads as unreported).  Not
        # part of the partition either: each is still SERVED by one source.
        gaps = gap & has_quantity
        counts['purchase_gaps'] = int(gaps.sum())
        counts['purchase_gaps_without_unit'] = int((gaps & ~has_unit).sum())
        counts['purchase_gaps_from_zero'] = int((gaps & zero_in).sum())
        counts['purchase_gaps_' + VALUATION_CATCH_ALL] = int((gap & catch_all).sum())
        # R11: disjoint from purchase_gaps_without_unit (the unit rule is
        # applied first), and never filled.
        for tail, reason in PURCHASE_GAP_WITHHELD.items():
            counts['purchase_gaps_' + reason] = int(withheld_by[tail].sum())
        withheld_amount = withheld_offer * qty
        offer_held_all = gap_withheld & np.isfinite(withheld_offer)

        def _withheld_detail(tail):
            rows = withheld_by[tail]
            held = rows & offer_held_all
            return {'rule': f'quantity_audit.implausible_quantities, tail {tail}',
                    'rows': int(rows.sum()),
                    'priceable': int(held.sum()),
                    'amount': float(np.nansum(np.where(held, withheld_amount, np.nan))),
                    'levels': {lvl: int((held & (withheld_level == lvl)).sum())
                               for lvl in gap_levels},
                    'by_key': _derivation_key_counts(df, rows)}
        gap_detail = {
            'min_households': PURCHASE_GAP_MIN_HOUSEHOLDS,
            'levels': {lvl: int((filled & (gap_level == lvl)).sum())
                       for lvl in gap_levels},
            'filled_from_zero': int((filled & zero_in).sum()),
            'filled_amount': float(np.nansum(np.where(filled, valued, np.nan))),
            'level_amounts': {
                lvl: float(np.nansum(np.where(filled & (gap_level == lvl),
                                              valued, np.nan)))
                for lvl in gap_levels},
            'self_excluded': int((filled & gap_self).sum()),
            **{reason: _withheld_detail(tail)
               for tail, reason in PURCHASE_GAP_WITHHELD.items()},
            **donor_detail,
            'gaps_by_key': _derivation_key_counts(df, gaps),
            'filled_by_key': _derivation_key_counts(df, filled),
        }
    if run_prior:
        out.attrs['valuation_prior_donors'] = _prior_donor_record(
            rungs, source, valued, cell_prior,
            # `donor_rows`: the purchases that donate to a rung of this call.
            rung_pool if 'own_price' in rungs else rung_pool & ~catch_all,
            prior, prior_detail)
        cand_amount = cand_offer * qty

        def _candidate_detail(tail):
            rows = cand_withheld_by[tail]
            held = rows & np.isfinite(cand_offer)
            return {'rule': f'quantity_audit.implausible_quantities, tail {tail}',
                    'rows': int(rows.sum()),
                    'priceable': int(held.sum()),
                    'amount': float(np.nansum(np.where(held, cand_amount, np.nan))),
                    'rungs': {r: int((held & (cand_offer_rung == r)).sum())
                              for r in rungs if r in VALUATION_RUNGS},
                    'by_source': {str(k): int(v) for k, v in
                                  pd.Series(s[rows]).value_counts(sort=False).items()},
                    'by_key': _derivation_key_counts(df, rows)}
        out.attrs['valuation_withheld_candidates'] = {
            reason: _candidate_detail(tail)
            for tail, reason in PURCHASE_GAP_WITHHELD.items()}
    out.attrs['valuation_sources'] = counts
    out.attrs['valuation'] = rungs
    out.attrs['valuation_geo_levels'] = list(geo_levels_used)
    if pool_countries:
        out.attrs['valuation_pool_countries'] = True
        out.attrs['valuation_top_scope'] = top_rung_name
    if run_gap:
        if pool_countries:
            gap_detail['pool_countries'] = True
        out.attrs['valuation_purchase_gaps'] = gap_detail
    return out


def _distinct_own_household_codes(df):
    """Type-preserving household codes for ``own_price``; null/blank ``i`` rows never pool."""
    if _key_values(df, 'i') is None:
        raise ValueError(
            "food_acquired has no 'i' (household) level or column, so the "
            "own_price rung -- which is defined as the SAME household's "
            "purchase price -- has no household to look up.  Use "
            "valuation='median_price' on a frame with no household axis."
        )
    codes = _household_codes(df).copy()
    neg = np.flatnonzero(codes < 0)
    if len(neg):
        codes[neg] = -np.arange(1, len(neg) + 1, dtype=codes.dtype)
    return codes


def _own_price_rung(t, df, j, u, value, qty, pool):
    """Unit price from the SAME household's purchases of the same (t, j, u).

    ``sum(value) / sum(quantity)`` over that household's pooled purchase rows,
    so a household that bought an item twice contributes one quantity-weighted
    price rather than two.  Returns NaN where the household made no usable
    purchase of that item in that unit in that wave. *pool* is the purchase
    pool less the purchases the purchase-gap predicate withholds (ruling
    Q-2084 (b)), so a household's own purchase whose amount was estimated
    from other households does not price its own non-purchase.

    ``i`` is resolved as an index level OR a column, like every other key, and
    its absence RAISES.  It used to be looked up on ``df.index`` alone, so a
    frame carrying ``i`` as a column got an all-NaN offer and ``own_price: 0``
    with no signal at all -- while a missing ``u`` or ``s`` raised.  Only the
    household axis degraded quietly, which is the one place a silent zero is
    indistinguishable from an honest "no household ever bought what it grew".
    """
    hh_codes = _distinct_own_household_codes(df)
    valid_hh = hh_codes >= 0
    keys = ['_t', '_hh', '_j', '_u']
    work = pd.DataFrame({'_t': t, '_hh': hh_codes, '_j': j, '_u': u,
                         '_v': value, '_q': qty})
    agg = work[pool & valid_hh].groupby(keys, sort=False, dropna=False)[['_v', '_q']].sum()
    with np.errstate(divide='ignore', invalid='ignore'):
        p = agg['_v'] / agg['_q']
    p = p.replace([np.inf, -np.inf], np.nan)
    p = p.where(p > 0)
    lookup = pd.MultiIndex.from_frame(work[keys])
    return p.reindex(lookup).to_numpy(dtype='float64')


def _own_price_cells(t, df, j, u, prior):
    """GH #2084: per row, the household's own purchases in its
    ``(t, i, j, u)`` cell that :func:`_own_price_rung` withheld (*prior*,
    ruling Q-2084 (b)); NaN throughout when *prior* is None."""
    if prior is None:
        return np.full(len(df), np.nan)
    hh_codes = _distinct_own_household_codes(df)
    work = pd.DataFrame({'_t': t, '_hh': hh_codes, '_j': j, '_u': u, '_p': prior})
    out = (work.groupby(['_t', '_hh', '_j', '_u'], sort=False, dropna=False)['_p']
           .transform('sum').to_numpy(dtype='float64'))
    out[hh_codes < 0] = 0.0
    return out


def _resolve_geo_for_df(df: pd.DataFrame, geo: pd.DataFrame, c_vals) -> tuple[pd.DataFrame, list[str], list[str]]:
    """Validate and align *geo* country scope against *df* before collapsing to ``([country,] t, v)``."""
    from ._pooled import UnmatchedCountryWarning

    g_work = geo
    g_codes = None
    g_countries: tuple[str, ...] = ()
    if has_country(g_work):
        g_codes, g_countries = country_codes(g_work, 'food_acquired_valued')
        if 'country' not in (g_work.index.names or []):
            g_work = g_work.set_index('country', append=True)
    gnames = list(g_work.index.names or [])
    if c_vals is not None:
        if is_pooled(df, 'food_acquired_valued') and 'country' not in gnames:
            raise ValueError(
                "food_acquired_valued: the frame holds several countries and "
                "geo= does not carry a 'country' index level")
        join_keys = ['country', 't', 'v'] if 'country' in gnames else ['t', 'v']
        return g_work, gnames, join_keys

    if 'country' in gnames:
        def _drop_geo_country(gf: pd.DataFrame) -> pd.DataFrame:
            return gf.droplevel('country') if gf.index.nlevels > 1 else gf.reset_index(drop=True)

        attr_c = df.attrs.get('country')
        if isinstance(attr_c, str) and attr_c.strip():
            cname = attr_c.strip()
            if cname in g_countries:
                c_idx = g_countries.index(cname)
                g_work = _drop_geo_country(g_work.iloc[g_codes == c_idx])
            else:
                if g_countries:
                    warnings.warn(
                        f"food_acquired_valued: geo= has no rows for {cname!r} "
                        f"(countries in geo=: {list(g_countries)})",
                        UnmatchedCountryWarning,
                        stacklevel=4,
                    )
                g_work = _drop_geo_country(g_work.iloc[0:0])
        elif len(g_countries) > 1:
            raise ValueError(
                f"food_acquired_valued: geo= holds multiple countries {list(g_countries)} "
                "while df carries no 'country' axis or attrs['country']; slice geo= to "
                "one country or pass a country-bearing df"
            )
        else:
            g_work = _drop_geo_country(g_work)
        gnames = list(g_work.index.names or [])
    return g_work, gnames, ['t', 'v']


def _median_price_rung(df, t, j, u, value, qty, pool, *, geo, threshold,
                       support=None, prior=None):
    """The geography median-price ladder, via :func:`median_price_valuation`.

    Builds the frame that function wants on a fresh ``RangeIndex`` (``df``'s
    own index may carry duplicate labels, which its internal ``reindex`` would
    refuse) and maps the imputed price back positionally.  The price pool is
    masked to *pool* -- purchased rows only -- so no already-imputed in-kind
    value can become a "price" and feed itself back in.
    """
    n = len(df)
    work = pd.DataFrame({
        '_pool_value': np.where(pool, value, np.nan),
        '_pool_qty': np.where(pool, qty, np.nan),
        '_qty': qty,
        '_t': t, '_j': j, '_u': u,
    })

    ladder = []
    v = _key_values(df, 'v')
    c_vals = _key_values(df, 'country')
    if v is not None:
        work['_g_v'] = (_qualified_geo_tokens(v, c_vals)
                        if c_vals is not None else _geo_key_tokens(v))
        ladder.append('_g_v')
        used = ['v']
    else:
        used = []
    if geo is not None and len(geo.columns):
        geo, gnames, join_keys = _resolve_geo_for_df(df, geo, c_vals)
        if not {'t', 'v'} <= set(gnames):
            raise ValueError(
                "geo= must be indexed by (t, v) -- cluster_features' own "
                f"grain; got index names {gnames}."
            )
        if v is None:
            raise ValueError(
                "geo= was supplied but food_acquired carries no 'v' level, so "
                "the coarser rungs cannot be joined to it."
            )
        g = geo.reorder_levels(join_keys + [x for x in gnames
                                            if x not in join_keys])
        if g.index.nlevels > len(join_keys):
            g = g.groupby(level=join_keys).first()
        g = g[~g.index.duplicated()]
        target_arrays = (
            [pd.Series(c_vals).astype('object').to_numpy(),
             pd.Series(t).to_numpy(),
             pd.Series(v).astype('object').to_numpy()]
            if join_keys[0] == 'country'
            else [pd.Series(t).to_numpy(),
                  pd.Series(v).astype('object').to_numpy()]
        )
        target = pd.MultiIndex.from_arrays(target_arrays, names=join_keys)
        # GH #2038: an unmatched cluster puts a null in each column, and a
        # numeric area code would then pass through float64; join objects.
        joined = g.astype(object).reindex(target)
        if support is not None:
            support.check_geography(g, target, joined)
        # A rung that RESOLVES TO NOTHING was not available, whatever
        # ``cluster_features`` had a column for.  Without this count the
        # ladder can silently degrade to ``v`` -> national while
        # ``attrs['valuation_geo_levels']`` still advertises the full one.
        # Two causes, and the warning cannot tell them apart, so it names
        # both: (a) the cluster is absent from the geo frame -- watch for a
        # ``v`` dtype/spelling mismatch, a live hazard here since
        # ``format_id`` is applied to idxvars but not myvars (CLAUDE.md,
        # Gotchas); (b) the cluster IS present and the column is simply null
        # for it.  Measured 2026-09-09: Malawi 100% on both rungs; Uganda
        # 99.73% of ``(t, v)`` present but ``District`` null for 27.8% of
        # 2010-11 and 33.0% of 2011-12 clusters -- i.e. cause (b), a real gap
        # in the country's own cluster_features, not a join bug.
        has_v = _identified(v)
        for k, col in enumerate(geo.columns):
            vals = joined[col].to_numpy()
            missed = int((has_v & ~_identified(vals)).sum())
            if missed:
                warnings.warn(
                    f"food_acquired valuation: the {str(col)!r} rung resolved "
                    f"to nothing for {missed:,} of {int(has_v.sum()):,} rows "
                    f"that DO carry a cluster id -- either those clusters are "
                    f"absent from the geo frame (check that the 'v' labels on "
                    f"both sides are the same dtype and spelling) or "
                    f"cluster_features carries a null {str(col)!r} for them.  "
                    f"Those rows fall through to the next rung, so the ladder "
                    f"is effectively shorter for them than "
                    f"attrs['valuation_geo_levels'] says.",
                    ValuationLadderWarning, stacklevel=3)
            work[f'_g{k}'] = (_qualified_geo_tokens(vals, c_vals)
                              if c_vals is not None else _geo_key_tokens(vals))
            ladder.append(f'_g{k}')
            used.append(str(col))

    # GH #2084: for each row a cell prices, the purchases withheld from that
    # cell (*prior*, ruling Q-2084 (b)), counted on the same cell keys.  NaN
    # where no cell priced the row, and throughout when *prior* is None
    # (provenance unknown).
    cell_prior = np.full(n, np.nan)
    prior_s = None if prior is None else pd.Series(prior, index=work.index)
    names = dict(zip(ladder, used))
    names[None] = 'national'

    def observe(level, keys, usable, count, chosen):
        if support is not None:
            support.observe(names[level], keys, usable, count, chosen)
        c = chosen.to_numpy(dtype=bool)
        if prior_s is None or not c.any():
            return
        if not prior_s.any():
            cell_prior[c] = 0.0
            return
        held = prior_s.groupby(keys).transform('sum')
        cell_prior[c] = held.to_numpy(dtype='float64')[c]

    res = median_price_valuation(
        work, ladder,
        value_col='_pool_value',
        kg_qty=work['_pool_qty'],
        quantity_col='_qty',
        item_keys=('_t', '_j', '_u'),
        threshold=threshold,
        price_col='_vp', out_col='_vv', _observe_cells=observe,
    )
    return res['_vp'].to_numpy(dtype='float64'), used, cell_prior


def _prior_donor_record(rungs, source, valued, cell_prior, pool, prior,
                        detail):
    """``attrs['valuation_prior_donors']`` (GH #2084; rulings Q-2084).

    The purchases the non-purchase rungs withhold as donors, by the
    purchase-gap rung's donor rule, both halves.  ``donor_rows`` counts the
    purchases that donate (*pool*) and ``withheld_rows`` those withheld
    (*prior*), for either reason: ``withheld_by_key`` the Derivation half
    (``None`` without a ``Derivation`` column, where ``provenance`` is
    ``'unknown'`` and that half withholds nothing) and
    ``donors_excluded_implausible_quantity`` the purchases that half lets
    donate but whose quantity Site Q flags, as the purchase-gap rung counts
    them.  Per non-purchase rung that ran: ``valued`` (rows it priced),
    ``from_cell_with_withheld`` (those whose cell lost at least one withheld
    purchase) and ``amount_from_cell_with_withheld``.
    """
    known = detail['donors_excluded'] is not None
    record = {'provenance': 'Derivation' if known else 'unknown',
              'non_donor_classes': sorted(PURCHASE_GAP_NON_DONOR_CLASSES),
              'donor_rows': int(pool.sum()),
              'withheld_rows': int(prior.sum()),
              'withheld_by_key': dict(detail['donors_excluded']) if known else None,
              'donors_excluded_implausible_quantity':
                  int(detail['donors_excluded_implausible_quantity'])}
    for rung in rungs:
        if rung not in VALUATION_RUNGS:
            continue
        rows = source == rung
        held = rows & (cell_prior > 0)
        record[rung] = {
            'valued': int(rows.sum()),
            'from_cell_with_withheld': int(held.sum()),
            'amount_from_cell_with_withheld': float(
                np.nansum(np.where(held, valued, np.nan)))}
    return record


def _derivation_key_counts(df, mask):
    """``{key: rows}`` over the rows of *df* where *mask* holds.

    A ``'a+b'`` value counts under each key, as ``derivations._key_counts``
    counts it.  ``{}`` when *df* carries no ``Derivation`` column.
    """
    if 'Derivation' not in df.columns or not mask.any():
        return {}
    from .derivations import _key_counts
    return _key_counts(df[['Derivation']].iloc[np.flatnonzero(mask)])


def _purchase_gap_donor_class(key):
    """The :data:`PURCHASE_GAP_DONOR_CLASSES` class of one key, or ``None``."""
    cls = PURCHASE_GAP_DONOR_CLASSES.get(key)
    if cls is None:
        parts = key.split('::')
        if len(parts) == 3:
            cls = PURCHASE_GAP_DONOR_CLASSES.get(f'::{parts[1]}::{parts[2]}')
    return cls


def _purchase_gap_donors(df, pool):
    """The rows whose amount may price another household's purchase gap.

    *pool* -- purchased, a positive amount, a positive quantity and an
    identified unit, fixed from the INPUT values before any rung runs --
    narrowed to the rows whose ``Derivation`` carries no key of a class in
    :data:`PURCHASE_GAP_NON_DONOR_CLASSES`.  Returns the mask and its
    disclosure: ``donors`` (rows), ``donors_excluded`` (``{key: rows}`` of
    pool rows removed, by the non-donor key they carry) and
    ``donors_unclassified`` (``{key: rows}`` of donor rows carrying a key the
    map does not list; they donate).
    """
    donor = pool.copy()
    excluded, unclassified = {}, {}
    if 'Derivation' in df.columns and pool.any():
        from .derivations import MULTI_SEP
        col = df['Derivation']
        pos = np.flatnonzero(pool & col.notna().to_numpy())
        if len(pos):
            codes, uniques = pd.factorize(col.iloc[pos].astype(str).to_numpy())
            rows = np.bincount(codes, minlength=len(uniques))
            drop = np.zeros(len(uniques), dtype=bool)
            for k, value in enumerate(uniques):
                keys = [p.strip() for p in str(value).split(MULTI_SEP) if p.strip()]
                classes = [_purchase_gap_donor_class(x) for x in keys]
                bad = [x for x, c in zip(keys, classes)
                       if c in PURCHASE_GAP_NON_DONOR_CLASSES]
                if bad:
                    drop[k] = True
                    for x in bad:
                        excluded[x] = excluded.get(x, 0) + int(rows[k])
                else:
                    for x, c in zip(keys, classes):
                        if c is None:
                            unclassified[x] = unclassified.get(x, 0) + int(rows[k])
            donor[pos[drop[codes]]] = False
    return donor, {'donors': int(donor.sum()),
                   'donors_excluded': excluded,
                   'donors_unclassified': unclassified}


#: ``{step: the coarser step that qualifies it}`` in the purchase-gap ladder
#: (GH #2147 review, finding 1; scrum master, 2026-12-18).  A ``District``
#: label is keyed together with its ``Region`` wherever ``geo`` carries both,
#: because a bare label need not name one place: Ethiopia's ``District`` is a
#: bare 1-2 digit code, 30 of whose 37 values occur in more than one Region
#: (``Ethiopia/_/CONTENTS.org``, "cluster_features District is not a
#: district"); the PR #2154 review counted 95 of its 119 ``(t, District)``
#: labels spanning more than one Region.  Tanzania has one such label,
#: 2020-21 ``Mbozi``, under Mbeya and Songwe (split from Mbeya in 2016):
#: most likely one district under two Region labels, which this key splits
#: (no fill moves today).  Where a label names one place under one Region
#: the cells are unchanged.  A
#: null qualifier leaves the step missing for that cluster (the lane's
#: reading, not the ruling's text).  ``median_price`` keeps its bare-label
#: key (its own issue).
PURCHASE_GAP_QUALIFIED_GEO = {'District': 'Region'}


def _qualified_geo_tokens(values, qualifier):
    """:func:`_geo_key_tokens` of ``(qualifier, value)`` pairs.

    A pair is missing, so a unique token that falls through, when either
    half is missing: a label without the step that disambiguates it is not
    a place.
    """
    vals = pd.Series(values).astype('object')
    quals = pd.Series(qualifier).astype('object')
    both = _identified(vals) & _identified(quals)     # GH #2038: blank too
    pairs = np.full(len(vals), None, dtype=object)
    if both.any():
        pairs[both] = (quals[both].astype(str) + '\x1f'
                       + vals[both].astype(str)).to_numpy(dtype=object)
    return _geo_key_tokens(pairs)


def _purchase_gap_ladder(df, t, geo, *, warn, top_name='national'):
    """``[(level, tokens)]``, finest -> coarsest, ending ``(top_name, None)``.

    Ladder (a) of ruling R3: ``v`` from *df*, then the columns of *geo* in
    their order (``Country._valuation_geo``: ``District``, ``Region``), then
    *top_name* (default ``'national'``, or ``'pooled'`` when pooling across
    countries).  The join is the one :func:`_median_price_rung` makes, so the
    two rungs read the same geography; a null at any rung is a unique token
    (:func:`_geo_key_tokens`) and falls through.  A step named in
    :data:`PURCHASE_GAP_QUALIFIED_GEO` is keyed together with its qualifier
    where *geo* carries both, and is then missing where either is.
    """
    ladder = []
    v = _key_values(df, 'v')
    c_vals = _key_values(df, 'country')
    if v is not None:
        ladder.append(('v', (_qualified_geo_tokens(v, c_vals)
                             if c_vals is not None else _geo_key_tokens(v))))
    if geo is not None and len(geo.columns):
        geo, gnames, join_keys = _resolve_geo_for_df(df, geo, c_vals)
        if not {'t', 'v'} <= set(gnames):
            raise ValueError(
                "geo= must be indexed by (t, v) -- cluster_features' own "
                f"grain; got index names {gnames}."
            )
        if v is None:
            raise ValueError(
                "geo= was supplied but food_acquired carries no 'v' level, so "
                "the coarser rungs cannot be joined to it."
            )
        g = geo.reorder_levels(join_keys + [x for x in gnames
                                            if x not in join_keys])
        if g.index.nlevels > len(join_keys):
            g = g.groupby(level=join_keys).first()
        g = g[~g.index.duplicated()]
        target_arrays = (
            [pd.Series(c_vals).astype('object').to_numpy(),
             pd.Series(t).to_numpy(),
             pd.Series(v).astype('object').to_numpy()]
            if join_keys[0] == 'country'
            else [pd.Series(t).to_numpy(),
                  pd.Series(v).astype('object').to_numpy()]
        )
        target = pd.MultiIndex.from_arrays(target_arrays, names=join_keys)
        # GH #2038: an unmatched cluster puts a null in each column, and a
        # numeric area code would then pass through float64; join objects.
        joined = g.astype(object).reindex(target)
        has_v = _identified(v)
        columns = [str(c) for c in geo.columns]
        for col in geo.columns:
            vals = joined[col].to_numpy()
            absent = ~_identified(vals)
            qualifier = PURCHASE_GAP_QUALIFIED_GEO.get(str(col))
            note = ''
            if qualifier in columns and qualifier != str(col):
                qvals = joined[geo.columns[columns.index(qualifier)]].to_numpy()
                tokens = _qualified_geo_tokens(vals, qvals)
                if c_vals is not None:
                    tokens = _qualified_geo_tokens(tokens, c_vals)
                absent = absent | ~_identified(qvals)
                note = f" (or a null {qualifier!r}, which qualifies it)"
            else:
                tokens = (_qualified_geo_tokens(vals, c_vals)
                          if c_vals is not None else _geo_key_tokens(vals))
            missed = int((has_v & absent).sum())
            if warn and missed:
                # In a call that also runs median_price (warn=False) its own
                # join has already warned about the rows whose bare label is
                # null or whose cluster is absent.  It does NOT cover a
                # District step lost here only because the qualifying Region
                # is null: median_price keys the bare District label, so in a
                # combined call that loss is disclosed only by the per-rung
                # counts (issue 2162, item D).
                warnings.warn(
                    f"food_acquired purchase-gap valuation: the {str(col)!r} "
                    f"rung resolved to nothing for {missed:,} of "
                    f"{int(has_v.sum()):,} rows that DO carry a cluster id -- "
                    f"either those clusters are absent from the geo frame "
                    f"(check that the 'v' labels on both sides are the same "
                    f"dtype and spelling) or cluster_features carries a null "
                    f"{str(col)!r} for them{note}.  Those rows fall through "
                    f"to the next rung.",
                    ValuationLadderWarning, stacklevel=4)
            ladder.append((str(col), tokens))
    ladder.append((top_name, None))
    return ladder


def _household_codes(df):
    """Integer household codes; ``-1`` where ``i`` is null or blank.

    ``i`` is resolved as an index level OR a column, and its absence RAISES,
    as in :func:`_own_price_rung`: the rung counts distinct households, and a
    frame with no household axis cannot say whether three prices came from
    three households or from one.
    """
    i = _key_values(df, 'i')
    if i is None:
        raise ValueError(
            "food_acquired has no 'i' (household) level or column, so the "
            "purchase_gap_median rung -- which needs purchases by at least "
            f"{PURCHASE_GAP_MIN_HOUSEHOLDS} OTHER households -- cannot count "
            "households."
        )
    ids = pd.Series(i).astype('object')
    blank = ids.map(lambda x: isinstance(x, str) and not x.strip()).to_numpy(dtype=bool)
    clean_i = ids.where(~blank).astype('object')
    c_vals = _key_values(df, 'country')
    if c_vals is not None:
        c_s = pd.Series(c_vals).astype('object')
        c_blank = c_s.map(lambda x: isinstance(x, str) and not x.strip()).to_numpy(dtype=bool)
        clean_c = c_s.where(~c_blank).astype('object')
        valid = (clean_i.notna() & clean_c.notna()).to_numpy(dtype=bool)
        paired = np.empty(len(clean_i), dtype=object)
        paired[:] = None
        if valid.any():
            c_arr = clean_c.to_numpy(dtype=object)
            i_arr = clean_i.to_numpy(dtype=object)
            for pos in np.flatnonzero(valid):
                paired[pos] = (c_arr[pos], i_arr[pos])
        codes, _ = pd.factorize(pd.Series(paired, dtype='object'), use_na_sentinel=True)
        return codes
    codes, _ = pd.factorize(clean_i, use_na_sentinel=True)
    return codes


def _purchase_gap_rung(df, t, u, value, qty, donor, recipient, *, geo, warn=True,
                       top_name='national'):
    """Median unit price paid by OTHER households, for purchased gap rows.

    GH #2147, rulings R1-R3 (2026-12-17).  For each *recipient* row (a
    purchased row with a positive quantity, an identified unit and no amount),
    walk the ladder of :func:`_purchase_gap_ladder` finest -> coarsest.  A cell
    is ``(t, j, u)`` plus the rung's geography -- ``t`` is in every key, the
    national one included, so no cell pools waves.  Each *donor* household
    contributes ONE price per cell, the sum of its donor amounts over the sum
    of its donor quantities there (a single row on an EHCVM frame).  The cell
    serves a recipient when it holds prices from at least
    :data:`PURCHASE_GAP_MIN_HOUSEHOLDS` households OTHER than the recipient's
    own, and the price is their median; a recipient whose own household
    donates to the cell is priced from the others alone.  There is no fallback:
    a recipient no rung serves gets NaN.

    Donors whose household id is null or blank count toward no cell.  A null
    ``j`` never pools (:func:`_geo_key_tokens`).

    Returns ``(price, level, households, own, levels)``: arrays aligned to
    *df* (NaN / ``None`` / 0 / False off the served rows), where ``households``
    is the number of other households in the serving cell and ``own`` whether
    the recipient's own household donated to it, plus the ladder's level
    names.
    """
    n = len(df)
    ladder = _purchase_gap_ladder(df, t, geo, warn=warn, top_name=top_name)
    levels = [name for name, _ in ladder]
    price = np.full(n, np.nan)
    level = np.full(n, None, dtype=object)
    households = np.zeros(n, dtype='int64')
    own_out = np.zeros(n, dtype=bool)
    pending = recipient.copy()
    if not pending.any():
        return price, level, households, own_out, levels

    hh = _household_codes(df)
    jt = _geo_key_tokens(_key_values(df, 'j'))
    donating = donor & (hh >= 0)
    floor = PURCHASE_GAP_MIN_HOUSEHOLDS

    for name, geo_tokens in ladder:
        if not pending.any():
            break
        sel = np.flatnonzero(donating | pending)
        keys = {'_t': t[sel], '_j': jt[sel], '_u': u[sel]}
        if geo_tokens is not None:
            keys['_g'] = geo_tokens[sel]
        cell = (pd.DataFrame(keys)
                .groupby(list(keys), sort=False, dropna=False).ngroup()
                .to_numpy())
        is_donor = donating[sel]
        d = pd.DataFrame({'c': cell[is_donor], 'h': hh[sel][is_donor],
                          'v': value[sel][is_donor], 'q': qty[sel][is_donor]})
        per_hh = d.groupby(['c', 'h'], sort=False)[['v', 'q']].sum()
        hp = (per_hh['v'] / per_hh['q'])
        stats = hp.groupby(level='c', sort=False).agg(['median', 'size'])

        rec = np.flatnonzero(pending[sel])
        rc, rh = cell[rec], hh[sel][rec]
        size = stats['size'].reindex(rc).fillna(0).to_numpy(dtype='int64')
        median = stats['median'].reindex(rc).to_numpy(dtype='float64')
        own = pd.MultiIndex.from_arrays([rc, rh]).isin(hp.index)
        others = np.where(own, size - 1, size)
        offered = np.where(own, np.nan, median)
        if own.any():
            # The recipient's household donates to its own cell, which needs
            # an index level beyond (t, v, i, j, u, s) -- a visit -- so it is
            # rare.  Recompute those cells' medians without that household.
            for c, h in set(zip(rc[own].tolist(), rh[own].tolist())):
                rest = hp.loc[c]
                rest = rest[rest.index != h]
                hit = own & (rc == c) & (rh == h)
                offered[hit] = rest.median() if len(rest) else np.nan
        served = (others >= floor) & np.isfinite(offered)
        at = sel[rec[served]]
        price[at] = offered[served]
        level[at] = name
        households[at] = others[served]
        own_out[at] = own[served]
        pending[at] = False
    return price, level, households, own_out, levels


#: Prefix of the per-rung filled-amount columns ``food_expenditures`` carries
#: on a call that runs a purchase-gap rung (GH #2147, R9 amendment).  One
#: column per rung of the ladder the call ran: ``Filled_v``,
#: ``Filled_District``, ``Filled_Region``, ``Filled_national`` on the
#: ``Country`` path, each declared ``monetary`` and ``optional`` under
#: ``Columns: food_expenditures`` in ``data_info.yml``.
PURCHASE_GAP_FILL_PREFIX = 'Filled_'


def purchase_gap_fill_columns(valued):
    """``{column: amounts}`` of each ladder rung's filled amounts, per row.

    *valued* is :func:`food_acquired_valued`'s output on a call that ran a
    purchase-gap rung (either single-country/pooled-opt-in with a flat
    ``attrs['valuation_purchase_gaps']`` record or default multi-country output
    whose record is keyed by country).  Each array is aligned to *valued*'s
    rows: the row's ``Expenditure`` where that rung filled it, ``0.0``
    elsewhere -- so a column sums to the amount that rung added, and
    ``Expenditure`` minus every column is the amount nothing filled.  One
    column per rung of the ladder, in ladder order, whether or not it filled a
    row, so the columns of a call do not depend on what it happened to fill.
    """
    rec = valued.attrs['valuation_purchase_gaps']
    if isinstance(rec, Mapping) and 'levels' in rec:
        levels = list(rec['levels'])
    elif isinstance(rec, Mapping):
        levels = []
        seen = set()
        for sub in rec.values():
            if isinstance(sub, Mapping) and 'levels' in sub:
                for lvl in sub['levels']:
                    if lvl not in seen:
                        seen.add(lvl)
                        levels.append(lvl)
    else:
        raise KeyError('levels')
    level = valued['valuation_level'].to_numpy(dtype=object, na_value=None)
    amount = valued['Expenditure'].to_numpy(dtype='float64', na_value=np.nan)
    return {f'{PURCHASE_GAP_FILL_PREFIX}{lvl}': np.where(level == lvl, amount, 0.0)
            for lvl in levels}


def food_expenditures_from_acquired(df, basis='purchased', *,
                                    valuation=None, geo=None,
                                    threshold=10, _observe_valuation=None):
    """Derive food expenditures from food_acquired.

    Returns a DataFrame of expenditure per household × item × period ×
    acquisition source (when ``s`` is present in the input index), summed
    over units.

    This standalone transform has no reviewed source scope. The GH #828
    total-basis disclosure is a Country/Feature read-time contract.

    Parameters
    ----------
    df : pd.DataFrame
        food_acquired with an ``Expenditure`` column.
    basis : {'purchased', 'total'}, default 'purchased'
        Which acquisition sources contribute to ``Expenditure`` (GH #575):

        - ``'purchased'`` (default): **cash outlay only** — keep rows with
          ``s == 'purchased'``.  Own-production / in-kind / other sources
          carry no cash expenditure, so they are excluded.  This is
          *consistent across countries* regardless of whether the source
          happened to record an imputed produced/in-kind value: some waves
          (e.g. Serbia, GhanaSPS) populate ``Expenditure`` on produced/
          in-kind rows, others (e.g. Guatemala, and every country built via
          the stock ``food_acquired_to_canonical``) leave it NaN.  Filtering
          to ``purchased`` removes that cross-country divergence.
        - ``'total'``: **all recorded acquisition value** — sum
          ``Expenditure`` across every ``s``.  Where the source recorded a
          produced/in-kind value it is included; where it did not, ``'total'``
          equals ``'purchased'`` for that country -- unless ``valuation=``
          is passed, which is the ONLY way this function ever fabricates a
          value.
    valuation : str or sequence of str, optional
        **Opt-in** own-production / in-kind valuation (GH #585).  ``None``
        (the default) is today's behaviour exactly: no value is fabricated.
        Otherwise the rungs named are run, in the order given, over the
        non-purchased rows that carry no value -- see
        :func:`food_acquired_valued` for the rungs, the provenance, and
        **the measured purchase-side bias, which you should read before using
        this**: every rung prices own-consumption at a purchase transaction,
        and in Uganda own-consumption so valued sits about 23% above what a
        sale actually fetched (``slurm_logs/price_sources/SYNTHESIS.org:750-753``,
        Uganda-only), while the interviewer manual asks for the farm-gate
        price (``:732-736``).  Requires ``basis='total'``; under
        ``basis='purchased'`` there is no non-purchased row left in the output
        to value, so it raises rather than silently doing nothing.

        ``'purchase_gap_median'`` (GH #2147) is the exception: it values
        PURCHASED rows that recorded a quantity but no amount, which both
        bases keep, so it runs under either.  A tuple mixing it with a
        non-purchase rung still needs ``basis='total'``, and the error names
        the rung that does.  With it, the output carries one ``Filled_<rung>``
        column per rung of its ladder (``Filled_v``, ``Filled_District``,
        ``Filled_Region``, ``Filled_national`` on the ``Country`` path): the
        part of the row's ``Expenditure`` that rung filled, 0 elsewhere.
        ``Expenditure - Filled_national`` drops the national fills, and
        equals a run of the ladder that stops at the region.  Without it the
        output has no such column.

        A scalar names EXACTLY that rung: ``'median_price'`` runs the spatial
        ladder alone and does not quietly run ``'own_price'`` first.  Pass
        ``('own_price', 'median_price')`` for EPAR's consumption-repo
        ordering.
    geo : pd.DataFrame, optional
        Coarser geographic rungs for the ``'median_price'`` ladder, indexed by
        ``(t, v)`` with columns ordered finest -> coarsest.  See
        :func:`food_acquired_valued`.
    threshold : int, default 10
        Minimum priced observations for a geographic cell's median to be
        adopted.  Forwarded to :func:`median_price_valuation`.

    Notes
    -----
    Phase 4 of GH #169 preserves the ``s`` (acquisition-source) level in the
    output.  Users who want the legacy collapsed view call
    ``food_expenditures.groupby(level=['t','v','i','j']).sum()`` explicitly;
    ``basis='purchased'`` then yields the purchased total, ``'total'`` the
    sum across recorded sources.

    When the input has no ``s`` level (pre-canonical waves) the two bases
    coincide — there is no source split to filter on.

    With ``valuation=``, the returned frame carries the per-source tallies on
    ``.attrs['valuation_sources']`` (plus ``'valuation'`` and
    ``'valuation_geo_levels'``), mirroring ``harvest_kg``'s
    ``attrs['kg_factor_sources']``.  The per-row ``ValuationSource`` column is
    NOT on this frame: the output is summed over ``u``, and one ``(t, i, j, s)``
    cell can mix rungs, so a per-row label has nowhere unique to land.  Call
    :func:`food_acquired_valued` directly for the item-grain frame that carries
    it.

    A :class:`~lsms_library.feature.Feature` call forwards ``valuation=``
    and uses the Country calculation.  The frames' ``attrs`` disagree by
    construction, one record per country, so the concat drops them (the
    ``{}`` row of the propagation rule, ``CLAUDE.md``, "Panel ID Transitive
    Chains"); the ``valuation`` entry of ``feature._ATTRS_CARRIERS`` puts
    them back keyed by country, ``attrs['valuation_sources'][country]``,
    with ``valuation_withheld_candidates`` and ``valuation_prior_donors``,
    for one country as for several (ruling Q-2084r-F, 2026-12-21).  Each is
    the country's own record, so its amounts are in that country's
    currency, also under ``numeraire=``, which converts columns, not
    ``attrs``.

    Pooling the tallies across countries is deliberately NOT built: a pooled
    ``median_price: 280623`` would say nothing about WHICH country was imputed,
    the same objection ``harvest_kg``'s docstring makes about its own pooled
    counts.  Ask per country, or group the item-grain frame.
    """
    if has_country(df):
        return per_country(food_expenditures_from_acquired, df, data=('geo',),
                           basis=basis, valuation=valuation, geo=geo,
                           threshold=threshold, _observe_valuation=_observe_valuation)
    valid_basis = {'purchased', 'total'}
    if basis not in valid_basis:
        raise ValueError(
            f"food_expenditures basis= must be one of {sorted(valid_basis)}, "
            f"got {basis!r}"
        )

    rungs = _normalize_valuation_arg(valuation)
    refused = _valuation_basis_refusal(rungs, basis)
    if refused and len(refused) == len(rungs):
        raise ValueError(
            f"food_expenditures valuation={valuation!r} requires "
            f"basis='total'; got basis={basis!r}.  Valuing own-production "
            "rows is pointless under basis='purchased', which drops them."
        )
    if refused:
        raise ValueError(
            f"food_expenditures valuation={valuation!r}: the rung(s) "
            f"{refused} value non-purchased rows and require basis='total'; "
            f"got basis={basis!r}, which drops those rows.  "
            f"{[r for r in rungs if r not in refused]} value purchased rows "
            "and run under either basis: name them alone, or pass "
            "basis='total'."
        )

    orig_df_attrs = dict(df.attrs)
    df = _normalize_columns(df)
    if orig_df_attrs:
        df.attrs = orig_df_attrs
    if 'Expenditure' not in df.columns:
        raise ValueError("food_acquired must have an 'Expenditure' column")

    valuation_attrs = {}
    valued = None
    if rungs:
        # Everything above this line is untouched by the valuation and
        # everything below runs identically on the valued frame, so
        # ``valuation=None`` takes the original code path verbatim.
        valued = food_acquired_valued(df, rungs, geo=geo, threshold=threshold)
        valuation_attrs = {k: valued.attrs[k] for k in
                           ('valuation_sources', 'valuation',
                            'valuation_geo_levels', 'valuation_purchase_gaps',
                            'valuation_prior_donors',
                            'valuation_withheld_candidates')
                           if k in valued.attrs}
    if _observe_valuation is not None:
        # Country-only read-time disclosure. Observe the original zeros and
        # the exact rung result before replacing, dropping or aggregating rows.
        _observe_valuation(df, valued)
    fills = {}
    if valued is not None:
        df = df.assign(Expenditure=valued['Expenditure'].to_numpy())
        if 'valuation_purchase_gaps' in valued.attrs:
            fills = purchase_gap_fill_columns(valued)

    idx_names = list(df.index.names)

    # Drop zero / missing Expenditure.  Unlike the same-shaped drop in
    # food_prices_from_acquired (GH #591), this one is NOT silent data loss
    # and deliberately gets no warning: a zero expenditure contributes zero
    # to every downstream sum, so dropping the row is a sparsity convention,
    # not the destruction of a number the user needed.  (The price drop is
    # different in kind: there the row carried a POSITIVE expenditure and
    # the price was uncomputable, so the row's information dies with it.)
    if fills:
        # GH #2147 (R9 amendment): the same drop, with the per-rung filled
        # amounts riding along so the sum below carries them.  A filled
        # amount is positive, so no filled row is dropped here.
        x = df[['Expenditure']].replace(0, np.nan)
        keep = x['Expenditure'].notna().to_numpy()
        x = x[keep]
        for col, amount in fills.items():
            x[col] = amount[keep]
    else:
        x = df[['Expenditure']].replace(0, np.nan).dropna()
    if basis == 'purchased' and 's' in idx_names:
        # Cash outlay only — drop non-purchased sources so the figure means
        # the same thing across countries (#575).
        x = x[x.index.get_level_values('s').astype(str) == 'purchased']

    # Preserve `s` in the output (Phase 4).  `u` is dropped — Expenditure
    # is currency-denominated, so summing across units is meaningful.
    # `v` is also omitted: with pandas's default ``dropna=True``, a
    # groupby that includes ``v`` silently drops HH whose cluster ID is
    # unrecoverable in ``sample()``, even though their food-expenditure
    # data is valid (#246). At API time Country first joins ``v`` from
    # sample. For expenditures only, it fills remaining gaps where all
    # acquisitions for that wave and household agree on a known cluster
    # (#2001, Mali 2018-19). Unknown clusters still retain their amounts.
    group_by = [n for n in ['t', 'i', 'j', 's'] if n in idx_names]
    x = x.groupby(group_by).sum()
    x.attrs.update(valuation_attrs)
    return x


_DERIVED_FOOD_UNITS = {
    'food_quantities': frozenset({'kgs', 'units'}),
    'food_prices': frozenset({'kgvalue', 'kgprice', 'unitvalue', 'unitprice'}),
}


def _check_derived_food_units(table, units):
    valid = _DERIVED_FOOD_UNITS[table]
    if units not in valid:
        raise ValueError(f"{table} units= must be one of {sorted(valid)}, got {units!r}")


def food_quantities_from_acquired(df, units='kgs', *, volume_as_mass=True, unit_kg=None,
                                  no_kg=None, serve_waves=None):
    """Derive food quantities from food_acquired.

    Parameters
    ----------
    df : pd.DataFrame
        food_acquired DataFrame with a ``Quantity`` column and a ``u``
        index level naming the unit each row's quantity is in.
    units : {'kgs', 'units'}, default 'kgs'
        Aggregation basis:

        - ``'kgs'`` (default): convert ``Quantity`` to kilograms where
          the row's kg factor is known (via :func:`food_kg_factors`);
          tag those rows with ``u='kg'``.  Rows whose unit lacks a
          factor (e.g. ``u='Value'`` for LCU-only goods such as
          "meals in restaurants", or ``u='tin'`` when no per-tin kg
          conversion is known) are *carried through* with their native
          ``Quantity`` and original ``u`` label, NOT dropped.  The output
          is therefore mixed-physical-unit; the ``u`` index distinguishes
          kg from native rows.  Consumers wanting purely-kg rows do
          ``df.xs('kg', level='u')``.
        - ``'units'``: sum native ``Quantity`` per ``(t, v, i, j, u, s)``,
          no kg conversion attempted.  Rows on a missing unit
          (``u='Unknown'``, :func:`_unit_sentinel_mask`) are DROPPED, not
          summed into an ``Unknown`` pseudo-unit, and counted in
          ``attrs['quantity_rows_dropped']['unknown']`` (GH #1068; ruling
          @ligon 2026-11-12).  The record is ``quantity_rows_dropped``, not
          the ``price_rows_dropped`` the #1068 ruling named, because this is
          not a price table ("Accept, document the asymmetry", 2026-11-12);
          its ``unknown`` counts INPUT rows that carried a quantity, before
          the ``(t, i, j, u, s)`` sum.  ``u='Value'`` rows are kept: their sum
          is the recorded currency amount, the row the ``'kgs'`` carry rule
          keeps.
    serve_waves : collection of wave labels, optional
        Serve only these waves of *df* while the kg factors read all of it
        (GH #1487; see :func:`food_kg_factors`).  ``Country.food_quantities``
        passes it for a ``waves=`` subset, with every wave in *df*.

    Returns
    -------
    pd.DataFrame
        Single-column ``Quantity`` DataFrame with ``u`` and ``s``
        retained in the index (Phase 4 of GH #169 preserves the
        acquisition-source axis).

    Notes
    -----
    The carry rule for unconvertible units in ``'kgs'`` mode is the
    Phase-4 design call recorded in
    ``slurm_logs/DESIGN_food_prices_units_kwarg_2026-05-06.org``.  It
    differs from the original implementation, which silently dropped
    unconvertible rows from ``food_quantities``.

    The output's group-by preserves both ``u`` (the per-row unit; ``'kg'``
    for converted rows, native otherwise) and ``s`` (acquisition source),
    per the GH #169 canonical schema.  Pre-canonical waves where ``s`` is
    absent silently skip the ``s`` level.
    """
    if has_country(df):
        return per_country(food_quantities_from_acquired, df, records=('unit_kg', 'no_kg'),
                           units=units, volume_as_mass=volume_as_mass, unit_kg=unit_kg,
                           no_kg=no_kg, serve_waves=serve_waves)
    _check_derived_food_units('food_quantities', units)

    df = _normalize_columns(df)
    if 'Quantity' not in df.columns:
        raise ValueError("food_acquired must have a 'Quantity' column")
    evidence = df
    keep = _served_rows(df, serve_waves)
    if keep is not None:
        df = df[keep]

    idx_names = list(df.index.names)
    if 'u' not in idx_names:
        # No u index level → can't tag units; fall back to a single-bucket
        # aggregation per (t, i, j, s).  `v` is omitted from the group_by
        # to avoid silently dropping HH whose cluster ID is unrecoverable;
        # ``_finalize_result`` re-joins ``v`` from sample at API time.
        group_by = [n for n in ['t', 'i', 'j', 's'] if n in idx_names]
        q = df[['Quantity']].replace(0, np.nan).dropna()
        if group_by:
            q = q.groupby(group_by).sum()
        return q

    if units == 'units':
        # GH #1068 (ruling @ligon 2026-11-12, "drop and count"): a row on a
        # missing unit is not a quantity OF anything, and summing such rows
        # adds amounts of units that differ and were not recorded.  Dropped
        # and counted, never summed.  Currency rows (``u='Value'``) stay: the
        # sum is the recorded amount in currency, not a ratio, and the
        # ``'kgs'`` carry rule keeps them the same way.
        unknown = _unit_sentinel_mask(df)
        q = df[['Quantity']].replace(0, np.nan)
        has_qty = q['Quantity'].notna().to_numpy()
        # `v` omitted; see `food_expenditures_from_acquired` for rationale.
        group_by = [n for n in ['t', 'i', 'j', 'u', 's'] if n in idx_names]
        q = q[~unknown].dropna().groupby(group_by).sum()
        q.attrs['quantity_rows_dropped'] = {
            'units': units,
            'rows_in': int(len(df)),
            # Rows that carried a quantity and were dropped for their unit.
            'unknown': int((unknown & has_qty).sum()),
        }
        return q

    # units == 'kgs': carry rule
    kgf = food_kg_factors(evidence, volume_as_mass=volume_as_mass, unit_kg=unit_kg,
                          no_kg=no_kg, serve_waves=serve_waves)
    v = _apply_kg_conversion(df, kgf['kg_per_unit'])

    # Per-row: where Quantity_kg is non-NaN, use it and tag u='kg';
    # otherwise carry native Quantity with native u.  Subsumes the
    # Phase-4 (b9df8fb4) s-preserving group-by below.
    converted = v['Quantity_kg'].notna().to_numpy()
    qty_kg = v['Quantity_kg'].to_numpy()
    qty_native = v['Quantity'].to_numpy()
    qty = np.where(converted, qty_kg, qty_native)

    u_native = v.index.get_level_values('u').astype(str).to_numpy()
    u_new = np.where(converted, 'kg', u_native)

    # Rebuild index with the new u column.
    new_levels = []
    for name in v.index.names:
        if name == 'u':
            new_levels.append(u_new)
        else:
            new_levels.append(v.index.get_level_values(name).to_numpy())
    new_idx = pd.MultiIndex.from_arrays(new_levels, names=v.index.names)

    out = pd.DataFrame({'Quantity': qty}, index=new_idx)
    out = out.replace(0, np.nan).dropna()
    # `v` omitted; see `food_expenditures_from_acquired` for rationale.
    group_by = [n for n in ['t', 'i', 'j', 'u', 's'] if n in out.index.names]
    out = out.groupby(group_by).sum()
    # Stamped AFTER the aggregation: ``out`` is a fresh frame, so anything
    # attached upstream is gone by here.  The counts are over the INPUT rows
    # (they partition ``df``), not over the returned ones -- the returned
    # frame is a sum over units and sources and has no per-layer identity.
    out.attrs['kg_factor_sources'] = dict(kgf.attrs['kg_factor_sources'])
    out.attrs['kg_factor_wave_spread'] = dict(
        kgf.attrs['kg_factor_wave_spread'])
    out.attrs['kg_factor_baseline_gate'] = dict(
        kgf.attrs['kg_factor_baseline_gate'])
    out.attrs['kg_factor_declared_none'] = dict(
        kgf.attrs['kg_factor_declared_none'])
    out.attrs[KG_CATCH_ALL_ATTR] = dict(kgf.attrs[KG_CATCH_ALL_ATTR])
    out.attrs['kg_factor_size_pool'] = dict(kgf.attrs['kg_factor_size_pool'])
    out.attrs['kg_factor_evidence'] = dict(kgf.attrs['kg_factor_evidence'])
    return out


def food_prices_from_acquired(df, units='kgvalue', *, volume_as_mass=True, unit_kg=None,
                              no_kg=None, serve_waves=None):
    """Derive food prices from food_acquired.

    Returned at the canonical ``(t, i, j, u, s)`` grain (``v`` is omitted
    and re-joined from ``sample()`` by ``_finalize_result`` at API time).
    Any extra recall level present in the input — notably GhanaLSS's
    ``visit`` — is aggregated out here via the median Price, mirroring how
    ``food_quantities_from_acquired`` / ``food_expenditures_from_acquired``
    collapse it with ``.sum()`` (price is per-unit, not additive, so median
    rather than sum).  This keeps the three ``_FOOD_DERIVED`` transforms at
    the same country-level grain so ``Feature('food_prices')`` no longer has
    to drop a leaked ``visit`` level (and silently keep one arbitrary
    visit's price) before the cross-country concat — see GH #517.

    Parameters
    ----------
    df : pd.DataFrame
        food_acquired DataFrame.  Must have ``Quantity``; needs
        ``Expenditure`` for the ``*value`` modes and ``Price`` for
        the ``*price`` modes.
    units : {'kgvalue', 'kgprice', 'unitvalue', 'unitprice'}, default 'kgvalue'
        Which Price to compute, varying across two axes (denominator and
        source):

        - ``'kgvalue'`` (default): ``Expenditure / Quantity_kg``
          (currency / kg, derived).  Backward-compatible with the
          pre-Phase-4 implementation.
        - ``'unitvalue'``: ``Expenditure / Quantity`` (currency / native u,
          derived).  Rows on a currency-denominated unit (``u='Value'``,
          LCU-only goods, where the formula is the amount over itself, 1.0)
          and rows on a missing unit (``u='Unknown'``, a value per unrecorded
          unit) are DROPPED and counted in ``attrs['price_rows_dropped']``
          as ``currency`` and ``unknown`` (GH #1129, #1068; ruling @ligon
          2026-11-12).  The two counts differ in kind, by ruling:
          ``currency`` counts every expected INPUT row on a currency unit,
          ``unknown`` only the expected rows on a missing unit that would
          otherwise have been SERVED; neither counts returned rows (see
          :func:`_drop_unpriceable`).  A wave whose rows are all
          ``u='Value'`` (GhanaLSS 1987-88, 1988-89, 1991-92) therefore
          serves no ``unitvalue`` rows.
        - ``'kgprice'``: reported ``Price / kg_per_unit`` (currency / kg).
          A quote of 100 per 50 kg sack gives 2 per kg.
          Rows without a usable quote or kg conversion drop out.
        - ``'unitprice'``: reported ``Price`` (currency / native u).
          Rows without a usable quote drop out. The meaning of a quote
          depends on the survey and source of acquisition. Uganda, for
          example, supplies market quotes for purchases and farmgate
          prices for own production.

        ``food_acquired.Price`` is **whatever the country's source
        recorded** under that name -- not a guarantee of an elicited
        price.  In some countries it is the statistics office's own
        ``Expenditure / Quantity``: Uganda's UBOS "market" / "farmgate"
        price columns agree with the row's own value / quantity on
        94.4-99.9% of purchased and 95.3-99.99% of produced rows per wave
        (measured 2026-10-17 on the served table; raw-file check and
        per-wave numbers in ``countries/Uganda/_/CONTENTS.org``).  So
        ``'unitprice'`` and ``'unitvalue'`` (likewise ``'kgprice'`` and
        ``'kgvalue'``) are **not independent sources**: comparing them can
        return an identity dressed as a validation.  Check the agreement
        share for the country you hold before treating them as two
        measurements (GH #845).  Panama agrees on 100%, because the
        library divides in all three waves (GH #1700).  Same-day
        measurement on the other ``Price``-bearing countries, provenance
        not established: GhanaLSS 100% (produced rows only), Guatemala
        97.7%, Serbia 88.5% of comparable rows.

        See ``slurm_logs/DESIGN_food_prices_units_kwarg_2026-05-06.org``.
    serve_waves : collection of wave labels, optional
        Serve only these waves of *df* while the kg factors read all of it
        (GH #1487; see :func:`food_kg_factors`).  ``Country.food_prices``
        passes it for a ``waves=`` subset in the ``kg*`` modes, with every
        wave in *df*.

    Raises
    ------
    UnitsUnavailableError
        (a ``ValueError`` subclass) when the requested mode needs a column
        ``food_acquired`` does not carry: ``Price`` for ``'kgprice'`` /
        ``'unitprice'`` (the instrument records no unit price), or
        ``Expenditure`` / ``Quantity`` for the ``*value`` modes.  Before
        GH #828 the ``*price`` case returned an empty frame silently.
        ``Country`` names the country on the error; ``Feature`` drops such
        a country with one warning and ``attrs['units_unavailable']``.

    Returns
    -------
    pd.DataFrame
        Single-column ``Price`` DataFrame at the canonical
        ``(t, i, j, u, s)`` grain (``v`` re-joined downstream; any extra
        recall level such as ``visit`` is collapsed via median Price).
        Zero / infinite / NaN prices are dropped.

    Notes
    -----
    The ``'kgvalue'`` default deliberately departs from the term-of-art
    "unit value" common in the literature (e.g. Deaton 1988, 1997),
    which usually means ``Expenditure / Quantity`` standardized to kg.
    The ``'kgvalue'`` / ``'unitvalue'`` naming makes the denominator
    explicit at the cost of mild inconsistency with prior usage; consult
    the docstring before substituting one for "unit value" in literature
    review or reproduction work.

    On inputs with a source level ``s``, the value modes can include own
    production and gifts when the survey records a value in
    ``Expenditure`` and a usable quantity. These values represent the
    survey's valuation of the food. They do not imply a cash payment.

    Both ``'unitprice'`` and ``'kgprice'`` omit rows with a missing
    quote. If the entire ``Price`` column is absent, both raise
    ``UnitsUnavailableError``. Neither substitutes a unit value.
    Callers combining quotes with unit values should track the source
    of each price.
    """
    if has_country(df):
        return per_country(food_prices_from_acquired, df, records=('unit_kg', 'no_kg'),
                           units=units, volume_as_mass=volume_as_mass, unit_kg=unit_kg,
                           no_kg=no_kg, serve_waves=serve_waves)
    _check_derived_food_units('food_prices', units)

    df = _normalize_columns(df)

    # Validate inputs per mode.
    if units in {'kgvalue', 'unitvalue'}:
        missing = [c for c in ('Expenditure', 'Quantity') if c not in df.columns]
        if missing:
            raise UnitsUnavailableError(units=units, missing=missing)
    if units in {'kgprice', 'unitprice'}:
        if 'Price' not in df.columns:
            # No reported Price column at all: the instrument records no unit
            # price.  RAISE rather than return an empty frame (GH #828) -- an
            # empty frame is the absence of the column dressed as the absence
            # of rows, and Feature concatenated the empties silently.
            raise UnitsUnavailableError(units=units, missing=['Price'])

    evidence = df
    keep = _served_rows(df, serve_waves)
    if keep is not None:
        df = df[keep]

    kgf = None
    if units == 'kgvalue':
        kgf = food_kg_factors(evidence, volume_as_mass=volume_as_mass, unit_kg=unit_kg,
                              no_kg=no_kg, serve_waves=serve_waves)
        v = _apply_kg_conversion(df, kgf['kg_per_unit'])
        with np.errstate(divide='ignore', invalid='ignore'):
            v = v.assign(Price=v['Expenditure'] / v['Quantity_kg'])
    elif units == 'unitvalue':
        with np.errstate(divide='ignore', invalid='ignore'):
            v = df.assign(Price=df['Expenditure'] / df['Quantity'])
    elif units == 'unitprice':
        v = df.copy()
        # Price column already populated.
    elif units == 'kgprice':
        if 'u' in df.index.names:
            # The SAME per-row factor the 'kgvalue' branch converts with
            # (GH #850): before that, this branch mapped ``u -> factor``
            # through an independent dict, so the two branches could
            # disagree on a row.
            kgf = food_kg_factors(evidence, volume_as_mass=volume_as_mass, unit_kg=unit_kg,
                                  no_kg=no_kg, serve_waves=serve_waves)
            kg_per_unit = pd.Series(_as_float(kgf['kg_per_unit']),
                                    index=df.index)
            with np.errstate(divide='ignore', invalid='ignore'):
                v = df.assign(
                    Price=pd.Series(_as_float(df['Price'])
                                    / _as_float(kg_per_unit),
                                    index=df.index))
        else:
            # No u index → can't convert; emit NaN
            v = df.assign(Price=np.nan)

    # Zero / infinite / NaN prices are dropped -- but NOT silently (GH #591).
    # The denominator of the loss is taken from the INPUTS: the rows that
    # ought to have produced a price.  ``.replace(...).dropna()`` used to do
    # this in one wordless expression, which is how ~99% of Nigeria's price
    # rows vanished without a trace.  NaN-and-keep was considered and
    # rejected: it would change the shape of food_prices for every country
    # (Uganda +6,456 rows, Serbia +3,767, Tanzania +714, GhanaSPS +883) and
    # downstream demand code assumes a dense frame.
    if units in ('kgvalue', 'unitvalue'):
        expected = _as_float(df['Expenditure']) > 0
    else:                                   # 'kgprice' / 'unitprice'
        expected = ~np.isnan(_as_float(df['Price']))
    v = _drop_unpriceable(v, units, expected)

    # Aggregate over any non-canonical recall level (e.g. GhanaLSS's
    # ``visit`` — ~12 repeated recall visits per month) at the country
    # level, mirroring what ``food_quantities_from_acquired`` and
    # ``food_expenditures_from_acquired`` do with ``.sum()``.  Price is
    # per-unit and therefore NOT additive, so we collapse with the median
    # rather than the sum.  ``v`` is omitted from the group-by (see the
    # rationale in ``food_expenditures_from_acquired``): it is re-joined
    # from ``sample()`` by ``_finalize_result`` at API time, and dropping
    # it here avoids silently discarding HH whose cluster ID is
    # unrecoverable.  Without this, ``visit`` leaked to
    # ``Feature.food_prices`` where ``_collapse_duplicate_index`` kept one
    # arbitrary visit's price -- via ``groupby().first()`` then, via the
    # most-complete-row selection since GH #871; arbitrary either way (GH #517).
    group_by = [n for n in ['t', 'i', 'j', 'u', 's'] if n in v.index.names]
    if group_by:
        tally = v.attrs.get('price_rows_dropped')
        v = v.groupby(group_by).median()
        # groupby drops attrs (pandas 2.x/3.x) -- keep the drop tally so a
        # caller can audit the loss without parsing the warning text.
        if tally is not None:
            v.attrs['price_rows_dropped'] = tally
    # Same reasoning as in ``food_quantities_from_acquired``: stamped last,
    # counted over the INPUT rows.  Absent on the modes that use no factor
    # ('unitvalue', 'unitprice') rather than present and zero -- a mode that
    # never consults the ladder has no ladder to report.
    if kgf is not None:
        v.attrs['kg_factor_sources'] = dict(kgf.attrs['kg_factor_sources'])
        v.attrs['kg_factor_wave_spread'] = dict(
            kgf.attrs['kg_factor_wave_spread'])
        v.attrs['kg_factor_baseline_gate'] = dict(
            kgf.attrs['kg_factor_baseline_gate'])
        v.attrs['kg_factor_declared_none'] = dict(
            kgf.attrs['kg_factor_declared_none'])
        v.attrs[KG_CATCH_ALL_ATTR] = dict(kgf.attrs[KG_CATCH_ALL_ATTR])
        v.attrs['kg_factor_size_pool'] = dict(kgf.attrs['kg_factor_size_pool'])
        v.attrs['kg_factor_evidence'] = dict(kgf.attrs['kg_factor_evidence'])
    return v


def legacy_area_output(country):
    """Reproduce the retired EthiopiaRHS Country(X).area_output() (t,i) table.

    The HH-level wide ``area_output`` table (#277) was retired in favour of the
    item-level ``crop_production`` (t, i, j) feature (#438), which subsumes it.
    This shim re-widens ``crop_production`` back to the old (t, i) shape with
    per-crop ``{Crop}_kg`` (production) and ``{Crop}_ha`` (area) columns, so
    callers migrating off ``area_output()`` keep working.

    Note: ``crop_production`` covers MORE waves than the original ``area_output``
    (R1-R4 + R6 + R7, not just R6/R7), so this shim now returns those extra
    waves too.  New code should use ``crop_production()`` directly.

    Parameters
    ----------
    country : Country
        The Country instance (e.g., ``ll.Country('EthiopiaRHS')``).

    Returns
    -------
    pd.DataFrame
        DataFrame indexed by (t, i) with ``{Crop}_kg`` / ``{Crop}_ha`` columns
        (crop label spaces removed, e.g. ``WhiteTeff_kg``).
    """
    cp = country.crop_production().reset_index()
    idx = [c for c in ('t', 'i') if c in cp.columns]
    # crop label -> compact column stem ('White Teff' -> 'WhiteTeff')
    cp['stem'] = cp['j'].astype(str).str.replace(' ', '', regex=False)
    kg = cp.pivot_table(index=idx, columns='stem', values='Quantity',
                        aggfunc='first')
    ha = cp.pivot_table(index=idx, columns='stem', values='Area_ha',
                        aggfunc='first')
    kg.columns = [f'{c}_kg' for c in kg.columns]
    ha.columns = [f'{c}_ha' for c in ha.columns]
    out = kg.join(ha, how='outer').sort_index(axis=1)
    out.columns.name = None
    return out


def legacy_locality(country):
    """Reproduce the pre-deprecation output of Country(X).locality().

    Returns a DataFrame indexed by (i, t, m) with a single column
    ``Parish``, where m is the region label and ``Parish`` is the
    parish/cluster identifier (formerly named ``v`` in the deprecated
    interface, renamed in GH #151 to avoid collision with the cluster
    ``v`` used everywhere else in the API).

    Implemented by joining sample() and cluster_features() — both
    first-class tables that carry the same information.

    This exists as a compatibility shim for callers migrating off the
    deprecated locality() method. New code should use sample() and
    cluster_features() directly.

    Parameters
    ----------
    country : Country
        The Country instance (e.g., ``ll.Country('Uganda')``).

    Returns
    -------
    pd.DataFrame
        DataFrame with MultiIndex (i, t, m) and a single column 'Parish'.
    """
    sample = country.sample().reset_index()
    cluster = country.cluster_features().reset_index()
    # Bring cluster-level Region under a non-colliding name so the merge
    # doesn't pandas-suffix it.  Since b87028d4 (HH-level Region in
    # sample()), both tables carry a 'Region' column; matching
    # _add_market_index (e8f79e93) we treat sample.Region as primary
    # and cluster.Region as the fallback for HHs whose sample row is
    # NaN (3227a39f).
    cluster_subset = cluster[['t', 'v', 'Region']].rename(
        columns={'Region': '_cluster_Region'}
    )
    loc = sample.merge(cluster_subset, on=['t', 'v'], how='left')
    if 'Region' in loc.columns:
        loc['m'] = loc['Region'].fillna(loc['_cluster_Region'])
    else:
        loc['m'] = loc['_cluster_Region']
    loc = loc.drop(columns=[c for c in ('Region', '_cluster_Region')
                            if c in loc.columns])
    # Rename v -> Parish to avoid semantic collision with the cluster 'v'
    # used elsewhere in the API.
    loc = loc.rename(columns={'v': 'Parish'})
    return loc.set_index(['i', 't', 'm'])[['Parish']].sort_index()


# ===========================================================================
# Parity TRANSFORMS — analyst-callable aggregates over the item features
# ===========================================================================
#
# These functions embody the library's "aggregation happens in code, not
# data" rule: each CONSUMES one or more *item-level* features (crop_production,
# plot_inputs, plot_labor, livestock, plot_features, household_roster) and
# RETURNS the corresponding *aggregate* — harvest_kg, yield_kg, total labor
# days, nitrogen, seed, TLU, dependency ratio, farm size, plot counts.
#
# They are deliberately NOT registered in ``_FOOD_DERIVED`` / ``_ROSTER_DERIVED``
# and are NOT auto-surfaced as Country features.  An analyst calls them
# explicitly::
#
#     import lsms_library as ll
#     from lsms_library.transformations import harvest_kg, yield_kg
#     cp = ll.Country('Uganda').crop_production()
#     hk = harvest_kg(cp)                    # (t,i,plot_id,j) -> Harvest_kg
#     pf = ll.Country('Uganda').plot_features()
#     y  = yield_kg(cp, pf)                      # ... -> Yield_kg per ha
#
# Each reproduces the matching column in the World Bank LSMS-ISA harmonised
# panel (Household / Plot / Plotcrop / Individual datasets) to within a
# documented tolerance.  Where our convention or unit-conversion coverage
# diverges from theirs we *note* the divergence rather than force a match —
# their panel is a useful cross-check, not the canonical answer.
#
# Parity context: slurm_logs/2026-06-13_wb_incidence_map/GAP_RANKING.org
# (GAPs 1-4 item layer; GAPs 6-8 + below-the-line transforms).
#
# A second point of comparison, with the same non-canonical stance, is the
# EPAR (Evans School, UW) LSMS-ISA indicator curation, Technical Report #335:
# slurm_logs/2026-09-09_epar_curation/{EPAR_PROJECT,LEARNINGS}.org.  Its
# median-price ladders (crop sale price, livestock, own-consumed food) select
# the finest geographic cell with >= 10 observations exactly as
# ``median_price_valuation`` does; the one construction delta was that EPAR's
# medians are weighted (by population-raked survey weights) and ours were not.
# ``median_price_valuation(weight_col=...)`` now opts in to a weighted median
# -- a strict generalisation (equal weights reproduce the unweighted median
# exactly), the default stays unweighted, and we still do not RAKE the
# weights.
# EPAR also winsorises at the 1st/99th percentile; that is not reproduced
# here, by design (count, never clip; within-wave mean-one weights).


# Plot-level index names emitted by the various countries' item features.
# ``plot_id`` is the CANONICAL name (@ligon, 2026-09-10): it is what
# ``plot_features`` declares in all 23 countries that have it, what Ethiopia /
# GhanaSPS / Tanzania already declare on ``crop_production``, and what
# ``lsms_library/data_info.yml``'s ``index_info`` registers.  ``plot`` was
# Uganda's spelling and is retained as an accepted ALIAS -- countries are
# renamed to ``plot_id`` per-country, so both spellings live in the corpus until
# that lands.  The transforms accept either and EMIT the canonical one.
#
# Preference order: first entry wins when (impossibly) both are present.
_PLOT_LEVELS = ('plot_id', 'plot')

#: The canonical plot-axis level name -- what every transform in this module
#: puts on its output index regardless of which spelling it was handed.
_PLOT_CANONICAL = _PLOT_LEVELS[0]

#: The STRUCTURAL ``plot_id`` sentinel: the record is household-grain and has no
#: plot (``lsms_library/data_info.yml``, ``plot_id`` under ``Single Index``).
_PLOT_FARM_LEVEL = 'Farm-level'

#: The EPISTEMIC ``plot_id`` sentinel: the survey records a plot-grain answer but
#: the plot identifier is missing.  Not a plot (the same ``data_info.yml`` note).
_PLOT_UNKNOWN = 'unknown_plot'


def _canonicalise_plot_level(res, plot_level):
    """Rename ``plot_level`` on ``res``'s index to :data:`_PLOT_CANONICAL`.

    One schema out, whatever spelling came in.  A no-op when the level is
    already canonical or absent.
    """
    if plot_level and plot_level != _PLOT_CANONICAL:
        res.index = res.index.rename({plot_level: _PLOT_CANONICAL})
    return res


def _resolve_plot_level(names):
    """Return whichever of :data:`_PLOT_LEVELS` is present in ``names``.

    Lets a transform group by the plot grain regardless of whether the
    country's feature names its plot level ``plot_id`` (canonical; Tanzania,
    Ethiopia, GhanaSPS, every ``plot_features``) or the legacy ``plot``
    (Uganda's spelling).  Returns ``None`` when neither is present.
    """
    # NB: `names` may be a `pd.Index` (a frame's `.columns`), whose truth value
    # is ambiguous -- so test for None explicitly rather than with `or []`.
    if names is None:
        return None
    for name in _PLOT_LEVELS:
        if name in names:
            return name
    return None


def _with_u_in_index(df):
    """Ensure ``u`` is an index level; promote a ``u`` *column* if needed.

    Countries differ: some item features carry the unit as a ``u`` index
    level (Uganda ``crop_production``), others as a ``u`` column (Tanzania
    ``crop_production``, every country's ``plot_inputs``).  The shared
    :func:`_get_kg_factors` machinery wants ``u`` in the index, so this
    returns a frame guaranteed to have it there — and a flag telling the
    caller whether a column was promoted (so it can map the result back to
    the original index).  Raises ``ValueError`` if no ``u`` is found.
    """
    if 'u' in (df.index.names or []):
        return df, False
    if 'u' in df.columns:
        return df.set_index('u', append=True), True
    raise ValueError("expected a 'u' unit level or column")


def _kg_factor_series(df, *, volume_as_mass=True):
    """Map each row's unit ``u`` to its kg-per-unit factor.

    Build a unit-to-factor mapping with :func:`_get_kg_factors`, then
    look up each row's unit. For food acquisitions, :func:`food_kg_factors`
    resolves factors per row using the item as well. This helper returns a
    float Series aligned to ``df.index`` whose entries are NaN for units
    with no known/inferable kg factor (the caller decides whether to drop
    or carry those rows).

    Accepts ``u`` as either an index level or a column; raises
    ``ValueError`` if absent.
    """
    work, promoted = _with_u_in_index(df)
    factors = _get_kg_factors(work, volume_as_mass=volume_as_mass)
    units = work.index.get_level_values('u').astype(str).str.lower()
    out = pd.Series(units.map(factors).astype(float), index=work.index)
    if promoted:
        out.index = df.index
    return out


#: Largest kg-per-unit a REPORTED ``KgFactor`` may claim before it is read as
#: a data-entry error rather than a container.  Derived from the corpus's own
#: unit tables, not guessed: the heaviest container any of them NAMES is
#: Uganda's ``Sack (120 kgs)`` (``Uganda/_/categorical_mapping.org:278``),
#: with Niger's ``Sac de 100 kg`` and Malawi's 90 kg bag below it.  (Two
#: larger-looking greps are false positives: Uganda's ``0.125kg`` is
#: margarine, a food item, and Niger's ``2687`` is prose about 2.687 kg.)
#: 120 x 2 headroom, rounded -> 250, which leaves room for a country to ship
#: a heavier container than any yet seen while still rejecting the observed
#: errors by two orders of magnitude (Uganda's worst reported factor is
#: 260 000, and its 99.9th percentile is 2 018 -- a year, not a weight).
KG_FACTOR_MAX = 250.0

#: A reported factor on the kilogram unit must be 1: a "kg" that weighs
#: something other than a kilogram is a mis-keyed field, not a unit.  Allowed
#: within 1% so a rounded 0.999/1.001 survives.
KG_UNIT_TOLERANCE = 0.01

#: Reported factors falling in this INCLUSIVE band, integral, on a non-kg
#: unit are read as the adjacent YEAR column having been keyed into the
#: factor field -- the signature behind Uganda's Beans 2 017 and Soybean
#: 2 018.  Currently SUBSUMED by :data:`KG_FACTOR_MAX` (every year exceeds
#: 250), so it rejects nothing the cap would not; it is kept because it
#: documents the signature and stays correct if the cap is ever raised.
_KG_FACTOR_YEAR_BAND = (1990, 2030)

#: The kilogram unit's accepted spellings, READ OFF the module's own metric
#: table rather than hardcoded: the ``KNOWN_METRIC`` keys whose factor is
#: exactly 1, minus the fluid units (a litre is also 1 under
#: ``volume_as_mass`` but is not the kilogram unit).  Matching is on the
#: lower-cased label, exactly as :func:`_kg_factor_series` matches.
_KG_UNIT_KEYS = frozenset(
    k for k, v in KNOWN_METRIC.items() if v == 1) - frozenset(_FLUID_UNITS)


def _screen_reported_factors(df, reported):
    """Reject REPORTED factors that are data-entry errors, not weights.

    Uganda's first wired wave made the need concrete: 86 rows with a reported
    factor above 200 contributed 46.97M of a 57.9M kg national total, and the
    top ones are recognisable mis-keys -- a Sorghum row with quantity 147 and
    factor 147 000 (the quantity re-keyed, x1000), a ``u='Kg'`` row claiming
    260 000, and factors of 2 017 / 2 018 (the adjacent year column).

    Four rules, each counted under ``reported_implausible``:

    1. the row's unit IS the kilogram (:data:`_KG_UNIT_KEYS`) and the factor
       is not within :data:`KG_UNIT_TOLERANCE` of 1;
    2. the factor exceeds :data:`KG_FACTOR_MAX`;
    3. the factor is an integral calendar year in
       :data:`_KG_FACTOR_YEAR_BAND` on a non-kg unit;
    4. the factor is outside :data:`SURVEY_KG_LABEL_BAND` (0.1x to 10x) of the
       mass the unit's own label states (GH #2216, ruling @ligon 2026-12-20,
       in every country): 100 kg for a ``Gram``, 3 kg for a
       ``Sack (100 kgs)``.  MASS labels only (:func:`_stated_label_mass`):
       a volume states no mass, a declared mass (``u_kg``) is not a label,
       and a unit whose label states nothing is not judged.

       ONE EXCEPTION (ruling @ligon 2026-12-24, "Option B"): a report of
       exactly 1 on a unit whose label states more
       than 10 kg is NOT refused.  It mostly says the COUNT is already in
       kilograms: 1,200 "Sack (100 kgs)" of maize at 1 kg, of which 700 Kg
       were sold (Uganda 2019-20).  Of the Uganda rows with such a report
       and a count of 50 or more, 22 of 27 that sold did so in ``Kg``,
       against 191 of 15,340 sold sack rows whose report agrees with the
       label.  The label's mass, or a median of other reports, would make
       those rows about 100 times too heavy.  Small counts (2 sacks at 1 kg)
       are more likely a wrong report and stay too light; nothing on the row
       tells the two apart, and no count threshold is invented.  The row is
       served 1 and stays named in ``kg_used_off_label``.

    A rejected value is NEVER clipped or rescaled -- inventing a weight is
    the failure this whole design exists to avoid.  The row falls through to
    ``shipped`` / ``survey_median`` / ``inferred`` / ``none`` exactly as if it
    had never reported, and its rejected value enters no median.

    ALSO SCREENS THE ``shipped`` LAYER, by design and not by accident: the
    same four rules, one implementation.  Note which frame the unit comes
    from -- ``df``, the row being served, never the factor table -- so a
    shipped factor is judged against the unit it is being APPLIED to.  A
    shipped 300 on a ``Kg`` row is exactly as wrong as a reported one.  Its
    rejections are counted separately, under ``shipped_implausible``.

    Returns ``(screened, rejected_mask)``.  Which rule refused a value, and
    the value itself, are :func:`_refused_factors`' (GH #2138).
    """
    rep, rules = _reported_factor_rules(df, reported)
    rejected = np.logical_or.reduce(list(rules.values()))
    return np.where(rejected, np.nan, rep), rejected


#: Why :func:`_screen_reported_factors` refused a factor (GH #2138), in the
#: order a row is labelled: a value two rules refuse carries the FIRST.  The
#: kilogram rule is the most specific (the unit itself says what the factor
#: must be), and a year on a non-kg unit is also above :data:`KG_FACTOR_MAX`
#: (the band is subsumed by the ceiling), so ``year_like`` names it before
#: ``above_max`` does.  ``off_label`` (GH #2216) is last, so the three older
#: reasons keep the rows they always named.
KG_FACTOR_REFUSAL_REASONS = ('kg_unit_not_one', 'year_like', 'above_max',
                             'off_label')


def _stated_label_mass(df):
    """Kilograms per unit the row's own ``u`` label STATES, NaN where none.

    :data:`KNOWN_METRIC` and the label parser (:func:`_seeded_kg_factors`),
    MASS labels only: no volume (a litre of grain is not a kilogram), no
    declared ``u_kg`` and no missing-unit sentinel.  One reading for the
    ``off_label`` refusal (GH #2216) and the ``kg_label`` report (GH #2128).
    """
    u = _level_or_column(df, 'u')
    if u is None:
        return np.full(len(df), np.nan)
    text = pd.Series(u).astype(str).str.lower()
    mass = np.asarray(_valid_factor(
        text.map(_seeded_kg_factors(df, volume_as_mass=False))), dtype='float64')
    return np.where(_unit_sentinel_mask(df), np.nan, mass)


def _reported_factor_rules(df, values):
    """The four rules of :func:`_screen_reported_factors`, one mask each.

    Returns ``(valid, {reason: mask})``: *values* through :func:`_valid_factor`,
    and per :data:`KG_FACTOR_REFUSAL_REASONS` the rows that rule refuses.  The
    one place the rules live, so the screen and the refusal record
    (:func:`_refused_factors`) cannot disagree.
    """
    rep = _valid_factor(values)
    have = ~np.isnan(rep)

    u = _level_or_column(df, 'u')
    if u is None:
        is_kg = np.zeros(len(rep), dtype=bool)
    else:
        text = pd.Series(u).astype(str).str.strip().str.lower().to_numpy()
        is_kg = np.isin(text, sorted(_KG_UNIT_KEYS))

    lo, hi = _KG_FACTOR_YEAR_BAND
    label = _stated_label_mass(df) if have.any() else np.full(len(rep), np.nan)
    judged = have & ~np.isnan(label)
    ratio = np.full(len(rep), np.nan)
    ratio[judged] = rep[judged] / label[judged]
    label_lo, label_hi = SURVEY_KG_LABEL_BAND
    return rep, {
        'kg_unit_not_one': have & is_kg & (np.abs(rep - 1.0) > KG_UNIT_TOLERANCE),
        'year_like': (have & ~is_kg & (rep == np.round(rep))
                      & (rep >= lo) & (rep <= hi)),
        'above_max': have & (rep > KG_FACTOR_MAX),
        # A report of exactly 1 far BELOW the label is kept: the count is
        # probably already in kilograms (see _screen_reported_factors, rule 4).
        'off_label': judged & (((ratio < label_lo) & (rep != 1.0))
                               | (ratio > label_hi)),
    }


def _refused_factors(df, values):
    """The factors :func:`_screen_reported_factors` REFUSES, and why (GH #2138).

    Returns ``(refused, reason)``, aligned positionally to *df*: ``refused``
    is the valid (finite, > 0) value wherever a rule refused it and NaN
    elsewhere; ``reason`` is the first of :data:`KG_FACTOR_REFUSAL_REASONS`
    that refused it, ``None`` elsewhere.  Judged against the unit of *df*, the
    row being served, exactly as the screen judges.  It refuses nothing
    itself: the screen does, and a refused value still serves no row.
    """
    rep, rules = _reported_factor_rules(df, values)
    reason = np.full(len(rep), None, dtype=object)
    for name in reversed(KG_FACTOR_REFUSAL_REASONS):
        reason[rules[name]] = name
    refused = np.where(pd.notna(reason), rep, np.nan)
    return refused, reason


#: The canonical ``u`` value meaning "NO UNIT WAS RECORDED".  Uganda mints it
#: wherever a wave ships no harvest-unit label (``uganda.py:1386``, ``:1859``;
#: ``Uganda/_/data_scheme.yml`` documents it for ``crop_production.u``).
#:
#: It is NOT a unit, and the ``survey_median`` layer must never treat it as
#: one: a median of reported factors taken across "no unit recorded" rows is a
#: number about nothing, and using it to fill OTHER such rows fabricates
#: weights -- the exact opposite of what the sentinel is for.
#:
#: DECLARED HERE BECAUSE NOTHING DECLARES IT MACHINE-READABLY.  Checked at
#: 28f9243f: ``data_info.yml`` has an ``Unknown`` sentinel, but it belongs to
#: the EDUCATION vocabulary (``Columns.household_roster.Education``), not to
#: ``u``.  Both live spellings are therefore listed below rather than assumed
#: away.  When GH #847 lands a single canonical declaration, delete both and
#: read it from there.
#:
#: CORRECTED 2026-09-12 (GH #874).  This note used to say "there is no
#: ``niger.py:U_NA`` in the tree (``rg U_NA`` is empty) [and] Niger's
#: missing-unit sentinel is the literal string ``Manquant`` ... [which] has
#: NOT been relabelled onto ``Unknown``".  Both halves are stale since
#: GH #842: ``niger.py:496`` defines ``U_NA = 'Unknown'`` and ``:488`` states
#: that "Niger writes ``Unknown`` at build time (as Uganda does)".
#: ``Manquant`` survives only as a RAW source label that Niger maps away
#: (``_COMMUNITY_MISSING_UNITS``), and stays in the set below because a
#: pre-#842 parquet can still carry it.
U_UNKNOWN = 'Unknown'

#: Every live spelling of "no unit recorded", lower-cased.  A NaN ``u`` counts
#: too, and is handled separately in :func:`_unit_sentinel_mask`.
_U_SENTINELS = frozenset({U_UNKNOWN.lower(), 'manquant'})


#: Lower-cased, stripped ``u`` spellings that READ as "no unit" but are not in
#: :data:`_U_SENTINELS`.  Matching one does NOT change a factor; it makes
#: :func:`food_kg_factors` warn (:class:`MissingLookingUnitWarning`).  A
#: spelling made only of punctuation (``---``, ``.``, ``?``) matches too.
_MISSING_LOOKING_UNITS = frozenset({
    'none', 'n/a', 'na', 'nan', 'null', 'nil', 'missing', 'not applicable',
    'not stated', 'not specified', 'unspecified', "don't know", 'dk'})


def _missing_looking_unit_mask(df):
    """Rows whose ``u`` reads as "no unit" yet is NOT a sentinel (GH #962)."""
    u = _level_or_column(df, 'u')
    if u is None:
        return np.zeros(len(df), dtype=bool), np.array([], dtype=object)
    col = pd.Series(u)
    text = col.astype(str).str.strip().str.lower()
    looks = (text.isin(_MISSING_LOOKING_UNITS)
             | text.str.fullmatch(r'[-._?/ ]+').fillna(False))
    looks &= ~text.isin(_U_SENTINELS) & col.notna()
    return looks.to_numpy(dtype=bool), col.astype(str).str.strip().to_numpy()


def _unit_sentinel_mask(df):
    """Boolean mask: rows whose ``u`` records NO unit at all.

    True for a NaN ``u`` and for any spelling in :data:`_U_SENTINELS`.  These
    rows are excluded from the ``survey_median`` layer on both sides -- they
    neither contribute to a median nor receive one -- and from the
    disagreement audit, where a reported factor on such a row has nothing to
    be compared against.
    """
    u = _level_or_column(df, 'u')
    if u is None:
        return np.zeros(len(df), dtype=bool)
    col = pd.Series(u)
    missing = col.isna().to_numpy()
    text = col.astype(str).str.strip().str.lower().to_numpy()
    return missing | np.isin(text, sorted(_U_SENTINELS))


#: The catch-all unit's one name (issue 2457, decision C, 2026-12-24).  Listed
#: for EVERY country, so renaming a country's own label to it cannot reopen
#: the averages :data:`CATCH_ALL_UNITS` closes.
U_CATCH_ALL = 'Other (Specify)'

#: Units that say only "other, specify", per country, as the tables serve them
#: (read 2026-12-24 off every served food, crop, input and price frame).  THE
#: one list: the kilogram ladders, the price-implied rung
#: (:data:`PRICE_IMPLIED_CATCH_ALL_UNITS`) and ``crop_valuation`` all read it.
#:
#: Rule (issue 2457, decisions A and B, maintainer 2026-12-24): such a unit
#: gets no averaged and no price-implied weight, in any country.  One
#: household's "other" may be a bucket and the next one's a bunch. The reports
#: of other households under the same label say nothing about this one's.  The
#: row keeps every weight that is ITS OWN: ``survey_kg``, ``reported``, a
#: ``metric`` label, and a ``shipped`` table's weight for "other".
#:
#: NOT the missing-unit sentinel.  "Other" is an answer, so these rows are never
#: dropped as having no unit (:func:`_unit_sentinel_mask` drops).
#:
#: Matched whole, after stripping and case-folding, never by a pattern.  Left
#: out on purpose: a size of a NAMED unit (``Tas (Autre taille)``, ``Heap
#: (unspecified)``, ``Pail (Unspecified)``) and Malawi's ``Otherbucket``.
#: It is code and not configuration because a country's ``nutrition`` is built
#: through this module: a change here must move that country's cache.
CATCH_ALL_UNITS = {
    'Benin': ('Autres',),
    'Burkina_Faso': ('Autre', 'Autres (à préciser)', 'Autre (à préciser)',
                     'Autre (à spécifier)'),
    'CotedIvoire': ('Autres',),
    'Ethiopia': (U_CATCH_ALL,),
    'GhanaLSS': ('Other Unit',),
    'GhanaSPS': ('Other',),
    'Guinea-Bissau': ('Outra', 'Outras'),
    'Malawi': (U_CATCH_ALL,),
    'Mali': ('Autre',),
    'Niger': ('Autre',),
    'Nigeria': ('other specify', 'other'),
    'Senegal': ('Autres', 'Autre (à spécifier)', 'Autre (à préciser)'),
    'Togo': ('Autre à préciser', 'Autres'),
    'Uganda': ('Others specify',),
}

#: ``attrs`` key of the count of rows on a catch-all unit (issue 2457).
KG_CATCH_ALL_ATTR = 'kg_factor_catch_all'


def catch_all_units(country):
    """Country-wide unit labels including :data:`U_CATCH_ALL`.

    Round-specific food codes are checked by :func:`_food_unit_catch_all_mask`.
    """
    return tuple(dict.fromkeys((*CATCH_ALL_UNITS.get(country, ()), U_CATCH_ALL)))


def _unit_catch_all_mask(df):
    """Rows whose ``u`` is a catch-all unit (:data:`CATCH_ALL_UNITS`).

    A row's country is its ``country`` level or column, else
    ``df.attrs['country']``; a frame naming none is judged by every country's
    list, so a refusal stays a refusal.
    """
    u = _level_or_column(df, 'u')
    if u is None or not len(df):
        return np.zeros(len(df), dtype=bool)
    codes, labels = pd.factorize(pd.Series(u).astype(object))
    want = U_CATCH_ALL.casefold()
    common = np.array([str(x).strip().casefold() == want for x in labels] + [False],
                      dtype=bool)[codes]
    return common | _country_unit_mask(df, CATCH_ALL_UNITS, 'any')


def _food_unit_catch_all_mask(df):
    """Apply the label rule and the EthiopiaRHS food code lists (GH #2457).

    IFPRI maps round one's 31 (Other) to unified 95 (Other in 1997).
    Reading 95 this way in 1994b and 1995 is an inference (GH #1061).
    Numeric codes require both a survey and a round. The 1989 instrument
    uses its own codes. Never treat a bare number as a country-wide label.
    """
    matched = _unit_catch_all_mask(df)
    countries = _level_or_column(df, 'country')
    if countries is None and df.attrs.get('country') != 'EthiopiaRHS':
        return matched
    # Nullable integer keys must keep their spelling even beside a missing
    # answer. The price ladder uses the same exact keys (#2038).
    t = _key_values(df, 't')
    u = _key_values(df, 'u')
    if t is None or u is None:
        return matched
    wave = pd.Series(t, dtype='string')
    code = pd.Series(u, dtype='string').str.strip()
    other = ((wave.isin(['1994a', '1994b', '1995']) & code.eq('31'))
             | (wave.isin(['1994b', '1995', '1997']) & code.eq('95')))
    if countries is not None:
        other &= pd.Series(countries).eq('EthiopiaRHS')
    return matched | other.to_numpy(dtype=bool, na_value=False)


def _without_catch_all_average(df, factors, *, volume_as_mass=True):
    """*factors*, keeping on a catch-all unit only what its label states."""
    catch_all = _unit_catch_all_mask(df)
    if not catch_all.any():
        return factors
    units = pd.Series(_level_or_column(df, 'u')).astype(str).str.lower()
    stated = _valid_factor(units.map(
        _seeded_kg_factors(df, volume_as_mass=volume_as_mass)))
    return np.where(catch_all, stated, factors)


def _catch_all_record(df, matched, refused, *, nest=False):
    """Plain counts behind :data:`KG_CATCH_ALL_ATTR`, per wave and label.

    ``rows_matched``: rows on a catch-all unit.  ``rows_refused``: of those,
    the rows an average WOULD have weighed and that now have no weight.
    *nest* puts ``by_wave`` under each country of a frame that has one.
    """
    by_wave = {}
    if matched.any():
        cols = {'u': _key_values(df, 'u'), 't': _key_values(df, 't')}
        country = _level_or_column(df, 'country') if nest else None
        if country is not None:
            cols['country'] = country
        part = pd.DataFrame({k: pd.Series(v[matched]).astype(str)
                             for k, v in cols.items() if v is not None})
        part['refused'] = refused[matched]
        keys = [k for k in ('country', 't', 'u') if k in part]
        for key, got in part.groupby(keys, sort=True)['refused'].agg(['size', 'sum']).iterrows():
            node = by_wave
            key = key if isinstance(key, tuple) else (key,)
            for k in key[:-1]:
                node = node.setdefault(k, {})
            node[key[-1]] = {'rows_matched': int(got['size']),
                             'rows_refused': int(got['sum'])}
    return {'rows_matched': int(matched.sum()), 'rows_refused': int(refused.sum()),
            'by_wave': by_wave}


#: Minimum number of REPORTED ``KgFactor`` values a group must carry before
#: :func:`harvest_kg` will use their MEDIAN to fill that group's unreported
#: rows (layer *survey_median*).  Five is a starting value, not a measured
#: one -- it is low enough that a unit a wave asks about at all will usually
#: clear it, and high enough that one enumerator's keystroke does not become
#: a whole unit's weight.  Exposed as a ``min_reports=`` kwarg on
#: :func:`harvest_kg` / :func:`harvest_kg_factors` so callers (and tests) can
#: move it without monkeypatching, and so a country whose module is thin can
#: be examined at a lower N without changing the default for everyone.
SURVEY_MEDIAN_MIN_REPORTS = 5

#: Relative gap above which two layers' factors for the SAME row are reported
#: as DISAGREEING by :func:`harvest_kg_factors`.  Measured against the
#: *reported* factor (the survey's own number is the reference, not the
#: library's inference).
KG_FACTOR_DISAGREEMENT_TOLERANCE = 0.10

#: The layers :func:`harvest_kg_factors` resolves a row's factor through, in
#: precedence order.  ``none`` is a layer, not a failure: a row it serves
#: contributes nothing to ``Harvest_kg`` and is COUNTED rather than silently
#: absent.
#:
#: ``shipped`` sits BELOW ``reported`` and ABOVE ``survey_median``: an
#: externally shipped conversion table (the World Bank's Ethiopia
#: ``Crop_CF_Wave{2..5}``, Malawi's IHS5 files -- GH #852, #854) is evidence
#: about what a container weighs, but it is not THIS row's enumerator writing
#: down what THIS harvest weighed, so it never displaces a plausible reported
#: factor; and it is externally sourced rather than a pooling of the survey's
#: own reports, so it outranks ``survey_median``.
#:
#: The counts over these layers PARTITION the frame and sum to ``len(df)``, so
#: every key is present on every call -- ``shipped: 0`` when no table is
#: passed.
#: ``metric`` (GH #929) is the READ half of what used to be counted as
#: ``inferred``: a unit whose own label names its metric content (``Quintal``
#: = 100 kg, ``50 kg bag``).  It sits directly above ``inferred`` and below
#: everything that already outranked it, so separating it moves no
#: ``kg_per_unit`` value -- it makes a DEFINITIONAL factor countable apart
#: from a price-ratio guess, which the food ladder has done since GH #850.
#:
#: ``survey_kg`` (GH #1436) takes the line's ``Quantity_kg`` first.  This
#: layer includes recorded totals and registered estimates.  See the input
#: row's ``Derivation`` for how a particular estimate was made.  Even a
#: recorded total can be an estimate, as in Niger and Mali 2021-22.
#:
#: ``price_implied`` (GH #1559, ruling @ligon 2026-12-21) is OPT-IN
#: (``price_implied=True``) and the last resort: it serves only a row every
#: layer above left on ``none``.  Off, it serves nothing and counts 0, as
#: ``shipped`` does with no table.
KG_FACTOR_LAYERS = ('survey_kg', 'reported', 'shipped', 'survey_median', 'metric',
                    'inferred', 'price_implied', 'none')


def _level_or_column(df, name):
    """Return index level or column *name* as an ndarray, or ``None``.

    ``crop_production`` carries ``u`` as an index level in some countries and
    as a column in others (see :func:`_with_u_in_index`), and ``condition``
    is an index level where it exists at all.  Grouping code must not care
    which.
    """
    if name in (df.index.names or []):
        return df.index.get_level_values(name).to_numpy()
    if name in df.columns:
        return df[name].to_numpy()
    return None


def _valid_factor(values):
    """Float ndarray with NaN wherever the factor is unusable.

    A kg factor must be finite and strictly positive.  Zero, negative and
    infinite reports are DISCARDED, not clipped: they count neither as a
    reported factor, nor toward a group's median, nor toward the ``N`` that
    licenses that median.
    """
    arr = _as_float(pd.Series(values))
    return np.where(np.isfinite(arr) & (arr > 0), arr, np.nan)


def _survey_median_factors(df, reported, *, min_reports, sentinel=None):
    """Median of REPORTED factors for a row's own ``(u, condition)`` group.

    The survey's own weights filling the survey's own gaps.  For each row,
    take the median of the *reported* ``KgFactor`` of every row sharing its
    unit and condition within the same country-wave, provided at least
    *min_reports* of them reported one.  A thin group or the sentinel
    ``unknown_condition`` falls back to the same country-wave's ``u`` alone.
    Returns NaN where neither group clears the bar.  In Mali 2017-18,
    both groups distinguish seasonal (7F) from perennial (11F), so the
    tree roster cannot borrow seasonal reports (GH #1754).

    Grouping notes
    --------------
    * ``groupby(..., dropna=False)``.  The default ``dropna=True`` DELETES
      rows whose group key is NA (CLAUDE.md, "Grain Collapse" §3b), and both
      ``u`` and ``condition`` can be NA in a raw frame.  A row with an NA key
      must fall through to the inferred layer, not vanish.
    * ``count`` counts non-NaN, and *reported* has already had its invalid
      values NaN-ed by :func:`_valid_factor`, so ``N`` is the number of
      USABLE reports -- which is what licenses the median.
    * The median of a group INCLUDES a reporting row itself.  That is
      deliberate: it is also the reference the disagreement audit compares
      that row's own report against.
    * Rows flagged by *sentinel* (see :func:`_unit_sentinel_mask`) are
      excluded from BOTH SIDES: their reports do not enter any median, and
      they receive none.  ``u='Unknown'`` is the absence of a unit, not a
      unit, so a "group" of such rows pools containers of unrelated sizes.
      Such a row therefore gets kilograms from its OWN reported ``KgFactor``
      or from nothing at all.
    """
    if sentinel is None:
        sentinel = np.zeros(len(df), dtype=bool)
    reported = np.where(sentinel, np.nan, reported)
    keys = {}
    for name in ('country', 't', 'u', 'condition'):
        col = _level_or_column(df, name)
        if col is not None:
            keys[name] = pd.Series(col).astype(object)

    wave = [k for k in ('country', 't') if k in keys]
    # GH #1754: the factor is elicited only in 7F, and the 11F tree
    # instrument has a different harvest window. Use the source flag, not
    # Farm-level (which also holds sales without a matching harvest plot).
    # A Feature frame has row-level country labels; Country sets attrs.
    perennial = _level_or_column(df, 'perennial')
    if perennial is not None and 't' in keys:
        mali = (keys['country'].eq('Mali') if 'country' in keys
                else df.attrs.get('country') == 'Mali')
        target = keys['t'].eq('2017-18') & mali
        if target.any():
            flags = pd.Series(perennial, index=target.index)
            # Unknown flags in the affected wave form their own group; they
            # must not become donors or recipients of identified rows.
            seasonal = (target & flags.eq(False)).fillna(False).to_numpy(dtype=bool)
            tree = (target & flags.eq(True)).fillna(False).to_numpy(dtype=bool)
            keys['_median_module'] = pd.Series(np.select(
                [seasonal, tree], ['seasonal', 'perennial'], default='unspecified'))
            wave += ['_median_module']
    fine = wave + [k for k in ('u', 'condition') if k in keys]
    coarse = wave + [k for k in ('u',) if k in keys]

    rep = pd.Series(reported, index=pd.RangeIndex(len(df)))
    out = np.full(len(df), np.nan)
    seen = []
    for group in (fine, coarse):
        if not group or group in seen:
            continue
        seen.append(list(group))
        by = [keys[k].set_axis(rep.index) for k in group]
        donors = rep
        if 'condition' in group:
            # GH #1968. A missing state has no median of its own. Keep
            # these reports in the unit pool for all conditions.
            donors = rep.mask(keys['condition'].eq('unknown_condition'))
        g = donors.groupby(by, dropna=False)
        med = g.transform('median').astype('float64').to_numpy()
        n = g.transform('count').astype('float64').to_numpy()
        cand = np.where(n >= min_reports, med, np.nan)
        out = np.where(np.isnan(out), cand, out)
    return _valid_factor(np.where(sentinel, np.nan, out))


#: Index levels (or columns) a ``shipped_factors`` table may be keyed on.  The
#: join uses the ones present in BOTH the factor table and the
#: ``crop_production`` frame; the loader decides which levels its table can
#: honestly key on, and this transform joins on the overlap.
#:
#: ``country`` is in the set for a reason worth stating: a cross-country
#: :class:`~lsms_library.feature.Feature` frame carries a ``country`` level,
#: and a table loaded for ONE country would otherwise be applied to every
#: country's rows.  Keying on ``country`` lets a loader fence its own table;
#: it costs nothing when the level is absent.
#:
#: ``region`` is spelled in LOWER CASE and matched exactly.
#: ``cluster_features`` ships ``Region``, so a caller resolving region onto
#: ``crop_production`` must rename it -- accepting both spellings silently
#: would hide a mis-keyed join, which is the failure mode this whole layer is
#: most exposed to.
#:
#: ``crop`` sits beside ``j`` because the corpus genuinely spells the crop
#: level BOTH ways and neither is going away soon: Uganda, Ethiopia and
#: Tanzania declare ``j`` in ``crop_production``'s index; Malawi, Nigeria,
#: Niger, Mali, Togo, Benin, Senegal, Burkina Faso, Guinea-Bissau and
#: CotedIvoire declare ``crop`` (measured 2026-09-09).  This is NOT the
#: ``Region``/``region`` laxity the note above refuses -- that would accept
#: two spellings of ONE level on one frame; this accepts two level names that
#: exist on DIFFERENT frames, and a table keyed on the wrong one for its
#: frame still drops the key, warns, and then almost always refuses as
#: ambiguous.  Without it, Malawi's table (GH #854) could not be joined at
#: all without renaming a served index level at the call site.
#: ``crop_variety`` is the crop at its NATIVE, un-collapsed grain, and it is
#: here because a shipped table is often keyed FINER than the served crop
#: label.  Malawi's IHS5 files key on 'MAIZE HYBRID' / 'RICE FAYA' where
#: ``crop_production.crop`` says 'Maize' / 'Rice', and the varieties disagree
#: by up to 1.69x; EPAR keys the same merge on ``crop_code_long`` and says so
#: in capitals.  A table keyed on it joins a frame that carries it and is
#: refused as ambiguous on one that does not -- which is the right failure.
#: ``crop_code`` is the same refinement where the native grain is a CODE (GH
#: #2133): Ethiopia serves its wave-scoped ESS crop code as a column, because
#: ``harmonize_crop`` folds KALE 56 and SPINACH 69 onto 'Leafy Greens' while
#: the WB Crop_CF files give them different Esir factors.
SHIPPED_FACTOR_JOIN_LEVELS = ('country', 't', 'j', 'crop', 'crop_variety',
                              'crop_code', 'u', 'condition', 'region')

#: Private stand-in for a NA join key.  ``astype(str)`` would render NaN as the
#: literal ``'nan'`` and let it collide with a genuine ``'nan'`` label; this
#: string cannot occur in survey text.
_KEY_NA = '\x00<NA>'


def _normalise_join_key(values):
    """Stripped, lower-cased join key with NA on :data:`_KEY_NA`.

    Applied identically to BOTH sides of the shipped-factor join, and BEFORE
    the duplicate check -- so a collision the normalisation itself creates
    (a table carrying both ``'Kg'`` and ``'kg'``) is REFUSED rather than
    silently resolved.
    """
    col = pd.Series(np.asarray(values, dtype=object))
    missing = col.isna().to_numpy()
    text = col.astype(str).str.strip().str.lower().to_numpy()
    return np.where(missing, _KEY_NA, text)


def _shipped_table_key(shipped_factors, name):
    """Read join key *name* off a shipped-factor table's index or columns."""
    if name in (shipped_factors.index.names or []):
        return shipped_factors.index.get_level_values(name).to_numpy()
    return shipped_factors[name].to_numpy()


def _shipped_factor_lookup(df, shipped_factors):
    """Each row's EXTERNALLY SHIPPED kg-per-unit factor, and its ``Source``.

    *shipped_factors* is a table the CALLER loaded -- nothing here discovers
    it (see :func:`harvest_kg_factors`).  Canonical shape: a ``KgFactor``
    column (kg per ONE unit of the row's ``u``, the same meaning the canonical
    ``crop_production.KgFactor`` carries) and an optional ``Source`` string
    column, keyed -- as index levels or as columns -- on some subset of
    :data:`SHIPPED_FACTOR_JOIN_LEVELS`.

    The join is on the keys present in BOTH the table and *df*.  A key the
    table declares but *df* does not carry is DROPPED from the join, which is
    the condition-aware behaviour: where the table carries ``condition`` and
    the crop row has one, they join on it; where either lacks it, they join
    ignoring it.  A dropped key is now ANNOUNCED
    (:class:`ShippedFactorWarning`) rather than applied in silence: a
    one-region table going national and a one-condition table serving every
    condition are exactly the cases that used to pass unremarked while their
    multi-row equivalents raised.  Dropping a key can of course make the
    remaining ones ambiguous, and that is when the duplicate refusal below
    fires instead -- the intended outcome, since collapsing a region- or
    condition-keyed table onto a coarser grain is a decision for the loader.

    ``u`` is REQUIRED among the table's keys.  A kg-per-unit factor that does
    not say which unit is not a factor: a ``j``-only table would hand a crop's
    single number to a sack, a basket and a tin alike.

    A non-empty table with no ``country`` key applied to a pooled
    :class:`~lsms_library.feature.Feature` frame is applied to EVERY country's
    rows, and warns about that scope. Only explicit row-country labels count;
    no table country is inferred from scalar attrs. The warning concerns the
    offer even where a higher-ranked reported factor wins.

    REFUSES an ambiguous table.  Two rows sharing a join key are two different
    answers to the same question; averaging them, or letting a
    ``groupby().first()`` pick one, is the grain collapse ``CLAUDE.md``
    forbids and the failure GH #852 names outright (Ethiopia's
    ``Crop_CF_Wave5`` ships crop 74 / unit 62 twice, at 4.34 and 6.125, and
    the right answer -- keep 4.34 -- comes from W3 data, not from a rule this
    transform could apply).  De-duplication is the loader's deliberate act.

    STRICTER than the core's grain-collapse rule, deliberately: it refuses
    IDENTICAL duplicate rows too, not only disagreeing ones.  Core stays
    silent on a lossless de-dup because it is reducing data it was handed; a
    factor table is a small curated artefact, and a loader that has not looked
    at its own duplicates has not looked at its table.  A raw WB file with
    repeated rows will trip this -- ``drop_duplicates()`` in the loader is the
    expected answer, and writing it is the act of noticing.

    A SILENT ZERO-MATCH is this layer's dominant failure mode.  Keys are
    compared as stripped, lower-cased text, so any vocabulary or type
    mismatch simply matches nothing: ``j`` as a WB crop code ``74`` against a
    decoded ``'Enset'``; a numeric ``74.0`` against ``'74'``; a ``region``
    code ``1`` against ``1.0``; ``t`` as an int against ``'2019-20'``.  A
    non-empty table that matches zero rows now raises a
    :class:`ShippedFactorWarning`, and the count to read is
    ``attrs['kg_factor_sources']['shipped_matched']`` -- rows the table
    supplied a finite factor for, taken BEFORE the sentinel, the screen and
    the rank.  Do NOT read ``counts['shipped']`` as the tell: it is post-rank
    and is legitimately 0 when a perfectly-keyed table is outranked on every
    row by ``reported``.

    A NA key is not a wildcard.  NaN is normalised to a private sentinel on
    both sides, so it matches NaN and only NaN -- deliberately unlike
    ``pd.merge``'s null-matching, which ``CLAUDE.md`` flags as a hazard: here
    it is explicit and symmetric ("condition not applicable" on both sides),
    not incidental.

    Returns ``(values, source, matched)``: a float ndarray and an object
    ndarray, both aligned POSITIONALLY to *df* (``crop_production`` indexes
    repeat, so an index-aligned merge would be wrong as well as slow), and an
    int.  ``source`` is ``pd.NA`` wherever no usable factor was found (pandas
    3.0 renders that as NaN when the array becomes a column, so read it with
    ``pd.isna``).  ``matched`` counts the rows given a finite factor, before
    the caller's sentinel, screen and rank; :func:`harvest_kg_factors`
    reports it as ``attrs['kg_factor_sources']['shipped_matched']`` (GH #2138).
    """
    sf = shipped_factors
    if not isinstance(sf, pd.DataFrame):
        raise ValueError(
            "shipped_factors must be a DataFrame with a 'KgFactor' column; "
            f"got {type(sf).__name__}")
    if 'KgFactor' not in sf.columns:
        raise ValueError(
            "shipped_factors must carry a 'KgFactor' column (kg per ONE unit "
            f"of the row's u); got columns {list(sf.columns)}")

    index_names = [n for n in (sf.index.names or []) if n is not None]
    table_keys = tuple(k for k in SHIPPED_FACTOR_JOIN_LEVELS
                       if k in index_names or k in sf.columns)
    if not table_keys:
        raise ValueError(
            "shipped_factors is keyed on none of "
            f"{list(SHIPPED_FACTOR_JOIN_LEVELS)}: it carries index levels "
            f"{index_names} and columns {list(sf.columns)}.  Key the table on "
            "the levels it should join on -- at minimum the unit 'u'.")
    if 'u' not in table_keys:
        # ENFORCED, not merely asked for.  A kg-PER-UNIT factor that does not
        # say which unit is not a factor; a `j`-only table would hand a crop's
        # single number to a sack, a basket and a tin alike.  The message
        # above claims this rule, so the code has to have it.
        raise ValueError(
            f"shipped_factors is keyed on {list(table_keys)} but not on 'u'. "
            "A kg-per-unit factor with no unit is not a factor -- it would be "
            "applied to every container the crop was ever measured in.  Key "
            "the table on 'u' (plus whatever else it can honestly key on).")

    keys = tuple(k for k in table_keys if _level_or_column(df, k) is not None)
    dropped = tuple(k for k in table_keys if k not in keys)
    if not keys:
        raise ValueError(
            f"shipped_factors is keyed on {list(table_keys)}, none of which "
            "crop_production carries as an index level or a column, so there "
            "is nothing to join on.  Resolve the missing level onto "
            "crop_production first (e.g. join cluster_features and rename its "
            "'Region' to 'region') -- this transform never re-enters sample() "
            "or cluster_features() itself.")

    table_cols = [_normalise_join_key(_shipped_table_key(sf, k)) for k in keys]
    table_tuples = list(zip(*table_cols))
    duplicated = pd.MultiIndex.from_arrays(table_cols).duplicated(keep=False)
    if duplicated.any():
        examples = sorted({table_tuples[i] for i in np.flatnonzero(duplicated)})
        because = ''
        if dropped:
            because = (f"  {list(dropped)} could not be joined on because "
                       "crop_production carries no such level, which is what "
                       "left the remaining keys ambiguous -- collapse that "
                       "axis in the loader.")
        raise ValueError(
            f"shipped_factors is ambiguous on the join keys {list(keys)}: "
            f"{len(examples)} duplicated key(s), e.g. {examples[:5]}."
            f"{because}  De-duplicate the table in the LOADER, with a stated "
            "rule; this transform refuses to average two factors that "
            "disagree, or to take the first of them.")

    values = _valid_factor(sf['KgFactor'])
    if 'Source' in sf.columns:
        sources = sf['Source'].astype(object).to_numpy()
    else:
        sources = np.full(len(sf), pd.NA, dtype=object)
    factor_of = dict(zip(table_tuples, values))
    source_of = dict(zip(table_tuples, sources))

    if dropped:
        warnings.warn(
            f"shipped_factors is keyed on {list(dropped)}, which "
            "crop_production does not carry, so that level was DROPPED from "
            f"the join and the table was applied across it (joining on "
            f"{list(keys)} alone).  A one-region table therefore goes "
            "national, and a one-condition table serves every condition.  "
            "Resolve the level onto crop_production first, or reduce the "
            "table to the coarser grain deliberately.",
            ShippedFactorWarning, stacklevel=3)

    countries = _level_or_column(df, 'country')
    if (len(sf) and 'country' not in table_keys and countries is not None
            and pd.Series(countries).nunique(dropna=True) > 1):
        # Existing explicit identity precedence; no factor policy (ledger1603).
        warnings.warn(
            "shipped_factors has no 'country' key and crop_production carries "
            "multiple country labels, so this explicit table is applied to "
            f"the pooled countries using {list(keys)}. Include a 'country' "
            "key if the table should be country-specific.",
            ShippedFactorWarning, stacklevel=3)

    row_cols = [_normalise_join_key(_level_or_column(df, k)) for k in keys]
    out = np.full(len(df), np.nan)
    out_source = np.full(len(df), pd.NA, dtype=object)
    for pos, key in enumerate(zip(*row_cols)):
        value = factor_of.get(key, np.nan)
        if not np.isnan(value):
            out[pos] = value
            out_source[pos] = source_of[key]

    matched = int(np.isfinite(out).sum())
    if len(sf) and not matched:
        if not np.isfinite(values).any():
            # Not a keying problem: the table's own values are unusable.  A
            # `.dta` whose conversion column read back as TEXT lands here, and
            # so does one that is all zero / negative.  Saying "check your
            # keys" would send the loader author to the wrong end of the file.
            reason = (f"none of its {len(sf)} row(s) carries a usable "
                      "KgFactor (finite and > 0) -- check that the column "
                      "parsed as numeric")
        else:
            reason = ("check that the table's keys use the same labels as "
                      "the frame (j decoded, u canonical).  Joined on "
                      f"{list(keys)}; the table offers {len(sf)} row(s)")
        warnings.warn(
            f"shipped_factors matched 0 of {len(df)} rows; {reason}.",
            ShippedFactorWarning, stacklevel=3)
    return out, out_source, matched


#: ``df.attrs`` key of a frame's DECLARED unit masses (GH #931).  Shape
#: ``{country: {u label, lower-cased: kg}}`` -- keyed by country, as the
#: ``population`` / ``recall`` / ``derivations`` records are, so a pooled
#: ``Feature`` frame's record is the plain union of its countries' records
#: (``feature._ATTRS_CARRIERS``) and each row can be served its OWN country's
#: table.  Written by ``Country._finalize_result`` on ``crop_production`` and
#: ``plot_inputs`` from
#: ``Country._unit_kg_factors`` -- the country's merged ``u`` and ``u_kg``
#: categorical tables, the same composition the food ladder is handed -- and
#: read by :func:`harvest_kg_factors` when its ``unit_kg`` is left ``None``.
UNIT_KG_ATTRS_KEY = 'unit_kg'


def merge_unit_kg_attrs(frames):
    """Union the ``unit_kg`` attrs of several frames, for ``Feature()`` assembly.

    ``attrs`` survive a ``concat`` only when every input agrees, and the
    countries of a ``Feature`` frame carry different records by design, so the
    record dies at assembly unless it is re-attached (``CLAUDE.md``, "Panel ID
    Transitive Chains and the ``attrs`` Flag").  Each element may be a frame or
    the bare ``attrs`` mapping captured from one, as for ``recall``.
    """
    out = {}
    for f in frames:
        got = (getattr(f, 'attrs', f) or {}).get(UNIT_KG_ATTRS_KEY)
        if isinstance(got, Mapping):
            for country, table in got.items():
                if isinstance(table, Mapping):
                    out.setdefault(str(country), {}).update(table)
    return out


#: The ``food_acquired_valued`` records a pooled ``Feature()`` re-attaches,
#: keyed by country (ruling Q-2084r-F, maintainer 2026-12-21).  Each is flat
#: on a ``Country`` frame -- one country, one record -- so ``Feature`` keys it
#: by country at capture (``feature._ATTRS_CARRIERS``, ``per_country``) and
#: :func:`merge_valuation_attrs` unions the captured records.
VALUATION_CARRIED_ATTRS = ('valuation_sources', 'valuation_withheld_candidates',
                           'valuation_prior_donors')


def merge_valuation_attrs(frames, key):
    """Union one valuation record of several frames, for ``Feature()`` assembly.

    *key* is one of :data:`VALUATION_CARRIED_ATTRS`.  Each element of *frames*
    is a frame or the bare ``attrs`` mapping captured from one, holding
    ``{key: {country: record}}`` (``Feature`` keys the flat ``Country`` record
    by country at capture).  The result is ``{country: record}`` for every
    country that carried the record; a country without one (no
    ``valuation=``, or a rung that does not write it) contributes nothing, so
    an assembly where none carried it holds no key.  The records are counts
    of one country's rows and are never summed across countries: a total
    over countries is the reader's choice, in a currency of the reader's
    choosing.
    """
    out = {}
    for f in frames:
        got = (getattr(f, 'attrs', f) or {}).get(key)
        if isinstance(got, Mapping):
            out.update({str(country): record for country, record in got.items()})
    return out


def _declared_kg_factors(df, unit_kg):
    """Per-row kg-per-unit from a DECLARED unit-mass table (GH #931).

    *unit_kg* is either ``{u label: kg}`` (one table, applied to every row) or
    ``{country: {u label: kg}}`` (the ``attrs`` record; each row is served its
    own country's table, read off a ``country`` level or column, else off
    ``df.attrs['country']``, else the record's only entry).  ``None`` reads
    the record from ``df.attrs``; an empty mapping declares nothing.  Labels
    match case-insensitively, exactly as the ``metric`` seeds do.

    Returns ``(values, origin)``: a float ndarray aligned POSITIONALLY to *df*
    (NaN where nothing is declared, or the declaration is not finite and > 0),
    and where the table came from -- ``'argument'``, ``'attrs'`` or ``None``.

    A record with several countries and no way to tell which row is whose is
    REFUSED with a warning and serves nothing: guessing would hand one
    country's quintal to another's, which is the error ``u_kg`` exists to stop
    (GH #919: 100 kg in Ethiopia, 100 lb in Central America).
    """
    origin = 'argument'
    if unit_kg is None:
        unit_kg = df.attrs.get(UNIT_KG_ATTRS_KEY)
        origin = 'attrs' if unit_kg is not None else None
    out = np.full(len(df), np.nan)
    if not unit_kg:
        return out, origin
    if not isinstance(unit_kg, Mapping):
        raise TypeError(
            "unit_kg must be a mapping {u label: kg} or {country: {u label: "
            f"kg}}; got {type(unit_kg).__name__}")
    nested = [isinstance(v, Mapping) for v in unit_kg.values()]
    if any(nested) and not all(nested):
        raise ValueError(
            "unit_kg mixes {u label: kg} entries with {country: {...}} "
            "entries; pass one shape or the other")

    def lowered(table):
        return {str(k).lower(): v for k, v in table.items()}

    units = pd.Series(_level_or_column(df, 'u')).astype(str).str.lower()
    if not all(nested):
        return _valid_factor(units.map(lowered(unit_kg))), origin

    tables = {str(c): lowered(t) for c, t in unit_kg.items()}
    countries = _level_or_column(df, 'country')
    if countries is None:
        country = df.attrs.get('country')
        if country is not None and str(country) in tables:
            table = tables[str(country)]
        elif len(tables) == 1:
            table = next(iter(tables.values()))
        else:
            warnings.warn(
                f"the declared unit_kg record names "
                f"{sorted(tables)} but the frame has no 'country' level or "
                f"column and no attrs['country'] among them, so no row can be "
                f"matched to its country's table and NONE is applied.  Keep "
                f"the 'country' level, or pass unit_kg= for the one country.",
                stacklevel=3)
            return out, origin
        return _valid_factor(units.map(table)), origin

    country_of = pd.Series(countries).astype(str)
    for country, table in tables.items():
        rows = (country_of == country).to_numpy()
        if rows.any():
            out[rows] = _as_float(units[rows].map(table))
    return _valid_factor(out), origin


def _kg_factor_series_with_declared(df, *, volume_as_mass=True, unit_kg=None):
    """Existing unit-factor fallback, overlaid with each row's declaration.

    Reuses the resolver and precedence of the crop ladder (GH #1093,
    ledger ``1093-declared-unit-factors.md`` sections 2-4).  Kept separate
    from ``_kg_factor_series`` because ``harvest_kg_factors`` needs that
    unmodified fallback to construct its own reported/shipped/audit layers.
    ``None`` reads attrs; an explicit empty mapping suppresses that record.
    A declaration never supplies a unit to a missing-unit sentinel, and a
    catch-all unit takes no inferred factor (issue 2457).  The sale side reads
    this on ``Unit_sold``.
    """
    fallback = _without_catch_all_average(
        df, _crop_inferred_kg_factors(df, volume_as_mass=volume_as_mass).to_numpy(),
        volume_as_mass=volume_as_mass)
    declared, _ = _declared_kg_factors(df, unit_kg)
    declared = np.where(_unit_sentinel_mask(df), np.nan, declared)
    return pd.Series(np.where(np.isnan(declared), fallback, declared),
                     index=df.index, dtype='float64')


#: Coverage and unit checks carried to :func:`harvest_kg` and :func:`yield_kg`
#: alongside the input's ``derivations`` metadata when available (GH #1436).
SURVEY_KG_BY_WAVE_ATTR = 'survey_kg_rows_by_wave'
SURVEY_KG_OFF_LABEL_ATTR = 'survey_kg_off_label'
#: GH #2128, REPORT ONLY: the factor a row is SERVED against its label's stated mass.
KG_USED_OFF_LABEL_ATTR = 'kg_used_off_label'
#: ``kg_price_implied`` (GH #1559) is present only under ``price_implied=True``.
_KG_DISCLOSURE_ATTRS = ('derivations', SURVEY_KG_BY_WAVE_ATTR, SURVEY_KG_OFF_LABEL_ATTR,
                        KG_USED_OFF_LABEL_ATTR, KG_CATCH_ALL_ATTR, 'kg_price_implied',
                        'kg_factor_withheld')

#: GH #2767 (ruling @ligon 2026-12-31): registered ``Derivation`` keys of rows whose
#: recorded quantity is kept but has no kilograms.  A blank ``Quantity_kg`` cannot say
#: this, because such a row falls through to the mass its unit's label states.
KG_WITHHELD_KEYS = frozenset({'Benin::crop_production::impossible-harvest-kg-withheld'})
SOLD_KG_WITHHELD_KEYS = frozenset({'Benin::crop_production::impossible-sale-kg-withheld'})
#: Rows whose sold NUMBER is kilograms, whatever ``Unit_sold`` says (same ruling).
SOLD_NUMBER_IS_KG_KEYS = frozenset({'Benin::crop_production::number-read-as-kg'})
#: ``attrs`` key counting the harvests :data:`KG_WITHHELD_KEYS` withholds; absent at 0.
KG_FACTOR_WITHHELD_ATTR = 'kg_factor_withheld'


def _rows_keyed(df, keys):
    """Boolean array: rows whose ``Derivation`` holds one of *keys*, matched whole."""
    if 'Derivation' not in df:
        return np.zeros(len(df), dtype=bool)
    from .derivations import MULTI_SEP

    names = df['Derivation']
    marked = [name for name in names.unique() if isinstance(name, str)
              and not keys.isdisjoint(name.split(MULTI_SEP))]
    return names.isin(marked).to_numpy(dtype=bool)

#: REPORT ONLY (ruling @ligon 2026-11-05, GH #1436).  A ``Quantity_kg`` whose implied factor
#: falls outside this multiple of what the unit's own label says it weighs is NAMED, in
#: ``kg_survey_off_label`` and ``attrs['survey_kg_off_label']``, and still served.  Nothing
#: refuses a total.  A flag and not a verdict: Niger 2014-15's ``Gramme`` rows fire and the
#: survey looks right there.  A unit with no stated mass (``Tiya``, ``Botte``, ``Autre``)
#: cannot fire at all, and that is most of Niger's kilograms: GH #1559.  Site Q cannot do
#: this: it judges a total against totals, not against the row's own quantity.
#: The same band REFUSES a reported or shipped FACTOR (``off_label``, GH #2216, rulings
#: @ligon 2026-12-20 and 2026-12-24); a ``Quantity_kg`` total stays report only.
SURVEY_KG_LABEL_BAND = (0.1, 10.0)


def _survey_kg_totals(df):
    """``crop_production.Quantity_kg`` as ``(totals, usable, zero)`` ndarrays.

    A usable total is finite and > 0.  ``zero`` is a total that is finite and not
    positive, which the ladder refuses.  A frame with no such column is all NaN and
    all False, so it resolves exactly as it did before the rung existed.
    """
    if 'Quantity_kg' not in df.columns:
        totals = np.full(len(df), np.nan)
    else:
        totals = _as_float(df['Quantity_kg'])
    finite = np.isfinite(totals)
    usable = np.zeros(len(df), dtype=bool)
    usable[finite] = totals[finite] > 0
    return totals, usable, finite & ~usable


def _survey_kg_rows_by_wave(df, usable):
    """Rows the ``survey_kg`` rung serves, per wave: ``{wave: n}``, every wave in the
    frame with 0 included, or ``{country: {wave: n}}`` on a frame with a ``country``
    level.  Plain strings and ints, so the record survives ``df.to_parquet``.
    Zero means no row in that wave has a usable ``Quantity_kg``.
    """
    waves = _level_or_column(df, 't')
    if waves is None:
        return {}
    waves = pd.Series(waves).astype(str).to_numpy()
    usable = pd.Series(np.asarray(usable, dtype=int))
    country = _level_or_column(df, 'country')
    if country is None:
        return {str(w): int(n) for w, n in usable.groupby(waves).sum().items()}
    country = pd.Series(country).astype(str).to_numpy()
    out = {}
    for (c, w), n in usable.groupby([country, waves]).sum().items():
        out.setdefault(str(c), {})[str(w)] = int(n)
    return out


#: ``harvest_kg_factors(...).attrs`` key counting the refused candidates (GH #2138).
KG_FACTOR_REFUSED_ATTR = 'kg_factor_refused'


def _refused_record(df, reason):
    """The count behind one source's refused candidates (GH #2138).

    ``{'rows', 'rows_with_quantity', 'by_reason', 'by_wave'}``: rows whose
    candidate the screen refused, those of them with a finite positive
    ``Quantity`` (a harvest the refusal leaves to the layers below), the
    split over :data:`KG_FACTOR_REFUSAL_REASONS` (every reason present, 0
    included), and ``by_wave`` shaped like ``survey_kg_rows_by_wave``.  Plain
    strings and ints.
    """
    reason = np.asarray(reason, dtype=object)
    refused = pd.notna(reason)
    if 'Quantity' in df.columns:
        qty = _as_float(df['Quantity'])
        positive = refused & np.isfinite(qty) & (qty > 0)
    else:
        positive = np.zeros(len(df), dtype=bool)
    return {
        'rows': int(refused.sum()),
        'rows_with_quantity': int(positive.sum()),
        'by_reason': {r: int((reason == r).sum()) for r in KG_FACTOR_REFUSAL_REASONS},
        'by_wave': _survey_kg_rows_by_wave(df, refused),
    }


def _survey_kg_off_label(df, implied, metric):
    """Rows whose implied factor is outside :data:`SURVEY_KG_LABEL_BAND` of their label.

    Returns the row mask and the record: ``{'band', 'sized', 'low', 'high', 'by_wave'}``,
    where ``sized`` counts the rows with both an implied factor and a stated mass, and
    ``by_wave`` is shaped like ``survey_kg_rows_by_wave``.  Plain strings and numbers.
    """
    lo, hi = SURVEY_KG_LABEL_BAND
    ratio = np.full(len(df), np.nan)
    both = ~np.isnan(implied) & ~np.isnan(metric)
    ratio[both] = implied[both] / metric[both]
    low, high = both & (ratio < lo), both & (ratio > hi)
    frame = pd.DataFrame({'sized': both, 'low': low, 'high': high}).astype(int)
    waves = _level_or_column(df, 't')
    by_wave = {}
    if waves is not None:
        waves = pd.Series(waves).astype(str).to_numpy()
        country = _level_or_column(df, 'country')
        if country is None:
            by_wave = {str(w): {k: int(v) for k, v in row.items()}
                       for w, row in frame.groupby(waves).sum().iterrows()}
        else:
            country = pd.Series(country).astype(str).to_numpy()
            for (c, w), row in frame.groupby([country, waves]).sum().iterrows():
                by_wave.setdefault(str(c), {})[str(w)] = {k: int(v) for k, v in row.items()}
    return low | high, {'band': [lo, hi], 'sized': int(both.sum()), 'low': int(low.sum()),
                        'high': int(high.sum()), 'by_wave': by_wave}


def _implied_kg_factors(df, totals):
    """``Quantity_kg / Quantity``, NaN wherever that is not a usable factor."""
    if 'Quantity' not in df.columns:
        return np.full(len(df), np.nan)
    with np.errstate(divide='ignore', invalid='ignore'):
        return _valid_factor(totals / _as_float(df['Quantity']))


def _crop_inferred_kg_factors(df, *, volume_as_mass=True):
    """Apply the existing crop inference separately to each labeled country.

    The unit helper returns one mapping for its operand. Local household and
    unit labels do not identify a country; partition positionally before that
    estimate rather than reattaching country after it (GH1475 ledger §§2–4).
    Plot-input and food inference policies are unchanged.
    """
    countries = _level_or_column(df, 'country')
    if countries is None:
        return _kg_factor_series(df, volume_as_mass=volume_as_mass)
    if _has_null_or_blank_country(countries):
        raise ValueError("crop_production country labels must be non-null and non-blank")
    work = df
    if 'country' in df.index.names and 'country' in df.columns:
        work = df.drop(columns='country')
    if work.empty:
        return _kg_factor_series(work, volume_as_mass=volume_as_mass)
    labels = pd.Series(countries).reset_index(drop=True)
    factors = np.full(len(work), np.nan)
    for country, positions in labels.groupby(labels, sort=False).indices.items():
        part = work.iloc[positions]
        part.attrs = {**part.attrs, 'country': str(country)}
        factors[positions] = _kg_factor_series(part, volume_as_mass=volume_as_mass).to_numpy()
    return pd.Series(factors, index=df.index, dtype='float64')


#: ``attrs`` key of the opt-in price-implied rung's record (GH #1559).
KG_PRICE_IMPLIED_ATTR = 'kg_price_implied'

#: Per-row columns :func:`harvest_kg_factors` adds under ``price_implied=True``,
#: in order: the reference's own names (``quantity_audit._sale_price_reference``)
#: and the rung's refusal of the offer (:data:`PRICE_IMPLIED_REFUSAL_REASONS`).
_PRICE_IMPLIED_COLUMNS = ('kg_price_implied', 'kg_price_rung', 'kg_price_n_unit',
                          'kg_price_n_kg', 'kg_price_unit_price',
                          'kg_price_kg_price', 'kg_price_refused_reason')

#: Why the ``price_implied`` rung refused an OFFER on a row it could otherwise
#: serve, in precedence order (the first that applies is recorded): the unit is
#: a country's catch-all (Q1559-6), the row's own weight was refused (GH #1559
#: standing design point), the offer is above the container ceiling on a unit
#: that keeps it (Q1559-1), or the offer is above the cart bound on a cart
#: (:data:`PRICE_IMPLIED_CART_MAX_KG`, ruling 2026-12-21).  The last two never
#: meet on one row: a cart is exempt from the container ceiling.
PRICE_IMPLIED_REFUSAL_REASONS = ('catch_all', 'refused_evidence', 'above_max',
                                 'above_cart_max')

#: Catch-all harvest units the ``price_implied`` rung refuses, per country
#: (Q1559-6, ruling @ligon 2026-12-21: "refuse catch-all units (Autre (a
#: preciser), Other (Specify), ...) in the price-implied rung, by a per-country
#: list").  The shared list itself (issue 2457), under the name the rung's
#: ruling gave it: never a second list.
PRICE_IMPLIED_CATCH_ALL_UNITS = CATCH_ALL_UNITS

#: Carts, per country: exempt from :data:`KG_FACTOR_MAX` on the
#: ``price_implied`` rung and bounded instead by
#: :data:`PRICE_IMPLIED_CART_MAX_KG` (Q5(b), ruling @ligon 2026-12-13, built
#: for this rung only by Q1559-1, 2026-12-21; the bound, ruling 2026-12-21).
#: Labels matched as for the catch-alls.
PRICE_IMPLIED_CART_UNITS = {
    'Benin': ('Charrette',),
    'CotedIvoire': ('Charretée asine',),
    'Malawi': ('Ox-Cart',),
    'Mali': ('Cart (donkey)', 'Cart (ox)', 'Charretée'),
}

#: Granaries, per country: exempt from :data:`KG_FACTOR_MAX` on the
#: ``price_implied`` rung, with no upper bound (the cart bound's ruling names
#: carts; no granary weight is published in the corpus).
PRICE_IMPLIED_GRANARY_UNITS = {
    'Mali': ('Grenier',),
}

#: Harvest units exempt from :data:`KG_FACTOR_MAX` on the ``price_implied``
#: rung, per country: the carts and the granaries above, units "with no
#: physical bound near 250 kg" (Q5(b), 2026-12-13).  The 12-13 list also names
#: an ``Autre`` used as a tonne; on this rung a catch-all is refused first
#: (:data:`PRICE_IMPLIED_CATCH_ALL_UNITS`, accepted 2026-12-21), so the list is
#: carts and granaries.  Every other unit keeps the 250 kg cap, a
#: container's, including the vehicles the ruling does not name (Nigeria's
#: ``Pick-up``, Benin's ``Tricycle`` and ``Bâchée``, Mali's ``Chargement
#: camion``).  The harvest side's reported-factor ceiling is NOT changed by
#: these lists.
PRICE_IMPLIED_UNCAPPED_UNITS = {
    c: PRICE_IMPLIED_CART_UNITS.get(c, ()) + PRICE_IMPLIED_GRANARY_UNITS.get(c, ())
    for c in sorted(set(PRICE_IMPLIED_CART_UNITS) | set(PRICE_IMPLIED_GRANARY_UNITS))
}

#: The upper bound on a cart's offer on the ``price_implied`` rung (ruling
#: @ligon 2026-12-21: carts stay exempt from the 250 kg container cap, "but
#: give them an upper bound"); an offer above it is refused
#: (``above_cart_max``).  682 kg is the largest ``Ox-Cart`` weight in Malawi's
#: shipped IHS5 crop conversion table (Maize / unshelled / Central, 682.00;
#: ``Malawi/2019-20/Data/Cross_Sectional/ihs_seasonalcropconversion_factor_2020.dta``,
#: read by ``malawi.crop_conversion_factors``), the only published source of
#: cart weights in the corpus.  The table's other ``Ox-Cart`` weights run 358
#: to 631 kg, and ``Malawi/_/CONTENTS.org`` calls the 682.00 "the one factor
#: not to defend", so this is the published maximum, not a typical cart.  The
#: harvest side still refuses that 682.00 (:data:`KG_FACTOR_MAX`); the rung
#: only.  Carts only (:data:`PRICE_IMPLIED_CART_UNITS`), not granaries.
PRICE_IMPLIED_CART_MAX_KG = 682.0


def _country_unit_mask(df, lists, unknown):
    """Rows whose ``u`` is on their own country's list, positionally.

    *lists* is ``{country: labels}``.  A row's country is its ``country``
    level or column, else ``df.attrs['country']``.  A frame that names no
    country is judged by *unknown*: ``'any'`` matches a label on ANY country's
    list (a refusal list stays a refusal), ``'none'`` matches nothing (an
    exemption is never granted on a guess).
    """
    u = _level_or_column(df, 'u')
    out = np.zeros(len(df), dtype=bool)
    if u is None or not len(df):
        return out
    text = pd.Series(u).astype('string').str.strip().str.casefold().to_numpy(
        dtype=object, na_value=None)
    table = {str(c): {str(x).strip().casefold() for x in labels}
             for c, labels in lists.items()}
    countries = _level_or_column(df, 'country')
    if countries is None:
        country = df.attrs.get('country')
        if country is not None:
            labels = table.get(str(country), set())
        elif unknown == 'any':
            labels = set().union(*table.values()) if table else set()
        else:
            labels = set()
        return np.array([t in labels for t in text], dtype=bool)
    country_of = pd.Series(countries).astype(str).to_numpy()
    for c, labels in table.items():
        rows = country_of == c
        if rows.any():
            out[rows] = [t in labels for t in text[rows]]
    return out


def _price_implied_offer(df):
    """What the price-implied rung OFFERS each row (GH #1559), or ``None``.

    The reference the report-only screens already compute
    (``quantity_audit._sale_price_reference``, GH #1559 / #1755), called with
    every row as a candidate and never re-implemented here: the median price
    per unit of the same wave's (and season's, and country's) sales of the crop
    in the row's harvest unit, over the median price per kilogram of its sales
    in ``Kg`` or a unit stating its mass, state-matched first (``t,j,state,u``,
    then ``t,j,u``); at least ``SURVEY_KG_PRICE_MIN_REPORTS`` /
    ``SURVEY_KG_PRICE_MIN_BASELINE`` sales on each side, each side's spread at
    most ``SURVEY_KG_PRICE_MAX_SPREAD``.  Only a usable harvest unit stating NO
    mass is offered anything.  ``None`` where the frame carries no sales
    (``Quantity_sold``, ``Value_sold``) or no ``u`` / ``Unit_sold``.

    Returns ``(offered, columns)``: the offered factor (NaN where none, finite
    and > 0 elsewhere) and a dict of the per-row disclosure arrays named by
    :data:`_PRICE_IMPLIED_COLUMNS`.
    """
    if any(c not in df.columns for c in ('Quantity_sold', 'Value_sold')):
        return None
    from .quantity_audit import _sale_price_reference

    ref = _sale_price_reference(df, np.ones(len(df), dtype=bool))
    if ref is None:
        return None
    offered = _valid_factor(ref['implied'])
    hit = ~np.isnan(offered)
    columns = {
        'kg_price_implied': offered,
        'kg_price_rung': np.where(hit, ref['rung'], None),
        'kg_price_n_unit': np.where(hit, ref['n_unit'], np.nan),
        'kg_price_n_kg': np.where(hit, ref['n_kg'], np.nan),
        'kg_price_unit_price': np.where(hit, ref['unit_price'], np.nan),
        'kg_price_kg_price': np.where(hit, ref['kg_price'], np.nan),
        'kg_price_refused_reason': np.full(len(df), None, dtype=object),
    }
    return offered, columns


def _price_implied_record(df, served, offered, withheld, refused_max, rung,
                          catch_all, uncapped, refused_cart):
    """The count behind the ``price_implied`` rung (GH #1559).  Plain types.

    *catch_all*, *withheld*, *refused_max* and *refused_cart* are the open rows
    with an offer that the rung refused, disjoint, in that precedence;
    *uncapped* marks the rows on a unit exempt from :data:`KG_FACTOR_MAX`
    (carts and granaries).
    """
    from .quantity_audit import (SURVEY_KG_PRICE_BAND, SURVEY_KG_PRICE_MAX_SPREAD,
                                 SURVEY_KG_PRICE_MIN_BASELINE,
                                 SURVEY_KG_PRICE_MIN_REPORTS)

    if 'Quantity' in df.columns:
        qty = _as_float(df['Quantity'])
        positive = served & np.isfinite(qty) & (qty > 0)
    else:
        positive = np.zeros(len(df), dtype=bool)
    rungs = pd.Series(np.asarray(rung, dtype=object)[served], dtype=object)
    u = _level_or_column(df, 'u')
    units = (pd.Series(u).astype(str).to_numpy() if u is not None
             else np.full(len(df), 'nan', dtype=object))

    def by_unit(mask):
        return {str(k): int(v) for k, v in
                pd.Series(units[mask]).value_counts().sort_index().items()}

    heavy = served & uncapped & (np.nan_to_num(offered) > KG_FACTOR_MAX)
    return {
        'rows': int(served.sum()),
        'rows_with_quantity': int(positive.sum()),
        'by_rung': {str(k): int(v) for k, v in rungs.value_counts().items()},
        'by_wave': _survey_kg_rows_by_wave(df, served),
        'offered': int((~np.isnan(offered)).sum()),
        'refused_catch_all': int(catch_all.sum()),
        'catch_all_by_unit': by_unit(catch_all),
        'withheld_refused': int(withheld.sum()),
        'refused_above_max': int(refused_max.sum()),
        'above_max_by_unit': by_unit(refused_max),
        'refused_above_cart_max': int(refused_cart.sum()),
        'above_cart_max_by_unit': by_unit(refused_cart),
        'uncapped_served': int((served & uncapped).sum()),
        'uncapped_served_by_unit': by_unit(served & uncapped),
        'uncapped_above_max': int(heavy.sum()),
        'uncapped_above_max_by_unit': by_unit(heavy),
        'max': KG_FACTOR_MAX,
        'cart_max': PRICE_IMPLIED_CART_MAX_KG,
        'uncapped': ('carts (PRICE_IMPLIED_CART_UNITS, bounded by cart_max) and '
                     'granaries (PRICE_IMPLIED_GRANARY_UNITS), per country'),
        'band': list(SURVEY_KG_PRICE_BAND),
        'min_reports': SURVEY_KG_PRICE_MIN_REPORTS,
        'min_baseline': SURVEY_KG_PRICE_MIN_BASELINE,
        'max_spread': SURVEY_KG_PRICE_MAX_SPREAD,
    }


def harvest_kg_factors(crop_production, *, volume_as_mass=True,
                       min_reports=SURVEY_MEDIAN_MIN_REPORTS,
                       shipped_factors=None, unit_kg=None, price_implied=False):
    """Per-row kg-per-unit factor for ``crop_production``, and its PROVENANCE.

    The factor half of :func:`harvest_kg`, exposed on its own so the layers
    can be AUDITED -- most usefully, the survey's own reported weights
    against the library's inferred ones for the same unit.  Every row of
    *crop_production* gets a row here, in the same order and on the same
    index.

    Layers, in precedence order (``KgFactorSource`` records which one served
    each row)

    A harvest whose ``Derivation`` holds one of :data:`KG_WITHHELD_KEYS` is impossible
    as recorded (GH #2767, Benin): every layer below is refused it, it reads ``none``,
    and ``attrs['kg_factor_withheld']`` counts such rows, by wave.  The key is read off
    the column, so a frame stripped of ``Derivation`` gets the unit label's mass back.

    ``survey_kg``
        The line's finite, positive ``Quantity_kg`` takes precedence even
        when the unit is missing (GH #1436). This can be a recorded total
        or an estimate, such as a Tia harvest in Niger 2018-19 or a plate
        harvest in Burkina Faso. Check the input row's ``Derivation`` to
        identify registered estimates. The total applies to this row alone.
        ``kg_per_unit`` is the implied factor ``Quantity_kg / Quantity``.
        Where that quotient cannot be formed (a missing or zero
        ``Quantity``) the row keeps the factor of the layers below, still reports
        ``survey_kg``, and :func:`harvest_kg` serves ``Quantity_kg`` regardless.
        An implied factor is NOT a reported one: it is not screened against
        :data:`KG_FACTOR_MAX`, which is sized for a named container and would
        refuse a tonne or a granary (Mali 2021-22 ``Autre`` at 1,000 kg, tonnes in
        the free text), and it enters no ``survey_median``.  Site Q names
        implausible totals (``quantity_audit``), and ``kg_survey_off_label`` a total far
        from what its unit's label states; nothing here clips or refuses them.  A
        0 states no mass, so the row falls through, as a ``KgFactor`` of 0 does, and
        is counted under ``survey_kg_zero``.  A country masks a 0 beside a positive
        quantity at build time, so that count is a backstop: 0 on Niger and Mali.
    ``reported``
        The row's own ``KgFactor`` column -- what the instrument wrote down
        (UNPS ``a5?q6d``, "conversion factor into kg"), where it is finite,
        > 0 and PLAUSIBLE (:func:`_screen_reported_factors`: a kilogram unit
        must weigh 1, nothing may exceed :data:`KG_FACTOR_MAX`, an
        integral calendar year on a non-kg unit is the adjacent-column
        signature, and nothing may be more than 10x from the mass the unit's
        label states, GH #2216; a report of exactly 1 below that band is
        kept, since the count is then probably in kilograms already).  A rejected value is never clipped or rescaled -- the row
        falls through to the layers below exactly as if it had not reported,
        and the rejection is counted under ``reported_implausible``.
        ``KgFactor`` is REPORTED, never constructed: see the canonical schema
        note in ``lsms_library/data_info.yml``.
    ``shipped``
        A factor looked up in *shipped_factors* -- an EXTERNALLY SHIPPED
        conversion table the caller passed in (the World Bank's Ethiopia
        ``Crop_CF_Wave{2..5}``, Malawi's IHS5 crop files: GH #852, #854).
        Screened by the SAME :func:`_screen_reported_factors`, with its
        rejections counted under ``shipped_implausible``; a rejected shipped
        factor is likewise never clipped, and the row falls through.
        Ranked below ``reported`` because a table is not this row's
        enumerator, and above ``survey_median`` because it is external
        evidence rather than a pooling of the survey's own reports.  See
        *shipped_factors* below for the table's shape and the join.
    ``survey_median``
        The median reported ``KgFactor`` of the same ``(u, condition)``
        within the same country-wave, where at least *min_reports* rows
        report one.  Thin groups and ``unknown_condition`` use the median
        for ``u`` across all conditions, including reports with missing state.
        Both groups distinguish seasonal and perennial harvests in Mali
        2017-18 (GH #1754).  A catch-all unit ("other, specify",
        :data:`CATCH_ALL_UNITS`) neither gives this layer a report nor takes
        one from it, and no other average weighs it (issue 2457); its own
        ``Quantity_kg`` or ``KgFactor``, and a shipped table's weight, still do.
        See :func:`_survey_median_factors`.
    ``metric``
        A factor that is READ, never estimated: the country's DECLARED unit
        mass (``u_kg``, see *unit_kg* below), else :data:`KNOWN_METRIC`, else
        a label that states its own content (``Sack (50 kgs)``).  A
        declaration outranks :data:`KNOWN_METRIC` here exactly as it does on
        the food ladder (GH #919), because it is the only layer a country can
        override.  Split out of ``inferred`` in GH #929; a row it serves has
        the same ``kg_per_unit`` it would have under ``inferred``.
    ``inferred``
        The shared unit→kg machinery, unchanged: :func:`_kg_factor_series`
        → :func:`_get_kg_factors` (hand-coded metric tokens, the
        explicit-metric label parser, then price-ratio inference), with the
        declared masses laid over it at the seeds' precedence. Without a
        ``KgFactor`` column only the reported and survey median layers are
        unavailable.
    ``price_implied``
        OPT-IN (*price_implied* ``True``; GH #1559, ruling @ligon
        2026-12-21) and the last resort: a row every layer above left with no
        factor, whose harvest unit states no mass, gets the kilograms per unit
        implied by the same wave's sales of the crop -- the median sale price
        per unit in the row's harvest unit over the median sale price per
        kilogram (sales in ``Kg`` or a unit stating its mass), state-matched
        first (``t,j,state,u``, then ``t,j,u``), at least 5 sales on each
        side, each side's spread at most 10.  That is the reference the
        report-only ``reported-kg-factor-price`` screen judges against
        (``quantity_audit._sale_price_reference``), called, not copied.  The
        rung refuses an offer, in this order (``kg_price_refused_reason``):
        on a country's catch-all unit (``Other (Specify)``, ``Autre``, ...;
        :data:`PRICE_IMPLIED_CATCH_ALL_UNITS`, Q1559-6, ruling 2026-12-21),
        counted ``refused_catch_all``; on a row whose own reported or shipped
        weight a rule REFUSED (``withheld_refused``): a refused weight is
        still mass evidence, which a price ratio does not replace; and above
        :data:`KG_FACTOR_MAX` (``refused_above_max``), except on a cart or a
        granary (:data:`PRICE_IMPLIED_UNCAPPED_UNITS`: the 2026-12-13
        unit-class ceiling, built for this rung only by Q1559-1, 2026-12-21;
        the reported-factor screen keeps its flat 250 kg); and, on a cart,
        above :data:`PRICE_IMPLIED_CART_MAX_KG` (682 kg,
        ``refused_above_cart_max``, ruling 2026-12-21).  Every refused row
        stays ``none``.  Both lists are per country: a row's country is its
        ``country`` level or column, else ``attrs['country']``.  On a frame
        that names no country, every country's catch-all is refused, and no
        unit is exempt, so carts and granaries are capped at 250 kg again
        (Malawi 25,030 rows served instead of 27,440, Mali 630 instead of
        993); the record's ``uncapped`` text still names the per-country
        exemption, and its ``uncapped_served`` is 0.  Off (the default), this
        layer serves nothing, adds no column and counts 0.
    ``none``
        No layer produced a usable factor.  Counted, not hidden: these rows
        contribute nothing to ``Harvest_kg``.

    Parameters
    ----------
    crop_production : pd.DataFrame
        The ``crop_production`` item feature.  Needs ``Quantity`` only for
        the price-ratio branch of the inferred layer and the implied factor of
        ``survey_kg``; needs ``u`` as an index level or a column.
        ``Quantity_kg``, ``KgFactor``, ``condition`` and ``country`` are all
        optional.
    volume_as_mass : bool, default True
        Forwarded to :func:`_get_kg_factors` (1 litre = 1 kg for fluids).
    unit_kg : mapping, optional
        The country's DECLARED unit masses -- where a country ships a
        conversion table, it is used (GH #931, @ligon 2026-10-18).  Either
        ``{u label: kg}`` for every row, or ``{country: {u label: kg}}``, each
        row then served its own country's table.  Left ``None`` (the default)
        it is read from ``crop_production.attrs['unit_kg']``, which
        ``Country(...).crop_production()`` stamps from the country's merged
        ``u`` and ``u_kg`` categorical tables (``Country._unit_kg_factors``,
        the same composition ``food_prices`` / ``food_quantities`` hand the
        food ladder) and which ``Feature('crop_production')`` carries per
        country.  So ``harvest_kg(ll.Country('Ethiopia').crop_production())``
        serves a ``Quintal`` at the 100 kg the global ``u_kg`` declares, where
        it used to serve it ``none``.  Pass ``{}`` to declare nothing.

        The declaration lands in the ``metric`` layer (below ``reported``,
        ``shipped`` and ``survey_median``), outranks :data:`KNOWN_METRIC` and
        the label parser there, and never reaches a row whose ``u`` records
        no unit.  A frame that has LOST its ``attrs`` -- a ``merge`` with a
        frame whose ``attrs`` differ, for instance -- carries no record and
        gets no declared factor: count ``attrs['kg_factor_sources']
        ['declared']``, or pass *unit_kg* explicitly.

        This used to be withheld on purpose: Ethiopia's external check on the
        World Bank's shipped table was phrased as "rows the library has no
        opinion on", and a declared quintal would have turned it into a
        comparison of the WB table with the library's own ``u_kg``.  That
        check is now made against an answer key neither side supplies
        (``tests/test_ethiopia_shipped_factors.py::test_shipped_quintal_matches_the_external_answer_key``).
    min_reports : int, default :data:`SURVEY_MEDIAN_MIN_REPORTS`
        ``N`` for the ``survey_median`` layer.  One number is applied to
        every group, but the groups are per country-wave, so a thin module
        does not borrow a thick one's licence.
    shipped_factors : pd.DataFrame, optional
        An externally shipped kg-per-unit table.  ``KgFactor`` column (kg per
        ONE unit of the row's ``u``) plus an optional ``Source`` string,
        keyed -- as index levels or as columns -- on some subset of
        :data:`SHIPPED_FACTOR_JOIN_LEVELS`
        ``('country', 't', 'j', 'crop', 'crop_variety', 'crop_code', 'u',
        'condition', 'region')``.  The loader decides which levels its table can honestly
        key on; the join uses those present in BOTH the table and
        *crop_production*.  ``j`` and ``crop`` are both there because the
        corpus spells the crop level both ways (Uganda/Ethiopia/Tanzania
        ``j``; Malawi and nine others ``crop``); key the table on whichever
        name its own country's frame carries.  ``crop_variety`` is the
        un-collapsed crop, for a table keyed finer than the served label;
        ``crop_code`` is the survey's own crop code, for the same purpose.

        NOTHING AUTO-DISCOVERS A COUNTRY'S TABLE, and the result is never
        stored.  The intended call shape, once the loaders of GH #852 / #854
        exist, is explicit::

            harvest_kg(cp, shipped_factors=ethiopia.crop_conversion_factors(...))

        A ``shipped_factors='auto'`` registry is a live design question for
        @ligon; the options and the trade-off are written up in
        ``.coder/ledger/harvest-kg-shipped-factors.md``, section 6.

        ``region`` must be resolved by the CALLER onto *crop_production* (join
        ``cluster_features`` and rename its ``Region`` to ``region``); this
        function never re-enters ``sample()`` or ``cluster_features()``.  Note
        also that ``crop_production``'s crop level (``j`` or ``crop``) is the
        DECODED crop label, not the WB crop code -- a table read straight from
        ``Crop_CF_Wave4.dta`` carries ``74``, which matches no ``j``, and the
        ``shipped_matched: 0`` count is the only tell.  Decode in the loader.
        Malawi's IHS5 tables need one further step: their crop key is a
        VARIETY (``'MAIZE HYBRID'``, ``'RICE FAYA'``) and the served ``crop``
        is the aggregate Preferred Label, so the loader must collapse the
        varieties -- and refuse the keys whose varieties disagree
        (``malawi.crop_conversion_factors``).

        An AMBIGUOUS table (two rows sharing a join key) raises ``ValueError``
        naming the duplicates: de-duplicating is the loader's deliberate act,
        never an average taken here.

        This is NOT Malawi's shelled/unshelled ratio interpolation (EPAR's
        ``EPAR_UW_conversionfactors.do:381-390``): inferring one condition's
        factor from the other's is a later, separate layer with its own N
        threshold (LEARNINGS L9, GH #854).  This layer only looks a factor up.
    price_implied : bool, default False
        Serve the ``price_implied`` layer (GH #1559).  Needs
        ``Quantity_sold``, ``Value_sold``, ``u`` and ``Unit_sold``; without
        them the layer serves nothing and still reports.  Anything but a
        ``bool`` raises ``TypeError``.

    Returns
    -------
    pd.DataFrame
        Indexed like *crop_production*, with

        ``kg_per_unit``
            the resolved factor (NaN for ``none`` rows).  Deliberately NOT
            called ``KgFactor``: that name is reserved for the survey's own
            reported number, and this column is CONSTRUCTED.
        ``KgFactorSource``
            one of :data:`KG_FACTOR_LAYERS`.
        ``kg_survey``
            the factor ``Quantity_kg`` implies for that row, NaN where it has no
            usable total or no quantity to divide by.  ``groupby('u')`` on it is
            how to see that a wave's kilograms are a conversion and not a
            weighing (Niger 2021-22: exactly 2.5 per ``Tiya`` on 2,881 of 4,402).
        ``kg_survey_off_label``
            True where ``kg_survey`` is outside :data:`SURVEY_KG_LABEL_BAND` of the
            mass the unit's label states.  Report only: the row is served regardless.
        ``kg_label`` / ``kg_label_ratio`` / ``kg_used_off_label``
            GH #2128, report only: the mass the unit's own label states (a mass
            label only, read as ``kg_metric`` is but with no volume and no
            declaration; NaN for a volume, an unsized container or no unit),
            ``kg_per_unit`` over it, and True where that ratio is outside
            :data:`SURVEY_KG_LABEL_BAND`.  Rows ``survey_kg`` serves are left
            NaN and False here: ``kg_survey_off_label`` judges them.  A
            reported or shipped factor outside the band is refused before
            this column is read (``off_label``, GH #2216), except a report of
            exactly 1 below the band, which is served and named here.
        ``kg_reported`` / ``kg_shipped`` / ``kg_survey_median`` /
        ``kg_metric`` / ``kg_inferred``
            what each layer offered for that row, whether or not it won.
        ``kg_declared``
            what the DECLARED table (*unit_kg*) offered for the row, NaN where
            it declares nothing for that unit.  Already inside ``kg_metric``
            and ``kg_inferred`` with precedence; kept apart so the declaration
            can be audited on its own.
            ``kg_reported`` and ``kg_shipped`` are POST-screen, so a rejected
            value reads NaN here and ``kg_reported_rejected`` /
            ``kg_shipped_rejected`` is True; the raw value is untouched in the
            input frame's own ``KgFactor`` column (and in the caller's own
            factor table) -- which is what makes the disagreement auditable
            per unit (``groupby('u')`` on this frame).
        ``kg_shipped_source``
            the shipped table's own ``Source`` string for the row, where it
            has one -- Malawi's IHS5 ladder stamps a provenance string on
            every factor and it is worth carrying through.  MISSING wherever
            no usable shipped factor was found, including where the screen
            rejected it -- read it with ``pd.isna``, since pandas 3.0
            normalises both ``None`` and ``pd.NA`` to NaN in an object
            column.
        ``kg_reported_refused`` / ``kg_shipped_refused``
            the candidate the screen REFUSED, NaN wherever it refused nothing
            (GH #2138, ruling @ligon 2026-12-21, (b)).  Shown, never served:
            the row is served by the layers below exactly as before, and
            :data:`KG_FACTOR_MAX` is unchanged.  A candidate for the HARVEST
            unit ``u``: a sale's own unit (``Unit_sold``) never joins the
            shipped table, and its reported ``KgFactor_sold`` is screened by
            the sale resolver, which counts refusals in
            ``attrs['sold_quantity_conversion']['supplied_factor_rejected']``
            of :func:`median_price_valuation`.
        ``kg_reported_refused_reason`` / ``kg_shipped_refused_reason``
            the rule that refused it, one of :data:`KG_FACTOR_REFUSAL_REASONS`
            (the first that applies), missing elsewhere (read with ``notna()``).
            True exactly where ``kg_reported_rejected`` / ``kg_shipped_rejected``
            is.
        ``kg_shipped_refused_source``
            the shipped table's ``Source`` for the refused factor (Malawi's
            names the collection round), missing elsewhere.
        ``kg_price_implied``, ``kg_price_rung``, ``kg_price_n_unit``, ``kg_price_n_kg``, ``kg_price_unit_price``, ``kg_price_kg_price``
            only under ``price_implied=True``: the factor the price reference
            OFFERS each row (whether or not a higher layer won), the rung that
            produced it, the sales behind each median and the two medians;
            missing where it offers nothing.
        ``kg_price_refused_reason``
            only under ``price_implied=True``: why the rung refused the offer
            on a row no layer above served, one of
            :data:`PRICE_IMPLIED_REFUSAL_REASONS` (the first that applies);
            missing elsewhere.

        Seven tallies ride on ``.attrs`` (eight under ``price_implied=True``):

        ``kg_factor_sources``
            ``{layer: n_rows}`` over the INPUT rows.  The layers of
            :data:`KG_FACTOR_LAYERS` partition the frame and sum to
            ``len(crop_production)`` -- ``survey_kg`` and ``shipped`` included,
            and therefore present as ``0`` when there is no column or no table.
            Five further keys ride OUTSIDE that partition, since a row they
            count is still served by those layers: ``reported_implausible`` and
            ``shipped_implausible`` count rows whose offered factor the screen
            REJECTED, and ``shipped_matched`` counts rows the shipped table
            supplied a finite factor for at all -- a JOIN diagnostic taken
            before the sentinel, the screen and the rank, and the right number
            to check when a table looks like it did nothing.  ``declared``
            counts rows the *unit_kg* table offered a factor for, whether or
            not a higher layer won.  ``survey_kg_zero`` counts rows whose
            ``Quantity_kg`` is finite and not positive.  POOLED: on a
            cross-country
            :class:`~lsms_library.feature.Feature` frame these counts run over
            every country at once, so ``reported: 40000`` says nothing about
            WHICH country reported.  Read it as a total, never as coverage;
            the per-row frame answers the real question with one
            ``groupby('country')``.
        ``survey_kg_rows_by_wave``
            rows ``survey_kg`` serves, per wave, 0 included: ``{wave: n}``, or
            ``{country: {wave: n}}`` on a frame with a ``country`` level.
        ``survey_kg_off_label``
            the count behind ``kg_survey_off_label``: ``{'band', 'sized', 'low', 'high',
            'by_wave'}``.
        ``kg_used_off_label``
            the count behind the column of that name, the same record plus
            ``by_source``: the flagged rows by the layer that served them.
        ``kg_factor_declared_from``
            where the declared table came from: ``'attrs'`` (the frame's own
            ``unit_kg`` record), ``'argument'`` (*unit_kg* passed), or
            ``None`` -- no declaration reached this call, so ``declared`` is 0
            for want of a table rather than for want of a declared unit.
        ``kg_factor_refused``
            the count behind the refused columns (GH #2138):
            ``{'reported': record, 'shipped': record, 'max': KG_FACTOR_MAX}``,
            each record ``{'rows', 'rows_with_quantity', 'by_reason',
            'by_wave'}`` (:func:`_refused_record`).  ``rows`` equals
            ``reported_implausible`` / ``shipped_implausible``.
        ``kg_factor_catch_all``
            ``{'rows_matched', 'rows_refused', 'by_wave'}`` (issue 2457): the
            rows on a catch-all unit, and those a median or an inference would
            have weighed and that are now ``none``; ``by_wave`` gives both per
            wave and label.  Without a catch-all unit: zeros.
        ``kg_price_implied``
            only under ``price_implied=True`` (GH #1559):
            ``{'rows', 'rows_with_quantity', 'by_rung', 'by_wave', 'offered',
            'refused_catch_all', 'catch_all_by_unit', 'withheld_refused',
            'refused_above_max', 'above_max_by_unit',
            'refused_above_cart_max', 'above_cart_max_by_unit',
            'uncapped_served', 'uncapped_served_by_unit',
            'uncapped_above_max', 'uncapped_above_max_by_unit', 'max',
            'cart_max', 'uncapped', 'band', 'min_reports', 'min_baseline',
            'max_spread'}``.  ``rows`` equals the ``price_implied`` count;
            ``offered`` counts every row the reference offers a factor; the
            four refusals are disjoint, each counting rows no layer above
            served; ``uncapped_above_max`` counts the served cart and granary
            rows the flat cap would have refused; ``band`` is the screen's,
            recorded for the reader (a served row has no other weight to
            compare with).
        ``kg_factor_disagreement``
            For ``reported_vs_shipped``, ``reported_vs_survey_median`` and
            ``reported_vs_inferred``:
            ``{'both': n, 'disagree': k, 'share': k/n or None}``, where
            ``both`` counts rows for which BOTH layers produced a usable
            factor and ``disagree`` counts those differing from the
            *reported* factor by more than
            :data:`KG_FACTOR_DISAGREEMENT_TOLERANCE` in relative terms.
            ``survey_kg_vs_metric`` asks the same of the factor ``Quantity_kg``
            implies against what a metric unit's label or declared mass says:
            a low share is a conversion from the label, a high one a survey
            that believes its sack holds something else (GH #1436).  A row the
            label cannot speak to, a ``Tiya`` say, is in neither count.
            This is the audit hook: a large ``reported_vs_inferred`` share
            means the library's factor table and the instrument disagree
            about what a unit weighs, and the instrument is the one that was
            there.  ``reported_vs_shipped`` asks the same question of an
            externally shipped table, which is precisely the audit GH #852
            wants: does the World Bank's conversion table agree with what the
            enumerator wrote down?

    Notes
    -----
    Supplied country labels partition the inferred layer before estimating
    its unit mapping; an estimate cannot borrow another country's price or
    household keys. Country labels must be non-null. Country-less inference
    and the reported/shipped/survey/metric precedence are unchanged.

    Only the reported and survey-median layers are validity-filtered
    (finite, > 0).  The inferred layer is used exactly as
    :func:`_kg_factor_series` returns it, so that a frame with no
    ``KgFactor`` column reproduces the previous behaviour bit for bit rather
    than merely closely.  ``_get_kg_factors`` already refuses non-finite and
    non-positive values at every point where it can mint one, so the
    asymmetry is a guarantee about identity, not a hole.
    """
    df = crop_production
    inferred = _crop_inferred_kg_factors(df, volume_as_mass=volume_as_mass)
    inferred_arr = inferred.to_numpy(dtype='float64', na_value=np.nan)
    # Issue 2457: a catch-all unit takes no average.  Its own variable and NOT
    # part of ``sentinel`` below, which also blanks the declared and shipped
    # layers: those are published weights and stay.
    catch_all_rows = _unit_catch_all_mask(df)
    unguarded = inferred_arr
    inferred_arr = _without_catch_all_average(df, inferred_arr,
                                              volume_as_mass=volume_as_mass)

    # The READ half of `inferred`, separated out (GH #929).  `_kg_factor_series`
    # returns one number per unit whether the unit NAMED its own metric content
    # (`Quintal` is 100 kg by definition) or the price-ratio inference guessed
    # it, and the crop ladder counted both as `inferred` -- the food ladder has
    # had a `metric` layer since GH #850.  The asymmetry is not cosmetic: it
    # cost Ethiopia's shipped table its only EXTERNAL check.  That check is
    # "rows the WB table serves where the library has no independent opinion",
    # and it was expressed as `kg_shipped.notna() & kg_inferred.isna()`.  When
    # GH #838 seeded `quintal=100`, 13,924 quintal rows acquired an `inferred`
    # value that is the SAME DEFINITION the WB table quotes, so they left the
    # "no opinion" set and the check silently became the tautology its own
    # docstring disowns for `Kg`/`Gram` ("both sides are quoting the definition
    # of a kilogram ... a `j` mis-key would leave it at 1.0000 too").
    #
    # `_seeded_kg_factors` is KNOWN_METRIC plus the explicit-metric label
    # parser -- read, never inferred -- and `_get_kg_factors` gives those seeds
    # precedence over the inference, so wherever `metric` is present it holds
    # the value `inferred` already carried.  `metric` therefore sits directly
    # ABOVE `inferred` and below every layer that outranked it before, which
    # makes this a RELABELLING: `kg_per_unit` is unchanged on every row, and
    # `test_metric_layer_changes_no_kg_value` pins that.
    _mwork, _mpromoted = _with_u_in_index(df)
    _munits = _mwork.index.get_level_values('u').astype(str).str.lower()
    metric = _valid_factor(
        pd.Series(np.asarray(_munits)).map(
            _seeded_kg_factors(df, volume_as_mass=volume_as_mass)))
    metric = np.asarray(metric, dtype='float64')

    if 'KgFactor' in df.columns:
        reported, rejected = _screen_reported_factors(df, df['KgFactor'])
        # GH #2138: what the screen refused, and which rule refused it.
        reported_refused, reported_reason = _refused_factors(df, df['KgFactor'])
    else:
        reported = np.full(len(df), np.nan)
        rejected = np.zeros(len(df), dtype=bool)
        reported_refused = np.full(len(df), np.nan)
        reported_reason = np.full(len(df), None, dtype=object)

    sentinel = _unit_sentinel_mask(df)

    # GH #931: the country's DECLARED unit masses (`u_kg`), laid over the read
    # seeds with the precedence `_seeded_kg_factors(unit_kg=...)` gives them on
    # the food ladder -- a declaration outranks KNOWN_METRIC and the label
    # parser.  Per ROW rather than threaded through `_seeded_kg_factors`,
    # because a pooled `Feature` frame needs a different table for each
    # country's rows.  Laid over BOTH `metric` and `inferred_arr`, so the
    # invariant below (the seeds sit inside `inferred_arr` with precedence, and
    # `resolved` reads `inferred_arr`) still holds.  A row that recorded no
    # unit is not given one, as for the shipped layer.
    declared, declared_from = _declared_kg_factors(df, unit_kg)
    declared = np.where(sentinel, np.nan, declared)
    decl_ok = ~np.isnan(declared)
    metric = np.where(decl_ok, declared, metric)
    inferred_arr = np.where(decl_ok, declared, inferred_arr)

    if shipped_factors is None:
        shipped = np.full(len(df), np.nan)
        shipped_rejected = np.zeros(len(df), dtype=bool)
        shipped_source = np.full(len(df), pd.NA, dtype=object)
        shipped_matched = 0
        shipped_refused = np.full(len(df), np.nan)
        shipped_reason = np.full(len(df), None, dtype=object)
        shipped_refused_source = np.full(len(df), pd.NA, dtype=object)
    else:
        offered, shipped_source, shipped_matched = _shipped_factor_lookup(
            df, shipped_factors)
        # The missing-unit sentinel excludes this layer too, and BEFORE the
        # screen.  A shipped table is a kg-PER-UNIT table, so a row that
        # recorded no unit has nothing for it to be per; serving one would
        # fabricate a weight, which is the failure U_UNKNOWN exists to
        # prevent.  Excluding first keeps a sentinel row out of
        # `shipped_implausible`, which counts rows where the shipped layer
        # OFFERED an implausible factor -- not rows that would otherwise have
        # been served, since `reported` may outrank the offer anyway.
        offered = np.where(sentinel, np.nan, offered)
        shipped_source = np.where(sentinel, pd.NA, shipped_source)
        shipped, shipped_rejected = _screen_reported_factors(df, offered)
        # GH #2138: the refused offer keeps its table's Source (vintage,
        # variety), which `kg_shipped_source` blanks with the factor.
        shipped_refused, shipped_reason = _refused_factors(df, offered)
        shipped_refused_source = np.where(np.isnan(shipped_refused), pd.NA,
                                          shipped_source)
        shipped_source = np.where(np.isnan(shipped), pd.NA, shipped_source)

    if np.isnan(reported).all():
        # Nothing reported -> nothing to take a median of.  Skipping the
        # groupby is not just an optimisation: it keeps the no-KgFactor path
        # free of any pandas operation that could perturb the result.
        survey_median = np.full(len(df), np.nan)
    else:
        # A catch-all unit may cover different containers across households.
        # A row whose own report the screen refused (Mali 2017-18
        # and Burkina Faso 2014 ``Autre``, above KG_FACTOR_MAX) therefore ends
        # on ``none``: ruled "no weight for now" (maintainer, 2026-12-24, issue
        # 2457).  ``reported_refused`` holds the weights a later ruling on the
        # limit would serve; the counts are in both countries' CONTENTS.org.
        survey_median = _survey_median_factors(df, reported,
                                               min_reports=min_reports,
                                               sentinel=sentinel | catch_all_rows)
        if catch_all_rows.any():        # what the guard withholds, to count it
            pooled = _survey_median_factors(df, reported, min_reports=min_reports,
                                            sentinel=sentinel)
            unguarded = np.where(np.isnan(pooled), unguarded, pooled)

    rep_ok = ~np.isnan(reported)
    shp_ok = ~np.isnan(shipped)
    med_ok = ~np.isnan(survey_median)
    met_ok = ~np.isnan(metric)
    inf_ok = ~np.isnan(inferred_arr)

    # GH #1436: recorded or derived kilograms for this line.  From here on
    # the frame's other rows see nothing of them: `survey_median` above read
    # `reported` only, so an implied factor cannot fill a sibling row, and
    # `_kg_inference_frame`'s read of `Quantity_kg` needs an `Expenditure` that no
    # `crop_production` carries.
    survey_kg, from_survey, survey_zero = _survey_kg_totals(df)
    implied = _implied_kg_factors(df, survey_kg)
    off_label, off_label_record = _survey_kg_off_label(df, implied, metric)

    # `resolved` is deliberately NOT re-expressed over `metric`: the seeds are
    # already inside `inferred_arr` with precedence, so splitting the label
    # cannot move a number.  Written this way so the relabelling stays
    # provably value-preserving rather than approximately so.
    resolved = np.where(
        rep_ok, reported,
        np.where(shp_ok, shipped,
                 np.where(med_ok, survey_median, inferred_arr)))
    resolved = np.where(np.isnan(implied), resolved, implied)
    source = np.where(
        rep_ok, 'reported',
        np.where(shp_ok, 'shipped',
                 np.where(med_ok, 'survey_median',
                          np.where(met_ok, 'metric',
                                   np.where(inf_ok, 'inferred', 'none')))))
    source = np.where(from_survey, 'survey_kg', source)

    # GH #2767: a registered key says this harvest is impossible as recorded.
    # No layer may serve it, the opt-in price rung included.
    kg_withheld = _rows_keyed(df, KG_WITHHELD_KEYS)
    resolved = np.where(kg_withheld, np.nan, resolved)
    source = np.where(kg_withheld, 'none', source)

    # GH #1559 (ruling @ligon 2026-12-21): the opt-in, last-resort rung.  Off,
    # nothing below runs and the frame is the one it always was.
    if not isinstance(price_implied, bool):
        raise TypeError("price_implied must be True or False")
    price_columns = price_record = None
    if price_implied:
        offer = _price_implied_offer(df)
        if offer is None:
            offered = np.full(len(df), np.nan)
            price_columns = {c: np.full(len(df), np.nan)
                             for c in _PRICE_IMPLIED_COLUMNS}
            price_columns['kg_price_rung'] = np.full(len(df), None, dtype=object)
            price_columns['kg_price_refused_reason'] = np.full(len(df), None,
                                                               dtype=object)
        else:
            offered, price_columns = offer
        # Only a row every layer above left on `none`.  Refused, in this
        # order: a country's catch-all unit (Q1559-6, ruling 2026-12-21); a
        # row whose own reported or shipped weight a rule refused (GH #1559's
        # standing design point: never replace mass evidence, refused evidence
        # included); an offer above KG_FACTOR_MAX, except on a cart or a
        # granary (Q1559-1, building the 2026-12-13 unit-class ceiling for
        # this rung only; the harvest side keeps its flat 250 kg); on a cart,
        # an offer above PRICE_IMPLIED_CART_MAX_KG (ruling 2026-12-21).
        open_rows = (source == 'none') & ~kg_withheld
        refused_evidence = rejected | shipped_rejected
        has_offer = ~np.isnan(offered)
        catch_all_unit = catch_all_rows
        uncapped = _country_unit_mask(df, PRICE_IMPLIED_UNCAPPED_UNITS, 'none')
        cart = _country_unit_mask(df, PRICE_IMPLIED_CART_UNITS, 'none')
        too_heavy = (has_offer & (np.nan_to_num(offered) > KG_FACTOR_MAX)
                     & ~uncapped)
        too_heavy_cart = (has_offer & cart
                          & (np.nan_to_num(offered) > PRICE_IMPLIED_CART_MAX_KG))
        candidate = open_rows & has_offer
        catch_all = candidate & catch_all_unit
        withheld = candidate & ~catch_all_unit & refused_evidence
        refused_max = candidate & ~catch_all_unit & ~refused_evidence & too_heavy
        refused_cart = (candidate & ~catch_all_unit & ~refused_evidence
                        & too_heavy_cart)
        served = (candidate & ~catch_all & ~withheld & ~refused_max
                  & ~refused_cart)
        resolved = np.where(served, offered, resolved)
        source = np.where(served, 'price_implied', source)
        reason = np.full(len(df), None, dtype=object)
        reason[catch_all] = 'catch_all'
        reason[withheld] = 'refused_evidence'
        reason[refused_max] = 'above_max'
        reason[refused_cart] = 'above_cart_max'
        price_columns['kg_price_refused_reason'] = reason
        price_record = _price_implied_record(df, served, offered, withheld,
                                             refused_max,
                                             price_columns['kg_price_rung'],
                                             catch_all, uncapped, refused_cart)

    # GH #2128, REPORT ONLY: the factor a row is SERVED, whichever layer gave
    # it (`reported`, `survey_median`, ...), against the mass its unit's own
    # label states -- KNOWN_METRIC and the label parser, MASS labels only (a
    # volume states no mass) and no declaration.  Same band and record as
    # `kg_survey_off_label`, which judges the rows `survey_kg` serves; those
    # rows are left out here so no row is judged twice.  Uganda's `Gram`
    # beside a reported 100 kg per unit is 1e5: since GH #2216 the screen
    # above refuses such a report, so what is flagged here is a report of
    # exactly 1 below the band, or a median of them.  A flag, not a verdict.
    label = _stated_label_mass(df)
    used = np.where(from_survey, np.nan, _valid_factor(resolved))
    label_ratio = np.full(len(df), np.nan)
    judged = ~np.isnan(used) & ~np.isnan(label)
    label_ratio[judged] = used[judged] / label[judged]
    used_off_label, used_off_record = _survey_kg_off_label(df, used, label)
    used_off_record['by_source'] = {
        str(k): int(v) for k, v in
        pd.Series(source[used_off_label]).value_counts().sort_index().items()}

    out = pd.DataFrame(
        {'kg_per_unit': resolved,
         'KgFactorSource': source,
         'kg_survey': implied,
         'kg_survey_off_label': off_label,
         'kg_reported': reported,
         'kg_reported_rejected': rejected,
         'kg_shipped': shipped,
         'kg_shipped_rejected': shipped_rejected,
         'kg_shipped_source': shipped_source,
         'kg_metric': metric,
         'kg_declared': declared,
         'kg_survey_median': survey_median,
         'kg_inferred': inferred_arr,
         'kg_label': label,
         'kg_label_ratio': label_ratio,
         'kg_used_off_label': used_off_label,
         'kg_reported_refused': reported_refused,
         'kg_reported_refused_reason': reported_reason,
         'kg_shipped_refused': shipped_refused,
         'kg_shipped_refused_reason': shipped_reason,
         'kg_shipped_refused_source': shipped_refused_source},
        index=df.index)
    if price_columns is not None:
        for name in _PRICE_IMPLIED_COLUMNS:
            out[name] = price_columns[name]
        out.attrs[KG_PRICE_IMPLIED_ATTR] = price_record

    counts = {layer: int((source == layer).sum()) for layer in KG_FACTOR_LAYERS}
    # NOT layers, and deliberately not part of the partition: a rejected row
    # is still SERVED by one of the five (usually `none` or `inferred`), so
    # counting it there as well would double-count it.  The five layers sum
    # to len(df); these two ride alongside as screen counts, and both are
    # present on every call -- `shipped_implausible` is 0 when no table was
    # passed, exactly as `reported_implausible` is 0 without a KgFactor
    # column.
    counts['reported_implausible'] = int(rejected.sum())
    counts['shipped_implausible'] = int(shipped_rejected.sum())
    # A JOIN diagnostic, taken BEFORE the sentinel, the screen and the rank --
    # so it answers "did my table key correctly?", which none of the other
    # counts can.  `shipped` is post-rank and reads 0 for a perfectly-keyed
    # table whose rows `reported` happens to win; `shipped_implausible` reads
    # 0 for a table that matched nothing at all.  Only this one separates a
    # mis-keyed table from a table that was simply outranked.
    counts['shipped_matched'] = shipped_matched
    # GH #931.  Outside the partition, like `shipped_matched`: a declared row is
    # still SERVED by one of the five (`metric` unless a higher layer won).
    counts['declared'] = int(decl_ok.sum())
    # GH #1436.  Outside too: such a row falls through to the layers below.
    counts['survey_kg_zero'] = int(survey_zero.sum())
    out.attrs['kg_factor_sources'] = counts
    # GH #1436: `survey_kg` is one string across waves that differ, and the counts
    # above are pooled.
    out.attrs[SURVEY_KG_BY_WAVE_ATTR] = _survey_kg_rows_by_wave(df, from_survey)
    out.attrs[SURVEY_KG_OFF_LABEL_ATTR] = off_label_record
    out.attrs[KG_USED_OFF_LABEL_ATTR] = used_off_record
    out.attrs[KG_CATCH_ALL_ATTR] = _catch_all_record(
        df, catch_all_rows,
        catch_all_rows & (source == 'none') & ~np.isnan(unguarded), nest=True)
    # Kept OUT of the counts so every value there stays an int.  It is what
    # tells "this country declares nothing for these units" ('attrs', with
    # `declared` 0) apart from "no declaration reached this call" (None) --
    # e.g. a frame whose attrs a merge discarded.
    out.attrs['kg_factor_declared_from'] = declared_from
    # GH #2138: the refused candidates, counted per source (harvest unit only).
    out.attrs[KG_FACTOR_REFUSED_ATTR] = {
        'reported': _refused_record(df, reported_reason),
        'shipped': _refused_record(df, shipped_reason),
        'max': KG_FACTOR_MAX,
    }
    if kg_withheld.any():
        out.attrs[KG_FACTOR_WITHHELD_ATTR] = {
            'rows': int(kg_withheld.sum()),
            'by_wave': _survey_kg_rows_by_wave(df, kg_withheld)}
    # A row with no unit recorded is excluded from the audit as well: there
    # is nothing for its reported factor to be compared against, since no
    # per-unit factor -- inferred or median -- can exist for a non-unit.
    audited = np.where(sentinel, np.nan, reported)
    out.attrs['kg_factor_disagreement'] = {
        'reported_vs_shipped': _disagreement(audited, shipped),
        'reported_vs_survey_median': _disagreement(audited, survey_median),
        'reported_vs_inferred': _disagreement(audited, inferred_arr),
        'survey_kg_vs_metric': _disagreement(implied, metric),
        'tolerance': KG_FACTOR_DISAGREEMENT_TOLERANCE,
    }
    return out


def _disagreement(reference, other,
                  tolerance=KG_FACTOR_DISAGREEMENT_TOLERANCE):
    """How often two layers that BOTH have a factor for a row disagree.

    ``both`` is the denominator -- rows where both layers produced a usable
    (finite, > 0) factor; a row only one layer can serve says nothing about
    agreement.  The gap is relative to *reference* (the reported factor),
    because the question being asked is "how wrong is the library's number
    where the survey told us the answer", not the symmetric one.
    """
    ref = _valid_factor(reference)
    oth = _valid_factor(other)
    both = ~np.isnan(ref) & ~np.isnan(oth)
    n = int(both.sum())
    if not n:
        return {'both': 0, 'disagree': 0, 'share': None}
    gap = np.abs(oth[both] - ref[both]) / ref[both]
    k = int((gap > tolerance).sum())
    return {'both': n, 'disagree': k, 'share': k / n}


def harvest_kg(crop_production, *, volume_as_mass=True, carry_native=False,
               min_reports=SURVEY_MEDIAN_MIN_REPORTS, shipped_factors=None,
               unit_kg=None, price_implied=False):
    """Total harvested kilograms per (t, i, plot_id, j) from ``crop_production``.

    MECHANICAL reduction (GAP 1 → WB ``Plotcrop``/``Plot`` ``harvest_kg``).
    For each reported harvest row, convert the native-unit ``Quantity`` to
    kilograms, then sum within each plot-crop.

    A finite, positive ``Quantity_kg`` supplies the whole line's mass, even
    if the unit or quantity is missing (**survey_kg**, GH #1436). It can
    come from the survey or from a registered conversion. Inspect the
    input row's ``Derivation`` before treating the total as a measurement.

    For other rows, :func:`harvest_kg_factors` tries the reported
    ``KgFactor``, a caller-supplied *shipped_factors* lookup, then a median
    of valid reports for the same unit and condition in the same country
    and wave. Mali 2017-18 also separates seasonal and perennial harvests.
    A thin group or ``unknown_condition`` uses the unit alone.
    Each median requires at least ``min_reports`` reports. The remaining
    layers use metric units and inferred factors. By default, a row
    with no usable total or factor contributes nothing.

    ``result.attrs['kg_factor_sources']`` counts the rows served by each
    layer. :func:`harvest_kg_factors` identifies the layer for each row
    and compares reported and inferred factors.

    Parameters
    ----------
    crop_production : pd.DataFrame
        The ``crop_production`` item feature, indexed by
        ``(t, i, plot_id, j, u, season)`` (``v`` may also be present — it is
        ignored for the reduction and dropped from the output grain) with a
        reported ``Quantity`` column in native unit ``u``.  The crop level may
        be spelled ``j`` or ``crop`` (:func:`_resolve_crop_level`), and the plot
        level ``plot_id`` or ``plot`` (:func:`_resolve_plot_level`).
    volume_as_mass : bool, default True
        Forwarded to :func:`_get_kg_factors`; treat ``1 litre = 1 kg`` for
        fluid units (juice/beer harvest rows) when True.
    min_reports : int, default :data:`SURVEY_MEDIAN_MIN_REPORTS`
        How many rows of a ``(u, condition)`` or unit-only group must report
        a ``KgFactor`` before their median is used to fill that group's
        unreported rows.  Inert on a frame with no ``KgFactor`` column.
    shipped_factors : pd.DataFrame, optional
        An externally shipped kg-per-unit table, forwarded verbatim to
        :func:`harvest_kg_factors` -- see there for its shape, the join keys,
        the ambiguity refusal, and why nothing auto-discovers it.  Omitted
        (the default), this whole layer is inert: every ``Harvest_kg`` value
        is bit for bit what it was before the layer existed.  (The counts dict
        gains three zero-valued keys and :func:`harvest_kg_factors` gains
        three columns -- forced by the partition invariant, and no number
        moves.)  Example::

            harvest_kg(
                cp,
                shipped_factors=ethiopia.crop_conversion_factors(...))
    unit_kg : mapping, optional
        The country's DECLARED unit masses, forwarded to
        :func:`harvest_kg_factors` (GH #931).  Left ``None`` it is read from
        ``crop_production.attrs['unit_kg']``, which ``Country`` and
        ``Feature`` frames carry; pass ``{}`` to declare nothing.
    carry_native : bool, default False
        When False (default, matching the WB construct), rows whose ``u``
        has no known kg factor contribute NOTHING to the sum — ``Harvest_kg``
        reflects only the convertible quantity, and a plot-crop with no
        convertible rows is absent from the result.  When True, those rows
        are carried at their native ``Quantity``, a withheld harvest's
        (GH #2767) included (a deliberate over-count
        used only for sensitivity analysis); the default False is the
        parity-faithful choice.  ``attrs['unknown_plot_excluded']['kg']`` follows
        the column, so under True it holds native quantities too (Uganda 380 rows
        and 74,397.95 against 304 and 70,277.25).
    price_implied : bool, default False
        Forwarded to :func:`harvest_kg_factors`: serve the opt-in
        ``price_implied`` layer (GH #1559).  Its record rides on
        ``attrs['kg_price_implied']`` when on.

    Returns
    -------
    pd.DataFrame
        One ``Harvest_kg`` column indexed by ``(t, i, plot_id, j)`` (whichever
        of those levels are present), summed over native units, ``condition``
        and season.  The output levels are always spelled ``plot_id`` and ``j``,
        so a ``Country`` frame whose crop level is ``crop`` and a ``Feature``
        frame of the same country give the same rows (GH #1460). Supplied
        ``country`` labels are retained as the first grouping/index level,
        including one labeled country and empty results (GH #1475).

        ``plot_id == 'unknown_plot'`` rows are left out, per the canonical
        CONSUMER RULE, and reported in
        ``result.attrs['unknown_plot_excluded']`` as ``{'rows', 'rows_with_kg',
        'kg'}`` (GH #1460): Uganda 403 rows, 304 with kg, 70,277.25 kg; Malawi 41,
        17, 2,740 kg.  So this is NOT a complete household or crop total where
        that record is non-zero; add it back for one.  Their factors are still
        estimated from, so no other row's kilograms move.

        ``result.attrs['kg_factor_sources']`` is ``{layer: n_rows}`` over the
        INPUT rows and sums to ``len(crop_production)``.  It counts rows by
        the layer that gave them a FACTOR, not by whether they contributed:
        a ``reported`` row whose ``Quantity`` is 0 or NaN is counted
        ``reported`` and still drops out of the sum below.
        ``result.attrs['kg_factor_disagreement']`` carries the layer-pair
        audit described in :func:`harvest_kg_factors`, and
        ``result.attrs['kg_factor_declared_from']`` where the declared
        ``u_kg`` table came from (GH #931).

        ``result.attrs['survey_kg_rows_by_wave']`` counts rows served from
        ``Quantity_kg`` by wave, including zeros for waves with no usable
        totals. It counts recorded and derived totals together. Where
        present, ``result.attrs['derivations']`` describes the input frame's
        registered estimates, including ``survey-kg-estimate`` in Niger
        and Mali 2021-22. ``result.attrs['survey_kg_off_label']`` counts
        totals outside :data:`SURVEY_KG_LABEL_BAND` of their unit's label.
        They still contribute. :func:`harvest_kg_factors` names the rows.

        ``result.attrs['kg_used_off_label']`` does the same for the other rows
        (GH #2128): those whose factor is outside that band of the mass their
        unit's label states, with ``by_source`` naming the layer that gave the
        factor.  It counts INPUT rows, ``unknown_plot`` ones included, and
        removes none.  :func:`yield_kg` carries it too.

    Notes
    -----
    **A sum across ``condition`` mixes states.**  ``data_info.yml`` says
    quantities in different states are not commensurable, and this reduction
    still sums them.  Uganda has 13,728 of 88,950 plot-crops with kilograms in
    two or more recorded states, 5.32M of their 41.9M kg, Malawi 8 plot-crops
    (3,725 kg) and Niger 53 (26,469 kg, 2021-22, 1 and 400 kg before its survey
    kilograms were read, GH #1436); Benin, Burkina Faso, Cote d'Ivoire,
    Mali, Senegal and Togo serve a state too, with no plot-crop's kilograms in two
    (measured 2026-11-04, GH #1460, #1436).
    Read such a row as mass as harvested, not as a dry weight.
    :func:`harvest_kg_factors` gives the row-level factors for a caller who keeps
    the states apart.

    Divergence from WB: the WB Uganda code applies survey-provided
    conversion tables that cover bespoke local containers ("Sack (100 kgs)",
    "Basket (Unspecified)", regional "Heap"/"Bunch" sizes).  Our shared
    factor map only resolves units that *name* their metric content (e.g.
    "Basket (10 kg)", "Nice cup (60g)") plus the hand-coded metric tokens,
    so on Uganda it converts ~21% of crop rows *through that layer alone*
    (28 147 of 133 683, measured 2026-09-09). Check the other layers before
    comparing totals. Unconverted containers can leave a harvest incomplete,
    and different container weights can move the estimate in either direction.

    Closing that gap is a per-country job in four forms, none of them a
    change to this transform: extend the country's ``u``-table
    (``harvest_units``); declare a unit whose mass is FIXED -- a standard
    container, or a regional unit like the quintal -- in the country's
    ``u_kg`` table, which this ladder reads since GH #931; wire the
    instrument's own conversion factor into the optional ``KgFactor``
    column, which the ``reported`` and ``survey_median`` layers above then
    consume; or -- where the survey ships a conversion TABLE rather than a
    per-row factor -- load that table and pass it as *shipped_factors*.  The
    last is the one Ethiopia and Malawi need (GH #852, #854): their tables
    are keyed on crop x unit x region, so they can never be a per-row column
    or a ``u_kg`` row, and the de-duplication and region resolution they
    require are decisions that belong at the call site rather than baked
    into a parquet.  Wiring ``KgFactor`` reaches rows no unit table can --
    Uganda's 2018-19 season-A harvest side ships a
    100%-populated ``a5aq6d`` conversion factor and NO harvest-unit code at
    all, so its 7 153 rows sit at ``u='Unknown'`` and no unit table can ever
    convert them.

    The ``survey_median`` layer REFUSES the missing-unit sentinel, on both
    sides.  ``u='Unknown'`` (:data:`U_UNKNOWN`) is the absence of a unit, not
    a unit, so a "group" of such rows pools containers of unrelated sizes: a
    median over them is a number about nothing, and filling other such rows
    with it would fabricate weights. A row with no unit recorded can
    still use a line total in ``Quantity_kg`` or its own reported
    ``KgFactor``, as in Uganda's 2018-19 season A.
    """
    df = _country_index_for_transform(crop_production.copy(), 'crop_production')
    if 'Quantity' not in df.columns:
        raise ValueError("crop_production must have a 'Quantity' column")

    qty = pd.to_numeric(df['Quantity'], errors='coerce')
    factors = harvest_kg_factors(df, volume_as_mass=volume_as_mass,
                                 min_reports=min_reports,
                                 shipped_factors=shipped_factors,
                                 unit_kg=unit_kg, price_implied=price_implied)
    kg_per_unit = factors['kg_per_unit']
    kg = qty * kg_per_unit
    # GH #1436: use the line total directly so a missing or zero native
    # quantity cannot erase a usable mass.
    survey = factors['KgFactorSource'].to_numpy() == 'survey_kg'
    if survey.any():
        kg = kg.where(~survey, _as_float(df['Quantity_kg']))
    if carry_native:
        kg = kg.where(kg.notna(), qty)

    out = pd.DataFrame({'Harvest_kg': kg})
    plot_level = _resolve_plot_level(out.index.names)
    # GH #1460: `unknown_plot` is not a plot, so it has no place in a per-plot
    # quantity.  Two such rows of one household would sum into one "plot".
    unknown = (out.index.get_level_values(plot_level).astype('object')
               == _PLOT_UNKNOWN if plot_level is not None
               else np.zeros(len(out), dtype=bool))
    unknown = np.asarray(unknown, dtype=bool)
    unknown_kg = out.loc[unknown, 'Harvest_kg']
    unknown_kg = unknown_kg[unknown_kg.notna() & (unknown_kg != 0)]
    out = out[~unknown]
    out = out.replace(0, np.nan).dropna()
    crop_level = _resolve_crop_level(out.index.names)
    group_by = [n for n in ['t', 'i', plot_level, crop_level]
                if n is not None and n in out.index.names]
    if group_by and 'country' in out.index.names:
        group_by.insert(0, 'country')
    res = out.groupby(group_by).sum()
    # Normalise the plot and crop level names to the canonical 'plot_id' and
    # 'j' so downstream (yield_kg) and cross-country callers see one schema
    # regardless of source naming.
    res = _canonicalise_plot_level(res, plot_level)
    res = _canonicalise_crop_level(res, crop_level)
    # ``groupby`` drops ``attrs``, so the tallies are re-stashed here -- the
    # same idiom ``food_prices`` uses for ``price_rows_dropped``.
    res.attrs['kg_factor_sources'] = factors.attrs['kg_factor_sources']
    res.attrs['kg_factor_disagreement'] = factors.attrs[
        'kg_factor_disagreement']
    res.attrs['kg_factor_declared_from'] = factors.attrs[
        'kg_factor_declared_from']
    res.attrs[SURVEY_KG_BY_WAVE_ATTR] = factors.attrs[SURVEY_KG_BY_WAVE_ATTR]
    res.attrs[SURVEY_KG_OFF_LABEL_ATTR] = factors.attrs[SURVEY_KG_OFF_LABEL_ATTR]
    res.attrs[KG_USED_OFF_LABEL_ATTR] = factors.attrs[KG_USED_OFF_LABEL_ATTR]
    res.attrs[KG_CATCH_ALL_ATTR] = factors.attrs[KG_CATCH_ALL_ATTR]
    for name in (KG_PRICE_IMPLIED_ATTR, KG_FACTOR_WITHHELD_ATTR):
        if name in factors.attrs:
            res.attrs[name] = factors.attrs[name]
    if 'derivations' in crop_production.attrs:
        res.attrs['derivations'] = crop_production.attrs['derivations']
    res.attrs['unknown_plot_excluded'] = {
        'rows': int(unknown.sum()),
        'rows_with_kg': int(len(unknown_kg)),
        'kg': float(unknown_kg.sum()),
    }
    return res


def _parcel_from_crop_plot(plot, i, *, country=None):
    """Extract the parcel token from a ``crop_production`` plot id.

    Uganda's ``crop_production.plot_id`` is ``{hhid}-{parcel}-{plot}`` (e.g.
    ``'1021000108-1-2'``).  Strip the leading ``{hhid}-`` and return the
    first remaining ``-``-delimited token (the parcel).
    Uganda's household-only panel walk can change ``i`` while the composite
    plot id retains its native household.  For an explicitly Uganda-marked
    Country operand, invert that native constructor from the right when its
    parcel and plot suffixes are nonempty ASCII-decimal tokens.  Otherwise
    return an unrecognized plot id unchanged.
    """
    s = str(plot)
    prefix = f"{i}-"
    if s.startswith(prefix):
        return s[len(prefix):].split('-', 1)[0]
    if country == 'Uganda':
        parts = s.rsplit('-', 2)
        if (len(parts) == 3 and parts[0]
                and all(token.isascii() and token.isdecimal()
                        for token in parts[1:])):
            return parts[1]
    return s


def _parcel_from_feature_plot(plot_id):
    """Extract the parcel token from a ``plot_features`` plot id.

    Uganda's ``plot_features.plot_id`` is ``{parcel}_{suffix}`` (e.g.
    ``'1_A'`` / ``'2_B'`` where the suffix flags AGSEC2A-owned vs
    AGSEC2B-rented).  Return the part before the first ``_``.  No-op when
    there is no ``_`` (other vocabularies).
    """
    return str(plot_id).split('_', 1)[0]


#: Held off the route below, so they keep today's empty result and warning: their
#: ``s16aq47`` mixes hectares and square metres (GH #1531).  This goes beyond the
#: ruling and is with @ligon.  Emptying this set is the whole of reversing it.
_YIELD_LAND_ROUTE_HELD = frozenset({'Benin', 'Guinea-Bissau', 'Togo'})

#: Countries whose ``crop_production`` and ``plot_features`` already share a
#: complete land key, so ``yield_kg(on='parcel')`` joins it literally rather than
#: cutting the area side at its first ``_``.  Ethiopia is
#: ``holder_parcel_field``, Malawi ``garden_plot`` in its later waves, and the
#: EHCVM countries ``field_parcel``.  The route GH #1110 gave ``fertilizer_rate``,
#: extended to ``yield_kg`` and to the EHCVM countries (GH #1460, @ligon
#: 2026-11-04), less :data:`_YIELD_LAND_ROUTE_HELD`.
_YIELD_LITERAL_LAND_COUNTRIES = frozenset({
    'Ethiopia', 'Malawi',
    'Benin', 'Burkina_Faso', 'CotedIvoire', 'Guinea-Bissau', 'Mali', 'Niger',
    'Senegal', 'Togo',
}) - _YIELD_LAND_ROUTE_HELD


def _waves_joining_nothing(harvest, area, merged, crop_production, plot_features):
    """The ``(country, t)`` cells with rows on both sides and none joined.

    Use retained country directly: local ``(t, i)`` can name households in
    several countries. Country-less operands keep their existing scalar label.
    """
    if 't' not in harvest.columns:
        return []
    if all('country' in frame.columns for frame in (harvest, area, merged)):
        def cells(frame):
            return set(frame[['country', 't']].drop_duplicates().itertuples(
                index=False, name=None))
    else:
        one = _one_country(crop_production)
        one = one if isinstance(one, str) else None

        def cells(frame):
            return {(one, t) for t in frame['t'].dropna().unique()}
    return sorted((cells(harvest) & cells(area)) - cells(merged), key=str)


def _one_country(frame):
    """The one country *frame* is, from its labels, else from ``attrs``.

    ``None`` where it holds several, or does not say.  A label outranks a scalar
    attr, which can be stale on pooled rows (GH #1160).
    """
    if 'country' in (frame.index.names or []):
        labels = frame.index.get_level_values('country').unique()
    elif 'country' in frame.columns:
        labels = frame['country'].unique()
    else:
        return frame.attrs.get('country')
    return labels[0] if len(labels) == 1 else None


def pp_ph_area_t(country):
    """``{post-planting t: post-harvest t}`` for a ``Country``, or a folder map.

    For :func:`yield_kg`'s *area_t*, in a country whose one wave folder holds a
    post-planting and a post-harvest round.  Nigeria records the harvest at post
    harvest and measures plots at post planting; its W1-W4 post-harvest rounds
    also serve plot areas of their own (GH #587, #1899).  Those are rounds
    *area_t* moves onto, so the whole frame is refused: pass its post-planting
    rows, or its post-harvest ones::

        c = ll.Country('Nigeria')
        cp, pf = c.crop_production(), c.plot_features()
        pairs = pp_ph_area_t(c)
        t = pf.index.get_level_values('t')

        # The default: post-planting area moved onto the harvest round, W1-W5.
        moved = yield_kg(cp, pf[t.isin(pairs)], area_t=pairs)

        # An alternative for W1-W4 only: their own post-harvest area.
        ph = ['2011Q1', '2013Q1', '2016Q1', '2019Q1']
        direct = yield_kg(cp, pf[t.isin(ph)])

    Only ``moved`` serves W5 (2024Q1) and the W4 plots not measured afresh at
    post harvest, so it is the default for every wave, W1-W4 included (GH
    #1701, ruled 2026-12-01): one area route keeps the five waves comparable.
    ``direct`` stays available for W1-W4 as an alternative, not the default.
    W1-W3 serve every post-harvest plot record. W4 (2019Q1) keeps the
    1,066 plots measured by GPS at that visit (GH #1899). Of those, 1,065
    supply an area. The 4.62 m² reading falls below the GPS threshold
    (GH #1518). W4 never uses the earlier visit's preloads. W5 has no
    post-harvest area. Do not sum areas from the two visits.

    The earlier ``t`` of a folder is the planting round.  A folder holding one
    round has nothing to pair.  One holding more than two is not this design
    (Tanzania's ``2008-15/``), and is refused rather than guessed at.

    *country* may also be a ``{t: folder}`` mapping, including a ``Country``'s
    directly accessed ``wave_folder_map``.
    """
    if hasattr(country, 'waves'):
        country.waves                     # support country-like lazy map providers
        wave_folder_map = country.wave_folder_map
    else:
        wave_folder_map = country
    folders = {}
    for t, folder in wave_folder_map.items():
        folders.setdefault(folder, []).append(t)
    pairs = {}
    for folder, rounds in folders.items():
        if len(rounds) > 2:
            raise ValueError(
                f"wave folder {folder!r} holds {len(rounds)} rounds "
                f"({sorted(rounds)}), which is not a post-planting / post-harvest "
                "pair")
        if len(rounds) == 2:
            planting, harvest = sorted(rounds)
            pairs[planting] = harvest
    return pairs


def _area_on_harvest_rounds(pf, area_t):
    """Move a reset-index ``plot_features``'s ``t`` onto the harvest round's.

    Refused where a target round is already served, or named twice: its plots
    would be counted twice, summing two rounds' areas for one plot.
    """
    if 't' not in pf.columns:
        raise ValueError("yield_kg area_t= needs a 't' level on plot_features")
    targets = [str(t) for t in area_t.values()]
    repeated = sorted({t for t in targets if targets.count(t) > 1})
    if repeated:
        raise ValueError(
            f"yield_kg area_t= maps more than one round onto {repeated}, which "
            "would sum their areas for one plot")
    held = {str(t) for t in pf['t'].dropna().unique()}
    clash = sorted(held & {str(t) for t in area_t.values()})
    if clash:
        raise ValueError(
            f"yield_kg area_t= maps onto {clash}, which plot_features already "
            "serves")
    moved = pf['t'].astype(object).map(lambda t: area_t.get(t, t))
    return pf.assign(t=moved.astype(pf['t'].dtype))


def _has_niger_group_one_plots(crops, countries):
    """Identify the supplied 16C rows exposed to uncertain plot links (#2592)."""
    # The optional screen also supplies FieldworkGroup. Attaching that
    # block can repeat a column name. Read all copies by position, keeping
    # the usual level-before-column convention, and require row agreement.
    def levels(name):
        return [crops.index.get_level_values(i)
                for i, key in enumerate(crops.index.names)
                if isinstance(key, str) and key == name]

    groups = levels('FieldworkGroup')
    if not groups:
        groups = [crops.iloc[:, i] for i, key in enumerate(crops.columns)
                  if isinstance(key, str) and key == 'FieldworkGroup']
    if not groups:
        return False

    def group_one(value):
        if isinstance(value, str):
            return bool(re.fullmatch(r'1(?:\.0+)?', value.strip()))
        return (isinstance(value, (int, float, np.integer, np.floating))
                and not isinstance(value, (bool, np.timedelta64)) and value == 1)

    # harvest_kg canonicalizes the plot alias. Inspect the original crop
    # index here, even if an unrelated column has the canonical spelling.
    plot_key = _resolve_plot_level(crops.index.names)
    waves = _level_or_column(crops, 't')
    if plot_key is None or waves is None:
        return False
    plots = crops.index.get_level_values(plot_key)
    # Combine positionally. A pooled frame can have repeated land keys
    # and a stale scalar country attribute.
    exposed = pd.Index(waves).isin(['2021-22'])
    exposed &= plots.notna() & ~plots.isin([_PLOT_FARM_LEVEL, _PLOT_UNKNOWN])
    exposed &= np.fromiter((not isinstance(x, str) or bool(x.strip()) for x in plots),
                           dtype=bool, count=len(crops))
    for group in groups:
        exposed &= np.fromiter(map(group_one, group), dtype=bool, count=len(crops))
    if not exposed.any():
        return False
    if countries is not None:
        return (exposed & pd.Index(countries).isin(['Niger'])).any()
    country = _one_country(crops)
    if isinstance(country, str):
        return country == 'Niger'
    if not pd.api.types.is_scalar(country) or not pd.isna(country):
        return False
    # Direct Wave rows carry the source coordinate from _crop_row_observations.
    # It identifies this survey for the warning alone. Assigning a country
    # to the raw Wave would authorize land joins and unit conversions.
    sources = levels('production_obs')
    if not sources:
        return False
    coordinate = re.compile(r'row:dvc:s16c_me_ner2021\.dta:[0-9a-f]{64}:(?:0|[1-9][0-9]*)')
    return any(isinstance(first, str) and coordinate.fullmatch(first)
               and all(isinstance(other, str) and first == other for other in rest)
               for first, *rest in zip(*(source[exposed] for source in sources)))


def yield_kg(crop_production, plot_features, *, area_col='Area',
             volume_as_mass=True, on='parcel',
             min_reports=SURVEY_MEDIAN_MIN_REPORTS, shipped_factors=None,
             unit_kg=None, area_t=None, price_implied=False):
    """Harvested kilograms per unit plot area (WB ``yield_kg``).

    MECHANICAL reduction (GAP 1).  Sums :func:`harvest_kg` and plot area to a
    common land grain, then divides.  Matches the WB ``yield_kg`` (harvest
    summed across crops on a plot/parcel ÷ that land unit's GPS area).

    Parameters
    ----------
    crop_production : pd.DataFrame
        ``crop_production`` item feature (see :func:`harvest_kg`).
    plot_features : pd.DataFrame
        ``plot_features`` item feature carrying a plot area column
        (default ``'Area'``).  Indexed by ``(t, i, plot_id, ...)``.
    area_col : str, default 'Area'
        Name of the area column in ``plot_features``.
    volume_as_mass : bool, default True
        Forwarded to :func:`harvest_kg`.
    min_reports : int, default :data:`SURVEY_MEDIAN_MIN_REPORTS`
        Forwarded to :func:`harvest_kg`.
    shipped_factors : pd.DataFrame, optional
        Forwarded to :func:`harvest_kg` -- an externally shipped
        kg-per-unit table (see :func:`harvest_kg_factors`).  **Without it a
        caller asking for yields gets no ``shipped`` layer**, because
        ``yield_kg`` calls ``harvest_kg`` internally; that gap was the one
        concrete cost of the explicit-loader design and this kwarg closes
        it (`.coder/ledger/harvest-kg-shipped-factors.md` section 6 Q1/Q3)::

            yield_kg(cp, pf, shipped_factors=ethiopia.crop_conversion_factors())
    unit_kg : mapping, optional
        Forwarded to :func:`harvest_kg` (GH #931).  Unlike *shipped_factors*
        it needs no passing: left ``None`` it is read from
        ``crop_production.attrs['unit_kg']``.
    area_t : mapping, optional
        ``{plot_features t: crop_production t}``, for a survey that measures
        plots in one round and records the harvest in another (Nigeria, which
        otherwise shares no wave and returns nothing; see :func:`pp_ph_area_t`).
        A ``t`` it does not name stays as it is.  Refused where a target round
        is already on ``plot_features`` or is named twice, either of which would
        sum two rounds' areas.  The output carries the harvest round.
    price_implied : bool, default False
        Forwarded to :func:`harvest_kg` (GH #1559); its record is carried on
        ``attrs['kg_price_implied']`` when on.
    on : {'parcel', 'plot'}, default 'parcel'
        Land grain to join on.

        - ``'parcel'`` (default): reconcile the two plot vocabularies to
          their common *parcel* key — ``crop_production.plot_id`` is
          ``{hhid}-{parcel}-{plot}`` while ``plot_features.plot_id`` is
          ``{parcel}_{suffix}``, and both encode the same parcel.  Harvest
          is summed over the parcel's crops and plots, area over the
          parcel's land sub-units (the AGSEC2A/2B split), and divided.  This
          is the WB-faithful grain (their ``plot_id_merge`` = ``hhid-parcel``).
          Uganda's native household prefix can differ from the panel-walked
          ``i``; the existing ``attrs['country']='Uganda'`` enables its native
          constructor inverse for Country operands.  Coverage also requires
          convertible harvest and a matching positive area; neither missing
          nor nonpositive area is filled.  **That decoding is Uganda's.**
          Ethiopia, Malawi and the EHCVM countries already share a complete
          field/plot key on both features (:data:`_YIELD_LITERAL_LAND_COUNTRIES`,
          which leaves out those :data:`_YIELD_LAND_ROUTE_HELD`), so here this mode joins that key whole and each plot keeps its own
          area, as ``'plot'`` does.  It does not aggregate to a holder, garden or
          field, and the output level stays named ``parcel``.  Labels naming one
          country on both frames select this, or else matching
          ``attrs['country']``. Pooled operands dispatch the existing route
          by each row's country, including Uganda's native constructor inverse;
          scalar attrs cannot override those labels. Missing metadata retains
          the former fallback. A country-wave with rows on both sides that
          joins none warns ``PlotGrainMismatchWarning``.
        - ``'plot'``: join on the literal ``plot`` value verbatim.  Use only
          where the two features already share a plot vocabulary; on Uganda
          the literal ids never match and the result is empty.

    Returns
    -------
    pd.DataFrame
        One ``Yield_kg`` column indexed by ``(t, i, parcel)`` (or
        ``(t, i, plot_id)`` for ``on='plot'``) — kilograms per unit of *area_col*.
        Supplied country labels prepend ``country`` to these levels; both
        operands must carry non-null country labels or both must omit them.
        ``Area`` is canonically hectares, so that is kg/ha.  Do not read the unit
        off ``plot_features.AreaUnit``, which describes the source unit.
        For example, Malawi labels GPS readings as ``acres`` and estimates
        according to their recorded or assumed unit.  ``attrs`` carries
        ``survey_kg_rows_by_wave``, ``survey_kg_off_label``, ``kg_used_off_label``
        and ``derivations`` from :func:`harvest_kg`: what the kilograms are, which
        no ``Yield_kg`` value can say (GH #1436).  The counts cover every harvest row
        passed in, including rows with no matching area, which have no yield.

    Notes
    -----
    :func:`harvest_kg` uses each finite, positive ``Quantity_kg`` first
    (``survey_kg``, GH #1436). This includes recorded and derived totals.
    Check ``Derivation`` on the harvest rows for registered estimates.
    Rows without a usable total or conversion can leave the numerator
    incomplete. Neither ``Farm-level`` nor ``unknown_plot``
    identifies a land key. A nonfinite summed area produces no yield.

    Pair both operands in the same household identifier system. Direct
    Wave keys can differ from Country keys after panel mapping. For Niger
    2021–22, supplied group 1 plots trigger a RuntimeWarning about the
    uncertain link between 16A areas and 16C harvests, even if they yield
    no match. Preserve ``FieldworkGroup``, ``t`` and country identity.
    On an unlabelled Wave the warning uses the original ``production_obs``
    coordinate. Use the copy returned by
    ``_niger_diagnostics.niger_2021_plot_link_flags`` directly for screening.
    Repeated group columns or source levels must agree on the exposed row.
    No rows are removed by the warning.
    """
    if on not in {'parcel', 'plot'}:
        raise ValueError(f"yield_kg on= must be 'parcel' or 'plot', got {on!r}")

    # Reuse GH1160's paired-operand contract, before quantity/area filtering.
    crop_country = _level_or_column(crop_production, 'country')
    area_country = _level_or_column(plot_features, 'country')
    if (crop_country is None) != (area_country is None):
        raise ValueError(
            "yield_kg: country labels must be present on both crop_production "
            "and plot_features, or absent from both")
    if area_country is not None and _has_null_or_blank_country(area_country):
        raise ValueError("yield_kg: plot_features country labels must be non-null and non-blank")

    hk = harvest_kg(crop_production, volume_as_mass=volume_as_mass,
                    min_reports=min_reports,
                    shipped_factors=shipped_factors,
                    unit_kg=unit_kg, price_implied=price_implied).reset_index()
    disclosure = {k: hk.attrs[k] for k in _KG_DISCLOSURE_ATTRS if k in hk.attrs}
    hk_key = _resolve_plot_level(hk.columns)
    if hk_key is None:
        raise ValueError(
            "harvest_kg must yield a 'plot_id' level to join area")

    pf = plot_features
    if 'country' in pf.index.names and 'country' in pf.columns:
        pf = pf.drop(columns='country')
    pf = pf.reset_index()
    plot_key = _resolve_plot_level(pf.columns)
    if plot_key is None:
        raise ValueError(
            "plot_features must carry a 'plot_id' (or legacy 'plot') level")
    if area_col not in pf.columns:
        raise ValueError(f"plot_features must have a {area_col!r} column")
    if area_t is not None:
        pf = _area_on_harvest_rounds(pf, area_t)

    if _has_niger_group_one_plots(crop_production, crop_country):
        warnings.warn(
            "Niger 2021–22 fieldwork group 1 has uncertain plot links between "
            "Sections 16A (area) and 16C (harvest). Yields may pair different "
            "plots. Screen with _niger_diagnostics.niger_2021_plot_link_flags.",
            RuntimeWarning, stacklevel=2)

    # Preserve the harvest calculation and its pre-join disclosure. Neither
    # sentinel is a joinable plot, even before the parcel vocabulary is cut.
    # harvest_kg already removes the reported unknown_plot harvest rows.
    hk = hk.loc[~hk[hk_key].isin([_PLOT_FARM_LEVEL])]
    pf = pf.loc[~pf[plot_key].isin([_PLOT_FARM_LEVEL, _PLOT_UNKNOWN])]
    base = [k for k in ['country', 't', 'i'] if k in hk.columns and k in pf.columns]

    land_country = _one_country(crop_production)
    if on == 'parcel' and crop_country is not None:
        hk['_land'] = [
            str(p) if c in _YIELD_LITERAL_LAND_COUNTRIES
            else _parcel_from_crop_plot(p, i, country=c if 'i' in base else None)
            for p, i, c in zip(hk[hk_key],
                                hk['i'] if 'i' in hk.columns else [''] * len(hk),
                                hk['country'])
        ]
        pf['_land'] = [str(p) if c in _YIELD_LITERAL_LAND_COUNTRIES
                       else _parcel_from_feature_plot(p)
                       for p, c in zip(pf[plot_key], pf['country'])]
    elif (on == 'parcel' and isinstance(land_country, str)
            and land_country in _YIELD_LITERAL_LAND_COUNTRIES
            and _one_country(plot_features) == land_country):
        hk['_land'] = hk[hk_key].astype(str)
        pf['_land'] = pf[plot_key].astype(str)
    elif on == 'parcel':
        native_country = crop_production.attrs.get('country')
        if not isinstance(native_country, str) or native_country != 'Uganda':
            native_country = None
        if native_country is not None:
            area_country = plot_features.attrs.get('country')
            if area_country is not None and (
                    not isinstance(area_country, str) or area_country != 'Uganda'):
                native_country = None
        # Feature frames carry row-level country identity. A stale scalar
        # attr must not authorize a country-specific decode of pooled rows.
        if 'i' not in base or any('country' in frame.index.names or 'country' in frame.columns
               for frame in (crop_production, plot_features)):
            native_country = None
        hk['_land'] = [
            _parcel_from_crop_plot(p, i, country=native_country)
            for p, i in zip(hk[hk_key],
                            hk['i'] if 'i' in hk.columns else [''] * len(hk))
        ]
        pf['_land'] = pf[plot_key].map(_parcel_from_feature_plot)
    else:
        hk['_land'] = hk[hk_key].astype(str)
        pf['_land'] = pf[plot_key].astype(str)

    # Empty anonymous operands can follow either branch. Both helpers
    # otherwise return strings, so keep the same key type when empty.
    if hk.empty:
        hk['_land'] = hk['_land'].astype(str)
    if pf.empty:
        pf['_land'] = pf['_land'].astype(str)
    keys = base + ['_land']
    harvest = hk.groupby(keys, dropna=False)['Harvest_kg'].sum().reset_index()

    pf['_Area'] = pd.to_numeric(pf[area_col], errors='coerce')
    pf = pf[pf['_Area'] > 0]
    area = pf.groupby(keys, dropna=False)['_Area'].sum().reset_index()

    merged = harvest.merge(area, on=keys, how='inner')
    if len(merged) == 0 and len(harvest) and len(area):
        # The silent emptiness fertilizer_rate's guard exists for, in its twin.
        # With no wave in common the other grain cannot help, so don't offer it.
        hint = f" Try on={'plot' if on == 'parcel' else 'parcel'!r}."
        if 't' in keys and not set(harvest['t']) & set(area['t']):
            hint = (
                " The two features share no wave at all: harvest "
                f"{sorted(map(str, harvest['t'].unique()))[:3]}, area "
                f"{sorted(map(str, area['t'].unique()))[:3]}; a post-planting / "
                "post-harvest country may serve them on different rounds.")
        warnings.warn(
            f"yield_kg(on={on!r}): the {len(harvest):,} harvest land key(s) and "
            f"the {len(area):,} area land key(s) have NO value in common, so "
            "the result is empty. Examples -- harvest: "
            f"{sorted(map(str, harvest['_land'].unique()))[:3]}; area: "
            f"{sorted(map(str, area['_land'].unique()))[:3]}.{hint}",
            PlotGrainMismatchWarning, stacklevel=2)
    elif len(merged):
        lost = _waves_joining_nothing(harvest, area, merged, crop_production, pf)
        if lost:
            named = ', '.join(' '.join(str(c) for c in cell if c is not None)
                              for cell in lost[:12])
            more = f' (+{len(lost) - 12} more)' if len(lost) > 12 else ''
            hint = f"Try on={'plot' if on == 'parcel' else 'parcel'!r}."
            if (on == 'parcel' and crop_country is None
                    and not isinstance(land_country, str)):
                hint = ("These frames do not name one country, so their keys were "
                        "cut at the first '_', which a key both features share "
                        "does not survive. Call yield_kg one country at a time, "
                        "or pass on='plot' (GH #1475).")
            warnings.warn(
                f"yield_kg(on={on!r}): {len(lost)} wave(s) hold harvest and area "
                f"rows and join none, so they are missing from the result: "
                f"{named}{more}. {hint}",
                PlotGrainMismatchWarning, stacklevel=2)
    denominator = merged['_Area']
    with np.errstate(divide='ignore', invalid='ignore'):
        merged['Yield_kg'] = merged['Harvest_kg'] / denominator.where(np.isfinite(denominator))
    merged = merged.replace([np.inf, -np.inf], np.nan).dropna(subset=['Yield_kg'])
    # `on=` is a MODE string, not a level name: the emitted level is the
    # canonical `plot_id` (or `parcel`).
    land_level = 'parcel' if on == 'parcel' else _PLOT_CANONICAL
    out = merged.rename(columns={'_land': land_level})
    idx = base + [land_level]
    res = out.set_index(idx)[['Yield_kg']].sort_index()
    res.attrs.update(disclosure)
    return res


def _labor_days_by_source(plot_labor, source=None, *,
                          days_col='PersonDays'):
    """Sum reported person-days over plots, optionally filtered to a source.

    Shared backend for :func:`total_labor_days`,
    :func:`total_family_labor_days`, :func:`total_hired_labor_days`.  Reduces
    ``plot_labor`` (grain ``(t, i, plot_id, source, season)``) to the household
    grain ``(t, i)`` by summing ``PersonDays`` across every plot, season, and
    (when ``source`` is None) labor source.
    """
    if has_country(plot_labor):
        return per_country(_labor_days_by_source, plot_labor, what='plot_labor',
                           source=source, days_col=days_col)
    df = plot_labor
    if days_col not in df.columns:
        raise ValueError(f"plot_labor must have a {days_col!r} column")
    if source is not None:
        if 'source' not in (df.index.names or []):
            raise ValueError("plot_labor must have a 'source' index level")
        df = df.xs(source, level='source', drop_level=True)
    days = pd.to_numeric(df[days_col], errors='coerce')
    out = pd.DataFrame({'_days': days}).dropna()
    group_by = [n for n in ['t', 'i'] if n in out.index.names]
    return out.groupby(group_by)['_days'].sum()


class LaborSourceCoverageWarning(UserWarning):
    """A round in :func:`total_labor_days` has person-days, none of them family.

    Its total then leaves out what is usually most of the work, and the number
    does not show it.  Fires once per call and changes no value.  Its own
    class, like :class:`TLUCoverageWarning`, so it can be filtered or promoted
    (``warnings.simplefilter('error', LaborSourceCoverageWarning)``).

    A frame cut to one source on purpose warns too: for hired days alone use
    :func:`total_hired_labor_days`.

    Carries ``rounds``, ``{(country, t): (source, ...)}``: the sources that
    were summed.  ``country`` is None where the frame does not say.
    """

    def __init__(self, message, *, rounds=None):
        super().__init__(message)
        self.rounds = dict(rounds or {})


def _rounds_without_family_days(plot_labor):
    """``{(country, t): (source, ...)}`` for the rounds with no family days.

    A round is a ``(country, t)`` with at least one contribution to a total.
    Rows with missing grouping keys do not enter that sum. A 0 is an
    answer (nobody of the family worked), and a missing cell enters no total,
    so a round whose family cells are all missing is listed.  A frame with no
    ``source`` level does not say, and lists none.
    """
    names = list(plot_labor.index.names or [])
    if 'source' not in names or 't' not in names:
        return {}
    keep = pd.to_numeric(plot_labor['PersonDays'], errors='coerce').notna().to_numpy()
    # The sum in _labor_days_by_source groups on the t and i levels
    # present and pandas drops null grouping keys.
    for key in ('t', 'i'):
        if key in names:
            keep = keep & plot_labor.index.get_level_values(key).notna()
    # Match per_country's precedence, including a country column on a frame
    # that still has the same (t, i) keys in several countries.
    index = plot_labor.index[keep]
    if 'country' in names:
        origin = index.get_level_values('country')
    elif 'country' in plot_labor.columns:
        origin = plot_labor['country'].to_numpy()[keep]
    else:
        origin = _one_country(plot_labor)
        if not pd.api.types.is_scalar(origin) or pd.isna(origin):
            origin = None
    cells = pd.DataFrame({'country': origin, 't': index.get_level_values('t'),
                          'source': index.get_level_values('source')})
    found = {}
    for country, t, source in cells.drop_duplicates().itertuples(index=False):
        found.setdefault((country, t), set()).add(str(source))
    return {cell: tuple(sorted(sources))
            for cell, sources in sorted(found.items(), key=str)
            if 'family' not in sources}


def _warn_labor_sources(plot_labor):
    """Emit :class:`LaborSourceCoverageWarning` where a round has no family days."""
    rounds = _rounds_without_family_days(plot_labor)
    if not rounds:
        return
    named = ', '.join(
        f"{f'{country} ' if country is not None else ''}{t} ({', '.join(sources)} only)"
        for (country, t), sources in rounds.items())
    warnings.warn(LaborSourceCoverageWarning(
        f"total_labor_days found no family days in {named}. These totals omit "
        "family labour. Compare only sources covered in both rounds.",
        rounds=rounds), stacklevel=3)


def total_labor_days(plot_labor):
    """Total person-days of all labor per household (WB ``total_labor_days``).

    MECHANICAL reduction (GAP 3).  Sums ``plot_labor.PersonDays`` over every
    plot, season, AND source for each household.

    Parameters
    ----------
    plot_labor : pd.DataFrame
        ``plot_labor`` item feature, grain ``(t, i, plot_id, source, season)``,
        with a reported ``PersonDays`` column.

    Returns
    -------
    pd.DataFrame
        One ``Total_labor_days`` column indexed by ``(t, i)``.

    Notes
    -----
    WB sums to the *plot* grain (``total_labor_days`` lives on the Plot
    dataset, one row per plot-season); this returns the *household* total.
    Group by plot in the caller (or compare against the WB Plot column
    summed to HH) to align grains. Four rounds lack family person-days.
    Two report hired days alone. In Uganda 2018-19 neither visit's file
    carries family-labor cells. In Nigeria 2023-24 (``t='2024Q1'``) family
    time is recorded as days per week, and
    exchange labour only for plots that also hired (GH #2005).  A household
    with no hired row is absent there, which does not mean it did no work.
    GhanaLSS 1987-88 and 1988-89 serve exchange days alone. Section 9 records
    hired labour as a cost and holds no other person-days.
    A round with no family days raises :class:`LaborSourceCoverageWarning`,
    which names it and the sources summed. The values do not change.
    Uganda 2019-20 family days come
    from the per-member rosters in ``Data1/Agric/`` (``AGSEC3A_1`` /
    ``AGSEC3B_1``, GH #2142) and are included.  ``PersonDays`` is summed as
    served: a value may itself be a member-day sum or a gate zero (its
    ``Derivation`` key, GH #2142 / #2115); this reduction carries no key.

    In Nigeria, 2010-11 and 2012-13 cover harvest work only. For 2015-16
    select the ``harvesting`` stage to compare with these rounds. That wave
    also includes work since planting. In 2018-19 a single question covers
    all work since the last interview.
    """
    s = _labor_days_by_source(plot_labor, source=None)
    _warn_labor_sources(plot_labor)
    return s.to_frame('Total_labor_days').sort_index()


def total_family_labor_days(plot_labor):
    """Family (household) person-days per HH (WB ``total_family_labor_days``).

    MECHANICAL reduction (GAP 3).  As :func:`total_labor_days` but restricted
    to ``source == 'family'`` rows.
    """
    s = _labor_days_by_source(plot_labor, source='family')
    return s.to_frame('Total_family_labor_days').sort_index()


def total_hired_labor_days(plot_labor):
    """Hired (paid) person-days per HH (WB ``total_hired_labor_days``).

    MECHANICAL reduction (GAP 3).  As :func:`total_labor_days` but restricted
    to ``source == 'hired'`` rows.
    """
    s = _labor_days_by_source(plot_labor, source='hired')
    return s.to_frame('Total_hired_labor_days').sort_index()


# Nitrogen content (kg N per kg of product) by fertilizer identity.  The WB
# .do nitrogen blocks (e.g. ETH_ESS1.do:833-836) weight each fertilizer's
# physical kg by its N share.  Our ``plot_inputs.input`` records nutrient
# CLASS (the finest identity the UNPS questionnaire captures — it asks
# "nitrate / phosphate / potash / mixed", not urea/DAP/NPK product names),
# so we map class→N-share rather than product→N-share:
#   - 'Nitrate Fertilizer'   : straight-N product (CAN/urea-class) ~ 0.46 N
#   - 'Phosphate Fertilizer' : P-class (e.g. TSP/SSP), no nitrogen
#   - 'Potash Fertilizer'    : K-class (MOP/SOP), no nitrogen
#   - 'Mixed Fertilizer'     : blended NPK; nominal N share ~0.20 (a
#                              compound-fertilizer mid-point — NPK 17-17-17
#                              through DAP-rich blends)
#   - 'Inorganic Fertilizer' : unrefined inorganic (class not recorded);
#                              nominal ~0.20, same as mixed
# Organic fertilizer carries no inorganic-N credit in the WB construct.
# These are documented nominal shares for the class vocabulary, NOT the WB
# product-level table — see the divergence note in :func:`nitrogen_kg`.
#
# Where a country DOES record the fertilizer *product* (Tanzania / Ethiopia /
# Malawi ``plot_inputs.input`` ∈ {Urea, CAN, DAP, NPK, SA, TSP, …}) we key off
# the standard product N-shares the WB .do nitrogen blocks use, so the
# transform reproduces their figure directly on those countries:
#   Urea 46% N; CAN (calcium ammonium nitrate) 26%; SA / sulphate of ammonia
#   21%; DAP (di-ammonium phosphate) 18%; NPK 17-17-17 ≈ 17%; TSP/SSP/MOP
#   carry no nitrogen.
#
# Two country-specific BLENDS carry a cited share (GH #867, ruling @ligon
# 2026-10-18: "NPS and Malawi D Compound get CITED N shares"):
#   - NPS 19% N (Ethiopia ``NPS``; the ESS asks for it from W3 2015-16, and
#     by W5 it has displaced DAP).  Grade 19-38-0+7S: IFDC & AFAP for AGRA,
#     *Assessment of Fertilizer Distribution Systems and Opportunities for
#     Developing Fertilizer Blends: Ethiopia* (June 2018), Table 1
#     "Fertilizers available in Ethiopia and volumes sold for the 2016-17
#     season" (report p. 3): "NP 19 38 0 + 7S  NPS".  The same table lists
#     the boron / zinc variants at 17.7-18.9% N.  The ESS has one NPS
#     question, so 0.19 is the base grade (plain NPS), not a per-bag
#     figure: NPS+B at 18.9% was the largest seller by volume (377,527 t
#     against plain NPS's 238,191 t in 2016-17), and it out-imports plain
#     NPS in every year 2017-2022 in IFDC's *Fertilizer Statistics Overview
#     Ethiopia 2010-2022* (2023 Edition, p. 12), where plain NPS is 14-25%
#     of the four grades' volume.  The volume-weighted mean N of the four is
#     18.8% in 2016-17 and 18.7-18.9% in each of 2017-2022, so 0.19 is at
#     most ~1.4% (relative) high.  Agrees with the WB harmonised panel
#     (ETH_ESS3.do:896, ETH_ESS4.do:918, ETH_ESS5.do:984: ``NPS_kg*0.19``).
#   - D Compound 8% N (Malawi ``D Compound Fertilizer``, Module D type code
#     5; the IHS has no separate Super D code).  The Malawi documents below
#     give 8% N while the P/K/S grade drifts; the one exception is named
#     after them.
#       * IFDC with the Department of Agricultural Research Services,
#         Ministry of Agriculture, for the Government of Malawi, *Proposed
#         Fertilizer Regulations, 2003* (Appendix C, under the Proposed
#         Fertilizer Act, 2003; September 2003; WIPO Lex MW022, "Other
#         Texts").  A DRAFT prepared by IFDC, not enacted regulations, and
#         the grade is a worked penalty example, not a schedule of
#         registered grades: Schedule B, A. "Investigational Allowances --
#         Penalty Rates", Examples of Penalty Compilation, example 2,
#         printed p. 31 (PDF p. 23): 'A "D" compound (8-14-7-6.5S)
#         fertilizer was guaranteed as 8% N, 14% P2O5, 7% K2O, and 6.5%S'.
#       * IFDC & AFAP for AGRA, *Assessment of Fertilizer Distribution
#         Systems and Opportunities for Developing Fertilizer Blends:
#         Malawi* (June 2018), Table 1 "Main fertilizer straights, compounds
#         and blends available in Malawi" (report p. 5): "8:18:15+6S+0.1B
#         Compound D/Super D", whose next row is "NPK 10:24:20 + 6S + 0.1B
#         Super D" -- a different product at ~10% N, which is why a ``Super
#         D`` label gets no share here.  IFDC's *Fertilizer Statistics
#         Overview Malawi* names both: 8-18-15+6S+0.1B+0.1Zn "(Compound D)"
#         and 10-24-20+6S+0.1B "(Super D)", in the 2016-2021 edition (2022
#         Edition, draft 1), p. 7, and the 2019-2023 (2024 Edition), p. 8.
#       * Independent of IFDC: Ministry of Agriculture, *Guide to
#         Agriculture Production and Natural Resources Management in
#         Malawi* (revised 2020), Table 54 "Some commonly used fertilizers
#         in tobacco and their nutrient composition", printed p. 232 (PDF
#         p. 254 of the copy hashed): "Compound D 8 18 15 4 0.1" (N, P2O5,
#         K2O, S, B %), beside "Super D 10.5 24 20 6 0.15".
#     DIVERGES from both other harmonisations of these files.  The WB panel
#     uses 0.07 with no citation (MWI_IHPS1.do:804 and IHPS2-4, ``gen
#     nitrogen_kg5 = D_kg * 0.07`` under ``*CD compound``).  A 7% grade IS
#     in print for Malawi: FAO & GoM (Omuto & Vargas), *Soil nutrient loss
#     assessment in Malawi* (2018), p. IX: "Compound D (a local term that
#     refers to an NPK blend of 7-14-7)", attributed to "the Government of
#     Malawi (GoM)" with no source note.  7-14-7 is Zimbabwe's Compound D
#     grade.  The report cites IFDC's 2013 *Malawi fertilizer assessment*
#     (fn 34) for crop yields, not for this grade, so IFDC 2013 as the
#     origin of the WB's 0.07 is unverified.  EPAR uses 0.10
#     (EPAR_UW_Malawi_IHS_W1.do:2204-2208, "D COMPOUND - 10-20-10",
#     ``0.10*(itemcode==5)``), which is Zambia's Compound D grade.  So 0.08
#     is the grade the Malawi documents give, and 0.07 / 0.10 are other
#     countries' grades.  On Malawi's 726 D Compound rows 0.08 and 0.07
#     differ by 1/8.  Any Super D a household recorded under code 5 would
#     make 0.08 slightly low; that cannot be measured.
#     Page text and SHA-256 of every source: slurm_logs/gh867_nitrogen/.
#
# ONE KEY CARRIES AN ASSUMED SHARE, NOT A GRADE (GH #1696, ruling @ligon
# 2026-12-01: "Keep the pure-DAP 0.18 N treatment"):
#   - ``DAP et autres engrais inorganiques`` -- EHCVM s16b input code 6, ONE
#     questionnaire slot for DAP "and other inorganic fertilizers", so a
#     mixed bucket whose composition no instrument records.  Six countries'
#     ``harmonize_input`` relabel it ``DAP`` (Benin, Burkina Faso 2018-19,
#     Cote d'Ivoire, Niger, Senegal 2018-19, Togo), and the ruling keeps that
#     relabel.  Mali 2018-19 / 2021-22 and the Burkina Faso / Senegal 2021-22
#     adapters serve the label LITERALLY (Mali/_/data_scheme.yml, "DAP
#     catch-all stays literal, never pure DAP"); there the ruling applies the
#     DAP basis "as a documented derivation": the label stays literal, this
#     key gives it DAP's own share (18-46-0, the ``dap`` key), and
#     :func:`nitrogen_kg` records the rows and kilograms of nitrogen that rest
#     on the assumption (:data:`_ASSUMED_NITROGEN_SHARES`).  The bucket's true
#     share is unknown; 0.18 is DAP's, not a measurement of the bucket.
#
# ORGANIC INPUTS ARE REFUSED A SHARE, DELIBERATELY (GH #867, same ruling:
# "Organic inputs (manure, compost, organic fertilizer) get a documented
# refusal: they stay unmatched and loud").  Manure and compost DO carry
# nitrogen, so a share of 0.0 would be as much an invented number as any
# other, and no instrument in the corpus records what a nominal share would
# need -- the animal, the feedstock, the moisture, the storage.  Measured
# over the 14 warm ``plot_inputs`` tables (2026-10-19), the refusal is not
# free in either direction: Ethiopia's 34,207 organic rows carry no
# quantity at all (an ``Applied`` dummy only), Malawi's 11,075 serve a
# unitless 0.0, most EHCVM / Mali / Niger quantities are in carts and
# sacks; but Tanzania (12.2M kg), Nigeria (3.07M), Uganda (2.70M) and Niger
# (1.64M) report kg-convertible organic quantities so large that even the
# 0.5% N the issue floated (itself uncited) would be the dominant term of
# the country's total (Tanzania's inorganic N is 19,476 kg; 0.5% of 12.2M
# kg is 61,115).  The WB ``nitrogen_kg`` this
# reproduces is inorganic N (ETH_ESS4.do:919 sums UREA / DAP / NPS only).
# So no organic key may enter this map -- :data:`_ORGANIC_INPUT_PATTERN`
# names the vocabulary, :func:`nitrogen_kg` counts those rows separately on
# ``attrs['nitrogen_input_match']['refused_organic_labels']`` and names them
# in :class:`NutrientCoverageWarning`, and a test refuses an organic key.
# A caller who has a share for their own sample can still pass one through
# ``nitrogen_content=``.
class NutrientCoverageWarning(UserWarning):
    """A fertilizer input lacked a nitrogen share or usable coverage.

    :func:`nitrogen_kg` keys its nutrient share off the ``plot_inputs.input``
    label, and a label the map does not recognise contributes NOTHING to the
    total -- silently, and with the right shape: the frame comes back
    non-empty, finite and non-negative, so every naive assertion passes.
    That is the "right shape, no content" failure CLAUDE.md devotes a section
    to (``null_read_audit``), and it happened: before the label
    normalisation landed, Malawi's four canonical fertilizer labels (``NPK
    Fertilizer``, ``Urea Fertilizer``, ``CAN Fertilizer``, ``DAP
    Fertilizer`` -- 53,210 rows) matched none of the map's keys, the ONLY
    label that did match was ``Other Fertilizer`` at a nominal share of 0.0,
    and ``nitrogen_kg(Malawi)`` returned 331 rows of exactly 0.0.

    Fires for an unmatched label that *names itself* a fertilizer input --
    the corpus's own vocabulary, :data:`_FERTILIZER_LABEL_HINTS`
    (fertilizer / fertiliser / manure / compost / organic, plus the
    Portuguese ``adubo`` and French ``engrais``), and for every label
    :data:`_ORGANIC_INPUT_PATTERN` classes as organic -- the documented
    refusal (GH #867) is named apart from a fertilizer nobody has keyed --
    and NOT for ``Seed`` / ``Pesticide``
    / ``Herbicide``, which are correctly outside a nitrogen map and are the
    bulk of the rows (Malawi ``Seed`` alone is 112,296).  A warning nobody
    reads is how the original defect survived, so the firehose form is
    deliberately not used.  Escalates to a louder message when the whole
    result is empty or does not have a positive total. A positive matched
    share alone does not establish that the quantity and unit give a mass.

    The full per-label tally always rides on
    ``result.attrs['nitrogen_input_match']`` whether or not this warns --
    that is the coverage check, and it is the twin of
    ``attrs['kg_factor_sources']['shipped_matched']`` in
    :func:`harvest_kg_factors`: a JOIN diagnostic, so "did my labels key
    correctly?" has an answer that does not depend on a warning firing.
    """


class PlotGrainMismatchWarning(UserWarning):
    """Two plot-level features share no land key, so the join produced nothing.

    Where one wave of a larger frame is what joined nothing, the result is not
    empty and this warning is the only sign (GH #1460).

    The corpus runs two plot vocabularies (see :data:`_PLOT_LEVELS` and
    :func:`_parcel_from_crop_plot`), and a transform that joins across them
    on the wrong grain returns an EMPTY frame rather than an error.
    Measured: ``fertilizer_rate(Uganda, on='plot')`` returned ``(0, 1)``
    silently, because the ag modules key plots ``{hhid}-{parcel}-{plot}``
    while ``plot_features`` keys them ``{parcel}_{suffix}``; the same call
    with ``on='parcel'`` returns 509 rows.
    """


_NITROGEN_CONTENT = {
    # nutrient-class vocabulary (Uganda)
    'nitrate fertilizer': 0.46,
    'phosphate fertilizer': 0.0,
    'potash fertilizer': 0.0,
    'mixed fertilizer': 0.20,
    'inorganic fertilizer': 0.20,
    # product vocabulary (Tanzania / Ethiopia / Malawi / Nigeria)
    'urea': 0.46,
    'can': 0.26,
    'sa': 0.21,
    'dap': 0.18,
    'npk': 0.17,
    'tsp': 0.0,
    'ssp': 0.0,
    'mop': 0.0,
    'other fertilizer': 0.0,
    # country-specific blends, cited above (GH #867)
    'nps': 0.19,          # Ethiopia, 19-38-0+7S (IFDC/AFAP 2018 Table 1)
    'd compound': 0.08,   # Malawi, 8% N (IFDC proposed regs 2003;
                          # IFDC/AFAP 2018; MoA Guide 2020)
    'npk 23:21:0+4s': 0.23,  # Malawi, Chitowe (IFDC proposed regs 2003 ex. 3;
                             # IFDC/AFAP 2018 Table 1; FAO & GoM 2018 p. IX)
    'npk 15-15-15': 0.15,    # Niger ECVMA input code 5, GH #1445: "NPK 15/15",
                             # and ecvma2_quest_agr_p1.pdf prints "NPK (15/15/15)"
    # an ASSUMED share, recorded per call (GH #1696; see the comment above
    # and _ASSUMED_NITROGEN_SHARES): EHCVM code 6 served literally, given
    # pure DAP's 0.18 by ruling
    'dap et autres engrais inorganiques': 0.18,
}


# Keys of _NITROGEN_CONTENT whose share is an ASSUMPTION about a mixed
# bucket, not a product's grade (GH #1696).  ``assumed_as`` names the key
# whose share is assumed.  :func:`nitrogen_kg` attaches this record, with the
# rows and kilograms of nitrogen it covers, to
# ``attrs['nitrogen_assumed_share']``.  ``basis`` / ``evidence`` follow the
# derivation registry's vocabulary (``derivations.BASES``:
# ``modelling-choice`` names a choice no document supplies, with the ruling
# as evidence, as ``lsms_library/derivations.yml`` does).  A transformation
# output is a read-time derived table, so it carries a summary, not a
# ``Derivation`` column (docs/guide/derivations.md, "What is NOT labelled").
_ASSUMED_NITROGEN_SHARES = {
    'dap et autres engrais inorganiques': {
        'assumed_as': 'dap',
        'rule': ('EHCVM s16b input code 6, "DAP et autres engrais '
                 'inorganiques", a mixed bucket served under its literal '
                 "label, is given pure DAP's nitrogen share"),
        'basis': 'modelling-choice',
        'evidence': ('GH #1696, ruling @ligon 2026-12-01: "Keep the pure-DAP '
                     '0.18 N treatment"; where the label stays literal, the '
                     'DAP basis applies "as a documented derivation"'),
    },
}


# The ORGANIC-input vocabulary refused a share above (GH #867).  Matches
# English ``Organic Fertilizer`` / ``Organic manure`` / ``Other Organic`` /
# ``Manure`` / ``Compost``, Portuguese ``Adubos orgânicos - estrume animal``
# and French ``fumier`` -- and NOT ``Other inorganic`` (Mali) or
# ``inorgânicos``: the leading ``\b`` refuses an ``organ`` that follows
# ``in``.  Used to CLASSIFY an unmatched label for the tally and the warning;
# it never assigns a share.
_ORGANIC_INPUT_PATTERN = re.compile(
    r'\b(?:org[aâ]ni|manure|compost|estrume|fumier)', re.IGNORECASE)


# Word stems that mark an input label as a FERTILIZER in the corpus's own
# vocabularies -- English (``NPK Fertilizer``, ``Organic Fertilizer``,
# ``Manure``, ``Compost``), Portuguese (Guinea-Bissau's ``Adubos organicos``
# / ``Adubos inorganicos - ureia``) and French.  Used ONLY to decide whether
# an unmatched label is worth warning about; it never affects a nutrient
# share, so a stem missing from this tuple costs a warning, never a number.
# The organic REFUSAL is named through :data:`_ORGANIC_INPUT_PATTERN`,
# independently of these stems (``_warn_nitrogen_coverage`` names every
# refused label), so Ethiopia's ``Other Organic`` (2,651 rows) and Mali's
# ``Other organic`` (1,189) -- unnamed before GH #867, no stem matched them
# -- are loud whether or not ``organic`` is here.  What the ``organic`` stem
# itself adds, as a SUBSTRING test, is the labels the pattern deliberately
# does NOT class as organic: Mali's ``Other inorganic`` (9,640 rows, 1,694
# with a positive quantity), an "other" fertilizer slot whose product the
# instrument does not name and which carries no share by ruling (@ligon
# 2026-10-14).  The warning now names it as a gap, as it already named
# Nigeria's ``Other Inorganic Fertilizer``.
def is_use_answer_label(label):
    """True for a ``plot_inputs.input`` label naming a group-use question.

    By convention (GH #1118), these labels end in ``'?'``. For example,
    Mali's ``'Inorganic Fertilizer?'`` asks about use on the plot.
    ``Applied`` is True for yes and False for no. It can be missing, as
    for an explicit ``Manquant`` in Mali 2014–15. A separate payment can
    be recorded even when the use answer is missing or negative.

    A question row has no ``Quantity``. Read the individual input rows
    for any reported amounts applied. Physical totals skip question rows
    before label matching. :func:`nitrogen_kg` counts them separately
    as ``use_answer_rows`` in its input tally.
    """
    return str(label).rstrip().endswith('?')


_FERTILIZER_LABEL_HINTS = ('fertilizer', 'fertiliser', 'manure', 'compost',
                           'organic', 'adubo', 'engrais')


def _normalise_input_label(label):
    """Candidate lookup keys for a ``plot_inputs.input`` label, best first.

    ``_NITROGEN_CONTENT`` mixes two naming conventions -- bare product names
    (``urea``, ``npk``, ``dap``) and class names that carry the word
    (``phosphate fertilizer``, ``other fertilizer``) -- because the countries
    do.  Malawi writes ``Urea Fertilizer`` where Benin writes ``Urea``, and
    Senegal writes ``Phosphate`` where the map's key is ``phosphate
    fertilizer``.  Matching on exact lower-cased equality alone therefore
    misses in BOTH directions, and the failure is silent (an unmatched label
    contributes 0 to a nitrogen total).

    So three candidates are tried in order: the normalised label itself,
    then with a trailing ``' fertilizer'`` / ``' fertiliser'`` REMOVED, then
    with ``' fertilizer'`` ADDED.  Exactness is preserved -- no substring or
    fuzzy matching -- so ``Organic Fertilizer`` still resolves to nothing
    (``organic`` is not a key, and the organic refusal above is deliberate,
    GH #867), while ``D Compound Fertilizer`` resolves through the strip rule
    to ``d compound`` and Ethiopia's ``NPS`` to ``nps`` -- both keyed with
    cited shares since GH #867 -- and Malawi's ``NPK 23:21:0+4S Fertilizer``
    to ``npk 23:21:0+4s`` (GH #1106), never to the shared ``npk``.  ``Super D
    Compound`` or ``NPSB`` would not.

    Measured over the 11 warm ``plot_inputs`` tables (2026-09-09): the strip
    rule is what Malawi needs (53,210 rows across NPK / Urea / CAN / DAP
    Fertilizer, previously all unmatched); the add rule recovers the bare
    ``Phosphate`` label in six EHCVM countries (349 rows, nominal share 0.0,
    so it moves no number -- it moves them out of the unmatched tally, which
    is what makes the tally readable).
    """
    base = ' '.join(str(label).lower().split())
    out = [base]
    for suffix in (' fertilizer', ' fertiliser'):
        if base.endswith(suffix):
            out.append(base[:-len(suffix)])
    if not base.endswith(' fertilizer'):
        out.append(base + ' fertilizer')
    return out


def _nitrogen_shares(labels, content):
    """Map input labels to nutrient shares, and tally what did not match.

    Returns ``(share_series, tally)``.  ``tally`` mirrors
    ``harvest_kg_factors``'s ``shipped_matched``: a JOIN diagnostic, taken
    before anything else can hide it.  ``refused_organic_labels`` /
    ``refused_organic_rows`` are the SUBSET of the unmatched labels that
    :data:`_ORGANIC_INPUT_PATTERN` classes as organic -- the documented
    refusal (GH #867), as distinct from a fertilizer nobody has keyed yet.
    They stay inside ``unmatched_*``: the partition is still matched +
    unmatched.
    """
    resolved = {}
    for label in pd.unique(pd.Series(labels).astype(str)):
        for key in _normalise_input_label(label):
            if key in content:
                resolved[label] = float(content[key])
                break
    share = pd.Series(labels).astype(str).map(resolved).astype(float)
    counts = pd.Series(labels).astype(str).value_counts()
    unmatched = {str(k): int(v) for k, v in counts.items()
                 if str(k) not in resolved}
    refused = {k: v for k, v in unmatched.items()
               if _ORGANIC_INPUT_PATTERN.search(k)}
    tally = {
        'matched_rows': int(sum(v for k, v in counts.items()
                                if str(k) in resolved)),
        'unmatched_rows': int(sum(unmatched.values())),
        'matched_labels': sorted(resolved),
        'unmatched_labels': dict(sorted(unmatched.items(),
                                        key=lambda kv: -kv[1])),
        'refused_organic_rows': int(sum(refused.values())),
        'refused_organic_labels': dict(sorted(refused.items(),
                                              key=lambda kv: -kv[1])),
    }
    return share, tally


def _assumed_nitrogen_record(labels, n_kg, content):
    """Rows and kilograms of nitrogen resting on an ASSUMED share (GH #1696).

    ``labels`` and ``n_kg`` are positionally aligned over the rows label
    matching saw; ``n_kg`` is the per-row nitrogen BEFORE any row is dropped.
    A label is recorded when it resolves -- by the same exact candidates as
    :func:`_nitrogen_shares` -- to a key of :data:`_ASSUMED_NITROGEN_SHARES`
    AND the share applied is the library's assumed one (pure DAP's 0.18).  A
    caller table that gives the label another number (``fertilizer_rate``'s
    product basis, 1.0) applies the caller's number, not this assumption, so
    nothing is recorded.  Returns ``{label: record}``, ``{}`` where no row
    rests on an assumed share; the field names after ``unknown_plot_excluded``
    (``rows`` / ``rows_with_kg``).
    """
    labels = pd.Series(labels).astype(str).reset_index(drop=True)
    values = pd.Series(pd.to_numeric(pd.Series(n_kg), errors='coerce')
                       .astype('float64').to_numpy(), index=labels.index)
    record = {}
    for label in pd.unique(labels):
        key = next((k for k in _normalise_input_label(label) if k in content),
                   None)
        spec = _ASSUMED_NITROGEN_SHARES.get(key)
        if spec is None:
            continue
        share = float(content[key])
        if share != _NITROGEN_CONTENT[spec['assumed_as']]:
            continue
        kg = values[labels.eq(label)]
        record[label] = {
            'key': key,
            'assumed_as': spec['assumed_as'],
            'share': share,
            'rows': int(len(kg)),
            'rows_with_kg': int(kg.notna().sum()),
            'nitrogen_kg': float(kg.sum()),
            'rule': spec['rule'],
            'basis': spec['basis'],
            'evidence': spec['evidence'],
        }
    return record


def _warn_nitrogen_coverage(tally, total_mass, n_rows, *, row_conversion=None):
    """Emit :class:`NutrientCoverageWarning` where coverage failed."""
    # An organic label refused a share (GH #867) is always named, whatever
    # the stems say: the ruling is that the refusal stays LOUD.
    refused = tally.get('refused_organic_labels', {})
    suspicious = {k: v for k, v in tally['unmatched_labels'].items()
                  if k in refused
                  or any(h in k.lower() for h in _FERTILIZER_LABEL_HINTS)}
    zero_mass = (n_rows == 0) or not (total_mass > 0)
    if not suspicious and not zero_mass:
        return
    # A fertilizer nobody has keyed (a GAP) and an organic input refused a
    # share by ruling are different findings; name them apart so the gap is
    # not lost among the refusals.
    gaps = {k: v for k, v in suspicious.items() if k not in refused}
    organic = {k: v for k, v in suspicious.items() if k in refused}

    def _name(d):
        return ', '.join(f"{k!r} ({v:,} rows)" for k, v in
                         list(d.items())[:8]) or 'none'
    named = (f"no share keyed (a gap): {_name(gaps)}; organic, refused a "
             f"share by policy (GH #867): {_name(organic)}")
    if zero_mass:
        detail = ''
        if row_conversion is not None:
            shares, mass_kg = row_conversion
            positive = shares.gt(0) & np.isfinite(shares)
            n_positive = int(positive.sum())
            if not n_positive:
                detail = 'No matched row has a finite positive share. '
            else:
                missing = int((~np.isfinite(mass_kg[positive]).fillna(False)).sum())
                if missing:
                    detail = (f'{missing:,} of {n_positive:,} row(s) with a positive share '
                              'have no usable converted mass. ')
        status = 'is empty' if n_rows == 0 else 'has no positive total'
        warnings.warn(
            "nitrogen_kg resolved a nitrogen share for "
            f"{tally['matched_rows']:,} row(s) but the result {status}. "
            f"{detail}Unmatched fertilizer-shaped labels -- {named}. "
            "A result with the right SHAPE can still have no positive total. "
            "Check reported quantities and unit conversions, and see "
            "attrs['nitrogen_input_match'] for label coverage.",
            NutrientCoverageWarning, stacklevel=3)
    else:
        warnings.warn(
            f"nitrogen_kg: fertilizer-shaped input label(s) resolved to NO "
            f"nitrogen share and contribute nothing to the total -- "
            f"{named}. The organic refusal is deliberate -- manure and "
            "compost carry nitrogen, but no instrument records what a "
            "nominal share would need, and a 0.0 would assert one as surely "
            "as any other number -- yet it is not visible in the returned "
            "frame. Full tally on attrs['nitrogen_input_match'] "
            "(refused_organic_labels separates the two).",
            NutrientCoverageWarning, stacklevel=3)


def _has_null_or_blank_country(values) -> bool:
    codes, labels = pd.factorize(values, sort=False)
    return bool((codes < 0).any() or any(not str(c).strip() for c in labels))


def _country_index_for_transform(df, feature):
    """Promote row country without inventing identity from scalar metadata.

    Shared normalization from GH1159, extended to crop transforms; the
    plot-input-specific local-key guard remains in its original wrapper.
    """
    country = _level_or_column(df, 'country')
    if country is not None:
        if _has_null_or_blank_country(country):
            raise ValueError(f"{feature} country labels must be non-null and non-blank; supply "
                             "each row's country or split into country-less frames")
        if 'country' not in df.index.names:
            return df.set_index('country', append=True)
        if 'country' in df.columns:
            return df.drop(columns='country')
    return df


def _plot_input_country_index(df):
    """Keep country identity before plot-input filtering (GH #1159).

    Reuses the column-promotion pattern of ``_with_u_in_index`` and the
    index-before-column convention of ``_declared_kg_factors``; see ledger
    ``1159-pooled-reducers.md`` sections 2-4.  Metadata alone adds no axis.
    """
    df = _country_index_for_transform(df, 'plot_inputs')
    if 'country' in df.index.names:
        if not any(name in df.index.names for name in ('t', 'i', *_PLOT_LEVELS)):
            raise ValueError(
                "plot_inputs must carry local plot identity in its index "
                "('t', 'i', or 'plot_id'); country alone is not a plot key")
    return df


#: Why a plot-input line enters no total although no document says its
#: kilograms are zero (maintainer ruling 2026-12-20, "Flag them, all
#: countries").  One reason per line, the FIRST that holds, in the order the
#: transform loses the line: :func:`nitrogen_kg` drops a line with no
#: nitrogen share before it looks at the mass, then ``.dropna()`` drops a line
#: whose mass is missing.  ``refused_organic`` and ``no_share`` apply to
#: :func:`nitrogen_kg` only, and are the two halves of its
#: ``NutrientCoverageWarning`` (a share refused by policy, GH #867, and a
#: fertilizer nobody has keyed).  The unit reasons follow the food ladder's
#: ``none_by_reason`` spellings where they mean the same thing.
PARTIAL_INPUT_REASONS = ('refused_organic', 'no_share', 'missing_quantity',
                         'missing_unit', 'currency_unit', 'no_unit_factor')

#: ``Carrier_role`` values marking household/farm-level acquisition-only rows
#: (purchase or gift summary modules beside a survey's plot-level application
#: module; GH #2449, ruling 2026-12-25).  When such a row carries no
#: application ``Quantity`` (or is a Malawi Module H carrier, GH #1190), it is
#: excluded from :func:`nitrogen_kg` label matching and from
#: ``attrs['nitrogen_partial_plots']`` / ``attrs['seed_partial_plots']``, with
#: its count reported separately.  Household-grain application modules (EHCVM
#: ``s16b`` in Côte d'Ivoire and Mali 2018-19 / 2021-22) carry no such role and
#: remain counted.
_ACQUISITION_ONLY_CARRIER_ROLES = frozenset({
    'reported_H_component',
    'reported_F_purchase',
    'reported_E_coupon_purchase',
    'reported_s5_purchase',
    'reported_s2d_acquisition',
    'reported_s7b_acquisition',
})


def _json_key(key):
    """A plot key as a JSON-safe list of plain Python scalars."""
    key = key if isinstance(key, tuple) else (key,)
    return [k.item() if isinstance(k, np.generic) else k for k in key]


def _partial_plot_record(df, value, qty, *, share=None, tally=None,
                         acquisition_only=0):
    """Count and name the plots whose plot-input total omits a line (ruling G11).

    REPORT ONLY: it reads what the transform already built and changes no
    served value.  ``df`` is the transform's input after its own exclusions,
    row-aligned with ``value`` (the per-line kilograms the transform hands to
    ``.dropna()``) and ``qty`` (the numeric ``Quantity``).  For
    :func:`nitrogen_kg`, ``share`` is each line's nitrogen share and ``tally``
    its label-match tally; for :func:`seed_kg` both are ``None``.
    ``acquisition_only`` is the number of in-scope rows carrying an
    acquisition-only :data:`_ACQUISITION_ONLY_CARRIER_ROLES` mark (and no
    application quantity) that were excluded before building this record
    (GH #2449); it is reported separately on ``lines_acquisition_only`` and
    does not enter ``lines``.

    A line is IN SCOPE when the transform could count it: every seed line, or
    a fertilizer line -- one with a share, or an unmatched label that
    :func:`_warn_nitrogen_coverage` names (refused organic, or a fertilizer
    stem).  Seed, pesticide and other labels outside the nitrogen map are not
    omissions from a nitrogen total.  An in-scope line is USED when it enters
    the total.  A line that does not is NIL, not an omission, when the
    survey or the map says it adds nothing: ``Applied`` is False, its
    ``Quantity`` is 0, or its share is 0.0 (TSP, potash, ``Other
    Fertilizer``).  Every other such line is OMITTED, under the first of
    :data:`PARTIAL_INPUT_REASONS` that holds.  A plot is PARTIAL when it is
    served and omits a line, and NONE when it omits a line and no line of it
    is used, so it has no row.  What an omitted line would add is unknown;
    nothing here estimates it, and it may be nothing: a seed line with no
    quantity can be a crop on which no seed was used (Uganda's seed lines,
    see :func:`seed_kg`), so a PARTIAL total is a lower bound only where an
    omitted line was an application.  The plot key is the transform's own
    ``group_by``, so a household-grain frame (an EHCVM ``Country`` frame)
    names households, and a ``Farm-level`` or ``unknown_plot`` key is a
    plot.  A line with a null key level enters no total (the transform's
    ``groupby`` drops it) and no plot: it is counted in ``lines_unkeyed``.

    Returns a JSON-safe dict: ``levels`` (the key's level names, the plot
    level spelled ``plot_id``); ``lines`` (in scope), ``lines_used``,
    ``lines_nil`` (``not_applied``, ``zero_quantity`` and, for nitrogen,
    ``zero_share``), ``lines_omitted`` (per reason) and ``lines_unkeyed``,
    which partition ``lines``; ``lines_acquisition_only`` (excluded
    acquisition-only rows in scope for the transform, outside ``lines``);
    ``plots_served`` (the rows of the result),
    ``plots_partial``, ``plots_none``, ``households_partial`` and
    ``households_none``;
    ``by_wave`` (those four counts and ``lines_omitted`` per ``t``, nested
    ``{country: {t: ...}}`` where the frame has a country level); and
    ``partial`` / ``none``, each ``{reason: [key, ...]}`` naming every such
    plot under each reason it omits a line for, so a plot with two reasons
    is named twice.
    """
    n = len(df)
    used = np.array(pd.notna(value), dtype=bool)
    q = _as_float(qty)
    reasons = dict.fromkeys(PARTIAL_INPUT_REASONS)
    if share is not None:
        s = _as_float(share)
        labels = pd.Series(_level_or_column(df, 'input')).astype(str).to_numpy()
        refused = sorted(tally['refused_organic_labels'])
        gaps = sorted(k for k in tally['unmatched_labels']
                      if k not in tally['refused_organic_labels']
                      and any(h in k.lower() for h in _FERTILIZER_LABEL_HINTS))
        unshared = np.isnan(s)
        reasons['refused_organic'] = unshared & np.isin(labels, refused)
        reasons['no_share'] = unshared & np.isin(labels, gaps)
        scope = (~unshared | reasons['refused_organic'] | reasons['no_share'])
        used &= ~unshared
        nil = {'not_applied': None, 'zero_quantity': None, 'zero_share': None}
    else:
        s = np.ones(n)
        del reasons['refused_organic'], reasons['no_share']
        scope = np.ones(n, dtype=bool)
        nil = {'not_applied': None, 'zero_quantity': None}
    # A line whose plot key is null enters no total: the transform's
    # ``groupby`` drops it.  It is counted apart and is no plot's line.
    plot_level = _resolve_plot_level(df.index.names)
    group_by = [k for k in ['country', 't', 'i', plot_level]
                if k is not None and k in df.index.names]
    keyed = np.asarray(df.index.to_frame(index=False)[group_by].notna()
                       .all(axis=1), dtype=bool)
    unkeyed = scope & ~keyed
    scope = scope & keyed
    dropped = scope & ~used
    applied = _level_or_column(df, 'Applied')
    nil['not_applied'] = dropped & (
        np.asarray(pd.Series(applied, dtype=object).eq(False), dtype=bool)
        if applied is not None else False)
    nil['zero_quantity'] = dropped & ~nil['not_applied'] & (q == 0)
    if 'zero_share' in nil:
        nil['zero_share'] = (dropped & ~nil['not_applied']
                             & ~nil['zero_quantity'] & (s == 0))
    omitted = dropped & ~np.any(list(nil.values()), axis=0)
    shared = omitted & ~np.any([reasons.get('refused_organic', False),
                                reasons.get('no_share', False)], axis=0)
    has_q = ~np.isnan(q)
    sentinel = _unit_sentinel_mask(df)
    currency = _is_currency_denominated(_level_or_column(df, 'u'))
    for k in ('refused_organic', 'no_share'):
        if k in reasons:
            reasons[k] = reasons[k] & omitted
    reasons['missing_quantity'] = shared & ~has_q
    reasons['missing_unit'] = shared & has_q & sentinel
    reasons['currency_unit'] = shared & has_q & ~sentinel & currency
    reasons['no_unit_factor'] = shared & has_q & ~sentinel & ~currency

    flags = pd.concat([df.index.to_frame(index=False)[group_by],
                       pd.DataFrame({'_used': used, **reasons})], axis=1)
    plots = flags[scope].groupby(group_by, dropna=True, sort=True).any()
    omits = plots[list(reasons)].any(axis=1).to_numpy()
    served = plots['_used'].to_numpy()
    partial, none = served & omits, ~served & omits
    keys = plots.index.to_frame(index=False)
    hh = [k for k in group_by if k != plot_level]

    def households(mask):
        if not hh:
            return int(mask.sum())
        return int(len(keys.loc[mask, hh].drop_duplicates()))

    def counts(at):
        p, z = partial & at, none & at
        return {'plots_partial': int(p.sum()), 'plots_none': int(z.sum()),
                'households_partial': households(p),
                'households_none': households(z)}

    record = {
        'levels': [_PLOT_CANONICAL if k == plot_level else k for k in group_by],
        'lines': int((scope | unkeyed).sum()),
        'lines_used': int((used & scope).sum()),
        'lines_nil': {k: int(v.sum()) for k, v in nil.items()},
        'lines_omitted': {k: int(v.sum()) for k, v in reasons.items()},
        'lines_unkeyed': int(unkeyed.sum()),
        'lines_acquisition_only': int(acquisition_only),
        'plots_served': int(served.sum()),
        **counts(np.ones(len(plots), dtype=bool)),
    }
    # Per wave, nested by country where the frame has one, as
    # ``survey_kg_rows_by_wave`` is.  Plain strings, so ``to_parquet`` works.
    cells = [k for k in ('country', 't') if k in group_by]
    by_wave = {}
    if 't' in cells:
        line_cell = pd.DataFrame({k: _level_or_column(df, k) for k in cells})
        for cell, rows in keys.groupby(cells, sort=True).indices.items():
            cell = cell if isinstance(cell, tuple) else (cell,)
            at = np.zeros(len(plots), dtype=bool)
            at[rows] = True
            here = scope & np.all([line_cell[k].to_numpy() == v
                                   for k, v in zip(cells, cell)], axis=0)
            entry = {**counts(at),
                     'lines_omitted': {k: int((v & here).sum())
                                       for k, v in reasons.items()}}
            if len(cell) == 2:
                by_wave.setdefault(str(cell[0]), {})[str(cell[1])] = entry
            else:
                by_wave[str(cell[0])] = entry
    record['by_wave'] = by_wave
    # Every plot is named, under each reason it omits a line for.  The lists
    # are frozen (``sampling._FrozenList``, whose deep copy is itself):
    # pandas deep-copies ``attrs`` on every propagation, and Uganda's seed
    # lists (43,750 keys) made a ``reset_index`` of the result 289 ms against
    # 5 ms while they were plain lists.  A frozen list is still a ``list``:
    # ``json.dumps`` writes it, so ``to_parquet`` works, and it equals the
    # plain list a round trip returns.  Built directly rather than through
    # ``sampling._freeze``, whose per-scalar ``Mapping`` check cost 1.1 s here.
    from .sampling import _FrozenList
    for name, mask in (('partial', partial), ('none', none)):
        record[name] = {k: _FrozenList(
            _FrozenList(_json_key(x))
            for x in plots.index[mask & plots[k].to_numpy()]) for k in reasons}
    return record


def nitrogen_kg(plot_inputs, *, nitrogen_content=None, volume_as_mass=True,
                unit_kg=None):
    """Kilograms of nitrogen applied per plot (WB ``nitrogen_kg``).

    MECHANICAL reduction (GAP 2).  For each fertilizer input row, convert
    the reported ``Quantity`` (native unit ``u``) to kilograms, multiply by
    the fertilizer's nitrogen share, and sum per plot.

    Parameters
    ----------
    plot_inputs : pd.DataFrame
        ``plot_inputs`` item feature, grain ``(t, i, plot_id, input, j)``, with
        a reported ``Quantity`` column and a ``u`` column (Uganda stores the
        input unit as a *column* ``u``, not an index level).
    nitrogen_content : dict[str, float], optional
        Override the class→N-share map (lowercased input label → kg N per kg
        product).  Defaults to :data:`_NITROGEN_CONTENT`.
    volume_as_mass : bool, default True
        Forwarded to the unit→kg conversion.  The default counts a litre of
        product as a kilogram (and a millilitre or centilitre in
        proportion), a specific-gravity-1 approximation, so a liquid
        fertilizer row enters the total 1:1.  ``False`` removes the volume
        units from the conversion, and those rows then add no kilograms.
        The default is kept by ruling (@ligon 2026-12-19, GH #2122 U5 (ii)):
        Uganda 2019-20 serves 85 fertilizer rows in ``Litre``, and nothing
        records their density.
    unit_kg : mapping, optional
        Declared unit masses, overriding metric/inferred unit factors.
        Defaults to ``plot_inputs.attrs['unit_kg']``; an explicit empty
        mapping disables declarations.  Accepts per-country records as in
        :func:`harvest_kg_factors`.

    Returns
    -------
    pd.DataFrame
        One ``Nitrogen_kg`` column indexed by ``(t, i, plot_id)``.  If the
        input carries ``country`` as an index level or column, the index is
        ``(country, t, i, plot_id)``, including for one country or an empty
        result.  Country labels must be non-null; country metadata alone
        does not add an axis.  Rows without a convertible quantity do not
        contribute; plots with no contributing fertilizer rows are absent.
        A ``plot_id='Farm-level'`` (household-grain) row is its own group;
        where a wave also serves plot rows for the household (Mali 2018-19,
        GH #1696) the two are overlapping reports, so never add the
        ``Farm-level`` group to the plot groups for a household total.
        Use-answer rows (an ``input`` label ending in ``'?'``,
        :func:`is_use_answer_label`; e.g. Mali's ``Inorganic Fertilizer?``)
        are SKIPPED before label matching: they add no mass and are neither
        matched nor unmatched.  The conversion is unit to kg only: ``plot_inputs``
        has no ``Quantity_kg``, and the ``survey_kg`` rung of
        :func:`harvest_kg_factors` is not consulted (GH #1436).
        ``attrs['nitrogen_input_match']``
        carries the label-join tally -- ``matched_rows`` /
        ``unmatched_rows`` / ``matched_labels`` / ``unmatched_labels``
        (label -> row count, descending), and ``refused_organic_rows`` /
        ``refused_organic_labels``, the organic subset of the unmatched
        labels (refused a share by policy, GH #867) -- all over the rows
        label matching saw; ``use_answer_rows``, the number of use-answer rows
        skipped (always present, ``0`` where there are none); and
        ``acquisition_only_rows``, the number of acquisition-only
        ``Carrier_role`` rows skipped before label matching (always present,
        ``0`` where there are none; GH #2449), so
        ``matched_rows + unmatched_rows + use_answer_rows + acquisition_only_rows``
        is every input row.
        ``attrs['nitrogen_assumed_share']`` is present ONLY when some row's
        share is an assumption about a mixed bucket rather than a product
        grade (:data:`_ASSUMED_NITROGEN_SHARES`; GH #1696): ``{label:
        record}``, each record naming the ``key``, ``assumed_as`` and
        ``share`` applied, ``rows`` (rows of that label label matching saw),
        ``rows_with_kg`` (of those, the rows whose nitrogen converted and
        enters the total), ``nitrogen_kg`` (their sum), and the assumption's
        ``rule`` / ``basis`` / ``evidence``.  Absent means no row rests on an
        assumed share.
        ``attrs['nitrogen_partial_plots']`` (always present; ruling
        2026-12-20, "Flag them, all countries") counts and names the plots
        whose total omits a fertilizer line: ``Nitrogen_kg`` sums the lines
        that convert and is served unchanged, so a ``partial`` plot's value
        is the sum of its other lines, and a ``none`` plot, which omits a
        line and uses none, has no row (its other lines, if any, are nil:
        not applied, a zero quantity or a zero share).  See
        :func:`_partial_plot_record` for the fields; an omitted line is
        counted under one of :data:`PARTIAL_INPUT_REASONS`, and nothing
        estimates its mass.  Most omitted lines are organic fertilizer,
        refused a share by policy (GH #867).  The record is in ``attrs``
        only; :func:`fertilizer_rate` does not carry it.

    Notes
    -----
    **Label matching is normalised, and what it cannot resolve is LOUD**
    (2026-09-09).  The share is keyed off the ``input`` label through
    :func:`_normalise_input_label`, which tries the normalised label, then
    the label with a trailing ``' fertilizer'`` removed, then with one
    added -- because the corpus writes the same product three ways
    (``Urea`` in Benin, ``Urea Fertilizer`` in Malawi, ``Phosphate`` where
    the key is ``phosphate fertilizer``).  Exact-equality matching alone
    silently zeroed **53,210 Malawi rows** (``NPK`` / ``Urea`` / ``CAN`` /
    ``DAP Fertilizer``), leaving ``Other Fertilizer`` at a nominal 0.0 as
    the only match and returning 331 plots of exactly ``0.0`` -- a frame
    that is non-empty, finite and non-negative, so nothing caught it.
    A label that still resolves to nothing and *names itself* a fertilizer
    input now raises :class:`NutrientCoverageWarning`; the full tally rides
    on ``attrs`` either way.  Matching stays EXACT after normalisation: no
    substring or fuzzy match, so ``Organic Fertilizer`` stays unmatched and
    gets named rather than being assigned an invented nominal share.

    **Blends and organics (GH #867, ruling @ligon 2026-10-18).**  Ethiopia's
    ``NPS`` (0.19, grade 19-38-0+7S) and Malawi's ``D Compound Fertilizer``
    (0.08) carry CITED shares -- publisher, document and table are in the
    comment above :data:`_NITROGEN_CONTENT`; D Compound's 0.08 diverges
    from the WB panel's uncited 0.07 and EPAR's 0.10 (Zimbabwe's and
    Zambia's Compound D grades).  Malawi's ``NPK 23:21:0+4S Fertilizer``
    (0.23, GH #1106) is Module D type code 1, whose source label in every
    wave is ``23:21:0+4S/CHITOWE``; its citation is on its own map entry.
    Niger's ECVMA ``NPK 15-15-15`` (0.15, GH #1445) is input code 5, labelled
    ``NPK 15/15``.  The shared ``npk`` key stays NPK 17-17-17 everywhere else,
    a nominal share where the instrument states no grade (EHCVM's
    ``NPK/Formule unique``, Niger's two later waves included).
    Organic inputs (manure, compost, organic fertilizer, in every corpus
    language) are REFUSED a share: they stay unmatched, are counted on
    ``refused_organic_*``, and are named in the warning as a refusal, not a
    gap.

    **The EHCVM DAP catch-all (GH #1696, ruling @ligon 2026-12-01).**
    Input code 6, ``DAP et autres engrais inorganiques``, is one slot for DAP
    and other inorganic fertilizers.  Where a country relabels it ``DAP``
    (Benin, Burkina Faso 2018-19, Cote d'Ivoire, Niger, Senegal 2018-19,
    Togo) it matches the ``dap`` key like any DAP row, and nothing in the
    result says the row was a bucket.  Where the label is served literally
    (Mali 2018-19 / 2021-22, Burkina Faso and Senegal 2021-22) it matches its
    own exact key at pure DAP's 0.18, the ruled "documented derivation", and
    the rows and kilograms of nitrogen resting on that assumption are
    recorded on ``attrs['nitrogen_assumed_share']``.  This is a read-time
    summary, not a ``Derivation`` column: the result is a derived table, not
    a served one (docs/guide/derivations.md, "What is NOT labelled").  To
    see which plots it reaches, call this on ``plot_inputs`` restricted to
    that label.  A caller ``nitrogen_content`` that gives the label another
    share applies that number instead, and nothing is recorded.

    Divergence from WB: the WB code keys N-share off the *product* a survey
    records (urea 0.46, DAP 0.18, NPK 0.17, …).  The UNPS questionnaire (and
    therefore our ``plot_inputs.input``) records only nutrient *class*, so we
    apply nominal class shares (:data:`_NITROGEN_CONTENT`).  ``Nitrogen_kg``
    will diverge from the WB figure on plots whose product mix differs from
    the class nominal, and shares the unit-conversion coverage caveat of
    :func:`harvest_kg` (only metric-named ``u`` rows convert).  Pass an
    explicit ``nitrogen_content`` to reproduce a particular country's table.
    """
    content = _NITROGEN_CONTENT if nitrogen_content is None else nitrogen_content
    df = _plot_input_country_index(plot_inputs.copy())
    if 'Quantity' not in df.columns:
        raise ValueError("plot_inputs must have a 'Quantity' column")

    # Acquisition-only Farm-level summary rows (Malawi Modules H/F/E, Ethiopia
    # §5 seed purchases, Mali EAC-I s2d/s7b; GH #1190 / #2449) report
    # acquisitions rather than applications.  Malawi's ``reported_H_component``
    # is excluded unconditionally (GH #1190); every other explicit acquisition
    # role is excluded only when ``Quantity`` is NA so no row with a reported
    # application quantity can be dropped.  Household-grain application modules
    # (EHCVM s16b) carry no such role and remain in scope.
    acq_excluded = 0
    acq_in_scope = 0
    if 'Carrier_role' in df.columns:
        role = df['Carrier_role']
        is_h = role.eq('reported_H_component').fillna(False).to_numpy(dtype=bool)
        is_acq = role.isin(_ACQUISITION_ONLY_CARRIER_ROLES).fillna(False).to_numpy(dtype=bool)
        no_qty = pd.to_numeric(df['Quantity'], errors='coerce').isna().to_numpy(dtype=bool)
        drop_acq = is_h | (is_acq & no_qty)
        acq_excluded = int(drop_acq.sum())
        if acq_excluded:
            acq_df = df.loc[drop_acq]
            if 'input' in (acq_df.index.names or []):
                acq_inp = acq_df.index.get_level_values('input').astype(str)
            elif 'input' in acq_df.columns:
                acq_inp = acq_df['input'].astype(str)
            else:
                acq_inp = None
            if acq_inp is not None:
                acq_ans = acq_inp.map(is_use_answer_label).to_numpy(dtype=bool)
                acq_inp = acq_inp[~acq_ans]
                if len(acq_inp):
                    acq_share, acq_tally = _nitrogen_shares(acq_inp, content)
                    acq_in_scope = int(
                        acq_share.notna().sum()
                        + acq_tally['refused_organic_rows']
                        + sum(cnt for k, cnt in acq_tally['unmatched_labels'].items()
                              if k not in acq_tally['refused_organic_labels']
                              and any(h in k.lower() for h in _FERTILIZER_LABEL_HINTS))
                    )
            df = df.loc[~drop_acq]

    # ``input`` is an index level in the canonical grain.
    if 'input' in (df.index.names or []):
        inp = df.index.get_level_values('input').astype(str)
    elif 'input' in df.columns:
        inp = df['input'].astype(str)
    else:
        raise ValueError("plot_inputs must have an 'input' level or column")
    # Use-answer rows ('...?', see is_use_answer_label) are not inputs: drop
    # them before matching so they neither match a share nor count as an
    # unmatched fertilizer-shaped label.
    answer = inp.map(is_use_answer_label).to_numpy(dtype=bool)
    if answer.any():
        df = df[~answer]
        inp = inp[~answer]
    # Labels are passed through VERBATIM (not pre-lowered) so the tally and
    # the warning name them as the country writes them; the normalisation
    # lives in _normalise_input_label, where the three candidate spellings
    # are documented together.
    n_share, _match_tally = _nitrogen_shares(inp, content)
    # The skipped use answers and acquisition-only rows are counted, not hidden:
    # the partition is matched + unmatched + use_answer + acquisition_only.
    _match_tally['use_answer_rows'] = int(answer.sum())
    _match_tally['acquisition_only_rows'] = acq_excluded
    n_share.index = df.index

    if 'u' not in (df.index.names or []) and 'u' not in df.columns:
        raise ValueError("plot_inputs must carry a 'u' unit level or column")
    kg_per_unit = _kg_factor_series_with_declared(
        df, volume_as_mass=volume_as_mass, unit_kg=unit_kg)

    qty = pd.to_numeric(df['Quantity'], errors='coerce')
    mass_kg = qty * kg_per_unit
    n_kg = mass_kg * n_share
    # GH #1696: rows whose share is an assumption about a mixed bucket are
    # counted here, over the same rows the match tally saw.
    assumed = _assumed_nitrogen_record(inp, n_kg, content)
    line_n_kg = n_kg
    # Keep only rows with a defined N share (fertilizer rows); seed /
    # pesticide rows map to NaN and drop.
    n_kg = n_kg[n_share.notna()]

    out = pd.DataFrame({'Nitrogen_kg': n_kg}).dropna()
    plot_level = _resolve_plot_level(out.index.names)
    group_by = [n for n in ['country', 't', 'i', plot_level]
                if n is not None and n in out.index.names]
    res = out.groupby(group_by).sum()
    res = _canonicalise_plot_level(res, plot_level)
    # A JOIN diagnostic, always present, taken before any reduction can hide
    # it -- the twin of harvest_kg_factors' `shipped_matched`.
    res.attrs['nitrogen_input_match'] = _match_tally
    # Present only when used, as harvest_kg forwards `derivations` only when
    # its input has them: every other result keeps exactly its attrs.
    if assumed:
        res.attrs['nitrogen_assumed_share'] = assumed
    # Ruling G11 (2026-12-20) + GH #2449: name the plots whose total omits a line.
    res.attrs['nitrogen_partial_plots'] = _partial_plot_record(
        df, line_n_kg, qty, share=n_share, tally=_match_tally,
        acquisition_only=acq_in_scope)
    _warn_nitrogen_coverage(_match_tally,
                            float(res['Nitrogen_kg'].sum()) if len(res) else 0.0,
                            len(res), row_conversion=(n_share, mass_kg))
    return res


def seed_kg(plot_inputs, *, seed_label='Seed', volume_as_mass=True, unit_kg=None):
    """Kilograms of seed applied per plot (WB ``seed_kg``).

    MECHANICAL reduction (GAP 2).  Filters ``plot_inputs`` to seed rows,
    converts the reported ``Quantity`` (native unit ``u``) to kilograms, and
    sums per plot.

    Parameters
    ----------
    plot_inputs : pd.DataFrame
        ``plot_inputs`` item feature (see :func:`nitrogen_kg`).  Seed rows
        are identified by ``input == seed_label``.
    seed_label : str, default 'Seed'
        The ``input`` value marking seed rows (Uganda's ``harmonize_input``
        Preferred Label).
    volume_as_mass : bool, default True
        Forwarded to the unit→kg conversion.
    unit_kg : mapping, optional
        Declared unit masses, as in :func:`nitrogen_kg`.  ``None`` reads
        ``plot_inputs.attrs['unit_kg']``; ``{}`` disables declarations.

    Returns
    -------
    pd.DataFrame
        One ``Seed_kg`` column indexed by ``(t, i, plot_id)``.  If the
        input carries ``country`` as an index level or column, the index is
        ``(country, t, i, plot_id)``, including for one country or an empty
        result.  Country labels must be non-null; country metadata alone
        does not add an axis.  ``attrs['seed_partial_plots']`` (always
        present) counts and names the plots whose total omits a seed line
        with no kilograms, as ``attrs['nitrogen_partial_plots']`` does for
        :func:`nitrogen_kg` (with excluded acquisition-only ``Carrier_role``
        seed rows reported separately on ``lines_acquisition_only``, GH #2449). Uganda carries each crop's seed-use answer
        in ``Applied`` from 2011-12 through 2019-20 (GH #2252). Of 35,871
        lines without a quantity, 35,075 report No and count as nil.
        A line with a quantity that converts still contributes to
        ``Seed_kg``, even beside a No answer. Nigeria records ``Applied``
        on each retained seed line in 2010Q3, 2012Q3 and 2015Q3.
        Of 1,855 lines without a quantity, 900 report No and count as
        nil. The other 955 remain omissions. A ``partial`` total is a
        lower bound only where an omitted line was an application.

    Notes
    -----
    Coverage: Uganda 2009-10/2010-11 seed rows record no quantity (only
    purchased-y/n + seed type), so those waves contribute no ``Seed_kg`` —
    matching the WB ``seed_kg`` which is also NaN there.  Otherwise shares
    the metric-unit conversion caveat of :func:`harvest_kg`, though not its
    ``survey_kg`` rung: ``plot_inputs`` has no ``Quantity_kg`` (GH #1436).
    """
    df = _plot_input_country_index(plot_inputs)
    if 'Quantity' not in df.columns:
        raise ValueError("plot_inputs must have a 'Quantity' column")
    if 'input' in (df.index.names or []):
        mask = (df.index.get_level_values('input').astype(str) == seed_label)
        seed = df[mask]
    elif 'input' in df.columns:
        seed = df[df['input'].astype(str) == seed_label]
    else:
        raise ValueError("plot_inputs must have an 'input' level or column")

    seed = seed.copy()
    if 'u' not in (seed.index.names or []) and 'u' not in seed.columns:
        raise ValueError("plot_inputs must carry a 'u' unit level or column")
    kg_per_unit = _kg_factor_series_with_declared(
        seed, volume_as_mass=volume_as_mass, unit_kg=unit_kg)

    qty = pd.to_numeric(seed['Quantity'], errors='coerce')
    kg = qty * kg_per_unit
    out = pd.DataFrame({'Seed_kg': kg}).dropna()
    plot_level = _resolve_plot_level(out.index.names)
    group_by = [n for n in ['country', 't', 'i', plot_level]
                if n is not None and n in out.index.names]
    res = out.groupby(group_by).sum()
    res = _canonicalise_plot_level(res, plot_level)
    # Ruling G11 (2026-12-20) + GH #2449: name the plots whose total omits a
    # seed line.  An acquisition-only ``Carrier_role`` record (Malawi Modules
    # H/E, Ethiopia §5 Farm-level seed purchases; ``_ACQUISITION_ONLY_CARRIER_ROLES``)
    # is not an application, so one with no ``Quantity`` is excluded from the
    # partial-plot note and counted separately on ``lines_acquisition_only``.
    # Any row that carries a reported ``Quantity`` stays in scope (and if its
    # unit converts, enters the total above and counts as a used line).
    acq_excluded = 0
    lines = np.ones(len(seed), dtype=bool)
    if 'Carrier_role' in seed.columns:
        is_acq = seed['Carrier_role'].isin(_ACQUISITION_ONLY_CARRIER_ROLES).fillna(False).to_numpy(dtype=bool)
        drop_acq = is_acq & qty.isna().to_numpy(dtype=bool)
        acq_excluded = int(drop_acq.sum())
        lines = ~drop_acq
    res.attrs['seed_partial_plots'] = _partial_plot_record(
        seed[lines], kg[lines], qty[lines], acquisition_only=acq_excluded)
    return res


# Tropical Livestock Unit (TLU) factors — head → cattle-equivalent (1 TLU =
# one 250 kg adult bovine), the FAO/ILCA convention widely used in LSMS-ISA
# work (e.g. Jahnke 1982; the World Bank "Livestock data innovation" tables).
# Keyed by our ``livestock.animal`` Preferred Labels (harmonize_species).
_TLU_FACTORS = {
    'cattle': 0.70,
    'donkeys': 0.50,
    'horses': 0.80,
    'pigs': 0.20,
    'sheep': 0.10,
    'goats': 0.10,
    'chicken': 0.01,
    'other poultry': 0.01,
    'rabbits': 0.01,
    'bees': 0.0,
}


class TLUCoverageWarning(UserWarning):
    """Positive reported heads have no species factor and contribute no TLU.

    The complete unsupported-label tally, including zero, missing and negative
    heads, is carried by ``result.attrs['tlu_species_coverage']``. This warning
    neither supplies a factor nor changes the existing returned rows/values.
    """


def _tlu_species_coverage(labels, head, weight, head_col):
    """Count unsupported labels before missing contributions disappear.

    GH1485 ledger §§2–5: the nitrogen coverage diagnostic is the precedent;
    head-sign/missing categories describe rows, never an imputed herd size.
    """
    unsupported = weight.isna().to_numpy()
    labels = np.asarray(labels, dtype=str)
    states = {
        'positive_rows': head.gt(0).fillna(False).to_numpy(dtype=bool),
        'zero_rows': head.eq(0).fillna(False).to_numpy(dtype=bool),
        'missing_rows': head.isna().to_numpy(),
        'negative_rows': head.lt(0).fillna(False).to_numpy(dtype=bool),
    }
    counts = {}
    for label in sorted(set(labels[unsupported])):
        selected = unsupported & (labels == label)
        counts[str(label)] = {
            'rows': int(selected.sum()),
            **{key: int((selected & mask).sum())
               for key, mask in states.items()},
        }
    return {
        'head_col': head_col,
        'input_rows': len(head),
        'supported_rows': int((~unsupported).sum()),
        'unsupported_rows': int(unsupported.sum()),
        'unsupported_labels': counts,
    }


def tlu(livestock, *, tlu_factors=None, head_col='HeadCount'):
    """Tropical Livestock Units owned per household.

    MECHANICAL reduction (GAP 4).  Σ(HeadCount × species-TLU factor) over the
    ``livestock`` roster.  TLU normalises a mixed herd to 250-kg-bovine
    equivalents (:data:`_TLU_FACTORS`).

    Parameters
    ----------
    livestock : pd.DataFrame
        ``livestock`` item feature, grain ``(t, i, animal)``, with a head-
        count column.
    tlu_factors : dict[str, float], optional
        Override the species→TLU map (lowercased species label → factor).
        Defaults to :data:`_TLU_FACTORS`.
    head_col : str, default 'HeadCount'
        Head-count column to weight.

    Returns
    -------
    pd.DataFrame
        One ``TLU`` column indexed by ``(t, i)``. If country is explicitly
        supplied as an index level or column, it is retained first, including
        singleton and empty results. Country-less calls retain their local
        keys; scalar attrs do not add a country axis. Null country labels
        raise before filtering, and an index label outranks a redundant column.

    Notes
    -----
    The WB panel ships NO TLU column (its ``livestock`` is a bare
    engaged-y/n binary — see :func:`livestock_engaged`), so this transform
    is sanity-checked on magnitudes, not against a WB column.  A typical
    smallholder herd lands at roughly 1-5 TLU; values are bounded below by 0.
    Species absent from the factor map contribute nothing. Unsupported
    positive heads emit :class:`TLUCoverageWarning`, explicitly disclosing
    omitted contributions. Unsupported-species handling is unchanged:
    a household with no nonmissing supported contribution remains absent.
    ``attrs['tlu_species_coverage']`` counts every input row before reduction,
    with per-original-label positive/zero/missing/negative row counts for
    unsupported species. Missing includes values coerced to NA by the existing
    numeric conversion. Matching still uses only the existing lowercase lookup;
    no species equivalence or factor is inferred. A factor of zero is supported.
    """
    factors = _TLU_FACTORS if tlu_factors is None else tlu_factors
    df = livestock
    if head_col not in df.columns:
        raise ValueError(f"livestock must have a {head_col!r} column")
    # Capture the explicitly selected measure before country promotion can
    # remove a column (head_col may itself be 'country'). The shared helper
    # preserves row order/count, so positional reindexing cannot duplicate
    # colliding households (ledger1616 §§2–5).
    head = pd.to_numeric(df[head_col], errors='coerce')
    df = _country_index_for_transform(df, 'tlu')
    head = head.set_axis(df.index)
    if 'animal' in (df.index.names or []):
        labels = df.index.get_level_values('animal').astype(str)
    elif 'animal' in df.columns:
        labels = df['animal'].astype(str)
    else:
        raise ValueError("livestock must have an 'animal' level or column")
    animal = labels.str.lower()

    weight = pd.Series(animal, index=df.index).map(factors).astype(float)
    coverage = _tlu_species_coverage(labels, head, weight, head_col)
    positive = {label: count['positive_rows']
                for label, count in coverage['unsupported_labels'].items()
                if count['positive_rows']}
    if positive:
        named = ', '.join(f'{label!r} ({count:,} positive rows)'
                          for label, count in list(positive.items())[:8])
        warnings.warn(
            f"tlu omitted contributions from {sum(positive.values()):,} row(s) "
            f"with positive {head_col} and no species TLU factor: {named}. "
            "Returned TLU covers matched species only. Inspect "
            "attrs['tlu_species_coverage'] for every unsupported label and "
            "head-count category; tlu_factors= accepts explicit own-label factors.",
            TLUCoverageWarning, stacklevel=2)
    contrib = head * weight
    out = pd.DataFrame({'TLU': contrib}).dropna()
    group_by = [n for n in ['t', 'i'] if n in out.index.names]
    if group_by and 'country' in out.index.names:
        group_by = ['country'] + group_by
    result = out.groupby(group_by).sum()
    result.attrs['tlu_species_coverage'] = coverage
    return result


def livestock_engaged(livestock):
    """Household engaged-in-livestock indicator (WB ``livestock`` binary).

    MECHANICAL reduction (GAP 4).  A household is engaged iff it has any row
    in the ``livestock`` roster: ``groupby(['t','i']).any()``.

    Parameters
    ----------
    livestock : pd.DataFrame
        ``livestock`` item feature, grain ``(t, i, animal)``.

    Returns
    -------
    pd.DataFrame
        One boolean ``Livestock`` column indexed by ``(t, i)`` — True for
        every HH present in the roster.

    Notes
    -----
    The WB ``livestock`` column is ``'Yes'``/``'No'``; map this boolean to
    those strings (``.map({True: 'Yes', False: 'No'})``) to compare.  Because
    our roster only contains rows for households that own *something*, every
    HH in the output is True — the ``'No'`` households are those *absent*
    from the roster (present elsewhere in the survey).  An analyst recovers
    the full Yes/No vector by reindexing on
    ``sample.reorder_levels(['t', 'i']).index`` with ``fill_value=False``:
    ``sample()`` is ``(i, t)``, and pandas matches levels by position, so its
    own index gives False everywhere.
    """
    if has_country(livestock):
        return per_country(livestock_engaged, livestock)
    df = livestock
    group_by = [n for n in ['t', 'i'] if n in (df.index.names or [])]
    if not group_by:
        raise ValueError("livestock must have 't' and/or 'i' index levels")
    # Any row present for the HH ⇒ engaged.
    flag = (df.assign(_one=True)
              .groupby(group_by)['_one'].any())
    return flag.to_frame('Livestock').sort_index()


def dependency_ratio(household_roster, *, working_age=(15, 64),
                     age_col='Age'):
    """Household dependency ratio (WB ``hh_dependency_ratio``).

    MECHANICAL reduction (below-the-line, GAP_RANKING Area 3).  Per
    household: ``dependents / working-age members``, where dependents are
    members younger than the working-age band's lower bound or older than its
    upper bound.

    Parameters
    ----------
    household_roster : pd.DataFrame
        ``household_roster`` item feature with an ``Age`` column, indexed by
        at least ``(t, i, pid)``.
    working_age : (int, int), default (15, 64)
        Inclusive ``[lo, hi]`` working-age band.  Members with
        ``lo <= Age <= hi`` are the denominator; everyone else is a
        dependent.  The default 15-64 matches the standard demographic
        definition the WB uses.
    age_col : str, default 'Age'
        Age column name (case-insensitive lookup falls back to lowercase).

    Returns
    -------
    pd.DataFrame
        One float ``Dependency_ratio`` column indexed by ``(t, i)``.
        Households with zero working-age members yield ``inf`` (all
        dependents, no earner) and are DROPPED — the WB column is likewise
        undefined there; an analyst wanting them kept reindexes afterward.

    Notes
    -----
    Reproduces ``hh_dependency_ratio`` (e.g. ETH_ESS1.do:957-961) up to the
    age-bucketing precision of ``Age``.  ``age_handler`` may return a
    fractional ``Age`` when DOB is available, so the band test uses ``<`` /
    ``>`` on continuous ages, not integer bins.
    """
    if has_country(household_roster):
        return per_country(dependency_ratio, household_roster,
                           working_age=working_age, age_col=age_col)
    df = household_roster
    col = age_col if age_col in df.columns else age_col.lower()
    if col not in df.columns:
        raise ValueError(f"household_roster must have an {age_col!r} column")
    lo, hi = working_age

    age = pd.to_numeric(df[col], errors='coerce')
    work = df.assign(
        _dep=((age < lo) | (age > hi)).astype('float'),
        _work=((age >= lo) & (age <= hi)).astype('float'),
    )
    # Members with NaN age contribute to neither count.
    work.loc[age.isna(), ['_dep', '_work']] = np.nan

    group_by = [n for n in ['t', 'i'] if n in (df.index.names or [])]
    if not group_by:
        raise ValueError("household_roster must have 't' and/or 'i' levels")
    g = work.groupby(group_by)[['_dep', '_work']].sum()
    with np.errstate(divide='ignore', invalid='ignore'):
        ratio = g['_dep'] / g['_work']
    ratio = ratio.replace([np.inf, -np.inf], np.nan).dropna()
    return ratio.to_frame('Dependency_ratio').sort_index()


# WFP standard reduced-Coping-Strategies-Index weights, keyed on our
# canonical ``food_coping`` Strategy labels.  Malawi, Burkina Faso and Mali
# field exactly this five-item battery (see e.g.
# ``Malawi/_/data_scheme.yml:162-164``: "a=LessPreferred, b=LimitPortion,
# c=ReduceMeals, d=RestrictAdults, e=BorrowFood").  EPAR's own Malawi rename
# (``Malawi IHS/Malawi IHS Wave 1/EPAR_UW_Malawi_IHS_W1.do:4520-4524``) maps
# hh_h02a..e -> strategy1..5 in EXACTLY that order, each rename line's own
# comment naming its severity weight (1/1/1/3/2); ``:4525`` sums them
# (``rcsi = strategy1 + strategy2 + strategy3 + 3*strategy4 +
# 2*strategy5``), and ``:4519`` cites the coefficients' own source: "Weights
# from The Coping Strategies Index: Field Methods Manual (2008)" -- so the
# weights below are that manual's, read through EPAR's Malawi renaming, not
# an unsourced positional list.
_RCSI_WFP_WEIGHTS = {
    'LessPreferred': 1,
    'BorrowFood': 2,
    'LimitPortion': 1,
    'RestrictAdults': 3,
    'ReduceMeals': 1,
}


def rcsi(food_coping, *, weights=None):
    """Reduced Coping Strategies Index (WFP rCSI; WB/EPAR ``rcsi``).

    MECHANICAL reduction over the ``food_coping`` item table: a weighted sum
    of day-counts across the coping strategies, ``Σ weight[Strategy] ×
    Days``, one score per household-wave.

    Parameters
    ----------
    food_coping : pd.DataFrame
        ``food_coping`` item feature, grain ``(t, i, Strategy)``, with an
        integer ``Days`` column (0-7, days in the past 7 the strategy was
        used).
    weights : dict[str, float], optional
        Strategy label -> weight.  Defaults to :data:`_RCSI_WFP_WEIGHTS`,
        the standard five-strategy WFP formula (``LessPreferred +
        LimitPortion + ReduceMeals + 3×RestrictAdults + 2×BorrowFood``).

        **The strategy set is a property of the questionnaire, not a
        universal constant** -- do not treat the five-term formula as the
        definition.  Ethiopia and Tanzania field an 8-item battery (the
        standard five plus ``LimitVariety`` / ``NoFood`` /
        ``WholeDay``/``WholeDayWithout``: ``Ethiopia/_/ethiopia.py:785-794``,
        ``Tanzania/_/data_scheme.yml:95-98``); Nigeria fields 9
        (``Nigeria/_/nigeria.py`` ``FOOD_COPING_ITEMS``, adding
        ``SleepHungry`` / ``WholeDayNoFood``).  EPAR's OWN Tanzania rCSI is
        an eight-term variant with different weights on the extra items
        (``Tanzania NPS/Tanzania NPS Wave 5/EPAR_UW_Tanzania_NPS_W5.do:2617``,
        ``hh_h02a + hh_h02b + hh_h02c + hh_h02d + 3*hh_h02e + hh_h02f*2 +
        hh_h02g*4 + hh_h02h*4``) -- proof that a wider battery does not
        collapse to the five-term formula by just ignoring the extra
        columns.  The check is symmetric: a ``Strategy`` label present in
        ``food_coping`` but absent from ``weights`` raises
        :class:`ValueError` naming it (never silently scored on just the
        terms it recognises), and a ``weights`` key that names a label
        ``food_coping`` never carries ALSO raises (never silently scored on
        fewer terms than the formula claims -- a country fielding only 4 of
        the 5 standard strategies is equally "not the standard five").  Pass
        an explicit ``weights`` dict naming every label present, and no
        others, for Ethiopia, Tanzania and Nigeria.

    Returns
    -------
    pd.DataFrame
        One float ``rCSI`` column indexed by ``(t, i)``.

    Notes
    -----
    **Missing strategy rows are NEVER filled with zero.** A household using
    a strategy zero days is a valid, STORED response (``Days=0``);
    ``food_coping`` is sparse only where a strategy question went
    unanswered or its response was out-of-domain and dropped.  Evidence:

    - Ethiopia's own wave-builder docstring
      (``Ethiopia/_/ethiopia.py:814-815``): "Rows with a missing Days value
      are dropped (the strategy was not answered for that household)."
    - Nigeria's (``Nigeria/_/nigeria.py:985-987``): "Rows where the day
      count is missing are dropped; a household with all-missing items
      contributes no rows."
    - Malawi's audited row counts (``Malawi/_/CONTENTS.org:24-35``): rows
      are *exactly* 5x each wave's Module-H household count in 2010-11
      (12,271 x 5 = 61,355) and short by a handful in the other three
      waves (6 / 3 / 13 rows) -- the out-of-range day-counts ``malawi.py``
      coerces to NaN and drops (``Malawi/_/malawi.py:1204,1212``), never
      zero-filled.

    So a household present for some weighted strategies and absent for
    another had that strategy UNANSWERED, not zero, and is excluded from
    the score entirely -- never scored on a truncated sum.  Any ``(t, i)``
    missing so much as one of the strategies named in ``weights`` is
    dropped, not imputed.
    """
    if has_country(food_coping):
        # Before the battery check: each country fields its own strategies.
        return per_country(rcsi, food_coping, definitions=('weights',), weights=weights)
    df = food_coping
    names = list(df.index.names or [])
    if 'Strategy' not in names:
        raise ValueError("food_coping must have a 'Strategy' index level")
    if 'Days' not in df.columns:
        raise ValueError("food_coping must have a 'Days' column")
    group_by = [n for n in ['t', 'i'] if n in names]
    if not group_by:
        raise ValueError("food_coping must have 't' and/or 'i' index levels")

    w = dict(_RCSI_WFP_WEIGHTS) if weights is None else dict(weights)

    strategy = df.index.get_level_values('Strategy').astype(str)
    present = sorted(set(strategy))
    unknown = sorted(set(present) - set(w))
    if unknown:
        raise ValueError(
            f"rcsi: unrecognised Strategy label(s) {unknown} in food_coping "
            "-- the five-term WFP formula is not universal (Ethiopia/"
            "Tanzania field an 8-item battery, Nigeria 9; EPAR's own "
            "Tanzania rCSI is an eight-term variant with different "
            "weights). Pass weights= naming every Strategy label present."
        )
    # Symmetric with the check above: a weight naming a Strategy this table
    # never carries is exactly as wrong as an unrecognised Strategy -- the
    # strategy set (and therefore the term count) is a property of the
    # questionnaire, not a default to fall back on for a narrower battery.
    missing = sorted(set(w) - set(present))
    if missing:
        raise ValueError(
            f"rcsi: weights name Strategy label(s) {missing} that food_coping "
            "does not carry at all -- pass a weights= dict matching exactly "
            "the Strategy labels present, not a superset."
        )

    used = list(w)

    days = pd.to_numeric(df['Days'], errors='coerce')
    s = pd.Series(days.to_numpy(), index=df.index)
    wide = s.unstack('Strategy')
    if list(wide.index.names) != group_by:
        # The canonical grain is (t, i, Strategy), but Country.food_coping()
        # arrives with the joined cluster level ``v`` as well, so this branch
        # fires on every real-country call.  ``v`` is one-to-one with
        # (t, i) (measured on Malawi, red-team 2026-09-09), so ``first()``
        # is lossless there; it would not be if a country ever served two
        # rows per (t, i, Strategy), which the canonical schema forbids.
        wide = wide.groupby(level=group_by).first()
    wide = wide.reindex(columns=used)

    # Missing strategy rows mean "not answered" / dropped-invalid (see
    # Notes above) -- exclude the household from the score entirely rather
    # than imputing a zero.
    complete = wide.dropna(how='any')
    weight_vec = pd.Series({k: w[k] for k in used}, dtype=float)
    score = complete[used].mul(weight_vec, axis=1).sum(axis=1)
    return score.to_frame('rCSI').sort_index()


def rcsi_phase(rcsi, *, cutoffs=(3, 18, 42)):
    """WFP rCSI severity phase, in partitioning closed intervals.

    Parameters
    ----------
    rcsi : pd.Series or pd.DataFrame
        rCSI score(s) -- e.g. the ``rCSI`` column returned by :func:`rcsi`.
        When a DataFrame is passed, any ``country`` axis is validated non-null
        and skipped; ``'rCSI'`` is selected if present, otherwise the frame
        must hold a single unambiguous score column.
    cutoffs : (int, int, int), default (3, 18, 42)
        Three ascending cut points splitting the non-negative score line
        into four phases: ``[0, c1]``, ``(c1, c2]``, ``(c2, c3]``,
        ``(c3, inf)``.

    Returns
    -------
    pd.Series
        Ordered categorical (``'Phase 1'`` .. ``'Phase 4'``), same index as
        ``rcsi``.

    Notes
    -----
    Deliberately closed-interval and PARTITIONING -- every real number
    (hence every integer score) lands in exactly one phase.  This avoids a
    real defect in EPAR's own cutoffs
    (``Malawi IHS/Malawi IHS Wave 1/EPAR_UW_Malawi_IHS_W1.do:4530-4531``):
    phase 2 there is ``rcsi <= 18`` and phase 3 is
    ``rcsi > 19 & rcsi <= 42`` -- an ``rcsi`` of exactly 19 satisfies
    neither test and falls in NO phase, even though the phase-3 LABEL one
    line later (``:4535``) claims the range is "(19 - 42)", i.e. the label
    and the test contradict each other.  Here ``cutoffs=(3, 18, 42)``
    default gives ``[0, 3]``, ``(3, 18]``, ``(18, 42]``, ``(42, inf)`` --
    19 lands in the third phase (``(18, 42]``), matching the LABEL EPAR
    intended rather than the gap its test actually produced.
    """
    c1, c2, c3 = cutoffs
    if has_country(rcsi):
        country_codes(rcsi, 'rcsi_phase')
    if isinstance(rcsi, pd.DataFrame):
        if 'rCSI' in rcsi.columns:
            values = rcsi['rCSI']
        else:
            score_cols = [c for c in rcsi.columns if c != 'country']
            if not score_cols:
                raise ValueError("rcsi_phase: DataFrame has no score column")
            if len(score_cols) > 1:
                raise ValueError(
                    f"rcsi_phase: DataFrame has multiple non-country columns {score_cols} "
                    "and no 'rCSI' column; pass a Series or a single-score DataFrame"
                )
            values = rcsi[score_cols[0]]
    else:
        values = rcsi
    values = pd.to_numeric(values, errors='coerce')

    labels = ['Phase 1', 'Phase 2', 'Phase 3', 'Phase 4']
    bins = [-np.inf, c1, c2, c3, np.inf]
    phase = pd.cut(values, bins=bins, labels=labels, ordered=True,
                   right=True)
    phase.name = 'rCSI_phase'
    return phase


def farm_size(plot_features, *, area_col='Area'):
    """Total cultivated/owned plot area per household (WB ``farm_size``).

    MECHANICAL reduction (GAP 6 below-the-line).  Σ plot ``Area`` per
    household over ``plot_features``.

    Parameters
    ----------
    plot_features : pd.DataFrame
        ``plot_features`` item feature, grain ``(t, i, plot_id, ...)``, with
        a plot area column.
    area_col : str, default 'Area'
        Numeric area column to sum.

    Returns
    -------
    pd.DataFrame
        One ``Farm_size`` column indexed by ``(t, i)``: the total in the units
        of ``area_col``.  The default ``Area`` is in hectares in every country
        (``data_info.yml``), so the default total is in hectares.

    Notes
    -----
    Nothing is converted here and ``AreaUnit`` is not read.  ``AreaUnit``
    records the survey's ORIGINAL unit, before the conversion to hectares
    (Tanzania serves hectares beside ``AreaUnit='acres'``), so do not convert
    the total by it (GH #2277).

    WB stores ``farm_size`` repeated per plot on the Plot dataset; this
    returns the HH total once.  Reindex/broadcast to plot grain to compare
    directly.  Plots with NaN/zero area drop from the sum, and so do
    plots given up (``StillHeld`` False), which have no area.  A
    ``plot_id == 'Farm-level'`` row's area is summed with the plots': it is
    area the household holds that no plot row carries (Uganda 2018-19, the
    carried 2015-16 total of parcels whose own rows have none, GH #2126).
    """
    if has_country(plot_features):
        return per_country(farm_size, plot_features, area_col=area_col)
    df = plot_features
    if area_col not in df.columns:
        raise ValueError(f"plot_features must have a {area_col!r} column")
    area = pd.to_numeric(df[area_col], errors='coerce')
    out = pd.DataFrame({'_Area': area})
    out = out[out['_Area'] > 0]
    group_by = [n for n in ['t', 'i'] if n in (df.index.names or [])]
    if not group_by:
        raise ValueError("plot_features must have 't' and/or 'i' levels")
    return (out.groupby(group_by)['_Area'].sum()
               .to_frame('Farm_size').sort_index())


def nb_plots(plot_features):
    """Number of plots per household (WB ``nb_plots``).

    MECHANICAL reduction (GAP 6 below-the-line).  Counts the distinct
    ``plot_id`` (or ``plot``) values per household and wave, so a plot
    described once per season (Tanzania's ``season`` level, GH #2097) counts
    once (ruling S2-Q10, 2026-12-22).  A row whose plot key is missing is
    still counted once, as each such row was before; without a plot level
    the count is of rows.  A plot the household reports it no longer holds
    (``StillHeld`` False) is not counted (GH #2427).

    Parameters
    ----------
    plot_features : pd.DataFrame
        ``plot_features`` item feature, grain ``(t, i, plot_id, ...)``.

    Returns
    -------
    pd.DataFrame
        One integer ``Nb_plots`` column indexed by ``(t, i)``.
        ``attrs['farm_level_excluded']`` is ``{'rows', 'households_lost'}``:
        the ``plot_id == 'Farm-level'`` rows left out, and the households
        that had no other row and so have no count.  Where given-up plots
        were left out, ``attrs['given_up_excluded']`` is
        ``{'plots', 'households_lost'}``.

    Notes
    -----
    The WB Uganda Household dataset leaves ``nb_plots`` empty (the count
    lives implicitly in the Plot table), so for Uganda this is a
    sanity-check on plot multiplicity rather than a column match; other WB
    countries populate ``nb_plots`` directly.

    A ``plot_id == 'Farm-level'`` row is not a plot (``data_info.yml``, the
    ``plot_id`` sentinels: "a count of plots drops every such row"), so it is
    not counted.  Uganda 2018-19 serves one per household whose 2015-16 area
    is carried forward (GH #2126); its parcels are counted on their own rows.

    A household all of whose plots were given up has NO row, not a zero (GH
    #2427): 100 households in Tanzania 2020-21.  This table never serves a 0,
    because a household that lists no plot has no ``plot_features`` row to
    count, so a 0 for these alone would make them differ from every other
    household without land.  To count both as 0, reindex on
    ``sample.reorder_levels(['t', 'i']).index``: ``sample()`` is ``(i, t)``, and
    pandas matches levels by position, so its own index gives 0 everywhere.
    ``StillHeld`` NA (a new plot, no answer, or a survey that does not ask) is
    counted.
    """
    if has_country(plot_features):
        return per_country(nb_plots, plot_features)
    df = plot_features
    names = list(df.index.names or [])
    group_by = [n for n in ['t', 'i'] if n in names]
    if not group_by:
        raise ValueError("plot_features must have 't' and/or 'i' levels")
    farm_key = _resolve_plot_level(names) or _resolve_plot_level(df.columns)
    farm = (np.zeros(len(df), dtype=bool) if farm_key is None
            else pd.Series(_level_or_column(df, farm_key)).eq(_PLOT_FARM_LEVEL)
            .fillna(False).to_numpy(dtype=bool))
    farm_rows, df = df.loc[farm], df.loc[~farm]
    plot = next((n for n in _PLOT_LEVELS if n in names), None)
    gone = _given_up(df, group_by, plot)
    gone_rows, df = df.loc[gone], df.loc[~gone]
    if plot is None:
        count = df.groupby(group_by).size()
    else:
        keys = df.index.to_frame(index=False)[group_by + [plot]]
        unkeyed = keys[plot].isna()
        count = keys[~unkeyed].drop_duplicates().groupby(group_by).size()
        if unkeyed.any():
            count = count.add(keys[unkeyed].groupby(group_by).size(), fill_value=0).astype('int64')
    lost = farm_rows.groupby(group_by).size().index.difference(count.index)
    out = count.to_frame('Nb_plots').sort_index()
    out.attrs['farm_level_excluded'] = {'rows': int(farm.sum()),
                                        'households_lost': int(len(lost))}
    if gone.any():
        lost = gone_rows.groupby(group_by).size().index.difference(count.index)
        out.attrs['given_up_excluded'] = {
            'plots': int(len(gone_rows) if plot is None else
                         len(gone_rows.index.to_frame(index=False)[group_by + [plot]].drop_duplicates())),
            'households_lost': int(len(lost))}
    return out


def _given_up(plot_features, group_by, plot):
    """Rows of the plots a household says it no longer holds (GH #2427).

    ``StillHeld`` is recorded on one season's row, so a plot that is False on
    any row is given up on all of them.  No row where the column is absent.
    Text (a table saved to CSV and read back) is read as the answer it spells;
    any other word raises, because it would otherwise count as not given up.
    """
    if 'StillHeld' not in plot_features.columns:
        return np.zeros(len(plot_features), dtype=bool)
    held = plot_features['StillHeld'].astype('string').str.strip().str.lower()
    unknown = held[~held.isin(['true', 'false', '1', '0', '1.0', '0.0', '', 'nan', 'none', '<na>'])]
    if unknown.notna().any():
        raise ValueError(f"StillHeld has values that are not True, False or missing: "
                         f"{sorted(unknown.dropna().unique())[:5]}")
    gone = held.isin(['false', '0', '0.0']).to_numpy(dtype=bool)
    if plot is None or not gone.any():
        return gone
    keys = plot_features.index.to_frame(index=False)[group_by + [plot]]
    named = keys[plot].notna().to_numpy()
    whole = pd.MultiIndex.from_frame(keys)
    return gone | (named & whole.isin(whole[gone & named]))


# ---------------------------------------------------------------------------
# GH #863 -- the remaining EPAR-parity transforms (WORKPLAN.org Phase 2).
#
# PLACEMENT NOTE: three of the six below (``livestock_sales_value``, ``hdds``,
# ``fcs``) are METHODOLOGY transforms and by classification belong under the
# "Phase 2 -- METHODOLOGY transforms" banner further down.  They sit here, in
# one contiguous block, purely for concurrent-edit hygiene (the harvest_kg
# family and ``median_price_valuation`` were being edited in parallel when
# this landed).  Each docstring carries its own MECHANICAL / METHODOLOGY
# classification -- read that, not the position in the file.
# ---------------------------------------------------------------------------

# Crop-identity level names emitted by the various countries' crop features.
# ``j`` is the canonical name; Uganda, Ethiopia, Tanzania, GhanaLSS, GhanaSPS and
# EthiopiaRHS declare it.  ``crop`` is the other ten: Malawi, Nigeria, Niger,
# Mali, Togo, Benin, Senegal, Burkina Faso, Guinea-Bissau and CotedIvoire
# (measured 2026-11-04, GH #1460).  The two vocabularies are the same axis (both
# the harmonize_crop -> harmonize_food Preferred Label), and ``data_info.yml``'s
# ``level_aliases`` maps ``crop`` onto ``j`` for the ``Feature`` path.  Twin of
# :data:`_PLOT_LEVELS`.
_CROP_LEVELS = ('j', 'crop')

#: The canonical crop-axis level name, ``level_aliases``' target for
#: ``crop_production`` in ``lsms_library/data_info.yml``.  What a transform that
#: promises a ``j`` level puts on its output whichever spelling it was handed.
_CROP_CANONICAL = _CROP_LEVELS[0]


def _canonicalise_crop_level(res, crop_level):
    """Rename ``crop_level`` on ``res``'s index to :data:`_CROP_CANONICAL`.

    Twin of :func:`_canonicalise_plot_level`.  A no-op when the level is
    already canonical or absent.
    """
    if crop_level and crop_level != _CROP_CANONICAL:
        res.index = res.index.rename({crop_level: _CROP_CANONICAL})
    return res


def _resolve_crop_level(names):
    """Return whichever of :data:`_CROP_LEVELS` is present in ``names``.

    Twin of :func:`_resolve_plot_level`: lets a transform group by the crop
    grain regardless of whether the country's feature names its crop level
    ``j`` (Uganda) or ``crop`` (Malawi).  Returns ``None`` when neither is
    present.
    """
    for name in _CROP_LEVELS:
        if name in (names or []):
            return name
    return None


def gross_crop_revenue(crop_production, *, by=None, value_col='Value_sold'):
    """Reported crop SALE revenue per household (EPAR ``value_crop_sales``).

    Sum the sale receipts in ``crop_production.Value_sold`` at the
    ``(t, i)`` grain, or at ``(t, i, crop)`` with ``by='j'``.

    Parameters
    ----------
    crop_production : pd.DataFrame
        ``crop_production`` item feature carrying a reported sale-value
        column.  Grain varies by country: ``(t, i, plot_id, j, u, condition,
        season)`` in Uganda, ``(t, i, plot_id, crop, u)`` in Malawi.
    by : {None, 'j', 'crop'}, optional
        ``None`` (default) reduces all the way to ``(t, i)``.  Any of
        ``'j'`` / ``'crop'`` keeps the crop level, whichever name this
        country uses for it (resolved via :func:`_resolve_crop_level`, so
        ``by='j'`` works on Malawi's ``crop`` level too) -- the output level
        keeps the table's own name.
    value_col : str, default 'Value_sold'
        Reported sale-value column to sum.

    Returns
    -------
    pd.DataFrame
        One ``Gross_crop_revenue`` column, in nominal local currency,
        indexed by ``(t, i)`` (or ``(t, i, <crop level>)``). Supplied country
        labels prepend ``country``, including one country and empty results.

    Notes
    -----
    **This is NOT EPAR's "gross value of crop production", and the two must
    not be compared as if they were.**  EPAR's construct
    (``Uganda UNPS Wave 5/EPAR_UW_Uganda_UNPS_W5.do``, GROSS CROP REVENUE
    section) values the *entire* harvest -- including the share never sold,
    which for a smallholder panel is most of it -- at a median unit price
    imputed from observed sales on a geographic ladder.  That is a
    METHODOLOGY transform, and the library already has it:
    :func:`median_price_valuation`, whose ladder (finest geographic cell
    with >= 10 priced observations, then a national fallback) is the same
    one EPAR and the WB both use.  Compose the two -- value the harvest with
    ``median_price_valuation``, then sum -- to get their quantity.  This
    function sums the supplied receipts. A recorded receipt contributes
    even if its sale lacks the quantity or line coverage needed for a price.

    **No de-duplication, by design (count, never clip).**  Where a country
    attached a household-crop sale total to more than one physical row, a
    plain sum would double-count it.  It does not: measured on the warm
    corpus (2026-09-09), at Uganda's finest key ``(t, i, plot_id, j, season)``
    only 963 of 44,598 groups hold more than one non-zero sale row, and in
    just **37** of those do all rows share ONE ``Value_sold`` -- the
    stamping shape.  926 carry genuinely differing values, which is what
    the instrument implies: UNPS question 6 is compound (how much, in what
    unit, in what condition) and the sale questions ride the SAME record, so
    each condition row carries its own quantity-sold and value-sold
    (``Uganda/_/CONTENTS.org`` §"Harvest condition", and the slot-2 column
    list ``s5bq07a_2`` / ``s5bq08_2``).  Summing across ``u`` / ``condition``
    / ``season`` is therefore correct, and 895 exact ``(t, i, crop)``
    repeats out of 45,592 rows (1.9% of value) are ordinary coincidence --
    two plots of one crop sold in equal quantity for equal money.

    **Each retained household-crop sale contributes once.**
    Where the survey records the sale per household and crop (Malawi,
    Mali 2017-18 and 2021-22, Niger 2014-15 and 2021-22, Nigeria W3-W5, Tanzania,
    Ethiopia), a sale that no harvest row can hold sits on one ``plot_id =
    'Farm-level'`` row (GH #843, #1457), and this sum keeps those rows.  It used to
    be a systematic lower bound: of Malawi's 87,440 ``(t, i, crop)`` groups grown on
    ONE plot, 26.5% carried a sale row, against 2.7% of 19,311 grown on more.

    At either grain, ``sum(min_count=1)`` keeps a reported zero and sums
    the known receipts when some are missing. A group with every receipt
    missing is omitted. An absent group therefore cannot establish that
    the household sold nothing. To see households without a receipt in
    a single country, reindex its household result on
    ``sample.reorder_levels(['t', 'i']).index``.

    A crop the household said it did not sell counts as zero
    (``Sale_response = "gate-no"``, GH #2847; Malawi since GH #2775), so a
    household that sold no crop is listed at zero and lowers the mean. Such
    a zero covers the seasons and modules the table serves. In Malawi
    dry-season sales are not served, so it does not mean the household sold
    no crops.

    **A sale of unknown size (GH #2847, rulings of 2026-12-31).**  Where the
    frame carries ``Sale_response``, a row with no receipt holds a sale of
    unknown size if (:data:`lsms_library.crop_sale_response.UNKNOWN_RULES`)
    its gate says Yes with no amount; its gate is unanswered beside a positive
    harvest; its amount is an unknown-amount code; it records a sold quantity;
    or its crop was harvested and the household holds no sale record for that
    crop.  Every rule applies only in a country and wave where some row carries
    a ``Sale_response``, so a country that does not serve the marker is summed
    as before, alone or pooled.  A group holding one:

    - with known receipts summing to 0 is omitted, as an all-missing group is:
      its revenue is not known to be 0 (registry key
      ``::gross_crop_revenue::zero-beside-unknown-sale-omitted``, whose inputs
      are the sale rows of the households left out);
    - with a positive sum is kept, and that sum is a LOWER BOUND.  Its row
      carries ``Derivation`` =
      ``::gross_crop_revenue::lower-bound-beside-unknown-sale``; the registry
      entry's inputs (``Country(c).derivation_inputs(key)``) are the sale rows
      behind it.

    A "No" on a crop whose harvest was unfinished
    (``gate-no-harvest-unfinished``) is a zero to date and is summed as 0, and
    an unanswered gate with no positive harvest says nothing.
    ``attrs['gross_crop_revenue_unknown']`` counts both kinds per wave
    (``zero_omitted``, ``positive_lower_bound``) and, under ``rules``, each
    group once under the rules its rows take, joined by ``+``.  The result
    has the ``Derivation`` column only where the frame carries
    ``Sale_response`` and ``value_col`` is ``Value_sold``; otherwise the frame
    is summed as before.
    """
    df = _country_index_for_transform(crop_production, 'crop_production')
    if value_col not in df.columns:
        raise ValueError(
            f"crop_production must have a {value_col!r} column")
    names = list(df.index.names or [])
    group_by = [n for n in ['t', 'i'] if n in names]
    if not group_by:
        raise ValueError("crop_production must have 't' and/or 'i' levels")
    if 'country' in names:
        group_by.insert(0, 'country')

    if by is not None:
        if by not in _CROP_LEVELS:
            raise ValueError(
                f"gross_crop_revenue by= must be one of {_CROP_LEVELS} or "
                f"None, got {by!r}")
        crop_level = _resolve_crop_level(names)
        if crop_level is None:
            raise ValueError(
                "crop_production has no crop level to group by (looked for "
                f"{_CROP_LEVELS})")
        group_by = group_by + [crop_level]

    value = pd.to_numeric(df[value_col], errors='coerce')
    out = pd.DataFrame({'Gross_crop_revenue': value})
    total = (out.groupby(group_by, dropna=False)['Gross_crop_revenue']
                .sum(min_count=1)
                .dropna())
    # GH #2847: a zero beside a sale of unknown size is missing; a positive sum
    # beside one is a lower bound and says so on its row.
    from . import crop_sale_response as _sale
    from .crop_sale_response import (COLUMN as _SALE_RESPONSE, LOWER_BOUND_KEY,
                                     UNKNOWN_RULES, unknown_sale_rules)
    counts = lower = None
    if value_col == 'Value_sold' and _SALE_RESPONSE in df.columns:
        rule = pd.Series(unknown_sale_rules(df, value_col=value_col), index=df.index, dtype=object)
        order = {r: k for k, r in enumerate(UNKNOWN_RULES)}
        _join = lambda r: '+'.join(sorted(set(r), key=order.get))  # noqa: E731
        rules = rule.dropna().groupby(group_by, dropna=False).agg(_join).reindex(total.index)
        zero = rules.notna() & total.eq(0)
        # A positive sum is a lower bound only through a rule of LOWER_BOUND_RULES.
        bound = rule[rule.isin(_sale.LOWER_BOUND_RULES)]
        bound = bound.groupby(group_by, dropna=False).agg(_join).reindex(total.index)
        rules = rules.where(zero, bound)
        holds = rules.notna()
        lower = (holds & total.gt(0))[~zero.to_numpy()]
        wave = [n for n in group_by if n in ('country', 't')]
        _k = lambda k: '/'.join(map(str, k)) if isinstance(k, tuple) else str(k)  # noqa: E731
        if wave and len(total):
            def _by_rule(mask):
                out = {}
                for key, c in rules[mask.to_numpy()].groupby(wave + [rules[mask.to_numpy()]]).size().items():
                    out.setdefault(_k(key[:-1] if len(key) > 2 else key[0]), {})[key[-1]] = int(c)
                return out
            positive = holds & total.gt(0)
            counts = {
                'zero_omitted': {_k(k): int(c) for k, c in zero.groupby(wave).sum().items() if c},
                'positive_lower_bound': {_k(k): int(c) for k, c in
                                         positive.groupby(wave).sum().items() if c},
                'rules': {'zero_omitted': _by_rule(zero), 'positive_lower_bound': _by_rule(positive)},
            }
        total = total[~zero.to_numpy()]
    result = total.to_frame('Gross_crop_revenue')
    if lower is not None:
        result['Derivation'] = pd.array(np.where(lower.to_numpy(dtype=bool), LOWER_BOUND_KEY, None),
                                        dtype='string')
    result = result.sort_index()
    if counts is not None:
        result.attrs['gross_crop_revenue_unknown'] = counts
    return result


def livestock_sales_value(livestock, *, price='reported',
                     price_col='ValuePerAnimal',
                      sales_value_col='SalesValue',
                      head_col='HeadSold'):
    """Value of livestock SOLD ALIVE (one term of EPAR's ``livestock_income``).

    **Named for what it returns, not for EPAR's construct.**  EPAR's
    ``livestock_income`` is a NET income over seven terms; this is the
    single ``value_lvstck_sold`` term, a GROSS SALES VALUE, and the function
    name matches its output column ``Livestock_sales_value`` so the call
    site and the column cannot drift apart.  See the Notes for the six terms
    that are missing and why none of them is computable here.

    METHODOLOGY transform.  ``HeadSold x price`` per ``(t, i, animal)``,
    where the price basis is chosen EXPLICITLY by the caller -- because the
    library's per-head value column is not one price concept but two, and
    which one a row carries depends on the country and the wave.

    Parameters
    ----------
    livestock : pd.DataFrame
        ``livestock`` item feature, grain ``(t, i, animal)``, with a
        ``HeadSold`` column.
    price : {'reported', 'sales_value'} or pd.Series, default 'reported'
        The valuation basis.

        - ``'reported'`` -- multiply ``HeadSold`` by ``price_col``
          (``ValuePerAnimal``) AS THE COUNTRY CARRIES IT.  **Read the
          instrument note below before using this**: in most countries that
          is a reservation price, not a transaction price.
        - ``'sales_value'`` -- do not value anything; return the country's
          own reported ``SalesValue`` (gross value of animals sold in the
          recall window).  Where this column exists it is a REPORTED
          number and should be preferred to any construction, exactly as
          ``crop_production.KgFactor`` and ``food_acquired.Quantity_kg`` are
          preferred over inferred factors.  Raises if the country has no
          such column.
        - a ``pd.Series`` -- a caller-supplied per-animal price, indexed by
          ``(t, animal)`` or by ``animal`` alone (e.g. the output of a
          :func:`median_price_valuation`-style ladder over sale
          transactions, which is what EPAR does:
          ``Malawi IHS Wave 1/EPAR_UW_Malawi_IHS_W1.do:3320-3346`` walks
          ea -> ta -> district -> region -> country, adopting each cell's
          weighted median ``price_per_animal`` at N >= 10).  Every
          ``(t, animal)`` with ``HeadSold > 0`` must be priced or a
          ``ValueError`` names the gaps -- no silent partial valuation.
    price_col, sales_value_col, head_col : str
        Column names, overridable for a country that spells them
        differently.

    Returns
    -------
    pd.DataFrame
        Indexed by ``(t, i, animal)`` with

        - ``Livestock_sales_value`` -- value of the head sold, nominal local
          currency.  ADDITIVE over ``animal``: ``groupby(['t','i']).sum()``
          gives the household total.
        - ``ValuationSource`` -- per-row provenance, one of
          ``'reported_per_head'`` / ``'reported_sales_value'`` /
          ``'supplied_price'``.

        Rows whose ``HeadSold`` or price is missing are DROPPED, not zeroed
        (the never-zero-fill rule).  ``HeadSold == 0`` with a price is a
        genuine zero and is KEPT.

    Notes
    -----
    **What this is a term OF, not a replacement for.**  EPAR's
    ``livestock_income`` (``EPAR_UW_Malawi_IHS_W1.do:5959``) is

        ``value_slaughtered + value_lvstck_sold - value_livestock_purchases
        + (milk + eggs + other products + manure sales)
        - (hired labour + fodder + vaccine costs)``

    i.e. a NET income.  This function computes **only** the
    ``value_lvstck_sold`` term (``:3345``).  The other six are not
    computable from our ``livestock`` schema and saying so is the point:

    - *slaughtered* -- no head-slaughtered count in any country's
      ``livestock``;
    - *purchases* -- ``HeadAcquired`` is a head count with no purchase
      value attached;
    - *products* (milk, eggs, manure) and *expenses* (fodder, water,
      vaccines, hired labour) -- no such columns anywhere in the schema.
      ``FINDINGS_taxonomy.org`` (LIVESTOCK INCOME row) records both as
      THEIRS-ONLY at the item layer.  GhanaSPS's ``data_scheme.yml:406-414``
      notes it holds per-species expense and revenue questions that are
      deliberately unwired because they have no canonical home.

    So the returned number is a GROSS SALES VALUE.  Do not label it
    "livestock income" in published output without the six missing terms.

    **The price column is two different questions.**  Per
    ``lsms_library/data_info.yml`` (``Columns: livestock: ValuePerAnimal``),
    both variants are per head, but they are not the same economics:

    - RESERVATION price -- "if you would sell one of the [ANIMAL] today,
      how much would you receive?", reported whether or not anything was
      sold.  **Nigeria** (``s11iq3`` W1-W4, ``s11iq7`` W5 --
      ``Nigeria/_/data_scheme.yml:337-343``), **Malawi** (``ag_r04`` --
      ``Malawi/_/CONTENTS.org:336-344``), **Uganda 2009-10 / 2010-11**
      (``a6aq6``).
    - REALISED average -- "what was, on average, the value of each sold?",
      defined only where the household sold.  **Uganda 2011-12 onward**
      (``a6aq14b`` / ``s6aq14b``), which dropped the sell-today question;
      its non-null rate falls from ~96% to ~21% at that wave and every
      non-null row from then on is conditional on a sale.

    A reservation price is a *willingness-to-accept*, systematically
    unequal to the price a household actually got.  Valuing sales with it
    is a modelling choice, which is why ``price=`` has no silent default
    that hides which one you used.

    **Two countries report the sale value directly and should not be
    constructed at all**: **Ethiopia** (``ls_s8aq60``, "total value of sales
    of [LIVESTOCK] in the last 12 months", ``Ethiopia/_/data_scheme.yml:
    196-206``) and **Mali** (``s4aq24`` / ``s8b1q14``, "valeur brute des
    ventes") carry ``SalesValue`` and no per-head price.  Use
    ``price='sales_value'`` there.  **GhanaSPS has no REPORTED price basis
    at all**: its value question is a HERD total (``HerdValue``, "current
    value of these animals if you sold all of them"), and its revenue
    questions bundle animals with products, so neither ``ValuePerAnimal``
    nor ``SalesValue`` is declared -- deliberately
    (``GhanaSPS/_/data_scheme.yml:406-414``).  It DOES declare ``HeadSold``
    (``:465``, ``optional: true``), so the only basis that works there is a
    caller-supplied ``price=`` Series; neither ``'reported'`` nor
    ``'sales_value'`` will resolve.
    """
    if has_country(livestock):
        return per_country(livestock_sales_value, livestock,
                           data=('price',) if isinstance(price, pd.Series) else (),
                           price=price, price_col=price_col,
                           sales_value_col=sales_value_col, head_col=head_col)
    df = livestock
    if head_col not in df.columns:
        raise ValueError(
            f"livestock must have a {head_col!r} column -- "
            "livestock_sales_value values head SOLD, and a roster without "
            "it carries no sale flow "
            "at all. Fourteen countries declare HeadSold (grep "
            "'^    HeadSold:' over countries/*/_/data_scheme.yml for the "
            "current list); on GhanaSPS it is declared `optional: true`, so "
            "it can be present and all-null in a wave.")
    names = list(df.index.names or [])
    if 'animal' in names:
        animal = pd.Series(
            df.index.get_level_values('animal').astype(str), index=df.index)
    elif 'animal' in df.columns:
        animal = df['animal'].astype(str)
    else:
        raise ValueError("livestock must have an 'animal' level or column")

    head = pd.to_numeric(df[head_col], errors='coerce')

    if isinstance(price, pd.Series):
        source = 'supplied_price'
        wave = (pd.Series(df.index.get_level_values('t'), index=df.index)
                if 't' in names else None)
        pnames = list(price.index.names or [])
        keyed_by_wave = (wave is not None and len(pnames) == 2
                         and set(pnames) == {'t', 'animal'})
        if keyed_by_wave:
            key = pd.MultiIndex.from_arrays(
                [wave.to_numpy(), animal.to_numpy()], names=['t', 'animal'])
            lookup = price.reorder_levels(['t', 'animal'])
            unit = pd.Series(lookup.reindex(key).to_numpy(), index=df.index)
        elif len(pnames) <= 1:
            unit = animal.map(price).astype(float)
        else:
            raise ValueError(
                "livestock_sales_value price= Series must be indexed by "
                f"('t', 'animal') or by 'animal' alone, got {pnames!r}")
        unit = pd.to_numeric(unit, errors='coerce')
        # Symmetric with rcsi's unrecognised-label check: a sale we cannot
        # price is a hole in the aggregate, never a silent omission.
        gaps = unit.isna() & head.notna() & (head > 0)
        if gaps.any():
            missing = sorted(set(
                zip(wave[gaps] if wave is not None else ['?'] * int(gaps.sum()),
                    animal[gaps])))[:10]
            raise ValueError(
                f"livestock_sales_value: {int(gaps.sum())} row(s) with "
                f"{head_col} > 0 have no supplied price; first missing keys "
                f"{missing}. Supply a price for every (t, animal) that sold, "
                "or filter the frame first -- a partial valuation would "
                "under-report the aggregate silently.")
        value = head * unit
    elif price == 'sales_value':
        source = 'reported_sales_value'
        if sales_value_col not in df.columns:
            raise ValueError(
                f"livestock has no {sales_value_col!r} column -- "
                "price='sales_value' returns the country's OWN reported sale "
                "total and cannot be synthesised. Ethiopia and Mali carry it; "
                "Uganda, Malawi and Nigeria carry ValuePerAnimal instead "
                "(use price='reported'); GhanaSPS carries neither.")
        value = pd.to_numeric(df[sales_value_col], errors='coerce')
    elif price == 'reported':
        source = 'reported_per_head'
        if price_col not in df.columns:
            raise ValueError(
                f"livestock has no {price_col!r} column -- price='reported' "
                "needs a per-head value. Ethiopia and Mali report SalesValue "
                "instead (use price='sales_value'); GhanaSPS reports only a "
                "herd total and supports neither.")
        unit = pd.to_numeric(df[price_col], errors='coerce')
        value = head * unit
    else:
        raise ValueError(
            "livestock_sales_value price= must be 'reported', "
            f"'sales_value', or a pd.Series of per-animal prices, got "
            f"{price!r}")

    out = pd.DataFrame({'Livestock_sales_value': value})
    out = out.dropna(subset=['Livestock_sales_value'])
    out['ValuationSource'] = source
    # Canonical (t, i, animal) level order, like every other transform in
    # this block.  The input frame's own order is NOT preserved: warm Malawi
    # arrives as (i, t, animal), and returning that would make a .join() or
    # .reindex() against gross_crop_revenue / crop_diversity -- which build
    # an explicit ['t', 'i'] group list -- silently misalign.
    names = list(out.index.names or [])
    canonical = [n for n in ('t', 'i', 'animal') if n in names]
    if canonical and canonical != names[:len(canonical)]:
        out = out.reorder_levels(canonical + [n for n in names
                                              if n not in canonical])
    return out.sort_index()


# The twelve FAO household dietary-diversity food groups, in the order of
# Table 1 of *Guidelines for Measuring Household and Individual Dietary
# Diversity* (Kennedy, Ballard & Dop, FAO 2011).  These are GROUP NAMES
# only -- the library ships NO item->group mapping, because which of a
# country's `j` labels belong in which group is a per-country curation over
# that country's own `food_items` / `harmonize_food` table, not a constant.
HDDS_GROUPS = (
    'Cereals',
    'White roots and tubers',
    'Vegetables',
    'Fruits',
    'Meat',
    'Eggs',
    'Fish and other seafood',
    'Legumes, nuts and seeds',
    'Milk and milk products',
    'Oils and fats',
    'Sweets',
    'Spices, condiments and beverages',
)

# WFP standard Food Consumption Score weights (WFP VAM, *Food Consumption
# Analysis: Calculation and Use of the Food Consumption Score in Food
# Security Analysis*, Technical Guidance Sheet, 2008), eight groups.
# Condiments are a ninth group carrying weight 0 in that sheet and are
# deliberately NOT included here: a country whose mapping needs them passes
# ``weights={**FCS_WFP_WEIGHTS, 'Condiments': 0.0}`` explicitly, so the
# decision to score a ninth group is visible in the call.
FCS_WFP_WEIGHTS = {
    'Main staples': 2.0,     # cereals AND tubers -- one group in the FCS
    'Pulses': 3.0,
    'Vegetables': 1.0,
    'Fruit': 1.0,
    'Meat and fish': 4.0,
    'Milk': 4.0,
    'Sugar': 0.5,
    'Oil': 0.5,
}


def _resolve_food_groups(groups, canonical, present, *, what):
    """Validate a ``{group: [j, ...]}`` mapping and invert it to ``{j: group}``.

    Shared by :func:`hdds` and :func:`fcs`.  Three checks, all raising:

    1.  The mapping's key set must equal ``canonical`` EXACTLY.  An empty
        list is the way to say "this survey fields nothing in this group" --
        explicitly, which is the point.  (Same symmetric rule as
        :func:`rcsi`: a formula that claims 12 groups and silently scores 9
        is not the formula.)
    2.  **No ``j`` may appear in two groups.**  The mapping is a PARTITION.
        This is not a hypothetical: EPAR's own Tanzania HDDS ``recode``
        (``Tanzania NPS Wave 5/EPAR_UW_Tanzania_NPS_W5.do:2538-2560``)
        assigns itemcode ``704`` to both FRUITS and SWEETS and itemcode
        ``1003`` to both OILS AND FATS and SPICES/CONDIMENTS/BEVERAGES.
        Stata's ``recode`` takes the FIRST matching rule, so 704 silently
        became FRUITS and 1003 silently became OILS -- the second assignment
        never fired, and nothing in the code says so.  A ``dict`` keyed the
        other way round (``{j: group}``) could not even express the defect,
        because Python would dedupe the key; that is why the mapping is
        taken group-first.
    3.  Every ``j`` present in the table must be mapped.  An unmapped item
        would silently deflate the score.  (The converse is NOT checked: a
        mapping may name items a particular slice does not contain -- a
        single-wave or single-region frame legitimately lacks most of a
        175-item vocabulary.)
    """
    if not isinstance(groups, Mapping):
        raise TypeError(
            f"{what}: groups= must be a mapping {{group: [j, ...]}}, got "
            f"{type(groups).__name__}")
    canonical = list(canonical)
    keys = set(groups)
    unknown = sorted(keys - set(canonical))
    missing = sorted(set(canonical) - keys)
    if unknown or missing:
        raise ValueError(
            f"{what}: groups= must name exactly the {len(canonical)} "
            f"groups {canonical}. "
            + (f"Unrecognised: {unknown}. " if unknown else '')
            + (f"Not named: {missing} -- pass an empty list for a group this "
               "survey does not field, rather than omitting it."
               if missing else ''))

    seen = {}
    duplicated = {}
    for group, items in groups.items():
        if isinstance(items, str):
            raise TypeError(
                f"{what}: groups[{group!r}] must be a sequence of j labels, "
                "not a bare string")
        for item in items:
            item = str(item)
            if item in seen and seen[item] != group:
                duplicated.setdefault(item, [seen[item]]).append(group)
            else:
                seen[item] = group
    if duplicated:
        pairs = {k: v for k, v in sorted(duplicated.items())}
        raise ValueError(
            f"{what}: groups= is not a partition -- item(s) {pairs} appear in "
            "more than one food group. EPAR's own Tanzania mapping has "
            "exactly this defect (itemcodes 704 and 1003, W5.do:2538-2560), "
            "and Stata's `recode` silently kept the first assignment. Decide "
            "which group each item belongs to.")

    unmapped = sorted(set(map(str, present)) - set(seen))
    if unmapped:
        shown = unmapped[:15]
        raise ValueError(
            f"{what}: {len(unmapped)} food item(s) present in the table are "
            f"not mapped to any group, e.g. {shown}. An unmapped item is "
            "silently excluded from the score, so the mapping must cover the "
            "table's whole j vocabulary (filter the frame first if you mean "
            "to exclude them).")
    return seen


def _consumed_mask(df, *, what):
    """Boolean: this ``food_acquired`` row records a positive acquisition.

    ``Quantity > 0`` OR ``Expenditure > 0``.  Both are checked because a
    country can record an expenditure with no quantity (a purchase in an
    unrecorded unit) and vice versa (own production).  Measured on the warm
    Malawi ``food_acquired`` (971,531 rows, 2026-09-09): 971,165 rows have
    ``Quantity > 0``, 302 have exactly 0 and 64 are null -- so the mask is
    "essentially every row", and it exists to catch the 366 that are not.
    """
    cols = [c for c in ('Quantity', 'Expenditure') if c in df.columns]
    if not cols:
        raise ValueError(
            f"{what}: food_acquired must carry 'Quantity' and/or "
            "'Expenditure' to establish that an item was acquired at all")
    mask = pd.Series(False, index=df.index)
    for col in cols:
        mask = mask | (pd.to_numeric(df[col], errors='coerce') > 0)
    return mask


def hdds(food_acquired, *, groups):
    """Household Dietary Diversity Score (FAO HDDS; EPAR ``number_foodgroup``).

    METHODOLOGY transform.  Counts how many of the twelve FAO food groups
    (:data:`HDDS_GROUPS`) the household acquired ANY of during the food
    module's recall window.

    Parameters
    ----------
    food_acquired : pd.DataFrame
        ``food_acquired`` item feature, grain ``(t, v, i, j, u, s)``, with
        ``Quantity`` and/or ``Expenditure``.  Rows are counted across ALL
        acquisition sources ``s`` -- purchased, produced, in-kind and other
        are all consumption.
    groups : Mapping[str, Sequence[str]]
        **Required.**  ``{group name: [j label, ...]}`` covering exactly the
        twelve :data:`HDDS_GROUPS` and every ``j`` present in the frame.
        The ``j`` labels are whatever the frame carries -- so if you called
        ``food_acquired(labels='Aggregate')`` they are the country's
        Aggregate labels, and if you did not they are its fine
        ``Preferred Label`` items (Uganda: 175 of them).  See the
        ``labels=`` contract in
        ``.claude/skills/add-feature/food-acquired/aggregate-labels/``.

    Returns
    -------
    pd.DataFrame
        One integer ``HDDS`` column (0-12) indexed by ``(t, i)``.

    Notes
    -----
    **The library ships no default mapping, deliberately.**  Which of a
    country's ``j`` labels is a "vegetable" is a curation over that
    country's own ``food_items`` / ``harmonize_food`` table, and
    ``LEARNINGS.org`` L8 is explicit that EPAR's group mapping is "a
    starting point to re-derive, not copy".  A shipped default would be
    silently wrong for 15 of the 16 food countries.  What IS shipped is the
    group vocabulary and the partition check.

    **Divergences from the FAO construct, both real:**

    1.  *Recall window.*  FAO's HDDS (Kennedy, Ballard & Dop 2011) is a
        **24-hour** recall.  LSMS food modules are typically **7-day**, so
        an HDDS computed here is systematically HIGHER than the FAO number
        and is not comparable to a published FAO HDDS.  EPAR's own variable
        label says so out loud -- "number of food groups individual consumed
        last week" (``W5.do``, HOUSEHOLD'S DIET DIVERSITY SCORE).  The
        window is the country's, not this function's; check the country's
        food module before quoting the score.
    2.  *Acquisition vs. consumption.*  ``food_acquired`` records what
        entered the household.  Where the country's module is a consumption
        recall (Malawi's ``hh_mod_g1``, "consumed in the past 7 days",
        split by source) the two coincide; where it is a pure purchase
        module, food eaten from own stores registers no row and the score is
        a lower bound.  This function cannot tell the difference -- the
        analyst must.

    A household with rows but no positive acquisition scores 0; a household
    with no rows at all is absent from the output (never zero-filled).
    """
    if has_country(food_acquired):
        return per_country(hdds, food_acquired, definitions=('groups',), groups=groups)
    df = food_acquired
    names = list(df.index.names or [])
    if 'j' in names:
        item = pd.Series(df.index.get_level_values('j').astype(str),
                         index=df.index)
    elif 'j' in df.columns:
        item = df['j'].astype(str)
    else:
        raise ValueError("hdds: food_acquired must have a 'j' level or column")
    group_by = [n for n in ['t', 'i'] if n in names]
    if not group_by:
        raise ValueError("hdds: food_acquired must have 't' and/or 'i' levels")

    mapping = _resolve_food_groups(groups, HDDS_GROUPS, set(item),
                                   what='hdds')
    consumed = _consumed_mask(df, what='hdds')

    work = pd.DataFrame({'_group': item.map(mapping),
                         '_any': consumed}).reset_index()
    per_group = work.groupby(group_by + ['_group'], dropna=False)['_any'].any()
    score = per_group.groupby(group_by).sum().astype('int64')
    return score.to_frame('HDDS').sort_index()


def fcs(food_acquired, *, groups, days, weights=None, cap=7):
    """WFP Food Consumption Score (EPAR ``fcs``).

    METHODOLOGY transform.  ``Sigma_g weight[g] x min(days consumed in group
    g, 7)`` per household, over the eight WFP food groups.

    Parameters
    ----------
    food_acquired : pd.DataFrame
        ``food_acquired`` item feature (see :func:`hdds`).
    groups : Mapping[str, Sequence[str]]
        **Required.**  ``{group: [j label, ...]}`` naming exactly the keys of
        ``weights`` (default: the eight :data:`FCS_WFP_WEIGHTS` groups) and
        covering every ``j`` in the frame.  Same partition rules as
        :func:`hdds`.
    days : str
        **Required, and there is deliberately no default.**  Name of the
        column giving the number of days in the past 7 that the item was
        consumed.

        **No country's ``food_acquired`` carries such a column today.**  The
        canonical schema (``lsms_library/data_info.yml``, ``Columns:
        food_acquired``) declares ``Quantity`` / ``Expenditure`` /
        ``Price`` and nothing else, and the only ``Days`` column anywhere in
        the corpus belongs to ``food_coping``.  So ``fcs`` is UNUSABLE on a
        shipped table until a consumption-frequency column is wired, and
        that is the honest state of it -- an FCS is a frequency score, and
        deriving frequency from an acquisition amount would be inventing
        data.  Where the source has the question (Tanzania's
        ``hh_sec_j3.hh_j08``, which EPAR reads at ``W5.do:2574``, is
        currently unwired on our side), wire it as a column and pass its
        name here.
    weights : Mapping[str, float], optional
        Group -> weight.  Defaults to :data:`FCS_WFP_WEIGHTS`.
    cap : int, default 7
        Per-group day cap.  A group's item-days are summed, then capped:
        eating rice on 5 days and maize on 4 is 7 staple-days, not 9.

    Returns
    -------
    pd.DataFrame
        One float ``FCS`` column indexed by ``(t, i)``.

    Notes
    -----
    Follows WFP's Technical Guidance Sheet (2008): sum the days within each
    group, cap the group total at 7, weight, sum.  **EPAR's Tanzania
    implementation diverges from that** and the divergence is worth naming:
    rather than summing cereals and tubers and capping, it blends them
    (``W5.do:2579-2582``) as ``7`` if either is 7, else their sum if either
    is 0, else ``(max + min(sum, 7)) / 2`` -- an averaging rule with no
    citation in the sheet.  It also leaves its item-group 2 unweighted, so
    that group contributes nothing to the score at all.  Neither behaviour
    is reproduced here.

    The score is NOT thresholded into WFP's poor / borderline / acceptable
    bands (21 / 35) by this function -- the same separation as
    :func:`rcsi` / :func:`rcsi_phase`, so an analyst can apply the
    oil-and-sugar-adjusted cutoffs (28 / 42) where the country's diet
    warrants them without recomputing the score.

    Unlike :func:`rcsi`, a group with no rows for a household scores 0 days
    rather than dropping the household: in a 7-day frequency recall, "no
    row" is the instrument's own zero.  That is only true if the country's
    module really is a consumption recall over the whole item list -- see
    :func:`hdds`'s divergence note 2.
    """
    if has_country(food_acquired):
        return per_country(fcs, food_acquired, definitions=('groups', 'weights'),
                           groups=groups, days=days, weights=weights, cap=cap)
    df = food_acquired
    names = list(df.index.names or [])
    w = dict(FCS_WFP_WEIGHTS) if weights is None else dict(weights)
    if not w:
        raise ValueError("fcs: weights= is empty")
    if days is None or days not in df.columns:
        raise ValueError(
            f"fcs: food_acquired has no {days!r} column. The FCS is a "
            "CONSUMPTION-FREQUENCY score and no country's food_acquired "
            "currently carries a days-consumed column (the canonical schema "
            "declares Quantity/Expenditure/Price only; the corpus's only "
            "Days column is food_coping's). Wire the source question -- e.g. "
            "Tanzania hh_sec_j3.hh_j08 -- and pass its name as days=; do not "
            "substitute a quantity.")
    if 'j' in names:
        item = pd.Series(df.index.get_level_values('j').astype(str),
                         index=df.index)
    elif 'j' in df.columns:
        item = df['j'].astype(str)
    else:
        raise ValueError("fcs: food_acquired must have a 'j' level or column")
    group_by = [n for n in ['t', 'i'] if n in names]
    if not group_by:
        raise ValueError("fcs: food_acquired must have 't' and/or 'i' levels")

    mapping = _resolve_food_groups(groups, list(w), set(item), what='fcs')

    work = pd.DataFrame({
        '_group': item.map(mapping),
        '_days': pd.to_numeric(df[days], errors='coerce'),
    }).reset_index()
    work = work.dropna(subset=['_days'])
    per_group = (work.groupby(group_by + ['_group'], dropna=False)['_days']
                     .sum(min_count=1)
                     .clip(upper=cap))
    weight_vec = pd.Series(
        per_group.index.get_level_values('_group').map(w).to_numpy(),
        index=per_group.index, dtype=float)
    contrib = per_group * weight_vec
    score = contrib.groupby(group_by).sum(min_count=1).dropna()
    return score.to_frame('FCS').sort_index()


#: Countries whose ``plot_inputs`` and ``plot_features`` share a complete land
#: key, so ``fertilizer_rate(on='parcel')`` joins it whole rather than cutting
#: the area side at its first ``_``.  Ethiopia is ``holder_parcel_field`` and
#: Malawi ``garden_plot`` (GH #1110).  Mali, Niger and Burkina_Faso are the
#: EHCVM ``field_parcel`` key, ``{s16aq02}_{s16aq03}``, on both the s16a parcel
#: inputs and ``plot_features`` (GH #1696; ruling @ligon 2026-12-11, R17 a,
#: following #1460's yield precedent).  This function's own list, not
#: :data:`_YIELD_LITERAL_LAND_COUNTRIES`: that one also holds Senegal and
#: CotedIvoire, whose ``plot_inputs`` keys the ruling did not cover.
_FERTILIZER_LITERAL_LAND_COUNTRIES = frozenset({
    'Ethiopia', 'Malawi', 'Burkina_Faso', 'Mali', 'Niger',
})


def fertilizer_rate(plot_inputs, plot_features, *, nutrient='N',
                    area_col='Area', volume_as_mass=True, on='parcel'):
    """Fertilizer applied per unit plot area (EPAR "rate of fertilizer
    application").

    MECHANICAL reduction.  Divides a per-plot fertilizer mass by that plot's
    area, on the same land grain -- the same grain-bridge shape as
    :func:`yield_kg`.

    Parameters
    ----------
    plot_inputs : pd.DataFrame
        ``plot_inputs`` item feature (see :func:`nitrogen_kg`): an
        ``input`` level, a ``Quantity`` and a unit ``u``.
    plot_features : pd.DataFrame
        ``plot_features`` item feature, grain ``(t, i, plot_id, ...)``,
        carrying ``Area`` -- **hectares, per the canonical schema**
        ("plot area in hectares (canonical unit)",
        ``lsms_library/data_info.yml``, ``Columns: plot_features: Area``).
        So the returned rate is kg/ha wherever the country honours that.
    nutrient : {'N', 'product'}, default 'N'
        - ``'N'``: numerator is :func:`nitrogen_kg` -- kilograms of
          NITROGEN, i.e. product kg times the nutrient share of
          :data:`_NITROGEN_CONTENT`.  Output column
          ``Nitrogen_kg_per_ha``.  Where the numerator rests on an assumed
          share (the literal EHCVM DAP catch-all, GH #1696), the result
          carries :func:`nitrogen_kg`'s ``attrs['nitrogen_assumed_share']``
          as is: it counts the numerator's rows, before the land join.  It
          does NOT carry ``attrs['nitrogen_partial_plots']`` (ruling G11):
          a rate whose numerator omits a fertilizer line is not flagged
          here; read the record off :func:`nitrogen_kg` itself.
        - ``'product'``: numerator is raw fertilizer PRODUCT kg -- the same
          rows, same unit conversion, N-share forced to 1.0.  Output column
          ``Fertilizer_kg_per_ha``.  Note this covers the INORGANIC
          vocabulary only: ``_NITROGEN_CONTENT``'s keys are the nutrient
          classes (nitrate / phosphate / potash / mixed), the product
          names (urea, CAN, SA, DAP, NPK, TSP, SSP, MOP), four cited
          grades (Ethiopia NPS, Malawi D Compound, GH #867; Malawi NPK
          23:21:0+4S, GH #1106; Niger NPK 15-15-15, GH #1445) and the
          literal EHCVM ``DAP et autres engrais inorganiques`` (GH #1696),
          whose product kilograms count here as a relabelled ``DAP``'s do;
          no share is assumed on this basis, so nothing is recorded --
          manure and other organic inputs are
          refused a key (GH #867) and contribute nothing to either basis.
    area_col : str, default 'Area'
        Plot-area column in ``plot_features``.
    volume_as_mass : bool, default True
        Forwarded to :func:`nitrogen_kg`'s unit->kg conversion.  By default a
        litre of product counts as a kilogram, so a liquid fertilizer row
        enters the rate 1:1; ``False`` leaves volume rows out of the
        numerator.  The default is kept by ruling (@ligon 2026-12-19, GH #2122
        U5 (ii)); see :func:`nitrogen_kg`.
    on : {'parcel', 'plot'}, default 'parcel'
        Land-key mode to join the two features on. The default mode NAME
        matches :func:`yield_kg` for compatibility with the original Uganda
        bridge. The native-key dispatch below is this function's own list,
        :data:`_FERTILIZER_LITERAL_LAND_COUNTRIES`; :func:`yield_kg` has its
        own, which also holds Senegal and CotedIvoire
        (:data:`_YIELD_LITERAL_LAND_COUNTRIES`). Originally,
        with ``on='plot'`` as the default, ``fertilizer_rate(Uganda)``
        returned an EMPTY frame and said nothing (see
        :class:`PlotGrainMismatchWarning`).

        - ``'parcel'`` (default): reconcile the two plot vocabularies using
          the existing parcel helpers. Uganda needs this bridge:
          ``{hhid}-{parcel}-{plot}`` on the
          ag modules vs. ``{parcel}_{suffix}`` on ``plot_features``, which
          share no literal key at all -- 0 rows on ``'plot'``, 509 on
          ``'parcel'`` (historical counts). Ethiopia and Malawi already
          share literal field/plot keys, respectively ``holder_parcel_field``
          and ``garden_plot``, and so do Mali, Niger and Burkina_Faso, whose
          EHCVM s16a parcel inputs carry ``plot_features``' own
          ``{s16aq02}_{s16aq03}`` key (GH #1696, ruling 2026-12-11; the
          ``Farm-level`` s16b rows have no land key and get no rate). Their
          pre-EHCVM waves serve no ``plot_features`` area, so they gain no
          rate. For these countries this mode preserves the
          FULL key on both sides, retaining each field/plot's own area;
          it does not aggregate to holder, parcel or garden. The output level
          remains named ``parcel`` for compatibility. Country labels on both
          frames select this vocabulary per row; without labels, matching
          scalar ``attrs['country']`` on both operands select it. Missing or
          conflicting scalar metadata retains the legacy parcel-helper policy.
          Attrs never override labelled countries or supply country identity.
        - ``'plot'``: join the literal plot key verbatim.  Use where the two
          features are known to share a vocabulary and the parcel
          extraction would be wrong.

          **Frames without country provenance** (GH #1485; ruling @ligon
          2026-12-11, R19 a: no automatic recovery).  A frame built by hand,
          or one whose ``attrs`` a disagreeing merge or concat emptied (the
          pandas rule: ``attrs`` survive only when every input agrees),
          carries no country label and no paired ``attrs['country']``, so
          ``'parcel'`` takes the legacy parcel-helper route, which cuts the
          area key at its first ``_`` and leaves the input key whole.  For
          the full keys of the literal-key countries above, that usually
          joins nothing and warns :class:`PlotGrainMismatchWarning` (empty
          for a whole cell, or the cell named in the nonempty warning);
          where one plot's whole key equals another's first token (a plot
          ``1`` beside ``1_2``) it can join the wrong area without a
          warning.  Nothing is inferred from the shape of a key or from a
          match count.  If you know both operands carry the same complete
          plot key, pass ``on='plot'``; otherwise restore the provenance --
          read both from one ``Country`` (whose frames carry
          ``attrs['country']``), keep ``Feature``'s ``country`` level, or
          set ``attrs['country']`` on BOTH operands.

    Returns
    -------
    pd.DataFrame
        One column -- ``Nitrogen_kg_per_ha`` or ``Fertilizer_kg_per_ha``,
        named for the numerator so the basis cannot be lost -- indexed by
        ``(t, i, plot_id)`` (or ``(t, i, parcel)`` for ``on='parcel'``).
        If both inputs carry a ``country`` index level or column, country
        is retained as the first grouping, joining and output level, even
        for one country or empty results. Country labels must be non-null;
        country on only one input is refused. Index labels take precedence
        over a redundant column; attrs alone do not supply country.

    Notes
    -----
    Divergences from EPAR's rate, both in the denominator and the
    numerator, and neither is a bug on either side:

    - *Denominator.*  EPAR's is hectares **planted**, itself imputed as
      parcel area times a reported planted share ("Plot area size = Parcel
      area size x (planted share)", its readme).  Ours is the plot area the
      instrument reported and the country converted to hectares
      (``plot_features.Area``, ``required``).  A plot only partly planted
      therefore gets a LOWER rate here than in EPAR's table.
    - *Numerator.*  EPAR's rate is over fertilizer PRODUCT; the WB
      harmonised panel's ``nitrogen_kg`` is over the nutrient.  Hence
      ``nutrient=``, with no default that hides which one you got.
    - Inherits :func:`nitrogen_kg`'s unit-conversion coverage caveat (only
      metric-named ``u`` rows convert) and its class-nominal N shares, so
      on a country recording nutrient class rather than product the rate is
      a nominal, not a measured, nitrogen figure.

    Plots with fertilizer but zero, missing or nonfinite summed area are
    dropped. An infinite area must not produce a zero rate. A nonempty
    result warns when an entire eligible
    ``(country, t)`` cell has rows on both sides but no matching land join.
    This discloses whole-cell omissions; unmatched plots within a surviving
    cell are outside this diagnostic. No keys or rates are repaired. Callers
    who know both complete plot vocabularies agree may explicitly use
    ``on='plot'``. For the documented literal-key route
    (:data:`_FERTILIZER_LITERAL_LAND_COUNTRIES`), preserve known country
    provenance on both operands. The
    ``plot_id='Farm-level'`` sentinel is not a land key on either side. It
    gets no rate and is never added to a plot's; do not sum it with the
    plot rows of the same household either (overlapping reports, GH #1696).
    """
    if nutrient not in {'N', 'product'}:
        raise ValueError(
            f"fertilizer_rate nutrient= must be 'N' or 'product', got "
            f"{nutrient!r}")
    if on not in {'plot', 'parcel'}:
        raise ValueError(
            f"fertilizer_rate on= must be 'plot' or 'parcel', got {on!r}")

    # GH #1160 / ledger sections 2-4: country is part of both land keys.
    # Validate identity before nutrient or positive-area filtering. The
    # numerator's existing helper validates its own non-null country labels.
    input_country = _level_or_column(plot_inputs, 'country')
    area_country = _level_or_column(plot_features, 'country')
    if (input_country is None) != (area_country is None):
        raise ValueError(
            "fertilizer_rate: country labels must be present on both "
            "plot_inputs and plot_features, or absent from both")
    if area_country is not None and _has_null_or_blank_country(area_country):
        raise ValueError(
            "fertilizer_rate: plot_features country labels must be non-null and non-blank")

    if nutrient == 'N':
        num = nitrogen_kg(plot_inputs, volume_as_mass=volume_as_mass)
        num_col, out_col = 'Nitrogen_kg', 'Nitrogen_kg_per_ha'
    else:
        # Same rows, same conversion, nutrient share forced to one: this is
        # a REUSE of nitrogen_kg's machinery, not a second implementation of
        # the unit conversion.
        num = nitrogen_kg(plot_inputs,
                          nitrogen_content={k: 1.0 for k in _NITROGEN_CONTENT},
                          volume_as_mass=volume_as_mass)
        num = num.rename(columns={'Nitrogen_kg': 'Fertilizer_kg'})
        num_col, out_col = 'Fertilizer_kg', 'Fertilizer_kg_per_ha'
    # GH #1696: the N numerator's record of an assumed share, if any; the
    # product basis applies none, so this is absent there.
    assumed = num.attrs.get('nitrogen_assumed_share')

    num = num.reset_index()
    num_key = _resolve_plot_level(num.columns)
    if num_key is None:
        raise ValueError(
            "fertilizer_rate: the fertilizer numerator has no 'plot_id' level "
            "to join area on")

    # Preserve accepted area keys in columns. Only remove a redundant
    # country column when the index is the authoritative identity source.
    pf = plot_features
    if 'country' in pf.index.names and 'country' in pf.columns:
        pf = pf.drop(columns='country')
    pf = pf.reset_index()
    plot_key = _resolve_plot_level(pf.columns)
    if plot_key is None:
        raise ValueError(
            "plot_features must carry a 'plot_id' (or legacy 'plot') level")
    if area_col not in pf.columns:
        raise ValueError(f"plot_features must have a {area_col!r} column")

    # Household reports are not a plot on either operand, even if a
    # caller labels a positive area with the same structural sentinel.
    num = num.loc[~num[num_key].isin([_PLOT_FARM_LEVEL])]
    pf = pf.loc[~pf[plot_key].isin([_PLOT_FARM_LEVEL])]
    base = [k for k in ['country', 't', 'i']
            if k in num.columns and k in pf.columns]

    if on == 'parcel':
        # GH #1110 / ledger §§3–4: these countries' producers already
        # share a complete field/plot identity. An underscore is part of
        # that identity, not evidence for a coarser join. Explicit row labels
        # take precedence over scalar metadata (GH #1160). GH #1696 (R17 a)
        # added the three ISA EHCVM countries.
        literal_countries = _FERTILIZER_LITERAL_LAND_COUNTRIES
        native_country = plot_inputs.attrs.get('country')
        feature_country = plot_features.attrs.get('country')
        if (not isinstance(native_country, str)
                or not isinstance(feature_country, str)
                or native_country != feature_country):
            native_country = None
        num_countries = (num['country'] if input_country is not None
                         else [native_country] * len(num))
        area_countries = (pf['country'] if area_country is not None
                          else [native_country] * len(pf))
        num['_land'] = [
            str(p) if country in literal_countries else _parcel_from_crop_plot(p, i)
            for p, i, country in zip(num[num_key],
                                    num['i'] if 'i' in num.columns
                                    else [''] * len(num), num_countries)
        ]
        pf['_land'] = pd.Series([
            str(p) if country in literal_countries else _parcel_from_feature_plot(p)
            for p, country in zip(pf[plot_key], area_countries)
        ], index=pf.index, dtype=str)
    else:
        num['_land'] = num[num_key].astype(str)
        pf['_land'] = pf[plot_key].astype(str)

    # Keep the parcel comprehension's string key type with no eligible
    # numerator, including an anonymous input containing only Farm-level.
    if num.empty:
        num['_land'] = num['_land'].astype(str)

    keys = base + ['_land']
    fert = num.groupby(keys, dropna=False)[num_col].sum().reset_index()

    pf['_Area'] = pd.to_numeric(pf[area_col], errors='coerce')
    pf = pf[pf['_Area'] > 0]
    area = pf.groupby(keys, dropna=False)['_Area'].sum().reset_index()

    merged = fert.merge(area, on=keys, how='inner')
    if len(merged) == 0 and len(fert) and len(area):
        # Silent emptiness is the failure this guard exists for: both sides
        # have rows, the inner merge matched none, and the result is a
        # correctly-shaped frame with nothing in it.
        if 'country' in base:
            warnings.warn(
                f"fertilizer_rate(on={on!r}): the {len(fert):,} fertilizer "
                f"country/land key(s) and the {len(area):,} area country/land "
                "key(s) have NO value in common, so the result is empty. "
                "Check both country labels and land vocabularies. Examples "
                f"-- fertilizer: {list(fert[keys].head(3).itertuples(index=False, name=None))}; "
                f"area: {list(area[keys].head(3).itertuples(index=False, name=None))}.",
                PlotGrainMismatchWarning, stacklevel=2)
        else:
            warnings.warn(
                f"fertilizer_rate(on={on!r}): the {len(fert):,} fertilizer land "
                f"key(s) and the {len(area):,} area land key(s) have NO value in "
                "common, so the result is empty. The two features use different "
                "plot vocabularies -- e.g. Uganda's ag modules key plots "
                "'{hhid}-{parcel}-{plot}' while plot_features keys them "
                f"'{{parcel}}_{{suffix}}'. Examples -- fertilizer: "
                f"{sorted(map(str, fert['_land'].unique()))[:3]}; area: "
                f"{sorted(map(str, area['_land'].unique()))[:3]}. Try "
                f"on={'plot' if on == 'parcel' else 'parcel'!r}.",
                PlotGrainMismatchWarning, stacklevel=2)
    # Diagnose the existing land join, not subsequent finite-rate filtering.
    # Anonymous labels may use paired agreed provenance for this message only;
    # the helper must never borrow a one-sided/conflicting original attr.
    lost_cells = []
    if not merged.empty and 't' in base:
        context = pd.DataFrame()
        input_label = plot_inputs.attrs.get('country')
        area_label = plot_features.attrs.get('country')
        if (isinstance(input_label, str) and isinstance(area_label, str)
                and input_label == area_label):
            context.attrs['country'] = input_label
        lost_cells = _waves_joining_nothing(fert, area, merged, context, pf)
    # Invalidate the complete denominator, not individual positive area
    # rows. An infinite member or an overflowed sum cannot yield a rate.
    denominator = merged['_Area']
    with np.errstate(divide='ignore', invalid='ignore'):
        merged[out_col] = merged[num_col] / denominator.where(np.isfinite(denominator))
    merged = merged.replace([np.inf, -np.inf], np.nan).dropna(subset=[out_col])
    if not merged.empty and lost_cells:
        warnings.warn(
            f"fertilizer_rate(on={on!r}): {len(lost_cells)} eligible "
            f"(country, t) cell(s) have no matching country/household/land "
            f"keys: {lost_cells!r}. They have fertilizer and positive-area "
            "rows on both sides but contribute no rates to this nonempty "
            "result. Check both operands' country provenance and land-key "
            "vocabularies; None denotes anonymous country identity.",
            PlotGrainMismatchWarning, stacklevel=2)
    # `on=` is a MODE string, not a level name: the emitted level is the
    # canonical `plot_id` (or `parcel`).
    land_name = 'parcel' if on == 'parcel' else _PLOT_CANONICAL
    out = merged.rename(columns={'_land': land_name})
    out = out.set_index(base + [land_name])[[out_col]].sort_index()
    if assumed:
        out.attrs['nitrogen_assumed_share'] = assumed
    return out


def _without_redundant_farm_level(flat, crop_level, plot_level):
    """Drop each ``Farm-level`` row whose household has a plot row of that crop.

    ``flat`` is a reset-index ``crop_production``.  Multi-plot sales are served
    on ``plot_id = 'Farm-level'`` (GH #843, #1457: Malawi, Mali 2017-18 and 2021-22,
    Niger 2014-15 and 2021-22, Nigeria W3-W5, Tanzania, Ethiopia), so such
    a row repeats a crop the household already reports on a plot and is not a
    further occurrence of it.  A ``Farm-level`` row with no plot row of its crop
    is kept, because it is the only record of that crop: all of GhanaLSS
    1987-88/1988-89, and the few Nigeria sales whose crop has no plot row.  A
    row with a null ``plot_id`` is not ``Farm-level`` and counts as a plot row.
    """
    keys = [n for n in ['country', 't', 'i', crop_level] if n in flat.columns]
    farm = flat[plot_level].astype('object').eq(_PLOT_FARM_LEVEL).to_numpy(dtype=bool)
    if not farm.any():
        return flat
    plotted = pd.MultiIndex.from_frame(flat.loc[~farm, keys])
    redundant = pd.MultiIndex.from_frame(flat[keys]).isin(plotted)
    return flat[~(farm & redundant)]


def crop_diversity(crop_production, *, weight='count', value_col='Value_sold'):
    """Shannon crop-diversity index per household (EPAR ``sdi``).

    METHODOLOGY transform.  ``H = -Sigma_c p_c ln p_c`` over the crops a
    household grew, where ``p_c`` is crop ``c``'s share of whatever
    ``weight`` says the shares are shares OF.  No basis reads a kilogram, so
    the ``survey_kg`` rung and ``Quantity_kg`` move nothing here (GH #1436).

    Parameters
    ----------
    crop_production : pd.DataFrame
        ``crop_production`` item feature, with a crop level named ``j`` or
        ``crop`` (resolved by :func:`_resolve_crop_level`).
    weight : {'count', 'value', 'area'}, default 'count'
        What the shares are taken over.

        - ``'count'`` -- **the only basis available in every country.**
          ``p_c`` is crop ``c``'s share of the household's crop
          OCCURRENCES, an occurrence being one distinct combination of the
          land and season levels the table carries: ``(plot, season)`` in
          Uganda, ``(plot,)`` in Malawi, falling back to raw rows only if
          the table has neither.  De-duplicating to that grain is
          load-bearing, not tidiness: ``crop_production`` carries one row
          per ``(u, condition)`` as well, so counting raw rows would score
          a maize crop reported in two conditions as twice the maize.  A
          ``plot_id = 'Farm-level'`` row counts only where the household has
          no plot row of that crop, and an ``unknown_plot`` row does not count
          at all (see Notes).
        - ``'value'`` -- ``p_c`` is crop ``c``'s share of the household's
          reported ``Value_sold``.  **Covers SOLD output only**, so a
          household that sold one crop and ate three scores ``H = 0``:
          maximally specialised on the sales margin, which is a real fact
          about the household but is NOT its cropping diversity.  Use it as
          a marketing-concentration measure, not as a substitute for the
          area basis.
        - ``'area'`` -- raises :class:`NotImplementedError`.  See below.

    value_col : str, default 'Value_sold'
        Column used when ``weight='value'``.

    Returns
    -------
    pd.DataFrame
        One float ``Crop_diversity`` column indexed by ``(t, i)``,
        non-negative, in NATS (natural log). Supplied country labels prepend
        ``country``, including one country and empty results. A household
        growing one crop scores exactly 0.

    Raises
    ------
    NotImplementedError
        For ``weight='area'``.  The area basis needs per-crop area PLANTED,
        and ``crop_production`` carries no such column in any country -- no
        ``AreaShare``, no ``Area_planted`` (``LEARNINGS.org`` L8 and the
        taxonomy's item-gap list record this).  ``plot_features.Area`` is
        the whole plot's area, not crop ``c``'s share of it, and splitting
        it evenly across the plot's crops would MANUFACTURE the shares the
        index is made of -- on an intercropped plot the even split is the
        maximum-diversity answer by construction.  The fix is a column
        (per-crop planted area or share), not a transform.

    Notes
    -----
    **Sign.**  EPAR's ``sdi`` is ``Sigma p ln p`` -- it never negates
    (``Uganda UNPS Wave 5/EPAR_UW_Uganda_UNPS_W5.do:3603,3617``), so its
    published index is NON-POSITIVE and equals ``-H``.  Ours is the
    conventional Shannon ``H >= 0``.  Compare as ``sdi == -Crop_diversity``,
    or a reader will think one of the two is broken.

    **Basis.**  EPAR weights by area PLANTED (``area_plan``), dropping rows
    with zero planted area -- which, its own comment notes, silently
    excludes permanent/tree crops unless they are a plot's only crop.  That
    weight is refused here rather than approximated (see ``weight='area'``
    above).

    **What one "occurrence" is, stated exactly, because it is easy to
    misread.**  The ``'count'`` basis takes shares over distinct
    ``(t, i, crop, <plot level>, season)`` tuples -- so a crop grown on
    three plots DOES contribute three terms, exactly as in EPAR's plot-crop
    row basis.  What is de-duplicated away is only the ``u`` / ``condition``
    multiplicity WITHIN one land-season unit (a maize harvest reported in
    two conditions is one occurrence, not two).  It is NOT an index over
    distinct crops: a household growing maize on four land-season units and
    beans on one scores ``H = 0.5004``, not ``ln 2 = 0.6931``.  Pinned by
    ``tests/test_863_transforms.py::
    test_crop_diversity_count_separates_plots_and_seasons``.

    **How ``Farm-level`` rows count (GH #1469).**  These household-level
    records are not allocated to an individual plot.  They can carry a sale,
    a harvest, or both (PR #1644).  The ``'count'`` basis excludes a
    ``Farm-level`` row when another surviving row records that crop outside
    ``Farm-level`` for the same household and wave (and country, if supplied).
    It does not inspect harvest quantities or sale values.  This avoids
    counting a sale-only duplicate as another plot.  Otherwise a
    ``Farm-level`` row can count.  This retains harvests from Mali's off-plot
    EAC-I tree roster (GH #1476) and the household-grain crop records of
    GhanaLSS 1987-88 and 1988-89, which do not report harvest quantities.
    A sale-only record can also count when it is the only evidence of the
    crop.  In Ethiopia W1 (2011-12) that includes some crops from section 11
    and tree crops from section 12 whose harvests are not served (GH #1570).
    The ``'value'`` basis does not apply this filter and uses positive sale
    value.

    The current ``crop_production`` producers with these household-level
    rows are Benin, Burkina Faso, Cote d'Ivoire, Ethiopia, GhanaLSS, Malawi,
    Mali, Niger, Nigeria, Tanzania, and Togo (GH #843, #1457, #1697, #1436,
    #1437, and #1476).

    Earlier measurements are historical, not current row or household
    counts.  Treating Mali 2021-22's 70 sale rows as another land unit moved
    50 of 2,857 household scores (mean H 0.6435 vs. 0.6448, GH #1469).
    The older Nigeria W3-W5 comparison (GH #843, before #1433) reported
    2,303 sale rows and 1,572 affected households.  A blanket exclusion
    would have removed all 37,280 GhanaLSS rows in the GH #1469 comparison.

    **An ``unknown_plot`` row is not an occurrence (GH #1460).**  Each distinct
    plot counts once, and such a row names no plot: two of them may be one plot
    or two.  The ``'count'`` basis leaves them out, before the ``Farm-level``
    rule, so they cannot make a ``Farm-level`` row redundant.  A null plot
    key is not either sentinel.  A household with no other crop row then
    has no score.  Reported in
    ``result.attrs['unknown_plot_excluded']`` as ``{'rows', 'households_lost'}``:
    Uganda 403 rows, 173 of 16,561 households move and 6 are lost; Malawi 41
    rows, 22 of 36,682 move and 3 are lost.  The ``'value'`` basis keeps them,
    because a sale share has no land key.

    **Not comparable across countries on the ``'count'`` basis.**  The
    occurrence key uses whichever of the land and season levels the
    country's ``crop_production`` carries -- ``(plot, season)`` for Uganda,
    ``(plot,)`` for Malawi, which has no ``season`` level at all.  A Uganda
    household with an asymmetric crop mix across its two seasons therefore
    scores differently from an otherwise identical Malawi household, purely
    because one instrument records a season and the other does not.  On a
    cross-country :class:`~lsms_library.feature.Feature` frame, compare
    within a country, or use ``weight='value'`` (whose shares have no land
    or season key) and accept its sold-only bias.
    """
    if weight not in {'count', 'value', 'area'}:
        raise ValueError(
            "crop_diversity weight= must be 'count', 'value' or 'area', got "
            f"{weight!r}")
    df = _country_index_for_transform(crop_production, 'crop_production')
    names = list(df.index.names or [])
    crop_level = _resolve_crop_level(names)
    if crop_level is None:
        raise ValueError(
            f"crop_production has no crop level (looked for {_CROP_LEVELS})")
    group_by = [n for n in ['t', 'i'] if n in names]
    if not group_by:
        raise ValueError("crop_production must have 't' and/or 'i' levels")
    if 'country' in names:
        group_by.insert(0, 'country')

    if weight == 'area':
        raise NotImplementedError(
            "crop_diversity(weight='area') needs a per-crop planted AREA and "
            "crop_production carries none in any country -- there is no "
            "AreaShare / Area_planted column in the canonical schema. "
            "plot_features.Area is the whole plot's area, and splitting it "
            "evenly across a plot's crops would manufacture the very shares "
            "the index measures. Use weight='count' (available everywhere), "
            "or wire a planted-area column first.")

    flat = df.reset_index()
    unknown_excluded = None
    if weight == 'value':
        if value_col not in flat.columns:
            raise ValueError(
                f"crop_production must have a {value_col!r} column for "
                "weight='value'")
        flat['_w'] = pd.to_numeric(flat[value_col], errors='coerce')
        flat = flat[flat['_w'] > 0]
        share_of = flat.groupby(group_by + [crop_level],
                               dropna=False)['_w'].sum(min_count=1)
    else:
        plot_level = _resolve_plot_level(names)
        if plot_level is not None:
            unknown = flat[plot_level].astype('object').eq(
                _PLOT_UNKNOWN).to_numpy(dtype=bool)
            households = flat[group_by].drop_duplicates()
            flat = flat[~unknown]
            unknown_excluded = {
                'rows': int(unknown.sum()),
                'households_lost': len(households) - len(
                    flat[group_by].drop_duplicates()),
            }
            flat = _without_redundant_farm_level(flat, crop_level, plot_level)
        occurrence = [n for n in [plot_level, 'season']
                      if n is not None and n in flat.columns]
        if occurrence:
            dedup = flat.drop_duplicates(
                subset=group_by + [crop_level] + occurrence)
        else:
            dedup = flat
        share_of = dedup.groupby(group_by + [crop_level],
                                 dropna=False).size().astype(float)

    share_of = share_of.dropna()
    share_of = share_of[share_of > 0]
    total = share_of.groupby(group_by).sum()
    denom = total.reindex(share_of.index.droplevel(crop_level)).to_numpy()
    p = share_of / denom
    with np.errstate(divide='ignore', invalid='ignore'):
        term = p * np.log(p)
    h = -term.groupby(group_by).sum(min_count=1).dropna()
    # -0.0 for the single-crop case reads badly; normalise it away.
    h = h + 0.0
    out = h.to_frame('Crop_diversity').sort_index()
    if unknown_excluded is not None:
        out.attrs['unknown_plot_excluded'] = unknown_excluded
    return out


# ===========================================================================
# Phase 2 — METHODOLOGY transforms
#
# These encode a *specific analytic method* (a price-imputation ladder, a PCA
# factor score, a WHO reference z-score) rather than a pure mechanical
# reduction.  Each documents the method choice in its docstring; they are
# meant to be human-reviewed.  Like the Phase-1 transforms they are
# ANALYST-CALLABLE functions that consume our item features and return the
# aggregate — they are NOT registered in ``_FOOD_DERIVED`` / ``_ROSTER_DERIVED``
# and are NOT auto-surfaced as Country features.
# ===========================================================================


def _weighted_median(values, weights, keys, lookup_keys=None):
    """Per-group weighted median of ``values``, weighted by ``weights``.

    Sort a group's values ascending; let ``W`` be its total weight and ``C``
    the running cumulative weight.  The weighted median is the value at the
    first row where ``C >= W/2`` -- EXCEPT where ``C == W/2`` exactly at that
    row (compared with a relative tolerance), in which case it is the mean of
    that value and the next row's.

    That tie rule is what makes ``weight_col`` a strict GENERALISATION of the
    unweighted path: under equal positive weights the exception fires exactly
    when the group has an even count (the half-total lands squarely on the
    lower central row) and returns the average of the two central values,
    while an odd count reaches ``W/2`` strictly inside the middle row and
    returns it.  So equal weights reproduce ``Series.median()`` exactly, in
    BOTH parities.  Dropping the exception would give the *lower* weighted
    median, which agrees with ``Series.median()`` only for odd counts.

    A row takes part only if its value is non-missing AND its weight is
    non-missing and strictly positive; a group with no such row gets NaN.
    ``keys`` is a list of Series aligned to ``values.index``, already
    stringified by the caller (so there are no NA group labels).

    ``lookup_keys`` (GH #1698), a list parallel to ``keys``, looks each row's
    group up on different keys from those that formed the groups: donors are
    grouped on ``keys``, and every row reads the median of its
    ``lookup_keys`` cell.  ``None`` (the default) looks up on ``keys``.
    """
    usable = (values.notna() & weights.notna() & (weights > 0)).astype(bool)
    out = pd.Series(np.nan, index=values.index, dtype='float64')
    if not usable.any():
        return out

    kcols = [f'_k{n}' for n in range(len(keys))]
    # Built from numpy arrays on a fresh RangeIndex: ``values.index`` may
    # carry duplicate labels (item rows repeat a household), and a
    # DataFrame assembled from Series would try to align on it.
    sub = pd.DataFrame({
        '_v': values[usable].to_numpy(dtype='float64'),
        '_w': weights[usable].to_numpy(dtype='float64'),
    })
    for col, key in zip(kcols, keys):
        sub[col] = np.asarray(key[usable])
    sub = sub.sort_values(kcols + ['_v'], kind='stable')

    by = sub.groupby(kcols, sort=False, dropna=False)
    cum = by['_w'].cumsum()
    total = by['_w'].transform('sum')
    half = 0.5 * total
    # ``cumsum`` accumulates sequentially and ``sum`` pairwise, so at the
    # exact tie the equal-weights case produces they can differ by an ulp.
    # Both comparisons carry the same relative slack, so a tie is recognised
    # as a tie rather than skipped or split.
    reached = cum >= half * (1 - 1e-12)
    tie = np.isclose(cum.to_numpy(), half.to_numpy(), rtol=1e-12, atol=0.0)

    # The next row within the group (NaN at the group's last row).  An exact
    # tie cannot occur there -- C == W/2 == W would need W == 0, and every
    # participating weight is strictly positive -- so the mask only guards
    # against reading across a group boundary.
    nxt = sub['_v'].shift(-1).where(by.cumcount(ascending=False) != 0)
    stat = pd.Series(
        np.where(tie & nxt.notna().to_numpy(),
                 (sub['_v'].to_numpy() + nxt.to_numpy()) / 2.0,
                 sub['_v'].to_numpy()),
        index=sub.index)

    # Weights are strictly positive, so ``cum`` strictly increases within a
    # group and ``reached`` is monotone: the FIRST True is the median row.
    # ``groupby().first()`` skips NaN, so it returns exactly that row's stat.
    sub['_m'] = stat.where(reached)
    per_group = sub.groupby(kcols, sort=False, dropna=False)['_m'].first()

    if lookup_keys is None:
        lookup_keys = keys
    if len(kcols) == 1:
        lookup = pd.Index(np.asarray(lookup_keys[0]))
    else:
        lookup = pd.MultiIndex.from_arrays(
            [np.asarray(k) for k in lookup_keys])
    return pd.Series(per_group.reindex(lookup).to_numpy(dtype='float64'),
                     index=values.index)


def _sold_kg_factors(df, *, volume_as_mass=True, unit_kg=None, detail=False):
    """Adapt sold units to the existing resolver without changing input axes.

    GH #824; ledger 824-sold-unit-consumer §§2–4. Only actual NA licenses
    harvest fallback. Reported factors are screened against the SOLD label,
    before fallback, and never borrowed from the harvest's ``KgFactor``.
    With *detail* (GH #2138, Q2138-1) a third item is returned: the per-row
    frame of :func:`sold_kg_factors`.
    """
    harvest = _level_or_column(df, 'u')
    sold = _level_or_column(df, 'Unit_sold')
    if harvest is None and sold is None and 'KgFactor_sold' not in df.columns:
        raise ValueError("expected a 'u' unit level or column")
    if harvest is None:
        harvest = np.full(len(df), None)
    if sold is None:
        sold = np.full(len(df), None)
    absent = pd.isna(sold)

    # Drop only the temporary view's harvest unit level: the resolver reads
    # index levels before columns. All other grouping keys/attrs stay intact.
    work = df.copy()
    if 'u' in (work.index.names or []):
        work = work.reset_index('u', drop=True)
    work['u'] = sold
    sold_known = ~_unit_sentinel_mask(work)
    reported = np.full(len(df), np.nan)
    rejected = np.zeros(len(df), dtype=bool)
    invalid = np.zeros(len(df), dtype=bool)
    refused = np.full(len(df), np.nan)
    refused_reason = np.full(len(df), None, dtype=object)
    if 'KgFactor_sold' in df.columns:
        offered = df['KgFactor_sold']
        invalid = offered.notna().to_numpy() & np.isnan(_valid_factor(offered))
        reported, rejected = _screen_reported_factors(work, offered)
        if detail:
            refused, refused_reason = _refused_factors(work, offered)
    # GH #2767: on these rows the sold number is itself kilograms.
    reported = np.where(_rows_keyed(df, SOLD_NUMBER_IS_KG_KEYS), 1.0, reported)
    supplied = ~np.isnan(reported)

    work['u'] = harvest
    harvest_known = ~_unit_sentinel_mask(work)
    known_pairs = sold_known & harvest_known
    sold_text = pd.Series(sold).astype(str).str.strip().str.casefold()
    harvest_text = pd.Series(harvest).astype(str).str.strip().str.casefold()
    disagree = known_pairs & (sold_text != harvest_text).to_numpy()

    work['u'] = np.where(absent, harvest, sold)
    inferred = _kg_factor_series_with_declared(
        work, volume_as_mass=volume_as_mass, unit_kg=unit_kg).to_numpy()
    factor = np.where(supplied, reported, inferred)
    withheld = _rows_keyed(df, SOLD_KG_WITHHELD_KEYS)
    supplied &= ~withheld
    factor = np.where(withheld, np.nan, factor)
    resolved = np.isfinite(factor) & (factor > 0)
    fallback = absent & ~supplied
    counts = {
        'mode': 'units',
        'rows': len(df),
        'supplied_factor': int(supplied.sum()),
        'sold_unit': int((~supplied & ~absent & resolved).sum()),
        'harvest_fallback': int((fallback & resolved).sum()),
        'unresolved': int((~resolved).sum()),
        'harvest_fallback_attempted': int(fallback.sum()),
        'known_unit_pairs': int(known_pairs.sum()),
        'unit_disagreement': int(disagree.sum()),
        'supplied_factor_invalid': int(invalid.sum()),
        'supplied_factor_rejected': int(rejected.sum()),
    }
    if withheld.any():
        counts['withheld'] = int(withheld.sum())
    series = pd.Series(factor, index=df.index, dtype='float64')
    if not detail:
        return series, counts
    source = np.where(supplied, 'supplied',
                      np.where(~resolved, 'none',
                               np.where(absent, 'harvest_fallback', 'sold_unit')))
    rows = pd.DataFrame(
        {'kg_per_sold_unit': np.where(resolved, factor, np.nan),
         'KgFactorSoldSource': source,
         'kg_sold_supplied': reported,
         'kg_sold_refused': refused,
         'kg_sold_refused_reason': refused_reason},
        index=df.index)
    return series, counts, rows


#: ``attrs`` key of :func:`sold_kg_factors`' refused-candidate record.
KG_SOLD_REFUSED_ATTR = 'kg_sold_refused'

#: ``KgFactorSoldSource`` values: the four that partition
#: ``attrs['sold_quantity_conversion']`` of :func:`median_price_valuation`.
KG_SOLD_FACTOR_SOURCES = ('supplied', 'sold_unit', 'harvest_fallback', 'none')


def sold_kg_factors(crop_production, *, volume_as_mass=True, unit_kg=None):
    """Per-row kg per SOLD unit, its source, and the factor the screen refused.

    The sale side's counterpart of :func:`harvest_kg_factors`' refused
    columns (GH #2138, Q2138-1, ruling @ligon 2026-12-21: "show a refused
    sold-side factor per row, as on the harvest side").  It reads exactly the
    resolver :func:`median_price_valuation` converts ``Quantity_sold`` with
    (``mode='units'``): a supplied ``KgFactor_sold``, screened against the
    sale's own ``Unit_sold`` by the reported-factor rules; else the sold
    unit's factor; else, where ``Unit_sold`` is missing, the harvest ``u``'s.
    Two registered keys come first (GH #2767, Benin): a sold number that is itself
    kilograms (:data:`SOLD_NUMBER_IS_KG_KEYS`) has a supplied factor of 1, and an
    impossible sale (:data:`SOLD_KG_WITHHELD_KEYS`) has none.
    A diagnostic: nothing it returns changes what the valuation serves.

    Returns a frame on *crop_production*'s index:

    ``kg_per_sold_unit``
        the factor the valuation divides by, NaN where none resolves.
    ``KgFactorSoldSource``
        one of :data:`KG_SOLD_FACTOR_SOURCES`; the counts equal
        ``supplied_factor``, ``sold_unit``, ``harvest_fallback`` and
        ``unresolved`` of ``attrs['sold_quantity_conversion']``.
    ``kg_sold_supplied``
        the supplied factor the screen ACCEPTED, NaN elsewhere.
    ``kg_sold_refused`` / ``kg_sold_refused_reason``
        the supplied factor the screen REFUSED and the rule that refused it
        (:data:`KG_FACTOR_REFUSAL_REASONS`, the first that applies), judged
        against ``Unit_sold`` exactly as the screen judges; NaN / missing
        elsewhere.  Shown, never served.

    ``attrs['sold_quantity_conversion']`` is the valuation's own count, and
    ``attrs['kg_sold_refused']`` is ``{'rows', 'rows_with_quantity',
    'by_reason', 'by_wave', 'max'}``, where ``rows_with_quantity`` counts a
    positive ``Quantity_sold`` and ``rows`` equals
    ``supplied_factor_rejected``.
    """
    df = crop_production
    _, counts, rows = _sold_kg_factors(df, volume_as_mass=volume_as_mass,
                                       unit_kg=unit_kg, detail=True)
    sold = pd.DataFrame(
        {'Quantity': df['Quantity_sold'] if 'Quantity_sold' in df.columns
         else np.full(len(df), np.nan)}, index=df.index)
    record = _refused_record(sold, rows['kg_sold_refused_reason'].to_numpy())
    record['max'] = KG_FACTOR_MAX
    rows.attrs['sold_quantity_conversion'] = counts
    rows.attrs[KG_SOLD_REFUSED_ATTR] = record
    return rows


def _donor_item_keys(resolve, names, recipient, donor_keys, usable):
    """Donor-side item keys for ``median_price_valuation(donor_keys=...)``.

    GH #1698; ledger 1698-sale-state-donor-keys, section 5.  ``names`` are the
    effective item keys and ``recipient`` their stringified Series.  A
    position named in ``donor_keys`` takes the donor column's value, except
    where that value is NA: there the row keeps its own item-key value
    ("held"), as a missing ``Unit_sold`` keeps the harvest ``u`` (GH #824).
    A recorded label is never treated as missing.  Returns the donor-key
    Series and the per-key disclosure counts over usable donors.
    """
    speaking = usable.to_numpy(dtype=bool)
    donor = list(recipient)
    record = {}
    for pos, name in enumerate(names):
        if name not in donor_keys:
            continue
        column = donor_keys[name]
        raw = resolve(column)
        held = raw.isna().to_numpy(dtype=bool)
        own = np.asarray(recipient[pos], dtype=object)
        text = np.asarray(raw.astype(str), dtype=object)
        keyed = np.where(held, own, text)
        donor[pos] = pd.Series(keyed, index=recipient[pos].index, dtype=object)
        record[name] = {
            'column': column,
            'donors': int(speaking.sum()),
            'held': int((speaking & held).sum()),
            'moved': int((speaking & ~held & (text != own)).sum()),
        }
    return donor, record


def median_price_valuation(item_df, geo_levels, *,
                           value_col='Value_sold',
                           qty_col='Quantity_sold',
                           kg_qty=None,
                           quantity_col='Quantity',
                           item_keys=('j',),
                           pool_waves=False,
                           pool_countries=False,
                           donor_keys=None,
                           threshold=10,
                           weight_col=None,
                           volume_as_mass=True,
                           unit_kg=None,
                           price_col='_unit_price',
                           out_col='Value', _observe_cells=None):
    """Value item rows at a geography-ladder *median unit price* (WB valuation).

    METHODOLOGY transform (GAP 7).  Reproduces the World Bank LSMS-ISA
    ``valuation_median_crops`` ladder (Reproduction_v2 ``programs.do:4-103``):
    impute a unit price for every item row from the prices *actually observed*
    in sale transactions, taking the median within the smallest geographic
    cell that clears a minimum-observation threshold, then multiplying that
    imputed price by each row's physical quantity to get a value.

    Method (the choice being encoded — documented for review)
    ---------------------------------------------------------
    1.  *Observed unit price* ``p = value_col / kg_qty`` per item row, where
        ``kg_qty`` is the sold quantity in kilograms.  Rows with a zero or
        missing price are excluded from the median pool (matching the WB
        ``replace crop_price_temp = . if ==0``), but still *receive* an
        imputed price in step 3. For Malawi ``Value_sold`` donors, an
        affirmative sale, complete coverage and positive native amounts
        are required even with explicit ``kg_qty`` (GH #2775).
    2.  *Median ladder*.  For each ``(geo_cell, *item_keys)`` group, count the
        usable observed prices ``n``.  Walking ``geo_levels`` from finest
        to coarsest, then a final national level, the imputed price for a row
        is the **median observed price of the finest cell whose count ≥
        threshold**.  This is exactly the WB cascade: EA → admin_4 → admin_3 →
        admin_2 → admin_1 → national, where the cell's median is *adopted only
        if it has ≥10 priced observations* and no finer cell already qualified.
        The national median is the unconditional fallback (the WB
        ``replace ... if ten_obs_n==0``).  With ``weight_col`` the cell
        statistic becomes a **weighted** median (see that parameter); the
        ladder, the threshold and the fallback are unchanged.  With
        ``donor_keys`` the observed prices are pooled, and counted, under
        the donor-side keys, while each row still reads the cell of its own
        ``item_keys`` (see that parameter).
    3.  *Valuation*.  ``out_col = imputed_price × quantity_col`` for every row
        (the WB ``harvest_value = crop_price * harvest_kg``).

    Why a ladder of medians rather than each household's own price?  The WB
    construct deliberately values *all* output — including the home-consumed
    share that was never sold — at a common local market price, so that two
    households facing the same market are valued identically regardless of how
    much each happened to sell.  The ≥10-obs threshold trades spatial
    resolution for a stable median: a cell speaks for itself only when enough
    sales back it; otherwise it borrows its parent's price.

    Parameters
    ----------
    item_df : pd.DataFrame
        An item feature carrying, per row, a sale value, a sold quantity, and
        a physical quantity to value — e.g. ``crop_production`` (harvest
        valuation, drives WB ``harvest_value_LCU``), the seed rows of
        ``plot_inputs`` (``seed_value``), fertilizer rows
        (``inorganic_fertilizer_value``), or ``plot_labor`` hired rows
        (``hired_labor_value``, where the "price" is a wage and the "quantity"
        is days).  Must carry the geography keys named in ``geo_levels`` as
        index levels or columns.
    geo_levels : sequence of str
        Geography keys ordered **finest → coarsest** (e.g.
        ``['v', 'District', 'Region']`` for Uganda — ``v`` is the EA/cluster
        analogue of the WB ``ea_id``).  Each must resolve to an index level or
        a column of ``item_df``.  A final unconditional national level is
        always appended internally, so the caller need not list it.  The
        median within a cell is taken over ``(geo_level, *item_keys)``.
    value_col : str, default 'Value_sold'
        Sale-value column (numerator of the observed unit price).
    qty_col : str, default 'Quantity_sold'
        Sold-quantity column, in ``Unit_sold`` (falling back to harvest ``u``
        only where the sold label is NA or its column is absent). Used only when
        ``kg_qty`` is not supplied: the sold quantity is converted to kg via
        the shared unit machinery so the unit price is per-kg and comparable
        across rows reported in different containers.
    kg_qty : pd.Series, optional
        Pre-computed sold quantity in kilograms, aligned to ``item_df.index``.
        Supply this when the caller has already converted (or when the price
        basis is not per-kg — e.g. wages per labor-day, where you pass the
        days Series and leave ``quantity_col`` as the days column).  When
        omitted, ``qty_col`` is converted using its own sold-unit factor. A
        supplied ``KgFactor_sold`` is kg per ONE sold unit, screened with
        the existing reported-factor rules and preferred over label conversion.
        It can resolve a missing label. Harvest ``KgFactor`` is never used.
    quantity_col : str, default 'Quantity'
        The physical quantity each row is valued at in step 3 (harvest kg,
        seed kg, fertilizer kg, labor days).  Must already be in the SAME unit
        as the price denominator (kg for the default per-kg price); convert
        upstream (e.g. with :func:`harvest_kg`'s machinery) if needed.  Pass a
        Series via ``kg_qty``-style alignment is *not* supported here — give a
        column name.
    item_keys : sequence of str, default ('j',)
        Item identity keys the median is stratified by (the WB ``cropvar``;
        for seeds the WB adds ``improved`` — pass ``('j', 'improved')``).
        Resolve to index levels or columns.  Unless ``pool_waves=True``, a
        carried ``t`` is also a key at EVERY rung, including the national
        fallback, even when custom item keys omit it.
    pool_waves : bool, default False
        Explicitly allow prices from different waves to share a median by
        disabling automatic ``t`` grouping.  A ``t`` named in ``item_keys``
        is still respected: this option never removes a requested key.
        With no ``t`` index level or column, the existing keys are unchanged.
    pool_countries : bool, default False
        When ``False`` (default) and *item_df* carries ``country``, stratify
        every rung (including the national fallback) by ``country``.  When
        ``True``, keep sub-national ``geo_levels`` scoped within ``country``
        while allowing the top fallback rung to pool unit prices across
        countries (for frames already converted to a common currency).
    donor_keys : mapping, optional
        GH #1698 (ruling 2026-12-01).  An explicit, default-off mapping
        ``{item_key: donor_column}``.  A *donor* (a row whose observed price
        is usable in step 2) is pooled under its ``donor_column`` value in
        that item-key position; every row is still *valued* at the cell of its
        own ``item_keys``.  The canonical use is sale-state pricing on
        ``crop_production``::

            item_keys=('j', 'condition'),
            donor_keys={'condition': 'Condition_sold'}

        A sale is then priced under the state it was sold in and a harvest
        row valued under the state it was harvested in, as GH #824 prices a
        sale in ``Unit_sold`` while the valued quantity keeps harvest ``u``.
        ``None`` (the default) keys donors and recipients on the same
        ``item_keys``; its output is unchanged by this option's existence.
        That canonical mapping is the only use ruled on and tested against
        survey evidence (GH #1698); the mapping form is general, but any
        other substitution is the caller's own choice.

        Each mapped key must be one of ``item_keys`` and may not be ``t``
        (``pool_waves`` governs waves); geography is always the donor's own.
        ``donor_column`` must resolve to an index level or column of
        ``item_df``, else ``ValueError``.

        *A missing donor value.*  Where ``donor_column`` is NA -- the answer
        is missing, or the column is absent from that wave of a stacked
        frame -- the donor keeps its own ``item_key`` value, the default
        keying.  Only actual NA does this: a recorded label,
        ``unknown_condition``, ``other_condition`` and
        ``shell_not_applicable`` included, pools under itself.  So a wave
        that records no sale state prices exactly as without the option,
        unless ``pool_waves=True``: then another wave's sale-state donors
        share its cells and can move its prices.

        *No cross-key fallback.*  Thresholds count donors under the donor
        keys, and the national rung and the unconditional national median
        are keyed the same way.  A row whose own key cell (its harvest
        state) has no donor anywhere in its wave stays unpriced; with
        ``pool_waves=True``, anywhere in the pooled waves.  The
        issue's four-country replay (Burkina Faso, Malawi, Mali and Niger,
        ten waves, 2026-11-26), substituting ``Condition_sold`` for
        ``condition`` on donors only, reports 115,038 rows valued before and
        103,336 after: 414 newly valued and 12,116 losing a price, 10,259 of
        those on ``unknown_condition`` harvest rows.  Those are row counts,
        not households or weighted totals; ``docs/guide/feature.md`` has the
        detail.
    threshold : int, default 10
        Minimum count of priced observations for a cell's median to be
        adopted (the WB ``ten_obs`` ≥ 10).
    weight_col : str, optional
        When given (an index level or a column of ``item_df``), every cell
        median becomes a **weighted median**.  Sort the cell's observed prices
        ascending; let ``W`` be the total weight and ``C`` the cumulative
        weight.  The cell's price is the one at the first row where
        ``C >= W/2``, EXCEPT where ``C == W/2`` exactly at that row (to within
        a relative tolerance), in which case it is the mean of that price and
        the next row's.  ``None`` (the default) runs the unweighted path
        unchanged.

        The weight is per *row* -- the household weight repeated on each of its
        item rows, as EPAR's ``[aw=weight]`` is.  A quantity-weighted median
        (EPAR Nigeria ``W4.do:696``, ``gen weight=qty*weight_pop_rururb``) is
        had by passing a column you derived that way.

        *Observation counting is unaffected*: ``n`` stays a COUNT OF ROWS, not
        a sum of weights, so ``threshold`` means the same thing on both paths.

        *Null and non-positive weights.*  A priced row whose weight is missing
        or ``<= 0`` takes no part in the weighted median AND is not counted
        toward ``threshold`` -- a row counts for a cell exactly when it can
        speak for it.  It still *receives* an imputed price, precisely as a
        row with a missing price does.  A warning names how many rows this is.

        *Relation to the unweighted path.*  ``weight_col`` is a strict
        GENERALISATION of it: under equal (or all-equal positive) weights the
        weighted median reproduces ``Series.median()`` EXACTLY, for BOTH odd
        and even cell counts.  The exact-tie exception above is what buys
        that -- with equal weights it fires precisely on an even count and
        averages the two central prices, exactly as the unweighted path does;
        an odd count reaches ``W/2`` strictly inside the middle row and
        returns it.  Pinned in both parities by
        ``tests/test_median_price_valuation.py``.  See :func:`_weighted_median`.
    volume_as_mass : bool, default True
        Forwarded to the kg conversion of ``qty_col`` when ``kg_qty`` is None.
    unit_kg : mapping, optional
        Declared unit masses for converting ``qty_col`` when ``kg_qty`` is
        None, as in :func:`harvest_kg_factors`.  Defaults to
        ``item_df.attrs['unit_kg']``; ``{}`` suppresses that record.
        An explicit ``kg_qty`` remains authoritative and ignores this option.
    price_col : str, default '_unit_price'
        Name for the imputed-price column added to the returned frame.
    out_col : str, default 'Value'
        Name for the valued column (``price × quantity``).

    Returns
    -------
    pd.DataFrame
        ``item_df``'s index with two added columns: ``price_col`` (the imputed
        ladder median unit price) and ``out_col`` (``price × quantity_col``).
        One row per input row — the caller groups to whatever HH/plot grain
        the target WB column lives at (e.g. ``.groupby(['t','i','plot_id']).sum()``
        for ``harvest_value_LCU``).  Rows whose ``quantity_col`` is missing get
        a missing ``out_col``.

        ``attrs['sold_quantity_conversion']`` records conversion diagnostics.
        In ``mode='units'`` all counts cover ALL input rows, including zero or
        missing quantities/values, before price/weight eligibility. The four
        counts ``supplied_factor``, ``sold_unit``, ``harvest_fallback`` and
        ``unresolved`` partition those rows by the selected factor's source
        (or lack of a finite positive factor). ``harvest_fallback_attempted``
        counts NA sold labels without a valid supplied factor, including failed
        conversions; ``harvest_fallback`` counts only successful conversions.
        ``known_unit_pairs`` counts rows with both non-NA, non-sentinel labels;
        ``unit_disagreement`` counts differing stripped, case-insensitive labels
        within that population, regardless of convertibility or factor use.
        Disagreement is a quality flag, not an exclusion or proof of truth.
        ``supplied_factor_invalid`` counts non-NA supplied factors rejected by
        finite-positive validation; ``supplied_factor_rejected`` counts valid
        numbers rejected by the existing reported-factor plausibility screen.
        ``withheld``, present only where it is not 0, counts the ``unresolved`` rows
        whose sale a registered key says is impossible (GH #2767).
        In ``mode='explicit'`` only ``rows`` is reported: unit conversion and
        its diagnostics are bypassed. No counts imply sale-price eligibility.

        ``attrs['donor_key_substitution']`` is present only when
        ``donor_keys`` is a non-empty mapping (``None`` and ``{}`` add
        nothing).  Per mapped item key it records ``column``
        (the donor column), ``donors`` (rows whose price is usable in step
        2), ``held`` (donors whose column value is NA, kept at their own
        key) and ``moved`` (donors pooled under a value different from their
        own key).

    Notes
    -----
    Prior art (convergence, and the deltas).  Three teams reached the same
    selection rule independently -- the WB panel's ``valuation_median_crops``,
    EPAR (Evans School, UW) Technical Report #335 in both its crop and
    livestock ladders and again in its consumption repo, and this function:
    *the median price of the finest geographic cell with >= threshold
    observations*.  EPAR iterates broad-to-narrow with an unconditional
    overwrite, which selects the same cell.  The verified deltas:
      - EPAR's medians are WEIGHTED, by its population-raked
        ``weight_pop_rururb`` (Uganda ``W5.do:482-483``, Malawi
        ``W1.do:504-505``, Nigeria ``W4.do:695-696``); ours is unweighted
        unless ``weight_col`` is passed.  We do not rake weights.
      - EPAR GATES its national rung on the same threshold; ours is an
        unconditional fallback, so no row is left unvalued.
      - EPAR's LIVESTOCK ladder is the opposite idiom: narrow-to-broad fill
        with a preference for the household's OWN observed price, ending
        unconditional.  "EPAR's ladder" is ambiguous -- say which.
      - EPAR's CONSUMPTION repo gates at ``obs > 10``, i.e. N >= 11, where its
        Ag repo gates ``obs > 9``, i.e. N >= 10 (our default).
    See ``slurm_logs/2026-09-09_epar_curation/LEARNINGS.org`` L5.

    Divergence from WB: their ladder is keyed on survey ``admin_1..admin_4``
    codes; we accept whatever geography the caller supplies from our
    ``cluster_features`` / ``sample`` (``v``, ``District``, ``Region``), which
    are the same nesting at possibly different label granularity.  The imputed
    *price* therefore matches the WB to the extent the geography nesting and
    the sold-price pool coincide; the resulting *value* additionally inherits
    any unit-conversion coverage caveat of the kg quantities it multiplies
    (see :func:`harvest_kg`).  ``*_value`` columns are LCU; deflation to USD
    is a separate step the WB does downstream (CPI × Atlas FX) and is out of
    scope here.
    """
    if not isinstance(pool_waves, bool):
        raise TypeError("pool_waves must be a boolean")
    if not isinstance(pool_countries, bool):
        raise TypeError("pool_countries must be a boolean")
    if donor_keys is not None:
        if not isinstance(donor_keys, Mapping):
            raise TypeError("donor_keys must be a mapping "
                            "{item_key: donor_column} or None")
        for key in donor_keys:
            if key == 't':
                raise ValueError("donor_keys cannot substitute the wave key "
                                 "'t'; pool_waves governs wave pooling")
            if key == 'country':
                raise ValueError("donor_keys cannot substitute the country: a "
                                 "price is never another country's")
            if key not in tuple(item_keys):
                raise ValueError(f"donor_keys key {key!r} is not one of "
                                 f"item_keys {tuple(item_keys)!r}")
    row_countries = None
    if has_country(item_df):
        _, row_countries = country_codes(item_df, 'median_price_valuation')
    df = item_df.copy()
    if row_countries is not None and len(row_countries) == 1 and 'country' not in df.attrs:
        df.attrs = {**df.attrs, 'country': row_countries[0]}

    def _series(name):
        """Resolve ``name`` to a Series aligned to df.index (level or column)."""
        if name in (df.index.names or []):
            return pd.Series(df.index.get_level_values(name), index=df.index)
        if name in df.columns:
            return df[name]
        raise ValueError(f"{name!r} is neither an index level nor a column")

    if value_col not in df.columns:
        raise ValueError(f"item_df must have a {value_col!r} column")
    if quantity_col not in df.columns:
        raise ValueError(f"item_df must have a {quantity_col!r} column")

    value = pd.to_numeric(df[value_col], errors='coerce')

    # Observed sold quantity in kg (the price denominator).
    if kg_qty is not None:
        if isinstance(kg_qty, pd.Series):
            kg_num = pd.to_numeric(kg_qty, errors='coerce')
            kg_idx_names = list(kg_num.index.names or [])
            if is_pooled(df, 'median_price_valuation') and 'country' not in kg_idx_names:
                raise ValueError(
                    "median_price_valuation: kg_qty must carry a 'country' index level "
                    "when item_df spans multiple countries"
                )
            if (
                'country' in df.columns
                and 'country' not in (df.index.names or [])
                and 'country' in kg_idx_names
            ):
                target_idx = df.set_index('country', append=True).index
            else:
                target_idx = df.index
            target_names = list(target_idx.names or [])
            kg_aligned = kg_num
            if (
                isinstance(target_idx, pd.MultiIndex)
                and isinstance(kg_num.index, pd.MultiIndex)
                and target_names != kg_idx_names
                and len(set(target_names)) == target_idx.nlevels
                and len(set(kg_idx_names)) == kg_num.index.nlevels
                and set(target_names) == set(kg_idx_names)
            ):
                kg_aligned = kg_num.reorder_levels(target_names)
            aligned_names = list(kg_aligned.index.names or [])
            names_compatible = (
                aligned_names == target_names
                or all(n is None for n in aligned_names)
                or all(n is None for n in target_names)
            )
            if names_compatible and kg_aligned.index.equals(target_idx):
                sold_kg = pd.Series(kg_aligned.to_numpy(dtype='float64'), index=df.index)
            elif not names_compatible:
                raise ValueError(
                    f"median_price_valuation: kg_qty index levels {aligned_names} "
                    f"do not match item_df index levels {target_names}"
                )
            elif target_idx.has_duplicates or kg_aligned.index.has_duplicates:
                raise ValueError(
                    "median_price_valuation: kg_qty.index must match item_df.index "
                    "positionally when duplicate index keys are present"
                )
            else:
                sold_kg = pd.Series(
                    kg_aligned.reindex(target_idx).to_numpy(dtype='float64'),
                    index=df.index,
                )
        else:
            kg_arr = pd.to_numeric(pd.Series(kg_qty), errors='coerce')
            if len(kg_arr) != len(df):
                raise ValueError(
                    f"median_price_valuation: kg_qty length ({len(kg_arr)}) does not match "
                    f"item_df length ({len(df)})"
                )
            sold_kg = pd.Series(kg_arr.to_numpy(dtype='float64'), index=df.index)
        conversion = {'mode': 'explicit', 'rows': len(df)}
    else:
        if qty_col not in df.columns:
            raise ValueError(f"item_df must have a {qty_col!r} column "
                             "(or pass kg_qty)")
        sold_native = pd.to_numeric(df[qty_col], errors='coerce')
        eff_ukg = ({str(c): (v or {}) for c, v in unit_kg.items()}
                   if is_record(unit_kg) else unit_kg)
        factor, conversion = _sold_kg_factors(
            df, volume_as_mass=volume_as_mass, unit_kg=eff_ukg)
        sold_kg = sold_native * factor

    # Step 1: observed unit price; zero/inf priced rows excluded from the pool.
    with np.errstate(divide='ignore', invalid='ignore'):
        price = value / sold_kg
    price = price.replace([np.inf, -np.inf], np.nan)
    price = price.where(price > 0)
    if value_col == 'Value_sold':
        from ._sale_evidence import supported_sale_prices

        price = price.where(supported_sale_prices(df))

    # GH #1254: local currency prices from different survey years must not
    # mix by default, at either a geographic rung or the national fallback.
    # Keep explicit caller keys intact, including t under the pooling opt-in.
    effective_item_keys = list(item_keys)
    if (not pool_waves and 't' not in effective_item_keys
            and ('t' in (df.index.names or []) or 't' in df.columns)):
        effective_item_keys.insert(0, 't')
    if has_country(df) and not pool_countries:
        # A price is one country's by default, whether or not waves are pooled.
        if 'country' not in effective_item_keys:
            effective_item_keys.insert(0, 'country')
    item_key_series = [_series(k).astype(str) for k in effective_item_keys]

    # Optional survey weight (EPAR's ``[aw=weight]``).  A priced row whose
    # weight is missing or non-positive cannot speak for its cell, so it is
    # excluded from BOTH the weighted median and the observation count --
    # the same bargain the unweighted path strikes with an unpriced row,
    # which is likewise pooled nowhere yet still valued in step 3.
    weight = None
    usable = price.notna()
    if weight_col is not None:
        weight = pd.to_numeric(_series(weight_col), errors='coerce')
        # ``.astype(bool)`` so a nullable Int64/Float64 weight cannot turn
        # the count below into a nullable Int64 sum.
        usable = (price.notna() & weight.notna() & (weight > 0)).astype(bool)
        n_dropped = int((price.notna() & ~usable).sum())
        if n_dropped:
            warnings.warn(
                f"median_price_valuation(weight_col={weight_col!r}): "
                f"{n_dropped:,} of {int(price.notna().sum()):,} priced rows "
                f"have a missing or non-positive weight.  They take no part "
                f"in the weighted medians and are NOT counted toward "
                f"threshold={threshold}; they are still valued at whichever "
                f"ladder price their cell ends up with.",
                UserWarning,
                stacklevel=2,
            )

    # GH #1698: donors may read one item-key position from another column
    # (canonically condition -> Condition_sold); recipients never do.  None
    # leaves the ladder below on its unchanged default path.
    donor_key_series = None
    substitution = None
    if donor_keys:
        donor_key_series, substitution = _donor_item_keys(
            _series, effective_item_keys, item_key_series, donor_keys, usable)

    def _cell_median(keys):
        """Cell statistic: the plain median, or the weighted median."""
        if weight is None:
            return price.groupby(keys).transform('median')
        return _weighted_median(price, weight, keys)

    def _donor_cells(donor, keys):
        """Median and usable count pooled on ``donor``, read at ``keys``.

        GH #1698.  A ``keys`` cell no donor reaches gets NaN and count 0;
        nothing borrows from another key value.
        """
        at = [np.asarray(k, dtype=object) for k in keys]
        lookup = (pd.Index(at[0]) if len(at) == 1
                  else pd.MultiIndex.from_arrays(at))
        by = [np.asarray(k, dtype=object) for k in donor]
        count = usable.groupby(by).sum().reindex(lookup).fillna(0)
        if weight is None:
            median = price.groupby(by).median().reindex(lookup)
        else:
            median = _weighted_median(price, weight, donor, lookup_keys=keys)
        return (pd.Series(np.asarray(median, dtype='float64'), index=df.index),
                pd.Series(count.to_numpy(), index=df.index))

    # Step 2: median ladder.  Start with everyone unassigned; for each geo
    # level finest→coarsest (then national), fill any still-unassigned row
    # whose cell clears the threshold with that cell's median observed price.
    imputed = pd.Series(np.nan, index=df.index, dtype='float64')
    ladder = list(geo_levels) + [None]  # None ⇒ national (no geo grouping)
    for level in ladder:
        if level is None:
            geo = []
        elif pool_countries and has_country(df) and 'country' not in effective_item_keys:
            geo = [_series('country').astype(str), _series(level).astype(str)]
        else:
            geo = [_series(level).astype(str)]
        keys = geo + item_key_series
        if donor_key_series is None:
            cell_median = _cell_median(keys)
            # A COUNT OF ROWS, never a sum of weights -- so ``threshold``
            # means the same thing on the weighted and unweighted paths.
            cell_count = usable.groupby(keys).transform('sum')
        else:
            cell_median, cell_count = _donor_cells(geo + donor_key_series,
                                                   keys)
        qualifies = cell_count >= threshold
        take = imputed.isna() & qualifies & cell_median.notna()
        if _observe_cells is not None:
            # GH #1998. The food audit uses this unweighted single-key
            # system only. A national cell below threshold supplies the
            # same median in the unconditional fallback immediately below.
            chosen = take if level is not None else imputed.isna() & cell_median.notna()
            _observe_cells(level, keys, usable, cell_count, chosen)
        imputed = imputed.where(~take, cell_median)
    # National median is the unconditional fallback (WB ten_obs_n==0 branch):
    # any row still unassigned after the threshold cascade gets the national
    # median regardless of count, mirroring the final WB ``replace``.  Under
    # donor_keys it is the national median of the row's OWN key cell, which
    # may hold no donor (GH #1698: no cross-key fallback).
    if donor_key_series is None:
        nat_median = _cell_median(item_key_series)
    else:
        nat_median = _donor_cells(donor_key_series, item_key_series)[0]
    imputed = imputed.where(imputed.notna(), nat_median)

    # Step 3: value every row at its imputed price.
    quantity = pd.to_numeric(df[quantity_col], errors='coerce')
    out = pd.DataFrame(index=df.index)
    out[price_col] = imputed
    out[out_col] = imputed * quantity
    out.attrs['sold_quantity_conversion'] = conversion
    if substitution is not None:
        out.attrs['donor_key_substitution'] = substitution
    return out


def asset_index(assets, split='hh', *, value_col=None, ag_items=None,
                n_components=1, pool_countries=False):
    r"""First-principal-component asset index (WB ``ag/hh_asset_index``).

    METHODOLOGY transform (GAP 8).  Reproduces the World Bank
    ``factor d_*, pcf`` + ``predict`` construct (e.g. ETH_ESS1.do:1077-1102):
    reshape the long item-level ``assets`` ownership into a household ×
    asset-type ownership matrix, extract its **first principal component**,
    and return each household's score on that component as a single wealth
    index.

    Method (the choice being encoded — documented for review)
    ---------------------------------------------------------
    Stata's ``factor ..., pcf`` is *principal-component factoring*: its factor
    loadings scale the unit eigenvectors of the **correlation** matrix by the
    square roots of their eigenvalues, and ``predict`` returns a unit-variance
    score along the leading component.  We project standardised ownership onto
    the same leading correlation eigenvector with scikit-learn (unwhitened PCA
    score of variance $\lambda_1$; see Returns and Notes below):

      1. Build a household × asset-type binary matrix ``D`` of ownership
         dummies (1 if the HH owns ≥1 of that asset type, else 0).  An asset
         type the HH never reports is a structural 0, matching the WB
         ``reshape wide`` + implicit-zero behaviour.
      2. Drop asset-type columns with no variation (all-0 or all-1) — a
         constant column has zero correlation contribution and Stata's
         ``factor`` silently ignores it.
      3. **Standardise** each column to mean 0 / unit variance, then run PCA;
         operating on standardised columns makes PCA factor the correlation
         matrix, which is what ``pcf`` does.
      4. The index is the projection onto the first principal component
         (``predict`` after ``factor``).  Its sign is arbitrary (PCA sign is
         not identified); we orient it so the component correlates
         non-negatively with the *number of assets owned* — a higher index
         means more assets, the conventional reading.

    The score is per ``(t, i)`` (or ``(country, t, i)`` when *assets* carries
    ``country``) and computed **within each wave ``t`` separately** (the WB
    factors each survey round on its own data), so scores are not comparable in
    level across waves — only ranks within a wave are.

    Parameters
    ----------
    assets : pd.DataFrame
        The ``assets`` item feature at grain ``(t, i, j)`` where ``j`` is the
        asset type.  Ownership is inferred from whichever signal is present:
        a count/``Quantity`` column (``> 0`` ⇒ owned), else ``value_col`` /
        ``Value`` (``> 0`` ⇒ owned), else mere row presence.  When *assets*
        carries ``country``, an all-missing ``Quantity`` or ``Value`` /
        *value_col* column for a country is treated as absent for that country
        so pooled ``Feature('assets')`` column unioning does not zero out
        presence-only countries.
    split : {'hh', 'ag'}, default 'hh'
        Which index the WB builds.

        - ``'ag'``  → ``ag_asset_index``: restrict to *agricultural* asset
          types (``ag_items``); the WB keeps only farm-equipment item codes.
        - ``'hh'``  → ``hh_asset_index``: the *household* (non-ag) asset
          types — every asset type NOT in ``ag_items``.

        When ``ag_items`` is None the split is a no-op (the index is built
        over all asset types) and a single index is returned; pass the
        country's ag asset-type labels to actually split.
    value_col : str, optional
        Column to read ownership from when no count column is present.
        Defaults to trying ``'Quantity'`` then ``'Value'``.
    ag_items : collection of str, optional
        Asset-type labels (``j`` values) that count as agricultural.  Used to
        partition for ``split``.  Country-specific (the WB hard-codes item
        codes per survey); supply the country's mapping.
    n_components : int, default 1
        Number of leading components to return (``1`` = the WB single index).
        ``>1`` returns ``Asset_index_1..n`` for diagnostics.
    pool_countries : bool, default False
        When ``False`` (default) and *assets* carries ``country``, factor each
        ``(country, t)`` cell separately.  When ``True``, factor each wave
        ``t`` across pooled countries while keeping ``country`` in the output
        index so colliding ``(t, i)`` households remain distinct.

    Returns
    -------
    pd.DataFrame
        One ``Asset_index`` column (or ``Asset_index_1..n``) indexed by
        ``(t, i)`` (or ``(country, t, i)`` when *assets* carries ``country``).
        Centred within wave (mean ≈ 0; unwhitened PCA first-component score
        with variance equal to the leading eigenvalue of the correlation
        matrix, matching the rank ordering of Stata ``factor ..., pcf`` +
        ``predict``).

    Notes
    -----
    Divergence from WB: columns are standardised using population standard
    deviations (``ddof=0``) and projected with deterministic full-SVD PCA.
    When the leading correlation eigenvalue is strictly simple
    ($\lambda_1 > \lambda_2$, an identified leading direction) and oriented
    identically via the asset-count correlation rule above, this unwhitened
    first-component score (population variance $\lambda_1$) and Stata's
    ``factor ..., pcf`` + ``predict`` score (unit sample variance, ``ddof=1``)
    differ within each wave of $n$ households by the constant positive scale
    factor $\sqrt{\lambda_1 n / (n - 1)}$ (up to floating-point solver
    precision), so the index agrees **in rank**; compare via within-wave
    Spearman rank rather than raw level equality.  Households absent from the
    ``assets`` roster (own nothing of the relevant class) are absent from the
    result; reindex against the HH universe, in ``(t, i)`` order (``sample()``
    is ``(i, t)``), and fill with the wave minimum if you need them.
    """
    if not isinstance(pool_countries, bool):
        raise TypeError("pool_countries must be a boolean")
    absent_cols = ('Quantity', 'Value') if value_col is None else ('Quantity', value_col)
    if has_country(assets) and not pool_countries:
        out = per_country(asset_index, assets, absent=absent_cols, split=split,
                          value_col=value_col, ag_items=ag_items,
                          n_components=n_components,
                          pool_countries=pool_countries)
        if out.empty:
            idx_names = set(assets.index.names or [])
            want_names = ['country', *[n for n in ('t', 'i') if n in idx_names]]
            out.index = (
                pd.MultiIndex.from_arrays(
                    [pd.Index([], dtype='object') for _ in want_names], names=want_names
                )
                if len(want_names) > 1
                else pd.Index([], dtype='object', name=want_names[0])
            )
        return out
    from sklearn.decomposition import PCA  # local import; heavy dep

    df = assets
    c_codes = None
    c_labels = ()
    if has_country(df):
        c_codes, c_labels = country_codes(df, 'asset_index')
        if 'country' not in (df.index.names or []):
            df = df.set_index('country', append=True)
        elif 'country' in df.columns:
            df = df.drop(columns='country')
        cur_names = list(df.index.names)
        if cur_names[0] != 'country':
            df = df.reorder_levels(['country'] + [n for n in cur_names if n != 'country'])
    names = list(df.index.names or [])
    if 'j' not in names:
        raise ValueError("assets must have a 'j' (asset type) index level")
    if not ({'t', 'i'} & set(names)):
        raise ValueError("assets must have 't' and/or 'i' index levels")

    # Ownership signal, row-wise: preserve the exact single-frame Quantity-first
    # rule on country-less inputs, and apply per_country's absent=('Quantity', 'Value' / value_col)
    # drop to each country slice when `country` is present under pool_countries=True.
    def _owned_signal(sub):
        if 'Quantity' in sub.columns:
            return pd.to_numeric(sub['Quantity'], errors='coerce').fillna(0) > 0
        col = value_col
        if col is None:
            col = 'Value' if 'Value' in sub.columns else None
        if col is not None and col in sub.columns:
            v = pd.to_numeric(sub[col], errors='coerce')
            return v.fillna(0) > 0
        return pd.Series(True, index=sub.index)

    if c_codes is not None:
        owned_arr = np.zeros(len(df), dtype=int)
        for k in range(len(c_labels)):
            pos = np.flatnonzero(c_codes == k)
            sub = df.iloc[pos]
            drop_here = [c for c in absent_cols if c in sub.columns and sub[c].isna().all()]
            if drop_here:
                sub = sub.drop(columns=drop_here)
            owned_arr[pos] = _owned_signal(sub).to_numpy(dtype=int)
        owned = pd.Series(owned_arr, index=df.index)
    else:
        owned = _owned_signal(df).astype(int)

    # Partition asset types for the ag/hh split.
    j = df.index.get_level_values('j').astype(str)
    if ag_items is not None:
        ag_set = {str(x) for x in ag_items}
        is_ag = pd.Series(j.isin(ag_set), index=df.index)
        if split == 'ag':
            owned = owned[is_ag.values]
        elif split == 'hh':
            owned = owned[(~is_ag).values]
        else:
            raise ValueError("split must be 'ag' or 'hh'")

    work = owned.to_frame('_own')

    # Reshape to ([country,] t, i) × j ownership matrix, one wave at a time.
    local_hh = [n for n in ['t', 'i'] if n in names]
    hh_levels = (['country'] + local_hh) if 'country' in names else local_hh
    scores = []
    chunks = work.groupby(level='t', observed=True) if 't' in names else [(None, work)]
    for _, chunk in chunks:
        wide = (chunk['_own']
                .groupby(level=[n for n in hh_levels + ['j']], observed=True)
                .max()
                .unstack('j')
                .dropna(how='all')
                .fillna(0))
        # Drop no-variation columns (Stata factor ignores constants) and order
        # both asset-type columns and household rows canonically by type-aware
        # string keys BEFORE computing means, standard deviations, and full-SVD
        # PCA so unordered Categoricals, mixed int/str keys (1 vs '1'), or
        # cross-country row/item orders never alter floating-point summation,
        # the correlation matrix, SVD subspace basis under tied eigenvalues,
        # or PCA sign.
        varying = wide.loc[:, wide.nunique() > 1]
        if varying.shape[1] < n_components or varying.shape[0] <= n_components:
            continue

        def _pca_axis_key(val):
            return (str(val), f"{type(val).__module__}.{type(val).__qualname__}", repr(val))

        col_order = [
            idx
            for idx, _ in sorted(
                enumerate(varying.columns),
                key=lambda p: (_pca_axis_key(p[1]), p[0]),
            )
        ]
        row_order = [
            idx
            for idx, _ in sorted(
                enumerate(varying.index),
                key=lambda p: (
                    tuple(_pca_axis_key(x) for x in p[1])
                    if isinstance(p[1], tuple)
                    else (_pca_axis_key(p[1]),),
                    p[0],
                ),
            )
        ]
        X_canon = np.ascontiguousarray(
            varying.iloc[row_order, col_order].to_numpy(dtype=float),
            dtype=float,
        )
        # Standardise columns in C-contiguous NumPy memory (avoiding both pandas
        # CategoricalIndex column re-alignment during subtraction and C- vs
        # F-contiguous stride differences inside LAPACK dgesdd under tied eigenvalues).
        mu = X_canon.mean(axis=0)
        sd = X_canon.std(axis=0, ddof=0)
        Z_canon = np.divide(
            X_canon - mu,
            sd,
            out=np.zeros_like(X_canon),
            where=np.isfinite(sd) & (sd > 0),
        )
        Z_canon = np.ascontiguousarray(np.where(np.isfinite(Z_canon), Z_canon, 0.0), dtype=float)
        pca = PCA(n_components=n_components, svd_solver='full')
        comp_canon = pca.fit_transform(Z_canon)
        # Orient component 1 so more-assets ⇒ higher index; when correlation with
        # total asset count is effectively zero (e.g. symmetric anti-correlated
        # assets), tie-break deterministically on the first non-zero loading of
        # the canonically sorted asset columns.
        asset_count = X_canon.sum(axis=1)
        if n_components >= 1:
            ac_sd = float(np.std(asset_count, ddof=0))
            c0_sd = float(np.std(comp_canon[:, 0], ddof=0))
            corr = (
                float(np.corrcoef(comp_canon[:, 0], asset_count)[0, 1])
                if (ac_sd > 0 and c0_sd > 0)
                else 0.0
            )
            if not np.isfinite(corr) or abs(corr) <= 1e-12:
                nz = np.flatnonzero(np.abs(pca.components_[0]) > 1e-12)
                if len(nz) and pca.components_[0, nz[0]] < 0:
                    comp_canon = -comp_canon
            elif corr < 0:
                comp_canon = -comp_canon
        comp = np.empty_like(comp_canon)
        comp[row_order] = comp_canon
        cols = (['Asset_index'] if n_components == 1
                else [f'Asset_index_{k+1}' for k in range(n_components)])
        scores.append(pd.DataFrame(comp, index=varying.index, columns=cols))

    if not scores:
        cols = (['Asset_index'] if n_components == 1
                else [f'Asset_index_{k+1}' for k in range(n_components)])
        if 'country' in hh_levels:
            empty_idx = (pd.MultiIndex.from_arrays(
                [pd.Index([], dtype='object') for _ in hh_levels], names=hh_levels)
                if len(hh_levels) > 1
                else pd.Index([], dtype='object', name=hh_levels[0]))
            return pd.DataFrame(columns=cols, index=empty_idx)
        return pd.DataFrame(columns=cols)
    return concat(scores).sort_index()


# WHO Child Growth Standards (2006) flagging bounds — the implausible-value
# cutoffs ``zscore06`` applies before returning a z-score (WHO igrowup macro,
# also Stata ``zanthro``).  A z outside these is set missing (a measurement
# error), not winsorised.
_WHO_FLAG_BOUNDS = {
    'haz06': (-6.0, 6.0),
    'waz06': (-6.0, 5.0),
    'whz06': (-5.0, 5.0),
    'bmiz06': (-5.0, 5.0),
}


def anthropometry_zscores(anthropometry, who_reference, *,
                          weight_col='Weight', height_col='Height',
                          age_col='Age_months', sex_col='Sex',
                          male_value='M', female_value='F',
                          flag=True):
    """WHO-2006 child anthropometric z-scores (WB ``haz06/waz06/whz06/bmiz06``).

    METHODOLOGY transform (GAP 5).  Reproduces the Stata ``zscore06`` /
    ``zanthro`` call the WB applies (e.g. ETH_ESS1.do:1217-1235) using the WHO
    2006 Child Growth Standards: from a child's weight, height/length, age and
    sex it computes height-for-age (HAZ), weight-for-age (WAZ),
    weight-for-height (WHZ) and BMI-for-age (BMIZ) z-scores, plus the
    derived ``stunting`` (HAZ < −2) and ``wasting`` (WHZ < −2) indicators.

    Method (the choice being encoded — documented for review)
    ---------------------------------------------------------
    The WHO standards distribute each measure as a **Box-Cox / LMS** family
    indexed by sex and age (or, for weight-for-height, by sex and height).
    Given the reference parameters ``L`` (Box-Cox power), ``M`` (median) and
    ``S`` (coefficient of variation) for a child's ``(sex, age)`` cell, the
    z-score of a measurement ``y`` is

        z = ((y / M) ** L − 1) / (L · S)            (L ≠ 0)
        z = ln(y / M) / S                            (L = 0)

    For the WHO 2006 standards, when ``|z| > 3`` the score is recomputed off
    the SD at ±3 to tame the heavy Box-Cox tail (the WHO "restricted" formula
    that ``zscore06`` implements):

        z = 3 + (y − C₃) / (C₃ − C₂)   for z > 3,   where Cₖ = M·(1+L·S·k)**(1/L)
        z = −3 + (y − C₋₃) / (C₋₂ − C₋₃)   for z < −3.

    This is the WHO-recommended construction and is exactly what the Stata
    ``zscore06`` macro does; encoding *that* method (rather than a plain
    normal-approximation z) is the choice being documented here.  With
    ``flag=True`` (default) z-scores outside the WHO biological-plausibility
    bounds (:data:`_WHO_FLAG_BOUNDS`) are set missing, matching the WB's
    flagged-out implausible measurements.

    Reference data (NOT vendored)
    -----------------------------
    The WHO LMS reference tables are *not* shipped with the library (they are
    a multi-file WHO dataset under WHO's own terms).  The caller supplies them
    via ``who_reference`` — see that parameter.  This keeps the transform
    additive and honest: it encodes the WHO-2006 *method* and leaves the
    reference lookup table as an explicit, swappable input, exactly as the
    Stata macro relies on the externally-installed WHO ado reference.

    Parameters
    ----------
    anthropometry : pd.DataFrame
        The ``anthropometry`` item feature at grain ``(t, i, v, pid)`` with
        ``Weight`` (kg) and ``Height`` (cm) columns.  It must ALSO carry the
        child's age in months and sex; where the feature itself lacks them
        (e.g. Tanzania ``anthropometry`` has no ``Age_months``), the analyst
        joins ``Age_months`` and ``Sex`` from ``household_roster`` first — the
        WB code likewise merges the roster for ``age``/``female`` before the
        ``zscore06`` call.
    who_reference : dict[str, pd.DataFrame] or callable
        The WHO 2006 LMS parameter tables.  Either:

        - a dict mapping indicator → DataFrame with columns
          ``['sex', 'x', 'L', 'M', 'S']`` where ``x`` is age-in-months for
          ``'haz'``/``'waz'``/``'bmiz'`` and height-in-cm for ``'whz'``, and
          ``sex`` is ``1``/``2`` (male/female, WHO convention) — keys
          ``'haz'``, ``'waz'``, ``'whz'``, ``'bmiz'`` (indicators with no
          table provided are skipped); or
        - a callable ``who_reference(indicator, sex, x) -> (L, M, S)`` for
          callers who back the lookup with ``pygrowup`` or the WHO igrowup
          tables directly.

        The igrowup tables are obtainable from
        https://www.who.int/tools/child-growth-standards/software (the same
        reference the Stata ``zscore06`` macro installs).
    weight_col, height_col : str
        Measurement columns (kg, cm).
    age_col : str, default 'Age_months'
        Child age in months.  Malawi and Ethiopia serve years x 12 + months;
        the WB code uses years x 12 there, so its scores differ (GH #2355).
    sex_col : str, default 'Sex'
        Child sex column, values ``male_value`` / ``female_value``.
    male_value, female_value : default 'M' / 'F'
        Sex labels in ``sex_col`` mapped to WHO ``1`` / ``2``.
    flag : bool, default True
        Apply the WHO biological-plausibility flagging (set implausible
        z-scores missing).

    Returns
    -------
    pd.DataFrame
        ``anthropometry``'s index plus columns ``haz06``, ``waz06``,
        ``whz06``, ``bmiz06`` (whichever the reference supplies) and the
        derived booleans ``stunting`` (``haz06 < -2``) and ``wasting``
        (``whz06 < -2``).  Rows outside the WHO age domain (typically
        0-60 months) get missing z-scores.

    Notes
    -----
    Divergence from WB: identical *method* to ``zscore06``; numeric agreement
    is to the precision of the supplied reference table and the linear
    interpolation between its tabulated ``x`` points (WHO tables are at
    integer months / 0.1 cm — we interpolate linearly in ``x``, as the WHO
    macro does).  Because the reference is an explicit input, results match
    the WB exactly when fed the same WHO igrowup tables and the same ages.  The
    ages differ for Malawi and Ethiopia (see ``age_col``).  ``bmiz06`` uses
    ``BMI = weight / (height/100) ** 2``.
    """
    df = anthropometry
    if has_country(df):
        country_codes(df, 'anthropometry_zscores')
    for c in (weight_col, height_col, age_col, sex_col):
        if c not in df.columns:
            raise ValueError(
                f"anthropometry must carry a {c!r} column (join Age_months / "
                "Sex from household_roster when the feature lacks them)")

    weight = pd.to_numeric(df[weight_col], errors='coerce')
    height = pd.to_numeric(df[height_col], errors='coerce')
    age = pd.to_numeric(df[age_col], errors='coerce')
    sex_raw = df[sex_col].astype(str)
    sex = pd.Series(np.nan, index=df.index, dtype='float64')
    sex[sex_raw == str(male_value)] = 1.0
    sex[sex_raw == str(female_value)] = 2.0
    bmi = weight / (height / 100.0) ** 2

    # indicator → (measurement Series, x-axis Series)
    specs = {
        'haz': (height, age),
        'waz': (weight, age),
        'whz': (weight, height),
        'bmiz': (bmi, age),
    }

    def _lms(indicator, sx, xv):
        """Vectorised (L, M, S) lookup with linear interpolation in x."""
        if callable(who_reference):
            L = np.empty(len(sx)); M = np.empty(len(sx)); S = np.empty(len(sx))
            for idx in range(len(sx)):
                if np.isnan(sx[idx]) or np.isnan(xv[idx]):
                    L[idx] = M[idx] = S[idx] = np.nan
                    continue
                try:
                    l, m, s = who_reference(indicator, sx[idx], xv[idx])
                except Exception:
                    l = m = s = np.nan
                L[idx], M[idx], S[idx] = l, m, s
            return L, M, S
        table = who_reference.get(indicator)
        if table is None:
            return None
        L = np.full(len(sx), np.nan)
        M = np.full(len(sx), np.nan)
        S = np.full(len(sx), np.nan)
        for sex_code in (1.0, 2.0):
            sub = table[table['sex'].astype(float) == sex_code].sort_values('x')
            if sub.empty:
                continue
            mask = sx == sex_code
            xs = sub['x'].to_numpy(dtype=float)
            xq = xv[mask]
            # linear interpolation; out-of-domain → NaN
            inb = (xq >= xs.min()) & (xq <= xs.max())
            for param, dest in (('L', L), ('M', M), ('S', S)):
                yp = sub[param].to_numpy(dtype=float)
                vals = np.interp(xq, xs, yp)
                vals = np.where(inb, vals, np.nan)
                dest_idx = np.where(mask)[0]
                dest[dest_idx] = vals
        return L, M, S

    def _zscore(y, L, M, S):
        y = y.to_numpy(dtype=float)
        with np.errstate(divide='ignore', invalid='ignore'):
            z = np.where(L != 0,
                         ((y / M) ** L - 1.0) / (L * S),
                         np.log(y / M) / S)
            # WHO restricted formula in the tails (|z| > 3).
            def cutoff(k):
                return M * (1.0 + L * S * k) ** (1.0 / L)
            sd3pos = cutoff(3) - cutoff(2)
            sd3neg = cutoff(-2) - cutoff(-3)
            zhi = 3.0 + (y - cutoff(3)) / sd3pos
            zlo = -3.0 + (y - cutoff(-3)) / sd3neg
            z = np.where(z > 3.0, zhi, z)
            z = np.where(z < -3.0, zlo, z)
        return z

    out = pd.DataFrame(index=df.index)
    sx = sex.to_numpy(dtype=float)
    name_map = {'haz': 'haz06', 'waz': 'waz06', 'whz': 'whz06',
                'bmiz': 'bmiz06'}
    for indicator, (meas, xaxis) in specs.items():
        lms = _lms(indicator, sx, xaxis.to_numpy(dtype=float))
        if lms is None:
            continue
        L, M, S = lms
        z = _zscore(meas, L, M, S)
        col = name_map[indicator]
        if flag:
            lo, hi = _WHO_FLAG_BOUNDS[col]
            z = np.where((z >= lo) & (z <= hi), z, np.nan)
        out[col] = z

    if 'haz06' in out.columns:
        out['stunting'] = (out['haz06'] < -2).where(out['haz06'].notna())
    if 'whz06' in out.columns:
        out['wasting'] = (out['whz06'] < -2).where(out['whz06'].notna())
    return out
