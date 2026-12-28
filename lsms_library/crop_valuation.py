"""Opt-in valuation of ``crop_disposition``'s use rows (GH #2015 stage 2).

``Country(c).crop_disposition(valuation='sale_price')`` (and
``Feature('crop_disposition')(valuation='sale_price')``) serves the table with
a kilogram and a value on every use row the survey's own crop sales can price.
The default call is untouched: nothing here runs unless the caller asks (ruling
Q1 (a), 2026-12-22).  This module is imported by no country script and runs
after ``_finalize_result``, so it is in no build fingerprint.

Every value the default call serves is served unchanged; a valued call only
fills ``Quantity_kg`` and ``Value`` where the default serves NA, and adds four
columns.

What a valued call adds, per row
--------------------------------
``Quantity_kg``
    The instrument's own kilograms, as served (``KgSource = 'survey_kg'``).
    Where there are none: ``Quantity`` times the factor of a table the CALLER
    passes as ``shipped_factors=`` (``'shipped'``,
    ``::crop_disposition::kg-shipped-factor``; ruling Q8-1, 2026-12-22: never
    by default), else the mass the unit's label states or the country's
    declared ``u_kg`` (``'metric'``, ``::crop_disposition::kg-stated-mass``).
    Both are crop_production's ``harvest_kg_factors``, its ``shipped`` and
    ``metric`` layers only and in its order, as ``harvest_kg(shipped_factors=)``
    serves them; volumes are not read as masses.  On a use row in a unit that
    states no mass, below both: the kilograms per unit the same wave's sales
    of the crop imply, in the row's own state (``'price_implied'``,
    ``::crop_disposition::kg-price-implied``; ruling Q2 (a)), from #2261's
    ``harvest_kg_factors(price_implied=True)`` with its guards.  ``0`` beside a
    zero quantity (``'zero'``); else ``'none'``.
``Value``
    The value the default call serves (a sale's own amount, ``0`` on a sold
    ``gate-no``): ``ValuationSource = 'reported'``.  ``0`` beside a zero
    quantity (``'zero'``).  Else, in this order: the household's own sales of
    the crop in the same state and unit (``own_sale_unit``), or per kilogram
    (``own_sale_kg``); the median price of the sales of the crop in the same
    state and unit, in the finest of ``v`` -> ``District`` (keyed with its
    ``Region``) -> ``Region`` -> national holding at least 10 sales
    (``median_sale_unit``, ruling Q4 (a)); the same ladder per kilogram
    (``median_sale_kg``); then the national median of fewer than 10 sales,
    per unit and per kilogram, each under its own key
    (``median_sale_unit_thin``, ``median_sale_kg_thin``; ruling Q4 (a) gives
    them their own keys, and their place after every 10-sale cell, the
    per-kilogram ones included, is ruled too, 2026-12-22).  States are never pooled: a sale prices only a use in
    the state it was sold in.  NA with a reason (``valuation_withheld``) where
    nothing prices the row.
``KgSource``, ``ValuationSource``, ``valuation_level``, ``valuation_withheld``, ``valuation_caution``
    The per-row carriers.  A row carrying them carries no new ``Derivation``
    key (one carrier per row); the registry entries are listed in
    ``attrs['derivations']`` with their row counts, on valued calls only.

Donors (rulings Q6 (a) and (b))
-------------------------------
A donor is a sold row with ``Response = 'reported'``, a positive quantity and a
positive value.  Ethiopia's section 12 sales of W1-W3 (tree and root crops)
donate too (ruling Q8-4, 2026-12-22): ``crop_production`` serves each on the
row whose ``Derivation`` carries ``Ethiopia::crop_production::sect12-sale-period``,
the crop's one section 9 row or a Farm-level row of its own, and they are read
by that key.  The lines read there only set prices; they add no row to the table
(:data:`EXTRA_SALE_DONORS`).
``crop_disposition`` serves the same sales as ``sold`` rows of its own
(``production_obs`` ``reported:s12:``, GH #2125); those keep their recorded value and do
not donate, so none donates twice.  A sale ``crop_production`` attaches nowhere donates
nothing.
A served donor wave in which no row carries the key warns
:class:`DonorSalesMissingWarning`.
A ``contradicts-gate`` row (an amount beside a gate No, or a 0 beside a Yes)
neither donates nor is valued, since nothing says which answer to believe; it is counted (``contradicts_gate``; by ruling, 2026-12-22).  A sale Site Q
flags on ``Quantity``, ``Quantity_kg`` (either tail) or ``Value`` (upper tail)
never donates (GH #2263).  A per-unit donor
needs a usable unit (``quantity_audit._usable_units``) that is not the
country's catch-all (``transformations.catch_all_units``, the shared list,
read, never copied).  A per-kilogram donor needs kilograms and must not carry the F4 sack
signature (:func:`f4_signature`).  The price-implied kilograms read the same
donors, F4 sacks left out (their price per kilogram is the one Q6 (b) bars).  A use row whose ``Quantity`` or
``Quantity_kg`` Site Q flags is not valued and is counted
(``quantity_implausibly_high`` / ``_low``).

Sale prices are compared first (maintainer ruling, 2026-12-24)
-------------------------------------------------------------
Each priced sale is compared with the median price of at least three OTHER
households, one vote each (a household's total value over its total quantity):
the same wave, crop, state and unit; where fewer than three sold that, the same
crop and state per kilogram; then the crop in any state per kilogram.  That last
step only judges a price and never supplies one, so states are still never pooled
(Q3).  The kilograms are the instrument's own or a mass the unit states, never a
caller's shipped factor, so ``shipped_factors=`` moves no verdict.  An F4 sale's
kilograms neither judge nor are judged.
A price more than 10 times the median, or less than a tenth of it
(``quantity_audit.SURVEY_KG_PRICE_BAND``, #1559's), is implausible.  The sale
stays as recorded and prices nothing:
- a use its own household's implausible sale would have priced, where no other sale
  of the household prices it, is left blank, not given the median
  (``own_sale_price_implausible``);
- it leaves every median that prices a use, and the price-implied kilograms (it still
  votes in the medians the other sales are compared with); a use that only such sales
  could price is left blank too (``only_implausible_sale_prices``).
A price outside the band is kept all the same where the sale's NEIGHBOURS support it
(ruling, 2026-12-24): where it is within 3 times (:data:`NEIGHBOUR_BAND`) of the median of
at least three other households of the sale's own cluster (``v``), same wave, crop and
state, on the basis that failed it (per unit, else per kilogram).  The neighbours vote whether or not
their own sales are outside the band, so a cluster whose prices really differ from the
country's comes back whole; so does one whose sellers share an error.  A kept sale is an
ordinary one: it prices uses, votes in every median and has no ``valuation_caution``.
The record counts them (``donors['kept_by_neighbours']``).
A sale with too few other sellers to compare keeps its price and is counted.
``valuation_caution`` names these cases and two more on rows that keep their value
(:data:`VALUATION_CAUTIONS`): a use priced from fewer than three selling
households, and a use priced only by own sales that could not be compared.
A call that finds any warns once (:class:`SalePriceScreenWarning`), with the same
names, and the record counts them per wave.

A share of the crop (``crop_disposition_uses.SHARE_USES``: ``Percent``, no amount) is
neither priced, a donor nor given kilograms: its reason is ``share_not_amount``, and
:func:`gross_output_check` leaves it out.

Withheld households (GH #2289)
------------------------------
``holdout=`` names households whose sales price nothing, so that their uses,
and the sales themselves, can be predicted from everybody else's.  They leave
every donor role at once: the own-sale prices, the medians and their counts,
the price-implied kilograms, and the donors read from another table.  Site Q and
the price comparison judge the remaining sales without them, so no withheld sale
reaches a prediction through a screen either, and none gets a verdict.  Every row is still served, with a sale's
recorded amount.  The record counts the withheld sales per source and wave
(``record['holdout']``).  Omitted, nothing changes, the record included.

Ids are as the table serves them, after the panel link.  A raw id from the
survey file may be served under another name, or be the served id of a different
household, which would then be withheld instead.

:func:`sale_kg_check` (GH #2263) compares a sale's two amounts, ``Quantity_kg``
and ``Quantity`` times the kilograms one unit stands for, and says where that
weight comes from.  A report: it changes nothing and applies no threshold.

Refused by ruling (2026-12-22): a state-conversion rung (Q3; its rows stay
``no_sale_in_state`` / ``sale_in_state_other_unit_no_kg``: no estimator both
reached a use with no sale in its state and beat the unconverted price) and a
food-purchase rung (Q5; purchase prices run 1.3-2.3x farm gate, and it would
value about 15 rows).  Ethiopia's W2/W3 uses, asked as "was (or will be)", are
valued as recorded (Q8-3), and W5's sale value, sales paid in goods included,
is the sale's price (Q8-2).

:func:`gross_output_check` (ruling Q7 (a) with (i)) adds a valued frame up per
household-crop, puts each in #2015's population from the served
``harvest_finished`` / ``harvest_recorded`` flags, and reports the unvalued
remainder.  It changes nothing.  It covers Mali and Burkina Faso.  Ethiopia's
2018-19 and 2021-22 are reported by
``ethiopia_gross_output.household_crop_check`` (GH #2298, rulings 2026-12-23), on
household-crops not known unfinished; its rows are left out here, and a structured
record says so (:data:`GROSS_OUTPUT_NOT_BUILT`).
"""
from __future__ import annotations

import warnings
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
import pandas as pd

from ._pooled import refuse_pooled
from .crop_disposition_uses import is_share
from .quantity_audit import SURVEY_KG_PRICE_BAND

#: The values ``crop_disposition(valuation=...)`` accepts.
VALUATIONS = ('sale_price',)

#: ``attrs`` key of the per-call counts, ``{country: record}``.
ATTRS_KEY = 'crop_disposition_valuation'

#: Price ladder threshold: sales per cell (ruling Q4 (a)).
THRESHOLD = 10

#: How far a sale's price may lie from the other sellers' median: below the first
#: or above the second times it is implausible (ruling, 2026-12-24).
SALE_PRICE_BAND = SURVEY_KG_PRICE_BAND

#: The other selling households a comparison needs, and the sellers below which a
#: median price is marked (ruling, 2026-12-24).
MIN_SELLERS = 3

#: A sale outside the band is kept where at least :data:`MIN_NEIGHBOURS` other
#: households of its cluster sold, at a median price it is within 3 times of (ruling,
#: 2026-12-24).  Not 10: a sale 11 times off the country's price and 9 times off its
#: neighbours' would then be kept, which is what all 26 such sales of Uganda were like.
MIN_NEIGHBOURS = 3
NEIGHBOUR_BAND = (1 / 3, 3.0)

#: What a sale's price was compared with, in order.
SALE_PRICE_COMPARISONS = ('unit_same_state', 'kg_same_state', 'kg_any_state')

#: ``valuation_caution``: on a sale row, what the comparison found; on a valued use,
#: a weakness of its price.  NA elsewhere.
SALE_PRICE_CAUTIONS = (
    'sale_price_implausibly_high',   # above the band: the sale prices nothing
    'sale_price_implausibly_low',    # below it
    'sale_price_not_compared',       # too few other sellers: it keeps its price
)
USE_CAUTIONS = (
    'priced_from_fewer_than_three_sellers',  # a median over one or two households
    'own_sale_price_not_compared',           # priced only by own sales not compared
)
VALUATION_CAUTIONS = SALE_PRICE_CAUTIONS + USE_CAUTIONS

#: Where a row's kilograms come from.
KG_SOURCES = ('survey_kg', 'shipped', 'metric', 'price_implied', 'zero', 'none')

#: The ``KgSource`` values that are registered derivations (``harvest_kg_factors``
#: layers, in its precedence).
_KG_DERIVED = ('shipped', 'metric', 'price_implied')

#: The ``harvest_kg_factors`` layers a row's kilograms may come from here.
KG_DERIVED_LAYERS = _KG_DERIVED

#: Why a price-implied offer to a use row was refused: the rung's own reasons
#: (``transformations.PRICE_IMPLIED_REFUSAL_REASONS``), and ``state_pooled``
#: (its ``t,j,u`` rung, where the crop records a state; ruling Q3 (a)).
PRICE_IMPLIED_REFUSED = ('catch_all', 'refused_evidence', 'above_max', 'above_cart_max',
                         'state_pooled')

#: The price-implied rung's numbers kept per use row (``kg_price_<name>``).
_IMPLIED_NUMBERS = ('implied', 'unit_price', 'kg_price', 'n_unit', 'n_kg')

#: Where a row's value comes from, in precedence order.
VALUATION_SOURCES = ('reported', 'zero', 'own_sale_unit', 'own_sale_kg',
                     'median_sale_unit', 'median_sale_unit_thin',
                     'median_sale_kg', 'median_sale_kg_thin', 'none')

#: Why a row is not valued (``valuation_withheld``); partitions the ``none`` rows.
WITHHELD_REASONS = (
    'share_not_amount',        # a share_* use: a proportion, never an amount (GH #2125)
    'not_reported',            # coded, gate-yes-blank, blank: no amount is known
    'contradicts_gate',        # an amount that contradicts its gate (by ruling, not valued)
    'quantity_zero_kg_positive',  # a recorded 0 beside positive instrument kilograms
    'no_quantity',             # reported, but no quantity (a loss as a share only)
    'sale_value_missing',      # a sold quantity with no value
    'quantity_implausibly_high',  # Site Q's upper tail flags Quantity or Quantity_kg
    'quantity_implausibly_low',   # Site Q's lower tail flags Quantity or Quantity_kg
    'own_sale_price_implausible',    # the household's own sale is outside the band
    'only_implausible_sale_prices',  # only other households' such sales could price it
    'no_sale_of_crop',         # no donating sale of the crop in the wave
    'no_sale_in_state',        # sold, but never in this use's state (Q3 stub)
    'kg_no_kg_sale_in_state',  # has kilograms; no kilogram-priced sale in state
    'unit_catch_all_no_kg',    # a catch-all unit, and no kilograms
    'unit_unusable_no_kg',     # no usable unit, and no kilograms
    'sale_in_state_other_unit_no_kg',  # sold in this state, not in this unit
)

#: The framework registry key of each derived ``ValuationSource`` / ``KgSource``.
DERIVATION_KEYS = {
    'own_sale_unit': '::crop_disposition::value-own-sale-price-unit',
    'own_sale_kg': '::crop_disposition::value-own-sale-price-kg',
    'median_sale_unit': '::crop_disposition::value-median-sale-price-unit',
    'median_sale_unit_thin': '::crop_disposition::value-thin-national-sale-price-unit',
    'median_sale_kg': '::crop_disposition::value-median-sale-price-kg',
    'median_sale_kg_thin': '::crop_disposition::value-thin-national-sale-price-kg',
    'shipped': '::crop_disposition::kg-shipped-factor',
    'metric': '::crop_disposition::kg-stated-mass',
    'price_implied': '::crop_disposition::kg-price-implied',
}

#: Sales OUTSIDE ``crop_disposition`` that donate prices to its uses.  Ethiopia
#: W1-W3: section 12 sales of tree and root crops, which section 11 lists only
#: as exceptions.  ``crop_production`` serves a section 12 sale
#: (``Quantity_sold``, ``Unit_sold``, ``Value_sold``) on two kinds of row: the
#: section 9 harvest row of its holder and crop where there is exactly one
#: (``reported:crop_code:<n>``), or else a row of its own
#: (``reported:s12:<holder>:<crop>``: Farm-level, or in W1 the field row of a line
#: with a Q3 harvest).  Both carry the ``derivation_key``, so the donors are the
#: rows carrying it as one member of their ``Derivation`` (GH #2015 review
#: 889c06b8: a ``reported:s12:`` prefix read 4,032 of 7,142 priced sales).  A
#: keyed row never also holds a section 11 sale (``ethiopia._attach_sect12_sales``
#: uses no section 12 line whose holder and crop are in section 11); a row that
#: did would be counted twice, so one carrying an ``own_sale_keys`` key or an
#: ``own_sale_prefixes`` observation raises :class:`DonorOverlapError`, and a
#: frame with rows and no ``Derivation`` column, whose donors cannot be told,
#: raises :class:`DonorDerivationMissingError`.  A donor wave the call serves in
#: which no row carries the key warns :class:`DonorSalesMissingWarning` and is
#: valued without them.  Donors only: the lines read there add no row to
#: the table (ruling Q8-4, @ligon 2026-12-22).  A sale Site Q
#: flags in ``crop_production`` donates nothing, as for the table's own sales.
EXTRA_SALE_DONORS = {
    'Ethiopia': {'table': 'crop_production',
                 'derivation_key': 'Ethiopia::crop_production::sect12-sale-period',
                 'own_sale_keys': ('Ethiopia::crop_production::hh-crop-sale-single-row',),
                 'own_sale_prefixes': ('reported:s11:',),
                 # GH #2125: crop_disposition serves the same section 12 sales as
                 # sold rows of its own.  They donate once, through crop_production
                 # (ruling Q8-4), so the table's own copies do not donate.
                 'same_sale_prefixes': ('reported:s12:',),
                 'waves': ('2011-12', '2013-14', '2015-16'), 'name': 'section_12_sales'},
}

#: The geography rungs above ``v``, finest first.  ``District`` is keyed with
#: its ``Region``, so a District code repeated in two Regions names two cells.
#: No served District repeats today: Ethiopia's carries its Region since GH
#: #2156 (``'RRZZ'``), and in step ``cdb-s7-chk`` no District of Ethiopia or
#: Burkina Faso, in any wave, is in more than one Region (Mali serves none),
#: nor is any of Uganda (2026-12-23, the served ``cluster_features``).
#: The pair is kept, as ``transformations.PURCHASE_GAP_QUALIFIED_GEO`` keeps it.
#: A row missing a rung's geography pools with no other row there.
_GEO_RUNGS = ('v', 'District', 'Region')


class CropValuationError(ValueError):
    """An invalid ``crop_disposition(valuation=...)`` request."""


class DonorOverlapError(Exception):
    """A row read as an outside donor (:data:`EXTRA_SALE_DONORS`) also holds a
    sale of the table's own, so its sale would be counted twice.

    An ``Exception``, not a ``ValueError``: it is a fact about the served
    data, never a failed build to fall back from (CLAUDE.md, "A Failure Must
    Not Read as Absence").
    """


class DonorDerivationMissingError(Exception):
    """The table read for outside donors (:data:`EXTRA_SALE_DONORS`) serves rows
    but no ``Derivation`` column, so its donors, chosen by their derivation
    key, cannot be told.  Read as no donors, the call would silently value
    without them.  An ``Exception``, as :class:`DonorOverlapError`.
    """


class DonorSalesMissingWarning(UserWarning):
    """A donor wave the call serves (:data:`EXTRA_SALE_DONORS`) has no usable
    donor.  Either no row carries the donor key: the table served no rows for
    it, or none of them is keyed (a renamed key upstream, a lost stamp).  Or
    rows carry it, and none still has all three of a positive ``Quantity_sold``,
    a positive ``Value_sold`` and a ``Unit_sold`` that names a unit (PR #2314
    review, N3).  The wave is valued from the table's own sales only, which is
    what a wave with genuinely no outside sales would get, so it is said rather
    than read as absence (PR #2287 review, F2).  Judged before Site Q, the
    catch-all units and ``holdout=``: a wave whose donors those leave out is
    counted in the record and does not warn.  A donor wave the call does not
    serve is not read and never warns.
    """


class HoldoutNotMatchedWarning(UserWarning):
    """``holdout=`` names households the call does not serve, so no sale of
    theirs was withheld.  Raised whether none or only some are missing: an id in
    another form (raw, or without its leading zeros) looks the same as a
    household with no crops in the waves read.  The message gives counts, never
    an id; the record has them on every call.
    """


class SalePriceScreenWarning(UserWarning):
    """A valued call compared the sale prices and left some out, or priced uses from
    fewer than three sellers.  Counts only, under the names ``valuation_withheld``,
    ``valuation_caution`` and the record use.
    """


class Holdout:
    """The households a ``holdout=`` names, read once (:func:`read_holdout`).

    ``by_country`` is ``{country: frozenset of ids}``, or None where the caller
    passed ids alone, which are then ``ids``.  ``read`` is the countries the
    call reads, once :meth:`require_read` has passed them.
    """

    __slots__ = ('by_country', 'ids', 'read', 'table')

    def __init__(self, by_country=None, ids=None, table='crop_disposition'):
        self.by_country = by_country
        self.ids = ids
        self.read = frozenset()
        self.table = table

    def of(self, country: str) -> frozenset:
        """The ids withheld in *country*; empty where a mapping omits it."""
        if self.by_country is None:
            return self.ids
        return self.by_country.get(country, frozenset())

    def require_countries(self) -> None:
        """Refuse ids alone where more than one country could read them."""
        if self.by_country is None:
            raise CropValuationError(
                f"Feature('{self.table}')(holdout=...) needs {{country: households}}: "
                "household ids repeat across countries, so ids alone would withhold "
                "unrelated households")

    def require_read(self, countries: Iterable[str]) -> None:
        """Refuse a named country the call does not read: it would withhold nothing.

        *countries* are those the call reads.  Omitting one of them is fine.
        One rule for ``Feature`` and ``Country``: a ``Country`` call reads one
        country, so a mapping that also names others is refused there, even
        when it names this one.  ``Feature`` checks once for the whole call,
        and each country it then reads finds itself in ``read``.
        """
        countries = frozenset(countries)
        if self.by_country is None or (countries and countries <= self.read):
            return
        unread = sorted(set(self.by_country) - countries)
        if unread:
            raise CropValuationError(
                f"{self.table}() holdout= names {', '.join(unread)}, which this call "
                f"does not read, so nothing would be withheld there.  It reads "
                f"{', '.join(sorted(countries)) or 'no country'}; name only countries it reads")
        self.read = countries


def _household_ids(households: Any, table: str = 'crop_disposition') -> frozenset:
    if isinstance(households, (str, bytes, Mapping, pd.DataFrame)) or not isinstance(
            households, Iterable):
        raise CropValuationError(
            f"{table}() holdout= must be a collection of household ids (index "
            f"level i), or {{country: such a collection}}; got {type(households).__name__}")
    ids = list(households)
    bad = next((x for x in ids if not isinstance(x, str) or not x.strip()), None)
    if bad is not None or any(x is None for x in ids):
        got = 'blank string' if isinstance(bad, str) else type(bad).__name__
        raise CropValuationError(
            f"{table}() holdout= holds household ids as the table serves them, "
            f"non-empty strings; got a {got}.  For a boolean flag on a "
            "served frame pass df.index.get_level_values('i')[flag].")
    return frozenset(ids)


def _meant_countries(keys: Iterable[Any], known: Iterable[str]) -> list[str]:
    """The countries of *known* that a key of *keys* nearly spells.

    Never the key itself, which may be a household id; one holding a digit is
    not taken for a country at all.
    """
    import difflib
    folded = {k.casefold(): k for k in known}
    got = set()
    for key in keys:
        if isinstance(key, str) and not any(ch.isdigit() for ch in key):
            word = '_'.join(key.casefold().split())
            got.update(difflib.get_close_matches(word, folded, n=1, cutoff=0.7))
    return sorted(folded[k] for k in got)


def read_holdout(holdout: Any, valuation: Any, table: str = 'crop_disposition') -> Holdout | None:
    """``holdout=`` as a :class:`Holdout`, refusing what cannot name households.

    Before any read.  No refusal prints an id, nor a mapping key it does not
    recognise: ``{household: flag}`` reads as a mapping whose keys are ids.  A
    country name with no config is refused, since it would withhold nothing;
    :meth:`Holdout.require_read` refuses one the call does not read.
    """
    if holdout is None:
        return None
    if valuation is None and table == 'crop_disposition':
        raise TypeError(
            "crop_disposition() holdout= withholds households' sales from the prices of "
            "valuation=; pass valuation='sale_price' as well")
    if isinstance(holdout, Holdout):
        return holdout
    if not isinstance(holdout, Mapping):
        return Holdout(ids=_household_ids(holdout, table), table=table)
    from .paths import countries_root
    known = {p.parent.parent.name for p in countries_root().glob('*/_/data_scheme.yml')}
    unknown = [c for c in holdout if not isinstance(c, str) or c not in known]
    if unknown:
        meant = _meant_countries(unknown, known)
        raise CropValuationError(
            f"{table}() holdout= takes a mapping as {{country: households}}, and "
            f"{len(unknown)} of its {len(holdout)} keys are no country of the library."
            + (f"  Did you mean {', '.join(meant)}?" if meant else '')
            + "  Household ids go in a list, or in {country: list}; for a flag per "
            "household pass the ids it flags, never {household: flag}.")
    return Holdout(by_country={c: _household_ids(x, table) for c, x in holdout.items()}, table=table)


def check_shipped_factors(shipped_factors: Any, valuation: Any) -> None:
    """Refuse a ``shipped_factors=`` that cannot be a factor table, before any read.

    The join itself is ``transformations._shipped_factor_lookup``'s, which
    refuses an ambiguous or unit-less table when the rows are known.
    """
    if shipped_factors is None:
        return
    if valuation is None:
        raise TypeError(
            "crop_disposition() shipped_factors= gives kilograms to use rows "
            "only under valuation=; pass valuation='sale_price' as well")
    if not isinstance(shipped_factors, pd.DataFrame) or 'KgFactor' not in shipped_factors.columns:
        raise CropValuationError(
            "crop_disposition() shipped_factors= must be a DataFrame with a "
            "'KgFactor' column (kg per ONE unit of the row's u), keyed on 'u' and "
            "any of t, j / crop, condition, country, as harvest_kg takes it; got "
            f"{type(shipped_factors).__name__}")


def check_valuation(valuation: Any) -> str:
    """The accepted *valuation*, or :class:`CropValuationError`."""
    if not isinstance(valuation, str) or valuation not in VALUATIONS:
        raise CropValuationError(
            f"crop_disposition() valuation= must be one of {list(VALUATIONS)}; "
            f"got {valuation!r}")
    return valuation


# ---------------------------------------------------------------------------
# the catch-all list is transformations.CATCH_ALL_UNITS (issue 2457)
# ---------------------------------------------------------------------------

def _catch_all_units(country: str) -> tuple[tuple[str, ...], bool]:
    """``(labels, available)``: the catch-all units of *country*.

    ``transformations.catch_all_units``, the one shared list (issue 2457);
    never copied here (ruling Q2 (a)).  ``available`` is always True since the
    list and this module ship together; it stays in the record's shape.
    """
    from .transformations import catch_all_units
    return catch_all_units(country), True


def _in_labels(labels: np.ndarray, listed: Iterable[str]) -> np.ndarray:
    want = {str(x).strip().casefold() for x in listed}
    if not want:
        return np.zeros(len(labels), dtype=bool)
    return np.array([x is not None and not pd.isna(x) and str(x).strip().casefold() in want
                     for x in labels], dtype=bool)


def f4_signature(units: Any, quantity: Any, kilograms: Any) -> np.ndarray:
    """The F4 sack signature on sale rows (``data_info.yml``, ``Quantity_sold_kg``).

    A sized sack is a unit whose label starts ``Sac`` and states a mass
    (``Sac (100 Kg)``).  True where five or more such sacks carry kilograms
    within 25% of ONE sack's stated mass, or more than one sack carries
    kilograms equal to the sack count.  Such a row's per-kilogram price is
    wrong by about the count or the stated mass, so it never donates one
    (ruling Q6 (b)).
    """
    from .quantity_audit import _stated_masses
    u = np.asarray(units, dtype=object)
    q = pd.to_numeric(pd.Series(quantity), errors='coerce').to_numpy(dtype=float)
    kg = pd.to_numeric(pd.Series(kilograms), errors='coerce').to_numpy(dtype=float)
    cats, codes = np.unique(np.array(['' if x is None or pd.isna(x) else str(x) for x in u],
                                     dtype=object), return_inverse=True)
    mass = _stated_masses(cats)[codes]
    sack = np.array([str(c).strip().casefold().startswith('sac') for c in cats],
                    dtype=bool)[codes] & np.isfinite(mass)
    with np.errstate(invalid='ignore', divide='ignore'):
        one_sack = (q >= 5) & (np.abs(kg / mass - 1) <= 0.25)
        count = (q > 1) & (kg == q)
    return sack & np.isfinite(kg) & (kg > 0) & (one_sack | count)


# ---------------------------------------------------------------------------
# kilograms
# ---------------------------------------------------------------------------

def _scoped_shipped_factors(shipped_factors, country_name):
    """``(table, note)``: None and a note when the table's ``country`` key omits us.

    A table keyed on ``country`` that names no row for this country offers it
    nothing, which is not a failed join: a ``Feature`` call hands every country
    the same table.  Any other table is joined (and warns, if nothing matches).
    """
    if shipped_factors is None:
        return None, None
    names = [n for n in (shipped_factors.index.names or []) if n is not None]
    if 'country' in names:
        listed = shipped_factors.index.get_level_values('country')
    elif 'country' in shipped_factors.columns:
        listed = shipped_factors['country']
    else:
        return shipped_factors, None
    if str(country_name) in {str(x) for x in pd.unique(listed) if not pd.isna(x)}:
        return shipped_factors, None
    return None, f'the table has no row for country {country_name!r}'


def factor_table_digest(shipped_factors, country_name) -> str:
    """A digest of what a factor table says for one country, for comparing two tables.

    Over the join keys as the ladder compares them and the usable factors, in any
    row order and with the keys as columns or index levels; ``Source`` is left out.
    A table keyed on ``country`` is read for *country_name*'s rows only, and one that
    :func:`_scoped_shipped_factors` leaves out says what an empty table says: nothing.
    """
    from hashlib import sha256

    from .transformations import (SHIPPED_FACTOR_JOIN_LEVELS, _normalise_join_key,
                                  _shipped_table_key, _valid_factor)
    sf, _ = _scoped_shipped_factors(shipped_factors, country_name)
    if sf is None:
        sf = shipped_factors.iloc[:0]
    keys = [k for k in SHIPPED_FACTOR_JOIN_LEVELS if k in sf.index.names or k in sf.columns]
    cols = {k: [str(x) for x in _normalise_join_key(_shipped_table_key(sf, k))] for k in keys}
    mine = [True] * len(sf)
    if 'country' in cols:
        want = _normalise_join_key(pd.Series([country_name]))[0]
        mine = [x == want for x in cols.pop('country')]
    factors = [repr(float(x)) for x in _valid_factor(sf['KgFactor'])]
    rows = sorted(r[1:] for r in zip(mine, *cols.values(), factors) if r[0])
    return sha256(repr((list(cols) if rows else [], rows)).encode()).hexdigest()[:16]


def _known_state(state: np.ndarray) -> np.ndarray:
    """True where a crop state is recorded (not ``'NA'``, blank or ``unknown...``)."""
    return np.array([x not in ('', 'NA') and not str(x).casefold().startswith('unknown')
                     for x in state], dtype=bool)


def _stated_kilograms(country, units, quantity, condition, rows, *, t, crop,
                      shipped_factors=None, sales=None, value=None, implied_rows=None):
    """``(kg, layer, offered, rejected, implied)``: ``Quantity`` times a factor.

    crop_production's own ladder, ``transformations.harvest_kg_factors``, run
    on the rows shaped as crop_production rows, and only its ``shipped``,
    ``metric`` and ``price_implied`` layers accepted, in its order:
    - a factor from the caller's *shipped_factors* table (ruling Q8-1,
      2026-12-22: only when the caller passes one, as
      ``harvest_kg(shipped_factors=)`` takes it);
    - else the country's declared ``u_kg``, ``KNOWN_METRIC`` or a mass the
      label states (``metric``).  Volumes are not read as masses
      (``volume_as_mass=False``): a litre of grain is not a kilogram;
    - else, on a use row (*implied_rows*) in a unit that states no mass,
      #2261's ``price_implied`` rung (ruling Q2 (a)): the median price per
      unit of the wave's *sales* of the crop in the row's unit and state, over
      their median price per kilogram (sales in ``Kg`` or a unit stating its
      mass), with that rung's own guards (catch-all units, the 250 kg cap,
      carts to 682 kg, a refused weight never replaced).  Its second rung,
      ``t,j,u``, pools crop states, so it is accepted only where neither the
      row nor any of the *sales* the reference reads (the wave's donors of the
      crop, less F4 sacks) records a state (Ethiopia); elsewhere it is refused
      (``state_pooled``), as ruling Q3 (a) refuses a state conversion.  It
      ranks below ``shipped`` and ``metric``, as in ``harvest_kg``.  A shipped
      factor of 0 or below is no offer, so a lower layer, this one included,
      may serve the row; a shipped factor the ladder's screen refuses
      (*rejected*) is a refused weight, and this rung does not replace it
      (``refused_evidence``; ruled 2026-12-22).  A sale is never given
      price-implied kilograms: it would then donate a price per kilogram
      computed from the price per unit it already donates.
    The price-ratio ``inferred`` layer is not ruled for uses and is not
    accepted.

    *rows* are the positions that want kilograms; *sales* (a boolean mask over
    every position) the priced sales the reference reads, with their *value*.
    A sale that wants no kilograms enters the frame as a sale only, with no
    harvest unit, so no layer serves it and no shipped table joins it.
    *layer* is ``'shipped'`` / ``'metric'`` / ``'price_implied'`` where one
    served, else None; *offered* is True where the shipped table had a factor
    for the row and *rejected* where the ladder's screen refused it
    (``kg_shipped`` / ``kg_shipped_rejected``).  *implied* holds, per use
    row, the rung that offered a factor (``rung``), the offer and its sales
    (``implied``, ``unit_price``, ``kg_price``, ``n_unit``, ``n_kg``: the
    ladder's ``kg_price_*``), and why it was refused (``refused``: the
    ladder's ``kg_price_refused_reason``, or ``state_pooled``).
    """
    from .transformations import ShippedFactorWarning, harvest_kg_factors
    n = len(quantity)
    kg = np.full(n, np.nan)
    layer_out = np.full(n, None, dtype=object)
    offered = np.zeros(n, dtype=bool)
    rejected = np.zeros(n, dtype=bool)
    implied = {'rung': np.full(n, None, dtype=object),
               'refused': np.full(n, None, dtype=object),
               **{name: np.full(n, np.nan) for name in _IMPLIED_NUMBERS}}
    sales = np.zeros(n, dtype=bool) if sales is None else np.asarray(sales, dtype=bool)
    implied_rows = (np.zeros(n, dtype=bool) if implied_rows is None
                    else np.asarray(implied_rows, dtype=bool))
    want = np.zeros(n, dtype=bool)
    want[rows] = True
    price_implied = bool(sales.any() and (implied_rows & want).any())
    if not price_implied:
        sales = np.zeros(n, dtype=bool)
    pos = np.flatnonzero(want | sales)
    if not len(pos):
        return kg, layer_out, offered, rejected, implied
    state = _strings(condition, missing='NA')
    frame = pd.DataFrame({
        'country': country.name,
        't': pd.array(t[pos], dtype='object'),
        'j': pd.array(crop[pos], dtype='object'),
        'u': pd.array(np.where(want[pos], units[pos], None), dtype='object'),
        'Quantity': quantity[pos],
        # A missing state is NA to the ladder (as harvest_kg reads it), not 'NA'.
        'condition': pd.array([None if x == 'NA' else x for x in state[pos]], dtype='object'),
    })
    # The levels a caller's table may key on: the crop goes under both names,
    # so a table keyed as crop_production is in either country (Ethiopia's j,
    # Mali's crop) joins.
    frame['crop'] = frame['j']
    if price_implied:
        ref = sales[pos]
        frame['Quantity_sold'] = np.where(ref, quantity[pos], np.nan)
        frame['Value_sold'] = np.where(ref, value[pos], np.nan)
        frame['Unit_sold'] = pd.array(np.where(ref, units[pos], None), dtype='object')
        frame['Condition_sold'] = pd.array(
            [None if (not r or x == 'NA') else x for r, x in zip(ref, state[pos])],
            dtype='object')
    try:
        unit_kg = country._unit_kg_factors()
    except Exception as exc:                                   # noqa: BLE001
        warnings.warn(f"{country.name}/crop_disposition(valuation=...): the declared "
                      f"unit masses could not be read ({type(exc).__name__}: {exc}); "
                      f"only masses the unit labels state serve kilograms.",
                      RuntimeWarning, stacklevel=3)
        unit_kg = {}
    with warnings.catch_warnings(record=True) as caught:
        # The ladder's own reports are about crop_production's screens; only a
        # shipped table's warnings (a dropped key, no match) are the caller's,
        # and they are re-issued.
        warnings.simplefilter('always')
        try:
            got = harvest_kg_factors(frame, volume_as_mass=False, unit_kg=unit_kg,
                                     shipped_factors=shipped_factors,
                                     price_implied=price_implied)
        except ValueError as exc:
            if shipped_factors is None:
                raise
            raise CropValuationError(
                f"{country.name}/crop_disposition(shipped_factors=...): {exc}  (The "
                "use rows carry t, the crop, u, condition and country; crop_code is "
                "not served, so key an Ethiopia table with by_code=False.)") from exc
    for item in caught:
        if issubclass(item.category, ShippedFactorWarning):
            warnings.warn(f"{country.name}/crop_disposition(shipped_factors=...): "
                          f"{item.message}", ShippedFactorWarning, stacklevel=3)
    layer = got['KgFactorSource'].to_numpy(dtype=object)
    factor = got['kg_per_unit'].to_numpy(dtype=float)
    mine = want[pos]
    if price_implied:
        # Missing is NaN or None, by the column's inferred dtype: read it as None.
        rung = got['kg_price_rung'].to_numpy(dtype=object)
        rung = np.where(pd.notna(rung), rung, None)
        reason = got['kg_price_refused_reason'].to_numpy(dtype=object)
        reason = np.where(pd.notna(reason), reason, None)
        eligible = mine & implied_rows[pos]
        # t,j,u pools crop states: accepted only where the crop records none.
        pooled = eligible & (rung == 't,j,u')
        if pooled.any():
            known = _known_state(state)
            stated_cells = {(a, b) for a, b, ok in zip(t[sales], crop[sales], known[sales]) if ok}
            stateful = np.array([known[k] or (t[k], crop[k]) in stated_cells for k in pos],
                                dtype=bool)
            pooled &= stateful
        served = layer == 'price_implied'
        refuse_pool = served & pooled
        layer = np.where((served & ~eligible) | refuse_pool, 'none', layer)
        offer = eligible & pd.notna(rung)
        implied['rung'][pos[offer]] = rung[offer]
        for name in _IMPLIED_NUMBERS:
            got_n = pd.to_numeric(got[f'kg_price_{name}'], errors='coerce').to_numpy(
                dtype=float, na_value=np.nan)
            implied[name][pos[offer]] = got_n[offer]
        why = np.where(refuse_pool, 'state_pooled', reason)
        hit = eligible & (pd.notna(reason) | refuse_pool)
        implied['refused'][pos[hit]] = why[hit]
    take = mine & np.isin(layer, KG_DERIVED_LAYERS) & np.isfinite(factor) & (factor > 0)
    kg[pos[take]] = quantity[pos][take] * factor[take]
    layer_out[pos[take]] = layer[take]
    if shipped_factors is not None:
        was_rejected = (got['kg_shipped_rejected'].to_numpy(dtype=bool)
                        if 'kg_shipped_rejected' in got else np.zeros(len(pos), dtype=bool))
        offer_s = pd.to_numeric(got['kg_shipped'], errors='coerce').to_numpy(
            dtype=float, na_value=np.nan) if 'kg_shipped' in got else np.full(len(pos), np.nan)
        offered[pos[mine]] = (np.isfinite(offer_s) | was_rejected)[mine]
        rejected[pos[mine]] = was_rejected[mine]
    return kg, layer_out, offered, rejected, implied


# ---------------------------------------------------------------------------
# geography
# ---------------------------------------------------------------------------

def _tokens(values: np.ndarray, prefix: str) -> np.ndarray:
    """String keys; a missing value is a unique token, so it pools with nothing."""
    out = _strings(values)
    blank = np.flatnonzero(np.array([x.strip() == '' for x in out], dtype=bool)) \
        if len(out) else np.array([], dtype=int)
    out[blank] = [f'\x00{prefix}{k}' for k in blank]
    return out


def _geography(country, t, v, waves):
    """``{rung: tokens}`` for ``v``, ``District`` (with its Region) and ``Region``."""
    geo = {'v': _tokens(v, 'v')}
    frame = country._valuation_geo(waves, table='crop_disposition')
    if frame is None or frame.empty:
        return geo
    cf = frame.reset_index()
    cf['t'] = cf['t'].astype(str)
    cf['v'] = cf['v'].astype(str)
    cf = cf.drop_duplicates(['t', 'v'])
    keys = pd.DataFrame({'t': t.astype(str), 'v': [None if x is None or pd.isna(x) else str(x)
                                                   for x in v]})
    joined = keys.merge(cf, on=['t', 'v'], how='left')
    region = joined['Region'].to_numpy(dtype=object) if 'Region' in joined else None
    if 'District' in joined:
        district = joined['District'].to_numpy(dtype=object)
        if region is not None:
            both = np.array([not (a is None or pd.isna(a) or b is None or pd.isna(b))
                             for a, b in zip(district, region)], dtype=bool)
            pair = np.array([f'{b}\x1f{a}' if ok else None
                             for a, b, ok in zip(district, region, both)], dtype=object)
            geo['District'] = _tokens(pair, 'D')
        else:
            geo['District'] = _tokens(district, 'D')
    if region is not None:
        geo['Region'] = _tokens(region, 'R')
    return geo


# ---------------------------------------------------------------------------
# the ladder
# ---------------------------------------------------------------------------

def _own_prices(hh, keys, donor, value, denominator, recipients):
    """The household's own price (sum of value over sum of quantity) per recipient."""
    out = np.full(len(hh), np.nan)
    d = np.flatnonzero(donor)
    r = np.flatnonzero(recipients)
    if not len(d) or not len(r):
        return out
    cols = [hh] + list(keys)
    dk = pd.MultiIndex.from_arrays([c[d] for c in cols])
    sums = pd.DataFrame({'v': value[d], 'q': denominator[d]}, index=dk).groupby(level=list(range(len(cols)))).sum()
    price = (sums['v'] / sums['q']).where(sums['q'] > 0)
    rk = pd.MultiIndex.from_arrays([c[r] for c in cols])
    out[r] = price.reindex(rk).to_numpy(dtype=float)
    return out


def _median_ladder(geo, keys, donor, value, denominator, recipients):
    """``(price, level, donors)`` per recipient from :func:`median_price_valuation`.

    The WB ladder, reused: the finest geographic cell holding at least
    :data:`THRESHOLD` priced sales, then the national median, unconditionally.
    *level* is ``v`` / ``District`` / ``Region`` / ``national`` / ``national<10``.
    """
    from .transformations import median_price_valuation
    n = len(donor)
    price = np.full(n, np.nan)
    level = np.full(n, None, dtype=object)
    count = np.full(n, np.nan)
    rows = np.flatnonzero(donor | recipients)
    if not donor.any() or not recipients.any():
        return price, level, count
    rungs = [g for g in _GEO_RUNGS if g in geo]
    frame = pd.DataFrame({f'_geo_{g}': geo[g][rows] for g in rungs})
    for k, col in enumerate(keys):
        frame[f'_key{k}'] = col[rows]
    is_donor = donor[rows]
    frame['_value'] = np.where(is_donor, value[rows], np.nan)
    frame['_qty'] = np.where(is_donor, denominator[rows], np.nan)
    frame['_one'] = 1.0
    seen: list[tuple[Any, pd.Series, pd.Series]] = []

    def observe(lvl, _keys, _usable, cell_count, chosen):
        seen.append((lvl, chosen.copy(), cell_count.copy()))

    out = median_price_valuation(
        frame, [f'_geo_{g}' for g in rungs], value_col='_value',
        kg_qty=frame['_qty'], quantity_col='_one',
        item_keys=tuple(f'_key{k}' for k in range(len(keys))),
        threshold=THRESHOLD, _observe_cells=observe, price_col='_price', out_col='_out')
    got = out['_price'].to_numpy(dtype=float)
    lvl = np.full(len(rows), None, dtype=object)
    cnt = np.full(len(rows), np.nan)
    for name, chosen, cell_count in seen:
        take = chosen.to_numpy(dtype=bool) & (lvl == None)          # noqa: E711
        c = cell_count.to_numpy(dtype=float)
        if name is None:
            lvl[take] = np.where(c[take] >= THRESHOLD, 'national', 'national<10')
        else:
            lvl[take] = str(name).removeprefix('_geo_')
        cnt[take] = c[take]
    rec = recipients[rows]
    price[rows[rec]] = got[rec]
    level[rows[rec]] = lvl[rec]
    count[rows[rec]] = cnt[rec]
    return price, level, count


def _judge_sale_prices(hh, t, crop, state, u, value, quantity, kg, *, judged, votes,
                       per_unit, per_kg, within=(), least=MIN_SELLERS):
    """``(ratio, compared_with)`` per sale: its price over the other sellers' median.

    *judged* are the sales to compare and *votes* those the medians are over;
    *per_unit* / *per_kg* say which prices a sale has.  The first of
    :data:`SALE_PRICE_COMPARISONS` with *least* other households is used; None, and a
    NaN ratio, where none has.  *within* are further keys of every cell: the cluster,
    for the neighbours' median.
    """
    ratio = np.full(len(hh), np.nan)
    by = np.full(len(hh), None, dtype=object)
    for name, keys, amount, has in (
            ('unit_same_state', (t, crop, state, u), quantity, per_unit),
            ('kg_same_state', (t, crop, state), kg, per_kg),
            ('kg_any_state', (t, crop), kg, per_kg)):
        at = np.flatnonzero((judged | votes) & has)
        if not len(at):
            continue
        cells = pd.DataFrame({str(k): col[at] for k, col in enumerate((*within, *keys))})
        median, others = _other_sellers(cells, hh[at], votes[at], value[at], amount[at])
        take = judged[at] & (by[at] == None) & (others >= least)   # noqa: E711
        ratio[at[take]] = value[at[take]] / amount[at[take]] / median[take]
        by[at[take]] = name
    return ratio, by


def _screen_sale_prices(country, hh, t, crop, state, u_raw, u, value, q, kg0, v, *,
                        judged, offered, usable, f4):
    """Price verdicts shared by valuation and Ethiopia's past-use report.

    Only *offered* sales vote. Copies of sales from another table may still
    be *judged* so their recorded rows can carry a caution.
    """
    own_kg = kg0.copy()
    stated, layer, *_ = _stated_kilograms(country, u_raw, q, state,
                                          np.flatnonzero(judged & ~np.isfinite(kg0)),
                                          t=t, crop=crop)
    own_kg[layer != None] = stated[layer != None]                        # noqa: E711
    prices = {'votes': offered, 'per_unit': usable,
              'per_kg': np.isfinite(own_kg) & (own_kg > 0) & ~f4}
    ratio, compared = _judge_sale_prices(
        hh, t, crop, state, u, value, q, own_kg, judged=judged, **prices)
    with np.errstate(invalid='ignore'):
        too_low, too_high = ratio < SALE_PRICE_BAND[0], ratio > SALE_PRICE_BAND[1]
        # kept where the neighbours' median, on the basis that failed it, supports it
        local, local_by = _judge_sale_prices(
            hh, t, crop, state, u, value, q, own_kg, judged=too_low | too_high,
            within=(_tokens(v, 'v'),), least=MIN_NEIGHBOURS, **prices)
        kept = ((local >= NEIGHBOUR_BAND[0]) & (local <= NEIGHBOUR_BAND[1])
                & (local_by == compared))
    too_low, too_high = too_low & ~kept, too_high & ~kept
    caution = np.select([too_high, too_low, judged & (compared == None)],  # noqa: E711
                        SALE_PRICE_CAUTIONS, None).astype(object)
    return offered & ~(too_high | too_low), caution, compared, kept


def _selling_households(geo, keys, donor, hh, level, recipients):
    """The households whose sales are in the cell that priced each recipient."""
    out = np.full(len(hh), np.nan)
    d = np.flatnonzero(donor)
    for name in pd.unique(level[recipients]):
        r = np.flatnonzero(recipients & (level == name))
        cols = ([] if name == 'national' else [geo[name]]) + list(keys)
        sellers = (pd.DataFrame({k: c[d] for k, c in enumerate(cols)}).assign(hh=hh[d])
                   .groupby(list(range(len(cols))))['hh'].nunique())
        out[r] = sellers.reindex(
            pd.MultiIndex.from_arrays([c[r] for c in cols])).to_numpy(dtype=float)
    return out


# ---------------------------------------------------------------------------
# the read-time entry point
# ---------------------------------------------------------------------------

def _like(df: pd.DataFrame, column: str, values: np.ndarray):
    """*values* in *df*'s own dtype for *column* (nullable float where it has none)."""
    if column in df.columns and pd.api.types.is_float_dtype(df[column].dtype):
        return pd.array(values, dtype=df[column].dtype)
    return pd.array(values, dtype='Float64')


def _floats(flat: pd.DataFrame, column: str) -> np.ndarray:
    """*column* as positional float64, NA as NaN; all NaN where it is absent."""
    if column not in flat.columns:
        return np.full(len(flat), np.nan)
    return pd.to_numeric(flat[column], errors='coerce').to_numpy(dtype='float64',
                                                                  na_value=np.nan)


def _crop_axis(flat: pd.DataFrame) -> str:
    for name in ('crop', 'j'):
        if name in flat.columns:
            return name
    raise KeyError("crop_disposition carries neither 'crop' nor 'j'")


def _strings(values, missing='') -> np.ndarray:
    """*values* as an object array of ``str``, a missing value as *missing*."""
    series = pd.Series(values, copy=False) if not isinstance(values, pd.Series) else values
    out = series.astype(str).to_numpy(dtype=object)
    out[series.isna().to_numpy(dtype=bool)] = missing
    return out


def _extra_sale_donors(country, served_waves, withheld=frozenset()) -> dict[str, Any] | None:
    """The sales :data:`EXTRA_SALE_DONORS` adds for *country*, on *served_waves*.

    Read from the served table (``crop_production``) for the donor waves the
    call serves; prices are same-wave only, so no other wave is read.  The
    sale's own Site Q verdicts are the ones that table's read-time screen
    gives (``audit_quantities`` on ``Quantity_sold`` and ``Sale_price``, and
    on ``Quantity_sold_kg`` where it is served), and a flagged sale donates
    nothing.  The nested read's warnings are about rows this call does not
    serve; they are counted in the record by class, not re-issued (a strict
    lever still raises).  None when the country has none or no donor wave is
    served.  A served donor wave with no usable donor warns
    :class:`DonorSalesMissingWarning`.  The sales of the *withheld* households
    are returned like the others, for the caller to count; Site Q judges the
    rest without them and gives them no verdict.
    """
    from collections import Counter
    from . import quantity_audit as qa
    from .derivations import MULTI_SEP
    spec = EXTRA_SALE_DONORS.get(country.name)
    if spec is None:
        return None
    served = {str(w) for w in served_waves}
    want = [w for w in spec['waves'] if w in served]
    if not want:
        return None
    table = spec['table']
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        frame = getattr(country, table)(waves=want)
    read_warnings = dict(Counter(type(w.message).__name__ for w in caught))
    flat = frame.reset_index()
    n = len(flat)
    flagged = np.zeros(n, dtype=bool)
    judged, at = frame, np.arange(n)
    if withheld:
        at = np.flatnonzero(~np.isin(_strings(flat['i']), list(withheld)))
        judged = frame.iloc[at]
    for column in ('Quantity_sold', 'Sale_price'):
        # Sale_price is Value_sold / Quantity_sold per Unit_sold, as Site Q names it.
        for report in qa.audit_quantities(judged, column, country=country.name,
                                          table=table, tails=('high',)):
            for offender in report.get('offenders', ()):
                flagged[at[int(offender['row_position'])]] = True
    if 'Quantity_sold_kg' in frame.columns:
        for tail in ('high', 'low'):
            flagged[at] |= np.asarray(qa.implausible_quantities(
                judged, 'Quantity_sold_kg', table=table, tail=tail), dtype=bool)
    obs = _strings(flat['production_obs']) if 'production_obs' in flat else \
        np.full(n, '', dtype=object)
    key = spec['derivation_key']
    if n and 'Derivation' not in flat:
        raise DonorDerivationMissingError(
            f"{country.name} {table} serves {n} rows for waves {want} but no Derivation "
            f"column, so the rows carrying {key} cannot be told; the call is not valued "
            f"without them.")
    keys = [set(x.split(MULTI_SEP)) if x else set() for x in
            (_strings(flat['Derivation']) if 'Derivation' in flat else np.full(n, '', dtype=object))]
    mine = np.array([key in k for k in keys], dtype=bool)
    own_keys = set(spec.get('own_sale_keys', ()))
    own_prefixes = tuple(spec.get('own_sale_prefixes', ()))
    own = np.array([bool(k & own_keys) or (bool(own_prefixes) and x.startswith(own_prefixes))
                    for k, x in zip(keys, obs)], dtype=bool)
    if (mine & own).any():
        bad = np.flatnonzero(mine & own)
        raise DonorOverlapError(
            f"{country.name} {table}: {len(bad)} rows carry {key} and also a sale of "
            f"crop_disposition's own (a key in {spec.get('own_sale_keys')} or an observation "
            f"starting {spec.get('own_sale_prefixes')}); their sale would be counted twice.  "
            f"First: {flat.iloc[bad[:3]][['t', 'i', 'production_obs']].astype(str).values.tolist()}")
    t = _strings(flat['t']) if 't' in flat else np.full(n, '', dtype=object)
    q = _floats(flat, 'Quantity_sold')
    value = _floats(flat, 'Value_sold')
    unit = (flat['Unit_sold'].to_numpy(dtype=object) if 'Unit_sold' in flat
            else np.full(n, None, dtype=object))
    sale = (mine & np.isin(t, want) & np.isfinite(q) & (q > 0)
            & np.isfinite(value) & (value > 0))
    # After the nested read's catch_warnings block, so the warning reaches the
    # caller rather than the read_warnings count.  A usable donor names a unit:
    # without one it has neither a price per unit nor kilograms.
    usable = sale & np.asarray(qa._usable_units(unit), dtype=bool)
    unkeyed = [w for w in want if not (mine & (t == w)).any()]
    unusable = [w for w in want if w not in unkeyed and not (usable & (t == w)).any()]
    if unkeyed or unusable:
        why = []
        if unkeyed:
            why.append(f"no {table} row of {', '.join(unkeyed)} carries {key}")
        if unusable:
            why.append(f"no {table} row of {', '.join(unusable)} carrying {key} has a "
                       f"positive Quantity_sold, a positive Value_sold and a Unit_sold "
                       f"that names a unit")
        warnings.warn(
            f"{country.name}/crop_disposition(valuation=...): {'; '.join(why)}, so "
            f"{spec['name']} donate nothing there "
            f"({n} {table} rows read for {', '.join(want)}); those waves are valued from "
            f"crop_disposition's own sales only.",
            DonorSalesMissingWarning, stacklevel=3)
    rows = np.flatnonzero(sale)
    state = (_strings(flat['Condition_sold'], missing='NA') if 'Condition_sold' in flat
             else np.full(n, 'NA', dtype=object))
    v = flat['v'].to_numpy(dtype=object) if 'v' in flat else np.full(n, None, dtype=object)
    return {
        'name': spec['name'], 'table': table, 'key': key, 'waves': want,
        'same_sale_prefixes': tuple(spec.get('same_sale_prefixes', ())),
        't': t[rows], 'i': _strings(flat['i'])[rows],
        'crop': _strings(flat[_crop_axis(flat)])[rows], 'u': unit[rows],
        'state': state[rows], 'Quantity': q[rows], 'Value': value[rows], 'v': v[rows],
        'flagged': flagged[rows], 'read_warnings': read_warnings,
    }


def value_disposition(country, df: pd.DataFrame, *, valuation: str = 'sale_price',
                      waves=None, shipped_factors=None, holdout=None) -> pd.DataFrame:
    """Serve *df* (a finalised ``crop_disposition`` frame) with kilograms and values.

    Returns a copy of *df* on the same index, with ``Quantity_kg`` and ``Value``
    filled where a rung serves the row and four carrier columns added (module
    docstring).  ``attrs[ATTRS_KEY]`` holds the counts, ``{country: record}``,
    and ``attrs['derivations']`` lists each registry entry that served a row.
    *shipped_factors* is the caller's kilogram table (ruling Q8-1), never a
    default.  Donor sales from outside the table (:data:`EXTRA_SALE_DONORS`)
    are appended to the arrays below as sold rows that are never served.
    *holdout* names households whose sales, from either source, price nothing
    (GH #2289; :func:`read_holdout`); every row is still served.
    """
    from . import quantity_audit as qa
    refuse_pooled(df, 'value_disposition', 'one call values the sales of one country, '
                  "the one named; Feature('crop_disposition')(valuation='sale_price') does several")
    check_valuation(valuation)
    check_shipped_factors(shipped_factors, valuation)
    holdout = read_holdout(holdout, valuation)
    name = country.name
    if holdout is not None:
        holdout.require_read((name,))
    withheld_ids = frozenset() if holdout is None else holdout.of(name)
    out = df.copy()
    out.attrs = dict(df.attrs)
    if not len(df):
        # A wave subset with no rows: the columns a valued frame carries, typed
        # alike, and a record with no waves; nothing is read (no donor table,
        # no geography).
        for col in ('Quantity_kg', 'Value'):
            out[col] = _like(df, col, np.array([], dtype=float))
        for col in ('KgSource', 'ValuationSource', 'valuation_level', 'valuation_withheld',
                    'valuation_caution'):
            out[col] = pd.array([], dtype='string')
        none = np.array([], dtype=object)
        catch_labels, catch_known = _catch_all_units(name)
        out.attrs[ATTRS_KEY] = {name: _record(
            valuation, none, none, none, np.array([], dtype=float), none, none,
            np.array([], dtype=bool), donors={}, catch_labels=catch_labels,
            catch_known=catch_known, rungs=[], caution=none, compared=none,
            shipped=(None if shipped_factors is None else
                     {**dict.fromkeys(('rows_offered', 'rows_rejected_by_screen', 'rows_served',
                                       'extra_sale_donors_served'), 0),
                      'table_digest': factor_table_digest(shipped_factors, name)}),
            extra=None, implied={})}
        _warn_not_served(name, withheld_ids, none)
        if holdout is not None:
            out.attrs[ATTRS_KEY][name]['holdout'] = _holdout_record(
                withheld_ids, none, none, none, np.array([], dtype=bool), None)
        settle_derivations(out, name, {})
        _replace_inputs(name, {})
        return out
    flat = df.reset_index()
    n = len(flat)
    crop_col = _crop_axis(flat)
    t = _strings(flat['t'])
    hh = _strings(flat['i'])
    crop = _strings(flat[crop_col])
    use = _strings(flat['use'])
    u_raw = flat['u'].to_numpy(dtype=object) if 'u' in flat else np.full(n, None, dtype=object)
    u = _strings(u_raw)
    state = _strings(flat['condition'], missing='NA') if 'condition' in flat \
        else np.full(n, 'NA', dtype=object)
    q = _floats(flat, 'Quantity')
    kg0 = _floats(flat, 'Quantity_kg')
    value0 = _floats(flat, 'Value')
    resp = _strings(flat['Response'])
    v = flat['v'].to_numpy(dtype=object) if 'v' in flat else np.full(n, None, dtype=object)

    # Donor sales from outside the table (ruling Q8-4): appended as reported
    # sold rows, positions n..N-1, never recipients and never served.
    extra = _extra_sale_donors(country, pd.unique(t), withheld_ids)
    m = 0 if extra is None else len(extra['t'])
    if m:
        t = np.concatenate([t, extra['t']])
        hh = np.concatenate([hh, extra['i']])
        crop = np.concatenate([crop, extra['crop']])
        use = np.concatenate([use, np.full(m, 'sold', dtype=object)])
        u_raw = np.concatenate([np.asarray(u_raw, dtype=object), extra['u']])
        u = _strings(u_raw)
        state = np.concatenate([state, extra['state']])
        q = np.concatenate([q, extra['Quantity']])
        kg0 = np.concatenate([kg0, np.full(m, np.nan)])
        value0 = np.concatenate([value0, extra['Value']])
        resp = np.concatenate([resp, np.full(m, 'reported', dtype=object)])
        v = np.concatenate([np.asarray(v, dtype=object), extra['v']])
    N = n + m
    from_extra = np.r_[np.zeros(n, dtype=bool), np.ones(m, dtype=bool)]

    sold = use == 'sold'
    held = (np.isin(hh, list(withheld_ids)) if withheld_ids   # GH #2289
            else np.zeros(N, dtype=bool))
    _warn_not_served(name, withheld_ids, hh)
    share = is_share(use)     # a proportion: never an amount, a price or a weight
    reported = (resp == 'reported') & ~share
    survey_kg = np.isfinite(kg0)
    kg0_pos = survey_kg & (kg0 > 0)
    positive = reported & np.isfinite(q) & (q > 0)
    # A recorded 0 beside positive instrument kilograms (Ethiopia W2's "Kgs."
    # column, served as recorded) is no zero: it is withheld and counted.
    zero_kg_positive = reported & (q == 0) & kg0_pos
    zero = ((resp == 'gate-no') | reported) & (q == 0) & ~kg0_pos

    # Site Q (GH #2263): the verdicts the read-time screen gives these rows.
    # A withheld sale is left out of the cells the other sales are judged in, so
    # its amount moves no verdict, and it gets none itself.  Uses never pool
    # with sales, so no use's verdict moves.
    judged_at = np.flatnonzero(~(held & sold)[:n])
    judged = df if len(judged_at) == n else df.iloc[judged_at]

    def flags(column, tail):
        got = np.zeros(N, dtype=bool)
        if column in df.columns:
            got[judged_at] = np.asarray(qa.implausible_quantities(
                judged, column, table='crop_disposition', tail=tail), dtype=bool)
        return got
    flag_high = flags('Quantity', 'high') | flags('Quantity_kg', 'high')
    flag_low = flags('Quantity', 'low') | flags('Quantity_kg', 'low')
    flag_value = flags('Value', 'high')
    if m:
        # the extra sales' own table's verdicts (_extra_sale_donors)
        flag_value = flag_value | np.r_[np.zeros(n, dtype=bool), extra['flagged']]

    # units
    catch_labels, catch_known = _catch_all_units(name)
    catch_all = _in_labels(u_raw, catch_labels)
    usable = np.asarray(qa._usable_units(u_raw), dtype=bool) & ~catch_all
    f4 = sold & positive & f4_signature(u_raw, q, kg0)

    # donors (Q6): the sales a price may come from
    priced_sale = sold & positive & np.isfinite(value0) & (value0 > 0)
    donor = priced_sale & ~(flag_high | flag_low | flag_value) & ~held
    priced_sale0 = priced_sale

    # recipients: a non-sale use with a positive quantity and no served value
    use_row = positive & ~sold & ~np.isfinite(value0) & ~from_extra

    # GH #2125: the table's own rows of the sales the extra donors already are do not
    # donate, so each sale donates once
    if extra is not None:
        obs = _strings(flat['production_obs']) if 'production_obs' in flat else []
        same = np.zeros(N, dtype=bool)
        same[:len(obs)] = [x.startswith(extra['same_sale_prefixes']) for x in obs]
        copies = pd.Series(t[priced_sale & same]).value_counts().sort_index()
        extra['own_table_copies'] = {str(w): int(k) for w, k in copies.items()}
        priced_sale, donor = priced_sale & ~same, donor & ~same

    # the sales' prices, compared with other sellers' (ruling 2026-12-24).  Judged:
    # every sale Site Q lets donate, the table's copies of the extra donors included,
    # so that their served rows say so too.
    offered = donor
    judged = priced_sale0 & ~(flag_high | flag_low | flag_value) & ~held
    donor, caution, compared, kept = _screen_sale_prices(
        country, hh, t, crop, state, u_raw, u, value0, q, kg0, v,
        judged=judged, offered=offered, usable=usable, f4=f4)
    failing = offered & ~donor

    # kilograms: the served ones first, then a shipped factor the caller
    # passed, then a stated mass, then (a use row only) the price-implied
    # kilograms of the donors' prices, then 0 beside a 0
    kg = kg0.copy()
    kg_source = np.full(N, None, dtype=object)
    kg_source[survey_kg] = 'survey_kg'
    need_kg = positive & ~survey_kg
    shipped_table, shipped_note = _scoped_shipped_factors(shipped_factors, name)
    stated, stated_layer, shipped_offered, shipped_rejected, implied = _stated_kilograms(
        country, u_raw, q, state, np.flatnonzero(need_kg), t=t, crop=crop,
        shipped_factors=shipped_table, sales=donor & ~f4, value=value0,
        implied_rows=use_row)
    stated_ok = stated_layer != None                                    # noqa: E711
    kg[stated_ok] = stated[stated_ok]
    kg_source[stated_ok] = stated_layer[stated_ok]
    kg_source[need_kg & ~stated_ok] = 'none'
    # the use rows the price-implied rung was asked about: no factor above it
    implied_asked = use_row & need_kg & ~np.isin(stated_layer, ('shipped', 'metric'))
    fill_zero = zero & ~survey_kg
    kg[fill_zero] = 0.0
    kg_source[fill_zero] = 'zero'
    has_kg = np.isfinite(kg) & (kg > 0)

    donor_u = donor & usable
    donor_k = donor & has_kg & ~f4
    flagged_use = use_row & (flag_high | flag_low)
    recipient = use_row & ~flagged_use

    price = np.full(N, np.nan)
    basis = np.full(N, None, dtype=object)   # 'unit' or 'kg'
    vsource = np.full(N, None, dtype=object)
    vlevel = np.full(N, None, dtype=object)
    ncell = np.full(N, np.nan)
    sellers = np.full(N, np.nan)

    def take(mask, got, src, lvl=None, cnt=None, per='unit'):
        hit = mask & (vsource == None) & np.isfinite(got) & (got > 0)   # noqa: E711
        price[hit] = got[hit]
        basis[hit] = per
        vsource[hit] = src
        vlevel[hit] = 'own' if lvl is None else lvl[hit]
        if cnt is not None:
            ncell[hit] = cnt[hit]

    def open_(mask):
        return mask & (vsource == None)                                  # noqa: E711

    unit_keys = (t, crop, state, u)
    kg_keys = (t, crop, state)
    take(recipient & usable,
         _own_prices(hh, unit_keys, donor_u, value0, q, recipient & usable), 'own_sale_unit')
    take(open_(recipient) & has_kg,
         _own_prices(hh, kg_keys, donor_k, value0, kg, open_(recipient) & has_kg),
         'own_sale_kg', per='kg')
    # a use the household's own implausible sale would have priced is left blank
    fail_u, fail_k = failing & usable, failing & has_kg & ~f4
    lost = ((open_(recipient) & usable & np.isfinite(
                _own_prices(hh, unit_keys, fail_u, value0, q, open_(recipient) & usable)))
            | (open_(recipient) & has_kg & np.isfinite(
                _own_prices(hh, kg_keys, fail_k, value0, kg, open_(recipient) & has_kg))))
    recipient = recipient & ~lost
    geo = _geography(country, t, v, waves)
    pu, lu, cu = _median_ladder(geo, unit_keys, donor_u, value0, q, open_(recipient) & usable)
    take(open_(recipient) & usable & (lu != 'national<10'), pu, 'median_sale_unit', lu, cu)
    pk, lk, ck = _median_ladder(geo, kg_keys, donor_k, value0, kg, open_(recipient) & has_kg)
    take(open_(recipient) & has_kg & (lk != 'national<10'), pk, 'median_sale_kg', lk, ck,
         per='kg')
    national = np.full(N, 'national', dtype=object)
    take(open_(recipient) & usable & (lu == 'national<10'), pu, 'median_sale_unit_thin',
         national, cu)
    take(open_(recipient) & has_kg & (lk == 'national<10'), pk, 'median_sale_kg_thin',
         national, ck, per='kg')
    median = np.isfinite(ncell)
    for per, keys, donors in (('unit', unit_keys, donor_u), ('kg', kg_keys, donor_k)):
        at = median & (basis == per)
        got = _selling_households(geo, keys, donors, hh, vlevel, at)
        sellers[at] = got[at]
    own = vlevel == 'own'
    seen = donor & (compared != None)                                    # noqa: E711
    own_seen = np.where(
        basis == 'unit', _own_prices(hh, unit_keys, donor_u & seen, value0, q, own),
        _own_prices(hh, kg_keys, donor_k & seen, value0, kg, own))
    caution[own & ~np.isfinite(own_seen)] = 'own_sale_price_not_compared'
    with np.errstate(invalid='ignore'):
        caution[sellers < MIN_SELLERS] = 'priced_from_fewer_than_three_sellers'

    with np.errstate(invalid='ignore'):
        filled = np.where(basis == 'unit', price * q, np.where(basis == 'kg', price * kg, np.nan))
    served_value = np.isfinite(value0)
    value = np.where(served_value, value0, filled)
    vsource[served_value] = 'reported'
    vlevel[served_value] = None
    fill_zero_value = zero & ~served_value
    value[fill_zero_value] = 0.0
    vsource[fill_zero_value] = 'zero'
    vlevel[fill_zero_value] = None

    # why the rest are not valued
    withheld = np.full(N, None, dtype=object)
    unvalued = (vsource == None) & ~from_extra                          # noqa: E711
    sold_crop = set(zip(t[offered], crop[offered]))
    sold_state = set(zip(t[offered], crop[offered], state[offered]))
    failed_unit = set(zip(t[fail_u], crop[fail_u], state[fail_u], u[fail_u]))
    failed_kg = set(zip(t[fail_k], crop[fail_k], state[fail_k]))
    for k in np.flatnonzero(unvalued):
        if share[k]:
            why = 'share_not_amount'
        elif resp[k] == 'contradicts-gate':
            why = 'contradicts_gate'
        elif not reported[k]:
            why = 'not_reported'
        elif zero_kg_positive[k]:
            why = 'quantity_zero_kg_positive'
        elif not positive[k]:
            why = 'no_quantity'
        elif sold[k]:
            why = 'sale_value_missing'
        elif flag_high[k]:
            why = 'quantity_implausibly_high'
        elif flag_low[k]:
            why = 'quantity_implausibly_low'
        elif lost[k]:
            why = 'own_sale_price_implausible'
        elif ((usable[k] and (t[k], crop[k], state[k], u[k]) in failed_unit)
              or (has_kg[k] and (t[k], crop[k], state[k]) in failed_kg)):
            why = 'only_implausible_sale_prices'
        elif (t[k], crop[k]) not in sold_crop:
            why = 'no_sale_of_crop'
        elif (t[k], crop[k], state[k]) not in sold_state:
            why = 'no_sale_in_state'
        elif has_kg[k]:
            why = 'kg_no_kg_sale_in_state'
        elif catch_all[k]:
            why = 'unit_catch_all_no_kg'
        elif not usable[k]:
            why = 'unit_unusable_no_kg'
        else:
            why = 'sale_in_state_other_unit_no_kg'
        withheld[k] = why
    vsource[unvalued] = 'none'

    # the extra donors' counts, then back to the served rows
    shipped_extra = kg_source[n:] == 'shipped'
    extra_record = None
    if extra is not None:
        extra_record = _extra_record(extra, t[n:], priced_sale[n:], donor[n:], donor_u[n:],
                                     donor_k[n:], catch_all[n:], held[n:], failing[n:],
                                     caution[n:], kept[n:])
    holdout_record = (None if holdout is None else
                      _holdout_record(withheld_ids, hh, t, from_extra, priced_sale & held,
                                      extra))
    (t, use, q, kg, kg_source, survey_kg, value, vsource, vlevel, withheld, price, basis,
     ncell, priced_sale, donor, donor_u, donor_k, f4, catch_all, has_kg, implied_asked,
     held, failing, caution, compared, sellers) = (
        a[:n] for a in (t, use, q, kg, kg_source, survey_kg, value, vsource, vlevel,
                        withheld, price, basis, ncell, priced_sale, donor, donor_u,
                        donor_k, f4, catch_all, has_kg, implied_asked, held, failing,
                        caution, compared, sellers))
    implied = {k: a[:n] for k, a in implied.items()}

    # serve: fill only where the default call serves NA
    fill_kg = ~survey_kg & np.isfinite(kg)
    out['Quantity_kg'] = _like(df, 'Quantity_kg', kg)
    out['Value'] = _like(df, 'Value', value)
    out['KgSource'] = pd.array(kg_source, dtype='string')
    out['ValuationSource'] = pd.array(vsource, dtype='string')
    out['valuation_level'] = pd.array(vlevel, dtype='string')
    out['valuation_withheld'] = pd.array(withheld, dtype='string')
    out['valuation_caution'] = pd.array(caution, dtype='string')

    record = _record(
        valuation, t, use, vsource, value, withheld, kg_source, fill_kg,
        donors={'sales_priced': priced_sale, 'per_unit': donor_u, 'per_kg': donor_k,
                'f4_signature': priced_sale & f4,
                'excluded_site_q': priced_sale & ~held & ~donor & ~failing,
                'excluded_sale_price': failing,
                'kept_by_neighbours': priced_sale & kept[:n],
                'excluded_catch_all_unit': donor & catch_all,
                'excluded_f4_kg': donor & has_kg & f4,
                **({} if holdout is None else {'excluded_holdout': priced_sale & held})},
        catch_labels=catch_labels, catch_known=catch_known, rungs=list(geo),
        shipped=(None if shipped_factors is None else
                 {'rows_offered': int(shipped_offered[:n].sum()),
                  'rows_rejected_by_screen': int(shipped_rejected[:n].sum()),
                  'rows_served': int(np.sum(kg_source == 'shipped')),
                  'extra_sale_donors_served': int(np.sum(shipped_extra)),
                  'table_digest': factor_table_digest(shipped_factors, name),
                  **({'note': shipped_note} if shipped_note else {})}),
        extra=extra_record,
        implied=_implied_record(t, implied_asked, kg_source, implied),
        caution=caution, compared=np.where(priced_sale, compared, None))
    if holdout_record is not None:
        record['holdout'] = holdout_record
    out.attrs[ATTRS_KEY] = {name: record}
    counts = {key: int(np.sum(vsource == src)) for src, key in DERIVATION_KEYS.items()
              if src not in _KG_DERIVED}
    for src in _KG_DERIVED:
        counts[DERIVATION_KEYS[src]] = int(np.sum(kg_source == src))
    settle_derivations(out, name, counts)
    _warn_sale_prices(name, record)
    # Last: a call that raises above leaves the previous call's rows stored.
    _file_inputs(name, df, flat, q, kg, kg_source, value, vsource, vlevel,
                 price, basis, ncell, sellers, implied)
    return out


def _warn_sale_prices(name: str, record: Mapping[str, Any]) -> None:
    """:class:`SalePriceScreenWarning`, from the record's own counts."""
    def total(*path, waves):
        got = 0
        for w in waves.values():
            for key in path:
                w = w.get(key, {}) if isinstance(w, Mapping) else {}
            got += w if isinstance(w, int) else 0
        return got

    waves = record['waves']
    extra = (record['extra_sale_donors'] or {}).get('waves', {})
    # the donors' count: Ethiopia's section 12 sales once, not also as the table's copies
    left_out = (total('donors', 'excluded_sale_price', waves=waves)
                + total('excluded_sale_price', waves=extra))
    blank = [f"{n:,} {label}" for label in ('own_sale_price_implausible',
                                            'only_implausible_sale_prices')
             if (n := total('withheld', label, waves=waves))]
    few = total('caution', USE_CAUTIONS[0], 'rows', waves=waves)
    said = []
    if left_out:
        said.append(f"{left_out:,} sales whose price is more than {SALE_PRICE_BAND[1]:g}x above "
                    f"or below the median of at least {MIN_SELLERS} other households, and not "
                    f"supported by {MIN_NEIGHBOURS} neighbours, price nothing ({' / '.join(SALE_PRICE_CAUTIONS[:2])} in valuation_caution)")
    if blank:
        said.append(f"uses left blank for it: {', '.join(blank)} (valuation_withheld)")
    if few:
        said.append(f"{few:,} uses keep a value {USE_CAUTIONS[0]} (valuation_caution)")
    if said:
        warnings.warn(f"{name}/crop_disposition(valuation='sale_price'): {'; '.join(said)}.  "
                      f"Counts by wave are in attrs['{ATTRS_KEY}'].",
                      SalePriceScreenWarning, stacklevel=4)


def _warn_not_served(name: str, withheld_ids: frozenset, hh: np.ndarray) -> None:
    """:class:`HoldoutNotMatchedWarning` for the ids that are in no row of *hh*."""
    unserved = len(withheld_ids - set(hh)) if withheld_ids else 0
    if unserved:
        warnings.warn(
            f"{name}/crop_disposition(holdout=...): {unserved} of the {len(withheld_ids)} "
            f"households named are not served here, so no sale of theirs is withheld.  "
            f"Either they have no crops in the waves read, or their ids are not as the "
            f"table serves them (index level i).",
            HoldoutNotMatchedWarning, stacklevel=4)


def _holdout_record(withheld_ids, hh, t, from_extra, excluded, extra) -> dict[str, Any]:
    """What ``holdout=`` withheld: counts, never ids.

    ``excluded_sales`` is ``{source: {wave: n}}``, the priced sales of the
    withheld households: ``crop_disposition``'s own for every wave served, and
    the extra source's for every donor wave read.  In each source and wave,
    ``sales_priced`` = the donors + ``excluded_site_q`` + ``excluded_sale_price`` + these.
    """
    found = len(withheld_ids & set(hh))

    def per_wave(mine, waves):
        return {str(w): int(np.sum(excluded & mine & (t == w))) for w in waves}

    sales = {'crop_disposition': per_wave(~from_extra, sorted(set(t[~from_extra])))
             if len(t) else {}}
    if extra is not None:
        sales[extra['name']] = per_wave(from_extra, extra['waves'])
    return {'households': len(withheld_ids), 'households_found': found,
            'households_not_found': len(withheld_ids) - found, 'excluded_sales': sales}


def _extra_record(extra, t, priced, donor, per_unit, per_kg, catch_all, held, failing,
                  caution, kept) -> dict[str, Any]:
    """Per wave: the extra sales read, priced, excluded (by Site Q, by price) and donating."""
    waves: dict[str, Any] = {}
    for w in sorted(set(t)):
        at = t == w
        waves[str(w)] = {
            'sales_priced': int(np.sum(priced & at)),
            'excluded_site_q': int(np.sum(priced & ~held & ~donor & ~failing & at)),
            'excluded_sale_price': int(np.sum(failing & at)),
            'kept_by_neighbours': int(np.sum(priced & kept & at)),
            **{label: int(np.sum((caution == label) & at)) for label in SALE_PRICE_CAUTIONS},
            'per_unit': int(np.sum(per_unit & at)),
            'per_kg': int(np.sum(per_kg & at)),
            'excluded_catch_all_unit': int(np.sum(donor & catch_all & at)),
        }
    return {
        'name': extra['name'],
        'source': f"{extra['table']} rows whose Derivation carries {extra['key']}",
        'waves_read': list(extra['waves']),
        'role': 'donors only (ruling Q8-4)',
        # crop_disposition's own rows of these sales, which do not donate (GH #2125)
        'own_table_copies': extra['own_table_copies'],
        'read_warnings': extra['read_warnings'],
        'waves': waves,
    }


def _implied_record(t, asked, kg_source, implied) -> dict[str, Any]:
    """Per wave: the use rows the price-implied rung was asked about, and what came of them.

    ``asked`` partitions into ``served`` (by rung), ``refused`` (by reason,
    :data:`PRICE_IMPLIED_REFUSED`) and ``no_offer`` (no rung passed its gates,
    or the unit is not one the rung judges: unusable, or stating a mass).
    """
    rung = implied['rung']
    refused = implied['refused']
    served = asked & (kg_source == 'price_implied')
    waves: dict[str, Any] = {}
    for w in sorted({str(x) for x in t[asked]}):
        at = asked & (t.astype(str) == w)
        got_served = pd.Series(rung[served & at]).value_counts()
        got_refused = pd.Series(refused[at & pd.notna(refused)]).value_counts()
        waves[w] = {
            'asked': int(at.sum()),
            'served': {str(k): int(v) for k, v in got_served.sort_index().items()},
            'refused': {k: int(got_refused[k]) for k in PRICE_IMPLIED_REFUSED
                        if k in got_refused.index},
            'no_offer': int(np.sum(at & ~served & pd.isna(refused))),
        }
    return waves


def _record(valuation, t, use, vsource, value, withheld, kg_source, fill_kg, *,
            donors, catch_labels, catch_known, rungs, shipped=None,
            extra=None, implied=None, caution=None, compared=None) -> dict[str, Any]:
    frame = pd.DataFrame({'t': t, 'use': use, 'src': vsource, 'why': withheld,
                          'kg': kg_source, 'value': value, 'fill': fill_kg,
                          'caution': caution, 'compared': compared})
    for name, mask in donors.items():
        frame[f'd:{name}'] = mask
    frame['value'] = frame['value'].where(~frame['src'].isin(['none', 'zero']), 0.0)

    def counts(series, order):
        got = series.value_counts()
        return {k: int(got[k]) for k in order if k in got.index}

    waves: dict[str, Any] = {}
    for w, fw in frame.groupby('t', sort=True):
        by_use = {us: counts(fu['src'], VALUATION_SOURCES)
                  for us, fu in fw.groupby('use', sort=True)}
        sums = fw.groupby('src')['value'].sum()
        waves[str(w)] = {
            'rows': counts(fw['src'], VALUATION_SOURCES),
            'value': {k: float(sums[k]) for k in VALUATION_SOURCES
                      if k not in ('none', 'zero') and k in sums.index},
            'by_use': by_use,
            'withheld': counts(fw['why'].dropna(), WITHHELD_REASONS),
            'caution': {k: {'rows': int(g['value'].size), 'value': float(g['value'].sum())}
                        for k in VALUATION_CAUTIONS
                        if len(g := fw[fw['caution'] == k])},
            'sale_prices_compared': counts(fw['compared'].dropna(), SALE_PRICE_COMPARISONS),
            'kg': counts(fw['kg'].dropna(), KG_SOURCES),
            'kg_filled': int(fw['fill'].sum()),
            'donors': {name: int(fw[f'd:{name}'].sum()) for name in donors},
        }
    return {
        'valuation': valuation,
        'threshold': THRESHOLD,
        'sale_price_screen': {
            'rule': ('ruling 2026-12-24: a sale priced outside the band of the median of '
                     'min_sellers other households prices nothing, and its household\'s '
                     'uses are left blank, unless it is within neighbour_band of the median '
                     'of min_neighbours other households of its own cluster'),
            'band': list(SALE_PRICE_BAND), 'min_sellers': MIN_SELLERS,
            'neighbour_band': list(NEIGHBOUR_BAND), 'min_neighbours': MIN_NEIGHBOURS},
        'geography': rungs + ['national'],
        'catch_all_units': (list(catch_labels) if catch_known
                            else 'not read: no catch-all list here'),
        'state_conversion': ('refused, ruling Q3 (2026-12-22): such rows are '
                             'no_sale_in_state / sale_in_state_other_unit_no_kg'),
        'food_purchase_rung': ('refused, ruling Q5 (2026-12-22): purchase prices run '
                               '1.3-2.3x farm gate'),
        'price_implied_kg': {
            'rule': ('ruling Q2 (a): harvest_kg_factors(price_implied=True) on the use '
                     'rows with no kilograms and no shipped or stated factor, from the '
                     "wave's donating sales less F4 sacks; state-matched (t,j,state,u), "
                     'and t,j,u only where neither the row nor any of those sales of the '
                     'crop records a state (else state_pooled, ruling Q3 (a)); ranked below '
                     'shipped and metric, as in harvest_kg; never on a sale'),
            'waves': implied or {}},
        'shipped_factors': (shipped if shipped is not None
                            else 'not passed (ruling Q8-1: only a table the caller passes)'),
        'extra_sale_donors': extra,
        'waves': waves,
    }


def merge_attrs(frames: Iterable[Any]) -> dict[str, Any]:
    """Union of the ``crop_disposition_valuation`` records of *frames*, by country."""
    merged: dict[str, Any] = {}
    for item in frames:
        attrs = getattr(item, 'attrs', item)
        record = attrs.get(ATTRS_KEY) if isinstance(attrs, Mapping) else None
        if isinstance(record, Mapping):
            merged.update(record)
    return merged


# ---------------------------------------------------------------------------
# the registry: entries listed only on calls that ran them, and their inputs
# ---------------------------------------------------------------------------

#: The rows of each country's latest valued call, by ``(country, wave)``.
_INPUTS: dict[tuple[str, str], pd.DataFrame] = {}

_INPUT_COLUMNS = ('u', 'condition', 'Quantity', 'Quantity_kg', 'KgSource', 'Value',
                  'ValuationSource', 'valuation_level', 'valuation_price',
                  'valuation_basis', 'valuation_sales', 'valuation_sellers', 'kg_price_rung',
                  'kg_price_implied', 'kg_price_unit_price', 'kg_price_kg_price',
                  'kg_price_n_unit', 'kg_price_n_kg')


def _replace_inputs(country, by_wave):
    """Make *by_wave* all that is stored for *country*: one call's rows, never two calls'."""
    for key in [key for key in _INPUTS if key[0] == country]:
        del _INPUTS[key]
    _INPUTS.update({(country, wave): rows for wave, rows in by_wave.items()})


def _file_inputs(country, df, flat, q, kg, kg_source, value, vsource, vlevel,
                 price, basis, ncell, sellers, implied):
    derived = np.isin(kg_source, _KG_DERIVED)
    for src in DERIVATION_KEYS:
        if src not in _KG_DERIVED:
            derived = derived | (vsource == src)
    pos = np.flatnonzero(derived)
    keys = [name for name in df.index.names if name is not None]
    data = {'country': country}
    for name in keys:
        data[name] = flat[name].to_numpy(dtype=object)[pos]
    for name in ('u', 'condition'):
        data[name] = flat[name].to_numpy(dtype=object)[pos] if name in flat else None
    data.update({
        'Quantity': q[pos], 'Quantity_kg': kg[pos], 'KgSource': kg_source[pos],
        'Value': value[pos], 'ValuationSource': vsource[pos], 'valuation_level': vlevel[pos],
        'valuation_price': price[pos], 'valuation_basis': basis[pos],
        'valuation_sales': ncell[pos], 'valuation_sellers': sellers[pos]})
    # the price-implied factor and its sales, on the rows it served
    served = kg_source[pos] == 'price_implied'
    data['kg_price_rung'] = np.where(served, implied['rung'][pos], None)
    for name in _IMPLIED_NUMBERS:
        data[f'kg_price_{name}'] = np.where(served, implied[name][pos], np.nan)
    frame = pd.DataFrame(data, columns=['country'] + keys + list(_INPUT_COLUMNS))
    _replace_inputs(country, {
        str(wave): frame[frame['t'].astype(str) == str(wave)].reset_index(drop=True)
        for wave in pd.unique(flat['t'].astype(str))})


def valuation_inputs(wave=None, country=None) -> pd.DataFrame:
    """``inputs`` callable of every ``::crop_disposition::value-*`` / ``kg-*`` entry.

    One row per use row the latest ``crop_disposition(valuation=...)`` call of
    this process valued or gave kilograms, for *country* (every country when
    called directly without one; ``Country.derivation_inputs`` passes its own)
    and *wave*.  The rows carry the served frame's own index levels (``(t, v, i,
    crop, use)`` in EHCVM, ``(i, t, v, j, production_obs, use)`` in Ethiopia),
    so they join to the served rows; then the unit and state, the quantity, the
    kilograms and where they came from, the value, the rung, its geography, the
    unit or kilogram price applied and the number of sales, and of selling
    households, in the serving cell (NA for a household's own price); on a row given price-implied kilograms,
    the rung, the factor, the median unit and kilogram prices behind it and
    their sales (``kg_price_*``; kilograms = Quantity x unit price / kilogram
    price).  The donors are the served sold rows of
    the same wave (module docstring).  Household ids are the served, walked
    ids, so the frame is flagged ``id_converted``.  Empty before a valued call.

    Each valued call replaces ALL of its country's rows, whatever waves,
    ``holdout=`` or ``shipped_factors=`` it was given, so the rows are always
    those of one call and agree with its ``attrs['derivations']`` counts: a
    call for one wave leaves that wave only, and a call that serves no rows
    leaves none.  A valuation that raises leaves the previous call's rows as
    they were; if a later step of the call raises (``market=``, say), the rows
    are the new valuation's, whole.  Another country's rows, and every row on a call without
    ``valuation=`` (which values nothing), are left alone.
    """
    frames = [f for (c, w), f in sorted(_INPUTS.items())
              if (wave is None or str(w) == str(wave))
              and (country is None or str(c) == str(country))]
    out = (pd.concat(frames, ignore_index=True) if frames
           else pd.DataFrame(columns=['country', 't', 'i', 'use'] + list(_INPUT_COLUMNS)))
    out.attrs['id_converted'] = True
    return out


def unlist_derivations(df: pd.DataFrame, country: str, prior: Any) -> pd.DataFrame:
    """Undo the derivations attach's ``rows: 0`` listing of this module's entries.

    Called on every ``crop_disposition`` frame right after the attach
    (``country._attach_table_derivations``), with *prior* the frame's
    ``attrs['derivations']`` before it, as ``_unlist_purchase_gap_entry`` does
    for GH #2147's entry: a call that did not value anything gets the attrs it
    had before these entries existed.
    """
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    keys = set(DERIVATION_KEYS.values())
    record = df.attrs.get(DERIVATIONS_KEY)
    summary = record.get(country) if isinstance(record, dict) else None
    if not isinstance(summary, dict) or not keys & set(summary):
        return df
    rest = {k: v for k, v in summary.items() if k not in keys}
    if rest:
        merged = dict(record)
        merged[country] = rest
        df.attrs[DERIVATIONS_KEY] = merged
    elif prior is None:
        df.attrs.pop(DERIVATIONS_KEY, None)
    else:
        df.attrs[DERIVATIONS_KEY] = prior
    return df


def settle_derivations(result: pd.DataFrame, country: str, counts: Mapping[str, int]) -> pd.DataFrame:
    """State, on a valued frame, each entry that served at least one row."""
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    from .derivations import framework_records
    records = framework_records()
    record = result.attrs.get(DERIVATIONS_KEY)
    summary = dict(record.get(country) or {}) if isinstance(record, dict) else {}
    for key in DERIVATION_KEYS.values():
        summary.pop(key, None)
    for key, rows in counts.items():
        if rows:
            rec = records.get(key)
            summary[key] = {'rows': int(rows),
                            'columns': list(rec.columns) if rec is not None else [],
                            'in': 'crop_disposition'}
    merged = dict(record) if isinstance(record, dict) else {}
    if summary:
        merged[country] = summary
    else:
        merged.pop(country, None)
    if merged:
        result.attrs[DERIVATIONS_KEY] = merged
    else:
        result.attrs.pop(DERIVATIONS_KEY, None)
    return result


# ---------------------------------------------------------------------------
# a sale's two amounts, compared (GH #2263)
# ---------------------------------------------------------------------------

#: ``attrs`` key of :func:`sale_kg_check`'s summary.
SALE_KG_ATTRS_KEY = 'crop_sale_kg_check'

#: Why a sale is or is not compared, the first that applies.
SALE_KG_COMPARISONS = (
    'compared',
    'not_reported',     # coded, blank or contradicting its gate
    'no_quantity',      # no positive Quantity
    'no_kilograms',     # no positive Quantity_kg
    'derived_weight',   # Quantity_kg was computed from Quantity: it can check nothing
    'no_reference',     # the unit states no mass and no other seller reports one
)

#: Where ``kg_per_unit`` comes from.
KG_PER_UNIT_SOURCES = ('unit_is_kg', 'stated_mass', 'other_sellers', 'none')

#: ``crop_disposition`` keys whose ``Quantity_kg`` the library COMPUTED from
#: ``Quantity`` (a rate per unit).  Such a weight is not a second report: it is
#: neither compared nor counted as a seller's report.
DERIVED_SALE_KG_KEYS = ('Burkina_Faso::crop_disposition::emc-plate-kg',)

#: The other keys on ``Quantity_kg``: the respondent's own total, cleaned of
#: codes.  Every registered key is in one list or the other (a test holds it);
#: one in neither is read as computed (:func:`_computed_weight_keys`).
REPORTED_SALE_KG_KEYS = ('Burkina_Faso::crop_disposition::sold-kg-estimate',
                         'Mali::crop_disposition::sold-kg-estimate',
                         'Ethiopia::crop_disposition::kgs-zero-withheld')

#: The summary's ratio bands: descriptions of the distribution, not verdicts.
_RATIO_BANDS = ('below_0.1', '0.1_to_0.5', '0.5_to_2', '2_to_10', 'above_10')


class SaleKgCheckError(ValueError):
    """A frame :func:`sale_kg_check` cannot judge."""


def _computed_weight_keys(countries: Iterable[str]) -> set[str]:
    """The keys whose weight can check nothing: :data:`DERIVED_SALE_KG_KEYS`, and
    any other the *countries* register on ``Quantity_kg`` that is not listed as a
    report.  Uncompared is the safer reading of a key nobody has classified."""
    from .derivations import derivation_records
    return set(DERIVED_SALE_KG_KEYS) | {
        key for c in countries for key, rec in derivation_records(c).items()
        if '::crop_disposition::' in key and 'Quantity_kg' in rec.columns
        and key not in REPORTED_SALE_KG_KEYS}


def _literal_kilograms(units: np.ndarray) -> np.ndarray:
    """True where the unit IS the kilogram (``Kg``), not a package stating one."""
    from .transformations import _FLUID_UNITS, KNOWN_METRIC
    names = {k for k, mass in KNOWN_METRIC.items() if mass == 1} - set(_FLUID_UNITS)
    return np.array([x.strip().lower() in names for x in units], dtype=bool)


def _other_sellers(cells: pd.DataFrame, hh: np.ndarray, votes: np.ndarray, kg, q):
    """``(median, n)`` per row: the other households' kilograms per unit in its cell.

    One vote per household: its total kilograms over its total quantity.  Also a price,
    with values and amounts (:func:`_judge_sale_prices`).
    """
    median = np.full(len(cells), np.nan)
    count = np.zeros(len(cells), dtype=int)
    cell = cells.groupby(list(cells.columns), sort=False, dropna=False).ngroup().to_numpy()
    seller = pd.DataFrame({'cell': cell[votes], 'hh': hh[votes], 'kg': kg[votes],
                           'q': q[votes]}).groupby(['cell', 'hh'], sort=False).sum()
    per_unit = (seller['kg'] / seller['q']).reset_index(name='b')
    by_cell = {c: (g['hh'].to_numpy(dtype=object), g['b'].to_numpy(dtype=float))
               for c, g in per_unit.groupby('cell', sort=False)}
    for k, c in enumerate(cell):
        if c not in by_cell:
            continue
        who, b = by_cell[c]
        others = b[who != hh[k]]
        count[k] = len(others)
        if len(others):
            median[k] = float(np.median(others))
    return median, count


def sale_kg_check(crop_disposition: pd.DataFrame, *, country: str | None = None) -> pd.DataFrame:
    """Each sale's ``Quantity_kg`` beside its ``Quantity`` in kilograms (GH #2263).

    A sale records two amounts: ``Quantity`` in the seller's unit, and
    ``Quantity_kg``, the total kilograms of the sold portion.  This compares
    them.  It is a report: it changes no value, says nothing of which amount is
    wrong, and applies no threshold; the caller chooses one.

    *crop_disposition* is a Country frame or a Feature frame, valued or not.
    *country* is needed only for a Country frame that has lost its ``attrs``.
    Returns one row per sold row that records a sale (a gate No is none), on the
    frame's own index, so it joins back:

    ``Quantity`` / ``u`` / ``condition`` / ``Quantity_kg``
        As served.
    ``unit_kind``
        ``kilograms`` (the unit is the kilogram itself), ``stated_mass`` (its
        label states one, ``Sac (100 Kg)``; a volume is no mass) or ``local``.
    ``kg_ratio``
        ``Quantity_kg / (Quantity * kg_per_unit)``: 1 where the two agree.  NA
        unless ``comparison`` is ``compared``, so a missing comparison is never
        an agreement.
    ``comparison``
        One of :data:`SALE_KG_COMPARISONS`.
    ``kg_per_unit`` / ``kg_per_unit_source``
        The kilograms of one unit and where they come from: the label's
        (``unit_is_kg``, ``stated_mass``), else ``other_sellers``, else
        ``none``.  Read from the label alone; a country's declared ``u_kg`` is a
        table, not the seller's statement.
    ``kg_per_unit_others`` / ``other_sellers``
        The median kilograms per unit that OTHER households report for the
        crop, state and unit in the same wave, and how many they are, whichever
        source ``kg_per_unit`` used.  One vote per household; no minimum.  0 in
        a unit that names none and in the country's catch-all units, whose
        label two sellers can share without sharing a unit.
    ``weight_derived``
        The kilograms were computed from ``Quantity``
        (:data:`DERIVED_SALE_KG_KEYS`, or on a valued frame any ``KgSource``
        but ``survey_kg``).  Never compared, and no vote.

    ``attrs['crop_sale_kg_check']`` = ``{country: {wave: {unit_kind: counts}}}``:
    the ``sales``, how many in each ``comparison`` and ``kg_per_unit_source``,
    how many of those compared are ``equal`` (to 1e-6), and the ``ratio`` bands.
    The sales in kilograms whose amounts disagree are the ``kilograms`` rows
    that are compared with a ratio other than 1.
    """
    from . import quantity_audit as qa
    from ._pooled import country_codes, has_country
    from .crop_disposition_uses import ATTRS_KEY as USES_KEY
    from .derivations import MULTI_SEP
    df = crop_disposition
    if isinstance(df, pd.DataFrame) and has_country(df):
        country_codes(df, 'sale_kg_check')
    flat = df.reset_index()
    missing = {'t', 'i', 'use', 'u', 'Quantity', 'Quantity_kg', 'Response'} - set(flat.columns)
    if missing:
        raise SaleKgCheckError(f"sale_kg_check needs a crop_disposition frame; it carries no "
                               f"{sorted(missing)}")
    if 'country' in flat.columns:
        where = _strings(flat['country'])
    else:
        if country is None:
            named = {c for key in (USES_KEY, ATTRS_KEY) for c in (df.attrs.get(key) or {})}
            if len(named) != 1:
                raise SaleKgCheckError(
                    "sale_kg_check: the frame has no country level and its attrs name none; "
                    "pass country=")
            country = named.pop()
        where = np.full(len(flat), country, dtype=object)
    resp = _strings(flat['Response'])
    keep = np.flatnonzero((_strings(flat['use']) == 'sold') & (resp != 'gate-no'))
    flat, where, resp = flat.iloc[keep], where[keep], resp[keep]
    n = len(flat)
    t, hh, crop = (_strings(flat[c]) for c in ('t', 'i', _crop_axis(flat)))
    u_raw = flat['u'].to_numpy(dtype=object)
    u = _strings(u_raw)
    state = (_strings(flat['condition'], missing='NA') if 'condition' in flat
             else np.full(n, 'NA', dtype=object))
    q = _floats(flat, 'Quantity')
    kg = _floats(flat, 'Quantity_kg')

    derived = np.zeros(n, dtype=bool)
    if 'Derivation' in flat:
        computed = _computed_weight_keys(np.unique(where))
        derived |= np.array([bool(computed & set(x.split(MULTI_SEP)))
                             for x in _strings(flat['Derivation'])], dtype=bool)
    has_q = np.isfinite(q) & (q > 0)
    has_kg = np.isfinite(kg) & (kg > 0)
    if 'KgSource' in flat:
        derived |= has_kg & (_strings(flat['KgSource']) != 'survey_kg')
    reported = resp == 'reported'

    literal = _literal_kilograms(u)
    stated = np.full(n, np.nan)
    catch_all = np.zeros(n, dtype=bool)
    if n:
        labels, codes = np.unique(u, return_inverse=True)
        stated = qa._stated_masses(labels)[codes]
        for c in np.unique(where):
            at = where == c
            catch_all[at] = _in_labels(u_raw[at], _catch_all_units(c)[0])
    shared = np.asarray(qa._usable_units(u_raw), dtype=bool) & ~catch_all
    votes = reported & has_q & has_kg & ~derived & shared
    others, sellers = _other_sellers(
        pd.DataFrame({'c': where, 't': t, 'crop': crop, 'state': state, 'u': u}),
        hh, votes, kg, q)
    others[~shared], sellers[~shared] = np.nan, 0

    source = np.select([literal, np.isfinite(stated), np.isfinite(others)],
                       ['unit_is_kg', 'stated_mass', 'other_sellers'], 'none').astype(object)
    b = np.where(np.isfinite(stated), stated, others)
    comparison = np.select(
        [~reported, ~has_q, ~has_kg, derived, source == 'none'],
        ['not_reported', 'no_quantity', 'no_kilograms', 'derived_weight', 'no_reference'],
        'compared').astype(object)
    compared = comparison == 'compared'
    ratio = np.full(n, np.nan)
    ratio[compared] = kg[compared] / (q[compared] * b[compared])
    kind = np.select([literal, np.isfinite(stated)], ['kilograms', 'stated_mass'],
                     'local').astype(object)

    out = pd.DataFrame({
        'Quantity': pd.array(q, dtype='Float64'), 'u': pd.array(np.where(pd.isna(u_raw), None, u),
                                                                dtype='string'),
        'condition': pd.array(np.where(state == 'NA', None, state), dtype='string'),
        'Quantity_kg': pd.array(kg, dtype='Float64'),
        'unit_kind': pd.array(kind, dtype='string'),
        'kg_ratio': pd.array(ratio, dtype='Float64'),
        'comparison': pd.array(comparison, dtype='string'),
        'kg_per_unit': pd.array(b, dtype='Float64'),
        'kg_per_unit_source': pd.array(source, dtype='string'),
        'kg_per_unit_others': pd.array(others, dtype='Float64'),
        'other_sellers': sellers,
        'weight_derived': derived,
    }, index=df.index[keep])
    # A band edge belongs to the band nearer 1: 0.1, 0.5, 2 and 10 themselves.
    band = np.select([ratio < 0.1, ratio < 0.5, ratio <= 2, ratio <= 10, ratio > 10],
                     _RATIO_BANDS, '').astype(object)
    tally = pd.DataFrame({'c': where, 't': t, 'kind': kind, 'comparison': comparison,
                          'source': source, 'band': band, 'equal': np.abs(ratio - 1) <= 1e-6})

    def counts(series, order):
        got = series.value_counts()
        return {k: int(got[k]) for k in order if k in got.index}

    summary: dict[str, Any] = {}
    for (c, w, k), g in tally.groupby(['c', 't', 'kind'], sort=True):
        summary.setdefault(str(c), {}).setdefault(str(w), {})[str(k)] = {
            'sales': int(len(g)),
            'comparison': counts(g['comparison'], SALE_KG_COMPARISONS),
            'kg_per_unit_source': counts(g['source'], KG_PER_UNIT_SOURCES),
            'equal': int(g['equal'].sum()),
            'ratio': counts(g['band'], _RATIO_BANDS),
        }
    out.attrs[SALE_KG_ATTRS_KEY] = summary
    return out


# ---------------------------------------------------------------------------
# the gross-output check (GH #2015; ruling Q7 (a) with (i), 2026-12-22)
# ---------------------------------------------------------------------------

#: ``attrs`` key of :func:`gross_output_check`'s summary.
GROSS_OUTPUT_ATTRS_KEY = 'crop_gross_output'

#: Responses whose amount is not known.  ``coded`` and ``gate-yes-blank`` by
#: ruling Q7; ``blank`` (no amount, no gate) and ``contradicts-gate`` (an
#: amount its own gate denies) by the same rule, ruled for these two as well
#: (2026-12-22): an unknown part makes a total unknown.
UNKNOWN_RESPONSES = ('coded', 'gate-yes-blank', 'blank', 'contradicts-gate')

#: #2015's filter excludes these (stage 1, ``test_2015_filter_from_the_served_frame``).
_FILTER_EXCLUDES = ('coded', 'gate-yes-blank', 'contradicts-gate')

#: ``crop_production``'s key on a harvest derived from the uses (stage 1, I2).
_DERIVED_HARVEST = 'harvest-from-dispositions'


#: ``attrs`` key of :func:`gross_output_check`'s not-built records.
GROSS_OUTPUT_NOT_BUILT_KEY = 'crop_gross_output_not_built'

#: Countries :func:`gross_output_check` returns no rows for, and why.  Its check is
#: #2015's, on EHCVM's per-crop finished question, which neither asks.  GH
#: #2298 (rulings @ligon 2026-12-23) reports Ethiopia's 2018-19 and 2021-22 on its own
#: population, "not known unfinished", in ``ethiopia_gross_output``; each reason states
#: why another wave is not checked, with the ``waves`` it holds for.  Uganda (GH #2108)
#: has no report of its own: ``reported_by`` is None.
#: :func:`gross_output_check` returns these as a structured record, not an error.
GROSS_OUTPUT_NOT_BUILT: dict[str, dict[str, Any]] = {
    'Ethiopia': {
        'ruling': 'GH #2298 rulings 1-7 (@ligon 2026-12-23), after Q8-5',
        'issue': 'GH #2298 (a residual issue of GH #2015)',
        'reported_by': 'ethiopia_gross_output.household_crop_check',
        'waves_reported': ('2018-19', '2021-22'),
        'reasons': (
            {'code': 'consumption_share_only', 'waves': ('2011-12',),
             'text': 'W1 (2011-12) records household consumption only as a share '
                     'of the crop (section 11 Q22, ph_s11q22_a: 8,598 answers on '
                     '9,226 lines), not as a quantity, and a consumption share is '
                     'not a gross output (ruling 2)'},
            {'code': 'planned_uses', 'waves': ('2013-14', '2015-16'),
             'text': 'W2/W3 (2013-14, 2015-16) uses include planned ones: the '
                     'questions ask what "was (or will be)" used; left out for now '
                     '(ruling 3)'},
            {'code': 'no_household_crop_finished_question', 'waves': 'all',
             'text': "no wave asks, per household and crop, whether the harvest "
                     "was finished (EHCVM's s16cq11), so no crop can be put in "
                     "#2015's population, and the waves that are reported use "
                     "household-crops not known unfinished (ruling 1).  Section 9 "
                     "records an unfinished harvest only per field: where less was "
                     "harvested than planted, the reason 'not ready / not finished' "
                     "(W2-W4: ph_s9q10_a/b, s9q12) or a yes/no item on that reason "
                     "(W5: s9q12g, 460 of 1,370 answers yes); and, in words, beside "
                     "that question, the cause of crop damage (W4, ruling 5) or the "
                     "condition of the harvested crop (W4, ruling 6; W5 by an "
                     "extension of it, not a ruling).  W1 (2011-12) has no such "
                     "code"},
        ),
    },
    'Uganda': {
        'ruling': 'none',
        'issue': 'GH #2108',
        'reported_by': None,
        'waves_reported': (),
        'reasons': (
            {'code': 'no_household_crop_finished_question', 'waves': 'all',
             'text': "no wave asks, per household and crop, whether the harvest was "
                     "finished; from 2018-19 AGSEC5 Q5.3 asks it per plot and crop, "
                     "and is served as crop_production.harvest_status"},
            {'code': 'uses_overlap', 'waves': 'all',
             'text': "the uses need not add up to the harvest: the manuals held "
                     "(2010-11, 2011-12, 2019-20) count expected gifts under Q12, and "
                     "those of 2010-11 and 2011-12 seed still in store under Q15"},
        ),
    },
}


class GrossOutputCheckError(ValueError):
    """A frame :func:`gross_output_check` cannot judge."""


class GrossOutputNotBuiltWarning(UserWarning):
    """The frame holds a country :func:`gross_output_check` returns no rows for.

    Not an error: the country's rows are left out of the result, and the
    record (:data:`GROSS_OUTPUT_NOT_BUILT`) is in
    ``attrs[GROSS_OUTPUT_NOT_BUILT_KEY]``.
    """


def _not_built_record(country: str, flat: pd.DataFrame) -> dict[str, Any]:
    spec = GROSS_OUTPUT_NOT_BUILT[country]
    return {
        'built': False,
        'status': 'reported separately',
        'ruling': spec['ruling'],
        'issue': spec['issue'],
        'reported_by': spec['reported_by'],
        'waves_reported': list(spec['waves_reported']),
        'reasons': [{'code': r['code'], 'text': r['text'],
                     'waves': r['waves'] if isinstance(r['waves'], str) else list(r['waves'])}
                    for r in spec['reasons']],
        'waves': sorted(str(w) for w in flat['t'].dropna().unique()),
        'rows': int(len(flat)),
    }


def _group_keys(flat: pd.DataFrame) -> list[str]:
    return (['country'] if 'country' in flat.columns else []) + ['t', 'i', _crop_axis(flat)]


def _ethiopia_summary(cd: pd.DataFrame, cp: pd.DataFrame | None, shipped_factors):
    """``(GH #2298's per-wave counts for Ethiopia, None)``, or ``(None, why not)``."""
    if cp is None:
        return None, 'no crop_production was passed'
    from .ethiopia_gross_output import household_crop_check
    try:
        got = household_crop_check(cd, cp, shipped_factors=shipped_factors)
    except GrossOutputCheckError as exc:
        return None, str(exc)
    return got.attrs[GROSS_OUTPUT_ATTRS_KEY]['Ethiopia'], None


def gross_output_check(crop_disposition: pd.DataFrame,
                       crop_production: pd.DataFrame | None = None, *,
                       shipped_factors: pd.DataFrame | None = None) -> pd.DataFrame:
    """One row per ``(t, i, crop)``: what the valued uses add up to, and the gap.

    *crop_disposition* is a ``crop_disposition(valuation='sale_price')`` frame
    (a Country frame, or a Feature frame with its ``country`` level) carrying
    the record flags ``harvest_finished`` / ``harvest_recorded`` (ruling Q7 (a);
    EHCVM-2 Mali and Burkina Faso).  A frame without them is refused, except
    for Ethiopia and Uganda (below).

    ``population``
        #2015's filter, from the served flags: ``one-unit`` or ``multi-unit``
        where every s16c line of the record is finished, none records a harvest
        quantity, a use is positive and none is coded, gate-yes-blank or
        contradicts its gate; the positive uses are in one unit or in several.
        ``other`` otherwise.
    ``parts`` / ``parts_valued`` / ``parts_kg``
        The use rows that are not a known zero (a ``gate-no``, or a reported 0
        with no kilograms) and, of those, the ones carrying a ``Value`` /
        ``Quantity_kg`` the survey or a valuation rung gave a reported use.  A
        known zero contributes 0 and never makes a crop partial.  A use whose
        amount is unknown (:data:`UNKNOWN_RESPONSES`) is a part that is never
        valued.
    ``value_class`` / ``kg_class``
        ``full`` (every part valued), ``partial`` or ``none``.
    ``Value_total`` / ``Quantity_kg_total``
        The sum over the uses where the class is ``full``; NA otherwise.
        ``Value_known`` / ``Quantity_kg_known`` are the sums over the valued
        parts, a lower bound, never NA.
    ``Quantity_total`` / ``u_total``
        The native sum where every positive use is in one unit and no amount is
        unknown (stage 1's I2 sum), else NA.
    ``derived_Quantity`` / ``derived_u`` / ``derived_Quantity_kg`` / ``matches_derived``
        With *crop_production*: its harvest derived from the uses
        (``harvest-from-dispositions``), a comparator only, and whether the
        one-unit sum equals it.

    ``attrs['crop_gross_output']`` = ``{country: {wave: {population: summary}}}``
    with the class counts and, per population, the gap (ruling Q7 (i)): the
    parts not valued, their native quantities by unit, and the share of the
    parts' kilograms that sits on unvalued parts.  Nothing is changed.

    A country in :data:`GROSS_OUTPUT_NOT_BUILT` (Ethiopia, Uganda) is not an error.  Its
    rows are left out of the result, and ``attrs['crop_gross_output_not_built']`` =
    ``{country: {'built': False, 'status': 'reported separately', 'reported_by',
    'waves_reported', 'ruling', 'issue', 'reasons', 'waves', 'rows',
    'summary_missing'}}`` says why, and which function, if any, reports
    it: Ethiopia's 2018-19 and 2021-22 (``ethiopia_gross_output.household_crop_check``, GH #2298).  Where
    *crop_production* holds Ethiopia's rows, that report's counts are in
    ``attrs['crop_gross_output']['Ethiopia']``, per wave and in their own shape;
    otherwise ``summary_missing`` says why not.  *shipped_factors* is the table the
    frame was valued with, if any, and only that report reads it.  One
    :class:`GrossOutputNotBuiltWarning` names the country.  A frame holding only
    such countries gives a result with no rows and the usual columns.
    """
    from ._pooled import country_codes, has_country

    df = crop_disposition
    if has_country(df):
        country_codes(df, 'gross_output_check')
    if isinstance(crop_production, pd.DataFrame) and has_country(crop_production):
        country_codes(crop_production, 'gross_output_check')
    if 'ValuationSource' not in df.columns:
        raise GrossOutputCheckError(
            "gross_output_check needs a valued frame: "
            "crop_disposition(valuation='sale_price')")
    flat = df.reset_index()
    not_built: dict[str, Any] = {}
    ethiopia = None
    if 'country' in flat.columns:
        country = flat['country'].astype(str)
        for c in sorted(set(country) & set(GROSS_OUTPUT_NOT_BUILT)):
            not_built[c] = _not_built_record(c, flat[country == c])
        flat = flat[~country.isin(list(not_built))]
        names = None
    else:
        record = df.attrs.get(ATTRS_KEY)
        names = next(iter(record)) if isinstance(record, Mapping) and len(record) == 1 else None
        if names in GROSS_OUTPUT_NOT_BUILT:
            not_built[names] = _not_built_record(names, flat)
            flat = flat.iloc[0:0]
    if 'Ethiopia' in not_built:
        ethiopia, not_built['Ethiopia']['summary_missing'] = _ethiopia_summary(
            crop_disposition, crop_production, shipped_factors)
    if not_built:
        warnings.warn(
            "gross_output_check returns no rows for " + "; ".join(
                f"{c} (ruling {r['ruling']}; {r['issue']}: "
                + ", ".join(x['code'] for x in r['reasons'])
                + (f"; {r['reported_by']} reports {', '.join(r['waves_reported'])})"
                   if r['reported_by'] else ")")
                for c, r in not_built.items())
            + f".  Their rows are left out; the reasons are in "
              f"attrs['{GROSS_OUTPUT_NOT_BUILT_KEY}'].",
            GrossOutputNotBuiltWarning, stacklevel=2)
    if len(flat) or not not_built:
        missing = {'harvest_finished', 'harvest_recorded'} - set(flat.columns)
        if missing:
            raise GrossOutputCheckError(
                f"gross_output_check needs crop_disposition's harvest_finished / "
                f"harvest_recorded (ruling Q7 (a): Mali and Burkina Faso 2021-22); "
                f"{names or 'this frame'} carries no {sorted(missing)}")
        if 'country' in flat.columns:
            empty = [str(c) for c, g in flat.groupby('country', observed=True)
                     if g['harvest_finished'].isna().all() and g['harvest_recorded'].isna().all()]
            if empty:
                raise GrossOutputCheckError(
                    f"gross_output_check: {empty} carry no harvest_finished / "
                    f"harvest_recorded (ruling Q7 (a): Mali and Burkina Faso 2021-22)")
    else:
        # Only not-applicable countries: the usual columns, no rows.
        flat = flat.assign(harvest_finished=pd.array([], dtype='boolean'),
                           harvest_recorded=pd.array([], dtype='boolean'))
    # A proportion is no part of a sum (GH #2125).
    flat = flat[~is_share(flat['use'])]
    keys = _group_keys(flat)
    resp = _strings(flat['Response'])
    q = _floats(flat, 'Quantity')
    kg = _floats(flat, 'Quantity_kg')
    value = _floats(flat, 'Value')
    reported = resp == 'reported'
    unknown = np.isin(resp, UNKNOWN_RESPONSES)
    known_zero = (resp == 'gate-no') | (reported & (q == 0) & ~(np.isfinite(kg) & (kg > 0)))
    part = ~known_zero
    valued = part & reported & np.isfinite(value)
    with_kg = part & reported & np.isfinite(kg)
    positive = reported & np.isfinite(q) & (q > 0)
    u = _strings(flat['u']) if 'u' in flat else np.full(len(flat), '', dtype=object)
    work = flat[keys].copy()
    work = work.assign(
        _part=part, _valued=valued, _kg=with_kg, _unknown=unknown,
        _value=np.where(valued, value, 0.0), _kgv=np.where(with_kg, kg, 0.0),
        _q=np.where(positive, q, 0.0), _u=np.where(positive, u, None),
        _pos_any=np.nan_to_num(q, nan=0.0) > 0,
        _bad=np.isin(resp, _FILTER_EXCLUDES),
        _done=flat['harvest_finished'].astype('boolean').eq(True).fillna(False).to_numpy(dtype=bool),
        _rec=flat['harvest_recorded'].astype('boolean').fillna(True).to_numpy(dtype=bool),
        _unvalued_q=np.where(part & ~valued & positive, q, 0.0),
        _unvalued_kg=np.where(part & ~valued & with_kg, kg, 0.0))
    g = work.groupby(keys, observed=True, sort=True, dropna=False)
    out = pd.DataFrame({
        'uses': g.size(),
        'parts': g['_part'].sum(),
        'parts_valued': g['_valued'].sum(),
        'parts_kg': g['_kg'].sum(),
        'unknown': g['_unknown'].sum(),
        'units': g['_u'].nunique(),
        'unit': g['_u'].first(),
        'Value_known': g['_value'].sum(),
        'Quantity_kg_known': g['_kgv'].sum(),
        'Quantity_positive': g['_q'].sum(),
        'done': g['_done'].all(),
        'recorded': g['_rec'].any(),
        'pos': g['_pos_any'].any(),
        'bad': g['_bad'].any(),
    })
    def klass(n_ok):
        return np.where(n_ok == out['parts'], 'full', np.where(n_ok == 0, 'none', 'partial'))
    out['value_class'] = pd.array(klass(out['parts_valued']), dtype='string')
    out['kg_class'] = pd.array(klass(out['parts_kg']), dtype='string')
    filt = out['done'] & ~out['recorded'] & out['pos'] & ~out['bad']
    out['population'] = pd.array(
        np.where(filt & (out['units'] == 1), 'one-unit',
                 np.where(filt & (out['units'] > 1), 'multi-unit', 'other')), dtype='string')
    full_v = out['value_class'] == 'full'
    full_k = out['kg_class'] == 'full'
    out['Value_total'] = pd.array(np.where(full_v, out['Value_known'], np.nan), dtype='Float64')
    out['Quantity_kg_total'] = pd.array(np.where(full_k, out['Quantity_kg_known'], np.nan),
                                        dtype='Float64')
    one = (out['units'] == 1) & (out['unknown'] == 0)
    out['Quantity_total'] = pd.array(np.where(one, out['Quantity_positive'], np.nan),
                                     dtype='Float64')
    out['u_total'] = pd.array(np.where(one, out['unit'], None), dtype='string')
    gap = {'unvalued_q': g['_unvalued_q'].sum(), 'unvalued_kg': g['_unvalued_kg'].sum()}
    if crop_production is not None and len(flat):
        out = _join_derived(out, crop_production, keys)
    elif crop_production is not None:
        out = out.assign(derived_Quantity=pd.array([], dtype='Float64'),
                         derived_u=pd.array([], dtype='string'),
                         derived_Quantity_kg=pd.array([], dtype='float64'),
                         matches_derived=pd.array([], dtype='boolean'))
    summary = _gross_output_summary(out, work, keys, gap, names) if len(flat) else {}
    out = out.drop(columns=['unit', 'Quantity_positive', 'done', 'recorded', 'pos', 'bad'])
    out.attrs[GROSS_OUTPUT_ATTRS_KEY] = summary
    if ethiopia is not None:
        summary['Ethiopia'] = ethiopia
    if not_built:
        out.attrs[GROSS_OUTPUT_NOT_BUILT_KEY] = not_built
    return out


def _join_derived(out: pd.DataFrame, cp: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    flat = cp.reset_index()
    if 'Derivation' not in flat.columns:
        raise GrossOutputCheckError("crop_production carries no Derivation column")
    crop = _crop_axis(flat)
    derived = flat[flat['Derivation'].astype('string')
                   .str.contains(_DERIVED_HARVEST, regex=False).fillna(False)]
    cp_keys = [k if k != keys[-1] else crop for k in keys]
    d = derived.groupby(cp_keys, observed=True, dropna=False).agg(
        derived_Quantity=('Quantity', 'first'), derived_u=('u', 'first'),
        **({'derived_Quantity_kg': ('Quantity_kg', 'first')} if 'Quantity_kg' in derived else {}))
    d.index = d.index.set_names(keys)
    out = out.join(d, how='left')
    dq = pd.to_numeric(out['derived_Quantity'], errors='coerce').astype('Float64')
    out['derived_Quantity'] = dq
    out['derived_u'] = out['derived_u'].astype('string')
    tot = out['Quantity_total']
    close = ((dq - tot).abs() <= 1e-9 * dq.abs().clip(lower=1.0)).astype('boolean')
    same_u = (out['derived_u'].astype(object) == out['u_total'].astype(object))
    same_u = same_u.astype('boolean').mask(out['derived_u'].isna() | out['u_total'].isna())
    out['matches_derived'] = close & same_u
    return out


def _gross_output_summary(out, work, keys, gap, name) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    flat = out.reset_index()
    flat['_unvalued_q'] = gap['unvalued_q'].to_numpy()
    flat['_unvalued_kg'] = gap['unvalued_kg'].to_numpy()
    # native quantities of unvalued positive parts, by unit, per crop's population
    pop_of = flat.set_index(keys)['population']
    rows = work[work['_part'] & ~work['_valued'] & (work['_q'] > 0)]
    by_unit = rows.assign(population=pop_of.reindex(
        pd.MultiIndex.from_frame(rows[keys])).to_numpy())
    countries = (flat['country'].astype(str).unique() if 'country' in flat else [name or '?'])
    for c in countries:
        fc = flat[flat['country'].astype(str) == c] if 'country' in flat else flat
        bc = by_unit[by_unit['country'].astype(str) == c] if 'country' in by_unit else by_unit
        waves: dict[str, Any] = {}
        for w in sorted(fc['t'].astype(str).unique()):
            fw = fc[fc['t'].astype(str) == w]
            bw = bc[bc['t'].astype(str) == w]
            pops = {}
            for pop in ('one-unit', 'multi-unit', 'other'):
                fp = fw[fw['population'] == pop]
                bp = bw[bw['population'] == pop]
                kg_parts = float(fp['Quantity_kg_known'].sum())
                rec = {
                    'crops': int(len(fp)),
                    'value_class': {k: int(n) for k, n in fp['value_class'].value_counts().items()},
                    'kg_class': {k: int(n) for k, n in fp['kg_class'].value_counts().items()},
                    'parts': int(fp['parts'].sum()),
                    'parts_valued': int(fp['parts_valued'].sum()),
                    'parts_kg': int(fp['parts_kg'].sum()),
                    'Value_known': float(fp['Value_known'].sum()),
                    'Value_total_full': float(fp['Value_total'].sum(skipna=True)),
                    'gap': {
                        'parts_unvalued': int(fp['parts'].sum() - fp['parts_valued'].sum()),
                        'unvalued_quantity_by_unit': {
                            str(k): float(v) for k, v in
                            bp.groupby('_u', dropna=False)['_q'].sum().items()},
                        'unvalued_kg': float(fp['_unvalued_kg'].sum()),
                        'unvalued_kg_share': (float(fp['_unvalued_kg'].sum()) / kg_parts
                                              if kg_parts > 0 else None),
                    },
                }
                if 'matches_derived' in fp:
                    rec['derived'] = int(fp['derived_Quantity'].notna().sum())
                    rec['matches_derived'] = int(fp['matches_derived'].fillna(False).sum())
                pops[pop] = rec
            waves[w] = pops
        summary[c] = waves
    return summary
