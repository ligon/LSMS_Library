#!/usr/bin/env python3
"""Shared build-path code for the EHCVM 2018+ (WAEMU/UEMOA) waves.

Eight countries field the *same* instrument -- Togo, Benin, Guinea-Bissau,
Senegal, Mali, Niger, Burkina Faso and Cote d'Ivoire -- across twelve waves,
and their ``food_acquired`` blocks in ``data_info.yml`` are byte-for-byte the
same shape.  Code that is genuinely shared between them lives here rather than
being copied twelve times into ``<wave>/_/mapping.py``.

Deliberately NOT in :mod:`lsms_library.build_transforms`: nothing here is
``@build_transform``-tagged, so it costs no corpus-wide re-warm.  A wave's
``mapping.py`` imports from here, and ``_build_registry.framework_imports_
fingerprint`` folds this module's closure into *those waves'* input hashes --
which is exactly the blast radius the change has.

section 7B: one row, two windows (GH #876)
------------------------------------------
The EHCVM household questionnaire heads section 7B *"B Consommation
alimentaire des 7 derniers jours et achat des 30 derniers jours"*, and that
"et" is the whole problem.  One row of ``s07b_me_*.dta`` carries answers on
two different clocks:

===============  ==========================================================
``s07bq03a/b/c`` total quantity of the item CONSUMED by the household in the
                 last 7 days, its unit, and that unit's size
``s07bq04``      of which own-produced
``s07bq05``      of which received as a gift
``s07bq06``      when the item was LAST BOUGHT (yesterday / 7 days / 30 days
                 / ...)
``s07bq07a/b/c`` the quantity of that ONE LAST PURCHASE, its unit, its size
``s07bq08``      *"Valeur (en FCFA) du [PRODUIT] achete la derniere fois"* --
                 the value of that ONE LAST PURCHASE
===============  ==========================================================

Every one of the twelve waves used to wire ``Expenditure: s07bq08``, pairing
the value of a single purchase of unrecorded size, made up to 30 days ago,
with a 7-day consumption quantity on the same row.  Nothing disclosed it.

What the survey itself does with these answers is not a guess: every wave
ships ``ehcvm_conso_<ccc><year>.dta``, the UEMOA consumption aggregate, one
row per (household, product, ``modep`` in {Achat, Autoconso, Don, ...}) with
an annual value ``depan``.  Measured on Togo 2018 over the 472 unique
(household, product) rows where the candidate constructions actually differ
(i.e. ``s07bq04`` or ``s07bq05`` is positive and an ``Achat`` row exists):

=========================================================  ================
construction, annualised x 365/7, vs ``depan(Achat)``       within 1%
=========================================================  ================
``s07bq03a                     * s07bq08/s07bq07a``          0.0%
``(s07bq03a - s07bq04)         * s07bq08/s07bq07a``         12.1%
``(s07bq03a - s07bq04 - s07bq05) * s07bq08/s07bq07a``       91.5%
=========================================================  ================

and ``s07bq04 * uv`` reproduces ``depan(Autoconso)``, ``s07bq05 * uv``
reproduces ``depan(Don)``, both at median ratio 0.99931 -- which is
52.142857/52.178571, i.e. UEMOA annualises with 365/7 and we do not annualise
at all.  So the survey's own unit of account for every acquisition mode is the
**unit value of the last purchase**, and the library serving ``s07bq08`` raw
was serving neither the 7-day spend nor UEMOA's construction.

What this module serves
-----------------------
:func:`derive_ehcvm_purchase_value` returns, for the ``s='purchased'`` row,

    (7-day quantity purchased) x (``s07bq08`` / ``s07bq07a``)

where the 7-day purchased quantity is the row's OWN served ``Quantity``, and
that quantity is now the survey's own accounting identity

    ``(s07bq03a - s07bq04 - s07bq05).clip(lower=0)``

-- 7-day consumption net of own production AND of gifts received -- so that
``Expenditure / Quantity`` is exactly the unit value and the two numbers on the
row refer to the same thing.  Decided by @ligon, 2026-09-12 (construction "C"),
on the evidence above: it is the only one of the three candidates the survey's
own file reproduces.  Between 2026-09-12's first landing and this one the
served quantity was ``(s07bq03a - s07bq04)`` ("B"), which left gifts inside the
purchased row; before GH #876 it was that same B quantity beside a raw
``s07bq08``.

``s07bq05`` is no longer dropped on the floor: the gift quantity is served as
its own ``s = 'inkind'`` row, in the consumption unit ``s07bq03b``, with
``Expenditure`` **NaN**.  The survey asks no value for a gift.  UEMOA's
``depan(Don)`` is ``s07bq05`` priced at the last purchase's unit value -- an
IMPUTATION by the people who built the aggregate, not an answer anybody gave --
so the library does not serve it.  Own production keeps the treatment it
already had: ``s = 'produced'`` rows carrying ``s07bq04`` with ``Expenditure``
NaN, which is the same rule.

NaN, never a guess, in two cases:

* ``s07bq07a`` is 0, negative or missing -- there is no unit value to compute;
* the last purchase was made in a DIFFERENT unit from the one the consumption
  was reported in (``s07bq07b/c`` vs ``s07bq03b/c``).  This valuation converts
  nothing.  The 2018-19 waves ship no unit-conversion table
  (``lsms_library/categorical_mapping/ehcvm_units.org`` is a code->label codebook
  with no factors), and four 2021-22 waves' ``ehcvm_nsu`` table (below; this
  sentence used to say no wave ships one) weighs a unit, which is not used to
  move a price between units.  So the honest answer is NA.

Unit identity is compared on :func:`_unit_key`, not on the raw label, because
the two variables carry DIFFERENT value-label sets inside the same ``.dta``:
Senegal 2021-22 spells the same unit ``'139. Sachet'`` in ``s07bq03b`` and
``'139. sachet industriel'`` in ``s07bq07b`` (83% spurious mismatch on a raw
string compare), Mali 2018-19 pads ``s07bq03b`` with seven leading spaces, and
Mali's size labels read ``'Unite de taille unique'`` against ``'Taille
unique'``.  Where both spellings carry the EHCVM numeric prefix the key IS
that code, which is exact.

The unit SIZE in the served ``u`` (GH #1224)
--------------------------------------------
``s07bq03b`` is a unit and ``s07bq03c`` that unit's size, and a small and a
large heap are different quantities, so ``food_acquired.u`` carries both:
``Tas (Petit)``, ``Tiya (Entier)``, ``Bol (Grand)`` -- Uganda's ``Heap (Small)``
form, decided by @ligon 2026-11-03.  :func:`carry_unit_size` rewrites the wide
frame's ``u`` before the reshape, so the purchased, produced and in-kind rows
all carry it, and it maps the base through the country's own read-time ``u``
table FIRST, because every read-time mapper is keyed on the bare label and
would pass a sized one through unmapped.  Stripping the suffix therefore gives
exactly the ``u`` the row is served without it.  The size-free code and a
missing size keep the bare unit byte for byte; so do a row with no recorded
unit and a row whose served unit is an exact metric label (``Kg``, ``Litre``),
because the suffix would cost the kg ladder its reading of that label and
``transformations.py`` is not this module's to change.  No quantity is
rescaled and no weight is attached to a size.  ``Expenditure`` is untouched:
:func:`unit_match` reads the unit and size columns, not ``u``.

The survey's own unit weights (GH #1452)
----------------------------------------
The library reads national weights by product, unit and size in five
countries. Benin records kilograms. Burkina Faso, Mali, Niger and Senegal
record grams. The surveys weigh products in markets
(Mali's BID s.3.4; Cote d'Ivoire's NSU questionnaire).  Mali's BID s.2.3 says the
factors were collected in 2018/19, "remain valid", and were supplemented in 2021;
it is Mali's document, and Niger's and Senegal's folders hold none.
:func:`food_acquired_with_unit_weights` wraps :func:`food_acquired_ehcvm` for both
2018-19 and 2021-22 in those five countries and serves a per-row ``Quantity_kg``
from it, which the food kg ladder reads first (``survey_kg``). The other EHCVM
countries call :func:`food_acquired_ehcvm` directly. Product labels link
the two waves. In Benin the unit and size codes also require a comparison.

*National, not by stratum: a modelling choice.*  :func:`nsu_unit_weights` takes the
median of a key's rows across the table.  Against a household's last-purchase unit
value over the same stratum's median ``Kg`` price, cells with 5+ reports each, the
national weight's median absolute log error is 0.27 against the stratum cell's 0.44
in Burkina Faso, 0.49 against 0.51 in Mali, 0.22 against 0.24 in Niger; Senegal's
stratum file repeats its national table 28 times.  The same test row by row narrows
in Burkina and Mali and REVERSES in Niger, 0.31 against 0.24, though the national
weight stays ahead within 2x (87.8% against 81.8%).  Against an outside reference,
Niger's market weighings of ``Tiya``, national beats stratum, 0.170 against 0.186,
and a stratum's departure from the national weight predicts nothing (slope 0.014).
The national weight also serves more rows: stratum cells cover 75% / 87% / 77% of
Burkina's / Mali's / Niger's consumed rows, the national weights 90% / 100% / 99.9%.
Stratum weights would give 1.6-7.3% more kilograms on the rows both rules serve.

*Kg and Litre keep their labels.*  Their table rows are not used
(:data:`_EXACT_METRIC_LABELS`): a kilogram is a kilogram, and a table litre is
not a density (oils at exactly 1000 g, Niger's ``Lait caille`` at 4371 g).
Those rows are the check on the join instead: the national table weight of a
``Kg`` row has a median of one kilogram in each of the five countries.  A container that
states a size (``Sac (25 Kg)``) does read the table, because
the table is what such a container held.  It agrees with the label on every stated
size at the median.  Until issue 2163 (2026-12-18) there was one exception, Senegal
2021-22's code 129, served ``Paquet (250 g)``, where the table reads a median 25 g.
The label was the defect: the market file weighs "paquet de 25g" tea at 25 g on 477
observations, which owes nothing to household prices, and the same unit is sized
Petit / Moyen / Grand.  Row by row, households put the table within 2x on 75-85% of
those rows and the label on 12-13% (methods in ``Senegal/_/CONTENTS.org``).  The
maintainer ruled code 129 one unit, plain ``paquet``, in both waves, and Senegal's
``u`` table now serves it as ``Paquet`` (``Paquet (<Size>)`` once sized).
:class:`StatedLabelOverruledWarning` reports such a disagreement when the wave builds;
since issue 2163, Senegal's build reports none.

*2018-19 reads the same table, by label (ruling @ligon 2026-11-04).*  The factors were
mostly collected in that round, and one label should not carry two weights across the
boundary.  The wave reads the same weight per key that 2021-22 reads.  But a product CODE
does not carry over: the tables use 2021-22's numbering, in both of Niger's years, and most
product codes the two waves' household files share carry different labels (Burkina Faso 124
of 135, Mali 123 of 134, Niger 126 of 138, Senegal 128 of 140; Niger's 118 is ``Sel`` in
2018-19 and ``Pate d'arachide`` in 2021-22).  So
:func:`nsu_product_crosswalk` joins the PRODUCT by label, in tiers, and never falls back on
the code.  UNIT and SIZE codes do mean the same in both waves (tested), so they are read as
codes.  A row whose product finds no label stays on the inferred ladder.

*Earlier waves do not read it (option B, ruling @ligon 2026-11-05).*  Burkina Faso 2014 and
Mali 2014-15 keep the estimate they had: :func:`lsms_library.transformations.food_kg_factors`
estimates their rows with this key's ``Quantity_kg`` taken out, because a survey kilogram
otherwise leaves the per-unit estimate, and with both newer waves on the table an older wave
would estimate from itself alone.  The name it scopes on is :data:`NSU_DERIVATION_NAME`.

No row is rescaled and no ``u`` changes.  A row the table has no weight for, and
a row whose key is duplicated at the hook, keep ``Quantity_kg`` NA and stay on
the inferred ladder: ``country._normalize_dataframe_index`` SUMS ``Quantity``
and ``Expenditure`` on a duplicated key and SELECTS any other column, so a
kilogram on such a row would describe one row of a summed group.  That loses a
table kilogram on 1,218 rows (Mali 891, Niger 8, Senegal 262, Burkina Faso 57), at
most 0.54% of a country's table kilograms.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
import unicodedata
import warnings

import numpy as np
import pandas as pd


def s05_preferred_variety(preferred_item, native_product):
    """Use a native S05 product code only where Preferred items coalesce.

    Both Series describe the same already admitted source rows. Callers
    supply annual scope, valid Preferred labels and string native codes;
    this helper does not choose records, slots or a quantity convention.
    Repeated quotes or records for one product are still one variety.
    """
    if not preferred_item.index.equals(native_product.index):
        raise ValueError('S05 Preferred items and native products must align')
    multiple = native_product.groupby(preferred_item, sort=False).transform('nunique').gt(1)
    return native_product.where(multiple, 'unknown_variety')


def community_price_slots(base, codes, columns, rank):
    """Expand named price slots with ``obs = slot + len(columns) * rank``.

    Only shared EHCVM mechanics (#1226): callers supply their own source-row
    rank and key/label frame. No eligibility, duplicate removal, quantity,
    unit decoding or aggregation policy lives here. Every supplied row and
    slot survives, including missing prices and equal-valued repeats.
    """
    if not (base.index.equals(codes.index) and base.index.equals(rank.index)):
        raise ValueError('community price base, codes and rank must align')
    if not columns or len(set(columns)) != len(columns):
        raise ValueError('community price slots must be distinct named columns')
    pieces = []
    for slot, column in enumerate(columns, 1):
        piece = base.copy()
        piece['obs'] = slot + len(columns) * rank
        piece['Price'] = pd.to_numeric(codes[column], errors='raise').astype('Float64')
        pieces.append(piece)
    return pd.concat(pieces, ignore_index=True)

from .build_transforms import food_acquired_to_canonical
from .derivations import COLUMN as DERIVATION_COLUMN, MULTI_SEP, union_keys


def crop_condition_codes(codes, table):
    """Map numeric condition codes using the caller's own instrument dictionary.

    Return nullable strings; the harvest caller supplies its index sentinel.
    Dictionary acquisition, validation and answer domains stay with the caller.
    Fractional numeric codes retain the nullable-integer conversion error.
    """
    mapped = codes.astype('Int64').map(table)
    return mapped.astype('string')


def crop_condition_labels(labels):
    """Keep literal recorded answers, stripping whitespace and blanking empties.

    Instrument-specific replacements for unlabelled codes belong to the caller.
    """
    out = pd.Series(labels).astype('string').str.strip()
    return out.where(out != '', pd.NA)


__all__ = [
    "crop_condition_codes", "crop_condition_labels",
    "EHCVM_COUNTRIES", "DERIVATION_NAME", "RAW_VARIABLES",
    "MYVARS", "UnitSizeLabelError", "carry_unit_size", "derivation_key",
    "derive_ehcvm_purchase_value", "food_acquired_ehcvm",
    "inputs_last_purchase", "served_unit_labels", "size_label", "sized_unit",
    "NSU_COUNTRIES", "NSU_DERIVATION_NAME", "NSU_JOIN_TIERS", "NSU_RAW_VARIABLES",
    "NSU_TABLES", "NSU_TABLE_WAVE", "nsu_product_crosswalk",
    "StatedLabelOverruledWarning", "UnitWeightJoinError", "derive_nsu_kg_factor",
    "food_acquired_with_unit_weights", "inputs_unit_weight",
    "nsu_derivation_key", "nsu_unit_weights",
    "FARM_LEVEL", "derive_harvest_to_date", "derive_hh_crop_sale_attachment",
    "hh_crop_records", "is_crop_sale", "stamp_harvest_to_date",
    "DISPOSITIONS", "derive_hh_crop_harvest_total", "harvest_totals",
]

#: The eight countries whose ``food_acquired`` comes from EHCVM section 7B.
EHCVM_COUNTRIES = ("Benin", "Burkina_Faso", "CotedIvoire", "Guinea-Bissau",
                   "Mali", "Niger", "Senegal", "Togo")

#: Name slot of the registry key; the country slot differs per country, so the
#: eight entries share one ``function`` but are eight separate records.  A
#: framework-level (empty country slot) entry would claim all 40 countries.
DERIVATION_NAME = "7day-purchase-at-last-purchase-unit-value"

#: The raw section-7B variables the derivation reads, in questionnaire order.
RAW_VARIABLES = ["s07bq03a", "s07bq03b", "s07bq03c", "s07bq04", "s07bq05",
                 "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08"]

#: ``myvars`` names the twelve ``data_info.yml`` blocks bind the raw
#: last-purchase variables to.  Kept here so the eight YAML files and this
#: module cannot drift apart silently; :func:`food_acquired_ehcvm` reads
#: exactly these column names off the extracted frame.
MYVARS = {
    "ConsumptionUnitCode": "s07bq03b",
    "GiftQuantity": "s07bq05",
    "ConsumptionUnitSize": "s07bq03c",
    "LastPurchaseQuantity": "s07bq07a",
    "LastPurchaseUnitCode": "s07bq07b",
    "LastPurchaseUnitSize": "s07bq07c",
    "LastPurchaseValue": "s07bq08",
}

#: Label variants that name the SAME size in the two variables' value-label
#: sets.  ``s07bq03c`` code 0 is spelled "Unite de taille unique" and
#: ``s07bq07c`` code 0 "Taille unique" in Mali 2018-19 (31,305 purchase rows);
#: basis ``variable-label``.  Nothing else is synonymised -- ``Entier`` vs
#: ``Taille unique`` (Niger 2018-19, 866 rows) is left a mismatch because the
#: instrument does not say they are the same.
_SIZE_SYNONYMS = {
    "unite de taille unique": "taille unique",
}


def derivation_key(country: str) -> str:
    """``'<country>::food_acquired::7day-purchase-at-last-purchase-unit-value'``."""
    if country not in EHCVM_COUNTRIES:
        raise ValueError(f"{country!r} is not an EHCVM country: {EHCVM_COUNTRIES}")
    return f"{country}::food_acquired::{DERIVATION_NAME}"


def _country_of(key: str) -> str:
    """The country slot of a :func:`derivation_key` (``'Togo::...'`` -> ``'Togo'``)."""
    country = str(key).split("::", 1)[0]
    if country not in EHCVM_COUNTRIES:
        raise ValueError(f"{key!r} does not name an EHCVM country: {EHCVM_COUNTRIES}")
    return country


# ---------------------------------------------------------------------------
# unit identity
# ---------------------------------------------------------------------------

_CODE_PREFIX = re.compile(r"^(\d+)\s*[.\-]")


def _unit_key(value):
    """A comparable identity for one EHCVM unit / size label.

    The EHCVM numeric code when the label carries it (``'139. Sachet'`` -> and
    a bare numeric code -> ``'139'``), else the label stripped of accents,
    punctuation, case and padding.  ``None`` for a missing value, which never
    compares equal to anything -- an unrecorded unit is not a matching unit.
    """
    if value is None:
        return None
    if isinstance(value, (bool, np.bool_)):
        return None
    if isinstance(value, (int, float, np.integer, np.floating)):
        if pd.isna(value):
            return None
        return str(int(value))
    if not isinstance(value, str):
        return None
    s = value.strip()
    m = _CODE_PREFIX.match(s)
    if m:
        return str(int(m.group(1)))
    # Several of these .dta are Stata 115 with cp1252/utf-8 label bytes the
    # reader took as Latin-1 ('UnitÃ©'); folding accents makes the two
    # spellings agree without having to know which side is mojibake.
    try:
        s = s.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        pass
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()
    if not s:
        return None
    return _SIZE_SYNONYMS.get(s, s)


def _keys(series) -> pd.Series:
    return pd.Series(series).map(_unit_key)


# ---------------------------------------------------------------------------
# the unit SIZE in the served unit label (GH #1224)
# ---------------------------------------------------------------------------

#: :func:`_unit_key` values that name the SIZE-FREE code 0 of ``s07bq03c``,
#: as the twelve waves' own value labels spell it (measured, all twelve):
#: ``Taille unique`` -- with ``Unite de taille unique`` (Benin, Mali 2018-19,
#: Togo) already folded onto it by :data:`_SIZE_SYNONYMS` --, Guinea-Bissau's
#: Portuguese ``Tamanho único``, and ``'0'`` for the code-prefixed
#: ``'0. Taille unique'`` of Niger and Senegal 2021-22.  Code 0 carries one of
#: these spellings in every wave and no other code does.  This is the size-free
#: CODE spelled three ways, not a synonym: ``Entier`` is a size and stays one.
_SIZE_FREE_KEYS = frozenset({"taille unique", "tamanho unico", "0"})

#: Lower-cased labels the food kg ladder reads as metric by EXACT match
#: (``transformations.KNOWN_METRIC``'s keys).  A size suffix would cost such a
#: label its metric reading -- ``Kg (Grand)`` is neither an exact key nor a
#: label with a number in it -- so a row whose served base is one of these
#: keeps its unit bare (see :func:`carry_unit_size`).  Copied rather than
#: imported so that no kg-inference symbol reaches a build fingerprint
#: (``tests/test_build_transform_hash.py``); ``tests/test_ehcvm_unit_size.py``
#: fails if the two sets drift apart.  A label with a stated quantity
#: (``Sac (50 Kg)``, ``Bidon de 1,5 L``) keeps its size: the parser still
#: reads the number with the suffix after it.
_EXACT_METRIC_LABELS = frozenset({
    "kg", "kilogram", "kilogramme", "kgs", "kilograms", "kilogrammes",
    "kilo", "kilos", "g", "gram", "gramm", "grams", "gramme", "grammes",
    "gm", "gms", "milligram", "milligramme", "milligrammes", "tonne",
    "tonnes", "l", "litre", "liter", "litres", "liters", "ml", "cl",
    "millilitre", "milliliter", "millilitres", "milliliters", "mili liter",
    "centilitre", "centilitres", "pound", "lbs",
})

#: Lower-cased missing-unit sentinels (``transformations._U_SENTINELS``).  A
#: size on a unit nobody recorded is not a sized unit, and ``Unknown (Petit)``
#: would escape that closed vocabulary into the kg inference.
_MISSING_UNIT_LABELS = frozenset({"unknown", "manquant"})

_SIZE_CODE_PREFIX = re.compile(r"^\d+\s*[.\-]\s*")


class UnitSizeLabelError(Exception):
    """A sized ``u`` label could not be built so that it is served as written.

    Subclasses ``Exception``, not ``RuntimeError`` / ``ValueError`` /
    ``KeyError``: the derived-table paths in ``Country.__getattr__`` catch those
    and fall back to another build, so ``food_prices()`` would report "Could not
    materialize" and lose this instruction (the ``IdWalkError`` /
    ``ClusterIdentityError`` rule).  Raised inside a ``make`` subprocess it still
    reaches the parent as ``CalledProcessError``; the message is then in the
    subprocess's stderr, which ``run_make_target`` passes through.
    """


def size_label(value):
    """The served spelling of one ``s07bq03c`` size, or ``None``.

    ``None`` for a missing size and for the size-free code
    (:data:`_SIZE_FREE_KEYS`).  Otherwise the instrument's own value label
    with only its case normalised to an initial capital (``'Très Petite'`` ->
    ``'Très petite'``, ``'Sans Brassée'`` -> ``'Sans brassée'``).  What is
    removed is not label text: padding (Mali 2018-19), the Stata code prefix
    of a numbered value label (``'1. Petit'``, Niger / Senegal 2021-22), and
    UTF-8-read-as-Latin-1 mojibake (``'TrÃ¨s petit'``, Senegal 2018-19), so
    the accents the instrument wrote are the ones served.  A code with no
    value label in the file is served as its code (Togo 2018 code ``98``, 208
    rows): the same convention as an undecodable unit code -- leave the code,
    invent no label.
    """
    key = _unit_key(value)
    if key is None or key in _SIZE_FREE_KEYS:
        return None
    if isinstance(value, str):
        s = value.strip()
        try:
            s = s.encode("latin-1").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
        s = _SIZE_CODE_PREFIX.sub("", s).strip() or s
    else:                                   # a bare numeric code
        s = key
    s = re.sub(r"\s+", " ", s)
    return s[:1].upper() + s[1:].lower()


def sized_unit(base, size):
    """``'<base> (<Size>)'`` where ``size`` names a size, else ``base``.

    ``base`` must already be the unit label the country SERVES (the read-time
    ``u`` table applied); ``size`` is a raw ``s07bq03c`` label and goes
    through :func:`size_label`.  The Uganda form (``Heap (Small)``), and the
    form Niger 2018-19 ``community_prices`` already serves (GH #823).
    """
    label = size_label(size)
    if label is None or base is None or (not isinstance(base, str) and pd.isna(base)):
        return base
    return f"{base} ({label})"


def served_unit_labels(country: str, values) -> np.ndarray:
    """The ``u`` the Country API serves for each raw label in ``values``.

    Applies ``Country._apply_categorical_mappings`` -- the read-time
    auto-apply of the merged ``u`` table (country rows over the additive
    global ``categorical_mapping/u.org``) -- to a one-level frame of the
    values, so the label is exactly the one ``_finalize_result`` would serve
    rather than a second reading of the same tables that could drift.  Labels
    no table names pass through unchanged, as they do on the served path.
    """
    from .country import _apply_build_categorical_mappings
    vals = np.asarray(list(values), dtype=object)
    if not len(vals):
        return vals
    probe = pd.DataFrame(index=pd.MultiIndex.from_arrays(
        [pd.Index(vals, dtype=object), np.arange(len(vals))],
        names=["u", "_row"]))
    out = _apply_build_categorical_mappings(country, probe)
    return np.asarray(out.index.get_level_values("u"), dtype=object)


def carry_unit_size(frame: pd.DataFrame, sizes, country: str,
                    decode=None) -> pd.DataFrame:
    """Rewrite ``frame``'s ``u`` level to carry the consumption unit SIZE.

    ``frame`` is the wide ``food_acquired`` frame (one row per household x
    item), ``sizes`` its ``s07bq03c`` labels, aligned by position.  A row whose
    size names a size (:func:`size_label`) gets ``u = '<served unit>
    (<Size>)'`` -- ``Tas (Petit)``, ``Tiya (Entier)`` -- where ``<served
    unit>`` is the label the Country API serves for that row today
    (:func:`served_unit_labels`, after ``decode``: the wave's own mojibake
    repair, which its hook applies to the index AFTER this runs).  Composing
    BEFORE the suffix is what keeps the label honest: the read-time ``u``
    table is keyed on bare labels and passes a sized label through untouched,
    so a raw ``139. Sachet (Petit)`` would be served as is.

    Every other row keeps its ``u`` byte for byte: a size-free row, a row with
    no recorded size, a row with no unit or the missing-unit sentinel, and a
    row whose served unit is an exact metric label (:data:`
    _EXACT_METRIC_LABELS`, e.g. ``Kg`` or ``Litre`` with a size: 185 rows in
    the twelve waves), which a suffix would hide from the kg ladder.

    Invariant, checked here and raising :class:`UnitSizeLabelError` if broken: on every
    sized row, stripping the trailing `` (<Size>)`` gives exactly the ``u``
    the row was served before -- the read-time table maps no sized label, and
    ``decode`` leaves every sized label unchanged.  Quantities, values and
    row counts are not touched here; two items whose sizes differ simply no
    longer share a key in the later additive collapse.

    Because the mapped base is written into the parquet, a sized row does not
    follow a later change to ``Country._apply_categorical_mappings`` the way a
    bare row does. The ``u`` tables and the mapper's callable closure are
    hashed through this build import path (GH1454), so semantic mapper edits
    invalidate the affected build outputs automatically.
    """
    if "u" not in (frame.index.names or []):
        raise UnitSizeLabelError("carry_unit_size: frame has no `u` index level")
    u = pd.Series(np.asarray(frame.index.get_level_values("u"), dtype=object))
    labels = pd.Series(np.asarray(sizes, dtype=object)).map(size_label)
    has_unit = u.map(lambda x: isinstance(x, str) and bool(x.strip()))
    sized = labels.notna().to_numpy() & has_unit.to_numpy()
    if not sized.any():
        return frame
    base = u[sized]
    if decode is not None:
        base = base.map(decode)
    uniq = pd.unique(base.to_numpy())
    served = dict(zip(uniq, served_unit_labels(country, uniq)))
    bad = [b for b, s in served.items() if not isinstance(s, str) or not s.strip()]
    if bad:
        raise UnitSizeLabelError(f"{country}: the u table serves no label for {bad[:5]}")
    served_base = base.map(served)
    keep_bare = served_base.map(lambda s: s.strip().lower() in _EXACT_METRIC_LABELS
                                or s.strip().lower() in _MISSING_UNIT_LABELS)
    new = served_base + " (" + labels[sized] + ")"
    new = new.where(~keep_bare, u[sized])

    minted = pd.unique(new[~keep_bare].to_numpy())
    remapped = served_unit_labels(country, minted)
    moved = [(a, b) for a, b in zip(minted, remapped) if a != b]
    if moved:
        raise UnitSizeLabelError(
            f"{country}: the read-time u table would relabel sized units "
            f"{moved[:5]}; map them in the hook instead")
    if decode is not None:
        changed = [m for m in minted if decode(m) != m]
        if changed:
            raise UnitSizeLabelError(
                f"{country}: the wave's decode would rewrite sized units "
                f"{changed[:5]}")

    out_u = u.copy()
    out_u[sized] = new.to_numpy()
    names = list(frame.index.names)
    arrays = [out_u.to_numpy() if n == "u" else frame.index.get_level_values(n)
              for n in names]
    out = frame.copy()
    out.index = pd.MultiIndex.from_arrays(arrays, names=names)
    return out


def unit_match(quantity_unit, quantity_size, last_unit, last_size) -> pd.Series:
    """Boolean: does the last purchase use the unit the consumption is in?

    Both the unit CODE and the unit SIZE must agree -- a "Petit Bol" and a
    "Grand Bol" are not the same container, and the value per container is what
    ``s07bq08 / s07bq07a`` measures.  A missing key on either side is a
    mismatch, so a row with no recorded purchase unit is never valued.
    """
    a, b = _keys(quantity_unit), _keys(last_unit)
    sa, sb = _keys(quantity_size), _keys(last_size)
    code_ok = a.notna() & b.notna() & (a.to_numpy() == b.to_numpy())
    size_ok = sa.notna() & sb.notna() & (sa.to_numpy() == sb.to_numpy())
    return pd.Series(np.asarray(code_ok) & np.asarray(size_ok))


# ---------------------------------------------------------------------------
# the derivation
# ---------------------------------------------------------------------------

def derive_ehcvm_purchase_value(quantity, quantity_unit, quantity_size,
                                last_quantity, last_unit, last_size,
                                last_value):
    """7-day value of the purchased food: quantity x last-purchase unit value.

    ``quantity`` is the row's served purchased quantity -- EHCVM's 7-day
    consumption ``s07bq03a`` net of own production ``s07bq04`` AND of gifts
    received ``s07bq05``, clipped at zero (the survey's own accounting
    identity; @ligon, 2026-09-12) -- in unit ``(quantity_unit, quantity_size)``
    (``s07bq03b``/``s07bq03c``).  The unit value is ``last_value /
    last_quantity`` (``s07bq08 / s07bq07a``), in unit ``(last_unit,
    last_size)`` (``s07bq07b``/``s07bq07c``).

    Returns NaN -- never a guess -- where the unit value cannot be formed
    (``last_quantity`` missing or <= 0) or where the two units differ: this
    valuation converts nothing between units (see the module docstring).

    No options, by design (``SkunkWorks/derived_values.org``): a cached
    parquet must be one identifiable construction.  A user who wants the raw
    answers back calls ``Country(c).derivation_inputs(key)``; the alternatives
    are computable from them -- UEMOA's own annual ``Achat`` figure is this
    times ``365/7``, and the pre-#876 served value was ``s07bq08`` itself.

    Vectorised; accepts scalars, arrays or Series (elementwise, positional).
    Returns a float ndarray, or a float for all-scalar input.
    """
    qty = pd.to_numeric(pd.Series(np.ravel(quantity)), errors="coerce")
    last_q = pd.to_numeric(pd.Series(np.ravel(last_quantity)), errors="coerce")
    value = pd.to_numeric(pd.Series(np.ravel(last_value)), errors="coerce")

    with np.errstate(divide="ignore", invalid="ignore"):
        unit_value = value.to_numpy() / last_q.where(last_q > 0).to_numpy()
    ok = unit_match(np.ravel(quantity_unit), np.ravel(quantity_size),
                    np.ravel(last_unit), np.ravel(last_size)).to_numpy()
    out = np.where(ok, qty.to_numpy() * unit_value, np.nan)

    scalar = all(np.ndim(x) == 0 for x in
                 (quantity, quantity_unit, quantity_size, last_quantity,
                  last_unit, last_size, last_value))
    return float(out[0]) if scalar else out


# ---------------------------------------------------------------------------
# the wave-level df_edit hook
# ---------------------------------------------------------------------------

def food_acquired_ehcvm(df: pd.DataFrame, key: str,
                        drop_columns=("visit",), decode=None) -> pd.DataFrame:
    """``food_acquired`` df_edit hook for an EHCVM 2018+ wave.

    Replaces the wide frame's ``Expenditure`` -- which the YAML used to wire
    straight to ``s07bq08``, the value of ONE purchase up to 30 days old --
    with :func:`derive_ehcvm_purchase_value`, then runs the ordinary canonical
    reshape and stamps ``key`` in the ``Derivation`` column on every
    ``s='purchased'`` row, NA-valued ones included: the function produced that
    NA and the row is entitled to say so.  ``s='produced'`` rows are untouched
    (their ``Expenditure`` is NaN by construction) and carry no key.

    A wave's ``mapping.py`` binds this as::

        from lsms_library.ehcvm import derivation_key, food_acquired_ehcvm
        FOOD_ACQUIRED_DERIVATION = derivation_key('Togo')

        def food_acquired(df):
            return food_acquired_ehcvm(df, FOOD_ACQUIRED_DERIVATION)

    The purchased quantity is recomputed here with the same expression
    ``food_acquired_to_canonical`` uses, so ``Expenditure / Quantity`` is the
    unit value exactly; ``tests/test_ehcvm_7day.py`` pins that identity rather
    than trusting the two expressions to stay in step.

    The consumption unit's SIZE ``s07bq03c`` rides in ``u`` (GH #1224):
    :func:`carry_unit_size` rewrites the wide frame's ``u`` before the
    reshape, so the purchased, produced and in-kind rows -- all three in the
    consumption unit -- carry the same ``Tas (Petit)``.  ``decode`` is the
    wave's own scalar mojibake repair, for the three waves whose hook sweeps
    the index after this returns (CotedIvoire, Guinea-Bissau, Niger
    2018-19); the served base unit is read through it.
    """
    missing = [c for c in MYVARS if c not in df.columns]
    if missing:
        raise KeyError(
            f"food_acquired_ehcvm: the wave's data_info.yml must bind "
            f"{missing} (see lsms_library.ehcvm.MYVARS); got {list(df.columns)}")

    # Before anything else, so every series below aligns on the one index.  The
    # unit match behind Expenditure reads the unit and size COLUMNS, not `u`.
    df = carry_unit_size(df, df["ConsumptionUnitSize"].to_numpy(),
                         _country_of(key), decode=decode)

    gifts = df["GiftQuantity"].fillna(0)
    purchased_qty = (df["Quantity"].fillna(0)
                     - df["Produced"].fillna(0)
                     - gifts).clip(lower=0)
    expenditure = derive_ehcvm_purchase_value(
        purchased_qty,
        df["ConsumptionUnitCode"], df["ConsumptionUnitSize"],
        df["LastPurchaseQuantity"],
        df["LastPurchaseUnitCode"], df["LastPurchaseUnitSize"],
        df["LastPurchaseValue"])

    work = df.drop(columns=list(MYVARS))

    # `food_acquired_to_canonical` computes the purchased side as
    # (Quantity - Produced).clip(0) and the produced side as Produced.  Handing
    # it the GIFT-NET total makes its purchased side exactly `purchased_qty`
    # above -- the survey's own identity -- and leaves its produced side, which
    # reads `Produced` directly, untouched.  Doing it this way rather than
    # subtracting gifts inside the shipped reshape is deliberate: that function
    # is every country's, and this identity is EHCVM's.
    net_total = work["Quantity"] - gifts
    out = food_acquired_to_canonical(
        work.assign(Quantity=net_total, Expenditure=expenditure),
        drop_columns=drop_columns)

    inkind = _inkind_rows(work, gifts, drop_columns)
    if len(inkind):
        out = pd.concat([out, inkind])

    is_purchased = out.index.get_level_values("s").to_numpy() == "purchased"
    out[DERIVATION_COLUMN] = pd.Series(
        np.where(is_purchased, key, None), index=out.index, dtype="string")
    return out


def _inkind_rows(work: pd.DataFrame, gifts: pd.Series, drop_columns) -> pd.DataFrame:
    """``s = 'inkind'`` rows carrying ``s07bq05`` at the consumption unit.

    Built by running the SHIPPED reshape a second time with ``Quantity`` and
    ``Produced`` both set to the gift quantity -- its purchased side is then
    identically zero with a NaN value and is filtered out, and its produced
    side is the gift quantity under the same index construction as every other
    row -- and relabelling that side ``inkind``.  Reusing the reshape rather
    than assembling the index by hand is what keeps the two sets of rows on the
    same key for certain.

    ``Expenditure`` is NaN by construction: EHCVM asks no value for a gift.
    """
    gift_frame = work.assign(Quantity=gifts, Produced=gifts,
                             Expenditure=np.nan)
    got = food_acquired_to_canonical(gift_frame, drop_columns=drop_columns)
    got = got[got.index.get_level_values("s").to_numpy() == "produced"]
    if not len(got):
        return got
    levels = list(got.index.names)
    flat = got.reset_index()
    flat["s"] = "inkind"
    return flat.set_index(levels)


# ---------------------------------------------------------------------------
# raw-input retrieval
# ---------------------------------------------------------------------------

def inputs_last_purchase(country: str, wave: str) -> pd.DataFrame:
    """The raw section-7B answers behind one wave's derived purchased rows.

    Re-reads ``s07b_me_*.dta`` through ``get_dataframe`` and returns a frame
    indexed ``(t, i, j)`` -- the same ``i`` and ``j`` formatting the served
    table uses, taken from the wave's own ``data_info.yml`` so the two cannot
    drift -- whose columns are the ORIGINAL variable names:
    ``s07bq03a``, ``s07bq03b``, ``s07bq03c``, ``s07bq04``, ``s07bq07a``,
    ``s07bq07b``, ``s07bq07c``, ``s07bq08``.

    Every source row is returned, unfiltered and at the INPUT grain: the
    served table splits one row into up to three (``s``) and keys it by unit,
    so ``(t, i, j)`` is not unique here.  Nothing is cached.  ``Country.
    derivation_inputs`` re-keys ``i`` through ``updated_ids`` afterwards, as
    it does for every entry.

    "Joins to the served table" is a PROMISE, and keeping it takes more than
    reusing the YAML's ``idxvars``.  Three waves' ``mapping.py`` post-process
    the reshaped frame's INDEX -- Guinea-Bissau, Niger 2018-19 and CotedIvoire
    2018-19 sweep value-label mojibake out of every string level
    (``_decode_mojibake_in_df``) -- so the served ``j`` is ``'Arachide
    grillee'`` with a real accent where an unswept extraction says ``'Arachide
    grillÃ©e'``.  Skipping that step cost 80,563 of CotedIvoire's 218,224
    purchased keys (37%) and 164 of Guinea-Bissau's before it was measured.
    Those normalisers are applied here too, to the INDEX ONLY: the raw columns
    keep the bytes the file holds, because they are the point of this frame.
    ``tests/test_ehcvm_7day.py::test_inputs_join_to_the_served_rows`` runs over
    all twelve cells, so a wave that adds a fourth kind of index rewrite fails
    rather than silently unjoins.
    """
    from .country import Country
    from .local_tools import df_data_grabber

    wave_obj = Country(country)[wave]
    info = wave_obj.resources.get("food_acquired")
    if not info:
        raise ValueError(f"{country}/{wave} declares no food_acquired in data_info.yml")
    spec = dict(info)
    spec["idxvars"] = {k: v for k, v in spec["idxvars"].items() if k in ("i", "j")}
    spec["myvars"] = {name: name for name in RAW_VARIABLES}
    mapping = wave_obj.column_mapping("food_acquired", spec)
    # The table's own `df_edit` is `food_acquired_ehcvm` -- the whole reshape --
    # so it cannot run here; its index normalisers are applied below instead.
    mapping.pop("df_edit", None)
    (filename, cols), = mapping.items()

    out = df_data_grabber(str(wave_obj.file_path / "Data" / filename),
                          cols["idxvars"], **cols["myvars"])
    out = out.reset_index()
    out["t"] = wave
    out = out.set_index(["t", "i", "j"])[RAW_VARIABLES]
    return _normalise_index_as_served(out, wave_obj)


# ---------------------------------------------------------------------------
# sample.strata: the documented stratum, region x milieu (GH #812)
# ---------------------------------------------------------------------------
#
# Used by Senegal, Mali, Niger and Burkina Faso.  Benin, Togo, Guinea-Bissau and
# Cote d'Ivoire serve the region alone (`strata: s00q01`) and do not import this.
# No EHCVM household file records a stratum; the BIDs say it is the combination
# of region and area of residence.  Labels and never codes: `s00q01` 1 is Boucle
# du Mouhoun in Burkina's 2018-19 cover and Hauts-Bassins in its 2021-22 cover.

#: The cover-page variables a stratum is built from: region, then milieu.
STRATUM_RAW_VARIABLES = ("s00q01", "s00q04")


class StratumError(Exception):
    """A wave's ``strata`` cannot be served: a code where a label belongs, or a
    cluster holding two strata.

    Subclasses ``Exception``, not ``ValueError``.  ``Country._join_v_from_sample``
    catches ``ValueError`` and logs it at INFO, so a refusal in ``sample()`` would
    be loud only on a direct call, and every household table would come back with
    no ``v`` (measured by injection: Niger ``household_roster`` 121,956 rows, Mali
    220,732).  Defined here rather than in a by-path ``mapping.py`` so it pickles
    across parallel wave workers (GH #1524).
    """


def stratum_derivation_key(country: str) -> str:
    """The registry key for one country's region x milieu ``strata``."""
    return f"{country}::sample::region-milieu-stratum"


def derive_region_milieu_stratum(region, milieu):
    """``'<region label> <milieu label>'``, as the cover page writes them.

    NA where either is missing or blank.  A number is REFUSED: a code that lost
    its value label would otherwise be served as a label, and codes do not carry
    across waves.  Region spellings are left as the file has them here; the
    country's ``#+name: strata`` table folds them at read time, row for row its
    ``Region`` table, so the region part of ``strata`` is ``cluster_features.Region``.

    No options, by design (``SkunkWorks/derived_values.org``).  A user who wants
    another stratification re-derives it from ``Country(c).derivation_inputs(key)``.
    """
    parts = []
    for name, value in (("region", region), ("milieu", milieu)):
        if pd.isna(value):
            return pd.NA
        if not isinstance(value, str):
            raise StratumError(f"{name} {value!r} is not a label: a stratum is built "
                               f"from value labels, never from codes (GH #812)")
        value = value.strip()
        if not value:
            return pd.NA
        parts.append(value)
    return " ".join(parts)


def strata_label(row):
    """Cell formatter: ``strata: [s00q01, s00q04, {mapping: strata_label}]``."""
    return derive_region_milieu_stratum(row.iloc[0], row.iloc[1])


def stamp_region_milieu_stratum(df: pd.DataFrame, country: str) -> pd.DataFrame:
    """The ``sample`` hook: stamp the registry key on every row with a stratum.

    A row the merge brought in with no cover page has no ``strata`` and no key.
    """
    out = df.copy()
    key = pd.Series(stratum_derivation_key(country), index=out.index, dtype="string")
    out["Derivation"] = key.where(out["strata"].notna())
    return out


def _panel_proxy_maps(country: str):
    """Choose both sample maps with load_json_cache's private precedence (#1468)."""
    if country not in ("Mali", "Niger", "Senegal"):
        return {}
    from .paths import countries_root, data_root

    private = data_root(country) / "_"
    shared = countries_root() / country / "_"
    maps = {}
    for name in ("panel_ids", "updated_ids"):
        path = private / f"{name}.json"
        maps[name] = path if path.exists() else shared / path.name
    return maps


def sample_with_linked_proxy(df: pd.DataFrame, country: str) -> pd.DataFrame:
    """Stamp strata and restrict the 2021–22 proxy to links to 2018–19.

    Senegal, Niger and Mali repeat a cross-sectional weight in panel_weight.
    Use the original IDs here, before id_walk. The rename map also assigns
    fresh IDs to unrelated households. Country normalises each weight over
    its own nonmissing values after reading the raw cache.
    """
    from .country import _read_crosswalk_json
    from .errors import CrosswalkFormatError

    out = stamp_region_milieu_stratum(df, country)
    if "panel_weight" not in out:  # unavailable weights file
        return out

    path = _panel_proxy_maps(country)["panel_ids"]
    links = _read_crosswalk_json(path, "panel_ids")
    linked = set()
    for key, value in links.items():
        if key.partition(",")[0].strip() != "2021-22":  # Niger also has 2014–15 links
            continue
        source = re.fullmatch(r"2021-22,([^\s,]+)", key)
        if not (source and isinstance(value, str) and re.fullmatch(r"2018-19,[^\s,]+", value)):
            raise CrosswalkFormatError(f"{country}/panel_ids.json: invalid 2021-22 link")
        linked.add(source.group(1))
    if not linked:
        raise CrosswalkFormatError(f"{country}/panel_ids.json: no 2021-22 links")

    ids = out.index.get_level_values("i") if "i" in out.index.names else out["i"]
    out["panel_weight"] = out["panel_weight"].where(pd.Index(ids).astype(str).isin(linked))
    return out


def inputs_region_milieu_stratum(country: str, wave: str) -> pd.DataFrame:
    """The raw cover-page answers behind one wave's ``strata``, at ``(t, i)``.

    ``i`` and the file list come from the wave's own ``sample.df_cover`` block so
    the two cannot drift (Burkina 2021-22 reads two covers, each with its own
    ``i``).  The columns are the ORIGINAL names with the labels the file holds;
    ``Country.derivation_inputs`` re-keys ``i`` through ``updated_ids``.
    """
    from .country import Country
    from .local_tools import df_data_grabber

    wave_obj = Country(country)[wave]
    cover = wave_obj.resources["sample"]["df_cover"]
    spec = dict(cover)
    spec["idxvars"] = {"i": cover["idxvars"]["i"]}
    spec["myvars"] = {name: name for name in STRATUM_RAW_VARIABLES}
    mapping = wave_obj.column_mapping("sample", spec)
    mapping.pop("df_edit", None)
    frames = [df_data_grabber(str(wave_obj.file_path / "Data" / filename),
                              cols["idxvars"], **cols["myvars"])
              for filename, cols in mapping.items()]
    out = pd.concat(frames).reset_index()
    out["t"] = wave
    return out.set_index(["t", "i"])[list(STRATUM_RAW_VARIABLES)]


#: Module-level callables in a wave's ``mapping.py`` that rewrite the reshaped
#: frame's INDEX on the served path, and must therefore be applied to the
#: raw-input frame's index too or it will not join.  Named rather than
#: discovered, so adding one is a deliberate act; the twelve-cell join test is
#: what catches an unnamed one.
_SERVED_INDEX_NORMALISERS = ("_decode_mojibake_in_df",)


def _normalise_index_as_served(frame: pd.DataFrame, wave_obj) -> pd.DataFrame:
    """Apply the wave's served-path index rewrites to ``frame``'s index only."""
    fns = wave_obj.formatting_functions or {}
    for name in _SERVED_INDEX_NORMALISERS:
        fn = fns.get(name)
        if fn is None:
            continue
        # An index-only frame, so the normaliser cannot touch a raw column.
        frame.index = fn(pd.DataFrame(index=frame.index)).index
    return frame


# ---------------------------------------------------------------------------
# the survey's own unit weights, 2021-22 (GH #1452)
# ---------------------------------------------------------------------------

#: The countries whose 2021-22 ``ehcvm_nsu_*2021.dta`` is wired.  Togo, Cote d'Ivoire and
#: Guinea-Bissau ship one too and are not (GH #1598, #1727: their CONTENTS.org say why).
NSU_COUNTRIES = ("Benin", "Burkina_Faso", "Mali", "Niger", "Senegal")

#: Name slot of the registry key: one record per country, one shared function.
NSU_DERIVATION_NAME = "nsu-national-unit-weight"

#: The section-7B variables the unit weight reads, in questionnaire order.
NSU_RAW_VARIABLES = ["s07bq01", "s07bq03a", "s07bq03b", "s07bq03c", "s07bq04",
                     "s07bq05"]


#: The wave whose product codes the tables use, and whose source they align with.
NSU_TABLE_WAVE = "2021-22"

#: What each country's table is.  Why each column, CONTENTS.org and the registry:
#: Burkina Faso's ``poids_moyen`` because its two labels are swapped; Niger's ``mu``
#: because ``p50`` is scaled, and ``annee`` because the file is cumulative; Senegal's
#: ``_nat`` because its three files are one table; Benin's ``_nat_`` because it is the
#: national table of its four, the only one covering nearly every consumed key (GH #1598).
#: ``per_kg`` is the units of ``weight`` in a kilogram: 1000 (grams) everywhere but Benin,
#: whose tables are in kilograms (a ``Kg`` key weighs 1.0).  A divisor, so the four gram
#: tables' factors are the bits they were before it existed.  ``sources`` names the waves wired:
#: in all five, 2018-19 reads the 2021-22 table by label (Benin's since 2026-12-20, ruling G11).
#: ``unit_codes`` says how 2018-19's unit and size codes meet the table's.  ``code``: as they
#: stand, which the four #1452 countries' files allow (their codes keep their labels on all
#: but a few rows; ``tests/test_ehcvm_unit_weights.py`` holds them to 2%).  ``label``: a code
#: reads the table only where the label the Country API serves for it is the 2021-22 one,
#: up to spelling (:func:`nsu_codes_read_by_label`), else the row keeps no weight.  Benin's,
#: because its codes moved: size 7 is ``Sans Brassée`` in 2018-19 and ``Très petit`` in
#: 2021-22, and most local units from 200 up were renumbered or bundled (ruling G11, S6).
#: ``translate``, for a ``label`` country only, names codes that moved to another code
#: with the same meaning, per older wave: ``units`` ``{older: table}`` for a local unit
#: whose label moved, read at every size that carries, and ``pairs``
#: ``{(older unit, older size): (table unit, table size)}`` for a measure the table wave
#: records as a unit of its own.  Benin's are ruling R-S7 (c), 2026-12-21: 2018-19's
#: ``Tohoungolo`` with 1 and 2 ``brassées`` (sizes 8, 9) is 2021-22's units 217 and 218,
#: and eight local units carry their label to another code.  Both instruments' unit lists
#: print each pair (``Benin/_/CONTENTS.org``), and :func:`check_nsu_translation` holds
#: each entry to the two files' labels every time a wave reads it.  Not translated:
#: ``Sans brassée`` (size 7), which 2021-22's list prints as unit 216, recorded on no
#: row and weighed by no key; size 98 ``Autre taille``; the finger sizes; bundles.
NSU_TABLES = {
    "Benin": dict(table="ehcvm_nsu_nat_ben2021.dta", product="produitID", unit="uniteID",
                  size="tailleID", weight="poids", year=None, names=None, per_kg=1.0,
                  unit_codes="label",
                  translate={"2018-19": dict(
                      units={216: 211, 240: 210, 224: 228, 232: 207, 236: 205, 209: 222,
                             243: 224, 222: 229},
                      pairs={(146, 8): (217, 0), (146, 9): (218, 0)})},
                  sources={"2018-19": "s07b_me_ben2018.dta",
                           "2021-22": "s07b_me_ben2021.dta"}),
    "Burkina_Faso": dict(table="Panel/ehcvm_nsu_bfa2021.dta", product="codpr", unit="uniteID",
                         size="tailleID", weight="poids_moyen", year=None, names=None,
                         per_kg=1000.0, unit_codes="code",
                         sources={"2018-19": "s07b_me_bfa2018.dta",
                                  "2021-22": "Panel/s07b_me_bfa2021.dta"}),
    "Mali": dict(table="ehcvm_nsu_mli2021.dta", product="produitID", unit="uniteID",
                 size="tailleID", weight="poids", year=None, names=None, per_kg=1000.0,
                 unit_codes="code",
                 sources={"2018-19": "s07b_me_mli2018.dta",
                          "2021-22": "s07b_me_mli2021.dta"}),
    "Niger": dict(table="ehcvm_nsu_ner2021.dta", product="produit", unit="unite",
                  size="taille", weight="mu", year="annee", names=None, per_kg=1000.0,
                  unit_codes="code",
                  sources={"2018-19": "s07b_me_ner2018.dta",
                           "2021-22": "s07b_me_ner2021.dta"}),
    "Senegal": dict(table="ehcvm_nsu_sen2021_nat.dta", product="produitID", unit="uniteID",
                    size="tailleID", weight="poids", year=None, names="produitNom",
                    per_kg=1000.0, unit_codes="code",
                    sources={"2018-19": "s07b_me_sen2018.dta",
                             "2021-22": "s07b_me_sen2021.dta"}),
}

#: How a row's product found its table weight.  ``code``: 2021-22, whose codes are the
#: table's.  The rest are 2018-19's label tiers, tried in this order: ``label``, the
#: wave's label equals the table's or 2021-22's label for a table code, up to spelling;
#: ``harmonized``, the two meet through the country's ``harmonize_food``; ``parts``, the
#: label lists goods the instrument later split (``Aubergine, Courge/Courgette``), and
#: reads all of them; ``stem``, they agree before the first ``(``, ``,`` or ``/``, which
#: is what truncated labels need (Mali's ``Cube alimentaire (Maggi, Ju``).
NSU_JOIN_TIERS = ("code", "label", "harmonized", "parts", "stem")

#: A label whose parts are not separated by punctuation.  One entry, large enough to
#: name: sugar is 5,865 of Burkina Faso's and 6,547 of Mali's 2018-19 consumed rows.
_NSU_BUNDLES = {"sucre poudre ou morceaux": ("sucre poudre", "sucre morceaux",
                                              "sucre en poudre", "sucre en morceaux")}


class UnitWeightJoinError(Exception):
    """The wide ``food_acquired`` frame is not the source file, row for row.

    Subclasses ``Exception`` for the reason :class:`UnitSizeLabelError` does:
    the derived-table paths catch ``RuntimeError`` / ``ValueError`` /
    ``KeyError`` and would quietly retry another build.
    """


class UnitCodeTranslationError(Exception):
    """A ``translate`` entry of :data:`NSU_TABLES` does not name the same measure in the
    two waves' files, or would re-key a code that already reads the table by label.

    Subclasses ``Exception`` for the reason :class:`UnitWeightJoinError` does.
    """


class StatedLabelOverruledWarning(UserWarning):
    """A unit-weight table disagrees with the mass a unit's own label states.

    ``survey_kg`` outranks ``metric`` in the food ladder, so nothing else reports
    this: ``transformations.StatedVsInferredKgWarning`` compares a label with an
    INFERRED factor.  Raised when the wave builds, so a warm read does not repeat
    it; the same comparison stays available as ``stated_kg`` beside
    ``nsu_kg_per_unit`` in ``Country(c).derivation_inputs(key)``.
    """


#: How far a table weight may sit from a label's stated mass before the build says
#: so.  Senegal's ``Paquet (250 g)`` sat at 10x until issue 2163 (2026-12-18) served
#: it as plain ``Paquet``; every other stated size in the four tables sits within 2x
#: at the median.
STATED_LABEL_TOLERANCE = 2.0

#: The stated masses and volumes in the four countries' unit labels.  A copy of the
#: part of ``transformations._EXPLICIT_METRIC_PATTERNS`` they need, for the reason
#: :data:`_EXACT_METRIC_LABELS` is a copy; ``tests/test_ehcvm_unit_weights.py`` fails
#: if it reads any of those labels differently from ``_parse_explicit_metric``.
_STATED_QUANTITY = re.compile(
    r"(?<![\d.,])(\d+(?:,\d+)?)\s*"
    r"(kilogrammes?|kilograms?|kgs?|grammes?|grams?|gms?|grs?|g|centilitres?|cl|"
    r"millilitres?|ml|litres?|liters?|ltrs?|lts?|l)\b", re.IGNORECASE)
_STATED_SCALE = (("k", 1.0), ("gr", 1e-3), ("gm", 1e-3), ("g", 1e-3), ("c", 1e-2),
                 ("m", 1e-3), ("l", 1.0))


def _stated_kg(label) -> float:
    """The kilograms (or litres) a served unit label states, else NaN."""
    if not isinstance(label, str):
        return np.nan
    m = _STATED_QUANTITY.search(label)
    if m is None:
        return np.nan
    unit = m.group(2).lower()
    scale = next(v for k, v in _STATED_SCALE if unit.startswith(k))
    return float(m.group(1).replace(",", ".")) * scale


def _report_overruled_labels(country: str, wave: str, labels, factor) -> None:
    """Warn where a table weight sits far from the mass the row's label states."""
    frame = pd.DataFrame({"u": np.asarray(labels, dtype=object),
                          "factor": np.asarray(factor, dtype=float)}).dropna()
    frame["stated"] = frame["u"].map(_stated_kg)
    frame = frame[frame["stated"] > 0]
    if frame.empty:
        return
    ratio = frame["factor"] / frame["stated"]
    wide = (ratio > STATED_LABEL_TOLERANCE) | (ratio < 1 / STATED_LABEL_TOLERANCE)
    if not wide.any():
        return
    by_unit = pd.DataFrame({"u": frame["u"], "wide": wide, "ratio": ratio}).groupby("u").agg(
        rows=("wide", "size"), wide=("wide", "sum"), median=("ratio", "median"))
    by_unit = by_unit[by_unit["wide"] > 0].sort_values("wide", ascending=False)
    text = "; ".join(f"{u!r} {int(r.wide):,} of {int(r.rows):,} rows, median table / label "
                     f"{r['median']:.2f}" for u, r in by_unit.iterrows())
    warnings.warn(StatedLabelOverruledWarning(
        f"{country} {wave}: the unit-weight table overrules a stated label by more than "
        f"{STATED_LABEL_TOLERANCE:g}x: {text}.  The table is served; compare stated_kg "
        f"with nsu_kg_per_unit in derivation_inputs (GH #1452)."), stacklevel=3)


def nsu_derivation_key(country: str) -> str:
    """``'<country>::food_acquired::nsu-national-unit-weight'``."""
    if country not in NSU_COUNTRIES:
        raise ValueError(f"{country!r} uses no EHCVM unit-weight table. Supported countries are {NSU_COUNTRIES}")
    return f"{country}::food_acquired::{NSU_DERIVATION_NAME}"


def nsu_unit_weights(table: pd.DataFrame, *, product: str, unit: str, size: str,
                     weight: str, year: str | None = None, per_kg: float = 1000.0) -> pd.Series:
    """Kilograms per unit, indexed ``(product, unit, size)`` by numeric code.

    ``table`` is the file read with ``convert_categoricals=False``.  A key's
    weight is the MEDIAN of its positive rows across the table, in grams over
    1000: one number per key, from however many strata the table has.  A
    duplicated (key, stratum) cell (34 in Burkina Faso, 10 in Mali, and the two
    rows of each disagree) simply contributes both rows.

    ``year`` names a column for a table that holds several rounds' weighings
    (Niger's ``annee``): a key's weight then comes from its latest year only.

    ``per_kg`` is the units of ``weight`` in a kilogram: 1000 for the grams of every table
    but Benin's, which is in kilograms.
    """
    if year is not None:
        tab = table[[product, unit, size, weight, year]].copy()
    else:
        tab = table[[product, unit, size, weight]].copy()
    w = pd.to_numeric(tab[weight], errors="coerce")
    keep = (w > 0) & tab[[product, unit, size]].notna().all(axis=1)
    tab = tab[keep].assign(**{weight: w[keep].astype(float)})
    for col in (product, unit, size):
        tab[col] = tab[col].astype(float).astype("int64")
    keys = [product, unit, size]
    if year is not None:
        latest = tab.groupby(keys)[year].transform("max")
        tab = tab[tab[year] == latest]
    out = tab.groupby(keys)[weight].median() / per_kg
    out.index.names = ["product", "unit", "size"]
    return out.rename("kg_per_unit")


def derive_nsu_kg_factor(product, unit, size, served_unit, weights: pd.Series) -> np.ndarray:
    """Kilograms per unit for each row, from the survey's own table; NaN otherwise.

    ``product``, ``unit`` and ``size`` are the row's numeric ``s07bq01``,
    ``s07bq03b`` and ``s07bq03c``; ``served_unit`` the bare ``u`` label the
    Country API serves for its unit; ``weights`` is :func:`nsu_unit_weights`.

    NaN -- and so the inferred ladder -- where the table has no row for the key
    or a code is missing, and where the served unit is an exact metric label
    (``Kg``, ``Litre``), whose kilograms the label states.  The served
    ``Quantity_kg`` is this factor times the row's own quantity
    (``food_acquired_to_canonical``'s ``kg_factor``), for each acquisition
    source separately, so it sums like the quantity it was built from.

    No options, by design (``SkunkWorks/derived_values.org``).  A user who
    wants a stratum's cell or a different column calls
    ``Country(c).derivation_inputs(key)`` and re-derives.
    """
    codes = [pd.to_numeric(pd.Series(np.ravel(x)), errors="coerce").fillna(-1)
             .astype("int64").to_numpy() for x in (product, unit, size)]
    found = weights.reindex(pd.MultiIndex.from_arrays(codes)).to_numpy(dtype=float)
    labels = pd.Series(np.ravel(served_unit), dtype=object)
    metric = labels.map(lambda s: isinstance(s, str)
                        and s.strip().lower() in _EXACT_METRIC_LABELS).to_numpy(dtype=bool)
    return np.where(metric, np.nan, found)


def _label_text(value):
    """A label with its mojibake and its code prefix repaired, or ``None``."""
    if not isinstance(value, str):
        return None
    text = value.replace("&nbsp;", " ").replace("\u00c5__", "oe").strip()
    try:
        text = text.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        pass
    for mark in ("\u0153", "\u0152", "\x9c", "\x8c"):
        text = text.replace(mark, "oe")
    return _SIZE_CODE_PREFIX.sub("", text).strip() or None


def _label_key(value):
    """:func:`_label_text` without accents, case or punctuation, or ``None``."""
    text = _label_text(value)
    if text is None:
        return None
    text = "".join(ch for ch in unicodedata.normalize("NFKD", text)
                   if not unicodedata.combining(ch))
    return re.sub(r"[^a-z0-9]+", " ", text.lower()).strip() or None


def _label_stem(value):
    """The key of a label's text before its first ``(``, ``,`` or ``/``."""
    text = _label_text(value)
    return None if text is None else _label_key(re.split(r"[(,/]", text, maxsplit=1)[0])


def _label_parts(value) -> list:
    """The keys of the goods a label lists: its text outside parentheses, split on
    ``,`` and ``/``.  Empty for a label that lists one good."""
    text = _label_text(value)
    if text is None:
        return []
    bundled = _NSU_BUNDLES.get(_label_key(text))
    if bundled:
        return list(bundled)
    parts = re.split(r"[,/]", re.sub(r"\(.*?(\)|$)", " ", text))
    keys = [_label_key(part) for part in parts]
    keys = [key for key in keys if key]
    return keys if len(keys) > 1 else []


def nsu_product_crosswalk(wave_labels: dict, table_labels: dict, harmonize=None) -> pd.DataFrame:
    """Which table products each of a wave's product codes reads, joined by LABEL.

    ``wave_labels`` is ``{code: label}`` for the wave's ``s07bq01``; ``table_labels``
    ``{table code: labels}``, every spelling known for that code; ``harmonize``
    ``{label key: preferred label}``, the country's ``harmonize_food``.  Returns one row
    per (``wave_code``, ``table_code``) pair with the ``tier`` it was found on
    (:data:`NSU_JOIN_TIERS`).  A code's first tier with any match wins, and several
    matching table codes are all kept: 2018-19's ``Sucre (poudre ou morceaux)`` reads both
    of 2021-22's sugars.

    The codes themselves are never compared.  That is the point: 118 is ``Sel`` in Niger's
    2018-19 file and ``Pate d'arachide`` in the table.
    """
    harmonize = harmonize or {}

    def preferred(label):
        return harmonize.get(_label_key(label), label)

    def by_label(label):
        return [_label_key(label)]

    def by_harmonized(label):
        return [_label_key(preferred(label))]

    def by_stem(label):
        return [_label_stem(label), _label_stem(preferred(label))]

    rows = []
    for tier, keys_of in (("label", by_label), ("harmonized", by_harmonized),
                          ("parts", by_label), ("stem", by_stem)):
        index: dict = {}
        for code, labels in table_labels.items():
            for label in labels:
                # A part names a good as the table does, or its stem: 2021-22's own
                # label for aubergine is the truncated ``Aubergine,``.
                for key in keys_of(label) + ([_label_stem(label)] if tier == "parts" else []):
                    if key:
                        index.setdefault(key, set()).add(code)
        done = {r[0] for r in rows}
        for code, label in wave_labels.items():
            if code in done:
                continue
            if tier == "parts":
                hits = set().union(*[index.get(key, set()) for key in _label_parts(label)] or [set()])
                rows.extend((code, hit, tier) for hit in sorted(hits))
                continue
            for key in keys_of(label):
                hits = index.get(key or "", ())
                if hits:
                    rows.extend((code, hit, tier) for hit in sorted(hits))
                    break
    return pd.DataFrame(rows, columns=["wave_code", "table_code", "tier"])


def nsu_codes_read_by_label(older: dict, table: dict, serve=None) -> frozenset:
    """The unit or size codes an older wave may read a table by: those whose label is
    the table wave's, up to spelling (:func:`_label_key`).

    ``older`` and ``table`` are ``{code: label}`` for one variable, ``s07bq03b`` or
    ``s07bq03c``, in the older wave's source and in the table wave's.  ``serve`` takes a
    list of labels and returns the ones the Country API serves for them, so a unit is
    compared as served (Benin's ``u`` table makes 2021-22's ``Tongolo`` 2018-19's
    ``Tohoungolo``).  A code with no label goes to ``serve`` as its number, which a
    ``u`` table may name (Benin's 2021-22 ``102``, ``Alvéole/Plateau``).  A code still
    without a label on either side does not carry: with no label there is no match.
    Nothing is translated: a label that moved to another code is not followed there.
    """
    codes = sorted({int(c) for c in older} | {int(c) for c in table})

    def keyed(labels):
        labels = {int(c): lab for c, lab in labels.items()}
        raw = [labels.get(c, str(c)) for c in codes]
        served = list(serve(raw)) if serve is not None and raw else raw
        keys = {}
        for code, label in zip(codes, served):
            key = _label_key(label)
            keys[code] = None if key is None or key == str(code) else key
        return keys

    a, b = keyed(older), keyed(table)
    return frozenset(c for c in codes if a[c] is not None and a[c] == b[c])


def check_nsu_translation(translate: dict, older: dict, table: dict, *, serve=None) -> dict:
    """``translate`` (one wave's entry of ``NSU_TABLES[c]['translate']``), checked against
    the two waves' value labels, and returned with integer codes.

    ``older`` and ``table`` are ``{variable: {code: label}}`` for the older wave's source
    and the table wave's.  A ``units`` entry ``{o: n}`` needs ``s07bq03b`` label ``o`` in the
    older wave to be label ``n`` in the table wave, up to spelling (:func:`_label_key`).  A
    ``pairs`` entry ``{(u, z): (n, m)}`` requires the full label of unit ``n`` to combine the
    table wave's unit ``u`` and the older wave's size ``z``, as 2021-22's ``tongolo avec 1
    brassée`` (217) names ``Tongolo`` (146) and 2018-19's size 8, ``Avec 1 Brassée``.  The
    base unit must carry between the two waves under the same label comparison as
    :func:`nsu_codes_read_by_label`. A combined unit is read at the single size
    (code zero). The targets must be distinct. Any other
    entry raises :class:`UnitCodeTranslationError`: a code that moves again, or a
    translation the files do not support, is refused rather than read.
    """
    units = {int(o): int(n) for o, n in (translate.get("units") or {}).items()}
    pairs = {(int(o[0]), int(o[1])): (int(n[0]), int(n[1]))
             for o, n in (translate.get("pairs") or {}).items()}
    if len(set(units.values())) != len(units) or len(set(pairs.values())) != len(pairs) \
            or set(units.values()) & {n for n, _ in pairs.values()}:
        raise UnitCodeTranslationError(f"two older codes read one table code: {units} {pairs}")
    u_old = {int(c): v for c, v in older.get("s07bq03b", {}).items()}
    u_new = {int(c): v for c, v in table.get("s07bq03b", {}).items()}
    z_old = {int(c): v for c, v in older.get("s07bq03c", {}).items()}
    for o, n in units.items():
        a, b = _label_key(u_old.get(o)), _label_key(u_new.get(n))
        if a is None or a != b:
            raise UnitCodeTranslationError(
                f"unit {o} ({u_old.get(o)!r}) is not the table wave's {n} ({u_new.get(n)!r})")
    z_new = {int(c): v for c, v in table.get("s07bq03c", {}).items()}
    base_units = nsu_codes_read_by_label(u_old, u_new, serve) if pairs else ()
    for (u, z), (n, m) in pairs.items():
        if (u not in u_old or u not in u_new or u not in base_units
                or m != 0 or _label_key(z_new.get(m)) != "unite de taille unique"):
            raise UnitCodeTranslationError(
                f"unverified base unit or destination size for {(u, z)} to {(n, m)}")
        whole = _label_key(u_new.get(n))
        base = _label_key(u_new.get(u))
        size = _label_key(z_old.get(z))
        if not base or not size or whole != f"{base} {size}":
            raise UnitCodeTranslationError(
                f"unit {u} at size {z} ({u_new.get(u)!r}, {z_old.get(z)!r}) is not the "
                f"table wave's unit {n} ({u_new.get(n)!r})")
    return dict(units=units, pairs=pairs)


def nsu_codes_translated(weights: pd.Series, translate: dict, sizes) -> pd.Series:
    """The table keys an older wave reads through a code that moved, re-keyed on the
    older wave's codes.

    ``weights`` is indexed ``(product, unit, size)`` in the TABLE's codes; ``translate`` is
    :func:`check_nsu_translation`'s result; ``sizes`` the size codes that carry by label.
    A ``units`` entry ``{o: n}`` re-keys every key on table unit ``n`` at a carried size to
    unit ``o``; a ``pairs`` entry ``{(u, z): (n, m)}`` re-keys the keys at exactly
    ``(n, m)`` to ``(u, z)``.  One pass from the table's codes, so a chain (2018-19's 209
    is 2021-22's 222, whose 2018-19 code reads 229) moves each key once.
    """
    idx = weights.index
    unit = idx.get_level_values("unit").to_numpy()
    size = idx.get_level_values("size").to_numpy()
    to_unit = np.full(len(idx), -1, dtype="int64")
    to_size = np.full(len(idx), -1, dtype="int64")
    back = {n: o for o, n in translate.get("units", {}).items()}
    hit = np.isin(unit, list(back)) & np.isin(size, list(sizes))
    to_unit[hit] = [back[int(v)] for v in unit[hit]]
    to_size[hit] = size[hit]
    for (u, z), (n, m) in translate.get("pairs", {}).items():
        at = (unit == n) & (size == m)
        to_unit[at], to_size[at] = u, z
    keep = to_unit >= 0
    out = weights[keep].copy()
    out.index = pd.MultiIndex.from_arrays(
        [idx.get_level_values("product")[keep], to_unit[keep], to_size[keep]],
        names=idx.names)
    return out


def nsu_rows_translated(unit, size, translate: dict, sizes) -> np.ndarray:
    """Whether each row's ``(unit, size)`` codes read the table through ``translate``
    (:func:`nsu_codes_translated`, from the older wave's side)."""
    unit = pd.to_numeric(pd.Series(unit), errors="coerce").to_numpy(dtype=float)
    size = pd.to_numeric(pd.Series(size), errors="coerce").to_numpy(dtype=float)
    out = np.isin(unit, list(translate.get("units", {}))) & np.isin(size, list(sizes))
    for (u, z) in translate.get("pairs", {}):
        out |= (unit == u) & (size == z)
    return out


def _nsu_codes_carried(country: str, wave: str) -> tuple:
    """``(units, sizes, moved)``: :func:`nsu_codes_read_by_label` for one older wave's
    ``s07bq03b`` and ``s07bq03c``, from the two sources' value labels, and the wave's
    ``translate`` entry checked against the same labels (:func:`check_nsu_translation`;
    empty where it has none).  The 2021-22 SOURCE's labels stand for the table's: the
    table's own file labels no unit, and the sizes it labels are the source's (Benin,
    measured 2026-12-20)."""
    from .local_tools import get_categorical_mapping
    from .paths import countries_root

    spec = NSU_TABLES[country]
    root = countries_root() / country
    older = get_categorical_mapping(str(root / wave / "Data" / spec["sources"][wave]))
    own = get_categorical_mapping(
        str(root / NSU_TABLE_WAVE / "Data" / spec["sources"][NSU_TABLE_WAVE]))

    def serve(values):
        return served_unit_labels(country, values)

    units = nsu_codes_read_by_label(older.get("s07bq03b", {}), own.get("s07bq03b", {}), serve)
    sizes = nsu_codes_read_by_label(older.get("s07bq03c", {}), own.get("s07bq03c", {}))
    translate = (spec.get("translate") or {}).get(wave)
    moved = check_nsu_translation(translate, older, own, serve=serve) if translate else {}
    return units, sizes, moved


def _nsu_walk(country: str, wave: str, tab: pd.DataFrame) -> pd.DataFrame:
    """:func:`nsu_product_crosswalk` for one older wave, from the files' own labels.

    ``tab`` is the country's table as read.  ``tests/test_ehcvm_unit_weights.py`` pins
    what this returns outside the ``label`` tier: those rows depend on the country's
    ``harmonize_food``, so a later fold there moves kilograms here.
    """
    from .country import Country, _categorical_key_column
    from .local_tools import get_categorical_mapping
    from .paths import countries_root

    spec = NSU_TABLES[country]
    root = countries_root() / country
    table_path = root / NSU_TABLE_WAVE / "Data" / spec["table"]
    wave_labels = get_categorical_mapping(str(root / wave / "Data" / spec["sources"][wave]))["s07bq01"]
    wave_labels = {int(c): lab for c, lab in wave_labels.items()}
    own = get_categorical_mapping(str(root / NSU_TABLE_WAVE / "Data" / spec["sources"][NSU_TABLE_WAVE]))["s07bq01"]
    table_labels: dict = {}
    for code in tab[spec["product"]].dropna().astype(float).astype("int64").unique():
        table_labels[int(code)] = [own.get(int(code))]
    if spec["names"] is not None:
        for code, name in zip(tab[spec["product"]].astype(float).astype("int64"), tab[spec["names"]]):
            table_labels[int(code)].append(name)
    else:
        named = get_categorical_mapping(str(table_path)).get(spec["product"], {})
        for code, name in named.items():
            if int(code) in table_labels:
                table_labels[int(code)].append(name)
    food = Country(country).categorical_mapping.get("harmonize_food")
    harmonize = {}
    if food is not None:
        key = _categorical_key_column(food)
        harmonize = {_label_key(a): b for a, b in zip(food[key], food["Preferred Label"])
                     if _label_key(a) and isinstance(b, str) and b.strip()}
    return nsu_product_crosswalk(wave_labels, table_labels, harmonize)


_BENIN_NATIONAL_FIELDS = ("produitID", "uniteID", "tailleID", "poids")


def _national_cells(tab: pd.DataFrame, weights: pd.Series) -> pd.DataFrame:
    """Benin has a single national record for each product, unit and size."""
    fields = list(_BENIN_NATIONAL_FIELDS)
    cells = tab[fields].copy()
    cells.index = pd.MultiIndex.from_frame(cells[fields[:3]], names=weights.index.names)
    return cells.reindex(weights.index)


def _attach_national_cells(raw, cells, walk=None):
    """Trace a match to its actual national records in product order.

    The index of cells uses the survey wave's unit/size codes and the
    table's product. The four columns keep the national file's own codes
    and weights. A median across products has several contributors.
    """
    native = list(_BENIN_NATIONAL_FIELDS)
    if walk is not None:
        cells = cells.reset_index().merge(walk, left_on="product", right_on="table_code")
        cells = cells.set_index(["wave_code", "unit", "size"])[native]
    cells = cells.sort_values("produitID", kind="stable")
    records = cells.groupby(level=[0, 1, 2], sort=False)[native].agg(tuple)
    keys = pd.MultiIndex.from_frame(raw[["s07bq01", "s07bq03b", "s07bq03c"]])
    return raw.assign(**{c: records[c].reindex(keys).to_numpy() for c in native})


def _nsu_read(country: str, wave: str, *, trace_benin=False):
    """The source with its codes, and the weights keyed on THIS wave's product codes.

    Returns ``(raw, weights, years, tiers)``.  ``weights`` is :func:`nsu_unit_weights`,
    with the product level translated by :func:`nsu_product_crosswalk` where the wave is
    not the table's own; a code reading several table products takes the median of their
    weights.  Where the country's ``unit_codes`` is ``label`` (:data:`NSU_TABLES`), an
    older wave keeps only the keys whose unit and size codes carry
    (:func:`_nsu_codes_carried`), plus those its ``translate`` entry re-keys onto codes
    that moved (:func:`nsu_codes_translated`); a row on any other code finds no
    weight.  ``years`` is
    the same shape, the year of the latest weighing behind it, or ``None``.  ``tiers`` is
    ``{wave code: tier}``, empty on the table's own wave. The optional Benin trace
    attaches the contributing national cells to the raw records for the inputs API.
    """
    from .local_tools import get_dataframe
    from .paths import countries_root

    spec = NSU_TABLES[country]
    root = countries_root() / country
    raw = get_dataframe(root / wave / "Data" / spec["sources"][wave], convert_categoricals=False)
    table_path = root / NSU_TABLE_WAVE / "Data" / spec["table"]
    tab = get_dataframe(table_path, convert_categoricals=False)
    keyed = dict(product=spec["product"], unit=spec["unit"], size=spec["size"],
                 weight=spec["weight"], year=spec["year"], per_kg=spec["per_kg"])
    # The national file gives one value for each key. Check it before
    # any reduction so that builds and provenance reject the same errors.
    if country == "Benin" and tab.duplicated([spec["product"], spec["unit"], spec["size"]]).any():
        raise UnitWeightJoinError("Benin national weights require a unique key")
    weights = nsu_unit_weights(tab, **keyed)
    if trace_benin:
        cells = _national_cells(tab, weights)
    years = None
    if spec["year"] is not None:
        good = tab[pd.to_numeric(tab[spec["weight"]], errors="coerce") > 0].dropna(
            subset=[spec["product"], spec["unit"], spec["size"]])
        years = good.assign(**{c: good[c].astype(float).astype("int64")
                               for c in (spec["product"], spec["unit"], spec["size"])}
                            ).groupby([spec["product"], spec["unit"], spec["size"]])[spec["year"]].max()
        years.index.names = weights.index.names
    if wave == NSU_TABLE_WAVE:
        if trace_benin:
            raw = _attach_national_cells(raw, cells)
        return raw, weights, years, {}

    walk = _nsu_walk(country, wave, tab)
    if spec.get("unit_codes", "code") == "label":
        units, sizes, moved = _nsu_codes_carried(country, wave)

        def carried(series):
            idx = series.index
            kept = series[idx.get_level_values("unit").isin(units)
                          & idx.get_level_values("size").isin(sizes)]
            if not moved:
                return kept
            extra = nsu_codes_translated(series, moved, sizes)
            clash = kept.index.intersection(extra.index)
            if len(clash):
                raise UnitCodeTranslationError(
                    f"{country} {wave}: {len(clash)} keys read the table both by label and "
                    f"through a translation, e.g. {list(clash[:3])}")
            return pd.concat([kept, extra])
        weights = carried(weights)
        if trace_benin:
            raw = _attach_national_cells(raw, carried(cells), walk)
        years = None if years is None else carried(years)

    def translate(series, how):
        frame = series.rename("value").reset_index().merge(
            walk, left_on="product", right_on="table_code")
        out = getattr(frame.groupby(["wave_code", "unit", "size"])["value"], how)()
        out.index.names = ["product", "unit", "size"]
        return out

    return (raw, translate(weights, "median").rename("kg_per_unit"),
            None if years is None else translate(years, "max"),
            dict(zip(walk["wave_code"], walk["tier"])))


def _served_labels(country: str, df_u, decode=None) -> pd.Series:
    """The bare ``u`` the Country API serves for each row's raw label."""
    u = pd.Series(np.asarray(df_u, dtype=object))
    if decode is not None:
        u = u.map(lambda v: decode(v) if isinstance(v, str) else v)
    uniq = pd.unique(u.dropna().to_numpy())
    return u.map(dict(zip(uniq, served_unit_labels(country, uniq))))


def _nsu_factor(df: pd.DataFrame, country: str, wave: str, decode=None) -> np.ndarray:
    """:func:`derive_nsu_kg_factor` for each row of the wide frame ``df``.

    The wide frame carries value LABELS and they are not what the table is keyed on, so
    the unit and size come as CODES, and on the table's own wave the product too, read
    from the source itself.  That read is matched to ``df`` by position, which holds only
    if ``df`` is still the file row for row, so it is checked on two of the file's
    columns and refused otherwise.
    """
    raw, weights, _, _ = _nsu_read(country, wave)
    source = NSU_TABLES[country]["sources"][wave]
    for mine, theirs in (("Quantity", "s07bq03a"), ("LastPurchaseValue", "s07bq08")):
        a = pd.to_numeric(df[mine], errors="coerce").to_numpy(dtype=float)
        b = pd.to_numeric(raw[theirs], errors="coerce").to_numpy(dtype=float)
        if not np.array_equal(a, b, equal_nan=True):
            raise UnitWeightJoinError(
                f"{country} {wave}: the wide food_acquired frame is not {source} "
                f"row for row ({mine} != {theirs}), so its codes cannot be read "
                f"by position")
    labels = _served_labels(country, df.index.get_level_values("u"), decode)
    factor = derive_nsu_kg_factor(raw["s07bq01"], raw["s07bq03b"], raw["s07bq03c"],
                                  labels, weights)
    _report_overruled_labels(country, wave, labels, factor)
    return factor


def food_acquired_with_unit_weights(df: pd.DataFrame, key: str, *, wave: str,
                                    drop_columns=("visit",), decode=None) -> pd.DataFrame:
    """:func:`food_acquired_ehcvm` with a per-row ``Quantity_kg`` from the table.

    ``key`` is the wave's #876 key.  Rows that get kilograms also carry
    :func:`nsu_derivation_key` in ``Derivation``, joined to any key already
    there (``+``), on all three acquisition sources.  Everything else about the
    frame is what :func:`food_acquired_ehcvm` returns.

    A row whose canonical key is duplicated here keeps ``Quantity_kg`` NA and no
    new key: see the module docstring.  It needs no reducer, and it means no
    served kilogram is touched by the core collapse that follows.
    """
    from .derivations import union_keys

    country = _country_of(key)
    factor = _nsu_factor(df, country, wave, decode=decode)
    out = food_acquired_ehcvm(df.assign(kg_factor=factor), key,
                              drop_columns=drop_columns, decode=decode)
    kg = pd.to_numeric(out["Quantity_kg"], errors="coerce").to_numpy(dtype=float)
    kg = np.where(out.index.duplicated(keep=False), np.nan, kg)
    out["Quantity_kg"] = kg

    weight_key = nsu_derivation_key(country)
    current = out[DERIVATION_COLUMN].astype(object)
    joined = {v: union_keys([v, weight_key]) for v in current.dropna().unique()}
    stamped = current.map(joined).where(current.notna(), weight_key)
    out[DERIVATION_COLUMN] = pd.Series(
        np.where(np.isfinite(kg), stamped.to_numpy(dtype=object),
                 current.to_numpy(dtype=object)),
        index=out.index, dtype="string")
    return out


def _extracted_units(country: str, wave: str, quantity) -> np.ndarray:
    """``u`` for each source row, as the wave's own extraction hands it to the hook.

    The wave's declared ``u`` (its ``mappings:`` included), read by the same grabber
    as the table, with the served index rewrites (Niger's mojibake) applied.  Not
    :func:`inputs_last_purchase`, which every EHCVM country reads and which holds the
    unit as a raw answer.  ``quantity`` is the source's ``s07bq03a``, and a read that
    is not the file row for row is refused, as the hook's is.
    """
    from .country import Country
    from .local_tools import df_data_grabber

    wave_obj = Country(country)[wave]
    spec = dict(wave_obj.resources["food_acquired"])
    spec["idxvars"] = {k: v for k, v in spec["idxvars"].items() if k == "u"}
    spec["myvars"] = {"s07bq03a": "s07bq03a"}
    mapping = wave_obj.column_mapping("food_acquired", spec)
    mapping.pop("df_edit", None)
    (filename, cols), = mapping.items()
    frame = df_data_grabber(str(wave_obj.file_path / "Data" / filename),
                            cols["idxvars"], **cols["myvars"])
    read = pd.to_numeric(frame["s07bq03a"], errors="coerce").to_numpy(dtype=float)
    if not np.array_equal(read, quantity, equal_nan=True):
        raise UnitWeightJoinError(
            f"{country} {wave}: the extraction of u is not {filename} row for row")
    return np.asarray(_normalise_index_as_served(frame, wave_obj).index.get_level_values("u"),
                      dtype=object)


def inputs_unit_weight(country: str, wave: str) -> pd.DataFrame:
    """The raw answers and table weight behind one wave's ``Quantity_kg``.

    Indexed ``(t, i, j)`` as the served table is (:func:`inputs_last_purchase`
    supplies the index and the labelled answers), every source row at the INPUT
    grain, with the ORIGINAL section-7B variable names (``s07bq01`` as its numeric
    code, which the labelled ``j`` has already harmonized away), the numeric
    ``unit_code`` and ``size_code`` the join reads, ``nsu_kg_per_unit``: the
    national weight, NaN where the table has none or the served unit is ``Kg`` /
    ``Litre``, ``stated_kg``: the mass the served unit's label states, NaN where
    it states none, and ``nsu_join``: how the product found its weight
    (:data:`NSU_JOIN_TIERS`, NA where it did not).  Where the table holds several
    years (Niger), ``nsu_year`` is the latest behind that weight.  The table's own
    stratum rows are in the file the registry entry names; a user who wants a
    stratum's weight reads it from there. Benin's national fields are tuples
    in ascending product order, with one entry for each national record used.
    When several products match, the median is in ``nsu_kg_per_unit`` and
    the individual masses stay in ``poids``.

    ``nsu_kg_per_unit`` is what :func:`food_acquired_with_unit_weights` read for the
    row, so the served unit comes from the wave's own extraction
    (:func:`_extracted_units`), as the hook's does: a raw label is padded in Mali's
    2018-19 and a bare number in Burkina's, and neither says the unit is ``Kg``.  The
    one row it does not describe is a source row whose canonical key repeats (two
    product codes folded into one ``j``): that row reports its weight here and the
    hook declines to serve it, for the reason in the module docstring.

    Where the country reads an older wave's unit and size codes by label
    (``unit_codes`` in :data:`NSU_TABLES`, Benin's 2018-19), ``nsu_codes_carry`` says
    whether both of the row's codes carry (:func:`_nsu_codes_carried`), and
    ``nsu_codes_translated`` whether they read the table through the wave's
    ``translate`` entry instead (:func:`nsu_rows_translated`).  A row where both are
    False has no ``nsu_kg_per_unit``: its weight is withheld, not missing.
    """
    out = inputs_last_purchase(country, wave)
    out = out[[c for c in NSU_RAW_VARIABLES if c != "s07bq01"]].copy()
    if country == "Benin":
        raw, weights, years, tiers = _nsu_read(country, wave, trace_benin=True)
    else:
        raw, weights, years, tiers = _nsu_read(country, wave)
    source = NSU_TABLES[country]["sources"][wave]
    if len(raw) != len(out):
        raise UnitWeightJoinError(f"{country} {wave}: {len(out)} input rows, {len(raw)} in {source}")
    raw_q = pd.to_numeric(raw["s07bq03a"], errors="coerce").to_numpy(dtype=float)
    if not np.array_equal(pd.to_numeric(out["s07bq03a"], errors="coerce").to_numpy(dtype=float),
                          raw_q, equal_nan=True):
        raise UnitWeightJoinError(f"{country} {wave}: the input frame is not {source} row for row")
    labels = _served_labels(country, _extracted_units(country, wave, raw_q))
    out.insert(0, "s07bq01", raw["s07bq01"].to_numpy())
    out["unit_code"] = raw["s07bq03b"].to_numpy()
    out["size_code"] = raw["s07bq03c"].to_numpy()
    out["nsu_kg_per_unit"] = derive_nsu_kg_factor(
        raw["s07bq01"], raw["s07bq03b"], raw["s07bq03c"], labels.to_numpy(), weights)
    out["stated_kg"] = labels.map(_stated_kg).to_numpy(dtype=float)
    found = out["nsu_kg_per_unit"].notna().to_numpy()
    if country == "Benin":
        for name in _BENIN_NATIONAL_FIELDS:
            out[name] = raw[name].where(found).to_numpy()
    product = pd.to_numeric(raw["s07bq01"], errors="coerce").fillna(-1).astype("int64")
    join = "code" if wave == NSU_TABLE_WAVE else None
    tier = product.map(tiers).to_numpy(dtype=object) if tiers else np.full(len(out), join, dtype=object)
    out["nsu_join"] = pd.Series(np.where(found, tier, None), index=out.index, dtype="string")
    if years is not None:
        codes = pd.MultiIndex.from_arrays(
            [pd.to_numeric(raw[c], errors="coerce").fillna(-1).astype("int64")
             for c in ("s07bq01", "s07bq03b", "s07bq03c")])
        out["nsu_year"] = np.where(found, years.reindex(codes).to_numpy(dtype=float), np.nan)
    if wave != NSU_TABLE_WAVE and NSU_TABLES[country].get("unit_codes", "code") == "label":
        units, sizes, moved = _nsu_codes_carried(country, wave)
        out["nsu_codes_carry"] = (
            pd.to_numeric(raw["s07bq03b"], errors="coerce").isin(units).to_numpy()
            & pd.to_numeric(raw["s07bq03c"], errors="coerce").isin(sizes).to_numpy())
        out["nsu_codes_translated"] = nsu_rows_translated(
            raw["s07bq03b"].to_numpy(), raw["s07bq03c"].to_numpy(), moved, sizes)
    return out


# ---------------------------------------------------------------------------
# crop_production of an EHCVM-2 wave (GH #552; rulings @ligon 2026-11-03)
# ---------------------------------------------------------------------------
#
# EHCVM-2 splits the module EHCVM-1 kept on one line: s16c holds the plot-by-crop
# harvest, and s16d, with no plot, what became of each crop.  Benin, Cote d'Ivoire and
# Guinea-Bissau read as Togo does.  Mali has its own copy of the two functions below,
# in mali.py, and Niger its older rule; neither imports these, so this section is in
# neither's fingerprint.  Check that s16cq16a is filled before assuming a wave is
# like Togo (10,325 of 10,877 rows): Mali's is on 309 of 7,247, which is GH #1437.

#: The canonical structural sentinel for ``plot_id``: the record has no plot by
#: design (lsms_library/data_info.yml, top of file).
FARM_LEVEL = "Farm-level"

_SALE_KEYS = ["i", "crop"]
_SALE_COLUMNS = ["Quantity_sold", "Unit_sold", "Value_sold"]


def hh_crop_records(frame: pd.DataFrame, crop: str = "s16dq01") -> pd.DataFrame:
    """``s16d`` with one record per (grappe, menage, crop), or a refusal.

    The export repeats a crop's record once per harvest line, byte for byte
    (Niger 2021-22, GH #824; Togo 2021-22: 1,111 of 10,325 rows).  A line
    identical to another on every column is the same record, not a second sale.
    A pair that still has two different records is not an artefact of that kind,
    so it raises rather than picking one.
    """
    out = frame[~frame.duplicated(keep="first")]
    if out.duplicated(["grappe", "menage", crop]).any():
        raise ValueError("s16d: two different records for one (household, crop)")
    return out


def is_crop_sale(quantity, value) -> pd.Series:
    """A sale is a record with a positive sold quantity or a positive value."""
    return (pd.to_numeric(quantity, errors="coerce").gt(0)
            | pd.to_numeric(value, errors="coerce").gt(0))


def derive_hh_crop_sale_attachment(harvest: pd.DataFrame, sales: pd.DataFrame,
                                   key: str) -> pd.DataFrame:
    """Place each household-crop sale on the served rows of a wave (option (d)).

    ``harvest`` holds one row per plot-crop harvest record, with ``i``, ``crop`` and
    ``plot_id``.  ``sales`` holds one row per sale, with ``i``, ``crop``,
    ``Quantity_sold``, ``Unit_sold`` and ``Value_sold``; a second sale of one
    (i, crop) raises.

    A sale of an (i, crop) with EXACTLY ONE harvest row goes on that row, in its own
    ``Unit_sold``, and that row alone carries ``key`` in ``Derivation``.  Any other
    sale becomes ONE new row of that (i, crop) with ``plot_id = FARM_LEVEL``, its
    other columns NA; the index value discloses it, so it carries no key.

    No sold quantity or value is split, summed or scaled.  Registered per country as
    ``<country>::crop_production::hh-crop-sale-single-row``.
    """
    if sales.duplicated(_SALE_KEYS).any():
        raise ValueError("crop_production: more than one sale for a (i, crop)")
    lines = harvest.groupby(_SALE_KEYS).size().rename("_lines").reset_index()
    n = sales[_SALE_KEYS].merge(lines, on=_SALE_KEYS, how="left")["_lines"]
    single = n.fillna(0).eq(1).to_numpy()
    served = harvest.merge(sales.loc[single, _SALE_KEYS + _SALE_COLUMNS],
                           on=_SALE_KEYS, how="left", validate="many_to_one",
                           indicator="_attached")
    derivation = pd.Series(pd.NA, index=served.index, dtype="string")
    derivation[served.pop("_attached").eq("both")] = key
    served[DERIVATION_COLUMN] = derivation
    farm = sales.loc[~single, _SALE_KEYS + _SALE_COLUMNS].copy()
    farm["plot_id"] = FARM_LEVEL
    return pd.concat([served, farm], ignore_index=True)


def derive_harvest_to_date(quantity):
    """The identity: a recorded harvest of an unfinished crop, served as recorded.

    The registry is the point.  s16cq16a asks the quantity ALREADY harvested, so on a
    row whose harvest is not finished the served ``Quantity`` covers a part of the
    season under a name that implies all of it.
    """
    return quantity


def _serve_harvest_status(frame: pd.DataFrame, *, labelled_three: bool) -> pd.DataFrame:
    """Expose the paired 16C answers on their own crop lines (GH #2203).

    A label reader returns the numeral itself for an unlabelled code in
    2018–19. Only Niger 2021–22 has a label for 3 in these three sources.
    An unfinished crop (Non) can already have a positive harvest.
    """
    out = frame.drop(columns="finished")
    code = frame["HarvestStatusCode"].astype("Int64")
    label = frame["finished"].astype("string").str.strip()
    if not labelled_three:
        # Some readers return "3" and others "3.0" for the uncoded label.
        label = label.mask(code.eq(3).fillna(False) & label.isin(["3", "3.0"]))
    labels = {1: "Oui", 2: "Non"}
    if labelled_three:
        labels[3] = "Récolte nulle"
    if not label.equals(code.map(labels).astype("string")):
        raise ValueError("crop_production: unexpected section 16C harvest status code and label")
    out["HarvestStatusCode"] = code
    out["HarvestStatus"] = label
    out["HarvestStatusConflict"] = (
        label.eq("Récolte nulle") & out["Quantity"].gt(0).fillna(False)
    ).astype("boolean").where(label.notna())
    return out


def stamp_harvest_to_date(frame: pd.DataFrame, key: str) -> pd.DataFrame:
    """Key the rows with ``finished == 'Non'`` and a recorded ``Quantity``."""
    out = frame.copy()
    out["Quantity"] = derive_harvest_to_date(pd.to_numeric(out["Quantity"], errors="coerce"))
    mask = (out["finished"].astype("string").str.strip().eq("Non").fillna(False).astype(bool)
            & out["Quantity"].notna())
    derivation = out[DERIVATION_COLUMN].astype("string").copy()
    derivation[mask] = pd.array([union_keys((value, key)) for value in derivation[mask]],
                                dtype="string")
    out[DERIVATION_COLUMN] = derivation
    return out


#: What s16d records of a crop, each with its own quantity <var>a and unit <var>b:
#: consumed, given away, sold, in stock.
DISPOSITIONS = ("s16dq02", "s16dq03", "s16dq05", "s16dq13")
#: Optional boolean column of ``dispositions``: True where one of the record's <var>a
#: held a missing-value code that the read decoded (GH #2161).  Its pair gets no total.
CODED_OPERAND = "coded_operand"
#: ``attrs`` key of the counts of pairs refused for a decoded operand (GH #2161).
HARVEST_REFUSED_ATTR = "harvest_from_dispositions_refused"


def harvest_totals(lines: pd.DataFrame, dispositions: pd.DataFrame) -> pd.DataFrame:
    """The (i, crop) pairs whose harvest their dispositions can state, with the sum.

    The EHCVM-2 harvest of Mali and Benin (GH #1437): the instrument sends a finished crop
    to the quantity, and the file lacks it on nearly every finished row.  Mali has its own
    copy of this rule, in mali.py; neither imports the other, so an edit to this one is in
    no Mali fingerprint.  ``lines`` holds the household's s16c rows of the crop: ``i``,
    ``crop``, ``Quantity`` and ``finished``.  ``dispositions`` holds one row per (i, crop),
    with ``<var>a`` and ``<var>b`` for each of :data:`DISPOSITIONS`.  A pair qualifies when

    - every s16c row of it says the harvest is finished: a mixed pair's dispositions cover
      what is harvested so far, and an unanswered row has not said so;
    - no row of it records a quantity: a recorded harvest is never overridden, and a total
      beside it on a Farm-level row would count it twice;
    - its positive dispositions all state one unit: no factor between units exists;
    - none of its dispositions was decoded from a missing-value code (column
      :data:`CODED_OPERAND`, when ``dispositions`` has it): the sum of the others would
      leave out a part the household reported (maintainer ruling 2026-12-21, GH #2161).

    Returns ``Quantity``, ``u`` (the dispositions' own unit label) and ``lines`` (how many
    s16c rows the pair has), indexed by (i, crop).  With :data:`CODED_OPERAND` given,
    ``attrs[HARVEST_REFUSED_ATTR]`` counts the records with a decoded operand and, of
    them, the pairs refused that every other rule admits (each would have served a
    partial total on its one s16c row or on a Farm-level row).
    """
    if dispositions.duplicated(_SALE_KEYS).any():
        raise ValueError("crop_production: more than one s16d record for a (i, crop)")
    long = pd.concat([
        dispositions[_SALE_KEYS].assign(
            quantity=pd.to_numeric(dispositions[f"{var}a"], errors="coerce").astype("float64"),
            unit=dispositions[f"{var}b"].astype("string").str.strip())
        for var in DISPOSITIONS], ignore_index=True)
    long = long[long["quantity"].gt(0)]
    long["unitless"] = long["unit"].isna()
    stated = long.groupby(_SALE_KEYS).agg(Quantity=("quantity", "sum"), u=("unit", "first"),
                                          units=("unit", "nunique"), unitless=("unitless", "any"))
    facts = pd.DataFrame({"i": lines["i"], "crop": lines["crop"],
                          "open": (lines["finished"].astype("string").str.strip().ne("Oui")
                                   .fillna(True).astype(bool)),
                          "recorded": pd.to_numeric(lines["Quantity"], errors="coerce").notna()})
    facts = facts.groupby(_SALE_KEYS).agg(lines=("open", "size"), open=("open", "any"),
                                          recorded=("recorded", "any"))
    pairs = stated.join(facts, how="inner")
    keep = pairs["units"].eq(1) & ~pairs["unitless"] & ~pairs["open"] & ~pairs["recorded"]
    if CODED_OPERAND not in dispositions.columns:
        return pairs.loc[keep, ["Quantity", "u", "lines"]]
    coded = dispositions[CODED_OPERAND].astype("boolean").fillna(False).to_numpy(dtype=bool)
    coded = pd.MultiIndex.from_frame(dispositions.loc[coded, _SALE_KEYS])
    refused = keep & pairs.index.isin(coded)
    out = pairs.loc[keep & ~refused, ["Quantity", "u", "lines"]]
    out.attrs[HARVEST_REFUSED_ATTR] = {
        "records_with_decoded_operand": int(len(coded)),
        "refused": int(refused.sum()),
        "refused_single_line": int((refused & pairs["lines"].eq(1)).sum()),
        "refused_farm_level": int((refused & pairs["lines"].gt(1)).sum()),
    }
    return out


def derive_hh_crop_harvest_total(served: pd.DataFrame, dispositions: pd.DataFrame,
                                 key: str) -> pd.DataFrame:
    """A finished EHCVM-2 harvest the file lacks, from its dispositions (GH #1437).

    ``served`` is what :func:`derive_hh_crop_sale_attachment` returns, with ``finished``
    beside it.  For a pair of :func:`harvest_totals`, ``Quantity`` is the sum of consumed,
    given, sold and in stock, and ``u`` their unit.  It goes where the sale of that pair
    goes: on the single s16c row, or, for two or more rows, on the pair's one Farm-level
    row, created if no sale already made it.  That row carries ``key``.  It is never split
    among plots, and every other row keeps what it had.  A pair refused for a decoded
    operand keeps what it had, and the counts ride on the result's ``attrs``
    (:data:`HARVEST_REFUSED_ATTR`).
    """
    plots = served["plot_id"].ne(FARM_LEVEL).fillna(True).astype(bool)
    totals = harvest_totals(served[plots], dispositions)
    out = served.reset_index(drop=True)
    plots = plots.reset_index(drop=True)
    pair = pd.MultiIndex.from_frame(out[_SALE_KEYS])
    target = ((plots & pair.isin(totals.index[totals["lines"].eq(1)]))
              | (~plots & pair.isin(totals.index[totals["lines"].gt(1)])))
    placed = totals.reindex(pair[target])
    out["Quantity"] = pd.to_numeric(out["Quantity"], errors="coerce").astype("float64")
    out.loc[target, "Quantity"] = placed["Quantity"].to_numpy()
    out["u"] = out["u"].astype("string")
    out.loc[target, "u"] = pd.array(placed["u"].to_numpy(), dtype="string")
    derivation = out[DERIVATION_COLUMN].astype("string").copy()
    derivation[target] = pd.array([union_keys((value, key)) for value in derivation[target]],
                                  dtype="string")
    out[DERIVATION_COLUMN] = derivation
    several = totals[totals["lines"].gt(1)]
    new = several[~several.index.isin(pair[~plots])].reset_index()[_SALE_KEYS + ["Quantity", "u"]]
    new["plot_id"] = FARM_LEVEL
    new[DERIVATION_COLUMN] = key
    result = pd.concat([out, new], ignore_index=True)
    if HARVEST_REFUSED_ATTR in totals.attrs:
        result.attrs[HARVEST_REFUSED_ATTR] = dict(totals.attrs[HARVEST_REFUSED_ATTR])
    return result


# ---------------------------------------------------------------------------
# section 14.05: coping strategies (GH #1562)
# ---------------------------------------------------------------------------
#
# The BUILD-time half of the coping contract (rulings 2026-11-12 and
# 2026-11-13, GH1562).  The read-time half -- fillers served NA, the "did
# nothing" rule, the set derived from positions elsewhere -- is
# lsms_library/coping.py, which build code must never call (it is excluded
# from every fingerprint).  These functions write what the file records and
# nothing more: the read-time rules are applied to the set they write.

#: The served column for the unordered set (canonical ``shocks.HowCopedSet``).
COPING_SET_COLUMN = "HowCopedSet"
#: An EHCVM 2018-19 ``s14q05__N`` cell for an option OFFERED and not chosen.
COPING_GRID_NOT_CHOSEN = 0
#: The cell values that mark an option CHOSEN.  See coping_set_from_grid.
COPING_GRID_CHOSEN = (1, 2, 3)
#: The positions a set-only hook writes, all NA (the paper form asks for up to 3).
COPING_GRID_POSITIONS = 3
#: The release's rank labels of ``s14bq05__N`` (EHCVM 2021-22), and the rank.
COPING_RANK_LABELS = {"Première stratégie": 1, "Deuxième strategie": 2,
                      "Troisième stratégie": 3}
#: The option the 2021-22 release labels Oui/Non instead of with a rank.
COPING_UNRANKED_OPTION = 25
#: Registry name slot of the inferred option-25 position (ruling 2026-11-13).
COPING_AUTRE_RANK_NAME = "code25-rank-inferred"


class CopingGridError(Exception):
    """A coping grid holds a value, or chooses a code, this reading does not cover.

    Not a ValueError/KeyError/RuntimeError: a refused release must fail the
    build loudly, not read as a failed build a fallback may retry.
    """


def coping_autre_rank_key(country: str) -> str:
    """``<country>::shocks::code25-rank-inferred``."""
    return f"{country}::shocks::{COPING_AUTRE_RANK_NAME}"


def _join_coping_labels(labels) -> object:
    picked = sorted(set(labels))
    for label in picked:
        if MULTI_SEP in label:
            raise CopingGridError(
                f"coping label {label!r} contains {MULTI_SEP!r}, the HowCopedSet "
                f"separator")
    return MULTI_SEP.join(picked) if picked else pd.NA


def coping_set_from_grid(df: pd.DataFrame, labels: dict, *, country: str,
                         prefix: str = "Cope") -> pd.DataFrame:
    """``HowCopedSet`` from the EHCVM 2018-19 ``s14q05__N`` grid; no positions.

    The grid has one column per option (``Cope<N>`` in ``data_info.yml``,
    ``s14q05__N`` in the file).  Ruling 2026-11-12: "EHCVM 2018-19 fills the
    set only (not positions) until its order is proven".  So this returns
    ``df`` with the grid columns dropped and ``HowCopedSet`` added -- the
    labels of the CHOSEN options, distinct, sorted, joined with
    ``derivations.MULTI_SEP`` -- and ``HowCoped0..2`` all NA: the positions are
    present, so the served schema does not depend on which waves are asked for
    (an EMPTY answer must carry its required columns, GH #1292), and empty,
    because the grid records no order.  ``HowCopedSet`` is NA where the row
    chose nothing (no follow-up asked).

    Which cell values count as chosen (GH #1562; counts are the audit's, per
    country, ``burst/isa-sm-20261113/reports/1562-coping-audit/out/raw``):

    * NA: the option was not offered (the shock had no follow-up).
    * 0: offered, not chosen.  Every row that has any answer carries 0 on all
      its unchosen options.
    * 1, 2, 3: CHOSEN.  The CAPI form prints 14.05 as "CHOIX MULTIPLE:
      ORDONNE" (CIV-EHCVM1-QNR-MEN-CAPI-VAGUE1.pdf p169), an ordered
      multi-select whose export writes 0 for an unselected option and a
      positive number for a selected one.  The release agrees: every row
      with a positive cell has exactly one 1 (but Guinea-Bissau's 47 (1,1)
      and 5 (1,1,3) rows and Benin's one lone 3); a 3 never stands without a
      1 (but that Benin row); no row has more than three positives, the
      form's "jusqu'a 3 strategies"; and option 26, "Aucune strategie",
      is positive alone (never beside another option) in Burkina, CIV,
      Niger and Togo.  A 3 meaning "not chosen" would sit on many options of
      a row, not on at most one beside a single 1.  2 occurs only on option
      26 (Mali 253 cells, Senegal 26, Benin 1).
    * What a positive value says about ORDER is NOT established: positives
      are {1,3} rather than {1,2}, and 2 appears only on option 26.  That is
      why no position is filled.

    Anything else -- a non-numeric cell, a value outside {0,1,2,3}, a chosen
    code ``labels`` does not name, a label containing the separator --
    raises :class:`CopingGridError`: a different release must be read again,
    not served by a rule written for this one.
    """
    pattern = re.compile(rf"^{re.escape(prefix)}(\d+)$")
    cols = [c for c in df.columns if pattern.match(str(c))]
    if not cols:
        raise CopingGridError(f"{country}: no {prefix}<n> coping grid columns")
    codes = [int(pattern.match(str(c)).group(1)) for c in cols]
    grid = pd.DataFrame({c: pd.to_numeric(df[c].astype(object), errors="coerce")
                         for c in cols}, index=df.index)
    non_numeric = df[cols].notna().to_numpy() & grid.isna().to_numpy()
    if non_numeric.any():
        bad = sorted({str(v) for v in df[cols].to_numpy()[non_numeric]})[:5]
        raise CopingGridError(f"{country}: non-numeric coping grid values {bad}")
    allowed = grid.isna() | grid.isin([COPING_GRID_NOT_CHOSEN, *COPING_GRID_CHOSEN])
    if not allowed.to_numpy().all():
        bad = sorted(set(grid.to_numpy()[~allowed.to_numpy()].tolist()))[:5]
        raise CopingGridError(f"{country}: coping grid values {bad} are outside "
                              f"{{0}} (not chosen) and {COPING_GRID_CHOSEN} (chosen)")
    chosen = grid.isin(COPING_GRID_CHOSEN).to_numpy()
    unnamed = sorted({code for k, code in enumerate(codes)
                      if chosen[:, k].any() and code not in labels})
    if unnamed:
        raise CopingGridError(f"{country}: chosen coping codes {unnamed} have no label")
    names = [labels.get(code) for code in codes]
    sets = [_join_coping_labels(names[k] for k in range(len(codes)) if row[k])
            for row in chosen]
    out = df.drop(columns=cols)
    for k in range(COPING_GRID_POSITIONS):
        out[f"HowCoped{k}"] = pd.array([pd.NA] * len(out), dtype="string")
    out[COPING_SET_COLUMN] = pd.array(sets, dtype="string")
    return out


def derive_coping_autre_rank(held_ranks) -> int:
    """The rank EHCVM 2021-22 option 25 is served at: the least rank no other holds.

    ``s14bq05__25`` ("Autre strategie") carries the Oui/Non label set where the
    other 25 options carry a rank (GH #1556), so its rank is not in the file.
    It takes the least rank in ``1 .. len(held) + 1`` that no ranked strategy
    holds: ranks are otherwise gapless, and Burkina's file, which keeps the
    raw rank of option 25, shows it filling the next one.  Registered per
    country as ``<country>::shocks::code25-rank-inferred`` (ruling 2026-11-13,
    "Keep slot, registered"); the hooks stamp it only where option 25 sits
    beside a ranked strategy -- alone, it is the household's only answer and
    its position is not in doubt.
    """
    held = set(held_ranks)
    return min(set(range(1, len(held) + 2)) - held)


def inputs_coping_autre_rank(country: str, wave: str) -> pd.DataFrame:
    """The raw ``s14bq05__1..26`` answers behind the inferred option-25 positions.

    Re-reads the wave's ``shocks`` file through the wave's own column mapping
    (so ``i`` and ``Shock`` are formatted as served) and returns, at
    ``(t, i, Shock)``, the rows where option 25 says ``Oui`` beside at least
    one ranked strategy -- exactly the rows the hook stamps -- with the
    ORIGINAL variable names and the file's own labels.
    """
    from .country import Country
    from .local_tools import df_data_grabber

    wave_obj = Country(country)[wave]
    info = wave_obj.resources.get("shocks")
    if not info:
        raise ValueError(f"{country}/{wave} declares no shocks in data_info.yml")
    names = [f"s14bq05__{n}" for n in range(1, 27)]
    spec = dict(info)
    spec["idxvars"] = {k: v for k, v in spec["idxvars"].items() if k in ("i", "Shock")}
    spec["myvars"] = {name: name for name in names}
    mapping = wave_obj.column_mapping("shocks", spec)
    mapping.pop("df_edit", None)
    (filename, cols), = mapping.items()
    raw = df_data_grabber(str(wave_obj.file_path / "Data" / filename),
                          cols["idxvars"], **cols["myvars"])
    other = [n for n in names if n != f"s14bq05__{COPING_UNRANKED_OPTION}"]
    ranked = raw[other].isin(list(COPING_RANK_LABELS)).any(axis=1)
    autre = raw[f"s14bq05__{COPING_UNRANKED_OPTION}"].astype(object).eq("Oui")
    raw = raw[(ranked & autre).to_numpy()].reset_index()
    raw["t"] = wave
    raw = raw.set_index(["t", "i", "Shock"])[names]
    return _normalise_index_as_served(raw, wave_obj)


# ---------------------------------------------------------------------------
# plot_inputs: a household organic total of 98 under corralling (GH #2343)
# ---------------------------------------------------------------------------
#
# Every EHCVM-2 (2021-22) household form prints, at the parcel question 16A.24,
# "Quelle quantité de fumure avez-vous appliquée sur la parcelle? [Inscrire 98 pour
# les cas de parcage diect ou indirect où le répondant ne peut déterminer la
# quantité]", and prints nothing of the kind at the household question 16B.03,
# "Pouvez-vous rappeler la quantité totale de [INTRANT] utilisée durant la campagne
# 2021/2022 ?".  Ruling @ligon 2026-12-23 (GH #2343): an organic-fertilizer total of
# exactly 98 is unknown where at least one of the household's own 16A.24 amounts is
# 98, because the code was carried up from the plot.  The line stays, with its unit;
# only ``Quantity`` is blank.  A household 98 with no coded plot is a total (Burkina
# Faso 2018-19, grappe 489 menage 81: plots 20, 32 and 46).  Used by Benin, Mali,
# Niger, Senegal and Togo 2021-22, one registry record per country.

#: Name slot of the registry key: one record per country, one shared function.
UNKNOWN_MANURE_DERIVATION_NAME = "organic-total-98-unknown"

#: The value 16A.24 prints for a manure quantity the respondent cannot state.
UNKNOWN_MANURE_CODE = 98

#: The 16B.01 card's organic fertilizers in the EHCVM-2 household forms: 1 animal
#: waste, 2 household refuse.  ``tests/test_gh2343_manure_total_98.py`` reads each
#: wave's own value labels for the two codes.
ORGANIC_INPUT_CODES = (1, 2)


class UnknownManureTotalError(Exception):
    """The rule cannot be applied as written: a source read as labels rather than
    codes, or a named exception that does not name one released line with the
    value its reason was written for.

    Subclasses ``Exception``, not ``ValueError``: a failure must not read as an
    absent table (GH #1546).
    """


@dataclass(frozen=True)
class NamedUnknownTotal:
    """One household line served unknown BY NAME, outside the rule.

    ``recorded`` is the released ``s16bq03a`` the ruling was written for.  A release
    that records anything else for that line, or no such line, or two, refuses.
    """
    grappe: int
    menage: int
    input_code: int
    recorded: float
    reason: str


def unknown_manure_key(country: str) -> str:
    """``<country>::plot_inputs::organic-total-98-unknown``."""
    return f"{country}::plot_inputs::{UNKNOWN_MANURE_DERIVATION_NAME}"


def _manure_numbers(frame: pd.DataFrame, name: str, source: str) -> pd.Series:
    if name not in frame.columns:
        raise UnknownManureTotalError(f"{source} lacks {name}")
    values = frame[name]
    if pd.api.types.is_bool_dtype(values.dtype) or (
            not pd.api.types.is_numeric_dtype(values.dtype)
            and pd.api.types.infer_dtype(values, skipna=True) not in (
                "integer", "floating", "mixed-integer-float", "empty")):
        raise UnknownManureTotalError(f"{source} {name} must be read with numeric codes")
    return values.astype("float64")


def coded_manure_households(s16a: pd.DataFrame) -> pd.MultiIndex:
    """(grappe, menage) of every household with at least one 16A.24 amount of exactly 98."""
    coded = _manure_numbers(s16a, "s16aq24a", "s16a").eq(UNKNOWN_MANURE_CODE).to_numpy()
    keys = [_manure_numbers(s16a, name, "s16a")[coded] for name in ("grappe", "menage")]
    return pd.MultiIndex.from_arrays(keys).unique()


def derive_unknown_manure_total(s16b: pd.DataFrame, s16a: pd.DataFrame, *,
                                exceptions=()) -> pd.Series:
    """True on each s16b line whose 16B.03 total is served unknown (GH #2343).

    ``s16b`` and ``s16a`` are the wave's files, or any selection of their rows, read
    with numeric codes (``convert_categoricals=False``).  A line qualifies when its
    input ``s16bq01`` is in :data:`ORGANIC_INPUT_CODES`, its ``s16bq03a`` is exactly
    :data:`UNKNOWN_MANURE_CODE`, and at least one of its household's ``s16aq24a`` is
    exactly that code.  Each :class:`NamedUnknownTotal` in ``exceptions`` adds its one
    line.  Returns a boolean Series aligned to ``s16b``.
    """
    grappe, menage, code, total = (_manure_numbers(s16b, name, "s16b")
                                   for name in ("grappe", "menage", "s16bq01", "s16bq03a"))
    household = pd.MultiIndex.from_arrays([grappe, menage])
    rule = ((code.isin(ORGANIC_INPUT_CODES) & total.eq(UNKNOWN_MANURE_CODE)).to_numpy()
            & household.isin(coded_manure_households(s16a)))
    out = pd.Series(rule, index=s16b.index, dtype=bool)
    for named in exceptions:
        hit = (grappe.eq(named.grappe) & menage.eq(named.menage)
               & code.eq(named.input_code)).to_numpy()
        if hit.sum() != 1:
            raise UnknownManureTotalError(
                f"named exception {named.grappe}/{named.menage} input {named.input_code} "
                f"names {int(hit.sum())} lines, not one")
        if not total[hit].eq(named.recorded).all():
            raise UnknownManureTotalError(
                f"named exception {named.grappe}/{named.menage} was written for "
                f"{named.recorded}; the release records {total[hit].tolist()}")
        if out[hit].any():
            raise UnknownManureTotalError(
                f"named exception {named.grappe}/{named.menage} is already served unknown by the rule")
        out[hit] = True
    return out


def stamp_unknown_manure_total(frame: pd.DataFrame, blank, country: str) -> pd.DataFrame:
    """``frame`` with ``Quantity`` NA and the country's key on the ``blank`` rows.

    ``blank`` is positional: one boolean per row of ``frame``, in order.  Every other
    column, the unit included, and every other row are returned as given.
    """
    mask = np.asarray(blank, dtype=bool)
    if mask.shape != (len(frame),):
        raise UnknownManureTotalError("blank must hold one value per row of the frame")
    out = frame.copy()
    out["Quantity"] = out["Quantity"].mask(mask)
    if DERIVATION_COLUMN in out.columns:
        derivation = out[DERIVATION_COLUMN].astype("string").copy()
    else:
        derivation = pd.Series(pd.NA, index=out.index, dtype="string")
    key = unknown_manure_key(country)
    if mask.any():
        derivation.iloc[mask] = [union_keys((value, key)) for value in derivation.iloc[mask]]
    out[DERIVATION_COLUMN] = derivation.array
    return out


def unknown_manure_total_inputs(s16b: pd.DataFrame, s16a: pd.DataFrame, wave: str, *,
                                exceptions=()) -> pd.DataFrame:
    """Registry ``inputs``: each total served unknown, as released, at ``(t, i, input)``.

    ``s16b`` holds the wave's applied lines with numeric codes and two more columns,
    the served ``i`` and ``input``.  Columns are the original variable names:
    ``grappe``, ``menage``, ``s16bq01``, ``s16bq03a`` (the released total) and, where
    the file has them, ``s16bq02`` and ``s16bq03b``; ``s16aq24a`` holds the household's
    answered 16A.24 amounts, in file order; ``basis`` says why the line is blank.
    """
    for name in ("i", "input"):
        if name not in s16b.columns:
            raise UnknownManureTotalError(f"inputs need the served {name} beside the s16b codes")
    blank = derive_unknown_manure_total(s16b, s16a, exceptions=exceptions).to_numpy()
    rows = s16b.loc[blank].copy()
    plots = s16a.assign(_g=_manure_numbers(s16a, "grappe", "s16a"),
                        _m=_manure_numbers(s16a, "menage", "s16a"),
                        _a=_manure_numbers(s16a, "s16aq24a", "s16a"))
    amounts = plots[plots["_a"].notna()].groupby(["_g", "_m"], sort=False)["_a"].agg(tuple)
    named = {(float(e.grappe), float(e.menage), float(e.input_code)): e.reason for e in exceptions}
    keys = list(zip(rows["grappe"].astype("float64"), rows["menage"].astype("float64")))
    columns = [c for c in ("grappe", "menage", "s16bq01", "s16bq02", "s16bq03a", "s16bq03b")
               if c in rows.columns]
    out = rows[columns].copy()
    out["s16aq24a"] = [amounts.get(k, ()) for k in keys]
    out["basis"] = [
        named.get((g, m, float(c)),
                  f"16A.24 is {UNKNOWN_MANURE_CODE} on "
                  f"{sum(a == UNKNOWN_MANURE_CODE for a in amounts.get((g, m), ()))} of the "
                  f"household's {len(amounts.get((g, m), ()))} answered plots")
        for (g, m), c in zip(keys, rows["s16bq01"])]
    out.index = pd.MultiIndex.from_arrays(
        [pd.array([wave] * len(rows), dtype="string"), rows["i"].astype("string").array,
         rows["input"].astype("string").array], names=["t", "i", "input"])
    return out
