#!/usr/bin/env python
"""Malawi-specific helpers for wave-level food_acquired.py scripts.

The live surface is three functions used by the four IHS3+ wave scripts
(2010-11, 2013-14, 2016-17, 2019-20) to apply Malawi's region-keyed
unit-conversion CSV and to resolve the other-specify free-text unit label.
"300 grams"-style labels are NOT handled there: they are converted for
every wave at the single choke point in ``food_acquired_to_canonical``, by
``_metric_kg_factor`` (GH #878).
Other helpers (roster decomposition, get_other_features, etc.) were
removed in 2026-05-05 alongside the shadowed
food_prices_quantities_and_expenditures.py — see GH #218.

It has since grown the feature-assembly helpers the wave scripts share
(plot_features, crop_production, plot_inputs, livestock, plot_labor,
anthropometry, people_last7days, community_prices) and, as of GH #854,
``crop_conversion_factors`` / ``with_region`` -- the loader for the two
SHIPPED IHS5 crop conversion tables, for use as
``harvest_kg(cp, shipped_factors=...)``.
"""

import functools
import pandas as pd
import numpy as np
import re
import sys
import warnings
from decimal import Decimal, InvalidOperation
sys.path.append('../../../_/')
from lsms_library.local_tools import format_id, melt_visit_intervals
from lsms_library.labor_days import (MEMBER_DAY_SUM, WEEKS_TIMES_DAYS, line_keys,
                                     union_line_keys)
from lsms_library.local_tools import age_in_months


class SaleAttachmentWarning(UserWarning):
    """A reported household-crop sale that could not be placed on a harvest row.

    Raised by :func:`assemble_crop_production` when a plot-crop is reported in
    more than one ``condition`` within the same unit: the sale module gives one
    household-crop-unit total and does not say which state it refers to, so
    attaching it to both rows would double-count it.  The sale is dropped and
    the warning names how many and how much -- see GH #854.
    """


def _extract_kg_conversion(series):
    """kg-per-unit factors parsed out of a free-text unit label.

    Reads a metric magnitude embedded in the label -- '300 grams' -> 0.3,
    '50kg bag' -> 50 -- and returns a float Series ALIGNED to *series*
    (NaN where neither pattern matches).

    Two things were wrong here until GH #878 (2026-09-12).  Grams were
    scaled by 0.01, so '300 grams' came back 3.0 kg instead of 0.3; and the
    return was a ``concat(...).dropna()``, which only happened to align on
    assignment because at most one of the two patterns ever matches a given
    label -- had both matched, the duplicate index labels would have raised.
    Neither defect ever reached a served number: the sole live caller is
    the 2004-05 wave script, whose unit column is a closed 22-label set in
    which nothing matches the grams pattern and only '50kg bag' / '90 kg
    bag' match the kilogram one.  Grams-style free text in the IHS3+ waves
    is converted at the single choke point in
    :func:`food_acquired_to_canonical` by :func:`_metric_kg_factor`, whose
    table has grams at the correct 0.001.

    A kilogram match wins over a grams match on the same label; no label in
    the corpus matches both, so that precedence is unexercised.
    """
    grams = r'(\d+)\s*g(?:\s+|r)'
    kgs = r'(\d+)\s*k(?:g|ilo)'

    lower = series.astype(str).str.lower()
    g = lower.str.extract(grams)[0].astype(float) * 0.001
    k = lower.str.extract(kgs)[0].astype(float)
    return k.combine_first(g)


def _clean_freetext_unit(value):
    """Tidy a respondent other-specify unit string (GH #223 Layer 2).

    These are free text like ``'1 BASKET'``, ``'1 NSIMA PLATE (PHAZI)'``,
    ``'1/4'``.  Drop ONLY a leading count of *one* (``'1 BASKET'`` ->
    ``'Basket'``) and title-case; a bare quantity with no unit (``'1/4'``,
    ``'0.5'``, ``'0'``) -> NA.

    Deliberately conservative on the leading number: a count of one is a
    safe no-op multiplier, but a *larger* leading number may be a magnitude
    that defines the unit's kg-equivalence (``'10Kgs'``, ``'10G Packet'``,
    ``'10 Litre Bucket'``).  Stripping or relabelling those would corrupt the
    kg quantity by an order of magnitude, so they are left untouched (their
    kg conversion, where known, is handled separately by the conversion
    factor; the residual ``u`` label simply stays as-is).  Only ever applied
    to the genuine other-specify column, never to standard/sized labels.
    """
    if pd.isna(value):
        return value
    s = str(value).strip()
    if s.lower() in ('nan', ''):
        return pd.NA
    # GH #1042: 'N/A' typed into the other-specify box is not a unit.  Every
    # such row (IHS4/IHS5 Module G) carries unit code 23 = OTHER (SPECIFY), so
    # no unit was recorded: emit the missing-unit sentinel, which the kg
    # inference refuses.  Returning NA here would be wrong -- the caller falls
    # back to the code-23 label 'Other (Specify)', which still gets kilograms.
    if s.lower() == 'n/a':
        from lsms_library.transformations import U_UNKNOWN
        return U_UNKNOWN
    # GH #1042 follow-up (2026-10-18): specify text that only restates the
    # code ('OTHER', 'OTHER (SPECIFY)') or names no unit ('UNIT') carries no
    # specification.  Return NA so the caller's fallback decides; for an
    # OTHER (SPECIFY) code that fallback is the sentinel -- see
    # other_specify_to_unknown.
    if s.lower() in _NON_INFORMATIVE_SPECIFY:
        return pd.NA
    if re.fullmatch(r'[\d.,/]+', s):          # bare quantity, no unit -> NA
        return pd.NA
    # Drop a leading count of one only ('1 Basket' -> 'Basket').  Never a
    # larger leading number -- it may be a magnitude (see docstring).
    s = re.sub(r'^\s*1\s+', '', s).strip()
    if (not s) or re.fullmatch(r'[\d.,/]+', s):
        return pd.NA
    return s.title()


#: Other-specify texts that specify nothing (lower-cased, stripped).  Measured
#: on every IHS3-IHS5 Module G row coded OTHER (SPECIFY) with a positive
#: quantity: 'UNIT' 26 (2010-11), 'OTHER' 1 + 1 (2016-17, 2019-20); no
#: 'other (specify)'/'others'/'specify' occurs, they are listed so the same
#: answer cannot be served as a unit under a different spelling.
_NON_INFORMATIVE_SPECIFY = frozenset({
    'other', 'others', 'other (specify)', 'other(specify)', 'other specify',
    'specify', 'unit', 'units',
})


def is_other_specify_code(code):
    """Boolean Series: is this raw Module G unit code OTHER (SPECIFY)?

    IHS3, IHPS 2013, IHS4 and IHS5 all print ``OTHER (SPECIFY) 23`` in the
    Module G "CODES FOR UNIT" list; the data also carry sized variants
    ``23A``..``23F`` (2013-14).  Codes arrive as strings, floats ('23.0') or
    lower/upper case depending on the wave, so they are normalised first.
    IHS2 (2004-05) numbers it 20 and has no code column here -- its script
    tests the label instead.
    """
    c = pd.Series(code).astype('string').str.strip().str.upper()
    c = c.str.replace(r'\.0$', '', regex=True)
    return c.str.fullmatch(r'23[A-F]?').fillna(False).astype(bool)


def other_specify_to_unknown(u, is_other, detail=None):
    """Serve OTHER (SPECIFY) with no usable specification as ``U_UNKNOWN``.

    Ruling (@ligon, 2026-10-18, GH #1042): unit code OTHER (SPECIFY) whose
    specify text is absent or non-informative records that no unit was
    given, so it gets the missing-unit sentinel -- which the kg inference
    refuses -- instead of the code's label, under which unrelated items'
    "units" were pooled into one inferred kilogram factor.

    *detail* is the CLEANED specify text (:func:`_clean_freetext_unit`
    output), aligned to *u*; where it holds a unit, *u* is left alone so a
    real answer ('Packet', 'Whole Chicken', 'Grams') keeps its label.  Pass
    ``detail=None`` for a wave that ships no specify text at all (2013-14):
    every OTHER (SPECIFY) row then has no specification.  A conversion-table
    factor keyed on the code (``cfactor_*``) is NOT touched here, so a row
    the survey's own table converts keeps its ``survey_kg`` kilograms.
    """
    from lsms_library.transformations import U_UNKNOWN
    missing = pd.Series(is_other, index=u.index).astype(bool)
    if detail is not None:
        d = pd.Series(detail, index=u.index)
        # GH #1042 ruling 5 (@ligon 2026-10-18): a specify text that names a
        # FOOD ('Mango', 'Coffee', 'Meals') specifies no unit either.
        missing &= (d.isna() | names_a_food(d)).values
    return u.mask(missing, U_UNKNOWN)


#: Words too generic to decide anything: they occur in item names and unit
#: texts alike ('Small Bottle', 'Fresh Beans'), or are joiners.
_FOOD_TEXT_STOPWORDS = frozenset({
    'and', 'of', 'with', 'the', 'at', 'for', 'from', 'not', 'very', 'etc',
    'other', 'specify', 'own', 'eaten', 'one', 'two', 'three',
    'big', 'small', 'large', 'medium', 'fresh', 'dried', 'cooked',
})
# NOT stopwords, deliberately: 'whole', 'full', 'half' say HOW MUCH of the
# item was counted ('Whole Chicken', 'Full Guinea Fowl', 'Half Loaf'), so a
# text carrying one is a count unit, not a bare food name.  Size adjectives
# ('Small Chips') say no quantity and are ignored.
#: Malawi staple-dish words that name food in specify texts ('Nsima And
#: Meat') but are not words of any item label in ``harmonize_food`` (the
#: staple is listed as maize ufa, relish has no item).  A vocabulary
#: supplement, not a list of answers.
_FOOD_WORDS_NOT_IN_ITEM_TABLE = frozenset({'nsima', 'ndiwo'})


def _text_words(text):
    return [w for w in re.findall(r'[a-z]+', str(text).lower())
            if len(w) >= 3 and w not in _FOOD_TEXT_STOPWORDS]


def _word_forms(w):
    forms = {w}
    if w.endswith('es'):
        forms.add(w[:-2])
    if w.endswith('s'):
        forms.add(w[:-1])
    return forms


_FOOD_TEXT_VOCAB = None


def _food_text_vocab():
    """(food words, unit words) for :func:`names_a_food`, read once.

    Food words: the words of every item NAME in this country's
    ``harmonize_food`` table (Preferred Label and every wave's label), with
    parenthesised qualifiers and anything after ' - ' removed -- so the
    descriptors in 'Tomato sauce (bottle)' or 'Chicken - Whole' are not food
    words.  Unit words: the words of this country's own unit tables (``u``,
    ``harmonize_crop_unit``, ``harmonize_price_unit``); a text containing
    one is a unit text whatever else it says.
    """
    global _FOOD_TEXT_VOCAB
    if _FOOD_TEXT_VOCAB is None:
        from pathlib import Path
        from lsms_library.local_tools import df_from_orgfile
        org = Path(__file__).resolve().parent / 'categorical_mapping.org'
        hf = df_from_orgfile(str(org), name='harmonize_food', encoding='utf-8')
        food = set(_FOOD_WORDS_NOT_IN_ITEM_TABLE)
        for col in hf.columns:
            if col in ('GD Category', 'Aggregate Label', 'Aggregate (short)'):
                continue
            for v in hf[col].dropna():
                name = re.sub(r'\([^)]*\)', '', str(v)).split(' - ')[0]
                if name.strip() in ('', '---'):
                    continue
                food.update(_text_words(name))
        unit = set()
        for tbl in ('u', 'harmonize_crop_unit', 'harmonize_price_unit'):
            t = df_from_orgfile(str(org), name=tbl, encoding='utf-8')
            for col in t.columns:
                for v in t[col].dropna():
                    unit.update(_text_words(v))
        _FOOD_TEXT_VOCAB = (frozenset(food), frozenset(unit))
    return _FOOD_TEXT_VOCAB


def names_a_food(text):
    """Boolean Series: does this other-specify text name a FOOD, not a unit?

    True iff the text has at least one content word, EVERY content word is a
    word of an item name in this country's food table (singular or plural),
    and NONE is a word of its unit tables -- see :func:`_food_text_vocab`.
    So 'Mango', 'Coffee', 'Meals', 'Tea And Bread', 'Nsima And Meat' are
    food; 'Whole Chicken' ('whole' is no item name), 'Plate', 'Bottle',
    'Packet', 'Grams' are not.  NA is not a food.
    """
    food, unit = _food_text_vocab()
    s = pd.Series(text)

    def one(x):
        if pd.isna(x):
            return False
        ws = _text_words(x)
        return (bool(ws)
                and all(_word_forms(w) & food for w in ws)
                and not any(_word_forms(w) & unit for w in ws))

    return s.map(one).astype(bool)


_METRIC_KG = {  # unit token -> kg per 1 of that unit (volume at water density 1)
    'kg': 1.0, 'kgs': 1.0, 'kilo': 1.0, 'kilos': 1.0,
    'kilogram': 1.0, 'kilograms': 1.0, 'kilogramme': 1.0, 'kilogrammes': 1.0,
    'g': 0.001, 'gram': 0.001, 'grams': 0.001, 'gramme': 0.001, 'grammes': 0.001,
    'ml': 0.001, 'mls': 0.001, 'millilitre': 0.001, 'millilitres': 0.001,
    'millitre': 0.001, 'milimitre': 0.001, 'milimiter': 0.001, 'millimeter': 0.001,
    'l': 1.0, 'ls': 1.0, 'litre': 1.0, 'litres': 1.0, 'liter': 1.0, 'liters': 1.0,
}

# Known container nouns that may trail a metric magnitude.  A glued/spaced
# "<num><metric-unit><container>" converts ONLY when the trailing word is one
# of these -- so '90Kgbag'/'10G Packet' convert but '10Giraffes' does not.
_CONTAINERS = {
    'packet', 'packets', 'bag', 'bags', 'tin', 'tins', 'bottle', 'bottles',
    'sachet', 'sachets', 'satchet', 'satchets', 'pail', 'pails',
    'plate', 'plates', 'cup', 'cups', 'tube', 'tubes', 'can', 'cans',
    'crate', 'crates', 'pack', 'packs', 'bucket', 'buckets', 'carton', 'cartons',
    'pale', 'pales', 'container', 'containers', 'paint', 'jar', 'jars',
}


def _metric_kg_factor(value):
    """kg-equivalent of a unit string that *leads* with a metric magnitude.

    Table-driven (``_METRIC_KG`` units x ``_CONTAINERS``): a leading
    ``<number><metric-unit>`` -- optionally followed by a known container,
    spaced or glued -- converts to its kg weight by scaling the quantity
    (GH #223 Layer 2), so '50 kg bag' and '90Kgbag' both -> 50 / 90 kg, and
    '10G Packet'/'10Gpacket' -> 0.01.  litres/ml use water density 1.

    The trailing word, if any, MUST be a known container, so a number glued
    to a non-container word ('10Giraffes', '5Lions', '1Mlambe') returns None
    and is left as-is rather than being scaled by a spurious metric prefix.
    """
    if pd.isna(value):
        return None
    m = re.match(r'\s*(\d+(?:[.,]\d+)?)\s*([a-z].*)$', str(value).strip().lower())
    if not m:
        return None
    num = float(m.group(1).replace(',', '.'))
    rest = m.group(2).strip()
    for unit in sorted(_METRIC_KG, key=len, reverse=True):
        if rest == unit:
            return num * _METRIC_KG[unit]
        if rest.startswith(unit):
            tail = rest[len(unit):].strip(' .,-')
            if tail == '':
                return num * _METRIC_KG[unit]
            # Convert when the magnitude is followed by a known container
            # (first word, so 'bottle super' / 'bucket(chigoba)' count) or by
            # an 'of <item>' descriptor ('25Gram Of Uchi').  A non-container,
            # non-'of' word ('10Giraffes' -> 'iraffes') is rejected.
            first = re.split(r'[\s(),.]+', tail, maxsplit=1)[0]
            if first in _CONTAINERS or first == 'of':
                return num * _METRIC_KG[unit]
    return None


def _norm_unit_code(value):
    """Canonicalize a raw unit *code* to zero-padded-2 + lowercase suffix.

    Malawi's waves emit the same code in different forms -- 2013-14
    zero-pads ('01', '04A'), 2016-17/2019-20 don't ('1', '4A', '10A').
    Normalizing to the questionnaire/table form ('01', '04a', '10a') lets a
    single #+name:u table decode every wave (GH #383).  Only pure
    ``<digits><optional-single-letter>`` codes are touched; labels, the 'kg'
    sentinel, and multi-letter strings pass through unchanged.
    """
    if pd.isna(value):
        return value
    s = str(value).strip()
    m = re.fullmatch(r'(\d+)([A-Za-z]?)', s)
    if not m:
        return value
    return m.group(1).zfill(2) + m.group(2).lower()


def _titlecase_label(value):
    """Title-case a unit label so case-variants collapse (``'PIECE'`` ->
    ``'Piece'``); leaves the lowercase ``'kg'`` sentinel and sized labels
    (no leading number is stripped here) intact."""
    if pd.isna(value):
        return value
    s = str(value).strip()
    if s.lower() in ('nan', ''):
        return pd.NA
    return s.title()


def handling_unusual_units(df, suffixes=None):
    """Resolve each source's ``u`` label from its other-specify free text.

    For every suffix, the respondent's other-specify string
    (``unitsdetail_{suffix}``) is tidied (GH #223 Layer 2) and used as the
    unit label ``u_{suffix}``, falling back to the standard label
    (``units_{suffix}``) where there is none.  It does NOT touch
    ``cfactor_{suffix}`` (which comes from the wave's region-keyed
    conversion table) and does NOT convert quantities: the summable
    ``Quantity_kg`` is computed per source in
    :func:`food_acquired_to_canonical` (GH #378), and metric free-text
    labels are converted there by :func:`_metric_kg_factor` (GH #878).

    Parameters
    ----------
    df : DataFrame
    suffixes : list[str], optional
        Column suffixes to process (e.g. ``['consumed', 'bought']``).
        For each suffix, expects columns ``unitsdetail_{suffix}`` and
        ``units_{suffix}``.
        Defaults to ``['consumed', 'bought']`` for backward compatibility.
    """
    if suffixes is None:
        suffixes = ['consumed', 'bought']

    for suffix in suffixes:
        detail_col = f'unitsdetail_{suffix}'
        units_col = f'units_{suffix}'
        u_col = f'u_{suffix}'

        if detail_col not in df.columns:
            continue

        # GH #878: a "300 grams" regex fallback used to be written into
        # cfactor here as ``x[c] or conv_kg``.  It never fired -- ``x[c]`` is
        # the merged conversion-table factor, NaN where unmatched, and
        # ``bool(nan)`` is True, so the expression always returned ``x[c]``
        # (and the conversion tables hold no zero factor that could make it
        # falsy: IHS3 min 0.02 over 831 rows, IHS5 min 9.6e-05 over 1,768).
        # It is removed rather than repaired: the metric free-text labels it
        # aimed at are converted for every wave at the single choke point in
        # food_acquired_to_canonical by _metric_kg_factor, and making this
        # fallback live would set cfactor, hence has_cf, hence SKIP that
        # choke point -- serving the same kilograms under a different
        # (u, Quantity) row shape.  See CONTENTS.org 2026-09-12.

        # Tidy the other-specify free text for use as a `u` label:
        # "1 Basket" -> "Basket", "1/4" -> NA (#223 Layer 2).
        df[detail_col] = df[detail_col].map(_clean_freetext_unit)

        # Migration to GH #378's Quantity_kg: keep the NATIVE quantity and the
        # native unit label; do NOT multiply in place or stamp the 'kg'
        # sentinel here.  The summable Quantity_kg = quantity x cfactor is
        # computed per source in food_acquired_to_canonical, so food_acquired
        # regains native units (and unitvalue) while food_quantities(kgs)
        # stays identical.
        df[u_col] = df[detail_col].replace('nan', pd.NA).fillna(
            df[units_col].map(_titlecase_label))
        # GH #1042: OTHER (SPECIFY) with no usable specify text is "no unit
        # recorded", not the code's label.  Code first; the printed label is
        # the fallback test where a wave has no code column.
        code_col = f'unitcode_{suffix}'
        if code_col in df.columns:
            is_other = is_other_specify_code(df[code_col]).values
        else:
            is_other = (df[units_col].astype('string').str.strip().str.upper()
                        == 'OTHER (SPECIFY)').fillna(False).values
        df[u_col] = other_specify_to_unknown(
            df[u_col], is_other, df[detail_col].replace('nan', pd.NA))

    return df


def Sex(value):
    if isinstance(value, str) and value.strip():
        return value.strip().upper()[0]
    else:
        return np.nan


def malawi_date_ymd(row):
    """Combine a [year, month, day] row into a Timestamp.

    Used by the ``interview_date`` table for the waves that store the
    interview date as three separate columns (2004-05 IHS2: numeric
    a14a/b/c; 2013-14 IHS3: hh_a23a_* with the month as an English name
    like 'MAY').  Declare the columns in year, month, day order in the
    wave's data_info.yml ``int_t`` myvar with a trailing
    ``mapping: malawi_date_ymd``.

    The month component may be numeric (5) or a name ('MAY'); both are
    handled by building a 'DAY MONTH YEAR' string and letting
    ``pd.to_datetime`` parse it.  Returns ``pd.NaT`` when any part is
    missing or the date is unparseable.
    """
    y, m, d = row.iloc[0], row.iloc[1], row.iloc[2]
    if pd.isna(y) or pd.isna(m) or pd.isna(d):
        return pd.NaT
    # Month may be numeric (float/int) or an English name.
    if isinstance(m, str):
        month = m.strip()
    else:
        month = str(int(m))
    return pd.to_datetime(f"{int(d)} {month} {int(y)}", errors='coerce')


def interview_date(df):
    """Melt Malawi's per-visit interview dates onto a ``visit`` index level.

    Country-level ``df_edit`` hook for the ``interview_date`` table
    (auto-dispatched by table name; see country.py ``grab_data`` ->
    ``formatting_functions.get(request)``).  This is the first application
    of the grain-aggregation-policy design (SkunkWorks/
    grain_aggregation_policy.org): the raw cover files of Malawi's panel
    waves record TWO interview-visit dates per household, and we preserve
    BOTH on an ordinal ``visit`` level rather than discarding Visit 2.

    Input
    -----
    df : pd.DataFrame
        Indexed per the wave's ``idxvars`` (after the framework prepends
        ``t``, i.e. ``(t, i)``), carrying the Visit-1 interview date in a
        ``int_t`` / ``Int_t`` column and -- where the wave records a second
        visit -- the Visit-2 date in ``int_t_v2`` / ``Int_t_v2``.  The
        column casing depends on whether the canonical ``int_t -> Int_t``
        rejected-spelling rewrite has run yet (it has NOT at this wave-level
        hook stage), so both spellings are accepted defensively.

    Output
    ------
    pd.DataFrame indexed ``(<original idx>, visit)`` -- i.e. ``(t, i,
    visit)`` -- with a single ``Int_t`` datetime column.  ``visit`` is an
    ordinal Int64 level: ``1`` carries the Visit-1 date, ``2`` the Visit-2
    date.  Visit-2 rows whose date is NaT (households not revisited, the
    single-visit IHS2 wave, and the IHS4/IHS5 cross-sectional halves which
    have no Visit 2) are DROPPED -- never fabricated.  A wave with no
    Visit-2 column simply yields ``visit=1`` rows.

    The framework then prepends ``t`` (already present) and joins ``v``
    from ``sample()`` at API time, giving the returned grain
    ``(t, v, i, visit)``.  Collapsing ``visit`` with the declared ``first``
    aggregation (data_scheme.yml) reproduces the legacy Visit-1-only table.

    Implementation delegates to the shared
    :func:`lsms_library.local_tools.melt_visit_intervals` helper.  Malawi
    records only an interview *date* per visit (no separate start/end), so we
    pass ``start_base='int_t'`` and keep the legacy ``Int_t`` output column;
    the EHCVM family reuses the same helper with start/end timestamps.
    """
    return melt_visit_intervals(df, start_base='int_t', out_start='Int_t')


def harmonize_food_labels(df, level='i'):
    """Apply the cross-wave union of Malawi's harmonize_food map to ``df``.

    The wave-level food_acquired.py scripts apply
    ``df['i'].astype(str).str.capitalize()`` before renaming, which produces
    sentence-cased labels (e.g. ``'Sugar cane'``).  The per-wave columns of
    ``harmonize_food`` in ``categorical_mapping.org`` mix Title-case and
    sentence-case entries, so the per-wave rename via
    ``get_categorical_mapping(idxvars={'j': wave})`` silently misses any
    label whose harmonize_food entry is in a different case than the
    post-``.capitalize()`` data — see GH #216.

    This helper sidesteps the drift by building a single label map from
    *all* wave columns of ``harmonize_food`` (including each value's
    ``.capitalize()`` variant) and applying it once.  A label that's
    documented in *any* wave column gets resolved to its Preferred Label
    regardless of which wave's data we're processing.

    The Preferred Label column is honoured as-is; any truncation (e.g.
    ``'Maize Ufa Mgaiwa (Normal F'``) carries through to the output.
    Truncation cleanup is a separate concern (GH #169 / #216 follow-up).

    Parameters
    ----------
    df : pd.DataFrame
        DataFrame whose index includes the food-item level.
    level : str, default 'i'
        Index level name carrying the food labels.  In Malawi's wave-level
        builds the item lives on ``'i'`` (the framework's ``map_index``
        swaps it to canonical ``'j'`` downstream).

    Returns
    -------
    pd.DataFrame
        ``df`` with food labels remapped to Preferred Labels where the
        union map covers them.  Labels not in the map pass through
        unchanged.
    """
    import os
    from lsms_library.local_tools import all_dfs_from_orgfile

    org_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            'categorical_mapping.org')
    hf = all_dfs_from_orgfile(org_path)['harmonize_food']

    unify = {}
    skip_cols = {'Preferred Label', 'GD Category'}
    for col in hf.columns:
        if col in skip_cols:
            continue
        for _, row in hf.iterrows():
            v = row.get(col)
            p = row.get('Preferred Label')
            if pd.isna(v) or pd.isna(p):
                continue
            v_str = str(v).strip()
            if v_str in ('', '---'):
                continue
            # Map both the literal harmonize_food entry and its
            # .capitalize() form (since wave scripts apply .capitalize()
            # to the data before this rename runs).
            unify.setdefault(v_str, p)
            unify.setdefault(v_str.capitalize(), p)

    return df.rename(index=unify, level=level)

def recorded_food_lines(df):
    """The food lines (Module G; Module I in 2004-05) that record an acquisition.

    The files hold a line for every food in every household, most of them
    empty.  :func:`food_acquired_to_canonical` keeps a source where its quantity
    or the expenditure is positive, so a line with no quantity acquired and no
    payment serves nothing; dropping it before the text columns are decoded
    leaves the table as it is and the build shorter.  A line with only a
    quantity consumed is such a line.

    Steps after this one see only the foods on kept lines; today that is every
    food of the wave.  The factor join does not depend on it: names join by the
    wave's written list (:func:`published_food_factors`), one food at a time.
    """
    amounts = df[['quantity_bought', 'quantity_produced', 'quantity_gifted', 'expenditure']]
    return df[(amounts > 0).any(axis=1)]


def published_food_factors(factors, items, by='item'):
    """Published kilograms per unit, keyed as the household file asks for them.

    ``factors`` is the published table (columns ``region``, ``item_name``,
    ``unit_code``, ``factor``).  ``items`` is the wave's written list,
    ``<wave>/_/kg_factor_items.csv``: one row per household food and the
    published food it reads (GH #2398).  A row with an empty ``factor_item``
    says the food has none; a row with an empty ``item`` says no household
    food reads that published entry.  ``units``, where given, restricts the
    row to those unit codes.

    Returns a Series indexed ``(region, <by>, unit)``, with unit codes in the
    one form :func:`_norm_unit_code` gives.  Raises if the list and the
    published table name different foods, or if two published cells would
    answer one household line.
    """
    items = items.astype('string')
    named = set(items['factor_item'].dropna())
    published = set(factors['item_name'].astype('string'))
    if named != published:
        raise ValueError('kg_factor_items.csv and the published factors differ on '
                         f'{sorted(named ^ published)}')
    rows = []
    for row in items.dropna(subset=['item', 'factor_item']).itertuples(index=False):
        cells = factors[factors['item_name'].astype('string') == row.factor_item]
        unit = cells['unit_code'].map(_norm_unit_code)
        if pd.notna(row.units):
            unit = unit.where(unit.isin([_norm_unit_code(u) for u in row.units.split()]))
        rows.append(pd.DataFrame({'region': cells['region'].astype('string'),
                                  by: getattr(row, by), 'unit': unit,
                                  'factor': cells['factor']}))
    out = (pd.concat(rows).dropna(subset=['unit'])
           .set_index(['region', by, 'unit'])['factor'])
    if out.index.has_duplicates:
        raise ValueError('two published factors for one food, region and unit: '
                         f'{sorted(set(out.index[out.index.duplicated()]))[:5]}')
    return out


def attach_food_factors(df, table, items, by='item', food='i'):
    """Add ``cfactor_<source>``: the published kilograms per unit of each line.

    ``table`` comes from :func:`published_food_factors`; ``food`` names the
    column of ``df`` its ``by`` level is compared with, ``m`` the region.  The
    raw ``unitcode_<source>`` columns are read, never rewritten: 2013-14 pads
    its codes ('09', '06B'), the other waves and the published tables do not.
    Raises on a household food the wave's list does not name.
    """
    foods = df[food].astype('string')
    unlisted = set(foods.dropna()) - set(items[by].astype('string').dropna()) - {'Nan'}
    if unlisted:
        raise ValueError(f'foods missing from kg_factor_items.csv: {sorted(unlisted)}')
    region = df['m'].astype('string')
    for src in ('consumed', 'bought', 'produced', 'gifted'):
        unit = df[f'unitcode_{src}'].map(_norm_unit_code).astype('string')
        key = pd.MultiIndex.from_arrays([region, foods, unit], names=table.index.names)
        df[f'cfactor_{src}'] = table.reindex(key).to_numpy()
    return df


def _specify_text(value):
    """An other-specify text for comparison: case, spaces and brackets aside.

    'Pail (Small)' and 'PAIL SMALL' are one unit; 'PAILS' and 'PAIL' are two.
    """
    return pd.NA if pd.isna(value) else re.sub(r'[()\s]+', '', str(value).upper()).strip('.')


def _states_metric_amount(label):
    """Does the library read kilograms off this unit label ('Grams', '50 Kg')?"""
    from lsms_library.transformations import KNOWN_METRIC, _parse_explicit_metric
    if pd.isna(label):
        return False
    return (str(label).strip().lower() in KNOWN_METRIC
            or _metric_kg_factor(label) is not None
            or _parse_explicit_metric(label) is not None)


def specify_text_factors(factors, items, by='item'):
    """Published factors keyed by what an OTHER (SPECIFY) line wrote.

    The IHS5 file prints code 23 once per specify text (``Otherunit``), not
    once per food.  Returns two Series like :func:`published_food_factors`'s,
    whose ``unit`` level is a text: the file's own code-23 texts, and the names
    of the units that have their own code.  A name printed with two codes for
    one food and region is left out of the second.
    """
    other = is_other_specify_code(factors['unit_code'])
    text = factors['Otherunit'].map(_specify_text).where(other)
    name = factors['unit_name'].map(_specify_text).mask(other)
    twice = factors.assign(name=name)[name.notna()].duplicated(['region', 'item_name', 'name'], keep=False)
    name = name.mask(twice.reindex(name.index, fill_value=False))
    return tuple(published_food_factors(factors.assign(unit_code=key), items, by=by)
                 for key in (text, name))


def attach_specify_factors(df, by_text, by_name, food='i'):
    """``cfactor_<source>`` of code-23 lines, from the text the line wrote.

    In order: the file's figure for this text; for a text that states a metric
    amount none, so that the library reads the label; the figure of the unit
    with this name; otherwise none (GH #2457, decision B).  There is no average
    over texts: it gave soya flour in grams the weight of a bucket.
    Call it before :func:`handling_unusual_units`, which rewrites the texts.
    """
    region, foods = df['m'].astype('string'), df[food].astype('string')
    for src in ('consumed', 'bought', 'produced', 'gifted'):
        other = is_other_specify_code(df[f'unitcode_{src}']).to_numpy()
        text = df[f'unitsdetail_{src}'].map(_specify_text).astype('string')
        key = pd.MultiIndex.from_arrays([region, foods, text], names=by_text.index.names)
        own = by_text.reindex(key).to_numpy(dtype=float)
        name = by_name.reindex(key).to_numpy(dtype=float)
        metric = (df[f'unitsdetail_{src}'].map(_clean_freetext_unit)
                  .map(_states_metric_amount).to_numpy(dtype=bool))
        by_rule = np.where(np.isnan(own), np.where(metric, np.nan, name), own)
        df[f'cfactor_{src}'] = np.where(other, by_rule, df[f'cfactor_{src}'].to_numpy(dtype=float))
    return df


def solid_volume_label(text):
    """A volume text as a unit that is not read as a weight ('5L BUCKET' -> 'BUCKET (LITRES: 5)').

    The library counts a litre as a kilogram.  A volume of flour or fish has no known weight
    (GH #2457, rule 3), so the label keeps the volume in a form that the reader leaves alone.
    A text that states no volume, or also a weight, comes back unchanged.
    """
    from lsms_library.transformations import _FLUID_UNITS, _parse_explicit_metric
    label = _clean_freetext_unit(text)
    if pd.isna(label):
        return text
    label = str(label).strip().upper()
    if label.lower() in _FLUID_UNITS:
        return f'{label} (VOLUME)'
    if (_parse_explicit_metric(label) is None
            or _parse_explicit_metric(label, volume_as_mass=False) is not None):
        return text
    m = re.search(r'(\d+(?:[.,]\d+)?)\s*(M?L\w*|MILLI\w*)', label)
    if m is None:
        return text
    unit = 'MILLILITRES' if m.group(2).startswith(('ML', 'MI')) else 'LITRES'
    rest = (label[:m.start()] + ' ' + label[m.end():]).strip(' ()') or 'VOLUME'
    return f'{rest} ({unit}: {m.group(1)})'


# ---- Food-label normalization & harmonize_food application ----------------
#
# Three flavors of mangled en-dash show up in the raw food-item .dta values
# across waves, depending on the source encoding and pyreadstat decode path:
#   - '\x96'  : cp1252 byte for en-dash, preserved when the file is read as
#               latin1 (seen in 2010-11, 2013-14).
#   - '�': Unicode replacement char from a failed UTF-8 decode (2016-17).
#   - 'ï¿½'   : UTF-8 mojibake of '�' (the bytes 0xef 0xbf 0xbd
#               re-decoded as latin1 and re-encoded as UTF-8) (2016-17).
# All three should become a proper en-dash before the harmonize_food rename,
# otherwise rows like 'Citrus – naartje, orange, etc.' fail to match.

_ENDASH_MOJIBAKE = [('\x96', '–'), ('ï¿½', '–'), ('�', '–')]


def normalize_food_label(s):
    """Replace mangled en-dashes in a food-label Series.

    Apply *after* ``.str.capitalize()`` in wave scripts so that the data
    side matches the dict keys produced by :func:`apply_harmonize_food`.
    """
    out = s
    for bad, good in _ENDASH_MOJIBAKE:
        out = out.str.replace(bad, good, regex=False)
    return out


def _normalize_label_key(k):
    """Normalize a single dict key to mirror the wave-script data path.

    Applies ``str.capitalize()`` (single-word title-case as in every wave
    script's ``df['i'] = ... .str.capitalize()`` line) followed by the same
    en-dash repair as :func:`normalize_food_label`.  2004-05's wave script
    skips ``capitalize()`` but its column entries in categorical_mapping.org
    are already in capitalize-form, so this is a no-op there.
    """
    if not isinstance(k, str):
        return k
    out = k.capitalize()
    for bad, good in _ENDASH_MOJIBAKE:
        out = out.replace(bad, good)
    return out


def food_acquired_to_canonical(df, wave):
    """Reshape Malawi wide-form ``food_acquired`` to canonical long form.

    Phase 3 of GH #169 / DESIGN_food_acquired_canonical_2026-05-05.org.

    Inputs
    ------
    df : DataFrame
        Wave-level wide-form output produced by the per-wave food_acquired.py
        scripts after all per-source unit-conversion machinery has run.
        Index ``(j, t, i)`` per Malawi's legacy convention where ``j`` is
        the household ID and ``i`` is the food item (opposite of the
        canonical LSMS convention).  Recognized columns:

        * ``quantity_bought``, ``u_bought``, ``expenditure``
          (purchased rows; Expenditure populated)
        * ``quantity_produced``, ``u_produced``  (produced rows;
          Expenditure NaN)
        * ``quantity_gifted``, ``u_gifted``      (in-kind rows;
          Expenditure NaN)

        Any of ``quantity_consumed``, ``u_consumed``, ``cfactor_*``,
        ``price per unit`` (and other vestigial columns) are silently
        ignored — only the per-source columns above are read.
    wave : str
        Wave label (e.g. ``'2010-11'``) — passed through to
        :func:`apply_harmonize_food` for the food-label rename.

    Output
    ------
    DataFrame indexed by canonical ``(t, i, j, u, s)`` where
    ``i`` is the household ID and ``j`` is the food item (the legacy
    Malawi ``j↔i`` swap is handled inside this function).
    Columns: ``Quantity``, ``Expenditure``.
    ``s`` ∈ ``{'purchased', 'produced', 'inkind'}``.

    Notes
    -----
    - Rows are kept where EITHER ``Quantity > 0`` OR ``Expenditure > 0``
      (matches the shared
      :func:`lsms_library.transformations.food_acquired_to_canonical`
      rule).  An expenditure-only row (HH reported food expenditure but
      no quantity) is legitimate data and is carried through with NaN
      ``Quantity``.
    - Food labels are normalized via :func:`apply_harmonize_food` at
      ``level='j'`` before returning.
    - ``v`` is intentionally absent — the framework joins it from
      ``sample()`` at API time; see CLAUDE.md "## ``sample()`` and
      Cluster Identity".
    """
    work = df.reset_index()
    # Swap legacy Malawi (j=HHID, i=item) to canonical (i=HHID, j=item).
    work = work.rename(columns={'j': '_i_canon', 'i': '_j_canon'})
    work = work.rename(columns={'_i_canon': 'i', '_j_canon': 'j'})

    # Convert any *pure metric* unit string ('10Kgs', '149G', '250 Ml') to the
    # 'kg' sentinel by scaling its quantity (GH #223 Layer 2).  '10Kgs' is
    # 10 kg -- relabelling it 'Kg' without scaling would be off by 10x, so we
    # scale instead.  Non-metric / container strings ('Basket', '10G Packet')
    # are left untouched.  Applies across every wave at this single choke point.
    for ucol, qcol, ccol in [('u_bought', 'quantity_bought', 'cfactor_bought'),
                             ('u_produced', 'quantity_produced', 'cfactor_produced'),
                             ('u_gifted', 'quantity_gifted', 'cfactor_gifted')]:
        if ucol in work.columns and qcol in work.columns:
            factor = work[ucol].map(_metric_kg_factor)
            # Skip rows that already have a per-row cfactor: those become an
            # exact Quantity_kg in _make, so scaling the quantity here as
            # well would double-count (GH #378 / Malawi migration).  Where
            # cfactor comes from is wave-dependent: IHS3+ take it solely
            # from the region-keyed conversion table, while IHS2 (2004-05)
            # has no such table and takes it only from a kilogram magnitude
            # read off the unit label itself ('50kg bag' -> 50), via
            # _extract_kg_conversion.  In neither case does it carry a
            # grams magnitude -- that is this loop's job (GH #878).
            has_cf = work[ccol].notna() if ccol in work.columns else False
            mask = factor.notna() & ~has_cf
            if mask.any():
                # Coerce the quantity column to float64 *in place* before the
                # masked write.  Stata reads quantities as float32; pandas 3.0
                # refuses to setitem a float64 product (e.g. q*1.3) back into a
                # float32 block when it isn't losslessly representable
                # (LossySetitemError).  Widening the column first keeps the
                # values identical and the assignment lossless.
                q = pd.to_numeric(work[qcol], errors='coerce').astype('float64')
                work[qcol] = q
                work.loc[mask, qcol] = q[mask] * factor[mask].astype(float)
                work.loc[mask, ucol] = 'kg'
            # Normalize any remaining raw unit *code* to the canonical
            # zero-padded-2 + lowercase-suffix form ('1'->'01', '4A'->'04a',
            # '10A'->'10a') so all waves match the #+name:u table (GH #383),
            # which then decodes them to Preferred Labels at finalize.
            work[ucol] = work[ucol].map(_norm_unit_code)

    def _make(source_label, quant_col, unit_col, value_col=None,
              cfactor_col=None):
        if quant_col not in work.columns:
            return None
        qty = pd.to_numeric(work[quant_col], errors='coerce')
        out = pd.DataFrame({
            't': work['t'].values,
            'i': work['i'].values,
            'j': work['j'].values,
            'u': (work[unit_col].values if unit_col in work.columns
                  else pd.NA),
            's': source_label,
            'Quantity': qty.values,
        })
        # Summable exact kg = native quantity x per-source cfactor (GH #378 /
        # Malawi migration).  NaN where no cfactor -> food_quantities falls
        # back to the unit->factor map.
        if cfactor_col is not None and cfactor_col in work.columns:
            out['Quantity_kg'] = (
                qty * pd.to_numeric(work[cfactor_col], errors='coerce')).values
        if value_col is not None and value_col in work.columns:
            out['Expenditure'] = pd.to_numeric(work[value_col],
                                               errors='coerce').values
        else:
            # Use np.nan (float64) rather than pd.NA so the all-missing
            # Expenditure column for produced/inkind pieces concatenates
            # with the same dtype as the populated 'purchased' piece.
            # Mismatched dtypes here trigger pandas 3.0's FutureWarning
            # about all-NA columns at pd.concat dtype inference.  Float
            # NaN is appropriate per CLAUDE.md "Pandas 3.0 Targets" --
            # numeric float columns prefer np.nan over pd.NA.
            out['Expenditure'] = np.nan
        return out

    pieces = []
    for src, qcol, ucol, vcol, ccol in [
        ('purchased', 'quantity_bought',   'u_bought',   'expenditure', 'cfactor_bought'),
        ('produced',  'quantity_produced', 'u_produced', None,          'cfactor_produced'),
        ('inkind',    'quantity_gifted',   'u_gifted',   None,          'cfactor_gifted'),
    ]:
        piece = _make(src, qcol, ucol, value_col=vcol, cfactor_col=ccol)
        if piece is not None:
            pieces.append(piece)

    if not pieces:
        raise ValueError(
            "food_acquired_to_canonical: no source columns "
            "(quantity_bought / quantity_produced / quantity_gifted) "
            "found in input"
        )

    from lsms_library.transformations import _finalize_canonical_food_acquired

    out = pd.concat(pieces, ignore_index=True)
    # Filter (qty>0 | exp>0; expenditure-only rows kept with NaN Quantity)
    # and sum genuine source-data duplicates -- e.g. two ``Other (Specify)``
    # rows under one (item, unit, source) key (observed 2013-14 HH 1508-006,
    # 2019-20) -- via the shared tail (GH #251).  Malawi has no Price column,
    # so Quantity/Expenditure summed with min_count=1 reproduces the prior
    # blanket ``.sum(min_count=1)`` exactly.
    out = _finalize_canonical_food_acquired(out)

    # Normalize food labels on the canonical 'j' level.
    out = apply_harmonize_food(out, wave, level='j')
    return out


def apply_harmonize_food(df, wave, level='i'):
    """Rename *level* of *df*'s index via Malawi's harmonize_food table.

    Builds a ``{wave-column-label -> Preferred Label}`` dict from
    ``../../_/categorical_mapping.org#harmonize_food``, normalizes each
    dict key with :func:`_normalize_label_key` so that case drift and
    encoding mojibake between the .dta source and the org table never
    silently break the mapping, then applies the rename at *level*.

    Parameters
    ----------
    df : pd.DataFrame
        DataFrame whose index includes a food-label level.
    wave : str
        Wave label (e.g. ``'2010-11'``) -- selects which column of
        ``harmonize_food`` carries the source-side labels.
    level : str, default 'i'
        Index level name carrying the food labels.  Phase 3 reshape
        passes ``'j'`` (food on the canonical j-axis).

    Returns
    -------
    pd.DataFrame
        ``df`` with food labels remapped to Preferred Labels where the
        wave column covers them; labels not in the map pass through
        unchanged.
    """
    from lsms_library.local_tools import get_categorical_mapping
    raw = get_categorical_mapping(tablename='harmonize_food',
                                  idxvars={'_k': wave},
                                  **{'_v': 'Preferred Label'})
    labelsd = {_normalize_label_key(k): v
               for k, v in raw.items()
               if pd.notna(k) and pd.notna(v)}
    return df.rename(index=labelsd, level=level)



# ---------------------------------------------------------------------------
# plot_features (GH #167)
# ---------------------------------------------------------------------------
# Lasting plot-level characteristics for the four buildable IHS/IHPS waves
# (2010-11, 2013-14, 2016-17, 2019-20).  Module C carries plot area (farmer
# estimate ag_c04a + unit ag_c04b, or GPS-measured ag_c04c in acres);
# Module D carries soil type (ag_d21), irrigation/water source (ag_d28a),
# and -- in 2010-11 & 2013-14 ONLY -- the tenure/acquire question ag_d03.
# 2016-17 & 2019-20 ag_mod_d have NO ag_d03 (ag_d02 there is "ID of
# Respondent", not tenure), so Tenure is NaN for those two waves.
#
# The C<->D merge is on (hhid, plotkey).  2004-05 (IHS2) is DEFERRED -- it
# has no standard plot roster.  See ../_/CONTENTS.org and the validated
# recon recipe slurm_logs/2026-06-03_session/RECON_Malawi.md.

ACRES_TO_HECTARES = 0.404686


def _malawi_code_map(tablename, here=None):
    """Load a {int code: Preferred Label} dict from the Malawi
    categorical_mapping.org table ``tablename`` (Code-keyed).

    Resolves the org file relative to this module first so wave-script
    CWDs (``Malawi/<wave>/_``) still find it.  Codes whose Preferred
    Label is missing / '---' map to pd.NA."""
    import os
    from lsms_library.local_tools import df_from_orgfile

    if here is None:
        here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, 'categorical_mapping.org'),
        os.path.abspath(os.path.join('..', '..', '_', 'categorical_mapping.org')),
        'categorical_mapping.org',
    ]
    orgfn = next((c for c in candidates if os.path.exists(c)), candidates[0])

    df = df_from_orgfile(orgfn, name=tablename, set_columns=True, to_numeric=True)
    out = {}
    for _, row in df.iterrows():
        c = row['Code']
        try:
            c = int(c)
        except (TypeError, ValueError):
            continue
        lab = row.get('Preferred Label')
        if pd.isna(lab) or str(lab).strip() in ('---', ''):
            out[c] = pd.NA
        else:
            out[c] = str(lab).strip()
    return out


def _map_codes(series, code_map):
    """Map a numeric (raw Stata code) Series through ``code_map``
    ({int: str}).  Returns a nullable-string Series, NaN where the code
    is absent from the map.  Source must be loaded with
    convert_categoricals=False so the codes are numeric."""
    out = pd.to_numeric(series, errors='coerce').astype('Int64').map(code_map)
    return out.astype('string').where(out.notna(), pd.NA)


BLANK_AREA_UNIT_KEY = 'Malawi::plot_features::blank-area-unit-acres'


def derive_blank_area_unit_acres(estimate, unit):
    """Return hectares only for estimates with a genuinely blank unit (GH #1967)."""
    acres = pd.to_numeric(estimate, errors='coerce').astype('Float64')
    hectares = acres * ACRES_TO_HECTARES
    return hectares.where(_blank(unit) & hectares.le(1000))


def _plot_area_estimate(estimate, raw_unit):
    """Use the same estimate, source label and assumption in a build and its trace."""
    est = pd.to_numeric(estimate, errors='coerce').astype('Float64')
    unit = pd.to_numeric(raw_unit, errors='coerce').astype('Float64')
    # A nullable comparison can redirect an NA to every replacement in
    # a chain of where() calls. Keep the blank-unit branch explicit.
    hectares = derive_blank_area_unit_acres(est, raw_unit)
    assumed = hectares.notna().astype('boolean')
    hectares = hectares.mask(unit.eq(1).fillna(False), est * ACRES_TO_HECTARES)
    hectares = hectares.mask(unit.eq(2).fillna(False), est)
    hectares = hectares.mask(unit.eq(3).fillna(False), est / 10000.0)
    hectares = hectares.where(hectares.le(1000))
    label = unit.mask(assumed, 1).map({1: 'acres', 2: 'hectares', 3: 'square meters'})
    return hectares, label.where(hectares.notna()), assumed


def plot_features_for_wave(t, df_c, df_d, colmap):
    """Build canonical ``plot_features`` for one Malawi IHS/IHPS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2010-11"``), used as the ``t`` index value.
    df_c : pd.DataFrame
        Module C (area) rows, loaded with convert_categoricals=False,
        with an ``hhid`` column already set to the canonical wave
        household id string (cs-17 prefix applied for the 2016-17
        cross-sectional half by the caller) and a ``plotkey`` column
        uniquely identifying the plot within the household.
    df_d : pd.DataFrame | None
        Module D (soil / irrigation / tenure) rows, same ``hhid`` /
        ``plotkey`` convention.  ``None`` is permitted (Tenure / SoilType
        / Irrigated then all NaN), but every buildable wave has one.
    colmap : dict
        Column-name map.  Keys:
            area_est   — farmer-estimated area column in df_c (ag_c04a)
            area_unit  — area unit code column in df_c (ag_c04b)
            area_gps   — GPS-measured area in acres in df_c (ag_c04c)
            soil_type  — soil-type code column in df_d (ag_d21)
            water_source — water-source code column in df_d (ag_d28a)
            acquire    — tenure/acquire code column in df_d (ag_d03);
                         omit (or absent) -> Tenure / PlotOwned NaN
                         (2016-17/2019-20)
            fallow     — cultivation-status code column in df_d (ag_d14);
                         omit (or absent) -> Fallow NaN
            erosion    — 1st erosion-control facility code column in df_d
                         (ag_d25a); omit (or absent) -> ErosionProtection NaN

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id)`` with columns
        ``Area`` (hectares, float — GPS-preferred), ``AreaUnit`` (str,
        source unit for Area), ``AreaSelfReported`` (hectares, float — the
        farmer-estimate area, NOT GPS-overridden, the WB
        ``area_self_reported``), ``Tenure`` (str), ``TenureSystem`` (str),
        ``PlotOwned`` (nullable bool — the WB ``plot_owned``, acquire codes
        1-5 = owned, 6-11 = not owned, from the same ag_d03 that drives
        Tenure; NaN where acquire is absent), ``SoilType`` (str),
        ``Irrigated`` (nullable bool), ``Fallow`` (nullable bool — the WB
        per-plot fallow flag, ag_d14 == 4 "Fallow"; the WB nb_fallow_plots
        is a count transform over this), and ``ErosionProtection``
        (nullable bool — the WB ``erosion_protection``, ag_d25a != 1
        i.e. any facility other than "No erosion control").  Latitude /
        Longitude are deferred (Malawi plot GPS is offset / redacted;
        GH #167).
    """
    c = colmap

    # C<->D merge on (hhid, plotkey).  Left-join keeps every area row;
    # D attributes are NaN where the plot is absent from Module D.
    df = df_c.copy()
    if df_d is not None and not df_d.empty:
        d_cols = ['hhid', 'plotkey'] + [
            df_d_col for df_d_col in (c.get('soil_type'),
                                      c.get('water_source'),
                                      c.get('acquire'),
                                      c.get('fallow'),
                                      c.get('erosion'))
            if df_d_col and df_d_col in df_d.columns]
        df = df.merge(df_d[d_cols].drop_duplicates(['hhid', 'plotkey']),
                      on=['hhid', 'plotkey'], how='left')

    idx_i = df['hhid'].astype('string')
    plot_id = df['plotkey'].astype('string')

    # Area: prefer GPS-measured (ag_c04c, acres), else farmer estimate
    # (ag_c04a) converted via its unit code (ag_c04b: 1=Acre, 2=Hectare,
    # 3=Square Meters, 4=Other).
    area_ha = pd.Series(pd.NA, index=df.index, dtype='Float64')

    gps_col = c.get('area_gps')
    if gps_col and gps_col in df.columns:
        gps_acres = pd.to_numeric(df[gps_col], errors='coerce').astype('Float64')
        # Plausibility clamp: > 2500 acres (~1000 ha) is a data-entry
        # error for Malawi smallholder plots; drop to NaN (GH #167).
        gps_acres = gps_acres.where((gps_acres <= 2500) | gps_acres.isna(), pd.NA)
        area_ha = gps_acres * ACRES_TO_HECTARES

    # AreaSelfReported: the farmer-estimate area in hectares, kept as its
    # OWN column (the WB ``area_self_reported``), distinct from the
    # GPS-preferred ``Area`` above.  Reported item attribute, never
    # GPS-overridden.
    est_ha = pd.Series(pd.NA, index=df.index, dtype='Float64')
    est_col = c.get('area_est')
    unit_col = c.get('area_unit')
    area_unit = pd.Series('acres', index=df.index, dtype='string').where(area_ha.notna())
    assumed = pd.Series(False, index=df.index, dtype='boolean')
    if est_col and unit_col and est_col in df.columns and unit_col in df.columns:
        est_ha, label, assumed = _plot_area_estimate(df[est_col], df[unit_col])
        # GPS is always in acres, including a recorded zero. Only the
        # estimate fallback takes its label from ag_c04b (GH #1967 E).
        area_unit = area_unit.fillna(label)
        area_ha = area_ha.fillna(est_ha)

    # SoilType
    soil_type = pd.Series(pd.NA, index=df.index, dtype='string')
    soil_col = c.get('soil_type')
    if soil_col and soil_col in df.columns:
        soil_type = _map_codes(df[soil_col], _malawi_code_map('harmonize_soil'))

    # Irrigated: derived from water-source code (ag_d28a).  Code 7 =
    # 'Rainfed/No irrigation' is the only non-irrigated value; any other
    # recorded code means the plot is irrigated.  NaN where unrecorded.
    irrigated = pd.Series(pd.NA, index=df.index, dtype='boolean')
    water_col = c.get('water_source')
    if water_col and water_col in df.columns:
        wcode = pd.to_numeric(df[water_col], errors='coerce').astype('Int64')
        irrigated = (wcode != 7).astype('boolean')
        irrigated = irrigated.where(wcode.notna(), pd.NA)

    # Tenure / TenureSystem / PlotOwned from the acquire code (ag_d03),
    # present in 2010-11 & 2013-14 only.  Absent -> all NaN (2016-17 /
    # 2019-20: the WB derives plot_owned from the Module B2 parcel-tenure
    # roster there, a different grain -- left NaN here rather than joined,
    # matching how Tenure already behaves for those waves).
    tenure = pd.Series(pd.NA, index=df.index, dtype='string')
    tenure_system = pd.Series(pd.NA, index=df.index, dtype='string')
    plot_owned = pd.Series(pd.NA, index=df.index, dtype='boolean')
    acq_col = c.get('acquire')
    if acq_col and acq_col in df.columns:
        acode = pd.to_numeric(df[acq_col], errors='coerce').astype('Int64')
        tenure = _map_codes(acode, _malawi_code_map('harmonize_tenure'))
        # Leasehold acquire code (6) -> TenureSystem 'leasehold'.
        tenure_system = pd.Series(pd.NA, index=df.index, dtype='string')
        tenure_system = tenure_system.where(acode != 6, 'leasehold')
        # PlotOwned: the WB plot_owned recode of ag_d03 -- codes 1-5
        # (granted / inherited / bride price / purchased with or without
        # title) = owned; 6-11 (leasehold / rent / tenant / borrowed /
        # squatter / other) = not owned.  NaN where the acquire code is
        # itself missing.
        plot_owned = ((acode >= 1) & (acode <= 5)).astype('boolean')
        plot_owned = plot_owned.where(acode.notna(), pd.NA)

    # Fallow: the WB per-plot fallow flag -- cultivation-status code
    # ag_d14 == 4 ("Fallow").  Any other recorded status (cultivated,
    # rented/given out, forest, pasture, other) = not fallow; NaN where
    # the status is unrecorded.  The WB nb_fallow_plots is a count
    # transform over this item flag (NOT stored here).
    fallow = pd.Series(pd.NA, index=df.index, dtype='boolean')
    fallow_col = c.get('fallow')
    if fallow_col and fallow_col in df.columns:
        fcode = pd.to_numeric(df[fallow_col], errors='coerce').astype('Int64')
        fallow = (fcode == 4).astype('boolean')
        fallow = fallow.where(fcode.notna(), pd.NA)

    # ErosionProtection: the WB erosion_protection recode of the 1st
    # erosion-control facility code ag_d25a -- code 1 = "No erosion
    # control" -> False; any other recorded facility (terraces, bunds,
    # gabions, vetiver, tree belts, drainage, ...) -> True.  NaN where
    # unrecorded.
    erosion_protection = pd.Series(pd.NA, index=df.index, dtype='boolean')
    ero_col = c.get('erosion')
    if ero_col and ero_col in df.columns:
        ecode = pd.to_numeric(df[ero_col], errors='coerce').astype('Int64')
        erosion_protection = (ecode != 1).astype('boolean')
        erosion_protection = erosion_protection.where(ecode.notna(), pd.NA)

    out = pd.DataFrame({
        't':                t,
        'i':                idx_i.values,
        'plot_id':          plot_id.values,
        'Area':             area_ha.values,
        'AreaUnit':         area_unit.values,
        'AreaSelfReported': est_ha.values,
        'Tenure':           tenure.values,
        'TenureSystem':     tenure_system.values,
        'PlotOwned':        plot_owned.values,
        'SoilType':         soil_type.values,
        'Irrigated':        irrigated.values,
        'Fallow':           fallow.values,
        'ErosionProtection': erosion_protection.values,
    })
    # Follow the first nonmissing estimate even if GPS supplies Area.
    out['_assumed'] = assumed.where(est_ha.notna()).values
    # GH #637 -- what this groupby actually does, measured rather than assumed.
    #
    # Audited cold across all six (wave x half) builds by patching
    # DataFrameGroupBy.first in-process and driving the wave scripts with
    # runpy (an in-process patch cannot see a `materialize: make` subprocess).
    # Result: ZERO groups of more than one row on a non-null plot_id, in every
    # wave.  So `.first()` collapses nothing real and cannot assemble the
    # skipna COMPOSITE that #637 is about -- there are no duplicate rows for it
    # to compose.  Module C is one row per plot, and (hhid, plotkey) identifies
    # that plot: no two plots collide on it, and format_id merges no two
    # distinct ids (both would show up here as duplicate groups, and neither
    # does).  Left in place as a guard, not removed: it is free, and the wave
    # scripts' `assert df.index.is_unique` depends on the frame being unique.
    #
    # "0 duplicates" ALONE would not license that verdict -- a key drawn from
    # the WRONG NAMESPACE also yields 0, because every row becomes its own
    # distinct "household" (the Tanzania shocks inversion, #637 trap 3).  So
    # the namespace was checked separately and PER WAVE against the roster:
    # 100% of `i` present in household_roster for 2010-11 / 2013-14 / 2016-17 /
    # 2019-20 alike, matching literally rather than vacuously.  Pinned by
    # tests/test_gh637_malawi_first_sites.py.
    #
    # What the audit DID find is a silent deletion, which is now explicit.
    # `groupby()` defaults to dropna=True, so a row whose plot_id is NULL was
    # being DROPPED here without a word (GH #323 §3b's delete-and-report, in a
    # country script rather than in core):
    #
    #     2010-11 275   2013-14 158   2016-17 27 + 6   2019-20 0 + 2   = 468
    #
    # Those rows are empty Module C roster stubs, not plots: 0 of all 468
    # carries a non-null value in ANY of ag_c04a / ag_c04b / ag_c04c, i.e. no
    # farmer-estimated area, no unit and no GPS area.  A row with no plot id
    # and no measurement cannot go into a (t, i, plot_id) table, so dropping it
    # is right -- but it should say so.  Dropping them here first leaves the
    # returned frame bit-for-bit what it was.
    out = out.dropna(subset=['plot_id'])
    out = out.groupby(['t', 'i', 'plot_id'], as_index=False).first()
    out = out.set_index(['t', 'i', 'plot_id'])
    assumed = out.pop('_assumed')
    if assumed.any():
        out['Derivation'] = pd.Series(BLANK_AREA_UNIT_KEY, index=out.index,
                                      dtype='string').where(assumed)
    return out


# --- crop_production / harvest (GAP 1) ----------------------------------
# Item-level (t, i, plot, crop) harvest feature.  Two source modules feed
# the plot-crop grain:
#   * Module G  — seasonal (rainy-season) crop harvest, one row per
#     (plot, crop).  Crop codes 1-48 (harmonize_crop).
#   * Module P  — perennial / tree-crop harvest, one row per (plot, crop).
#     Crop codes offset +1000 (1001-1018) to disambiguate the namespace,
#     exactly as the World Bank cleaning code does (MWI_IHPS1.do:59).
# Two further modules carry the SALE, but only at the household-crop grain
# (NO plot id in the questionnaire):
#   * Module I  — seasonal harvest sale, one row per (hh, crop).
#   * Module Q  — perennial harvest sale, one row per (hh, crop).
# We therefore attach the REPORTED Quantity_sold / Value_sold to a
# plot-crop row ONLY when that (i, crop) is grown on exactly one plot, so
# the reported value unambiguously belongs to that single plot-crop.
# Where a crop spans several plots, the sale is not plot-resolvable and
# those columns stay NaN -- we never fabricate a per-plot split of a
# household-level reported figure.  Everything aggregate (harvest_kg,
# yield, share_kg_sold, main_crop, value-shares) is a transformations.py
# concern, NOT a stored column.

# Module G/I/P/Q "non-standard unit" codes -> months map is for dates;
# the 1-12 month codes are the standard Stata month value labels.
_MONTH_CODES = {i: i for i in range(1, 13)}  # months stored as 1-12 ints

#: IHS4/IHS5 perennial (Module P) RECODE, GH #869.  The instrument renamed
#: four groups of its perennial crop codes between IHPS (2013-14) and IHS4
#: (2016-17): cassava 1 -> 100, "OTHER (SPECIFY)" 18 -> 21, and the tree
#: classes FODDER/FERTILISER/FUEL WOOD (absent pre-IHS4) entered as
#: 1800/1900/2000 -- verified against each wave's own Stata value labels
#: (2016-17 ag_mod_p.dta `ag_p0c` 100='cassava'; 2010-11 ag_p0d 1='cassava'
#: / 18='OTHER (SPECIFY)'; 2019-20 identical to 2016-17, panel halves too).
#: EPAR records the same recode (Malawi IHS/Nonstandard Unit Conversion
#: Factors/README.md).  Keyed on the code AFTER the +1000 offset
#: `_crop_codes(perennial=True)` applies, so 1100 -> 1001 ('Cassava'), and
#: value-identical to the offset alone for every IHS3/IHPS code, which is
#: why it needs no wave conditioning.  The 2016-17/2019-20 SALE module
#: (Module Q `crop_code`) did NOT take the recode -- it still codes cassava
#: 1 and other 18 in those waves (its rows are dropped downstream when no
#: harvest row carries their code, i.e. "planted but no harvest reported").
#: 1039 -> 39: Modules P and Q list sugar cane under its SEASONAL code 39 (2013-14
#: Module I labels 39 SUGAR CANE; its P / Q columns carry the code with no label; 23 P
#: rows and 13 Q sales there, 1 P row in 2010-11; 12 of the 13 sold by the ox-cart, GH
#: #1457).  `harmonize_crop` has 39 and no 1039.
_PERENNIAL_RECODE = {1100: 1001, 1021: 1018, 2800: 2800, 2900: 2900,
                     3000: 3000, 1039: 39}


def _crop_codes(series, perennial=False):
    """Map a numeric crop-code Series through harmonize_crop, applying
    the +1000 perennial offset first when ``perennial`` is True, then the
    IHS4/IHS5 Module P recode of ``_PERENNIAL_RECODE`` (GH #869).  Source
    must be loaded convert_categoricals=False (numeric codes)."""
    codes = pd.to_numeric(series, errors='coerce').astype('Int64')
    if perennial:
        codes = (codes + 1000).replace(_PERENNIAL_RECODE)
    cmap = _malawi_code_map('harmonize_crop')
    out = codes.map(cmap)
    return out.astype('string').where(out.notna(), pd.NA), codes


# Sentinel for a harvest record whose condition code is NULL or outside the
# instrument's own 1/2/3 scheme, and for the perennial Module P, which asks
# no shelled/unshelled question.  (IHS4 / IHS5 / IHS6 Module P asks FRESH / DRY,
# `ag_p09_1`; that answer is served in the `condition_native` column, not on
# this level, GH #2193.)  A real value, never NA: a null index key is
# silently dropped by a duplicate collapse (GH #323 §3b), and `condition` is
# an index level of crop_production.  Distinct from `shell_not_applicable`,
# which is the survey's own answer 3 ("this crop has no shell").
_CONDITION_UNKNOWN = 'unknown_condition'

#: The epistemic crop sentinel (GH #1119/#1120): a harvest line the file gives no crop
#: code, served under it since GH #2195; the seed table's missing crop uses the same word.
UNKNOWN_CROP = 'unknown_crop'

_CONDITION_TABLE = 'harmonize_crop_condition'

#: Module P's own question on the state of the harvest, IHS4 / IHS5 / IHS6 (2016-17,
#: 2019-20, 2024-25): "What was the condition of [TREE/PERM CROP]?" 1 FRESH, 2 DRY,
#: 3 NOT APPLICABLE (GH #2193).
P_CONDITION_NATIVE = 'ag_p09_1'


def p_condition_labels(path):
    """The value labels of ``ag_p09_1`` in one Module P file, spelled as that file spells them.

    ``None`` where the file does not carry the question (2010-11, 2013-14).  The labels are
    returned as the file spells them, stripped: the 2016-17 cross-section labels 1 and 2
    ``fresh`` / ``dry``, every other file ``FRESH`` / ``DRY``; 3 is ``NOT APPLICABLE.``
    everywhere.  What is served is ``_condition_word`` of each: upper case, and NA for the
    not-applicable code (ruling @ligon 2026-12-21, GH #2193)."""
    from lsms_library.local_tools import get_dataframe
    cats = get_dataframe(str(path), categories_only=True)
    if P_CONDITION_NATIVE not in cats:
        return None
    return {int(code): str(label).strip() for code, label in cats[P_CONDITION_NATIVE].items()}


def _condition_word(label):
    """The served word for one ``ag_p09_1`` value label: the file's word in upper case, so
    the 2016-17 cross-section's ``fresh`` / ``dry`` and every other file's ``FRESH`` /
    ``DRY`` are one value; ``None`` for the not-applicable code, a skip and not a condition
    (ruling @ligon 2026-12-21, GH #2193)."""
    word = str(label).strip().upper()
    return None if word.rstrip('.').strip() == 'NOT APPLICABLE' else word


def _native_conditions(raw, labels, source):
    """``condition_native``: a recorded ``ag_p09_1`` code as its own label; a blank is NA.

    The label is the file's own word, upper-cased; the not-applicable code is NA
    (:func:`_condition_word`).  Refuses a code the file does not label, and a file that
    labels none: a code is served only as the file's own word for it, never as a code
    (GH #2193)."""
    codes = pd.to_numeric(raw, errors='raise').astype('Float64')
    labels = {int(k): _condition_word(v) for k, v in labels.items()} if labels else labels
    held = codes.dropna()
    if len(held) and not labels:
        raise ValueError(f'{source}: {raw.name} is answered but the file labels none of it')
    if held.ne(held.round()).any():
        raise ValueError(f'{source}: {raw.name} holds a non-integral code')
    held = held.astype('Int64')
    unlabelled = sorted(set(held.astype(int)) - set(labels or {}))
    if unlabelled:
        raise ValueError(f'{source}: {raw.name} codes with no value label: {unlabelled}')
    return codes.astype('Int64').map(labels or {}).astype('string')

#: Code -> un-collapsed crop VARIETY label; see `categorical_mapping.org`.
_VARIETY_TABLE = 'harmonize_crop_variety'


def _crop_conditions(series):
    """Map a raw ag_g13c (S/U) code Series to the canonical ``condition``.

    Codes 1/2/3 -> shelled / unshelled / shell_not_applicable, through the
    ``harmonize_crop_condition`` table in ``categorical_mapping.org``.
    Everything else -- NULL, and the handful of off-scheme values the source
    carries (2013-14 has one 5; the 2016-17 panel has 15, 10 and a
    NON-INTEGRAL 4.5) -- becomes ``unknown_condition``.

    The non-integral value is why this does not go through
    ``.astype('Int64')`` like the other code maps: pandas 3.0 raises
    ``TypeError: cannot safely cast non-equivalent float64 to int64`` on
    4.5 rather than coercing it.
    """
    cond_map = _malawi_code_map(_CONDITION_TABLE)
    raw = pd.to_numeric(series, errors='coerce')

    def _one(x):
        if pd.isna(x) or not float(x).is_integer():
            return pd.NA
        return cond_map.get(int(x), pd.NA)

    out = raw.map(_one)
    return out.astype('object').where(out.notna(), _CONDITION_UNKNOWN)


# --- harvest/sale UNIT other-specify text that restates a coded unit -------
#
# GH #856 (step 2, approved by @ligon 2026-10-22).  The crop-harvest unit code
# list printed in 2010-11 for Module G (ag_g13b), P (ag_p09b), I (ag_i02b) and
# Q (ag_q02b) offers 3 = 90 KG BAG and 11 = BASKET (DENGU).  In IHS4/IHS5
# (2016-17, 2019-20) the value labels of G, I and Q DROP both codes (G's
# drops 3 already in 2013-14), and those files carry ZERO rows on either
# code -- against 599 and 1,484 Module G rows in 2010-11.  Respondents wrote
# them under 13 = OTHER (SPECIFY) instead, with the unit in the specify text
# (ag_g13b_oth / ag_p09b_oth / ag_i02b_oth / ag_q02b_oth).  P kept both codes;
# its few restatements are slips, recovered the same way so that a P harvest
# and its Q sale stay comparable.
#
# The recovery recodes such a row's INTEGER code back to 3 or 11 before
# `harmonize_crop_unit` is consulted, so it is served exactly the `u` label a
# 2010-11 code-3 / code-11 row is served and `u` is continuous across waves.
# It is a label harmonisation of the survey's own answer (the same class as
# `harmonize_crop_unit` and `_PERENNIAL_RECODE`), not a constructed value, so
# it carries no `Derivation` key; the rows recovered are COUNTED in
# `attrs['unit_text_recovered']`.  `Quantity` is the respondent's count of
# those units and is never touched.
#
# SCOPE: only the two codes the 2016-17 / 2019-20 G, I and Q lists DROPPED --
# 3 (90 KG BAG) and 11 (BASKET (DENGU)) -- are recovered.  A text restating a
# code still on the list (e.g. '50 KG BAG' = code 2, 'PAIL ...', 'BUNCH',
# 'PLATE', 'PIECE', 'BALE', 'OX-CART') is deliberately left as typed: the
# respondent could have used that code and did not, which is a different
# question (a possible follow-up, see CONTENTS.org).
#
# EXACT matches only, after `_normalise_unit_text` (strip, collapse
# whitespace, upper-case), against strings measured in OUR files
# (slurm_logs/isa_backlog_2026-10-21/856-harvest-unit-text/) -- no regex, no
# outside list.  Deliberately NOT recovered, so they stay 'Other (Specify)':
#   * a count prefix, or a typo that could be another size: '1 90 KG',
#     '09KG BAG' (a 9 kg bag?);
#   * any basket or dengu QUALIFIED by a size, weave or content, because
#     code 11 names no size and a qualified one may not be that unit:
#     'BASKET (LARGE)', 'BASKET (SMALL)', 'LARGE BASKET(S)', 'SMALL BASKET',
#     'MEDIAM BASKET', 'LARGE DENGU', 'DENGU(LARGE)', 'DENGU(GOGODA)',
#     'WEAVING BASKET', 'MEDIUM WEAVING BASKET', 'BASKET OF ...';
#   * every bag of a size the lists never had a code for ('70 KG BAG',
#     '100 KG BAG', ...).
# Judgement calls, each recorded for maintainer review:
#   * plain 'BASKET' / 'BASKETS' / 'BUSKET' -> the dengu, the only basket the
#     code list offers;
#   * a bare weight with no container word ('90KG', '90 KG', '90KGS',
#     '90 KGS': 21 lines) -> the 90 kg bag (same kilograms; the label says
#     'Bag');
#   * the two unambiguous bag typos '90 KG BAD' and '90KG BAY' (1 line each)
#     -> the 90 kg bag, as the basket typos 'BUSKET' / 'BASKET (DENGUE)' map;
#   * 'BASKET (BAMBOO)' -> the dengu.  RULING (@ligon, 2026-10-22): the only
#     bamboo-basket spelling in our files, 13 Module I lines in 2016-17; the
#     same households' harvest rows say 'DENGU' / 'BASKET' for the same crop;
#   * 'BASKET (UNSPECIFIED SIZE)' -> the dengu.  DECISION (Sue, coordinator,
#     2026-10-22; for maintainer review at the PR): 61 lines, 59 of them
#     Module Q 2016-17.  "Unspecified size" names no size, so it is the plain
#     basket, which already maps -- as Malawi's own `u` table keeps plain
#     'Heap' as the size-free unit distinct from the sized heaps.
_UNIT_OTHER_SPECIFY = 13
_UNIT_TEXT_RECODE = {
    3: frozenset({
        '90 KG BAG', '90KG BAG', '90 KG BAGS', '90KG BAGS', '90KGBAG',
        '90 KGBAG', '90KG', '90 KG', '90KGS', '90 KGS', 'BAGS OF 90 KGS',
        '90 KG BAD', '90KG BAY',                # typos of the bag
    }),
    11: frozenset({
        'DENGU', 'BASKET', 'BASKETS', 'BUSKET',
        'BASKET (DENGU)', 'BASKET(DENGU)', 'BASKET ( DENGU)',
        'BASKET ( DENGU )', 'BASKET (DENGUE)', 'BASKET DENGU',
        'BASKET-DENGU', 'BASKET/ DENGU', 'DENGU/BASKET', 'DENGU ( BASKET )',
        'DENGU( BASKET )', 'DENGU/BUSKET', 'BUSKET/DENGU',
        'BASKET (BAMBOO)',                      # ruling, @ligon 2026-10-22
        'BASKET (UNSPECIFIED SIZE)',            # decision, Sue 2026-10-22
    }),
}


def _normalise_unit_text(series):
    """Strip, collapse internal whitespace and upper-case a specify-text
    Series; blank -> NA.  The form `_UNIT_TEXT_RECODE` is written in."""
    s = pd.Series(series).astype('string').str.strip()
    s = s.str.replace(r'\s+', ' ', regex=True).str.upper()
    return s.where(s.notna() & (s != ''), pd.NA)


#: GH #1228: seasonal code 48 is OTHER (SPECIFY).  A crop name the line's crop text
#: states (2010-11: its own Module G specify text; 2016-17 / 2019-20: its plot's single
#: Module D "Other Crop" text, `module_d_other_crop_text`), in the form
#: `_normalise_unit_text` writes, and the label that line is served.  Exact strings
#: from a measured list, never a pattern.
#: The label is `harmonize_food`'s, so it is the same string food_acquired.j
#: carries in every wave.  No crop code is reserved for it: the instrument has
#: none, so `_crop_code` and `production_obs` stay the recorded 48 and the sale
#: attach, which keys on the code, does not move.
_CROP_OTHER_SPECIFY = 48
#: Measured spellings (CONTENTS.org, 2026-11-13): 2010-11's own G text and 2016-17's
#: Module D text write COWPEAS.  2019-20's Module D text writes COW PEAS.
#: Every route reads this table. Keep the two source-specific #1724
#: inferences inside derive_cowpea_from_crop_text, below.
_CROP_TEXT_RECODE = {'COWPEAS': 'Cowpea (Khobwe)', 'COW PEAS': 'Cowpea (Khobwe)'}
#: GH #1228, ruling @ligon 2026-12-01: one local name, admitted from ONE text only.
#: The key is the crop-text COLUMN a block hands `derive_cowpea_from_crop_text`;
#: `ag_g0d_os` is 2010-11 Full_Sample Module G's own specify text, which no other wave
#: ships.  The Guide to Agricultural Production (printed p.151, section 3.2.6) names
#: Nseula as cowpea (CONTENTS.org, 2026-11-27).  Measured (CONTENTS.org, 2026-12-02):
#: exactly NSEULA on 77 code-48 lines, each alone on its plot, so no served key
#: is shared with another line.  A standalone NSEULA in Module D stays
#: unmapped, and an NSEULA on another code keeps that code's label (code 48 only).
_OWN_G_CROP_TEXT_RECODE = {'ag_g0d_os': {'NSEULA': 'Cowpea (Khobwe)'}}


#: GH #1228, ruling @ligon 2026-11-13 ("Register all waves"): the relabel is a
#: registered derivation (`_/derivations.yml`), one rule served in two tables, so one
#: name under each table's key.  Stamped on every row whose `crop` it set.
CROP_TEXT_KEYS = {'crop_production': 'Malawi::crop_production::cowpea-from-crop-text',
                  'plot_inputs': 'Malawi::plot_inputs::cowpea-from-crop-text'}
#: The waves whose code-48 lines have a crop text the build reads.
CROP_TEXT_WAVES = ('2010-11', '2016-17', '2019-20')
# Private source witness, not the final display label (GH #1724).
_CROP_TEXT_WITNESS = '_crop_from_text'


def derive_cowpea_from_crop_text(label, df, cropcode, crop_text, *, t=None, hhid=None):
    """Relabel eligible code-48 lines from exact crop text in the named source.

    The registered rule ``Malawi::{crop_production,plot_inputs}::cowpea-from-crop-text``.
    Returns ``(label, named)``: the labels, and a boolean array of the lines
    relabelled.  ``crop_text`` names the line's crop text: its own Module G
    specify column in 2010-11 (``ag_g0d_os``), the plot's single Module D
    "Other Crop" text in 2016-17 / 2019-20 (`module_d_other_crop_text`), or
    None for a wave with neither (2013-14, CONTENTS.org, GH #856 / #1228).
    The text column ``ag_g0d_os`` also admits the spellings in
    `_OWN_G_CROP_TEXT_RECODE` (NSEULA, ruling 2026-12-01). For the two
    2026-12-27 inferences, ``t`` identifies the wave. In 2016-17, ``hhid``
    names the column with the wave script's prefixed household keys.
    """
    if crop_text is None:
        return label, np.zeros(len(df), dtype=bool)
    recode = {**_CROP_TEXT_RECODE, **_OWN_G_CROP_TEXT_RECODE.get(crop_text, {})}
    text = _normalise_unit_text(df[crop_text])
    # #1724, 2026-12-27. The corroborating H/I records do not name G
    # lines. Only the IHS3 line's own text or the already resolved IHS4
    # D20 answer supplies the match. The panel has no cs-17- prefix.
    if t == '2010-11' and crop_text == 'ag_g0d_os':
        recode['MSEWULA'] = 'Cowpea (Khobwe)'
    matched = text.map(recode).astype('string')
    if t == '2016-17' and crop_text == D20_TEXT_COL and hhid is not None:
        ihs4 = df[hhid].astype('string').str.startswith('cs-17-', na=False)
        compound = text.eq('COWPEAS(NSEULA)').fillna(False)
        matched.iloc[ihs4.to_numpy(dtype=bool) & compound.to_numpy(dtype=bool)] = 'Cowpea (Khobwe)'
    code = pd.to_numeric(df[cropcode], errors='coerce')
    named = (code.eq(_CROP_OTHER_SPECIFY).fillna(False).to_numpy(dtype=bool)
             & matched.notna().to_numpy(dtype=bool))
    out = label.astype('string').copy()
    out[named] = matched[named].array
    return out, named


def _crop_text_labels(label, df, cropcode, crop_text, *, t=None, hhid=None):
    """`derive_cowpea_from_crop_text`, under the name the blocks have always called."""
    return derive_cowpea_from_crop_text(label, df, cropcode, crop_text, t=t, hhid=hhid)


def union_derivation_key(existing, add, key):
    """``existing`` Derivation values with ``key`` joined in where ``add`` is true.

    Two keys on one row are their sorted distinct union, joined by
    ``derivations.MULTI_SEP`` (the registry's own rule), so a row the sale-basis
    ladder already keyed keeps that key beside this one.  Returns a ``string`` array.
    """
    from lsms_library.derivations import MULTI_SEP
    out = []
    for value, more in zip(existing, np.asarray(add, dtype=bool)):
        keys = (set() if value is None or pd.isna(value) or str(value) == ''
                else set(str(value).split(MULTI_SEP)))
        if more:
            keys.add(key)
        out.append(MULTI_SEP.join(sorted(keys)) if keys else pd.NA)
    return pd.array(out, dtype='string')


# --- GH #1228, 2016-17 / 2019-20: the crop name is in Module D -------------
#
# Ruling (@ligon, 2026-11-12, "Join D, single-text only"): after a read-only
# check that Modules D and G share the season reference, relabel the later
# waves' 'Other' G lines from Module D's text, only where the plot has exactly
# one 'Other Crop' text; Module I code-48 sales move by the same rule; local
# names stay unmapped.  The season precondition is accepted as met (@ligon,
# 2026-11-13): the household's reference season is Module X hh_x02, to which the
# IHS4 / IHS5 forms tie D-0, G-0 and I-0 (CONTENTS.org, 2026-11-13).
#
# After 2013-14 Module G carries no crop-name text.  Module D question 20 lists
# the plot's crops in five code slots and names each OTHER (SPECIFY) crop in its
# own text: ag_d20_oth "Other Crop" for code 48 (all four later halves), and,
# in 2019-20 Cross_Sectional only, ag_d20b_oth "Other Crop 2" for code 49
# (D20's value labels there: 48 OTHER SPECIFY 1, 49 OTHER SPECIFY 2).  A G line
# coded 48 is the plot's D20 code-48 entry, so ag_d20_oth names it, and only
# ag_d20_oth: ag_d20b_oth never feeds a code-48 line.  A line is named only
# where the join is unambiguous: exactly one D row for the plot, exactly one
# text on the plot (the ruling's words, so a plot naming both its Other crops
# keeps 'Other'), that text in ag_d20_oth, exactly one code-48 slot in D and one
# code-48 line in G.  Everything else keeps 'Other', counted by reason on
# `attrs['crop_text_left_other']`.
_D20_SLOTS = ('ag_d20a', 'ag_d20b', 'ag_d20c', 'ag_d20d', 'ag_d20e')
#: The text naming code 48's crop, and the one naming code 49's (2019-20 XS only).
_D20_TEXT_48 = 'ag_d20_oth'
_D20_TEXTS = (_D20_TEXT_48, 'ag_d20b_oth')
#: The columns `module_d_other_crop_text` reads, beside the household id.
D20_COLUMNS = ('gardenid', 'plotid', *_D20_SLOTS, *_D20_TEXTS)
#: Why a G line got no single Module D text (`module_d_other_crop_text`).
D20_SINGLE = 'single'
_D20_REASONS = ('key_incomplete', 'no_d_row', 'd_not_unique', 'no_text', 'multi_text',
                'text_not_for_code_48', 'text_no_other_slot', 'text_multi_other_slot',
                'g_multi_other_on_plot')


def module_d_other_crop_text(g, d, *, cropcode, hhid='hhid'):
    """The one Module D "Other Crop" text of each Module G line's plot (GH #1228).

    ``g`` and ``d`` are one source half's Modules G and D, each already carrying
    the ``hhid`` string column the wave script builds (prefix included), and
    their own ``gardenid`` / ``plotid``.  ``cropcode`` is G's crop code column.
    Returns ``(text, reason)``, two string Series aligned to ``g.index``: the
    plot's normalised text where ``reason == 'single'``, NA otherwise, and the
    reason (``D20_SINGLE`` or one of ``_D20_REASONS``).  The text is handed to
    `_harvest_block` / `_seed_block` as ``crop_text``. The code-48 rule
    in `derive_cowpea_from_crop_text` decides which names are eligible.
    """
    texts = [c for c in _D20_TEXTS if c in d.columns]
    slots = [c for c in _D20_SLOTS if c in d.columns]
    if _D20_TEXT_48 not in texts or len(slots) != len(_D20_SLOTS):
        raise KeyError(f'Module D question 20 columns missing: texts {texts}, slots {slots}')
    keys = ['_k_h', '_k_g', '_k_p']

    def _keys(df):
        return pd.DataFrame({'_k_h': df[hhid].astype('string').values,
                             '_k_g': df['gardenid'].apply(format_id).astype('string').values,
                             '_k_p': df['plotid'].apply(format_id).astype('string').values})

    dk = _keys(d)
    codes = pd.DataFrame({c: pd.to_numeric(d[c], errors='coerce').values for c in slots})
    words = pd.DataFrame({c: _normalise_unit_text(d[c]).values for c in texts})
    dk['_n_other'] = codes.eq(_CROP_OTHER_SPECIFY).sum(axis=1).values
    dk['_n_text'] = words.notna().sum(axis=1).values
    # Code 48's own text, never another slot's (red team F2, 2026-11-13).
    dk['_text'] = words[_D20_TEXT_48].astype('string').values
    dk = dk[dk[keys].notna().all(axis=1).to_numpy()]
    dk['_n_rows'] = dk.groupby(keys)['_k_h'].transform('size')
    dk = dk.drop_duplicates(keys)
    gk = _keys(g)
    gk['_pos'] = np.arange(len(g))
    complete = gk[keys].notna().all(axis=1).to_numpy()
    g48 = pd.to_numeric(g[cropcode], errors='coerce').eq(_CROP_OTHER_SPECIFY).fillna(False).to_numpy()
    gk['_g48'] = g48 & complete
    gk['_n_g48'] = gk.groupby(keys, dropna=False)['_g48'].transform('sum')
    m = gk.merge(dk, on=keys, how='left', validate='m:1').sort_values('_pos')
    # Plain float counts (NaN where no D row), so every comparison below is a bool array.
    n = {c: pd.to_numeric(m[c], errors='coerce').astype('float64').to_numpy()
         for c in ('_n_rows', '_n_text', '_n_other', '_n_g48')}
    incomplete = ~complete[m['_pos'].to_numpy()]
    own = pd.Series(m['_text'].to_numpy(), dtype='string').notna().to_numpy()
    reason = np.select(
        [incomplete, np.isnan(n['_n_rows']), n['_n_rows'] > 1,
         n['_n_text'] == 0, n['_n_text'] >= 2, ~own,
         n['_n_other'] == 0, n['_n_other'] >= 2, n['_n_g48'] > 1],
        list(_D20_REASONS), default=D20_SINGLE)
    reason = pd.Series(reason, index=g.index, dtype='string')
    text = pd.Series(m['_text'].to_numpy(), index=g.index, dtype='string').where(reason.eq(D20_SINGLE))
    return text, reason


def read_module_d_columns(path, usecols):
    """Read only ``usecols`` of a Module D file through its held DVC blob.

    For 2016-17 ``Cross_Sectional/ag_mod_d.dta``, which a full read cannot decode
    (a latin-1 byte in ``ag_d55_2oth``).  The same route as the 2016-17
    ``plot_inputs`` / ``plot_features`` / ``plot_labor`` ``_read_usecols``: the
    sidecar-resolved L1 blob, else ``DVCFS.open``, decoded with
    ``apply_value_formats=False`` from a temporary copy.  ``path`` is absolute or
    relative to the caller's cwd (a wave script's ``'../Data/...'``).  Columns of
    ``usecols`` the file does not carry are skipped (its metadata is read first,
    as the 2016-17 ``plot_labor`` reader does).
    """
    import os
    import tempfile
    from pathlib import Path
    import pyreadstat
    from lsms_library.local_tools import (DVCFS, _COUNTRIES_DIR, _dvc_cache_path,
                                          _dvc_working_directory, _ensure_dvc_pulled)
    p = Path(path)
    p = p if p.is_absolute() else (Path.cwd() / p)
    p = Path(os.path.normpath(p))
    _ensure_dvc_pulled(str(p))
    cache_path = _dvc_cache_path(str(p))
    if cache_path is not None:
        with open(cache_path, 'rb') as f:
            data = f.read()
    else:
        rel = p.resolve().relative_to(Path(_COUNTRIES_DIR).resolve()).as_posix()
        with _dvc_working_directory(_COUNTRIES_DIR):
            with DVCFS.open(rel) as f:
                data = f.read()
    with tempfile.NamedTemporaryFile(suffix='.dta', delete=False) as tmp:
        tmp.write(data)
        tmp_path = tmp.name
    try:
        _, meta = pyreadstat.read_dta(tmp_path, metadataonly=True)
        cols = [c for c in usecols if c in set(meta.column_names)]
        df, _ = pyreadstat.read_dta(tmp_path, usecols=cols, apply_value_formats=False)
        # GH #1983: the read bypasses get_dataframe, so decode here too.
        from lsms_library.missing_codes import apply_on_read
        return apply_on_read(df, p)
    finally:
        os.unlink(tmp_path)


def household_crop_labels(lines, harv):
    """Give code-48 raw sale lines the label their household's harvest rows agree on.

    The rule `_farm_level_sales` serves (GH #1228): a household's own harvest rows
    name a crop code where they all carry one label, so a Module I line of code 48
    beside lines named ``Cowpea (Khobwe)`` is that crop, and the raw lines that
    `derivation_inputs` hands back join the served rows on ``crop``.  Only code 48
    moves; ``lines`` needs ``i``, ``_crop_code`` and ``crop``.
    """
    named = harv.loc[pd.to_numeric(harv['_crop_code'], errors='coerce').eq(_CROP_OTHER_SPECIFY).fillna(False),
                     ['i', 'crop']].dropna(subset=['crop']).drop_duplicates()
    named = named[~named.duplicated('i', keep=False)].astype({'i': 'string', 'crop': 'string'})
    own = pd.DataFrame({'i': lines['i'].astype('string').values}).merge(named, on='i', how='left')['crop']
    is48 = pd.to_numeric(lines['_crop_code'], errors='coerce').eq(_CROP_OTHER_SPECIFY).fillna(False).to_numpy()
    out = lines['crop'].astype('string').copy()
    take = is48 & own.notna().to_numpy()
    out[take] = own.to_numpy()[take]
    return out


def _recover_unit_code(code, text):
    """Recode OTHER (SPECIFY) unit rows whose text restates code 3 or 11.

    *code* is the integer unit code (nullable ``Int64``); *text* is the
    module's own unit specify-text column, aligned to it (or None for a file
    that ships none).  Returns ``(code, recovered_to)``: the code with those
    rows set to 3 / 11, and an ``Int64`` Series holding the code each row
    was recovered TO (NA where nothing moved) for the caller to count.  A
    row is touched only when its code IS 13: text on any other code never
    relabels it."""
    code = pd.Series(code).astype('Int64')
    recovered_to = pd.Series(pd.NA, index=code.index, dtype='Int64')
    if text is None:
        return code, recovered_to
    norm = _normalise_unit_text(pd.Series(text, index=code.index))
    other = (code == _UNIT_OTHER_SPECIFY).fillna(False).astype(bool)
    for target, spellings in _UNIT_TEXT_RECODE.items():
        hit = other & norm.isin(spellings).fillna(False).astype(bool)
        recovered_to = recovered_to.mask(hit, target)
    return code.mask(recovered_to.notna(), recovered_to).astype('Int64'), recovered_to


def _unit_codes(df, unit, unit_text):
    """The module's integer unit codes, with the GH #856 recovery applied.

    ``unit_text`` names the module's own unit specify-text column; a name
    that is not in the file raises (a mis-typed column must not silently
    turn the recovery off)."""
    if unit is None or unit not in df.columns:
        na = pd.Series(pd.NA, index=df.index, dtype='Int64')
        return na, na
    code = pd.to_numeric(df[unit], errors='coerce').astype('Int64')
    if unit_text is None:
        return _recover_unit_code(code, None)
    if unit_text not in df.columns:
        raise KeyError(f'unit specify-text column {unit_text!r} not in the '
                       f'module (columns: {sorted(df.columns)[:12]} ...)')
    return _recover_unit_code(code, df[unit_text])


# --- kilograms from the unit text of an OTHER (SPECIFY) crop line (GH #2457) --
#
# A line coded 13 OTHER (SPECIFY) states its unit in words.  Where the words state
# a weight, or name a unit that the crop factor file of its own round lists, the
# line gets kilograms.  `u` / `Unit_sold` stay 'Other (Specify)': the text is not
# recoded, unlike the two units of `_UNIT_TEXT_RECODE`, which run first.
#
# The lists hold every text read, one by one.  Left out on purpose:
#   * a volume ('5L BUCKET', '40 LITERS BASIN'): these crops are solids;
#   * a text with a count of its own beside the answered quantity ('1 90 KG', '1 TON',
#     '8 BALES OF 110 KG', '276 KILOGRAMS', '100KG SHELLED & 150KG UNSHELLED');
#   * a text whose weight is not clear ('09KG BAG', '50KG AND HALF', 'BAGS AND 25KG',
#     'HALF KG', '90'), or is of another crop ('SACK OF 50KG MAIZE', used for mango);
#   * 'GRAM' / 'GRAMS', where sales conflict with the apparent unit;
#   * a lorry ('3 TON TRUCK', 'LAND LOVER') and doubtful spellings ('TAN', 'TORNES').
#: Kilograms of one unit, as the text states them.
_UNIT_TEXT_KG = {
    5: ('5KG BUCKET',),
    10: ('10 KG BAG',),
    20: ('20 KG BAG',),
    25: ('25KG BAG', 'HALF BAG OF 50KG', 'HALF50KGBAG'),
    30: ('30 KG BAG',),
    45: ('45KG',),
    50: ('50 KG BAG', '50KG BAG', '50KGBAG', '50KG SUCKS',
         '50KG SUCK OF SWEET POTATO', '50KG SUCKS OF SWEET POTATO'),
    60: ('60KG BAG', '60KG BAGS', '60KG', '60 KILOGRAM', '60 KILOGRAMS'),
    70: ('70 KG BAG', '70KG BAG', '70 KG BAGS', '70KG BAGS', '70KG', '70 KGS'),
    75: ('75 KG BAG', '75KG BAG', '75 KG BAGS'),
    78: ('78KG BAG',),
    80: ('80 KG BAG', '80KG BAG', '80 KG BAGS', '80 KG BALE'),
    85: ('85 KG BAG', '85 KG BALE'),
    90: ('90 KGS BAGS', '90 KILLOGRAM BAGS'),
    100: ('100 KG BAG', '100KG BAG'),
    120: ('120 KG BAGS', '120KGBALE'),
    1000: ('TON', 'TONS', 'TONE', 'TONES', 'TONNE', 'TONNES'),
}
#: The unit code of the crop factor file that a text names.  Whether the file has a
#: figure depends on the crop, its state and the region.
_UNIT_TEXT_FILE_CODE = {
    '4': ('PAIL (SMALL)', 'SMALL PAIL'),
    '5': ('PAIL (LARGE)', 'PAIL LARGE', 'LARGE PAIL', 'LARGE PAILS'),
    '14': ('PAIL (MEDIUM)', 'PAIL( MEDIUM)', 'PAIL MEDIUM', 'MEDIUM PAIL'),
    '8': ('BUNCH', 'BUNCHES'),
    '9': ('PIECE', 'PIECES'),
    '10': ('BALE', 'BALES'),
    '12': ('OX-CART', 'OXCART', 'OXCRART'),
    '31B': ('MEDIUM BUNDLE', 'MEDIUM BUNDLES'),
    '31C': ('LARGE BUNDLE', 'LARGE BUNDLES', 'LARGE BUNDLES SUGARCANE',
            'LARGE BUNDLES OF SUGARCANE'),
    '98': ('HEAP', 'HEAPS'),
}
_KG_OF_TEXT = {text: kg for kg, texts in _UNIT_TEXT_KG.items() for text in texts}
_FILE_CODE_OF_TEXT = {text: code for code, texts in _UNIT_TEXT_FILE_CODE.items()
                      for text in texts}
#: Registry keys, by the side of the row and the source of the weight.
UNIT_TEXT_KG_KEYS = {
    ('harvest', 'text'): 'Malawi::crop_production::harvest-kg-in-unit-text',
    ('harvest', 'factor'): 'Malawi::crop_production::harvest-kg-factor-of-unit-text',
    ('sale', 'text'): 'Malawi::crop_production::sold-kg-in-unit-text',
    ('sale', 'factor'): 'Malawi::crop_production::sold-kg-factor-of-unit-text',
}
#: The 2019-20 covers use different codes. Both call the third
#: region Southern, which the crop factor files call South.
_COVER_REGION = {
    'case_id': {1: 'North', 2: 'Central', 3: 'South'},
    'y4_hhid': {100: 'North', 200: 'Central', 300: 'South'},
}


def crop_unit_text_factors(seasonal, tree, *, value_labels=None):
    """Key the two IHS5 files by crop, state, region and the file's own unit code.

    The wave script supplies labelled tables and gets a series of weights.
    For derivation_inputs, supply numeric tables with their value labels.
    This returns the same weight beside all the original cells under
    file-qualified names, including the unconverted numeric codes.
    """
    def _one(raw, crops, file):
        labels = None if value_labels is None else value_labels[file]

        def label(field):
            return raw[field] if labels is None else raw[field].map(labels[field])

        state = (label('condition').map(_IHS5_CONDITIONS) if file == 'seasonalcrop'
                 else _CONDITION_UNKNOWN)
        keys = pd.DataFrame({
            'crop_code': label('crop_code').map(crops), 'condition': state,
            'region': label('region'), 'unit': raw['unit_code'].astype(str).str.strip(),
            'kg': pd.to_numeric(raw['conversion'], errors='coerce')})
        if labels is not None:
            fields = ['crop_code', 'region', 'unit_code', 'conversion']
            if file == 'seasonalcrop':
                fields.append('condition')
            cells = raw[fields].add_prefix(f'ihs_{file}conversion_factor_2020.')
            keys = pd.concat([keys, cells], axis=1)
        return keys

    out = pd.concat([_one(seasonal, _IHS5_SEASONAL_CROPS, 'seasonalcrop'),
                     _one(tree, _IHS5_TREE_CROPS, 'tree')])
    key = ['crop_code', 'condition', 'region', 'unit']
    out = out.dropna(subset=[*key, 'kg']).astype({'crop_code': 'int64'}).set_index(key)
    if out.index.has_duplicates:
        raise ValueError('the Malawi crop factor files print two figures for one unit')
    return out['kg'] if value_labels is None else out


def cover_region(frame, field, cover, *, with_code=False):
    """Each record's region and, for derivation_inputs, the raw cover code too."""
    household = cover[field].map(format_id)
    matched = household.notna()
    by_household = cover.loc[matched, 'region'].set_axis(household[matched])
    if by_household.index.has_duplicates:
        raise ValueError('Malawi crop_production: multiple covers for a household')
    codes = frame[field].map(format_id).map(by_household)
    labels = pd.to_numeric(codes, errors='coerce').map(_COVER_REGION[field])
    return (codes, labels) if with_code else labels


def derive_kg_in_unit_text(text):
    """Kilograms of one unit, where an OTHER (SPECIFY) text states them (GH #2457)."""
    return _normalise_unit_text(text).map(_KG_OF_TEXT).astype('Float64')


def _unit_text_factor_key(text, crop_code, condition, region, factors):
    return pd.MultiIndex.from_arrays([
        pd.Series(crop_code).astype('Int64').astype(object), pd.Series(condition).astype(object),
        pd.Series(region).astype(object), _normalise_unit_text(text).map(_FILE_CODE_OF_TEXT)
    ], names=factors.index.names)


def derive_kg_of_named_unit(text, crop_code, condition, region, factors):
    """Kilograms of one unit, where an OTHER (SPECIFY) text names a unit of the crop factor
    file and the file has a figure for this crop, state and region (GH #2457).  No other
    crop, state or region stands in for a missing figure."""
    key = _unit_text_factor_key(text, crop_code, condition, region, factors)
    return pd.Series(factors.reindex(key).to_numpy(dtype=float),
                     index=pd.Series(text).index).astype('Float64')


def _unit_text_weights(df, ucode, unit_text, crop_code, condition, region, factors):
    """Per line, ``(kilograms of one unit, 'text' / 'factor' / NA)``.

    Only a line still coded 13 is read: a listed code wins over the text."""
    none = (pd.Series(pd.NA, index=df.index, dtype='Float64'),
            pd.Series(pd.NA, index=df.index, dtype='string'))
    if unit_text is None:
        return none
    text = df[unit_text].where((ucode == _UNIT_OTHER_SPECIFY).fillna(False).astype(bool))
    kg = derive_kg_in_unit_text(text)
    source = none[1].mask(kg.notna(), 'text')
    if factors is not None:
        named = derive_kg_of_named_unit(text, np.asarray(crop_code), np.asarray(condition),
                                        df[region].to_numpy(), factors)
        source = source.mask(kg.isna() & named.notna(), 'factor')
        kg = kg.fillna(named)
    return kg, source


def _sum_text_kg(frame, keys, amount):
    """Kilograms per group of ``keys``, and whether each source of a weight was used.

    A group in which one line with a positive ``amount`` has no weight gets no kilograms."""
    quantity = pd.to_numeric(frame[amount], errors='coerce').astype('Float64')
    positive = quantity.gt(0).fillna(False)
    work = frame[keys].assign(kg=(quantity * frame['_kg_per_unit']).where(positive),
                              text=positive & frame['_kg_source'].eq('text').fillna(False),
                              factor=positive & frame['_kg_source'].eq('factor').fillna(False))
    work['unweighed'] = positive & work['kg'].isna()
    grouped = work.groupby(keys, as_index=False, dropna=False)
    out = grouped['kg'].sum(min_count=1)
    flags = grouped[['text', 'factor', 'unweighed']].any()
    out['kg'] = out['kg'].mask(flags['unweighed'])
    for source in ('text', 'factor'):
        out[source] = (flags[source] & out['kg'].notna()).to_numpy(dtype=bool)
    return out


def attach_sold_kg(frame, sale_pieces):
    """``Quantity_sold_kg`` of the rows that hold a sale whose unit text has a weight.

    ``frame`` still has ``_crop_code`` and its ``Derivation``.  A sale is one record of
    `_sale_block` and lies on one row, so its own key finds it wherever it was placed.
    """
    keys = ['i', '_crop_code', 'u', 'condition_sold']
    frame = frame.assign(Quantity_sold_kg=pd.array([pd.NA] * len(frame), dtype='Float64'))
    if not sale_pieces:
        return frame
    sold = pd.concat(sale_pieces, ignore_index=True)
    if 'sold_kg' not in sold:
        return frame
    sold = sold[sold['sold_kg'].notna()]
    kinds = {'i': 'string', '_crop_code': 'Int64', 'u': 'string', 'condition_sold': 'string'}
    if sold.duplicated(keys).any():
        raise ValueError('Malawi crop_production: a sale has its kilograms twice')
    rows = (frame[['i', '_crop_code', 'Unit_sold', 'Condition_sold']]
            .set_axis(keys, axis=1).astype(kinds).reset_index(names='_row'))
    hit = rows.merge(sold[keys + ['sold_kg', '_sold_kg_text', '_sold_kg_factor']].astype(kinds),
                     on=keys, how='inner')
    if len(hit) != len(sold) or hit.duplicated(keys).any():
        raise ValueError(f'Malawi crop_production: {len(sold)} sales have kilograms and '
                         f'{len(hit)} rows would hold them')
    at = hit['_row'].to_numpy()
    frame.loc[at, 'Quantity_sold_kg'] = hit['sold_kg'].to_numpy()
    for source in ('text', 'factor'):
        marked = frame.index.isin(at[hit[f'_sold_kg_{source}'].to_numpy(dtype=bool)])
        frame['Derivation'] = union_derivation_key(frame['Derivation'], marked,
                                                   UNIT_TEXT_KG_KEYS['sale', source])
    return frame


def _recovered_counts(recovered_to):
    """``{3: n, 11: n}`` from a ``recovered_to`` Series."""
    vc = recovered_to.dropna().astype(int).value_counts()
    return {k: int(vc.get(k, 0)) for k in _UNIT_TEXT_RECODE}


def _harvest_block(df, *, hhid, plotkey, cropcode, qty, unit, condition=None,
                   plant_m=None, plant_y=None, harv_m=None, intercrop=None,
                   perennial=False, t=None, unit_text=None, crop_text=None,
                   crop_text_reason=None, source_ref=None, condition_native=None,
                   condition_native_labels=None, value=None,
                   region=None, unit_factors=None):
    """Reshape one harvest module (G or P) to canonical long rows.

    All keyword args are RAW column names in ``df`` (or None when the
    wave/module lacks that field).  ``df`` must already carry an ``hhid``
    string column.  Returns a long DataFrame with the canonical columns
    (i, plot, crop, crop_code, production_obs, Quantity, u, condition,
    planting_month, harvest_month, intercropped, perennial) -- NO aggregation.

    ``condition`` is Module G's ``ag_g13c`` ("(S/U)").  It was accepted and
    silently DISCARDED from this function's first version until GH #854;
    every one of the four wave scripts has passed ``condition='ag_g13c'``
    since GAP 1, so the column was always asserted to exist and never read.
    It is now an INDEX LEVEL of ``crop_production`` -- see
    ``_/data_scheme.yml`` and ``lsms_library/data_info.yml``.  Module P
    (perennial) asks no S/U question and passes None, which sentinels its
    rows to ``unknown_condition``.

    ``condition_native`` is IHS4 / IHS5 / IHS6 Module P's own FRESH / DRY question,
    ``ag_p09_1`` (GH #856 found it; GH #2193 reads it), with ``condition_native_labels`` the
    file's own value labels (:func:`p_condition_labels`).  It is served in the ``condition_native``
    COLUMN as the file's label, never on the ``condition`` level, which stays
    ``unknown_condition`` for every P row.  A blank answer, a Module G row and a wave that
    did not ask (2010-11, 2013-14) are NA.

    ``value`` is Module G's ``ag_g13_1`` (2019-20 and 2024-25 only; GH #2011), the
    household's estimate in kwacha of what the line's harvest is worth, served as
    ``Value_harvested`` exactly as entered: a 0 stays 0, a blank stays NA.  A module or
    wave that does not ask passes None and is NA.  A named column the file lacks raises.

    ``unit_text`` is the module's own unit specify-text column (2016-17 /
    2019-20: ``ag_g13b_oth`` for G, ``ag_p09b_oth`` for P).  Where given, a
    13 OTHER (SPECIFY) row whose text restates code 3 (90 KG BAG) or 11
    (BASKET (DENGU)) -- the two codes the IHS4/IHS5 lists dropped -- is
    served that code's label (GH #856, ``_UNIT_TEXT_RECODE``); the count
    rides on ``attrs['unit_text_recovered']``.  ``Quantity`` never moves.
    A line that stays 13 gets kilograms where its text has a weight (GH #2457,
    `_unit_text_weights`): stated in the text, or, with ``unit_factors``
    (`crop_unit_text_factors`) and ``region`` (a column), in the crop factor file.

    ``crop_text`` is the row's crop specify-text column: 2010-11 Module G's own
    ``ag_g0d_os``, or in 2016-17 / 2019-20 the plot's single Module D "Other
    Crop" text (`module_d_other_crop_text`).  A code-48 line whose text
    `derive_cowpea_from_crop_text` recognises in this source is served
    that label (GH #1228, #1724).  Its code, variety and
    ``production_obs`` stay what was recorded.  The count rides on
    ``attrs['crop_text_recovered']``; the code-48 lines left 'Other' are counted
    by reason on ``attrs['crop_text_left_other']`` (``crop_text_reason`` names a
    column of `module_d_other_crop_text` reasons; without it a line with no text
    is ``no_text``, one whose text is not on the list ``text_not_recoded``).

    ``source_ref`` is :func:`crop_source_fingerprint` of the file ``df`` was read from,
    which ``df`` must still be indexed as read (rows may be dropped, never renumbered).  A
    line with no crop code and a POSITIVE quantity is a harvest whose crop the file does
    not record (GH #2195): it is served as ``unknown_crop`` (GH #1119) with the constructed
    ``production_obs`` ``missing-id:row:<source_ref>:<row>``, never named from the plot's
    roster text, and is refused if no ``source_ref`` is given.  A line with no code and a
    blank or zero quantity is no harvest and is still not served.  Counts ride on
    ``attrs['crop_code_missing']``.
    """
    unit_map = _malawi_code_map('harmonize_crop_unit')

    crop_label, crop_code_int = _crop_codes(df[cropcode], perennial=perennial)
    crop_label, crop_named = _crop_text_labels(crop_label, df, cropcode, crop_text,
                                               t=t, hhid=hhid)
    # A blank key is `unknown_plot`, never NaN (GH #1476): these modules are
    # asked per plot, so this is a plot-grain answer with no identifier, and a
    # NaN on a declared index level is deleted by the next groupby.  The sentinel
    # does not establish that a plot exists: see CONTENTS.org.
    plot = _plot_ids(df[plotkey].apply(format_id))
    # Native instrument code before perennial offset/recode; canonical axis
    # and G/P qualification follow the GH #637 ruling (ledger 637a §2-3).
    raw_code = df[cropcode].apply(format_id).astype('string')
    production_obs = ('reported:' + ('P' if perennial else 'G') + ':'
                      + raw_code).astype('string')

    # The crop at its NATIVE grain, un-collapsed (GH #854 red-team item 2).
    # `harmonize_crop` maps codes 1-4 all to 'Maize' and 17-26 all to 'Rice';
    # the shipped IHS5 conversion tables key their kg factors on the VARIETY,
    # and the varieties genuinely differ. crop_variety stays a column, while
    # production_obs carries the native code in the declared grain. The old
    # "splits no key" claim was false before that code survived final collapse.
    crop_variety = _map_codes(crop_code_int, _malawi_code_map(_VARIETY_TABLE))

    # GH #856: 13 OTHER (SPECIFY) rows whose own specify text restates a
    # coded unit are recoded to that code first (see `_UNIT_TEXT_RECODE`).
    ucode, recovered_to = _unit_codes(df, unit, unit_text)
    u = ucode.map(unit_map)
    u = u.astype('string').where(u.notna(), pd.NA)

    quantity = (pd.to_numeric(df[qty], errors='coerce').astype('Float64')
                if qty is not None and qty in df.columns
                else pd.Series(pd.NA, index=df.index, dtype='Float64'))

    # GH #2011: as entered; text in the answer is an error, not a blank.
    value_harvested = (pd.to_numeric(df[value], errors='raise').astype('Float64')
                       if value is not None
                       else pd.Series(pd.NA, index=df.index, dtype='Float64'))

    # GH #2195: a positive harvest on a line with no crop code keeps its row.
    no_code = (pd.isna(np.asarray(crop_label, dtype=object))
               & pd.isna(np.asarray(crop_code_int, dtype=object)))
    positive = quantity.gt(0).fillna(False).to_numpy(dtype=bool)
    unknown = no_code & positive
    if unknown.any():
        if not (isinstance(source_ref, str) and source_ref.startswith('dvc:')):
            raise ValueError(f'Malawi crop_production {t}: {int(unknown.sum())} positive '
                             'harvest line(s) with no crop code need a source_ref')
        if not (pd.api.types.is_integer_dtype(df.index) and df.index.is_unique
                and (df.index >= 0).all()):
            raise ValueError(f'Malawi crop_production {t}: the harvest file is not indexed '
                             'by its rows as read')
        row = pd.Series(df.index, index=df.index).astype('string')
        crop_label = crop_label.mask(pd.Series(unknown, index=crop_label.index), UNKNOWN_CROP)
        production_obs = production_obs.where(
            ~unknown, 'missing-id:row:' + source_ref + ':' + row)

    def _month(col):
        if col is None or col not in df.columns:
            return pd.Series(pd.NA, index=df.index, dtype='Int64')
        m = pd.to_numeric(df[col], errors='coerce').astype('Int64')
        # Calendar months are 1-12; 0 / out-of-range codes are "not
        # recorded" sentinels -> NaN.
        return m.where((m >= 1) & (m <= 12), pd.NA)

    planting_month = _month(plant_m)
    harvest_month = _month(harv_m)

    if condition_native is not None and condition_native in df.columns:
        native_condition = _native_conditions(df[condition_native], condition_native_labels,
                                              f'Malawi crop_production {t}')
    else:
        native_condition = pd.Series(pd.NA, index=df.index, dtype='string')

    if condition is not None and condition in df.columns:
        crop_condition = _crop_conditions(df[condition])
    else:
        crop_condition = pd.Series(_CONDITION_UNKNOWN, index=df.index,
                                   dtype='object')

    # intercropped flag: Module G ag_g01 crop-stand code (1 = pure/sole;
    # >=2 = some form of intercrop/mixed stand).  Perennial rows: NaN.
    if intercrop is not None and intercrop in df.columns:
        stand = pd.to_numeric(df[intercrop], errors='coerce').astype('Int64')
        intercropped = (stand >= 2).astype('boolean')
        intercropped = intercropped.where(stand.notna(), pd.NA)
    else:
        intercropped = pd.Series(pd.NA, index=df.index, dtype='boolean')

    out = pd.DataFrame({
        't':              t,
        'i':              df['hhid'].astype('string').values,
        'plot_id':           plot.values,
        'crop':           crop_label.values,
        '_crop_code':     crop_code_int.values,
        _CROP_TEXT_WITNESS: crop_named,
        'production_obs': production_obs.values,
        'Quantity':       quantity.values,
        'u':              u.values,
        'condition':      crop_condition.values,
        'crop_variety':   crop_variety.values,
        'planting_month': planting_month.values,
        'harvest_month':  harvest_month.values,
        'intercropped':   intercropped.values,
        'perennial':      pd.array([perennial] * len(df), dtype='boolean'),
        'condition_native': native_condition.values,
        'Value_harvested': value_harvested.values,
    })
    kg, kg_source = _unit_text_weights(df, ucode, unit_text, crop_code_int, crop_condition,
                                       region, unit_factors)
    out['_kg_per_unit'], out['_kg_source'] = kg.array, kg_source.array
    # Drop rows with no crop identity (crop code missing) — not a planted
    # item.  Keep rows with a crop even if Quantity is NaN (reported "no
    # harvest yet"/refused are legitimately item rows).
    keep = (out['crop'].notna() | out['_crop_code'].notna()).to_numpy()
    out = out[keep]
    zero = quantity.eq(0).fillna(False).to_numpy(dtype=bool)
    out.attrs['crop_code_missing'] = {
        'served_positive': int(unknown.sum()),
        'dropped_zero': int((no_code & zero).sum()),
        'dropped_no_quantity': int((no_code & ~positive & ~zero).sum())}
    out.attrs['unit_text_recovered'] = _recovered_counts(
        recovered_to[keep])
    out.attrs['crop_text_recovered'] = int(crop_named[keep].sum())
    if crop_text is not None:
        is48 = pd.to_numeric(df[cropcode], errors='coerce').eq(_CROP_OTHER_SPECIFY).fillna(False).to_numpy()
        left = keep & is48 & ~crop_named
        has_text = _normalise_unit_text(df[crop_text]).notna().to_numpy()
        why = (df[crop_text_reason].astype('string').to_numpy(dtype=object) if crop_text_reason is not None
               else np.full(len(df), 'no_text', dtype=object))
        why = np.where(has_text, 'text_not_recoded', why)
        out.attrs['crop_text_left_other'] = {str(k): int(v) for k, v in
                                             pd.Series(why[left]).value_counts().sort_index().items()}
    return out


# GH #2775: sufficient statistics for the two reductions. A quantity and a
# receipt must have been recorded on the same source line. Equal marginal
# counts (or two nonzero totals) cannot establish that.
_SALE_KEY = ['i', '_crop_code', 'u', 'condition_sold']
_SALE_COUNTS = ['_sale_both', '_sale_quantity_only', '_sale_value_only', '_sale_blank',
                '_sale_unmatched', '_sale_yes', '_sale_no', '_sale_unknown']


def _sale_amount(column):
    """Reject malformed answers before a blank could be supplied as a zero."""
    from lsms_library._sale_evidence import _amount

    amounts = _amount(column)
    if (column.notna().to_numpy() & ~np.isfinite(amounts)).any():
        raise ValueError('Malawi sale amounts require finite numbers or missing answers')
    return pd.Series(amounts, index=column.index, dtype='Float64')


def _sale_line_counts(quantity, value, gate):
    """Count aligned observations before either amount is summed.

    A pair of recorded zeros adds nothing. Every other fully answered
    line must contribute a positive amount on each side to support a price.
    Both I and Q label 1 Yes and 2 No. All remaining responses are unknown.
    A pre-shaped frame with no gate concept supplies no gate counts.
    """
    from lsms_library._sale_evidence import _amount

    q = quantity.notna().to_numpy()
    v = value.notna().to_numpy()
    positive = quantity.gt(0) & value.gt(0)
    zeros = quantity.eq(0) & value.eq(0)
    unmatched = q & v & ~(positive | zeros).to_numpy(dtype=bool, na_value=False)
    yes = no = unknown = np.zeros(len(q), dtype=bool)
    if gate is not None:
        # A Boolean True or a complex 1+0j also compares equal to code 1.
        numeric = np.isfinite(_amount(gate))
        yes = numeric & gate.eq(1).fillna(False).to_numpy(dtype=bool)
        no = numeric & gate.eq(2).fillna(False).to_numpy(dtype=bool)
        unknown = ~(yes | no)
    return {'_sale_both': q & v, '_sale_quantity_only': q & ~v,
            '_sale_value_only': ~q & v, '_sale_blank': ~q & ~v,
            '_sale_unmatched': unmatched,
            '_sale_yes': yes, '_sale_no': no, '_sale_unknown': unknown}


def _sale_labels(out):
    """Read the same diagnostics from one line, a module or their combined counts."""
    pairs = out['_sale_both']
    q = out['_sale_quantity_only']
    v = out['_sale_value_only']

    # Keep the two marginals as reported. A positive total on each side
    # need not come from even one common line. Blanks also count toward
    # completeness, so a complete line plus a blank one is partial.
    n = pairs + q + v + out['_sale_blank']
    coverage = pd.Series('blank', index=out.index, dtype='string')
    coverage.loc[q.gt(0)] = 'quantity_only'
    coverage.loc[v.gt(0)] = 'value_only'
    coverage.loc[q.gt(0) & v.gt(0)] = 'disjoint'
    coverage.loc[pairs.gt(0)] = 'partial'
    coverage.loc[pairs.eq(n)] = 'complete'
    coverage.loc[pairs.eq(n) & out['_sale_unmatched'].gt(0)] = 'unmatched'

    gate = pd.Series(pd.NA, index=out.index, dtype='string')
    gates = out['_sale_yes'] + out['_sale_no'] + out['_sale_unknown']
    if (n.le(0) | gates.gt(n) | out['_sale_unmatched'].gt(pairs)).any():
        raise ValueError('Inconsistent sale line counts from _sale_block')
    gate.loc[gates.gt(0)] = 'mixed'
    for name in ('yes', 'no', 'unknown'):
        gate.loc[out[f'_sale_{name}'].eq(n)] = name
    return pd.DataFrame({'_quantity_recorded': (pairs + q).gt(0),
                         '_value_recorded': (pairs + v).gt(0),
                         'Sale_coverage': coverage, 'Sale_gate': gate})


def _group_sales(frame):
    """Add reported amounts and line counts at the sale key, including null units."""
    grouped = frame.groupby(_SALE_KEY, as_index=False, dropna=False)
    out = grouped.agg({'Quantity_sold': 'sum', 'Value_sold': 'sum', '_from_module_q': 'max',
                       **dict.fromkeys(_SALE_COUNTS, 'sum')})
    out = out.join(_sale_labels(out))
    # Only all-No and neither amount ever recorded warrants a zero pair.
    # The two source indicators distinguish this from reported zeros.
    no_sale = out['Sale_gate'].eq('no').fillna(False) & out['Sale_coverage'].eq('blank')
    for amount, flag in (('Quantity_sold', '_quantity_recorded'),
                         ('Value_sold', '_value_recorded')):
        out[amount] = out[amount].astype('Float64').where(out[flag]).mask(no_sale, 0.)
    return out


def _sale_pieces(sale):
    """Normalize direct line input as well as pieces reduced by ``_sale_block``.

    Direct callers may supply one line per row. Older grouped fixtures carry
    marginal presence flags and zeros in place of blanks. Honour those flags.
    A summary that is inconsistent with a single line needs the original
    joint counts. Never turn a partial or disjoint sum into a price.
    """
    if isinstance(sale, (list, tuple)):
        # Check each piece before concat can promote Boolean answers to
        # integers alongside a separately supplied numeric column.
        return pd.concat([_sale_pieces(piece) for piece in sale], ignore_index=True)
    sale = sale.reset_index(drop=True)
    sale['u'] = sale['u'].astype('string')
    if 'condition_sold' not in sale:
        sale['condition_sold'] = _CONDITION_UNKNOWN
    sale['condition_sold'] = sale['condition_sold'].astype('string')
    if '_from_module_q' not in sale or sale['_from_module_q'].isna().any():
        perennial = pd.to_numeric(sale['_crop_code'], errors='coerce').ge(1000).fillna(False)
        sale['_from_module_q'] = sale.get('_from_module_q', perennial).fillna(perennial)
    for amount, flag in (('Quantity_sold', '_quantity_recorded'),
                         ('Value_sold', '_value_recorded')):
        column = _sale_amount(sale[amount])
        if flag in sale:
            # Legacy pieces can carry a zero placeholder under a false flag.
            absent = sale[flag].eq(False).fillna(False)
            if (absent & column.ne(0)).any():
                raise ValueError('Inconsistent sale amount and recorded flag')
            column = column.mask(absent)
        sale[amount] = column
    present = sale.reindex(columns=_SALE_COUNTS).notna().sum(axis=1)
    if not present.isin([0, len(_SALE_COUNTS)]).all():
        raise ValueError('Incomplete sale line counts from _sale_block')
    direct = present.eq(0)
    if (~direct).any():
        supplied = sale.loc[~direct, _SALE_COUNTS]
        if (any(t.kind not in 'iuf' for t in supplied.dtypes)
                or not (supplied.ge(0) & supplied.lt(2**63) & supplied.mod(1).eq(0)).all(axis=None)):
            raise ValueError('Invalid sale line counts from _sale_block')
    if direct.any() or sale.empty:
        gate = sale.get('Sale_gate')
        if gate is not None:
            if (direct & gate.eq('mixed')).any():
                raise ValueError('Mixed sale gates require _sale_block line counts')
            gate = gate.map({'yes': 1, 'no': 2})
        counts = _sale_line_counts(sale['Quantity_sold'], sale['Value_sold'], gate)
        for name, count in counts.items():
            sale[name] = np.where(direct, count, sale.get(name, 0))
    sale[_SALE_COUNTS] = sale[_SALE_COUNTS].astype('int64')
    expected = _sale_labels(sale)
    for name in expected:
        if name in sale:
            supplied = sale[name].notna()
            if name == 'Sale_gate':
                supplied &= ~direct  # Direct unrecognized answers are unknown.
            if (supplied & sale[name].ne(expected[name]).fillna(True)).any():
                raise ValueError('Grouped sale coverage requires consistent _sale_block line counts')
    for amount, flag in (('Quantity_sold', '_quantity_recorded'),
                         ('Value_sold', '_value_recorded')):
        if sale[amount].notna().ne(expected[flag]).any():
            raise ValueError('Inconsistent sale amount and line counts')
    q, v = sale['Quantity_sold'], sale['Value_sold']
    if (expected['Sale_coverage'].eq('complete')
            & ~((q.gt(0) & v.gt(0)) | (q.eq(0) & v.eq(0)))).any():
        raise ValueError('Inconsistent sale totals and line counts')
    return sale


def _sale_block(df, *, hhid, cropcode, sold_flag, qty_sold, value_sold,
                unit_sold=None, condition=None, perennial=False,
                unit_sold_text=None, region=None, unit_factors=None):
    """Reshape one sale module (I or Q) to (i, _crop_code, u, condition_sold).

    Returns a DataFrame with columns [i, _crop_code, u, condition_sold,
    Quantity_sold, Value_sold] at the household-crop-unit-condition grain
    (no plot).  Summed within that key because a household may report
    several sale rows for the same crop -- this is the REPORTED total the
    household sold of that crop IN THAT UNIT AND STATE, not a derived
    aggregate over plots. Keep the original gate and paired answer counts
    through the next sum (#2775). Unanswered amounts stay missing except
    when every gate says No and both amounts are wholly unreported.

    ``unit_sold`` is the sale module's OWN unit column (Module I ag_i02b,
    Module Q ag_q02b).  The sale quantity is asked in its own unit, on the
    same code list as the harvest unit (verified from the 2010-11 Stata value
    labels: ag_i02b / ag_q02b / ag_g13b all carry
    {1 kilogram, 2 50 KG BAG, 3 90 KG BAG, 4 PAIL (SMALL), ... 13 OTHER}; in
    2016-17 / 2019-20 all three DROP 3 and 11, see ``unit_sold_text``),
    and it DIFFERS from the harvest unit for 22.2% of 2010-11 sale rows.

    ``unit_sold_text`` is the sale module's own unit specify-text column
    (2016-17 / 2019-20: ``ag_i02b_oth`` / ``ag_q02b_oth``).  The SAME
    recovery as the harvest side (GH #856, ``_UNIT_TEXT_RECODE``) applies:
    a 13 OTHER (SPECIFY) sale whose text restates 90 KG BAG or BASKET
    (DENGU) gets that code's label.  It has to be both sides or neither: the
    attach keys on ``u``, so recovering only the harvest row would detach a
    sale both sides reported as 13 + "90 KG BAG" (158 such, measured).
    Carrying the unit lets the ladder require a same-unit match. The
    separate #1457 rule records a different sale unit on a sole harvest
    row. A supported price uses ``Unit_sold`` as its denominator unit.
    Before this was read, a sale in kilogrammes was routinely stamped on a
    row whose ``u`` said ``50 kg Bag`` -- a silent factor-of-50 error in any
    per-kg price.

    ``condition`` is the sale module's OWN shelled/unshelled column (Module
    I ``ag_i02c`` in every wave; Module Q ``ag_q02c`` from 2016-17 on --
    2010-11 and 2013-14 Module Q ask no such question).  Its Stata value
    labels are the harvest's (``1 S: SHELLED, 2 U: UNSHELLED, 3 NOT
    APPLICABLE``, identical in every wave that asks it), so it goes through
    the same ``_crop_conditions`` map and lands in the same vocabulary as
    ``crop_production.condition``; NULL and an absent column sentinel to
    ``unknown_condition`` exactly as the harvest side does.  It was UNREAD
    until GH #833: the sale merge keyed on ``(i, crop, u)`` alone, so a
    sale the household reported UNSHELLED was stamped on a harvest row
    reported SHELLED (and vice versa) -- measured on the four waves, 642 of
    the 11,321 attached sales whose both sides answered the question
    contradicted each other, 375 of them on Groundnut, where the two bases
    differ by the shelling yield (~65%).  ``assemble_crop_production`` now
    passes the sale's stated answer to the sale-basis ladder: an exact
    match, an unknown wildcard, or registered price and not-applicable
    branches.  Price can resolve contradictions, including overruling the
    sale's answer.  The ladder derives attachment/basis interpretation;
    reported quantities, values and harvest condition stay unchanged.
    """
    unit_map = _malawi_code_map('harmonize_crop_unit')
    crop_label, crop_code_int = _crop_codes(df[cropcode], perennial=perennial)

    ucode, recovered_to = _unit_codes(df, unit_sold, unit_sold_text)
    u = ucode.map(unit_map)
    u = u.astype('string').where(u.notna(), pd.NA)

    if condition is not None and condition in df.columns:
        cond_sold = _crop_conditions(df[condition])
    else:
        cond_sold = pd.Series(_CONDITION_UNKNOWN, index=df.index,
                              dtype='object')

    qs = (_sale_amount(df[qty_sold])
          if qty_sold is not None and qty_sold in df.columns
          else pd.Series(pd.NA, index=df.index, dtype='Float64'))
    vs = (_sale_amount(df[value_sold])
          if value_sold is not None and value_sold in df.columns
          else pd.Series(pd.NA, index=df.index, dtype='Float64'))

    out = pd.DataFrame({
        'i':              df['hhid'].astype('string').values,
        '_crop_code':     crop_code_int.values,
        'u':              u.values,
        'condition_sold': cond_sold.values,
        'Quantity_sold':  qs.values,
        'Value_sold':     vs.values,
        '_from_module_q': perennial,
        **_sale_line_counts(qs, vs, df[sold_flag]),
    })
    kg, kg_source = _unit_text_weights(df, ucode, unit_sold_text, crop_code_int, cond_sold,
                                       region, unit_factors)
    out['_kg_per_unit'], out['_kg_source'] = kg.array, kg_source.array
    keep = out['_crop_code'].notna().to_numpy()
    out = out[keep]
    grp = _group_sales(out)
    # GH #2457: the kilograms the unit text gives, for `attach_sold_kg`.
    weighed = _sum_text_kg(out, ['i', '_crop_code', 'u', 'condition_sold'], 'Quantity_sold')
    for column, name in (('kg', 'sold_kg'), ('text', '_sold_kg_text'), ('factor', '_sold_kg_factor')):
        grp[name] = weighed[column].array
    # Counted on the module's LINES, before the groupby sums them.
    grp.attrs['unit_text_recovered'] = _recovered_counts(recovered_to[keep])
    return grp


# --- The sale-basis LADDER: registered derivations (2026-09-24) -----------
#
# GH #833 made the sale's own shelled/unshelled answer (ag_i02c / ag_q02c)
# a condition of attachment and suppressed 1,112 sales / 64.1M MWK whose
# basis the harvest row did not share.  @ligon's 2026-09-24 ruling on that
# residue: "shelled vs unshelled is really a missing data problem,
# decipherable by looking at prices" -- "this would be a derived value";
# "the 647 contradictions could also sometimes produce a derived value,
# based on price"; and not-applicable IS the basis where shelling does not
# apply (the instrument's own wording: "FOR ALL APPLICABLE CROPS").  The
# read-only probe behind the numbers is
# slurm_logs/backlog_fix_2026-09-24/malawi_sale_basis/README.org (branch
# fix/malawi-sale-basis-probe); its measured facts are in CONTENTS.org,
# "can PRICE decide a sale's shelled/unshelled basis?".
#
# Every path by which a sale reaches a harvest row is now a RUNG with a
# registry key (countries/Malawi/_/derivations.yml), stamped on the
# `Derivation` column of exactly the harvest rows whose Quantity_sold /
# Value_sold arrived through it -- one key per branch so the path taken is
# countable (`attrs['sale_basis_ladder']`).  An EXACT basis match is a
# survey answer and carries no key.  The ladder is decided INSIDE
# `assemble_crop_production` because the attach is decided there; the
# reference prices are the same wave's own agreeing sales, so a wave
# parquet stays a function of that wave's inputs.
#
#   rung  pair (harvest, sale)                               key
#   0     equal, both stated                                 (none)
#   1     either side unknown_condition                      sale-basis-unknown-wildcard
#   2     one side NA, the cell SEPARATES, price decides     sale-basis-from-price
#   2b    harvest NA, sale S/U, the cell separates and the   sale-basis-from-price-overrule
#         price CONTRADICTS the sale's own answer: the price
#         overrules it (@ligon, 2026-09-25, ruling 1)
#   3     one side NA, a reference exists and does NOT       sale-basis-not-applicable
#         separate (MEASURED unpriced)
#   3b    one side NA, NO reference cell in the wave         sale-basis-no-reference
#         (admitted on absence of evidence; @ligon,
#         2026-09-25, ruling 2)
#   4     both stated and different, price sides with the    contradiction-price-sale /
#         sale's answer / the harvest row's                  contradiction-price-harvest
#   5     everything else with a candidate row               sale-basis-unresolved (a REFUSAL:
#                                                            no harvest row holds these lines;
#                                                            its Farm-level row carries the key)
#
# Rungs 0-1 are the bundle's own compatibility rule and its 1:1 gate,
# unchanged (tier A).  Rungs 2-4 (tier B) compete only for harvest rows and
# sales that tier A left unclaimed, so nothing the bundle attached becomes
# unattached (monotone, and measured so).

#: Registry keys, one per rung.  The literal strings are what the tests
#: grep for; keep them in ONE place.
SALE_BASIS_WILDCARD = 'Malawi::crop_production::sale-basis-unknown-wildcard'
SALE_BASIS_FROM_PRICE = 'Malawi::crop_production::sale-basis-from-price'
#: Harvest NA, sale S/U, and an unambiguous price that CONTRADICTS the
#: sale's own answer: the price overrules the recorded answer (@ligon,
#: 2026-09-25, ruling 1).  Its own key so the overruled count is countable.
SALE_BASIS_FROM_PRICE_OVERRULE = 'Malawi::crop_production::sale-basis-from-price-overrule'
SALE_BASIS_NOT_APPLICABLE = 'Malawi::crop_production::sale-basis-not-applicable'
#: One side NA and NO reference cell in the wave at all: admitted on absence
#: of evidence, not on a measured non-separation (@ligon, 2026-09-25,
#: ruling 2).  Split from `sale-basis-not-applicable` so the two grounds are
#: exposed per row.
SALE_BASIS_NO_REFERENCE = 'Malawi::crop_production::sale-basis-no-reference'
SALE_BASIS_CONTRADICTION_SALE = 'Malawi::crop_production::contradiction-price-sale'
SALE_BASIS_CONTRADICTION_HARVEST = 'Malawi::crop_production::contradiction-price-harvest'
#: The refusal entry: a sale with a candidate row that no rung admitted.
#: Its own Farm-level row holds it since GH #1457, and carries this key.
SALE_BASIS_UNRESOLVED = 'Malawi::crop_production::sale-basis-unresolved'
SALE_BASIS_KEYS = (SALE_BASIS_WILDCARD, SALE_BASIS_FROM_PRICE,
                   SALE_BASIS_FROM_PRICE_OVERRULE,
                   SALE_BASIS_NOT_APPLICABLE, SALE_BASIS_NO_REFERENCE,
                   SALE_BASIS_CONTRADICTION_SALE,
                   SALE_BASIS_CONTRADICTION_HARVEST)
#: The rungs whose attachment names a BASIS the price chose (`dec['basis']`).
SALE_BASIS_PRICED_KEYS = (SALE_BASIS_FROM_PRICE, SALE_BASIS_FROM_PRICE_OVERRULE,
                          SALE_BASIS_CONTRADICTION_SALE, SALE_BASIS_CONTRADICTION_HARVEST)
#: The rungs whose pair has a not-applicable side (tallied per side).
SALE_BASIS_NA_SIDE_KEYS = (SALE_BASIS_FROM_PRICE, SALE_BASIS_FROM_PRICE_OVERRULE,
                           SALE_BASIS_NOT_APPLICABLE, SALE_BASIS_NO_REFERENCE)
#: Outcome labels in the per-sale decision frame that are NOT registry keys.
SALE_EXACT, SALE_AMBIGUOUS, SALE_UNRESOLVED = 'exact', 'ambiguous', 'unresolved'
#: A matched report with no positive amount. Sale_gate gives the actual reply.
SALE_NO_SALE = 'no_sale'

#: The probe's gates, as STATED TOLERANCES (README.org section 7.1): the
#: reference cell must hold at least this many agreeing sales on EACH basis;
#: the two bases must SEPARATE -- Mann-Whitney P(shelled > unshelled) at or
#: beyond this on either side; and the sale's own price must be unambiguous,
#: its log-distance margin between the two medians exceeding this fraction
#: of the gap.  0.75 is the smallest P at which every Groundnut (t, crop, u)
#: cell is admitted (min 0.777) and no non-Groundnut one is (max 0.738).
SALE_BASIS_MIN_REFERENCE = 10
SALE_BASIS_SEPARATION_P = 0.75
SALE_BASIS_MARGIN = 0.5
#: The (crop) rung is on cell-RELATIVE log price and needs this many
#: reference sales in the sale's own (crop, u) cell for the offset.
SALE_BASIS_MIN_CELL = 3

_SHELLED, _UNSHELLED, _NOT_APPLICABLE = 'shelled', 'unshelled', 'shell_not_applicable'
_SU = (_SHELLED, _UNSHELLED)


def _prob_greater(a, b):
    """Mann-Whitney P(random a > random b), ties counted 1/2 -- the AUC.

    ``scipy.stats.mannwhitneyu(a, b).statistic / (len(a) * len(b))``, in
    numpy: scipy is not a declared dependency of the library.
    """
    a = np.asarray(a, dtype=float)
    b = np.sort(np.asarray(b, dtype=float))
    if len(a) == 0 or len(b) == 0:
        return np.nan
    lo = np.searchsorted(b, a, side='left')
    hi = np.searchsorted(b, a, side='right')
    return float((lo + 0.5 * (hi - lo)).sum() / (len(a) * len(b)))


def _su_reference(ref):
    """Shelled-vs-unshelled reference prices from one wave's AGREEING sales.

    ``ref`` has one row per agreeing sale (attached at rung 0 with the sale's
    own S/U/NA equal to the harvest row's), with columns ``crop``, ``u``,
    ``condition`` and ``logp`` (log of Value_sold / Quantity_sold, per native
    unit).  Returns three frames:

    * ``fine`` -- indexed ``(crop, u)``: ``m_S``, ``m_U`` (median log price
      per basis), ``P`` (P(S > U)), ``n_S``, ``n_U``; only cells with at
      least ``SALE_BASIS_MIN_REFERENCE`` on EACH basis.
    * ``mid`` -- indexed ``(crop,)``, the unit dropped: the same statistics
      on REL = log price minus the median of the sale's own ``(crop, u)``
      cell (all bases pooled), because per-kg and per-bag prices cannot be
      pooled raw.
    * ``cell`` -- indexed ``(crop, u)``: ``cell_med`` and ``cell_n`` over all
      reference bases, the offset the ``mid`` rung needs.

    Never across waves: a wave script sees one wave's Module I/Q, and the
    wave parquet must be a function of that wave's inputs.
    """
    cols = ['crop', 'u', 'condition', 'logp']
    r = ref.loc[ref['logp'].notna() & ref['condition'].isin(_SU + (_NOT_APPLICABLE,)),
                cols].copy()
    r['crop'] = r['crop'].astype(object)
    r['u'] = r['u'].astype(object)
    r['condition'] = r['condition'].astype(object)
    empty = pd.DataFrame(columns=['m_S', 'm_U', 'P', 'n_S', 'n_U'])
    if r.empty:
        return empty, empty, pd.DataFrame(columns=['cell_med', 'cell_n'])
    groups = r.groupby(['crop', 'u'], dropna=False)['logp']
    cell = groups.agg(cell_med='median', cell_n='size')
    # Preserve null-unit rows without joining an all-null key inferred as float.
    r['rel'] = r['logp'] - groups.transform('median')

    def _table(keys, col):
        rows = []
        for key, g in r[r['condition'].isin(_SU)].groupby(keys, dropna=False):
            s = g.loc[g['condition'] == _SHELLED, col].to_numpy()
            u = g.loc[g['condition'] == _UNSHELLED, col].to_numpy()
            if len(s) >= SALE_BASIS_MIN_REFERENCE and len(u) >= SALE_BASIS_MIN_REFERENCE:
                key = key if isinstance(key, tuple) else (key,)
                rows.append((*key, float(np.median(s)), float(np.median(u)),
                             _prob_greater(s, u), int(len(s)), int(len(u))))
        out = pd.DataFrame(rows, columns=[*keys, 'm_S', 'm_U', 'P', 'n_S', 'n_U'])
        return out.set_index(keys) if len(out) else empty

    return _table(['crop', 'u'], 'logp'), _table(['crop'], 'rel'), cell


def _lookup_reference(pairs, fine, mid, cell):
    """Attach ``m_S``, ``m_U``, ``P`` and ``rung`` to each candidate pair.

    The finest rung available: ``(crop, u)`` on log price, else ``(crop)``
    on REL shifted back by the pair's own cell median (which needs at least
    ``SALE_BASIS_MIN_CELL`` reference sales in that cell).  A pair with
    neither gets NaN and ``rung`` None.
    """
    out = pairs.copy()
    out['crop'] = out['crop'].astype(object)
    out['u'] = out['u'].astype(object)
    for c in ('m_S', 'm_U', 'P'):
        out[c] = np.nan
    out['rung'] = None
    if len(fine):
        f = fine.reindex(pd.MultiIndex.from_frame(out[['crop', 'u']]))
        have = f['m_S'].notna().to_numpy()
        for c in ('m_S', 'm_U', 'P'):
            out.loc[have, c] = f[c].to_numpy()[have]
        out.loc[have, 'rung'] = 'fine'
    if len(mid):
        m = mid.reindex(pd.Index(out['crop']))
        cm = cell.reindex(pd.MultiIndex.from_frame(out[['crop', 'u']]))
        have = (out['m_S'].isna().to_numpy() & m['m_S'].notna().to_numpy()
                & (cm['cell_n'].fillna(0).to_numpy() >= SALE_BASIS_MIN_CELL))
        off = cm['cell_med'].to_numpy()
        out.loc[have, 'm_S'] = (m['m_S'].to_numpy() + off)[have]
        out.loc[have, 'm_U'] = (m['m_U'].to_numpy() + off)[have]
        out.loc[have, 'P'] = m['P'].to_numpy()[have]
        out.loc[have, 'rung'] = 'mid'
    return out


def derive_sale_basis(condition, condition_sold, log_price,
                      median_shelled, median_unshelled, p_shelled_over_unshelled):
    """Which rung of the sale-basis ladder admits a (harvest row, sale) pair.

    Vectorised over six equal-length inputs -- the harvest row's
    ``condition``, the sale's ``condition_sold`` (both in the
    ``harmonize_crop_condition`` vocabulary plus ``unknown_condition``), the
    sale's log unit price (NaN where Value_sold or Quantity_sold is not
    positive), and the pair's reference: the median log price of the
    cell's agreeing SHELLED and UNSHELLED sales and the Mann-Whitney
    P(shelled > unshelled) between them (NaN where no reference cell holds
    ``SALE_BASIS_MIN_REFERENCE`` on each basis).  Returns an object array:
    ``''`` for an exact match (no key), a registry key for an admitted
    pair, ``None`` for a pair no rung admits.

    The rules, in order:

    * equal STATED conditions -> ``''``.  A survey answer, not a construction.
    * either side ``unknown_condition`` (including both) ->
      ``SALE_BASIS_WILDCARD``.  The survey did not answer on that side
      (Module P never asks; Module Q has no S/U column before 2016-17), so
      there is nothing to contradict -- and nothing to match either, which
      is why unknown-against-unknown is this rung and not an exact match.
    * one side ``shell_not_applicable``, the other shelled/unshelled:
        - a reference exists and the cell does not SEPARATE (P inside the
          open interval (1 - SALE_BASIS_SEPARATION_P,
          SALE_BASIS_SEPARATION_P)) -> ``SALE_BASIS_NOT_APPLICABLE``: the
          market MEASURABLY does not price the basis, so the basis does not
          discriminate the sale, and not-applicable is the basis (Tobacco;
          also Maize / Rice / Soyabean, whose S and U sell at one price).
        - NO reference cell in the wave (no ``(crop, u)`` or ``(crop)``
          cell with ``SALE_BASIS_MIN_REFERENCE`` on each basis) ->
          ``SALE_BASIS_NO_REFERENCE``: admitted on the ABSENCE of evidence
          that the basis is priced, which is a weaker ground than the
          measured one above and is therefore its own key (@ligon,
          2026-09-25, ruling 2).  Cotton, Sweet Potato, Irish Potato ...
        - the cell separates and this sale's price is UNAMBIGUOUS (margin
          > SALE_BASIS_MARGIN x gap -- the price sits in the OUTER quarter
          of the interval between the medians, or beyond it): the price
          names a basis b.  A not-applicable SALE is admitted to the
          harvest row whose condition is b; a shelled/unshelled SALE
          against a not-applicable ROW is admitted when b corroborates the
          sale's own answer -> ``SALE_BASIS_FROM_PRICE``; and when b
          CONTRADICTS the sale's own answer the price overrules it ->
          ``SALE_BASIS_FROM_PRICE_OVERRULE`` (@ligon, 2026-09-25, ruling
          1: price decides on that side exactly as the contradiction rungs
          do).  A not-applicable sale whose priced basis b is not the
          row's condition -> ``None``.
        - the cell separates but the price is missing or sits in the
          middle half between the medians (margin <= SALE_BASIS_MARGIN x
          gap) -> ``None`` (a priced basis this sale's price cannot decide;
          NOT rung 3, whose premise is that the basis is unpriced).
    * both stated and different (a CONTRADICTION): admitted only when the
      cell separates and the price is unambiguous; the key says which
      field it sided with -- ``SALE_BASIS_CONTRADICTION_SALE`` when b is
      the sale's own answer, ``SALE_BASIS_CONTRADICTION_HARVEST`` when b
      is the harvest row's.  Otherwise ``None``.

    No options, by design: the thresholds are the module constants above,
    and a user wanting another rule re-derives from
    ``Country('Malawi').derivation_inputs(key, wave=...)``.
    """
    c_h = np.asarray(pd.Series(condition).astype(object).where(pd.notna(condition), None))
    c_s = np.asarray(pd.Series(condition_sold).astype(object).where(pd.notna(condition_sold), None))
    logp = np.asarray(log_price, dtype=float)
    m_s = np.asarray(median_shelled, dtype=float)
    m_u = np.asarray(median_unshelled, dtype=float)
    p = np.asarray(p_shelled_over_unshelled, dtype=float)
    n = len(c_h)
    out = np.empty(n, dtype=object)
    out[:] = None

    unknown = (c_h == _CONDITION_UNKNOWN) | (c_s == _CONDITION_UNKNOWN)
    # An exact match is two STATED answers that agree.  unknown == unknown is
    # not one -- neither side answered -- so it reaches the row on the
    # wildcard and carries that key.
    exact = (c_h == c_s) & ~unknown
    has_ref = ~np.isnan(m_s) & ~np.isnan(m_u) & ~np.isnan(p)
    separates = has_ref & ((p >= SALE_BASIS_SEPARATION_P)
                           | (p <= 1.0 - SALE_BASIS_SEPARATION_P))
    with np.errstate(invalid='ignore'):
        d_s = np.abs(logp - m_s)
        d_u = np.abs(logp - m_u)
        gap = np.abs(m_s - m_u)
        margin = np.abs(d_s - d_u)
    unamb = separates & ~np.isnan(logp) & (margin > SALE_BASIS_MARGIN * gap)
    basis = np.where(d_s <= d_u, _SHELLED, _UNSHELLED).astype(object)

    h_su = np.isin(c_h, _SU)
    s_su = np.isin(c_s, _SU)
    na_pair = ~exact & ~unknown & (((c_h == _NOT_APPLICABLE) & s_su)
                                   | ((c_s == _NOT_APPLICABLE) & h_su))
    contradiction = ~exact & ~unknown & h_su & s_su

    out[exact] = ''
    out[~exact & unknown] = SALE_BASIS_WILDCARD
    # `separates` already requires a reference, so the two grounds must be
    # split explicitly: MEASURED non-separation vs. no reference at all.
    out[na_pair & has_ref & ~separates] = SALE_BASIS_NOT_APPLICABLE
    out[na_pair & ~has_ref] = SALE_BASIS_NO_REFERENCE
    # NA sale -> the row carrying the priced basis; S/U sale -> corroborated,
    # or OVERRULED by an unambiguous contrary price
    price_row = na_pair & unamb & (c_s == _NOT_APPLICABLE) & (c_h == basis)
    price_sale = na_pair & unamb & (c_h == _NOT_APPLICABLE) & (c_s == basis)
    price_overrule = na_pair & unamb & (c_h == _NOT_APPLICABLE) & (c_s != basis)
    out[price_row | price_sale] = SALE_BASIS_FROM_PRICE
    out[price_overrule] = SALE_BASIS_FROM_PRICE_OVERRULE
    out[contradiction & unamb & (basis == c_s)] = SALE_BASIS_CONTRADICTION_SALE
    out[contradiction & unamb & (basis == c_h)] = SALE_BASIS_CONTRADICTION_HARVEST
    return out


def _one_to_one(pairs, skey):
    """Split candidate pairs into the 1:1 ones and the ambiguous ones.

    A sale lands only where it is compatible with exactly ONE harvest row
    and that row with exactly ONE sale (GH #833).
    """
    if pairs.empty:
        return pairs, pairs
    n_h = pairs.groupby(skey, dropna=False)['_hrow'].transform('size')
    n_s = pairs.groupby('_hrow')['_hrow'].transform('size')
    ok = (n_h == 1) & (n_s == 1)
    return pairs[ok], pairs[~ok]


def _sale_log_price(frame):
    """Use the same affirmative, complete evidence for a donor and a target."""
    from lsms_library._sale_evidence import _amount

    q = _amount(frame['Quantity_sold'])
    v = _amount(frame['Value_sold'])
    valid = (frame['Sale_gate'].eq('yes') & frame['Sale_coverage'].eq('complete'))
    usable = (valid.to_numpy(dtype=bool, na_value=False)
              & np.isfinite(q) & np.isfinite(v) & (q > 0) & (v > 0))
    result = np.full(len(frame), np.nan)
    with np.errstate(over='ignore', divide='ignore'):
        result[usable] = np.log(v[usable] / q[usable])
    result[~np.isfinite(result)] = np.nan
    return result


def _attach_sales(t, harv, sale, *, preserve_answer_masks=False):
    """Run the sale-basis ladder: attach sales to harvest rows, decide per sale.

    ``harv`` is the consolidated harvest frame (one row per
    ``(i, plot_id, crop, u, condition, _crop_code)``); ``sale`` the
    ``_sale_block`` outputs or their concatenation. Returns ``(harv, decisions,
    tallies)``: ``harv`` with ``Quantity_sold``, ``Value_sold``, ``Sale_gate``,
    ``Sale_coverage`` and ``_branch`` ('' on an exact match, a registry key otherwise, NA where
    no sale attached); ``decisions`` one row per candidate sale (the
    ``_sale_block`` key) with its ``outcome`` (``'exact'``, a key,
    ``'ambiguous'``, ``'unresolved'``), ``rung`` and ``basis``; and the
    three JSON-safe tallies that ride on ``attrs``. The legacy
    ``preserve_answer_masks`` argument is accepted for compatibility.
    Every route now observes the same answer masks (GH #2775).
    """
    skey = _SALE_KEY
    sale = _group_sales(_sale_pieces(sale))
    sale['_srow'] = range(len(sale))

    # A sale does not reach an `unknown_plot` row (GH #1476).  Its rows
    # count here as one more place the crop grew, so a known plot beside them is
    # not a single-plot crop; the filter below keeps a sale off a crop whose only
    # rows are the sentinel.
    nplots = (harv.assign(_known_plot=harv['plot_id'].astype('string').mask(_is_unknown_plot(harv['plot_id'])))
              .groupby(['i', '_crop_code'])['_known_plot']
              .nunique(dropna=False).rename('_nplots').reset_index())
    harv = harv.merge(nplots, on=['i', '_crop_code'], how='left')
    n_harv = len(harv)
    harv['_hrow'] = range(n_harv)
    pairs = harv[['_hrow', 'i', '_crop_code', 'crop', 'u', 'condition', '_nplots', 'plot_id']] \
        .merge(sale, on=['i', '_crop_code', 'u'], how='inner')
    # Only single-plot crops are ever candidates (unchanged since GAP 1), and
    # neither a sentinel row nor a null key is a plot.
    pairs = pairs[(pairs['_nplots'] == 1) & pairs['plot_id'].notna()
                  & ~_is_unknown_plot(pairs['plot_id'])].drop(columns='plot_id').copy()
    pairs['condition'] = pairs['condition'].astype(object)
    pairs['condition_sold'] = pairs['condition_sold'].astype(object)

    # --- tier A: the bundle's rule -- exact or wildcard, 1:1 ----------------
    a_mask = ((pairs['condition'] == pairs['condition_sold'])
              | (pairs['condition'] == _CONDITION_UNKNOWN)
              | (pairs['condition_sold'] == _CONDITION_UNKNOWN))
    tier_a = pairs[a_mask]
    ok_a, amb_a = _one_to_one(tier_a, skey)
    ok_a = ok_a.assign(_branch=np.where(
        (ok_a['condition'] == ok_a['condition_sold'])
        & (ok_a['condition'] != _CONDITION_UNKNOWN), '', SALE_BASIS_WILDCARD))

    # --- the reference: this wave's agreeing sales --------------------------
    agree = ok_a[ok_a['_branch'] == ''].copy()
    agree['logp'] = _sale_log_price(agree)
    agree = agree.loc[agree['logp'].notna()]
    fine, mid, cell = _su_reference(agree)

    # --- tier B: the price rungs, on what tier A left unclaimed -------------
    claimed_h = set(tier_a['_hrow'])
    claimed_s = set(tier_a['_srow'])
    tier_b = pairs[~a_mask & ~pairs['_hrow'].isin(claimed_h)
                   & ~pairs['_srow'].isin(claimed_s)].copy()
    tier_b = _lookup_reference(tier_b, fine, mid, cell)
    tier_b['logp'] = _sale_log_price(tier_b)
    tier_b['_branch'] = derive_sale_basis(
        tier_b['condition'], tier_b['condition_sold'], tier_b['logp'],
        tier_b['m_S'], tier_b['m_U'], tier_b['P'])
    admitted = tier_b[tier_b['_branch'].notna()]
    ok_b, amb_b = _one_to_one(admitted, skey)

    carried = ['_hrow', '_srow', 'Quantity_sold', 'Value_sold', 'condition_sold',
               'Sale_gate', 'Sale_coverage', '_branch']
    ok = pd.concat([ok_a[carried], ok_b[carried]], ignore_index=True)
    assert not ok['_hrow'].duplicated().any()
    # A match without a positive amount still occupies the harvest row.
    # Preserve the source flags even when neither amount was reported.
    no_sale = ~_sold_answers(ok)
    ok.loc[no_sale, '_branch'] = ''
    zero_srow = set(ok.loc[no_sale, '_srow'])
    ok = ok.drop(columns='_srow')
    harv = harv.merge(ok, on='_hrow', how='left')
    assert len(harv) == n_harv, 'the sale attach must not change rows'

    # --- per-sale decisions -------------------------------------------------
    dec = sale.set_index('_srow')[skey + ['Quantity_sold', 'Value_sold', '_from_module_q',
                                          '_quantity_recorded', '_value_recorded',
                                          'Sale_gate', 'Sale_coverage']].copy()
    dec['crop'] = pd.Series(pairs.groupby('_srow')['crop'].first()).reindex(dec.index)
    dec['outcome'] = None
    dec['rung'] = None
    dec['basis'] = None
    cand = dec.index.isin(pairs['_srow'])
    dec.loc[cand, 'outcome'] = SALE_UNRESOLVED
    amb_all = pd.concat([amb_a, amb_b]) if len(amb_b) else amb_a
    dec.loc[dec.index.isin(amb_all['_srow']), 'outcome'] = SALE_AMBIGUOUS
    att = pd.concat([ok_a, ok_b]).set_index('_srow')
    dec.loc[att.index, 'outcome'] = np.where(att['_branch'] == '', SALE_EXACT, att['_branch'])
    dec.loc[dec.index.isin(zero_srow), 'outcome'] = SALE_NO_SALE
    if len(ok_b):
        dec.loc[ok_b['_srow'].to_numpy(), 'rung'] = ok_b['rung'].to_numpy()
        with np.errstate(invalid='ignore'):
            b_basis = np.where(np.abs(ok_b['logp'] - ok_b['m_S']) <= np.abs(ok_b['logp'] - ok_b['m_U']),
                               _SHELLED, _UNSHELLED)
        dec.loc[ok_b['_srow'].to_numpy(), 'basis'] = np.where(
            ok_b['_branch'].isin(SALE_BASIS_PRICED_KEYS), b_basis, None)
    dec = dec.reset_index()

    # --- tallies (Python scalars only: they are json.dumps'd into the parquet) --
    def _tally(sales_df, rows_df):
        amount = float(pd.to_numeric(sales_df['Value_sold'], errors='coerce').sum())
        return {'wave': t, 'sales': int(len(sales_df)),
                'rows': int(rows_df['_hrow'].nunique()) if len(rows_df) else 0,
                'value': amount}

    ambiguous = _tally(amb_all.drop_duplicates(skey), amb_all)
    unres_rows = pairs[pairs['_srow'].isin(dec.loc[dec['outcome'] == SALE_UNRESOLVED, '_srow'])]
    unresolved = _tally(unres_rows.drop_duplicates(skey), unres_rows)
    ladder = {}
    for name in (SALE_EXACT, *SALE_BASIS_KEYS):
        sub = att[att['_branch'] == ('' if name == SALE_EXACT else name)]
        qty = pd.to_numeric(sub['Quantity_sold'], errors='coerce')
        entry = {'sales': int(len(sub)),
                 'value': float(pd.to_numeric(sub['Value_sold'], errors='coerce').sum()),
                 # Historical tally includes missing as well as nonpositive.
                 'zero_quantity': int((~qty.gt(0).fillna(False)).sum()),
                 'rungs': ({str(k): int(v) for k, v in sub['rung'].value_counts().items()}
                           if 'rung' in sub.columns and len(sub) else {})}
        if name in SALE_BASIS_NA_SIDE_KEYS and len(sub):
            entry['not_applicable_side'] = {
                'sale': int((sub['condition_sold'] == _NOT_APPLICABLE).sum()),
                'harvest': int((sub['condition'] == _NOT_APPLICABLE).sum())}
        ladder[name] = entry
    # The refusal, by GROUND -- one count per way a candidate SALE fails,
    # so the registry entry's three grounds are countable and the refused
    # complement of each price rung is printed beside the rung (review of
    # 2026-09-25, items 4 and 6).  A PARTITION of the unresolved sales: each
    # is classified by its first refused tier-B pair (a sale with two
    # refused pairs on different grounds is rare -- an S/U sale against one
    # U row and one NA row -- and is counted once, on the first), or as
    # `claimed_by_tier_a` when tier B never saw it because an exact match
    # had already taken its row or its sale.
    unresolved_srows = set(dec.loc[dec['outcome'] == SALE_UNRESOLVED, '_srow'])
    refused = tier_b[tier_b['_branch'].isna() & tier_b['_srow'].isin(unresolved_srows)]
    r_h, r_s = refused['condition'].to_numpy(), refused['condition_sold'].to_numpy()
    r_sep = (refused['P'].notna() & ((refused['P'] >= SALE_BASIS_SEPARATION_P)
                                     | (refused['P'] <= 1 - SALE_BASIS_SEPARATION_P))).to_numpy()
    r_contra = np.isin(r_h, _SU) & np.isin(r_s, _SU)
    ground = np.where(r_contra & ~r_sep, 'contradiction_no_separation',
             np.where(r_contra, 'contradiction_price_undecided',
             np.where(r_s == _NOT_APPLICABLE, 'na_sale_price_undecided',
                      'na_harvest_price_undecided')))
    per_sale = (pd.DataFrame({'_srow': refused['_srow'].to_numpy(), 'ground': ground})
                .drop_duplicates('_srow')['ground'].value_counts())
    grounds = {g: int(per_sale.get(g, 0)) for g in (
        'contradiction_no_separation', 'contradiction_price_undecided',
        'na_sale_price_undecided', 'na_harvest_price_undecided')}
    grounds['claimed_by_tier_a'] = int(len(unresolved_srows - set(refused['_srow'])))
    ladder[SALE_BASIS_UNRESOLVED] = {'sales': unresolved['sales'], 'value': unresolved['value'],
                                     'rungs': {}, 'grounds': grounds}
    ladder['reference'] = {'sales': int(len(agree)),
                           'cells_fine': int(len(fine)), 'cells_mid': int(len(mid)),
                           'separating_fine': int(((fine['P'] >= SALE_BASIS_SEPARATION_P)
                                                   | (fine['P'] <= 1 - SALE_BASIS_SEPARATION_P)).sum())
                           if len(fine) else 0}
    harv = harv.drop(columns=['_nplots', '_hrow'])
    return harv, dec, {'sale_suppressed': ambiguous, 'sale_basis_mismatch': unresolved,
                       'sale_basis_ladder': ladder}


def drop_repeated_records(df):
    """Drop a raw source record that REPEATS an earlier one in every column.

    A second record identical to the first on the FULL source record -- every
    column the file ships, ids, ``visit`` and ``ea_id`` included -- is a
    duplicate entry, not a second observation (the GH #840 Niger / #651
    Tanzania rule), so summing it double-counts the one answer it repeats.
    Exactness is judged on the whole raw frame, never on the columns a block
    projects: a record that differs in ANY column is kept.  Call it on the
    frame exactly as ``get_dataframe`` returned it, before any column is
    added.

    Measured (GH #637 tail, 2026-10-23): only IHS3 2010-11 ships such repeats
    among the agriculture modules the crop_production / plot_inputs builders
    read -- Module G 9, P 1, I 61, Q 15, H 45, D 0 -- and no module of
    2013-14, 2016-17 or 2019-20 ships any, so only the 2010-11 wave scripts
    call this.  See ``CONTENTS.org``, "2010-11 ships exact repeat records".
    """
    return df[~df.duplicated(keep='first')]


def _sum_reported(grouped, keys, agg):
    """``grouped.agg(agg)`` plus ``Quantity`` summed per group; a group with
    NO reported quantity stays NA.  ``grouped`` is
    ``df.groupby(keys, as_index=False, dropna=False)``.

    A bare ``'sum'`` serves an all-blank group as ``0.0`` -- a harvest of
    nothing that the survey never recorded (GH #637 tail; the Tanzania
    precedent is PR #1263).  Malawi's Module G and P ask no "did you harvest
    [CROP] at all?" question in any wave (G07 asks only whether the harvest is
    COMPLETED), so there is no recorded no-harvest answer to turn into a zero:
    a recorded zero is ``ag_g13a`` / ``ag_p09a == 0`` and is summed as such.

    VECTORISED (``grouped['Quantity'].sum(min_count=1)``), never a per-group
    Python callable: pandas deep-copies ``attrs`` once per group for those
    (GH #871), and a callable here cost ~2 s per wave on 52k groups.  The
    cython sum is pairwise, so a sum of several floats can differ from an
    in-order sum by a few ULP (GH #905).  Output columns: ``keys``,
    ``Quantity``, then ``agg``'s in order -- the layout of the dict
    aggregation (``'Quantity'`` first) this replaced.
    """
    out = grouped.agg(agg)
    qty = grouped['Quantity'].sum(min_count=1)
    # One GroupBy, one group order; checked rather than assumed.
    if not out[keys].equals(qty[keys]):                    # pragma: no cover
        raise AssertionError('_sum_reported: group order differs between reducers')
    out.insert(len(keys), 'Quantity', qty['Quantity'].array)
    return out


_RAW_HARVEST_CODE = '_keep_raw_harvest_code'


def keep_unmapped_seasonal_harvest_code(harvest, code):
    """Mark a released, unnamed Module G code in its declaring driver only."""
    return harvest.assign(**{_RAW_HARVEST_CODE: (
        harvest['production_obs'].eq(f'reported:G:{code}').fillna(False)
        & harvest['crop'].isna()
    ).astype('boolean')})


def _consolidate_harvest(harvest_pieces):
    """Collapse exact duplicate (i, plot, crop, u, condition) harvest rows.

    Sums the reported quantity (a plot-crop may be split across several
    recorded lines in the same unit and state); keeps the first non-null
    date/flag.  A reported-line consolidation, NOT a cross-unit or
    cross-state aggregation: rows in different units ``u`` OR different
    ``condition`` stay distinct.  Adding ``condition`` to this key (GH #854)
    is what stops shelled and unshelled kilograms of the same plot-crop from
    being added together -- see ``data_info.yml``, "Quantities in different
    conditions are NOT commensurable".

    The groupby runs over EVERY row, singletons included, so the quantity
    reducer is ``_sum_reported`` (``min_count=1``): a blank ``ag_g13a`` /
    ``ag_p09a`` stays NA instead of being served as a harvest of ``0.0``
    (32 / 284 / 200 / 276 groups by wave before GH #637's tail fix).
    """
    harv = pd.concat(harvest_pieces, ignore_index=True)
    if _CROP_TEXT_WITNESS not in harv:
        harv[_CROP_TEXT_WITNESS] = False
    harv[_CROP_TEXT_WITNESS] = harv[_CROP_TEXT_WITNESS].astype('boolean').fillna(False)
    if _RAW_HARVEST_CODE not in harv:
        harv[_RAW_HARVEST_CODE] = False
    harv[_RAW_HARVEST_CODE] = harv[_RAW_HARVEST_CODE].astype('boolean').fillna(False)
    harv['u'] = harv['u'].astype('string')
    harv['condition'] = harv['condition'].astype('string')
    if 'condition_native' not in harv:
        harv['condition_native'] = pd.NA
    harv['condition_native'] = harv['condition_native'].astype('string')
    if 'Value_harvested' not in harv:
        harv['Value_harvested'] = pd.NA
    harv['Value_harvested'] = harv['Value_harvested'].astype('Float64')
    keys = ['i', 'plot_id', 'crop', 'u', 'condition', '_crop_code',
            'production_obs']
    grouped = harv.groupby(keys, as_index=False, dropna=False)
    out = _sum_reported(grouped, keys, {
        # EXACT, not a reduction: `crop_variety` is a function of
        # `_crop_code`, which is in the key, so every row in a group carries
        # the same value.
        'crop_variety':   'first',
        'planting_month': 'first',
        'harvest_month':  'first',
        'intercropped':   'first',
        'perennial':      'first',
        _CROP_TEXT_WITNESS: 'all',
        _RAW_HARVEST_CODE: 'all',
    })
    # GH #2193: a summed group serves the state its lines record only where every line
    # records the same one; lines that state different answers, or an answer beside a
    # blank, serve NA, counted.  Not a key: the key and the quantity do not move.
    states = grouped['condition_native'].nunique(dropna=False)
    answers = grouped['condition_native'].nunique(dropna=True)
    first = grouped['condition_native'].first()
    if not (out[keys].equals(states[keys]) and out[keys].equals(first[keys])
            and out[keys].equals(answers[keys])):          # pragma: no cover
        raise AssertionError('_consolidate_harvest: group order differs between reducers')
    mixed = states['condition_native'].gt(1).to_numpy()
    differ = answers['condition_native'].gt(1).to_numpy()
    out['condition_native'] = first['condition_native'].astype('string').mask(mixed, pd.NA).array
    # GH #2011: the summed lines' estimated values add as their quantities do, and a
    # group with no recorded value stays NA.
    worth = grouped['Value_harvested'].sum(min_count=1)
    if not out[keys].equals(worth[keys]):                  # pragma: no cover
        raise AssertionError('_consolidate_harvest: group order differs between reducers')
    out['Value_harvested'] = worth['Value_harvested'].array
    # GH #2457: kilograms from the unit text.
    if '_kg_per_unit' not in harv:
        harv['_kg_per_unit'], harv['_kg_source'] = pd.NA, pd.NA
    weighed = _sum_text_kg(harv.astype({'_kg_per_unit': 'Float64', '_kg_source': 'string'}),
                           keys, 'Quantity')
    if not out[keys].equals(weighed[keys]):                # pragma: no cover
        raise AssertionError('_consolidate_harvest: group order differs between reducers')
    out['Quantity_kg'] = weighed['kg'].array
    out['_kg_text'], out['_kg_factor'] = weighed['text'].array, weighed['factor'].array
    lines = grouped.size()['size'].to_numpy()
    out.attrs['condition_native_mixed'] = {
        'groups_answers_differ': int(differ.sum()),
        'groups_answer_and_blank': int((mixed & ~differ).sum()),
        'lines': int(lines[mixed].sum())}
    return out


def _sum_recovered(pieces):
    """Sum the ``attrs['unit_text_recovered']`` counts of block outputs."""
    total = {k: 0 for k in _UNIT_TEXT_RECODE}
    for piece in pieces:
        for k, n in piece.attrs.get('unit_text_recovered', {}).items():
            total[int(k)] = total.get(int(k), 0) + int(n)
    return total


#: The structural sentinel for a sale no harvest row holds (lsms_library/data_info.yml,
#: top of file).  NOT `unknown_plot`, which says a plot exists and its id is missing.
FARM_LEVEL = 'Farm-level'



def _sold_answers(frame):
    """True where a row holds a sale: a positive sold quantity or value."""
    return (pd.to_numeric(frame['Quantity_sold'], errors='coerce').astype('float64').gt(0)
            | pd.to_numeric(frame['Value_sold'], errors='coerce').astype('float64').gt(0))


def _serve_no_sales(harv, sale_pieces, t=None):
    """Show an unambiguous No on every harvest row of its household, crop and season.

    Ruling of 2026-12-31 (GH #2775). A household that sold none of a crop sold
    none from any plot and in any unit, so the zero needs neither the unit match
    of GH #824, which exists to keep ``Value_sold / Quantity_sold`` a price in
    the row's own unit, nor an allocation between plots. Module I answers for
    the rainy harvest (G) and Module Q for the tree crops (P), told apart by
    ``perennial``. All lines of the household, crop code and module must say No
    and record no amount. A Yes, a missing answer or an amount on any of them
    leaves the rows as the ladder left them.

    Runs after the ladder, so no real sale's placement can move, and fills only
    rows on which the ladder put no report. The row claims no unit, state or
    derivation key. ``Sale_gate = no`` with ``Sale_coverage = blank`` marks it.
    """
    from lsms_library.crop_sale_response import GATE_NO, answers, serve
    lines = _sale_pieces(list(sale_pieces))
    lines = lines[lines['i'].notna() & lines['_crop_code'].notna()]
    key = ['i', '_crop_code', 'perennial']
    types = {'i': 'string', '_crop_code': 'Int64', 'perennial': 'boolean'}
    lines = lines.assign(perennial=lines['_from_module_q'].astype(bool))
    # GH #2847: the shared rule decides (``crop_sale_response.answers`` / ``serve``).
    # Each piece is the tally of its lines.  The tallies, not the summed amounts, say
    # whether a line recorded an amount (a pair of recorded zeros counts as none, as
    # before).  A piece holding a Yes reads Yes; else one with an unknown gate reads
    # unanswered; else one with a No reads No.
    amounts = lines[['_sale_both', '_sale_quantity_only', '_sale_value_only',
                     '_sale_unmatched']].gt(0).any(axis=1).to_numpy(dtype=bool)
    yes = lines['_sale_yes'].gt(0).to_numpy(dtype=bool)
    no = lines['_sale_no'].gt(0).to_numpy(dtype=bool) & ~lines['_sale_unknown'].gt(0).to_numpy(dtype=bool)
    gate = np.where(yes, True, np.where(no, False, None)).astype(object)
    answered = answers(lines[key].astype(types), gate, quantity=np.where(amounts, 1., np.nan))
    # Only the rows on which the ladder put no report; no real sale's placement moves.
    open_rows = harv['Sale_gate'].isna().to_numpy()
    served, _ = serve(harv.astype({k: types[k] for k in key}), answered, on=key, where=open_rows)
    response = served['Sale_response'].to_numpy(dtype=object, na_value=None)
    at = (response == GATE_NO) & open_rows
    harv = harv.copy()
    harv.loc[at, ['Quantity_sold', 'Value_sold']] = 0.
    harv.loc[at, 'Sale_gate'], harv.loc[at, 'Sale_coverage'] = 'no', 'blank'
    # The other answers that record no amount are a sale of unknown size (a Yes) or
    # no answer (a blank gate, alone or beside a No).  They change no value;
    # ``with_sale_response`` shows them on the rows the ladder left empty.
    # Transient column, consumed by ``with_sale_response``.
    other = np.isin(response, ('gate-yes-blank', 'blank')) & open_rows
    harv['_sale_key_response'] = pd.array(np.where(other, response, None), dtype='string')
    return derive_no_sale_sibling_code(harv, lines, gate, amounts, t)


#: A "No" recorded under another code of the row's crop (ruling @ligon 2027-01-01, GH #2847).
#: Entry: `_/derivations.yml`.
NO_SALE_SIBLING_CODE = 'Malawi::crop_production::no-sale-sibling-code'

#: The catch-all codes of Modules I and Q on the shared axis (OTHER SPECIFY; the tree
#: module's OTHER).  A No on one of them is never read as the answer for another crop:
#: whether Q's OTHER line speaks for the fuel-wood, fodder and fertiliser trees Module Q
#: cannot name is open until the questionnaire is read (Malawi/_/CONTENTS.org).
_CATCH_ALL_SALE_CODES = (_CROP_OTHER_SPECIFY, 1018)

_VARIETIES = {'Maize': (1, 2, 3, 4), 'Groundnut': (11, 12, 13, 14, 15, 16),
              'Rice': (17, 18, 19, 20, 21, 22, 23, 24, 25, 26)}
#: Sibling codes, DECLARED per wave: the codes of Modules G / I that ask about
#: varieties of ONE crop separately.  Only a code listed here gives or takes a sibling
#: No; a crop label that merely covers several codes does not (reading of the ruling of
#: 2027-01-01, GH #2847 review Delta 3 H2).  Evidence: Module I's own value labels,
#: read in each wave's file(s): 1 MAIZE LOCAL, 2 MAIZE COMPOSITE/OPV, 3 MAIZE HYBRID,
#: 4 MAIZE HYBRID RECYCLED; 11 GROUNDNUT CHALIMBANA, 12 CG7, 13 MANI-PINTAR, 14 MAWANGA,
#: 15 JL24, 16 OTHER GROUNDNUT (SPECIFY); 17 RICE LOCAL, 18 FAYA, 19 PUSA, 20 TCG10,
#: 21 IET4094 (SENGA), 22 WAMBONE, 23 KILOMBERO, 24 ITA, 25 MTUPATUPA, 26 OTHER RICE
#: (SPECIFY).  The same in all five waves (2010-11 spells RISE; 2016-17 "MAIZE: LOCAL";
#: code 24 carries no I line in 2013-14 and 2016-17).
_SIBLING_SALE_CODES = {wave: _VARIETIES for wave in
                       ('2010-11', '2013-14', '2016-17', '2019-20', '2024-25')}
#: Crop labels covering several codes that are NOT declared siblings, with the reason.
#: A new many-code label must be put in one of the two (tests/test_gh2847_malawi_sibling_code_no.py).
_NOT_SIBLING_SALE_LABELS = {
    'Citrus': 'tree codes 5 ORANGE, 10 LEMON, 11 NAARTJE/TANGERINE are different fruits, not varieties',
    'Tobacco': 'codes 5 to 10 are tobacco types; not ruled on, and no such No exists in the five waves',
    'Other': 'the catch-all codes (I 48, Q OTHER): see _CATCH_ALL_SALE_CODES',
}


def derive_no_sale_sibling_code(harv, lines, gate, amounts, t=None):
    """Show a "No" recorded under a SIBLING CODE of the same crop on the crop's harvest rows.

    Varieties of one crop are asked under separate codes (maize 1 to 4, groundnut 11 to
    16, rice 17 to 26: ``_SIBLING_SALE_CODES[t]``, declared per wave; a wave not declared
    has no siblings, and neither has a label that merely covers several codes), and
    Modules G / P and I / Q are keyed independently, so a household can harvest maize
    under code 2 and answer "No" for maize under code 1, a code it has no harvest row
    for.  :func:`_serve_no_sales` matches on the code and leaves that row with no sale
    record.  Ruling of 2027-01-01: the No answers the crop.

    A harvest row takes the No where

    - the ladder put no report on it, its own code has no I / Q line at all, and its
      served label is the crop table's label for its code (a row relabelled from a
      crop text, or kept under its raw code, has no sibling);
    - the household holds lines of the same module (I for the rainy season, Q for
      trees) under OTHER codes that map to the row's crop label and that it has NO
      harvest row for (a No for a code the household also harvested answers that
      code's rows, not this one's);
    - every one of those lines says No and records no amount.

    The catch-all codes (``_CATCH_ALL_SALE_CODES``) neither give nor take such an
    answer.  The row is served as any other No (zeros, ``Sale_gate = no``, blank
    coverage) and carries :data:`NO_SALE_SIBLING_CODE`: the attachment is a
    construction, the answer is the survey's.  ``lines`` are the normalized sale
    lines with ``perennial``, ``gate`` their answers (True / False / None) and
    ``amounts`` whether each recorded an amount.
    """
    from lsms_library.crop_sale_response import GATE_NO, answers
    harv = harv.copy()
    harv['_no_sale_sibling'] = False
    code = pd.to_numeric(lines['_crop_code'], errors='coerce').astype('Int64')
    # Declared sibling groups only; perennial codes sit at +1000, so these are rainy codes.
    table = {c: name for name, codes in _SIBLING_SALE_CODES.get(t, {}).items() for c in codes}
    label = code.map(table).astype('string') if table else pd.Series(pd.NA, index=code.index, dtype='string')
    label = label.mask(lines['perennial'].astype('boolean').fillna(True).to_numpy())
    rows = pd.DataFrame({'i': harv['i'].astype('string').to_numpy(),
                         '_crop_code': pd.to_numeric(harv['_crop_code'], errors='coerce').astype('Int64').to_numpy(),
                         'perennial': harv['perennial'].astype('boolean').to_numpy(),
                         'label': harv['crop'].astype('string').to_numpy()})
    held = pd.MultiIndex.from_frame(rows[['i', '_crop_code', 'perennial']].dropna())
    line_key = pd.MultiIndex.from_arrays([lines['i'].astype('string'), code,
                                          lines['perennial'].astype('boolean')])
    unowned = (~line_key.isin(held) & label.notna().to_numpy()
               & ~code.isin(_CATCH_ALL_SALE_CODES).fillna(True).to_numpy())
    if not unowned.any():
        return harv
    sibling = pd.DataFrame({'i': lines['i'].astype('string').to_numpy(), 'label': label.to_numpy(),
                            'perennial': lines['perennial'].astype('boolean').to_numpy()})[unowned]
    said = answers(sibling, gate[unowned], quantity=np.where(amounts[unowned], 1., np.nan))
    said = said[said['response'].eq(GATE_NO)]           # keys come back as strings
    no = pd.MultiIndex.from_frame(said[['i', 'label', 'perennial']].astype('string'))
    row_key = pd.MultiIndex.from_frame(rows[['i', '_crop_code', 'perennial']])
    open_rows = (harv['Sale_gate'].isna() & harv['_sale_key_response'].isna()
                 & harv['Quantity_sold'].isna() & harv['Value_sold'].isna()).to_numpy()
    own_label = rows['label'].eq(rows['_crop_code'].map(table).astype('string')).fillna(False).to_numpy()
    at = (open_rows & ~row_key.isin(line_key) & own_label
          & ~rows['_crop_code'].isin(_CATCH_ALL_SALE_CODES).fillna(True).to_numpy()
          & pd.MultiIndex.from_frame(rows.assign(label=rows['_crop_code'].map(table))[
              ['i', 'label', 'perennial']].astype('string')).isin(no))
    harv.loc[at, ['Quantity_sold', 'Value_sold']] = 0.
    harv.loc[at, 'Sale_gate'], harv.loc[at, 'Sale_coverage'] = 'no', 'blank'
    harv['_no_sale_sibling'] = at
    return harv


def with_sale_response(frame):
    """``frame`` with the cross-country ``Sale_response`` (GH #2847), from ``Sale_gate``,
    ``Sale_coverage`` and the row's own amounts.  Nothing else moves.

    ``Sale_gate`` and ``Sale_coverage`` stay: they describe the LINES behind a row and
    the price rule reads them.  ``Sale_response`` is the one column every country
    serves (``lsms_library.crop_sale_response``), and it is what marks a zero that
    comes from a No:

    - ``no`` with ``blank`` coverage (the zeros of :func:`_serve_no_sales`): ``gate-no``;
    - ``no`` with an amount: ``contradicts-gate`` if positive, else ``reported``;
    - ``yes``: a positive amount ``reported``; no amount ``gate-yes-blank``; recorded
      zeros only ``contradicts-gate``;
    - ``unknown`` or ``mixed``: an amount ``reported``, none ``blank``;
    - no matched report: an amount on the row ``reported`` (a Farm-level sale); else
      the household-crop-season answer that records no amount, from
      :func:`_serve_no_sales`: a Yes ``gate-yes-blank``, an unanswered gate ``blank``;
      else NA (no sale record, or the crop's sale is on another row).
    """
    from lsms_library import crop_sale_response as R
    from lsms_library.crop_sale_response import classify  # by name: the cache follows an edit
    gate = frame['Sale_gate'].astype('string').to_numpy(dtype=object, na_value=None)
    blank = frame['Sale_coverage'].astype('string').eq('blank').fillna(False).to_numpy(dtype=bool)
    q = pd.to_numeric(frame['Quantity_sold'], errors='coerce').to_numpy(dtype='float64', na_value=np.nan)
    v = pd.to_numeric(frame['Value_sold'], errors='coerce').to_numpy(dtype='float64', na_value=np.nan)
    recorded = ~np.isnan(q) | ~np.isnan(v)
    positive = (np.nan_to_num(q) > 0) | (np.nan_to_num(v) > 0)
    yes, no = gate == 'yes', gate == 'no'
    other = (gate == 'unknown') | (gate == 'mixed')
    # One classifier for every country.  ``blank`` coverage says the lines recorded
    # no amount, so the zeros on such a row are the No's, not a report.
    none = blank & ~positive
    out = classify(np.where(yes, True, np.where(no, False, None)).astype(object),
                   np.where(none, np.nan, q), np.where(none, np.nan, v))
    out[~(yes | no | other) & ~recorded] = None      # no matched report, nothing on the row
    out[no & ~blank & ~recorded] = None
    frame = frame.copy()
    if '_sale_key_response' in frame.columns:
        key = frame.pop('_sale_key_response').astype('string').to_numpy(dtype=object, na_value=None)
        use = np.array([o is None and k is not None for o, k in zip(out, key)], dtype=bool)
        out[use] = key[use]
    frame[R.COLUMN] = pd.array(out, dtype='string')
    return frame


def _production_obs_of_sale(sale):
    """``reported:<I|Q>:<code>`` of a sale's own record; a repeat is told apart.

    The module that asked, and the code on the shared axis (a perennial code less its
    offset, after the GH #869 recode; sugar cane's 39 is 39 in either module).  A
    household can hold two records of one code, in two units or states, and each keeps
    its own row: repeated IDs suffix EVERY occurrence with ``/row:<n>``, the zero-based
    order within the household and code (the canonical grammar, ``data_info.yml``,
    ``production_obs``).
    """
    code = pd.to_numeric(sale['_crop_code'], errors='coerce').astype('Int64')
    module_q = sale['_from_module_q'].astype('boolean').fillna(False).to_numpy(dtype=bool)
    native = code.where(code.lt(1000).fillna(True), code - 1000)
    token = ('reported:' + pd.Series(np.where(module_q, 'Q', 'I'), index=sale.index, dtype='string')
             + ':' + native.astype('string'))
    keys = [sale['i'], code]
    n = token.groupby(keys).transform('size')
    nth = token.groupby(keys).cumcount().astype('string')
    return token.where(n.eq(1), token + '/row:' + nth).astype('string')


#: A sale on its crop's one harvest row in another unit (user selected 2026-11-10, GH #1457).
#: Entry: `_/derivations.yml`.
SALE_OTHER_UNIT = 'Malawi::crop_production::sale-other-unit-single-row'


def derive_other_unit_sale(harv, decisions):
    """Put a sale in another unit on its crop's ONE harvest row, in its own unit.

    User selected on 2026-11-10 (GH #1457).  A sale the ladder had no candidate for (no harvest row in its unit) goes on the
    household-crop's single harvest row where (1) it is a sale, (2) the row names a plot,
    (3) its state is compatible with the row's: equal, or either unknown, the ladder's
    tier A, since a sale on another basis is what GH #833 refused, and a price cannot
    decide across units, and (4) the row holds no other record and no other such sale
    wants it.  ``Value_sold / Quantity_sold`` is then a price per ``Unit_sold``, which is
    the canonical denominator (the ruling of 2026-10-23 on GH #824), and differs from
    the row's ``u``.

    Returns ``(harv, decisions)``: the row's sale columns filled, ``_branch`` set to
    :data:`SALE_OTHER_UNIT`, and the decision's ``outcome`` the same, so the sale takes
    no Farm-level row.  Nothing else moves.
    """
    outcome = decisions['outcome'].astype(object)
    wanting = decisions[outcome.isna().to_numpy() & _sold_answers(decisions).to_numpy()
                        & decisions['u'].notna().to_numpy()]
    n_rows = harv.groupby(['i', '_crop_code'], dropna=False)['_crop_code'].transform('size')
    # A matched record can have two blanks. It still owns the sale slot.
    free = (harv['_branch'].isna() & harv['Quantity_sold'].isna()
            & harv['Value_sold'].isna()).to_numpy()
    known = (harv['plot_id'].notna() & ~_is_unknown_plot(harv['plot_id'])).to_numpy()
    rows = harv.loc[n_rows.eq(1).to_numpy() & free & known, ['i', '_crop_code', 'condition']].copy()
    rows['_row'] = rows.index
    pairs = wanting.reset_index().rename(columns={'index': '_dec'}).astype(
        {'i': 'string', '_crop_code': 'Int64'}).merge(
        rows.astype({'i': 'string', '_crop_code': 'Int64'}), on=['i', '_crop_code'], how='inner')
    state, sold = pairs['condition'].astype(object), pairs['condition_sold'].astype(object)
    pairs = pairs[(state == sold) | (state == _CONDITION_UNKNOWN) | (sold == _CONDITION_UNKNOWN)]
    pairs = pairs[~pairs['_row'].duplicated(keep=False)]
    harv, decisions = harv.copy(), decisions.copy()
    at = pairs['_row'].to_numpy()
    for col in ('Quantity_sold', 'Value_sold'):
        recorded = pairs[f"_{'quantity' if col == 'Quantity_sold' else 'value'}_recorded"].astype(bool)
        harv.loc[at, col] = pd.to_numeric(pairs[col], errors='coerce').astype('Float64').where(recorded).to_numpy()
    for field in ('Sale_gate', 'Sale_coverage'):
        harv.loc[at, field] = pairs[field].array
    harv.loc[at, '_branch'] = SALE_OTHER_UNIT
    harv.loc[at, '_other_unit'] = pairs['u'].astype('string').to_numpy()
    harv.loc[at, '_other_state'] = pairs['condition_sold'].astype('string').to_numpy()
    decisions.loc[pairs['_dec'].to_numpy(), 'outcome'] = SALE_OTHER_UNIT
    return harv, decisions


def _farm_level_sales(t, decisions, harv=None):
    """One row per sale that reached no harvest row, on ``plot_id = FARM_LEVEL``.

    The ruling on GH #843, option (d), extended in bulk on 2026-11-04 (GH #1457).
    What the ladder attached stays where it is; this takes every other sale: a crop on
    two or more plots, a crop with no harvest row, a sale in a unit no row of its one
    plot uses that derive_other_unit_sale cannot place, and one the ladder refused
    for its basis (GH #833). Also one
    the ladder attached to a harvest row that is then dropped because its crop code
    is in no table. Keep each reported amount, the gate and the joint
    coverage of the source lines. Unit and state are the sale's own, in ``Unit_sold`` /
    ``Condition_sold``.  ``u``, ``condition`` describe a harvest, which this row does
    not have, so they are the sentinels.  One row per ``_sale_block`` record: no sale is
    split, or summed further.

    ``decisions`` is the second return value of :func:`_attach_sales`; ``harv`` the
    harvest frame it returned.  A household's own harvest rows name the crop where they
    agree, so a sale of code 48 beside lines whose text says cowpea (GH #1228) is
    ``Cowpea (Khobwe)`` as they are, and not a second crop.  Returns the frame in the
    columns of the harvest frame it joins, and its tally.
    """
    from lsms_library.transformations import U_UNKNOWN
    crop_map = _malawi_code_map('harmonize_crop')
    outcome = decisions['outcome'].astype(object)
    no_row = outcome.isna() | outcome.isin([SALE_AMBIGUOUS, SALE_UNRESOLVED])
    dropped_row = (pd.to_numeric(decisions['_crop_code'], errors='coerce').astype('Int64')
                   .map(crop_map).isna())
    sale = decisions[(no_row | dropped_row).to_numpy() & _sold_answers(decisions).to_numpy()].copy()
    code = pd.to_numeric(sale['_crop_code'], errors='coerce').astype('Int64')
    crop = code.map(crop_map)
    in_table = crop.notna()
    crop_named = np.zeros(len(sale), dtype=bool)
    if harv is not None:
        keys = ['i', '_crop_code', 'crop']
        named = harv[keys + [_CROP_TEXT_WITNESS]].dropna(subset=['crop'])
        named = (named.groupby(keys, as_index=False, sort=False, dropna=False)
                 [_CROP_TEXT_WITNESS].all())
        named = named[~named.duplicated(['i', '_crop_code'], keep=False)].astype(
            {'i': 'string', '_crop_code': 'Int64', 'crop': 'string'})
        own = pd.DataFrame({'i': sale['i'].astype('string').values, '_crop_code': code.values}).merge(
            named, on=['i', '_crop_code'], how='left')
        crop = own['crop'].set_axis(sale.index).where(own['crop'].notna().to_numpy(), crop)
        # Keep the established label routing. The key needs stronger evidence:
        # every contributing harvest must have taken it from text.
        crop_named = own[_CROP_TEXT_WITNESS].fillna(False).to_numpy(dtype=bool)
    native = code.where(code.lt(1000).fillna(True), code - 1000)
    out = pd.DataFrame({
        'i': sale['i'].astype('string'),
        'plot_id': pd.Series(FARM_LEVEL, index=sale.index, dtype='string'),
        # A code the table does not carry passes through as itself (data_info.yml, `j`):
        # the harvest side drops such a row with a warning, and this one holds money.
        'crop': crop.astype('string').where(crop.notna(), native.astype('string')),
        '_crop_code': code,
        _CROP_TEXT_WITNESS: crop_named,
        'production_obs': _production_obs_of_sale(sale),
        'Quantity': pd.Series(pd.NA, index=sale.index, dtype='Float64'),
        'u': pd.Series(U_UNKNOWN, index=sale.index, dtype='string'),
        'condition': pd.Series(_CONDITION_UNKNOWN, index=sale.index, dtype='string'),
        'crop_variety': _map_codes(code, _malawi_code_map(_VARIETY_TABLE)),
        # A harvest answer: a sale states none (GH #2193).
        'condition_native': pd.Series(pd.NA, index=sale.index, dtype='string'),
        # A harvest's kilograms (GH #2457): this row has no harvest.
        'Quantity_kg': pd.Series(pd.NA, index=sale.index, dtype='Float64'),
        '_kg_text': False,
        '_kg_factor': False,
        # The value of a harvest: this row has none (GH #2011).
        'Value_harvested': pd.Series(pd.NA, index=sale.index, dtype='Float64'),
        'planting_month': pd.Series(pd.NA, index=sale.index, dtype='Int64'),
        'harvest_month': pd.Series(pd.NA, index=sale.index, dtype='Int64'),
        'intercropped': pd.Series(pd.NA, index=sale.index, dtype='boolean'),
        # A property of the module that asked, as on every harvest row.
        'perennial': sale['_from_module_q'].astype('boolean'),
        # A blank stays a blank here, where no existing row can move.
        'Quantity_sold': pd.to_numeric(sale['Quantity_sold'], errors='coerce').astype('Float64')
                           .where(sale['_quantity_recorded'].astype(bool)),
        'Value_sold': pd.to_numeric(sale['Value_sold'], errors='coerce').astype('Float64')
                        .where(sale['_value_recorded'].astype(bool)),
        'Unit_sold': sale['u'].astype('string'),
        'Condition_sold': sale['condition_sold'].astype('string'),
        'Sale_gate': sale['Sale_gate'].astype('string'),
        'Sale_coverage': sale['Sale_coverage'].astype('string'),
        '_branch': pd.Series(SALE_BASIS_UNRESOLVED, index=sale.index, dtype='string').where(
            sale['outcome'].astype(object).eq(SALE_UNRESOLVED).to_numpy(), pd.NA),
    }).reset_index(drop=True)
    by_cause = sale['outcome'].astype(object).where(sale['outcome'].notna(), 'no_candidate_row')
    by_cause = by_cause.where(in_table, 'crop_code_in_no_table')
    value = pd.to_numeric(sale['Value_sold'], errors='coerce').astype('float64')
    tally = {'wave': t, 'sales': int(len(sale)), 'value': float(value.sum()),
             'by_cause': {str(k): {'sales': int((by_cause == k).sum()),
                                   'value': float(value[by_cause == k].sum())}
                          for k in pd.unique(by_cause)}}
    return out, tally


#: GH #2034 (proposed rule, for the maintainer to confirm; CONTENTS.org has the counts).
#: Ordinary amounts and far too low ones form two groups, with few rows between about
#: 1/60 and 1/18 of the cell's median: 1/30 lies there.
VALUE_CHECK_FACTOR = 30
VALUE_CHECK_MIN_ROWS = 30
#: A cell with a larger share of rows this far from its median, on either side, may
#: have its median in the wrong group.  No cell of 2019-20 or 2024-25 has one.
VALUE_CHECK_MAX_FAR_SHARE = 0.30


def harvest_value_check(rows):
    """``Value_harvested_check`` for one wave's rows (GH #2034).  Marks, never edits.

    Each row with a positive ``Value_harvested`` and ``Quantity`` has its value per
    unit compared with the median of its cell: the rows of the same wave, crop and
    unit ``u``, both files of the wave together, the low rows included.

    ``low_per_unit``
        below 1/``VALUE_CHECK_FACTOR`` of the median, value and count differ;
    ``low_per_unit_equals_count``
        below it, and the value is the same number as the count;
    ``not_judged``
        no usable median: under ``VALUE_CHECK_MIN_ROWS`` such rows in the cell, a unit
        that names none ('Other (Specify)' or missing), or a share above
        ``VALUE_CHECK_MAX_FAR_SHARE`` of the cell more than the factor away from its
        median, on either side.

    NA is not marked, which is not verified.  A value equal to its count is NA when it is
    not low, so equality alone is no mark; so is a value far ABOVE the median, and
    a recorded 0, which the value itself shows.  A mark says that value and count do not
    fit together, not which of them is wrong.

    A row's mark depends on its wave's other rows.  It is computed once, when the wave
    is built, from every row of that wave and of no other, so a request for one wave
    carries the marks of a request for all.
    """
    value = pd.to_numeric(rows['Value_harvested'], errors='coerce').astype('float64')
    count = pd.to_numeric(rows['Quantity'], errors='coerce').astype('float64')
    pair = (value.gt(0) & count.gt(0)).to_numpy()
    out = pd.Series(pd.NA, index=rows.index, dtype='string')
    if not pair.any():
        return out
    d = pd.DataFrame({'crop': rows['crop'].astype('string').to_numpy(dtype=object),
                      'u': rows['u'].astype('string').to_numpy(dtype=object),
                      'price': (value / count).to_numpy()})[pair]
    cells = d.groupby(['crop', 'u'], dropna=False)['price']
    ratio = d['price'] / cells.transform('median')
    low = ratio < 1 / VALUE_CHECK_FACTOR
    far = low | (ratio > VALUE_CHECK_FACTOR)
    share = far.astype(float).groupby([d['crop'], d['u']], dropna=False).transform('mean')
    judged = (cells.transform('size').ge(VALUE_CHECK_MIN_ROWS) & share.le(VALUE_CHECK_MAX_FAR_SHARE)
              & d['u'].notna() & d['u'].ne('Other (Specify)'))
    equal = (value == count).to_numpy()[pair]
    word = np.where(~judged, 'not_judged', np.where(
        low & equal, 'low_per_unit_equals_count', np.where(low, 'low_per_unit', None)))
    out.iloc[np.flatnonzero(pair)] = pd.array(word, dtype='string')
    return out


def assemble_crop_production(t, harvest_pieces, sale_pieces, *, attach_other_unit_sales=True,
                             preserve_attached_sale_masks=False, gate_pieces=None):
    """Combine reshaped harvest (_harvest_block) and sale (_sale_block)
    pieces into the canonical crop_production DataFrame for wave ``t``.

    Parameters
    ----------
    t : str — wave id, used as the ``t`` index value.
    harvest_pieces : list[pd.DataFrame] — outputs of _harvest_block.
    sale_pieces : list[pd.DataFrame] — outputs of _sale_block (may be []).
        A frame without a ``condition_sold`` column is treated as a sale
        whose shelled/unshelled state is unrecorded (``unknown_condition``).
    attach_other_unit_sales : bool — also apply the separate GH #1457
        different-unit rule. Modern P/Q use only the same-unit ladder
        (GH #1724; ledger sec. 4).
    preserve_attached_sale_masks : bool — accepted for compatibility. Every
        route preserves missing answers. Only explicit No on every source
        line with both amounts blank supplies a zero pair (#2775).

    Returns
    -------
    pd.DataFrame indexed (t, i, plot, crop) with columns Quantity, u,
    condition, production_obs, Value_harvested, Value_harvested_check,
    Quantity_sold, Value_sold, Sale_gate, Sale_coverage, Derivation,
    planting_month, harvest_month, intercropped, perennial. Amounts retain
    their recorded support except for the explicit No rule above. The
    ladder may derive the sale placement and basis. The reported harvest
    condition is preserved. ``u``, ``condition``
    and ``production_obs`` are declared INDEX LEVELS in
    ``_/data_scheme.yml`` and are promoted by the framework; they are left
    as columns here for the same reason ``u`` always was.

    Sale attachment is the LADDER above (``_attach_sales``): a sale is
    attached ONLY where the (i, crop) is grown on exactly one plot, to the
    harvest row measured in the SAME unit ``u`` as the sale (the sale
    quantity is asked in its own unit, ag_i02b / ag_q02b, which differs
    from the harvest unit for 22.2% of 2010-11 sale rows, GH #824), and only
    on a rung the ladder admits: an exact basis match; the unknown
    wildcard (either side did not answer -- every Module P harvest row,
    every 2010-11 / 2013-14 Module Q sale); a not-applicable side decided
    by PRICE where the wave's own agreeing sales show the basis is priced
    (corroborating the sale's own answer, or overruling it), taken AS the
    basis where they measurably do not, or admitted on the absence of any
    reference; a contradiction decided by price.  Each rung past the exact
    match is a registered derivation and
    stamps its key on ``Derivation``; the 1:1 gate (a sale lands only where
    it is compatible with exactly one row and that row with exactly one
    sale) holds on every rung.  What no rung admits is suppressed and
    COUNTED: ``attrs['sale_suppressed']`` (AMBIGUOUS pairings, the GH #854
    tally, shape unchanged), ``attrs['sale_basis_mismatch']`` (UNRESOLVED
    -- registered as the refusal ``sale-basis-unresolved``), and
    ``attrs['sale_basis_ladder']`` (sales and MWK per rung).

    Every sale none of that reaches is served too (GH #1457, ruling on GH #843 option
    (d)): ONE row per ``_sale_block`` record with ``plot_id = 'Farm-level'``, no
    ``Quantity``, ``u = 'Unknown'``, ``condition = 'unknown_condition'``, and the sale's
    own unit and state in ``Unit_sold`` / ``Condition_sold`` (:func:`_farm_level_sales`,
    ``attrs['sale_farm_level']``).  Those two columns are filled on every row holding a
    sale. The #1457 sole-row placement can use a different ``Unit_sold``
    from the harvest's ``u``. Only an affirmative report with complete
    coverage and positive totals supports a unit price.

    A crop the household says it did not sell shows zero sold on every harvest
    row, whatever the unit and the number of plots (:func:`_serve_no_sales`).
    """
    # GH #856: how many OTHER (SPECIFY) unit rows each block recovered to a
    # coded unit from its own specify text, summed over the wave's pieces.
    recovered = {'harvest': _sum_recovered(harvest_pieces),
                 'sale': _sum_recovered(sale_pieces or [])}

    harv = _consolidate_harvest(harvest_pieces)
    native_mixed = dict(harv.attrs.get('condition_native_mixed', {}))

    if sale_pieces:
        harv, _decisions, tallies = _attach_sales(
            t, harv, sale_pieces, preserve_answer_masks=preserve_attached_sale_masks)
        tally, mismatch = tallies['sale_suppressed'], tallies['sale_basis_mismatch']
        # Same-unit matches with a positive amount carry the sale unit and
        # state. Keep gate and coverage even when nothing positive was reported.
        holds_sale = _sold_answers(harv)
        harv['Unit_sold'] = harv['u'].astype('string').where(holds_sale, pd.NA)
        harv['Condition_sold'] = harv['condition_sold'].astype('string').where(holds_sale, pd.NA)
        harv = harv.drop(columns='condition_sold')
        if attach_other_unit_sales:
            harv['_other_unit'] = pd.array([pd.NA] * len(harv), dtype='string')
            harv['_other_state'] = pd.array([pd.NA] * len(harv), dtype='string')
            harv, _decisions = derive_other_unit_sale(harv, _decisions)
            harv['Unit_sold'] = harv['_other_unit'].where(harv['_other_unit'].notna(), harv['Unit_sold'])
            harv['Condition_sold'] = harv['_other_state'].where(harv['_other_state'].notna(), harv['Condition_sold'])
            harv = harv.drop(columns=['_other_unit', '_other_state'])
        farm, farm_tally = _farm_level_sales(t, _decisions, harv)
        # "Attach nothing and COUNT IT" -- and the counting has to be code,
        # not a number frozen in CONTENTS.org that will not move when the
        # data does (GH #854 red-team item 6).
        if tally['sales']:
            warnings.warn(
                f"Malawi/crop_production {t}: {tally['sales']} household-crop "
                f"sale(s) totalling {tally['value']:,.0f} MWK were NOT "
                f"attached to any harvest row, because the pairing is "
                f"AMBIGUOUS ({tally['rows']} candidate rows): the sale's "
                f"shelled/unshelled answer is compatible with more than one "
                f"harvest row of that plot-crop and unit (or one row with "
                f"more than one sale), and attaching it to all of them "
                f"would double-count it.  Each is served on a Farm-level row "
                f"(GH #1457).  GH #854 / #833.",
                SaleAttachmentWarning, stacklevel=2)
        if mismatch['sales']:
            grounds = tallies['sale_basis_ladder'].get(SALE_BASIS_UNRESOLVED, {}).get('grounds', {})
            warnings.warn(
                f"Malawi/crop_production {t}: {mismatch['sales']} "
                f"household-crop sale(s) totalling {mismatch['value']:,.0f} "
                f"MWK were NOT attached to any harvest row "
                f"({mismatch['rows']} candidate rows), because no rung of "
                f"the sale-basis ladder admits the pair on any of three "
                f"grounds: the sale's own shelled/unshelled answer (ag_i02c "
                f"/ ag_q02c) CONTRADICTS the harvest row's (ag_g13c) in a "
                f"cell whose prices do not separate the bases or whose "
                f"price cannot decide it; a not-applicable side in a "
                f"SEPARATING cell whose sale price is missing, sits in the "
                f"middle half between the medians, or names a basis no "
                f"unclaimed row carries; or the row / sale was already "
                f"claimed on an exact match.  By ground: {grounds}.  A sale "
                f"on a different basis is not a quantity of the row's "
                f"declared grain (GH #833); each is served on a Farm-level row "
                f"instead (GH #1457), and {SALE_BASIS_UNRESOLVED} names the refusal.",
                SaleAttachmentWarning, stacklevel=2)
    else:
        harv['Quantity_sold'] = pd.array([pd.NA] * len(harv), dtype='Float64')
        harv['Value_sold'] = pd.array([pd.NA] * len(harv), dtype='Float64')
        harv['_branch'] = pd.array([pd.NA] * len(harv), dtype='string')
        harv['Unit_sold'] = pd.array([pd.NA] * len(harv), dtype='string')
        harv['Condition_sold'] = pd.array([pd.NA] * len(harv), dtype='string')
        harv['Sale_gate'] = pd.array([pd.NA] * len(harv), dtype='string')
        harv['Sale_coverage'] = pd.array([pd.NA] * len(harv), dtype='string')
        farm, farm_tally = None, {'wave': t, 'sales': 0, 'value': 0.0, 'by_cause': {}}
        tally = {'wave': t, 'sales': 0, 'rows': 0, 'value': 0.0}
        mismatch = {'wave': t, 'sales': 0, 'rows': 0, 'value': 0.0}
        tallies = {'sale_suppressed': tally, 'sale_basis_mismatch': mismatch,
                   'sale_basis_ladder': {}}

    # GH #1724: the IHS5 cross-section declares its unnamed seasonal slot.
    # Keep its raw code like the seed table, but only AFTER the unchanged
    # unmanaged-code sale policy has put its answers on Farm-level rows.
    # Publishing the label earlier would also change the price-reference cells.
    retain = harv.pop(_RAW_HARVEST_CODE).to_numpy(dtype=bool)
    if retain.any():
        harv.loc[retain, 'crop'] = harv.loc[retain, '_crop_code'].astype('string')
        harv.loc[retain, ['Quantity_sold', 'Value_sold', 'Unit_sold',
                          'Condition_sold', 'Sale_gate', 'Sale_coverage', '_branch']] = pd.NA
    if sale_pieces:
        # ``gate_pieces``: every line of the sale module, where the ladder is handed
        # fewer (2024-25 gives it the No lines only).  The gate rules must see a Yes,
        # a blank and an amount too (GH #2847 Delta 3 H1).
        harv = _serve_no_sales(harv, gate_pieces if gate_pieces is not None else sale_pieces, t)

    # GH #637 defect A: keep each native crop coordinate instead of final
    # sum/first across codes sharing a preferred label. Same-code/unit/state
    # line reduction remains in _consolidate_harvest; sales and factors retain
    # their existing code-based rules (ledger 637a §4-5).
    # crop must be non-null for the index; rows where the code did not map
    # to a Preferred Label are dropped from the index axis.  No crop code
    # in harmonize_crop maps to a null Preferred Label, so this fires only
    # on a code the table does not carry at all -- which is exactly how the
    # IHS4/IHS5 Module P recode (cassava 100, GH #869) silently vanished
    # before `_PERENNIAL_RECODE` was added.  Report it LOUDLY.
    unmapped = harv[harv['crop'].isna()]
    if len(unmapped):
        n_qty = int(unmapped['Quantity'].notna().sum())
        warnings.warn(
            f"Malawi/crop_production {t}: {len(unmapped)} harvest row(s) "
            f"({n_qty} with a reported Quantity) carry a crop code absent "
            f"from harmonize_crop and are being DROPPED: "
            f"{dict(unmapped['_crop_code'].value_counts().sort_index())}. "
            f"If this is a survey recode, extend harmonize_crop (or "
            f"_PERENNIAL_RECODE) rather than accepting the loss.  GH #869.",
            stacklevel=2)
    harv = harv[harv['crop'].notna()]

    if farm is not None and len(farm):
        harv = pd.concat([harv, farm.assign(_sale_key_response=pd.NA, _no_sale_sibling=False)[harv.columns]],
                         ignore_index=True)

    harv['t'] = t

    # These columns are promoted by the framework. Refuse a repeated full
    # native coordinate rather than selecting another code's variety/sale.
    _grain = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']
    if harv.duplicated(_grain).any():
        raise ValueError('Malawi crop_production repeats a native crop coordinate')

    # Stamp the unchanged registered sale-basis branch on each native row.
    branch = harv['_branch'].astype(object)
    harv['Derivation'] = pd.array(
        [pd.NA if (b is None or pd.isna(b) or b == '') else str(b) for b in branch],
        dtype='string')
    harv = harv.drop(columns=['_branch'])
    # GH #1228 ("Register all waves"): every row whose crop a crop text set -- a code-48
    # harvest line, or a Farm-level code-48 sale that took its household's label --
    # carries the relabel's key, beside any ladder key the row already holds.
    named = harv.pop(_CROP_TEXT_WITNESS).to_numpy(dtype=bool)
    harv['Derivation'] = union_derivation_key(harv['Derivation'], named,
                                              CROP_TEXT_KEYS['crop_production'])
    # GH #2457: kilograms from the unit text, on either side of the row.
    for source in ('text', 'factor'):
        harv['Derivation'] = union_derivation_key(
            harv['Derivation'], harv.pop(f'_kg_{source}').to_numpy(dtype=bool),
            UNIT_TEXT_KG_KEYS['harvest', source])
    # GH #2847 (ruling of 2027-01-01): a No recorded under a sibling code of the crop.
    if '_no_sale_sibling' in harv.columns:
        harv['Derivation'] = union_derivation_key(
            harv['Derivation'], harv.pop('_no_sale_sibling').fillna(False).to_numpy(dtype=bool),
            NO_SALE_SIBLING_CODE)
    harv = attach_sold_kg(harv, sale_pieces).drop(columns='_crop_code')

    harv['Value_harvested_check'] = harvest_value_check(harv)
    harv = with_sale_response(harv)

    out = harv.set_index(['t', 'i', 'plot_id', 'crop'])
    # Readable by a test without parsing a warning message.  It does NOT
    # survive to_parquet (attrs are not written), which is why the warning
    # above exists as well -- the warning is what a build log sees.
    out.attrs['sale_suppressed'] = tally
    out.attrs['sale_basis_mismatch'] = mismatch
    out.attrs['sale_basis_ladder'] = tallies['sale_basis_ladder']
    out.attrs['sale_farm_level'] = farm_tally
    out.attrs['unit_text_recovered'] = recovered
    out.attrs['crop_text_recovered'] = sum(
        piece.attrs.get('crop_text_recovered', 0) for piece in harvest_pieces)
    left = {}
    for piece in harvest_pieces:
        for k, n in piece.attrs.get('crop_text_left_other', {}).items():
            left[k] = left.get(k, 0) + int(n)
    out.attrs['crop_text_left_other'] = dict(sorted(left.items()))
    missing = {}
    for piece in harvest_pieces:
        for k, n in piece.attrs.get('crop_code_missing', {}).items():
            missing[k] = missing.get(k, 0) + int(n)
    out.attrs['crop_code_missing'] = missing
    out.attrs['condition_native_mixed'] = native_mixed
    return out


def crop_source_fingerprint(data_path, *, script_path):
    """The ``source_ref`` of :func:`_harvest_block`: ``local_tools.source_fingerprint``
    of the literal file a wave script reads (GH #2195).  Sidecar only, as the canonical
    ``production_obs`` grammar requires (``lsms_library/data_info.yml``)."""
    from pathlib import Path
    from lsms_library.local_tools import source_fingerprint
    path = Path(data_path)
    if not path.is_absolute():
        path = Path(script_path).resolve().parent / path
    reference = source_fingerprint(path.resolve())
    if not reference.startswith('dvc:'):
        raise ValueError(f'Malawi crop source has no declared sidecar: {data_path}')
    return reference


# --- the inputs behind the ladder's keys ------------------------------------
#
# `Country('Malawi').derivation_inputs(key, wave=...)` hands back the raw
# Module I / Q lines, under their ORIGINAL variable names, keyed to join the
# served (t, i, plot_id, crop, u, condition) rows on (t, i, crop, u).  The
# source table below transcribes the four wave scripts
# (`Malawi/<wave>/_/crop_production.py`), which stay the build's source of
# truth; a test checks every file named here is named in its script.

#: GH #856: the unit specify-text columns the 2016-17 / 2019-20 scripts hand
#: `_harvest_block` (``unit_text``) and `_sale_block` (``unit_sold_text``).
#: 2010-11 spells the columns `_os` and has none of the recovered strings; 2013-14
#: ships no text, so its half names none (`dict.get` -> None).
_UNIT_TEXT_COLS = dict(gtext='ag_g13b_oth', ptext='ag_p09b_oth',
                       itext='ag_i02b_oth', qtext='ag_q02b_oth')

_CROP_SALE_SOURCES = {
    '2010-11': [dict(half='full', dir='Data/Full_Sample/Agriculture',
                     g='ag_mod_g.dta', p='ag_mod_p.dta', i='ag_mod_i.dta', q='ag_mod_q.dta',
                     hhid='case_id', prefix='', plot='named',
                     gplot='ag_g0b', gcrop='ag_g0d', pplot='ag_p0b', pcrop='ag_p0d',
                     icrop='ag_i0b', qcrop='ag_q0b', gcrop_text='ag_g0d_os',
                     gtext='ag_g13b_os', ptext='ag_p09b_os',
                     itext='ag_i02b_os', qtext='ag_q02b_os')],
    '2013-14': [dict(half='full', dir='Data',
                     g='AG_MOD_G_13.dta', p='AG_MOD_P_13.dta', i='AG_MOD_I_13.dta', q='AG_MOD_Q_13.dta',
                     hhid='y2_hhid', prefix='', plot='named',
                     gplot='ag_g00', gcrop='ag_g0b', pplot='ag_p00', pcrop='ag_p0c',
                     icrop='ag_i0b', qcrop='ag_q0b')],
    # `d`: the Module D file whose question-20 text names a code-48 G line (GH #1228);
    # `d_restricted`: read through `read_module_d_columns` (2016-17 XS, latin-1 byte).
    '2016-17': [dict(half='xs', dir='Data/Cross_Sectional',
                     g='ag_mod_g.dta', p='ag_mod_p.dta', i='ag_mod_i.dta', q='ag_mod_q.dta',
                     d='ag_mod_d.dta', d_restricted=True,
                     hhid='case_id', prefix='cs-17-', plot='garden',
                     gplot='plotkey', gcrop='crop_code', pplot='plotkey', pcrop=None,
                     icrop='crop_code', qcrop='crop_code', **_UNIT_TEXT_COLS),
                dict(half='panel', dir='Data/Panel',
                     g='ag_mod_g_16.dta', p='ag_mod_p_16.dta', i='ag_mod_i_16.dta', q='ag_mod_q_16.dta',
                     d='ag_mod_d_16.dta',
                     hhid='y3_hhid', prefix='', plot='garden',
                     gplot='plotkey', gcrop='crop_code', pplot='plotkey', pcrop=None,
                     icrop='crop_code', qcrop='crop_code', **_UNIT_TEXT_COLS)],
    '2019-20': [dict(half='xs', dir='Data/Cross_Sectional',
                     g='ag_mod_g.dta', p='ag_mod_p.dta', i='ag_mod_i.dta', q='ag_mod_q.dta',
                     d='ag_mod_d.dta',
                     hhid='case_id', prefix='cs-19-', plot='garden',
                     gplot='plotkey', gcrop='crop_code', pplot='plotkey', pcrop=None,
                     icrop='crop_code', qcrop='crop_code', **_UNIT_TEXT_COLS),
                dict(half='panel', dir='Data/Panel',
                     g='ag_mod_g_19.dta', p='ag_mod_p_19.dta', i='ag_mod_i_19.dta', q='ag_mod_q_19.dta',
                     d='ag_mod_d_19.dta',
                     hhid='y4_hhid', prefix='', plot='garden',
                     gplot='plotkey', gcrop='crop_code', pplot='plotkey', pcrop=None,
                     icrop='crop_code', qcrop='crop_code', **_UNIT_TEXT_COLS)],
}

#: The column the 2016-17 / 2019-20 scripts write the plot's single Module D text
#: into (and its reason), and hand `_harvest_block` / `_seed_block` as ``crop_text``.
D20_TEXT_COL = '_d20_other_crop'
D20_REASON_COL = '_d20_other_crop_reason'


def attach_module_d_text(g, d, *, cropcode, hhid='hhid'):
    """Write `module_d_other_crop_text` into ``g`` as `D20_TEXT_COL` / `D20_REASON_COL`."""
    text, reason = module_d_other_crop_text(g, d, cropcode=cropcode, hhid=hhid)
    g[D20_TEXT_COL] = text
    g[D20_REASON_COL] = reason
    return g

#: The sale modules' variables, in questionnaire order, per module.
_SALE_RAW_VARS = {'I': ['ag_i01', 'ag_i02a', 'ag_i02b', 'ag_i02c', 'ag_i03'],
                  'Q': ['ag_q01', 'ag_q02a', 'ag_q02b', 'ag_q02c', 'ag_q03']}


# 2024-25 G/I and G/H agree on these held codes. Code 50 is not a text recode.
_CROPS_2024 = {48: 'Other (Specify) 1', 49: 'Other (Specify) 2', 50: 'Cowpea (Khobwe)'}


def _crop_2024_ids(frame, field):
    return frame[field].map(format_id).astype('string')


def _crop_2024_covers(xs_cover, pn_cover, *, table='crop_production'):
    """Validate the modern cover bridge before selecting a module's records.

    ``table`` names the caller's table in the refusal (GH #1275): the
    livestock, plot and people drivers share this bridge."""
    xs_ids = _crop_2024_ids(xs_cover, 'case_id')
    pn_ids = _crop_2024_ids(pn_cover, 'y5_hhid')
    if (xs_ids.isna().any() or not xs_ids.is_unique
            or pn_ids.isna().any() or not pn_ids.is_unique):
        raise ValueError(f'Malawi 2024-25 {table} has a missing or repeated cover key')
    refresh = ihps24_refreshed()
    blank_previous = _crop_2024_ids(pn_cover, 'y4_hhid').isna()
    shared = _crop_2024_ids(pn_cover.loc[blank_previous], 'case_id')
    if (shared.isna().any() or not shared.is_unique or not shared.isin(xs_ids).all()
            or refresh != dict(zip(pn_ids.loc[blank_previous], shared))
            or (CS_24 + xs_ids).isin(pn_ids).any()):
        raise ValueError(f'Malawi 2024-25 {table} has an invalid refreshment cover bridge')
    return xs_ids, pn_ids, refresh


def _crop_2024_select(frame, field, own_cover, *, omit=(), prefix='', table='crop_production'):
    ids = _crop_2024_ids(frame, field)
    if ids.isna().any() or not ids.isin(own_cover).all():
        raise ValueError(f'Malawi 2024-25 {table} has a record outside its own cover')
    keep = ~ids.isin(omit)
    # Omit the full IHPS copy, including answers absent on the IHS6 copy.
    return frame.loc[keep].assign(hhid=prefix + ids.loc[keep])


def _crop_2024_require_columns(frame, columns, source):
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError(f'{source} is missing required source columns: {", ".join(missing)}')


def _crop_2024_reported_units(frame, unit, text, source):
    """Distinguish an unadmitted reported unit from a genuinely blank answer."""
    try:
        codes, _ = _unit_codes(frame, unit, text)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f'{source} needs integer unit codes in {unit}; check the held release') from exc
    labels = codes.map(_malawi_code_map('harmonize_crop_unit'))
    unadmitted = frame[unit].notna() & labels.isna()
    if unadmitted.any():
        raise ValueError(
            f'{source} has {int(unadmitted.sum())} unadmitted reported unit code(s) in {unit}; '
            'check the held release and harmonize_crop_unit')
    return labels


def _crop_2024_perennial_harvest(frame, cropcol, half, condition_labels=None):
    """Reshape admitted P records without inferring an item or plot key.

    ``condition_labels`` is :func:`p_condition_labels` of the file ``frame`` was read
    from; ``ag_p09_1`` is served in ``condition_native`` (GH #2193)."""
    source = f'Malawi 2024-25 Module P ({half})'
    unit, text = 'ag_p09b', 'ag_p09b_oth'
    _crop_2024_require_columns(frame, (unit, text), source)
    quantity = pd.to_numeric(frame['ag_p09a'], errors='raise')
    crop = _crop_2024_ids(frame, cropcol)
    missing_crop = crop.isna()
    if (missing_crop & quantity.notna()).any():
        raise ValueError(f'Malawi 2024-25 Module P ({half}) has a harvest amount without a crop code')
    if missing_crop.any():
        warnings.warn(
            f'Malawi 2024-25 Module P ({half}): {int(missing_crop.sum())} '
            'record(s) without a crop code or harvest amount are not crop observations',
            stacklevel=2)
    frame = frame.loc[~missing_crop]
    plotkey = _crop_2024_ids(frame, 'gardenid') + '_' + _crop_2024_ids(frame, 'plotid')
    # Keep every admitted P line. The established reported-line consolidation
    # uses the full served key after unit recovery (GH #637 A; #1724 ledger
    # sec. 4), not this raw plot-crop coordinate or an inferred line id.
    _crop_2024_reported_units(frame, unit, text, source)
    harvest = _harvest_block(
        frame.assign(plotkey=plotkey), hhid='hhid', plotkey='plotkey',
        cropcode=cropcol, qty='ag_p09a', unit=unit, unit_text=text,
        plant_y='ag_p04', harv_m='ag_p06c', perennial=True, t='2024-25',
        condition_native=P_CONDITION_NATIVE, condition_native_labels=condition_labels)
    if len(harvest) != len(frame) or harvest['crop'].isna().any():
        raise ValueError(f'Malawi 2024-25 Module P ({half}) has an unlabelled harvest record')
    return harvest


def _crop_2024_reported_sales(frame, qty, value, flag, error):
    """Module I / Q lines that report a sale or say explicitly that there was none.

    A positive amount needs an affirmative gate. An explicit No is kept
    for :func:`_serve_no_sales`, as in the four earlier waves (GH #2775). A line
    with neither (a blank gate, or Yes with no positive amount) is not served.
    """
    from lsms_library._sale_evidence import _amount

    positive = (_sale_amount(frame[qty]).gt(0) | _sale_amount(frame[value]).gt(0)).fillna(False)
    gate = _amount(frame[flag])
    if not (gate[positive.to_numpy(dtype=bool)] == 1).all():
        raise ValueError(error)
    return frame.loc[positive.to_numpy(dtype=bool) | (gate == 2)]


def _crop_2024_perennial_sales(frame, id_field, half):
    """Return Q sale groups and the same admitted lines at their native grain.

    An explicit No without a crop code names no crop (117 cross-section lines),
    so it is left out, as ``_sale_block`` leaves it out in the earlier waves.
    """
    source = f'Malawi 2024-25 Module Q ({half})'
    flag, qty, unit, cond, value = _SALE_RAW_VARS['Q']
    text = 'ag_q02b_oth'
    names = [*_SALE_RAW_VARS['Q'], text]
    _crop_2024_require_columns(frame, ('crop_code', *names), source)
    frame = _crop_2024_reported_sales(
        frame, qty, value, flag, f'{source} has a positive record without Sale Yes')
    frame = frame.loc[frame['crop_code'].notna() | frame[flag].eq(1)]
    native = _crop_2024_ids(frame, 'crop_code')
    if native.isna().any() or frame.assign(_native_crop=native).duplicated(['hhid', '_native_crop']).any():
        raise ValueError(f'Malawi 2024-25 Module Q ({half}) has a missing or repeated sale key')
    crop, code = _crop_codes(frame['crop_code'], perennial=True)
    if crop.isna().any() or frame.assign(_normalized_crop=code).duplicated(['hhid', '_normalized_crop']).any():
        raise ValueError(f'Malawi 2024-25 Module Q ({half}) has an unlabelled or nonunique normalized crop')
    units = _crop_2024_reported_units(frame, unit, text, source)
    sale = _sale_block(
        frame, hhid='hhid', cropcode='crop_code', sold_flag=flag, qty_sold=qty,
        unit_sold=unit, condition=cond, value_sold=value, perennial=True,
        unit_sold_text=text)
    raw = frame[[id_field, 'crop_code', *names]].assign(
        t='2024-25', i=frame['hhid'], crop=crop,
        u=units, condition_sold=_crop_conditions(frame[cond]), _crop_code=code,
        module='Q', half=half)
    return sale, raw


def _crop_2024_perennial_pieces(xs_p, pn_p, xs_q, pn_q, covers, condition_labels=(None, None)):
    """Common P/Q selection and operands for the builder and wildcard replay.

    ``condition_labels`` is the cross-section's and the panel's :func:`p_condition_labels`
    (GH #2193)."""
    xs_ids, pn_ids, refresh = covers
    harvest, sale, raw = [], [], []
    for p, q, field, cropcol, ids, omit, prefix, half, labels in (
            (xs_p, xs_q, 'case_id', 'ag_p0c', xs_ids, (), CS_24, 'xs', condition_labels[0]),
            (pn_p, pn_q, 'y5_hhid', 'crop_code', pn_ids, refresh, '', 'panel',
             condition_labels[1])):
        harvest.append(_crop_2024_perennial_harvest(
            _crop_2024_select(p, field, ids, omit=omit, prefix=prefix), cropcol, half, labels))
        sold, lines = _crop_2024_perennial_sales(
            _crop_2024_select(q, field, ids, omit=omit, prefix=prefix), field, half)
        sale.append(sold)
        raw.append(lines)
    return harvest, sale, pd.concat(raw, ignore_index=True)


def _crop_pieces(wave):
    """Read one wave's Modules G/P/I/Q as the wave script does.

    Returns ``(harvest_pieces, sale_pieces, raw_lines)``: the first two are
    what ``assemble_crop_production`` takes; ``raw_lines`` is one row per
    raw Module I / Q line with the module's own columns plus the decoded
    join keys (``t``, ``i``, ``crop``, ``u``, ``condition_sold``,
    ``_crop_code``, ``module``, ``half``).  Nothing is cached.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave not in _CROP_SALE_SOURCES:
        raise ValueError(f'crop_production is built for {sorted(_CROP_SALE_SOURCES)}, not {wave!r}')
    root = countries_root() / 'Malawi' / wave
    unit_map = _malawi_code_map('harmonize_crop_unit')
    harvest, sale, raw = [], [], []
    for h in _CROP_SALE_SOURCES[wave]:
        d = root / h['dir']
        g, p, i_mod, q = (get_dataframe(str(d / h[k]), convert_categoricals=False)
                          for k in ('g', 'p', 'i', 'q'))
        # As the 2010-11 wave script does (GH #637 tail); every other wave's
        # G/P/I/Q ship no repeat record, so this is the identity there.
        g, p, i_mod, q = (drop_repeated_records(df) for df in (g, p, i_mod, q))
        for df in (g, p, i_mod, q):
            df['hhid'] = h['prefix'] + df[h['hhid']].apply(format_id)
        if h['plot'] == 'garden':
            for df in (g, p):
                df['plotkey'] = (df['gardenid'].apply(format_id) + '_'
                                 + df['plotid'].apply(format_id))
        crop_text, crop_reason = h.get('gcrop_text'), None
        if h.get('d'):
            # GH #1228: the plot's single Module D "Other Crop" text, as the script reads it.
            if h.get('d_restricted'):
                dmod = read_module_d_columns(d / h['d'], [h['hhid'], *D20_COLUMNS])
            else:
                dmod = get_dataframe(str(d / h['d']), convert_categoricals=False)
            dmod['hhid'] = h['prefix'] + dmod[h['hhid']].apply(format_id)
            attach_module_d_text(g, dmod, cropcode=h['gcrop'])
            crop_text, crop_reason = D20_TEXT_COL, D20_REASON_COL
        pcrop = h['pcrop'] or ('ag_p0c' if 'ag_p0c' in p.columns else 'crop_code')
        harvest += [
            _harvest_block(g, hhid='hhid', plotkey=h['gplot'], cropcode=h['gcrop'],
                           qty='ag_g13a', unit='ag_g13b', condition='ag_g13c',
                           plant_m='ag_g05a', plant_y='ag_g05b', harv_m='ag_g12b',
                           intercrop='ag_g01', perennial=False, t=wave,
                           unit_text=h.get('gtext'), crop_text=crop_text,
                           crop_text_reason=crop_reason,
                           source_ref=crop_source_fingerprint(d / h['g'], script_path=__file__),
                           value='ag_g13_1' if 'ag_g13_1' in g.columns else None),
            _harvest_block(p, hhid='hhid', plotkey=h['pplot'], cropcode=pcrop,
                           qty='ag_p09a', unit='ag_p09b', plant_y='ag_p04',
                           harv_m='ag_p06c', perennial=True, t=wave,
                           unit_text=h.get('ptext'),
                           source_ref=crop_source_fingerprint(d / h['p'], script_path=__file__),
                           condition_native=P_CONDITION_NATIVE,
                           condition_native_labels=p_condition_labels(d / h['p'])),
        ]
        for mod, df, cropcol, perennial, utext in (
                ('I', i_mod, h['icrop'], False, h.get('itext')),
                ('Q', q, h['qcrop'], True, h.get('qtext'))):
            names = _SALE_RAW_VARS[mod] + ([utext] if utext else [])
            flag, qty, unit, cond, value = _SALE_RAW_VARS[mod]
            sale.append(_sale_block(df, hhid='hhid', cropcode=cropcol, sold_flag=flag,
                                    qty_sold=qty, value_sold=value, unit_sold=unit,
                                    condition=cond, perennial=perennial,
                                    unit_sold_text=utext))
            crop_label, code = _crop_codes(df[cropcol], perennial=perennial)
            # The served `u`, decoded exactly as `_sale_block` decodes it
            # (GH #856 recovery included), so the lines join the served rows.
            u = _unit_codes(df, unit, utext)[0].map(unit_map)
            cond_sold = (_crop_conditions(df[cond]) if cond in df.columns
                         else pd.Series(_CONDITION_UNKNOWN, index=df.index, dtype='object'))
            line = pd.DataFrame({
                't': wave, 'i': df['hhid'].astype('string').values,
                'crop': crop_label.values, 'u': u.astype('string').values,
                'condition_sold': cond_sold.astype('string').values,
                '_crop_code': code.values, 'module': mod, 'half': h['half'],
                h['hhid']: df[h['hhid']].values, cropcol: df[cropcol].values,
            })
            for n in names:
                if n in df.columns:
                    line[n] = df[n].values
            raw.append(line[line['_crop_code'].notna()])
    raw = pd.concat(raw, ignore_index=True)
    # GH #1228: a code-48 line takes the label its household's harvest rows agree on,
    # as the served row it attaches to (or its Farm-level row) does, so the lines
    # join the served rows on `crop`.
    raw['crop'] = household_crop_labels(raw, _consolidate_harvest(harvest))
    return harvest, sale, raw


def sale_basis_decisions(wave):
    """Replay the ladder for one wave: one row per candidate sale.

    Columns: the ``_sale_block`` key (``i``, ``_crop_code``, ``u``,
    ``condition_sold``), ``crop``, ``Quantity_sold``, ``Value_sold``,
    ``Sale_gate``, ``Sale_coverage``,
    ``outcome`` (``'exact'``, a registry key, ``'ambiguous'``, ``'no_sale'``
    for a match with no positive amount regardless of its gate,
    ``'unresolved'``, or None for a sale with no candidate harvest row),
    ``rung`` and ``basis``.  Re-reads the sources through
    ``get_dataframe``; nothing is cached.
    """
    harvest, sale, _ = _crop_pieces(wave)
    harv = _consolidate_harvest(harvest)
    _, dec, _ = _attach_sales(wave, harv, pd.concat(sale, ignore_index=True))
    return dec


def inputs_cowpea_from_crop_text(wave):
    """The Module G lines the crop-text relabel named, with the text that named them.

    Inputs of ``Malawi::{crop_production,plot_inputs}::cowpea-from-crop-text`` (GH #1228).
    One row per relabelled code-48 Module G line: every column of the line under its
    original name, ``plot_id`` as served, ``source``; in 2016-17 / 2019-20 also the
    plot's Module D question-20 answers (``ag_d20a`` .. ``ag_d20e``, ``ag_d20_oth``,
    ``ag_d20b_oth`` where the file has it) and ``d_source``.  Indexed ``(t, i, crop)``,
    on which a relabelled harvest line, its seed row and a Farm-level code-48 sale
    that took its household's label all join.  Re-reads the files through
    ``get_dataframe``; nothing is cached.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave not in CROP_TEXT_WAVES:
        raise ValueError(f'the crop-text relabel covers {list(CROP_TEXT_WAVES)}, not {wave!r}')
    root = countries_root() / 'Malawi' / wave
    keys = ['_hh', '_k_g', '_k_p']
    out = []
    for h in _CROP_SALE_SOURCES[wave]:
        d = root / h['dir']
        # As the wave scripts read them (2010-11 drops its exact repeat records).
        g = drop_repeated_records(get_dataframe(str(d / h['g']), convert_categoricals=False)).copy()
        g['_hh'] = h['prefix'] + g[h['hhid']].apply(format_id)
        text_col, dq = h.get('gcrop_text'), None
        if h.get('d'):
            if h.get('d_restricted'):
                dmod = read_module_d_columns(d / h['d'], [h['hhid'], *D20_COLUMNS])
            else:
                dmod = get_dataframe(str(d / h['d']), convert_categoricals=False)
            dmod = dmod.copy()
            dmod['_hh'] = h['prefix'] + dmod[h['hhid']].apply(format_id)
            text, _ = module_d_other_crop_text(g, dmod, cropcode=h['gcrop'], hhid='_hh')
            g[D20_TEXT_COL] = text
            text_col = D20_TEXT_COL
            answers = [c for c in D20_COLUMNS if c in dmod.columns and c not in ('gardenid', 'plotid')]
            dq = dmod[['_hh', *answers]].assign(
                _k_g=dmod['gardenid'].apply(format_id).astype('string'),
                _k_p=dmod['plotid'].apply(format_id).astype('string'))
            dq = dq[~dq.duplicated(keys, keep=False)]
        label, named = derive_cowpea_from_crop_text(
            pd.Series(pd.NA, index=g.index, dtype='string'), g, h['gcrop'], text_col,
            t=wave, hhid='_hh')
        lines = g[named].copy()
        lines['crop'] = label[named].to_numpy()
        if h['plot'] == 'garden':
            lines['plot_id'] = (lines['gardenid'].apply(format_id) + '_'
                                + lines['plotid'].apply(format_id)).astype('string')
        else:
            lines['plot_id'] = _plot_ids(lines[h['gplot']].apply(format_id)).to_numpy()
        lines['source'] = f"{h['dir']}/{h['g']}"
        if dq is not None:
            lines = lines.assign(_k_g=lines['gardenid'].apply(format_id).astype('string'),
                                 _k_p=lines['plotid'].apply(format_id).astype('string'))
            lines = lines.merge(dq, on=keys, how='left', validate='m:1')
            lines['d_source'] = f"{h['dir']}/{h['d']}"
        lines['t'] = wave
        lines['i'] = lines['_hh'].astype('string')
        out.append(lines.drop(columns=[c for c in ('_hh', '_k_g', '_k_p', D20_TEXT_COL)
                                       if c in lines.columns]))
    return pd.concat(out, ignore_index=True).set_index(['t', 'i', 'crop'])


#: 2024-25 has its own reader of the crop modules, so it is not in `_CROP_SALE_SOURCES`.
#: The prefix is `CS_24`, which is defined further down.
_CROP_2024_SOURCES = [
    dict(half='xs', dir='Data/Cross_Sectional', g='ag_mod_g.dta', p='ag_mod_p.dta',
         i='ag_mod_i.dta', q='ag_mod_q.dta', cover='hh_mod_a_filt.dta',
         hhid='case_id', prefix='cs-24-', plot='garden', gcrop='crop_code', pcrop='ag_p0c',
         **_UNIT_TEXT_COLS),
    dict(half='panel', dir='Data/Panel', g='ag_mod_g_24.dta', p='ag_mod_p_24.dta',
         i='ag_mod_i_24.dta', q='ag_mod_q_24.dta', cover='hh_mod_a_filt_24.dta',
         hhid='y5_hhid', prefix='', plot='garden', gcrop='crop_code', pcrop='crop_code',
         **_UNIT_TEXT_COLS)]
#: The covers that give a 2019-20 line its region, per half.
_COVERS_2019 = {'xs': 'hh_mod_a_filt.dta', 'panel': 'hh_mod_a_filt_19.dta'}


def _weighed_lines(lines, h, wave, *, quantity, unit, text, code, condition):
    """The raw lines whose unit text has a weight, with that weight and its source."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    factors = None
    if wave == '2019-20':
        d = countries_root() / 'Malawi' / wave / h['dir']
        cover = get_dataframe(str(d / _COVERS_2019[h['half']]), convert_categoricals=False)
        region, label = cover_region(lines, h['hhid'], cover, with_code=True)
        lines = lines.assign(region=region, factor_region=label)
        files = {name: _ihs5_cf_path(f'ihs_{name}conversion_factor_2020.dta')
                 for name in ('seasonalcrop', 'tree')}
        labels = {name: get_dataframe(path, categories_only=True) for name, path in files.items()}
        cells = crop_unit_text_factors(*(get_dataframe(path, convert_categoricals=False)
                                         for path in files.values()), value_labels=labels)
        factors = cells['kg']
    kg, source = _unit_text_weights(lines, _unit_codes(lines, unit, text)[0], text, code,
                                    condition, 'factor_region', factors)
    positive = pd.to_numeric(lines[quantity], errors='coerce').gt(0).fillna(False)
    keep = (positive & source.notna()).to_numpy(dtype=bool)
    out = lines.assign(kg_per_unit=kg.array, kg_source=source.array).loc[keep]
    if factors is not None:
        # crop_code and region occur in both source types. Keep the
        # original factor cells distinct from the module and cover.
        key = _unit_text_factor_key(out[text], np.asarray(code)[keep], np.asarray(condition)[keep],
                                    out['factor_region'].to_numpy(), factors)
        raw = cells.drop(columns='kg').reindex(key).set_axis(out.index)
        raw = raw.where(out['kg_source'].eq('factor'), axis=0)
        out = pd.concat([out, raw], axis=1)
    return out


def _crop_unit_text_sources(wave, source):
    """Reject explicit requests outside the four records' registered waves."""
    sources = _CROP_2024_SOURCES if wave == '2024-25' else _CROP_SALE_SOURCES.get(wave, ())
    if (source == 'factor' and wave != '2019-20') or not any(h.get('gtext') for h in sources):
        raise KeyError(f'Malawi crop_production: no {source} unit text derivation in {wave}')
    return sources


def _inputs_harvest_text_kg(wave, source):
    """Raw Module G / P lines whose unit text gave the served ``Quantity_kg``."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    modern = wave == '2024-25'
    sources = _crop_unit_text_sources(wave, source)
    root = countries_root() / 'Malawi' / wave
    omit = ihps24_refreshed() if modern else ()
    out = []
    for h in sources:
        if not h.get('gtext'):
            continue
        for mod, qty, unit, cond in (('g', 'ag_g13a', 'ag_g13b', 'ag_g13c'),
                                     ('p', 'ag_p09a', 'ag_p09b', None)):
            df = get_dataframe(str(root / h['dir'] / h[mod]), convert_categoricals=False)
            if wave == '2010-11':
                df = drop_repeated_records(df)
            if modern:
                df = df[~_crop_2024_ids(df, h['hhid']).isin(omit)]
            crop = h[f'{mod}crop'] or ('ag_p0c' if 'ag_p0c' in df.columns else 'crop_code')
            label, code = _crop_codes(df[crop], perennial=mod == 'p')
            state = (_crop_conditions(df[cond]) if cond
                     else pd.Series(_CONDITION_UNKNOWN, index=df.index))
            plot = (df['gardenid'].apply(format_id) + '_' + df['plotid'].apply(format_id)
                    if h['plot'] == 'garden' else df[h[f'{mod}plot']].apply(format_id))
            keep = [c for c in (h['hhid'], 'gardenid', 'plotid', h.get(f'{mod}plot'), crop,
                                qty, unit, h[f'{mod}text'], cond) if c in df.columns]
            lines = df[keep].assign(
                t=wave, i=(h['prefix'] + df[h['hhid']].apply(format_id)).astype('string'),
                plot_id=_plot_ids(plot).to_numpy(),
                production_obs=('reported:' + mod.upper() + ':'
                                + df[crop].apply(format_id).astype('string')),
                recorded_crop=label.to_numpy(), module=mod.upper(), half=h['half'])
            out.append(_weighed_lines(lines, h, wave, quantity=qty, unit=unit,
                                      text=h[f'{mod}text'], code=code, condition=state))
    out = pd.concat(out, ignore_index=True)
    return out[out['kg_source'].eq(source)].set_index(['t', 'i', 'plot_id', 'production_obs'])


def _inputs_sold_text_kg(wave, source):
    """Raw Module I / Q lines whose unit text gave the served ``Quantity_sold_kg``."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    sources = _crop_unit_text_sources(wave, source)
    if wave == '2024-25':
        root = countries_root() / 'Malawi' / wave
        omit = ihps24_refreshed()
        raw = []
        for h in sources:
            for mod in ('I', 'Q'):
                df = get_dataframe(str(root / h['dir'] / h[mod.lower()]), convert_categoricals=False)
                df = df[~_crop_2024_ids(df, h['hhid']).isin(omit)]
                label, code = _crop_codes(df['crop_code'], perennial=mod == 'Q')
                if mod == 'I':
                    label = code.map(_CROPS_2024).fillna(label)
                names = [*_SALE_RAW_VARS[mod], h[f'{mod.lower()}text']]
                raw.append(df[[h['hhid'], 'crop_code', *names]].assign(
                    t=wave, i=(h['prefix'] + df[h['hhid']].apply(format_id)).astype('string'),
                    crop=label, _crop_code=code, module=mod, half=h['half'],
                    condition_sold=_crop_conditions(df[_SALE_RAW_VARS[mod][3]])))
        raw = pd.concat(raw, ignore_index=True)
    else:
        raw = _crop_pieces(wave)[2]
    out = []
    for h in sources:
        for mod in ('I', 'Q'):
            lines = raw[raw['half'].eq(h['half']) & raw['module'].eq(mod)]
            _, quantity, unit, _, _ = _SALE_RAW_VARS[mod]
            out.append(_weighed_lines(lines, h, wave, quantity=quantity, unit=unit,
                                      text=h[f'{mod.lower()}text'], code=lines['_crop_code'],
                                      condition=lines['condition_sold']))
    out = pd.concat(out, ignore_index=True)
    out = out[out['kg_source'].eq(source)]
    return out.drop(columns='_crop_code').set_index(['t', 'i', 'crop'])


def inputs_harvest_kg_in_unit_text(wave):
    return _inputs_harvest_text_kg(wave, 'text')


def inputs_harvest_kg_factor_of_unit_text(wave):
    return _inputs_harvest_text_kg(wave, 'factor')


def inputs_sold_kg_in_unit_text(wave):
    return _inputs_sold_text_kg(wave, 'text')


def inputs_sold_kg_factor_of_unit_text(wave):
    return _inputs_sold_text_kg(wave, 'factor')


def _inputs_sale_basis(wave, outcome, *, pieces=None):
    """Raw Module I / Q lines whose sale reached a harvest row via ``outcome``."""
    harvest, sale, raw = _crop_pieces(wave) if pieces is None else pieces
    harv = _consolidate_harvest(harvest)
    _, dec, _ = _attach_sales(wave, harv, pd.concat(sale, ignore_index=True))
    key = ['i', '_crop_code', 'u', 'condition_sold']
    picked = dec.loc[dec['outcome'] == outcome, key + ['outcome', 'rung', 'basis']]
    for c in ('u', 'condition_sold'):
        picked[c] = picked[c].astype('string')
        raw[c] = raw[c].astype('string')
    raw['_crop_code'] = raw['_crop_code'].astype('Int64')
    picked['_crop_code'] = picked['_crop_code'].astype('Int64')
    out = raw.merge(picked, on=key, how='inner')
    return out.set_index(['t', 'i', 'crop', 'u'])


def inputs_sale_other_unit_single_row(wave):
    """Native I/Q inputs of R1 attachments, enriched with their served observation.

    Retain each selected native line and the decision annotations. The sale's own
    u remains a column; it is not the harvest row's unit. No native line is reduced.
    """
    harvest, sale, raw = _crop_pieces(wave)
    harv = _consolidate_harvest(harvest)
    harv, dec, _ = _attach_sales(wave, harv, pd.concat(sale, ignore_index=True))
    harv = harv.assign(_other_unit=pd.array([pd.NA] * len(harv), dtype='string'),
                       _other_state=pd.array([pd.NA] * len(harv), dtype='string'))
    harv, dec = derive_other_unit_sale(harv, dec)
    key = ['i', '_crop_code', 'u', 'condition_sold']
    types = {'i': 'string', '_crop_code': 'Int64', 'u': 'string', 'condition_sold': 'string'}
    picked = dec.loc[dec['outcome'] == SALE_OTHER_UNIT,
                     key + ['outcome', 'rung', 'basis']].astype(types)
    lines = raw.astype(types).merge(picked, on=key, how='inner', validate='m:1')
    rows = harv.loc[harv['_branch'].eq(SALE_OTHER_UNIT).fillna(False) & harv['crop'].notna(),
                    ['i', '_crop_code', 'crop', 'production_obs']].astype(
                        {'i': 'string', '_crop_code': 'Int64', 'crop': 'string',
                         'production_obs': 'string'}).rename(columns={'crop': 'served_crop'})
    lines = lines.merge(rows, on=['i', '_crop_code'], how='left', validate='m:1')
    lines['crop'] = lines['served_crop'].where(lines['served_crop'].notna(), lines['crop'])
    return lines.drop(columns='served_crop').set_index(['t', 'i', 'crop', 'production_obs'])


def _raw_sale_lines(wave):
    """One row per raw Module I / Q line of ``wave``: the module's own columns plus ``t``,
    ``i``, ``crop`` (the crop table's label), ``_crop_code`` (shared axis) and ``module``."""
    if wave != '2024-25':
        return _crop_pieces(wave)[2]
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    root, omit, raw = countries_root() / 'Malawi' / wave, ihps24_refreshed(), []
    for h in _CROP_2024_SOURCES:
        for mod in ('I', 'Q'):
            df = get_dataframe(str(root / h['dir'] / h[mod.lower()]), convert_categoricals=False)
            df = df[~_crop_2024_ids(df, h['hhid']).isin(omit)]
            label, code = _crop_codes(df['crop_code'], perennial=mod == 'Q')
            names = [n for n in _SALE_RAW_VARS[mod] if n in df.columns]
            raw.append(df[[h['hhid'], 'crop_code', *names]].assign(
                t=wave, i=(h['prefix'] + df[h['hhid']].apply(format_id)).astype('string'),
                crop=label, _crop_code=code, module=mod, half=h['half']))
    return pd.concat(raw, ignore_index=True)


def inputs_no_sale_sibling_code(wave):
    """The raw Module I / Q lines behind :data:`NO_SALE_SIBLING_CODE` in one wave.

    For every served row carrying the key: the household's lines of the row's sale
    module (I for a rainy row, Q for a tree row) under another code of the row's crop
    label that the household has no harvest row for.  Each says No and records no
    amount.  Indexed ``(t, i, crop)``, so the lines join to the served rows; the code
    the No was recorded under is the module's own crop-code column.
    """
    from lsms_library import missing_codes
    from lsms_library.country import Country
    # The served wave rows say which rows took the No; ``derivation_inputs`` calls
    # this inside ``missing_codes.native()``, so that read is made decoded again.
    with missing_codes.decoded():
        served = Country('Malawi')[wave].crop_production().reset_index()
    obs = served['production_obs'].astype('string').str.extract(r'^reported:([GP]):(\d+)')
    served = served.assign(module=obs[0].map({'G': 'I', 'P': 'Q'}), _native=pd.to_numeric(obs[1]))
    served = served[served['module'].notna()]
    shared = pd.Series(pd.NA, index=served.index, dtype='Int64')
    for module, perennial in (('I', False), ('Q', True)):
        at = served['module'].eq(module)
        shared[at] = _crop_codes(served.loc[at, '_native'], perennial=perennial)[1]
    key = lambda f, cols: pd.MultiIndex.from_frame(f[cols].astype('string'))  # noqa: E731
    took = served[served['Derivation'].astype('string').str.contains(
        NO_SALE_SIBLING_CODE, regex=False).fillna(False)]
    raw = _raw_sale_lines(wave)
    raw = raw.assign(_code=pd.to_numeric(raw['_crop_code'], errors='coerce').astype('Int64'))
    keep = (key(raw, ['i', 'module', 'crop']).isin(key(took, ['i', 'module', 'crop']))
            & ~key(raw, ['i', 'module', '_code']).isin(
                key(served.assign(_code=shared), ['i', 'module', '_code']))
            & ~raw['_code'].isin(_CATCH_ALL_SALE_CODES).fillna(True).to_numpy())
    return raw[keep].drop(columns=['_crop_code', '_code']).set_index(['t', 'i', 'crop'])


def inputs_sale_basis_wildcard(wave):
    if wave == '2024-25':
        from lsms_library.local_tools import get_dataframe
        from lsms_library.paths import countries_root

        d = countries_root() / 'Malawi' / wave / 'Data'

        def read(path):
            return get_dataframe(str(d / path), convert_categoricals=False)

        covers = _crop_2024_covers(read('Cross_Sectional/hh_mod_a_filt.dta'),
                                  read('Panel/hh_mod_a_filt_24.dta'))
        pieces = _crop_2024_perennial_pieces(
            read('Cross_Sectional/ag_mod_p.dta'), read('Panel/ag_mod_p_24.dta'),
            read('Cross_Sectional/ag_mod_q.dta'), read('Panel/ag_mod_q_24.dta'),
            covers, (p_condition_labels(d / 'Cross_Sectional/ag_mod_p.dta'),
                     p_condition_labels(d / 'Panel/ag_mod_p_24.dta')))
        return _inputs_sale_basis(wave, SALE_BASIS_WILDCARD, pieces=pieces)
    return _inputs_sale_basis(wave, SALE_BASIS_WILDCARD)


def inputs_sale_basis_from_price(wave):
    return _inputs_sale_basis(wave, SALE_BASIS_FROM_PRICE)


def inputs_sale_basis_from_price_overrule(wave):
    return _inputs_sale_basis(wave, SALE_BASIS_FROM_PRICE_OVERRULE)


def inputs_sale_basis_not_applicable(wave):
    return _inputs_sale_basis(wave, SALE_BASIS_NOT_APPLICABLE)


def inputs_sale_basis_no_reference(wave):
    return _inputs_sale_basis(wave, SALE_BASIS_NO_REFERENCE)


def inputs_sale_basis_contradiction_sale(wave):
    return _inputs_sale_basis(wave, SALE_BASIS_CONTRADICTION_SALE)


def inputs_sale_basis_contradiction_harvest(wave):
    return _inputs_sale_basis(wave, SALE_BASIS_CONTRADICTION_HARVEST)


def inputs_sale_basis_unresolved(wave):
    """Refused I/Q inputs, with the served Farm-level observation when one exists.

    Keep every previously retrievable refused line and its annotations. A refused
    non-sale has no Farm-level row; its production_obs is missing. For a served
    refusal, join on (t, i, crop, production_obs); u remains the sale's own unit.
    """
    harvest, sale, raw = _crop_pieces(wave)
    harv = _consolidate_harvest(harvest)
    harv, dec, _ = _attach_sales(wave, harv, pd.concat(sale, ignore_index=True))
    # Replay current R1 placement before constructing the complete Farm-level set.
    harv = harv.assign(_other_unit=pd.array([pd.NA] * len(harv), dtype='string'),
                       _other_state=pd.array([pd.NA] * len(harv), dtype='string'))
    harv, dec = derive_other_unit_sale(harv, dec)
    # Generate observation suffixes on the complete Farm-level set before filtering.
    farm, _ = _farm_level_sales(wave, dec, harv)
    farm = farm[farm['_branch'].eq(SALE_BASIS_UNRESOLVED).fillna(False)]
    key = ['i', '_crop_code', 'u', 'condition_sold']
    types = {'i': 'string', '_crop_code': 'Int64', 'u': 'string', 'condition_sold': 'string'}
    picked = dec.loc[dec['outcome'] == SALE_UNRESOLVED,
                     key + ['outcome', 'rung', 'basis']].astype(types)
    lines = raw.astype(types).merge(picked, on=key, how='inner', validate='m:1')
    served = pd.DataFrame({
        'i': farm['i'].astype('string'), '_crop_code': farm['_crop_code'].astype('Int64'),
        'u': farm['Unit_sold'].astype('string'),
        'condition_sold': farm['Condition_sold'].astype('string'),
        'served_crop': farm['crop'].astype('string'),
        'production_obs': farm['production_obs'].astype('string')})
    # Enrich the old input selection; do not make serving a new input keep-filter.
    lines = lines.merge(served, on=key, how='left', validate='m:1')
    lines['crop'] = lines['served_crop'].where(lines['served_crop'].notna(), lines['crop'])
    return lines.drop(columns='served_crop').set_index(['t', 'i', 'crop', 'production_obs'])


# --- IHS5 crop-side conversion factor tables (GH #854) -------------------
#
# Malawi's IHS5 (2019-20) v04 release supplemented the survey with THREE
# conversion-factor files.  Only the food-side one was ever read
# (`2019-20/_/food_acquired.py:17`); the two crop-side ones sat DVC-tracked
# and unwired until #854:
#
#   Data/Cross_Sectional/ihs_seasonalcropconversion_factor_2020.dta  857 x 7
#   Data/Cross_Sectional/ihs_treeconversion_factor_2020.dta          153 x 6
#
# Raw grain, measured 2026-09-09:
#
#   seasonal  region x crop_code x unit_code x condition  (+ unit_name,
#             conversion, collectionround); 3 regions (North / Central /
#             South), 41 crop_code values, 15 unit_code values, 3 conditions
#             ('S: Shelled' / 'U: Unshelled' / 'Not Applicable'); zero nulls
#             in every column; ZERO duplicate rows on that key.
#   tree      region x crop_code x unit_code (NO condition column: a tree
#             crop has nothing to shell); 3 regions, 14 crop_code values,
#             9 unit_code values; zero nulls; ZERO duplicate rows.
#
# `collectionround` records whether the factor was measured in 2016, in 2019,
# or in both -- so the file itself already spans two survey rounds.
#
# THREE THINGS ARE NOT WHAT THEY LOOK LIKE.
#
# 1. `crop_code` is not a code, it is a VARIETY LABEL, and it is FINER than
#    our `crop`.  'MAIZE LOCAL' / 'MAIZE COMPOSITE/OPV' / 'MAIZE HYBRID' /
#    'MAIZE HYBRID RECYCLED' are the Module-G value labels for codes 1-4, and
#    `harmonize_crop` maps all four to the single Preferred Label 'Maize'.
#    Ten rice varieties collapse to 'Rice', six groundnuts to 'Groundnut'.
#    Collapsing them is therefore a REDUCTION, and where the variety rows
#    disagree there is no honest answer -- see `_collapse_varieties`.
# 2. `unit_code` is a STRING and its namespace is WIDER than the harvest
#    module's.  The harvest asks ag_g13b / ag_p09b on codes 1-13; the
#    conversion files add '14' (PAIL MEDIUM), '31A'/'31B'/'31C' (BUNDLE
#    small/medium/large), '98' (HEAP) and '8A'/'8B'/'8C' (BUNCH
#    small/medium/large).  No harvest row can carry those, so their factors
#    are unusable -- dropped and counted, never folded onto a coarser unit.
# 3. `region` matters and cannot be collapsed.  259 of 315 seasonal
#    (crop, unit, condition) triples and 53 of 56 tree (crop, unit) pairs
#    carry more than one distinct regional factor.  So the table is
#    region-keyed and the CALLER must resolve `region` onto crop_production;
#    `with_region` does that.  The file spells the south 'South' and
#    `cluster_features.Region` spells it 'Southern' (the `region` table in
#    categorical_mapping.org), so the loader translates -- otherwise the join
#    matches nothing, silently, for a third of the country.

#: The seasonal file's variety labels -> the Module G `crop_code` value the
#: wave scripts already read (2019-20 Cross_Sectional/ag_mod_g.dta value
#: labels for `crop_code`, which are identical to 2010-11's ag_g0d).  Only
#: the string->code step is new; the code->`crop` step is the SAME
#: `harmonize_crop` table `_crop_codes` uses, so the two sides cannot drift.
_IHS5_SEASONAL_CROPS = {
    'MAIZE LOCAL': 1, 'MAIZE COMPOSITE/OPV': 2, 'MAIZE HYBRID': 3,
    'MAIZE HYBRID RECYCLED': 4,
    'TOBACCO BURLEY': 5,
    'GROUNDNUT CHALIMBANA': 11, 'GROUNDNUT CG7': 12,
    'GROUNDNUT MANI-PINTAR': 13, 'GROUNDNUT MAWANGA': 14,
    'GROUNDNUT JL24': 15, 'OTHER GROUNDNUT (SPECIFY)': 16,
    'RICE LOCAL': 17, 'RICE FAYA': 18, 'RICE PUSA': 19, 'RICE TCG10': 20,
    'RICE IET4094 (SENGA)': 21, 'RICE WAMBONE': 22, 'RICE KILOMBERO': 23,
    'RICE ITA': 24, 'RICE MTUPATUPA': 25, 'OTHER RICE (SPECIFY)': 26,
    'GROUND BEAN(NZAMA)': 27, 'SWEET POTATO': 28,
    'IRISH [MALAWI] POTATO': 29, 'WHEAT': 30,
    'FINGER MILLET(MAWERE)': 31, 'SORGHUM': 32,
    'PEARL MILLET(MCHEWERE)': 33, 'BEANS': 34, 'SOYABEAN': 35,
    'PIGEONPEA(NANDOLO)': 36, 'COTTON': 37, 'SUNFLOWER': 38,
    'SUGAR CANE': 39, 'CABBAGE': 40, 'TANAPOSI': 41, 'NKHWANI': 42,
    'THERERE/OKRA': 43, 'TOMATO': 44, 'ONION': 45,
    # The file writes the plural; Module G's label for code 46 is 'PEA'.
    'PEAS': 46,
}

#: The tree file's labels -> the PERENNIAL crop code in the +1000 namespace
#: `_crop_codes(perennial=True)` and `harmonize_crop` use (Module P ag_p0c
#: codes 1-17, offset by 1000).  Note the file spells Masuku
#: 'MEXICAN APPLE(MASUKU)' where the 2019-20 module writes
#: 'MEXICAN APPLE [MASUKU]'; both are code 14 -> 1014.
_IHS5_TREE_CROPS = {
    'CASSAVA': 1001, 'TEA': 1002, 'MANGO': 1004, 'ORANGE': 1005,
    'PAWPAW/PAPAYA': 1006, 'BANANA': 1007, 'AVOCADO': 1008, 'GUAVA': 1009,
    'LEMON': 1010, 'NAARTJE (TANGERINE)': 1011, 'PEACH': 1012,
    '[CUSTADE APPLE] POZA': 1013, 'MEXICAN APPLE(MASUKU)': 1014,
    'MASAU': 1015,
}

#: The seasonal file's `condition` strings -> the canonical `condition`
#: vocabulary.  Deliberately keyed on the FILE'S OWN values rather than on a
#: code: the file ships the decoded string, and the three values map 1:1 onto
#: what `harmonize_crop_condition` gives ag_g13c codes 1/2/3, so the shipped
#: table and the harvest rows land in the same vocabulary by construction.
_IHS5_CONDITIONS = {
    'S: Shelled': 'shelled',
    'U: Unshelled': 'unshelled',
    'Not Applicable': 'shell_not_applicable',
}

#: The file's region spelling -> `cluster_features.Region` / the `region`
#: table's Preferred Label.  Only 'South' actually moves.
_IHS5_REGIONS = {'North': 'North', 'Central': 'Central', 'South': 'Southern'}

_IHS5_CF_DIR = '2019-20/Data/Cross_Sectional/'


def _ihs5_cf_path(filename):
    """Resolve an IHS5 conversion file relative to THIS module.

    The wave scripts run with cwd ``Malawi/<wave>/_``, but this loader is
    called from anywhere (a notebook, a test, another wave's script), so a
    ``../Data/...`` relative path would resolve differently per caller.  The
    path is built from this file's own location and handed to
    ``get_dataframe``, which still does the local -> DVC -> WB NADA fallback.
    """
    import os
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(here, '..', _IHS5_CF_DIR, filename)


def _collapse_varieties(df, keys, *, source):
    """Reduce the file's VARIETY rows to our ``crop`` grain, refusing conflicts.

    The IHS5 files key on a crop VARIETY; ``crop_production.crop`` is the
    aggregate ``harmonize_crop`` Preferred Label.  Collapsing four maize
    varieties onto 'Maize' is a reduction, and this is the loader's
    deliberate act -- ``transformations._shipped_factor_lookup`` refuses an
    ambiguous table outright and says so ("De-duplicate the table in the
    LOADER, with a stated rule").

    THE RULE: a key survives only when EVERY variety row under it reports the
    SAME factor.  Where they disagree the key is DROPPED, not averaged, not
    modal, not first -- there is no evidence here for choosing among them, and
    inventing a weight is the failure this whole layer exists to avoid
    (``CLAUDE.md`` "Grain Collapse", #854 "Never average or silently resolve a
    table lookup miss; report it").

    Measured 2026-09-09 on the two shipped files: 23 of 314 seasonal keys and
    8 of 92 tree keys disagree, so ~92% of the table survives.  The dropped
    keys are recorded on ``attrs['dropped_ambiguous']`` for reporting.

    Comparison is on the float32 value the ``.dta`` carries, exactly; two
    varieties whose factors differ in the last bit are a disagreement, which
    is the conservative direction.
    """
    # `nunique()` SKIPS NaN, so a key holding one NaN factor and one real one
    # would read nunique == 1 and `drop_duplicates` could keep the NaN row.
    # Neither shipped file has a NaN `conversion`, so this cannot fire today
    # -- it is here so the function stays correct if it is ever pointed at
    # another table (red-team latent nit, 2026-09-10).
    df = df.dropna(subset=['KgFactor'])
    g = df.groupby(keys, dropna=False)['KgFactor']
    nunique = g.nunique()
    ok = nunique[nunique == 1].index
    kept = (df.set_index(keys).loc[ok].reset_index()
            .drop_duplicates(subset=keys))
    dropped = nunique[nunique > 1]
    kept.attrs['dropped_ambiguous'] = [
        dict(zip(keys, k if isinstance(k, tuple) else (k,)))
        for k in dropped.index
    ]
    kept.attrs['source'] = source
    return kept


def crop_conversion_factors(*, by_variety=True, seasonal=True, tree=True,
                            waves=None):
    """Malawi's two SHIPPED IHS5 crop conversion tables, canonicalised.

    VINTAGE: both files are **2019-20 (IHS5) artefacts** -- the v04 release of
    catalog 3818 supplemented the survey with them, and their own
    ``collectionround`` column says each factor was measured in 2016, in 2019,
    or in both.  They are the ONLY crop-side conversion tables Malawi ships;
    IHS2 / IHS3 / IHPS-2013 / IHS4 ship none.

    NO ``t`` LEVEL BY DEFAULT, so the table applies to every wave.  That is an
    EXTRAPOLATION and it is stated rather than hidden.  Three things support
    it and one qualifies it:

    * the units are physical containers -- a 50 kg bag, an ox-cart, a pail --
      not survey instruments, and the questionnaire's own unit code list is
      unchanged across IHS3-IHS5;
    * the file already spans two rounds by its own account
      (``collectionround``), so it is not a single-year snapshot;
    * EPAR does the same and says why ("We borrow this survey's conversion
      factor files for the remaining Waves in the absence of having similar
      files for earlier versions of the survey" --
      ``Malawi IHS/Nonstandard Unit Conversion Factors/README.md``);
    * BUT nothing measured here establishes that a 2019 pail weighed what a
      2010 pail weighed.  A caller who wants the factors confined to the wave
      that shipped them passes ``waves=['2019-20']``, which adds a ``t`` level
      and fences the join to that wave.  Pass a longer list to fence it to a
      chosen subset.

    KEYED ON THE VARIETY BY DEFAULT (``by_variety=True``).  The files' crop
    key is a VARIETY -- 'MAIZE HYBRID', 'RICE FAYA', 'GROUNDNUT CG7' -- and
    ``crop_production.crop`` is the collapsed Preferred Label, so the two
    grains differ.  Keying on ``crop_variety`` (the un-collapsed column
    ``_harvest_block`` writes) is both what EPAR does -- "merge m:1 region
    crop_code_long unit condition ... //NOTE THAT WE MERGE ON CROP_CODE_LONG
    INTENTIONALLY" -- and measurably better here: it needs no de-duplication
    at all (813 rows, zero duplicate keys), it serves 6,890 rows the collapsed
    key had to refuse, and on the 66,768 rows both keys can serve it returns
    an IDENTICAL factor on every one.

    ``by_variety=False`` returns the collapsed ``crop``-keyed table instead,
    for a frame built before ``crop_variety` existed.  That path must reduce
    the varieties, and its rule is agreement-or-drop (see
    :func:`_collapse_varieties`): 23 seasonal and 8 tree keys are refused,
    which is 6,890 served rows on Groundnut, Rice and Citrus -- not noise.  It
    also cannot tell "every variety agrees" from "only one variety is in the
    file", so it hands Tobacco Burley's factor to flue-cured, NNDF, SDF and
    oriental tobacco (95 rows); the variety key withdraws those, correctly.

    Returns
    -------
    pd.DataFrame
        Columns ``KgFactor`` (kg per ONE unit of the row's ``u``, the same
        meaning ``crop_production.KgFactor`` carries) and ``Source``
        (``'IHS5 seasonal'`` or ``'IHS5 tree'``), indexed on
        ``(crop_variety, u, condition, region)`` -- or on
        ``(crop, u, condition, region)`` when ``by_variety=False`` -- plus
        ``t`` when *waves* is given.
        Every one of those is in
        :data:`~lsms_library.transformations.SHIPPED_FACTOR_JOIN_LEVELS`, so
        the frame is ready for
        ``harvest_kg(cp, shipped_factors=malawi.crop_conversion_factors())``.

        ``crop_production`` must carry ``region`` for the join to key on it;
        :func:`with_region` resolves it.  Without ``region`` the transform
        drops that key, the remaining keys go ambiguous, and it REFUSES the
        table -- loudly, which is the correct outcome, since 259 of 315
        seasonal triples vary by region.

        Diagnostics ride on ``.attrs['loader']``: per-file row counts, the
        crop / unit / condition match rates, and the keys dropped for
        variety disagreement.

    Notes
    -----
    The TREE table's ``condition`` is ``'unknown_condition'``, not NA.  A tree
    crop has nothing to shell and the file has no condition column at all; the
    perennial Module P likewise asks no condition question, so
    ``_harvest_block`` sentinels every perennial harvest row to
    ``unknown_condition``.  Writing NA here instead would normalise to the
    join's private NA sentinel and match only a NULL condition -- which no
    ``crop_production`` row has, by construction.  The table would match
    exactly zero perennial rows, silently but for the
    ``ShippedFactorWarning``.

    NOT PORTED, deliberately (#854 "What it must NOT do"): EPAR's
    interpolation ladder -- the shelled/unshelled ratio, the regional and
    national means, the tuber and cowpea borrows
    (``EPAR_UW_conversionfactors.do:399-432, 469-487``).  Those are IMPUTED
    values wearing a ``source`` tag.  Only the two raw IHS5 tables are
    ``reported``, and they are what this returns.  If we want the ladder it
    belongs in a transform, layered and counted like ``harvest_kg``'s.
    """
    from lsms_library.local_tools import get_dataframe

    cmap = _malawi_code_map('harmonize_crop')
    vmap = _malawi_code_map(_VARIETY_TABLE)
    umap = _malawi_code_map('harmonize_crop_unit')
    diag = {}
    pieces = []
    # The crop key this table is built on.  `crop_variety` needs no
    # de-duplication (the files are unique at that grain); `crop` does, and
    # `_collapse_varieties` is the stated rule for it.
    cropkey = 'crop_variety' if by_variety else 'crop'

    def _units(codes):
        """The file's string unit_code -> our `u` Preferred Label.

        Non-numeric codes ('31A', '8B') and numeric ones outside the harvest
        module's own 1-13 list ('14' PAIL MEDIUM, '98' HEAP) have no `u` and
        are dropped by the caller.  Folding '8A'/'8B'/'8C' onto code 8
        'Bunch' would be exactly the disagreeing collapse this loader refuses
        elsewhere: three sizes, three different weights, one label.
        """
        def _one(x):
            s = str(x).strip()
            return umap.get(int(s)) if s.isdigit() else None
        return codes.map(_one)

    if seasonal:
        raw = get_dataframe(_ihs5_cf_path(
            'ihs_seasonalcropconversion_factor_2020.dta'))
        code = raw['crop_code'].map(_IHS5_SEASONAL_CROPS)
        d = pd.DataFrame({
            'crop': code.map(lambda c: cmap.get(c) if pd.notna(c) else None),
            'crop_variety': code.map(
                lambda c: vmap.get(c) if pd.notna(c) else None),
            'u': _units(raw['unit_code']),
            'condition': raw['condition'].map(_IHS5_CONDITIONS),
            'region': raw['region'].map(_IHS5_REGIONS),
            'KgFactor': pd.to_numeric(raw['conversion'], errors='coerce'),
        })
        diag['seasonal'] = _match_rates(raw, d, 'crop_code', 'unit_code',
                                        'condition')
        d = d.dropna(subset=[cropkey, 'u', 'condition', 'region'])
        keys = [cropkey, 'u', 'condition', 'region']
        d = _collapse_varieties(d, keys, source='IHS5 seasonal')
        diag['seasonal']['keys_kept'] = int(len(d))
        diag['seasonal']['keys_dropped_ambiguous'] = d.attrs['dropped_ambiguous']
        d['Source'] = 'IHS5 seasonal'
        pieces.append(d)

    if tree:
        raw = get_dataframe(_ihs5_cf_path('ihs_treeconversion_factor_2020.dta'))
        code = raw['crop_code'].map(_IHS5_TREE_CROPS)
        d = pd.DataFrame({
            'crop': code.map(lambda c: cmap.get(c) if pd.notna(c) else None),
            'crop_variety': code.map(
                lambda c: vmap.get(c) if pd.notna(c) else None),
            'u': _units(raw['unit_code']),
            # See Notes: a real value, never NA -- it must meet the
            # `unknown_condition` every perennial harvest row carries.
            'condition': _CONDITION_UNKNOWN,
            'region': raw['region'].map(_IHS5_REGIONS),
            'KgFactor': pd.to_numeric(raw['conversion'], errors='coerce'),
        })
        diag['tree'] = _match_rates(raw, d, 'crop_code', 'unit_code', None)
        d = d.dropna(subset=[cropkey, 'u', 'region'])
        keys = [cropkey, 'u', 'condition', 'region']
        d = _collapse_varieties(d, keys, source='IHS5 tree')
        diag['tree']['keys_kept'] = int(len(d))
        diag['tree']['keys_dropped_ambiguous'] = d.attrs['dropped_ambiguous']
        d['Source'] = 'IHS5 tree'
        pieces.append(d)

    if not pieces:
        raise ValueError(
            "crop_conversion_factors() was asked for neither the seasonal nor "
            "the tree table (seasonal=False, tree=False); there is nothing to "
            "return.  Malawi ships exactly these two crop-side files.")

    out = pd.concat(pieces, ignore_index=True)

    # The two files are disjoint by construction -- a seasonal crop is never a
    # tree crop -- but "by construction" is what the duplicate refusal in
    # `_shipped_factor_lookup` exists to disbelieve.  Check it here, where the
    # message can name the file, rather than letting the transform raise about
    # a table the caller did not build.
    dup = out.duplicated([cropkey, 'u', 'condition', 'region'], keep=False)
    if dup.any():
        raise ValueError(
            "The IHS5 seasonal and tree conversion tables collide on "
            f"{int(dup.sum())} ({cropkey}, u, condition, region) key(s): "
            f"{out.loc[dup, [cropkey, 'u', 'condition', 'region']].head().to_dict('records')}. "
            "That is new -- the two files were disjoint on the shipped v04 "
            "release.  Resolve it here, in the loader, with a stated rule; do "
            "not let harvest_kg pick one.")

    if waves is not None:
        waves = [waves] if isinstance(waves, str) else list(waves)
        out = pd.concat([out.assign(t=w) for w in waves], ignore_index=True)
        idx = ['t', cropkey, 'u', 'condition', 'region']
    else:
        idx = [cropkey, 'u', 'condition', 'region']

    out = out.set_index(idx)[['KgFactor', 'Source']]
    out.attrs['loader'] = diag
    out.attrs['keyed_on'] = cropkey
    out.attrs['vintage'] = '2019-20 (IHS5 v04 release, catalog 3818)'
    return out


def _match_rates(raw, mapped, cropcol, unitcol, condcol):
    """Code -> label match rates for one shipped conversion file."""
    n = len(raw)
    out = {'rows': n,
           'crop_matched': int(mapped['crop'].notna().sum()),
           'variety_matched': int(mapped['crop_variety'].notna().sum()),
           'unit_matched': int(mapped['u'].notna().sum()),
           'region_matched': int(mapped['region'].notna().sum()),
           'crop_unmatched_labels': sorted(
               set(raw.loc[mapped['crop'].isna(), cropcol].astype(str))),
           'unit_unmatched_codes': sorted(
               set(raw.loc[mapped['u'].isna(), unitcol].astype(str)))}
    if condcol is not None:
        out['condition_matched'] = int(mapped['condition'].notna().sum())
        out['condition_unmatched_labels'] = sorted(
            set(raw.loc[mapped['condition'].isna(), condcol].astype(str)))
    return out


def with_region(crop_production, cluster_features=None):
    """Attach the lower-case ``region`` a shipped-factor join needs.

    ``crop_conversion_factors`` is region-keyed because it has to be: 259 of
    315 seasonal (crop, unit, condition) triples carry more than one distinct
    regional factor, so there is no honest way to collapse the axis in the
    loader.  ``crop_production`` carries the cluster ``v`` (the framework
    joins it from ``sample()``), and ``cluster_features`` carries ``Region``
    per ``(t, v)`` -- this joins the two and renames to the lower-case
    ``region`` that :data:`SHIPPED_FACTOR_JOIN_LEVELS` spells.

    The rename is not cosmetic.  ``_shipped_factor_lookup`` matches the key
    name EXACTLY and deliberately refuses to accept both spellings, because a
    silently-accepted ``Region`` would hide a mis-keyed join.

    Parameters
    ----------
    crop_production : pd.DataFrame
        ``Country('Malawi').crop_production()``.  Must carry ``v`` and ``t``.
    cluster_features : pd.DataFrame, optional
        ``Country('Malawi').cluster_features()``.  Loaded from
        ``Country('Malawi')`` when omitted -- which is why this lives here and
        not in ``transformations.py``, whose transforms never re-enter
        ``Country``.

    Returns
    -------
    pd.DataFrame
        *crop_production* with a ``region`` COLUMN added (never an index
        level: it is a property of the cluster, not part of the item grain).
        Rows whose cluster has no ``Region`` keep NA and simply match no
        shipped factor.
    """
    if cluster_features is None:
        import lsms_library as ll
        cluster_features = ll.Country('Malawi').cluster_features()

    region = (cluster_features.reset_index()[['t', 'v', 'Region']]
              .rename(columns={'Region': 'region'})
              .drop_duplicates(['t', 'v']))
    region['region'] = region['region'].astype('string')

    flat = crop_production.reset_index()
    if 'v' not in flat.columns:
        raise ValueError(
            "with_region needs the cluster level `v` on crop_production, and "
            f"this frame carries {list(crop_production.index.names)}.  `v` is "
            "joined from sample() by the framework at API time; pass the "
            "frame Country('Malawi').crop_production() returned, not a "
            "wave-level parquet.")
    merged = flat.merge(region, on=['t', 'v'], how='left')
    out = merged.set_index(list(crop_production.index.names))
    # attrs do NOT survive a merge whose sides disagree, and here the right
    # side has none at all -- see CLAUDE.md "Panel ID Transitive Chains and
    # the `attrs` Flag".  The population record and `id_converted` both ride
    # on attrs, so copy them across explicitly.
    out.attrs = dict(crop_production.attrs)
    return out


# --- non-FIES food security (GH #332) -----------------------------------
# Module H "Food Security" of the IHS3/IHS4/IHS5 household questionnaire and
# the IHPS 2013 carries two non-FIES batteries shared verbatim across all
# four buildable waves (the IHS2 2004-05 instrument is unrelated -- a 3-day
# food-consumption recall, no coping/months items -- so 2004-05 is ABSENT):
#
#   * H02 a-e: rCSI coping-strategy day counts (0-7 days in the past 7 days).
#     The 5 sub-items are in the SAME order in every wave (verified against
#     the IHS3 Household Questionnaire Module H, Page 35; the 2010-11 .dta
#     Stata labels are truncated to the question stem but the questionnaire
#     order is identical to the explicitly-labelled IHS4/IHS5/IHPS items):
#         hh_h02a = Rely on less preferred / less expensive foods
#         hh_h02b = Limit portion size at meal-times
#         hh_h02c = Reduce number of meals eaten in a day
#         hh_h02d = Restrict consumption by adults so small children can eat
#         hh_h02e = Borrow food / rely on help from a friend or relative
#   * H04 + H05: months of inadequate food provisioning in the last 12
#     months.  H04 is a Yes(1)/No(2) gate; H05 is a wide month-calendar
#     (one cell per month, 'X' marks a month the HH lacked enough food).

# Canonical rCSI Strategy names, indexed by the hh_h02 suffix order that is
# stable across every Malawi wave (a, b, c, d, e).
_MALAWI_COPING_STRATEGIES = {
    'a': 'LessPreferred',
    'b': 'LimitPortion',
    'c': 'ReduceMeals',
    'd': 'RestrictAdults',
    'e': 'BorrowFood',
}


def food_coping_for_wave(t, df, idcol, i_prefix=''):
    """Build canonical ``food_coping`` for one Malawi Module-H wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2010-11"``), used as the ``t`` index value.
    df : pd.DataFrame
        Household Module H rows, loaded with ``convert_categoricals=False``
        so the day counts stay integer-coded.  Must carry ``idcol`` plus
        ``hh_h02a`` .. ``hh_h02e``.
    idcol : str
        Household-id column (``case_id`` for the cross-sectional waves,
        ``y2_hhid`` for the 2013-14 IHPS panel).
    i_prefix : str, optional
        Prefix to prepend to ``format_id(idcol)`` so ``i`` matches the
        wave's ``household_roster`` index.  ``'cs-17-'`` for 2016-17 (its
        cross-sectional half is prefixed in the roster); empty otherwise.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, Strategy)`` with a single integer
        column ``Days`` (0-7, days in the past 7 the HH used the strategy).
        Recall period: last 7 days.
    """
    df = df.copy()
    df['i'] = i_prefix + df[idcol].apply(format_id)

    pieces = []
    for suffix, strategy in _MALAWI_COPING_STRATEGIES.items():
        col = f'hh_h02{suffix}'
        if col not in df.columns:
            continue
        days = pd.to_numeric(df[col], errors='coerce')
        # Day counts live on 0-7; anything outside (e.g. the lone 20 in the
        # 2019-20 cross-section) is a data-entry error -> NaN.
        days = days.where((days >= 0) & (days <= 7))
        piece = pd.DataFrame({'i': df['i'].values,
                              'Strategy': strategy,
                              'Days': days.values})
        pieces.append(piece)

    out = pd.concat(pieces, ignore_index=True)
    out['t'] = t
    out = out.dropna(subset=['Days'])
    out['Days'] = out['Days'].round().astype('Int64')
    # One row per (HH, strategy).  GH #637: audited cold in all four waves by
    # patching DataFrameGroupBy.first in-process and driving the wave scripts
    # with runpy -- rows in == groups out EXACTLY (61,355 / 19,994 / 62,232 /
    # 57,157), zero groups of more than one row, zero rows with a null key.
    # So this reduces nothing and cannot produce the skipna composite #637 is
    # about.  That equality is also what rules out two of the three traps:
    # `idcol` is one row per household in Module H, and `format_id` merges no
    # two distinct ids -- either failure would show up right here as a
    # duplicate (i, Strategy) group, and none exists.  The third trap needs a
    # different instrument: a WRONG-NAMESPACE key also yields 0 duplicates
    # (#637 trap 3), so `i` was checked PER WAVE against household_roster --
    # 100% overlap in all four waves.  Kept as a guard, not removed.
    out = out.groupby(['t', 'i', 'Strategy'], as_index=False).first()
    out = out.set_index(['t', 'i', 'Strategy'])
    return out


def _months_inadequate_columns(df):
    """Return the ordered list of wide month-calendar columns (hh_h05*).

    Handles both Module-H layouts: 2010-11 names its 25 month cells
    ``hh_h05a_01`` .. ``hh_h05b_15``; the later waves use single-letter
    suffixes ``hh_h05a`` .. ``hh_h05y``.
    """
    cols = [c for c in df.columns if c.lower().startswith('hh_h05')]
    # Exclude any "other specify" / cause companions defensively.
    cols = [c for c in cols if not c.lower().endswith('_os')]
    return sorted(cols)


def months_food_inadequate_for_wave(t, df, idcol, i_prefix=''):
    """Build canonical ``months_food_inadequate`` for one Malawi wave.

    Parameters
    ----------
    t, df, idcol, i_prefix
        As in :func:`food_coping_for_wave`.  ``df`` must carry the H04 gate
        (``hh_h04``: 1=Yes faced shortage, 2=No) and the wide H05 month
        calendar (cells marked ``'X'`` for months the HH lacked food).

    Returns
    -------
    pd.DataFrame indexed by ``(t, i)`` with columns ``MonthsInadequate``
        (Int64 0-12) and ``AnyInadequate`` (nullable bool).  Recall: last
        12 months.

    Notes
    -----
    The H05 calendar is **gated on H04==Yes**.  In IHS4 (2016-17) and IHS5
    (2019-20) every household that answered H04==No has ALL 25 calendar
    cells pre-filled with 'X' (a skip-pattern/template artifact -- verified:
    the count of 25-X households equals the count of H04==No households).
    Counting X marks unconditionally would therefore report 25 months for
    food-secure households.  Gating on H04==Yes yields a clean 0-12 count
    in every wave (the earlier IHS3/IHPS calendars are already blank for
    H04==No households, so the gate is a no-op there).
    """
    df = df.copy()
    df['i'] = i_prefix + df[idcol].apply(format_id)

    gate = pd.to_numeric(df['hh_h04'], errors='coerce')
    any_inadequate = pd.Series(pd.NA, index=df.index, dtype='boolean')
    any_inadequate = any_inadequate.where(gate != 1, True)
    any_inadequate = any_inadequate.where(gate != 2, False)

    month_cols = _months_inadequate_columns(df)
    marked = (df[month_cols].astype('string')
              .apply(lambda s: s.str.strip().str.upper() == 'X')
              .sum(axis=1))
    # Only H04==Yes households contribute a genuine month count; everyone
    # else (No, or unanswered) is zero months.
    months = marked.where(gate == 1, 0)
    # Plausibility clamp to the 12-month recall window.
    months = months.clip(upper=12).astype('Int64')

    out = pd.DataFrame({
        't': t,
        'i': df['i'].values,
        'MonthsInadequate': months.values,
        'AnyInadequate': any_inadequate.values,
    })
    # GH #637: same audit as food_coping_for_wave above.  Rows in == groups out
    # exactly in all four waves -- 12,271 / 4,000 / 12,447 / 11,434, which is
    # precisely each wave's Module H household count -- so `i` is unique here
    # and `.first()` is a no-op.  A `.first(skipna=False)` would change nothing
    # and is deliberately NOT used; the composite this site could in principle
    # build never arises, because there are no duplicate rows to build it from.
    # Trap 3 checked here too: `i` overlaps household_roster 100% PER WAVE, so
    # the absent duplicates are absent because the key is sound, not because it
    # is in the wrong namespace.
    out = out.groupby(['t', 'i'], as_index=False).first()
    out = out.set_index(['t', 'i'])
    return out


# --- plot_inputs (GAP 2) ------------------------------------------------
# Item-level (t, i, plot, input) feature -- one row per agricultural input
# applied to a plot.  Sources (the four IHS3+/IHPS waves):
#   * Module D (ag_mod_d) -- the plot-level input module.  Per plot it
#     records, in up to two slots, an INORGANIC FERTILIZER type + applied
#     quantity (ag_d39a/ag_d39d/ag_d39e slot 1; ag_d39f|ag_d39g type +
#     ag_d39i|ag_d39j applied-qty slot 2 -- the slot-2 column letters
#     shifted between the IHS3/IHPS2 layout and the IHS4/IHS5 layout),
#     an ORGANIC FERTILIZER used? flag (ag_d36), quantity/unit
#     (ag_d37a/ag_d37b), and up to two
#     PESTICIDE/HERBICIDE types + qty + unit (ag_d41a/b/c slot 1;
#     ag_d41d/e/f slot 2), gated by the any-agrochemical flag ag_d40.
#   * Module G (ag_mod_g) -- the seasonal plot-crop roster.  Per (plot,
#     crop) it records the SEED quantity planted + unit (ag_g04a/ag_g04b)
#     and, in IHS4/IHS5 only, an improved-seed flag (ag_g0f: 2=improved).
#
# The grain is (t, i, plot, input).  Fertilizer / pesticide rows have NO
# crop attached (the questionnaire records them at the plot, not the
# plot-crop, level); seed rows DO carry the crop (shared harmonize_food
# label axis) because Module G is a plot-crop roster.  `input` is mapped
# to the shared harmonize_input Preferred Label.  Reported item columns
# only: Quantity + native unit `u`, Purchased (bool) + Quantity_purchased
# for fertilizer/seed acquired through purchase (Module F ferts / Module H
# seeds, household-crop grain -- attached only when single-plot, like the
# crop_production sale), and Improved (bool) for seed rows.  Everything
# aggregate (seed_kg, nitrogen_kg, inorganic/organic/pesticide any-flags)
# is a transformations.py concern, NOT a stored column.

# Module D inorganic-fertilizer TYPE codes (ag_d39a / slot-2 type) ->
# harmonize_input codes 1-6 (identity: the source codes ARE the
# harmonize_input codes for fertilizer).
_MWI_FERT_TYPE_CODES = [1, 2, 3, 4, 5, 6]

# Module D agrochemical TYPE codes (ag_d41a / ag_d41d) -> harmonize_input
# codes 7-11 (identity: the source codes ARE the harmonize_input codes for
# pesticides; the source already numbers them 7..11 disjoint from fert 1-6).
_MWI_PEST_TYPE_CODES = [7, 8, 9, 10, 11]

# Synthetic harmonize_input codes for the two non-coded inputs.
_MWI_INPUT_ORGANIC = 20   # ag_d36 == Yes (organic fertilizer used on plot)
_MWI_INPUT_SEED = 30      # Module G seed planted (per plot-crop)

# Module D APPLIED-amount unit codes -> readable label.  The applied-amount
# unit value-label set (ag_d39e / ag_d39j) is the SAME bag-size coding as
# the acquired-amount unit (ag_d39c): 1=gram, 2=kilogram, 3..7 = bag sizes,
# 13=Other.  Codes 11/12 appear on the applied unit but are not in the
# acquired value-label set (free-text "tin"/"ox-cart"-style residuals);
# they map to NaN so we never fabricate a quantity basis.  We carry the
# REPORTED applied quantity with this declared unit -- the kg conversion
# (which the WB code performs, treating the applied amount as already-kg)
# is a transformation, NOT stored here.
_MWI_FERT_UNIT_LABELS = {
    1: 'Gram',
    2: 'Kilogram',
    3: '2 kg Bag',
    4: '3 kg Bag',
    5: '5 kg Bag',
    6: '10 kg Bag',
    7: '50 kg Bag',
    13: 'Other (Specify)',
}

# Module D ORGANIC applied-unit dictionary (ag_d37b), independently
# evidenced in all seven held source headers (2026-10-21; ledger section 3).
# This is neither the inorganic-fertilizer nor the food-unit codebook.
_MWI_ORGANIC_UNIT_LABELS = {
    2: 'Kilogramme',
    10: 'Bucket',
    11: 'Wheelbarrow',
    12: 'Ox-Cart',
    13: 'Other (Specify)',
}

# Module G SEED unit codes (ag_g04b) -> readable label.  Distinct bag-size
# coding from the fertilizer unit (note 5 = 3.7 kg bag here, vs 5 kg bag in
# the fertilizer set), so it gets its own map.
_MWI_SEED_UNIT_LABELS = {
    1: 'Gram',
    2: 'Kilogram',
    3: '2 kg Bag',
    4: '3 kg Bag',
    5: '3.7 kg Bag',
    6: '5 kg Bag',
    7: '10 kg Bag',
    8: '50 kg Bag',
    9: 'Other (Specify)',
}

# Module H / Module F PURCHASE unit codes (ag_h{n}6b / ag_f{n}6b) -> label.
# Same coding as the seed unit set for Module H; served as Unit_purchased beside
# the reported purchased quantity, and as Unit_received_as_gift (GH #1190).  On
# the `u` Preferred Label axis at BUILD time, because the API maps a column only
# when its name matches a table: `u` is served 'Kilogramme', and these two would
# otherwise keep the raw 'Kilogram' (the Tanzania precedent, GH #637).
_MWI_PURCH_UNIT_LABELS = {**_MWI_SEED_UNIT_LABELS, 2: 'Kilogramme'}


def _int_codes(series):
    """Coerce a raw column to a nullable-Int64 code Series, rounding any
    stray fractional values (a unit/type code is conceptually an integer;
    a fractional entry is a data-entry residual).  Plain ``.astype('Int64')``
    raises on non-equivalent floats (e.g. the 0.5 that turns up in some
    IHS5 pesticide unit columns), so round first."""
    s = pd.to_numeric(series, errors='coerce')
    return s.round().astype('Int64')


def _input_labels(code_series):
    """Map a numeric harmonize_input code Series -> Preferred Label
    (nullable string), via the harmonize_input categorical table.  NaN
    where the code is absent / has no Preferred Label."""
    cmap = _malawi_code_map('harmonize_input')
    codes = _int_codes(code_series)
    out = codes.map(cmap)
    return out.astype('string').where(out.notna(), pd.NA)


def _use_answer(df, gate):
    """The survey's own yes/no use answer as a nullable bool (1 -> True,
    2 -> False, anything else -> NA); all NA when ``gate`` is not held."""
    if gate is None or gate not in df.columns:
        return pd.Series(pd.NA, index=df.index, dtype='boolean')
    return _int_codes(df[gate]).map({1: True, 2: False}).astype('boolean')


def _fertilizer_block(df, *, hhid, plotkey, type1, qty1, unit1,
                      type2, qty2, unit2, t, gate=None):
    """Reshape Module D's two inorganic-fertilizer slots to canonical
    long rows -- one per (plot, fertilizer-type) applied.

    All keyword args are RAW column names in ``df`` (or None when a slot
    is absent for that wave).  ``df`` must already carry an ``hhid`` string
    column and a ``plotkey`` string column.  ``gate`` is ag_d38 ("Did you
    use any inorganic fertilizer on this [PLOT]?"), carried as ``Applied``
    exactly as answered (GH #1174); it does not filter rows.  Returns a long
    DataFrame with (i, plot, _input_code, Quantity, u, Applied) and the
    perennial/seed columns set to NA.  NO aggregation, NO kg conversion.
    """
    applied = _use_answer(df, gate)
    pieces = []
    for tcol, qcol, ucol in ((type1, qty1, unit1), (type2, qty2, unit2)):
        if tcol is None or tcol not in df.columns:
            continue
        code = _int_codes(df[tcol])
        keep = code.isin(_MWI_FERT_TYPE_CODES)
        q = (pd.to_numeric(df[qcol], errors='coerce').astype('Float64')
             if qcol and qcol in df.columns
             else pd.Series(pd.NA, index=df.index, dtype='Float64'))
        if ucol and ucol in df.columns:
            ucode = _int_codes(df[ucol])
            u = ucode.map(_MWI_FERT_UNIT_LABELS).astype('string')
            u = u.where(u.notna(), pd.NA)
        else:
            u = pd.Series(pd.NA, index=df.index, dtype='string')
        piece = pd.DataFrame({
            'i':           df['hhid'].astype('string').values,
            'plot_id':        df['plotkey'].astype('string').values,
            '_input_code': code.values,
            'crop':        pd.array([pd.NA] * len(df), dtype='string'),
            'Quantity':    q.values,
            'u':           u.values,
            'Improved':    pd.array([pd.NA] * len(df), dtype='boolean'),
            'Applied':     applied.values,
        })
        pieces.append(piece[keep.values])
    if not pieces:
        return pd.DataFrame(columns=['i', 'plot_id', '_input_code', 'crop',
                                     'Quantity', 'u', 'Improved', 'Applied'])
    return pd.concat(pieces, ignore_index=True)


def _organic_block(df, *, hhid, plotkey, flag, t,
                   qty='ag_d37a', unit='ag_d37b'):
    """Reported organic use, quantity and native unit from Module D.

    Only ag_d36 == 1/Yes supplies a row. Missing optional amount/unit
    fields remain supported; Applied preserves affirmative use even when
    the amount is missing. Unlisted recorded units retain their raw codes
    with a source qualifier to prevent unrelated food-unit alias decoding.
    """
    from lsms_library.transformations import U_UNKNOWN

    if flag is None or flag not in df.columns:
        return pd.DataFrame(columns=['i', 'plot_id', '_input_code', 'crop',
                                     'Quantity', 'u', 'Improved', 'Applied'])
    used = _int_codes(df[flag]) == 1
    q = (pd.to_numeric(df[qty], errors='coerce').astype('Float64')
         if qty and qty in df.columns
         else pd.Series(pd.NA, index=df.index, dtype='Float64'))
    if unit and unit in df.columns:
        codes = _int_codes(df[unit])
        u = codes.map(_MWI_ORGANIC_UNIT_LABELS).astype('string')
        raw = 'Organic unit code ' + codes.astype('string')
        u = u.fillna(raw).fillna(U_UNKNOWN)
    else:
        u = pd.Series(U_UNKNOWN, index=df.index, dtype='string')
    out = pd.DataFrame({
        'i':           df['hhid'].astype('string').values,
        'plot_id':        df['plotkey'].astype('string').values,
        '_input_code': _MWI_INPUT_ORGANIC,
        'crop':        pd.array([pd.NA] * len(df), dtype='string'),
        'Quantity':    q.values,
        'u':           u.values,
        'Improved':    pd.array([pd.NA] * len(df), dtype='boolean'),
        'Applied':     used.astype('boolean').values,
    })
    return out[used.values]


def _pesticide_block(df, *, hhid, plotkey, gate, slots, t):
    """Reshape Module D's agrochemical slots to canonical long rows -- one
    per (plot, pesticide-type).  ``slots`` is a list of (type, qty, unit)
    raw-column-name triples (qty/unit may be None).  ``gate`` is ag_d40
    (any agrochemical used? 1/2); rows are dropped where gate != Yes, so a
    kept row carries ``Applied`` True (GH #1174)."""
    applied = _use_answer(df, gate)
    if gate is not None and gate in df.columns:
        gated = _int_codes(df[gate]) == 1
    else:
        gated = pd.Series(True, index=df.index)
    pieces = []
    for tcol, qcol, ucol in slots:
        if tcol is None or tcol not in df.columns:
            continue
        code = _int_codes(df[tcol])
        keep = code.isin(_MWI_PEST_TYPE_CODES) & gated
        q = (pd.to_numeric(df[qcol], errors='coerce').astype('Float64')
             if qcol and qcol in df.columns
             else pd.Series(pd.NA, index=df.index, dtype='Float64'))
        if ucol and ucol in df.columns:
            ucode = _int_codes(df[ucol])
            # Pesticide unit value-label set: 1=gram, 2=kilogram, 8=liter,
            # 9=milliliter (ag_d41c).  Reuse the fert label map for the
            # mass codes; add the volume codes.
            umap = dict(_MWI_FERT_UNIT_LABELS)
            umap.update({8: 'Liter', 9: 'Milliliter'})
            u = ucode.map(umap).astype('string')
            u = u.where(u.notna(), pd.NA)
        else:
            u = pd.Series(pd.NA, index=df.index, dtype='string')
        piece = pd.DataFrame({
            'i':           df['hhid'].astype('string').values,
            'plot_id':        df['plotkey'].astype('string').values,
            '_input_code': code.values,
            'crop':        pd.array([pd.NA] * len(df), dtype='string'),
            'Quantity':    q.values,
            'u':           u.values,
            'Improved':    pd.array([pd.NA] * len(df), dtype='boolean'),
            'Applied':     applied.values,
        })
        pieces.append(piece[keep.values])
    if not pieces:
        return pd.DataFrame(columns=['i', 'plot_id', '_input_code', 'crop',
                                     'Quantity', 'u', 'Improved', 'Applied'])
    return pd.concat(pieces, ignore_index=True)


PLOT_UNKNOWN = 'unknown_plot'
NOT_CROP_SPECIFIC = '(not crop-specific)'


def _plot_ids(series):
    """Plot keys as served: a key missing in the source -> ``PLOT_UNKNOWN``."""
    s = series.astype('string')
    return s.where(s.notna(), PLOT_UNKNOWN)


def _is_unknown_plot(series):
    """Boolean numpy mask of ``PLOT_UNKNOWN`` rows (NA-safe)."""
    return series.astype('string').eq(PLOT_UNKNOWN).fillna(False).to_numpy(dtype=bool)


def _seed_crop_identity(series):
    """Seed-only crop labels and lossless native join tokens (ledger GH1298).

    Unlike format_id/_int_codes, a recorded fractional answer is neither
    truncated nor rounded. Only known integral codes are harmonized; every
    other recorded identity passes through, distinct from a missing crop.
    """
    def token(value):
        if pd.isna(value):
            return pd.NA
        text = str(value).strip()
        if not text:
            return pd.NA
        try:
            number = Decimal(text)
        except InvalidOperation:
            return text
        if not number.is_finite():
            return text
        if number == 0:
            return '0'
        rendered = format(number, 'f')
        return rendered.rstrip('0').rstrip('.') if '.' in rendered else rendered

    native = series.map(token).astype('string')
    cmap = {str(k): v for k, v in _malawi_code_map('harmonize_crop').items()}
    label = native.map(cmap).astype('string').fillna(native).fillna('unknown_crop')
    return label, native


def _crop_2024_seed_labels(label, native):
    """Share the modern crop display names without changing native seed join keys."""
    modern = native.map({str(code): name for code, name in _CROPS_2024.items()})
    return modern.astype('string').fillna(label)


def _seed_source_reference(data_path, *, script_path=None):
    """Bind release identity to the same literal source the driver reads.

    Sidecar only: source_fingerprint's raw-byte fallback is not permitted for
    constructed seed identity. The logical namespace is stable across jobs.
    """
    from pathlib import Path
    from lsms_library.paths import countries_root
    from lsms_library.local_tools import cached_file_hash

    path = Path(data_path)
    if not path.is_absolute():
        if script_path is None:
            raise ValueError('Malawi relative seed source requires its driver path')
        path = Path(script_path).resolve().parent / path
    path = path.resolve()
    try:
        relative = path.relative_to(countries_root().resolve()).as_posix()
    except ValueError as exc:
        raise ValueError('Malawi seed source is outside countries_root') from exc
    # Same declared-sidecar hash as source_fingerprint, without its raw-byte
    # fallback if the sidecar is absent/unreadable (including a raced removal).
    sidecar_hash = cached_file_hash(path.with_name(path.name + '.dvc'))
    if sidecar_hash is None:
        raise ValueError('Malawi seed source requires its declared sidecar')
    reference = f'dvc:{path.name}:{sidecar_hash}'
    return relative + '@' + reference


def _seed_block(df, *, hhid, plotkey, cropcode, qty, unit, improved=None,
                t=None, source_ref=None, source_half=None, row_positions=None,
                crop_text=None):
    """Reshape Module G's seed-planted columns to canonical long rows --
    one per source seed row (including missing crop).  ``cropcode`` is the harmonize_crop code
    column (mapped to the shared crop/food label).  ``crop_text`` is as in
    ``_harvest_block``: the same Module G line carries one crop label in both
    tables (GH #1228).  Returns (i, plot, _input_code=SEED, crop, Quantity, u,
    Improved)."""
    crop_label, _crop_code = _seed_crop_identity(df[cropcode])
    crop_label, crop_named = _crop_text_labels(crop_label, df, cropcode, crop_text,
                                               t=t, hhid=hhid)
    q = (pd.to_numeric(df[qty], errors='coerce').astype('Float64')
         if qty and qty in df.columns
         else pd.Series(pd.NA, index=df.index, dtype='Float64'))
    if unit and unit in df.columns:
        ucode = _int_codes(df[unit])
        u = ucode.map(_MWI_SEED_UNIT_LABELS).astype('string')
        u = u.where(u.notna(), pd.NA)
    else:
        u = pd.Series(pd.NA, index=df.index, dtype='string')
    if improved is not None and improved in df.columns:
        icode = _int_codes(df[improved])
        # ag_g0f: 2 = improved/hybrid, 1 = local/unimproved (WB recode).
        imp = (icode == 2).astype('boolean')
        imp = imp.where(icode.notna(), pd.NA)
    else:
        imp = pd.Series(pd.NA, index=df.index, dtype='boolean')
    out = pd.DataFrame({
        'i':           df['hhid'].astype('string').values,
        'plot_id':        _plot_ids(df['plotkey']).values,
        '_input_code': _MWI_INPUT_SEED,
        'crop':        crop_label.values,
        _CROP_TEXT_WITNESS: crop_named,
        'Quantity':    q.values,
        'u':           u.values,
        'Improved':    imp.values,
    })
    if source_ref is not None:
        if not isinstance(source_ref, str) or not source_ref.strip():
            raise ValueError('Seed source reference must be nonempty')
        # Identity precedes public payload/crop eligibility (ledger GH1298 §4).
        if not source_half or row_positions is None:
            raise ValueError('Seed source observations require half and original positions')
        positions = pd.Series(row_positions, dtype='Int64').reset_index(drop=True)
        if (len(positions) != len(df) or positions.isna().any()
                or positions.lt(0).any() or positions.duplicated().any()
                or any(isinstance(v, (bool, np.bool_)) for v in row_positions)):
            raise ValueError('Seed observations require unique original row positions')
        out['input_obs'] = ('row:' + source_ref + ':' + positions.astype('string')).array
        out['_crop_code'] = _crop_code.array
        out['_source_half'] = source_half
    # GH1119: missing crop is epistemic; recorded unmapped identities pass
    # through. This preserves all G observations, including all-NA payloads.
    return out


def _agree_purchase_units(rows, key):
    """Reduce purchase components to one row per ``key``, summing only like units.

    ``rows`` holds ``key`` + ``Quantity_purchased`` + ``Unit_purchased`` (no blank
    unit: a recorded amount with no unit code arrives as ``Unknown``).  Where every
    component is in one unit, the quantities add and the unit is served.  Where two
    components disagree the sum would mean nothing, so the group is REFUSED (GH
    #1190): ``Quantity_purchased`` and ``Unit_purchased`` are NA and ``Purchased``
    stays True, because the household did buy.  No component is chosen over
    another; the amounts stay in Module H.

    A recorded 0 adds nothing, so its unit cannot disagree (2019-20 Panel: 2
    Kilogram + 0 with no unit is 2 Kilogram).  A row whose quantity is already NA
    was refused below and keeps the whole group refused.  ``attrs['mixed_unit_groups']``
    counts the refusals.  Vectorised, as ``_sum_reported`` is, because pandas deep-copies
    ``attrs`` once per group for a Python callable.
    """
    from lsms_library.transformations import U_UNKNOWN

    q = rows['Quantity_purchased']
    speaks = rows.loc[q.notna() & q.ne(0), key + ['Unit_purchased']].drop_duplicates()
    refused = pd.concat([speaks.loc[speaks.duplicated(key, keep=False), key],
                         rows.loc[q.isna(), key]]).drop_duplicates()
    # The unit that speaks for a group: a nonzero component, else a named zero.
    # to_numpy: a group refused below has an NA unit, and np.select refuses an NA.
    rank = np.select([(q.notna() & q.ne(0)).to_numpy(dtype=bool),
                      rows['Unit_purchased'].ne(U_UNKNOWN).fillna(False).to_numpy(dtype=bool)],
                     [0, 1], 2)
    unit = (rows.assign(_rank=rank).sort_values('_rank', kind='stable')
            .groupby(key, as_index=False)['Unit_purchased'].first())
    out = rows.groupby(key, as_index=False)['Quantity_purchased'].sum(min_count=1)
    out = out.merge(unit, on=key, validate='one_to_one')
    out = out.merge(refused.assign(_refused=True), on=key, how='left',
                    validate='one_to_one')
    no = out['_refused'].fillna(False).astype(bool).to_numpy()
    out['Quantity_purchased'] = out['Quantity_purchased'].astype('Float64').mask(no)
    out['Unit_purchased'] = out['Unit_purchased'].astype('string').mask(no)
    out['Purchased'] = pd.array([True] * len(out), dtype='boolean')
    out = out.drop(columns='_refused')
    out.attrs['mixed_unit_groups'] = int(no.sum())
    return out


def _seed_purchase_block(df, *, hhid, cropcode, qty_cols, unit_cols,
                         value_cols, source_half=None):
    """Reshape Module H purchased-seed columns to household-crop purchases.

    ``qty_cols`` / ``unit_cols`` / ``value_cols`` are lists of the per-source raw
    column names (Panel and the earlier waves: two purchase sources, ag_h16*,
    ag_h26*; Cross_Sectional: ag_h07*).  A purchased amount is counted only where
    the corresponding value column is non-zero (WB rule).  The unit travels with
    its quantity, on the seed dictionary (GH #1190): it is the purchase's own unit,
    not ``u``, which describes the amount planted (Module G), and no conversion
    between the two is implied.  A recorded amount with no unit code is ``Unknown``.

    Returns (i, _crop_code, Quantity_purchased, Unit_purchased, Purchased) --
    household-crop grain, no plot -- one row per household-crop with a value-backed
    purchase.  Components in unlike units are not summed: see
    ``_agree_purchase_units``, which also says what such a group serves.
    """
    from lsms_library.transformations import U_UNKNOWN

    if source_half is None:
        crop_label, crop_code_int = _crop_codes(df[cropcode], perennial=False)
    else:
        crop_label, crop_code_int = _seed_crop_identity(df[cropcode])
    components = []
    for qcol, ucol, vcol in zip(qty_cols, unit_cols, value_cols):
        if qcol not in df.columns:
            continue
        q = pd.to_numeric(df[qcol], errors='coerce').astype('Float64')
        if vcol and vcol in df.columns:
            v = pd.to_numeric(df[vcol], errors='coerce').astype('Float64')
            q = q.where(v.notna() & (v != 0), pd.NA)
        if ucol in df.columns:
            codes = _int_codes(df[ucol])
            unit = codes.map(_MWI_PURCH_UNIT_LABELS).astype('string')
            unit = unit.fillna('Seed unit code ' + codes.astype('string'))
        else:
            unit = pd.Series(pd.NA, index=df.index, dtype='string')
        components.append(pd.DataFrame({
            'i': df['hhid'].astype('string').values,
            '_crop_code': crop_code_int.values,
            'Quantity_purchased': q.values,
            'Unit_purchased': unit.fillna(U_UNKNOWN).values,
        }))
    key = ['i', '_crop_code']
    columns = key + ['Quantity_purchased', 'Unit_purchased']
    rows = (pd.concat(components, ignore_index=True) if components
            else pd.DataFrame(columns=columns))
    # A household that did not buy seed of that crop gets no row, never a 0.
    rows = rows[rows['_crop_code'].notna() & rows['Quantity_purchased'].notna()]
    grp = _agree_purchase_units(rows, key)
    if source_half is not None:
        grp['_source_half'] = source_half
    return grp


def _seed_gift_block(df, *, hhid, cropcode, source_half,
                     qty='ag_h38a', unit='ag_h38b', flag='ag_h37'):
    """Module H seed RECEIVED FOR FREE (H37/H38) at household-crop grain.

    Every held Module H file asks it with the same names in both halves
    of every wave: ``ag_h38a`` "How much of [SEED] did you receive in
    total for free during [RS]?" (QUANTITY) and ``ag_h38b`` (UNIT), on the
    seed unit dictionary (1 gram ... 8 50 kg bag, 9 OTHER (SPECIFY)).  A
    free receipt is not a purchase, so it is served in its own pair of
    columns, never added to ``Quantity_purchased`` (GH #1190).

    The unit travels with its quantity: a (household, crop) whose free
    receipts carry two different unit codes (2010-11 and 2013-14 repeat a
    crop in Module H) is not summed across units and is not attached; the
    count is in ``attrs['mixed_unit_groups']``.  A recorded quantity with
    no unit code is ``Unknown``.  ``flag`` is ag_h37 ("Did you receive any
    of the [SEED] for free during the [RS]?"), carried as answered in
    ``Received_as_gift`` beside the quantity it gates -- True / False / NA,
    so a quantity recorded under a No or a blank stays visible; NA where a
    household-crop's rows disagree.  Rows with no free quantity are not
    returned (a bare No is not attached).  Returns (i, _crop_code,
    _source_half, Quantity_received_as_gift, Unit_received_as_gift,
    Received_as_gift).
    """
    from lsms_library.transformations import U_UNKNOWN

    cols = ['i', '_crop_code', '_source_half', 'Quantity_received_as_gift',
            'Unit_received_as_gift', 'Received_as_gift']
    if qty not in df.columns:
        return pd.DataFrame(columns=cols)
    _, crop_code = _seed_crop_identity(df[cropcode])
    q = pd.to_numeric(df[qty], errors='coerce').astype('Float64')
    if unit in df.columns:
        codes = _int_codes(df[unit])
        u = codes.map(_MWI_PURCH_UNIT_LABELS).astype('string')
        u = u.fillna('Seed unit code ' + codes.astype('string'))
    else:
        u = pd.Series(pd.NA, index=df.index, dtype='string')
    out = pd.DataFrame({
        'i': df['hhid'].astype('string').values,
        '_crop_code': crop_code.values,
        'Quantity_received_as_gift': q.values,
        'Unit_received_as_gift': u.fillna(U_UNKNOWN).values,
        'Received_as_gift': _use_answer(df, flag).values,
    })
    out = out[out['_crop_code'].notna() & out['Quantity_received_as_gift'].notna()]
    key = ['i', '_crop_code']
    nunits = out.groupby(key)['Unit_received_as_gift'].transform('nunique')
    mixed = int(out.loc[nunits.gt(1), key].drop_duplicates().shape[0])
    out = out[nunits.eq(1)]
    grouped = out.groupby(key, as_index=False)
    grp = grouped.agg(
        Quantity_received_as_gift=('Quantity_received_as_gift', 'sum'),
        Unit_received_as_gift=('Unit_received_as_gift', 'first'),
        Received_as_gift=('Received_as_gift', 'first'))
    agree = grouped['Received_as_gift'].nunique(dropna=False)['Received_as_gift'].eq(1)
    grp['Received_as_gift'] = grp['Received_as_gift'].astype('boolean').where(
        agree.to_numpy(), pd.NA)
    grp['_source_half'] = source_half
    grp.attrs['mixed_unit_groups'] = mixed
    return grp[cols]


#: Registry key of the deletion below (``_/derivations.yml``, GH #1174).
SEED_LINE_NO_PAYLOAD = 'Malawi::plot_inputs::seed-line-no-payload'

_H_SLOTS_PANEL = dict(q=['ag_h16a', 'ag_h26a'], u=['ag_h16b', 'ag_h26b'], v=['ag_h19', 'ag_h29'])
_H_SLOTS_XS = dict(q=['ag_h07a'], u=['ag_h07b'], v=['ag_h10'])
_H_2024_FIELDS = ('crop_code', 'ag_h07a', 'ag_h07b', 'ag_h10',
                  'ag_h37', 'ag_h38a', 'ag_h38b')

#: Modules G and H as the four plot_inputs wave scripts read them; those scripts
#: stay the build's source of truth, and a test checks every name here is in them.
_SEED_LINE_SOURCES = {
    '2010-11': [dict(half='Full_Sample', g='Data/Full_Sample/Agriculture/ag_mod_g.dta',
                     h='Data/Full_Sample/Agriculture/ag_mod_h.dta', hhid='case_id', prefix='',
                     gplot='ag_g0b', gcrop='ag_g0d', hcrop='ag_h0b', improved=None,
                     crop_text='ag_g0d_os',
                     q=['ag_h07a', 'ag_h16a', 'ag_h26a'], u=['ag_h07b', 'ag_h16b', 'ag_h26b'],
                     v=['ag_h10', 'ag_h19', 'ag_h29'])],
    '2013-14': [dict(half='single', g='Data/AG_MOD_G_13.dta', h='Data/AG_MOD_H_13.dta',
                     hhid='y2_hhid', prefix='', gplot='ag_g00', gcrop='ag_g0b', hcrop='ag_h0c',
                     improved=None, **_H_SLOTS_PANEL)],
    '2016-17': [dict(half='Cross_Sectional', g='Data/Cross_Sectional/ag_mod_g.dta',
                     h='Data/Cross_Sectional/ag_mod_h.dta', hhid='case_id', prefix='cs-17-',
                     gplot=None, gcrop='crop_code', hcrop='crop_code', improved='ag_g0f',
                     **_H_SLOTS_XS),
                dict(half='Panel', g='Data/Panel/ag_mod_g_16.dta', h='Data/Panel/ag_mod_h_16.dta',
                     hhid='y3_hhid', prefix='', gplot=None, gcrop='crop_code', hcrop='crop_code',
                     improved='ag_g0f', **_H_SLOTS_PANEL)],
    '2019-20': [dict(half='Cross_Sectional', g='Data/Cross_Sectional/ag_mod_g.dta',
                     h='Data/Cross_Sectional/ag_mod_h.dta', hhid='case_id', prefix='cs-19-',
                     gplot=None, gcrop='crop_code', hcrop='crop_code', improved='ag_g0f',
                     **_H_SLOTS_XS),
                dict(half='Panel', g='Data/Panel/ag_mod_g_19.dta', h='Data/Panel/ag_mod_h_19.dta',
                     hhid='y4_hhid', prefix='', gplot=None, gcrop='crop_code', hcrop='crop_code',
                     improved='ag_g0f', **_H_SLOTS_PANEL)],
}


SEED_ACQUISITION_ROLE = 'reported_H_component'

#: GH #1712 (ruling @ligon 2026-11-13, "Drop the six"): native Module H columns that are
#: empty on every row of the one source that carries them, measured raw (pyreadstat),
#: through get_dataframe and on the carried rows (CONTENTS.org, 2026-11-13).  2010-11
#: Full_Sample H: ag_h17_os (21 rows answer ag_h17 = 5 Other (Specify), none with text,
#: here or in the unread Panel/Agriculture file), ag_h26b_os, ag_h27_os, ag_h36b_os (no
#: row routes to them); 2019-20 Panel H: ag_h26_1b, ag_h36_1b (a second payer, never
#: recorded).  Dropped only while still empty: a release that fills one serves it.
_H_EMPTY_IN_RELEASE = frozenset({'ag_h17_os', 'ag_h26b_os', 'ag_h27_os', 'ag_h36b_os',
                                 'ag_h26_1b', 'ag_h36_1b'})


#: GH #2031 (ii), ruling 2026-12-21 ("type at the source"): native Module H answers
#: recorded as TEXT in 2010-11 and 2013-14 (codes such as 'N03', and blank text) and as
#: NUMBERS in 2016-17 and 2019-20.  One column then held strings and floats, which a
#: fresh build served as an object column and a cached read as text, because
#: local_tools.to_parquet writes a mixed object column as text (30,237 cells, 15,210 of
#: them in ag_h06a; CONTENTS.org, "Cache caveat").  They are served as text in every
#: wave, in exactly the form the cache already served: a number as its str() ('3.0'),
#: blank text as itself, a missing cell as <NA>.  Every other native H column holds one
#: type in every wave and is untouched.
_H_TEXT_ACROSS_WAVES = frozenset({'ag_h06a', 'ag_h06b', 'ag_h14a', 'ag_h14b', 'ag_h15',
                                  'ag_h23', 'ag_h25', 'ag_h39a', 'ag_h39b'})


def _as_recorded_text(series):
    """The text form local_tools.to_parquet gives a mixed object column, applied before
    the write so a fresh build serves what a cached read serves (GH #2031)."""
    s = pd.Series(series)
    return s.astype(str).astype('string[pyarrow]').mask(s.isna())


def _blank(series):
    """True where a raw cell holds no answer: missing, or a blank string."""
    s = pd.Series(series)
    return s.isna() | s.astype('string').str.strip().eq('').fillna(False)


def _seed_acquisition_block(df, *, t, source_ref, source_half, row_positions):
    """Literal quantity-bearing H components, without a plot/application claim.

    Reuse the historical bindings and the closed 2024-25 H07/H38 binding
    (ledgers 1190-selected-farm-carrier and 1275-malawi-plot-inputs, §§2–5).
    A first/second purchase is a row where it records a quantity or a payment, and a
    payment of 0 is 0 (rulings 2026-12-24, #2395; 2026-11-10 asked for one above 0);
    gift and third quantities retain contradictory/missing flags. No reduction.
    Raw H scalars stay under their native names, including source answers whose
    semantic binding is unresolved. H36_1 payers and transport are never values.
    """
    from lsms_library.paths import countries_root
    from lsms_library.transformations import U_UNKNOWN

    modern = t == '2024-25'
    if modern:
        modern_paths = {
            'Cross_Sectional': 'Data/Cross_Sectional/ag_mod_h.dta',
            'Panel': 'Data/Panel/ag_mod_h_24.dta',
        }
        bindings = ([dict(h=modern_paths[source_half], hcrop='crop_code', **_H_SLOTS_XS)]
                    if source_half in modern_paths else [])
    else:
        bindings = [s for s in _SEED_LINE_SOURCES.get(t, []) if s['half'] == source_half]
    if len(bindings) != 1:
        raise ValueError('Malawi H component requires a declared wave/source half')
    binding = bindings[0]
    path = f'Malawi/{t}/{binding["h"]}'
    # Fail malformed, wrong-source and changed-release references explicitly.
    if source_ref != _seed_source_reference(countries_root() / path):
        raise ValueError('Malawi H component source/sidecar reference disagrees')
    positions = list(row_positions)
    if any(isinstance(v, (bool, np.bool_)) for v in positions):
        raise ValueError('Malawi H components require unique original row positions')
    positions = pd.Series(positions, dtype='Int64')
    if (len(positions) != len(df) or positions.isna().any()
            or positions.lt(0).any() or positions.duplicated().any()):
        raise ValueError('Malawi H components require unique original row positions')
    if not df.columns.is_unique:
        raise ValueError('Malawi H component has duplicate native fields')
    raw = df.reset_index(drop=True)
    crop, native = _seed_crop_identity(raw[binding['hcrop']])
    if modern:
        crop = _crop_2024_seed_labels(crop, native)
    ident = raw['hhid'].astype('string')
    if ident.isna().any() or ident.str.strip().eq('').any():
        raise ValueError('Malawi H component lacks household identity')
    slots = [(q, u, v, None, None,
              'purchase:second' if q == 'ag_h26a' else 'purchase:first')
             for q, u, v in zip(binding['q'], binding['u'], binding['v'])]
    # The later XS releases do not declare this block. Do not invent one.
    if not modern and source_half != 'Cross_Sectional':
        source = 'ag_h35__0' if source_half == 'Panel' else 'ag_h35'
        slots.append(('ag_h36a', 'ag_h36b', None, 'ag_h34', source, 'purchase:third'))
    slots.append(('ag_h38a', 'ag_h38b', None, 'ag_h37', None, 'gift'))
    pieces = []
    empty = {name for name in _H_EMPTY_IN_RELEASE if name in raw and _blank(raw[name]).all()}
    for order, (qcol, ucol, vcol, flag, source, kind) in enumerate(slots):
        if qcol not in raw:
            continue
        quantity = pd.to_numeric(raw[qcol], errors='coerce').astype('Float64')
        value = (pd.to_numeric(raw[vcol], errors='coerce').astype('Float64')
                 if vcol in raw else pd.Series(pd.NA, index=raw.index, dtype='Float64'))
        # Two 2010-11 payments name no crop: they are served as unknown_crop.
        keep = quantity.notna() | value.notna()
        if vcol is None:
            keep &= native.notna()
        codes = (_int_codes(raw[ucol]) if ucol in raw
                 else pd.Series(pd.NA, index=raw.index, dtype='Int64'))
        unit = codes.map(_MWI_PURCH_UNIT_LABELS).astype('string')
        unit = unit.fillna('Seed unit code ' + codes.astype('string')).fillna(U_UNKNOWN)
        unit = unit.where(quantity.notna())
        status = ('held_v01_field_binding' if modern
                  else 'existing_field_binding;raw_source_answers_uninterpreted')
        if t == '2013-14':
            status += ';own_paired_question_labels_truncated'
        if t == '2016-17' and qcol == 'ag_h38a':
            status += ';own_quantity_label_says_OTHER_UNIT'
        if t == '2016-17' and qcol == 'ag_h07a':
            status += ';own_quantity_label_says_U_Other_Specify'
        if t == '2019-20' and qcol == 'ag_h36a':
            status += ';own_quantity_question_label_truncated'
        piece = pd.DataFrame({
            't': t, 'i': ident, 'plot_id': 'Farm-level', 'input': 'Seed',
            'crop': crop, 'u': U_UNKNOWN,
            'input_obs': 'row:' + source_ref + ':' + positions.astype('string') + '/field:' + qcol,
            'Carrier_role': SEED_ACQUISITION_ROLE,
            'Acquisition_quantity': quantity, 'Acquisition_unit': unit,
            'Acquisition_value': value, 'Value_purchased': value, 'Acquisition_kind': kind,
            'Acquisition_flag': _use_answer(raw, flag),
            'Acquisition_source': raw[source].astype('string') if source in raw else pd.NA,
            'Source_path': path, 'Source_sidecar_sha256': source_ref.rsplit(':', 1)[1],
            'Source_half': source_half, 'Source_row': positions,
            'Component_field': qcol, 'Quantity_field': qcol, 'Unit_field': ucol,
            'Value_field': vcol, 'Flag_field': flag, 'Source_answer_field': source,
            'Native_crop': native, 'Binding_status': status, '_component_order': order,
        })
        # Preserve literal own answers, blanks/nulls and native scalar values.
        # No cross-wave source-name inference: only H35's closed binding above
        # supplies Acquisition_source; other source/payer/text answers remain raw.
        for name in raw:
            if modern:
                admit = name in _H_2024_FIELDS
            else:
                admit = (name.startswith('ag_h') or name == binding['hcrop']) and name not in empty
            if admit:
                piece[name] = (_as_recorded_text(raw[name]) if name in _H_TEXT_ACROSS_WAVES
                               else raw[name])
        pieces.append(piece.loc[keep])
    keys = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
    if not pieces:
        return pd.DataFrame(columns=keys).set_index(keys)
    out = pd.concat(pieces, ignore_index=True)
    out = out.sort_values(['Source_row', '_component_order'], kind='stable')
    out = out.drop(columns='_component_order')
    strings = keys + ['Carrier_role', 'Acquisition_unit', 'Acquisition_kind', 'Acquisition_source',
                     'Source_path', 'Source_sidecar_sha256', 'Source_half',
                     'Component_field', 'Quantity_field', 'Unit_field', 'Value_field',
                     'Flag_field', 'Source_answer_field', 'Native_crop', 'Binding_status']
    out[strings] = out[strings].astype('string')
    out = out.set_index(keys)
    if not out.index.is_unique or out.index.get_level_values('input_obs').hasnans:
        raise ValueError('Malawi H component has missing/colliding source keys')
    return out


def _append_seed_acquisitions(legacy, components):
    """Append after unchanged G/D assembly; old columns/attrs stay exact."""
    additions = [p for p in components if len(p)]
    if not additions:
        return legacy
    extra = pd.concat(additions)
    if (not extra.index.is_unique
            or extra.index.get_level_values('input_obs').duplicated().any()
            or extra.index.isin(legacy.index).any()
            or extra.index.get_level_values('input_obs').isin(
                legacy.index.get_level_values('input_obs')).any()):
        raise ValueError('Malawi H component has colliding source keys')
    if set(extra.columns) & set(legacy.columns):
        raise ValueError('Malawi H component overwrites legacy payload')
    # Pandas 3 distinguishes str (NaN) from string (pd.NA). New keys must use
    # the existing axis dtypes so concat cannot change old observation axes.
    extra.index = extra.index.set_levels([
        level.astype(legacy.index.levels[n].dtype)
        for n, level in enumerate(extra.index.levels)])
    # Build typed missing application/attached fields BEFORE concat. This also
    # prevents provenance from resurrecting any old all-payload-NA G observation.
    for name in legacy:
        extra[name] = legacy[name].iloc[:0].reindex(extra.index)
    out = pd.concat([legacy, extra])
    out.attrs = dict(legacy.attrs)
    return out


#: ``Carrier_role`` of a purchase of fertilizer, manure or chemicals without a coupon
#: (Module F, #2395).
INPUT_PURCHASE_ROLE = 'reported_F_purchase'

#: ``Carrier_role`` of a purchase with a coupon (Module E; in 2024-25 through the
#: Affordable Inputs Programme).  Its payment is a SUBSIDISED price, not a market price:
#: leave this role out before valuing inputs (ruling 2026-12-24, #2395).
COUPON_PURCHASE_ROLE = 'reported_E_coupon_purchase'

#: ``Binding_status`` of a purchase recorded after "No, did not buy" (#2006's rule).
PURCHASE_AFTER_NO = 'recorded_after_No_to_purchase'

#: Module F's purchase sources: quantity, unit, value.  F07/F10 is the cross-section's
#: one source; F16, F26 and F36 are the panel's three, and the third has no value question.
_F_SLOTS = (('ag_f07a', 'ag_f07b', 'ag_f10'), ('ag_f16a', 'ag_f16b', 'ag_f19'),
            ('ag_f26a', 'ag_f26b', 'ag_f29'), ('ag_f36a', 'ag_f36b', None))
_F_2024_FIELDS = ('ag_f0c', 'ag_f04', 'ag_f07a', 'ag_f07b', 'ag_f10')

#: Module E's.  E15 is what was paid to redeem the coupon; bribes (E15_1), transport and
#: the price of the coupon itself are other questions.  In 2024-25 the release prints the
#: bribes question as E15's label; its questionnaire does not.
_E_SLOTS = (('ag_e08a', 'ag_e08b', 'ag_e15'),)
_E_2024_FIELDS = ('input_id', 'ag_e08a', 'ag_e08b', 'ag_e15')

#: Units of Modules E and F, in the spellings ``u`` is served in.
_MWI_F_UNIT_LABELS = {**_MWI_FERT_UNIT_LABELS, **_MWI_ORGANIC_UNIT_LABELS,
                      8: 'Liter', 9: 'Milliliter'}

#: Module E seed codes, each with a harmonize_crop code of its crop.  Its other codes are
#: harmonize_input's, but NOT 20: rice seed here, manure there.
_E_SEED_CROPS = {12: 2, 13: 37, 15: 3, 16: 34, 17: 16, 18: 35, 19: 36, 20: 26, 22: 32}

#: The input codes on each wave's own Module E list.  2013-14 has 19 lines with another
#: number, 16 of them the coupon's type (10, 11), which is a chemical in 2010-11.
_E_LISTED = {'2010-11': tuple(range(1, 14)), '2024-25': (1, 4, 12, 15, 20, 22),
             **dict.fromkeys(('2013-14', '2016-17', '2019-20'), (1, 4, 6, 12, 15, 16, 17, 18, 19))}

#: 2010-11 has no code for legume seed: 187 lines are 14, "Other chemical (specify)", with
#: one of these texts.
_E_SEED_TEXTS = {'SOY BEANS SEED': 35, 'GROUNDNUTS SEED': 16, 'BEANS SEED': 34,
                 'PIGEON PEAS SEED': 36}

COUPON_SEED_FROM_TEXT = 'Malawi::plot_inputs::coupon-seed-from-text'
PURCHASE_LINE_NO_INPUT = 'Malawi::plot_inputs::purchase-line-no-input'


def derive_coupon_seed_from_text(df):
    """harmonize_crop code of a 2010-11 coupon line (E07 = 14) whose text names a seed."""
    if 'ag_e07_os' not in df:
        return pd.Series(pd.NA, index=df.index, dtype='Int64')
    text = df['ag_e07_os'].astype('string').str.strip().str.upper()
    return text.map(_E_SEED_TEXTS).astype('Int64').where(_int_codes(df['ag_e07']).eq(14))


def _purchased_input(raw, code, *, t, coupon):
    """(input, crop) labels of each line; the input is missing where the line names none."""
    codes = _int_codes(pd.Series(code).reset_index(drop=True))
    if not coupon:
        return _input_labels(codes.replace(0, _MWI_INPUT_ORGANIC)), NOT_CROP_SPECIFIC
    codes = codes.where(codes.isin(_E_LISTED[t]))
    crop = codes.map(_E_SEED_CROPS).astype('Int64').fillna(derive_coupon_seed_from_text(raw))
    label = _input_labels(codes.where(codes.lt(12))).mask(crop.notna(), 'Seed')
    crop = crop.map(_malawi_code_map('harmonize_crop')).astype('string')
    return label, crop.fillna(NOT_CROP_SPECIFIC)


def _purchase_amount(raw, column):
    if column not in raw:
        return pd.Series(pd.NA, index=raw.index, dtype='Float64')
    return pd.to_numeric(raw[column], errors='coerce').astype('Float64')


def _input_purchase_block(df, *, t, source_ref, row_positions, code, coupon=False):
    """Purchases of inputs: Module F without a coupon, Module E with one (#2395).

    One ``Farm-level`` row per recorded purchase (household, input, source), because the
    survey asks what the household bought and not for which plot.  Nothing is summed or
    split: the household's total is the sum of its rows.  ``Quantity`` is missing, since
    the amount used is Module D's (seed: G's).  A blank payment is missing and a recorded
    0 is 0.  A coupon purchase is never on a row with one without a coupon.

    A source enters where it records a quantity or a value; a Module F line that says
    "Yes" (F04) and records nothing gives one row on its first source.  ``Purchased`` is
    F04 as answered; for a coupon it is True, unless the household said it did not redeem
    the coupon (E06, 2016-17).  A purchase after such a "No" is marked
    :data:`PURCHASE_AFTER_NO`.  ``code`` is the input code, 0 for organic; a line that
    names no input makes no row (:func:`derive_purchase_line_no_input`).  ``input_obs``
    names the release row and the quantity field.
    """
    from lsms_library.transformations import U_UNKNOWN

    raw = df.reset_index(drop=True)
    label, crop = _purchased_input(raw, code, t=t, coupon=coupon)
    slots = [s for s in (_E_SLOTS if coupon else _F_SLOTS) if s[0] in raw]
    recorded = pd.DataFrame({q: _purchase_amount(raw, q).notna() | _purchase_amount(raw, v).notna()
                             for q, _, v in slots})
    if coupon:
        # In 2010-11 E06 is a number of coupons, not a yes or no.
        bought = _use_answer(raw, 'ag_e06' if t in ('2016-17', '2019-20') else None).fillna(True)
    else:
        bought = _use_answer(raw, 'ag_f04')
        recorded[slots[0][0]] |= bought.fillna(False).astype(bool) & ~recorded.any(axis=1)
    pieces = []
    for q, u, v in slots:
        unit = _int_codes(raw[u])
        name = unit.map(_MWI_F_UNIT_LABELS).astype('string')
        name = name.fillna('Input unit code ' + unit.astype('string'))
        name = name.fillna(U_UNKNOWN).where(_purchase_amount(raw, q).notna())
        piece = pd.DataFrame({
            't': t, 'i': raw['hhid'].astype('string'), 'plot_id': 'Farm-level',
            'input': label, 'crop': crop, 'u': U_UNKNOWN,
            'input_obs': [f'row:{source_ref}:{p}/field:{q}' for p in row_positions],
            'Purchased': bought, 'Quantity_purchased': _purchase_amount(raw, q),
            'Unit_purchased': name, 'Value_purchased': _purchase_amount(raw, v),
            'Carrier_role': COUPON_PURCHASE_ROLE if coupon else INPUT_PURCHASE_ROLE,
            'Binding_status': pd.Series(PURCHASE_AFTER_NO, index=raw.index, dtype='string')
                                .where(bought.eq(False).fillna(False).astype(bool)),
        })
        if coupon:
            piece['Derivation'] = pd.Series(COUPON_SEED_FROM_TEXT, index=raw.index, dtype='string') \
                .where(derive_coupon_seed_from_text(raw).notna())
        pieces.append(piece[recorded[q] & label.notna()])
    out = pd.concat(pieces, ignore_index=True)
    keys = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
    if out['i'].isna().any():
        raise ValueError('Malawi input purchase lacks household identity')
    return out.astype({k: 'string' for k in keys}).set_index(keys)


def derive_purchase_line_no_input(df, *, t, code, coupon):
    """True where a Module E or F line records a purchase but names no input."""
    raw = df.reset_index(drop=True)
    label, _ = _purchased_input(raw, code, t=t, coupon=coupon)
    amounts = [_purchase_amount(raw, c) for s in (_E_SLOTS if coupon else _F_SLOTS)
               for c in (s[0], s[2]) if c in raw]
    return pd.concat(amounts, axis=1).notna().any(axis=1) & label.isna()


#: The purchase files, as the wave scripts read them: (household field, prefix, F, E, H).  H
#: is here only for the waves where :data:`PAYMENTS_IN_THOUSANDS` names seed.
_PURCHASE_SOURCES = {
    '2010-11': (('case_id', '', 'Full_Sample/Agriculture/ag_mod_f.dta',
                 'Full_Sample/Agriculture/ag_mod_e.dta'),),
    '2013-14': (('y2_hhid', '', 'AG_MOD_F_13.dta', 'AG_MOD_E2_13.dta'),),
    '2016-17': (('case_id', 'cs-17-', 'Cross_Sectional/ag_mod_f.dta', 'Cross_Sectional/ag_mod_e2.dta',
                 'Cross_Sectional/ag_mod_h.dta'),
                ('y3_hhid', '', 'Panel/ag_mod_f_16.dta', 'Panel/ag_mod_e2_16.dta', 'Panel/ag_mod_h_16.dta')),
    '2019-20': (('case_id', 'cs-19-', 'Cross_Sectional/ag_mod_f.dta', 'Cross_Sectional/ag_mod_e2.dta',
                 'Cross_Sectional/ag_mod_h.dta'),
                ('y4_hhid', '', 'Panel/ag_mod_f_19.dta', 'Panel/ag_mod_e2_19.dta', 'Panel/ag_mod_h_19.dta')),
    '2024-25': (('case_id', 'cs-24-', 'Cross_Sectional/ag_mod_f.dta', 'Cross_Sectional/ag_mod_e2.dta',
                 'Cross_Sectional/ag_mod_h.dta'),
                ('y5_hhid', '', 'Panel/ag_mod_f_24.dta', 'Panel/ag_mod_e2_24.dta', 'Panel/ag_mod_h_24.dta')),
}


def _purchase_lines(wave, modules='FE'):
    """((t, i, input_obs)-indexed source lines, code, module) of each purchase file, without the
    exact repeats of 2010-11 and the 2024-25 interviews that the cross-section also holds."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    data = countries_root() / 'Malawi' / wave / 'Data'
    for hhid, prefix, *files in _PURCHASE_SOURCES[wave]:
        for module, name in zip('FEH', files):
            if module not in modules:
                continue
            raw = get_dataframe(str(data / name), convert_categoricals=False)
            ident = raw[hhid].map(format_id).astype('string')
            keep = ~ident.isin(ihps24_refreshed() if hhid == 'y5_hhid' else ())
            if wave == '2010-11':
                keep &= ~raw.duplicated()
            reference = _seed_source_reference(data / name)
            raw = raw.assign(t=wave, i=prefix + ident, source=name,
                             input_obs=[f'row:{reference}:{p}' for p in range(len(raw))])[keep]
            code = raw[next(c for c in ('ag_f0d', 'ag_f0c', 'input_id', 'ag_e07', 'crop_code') if c in raw)]
            if wave == '2013-14' and module == 'F':
                code = code.mask(raw['ag_f0b'].eq(101), 0)
            yield raw.set_index(['t', 'i', 'input_obs']), code.to_numpy(), module


def inputs_purchase_line_no_input(wave):
    """The source lines behind the deletion :data:`PURCHASE_LINE_NO_INPUT`."""
    return pd.concat([raw[derive_purchase_line_no_input(raw, t=wave, code=code, coupon=module == 'E')
                          .to_numpy()] for raw, code, module in _purchase_lines(wave)])


def inputs_coupon_seed_from_text(wave):
    """The source lines behind :data:`COUPON_SEED_FROM_TEXT`, under the served ``input_obs``."""
    raw = pd.concat([raw for raw, *_ in _purchase_lines(wave, 'E')])
    raw = raw[derive_coupon_seed_from_text(raw).notna().to_numpy()].reset_index('input_obs')
    raw['input_obs'] += '/field:ag_e08a'
    return raw.set_index('input_obs', append=True)


class InputPaymentError(Exception):
    """A payment correction names other rows than the ones it was reviewed on.
    An ``Exception``, not a ``ValueError``: it must not read as a failed build."""


PAYMENT_IN_THOUSANDS = 'Malawi::plot_inputs::payment-in-thousands'
COUPON_PURCHASE_REPEATED = 'Malawi::plot_inputs::coupon-purchase-repeated'

#: Payments entered in thousands of kwacha, read one by one (ruling 2026-12-24, #2395):
#: wave -> input, or crop of the seed -> household as in the release (``cs-``
#: marks the cross-section) -> payment as recorded.  CONTENTS.org lists them with the usual prices, and the eight left as recorded.
PAYMENTS_IN_THOUSANDS = {
    '2010-11': {'CAN Fertilizer': {'314317140190': 5}, 'Urea Fertilizer': {'314317140190': 5}},
    '2016-17': {
        'NPK 23:21:0+4S Fertilizer': {
            'cs-17-106012220324': 15, 'cs-17-207044260106': 52, 'cs-17-209064730278': 42,
            'cs-17-209064740196': 29, 'cs-17-313038250122': 32},
        'Urea Fertilizer': {
            '1721-001': 12, 'cs-17-303065840277': 26, 'cs-17-306026530031': 11},
        'Maize': {'cs-17-304066110119': 10}},
    '2019-20': {
        'NPK 23:21:0+4S Fertilizer': {
            '1910-002': 23, 'cs-19-201232560020': 51, 'cs-19-204063210172': 21,
            'cs-19-208024130010': 55, 'cs-19-208064230016': 69, 'cs-19-309066850016': 23,
            'cs-19-313017570087': 63},
        'Urea Fertilizer': {'1961-002': 11, 'cs-19-305065900043': 6},
        'Maize': {'cs-19-204033130246': 12},
        'Rice': {'cs-19-302105220151': 12}},
    '2024-25': {
        'NPK 23:21:0+4S Fertilizer': {
            '0531-001': 65, '1253-002': 35, '1374-002': 16,
            'cs-24-105092170012': 40, 'cs-24-107392480002': 150, 'cs-24-204059040004': 86,
            'cs-24-206013820009': 40, 'cs-24-208074590003': 8, 'cs-24-209104830014': 255,
            'cs-24-302045530004': 24, 'cs-24-305016200006': 330, 'cs-24-306026600004': 80,
            'cs-24-306026600009': 16, 'cs-24-313028180002': 96},
        'Urea Fertilizer': {
            '1264-007': 42, '1253-002': 30, 'cs-24-107392480002': 150,
            'cs-24-204043430014': 36, 'cs-24-210855160009': 30, 'cs-24-302045530004': 24,
            'cs-24-303065850012': 86, 'cs-24-305066360004': 30, 'cs-24-307066760016': 12,
            'cs-24-308057040012': 140, 'cs-24-308057060001': 31},
        'CAN Fertilizer': {'cs-24-303055810009': 223},
        'Maize': {
            '0645-002': 20, 'cs-24-204069060011': 21, 'cs-24-206114030009': 13,
            'cs-24-307056740009': 7, 'cs-24-309027230016': 12, 'cs-24-312068040005': 4},
        'Cowpea (Khobwe)': {'cs-24-310207630002': 8}},
}

#: Module F lines that repeat a coupon purchase. An unexpected nonzero count stops the build.
_COUPON_PURCHASES_REPEATED = {'2010-11': 8, '2016-17': 9, '2019-20': 1, '2024-25': 2}

_PURCHASE_UNIT_KG = {'Gram': 0.001, 'Kilogramme': 1, '2 kg Bag': 2, '3 kg Bag': 3, '5 kg Bag': 5,
                     '10 kg Bag': 10, '50 kg Bag': 50}


def _as_reviewed(hit, rows, reviewed, key):
    """``hit``, which must be all the reviewed rows of a wave, or none (another file)."""
    for t, n in pd.Series(hit).groupby(rows['t'].to_numpy()).sum().items():
        if n not in (0, reviewed.get(t, 0)):
            raise InputPaymentError(f'{key}: {n} rows of {t}, reviewed {reviewed.get(t, 0)}')
    return hit


def derive_payment_in_thousands(rows):
    """True on the purchases without a coupon that :data:`PAYMENTS_IN_THOUSANDS` names.

    ``rows`` holds purchases of whole waves with their payments as recorded.  The payment
    served is the recorded one times 1,000.
    """
    named = {(t, i, what, paid) for t, x in PAYMENTS_IN_THOUSANDS.items()
             for what, y in x.items() for i, paid in y.items()}
    what = rows['crop'].where(rows['input'].eq('Seed'), rows['input'])
    hit = np.array([k in named for k in zip(rows['t'], rows['i'], what, rows['Value_purchased'])], dtype=bool)
    hit &= rows['Carrier_role'].isin([INPUT_PURCHASE_ROLE, SEED_ACQUISITION_ROLE]).to_numpy(dtype=bool)
    reviewed = {t: sum(map(len, x.values())) for t, x in PAYMENTS_IN_THOUSANDS.items()}
    return _as_reviewed(hit, rows, reviewed, PAYMENT_IN_THOUSANDS)


def _same_purchase(rows):
    """(wave, household, input, kg, payment) of a purchase, missing unless kg and payment are above 0."""
    kg, paid = (pd.to_numeric(rows[c], errors='coerce').astype('Float64').astype('float64')
                for c in ('Quantity_purchased', 'Value_purchased'))
    kg = (kg * rows['Unit_purchased'].map(_PURCHASE_UNIT_KG).astype('float64')).round(6)
    key = pd.Series(list(zip(rows['t'], rows['i'], rows['input'], kg, paid)), index=rows.index, dtype=object)
    return key.where(kg.gt(0) & paid.gt(0))


def derive_coupon_purchase_repeated(rows):
    """True on the Module F lines that repeat a coupon purchase of Module E (#2395).

    Same household, input, kilograms and payment, both above 0.  Module F asks for purchases
    WITHOUT a coupon, so the coupon row keeps the purchase and this one loses its payment,
    quantity and unit.
    """
    key, role = _same_purchase(rows), rows['Carrier_role']
    coupon = key[role.eq(COUPON_PURCHASE_ROLE).fillna(False).to_numpy(dtype=bool)].dropna()
    hit = (role.eq(INPUT_PURCHASE_ROLE).fillna(False) & key.isin(set(coupon))).to_numpy(dtype=bool)
    return _as_reviewed(hit, rows, _COUPON_PURCHASES_REPEATED, COUPON_PURCHASE_REPEATED)


def _correct_input_payments(frame):
    """Both corrections, each on the payments as recorded, marked in ``Derivation``."""
    rows = frame.reset_index()
    small, repeated = derive_payment_in_thousands(rows), derive_coupon_purchase_repeated(rows)
    out = frame.copy()
    for name in ('Value_purchased', 'Acquisition_value'):      # one payment, in two columns for seed
        out[name] = out[name].where(~small, out[name] * 1000)
    for name in ('Quantity_purchased', 'Unit_purchased', 'Value_purchased'):
        out[name] = out[name].mask(repeated)
    out['Derivation'] = out['Derivation'].mask(small, PAYMENT_IN_THOUSANDS).mask(repeated, COUPON_PURCHASE_REPEATED)
    return out


def _recorded_purchases(wave, modules):
    """Every purchase line of these modules as recorded: the release's own fields, and the
    columns both corrections read, at the served ``input_obs``."""
    seed_slots = tuple(zip(*(_H_SLOTS_XS[k] + _H_SLOTS_PANEL[k] for k in 'quv')))
    read = {'F': (_F_SLOTS, _MWI_F_UNIT_LABELS, INPUT_PURCHASE_ROLE),
            'E': (_E_SLOTS, _MWI_F_UNIT_LABELS, COUPON_PURCHASE_ROLE),
            'H': (seed_slots, _MWI_PURCH_UNIT_LABELS, SEED_ACQUISITION_ROLE)}
    pieces = []
    for raw, code, module in _purchase_lines(wave, modules):
        raw = raw.reset_index()
        if module == 'H':
            crop, native = _seed_crop_identity(pd.Series(code))
            label, crop = 'Seed', _crop_2024_seed_labels(crop, native) if wave == '2024-25' else crop
        else:
            label, crop = _purchased_input(raw, code, t=wave, coupon=module == 'E')
        slots, units, role = read[module]
        for q, u, v in slots:
            if q in raw:
                pieces.append(raw.assign(
                    input_obs=raw['input_obs'] + '/field:' + q, input=label, crop=crop,
                    Carrier_role=role, Quantity_purchased=_purchase_amount(raw, q),
                    Unit_purchased=_int_codes(raw[u]).map(units),
                    Value_purchased=_purchase_amount(raw, v)))
    return pd.concat(pieces, ignore_index=True)


def inputs_payment_in_thousands(wave):
    """The source lines behind :data:`PAYMENT_IN_THOUSANDS`, under the served ``input_obs``;
    ``Value_purchased`` is the payment as recorded."""
    rows = _recorded_purchases(wave, 'FH')
    return rows[derive_payment_in_thousands(rows)].set_index(['t', 'i', 'input_obs']).dropna(axis=1, how='all')


def inputs_coupon_purchase_repeated(wave):
    """The Module F lines behind :data:`COUPON_PURCHASE_REPEATED` as recorded, under the served
    ``input_obs``; ``repeats`` is the ``input_obs`` of the coupon purchase."""
    rows = _recorded_purchases(wave, 'FE')
    key, coupon = _same_purchase(rows), rows['Carrier_role'].eq(COUPON_PURCHASE_ROLE)
    kept = dict(zip(key[coupon], rows.loc[coupon, 'input_obs']))
    rows = rows.assign(repeats=key.map(kept.get))[derive_coupon_purchase_repeated(rows)]
    return rows.set_index(['t', 'i', 'input_obs']).dropna(axis=1, how='all')


# Written units on the rainy-season inputs (#2457). Read them after
# assembly, including the two payment checks, so the new label cannot
# change which household, plot or purchase owns a recorded amount.
WRITTEN_INPUT_UNIT = 'Malawi::plot_inputs::written-unit'

# The reviewed exceptions are physical release positions, before any
# duplicate or panel-ownership filter. Each set is bound to its source
# sidecar. These are individual readings, not a general size threshold.
_REVIEWED_INPUT_EXCEPTIONS = {
    ('2010-11', 'Full_Sample', 'ag_d37b'): (
        '354acb2a75ebaf37ce3928f937b39991629c489b3a24c9f30f5b07910ea59a36', {10973, 10921, 8293}),
    ('2016-17', 'Cross_Sectional', 'ag_d37b'): (
        '1685c1c689e958772ed314074e65fba03661c6cb36a9bb996ee6a5005df474b4', {8603}),
    ('2016-17', 'Cross_Sectional', 'ag_h07b'): (
        '8fb18688fa5e1fb39c2d596ece45ca9fdfa83e849c24c4dc8d811b219e40fa8b', {12668}),
    ('2019-20', 'Cross_Sectional', 'ag_d37b'): (
        'f820e2cfdb21e45d3b434d07583a5ffad81063673018d0d4d2565d1f7284bb0c', {11640, 9387}),
    ('2024-25', 'Cross_Sectional', 'ag_d37b'): (
        '7a814bb7c11ebb08a3571a56c9c8992f4c6c2e7af075a931c9206a3dba86beb0', {5741, 6640, 7252, 7704, 7705, 4924}),
    ('2024-25', 'Panel', 'ag_f07b'): (
        '47153cc011f9a6da62194ef5c47e8c5b24fe8e4b7a549fa02e6f2ea811987947', {8604}),
}


def _written_unit_label(text, field):
    """A stated mass, or a harvest-list name for seed. Never guess a weight."""
    from lsms_library.transformations import KNOWN_METRIC, _parse_explicit_metric

    label = _clean_freetext_unit(text)
    if pd.isna(label):
        return None
    key = _specify_text(label).replace('-', '')
    if field.startswith(('ag_g', 'ag_h')):
        for name in _malawi_code_map('harmonize_crop_unit').values():
            if name == 'Other (Specify)' or _states_metric_amount(name):
                continue
            stem = _specify_text(name).replace('-', '')
            if key in (stem, stem + 'S'):
                return name
    if field == 'ag_d37b' and key in ('TON', 'TONES'):
        return 'Tonne'
    # Food's leading-amount reader also knows volumes. Admit only a
    # single explicit mass here. A vehicle's carrying capacity is not
    # a report of the weight of its load.
    # "1 pail" is a count and "1 20 kg bag" names a 20 kg unit. In
    # "1 kg bag" the leading one specifies the mass and must survive.
    mass = r'(?:kgs?|kilogram(?:me)?s?|g|grams?|tonnes?)'
    s = str(text).strip().lower()
    if not re.fullmatch(rf'1\s+{mass}\s*(?:bags?|packets?|sacks?|plates?)?\.?', s):
        s = label.lower()
    if re.search(r'car|truck|lorry|tractor|vehicle|pickup|van|tipper|motor', s):
        return None
    if s in ('gram', 'grams', 'kg', 'kilogram', 'kilograms', 'kilogramme',
             'kilogrammes', 'tonne', 'tonnes'):
        kg = KNOWN_METRIC.get(s)
    else:
        if (len(re.findall(r'\d+(?:[.,]\d+)?', s)) != 1
                or not re.search(rf'\b\d+(?:[.,]\d+)?\s*{mass}(?=\b|bags?\b|packets?\b)', s)):
            return None
        kg = _metric_kg_factor(s) or _parse_explicit_metric(s, volume_as_mass=False)
    if not kg or kg <= 0:
        return None
    if kg == 1000:
        return 'Tonne'
    pack = next((word for token, word in [('bag', ' Bag'), ('sack', ' Sack'),
                                          ('packet', ' Packet'), ('plate', ' Plate')]
                 if token in s), '')
    if not pack and kg in (1, .001):
        return 'Kilogramme' if kg == 1 else 'Gram'
    return (f'{kg * 1000:g} g' if kg < 1 else f'{kg:g} kg') + pack


def derive_written_input_unit(lines):
    """A new unit label per native answer, missing where no recovery is justified."""
    labels = pd.Series(pd.NA, index=lines.index, dtype='string')
    for (field, written), group in lines.groupby(['Unit_field', 'Text_field']):
        other = 9 if field.startswith(('ag_g', 'ag_h')) else 13
        allowed = group[field].eq(other)
        if field == 'ag_d37b':
            allowed &= group['ag_d36'].eq(1)
        text = group.loc[allowed, written].dropna()
        choices = {answer: _written_unit_label(answer, field) for answer in text.unique()}
        labels.loc[text.index] = text.map(choices).astype('string')
    for (wave, half, field), (digest, rows) in _REVIEWED_INPUT_EXCEPTIONS.items():
        hit = (lines['Wave'].eq(wave) & lines['Source_half'].eq(half)
               & lines['Unit_field'].eq(field) & lines['Source_row'].isin(rows))
        reference = lines.loc[hit, 'Reference'].astype('string')
        if hit.any() and not reference.str.endswith(':' + digest, na=False).all():
            raise ValueError('Malawi written input exceptions require the reviewed source')
        labels.loc[hit] = pd.NA
    return labels


def _unit_specs(wave):
    if wave == '2024-25':
        for half, hhid, prefix, suffix in [('Cross_Sectional', 'case_id', CS_24, ''),
                                           ('Panel', 'y5_hhid', '', '_24')]:
            yield dict(half=half, hhid=hhid, prefix=prefix,
                       g=f'Data/{half}/ag_mod_g{suffix}.dta',
                       gcrop='crop_code', hcrop='crop_code', **_H_SLOTS_XS)
    else:
        yield from _SEED_LINE_SOURCES[wave]


def _unit_columns(raw):
    """Only the text for a served unit field. F38, for example, is a free receipt."""
    return [c for c in raw if re.fullmatch(
        r'ag_(?:d37|g04|h(?:07|16|26|36|38)|f(?:07|16|26|36))b_(?:os|oth(?:_[12])?)', c)]


def _input_unit_lines(wave, half, d, g, h, f, *, positions=None):
    """The four modules as admitted by the driver, with original release positions."""
    from lsms_library.paths import countries_root

    spec = next(s for s in _unit_specs(wave) if s['half'] == half)
    positions = positions or {}
    root = countries_root() / 'Malawi' / wave
    out = []
    # For an H answer the plot-level copy is possible only on a sole G
    # observation of that native crop in the same half. The assembled
    # frame below remains decisive about whether it was actually copied.
    _, seed = _seed_crop_identity(g[spec['gcrop']])
    for module, raw in [('d', d), ('g', g), ('h', h), ('f', f)]:
        source = spec['g'].replace('ag_mod_g', 'ag_mod_' + module)
        ref = _seed_source_reference(root / source)
        rows = positions.get(module, raw.get('_source_row', np.arange(len(raw))))
        ids = raw['hhid'].astype('string')
        record = pd.Series(rows, index=raw.index, dtype='Int64')
        obs = 'row:' + ref + ':' + record.astype('string')
        if module == 'g':
            keys = pd.DataFrame({'i': ids, 'crop': seed, 'obs': obs})
            keys = keys.dropna()
            unique = keys.loc[~keys.duplicated(['i', 'crop'], keep=False)]
            sole = unique.set_index(['i', 'crop'])['obs']
        if module == 'h':
            _, native = _seed_crop_identity(h[spec['hcrop']])
            twins = pd.MultiIndex.from_arrays([ids, native])
            planted = pd.Series(sole.reindex(twins).array, index=raw.index)
        for col in _unit_columns(raw):
            field = col.split('_oth')[0].split('_os')[0]
            amount = field[:-1] + 'a'
            code = 9 if module in ('g', 'h') else 13
            keep = raw[field].eq(code) & raw[col].astype('string').str.strip().ne('')
            if module == 'd':
                keep &= raw['ag_d36'].eq(1)
            if not keep.any():
                continue
            part = pd.DataFrame({
                'Wave': wave, 'i': ids[keep], 'Source_half': half, 'Reference': ref,
                'Source_row': record[keep], 'Unit_field': field, 'Text_field': col,
                field: raw.loc[keep, field], col: raw.loc[keep, col],
                amount: raw.loc[keep, amount], 'Amount': raw.loc[keep, amount],
                'input_obs': obs[keep], 'plot_id': 'Farm-level', 'Seed_copy': pd.NA})
            if module == 'g':
                part[spec['gcrop']] = g.loc[keep, spec['gcrop']]
                part['plot_id'] = (g['ag_g0b'].map(format_id) if wave == '2010-11'
                                   else g['gardenid'].map(format_id) + '_' + g['plotid'].map(format_id))
            if module == 'd':
                part['ag_d36'] = d.loc[keep, 'ag_d36']
                part['plot_id'] = (d['ag_d00'].map(format_id) if wave == '2010-11'
                                   else d['gardenid'].map(format_id) + '_' + d['plotid'].map(format_id))
                part['input_obs'] = 'unresolved_observation'
            if module in ('h', 'f'):
                part['input_obs'] += '/field:' + amount
            if module == 'h':
                part[spec['hcrop']] = h.loc[keep, spec['hcrop']]
                if field == 'ag_h38b':
                    part['ag_h37'] = h.loc[keep, 'ag_h37']
                    part['Seed_copy'] = planted[keep]
                elif field in spec['u']:
                    value = spec['v'][spec['u'].index(field)]
                    part[value] = raw.loc[keep, value]
                    part['Seed_copy'] = planted[keep].where(
                        part[value].notna() & part[value].ne(0))
            out.append(part)
    if not out:
        return pd.DataFrame()
    lines = pd.concat(out, ignore_index=True)
    if lines.duplicated(['Unit_field', 'Source_row']).any():
        raise ValueError('Malawi input has multiple descriptions of one unit')
    return lines


def inputs_written_input_unit(wave):
    """Read native other-unit answers under the driver's ownership and repeat rules."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    root = countries_root() / 'Malawi' / wave
    if wave == '2024-25':
        covers = [get_dataframe(root / f'Data/{path}', convert_categoricals=False) for path in
                  ('Cross_Sectional/hh_mod_a_filt.dta', 'Panel/hh_mod_a_filt_24.dta')]
        xs, panel, refresh = _crop_2024_covers(*covers, table='plot_inputs')
    lines = []
    for spec in _unit_specs(wave):
        half = spec['half']
        files = []
        for module in 'dghf':
            path = root / spec['g'].replace('ag_mod_g', 'ag_mod_' + module)
            if (wave, half, module) == ('2016-17', 'Cross_Sectional', 'd'):
                data = read_module_d_columns(path, ['case_id', 'gardenid', 'plotid', 'ag_d36',
                                                    'ag_d37a', 'ag_d37b', 'ag_d37b_oth'])
            else:
                data = get_dataframe(path, convert_categoricals=False)
            keep = (~data.duplicated().to_numpy() if wave == '2010-11'
                    else np.ones(len(data), dtype=bool))
            data = data.loc[keep].copy()
            data['_source_row'] = np.flatnonzero(keep)
            if wave == '2024-25':
                modern = half == 'Cross_Sectional'
                data = _crop_2024_select(data, spec['hhid'], xs if modern else panel,
                                         omit=() if modern else refresh, prefix=spec['prefix'],
                                         table='plot_inputs')
            else:
                data['hhid'] = spec['prefix'] + data[spec['hhid']].map(format_id)
            files.append(data)
        lines.append(_input_unit_lines(wave, half, *files))
    return pd.concat(lines, ignore_index=True).assign(t=wave).set_index(
        ['t', 'i', 'input_obs', 'plot_id'])


def with_written_input_units(frame, answers):
    """Change units on existing answers only, after deciding ownership and payments."""

    lines = pd.concat(answers, ignore_index=True)
    if lines.empty:
        return frame
    lines['label'] = derive_written_input_unit(lines)
    lines = lines.dropna(subset=['label'])
    if lines.empty:
        return frame

    keys = frame.index.to_frame(index=False)
    out = frame.copy()
    changed = np.zeros(len(out), dtype=bool)
    # G, H and F use physical records. The one organic D use is at plot grain.
    physical = keys.index[keys.input_obs.ne('unresolved_observation')]
    organic = keys.index[keys.input.eq('Organic Fertilizer') & keys.input_obs.eq('unresolved_observation')]
    by_obs = pd.Series(physical, index=keys.loc[physical, 'input_obs'])
    by_plot = pd.Series(organic, index=pd.MultiIndex.from_frame(keys.loc[organic, ['i', 'plot_id']]))
    if by_obs.index.has_duplicates or by_plot.index.has_duplicates:
        raise ValueError('Malawi written unit lacks a unique answer')

    def patch(part, positions, column, quantity, *, attached=False):
        if not len(part):
            return
        old = (keys['u'] if column == 'u' else out[column]).copy()
        if attached:
            take = positions.notna() & positions.map(old.reset_index(drop=True)).eq('Other (Specify)')
            part, positions = part[take], positions[take]
        if positions.isna().any() or positions.duplicated().any():
            raise ValueError('Malawi written unit must identify one existing line')
        p = positions.to_numpy(dtype=int)
        old_values = old.iloc[p]
        q = out[quantity].iloc[p].astype('Float64').reset_index(drop=True)
        if (not old_values.eq('Other (Specify)').fillna(False).all()
                or not q.equals(part['Amount'].astype('Float64').reset_index(drop=True))
                or not keys['i'].iloc[p].astype('string').reset_index(drop=True).equals(
                    part['i'].astype('string').reset_index(drop=True))):
            raise ValueError('Malawi written unit disagrees with the recorded answer')
        old.iloc[p] = part['label'].to_numpy()
        if column == 'u':
            keys['u'] = old
        else:
            out[column] = old
        changed[p] = True

    ready = lines.Unit_field.str[3]
    manure = lines[ready.eq('d')]
    loc = by_plot.reindex(pd.MultiIndex.from_frame(manure[['i', 'plot_id']]))
    patch(manure, loc, 'u', 'Quantity')
    for module, column, quantity in [('g', 'u', 'Quantity'), ('h', 'Acquisition_unit', 'Acquisition_quantity'),
                                      ('f', 'Unit_purchased', 'Quantity_purchased')]:
        part = lines[ready.eq(module)]
        patch(part, part['input_obs'].map(by_obs), column, quantity)
    for gift, kind in [(True, 'received_as_gift'), (False, 'purchased')]:
        part = lines[ready.eq('h') & lines.Unit_field.eq('ag_h38b').eq(gift)]
        patch(part, part['Seed_copy'].map(by_obs), 'Unit_' + kind, 'Quantity_' + kind, attached=True)

    # A unit in the index does not create a payload on a seed line that
    # would otherwise be deleted (GH #1174). Retain existing keys (#1228).
    live = out.drop(columns='Derivation').notna().any(axis=1).to_numpy()
    out['Derivation'] = union_derivation_key(out['Derivation'], changed & live, WRITTEN_INPUT_UNIT)
    out.index = pd.MultiIndex.from_frame(keys)
    if not out.index.is_unique:
        raise ValueError('Malawi written units made two input observations collide')
    return out


def _append_input_purchases(frame, purchases):
    """Append the Module F and E rows after the seed rows, then correct the reviewed payments
    (:func:`_correct_input_payments`).  Nothing else of an existing row, and no dtype, moves."""
    extra = pd.concat(purchases)
    if not extra.index.is_unique or extra.index.isin(frame.index).any():
        raise ValueError('Malawi input purchase has colliding source keys')
    extra.index = extra.index.set_levels([
        level.astype(frame.index.levels[n].dtype) for n, level in enumerate(extra.index.levels)])
    typed = pd.DataFrame({
        name: (extra[name].astype(frame[name].dtype) if name in extra
               else frame[name].iloc[:0].reindex(extra.index)) for name in frame})
    out = _correct_input_payments(pd.concat([frame, typed]))
    out.attrs = dict(frame.attrs)
    return out


def derive_seed_line_no_payload(plot_inputs):
    """True where an assembled seed row has no served answer.

    Such a line has no planted amount, no Improved answer and no attached purchase
    or free-seed answer.  ``_finalize_result``'s ``dropna(how='all')`` removes it, so
    it is registered as a deletion.  A recorded 0 is an answer, so a row holding one
    is not selected; a unit alone is not (``u`` is an index level).
    """
    seed = plot_inputs.index.get_level_values('input') == 'Seed'
    return pd.Series(seed, index=plot_inputs.index) & plot_inputs.isna().all(axis=1)


def inputs_seed_line_no_payload(wave):
    """The Module G lines behind the deletion (``rows: 0``), at ``(t, i, input_obs)``.

    Every column of the source line under its original name, plus ``source``.
    Re-reads the files through ``get_dataframe``; nothing is cached.
    """
    if wave == '2024-25':
        from lsms_library.derivations import resolve_callable
        return resolve_callable(
            'lsms_library.countries.Malawi.2024-25._.plot_inputs:inputs_seed_deletions')()
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave not in _SEED_LINE_SOURCES:
        raise ValueError(f'plot_inputs is built for {sorted(_SEED_LINE_SOURCES)}, not {wave!r}')
    root = countries_root() / 'Malawi' / wave
    seeds, purchases, gifts, lines = [], [], [], []
    for s in _SEED_LINE_SOURCES[wave]:
        g_path = root / s['g']
        g = get_dataframe(str(g_path), convert_categoricals=False)
        h = get_dataframe(str(root / s['h']), convert_categoricals=False)
        # Release positions come before the repeat policy, as in the wave scripts.
        # Only the 2010-11 script drops repeats; every other wave's G and H ship
        # none, so this is the identity there (as in ``_crop_pieces``).
        rows = np.arange(len(g))[~g.duplicated().to_numpy()]
        g, h = drop_repeated_records(g), drop_repeated_records(h)
        for df in (g, h):
            df['hhid'] = s['prefix'] + df[s['hhid']].apply(format_id)
        g['plotkey'] = (g[s['gplot']].apply(format_id) if s['gplot'] else
                        g['gardenid'].apply(format_id) + '_' + g['plotid'].apply(format_id))
        reference = _seed_source_reference(g_path)
        seeds.append(_seed_block(g, hhid='hhid', plotkey='plotkey', cropcode=s['gcrop'],
                                 qty='ag_g04a', unit='ag_g04b', improved=s['improved'], t=wave,
                                 source_ref=reference, source_half=s['half'],
                                 row_positions=rows, crop_text=s.get('crop_text')))
        purchases.append(_seed_purchase_block(h, hhid='hhid', cropcode=s['hcrop'],
                                              qty_cols=s['q'], unit_cols=s['u'],
                                              value_cols=s['v'], source_half=s['half']))
        gifts.append(_seed_gift_block(h, hhid='hhid', cropcode=s['hcrop'], source_half=s['half']))
        lines.append(g.assign(t=wave, i=g['hhid'].astype(str),
                              input_obs=[f'row:{reference}:{p}' for p in rows],
                              source=s['g']).drop(columns=['hhid', 'plotkey']))
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')     # the refusal count belongs to the build
        assembled = assemble_plot_inputs(wave, seeds, purchases, gifts)
    gone = assembled[derive_seed_line_no_payload(assembled)].reset_index()
    gone = gone[['t', 'i', 'input_obs']].astype(object)
    out = pd.concat(lines, ignore_index=True).merge(gone.assign(i=gone['i'].astype(str)),
                                                    on=['t', 'i', 'input_obs'])
    return out.set_index(['t', 'i', 'input_obs'])


def _attach_to_single_seed_observation(df, pieces, columns, what):
    """Attach household-crop Module H results to exactly one seed observation.

    The rule is the one purchases already used (GH #1298): the result
    attaches only to the single known-plot G observation of the same native
    crop code and source half; any second observation -- even an
    all-payload-NA unknown-plot sibling -- vetoes it.  ``columns`` are
    copied onto that row; every other row keeps what it had.
    """
    pieces = [p for p in pieces if p is not None and len(p)]
    if not pieces:
        return df
    sp = pd.concat(pieces, ignore_index=True)
    key = ['i', '_source_half', '_crop_code']
    if '_source_half' not in sp or sp['_source_half'].isna().any():
        raise ValueError(f'Source-observation {what} requires its source half')
    if sp.duplicated(key).any():
        raise ValueError(f'Repeated native seed {what} result')
    seeds = df.loc[df['input'].eq('Seed')]
    # Count every seed record before plot ownership gating: even an
    # all-payload-NA unknown plot sibling vetoes attachment. A plot
    # count would broadcast to multiple observations.
    counts = seeds.groupby(key, dropna=True).size().rename('_nobs')
    known = seeds.loc[~_is_unknown_plot(seeds['plot_id'])]
    candidates = known.merge(counts.reset_index(), on=key, how='left')
    eligible = candidates.loc[candidates['_nobs'].eq(1), key]
    attach = sp.merge(eligible, on=key, how='inner', validate='one_to_one')
    tmp = {c: f'_attach_{c}' for c in columns}
    attach = attach[key + list(columns)].rename(columns=tmp)
    df = df.merge(attach, on=key, how='left', validate='many_to_one')
    take = df['input'].eq('Seed') & df[tmp[columns[0]]].notna()
    for c in columns:
        df[c] = df[c].where(~take, df[tmp[c]])
    return df.drop(columns=list(tmp.values()))


def assemble_plot_inputs(t, input_pieces, seed_purchase_pieces=None,
                         seed_gift_pieces=None):
    """Combine reshaped input pieces into the canonical plot_inputs
    DataFrame for wave ``t``.

    Parameters
    ----------
    t : str -- wave id, used as the ``t`` index value.
    input_pieces : list[pd.DataFrame] -- outputs of the per-module blocks
        (_fertilizer_block, _organic_block, _pesticide_block, _seed_block),
        each carrying (i, plot, _input_code, crop, Quantity, u, Improved).
    seed_purchase_pieces : list[pd.DataFrame] | None -- outputs of
        _seed_purchase_block (i, _crop_code, Quantity_purchased, Unit_purchased,
        Purchased) at the household-crop grain; source-aware results attach only
        to one known observation of the same native code and half (no plot
        fabrication).
    seed_gift_pieces : list[pd.DataFrame] | None -- outputs of
        _seed_gift_block (seed received for free, with its own unit), attached
        by the same single-observation rule; never added to the purchase.

    Returns
    -------
    pd.DataFrame indexed (t, i, plot_id, input, crop, u, input_obs).
    Source-aware drivers retain G coordinates; other rows explicitly carry
    unresolved_observation. Existing payload eligibility/reducers remain.
    """
    df = pd.concat([p for p in input_pieces if p is not None and len(p)],
                   ignore_index=True)
    if _CROP_TEXT_WITNESS not in df:
        df[_CROP_TEXT_WITNESS] = False
    df[_CROP_TEXT_WITNESS] = df[_CROP_TEXT_WITNESS].astype('boolean').fillna(False)

    source_observations = 'input_obs' in df.columns
    if source_observations:
        seeds = df.loc[df['_input_code'].eq(_MWI_INPUT_SEED)]
        required = ['input_obs', '_source_half', '_crop_code']
        if any(c not in seeds for c in required):
            raise ValueError('Seed observation lacks native identity')
        if (seeds['input_obs'].isna().any()
                or seeds['input_obs'].duplicated().any()
                or seeds['_source_half'].isna().any()):
            raise ValueError('Seed observation has missing/repeated identity')
    if not source_observations:
        df['input_obs'] = 'unresolved_observation'
    else:
        df['input_obs'] = df['input_obs'].astype('string').fillna('unresolved_observation')

    df['input'] = _input_labels(df['_input_code'])
    # An input row needs a resolved input label to land on the index.
    df = df[df['input'].notna()]
    # GH1119: Module D is structurally crop-free; G's missing crop is unknown.
    df['crop'] = df['crop'].astype('string').mask(
        df['input'].ne('Seed') & df['crop'].isna(), NOT_CROP_SPECIFIC)
    df['plot_id'] = _plot_ids(df['plot_id'])
    if 'Applied' not in df.columns:
        df['Applied'] = pd.array([pd.NA] * len(df), dtype='boolean')
    df['Applied'] = df['Applied'].astype('boolean')

    # Seed-purchase merge (household-crop grain -> single-plot seed rows).
    # GH #1190: Purchased is True where a purchase is attached, including one
    # whose components are in unlike units: there the household did buy and only
    # the sum is refused, so Quantity_purchased and Unit_purchased stay NA.  NA
    # elsewhere (Module D applied-on-plot rows record no purchase split).
    df['Quantity_purchased'] = pd.array([pd.NA] * len(df), dtype='Float64')
    df['Unit_purchased'] = pd.array([pd.NA] * len(df), dtype='string')
    df['Purchased'] = pd.array([pd.NA] * len(df), dtype='boolean')
    refused_purchases = sum(p.attrs.get('mixed_unit_groups', 0)
                            for p in (seed_purchase_pieces or []) if p is not None)
    if refused_purchases:
        warnings.warn(
            f"Malawi/plot_inputs {t}: {refused_purchases} household-crop seed "
            f"purchase(s) recorded in unlike units were not summed; where "
            f"attached they serve Purchased True with no Quantity_purchased or "
            f"Unit_purchased.  The amounts stay in Module H.  GH #1190.",
            stacklevel=2)
    if seed_purchase_pieces and not source_observations:
        sp = pd.concat([p for p in seed_purchase_pieces if p is not None
                        and len(p)], ignore_index=True)
        if len(sp):
            # Re-derive the crop label so we can join on (i, crop) without
            # carrying _crop_code on the seed rows.
            sp_label, _ = _crop_codes(sp['_crop_code'], perennial=False)
            sp = sp.assign(crop=sp_label.values)
            sp = sp[sp['crop'].notna()]
            # Reduce the purchases to the MERGE-KEY grain (i, crop) before the
            # merge (the #323 site-4 rule: a sub-frame is reduced to the key it
            # is merged on).  `harmonize_crop` maps several codes to one label
            # (Maize 1-4, the groundnut and rice varieties), so a household
            # that bought seed under two such codes used to contribute TWO
            # (i, crop) rows; the left merge then duplicated every matching
            # seed row once per code, the additive grouping below summed the
            # duplicated seed `Quantity` (4 / 2 / 23 / 14 rows; 8 / 9 / 145 /
            # 123 native units by wave), and 'first' kept ONE code's purchase.
            # GH #637 tail, defect B.  `min_count=1`: a crop with no
            # value-backed purchase stays NA (none reach here today).
            # GH #1190: unlike units are not summed across codes either.
            sp = _agree_purchase_units(sp[['i', 'crop', 'Quantity_purchased',
                                           'Unit_purchased']], ['i', 'crop'])
            seed = df['input'] == 'Seed'
            # Count plots per (i, crop) among seed rows; attach only when a
            # crop's seed is on exactly one plot (unambiguous).
            seed_rows = df[seed]
            nplots = (seed_rows.groupby(['i', 'crop'])['plot_id']
                      .nunique().rename('_nplots').reset_index())
            attach = sp.merge(nplots, on=['i', 'crop'], how='inner')
            attach = attach[attach['_nplots'] == 1][
                ['i', 'crop', 'Quantity_purchased', 'Unit_purchased', 'Purchased']]
            attach = attach.rename(columns={'Quantity_purchased': '_qp',
                                            'Unit_purchased': '_up',
                                            'Purchased': '_pp'})
            df = df.merge(attach, on=['i', 'crop'], how='left')
            take = seed & df['_pp'].notna()
            df['Quantity_purchased'] = df['Quantity_purchased'].where(
                ~take, df['_qp'])
            df['Unit_purchased'] = df['Unit_purchased'].where(~take, df['_up'])
            df['Purchased'] = df['Purchased'].where(~take, df['_pp'])
            df = df.drop(columns=['_qp', '_up', '_pp'])

    if seed_purchase_pieces and source_observations:
        df = _attach_to_single_seed_observation(
            df, seed_purchase_pieces,
            ['Purchased', 'Quantity_purchased', 'Unit_purchased'], 'purchase')

    # GH #1190: seed received for free (H37/H38) is its own measurement in
    # its own unit, never a purchase.
    df['Quantity_received_as_gift'] = pd.array([pd.NA] * len(df), dtype='Float64')
    df['Unit_received_as_gift'] = pd.array([pd.NA] * len(df), dtype='string')
    df['Received_as_gift'] = pd.array([pd.NA] * len(df), dtype='boolean')
    if seed_gift_pieces:
        if not source_observations:
            raise ValueError('Seed gift results require seed source observations')
        df = _attach_to_single_seed_observation(
            df, seed_gift_pieces,
            ['Quantity_received_as_gift', 'Unit_received_as_gift',
             'Received_as_gift'], 'gift')

    df = df.drop(columns=['_input_code'])
    df['t'] = t

    # Every G driver supplies original source coordinates, so seed
    # observations cannot fold together. Module D remains unresolved; its
    # reductions remain intact. Source G payloads bypass every reducer.
    # Consolidate exact-duplicate reported lines: same (i, plot, input,
    # crop, u) summed on Quantity (a plot may record the same fertilizer
    # in two slots with the same unit); first-wins on the flag columns.
    # Rows in different units `u` stay distinct.  NaN crop / u participate
    # in the grouping (dropna=False) so fertilizer/pesticide rows (crop
    # NaN) are not silently dropped.
    df['crop'] = df['crop'].astype('string')
    df['u'] = df['u'].astype('string')
    keys = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
    # GH1298 (ledger §7): physical G observations carry their own payload
    # and nulls. Do not turn a singleton missing amount into a measured zero.
    # The existing framework all-payload-NA eligibility gate remains separate.
    seed = df['input'].eq('Seed') & source_observations
    native = df.loc[seed].set_index(keys)
    if not native.index.is_unique:
        raise ValueError('Malawi seed observation grain is not unique')
    df = df.loc[~seed].copy()
    grouped = df.groupby(keys, as_index=False, dropna=False)
    grp = grouped.agg({
        'Quantity':           'sum',
        'Quantity_purchased': 'first',
        'Unit_purchased':     'first',
        'Purchased':          'first',
        'Improved':           'first',
        'Applied':            'max',
        'Quantity_received_as_gift': 'first',
        'Unit_received_as_gift':     'first',
        'Received_as_gift':          'first',
        _CROP_TEXT_WITNESS: 'all',
    })

    # The natural per-input-line grain is (t, i, plot, input, crop, u): a
    # plot may carry several seed crops (same input='Seed', distinct crop)
    # and a fertilizer may be reported in two slots in different units
    # (same input, crop NaN, distinct u).  crop / u therefore belong in the
    # index to keep it unique; both are NaN for the inputs that don't carry
    # them (fertilizer/pesticide have NaN crop; organic-fertilizer rows have
    # NaN u as well).  dropna=False above keeps those NaN-keyed rows.
    # GH #1109 / #1174: a Module D record whose every amount is missing is a
    # missing amount, not a measured zero.  Use is carried separately, in
    # Applied (organic ag_d36, inorganic ag_d38, agrochemical ag_d40), so a
    # reported use with no amount survives finalization while a recorded
    # zero stays 0.  Same groupby object, so the same groups in the same order.
    if len(df):
        quantities = grouped['Quantity'].sum(min_count=1)
        if not quantities[keys].equals(grp[keys]):
            raise ValueError('Malawi plot_inputs reducer groups disagree')
        grp['Quantity'] = quantities['Quantity'].array
    grp = grp.set_index(keys)
    out = pd.concat([grp, native[list(grp.columns)]])
    # GH #1228 ("Register all waves"): the seed rows whose crop a crop text set carry
    # the relabel's key.  Only a row with a payload: a key on an all-NA row would keep
    # it past _finalize_result's dropna(how='all'), undoing seed-line-no-payload.
    named = (out.pop(_CROP_TEXT_WITNESS).to_numpy(dtype=bool)
             & (out.index.get_level_values('input') == 'Seed'))
    # A key already on a row (none today) is kept beside this one, and is not a payload.
    existing = (out['Derivation'] if 'Derivation' in out.columns
                else pd.Series(pd.NA, index=out.index, dtype='string'))
    payload = out.drop(columns='Derivation', errors='ignore').notna().any(axis=1) \
        .to_numpy(dtype=bool)
    out['Derivation'] = union_derivation_key(
        existing, named & payload, CROP_TEXT_KEYS['plot_inputs'])
    # Readable by a test; the warning above is what a build log sees.
    out.attrs['seed_purchase_mixed_units'] = int(refused_purchases)
    return out


# --- livestock (GAP 4) --------------------------------------------------
# Item-level (t, i, animal) livestock-roster feature -- one reported row per
# (household, species owned).  Source: Module R livestock roster
# (ag_mod_r1_{10,13,16,19}.dta), the SAME file the World Bank cleaning code
# reads then collapses to a single HH "engaged in livestock" binary
# (MWI_IHPS{1-4}.do: `recode ag_r00 ... gen(livestock)` then
# `collapse (max) livestock, by(<hhid>)`).  We keep the PRE-collapse roster
# at its natural grain, which is strictly richer than their binary.  That
# binary is only APPROXIMATELY `livestock().groupby(['t','i']).size() > 0`:
# With code 318 included (GH #1967), 0 / 0 / 6 / 5 households in the first
# four waves answer ag_r00 Yes with no served row. Another 2 / 0 / 1 / 0
# served households do not answer Yes. Read ag_r00 for the exact binary.
#
# One row per (household, species).  Reported item columns (only those the
# survey records; missing-in-wave -> NaN):
#   * HeadCount     -- ag_r02: head owned now (present at farm or away).
#   * HeadAcquired  -- ag_r10: head bought to raise in the last 12 months
#                      (the survey also records born/ag_r08 and gifts/ag_r09
#                      separately; HeadAcquired carries the PURCHASED count,
#                      the closest single reported "acquired" figure -- a
#                      born+gifts+bought total would be a transformation).
#   * HeadSold      -- ag_r16: head sold alive in the last 12 months.
#   * ValuePerAnimal -- ag_r04: REPORTED per-head current value ("If you sold
#                      one of the [LIVESTOCK] today, how much would you
#                      receive from the sale?").  A per-head price, so NOT
#                      additive; a herd value (ValuePerAnimal x HeadCount)
#                      and a TLU rollup are
#                      transformations, NOT stored columns.  Malawi reports
#                      no herd-total value column, so we carry the honest
#                      per-head figure rather than fabricating a total.
#   * RaisedOrOwned -- ag_r01 as answered (True / False / NA), GH #1435.  It is
#                      about the last 12 months, so True beside HeadCount 0 is an
#                      answer: "During the last 12 months, have you or any member
#                      of your household raised or owned any [LIVESTOCK]?" is the
#                      question the IHS3, IHPS 2013, IHS4 and IHS5 agriculture
#                      questionnaires print.  The Stata labels of the 2016-17 and
#                      2019-20 files shorten it to "Did you own [LIVESTOCK]?".
#
# The per-animal gate is ag_r01; ag_r00 is the HH-level any-livestock gate the
# WB binary comes from.  We keep a roster row when the household reports owning that
# species (ag_r01 == 1, i.e. "Yes") OR records any positive HeadCount /
# HeadSold / HeadAcquired -- i.e. the species is genuinely part of the
# household's livestock holding.  Rows for species the HH was simply asked
# about and does not own (ag_r01 == No, all counts 0/NaN) are dropped, so
# the roster is the household's actual herd, not the full species checklist.
# `animal` is the harmonize_species Preferred Label, including Other
# for code 318 (GH #1967 C).

# Module R columns are stable across all four waves EXCEPT the gifts-received
# count, which is ag_r09 in 2010-11 and ag_r09_1 from 2013-14 on.  The
# columns we read (ag_r00/r0a/r01/r02/r04/r10/r16) carry the same name in
# every wave; ag_r09* is not among them (gifts is not one of our four
# reported columns), so no per-wave column remap is needed.

def _livestock_block(df, *, hhid, animalcode, owned_flag='ag_r01',
                     headcount='ag_r02', acquired='ag_r10', sold='ag_r16',
                     value='ag_r04', prior_headcount='ag_r07', t=None):
    """Reshape one wave's Module R livestock roster to canonical long rows.

    All keyword args are RAW column names in ``df`` (or None when a wave
    lacks that field).  ``df`` must already carry an ``hhid`` string column.
    Returns a long DataFrame at grain (t, i, animal) with the reported item
    columns (HeadCount, HeadAcquired, HeadSold, ValuePerAnimal,
    HeadCount12MonthsAgo, RaisedOrOwned) and an internal ``_animal_code`` used for the
    keep-filter / dedup.  NO aggregation.

    ``RaisedOrOwned`` is ``owned_flag`` (ag_r01) as answered, 1 True, 2 False, anything
    else NA (GH #1435).  It keeps a row kept on that answer alone in the table,
    where before its five questions left it with no payload.  A False row exists
    only for a positive count elsewhere on it.

    ``prior_headcount`` is ag_r07, "How many [LIVESTOCK] did your household
    own exactly 12 months ago?" -- same name in all four waves (GH #855).  A
    second STOCK, never a fallback for HeadCount and never differenced into
    a flow.  It does not enter the keep-filter: measured 2026-11-03, no
    source row in any wave or half has ag_r07 > 0 without already meeting it
    (ag_r07 follows the ag_r01 gate -- "During the last 12 months, have you or
    any member of your household raised or owned any [LIVESTOCK]?" -- and is
    answered only on rows the filter keeps, kept rows holding 0 now included).
    """
    species_map = _malawi_code_map('harmonize_species')
    code = pd.to_numeric(df[animalcode], errors='coerce').astype('Int64')
    animal = code.map(species_map)
    animal = animal.astype('string').where(animal.notna(), pd.NA)

    def _num(col):
        if col is None or col not in df.columns:
            return pd.Series(pd.NA, index=df.index, dtype='Float64')
        return pd.to_numeric(df[col], errors='coerce').astype('Float64')

    head = _num(headcount)
    acq = _num(acquired)
    sold_n = _num(sold)
    val = _num(value)
    prior = _num(prior_headcount)

    # Per-species ownership gate (ag_r01 == 1 "Yes").  NaN where the wave
    # lacks the column (then the count-based keep below carries the row).
    if owned_flag is not None and owned_flag in df.columns:
        answer = pd.to_numeric(df[owned_flag], errors='coerce')
        owns = answer == 1
        owned = answer.map({1: True, 2: False}).astype('boolean')
    else:
        owns = pd.Series(False, index=df.index)
        owned = pd.Series(pd.NA, index=df.index, dtype='boolean')

    out = pd.DataFrame({
        't':            t,
        'i':            df['hhid'].astype('string').values,
        'animal':       animal.values,
        '_animal_code': code.values,
        'HeadCount':    head.values,
        'HeadAcquired': acq.values,
        'HeadSold':     sold_n.values,
        'ValuePerAnimal': val.values,
        'HeadCount12MonthsAgo': prior.values,
        'RaisedOrOwned': owned.array,
        '_owns':        owns.values,
    })
    # Keep a roster row when the household genuinely holds the species:
    # owned-flag Yes, or any positive reported head movement / holding.
    holds = (out['_owns']
             | (out['HeadCount'].fillna(0) > 0)
             | (out['HeadSold'].fillna(0) > 0)
             | (out['HeadAcquired'].fillna(0) > 0))
    out = out[holds]
    # Must have a species identity for the index axis.
    out = out[out['_animal_code'].notna()]
    out = out.drop(columns=['_owns'])
    return out


def assemble_livestock(t, pieces):
    """Combine reshaped per-half livestock blocks (_livestock_block) into the
    canonical livestock DataFrame for wave ``t``.

    Parameters
    ----------
    t : str -- wave id, used as the ``t`` index value.
    pieces : list[pd.DataFrame] -- outputs of _livestock_block.

    Returns
    -------
    pd.DataFrame indexed (t, i, animal) with columns HeadCount,
    HeadAcquired, HeadSold, ValuePerAnimal, HeadCount12MonthsAgo, RaisedOrOwned.
    Item-level reported values only.
    """
    cat = pd.concat(pieces, ignore_index=True)

    # A missing or unmapped code cannot be an animal index label.
    cat = cat[cat['animal'].notna()]

    # Collapse any duplicate (i, animal) rows.  A canonical species is
    # reached from a SINGLE code within any wave (the harmonize_species map
    # is 1:1 per wave), so a duplicate would mean the household reported the
    # same species on two roster lines.  None does, in any wave or half
    # (measured on Module R, GH #1435).  The rule, should one appear: the
    # head columns add over the lines and a BLANK STAYS BLANK (min_count=1),
    # so a recorded 0 and an unanswered cell stay different things; the
    # per-head ValuePerAnimal is not additive and takes the first reported, and
    # so does RaisedOrOwned, which is a no-op only because no such pair exists.
    cat['t'] = t
    keys = ['t', 'i', 'animal']
    grouped = cat.groupby(keys, as_index=False, dropna=False)
    head = [c for c in ('HeadCount', 'HeadAcquired', 'HeadSold',
                        'HeadCount12MonthsAgo') if c in cat.columns]
    grp = grouped[head].sum(min_count=1)
    value = grouped['ValuePerAnimal'].first()
    if not value[keys].equals(grp[keys]):
        raise ValueError('Malawi livestock reducer groups disagree')
    grp['ValuePerAnimal'] = value['ValuePerAnimal'].array
    if 'RaisedOrOwned' in cat.columns:
        grp['RaisedOrOwned'] = grouped['RaisedOrOwned'].first()['RaisedOrOwned'].array
    columns = [c for c in ('HeadCount', 'HeadAcquired', 'HeadSold',
                           'ValuePerAnimal', 'HeadCount12MonthsAgo', 'RaisedOrOwned')
               if c in grp.columns]
    out = grp.set_index(keys)[columns]
    assert out.index.is_unique, f"Non-unique (t,i,animal) in livestock {t}"
    return out


# --- anthropometry (GAP 5) ------------------------------------------------
# Item-level (t, i, pid) body-measurement feature for the four IHS3+/IHPS
# waves.  Source: Module V (hh_mod_v) of the household questionnaire -- the
# SAME module the World Bank cleaning code reads then collapses to
# WHO-2006 z-scores (MWI_IHPS{1-4}.do:1213-1231:
#   gen weight = hh_v08
#   gen height = hh_v09
#   gen cage   = age*12 ; replace cage = hh_b05b if age==.
#   zscore06 ... -> haz06/waz06/whz06/bmiz06).
# We keep the RAW reported measures (Weight kg = hh_v08, Height cm = hh_v09)
# plus the child Age_months and Sex the z-score transform needs to be
# self-describing.  The z-scores / wasting / stunting are TRANSFORMS (they
# require the WHO-2006 reference population), computed at query time, NEVER
# stored here.  Module V records no MUAC (mid-upper-arm circumference) in
# any IHS/IHPS wave, so Malawi anthropometry carries no MUAC column -- we
# store only the columns the source actually records.
#
# Age_months is years x 12 + the months beyond them (hh_b05a, hh_b05b), both
# read from the roster (Module B), joined on the wave's native HH+person id
# keys.  The .do `cage` above leaves the months out (GH #2355).  Sex is the
# roster's hh_b03 (Female/Male), normalised to F/M.  2013-14 and the 2016-17
# panel ask the age at two visits.  People measured at Visit 2 get the Visit 2
# age, others the Visit 1 age; where that one is blank, the other visit's.
# CONTENTS.org, 2026-12-23.


_SEX_TO_FM = {
    'female': 'F', 'f': 'F', '2': 'F',
    'male':   'M', 'm': 'M', '1': 'M',
}


def _norm_sex(x):
    """Roster hh_b03 label -> canonical 'F'/'M' (NaN otherwise)."""
    if pd.isna(x):
        return pd.NA
    return _SEX_TO_FM.get(str(x).strip().lower(), pd.NA)


def _anthropometry_block(health, roster, *, t,
                         hh_id_health, pid_health,
                         hh_id_roster, pid_roster,
                         weight='hh_v08', height='hh_v09',
                         i_prefix=None, age_visit2=None, measured_visit2=None):
    """Build one wave-half's reported (i, pid) anthropometry block.

    Parameters
    ----------
    health, roster : pd.DataFrame
        Raw Module V (anthropometry) and Module B (roster) frames for the
        SAME sample half (Cross_Sectional or Panel), read via get_dataframe
        with convert_categoricals=True.
    t : str -- wave id, used as the ``t`` index value.
    hh_id_health, pid_health : str
        HH-id and person-id column names in ``health``.
    hh_id_roster, pid_roster : str
        HH-id and person-id column names in ``roster`` -- these MUST resolve
        to the SAME (i, pid) the framework's household_roster feature emits
        (so anthropometry's grain aligns with household_roster).  Age/Sex
        are joined from the roster on (hh_id, pid).
    weight, height : str -- Module V measurement columns (default hh_v08/09).
    i_prefix : str | None
        Prepended to the formatted HH id (e.g. 'cs-17-' for the
        Cross_Sectional half of IHS4/IHS5), reproducing the roster
        feature's ``cs_i`` mapping so anthropometry's ``i`` aligns with
        household_roster.  The Age/Sex roster join happens on the *raw*
        formatted ids (the roster half is read with the matching prefix
        applied too, so the join is internally consistent), then the
        prefix is applied to the emitted ``i``.
    age_visit2 : (str, str) | None
        The roster's Visit 2 years and months columns, where the half has
        them.  Read for a person with no Visit 1 age at all, and for those
        ``measured_visit2`` names.
    measured_visit2 : str | None
        The roster's ``interview_status`` label of the people measured at
        Visit 2 (Panel B with two visits).  They get the Visit 2 age, or the
        Visit 1 age where that is blank.  Goes with ``age_visit2``.

    Returns
    -------
    pd.DataFrame with columns [i, pid, Weight, Height, Age_months, Sex]
    (Sex/Age from the roster join).  No MUAC column: Module V records no
    mid-upper-arm circumference in any IHS/IHPS wave.  Index reset; the
    caller concatenates halves and sets the index.
    """
    pre = (lambda s: (i_prefix + s)) if i_prefix else (lambda s: s)

    h = health.copy()
    h['i'] = h[hh_id_health].apply(format_id).map(pre)
    h['pid'] = h[pid_health].apply(format_id)
    h['Weight'] = pd.to_numeric(h[weight], errors='coerce')
    h['Height'] = pd.to_numeric(h[height], errors='coerce')
    # Module V records no mid-upper-arm circumference in any IHS/IHPS wave,
    # so Malawi anthropometry carries no MUAC column (only the columns the
    # source actually records).  Countries whose Module V has MUAC declare
    # and populate it themselves.
    h = h[['i', 'pid', 'Weight', 'Height']]

    # Keep only rows that actually carry a reported measure -- the rest of
    # Module V is the "was the person measured?" administrivia (hh_v05/06).
    h = h[h['Weight'].notna() | h['Height'].notna()]

    r = roster.copy()
    r['i'] = r[hh_id_roster].apply(format_id).map(pre)
    r['pid'] = r[pid_roster].apply(format_id)
    r['Sex'] = r['hh_b03'].apply(_norm_sex)
    years = r['hh_b05a'] if 'hh_b05a' in r.columns else pd.Series(pd.NA, index=r.index)
    months = r['hh_b05b'] if 'hh_b05b' in r.columns else pd.Series(pd.NA, index=r.index)
    r['Age_months'] = age_in_months(years, months)
    if age_visit2 is not None:
        # A missing column is a KeyError; an empty one must not pass either.
        empty = [c for c in age_visit2 if r[c].isna().all()]
        if empty:
            raise ValueError(f'Malawi {t} anthropometry: no values read for {empty}')
        later = r['interview_status'] == measured_visit2
        if not later.any():
            raise ValueError(f'Malawi {t} anthropometry: no interview_status {measured_visit2!r}')
        visit2 = age_in_months(*(r[c] for c in age_visit2))
        r['Age_months'] = first_stated_age(
            r['Age_months'].mask(later & visit2.notna()), visit2)
    r = r[['i', 'pid', 'Sex', 'Age_months']].drop_duplicates(['i', 'pid'])

    out = h.merge(r, on=['i', 'pid'], how='left')
    out['t'] = t
    return out


def assemble_anthropometry(t, pieces):
    """Combine per-half anthropometry blocks into the canonical frame.

    Parameters
    ----------
    t : str -- wave id.
    pieces : list[pd.DataFrame] -- outputs of _anthropometry_block.

    Returns
    -------
    pd.DataFrame indexed (t, i, pid) with columns Weight, Height,
    Age_months, Sex.  Reported item-level values only.
    """
    cat = pd.concat(pieces, ignore_index=True)

    # A measured individual appears once per sample half; if the same
    # (i, pid) is reported twice (e.g. CS/Panel overlap), keep the first
    # non-null measurement -- the measures are a single physical reading,
    # not additive.
    cat = cat.groupby(['t', 'i', 'pid'], as_index=False, dropna=False).agg({
        'Weight':     'first',
        'Height':     'first',
        'Age_months': 'first',
        'Sex':        'first',
    })
    out = cat.set_index(['t', 'i', 'pid'])
    assert out.index.is_unique, f"Non-unique (t,i,pid) in anthropometry {t}"
    return out


# --- plot_labor (GAP 3, plot grain) ---------------------------------------
# Item-level (t, i, plot, source) plot-labor feature for the four IHS3+/IHPS
# waves.  Source: the Module D (ag_mod_d) plot-labor block -- the SAME
# columns the World Bank cleaning code (MWI_IHPS{1-4}.do labor-days block)
# reads then collapses to per-plot total_*_labor_days / hired_labor_value.
# We keep the PRE-collapse REPORTED person-days for each of the survey's
# three labor sources (family / hired / other), as the `source` axis of the
# (t, i, plot, source) grain -- one row per (plot, source).  The
# WB total_labor_days (sum ACROSS sources), the per-source HH-level
# rollups, and hired_labor_value (median-wage valuation) are ALL
# transformations, NEVER stored columns here.
#
# Reported columns:
#   PersonDays -- reported person-days of that source on the plot.  For
#                 family labor the survey records (days x #people) per
#                 person-slot/week block, so PersonDays sums those
#                 day*count products (the WB temp_* / total_family_labor_days
#                 numerator BEFORE the across-source sum).  For hired/other
#                 the survey records day counts directly across man/woman/
#                 child categories and two visit columns, so PersonDays sums
#                 those reported day counts.
#   Wage       -- reported cash daily wage paid to HIRED labor (the mean of
#                 the reported man/woman/child daily wages that the survey
#                 recorded for that plot); NaN for family / other sources
#                 (no wage is paid).  This is the REPORTED per-day wage, NOT
#                 the median-wage valuation the WB code derives.
#
# The hired/other "person-day" columns differ by questionnaire generation:
#   IHS3 / IHPS-2013 (2010-11, 2013-14):
#     hired man  = ag_d47a + ag_d48a   wage man  = ag_d47b, ag_d48b
#     hired woman= ag_d47c + ag_d48c   wage woman= ag_d47d, ag_d48d
#     hired child= ag_d47e + ag_d48e   wage child= ag_d47f, ag_d48f
#   IHS4 / IHS5 (2016-17, 2019-20):
#     hired man  = ag_d47a1 + ag_d48a1 wage man  = ag_d47b1, ag_d48b1
#     hired woman= ag_d47a2 + ag_d48a2 wage woman= ag_d47b2, ag_d48b2
#     hired child= ag_d47a3 + ag_d48a3 wage child= ag_d47b3, ag_d48b3
# Cross-sectional households were also asked the all-activity hired block
# D46 (IHS3 ag_d46a-f; IHS4/IHS5 ag_d46a1-3 days, ag_d46b1-3 wages).  This
# helper reads only the split slots above; the wave DRIVERS admit D46 into
# them where no split report exists (split first, D46 fallback): IHS3 by its
# own D45 switch, the IHS4/IHS5 Cross_Sectional halves by construction,
# since no D45 is exported and every row there is a cross-section household
# (GH #1934).
# Other (free / exchange) labor:
#     other man  = ag_d52a + ag_d54a
#     other woman= ag_d52b + ag_d54b
#     other child= ag_d52c + ag_d54c
# for the panel halves and IHS3 (whose D50 report the driver admits by its
# D49 switch).  The IHS4/IHS5 Cross_Sectional halves export no ag_d52*/
# ag_d54* day fields; their drivers pass the halves' own D50a/b/c exchange/
# free days as `other_day_cols` instead (GH #1934, PR #1936).

def _labor_source_code_map():
    """{Preferred Label: synthetic code} for harmonize_labor_source (for
    documentation / round-trip).  The plot_labor `source` axis carries the
    Preferred Labels directly, not the codes."""
    return _malawi_code_map('harmonize_labor_source')


def _sum_products(df, pairs):
    """Row-wise Sum over a list of (weeks_col, days_per_week_col) pairs of
    weeks*days, treating absent columns / NaN as 0; the whole result is NaN
    only when EVERY contributing cell is NaN (matching Stata's
    `egen rowtotal, missing`)."""
    total = pd.Series(0.0, index=df.index)
    any_present = pd.Series(False, index=df.index)
    for dcol, ccol in pairs:
        if dcol not in df.columns or ccol not in df.columns:
            continue
        d = pd.to_numeric(df[dcol], errors='coerce')
        c = pd.to_numeric(df[ccol], errors='coerce')
        prod = d * c
        total = total + prod.fillna(0.0)
        any_present = any_present | prod.notna()
    return total.where(any_present, np.nan)


def _sum_cols(df, cols):
    """Row-wise sum over ``cols`` (absent cols skipped); NaN only when every
    present cell is NaN (Stata rowtotal-missing semantics)."""
    total = pd.Series(0.0, index=df.index)
    any_present = pd.Series(False, index=df.index)
    for col in cols:
        if col not in df.columns:
            continue
        v = pd.to_numeric(df[col], errors='coerce')
        total = total + v.fillna(0.0)
        any_present = any_present | v.notna()
    return total.where(any_present, np.nan)


def _mean_cols(df, cols):
    """Row-wise mean over the NON-null values among ``cols`` (absent cols
    skipped); NaN when every present cell is NaN.  Used for the reported
    hired daily wage across man/woman/child categories."""
    present = [c for c in cols if c in df.columns]
    if not present:
        return pd.Series(np.nan, index=df.index)
    sub = df[present].apply(lambda s: pd.to_numeric(s, errors='coerce'))
    return sub.mean(axis=1, skipna=True)


def _family_labor_pairs(df):
    """The (weeks, days per week) family-labor column pairs present in ``df``.

    One pair per member slot and activity: ag_d42 / 43 / 44 list the member
    (a), "How many weeks" (b), days per week (c) and hours per day (d), so no
    head count enters.

    Handles both questionnaire layouts:
      * IHS3/IHPS-2013: ag_d4{2,3,4}{b/c, f/g, j/k, n/o} -- four person
        slots (b*c, f*g, j*k, n*o) across the three activity blocks.
      * IHS4/IHS5: ag_d4{2,3,4}{b}{n} * ag_d4{2,3,4}{c}{n} -- one (b,c)
        weeks*days pair per member slot n (n = 1..13).
    Returns a list of (weeks_col, days_per_week_col) tuples, only those present.
    """
    pairs = []
    blocks = ('ag_d42', 'ag_d43', 'ag_d44')
    # IHS3/IHPS-2013 layout: 4 person-slots, bare suffixes.
    legacy_slots = [('b', 'c'), ('f', 'g'), ('j', 'k'), ('n', 'o')]
    legacy = [(blk + d, blk + c) for blk in blocks for d, c in legacy_slots
              if (blk + d) in df.columns and (blk + c) in df.columns]
    if legacy:
        pairs += legacy
    # IHS4/IHS5 layout: (b{n}, c{n}) weeks*days per member slot.
    for blk in blocks:
        for n in range(1, 14):
            dcol, ccol = f'{blk}b{n}', f'{blk}c{n}'
            if dcol in df.columns and ccol in df.columns:
                pairs.append((dcol, ccol))
    return pairs


def _labor_source_reference(data_path, *, script_path=None):
    """Reuse the sidecar-only identity for driver- or countries-relative paths."""
    from pathlib import Path
    from lsms_library.paths import countries_root

    path = Path(data_path)
    # The existing restricted 2016 reader takes a countries-relative literal.
    if not path.is_absolute() and path.parts and path.parts[0] == 'Malawi':
        path = countries_root() / path
    return _seed_source_reference(path, script_path=script_path)


def _plot_labor_block(df, *, hhid, plotkey, t, hired_suffix,
                      include_other=True, source_ref=None, row_positions=None,
                      other_day_cols=None):
    """Build one wave-half's reported (i, plot, source) plot-labor block.

    ``df`` is a raw Module D frame that already carries an ``hhid`` string
    column and a ``plotkey`` string column.  ``hired_suffix`` selects the
    hired-labor column naming: '' for the IHS3/IHPS-2013 a/c/e + b/d/f
    layout, '1/2/3' for the IHS4/IHS5 a1/a2/a3 + b1/b2/b3 layout.
    ``include_other`` can suppress other labor entirely. Otherwise the default
    reads split D52/D54 days. A driver can explicitly name its owned alternate
    source fields through ``other_day_cols`` (the IHS4/IHS5 XS D50 blocks).

    Returns PersonDays, Wage and the days' Derivation key (GH #2142) at
    (t, i, plot_id, source, labor_obs).
    Missing plots retain source-qualified original positions; known plots use
    unresolved_observation. No plot or worker identity is inferred. Source
    reference/positions are required only for eligible missing-plot records.
    """
    # GH1120: reuse the existing plot sentinel and physical source-row doctrine.
    # Caller positions refer to the complete raw source before eligibility.
    work = pd.DataFrame({
        'i':    df[hhid].astype('string').values,
        'plot_id': _plot_ids(df[plotkey]).values,
        '_labor_row': np.arange(len(df)),
    }, index=df.index)

    rows = []

    # --- family: PersonDays = Sum(weeks * days per week) over the member slots
    # and activities (GH #2142).
    fam_days = _sum_products(df, _family_labor_pairs(df))
    fam = work.copy()
    fam['source'] = 'family'
    fam['PersonDays'] = fam_days.values
    fam['Wage'] = np.nan
    fam['Derivation'] = line_keys(fam_days.notna(), {WEEKS_TIMES_DAYS: True}).to_numpy()
    rows.append(fam)

    # --- hired: PersonDays = Sum reported man/woman/child day counts across
    # the two visit columns; Wage = mean reported daily wage across the
    # man/woman/child categories that were recorded.
    if hired_suffix == '':
        day_cols = ['ag_d47a', 'ag_d48a', 'ag_d47c', 'ag_d48c',
                    'ag_d47e', 'ag_d48e']
        wage_cols = ['ag_d47b', 'ag_d48b', 'ag_d47d', 'ag_d48d',
                     'ag_d47f', 'ag_d48f']
    else:
        day_cols = ['ag_d47a1', 'ag_d48a1', 'ag_d47a2', 'ag_d48a2',
                    'ag_d47a3', 'ag_d48a3']
        wage_cols = ['ag_d47b1', 'ag_d48b1', 'ag_d47b2', 'ag_d48b2',
                     'ag_d47b3', 'ag_d48b3']
    hired = work.copy()
    hired['source'] = 'hired'
    hired['PersonDays'] = _sum_cols(df, day_cols).values
    hired['Wage'] = _mean_cols(df, wage_cols).values
    # A row kept for its Wage alone has no recorded day and carries no key.
    hired['Derivation'] = line_keys(hired['PersonDays'].notna(), {MEMBER_DAY_SUM: True})
    rows.append(hired)

    # --- other (free / exchange): PersonDays = Sum reported man/woman/child
    # day counts across the two visit columns; no wage.
    if include_other:
        other_cols = other_day_cols if other_day_cols is not None else (
            'ag_d52a', 'ag_d54a', 'ag_d52b', 'ag_d54b', 'ag_d52c', 'ag_d54c')
        if any(c in df.columns for c in other_cols):
            other = work.copy()
            other['source'] = 'other'
            other['PersonDays'] = _sum_cols(df, other_cols).values
            other['Wage'] = np.nan
            other['Derivation'] = line_keys(other['PersonDays'].notna(),
                                            {MEMBER_DAY_SUM: True})
            rows.append(other)

    out = pd.concat(rows, ignore_index=True)
    out['t'] = t
    # Drop rows with no reported person-days for that source on that plot
    # (the survey did not record that source -> not a real item row).
    out = out[out['PersonDays'].notna() & (out['PersonDays'] > 0)
              | (out['source'] == 'hired') & out['Wage'].notna()].copy()
    out['labor_obs'] = pd.Series('unresolved_observation', index=out.index,
                                 dtype='string')
    unknown = _is_unknown_plot(out['plot_id'])
    if unknown.any():
        if not isinstance(source_ref, str) or not source_ref.strip() or row_positions is None:
            raise ValueError('Malawi missing-plot labor requires source and original positions')
        positions = pd.Series(row_positions, dtype='Int64').reset_index(drop=True)
        if (len(positions) != len(df) or positions.isna().any()
                or positions.lt(0).any() or positions.duplicated().any()
                or any(isinstance(v, (bool, np.bool_)) for v in row_positions)):
            raise ValueError('Labor observations require unique original row positions')
        retained = positions.iloc[out.loc[unknown, '_labor_row'].to_numpy()]
        out.loc[unknown, 'labor_obs'] = (
            'row:' + source_ref + ':' + retained.astype('string')).array
    return out.drop(columns='_labor_row')


def assemble_plot_labor(t, pieces):
    """Combine per-half plot-labor blocks (_plot_labor_block) into the
    canonical plot_labor DataFrame for wave ``t``.

    Known plots retain the prior PersonDays sum and first reported Wage at
    (t, i, plot_id, source, unresolved_observation). Missing plot observations
    retain their own source-qualified labor_obs and payload/nulls, without
    pooling or borrowed wages. This does not identify distinct physical plots.
    """
    cat = pd.concat(pieces, ignore_index=True)
    cat['t'] = t
    unknown = _is_unknown_plot(cat['plot_id'])
    if 'labor_obs' not in cat.columns:
        cat['labor_obs'] = pd.Series('unresolved_observation', index=cat.index,
                                     dtype='string')
    if 'Derivation' not in cat.columns:
        cat['Derivation'] = pd.Series(pd.NA, index=cat.index, dtype='string')
    if (cat.loc[~unknown, 'labor_obs'].ne('unresolved_observation').any()
            or cat.loc[~unknown, 'labor_obs'].isna().any()):
        raise ValueError('Known Malawi labor plots require unresolved_observation')
    obs = cat.loc[unknown, 'labor_obs']
    if (obs.isna().any() or not obs.str.startswith('row:').all()):
        raise ValueError('Missing Malawi labor plots require source observations')
    keys = ['t', 'i', 'plot_id', 'source', 'labor_obs']
    native = cat.loc[unknown].set_index(keys)[['PersonDays', 'Wage', 'Derivation']]
    if not native.index.is_unique:
        raise ValueError('Malawi labor source observation grain is not unique')
    # Known plots keep the exact prior sum/first; source observations retain
    # their own nulls (including hired wage-only missing days), like input_obs.
    grp = cat.loc[~unknown].groupby(keys, as_index=False, dropna=False).agg({
        'PersonDays': 'sum',
        'Wage':       'first',
    }).set_index(keys)
    # The keys of the lines each known plot sums (GH #2142), beside the sums.
    marks = union_line_keys(cat.loc[~unknown], keys)
    assert marks.index.equals(grp.index), 'plot_labor: keys and sums are grouped differently'
    grp['Derivation'] = marks
    out = pd.concat([grp, native])
    out['Derivation'] = out['Derivation'].astype('string')
    assert out.index.is_unique, f"Non-unique (t,i,plot,source,labor_obs) in plot_labor {t}"
    return out


#: plot_labor's Module D files: {wave: [(file, household id column, id prefix,
#: plot id columns, which rows ask for all activities at once)]}.  ``None``: no
#: row; ``'switch'``: those the form's switch (D45, D49) sends there; ``'all'``: every row
#: (GH #1934).  The wave scripts read the same files.
_PLOT_LABOR_FILES = {
    '2010-11': [('Data/Full_Sample/Agriculture/ag_mod_d.dta', 'case_id', '',
                 ('ag_d00',), 'switch')],
    '2013-14': [('Data/AG_MOD_D_13.dta', 'y2_hhid', '', ('ag_d00',), None)],
    '2016-17': [('Data/Cross_Sectional/ag_mod_d.dta', 'case_id', 'cs-17-',
                 ('gardenid', 'plotid'), 'all'),
                ('Data/Panel/ag_mod_d_16.dta', 'y3_hhid', '', ('gardenid', 'plotid'), None)],
    '2019-20': [('Data/Cross_Sectional/ag_mod_d.dta', 'case_id', 'cs-19-',
                 ('gardenid', 'plotid'), 'all'),
                ('Data/Panel/ag_mod_d_19.dta', 'y4_hhid', '', ('gardenid', 'plotid'), None)],
}


def _labor_days_as_summed(raw, whole):
    """The hired and other day cells as the builder sums them.

    A form asks for all activities at once (D46 hired, D50 other) or
    non-harvest and harvest apart (D47 / D48, D52 / D54).  *whole* says which
    rows may use the first: a row does where its split cells hold no day other
    than 0 and no wage.  The other question's cells are blanked.
    """
    num = lambda cols: raw.reindex(columns=cols).apply(pd.to_numeric, errors='coerce')
    out = {}
    layout = '' if 'ag_d47a' in raw.columns else 1
    for (one, first, second), flag, days, wages in (
            ((46, 47, 48), 'ag_d45', 'ace' if layout == '' else ('a1', 'a2', 'a3'),
             'bdf' if layout == '' else ('b1', 'b2', 'b3')),
            ((50, 52, 54), 'ag_d49', 'abc', '')):
        together = num([f'ag_d{one}{x}' for x in days])
        apart = num([f'ag_d{q}{x}' for q in (first, second) for x in days])
        paid = num([f'ag_d{q}{x}' for q in (first, second) for x in wages])
        use = ~((apart.notna() & apart.ne(0)).any(axis=1) | paid.notna().any(axis=1))
        if whole is None:
            use &= False
        elif whole == 'switch':
            use &= pd.to_numeric(raw[flag], errors='coerce').eq(1)
        for col in together:
            out[f'{col}_summed'] = together[col].where(use)
        for col in apart:
            out[f'{col}_summed'] = apart[col].mask(use)
    return pd.DataFrame(out, index=raw.index)


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Malawi (GH #2142).

    One row per Module D row, indexed ``(t, i, plot_id, labor_obs)``, cells by
    their original names: the family slots' weeks and days per week (D42 / 43
    / 44) and the hired and other day and wage cells (D45 to D54).  The hired
    and other day cells come again as summed, ``<name>_summed``, blank where
    the builder uses the form's other question
    (:func:`_labor_days_as_summed`).  ``labor_obs`` names the source row of a
    plot with no recorded id, as the served rows do.
    """
    import re
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave is not None and str(wave) not in _PLOT_LABOR_FILES:
        raise KeyError(f'Malawi plot_labor has no wave {wave!r}; '
                       f'waves: {sorted(_PLOT_LABOR_FILES)}')
    layout = re.compile(r'ag_d(?:4[234][a-p](?:\d+)?|4[5-9][a-f]?[1-3]?|5[024][a-c]?)$')
    frames = []
    for w, halves in _PLOT_LABOR_FILES.items():
        if wave is not None and str(wave) != w:
            continue
        for fn, hhid, prefix, plot_cols, whole in halves:
            path = countries_root() / 'Malawi' / w / fn
            if w == '2016-17' and prefix:        # one free-text cell does not decode
                cells = [f'ag_d{q}{x}{n}' for q in (42, 43, 44) for x in 'bc' for n in range(1, 14)]
                cells += [f'ag_d{q}{x}{n}' for q in (46, 47, 48) for x in 'ab' for n in (1, 2, 3)]
                raw = read_module_d_columns(path, [hhid, *plot_cols, *cells,
                                                   'ag_d50a', 'ag_d50b', 'ag_d50c'])
            else:
                raw = get_dataframe(str(path), convert_categoricals=False)
            out = pd.concat([raw[[c for c in raw.columns if layout.match(c)]],
                             _labor_days_as_summed(raw, whole)], axis=1)
            plot = raw[plot_cols[0]].apply(format_id)
            for col in plot_cols[1:]:
                plot = plot + '_' + raw[col].apply(format_id)
            plot = _plot_ids(plot)
            row = ('row:' + _labor_source_reference(path) + ':'
                   + pd.Series(np.arange(len(raw)), index=raw.index).astype('string'))
            out.index = pd.MultiIndex.from_arrays(
                [[w] * len(raw), (prefix + raw[hhid].apply(format_id)).to_numpy(), plot.to_numpy(),
                 row.where(_is_unknown_plot(plot), 'unresolved_observation').to_numpy()],
                names=['t', 'i', 'plot_id', 'labor_obs'])
            frames.append(out)
    return pd.concat(frames)


# --- people_last7days (GAP 3, individual grain) ---------------------------
# Item-level (t, i, pid) 7-day individual time-use feature, mirroring
# Uganda's people_last7days but at the individual grain GAP_RANKING.org
# specifies (Uganda's existing feature is an HH-level Men/Women/Boys/Girls
# count; the parity target is the per-individual activity record).  Source:
# the household labor module (hh_mod_e) -- the SAME module the World Bank
# cleaning code (MWI_IHPS{1-4}.do labor block) reads to build farm_work /
# SOB_work / wage_work dummies, farm_hrs / SB_hrs / wage_hrs, the six
# ind_* industry one-hots, and working_age.  We keep the per-individual
# REPORTED record (no HH rollup):
#   farm_work  (bool) -- worked on HH agric/livestock/fishing in last 7 days
#   SOB_work   (bool) -- helped/ran a non-farm HH business in last 7 days
#   wage_work  (bool) -- worked for a wage/salary OR ganyu in last 7 days
#   farm_hrs   (float)-- hours on HH agric (+livestock/fishing where split)
#   SB_hrs     (float)-- hours on the non-farm HH business
#   wage_hrs   (float)-- hours of wage work + ganyu (the WB wage_hrs sum)
#   wage_industry (str)-- main wage-job industry on the harmonize_industry
#                         Preferred Labels (Agriculture/Fishing/Mining/
#                         Manufacturing/Construction/Services/Other), binned
#                         from hh_e20b by the WB numeric ranges; NaN where
#                         no wage job / not asked.  Replaces the six WB
#                         ind_* dummies (a per-industry dummy is then a
#                         trivial transformation).
#   working_age (bool)-- the WB working_age flag.
#
# The variable names differ by questionnaire generation:
#   IHS3 / IHPS-2013 (2010-11, 2013-14):
#     farm  = hh_e07 (single agric hours col)        -> farm_work/farm_hrs
#     SOB   = hh_e08                                  -> SOB_work/SB_hrs
#     wage  = hh_e11 (wage) + hh_e10 (ganyu)          -> wage_work/wage_hrs
#     working_age = (hh_e02 != "X")
#   IHS4 onward (2016-17, 2019-20, 2024-25):
#     farm  = hh_e07a (+ hh_e07b livestock, hh_e07c fishing) -> farm_work/hrs
#     SOB   = hh_e08 (+ hh_e09)                        -> SOB_work/SB_hrs
#     wage  = hh_e11 (wage) + hh_e10 (ganyu)           -> wage_work/wage_hrs
#     working_age = (roster age hh_b05a >= 5), NA for an unknown age.
#     The 2016-17 panel uses the Visit 2 age hh_b06_3a where hh_b05a is
#     blank, as household_roster does.
# Industry hh_e20b is omitted by the 2024-25 driver (no release dictionary).

# WB hh_e20b industry-range bins (MWI_IHPS{1-4}.do): code -> label.
def _industry_label(code_series):
    """Bin the hh_e20b 2-digit industry code into the harmonize_industry
    Preferred Label, reproducing the WB numeric ranges:
      11,12 -> Agriculture; 13 -> Fishing; 29 -> Mining;
      31-42 -> Manufacturing; 50 -> Construction; 61-96 -> Services;
      any other recorded code -> Other; missing -> NaN.
    """
    code = pd.to_numeric(code_series, errors='coerce')

    def _one(c):
        if pd.isna(c):
            return pd.NA
        c = int(c)
        if c in (11, 12):
            return 'Agriculture'
        if c == 13:
            return 'Fishing'
        if c == 29:
            return 'Mining'
        if 31 <= c <= 42:
            return 'Manufacturing'
        if c == 50:
            return 'Construction'
        if 61 <= c <= 96:
            return 'Services'
        return 'Other'

    return pd.Series([_one(c) for c in code], index=code_series.index,
                     dtype='string')


def _dummy_from_hours(series):
    """Reproduce the WB `recode (0=0)(.=.)(else=1)`: >0 -> True, ==0 ->
    False, NaN -> NA (a nullable boolean)."""
    v = pd.to_numeric(series, errors='coerce')
    out = pd.Series(pd.NA, index=v.index, dtype='boolean')
    out[v == 0] = False
    out[v > 0] = True
    return out


PARTIAL_SUM_HOURS_KEY = 'Malawi::people_last7days::partial-sum-hours'


def _hours_fields(layout):
    if layout == 'legacy':
        farm, business = ('hh_e07',), ('hh_e08',)
    else:
        farm, business = ('hh_e07a', 'hh_e07b', 'hh_e07c'), ('hh_e08', 'hh_e09')
    return {'farm_hrs': farm, 'SB_hrs': business, 'wage_hrs': ('hh_e11', 'hh_e10')}


def derive_partial_sum_hours(labor, layout):
    """Sum the answered activities, including zero. All blank stays blank."""
    groups = _hours_fields(layout)
    # Each native half must carry the questions needed to replay its sums.
    # _sum_cols permits absent columns for other tables.
    missing = [field for fields in groups.values() for field in fields if field not in labor]
    if missing:
        raise KeyError(f"Malawi Module E ({layout}) lacks hours fields {missing}")
    return pd.DataFrame({name: _sum_cols(labor, fields).astype('Float64')
                         for name, fields in groups.items()})


def _summed_hours_rows(hours, layout):
    """Both partial and complete sums qualify. A direct answer alone does not."""
    totals = [name for name, fields in _hours_fields(layout).items() if len(fields) > 1]
    return hours[totals].notna().any(axis=1)


def first_stated_age(visit1, visit2):
    """The Visit 1 age; where it is blank, the Visit 2 age; else missing.

    The IHPS asks the age at both visits (``hh_b05a``, ``hh_b06_3a``).  A
    Visit 1 answer is never replaced, and no age is worked out from the birth
    date.  ``household_roster`` serves this age, ``people_last7days.working_age``
    tests it.  ``anthropometry`` blanks the Visit 1 age of people measured at
    Visit 2 first.  CONTENTS.org, 2026-12-23.
    """
    return visit1.where(visit1.notna(), visit2)


def fill_visit_2_age(df, *, wave):
    """Roster hook of the IHPS waves that ship a Visit 2 age (GH #2023)."""
    # In a two-file block a misspelled variable arrives as a column of NaN.
    if '_age_visit2' not in df or df['_age_visit2'].isna().all():
        raise ValueError(f'Malawi {wave} household_roster: no Visit 2 age '
                         'was read (hh_b06_3a)')
    df['Age'] = first_stated_age(df['Age'], df['_age_visit2'])
    return df.drop(columns='_age_visit2')


def _people_last7days_block(labor, *, t, hhid, pid, layout,
                            i_prefix=None, roster=None,
                            roster_hhid=None, roster_pid=None,
                            roster_age_visit2=None):
    """Build one wave-half's reported (i, pid) 7-day time-use block.

    Parameters
    ----------
    labor : pd.DataFrame -- raw hh_mod_e labor module for this half
        (convert_categoricals=False so hh_e20b is numeric).
    t : str -- wave id.
    hhid, pid : str -- HH-id and person-id columns in ``labor`` (must resolve
        to the SAME (i, pid) household_roster emits, after ``i_prefix``).
    layout : 'legacy' | 'modern'
        'legacy' = IHS3/IHPS-2013 (hh_e07 single farm col, hh_e02 working
        age); 'modern' = IHS4 onward (hh_e07a/b/c, working age from roster
        age).
    i_prefix : str | None -- prepended to the formatted HH id (e.g. 'cs-17-'
        for the IHS4 Cross_Sectional half) to match household_roster.
    roster, roster_hhid, roster_pid : optional -- the Module B roster half
        (convert_categoricals=False) used to derive working_age = age>=5 in
        the 'modern' layout.  Ignored for 'legacy'.
    roster_age_visit2 : str | None -- the roster's Visit 2 age column, where the
        half has one; it is tested where ``hh_b05a`` is blank, as the roster
        serves it (``first_stated_age``).

    Returns a DataFrame [i, pid, farm_work, SOB_work, wage_work, farm_hrs,
    SB_hrs, wage_hrs, wage_industry, working_age] (index reset).
    """
    pre = (lambda s: (i_prefix + s)) if i_prefix else (lambda s: s)
    d = labor.copy()
    out = pd.DataFrame(index=d.index)
    out['i'] = d[hhid].apply(format_id).map(pre)
    out['pid'] = d[pid].apply(format_id)

    hours = derive_partial_sum_hours(d, layout)
    out['farm_work'] = _dummy_from_hours(hours['farm_hrs']).values
    out['SOB_work'] = _dummy_from_hours(hours['SB_hrs']).values
    # wage_work = worked for wage OR ganyu (either hours > 0).
    wage_dummy = _dummy_from_hours(pd.to_numeric(d.get('hh_e11'),
                                                 errors='coerce'))
    ganyu_dummy = _dummy_from_hours(pd.to_numeric(d.get('hh_e10'),
                                                  errors='coerce'))
    ww = pd.Series(pd.NA, index=d.index, dtype='boolean')
    ww[(wage_dummy == False) & (ganyu_dummy == False)] = False
    ww[(wage_dummy == True) | (ganyu_dummy == True)] = True
    out['wage_work'] = ww.values

    out[hours.columns] = hours

    if 'hh_e20b' in d.columns:
        out['wage_industry'] = _industry_label(d['hh_e20b']).values
    else:
        out['wage_industry'] = pd.Series(pd.NA, index=d.index, dtype='string')

    # working_age
    if layout == 'legacy' and 'hh_e02' in d.columns:
        wa = d['hh_e02'].astype('string').str.strip().str.upper() != 'X'
        out['working_age'] = wa.astype('boolean').values
    elif roster is not None and roster_hhid is not None:
        r = roster.copy()
        r['_i'] = r[roster_hhid].apply(format_id).map(pre)
        r['_pid'] = r[roster_pid].apply(format_id)
        # The roster must supply the age field. Within it, a missing age
        # leaves eligibility unknown instead of recording a known child.
        age = pd.to_numeric(r['hh_b05a'], errors='coerce').astype('Float64')
        if roster_age_visit2 is not None:
            visit2 = pd.to_numeric(r[roster_age_visit2], errors='coerce').astype('Float64')
            if visit2.isna().all():
                raise ValueError(f'Malawi {t} people_last7days: no Visit 2 age '
                                 f'was read ({roster_age_visit2})')
            age = first_stated_age(age, visit2)
        r['_wa'] = age.ge(5)
        key = r[['_i', '_pid', '_wa']].drop_duplicates(['_i', '_pid'])
        merged = out.merge(key, left_on=['i', 'pid'],
                           right_on=['_i', '_pid'], how='left')
        out['working_age'] = merged['_wa'].values
    else:
        out['working_age'] = pd.Series(pd.NA, index=d.index, dtype='boolean')

    out['t'] = t
    return out.reset_index(drop=True)


def assemble_people_last7days(t, pieces):
    """Combine per-half people_last7days blocks into the canonical frame.

    Returns a DataFrame indexed (t, i, pid) with the reported per-individual
    7-day columns.  A duplicate (i, pid) keeps the first reported record
    (one labor-module row per individual per half).
    """
    cat = pd.concat(pieces, ignore_index=True)
    cat = cat.groupby(['t', 'i', 'pid'], as_index=False, dropna=False).agg({
        'farm_work':     'first',
        'SOB_work':      'first',
        'wage_work':     'first',
        'farm_hrs':      'first',
        'SB_hrs':        'first',
        'wage_hrs':      'first',
        'wage_industry': 'first',
        'working_age':   'first',
    })
    out = cat.set_index(['t', 'i', 'pid'])
    layout = 'legacy' if t in ('2010-11', '2013-14') else 'modern'
    summed = _summed_hours_rows(out, layout)
    if summed.any():
        out['Derivation'] = pd.Series(PARTIAL_SUM_HOURS_KEY, index=out.index,
                                      dtype='string').where(summed)
    assert out.index.is_unique, f"Non-unique (t,i,pid) in people_last7days {t}"
    return out


# The two modules use the same sample splits, but the person identifier
# differs across releases. In particular PID is case-sensitive.
# (household, person, XS prefix, Module C, Module E)
_PLOT_HOURS_SOURCES = {
    '2010-11': (
        ('case_id', 'id_code', '', 'Full_Sample/Agriculture/ag_mod_c.dta',
         'Full_Sample/Household/hh_mod_e.dta'),
    ),
    '2013-14': (
        ('y2_hhid', 'hh_e01', '', 'AG_MOD_C_13.dta', 'HH_MOD_E_13.dta'),
    ),
    '2016-17': (
        ('case_id', 'pid', 'cs-17-', 'Cross_Sectional/ag_mod_c.dta',
         'Cross_Sectional/hh_mod_e.dta'),
        ('y3_hhid', 'id_code', '', 'Panel/ag_mod_c_16.dta', 'Panel/hh_mod_e_16.dta'),
    ),
    '2019-20': (
        ('case_id', 'PID', 'cs-19-', 'Cross_Sectional/ag_mod_c.dta',
         'Cross_Sectional/HH_MOD_E.dta'),
        ('y4_hhid', 'id_code', '', 'Panel/ag_mod_c_19.dta', 'Panel/hh_mod_e_19.dta'),
    ),
    '2024-25': (
        ('case_id', 'PID', 'cs-24-', 'Cross_Sectional/ag_mod_c.dta',
         'Cross_Sectional/hh_mod_e.dta'),
        ('y5_hhid', 'id_code', '', 'Panel/ag_mod_c_24.dta', 'Panel/hh_mod_e_24.dta'),
    ),
}


def _plot_hours_sources(wave, table):
    """Re-read C or E at native keys. Country applies updated_ids afterwards."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    if wave not in _PLOT_HOURS_SOURCES:
        raise ValueError(f'{table} is built for {sorted(_PLOT_HOURS_SOURCES)}, not {wave!r}')
    base = countries_root() / 'Malawi' / wave / 'Data'

    def read(relative):
        return get_dataframe(str(base / relative), convert_categoricals=False)

    if wave == '2024-25':
        xs, pn, refresh = _crop_2024_covers(
            read('Cross_Sectional/hh_mod_a_filt.dta'), read('Panel/hh_mod_a_filt_24.dta'),
            table=table)
        owners = {'case_id': (xs, ()), 'y5_hhid': (pn, refresh)}
    for hhid, person, prefix, c, e in _PLOT_HOURS_SOURCES[wave]:
        source = c if table == 'plot_features' else e
        raw = read(source)
        if wave == '2024-25':
            cover, omit = owners[hhid]
            raw = _crop_2024_select(raw, hhid, cover, omit=omit, prefix=prefix, table=table)
            ids = raw['hhid']
        else:
            ids = prefix + raw[hhid].map(format_id)
        if table == 'plot_features':
            if wave in ('2010-11', '2013-14'):
                plot = raw['ag_c00'].map(format_id)
            else:
                plot = raw['gardenid'].map(format_id) + '_' + raw['plotid'].map(format_id)
            raw = raw.assign(t=wave, i=ids, plot_id=plot).dropna(subset=['plot_id'])
            yield raw.set_index(['t', 'i', 'plot_id']), source
        else:
            raw = raw.assign(t=wave, i=ids, pid=raw[person].map(format_id))
            yield raw.set_index(['t', 'i', 'pid']), source


def inputs_blank_area_unit_acres(wave):
    """Return the raw estimate, unit and GPS on each keyed plot, including GPS wins."""
    pieces = []
    fields = ['ag_c04a', 'ag_c04b', 'ag_c04c']
    for raw, source in _plot_hours_sources(wave, 'plot_features'):
        hectares, _, assumed = _plot_area_estimate(raw['ag_c04a'], raw['ag_c04b'])
        # Match the first usable estimate in plot_features_for_wave before
        # filtering on its assumption. Keep that row's raw fields together.
        usable = raw[fields].assign(_assumed=assumed).loc[hectares.notna()]
        first = usable.groupby(level=['t', 'i', 'plot_id'], sort=False).head(1)
        pieces.append(first.loc[first['_assumed'], fields].assign(source=source))
    return pd.concat(pieces, verify_integrity=True)


def inputs_partial_sum_hours(wave):
    """Return the native Module E hours fields on each keyed person."""
    layout = 'legacy' if wave in ('2010-11', '2013-14') else 'modern'
    fields = [f for group in _hours_fields(layout).values() for f in group]
    pieces = []
    for raw, source in _plot_hours_sources(wave, 'people_last7days'):
        hours = derive_partial_sum_hours(raw, layout)
        pieces.append(raw.loc[_summed_hours_rows(hours, layout), fields].assign(source=source))
    return pd.concat(pieces, verify_integrity=True)


# ---- community_prices (GAP C): Community/Market Module CK reference prices --
# One REPORTED row per (cluster EA, priced item, native unit) from the
# Community questionnaire's Module CK "Reference prices of selected items"
# (codes 1-51).  v is the community EA id (== sample().v keyspace, so a
# surveyed price joins the households of that cluster), j is the item on the
# shared harmonize_price_item -> harmonize_food / harmonize_crop Preferred
# Label axis, u the native unit on the shared harmonize_price_unit -> `u`
# Preferred Label axis.  Reported columns only: the surveyed Price (MK),
# the NumberOfUnits that price refers to (the native price-per-quantity
# basis the survey gives), and Available (the in-market y/n flag).  We do
# NOT compute a per-unit price (Price / NumberOfUnits) or any cross-cluster
# median/mean -- those are transformations.  There is no household i, so
# v is NATIVE in the index (the framework's _join_v_from_sample does not
# apply).  2016-17 (IHS4) collected no Module CK -> absent for that wave.
# u is never null (GH #827): the item's fixed unit for the 17 items whose
# unit cell the form strikes out (_CK_ITEM_FIXED_UNIT), else the decoded
# unit code, else `Unknown`.  On those 17 items the form strikes the NUMBER
# OF UNITS cell too, and a PRICED row of one is served NumberOfUnits = 1, the
# registered derivation Malawi::community_prices::struck-item-one-unit
# (derive_ck_struck_one_unit; ruling @ligon 2026-10-23, the analogue of
# Niger's community_prices one-item-per-price) -- except CK33 cigarettes,
# whose bimodal prices leave the count NA (_CK_ONE_UNIT_EXCLUDED).

def _price_item_code_map():
    """{int item code 1-51: Preferred Label} for community_prices `j`."""
    return _malawi_code_map('harmonize_price_item')


def _price_unit_code_map():
    """{int unit code 1-21: Preferred Label} for community_prices `u`."""
    return _malawi_code_map('harmonize_price_unit')


# GH #827.  The Module CK form STRIKES OUT the NUMBER OF UNITS and UNIT
# CODES cells for these 17 items: a diagonal line through both cells on
# CK3, CK4, CK30-CK35, CK42, CK44-CK51 on IHS3 Community questionnaire p. 20
# (`2010-11/Documentation/IHS3.Community.Qx.FINAL.pdf`), IHPS Market
# questionnaire p. 12 ("MODULE E: PRICES", the 2013-14 list, which lacks
# CK51), and IHS5 Community questionnaire p. 20.
# The unit is not asked because the ITEM fixes it -- "Coca-Cola, Fanta
# (bottle)", "Cigarettes, Embassy (packet)", "Cost to grind 50 kg bag of
# maize", "Ganyu wage, 1 day, adult male" -- and no unit code or count is
# recorded on any of their rows in any wave or half (2010-11, 2013-14,
# 2019-20 Cross_Sectional and Panel: 0 of 28,631 served rows, 21,641 of
# them priced).  Precedent:
# Nigeria W1/W2 community prices, where "the questionnaire fixes one unit
# per item, so the per-item unit is supplied" (nigeria.py, `_W1W2_PRICE_UNIT`).
# The unit is the item's, so it is supplied on EVERY row of the item,
# available or not.  Labels transcribe the printed item text where it names
# a basis (bottle, packet, 50 kg bag, per 50 kg per kilometre, 1 day); the
# count goods whose text names none (trousers, battery, watch, hoe, panga,
# sickle, axe, bicycle, mattress, net -- "single" on CK49/CK50 is a bed size,
# not a count) are served `Piece`, Malawi's own count label (CK code 9).
# `Piece` is an INFERENCE from the struck count cell, not a transcription;
# see Malawi/_/CONTENTS.org.  NumberOfUnits is not READ here (the form
# struck that cell too, and no row records one): the 1 a priced row of these
# items is served is a construction, the registered derivation
# CK_STRUCK_ONE_UNIT, stamped by derive_ck_struck_one_unit after the collapse
# in assemble_community_prices -- on every struck item EXCEPT CK33 cigarettes
# (_CK_ONE_UNIT_EXCLUDED: bimodal packet / single-stick prices).
_CK_ITEM_FIXED_UNIT = {
    3: '50 kg Bag',            # Cost to grind 50 kg bag of maize
    4: '50 kg Bag',            # Cost to grind 50 kg bag of rice
    30: 'Piece',               # Trousers (kaunjika)
    31: 'Bottle',              # Coca-Cola, Fanta (bottle)
    32: 'Bottle',              # Carlsberg beer (bottle)
    33: 'Packet',              # Cigarettes, Embassy (packet)
    34: 'Piece',               # Battery (dry cell) for radio
    35: 'Piece',               # Watch, digital (simple), plastic
    42: '50 kg per Kilometre', # Motorized transport of crop output (per 50kg per kilometer)
    44: 'Piece',               # Hand hoe, without handle
    45: 'Piece',               # Panga
    46: 'Piece',               # Sickle
    47: 'Piece',               # Axe
    48: 'Piece',               # Bicycle
    49: 'Piece',               # Foam mattress (10 cm, single)
    50: 'Piece',               # Mosquito net (white, not treated with insecticide, single)
    51: 'Day',                 # Ganyu wage, 1 day, adult male
}


def _strip_ck(series):
    """2013-14 (IHPS) codes Module CK items as the string 'CK<n>' (CK1,
    CK22, ...).  Strip the 'CK' prefix to the bare integer 1-51 code so it
    maps through harmonize_price_item like the numeric IHS3/IHS5 codes."""
    s = series.astype('string').str.upper().str.replace('CK', '', regex=False)
    return pd.to_numeric(s, errors='coerce').astype('Int64')


def _price_block(df, *, ea_col, item_col, price_col, nunits_col, unit_col,
                 avail_col, t, strip_ck=False, v_prefix=''):
    """Reshape one Module CK price file to canonical (t, v, j, u) rows.

    All keyword args are RAW column names in ``df`` (loaded
    convert_categoricals=False so codes are numeric / 'CK<n>' strings).
    Returns a long DataFrame with columns [t, v, j, u, _item_code, Price,
    NumberOfUnits, Available] -- NO aggregation, one row per source row.

    ``u`` is never null (GH #827): an item whose form strikes out the unit
    cell gets the unit the item fixes (``_CK_ITEM_FIXED_UNIT``); on every
    other item a unit code that is blank, or on no Module CK list (codes
    outside 1-21: 2013-14's 0/22/23/25/48/50/69/200/500, 2010-11's one 23),
    is the missing-unit sentinel ``U_UNKNOWN`` -- the Malawi rule for codes
    "on no instrument's list" (CONTENTS.org, GH #1042).  A null on the
    declared ``u`` level is not served as a gap: ``local_tools.map_index``
    renames it to ``U_UNKNOWN`` on every read (GH #1234; it used to mint
    the literal ``'unit'``).

    ``NumberOfUnits`` is the RECORDED count here, NA on every struck item
    (the form strikes that cell).  The 1 a priced struck row (CK33
    cigarettes excepted) is served is added later, after the collapse, by
    ``derive_ck_struck_one_unit`` in ``assemble_community_prices``.

    ``v_prefix`` labels a cross-section half's EA as ``sample().v`` does
    (GH #1136, ruling 2026-12-11: ``v`` follows ``i``): 2019-20's
    ``Cross_Sectional/com_ck.dta`` is IHS5's community questionnaire, so its
    EAs are ``cs-19-`` EAs, the prefix that wave's ``cs_i`` gives IHS5
    households.  The IHPS half (``Panel/com_ck_19.dta``) stays bare.
    """
    from lsms_library.transformations import U_UNKNOWN

    item_map = _price_item_code_map()
    unit_map = _price_unit_code_map()

    code = (_strip_ck(df[item_col]) if strip_ck
            else pd.to_numeric(df[item_col], errors='coerce').astype('Int64'))
    j = code.map(item_map)
    j = j.astype('string').where(j.notna(), pd.NA)

    v = df[ea_col].apply(format_id).astype('string')
    if v_prefix:
        v = (v_prefix + v).where(v.notna(), pd.NA)

    if unit_col is not None and unit_col in df.columns:
        ucode = pd.to_numeric(df[unit_col], errors='coerce').astype('Int64')
        u = ucode.map(unit_map)
        u = u.astype('string').where(u.notna(), pd.NA)
    else:
        ucode = pd.Series(pd.NA, index=df.index, dtype='Int64')
        u = pd.Series(pd.NA, index=df.index, dtype='string')

    fixed = code.isin(list(_CK_ITEM_FIXED_UNIT))
    fixed = fixed.fillna(False).astype(bool)
    recorded_on_fixed = fixed & ucode.notna()
    if recorded_on_fixed.any():
        raise ValueError(
            f'community_prices {t}: {int(recorded_on_fixed.sum())} row(s) record a '
            'unit code on an item whose Module CK unit cell is struck out '
            f'(item codes {sorted(set(code[recorded_on_fixed].dropna().astype(int)))}); '
            '_CK_ITEM_FIXED_UNIT would overwrite a recorded answer -- re-check '
            'the instrument for this wave (GH #827).')
    u = u.mask(fixed, code.map(_CK_ITEM_FIXED_UNIT).astype('string'))
    u = u.mask(u.isna() & code.notna(), U_UNKNOWN)

    price = (pd.to_numeric(df[price_col], errors='coerce').astype('Float64')
             if price_col in df.columns
             else pd.Series(pd.NA, index=df.index, dtype='Float64'))

    nunits = (pd.to_numeric(df[nunits_col], errors='coerce').astype('Float64')
              if nunits_col is not None and nunits_col in df.columns
              else pd.Series(pd.NA, index=df.index, dtype='Float64'))

    if avail_col is not None and avail_col in df.columns:
        av = pd.to_numeric(df[avail_col], errors='coerce').astype('Int64')
        # 1 = Yes (available for sale), 2 = No.
        available = (av == 1).astype('boolean').where(av.notna(), pd.NA)
    else:
        available = pd.Series(pd.NA, index=df.index, dtype='boolean')

    out = pd.DataFrame({
        't':             t,
        'v':             v.values,
        'j':             j.values,
        'u':             u.values,
        '_item_code':    code.values,
        'Price':         price.values,
        'NumberOfUnits': nunits.values,
        'Available':     available.values,
    })
    # Drop rows with no item identity (item code missing) -- not a priced
    # item.  Keep rows where the item exists but Price is NaN (a reported
    # "not available"/refused price is still a legitimate item row).
    out = out[out['j'].notna() | out['_item_code'].notna()]
    return out


def assemble_community_prices(t, pieces):
    """Combine reshaped Module CK price blocks (_price_block outputs) into
    the canonical community_prices DataFrame for wave ``t``.

    Returns a DataFrame indexed (t, v, j, u) with reported columns Price,
    NumberOfUnits, Available, and ``Derivation`` (the registry key on a
    derived row, NA on a reported one).  Drops rows whose item failed to
    resolve to a Preferred Label (j NaN) -- those cannot sit on the shared j
    axis.  ``u``
    arrives non-null from _price_block (GH #827): the item's fixed unit
    where the form strikes out the unit cell, else the decoded code, else
    the missing-unit sentinel ``Unknown`` (a blank or off-list code, which
    includes every not-available row of an item whose unit IS asked -- the
    skip pattern jumps past price and unit).  The row is kept either way.
    After the collapse, ``derive_ck_struck_one_unit`` serves
    ``NumberOfUnits = 1`` on a priced struck-item row (CK33 cigarettes
    excepted) and stamps the key.
    """
    cat = pd.concat(pieces, ignore_index=True)
    cat = cat[cat['j'].notna()]

    # Collapse any exact (v, j, u) duplicates (none expected -- (ea, item)
    # is unique per wave -- but guard the index).  first() keeps the single
    # reported record.  `_item_code` rides along so the derivation below
    # tests the item CODE, not its label.
    cat = cat.groupby(['t', 'v', 'j', 'u'], as_index=False, dropna=False).agg({
        '_item_code':    'first',
        'Price':         'first',
        'NumberOfUnits': 'first',
        'Available':     'first',
    })
    # Stamped AFTER the collapse (CLAUDE.md "Derived Values", step 3).
    cat = derive_ck_struck_one_unit(cat).drop(columns=['_item_code'])

    # community_prices is a CLUSTER table -- there is no household i, the
    # natural grain is (t, v, j, u).  But the framework's
    # local_tools.map_index() (run on EVERY read path) unconditionally
    # swaps j -> i whenever a `j` index level is present and an `i` level
    # is NOT (a Malawi-legacy food_acquired inversion).  That swap would
    # rename our item level `j` to `i`, drop `j`, and then collapse the
    # table to (t, v, u).  To keep `j` intact WITHOUT touching the
    # framework, we carry a redundant `i` level (set equal to the cluster
    # v) positioned BEFORE `j`: map_index then sees i present and j after
    # i, so it does NOT swap, and the framework's _normalize_dataframe_index
    # drops the undeclared `i` level (data_scheme declares (t, v, j, u)),
    # leaving the canonical (t, v, j, u) grain.  v already present in the
    # index means _join_v_from_sample is skipped; the spurious i==v never
    # reaches the API.
    cat['i'] = cat['v']
    out = cat.set_index(['t', 'v', 'i', 'j', 'u'])
    out = out[['Price', 'NumberOfUnits', 'Available', 'Derivation']]

    chk = out.reset_index()
    assert not chk.duplicated(['t', 'v', 'j', 'u']).any(), \
        f"Non-unique (t,v,j,u) in community_prices {t}"
    assert len(out) > 0, f"community_prices {t} produced no rows"
    return out


# GH #827 ruling (@ligon, 2026-10-23): "on struck-unit items, NumberOfUnits =
# 1 as a registered derivation, consistent with Niger D2.  The form prices
# one unit of the named item."  Registry entry: Malawi/_/derivations.yml.
CK_STRUCK_ONE_UNIT = 'Malawi::community_prices::struck-item-one-unit'

#: Struck items EXCLUDED from CK_STRUCK_ONE_UNIT (ruling @ligon 2026-10-23,
#: round 2).  CK33 "Cigarettes, Embassy (packet)": its prices are bimodal --
#: about 541 of the 1,599 priced rows sit at single-cigarette prices -- so a
#: served 1 would assert "one packet" on about a third of the rows the data
#: say were priced per stick.  Its `u` stays `Packet` (the printed text, from
#: _CK_ITEM_FIXED_UNIT); its NumberOfUnits stays NA and carries no key.
_CK_ONE_UNIT_EXCLUDED = {33: 'Cigarettes, Embassy (packet): prices bimodal, '
                             'packet vs single cigarette'}


def derive_ck_struck_one_unit(df):
    """``NumberOfUnits = 1`` on a PRICED row of a struck Module CK item,
    stamped with the registry key ``CK_STRUCK_ONE_UNIT`` in ``Derivation``.

    On the 17 items of ``_CK_ITEM_FIXED_UNIT`` the form strikes out both the
    NUMBER OF UNITS and the UNIT CODES cells (IHS3 Community p. 20, IHPS
    Market p. 12, IHS5 Community p. 20): the item text names the unit
    ("Coca-Cola, Fanta (bottle)", "Ganyu wage, 1 day, adult male") and the
    price asked is the price of one of it.  No held file records a count on
    any of their rows, so the 1 is a construction from the form, not an
    answer, and the row carries the key.

    Target rows: item code in ``_CK_ITEM_FIXED_UNIT`` and NOT in
    ``_CK_ONE_UNIT_EXCLUDED`` (CK33 cigarettes, whose prices are bimodal
    packet / single stick), ``Price`` recorded (not NA; a recorded 0 counts --
    six 2019-20 mosquito-net rows), and ``NumberOfUnits`` NA.  A recorded
    count is never overwritten.  A row with
    no price gets no count: a count says what quantity a price refers to, and
    Niger's ``one-item-per-price`` (the precedent) stamps only rows that carry
    a price -- its reshape serves no unpriced row.  Unit-asked items are
    untouched.

    Takes a frame with ``_item_code`` (the bare 1-51 code), ``Price`` and
    ``NumberOfUnits`` -- the collapsed frame inside
    ``assemble_community_prices``, or a ``_price_block`` output -- and returns
    a copy with ``Derivation`` added (the key on a target row, NA elsewhere).
    No options; the raw rows are ``inputs_community_prices_struck_one_unit``.
    """
    if 'Derivation' in df.columns:
        raise ValueError('derive_ck_struck_one_unit: the frame already carries '
                         'a Derivation column; combine keys explicitly')
    out = df.copy()
    code = pd.to_numeric(out['_item_code'], errors='coerce').astype('Int64')
    struck = code.isin(list(_CK_ITEM_FIXED_UNIT)).fillna(False).astype(bool)
    struck &= ~code.isin(list(_CK_ONE_UNIT_EXCLUDED)).fillna(False).astype(bool)
    nunits = out['NumberOfUnits'].astype('Float64')
    target = struck & out['Price'].notna() & nunits.isna()
    out['NumberOfUnits'] = nunits.mask(target, 1.0)
    out['Derivation'] = pd.Series(pd.NA, index=out.index,
                                  dtype='string').mask(target, CK_STRUCK_ONE_UNIT)
    return out


#: The Module CK price file(s) per wave, read exactly as the wave scripts
#: (``<wave>/_/community_prices.py``) read them: the path under
#: ``<wave>/Data/``, the ``_price_block`` column keywords, and whether the
#: item code is the 'CK<n>' string (2013-14).  Used by the registry
#: ``inputs`` callable; the data-gated #827 test checks it joins the
#: served rows.
_CK_PRICE_SOURCES = {
    '2010-11': [('Full_Sample/Community/com_ck.dta',
                 dict(ea_col='ea_id', item_col='com_ck00a', price_col='com_ck00b1',
                      nunits_col='com_ck00b2', unit_col='com_ck00b3',
                      avail_col='com_ck00c'), False)],
    '2013-14': [('COM_MOD_K_13.dta',
                 dict(ea_col='ea_id', item_col='com_ck00a', price_col='com_ck00b1',
                      nunits_col='com_ck00b2', unit_col='com_ck00b3',
                      avail_col='com_ck00c'), True)],
    # GH #1136: the IHS5 (Cross_Sectional) half's EAs are `cs-19-` EAs, as in
    # the wave script; the IHPS half stays bare.
    '2019-20': [(rel, dict(ea_col='ea_id', item_col='com_ck00a', price_col='ckb',
                           nunits_col='ckc', unit_col='ckd', avail_col='cka',
                           v_prefix=v_prefix), False)
                for rel, v_prefix in (('Cross_Sectional/com_ck.dta', 'cs-19-'),
                                      ('Panel/com_ck_19.dta', ''))],
}


def inputs_community_prices_struck_one_unit(wave):
    """The registry ``inputs`` callable for ``CK_STRUCK_ONE_UNIT``: the raw
    Module CK rows behind every served row that carries the key, one source
    row per served row, under the ORIGINAL variable names (2010-11 / 2013-14
    ``ea_id, com_ck00a, com_ck00c, com_ck00b1, com_ck00b2, com_ck00b3``;
    2019-20 ``ea_id, com_ck00a, cka, ckb, ckc, ckd``) plus ``source_file``
    (the file under ``<wave>/Data/``; 2019-20 has two halves).  Indexed by
    the served ``(t, v, j, u)``, computed by the build's own
    ``_price_block``, so each stamped row finds the record it came from.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave not in _CK_PRICE_SOURCES:
        raise ValueError(f'community_prices Module CK is read for '
                         f'{sorted(_CK_PRICE_SOURCES)}, not {wave!r}')
    data = countries_root() / 'Malawi' / wave / 'Data'
    frames = []
    for rel, cols, strip_ck in _CK_PRICE_SOURCES[wave]:
        raw = get_dataframe(str(data / rel),
                            convert_categoricals=False).reset_index(drop=True)
        block = derive_ck_struck_one_unit(
            _price_block(raw, t=wave, strip_ck=strip_ck, **cols))
        hit = block[(block['Derivation'] == CK_STRUCK_ONE_UNIT).fillna(False)
                    & block['j'].notna()]
        rows = raw.loc[hit.index].copy()
        # _price_block keeps the source row's position as its index; check it.
        recorded = pd.to_numeric(rows[cols['price_col']], errors='coerce')
        assert recorded.astype('Float64').equals(hit['Price'].astype('Float64')), \
            f'{wave} {rel}: inputs rows do not align with _price_block'
        rows['source_file'] = rel
        for k in ('t', 'v', 'j', 'u'):
            rows[k] = hit[k].values
        frames.append(rows)
    out = pd.concat(frames, ignore_index=True)
    return out.set_index(['t', 'v', 'j', 'u'])


# --- cluster_features: IHPS panel coordinates (GH #1260) -------------------
# ONE implementation of the rule, called by a thin `cluster_features` hook in
# each IHPS wave's `_/mapping.py` (2013-14, 2016-17, 2019-20); each wave's
# own measurements are in its mapping.py and in CONTENTS.org (GH #1260).  The
# name is deliberately NOT `cluster_features`: every callable here is a
# country-level formatting function, and one called `cluster_features` would
# run as the table's df_edit hook in 2004-05 and 2010-11 too.
#
# IHPS (the Integrated Household Panel Survey) gives each panel household its
# CURRENT, displaced location and tracks movers, so a panel EA's households
# can sit hundreds of km apart.  The households still at their baseline (IHS3
# 2010) location -- `dist_to_IHS3location` <= 1 km on the panel cover, which in
# 2019-20 selects its zeros and means under about 5 km (GH #2291) --
# share EXACTLY ONE coordinate per EA: the EA's displaced fix.  It is the same
# coordinate in every IHPS round (2013-14, 2016-17, 2019-20, for the 102 EAs
# of the long-term panel) and equals the EA's 2010-11 coordinate (all 204 IHPS
# 2013 EAs).  It does NOT carry over to an independent cross-section that
# draws the same EA again: IHS4 / IHS5 displace their own households, so such
# an EA carries that survey's own fix (CONTENTS.org, GH #1260).
#
# The hook keeps every panel coordinate that IS that fix (movers who sit on
# it included), blanks the rest -- judged by coordinate, not by the distance
# alone, because the distance only finds the fix -- and puts each EA's
# stayers first, so the grain collapse (country.most_complete_row, which
# breaks ties by order) takes a stayer's Region / District / Rural.
# Coordinates are blanked, never rows dropped.
#
# FAILS CLOSED.  A panel household (id NNNN-NNN, the y{2,3,4}_hhid shape)
# whose status is null means the distance variable did not arrive -- renamed
# upstream, which a two-file `file:` list's missing_ok turns into an all-NaN
# column -- and serving every panel coordinate, movers included, would be the
# silent result.  So it raises, as does a status on a non-panel id and
# stayers that disagree.

IHPS_STAYER_KM = 1.0
IHPS_STATUS = '_ihps_baseline_status'
IHPS_PANEL_ID = r'\d{4}-\d{3}'


def ihps_baseline_status(row):
    """'stayer' / 'moved' / 'unrecorded' from `dist_to_IHS3location` (km).

    The ``mapping:`` each IHPS wave's ``data_info.yml`` applies to the panel
    cover's distance.  A STRING on purpose: a numeric sentinel for
    "unrecorded" (+inf) is rewritten to NaN by grab_data's >1e99
    missing-value rule.  Only panel rows carry a status (2016-17 / 2019-20
    read it through the panel cover's file override, so cross-sectional rows
    carry NaN; in 2013-14 every household is a panel household).  A null
    status on a panel row is therefore never "unrecorded" -- it is a missing
    column, and the hook refuses it.
    """
    x = row.iloc[0]
    if pd.isna(x):
        return 'unrecorded'
    return 'stayer' if float(x) <= IHPS_STAYER_KM else 'moved'


def ihps_panel_cluster_features(df, *, status_source):
    """Keep only panel coordinates that are their EA's fix (GH #1260).

    Per panel EA, the stayers' single coordinate is the EA fix; a panel
    household's coordinate is kept iff it equals that fix.  Stayers' rows
    are moved first, so the collapse takes a stayer's Region / District /
    Rural.  Cross-sectional rows keep their values.  Drops the
    ``IHPS_STATUS`` helper column.

    ``status_source`` says where the calling wave's ``data_info.yml`` reads
    the status column from (it differs by wave); it is used only in the
    error raised when that column is missing.

    Raises ``RuntimeError`` if the status column is missing, a panel
    household has no status, a non-panel household has one, or an EA's
    stayers disagree.
    """
    if IHPS_STATUS not in df.columns:
        raise RuntimeError(
            f"Malawi cluster_features: the `{IHPS_STATUS}` column is missing, "
            f"so movers cannot be told from stayers (GH #1260).  This wave "
            f"reads it from {status_source}; check that entry in its "
            f"data_info.yml.")
    status = df.pop(IHPS_STATUS)
    ids = pd.Series(df.index.get_level_values('i'), dtype='string')
    panel = ids.str.fullmatch(IHPS_PANEL_ID).fillna(False).to_numpy(dtype=bool)
    known = status.notna().to_numpy()
    if (panel & ~known).any():
        raise RuntimeError(
            f"Malawi cluster_features: {int((panel & ~known).sum())} of "
            f"{int(panel.sum())} panel households have NO baseline status -- "
            f"the panel cover's dist_to_IHS3location did not arrive (renamed or "
            f"misspelled?), and without it movers' locations would be served "
            f"as their EA's (GH #1260).")
    if (~panel & known).any():
        raise RuntimeError(
            f"Malawi cluster_features: {int((~panel & known).sum())} "
            f"households carry a baseline status but not a panel id "
            f"(NNNN-NNN) -- the panel id shape changed (GH #1260).")
    if not {'Latitude', 'Longitude'} <= set(df.columns):
        return df
    coords = ['Latitude', 'Longitude']
    xy = pd.DataFrame({
        'v': df.index.get_level_values('v').astype(str),
        'lat': df['Latitude'].to_numpy(dtype=float),
        'lon': df['Longitude'].to_numpy(dtype=float)})
    stayer = (panel & status.eq('stayer').fillna(False).to_numpy(dtype=bool)
              & xy['lat'].notna().to_numpy() & xy['lon'].notna().to_numpy())
    fix = xy[stayer].drop_duplicates()
    if fix['v'].duplicated().any():
        raise RuntimeError(
            f"Malawi cluster_features: the stayers of "
            f"{int(fix['v'].duplicated().sum())} panel EA(s) disagree on the "
            f"EA coordinate, so there is no single EA fix to keep (GH #1260).")
    fix = fix.set_index('v')
    at_fix = ((xy['lat'].to_numpy() == fix['lat'].reindex(xy['v']).to_numpy())
              & (xy['lon'].to_numpy() == fix['lon'].reindex(xy['v']).to_numpy()))
    df.loc[panel & ~at_fix, coords] = np.nan
    # A mover sitting on the fix keeps its coordinate, so its row is as
    # complete as a stayer's -- but its Region / District / Rural describe
    # where it lives now.  The grain collapse keeps the most complete row and
    # breaks ties by ORDER (country.most_complete_row), so put each panel
    # EA's stayers first: the cluster then takes a stayer's attributes.
    is_stayer = panel & status.eq('stayer').fillna(False).to_numpy(dtype=bool)
    return df.iloc[np.argsort(~is_stayer, kind='stable')]


# ---------------------------------------------------------------------------
# The IHPS design stratum, carried forward by baseline EA (GH #1577 ruling
# A (a), @ligon 2026-12-12)
# ---------------------------------------------------------------------------
# The IHPS sample was drawn in 2010 for six strata, region x urban/rural, and
# the 2016 and 2019 rounds kept that stratification over the 102 EAs they
# retained (IHPS 2016 BID, sample design; IHPS 2024 BID, sample design and
# Table 3.1).  Only two panel covers ship the stratum: 2013-14's `stratum`
# ('North - Urban' ...) and 2024-25's `strata`.  The 2016-17 and 2019-20
# covers ship none, so their panel rows take the 2013-14 `stratum` of their
# own DRAW EA: the first 8 digits of `case_id`, the household's IHS3 (2010)
# id, which is the baseline EA + household number.  For the IHPS that is the
# EA `ea_id` names too, movers and split-offs included (IHPS 2016 BID pp.
# 28-29) -- on 4,000 of 4,000 2013-14 rows, 2,508 of 2,508 2016-17 rows and
# 3,177 of 3,178 2019-20 rows (pool run mwa-measure5-2).  The one exception
# is household 312011040112, whose released 2019-20 `ea_id` is 31441389 (a
# Zomba City EA, 'South - Urban') where its draw EA, its 2013-14 and 2016-17
# EA and its two split-off siblings' 2019-20 EA are all 31201104
# ('South - Rural').  By ruling (@ligon 2026-12-12, "Fix v and stratum")
# that row is served the draw EA as `v`, a registered correction
# (`IHPS_V_KEY`), and its stratum is the draw EA's.  The rule, not the id:
# `v` = the draw EA wherever the released `ea_id` differs, and the hook
# refuses unless the corrected households are exactly the ones named in
# `IHPS_V_CORRECTIONS[wave]` -- an identity check, not a count, so a
# re-release that fixed this household and mis-released another is refused.
#
# Two registered derivations (`_/derivations.yml`): every panel row carries
# `IHPS_STRATUM_KEY` in `Derivation`, and a row whose `v` was corrected
# carries `IHPS_V_KEY` beside it (`derivations.MULTI_SEP`).  Cross-section
# rows keep the recorded district and carry no key.  The wave hooks are thin callers in
# 2016-17/_/mapping.py and 2019-20/_/mapping.py (`sample`); each wave's
# data_info.yml declares the 2013-14 cover in its `sample` block, so the
# cover's sidecar is in the table's input hash, and adds `case_id` to its
# Panel-file override as the helper column `IHPS_CASE_ID`, which the hook
# drops.  `cluster_features` keeps the released `ea_id` (not corrected).
#
# FAILS CLOSED.  A panel row whose draw EA has no 2013-14 stratum, or whose
# EA's 2013-14 households carry two (or a missing one), raises
# `IhpsStratumError`: there is no fallback (ruling A (a)'s STOP).  So does a
# panel `case_id` that is not 12 digits, and a set of corrected households
# other than the one asserted for the wave.  Measured 2026-12-12: no panel row
# lacks a stratum; all 204 2013-14 EAs carry exactly one stratum and the 102
# panel EAs of each wave (draw EAs) are among them; every panel `case_id` is
# 12 digits.
#
# The names are deliberately NOT `sample` / `strata`: every callable here is
# a country-level formatting function (see the GH #1260 note above).

IHPS_STRATUM_KEY = 'Malawi::sample::ihps-stratum-by-baseline-ea'
IHPS_BASELINE_COVER = '2013-14/Data/HH_MOD_A_FILT_13.dta'
IHPS_STRATUM_COVERS = {'2016-17': ('Panel/hh_mod_a_filt_16.dta', 'y3_hhid'),
                       '2019-20': ('Panel/hh_mod_a_filt_19.dta', 'y4_hhid')}
IHPS_V_KEY = 'Malawi::sample::ihps-v-draw-ea'
#: The helper column each wave's Panel-file override reads from `case_id`.
IHPS_CASE_ID = '_ihps_case_id'
#: The households whose released `ea_id` is not their draw EA, per wave, as
#: `(case_id, panel id)` pairs (measured 2026-12-12, pool run mwa-measure5-2).
#: The panel id is the wave's own `y3_hhid` / `y4_hhid`, the `i` the hook
#: sees (before `id_walk`), and it is what makes the pair unambiguous: a
#: `case_id` is shared by a household and its split-offs -- 312011040112 is
#: also 2198-001's and 2198-002's -- so a `case_id` alone cannot say WHICH
#: household was corrected.  Any other set raises, extra or missing alike.
IHPS_V_CORRECTIONS = {'2016-17': frozenset(),
                      '2019-20': frozenset({('312011040112', '2197-001')})}


class IhpsStratumError(Exception):
    """A panel row's draw EA has no single 2013-14 stratum, its ``case_id``
    names no EA, or the households whose ``v`` is corrected are not the
    asserted ones (GH #1577).

    An ``Exception`` subclass, not a ``ValueError``, like
    ``RefreshCoverGenerationError``: the refusal is the result, and nothing
    may read it as an absent or incomplete table.  Messages carry counts and
    EA ids; only the correction guard names households, as ``(case_id,
    panel id)`` pairs, because which household moved is what it checks.
    """


def ihps_baseline_strata(country_dir):
    """``{ea_id: (stratum, ...)}``: the distinct 2013-14 strata of each EA.

    Read from the IHPS 2013 cover (``IHPS_BASELINE_COVER`` under
    *country_dir*) through ``get_dataframe``, so a label is the file's value
    label, exactly as 2013-14's ``sample`` serves it.  A missing label
    counts as a distinct value, so an EA is usable only when its tuple has
    one non-missing element.  Ids go through ``format_id``.
    """
    from pathlib import Path
    from lsms_library import local_tools

    cover = local_tools.get_dataframe(str(Path(country_dir) / IHPS_BASELINE_COVER))
    missing = [c for c in ('ea_id', 'stratum') if c not in cover.columns]
    if missing:
        raise IhpsStratumError(
            f"Malawi sample: the IHPS 2013 cover {IHPS_BASELINE_COVER} has no "
            f"{missing} (GH #1577).")
    frame = pd.DataFrame({'ea': cover['ea_id'].map(format_id),
                          'stratum': cover['stratum'].astype('string')})
    if frame['ea'].isna().any():
        raise IhpsStratumError(
            f"Malawi sample: {int(frame['ea'].isna().sum())} households of "
            f"{IHPS_BASELINE_COVER} have no ea_id (GH #1577).")
    out = {}
    for ea, group in frame.groupby('ea', sort=True)['stratum']:
        labels = set(group.dropna())
        out[ea] = tuple(sorted(labels)) + ((pd.NA,) if group.isna().any() else ())
    return out


def _single_stratum(labels):
    return len(labels) == 1 and not pd.isna(labels[0])


def derive_ihps_stratum_by_baseline_ea(ea_id, strata_by_ea):
    """The 2013-14 stratum of one draw EA (``IHPS_STRATUM_KEY``).

    *strata_by_ea* is :func:`ihps_baseline_strata`.  Returns the EA's one
    label; raises ``IhpsStratumError`` when the EA has none, two, or a
    missing one.  No options, by design (``SkunkWorks/derived_values.org``).
    """
    ea = format_id(ea_id)
    labels = strata_by_ea.get(ea, ()) if ea is not None else ()
    if not _single_stratum(labels):
        raise IhpsStratumError(
            f"Malawi sample: baseline EA {ea!r} has 2013-14 strata "
            f"{list(labels)}, not one (GH #1577 ruling A (a)).")
    return labels[0]


def derive_ihps_v_draw_ea(case_id):
    """The draw EA of one IHPS household: the first 8 digits of ``case_id``.

    ``case_id`` is the household's IHS3 (2010) id, its baseline EA + a 4-digit
    household number.  Served as ``v`` where the released ``ea_id`` differs
    (``IHPS_V_KEY``) and used as the stratum key on every panel row.  Raises
    ``IhpsStratumError`` when ``case_id`` is not 12 digits.  No options.
    """
    cid = format_id(case_id)
    if cid is None or pd.isna(cid) or not (len(str(cid)) == 12 and str(cid).isdigit()):
        raise IhpsStratumError(
            "Malawi sample: an IHPS case_id is not a 12-digit IHS3 id "
            "(GH #1577).")
    return str(cid)[:8]


def carry_ihps_stratum(df, *, country_dir):
    """The 2016-17 / 2019-20 ``sample`` hook (GH #1577).

    On the rows whose ``SampleComponent`` is ``'IHPS'``: the draw EA is
    :func:`derive_ihps_v_draw_ea` of the helper column ``IHPS_CASE_ID``;
    where it differs from the released ``ea_id`` (the YAML's bare ``v``),
    ``v`` becomes the draw EA and the row gets ``IHPS_V_KEY``, and the
    ``(case_id, i)`` pairs of those rows must be exactly
    ``IHPS_V_CORRECTIONS[t]``; ``strata`` becomes
    :func:`derive_ihps_stratum_by_baseline_ea` of the draw EA and the row gets
    ``IHPS_STRATUM_KEY``.  Two keys on a row are joined by
    ``derivations.MULTI_SEP``.  Every other row keeps its values, with
    ``Derivation`` missing.  The helper column is dropped.  Raises
    ``IhpsStratumError`` when a column is missing, the frame is not one known
    wave, a component is unknown, a panel ``v`` is missing or carries a
    cross-section prefix, a panel ``case_id`` is not 12 digits or a
    cross-section row carries one, the corrected households differ from the
    asserted ones (the message names the extra and the missing), or any panel
    row's draw EA has no single 2013-14 stratum; the message counts every
    such row and names the EAs.
    """
    missing = [c for c in ('SampleComponent', 'v', 'strata', IHPS_CASE_ID)
               if c not in df.columns]
    if missing:
        raise IhpsStratumError(f"Malawi sample: no {missing} column for the "
                               "IHPS stratum hook (GH #1577).")
    names = list(df.index.names or [])
    waves = (sorted(set(df.index.get_level_values('t').astype(str)))
             if 't' in names and 'i' in names else [])
    if len(waves) != 1 or waves[0] not in IHPS_V_CORRECTIONS:
        raise IhpsStratumError(
            f"Malawi sample: the IHPS stratum hook needs an `i` level and one "
            f"wave of {sorted(IHPS_V_CORRECTIONS)} in the `t` level, got "
            f"{waves} (GH #1577).")
    wave = waves[0]
    component = df['SampleComponent'].astype('string')
    unknown = ~component.isin(['IHS', 'IHPS']).fillna(False).to_numpy(dtype=bool)
    if unknown.any():
        raise IhpsStratumError(
            f"Malawi sample: {int(unknown.sum())} rows have a SampleComponent "
            f"other than 'IHS' / 'IHPS' (GH #1577).")
    panel = component.eq('IHPS').fillna(False).to_numpy(dtype=bool)
    ea = df['v'].map(format_id).astype('string')
    bad_v = panel & (ea.isna() | ea.str.startswith('cs-').fillna(False)).to_numpy(dtype=bool)
    if bad_v.any():
        raise IhpsStratumError(
            f"Malawi sample: {int(bad_v.sum())} IHPS rows have no bare baseline "
            "ea_id in `v` (GH #1577).")
    case = df[IHPS_CASE_ID]
    stray = ~panel & case.notna().to_numpy(dtype=bool)
    if stray.any():
        raise IhpsStratumError(
            f"Malawi sample: {int(stray.sum())} cross-section rows carry the "
            f"Panel-only {IHPS_CASE_ID} helper (GH #1577).")
    draw = pd.Series(pd.NA, index=df.index, dtype='string')
    draw[panel] = [derive_ihps_v_draw_ea(c) for c in case[panel]]
    moved = panel & draw.ne(ea).fillna(False).to_numpy(dtype=bool)
    hhids = df.index.get_level_values('i').map(format_id)
    got = frozenset((str(format_id(c)), str(h))
                    for c, h in zip(case[moved], hhids[moved]))
    want = IHPS_V_CORRECTIONS[wave]
    if got != want:
        raise IhpsStratumError(
            f"Malawi sample: the IHPS rows of {wave} whose ea_id is not their "
            f"case_id's EA are not the households measured (GH #1577 ruling "
            f"\"Fix v and stratum\"); (case_id, panel id) pairs not asserted: "
            f"{sorted(got - want)}, asserted but not found: "
            f"{sorted(want - got)}.  Re-measure before serving.")
    strata_by_ea = ihps_baseline_strata(country_dir)
    panel_ea = draw[panel]
    unusable = sorted({e for e in panel_ea
                       if not _single_stratum(strata_by_ea.get(e, ()))})
    if unusable:
        rows = int(panel_ea.isin(unusable).sum())
        detail = {e: list(strata_by_ea.get(e, ())) for e in unusable[:10]}
        raise IhpsStratumError(
            f"Malawi sample: {rows} IHPS rows in {len(unusable)} draw EAs "
            f"have no single 2013-14 stratum: {detail} (GH #1577 ruling A (a): "
            "no fallback).")
    out = df.drop(columns=[IHPS_CASE_ID])
    if moved.any():
        out.loc[moved, 'v'] = draw[moved].astype(object).to_numpy()
    if isinstance(out['strata'].dtype, pd.CategoricalDtype):
        out['strata'] = out['strata'].astype(object)
    out.loc[panel, 'strata'] = [derive_ihps_stratum_by_baseline_ea(e, strata_by_ea)
                                for e in panel_ea]
    derivation = pd.Series(pd.NA, index=out.index, dtype='string')
    derivation[panel] = IHPS_STRATUM_KEY
    out['Derivation'] = union_derivation_key(derivation, moved, IHPS_V_KEY)
    return out


def _ihps_panel_cover(wave):
    """``(country_dir, i, case_id, ea_id, draw EAs)`` of *wave*'s IHPS panel cover."""
    from lsms_library import local_tools
    from lsms_library.paths import countries_root

    country_dir = countries_root() / 'Malawi'
    member, key = IHPS_STRATUM_COVERS[wave]
    cover = local_tools.get_dataframe(str(country_dir / wave / 'Data' / member))
    return (country_dir, cover[key].map(format_id), cover['case_id'].map(format_id),
            cover['ea_id'].map(format_id),
            [derive_ihps_v_draw_ea(c) for c in cover['case_id']])


def inputs_ihps_stratum_by_baseline_ea(wave):
    """The registry ``inputs`` callable: one row per IHPS household of *wave*.

    Index ``(t, i)``, ``i`` the raw panel id (``y3_hhid`` / ``y4_hhid``
    through ``format_id``, as ``sample`` builds it);
    ``Country.derivation_inputs`` re-keys it through ``updated_ids``.
    Columns, under their source names: ``case_id`` and ``ea_id`` from the
    wave's panel cover and ``stratum``, the one label
    ``HH_MOD_A_FILT_13.dta`` gives the households of the draw EA (the first 8
    digits of ``case_id``).
    """
    country_dir, i, case, ea, draw = _ihps_panel_cover(wave)
    strata_by_ea = ihps_baseline_strata(country_dir)
    out = pd.DataFrame({'t': wave, 'i': i, 'case_id': case, 'ea_id': ea,
                        'stratum': [derive_ihps_stratum_by_baseline_ea(e, strata_by_ea)
                                    for e in draw]})
    return out.set_index(['t', 'i'])


def inputs_ihps_v_draw_ea(wave):
    """The registry ``inputs`` callable for ``IHPS_V_KEY``: the IHPS rows of
    *wave* whose released ``ea_id`` is not the EA in their ``case_id``.

    Index ``(t, i)`` as in :func:`inputs_ihps_stratum_by_baseline_ea`;
    columns ``case_id`` and ``ea_id`` under their source names.
    """
    _, i, case, ea, draw = _ihps_panel_cover(wave)
    out = pd.DataFrame({'t': wave, 'i': i, 'case_id': case, 'ea_id': ea})
    keep = (pd.Series(draw, index=out.index) != ea).to_numpy(dtype=bool)
    return out[keep].set_index(['t', 'i'])


# 2024 food/sample identity dependencies (GH #1275).
CS_24 = "cs-24-"

def ihps24_refreshed():
    """``{y5_hhid: IHS6 case_id}`` of the IHPS 2024 refreshment households.

    IHPS 2024 is a retained half and a refreshment half; the refreshment EAs
    are a subsample of IHS6's second-quarter EAs and their households are the
    same interviews (``ihps_bid.pdf`` section 3.1.2).  They are the rows of the
    Panel cover with a blank ``y4_hhid``, and that file's ``case_id`` holds
    their IHS6 ``case_id`` where it holds the IHS3 baseline id for the retained
    half.  Read from the cover so that the set follows the release.
    """
    from lsms_library.local_tools import cached_file_hash
    from lsms_library.paths import countries_root

    cover = countries_root() / 'Malawi/2024-25/Data/Panel/hh_mod_a_filt_24.dta'
    generation = cached_file_hash(cover.with_suffix('.dta.dvc'))
    # A Wave rebuild can see a new sidecar at the same root. Without a
    # readable sidecar, just use the normal reader without memoizing it.
    if generation is None:
        return _ihps24_refreshed.__wrapped__(str(cover), generation)
    return _ihps24_refreshed(str(cover), generation)

class RefreshCoverGenerationError(Exception):
    """The cover was unstable; legacy fallbacks must not serve partial data."""


def _refresh_pointer_identity(pointer):
    try:
        stat = pointer.stat()
    except OSError:
        return None
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


@functools.lru_cache(maxsize=2)
def _ihps24_refreshed(cover_path, generation):
    from pathlib import Path
    from lsms_library.local_tools import cached_file_hash, get_dataframe

    if generation is not None:
        pointer = Path(cover_path).with_suffix('.dta.dvc')
        identity = _refresh_pointer_identity(pointer)
        if identity is None or cached_file_hash(pointer) != generation:
            raise RefreshCoverGenerationError(
                'Malawi 2024-25 IHPS cover pointer changed before refresh ownership read')

    cover = get_dataframe(cover_path)
    # #1288 ledger §§2,4: a changed inode or ctime can expose a replacement
    # and restore even when the pointer bytes and mtime match again. Raise
    # on this cache miss before lru_cache can admit the wrong map.
    if generation is not None and (cached_file_hash(pointer) != generation
                                   or _refresh_pointer_identity(pointer) != identity):
        raise RefreshCoverGenerationError(
            'Malawi 2024-25 IHPS cover pointer changed during refresh ownership read')
    blank = cover['y4_hhid'].map(format_id).isna()
    return dict(zip(cover.loc[blank, 'y5_hhid'].map(format_id),
                    cover.loc[blank, 'case_id'].map(format_id)))

def drop_ihps24_refreshed(df, column=None):
    """Drop the Panel copy of the refreshment households' rows.

    ``column`` names the id column of a raw Panel module; without it ``df`` is
    a stacked wave frame with an ``i`` index level, where IHS6 rows carry the
    ``cs-24-`` prefix and so cannot match a ``y5_hhid``.
    """
    ids = (df[column].map(format_id) if column
           else df.index.get_level_values('i'))
    return df[~pd.Index(ids).isin(list(ihps24_refreshed()))]
