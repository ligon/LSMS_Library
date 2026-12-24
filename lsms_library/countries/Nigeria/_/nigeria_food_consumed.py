"""Nigeria ``food_consumed``: food eaten in seven days, by source (issue 2352).

The food section of both visits of waves 3 to 5 asks whether the household ate each
listed item in the past 7 days (Q1), how much in total (Q2), and how much of that came
from purchases, own production, and gifts and other sources.  A row is one source with a
positive amount.  A No has no row.

``s='purchased'`` is the amount EATEN from purchases.  ``food_acquired`` serves another
question there, the amount BOUGHT (W3 Q3; W4 Q9 and W5 Q7, the last purchase in 30
days), with its own unit and factor, which this module does not read.  Its ``produced``
and ``inkind`` rows are these answers.

Each wave's ``mapping.py`` binds :func:`food_consumed` as the df_edit hook of its
``food_consumed`` block, which names the columns:

- ``purchased``, ``produced``, ``inkind``: the amount from that source;
- ``Unit``, ``Other``, ``Size``, ``Factor``: Q2's, shared by the sources (W4, W5);
- ``<source>_Unit``, ``<source>_Other``: that source's own (W3), with ``Zone``.

Contract: ``docs/guide/food-consumed.md``.
"""
import os
import sys

import numpy as np
import pandas as pd

# The registry calls this module by path, on a warm cache before any wave of Nigeria is
# loaded.  Nothing else has put this directory on sys.path then (cf. pp_community_prices).
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.append(_HERE)

SOURCES = ('purchased', 'produced', 'inkind')
RECALL_WINDOW = '7 days'

# Kg (or litres) per unit of the four metric codes.  The W3 table carries the same
# numbers on its own metric rows; nigeria.food_conversion_table leaves them out.
METRIC = {1: 1.0, 2: 0.001, 3: 1.0, 4: 0.01}

# KgFactorSource.  Both are the World Bank's; neither is a library estimate.
FROM_LINE = 'food-file'          # the line's own *q2_cvn (W4, W5)
FROM_TABLE = 'conversion-table'  # the release's food_conv_w3, by item, unit and zone

# Foods eaten whose three source amounts are all 0 or blank have no row.  Wave 3 has 129
# in 2015Q3 and three in 2016Q1, and this registry entry returns them.  Any other round
# refuses such a line.
KEY_NO_SOURCE = 'Nigeria::food_consumed::w3-no-source-stated'
NO_SOURCE_FILES = {'2015Q3': ('sect7b_plantingw3.csv', 's7bq'),
                   '2016Q1': ('sect10b_harvestw3.csv', 's10bq')}


class NigeriaFoodConsumedError(Exception):
    """The release does not have the shape this table reads.

    Not a ValueError, KeyError or RuntimeError, so no fallback reads it as a
    failed build (CLAUDE.md, "A Failure Must Not Read as Absence").
    """


def _number(column):
    return pd.to_numeric(column, errors='coerce').astype('float64')


def no_source_stated(q1, amounts):
    """The lines that say Yes and have no positive amount from any source."""
    return _number(q1).eq(1) & ~amounts.apply(_number).gt(0).any(axis=1)


def _unit(t, unit, size, other):
    """``u`` as ``nigeria.food_acquired_for_wave`` decodes the round's units."""
    from lsms_library.transformations import U_UNKNOWN
    from nigeria import food_unit_labels, format_id, sized_food_unit, w5_food_unit

    labels = food_unit_labels(t)
    if t in ('2023Q3', '2024Q1'):
        u = w5_food_unit(unit, size, other, labels)
    else:
        u = sized_food_unit(unit, size, labels)
        u = u.where(u.notna(), unit.map(format_id))
    return u.astype('string').fillna(U_UNKNOWN)


def _table_factor(t, item, unit, other, zone):
    """Wave 3: the release's own conversion table, at the household's own zone."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    from nigeria import food_conversion_kg_per_unit

    path = countries_root() / 'Nigeria' / '2015-16' / 'Data' / 'food_conv_w3.dta'
    table = get_dataframe(str(path), convert_categoricals=False)
    factor = pd.Series(food_conversion_kg_per_unit(table, t, item, unit, other, zone),
                       index=item.index)
    # The metric scale only where the table lists that food in that unit.
    listed = pd.MultiIndex.from_arrays([_number(table['item_cd']), _number(table['unit_cd'])])
    asked = pd.MultiIndex.from_arrays([_number(item), unit])
    return factor.fillna(unit.map(METRIC).where(asked.isin(listed)))


def _refuse(t, what, rows):
    if rows.any():
        raise NigeriaFoodConsumedError(f'Nigeria food_consumed {t}: {int(rows.sum())} {what}')


def _source(t, s, flat):
    """The rows of one source: every line with a positive amount from it."""
    from lsms_library.transformations import U_UNKNOWN
    from nigeria import w5_metric_check

    own = f'{s}_' if f'{s}_Unit' in flat else ''
    flat = flat[_number(flat[s]).gt(0)]
    quantity, unit = _number(flat[s]), _number(flat[f'{own}Unit'])
    size = _number(flat['Size']) if 'Size' in flat else pd.Series(np.nan, index=flat.index)
    other = flat[f'{own}Other']
    u = _unit(t, unit, size, other)
    if 'Factor' in flat:
        factor, source = _number(flat['Factor']), FROM_LINE
    else:
        factor, source = _table_factor(t, flat['j'], unit, other, flat['Zone']), FROM_TABLE
    factor = factor.where(np.isfinite(factor) & factor.gt(0))
    # A gram said to weigh 1 kg: as in food_acquired, neither the unit nor the mass is
    # trusted (GH #2019).  KgFactor keeps what was recorded.
    _, conflict = w5_metric_check(quantity, unit, factor)
    return pd.DataFrame({
        't': t, 'i': flat['i'], 'j': flat['label'],
        'u': u.mask(conflict, U_UNKNOWN), 's': s,
        'Quantity': quantity,
        'KgFactor': factor,
        'KgFactorSource': pd.Series(source, index=flat.index, dtype='string').where(factor.notna()),
        'Quantity_kg': (quantity * factor).mask(conflict),
        'RecallWindow': pd.Series(RECALL_WINDOW, index=flat.index, dtype='string'),
    })


def _label(t, code):
    from nigeria import harmonized_food_labels
    code = code.astype('string')
    return code.map(harmonized_food_labels(t)).astype('string').fillna(code)


def _round(t, flat):
    gate = _number(flat['Q1'])
    amounts = flat[list(SOURCES)].apply(_number)
    _refuse(t, 'lines have no Yes or No answer', ~gate.isin([1, 2]))
    _refuse(t, 'amounts are negative or not finite',
            (amounts.lt(0) | np.isinf(amounts)).any(axis=1))
    _refuse(t, 'lines answer No and record an amount', gate.eq(2) & amounts.gt(0).any(axis=1))
    if t not in NO_SOURCE_FILES:
        _refuse(t, 'foods eaten have no amount from any source', no_source_stated(gate, amounts))
    flat = flat.assign(label=_label(t, flat['j']))
    _refuse(t, 'lines have a blank or repeated (household, item) key',
            flat[['i', 'label']].isna().any(axis=1) | flat.duplicated(['i', 'label'], keep=False))
    return pd.concat([_source(t, s, flat) for s in SOURCES])


def food_consumed(df):
    """One row per household, item and source with a positive amount.

    Raises on a line without a Yes or No, an amount on a No, a negative amount, a Yes
    without a source outside wave 3, and a blank or repeated ``(t, i, j)`` key: with any
    of these a missing row would no longer mean No.
    """
    flat = df.reset_index()
    return (pd.concat([_round(t, part) for t, part in flat.groupby('t')])
            .set_index(['t', 'i', 'j', 'u', 's']).sort_index())


def inputs_no_source_stated(wave):
    """Registry ``inputs`` of :data:`KEY_NO_SOURCE`: the released lines, with the stated
    total and its unit.  ``wave`` is the folder, or one of its two visits.  Each visit's
    lines fill the columns of its own file."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    from nigeria import format_id

    visits = list(NO_SOURCE_FILES) if wave == '2015-16' else [wave]
    if not set(visits) <= set(NO_SOURCE_FILES):
        raise ValueError(f'{KEY_NO_SOURCE} is on 2015-16, not {wave!r}')
    out = []
    for t in visits:
        file, q = NO_SOURCE_FILES[t]
        raw = get_dataframe(str(countries_root() / 'Nigeria' / '2015-16' / 'Data' / file))
        amounts = [f'{q}5a', f'{q}6a', f'{q}7a']
        raw = raw[no_source_stated(raw[f'{q}1'], raw[amounts])]
        index = pd.MultiIndex.from_arrays(
            [[t] * len(raw), raw['hhid'].map(format_id),
             _label(t, raw['item_cd'].map(format_id))], names=['t', 'i', 'j'])
        names = ['hhid', 'item_cd', f'{q}1', f'{q}2a', f'{q}2b', f'{q}2b_os', *amounts]
        out.append(raw[names].set_axis(index))
    return pd.concat(out)
