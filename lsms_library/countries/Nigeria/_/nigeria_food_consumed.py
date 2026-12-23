"""Nigeria ``food_consumed``: what each household ate in seven days (issue 2352).

The post-harvest food section lists fixed items.  Q1 asks whether the household
ate the item in the past 7 days, and Q2 how much IN TOTAL, from purchases, own
production and gifts together, with its own unit.  Files: 2016Q1
``sect10b_harvestw3``, 2019Q1 ``sect10b_harvestw4``, 2024Q1 ``sect5b_harvestw5``.

Each wave's ``mapping.py`` binds :func:`food_consumed` as the df_edit hook of its
``food_consumed`` block.  Every released line is a row, a No included.  Q2 is a
total over sources, not a source: it is never a ``food_acquired`` row, and no
derived food table reads it.  Contract: ``docs/guide/food-consumed.md``.

The unit and the kg factor are Q2's own.  The purchase block (W3 Q3, W4 Q9, W5 Q7)
has its own unit and factor, which this module does not read.
"""
import numpy as np
import pandas as pd

RECALL_WINDOW = '7 days'

# The released variable of the amount, by round (the block's file and Quantity).
QUESTION = {
    '2016Q1': 'sect10b_harvestw3.s10bq2a',
    '2019Q1': 'sect10b_harvestw4.s10bq2a',
    '2024Q1': 'sect5b_harvestw5.s5bq2a',
}

# Kg (or litres) per unit of the four metric codes.  The W3 table carries the same
# numbers on its own metric rows; nigeria.food_conversion_table leaves them out.
METRIC = {1: 1.0, 2: 0.001, 3: 1.0, 4: 0.01}
_ONE_SIZE = {99: 'one size only'}

# KgFactorSource.  Both are the World Bank's; neither is a library estimate.
FROM_LINE = 'food-file'          # the line's own *q2_cvn (W4, W5)
FROM_TABLE = 'conversion-table'  # the release's food_conv_w3, by item, unit and zone


class NigeriaFoodConsumedError(Exception):
    """The release does not have the shape this table reads.

    Not a ValueError, KeyError or RuntimeError, so no fallback reads it as a
    failed build (CLAUDE.md, "A Failure Must Not Read as Absence").
    """


def _number(column):
    return pd.to_numeric(column, errors='coerce').astype('float64')


def _text(column):
    """A text field, NA where it is blank."""
    text = column.astype('string').str.strip()
    return text.mask(text.eq('').fillna(False))


def _code(column):
    """An integer code as text ('20', not '20.0'), NA where it is blank."""
    from nigeria import format_id
    return column.map(format_id).astype('string')


def _amount(raw):
    """The recorded amount, and whether it is positive, zero, blank or invalid."""
    value = _number(raw)
    status = pd.Series('invalid', index=raw.index, dtype='string')
    status[_text(raw).isna()] = 'blank'
    status[value.eq(0)] = 'zero'
    status[np.isfinite(value) & value.gt(0)] = 'positive'
    return value.where(status.isin(['zero', 'positive'])), status


def _unit(t, code, size, other):
    """(u, UnitStatus), decoded as ``food_acquired`` decodes the round's units."""
    from lsms_library.transformations import U_UNKNOWN
    from nigeria import food_unit_labels, sized_food_unit, w5_food_unit

    labels = food_unit_labels(t)
    status = pd.Series('decoded', index=code.index, dtype='string')
    status[code.isna()] = 'blank'
    status[code.notna() & code.map(labels).isna()] = 'unmapped'
    status[code.eq(900)] = 'other-specify'
    if t == '2024Q1':
        u = w5_food_unit(code, size, other, labels)
    else:
        u = sized_food_unit(code, size, labels)
    # UnitCode keeps the code of a unit the round's card does not name.
    u = u.astype('string').mask(status.isin(['blank', 'unmapped']), U_UNKNOWN)
    return u.fillna(U_UNKNOWN), status


def _table_factor(flat, code):
    """2016Q1: the release's own conversion table, at the household's own zone."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    from nigeria import food_conversion_kg_per_unit

    path = countries_root() / 'Nigeria' / '2015-16' / 'Data' / 'food_conv_w3.dta'
    table = get_dataframe(str(path), convert_categoricals=False)
    factor = pd.Series(food_conversion_kg_per_unit(
        table, '2016Q1', flat['j'], code, flat['UnitOther'], flat['Zone']), index=flat.index)
    return factor.fillna(code.map(METRIC))


def _round(t, flat):
    from lsms_library.transformations import U_UNKNOWN
    from nigeria import _FOOD_UNIT_SIZES, _W5_PACKAGES, harmonized_food_labels, w5_metric_check

    def refuse(what, rows):
        if rows.any():
            raise NigeriaFoodConsumedError(f'Nigeria food_consumed {t}: {int(rows.sum())} {what}')

    gate = _number(flat['Consumed'])
    refuse('answers to Q1 are neither Yes, No nor blank',
           _text(flat['Consumed']).notna() & ~gate.isin([1, 2]))
    no = gate.eq(2)
    quantity, status = _amount(flat['Quantity'])
    refuse('lines answer No and record an amount', no & status.ne('blank'))

    code, size = _number(flat['UnitCode']), pd.Series(np.nan, index=flat.index)
    if 'SizeCode' in flat:
        size = _number(flat['SizeCode'])
    other = _text(flat['UnitOther'])
    u, unit_status = _unit(t, code, size, other)
    if 'KgFactor' in flat:
        factor, source = _number(flat['KgFactor']), FROM_LINE
    else:
        factor, source = _table_factor(flat, code), FROM_TABLE
    factor = factor.where(np.isfinite(factor) & factor.gt(0))
    # A gram said to weigh 1 kg: as in food_acquired, neither the unit nor the mass
    # is trusted (GH #2019).  UnitCode and KgFactor keep what was recorded.
    _, conflict = w5_metric_check(quantity, code, factor)
    u, unit_status = u.mask(conflict, U_UNKNOWN), unit_status.mask(conflict, 'metric-conflict')
    # A No is not asked for a unit.  One stray unit on a No is served as recorded.
    unasked = no & code.isna()

    sizes = {**_FOOD_UNIT_SIZES, **_W5_PACKAGES, **_ONE_SIZE}
    j = flat['j'].astype('string')
    out = pd.DataFrame({
        't': t,
        'i': flat['i'],
        'j': j.map(harmonized_food_labels(t)).astype('string').fillna(j),
        'Consumed': gate.map({1: True, 2: False}).astype('boolean'),
        'Quantity': quantity,
        'QuantityStatus': status.mask(no, 'not-asked'),
        'u': u.mask(unasked),
        'UnitStatus': unit_status.mask(unasked),
        'UnitCode': _code(flat['UnitCode']),
        'UnitOther': other,
        'Size': size.map(sizes).astype('string').fillna(_code(size)),
        'KgFactor': factor,
        'KgFactorSource': pd.Series(source, index=flat.index, dtype='string').where(factor.notna()),
        'Quantity_kg': (quantity * factor).mask(conflict),
        'RecallWindow': pd.Series(RECALL_WINDOW, index=flat.index, dtype='string'),
        'Question': pd.Series(QUESTION[t], index=flat.index, dtype='string'),
        'Code': j,
    })
    refuse('lines have a blank or repeated (household, item) key',
           out[['i', 'j']].isna().any(axis=1) | out.duplicated(['i', 'j'], keep=False))
    return out


def food_consumed(df):
    """One row per household and listed item, as released.

    Raises on an unknown answer to Q1, an amount on a No, and a blank or repeated
    ``(t, i, j)`` key.
    """
    names, flat = list(df.index.names), df.reset_index()
    if not flat['t'].isin(list(QUESTION)).all():
        raise NigeriaFoodConsumedError('Nigeria food_consumed: a round with no QUESTION entry')
    return pd.concat([_round(t, part) for t, part in flat.groupby('t')]).set_index(names)
