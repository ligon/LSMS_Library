"""Nigeria ``food_consumed``: food eaten in seven days, by source (issue 2352).

The food section of both visits of waves 2 to 5 asks whether the household ate each listed
item in the past 7 days (Q1), how much in total (Q2), and how much of that came from
purchases, own production, and gifts and other sources.  A row is one source with a
positive amount.  A No has no row.

``s='purchased'`` is the amount EATEN from purchases.  ``food_acquired`` serves another
question there, the amount BOUGHT (W2 and W3 Q3; W4 Q9 and W5 Q7, the last purchase in 30
days), with its own unit and factor, which this module does not read.  Its ``produced``
and ``inkind`` rows are these answers.

Each wave's ``mapping.py`` binds :func:`food_consumed` as the df_edit hook of its
``food_consumed`` block, which names the columns:

- ``purchased``, ``produced``, ``inkind``: the amount from that source;
- ``Unit``, ``Other``, ``Size``, ``Factor``: Q2's, shared by the sources (W4, W5);
- ``<source>_Unit``, ``<source>_Other``: that source's own (W3), with ``Zone``;
  W2 has ``<source>_Unit`` alone.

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

# KgFactorSource.  The first two are the World Bank's; none is an estimate from prices.
FROM_LINE = 'food-file'          # the line's own *q2_cvn (W4, W5)
FROM_TABLE = 'conversion-table'  # the release's own table (CONVERSION), by item and unit
# Two more in wave 2.  W2's table has no metric rows, and its grams / centilitres flag is
# read the other way on the cells nigeria.food_conversion_table names (GH #1502).
FROM_TABLE_REREAD = 'conversion-table-rescaled'
FROM_UNIT = 'metric-unit'
W2 = ('2012Q3', '2013Q1')
CONVERSION = {'2012Q3': '2012-13/Data/food_conv_w2pp.csv',
              '2013Q1': '2012-13/Data/food_conv_w2ph.csv',
              '2015Q3': '2015-16/Data/food_conv_w3.dta',
              '2016Q1': '2015-16/Data/food_conv_w3.dta'}

# Foods eaten whose three source amounts are all 0 or blank have no row: 245 in 2012Q3 (nine
# of them 999, a missing-value code), 22 in 2013Q1, 129 in 2015Q3 and three in 2016Q1.  The
# registry entries `w2-no-source-stated` and `w3-no-source-stated` return them.  Any other
# round refuses such a line.
NO_SOURCE_FILES = {'2012Q3': ('2012-13', 'sect7b_plantingw2.csv', 's7bq'),
                   '2013Q1': ('2012-13', 'sect10b_harvestw2.csv', 's10bq'),
                   '2015Q3': ('2015-16', 'sect7b_plantingw3.csv', 's7bq'),
                   '2016Q1': ('2015-16', 'sect10b_harvestw3.csv', 's10bq')}
# Listed foods with no Yes or No: a line that is not in the file (six in 2012Q3, 70 in
# 2013Q1, one in 2015Q3) or a blank answer (9,460 in 2012Q3, one in 2013Q1).  The entry
# `answer-not-recorded` returns them.  Any other round refuses them.
NOT_RECORDED = frozenset({'2012Q3', '2013Q1', '2015Q3'})
# The one line with a blank answer and an amount: sorghum, 5 mudu from purchases.  The amount
# is served as recorded, and `answer-not-recorded` returns the line too.
AMOUNT_WITHOUT_ANSWER = frozenset({('2012Q3', '310028', '10')})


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


def answer_not_recorded(answers):
    """The (household, item) keys of *answers*, a Series of Q1, with no Yes or No: every
    listed item is asked of every household in the file."""
    grid = answers.unstack('item_cd').stack(future_stack=True)
    return grid.index[~_number(grid).isin([1, 2])]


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
    """(factor, its source) from the release's own table; W3's is by the household's zone."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    from nigeria import food_conversion_match

    path = countries_root() / 'Nigeria' / CONVERSION[t]
    table = get_dataframe(str(path), convert_categoricals=False)
    match = food_conversion_match(table, t, item, unit, other, zone)
    factor = match['kg_per_unit'].astype('float64')
    source = pd.Series(FROM_TABLE, index=item.index, dtype='string')
    if t in W2:
        source = source.mask(match['as_grams'] | match['as_centilitres'], FROM_TABLE_REREAD)
        metric = factor.isna() & unit.isin(list(METRIC))
        return factor.mask(metric, unit.map(METRIC)), source.mask(metric, FROM_UNIT)
    # The metric scale only where the table lists that food in that unit.
    listed = pd.MultiIndex.from_arrays([_number(table['item_cd']), _number(table['unit_cd'])])
    asked = pd.MultiIndex.from_arrays([_number(item), unit])
    return factor.fillna(unit.map(METRIC).where(asked.isin(listed))), source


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
    other = flat.get(f'{own}Other')
    u = _unit(t, unit, size, other)
    if 'Factor' in flat:
        factor = _number(flat['Factor'])
        source = pd.Series(FROM_LINE, index=flat.index, dtype='string')
    else:
        factor, source = _table_factor(t, flat['j'], unit, other, flat.get('Zone'))
    factor = factor.where(np.isfinite(factor) & factor.gt(0))
    # A gram said to weigh 1 kg: as in food_acquired, neither the unit nor the mass is
    # trusted (GH #2019).  KgFactor keeps what was recorded.
    _, conflict = w5_metric_check(quantity, unit, factor)
    return pd.DataFrame({
        't': t, 'i': flat['i'], 'j': flat['label'],
        'u': u.mask(conflict, U_UNKNOWN), 's': s,
        'Quantity': quantity,
        'KgFactor': factor,
        'KgFactorSource': source.where(factor.notna()),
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
    recorded = gate.isna() if t in NOT_RECORDED else False
    named = np.array([(t, *key) in AMOUNT_WITHOUT_ANSWER for key in zip(flat['i'], flat['j'])],
                     dtype=bool)
    _refuse(t, 'lines have no Yes or No answer', ~(gate.isin([1, 2]) | recorded))
    _refuse(t, 'amounts are negative or not finite',
            (amounts.lt(0) | np.isinf(amounts)).any(axis=1))
    _refuse(t, 'lines record an amount and do not answer Yes',
            ~gate.eq(1) & amounts.gt(0).any(axis=1) & ~(gate.isna() & named))
    if t not in NO_SOURCE_FILES:
        _refuse(t, 'foods eaten have no amount from any source', no_source_stated(gate, amounts))
    flat = flat.assign(label=_label(t, flat['j']))
    _refuse(t, 'lines have a blank or repeated (household, item) key',
            flat[['i', 'label']].isna().any(axis=1) | flat.duplicated(['i', 'label'], keep=False))
    if t not in NOT_RECORDED:
        lines = flat.groupby('i')['label'].transform('size')
        _refuse(t, 'lines belong to a household without a line for every food',
                lines.ne(flat['label'].nunique()))
    return pd.concat([_source(t, s, flat) for s in SOURCES])


def food_consumed(df):
    """One row per household, item and source with a positive amount.

    Raises on a line without a Yes or No, a food with no line, an amount on a No, a
    negative or infinite amount, a Yes without a source, and a blank or repeated
    ``(t, i, j)`` key: with any of these a missing row would no longer mean No.
    An infinite amount can reach this check only from a direct call: in a build
    ``Wave.grab_data`` blanks values above 1e99 first.  No released file has one.
    :data:`NO_SOURCE_FILES` and :data:`NOT_RECORDED` name the rounds where the registry
    returns such lines instead.
    """
    flat = df.reset_index()
    return (pd.concat([_round(t, part) for t, part in flat.groupby('t')])
            .set_index(['t', 'i', 'j', 'u', 's']).sort_index())


def _released(wave, key, visits):
    """``(t, question prefix, lines)`` of each of the *visits* that *wave* names: the
    folder, or one visit.  A wave that is not the entry's own is refused."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    asked = [t for t in visits if wave in (NO_SOURCE_FILES[t][0], t)]
    if not asked:
        raise ValueError(f'Nigeria::food_consumed::{key} is about {", ".join(visits)}, '
                         f'not {wave!r}')
    for t in asked:
        folder, file, q = NO_SOURCE_FILES[t]
        yield t, q, get_dataframe(str(countries_root() / 'Nigeria' / folder / 'Data' / file))


def _keys(t, hhid, item):
    from nigeria import format_id
    return pd.MultiIndex.from_arrays(
        [[t] * len(hhid), hhid.map(format_id), _label(t, item.map(format_id))],
        names=['t', 'i', 'j'])


def _no_source_lines(wave, key, visits):
    """The released lines, with the stated total and its unit.  Each visit's lines fill
    the columns of its own file.  A missing-value code is no amount, and is shown."""
    from lsms_library.missing_codes import decode
    out = []
    for t, q, raw in _released(wave, key, visits):
        amounts = [f'{q}5a', f'{q}6a', f'{q}7a']
        folder, file, _ = NO_SOURCE_FILES[t]
        read, _, _ = decode(raw, 'Nigeria', f'{folder}/Data/{file}')
        raw = raw[no_source_stated(read[f'{q}1'], read[amounts])]
        names = ['hhid', 'item_cd', f'{q}1', f'{q}2a', f'{q}2b', f'{q}2b_os', *amounts]
        out.append(raw[[c for c in names if c in raw]]
                   .set_axis(_keys(t, raw['hhid'], raw['item_cd'])))
    return pd.concat(out)


def inputs_w2_no_source_stated(wave):
    """Registry ``inputs`` of ``w2-no-source-stated``."""
    return _no_source_lines(wave, 'w2-no-source-stated', ['2012Q3', '2013Q1'])


def inputs_w3_no_source_stated(wave):
    """Registry ``inputs`` of ``w3-no-source-stated``."""
    return _no_source_lines(wave, 'w3-no-source-stated', ['2015Q3', '2016Q1'])


def inputs_answer_not_recorded(wave):
    """Registry ``inputs`` of ``answer-not-recorded``: one row per listed food that a
    household has no Yes or No for.  ``InFile`` is False where the file has no line."""
    out = []
    for t, q, raw in _released(wave, 'answer-not-recorded', sorted(NOT_RECORDED)):
        answers = raw.set_index(['hhid', 'item_cd'])[f'{q}1']
        lines = answer_not_recorded(answers)
        frame = lines.to_frame(index=False).assign(InFile=lines.isin(answers.index))
        out.append(frame.set_axis(_keys(t, frame['hhid'], frame['item_cd'])))
    return pd.concat(out)
