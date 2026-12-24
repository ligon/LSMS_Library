"""``planned_crop_sales`` (GH #2209): what a household expects to sell from its stock.

The EHCVM agriculture module asks, of each crop still in stock, whether the household
plans to sell part of it LATER, how much, in which unit and state, and at what unit price
it expects to sell.  One row per crop record that answered the stock question.

A FORECAST IS NOT A FLOW.  ``Quantity_planned`` is part of a stock the household still
holds: it is never added to a harvest, to sales or to a stock.  ``Price_expected`` is the
household's guess, in nominal FCFA per ONE ``u``; it is neither a price received
(``crop_production.Value_sold``) nor a market price (``market_prices``).  The horizon is
only "plus tard" ("later"); the form names no date.

A BLANK YES/NO IS NOT A NO.  Of the stocks kept for sale (purposes 2 and 3), 413 have no
answer at all: no yes/no, quantity, unit, state, price or reason.  In 2018-19 they are 412,
and they are every purpose-3 stock ("other needs") of Burkina Faso's vague 2 (262), Mali's
vague 2 (72) and Niger's vagues 1 and 2 (13, 65); the purpose-2 stocks of the same vagues
all have an answer.  Mali 2021-22 has one more.  That the interview program passed over
them is an INFERENCE; no document says so.  The skip some forms print after purposes 2 and
3, from the yes/no straight to the quantity, does not explain them: Burkina Faso's 2018-19
form prints none, and where it is printed only 7 records (Mali 2021-22) follow it.
Guide: ``docs/guide/planned-crop-sales.md``.

========================== ==================================================
``planned``                the yes/no is Yes, or it is blank and a forecast
                           (quantity, unit, state or price) is recorded
``no``                     the yes/no is No; no quantity (never 0: a plan is
                           not an amount)
``no-stock``               the household holds no stock of the crop, so the
                           plan questions were not asked
``sale-purpose-no-forecast`` the stock is kept for sale, the yes/no is blank
                           and no forecast is recorded
========================== ==================================================

Anything else is refused (:class:`PlannedCropSalesError`): a forecast behind a No or
without a stock, a blank yes/no beside another purpose, a reason for not selling without a
No, a planned quantity of zero or less, an amount that is not a number, a label outside
the vocabulary.
A record whose stock question is blank says nothing and gets no row.

A country hook binds its own crop_production decoders and calls :func:`planned_sales`
with :data:`EHCVM1` (2018-19, ``s16c``, plot and crop) or :data:`EHCVM2` (2021-22,
``s16d``, household and crop).  Burkina Faso, Mali and Niger are built; the module holds
nothing specific to them.

A constant the build depends on is read BY NAME inside a function here.  The build hash
follows the functions a hook uses and the constants those read; it sees neither a default
argument nor a constant a hook reads off this module, so a correction to such a one would
leave cached copies as they were.
"""
from __future__ import annotations

from typing import NamedTuple

import numpy as np
import pandas as pd

from lsms_library.crop_disposition import native_units

FARM_LEVEL = 'Farm-level'

PLANNED = 'planned'
NO = 'no'
NO_STOCK = 'no-stock'
SALE_PURPOSE_NO_FORECAST = 'sale-purpose-no-forecast'
#: Closed; the ``spellings`` of ``Columns: planned_crop_sales`` in ``data_info.yml``.
RESPONSES = (PLANNED, NO, NO_STOCK, SALE_PURPOSE_NO_FORECAST)

REPORTED = 'reported'
BLANK = 'blank'
CODED = 'coded'
AMOUNT_RESPONSES = (REPORTED, BLANK, CODED)

YES_NO = {'Oui': True, 'Non': False}
#: The stock's main purpose, by the files' own label.
PURPOSES = {
    'Autoconsommation': 'own-consumption',
    'Vente à des prix plus élevés': 'sale-at-higher-price',
    "Vente pour d'autres bésoins": 'sale-for-other-needs',
    'Semence': 'seed',
    'Autre': 'other',
}
SALE_PURPOSES = ('sale-at-higher-price', 'sale-for-other-needs')
#: Why the household does not plan to sell, by the files' own label.
REASONS = {
    'Insuffisant pour le ménage': 'not-enough-for-household',
    'Prix faibles': 'low-prices',
    'Semences': 'seed',
    'Manque de clients': 'no-buyers',
    'Absence de route/marché': 'no-road-or-market',
    'Autre': 'other',
}

INDEX = ('t', 'i', 'plot_id', 'crop')
COLUMNS = ('Response', 'Quantity_planned', 'Quantity_response', 'u', 'u_native',
           'condition', 'condition_native', 'Price_expected', 'Price_response',
           'Stock_purpose', 'Reason_not_selling', 'source_variable', 'Derivation')


class PlannedCropSalesError(Exception):
    """The source answers the plan questions in a way no rule covers.  An ``Exception``
    and no builtin subclass, so no handler reads it as an absent table."""


class Questions(NamedTuple):
    """The questionnaire variables of one round.  ``<forecast>a`` / ``b`` / ``c`` are the
    planned quantity, its unit (``b_autre`` the "Autre" text) and its state."""
    stock: str
    purpose: str
    plan: str
    reason: str
    forecast: str
    price: str


EHCVM1 = Questions('s16cq21', 's16cq23', 's16cq24', 's16cq25', 's16cq26', 's16cq27')
EHCVM2 = Questions('s16dq12', 's16dq14', 's16dq15', 's16dq16', 's16dq17', 's16dq18')


def _strings(values):
    return pd.Series(np.asarray(values, dtype=object)).astype('string')


def _by_label(labels, table, where):
    """Each answer through *table*, keyed on the file's label; any other label raises."""
    raw = _strings(labels).str.strip()
    out = raw.map(table)
    other = sorted(set(raw[raw.notna() & out.isna()]))
    if other:
        raise PlannedCropSalesError(f'{where}: labels {other} are not in {sorted(table)}')
    return out


def _amount(values, codes):
    """An amount and its response: NA and ``coded`` on a code, never a number."""
    raw = pd.Series(np.asarray(values, dtype=object))
    x = pd.to_numeric(raw, errors='coerce').astype('float64')
    if (raw.notna() & x.isna()).any():
        raise PlannedCropSalesError('planned_crop_sales: an amount that is not a number')
    coded = x.isin(list(codes))
    response = pd.Series(np.where(coded, CODED, np.where(x.notna(), REPORTED, BLANK)))
    return x.mask(coded), response


def responses(stock, plan, purpose, forecast):
    """``Response`` of each record; NA where the stock question is blank.

    ``stock`` / ``plan`` are True / False / NA; ``purpose`` is a :data:`PURPOSES` token or
    NA; ``forecast`` is True where any of the quantity, unit, state or price is recorded.
    """
    stock = pd.Series(np.asarray(stock, dtype=object)).astype('boolean')
    plan = pd.Series(np.asarray(plan, dtype=object)).astype('boolean')
    purpose = _strings(purpose)
    forecast = np.asarray(forecast, dtype=bool)
    held = stock.fillna(False).to_numpy(bool)
    yes = plan.fillna(False).to_numpy(bool)
    no = (~plan).fillna(False).to_numpy(bool)
    unanswered = ~yes & ~no
    for_sale = purpose.isin(SALE_PURPOSES).to_numpy(bool)
    says_something = yes | no | forecast | purpose.notna().to_numpy(bool)
    for bad, what in (
            (~held & says_something, 'a purpose, a plan or a forecast without a stock'),
            (held & no & forecast, 'a forecast behind a No'),
            (held & unanswered & ~forecast & ~for_sale,
             'no yes/no answer, no forecast and no sale purpose')):
        if bad.any():
            raise PlannedCropSalesError(f'planned_crop_sales: {int(bad.sum())} record(s) with {what}')
    out = np.full(len(stock), None, dtype=object)
    out[(~stock).fillna(False).to_numpy(bool)] = NO_STOCK
    out[held & (yes | forecast)] = PLANNED
    out[held & no] = NO
    out[held & unanswered & ~forecast] = SALE_PURPOSE_NO_FORECAST
    return _strings(out)


def planned_sales(keys, lab, num, questions, *, units, conditions, condition_labels,
                  quantity_codes=(), price_codes=(), yes_no=None, purposes=None,
                  reasons=None):
    """The table's rows for one round of one country.

    ``keys`` holds the :data:`INDEX` columns of each record, and optionally ``Derivation``
    (a registry key on the record); ``questions`` is :data:`EHCVM1` or :data:`EHCVM2`; ``lab`` / ``num`` are the file read with and without
    value labels, row for row.  ``units(field)`` (the served ``u``), ``conditions(field)``
    (the state fold, NA-bearing) and ``condition_labels(field)`` (the state as recorded)
    are the decoders the country's ``crop_production`` uses.  ``quantity_codes`` /
    ``price_codes`` are the round's unknown-amount codes: NA and ``coded``.  ``yes_no``,
    ``purposes`` and ``reasons`` are the file's answer labels, for a release that words
    them differently (default: :data:`YES_NO`, :data:`PURPOSES`, :data:`REASONS`); their
    values stay those of the module's tables.
    """
    # Read here, by name, so that an edit to any of them moves the build hash.
    yes_no = YES_NO if yes_no is None else yes_no
    purposes = PURPOSES if purposes is None else purposes
    reasons = REASONS if reasons is None else reasons
    if questions not in (EHCVM1, EHCVM2):
        raise PlannedCropSalesError(f'planned_crop_sales: unknown questions {questions}')
    if questions == EHCVM2 and not keys['plot_id'].eq(FARM_LEVEL).all():
        raise PlannedCropSalesError('planned_crop_sales: EHCVM2 asks per household and crop, '
                                    f'so every plot_id is {FARM_LEVEL!r}')
    if not (len(keys) == len(lab) == len(num)) or not lab.index.equals(num.index):
        raise PlannedCropSalesError('planned_crop_sales: the keys and the two reads differ')
    q = questions
    f_qty, f_unit, f_state = (q.forecast + s for s in 'abc')
    quantity, quantity_response = _amount(num[f_qty], quantity_codes)
    price, price_response = _amount(num[q.price], price_codes)
    purpose = _by_label(lab[q.purpose], purposes, q.purpose)
    recorded = num[[f_qty, f_unit, f_state, q.price]].notna().any(axis=1)
    out = keys.reset_index(drop=True).copy()
    out['Response'] = responses(_by_label(lab[q.stock], yes_no, q.stock),
                                _by_label(lab[q.plan], yes_no, q.plan), purpose, recorded)
    planned = out['Response'].eq(PLANNED).fillna(False)
    out['Quantity_planned'] = quantity
    out['Quantity_response'] = quantity_response.where(planned)
    out['u'] = _strings(units(f_unit))
    out['u_native'] = _strings(native_units(
        lab[f_unit], num[f_unit], lab[f'{f_unit}_autre'] if f'{f_unit}_autre' in lab else None))
    out['condition'] = _strings(conditions(f_state))
    out['condition_native'] = _strings(condition_labels(f_state))
    out['Price_expected'] = price
    out['Price_response'] = price_response.where(planned)
    out['Stock_purpose'] = purpose
    out['Reason_not_selling'] = _by_label(lab[q.reason], reasons, q.reason)
    if (out['Reason_not_selling'].notna() & out['Response'].ne(NO).fillna(True)).any():
        raise PlannedCropSalesError('planned_crop_sales: a reason for not selling without a No')
    if (quantity <= 0).any():
        raise PlannedCropSalesError('planned_crop_sales: a planned quantity of zero or less')
    out['source_variable'] = q.forecast
    # Derivation is served only where a round's records carry a key.
    columns = [c for c in COLUMNS if c in out]
    out = out[out['Response'].notna()]
    for col in ('Quantity_planned', 'Price_expected'):
        out[col] = out[col].astype('Float64')
    for col in set(columns) - {'Quantity_planned', 'Price_expected'} | set(INDEX):
        out[col] = out[col].astype('string')
    if out[list(INDEX)].isna().any().any():
        raise PlannedCropSalesError('planned_crop_sales: a record with a blank key')
    out = out.set_index(list(INDEX))
    if not out.index.is_unique:
        twice = out.index[out.index.duplicated()].unique()[:5]
        raise PlannedCropSalesError(f'planned_crop_sales: a record twice, e.g. {list(twice)}')
    return out[columns]


def one_record_per_crop(num, questions, crop):
    """A mask over ``num``: one record per (grappe, menage, ``crop``).

    A release can repeat a crop's record, byte for byte or (Niger 2021-22) differing only
    in what was consumed.  Repeats that all say NO STOCK and hold no purpose, plan, reason
    or forecast say the same thing here, and the first is kept.  Repeats that differ and
    hold any such answer are refused: which one to believe would be a choice.
    """
    q = questions
    key = ['grappe', 'menage', crop]
    answers = [q.purpose, q.plan, q.reason, q.price] + [q.forecast + s for s in 'abc']
    distinct = ~num.duplicated(keep='first')
    kept = num[distinct]
    repeats = kept[kept.duplicated(key, keep=False)]
    if repeats[answers].notna().any().any() or not repeats[q.stock].eq(2).all():
        raise PlannedCropSalesError(
            f'planned_crop_sales: records of one (household, crop) differ and hold a stock, '
            f'a plan or a forecast ({crop})')
    return (distinct & ~num.duplicated(key, keep='first')).to_numpy()
