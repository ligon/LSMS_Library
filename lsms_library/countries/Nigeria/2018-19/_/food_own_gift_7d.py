"""Nigeria W4 seven-day consumption from own production and gifts/other.

Only the two Q6a/Q7a operands in the consumption unit belong here. Q2a
can flag inconsistent routing or sums, never supply an amount. This is a
separate opt-in view, not a period or source transform of food_acquired.
"""
from collections import Counter
import csv
from pathlib import Path
import sys

import numpy as np
import pandas as pd
from dvc.exceptions import DvcException

from lsms_library.local_tools import format_id, to_parquet
from lsms_library.source_access import _open_source_blob
from lsms_library.transformations import U_UNKNOWN

# As in the other Nigeria wave producers, bind to the active config tree.
sys.path.append(str(Path(__file__).resolve().parents[2] / '_'))
from nigeria import food_unit_labels, harmonized_food_labels, sized_food_unit  # noqa: E402


_SOURCES = {
    '2018Q3': ('../Data/sect7b_plantingw4.csv', 's7b'),
    '2019Q1': ('../Data/sect10b_harvestw4.csv', 's10b'),
}
_CHANNELS = (('produced', 'q6a', 'Own production'),
             ('inkind', 'q7a', 'Gifts or other source'))
_INDEX = ['t', 'i', 'j', 'u', 's']
_REQUIRED = ('q1', 'q2a', 'q2b', 'q2c', 'q2_cvn', 'q6a', 'q7a')


class OwnGiftUnavailableError(RuntimeError):
    """An explicitly required W4 visit or operand cannot be served."""


def _operands(prefix):
    return ['hhid', 'item_cd', *(prefix + x for x in _REQUIRED)]


def _amount(col):
    values = pd.to_numeric(col, errors='coerce').astype('float64')
    finite = np.isfinite(values)
    state = pd.Series('invalid', index=col.index, dtype='string')
    blank = col.isna() | col.astype('string').str.strip().eq('').fillna(False)
    state.loc[blank] = 'blank'
    state.loc[finite & values.eq(0)] = 'zero'
    state.loc[finite & values.gt(0)] = 'positive'
    return values.where(finite & values.ge(0)), state


def _physical_quantities(raw, quarter):
    """Map the two recorded channels without inventing numbers or exposure."""
    _, prefix = _SOURCES[quarter]
    expected = _operands(prefix)
    missing = sorted(set(expected) - set(raw.columns))
    if missing:
        raise OwnGiftUnavailableError(f'{quarter}: missing W4 operand header(s) {missing}')
    if raw.columns.has_duplicates:
        raise OwnGiftUnavailableError(f'{quarter}: duplicate W4 operand header')
    # Project at entry even for callers that already have the full file.
    raw = raw.loc[:, expected].reset_index(drop=True)
    screen = pd.to_numeric(raw[prefix + 'q1'], errors='coerce')
    if not screen.isin([1, 2]).all():
        raise OwnGiftUnavailableError(f'{quarter}: {int((~screen.isin([1, 2])).sum())} missing or invalid Q1 screens')
    yes = screen.eq(1)
    for _, field, _ in _CHANNELS:
        _, state = _amount(raw[prefix + field])
        positive_without_yes = ~yes & state.eq('positive')
        if positive_without_yes.any():
            raise OwnGiftUnavailableError(
                f'{quarter}: {int(positive_without_yes.sum())} positive {prefix + field} operands without Q1 Yes')
    active = raw.loc[yes].copy()
    hhid = active.hhid.map(format_id)
    item = pd.to_numeric(active.item_cd, errors='coerce')
    good_id = hhid.notna() & hhid.astype('string').str.strip().ne('').fillna(False)
    if not (good_id & np.isfinite(item) & item.mod(1).eq(0)).all():
        raise OwnGiftUnavailableError(f'{quarter}: affirmative W4 rows missing usable household/item identity')
    if pd.DataFrame({'i': hhid, 'code': item}).duplicated().any():
        raise OwnGiftUnavailableError(f'{quarter}: duplicate affirmative W4 household/item observations')
    item_labels = harmonized_food_labels(quarter, observed_codes=item)
    item_label = item.map(item_labels).astype('string')
    item_status = pd.Series('decoded', index=active.index, dtype='string')
    item_status.loc[item_label.isna()] = 'unmapped'
    j = item_label.fillna(item.map(format_id))

    unit_input = active[prefix + 'q2b']
    raw_unit = pd.to_numeric(unit_input, errors='coerce')
    raw_size = pd.to_numeric(active[prefix + 'q2c'], errors='coerce')
    u = sized_food_unit(raw_unit, raw_size, food_unit_labels(quarter)).astype('string')
    unit_status = pd.Series('decoded', index=active.index, dtype='string')
    unit_status.loc[u.isna()] = 'unmapped'
    unit_text = unit_input.astype('string').str.strip()
    no_unit = unit_text.isna() | unit_text.eq('').fillna(False)
    unit_status.loc[no_unit] = 'blank'
    # Keep the original operand of a recorded but unplaced unit. A bare
    # code would pick up a possibly unrelated Preferred label at Country
    # finalization (ledger #1840, section 5).
    unresolved = u.isna() & ~no_unit
    source_unit = f'Unknown [Nigeria {quarter} {prefix}q2b=' + unit_text + ']'
    u = u.mask(unresolved, source_unit).fillna(U_UNKNOWN)

    total, total_status = _amount(active[prefix + 'q2a'])
    factor, factor_status = _amount(active[prefix + 'q2_cvn'])
    fields = [_amount(active[prefix + field]) for _, field, _ in _CHANNELS]
    combined = fields[0][0].fillna(0) + fields[1][0].fillna(0)
    # Known source operands alone must fit within Q2; blank is not a
    # contribution to the output, only absent from this lower-bound check.
    inconsistent = combined.gt(total + 1e-6 * total.abs().clip(lower=1))
    if inconsistent.any():
        raise OwnGiftUnavailableError(f'{quarter}: {int(inconsistent.sum())} W4 own/gift amounts exceed Q2')

    pieces = []
    for (channel, field, label), (quantity, status) in zip(_CHANNELS, fields):
        product = quantity * factor
        usable = quantity.notna() & unit_status.eq('decoded') & factor_status.eq('positive')
        metric = pd.Series('reported_factor', index=active.index, dtype='string')
        metric.loc[~np.isfinite(product)] = 'invalid_conversion'
        metric.loc[~factor_status.eq('positive')] = 'unavailable_factor'
        metric.loc[~unit_status.eq('decoded')] = 'unavailable_unit'
        metric.loc[quantity.isna()] = 'unavailable_quantity'
        piece = pd.DataFrame({
            't': quarter, 'i': hhid, 'j': j, 'u': u, 's': channel,
            'Quantity': quantity, 'Quantity_kg': product.where(usable & np.isfinite(product)),
            'RecallDays': pd.Series(7, index=active.index, dtype='Int64'),
            'ConsumptionSource': pd.Series(label, index=active.index, dtype='string'),
            'Operand': pd.Series(prefix + field, index=active.index, dtype='string'),
            'QuantityStatus': status, 'UnitStatus': unit_status,
            'MetricStatus': metric, 'FactorStatus': factor_status,
            'TotalStatus': total_status, 'ItemStatus': item_status,
        }).set_index(_INDEX)
        pieces.append(piece)
    result = pd.concat(pieces).sort_index()
    if not result.index.is_unique:
        # Splitting the published grain or summing partial contributors would
        # obscure the source observation. The two releases have no conflicts.
        raise OwnGiftUnavailableError(f'{quarter}: W4 canonical own/gift observation key collision')
    return result


def _read_visit(quarter, path, prefix):
    wanted = set(_operands(prefix))
    if not path.with_name(path.name + '.dvc').is_file():
        raise OwnGiftUnavailableError(f'{quarter}: missing W4 source sidecar {path.name}.dvc')
    try:
        with _open_source_blob(path) as stream:
            # pandas mangles duplicate CSV headers before applying usecols.
            # Authenticate the selected names on the original header instead,
            # and use its positions for a one-pass projection (no reopen).
            header = next(csv.reader([stream.readline().decode('utf-8-sig')], strict=True), [])
            counts = Counter(header)
            missing = sorted(col for col in wanted if counts[col] == 0)
            if missing:
                raise OwnGiftUnavailableError(f'{quarter}: missing W4 operand header(s) {missing}')
            duplicate = sorted(col for col in wanted if counts[col] > 1)
            if duplicate:
                raise OwnGiftUnavailableError(f'{quarter}: duplicate W4 operand header(s) {duplicate}')
            names = [col if col in wanted else f'__unread_{n}' for n, col in enumerate(header)]
            return pd.read_csv(stream, header=None, names=names, usecols=lambda col: col in wanted,
                               dtype='string', keep_default_na=False)
    except (OSError, DvcException, csv.Error, UnicodeDecodeError,
            pd.errors.ParserError, pd.errors.EmptyDataError) as exc:
        raise OwnGiftUnavailableError(f'{quarter}: cannot read W4 source {path.name}') from exc


def _build():
    parts = []
    for quarter, (relative, prefix) in _SOURCES.items():
        path = (Path(__file__).resolve().parent / relative).resolve()
        parts.append(_physical_quantities(_read_visit(quarter, path, prefix), quarter))
    return pd.concat(parts).sort_index()


if __name__ == '__main__':
    to_parquet(_build(), 'food_own_gift_7d.parquet')
