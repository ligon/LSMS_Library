"""plot_inputs, Tanzania: what the household paid for each input (GH #2395).

The two modern rounds ask the payment on the same line as the use: once per
plot and input in AG_SEC_3A, once per plot and crop in AG_SEC_4A.  So every
payment has its own row in ``plot_inputs_for_wave``'s table, and this module
adds it there as ``Value_purchased`` (shillings, as recorded).  It adds no row
and changes no other column.

A separate module because ``tanzania.py`` is held by the whole-file digests of
``tests/tanzania_crop_marker_oracle.py``.  The price is that the lines are
paired back to the rows by their keys.  A payment above 0 with no row or on an
input marked as not used, any payment with two rows, and a negative one are
errors, never a silent drop or a silent sum.
"""
import pandas as pd

from lsms_library.local_tools import format_id
from tanzania import _CROP_MODULES, _plot_harmonized_codes, _yn_true

KEYS = ['i', 'plot_id', 'input', 'input_obs']

# AG_SEC_3A, "What was the total value of ... purchased? (TSH)", per plot:
# (used?, payment, input).  A fertilizer is named by its product code, ag3a_48 / ag3a_55.
_PLOT_PAYMENTS = (('ag3a_41', 'ag3a_45', 'Organic Fertilizer'),
                  ('ag3a_47', 'ag3a_51', 'ag3a_48'),
                  ('ag3a_54', 'ag3a_58', 'ag3a_55'),
                  ('ag3a_60', 'ag3a_63', 'Herbicide'),
                  ('ag3a_65a', 'ag3a_65c', 'Pesticide'))


def payment_lines(sec3a, sec4a, colmap):
    """One line per recorded payment: ``KEYS`` + ``Value_purchased`` + ``used``.

    A recorded 0 is a line (nothing was paid); a blank is not (the question was
    not reached or not answered).  ``used`` is the plot's own answer on that
    input or fertilizer slot; every seed line is a use.
    """
    def lines(raw, column, name, obs, used=True):
        out = pd.DataFrame({
            'i': raw[colmap['hhid']].map(format_id),
            'plot_id': raw[colmap['plot']].map(format_id),
            'input': name, 'input_obs': obs,
            'used': pd.Series(used, index=raw.index, dtype=bool),
            'Value_purchased': pd.to_numeric(raw[column], errors='coerce').astype('Float64')})
        return out.dropna(subset=['Value_purchased'])

    products = _plot_harmonized_codes('harmonize_input')
    pieces = []
    for used, paid, name in _PLOT_PAYMENTS:
        if name.startswith('ag3a_'):
            name = (pd.to_numeric(sec3a[name], errors='coerce').astype('Int64')
                    .map(products).astype('string').fillna('Other Fertilizer'))
        pieces.append(lines(sec3a, paid, name, 'unresolved_observation',
                            _yn_true(sec3a[used]).fillna(False)))
    # ag4a_12 is asked only where some of the seed used was bought.
    crop = pd.to_numeric(sec4a[colmap['crop']], errors='coerce').astype('Int64')
    pieces.append(lines(sec4a, 'ag4a_12', 'Seed',
                        f"reported:{_CROP_MODULES['seasonal']}:" + crop.astype('string')))
    return pd.concat(pieces, ignore_index=True)


def with_payments(table, t, sec3a, sec4a, colmap):
    """``table`` (from ``plot_inputs_for_wave``) with ``Value_purchased``.

    Two payments share a row only where the table has already added their
    amounts: the same product named as first and second fertilizer on one plot
    (ruling @ligon 2026-10-23, GH #637).  Those payments are added too.
    """
    lines = payment_lines(sec3a, sec4a, colmap)
    for wrong, what in ((lines['Value_purchased'].lt(0), 'are negative'),
                        (lines['Value_purchased'].gt(0) & ~lines['used'],
                         'are on an input marked as not used')):
        if wrong.any():
            raise ValueError(f'plot_inputs {t}: {int(wrong.sum())} payments {what}, '
                             f'e.g. {tuple(lines.loc[wrong, KEYS].iloc[0])!r}')
    # A 0 says nothing where the input or slot was not used, or has no row.
    lines = lines[lines['used']]
    paid = lines.groupby(KEYS, dropna=False)['Value_purchased'].sum()
    rows = pd.MultiIndex.from_frame(table.index.to_frame(index=False)[KEYS].astype('string'))
    if rows[rows.isin(paid.index)].duplicated().any():
        raise ValueError(f'plot_inputs {t}: a payment matches more than one row')
    lost = paid.index[~paid.index.isin(rows) & paid.gt(0).to_numpy(dtype=bool)]
    if len(lost):
        raise ValueError(f'plot_inputs {t}: {len(lost)} payments have no row, e.g. {lost[0]!r}')
    out = table.copy()
    out['Value_purchased'] = paid.reindex(rows).array
    return out
