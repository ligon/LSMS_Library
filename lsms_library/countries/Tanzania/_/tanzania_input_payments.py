"""plot_inputs, Tanzania: what the household paid for each input (GH #2395).

The two modern rounds ask the payment on the same line as the use: once per
plot and input in AG_SEC_3A, once per plot and crop in AG_SEC_4A.  So every
payment has its own row in ``plot_inputs_for_wave``'s table, and this module
adds it there as ``Value_purchased`` (shillings, as recorded).  It adds no row
and changes no other column.

A separate module because ``tanzania.py`` is held by the whole-file digests of
``tests/tanzania_crop_marker_oracle.py``.  The price is that the lines are
paired back to the rows by their keys; a payment above 0 with no row, or any
payment with two, is an error, never a silent drop.
"""
import pandas as pd

from lsms_library.local_tools import format_id
from tanzania import _CROP_MODULES, _plot_harmonized_codes

KEYS = ['i', 'plot_id', 'input', 'input_obs']

# AG_SEC_3A, "What was the total value of ... purchased? (TSH)", per plot:
# (payment, input).  A fertilizer is named by its product code, ag3a_48 / ag3a_55.
_PLOT_PAYMENTS = (('ag3a_45', 'Organic Fertilizer'), ('ag3a_51', 'ag3a_48'),
                  ('ag3a_58', 'ag3a_55'), ('ag3a_63', 'Herbicide'),
                  ('ag3a_65c', 'Pesticide'))


def payment_lines(sec3a, sec4a, colmap):
    """One line per recorded payment: ``KEYS`` + ``Value_purchased``.

    A recorded 0 is a line (nothing was paid); a blank is not (the question was
    not reached or not answered).
    """
    def lines(raw, column, name, obs):
        out = pd.DataFrame({
            'i': raw[colmap['hhid']].map(format_id),
            'plot_id': raw[colmap['plot']].map(format_id),
            'input': name, 'input_obs': obs,
            'Value_purchased': pd.to_numeric(raw[column], errors='coerce').astype('Float64')})
        return out.dropna(subset=['Value_purchased'])

    products = _plot_harmonized_codes('harmonize_input')
    pieces = []
    for paid, name in _PLOT_PAYMENTS:
        if name.startswith('ag3a_'):
            name = (pd.to_numeric(sec3a[name], errors='coerce').astype('Int64')
                    .map(products).astype('string').fillna('Other Fertilizer'))
        pieces.append(lines(sec3a, paid, name, 'unresolved_observation'))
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
    paid = lines.groupby(KEYS, dropna=False)['Value_purchased'].sum()
    rows = pd.MultiIndex.from_frame(table.index.to_frame(index=False)[KEYS].astype('string'))
    if rows[rows.isin(paid.index)].duplicated().any():
        raise ValueError(f'plot_inputs {t}: a payment matches more than one row')
    # A 0 for an input the plot did not use has no row and says nothing.
    lost = paid.index[~paid.index.isin(rows) & paid.gt(0).to_numpy(dtype=bool)]
    if len(lost):
        raise ValueError(f'plot_inputs {t}: {len(lost)} payments have no row, e.g. {lost[0]!r}')
    out = table.copy()
    out['Value_purchased'] = paid.reindex(rows).array
    return out
