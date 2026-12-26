"""IHS2 rainy plots (O) and dimba gardens (R) report input payments per plot.

O14 records *application* slots. O15 asks for one payment for all fertilizer
used on the plot. The group-use question carries the payment unless there
is one identified application to which it belongs. R has no application slots.
"""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))
from malawi import (NOT_CROP_SPECIFIC, UNKNOWN_CROP, _input_labels, _seed_source_reference,
                    _use_answer)
from lsms_library.local_tools import format_id, get_dataframe, to_parquet
from lsms_library.transformations import U_UNKNOWN

WAVE = '2004-05'
FERTILIZER = 'Fertilizer (all types)?'
MANURE = 'Organic Fertilizer?'
PURCHASED_SEED = 'Used purchased seed or seedlings?'
UNTYPED = 'Fertilizer (unknown type)'
UNITS = {1: 'Kilogramme', 2: '50 kg Bag', 3: 'Other (Specify)'}
GRAIN = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']


def _numeric(raw, field):
    return pd.to_numeric(raw[field], errors='raise').astype('Float64')


def _household_screen(ids, filters, field):
    """O01 or R02 in Filters, independent of each plot's own use answers (#2211)."""
    codes = ids.map(filters[field])
    answers = codes.map({1: 'yes', 2: 'no', 0: 'unlabelled_0'}).astype('string')
    if (codes.notna() & answers.isna()).any():
        raise ValueError(f'Malawi IHS2 unknown {field} screen')
    return answers.fillna('no-answer').where(ids.isin(filters.index), 'unobserved')


def _binding(answer, amount_present):
    """Keep even a recorded zero when the plot gate is blank or No."""
    status = pd.Series(pd.NA, index=answer.index, dtype='string')
    status.loc[amount_present & answer.isna()] = 'recorded_without_use_answer'
    status.loc[amount_present & answer.eq(False)] = 'recorded_after_No_to_use'
    return status


def _plots(raw, section, reference, filters):
    """One source row per plot, with gate answers and applied amounts kept apart."""
    columns = (('o13', 'o15', 'o16', 'o17', 'o19') if section == 'o'
               else ('r14', 'r16', 'r17', 'r18', 'r20'))
    fertilizer, total, manure, seed, bought = columns
    rainy = section == 'o'
    raw = raw.reset_index(drop=True)
    identity = pd.DataFrame({
        'i': raw['case_id'].map(format_id), 'plot_id': raw['plotid'].map(format_id),
    }).astype('string')
    if identity.isna().any(axis=None) or identity.duplicated().any():
        raise ValueError(f'Malawi IHS2 section {section}: missing or repeated plot')
    identity['t'] = WAVE
    identity['season'] = 'rainy' if rainy else 'dimba'
    identity['Household_screen'] = _household_screen(
        raw['case_id'], filters, 'o01' if rainy else 'r02')
    row = 'row:' + reference + ':' + pd.Series(np.arange(len(raw)), dtype='string')
    pieces = []

    def use_answer(gate, label, payment=None):
        # The answer concerns use. Even the seed question does not ask
        # whether this household made a purchase during the season.
        answer = _use_answer(raw, gate)
        keep = answer.notna()
        x = identity.copy()
        x['input'] = label
        x['crop'] = UNKNOWN_CROP if gate == seed else NOT_CROP_SPECIFIC
        x['u'] = U_UNKNOWN
        x['input_obs'] = row + '/field:' + gate
        x['Applied'] = answer
        if payment is not None:
            keep |= payment.notna()
            x['Value_purchased'] = payment
            x['Binding_status'] = _binding(answer, payment.notna())
        pieces.append(x.loc[keep])

    pay = _numeric(raw, total)
    if rainy:
        slots = [('o14a', 'o14b', 'o14c'), ('o14e', 'o14f', 'o14g')]
        # O14e = 0 means End of list. An amount is evidence of an
        # application even when its type is missing. A source alone is not.
        typed = [raw[kind].gt(0).fillna(False) for kind, _, _ in slots]
        present = [known | raw[q].notna() for known, (_, q, _) in zip(typed, slots)]
        single = (present[0] ^ present[1]) & (typed[0] | typed[1])
        repeated = raw.o14a.eq(raw.o14e).astype('boolean').where(typed[0] & typed[1])
        gate = _use_answer(raw, fertilizer)
        for (kind, quantity, unit), used in zip(slots, present):
            rows = identity.loc[used].copy()
            rows['input_obs'] = row[used] + '/field:' + kind
            types = raw.loc[used, kind].replace(0, pd.NA)
            rows['input'] = _input_labels(types).mask(types.isna(), UNTYPED)
            rows['crop'] = NOT_CROP_SPECIFIC
            rows['Repeated_type'] = repeated[used]
            rows['Quantity'] = _numeric(raw, quantity)[used]
            rows['u'] = raw.loc[used, unit].map(UNITS).astype('string').fillna(U_UNKNOWN)
            rows['Value_purchased'] = pay.where(single)[used]
            rows['Binding_status'] = _binding(
                gate[used], rows.Quantity.notna() | rows.Value_purchased.notna())
            pieces.append(rows)
        pay = pay.mask(single)
    use_answer(fertilizer, FERTILIZER, pay)
    use_answer(manure, MANURE)
    use_answer(seed, PURCHASED_SEED, _numeric(raw, bought))
    return pd.concat(pieces, ignore_index=True)


def assemble(o, r, o_ref, r_ref, filters):
    screens = filters.set_index('case_id', verify_integrity=True)
    rows = pd.concat([_plots(o, 'o', o_ref, screens), _plots(r, 'r', r_ref, screens)],
                     ignore_index=True)
    if rows['input'].isna().any():
        raise ValueError('Malawi IHS2 input lacks a type')
    for field, dtype in [('Quantity_purchased', 'Float64'), ('Purchased', 'boolean'),
                          ('Improved', 'boolean')]:
        rows[field] = pd.Series(pd.NA, index=rows.index, dtype=dtype)
    return rows.astype({**dict.fromkeys(GRAIN + ['season', 'Household_screen', 'Binding_status'], 'string'),
                        'Repeated_type': 'boolean', 'Applied': 'boolean',
                        'Quantity': 'Float64', 'Value_purchased': 'Float64'}
                       ).set_index(GRAIN, verify_integrity=True)


def build_wave():
    o_file, r_file = '../Data/sec_o.dta', '../Data/sec_r.dta'
    o = get_dataframe(o_file, convert_categoricals=False, missing_codes=False)
    r = get_dataframe(r_file, convert_categoricals=False, missing_codes=False)
    filters = get_dataframe('../Data/Filters.dta', convert_categoricals=False, missing_codes=False)
    return assemble(o, r, _seed_source_reference(o_file, script_path=__file__),
                    _seed_source_reference(r_file, script_path=__file__), filters)


if __name__ == '__main__':
    to_parquet(build_wave(), 'plot_inputs.parquet')
