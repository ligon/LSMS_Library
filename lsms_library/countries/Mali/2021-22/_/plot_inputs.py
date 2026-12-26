"""Own EHCVM 2021 parcel and household input reports, never pooled."""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))

from lsms_library._parcel_operand import attach_wave, capture_wave
from lsms_library.ehcvm import derive_unknown_manure_total, stamp_unknown_manure_total
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b
from lsms_library.local_tools import get_dataframe, to_parquet
from mali import (_EHCVM_INORGANIC_SLOTS, _ehcvm_parcel_inputs, _input_labels,
                  applied_s16b_lines, ehcvm21_i as household_id, ehcvm_acquisition_units,
                  ehcvm_plot_inputs_with_parcels)
from s16b_header_adapter import s16b_plot_inputs_for_wave


WAVE = '2021-22'
_USE = (('s16aq22', None, 'manure_use'), ('s16aq30', None, 'phytosanitary'))
_TYPES = (
    ('s16aq24a', 's16aq24b', 'manure'),
    ('s16aq31a1', 's16aq31a2', 'pesticide'),
    ('s16aq31b1', 's16aq31b2', 'fungicide'),
    ('s16aq31c1', 's16aq31c2', 'herbicide'),
    ('s16aq31d1', 's16aq31d2', 'other_phytosanitary'),
)
# Own v01 numeric cards, independently checked for every field (ledger #1696).
# Identical menus do not let one slot borrow a unit from another. Q24b does
# not state bag weights. Its code 9 is a dump truck, not v02 (2018)'s Other.
_Q29 = {'1': 'Kg', '2': 'Tonne', '3': 'Sac', '4': 'Autre'}
_Q31 = {'1': 'Gramme', '2': 'Kg', '3': 'Litre', '4': 'Sachet'}
_UNIT_CARDS = {
    's16aq24b': {
        '1': 'Kg', '2': 'Gros sac', '3': 'Sac moyen', '4': 'Petit sac',
        '5': 'Cart (donkey)', '6': 'Cart (ox)', '7': 'Seau', '8': 'Panier',
        '9': 'Camion benne', '10': 'Autre',
    },
    **{f's16aq29{slot}2': _Q29 for slot in 'abcd'},
    **{f's16aq31{slot}2': _Q31 for slot in 'abcd'},
}


def ehcvm_2021_parcel_inputs(raw):
    """Adapt own numeric Stata fields to Mali's checked s16a slot projector."""
    labels = _input_labels(pd.Series([code for _, _, code in _TYPES]))
    if labels.isna().any() or labels.str.endswith('?').any():
        raise ValueError('harmonize_input must map Mali s16a manure and phytosanitary amounts')
    types = [(amount, unit, label) for (amount, unit, _), label in zip(_TYPES, labels)]
    slots = (*_EHCVM_INORGANIC_SLOTS, *_USE, *types)
    keys = ('grappe', 'menage', 's16aq02', 's16aq03')
    columns = [*keys, *(c for field, unit, _ in slots for c in (field, unit) if c is not None)]
    if not raw.columns.is_unique:
        raise ValueError(f'plot_inputs {WAVE} s16a repeats a source column')
    missing = [c for c in columns if c not in raw]
    if missing:
        raise ValueError(f'plot_inputs {WAVE} s16a lacks {missing}')
    src = raw.loc[:, columns].copy()
    for field in src:
        dtype = src[field].dtype
        if not pd.api.types.is_numeric_dtype(dtype) or pd.api.types.is_bool_dtype(dtype):
            raise ValueError(f'plot_inputs {WAVE} s16a {field} requires numeric source data')

    for field, unit, _ in slots:
        if unit is None:
            values = src[field]
            if (values.notna() & ~values.isin((1, 2))).any():
                raise ValueError(f'plot_inputs {WAVE} s16a {field} use codes not 1/2')
            src[field] = values.map({1: 'Oui', 2: 'Non'}).astype('string')
            continue

        quantity = src[field]
        if not np.isfinite(quantity.dropna()).all():
            raise ValueError(f'plot_inputs {WAVE} s16a {field} requires finite quantities')
        # Q24a's partially labelled 98 means unknown quantity, even with a
        # recorded unit. Keep Q22 independent. No other quantity is masked.
        if field == 's16aq24a':
            quantity = quantity.mask(quantity.eq(98))
        src[field] = quantity
        codes = src[unit].where(quantity.notna())
        if not codes.dropna().mod(1).eq(0).all():
            raise ValueError(f'plot_inputs {WAVE} s16a {unit} requires integral unit codes')
        src[unit] = codes.astype('Int64')

    return _ehcvm_parcel_inputs(src, WAVE, slots, unit_cards=_UNIT_CARDS)


def build():
    raw = get_dataframe('../Data/s16b_me_mli2021.dta', convert_categoricals=False)
    # GH #2214. Check the reviewed source lines before mapping units.
    raw, reviewed = correct_s16b(raw, country='Mali', wave='2021-22')
    household = s16b_plot_inputs_for_wave(raw, '2021-22', household_id=household_id)
    # GH #2299: the purchase and gift units in the applied u's spelling (Kg, Charretée).
    household = ehcvm_acquisition_units(household, '2021-22')
    with capture_wave('../Data/s16a_me_mli2021.dta', country='Mali',
                      wave='2021-22', table='plot_inputs') as source_evidence:
        s16a = get_dataframe('../Data/s16a_me_mli2021.dta', convert_categoricals=False)
    # GH #2343 (ruling @ligon 2026-12-23): an organic total of 98 is unknown where one of the
    # household's own 16A.24 amounts is the corralling code 98.  The line and its unit stay.
    blank = derive_unknown_manure_total(applied_s16b_lines(raw, household), s16a)
    household = stamp_unknown_manure_total(household, blank, 'Mali')
    parcels = ehcvm_2021_parcel_inputs(s16a)
    frame = ehcvm_plot_inputs_with_parcels(household, parcels)
    frame = stamp_s16b(frame, reviewed, country='Mali', wave='2021-22')
    attach_wave(frame, source_evidence, country='Mali',
                wave='2021-22', table='plot_inputs')
    to_parquet(frame, 'plot_inputs.parquet')


if __name__ == '__main__':
    build()
