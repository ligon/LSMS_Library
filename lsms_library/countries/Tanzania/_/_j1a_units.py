"""Tanzania 2020-21 alternate food form J1A: its Q3/Q5/Q6 units (GH #1972).

Own module, as ``_hh_crop_sales.py`` is, because
``tests/test_gh905_tanzania_signed_sums.py`` pins ``tanzania.py``'s digest.
The 2020-21 wave script ``food_acquired.py`` imports it, and
``_/derivations.yml`` names ``derive_j1a_units`` and
``inputs_j1a_unit_from_q2_labels``.

The release labels only codes 1-4 (kilograms, grams, litres, millilitres) of
``hh_ja03_1`` / ``hh_ja05_1`` / ``hh_ja06_1``, and the questionnaire (PDF
p.39) says "QUESTIONS 3, 5, 6: USE CODES FROM QUESTION 2B", whose list is
those four metric codes.  Codes 5-20 occur anyway, unlabelled in the .dta and
in DDI 5639.  Codes 5-19 are read by the same form's LABELLED Q2 list
(``hh_ja02_1``), which the questionnaire prints in the same order: an
inference of meaning from another variable's labels, so a registered
derivation, ``Tanzania::food_acquired::j1a-unit-from-q2-labels`` (maintainer
ruling 2026-12-12, option (a)).  Code 20 is OTHER (SPECIFY) and the release
carries no specify text, so it is the missing-unit sentinel ``Unknown``,
exactly as an absent unit is (Malawi ruling @ligon 2026-10-18; Tanzania's own
``plot_inputs``, #1041): it is not decoded and carries no key.
"""
from pathlib import Path

import pandas as pd

from lsms_library.derivations import COLUMN as DERIVATION_COLUMN
from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import U_UNKNOWN

DERIVATION_KEY = 'Tanzania::food_acquired::j1a-unit-from-q2-labels'

#: The four codes the release labels (spelt in the plural), converted to
#: kilograms with J1's factors, so a metric J1A row is served like a J1 row.
J1A_METRIC_UNITS = {'kilograms': 1, 'grams': 0.001, 'litres': 1, 'millilitres': 0.001}

#: Codes 5-19 under Q2's labelled list, in Q2's own spellings.  Code 5 is J1's
#: ``piece``; the others get ``u`` labels of their own through the ``u`` table
#: of ``_/categorical_mapping.org``.
J1A_DECODED_UNITS = {5: 'piece', 6: 'heap', 7: 'bunch', 8: 'splinter', 9: 'spoon',
                     10: 'bowl', 11: 'cane', 12: 'jug', 13: 'tin', 14: 'bucket',
                     15: 'cup', 16: 'bottle', 17: 'glass', 18: 'basket', 19: 'gallon'}

#: OTHER (SPECIFY), released with no specify text: no unit recorded.
J1A_OTHER_SPECIFY = 20

_SOURCES = (('quant_purchase', 'unit_purchase'),
            ('quant_own', 'unit_own'),
            ('quant_inkind', 'unit_inkind'))


def derive_j1a_units(df):
    """J1A's per-source quantity and unit, in J1's vocabulary.

    ``df`` is the wide frame ``tanzania.food_acquired`` returns for
    ``hh_sec_ja1``.  A labelled (metric) unit becomes 'kg' with the quantity
    scaled; a code 5-19 becomes its ``J1A_DECODED_UNITS`` label with the
    quantity as recorded (no integer floor on a piece count, unlike J1's 'p'
    sentinel); code 20, and a positive quantity with no unit, become
    ``U_UNKNOWN``.  A zero quantity or spend is a non-report, as
    ``new_harmonize_units()`` makes it for J1.  Any other unit value raises.
    """
    df = df.copy()
    for q, u in _SOURCES:
        qty = pd.to_numeric(df[q], errors='coerce')
        label = pd.Series(pd.NA, index=df.index, dtype='object')
        factor = pd.Series(1.0, index=df.index)
        for value in df[u].dropna().unique():
            rows = (df[u] == value).to_numpy()
            if isinstance(value, str):
                key = value.strip().lower()
                if key not in J1A_METRIC_UNITS:
                    raise ValueError(f"J1A {u}: unexpected unit label {value!r}")
                label[rows] = 'kg'
                factor[rows] = J1A_METRIC_UNITS[key]
            else:
                code = int(value)
                if code != value:
                    raise ValueError(f"J1A {u}: unexpected unit code {value!r}")
                if code in J1A_DECODED_UNITS:
                    label[rows] = J1A_DECODED_UNITS[code]
                elif code == J1A_OTHER_SPECIFY:
                    label[rows] = U_UNKNOWN
                else:
                    raise ValueError(f"J1A {u}: unexpected unit code {value!r}")
        label[df[u].isna().to_numpy() & (qty > 0).to_numpy()] = U_UNKNOWN
        df[q] = (qty * factor).where(qty != 0)
        df[u] = label
    value = pd.to_numeric(df['value_purchase'], errors='coerce')
    df['value_purchase'] = value.where(value != 0)
    return df


def stamp_j1a_unit_derivation(df):
    """Stamp ``Derivation`` on the canonical J1A rows whose unit was decoded.

    ``df`` is J1A's canonical ``(t, i, j, u, s)`` frame, after every reshape.
    A decoded label is one of ``J1A_DECODED_UNITS``'s values; a metric unit is
    'kg' and code 20 or no unit is ``U_UNKNOWN``, so neither is stamped.
    """
    decoded = df.index.get_level_values('u').isin(list(J1A_DECODED_UNITS.values()))
    out = df.copy()
    out[DERIVATION_COLUMN] = pd.array([DERIVATION_KEY if d else pd.NA for d in decoded],
                                      dtype='string')
    return out


def _j1a_item_labels():
    """{J1A raw item label -> served Preferred Label}, from ``harmonize_food``."""
    hf = df_from_orgfile(str(countries_root() / 'Tanzania' / '_' / 'categorical_mapping.org'),
                         name='harmonize_food')
    return {raw.strip(): pref for raw, pref in zip(hf['2020-21 J1A'], hf['Preferred Label'])
            if isinstance(raw, str) and raw.strip()}


def inputs_j1a_unit_from_q2_labels():
    """The raw ``hh_sec_ja1`` rows at ``(t, i, j)``, ``j`` the served item.

    Every row with a positive Q3, Q5 or Q6 quantity recorded under a code 5-19,
    with the variables by their original names: the source unit and quantity,
    the spend, and Q2 (``hh_ja02_1`` / ``hh_ja02_2``), whose labels the decode
    borrows.  ``Country.derivation_inputs`` re-keys ``i`` through
    ``updated_ids``, so the frame joins the served rows on ``(t, i, j)``.
    """
    path = Path(countries_root()) / 'Tanzania' / '2020-21' / 'Data' / 'hh_sec_ja1.dta'
    raw = get_dataframe(path)
    keep = ['y5_hhid', 'itemcode', 'hh_ja02_1', 'hh_ja02_2', 'hh_ja03_1', 'hh_ja03_2',
            'hh_ja04', 'hh_ja05_1', 'hh_ja05_2', 'hh_ja06_1', 'hh_ja06_2']
    raw = raw[keep].copy()
    decoded = pd.Series(False, index=raw.index)
    for u, q in (('hh_ja03_1', 'hh_ja03_2'), ('hh_ja05_1', 'hh_ja05_2'),
                 ('hh_ja06_1', 'hh_ja06_2')):
        code = pd.to_numeric(raw[u].where(raw[u].map(lambda v: not isinstance(v, str))),
                             errors='coerce')
        decoded |= code.isin(list(J1A_DECODED_UNITS)) & (pd.to_numeric(raw[q], errors='coerce') > 0)
    out = raw[decoded.to_numpy()]
    items = _j1a_item_labels()
    out = out.assign(t='2020-21', i=out['y5_hhid'].astype(str),
                     j=out['itemcode'].astype(str).str.strip().map(items))
    return out.set_index(['t', 'i', 'j'])
