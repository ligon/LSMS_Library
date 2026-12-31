"""Build crop_production for Benin EHCVM 2018-19 (GAP 1, item-level).

Source file: s16c_me_ben2018.dta (agriculture crop/harvest module), and the parcel areas
of s16a_me_ben2018.dta, read only to judge a harvest (GH #2767).
One row per reported (field, parcel, crop) harvest record.  Harvest qty +
unit (s16cq12a / s16cq12b), sold qty + unit (s16cq16a / s16cq16b), sale
value (s16cq17), and the intercrop flag (s16cq07) are ALL recorded at this
plot-crop grain in 2018-19, so no cross-file join is needed.

Index = (t, i, plot_id, crop, u, condition); plot_id = "{s16cq02}_{s16cq03}" aligns with
plot_features' plot_id.  `i` is the Benin EHCVM composite household id built
with ``benin.i()`` from a (grappe, menage) Series, so it matches ``sample().i``
natively (100% intersection verified).

The rows are assembled by ``mapping.crop_rows``, which ``derivation_inputs`` reads
too; the condition fold and the schema tail are here.

KILOGRAMS (GH #2767, ruling @ligon 2026-12-31).  Quantity and u are as recorded in every
row.  ``Quantity_kg`` / ``Quantity_sold_kg`` are filled only where the household's own sale
price shows the number is kilograms; an impossible harvest or sale carries a key in
``Derivation`` and is served no kilograms.  The rule is ``benin.derive_harvest_units``.

CROP LABEL NOTE: Niger resolves the crop label through ``harmonize_food``
(keyed on Original Label).  Benin has no ``harmonize_food`` table, so the
mapping is loaded if present and otherwise the raw French crop label passes
through unchanged (Niger's ``_crop_labels`` already passes unmapped labels
through verbatim) — the native label IS the item identity.  ``u`` likewise
maps through Benin's ``u`` table with passthrough for the harvest-specific
units (Sac (100 Kg), Bassine, ...) not in that consumption-unit table.

``condition`` is the harvest's own "Etat du produit" (s16cq12c, GH #1436), read
by code and folded from five answers to three tokens; the column
``condition_native`` keeps the answer as recorded.
"""
import sys

sys.path.append('../../_/')
import pandas as pd
from lsms_library.ehcvm import crop_condition_codes, crop_condition_labels

import lsms_library.local_tools as tools
from lsms_library.local_tools import to_parquet
from benin import derive_harvest_units, plot_areas
from mapping import crop_rows


def _crop_conditions(codes):
    """Map raw "Etat du produit" codes (``convert_categoricals=False``) through
    ``harmonize_crop_condition_ehcvm1`` (GH #1436).  The table is read strictly:
    a missing table must not serve every row as the sentinel.  A blank or
    off-scheme code becomes ``unknown_condition``, a real value and never NA,
    because a null index key is deleted by the next ``groupby`` (GH #323 3b)."""
    table = tools.get_categorical_mapping(
        tablename='harmonize_crop_condition_ehcvm1', idxvars='Code',
        **{'Preferred Label': 'Preferred Label'})
    table = {int(code): token for code, token in table.items()}
    assert sorted(table) == [1, 2, 3, 4, 5], f'harmonize_crop_condition_ehcvm1: {table}'
    return crop_condition_codes(pd.to_numeric(codes, errors='coerce'), table).fillna('unknown_condition')


def _crop_condition_labels(labels):
    """The state as the survey recorded it, for ``condition_native``: *labels* is
    the column read with ``convert_categoricals=True``.  A blank stays NA, never a
    sentinel, because a column has no NaN-key hazard (ruling @ligon 2026-11-04,
    GH #1436)."""
    return crop_condition_labels(labels)


def _finish_crop_production(df, t):
    """Common tail: tag t, build the (t, i, plot_id, crop, u, condition) index, coerce
    numeric columns, and guarantee the full schema column set."""
    for col in ['Quantity', 'Quantity_sold', 'Value_sold']:
        df[col] = pd.to_numeric(df.get(col), errors='coerce').astype('Float64')
    if 'harvest_month' not in df.columns:
        df['harvest_month'] = pd.NA
    df['harvest_month'] = pd.to_numeric(df['harvest_month'], errors='coerce').astype('Float64')
    if 'intercropped' not in df.columns:
        df['intercropped'] = pd.NA
    df['intercropped'] = df['intercropped'].astype('boolean')
    df['t'] = t
    df['crop'] = df['crop'].astype('string')
    df['u'] = df['u'].astype('string')
    # Drop placeholder rows with no crop recorded (a parcel listed but no
    # crop grown / reported on the line).
    df = df[df['crop'].notna()]
    keep = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'Quantity',
            'Quantity_sold', 'Unit_sold', 'Value_sold', 'harvest_month', 'intercropped',
            'condition_native', 'Quantity_kg', 'Quantity_sold_kg', 'Derivation']
    df = df[[c for c in keep if c in df.columns]]
    df['condition'] = df['condition'].astype('string')
    df['condition_native'] = df['condition_native'].astype('string')
    df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition'])
    return df


# Named here as literals: the cache hash finds a script's source files in its text.
CROPS, PARCELS = '../Data/s16c_me_ben2018.dta', '../Data/s16a_me_ben2018.dta'

labels = tools.get_dataframe(CROPS, convert_categoricals=True)
codes = tools.get_dataframe(CROPS, convert_categoricals=False)
df = crop_rows(labels, codes, tools.get_dataframe(CROPS, categories_only=True))
# By code; the fold is ruled, see categorical_mapping.org (GH #1436).
df['condition'] = _crop_conditions(codes['s16cq12c'])
# What the fold cannot show: the answer as recorded, by label.
df['condition_native'] = _crop_condition_labels(labels['s16cq12c'])
# Kilograms where the number is one, and none where the harvest is impossible (GH #2767).
df = derive_harvest_units(df[df['crop'].notna()], plot_areas(PARCELS))

df = _finish_crop_production(df, '2018-19')

assert len(df) > 0, 'crop_production 2018-19 produced no rows'
to_parquet(df, 'crop_production.parquet')
