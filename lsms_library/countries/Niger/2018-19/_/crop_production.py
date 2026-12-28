"""Build crop_production for Niger EHCVM 2018-19 (GAP 1, item-level).

Harvest records from s16c_me_ner2018.dta (agriculture crop/harvest module).
One row per reported (field, parcel, crop) harvest record.  Harvest qty +
unit (s16cq12a / s16cq12b), sold qty + unit (s16cq16a / s16cq16b -> the
``Unit_sold`` column, GH #824), sale
value (s16cq17), and the intercrop flag (s16cq07) are ALL recorded at this
plot-crop grain in 2018-19. The partial Quantity_kg estimate uses the food
NSU release for Tia of Grain only (GH #1555).

Index = (t, i, plot_id, crop, u, condition, production_obs); plot =
"{s16cq02}_{s16cq03}" aligns with plot_features' plot_id.  ``condition`` is the
harvest's own "Etat du produit" (s16cq12c, GH #1436), folded from five answers
to three tokens; the column ``condition_native`` keeps the answer as recorded.
``Condition_sold`` is the state of what was sold (s16cq16c, the same code list,
through the same fold, GH #1462), NA on a line with no sale, and
``condition_sold_native`` keeps that answer as recorded.
The index is unique without a line coordinate, so ``production_obs`` is the
``unresolved_observation`` sentinel (GH #1360).  See
niger.py:_finish_crop_production for the shared schema tail and the GAP-1
design note.

GH #2203: a line answering s16cq10 ("finished?") Non with a recorded s16cq12a is a
harvest so far, not the season's, and carries ``Niger::crop_production::harvest-to-date``
(``ehcvm.stamp_harvest_to_date``; Mali's #1437 key).  The value is unchanged.  The answer
is attached after the shared tail, by position, so niger.py (which the ECVMA waves share)
is not edited.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from lsms_library.ehcvm import stamp_harvest_to_date, _serve_harvest_status
from mapping import (HARVEST_TO_DATE_KEY, TIA_GRAIN_KEY, derive_tia_grain_kg,
                     tia_grain_rows)
from niger import (i as niger_i, _crop_maps, _crop_labels, _unit_labels,
                   _crop_conditions, _crop_condition_labels, _crop_sold_conditions,
                   _finish_crop_production)


# convert_categoricals=True so crop / unit value labels arrive as the
# strings that harmonize_food / the u table key on.
src = get_dataframe('../Data/s16c_me_ner2018.dta', convert_categoricals=True)
src_codes = get_dataframe('../Data/s16c_me_ner2018.dta', convert_categoricals=False)
# Literal path so the 2021-22 NSU sidecar enters this wave's input hash.
kg_inputs = tia_grain_rows(src_codes, '../Data/s16c_me_ner2018.dta',
                           '../../2021-22/Data/ehcvm_nsu_ner2021.dta')

crop_map, unit_map = _crop_maps()

hh = src.apply(lambda r: niger_i(pd.Series([r['grappe'], r['menage']],
                                           index=['grappe', 'menage'])), axis=1)
field = src_codes['s16cq02'].apply(format_id)
parcel = src_codes['s16cq03'].apply(format_id)
plot = field.astype(str) + '_' + parcel.astype(str)

# intercrop: s16cq07 == 'Association de cultures' (code 2) -> True, 'Pure' -> False
intercropped = src['s16cq07'].map({'Association de cultures': True, 'Pure': False})

df = pd.DataFrame({
    'i':             hh.values,
    'plot_id':          plot.values,
    'crop':          _crop_labels(src_codes['s16cq04'], src['s16cq04'], crop_map).values,
    'u':             _unit_labels(src['s16cq12b'], unit_map).values,
    # By code: the 2021-22 code list is different, see categorical_mapping.org.
    'condition':     _crop_conditions(src_codes['s16cq12c'],
                                      'harmonize_crop_condition_ehcvm1').values,
    # What the fold above cannot show: the answer as recorded (ruling
    # @ligon 2026-11-04).  By label, from the converted read.
    'condition_native': _crop_condition_labels(src['s16cq12c']).values,
    'Quantity':      src['s16cq12a'].values,
    'Quantity_kg':   derive_tia_grain_kg(kg_inputs).values,
    'Quantity_sold': src['s16cq16a'].values,
    'Value_sold':    src['s16cq17'].values,
    # The SOLD unit (s16cq16b), a second unit on the same line (GH #824);
    # identical 9-label set to the harvest unit s16cq12b, same `u` table.
    'Unit_sold':     _unit_labels(src['s16cq16b'], unit_map).values,
    # The SOLD state (s16cq16c): the harvest's code list and fold (GH #1462).
    'Condition_sold': _crop_sold_conditions(src_codes['s16cq16c'],
                                            'harmonize_crop_condition_ehcvm1').values,
    # What that fold cannot show, the sold-side twin of condition_native (ruling
    # @ligon 2026-11-05).
    'condition_sold_native': _crop_condition_labels(src['s16cq16c']).values,
    'intercropped':  intercropped.values,
})

# GH #2203: s16cq10 is this wave's "finished?" gate (2021-22 asks it at s16cq11).  By
# label, bound here to code 2.  The shared tail keeps only lines with a crop, in order.
finished = src['s16cq10'].astype('string').str.strip()
assert (finished.eq('Non').fillna(False).to_numpy(dtype=bool)
        == pd.to_numeric(src_codes['s16cq10'], errors='coerce').eq(2).to_numpy(dtype=bool)).all(), \
    'crop_production 2018-19: s16cq10 Non is not code 2'
line = df['crop'].notna().to_numpy()
finished, line_i, line_plot = (finished[line], df.loc[line, 'i'], df.loc[line, 'plot_id'])

df = _finish_crop_production(df, '2018-19')
df['Derivation'] = pd.Series(TIA_GRAIN_KEY, index=df.index, dtype='string').where(
    df['Quantity_kg'].notna())
assert len(df) == len(finished) \
    and (df.index.get_level_values('i') == line_i.to_numpy()).all() \
    and (df.index.get_level_values('plot_id') == line_plot.to_numpy()).all(), \
    'crop_production 2018-19: the shared tail moved a line'
df['finished'] = finished.to_numpy()
df['HarvestStatusCode'] = src_codes.loc[line, 's16cq10'].to_numpy()
df = stamp_harvest_to_date(df, HARVEST_TO_DATE_KEY)
df = _serve_harvest_status(df, labelled_three=False)

assert df.index.is_unique, 'crop_production 2018-19 repeats a native harvest line'
assert len(df) > 0, 'crop_production 2018-19 produced no rows'
to_parquet(df, 'crop_production.parquet')
