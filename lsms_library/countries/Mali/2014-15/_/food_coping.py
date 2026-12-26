"""Build food_coping (rCSI coping-strategies day-counts) for Mali EACI 2014-15.

Source: EACIMEN_p2.dta, household questionnaire Section 17 ("Sécurité
alimentaire").  s17q02a..s17q02e are the standard reduced Coping
Strategies Index (rCSI) battery — "Au cours des 7 derniers jours, nombre
de jours à ..." — i.e. the number of days (0-7) in the last 7 the
household used each strategy.  The five items appear in the canonical
CSI order:

    s17q02a  consommer des aliments moins chers          -> LessPreferred
    s17q02b  Réduire les quantités consommées (portions) -> LimitPortion
    s17q02c  Réduire le nombre de repas par jour         -> ReduceMeals
    s17q02d  Réduire les quantités (adultes, p/ enfants) -> RestrictAdults
    s17q02e  Emprunter de la nourriture / compter sur l'aide -> BorrowFood

On the numeric read, Tier A decodes code 9 ("Manquant"). Keep the
strategy row and mark DaysMissingCode True for this recorded answer,
False for a valid day count, including zero. Blank questions stay out.

Output is long-form, one row per (t, i, Strategy) with Days
(Int64, 0-7 or missing) and DaysMissingCode. The EAC-I household
identifier matches household_roster().i for this wave.
``v`` is NOT baked in — the framework joins it from sample().
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library import missing_codes
from lsms_library.local_tools import get_dataframe, to_parquet
from mali import eaci14_i as mali_i

WAVE = '2014-15'

# Canonical CSI-order -> Strategy name.
STRATEGY = {
    's17q02a': 'LessPreferred',
    's17q02b': 'LimitPortion',
    's17q02c': 'ReduceMeals',
    's17q02d': 'RestrictAdults',
    's17q02e': 'BorrowFood',
}

with missing_codes.collect_masks() as masks:
    src = get_dataframe('../Data/EACIMEN_p2.dta', convert_categoricals=False)

household = src.apply(lambda r: mali_i(pd.Series([r['grappe'], r['menage']])), axis=1)
pieces = []
for question, strategy in STRATEGY.items():
    days = pd.to_numeric(src[question], errors='coerce')
    # Native reads still have the 9. On a decoded read, distinguish it
    # from a genuine blank using the mask of this same source column.
    coded = days.eq(9).fillna(False)
    for mask in masks:
        if question in mask:
            hit = mask[question].copy()
            skips = mask.attrs.get(missing_codes.SKIP_ONLY_ATTR, {}).get(question, ())
            if skips:
                hit.iloc[list(skips)] = False
            coded |= hit
    keep = coded | days.isin(range(8))
    pieces.append(pd.DataFrame({
        't': WAVE,
        'i': household[keep],
        'Strategy': strategy,
        'Days': days.mask(coded)[keep].astype('Int64'),
        'DaysMissingCode': coded[keep].astype('boolean'),
    }))

df = pd.concat(pieces).set_index(['t', 'i', 'Strategy']).sort_index()

assert df.index.is_unique, "Non-unique (t, i, Strategy) index in food_coping 2014-15"
assert len(df) > 0, "food_coping 2014-15 produced no rows"

to_parquet(df, 'food_coping.parquet')
