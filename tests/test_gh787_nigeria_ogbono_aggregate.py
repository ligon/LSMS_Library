"""GH #787 R16 (ruling 2026-12-11, "R16 a"): Nigeria's one curated-bucket conflict.

Crop code 3190 (Agbono / Oro seed) reuses food code 142's Preferred Label
``Unground Ogbono``.  Its Aggregate Label used to be ``Ogbono`` while food 142's
is ``Unground Ogbono``, so ``labels='Aggregate'`` served the FOOD under the crop
row's bucket (``_relabel_j`` builds its rename map last-row-wins, and the crop
rows come after the food rows).  The ruling sets crop 3190's Aggregate to
``Unground Ogbono``, as Nigeria's palm-oil crop rows (3180-3183) already carry
food code 50's ``Palm oil``.

Config-only: reads the committed ``categorical_mapping.org`` and the unbound
``Country._relabel_j``; builds no table and reads no source.
"""
from types import SimpleNamespace
import warnings

import numpy as np
import pandas as pd

from lsms_library.country import Country
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

ORG = countries_root() / 'Nigeria' / '_' / 'categorical_mapping.org'


def _table():
    return df_from_orgfile(ORG, name='harmonize_food')


def _filled(s):
    return s.astype('string').str.strip().fillna('').ne('')


def test_every_preferred_label_has_one_aggregate():
    t = _table()
    t = t[_filled(t['Preferred Label']) & _filled(t['Aggregate Label'])]
    targets = t.groupby('Preferred Label')['Aggregate Label'].nunique()
    assert targets[targets > 1].to_dict() == {}


def test_crop_rows_take_the_food_rows_aggregate():
    # The precedent the ruling follows: a crop row that REUSES a food Preferred
    # Label is in that food's Aggregate bucket.  41 shared labels at 2026-12-11;
    # Ogbono was the only one that disagreed.
    t = _table()
    code = pd.to_numeric(t['Code'], errors='coerce')
    food = t[(code < 1000) & _filled(t['Preferred Label'])]
    crop = t[(code >= 1000) & _filled(t['Preferred Label'])]
    shared = sorted(set(food['Preferred Label']) & set(crop['Preferred Label']))
    assert len(shared) >= 41
    fa = food.groupby('Preferred Label')['Aggregate Label'].agg(lambda s: set(s))
    ca = crop.groupby('Preferred Label')['Aggregate Label'].agg(lambda s: set(s))
    assert {p: (fa[p], ca[p]) for p in shared if fa[p] != ca[p]} == {}
    for label in ('Unground Ogbono', 'Palm oil'):
        assert label in shared


def test_ogbono_rows():
    t = _table()
    code = pd.to_numeric(t['Code'], errors='coerce')
    row = lambda c: t.loc[code.eq(c), ['Preferred Label', 'Aggregate Label']].values.tolist()  # noqa: E731
    assert row(142) == [['Unground Ogbono', 'Unground Ogbono']]
    assert row(143) == [['Ground Ogbono', 'Ground Ogbono']]
    assert row(3190) == [['Unground Ogbono', 'Unground Ogbono']]
    assert 'Ogbono' not in set(t['Aggregate Label'])


def test_aggregate_relabel_keeps_unground_ogbono_in_its_food_bucket():
    index = pd.MultiIndex.from_arrays([
        ['2013Q1'] * 3, ['H'] * 3, ['Unground Ogbono', 'Ground Ogbono', 'Palm oil'],
        ['Kg'] * 3, ['purchased'] * 3], names=['t', 'i', 'j', 'u', 's'])
    frame = pd.DataFrame({'Expenditure': np.array([1., 2., 3.])}, index=index)
    provider = SimpleNamespace(name='Nigeria',
                               categorical_mapping={'harmonize_food': _table()})
    with warnings.catch_warnings():
        warnings.simplefilter('error')  # no pass-through: every j is curated
        out = Country._relabel_j(provider, frame, 'Aggregate', reaggregate=False)
    assert out.index.get_level_values('j').tolist() == [
        'Unground Ogbono', 'Ground Ogbono', 'Palm oil']
    assert out['Expenditure'].tolist() == [1., 2., 3.]
