"""GH #2137 -- Niger 2021-22: two stock units the file does not name.

``s16dq13b`` (unit of the crop still in stock) holds codes 128 and 100, which the
file's value labels and the printed questionnaire do not list.  The food list of
the same survey does use 100 for Kg and 128 for Panier, and so does Niger's ``u``
table: that is the wrong name a reader could borrow.  No Niger table serves stock
today; the last test follows the rows into ``crop_disposition`` if one ever does.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pyreadstat
import pytest

import lsms_library as ll
from lsms_library.crop_disposition import native_units
from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

STOCK = 'Niger/2021-22/Data/s16d_me_ner2021.dta'
KEY = ['grappe', 'menage', 's16dq01']
CARD = {1: 'Kg', 2: 'Botte', 3: 'tiya', 4: 'tongolo', 5: 'Sac de 50kg',
        6: 'sac de 100kg', 7: 'panier', 9: 'Autres'}
UNLABELLED = {128: 10, 100: 1}
#: How Niger code could come to read the stock: the variable itself, or the shared
#: EHCVM-2 readers that name it (``ehcvm.DISPOSITIONS``, ``crop_disposition.EHCVM2_USES``).
READERS = ('s16dq13', 'DISPOSITIONS', 'harvest_total', 'EHCVM2_USES', 'ehcvm2_answers')
UNIT_VARS = ('s16dq02b', 's16dq03b', 's16dq05b', 's16dq13b', 's16dq17b')


def unlabelled(codes, labels):
    """Recorded codes with no value label, and how many records carry each."""
    n = pd.to_numeric(codes, errors='coerce').dropna().astype('int64').value_counts()
    return {int(c): int(k) for c, k in n.items() if c not in labels}


def test_unlabelled_sees_a_changed_code():
    codes = pd.Series([1.0, 128.0, 128.0, None, 9.0])
    assert unlabelled(codes, CARD) == {128: 2}
    assert unlabelled(codes, {**CARD, 128: 'Panier'}) == {}
    assert unlabelled(codes.replace(9.0, 55.0), CARD) == {128: 2, 55: 1}


@pytest.fixture(scope='module')
def stock():
    d = get_dataframe(countries_root() / STOCK, convert_categoricals=False, missing_codes=False)
    return d.drop_duplicates()


@pytest.fixture(scope='module')
def labels():
    path = get_data_file(STOCK)
    assert path is not None, STOCK
    _, meta = pyreadstat.read_dta(str(path), metadataonly=True)
    return {v: {int(k): x for k, x in meta.variable_value_labels[v].items()} for v in UNIT_VARS}


@pytest.mark.requires_s3
def test_the_unlabelled_codes_are_100_and_128(stock, labels):
    assert labels['s16dq13b'] == CARD
    held = stock[stock['s16dq13a'] > 0]
    assert len(held) == 4407
    assert unlabelled(held['s16dq13b'], labels['s16dq13b']) == UNLABELLED
    # Only the stock question has them; the other four units are fully labelled.
    assert {v: unlabelled(stock[v], labels[v]) for v in UNIT_VARS} == {
        v: UNLABELLED if v == 's16dq13b' else {} for v in UNIT_VARS}


@pytest.mark.requires_s3
def test_the_eleven_records_state_a_stock(stock):
    """A named-unit gap, not a skipped question: Yes to 16D.12, and one record a crop."""
    odd = stock[stock['s16dq13b'].isin(list(UNLABELLED))]
    assert len(odd) == 11
    assert odd['s16dq12'].eq(1).all() and odd['s16dq13a'].gt(0).all()
    assert not odd.duplicated(KEY).any()


@pytest.mark.requires_s3
def test_the_shared_decoder_keeps_the_code(stock):
    lab = get_dataframe(countries_root() / STOCK, convert_categoricals=True, missing_codes=False)
    lab = lab.loc[stock.index, 's16dq13b'].astype(object)
    units = pd.Series(native_units(lab, stock['s16dq13b']))
    odd = stock['s16dq13b'].isin(list(UNLABELLED)).to_numpy()
    assert units[odd].value_counts().to_dict() == {f'UML={c}': n for c, n in UNLABELLED.items()}
    assert not units[~odd].str.startswith('UML=').any()


def test_nigers_unit_table_does_not_name_them():
    """However the bare code is spelled, no food label is put on it."""
    bare = [f.format(c) for c in UNLABELLED for f in ('{}', '{}.0', 'UML={}')]
    food = ['100. Kg', '128. Panier']           # what the table is for: it does map these
    df = pd.DataFrame({'u': bare + food, 'Quantity': 1.0})
    out = ll.Country('Niger')._apply_categorical_mappings(df)['u'].tolist()
    assert out == bare + ['Kg', 'Panier']


def stock_problems(served):
    """What a served crop_disposition gets wrong about the eleven records."""
    stored = served[served['use'].eq('stored')]
    native = stored['u_native'].astype('string').fillna('')
    codes = native[native.str.startswith('UML=')].value_counts().to_dict()
    out = []
    if codes != {f'UML={c}': n for c, n in UNLABELLED.items()}:
        out.append(f'u_native holds {codes}')
    odd = stored[native.str.startswith('UML=')]
    # A missing `u` beside the recorded code is unresolved, which is right; a name is not.
    renamed = odd[odd['u'].astype('string').ne(odd['u_native'].astype('string')).fillna(False)]
    if len(renamed):
        out.append(f"u renames them: {sorted(set(renamed['u'].astype(str)))}")
    return out


def test_stock_problems_sees_a_borrowed_name():
    good = pd.DataFrame({'use': 'stored', 'u_native': ['UML=128'] * 10 + ['UML=100', 'Kg']})
    good['u'] = good['u_native']
    assert stock_problems(good) == []
    assert stock_problems(good.assign(u=good['u'].where(good['u'].eq('Kg')))) == []
    assert stock_problems(good.assign(u=good['u'].replace('UML=128', 'Panier'))) == [
        "u renames them: ['Panier']"]
    borrowed = good.replace('UML=100', 'Kg')
    assert stock_problems(borrowed) == ["u_native holds {'UML=128': 10}"]


@pytest.mark.requires_s3
def test_no_served_row_names_them():
    niger = countries_root() / 'Niger'
    if 'crop_disposition' not in ll.Country('Niger').data_scheme:
        readers = [p.name for d in ('_', '2021-22/_') for p in (niger / d).iterdir()
                   if p.suffix in {'.py', '.yml'}
                   and any(r in p.read_text() for r in READERS)]
        assert readers == [], 'Niger now reads the stock: check here how it serves the 11 records'
        return
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = ll.Country('Niger').crop_disposition(waves=['2021-22']).reset_index()
    assert stock_problems(served) == []
