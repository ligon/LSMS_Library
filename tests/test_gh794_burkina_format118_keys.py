"""GH #794 (R35 a, @ligon 2026-12-11): Burkina's 45 format-118 damaged keys stay, guarded.

The 2018-19 household food file ``s07b_me_bfa2018.dta`` is Stata format 118 whose
``s07bq01`` value labels are UTF-8 text that was read as Latin-1 and written again
(``Arachide grillÃ©e``).  ``harmonize_food`` in ``Burkina_Faso/_/categorical_mapping.org``
is keyed on that damage (strategy B, ``_/CONTENTS.org``, GH #794): 45 keys, 48,634 raw
2018-19 rows.  The ruling keeps them ("Keep them, plus a config-only guard"), so this file
pins, without microdata:

* every one of the 45 keys is in the table and maps to its frozen Preferred Label;
* the damaged keys are exactly these 45 (a new one, or a retired one, is a decision);
* no damaged key competes with its decoded twin (35 of the 45 have a clean twin in the
  table, all with the same target; 10 have none).

and, with the held file, that the 2018-19 reader still emits exactly these 45 spellings.
A reader that started decoding format-118 labels would strand all 45 keys at once; this
test makes that a loud failure that calls for the paired migration (#794 option B), not a
silent loss of 48,634 product labels.

``FROZEN`` is written with ASCII escapes only: an editor once turned a U+0085 inside a key
of this table into a line break (``tests/test_burkina_faso_food_labels.py``).
"""
import pytest

from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root

requires_s3 = pytest.mark.requires_s3  # registered marker: -m "not requires_s3" deselects

ROOT = countries_root() / 'Burkina_Faso'
ORG = ROOT / '_' / 'categorical_mapping.org'

FROZEN = {
    'Arachide grill\xc3\xa9e': 'Arachide grill\xe9e',
    'Arachides d\xc3\xa9cortiqu\xc3\xa9es ou pil\xc3\xa9es': 'Arachides d\xe9cortiqu\xe9es',
    'Arachides fra\xc3\xaeches en coques': 'Arachides fra\xeeches en coques',
    'Arachides s\xc3\xa9ch\xc3\xa9es en coques': 'Arachides s\xe9ch\xe9es en coques',
    'Ar\xc3\xb4me (Maggi, Jumbo, etc.)': 'Ar\xf4me',
    'Atti\xc3\xa9ke': 'Atti\xe9ke',
    'Autre l\xc3\xa9gumes frais n.d.a (Kapok, Voaga)': 'Autres l\xe9gumes frais',
    'Autre poisson fum\xc3\xa9': 'Autre poisson fum\xe9',
    'Autre riz import\xc3\xa9 (brisure, etc.)': 'Riz import\xe9',
    'Autres huiles n.d.a. (ma\xc3\xafs, soja, huile palmiste, etc.)': 'Autres huiles',
    'Autres l\xc3\xa9gumes secs n.d.a': 'Autres l\xe9gumes secs',
    'Beurre de karit\xc3\xa9': 'Beurre de karit\xe9',
    'Bi\xc3\xa8res et vins traditionnels (dolo, vin de palme, vin de raphia, etc.)': 'Bi\xe8res et vins traditionnels',
    'Bi\xc3\xa8res industrielles': 'Bi\xe8res industrielles',
    'Bl\xc3\xa9': 'Bl\xe9',
    'Caf\xc3\xa9': 'Caf\xe9',
    'Canne \xc3\xa0 sucre': 'Canne \xe0 sucre',
    'Chocolat \xc3\xa0 croquer, p\xc3\xa2te \xc3\xa0 tartiner': 'Chocolat \xe0 croquer, p\xe2te \xe0 tartiner',
    'Concentr\xc3\xa9 de tomate': 'Concentr\xe9 de tomate',
    'Eau min\xc3\xa9rale/ filtr\xc3\xa9e': 'Eau min\xe9rale',
    'Farine de bl\xc3\xa9 local ou import\xc3\xa9': 'Farine de bl\xe9',
    'Farine de ma\xc3\xafs': 'Farine de ma\xefs',
    'G\xc3\xa2teaux': 'G\xe2teaux',
    'Huile de palme raffin\xc3\xa9e': 'Huile de palme',
    'Lait caill\xc3\xa9, yaourt': 'Lait caill\xe9, yaourt',
    'Lait concentr\xc3\xa9 non-sucr\xc3\xa9': 'Lait concentr\xe9 non-sucr\xe9',
    'Lait concentr\xc3\xa9 sucr\xc3\xa9': 'Lait concentr\xe9 sucr\xe9',
    'Lait et farines pour b\xc3\xa9b\xc3\xa9': 'Lait et farines pour b\xe9b\xe9',
    'Ma\xc3\xafs en grain': 'Ma\xefs en grain',
    'Ma\xc3\xafs en \xc3\xa9pi': 'Ma\xefs en \xe9pi',
    'Ni\xc3\xa9b\xc3\xa9/Haricots secs': 'Haricots secs',
    'Noix de karit\xc3\xa9': 'Noix de karit\xe9',
    'Past\xc3\xa8que, Melon': 'Past\xe8que',
    'Poisson fum\xc3\xa9 siliure/carpe': 'Poisson fum\xe9',
    'Poisson s\xc3\xa9ch\xc3\xa9': 'Poisson s\xe9ch\xe9',
    "P\xc3\xa2te d'arachide": "P\xe2te d'arachide",
    'P\xc3\xa2tes alimentaires': 'P\xe2tes alimentaires',
    'Riz import\xc3\xa9 long grain': 'Riz import\xe9',
    'Riz local (Bagr\xc3\xa9 Sourou et Bama)': 'Riz local',
    'S\xc3\xa9same': 'S\xe9same',
    'Th\xc3\xa9': 'Th\xe9',
    'Tomate fra\xc3\xaeche': 'Tomate fra\xeeche',
    'Tomate s\xc3\xa9ch\xc3\xa9e': 'Tomate s\xe9ch\xe9e',
    'Viande de b\xc5\x93uf': 'Viande de boeuf',
    'Viande de ch\xc3\xa8vre': 'Viande de ch\xe8vre',
}


def _decode(label):
    """Undo one UTF-8-read-as-Latin-1 round; a label that does not round-trip is clean."""
    try:
        return label.encode('latin-1').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return label


def _table():
    t = df_from_orgfile(ORG, name='harmonize_food')
    return dict(zip(t['Original Label'], t['Preferred Label']))


# ----------------------------------------------------------------------- config

def test_the_frozen_map_is_45_damaged_keys():
    assert len(FROZEN) == 45
    assert all(_decode(k) != k for k in FROZEN)


def test_every_damaged_key_maps_to_its_frozen_target():
    table = _table()
    wrong = {ascii(k): (table.get(k), v) for k, v in FROZEN.items() if table.get(k) != v}
    assert not wrong, wrong


def test_the_damaged_keys_are_exactly_the_frozen_45():
    """Adding or retiring a damaged key is a #794 decision: update FROZEN with it."""
    damaged = {k for k in _table() if _decode(k) != k}
    assert damaged == set(FROZEN), (sorted(map(ascii, damaged - set(FROZEN))),
                                    sorted(map(ascii, set(FROZEN) - damaged)))


def test_no_damaged_key_competes_with_its_decoded_twin():
    table = _table()
    twins = {k: _decode(k) for k in FROZEN if _decode(k) in table}
    competing = {ascii(k): (FROZEN[k], table[c]) for k, c in twins.items() if table[c] != FROZEN[k]}
    assert not competing, competing
    assert len(twins) >= 35


# ----------------------------------------------------------------------- held file

@requires_s3
def test_the_2018_19_reader_still_emits_exactly_the_45():
    """If this fails because the set SHRANK, a reader now decodes format-118 labels: the
    keys must move with it (paired migration), or 2018-19 food loses its product names."""
    cats = get_dataframe(ROOT / '2018-19' / 'Data' / 's07b_me_bfa2018.dta',
                         categories_only=True)['s07bq01']
    emitted = {str(v) for v in cats.values() if _decode(str(v)) != str(v)}
    assert emitted == set(FROZEN), (sorted(map(ascii, emitted - set(FROZEN))),
                                    sorted(map(ascii, set(FROZEN) - emitted)))
