"""Build livestock for Malawi 2024-25 (IHS6 + retained IHPS): Module R1.

IHS6 (Cross_Sectional, ``case_id``, ``cs-24-`` prefix) and the retained IHPS
2024 visits (Panel, ``y5_hhid``) are one wave.  IHS6 owns the 815 shared
refreshment interviews, so their IHPS Panel copies are omitted in full, even
where a copy's R1 rows differ or are absent.  Each record must belong to its
own cover.

The stock ``_livestock_block`` keeps a species row on R01 Yes or a positive
R02 / R10 / R16 count and carries R01 as ``RaisedOrOwned``, R04 as
``ValuePerAnimal`` and R07 as ``HeadCount12MonthsAgo``; ``assemble_livestock``
builds the (t, i, animal) grain.  Neither is changed here.

``animal`` is the shared ``harmonize_species`` label for 15 of the 22 held v01
codes.  Thirteen mean what they meant in 2019-20 (Calf, Cow, Bull, Goat, Sheep,
Pig, Local Hen, Local Cock, Duck, Dove/Pigeon, Ox, Donkey/Horse, Chicken).  The
other two, 310 Chicken-Layer and 312 Chicken-Broiler, take the labels of the
IHS3 2010-11 codes, so 2024-25 serves layers and broilers separately where
2019-20 served only the combined 3310 (Chicken, which no 2024-25 row uses).
The v01 codes whose meaning changed or is new take the wave-local labels in
``_WAVE_SPECIES``: 302 is STEER alone (2019-20's 302 is STEER/HEIFER; HEIFER
is the new 3410), 3314 adds quails to 2019-20's TURKEY/GUINEA FOWL, and
3411-3413 are new categories.

A repeated (household, code) R1 record is refused, as an off-cover record or a
blank code is: ``assemble_livestock`` would otherwise sum the two silently.

Code 318 "OTHER (SPECIFY)" is served as ``Other`` (GH #1275, ruling R22 a,
2026-12-11): three eligible IHS6 reports whose text is not released are kept
as recorded, and disclosed in Malawi/_/CONTENTS.org.  Older waves still drop
code 318.  No Other-specify text field is used (R1 is read whole through
``get_dataframe``, so the column is loaded and ignored).
"""
from pathlib import Path
import sys

import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet

sys.path.append(str(Path(__file__).resolve().parents[2] / '_'))
from malawi import (CS_24, _crop_2024_covers, _crop_2024_require_columns,
                    _crop_2024_select, _livestock_block, assemble_livestock)


WAVE = '2024-25'
XS_COVER = '../Data/Cross_Sectional/hh_mod_a_filt.dta'
PN_COVER = '../Data/Panel/hh_mod_a_filt_24.dta'
_MODULE_R1 = (
    ('../Data/Cross_Sectional/ag_mod_r1.dta', 'case_id'),
    ('../Data/Panel/ag_mod_r1_24.dta', 'y5_hhid'),
)
_R1_FIELDS = ('ag_r0a', 'ag_r01', 'ag_r02', 'ag_r04', 'ag_r07', 'ag_r10', 'ag_r16')

# The 22 ag_r0a codes both held v01 dictionaries label.
_V01_CODES = frozenset({301, 302, 303, 304, 307, 308, 309, 310, 311, 312, 313, 315,
                        318, 319, 3304, 3305, 3310, 3314, 3410, 3411, 3412, 3413})
# v01 codes whose meaning differs from the shared harmonize_species row, or is new.
_WAVE_SPECIES = {
    302: 'Steer',
    318: 'Other',
    3314: 'Turkey/Guinea Fowl/Quails',
    3410: 'Heifer',
    3411: 'Rabbits/Hare/Guinea Pig',
    3412: 'Chicks',
    3413: 'Beekeeping',
}


def _read(relative):
    path = (Path(__file__).resolve().parent / relative).resolve()
    return get_dataframe(str(path), convert_categoricals=False)


def _module_r1(relative, id_field, owner):
    raw = _read(relative)
    fields = [id_field, *_R1_FIELDS]
    _crop_2024_require_columns(raw, fields, relative)
    cover, omit, prefix = owner
    r1 = _crop_2024_select(raw.loc[:, fields], id_field, cover, omit=omit, prefix=prefix,
                           table='livestock')
    codes = pd.to_numeric(r1['ag_r0a'], errors='coerce')
    if not codes.isin(_V01_CODES).all():
        raise ValueError(f'Malawi {WAVE} livestock: {relative} has a blank or unlabelled ag_r0a code')
    if r1.assign(_code=codes).duplicated(['hhid', '_code']).any():
        raise ValueError(f'Malawi {WAVE} livestock: {relative} repeats a (household, ag_r0a) record')
    block = _livestock_block(r1, hhid='hhid', animalcode='ag_r0a', t=WAVE)
    local = block['_animal_code'].map(_WAVE_SPECIES).astype('string')
    animal = local.where(local.notna(), block['animal'])
    if animal.isna().any():
        raise ValueError(f'Malawi {WAVE} livestock: {relative} has a code with no species label')
    return block.assign(animal=animal)


def build_livestock():
    xs_ids, pn_ids, refresh = _crop_2024_covers(_read(XS_COVER), _read(PN_COVER), table='livestock')
    owners = ((xs_ids, (), CS_24), (pn_ids, refresh, ''))
    pieces = [_module_r1(relative, id_field, owner)
              for (relative, id_field), owner in zip(_MODULE_R1, owners)]
    # One code per label, so assemble_livestock's (t, i, animal) never sums two codes.
    pairs = pd.concat(pieces)[['_animal_code', 'animal']].drop_duplicates()
    if pairs['animal'].duplicated().any() or pairs['_animal_code'].duplicated().any():
        raise ValueError(f'Malawi {WAVE} livestock: species labels are not one per code')
    df = assemble_livestock(WAVE, pieces)
    if df.empty or not df.index.is_unique:
        raise ValueError(f'Malawi {WAVE} livestock has empty or non-unique (t, i, animal)')
    return df


if __name__ == '__main__':
    to_parquet(build_livestock(), 'livestock.parquet')
