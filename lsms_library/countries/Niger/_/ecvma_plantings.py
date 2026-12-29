"""Niger ECVMA occupied areas and dry-season crop lines (GH #2575).

The rainy-season 2B.08 is the area devoted to the crop in a pure stand
and the whole association in a mixed stand. 3B records the dry stand only.
"""
from typing import NamedTuple

import pandas as pd

from lsms_library.countries.Niger._ import niger
from lsms_library.ehcvm_plantings import crop_map, finish, parcel_ids, planting_lines, read_roster
from lsms_library.paths import countries_root


AREA_KEY = 'Niger::plantings::occupied-area'


class Roster(NamedTuple):
    wave: str
    section: str
    season: str
    field: str
    parcel: str
    screen: str
    crop: str
    stand: str
    line: str
    area: str | None = None
    subparcel: str | None = None


RAIN11 = Roster('2011-12', '2B', '2011 rains', 'as02bq01', 'as02bq03', 'as02bq04',
                'as02bq06', 'as02bq07', 'as01qn', area='as02bq08')
DRY11 = Roster('2011-12', '3B', '2010/11 dry', 'as03bq01', 'as03bq03', 'as03bq04',
               'as03bq07', 'as03bq08', 'as03bqa', subparcel='as03bq05')
RAIN14 = Roster('2014-15', '2B', '2014 rains', 'AS01Q01', 'AS01Q03', 'AS02BQ04',
                'AS02BQ06', 'AS02BQ07', 'AS01BQ00', area='AS02BQ08')


def _household(roster, codes):
    if roster.wave == '2011-12':
        return codes.hid.map(niger.i)
    return codes[['GRAPPE', 'MENAGE', 'EXTENSION']].apply(niger.i, axis=1)


def no_planting_line(roster, codes):
    """Only a No without crop, stand or area evidence is a bare No."""
    fields = [roster.crop, roster.stand]
    if roster.area:
        fields.append(roster.area)
    return codes[roster.screen].eq(2) & codes[fields].isna().all(axis=1)


def derive_occupied_area(wave, stand, area):
    """Convert 2B.08 by scope. The screened amounts remain in CropAreaReported."""
    inferred = {'2011-12': (999999, 9998), '2014-15': (999999, 999998, 999, 99)}
    missing = area.isin(inferred[wave]).astype('boolean').where(area.notna())
    hectares = area.astype('Float64').mask(missing).div(10_000)
    out = pd.DataFrame(index=area.index)
    out['AreaInferredMissing'] = missing
    out['AreaWeakInference'] = missing & area.eq(99).where(area.notna()).astype('boolean')
    out['CropAreaPlanted'] = hectares.where(stand.eq(1))
    out['SharedStandAreaHa'] = hectares.where(stand.eq(2))
    return out


def ecvma_lines(roster, path, *, declared=None):
    """A No alongside a reported crop, stand or area is retained and flagged."""
    raw, labels = read_roster(path, declared=declared)
    keep = ~no_planting_line(roster, raw)
    rows = raw.loc[keep]
    labels = labels.loc[keep]
    crop = niger._crop_labels(rows[roster.crop], labels[roster.crop], crop_map('Niger', roster.wave))
    lines = planting_lines(
        rows, labels, wave=roster.wave, section=roster.section, season=roster.season,
        household=_household(roster, rows), plot=parcel_ids(rows[roster.field], rows[roster.parcel]),
        crop=crop, crop_code=roster.crop, stand=roster.stand,
        line=roster.line, subparcel=roster.subparcel)
    lines['PlantingScreenCode'] = rows[roster.screen].astype('Int64')
    lines['PlantingScreen'] = lines.PlantingScreenCode.map({1: True, 2: False}).astype('boolean')
    lines['ScreenConflict'] = lines.PlantingScreen.eq(False)
    lines['OffRoute'] = lines.ScreenConflict
    if roster.area:
        area = rows[roster.area].astype('Float64')
        lines['CropAreaReported'] = area
        lines['CropAreaUnit'] = pd.Series('m²', index=lines.index, dtype='string')
        lines = lines.join(derive_occupied_area(roster.wave, lines.StandCode, area),
                           validate='one_to_one')
        marked = lines.AreaInferredMissing | lines.CropAreaPlanted.notna() | lines.SharedStandAreaHa.notna()
        lines['Derivation'] = pd.Series(AREA_KEY, index=lines.index, dtype='string').where(marked)
    if roster.subparcel:
        # 98 and 99 are missing subparcel identifiers (#1983). Zero is valid.
        sub = rows[roster.subparcel].astype('Int64')
        lines['SubparcelCode'] = sub
        lines['Subparcel'] = sub.mask(sub.isin([98, 99]))
    return lines


def _answers(roster, filename, *, omitted):
    path = countries_root() / 'Niger' / roster.wave / 'Data' / filename
    codes, _ = read_roster(path)
    hh = ['hid'] if roster.wave == '2011-12' else ['GRAPPE', 'MENAGE', 'EXTENSION']
    fields = [roster.field, roster.parcel, roster.line, roster.screen, roster.crop, roster.stand]
    fields += [name for name in (roster.area, roster.subparcel) if name]
    raw = codes.loc[no_planting_line(roster, codes).eq(omitted),
                    hh + fields + ['SourceObservation']].copy()
    raw['t'] = roster.wave
    raw['i'] = _household(roster, raw)
    raw['Source'] = roster.section
    return raw.set_index(['t', 'i', 'SourceObservation'], verify_integrity=True)


_RAIN_FILES = {
    '2011-12': (RAIN11, 'NER_2011_ECVMA_v01_M_Stata8/ecvmaas2b_p1.dta'),
    '2014-15': (RAIN14, 'NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2BP1.dta'),
}


_DRY_FILE = 'NER_2011_ECVMA_v01_M_Stata8/ecvmaas3b_p1.dta'


def ecvma_from_yaml(frame, wave):
    """The declared 2B file, plus the 3B dry-season roster only in 2011."""
    base = countries_root() / 'Niger' / wave / 'Data'
    roster, rain_file = _RAIN_FILES[wave]
    rain = ecvma_lines(roster, base / rain_file, declared=frame)
    if wave == '2014-15':
        return finish(rain, country='Niger')
    return finish(rain, ecvma_lines(DRY11, base / _DRY_FILE), country='Niger')


def inputs_occupied_area(wave):
    """2B.04, .06–.08 and the native keys, including missing areas."""
    return _answers(*_RAIN_FILES[wave], omitted=False)


def inputs_no_planting_line(wave):
    """Bare No lines. Other answers on these forms have a different scope."""
    rain = _answers(*_RAIN_FILES[wave], omitted=True)
    if wave == '2014-15':
        return rain
    dry = _answers(DRY11, _DRY_FILE, omitted=True)
    return pd.concat([rain, dry])
