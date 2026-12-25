"""household_residence, Tanzania (GH #2290): is the household where it was in the
previous round of its sample, and where does it live now?

The three wave-folder scripts call :func:`build_upd`, :func:`build_2019` and
:func:`build_2020`.  Design: SkunkWorks/household_geovariables.org; evidence:
``.coder/ledger/2290-tanzania-residence-plan.md``; idiosyncrasies: CONTENTS.org,
"household_residence".

The rule.  :data:`ANSWERS` maps every combination of the recorded answers to a
status and says which answers they were; a combination it does not hold stops the
build.  Answers that disagree are ``unknown``, with one exception: in 2020-21 a TRACKED
household found at a new location is ``new location`` even where ``loc_info`` says the
old address was verified (7 households), because two answers say that it moved.  Where two or more rows claim the
same previous household as originals, none is decided.  No household id, cluster
or district match is ever read as evidence of residence.

``sample().v`` is the cluster a household was SAMPLED in, and ``cluster_features``'
``Region`` / ``District`` describe that cluster.  ``ResidenceRegion`` /
``ResidenceDistrict`` are where the household LIVES, as recorded at the interview;
blank where the only address on file is the old one (:func:`derive_old_address_only`).
"""
import pandas as pd

from lsms_library.derivations import MULTI_SEP
from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root


class TanzaniaResidenceError(Exception):
    """A cover is not what :data:`ANSWERS` was read from (GH #2290)."""


STATUS_KEY = 'Tanzania::household_residence::status-from-several-answers'
ADDRESS_KEY = 'Tanzania::household_residence::verified-2014-15-address'
OLD_ADDRESS_KEY = 'Tanzania::household_residence::old-address-withheld'
DISTRICT_KEY = 'Tanzania::household_residence::district-name-from-round-3'
DISTANCE_KEY = 'Tanzania::household_residence::baseline-distance-band'

SAME, NEW, UNKNOWN, NA_STATUS = 'same location', 'new location', 'unknown', 'not applicable'
ORIGINAL, SPLIT, NEW_SAMPLE, UNCLEAR = 'original', 'split-off', 'new sample', 'unclear'
NO_ANSWER, NO_EARLIER = 'no usable answer', 'no earlier interview'
SPLIT_BASIS, CONFLICT = 'split-off household', 'original and split-off answers conflict'
REPEATED = 'several original households'

_ORIG_VERIFIED = 'original location, address verified'
_ORIG_REENTERED = 'original location, address re-entered'
_NEW_VERIFIED = 'new location, address verified'
_NEW_REENTERED = 'new location, address re-entered'

_SPLIT = (SPLIT, NA_STATUS, SPLIT_BASIS)


def _tracked(same_words):
    """(hh_a10, hh_a11) of rounds 3 and 4: original / split-off by location."""
    return {(1, 1): (ORIGINAL, SAME, same_words),
            (1, 2): (ORIGINAL, NEW, 'local tracking'),
            (1, 3): (ORIGINAL, NEW, 'distance tracking'),
            **{(2, k): _SPLIT for k in (1, 2, 3)}}


def _answers_2020():
    """(hh_a10, tracking_class, hh_tracking_status, loc_info); -1 is blank."""
    out = {(1, 1, 1, 1): (ORIGINAL, SAME, _ORIG_VERIFIED),
           (1, 1, 1, 2): (ORIGINAL, UNKNOWN, _ORIG_REENTERED),
           (1, 1, 2, 1): (ORIGINAL, UNKNOWN, _NEW_VERIFIED),
           (1, 1, 2, 2): (ORIGINAL, NEW, _NEW_REENTERED),
           (1, 1, -1, 1): (ORIGINAL, UNKNOWN, NO_ANSWER)}
    for loc in (1, 2):
        for cls in (2, 3):
            out[1, cls, 1, loc] = (ORIGINAL, UNKNOWN, 'tracked household, original location')
            out[1, cls, 2, loc] = (ORIGINAL, NEW, 'tracked household, new location')
        out[1, 6, -1, loc] = (NEW_SAMPLE, NA_STATUS, NO_EARLIER)
        for status in (-1, 1, 2):
            for cls in (4, 5):
                out[2, cls, status, loc] = _SPLIT
                out[1, cls, status, loc] = (UNCLEAR, UNKNOWN, CONFLICT)
            for cls in (1, 2, 3):
                out[2, cls, status, loc] = (UNCLEAR, UNKNOWN, CONFLICT)
    return out


#: Wave -> {recorded codes: (HouseholdStatus, ResidenceStatus, ResidenceBasis)}.
ANSWERS = {
    # (ha_10, ha_11).  The round 2 form asks one question with three answers; the
    # Uniform Panel splits it, and leaves both blank where it had no usable code.
    '2010-11': {(1, 1): (ORIGINAL, SAME, 'in same location'),
                (1, 4): (ORIGINAL, NEW, 'in new location'),
                (2, -1): _SPLIT,
                (-1, -1): (UNCLEAR, UNKNOWN, NO_ANSWER)},
    '2012-13': _tracked('in same location'),
    # The round 4 form says DWELLING.  (-1, -1) is the Refresh sample: not asked.
    '2014-15': {**_tracked('in same dwelling'),
                (-1, -1): (NEW_SAMPLE, NA_STATUS, NO_EARLIER)},
    # (hh_a10, hh_tracking_status, loc_info)
    '2019-20': {(1, 1, 1): (ORIGINAL, SAME, _ORIG_VERIFIED),
                (1, 1, 2): (ORIGINAL, UNKNOWN, _ORIG_REENTERED),
                (1, 2, 1): (ORIGINAL, UNKNOWN, _NEW_VERIFIED),
                (1, 2, 2): (ORIGINAL, NEW, _NEW_REENTERED),
                (2, -1, -1): _SPLIT, (2, -1, 2): _SPLIT},
    '2020-21': _answers_2020(),
}
QUESTIONS = {'2010-11': ['ha_10', 'ha_11'], '2012-13': ['ha_10', 'ha_11'],
             '2014-15': ['ha_10', 'ha_11'],
             '2019-20': ['hh_a10', 'hh_tracking_status', 'loc_info'],
             '2020-21': ['hh_a10', 'tracking_class', 'hh_tracking_status', 'loc_info']}
#: Wave -> the released variable holding the household's id in the previous round.
PREVIOUS = {'2010-11': 'ha_09', '2012-13': 'ha_09', '2014-15': 'ha_09',
            '2019-20': 'y4_hhid', '2020-21': 'y4_hhid'}
BASELINE = {'2010-11': '2008-09', '2012-13': '2010-11', '2014-15': '2012-13',
            '2019-20': '2014-15', '2020-21': '2014-15'}
ROUNDS = {2: '2010-11', 3: '2012-13', 4: '2014-15'}

UPD = '2008-15/Data/upd4_hh_a.dta'
DISTANCE = '2008-15/Data/NPS-R2/HH.Geovariables_Y2.dta'
COVERS = {**{t: UPD for t in ROUNDS.values()}, '2019-20': '2019-20/Data/HH_SEC_A.dta',
          '2020-21': '2020-21/Data/hh_sec_a.dta'}
HHID = {**{t: 'r_hhid' for t in ROUNDS.values()}, '2019-20': 'sdd_hhid', '2020-21': 'y5_hhid'}


def _raw(path):
    """A cover with its codes as stored."""
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def _text(series):
    """A place name as recorded; a blank is NA."""
    s = series.astype('string').str.strip()
    return s.mask(s.isin(['', 'nan', '.']))


def _ids(series):
    s = series.astype('string').str.strip()
    return s.mask(s.isin(['', 'nan']))


def _codes(frame, columns):
    return pd.DataFrame({c: pd.to_numeric(frame[c]).fillna(-1).astype(int) for c in columns},
                        index=frame.index)


def derive_residence_status(answers, previous, wave):
    """Status and basis of each household from its recorded answers.

    Args:
        answers: integer codes, one column for each of ``QUESTIONS[wave]``, -1 for blank.
        previous: the household's recorded id in the previous round.
        wave: the wave, a key of :data:`ANSWERS`.

    Returns:
        ``HouseholdStatus``, ``ResidenceStatus``, ``ResidenceBasis`` on the same index.
        Where several rows whose first answer (``ha_10`` / ``hh_a10``) is "original"
        carry one previous id, those with a status are ``unknown``; a booster is not
        such a row.

    Raises:
        TanzaniaResidenceError: on a combination :data:`ANSWERS` does not hold.
    """
    table = ANSWERS[wave]
    rows = list(answers[QUESTIONS[wave]].itertuples(index=False, name=None))
    new = sorted(set(rows) - set(table))
    if new:
        raise TanzaniaResidenceError(f'Tanzania {wave}: {QUESTIONS[wave]} = {new} not reviewed')
    out = pd.DataFrame([table[r] for r in rows], index=answers.index,
                       columns=['HouseholdStatus', 'ResidenceStatus', 'ResidenceBasis'])
    claims = answers[QUESTIONS[wave][0]].eq(1) & out.HouseholdStatus.ne(NEW_SAMPLE)
    if previous[claims].isna().any():
        raise TanzaniaResidenceError(f'Tanzania {wave}: an original household names no '
                                     f'previous household')
    repeated = claims & previous.where(claims).duplicated(keep=False)
    out.loc[repeated & out.HouseholdStatus.eq(ORIGINAL),
            ['ResidenceStatus', 'ResidenceBasis']] = [UNKNOWN, REPEATED]
    return out


#: Two clusters whose 2010-11 households all report a district code that the library
#: already treats as wrong: `_upd_district.UPD_DISTRICT_DIGIT_CLUSTERS` (GH #1441).
CODE_NOT_TRUSTED = ('4115002', '10506001')


def derive_district_name(region_code, district_code, clusterid, names):
    """2010-11 district from its code: ``names`` is ``{region * 10 + code: name}``.

    The table is that of ``cluster_features`` (GH #1441), looked up with the
    HOUSEHOLD's own region and code.  A cell it does not name stays blank, and so do
    the households of :data:`CODE_NOT_TRUSTED`.
    """
    cell = pd.to_numeric(region_code) * 10 + pd.to_numeric(district_code)
    name = cell.map({float(k): v for k, v in names.items()}).astype('string')
    return name.mask(clusterid.map(format_id).isin(CODE_NOT_TRUSTED).to_numpy(dtype=bool))


def derive_distance_band(km):
    """2010-11: the released distance from the 2008-09 location, in two bands.

    The file holds 0 or more than 5 km and nothing between, and 0 for 334 households
    recorded at a NEW location, so 0 is read as "under 5 km".  The labels are those of
    Malawi 2019-20, whose field has the same gap (GH #2291).
    """
    km = pd.to_numeric(km).astype(float)
    if km.lt(0).any() or (km.gt(0) & km.lt(5)).any():
        raise TanzaniaResidenceError('dist_Y1Y2: a distance below 0 or between 0 and 5 km; '
                                     'the labels rest on there being none')
    band = pd.Series('unrecorded', index=km.index, dtype='string')
    band[km.eq(0)] = 'under 5 km'
    band[km.ge(5)] = '5 km or more'
    return band


def derive_old_address_only(answers):
    """2019-20 and 2020-21: original households whose only address on file is the old one.

    They were found at a NEW location, but the 2014-15 address was marked verified
    (``loc_info`` "yes") and so none was entered.  Region and district are served blank.
    In 2020-21 the cover repeats the old address for them: none of the 58 is in another
    district, against 125 of the 491 whose address was entered again.  A household tracked
    at a DISTANCE keeps the address of the cover, which is in another district for all 4.

    Args:
        answers: integer codes, -1 for blank; ``tracking_class`` in 2020-21 only.
    """
    old = answers.hh_a10.eq(1) & answers.hh_tracking_status.eq(2) & answers.loc_info.eq(1)
    if 'tracking_class' in answers:
        old &= answers.tracking_class.isin([1, 2])      # original; tracked locally
    return old


def derive_current_address(frame):
    """2019-20 region and district as recorded, and which come from the 2014-15 address.

    A new address was entered only where ``loc_info`` is not "yes".  A household found
    at its ORIGINAL location with the address verified takes that address (``t0_*``).
    """
    codes = _codes(frame, ['hh_a10', 'hh_tracking_status', 'loc_info'])
    verified = codes.loc_info.eq(1)
    stayer = verified & codes.hh_tracking_status.eq(1)
    out = pd.DataFrame({
        'Region': _text(frame['hh_a01_1']).where(~verified).where(~stayer, _text(frame['t0_region'])),
        'District': _text(frame['hh_a02_1']).where(~verified).where(
            ~stayer, _text(frame['t0_district'])),
    })
    return out, stayer


def _place_label(names, table):
    """Recorded place names in the words of the country's ``Region`` / ``District`` table.

    The read path applies a label table only to a column of the table's own name, so
    these two columns are labelled here.  A name the table does not hold is kept.
    """
    labels = df_from_orgfile(str(countries_root() / 'Tanzania/_/categorical_mapping.org'),
                             name=table)
    return names.replace(dict(zip(labels['Original Label'], labels['Preferred Label'])))


def _finish(wave, ids, status, address, keys):
    """The wave's rows.  ``keys``: (registry key, rows) in the order to be named."""
    ids = _ids(ids)
    if ids.isna().any() or ids.duplicated().any():
        raise TanzaniaResidenceError(f'Tanzania {wave}: blank or repeated household id')
    derivation = pd.Series('', index=status.index, dtype=object)
    for key, rows in sorted(keys, key=lambda k: k[0]):
        derivation = derivation.where(~rows, derivation + MULTI_SEP + key)
    derivation = derivation.str.removeprefix(MULTI_SEP).astype('string')
    out = status.assign(
        BaselineWave=pd.Series(BASELINE[wave], index=status.index, dtype='string').where(
            status.HouseholdStatus.ne(NEW_SAMPLE)),
        ResidenceRegion=_place_label(address['Region'], 'Region'),
        ResidenceDistrict=_place_label(address['District'], 'District'),
        Derivation=derivation.mask(derivation.eq('')), t=wave, i=ids)
    return out.set_index(['t', 'i'])


def _several_answers(wave, status):
    """Rows whose status rests on more than one answer agreeing or disagreeing."""
    if wave in ('2019-20', '2020-21'):
        return status.HouseholdStatus.isin([ORIGINAL, UNCLEAR])
    return status.ResidenceBasis.eq(REPEATED)


def _upd_households(cover):
    """One row per (round, r_hhid) from 2 on.

    The Uniform Panel cover repeats a household once per descendant line; the
    columns read here must not differ between those lines.
    """
    columns = ['ha_09', 'ha_10', 'ha_11', 'ha_01_1', 'ha_02_1', 'ha_02_2', 'ha_07_1']
    cover = cover[cover['round'].isin(ROUNDS)]
    grouped = cover.groupby(['round', 'r_hhid'])[columns]
    if grouped.nunique(dropna=False).gt(1).any(axis=None):
        raise TanzaniaResidenceError('upd4_hh_a: the lines of one household disagree')
    return cover.drop_duplicates(['round', 'r_hhid'])


def _distances(path, households):
    """``dist_Y1Y2`` of each round 2 household; blank where the file does not hold it."""
    raw = _raw(path)
    km = raw.set_index(_ids(raw['y2_hhid']))['dist_Y1Y2']
    if not km.index.is_unique or not km.index.isin(households).all():
        raise TanzaniaResidenceError('HH.Geovariables_Y2 does not match the round 2 cover')
    return pd.Series(households.map(km).to_numpy(dtype=float), index=households.index)


def build_upd(path, district_names, distance_path):
    """2010-11, 2012-13 and 2014-15 (both samples) from the Uniform Panel cover."""
    cover = _upd_households(_raw(path))
    region = _text(get_dataframe(path)['ha_01_1']).loc[cover.index]
    pieces = []
    for number, wave in ROUNDS.items():
        c = cover[cover['round'].eq(number)]
        status = derive_residence_status(_codes(c, QUESTIONS[wave]), _ids(c.ha_09), wave)
        address = pd.DataFrame({'Region': region.loc[c.index], 'District': _text(c.ha_02_2)})
        named = pd.Series(False, index=c.index)
        if wave == '2010-11':
            if address.District.notna().any():
                raise TanzaniaResidenceError('2010-11 now has district names: read them')
            address['District'] = derive_district_name(
                c.ha_01_1, c.ha_02_1, c.clusterid, district_names)
            named = address.District.notna()
        band = pd.Series(pd.NA, index=c.index, dtype='string')
        if wave == '2010-11':
            band = derive_distance_band(_distances(distance_path, _ids(c.r_hhid)))
        measured = band.notna() & band.ne('unrecorded').fillna(False)
        frame = _finish(wave, c.r_hhid, status.assign(BaselineDistance=band), address, [
            (STATUS_KEY, _several_answers(wave, status)), (DISTRICT_KEY, named),
            (DISTANCE_KEY, measured)])
        # ha_07_1 "part of year 3?": the Refresh sample is the NO of round 4.
        refresh = status.HouseholdStatus.eq(NEW_SAMPLE)
        if wave == '2014-15' and (refresh != c.ha_07_1.eq(2)).any():
            raise TanzaniaResidenceError('2014-15: the two samples are not as reviewed')
        frame['Arm'] = 'panel' if wave != '2014-15' else refresh.map(
            {True: 'refresh', False: 'extended'}).to_numpy()
        pieces.append(frame)
    return pd.concat(pieces)[[*COLUMNS[:-1], 'BaselineDistance', 'Derivation']]


def build_2019(path):
    """2019-20: the Extended sample."""
    raw, wave = _raw(path), '2019-20'
    labels = get_dataframe(path)
    status = derive_residence_status(_codes(raw, QUESTIONS[wave]), _ids(raw.y4_hhid), wave)
    places = ['hh_a01_1', 'hh_a02_1', 't0_region', 't0_district']
    address, verified = derive_current_address(raw.assign(**{c: labels[c] for c in places}))
    old = derive_old_address_only(_codes(raw, QUESTIONS[wave]))
    return _finish(wave, raw.sdd_hhid, status, address.mask(old), [
        (STATUS_KEY, _several_answers(wave, status)), (ADDRESS_KEY, verified),
        (OLD_ADDRESS_KEY, old),
    ]).assign(Arm='extended')[COLUMNS]


def build_2020(path):
    """2020-21: the Refresh sample and its booster."""
    raw, wave = _raw(path), '2020-21'
    labels = get_dataframe(path)
    status = derive_residence_status(_codes(raw, QUESTIONS[wave]), _ids(raw.y4_hhid), wave)
    # This wave alone writes its places in mixed case; cluster_features does the same.
    address = pd.DataFrame({'Region': _text(labels.hh_a01_1).str.upper(),
                            'District': _text(labels.hh_a02_1).str.upper()})
    old = derive_old_address_only(_codes(raw, QUESTIONS[wave]))
    out = _finish(wave, raw.y5_hhid, status, address.mask(old), [
        (STATUS_KEY, _several_answers(wave, status)), (OLD_ADDRESS_KEY, old)])
    booster = out.HouseholdStatus.eq(NEW_SAMPLE)
    return out.assign(Arm=booster.map({True: 'booster', False: 'refresh'}))[COLUMNS]


COLUMNS = ['Arm', 'BaselineWave', 'HouseholdStatus', 'ResidenceStatus', 'ResidenceBasis',
           'ResidenceRegion', 'ResidenceDistrict', 'Derivation']


# --- registry inputs ---------------------------------------------------------

def _cover(wave):
    if wave not in COVERS:
        raise ValueError(f'household_residence is on {sorted(COVERS)}, not {wave!r}')
    raw = _raw(str(countries_root() / 'Tanzania' / COVERS[wave]))
    if COVERS[wave] == UPD:
        households = _upd_households(raw)
        raw = households[households['round'].map(ROUNDS).eq(wave)]
    return raw.assign(t=wave, i=_ids(raw[HHID[wave]])).set_index(['t', 'i'])


def inputs_residence_status(wave):
    """EVERY household of the wave: its recorded answers, as codes, and its own id
    (first column) and the previous round's id (second) as the form recorded them."""
    return _cover(wave)[[HHID[wave], PREVIOUS[wave], *QUESTIONS[wave]]]


def inputs_verified_address():
    """2019-20, every household: both recorded addresses and the two answers."""
    return _cover('2019-20')[['hh_tracking_status', 'loc_info', 't0_region', 't0_district',
                              'hh_a01_1', 'hh_a02_1']]


def inputs_old_address(wave):
    """2019-20 or 2020-21, every household: the answers and the addresses on the cover."""
    if wave not in ('2019-20', '2020-21'):
        raise ValueError(f'the old address is withheld in 2019-20 and 2020-21, not {wave!r}')
    old = ['t0_region', 't0_district'] if wave == '2019-20' else []
    return _cover(wave)[[*QUESTIONS[wave], *old, 'hh_a01_1', 'hh_a02_1']]


def inputs_distance_band():
    """2010-11, each household of the producer's file: its released distance, km."""
    raw = _raw(str(countries_root() / 'Tanzania' / DISTANCE))
    return raw.assign(t='2010-11', i=_ids(raw['y2_hhid'])).set_index(['t', 'i'])[['dist_Y1Y2']]


def inputs_district_name():
    """2010-11, every household: its recorded region and district codes and its cluster."""
    return _cover('2010-11')[['ha_01_1', 'ha_02_1', 'clusterid']]
