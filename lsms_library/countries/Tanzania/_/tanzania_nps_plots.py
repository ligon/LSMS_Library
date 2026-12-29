"""Tanzania ``plot_features`` for both seasons (GH #2097, ruling A2, 2026-12-21).

Each plot gets one row per season it has, on the index ``(t, i, plot_id,
season)``, with ``season`` in ``{'long rains', 'short rains'}``.  The rulings
this module carries out (maintainer, 2026-12-21; ledger
``.coder/ledger/sweep-tanzania-nps-plots-20261221.md``):

- Q2: a short-rains row for every plot CULTIVATED in the short rains plus every
  NEW plot.  In rounds 1-4 a plot is new when the 2B roster lists it or its 3B
  row says it is not listed in 3A; a new plot whose 3B row says it was not
  cultivated keeps its row (ruling 2026-12-21).  In 2019-20 and 2020-21 the 3B
  module decides, as in every wave (ruling 2026-12-22, S2-Q9, which replaced
  the union with the roster's ``ag2a_05a`` of 2026-12-21): ``ag3b_00 == 1``
  in 2020-21, any 3B answer in 2019-20, whose 3B has no gate.
- Q3: ``Area`` and ``SelfReportedArea`` sit once, on the row of the roster that
  measured the plot: 2A for a long-rains plot, 2B for a new short-rains plot,
  the one roster in the modern waves.  Lasting attributes on a short row are
  what 3B records for it, never copied from 3A.  For a plot already listed in
  3A, rounds 1-4 ask 3B none of them, so they are NA.
- Q4: ``Area`` is the GPS measurement where it is in (0, 2500] acres, else the
  farmer estimate in that range (:func:`derive_plot_area`).  Rows that use the
  estimate carry :data:`AREA_ESTIMATE` in ``Derivation``.
- Q5: ownership follows the World Bank harmonized code (``TZA_NPS{1..4}.do``).
  Rounds 1-3 ask ownership STATUS; round 4 and later ask how the plot was
  ACQUIRED.  A new short-rains plot uses the 3B ownership question.
  Acquisition code 11 (other) is NA in every round (ruling 2026-12-21).
- Q6: two 2012-13 household keys were corrected in the UPD
  (:data:`Y3_HHID_CORRECTIONS`).  A round-3 row under an old key is served
  under the corrected key (:func:`derive_corrected_y3_hhid`), keyed
  :data:`HHID_CORRECTION` in ``Derivation``.
- Refresh (WB 2862) and Extended (WB 3455) rows of 2014-15 stay distinct
  through ``SourceMember``: the catalogue number and the member of the row.
- ``season_year`` (GH #2284, ruling 2026-12-23): on short-rains rows of rounds
  1-4, the year the household said its last completed short rains fell in, as
  recorded, not verified (:func:`season_years`); NA everywhere else.  A blank
  from conflicting answers is registered (``season-year-conflict-withheld``).
  ``crop_production`` uses the same functions.
- ``SeasonUse``, ``StillHeld`` and ``NoLongerHeldReason`` (GH #2427): recorded
  answers, on long-rains rows of 2019-20 and 2020-21 only
  (:func:`season_use`, :func:`plot_control`); NA everywhere else.

The functions down to :func:`modern_plot_features` take caller-supplied frames
and do no IO.  :func:`build_round_plot_features` reads the pinned members for
``2008-15/_/plot_features.py``.
"""
from collections import Counter
from numbers import Real
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import NamedTuple
import math
import warnings

import pandas as pd

from lsms_library.derivations import MULTI_SEP, union_keys

LONG, SHORT = 'long rains', 'short rains'
SEASONS = (LONG, SHORT)
AREA_ESTIMATE = 'Tanzania::plot_features::area-farmer-estimate'
HHID_CORRECTION = 'Tanzania::plot_features::y3-hhid-upd-correction'
ACRE_LIMIT = 2500.0
HECTARES_PER_ACRE = 1.0 / 2.471053814671653
ATTRIBUTES = ('Tenure', 'TenureSystem', 'SoilType', 'Irrigated', 'Owned',
              'Certificate', 'ErosionProtection', 'Fallow')
COLUMNS = ('Area', 'AreaUnit', 'SelfReportedArea') + ATTRIBUTES + (
    'SourceMember', 'Derivation', 'season_year',
    'SeasonUse', 'StillHeld', 'NoLongerHeldReason')
INDEX = ('t', 'i', 'plot_id', 'season')
_DTYPES = dict(Area='Float64', AreaUnit='string', SelfReportedArea='Float64',
               Tenure='string', TenureSystem='string', SoilType='string',
               Irrigated='boolean', Owned='boolean', Certificate='boolean',
               ErosionProtection='boolean', Fallow='boolean',
               SourceMember='string', Derivation='string', season_year='Int64',
               SeasonUse='string', StillHeld='boolean', NoLongerHeldReason='string')

# GH #2427.  Codes read from the Stata value labels of the held members.
# ag3a_03, "How did you use this plot during the long rainy season ...?"; the
# six codes are the same in 2019-20 and 2020-21 (and in rounds 1-4).
SEASON_USE = MappingProxyType({1: 'cultivated', 2: 'rented_out', 3: 'given_out',
                               4: 'fallow', 5: 'forest', 6: 'other'})
# ag01_04 (2020-21 only), asked of plots listed in an earlier interview.
STILL_HELD = MappingProxyType({1: True, 2: False})
# ag01_11 (2020-21 only), asked where ag01_04 is "no".
NO_LONGER_HELD_REASON = MappingProxyType({
    1: 'sold', 2: 'abandoned', 3: 'taken', 4: 'redistributed_by_village',
    5: 'given_away', 6: 'stopped_renting'})

# Acquisition codes (ag3a_25, ag3b_25) that the printed form sends to the
# certificate question (28a) although the release holds no answer to it, by
# catalogue number.  2020-21: 4, land allocated by the village council.
CERTIFICATE_UNANSWERED = MappingProxyType({5639: frozenset({4})})

# NPS-UPD Basic Information Document, PDF p. 14, "Revisions to disseminated NPS
# data": "CASE 1: y3_hhid = "1875-105" was corrected to y3_hhid = "1877-001".
# CASE 2: y3_hhid = "2431-105" was corrected to y3_hhid = "2432-006"."
# (Tanzania/2008-15/Documentation/NPS_UPD_Basic_Information_Document.pdf,
# catalog 3814.)  The original R3 release carries the old keys; the UPD cover
# carries the new ones.
Y3_HHID_CORRECTIONS = MappingProxyType({'1875-105': '1877-001', '2431-105': '2432-006'})


def derive_corrected_y3_hhid(hhid):
    """The UPD's corrected round-3 household key for an original-release key
    (Q6): ``1875-105`` -> ``1877-001``, ``2431-105`` -> ``2432-006``, any other
    key unchanged.  Rows whose key this changes carry
    ``Tanzania::plot_features::y3-hhid-upd-correction``."""
    return Y3_HHID_CORRECTIONS.get(hhid, hhid)


class Member(NamedTuple):
    path: str  # relative to the folder's Data/
    md5: str

    @property
    def name(self):
        return PurePosixPath(self.path).name


class RoundSource(NamedTuple):
    round: int
    wave: str
    catalog: int
    folder: str
    household_key: str
    sec2a: Member
    sec2b: Member
    sec3a: Member
    sec3b: Member
    area2a: tuple  # (farmer estimate, GPS), acres
    area2b: tuple
    detail3a: tuple  # ((concept, variable), ...)
    detail3b: tuple
    listed: str  # 3B: is this plot listed in 3A? (2 = new plot)
    cultivated: str  # 3B: cultivated in the short rains? (1 = yes)
    coding: str
    plot_key: str = 'plotnum'

    @property
    def members(self):
        return (self.sec2a, self.sec2b, self.sec3a, self.sec3b)


def _detail(use, soil, erosion, irrigated, tenure, **title):
    return (('use', use), ('soil', soil), ('erosion', erosion), ('irrigated', irrigated),
            ('tenure', tenure)) + tuple(sorted(title.items()))


_R4 = ('ag2a_04', 'ag2a_09'), ('ag2b_15', 'ag2b_20'), \
    _detail('ag3a_03', 'ag3a_10', 'ag3a_15', 'ag3a_18', 'ag3a_25', cert='ag3a_28a', cert_other='ag3a_28d'), \
    _detail('ag3b_03', 'ag3b_10', 'ag3b_15', 'ag3b_18', 'ag3b_25', cert='ag3b_28a', cert_other='ag3b_28d'), \
    'ag3b_01b', 'ag3b_40', 'acquired-wb-r4'
_EXT = 'TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11'

# Members and checksums: examples/tanzania_nps/members.tsv (PR #2127).
SOURCES = (
    RoundSource(
        1, '2008-09', 76, '2008-15', 'hhid',
        Member('NPS-R1/SEC_2A.dta', '9b88272056654d70255e0499526d42f5'),
        Member('NPS-R1/SEC_2B.dta', 'f2200f24323d6c4f38277bc7e36a0021'),
        Member('NPS-R1/SEC_3A.dta', '9f8e689a2870dd6aed0f95e482ef30c9'),
        Member('NPS-R1/SEC_3B.dta', 'aba8ebb728d64d58d2bfcd067374ba4c'),
        ('s2aq4', 'area'), ('s2bq9', 'area'),
        _detail('s3aq3', 's3aq7', 's3aq12', 's3aq15', 's3aq22', title='s3aq25', title_type='s3aq26'),
        _detail('s3bq3', 's3bq7', 's3bq12', 's3bq15', 's3bq22', title='s3bq25', title_type='s3bq26'),
        's3bq1b', 's3bq36', 'status-yes-no'),
    RoundSource(
        2, '2010-11', 1050, '2008-15', 'y2_hhid',
        Member('NPS-R2/AG_SEC2A.dta', '6cfdb9e9cad2baf56c8ec2418afac9c0'),
        Member('NPS-R2/AG_SEC2B.dta', '25ce2447910bbad891bb41758022159c'),
        Member('NPS-R2/AG_SEC3A.dta', 'e6ed5e5e00cde0ca934bf09d6fd2c27a'),
        Member('NPS-R2/AG_SEC3B.dta', '1e8e6f988e480617955abc9d893c4575'),
        ('ag2a_04', 'ag2a_09'), ('ag2b_15', 'ag2b_20'),
        _detail('ag3a_03', 'ag3a_09', 'ag3a_14', 'ag3a_17', 'ag3a_24', title='ag3a_27', title_type='ag3a_28'),
        _detail('ag3b_03', 'ag3b_09', 'ag3b_14', 'ag3b_17', 'ag3b_24', title='ag3b_27', title_type='ag3b_28'),
        'ag3b_1b', 'ag3b_38', 'status-yes-no'),
    RoundSource(
        3, '2012-13', 2252, '2008-15', 'y3_hhid',
        Member('NPS-R3/AG_SEC_2A.dta', '27d7daa3f7b226269beaa297ed807125'),
        Member('NPS-R3/AG_SEC_2B.dta', 'cf6ceb20a4380df66fd77bafe4ba37f6'),
        Member('NPS-R3/AG_SEC_3A.dta', '468b62c8bb4287accc221fd946eabb14'),
        Member('NPS-R3/AG_SEC_3B.dta', 'e28d7a0ee23ece00cee339235bc5cf05'),
        ('ag2a_04', 'ag2a_09'), ('ag2b_15', 'ag2b_20'),
        _detail('ag3a_03', 'ag3a_10', 'ag3a_15', 'ag3a_18', 'ag3a_25', title_type='ag3a_28'),
        _detail('ag3b_03', 'ag3b_10', 'ag3b_15', 'ag3b_18', 'ag3b_25', title_type='ag3b_28'),
        'ag3b_01b', 'ag3b_40', 'status-title-type'),
    RoundSource(
        4, '2014-15', 2862, '2008-15', 'y4_hhid',
        Member('NPS-R4/ag_sec_2a.dta', 'c994b9acacd4fb7b08d0aeb4b03a7f72'),
        Member('NPS-R4/ag_sec_2b.dta', 'b767a2f1020f858804256c790ad9d87d'),
        Member('NPS-R4/ag_sec_3a.dta', 'b7abb29b9ab982ddd67494195ed21d25'),
        Member('NPS-R4/ag_sec_3b.dta', '924cf83afa5013183b156e3776ef158e'),
        *_R4),
    RoundSource(
        4, '2014-15', 3455, '2014-15-EXT', 'y4_hhid',
        Member(f'{_EXT}/ag_sec_2a.DTA', '61fa5dde37fb17b6f2b68406d7386fa0'),
        Member(f'{_EXT}/ag_sec_2b.DTA', '62ea66227586030002e357e30e096229'),
        Member(f'{_EXT}/ag_sec_3a.DTA', '974dadce902b44dcde9d45dbdfd62750'),
        Member(f'{_EXT}/ag_sec_3b.DTA', '1bf94a832f0e0fe640b9779c9758c2a8'),
        *_R4),
)
COVER = Member('upd4_hh_a.dta', 'dd8133164050755f4e2e33d37f08daa3')


class YearQuestion(NamedTuple):
    """One release's question "What year was the last completed short rainy
    season?", asked once per household and again in sections 3A and 3B."""
    years: tuple  # calendar year of answer code 1 and of code 2
    sec3a: str
    sec3b: str
    screen: Member = None  # the filter member, which round 1 does not release
    screen_var: str = 'ag2a_11'


# Code years: the public forms (CONTENTS.org, "Which calendar year each season
# covers").  Round 4's 3B value labels say 2011 / 2012, a leftover of round 3;
# its form prints 2013 / 2014.  Keyed by catalogue number.
YEAR_QUESTIONS = MappingProxyType({
    76: YearQuestion((2007, 2008), 's3aq64', 's3bq65'),
    1050: YearQuestion((2009, 2010), 'ag3a_73', 'ag3b_74',
                       Member('NPS-R2/AG_FILTERS.dta', '64abbdee7dab1f26bd5d03197d427df3')),
    2252: YearQuestion((2011, 2012), 'ag3a_75', 'ag3b_76',
                       Member('NPS-R3/FILTERS.dta', '3daf271ac8b94744272df43d976a9c5b')),
    2862: YearQuestion((2013, 2014), 'ag3a_75', 'ag3b_76',
                       Member('NPS-R4/ag_filters.dta', 'badc565d31748bac7ceb0b7f07a7a7f5')),
    3455: YearQuestion((2013, 2014), 'ag3a_75', 'ag3b_76',
                       Member(f'{_EXT}/ag_filters.DTA', '9f6f5ab065c32ce2d7bef52b911a994e')),
})


def year_members(source):
    """``((member, variable), ...)``: where one release records the answer."""
    q = YEAR_QUESTIONS[source.catalog]
    screen = () if q.screen is None else ((q.screen, q.screen_var),)
    return screen + ((source.sec3a, q.sec3a), (source.sec3b, q.sec3b))


def script_path(source, member):
    """A member's path as ``2008-15/_`` scripts name it, relative to ``2008-15/Data/``."""
    return member.path if source.folder == '2008-15' else f'../../{source.folder}/Data/{member.path}'


def year_manifest():
    """Every member :func:`read_season_years` reads, as the scripts name them."""
    return tuple(script_path(s, m) for s in SOURCES for m, _ in year_members(s))


# --- codes -------------------------------------------------------------------

def plot_codes():
    """The Tanzania code tables ``plot_features`` uses, from this directory's
    ``categorical_mapping.org`` ({int code: label}; a blank label is NA)."""
    from lsms_library.local_tools import get_categorical_mapping

    out = {}
    for table in ('harmonize_tenure', 'harmonize_tenure_status',
                  'harmonize_tenure_system', 'harmonize_soil'):
        raw = get_categorical_mapping(tablename=table, idxvars='Code',
                                      dirs=[str(Path(__file__).parent)],
                                      **{'Preferred Label': 'Preferred Label'})
        out[table] = {int(k): (pd.NA if pd.isna(v) or str(v).strip() in ('', '---')
                               else str(v).strip()) for k, v in raw.items()}
    return out


def _num(series):
    return pd.to_numeric(series, errors='coerce').astype('Int64')


def _label(series, table):
    return _num(series).map(table).astype('string')


def _yes_no(series):
    return _num(series).map({1: True, 2: False}).astype('boolean')


def _flag(code, true, na=frozenset()):
    """True where ``code`` is in ``true``, NA where it is missing or in ``na``,
    False for any other code."""
    out = pd.array([pd.NA] * len(code), dtype='boolean')
    known = code.notna().to_numpy()
    for k, v in enumerate(code.to_numpy(dtype=object)):
        if known[k] and v not in na:
            out[k] = v in true
    return pd.Series(out, index=code.index)


def _not_in(code, false):
    """False where ``code`` is in ``false``, NA where it is missing, else True."""
    out = pd.array([pd.NA] * len(code), dtype='boolean')
    known = code.notna().to_numpy()
    for k, v in enumerate(code.to_numpy(dtype=object)):
        if known[k]:
            out[k] = v not in false
    return pd.Series(out, index=code.index)


def plot_attributes(frame, fields, coding, codes):
    """Lasting plot attributes from one 3A or 3B frame, one row per input row.

    ``coding`` names the round's questions:

    - ``status-yes-no`` (rounds 1-2): ownership status, a title yes/no question
      and the title type.  ``TZA_NPS1.do`` / ``TZA_NPS2.do``: owned = status in
      {1 owned, 5 shared ownership}; certificate = title yes; no certificate
      unless owned.
    - ``status-title-type`` (round 3): ownership status and the title type, 11
      = NO TITLE, with no yes/no question.  ``TZA_NPS3.do``: certificate =
      type not in {9, 10, 11}.
    - ``acquired-wb-r4`` (round 4, Refresh and Extended): how acquired, the
      legal certificate (28a) and other documents (28d).  ``TZA_NPS4.do``:
      owned = acquired in {1, 2, 5, 9}, NA for 11 (other); certificate = 28a
      in {1, 2}, or 28d in 1-5.

    ``Tenure``: rounds 1-3 map ownership status through
    ``harmonize_tenure_status``, round 4 how acquired through
    ``harmonize_tenure``; ``rented_out`` where the plot was rented or given out
    (use 2 or 3).  ``TenureSystem``: the title or certificate type through
    ``harmonize_tenure_system`` (1 granted right of occupancy, 2 customary).
    ``Certificate`` is forced False only where ``Owned`` is False, as the
    do-files' ``replace plot_certificate=0 if plot_owned==0`` does; a missing
    ``Owned`` leaves it as answered.
    """
    f = dict(fields)
    use = _num(frame[f['use']])
    tenure_q = _num(frame[f['tenure']])
    if coding in ('status-yes-no', 'status-title-type'):
        tenure = tenure_q.map(codes['harmonize_tenure_status']).astype('string')
        owned = _flag(tenure_q, {1, 5})
        title_type = _num(frame[f['title_type']])
        if coding == 'status-yes-no':
            cert = _yes_no(frame[f['title']])
        else:
            cert = _not_in(title_type, {9, 10, 11})
        system = title_type.map(codes['harmonize_tenure_system']).astype('string')
    elif coding == 'acquired-wb-r4':
        tenure = tenure_q.map(codes['harmonize_tenure']).astype('string')
        owned = _flag(tenure_q, {1, 2, 5, 9}, na={11})
        cert_a = _num(frame[f['cert']])
        cert = cert_a.map({1: True, 2: True, 3: False}).astype('boolean')
        cert = cert.mask(_num(frame[f['cert_other']]).isin([1, 2, 3, 4, 5]).fillna(False), True)
        system = cert_a.map(codes['harmonize_tenure_system']).astype('string')
    else:
        raise ValueError(f'unknown plot attribute coding {coding!r}')
    cert = cert.mask(owned.eq(False).fillna(False), False)
    tenure = tenure.mask(use.isin([2, 3]).fillna(False), 'rented_out')
    out = pd.DataFrame({
        'Tenure': tenure.to_numpy(),
        'TenureSystem': system.to_numpy(),
        'SoilType': _label(frame[f['soil']], codes['harmonize_soil']).to_numpy(),
        'Irrigated': _yes_no(frame[f['irrigated']]).to_numpy(),
        'Owned': owned.to_numpy(),
        'Certificate': cert.to_numpy(),
        'ErosionProtection': _yes_no(frame[f['erosion']]).to_numpy(),
        'Fallow': _flag(use, {4}).to_numpy(),
    }, index=frame.index)
    return out.astype({c: _DTYPES[c] for c in ATTRIBUTES})


# --- area (registered derivation) ---------------------------------------------

def _screen(acres):
    """Acres as Float64, NA outside (0, 2500]."""
    acres = pd.to_numeric(pd.Series(acres), errors='coerce').astype('Float64')
    return acres.where(((acres > 0) & (acres <= ACRE_LIMIT)).fillna(False), pd.NA)


def derive_plot_area(estimate, gps):
    """GPS-else-farmer-estimate plot area, in acres (GH #2117, ruling Q4).

    Each input is screened to (0, 2500] acres (a zero, a negative or anything
    over 2,500 acres is treated as not recorded).  Area is the screened GPS
    measurement where there is one, else the screened farmer estimate.  Returns
    ``(area, estimate_used)``: Float64 acres, and a boolean that is True exactly
    where Area is the farmer estimate -- the rows keyed
    ``Tanzania::plot_features::area-farmer-estimate``.  The rule is the one
    ``tanzania.plot_features_for_wave`` has served for 2019-20 and 2020-21
    since GH #167; the modern wave scripts assert they agree.
    """
    est, gps = _screen(estimate), _screen(gps)
    area = gps.where(gps.notna(), est)
    used = (gps.isna() & est.notna()).astype('boolean')
    return area, used


def _area_columns(estimate, gps, index):
    area, used = derive_plot_area(estimate, gps)
    est = _screen(estimate)
    out = pd.DataFrame({
        'Area': (area * HECTARES_PER_ACRE).to_numpy(),
        'AreaUnit': pd.array(['acres'] * len(area), dtype='string'),
        'SelfReportedArea': (est * HECTARES_PER_ACRE).to_numpy(),
        'Derivation': pd.array([AREA_ESTIMATE if u else pd.NA for u in used.to_numpy()],
                               dtype='string'),
    }, index=index)
    out['AreaUnit'] = out['AreaUnit'].where(out['Area'].notna(), pd.NA)
    return out.astype({c: _DTYPES[c] for c in out.columns})


# --- keys ---------------------------------------------------------------------

def _text_key(value):
    return isinstance(value, str) and bool(value) and all(
        c.isprintable() and not c.isspace() for c in value)


def _plot_text(value):
    """A plot number as served: text as recorded, an integral number as its
    integer.  The ``plot_geovariables`` rule (GH #449), so the two tables'
    round 1-3 keys agree.  None for a missing or malformed key."""
    if isinstance(value, str):
        return value if _text_key(value) else None
    if (isinstance(value, Real) and not isinstance(value, bool) and math.isfinite(value)
            and value >= 0 and value % 1 == 0):
        return str(int(value))
    return None


def _missing(value):
    return value is None or (isinstance(value, str) and value.strip() == '') or (
        not isinstance(value, str) and pd.isna(value))


class Keyed(NamedTuple):
    rows: pd.DataFrame  # indexed by (i, plot_id), native columns kept
    report: dict
    corrected: frozenset  # (i, plot_id) keys served under a corrected round-3 key


def key_rows(frame, source, member, cover_keys, ambiguous=frozenset()):
    """Key one member's rows by ``(i, plot_id)``.

    Rows with no plot number are household lines, not plots: counted and
    dropped.  A malformed key is counted and dropped.  Round-3 keys are
    corrected first (:data:`Y3_HHID_CORRECTIONS`).  A household outside the
    round's UPD cover, or one the committed ID map would merge with another
    (``ambiguous``), is withheld and counted.  Refuses duplicate keys.
    """
    report = Counter(rows=len(frame))
    hh, plot, keep, corrected = [], [], [], set()
    for pos, (h, p) in enumerate(zip(frame[source.household_key], frame[source.plot_key])):
        if _missing(p):
            report['no_plot_key'] += 1
            continue
        h_text, p_text = (h if _text_key(h) else None), _plot_text(p)
        if h_text is None or p_text is None:
            report['malformed_key'] += 1
            continue
        fixed = h_text
        if source.round == 3:
            h_text = derive_corrected_y3_hhid(h_text)
        if h_text not in cover_keys:
            report['not_in_cover'] += 1
            continue
        if h_text in ambiguous:
            report['ambiguous_household'] += 1
            continue
        if h_text != fixed:
            report['corrected_y3_key'] += 1
            corrected.add((h_text, p_text))
        hh.append(h_text)
        plot.append(p_text)
        keep.append(pos)
    rows = frame.iloc[keep].copy()
    rows.index = pd.MultiIndex.from_arrays([hh, plot], names=['i', 'plot_id'])
    if not rows.index.is_unique:
        raise ValueError(f'{source.wave}/{member.path}: duplicate (household, plot) keys')
    report['kept'] = len(rows)
    return Keyed(rows, dict(report), frozenset(corrected))


def _keys(pairs):
    pairs = list(pairs)
    return pd.MultiIndex.from_arrays([[k[0] for k in pairs], [k[1] for k in pairs]],
                                     names=['i', 'plot_id'])


def _ordered_union(*indexes):
    seen, out = set(), []
    for index in indexes:
        for key in index:
            if key not in seen:
                seen.add(key)
                out.append(key)
    return _keys(out)


def _finish(frame, t, season):
    frame = frame.reset_index()
    frame.insert(0, 't', t)
    frame['season'] = season
    frame = frame.set_index(list(INDEX))
    for column in COLUMNS:
        if column not in frame:
            frame[column] = pd.NA
    return frame.loc[:, list(COLUMNS)].astype(_DTYPES)


def round_plot_features(source, sec2a, sec2b, sec3a, sec3b, cover_keys, codes,
                        ambiguous=frozenset()):
    """Both seasons' rows for one original-release round (and sample).

    Long rains: every plot of the 2A roster or 3A, with 2A's area and 3A's
    attributes.  Short rains: every plot the 2B roster lists or 3B calls new
    (not listed in 3A), and every 3B plot cultivated in the short rains, with
    2B's area and 3B's attributes.  Returns ``(frame, report)``.
    """
    keyed = {name: key_rows(frame, source, member, cover_keys, ambiguous)
             for name, frame, member in (('2a', sec2a, source.sec2a), ('2b', sec2b, source.sec2b),
                                         ('3a', sec3a, source.sec3a), ('3b', sec3b, source.sec3b))}
    a2, b2, a3, b3 = (keyed[k].rows for k in ('2a', '2b', '3a', '3b'))
    overlap = a2.index.intersection(b2.index)
    if len(overlap):
        raise ValueError(f'{source.wave}: {len(overlap)} plots are in both the 2A and 2B rosters')

    def member(m):
        return f'{source.catalog}/{m.name}'

    long_keys = _ordered_union(a2.index, a3.index)
    long = pd.DataFrame(index=long_keys)
    long = long.join(_area_columns(a2[source.area2a[0]], a2[source.area2a[1]], a2.index))
    long = long.join(plot_attributes(a3, source.detail3a, source.coding, codes))
    long['SourceMember'] = [member(source.sec2a) if k in a2.index else member(source.sec3a)
                            for k in long.index]

    listed = _num(b3[source.listed])
    cultivated = _num(b3[source.cultivated])
    new_3b = b3.index[(listed == 2).fillna(False).to_numpy()]
    cult = b3.index[(cultivated == 1).fillna(False).to_numpy()]
    short_keys = _ordered_union(b2.index, new_3b, cult)
    short = pd.DataFrame(index=short_keys)
    short = short.join(_area_columns(b2[source.area2b[0]], b2[source.area2b[1]], b2.index))
    short = short.join(plot_attributes(b3, source.detail3b, source.coding, codes))
    short['SourceMember'] = [member(source.sec2b) if k in b2.index else member(source.sec3b)
                             for k in short.index]

    new = set(b2.index) | set(new_3b)
    not_cultivated = set(b3.index[(cultivated == 2).fillna(False).to_numpy()])
    report = {
        'sections': {k: v.report for k, v in keyed.items()},
        'long_rows': len(long), 'short_rows': len(short),
        'short_new': len(new), 'short_new_by_roster': len(set(b2.index)),
        'short_new_by_3b_only': len(set(new_3b) - set(b2.index)),
        'short_continuing_cultivated': len(set(cult) - new),
        'short_new_answered_not_cultivated': len(new & not_cultivated),
        'short_new_not_in_3b': len(new - set(b3.index)),
        'long_households': long.index.get_level_values('i').nunique(),
        'short_households': short.index.get_level_values('i').nunique(),
    }
    out = pd.concat([_finish(long, source.wave, LONG), _finish(short, source.wave, SHORT)])
    if not out.index.is_unique:
        raise ValueError(f'{source.wave}: duplicate plot_features keys')
    corrected = frozenset().union(*(k.corrected for k in keyed.values()))
    hit = [(i, p) in corrected for i, p in zip(out.index.get_level_values('i'),
                                                out.index.get_level_values('plot_id'))]
    if any(hit):
        out.loc[hit, 'Derivation'] = pd.array(
            [union_keys([d, HHID_CORRECTION]) for d in out.loc[hit, 'Derivation']], dtype='string')
    report['rows_under_corrected_key'] = int(sum(hit))
    return out, report


# --- the short-rains year (GH #2284) ---------------------------------------------

def _answered_years(source, answers):
    """``(household, code, year)`` arrays per place of ``answers``, blanks left
    out and round-3 keys corrected.  An answer that is not one of the two codes
    of the form stops the build, naming the file and the variable."""
    years = dict(zip((1, 2), YEAR_QUESTIONS[source.catalog].years))
    for member, variable, households, raw in answers:
        codes = pd.to_numeric(raw, errors='coerce').to_numpy(dtype=float, na_value=float('nan'))
        given = raw.notna().to_numpy()
        # Compared as recorded: a label, or 1.5, would otherwise blank the
        # column without a word or fail without saying where.
        unknown = {str(r) for r, c, g in zip(raw, codes, given) if g and c not in years}
        if unknown:
            raise ValueError(f'{source.wave} (WB {source.catalog}): unknown short-rains year '
                             f'answers {sorted(unknown)[:5]} in {member.path}, variable {variable}')
        yield member, variable, [
            (derive_corrected_y3_hhid(h) if source.round == 3 else h, r, years[c])
            for h, r, c, g in zip(households, raw, codes, given) if g and _text_key(h)]


def season_years(source, answers):
    """``{household: year}`` from one release's own answers.

    ``answers`` are ``(member, variable, households, codes)``, one per place the
    release records the question (:func:`year_members`).  A household gets a
    year where ALL its answers name the same one, and ``pd.NA`` where they
    differ, between places or within one; a household with no answer is absent.
    Round-3 keys are corrected as the rows' keys are.  An unknown code stops
    the build.
    """
    named = {}
    for _, _, given in _answered_years(source, answers):
        for h, _, year in given:
            named.setdefault(h, set()).add(year)
    return {h: (next(iter(y)) if len(y) == 1 else pd.NA) for h, y in named.items()}


def add_season_year(frame, years):
    """Fill ``season_year`` on the short-rains rows of one release's ``frame``
    (levels ``i`` and ``season``) from :func:`season_years`; NA on every other
    row.  Returns ``(frame, report)``."""
    i = frame.index.get_level_values('i')
    short = frame.index.get_level_values('season') == SHORT
    out = frame.copy()
    out['season_year'] = pd.array([years.get(h, pd.NA) if s else pd.NA for h, s in zip(i, short)],
                                  dtype='Int64')
    blank = out['season_year'].isna().to_numpy() & short
    conflict = blank & i.isin([h for h, y in years.items() if pd.isna(y)])
    silent = blank & ~conflict
    return out, {
        'rows_filled': int((short & ~blank).sum()), 'households_filled': i[short & ~blank].nunique(),
        'rows_conflict': int(conflict.sum()), 'households_conflict': i[conflict].nunique(),
        'rows_no_answer': int(silent.sum()), 'households_no_answer': i[silent].nunique()}


def _year_answers(source, country):
    """One release's answers as recorded, for :func:`season_years`."""
    from lsms_library.country import Wave

    wave = (country[source.wave] if source.folder == '2008-15'
            else Wave(source.wave, source.folder, country))
    answers = []
    for member, variable in year_members(source):
        frame = _read(wave, member, (source.household_key, variable))
        answers.append((member, variable, frame[source.household_key], frame[variable]))
    return answers


def read_season_years(source, country):
    """Read one release's year answers and return :func:`season_years`."""
    years = season_years(source, _year_answers(source, country))
    if not years:
        places = ', '.join(f'{m.path} {v}' for m, v in year_members(source))
        raise ValueError(f'{source.wave} (WB {source.catalog}): no household answers the '
                         f'short-rains year in {places}')
    return years


def inputs_season_year_conflict(wave):
    """The recorded answers of each household whose ``season_year`` is blank
    because they differ: one row per answer given, at ``(t, i)``, the code under
    its own variable name, ``member`` the file.  Includes conflicting households
    with no short-rains row.  Re-reads the sources; nothing is cached."""
    from lsms_library.country import Country

    sources = [s for s in SOURCES if s.wave == wave]
    if not sources:
        raise ValueError(f'season-year-conflict-withheld covers no wave {wave!r}')
    country = Country('Tanzania', preload_panel_ids=False)
    pieces = []
    for source in sources:
        answers = _year_answers(source, country)
        conflict = {h for h, y in season_years(source, answers).items() if pd.isna(y)}
        for member, variable, given in _answered_years(source, answers):
            rows = [(h, r) for h, r, _ in given if h in conflict]
            pieces.append(pd.DataFrame({
                't': wave, 'i': [h for h, _ in rows], 'member': f'{source.catalog}/{member.name}',
                variable: [r for _, r in rows]}))
    # A place none of them answered keeps its column, blank.
    columns = ['t', 'i', 'member', *dict.fromkeys(v for s in sources for _, v in year_members(s))]
    out = pd.concat([p for p in pieces if len(p)], ignore_index=True).reindex(columns=columns)
    return out.set_index(['t', 'i']).sort_index()


# --- the two modern waves ------------------------------------------------------

# --- use and control of a plot (GH #2427) ----------------------------------------

def _coded(series, labels, dtype):
    """``series`` through ``labels``, blank as NA; any other code raises."""
    code = _num(series)
    unknown = sorted(set(code.dropna()) - set(labels))
    if unknown:
        raise ValueError(f'plot_features: {series.name} has codes {unknown} outside {sorted(labels)}')
    return code.map(labels).astype(dtype)


def season_use(use):
    """``SeasonUse``: the recorded use of a plot in the long rains (3A)."""
    return _coded(use, SEASON_USE, 'string')


def plot_control(history, roster, detail, household='y5_hhid', plot='plot_id'):
    """``StillHeld`` and ``NoLongerHeldReason`` of 2020-21, by (household, plot).

    ``history`` (ag_sec_01) starts from the plots listed in an earlier
    interview, asks whether the household still holds each (``ag01_04``) and,
    if not, why (``ag01_11``).  A plot new in the round is not asked.

    Refuses unless the three members hold the same plots, once each, and agree
    on the plot's earlier number (``ag01_01``, ``ag2a_05``, ``prevplot_id``),
    and unless each question was answered only where it was asked.
    """
    from lsms_library.local_tools import format_id

    earlier = {}
    for name, frame, number in (('ag_sec_01', history, 'ag01_01'), ('ag_sec_02', roster, 'ag2a_05'),
                                ('ag_sec_3a', detail, 'prevplot_id')):
        keys = _keys(zip(frame[household].apply(format_id), frame[plot].apply(format_id)))
        if not keys.is_unique:
            raise ValueError(f'plot_features: duplicate plots in {name}')
        text = frame[number].astype('string').str.strip()
        earlier[name] = pd.Series(text.mask(text == '').to_numpy(), index=keys, dtype='string')
    first = earlier['ag_sec_01']
    for name in ('ag_sec_02', 'ag_sec_3a'):
        other = earlier[name]
        if len(other) != len(first) or not other.index.isin(first.index).all():
            raise ValueError(f'plot_features: ag_sec_01 and {name} hold different plots')
        if not other.reindex(first.index).equals(first):
            raise ValueError(f'plot_features: ag_sec_01 and {name} disagree on the earlier plot number')
    out = pd.DataFrame({'StillHeld': _coded(history['ag01_04'], STILL_HELD, 'boolean').to_numpy(),
                        'NoLongerHeldReason': _coded(history['ag01_11'], NO_LONGER_HELD_REASON,
                                                     'string').to_numpy()}, index=first.index)
    if bool((out['StillHeld'].notna() & first.isna()).any()):
        raise ValueError('plot_features: ag01_04 answered for a plot with no earlier number')
    if bool((out['NoLongerHeldReason'].notna() & ~out['StillHeld'].eq(False).fillna(False)).any()):
        raise ValueError('plot_features: ag01_11 answered for a plot not reported as given up')
    return out


def certificate_unknown(detail, colmap, unanswered=frozenset()):
    """Rows of a 2019-20 or 2020-21 detail member (3A or 3B) whose certificate
    is unknown, where ``plot_features_for_wave`` codes False (GH #2427):

    - how the plot was acquired and both title questions are blank (the WB code
      leaves these missing too).  With a title answer but no acquisition the
      False stays; no released row is like that; or
    - the plot was acquired in a way in ``unanswered`` and the certificate
      question (28a) is blank.  The documents question (28d) may be answered:
      it asks about other documents, so it does not settle this one.
    """
    acquired, cert, other = (_num(detail[colmap[c]]) for c in ('acquire', 'legal_cert', 'cert_other'))
    return cert.isna() & ((acquired.isna() & other.isna())
                          | acquired.isin(list(unanswered)).fillna(False))


def modern_plot_features(t, catalog, sec02, sec3a, sec3b, colmap, colmap3b, gates,
                         plot_features_for_wave, members, history=None):
    """Both seasons' rows for 2019-20 or 2020-21.

    Long rows are ``plot_features_for_wave`` unchanged (one roster, AG_SEC_02,
    and 3A), with ``season = 'long rains'``.  A plot gets a short row when the
    3B module says it was cultivated in the short rains (GH #2097 ruling
    S2-Q9, 2026-12-22: section 3B decides in every wave).  ``gates`` is
    ``(roster, module)``: the roster's short-rains question
    (``ag2a_05a == 1``), which no longer selects a row (a roster-only plot is
    counted in the report as ``roster_only``, not served), and the module's
    gate (``ag3b_00 == 1`` in 2020-21).  2019-20's 3B has no gate question, so
    a ``module`` of ``None`` reads a 3B row that answers any lasting question
    as the module's yes.  Short rows take 3B's answers through the SAME
    ``plot_features_for_wave`` coding, with no area: the roster measured the
    plot once, on its long row (Q3).

    ``SourceMember`` on a short row names the instruments that said yes:
    ``{catalog}/{3b}``, or ``{catalog}/{roster}`` and it joined by
    ``derivations.MULTI_SEP`` where the roster said yes as well (the stage-1
    spelling, kept so the rows served then are unchanged).  ``members`` is
    ``(roster, 3a, 3b)`` member names.

    Long rows also carry ``SeasonUse`` (3A), and ``StillHeld`` and
    ``NoLongerHeldReason`` where ``history`` (2020-21's ag_sec_01) is given;
    short rows leave all three NA (GH #2427).  ``Certificate`` is NA, not
    False, where :func:`certificate_unknown`.  Returns ``(frame, report)``.
    """
    from lsms_library.local_tools import format_id

    hh, pl = colmap['hhid'], colmap['plot']
    long = plot_features_for_wave(t, sec02, sec3a, colmap)
    roster_keys = list(zip(sec02[hh].apply(format_id), sec02[pl].apply(format_id)))
    area = _area_columns(sec02[colmap['area_est']], sec02[colmap['area_gps']], _keys(roster_keys))
    if not area.index.is_unique:
        raise ValueError(f'plot_features {t}: duplicate roster keys')
    joined = long.reset_index(level='t', drop=True).join(area[['Area', 'Derivation']],
                                                         rsuffix='_rule')
    same = (joined['Area'].isna() & joined['Area_rule'].isna()) | (
        (joined['Area'] - joined['Area_rule']).abs() <= 1e-9).fillna(False)
    if not bool(same.all()):
        raise ValueError(f'plot_features {t}: derive_plot_area disagrees with the served Area '
                         f'on {int((~same).sum())} rows')
    long = long.copy()
    long['SourceMember'] = [f'{catalog}/{members[0]}' if k in area.index else f'{catalog}/{members[1]}'
                            for k in joined.index]
    long['Derivation'] = joined['Derivation'].to_numpy()
    # By key: plot_features_for_wave merges the two members and may reorder them.
    use = pd.Series(season_use(sec3a[colmap['use']]).to_numpy(), dtype='string',
                    index=_keys(zip(sec3a[hh].apply(format_id), sec3a[pl].apply(format_id))))
    if not use.index.is_unique:
        raise ValueError(f'plot_features {t}: duplicate 3A keys')
    long['SeasonUse'] = use.reindex(joined.index).to_numpy()
    if history is not None:
        control = plot_control(history, sec02, sec3a, hh, pl).reindex(joined.index)
        for column in control:
            long[column] = control[column].array
    unanswered = CERTIFICATE_UNANSWERED.get(catalog, frozenset())
    # Includes every plot given up: 3A asked nothing about those.
    unknown = use.index[certificate_unknown(sec3a, colmap, unanswered).to_numpy()]
    long.loc[joined.index.isin(unknown), 'Certificate'] = pd.NA
    long = _finish(long.reset_index(level='t', drop=True), t, LONG)

    b_keys = _keys(zip(sec3b[colmap3b['hhid']].apply(format_id),
                       sec3b[colmap3b['plot']].apply(format_id)))
    if not b_keys.is_unique:
        raise ValueError(f'plot_features {t}: duplicate 3B keys')
    roster_var, module_var = gates
    # A 3B row answers when any lasting question has an answer.
    asked = [v for k, v in colmap3b.items() if k not in ('hhid', 'plot') and v in sec3b]
    any_answer = pd.concat([_num(sec3b[v]).notna() for v in asked], axis=1).any(axis=1)
    answered = b_keys[any_answer.to_numpy()]
    roster_yes = _keys(k for k, yes in zip(roster_keys, (_num(sec02[roster_var]) == 1)
                                            .fillna(False).to_numpy()) if yes)
    module_yes = (answered if module_var is None
                  else b_keys[(_num(sec3b[module_var]) == 1).fillna(False).to_numpy()])
    by_roster, by_module = set(roster_yes), set(module_yes)
    # Section 3B decides (S2-Q9); the stage-1 row order is kept.
    selected = _keys(k for k in _ordered_union(roster_yes, module_yes) if k in by_module)
    stub = pd.DataFrame({colmap3b['hhid']: [k[0] for k in selected],
                         colmap3b['plot']: [k[1] for k in selected],
                         '_no_estimate': float('nan'), '_no_gps': float('nan')})
    attached = sec3b[b_keys.isin(selected)]
    with warnings.catch_warnings():
        # A selected plot with no 3B row is expected (2019-20); counted below.
        warnings.filterwarnings('ignore', message=r'plot_features .* did not match')
        short = plot_features_for_wave(t, stub, attached,
                                       {**colmap3b, 'area_est': '_no_estimate', 'area_gps': '_no_gps'})
    short = short.reset_index(level='t', drop=True)
    # A selected plot whose 3B row answers nothing (or that has no 3B row)
    # gets NA attributes, not the coding's defaults: plot_features_for_wave
    # sets Certificate False wherever the acquisition answer is blank.
    unasked = ~short.index.isin(answered)
    short.loc[unasked, [c for c in ATTRIBUTES if c in short]] = pd.NA
    unknown = b_keys[certificate_unknown(sec3b, colmap3b, unanswered).to_numpy()]
    short.loc[short.index.isin(unknown), 'Certificate'] = pd.NA
    said_yes = {(False, True): f'{catalog}/{members[2]}',
                (True, True): f'{catalog}/{members[0]}{MULTI_SEP}{catalog}/{members[2]}'}
    short['SourceMember'] = [said_yes[(k in by_roster, k in by_module)] for k in short.index]
    short = _finish(short, t, SHORT)
    report = {
        'long_rows': len(long), 'short_rows': len(short),
        'roster_yes': len(by_roster), 'module_yes': len(by_module),
        'module_rule': 'any 3B answer' if module_var is None else f'{module_var} == 1',
        'both': len(by_roster & by_module), 'roster_only': len(by_roster - by_module),
        'module_only': len(by_module - by_roster), '3b_answered': len(answered),
        '3b_answers_attached': len(set(answered) & set(selected)),
        '3b_answers_not_served': len(set(answered) - set(selected)),
        'short_rows_without_3b_answer': len(set(selected) - set(answered)),
        'short_rows_masked_unanswered': int(unasked.sum()),
        'estimate_area_rows': int(long['Derivation'].notna().sum()),
    }
    out = pd.concat([long, short])
    if not out.index.is_unique:
        raise ValueError(f'plot_features {t}: duplicate keys')
    return out, report


# --- IO for 2008-15/_/plot_features.py ------------------------------------------

class PlotFeaturesBridgeWarning(UserWarning):
    """Rows of an original-release plot member were withheld."""


def _cover_keys(cover, round_number):
    keys = set()
    for rd, hhid in zip(cover['round'], cover['r_hhid']):
        if isinstance(rd, Real) and not isinstance(rd, bool) and rd == round_number and _text_key(hhid):
            keys.add(hhid)
    return keys


def _ambiguous(cover_keys, wave_map):
    counts = Counter(wave_map.get(k, k) for k in cover_keys)
    return frozenset(k for k in cover_keys if counts[wave_map.get(k, k)] > 1)


def _columns(source, member):
    keys = (source.household_key, source.plot_key)
    if member is source.sec2a:
        return keys + source.area2a
    if member is source.sec2b:
        return keys + source.area2b
    if member is source.sec3a:
        return keys + tuple(v for _, v in source.detail3a)
    return keys + tuple(v for _, v in source.detail3b) + (source.listed, source.cultivated)


def _read(wave, member, columns):
    try:
        return wave.sources.read(f'Data/{member.path}', columns=columns, checksum=member.md5)
    except Exception as exc:
        raise RuntimeError(f'{wave.name}: plot member {member.path} unavailable or invalid '
                           f'({type(exc).__name__}: {exc})') from None


def build_round_plot_features(data_members, cover_member, year_answer_members):
    """Read and build every original-release round, R1-R4 with Extended.

    ``data_members`` are the members as the wave script names them, relative
    to ``2008-15/Data/``; they must equal :data:`SOURCES` before any IO, and
    ``year_answer_members`` must equal :func:`year_manifest`.
    Returns raw household keys; the framework walks them once.
    """
    from lsms_library.country import Country, Wave

    expected = tuple(script_path(s, m) for s in SOURCES for m in s.members)
    if (tuple(data_members) != expected or cover_member != COVER.path
            or tuple(year_answer_members) != year_manifest()):
        raise ValueError('Tanzania/plot_features: script sources do not match the sealed manifest')
    country = Country('Tanzania', preload_panel_ids=False)
    cover = country['2008-09'].sources.read(f'Data/{COVER.path}', columns=('round', 'r_hhid'),
                                            checksum=COVER.md5)
    updated_ids = country.updated_ids
    if updated_ids is None:
        raise RuntimeError('Tanzania/plot_features: missing committed household ID map')
    codes = plot_codes()
    frames, reports = [], {}
    for source in SOURCES:
        wave = (country[source.wave] if source.folder == '2008-15'
                else Wave(source.wave, source.folder, country))
        cover_keys = _cover_keys(cover, source.round)
        ambiguous = _ambiguous(cover_keys, updated_ids.get(source.wave, {}))
        sections = [_read(wave, m, _columns(source, m)) for m in source.members]
        frame, report = round_plot_features(source, *sections, cover_keys, codes, ambiguous)
        frame, report['season_year'] = add_season_year(frame, read_season_years(source, country))
        withheld = {k: {r: n for r, n in v.items() if r in ('malformed_key', 'not_in_cover',
                                                          'ambiguous_household') and n}
                    for k, v in report['sections'].items()}
        withheld = {k: v for k, v in withheld.items() if v}
        if withheld:
            warnings.warn(f'{source.wave} (WB {source.catalog}): plot rows withheld {withheld}',
                          PlotFeaturesBridgeWarning, stacklevel=2)
        reports[(source.wave, source.catalog)] = report
        frames.append(frame)
    out = pd.concat(frames)
    if not out.index.is_unique:
        raise ValueError('Tanzania/plot_features: duplicate keys across samples')
    out.attrs['plot_features_report'] = {f'{w}/{c}': r for (w, c), r in reports.items()}
    return out


def inputs_plot_area(wave):
    """The raw area answers behind one wave's ``Area``, at ``(t, i, plot_id,
    season)`` and under their own variable names, keyed to join the served
    rows (raw household keys; ``Country.derivation_inputs`` walks them).
    Re-reads the sources; nothing is cached."""
    from lsms_library.country import Country, Wave
    from lsms_library.local_tools import format_id

    country = Country('Tanzania', preload_panel_ids=False)
    pieces = []
    if wave in ('2019-20', '2020-21'):
        hh, pl, name = (('sdd_hhid', 'plotnum', 'AG_SEC_02.dta') if wave == '2019-20'
                        else ('y5_hhid', 'plot_id', 'ag_sec_02.dta'))
        raw = country[wave].sources.read(f'Data/{name}', columns=(hh, pl, 'ag2a_04', 'ag2a_09'))
        piece = pd.DataFrame({'t': wave, 'i': raw[hh].apply(format_id).to_numpy(),
                              'plot_id': raw[pl].apply(format_id).to_numpy(), 'season': LONG,
                              'ag2a_04': raw['ag2a_04'].to_numpy(), 'ag2a_09': raw['ag2a_09'].to_numpy()})
        pieces.append(piece)
    else:
        sources = [s for s in SOURCES if s.wave == wave]
        if not sources:
            raise ValueError(f'area-farmer-estimate covers no wave {wave!r}')
        cover = country['2008-09'].sources.read(f'Data/{COVER.path}', columns=('round', 'r_hhid'),
                                                checksum=COVER.md5)
        for source in sources:
            w = (country[source.wave] if source.folder == '2008-15'
                 else Wave(source.wave, source.folder, country))
            for member, (est, gps), season in ((source.sec2a, source.area2a, LONG),
                                               (source.sec2b, source.area2b, SHORT)):
                rows = key_rows(_read(w, member, _columns(source, member)), source, member,
                                _cover_keys(cover, source.round)).rows
                piece = rows[[est, gps]].reset_index()
                piece.insert(0, 't', wave)
                piece['season'] = season
                piece['member'] = f'{source.catalog}/{member.name}'
                pieces.append(piece)
    out = pd.concat(pieces, ignore_index=True)
    return out.set_index(list(INDEX))


def inputs_y3_hhid_correction():
    """The round-3 member rows recorded under an old household key, at
    ``(t, i, plot_id, season)`` with ``i`` the corrected key and the recorded
    ``y3_hhid`` beside it.  Re-reads the sources; nothing is cached."""
    from lsms_library.country import Country

    country = Country('Tanzania', preload_panel_ids=False)
    source = next(s for s in SOURCES if s.round == 3)
    wave = country[source.wave]
    pieces = []
    for member, season in ((source.sec2a, LONG), (source.sec3a, LONG),
                           (source.sec2b, SHORT), (source.sec3b, SHORT)):
        raw = _read(wave, member, (source.household_key, source.plot_key))
        raw = raw[raw[source.household_key].isin(list(Y3_HHID_CORRECTIONS))]
        raw = raw[[not _missing(p) for p in raw[source.plot_key]]]
        pieces.append(pd.DataFrame({
            't': source.wave,
            'i': [derive_corrected_y3_hhid(h) for h in raw[source.household_key]],
            'plot_id': [_plot_text(p) for p in raw[source.plot_key]],
            'season': season,
            'y3_hhid': raw[source.household_key].to_numpy(),
            'member': f'{source.catalog}/{member.name}',
        }))
    return pd.concat(pieces, ignore_index=True).set_index(list(INDEX))
