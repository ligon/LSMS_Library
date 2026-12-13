"""Build people_last7days for Malawi 2024-25 (IHS6 + retained IHPS): Module E.

IHS6 (Cross_Sectional, ``case_id`` with the ``cs-24-`` prefix, pid ``PID``)
and the retained IHPS 2024 visits (Panel, ``y5_hhid``, pid ``id_code``; the
Panel's ``PID`` is the longitudinal person id, not the roster key) are one
wave.  IHS6 owns the 815 shared refreshment interviews, so their IHPS Panel
copies are omitted in full.  Each record must belong to its own cover.

Served under GH #1275, ruling R25 a (2026-12-11): the three existing 7-day
hours totals and the eligibility flag, nothing more.
  farm_hrs = hh_e07a + hh_e07b + hh_e07c, SB_hrs = hh_e08 + hh_e09,
  wage_hrs = hh_e11 + hh_e10 (wage + ganyu), each summing the answered
  activities only and blank where none is answered; the ``*_work`` flags are
  read from those hours (``> 0`` True, ``0`` False, blank NA), and
  ``wage_work`` is wage OR ganyu.  This is the stock IHS4/IHS5 block, unchanged.
  ``working_age`` is roster ``hh_b05a >= 5``, and NA where the age is unknown
  (the older waves' block reads an unknown age as False; this wave does not).
  ``wage_industry`` is NA: the 12-month industry code E20b has no release
  dictionary for either v01 file, and no older coding is substituted.
No age column is added (an optional age flipped the older-wave schema between
cold and warm reads; see the ruling).  The stock finalizer omits a line with no
answer at all and an unknown age.
"""
from pathlib import Path
import sys

import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet

sys.path.append(str(Path(__file__).resolve().parents[2] / '_'))
from malawi import (CS_24, _crop_2024_covers, _crop_2024_ids,
                    _crop_2024_require_columns, _crop_2024_select,
                    _people_last7days_block, assemble_people_last7days)


WAVE = '2024-25'
XS_COVER = '../Data/Cross_Sectional/hh_mod_a_filt.dta'
PN_COVER = '../Data/Panel/hh_mod_a_filt_24.dta'
_MODULES = (
    ('../Data/Cross_Sectional/hh_mod_e.dta', '../Data/Cross_Sectional/hh_mod_b.dta', 'case_id', 'PID'),
    ('../Data/Panel/hh_mod_e_24.dta', '../Data/Panel/hh_mod_b_24.dta', 'y5_hhid', 'id_code'),
)
# hh_e20b is deliberately not read: wage_industry stays NA for this wave.
_E_FIELDS = ('hh_e07a', 'hh_e07b', 'hh_e07c', 'hh_e08', 'hh_e09', 'hh_e10', 'hh_e11')


def _read(relative):
    path = (Path(__file__).resolve().parent / relative).resolve()
    return get_dataframe(str(path), convert_categoricals=False)


def _owned(relative, id_field, pid, fields, owner):
    raw = _read(relative)
    columns = [id_field, pid, *fields]
    _crop_2024_require_columns(raw, columns, relative)
    cover, omit, prefix = owner
    frame = _crop_2024_select(raw.loc[:, columns], id_field, cover, omit=omit, prefix=prefix,
                              table='people_last7days')
    person = _crop_2024_ids(frame, pid)
    if person.isna().any() or frame.assign(_pid=person).duplicated(['hhid', '_pid']).any():
        raise ValueError(f'Malawi {WAVE} people_last7days: blank or repeated person key in {relative}')
    return frame.assign(_pid=person)


def _half(e_relative, b_relative, id_field, pid, owner):
    labor = _owned(e_relative, id_field, pid, _E_FIELDS, owner)
    roster = _owned(b_relative, id_field, pid, ('hh_b05a',), owner)
    block = _people_last7days_block(
        labor, t=WAVE, hhid=id_field, pid=pid, layout='modern', i_prefix=owner[2] or None,
        roster=roster, roster_hhid=id_field, roster_pid=pid)
    # The stock block reads an unknown age as False; keep it unknown.
    age = labor[['hhid', '_pid']].merge(roster[['hhid', '_pid', 'hh_b05a']], how='left',
                                        on=['hhid', '_pid'], validate='one_to_one')['hh_b05a']
    if not (block['i'].tolist() == labor['hhid'].tolist()
            and block['pid'].tolist() == labor['_pid'].tolist()):
        raise ValueError(f'Malawi {WAVE} people_last7days: person keys moved in {e_relative}')
    unknown = pd.to_numeric(age, errors='coerce').isna().to_numpy()
    block['working_age'] = block['working_age'].astype('boolean').mask(unknown)
    return block


def build_people_last7days():
    xs_ids, pn_ids, refresh = _crop_2024_covers(_read(XS_COVER), _read(PN_COVER),
                                                  table='people_last7days')
    owners = ((xs_ids, (), CS_24), (pn_ids, refresh, ''))
    pieces = [_half(*module, owner) for module, owner in zip(_MODULES, owners)]
    df = assemble_people_last7days(WAVE, pieces)
    if df.empty or not df.index.is_unique:
        raise ValueError(f'Malawi {WAVE} people_last7days has empty or non-unique (t, i, pid)')
    return df


if __name__ == '__main__':
    to_parquet(build_people_last7days(), 'people_last7days.parquet')
