"""Tanzania NPS Section Q receipts (#2276).

R2 asks for a combined domestic value and separates cash and goods from
abroad. Later forms ask one household question and list individual sources.
Preserve the Q1 gate even when Q2 contains conflicting answers.
"""
from typing import NamedTuple

import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


GATE_ZERO = 'Tanzania::private_transfers::gate-zero'
INDEX = ['t', 'i', 'asked', 'transfer_obs']
_UPD = {2: '2010-11', 3: '2012-13', 4: '2014-15'}
_FILES = {
    '2008-15': ('upd4_hh_q1', 'upd4_hh_q2', 'r_hhid'),
    '2019-20': ('HH_SEC_Q1', 'HH_SEC_Q2', 'sdd_hhid'),
    '2020-21': ('hh_sec_q1', 'hh_sec_q2', 'y5_hhid'),
}


class TanzaniaTransferError(Exception):
    """Do not silently drop a release with inconsistent questions or keys."""


class Question(NamedTuple):
    asked: str
    scope: str
    gate: str | None
    cash: str | None = None
    goods: str | None = None
    combined: str | None = None
    relation: str | None = None
    location: str | None = None


_R2 = (
    Question('any', 'Domestic remittances, cash and goods combined', None, combined='hq_08'),
    Question('cash', 'Remittances and financial assistance from abroad in cash',
             'hq_16', cash='hq_27', relation='hq_19', location='hq_23'),
    Question('in_kind', 'Remittances and financial assistance from abroad in kind',
             'hq_17', goods='hq_30', location='hq_31'),
)
_SCOPE = 'Remittances and financial assistance in cash or in kind'
_JOINT = Question('any', _SCOPE, 'hq_15', cash='hq_27', goods='hq_30',
                  relation='hq_19', location='hq_23')
_MODERN = Question('any', _SCOPE, 'hh_q14', cash='hh_q23', goods='hh_q26',
                   relation='hh_q16', location='hh_q20')


def source_columns(folder):
    """Read the gate and the payment fields without names or other identifiers."""
    hh = _FILES[folder][2]
    if folder == '2008-15':
        keys = [hh, 'round', 'UPHI']
        return (keys + ['hq_08', 'hq_15', 'hq_16', 'hq_17'],
                keys + ['sourceid', 'hq_19', 'hq_23', 'hq_27', 'hq_30', 'hq_31'])
    return [hh, 'hh_q14'], [hh, 'sourceid', 'hh_q14', 'hh_q16', 'hh_q20', 'hh_q23', 'hh_q26']


def _aligned(q1, q2, folder):
    """Check gate/detail coverage before removing the technical UPD copies."""
    upd = folder == '2008-15'
    gate_cols, detail_cols = source_columns(folder)
    if not set(gate_cols) <= set(q1) or not set(detail_cols) <= set(q2):
        raise TanzaniaTransferError('Tanzania/private_transfers: incomplete Section Q fields')
    gates, details = q1[gate_cols].copy(), q2[detail_cols].copy()
    keys = ['t', 'i', 'UPHI'] if upd else ['t', 'i']
    for frame in (gates, details):
        frame['t'] = frame.pop('round').map(_UPD) if upd else folder
        frame['i'] = frame.pop(_FILES[folder][2]).map(format_id)
        if frame.empty or frame[keys].isna().any().any() or frame.i.isin(['', '.']).any():
            raise TanzaniaTransferError('Tanzania/private_transfers: missing interview key')
    if gates.duplicated(keys).any() or details.duplicated(keys + ['sourceid']).any():
        raise TanzaniaTransferError('Tanzania/private_transfers: duplicate gate or sender key')
    joined = gates.merge(details, on=keys, how='outer', validate='1:m', indicator=True,
                         suffixes=('', '_detail'))
    if not joined.pop('_merge').eq('both').all():
        raise TanzaniaTransferError('Tanzania/private_transfers: unmatched gate or detail')
    if not upd:
        copy = joined.pop('hh_q14_detail')
        same = joined.hh_q14.eq(copy) | (joined.hh_q14.isna() & copy.isna())
        if not same.fillna(False).all():
            raise TanzaniaTransferError('Tanzania/private_transfers: disagreeing copies of hh_q14')
        return joined

    # UPHI points to a later household. Verify that each descendant carries
    # the entire earlier sender roster, including a possible empty list.
    records = ['t', 'i', 'sourceid']
    expected = joined.groupby(['t', 'i']).UPHI.transform('nunique')
    actual = joined.groupby(records, dropna=False).UPHI.transform('size')
    if not actual.eq(expected).all():
        raise TanzaniaTransferError('Tanzania/private_transfers: incomplete UPD sender copies')
    unique = joined.drop(columns='UPHI').drop_duplicates()
    if unique.duplicated(records).any():
        raise TanzaniaTransferError('Tanzania/private_transfers: inconsistent UPD answers')
    r2 = unique.t.eq('2010-11')
    if (unique.loc[r2].duplicated(['t', 'i']).any() or unique.loc[r2, 'hq_15'].notna().any()
            or unique.loc[~r2, ['hq_08', 'hq_16', 'hq_17', 'hq_31']].notna().any().any()):
        raise TanzaniaTransferError('Tanzania/private_transfers: review changed UPD questionnaire')
    return unique


def _number(raw, field, dtype='Int64'):
    if field is None:
        return pd.Series(pd.NA, index=raw.index, dtype=dtype)
    try:
        return pd.to_numeric(raw[field], errors='raise').astype(dtype)
    except (TypeError, ValueError, OverflowError):
        raise TanzaniaTransferError(f'Tanzania/private_transfers: invalid {field}') from None


def _question(raw, folder, q):
    """The 2010–11 domestic and foreign goods totals have no sender key."""
    rows = raw[['t', 'i']].copy()
    rows['asked'] = q.asked
    rows['transfer_obs'] = 'household'
    if q.relation is not None:
        sender = _number(raw, 'sourceid')
        if sender.le(0).any():
            raise TanzaniaTransferError('Tanzania/private_transfers: invalid sender number')
        rows['transfer_obs'] = ('sender-' + sender.astype('string')).fillna('household')
    rows['Repeated'] = False  # no repeated questionnaire lines after UPD verification
    rows['Scope'] = q.scope
    rows['Question'] = f'{_FILES[folder][0]}.{q.gate or q.combined}'
    rows['AmountPeriod'] = '12 months'
    gate = _number(raw, q.gate)
    if not gate.dropna().isin([1, 2]).all():
        raise TanzaniaTransferError('Tanzania/private_transfers: invalid receipt gate')
    rows['Received'] = gate.eq(1)
    rows['Cash'] = _number(raw, q.cash, 'Float64')
    rows['InKind'] = _number(raw, q.goods, 'Float64')
    rows['Combined'] = _number(raw, q.combined, 'Float64')
    if rows[['Cash', 'InKind', 'Combined']].lt(0).any().any():
        raise TanzaniaTransferError('Tanzania/private_transfers: negative receipt')
    relation = _number(raw, q.relation)
    if not relation.dropna().between(1, 10 if folder == '2008-15' else 12).all():
        raise TanzaniaTransferError('Tanzania/private_transfers: unknown sender relationship')
    rows['SenderRelationCode'] = relation
    rows['InstitutionalSender'] = relation.eq(12)
    location = _number(raw, q.location)
    rows['OriginCode'] = location
    rows['OriginAmbiguous'] = False
    if q.combined:
        rows['Origin'] = 'domestic'
    elif q.asked != 'any':
        rows['Origin'] = 'abroad'  # stated by each question, even if the code is blank
        if q.asked == 'cash':
            rows['OriginAmbiguous'] = location.eq(11).fillna(False)
            valid = location.between(61, 71) | location.eq(11)
        else:
            valid = location.between(1, 11)
        if (~valid).any():
            raise TanzaniaTransferError('Tanzania/private_transfers: unknown R2 foreign code')
    else:
        domestic = location.between(1, 26) | location.between(51, 55)
        abroad = location.between(61, 71)
        if (~(domestic | abroad)).any():
            raise TanzaniaTransferError('Tanzania/private_transfers: unknown sender location')
        rows['Origin'] = pd.Series(pd.NA, index=rows.index, dtype='string')
        rows.loc[domestic, 'Origin'] = 'domestic'
        rows.loc[abroad, 'Origin'] = 'abroad'
    return rows


def transfer_responses(rows):
    """Derive zero only on the components covered by a plain No."""
    out = rows.copy()
    yes = rows.Received.eq(True)
    no = rows.Received.eq(False)
    recorded = rows[['Cash', 'InKind', 'Combined']].notna().any(axis=1)
    # A numbered source or reported sender detail is evidence even if
    # neither payment field was filled. Do not give those lines zeros.
    detail = (rows.transfer_obs.ne('household') | rows.OriginCode.notna()
              | rows.SenderRelationCode.notna())
    plain_no = no & ~recorded & ~detail
    cash = rows.asked.ne('in_kind')
    goods = rows.asked.ne('cash')
    zero = (~cash | rows.Cash.eq(0)) & (~goods | rows.InKind.eq(0))
    response = pd.Series('blank', index=rows.index, dtype='string')
    response.loc[yes] = 'gate-yes-blank'
    response.loc[recorded] = 'reported'
    response.loc[(yes & zero) | (no & (recorded | detail))] = 'contradicts-gate'
    response.loc[plain_no] = 'gate-no'
    out['Response'] = response
    out.loc[plain_no & cash, 'Cash'] = 0.0
    out.loc[plain_no & goods, 'InKind'] = 0.0
    out['Derivation'] = pd.Series(pd.NA, index=rows.index, dtype='string')
    out.loc[plain_no, 'Derivation'] = GATE_ZERO
    out = out.set_index(INDEX)
    if not out.index.is_unique:
        raise TanzaniaTransferError('Tanzania/private_transfers: duplicate question key')
    return out


def _answers(q1, q2, folder, wave=None):
    joined = _aligned(q1, q2, folder)
    if wave is not None:
        joined = joined.loc[joined.t.eq(wave)]
    for t, raw in joined.groupby('t', sort=False):
        questions = _R2 if t == '2010-11' else [_JOINT if folder == '2008-15' else _MODERN]
        for q in questions:
            yield raw, q, transfer_responses(_question(raw, folder, q))


def private_transfers(q1, q2, folder):
    """Serve every gate and direct question once per released observation."""
    return pd.concat([table for _, _, table in _answers(q1, q2, folder)], verify_integrity=True)


def inputs_gate_zero(wave=None):
    """Read the original fields behind each zero, retaining their source names."""
    frames = []
    for folder, (first, second, _) in _FILES.items():
        waves = _UPD.values() if folder == '2008-15' else [folder]
        if wave is not None and wave not in waves:
            continue
        base = countries_root() / 'Tanzania' / folder / 'Data'
        cols1, cols2 = source_columns(folder)
        q1 = get_dataframe(base / f'{first}.dta', columns=cols1,
                           convert_categoricals=False, missing_codes=False)
        q2 = get_dataframe(base / f'{second}.dta', columns=cols2,
                           convert_categoricals=False, missing_codes=False)
        for raw, q, table in _answers(q1, q2, folder, wave):
            if q.gate is None:
                continue
            fields = [field for field in [q.gate, q.cash, q.goods, q.location] if field]
            if q.relation:
                fields.extend(['sourceid', q.relation])
            inputs = raw[fields].set_axis(table.index)
            frames.append(inputs.loc[table.Response.eq('gate-no')])
    if not frames:
        return pd.DataFrame(index=pd.MultiIndex.from_tuples([], names=INDEX))
    return pd.concat(frames, verify_integrity=True)
