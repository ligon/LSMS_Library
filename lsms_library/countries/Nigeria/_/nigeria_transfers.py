"""Recipient and household gifts in five Nigerian interviews (GH #2276).

Cash and InKind contain local currency only. A second statement of the
same gift can be in a foreign currency. See CONTENTS.org for the W1 file
labels, the early broad screen and the W5 same-town exclusions.
"""
from typing import NamedTuple

import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe


INDEX = ['t', 'i', 'asked', 'transfer_obs']
GATE_ZERO = 'Nigeria::private_transfers::gate-zero'
_VISITS = {
    '2010-11': '2011Q1', '2012-13': '2013Q1', '2015-16': '2016Q1',
    '2018-19': '2019Q1', '2023-24': '2023Q3',
}
_CHANNEL = {
    1: 'Relatives', 2: 'Friends', 3: 'Colleagues', 4: 'Neighbours',
    5: 'Association or religious organization', 6: 'Western Union',
    7: 'MoneyGram', 8: 'Bank or wire transfer', 9: 'Mobile money',
    10: 'Other', 11: 'Courier services',
}
_EARLY_CHANNEL = {k: _CHANNEL[k] for k in range(1, 6)} | {6: 'Other'}
_FOREIGN = {1: 'USD', 2: 'EUR', 3: 'GBP'}


class NigeriaTransferError(Exception):
    """A missing field, unknown code or damaged key must fail the build."""


class Question(NamedTuple):
    asked: str
    origin: str
    gate: str
    amount: str
    currency: str | None = None
    foreign: str | None = None
    channel: str | None = None
    check: str | None = None


# In W1 and W2 the local and foreign statements occupy separate fields.
# W3 and W4 instead ask the currency of a single amount from abroad.
_QUESTIONS = {
    '2011Q1': (
        Question('cash', 'abroad', 's6q2', 's6q3', 's6q5', 's6q4'),
        Question('in_kind', 'abroad', 's6q6', 's6q8', 's6q10', 's6q9', 's6q11'),
    ),
    '2013Q1': (
        Question('cash', 'abroad', 's6q2', 's6q3', 's6q4b', 's6q4a'),
        Question('in_kind', 'abroad', 's6q5', 's6q7', 's6q8b', 's6q8a', 's6q9'),
    ),
    '2016Q1': (
        Question('cash', 'abroad', 's6q2', 's6q4a', 's6q4b'),
        Question('in_kind', 'abroad', 's6q5', 's6q8a', 's6q8b', channel='s6q9'),
    ),
    '2019Q1': (
        Question('cash', 'abroad', 's6q2', 's6q4a', 's6q4b',
                 channel='s6q4c__', check='s6q1__1'),
        Question('in_kind', 'abroad', 's6q5', 's6q8a', 's6q8b',
                 channel='s6q9__', check='s6q1__2'),
        Question('cash', 'domestic', 's6q11', 's6q12', channel='s6q13', check='s6q1__3'),
        Question('in_kind', 'domestic', 's6q15', 's6q17', check='s6q1__4'),
    ),
    '2023Q3': (
        Question('cash', 'abroad', 's1eq1__1', 's1eq3'),
        Question('in_kind', 'abroad', 's1eq1__2', 's1eq6'),
        Question('cash', 'domestic', 's1eq1__3', 's1eq8'),
        Question('in_kind', 'domestic', 's1eq1__4', 's1eq10'),
    ),
}
_TOWN = {105: Question('cash', 'domestic', 's13q1', 's13q2'),
         106: Question('in_kind', 'domestic', 's13q1', 's13q2')}
_FILES = {'2011Q1': 'sect6_harvestw1', '2013Q1': 'sect6_harvestw2',
          '2016Q1': 'sect6_harvestw3', '2019Q1': 'sect6_harvestw4',
          '2023Q3': 'sect1e_plantingw5'}


def _number(raw, name, domain=None):
    if name is None:
        return pd.Series(pd.NA, index=raw.index, dtype='Float64')
    try:
        value = pd.to_numeric(raw[name], errors='raise').astype('Float64')
    except (KeyError, ValueError, TypeError):
        raise NigeriaTransferError(f'Missing or invalid Nigeria transfer field {name}') from None
    if value.lt(0).any() or (domain is not None and not value.dropna().isin(domain).all()):
        raise NigeriaTransferError(f'Unexpected Nigeria transfer value in {name}')
    return value


def _gate(raw, field):
    return _number(raw, field, [1, 2]).eq(1)


def _channels(raw, q, file):
    """One string of codes and one parallel string of labels per answer."""
    blank = pd.Series(pd.NA, index=raw.index, dtype='string')
    if q.channel is None:
        return blank, blank, blank
    name = f'{file}.{q.channel}'
    if not q.channel.endswith('__'):
        labels = _CHANNEL if q.channel == 's6q13' else _EARLY_CHANNEL
        code = _number(raw, q.channel, labels).astype('Int64')
        return name, code.astype('string'), code.map(labels).astype('string')
    # W4 allows several transmission routes per gift. Keep every
    # selection on the one payment, in numeric order.
    choices = list(_CHANNEL) if q.asked == 'cash' else [1, 2, 3, 4, 5, 10, 11]
    flags = {k: _number(raw, q.channel + str(k), [0, 1]) for k in choices}
    codes, labels = blank.copy(), blank.copy()
    for code, flag in flags.items():
        selected = flag.eq(1).fillna(False)
        codes.loc[selected] = (codes.loc[selected].fillna('') + ',' + str(code)).str.lstrip(',')
        labels.loc[selected] = (labels.loc[selected].fillna('') + ' | ' + _CHANNEL[code]).str.lstrip(' |')
    return name + '*', codes, labels


def _amounts(raw, t, q):
    amount = _number(raw, q.amount)
    codes = [1, 2, 3, 4, 96] if t == '2019Q1' else [1, 2, 3, 4, 5]
    if q.foreign:
        codes = [1, 2, 3, 4]
    code = _number(raw, q.currency, codes).astype('Int64')
    foreign = _number(raw, q.foreign)
    if q.currency and not q.foreign:
        if (amount.notna() & code.isna()).any():
            raise NigeriaTransferError('Transfer amount with no currency in a single-amount field')
        local = code.eq(5 if t == '2016Q1' else 4)
        foreign, amount = amount.where(~local), amount.where(local)
    return amount, foreign, code


def _answer(raw, t, q, town=None):
    file = _FILES[t] if town is None else 'sect11_plantingw5'
    rows = raw[['t', 'i']].copy()
    rows['asked'] = q.asked
    rows['Origin'] = q.origin
    rows['AmountPeriod'] = '12 months'
    rows['Repeated'] = False
    rows['Question'] = f'{file}.{q.gate}'
    if town is None:
        rows['Recipient'] = raw.indiv.map(format_id).astype('string')
        if rows.Recipient.isna().any():
            raise NigeriaTransferError('A recipient question lacks a member ID')
        rows['transfer_obs'] = 'person-' + rows.Recipient + '-' + q.origin
        rows['Scope'] = ('Gifts from abroad' if t in ('2011Q1', '2013Q1', '2016Q1')
                         else 'Assistance from non-household members')
    else:
        rows['Recipient'] = pd.Series(pd.NA, index=raw.index, dtype='string')
        rows['transfer_obs'] = 'same-town'
        rows['Scope'] = 'Same-town gifts outside section 1E'
        rows['Question'] += f'[{town}]'
    rows['Received'] = _gate(raw, q.gate)
    if q.check:
        check = _number(raw, q.check, [0, 1]).eq(1)
        if not check.equals(rows.Received):
            raise NigeriaTransferError('Section 6 checkbox and repeated question disagree')
    rows['OverallQuestion'] = pd.Series(pd.NA, index=raw.index, dtype='string')
    rows['OverallReceived'] = pd.Series(pd.NA, index=raw.index, dtype='boolean')
    rows['_other'] = rows.OverallReceived.copy()
    rows['Routing'] = pd.Series('answered', index=raw.index, dtype='string')
    blank = rows.Received.isna()
    rows.loc[blank, 'Routing'] = 'unanswered'
    if t in ('2011Q1', '2013Q1', '2016Q1'):
        rows['OverallQuestion'] = f'{file}.s6q1'
        rows['OverallReceived'] = _gate(raw, 's6q1')
        sibling = _QUESTIONS[t][1 if q.asked == 'cash' else 0]
        rows['_other'] = _gate(raw, sibling.gate)
        rows.loc[blank & rows.OverallReceived.isna(), 'Routing'] = 'overall-blank'
        rows.loc[blank & rows.OverallReceived.eq(False), 'Routing'] = 'skipped-after-no'
    elif t == '2023Q3' and town is None:
        all_blank = raw[[question.gate for question in _QUESTIONS[t]]].isna().all(axis=1)
        rows.loc[all_blank, 'Routing'] = 'four-blank'
    local, rows['ForeignAmount'], rows['AmountCurrencyCode'] = _amounts(raw, t, q)
    rows['ForeignCurrency'] = rows.AmountCurrencyCode.map(_FOREIGN).astype('string')
    rows['Cash'] = local if q.asked == 'cash' else _number(raw, None)
    rows['InKind'] = local if q.asked == 'in_kind' else _number(raw, None)
    rows['ChannelQuestion'], rows['ChannelCodes'], rows['Channels'] = _channels(raw, q, file)
    return rows


def transfer_responses(rows):
    """Preserve the reported values. Supply only a plain No's own zero."""
    out = rows.copy()
    other = out.pop('_other')
    yes = rows.Received.eq(True).fillna(False)
    no = rows.Received.eq(False).fillna(False)
    overall_no = rows.OverallReceived.eq(False).fillna(False)
    both_no = no & other.eq(False).fillna(False)
    conflict = both_no & rows.OverallReceived.eq(True).fillna(False)
    conflict |= overall_no & (yes | other.eq(True).fillna(False))
    amounts = rows[['Cash', 'InKind', 'ForeignAmount']]
    recorded = amounts.notna().any(axis=1)
    detail = recorded | rows.AmountCurrencyCode.notna() | rows.ChannelCodes.notna()
    conflict |= (no | overall_no) & detail
    conflict |= yes & recorded & ~amounts.gt(0).any(axis=1)
    plain_no = (no | overall_no) & ~conflict
    response = pd.Series('blank', index=out.index, dtype='string')
    response.loc[yes] = 'gate-yes-blank'
    response.loc[recorded] = 'reported'
    response.loc[conflict] = 'contradicts-gate'
    response.loc[plain_no] = 'gate-no'
    out['Response'] = response
    out.loc[plain_no & rows.asked.eq('cash'), 'Cash'] = 0.0
    out.loc[plain_no & rows.asked.eq('in_kind'), 'InKind'] = 0.0
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[plain_no, 'Derivation'] = GATE_ZERO
    return out.set_index(INDEX)


def _answers(df):
    raw = df.reset_index()
    if raw.empty or raw.t.nunique(dropna=False) != 1 or raw.i.isna().any():
        raise NigeriaTransferError('Invalid transfer visit or household ID')
    t = raw.t.iloc[0]
    if t not in _QUESTIONS or 'indiv' not in raw:
        raise NigeriaTransferError('Unknown transfer section')
    if t == '2023Q3':
        if 'Sec13__id' not in raw or (raw.indiv.isna() == raw.Sec13__id.isna()).any():
            raise NigeriaTransferError('Expected separate member and income records')
        for code, q in _TOWN.items():
            town = raw.loc[raw.Sec13__id.eq(code)]
            if town.empty:
                raise NigeriaTransferError('Missing same-town transfer question')
            yield town, transfer_responses(_answer(town, t, q, code))
        raw = raw.loc[raw.indiv.notna()]
    if raw.empty:
        raise NigeriaTransferError('No transfer recipients')
    for q in _QUESTIONS[t]:
        yield raw, transfer_responses(_answer(raw, t, q))


def private_transfers(df):
    """Wave hook. One row per original question on a person or household."""
    result = pd.concat([served for _, served in _answers(df)])
    if not result.index.is_unique:
        raise NigeriaTransferError('Repeated recipient or same-town transfer question')
    return result


def inputs_gate_zero(wave):
    """Original answers under the released names for each derived zero."""
    from lsms_library import Country

    t = _VISITS.get(wave, wave)
    if t not in _QUESTIONS:
        return pd.DataFrame(index=pd.MultiIndex.from_tuples([], names=INDEX))
    visit = Country('Nigeria', preload_panel_ids=False)[t]
    spec = visit.resources['private_transfers']
    files = []
    for entry in spec['file']:
        name, = entry
        fields = list(spec['myvars'].values())
        if t == '2023Q3':
            town = ['Sec13__id', 's13q1', 's13q2']
            fields = town if 'sect11_' in name else [x for x in fields if x not in town]
        native = get_dataframe(visit.file_path / 'Data' / name, columns=['hhid', *fields],
                               missing_codes=False, convert_categoricals=False)
        files.append(native.assign(t=t, i=native.hhid.map(format_id)).set_index(['t', 'i'])[fields])
    frames = []
    for raw, served in _answers(pd.concat(files)):
        inputs = raw.drop(columns=['i', 't']).set_axis(served.index)
        frames.append(inputs.loc[served.Response.eq('gate-no')])
    return pd.concat(frames, verify_integrity=True)
