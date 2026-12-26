"""Uganda's joint remittances and assistance questions (#2276, #2181).

Each answer concerns one origin over the past 12 months. Local and foreign
receipts have separate gates. Each gate covers both cash and goods. The
2018-19 release contains neither of the amount columns printed on the form.
"""
from typing import NamedTuple

import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


class Source(NamedTuple):
    file: str
    household: str
    origin: str
    gate: str
    cash: str | None
    goods: str | None


SOURCES = {
    '2005-06': Source('GSEC10', 'HHID', 'h10q2', 'h10q3', 'h10q4', 'h10q5'),
    '2009-10': Source('GSEC11', 'HHID', 'h11aq03', 'h11aq04', 'h11aq05', 'h11aq06'),
    '2010-11': Source('GSEC11', 'HHID', 'h11q2', 'h11q4', 'h11q5', 'h11q6'),
    '2011-12': Source('GSEC11', 'HHID', 'h11q2', 'h11q4', 'h11q5', 'h11q6'),
    '2013-14': Source('GSEC11B', 'HHID', 'h11q2', 'h11q4', 'h11q5', 'h11q6'),
    '2015-16': Source('gsec11_2', 'hhid', 's11q3', 's11q4', 's11q5', 's11q6'),
    '2018-19': Source('GSEC7_2', 'hhid', 'IncomeSource', 's11q04', None, None),
    '2019-20': Source('HH/gsec7_2', 'hhid', 'IncomeSource', 's11q04', 's11q05', 's11q06'),
}
GATE_ZERO = 'Uganda::private_transfers::gate-zero'
INDEX = ['t', 'i', 'asked', 'transfer_obs']


def _amount(records, column):
    if column is None:
        return pd.Series(pd.NA, index=records.index, dtype='Float64')
    return pd.to_numeric(records[column], errors='raise').astype('Float64')


def _answers(raw, wave):
    source = SOURCES[wave]
    if wave == '2018-19' and {'s11q05', 's11q06', 's11q5', 's11q6'}.intersection(raw.columns):
        # A corrected release would require a new binding before a No
        # could be interpreted as having no amounts.
        raise ValueError('Uganda 2018-19: review newly released transfer amount fields')
    local, abroad = (32, 33) if wave == '2005-06' else (42, 43)
    origins = {local: 'local', abroad: 'abroad'}
    codes = pd.to_numeric(raw[source.origin], errors='raise')
    selected = codes.isin(origins)
    records = raw.loc[selected].reset_index(drop=True)
    if records.empty:
        raise ValueError(f'Uganda {wave}: no remittances and assistance records')
    ids = records[source.household].map(format_id)
    if ids.isna().any():
        raise ValueError(f'Uganda {wave}: transfer without a household')
    names = codes.loc[selected].reset_index(drop=True).map(origins)
    # 2010-11 repeats two rows exactly. Both copies remain observable.
    count = records.groupby([ids, names], sort=False).cumcount() + 1
    suffix = ('-' + count.astype('string')).where(count.gt(1), '')
    rows = pd.DataFrame({'t': wave, 'i': ids, 'asked': 'any', 'transfer_obs': names + suffix})
    rows['Origin'] = names.replace('local', 'domestic')
    rows['Repeated'] = records.duplicated(keep=False)
    rows['Question'] = f'{source.file.split("/")[-1]}.{source.gate}'
    rows['Scope'] = 'Remittances and assistance'
    rows['AmountPeriod'] = '12 months'
    gate = pd.to_numeric(records[source.gate], errors='raise')
    if (gate.notna() & ~gate.isin([1, 2])).any():
        raise ValueError(f'Uganda {wave}: unknown transfer gate')
    rows['Received'] = gate.map({1: True, 2: False}).astype('boolean')
    rows['Cash'] = _amount(records, source.cash)
    rows['InKind'] = _amount(records, source.goods)
    return records, rows


def transfer_responses(rows, wave):
    """Keep every recorded component. Only an unqualified No supplies zeros."""
    out = rows.copy()
    yes = rows.Received.eq(True)
    no = rows.Received.eq(False)
    recorded = rows.Cash.notna() | rows.InKind.notna()
    zero = rows.Cash.eq(0) & rows.InKind.eq(0)
    response = pd.Series('blank', index=rows.index, dtype='string')
    response.loc[yes] = 'not-released' if SOURCES[wave].cash is None else 'gate-yes-blank'
    response.loc[recorded] = 'reported'
    # Even a recorded pair of zeros after No is a routing discrepancy.
    response.loc[(no & recorded) | (yes & zero)] = 'contradicts-gate'
    plain_no = no & ~recorded
    response.loc[plain_no] = 'gate-no'
    out['Response'] = response
    out.loc[plain_no, ['Cash', 'InKind']] = 0.0
    out['Derivation'] = pd.Series(pd.NA, index=rows.index, dtype='string')
    out.loc[plain_no, 'Derivation'] = GATE_ZERO
    return out.set_index(INDEX, verify_integrity=True)


def private_transfers_for_wave(raw, wave):
    """One line per original household and origin answer, including repeats."""
    _, rows = _answers(raw, wave)
    return transfer_responses(rows, wave)


def inputs_gate_zero(wave=None):
    """Original source fields for each plain No, at the same observation grain."""
    frames = []
    for t in ([wave] if wave is not None else SOURCES):
        path = countries_root() / 'Uganda' / t / 'Data' / f'{SOURCES[t].file}.dta'
        raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        records, rows = _answers(raw, t)
        served = transfer_responses(rows, t)
        records.index = served.index
        source = SOURCES[t]
        fields = [source.origin, source.gate, source.cash, source.goods]
        frames.append(records.loc[served.Derivation.eq(GATE_ZERO),
                                  [name for name in fields if name is not None]])
    return pd.concat(frames, verify_integrity=True)
