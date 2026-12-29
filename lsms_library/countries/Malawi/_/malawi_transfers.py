"""Incoming gifts and remittances from nonresident children (GH #2276)."""

from pathlib import Path

import pandas as pd

from lsms_library._formatting_leaf import load_callable
from lsms_library.local_tools import format_id

_DROP_REFRESH = load_callable(Path(__file__).with_name('malawi.py'), 'drop_ihps24_refreshed')
_INDEX = ['t', 'i', 'asked', 'transfer_obs']
_ZERO = 'Malawi::private_transfers::gate-zero'
_SUM = 'Malawi::private_transfers::gift-parts'
_PERIOD = 'Malawi::private_transfers::child-cash'
_KINDS = {101: 'cash', 102: 'food', 103: 'nonfood'}
_TOTALS = {101: 'Cash', 102: 'Food', 103: 'NonFood'}
_FREQUENCY = {1: 'Twice or more per month', 2: 'Month', 3: 'Quarter', 4: 'Half Year',
              5: 'Year', 6: 'Sporadic', 7: 'Other'}
_CASH_2024 = {1: 'Year', 2: 'Half Year', 3: 'Three times per year', 4: 'Quarter',
              5: 'Every two months', 6: 'Month', 7: 'Sporadic', 8: 'Other'}


class MalawiTransferError(Exception):
    """A missing section must not become a successful partial wave."""


def _question(rows, wave, field):
    """Identify the file as well as the question in the two-sample rounds."""
    if wave == '2004-05':
        return 'sec_x.x01'
    name = 'hh_mod_' + field[0]
    suffix = '.hh_' + field
    if wave == '2010-11':
        return 'Full_Sample/Household/' + name + suffix
    if wave == '2013-14':
        return name.upper() + '_13' + suffix
    xs = 'Cross_Sectional/' + (name.upper() if wave == '2019-20' else name)
    panel = 'Panel/' + name + '_' + wave[2:4]
    return rows.SampleComponent.map({'IHS': xs, 'IHPS': panel}) + suffix


def _base(x, wave, field, scope, asked, obs):
    rows = x[['t', 'i']].copy()
    rows['asked'] = asked
    rows['transfer_obs'] = obs
    rows['SampleComponent'] = 'IHPS' if wave == '2013-14' else 'IHS'
    if wave >= '2016-17':
        rows.loc[~rows.i.str.startswith('cs-'), 'SampleComponent'] = 'IHPS'
    for source, name in [('visit', 'Visit'), ('qx_type', 'QuestionnaireType'),
                         ('interview_status', 'InterviewStatusCode')]:
        if source in x:
            rows[name] = x[source].astype('Int64')
    rows['Question'] = _question(rows, wave, field)
    rows['Scope'] = scope
    rows['Received'] = x[field].map({1: True, 2: False}).astype('boolean')
    rows['Routing'] = 'answered'
    rows.loc[x[field].isna(), 'Routing'] = 'unanswered'
    rows.loc[x[field].notna() & rows.Received.isna(), 'Routing'] = 'unrecognized'
    rows['AmountPeriod'] = '12 months'
    rows['Repeated'] = False
    rows['PartialAmount'] = False
    rows['Derivation'] = pd.Series(pd.NA, index=x.index, dtype='string')
    return rows


def _respond(rows, recorded, zero, *, other_evidence=False):
    yes = rows.Received.fillna(False)
    no = ~rows.Received.fillna(True)
    conflict = (no & (recorded | other_evidence)) | (yes & zero)
    derive = no & ~conflict
    response = pd.Series('blank', index=rows.index, dtype='string')
    response.loc[yes] = 'gate-yes-blank'
    # A recorded amount survives a blank or unrecognised screen (O, 2010).
    # Routing preserves the screen and an explicit No takes precedence below.
    response.loc[recorded] = 'reported'
    response.loc[conflict] = 'contradicts-gate'
    response.loc[derive] = 'gate-no'
    rows['Response'] = response
    rows.loc[derive, 'Derivation'] = _ZERO
    return derive


def _joint(x, wave):
    """IHS2 asks one Yes/No for three forms of receipt."""
    rows = _base(x, wave, 'x01', 'Gifts from friends and relatives outside the household',
                 'any', 'household')
    amounts = x[['x02', 'x03', 'x04']]
    goods = amounts[['x03', 'x04']]
    partial = goods.notna().sum(axis=1).eq(1)
    rows['PartialAmount'] = partial
    rows.loc[goods.notna().any(axis=1), 'Derivation'] = _SUM
    all_zero = amounts.notna().all(axis=1) & amounts.eq(0).all(axis=1)
    derive = _respond(rows, amounts.notna().any(axis=1), all_zero)
    rows['Cash'] = x.x02.mask(derive, 0)
    rows['Food'] = x.x03.mask(derive, 0)
    rows['NonFood'] = x.x04.mask(derive, 0)
    rows['InKind'] = goods.sum(axis=1, min_count=1).mask(derive, 0)
    return rows


def _recipient_keys(wave):
    """Use the same two source IDs as the roster, before the household ID walk."""
    from lsms_library import Country
    from lsms_library.local_tools import df_data_grabber

    w = Country('Malawi', preload_panel_ids=False)[wave]
    spec = w.resources['household_roster']
    files = w.column_mapping('household_roster', spec.get('module_b', spec))
    files.pop('df_edit')
    declared = {w.resources['private_transfers'][k]['file']
                for k in ['roster_ihs', 'roster_ihps']}
    if set(files) != declared:
        raise MalawiTransferError('Beneficiary lookup differs from the declared roster files')
    parts = [df_data_grabber(w.file_path / 'Data' / name, mapping['idxvars'],
                             convert_categoricals=False) for name, mapping in files.items()]
    return pd.concat(parts).index


def _gifts(x, wave, *, recipients):
    """P03 splits the gifts over three places. P02 is skipped on these items."""
    code = x.p0a.astype('Int64')
    rows = _base(x, wave, 'p01', 'Gifts from individuals excluding child remittances',
                 code.map(_KINDS), code.astype('string'))
    if recipients and 'p01_1' in x:
        recipient = x.p01_1.map(format_id).astype('string')
        keys = pd.MultiIndex.from_arrays([x.i, recipient])
        mismatch = recipient.notna()
        if mismatch.any():
            mismatch &= ~keys.isin(_recipient_keys(wave))
        rows['Recipient'] = recipient.mask(mismatch)
        rows['RecipientUnmatched'] = mismatch
    parts = x[['p03a', 'p03b', 'p03c']].astype('Float64')
    rows[['AmountRural', 'AmountUrban', 'AmountAbroad']] = parts
    total = parts.sum(axis=1, min_count=1)
    complete = parts.notna().all(axis=1)
    split = pd.Series(pd.NA, index=x.index, dtype='string')
    split.loc[rows.Received.eq(True) & total.isna()] = 'absent'
    split.loc[total.notna() & ~complete] = 'partial'
    split.loc[complete] = 'no-total'
    split.loc[complete & x.p02.notna()] = 'agrees'
    split.loc[complete & x.p02.notna() & x.p02.ne(total)] = 'differs'
    rows['SplitStatus'] = split
    rows['PartialAmount'] = total.notna() & ~complete
    rows.loc[total.notna(), 'Derivation'] = _SUM
    derive = _respond(rows, total.notna(), complete & total.eq(0), other_evidence=x.p02.notna())
    for item, field in _TOTALS.items():
        rows[field] = total.mask(derive, 0).where(code.eq(item))
    return rows


def _child_cash(rows, x, wave):
    """O13 and O14 can coexist. Never add the amount sent outside banks."""
    monthly, annual = x.o13, x.o14
    cash = annual.fillna(monthly)
    rows['BothPeriods'] = monthly.notna() & annual.notna()
    rows.loc[annual.isna() & monthly.notna(), 'AmountPeriod'] = 'Month'
    rows.loc[cash.notna(), 'Derivation'] = _PERIOD
    other = pd.Series(False, index=x.index)
    if 'o14_4a' in x:
        positive = x.o14_4a.gt(0).fillna(False)
        confirmed = x.o14_2.eq(1).fillna(False)
        other = positive | confirmed
        rows['NonbankConflict'] = positive & ~confirmed
    derive = _respond(rows, cash.notna(), cash.eq(0), other_evidence=other)
    rows['Cash'] = cash.mask(derive, 0)
    rows.loc[rows.Cash.isna(), 'AmountPeriod'] = pd.NA
    if wave != '2024-25':
        monthly_route = x.o12.isin([1, 2])
        rows['OffPeriodRoute'] = (cash.notna() & ~rows.BothPeriods
                                  & (monthly_route != monthly.notna()))


def _children(x, wave, gate):
    """One household skip, or two separate questions per child."""
    details = x[['o11', 'o12', 'o13', 'o14', 'o15', 'o16', 'o17']].notna().any(axis=1)
    eligible = x[gate].eq(1) | details
    scope = 'Nonresident children aged 15 or older'
    skips = x.loc[~eligible]
    rows = _base(skips, wave, gate, scope, 'any', 'children')
    rows['ChildScreen'] = rows.Received
    rows['Received'] = pd.Series(pd.NA, index=skips.index, dtype='boolean')
    rows['Routing'] = 'skipped-after-no'
    rows['Response'] = 'blank'
    rows['AmountPeriod'] = pd.NA
    yield skips, rows

    children = x.loc[eligible]
    # O0a in 2010/2013 is a respondent. O01_2 is a past roster reference.
    number = pd.Series(pd.NA, dtype='string', index=children.index)
    if 'o0b' in children:
        number = children.o0b.map(format_id).astype('string')
    order = children.groupby('i', sort=False).cumcount().add(1).astype('string')
    obs = ('child-' + number).fillna('child-row-' + order)
    for kind, field, frequency in [('cash', 'o11', 'o12'), ('in_kind', 'o15', 'o16')]:
        rows = _base(children, wave, field, scope, kind, obs)
        rows['ChildScreen'] = children[gate].eq(1)
        rows['ChildScreenConflict'] = ~rows.ChildScreen
        rows['LineFromOrder'] = number.isna()
        rows['FrequencyCode'] = children[frequency].astype('Int64')
        vocab = _CASH_2024 if wave == '2024-25' and kind == 'cash' else _FREQUENCY
        rows['Frequency'] = rows.FrequencyCode.map(vocab).astype('string')
        if wave <= '2013-14':
            rows['OriginCode'] = children.o07b.astype('Int64')
        else:
            rows['OriginCode'] = children.o07a.astype('Int64')
            rows['Origin'] = children.o07a.map({1: 'domestic', 2: 'abroad'})
        if kind == 'cash':
            _child_cash(rows, children, wave)
        else:
            derive = _respond(rows, children.o17.notna(), children.o17.eq(0))
            rows['InKind'] = children.o17.mask(derive, 0)
        yield children, rows


def _answers(data, *, recipients=True):
    if (data.empty or list(data.index.names) != ['t', 'i']
            or data.index.get_level_values('t').nunique() != 1
            or data.index.get_level_values('i').isna().any()):
        raise MalawiTransferError('Expected one household wave for Malawi transfers')
    wave = data.index.get_level_values('t')[0]
    if wave == '2024-25':
        data = _DROP_REFRESH(data)
    x = data.reset_index()
    if wave == '2004-05':
        if not {'x01', 'x02', 'x03', 'x04'}.issubset(x):
            raise MalawiTransferError('Missing joint Malawi receipt questions')
        yield x, _joint(x, wave)
        return
    gate = 'o00' if wave <= '2013-14' else 'o0a'
    place = 'o07b' if wave <= '2013-14' else 'o07a'
    required = {gate, place, 'p0a', 'p01', 'p02', 'p03a', 'p03b', 'p03c',
                'o11', 'o12', 'o13', 'o14', 'o15', 'o16', 'o17'}
    if wave >= '2016-17':
        required.update(['o0b', 'o14_2', 'o14_4a'])
    if wave >= '2019-20':
        required.add('p01_1')
    if not required.issubset(x):
        raise MalawiTransferError('Missing Malawi gift or remittance fields')
    gifts = x.loc[x.p0a.isin(_KINDS)]
    children = x.loc[x[gate].notna()]
    detail = [k for k in required if k.startswith('o') and k != gate]
    if (len(gifts) != 3 * x.i.nunique() or set(gifts.i) != set(children.i)
            or gifts.duplicated(['i', 'p0a']).any()
            or x.loc[x[gate].isna(), detail].notna().any().any()
            or not children[gate].isin([1, 2]).all()):
        raise MalawiTransferError('Missing Malawi gift questions or child screens')
    yield gifts, _gifts(gifts, wave, recipients=recipients)
    yield from _children(children, wave, gate)


def private_transfers(df):
    """Country formatting hook for the stacked sections in each wave."""
    frames = [rows for _, rows in _answers(df)]
    result = pd.concat(frames, ignore_index=True).set_index(_INDEX)
    if not result.index.is_unique:
        raise MalawiTransferError('Repeated gift item or child number')
    return result


def _inputs(wave, key):
    """Expose each original answer and flag rows to which this rule applied."""
    from lsms_library import Country
    from lsms_library.local_tools import df_data_grabber
    from lsms_library.missing_codes import native

    w = Country('Malawi', preload_panel_ids=False)[wave]
    spec = w.resources['private_transfers']
    files = w.column_mapping('private_transfers', spec)
    files.pop('df_edit')
    with native():
        data = [df_data_grabber(w.file_path / 'Data' / f, mapping['idxvars'],
                                convert_categoricals=False, missing_ok=len(files) > 1,
                                **mapping['myvars']) for f, mapping in files.items()]
    result = []
    for raw, rows in _answers(pd.concat(data, keys=[wave] * len(data), names=['t']),
                              recipients=False):
        if key == _PERIOD and ('ChildScreen' not in rows or not rows.asked.eq('cash').all()):
            continue
        if key == _SUM and 'ChildScreen' in rows:
            continue
        exclude = 'p' if 'ChildScreen' in rows else 'o'
        fields = [k for k in spec['myvars'] if not k.startswith(exclude)]
        original = raw[fields].rename(columns=spec['myvars'])
        original['Selected'] = rows.Derivation.eq(key).fillna(False)
        result.append(original.set_axis(rows.set_index(_INDEX).index))
    return pd.concat(result, verify_integrity=True)


def inputs_gate_zero(wave):
    return _inputs(wave, _ZERO)


def inputs_gift_parts(wave):
    return _inputs(wave, _SUM)


def inputs_child_cash(wave):
    if wave == '2004-05':
        # Only the joint household gift question exists in this round.
        return pd.DataFrame(index=pd.MultiIndex.from_tuples([], names=_INDEX),
                            columns=['Selected'], dtype='boolean')
    return _inputs(wave, _PERIOD)
