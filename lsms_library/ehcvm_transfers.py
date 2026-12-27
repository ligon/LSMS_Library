"""Incoming EHCVM money transfers, household questions and numbered lines (#2276).

See .coder/ledger/2276-ehcvm-private-transfers.md §§3–5. The household
question covers a year. Each amount has its own period. Unlike Uganda's
joint question, these questions cannot imply anything about goods.
"""
import pandas as pd

from .local_tools import format_id, get_dataframe


# Section 13A in 2018–19, section 13 in 2021–22. Only these columns from
# the transfer list are needed. In particular, never ask for sender names.
DETAILS = {
    '2018-19': ('s13aq04a', 's13aq07', 's13aq14', 's13aq17a', 's13aq17b'),
    '2021-22': ('s13q09a', 's13q12', 's13q19', 's13q22a', 's13q22b'),
}
HOME = {
    '2018-19': {'Burkina_Faso': 5, 'Mali': 8, 'Niger': 9},
    '2021-22': {'Burkina_Faso': 5, 'Mali': 15, 'Niger': 13},
}
FREQUENCY = {1: 'Month', 2: 'Quarter', 3: 'Half Year', 4: 'Year', 5: 'Irregular'}


class TransferError(Exception):
    """Refuse a broken source instead of serving a partial wave."""


def _questions(wave):
    if wave == '2018-19':
        return ['s13aq01', 's13aq02', 's13aq03', 's13aq04']
    if wave == '2021-22':
        return [f's13q{n:02}' for n in range(1, 10)]
    raise TransferError(f'No EHCVM transfer questions for {wave}')


def _sources(country, wave):
    """Pair the two declared files by arm and use that arm's own key (§2)."""
    from .country import Country

    w = Country(country, preload_panel_ids=False)[wave]
    block = w.resources['private_transfers']
    mappings = w.column_mapping('private_transfers', block)
    mappings.pop('df_edit')
    files = block['receipts']['file']
    if isinstance(files, str):
        files = [files]
    arms = ['Panel', 'Cross_Section'] if (country, wave) == ('Burkina_Faso', '2021-22') else ['.']
    if (sorted(name.rpartition('/')[0] or '.' for name in mappings) != sorted(arms)
            or files != [name.replace('_1_me_', '_2_me_') for name in mappings]):
        raise TransferError(f'{country} {wave}: missing or mismatched transfer files')
    for (gate, columns), detail in zip(mappings.items(), files):
        keys, formatter = columns['idxvars']['i']
        if keys != ['grappe', 'menage'] or gate == detail:
            raise TransferError(f'{country} {wave}: unexpected transfer file or key')
        yield w.file_path / 'Data', gate, detail, formatter


def _read(path, fields, formatter, wave):
    keys = ['grappe', 'menage']
    try:
        raw = get_dataframe(path, columns=keys + list(fields), convert_categoricals=False,
                            missing_codes=False)
    except (OSError, ValueError, KeyError) as exc:
        raise TransferError(f'Cannot read the required transfer fields in {path.name}') from exc
    if raw.empty or raw[keys].isna().any().any():
        raise TransferError(f'{path.name}: empty source or incomplete household key')
    raw['i'] = raw[keys].apply(formatter, axis=1).map(format_id)
    if raw.i.isna().any():
        raise TransferError(f'{path.name}: invalid household key')
    return raw.assign(t=wave).set_index(['t', 'i'])[list(fields)]


def _gates(sources, wave):
    fields = _questions(wave)
    frames = []
    for folder, source, _, formatter in sources:
        frame = _read(folder / source, fields, formatter, wave)
        frame['Question'] = f'{source.removesuffix(".dta")}.{fields[-1]}'
        frames.append(frame)
    gates = pd.concat(frames)
    if not gates.index.is_unique:
        raise TransferError('Repeated transfer household')
    return gates


def derive_gate_zero(gates, wave):
    """Return zero cash only for a complete No, NA otherwise (ledger §4).

    The aggregate uses 1/0, its components 1/2. In 2021–22 the first
    and third questions ask about contacts abroad. Only a Yes to each
    screen calls for its corresponding receipt question.
    """
    *questions, gate = _questions(wave)
    codes = gates[questions].astype('Int64')
    summary = gates[gate].astype('Int64')
    if ((codes.notna() & ~codes.isin([1, 2])).any().any()
            or (summary.notna() & ~summary.isin([1, 0])).any()):
        raise TransferError('Unexpected transfer answer code')
    receipts = codes
    if wave == '2021-22':
        receipts = codes.drop(columns=['s13q01', 's13q03'])
        complete_no = codes.iloc[:, 4:].isin([2]).all(axis=1)
        for screen, answer in [('s13q01', 's13q02'), ('s13q03', 's13q04')]:
            skipped = codes[screen].eq(2) & codes[answer].isna()
            answered_no = codes[screen].eq(1) & codes[answer].eq(2)
            complete_no &= (skipped | answered_no).fillna(False)
    else:
        complete_no = codes.isin([2]).all(axis=1)
    yes = receipts.isin([1]).any(axis=1)
    if (yes != summary.isin([1])).any():
        raise TransferError('Receipt answer and aggregate disagree')
    selected = complete_no & summary.isin([0])
    return pd.Series(0.0, index=gates.index, dtype='Float64').where(selected)


def inputs_gate_zero(country, wave):
    """Return all original household answers and flag exactly the derived zeros."""
    gates = _gates(_sources(country, wave), wave)
    gates['Selected'] = derive_gate_zero(gates, wave).notna()
    return gates


def _details(sources, wave):
    fields = DETAILS[wave]
    frames = []
    for folder, _, source, formatter in sources:
        raw = _read(folder / source, fields, formatter, wave)
        # The second release includes empty placeholders, even for households
        # absent from the gate file. A number alone still identifies a line.
        lines = raw.dropna(how='all')
        if lines.empty:
            raise TransferError(f'{source}: no listed transfers')
        frames.append(lines)
    lines = pd.concat(frames)
    lines.columns = ['Number', 'SenderRelationCode', 'OriginCode', 'Cash', 'FrequencyCode']
    if (lines.Number.isna() | lines.Number.le(0) | lines.Number.mod(1).ne(0)).any():
        raise TransferError('Missing or invalid transfer number')
    if lines.reset_index().duplicated(['t', 'i', 'Number']).any():
        raise TransferError('Repeated transfer number within household')
    for name, valid in [('SenderRelationCode', range(1, 7)), ('FrequencyCode', FREQUENCY),
                        ('OriginCode', range(1, 15 if wave == '2018-19' else 25))]:
        if (lines[name].notna() & ~lines[name].isin(valid)).any():
            raise TransferError(f'Unknown {name}')
        lines[name] = lines[name].astype('Int64')
    return lines


def private_transfers(df, country, wave):
    """Keep each listed receipt and one line for every household without a list."""
    sources = list(_sources(country, wave))
    gates = _gates(sources, wave)
    # The YAML path permits absent columns on a multi-file read. Verify both
    # Burkina Faso arms against the strict, projected input reader (§2).
    fields = _questions(wave)
    if (not df.index.equals(gates.index)
            or not df[fields].astype('Int64').equals(gates[fields].astype('Int64'))):
        raise TransferError('Transfer questions do not match the declared sources')
    zero = derive_gate_zero(gates, wave)
    gates['Received'] = gates[fields[-1]].eq(1).astype('boolean')
    gates.loc[~gates.Received & zero.isna(), 'Received'] = pd.NA
    lines = _details(sources, wave)
    if not lines.index.isin(gates.index[gates.Received.fillna(False)]).all():
        raise TransferError('Listed transfer without an affirmative household answer')

    rows = gates[['Question', 'Received']].join(lines, how='left', validate='one_to_many')
    rows['asked'] = 'cash'
    number = rows.pop('Number').astype('Int64').astype('string')
    rows['transfer_obs'] = ('transfer-' + number).fillna('household')
    rows['Scope'] = 'Cash transfers received'
    rows['Repeated'] = False
    rows['InKind'] = pd.Series(pd.NA, index=rows.index, dtype='Float64')
    rows['Cash'] = rows.Cash.astype('Float64')
    rows['Frequency'] = rows.FrequencyCode.map(FREQUENCY).astype('string')
    rows['AmountPeriod'] = rows.Frequency.replace('Irregular', '12 months')
    domestic = rows.OriginCode.isin([1, 2, 3, HOME[wave][country]])
    rows['Origin'] = pd.Series('abroad', index=rows.index, dtype='string').where(rows.OriginCode.notna())
    rows.loc[domestic, 'Origin'] = 'domestic'
    rows['Response'] = pd.Series('blank', index=rows.index, dtype='string')
    rows.loc[rows.Received, 'Response'] = 'gate-yes-blank'
    rows.loc[rows.Cash.notna(), 'Response'] = 'reported'
    rows.loc[rows.Cash.eq(0), 'Response'] = 'contradicts-gate'
    rows['Derivation'] = pd.Series(pd.NA, index=rows.index, dtype='string')
    derived = zero.reindex(rows.index)
    no = derived.notna()
    rows.loc[no, 'Cash'] = derived[no]
    rows.loc[no, 'AmountPeriod'] = '12 months'
    rows.loc[no, 'Response'] = 'gate-no'
    rows.loc[no, 'Derivation'] = f'{country}::private_transfers::gate-zero'
    result = rows.set_index(['asked', 'transfer_obs'], append=True)
    if not result.index.is_unique:
        raise TransferError('Duplicate household and transfer key')
    return result
