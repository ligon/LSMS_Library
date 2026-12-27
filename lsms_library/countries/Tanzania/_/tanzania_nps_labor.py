"""Tanzania NPS 3A and 3B plot labor, in the original interview keys.

The day, worker, hour and wage questions change independently. Keep their
native names, including the day positions with disputed sex labels, for
Country.derivation_inputs. Only sum day answers within a plot and season.
See CONTENTS.org and examples/tanzania_nps/fields.md (GH #2097).
"""
import re
from typing import NamedTuple
import warnings

import pandas as pd

from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.countries.Tanzania._.tanzania import _clamp_days, plot_labor_for_wave
from lsms_library.derivations import union_keys
from lsms_library.labor_days import GATE_ZERO, derivation_keys, gate_days
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


INDEX = ['t', 'i', 'plot_id', 'source', 'season']
INPUT_INDEX = ['t', 'i', 'plot_id', 'season']
HHID = 'Tanzania::plot_labor::y3-hhid-upd-correction'
MISMATCH = 'Tanzania::plot_labor::worker-day-mismatch'
INCOMPLETE = 'Tanzania::plot_labor::incomplete-days'
WITHHELD = 'Tanzania::plot_labor::day-99-withheld'


class Questions(NamedTuple):
    """One season. Worker and day positions correspond in the instrument."""
    family: list
    workers: list
    hours: list
    hired: list
    wages: list
    hire_gate: str
    task_gates: list

    def names(self):
        return (self.family + self.workers + self.hours + self.hired + self.wages
                + [self.hire_gate] + self.task_gates)


# In task order, the first family position per task and the hired positions
# (days then payment). R2 lists men before women for ridging alone. R4
# combines maintenance into one task and uses 13–16 for harvest.
_GRID = {
    2: (70, (1, 13, 37, 25), ((1, 2, 21, 3), (4, 5, 51, 6), (61, 62, 63, 64), (7, 8, 81, 9))),
    3: (72, (1, 7, 13, 19), ((1, 2, 3, 4), (5, 6, 7, 8), (9, 10, 11, 12), (13, 14, 15, 16))),
    4: (72, (1, 7, 13), ((1, 2, 3, 4), (5, 6, 7, 8), (13, 14, 15, 16))),
    # R1 releases twelve family slots per task despite six on the form.
    # Q63 has two day columns per task, with disputed sex labels (#2106).
    1: (61, (1, 13, 25), ((1, 2, 3), (4, 5, 6), (7, 8, 9))),
}


def round_questions(number, section):
    """The released slots for one of the original agricultural surveys."""
    question, starts, tasks = _GRID[number]
    prefix = f's3{section}q' if number == 1 else f'ag3{section}_'
    family = prefix + str(question)
    hired = prefix + str(question + 2)
    width = 12 if number == 1 else 6
    slots = [i for first in starts for i in range(first, first + width)]
    hours = {1: (), 2: (), 3: (25, 26, 27, 28), 4: (25, 26, 28)}[number]
    return Questions(
        [f'{family}_{i}' for i in slots],
        [f'{family}_id{i}' for i in slots],
        [f'{family}_{i}' for i in hours],
        [f'{hired}_{i}' for task in tasks for i in task[:-1]],
        [f'{hired}_{task[-1]}' for task in tasks],
        prefix + str(question + 1), [])


def _codes(series):
    codes = pd.to_numeric(series, errors='coerce')
    if (series.notna() & ~codes.isin([1, 2])).any():
        raise ValueError(f'plot_labor: invalid Yes/No code in {series.name}')
    return codes


def derive_days_without_99(days):
    """R1 only. Withhold exactly 99 in day positions of either grid."""
    return days.mask(days.eq(99))


def _usable(rows, names, wave):
    days = rows[names].apply(_clamp_days)
    return derive_days_without_99(days) if wave == '2008-09' else days


def derive_worker_day_mismatch(workers, days, wave):
    """Return both directions of a mismatch, pairing by slot within a task."""
    listed = workers.set_axis(days.columns, axis=1)
    if wave in ('2008-09', '2010-11'):
        # 99 as a worker code means missing in the two early releases.
        listed = listed.mask(listed.eq(99))
    return (listed.notna() & days.isna()).any(axis=1), (listed.isna() & days.notna()).any(axis=1)


def derive_incomplete_days(raw, usable, missing, hired=False):
    """Flag a known gap in the day evidence, without changing the sum.

    An unfilled family roster position alone is normal. In the hired grid
    every position asks about a specified category of worker.
    """
    lost = (raw.notna() & usable.isna()).any(axis=1)
    if hired:
        return lost | missing | (raw.notna().any(axis=1) & raw.isna().any(axis=1))
    return lost | missing


def _mark(keys, mask, name):
    keys.loc[mask] = keys.loc[mask].map(lambda k: union_keys([k, name]))


def _labor(rows, questions, wave, season, member, family_member, corrected=()):
    """Serve one keyed 3A/B frame after the seasonal population check."""
    q = questions
    pieces = []
    for source in ('family', 'hired'):
        hired = source == 'hired'
        names = q.hired if hired else q.family
        raw = rows[names]
        usable = _usable(rows, names, wave)
        if hired:
            gate = _codes(rows[q.hire_gate])
            no = gate.eq(2)
            wage = rows[q.wages].astype('Float64').sum(axis=1, min_count=1)
            # Include an answered grid even when the gate itself is blank.
            present = gate.notna() | raw.notna().any(axis=1) | wage.notna()
            missing = (gate.eq(1).fillna(False) | (gate.isna() & wage.notna())) & raw.isna().all(axis=1)
        else:
            no = pd.Series(False, index=rows.index)
            wage = pd.Series(pd.NA, dtype='Float64', index=rows.index)
            missing, unpaired = derive_worker_day_mismatch(rows[q.workers], raw, wave)
            mismatch = missing | unpaired
            if q.task_gates:
                gates = rows[q.task_gates].apply(_codes)
                no = gates.eq(2).fillna(False).all(axis=1)
                for n, gate in enumerate(q.task_gates):
                    blank = raw.iloc[:, n * 10:(n + 1) * 10].isna().all(axis=1)
                    missing |= gates[gate].eq(1).fillna(False) & blank
            present = raw.notna().any(axis=1) | no | missing
        days, zero, overruled = gate_days(usable, no, raw=raw)
        if hired:
            wage = wage.mask(zero & wage.isna(), 0.0)
        keys = derivation_keys(days.notna(), summed=True, gate_zero=zero, overruled=overruled)
        if not hired:
            _mark(keys, mismatch, MISMATCH)
        _mark(keys, derive_incomplete_days(raw, usable, missing, hired), INCOMPLETE)
        if wave == '2008-09':
            _mark(keys, raw.eq(99).any(axis=1), WITHHELD)
        if corrected:
            _mark(keys, rows.index.isin(corrected), HHID)
        frame = pd.DataFrame({'PersonDays': days, 'Wage': wage, 'Derivation': keys,
                              'SourceMember': member if hired else family_member}, index=rows.index)
        pieces.append(frame.loc[present].reset_index().assign(t=wave, source=source, season=season))
    return pd.concat(pieces, ignore_index=True).set_index(INDEX)


def _inputs(rows, questions, wave, season, member, family_member, eligible, extra):
    """Keep even ineligible short-rains rows so the population rule can be checked."""
    q = questions
    days = _usable(rows, q.family + q.hired, wave).add_suffix('_clamped')
    raw = pd.concat([rows[extra + q.names()], days], axis=1)
    raw = raw.assign(t=wave, season=season, Eligible=eligible, SourceMember=member,
                     FamilyMember=family_member, SourceRow=rows.SourceRow,
                     FamilyRow=rows.FamilyRow if 'FamilyRow' in rows else rows.SourceRow)
    return raw.reset_index().set_index(INPUT_INDEX)


def _round(source, country, cover, inputs):
    from lsms_library.country import Wave

    wave = (country[source.wave] if source.folder == '2008-15'
            else Wave(source.wave, source.folder, country))
    cover_keys = plots._cover_keys(cover, source.round)
    ambiguous = plots._ambiguous(cover_keys, country.updated_ids.get(source.wave, {}))
    id_columns = [source.household_key, source.plot_key]
    report = {}

    def read(member, columns):
        raw = plots._read(wave, member, tuple(columns))
        if inputs:
            raw['SourceRow'] = range(1, len(raw) + 1)
        keyed = plots.key_rows(raw, source, member, cover_keys, ambiguous)
        report[member.name] = keyed.report
        withheld = {k: n for k, n in keyed.report.items()
                    if k in ('malformed_key', 'not_in_cover', 'ambiguous_household') and n}
        if withheld:
            warnings.warn(f'{source.wave} (WB {source.catalog}): {member.name} withheld {withheld}',
                          stacklevel=2)
        return keyed

    new = read(source.sec2b, id_columns).rows.index
    pieces = []
    for section, season, member in [('a', plots.LONG, source.sec3a), ('b', plots.SHORT, source.sec3b)]:
        q = round_questions(source.round, section)
        name = f'{source.catalog}/{member.name}'
        extra = id_columns + [source.cultivated.replace('3b', '3' + section)]
        if section == 'b':
            extra.append(source.listed)
        # R4 has a single maintenance question. Verify that the redundant
        # hour and hired positions on the earlier form are still empty.
        unused = []
        if source.round == 4:
            unused.append(f'ag3{section}_72_27')
            if section == 'b':
                unused.extend(f'ag3b_74_{n}' for n in range(9, 13))
        keyed = read(member, extra + q.names() + unused)
        rows = keyed.rows
        if rows[unused].notna().any().any():
            raise ValueError(f'plot_labor: unexpected R4 maintenance answers in {name}')
        eligible = pd.Series(True, index=rows.index)
        if section == 'b':
            # Same roster and cultivation rule as plots.round_plot_features.
            rows['Listed2B'] = rows.index.isin(new)
            extra.append('Listed2B')
            eligible = (rows.Listed2B | _codes(rows[source.listed]).eq(2).fillna(False)
                        | _codes(rows[source.cultivated]).eq(1).fillna(False))
            report[member.name]['outside_season'] = int((~eligible).sum())
        if inputs:
            pieces.append(_inputs(rows, q, source.wave, season, name, name, eligible, extra))
        else:
            pieces.append(_labor(rows.loc[eligible], q, source.wave, season, name, name, keyed.corrected))
    out = pd.concat(pieces)
    if not inputs:
        out, report['season_year'] = plots.add_season_year(out, plots.read_season_years(source, country))
    return out, report


def _read_rounds(sources, inputs=False):
    from lsms_library.country import Country

    country = Country('Tanzania', preload_panel_ids=False)
    if country.updated_ids is None:
        raise RuntimeError('Tanzania/plot_labor: missing committed household ID map')
    cover = country['2008-09'].sources.read(
        f'Data/{plots.COVER.path}', columns=('round', 'r_hhid'), checksum=plots.COVER.md5)
    pieces, reports = [], {}
    for source in sources:
        frame, report = _round(source, country, cover, inputs)
        pieces.append(frame)
        reports[f'{source.wave}/{source.catalog}'] = report
    out = pd.concat(pieces)
    if not out.index.is_unique:
        raise ValueError('Tanzania/plot_labor: duplicate keys across samples')
    if not inputs:
        out['SourceMember'] = out['SourceMember'].astype('string')
        out.attrs['plot_labor_report'] = reports
    return out


def build_round_plot_labor(rosters, cover_member, year_members):
    """Check every script path against the pinned sources before reading."""
    expected = tuple(plots.script_path(s, s.sec2b) for s in plots.SOURCES)
    if (tuple(rosters) != expected or cover_member != plots.COVER.path
            or tuple(year_members) != plots.year_manifest()):
        raise ValueError('Tanzania/plot_labor: script sources do not match the sealed manifest')
    return _read_rounds(plots.SOURCES)


# SDD and Y5 have the same labor questions. SDD splits each season into
# two files, with the day and hour slots only in the second one (#2003).
_MODERN = {
    '2019-20': (3885, 'sdd_hhid', 'plotnum', 'AG_SEC_3A.dta', 'AG_SEC_3B.dta'),
    '2020-21': (5639, 'y5_hhid', 'plot_id', 'ag_sec_3a.dta', 'ag_sec_3b.dta'),
}
# SDD has no short-rains cultivation gate. As in plot_features, at least
# one of these 3B plot questions must have an answer (S2-Q9).
_SDD_SHORT = ['ag3b_03', 'ag3b_10', 'ag3b_18', 'ag3b_15', 'ag3b_25', 'ag3b_28a', 'ag3b_28d']


def modern_questions(section):
    prefix = f'ag3{section}_'

    def slots(tasks):
        return [f'{prefix}72{task}_{n}' for task in tasks for n in range(1, 11)]

    return Questions(
        slots('cgk'), slots('bfj'), slots('dhl'),
        [f'{prefix}74_{n}{c}' for n in (1, 2, 3) for c in 'abc'],
        [f'{prefix}74_{n}d' for n in (1, 2, 3)],
        prefix + '73', [prefix + '72' + g for g in 'aei'])


def _modern_rows(wave, section, sec, time, q):
    """Require the exact family slots and a one-to-one SDD time file."""
    _, hh, plot, a, b = _MODERN[wave]
    name = a if section == 'a' else b
    label = f'plot_labor {wave} {name}'
    sdd = wave == '2019-20'
    if sdd != (time is not None):
        raise ValueError(f'{label}: wrong time file configuration')
    detail = time if sdd else sec
    prefix = f'ag3{section}_72'
    days = re.compile(prefix + r'[cgk]_\d+')
    roster = re.compile(prefix + r'(?:[aei]|[bfj]_\d+)')
    slots = [c for c in detail if days.fullmatch(c)]
    if len(slots) != 30 or set(slots) != set(q.family):
        raise AssertionError(f'{label}: expected 30 family day slots, found {len(slots)}')
    shared = [c for c in detail if c in sec and c not in (hh, plot)]
    gates = [c for c in shared if roster.fullmatch(c)]
    if len(gates) != 33 or set(gates) != set(q.workers + q.task_gates):
        raise AssertionError(f'{label}: expected the 3 task gates and 30 worker-ID slots, found {len(gates)}')

    def keyed(frame):
        # The plot number can be an integer in one file and a float in the other.
        out = frame.copy().assign(_hh=frame[hh].apply(format_id), _plot=frame[plot].apply(format_id))
        if out[['_hh', '_plot']].isna().any().any():
            raise AssertionError(f'{label}: null plot key')
        return out

    rows = keyed(sec)
    rows['SourceRow'] = range(1, len(rows) + 1)
    if sdd:
        if any(days.fullmatch(c) for c in sec):
            raise AssertionError(f'{label} already carries family day slots')
        right = keyed(time)
        right['FamilyRow'] = range(1, len(right) + 1)
        if set(zip(rows._hh, rows._plot)) != set(zip(right._hh, right._plot)):
            raise AssertionError(f'{label} and its time file hold different plots')
        extra = slots + ['FamilyRow'] + [c for c in q.hours if c in right and c not in shared]
        pair = right[['_hh', '_plot'] + shared + extra].rename(columns={c: c + '_time' for c in shared})
        rows = rows.merge(pair, on=['_hh', '_plot'], how='left', validate='one_to_one', indicator=True)
        if len(rows) != len(sec) or not rows['_merge'].eq('both').all():
            raise AssertionError(f'{label}: not every plot matched once')
        # Check all shared fields, including interview and plot labels.
        for name in shared:
            left, right = rows[name], rows[name + '_time']
            if not (left.eq(right).fillna(False) | (left.isna() & right.isna())).all():
                raise AssertionError(f'{label}: {name} disagrees with its time file')
        rows = rows.drop(columns=['_merge'] + [c + '_time' for c in shared])
    if not (sdd and section == 'b'):
        # SDD 3B alone has documented mismatches. Retain its plot-level
        # answers and mark both directions in _labor, without reassigning days.
        for worker, day in zip(q.workers, q.family):
            lost = rows[worker].notna() & rows[day].isna()
            if lost.any():
                raise AssertionError(f'{label}: {int(lost.sum())} worker(s) listed in {worker} '
                                     f'have no days in {day}')
    return rows.set_index(['_hh', '_plot']).rename_axis(['i', 'plot_id'])


def _modern_section(wave, section, sec, time, inputs):
    catalog, hh, plot, a, b = _MODERN[wave]
    season, file = (plots.LONG, a) if section == 'a' else (plots.SHORT, b)
    member = f'{catalog}/{file}'
    family_member = member if time is None else member.replace('.dta', '_time.dta')
    q = modern_questions(section)
    rows = _modern_rows(wave, section, sec, time, q)
    extra = [hh] if plot == 'plot_id' else [hh, plot]
    if section == 'a':
        eligible = pd.Series(True, index=rows.index)
    elif wave == '2019-20':
        extra += _SDD_SHORT
        eligible = rows[_SDD_SHORT].apply(pd.to_numeric, errors='coerce').notna().any(axis=1)
    else:
        extra.append('ag3b_00')
        eligible = _codes(rows['ag3b_00']).eq(1).fillna(False)
    if inputs:
        return _inputs(rows, q, wave, season, member, family_member, eligible, extra)
    if section == 'a':
        # Preserve the published 3A answers and the #905 numeric reducer.
        out = plot_labor_for_wave(wave, rows.reset_index(drop=True), dict(hhid=hh, plot=plot))
        out = out.assign(season=season).set_index('season', append=True)
        out['SourceMember'] = member
        out.loc[out.index.get_level_values('source') == 'family', 'SourceMember'] = family_member
    else:
        if not rows.index.is_unique:
            raise ValueError(f'plot_labor {wave}: duplicate 3B keys')
        out = _labor(rows.loc[eligible], q, wave, season, member, family_member)
    reported = ((out.index.get_level_values('source') == 'family') & out.PersonDays.notna()
                & out.Derivation.ne(GATE_ZERO).fillna(False))
    if not reported.any():
        raise AssertionError(f'plot_labor {wave} {file}: no family rows of reported days')
    return out


def modern_plot_labor(wave, sec3a, sec3b, time3a=None, time3b=None):
    """Return both recent seasons, before the panel walk. Neither has a reliable year."""
    out = pd.concat([_modern_section(wave, 'a', sec3a, time3a, False),
                     _modern_section(wave, 'b', sec3b, time3b, False)])
    if not out.index.is_unique:
        raise ValueError(f'plot_labor {wave}: duplicate plot/source/season')
    out['SourceMember'] = out['SourceMember'].astype('string')
    out['season_year'] = pd.Series(pd.NA, index=out.index, dtype='Int64')
    return out


def plot_labor_inputs(wave=None):
    """One original 3A/3B answer row per (t, i, plot_id, season).

    SourceMember names the main section. FamilyMember names the file with
    family days. SourceRow and FamilyRow count from 1 in those files.
    Each day appears as recorded and again as summed, under
    <name>_clamped. Eligibility, gates, worker IDs, hours, task payments
    and original household IDs are separate. The public reader walks i.
    """
    pieces = []
    early = [s for s in plots.SOURCES if wave is None or s.wave == str(wave)]
    if early:
        pieces.append(_read_rounds(early, inputs=True))
    for t, (_, _, _, a, b) in _MODERN.items():
        if wave is not None and t != str(wave):
            continue
        data = countries_root() / 'Tanzania' / t / 'Data'
        for section, file in [('a', a), ('b', b)]:
            sec = get_dataframe(str(data / file), convert_categoricals=False, missing_codes=False)
            time = None
            if t == '2019-20':
                companion = file.replace('.dta', '_time.dta')
                time = get_dataframe(str(data / companion), convert_categoricals=False,
                                     missing_codes=False)
            pieces.append(_modern_section(t, section, sec, time, True))
    if not pieces:
        raise KeyError(f'Tanzania plot_labor has no wave {wave!r}')
    return pd.concat(pieces)


def inputs_y3_hhid_correction(wave):
    """The original R3 household and plot keys, before the #449 correction."""
    data = plot_labor_inputs(wave)
    return data.loc[data.y3_hhid.ne(data.index.get_level_values('i')),
                    ['y3_hhid', 'plotnum', 'SourceMember', 'Eligible']]
