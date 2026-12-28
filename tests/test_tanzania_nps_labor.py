"""Tanzania's seasonal plot labor (GH #2097, #2115, #2116, #2258)."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_nps_labor as labor
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.derivations import union_keys
from lsms_library.labor_days import GATE_OVERRULED, GATE_ZERO, MEMBER_DAY_SUM

R1, R2, R3, R4, EXT = plots.SOURCES


def _section(source, section, records):
    """Invented answers. Refuse test variables the reader would discard."""
    q = labor.round_questions(source.round, section)
    index = pd.MultiIndex.from_product([['fixture'], map(str, range(1, len(records) + 1))],
                                       names=['i', 'plot_id'])
    rows = pd.DataFrame(records, index=index)
    assert not set(rows.columns) - set(q.names())
    member = source.sec3a if section == 'a' else source.sec3b
    name = f'{source.catalog}/{member.name}'
    season = plots.LONG if section == 'a' else plots.SHORT
    out = labor._labor(rows.reindex(columns=q.names()), q, source.wave, season, name, name)
    assert out.index.is_unique and out.index.names == labor.INDEX
    assert out.SourceMember.eq(name).all()
    assert out.index.get_level_values('season').unique().tolist() == [season]
    return out.droplevel(['t', 'i', 'season'])


@pytest.mark.parametrize('source,section', [(s, c) for s in [R2, R3, R4, EXT] for c in 'ab'])
def test_day_and_wage_slots_by_task(source, section):
    # Spell out the non-sequential positions. Probe every slot with
    # different ID, hour, wage and day counts. No assumed sex ordering.
    prefix = f'ag3{section}_'
    if source is R2:
        slots = [*range(1, 7), *range(13, 19), *range(37, 43), *range(25, 31)]
        hired = [1, 2, 21, 4, 5, 51, 61, 62, 63, 7, 8, 81]
        pay, hour = [3, 6, 64, 9], []
        question = 70
    elif source is R3:
        slots = list(range(1, 25))
        hired = [1, 2, 3, 5, 6, 7, 9, 10, 11, 13, 14, 15]
        pay, hour = [4, 8, 12, 16], [25, 26, 27, 28]
        question = 72
    else:
        slots = list(range(1, 19))
        hired = [1, 2, 3, 5, 6, 7, 13, 14, 15]
        pay, hour = [4, 8, 16], [25, 26, 28]
        question = 72
    family = prefix + str(question)
    grid = prefix + str(question + 2)
    row = {prefix + str(question + 1): 1,
           **{f'{family}_id{n}': 7 for n in slots},
           **{f'{family}_{n}': n for n in slots},
           **{f'{family}_{n}': 8 for n in hour},
           **{f'{grid}_{n}': n for n in hired},
           **{f'{grid}_{n}': n * 1000 for n in pay}}
    out = _section(source, section, [row])
    assert out.Derivation.eq(MEMBER_DAY_SUM).all()
    assert out.PersonDays.to_dict() == {('1', 'family'): sum(slots), ('1', 'hired'): sum(hired)}
    assert pd.isna(out.Wage['1', 'family']) and out.Wage['1', 'hired'] == 1000 * sum(pay)


def test_gates_blanks_contradictions_and_partial_answers():
    out = _section(R2, 'b', [
        {},  # no labor answers
        dict(ag3b_71=2),  # no hire
        dict(ag3b_71=1),  # hire, no days
        dict(ag3b_71=1, ag3b_72_3=0),
        dict(ag3b_71=2, ag3b_72_1=7, ag3b_72_3=1000),
        dict(ag3b_71=2, ag3b_72_1=0),
        dict(ag3b_72_81=99, ag3b_72_9=99),
        dict(ag3b_70_id1=99),  # missing ID
        dict(ag3b_70_id1=99, ag3b_70_1=99),  # R2 day 99 is reported
        dict(ag3b_70_id1=5),
        dict(ag3b_70_id1=5, ag3b_70_id2=3, ag3b_70_2=0),
    ])
    assert len(out) == 9
    assert out.Derivation.to_dict() == {
        ('2', 'hired'): GATE_ZERO,
        ('3', 'hired'): labor.INCOMPLETE,
        ('4', 'hired'): labor.INCOMPLETE,
        ('5', 'hired'): union_keys([GATE_OVERRULED, MEMBER_DAY_SUM, labor.INCOMPLETE]),
        ('6', 'hired'): union_keys([MEMBER_DAY_SUM, labor.INCOMPLETE]),
        ('7', 'hired'): union_keys([MEMBER_DAY_SUM, labor.INCOMPLETE]),
        ('9', 'family'): union_keys([MEMBER_DAY_SUM, labor.MISMATCH]),
        ('10', 'family'): union_keys([labor.MISMATCH, labor.INCOMPLETE]),
        ('11', 'family'): union_keys([MEMBER_DAY_SUM, labor.INCOMPLETE, labor.MISMATCH]),
    }
    assert out.PersonDays.dropna().to_dict() == {
        ('2', 'hired'): 0, ('5', 'hired'): 7, ('6', 'hired'): 0,
        ('7', 'hired'): 99, ('9', 'family'): 99, ('11', 'family'): 0}
    assert out.Wage.dropna().to_dict() == {
        ('2', 'hired'): 0, ('4', 'hired'): 0, ('5', 'hired'): 1000, ('7', 'hired'): 99}


@pytest.mark.parametrize('section', ['a', 'b'])
def test_r1_withhold_day_99_only_including_hired_but_never_wages(section):
    p = f's3{section}q'
    out = _section(R1, section, [
        {p + '61_id1': 5, p + '61_1': 99, p + '62': 1, p + '63_1': 99, p + '63_3': 99},
        {p + '61_id1': 5, p + '61_1': 99, p + '61_id12': 1, p + '61_12': 0,
         p + '62': 1, p + '63_1': 0, p + '63_8': 99, p + '63_9': 99},
        {p + '61_id24': 1, p + '61_24': 28, p + '61_id36': 4, p + '61_36': 97,
         p + '62': 2, p + '63_1': 88, p + '63_2': 99, p + '63_3': 99},
        {p + '61_id1': 99, p + '63_4': 2, p + '63_6': 20},
    ])
    assert len(out) == 7 and out.loc['1'].PersonDays.isna().all()
    mask = union_keys([labor.INCOMPLETE, labor.WITHHELD])
    assert out.loc['1'].Derivation.eq(mask).all()
    assert out.loc['2'].PersonDays.eq(0).all()
    assert out.loc['2'].Derivation.eq(union_keys([mask, MEMBER_DAY_SUM])).all()
    assert out.loc['3'].PersonDays.to_dict() == {'family': 125, 'hired': 88}
    assert out.Derivation['3', 'hired'] == union_keys([mask, MEMBER_DAY_SUM, GATE_OVERRULED])
    assert out.Derivation['3', 'family'] == MEMBER_DAY_SUM
    assert out.PersonDays['4', 'hired'] == 2
    assert out.Wage.dropna().to_dict() == {
        ('1', 'hired'): 99, ('2', 'hired'): 99, ('3', 'hired'): 99, ('4', 'hired'): 20}


def test_script_checks_every_release_and_cover_member():
    rosters = tuple(plots.script_path(s, s.sec2b) for s in plots.SOURCES)
    manifest = (rosters, plots.COVER.path, plots.year_manifest())
    for i in range(3):
        changed = [s[:-1] if j == i else s for j, s in enumerate(manifest)]
        with pytest.raises(ValueError, match='sealed manifest'):
            labor.build_round_plot_labor(*changed)


def test_sdd_short_uses_plot_and_task_without_reassigning_workers():
    from tests.test_gh2003_tanzania_sdd_family_days import _sec3a, _time

    sec = _sec3a().rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
    time = _time().rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
    for n in ('03', '10', '18', '15', '25', '28a', '28d'):
        sec[f'ag3b_{n}'] = 1
    # H1/1 has days but no worker in slot 3 and a worker with no days
    # in slot 1. H2/1 has only a listed worker. H1/2 reports no work.
    time.loc[time.sdd_hhid.eq('H1') & time.plotnum.eq(1), 'ag3b_72c_3'] = 8
    time['ag3b_72c_1'] = float('nan')
    sec['ag3b_74_2b'] = [900., float('nan'), float('nan')]
    args = ('2019-20', 'b', sec, time)
    served = labor._modern_section(*args, inputs=False).droplevel(['t', 'season'])
    raw = labor._modern_section(*args, inputs=True).droplevel(['t', 'season'])
    family = served.xs('family', level='source')
    assert len(family) == 3 and family.SourceMember.eq('3885/AG_SEC_3B_time.dta').all()
    assert family.PersonDays.dropna().to_dict() == {('H1', '1'): 16., ('H1', '2'): 0.}
    flags = union_keys([labor.INCOMPLETE, labor.MISMATCH])
    assert family.Derivation.to_dict() == {
        ('H1', '1'): union_keys([MEMBER_DAY_SUM, flags]),
        ('H1', '2'): GATE_ZERO, ('H2', '1'): flags}
    hired = served.xs('hired', level='source')
    assert hired.PersonDays['H1', '1'] == 2. and hired.Wage['H1', '1'] == 1000.
    assert hired.Derivation['H1', '1'] == union_keys([MEMBER_DAY_SUM, labor.INCOMPLETE])
    assert raw.ag3b_74_2b['H1', '1'] == 900 and pd.isna(raw.ag3b_74_2b_clamped['H1', '1'])
    assert raw.ag3b_72b_1['H1', '1'] == 1 and pd.isna(raw.ag3b_72c_1['H1', '1'])
    assert raw.ag3b_72c_3['H1', '1'] == 8 and pd.isna(raw.ag3b_72b_3['H1', '1'])
    assert raw.FamilyRow.tolist() == [3, 2, 1] and raw.SourceRow.tolist() == [1, 2, 3]
    assert raw.ag3b_72d_1['H1', '1'] == 600


@pytest.mark.parametrize('folder', ['2008-15', '2019-20', '2020-21'])
def test_no_degraded_labor_fingerprint(folder):
    from lsms_library._build_registry import framework_imports_fingerprint
    from lsms_library.paths import countries_root

    script = countries_root() / 'Tanzania' / folder / '_' / 'plot_labor.py'
    assert framework_imports_fingerprint((str(script),))


@pytest.fixture(scope='module')
def released():
    country = ll.Country('Tanzania')
    frame = country.plot_labor(currency=None)
    raw = country.derivation_inputs(MEMBER_DAY_SUM)
    assert len(frame) == 64_919 and frame.index.is_unique
    assert len(raw) == 66_363 and raw.index.is_unique
    assert frame.index.names == ['i', 't', 'v', 'plot_id', 'source', 'season']
    assert raw.index.names == ['t', 'i', 'plot_id', 'season']
    assert set(frame.index.get_level_values('t')) == set(country.waves)
    return country, frame, raw


# The question map from the original-release examples is independent of the
# plot_labor reader. Reconstruct the two source grids under their own names.
def _native_grid(n, side):
    if n is None:
        p = f'ag3{side}_'

        def slots(letters):
            return [p + f'72{c}_{i}' for c in letters for i in range(1, 11)]

        return (slots('cgk'), slots('bfj'), slots('dhl'), [p + '72' + c for c in 'aei'],
                p + '73', [p + f'74_{i}{c}' for i in '123' for c in 'abc'],
                [p + f'74_{i}d' for i in '123'])
    from examples.tanzania_nps_agriculture import _LABOR_TASKS

    p = f's3{side}q' if n == 1 else f'ag3{side}_'
    q = {1: 61, 2: 70, 3: 72, 4: 72}[n]
    family, workers, hours, hired, wages = [], [], [], [], []
    for _, start, positions, hour in _LABOR_TASKS[n]:
        for i in range(start, start + (12 if n == 1 else 6)):
            family.append(p + f'{q}_{i}')
            workers.append(p + f'{q}_id{i}')
        if hour is not None:
            hours.append(p + f'{q}_{hour}')
        hired.extend(p + f'{q + 2}_{i}' for i in positions[:-1])
        wages.append(p + f'{q + 2}_{positions[-1]}')
    return family, workers, hours, [], p + str(q + 1), hired, wages


def _check_original_answers(src, side, data, names):
    """Exact raw release positions, including workers and hours, before any masks."""
    from examples.tanzania_nps_agriculture import source

    sample = {2862: 'Refresh', 3455: 'Extended'}.get(src.catalog)
    columns = [src.household_key, src.plot_key, *names]
    member = source(src.round, '3' + side, sample=sample, columns=columns)
    complete = member[src.plot_key].notna() & member[src.plot_key].ne('')
    keys = data.SourceRow - 1
    assert set(member.index[complete]) == set(keys)
    original = member.loc[keys, columns].reset_index(drop=True)
    pd.testing.assert_frame_equal(original, data[columns].reset_index(drop=True),
                                  check_dtype=False, check_exact=True)
    assert data.SourceRow.equals(data.FamilyRow) and data.SourceMember.equals(data.FamilyMember)
    if side == 'b':
        roster = source(src.round, '2b', sample=sample, columns=[src.household_key, src.plot_key])
        registered = pd.MultiIndex.from_frame(roster)
        seen = pd.MultiIndex.from_frame(data[[src.household_key, src.plot_key]]).isin(registered)
        assert data.Listed2B.eq(seen).all()
        allowed = seen | data[src.listed].eq(2).fillna(False) | data[src.cultivated].eq(1).fillna(False)
        assert data.Eligible.eq(allowed).all()


def _check_recent_answers(catalog, side, data, family, hired):
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root

    if catalog == 3885:
        wave, hh, plot = '2019-20', 'sdd_hhid', 'plotnum'
        main = f'AG_SEC_3{side.upper()}.dta'
        companion = f'AG_SEC_3{side.upper()}_time.dta'
    else:
        wave, hh, plot = '2020-21', 'y5_hhid', 'plot_id'
        main = companion = f'ag_sec_3{side}.dta'
    for part, name, fields in [('Source', main, hired), ('Family', companion, family)]:
        directory = countries_root() / 'Tanzania' / wave / 'Data'
        member = get_dataframe(directory / name, columns=[hh, plot, *fields],
                               missing_codes=False, convert_categoricals=False)
        positions = data[part + 'Row'] - 1
        assert data[part + 'Member'].eq(f'{catalog}/{name}').all()
        assert sorted(positions) == list(range(len(member)))
        original = member.loc[positions].reset_index(drop=True)
        assert original[plot].map(format_id).tolist() == data.index.get_level_values('plot_id').tolist()
        pd.testing.assert_frame_equal(original.drop(columns=plot),
                                      data[[hh, *fields]].reset_index(drop=True),
                                      check_exact=True, check_dtype=False)


def _check_derived(data, actual, n, family):
    """Compare a complete source from the original question cells, including absent rows."""
    side = 'a' if data.index[0][-1] == 'long rains' else 'b'
    fam, ids, _, gates, hire, paid, payments = _native_grid(n, side)
    days = fam if family else paid
    raw = data[days]
    usable = raw.where((raw >= 0) & (raw <= 730))
    if n == 1:
        usable = usable.mask(usable.eq(99))
    as_served = data[[col + '_clamped' for col in days]].set_axis(days, axis=1)
    pd.testing.assert_frame_equal(as_served, usable.astype('Float64'), check_exact=True)

    flags = {}
    if family:
        workers = data[ids].set_axis(days, axis=1)
        if n in (1, 2):
            workers = workers.mask(workers.eq(99))
        mismatch = workers.isna().ne(raw.isna()).any(axis=1)
        missing = (workers.notna() & raw.isna()).any(axis=1)
        no = data[gates].eq(2).all(axis=1) if gates else pd.Series(False, index=data.index)
        for i, task in enumerate(gates):
            missing |= data[task].eq(1) & raw.iloc[:, 10 * i:10 * (i + 1)].isna().all(axis=1)
        present = no | raw.notna().any(axis=1) | workers.notna().any(axis=1) | missing
        wage = pd.Series(pd.NA, index=data.index, dtype='Float64')
        flags[labor.MISMATCH] = mismatch
        member = data.FamilyMember
    else:
        no = data[hire].eq(2)
        wage = data[payments].astype('Float64').sum(axis=1, min_count=1)
        present = data[hire].notna() | raw.notna().any(axis=1) | wage.notna()
        missing = raw.isna().any(axis=1) & (raw.notna().any(axis=1) | data[hire].eq(1))
        member = data.SourceMember

    zero = no & raw.isna().all(axis=1)
    days_sum = usable.astype('Float64').sum(axis=1, min_count=1).mask(zero, 0)
    if not family:
        wage = wage.mask(zero & wage.isna(), 0)
    flags[GATE_ZERO] = zero
    flags[MEMBER_DAY_SUM] = days_sum.notna() & ~zero
    flags[GATE_OVERRULED] = no & raw.gt(0).any(axis=1)
    if n is not None or side == 'b':
        flags[labor.INCOMPLETE] = missing | (raw.notna() & usable.isna()).any(axis=1)
    if n == 1:
        flags[labor.WITHHELD] = raw.eq(99).any(axis=1)
    if n == 3:
        flags[labor.HHID] = data.y3_hhid.isin(plots.Y3_HHID_CORRECTIONS)
    keys = data.index[data.Eligible & present]
    assert len(actual) == len(keys) and actual.index.difference(keys).empty
    actual = actual.loc[keys]
    for name, expected in [('PersonDays', days_sum), ('Wage', wage), ('SourceMember', member)]:
        pd.testing.assert_series_equal(actual[name], expected.loc[keys], check_names=False,
                                       check_dtype=False, check_exact=True)
    for name, mask in flags.items():
        marked = actual.Derivation.str.split('+').map(lambda parts: name in parts)
        assert marked.eq(mask.loc[keys]).all(), name
    assert actual.Derivation.str.split('+').map(lambda parts: set(parts) <= set(flags)).all()


@pytest.mark.requires_s3
class TestReleasedLabor:
    @pytest.mark.parametrize('catalog,source', [
        (1050, R2), (2252, R3), (2862, R4), (3455, EXT), (76, R1), (3885, None), (5639, None)])
    @pytest.mark.parametrize('side,season', [('a', 'long rains'), ('b', 'short rains')])
    def test_all_day_cells_payments_and_marks(self, released, catalog, source, side, season):
        _, frame, raw = released
        data = raw[raw.SourceMember.str.startswith(f'{catalog}/') & (raw.index.get_level_values('season') == season)]
        group = frame[frame.SourceMember.str.startswith(f'{catalog}/') &
                      (frame.index.get_level_values('season') == season)].droplevel('v')
        n = source.round if source else None
        fam, workers, hours, gates, hire, hired, wages = _native_grid(n, side)
        if source is not None:
            _check_original_answers(source, side, data, fam + workers + hours + [hire] + hired + wages)
        else:
            _check_recent_answers(catalog, side, data, fam + workers + hours + gates, [hire] + hired + wages)
            if side == 'b':
                assert data.Eligible.sum() == (215 if catalog == 3885 else 845)
        if side == 'a':
            assert data.Eligible.all()
        for kind in ['family', 'hired']:
            actual = group.xs(kind, level='source').reorder_levels(raw.index.names)
            _check_derived(data, actual, n, kind == 'family')

    def test_partial_counts_and_gate_conflicts(self, released):
        _, frame, _ = released
        partial = frame[frame.Derivation.str.contains(labor.INCOMPLETE, regex=False)]
        # Number of flagged rows, zero, positive and no usable day answers.
        for source, expected in [('family', (816, 4, 770, 42)), ('hired', (109, 4, 94, 11))]:
            days = partial.xs(source, level='source').PersonDays
            assert (len(days), days.eq(0).sum(), days.gt(0).sum(), days.isna().sum()) == expected
        withheld = frame[frame.Derivation.str.contains(labor.WITHHELD, regex=False)]
        assert len(withheld) == 698 and withheld.Derivation.str.contains(labor.INCOMPLETE).all()
        assert withheld.PersonDays.isna().sum() == 21
        assert withheld.xs('hired', level='source').PersonDays.eq(0).sum() == 2
        contradictions = frame[frame.Derivation.str.contains(GATE_OVERRULED)].reset_index()
        assert len(contradictions) == 3 and contradictions.PersonDays.gt(0).all()
        assert set(zip(contradictions.t, contradictions.season)) == {
            ('2008-09', 'short rains'), ('2014-15', 'long rains'), ('2014-15', 'short rains')}
        assert contradictions.source.eq('hired').all()
        assert frame.PersonDays.isna().sum() == 53
        assert frame.xs('family', level='source').Wage.isna().all()

    def test_sdd_short_mismatches_and_clamp(self, released):
        _, frame, raw = released
        short = frame.xs(('2019-20', 'short rains'), level=('t', 'season'))
        family = short.xs('family', level='source')
        assert len(family) == 212 and family.PersonDays.sum() == 8375
        mismatched = family[family.Derivation.str.contains(labor.MISMATCH)]
        assert len(mismatched) == 31 and mismatched.PersonDays.isna().sum() == 16
        assert mismatched.Derivation.str.contains(labor.INCOMPLETE).sum() == 24
        hired = short.xs('hired', level='source')
        assert len(hired) == 198 and hired.PersonDays.sum() == 900 and hired.Wage.sum() == 3_305_000
        inp = raw.xs(('2019-20', 'short rains'), level=('t', 'season'))
        fam, worker, _, _, _, paid, _ = _native_grid(None, 'b')
        missing = inp[worker].set_axis(fam, axis=1).isna()
        assert (inp[fam].isna() & ~missing).sum().sum() == 105
        assert (inp[fam].notna() & missing).sum().sum() == 20
        assert inp[fam].where(missing).sum().sum() == 66
        assert inp[paid].sum().sum() == 58_100 and inp[paid].gt(730).sum().sum() == 2

    def test_seasons_households_and_clusters(self, released):
        country, frame, raw = released
        data = frame.reset_index()
        known = country.plot_features().reset_index()
        keys = ['t', 'i', 'plot_id', 'season']
        joined = data.merge(known[keys + ['season_year']], on=keys, how='left',
                            indicator=True, validate='many_to_one')
        assert joined._merge.eq('both').all()
        assert joined.season_year_x.fillna(-1).eq(joined.season_year_y.fillna(-1)).all()
        short = data[data.t.isin([s.wave for s in plots.SOURCES]) & data.season.eq('short rains')]
        conflicts = country.derivation_inputs('Tanzania::plot_labor::season-year-conflict-withheld')
        held = short.set_index(['t', 'i']).index.isin(conflicts.index)
        assert held.sum() == 63 and (held == short.season_year.isna()).all()
        corrected = country.derivation_inputs(labor.HHID)
        assert set(corrected.y3_hhid) <= set(plots.Y3_HHID_CORRECTIONS)
        marks = data[data.Derivation.str.contains(labor.HHID)].set_index(keys)
        assert len(marks) == 2 and marks.index.isin(corrected.index).all()

        sample = country.sample().reset_index()[['t', 'i', 'v']]
        by_household = data.merge(sample, on=['t', 'i'], how='left', indicator=True,
                                  validate='many_to_one')
        assert by_household._merge.eq('both').all()
        assert by_household.v_x.fillna('missing').eq(by_household.v_y.fillna('missing')).all()
        unplaced = data[data.v.isna()]
        assert len(unplaced) == 234 and unplaced.i.nunique() == 49
        assert unplaced.SourceMember.str.startswith('3455/').all()
        clusters = country.cluster_features().reset_index()[['t', 'v']]
        by_cluster = data.dropna(subset=['v']).merge(clusters, on=['t', 'v'], how='left',
                                                     indicator=True, validate='many_to_one')
        missing = by_cluster[by_cluster._merge.eq('left_only')]
        assert len(missing) == 72 and missing.t.eq('2019-20').all()
        r4 = raw.xs('2014-15', level='t')
        one = r4.SourceMember.str.startswith('2862/')
        assert r4.loc[~one].SourceMember.str.startswith('3455/').all()
        assert not set(r4.loc[one].y4_hhid) & set(r4.loc[~one].y4_hhid)

    def test_public_assembly_and_subset(self, released):
        country, frame, _ = released
        selected = ['2010-11', '2014-15', '2019-20']
        subset = country.plot_labor(waves=selected, currency=None)
        expected = frame[frame.index.get_level_values('t').isin(selected)]
        pd.testing.assert_frame_equal(subset.sort_index(), expected.sort_index(), check_exact=True)
        feature = ll.Feature('plot_labor')(['Tanzania']).reset_index()
        assert len(feature) == len(frame) and feature.country.eq('Tanzania').all()
        keys = list(frame.index.names)
        rows = feature.set_index(keys)[frame.columns]
        assert rows.index.is_unique
        pd.testing.assert_frame_equal(rows.sort_index(), frame.sort_index(), check_dtype=False,
                                      check_index_type=False, check_exact=True)
