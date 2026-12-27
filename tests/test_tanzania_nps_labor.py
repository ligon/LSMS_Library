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
