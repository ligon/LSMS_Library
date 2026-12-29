"""Synthetic checks across original NPS source, example and publication boundaries."""
import pandas as pd
import pytest

from examples.tanzania_nps_agriculture import crop_areas, family_work
from lsms_library import missing_codes
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.countries.Tanzania._ import tanzania_nps_labor as labor
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.countries.Tanzania._ import tanzania_plantings as plantings
from lsms_library.labor_days import MEMBER_DAY_SUM


@pytest.mark.parametrize('side', ['a', 'b'])
def test_99_is_a_cell_decision_before_any_family_sum(side):
    """Exercise all 36 released slots, including the six extra per task."""
    prefix = f's3{side}q61'
    q = labor.round_questions(1, side)
    days = [f'{prefix}_{k}' for k in range(1, 37)]
    ids = [f'{prefix}_id{k}' for k in range(1, 37)]
    assert (q.family, q.workers) == (days, ids)
    # Same numerical total from two ordinary cells, with and without a
    # withheld third cell. A worker with reported 99 days is still paired.
    cases = [
        {ids[0]: 1, days[0]: 49, ids[35]: 2, days[35]: 50},
        {ids[0]: 1, days[0]: 49, ids[35]: 2, days[35]: 50, ids[21]: 3, days[21]: 99},
        {ids[0]: 99, days[0]: 99},
        {ids[0]: 99, days[0]: 0},
        {ids[0]: 99},
        {ids[0]: 1, days[0]: 98, ids[1]: 2, days[1]: 100},
        {**dict.fromkeys(days, 99), **dict.fromkeys(ids, 1)},
    ]
    season = 'long rains' if side == 'a' else 'short rains'
    rows = pd.DataFrame(cases).reindex(columns=q.names())
    rows.index = pd.MultiIndex.from_product([['fixture'], rows.index], names=['i', 'plot_id'])
    rows['SourceRow'] = range(1, len(rows) + 1)
    args = (q, '2008-09', season, 'fixture', 'fixture')
    inputs = labor._inputs(rows, *args, eligible=True, extra=[])
    original = inputs[days + ids].reset_index(drop=True)
    pd.testing.assert_frame_equal(original, rows[days + ids].reset_index(drop=True))
    usable = inputs[[d + '_clamped' for d in days]].reset_index(drop=True)
    pd.testing.assert_frame_equal(usable, original[days].astype('Float64').mask(
        original[days].eq(99)).add_suffix('_clamped'))

    result = labor._labor(rows, *args).reset_index().set_index('plot_id')
    assert result.source.eq('family').all() and result.index.tolist() == [0, 1, 2, 3, 5, 6]
    assert result.PersonDays.dropna().to_dict() == {0: 99, 1: 99, 3: 0, 5: 198}
    flags = result.Derivation.str.split('+', regex=False).map(set)
    assert flags[0] == flags[5] == {MEMBER_DAY_SUM}
    assert flags[1] == {MEMBER_DAY_SUM, labor.WITHHELD, labor.INCOMPLETE}
    assert flags[6] == {labor.WITHHELD, labor.INCOMPLETE}
    assert flags[2] == flags[6] | {labor.MISMATCH}
    assert flags[3] == {MEMBER_DAY_SUM, labor.MISMATCH}

    raw = rows.reset_index(drop=True).assign(hhid='fixture', plotnum=range(len(rows)))
    raw[f's3{side}q36'] = 1
    # The roster was supplied but has no complete key. This must not
    # prevent inspection of day positions independent of a person match.
    people = pd.DataFrame([dict(hhid='fixture', rosterid=None, s1q2=None, s1q3=None)])
    detail = family_work(1, raw, people, section='3' + side)
    assert len(detail) == len(rows) * 36
    assert detail.roster_matches.eq(0).all()
    assert detail[['age', 'sex_code']].isna().all(axis=None)
    assert detail.reported_99_days.isna().equals(detail.days.isna())
    assert detail.groupby('source_row').reported_99_days.sum().tolist() == [0, 1, 1, 0, 0, 0, 36]


@pytest.mark.parametrize('side', ['a', 'b'])
@pytest.mark.parametrize('source', plots.SOURCES[:2], ids=['R1', 'R2'])
def test_tier_a_worker_labels_and_day_pairing_have_different_scopes(source, side):
    member = source.sec3a if side == 'a' else source.sec3b
    file = f'{source.folder}/Data/{member.path}'
    q = labor.round_questions(source.round, side)
    raw = pd.DataFrame(99, index=[0], columns=q.workers + q.family)
    decoded, _, reports = missing_codes.decode(raw, 'Tanzania', file)
    # Six ridging positions per season in R2 have no Tier A worker label.
    ridging = {f'ag3{side}_70_id{k}' for k in range(37, 43)} if source.round == 2 else set()
    labelled = set(q.workers) - ridging
    assert {r['variable'] for r in reports} == labelled
    assert decoded[list(labelled)].isna().all(axis=None)
    assert decoded[q.family + sorted(ridging)].eq(99).all(axis=None)
    # The labor rule treats worker code 99 as unlisted even in those slots.
    for day, worker in zip(q.family, q.workers, strict=True):
        missing, unpaired = labor.derive_worker_day_mismatch(raw[[worker]], raw[[day]], source.wave)
        assert not missing.item() and unpaired.item()
    usable = labor._usable(raw, q.family, source.wave)
    if source.round == 1:
        assert usable.isna().all(axis=None)
    else:
        assert usable.eq(99).all(axis=None)


@pytest.mark.parametrize('side', ['a', 'b'])
@pytest.mark.parametrize('source', plots.SOURCES, ids=lambda s: str(s.catalog))
def test_planting_flags_and_example_areas_agree_by_route(source, side):
    """Valid overlapping shares survive. A coded off-route share is still reported."""
    n, hh = source.round, source.household_key
    sample = {2862: 'Refresh', 3455: 'Extended'}.get(source.catalog, 'Original')

    def tagged(frame, section):
        frame.attrs['nps'] = dict(round=n, study=source.catalog, sample=sample, section=section)
        return frame

    def roster(letter):
        key = 'base' if letter == 'a' else 'extra'
        field, gps = source.area2a if letter == 'a' else source.area2b
        record = {hh: 'fixture', 'plotnum': key, field: 8 if letter == 'a' else 4, gps: None}
        if n > 1:
            gate, reason = ('ag2a_07', 'ag2a_08') if letter == 'a' else ('ag2b_18', 'ag2b_19')
            record.update({gate: 1, reason: None})  # Yes without a measurement
        return tagged(pd.DataFrame([record]), '2' + letter)

    section = '4' + side
    questions = {1: (3, 4, 6, 1, 8, 15, 16), 2: (1, 2, 4, 6, 8, 15, 16)}
    numbers = questions.get(n, (1, 2, 4, 19, 21, 28, 29))
    whole, part, stand, gate, acres, kg, value = [
        f's{section}q{k}' if n == 1 else f'ag{section}_{k:02d}' for k in numbers]
    # S2-Q5 governs crop_production. The planting answers have their own table.
    harvest = crops._round_columns(n)[section.upper()]
    inputs = set(crops._round_columns_needed(source, section.upper(), harvest))
    assert {stand, gate, kg} <= inputs
    assert inputs.isdisjoint({whole, part, acres})
    literal = n == 1 and side == 'a'
    raw = tagged(pd.DataFrame({
        hh: 'fixture', 'plotnum': ['base'] * 6 + ['extra' if side == 'b' else 'base'],
        'zaocode': range(1, 8), whole: [1, 2, 2, 2, 1, 2, 2],
        part: [None, 1, 2, 3, 3, None, .25 if literal else 1],
        stand: 1, gate: [1, 1, 1, 1, 1, 1, 1 if n == 1 else 2],
        acres: [32, 1, 1, 1, 1, 1, None], kg: None, value: None,
    }), section)
    rows = plantings._source_positions(raw, hh, 'plotnum', 'zaocode')
    rows = rows.assign(i=raw[hh], plot_id=raw.plotnum, _code=raw.zaocode, _corrected=False)
    result = plantings._answers(rows, section.upper(), source.wave, 'fixture', '', plantings._labels())
    example = crop_areas(n, raw, roster('a'), section=section,
                         plots_2b=roster('b') if side == 'b' else None)
    result = result.reset_index(drop=True)
    assert result.ShareReported.equals(raw[part].astype('Float64'))
    assert result.EntirePlotCode.equals(raw[whole].astype('Int64'))
    assert result.OffRoute.tolist() == [False] * 4 + [True, False, False]
    issues = {4: 'whole-and-fraction', 5: 'missing-fraction'}
    if literal:
        issues[6] = 'unlabelled-fraction'
        assert pd.isna(result.ShareCode[6]) and pd.isna(result.ShareCategory[6])
    assert result.ShareIssue.dropna().to_dict() == issues
    labels = ['QUARTER', 'HALF', 'THREE-QUARTERS'] if n == 1 else ['1/4', '1/2', '3/4']
    assert result.ShareCategory.iloc[1:5].tolist() == labels + labels[-1:]
    assert result.intercropped.all() and result[['PlotAreaPlanted', 'AreaUnit']].isna().all(axis=None)
    assert example.planted_acres.isna().equals(result.ShareIssue.notna())
    assert example.planted_acres.iloc[:4].tolist() == [8, 2, 4, 6]
    assert example.harvested_acres.equals(raw[acres])
    assert example.gps_plot_acres.isna().all()
    if n > 1:
        assert example.gps_measured_code.eq(1).all()
        assert example.harvest_code.iloc[-1] == 2
        assert example.planted_acres.iloc[-1] == (1 if side == 'b' else 2)


def test_farmer_denominator_is_independent_of_gps_and_the_published_area_limit():
    """An affirmative GPS gate alone supplies no acres. The two screens differ."""
    keys = dict(y4_hhid='fixture', plotnum=list('abcde'))
    roster = pd.DataFrame({
        **keys, 'ag2a_04': [0, 2, 2500, 2500.01, 3], 'ag2a_07': [1, 1, 2, 2, 1],
        'ag2a_08': [None, None, 1, None, None], 'ag2a_09': [1, None, None, None, 2500],
    })
    lines = pd.DataFrame({
        **keys, 'zaocode': 1, 'ag4a_01': 1, 'ag4a_02': None, 'ag4a_19': 1,
        'ag4a_21': [4, 8, 10000, 10, 300], 'ag4a_28': None, 'ag4a_29': None,
    })
    for frame, section in [(roster, '2a'), (lines, '4a')]:
        frame.attrs['nps'] = dict(round=4, study=2862, sample='Refresh', section=section)
    example = crop_areas(4, lines, roster, section='4a')
    assert example.reported_plot_acres.equals(roster.ag2a_04)
    assert example.gps_measured_code.equals(roster.ag2a_07)
    assert example.gps_reason_code.equals(roster.ag2a_08)
    assert example.gps_plot_acres.equals(roster.ag2a_09)
    assert example.planted_acres.tolist() == [pd.NA, 2, 2500, 2500.01, 3]
    # Only in this whole-plot, fraction-skipped, harvest-Yes fixture.
    ratio = example.harvested_acres / example.planted_acres
    assert ratio.ge(4).fillna(False).tolist() == [False, True, True, False, True]
    assert ratio.between(99, 101).fillna(False).sum() == 1
    area, fallback = plots.derive_plot_area(roster.ag2a_04, roster.ag2a_09)
    assert area.tolist() == [1, 2, 2500, pd.NA, 2500]
    assert fallback.tolist() == [False, True, True, False, False]
