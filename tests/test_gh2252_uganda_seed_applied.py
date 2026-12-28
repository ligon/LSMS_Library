"""Uganda seed use belongs to the crop line on each visit (GH #2252)."""

from copy import deepcopy

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import transformations as T
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.local_tools import format_id, get_dataframe, source_fingerprint
from tests.released_data import equal_frames, names_no_household


QUESTIONS = {
    '2011-12': ('a4aq3', 'a4bq3'),
    '2013-14': ('a4aq16', 'a4bq16'),
    '2015-16': ('a4aq16', 'a4bq16'),
    '2018-19': ('s4aq16', 's4bq16'),
    '2019-20': ('s4aq16', 's4bq16'),
}


def _roster(wave, visit, answers):
    """Two crops on one plot. Blank planting dates prevent any visit carry."""
    sc = ug.INPUT_COLMAPS[wave]['seed' if visit == 'A' else 'seed_B']
    question = QUESTIONS[wave][visit == 'B']
    assert sc['used'] == question
    crops = {v: k for k, v in ug._crop_label_map().items()}
    kg = next(k for k, v in ug._harvest_unit_map().items() if v == 'Kg')
    frame = pd.DataFrame(np.nan, index=range(len(answers)),
                         columns=[*sc.values(), *ug.SEED_PLANTING[wave][visit]])
    frame[sc['hhid']] = '1000000001'
    frame[sc['parcel']] = frame[sc['plot']] = 1
    frame[sc['crop']] = [crops['Maize'], crops['Beans']]
    frame[sc['unit']] = kg
    frame[question] = answers
    return frame


def _build(wave, a, b=None):
    return ug.plot_inputs_for_wave(
        wave, None, None, a, ug.INPUT_COLMAPS[wave], df4b=b,
        source_refs={'seed': 'synthetic:4A', 'seed_B': 'synthetic:4B'})


@pytest.mark.parametrize('wave', QUESTIONS)
def test_opposite_answers_by_crop_and_by_visit(wave):
    a = _roster(wave, 'A', [1, 2])
    b = _roster(wave, 'B', [2, 1])
    frame = _build(wave, a, b)
    assert len(frame) == 4 and frame['Quantity'].isna().all()
    flag = frame.reset_index().set_index(['season', 'j'])['Applied']
    assert str(flag.dtype) == 'boolean'
    assert flag.to_dict() == {('A', 'Maize'): True, ('A', 'Beans'): False,
                              ('B', 'Maize'): False, ('B', 'Beans'): True}
    record = T.seed_kg(frame).attrs['seed_partial_plots']
    assert record['lines_nil']['not_applied'] == 2
    assert record['lines_omitted']['missing_quantity'] == 2
    with pytest.raises(ug.CropColmapError, match=QUESTIONS[wave][1]):
        _build(wave, a, b.drop(columns=QUESTIONS[wave][1]))


@pytest.mark.parametrize('answers, expected', [
    ([1, 1], True), ([2, 2], False), ([1, 2], None), ([2, 1], None),
    ([2, np.nan], None), ([np.nan, 1], None), ([np.nan, np.nan], None),
    ([0, 9], None), ([1.5, 1], None),
])
def test_a_duplicate_requires_agreement_including_blanks(answers, expected):
    wave = '2011-12'
    a = _roster(wave, 'A', answers)
    a['cropID'] = a['cropID'].iloc[0]
    a['a4aq11a'] = [1., 2.]
    out = _build(wave, a)
    assert len(out) == 1 and out['Quantity'].iloc[0] == 3.
    got = out['Applied'].iloc[0]
    assert pd.isna(got) if expected is None else got == expected
    kg = T.seed_kg(out)
    assert kg['Seed_kg'].tolist() == [3.]
    assert kg.attrs['seed_partial_plots']['lines_used'] == 1


def test_an_answer_alone_cannot_add_a_seed_line():
    a = _roster('2011-12', 'A', [1, 2])
    a['cropID'] = np.nan
    assert _build('2011-12', a).empty


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', QUESTIONS)
@names_no_household
def test_earlier_seed_payload_survives_the_extra_question(wave):
    paths = ug._seed_roster_paths(wave)
    a, b = [get_dataframe(path, convert_categoricals=False) for path in paths]
    refs = {k: source_fingerprint(p) for k, p in zip(('seed', 'seed_B'), paths)}
    previous = deepcopy(ug.INPUT_COLMAPS[wave])
    for key in ('seed', 'seed_B'):
        del previous[key]['used']
    old = ug.plot_inputs_for_wave(wave, None, None, a, previous, df4b=b, source_refs=refs)
    new = ug.plot_inputs_for_wave(wave, None, None, a, ug.INPUT_COLMAPS[wave],
                                  df4b=b, source_refs=refs)
    assert old['Applied'].isna().all() and new['Applied'].notna().any()
    equal = equal_frames(old.drop(columns='Applied'), new.drop(columns='Applied'), check_exact=True)
    assert equal


def _native_answers(country, wave):
    """Construct the answers independently at native grain, before excluding B repeats."""
    labels = ug._crop_label_map()
    walk = (country.updated_ids or {}).get(wave, {})
    rows = []
    for visit, path, question in zip('AB', ug._seed_roster_paths(wave), QUESTIONS[wave]):
        sc = ug.INPUT_COLMAPS[wave]['seed' if visit == 'A' else 'seed_B']
        raw = get_dataframe(path, convert_categoricals=False)
        h = ug._format_agsec_hhid(raw[sc['hhid']], wave)
        plot = ug._plot_key(h, raw[sc['parcel']].map(format_id), raw[sc['plot']].map(format_id))
        obs = ug._missing_plot_observations(raw, plot, source_fingerprint(path))
        crop = raw[sc['crop']]
        keep = (raw[sc['qty']].notna() | raw[sc['seed_type']].isin([1, 2])
                | raw[sc['purchased']].isin([1, 2]) | crop.isin(labels))
        rows.append(pd.DataFrame({
            'i': h.map(lambda i: walk.get(i, i)), 't': wave, 'plot_id': plot,
            'input': 'Seed', 'j': ug._input_seed_crop_labels(crop, labels),
            'season': visit, 'input_obs': obs, 'answer': raw[question],
        }).loc[keep])
    return pd.concat(rows, ignore_index=True)


@pytest.mark.requires_s3
@names_no_household
def test_each_retained_seed_line_has_its_own_reply():
    country = ll.Country('Uganda')
    frame = country.plot_inputs()
    assert len(frame) == 149_278 and frame.index.is_unique
    assert str(frame['Applied'].dtype) == 'boolean'
    seed = frame.index.get_level_values('input') == 'Seed'
    eligible = seed & frame.index.get_level_values('t').isin(QUESTIONS)
    assert frame.loc[~eligible, 'Applied'].isna().all()
    served = frame.loc[eligible].droplevel('v')
    assert len(served) == 93_212 and served.index.is_unique
    raw = pd.concat([_native_answers(country, w) for w in QUESTIONS], ignore_index=True)
    # A line is Yes iff every contributing record says 1. Likewise for No.
    grouped = raw.groupby(list(served.index.names), sort=False, dropna=False)['answer']
    sizes = grouped.size()
    assert len(raw) == 93_830 and len(sizes) == 93_679 and sizes.gt(1).sum() == 147
    assert grouped.nunique(dropna=False).gt(1).sum() == 104
    assert raw['answer'].dropna().isin([1, 2]).all()
    unanimous = grouped.count().eq(sizes) & grouped.min().eq(grouped.max())
    answers = grouped.min().where(unanimous).map({1: True, 2: False}).astype('boolean')
    assert served.index.isin(answers.index).all()
    agrees = served['Applied'].equals(answers.reindex(served.index))
    assert agrees
    blank = served.loc[served['Quantity'].isna(), 'Applied']
    assert len(blank) == 35_871 and blank.isna().sum() == 552
    assert blank.sum() == 244 and (~blank).sum() == 35_075
    negative = served['Applied'].eq(False) & served['Quantity'].gt(0)
    contradictions = served.loc[negative.fillna(False)]
    assert len(contradictions) == 11
    assert (contradictions.index.get_level_values('season') == 'B').all()
    counts = contradictions.index.get_level_values('t').value_counts().to_dict()
    assert counts == {'2013-14': 5, '2015-16': 6}
    assert T._kg_factor_series_with_declared(contradictions).notna().sum() == 7


@pytest.mark.requires_s3
@names_no_household
def test_only_the_omission_record_moves():
    frame = ll.Country('Uganda').plot_inputs()
    before = T.seed_kg(frame.drop(columns='Applied'))
    after = T.seed_kg(frame)
    same = equal_frames(before, after, check_exact=True)
    assert same
    old, new = [x.attrs['seed_partial_plots'] for x in (before, after)]
    assert old['lines_used'] == new['lines_used'] == 49_484
    assert old['lines_omitted']['missing_quantity'] == 81_649
    assert new['lines_omitted']['missing_quantity'] == 46_574
    assert old['lines_nil']['not_applied'] == 0
    # Four of the eleven positive quantities beside a No lack a conversion.
    assert new['lines_nil']['not_applied'] == 35_075 + 4
    assert (old['plots_partial'], old['plots_none']) == (10_195, 33_555)
    assert (new['plots_partial'], new['plots_none']) == (2_857, 23_648)
    for wave in ('2009-10', '2010-11'):
        assert old['by_wave'][wave] == new['by_wave'][wave]
    assert [(new['by_wave'][w]['plots_partial'], new['by_wave'][w]['plots_none'])
            for w in QUESTIONS] == [
        (546, 815), (631, 994), (546, 775), (415, 765), (719, 839)]
