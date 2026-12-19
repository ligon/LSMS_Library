"""Generated guards on land admission, not a change in plot conventions."""
from copy import deepcopy
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import PlotGrainMismatchWarning, harvest_kg, yield_kg


def _operands(crop, area):
    cp = pd.DataFrame(crop, columns=['t', 'i', 'plot_id', 'Quantity'])
    cp = cp.assign(j='Maize', u='Kg').set_index(['t', 'i', 'plot_id', 'j', 'u'])
    pf = pd.DataFrame(area, columns=['t', 'i', 'plot_id', 'Area']).set_index(['t', 'i', 'plot_id'])
    return cp, pf


def _run(cp, pf, **kwargs):
    copies = [frame.copy(deep=True) for frame in (cp, pf)]
    attrs = [deepcopy(frame.attrs) for frame in (cp, pf)]
    with warnings.catch_warnings(record=True) as found:
        warnings.simplefilter('always')
        got = yield_kg(cp, pf, **kwargs)
    for frame, copy, metadata in zip((cp, pf), copies, attrs):
        pd.testing.assert_frame_equal(frame, copy, check_exact=True)
        assert frame.attrs == metadata
    emitted = [str(w.message) for w in found if issubclass(w.category, PlotGrainMismatchWarning)]
    return got, emitted


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('provenance', ['anonymous', 'paired', 'pooled', 'legacy_area'])
def test_structural_farm_total_cannot_hide_lost_plot_wave(on, provenance):
    cp, pf = _operands(
        [('w1', 'house', '1', 10.), ('w2', 'house', '2', 15.), ('w2', 'house', 'Farm-level', 6.)],
        [('w1', 'house', '1', 2.), ('w2', 'house', '3', 2.), ('w2', 'house', 'Farm-level', 3.)],
    )
    if provenance == 'paired':
        cp.attrs['country'] = pf.attrs['country'] = 'Mali'
    elif provenance == 'pooled':
        cp, pf = (pd.concat({'Mali': frame}, names=['country']) for frame in (cp, pf))
    elif provenance == 'legacy_area':
        pf = pf.rename_axis(index={'plot_id': 'plot'})
    before_kg = harvest_kg(cp)
    assert 'Farm-level' in before_kg.index.get_level_values('plot_id')
    got, emitted = _run(cp, pf, on=on)
    assert len(got) == 1 and got.Yield_kg.tolist() == [5.]
    assert len(emitted) == 1 and 'w2' in emitted[0] and 'Farm-level' not in emitted[0]
    pd.testing.assert_frame_equal(harvest_kg(cp), before_kg, check_exact=True)


def test_unidentified_area_cannot_match_an_ordinary_key_via_underscore_cut():
    cp, pf = _operands([('w1', 'house', 'unknown', 10.)],
                       [('w1', 'house', 'unknown_plot', 2.)])
    got, emitted = _run(cp, pf, on='parcel')
    assert got.empty and not emitted


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('bad', ['inf', 'text_inf', 'mixed', 'overflow'])
def test_unmeasurable_area_sum_is_not_zero_yield(on, bad):
    cp, pf = _operands([('w1','house','1',10.), ('w1','house','2',12.)],
                       [('w1','house','1',2.), ('w1','house','2',2.)])
    row = ('w1', 'house', '2')
    if bad == 'text_inf':
        pf['Area'] = pf.Area.astype('string')
        pf.loc[row, 'Area'] = 'inf'
    elif bad == 'mixed':
        extra = pf.loc[[row]].copy()
        pf.loc[row, 'Area'] = np.inf
        pf = pd.concat([pf, extra])
    elif bad == 'overflow':
        pf.loc[row, 'Area'] = 1e308
        pf = pd.concat([pf, pf.loc[[row]]])
    else:
        pf.loc[row, 'Area'] = np.inf
    got, emitted = _run(cp, pf, on=on)
    assert got.Yield_kg.tolist() == [5.]
    assert not emitted
    assert got.index.get_level_values(-1).tolist() == ['1']


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('farm_sides', ['crop', 'area', 'both'])
def test_structural_empty_keeps_shape(on, farm_sides):
    cp_plot = '1' if farm_sides == 'area' else 'Farm-level'
    pf_plot = '1' if farm_sides == 'crop' else 'Farm-level'
    cp, pf = _operands([('w1', 'house', cp_plot, 10.)], [('w1', 'house', pf_plot, 2.)])
    got, emitted = _run(cp, pf, on=on)
    assert got.empty and not emitted
    assert got.index.names == ['t', 'i', 'plot_id' if on == 'plot' else 'parcel']
    assert list(got) == ['Yield_kg']


def test_round_move_keeps_existing_collision_validation_and_does_not_join_household():
    cp, pf = _operands([('2011Q1', 'house', '1', 10.), ('2011Q1', 'house', 'Farm-level', 6.)],
                       [('2010Q3', 'house', '1', 2.), ('2010Q3', 'house', 'Farm-level', 3.)])
    got, emitted = _run(cp, pf, area_t={'2010Q3': '2011Q1'})
    assert got.Yield_kg.tolist() == [5.] and not emitted
    _, extra = _operands([], [('2011Q1', 'house', 'Farm-level', 4.)])
    with pytest.raises(ValueError, match='already'):
        yield_kg(cp, pd.concat([pf, extra]), area_t={'2010Q3': '2011Q1'})


def test_survey_kilogram_disclosure_is_captured_before_admitting_land():
    cp, pf = _operands([('w1', 'house', '1', 10.), ('w1', 'house', 'Farm-level', 6.)],
                       [('w1', 'house', '1', 2.), ('w1', 'house', 'Farm-level', 3.)])
    cp['Quantity_kg'] = [np.nan, 17.]
    before = harvest_kg(cp)
    got, messages = _run(cp, pf, on='plot')
    assert got.Yield_kg.tolist() == [5.] and not messages
    for key in ('survey_kg_rows_by_wave', 'survey_kg_off_label'):
        assert got.attrs[key] == before.attrs[key]
    assert before.attrs['survey_kg_rows_by_wave'] == {'w1': 1}
