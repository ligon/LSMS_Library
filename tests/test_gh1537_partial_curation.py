"""Bounded metadata/invented-input controls; no source or Country/Feature API.

Ledger 1537-partial-curation §§2–5. The default/crop boundary test injects the
metadata result to preserve the original guard's df_data_grabber ban; it does
not claim an end-to-end execution of that banned metadata cascade.
"""
from copy import deepcopy
import warnings

import numpy as np
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from lsms_library import local_tools
from lsms_library.countries.Nigeria._ import nigeria
from lsms_library.paths import countries_root
from tests.test_gh1537_aggregate_diagnosis import (
    curation as frozen_curation, prices, relabel, GH587_SEMOVITA_ROW, gh587_semovita, gh587_semovita_cell,
    gh2360_price_items, gh2374_other_crop, r16_ogbono_cell)
from lsms_library.country import (
    LabelAmbiguousError, LabelPassThroughError, LabelPassThroughWarning,
)


ORG = countries_root() / 'Nigeria/_/categorical_mapping.org'
QUARTERS = ('2010Q3', '2011Q1', '2012Q3', '2013Q1',
            '2015Q3', '2016Q1', '2018Q3', '2019Q1')
W5 = ('2023Q3', '2024Q1')
AMBIGUOUS_RICE = ('2011Q1', '2013Q1', '2016Q1', '2019Q1')


@pytest.fixture
def curation(frozen_curation):
    """The frozen table with GH #2360's four price-list items and GH #2374's crop codes."""
    return gh2374_other_crop(gh2360_price_items(frozen_curation))


def _isa_aggregate(curation):
    """Advance the frozen #1537 fixture by exactly the #2654 target changes."""
    restored = {
        'Cassava--roots', 'Fish--fresh', 'Fish--smoked', 'Fish--frozen', 'Fish--dried',
        'Fish--fried', 'Gari--white', 'Gari--yellow', 'Groundnuts (shelled)',
        'Groundnuts (unshelled)', 'Leaves (Cocoyam, Spinach, etc.)',
        'Maize (shelled, off the cob)', 'Maize (shelled, on the cob)',
        'Maize (unshelled, on the cob)', 'Melon (ground)', 'Melon (shelled)',
        'Melon (unshelled)', 'Okra--fresh', 'Okra--dried', 'Rice--imported',
        'Rice--local', 'Yam--roots',
    }
    updates = {
        **{key: key for key in restored},
        **dict.fromkeys(['Goat', 'Mutton'], 'Goat & mutton meat'),
        **dict.fromkeys(['Sachet water', 'Bottled water'], 'Water'),
    }
    result = curation.copy()
    changed = result['Preferred Label'].isin(updates)
    assert set(result.loc[changed, 'Preferred Label']) == set(updates)
    result.loc[changed, 'Aggregate Label'] = result.loc[changed, 'Preferred Label'].map(updates)
    assert (result['Aggregate Label'] != curation['Aggregate Label']).sum() == 48
    return result


def test_actual_parsers_only_add_two_label_rows(curation):
    # Both production Org readers, never an in-memory-only proposal.
    one = local_tools.df_from_orgfile(ORG, name='harmonize_food')
    all_tables = local_tools.all_dfs_from_orgfile(ORG)
    many = all_tables['harmonize_food']
    assert_frame_equal(one, many)
    # The two #1537 label rows, then GH #587's Semovita row (ruling
    # 2026-11-12, "Add a Semovita row"), whose change also names Semovita in
    # code 15's 2012Q3 cell -- the only other cell that differs from baseline
    # -- then #1537's Pepper row (ruling 2026-11-12, "Check codes, then
    # Fresh": every served Pepper row is code 76, Preferred Fresh Pepper).
    assert len(one) == len(curation) + 4
    # GH #2000 appends two codebooks. The four label-only rows still
    # carry no item assignments in either new visit.
    # GH #2325 adds the opt-in Demand Label, checked in its own test.
    demand = one.pop('Demand Label')
    assert demand.astype('string').str.strip().fillna('').ne('').all()
    assert list(one.columns) == [*curation.columns, *W5]
    assert one.iloc[-4:][list(W5)].isna().all().all()
    # Empty numeric cells promote Code to float; every old numeric code is
    # exactly representable, and format_id restores its original spelling.
    # GH #787 R16 (ruling 2026-12-11) changes one more cell, crop 3190's
    # Aggregate Label (Ogbono -> Unground Ogbono). #2654 changes 48 targets.
    pd.testing.assert_frame_equal(
        one.iloc[:-4].drop(columns=['Code', *W5]),
        _isa_aggregate(r16_ogbono_cell(gh587_semovita_cell(curation))).drop(columns='Code'))
    np.testing.assert_array_equal(one['Code'].iloc[:-4], curation['Code'])
    assert one['Code'].iloc[:-4].map(local_tools.format_id).tolist() == (
        curation['Code'].map(local_tools.format_id).tolist())
    pepper = one.iloc[-1:]
    assert pepper['Preferred Label'].tolist() == ['Pepper']
    assert pepper['Aggregate Label'].tolist() == ['Fresh Pepper']
    assert pepper['Code'].isna().all()
    assert (pepper[list(QUARTERS)] == '').all().all()
    # The target bucket already exists: code 76's own Aggregate.
    code76 = pd.to_numeric(curation['Code'], errors='coerce').eq(76)
    assert curation.loc[code76, 'Preferred Label'].tolist() == ['Fresh Pepper']
    assert curation.loc[code76, 'Aggregate Label'].tolist() == ['Fresh Pepper']
    semovita = one.iloc[-2:-1]
    assert semovita['Preferred Label'].tolist() == [GH587_SEMOVITA_ROW['Preferred Label']]
    assert semovita['Aggregate Label'].tolist() == [GH587_SEMOVITA_ROW['Aggregate Label']]
    assert semovita['Code'].isna().all()
    assert (semovita[list(QUARTERS)] == '').all().all()
    assert GH587_SEMOVITA_ROW['Aggregate Label'] in set(curation['Aggregate Label'])
    additions = one.iloc[-4:-2]
    assert additions['Preferred Label'].tolist() == ['Groundnuts', 'Maize (shelled)']
    assert additions['Aggregate Label'].tolist() == ['Groundnuts', 'Maize']
    assert additions['Code'].isna().all()
    assert additions['Code'].map(local_tools.format_id).isna().all()
    assert (additions[list(QUARTERS)] == '').all().all()
    for target in additions['Aggregate Label']:
        assert target in set(curation['Aggregate Label'])
    assert (one['Preferred Label'] == 'Pepper').sum() == 1
    assert 'Pepper' not in set(one['Aggregate Label'])


def test_actual_quarter_maps_warnings_and_missing_codes_equal_baseline(curation, monkeypatch):
    candidate = local_tools.df_from_orgfile(ORG, name='harmonize_food')
    observed = candidate['Code'].iloc[:-4].tolist() + [None, np.nan, pd.NA, '', 99999]
    # The baseline as GH #587 changed it (its one cell and its label row):
    # the #1537 rows (Groundnuts, Maize (shelled) and Pepper) must leave
    # every quarter map exactly as that table gives it.
    baseline_587 = gh587_semovita(curation)
    for quarter in QUARTERS:
        with warnings.catch_warnings(record=True) as current_warnings:
            warnings.simplefilter('always')
            actual = nigeria.harmonized_food_labels(quarter, observed_codes=observed)
        with monkeypatch.context() as scoped:
            scoped.setattr(local_tools, 'df_from_orgfile', lambda *a, **k: baseline_587.copy())
            with warnings.catch_warnings(record=True) as prior_warnings:
                warnings.simplefilter('always')
                expected = nigeria.harmonized_food_labels(quarter, observed_codes=observed)
        with monkeypatch.context() as scoped:
            scoped.setattr(local_tools, 'df_from_orgfile', lambda *a, **k: curation.copy())
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                pure = nigeria.harmonized_food_labels(quarter, observed_codes=observed)
        # GH #587 moves exactly one code of one quarter: 2012Q3 code 15.
        moved = {k: v for k, v in actual.items() if pure.get(k) != v}
        assert set(pure) - set(actual) == set()
        assert moved == ({15: 'Semovita', '15': 'Semovita', '15.0': 'Semovita'}
                         if quarter == '2012Q3' else {})
        assert actual == expected
        assert [(w.category, str(w.message)) for w in current_warnings] == [
            (w.category, str(w.message)) for w in prior_warnings]
        raw = pd.Series([21, 43, 76, 99999, None, np.nan, pd.NA, '', '43.0'], dtype=object)
        pd.testing.assert_series_equal(raw.replace(actual), raw.replace(expected))
    for quarter in W5:
        # The current file supplies both W5 maps. Check the old fixture
        # still declines those visits, and keep the unknown-quarter guard.
        mapping = nigeria.harmonized_food_labels(quarter)
        assert {k for k in mapping if isinstance(k, int)} == {
            int(code) for code, label in zip(candidate.Code, candidate[quarter])
            if pd.notna(code) and pd.notna(label) and str(label).strip() not in ('', '---')
        }
        assert mapping[96] == 'Other meat (excl. poultry)'
        with monkeypatch.context() as scoped:
            scoped.setattr(local_tools, 'df_from_orgfile', lambda *a, **k: baseline_587.copy())
            with pytest.raises(KeyError, match='no quarter codebook'):
                nigeria.harmonized_food_labels(quarter)
    for quarter in ('2023Q1', '2024Q3', 'not-a-quarter'):
        with pytest.raises(KeyError, match='no quarter codebook'):
            nigeria.harmonized_food_labels(quarter)


def test_default_crop_decoder_boundary_skips_actual_parser_blank_keys(curation, monkeypatch):
    # Real parser + actual format_id + unchanged noarg/crop decoder. Only the
    # forbidden metadata IO boundary is injected, not its numeric skip logic.
    candidate = local_tools.df_from_orgfile(ORG, name='harmonize_food')
    results = []
    for table in (curation, candidate):
        raw = pd.Series(table['Preferred Label'].to_numpy(),
                        index=table['Code'].map(local_tools.format_id)).to_dict()
        if table is candidate:
            assert any(pd.isna(key) for key in raw)  # parser null key is retained at this boundary
        with monkeypatch.context() as scoped:
            scoped.setattr(local_tools, 'get_categorical_mapping', lambda **k: raw)
            default = nigeria.harmonized_food_labels()
            assert nigeria._crop_labels() == default
            assert nigeria._crop_labels_from_anywhere() == default
        assert all(type(code) is int for code in default)
        assert None not in default
        results.append(default)
    assert results[0] == results[1]
    # Each possible parser/null-key scalar is skipped by the exact decoder,
    # preserving the source guard instead of invoking df_data_grabber.
    for blank in (None, np.nan, pd.NA, ''):
        with monkeypatch.context() as scoped:
            scoped.setattr(local_tools, 'get_categorical_mapping',
                           lambda **k: {**results[0], blank: 'Never a source code'})
            assert nigeria.harmonized_food_labels() == results[0]
    # Crop / community code-mode consumers map exactly these integer codes.
    codes = pd.Series([1080, 1060, 2140, 12, 21, 43, 76, 99999, None], dtype='Int64')
    pd.testing.assert_series_equal(codes.map(results[0]), codes.map(results[1]))


def test_actual_candidate_labels_preserve_price_grain_payload_and_map_pepper(curation, monkeypatch):
    candidate = local_tools.all_dfs_from_orgfile(ORG)['harmonize_food']
    raw = prices(['Groundnuts', 'Groundnuts (shelled)', 'Maize (shelled)',
                  'Maize (shelled, on the cob)', 'Pepper', None, 17, 'Uncurated'])
    raw['Quantity'] = [1., 2., 3., np.nan, 0., 5., 6., 7.]
    raw['Expenditure'] = [2., 4., 8., 16., np.nan, 0., 32., 64.]
    raw['Quantity_kg'] = [np.nan, 1., 2., 3., 4., 5., 6., 7.]
    before, table_before = deepcopy(raw), deepcopy(candidate)
    for labels in (None, 'Preferred', 'Preferred Label'):
        assert relabel(raw, {'harmonize_food': candidate}, labels) is raw
    with pytest.warns(LabelPassThroughWarning):
        result = relabel(raw, {'harmonize_food': candidate})
    assert result.index.get_level_values('j')[:5].tolist() == [
        'Groundnuts', 'Groundnuts (shelled)', 'Maize', 'Maize (shelled, on the cob)', 'Fresh Pepper']
    assert len(result) == len(raw)
    assert result.index.is_unique
    assert_frame_equal(result.reset_index(drop=True), raw.reset_index(drop=True))
    for level in ('t', 'i', 'u', 's'):
        assert result.index.get_level_values(level).equals(raw.index.get_level_values(level))
    assert result.attrs['opaque'] == raw.attrs['opaque']
    assert result.attrs['id_converted'] is True
    assert result.attrs['labels_unmatched']['examples'] == ['17', 'Uncurated']
    with monkeypatch.context() as scoped:
        scoped.setenv('LSMS_LABELS_STRICT', '1')
        with pytest.raises(LabelPassThroughError, match='Uncurated'):
            relabel(prices(['Uncurated']), {'harmonize_food': candidate})
        # The three covered names no longer produce a strict coverage refusal
        # (GH #1537: Pepper -> Fresh Pepper, ruling 2026-11-12).
        out = relabel(prices(['Groundnuts', 'Maize (shelled)', 'Pepper']),
                      {'harmonize_food': candidate})
        assert out.index.get_level_values('j').tolist() == [
            'Groundnuts', 'Maize', 'Fresh Pepper']
    assert_frame_equal(raw, before)
    assert raw.attrs == before.attrs
    assert_frame_equal(candidate, table_before)


def test_relabel_preserves_prices_even_when_both_pairs_coalesce():
    candidate = local_tools.all_dfs_from_orgfile(ORG)['harmonize_food']
    raw = prices(['Goat', 'Mutton', 'Bottled water', 'Sachet water'])
    result = relabel(raw, {'harmonize_food': candidate})
    assert result.index.get_level_values('j').tolist() == [
        'Goat & mutton meat', 'Goat & mutton meat', 'Water', 'Water']
    assert result.index.duplicated(keep=False).sum() == 4
    assert_frame_equal(result.reset_index(drop=True), raw.reset_index(drop=True))


@pytest.mark.parametrize('labels', AMBIGUOUS_RICE)
def test_harvest_rice_reversal_has_the_same_ambiguity(curation, labels):
    """Both crosswalks refuse the same four raw targets for Rice--local."""
    candidate = local_tools.df_from_orgfile(ORG, name='harmonize_food')
    frame = prices(['Groundnuts', 'Maize (shelled)', 'Pepper', 'Rice--local', None])
    reports = []
    for table in (curation, candidate):
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            with pytest.raises(LabelAmbiguousError) as exc:
                relabel(frame, {'harmonize_food': table}, labels)
        reports.append(exc.value.report)
    assert reports[0] == reports[1]
    report = reports[0]
    assert report['labels'] == labels
    assert report['rows'] == report['n_ambiguous'] == 1
    assert set(report['ambiguous']) == {'Rice--local'}
    assert set(report['ambiguous']['Rice--local']['targets']) == {
        'Rice--local', 'Rice', 'Unshelled Rice(Paddy)', 'Shelled Rice(Milled)',
    }


def test_other_label_routes_do_not_gain_blank_target_mappings(curation):
    candidate = local_tools.df_from_orgfile(ORG, name='harmonize_food')
    for labels in (*QUARTERS, 'Original', 'Code'):
        # Check the remaining foods even on waves where rice would stop the call.
        items = ['Groundnuts', 'Maize (shelled)', 'Pepper']
        if labels not in AMBIGUOUS_RICE:
            items.append('Rice--local')
        frame = prices([*items, None])
        outcomes = []
        for table in (curation, candidate):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter('always')
                try:
                    result = relabel(frame, {'harmonize_food': table}, labels)
                except KeyError as error:
                    outcomes.append(type(error))
                else:
                    outcomes.append(result)
            if table is curation:
                prior_warnings = [(w.category, str(w.message)) for w in caught]
            else:
                assert [(w.category, str(w.message)) for w in caught] == prior_warnings
        if isinstance(outcomes[0], type):
            assert outcomes[0] is outcomes[1]
        else:
            assert_frame_equal(*outcomes)
            assert outcomes[0].attrs == outcomes[1].attrs
