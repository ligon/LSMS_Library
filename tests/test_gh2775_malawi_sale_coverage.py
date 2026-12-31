"""Malawi sale coverage on invented I/Q lines and harvest rows (#2775)."""
from io import BytesIO

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import derivation_records
from tests.test_gh1724_malawi_modern_crop import _with_perennials, modern_crop
from tests.test_malawi_sale_basis import S, U, UNK, _harv, _sale, malawi_mod


WAVE = '2010-11'
CROP = 11
UNIT = 'test-measure'
OTHER = 'alternate-measure'


@pytest.fixture
def mw(malawi_mod, monkeypatch):
    native = malawi_mod._malawi_code_map

    def code_map(name):
        if name == 'harmonize_crop_unit':
            return {1: UNIT, 2: OTHER}
        return native(name)

    monkeypatch.setattr(malawi_mod, '_malawi_code_map', code_map)
    return malawi_mod


def _lines(rows, *, who='alpha', unit=1, form=1):
    return pd.DataFrame(rows, columns=['gate', 'amount', 'cash']).assign(
        hhid=who, code=CROP, unit=unit, form=form)


def _block(mw, lines):
    return mw._sale_block(lines, hhid='hhid', cropcode='code', sold_flag='gate',
                          qty_sold='amount', value_sold='cash', unit_sold='unit', condition='form')


def _crop(who='alpha', *, plot='trial', unit=UNIT, state=S):
    return (who, plot, 'crop', CROP, unit, state, 10)


def _assemble(mw, pieces, harvest=None, **kwargs):
    return mw.assemble_crop_production(WAVE, [_harv(harvest or [_crop()])], pieces, **kwargs)


def _pieces(mw, rows, route):
    if route == 'direct':
        return [_sale([('alpha', CROP, UNIT, S, q, v) for _, q, v in rows])]
    if route == 'module':
        return [_block(mw, _lines(rows))]
    return [_block(mw, _lines([row])) for row in rows]


def test_public_rules_identify_the_price_support_columns(mw):
    entries = derivation_records('Malawi')
    priced = set(mw.SALE_BASIS_PRICED_KEYS) | set(mw.SALE_BASIS_NA_SIDE_KEYS)
    for key in priced | {mw.SALE_BASIS_UNRESOLVED}:
        assert 'Sale_gate=yes' in entries[key].rule
        assert 'Sale_coverage=complete' in entries[key].rule


def test_line_counts_are_aligned_before_both_sums(mw):
    rows = [(1, 2, 7), (1, 2, None), (None, None, 7), (2, None, None), (1, 0, 0)]
    frame = _lines(rows)
    # Distinct native positions can share an index, also between pieces.
    frame.index = [0, 1, 0, 1, 1]
    untouched = frame.copy(deep=True)
    together = _block(mw, frame)
    split = pd.concat([_block(mw, frame.iloc[::2]), _block(mw, frame.iloc[1::2])])
    grouped = mw._group_sales(mw._sale_pieces(split))
    for group in (together, grouped):
        assert len(group) == 1
        assert group.loc[0, ['_sale_both', '_sale_quantity_only', '_sale_value_only',
                             '_sale_blank']].tolist() == [2, 1, 1, 1]
        assert group.loc[0, ['_sale_yes', '_sale_no', '_sale_unknown']].tolist() == [3, 1, 1]
    pd.testing.assert_frame_equal(frame, untouched)


def test_source_repeats_only_count_once_after_the_existing_staging_step(mw):
    lines = _lines([(1, 4, 9)] * 3).assign(note=['one', 'one', 'two'])
    grouped = _block(mw, mw.drop_repeated_records(lines))
    assert grouped.loc[0, '_sale_both'] == 2
    assert grouped.loc[0, ['Quantity_sold', 'Value_sold']].tolist() == [8, 18]


def _answers(row, q, v, coverage, gate):
    for key, expected in (('Quantity_sold', q), ('Value_sold', v),
                          ('Sale_coverage', coverage), ('Sale_gate', gate)):
        if expected is None:
            assert pd.isna(row[key])
        else:
            assert row[key] == expected


@pytest.mark.parametrize('route', ['module', 'split', 'direct'])
@pytest.mark.parametrize('rows,q,v,coverage', [
    ([(1, 4, None)], 4, None, 'quantity_only'),
    ([(1, None, 2500)], None, 2500, 'value_only'),
    ([(1, 4, 0)], 4, 0, 'complete'),
    ([(1, 0, 0)], 0, 0, 'complete'),
    ([(1, 0, None)], 0, None, 'quantity_only'),
    ([(1, 4, 2500), (1, 6, None)], 10, 2500, 'partial'),
    ([(1, 4, 2500), (1, None, 600)], 4, 3100, 'partial'),
    ([(1, 4, None), (1, None, 2500)], 4, 2500, 'disjoint'),
    ([(1, 4, 2500), (1, None, None)], 4, 2500, 'partial'),
    ([(1, 4, 2500), (1, 6, 3750)], 10, 6250, 'complete'),
])
def test_same_or_different_source_lines(mw, route, rows, q, v, coverage):
    out = _assemble(mw, _pieces(mw, rows, route))
    assert len(out) == 1
    _answers(out.iloc[0], q, v, coverage, 'yes' if route != 'direct' else None)
    assert pd.isna(out.iloc[0].Derivation)
    assert not any(col.startswith('_sale_') for col in out)


@pytest.mark.parametrize('rows,q,v,coverage,gate', [
    ([(2, None, None)], 0, 0, 'blank', 'no'),
    ([(2, None, None)] * 2, 0, 0, 'blank', 'no'),
    ([(1, None, None)], None, None, 'blank', 'yes'),
    ([(None, None, None)], None, None, 'blank', 'unknown'),
    ([(2, None, None), (None, None, None)], None, None, 'blank', 'mixed'),
    ([(2, 0, 0)], 0, 0, 'complete', 'no'),
    ([(2, 0, None)], 0, None, 'quantity_only', 'no'),
    ([(2, None, 8)], None, 8, 'value_only', 'no'),
    ([(1, 0, None), (1, None, 0)], 0, 0, 'disjoint', 'yes'),
    ([(99, None, None)], None, None, 'blank', 'unknown'),
    ([(2, 3, 9)], 3, 9, 'complete', 'no'),
    ([(None, 3, 9)], 3, 9, 'complete', 'unknown'),
    ([(1, 3, 9), (2, None, None)], 3, 9, 'partial', 'mixed'),
])
def test_gate_and_amount_are_separate(mw, rows, q, v, coverage, gate):
    pieces = _pieces(mw, rows, 'split')
    out = _assemble(mw, pieces)
    _answers(out.iloc[0], q, v, coverage, gate)
    if len(pieces) > 1:
        pd.testing.assert_frame_equal(out, _assemble(mw, pieces[::-1]))


def test_blank_match_occupies_the_slot_and_farm_row_keeps_own_diagnostics(mw):
    pieces = [_block(mw, _lines([(1, None, None)])),
              _block(mw, _lines([(1, 4, None)], unit=2))]
    for preserve in (False, True):
        out = _assemble(mw, pieces, preserve_attached_sale_masks=preserve).reset_index()
        assert len(out) == 2
        plot = out[out.plot_id != mw.FARM_LEVEL].iloc[0]
        farm = out[out.plot_id == mw.FARM_LEVEL].iloc[0]
        _answers(plot, None, None, 'blank', 'yes')
        _answers(farm, 4, None, 'quantity_only', 'yes')
        assert farm.Unit_sold == OTHER and pd.isna(plot.Unit_sold)
        assert out.Derivation.isna().all()


def test_no_sale_piece_and_null_unit_wildcard(mw):
    _answers(_assemble(mw, []).iloc[0], None, None, None, None)
    pieces = [_block(mw, _lines([(1, None, 7)], unit=None, form=None))]
    out = _assemble(mw, pieces, [_crop(unit=None, state=UNK)])
    _answers(out.iloc[0], None, 7, 'value_only', 'yes')
    assert out.iloc[0].Derivation == mw.SALE_BASIS_WILDCARD


def test_other_unit_placement_and_farm_records_round_trip(mw):
    harvest = [_crop(), _crop('beta', plot='first'), _crop('beta', plot='second')]
    pieces = [_block(mw, _lines([(1, 4, 7), (1, 3, None)], unit=2)),
              _block(mw, _lines([(1, 6, None), (1, None, 11)], who='beta'))]
    out = _assemble(mw, pieces, harvest)
    # No test can rely on attrs or in-memory helper columns.
    out.attrs = {}
    data = BytesIO()
    out.to_parquet(data)
    got = pd.read_parquet(data).reset_index()
    for name in ('Sale_gate', 'Sale_coverage'):
        assert isinstance(got[name].dtype, pd.StringDtype)
    one = got[got.i == 'alpha'].iloc[0]
    _answers(one, 7, 7, 'partial', 'yes')
    assert one.Derivation == mw.SALE_OTHER_UNIT and one.Unit_sold == OTHER
    farm = got[got.plot_id == mw.FARM_LEVEL]
    assert len(farm) == 1
    _answers(farm.iloc[0], 6, 11, 'disjoint', 'yes')
    assert got.Value_sold.sum() == 18
    plots = got[(got.i == 'beta') & (got.plot_id != mw.FARM_LEVEL)]
    assert plots[['Sale_gate', 'Sale_coverage', 'Quantity_sold', 'Value_sold']].isna().all(axis=None)


@pytest.mark.parametrize('gate,rows,eligible', [
    ('yes', [(1, 106)], True),
    ('yes', [(1, 106), (1, 106)], True),
    ('no', [(1, 106)], False),
    ('unknown', [(1, 106)], False),
    (None, [(1, 106)], False),
    ('yes', [(1, 106), (1, None)], False),
    ('yes', [(1, None), (None, 106)], False),
    ('yes', [(1, 106), (None, None)], False),
    ('yes', [(1, 0)], False),
    ('yes', [(0, 106)], False),
])
def test_same_rule_for_price_donor_and_target(mw, gate, rows, eligible):
    # Include exactly the minimum supporters in each state. A separate
    # matching donor changes the pool size. A contradictory target can
    # use that pool only when its own price has full support.
    n = mw.SALE_BASIS_MIN_REFERENCE
    harvest, baseline = [], []
    for state, offset in ((S, 100), (U, 40)):
        for j in range(n):
            who = f'{state}-{j}'
            harvest.append(_crop(who, state=state))
            baseline.append((who, CROP, UNIT, state, 1, offset + j))
    harvest.extend([_crop('donor'), _crop('target')])
    candidates = _sale([(who, CROP, UNIT, state, q, v)
                        for who, state in (('donor', S), ('target', U))
                        for q, v in rows])
    if gate is not None:
        candidates['Sale_gate'] = gate
    sale = pd.concat([_sale(baseline).assign(Sale_gate='yes'), candidates], ignore_index=True)
    _, decisions, attrs = mw._attach_sales(WAVE, mw._consolidate_harvest([_harv(harvest)]), sale)
    assert attrs['sale_basis_ladder']['reference']['sales'] == 2 * n + int(eligible)
    target = decisions.set_index('i').loc['target']
    expected = mw.SALE_BASIS_CONTRADICTION_HARVEST if eligible else mw.SALE_UNRESOLVED
    assert target.outcome == expected
    assert target.Quantity_sold == sum(q for q, _ in rows if q is not None)
    assert target.Value_sold == sum(v for _, v in rows if v is not None)


@pytest.mark.parametrize('dtype', ['object', 'string'])
def test_price_support_handles_readonly_masks_and_nonfinite_amounts(mw, dtype):
    frame = pd.DataFrame({
        'Quantity_sold': [2, 1, np.inf, -1, 0, None, 2, 2],
        'Value_sold': [4, np.inf, 1, 17, 9, 5, None, 3],
    }).astype('Float64').assign(Sale_gate='yes', Sale_coverage='complete')
    frame.loc[7, 'Sale_gate'] = None
    frame = frame.astype({'Sale_gate': dtype, 'Sale_coverage': dtype})
    before = frame.copy(deep=True)
    price = mw._sale_log_price(frame)
    assert price[0] == pytest.approx(np.log(2))
    assert np.isnan(price[1:]).all()
    pd.testing.assert_frame_equal(frame, before)


def test_absent_gate_and_mixed_answers_never_license_a_price(mw):
    pieces = [_sale([('alpha', CROP, UNIT, S, 1, 37)])]
    for extra, gate in (([], None), ([(2, 1, 37)], 'mixed')):
        additions = [_block(mw, _lines([(1, 1, 37)] + extra))] if extra else []
        out = _assemble(mw, pieces + additions)
        assert out.attrs['sale_basis_ladder']['reference']['sales'] == 0
        amount = 3 if extra else 1
        _answers(out.iloc[0], amount, amount * 37, 'complete', gate)


@pytest.mark.parametrize('stated', ['partial', 'disjoint', 'blank', 'quantity_only', 'value_only',
                                    'unrecognized'])
def test_summary_without_line_counts_cannot_be_relabelled_complete(mw, stated):
    piece = _sale([('alpha', CROP, UNIT, S, 4, 15)]).assign(Sale_gate='yes')
    with pytest.raises(ValueError, match='line counts'):
        _assemble(mw, [piece.assign(Sale_coverage=stated)])
    direct = _assemble(mw, [piece.assign(Sale_coverage='complete')])
    _answers(direct.iloc[0], 4, 15, 'complete', 'yes')


def test_grouped_evidence_must_be_intact_and_can_travel_with_direct_input(mw):
    first = _block(mw, _lines([(1, 1, 5), (2, 2, None)]))
    direct = _sale([('alpha', CROP, UNIT, S, 4, 15)]).assign(
        Sale_gate='yes', Sale_coverage='complete')
    out = _assemble(mw, [first, direct])
    _answers(out.iloc[0], 7, 20, 'partial', 'mixed')
    for stripped in (first.drop(columns=['_sale_blank']),
                     first.drop(columns=mw._SALE_COUNTS),
                     first.assign(_sale_value_only=None)):
        with pytest.raises(ValueError, match='line counts'):
            _assemble(mw, [stripped])


def test_modern_rainy_and_perennial_reports_keep_both_indicators(modern_crop):
    files, _, build = modern_crop
    _with_perennials(files)
    rows = build().reset_index()
    q, v = rows.Quantity_sold, rows.Value_sold
    sold = q.gt(0).fillna(False) | v.gt(0).fillna(False)
    assert rows.loc[~sold, ['Sale_gate', 'Sale_coverage']].isna().all(axis=None)
    assert rows.loc[sold, 'Sale_gate'].eq('yes').fillna(False).all()
    coverage = pd.Series('complete', index=rows.index, dtype='string')
    coverage.loc[q.isna()] = 'value_only'
    coverage.loc[v.isna()] = 'quantity_only'
    pd.testing.assert_series_equal(
        rows.Sale_coverage, coverage.where(sold), check_names=False)
    assert sold[rows.plot_id.eq('Farm-level')].any()
    assert sold[rows.plot_id.ne('Farm-level')].any()
