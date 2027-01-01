"""Source-grain screens of EHCVM section 7B and the unit-weight table.

Issues 2130 (a sack count equal to the sack's printed kilograms), 2131 (a
unit-weight cell holding several scales), 2132 (bone-in against boneless meat
units) and 2135 (last purchases at XOF 1 or less per unit).  Each screen flags
and never changes a value; the synthetic tests pin the rules, the cache-gated
ones the counts the issues report.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library.food_audit import (
    LastPurchaseScreen, SECTION_7B_COLUMNS, screen_last_purchases, unit_weight_spread)

LABELS = {100: 'Kg', 101: 'Litre', 104: 'Avec os au tas', 129: 'Paquet', 136: 'Sac (25 Kg)',
          138: 'Sac (50 Kg)', 139: 'Sachet', 141: 'Sans os au tas', 150: 'Sachet (1 kg)',
          160: 'Bouteille de 5L'}
SIZES = {0: 'Taille unique', 1: 'Petit', 2: 'Moyen', 3: 'Grand'}


def _row(menage, product, *, cons=(100, 0), last=(100, 0), count=1.0, bill=440.0,
         recency=1, qty=5.0, produced=0.0, gift=0.0, grappe=1, vague=1):
    return {'vague': vague, 'grappe': grappe, 'menage': menage, 's07bq01': product,
            's07bq03a': qty, 's07bq03b': cons[0], 's07bq03c': cons[1], 's07bq04': produced,
            's07bq05': gift, 's07bq06': recency, 's07bq07a': count, 's07bq07b': last[0],
            's07bq07c': last[1], 's07bq08': bill}


def _frame():
    rows = [
        # 0: two rice sacks priced as 25 kg each would be 880 FCFA/kg: not flagged.
        _row(1, 3, last=(136, 0), count=2, bill=22_000),
        # 1: "25" sacks of 25 kg for 11,000: the count equals the marking.
        _row(2, 3, last=(136, 0), count=25, bill=11_000),
        # 2-3: two other households of the cluster buy rice by the kg.
        _row(3, 3, count=2, bill=880), _row(4, 3, count=1, bill=460),
        # 4: the flagged household's own kg purchase of rice is not its own peer.
        _row(2, 3, count=1, bill=1_000, cons=(129, 0)),
        # 5: a kg purchase in another cluster is not a peer either.
        _row(5, 3, count=1, bill=5_000, grappe=2),
        # 6: one packet of 1 kg is not screened.
        _row(6, 7, last=(150, 0), count=1, bill=500),
        # 7: no last purchase.
        _row(7, 3, last=(136, 0), count=np.nan, bill=np.nan),
        # 8: 40 sachets for 10 FCFA.
        _row(8, 9, cons=(139, 1), last=(139, 1), count=40, bill=10),
        # 9: a heap of boneless meat priced for a heap of bone-in.
        _row(9, 11, cons=(104, 0), last=(141, 0), count=1, bill=1_500),
        # 10: the same switch with no paid last purchase is not judged.
        _row(10, 11, cons=(104, 0), last=(141, 0), count=0, bill=0),
        # 11: bone-in by the kg against boneless by the heap.
        _row(11, 11, cons=(140, 0), last=(104, 0), count=1, bill=1_500),
    ]
    # 12-23: a medium-packet cell of twelve recent reports, eleven at 200, one at 10,000.
    rows += [_row(20 + k, 16, cons=(129, 2), last=(129, 2), bill=200, grappe=3)
             for k in range(11)]
    rows += [_row(40, 16, cons=(129, 1), last=(129, 2), bill=10_000, grappe=3)]
    rows += [
        # 24: exactly XOF 1 per sachet is at most XOF 1.
        _row(41, 9, cons=(139, 1), last=(139, 1), count=10, bill=10),
        # 25: the same unit code in another size is another unit.
        _row(42, 9, cons=(139, 1), last=(139, 2), count=1, bill=50),
        # 26: the same unit, paid, but nothing left to buy after own production.
        _row(43, 3, qty=2, produced=2, count=1, bill=450, grappe=4),
        # 27: "5" bottles of 5 litres; 28 a litre bought by another household of
        # the cluster, 29 a kilogram, which is no peer of a volume.
        _row(50, 12, last=(160, 0), count=5, bill=5_000, grappe=5),
        _row(51, 12, last=(101, 0), count=1, bill=1_000, grappe=5),
        _row(52, 12, last=(100, 0), count=1, bill=9_999, grappe=5),
    ]
    # 30-40: the large-packet cell of the same product: eleven reports at 5,000.
    rows += [_row(60 + k, 16, cons=(129, 3), last=(129, 3), bill=5_000, grappe=6)
             for k in range(11)]
    rows += [
        # 41: a kg purchase of rice in row 1's cluster that is NOT recent (bought
        # over 30 days ago): no peer.  As a peer it would move row 1's
        # peer_measure_price from 450 to 460 and its peer_households to 3.
        _row(12, 3, count=1, bill=100_000, recency=4),
        # 42: a recent kg purchase of rice in that cluster, but in a size: no
        # peer either (the kilogram peer is size-free).
        _row(13, 3, last=(100, 2), count=1, bill=100_000),
        # 43: a paid large-packet report above XOF 1 that is NOT recent: no
        # reference for its cell, which keeps eleven reports (issue 2150, N1).
        _row(71, 16, cons=(129, 3), last=(129, 3), bill=5_000, grappe=6, recency=4),
    ]
    return pd.DataFrame(rows)


def _labels(frame):
    """The frame's unit answers as the build reads them: text."""
    units = {c: frame[c].map(LABELS) for c in ('s07bq03b', 's07bq07b')}
    sizes = {c: frame[c].map(SIZES) for c in ('s07bq03c', 's07bq07c')}
    return pd.DataFrame({**units, **sizes}, index=frame.index)


def _synthetic(frame=None, **kwargs):
    frame = _frame() if frame is None else frame
    return screen_last_purchases(frame, _labels(frame), **kwargs)


@pytest.fixture
def screened():
    frame = _frame()
    labels = _labels(frame)
    before, before_labels = frame.copy(deep=True), labels.copy(deep=True)
    out = screen_last_purchases(frame, labels)
    pd.testing.assert_frame_equal(frame, before, check_exact=True)
    pd.testing.assert_frame_equal(labels, before_labels, check_exact=True)
    return frame, out


def test_the_input_is_returned_row_for_row(screened):
    frame, out = screened
    assert isinstance(out, LastPurchaseScreen)
    assert out.rows.index.equals(frame.index)
    pd.testing.assert_frame_equal(out.rows[frame.columns], frame, check_exact=True)
    assert out.rows.purchased_remainder.tolist()[:2] == [5.0, 5.0]
    assert out.rows.valued_876.tolist()[:4] == [False, False, True, True]


def test_valued_876_needs_a_remainder_and_the_same_unit_and_size(screened):
    _, out = screened
    r = out.rows
    # 25: same code, other size.  26: same unit, paid, no remainder.
    assert not r.same_code[25] and not r.same_unit[25] and not r.valued_876[25]
    assert r.same_unit[26] and r.paid[26] and r.purchased_remainder[26] == 0
    assert not r.valued_876[26]


def test_valued_876_follows_the_labels_the_build_compares():
    """Equal codes under labels that fold differently are two units to #876."""
    frame = _frame()
    labels = _labels(frame)
    labels.loc[2, 's07bq07b'] = 'Kilogramme'
    r = screen_last_purchases(frame, labels).rows
    assert r.same_code[2] and not r.same_unit[2] and not r.valued_876[2]
    assert r.valued_876[3]
    # A spelling the fold absorbs is still the same unit.
    labels.loc[2, 's07bq07b'] = ' KG. '
    assert screen_last_purchases(frame, labels).rows.valued_876[2]


def test_a_count_equal_to_the_marking_is_set_beside_its_peers(screened):
    _, out = screened
    r = out.rows
    flag = r.count_equals_marking
    assert flag.tolist()[:2] == [False, True]
    assert pd.isna(flag[6]) and pd.isna(flag[7]) and pd.isna(flag[2])
    hit = r.loc[1]
    assert hit.package_dimension == 'mass' and hit.package_measure == 25
    assert hit.measure_price_as_recorded == pytest.approx(11_000 / 625)
    assert hit.measure_price_if_count_is_measure == pytest.approx(440)
    # Peers: households 3 and 4 of the same vague, grappe and product, by the kg.
    assert hit.peer_measure_price == pytest.approx(450)
    assert hit.peer_households == 2
    assert pd.isna(r.peer_households[0]) and np.isnan(r.peer_measure_price[0])


def test_peers_and_references_are_recent_and_peers_size_free(screened):
    """Issue 2150, N1: the three terms no test held.  A peer kg purchase must
    be recent and size-free (food_audit.py, ``eligible``); a reference for
    ``cell_unit_value`` must be recent (``reference``)."""
    _, out = screened
    r = out.rows
    assert r.paid[41] and not r.recent[41]
    assert r.paid[42] and r.recent[42] and r.s07bq07c[42] == 2
    hit = r.loc[1]
    assert hit.peer_measure_price == pytest.approx(450) and hit.peer_households == 2
    assert r.paid[43] and not r.recent[43]
    assert r.cell_reports[43] == 11 and r.cell_unit_value[43] == 5_000


def test_a_volume_marking_is_compared_with_litres(screened):
    _, out = screened
    hit = out.rows.loc[27]
    assert bool(hit.count_equals_marking)
    assert hit.package_dimension == 'volume' and hit.package_measure == 5
    assert hit.measure_price_as_recorded == pytest.approx(200)
    assert hit.measure_price_if_count_is_measure == pytest.approx(1_000)
    assert hit.peer_measure_price == pytest.approx(1_000) and hit.peer_households == 1


def test_a_low_unit_value_is_flagged_and_compared_with_its_cell(screened):
    _, out = screened
    r = out.rows
    assert r[r.low_unit_value.fillna(False)].index.tolist() == [8, 24]
    assert r.unit_value[8] == 0.25 and r.unit_value[24] == 1.0
    assert pd.isna(r.low_unit_value[7]) and pd.isna(r.low_unit_value[10])
    # Its own cell has no report above XOF 1, so there is no reference.
    assert r.cell_reports[8] == 0 and np.isnan(r.cell_unit_value[8])
    stricter = _synthetic(max_unit_value=0.2).rows.low_unit_value
    assert not stricter[8] and not stricter[24]


def test_a_high_unit_value_needs_a_supported_cell_of_its_own_size(screened):
    _, out = screened
    r = out.rows
    medium = (r.s07bq01 == 16) & (r.s07bq07c == 2)
    large = (r.s07bq01 == 16) & (r.s07bq07c == 3)
    assert r.cell_unit_value[medium].eq(200).all() and r.cell_reports[medium].eq(12).all()
    assert r.cell_unit_value[large].eq(5_000).all() and r.cell_reports[large].eq(11).all()
    # Pooled with the large packets, the 10,000 bill would look ordinary.
    assert r.high_unit_value[medium].tolist() == [False] * 11 + [True]
    assert not r.high_unit_value[large].any()
    assert pd.isna(r.high_unit_value[0])            # a cell of two reports
    sparse = _synthetic(min_reports=13).rows
    assert sparse.high_unit_value[medium].isna().all()
    assert not _synthetic(multiple=60).rows.high_unit_value[medium].any()


def test_bone_in_against_boneless_in_either_direction(screened):
    _, out = screened
    r = out.rows
    assert bool(r.cut_switch[9]) and bool(r.both_heaps[9])
    assert bool(r.cut_switch[11]) and not bool(r.both_heaps[11])
    assert pd.isna(r.cut_switch[10])
    assert not r.cut_switch[[0, 1, 2, 8]].any()
    assert not r.valued_876[[9, 11]].any()


def test_the_summary_counts_each_flag_and_what_it_judged(screened):
    _, out = screened
    s = out.summary.set_index('flag')
    paid = int(out.rows.paid.sum())
    assert s.loc['count_equals_marking', ['judged', 'rows', 'households']].tolist() == [3, 2, 2]
    assert s.loc['low_unit_value', ['judged', 'rows']].tolist() == [paid, 2]
    # 12 medium and 12 large packets in a supported cell (row 43 is judged
    # against the large cell, though it is no reference for it).
    assert s.loc['high_unit_value', ['judged', 'rows']].tolist() == [24, 1]
    assert s.loc['cut_switch', ['rows', 'with_remainder', 'valued_876']].tolist() == [2, 2, 0]
    assert s.loc['both_heaps', 'rows'] == 1
    # Nothing marked in a printed measure: nothing judged, which is not "none found".
    frame = _frame()
    frame['s07bq07b'] = frame['s07bq07b'].replace({136: 129, 160: 129})
    none = _synthetic(frame).summary.set_index('flag').loc['count_equals_marking']
    assert none.judged == 0 and none.rows == 0


def test_bad_arguments_are_refused():
    frame = _frame()
    with pytest.raises(KeyError):
        screen_last_purchases(frame.drop(columns='s07bq06'), _labels(frame))
    with pytest.raises(ValueError, match='unit labels'):
        screen_last_purchases(frame, None)
    with pytest.raises(TypeError):
        screen_last_purchases(frame)                                    # noqa
    with pytest.raises(KeyError):
        screen_last_purchases(frame, _labels(frame).drop(columns='s07bq07c'))
    with pytest.raises(ValueError, match='row for row'):
        screen_last_purchases(frame, _labels(frame).iloc[1:])
    # A file read with its labels in place of its codes.
    read_with_labels = frame.assign(s07bq07b=_labels(frame)['s07bq07b'])
    with pytest.raises(ValueError, match='convert_categoricals=False'):
        screen_last_purchases(read_with_labels, _labels(frame))
    # Codes passed where the labels belong.
    with pytest.raises(ValueError, match='holds no text'):
        screen_last_purchases(frame, frame[['s07bq03b', 's07bq03c', 's07bq07b', 's07bq07c']])
    for kwargs in ({'max_unit_value': 0}, {'max_unit_value': np.inf}, {'multiple': 1},
                   {'min_reports': 0}, {'min_reports': 2.5}, {'min_reports': True}):
        with pytest.raises(ValueError):
            _synthetic(**kwargs)
    assert set(SECTION_7B_COLUMNS) <= set(frame.columns)


def _section_7b_waves():
    """``(country, wave)`` of every EHCVM wave whose food_acquired reads a
    section 7B file, found from the config tree alone."""
    from lsms_library.ehcvm import EHCVM_COUNTRIES
    from lsms_library.paths import countries_root

    out = []
    for country in EHCVM_COUNTRIES:
        for info in sorted((countries_root() / country).glob('*/_/data_info.yml')):
            if 's07b_' in info.read_text(encoding='utf-8'):
                out.append((country, info.parent.parent.name))
    return out


@pytest.mark.parametrize('country,wave', _section_7b_waves())
def test_section_7b_unit_bindings_are_the_plain_columns(country, wave):
    """Issue 2150, N2: ``section_7b_unit_labels`` replays only the formatter step
    of the build's column mapping, so it agrees with the build only while each
    unit myvar is bound to its own column by a plain string: no inline
    ``mapping:`` dict, no categorical-table list, no other column.  A file entry
    may override index variables, never these."""
    from lsms_library.country import Country
    from lsms_library.food_audit import UNIT_LABEL_COLUMNS, _section_7b_files

    assert _section_7b_files(country, wave), (country, wave)
    spec = Country(country)[wave].resources['food_acquired']
    myvars = spec['myvars']
    for column, myvar in UNIT_LABEL_COLUMNS.items():
        assert myvars.get(myvar) == column, (country, wave, myvar, myvars.get(myvar))
        assert myvar not in (spec.get('idxvars') or {}), (country, wave, myvar)
    files = spec['file'] if isinstance(spec['file'], list) else [spec['file']]
    for entry in files:
        if isinstance(entry, dict):
            for override in entry.values():
                assert not set(UNIT_LABEL_COLUMNS.values()) & set(override or {}), (
                    country, wave, entry)


def test_section_7b_waves_cover_every_ehcvm_country():
    assert {c for c, _ in _section_7b_waves()} >= {
        'Benin', 'Burkina_Faso', 'CotedIvoire', 'Guinea-Bissau', 'Mali', 'Niger',
        'Senegal', 'Togo'}
    assert len(_section_7b_waves()) == 16


def _table():
    rows = []
    for stratum in (1, 2, 3):
        rows += [(stratum, 20, 129, 1, 200.0), (stratum, 20, 129, 3, 4_500.0)]
    # The medium cell: 200 g in two strata, 7 kg in the third.
    rows += [(1, 20, 129, 2, 200.0), (2, 20, 129, 2, 250.0), (3, 20, 129, 2, 7_000.0)]
    rows += [(1, 21, 129, 1, 300.0), (1, 21, 129, 2, 250.0), (1, 21, 129, 3, 0.0)]
    return pd.DataFrame(rows, columns=['strate', 'codpr', 'uniteID', 'tailleID', 'poids_moyen'])


def test_a_unit_weight_cell_with_several_scales():
    from lsms_library.ehcvm import nsu_unit_weights

    table = _table()
    before = table.copy(deep=True)
    out = unit_weight_spread(table, product='codpr', unit='uniteID', size='tailleID',
                             weight='poids_moyen', stratum='strate')
    pd.testing.assert_frame_equal(table, before, check_exact=True)
    medium = out.loc[(20, 129, 2)]
    assert medium.rows == 3 and medium.min_g == 200 and medium.max_g == 7_000
    assert medium.median_g == 250 and medium.over_1kg == 1
    assert medium.scale_ratio == pytest.approx(35) and bool(medium.several_scales)
    assert medium.served_kg == pytest.approx(0.25)
    assert medium.strata_medium_over_large == 1
    assert not out.loc[(20, 129, 1), 'several_scales']
    assert out.loc[(20, 129, 1), 'size_order'] == 'ordered'
    # A zero weight is not a weighing, so product 21 has two sizes, inverted.
    assert (21, 129, 3) not in out.index
    assert out.loc[(21, 129, 1), 'size_order'] == 'inverted'
    served = nsu_unit_weights(table, product='codpr', unit='uniteID', size='tailleID',
                              weight='poids_moyen')
    pd.testing.assert_series_equal(out.served_kg, served.reindex(out.index), check_names=False)
    with pytest.raises(ValueError):
        unit_weight_spread(table, product='codpr', unit='uniteID', size='tailleID',
                           weight='poids_moyen', min_ratio=1)


def test_a_unit_weight_table_with_years_is_read_at_its_latest_year():
    """Niger's table weighs some cells in two years; the hook reads the latest."""
    rows = [(2018, 20, 129, 1, 100.0), (2018, 20, 129, 1, 120.0), (2018, 20, 129, 1, 9_000.0),
            (2021, 20, 129, 1, 400.0), (2021, 20, 129, 1, 500.0),
            # A cell weighed in 2018 only keeps its 2018 rows.
            (2018, 20, 129, 2, 700.0), (2018, 20, 129, 2, 800.0), (2018, 20, 129, 2, 900.0)]
    table = pd.DataFrame(rows, columns=['annee', 'codpr', 'uniteID', 'tailleID', 'poids'])
    out = unit_weight_spread(table, product='codpr', unit='uniteID', size='tailleID',
                             weight='poids', year='annee')
    small, medium = out.loc[(20, 129, 1)], out.loc[(20, 129, 2)]
    assert small.rows == 2 and small.min_g == 400 and small.max_g == 500
    assert small.median_g == 450 and small.served_kg == pytest.approx(0.45)
    assert not small.several_scales and small.over_1kg == 0
    assert medium.rows == 3 and medium.median_g == 800
    assert medium.served_kg == pytest.approx(0.8)
    every_year = unit_weight_spread(table, product='codpr', unit='uniteID', size='tailleID',
                                    weight='poids')
    assert every_year.loc[(20, 129, 1), 'rows'] == 5
    assert bool(every_year.loc[(20, 129, 1), 'several_scales'])

# ---------------------------------------------------------------------------
# The issues' counts, from the raw files (cache-gated)
# ---------------------------------------------------------------------------

def _screen(country, wave):
    import warnings
    from lsms_library.food_audit import last_purchase_screen
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return last_purchase_screen(country, waves=[wave])


@pytest.fixture(scope='module')
def burkina_2021():
    return _screen('Burkina_Faso', '2021-22')


@pytest.mark.requires_s3
# nightly: a snapshot of what the food_audit screens count on the released files; the screens flag
# and never change a served value. Per pull request the screens' rules are tested on invented rows
# above, and on held files by the three rule tests at the end of this file (test_valued_876_...,
# test_niger_unit_weights_...). No pull-request test repeats these counts.
@pytest.mark.nightly
def test_issue_2130_counts(burkina_2021):
    r = burkina_2021.rows
    sack = (r.count_equals_marking.fillna(False) & (r.s07bq01 == 3) & r.recent
            & (r.s07bq03b == 100) & (r.s07bq03c == 0) & (r.purchased_remainder > 0)
            & r.s07bq07b.isin([136, 138]) & (r.s07bq07c == 0))
    x = r[sack]
    assert x.groupby('component').size().to_dict() == {'Panel': 8, 'Cross_Section': 6}
    assert x.groupby(['component', 'vague', 'grappe']).ngroups == 14
    assert not x.valued_876.any() and x.peer_households.min() >= 1
    as_sack = x.measure_price_as_recorded / x.peer_measure_price
    as_kg = x.measure_price_if_count_is_measure / x.peer_measure_price
    assert (as_sack < 0.1).all() and as_kg.between(0.8, 1.25).all()
    three = x.peer_households >= 3
    assert {136: 5, 138: 2} == {u: int(three[x.s07bq07b == u].sum()) for u in (136, 138)}
    # The rice kg peers: 2,940, of which one is a #2054 panel bill of 9,999.
    rice_kg = r.paid & r.recent & (r.s07bq01 == 3) & (r.s07bq07b == 100) & (r.s07bq07c == 0)
    assert int(rice_kg.sum()) == 2_940 and int((rice_kg & (r.s07bq08 == 9_999)).sum()) == 1


@pytest.mark.requires_s3
# nightly: a count snapshot, as test_issue_2130_counts above.
@pytest.mark.nightly
def test_issue_2135_counts(burkina_2021):
    r = burkina_2021.rows
    by = burkina_2021.summary.set_index(['component', 'flag'])['rows']
    assert by[('Panel', 'low_unit_value')] == 0
    low = r[r.low_unit_value.fillna(False)]
    assert len(low) == 260 and set(low.component) == {'Cross_Section'}
    assert low[['grappe', 'menage']].drop_duplicates().shape[0] == 244
    assert low.grappe.nunique() == 146 and low.s07bq01.nunique() == 17
    assert low.vague.value_counts().to_dict() == {1: 162, 2: 98}
    assert int(r.loc[r.component == 'Cross_Section', 'paid'].sum()) == 108_453
    assert int(r.loc[r.component == 'Panel', 'paid'].sum()) == 50_270
    rem = low[low.purchased_remainder > 0]
    assert len(rem) == 258 and int(rem.valued_876.sum()) == 253
    assert int((rem.unit_value < 1).sum()) == 218
    assert rem.s07bq07a.median() == 25 and rem.s07bq08.median() == 10
    assert rem.unit_value.median() == 0.5
    valued = rem[rem.valued_876]
    assert (valued.purchased_remainder * valued.s07bq08 / valued.s07bq07a).sum() == pytest.approx(2_594.80)


@pytest.mark.requires_s3
# nightly: a count snapshot, as test_issue_2130_counts above.
@pytest.mark.nightly
def test_issue_2131_counts():
    import warnings
    from lsms_library.food_audit import ehcvm_unit_weight_spread
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        spread = ehcvm_unit_weight_spread('Burkina_Faso')
    medium = spread.loc[(20, 129, 2)]
    assert medium.rows == 26 and medium.min_g == 200 and medium.max_g == 10_000
    assert medium.median_g == 225.25 and medium.q25_g == 200 and medium.q75_g == 7_281.25
    assert medium.over_1kg == 9 and bool(medium.several_scales)
    assert medium.served_kg == pytest.approx(0.22525)
    assert medium.strata_medium_over_large == 5
    assert spread.loc[(20, 129, 1), 'median_g'] == 200
    assert len(spread) == 1_266 and int(spread.several_scales.sum()) == 130
    keys = spread.reset_index().drop_duplicates(['product', 'unit'])
    assert len(keys) == 655 and int(keys.size_order.notna().sum()) == 323
    assert int((keys.size_order == 'inverted').sum()) == 56

    r = _screen('Burkina_Faso', '2018-19').rows
    medium_buy = (r.s07bq01 == 16) & (r.s07bq07b == 129) & (r.s07bq07c == 2) & r.recent & r.paid
    target = medium_buy & (r.s07bq03b == 129) & (r.s07bq03c == 1) & (r.purchased_remainder > 0)
    assert int(r.paid.sum()) == 97_966                  # no 2018-19 line is flagged low
    assert int(medium_buy.sum()) == 412 and int(target.sum()) == 7
    assert r.loc[target, 'unit_value'].min() == 3_250 and r.loc[target, 'unit_value'].max() == 11_000
    assert r.loc[medium_buy & ~target, 'unit_value'].median() == 200
    assert r.loc[target, 'high_unit_value'].all() and not r.loc[target, 'valued_876'].any()


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, wave, switches, heaps', [
    ('Burkina_Faso', '2018-19', 0, 0), ('Burkina_Faso', '2021-22', 2, 0),
    ('Mali', '2018-19', 33, 11), ('Mali', '2021-22', 21, 1),
    ('Niger', '2018-19', 0, 0), ('Niger', '2021-22', 2, 1)])
# nightly: a count snapshot, as test_issue_2130_counts above.
@pytest.mark.nightly
def test_issue_2132_counts(country, wave, switches, heaps):
    r = _screen(country, wave).rows
    hit = r.cut_switch.fillna(False) & (r.purchased_remainder > 0)
    assert int(hit.sum()) == switches
    assert int((hit & r.both_heaps.fillna(False)).sum()) == heaps
    assert not r.loc[hit, 'valued_876'].any()


# Every EHCVM section 7B file: (lines count_equals_marking could judge,
# [(flagged, of which #876 values) for each flag in FLAGS]).  The table in
# Burkina_Faso/_/CONTENTS.org (2026-12-17, "Section 7B screens").
FLAGS = ('count_equals_marking', 'low_unit_value', 'high_unit_value', 'cut_switch', 'both_heaps')
TABLE = {
    ('Benin', '2018-19', ''): (255, [(16, 0), (2, 2), (234, 182), (4, 0), (1, 0)]),
    ('Benin', '2021-22', ''): (655, [(8, 0), (0, 0), (11, 11), (3, 0), (1, 0)]),
    ('Burkina_Faso', '2018-19', ''): (142, [(0, 0), (0, 0), (504, 460), (0, 0), (0, 0)]),
    ('Burkina_Faso', '2021-22', 'Panel'): (336, [(19, 0), (0, 0), (34, 24), (0, 0), (0, 0)]),
    ('Burkina_Faso', '2021-22', 'Cross_Section'): (721, [(8, 0), (260, 253), (49, 30), (2, 0), (0, 0)]),
    ('CotedIvoire', '2018-19', 'Menage'): (1586, [(2, 1), (0, 0), (274, 201), (37, 0), (7, 0)]),
    ('CotedIvoire', '2021-22', ''): (2520, [(112, 10), (0, 0), (488, 368), (21, 0), (3, 0)]),
    ('Guinea-Bissau', '2018-19', ''): (0, [(0, 0), (1, 0), (90, 6), (0, 0), (0, 0)]),
    ('Guinea-Bissau', '2021-22', ''): (2, [(0, 0), (2, 1), (67, 42), (0, 0), (0, 0)]),
    ('Mali', '2018-19', ''): (2208, [(1, 0), (3, 2), (412, 232), (38, 0), (13, 0)]),
    ('Mali', '2021-22', ''): (551, [(1, 1), (0, 0), (14, 9), (23, 0), (2, 0)]),
    ('Niger', '2018-19', ''): (1809, [(7, 0), (0, 0), (182, 95), (0, 0), (0, 0)]),
    ('Niger', '2021-22', ''): (1832, [(0, 0), (0, 0), (1, 1), (2, 0), (1, 0)]),
    # Issue 2163 (2026-12-18): (14425, [..., (412, 113), ...]) until code 129's purchase
    # label lost its "(250 g)": 6,441 fewer lines carry a printed number, and 47 more
    # high-unit-value lines are valued now that paquet purchases are.
    ('Senegal', '2018-19', ''): (7984, [(25, 3), (2, 2), (412, 160), (0, 0), (0, 0)]),
    ('Senegal', '2021-22', ''): (5807, [(11, 9), (0, 0), (234, 119), (0, 0), (0, 0)]),
    ('Togo', '2018', ''): (148, [(2, 1), (15, 14), (219, 171), (1, 0), (1, 0)]),
    ('Togo', '2021-22', ''): (30, [(3, 0), (0, 0), (310, 280), (0, 0), (0, 0)]),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', sorted({k[0] for k in TABLE}))
# nightly: a count snapshot, as test_issue_2130_counts above.
@pytest.mark.nightly
def test_the_cross_country_table(country):
    import warnings
    from lsms_library.food_audit import last_purchase_screen
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        summary = last_purchase_screen(country).summary
    got = {}
    for (t, comp), g in summary.groupby(['t', 'component'], sort=False):
        g = g.set_index('flag').loc[list(FLAGS)]
        got[(country, t, comp)] = (int(g.loc['count_equals_marking', 'judged']),
                                   [(int(r.rows), int(r.valued_876)) for r in g.itertuples()])
    assert got == {k: v for k, v in TABLE.items() if k[0] == country}


@pytest.mark.requires_s3
def test_valued_876_is_the_label_rule_not_the_code_rule():
    """Senegal 2018-19 labels one code two ways; the build compares the labels.

    Issue 2163 (2026-12-18): the wave's formatter now puts code 129's purchase label
    on the consumption label's spelling, so 5,790 more lines are valued (149,434,
    gap 6,348 and 6,373 paid code-equal lines until then).  The 558 still apart are
    codes 113 and 999, which the ruling left alone (562 paid lines: 550 and 12).
    """
    r = _screen('Senegal', '2018-19').rows
    by_code = (r.purchased_remainder > 0) & r.paid & r.same_code
    assert int(r.valued_876.sum()) == 155_224 and int(by_code.sum()) == 155_782
    assert int((by_code & ~r.valued_876).sum()) == 558
    assert not (r.valued_876 & ~by_code).any()
    apart = r.same_code & ~r.same_unit & r.paid
    assert int(apart.sum()) == 562
    assert r.loc[apart, 's07bq07b'].astype(int).value_counts().to_dict() == {113: 550, 999: 12}


@pytest.mark.requires_s3
def test_valued_876_in_burkina_2021_needs_the_formatter_and_a_remainder(burkina_2021):
    r = burkina_2021.rows
    valued = r.groupby('component').valued_876.sum().to_dict()
    assert valued == {'Panel': 45_877, 'Cross_Section': 99_113}
    # The wave's formatter puts the two sack spellings together: labels agree with codes.
    by_code = (r.purchased_remainder > 0) & r.paid & r.same_code
    assert (by_code == r.valued_876).all()
    # Without the remainder there would be 4,169 more cross-section lines.
    cs = r.component == 'Cross_Section'
    assert int((cs & r.paid & r.same_unit).sum()) == 103_282


@pytest.mark.requires_s3
def test_niger_unit_weights_are_read_at_the_latest_year():
    import warnings
    from lsms_library.food_audit import ehcvm_unit_weight_spread
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        spread = ehcvm_unit_weight_spread('Niger')
    assert len(spread) == 1_578 and int(spread.rows.sum()) == 9_194     # 9,518 in all years
    cell = spread.loc[(2, 512, 5)]
    assert cell.rows == 1 and cell.median_g == 1_125 and cell.served_kg == pytest.approx(1.125)
    assert spread.loc[(1, 100, 0), 'rows'] == 2
    assert spread.loc[(1, 100, 0), 'median_g'] == 995


def test_the_eligibility_rule_keeps_the_two_heaps_apart():
    """#876 compares unit labels (or codes, where a label carries one); the bone-in
    and boneless heaps never match, whatever a country's `u` table serves them as."""
    from lsms_library.ehcvm import unit_match

    size = ['Taille unique'] * 4
    bone_in = ['Avec os au tas', '104. Avec os au tas', 'Avec os en tas', 'Avec os au Kg']
    boneless = ['Sans os au tas', '141. Sans os au tas', 'Sans os au tas', 'Sans os au Kg']
    assert not unit_match(bone_in, size, boneless, size).any()
    assert not unit_match(boneless, size, bone_in, size).any()
    assert unit_match(bone_in[:2], size[:2], bone_in[:2], size[:2]).all()
