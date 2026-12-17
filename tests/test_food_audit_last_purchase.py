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

LABELS = {100: 'Kg', 104: 'Avec os au tas', 129: 'Paquet', 136: 'Sac (25 Kg)',
          138: 'Sac (50 Kg)', 139: 'Sachet', 141: 'Sans os au tas', 150: 'Sachet (1 kg)'}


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
    # 12-23: a packet cell of twelve recent reports at 200 and one at 10,000.
    rows += [_row(20 + k, 16, cons=(129, 2), last=(129, 2), bill=200, grappe=3)
             for k in range(11)]
    rows += [_row(40, 16, cons=(129, 1), last=(129, 2), bill=10_000, grappe=3)]
    return pd.DataFrame(rows)


@pytest.fixture
def screened():
    frame = _frame()
    before = frame.copy(deep=True)
    out = screen_last_purchases(frame, LABELS)
    pd.testing.assert_frame_equal(frame, before, check_exact=True)
    return frame, out


def test_the_input_is_returned_row_for_row(screened):
    frame, out = screened
    assert isinstance(out, LastPurchaseScreen)
    assert out.rows.index.equals(frame.index)
    pd.testing.assert_frame_equal(out.rows[frame.columns], frame, check_exact=True)
    assert out.rows.purchased_remainder.tolist()[:2] == [5.0, 5.0]
    assert out.rows.valued_876.tolist()[:4] == [False, False, True, True]


def test_a_count_equal_to_the_marking_is_set_beside_its_peers(screened):
    _, out = screened
    r = out.rows
    flag = r.count_equals_marking
    assert flag.tolist()[:2] == [False, True]
    assert pd.isna(flag[6]) and pd.isna(flag[7]) and pd.isna(flag[2])
    hit = r.loc[1]
    assert hit.package_kg == 25
    assert hit.kg_price_as_recorded == pytest.approx(11_000 / 625)
    assert hit.kg_price_if_mass == pytest.approx(440)
    # Peers: households 3 and 4 of the same vague, grappe and product, by the kg.
    assert hit.peer_kg_price == pytest.approx(450)
    assert hit.peer_households == 2
    assert pd.isna(r.peer_households[0]) and np.isnan(r.peer_kg_price[0])


def test_a_low_unit_value_is_flagged_and_compared_with_its_cell(screened):
    _, out = screened
    r = out.rows
    assert r.low_unit_value.fillna(False).tolist().count(True) == 1
    assert bool(r.low_unit_value[8]) and r.unit_value[8] == 0.25
    assert pd.isna(r.low_unit_value[7]) and pd.isna(r.low_unit_value[10])
    # Its own cell has no report above XOF 1, so there is no reference.
    assert r.cell_reports[8] == 0 and np.isnan(r.cell_unit_value[8])
    assert screen_last_purchases(_frame(), LABELS, max_unit_value=0.2).rows.low_unit_value[8] == False  # noqa: E712


def test_a_high_unit_value_needs_a_supported_cell(screened):
    _, out = screened
    r = out.rows
    packet = r.s07bq01 == 16
    assert r.cell_unit_value[packet].eq(200).all() and r.cell_reports[packet].eq(12).all()
    assert r.high_unit_value[packet].tolist() == [False] * 11 + [True]
    assert pd.isna(r.high_unit_value[0])            # a cell of two reports
    sparse = screen_last_purchases(_frame(), LABELS, min_reports=13).rows
    assert sparse.high_unit_value[packet].isna().all()
    assert not screen_last_purchases(_frame(), LABELS, multiple=60).rows.high_unit_value[packet].any()


def test_bone_in_against_boneless_in_either_direction(screened):
    _, out = screened
    r = out.rows
    assert bool(r.cut_switch[9]) and bool(r.both_heaps[9])
    assert bool(r.cut_switch[11]) and not bool(r.both_heaps[11])
    assert pd.isna(r.cut_switch[10])
    assert not r.cut_switch[[0, 1, 2, 8]].any()
    assert not r.valued_876[[9, 11]].any()


def test_the_summary_counts_each_flag(screened):
    _, out = screened
    s = out.summary.set_index('flag')
    assert s.loc['count_equals_marking', 'rows'] == 1
    assert s.loc['low_unit_value', 'rows'] == 1
    assert s.loc['high_unit_value', 'rows'] == 1
    assert s.loc['cut_switch', ['rows', 'with_remainder', 'valued_876']].tolist() == [2, 2, 0]
    assert s.loc['both_heaps', 'rows'] == 1
    assert s.loc['low_unit_value', 'households'] == 1


def test_bad_arguments_are_refused():
    frame = _frame()
    with pytest.raises(KeyError):
        screen_last_purchases(frame.drop(columns='s07bq06'))
    for kwargs in ({'max_unit_value': 0}, {'max_unit_value': np.inf}, {'multiple': 1},
                   {'min_reports': 0}, {'min_reports': 2.5}, {'min_reports': True}):
        with pytest.raises(ValueError):
            screen_last_purchases(frame, **kwargs)
    assert set(SECTION_7B_COLUMNS) <= set(frame.columns)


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
def test_issue_2130_counts(burkina_2021):
    r = burkina_2021.rows
    sack = (r.count_equals_marking.fillna(False) & (r.s07bq01 == 3) & r.recent
            & (r.s07bq03b == 100) & (r.s07bq03c == 0) & (r.purchased_remainder > 0)
            & r.s07bq07b.isin([136, 138]) & (r.s07bq07c == 0))
    x = r[sack]
    assert x.groupby('component').size().to_dict() == {'Panel': 8, 'Cross_Section': 6}
    assert x.groupby(['component', 'vague', 'grappe']).ngroups == 14
    assert not x.valued_876.any() and x.peer_households.min() >= 1
    as_sack = x.kg_price_as_recorded / x.peer_kg_price
    as_kg = x.kg_price_if_mass / x.peer_kg_price
    assert (as_sack < 0.1).all() and as_kg.between(0.8, 1.25).all()
    three = x.peer_households >= 3
    assert {136: 5, 138: 2} == {u: int(three[x.s07bq07b == u].sum()) for u in (136, 138)}


@pytest.mark.requires_s3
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


@pytest.mark.requires_s3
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

    r = _screen('Burkina_Faso', '2018-19').rows
    medium_buy = (r.s07bq01 == 16) & (r.s07bq07b == 129) & (r.s07bq07c == 2) & r.recent & r.paid
    target = medium_buy & (r.s07bq03b == 129) & (r.s07bq03c == 1) & (r.purchased_remainder > 0)
    assert int(medium_buy.sum()) == 412 and int(target.sum()) == 7
    assert r.loc[medium_buy & ~target, 'unit_value'].median() == 200
    assert r.loc[target, 'high_unit_value'].all() and not r.loc[target, 'valued_876'].any()


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, wave, switches, heaps', [
    ('Burkina_Faso', '2018-19', 0, 0), ('Burkina_Faso', '2021-22', 2, 0),
    ('Mali', '2018-19', 33, 11), ('Mali', '2021-22', 21, 1),
    ('Niger', '2018-19', 0, 0), ('Niger', '2021-22', 2, 1)])
def test_issue_2132_counts(country, wave, switches, heaps):
    r = _screen(country, wave).rows
    hit = r.cut_switch.fillna(False) & (r.purchased_remainder > 0)
    assert int(hit.sum()) == switches
    assert int((hit & r.both_heaps.fillna(False)).sum()) == heaps
    assert not r.loc[hit, 'valued_876'].any()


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
