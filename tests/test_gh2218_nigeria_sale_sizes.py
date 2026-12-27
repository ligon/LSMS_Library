"""Nigeria A3 container codes and the read-only A5 comparison (GH #2218)."""
from collections import defaultdict
from pathlib import Path
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import comparable_sets as CS, quantity_audit as Q
from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.local_tools import format_id, get_dataframe, source_fingerprint
from lsms_library.paths import countries_root


SITE = 'sale-above-harvest'
TABLE = 'crop_production'
CODES = ['harvest_unit_code', 'sold_unit_code']
W1, W2 = '2011Q1', '2013Q1'
SACK = 'Sack/Bag'
ENTRY = dict(name='a3', waves=[W1], units=['Kg'], conditions='not-recorded',
             crops='all', obs='all', require_value=False, evidence='Shared Q6/Q11 card.')


@pytest.mark.parametrize('changes', [
    {'sized_units': []},
    {'sized_units': {}},
    {'sized_units': {'Unknown': [11, 12]}},
    {'sized_units': {'Kg': [11, 12]}},
    {'sized_units': {SACK: [11]}},
    {'sized_units': {SACK: [11, 11]}},
    {'sized_units': {SACK: [11, '12']}},
    {'sized_units': {SACK: [True, 12]}},
    {'sized_units': {SACK: [11, 0]}},
    {'sized_units': {SACK: [11, 12], 'Basket': [12, 21]}},
    {'sized_units': {SACK: [11, 12]}, 'units': 'all'},
])
def test_refuse_an_ambiguous_or_malformed_size_card(changes):
    with pytest.raises(CS.ComparableSetError, match='sized_units'):
        CS._parse_registry({SITE: [dict(ENTRY, **changes)]}, Path('test.yml'))


@pytest.mark.parametrize('kind,changes', [
    ('sale-value-above-harvest-value', {'units': 'not-applicable'}),
    ('purchase-above-use', {'part_unit': 'same-as-whole'}),
])
def test_refuse_sizes_on_other_comparisons(kind, changes):
    entry = dict(ENTRY, sized_units={SACK: [11, 12]}, **changes)
    with pytest.raises(CS.ComparableSetError, match='sized_units'):
        CS._parse_registry({kind: [entry]}, Path('test.yml'))


def _sales(rows):
    df = pd.DataFrame(rows, columns=['i', 't', 'u', 'Unit_sold', *CODES])
    return df.assign(plot_id='1', crop='Maize', production_obs='reported:crop_id:1',
                     Quantity=1., Quantity_sold=3., Value_sold=np.nan,
                     Value_harvested=12.).set_index(['i', 't', 'plot_id', 'crop', 'production_obs'])


def _partition(df):
    return CS._partition(df, CS.KINDS[SITE], CS.comparable_sets('Nigeria', SITE))


def test_like_sizes_need_the_right_card_and_both_labels_and_codes():
    df = _sales([
        ('first', W1, SACK, SACK, 11, 11),
        ('small-big', W1, SACK, SACK, 11, 13),
        ('different', W1, SACK, 'Basket', 11, 11),
        ('wrong-card', W2, SACK, SACK, 11, 11),
        ('second', W2, SACK, SACK, 21, 21),
        ('wrong-label', W2, SACK, SACK, 25, 25),
        ('unlisted', W2, SACK, SACK, 50, 50),
        ('blank', W2, SACK, SACK, pd.NA, 21),
        ('missing', W1, SACK, SACK, 11, pd.NA),
        ('unknown', W1, 'Unknown', 'Unknown', 11, 11),
        ('ordinary', W1, 'Kg', 'Kg', pd.NA, pd.NA),
        ('later', '2016Q1', SACK, SACK, 11, 11),
    ]).astype({key: 'Int64' for key in CODES})
    before = df.copy(deep=True)
    p = _partition(df)
    assert [CS.BUCKETS[b] for b in p.bucket] == [
        'checked', 'unit_mismatch', 'unit_mismatch', 'unit_outside_set',
        'checked', 'unit_outside_set', 'unit_outside_set', 'unit_outside_set',
        'unit_outside_set', 'unit_unrecorded', 'checked', 'outside_set',
    ]
    assert set(p.labels['i'][p.above]) == {'first', 'second', 'ordinary'}
    assert set(p.labels['i'][p.above_twice]) == {'first', 'second', 'ordinary'}
    pd.testing.assert_frame_equal(df, before, check_exact=True)
    missed = CS.unmatched_declarations(df, country='Nigeria', kind=SITE)
    assert any(m['field'] == 'sized_units' and m['value'] == 'Basin' for m in missed)


@pytest.mark.parametrize('bad', [11.5, 'small', np.nan])
def test_two_identical_invalid_codes_do_not_justify_a_comparison(bad):
    p = _partition(_sales([('bad', W1, SACK, SACK, bad, bad)]))
    assert p.bucket.tolist() == [CS.BUCKETS.index('unit_outside_set')]
    assert not p.above.any()


@pytest.mark.usefixtures('site_q_detail')
def test_same_size_above_harvest_reaches_strict_mode_without_receipts(monkeypatch):
    df = _sales([('plot', W1, SACK, SACK, 11, 11)])
    monkeypatch.setenv('LSMS_QUANTITY_STRICT', '1')
    Q._clear_quantity_reports()
    try:
        # A one-row projection deliberately lacks the other admitted units.
        with pytest.warns(Q.SaleAboveHarvestWarning, match='match nothing'):
            with pytest.raises(Q.QuantityImplausibleError, match='more sold than harvested'):
                Q.check_quantities(df, country='Nigeria', table=TABLE)
        report, = Q.quantity_reports(country='Nigeria', table=TABLE)
        assert report['site'] == SITE and report['n_judged'] == report['n_implausible'] == 1
    finally:
        Q._clear_quantity_reports()


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Nigeria')
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        df = country.crop_production()
    assert sum(w.category is Q.SaleAboveHarvestWarning for w in caught) == 2
    assert df.index.is_unique and len(df) == 66120
    assert df.loc[~df.index.get_level_values('t').isin([W1, W2]), CODES].isna().all(axis=None)
    assert all(pd.api.types.is_integer_dtype(df[c]) for c in CODES)
    return country, df


def _source(country, t, wave, number, crop, unit):
    """Native A3 line keys, including the six W1 source-position tokens."""
    import pyreadstat
    from lsms_library.data_access import get_data_file

    path = (countries_root() / 'Nigeria' / wave / 'Data' / f'Post Harvest Wave {number}'
            / 'Agriculture' / f'secta3_harvestw{number}.dta')
    raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    file = get_data_file(path.relative_to(countries_root()))
    cards = pyreadstat.read_dta(str(file), metadataonly=True)[1].variable_value_labels
    assert cards[unit] == cards['sa3q11b']
    assert len(cards[unit]) == (36 if t == W1 else 48)
    labels = {int(code): ng._canon_unit(label) for code, label in cards[unit].items()}
    sizes = defaultdict(list)
    for code, label in labels.items():
        sizes[label].append(code)
    sizes = {k: tuple(sorted(v)) for k, v in sizes.items() if len(v) > 1}
    entry, = [s for s in CS.comparable_sets('Nigeria', SITE) if t in s.waves]
    assert dict(entry.sized_units) == sizes
    ids = country.updated_ids.get(t, {})
    i = raw.hhid.map(format_id).map(lambda h: ids.get(h, h))
    row = pd.Series(np.arange(len(raw)), index=raw.index).astype('string')
    line = 'reported:crop_id:' + raw.cropid.astype('Int64').astype('string')
    line = line.fillna('missing-id:row:' + source_fingerprint(path) + ':' + row)
    keep = i.notna() & raw[crop].map(ng._crop_labels_from_anywhere()).notna()
    return raw.loc[keep].assign(i=i, plot_id=raw.plotid.map(format_id),
                                production_obs=line), labels, entry


def _positions(mask):
    return set(np.flatnonzero(np.asarray(mask.fillna(False), dtype=bool)))


@pytest.mark.requires_s3
@pytest.mark.parametrize('t,wave,number,crop,qty,unit,retained,counts,old,added,unequal', [
    (W1, '2010-11', 1, 'sa3q2', 'sa3q6a', 'sa3q6b', 12985, (9918, 3582, 6, 3),
     (2204, 91, 64), (1242, 17, 8), (28, 5)),
    (W2, '2012-13', 2, 'cropcode', 'sa3q6a1', 'sa3q6a2', 12948, (9925, 3497, 9, 2),
     (1051, 31, 15), (2266, 29, 17), (33, 3)),
])
def test_every_card_answer_and_judged_line(served, t, wave, number, crop, qty, unit,
                                           retained, counts, old, added, unequal):
    country, df = served
    frame = df.xs(t, level='t', drop_level=False)
    raw, labels, entry = _source(country, t, wave, number, crop, unit)
    keys = ['i', 'plot_id', 'production_obs']
    source = raw.set_index(keys)
    target = pd.MultiIndex.from_frame(frame.reset_index()[keys])
    assert source.index.is_unique and target.is_unique and target.isin(source.index).all()
    assert len(frame) == len(raw) == retained
    a = source.reindex(target).reset_index()
    assert a.production_obs.str.startswith('missing-id:row:').sum() == (6 if t == W1 else 0)
    h, s = a[unit], a.sa3q11b
    assert (h.count(), s.count(), (h.notna() & a[qty].isna()).sum(),
            (s.notna() & a.sa3q11a.isna()).sum()) == counts
    for answer, column in zip([h, s], CODES):
        pd.testing.assert_series_equal(answer.astype('Int64'), frame[column].reset_index(drop=True),
                                       check_names=False, check_dtype=False, check_exact=True)
    assert h[~h.isin(labels)].value_counts().to_dict() == ({5: 11, 0: 1} if t == W1 else {})
    assert s[~s.isin(labels)].value_counts().to_dict() == ({} if t == W1 else {50: 1})
    assert frame.u.iloc[np.flatnonzero(h.notna() & ~h.isin(labels))].eq('Unknown').all()
    assert frame.Unit_sold.iloc[np.flatnonzero(s.notna() & ~s.isin(labels))].isna().all()
    assert frame.KgFactor.isna().all() and frame.KgFactor_sold.isna().all()

    # Derive the expected decision from Q6 and Q11, independently of the
    # screen's labels, branches and the amounts recorded in Q12 and Q18.
    both = a[qty].gt(0) & a.sa3q11a.gt(0) & h.isin(labels) & s.isin(labels)
    judged = both & h.eq(s)
    original = judged & h.map(labels).isin(entry.units)
    new = judged & ~original
    mismatch = both & h.ne(s) & h.map(labels).eq(s.map(labels))
    above = a.sa3q11a.gt(a[qty] * (1 + 1e-6))
    twice = a.sa3q11a.gt(2 * a[qty] * (1 + 1e-6))
    assert (original.sum(), (original & above).sum(), (original & twice).sum()) == old
    assert (new.sum(), (new & above).sum(), (new & twice).sum()) == added
    assert (mismatch.sum(), (mismatch & above).sum()) == unequal
    p = _partition(frame)
    assert set(p.pos[p.bucket == CS.BUCKETS.index('checked')]) == _positions(judged)
    assert set(p.pos[p.above]) == _positions(judged & above)
    assert set(p.pos[p.above_twice]) == _positions(judged & twice)
    excluded = set(p.pos[p.bucket == CS.BUCKETS.index('unit_mismatch')])
    assert _positions(mismatch) <= excluded and len(excluded) == (106 if t == W1 else 161)
    report, = CS.audit_comparable_sets(frame, country='Nigeria', table=TABLE, kind=SITE)
    assert {r['row_position'] for r in report['offenders']} == _positions(judged & above)
    for drop in ([CODES[0]], [CODES[1]], CODES):
        previous = _partition(frame.drop(columns=drop))
        checked = previous.bucket == CS.BUCKETS.index('checked')
        assert set(previous.pos[checked]) == _positions(original)
        assert set(previous.pos[previous.above]) == _positions(original & above)
        assert set(previous.pos[previous.above_twice]) == _positions(original & twice)
