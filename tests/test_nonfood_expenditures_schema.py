"""`nonfood_expenditures` is ONE table across its declarers (GH #817).

It used to be two.  Togo (PR #773) shipped the canonical long
`(t, i, j) x {Expenditure, RecallWindow}`; Uganda and Nigeria shipped a WIDE
item-by-household matrix -- 41 and 96 item columns -- with `m` baked into the
index, produced by a pivot in their country-level `_/nonfood_expenditures.py`.
Nothing could catch it: `lsms_library/data_info.yml` named the feature in the
Feature Vocabulary but declared no `Columns:` block and no `index_info` entry,
and the two `!make` declarations carried no `index:` either, so
`_assert_built_required_columns`, the `dfs:` guard and the coverage grader had
nothing to grade against.  Every cell graded `sane` while the three frames
could not be stacked.

The tests split into two tiers on purpose:

* the CONFIG tier needs no microdata and runs everywhere.  It is the tier that
  would have failed in 2026-09, and it is what keeps a future country from
  re-declaring a bare `!make`;
* the DATA tier skips when a country cannot be built.  It pins the two things
  a re-pivot would break -- the long shape, and the sparsity convention (an
  unreported item has NO ROW, never a fabricated 0).

The per-wave money totals are pinned too, following the precedent of
`tests/test_togo_nonfood_expenditures.py`'s exact row count.  Reshaping a table
must not move money: the pivot summed the same numbers, and every one of the
seventeen (country, wave) totals below was measured identical before and after
the change.
"""
import re

import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root

_DATA_INFO = countries_root().parent / 'data_info.yml'

with open(_DATA_INFO, encoding='utf-8') as _f:
    _CANONICAL = yaml.safe_load(_f)

TABLE = 'nonfood_expenditures'

#: Countries whose `data_scheme.yml` declares the table, discovered rather than
#: listed -- a fourth declarer must satisfy the same contract on arrival.
def _declarers():
    class _Loader(yaml.SafeLoader):
        pass
    _Loader.add_constructor('!make', lambda l, n: {'__make__': True})

    out = {}
    for yml in sorted(countries_root().glob('*/_/data_scheme.yml')):
        with open(yml, encoding='utf-8') as f:
            data = yaml.load(f, Loader=_Loader) or {}
        spec = (data.get('Data Scheme') or {}).get(TABLE)
        if spec is not None:
            out[yml.parent.parent.name] = spec
    return out


DECLARERS = _declarers()

#: (country, wave) -> total Expenditure, measured 2026-09-08 both BEFORE and
#: AFTER the #817 reshape.  Identical in every cell: the fix moved no money.
EXPECTED_TOTALS = {
    ('Uganda', '2005-06'): 258235592.0,
    ('Uganda', '2009-10'): 367348751.0,
    ('Uganda', '2010-11'): 322706249.5,
    ('Uganda', '2011-12'): 439852688.7,
    ('Uganda', '2013-14'): 537600540.0,
    ('Uganda', '2015-16'): 579731192.0,
    # Exclude the repeated health total (507). Three corrected 2019-20 purchases
    # lower expenditure by a further 35,500. See UGANDA_FROM_MEMBERS.
    ('Uganda', '2018-19'): 662481985.0,
    # Two further health purchases without member spending account for 27,000.
    ('Uganda', '2019-20'): 670050300.0,
    ('Nigeria', '2010Q3'): 124489779.1,  # GH #2161: s8q4 999 served as recorded (2026-12-22)
    ('Nigeria', '2011Q1'): 264207232.0,
    ('Nigeria', '2012Q3'): 308827687.0,
    ('Nigeria', '2013Q1'): 144483313.0,
    ('Nigeria', '2015Q3'): 134160553.0,
    ('Nigeria', '2016Q1'): 133478140.0,
    ('Nigeria', '2018Q3'): 208182611.0,
    ('Nigeria', '2019Q1'): 248757023.0,
    ('Nigeria', '2023Q3'): 417956695.0,  # GH #2346: summed on the six released files
    ('Nigeria', '2024Q1'): 502996856.0,
    ('Togo', '2018'): 715996885.0,  # GH #2161: s09cq03 9,999 decoded (was 716,006,884)
    ('Togo', '2021-22'): 966590553.3,  # GH #1697: the sum of s09b..s09f, by oracle
    ('Ethiopia', '2011-12'): 9090589.0,  # GH #2327: summed on the ten released files
    ('Ethiopia', '2013-14'): 27413041.0,
    ('Ethiopia', '2015-16'): 22820638.73,
    ('Ethiopia', '2018-19'): 39282363.55,
    ('Ethiopia', '2021-22'): 55903214.0,
}

#: (country, wave) -> rows whose recorded amount is 0.  Every other cell must have
#: none.  Ethiopia (GH #2327): the released files hold these zeros, 24 beside a Yes
#: and 7 beside an undocumented answer code.  They were not filled in by a reshape,
#: so the exact count is pinned: one more is a fabricated zero, one fewer a lost row.
#: Nigeria (GH #2346): each is beside a Yes, as in Ethiopia.
RECORDED_ZEROS = {('Ethiopia', '2011-12'): 8, ('Ethiopia', '2013-14'): 23,
                  ('Nigeria', '2010Q3'): 22, ('Nigeria', '2011Q1'): 34,
                  ('Nigeria', '2012Q3'): 12, ('Nigeria', '2013Q1'): 10}


# ---------------------------------------------------------------------------
# Config tier -- no microdata required
# ---------------------------------------------------------------------------

def test_at_least_three_countries_declare_it():
    """Guards the discovery above: an empty sweep must not pass vacuously."""
    assert set(DECLARERS) >= {'Uganda', 'Nigeria', 'Togo'}, sorted(DECLARERS)


def test_canonical_schema_exists():
    """`data_info.yml` must carry the block whose absence was the bug."""
    cols = (_CANONICAL.get('Columns') or {}).get(TABLE)
    assert cols, (
        f'{TABLE} has no Columns block in {_DATA_INFO}.  Without it nothing '
        f'checks what the declarers deliver -- which is how two incompatible '
        f'shapes coexisted (GH #817).')
    assert cols['Expenditure'].get('required') is True
    assert cols['Expenditure'].get('monetary') is True
    assert cols['Expenditure'].get('type') == 'float'
    # RecallWindow is optional: a survey with one window has nothing to
    # disambiguate.
    assert cols['RecallWindow'].get('optional') is True
    assert not cols['RecallWindow'].get('required')


@pytest.mark.parametrize('country', sorted(DECLARERS))
def test_declarer_states_its_window(country):
    """An amount without its window cannot be compared with another country's."""
    assert DECLARERS[country].get('RecallWindow') == 'str', country


def test_registered_in_index_info():
    """Registration is what checks the cross-country assembly (#817 step 3)."""
    idx = (_CANONICAL.get('Index Info') or {}).get('index_info') or {}
    assert idx.get(TABLE) == '(t, v, i, j)', idx.get(TABLE)


def test_v_is_joined_not_declared():
    """`v` is in the canonical index, so `_join_v_from_sample` must fire.

    A `skip_extra` entry would disarm it.  The table is household-grain and
    must never emit `v` itself (CLAUDE.md, "`sample()` and Cluster Identity").
    """
    skip = ((_CANONICAL.get('Join v from sample') or {}).get('skip_extra')
            or [])
    assert TABLE not in skip


@pytest.mark.parametrize('country', sorted(DECLARERS))
def test_declarer_declares_the_long_index(country):
    """No bare `!make`: the index and the column must be written down."""
    spec = DECLARERS[country]
    assert not spec.get('__make__'), (
        f'{country} declares {TABLE} as a bare `!make`, so it declares no '
        f'index and no columns and nothing can grade it.  Declare '
        f'`index: (t, i, j)` and `Expenditure: float` with '
        f'`materialize: make`.')
    got = re.sub(r'\s+', '', str(spec.get('index', '')))
    assert got == '(t,i,j)', (
        f'{country}: {TABLE} declares index {spec.get("index")!r}; the '
        f'canonical grain is (t, i, j).  `v` is joined from sample() at API '
        f'time and `m` is added on demand by market=, so neither belongs '
        f'here.')
    assert 'Expenditure' in spec, (
        f'{country}: {TABLE} must declare the required column Expenditure.')


@pytest.mark.parametrize('country', sorted(DECLARERS))
def test_no_market_level_declared(country):
    """`m` must not be baked into the table (CLAUDE.md, other_features)."""
    spec = DECLARERS[country]
    idx = re.sub(r'\s+', '', str(spec.get('index', '')))
    assert 'm' not in idx.strip('()').split(','), spec.get('index')


# ---------------------------------------------------------------------------
# Data tier -- skips when a country cannot be built
# ---------------------------------------------------------------------------

class _ByCountry(dict):
    """``make(country)``, run when a test first asks for that country and kept.

    A cold build counts against the time limit of the test that asks for it.
    One fixture that builds every country puts them all in the first test's.
    """

    def __init__(self, make):
        super().__init__()
        self._make = make

    def __missing__(self, country):
        self[country] = made = self._make(country)
        return made


@pytest.fixture(scope='module')
def built():
    """``built(country)``: its table, or the error its build raised; built once."""
    from lsms_library.country import Country

    def make(country):
        try:
            return Country(country).nonfood_expenditures()
        except Exception as exc:                               # pragma: no cover
            return exc
    return _ByCountry(make).__getitem__


#: Uganda's 365-day section, without the education total (code 606) that repeats its items.
UGANDA_12_MONTHS = {
    '2005-06': 1585791105.0,
    '2009-10': 2209121934.0,
    '2010-11': 2350988995.0,
    '2011-12': 2526830650.0,
    '2013-14': 3354672075.0,
    # Seven and two omitted purchases account for UGX 1,101,000 and 70,000.
    '2015-16': 3917098202.0,
    '2018-19': 4176268168.0,
    '2019-20': 4092920930.0,
}


def _frame(built, country):
    got = built(country)
    if got is None or isinstance(got, Exception):               # pragma: no cover
        pytest.skip(f'{country}/{TABLE} could not be built: {type(got).__name__}')
    return got


@pytest.mark.parametrize('country', sorted(DECLARERS))
@pytest.mark.requires_s3
def test_delivered_shape_is_long(built, country):
    df = _frame(built, country)
    levels = list(df.index.names or [])
    columns = sorted(df.columns)
    assert 'j' in levels, (
        f'{country}/{TABLE} has no `j` level: {levels}.  A wide '
        f'item-by-household matrix cannot take labels=, cannot be currency-'
        f'converted per item, and cannot be stacked with the other '
        f'declarers (GH #817).')
    assert 'm' not in levels, (
        f'{country}/{TABLE} bakes `m` into the index; it is added on demand '
        f'by `market=`.')
    assert 'Expenditure' in columns
    extra = set(columns) - {'Expenditure', 'RecallWindow', 'Answer', 'Derivation'}
    assert not extra, (
        f'{country}/{TABLE} carries {len(extra)} column(s) beyond the '
        f'canonical ones: {sorted(extra)[:8]}.  Item names as COLUMNS is the '
        f'wide shape coming back.')


@pytest.mark.parametrize('country', sorted(DECLARERS))
@pytest.mark.requires_s3
def test_no_fabricated_zeros(built, country):
    """Sparsity: an unreported item has no row, not an Expenditure of 0.

    The wide shape's `fillna(0)` made "not asked / not reported" and "reported
    zero" the same number -- against the convention
    `transformations.food_expenditures_from_acquired` documents for food.  A
    zero is the signature of that fabrication, so a zero is what is banned.

    NaN is deliberately NOT banned, and the distinction is the whole point: a
    NaN row is "the household reported buying this and the AMOUNT is missing",
    which is a fact the survey recorded.  Togo carries 121 such rows -- every
    row of s09b..s09f passes the gate `q02 == 1`, and
    `tests/test_togo_nonfood_expenditures.py` pins that all 108,445 of them
    reach the API.  Collapsing those to 0 would be the same mistake in the
    other direction.  In Ethiopia and Nigeria a NaN row can also be an unanswered item
    (their `_/data_scheme.yml`), which is no more a 0 than Togo's is.

    A zero the survey itself recorded is allowed where `RECORDED_ZEROS` counts it.
    """
    df = _frame(built, country)
    e = df['Expenditure']
    any_amount = bool(e.notna().any())
    assert any_amount, (
        f'{country}/{TABLE}: Expenditure is 100% NaN.')
    zeros = e[(e == 0).fillna(False)].groupby(level='t').size().to_dict()
    recorded = {w: n for (c, w), n in RECORDED_ZEROS.items() if c == country}
    assert zeros == recorded, (
        f'{country}/{TABLE}: rows with an Expenditure of exactly 0, by wave: '
        f'{zeros}; the survey recorded {recorded}.  Any other zero is what the '
        f'pivot used to fabricate for every (household, item) pair the survey '
        f'never recorded.')
    negative = int((e < 0).sum())
    assert negative == 0, (
        f'{country}/{TABLE}: {negative} rows have a negative '
        f'Expenditure.')


@pytest.mark.parametrize('country', sorted(DECLARERS))
@pytest.mark.requires_s3
def test_reshaping_moved_no_money(built, country):
    """Per-wave totals, measured identical before and after the #817 reshape."""
    df = _frame(built, country)
    if country == 'Uganda':   # the 365-day section came later; see test_uganda_windows
        df = df[df['RecallWindow'] == '30 days']
    expected = {w: v for (c, w), v in EXPECTED_TOTALS.items() if c == country}
    if not expected:                                            # pragma: no cover
        pytest.skip(f'no pinned totals for {country}')
    got = df.groupby(level='t')['Expenditure'].sum()
    assert set(got.index) == set(expected), (
        f'{country}/{TABLE} waves changed: {sorted(got.index)} vs '
        f'{sorted(expected)}')
    for wave, want in expected.items():
        assert abs(float(got[wave]) - want) < 0.5, (
            f'{country}/{TABLE} {wave}: total {float(got[wave]):.2f}, '
            f'expected {want:.2f}.  A reshape must not move money.')


@pytest.mark.requires_s3
def test_uganda_windows(built):
    """The two sections, each with the window its heading states, and no item in both."""
    df = _frame(built, 'Uganda')
    got = df.groupby(['RecallWindow', 't'])['Expenditure'].sum()
    want = {('30 days', w): v for (c, w), v in EXPECTED_TOTALS.items() if c == 'Uganda'}
    want.update({('12 months', w): v for w, v in UGANDA_12_MONTHS.items()})
    assert set(got.index) == set(want)
    for key, value in want.items():
        assert abs(float(got[key]) - value) < 0.5, (key, float(got[key]), value)
    items = df.reset_index()
    windows = items.groupby(items['j'].astype(str))['RecallWindow'].nunique()
    assert windows.max() == 1, windows[windows > 1]


def test_what_a_total_holds_beyond_its_items():
    from lsms_library.countries.Uganda._.uganda import derive_not_itemised
    rows = pd.DataFrame(
        [('equal', 1, 30.), ('equal', 2, 12.), ('equal', 9, 42.),
         ('above', 1, 30.), ('above', 9, 50.),
         ('no-items', 9, 7.),
         ('below', 1, 30.), ('below', 9, 10.),
         ('no-total', 1, 30.), ('no-total', 9, None),
         ('other-item', 5, 99.), ('other-item', 9, 4.)],
        columns=['h', 'item', 'amount'])
    got = derive_not_itemised(rows, 'h', 'item', 'amount', 9, (1, 2))
    assert got.to_dict() == {'above': 20., 'no-items': 7., 'other-item': 4.}


def test_a_total_the_member_questions_contradict_leaves_nothing():
    from lsms_library.countries.Uganda._.uganda import derive_not_itemised
    # household: (items, recorded total, total of the member questions)
    said = {'agrees-with-total': (100., 1000., 1000.), 'no-module': (100., 1000., None),
            'module-zero': (100., 1000., 0.), 'neither': (100., 700., 300.),
            'below-8': (100., 799., 102.), 'above-12': (100., 1300., 104.),
            'items-agree': (100., 130., 100.), 'ten-times': (90., 1000., 105.)}
    rows = pd.DataFrame([(h, c, v) for h, (items, total, _) in said.items()
                         for c, v in ((1, items), (9, total))], columns=['h', 'item', 'amount'])
    module = pd.Series({h: m for h, (_, _, m) in said.items()}, dtype='float64')
    served = derive_not_itemised(rows, 'h', 'item', 'amount', 9, (1,), module)
    left = derive_not_itemised(rows, 'h', 'item', 'amount', 9, (1,), module, contradicted=True)
    assert left.to_dict() == {'items-agree': 30., 'ten-times': 910.}
    assert set(served.index) == set(said) - set(left.index)


def test_uganda_blank_education_item_needs_a_complete_account(monkeypatch):
    """Only fully accounted students and known skips justify this inference."""
    from lsms_library.countries.Uganda._ import uganda
    # Every household has a student reporting 20 in fees and a blank for books.
    # Vary the second member's gate, fees, total and unallocated amount.
    second = {'two-students': (3, 10, 10, None), 'skip': (1, None, None, None),
              'past': (2, None, None, None), 'absent': (3, None, None, None),
              'unreconciled': (3, 10, 15, None), 'unknown': (None, None, None, None),
              'lump': (3, 10, 10, 5), 'zero': (3, 0, 0, None),
              'stray': (1, 10, 10, None)}
    rows = [(k, 3, 20, 20, None) for k in second] + [(k, *x) for k, x in second.items()]
    rows += [('nobody', 1, None, None, None)]
    data = pd.DataFrame(rows, columns=['id', 'gate', 'fees', 'total', 'h4q15g_1'])
    data['books'] = None
    monkeypatch.setattr(uganda, 'get_dataframe', lambda *a, **k: data)
    spec = {'items': {1: 'fees', 2: 'books'}, 'value': 'total', 'hhid': 'id'}
    assert uganda._module_items('plain', spec)[2].isna().all()
    found = uganda._module_items('with gate', {**spec, 'attendance': 'gate'})
    assert found[2].dropna().to_dict() == {'two-students': 0, 'skip': 0, 'past': 0}
    assert found.at['two-students', 1] == 30 and data['books'].isna().all()


def test_the_one_item_that_is_too_high():
    from lsms_library.countries.Uganda._.uganda import derive_item_from_members
    # household: (items 1 and 2, bought part of item 1, recorded total, module's items 1 and 2)
    said = {'one-high': ((100., 20.), 100., 50., (30., 20.)),
            'module-zero': ((100., 20.), 100., 20., (0., 20.)),
            'received-free': ((100., 20.), 30., 50., (30., 20.)),
            'free-and-too-high': ((100., 20.), 90., 50., (30., 20.)),
            'two-differ': ((100., 20.), 100., 50., (35., 15.)),
            'total-says-otherwise': ((100., 20.), 100., 60., (30., 20.)),
            'one-low': ((30., 20.), 30., 120., (100., 20.)),
            'total-equals-items': ((100., 20.), 100., 120., (30., 20.)),
            'no-total': ((20., 0.), 20., 0., (0., 0.)),
            'less-than-1': ((100.4, 20.), 100.4, 120., (100., 20.)),
            'by-1': ((101., 20.), 101., 120., (100., 20.)),
            'gap-off-by-one': ((100., 20.), 100., 51., (30., 20.)),
            'gap-within-one': ((100., 20.), 100., 50.5, (30., 20.)),
            'no-item-answer': ((100., 20.), 100., 20., (None, 20.)),
            'not-in-module': ((100., 20.), 100., 20., None)}
    rows = pd.DataFrame([(h, c, v, b) for h, ((one, two), bought, total, _) in said.items()
                         for c, v, b in ((1, one, bought), (2, two, two), (9, total, total))],
                        columns=['h', 'item', 'amount', 'bought'])
    module = pd.DataFrame({h: m for h, (*_, m) in said.items() if m}, index=[1, 2]).T
    got = derive_item_from_members(rows, 'h', 'item', 'amount', 'bought', 9, module)
    assert got.to_dict() == {('one-high', 1): 30., ('module-zero', 1): 0.,
                             ('by-1', 1): 100., ('gap-within-one', 1): 30.}
    none = derive_item_from_members(rows[rows['h'] == 'two-differ'], 'h', 'item', 'amount',
                                    'bought', 9, module)
    assert none.empty
    assert derive_item_from_members(rows.iloc[:0], 'h', 'item', 'amount', 'bought', 9, module).empty
    assert derive_item_from_members(rows, 'h', 'item', 'amount', 'bought', 9, module.iloc[:0]).empty


#: Households whose education total is contradicted, and what it holds beyond the items.
UGANDA_CONTRADICTED = {'2015-16': (33, 18_218_500), '2018-19': (46, 371_217_500),
                       '2019-20': (7, 149_999_900)}


#: The items a recorded total adds up, by group: (code of the total, labels, rounds).
UGANDA_TOTALS = {
    'health': (507, {'Consultation Fees', 'Medicines', 'Hospital/Clinic Charges',
                     'Traditional Doctors Fees/Medicines', 'Other Health/Medical Care',
                     'Transport to and From Health Facility'}, ('2018-19', '2019-20')),
    'education': (606, {'School Fees Including PTA', 'School Fees', 'Registration Fees',
                        'Exam Fees', 'Boarding and Lodging', 'School Uniform',
                        'Books and School Supplies', 'Other Educational Expenses', 'Day Care',
                        'Travel to and From School'}, ('2015-16', '2018-19', '2019-20')),
}
REST = {'health': 'Health Expenditure, Not Itemised',
        'education': 'Education Expenses, Not Itemised'}


@pytest.mark.requires_s3
@pytest.mark.parametrize('group, wave', [
    (g, w) for g, (_, _, waves) in UGANDA_TOTALS.items() for w in waves])
def test_uganda_totals_are_counted_once(built, group, wave):
    """A household's items add up to its recorded total, or to more, never to less."""
    import lsms_library as ll
    code, items, _ = UGANDA_TOTALS[group]
    df = _frame(built, 'Uganda')
    df = df[df.index.get_level_values('t') == wave]
    uga = ll.Country('Uganda')
    recorded = uga.derivation_inputs(
        f'Uganda::nonfood_expenditures::{group}-total-not-served', wave=wave)
    values = [c for c in recorded if c in ('CEC05', 'CEC07', 'CEC09', 'CED03', 'CED04',
                                           'CED05', 'h15dq3', 'h15dq4', 'h15dq5')]
    item = [c for c in recorded if c in ('CEC02', 'CED02', 'itmcd')]
    assert (recorded[item[0]] == code).all()
    total = (recorded[values].sum(axis=1).groupby(level='i').sum().loc[lambda s: s > 0])

    j = df.index.get_level_values('j')
    served = df[j.isin(items | {REST[group]})].groupby(level='i')['Expenditure'].sum()
    assert not set(total.index) - set(served.index), 'a household lost its spending'
    short = (total - served.reindex(total.index)).loc[lambda s: s > 0.5]
    if group == 'education':   # the member questions contradict these totals
        left = uga.derivation_inputs(
            'Uganda::nonfood_expenditures::education-total-contradicted', wave=wave)
        assert set(short.index) == set(left.index.get_level_values('i'))
        assert (len(short), short.sum()) == UGANDA_CONTRADICTED[wave]
    else:
        assert short.empty

    rest = df[j == REST[group]]
    key = f'Uganda::nonfood_expenditures::{group}-not-itemised'
    assert len(rest) and rest['Derivation'].eq(key).fillna(False).all()
    others = df.loc[~j.isin(REST.values()), 'Derivation'].dropna()
    expected = {f'Uganda::nonfood_expenditures::{kind}-item-from-members': n
                for (kind, t), (n, _, _) in UGANDA_FROM_MEMBERS.items() if t == wave}
    assert others.value_counts().to_dict() == expected
    for kind, (_, labels, _) in UGANDA_TOTALS.items():
        keyed = others[others == f'Uganda::nonfood_expenditures::{kind}-item-from-members']
        assert keyed.index.get_level_values('j').isin(labels).all()
    households = rest.index.get_level_values('i')
    assert (served[households] - total[households]).abs().max() < 0.5
    inputs = uga.derivation_inputs(key, wave=wave)
    assert set(inputs.index.get_level_values('i')) == set(households)


#: Items served at the amount the members give: (rows, UGX served, UGX recorded).
UGANDA_FROM_MEMBERS = {
    ('education', '2015-16'): (21, 11_779_100, 14_900_000),
    ('education', '2018-19'): (40, 5_329_600, 9_620_100),
    ('education', '2019-20'): (14, 570_700, 1_233_500),
    ('health', '2019-20'): (3, 74_000, 109_500),
}


def _recorded_items(rows):
    """The household section's rows of ``rows``: (i, code) -> (amount, bought)."""
    item, *values = next(c for c in (('CEC02', 'CEC05', 'CEC07', 'CEC09'),
                                     ('CED02', 'CED03', 'CED04', 'CED05'),
                                     ('itmcd', 'h15dq3', 'h15dq4', 'h15dq5')) if c[0] in rows)
    rows = rows[rows[item].notna()]
    return pd.DataFrame({'i': rows.index.get_level_values('i'), 'code': rows[item].to_numpy(),
                         'recorded': rows[values].sum(axis=1).to_numpy(),
                         'bought': rows[values[0]].fillna(0).to_numpy()})


def _member_items(group, wave):
    """Match the issued household code and member question for each label independently."""
    if group == 'health':
        # Despite the printed form, the file puts transport in 506 and the total in 507.
        return {'Consultation Fees': (501, 'h5q12a'), 'Medicines': (502, 'h5q12b'),
                'Hospital/Clinic Charges': (503, 'h5q12c'),
                'Traditional Doctors Fees/Medicines': (504, 'h5q12d'),
                'Other Health/Medical Care': (505, 'h5q12f'),
                'Transport to and From Health Facility': (506, 'h5q12e')}
    codes = (6021, 6031, 6041) if wave == '2019-20' else (602, 603, 604)
    mapping = {'Boarding and Lodging': (codes[0], 'h4q15e'),
               'School Uniform': (codes[1], 'h4q15b'),
               'Books and School Supplies': (codes[2], 'h4q15c'),
               'Travel to and From School': (607, 'h4q15d')}
    if wave == '2015-16':
        return {**mapping, 'School Fees Including PTA': (601, 'h4q15a'),
                'Other Educational Expenses': (605, 'h4q15f')}
    return {**mapping, 'School Fees': (6011, 'h4q15h'), 'Registration Fees': (6012, 'h4q15i'),
            'Exam Fees': (6013, 'h4q15j'), 'Other Educational Expenses': (6051, 's4h15f'),
            'Day Care': (6052, 'h4q15k')}


@pytest.mark.requires_s3
@pytest.mark.parametrize('group, wave', sorted(UGANDA_FROM_MEMBERS))
def test_uganda_item_from_members(built, group, wave):
    """The one item that is too high has the members' amount, and the total then agrees."""
    import lsms_library as ll
    code, items, _ = UGANDA_TOTALS[group]
    key = f'Uganda::nonfood_expenditures::{group}-item-from-members'
    df = _frame(built, 'Uganda').xs(wave, level='t', drop_level=False)
    rows = df[df['Derivation'].eq(key).fillna(False)]
    inputs = ll.Country('Uganda').derivation_inputs(key, wave=wave)
    served = rows.groupby(level='i')['Expenditure'].sum()
    assert len(served) == len(rows) and set(inputs.index.get_level_values('i')) == set(served.index)

    said = _recorded_items(inputs)
    total = said[said['code'] == code].groupby('i')['recorded'].sum()
    said = said[said['code'] != code]
    j = df.index.get_level_values('j')
    now = df[j.isin(items)].groupby(level='i')['Expenditure'].sum()
    assert (now[total.index] - total).abs().max() < 1
    was = served + said.groupby('i')['recorded'].sum() - now[served.index]
    assert (len(rows), served.sum(), was.sum()) == UGANDA_FROM_MEMBERS[group, wave]
    assert (was > served).all()
    # Each label must use its own member item and the purchase must be entirely paid.
    sources = _member_items(group, wave)
    # Replacements use only member lines with spending. The complete gate history
    # belongs to the omitted purchases below.
    item_code = 'CEC02' if group == 'health' else 'itmcd' if wave == '2015-16' else 'CED02'
    members = inputs[inputs[item_code].isna()]
    costs = [c for _, c in sources.values()]
    costs += [c for c in ('h4q15g', 'h4q15g_1', 'h5q12g', 'h5q12f_1') if c in members]
    assert members[costs].fillna(0).ne(0).any(axis=1).all()
    for label, part in rows.groupby(level='j', observed=True):
        item, column = sources[label]
        ids = part.index.get_level_values('i')
        members = inputs[column].groupby(level='i').sum(min_count=1)
        bill = said[said['code'] == item].groupby('i')[['recorded', 'bought']].sum()
        assert members.reindex(ids).eq(served.reindex(ids)).all(), label
        assert bill['bought'].reindex(ids).eq(was.reindex(ids)).all(), label
        assert bill['recorded'].reindex(ids).eq(was.reindex(ids)).all(), label


#: Omitted purchases, UGX, eligible member lines and skips.
UGANDA_NOT_WITH_MEMBERS = {
    ('education', '2015-16'): (7, 1_101_000, 22, 23),
    ('education', '2018-19'): (2, 70_000, 3, 7),
    ('health', '2019-20'): (2, 27_000, 3, 6),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('group, wave', sorted(UGANDA_NOT_WITH_MEMBERS))
def test_uganda_item_not_with_members(built, group, wave):
    """Only the disputed item is absent, and the original member answers are recoverable."""
    import lsms_library as ll
    code, items, _ = UGANDA_TOTALS[group]
    key = f'Uganda::nonfood_expenditures::{group}-item-not-with-members'
    df = _frame(built, 'Uganda').xs(wave, level='t', drop_level=False)
    inputs = ll.Country('Uganda').derivation_inputs(key, wave=wave)
    said = _recorded_items(inputs)
    total = said[said['code'] == code].groupby('i')['recorded'].sum()
    said = said[(said['code'] != code) & said['recorded'].gt(0)]
    was = said.groupby('i')['recorded'].agg(['size', 'sum'])
    j = df.index.get_level_values('j')
    rows = df[j.isin(items | {REST[group]}) & df.index.get_level_values('i').isin(total.index)]
    assert rows['Derivation'].isna().all()
    now = rows.groupby(level='i')['Expenditure'].agg(['size', 'sum'])
    assert (was['size'] - now['size']).eq(1).all() and (now['sum'] - total).abs().max() < 1
    sources = _member_items(group, wave)
    answer = 'h5q12g' if group == 'health' else 'h4q15g'
    gate = ('s5q04' if group == 'health' else 'h4q5' if wave == '2015-16' else 's4q05')
    everyone = inputs.dropna(subset=[gate])
    skipped = everyone[everyone[answer].isna()]
    if group == 'health':
        assert skipped['s5q04'].eq(2).all() and skipped['s5q08'].isna().all()
    else:
        assert skipped[gate].isin([1, 2]).all()
    amounts = [c for _, c in sources.values()]
    assert skipped[amounts].isna().all().all()
    checked = 0
    for label, (item, column) in sources.items():
        recorded = said[said['code'] == item].groupby('i')[['recorded', 'bought']].sum()
        served = rows[rows.index.get_level_values('j') == label].groupby(level='i')['Expenditure'].sum()
        assert served.eq(recorded['recorded'].reindex(served.index)).all()
        absent = recorded.index.difference(served.index)
        assert recorded.loc[absent, 'bought'].eq((was['sum'] - now['sum']).reindex(absent)).all()
        for household in absent:
            members = inputs.loc[inputs.index.get_level_values('i') == household].dropna(subset=[answer])
            assert len(members) and members[answer].sum() == total.loc[household]
            if group == 'health':
                assert members[['s5q04', 's5q08']].eq(1).fillna(False).all().all()
                assert members[column].eq(0).fillna(False).all()
            else:
                assert members[gate].eq(3).fillna(False).all()
                assert members[column].isna().all()
                assert members[amounts].sum(axis=1).eq(members[answer]).all()
                if 'h4q15g_1' in members:
                    assert members['h4q15g_1'].fillna(0).eq(0).all()
            checked += len(members)
    assert checked + len(skipped) == len(everyone)
    actual = len(now), (was['sum'] - now['sum']).sum(), checked, len(skipped)
    assert actual == UGANDA_NOT_WITH_MEMBERS[group, wave]


@pytest.mark.requires_s3
def test_uganda_2005_health_codes_keep_their_names(built):
    """506 is "combined (health + medical care)" and 509 is "others" in the 2005-06 file."""
    df = _frame(built, 'Uganda').reset_index()
    df = df[df['t'] == '2005-06'].astype({'j': str})
    got = df.groupby('j')['Expenditure'].agg(['size', 'sum'])
    assert got.loc['Health Expenditure, Not Itemised'].tolist() == [51, 1_439_600]
    assert got.loc['Other Health/Medical Care'].tolist() == [485, 4_031_400]


#: Rows and UGX of single items, from the released files.  A round total does not notice two
#: items that have exchanged their names.
UGANDA_365_ITEMS = {
    ('2005-06', 'Mattresses'): (519, 21_400_900),                       # 404
    ('2005-06', 'Blankets'): (639, 11_497_200),                         # 405
    ('2005-06', 'Education Expenses, Not Itemised'): (73, 56_006_560),  # 610
    ('2011-12', 'Boarding and Lodging'): (152, 125_141_100),            # 602 and 6022
    ('2011-12', 'School Uniform'): (1567, 68_473_359),                  # 603 and 6033
    ('2018-19', "Men's Clothing, New"): (1160, 84_925_000),             # 2011
    ('2018-19', "Men's Clothing, Second Hand"): (1096, 31_727_300),     # 2012
    ('2018-19', "Women's Clothing, New"): (1309, 96_648_909),           # 2021
    ('2018-19', "Women's Clothing, Second Hand"): (1310, 37_969_000),   # 2022
    ('2018-19', "Children's Clothing, New"): (1169, 70_347_800),        # 2031
    ('2018-19', "Children's Clothing, Second Hand"): (1537, 46_739_700),  # 2032
    ('2018-19', 'Bed Sheets'): (1270, 29_704_400),                      # 3031
    ('2018-19', 'Curtains, etc'): (328, 8_146_200),                     # 303
    ('2019-20', 'Boarding and Lodging'): (168, 127_656_000),            # 6021
    ('2019-20', 'School Uniform'): (1428, 84_315_200),                  # 6031
}


@pytest.mark.requires_s3
def test_uganda_365_day_items_keep_their_names(built):
    df = _frame(built, 'Uganda').reset_index()
    got = df.astype({'j': str}).groupby(['t', 'j'])['Expenditure'].agg(['size', 'sum'])
    assert {k: tuple(got.loc[k]) for k in UGANDA_365_ITEMS} == UGANDA_365_ITEMS


@pytest.mark.requires_s3
def test_uganda_motorcycle_taxi_fares_are_not_repairs(built):
    """Code 4651 is fares in 2019-20 (repairs are 4624 there) and repairs in 2018-19."""
    df = _frame(built, 'Uganda').reset_index()
    got = df.astype({'j': str}).groupby(['t', 'j'])['Expenditure'].agg(['size', 'sum'])
    fares = 'Public Transport (Bodaboda/Bicycle)'
    repairs = 'Maintenance/Repair (Vehicles, Motorcycles, Bicycles)'
    # 4651 (1,343 households) and 465 (47), 9 of them with both.
    assert got.loc[('2019-20', fares)].tolist() == [1381, 21_638_500 + 814_900]
    assert got.loc[('2019-20', repairs)].tolist() == [493, 15_839_900]
    assert got.loc[('2018-19', repairs)].tolist() == [519, 16_355_600]
    assert ('2018-19', fares) not in got.index


@pytest.mark.requires_s3
def test_feature_assembles_across_declarers():
    """The point of the whole exercise: one table, three countries, one column."""
    import lsms_library as ll
    try:
        f = ll.Feature(TABLE)(sorted(DECLARERS))
    except Exception as exc:                                    # pragma: no cover
        pytest.skip(f'Feature({TABLE!r}) could not be built: {type(exc).__name__}')
    levels, columns = list(f.index.names or []), list(f.columns)
    for level in ('country', 't', 'i', 'j'):
        assert level in levels, (level, levels)
    assert 'Expenditure' in columns
    got = set(f.index.get_level_values('country'))
    assert got == set(DECLARERS), sorted(got)
    # Every country contributes real numbers -- the pre-#817 union-of-columns
    # assembly gave Expenditure entirely NaN for the two wide countries.
    per_country = f.groupby('country')['Expenditure'].count()
    counts = per_country.to_dict()
    assert all(n > 0 for n in counts.values()), counts
    unstated = int(f['RecallWindow'].isna().sum())
    assert unstated == 0, f'{unstated} rows do not say over what window'
