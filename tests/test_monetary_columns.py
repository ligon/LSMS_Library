"""Every declared column that looks like money is marked ``monetary: true``, or says why not.

``numeraire=`` converts only the columns marked in ``lsms_library/data_info.yml``
or ``currency._DEFAULT_MONETARY``.  Any other amount in the same table keeps its
local currency while the row is labelled with the new one.

This reads the config files only.  It cannot see a column no config file
declares, nor money under a name and note that do not say so, such as a raw
question code (``ag_h10``, ``s16bq09c``).  It looks for missing marks only: a
count or a share that is marked as money passes.
"""
import re

import pytest

from lsms_library.catalog import _country_dirs
from lsms_library.currency import (
    _all_monetary_columns, _load_country_scheme, _load_data_info, _monetary_columns)

NOT_COLUMNS = {'index', 'materialize', 'backend', 'aggregation'}
NOT_AMOUNTS = {'str', 'bool', 'datetime'}

NAME = re.compile(r'value|price|cost|wage|earning|income|profit|revenue|expen[ds]|consumption'
                  r'|paid|cash|salar|loan|debt|saving|remit|money|amount|(?<![a-z])(rent|fee)s?(?![a-z])',
                  re.IGNORECASE)
NOTE = re.compile(r'(in|of) local currency|\b(birr|naira|kwacha|cedis?|shillings?|F?CFA)\b',
                  re.IGNORECASE)

#: (table, column): why it is not marked.
EXCEPTIONS = {
    ('labor', 'EarningsCount'): 'number of time units in a pay period',
    ('labor', 'EarningsUnitCode'): 'survey code for a period',
    ('labor', 'OtherPay'): 'native job payment like labor.Earnings, outside table conversion',
    ('crop_expenditures', 'Price_households'): 'count of other households that supplied a price',
    ('consumption', 'Consumption'): 'nominal and deflated rows share it; `Currency` states the unit',
    ('consumption', 'FoodPriceIndex'): 'an index, not an amount',
    ('people_last7days', 'wage_hrs'): 'hours',
    ('labor', 'Earnings'): 'money, but not converted: `numeraire=` raises an error from Country, and '
                           'Feature warns and leaves the amounts unchanged. Marking it would add a '
                           'currency level to the default Feature call',
    ('employment', 'Cash_per_day'): 'as labor.Earnings',
    ('private_transfers', 'AmountCurrencyCode'): 'survey code identifying the currency of a transfer',
    ('private_transfers', 'ForeignAmount'): 'separate foreign-currency statement of a gift, never an amount in local units',
}


def _type(meta):
    return str(meta.get('type') if isinstance(meta, dict) else meta)


def _declared():
    """(table, column) -> [(where, type, note)] over the shared file and every country."""
    out = {}
    sources = [('data_info.yml', _load_data_info()['Columns'])]
    sources += [(c, _load_country_scheme(c)) for c in _country_dirs()]
    for where, tables in sources:
        for table, columns in tables.items():
            if not isinstance(columns, dict):
                continue
            for column, meta in columns.items():
                if column in NOT_COLUMNS:
                    continue
                note = str(meta.get('note', '')) if isinstance(meta, dict) else ''
                out.setdefault((table, column), []).append((where, _type(meta), note))
    return out


def _looks_like_money(column, uses):
    uses = [(kind, note) for _, kind, note in uses if kind not in NOT_AMOUNTS]
    return bool(uses) and bool(NAME.search(column) or any(NOTE.search(n) for _, n in uses))


def test_every_column_that_looks_like_money_is_marked_or_explained():
    missing = {f'{t}.{c}': sorted(w for w, _, _ in uses)
               for (t, c), uses in _declared().items()
               if _looks_like_money(c, uses)
               and c not in _monetary_columns(t) and (t, c) not in EXCEPTIONS}
    assert not missing, (
        f'{missing}: mark `monetary: true` under `Columns` in lsms_library/data_info.yml, '
        'or add a line with the reason to EXCEPTIONS here.')


def test_a_mark_in_a_country_file_is_also_in_the_shared_file():
    """``convert`` does not read country files: such a column is labelled and not converted."""
    # convert() needs the column in the union and Feature also needs the
    # declaration on this particular table.
    known = _all_monetary_columns()
    unseen = {(c, t): sorted(missing)
              for c in _country_dirs() for t in _load_country_scheme(c)
              if (missing := _monetary_columns(t, c) - (known & _monetary_columns(t)))}
    assert not unseen


def test_the_exceptions_are_current():
    declared = _declared()
    for key in EXCEPTIONS:
        table, column = key
        assert key in declared, f'{key} is no longer declared'
        assert _looks_like_money(column, declared[key]), f'{key} no longer needs a line'
        assert column not in _monetary_columns(table), f'{key} is marked'


@pytest.mark.parametrize('name, kind, note, expected', [
    ('Sale_price', 'float', '', True),
    ('Rent', 'float', '', True),
    ('Transport', 'float', 'What the trip cost, in local currency.', True),
    ('Sale_price', 'str', '', False),
    ('CurrentUse', 'float', '', False),
    ('Quantity_sold', 'float', '', False),
])
def test_the_rule_itself(name, kind, note, expected):
    assert _looks_like_money(name, [('x', kind, note)]) is expected


@pytest.mark.parametrize('table, columns', [
    ('crop_production', ['Value_seed', 'Value_given', 'Value_lost']),
    ('plot_labor', ['WageRateMen', 'WageRateWomen', 'WageRateChildren']),
    ('plot_inputs', ['Acquisition_value']),
    ('assets', ['FarmValue', 'NonFarmValue', 'TotalValue']),
])
def test_the_conversion_scales_them_once(table, columns):
    import pandas as pd
    from lsms_library.conversion import _load_factors, convert

    index = pd.MultiIndex.from_tuples([('2010-11', 'a', 'UGX')], names=['t', 'i', 'currency'])
    df = pd.DataFrame({c: [1000.0] for c in columns} | {'Quantity': [7.0]}, index=index)
    assert set(columns) <= _monetary_columns(table)
    out = convert(df, 'FX', country='Uganda', interview_dates={})
    f = _load_factors()
    rate = f[(f.Country == 'Uganda') & (f._date <= '2010-01-01')]['FX'].iloc[-1]
    for c in columns:
        assert out[c].iloc[0] == pytest.approx(1000.0 / rate)
    assert out['Quantity'].iloc[0] == 7.0


def test_feature_warns_once_when_the_whole_table_is_unmarked(monkeypatch):
    import warnings

    import pandas as pd
    import lsms_library as ll
    from lsms_library.errors import NumeraireUnavailableWarning

    class LocalLabor:
        def __init__(self, name, **kwargs):
            self.name = name

        def labor(self):
            return pd.DataFrame({'Earnings': [100.0]},
                                index=pd.MultiIndex.from_tuples(
                                    [('2010-11', 'a')], names=['t', 'i']))

    monkeypatch.setattr(ll, 'Country', LocalLabor)
    labor = ll.Feature('labor')
    labor._countries = ['Uganda', 'Malawi']
    with warnings.catch_warnings():
        warnings.simplefilter('error', NumeraireUnavailableWarning)
        local = labor()
        pd.testing.assert_frame_equal(labor(currency='column'), local)
        with pytest.raises(ValueError, match='currency'):
            labor(currency='unknown', numeraire='FX')
    with pytest.warns(NumeraireUnavailableWarning, match='labor.*FX.*local currency') as got:
        result = labor(numeraire='FX')
    assert sum(w.category is NumeraireUnavailableWarning for w in got) == 1
    pd.testing.assert_frame_equal(result, local)
    assert result['Earnings'].tolist() == [100.0, 100.0]
    assert 'currency' not in result.index.names


def test_feature_identifies_country_with_no_convertible_columns(monkeypatch):
    import pandas as pd
    import lsms_library as ll
    from lsms_library.conversion import convert
    from lsms_library.errors import NumeraireUnavailableWarning

    class LocalAssets:
        def __init__(self, name, **kwargs):
            self.name = name

        def assets(self, numeraire):
            local = self.name == 'Uganda'
            idx = pd.MultiIndex.from_tuples(
                [('2010-11', 'a', 'hoe', 'UGX' if local else 'MWK')],
                names=['t', 'i', 'j', 'currency'])
            data = {'Quantity': [2]} if local else {'Value': [100.0]}
            return convert(pd.DataFrame(data, index=idx), numeraire,
                           country=self.name, interview_dates={})

    monkeypatch.setattr(ll, 'Country', LocalAssets)
    assets = ll.Feature('assets')
    assets._countries = ['Uganda', 'Malawi']
    with pytest.warns(NumeraireUnavailableWarning, match='FX.*Uganda') as got:
        out = assets(numeraire='FX')
    assert sum(w.category is NumeraireUnavailableWarning for w in got) == 1
    assert out.loc['Uganda'].index.get_level_values('currency').tolist() == ['UGX']
    assert out.loc['Malawi'].index.get_level_values('currency').tolist() == ['FX']
    assert out.loc['Uganda', 'Quantity'].item() == 2
    assert 0 < out.loc['Malawi', 'Value'].item() < 100
