"""Nigeria W1-W3 fertilizer channels are read by the file's own labels (GH #2373).

The 2012-13 (W2) form asks who in the household paid before each fertilizer
purchase (Q13, Q25), so its purchase questions sit later than W1's: the type
and kilograms are ``s11dq15`` / ``s11dq16`` from the first source and
``s11dq27`` / ``s11dq28`` from the second (questionnaire
``GHS_Panel_PP_Agriculture.pdf``, Section 11D, pp. 20 and 22).
``plot_inputs.py`` read W1's numbers there (``s11dq14`` / ``s11dq15``,
``s11dq25a`` / ``s11dq26``): a supplier code as the type and a type code as the
amount.  The constructor dropped what that produced without a word, so 2012Q3
served 155 NPK rows against 1,358 in 2010Q3, 56 of them a payer's roster id
read as a fertilizer type.

``fert_rows_long_typed`` now maps a type by the value label the file gives it,
never by the bare code, and stops the build (``FertilizerChannelError``) on a
channel the file does not label as a type and a quantity.  A positive amount
with no type answer is not served and is counted (``FertilizerChannelWarning``).

Unit tier: synthetic frames and the script's own text.  Data tier
(``requires_s3``): the real files' labels for every channel the script reads,
the old W2 columns on the real file, and the served table.
"""
import ast
import importlib.util
import re
import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root

NIGERIA = countries_root() / 'Nigeria'
SCRIPT = NIGERIA / '_' / 'plot_inputs.py'
W2_FILE = '2012-13/Data/Post Planting Wave 2/Agriculture/sect11d_plantingw2.dta'
#: The W2 channels as the questionnaire numbers them (left-over, free, first and
#: second purchase).
W2_CHANNELS = [('s11dq3', 's11dq4'), ('s11dq7', 's11dq8'),
               ('s11dq15', 's11dq16'), ('s11dq27', 's11dq28')]
#: What plot_inputs.py read before GH #2373.
W2_OLD_PURCHASES = [('s11dq14', 's11dq15'), ('s11dq25a', 's11dq26')]


@pytest.fixture(scope='module')
def ng():
    spec = importlib.util.spec_from_file_location('nigeria_2373', NIGERIA / '_' / 'nigeria.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


LABELS = {'npk': 'NPK', 'urea': 'Urea', 'composite manure': 'Organic Fertilizer',
          'other (specify)': 'Other Inorganic Fertilizer'}


def frames(types, labels, qty, qty_dec=None):
    raw = pd.DataFrame({'hh': [str(k) for k in range(len(types))], 'plot': 1,
                        'type': types, 'q': qty})
    dec = raw.assign(type=labels, q=qty if qty_dec is None else qty_dec)
    return raw, dec


def build(ng, raw, dec, purchased=True):
    return ng.fert_rows_long_typed(
        raw, dec, 'hh', 'plot',
        [{'type': 'type', 'qty': 'q', 'unit': None, 'purchased': purchased}], LABELS)


# --------------------------------------------------------------------------
# 1. unit tier: the constructor
# --------------------------------------------------------------------------

def test_type_is_read_by_its_label_not_its_code(ng):
    # W3's e-wallet column labels code 3 OTHER, not composite manure: a code map
    # copied from another column would serve it as manure.
    raw, dec = frames([1., 2., 3., 4.], ['npk', 'UREA', '3. OTHER (SPECIFY)', 'Composite Manure'],
                      [10., 20., 30., 40.])
    out = build(ng, raw, dec).set_index('i')
    assert out['input'].to_dict() == {'0': 'NPK', '1': 'Urea',
                                      '2': 'Other Inorganic Fertilizer', '3': 'Organic Fertilizer'}
    assert out['Quantity_purchased'].tolist() == [10., 20., 30., 40.]


def test_unlabelled_type_answers_stop_the_build(ng):
    # W2 s11dq25a: who paid, a roster id 1 or 2 with no value labels.
    raw, dec = frames([1., 2., None], [1., 2., None], [5., 5., None])
    with pytest.raises(ng.FertilizerChannelError, match=r'2 type answers name no fertilizer'):
        build(ng, raw, dec)


def test_text_codes_as_type_stop_the_build(ng):
    # W2 s11dq14: the supplier's network code, 'N1', 'N2', blank.
    raw, dec = frames(['N1', 'N2', ''], ['N1', 'N2', ''], [1., 2., None])
    with pytest.raises(ng.FertilizerChannelError, match=r'2 type answers name no fertilizer'):
        build(ng, raw, dec)


def test_a_labelled_quantity_column_stops_the_build(ng):
    # W2 s11dq15 read as an amount: numbers in the raw frame, labels decoded.
    raw, dec = frames([1., 2.], ['NPK', 'UREA'], [1., 2.], qty_dec=['NPK', 'UREA'])
    with pytest.raises(ng.FertilizerChannelError, match=r'not an unlabelled number'):
        build(ng, raw, dec)


def test_a_text_quantity_column_stops_the_build(ng):
    # W2 s11dq26: the second supplier's network code, text.
    raw, dec = frames([1., 2.], ['NPK', 'UREA'], ['N1', ''])
    with pytest.raises(ng.FertilizerChannelError, match=r'not an unlabelled number'):
        build(ng, raw, dec)


def test_a_missing_column_stops_the_build(ng):
    raw, dec = frames([1.], ['NPK'], [1.])
    with pytest.raises(ng.FertilizerChannelError, match=r'no column'):
        ng.fert_rows_long_typed(raw, dec, 'hh', 'plot',
                                [{'type': 'type', 'qty': 'q2', 'unit': None,
                                  'purchased': True}], LABELS)


def test_an_untyped_amount_is_counted_and_not_served(ng):
    raw, dec = frames([1., None, None], ['NPK', None, None], [10., 7., 0.])
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        out = build(ng, raw, dec)
    found = [str(w.message) for w in seen if issubclass(w.category, ng.FertilizerChannelWarning)]
    assert found == ['plot_inputs fertilizer type/q: 1 positive amounts have no type '
                     'answer and are not served: household 1; plot 1; amount 7.0']
    assert out['i'].tolist() == ['0']


def test_a_plot_on_two_rows_stops_the_build(ng):
    # The rows are grouped by (plot, type), which would sum the two.
    raw, dec = frames([1., 1.], ['NPK', 'NPK'], [10., 20.])
    raw['hh'] = dec['hh'] = '7'
    with pytest.raises(ng.FertilizerChannelError,
                       match=r'1 plots appear on more than one row.*household 7; plot 1'):
        build(ng, raw, dec)


def test_the_error_is_never_read_as_a_failed_build(ng):
    # A Failure Must Not Read as Absence (GH #1546): not one of the builtins
    # the derived-table handlers catch.
    assert not issubclass(ng.FertilizerChannelError,
                          (FileNotFoundError, KeyError, ValueError, RuntimeError))


# --------------------------------------------------------------------------
# 2. unit tier: the script's own wiring
# --------------------------------------------------------------------------

def script_calls():
    """Every input constructor call in plot_inputs.py, in order: (wave, file,
    constructor, [spec dicts]), the file being the last `_read` bound to the
    call's first argument."""
    tree = ast.parse(SCRIPT.read_text())
    files, calls = {}, []
    for node in tree.body:
        if (isinstance(node, ast.Assign) and isinstance(node.value, ast.Call)
                and getattr(node.value.func, 'id', None) == '_read'):
            path = node.value.args[0].value
            for name in node.targets[0].elts:
                files[name.id] = path
        call = node.value if isinstance(node, ast.Expr) else None
        if (isinstance(call, ast.Call) and getattr(call.func, 'attr', None) == 'append'
                and isinstance(call.args[0], ast.Call)):
            inner = call.args[0]
            func = getattr(inner.func, 'id', None)
            if func not in ('fert_rows_long_typed', 'fert_rows_wide_typed', 'chem_rows'):
                continue
            listing = next(k.value for k in inner.keywords if k.arg in ('channels', 'specs'))
            specs = []
            for d in listing.elts:
                spec = {}
                for k in d.keywords:
                    v = k.value
                    spec[k.arg] = (v.id if isinstance(v, ast.Name) else
                                   [e.value for e in v.elts] if isinstance(v, ast.List) else v.value)
                specs.append(spec)
            path = files[inner.args[0].id]
            calls.append((re.match(r'\.\./(\d{4}-\d{2})/', path).group(1), path[3:], func, specs))
    return calls


def test_the_w2_block_reads_the_questionnaires_columns():
    long = [(w, f, s) for w, f, func, s in script_calls() if func == 'fert_rows_long_typed']
    assert [w for w, _, _ in long] == ['2010-11', '2012-13', '2015-16']
    wave, path, specs = long[1]
    assert path == W2_FILE
    assert [(s['type'], s['qty']) for s in specs] == W2_CHANNELS
    assert [s['purchased'] for s in specs] == [False, False, True, True]


# --------------------------------------------------------------------------
# 3. data tier: the files' own labels, the old columns, the served table
# --------------------------------------------------------------------------

def _meta(rel):
    pyreadstat = pytest.importorskip('pyreadstat')
    from lsms_library.data_access import get_data_file
    path = get_data_file(str(NIGERIA / rel))
    assert path is not None, rel
    return pyreadstat.read_dta(str(path), metadataonly=True)[1]


#: What a quantity column's variable label must name, by input (W5 spells
#: organic 'org' and other inorganic 'other inorg').
INPUT_WORDS = {'INPUT_NPK': r'\bnpk\b', 'INPUT_UREA': r'\burea\b',
               'INPUT_FERT_OTHER': r'\bother\b', 'INPUT_ORGANIC': r'(?<!in)\borg(anic)?\b',
               'INPUT_PESTICIDE': r'pesticide', 'INPUT_HERBICIDE': r'herbicide'}
UNIT_WORDS = r'kilogram|gram|litre|liter'


@pytest.mark.requires_s3
@pytest.mark.parametrize('call', range(len(script_calls())))
def test_every_channel_reads_the_column_its_label_names(call, ng):
    """Section 11D and 11C2 in all five waves: each column the script reads is,
    by the file's own variable label, what the script takes it for."""
    wave, rel, func, specs = script_calls()[call]
    m = _meta(rel)
    var = {c: (m.column_names_to_labels.get(c) or '').lower() for c in m.column_names}
    vals = m.variable_value_labels
    for s in specs:
        if func == 'fert_rows_long_typed':
            assert 'type' in var[s['type']], (wave, s, var[s['type']])
            named = {ng._fert_type_label(v) for v in vals[s['type']].values()}
            assert named == set(LABELS), (wave, s['type'], named)
            assert re.search(r'quantit|qty', var[s['qty']]), (wave, s, var[s['qty']])
            assert s['qty'] not in vals, (wave, s['qty'], 'labelled like a code')
        elif s.get('qty_cols'):
            own, rented = (var[c] for c in s['qty_cols'])
            assert s['input'] == 'INPUT_ANIMAL'
            assert all('animal' in x and 'days' in x for x in (own, rented)), (wave, own, rented)
            assert 'own' in own and 'rent' in rented, (wave, own, rented)
        else:
            assert re.search(r'quantit|qty', var[s['qty']]), (wave, s, var[s['qty']])
            assert re.search(INPUT_WORDS[s['input']], var[s['qty']]), (wave, s, var[s['qty']])
        if s.get('unit'):
            assert re.search(UNIT_WORDS, ' '.join(vals[s['unit']].values()).lower()), (wave, s['unit'])


def _w2():
    from lsms_library.local_tools import get_dataframe
    return (get_dataframe(NIGERIA / W2_FILE, convert_categoricals=False),
            get_dataframe(NIGERIA / W2_FILE, convert_categoricals=True))


@pytest.mark.requires_s3
@pytest.mark.parametrize('typ, qty', W2_OLD_PURCHASES)
def test_the_old_w2_purchase_columns_stop_the_build(typ, qty, ng):
    raw, dec = _w2()
    with pytest.raises(ng.FertilizerChannelError, match=re.escape(f'{typ}/{qty}')):
        ng.fert_rows_long_typed(raw, dec, 'hhid', 'plotid',
                                [{'type': typ, 'qty': qty, 'unit': None, 'purchased': True}],
                                LABELS)


#: Positive amounts with no type answer, by wave and channel: not served, and
#: counted in a FertilizerChannelWarning by the script's own channels.
UNTYPED = {('2010-11', 's11dq3/s11dq4'): 2, ('2010-11', 's11dq7/s11dq8'): 3,
           ('2010-11', 's11dq14/s11dq15'): 5, ('2012-13', 's11dq15/s11dq16'): 5,
           ('2015-16', 's11dq15/s11dq16a'): 2}


@pytest.mark.requires_s3
def test_untyped_amounts_by_channel(ng):
    from lsms_library.local_tools import get_dataframe
    got = {}
    for wave, rel, func, specs in script_calls():
        if func != 'fert_rows_long_typed':
            continue
        raw = get_dataframe(NIGERIA / rel, convert_categoricals=False)
        dec = get_dataframe(NIGERIA / rel, convert_categoricals=True)
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter('always')
            ng.fert_rows_long_typed(raw, dec, 'hhid', 'plotid', specs, LABELS)
        for w in seen:
            if issubclass(w.category, ng.FertilizerChannelWarning):
                where, n = re.match(r'plot_inputs fertilizer (\S+): (\d+) ', str(w.message)).groups()
                got[(wave, where)] = int(n)
    assert got == UNTYPED


#: Served fertilizer rows and rows with Purchased True, by wave and input
#: (cold build, 2026-12-23).  2012Q3 was NPK 155 / 0, Urea 46 / 0, Organic 117 / 0
#: and Other Inorganic 8 / 0 when the purchases were read from s11dq14 / s11dq26.
FERT_ROWS = {
    ('2010Q3', 'NPK'): (1358, 1290), ('2010Q3', 'Urea'): (679, 652),
    ('2010Q3', 'Organic Fertilizer'): (126, 51), ('2010Q3', 'Other Inorganic Fertilizer'): (66, 49),
    ('2012Q3', 'NPK'): (1423, 1381), ('2012Q3', 'Urea'): (621, 596),
    ('2012Q3', 'Organic Fertilizer'): (150, 35), ('2012Q3', 'Other Inorganic Fertilizer'): (50, 42),
    ('2015Q3', 'NPK'): (1399, 1315), ('2015Q3', 'Urea'): (741, 690),
    ('2015Q3', 'Organic Fertilizer'): (1285, 1), ('2015Q3', 'Other Inorganic Fertilizer'): (35, 35),
    ('2018Q3', 'NPK'): (2125, 0), ('2018Q3', 'Urea'): (1538, 0),
    ('2018Q3', 'Organic Fertilizer'): (1628, 0), ('2018Q3', 'Other Inorganic Fertilizer'): (36, 0),
    ('2023Q3', 'NPK'): (1085, 0), ('2023Q3', 'Urea'): (888, 0),
    ('2023Q3', 'Organic Fertilizer'): (993, 0), ('2023Q3', 'Other Inorganic Fertilizer'): (25, 0),
}


@pytest.mark.requires_s3
def test_every_w2_amount_is_served_from_its_own_channel():
    from lsms_library.country import Country
    from lsms_library.local_tools import format_id
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        country = Country('Nigeria')
        flat = country.plot_inputs().reset_index()
    fert = flat[flat['input'].isin(LABELS.values())]
    got = {(t, k): (len(g), int(g['Purchased'].eq(True).sum()))
           for (t, k), g in fert.groupby(['t', 'input'])}
    assert got == FERT_ROWS
    # 2012Q3: every typed positive amount, by channel, from the file itself.
    raw, dec = _w2()
    ids = country.updated_ids.get('2012Q3', {})
    parts = []
    for n, (typ, qty) in enumerate(W2_CHANNELS):
        part = pd.DataFrame({
            'i': raw['hhid'].map(format_id).map(lambda x: ids.get(x, x)),
            'plot_id': raw['plotid'].map(format_id),
            'input': dec[typ].astype('string').str.casefold().map(LABELS),
            'kg': pd.to_numeric(raw[qty], errors='coerce'),
            'purchase': n >= 2})
        parts.append(part[part['input'].notna() & (part['kg'] > 0)])
    want = pd.concat(parts)
    key = ['i', 'plot_id', 'input']
    total = want.groupby(key)['kg'].sum()
    bought = want[want['purchase']].groupby(key)['kg'].sum()
    # 2,014 + 58 positive purchase amounts, of which 5 have no type answer.
    assert int(want['purchase'].sum()) == 2014 + 58 - 5
    served = fert[fert['t'].eq('2012Q3')].astype({k: str for k in key}).set_index(key)
    assert served.index.is_unique
    has = served['Quantity'].notna()
    assert set(served.index[has]) == set(total.index)
    pd.testing.assert_series_equal(served.loc[total.index, 'Quantity'].astype('float64'),
                                   total, check_names=False)
    pd.testing.assert_series_equal(served.loc[bought.index, 'Quantity_purchased'].astype('float64'),
                                   bought, check_names=False)
    assert served.loc[bought.index, 'Purchased'].eq(True).all()
