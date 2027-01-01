"""Selected H carrier: invented independent row/field oracle; no source IO."""
import ast
import importlib.util
from pathlib import Path
import re
import sys
import warnings

import numpy as np
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal
import yaml

from lsms_library.paths import countries_root

ROOT = Path(__file__).resolve().parents[1]
MW = countries_root() / 'Malawi'
BASE = 'cf5637114ed513b774ebae929e57f8252e8f4de2'
KEYS = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
HALVES = [('2010-11', 'Full_Sample'), ('2013-14', 'single'),
          ('2016-17', 'Cross_Sectional'), ('2016-17', 'Panel'),
          ('2019-20', 'Cross_Sectional'), ('2019-20', 'Panel')]
# Independent literal own field oracle, not generated from production bindings.
SLOTS = {'Full_Sample': [('ag_h07a', 'ag_h07b', 'ag_h10', 'purchase:first'),
                         ('ag_h16a', 'ag_h16b', 'ag_h19', 'purchase:first'),
                         ('ag_h26a', 'ag_h26b', 'ag_h29', 'purchase:second')],
         'single': [('ag_h16a', 'ag_h16b', 'ag_h19', 'purchase:first'),
                    ('ag_h26a', 'ag_h26b', 'ag_h29', 'purchase:second')],
         'Cross_Sectional': [('ag_h07a', 'ag_h07b', 'ag_h10', 'purchase:first')],
         'Panel': [('ag_h16a', 'ag_h16b', 'ag_h19', 'purchase:first'),
                   ('ag_h26a', 'ag_h26b', 'ag_h29', 'purchase:second')]}
UNITS = {1: 'Gram', 2: 'Kilogramme', 5: '3.7 kg Bag', 6: '5 kg Bag',
         8: '50 kg Bag', 9: 'Other (Specify)', 77: 'Seed unit code 77'}


@pytest.fixture(scope='module')
def mw():
    spec = importlib.util.spec_from_file_location('malawi_1190_selected', MW / '_/malawi.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def source(mw, wave, half):
    s = next(s for s in mw._SEED_LINE_SOURCES[wave] if s['half'] == half)
    return mw._seed_source_reference(MW / wave / s['h'])


def hframe(n=9):
    d = pd.DataFrame({'hhid': ['h'] * n, 'ag_h0b': [1] * n,
        'ag_h0c': [1] * n, 'crop_code': [1] * n, 'ag_h05': [1] * n})
    for q, u, v in [('ag_h07a', 'ag_h07b', 'ag_h10'),
                    ('ag_h16a', 'ag_h16b', 'ag_h19'),
                    ('ag_h26a', 'ag_h26b', 'ag_h29')]:
        d[q] = [0., -2., 1.25, 2.5, 5., np.nan, 7., 8., 9.][:n]
        d[u] = [1, 2, 5, 6, 8, 9, 77, np.nan, 2][:n]
        d[v] = [4., -6., np.nan, 0., 10., 20., 30., 40., 50.][:n]
    for q, u, f in [('ag_h36a', 'ag_h36b', 'ag_h34'),
                    ('ag_h38a', 'ag_h38b', 'ag_h37')]:
        d[q] = [0., -3., 1.5, 2.5, 4., np.nan, 7., 8., 9.][:n]
        d[u] = [2, 5, 6, 8, 9, 77, np.nan, 77, 1][:n]
        d[f] = [1, 2, np.nan, 2, 1, 1, np.nan, 1, 2][:n]
    # Native blanks and conflicting source answers, plus forbidden value decoys.
    d['ag_h35'] = ''; d['ag_h35__0'] = 7
    d['ag_h39a'] = 4; d['ag_h06'] = 'source literal'
    d['ag_h09'] = 111.; d['ag_h40'] = 222.
    d['ag_h36_1a'] = 333.; d['ag_h36_1b'] = 444.
    if n > 1:
        d.loc[n-2, ['ag_h0b', 'ag_h0c', 'crop_code']] = 999
    d.loc[n-1, ['ag_h0b', 'ag_h0c', 'crop_code']] = np.nan
    d.index = [44] * n  # DataFrame labels are not release positions.
    return d


def components(mw, h, wave='2013-14', half='single', positions=None, ref=None):
    return mw._seed_acquisition_block(h, t=wave, source_half=half,
        source_ref=source(mw, wave, half) if ref is None else ref,
        row_positions=list(range(len(h))) if positions is None else positions)


def plain(x):
    return None if pd.isna(x) else x


def oracle(h, wave, half, positions, ref):
    cropcol = 'ag_h0b' if wave == '2010-11' else 'ag_h0c' if wave == '2013-14' else 'crop_code'
    slots = list(SLOTS[half])
    if half != 'Cross_Sectional':
        slots += [('ag_h36a', 'ag_h36b', None, 'purchase:third')]
    slots += [('ag_h38a', 'ag_h38b', None, 'gift')]
    expected = []
    for pos, (_, r) in zip(positions, h.iterrows()):
        for q, u, v, kind in slots:
            if q not in h:
                continue
            # A purchase needs a quantity or a payment, 0 included, and no crop name
            # (rulings 2026-12-24, #2395); the others need a quantity and a crop.
            if pd.isna(r[q]) and (v is None or v not in h or pd.isna(r[v])):
                continue
            if v is None and pd.isna(r[cropcol]):
                continue
            unit = None if pd.isna(r[q]) else 'Unknown' if pd.isna(r[u]) else UNITS[r[u]]
            expected.append((f'row:{ref}:{pos}/field:{q}', plain(r[q]), unit,
                             r[v] if v else pd.NA, kind, pos, q))
    return expected


def exact(a, b):
    assert_frame_equal(a, b, check_exact=True)
    assert a.attrs == b.attrs
    assert a.dtypes.equals(b.dtypes)
    assert a.isna().equals(b.isna())
    for col in a.select_dtypes(include='number'):
        keep = a[col].notna()
        np.testing.assert_array_equal(a.loc[keep, col].to_numpy(), b.loc[keep, col].to_numpy())


@pytest.mark.parametrize('wave,half', HALVES)
def test_independent_source_row_field_oracle(mw, wave, half):
    h = hframe(); before = h.copy(deep=True)
    positions = [0, 2, 3, 6, 9, 12, 15, 20, 22]
    got = components(mw, h, wave, half, positions)
    expected = oracle(h, wave, half, positions, source(mw, wave, half))
    assert got.index.get_level_values('input_obs').tolist() == [x[0] for x in expected]
    assert [plain(x) for x in got.Acquisition_quantity] == [x[1] for x in expected]
    assert [plain(x) for x in got.Acquisition_unit] == [x[2] for x in expected]
    assert got.Acquisition_kind.tolist() == [x[4] for x in expected]
    assert got.Source_row.tolist() == [x[5] for x in expected]
    assert got.Component_field.tolist() == [x[6] for x in expected]
    for (_, r), e in zip(got.iterrows(), expected):
        assert pd.isna(r.Acquisition_value) if pd.isna(e[3]) else r.Acquisition_value == e[3]
        native = h.iloc[positions.index(e[5])]
        for col in h:
            if col.startswith('ag_h') or col == ('crop_code' if wave in ['2016-17','2019-20'] else 'ag_h0b' if wave == '2010-11' else 'ag_h0c'):
                # GH #2031 (ii): the nine answers whose type differs across waves
                # are served as their recorded text, a number as its str().
                want = (str(native[col]) if col in mw._H_TEXT_ACROSS_WAVES
                        and not pd.isna(native[col]) else native[col])
                assert pd.isna(r[col]) if pd.isna(native[col]) else r[col] == want
    assert set(got.index.get_level_values('plot_id')) == {'Farm-level'}
    assert set(got.index.get_level_values('u')) == {'Unknown'}
    assert got.Acquisition_quantity.dtype == pd.Float64Dtype()
    assert got.Acquisition_flag.dtype == pd.BooleanDtype()
    assert got.Source_row.dtype == pd.Int64Dtype()
    assert got.Carrier_role.eq('reported_H_component').all()
    exact(h, before)


@pytest.mark.parametrize('flag', [1, 2, None])
@pytest.mark.parametrize('quantity', [0., -2., 1.5, None])
def test_literal_third_and_gift_flags_decoys(mw, flag, quantity):
    h = hframe(1)
    h[['ag_h16a', 'ag_h19', 'ag_h26a', 'ag_h29']] = np.nan
    h['ag_h0c'] = 1
    for q, f in [('ag_h36a','ag_h34'), ('ag_h38a','ag_h37')]:
        h[q] = quantity; h[f] = flag
    out = components(mw, h)
    assert len(out) == (0 if quantity is None else 2)
    if quantity is None:
        return
    assert out.Acquisition_quantity.tolist() == [quantity, quantity]
    assert out.Acquisition_value.isna().all()
    assert out.Acquisition_flag.isna().all() if flag is None else out.Acquisition_flag.eq(flag == 1).all()
    assert out.iloc[0].Acquisition_source == ''
    assert out.iloc[0].Source_answer_field == 'ag_h35'
    assert out.iloc[0].ag_h36_1a == 333.


def legacy(mw, wave='2013-14', half='single'):
    g = pd.DataFrame({'hhid':['h','h','z','x'], 'plotkey':['p','p2',None,'p'],
        'code':[1,1,1,1], 'q':[3.,pd.NA,pd.NA,2.], 'u':[1,2,2,2]})
    seeds = mw._seed_block(g, hhid='hhid', plotkey='plotkey', cropcode='code',
        qty='q', unit='u', source_ref='invented-G', source_half=half, row_positions=[0,1,2,3])
    h = hframe(1).assign(hhid='x', crop_code=1)
    purchase = mw._seed_purchase_block(h, hhid='hhid', cropcode='crop_code',
        qty_cols=['ag_h16a'], unit_cols=['ag_h16b'], value_cols=['ag_h19'], source_half=half)
    gift = mw._seed_gift_block(h, hhid='hhid', cropcode='crop_code', source_half=half)
    d = pd.DataFrame({'i':['x','x'], 'plot_id':['p','p'], '_input_code':[4,4],
        'crop':[pd.NA,pd.NA], 'Quantity':pd.array([4.,5.],dtype='Float64'),
        'u':['Kilogramme','Kilogramme'], 'Improved':pd.array([pd.NA]*2,dtype='boolean'),
        'Applied':pd.array([True,True],dtype='boolean')})
    return mw.assemble_plot_inputs(wave, [seeds, d], [purchase], [gift])


def test_append_full_legacy_payload_attrs_and_application_consumers(mw):
    from lsms_library.transformations import seed_kg, nitrogen_kg, fertilizer_rate
    old = legacy(mw); old.attrs['country'] = 'Malawi'; old.attrs['proof'] = {'typed': (1,False)}
    h = hframe().assign(hhid=['h','x','only-H','h','z','z','only-H','z','z'])
    new = mw._append_seed_acquisitions(old, [components(mw,h)])
    exact(new.loc[old.index, old.columns], old)
    extra = new.iloc[len(old):]
    assert extra[list(old)].isna().all().all()
    assert new.loc[old.index, extra.columns.difference(old.columns)].isna().all().all()
    area = pd.DataFrame({'Area':[2.,3.,4.]}, index=pd.MultiIndex.from_tuples(
        [('2013-14','x','p'),('2013-14','h','p'),('2013-14','h','p2')], names=['t','i','plot_id']))
    area.attrs['country'] = 'Malawi'
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        for fn in (seed_kg, nitrogen_kg):
            a,b = fn(old),fn(new)
            # GH #2449 reports excluded acquisition-only rows separately; every
            # other attr and every served value/mask/dtype stays exact.
            if fn is seed_kg:
                assert a.attrs['seed_partial_plots'].pop('lines_acquisition_only') == 0
                assert b.attrs['seed_partial_plots'].pop('lines_acquisition_only') == len(extra)
            else:
                assert a.attrs['nitrogen_input_match'].pop('acquisition_only_rows') == 0
                assert b.attrs['nitrogen_input_match'].pop('acquisition_only_rows') == len(extra)
            exact(a,b)
            assert 'Farm-level' not in b.index.get_level_values('plot_id')
        for nutrient in ('N','product'):
            exact(fertilizer_rate(old, area, nutrient=nutrient),
                  fertilizer_rate(new, area, nutrient=nutrient))
    assert len(extra) > 0 and extra.Quantity.isna().all() and extra.Applied.isna().all()


@pytest.mark.parametrize('positions', [[0,0],[-1,2],[True,1],[0],[None,2],[0.5,2]])
def test_malformed_positions_refuse(mw, positions):
    with pytest.raises((ValueError,TypeError)):
        components(mw,hframe(2),positions=positions)


@pytest.mark.parametrize('bad', ['', 'Malawi/path', 'Malawi/2013-14/Data/AG_MOD_H_13.dta@dvc:AG_MOD_H_13.dta:'+'0'*64])
def test_source_or_hash_mismatch_refuses(mw,bad):
    with pytest.raises(ValueError, match='source/sidecar'):
        components(mw,hframe(2),ref=bad)


def test_colliding_components_and_legacy_identity_refuse(mw):
    h = hframe(2); extra = components(mw,h); old = legacy(mw)
    with pytest.raises(ValueError,match='colliding'):
        mw._append_seed_acquisitions(old,[extra,extra])
    collision=extra.copy(); collision.index=collision.index.set_levels(
        [old.index.get_level_values('input_obs')[0]]+list(collision.index.levels[-1][1:]),level='input_obs')
    with pytest.raises(ValueError,match='colliding'):
        mw._append_seed_acquisitions(old,[collision])
    h['hhid']=None
    with pytest.raises(ValueError,match='household'):
        components(mw,h)


def test_equal_records_slots_and_binding_limitations(mw):
    h=hframe(2).assign(ag_h0c=1,ag_h16a=2.,ag_h19=10.,ag_h26a=2.,ag_h29=10.)
    h['ag_h36a']=np.nan; h['ag_h38a']=np.nan
    out=components(mw,h,positions=[7,9])
    assert out.Acquisition_quantity.tolist()==[2.,2.,2.,2.]
    assert out.index.get_level_values('input_obs').is_unique
    assert out.Binding_status.str.contains('truncated').all()
    out=components(mw,h,'2016-17','Cross_Sectional')
    assert out.Binding_status.str.contains('Other_Specify').all()
    assert not out.Acquisition_kind.eq('purchase:third').any()
    h['ag_h38a']=1.
    out=components(mw,h,'2016-17','Panel')
    assert out.loc[out.Acquisition_kind.eq('gift'),'Binding_status'].str.contains('OTHER_UNIT').all()


def old_source(rel):
    # Pinned source operands also work on the project's shallow CI checkout.
    if rel == 'lsms_library/transformations.py':
        name = 'nitrogen_kg.py.txt'
    elif rel.endswith('/malawi.py'):
        name = 'malawi.py.txt'
    else:
        name = rel.split('/')[3] + '-plot_inputs.py.txt'
    return (ROOT / 'tests/fixtures/malawi1190_source_baseline' / name).read_text()


def _reverse_modern_perennial_sale_hooks(tree):
    # Project the shared functions onto their historical defaults. This is
    # narrower than exempting entire shared functions from the inverse.
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}

    def remove_keyword(fn, name, value):
        arg, = fn.args.kwonlyargs
        assert arg.arg == name and arg.annotation is None and arg.type_comment is None
        default, = fn.args.kw_defaults
        assert isinstance(default, ast.Constant) and default.value is value
        fn.args.kwonlyargs.clear()
        fn.args.kw_defaults.clear()

    def remove_guard(fn, source):
        # An inactive arm can still change the enclosing function's scope
        # or kind (for example, yield makes the whole function a generator).
        expected, = ast.parse(source).body
        guard, = [node for node in fn.body
                  if isinstance(node, ast.If) and ast.dump(node.test) == ast.dump(expected.test)]
        assert ast.dump(guard) == ast.dump(expected)
        fn.body.remove(guard)

    attach = functions['_attach_sales']
    remove_keyword(attach, 'preserve_answer_masks', False)
    # #2775 preserves the masks in both sums on every route. Keep the
    # legacy default but refuse any remaining conditional use of it.
    assert not any(isinstance(n, ast.Name) and n.id == 'preserve_answer_masks'
                   for n in ast.walk(attach))

    inputs = functions['_inputs_sale_basis']
    remove_keyword(inputs, 'pieces', None)
    expected, = ast.parse(
        'harvest, sale, raw = _crop_pieces(wave) if pieces is None else pieces'
    ).body
    assignment, = [node for node in inputs.body if ast.dump(node) == ast.dump(expected)]
    assignment.value = assignment.value.body

    remove_guard(functions['inputs_sale_basis_wildcard'], '''
if wave == '2024-25':
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    d = countries_root() / 'Malawi' / wave / 'Data'

    def read(path):
        return get_dataframe(str(d / path), convert_categoricals=False)

    covers = _crop_2024_covers(read('Cross_Sectional/hh_mod_a_filt.dta'),
                              read('Panel/hh_mod_a_filt_24.dta'))
    pieces = _crop_2024_perennial_pieces(
        read('Cross_Sectional/ag_mod_p.dta'), read('Panel/ag_mod_p_24.dta'),
        read('Cross_Sectional/ag_mod_q.dta'), read('Panel/ag_mod_q_24.dta'),
        covers, (p_condition_labels(d / 'Cross_Sectional/ag_mod_p.dta'),
                 p_condition_labels(d / 'Panel/ag_mod_p_24.dta')))
    return _inputs_sale_basis(wave, SALE_BASIS_WILDCARD, pieces=pieces)
''')


def _reverse_sale_coverage(old, new):
    """Undo just the #2775 sale edits, after the #1724 and #2457 checks."""
    previous, current = ({node.name: node for node in tree.body
                          if isinstance(node, ast.FunctionDef)} for tree in (old, new))
    for name in ('_sale_block', '_attach_sales', 'sale_basis_decisions'):
        assert ast.get_docstring(previous[name]) and ast.get_docstring(current[name])
        current[name].body[0] = previous[name].body[0]

    # Check both literal declarations exactly. The new functions are
    # checked by signature with the other modern additions below.
    for declaration in ast.parse("""
_SALE_KEY = ['i', '_crop_code', 'u', 'condition_sold']
_SALE_COUNTS = ['_sale_both', '_sale_quantity_only', '_sale_value_only', '_sale_blank',
                '_sale_unmatched', '_sale_yes', '_sale_no', '_sale_unknown']
""").body:
        match, = [node for node in new.body if ast.dump(node) == ast.dump(declaration)]
        new.body.remove(match)

    def restore(name, source, width=1):
        # In source order, require the exact replacement between its original
        # neighboring statements. Leave everything else to the full inverse.
        before, after = previous[name].body, current[name].body
        block = ast.parse(source).body
        start, = [i for i, node in enumerate(after) if ast.dump(node) == ast.dump(block[0])]
        stop = start + len(block)
        assert [ast.dump(n) for n in after[start:stop]] == [ast.dump(n) for n in block]
        assert ast.dump(after[start - 1]) == ast.dump(before[start - 1])
        assert ast.dump(after[stop]) == ast.dump(before[start + width])
        after[start:stop] = before[start:start + width]

    # Only the two marginal flags in the line frame became joint counts.
    sale = current['_sale_block']
    frame, = [n.value.args[0] for n in sale.body if isinstance(n, ast.Assign)
              and ast.unparse(n.targets[0]) == 'out' and isinstance(n.value, ast.Call)]
    expansion, counts = frame.keys.pop(), frame.values.pop()
    assert expansion is None
    assert ast.dump(counts) == ast.dump(ast.parse(
        '_sale_line_counts(qs, vs, df[sold_flag])', mode='eval').body)
    for key, value in (('_quantity_recorded', 'qs'), ('_value_recorded', 'vs')):
        frame.keys.append(ast.Constant(key))
        frame.values.append(ast.parse(f'{value}.notna().values', mode='eval').body)
    restore('_sale_block', """
qs = (_sale_amount(df[qty_sold]) if qty_sold is not None and qty_sold in df.columns
      else pd.Series(pd.NA, index=df.index, dtype='Float64'))
vs = (_sale_amount(df[value_sold]) if value_sold is not None and value_sold in df.columns
      else pd.Series(pd.NA, index=df.index, dtype='Float64'))
""", width=2)
    restore('_sale_block', 'grp = _group_sales(out)')

    # Both reductions use the same keys. Check the price eligibility calls
    # separately for agreeing donors and conflicting candidate targets.
    attach = '_attach_sales'
    restore(attach, """
skey = _SALE_KEY
sale = _group_sales(_sale_pieces(sale))
""", width=7)
    restore(attach, """
agree = ok_a[ok_a['_branch'] == ''].copy()
agree['logp'] = _sale_log_price(agree)
agree = agree.loc[agree['logp'].notna()]
""", width=3)
    restore(attach, "tier_b['logp'] = _sale_log_price(tier_b)")
    restore(attach, """
carried = ['_hrow', '_srow', 'Quantity_sold', 'Value_sold', 'condition_sold',
           'Sale_gate', 'Sale_coverage', '_branch']
""")
    restore(attach, 'no_sale = ~_sold_answers(ok)')
    restore(attach, """
dec = sale.set_index('_srow')[skey + ['Quantity_sold', 'Value_sold', '_from_module_q',
                                       '_quantity_recorded', '_value_recorded',
                                       'Sale_gate', 'Sale_coverage']].copy()
""")
    tally, = [(node, i) for node in ast.walk(current[attach]) if isinstance(node, ast.Dict)
              for i, key in enumerate(node.keys) if getattr(key, 'value', None) == 'zero_quantity']
    entry, i = tally
    assert ast.dump(entry.values[i]) == ast.dump(ast.parse(
        'int((~qty.gt(0).fillna(False)).sum())', mode='eval').body)
    entry.values[i] = ast.parse('int((~(qty > 0)).sum())', mode='eval').body

    # A blank report occupies a slot. Carry the indicators on the same
    # rows as the two amounts. All other placement checks remain exact.
    restore('derive_other_unit_sale', """
free = (harv['_branch'].isna() & harv['Quantity_sold'].isna()
        & harv['Value_sold'].isna()).to_numpy()
""")
    restore('derive_other_unit_sale', """
for field in ('Sale_gate', 'Sale_coverage'):
    harv.loc[at, field] = pairs[field].array
""", width=0)


def test_old_helper_and_r1_r3_source_inverse_exact():
    rel='lsms_library/countries/Malawi/_/malawi.py'
    old=ast.parse(old_source(rel));new=ast.parse((ROOT/rel).read_text())

    # #926 pinned exactly two tracked UTF-8 Org reads after this fixture's
    # baseline. Require both pins, then reverse only those keyword additions.
    # The rest of _food_text_vocab and every other unexempted node stay exact.
    vocab, = [n for n in new.body
              if isinstance(n, ast.FunctionDef) and n.name == '_food_text_vocab']
    reads = [n for n in ast.walk(vocab) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Name) and n.func.id == 'df_from_orgfile']
    assert len(reads) == 2
    for read in reads:
        codec = [kw for kw in read.keywords if kw.arg == 'encoding']
        assert len(codec) == 1
        assert isinstance(codec[0].value, ast.Constant) and codec[0].value.value == 'utf-8'
        read.keywords.remove(codec[0])

    _reverse_modern_perennial_sale_hooks(new)
    modern = {
        # GH #2457. Identify the new readers by exact signatures. None of
        # the existing Module H assembly or payment functions is exempted.
        '_written_unit_label': 'text, field',
        'derive_written_input_unit': 'lines',
        '_unit_specs': 'wave',
        '_unit_columns': 'raw',
        '_input_unit_lines': 'wave, half, d, g, h, f, *, positions=None',
        'inputs_written_input_unit': 'wave',
        'with_written_input_units': 'frame, answers',
        '_crop_2024_seed_labels': 'label, native',
        '_crop_2024_ids': 'frame, field',
        # GH #1275 (MW24 review N3): the keyword table names the caller's
        # table in the refusal; its default keeps every crop caller unchanged.
        '_crop_2024_covers': "xs_cover, pn_cover, *, table='crop_production'",
        '_crop_2024_select': "frame, field, own_cover, *, omit=(), prefix='', table='crop_production'",
        '_crop_2024_require_columns': 'frame, columns, source',
        '_crop_2024_reported_units': 'frame, unit, text, source',
        # GH #2193: the file's own ag_p09_1 labels, read into condition_native.
        '_crop_2024_perennial_harvest': 'frame, cropcol, half, condition_labels=None',
        '_crop_2024_perennial_sales': 'frame, id_field, half',
        '_crop_2024_perennial_pieces': 'xs_p, pn_p, xs_q, pn_q, covers, condition_labels=(None, None)',
        # Scope of the later #1288 cache fence for the 2024-25 cover only.
        '_refresh_pointer_identity': 'pointer',
        # GH #1967 B/E/F. Independent plot-area and hours derivations.
        'derive_blank_area_unit_acres': 'estimate, unit',
        '_plot_area_estimate': 'estimate, raw_unit',
        '_hours_fields': 'layout',
        'derive_partial_sum_hours': 'labor, layout',
        '_summed_hours_rows': 'hours, layout',
        '_plot_hours_sources': 'wave, table',
        # GH #2142 adds two source replay helpers for plot labor.
        '_labor_days_as_summed': 'raw, whole',
        'plot_labor_inputs': 'wave=None',
        'inputs_blank_area_unit_acres': 'wave',
        'inputs_partial_sum_hours': 'wave',
        # #2775. The raw gate and pair counts and the common price test.
        '_sale_amount': 'column',
        '_crop_2024_reported_sales': 'frame, qty, value, flag, error',
        '_sale_line_counts': 'quantity, value, gate',
        '_sale_labels': 'out',
        '_group_sales': 'frame',
        '_sale_pieces': 'sale',
        '_sale_log_price': 'frame',
        '_serve_no_sales': 'harv, sale_pieces, t=None',
        # GH #2847. The cross-country sale marker, from the two diagnostics.
        'with_sale_response': 'frame',
    }
    error, = [node for node in new.body if isinstance(node, ast.ClassDef)
              and node.name == 'RefreshCoverGenerationError']
    expected_error, = ast.parse(
        'class RefreshCoverGenerationError(Exception):\n'
        '    """The cover was unstable; legacy fallbacks must not serve partial data."""'
    ).body
    assert ast.dump(error) == ast.dump(expected_error)
    assert not any(isinstance(node, ast.ClassDef) and node.name == error.name
                   for node in old.body)
    new.body.remove(error)
    old_functions = {node.name for node in old.body if isinstance(node, ast.FunctionDef)}
    assert not modern.keys() & old_functions
    for name, signature in modern.items():
        fn, = [node for node in new.body if isinstance(node, ast.FunctionDef) and node.name == name]
        expected, = ast.parse(f'def {name}({signature}): pass').body
        # The body runs only when called. Decorators, annotations and
        # defaults can instead affect the module and its older callers.
        assert not fn.decorator_list and fn.returns is None and not getattr(fn, 'type_params', ())
        assert ast.dump(fn.args) == ast.dump(expected.args)

    # GH #2142. Admit only the extra import, literal file map, two
    # docstrings and the provenance column alongside the existing sums.
    labor_import, = ast.parse(
        "from lsms_library.labor_days import MEMBER_DAY_SUM, WEEKS_TIMES_DAYS, "
        "line_keys, union_line_keys").body
    added_import, = [n for n in new.body if ast.dump(n) == ast.dump(labor_import)]
    new.body.remove(added_import)
    for name in ('_sum_products', '_family_labor_pairs'):
        before, = [n for n in old.body if isinstance(n, ast.FunctionDef) and n.name == name]
        after, = [n for n in new.body if isinstance(n, ast.FunctionDef) and n.name == name]
        assert ast.get_docstring(before) and ast.get_docstring(after)
        after.body[0] = before.body[0]
    labor, = [n for n in new.body
              if isinstance(n, ast.FunctionDef) and n.name == 'assemble_plot_labor']
    additions = ast.parse("""
if 'Derivation' not in cat.columns:
    cat['Derivation'] = pd.Series(pd.NA, index=cat.index, dtype='string')
marks = union_line_keys(cat.loc[~unknown], keys)
assert marks.index.equals(grp.index), 'plot_labor: keys and sums are grouped differently'
grp['Derivation'] = marks
out['Derivation'] = out['Derivation'].astype('string')
""").body
    for addition in additions:
        added_statement, = [n for n in labor.body if ast.dump(n) == ast.dump(addition)]
        labor.body.remove(added_statement)
    native, = [n for n in labor.body if isinstance(n, ast.Assign)
               and ast.unparse(n.targets[0]) == 'native']
    assert ast.literal_eval(native.value.slice) == ['PersonDays', 'Wage', 'Derivation']
    native.value.slice.elts.pop()

    # GH #2355: ``_age_months`` gave way to the shared rule, imported by name.
    shared, = ast.parse('from lsms_library.local_tools import age_in_months').body
    imported, = [n for n in new.body if ast.dump(n) == ast.dump(shared)]
    new.body.remove(imported)
    retired, = [n for n in old.body if getattr(n, 'name', None) == '_age_months']
    old.body.remove(retired)
    # GH #2398: food factors join by a written list; the matcher by spelling is gone,
    # with its name in the shared import.  Nothing else of that import changes.
    retired, = [n for n in old.body if getattr(n, 'name', None) == 'conversion_table_matching']
    old.body.remove(retired)
    matcher, = [n for n in old.body if isinstance(n, ast.ImportFrom)
                and any(a.name == 'conversion_table_matching_global' for a in n.names)]
    matcher.names = [a for a in matcher.names if a.name != 'conversion_table_matching_global']
    # GH #1967 adds only literal keys and source paths at module scope.
    for name in ('BLANK_AREA_UNIT_KEY', 'PARTIAL_SUM_HOURS_KEY', '_PLOT_HOURS_SOURCES',
                 '_PLOT_LABOR_FILES'):
        assignment, = [n for n in new.body if isinstance(n, ast.Assign)
                       and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)
                       and n.targets[0].id == name]
        ast.literal_eval(assignment.value)
        new.body.remove(assignment)
    # Project only these bodies back onto the fixture. The final comparison
    # still checks signatures, decorators, _sum_cols and all livestock code.
    for name in ('plot_features_for_wave', '_people_last7days_block', 'assemble_people_last7days'):
        before, = [n for n in old.body if isinstance(n, ast.FunctionDef) and n.name == name]
        after, = [n for n in new.body if isinstance(n, ast.FunctionDef) and n.name == name]
        after.body = before.body
        if name == '_people_last7days_block':
            # GH #2023 (2026-12-23): the Visit 2 age column, a last optional keyword.
            assert after.args.kwonlyargs.pop().arg == 'roster_age_visit2'
            assert after.args.kw_defaults.pop().value is None
    # _anthropometry_block (GH #2023, #2355): undo its three changes and compare the rest.
    before, after = ([n for n in tree.body if getattr(n, 'name', None) == '_anthropometry_block']
                     for tree in (old, new))
    (before,), (after,) = before, after
    # 1. The Visit 2 age columns, who was measured then, and the docstring on them.
    for keyword in ('measured_visit2', 'age_visit2'):
        assert after.args.kwonlyargs.pop().arg == keyword
        assert after.args.kw_defaults.pop().value is None
    assert ast.get_docstring(after)
    after.body[0] = before.body[0]
    # 2. The statement that reads them.
    visit2, = [n for n in after.body if isinstance(n, ast.If)
               and ast.unparse(n.test) == 'age_visit2 is not None' and not n.orelse]
    after.body.remove(visit2)
    # 3. The shared years-and-months rule in place of ``_age_months``.
    rule, = [k for k, n in enumerate(after.body)
             if ast.unparse(n) == "r['Age_months'] = age_in_months(years, months)"]
    after.body[rule], = ast.parse(
        "r['Age_months'] = [_age_months(y, m) for y, m in zip(years, months)]").body

    added={'SEED_ACQUISITION_ROLE','_seed_acquisition_block','_append_seed_acquisitions'}
    added|={'_CROPS_2024','_H_2024_FIELDS'}
    added|={'WRITTEN_INPUT_UNIT', '_REVIEWED_INPUT_EXCEPTIONS'}
    # Allow only the self-contained newest-wave dispatch. The historical
    # replay body, including its reader and binding map, is still compared.
    replay, = [n for n in new.body if getattr(n, 'name', None) == 'inputs_seed_line_no_payload']
    dispatch, = ast.parse("""
if wave == '2024-25':
    from lsms_library.derivations import resolve_callable
    return resolve_callable(
        'lsms_library.countries.Malawi.2024-25._.plot_inputs:inputs_seed_deletions')()
""").body
    assert ast.dump(replay.body[1]) == ast.dump(dispatch)
    del replay.body[1]
    # Malawi 2024-25 identity helpers (GH #1275, PR #1604): an independent
    # addition after this fixture's baseline.  Named exactly, so any other
    # change to malawi.py still fails the inverse.
    added|={'CS_24','ihps24_refreshed','_ihps24_refreshed','drop_ihps24_refreshed'}
    # GH #1228 later waves (ruling 2026-11-12): the Module D join helpers, added ...
    added|={'_D20_SLOTS','_D20_TEXTS','D20_COLUMNS','D20_SINGLE','_D20_REASONS',
            'module_d_other_crop_text','read_module_d_columns','household_crop_labels',
            'D20_TEXT_COL','D20_REASON_COL','attach_module_d_text','_D20_TEXT_48',
            # its registration (ruling 2026-11-13, "Register all waves")
            'CROP_TEXT_KEYS','CROP_TEXT_WAVES','derive_cowpea_from_crop_text',
            'union_derivation_key','_CROP_TEXT_WITNESS','_RAW_HARVEST_CODE',
            'keep_unmapped_seasonal_harvest_code',
            'inputs_cowpea_from_crop_text',
            # GH #1712 (ruling 2026-11-13, "Drop the six")
            '_H_EMPTY_IN_RELEASE','_blank',
            # GH #1228 (ruling 2026-12-01): 2010-11 own-G-text NSEULA, read only by
            # derive_cowpea_from_crop_text (already exempt above)
            '_OWN_G_CROP_TEXT_RECODE',
            # GH #1577 ruling A (a) (2026-12-12): the IHPS stratum carried
            # forward by EA for the 2016-17 / 2019-20 sample hooks, and its
            # registration.  No seed or carrier definition moves.
            'IHPS_STRATUM_KEY','IHPS_BASELINE_COVER','IHPS_STRATUM_COVERS',
            'IhpsStratumError','ihps_baseline_strata','_single_stratum',
            'derive_ihps_stratum_by_baseline_ea','carry_ihps_stratum',
            'inputs_ihps_stratum_by_baseline_ea',
            # ... and the ruling "Fix v and stratum" (2026-12-12): the draw-EA
            # `v` correction of one 2019-20 row and its registration.
            'IHPS_V_KEY','IHPS_CASE_ID','IHPS_V_CORRECTIONS',
            'derive_ihps_v_draw_ea','_ihps_panel_cover','inputs_ihps_v_draw_ea',
            # GH #2031 (ii) (ruling 2026-12-21, "type at the source"): the nine
            # native H answers served as text in every wave, read only by
            # _seed_acquisition_block (already exempt above).
            '_H_TEXT_ACROSS_WAVES','_as_recorded_text'}
    # GH #2395 (2026-12-24): the Module F and E purchase rows, appended after the seed rows.
    added|={'INPUT_PURCHASE_ROLE','PURCHASE_AFTER_NO','_F_SLOTS','_F_2024_FIELDS',
            '_MWI_F_UNIT_LABELS','_input_purchase_block','_append_input_purchases',
            'COUPON_PURCHASE_ROLE','_E_SLOTS','_E_2024_FIELDS','_E_SEED_CROPS','_E_LISTED',
            '_E_SEED_TEXTS','COUPON_SEED_FROM_TEXT','PURCHASE_LINE_NO_INPUT','_purchased_input',
            'derive_coupon_seed_from_text','_purchase_amount','derive_purchase_line_no_input',
            '_PURCHASE_SOURCES','_purchase_lines','inputs_purchase_line_no_input',
            'inputs_coupon_seed_from_text',
            # ... and the two corrections of their payments (ruling 2026-12-24).
            'InputPaymentError','PAYMENT_IN_THOUSANDS','PAYMENTS_IN_THOUSANDS',
            'COUPON_PURCHASE_REPEATED','_COUPON_PURCHASES_REPEATED','_PURCHASE_UNIT_KG','_as_reviewed',
            'derive_payment_in_thousands','_same_purchase','derive_coupon_purchase_repeated',
            '_correct_input_payments','_recorded_purchases','inputs_payment_in_thousands',
            'inputs_coupon_purchase_repeated'}
    # GH #2195 (2026-12-21): the crop sentinel of a positive harvest with no crop code,
    # and the sidecar reference its production_obs names.  Read only by _harvest_block
    # (already exempt below) and the wave scripts.
    added|={'UNKNOWN_CROP','crop_source_fingerprint'}
    # GH #2193 (2026-12-21): Module P's fresh / dry answer, ag_p09_1, read into the
    # condition_native column.  Read only by _harvest_block and the crop callers above.
    added|={'P_CONDITION_NATIVE','p_condition_labels','_native_conditions','_condition_word'}
    # GH #2023 (2026-12-23): the panel's Visit 2 age, for the roster, working_age and
    # (first_stated_age) the anthropometry block compared above.
    added|={'first_stated_age','fill_visit_2_age'}
    # GH #2011 / #2034 (2026-12-24): the check beside the household's own harvest value.
    # Called only by assemble_crop_production (already exempt below).
    added|={'VALUE_CHECK_FACTOR','VALUE_CHECK_MIN_ROWS','VALUE_CHECK_MAX_FAR_SHARE',
            'harvest_value_check'}
    # GH #2398 (2026-12-23): drops empty food lines first; called by the food scripts only.
    added|={'recorded_food_lines'}
    # ... and its join by written list, called by the food scripts only.
    added|={'published_food_factors','attach_food_factors'}
    # GH #2457 (2026-12-24): food units written as text; called by the 2019-20 food script only.
    added|={'_specify_text','_states_metric_amount','specify_text_factors','attach_specify_factors',
            'solid_volume_label'}
    # GH #2457 (2026-12-24): kilograms from the unit text of OTHER (SPECIFY) crop lines.
    added|={'UNIT_TEXT_KG_KEYS','_COVERS_2019','_COVER_REGION','_CROP_2024_SOURCES','_FILE_CODE_OF_TEXT',
            '_KG_OF_TEXT','_UNIT_TEXT_FILE_CODE','_UNIT_TEXT_KG',
            'crop_unit_text_factors','cover_region','derive_kg_in_unit_text','derive_kg_of_named_unit',
            '_unit_text_factor_key','_crop_unit_text_sources',
            '_unit_text_weights','_sum_text_kg','attach_sold_kg','_weighed_lines',
            '_inputs_harvest_text_kg','_inputs_sold_text_kg','inputs_harvest_kg_in_unit_text',
            'inputs_harvest_kg_factor_of_unit_text','inputs_sold_kg_in_unit_text',
            'inputs_sold_kg_factor_of_unit_text'}
    # GH #2847 (ruling of 2027-01-01): a "No" under a sibling code of the crop.  Called
    # only by _serve_no_sales and the registry (both exempt above by signature).
    added|={'NO_SALE_SIBLING_CODE','_CATCH_ALL_SALE_CODES','_VARIETIES','_SIBLING_SALE_CODES','_NOT_SIBLING_SALE_LABELS','derive_no_sale_sibling_code',
            '_raw_sale_lines','inputs_no_sale_sibling_code'}
    # Undo only the two keywords and the two kg calculations in the sale block.
    # Its sale keys, recorded-amount flags and groupby must still match exactly.
    sale, = [n for n in new.body if getattr(n, 'name', None) == '_sale_block']
    assert [a.arg for a in sale.args.kwonlyargs[-2:]] == ['region', 'unit_factors']
    assert [ast.literal_eval(a) for a in sale.args.kw_defaults[-2:]] == [None, None]
    del sale.args.kwonlyargs[-2:]
    del sale.args.kw_defaults[-2:]
    for fragment in (
        """
kg, kg_source = _unit_text_weights(df, ucode, unit_sold_text, crop_code_int, cond_sold,
                                    region, unit_factors)
out['_kg_per_unit'], out['_kg_source'] = kg.array, kg_source.array
""",
        """
weighed = _sum_text_kg(out, ['i', '_crop_code', 'u', 'condition_sold'], 'Quantity_sold')
for column, name in (('kg', 'sold_kg'), ('text', '_sold_kg_text'), ('factor', '_sold_kg_factor')):
    grp[name] = weighed[column].array
""",
    ):
        pair = [ast.dump(n) for n in ast.parse(fragment).body]
        index, = [i for i, node in enumerate(sale.body) if ast.dump(node) == pair[0]]
        assert ast.dump(sale.body[index + 1]) == pair[1]
        del sale.body[index:index + 2]
    _reverse_sale_coverage(old, new)
    # ... and the definitions it changed, named exactly and dropped from BOTH sides,
    # so every other definition of malawi.py is still compared as an AST.
    # GH #1724 transports the existing text witness across the same harvest,
    # Farm-level, and seed reductions. It does not modify this pinned baseline.
    changed={'_CROP_TEXT_RECODE','_crop_text_labels','_harvest_block',
             'assemble_crop_production','_CROP_SALE_SOURCES','_crop_pieces',
             'assemble_plot_inputs','_consolidate_harvest','_farm_level_sales',
             '_seed_block'}
    # GH #1934 (commit 116ec90ee, "Malawi: retain own XS D50 exchange labor in
    # IHS4 and IHS5"): adds the keyword-only ``other_day_cols=None`` to the
    # plot-labor builder, which the IHS4/IHS5 XS drivers use to name their own
    # D50 day columns. Its only top-level change to malawi.py; no seed or
    # carrier definition moves.
    changed|={'_plot_labor_block'}
    # GH #1136 (ruling 2026-12-11, "v follows i"): ``_price_block`` gains the
    # keyword ``v_prefix=''`` and ``_CK_PRICE_SOURCES`` passes ``cs-19-`` for
    # 2019-20's IHS5 com_ck half, so its EAs match sample().v.  Community
    # prices only; no seed or carrier definition moves.
    changed|={'_price_block','_CK_PRICE_SOURCES'}
    added_imports={'functools'}
    def named(n,names):
        return getattr(n,'name',None) in names or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in names for t in n.targets)
    def owned(n):
        if isinstance(n,ast.Import) and {a.name for a in n.names}<=added_imports and not any(a.asname for a in n.names):
            return True
        if isinstance(n, ast.FunctionDef) and n.name in modern:
            return True
        return named(n,added|changed)
    for tree in (old,new):      # a mistyped name must not silently widen the exception
        assert {c for c in changed if any(named(n,{c}) for n in tree.body)}==changed
    new.body=[n for n in new.body if not owned(n)]
    old.body=[n for n in old.body if not named(n,changed)]
    assert ast.dump(new,include_attributes=False)==ast.dump(old,include_attributes=False)


def driver_inputs(wave,half):
    hh='case_id' if half in ('Full_Sample','Cross_Sectional') else 'y2_hhid' if wave=='2013-14' else 'y3_hhid' if wave=='2016-17' else 'y4_hhid'
    d=pd.DataFrame({hh:['h'], 'ag_d00':['p'], 'gardenid':['g'], 'plotid':['p'],
                    'ag_d39a':[4], 'ag_d39d':[4.], 'ag_d39f':[4], 'ag_d39i':[5.],
                    'ag_d39g':[4], 'ag_d39j':[5.], 'ag_d36':[2], 'ag_d38':[1], 'ag_d40':[2],
                    # GH #1228: question 20, joined onto G by the 2016-17 / 2019-20 drivers.
                    **{c:[np.nan] for c in ('ag_d20a','ag_d20b','ag_d20c','ag_d20d','ag_d20e',
                                            'ag_d20_oth','ag_d20b_oth')}})
    g=pd.DataFrame({hh:['h','h','h','z'], 'ag_g0b':['p','p','p2',None] if wave=='2010-11' else [1,1,1,1],
        'ag_g0d':[1,1,1,1], 'ag_g00':['p','p','p2',None], 'gardenid':['g']*4,
        'plotid':['p','p','p2',None], 'crop_code':[1]*4, 'ag_g04a':[3.,3.,np.nan,np.nan],
        'ag_g04b':[1]*4, 'ag_g0f':[2]*4, 'ag_g0d_os':[None]*4, 'other':['a','b','c','d']})
    h=hframe(3).assign(**{hh:['h','h','only-H']})
    # row0 repeats at1; row2 equal projected payload but differs in unused field.
    h=h.iloc[[0,0,0,2]].reset_index(drop=True);h['unused']=['a','a','b','c']
    h['ag_h0b']=1;h['ag_h0c']=1;h['crop_code']=1
    # GH #2395: one purchase, entered twice.
    f=pd.DataFrame({hh:['h','h'],'ag_f0b':102,'ag_f0c':4,'ag_f0d':4,'ag_f04':1,
                    'ag_f16a':50.,'ag_f16b':2,'ag_f19':900.})
    e=pd.DataFrame({hh:['h','h'],'ag_e06':1,'ag_e07':4,'ag_e08a':50.,'ag_e08b':2,'ag_e15':500.})
    return d,g,h,f,e


def run_driver(mw,monkeypatch,wave,baseline=False):
    import lsms_library.local_tools as lt
    script=MW/wave/'_/plot_inputs.py'
    text=old_source(str(script.relative_to(ROOT))) if baseline else script.read_text()
    tree=ast.parse(text)
    tree.body=[n for n in tree.body if not isinstance(n,ast.FunctionDef) or n.name!='_read_usecols']
    seen=[];written=[];original={}
    def invented_reader(path,**kwargs):
        assert kwargs=={'convert_categoricals':False}
        part='Cross_Sectional' if 'Cross_Sectional' in path else 'Panel' if 'Panel/' in path else 'Full_Sample' if wave=='2010-11' else 'single'
        d,g,h,f,e=driver_inputs(wave,part)
        kind=re.search('mod_([dghfe])',path.lower())[1]
        result={'d':d,'g':g,'h':h,'f':f,'e':e}[kind]
        seen.append((part,kind));original[part]=h.copy(deep=True)
        return result.copy(deep=True)
    def invented_restricted(path,usecols):
        if baseline:
            assert path=='Malawi/2016-17/Data/Cross_Sectional/ag_mod_d.dta'
        else:
            assert Path(path).resolve() == MW/'2016-17/Data/Cross_Sectional/ag_mod_d.dta'
        return driver_inputs(wave,'Cross_Sectional')[0].copy(deep=True)
    def capture_write(frame,path):
        assert path=='plot_inputs.parquet';written.append(frame.copy(deep=True))
    monkeypatch.setattr(lt,'get_dataframe',invented_reader)
    monkeypatch.setattr(lt,'to_parquet',capture_write)
    if wave == '2016-17' and not baseline:
        monkeypatch.setattr(mw,'read_module_d_columns',invented_restricted)
    monkeypatch.setitem(sys.modules,'malawi',mw)
    ns={'__file__':str(script),'__name__':'invented_actual_driver','_read_usecols':invented_restricted}
    with warnings.catch_warnings():
        warnings.simplefilter('ignore');exec(compile(tree,str(script),'exec'),ns)
    assert len(written)==1
    return written[0], original, seen


@pytest.mark.parametrize('wave',['2010-11','2013-14','2016-17','2019-20'])
def test_actual_extracted_driver_assembly_and_write_boundary(mw,monkeypatch,wave):
    old,raw,reads=run_driver(mw,monkeypatch,wave,baseline=True)
    new,raw2,reads2=run_driver(mw,monkeypatch,wave)
    assert reads==[x for x in reads2 if x[1] not in ('f','e')]
    # GH #2395: the Module F rows come after, then Module E's; 2010-11 drops the repeated record.
    halves=[x[0] for x in reads2 if x[1]=='f']
    assert halves==list(raw2)==[x[0] for x in reads2 if x[1]=='e']
    for role,paid in (('reported_E_coupon_purchase',500),('reported_F_purchase',900)):
        bought=new[new.Carrier_role.eq(role).fillna(False)]
        assert len(bought)==len(halves)*(1 if wave=='2010-11' else 2)
        assert bought.Value_purchased.eq(paid).all() and bought.index.equals(new.index[-len(bought):])
        new=new.iloc[:-len(bought)]
    exact(new.loc[old.index,old.columns],old)
    extra=new.iloc[len(old):]
    assert extra[list(old)].isna().all().all()
    pd.testing.assert_series_equal(extra.Value_purchased,extra.Acquisition_value,check_names=False)
    expected=[]
    for half,h in raw2.items():
        positions=np.arange(len(h))
        if wave=='2010-11':
            keep=~h.duplicated().to_numpy();positions=positions[keep];h=h.loc[keep]
        expected += oracle(h,wave,half,positions,source(mw,wave,half))
    assert extra.index.get_level_values('input_obs').tolist()==[e[0] for e in expected]
    assert extra.Acquisition_quantity.tolist()==[e[1] for e in expected]
    if wave=='2010-11':
        assert 1 not in extra.Source_row.tolist() and 2 in extra.Source_row.tolist()
    if wave in ['2016-17','2019-20']:
        xs=extra[extra.Source_half.eq('Cross_Sectional')]
        assert xs.index.get_level_values('i').str.startswith('cs-'+('17-' if wave=='2016-17' else '19-')).all()


def test_country_finalizer_feature_preserve_all_h_and_old_eligibility(mw,monkeypatch):
    from lsms_library.country import Country
    from lsms_library.feature import (_harmonize_country_frame,_canonical_index_levels,
                                      _missing_level_sentinels,_level_aliases)
    old=legacy(mw)
    h=hframe(2).assign(ag_h0c=1)
    new=mw._append_seed_acquisitions(old,[components(mw,h)])
    country=Country('Malawi')
    country._updated_ids_cache={'2013-14': {'h':'canonical-h', 'x':'canonical-x', 'z':'canonical-z'}}
    country._panel_ids_attempted=True
    # Real finalizer and canonical machinery, with no sample/table/API read.
    monkeypatch.setattr(Country,'_join_v_from_sample',lambda self,frame,*a,**k:frame)
    # Existing ID machinery executes against an explicitly invented map provider.
    scheme=yaml.safe_load((MW/'_/data_scheme.yml').read_text())['Data Scheme']['plot_inputs']
    a=country._finalize_result(old.copy(),scheme,'plot_inputs')
    b=country._finalize_result(new.copy(),scheme,'plot_inputs')
    role=b.Carrier_role.eq('reported_H_component').fillna(False)
    exact(b.loc[~role,a.columns],a)
    assert int(role.sum())==len(new)-len(old)
    assert b.attrs['id_converted']
    assert 'canonical-h' in b.index.get_level_values('i')
    # The real fast path does not walk a finalized frame twice.
    exact(country._finalize_result(b.copy(),scheme,'plot_inputs'),b)
    assert b.loc[role,'Quantity'].isna().all()
    flat=b.reset_index();flat['v']='cluster'
    aligned=_harmonize_country_frame(flat.set_index(list(b.index.names)+['v']),
        _canonical_index_levels('plot_inputs'),'Malawi','plot_inputs',
        aliases=_level_aliases('plot_inputs'),sentinels=_missing_level_sentinels('plot_inputs'))
    assert set(aligned.index.get_level_values('input_obs'))==set(b.index.get_level_values('input_obs'))
    assert len(aligned)==len(b)
    assert 'unknown_season' in aligned.index.get_level_values('season')
    # A nextafter mutation is rejected by the exact numerical comparator.
    changed=aligned.copy();idx=changed.Acquisition_quantity.first_valid_index()
    changed.loc[idx,'Acquisition_quantity']=np.nextafter(float(changed.loc[idx,'Acquisition_quantity']),np.inf)
    with pytest.raises(AssertionError):exact(changed,aligned)


@pytest.mark.parametrize('role',[None, 'different_role', 'reported_H_component'])
def test_nitrogen_exact_old_role_absent_and_other_country_behavior(mw,role):
    import lsms_library.transformations as tr
    tree=ast.parse(old_source('lsms_library/transformations.py'))
    fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='nitrogen_kg')
    ns=dict(tr.__dict__)
    exec(compile(ast.Module(body=[fn],type_ignores=[]),'<baseline-nitrogen>','exec'),ns)
    frame=legacy(mw)
    frame=pd.concat({'InventedOtherCountry':frame},names=['country'])
    if role is not None: frame['Carrier_role']=role
    expected=frame if role!='reported_H_component' else frame.iloc[:0]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        got=tr.nitrogen_kg(frame)
        # Ruling G11 (2026-12-20) adds one record the old source never wrote,
        # and GH #2449 counts excluded acquisition-only rows on the match tally;
        # the rest of the frame and attrs stay exact.
        partial=got.attrs.pop('nitrogen_partial_plots')
        acq=got.attrs['nitrogen_input_match'].pop('acquisition_only_rows')
        assert acq == (len(frame) if role=='reported_H_component' else 0)
        exact(got,ns['nitrogen_kg'](expected))
    assert partial['plots_served']==len(got)
    assert partial['lines']==partial['lines_used']+sum(partial['lines_nil'].values())+sum(partial['lines_omitted'].values())+partial['lines_unkeyed']
    if role=='reported_H_component': assert partial['lines']==0


# GH #1712 (ruling @ligon 2026-11-13, "Drop the six").  Six native H columns are left
# out of the carrier, and only while each is blank (NA or whitespace) on EVERY row of its
# file.  The condition reads the file, not the carried rows (red team D2, accepted): a
# value on a row the carrier does not keep brings the column back, blank on every served
# row.  An independent list, checked against the production constant.
H_EMPTY_IN_RELEASE = {'ag_h17_os': ('2010-11', 'Full_Sample'), 'ag_h26b_os': ('2010-11', 'Full_Sample'),
                      'ag_h27_os': ('2010-11', 'Full_Sample'), 'ag_h36b_os': ('2010-11', 'Full_Sample'),
                      'ag_h26_1b': ('2019-20', 'Panel'), 'ag_h36_1b': ('2019-20', 'Panel')}


def test_the_six_are_the_ruled_six(mw):
    assert set(mw._H_EMPTY_IN_RELEASE) == set(H_EMPTY_IN_RELEASE)


@pytest.mark.parametrize('col', sorted(H_EMPTY_IN_RELEASE) + ['ag_h33'])
@pytest.mark.parametrize('case,values,served,cells', [
    ('all NA', [np.nan] * 9, False, 0),
    ('all empty strings', [''] * 9, False, 0),
    ('all whitespace', ['  '] * 9, False, 0),
    ('a value on a carried row', ['BICYCLE'] + [np.nan] * 8, True, None),
    ('a value only on a row not carried', [''] * 8 + ['CAR'], True, 0),
])
def test_an_empty_native_h_column_is_dropped_only_while_blank_in_the_file(mw, col, case, values, served, cells):
    wave, half = H_EMPTY_IN_RELEASE.get(col, ('2010-11', 'Full_Sample'))
    h = hframe()
    h[col] = np.array(values, dtype=object)   # positional: hframe's index is [44] * n
    # The last row names no crop and, here, buys nothing, so no row carries it.
    h.iloc[-1, [h.columns.get_loc(c) for q in SLOTS['Full_Sample'] for c in (q[0], q[2])]] = np.nan
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        out = components(mw, h, wave, half)
    assert len(out) and out.index.get_level_values('input_obs').str.contains(':0/field:').any()
    if col not in H_EMPTY_IN_RELEASE:     # not one of the six: served however blank it is
        assert col in out.columns, case
        return
    assert (col in out.columns) is served, case
    if served:
        text = out[col].astype('string').str.strip().replace('', pd.NA).dropna()
        if cells is None:                 # the carried row's value, under its own name
            assert len(text) and text.eq('BICYCLE').all(), case
        else:
            assert len(text) == cells, case
