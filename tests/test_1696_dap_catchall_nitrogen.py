"""GH #1696 item 1: the EHCVM DAP catch-all's nitrogen basis, as a recorded assumption.

Ruling (@ligon, 2026-12-01): *"Keep the pure-DAP 0.18 N treatment. Where the
category is already relabelled ``DAP``, the relabel stays. Mali and the
Burkina/Mali/Senegal 2021-22 adapters deliberately keep the category's literal
label. There, the DAP basis applies 'as a documented derivation': the served
label stays literal, and the 0.18 share is applied and recorded where nitrogen
is derived."*

So the literal ``DAP et autres engrais inorganiques`` matches its OWN exact key
in ``_NITROGEN_CONTENT`` at DAP's 0.18 (never by normalising to ``dap``), and
``nitrogen_kg`` records the rows and kilograms resting on that assumption on
``attrs['nitrogen_assumed_share']``, a key that is ABSENT from every other
result.  The relabelled ``DAP`` path and every other label are unchanged.

Base ``44a92158d``: the literal label is unmatched (no nitrogen, a
``NutrientCoverageWarning`` naming it as a gap, no record, and no product
kilograms under ``fertilizer_rate(nutrient='product')``), so the tests marked
"fails on base" fail there; the "unchanged" tests pass on both.
"""
from __future__ import annotations

import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.derivations import BASES
from lsms_library import transformations as T
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    NutrientCoverageWarning,
    fertilizer_rate,
    nitrogen_kg,
)

LITERAL = 'DAP et autres engrais inorganiques'
KEY = 'dap et autres engrais inorganiques'
RELABELLING = ('Benin', 'Burkina_Faso', 'CotedIvoire', 'Niger', 'Senegal', 'Togo')
RECORD_FIELDS = {'key', 'assumed_as', 'share', 'rows', 'rows_with_kg',
                 'nitrogen_kg', 'rule', 'basis', 'evidence'}


def _plot_inputs(rows, quantity_dtype='float64'):
    """Invented EHCVM-shaped rows with an explicit land operand."""
    df = pd.DataFrame(
        rows, columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity'])
    df['Quantity'] = df['Quantity'].astype(quantity_dtype)
    return df.set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])


def _run(frame, **kwargs):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        out = nitrogen_kg(frame, **kwargs)
    cov = [str(w.message) for w in caught
           if issubclass(w.category, NutrientCoverageWarning)]
    return out, cov


def _resolved_key(label, content=None):
    content = T._NITROGEN_CONTENT if content is None else content
    return next((k for k in T._normalise_input_label(label) if k in content), None)


def _row(i, label, u, q, t='2018-19', *, plot='Farm-level'):
    return (t, i, plot, label, '(not crop-specific)', u, q)


# ---------------------------------------------------------------------------
# The key and its record (fails on base: neither exists)
# ---------------------------------------------------------------------------

def test_the_catchall_key_is_pure_dap_share_and_its_record_is_well_formed():
    assert T._NITROGEN_CONTENT[KEY] == T._NITROGEN_CONTENT['dap'] == 0.18
    assert set(T._ASSUMED_NITROGEN_SHARES) == {KEY}
    for key, spec in T._ASSUMED_NITROGEN_SHARES.items():
        assert key in T._NITROGEN_CONTENT
        assert T._NITROGEN_CONTENT[key] == T._NITROGEN_CONTENT[spec['assumed_as']]
        assert spec['basis'] in BASES
        assert spec['basis'] == 'modelling-choice'
        assert 'GH #1696' in spec['evidence'] and '2026-12-01' in spec['evidence']
        assert spec['rule']


def test_the_literal_label_resolves_to_its_own_key_never_to_dap():
    assert _resolved_key(LITERAL) == KEY
    assert not {'dap', 'dap fertilizer'} & set(T._normalise_input_label(LITERAL))


# ---------------------------------------------------------------------------
# nitrogen_kg on the literal label (fails on base)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('quantity_dtype', ['float64', 'Float64'])
def test_literal_catchall_yields_nitrogen_at_dap_share_with_the_record(quantity_dtype):
    frame = _plot_inputs([
        _row('h1', LITERAL, 'Kilogramme', 100.0),
        _row('h2', LITERAL, 'Charrette', 3.0),      # no kg factor: counted, no kg
        _row('h3', LITERAL, 'Kilogramme', None),    # no quantity: counted, no kg
        _row('h2', 'Urea', 'Kilogramme', 10.0),
    ], quantity_dtype)
    out, cov = _run(frame)
    got = out['Nitrogen_kg']
    assert got[('2018-19', 'h1', 'Farm-level')] == pytest.approx(18.0)
    assert got[('2018-19', 'h2', 'Farm-level')] == pytest.approx(4.6)
    assert ('2018-19', 'h3', 'Farm-level') not in got.index
    tally = out.attrs['nitrogen_input_match']
    assert tally['unmatched_rows'] == 0
    assert tally['matched_labels'] == [LITERAL, 'Urea']
    assert cov == []
    record = out.attrs['nitrogen_assumed_share']
    assert set(record) == {LITERAL}
    rec = record[LITERAL]
    assert set(rec) == RECORD_FIELDS
    assert (rec['key'], rec['assumed_as'], rec['share']) == (KEY, 'dap', 0.18)
    assert (rec['rows'], rec['rows_with_kg']) == (3, 1)
    assert rec['nitrogen_kg'] == pytest.approx(18.0)
    assert rec['basis'] == 'modelling-choice'


def test_the_record_counts_after_use_answers_and_h_components_are_set_aside():
    frame = _plot_inputs([
        _row('h1', LITERAL, 'Kilogramme', 50.0),
        _row('h1', 'Inorganic Fertilizer?', 'Kilogramme', None),
        _row('h2', LITERAL, 'Kilogramme', 70.0),
    ])
    frame['Carrier_role'] = [None, None, 'reported_H_component']
    out, _ = _run(frame)
    rec = out.attrs['nitrogen_assumed_share'][LITERAL]
    assert (rec['rows'], rec['rows_with_kg']) == (1, 1)
    assert rec['nitrogen_kg'] == pytest.approx(9.0)
    assert out.attrs['nitrogen_input_match']['use_answer_rows'] == 1


def test_a_pooled_frame_keeps_its_country_axis_and_one_pooled_record():
    rows = [('Mali',) + _row('h1', LITERAL, 'Kilogramme', 100.0),
            ('Burkina_Faso',) + _row('h1', LITERAL, 'Kilogramme', 10.0, t='2021-22'),
            ('Benin',) + _row('h1', 'DAP', 'Kilogramme', 10.0)]
    df = pd.DataFrame(rows, columns=['country', 't', 'i', 'plot_id', 'input',
                                     'crop', 'u', 'Quantity'])
    df = df.set_index(['country', 't', 'i', 'plot_id', 'input', 'crop', 'u'])
    out, _ = _run(df)
    assert out.index.names == ['country', 't', 'i', 'plot_id']
    assert out['Nitrogen_kg'].sum() == pytest.approx(18.0 + 1.8 + 1.8)
    rec = out.attrs['nitrogen_assumed_share'][LITERAL]
    assert (rec['rows'], rec['rows_with_kg']) == (2, 2)
    assert rec['nitrogen_kg'] == pytest.approx(19.8)


# ---------------------------------------------------------------------------
# Unchanged paths (pass on base and candidate)
# ---------------------------------------------------------------------------

def test_the_relabelled_dap_path_is_unchanged_and_records_nothing():
    frame = _plot_inputs([_row('h1', 'DAP', 'Kilogramme', 100.0),
                          _row('h2', 'Urea', 'Kilogramme', 10.0)])
    out, cov = _run(frame)
    assert out['Nitrogen_kg'].tolist() == pytest.approx([18.0, 4.6])
    assert set(out.attrs) == {'nitrogen_input_match', 'nitrogen_partial_plots'}
    assert out.attrs['nitrogen_input_match']['matched_labels'] == ['DAP', 'Urea']
    assert out.attrs['nitrogen_partial_plots']['plots_partial'] == 0   # ruling G11
    assert cov == []


@pytest.mark.parametrize('label', [
    'DAP e outros adubos inorg\u00e2nicos',     # Guinea-Bissau: not in this ruling
    'DAP et autres engrais',
    'Autres engrais inorganiques',
    'DAP et autres engrais inorganiques (pr\u00e9ciser)',
    'Engrais inorganiques - Phosphates',        # Mali's literal phosphate slot
])
def test_unrelated_and_near_miss_labels_stay_unmatched_without_a_record(label):
    out, cov = _run(_plot_inputs([_row('h1', label, 'Kilogramme', 100.0),
                                  _row('h1', 'Urea', 'Kilogramme', 10.0)]))
    assert out['Nitrogen_kg'].tolist() == pytest.approx([4.6])
    assert out.attrs['nitrogen_input_match']['unmatched_labels'] == {label: 1}
    assert 'nitrogen_assumed_share' not in out.attrs
    assert any(repr(label) in message for message in cov)


def test_a_caller_share_for_the_label_is_applied_but_not_recorded_as_the_assumption():
    frame = _plot_inputs([_row('h1', LITERAL, 'Kilogramme', 100.0)])
    out, _ = _run(frame, nitrogen_content={KEY: 0.10})
    assert out['Nitrogen_kg'].tolist() == pytest.approx([10.0])
    assert 'nitrogen_assumed_share' not in out.attrs


def test_a_caller_table_without_the_key_leaves_the_label_unmatched():
    frame = _plot_inputs([_row('h1', LITERAL, 'Kilogramme', 100.0),
                          _row('h1', 'DAP', 'Kilogramme', 100.0)])
    out, cov = _run(frame, nitrogen_content={'dap': 0.18})
    assert out['Nitrogen_kg'].tolist() == pytest.approx([18.0])
    assert out.attrs['nitrogen_input_match']['unmatched_labels'] == {LITERAL: 1}
    assert 'nitrogen_assumed_share' not in out.attrs
    assert any(repr(LITERAL) in message for message in cov)


# ---------------------------------------------------------------------------
# fertilizer_rate on the literal label (fails on base)
# ---------------------------------------------------------------------------

def _areas(*rows):
    df = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'Area'])
    return df.set_index(['t', 'i', 'plot_id'])


def test_fertilizer_rate_counts_the_literal_label_on_both_bases():
    # Test the nutrient basis on actual plot keys, not the household sentinel.
    pi = _plot_inputs([_row('h1', LITERAL, 'Kilogramme', 100.0, plot='1_1'),
                       _row('h2', 'DAP', 'Kilogramme', 100.0, plot='2_1')])
    pf = _areas(('2018-19', 'h1', '1_1', 2.0),
                ('2018-19', 'h2', '2_1', 2.0))
    with warnings.catch_warnings():
        warnings.simplefilter('error', NutrientCoverageWarning)
        n = fertilizer_rate(pi, pf, nutrient='N', on='plot')
        product = fertilizer_rate(pi, pf, nutrient='product', on='plot')
    assert n['Nitrogen_kg_per_ha'].tolist() == pytest.approx([9.0, 9.0])
    rec = n.attrs['nitrogen_assumed_share'][LITERAL]
    assert (rec['rows'], rec['nitrogen_kg']) == (1, pytest.approx(18.0))
    # The product basis is product mass: the bucket's kilograms count as a
    # relabelled DAP's do, and no share is assumed, so nothing is recorded.
    assert product['Fertilizer_kg_per_ha'].tolist() == pytest.approx([50.0, 50.0])
    assert product.attrs == {}


def test_fertilizer_rate_without_the_literal_label_keeps_empty_attrs():
    pi = _plot_inputs([_row('h2', 'DAP', 'Kilogramme', 100.0, plot='2_1')])
    pf = _areas(('2018-19', 'h2', '2_1', 2.0))
    for nutrient in ('N', 'product'):
        out = fertilizer_rate(pi, pf, nutrient=nutrient, on='plot')
        assert len(out) == 1 and out.attrs == {}


def test_farm_level_nitrogen_assumption_stays_pre_land_without_a_rate():
    pi = _plot_inputs([_row('h1', LITERAL, 'Kilogramme', 100.0)])
    pf = _areas(('2018-19', 'h1', 'Farm-level', 2.0))
    n = fertilizer_rate(pi, pf, on='plot')
    assert n.empty and list(n.columns) == ['Nitrogen_kg_per_ha']
    rec = n.attrs['nitrogen_assumed_share'][LITERAL]
    assert (rec['rows'], rec['nitrogen_kg']) == (1, pytest.approx(18.0))


# ---------------------------------------------------------------------------
# Config: exactly the literal cells reach the key; the relabels stay
# ---------------------------------------------------------------------------

def _module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _literal_served_labels():
    """The code-6 ``input`` label each literal-label builder serves."""
    root = countries_root()
    mali = _module(root / 'Mali' / '_' / 's16b_header_adapter.py', 'mali1696')
    senegal = _module(root / 'Senegal' / '_' / 's16b_2021.py', 'senegal1696')
    cards = df_from_orgfile(str(root / 'Burkina_Faso' / '_' / 's16b_2021_cards.org'),
                            name='bfa2021_s16bq01')
    burkina = dict(zip(cards['Code'].astype(str), cards['Label'].astype(str)))
    return {
        'Mali 2018-19': mali.PUBLIC_LABELS[mali.CARDS['2018-19']['s16bq01'][6]][0],
        'Mali 2021-22': mali.PUBLIC_LABELS[mali.CARDS['2021-22']['s16bq01'][6]][0],
        'Senegal 2021-22': senegal.INPUT_CARD[6],
        'Burkina_Faso 2021-22': burkina['6'],
    }


def test_every_literal_cell_serves_the_one_label_that_reaches_the_key():
    labels = _literal_served_labels()
    assert set(labels.values()) == {LITERAL}
    for label in labels.values():
        assert _resolved_key(label) == KEY


@pytest.mark.parametrize('country', RELABELLING)
def test_the_relabelling_countries_keep_dap_and_record_nothing(country):
    table = df_from_orgfile(str(countries_root() / country / '_' / 'categorical_mapping.org'),
                            name='harmonize_input')
    mapping = dict(zip(table['Original Label'].astype(str).str.strip(),
                       table['Preferred Label'].astype(str).str.strip()))
    assert mapping[LITERAL] == 'DAP'
    assert _resolved_key(mapping[LITERAL]) == 'dap'
    out, _ = _run(_plot_inputs([_row('h1', mapping[LITERAL], 'Kilogramme', 100.0)]))
    assert out['Nitrogen_kg'].tolist() == pytest.approx([18.0])
    assert 'nitrogen_assumed_share' not in out.attrs
