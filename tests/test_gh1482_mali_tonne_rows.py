"""GH #1482 (Mali half): the Tonne-coded Q7D.26 rows of 2017-18 ``plot_inputs``.

Ruling @ligon 2026-12-11, "A6 c".  Of the 86 positive Q7D.26 answers coded
Tonne (``eaci17_s07dp2.dta``, ``s7dq26{a,b,c,d}1/2``):

1. the 22 whose household x product reconciles EXACTLY to the household's own
   7B.03 (used) or 7B.09 (bought) report are served in that report's unit, the
   value unchanged -- 13 Sac, 9 Kg (``Mali::plot_inputs::tonne-code-reunited``);
2. of the rest, the 48 whose dose read as tonnes exceeds the p99 of the same
   wave's Kilogramme-coded doses are served with ``Quantity`` NA
   (``Mali::plot_inputs::tonne-code-withheld``);
3. the other 16 are served as recorded, Tonne.

``TestRule`` uses invented frames and needs no data.  ``TestServed``
(``requires_s3``) builds the real table; its counts are the evidence report's
(rows by household, grappe x exploitation, as the investigator keyed them).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll

ROOT = Path(__file__).resolve().parents[1]
WAVE_DIR = ROOT / 'lsms_library/countries/Mali/2017-18/_'
REUNITED = 'Mali::plot_inputs::tonne-code-reunited'
WITHHELD = 'Mali::plot_inputs::tonne-code-withheld'
SLOT = {'urea': 'a', 'dap': 'b', 'npk': 'c', 'other_inorganic': 'd'}
LABEL = {'urea': 'Urea', 'dap': 'DAP', 'npk': 'NPK', 'other_inorganic': 'Other inorganic'}
CROP_NA = '(not crop-specific)'


@pytest.fixture(scope='module')
def m():
    assert Path(ll.__file__).resolve().is_relative_to(ROOT), ll.__file__
    spec = importlib.util.spec_from_file_location('mali_2017_mapping_gh1482', WAVE_DIR / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def s7d(*rows):
    """Invented s7d records: (grappe, exploitation, field, parcel, {slot: (q, unit label)})."""
    out = []
    for g, e, f, p, slots in rows:
        r = dict(grappe=g, exploitation=e, s7dq01=f, s7dq02=p)
        for code, letter in SLOT.items():
            q, u = slots.get(code, (np.nan, ''))
            r[f's7dq26{letter}1'], r[f's7dq26{letter}2'] = q, u
        out.append(r)
    return pd.DataFrame(out)


def s7b(*rows):
    """Invented 7B rows: (grappe, exploitation, type label, used q, used unit, bought q, bought unit)."""
    return pd.DataFrame(
        [dict(grappe=g, exploitation=e, s7bq01=t, s7bq03a=q3, s7bq03b=u3, s7bq09a=q9, s7bq09b=u9)
         for g, e, t, q3, u3, q9, u9 in rows])


UREE = 'Engrais inorganiques - Urée'


def reunited(m, d, b):
    rec = m._q7d26_records(d)
    out = m.derive_tonne_code_reunited(rec, m._s7b_anchors(b))
    return rec.assign(anchor=out)


class TestRule:

    def test_a_sac_anchor_reunites_the_tonne_rows_only(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'urea': (2.0, 'Tonne')}),
                              (1, 1, 1, 2, {'urea': (1.0, 'Sac')})),
                       s7b((1, 1, UREE, 3.0, 'Sac', np.nan, '')))
        urea = got[got['input'] == 'urea']
        assert urea['anchor'].tolist()[0] == 'sac'
        assert pd.isna(urea['anchor'].tolist()[1])          # a Sac row is not re-unitted
        assert got.loc[got['input'] != 'urea', 'anchor'].isna().all()

    def test_a_kg_answer_blocks_a_sac_identity(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'urea': (2.0, 'Tonne')}),
                              (1, 1, 1, 2, {'urea': (1.0, 'Kilogramme')})),
                       s7b((1, 1, UREE, 2.0, 'Sac', np.nan, '')))
        assert got['anchor'].isna().all()

    def test_a_sac_answer_blocks_a_kg_identity(self, m):
        # 2 t-coded + 1 kg = the 3 kg used, but a Sac answer sits beside them:
        # a Kg anchor needs no Sac answer, so nothing is re-unitted.
        got = reunited(m, s7d((1, 1, 1, 1, {'urea': (2.0, 'Tonne')}),
                              (1, 1, 1, 2, {'urea': (1.0, 'Sac')}),
                              (1, 1, 1, 3, {'urea': (1.0, 'Kilogramme')})),
                       s7b((1, 1, UREE, 3.0, 'Kilogramme', np.nan, '')))
        assert got['anchor'].isna().all()

    def test_the_identity_is_exact(self, m):
        # 2 t-coded against 2.5 Sac used: off by half a sack, so no anchor.
        got = reunited(m, s7d((1, 1, 1, 1, {'urea': (2.0, 'Tonne')})),
                       s7b((1, 1, UREE, 2.5, 'Sac', np.nan, '')))
        assert got['anchor'].isna().all()

    def test_a_kg_anchor_and_a_bought_anchor_alone(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'dap': (50.0, 'Tonne')}),
                              (1, 1, 2, 1, {'dap': (25.0, 'Kilogramme')})),
                       s7b((1, 1, 'Engrais inorganiques - DAP', 10.0, 'Sac', 75.0, 'Kilogramme')))
        assert got.loc[got['q'].eq(50.0), 'anchor'].tolist() == ['kg']

    def test_the_npk_slot_takes_the_complexes(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'npk': (2.0, 'Tonne')})),
                       s7b((1, 1, 'Engrais inorganiques - Complexe céréale', 2.0, 'Sac', np.nan, '')))
        assert got.loc[got['q'].eq(2.0), 'anchor'].tolist() == ['sac']

    def test_a_mixed_unit_anchor_is_no_anchor(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'npk': (2.0, 'Tonne')})),
                       s7b((1, 1, 'Engrais inorganiques -  NPK 15/15/15', 1.0, 'Sac', np.nan, ''),
                           (1, 1, 'Engrais inorganiques - Complexe coton', 1.0, 'Kilogramme', np.nan, '')))
        assert got['anchor'].isna().all()

    def test_used_and_bought_passing_in_different_units_is_no_identity(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'urea': (2.0, 'Tonne')})),
                       s7b((1, 1, UREE, 2.0, 'Sac', 2.0, 'Kilogramme')))
        assert got['anchor'].isna().all()

    def test_another_household_is_not_an_anchor(self, m):
        got = reunited(m, s7d((1, 1, 1, 1, {'urea': (2.0, 'Tonne')})),
                       s7b((1, 2, UREE, 2.0, 'Sac', np.nan, '')))
        assert got['anchor'].isna().all()

    def test_the_dose_rule(self, m):
        # 100 Kg answers at 10..1000 kg on 1 ha: p99 = 990.1 kg/ha.
        kg = [(9, k, 1, 1, {'urea': (10.0 * k, 'Kilogramme')}) for k in range(1, 101)]
        d = s7d(*kg,
                (1, 1, 1, 1, {'urea': (2.0, 'Tonne')}),     # 2,000 kg/ha: withheld
                (1, 2, 1, 1, {'urea': (0.5, 'Tonne')}),     # 500 kg/ha: kept
                (1, 3, 1, 1, {'urea': (3.0, 'Tonne')}),     # reconciled: never withheld
                (1, 4, 1, 1, {'urea': (5.0, 'Tonne')}))     # no area: not withheld
        rec = m._q7d26_records(d)
        area = rec[['grappe', 'exploitation', 's7dq01', 's7dq02']].drop_duplicates()
        area = area[area['exploitation'].ne(4) | area['grappe'].ne(1)].assign(
            area=1.0, area_source='gps', area_file='invented')
        rec = m._with_area(rec, area)
        anchor = m.derive_tonne_code_reunited(rec, m._s7b_anchors(s7b((1, 3, UREE, 3.0, 'Sac', np.nan, ''))))
        withheld, threshold = m.derive_tonne_code_withheld(rec, anchor)
        assert threshold == pytest.approx(pd.Series(np.arange(10.0, 1001.0, 10.0)).quantile(0.99))
        tonne = rec[rec['unit'].eq('t')].assign(withheld=withheld)
        assert tonne.set_index('exploitation')['withheld'].to_dict() == {1: True, 2: False, 3: False, 4: False}

    def test_parcel_area_prefers_gps_then_estimate_then_passage_1(self, m):
        c1 = pd.DataFrame(dict(grappe=[1, 1, 1], exploitation=[1, 1, 1], s7c1q01=[1, 1, 1],
                               s7c1q02=[1, 2, 3], s7c1q07=[0.5, 0.0, np.nan],
                               s7c1q11a=[9.0, 2500.0, np.nan],
                               s7c1q11b=['Hectare', 'Mètre carré', '']))
        b1 = pd.DataFrame(dict(grappe=[1, 1], exploitation=[1, 1], s11bq01=[1, 1], s11bq02=[1, 3],
                               s11bq07=[9.0, np.nan], s11bq11a=[np.nan, 2.0],
                               s11bq11b=['', 'Hectare']))
        a = m._parcel_area(c1, b1).set_index('s7dq02')
        assert a['area'].to_dict() == pytest.approx({1: 0.5, 2: 0.25, 3: 2.0})
        assert a['area_source'].to_dict() == {1: 'gps', 2: 'farmer', 3: 'farmer'}
        assert a['area_file'].to_dict() == {1: 'eaci17_s07c1p2', 2: 'eaci17_s07c1p2', 3: 'eaci17_s11bp1'}


@pytest.mark.requires_s3
class TestServed:

    @pytest.fixture(scope='class')
    def country(self):
        return ll.Country('Mali')

    @pytest.fixture(scope='class')
    def served(self, country):
        return country.plot_inputs(waves=['2017-18'])

    def test_the_ruled_counts(self, served):
        inorganic = served.index.get_level_values('input').isin(list(LABEL.values()))
        positive_tonne = inorganic & served['u'].eq('Tonne') & served['Quantity'].gt(0)
        d = served['Derivation']
        reunited = served[d.eq(REUNITED).fillna(False)]
        withheld = served[d.eq(WITHHELD).fillna(False)]
        assert reunited['u'].value_counts().to_dict() == {'Sac': 13, 'Kg': 9}
        assert len(withheld) == 48
        assert withheld['Quantity'].isna().all() and withheld['u'].eq('Tonne').all()
        assert int(positive_tonne.sum()) == 16
        counts = d.dropna().value_counts().to_dict()
        assert (counts.pop(REUNITED), counts.pop(WITHHELD)) == (22, 48)
        assert counts == {
            'Mali::plot_inputs::purchase-sac-as-kilogram': 98,
            'Mali::plot_inputs::use-sac-as-kilogram': 164,
            'Mali::plot_inputs::use-sac-withheld': 139,
        }
        assert str(d.dtype) == 'string'

    def test_the_inputs_join_one_to_one(self, country, served):
        # The inputs carry the declared index (t, i, plot_id, input, crop); the
        # served frame also carries the v joined from sample() at read time.
        for key in (REUNITED, WITHHELD):
            inputs = country.derivation_inputs(key)
            assert list(inputs.index.names) == ['t', 'i', 'plot_id', 'input', 'crop']
            rows = served[served['Derivation'].eq(key).fillna(False)]
            keys = rows.reset_index().set_index(list(inputs.index.names)).index
            assert inputs.index.is_unique and keys.is_unique
            assert set(inputs.index) == set(keys)

    def test_the_households_the_ruling_names(self, country):
        withheld = country.derivation_inputs(WITHHELD)
        assert int((withheld['grappe'].eq(637) & withheld['exploitation'].eq(1)).sum()) == 12
        assert not (withheld['grappe'].eq(215) & withheld['exploitation'].eq(7)).any()
        assert withheld['threshold_kg_per_ha'].iloc[0] == pytest.approx(594.588, abs=1e-3)
        assert (withheld['dose_kg_per_ha'] > withheld['threshold_kg_per_ha']).all()

    def test_both_keys_are_registered(self, country):
        assert {REUNITED, WITHHELD} <= set(country.derivations())
