"""GH #2193, Malawi: Module P's FRESH / DRY answer is served in ``condition_native``.

IHS4-IHS6 Module P asks ``ag_p09_1`` "What was the condition of [TREE/PERM CROP]?" (1 FRESH,
2 DRY, 3 NOT APPLICABLE).  It is read into the ``condition_native`` column as the file's own
word, upper-cased (the GH #1436 shape, ``lsms_library/data_info.yml``); the ``condition``
level stays ``unknown_condition`` on every P row, and keys, quantities and sale attachment do
not move.  Ruling @ligon 2026-12-21: the 2016-17 cross-section's ``fresh`` / ``dry`` and every
other file's ``FRESH`` / ``DRY`` are one value, and the not-applicable code is a skip, NA.
A blank answer, a Module G row, a Farm-level sale row and a wave that did not ask (2010-11,
2013-14) are NA.  A summed line group whose lines do not all state one answer is NA, counted.

``TestBlock`` runs on invented rows.  ``TestOracle`` (``requires_s3``) decodes the P files
through ``get_dataframe(..., convert_categoricals=True)``, a path the build does not use; it
pins no count.
"""
import importlib.util
import sys
import warnings

import pandas as pd
import pytest

from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Malawi'
LABELS = {1: 'FRESH', 2: 'DRY', 3: 'NOT APPLICABLE.'}


@pytest.fixture(scope='module')
def mw():
    path = ROOT / '_' / 'malawi.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('malawi_gh2193', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def _block(mw, states, *, plots=None, quantities=None, labels=LABELS, asked=True):
    n = len(states)
    src = pd.DataFrame({'hhid': ['h'] * n, 'pk': plots or ['R1'] * n, 'code': [4.0] * n,
                        'q': quantities or [1.0] * n, 'unit': [1] * n, 'ag_p09_1': states})
    kw = dict(condition_native='ag_p09_1', condition_native_labels=labels) if asked else {}
    return mw._harvest_block(src, hhid='hhid', plotkey='pk', cropcode='code', qty='q',
                             unit='unit', perennial=True, t='2019-20', **kw)


class TestBlock:

    def test_each_answer_is_the_file_s_label(self, mw):
        got = _block(mw, [1, 2, 3, None])
        assert got['condition_native'].tolist()[:2] == ['FRESH', 'DRY']
        assert got['condition_native'].iloc[2:].isna().all()
        assert got['condition'].eq('unknown_condition').all()

    def test_case_is_folded_to_upper(self, mw):
        got = _block(mw, [1, 2], labels={1: ' fresh', 2: 'dry ', 3: 'NOT APPLICABLE.'})
        assert got['condition_native'].tolist() == ['FRESH', 'DRY']

    def test_not_applicable_is_a_skip(self, mw):
        for spelling in ('NOT APPLICABLE.', ' not applicable ', 'Not Applicable'):
            got = _block(mw, [3, 1], labels={1: 'FRESH', 2: 'DRY', 3: spelling})
            assert pd.isna(got['condition_native'].iloc[0])
            assert got['condition_native'].iloc[1] == 'FRESH'

    def test_a_wave_that_did_not_ask_is_na(self, mw):
        got = _block(mw, [1, 2], asked=False)
        assert got['condition_native'].isna().all()
        assert str(got['condition_native'].dtype) == 'string'

    def test_an_unlabelled_code_is_refused(self, mw):
        with pytest.raises(ValueError, match='no value label'):
            _block(mw, [1, 4])
        with pytest.raises(ValueError, match='labels none'):
            _block(mw, [1], labels=None)

    def test_a_summed_group_serves_one_answer_or_na(self, mw):
        piece = _block(mw, [1, 1, 1, 2, 1, None, 2],
                       plots=['A', 'A', 'B', 'B', 'C', 'C', 'D'],
                       quantities=[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0])
        out = mw._consolidate_harvest([piece]).set_index('plot_id')
        assert out.loc['A', 'condition_native'] == 'FRESH'
        assert pd.isna(out.loc['B', 'condition_native'])
        assert pd.isna(out.loc['C', 'condition_native'])
        assert out.loc['D', 'condition_native'] == 'DRY'
        assert out['Quantity'].astype(float).tolist() == [3.0, 7.0, 11.0, 7.0]
        assert out.attrs['condition_native_mixed'] == {
            'groups_answers_differ': 1, 'groups_answer_and_blank': 1, 'lines': 4}

    def test_the_answer_moves_no_key_and_no_quantity(self, mw):
        piece = _block(mw, [1, 2, None], plots=['A', 'A', 'B'], quantities=[1.0, 2.0, 3.0])
        with_answer = mw._consolidate_harvest([piece])
        without = mw._consolidate_harvest([piece.drop(columns='condition_native')])
        assert without['condition_native'].isna().all()
        pd.testing.assert_frame_equal(with_answer.drop(columns='condition_native'),
                                      without.drop(columns='condition_native'))

    def test_a_farm_level_sale_row_is_na(self, mw):
        piece = _block(mw, [1], plots=['A'])
        q = pd.DataFrame({'hhid': ['h'], 'code': [9.0], 'f': [1], 'qs': [2.0], 'vs': [50.0],
                          'us': [1], 'cs': [None]})
        sale = mw._sale_block(q, hhid='hhid', cropcode='code', sold_flag='f', qty_sold='qs',
                              value_sold='vs', unit_sold='us', condition='cs', perennial=True)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            out = mw.assemble_crop_production('2019-20', [piece], [sale]).reset_index()
        farm = out[out['plot_id'].eq(mw.FARM_LEVEL)]
        assert len(farm) == 1 and farm['condition_native'].isna().all()
        assert out.loc[out['plot_id'].eq('A'), 'condition_native'].tolist() == ['FRESH']


# (wave, P file) for every P file that asks; 2010-11 and 2013-14 do not.
ASKED = [
    ('2016-17', 'Cross_Sectional/ag_mod_p.dta'),
    ('2016-17', 'Panel/ag_mod_p_16.dta'),
    ('2019-20', 'Cross_Sectional/ag_mod_p.dta'),
    ('2019-20', 'Panel/ag_mod_p_19.dta'),
    ('2024-25', 'Cross_Sectional/ag_mod_p.dta'),
    ('2024-25', 'Panel/ag_mod_p_24.dta'),
]
NOT_ASKED = [('2010-11', 'Full_Sample/Agriculture/ag_mod_p.dta'), ('2013-14', 'AG_MOD_P_13.dta')]


def _served_words(decoded):
    """The ruling restated on a decoded label column: upper case; not applicable is NA."""
    word = decoded.astype('string').str.strip().str.upper()
    return word.mask(word.str.rstrip('.').str.strip().eq('NOT APPLICABLE'), pd.NA)


@pytest.mark.requires_s3
class TestOracle:

    @pytest.mark.parametrize('wave,name', ASKED)
    def test_the_reader_agrees_with_the_file_s_decoding(self, mw, wave, name):
        path = ROOT / wave / 'Data' / name
        codes = get_dataframe(str(path), convert_categoricals=False)['ag_p09_1']
        decoded = get_dataframe(str(path), convert_categoricals=True)['ag_p09_1']
        got = mw._native_conditions(codes, mw.p_condition_labels(path), 'oracle')
        want = _served_words(decoded).where(codes.notna(), pd.NA)
        assert got.isna().equals(want.isna())
        assert (got.dropna() == want.dropna()).all()
        assert got.notna().sum() > 0

    @pytest.mark.parametrize('wave,name', NOT_ASKED)
    def test_the_files_that_did_not_ask(self, mw, wave, name):
        assert mw.p_condition_labels(ROOT / wave / 'Data' / name) is None

    @pytest.fixture(scope='class')
    def served(self):
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return ll.Country('Malawi').crop_production().reset_index()

    @pytest.mark.parametrize('wave', ['2016-17', '2019-20', '2024-25'])
    def test_served_answers_are_the_wave_s_lines(self, mw, served, wave):
        rows = served[served['t'].eq(wave)]
        p = rows['perennial'].astype('boolean').fillna(False) & rows['plot_id'].ne(mw.FARM_LEVEL)
        assert rows.loc[~p, 'condition_native'].isna().all()
        assert rows['condition'].where(p).dropna().eq('unknown_condition').all()
        labels, answered = set(), 0
        for w, name in ASKED:
            if w != wave:
                continue
            raw = get_dataframe(str(ROOT / w / 'Data' / name), convert_categoricals=True)
            state = _served_words(raw['ag_p09_1'])
            labels |= set(state.dropna())
            answered += int(state.notna().sum())
        got = rows.loc[p, 'condition_native'].dropna()
        assert set(got) <= labels == {'FRESH', 'DRY'}
        # Summing lines and a blank crop code can only lower the count, never raise it.
        assert 0.9 * answered < len(got) <= answered

    def test_waves_that_did_not_ask_are_na(self, served):
        assert served.loc[served['t'].isin(['2010-11', '2013-14']),
                          'condition_native'].isna().all()
