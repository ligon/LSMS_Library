"""GH #2195, Malawi: a positive harvest on a line with no crop code keeps its row.

``_harvest_block`` used to drop every line with neither a crop label nor a crop code, so a
positive harvest whose crop the file does not record (2016-17 Module P: 23 cross-section and
31 panel lines) fell out of ``crop_production`` silently.  It is now served under the
epistemic sentinel ``unknown_crop`` (GH #1119), never named from the plot's roster text,
with the constructed ``production_obs`` ``missing-id:row:<source fingerprint>:<row>`` (the
canonical grammar, ``lsms_library/data_info.yml``).  A blank or zero quantity on such a line
is no harvest and is still not served.  The 999999 of the same issue is the missing-code
lane's (``Malawi/_/missing_codes.yml``), not this test's.

``TestBlock`` runs on invented rows.  ``TestOracle`` (``requires_s3``) derives the expected
lines from the Module G / P files through ``get_dataframe``; it pins no count.
"""
import importlib.util
import sys
import warnings

import pandas as pd
import pytest

from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Malawi'
REF = 'dvc:ag_mod_p.dta:' + '0' * 64


@pytest.fixture(scope='module')
def mw():
    path = ROOT / '_' / 'malawi.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('malawi_gh2195', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def _block(mw, codes, quantities, source_ref=REF, index=None):
    n = len(codes)
    src = pd.DataFrame({'hhid': ['h'] * n, 'pk': ['R1'] * n, 'code': codes,
                        'q': quantities, 'unit': [1] * n}, index=index)
    return mw._harvest_block(src, hhid='hhid', plotkey='pk', cropcode='code', qty='q',
                             unit='unit', perennial=True, t='2016-17', source_ref=source_ref)


class TestBlock:

    def test_a_positive_blank_code_line_is_unknown_crop_with_its_row(self, mw):
        got = _block(mw, [4.0, None, None, None], [2.0, 5.0, 0.0, None],
                     index=[0, 7, 8, 9])
        assert got['crop'].tolist()[1] == 'unknown_crop'
        assert got['production_obs'].tolist()[1] == f'missing-id:row:{REF}:7'
        assert len(got) == 2 and got['Quantity'].tolist() == [2.0, 5.0]
        assert got.attrs['crop_code_missing'] == {
            'served_positive': 1, 'dropped_zero': 1, 'dropped_no_quantity': 1}

    def test_a_coded_line_is_unchanged(self, mw):
        got = _block(mw, [4.0], [2.0])
        assert got['production_obs'].tolist() == ['reported:P:4']
        assert got['crop'].tolist() != ['unknown_crop']

    def test_refused_without_a_sidecar_fingerprint(self, mw):
        with pytest.raises(ValueError, match='need a source_ref'):
            _block(mw, [None], [3.0], source_ref=None)
        with pytest.raises(ValueError, match='need a source_ref'):
            _block(mw, [None], [3.0], source_ref='raw:ag_mod_p.dta:abc')

    def test_no_blank_code_line_needs_no_reference(self, mw):
        got = _block(mw, [4.0, None], [2.0, None], source_ref=None)
        assert len(got) == 1

    def test_no_sale_reaches_an_unknown_crop_row(self, mw):
        harv = pd.DataFrame({
            'i': ['h', 'h'], 'plot_id': pd.array(['R1', 'R1'], dtype='string'),
            'crop': ['Mango', 'unknown_crop'], '_crop_code': pd.array([1005, pd.NA], dtype='Int64'),
            'production_obs': ['reported:P:5', f'missing-id:row:{REF}:3'],
            'Quantity': pd.array([3.0, 4.0], dtype='Float64'),
            'u': pd.array(['Kilogramme'] * 2, dtype='string'),
            'condition': pd.array(['unknown_condition'] * 2, dtype='string')})
        sale = pd.DataFrame({'i': ['h'], '_crop_code': pd.array([1005], dtype='Int64'),
                             'u': pd.array(['Kilogramme'], dtype='string'),
                             'condition_sold': pd.array(['unknown_condition'], dtype='string'),
                             'Quantity_sold': [1.0], 'Value_sold': [100.0]})
        out, _, _ = mw._attach_sales('2016-17', harv, sale)
        assert out.loc[out['crop'].eq('unknown_crop'), 'Value_sold'].isna().all()


# (wave, file, module, crop code, quantity)
FILES = [
    ('2010-11', 'Full_Sample/Agriculture/ag_mod_g.dta', 'G', 'ag_g0d', 'ag_g13a'),
    ('2010-11', 'Full_Sample/Agriculture/ag_mod_p.dta', 'P', 'ag_p0d', 'ag_p09a'),
    ('2013-14', 'AG_MOD_G_13.dta', 'G', 'ag_g0b', 'ag_g13a'),
    ('2013-14', 'AG_MOD_P_13.dta', 'P', 'ag_p0c', 'ag_p09a'),
    ('2016-17', 'Cross_Sectional/ag_mod_g.dta', 'G', 'crop_code', 'ag_g13a'),
    ('2016-17', 'Cross_Sectional/ag_mod_p.dta', 'P', 'ag_p0c', 'ag_p09a'),
    ('2016-17', 'Panel/ag_mod_g_16.dta', 'G', 'crop_code', 'ag_g13a'),
    ('2016-17', 'Panel/ag_mod_p_16.dta', 'P', 'crop_code', 'ag_p09a'),
]


@pytest.mark.requires_s3
class TestOracle:

    @pytest.fixture(scope='class')
    def served(self):
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            return ll.Country('Malawi').crop_production(
                waves=['2010-11', '2013-14', '2016-17']).reset_index()

    @staticmethod
    def _expected(wave, name, crop, qty):
        raw = get_dataframe(str(ROOT / wave / 'Data' / name), convert_categoricals=False)
        if wave == '2010-11':
            raw = raw[~raw.duplicated(keep='first')]
        q = pd.to_numeric(raw[qty], errors='coerce')
        return raw.index[raw[crop].isna() & q.gt(0)], q

    @pytest.mark.parametrize('wave,name,module,crop,qty', FILES)
    def test_every_positive_blank_code_line_is_served_once(self, served, wave, name, module,
                                                           crop, qty):
        rows, q = self._expected(wave, name, crop, qty)
        mine = served[served['t'].eq(wave)
                      & served['production_obs'].astype('string').str.startswith('missing-id:row:')
                      .fillna(False)
                      & served['production_obs'].astype('string').str.contains(
                          ':' + name.rsplit('/', 1)[-1] + ':', regex=False).fillna(False)]
        assert len(mine) == len(rows)
        assert mine['crop'].eq('unknown_crop').all()
        got = sorted(int(s.rsplit(':', 1)[-1]) for s in mine['production_obs'])
        assert got == sorted(int(r) for r in rows)
        assert mine['Quantity'].astype(float).sum() == pytest.approx(float(q[rows].sum()))
        assert mine['Value_sold'].isna().all()

    def test_2016_17_module_p_has_the_issue_s_lines(self, served):
        # The issue's count: 23 cross-section and 31 panel lines.  Read, not pinned twice:
        n = sum(len(self._expected(w, f, c, q)[0]) for w, f, m, c, q in FILES
                if w == '2016-17' and m == 'P')
        mine = served[served['t'].eq('2016-17') & served['crop'].eq('unknown_crop')
                      & served['perennial'].astype('boolean').fillna(False)]
        assert len(mine) == n > 0
