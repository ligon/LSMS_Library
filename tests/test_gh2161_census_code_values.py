"""Code-shaped values of the #1983 tier-B queue, decoded (GH #2161).

Maintainer ruling 2026-12-21: every non-age candidate of
``.coder/ledger/1983-missing-codes-census/tierb_queue.json`` is missing,
with the evidence "maintainer ruling 2026-12-21 (#2161), code-shaped value
per the #1983 census".  Ages of 97-99 are excluded and stay served.  Each
candidate was traced to one source variable; the decision is keyed there.
Candidates that are not one source variable (computed values, sums that
read a blank as 0, row positions) are listed in each country's CONTENTS
entry and not decoded.

Tiers, as the other missing-code tests: the manifest, the evidence and a
synthetic decode per country are data-free; the held-file counts need the
source files (``requires_s3``).
"""
import json
import re
from collections import defaultdict

import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

# (country, file, variable, {code: cells in the held source file})
MANIFEST = [
    ('Benin', '2021-22/Data/s16b_me_ben2021.dta', 's16bq03a', {9999: 3, 9998: 1}),
    ('Benin', '2018-19/Data/s16b_me_ben2018.dta', 's16bq03a', {9999: 1}),
    ('Benin', '2021-22/Data/s16d_me_ben2021.dta', 's16dq05a', {9999: 2}),
    ('Benin', '2021-22/Data/s16a_me_ben2021.dta', 's16aq39c_1', {9999: 1}),
    ('Burkina_Faso', '2021-22/Data/Panel/s16b_me_bfa2021.dta', 's16bq07a', {9999: 1}),
    ('Burkina_Faso', '2021-22/Data/Panel/s16b_me_bfa2021.dta', 's16bq03a', {9999: 5}),
    ('Burkina_Faso', '2014/Data/emc2014_p1_biensdurables_27022015.dta', 'pm4', {999999: 1, 9999: 1, 999: 2}),
    ('Burkina_Faso', '2014/Data/emc2014_p1_biensdurables_27022015.dta', 'pm5', {999999: 1, 999: 3}),
    ('Burkina_Faso', '2018-19/Data/s12_me_bfa2018.dta', 's12q08', {9999: 1}),
    ('Togo', '2021-22/Data/s12_me_tgo2021.dta', 's12q09', {9999: 1}),
    ('Senegal', '2021-22/Data/s16b_me_sen2021.dta', 's16bq07a', {9999: 4}),
    ('Senegal', '2021-22/Data/s16b_me_sen2021.dta', 's16bq09c', {9999: 16}),
    ('Senegal', '2018-19/Data/s16b_me_sen2018.dta', 's16bq03a', {9999: 1}),
    ('Senegal', '2018-19/Data/s16c_me_sen2018.dta', 's16cq17', {9999: 9}),
    ('Ethiopia', '2015-16/Data/sect10_hh_w3.dta', 'hh_s10q01', {99: 11}),
    ('Ethiopia', '2013-14/Data/sect10_hh_w2.dta', 'hh_s10q01', {99: 5}),
    ('Ethiopia', '2011-12/Data/sect3_hh_w1.dta', 'hh_s3q22', {97: 3}),
    ('Ethiopia', '2015-16/Data/sect3_hh_w3.dta', 'hh_s3q22', {99: 1}),
    ('Ethiopia', '2011-12/Data/sect4_hh_w1.dta', 'hh_s4q04', {98: 1}),
    ('Ethiopia', '2011-12/Data/sect4_hh_w1.dta', 'hh_s4q05', {98: 3}),
    ('Ethiopia', '2011-12/Data/sect4_hh_w1.dta', 'hh_s4q07', {98: 1}),
    ('Ethiopia', '2013-14/Data/sect4_hh_w2.dta', 'hh_s4q05', {99: 2}),
    ('Ethiopia', '2013-14/Data/sect4_hh_w2.dta', 'hh_s4q07', {98: 4}),
    ('Ethiopia', '2015-16/Data/sect4_hh_w3.dta', 'hh_s4q04', {98: 1}),
    ('Ethiopia', '2015-16/Data/sect4_hh_w3.dta', 'hh_s4q05', {99: 1}),
    ('Ethiopia', '2015-16/Data/sect4_hh_w3.dta', 'hh_s4q07', {98: 4}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta', 'as02cq05a', {999: 35}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta', 'as02cq08a', {999: 19}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', 'AS02CQ05A', {999: 8}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', 'AS02CQ08A', {999: 2}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3b_p1.dta', 'as03bq05', {99: 4}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3d_p1.dta', 'as03dq04', {99: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta', 'as03eq08', {999: 41}),
    ('Niger', '2021-22/Data/s16c_me_ner2021.dta', 's16cq16c', {999: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 'cs07q04', {999: 8, 9998: 2}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 'cs07q07', {999: 2}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 'cs07q10', {999: 3}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta', 'cs07q04', {999: 2}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta', 'cs07q07', {999: 6}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta', 'cs07q10', {999: 4}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', 'cs07q05', {999: 6, 9997: 1}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', 'cs07q07', {999: 2}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p1.dta', 'ms13q03a', {999: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaactif_p1_en.dta', 'ms07q03', {99: 21}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS07P1.dta', 'MS07Q03', {99: 2}),
    ('Mali', '2014-15/Data/EACIS3A_p2.dta', 's3aq24', {999999: 12}),
    ('Mali', '2014-15/Data/EACIS3B_p2.dta', 's3bq14', {999998: 1}),
    ('Mali', '2014-15/Data/EACIS04_p1.dta', 's04q05', {999999: 13}),
    ('Mali', '2014-15/Data/EACIS04_p1.dta', 's04q08', {999999: 12, 99999: 1}),
    ('Mali', '2014-15/Data/EACIS04_p1.dta', 's04q11', {999999: 1}),
    ('CotedIvoire', '2018-19/Data/Menage/s16c_me_CIV2018.dta', 's16cq12a', {9999: 2}),
    ('CotedIvoire', '2018-19/Data/Menage/s16c_me_CIV2018.dta', 's16cq17', {9999: 14}),
    ('CotedIvoire', '2021-22/Data/s16c_me_civ2021.dta', 's16cq16a', {9999: 6}),
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq02a', {9999: 1}),
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq05a', {9999: 3}),
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq06', {9999: 6}),
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq13a', {9999: 6}),
    ('Guinea-Bissau', '2018-19/Data/s16c_me_gnb2018.dta', 's16cq17', {9999: 3}),
    ('Uganda', '2013-14/Data/AGSEC3A.dta', 'a3aq36', {999999: 2, 99999: 1, 9999: 4}),
    ('Uganda', '2011-12/Data/AGSEC3A.dta', 'a3aq36', {9999: 1}),
    ('Uganda', '2009-10/Data/AGSEC3A.dta', 'a3aq39', {999: 1}),
    ('Uganda', '2019-20/Data/HH/gsec15c.dta', 'CEC05', {9999: 1}),
    ('Malawi', '2004-05/Data/sec_i.dta', 'i07a', {999: 1}),
    ('Malawi', '2004-05/Data/sec_m1.dta', 'm05a', {999999: 6}),
    ('Malawi', '2010-11/Data/Full_Sample/Household/hh_mod_l.dta', 'hh_l05', {999999: 34}),
    ('Malawi', '2010-11/Data/Full_Sample/Household/hh_mod_l.dta', 'hh_l07', {9999999: 3, 999999: 2}),
    ('Malawi', '2013-14/Data/HH_MOD_G1_13.dta', 'hh_g05', {999: 1}),
    ('Malawi', '2016-17/Data/Cross_Sectional/ag_mod_h.dta', 'ag_h38a', {-5: 1}),
    ('Malawi', '2016-17/Data/Cross_Sectional/ag_mod_p.dta', 'ag_p09a', {999999: 1, 999: 1}),
    ('Malawi', '2016-17/Data/Cross_Sectional/hh_mod_g1.dta', 'hh_g05', {9999: 2, 999: 5}),
    ('Malawi', '2016-17/Data/Panel/hh_mod_g1_16.dta', 'hh_g05', {9999: 3}),
    ('Malawi', '2016-17/Data/Cross_Sectional/hh_mod_l.dta', 'hh_l07', {9999: 1}),
    ('Malawi', '2019-20/Data/Cross_Sectional/ag_mod_r1.dta', 'ag_r02', {999: 1}),
    ('Malawi', '2019-20/Data/Cross_Sectional/ag_mod_r1.dta', 'ag_r07', {9999: 1, 999: 1}),
    ('Malawi', '2019-20/Data/Cross_Sectional/HH_MOD_G1.dta', 'hh_g05', {999: 1}),
    ('Malawi', '2019-20/Data/Cross_Sectional/HH_MOD_L.dta', 'hh_l05', {9999: 3}),
    ('Malawi', '2019-20/Data/Panel/ag_mod_g_19.dta', 'ag_g04a', {9999: 1}),
    ('Malawi', '2024-25/Data/Cross_Sectional/ag_mod_p.dta', 'ag_p09a', {999: 2}),
    ('Malawi', '2024-25/Data/Cross_Sectional/ag_mod_q.dta', 'ag_q02a', {999: 1}),
    ('Malawi', '2024-25/Data/Cross_Sectional/ag_mod_r1.dta', 'ag_r02', {99999: 1}),
    ('Malawi', '2024-25/Data/Cross_Sectional/ag_mod_r1.dta', 'ag_r07', {99999: 1}),
    ('Malawi', '2024-25/Data/Cross_Sectional/hh_mod_l.dta', 'hh_l05', {999: 2}),
    ('Nigeria', '2010-11/Data/Post Planting Wave 1/Agriculture/sect11d_plantingw1.dta', 's11dq15', {999: 9}),
    ('Nigeria', '2010-11/Data/Post Planting Wave 1/Agriculture/sect11d_plantingw1.dta', 's11dq8', {999: 2}),
    ('Nigeria', '2010-11/Data/sect7b_plantingw1.csv', 's7bq3a', {999: 1}),
    ('Nigeria', '2010-11/Data/sect82_plantingw1.csv', 's8q4', {999: 1}),
    ('Nigeria', '2012-13/Data/Post Planting Wave 2/Agriculture/sect11e_plantingw2.dta', 's11eq6a', {999: 13}),
    ('Nigeria', '2012-13/Data/Post Planting Wave 2/Agriculture/sect11e_plantingw2.dta', 's11eq18a', {999: 1}),
    ('Nigeria', '2012-13/Data/Post Planting Wave 2/Household/sect5a_plantingw2.dta', 's5q1', {99: 1}),
    ('Nigeria', '2012-13/Data/Post Harvest Wave 2/Household/sect4a_harvestw2.dta', 's4aq52', {99: 1}),
    ('Nigeria', '2012-13/Data/sect7b_plantingw2.csv', 's7bq3a', {999: 5}),
    ('Nigeria', '2012-13/Data/sect7b_plantingw2.csv', 's7bq6a', {999: 2}),
    ('Nigeria', '2012-13/Data/sect7b_plantingw2.csv', 's7bq7a', {999: 2}),
    ('Tanzania', '2008-15/Data/upd4_hh_v.dta', 'hv_10', {77: 1}),
    ('Tanzania', '2008-15/Data/upd4_hh_j1.dta', 'hj_04', {999: 1}),
    ('Guatemala', '2000/Data/ECV17E14.DTA', 'p14a05', {999999: 138}),
    ('Panama', '2008/Data/05alimentos.dta', 's11a6a', {999: 1}),
    ('Tajikistan', '2007/Data/r1m7a.dta', 'm7aq9', {99: 2, -8: 1}),
    ('South Africa', '1993/Data/M2_NFS4.dta', 'dura_n', {-4: 8, -3: 1}),
    ('Togo', '2018/Data1/s09c_me_tgo2018.dta', 's09cq03', {9999: 1}),
    ('Guyana', '1992/Data/DRBLS.dta', 'vali12', {999: 1}),
    ('Guyana', '1992/Data/DRBLS.dta', 'vali25', {9999: 1}),
    ('GhanaLSS', '1987-88/Data/Y05B1.DAT', 'EARN', {7777: 1}),
    ('GhanaLSS', '1998-99/Data/SEC8B.DTA', 's8bq4a', {999: 1}),
    ('GhanaLSS', '2016-17/Data/g7sec9a.dta', 's9aq2', {99999: 1, 9999: 1, 999: 1}),
    ('GhanaLSS', '2016-17/Data/g7sec9a.dta', 's9aq4', {99999: 3, 9999: 2, 999: 1}),
    ('GhanaLSS', '2016-17/Data/g7price.dta', 'pricea', {999: 5}),
    ('GhanaLSS', '2016-17/Data/g7price.dta', 'pricec', {999: 2}),
    ('GhanaLSS', '2016-17/Data/g7price.dta', 'quantityb', {999: 1}),
    ('GhanaLSS', '2016-17/Data/g7price.dta', 'quantityc', {999: 1}),
    ('GhanaSPS', '2017-18/Data/11a_foodconsumption_prod_purch.dta', 'purchasedquant', {999: 1}),
    ('GhanaSPS', '2017-18/Data/11a_foodconsumption_prod_purch.dta', 'producedquant', {999: 1}),
    # GH #1997's P2 purchase-count entry, made unconditional by this ruling.
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p2.dta', 'ms13q03a', {999: 71}),
]

AGE_COLUMNS = {'Age', 'age', 'Age_months'}


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def _ruled():
    """Every shipped decision whose evidence names GH #2161."""
    out = []
    for path in sorted(countries_root().glob(f'*/_/{mc.CURATED_FILE}')):
        for d in mc.load_decisions(path):
            if any('#2161' in e['locator'] for e in d.evidence):
                out.append((path.parent.parent.name, d))
    return out


def _queue():
    root = countries_root().parent.parent
    path = root / '.coder' / 'ledger' / '1983-missing-codes-census' / 'tierb_queue.json'
    if not path.exists():
        pytest.skip('the #1983 census queue is not in this checkout')
    return {r['rank']: r for r in json.loads(path.read_text())}


def test_the_shipped_decisions_are_the_manifest():
    got = sorted((c, d.file, d.variable, tuple(sorted(d.codes))) for c, d in _ruled())
    want = sorted((c, f, v, tuple(sorted(n))) for c, f, v, n in MANIFEST)
    assert got == want


def test_each_decision_is_tier_b_missing_and_names_the_ruling():
    for country, d in _ruled():
        assert d.tier == 'B' and set(d.meanings) == {'missing'}, (country, d.variable)
        assert any(e['kind'] == 'issue' and 'maintainer ruling 2026-12-21' in e['locator']
                   for e in d.evidence), (country, d.variable)
        assert len(d.evidence) >= 2, (country, d.variable)


def test_no_decision_of_this_ruling_decodes_an_age():
    """The ruling excludes ages of 97-99: no #2161 decision cites an Age row of
    the census queue, and every Age row of the queue is cited by none."""
    queue = _queue()
    cited = set()
    for country, d in _ruled():
        for e in d.evidence:
            cited |= {int(k) for k in re.findall(r'rank (\d+):', e['locator'])}
    assert cited, 'the decisions cite no census rank'
    ages = {k for k, r in queue.items() if r['column'] in AGE_COLUMNS}
    assert ages and not cited & ages
    assert all(queue[k]['column'] not in AGE_COLUMNS for k in cited)


def _frame(country, file):
    """One row per (decision variable, code) of the file plus a neighbour row;
    every decision variable of the file is present, as decode requires."""
    spec = mc.country_specs(country)[file]
    cols = {d.variable for d in spec.decisions}
    cols |= {d.when['variable'] for d in spec.decisions if d.when}
    ruled = [(v, n) for c, f, v, n in MANIFEST if c == country and f == file]
    listed = defaultdict(set)
    for d in spec.decisions:
        listed[d.variable] |= {float(c) for c in d.codes}
    rows, expect = [], defaultdict(list)
    for var, counts in ruled:
        for code in counts:
            # A neighbour that no decision of the file lists for this variable.
            neighbour = next(code + k for k in (1, -1, 2, -2, 3)
                             if float(code + k) not in listed[var])
            for value, na in ((float(code), True), (float(neighbour), False)):
                row = {c: 1.0 for c in cols}
                row[var] = value
                rows.append(row)
                for v, _ in ruled:
                    expect[v].append(na if v == var else False)
    return pd.DataFrame(rows), expect


COUNTRIES = sorted({c for c, *_ in MANIFEST})


@pytest.mark.parametrize('country', COUNTRIES)
def test_synthetic_decode(country):
    files = sorted({f for c, f, *_ in MANIFEST if c == country})
    for file in files:
        raw, expect = _frame(country, file)
        out, _, reports = mc.decode(raw, country, file)
        for var, na in expect.items():
            assert out[var].isna().tolist() == na, (country, file, var)
        hit = {(r['variable'], r['code']) for r in reports}
        for c, f, v, counts in MANIFEST:
            if c == country and f == file:
                assert {(v, code) for code in counts} <= hit, (country, file, v)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', COUNTRIES)
def test_held_file_counts(country):
    from lsms_library.local_tools import get_dataframe
    seen = {}
    for c, file, var, counts in MANIFEST:
        if c != country:
            continue
        path = countries_root() / country / file
        if file not in seen:
            seen[file] = (get_dataframe(path, convert_categoricals=False, missing_codes=False),
                          get_dataframe(path, convert_categoricals=False))
        native, served = seen[file]
        col = mc._column(native, var)
        for code, n in counts.items():
            hit = native[col].eq(code)
            assert int(hit.sum()) == n, (country, file, var, code)
            assert served[col][hit].isna().all(), (country, file, var, code)
