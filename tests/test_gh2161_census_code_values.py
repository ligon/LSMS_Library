"""Code-shaped values of the #1983 tier-B queue, decoded (GH #2161).

Maintainer ruling 2026-12-21: every non-age candidate of
``.coder/ledger/1983-missing-codes-census/tierb_queue.json`` is missing,
with the evidence "maintainer ruling 2026-12-21 (#2161), code-shaped value
per the #1983 census".  Ages of 97-99 are excluded and stay served, except
the asset ages, ruled on 2026-12-22 ("check each, decode if code"): 99 is
decoded in six country-waves, and in Nigeria's three by the evening ruling
of the same day (item I), which also decodes Nigeria's 98 where the owner
question holds its own code 98.  Item 10 of the
2026-12-21 rulings serves values that read as real; applied to Niger's
community prices on 2026-12-22, a 999 g reading is served and only two
non-gram cells keep a (conditional) decode.  The same rule, ruled on the
evening of 2026-12-22, serves Uganda's two food ``CEB07`` 999s and
Nigeria's 2010-11 non-food ``s8q4`` 999 as recorded
(``SERVED_AS_RECORDED``).  Each candidate was traced to one source
variable; the decision is keyed there.  Candidates that are not one source
variable (computed values, sums that read a blank as 0, row positions) are
listed in each country's CONTENTS entry and not decoded.

Tiers, as the other missing-code tests: the manifest, the evidence and a
synthetic decode per country are data-free; the held-file counts need the
source files (``requires_s3``).
"""
import dataclasses
import json
import re
from collections import defaultdict

import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

_NG_W1_ASSETS = '2010-11/Data/Post Planting Wave 1/Household/sect5b_plantingw1.dta'
_NG_W2_ASSETS = '2012-13/Data/Post Planting Wave 2/Household/sect5b_plantingw2.dta'
_NG_W3_ASSETS = '2015-16/Data/sect5_plantingw3.dta'
# (country, file, variable, {code: cells in the held source file})
MANIFEST = [
    ('Benin', '2021-22/Data/s16b_me_ben2021.dta', 's16bq03a', {9999: 3, 9998: 1}),
    ('Benin', '2018-19/Data/s16b_me_ben2018.dta', 's16bq03a', {9999: 1}),
    ('Benin', '2021-22/Data/s16a_me_ben2021.dta', 's16aq39c_1', {9999: 1}),
    ('Benin', '2021-22/Data/s16d_me_ben2021.dta', 's16dq05a', {9999: 2}),
    ('Benin', '2021-22/Data/s16d_me_ben2021.dta', 's16dq02a', {9999: 1}),
    ('Burkina_Faso', '2021-22/Data/Panel/s16b_me_bfa2021.dta', 's16bq07a', {9999: 1}),
    ('Burkina_Faso', '2021-22/Data/Panel/s16b_me_bfa2021.dta', 's16bq03a', {9999: 5}),
    ('Burkina_Faso', '2014/Data/emc2014_p1_biensdurables_27022015.dta', 'pm4', {999999: 1, 9999: 1, 999: 2}),
    ('Burkina_Faso', '2014/Data/emc2014_p1_biensdurables_27022015.dta', 'pm5', {999999: 1, 999: 3}),
    ('Burkina_Faso', '2014/Data/emc2014_p1_biensdurables_27022015.dta', 'pm2', {999: 40}),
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
    ('Ethiopia', '2013-14/Data/sect4_hh_w2.dta', 'hh_s4q05', {99: 2}),
    ('Ethiopia', '2015-16/Data/sect4_hh_w3.dta', 'hh_s4q05', {99: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta', 'as02cq05a', {999: 35}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta', 'as02cq08a', {999: 19}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', 'AS02CQ05A', {999: 8}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', 'AS02CQ08A', {999: 2}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3b_p1.dta', 'as03bq05', {99: 4}),
    # C/K, 2026-12-22: the sub-parcel order number's 98, a code (one line).
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3b_p1.dta', 'as03bq05', {98: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3d_p1.dta', 'as03dq04', {99: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta', 'as03eq08', {999: 41}),
    ('Niger', '2021-22/Data/s16c_me_ner2021.dta', 's16cq16c', {999: 1}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 'cs07q04', {9998: 2}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', 'cs07q05', {9997: 1}),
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
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq06', {9999: 6}),
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq02a', {9999: 1}),
    ('CotedIvoire', '2021-22/Data/s16d_me_civ2021.dta', 's16dq05a', {9999: 3}),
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
    ('Tajikistan', '2007/Data/r1m7a.dta', 'm7aq9', {99: 2, -8: 1}),
    ('South Africa', '1993/Data/M2_NFS4.dta', 'dura_n', {-4: 8, -3: 1}),
    ('Togo', '2018/Data1/s09c_me_tgo2018.dta', 's09cq03', {9999: 1}),
    ('Guyana', '1992/Data/DRBLS.dta', 'vali12', {999: 1}),
    ('Guyana', '1992/Data/DRBLS.dta', 'vali25', {9999: 1}),
    ('GhanaLSS', '1987-88/Data/Y05B1.DAT', 'EARN', {7777: 1}),
    ('GhanaLSS', '1998-99/Data/SEC8B.DTA', 's8bq4a', {999: 1}),
    ('GhanaLSS', '2016-17/Data/g7sec9a.dta', 's9aq2', {99999: 1, 9999: 1, 999: 1}),
    ('GhanaLSS', '2016-17/Data/g7sec9a.dta', 's9aq4', {99999: 3, 9999: 2, 999: 1}),
    ('GhanaSPS', '2017-18/Data/11a_foodconsumption_prod_purch.dta', 'purchasedquant', {999: 1}),
    ('GhanaSPS', '2017-18/Data/11a_foodconsumption_prod_purch.dta', 'producedquant', {999: 1}),
    # GH #1997's P2 purchase-count entry, made unconditional by this ruling.
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p2.dta', 'ms13q03a', {999: 71}),
    # Asset ages, maintainer ruling 2026-12-22 ("check each, decode if code").
    ('Burkina_Faso', '2014/Data/emc2014_p1_biensdurables_27022015.dta', 'pm3', {99: 85}),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaactif_p1_en.dta', 'ms07q04', {99: 25}),
    # C/K, 2026-12-22: the simple bed's 98 years, as unknown.
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaactif_p1_en.dta', 'ms07q04', {98: 1}),
    ('Niger', '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS07P1.dta', 'MS07Q04', {99: 6}),
    ('Guatemala', '2000/Data/ECV17E14.DTA', 'p14a03', {99: 12}),
    ('Serbia', '2007/Data/m2_durables.dta', 's28', {99: 5}),
    ('Malawi', '2004-05/Data/sec_m1.dta', 'm04a', {99: 1}),
    # Nigeria's asset ages, maintainer ruling 2026-12-22 (evening), item I:
    # 99 unconditionally; 98 only beside the owner code (CONDITIONAL).
    ('Nigeria', _NG_W1_ASSETS, 's5q3', {99: 3}),
    ('Nigeria', _NG_W2_ASSETS, 's5q3', {99: 5}),
    ('Nigeria', _NG_W3_ASSETS, 's5q3', {99: 6}),
]

_AS2C_P1 = '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta'
_COMS_P1 = '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta'
_COMS_P2 = '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta'
_COMS_14 = '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta'
_ALI_P1 = '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p1.dta'

# Item 10 applied to Niger (2026-12-22): 999 stays decoded on two non-gram
# 2011-12 P1 reading-1 cells, each named by a when: on an UNLABELLED column,
# because the unit cs07q05 is value labels on the wave script's label read
# and _when_hits refuses a labelled companion whose code is not tier A.  Item
# J (a), 2026-12-22 (evening): grappe 2's gram petrol 999 is decoded too, as
# the same fill value as its firewood; no unlabelled column names it alone
# (its price is also grappe 109's rice), so grappe 2's three no-sibling 999s
# (firewood, petrol, and an electricity line the script drops) are one
# decision on grappe.  (country, file, variable, code, when variable, when code)
CONDITIONAL = [
    ('Niger', _COMS_P1, 'cs07q04', 999, 'grappe', 203),     # Kg sugar, 550 FCFA
    ('Niger', _COMS_P1, 'cs07q04', 999, 'grappe', 2),       # firewood, petrol, electricity
    # Nigeria asset ages (item I, 2026-12-22): 98 where the owner question
    # s5q2 holds its "owned in common" code 98.  s5q2 is unlabelled in all
    # three files, so the companion reads as a number on both reads.
    ('Nigeria', _NG_W1_ASSETS, 's5q3', 98, 's5q2', 98),
    ('Nigeria', _NG_W2_ASSETS, 's5q3', 98, 's5q2', 98),
    ('Nigeria', _NG_W3_ASSETS, 's5q3', 98, 's5q2', 98),
    # C/K, 2026-12-22: one household's 998 donkey carts of manure, as unknown.
    ('Niger', _AS2C_P1, 'as02cq05a', 998, 'hid', 15312),
]

#: Decisions of the C/K ruling (2026-12-22) whose meaning is ``unknown``:
#: the instrument's own 98-ending codes mean don't know.  Every other #2161
#: decision is ``missing``.  (country, file, variable, code)
UNKNOWN_MEANING = {
    ('Niger', _AS2C_P1, 'as02cq05a', 998),
    ('Niger', '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaactif_p1_en.dta', 'ms07q04', 98),
}

# 999 readings served as recorded (item 10): (file, variable, held cells at
# 999, of which served as 999 on the decoded read).
SERVED_999 = [
    (_COMS_P1, 'cs07q04', 8, 4),   # grappe 203's Kg sugar and grappe 2's three decoded
    (_COMS_P1, 'cs07q07', 2, 2),
    (_COMS_P1, 'cs07q10', 3, 3),
    (_COMS_P2, 'cs07q04', 2, 2),
    (_COMS_P2, 'cs07q07', 6, 6),
    (_COMS_P2, 'cs07q10', 4, 4),
    (_COMS_14, 'cs07q05', 6, 6),
    (_COMS_14, 'cs07q07', 2, 2),
    (_ALI_P1, 'ms13q03a', 1, 1),
]

# Asset-age rows of the census queue (rank: country) and the ruling's outcome.
ASSET_AGE_DECODED = {30: 'Burkina_Faso', 33: 'Niger', 51: 'Niger', 54: 'Guatemala',
                     104: 'Serbia', 119: 'Malawi',
                     # item I, 2026-12-22 (evening): Nigeria's three, kept until then
                     68: 'Nigeria', 92: 'Nigeria', 93: 'Nigeria'}
ASSET_AGE_KEPT = {}

AGE_COLUMNS = {'Age', 'age', 'Age_months'}


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def _is_2161(d):
    """A decision is this issue's when an ``issue`` evidence item is FOR it:
    its locator begins ``GH #2161``.  A decision another issue made may cite
    #2161's ruling inside its text (Mali's s2dq09c, a GH #2214 decision, reads
    999,998 as missing under it), and one #2161 widened keeps its first issue
    (Niger's P2 ms13q03a, GH #1997)."""
    return any(e['kind'] == 'issue' and e['locator'].startswith('GH #2161')
               for e in d.evidence)


def _ruled():
    """Every shipped decision that GH #2161 made or changed."""
    out = []
    for path in sorted(countries_root().glob(f'*/_/{mc.CURATED_FILE}')):
        for d in mc.load_decisions(path):
            if _is_2161(d):
                out.append((path.parent.parent.name, d))
    return out


def _queue():
    root = countries_root().parent.parent
    path = root / '.coder' / 'ledger' / '1983-missing-codes-census' / 'tierb_queue.json'
    if not path.exists():
        pytest.skip('the #1983 census queue is not in this checkout')
    return {r['rank']: r for r in json.loads(path.read_text())}


def _when(d):
    return None if d.when is None else (d.when['variable'], d.when['equals'])


def test_the_shipped_decisions_are_the_manifest():
    got = sorted(((c, d.file, d.variable, tuple(sorted(d.codes)), _when(d)) for c, d in _ruled()),
                 key=repr)
    want = sorted([(c, f, v, tuple(sorted(n)), None) for c, f, v, n in MANIFEST]
                  + [(c, f, v, (code,), (wv, we)) for c, f, v, code, wv, we in CONDITIONAL],
                  key=repr)
    assert got == want


def test_each_decision_is_tier_b_missing_and_names_the_ruling():
    for country, d in _ruled():
        unknown = {(country, d.file, d.variable, c) for c in d.codes} <= UNKNOWN_MEANING
        want = {'unknown'} if unknown else {'missing'}
        assert d.tier == 'B' and set(d.meanings) == want, (country, d.variable)
        assert any(e['kind'] == 'issue' and ('maintainer ruling 2026-12-21' in e['locator']
                                             or 'maintainer ruling 2026-12-22' in e['locator'])
                   for e in d.evidence), (country, d.variable)
        assert len(d.evidence) >= 2, (country, d.variable)


def _cited(d):
    return {int(k) for e in d.evidence for k in re.findall(r'rank (\d+):', e['locator'])}


def test_ages_are_decoded_only_by_the_asset_age_ruling():
    """The 2026-12-21 ruling excludes ages of 97-99.  The asset ages were ruled
    on 2026-12-22: 99 is decoded where it is a code (six country-waves), and
    in Nigeria's three by the evening ruling (item I).  So the only Age rows
    of the queue that any #2161 decision cites are the nine decoded asset
    ages, each by a decision whose issue names a 2026-12-22 ruling, on
    assets.Age."""
    queue = _queue()
    cited = set()
    for country, d in _ruled():
        ranks = _cited(d)
        cited |= ranks
        ages = {k for k in ranks if queue[k]['column'] in AGE_COLUMNS}
        if ages:
            assert {queue[k]['table'] for k in ages} == {'assets'}, (country, d.variable)
            assert any(e['kind'] == 'issue' and 'maintainer ruling 2026-12-22' in e['locator']
                       for e in d.evidence), (country, d.variable)
    assert cited, 'the decisions cite no census rank'
    ages = {k for k, r in queue.items() if r['column'] in AGE_COLUMNS}
    assert cited & ages == set(ASSET_AGE_DECODED)
    for rank, country in {**ASSET_AGE_DECODED, **ASSET_AGE_KEPT}.items():
        assert queue[rank]['country'] == country and queue[rank]['table'] == 'assets', rank
        assert queue[rank]['column'] == 'Age' and queue[rank]['code'] == 99, rank
    assert not cited & set(ASSET_AGE_KEPT)


def test_nigeria_asset_age_decisions():
    """Item I (2026-12-22, evening): in each of the three post-planting asset
    files, s5q3 = 99 is decoded unconditionally and 98 only where s5q2 = 98;
    97 and every other age are served.  Synthetic, on the shipped decisions."""
    for f in (_NG_W1_ASSETS, _NG_W2_ASSETS, _NG_W3_ASSETS):
        raw = pd.DataFrame({'s5q3': [99., 99., 98., 98., 97., 5.],
                            's5q2': [1., 98., 98., 1., 98., 98.]})
        out, _, _ = mc.decode(raw, 'Nigeria', f)
        assert out['s5q3'].isna().tolist() == [True, True, True, False, False, False], f
        assert out['s5q3'].tolist()[3:] == [98., 97., 5.], f
        assert out['s5q2'].tolist() == raw['s5q2'].tolist(), f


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
    # One column per variable, though a variable may carry two decisions
    # (Niger as03bq05: 99 and, since C/K on 2026-12-22, 98).
    variables = sorted({v for v, _ in ruled})
    for var, counts in ruled:
        for code in counts:
            # A neighbour that no decision of the file lists for this variable.
            neighbour = next(code + k for k in (1, -1, 2, -2, 3)
                             if float(code + k) not in listed[var])
            for value, na in ((float(code), True), (float(neighbour), False)):
                row = {c: 1.0 for c in cols}
                row[var] = value
                rows.append(row)
                for v in variables:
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


def _coms_p1(labelled):
    """A P1 CS07 grid as the wave script reads it: the code read, or the
    label read (units as text).  Rows: the Kg sugar (grappe 203), the Unite
    firewood (grappe 2, 250 FCFA), the gram petrol of grappe 2 (500 FCFA),
    the gram sugar of grappe 202 (550 FCFA), the missing-unit electricity of
    grappe 2, 9,998, two neighbours, and grappe 109's gram rice at the
    petrol's price (500 FCFA), with a sibling reading of 1,000 g."""
    rows = [  # grappe, price, reading 1, unit code, readings 2 and 3
        (203, 550.0, 999.0, 1, 1002.0, 962.0),
        (2, 250.0, 999.0, 7, None, None),
        (2, 500.0, 999.0, 2, None, None),
        (202, 550.0, 999.0, 2, 1002.0, 962.0),
        (2, 79.0, 999.0, 9, None, None),
        (5, 300.0, 9998.0, 2, None, None),
        (203, 550.0, 1000.0, 1, 999.0, 999.0),
        (7, 250.0, 998.0, 7, None, None),
        (109, 500.0, 999.0, 2, 1000.0, None),
    ]
    df = pd.DataFrame(rows, columns=['grappe', 'cs07q03', 'cs07q04', 'cs07q05',
                                     'cs07q07', 'cs07q10'])
    df['grappe'] = df['grappe'].astype('int16')
    for c in ('cs07q07', 'cs07q10'):
        df[c] = df[c].astype(float)
    if labelled:
        df['cs07q05'] = df['cs07q05'].map({1: 'Kilogramme', 2: 'Gramme', 7: 'Unité',
                                           9: 'Manquant'}).astype(object)
    else:
        df['cs07q05'] = df['cs07q05'].astype(float)
    return df


@pytest.mark.parametrize('labelled', [False, True])
def test_niger_coms_p1_decodes_the_kg_sugar_and_grappe_2(labelled):
    """Item 10, applied 2026-12-22, and item J (a) that evening: on both of
    the script's reads, cs07q04 = 999 is decoded on the Kg sugar and on
    grappe 2's three no-sibling lines (firewood, petrol, electricity); the
    other gram 999s (grappe 202's sugar at the same price as grappe 203's,
    grappe 109's rice at the petrol's price) are served, 9,998 is decoded,
    and readings 2 and 3 keep their 999s."""
    raw = _coms_p1(labelled)
    out, _, reports = mc.decode(raw, 'Niger', _COMS_P1)
    assert out['cs07q04'].isna().tolist() == [True, True, True, False, True, True,
                                              False, False, False]
    assert out['cs07q04'].dropna().tolist() == [999.0, 1000.0, 998.0, 999.0]
    assert out['cs07q07'].tolist()[6] == 999.0 and out['cs07q10'].tolist()[6] == 999.0
    hits = sorted((r['variable'], r['code'], r['cells']) for r in reports
                  if r['variable'] == 'cs07q04')
    # One report per decision: grappe 203's 999, grappe 2's three, then 9,998.
    assert hits == [('cs07q04', 999, 1), ('cs07q04', 999, 3), ('cs07q04', 9998, 1)]


def test_niger_unit_keyed_when_would_be_refused():
    """Why the two decisions are not keyed on the unit: on the label read,
    cs07q05 holds text, and a when: on a labelled companion whose code is not
    tier A is refused (missing_codes._when_hits)."""
    spec = mc.country_specs('Niger')[_COMS_P1]
    d = next(d for d in spec.decisions if d.when and d.when['variable'] == 'grappe')
    unit_keyed = dataclasses.replace(d, when={'variable': 'cs07q05', 'equals': 1})
    with pytest.raises(mc.MissingCodeConfigError, match='value labels'):
        mc._when_hits(_coms_p1(True), spec, unit_keyed, 'Niger', _COMS_P1)
    assert mc._when_hits(_coms_p1(False), spec, unit_keyed, 'Niger', _COMS_P1).tolist() == \
        [True, False, False, False, False, False, True, False, False]


@pytest.mark.parametrize('file', [_COMS_P2, _COMS_14, _ALI_P1])
def test_niger_999_readings_are_served(file):
    """Item 10: a 999 reading on these files is served (the P2 and 2014-15
    community prices in grams, and P1's 999 g purchase count); 9,997 is still
    decoded in 2014-15."""
    spec = mc.country_specs('Niger').get(file)
    decisions = () if spec is None else spec.decisions
    assert not [d for d in decisions if 999 in d.codes and d.variable in
                ('cs07q04', 'cs07q05', 'cs07q07', 'cs07q10', 'ms13q03a')], file
    cols = {d.variable for d in decisions} | {d.when['variable'] for d in decisions if d.when}
    var = {_COMS_P2: 'cs07q04', _COMS_14: 'cs07q05', _ALI_P1: 'ms13q03a'}[file]
    others = {_COMS_P2: ['cs07q07', 'cs07q10'], _COMS_14: ['cs07q07'], _ALI_P1: []}[file]
    raw = pd.DataFrame({c: [1.0, 1.0] for c in cols | {var, *others}})
    raw[var] = [999.0, 9997.0]
    for o in others:
        raw[o] = [999.0, 999.0]
    out, _, _ = mc.decode(raw, 'Niger', file)
    assert out[var].tolist()[0] == 999.0
    assert pd.isna(out[var].tolist()[1]) == (file == _COMS_14)
    for o in others:
        assert out[o].tolist() == [999.0, 999.0]


@pytest.mark.requires_s3
def test_niger_held_999_cells_served_and_conditional():
    """On the held files: each 999 count, the cells still 999 after the
    decode, and the conditional cells (grappe 203's Kg sugar; grappe 2's
    firewood, petrol and electricity) decoded on BOTH reads (the label read
    must not raise)."""
    from lsms_library.local_tools import get_dataframe
    for file, var, held, served in SERVED_999:
        path = countries_root() / 'Niger' / file
        native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        col = mc._column(native, var)
        assert int(native[col].eq(999).sum()) == held, (file, var)
        for cats in (False, True):
            got = get_dataframe(path, convert_categoricals=cats)
            assert int(got[col].eq(999).sum()) == served, (file, var, cats)
    path = countries_root() / 'Niger' / _COMS_P1
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    want = native['cs07q04'].eq(999) & (native['grappe'].eq(203) | native['grappe'].eq(2))
    assert int(want.sum()) == 4
    # Kilogramme; Gramme (petrol); Unite (firewood); missing (electricity)
    assert sorted(native.loc[want, 'cs07q05'].tolist()) == [1.0, 2.0, 7.0, 9.0]
    # The petrol's price names one other 999, a served gram reading (rice).
    rice = native['cs07q04'].eq(999) & native['cs07q03'].eq(500) & ~native['grappe'].eq(2)
    assert native.loc[rice, ['grappe', 'cs07q05', 'cs07q07']].values.tolist() == [[109, 2.0, 1000.0]]
    for cats in (False, True):
        got = get_dataframe(path, convert_categoricals=cats)
        assert got.loc[want, 'cs07q04'].isna().all()
        assert (got.loc[rice, 'cs07q04'] == 999).all()
        # 4 conditional 999s + 2 at 9,998 (#2161) + 1,768 at 9,999 (#1088/#2219)
        assert int(got['cs07q04'].isna().sum() - native['cs07q04'].isna().sum()) == 4 + 2 + 1768


@pytest.mark.requires_s3
def test_niger_community_prices_serve_999_grams():
    """The built table: 999 g readings are served (2011-12 18: the 20 native
    gram cells, less P2 rows 13540 and 13541, which are the same line, and
    less grappe 2's petrol, decoded under item J (a) on 2026-12-22; 2014-15
    8 in visit 1 and 2 more in visit 2), and no Kg or Unite reading of
    999 is served."""
    import warnings
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        df = ll.Country('Niger').community_prices(waves=['2011-12', '2014-15'])
    flat = df.reset_index()
    at = flat[flat['Quantity'].eq(999)]
    second = at['t'].eq('2014-15') & at['visit'].eq(2)
    got = at[~second].groupby(['t', 'u']).size().to_dict()
    assert got == {('2011-12', 'Gramme'): 18, ('2014-15', 'Gramme'): 8}, got
    assert at.loc[second, 'u'].tolist() == ['Gramme'] * 2
    assert at.groupby(['t', 'u']).size().to_dict() == {
        ('2011-12', 'Gramme'): 18, ('2014-15', 'Gramme'): 10}
    assert not at['u'].isna().any()   # the missing-unit electricity 999 is not served
    assert not flat['Quantity'].isin([9998, 9997]).any()


# Served as recorded by the maintainer's ruling of 2026-12-22 on #2161 (item
# 10's rule: a value inside its peers' range is served).  PR #2248 had shipped
# a decision for each; they are removed.  (country, file, variable, code,
# cells holding the code in the held file)
SERVED_AS_RECORDED = [
    ('Uganda', '2018-19/Data/GSEC15B.dta', 'CEB07', 999, 1),
    ('Uganda', '2019-20/Data/HH/gsec15b.dta', 'CEB07', 999, 1),
    ('Nigeria', '2010-11/Data/sect82_plantingw1.csv', 's8q4', 999, 1),
    # Ethiopia hours worked, 98 in every hours field (C/K, 2026-12-22): 14
    # hours times 7 days, heaping with the other multiples of 7.
    ('Ethiopia', '2011-12/Data/sect4_hh_w1.dta', 'hh_s4q04', 98, 1),
    ('Ethiopia', '2011-12/Data/sect4_hh_w1.dta', 'hh_s4q05', 98, 3),
    ('Ethiopia', '2011-12/Data/sect4_hh_w1.dta', 'hh_s4q07', 98, 1),
    ('Ethiopia', '2013-14/Data/sect4_hh_w2.dta', 'hh_s4q07', 98, 4),
    ('Ethiopia', '2015-16/Data/sect4_hh_w3.dta', 'hh_s4q04', 98, 1),
    ('Ethiopia', '2015-16/Data/sect4_hh_w3.dta', 'hh_s4q07', 98, 4),
]


def test_niger_input_998_is_decoded_for_hid_15312_only():
    """C/K (2026-12-22): as02cq05a = 998 is unknown on household 15312 only;
    its neighbours' 98 carts and another household's 998 are served, and
    999 is decoded everywhere.  Synthetic, on the shipped decisions."""
    spec = mc.country_specs('Niger')[_AS2C_P1]
    cols = {d.variable for d in spec.decisions} | {d.when['variable'] for d in spec.decisions if d.when}
    raw = pd.DataFrame({c: [1.0] * 5 for c in cols})
    raw['hid'] = [15312.0, 15312.0, 15311.0, 15313.0, 15314.0]
    raw['as02cq05a'] = [998.0, 999.0, 98.0, 98.0, 998.0]
    out, _, reports = mc.decode(raw, 'Niger', _AS2C_P1)
    assert out['as02cq05a'].isna().tolist() == [True, True, False, False, False]
    assert out['hid'].tolist() == raw['hid'].tolist()
    (r,) = [r for r in reports if r['variable'] == 'as02cq05a' and r['code'] == 998]
    assert r['cells'] == 1 and r['meanings'] == ['unknown']


@pytest.mark.requires_s3
def test_niger_input_998_held_cell():
    """On the held file, and on both reads: one 998, at hid 15312, NA; the
    98s of its grappe neighbours served."""
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / 'Niger' / _AS2C_P1
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    q, hid = native['as02cq05a'], native['hid']
    assert int(q.eq(998).sum()) == 1 and hid[q.eq(998)].tolist() == [15312]
    nb = hid.isin([15311, 15313]) & q.eq(98)
    assert int(nb.sum()) == 2
    for cats in (False, True):
        got = get_dataframe(path, convert_categoricals=cats)
        assert got.loc[q.eq(998), 'as02cq05a'].isna().all()
        assert (got.loc[nb, 'as02cq05a'] == 98).all()


@pytest.mark.parametrize('country,file,var,code,cells', SERVED_AS_RECORDED)
def test_served_as_recorded_has_no_decision(country, file, var, code, cells):
    """No shipped decision lists the code on the variable, and the decode
    returns it unchanged."""
    spec = mc.country_specs(country).get(file)
    decisions = () if spec is None else spec.decisions
    assert not [d for d in decisions
                if d.variable.casefold() == var.casefold() and code in d.codes], (country, file, var)
    if spec is None:
        return
    cols = {d.variable for d in decisions} | {d.when['variable'] for d in decisions if d.when}
    raw = pd.DataFrame({c: [1.0] for c in cols | {var}})
    raw[var] = [float(code)]
    out, _, _ = mc.decode(raw, country, file)
    assert out[var].tolist() == [float(code)]


@pytest.mark.requires_s3
@pytest.mark.parametrize('country,file,var,code,cells', SERVED_AS_RECORDED)
def test_served_as_recorded_held_cells(country, file, var, code, cells):
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / country / file
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(path, convert_categoricals=False)
    col = mc._column(native, var)
    hit = native[col].eq(code)
    assert int(hit.sum()) == cells, (country, file, var)
    assert served[col][hit].eq(code).all(), (country, file, var)


# Item I on the held files: (file, s5q3 = 99 cells, s5q3 = 98 cells with
# s5q2 = 98 (decoded), s5q3 = 98 cells with another owner (served)).
NIGERIA_ASSET_AGE_CELLS = [
    (_NG_W1_ASSETS, 3, 3, 10),
    (_NG_W2_ASSETS, 5, 28, 3),
    (_NG_W3_ASSETS, 6, 1, 1),
]


@pytest.mark.requires_s3
@pytest.mark.parametrize('file,n99,n98_owner,n98_other', NIGERIA_ASSET_AGE_CELLS)
def test_nigeria_asset_age_held_cells(file, n99, n98_owner, n98_other):
    """On both reads (the build reads value labels): the 99s and the 98s
    beside the owner code 98 are NA, the other 98s are served, and s5q2 is
    read as a number (so the when: companion is never refused)."""
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / 'Nigeria' / file
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    age, owner = native['s5q3'], native['s5q2']
    assert int(age.eq(99).sum()) == n99
    assert int((age.eq(98) & owner.eq(98)).sum()) == n98_owner
    assert int((age.eq(98) & owner.ne(98)).sum()) == n98_other
    gone = age.eq(99) | (age.eq(98) & owner.eq(98))
    for cats in (False, True):
        got = get_dataframe(path, convert_categoricals=cats)
        assert not isinstance(got['s5q2'].dtype, pd.CategoricalDtype)
        assert got.loc[gone, 's5q3'].isna().all(), cats
        assert int(got['s5q3'].eq(98).sum()) == n98_other, cats
        assert int(got['s5q3'].isna().sum() - age.isna().sum()) == int(gone.sum()), cats
