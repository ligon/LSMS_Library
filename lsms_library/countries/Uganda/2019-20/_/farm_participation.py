"""farm_participation, Uganda 2019-20 (GH #2211).

As 2018-19, except that agsec1 holds only the households with an agriculture
form.  hh_crp2 asks about the second season of 2018 (4A Q1, visit 1) and
hh_crp1 about January to June 2019 (4B Q1, visit 2).
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, build_wave, crop_gates, link_questions, no_to_both, raw, routed_on, screen)
from lsms_library.local_tools import to_parquet

T, S19, AG = '2019-20', 'gsec19', 'agsec1'

if __name__ == '__main__':
    screens = [
        screen(T, S19, '../Data/HH/gsec19.dta', 'hhid', ['s19q01', 's19q02']),
        screen(T, AG, '../Data/Agric/agsec1.dta', 'hhid',
               ['hh_crp1', 'hh_crp2', 'lvstck', 'hh_anm', 'hh_plty']),
    ]
    no_form = no_to_both(S19, 's19q01', 's19q02')
    questions = [
        *link_questions(T, S19, 's19q01', 's19q02'),
        *crop_gates(T, AG, 'hh_crp2', 'hh_crp1', **no_form, **routed_on(S19, 's19q01')),
        *animal_gates([(AG, 'lvstck'), (AG, 'hh_anm'), (AG, 'hh_plty')],
                      ['12_months', '6_months', '3_months'], **no_form,
                      **routed_on(S19, 's19q02')),
    ]
    to_parquet(build_wave(T, raw('../Data/HH/gsec1.dta'), 'hhid', screens, questions, __file__),
               'farm_participation.parquet')
