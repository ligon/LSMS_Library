"""farm_participation, Uganda 2018-19 (GH #2211).

AGSEC1 holds every household, so a gate's blank is read from the link section:
after a No to its crop (livestock) question every crop (animal) gate is blank.
hh_crp2, "HH grew crops in second season", is 4A Q1 ("in JULY TO DEC of 2017",
visit 1) and hh_crp1, "in first season", 4B Q1 (2018, visit 2).
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, build_wave, crop_gates, link_questions, raw, routed_on, screen)
from lsms_library.local_tools import to_parquet

T, S19, AG = '2018-19', 'GSEC19', 'AGSEC1'

if __name__ == '__main__':
    screens = [
        screen(T, S19, '../Data/GSEC19.dta', 'hhid', ['s19q01', 's19q02']),
        screen(T, AG, '../Data/AGSEC1.dta', 'hhid',
               ['hh_crp1', 'hh_crp2', 'lvstck', 'hh_anm', 'hh_plty']),
    ]
    questions = [
        *link_questions(T, S19, 's19q01', 's19q02'),
        *crop_gates(T, AG, 'hh_crp2', 'hh_crp1', absent=(), **routed_on(S19, 's19q01')),
        *animal_gates([(AG, 'lvstck'), (AG, 'hh_anm'), (AG, 'hh_plty')],
                      ['12_months', '6_months', '3_months'], absent=(),
                      **routed_on(S19, 's19q02')),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'hhid', screens, questions, __file__),
               'farm_participation.parquet')
