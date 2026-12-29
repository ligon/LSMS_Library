"""farm_participation, Uganda 2019-20 (GH #2211).

As 2018-19, except that agsec1 holds only the households with an agriculture
form.  hh_crp2 asks about the second season of 2018 (4A Q1, visit 1) and
hh_crp1 about January to June 2019 (4B Q1, visit 2).  As there, a blank gate after
a Yes is ``no-answer`` only with a record of its visit.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    ANIMALS_ASKED, RECORDS, VISITS, animal_gates, build_wave, crop_gates, if_visited,
    link_questions, no_to_both, raw, routed_on, screen, with_visits)
from lsms_library.local_tools import to_parquet

T, S19, AG = '2019-20', 'gsec19', 'agsec1'
VISIT_1 = ['../Data/Agric/agsec3a.dta', '../Data/Agric/agsec4a.dta', '../Data/Agric/agsec5a.dta']
VISIT_2 = ['../Data/Agric/agsec3b.dta', '../Data/Agric/agsec4b.dta', '../Data/Agric/agsec5b.dta']
CROPS, ANIMALS = ['hh_crp2', 'hh_crp1'], ['lvstck', 'hh_anm', 'hh_plty']

if __name__ == '__main__':
    form = with_visits(T, raw('../Data/Agric/agsec1.dta'), 'hhid', VISIT_1, VISIT_2,
                       CROPS, ANIMALS)
    screens = [
        screen(T, S19, '../Data/HH/gsec19.dta', 'hhid', ['s19q01', 's19q02']),
        screen(T, AG, '../Data/Agric/agsec1.dta', 'hhid', [*CROPS, *ANIMALS, *RECORDS],
               frame=form),
    ]
    no_form = no_to_both(S19, 's19q01', 's19q02')
    questions = [
        *link_questions(T, S19, 's19q01', 's19q02'),
        *crop_gates(T, AG, *CROPS, visited=VISITS, **no_form, **routed_on(S19, 's19q01')),
        *animal_gates([(AG, gate) for gate in ANIMALS],
                      ['12_months', '6_months', '3_months'], **no_form,
                      **if_visited(routed_on(S19, 's19q02'), ANIMALS_ASKED)),
    ]
    to_parquet(build_wave(T, raw('../Data/HH/gsec1.dta'), 'hhid', screens, questions, __file__),
               'farm_participation.parquet')
