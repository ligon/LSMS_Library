"""farm_participation, Uganda 2018-19 (GH #2211).

AGSEC1 holds every household, so a gate's blank is read from the link section:
after a No to its crop (livestock) question every crop (animal) gate is blank.
hh_crp2, "HH grew crops in second season", is 4A Q1 ("in JULY TO DEC of 2017",
visit 1) and hh_crp1, "in first season", 4B Q1 (2018, visit 2).

After a Yes, a blank gate is ``no-answer`` only where the release holds a
record of its visit, and ``unobserved`` otherwise.  The form's response code for
each visit is not released.  A record is a row in a section the form prints for
that visit alone (3A, 4A, 5A; 3B, 4B, 5B) or an answer to that visit's crop
gate.  The form ties the animal gates to neither visit: they are served at visit
1, and a record is one of that visit or an answer to any of the three.  Counts
and evidence: CONTENTS.org.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, build_wave, crop_gates, if_visited, link_questions, raw, routed_on, screen,
    visit_record)
from lsms_library.local_tools import to_parquet

T, S19, AG = '2018-19', 'GSEC19', 'AGSEC1'
VISIT_1 = [('../Data/AGSEC3A.dta', 'hhid'), ('../Data/AGSEC4A.dta', 'hhid'),
           ('../Data/AGSEC5A.dta', 'hhid')]
VISIT_2 = [('../Data/AGSEC3B.dta', 'hhid'), ('../Data/AGSEC4B.dta', 'hhid'),
           ('../Data/AGSEC5B.dta', 'hhid')]
ANIMALS = ['lvstck', 'hh_anm', 'hh_plty']

if __name__ == '__main__':
    form = raw('../Data/AGSEC1.dta')
    form = form.assign(visit_1=visit_record(T, form, 'hhid', VISIT_1, 'hh_crp2'),
                       visit_2=visit_record(T, form, 'hhid', VISIT_2, 'hh_crp1'))
    form['animals_asked'] = (form['visit_1'].eq(1)
                             | form[ANIMALS].notna().any(axis=1)).astype(int)
    screens = [
        screen(T, S19, '../Data/GSEC19.dta', 'hhid', ['s19q01', 's19q02']),
        screen(T, AG, '../Data/AGSEC1.dta', 'hhid',
               ['hh_crp1', 'hh_crp2', *ANIMALS, 'visit_1', 'visit_2', 'animals_asked'],
               frame=form),
    ]
    questions = [
        *link_questions(T, S19, 's19q01', 's19q02'),
        *crop_gates(T, AG, 'hh_crp2', 'hh_crp1', absent=(),
                    visited={1: ('visit_1', [1]), 2: ('visit_2', [1])},
                    **routed_on(S19, 's19q01')),
        *animal_gates([(AG, gate) for gate in ANIMALS],
                      ['12_months', '6_months', '3_months'], absent=(),
                      **if_visited(routed_on(S19, 's19q02'), ('animals_asked', [1]))),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'hhid', screens, questions, __file__),
               'farm_participation.parquet')
