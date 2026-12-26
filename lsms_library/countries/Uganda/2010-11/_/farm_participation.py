"""farm_participation, Uganda 2010-11 (GH #2211).

Section 19 prints Q1 (crops) and Q2 (livestock or poultry) and releases one
variable, ``AGhh``, "HH Engaged in Crop Farming or Raising Livestock": the
union, served as ``agriculture``.  Its 508 "Non-agriculture hh" are exactly the
households with no agriculture form.

``a1bq7s``, the agriculture form's "Response Code: Visit 2", is 3 ("Not done")
on 88 households.  Their 4B gate, a visit-2 question, holds 34 No, 5 Yes and 49
blanks; 3 of the 88 have a second-season plot, against 1,850 of the 1,993
visited.  No visit 2 took place, so the gate is blanked here and served
``unobserved`` (ruling F1 on PR #2267, as in Malawi).  An answer under a blank
visit status is served; a blank one there is ``unobserved`` too.

A blank 4A gate or animal gate is ``no-answer`` only with a record of visit 1: ``a1bq6``
"Completed" or "Partially done", a row in 3A, 4A or 5A, an answer to 4A Q1, or for
an animal gate to another one.  28 households have none, 103 rows (maintainer,
2026-12-24).  The household cover gives a result and a date and names no visit.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    ANIMALS_ASKED, VISITS, animal_gates, animals_record, build_wave, crop_gates, if_visited,
    raw, screen, visit_record, yes_no)
from lsms_library.farm_participation import Question, Source, route
from lsms_library.local_tools import to_parquet

T, S19, AG = '2010-11', 'GSEC19', 'AGSEC1'
VISIT_2, NOT_DONE = 'a1bq7s', 3
TOOK_PLACE = [1, 2]                  # Completed, Partially done
SECTIONS_1 = ['../Data/AGSEC3A.dta', '../Data/AGSEC4A.dta', '../Data/AGSEC5A.dta']
ANIMALS = ['a6aq1', 'a6bq1', 'a6cq1']

if __name__ == '__main__':
    form = raw('../Data/AGSEC1.dta')
    form['a4bq1'] = form['a4bq1'].where(form[VISIT_2].ne(NOT_DONE))
    form['visit_1'] = visit_record(T, form, 'HHID', SECTIONS_1, 'a4aq1',
                                   named=form['a1bq6'].isin(TOOK_PLACE))
    form['animals_asked'] = animals_record(form, ANIMALS)
    screens = [
        yes_no(screen(T, S19, '../Data/GSEC19.dta', 'HHID', ['AGhh']), 'AGhh',
               {'1': ('Agriculture hh', 'Yes'), '0': ('Non-agriculture hh', 'No')}),
        screen(T, AG, '../Data/AGSEC1.dta', 'HHID',
               ['a4aq1', 'a4bq1', *ANIMALS, VISIT_2, 'visit_1', 'animals_asked'], frame=form),
    ]
    routing = dict(absent=route(((S19, 'AGhh'), [0])))
    questions = [
        Question('agriculture', 'unstated', 'cover', (Source(S19, 'AGhh', absent=()),)),
        *crop_gates(T, AG, 'a4aq1', 'a4bq1',
                    visited={1: VISITS[1], 2: (VISIT_2, TOOK_PLACE)}, **routing),
        *animal_gates([(AG, gate) for gate in ANIMALS], ['12_months', '6_months', '3_months'],
                      **if_visited(routing, ANIMALS_ASKED)),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
