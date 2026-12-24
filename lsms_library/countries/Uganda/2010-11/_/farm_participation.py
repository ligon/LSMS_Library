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
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, build_wave, crop_gates, raw, screen, yes_no)
from lsms_library.farm_participation import Question, Source, route
from lsms_library.local_tools import to_parquet

T, S19, AG = '2010-11', 'GSEC19', 'AGSEC1'
VISIT_2, NOT_DONE = 'a1bq7s', 3

if __name__ == '__main__':
    form = raw('../Data/AGSEC1.dta')
    form['a4bq1'] = form['a4bq1'].where(form[VISIT_2].ne(NOT_DONE))
    screens = [
        yes_no(screen(T, S19, '../Data/GSEC19.dta', 'HHID', ['AGhh']), 'AGhh',
               {'1': ('Agriculture hh', 'Yes'), '0': ('Non-agriculture hh', 'No')}),
        screen(T, AG, '../Data/AGSEC1.dta', 'HHID',
               ['a4aq1', 'a4bq1', 'a6aq1', 'a6bq1', 'a6cq1', VISIT_2], frame=form),
    ]
    routing = dict(absent=route(((S19, 'AGhh'), [0])))
    questions = [
        Question('agriculture', 'unstated', 'cover', (Source(S19, 'AGhh', absent=()),)),
        *crop_gates(T, AG, 'a4aq1', 'a4bq1', second_visited=(VISIT_2, [1, 2]), **routing),
        *animal_gates([(AG, 'a6aq1'), (AG, 'a6bq1'), (AG, 'a6cq1')],
                      ['12_months', '6_months', '3_months'], **routing),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
