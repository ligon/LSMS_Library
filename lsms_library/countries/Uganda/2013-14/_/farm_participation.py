"""farm_participation, Uganda 2013-14 (GH #2211).

Of the agriculture form's gates only cattle and pack animals (6A Q1) is
released, once per household, in AGSEC6A_1.  652 households that said No to
the link section's livestock question answer it (13 say Yes), so that No does
not show that a blank gate was skipped: the 2 blank ones are ``unobserved``.

After a Yes, a blank gate is ``no-answer`` only with a record of visit 1:
``AGSEC1.a1bq6`` "Completed" or "Partially Done", or a row in 3A, 4A or 5A.  Of the 2,
one has such rows; the other says "Not Done" and is ``unobserved`` (maintainer, 2026-12-24).
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    VISITS, animal_gates, asked_after, build_wave, if_visited, link_questions, no_to_both,
    raw, screen, visit_record)
from lsms_library.local_tools import to_parquet

T, S19, CATTLE, AG = '2013-14', 'GSEC19', 'AGSEC6A_1', 'AGSEC1'
SECTIONS_1 = ['../Data/AGSEC3A.dta', '../Data/AGSEC4A.dta', '../Data/AGSEC5A.dta']

if __name__ == '__main__':
    form = raw('../Data/AGSEC1.dta')
    form['visit_1'] = visit_record(T, form, 'HHID', SECTIONS_1, named=form['a1bq6'].isin([1, 2]))
    visit_1, codes = VISITS[1]
    screens = [
        screen(T, S19, '../Data/GSEC19.dta', 'HHID', ['h19q1', 'h19q2']),
        screen(T, CATTLE, '../Data/AGSEC6A_1.dta', 'HHID', ['a6aq1']),
        screen(T, AG, '../Data/AGSEC1.dta', 'HHID', [visit_1], frame=form),
    ]
    questions = [
        *link_questions(T, S19, 'h19q1', 'h19q2'),
        *animal_gates([(CATTLE, 'a6aq1')], ['12_months'], **no_to_both(S19, 'h19q1', 'h19q2'),
                      **if_visited(asked_after(S19, 'h19q2'), ((AG, visit_1), codes))),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
