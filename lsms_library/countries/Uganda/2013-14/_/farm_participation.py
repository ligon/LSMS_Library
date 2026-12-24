"""farm_participation, Uganda 2013-14 (GH #2211).

Of the agriculture form's gates only cattle and pack animals (6A Q1) is
released, once per household, in AGSEC6A_1.  652 households that said No to
the link section's livestock question answer it (13 say Yes), so that No does
not show that a blank gate was skipped: the 2 blank ones are ``unobserved``.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, asked_after, build_wave, link_questions, no_to_both, raw, screen)
from lsms_library.local_tools import to_parquet

T, S19, CATTLE = '2013-14', 'GSEC19', 'AGSEC6A_1'

if __name__ == '__main__':
    screens = [
        screen(T, S19, '../Data/GSEC19.dta', 'HHID', ['h19q1', 'h19q2']),
        screen(T, CATTLE, '../Data/AGSEC6A_1.dta', 'HHID', ['a6aq1']),
    ]
    questions = [
        *link_questions(T, S19, 'h19q1', 'h19q2'),
        *animal_gates([(CATTLE, 'a6aq1')], ['12_months'], **no_to_both(S19, 'h19q1', 'h19q2'),
                      **asked_after(S19, 'h19q2')),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
