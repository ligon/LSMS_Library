"""farm_participation, Uganda 2015-16 (GH #2211).

No 2015-16 agriculture form is held and AGSEC1's labels state no period, so
the animal gates are ``unstated``.  Its hh_crp1 and hh_crp2 are not served: no
held form or label says what they ask.  731 or 732 of the 734 households that
said No to livestock and are on the form answer each animal gate, so that No
does not show that a blank one was skipped: it is ``unobserved``.

The 4 blanks after a Yes are ``no-answer``.  3 are household H1710201: every animal gate,
the form's visit status and Sections 3 to 5 of visit 1 are blank, but its cover has "Response
code - 1st visit" (``h1bq6a``) "Completed all of interview", so by 2009-10's rule they stay.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, asked_after, build_wave, link_questions, no_to_both, raw, screen)
from lsms_library.local_tools import to_parquet

T, S19, AG = '2015-16', 'gsec19', 'AGSEC1'

if __name__ == '__main__':
    screens = [
        screen(T, S19, '../Data/gsec19.dta', 'hhid', ['h19q1', 'h19q2']),
        screen(T, AG, '../Data/AGSEC1.dta', 'HHID', ['lvstck', 'hh_anm', 'hh_plty']),
    ]
    questions = [
        *link_questions(T, S19, 'h19q1', 'h19q2'),
        *animal_gates([(AG, 'lvstck'), (AG, 'hh_anm'), (AG, 'hh_plty')], ['unstated'] * 3,
                      **no_to_both(S19, 'h19q1', 'h19q2'), **asked_after(S19, 'h19q2')),
    ]
    to_parquet(build_wave(T, raw('../Data/gsec1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
