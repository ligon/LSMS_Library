"""farm_participation, Uganda 2005-06 (GH #2211).

Section 18 of the household form links it to the agriculture form.  The manual:
Q1 is "the second cropping season of 2004 and the first season of 2005"; Q2 is
"raised livestock, poultry, or fishery at any point in time during the last 12
months", so its Yes may be fishing alone (``livestock_or_fishing``).  A No to
both and the agriculture form is not administered; a Yes to Q1 and it is
administered whole, so a blank animal gate is then ``no-answer`` whatever Q2
says.  (No blank gate follows a Yes to Q2 alone; one follows a No to both and is
``unobserved``.)  Section 17A Q1a asks about
crops again, over the last 12 months.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, asked_after, build_wave, link_questions, no_to_both, raw, screen)
from lsms_library.farm_participation import Question, Source
from lsms_library.local_tools import to_parquet

T, S18, S17 = '2005-06', 'GSEC18', 'GSEC17A'
CATTLE, SMALL, POULTRY = 'AGSEC10AA', 'AGSEC10BB', 'AGSEC10CC'

if __name__ == '__main__':
    screens = [
        screen(T, S18, '../Data/GSEC18.dta', 'HHID', ['h18q1', 'h18q2']),
        screen(T, S17, '../Data/GSEC17A.dta', 'HHID', ['h17q1a']),
        screen(T, CATTLE, '../Data/AGSEC10AA.dta', 'HHID', ['a10aq1']),
        screen(T, SMALL, '../Data/AGSEC10BB.dta', 'HHID', ['a10bq1']),
        screen(T, POULTRY, '../Data/AGSEC10CC.dta', 'HHID', ['a10cq1']),
    ]
    questions = [
        *link_questions(T, S18, 'h18q1', 'h18q2', animal_activity='livestock_or_fishing'),
        Question('crops', '12_months', 'cover', (Source(S17, 'h17q1a', absent=()),)),
        *animal_gates([(CATTLE, 'a10aq1'), (SMALL, 'a10bq1'), (POULTRY, 'a10cq1')],
                      ['12_months', '6_months', '3_months'], **no_to_both(S18, 'h18q1', 'h18q2'),
                      **asked_after(S18, 'h18q1')),
    ]
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
