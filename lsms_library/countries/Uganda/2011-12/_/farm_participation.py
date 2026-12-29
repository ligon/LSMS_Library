"""farm_participation, Uganda 2011-12 (GH #2211).

Section 19 is printed and not released, nor are the crop gates; only the three
animal gates are.  So a household with no agriculture form is ``unobserved``:
nothing released says why it has none.  The form asks about small animals over
the last 12 months; the file label says 6 and is not followed.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    animal_gates, build_wave, raw, screen)
from lsms_library.local_tools import to_parquet

T, AG = '2011-12', 'AGSEC1'

if __name__ == '__main__':
    screens = [screen(T, AG, '../Data/AGSEC1.dta', 'HHID', ['a6aq1', 'a6bq1', 'a6cq1'])]
    questions = animal_gates([(AG, 'a6aq1'), (AG, 'a6bq1'), (AG, 'a6cq1')],
                             ['12_months', '12_months', '3_months'], absent=())
    to_parquet(build_wave(T, raw('../Data/GSEC1.dta'), 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
