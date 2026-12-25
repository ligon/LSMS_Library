"""farm_participation, Uganda 2009-10 (GH #2211).

No 2009-10 household or agriculture form is held, so a period is served only
where a file label or a verified crop visit states it.  The link questions sit
in GSEC1 and their labels state none.  Q2's label is cut off at "raised
livestock, poultry, ": the next word is not released, and 2005-06's question
goes on "or fishery", so it is ``livestock_or_fishing`` (CONTENTS.org gives the
evidence on each side).  The crop gates are the two crop visits, whose seasons
are ruling U6's.

Of the 86 households on the agriculture form that said No to crops, 48 answer
the first crop gate and 28 the second, so that No does not show that a blank one
was skipped: it is ``unobserved``.

**The rule for any other blank gate** (2026-12-24, PR #2478).  It is ``no-answer`` if the
agriculture form has an answer from the gate's visit, or the cover names that visit;
otherwise it is ``unobserved``.

* The visit: 4A is visit 1, 4B is visit 2, the animal gates are served at visit 1.
* An answer from the visit: its crop gate, or a row in that visit's files of Sections 3 to 5
  with anything beyond a parcel number; for an animal gate also another animal gate.
  A row alone is no record of a visit in this round: the six files list the same 5,792
  parcels, answered or not.  88 blanks have only such rows: the cover names the visit
  of 25, and 63 are ``unobserved``.
* The cover: ``GSEC1.visit``, the visit at which the household form was completed.  Its
  value 3, one visit in October to December 2010, names neither.

After a No to livestock an animal gate follows the same rule: 3, 3 and 4 blanks, all
``no-answer``.  Whether those households were to be asked is not settled (CONTENTS.org).
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    ANIMALS_ASKED, RECORDS, VISITS, animal_gates, asked_after, build_wave, crop_gates,
    if_visited, link_questions, no_to_both, raw, screen, with_visits)
from lsms_library.local_tools import to_parquet

T, COVER, AG = '2009-10', 'GSEC1', 'AGSEC1'
# each file with its parcel column
VISIT_1 = {'../Data/AGSEC3A.dta': 'a3aq1', '../Data/AGSEC4A.dta': 'a4aq2',
           '../Data/AGSEC5A.dta': 'a5aq1'}
VISIT_2 = {'../Data/AGSEC3B.dta': 'a3bq1', '../Data/AGSEC4B.dta': 'a4bq2',
           '../Data/AGSEC5B.dta': 'a5bq1'}
CROPS, ANIMALS = ['a4aq1', 'a4bq1'], ['a6aq1', 'a6bq1', 'a6cq1']

if __name__ == '__main__':
    cover = raw('../Data/GSEC1.dta')
    form = raw('../Data/AGSEC1.dta')
    form = with_visits(T, form, 'HHID', VISIT_1, VISIT_2, CROPS, ANIMALS,
                       cover_visit=form['HHID'].map(cover.set_index('HHID')['visit']))
    screens = [
        screen(T, COVER, '../Data/GSEC1.dta', 'HHID', ['h19q1', 'h19q2'], frame=cover),
        screen(T, AG, '../Data/AGSEC1.dta', 'HHID', [*CROPS, *ANIMALS, *RECORDS], frame=form),
    ]
    routing = no_to_both(COVER, 'h19q1', 'h19q2')
    questions = [
        *link_questions(T, COVER, 'h19q1', 'h19q2', reference='unstated',
                        animal_activity='livestock_or_fishing', animal_reference='unstated'),
        *crop_gates(T, AG, *CROPS, visited=VISITS, **routing, **asked_after(COVER, 'h19q1')),
        *animal_gates([(AG, gate) for gate in ANIMALS], ['unstated'] * 3,
                      **if_visited(routing, ANIMALS_ASKED)),
    ]
    to_parquet(build_wave(T, cover, 'HHID', screens, questions, __file__),
               'farm_participation.parquet')
