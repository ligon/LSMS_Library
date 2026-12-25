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
was skipped: it is ``unobserved``.  After a Yes, a blank gate is ``no-answer``
only with a row in Sections 3 to 5 of its visit or an answer, as in 2018-19.  But here such a
row is no record of a visit: the six files list the same 5,792 parcels, answered or
not, and 88 blanks are ``no-answer`` on parcel-number rows alone (open).  An animal gate left blank after a
No to livestock is ``no-answer`` without that test (it was not in the question put
to the maintainer): every such household said Yes to a link question, and either Yes leads to the animal
sections by the 2005-06 and 2010-11 instructions and by the 2010-11 and 2011-12
manuals' text, which names this round's 2009 seasons.  Against this, the 2011-12
household form names the same seasons and gives only the crop questionnaire after
a Yes to crops alone.  That leaves 10 blanks after a No to livestock open (3, 3
and 4 by gate); they are kept ``no-answer`` (CONTENTS.org).  Three of them,
household 1021001107, have no record of a visit.
"""
from lsms_library.countries.Uganda._.uganda_participation import (
    ANIMALS_ASKED, RECORDS, VISITS, animal_gates, asked_after, build_wave, crop_gates,
    if_visited, link_questions, no_to_both, raw, screen, with_visits)
from lsms_library.local_tools import to_parquet

T, COVER, AG = '2009-10', 'GSEC1', 'AGSEC1'
VISIT_1 = ['../Data/AGSEC3A.dta', '../Data/AGSEC4A.dta', '../Data/AGSEC5A.dta']
VISIT_2 = ['../Data/AGSEC3B.dta', '../Data/AGSEC4B.dta', '../Data/AGSEC5B.dta']
CROPS, ANIMALS = ['a4aq1', 'a4bq1'], ['a6aq1', 'a6bq1', 'a6cq1']

if __name__ == '__main__':
    cover = raw('../Data/GSEC1.dta')
    form = with_visits(T, raw('../Data/AGSEC1.dta'), 'HHID', VISIT_1, VISIT_2,
                       CROPS, ANIMALS)
    # the test is for a household that said Yes to livestock
    no_livestock = form['HHID'].isin(cover.loc[cover['h19q2'].eq(2), 'HHID'])
    form['animals_asked'] = form['animals_asked'].mask(no_livestock, 1)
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
