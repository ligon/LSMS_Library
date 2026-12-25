#!/usr/bin/env python
"""farm_participation, Nigeria GHS-Panel (GH #2211): every round, from one script.

``t`` is the ROUND, never the wave folder: a post-planting (PP) answer sits at
the PP quarter, a post-harvest (PH) answer at the PH quarter.

* PP: the AG items of the household cover, and (2010Q3 to 2015Q3) the two
  questions heading the agriculture form's plot roster, Section 11A.  In
  2018Q3 and 2023Q3 Section 11A repeats the cover's answers: one answer
  released twice, served from the cover, the copies compared here.
* PH: fishing in every round; in 2016Q1 the crop and land questions, which
  that round asked again (131 and 42 households changed the crop answer).

Three rules differ from the other countries':

* A household its cover records as not interviewed (refused, moved away, not
  found, ...) has no rows, whatever its cells say: the PP covers of 2010Q3,
  2012Q3, 2015Q3 and 2023Q3 and the PH covers of 2016Q1 and 2024Q1 hold AG
  answers, nearly all No, for such households, none of which has a roster.
* A household with no row in an agriculture file is ``not-asked`` only where a
  cover's routing item (AG3, "agricultural questionnaire required") says so.
* 2018Q3 and 2023Q3 ask about land the household owns OR USES and did not
  cultivate; the earlier rounds about land it OWNS.  Two activities.

Not served: the 2019Q1 and 2024Q1 crop and land items, whose answers never
change between the two visits, so we read them as carried over.  Wordings,
counts and evidence: _/CONTENTS.org, "farm_participation".  Mapping and
rulings: SkunkWorks/farm_participation.org (section 1.5).  The shared builder
is lsms_library/farm_participation.py.

One country script and no Makefile rule, like plot_labor: this country's
Makefile text is pinned by reviewed digests.
"""
import sys
from pathlib import Path

sys.path.append('../../_/')
import pandas as pd

# LSMS_COUNTRY_FALLBACK: owned-output-v1
from lsms_library.farm_participation import (Question, Source, assert_copies_equal, build,
                                             check_spine, load_spine, read_screen, route)
from lsms_library.local_tools import (country_script_output, format_id, get_dataframe,
                                      to_parquet)
from nigeria import PH_QUARTER, PP_QUARTER

ROSTER, AG_FORM = 'plot-roster', 'agriculture-module'
OWN, OWN_OR_USE = 'land_not_cultivated', 'land_not_cultivated_own_or_use'
# Response-status codes of an interview, whole or partial, by its variable.
# saq22a, sq1, saq1: 1 completed, 2 partially completed, then 3 to 7 not at
# home, refused, not located, moved away, other.  interview_result: 1
# complete, 2 and 3 partially complete, then 4 to 8.
INTERVIEWED = {'saq22a': [1, 2], 'sq1': [1, 2], 'saq1': [1, 2], 'interview_result': [1, 2, 3]}


class Round:
    """One round: its cover, the households interviewed, its screens."""

    def __init__(self, t, cover, path, result):
        self.t, self.cover, self.screens = t, cover, {}
        raw = self._raw(path)
        ids = raw['hhid'].map(format_id)
        done = raw[result].isin(INTERVIEWED[result])
        self.spine, self.excluded = ids[done], set(ids[~done])
        self._cover = (path, raw)

    @staticmethod
    def _raw(path):
        return get_dataframe(path, convert_categoricals=False, missing_codes=False)

    def screen(self, name, path, columns, *, copy=False):
        """Read ``path``, less the households not interviewed."""
        raw = self._cover[1] if path == self._cover[0] else self._raw(path)
        raw = raw[~raw['hhid'].map(format_id).isin(self.excluded)]
        out = read_screen(name, path, frame=raw, ids=raw['hhid'].map(format_id), columns=columns)
        if not copy:
            self.screens[name] = out
        return out

    def ask(self, activity, reference, var, *, name=None, instrument='cover', season=None,
            retrospective=False, absent=(), **routing):
        """A question of ``name`` (default the cover).  A household with no row is
        ``unobserved`` unless ``absent`` routes it past the form."""
        return Question(activity, reference, instrument,
                        (Source(name or self.cover, var, absent=absent, season=season, **routing),),
                        retrospective=retrospective)

    def rows(self, questions):
        df, counts = build(self.t, self.spine, self.screens, questions)
        check_spine(self.t, counts, len(self.excluded),
                    load_spine(Path(__file__).resolve().parents[1]))
        return df


def roster_questions(r, name, reference, season):
    """Section 11A Q1 and Q2, routed by the cover's AG3."""
    ag3 = (r.cover, 'ag3')
    routing = dict(skip=route((ag3, [2])), ask=route((ag3, [1])), absent=route((ag3, [2])))
    return [r.ask(activity, reference, var, name=name, instrument=ROSTER, season=season, **routing)
            for activity, var in (('crops', 's11aq1'), (OWN, 's11aq2'))]


def pp_2010():
    path = '../2010-11/Data/Post Planting Wave 1/Household/secta_plantingw1.dta'
    r = Round(PP_QUARTER['2010-11'], 'secta_plantingw1', path, 'saq22a')
    r.screen(r.cover, path, ['ag1', 'ag2', 'ag3'])
    r.screen('sect11a_plantingw1',
             '../2010-11/Data/Post Planting Wave 1/Agriculture/sect11a_plantingw1.dta',
             ['s11aq1', 's11aq2'])
    return r.rows([r.ask('crops', 'unstated', 'ag1'), r.ask(OWN, 'unstated', 'ag2'),
                   *roster_questions(r, 'sect11a_plantingw1', 'since_year_start', '2010')])


def ph_2010():
    r = Round(PH_QUARTER['2010-11'], 'secta_harvestw1',
              '../2010-11/Data/Post Harvest Wave 1/Household/secta_harvestw1.dta', 'sq1')
    r.screen('secta9a1_harvestw1',
             '../2010-11/Data/Post Harvest Wave 1/Agriculture/secta9a1_harvestw1.dta',
             ['sa9a1q1'])
    return r.rows([r.ask('fishing', 'since_last_interview', 'sa9a1q1',
                         name='secta9a1_harvestw1', instrument=AG_FORM)])


def pp_2012():
    path = '../2012-13/Data/Post Planting Wave 2/Household/secta_plantingw2.dta'
    r = Round(PP_QUARTER['2012-13'], 'secta_plantingw2', path, 'saq22a')
    r.screen(r.cover, path, ['ag1', 'ag2', 'ag3'])
    r.screen('sect11a_plantingw2',
             '../2012-13/Data/Post Planting Wave 2/Agriculture/sect11a_plantingw2.dta',
             ['s11aq1', 's11aq2'])
    return r.rows([r.ask('agriculture', 'unstated', 'ag1'), r.ask(OWN, 'unstated', 'ag2'),
                   *roster_questions(r, 'sect11a_plantingw2', 'since_year_start', '2012')])


def ph_2012():
    r = Round(PH_QUARTER['2012-13'], 'secta_harvestw2',
              '../2012-13/Data/Post Harvest Wave 2/Household/secta_harvestw2.dta', 'saq1')
    r.screen('secta9a1_harvestw2',
             '../2012-13/Data/Post Harvest Wave 2/Agriculture/secta9a1_harvestw2.dta', ['sa9aq1'])
    return r.rows([r.ask('fishing', 'since_last_interview', 'sa9aq1',
                         name='secta9a1_harvestw2', instrument=AG_FORM)])


def pp_2015():
    path = '../2015-16/Data/secta_plantingw3.dta'
    r = Round(PP_QUARTER['2015-16'], 'secta_plantingw3', path, 'saq22a')
    r.screen(r.cover, path, ['ag1', 'ag2', 'ag3'])
    r.screen('sect11a_plantingw3', '../2015-16/Data/sect11a_plantingw3.dta', ['s11aq1', 's11aq2'])
    return r.rows([r.ask('agriculture', 'unstated', 'ag1'), r.ask(OWN, 'unstated', 'ag2'),
                   *roster_questions(r, 'sect11a_plantingw3', 'current_season', None)])


def ph_2015():
    """The two copies of the cover's AG items disagree on a few households, and
    nothing says which is right: each is a source, so those are ``conflict``."""
    path, copy = '../2015-16/Data/secta_harvestw3.dta', 'sectaa_harvestw3'
    r = Round(PH_QUARTER['2015-16'], 'secta_harvestw3', path, 'saq22a')
    r.screen(r.cover, path, ['ag1', 'ag2', 'ag3'])
    r.screen(copy, '../2015-16/Data/sectaa_harvestw3.dta', ['ag1', 'ag2'])
    r.screen('secta9a1_harvestw3', '../2015-16/Data/secta9a1_harvestw3.dta', ['sa9aq1'])
    ag3 = (r.cover, 'ag3')
    return r.rows([
        *(Question(activity, 'unstated', 'cover',
                   tuple(Source(name, var, absent=()) for name in (r.cover, copy)))
          for activity, var in (('agriculture', 'ag1'), (OWN, 'ag2'))),
        r.ask('fishing', '12_months', 'sa9aq1', name='secta9a1_harvestw3', instrument=AG_FORM,
              absent=route((ag3, [2])))])


def same_answers(r, copy, pairs):
    """The cover's items against the agriculture form's copy of them.  Either may
    leave blank a cell the other fills; neither may contradict the other."""
    cover = r.screens[r.cover]
    assert_copies_equal(cover, copy, pairs, blank_ok=True)


def pp_2018():
    path = '../2018-19/Data/secta_plantingw4.dta'
    r = Round(PP_QUARTER['2018-19'], 'secta_plantingw4', path, 'interview_result')
    r.screen(r.cover, path, ['ag1a', 'ag2a', 'ag4', 'ag5'])
    same_answers(r, r.screen('sect11a_plantingw4', '../2018-19/Data/sect11a_plantingw4.dta',
                             ['ag1', 'ag2', 'ag3', 'ag4'], copy=True),
                 [('ag1a', 'ag1'), ('ag2a', 'ag2'), ('ag4', 'ag3'), ('ag5', 'ag4')])
    return r.rows([r.ask('crops', 'current_season', 'ag1a', season='2018/19'),
                   r.ask(OWN_OR_USE, 'current_season', 'ag2a', season='2018/19'),
                   r.ask('livestock', '12_months', 'ag4'),
                   r.ask('livestock_not_kept', 'current', 'ag5')])


def ph_2018():
    path = '../2018-19/Data/secta_harvestw4.dta'
    r = Round(PH_QUARTER['2018-19'], 'secta_harvestw4', path, 'interview_result')
    r.screen(r.cover, path, ['ag4'])
    same_answers(r, r.screen('sectaa_harvestw4', '../2018-19/Data/sectaa_harvestw4.dta',
                             ['ag4'], copy=True), [('ag4', 'ag4')])
    return r.rows([r.ask('fishing', '12_months', 'ag4')])


def pp_2023():
    path = '../2023-24/Data/Post Planting Wave 5/Household/secta_plantingw5.dta'
    r = Round(PP_QUARTER['2023-24'], 'secta_plantingw5', path, 'interview_result')
    boxes = {f'ag1b__{k}': season for k, season in
             enumerate(('2022/23', '2021/22', '2020/21', '2019/20', '2018/19'), start=1)}
    items = ['ag1', 'ag2', 'ag3', 'ag4', 'ag1a']
    r.screen(r.cover, path, [*items, *boxes])
    same_answers(r, r.screen('sect11a_plantingw5',
                             '../2023-24/Data/Post Planting Wave 5/Agriculture/sect11a_plantingw5.dta',
                             items, copy=True), [(v, v) for v in items])
    recalled = dict(skip=route(('ag1a', [2])), ask=route(('ag1a', [1])), retrospective=True)
    return r.rows([r.ask('crops', 'current_season', 'ag1', season='2023/24'),
                   r.ask(OWN_OR_USE, 'current_season', 'ag2', season='2023/24'),
                   r.ask('livestock', '12_months', 'ag3'),
                   r.ask('livestock_not_kept', 'current', 'ag4'),
                   r.ask('crops', 'past_5_seasons', 'ag1a', retrospective=True),
                   *(r.ask('crops', f'retro_{var[-1]}', var, season=season, **recalled)
                     for var, season in boxes.items())])


def ph_2023():
    path = '../2023-24/Data/Post Harvest Wave 5/Household/secta_harvestw5.dta'
    r = Round(PH_QUARTER['2023-24'], 'secta_harvestw5', path, 'interview_result')
    r.screen(r.cover, path, ['ag5'])
    same_answers(r, r.screen('sectaa_harvestw5',
                             '../2023-24/Data/Post Harvest Wave 5/Agriculture/sectaa_harvestw5.dta',
                             ['ag5'], copy=True), [('ag5', 'ag5')])
    return r.rows([r.ask('fishing', '12_months', 'ag5')])


ROUNDS = (pp_2010, ph_2010, pp_2012, ph_2012, pp_2015, ph_2015, pp_2018, ph_2018, pp_2023, ph_2023)

if __name__ == '__main__':
    df = pd.concat([build_round() for build_round in ROUNDS]).sort_index()
    if not df.index.is_unique:
        raise ValueError('farm_participation: non-unique index')
    to_parquet(df, country_script_output('../var/farm_participation.parquet', sys.argv))
