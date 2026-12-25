"""farm_participation, Uganda (GH #2211): what the wave scripts share.

Three kinds of question:

* the household form's link section (Section 18 in 2005-06, 19 after): Q1
  crops over two seasons, Q2 livestock over 12 months;
* the crop gates of the agriculture form (4A Q1 at the first visit, 4B Q1 at
  the second), each about one season;
* the gates of its three animal sections (6A-6C; 10A-10C in 2005-06): cattle
  and pack animals, small animals, poultry.

Mapping and rulings: SkunkWorks/farm_participation.org (section 1.1);
wordings, counts and what is not served: CONTENTS.org, "farm_participation".
The shared builder is lsms_library/farm_participation.py.
"""
from dataclasses import replace
from pathlib import Path

from lsms_library.countries.Uganda._.uganda import _format_agsec_hhid, crop_visit_reference
from lsms_library.farm_participation import (Question, Source, build, check_spine,
                                             load_spine, read_screen, route)
from lsms_library.local_tools import get_dataframe

ANIMAL_GATES = ('cattle_and_pack_animals', 'small_animals', 'poultry')
AG_FORM = 'agriculture-module'


def raw(path):
    """A source file as stored: no value labels applied, no code decoded."""
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def screen(t, name, path, id_column, columns, frame=None):
    """``path`` as a screen, its households under the ``i`` the wave serves."""
    frame = raw(path) if frame is None else frame
    return read_screen(name, path, frame=frame, columns=list(columns),
                       ids=_format_agsec_hhid(frame[id_column], t))


def season(t, visit):
    """``(reference, Season)`` of crop visit ``'A'`` or ``'B'``: e.g. ``('season_2', '2017 S2')``."""
    year, number = crop_visit_reference(t, visit)
    return f'season_{number}', f'{year} S{number}'


def season_pair(t):
    """The two seasons the link section's crop question spans: ``2017 S2+2018 S1``."""
    (y1, s1), (y2, s2) = crop_visit_reference(t, 'A'), crop_visit_reference(t, 'B')
    return f'{y1} S{s1}+S{s2}' if y1 == y2 else f'{y1} S{s1}+{y2} S{s2}'


def link_questions(t, name, crops, animals, *, reference='season_pair',
                   animal_activity='livestock', animal_reference='12_months'):
    """Q1 and Q2 of the link section; a household without a row is ``unobserved``."""
    pair = season_pair(t) if reference == 'season_pair' else None
    return [
        Question('crops', reference, 'cover', (Source(name, crops, absent=(), season=pair),)),
        Question(animal_activity, animal_reference, 'cover', (Source(name, animals, absent=()),)),
    ]


def no_to_both(name, crops, animals):
    """A household with no row in the agriculture file is ``not-asked`` where it
    said No to both link questions (the form is then not administered) and
    ``unobserved`` where it did not."""
    return dict(absent=route(((name, crops), [2]), ((name, animals), [2])), absent_every=True)


def routed_on(name, variable):
    """A blank gate is ``not-asked`` after a No to this link question,
    ``no-answer`` after a Yes, ``unobserved`` where the link answer is itself
    blank.  Only for the waves whose release shows the skip was followed."""
    return dict(skip=route(((name, variable), [2])), **asked_after(name, variable))


def asked_after(name, variable):
    """A blank gate is ``no-answer`` after a Yes to this link question and
    ``unobserved`` otherwise.  For the waves where households answered the gate
    after a No: a printed skip that was not followed does not show that a blank
    one was not asked (ruling Q1 on Malawi 2016-17)."""
    return dict(ask=route(((name, variable), [1])))


def visit_record(t, form, id_column, files, gate=None, named=None):
    """1 where the release shows that an agriculture visit reached the household, else 0.

    ``files``: the sections the form prints for that visit alone; a row in one
    of them is a record of it.  So is an answer to
    ``gate``, the visit's own crop gate in ``form``.  Not so in 2009-10, whose
    files of both visits list every parcel of Section 2, answered or not: there
    ``files`` maps each path to its parcel column, and a row with nothing in it but
    the household and the parcel is no record.

    ``named``: for each row of ``form``, whether the release names this visit as one
    that took place: a "Completed" or "Partially done" status, or 2009-10's cover.
    """
    held = set()
    for path in files:
        rows = raw(path)
        if isinstance(files, dict):
            rest = rows.drop(columns=[id_column, files[path]])
            rows = rows[(rest.notna() & rest.ne('')).any(axis=1)]
        held |= set(_format_agsec_hhid(rows[id_column], t))
    shown = _format_agsec_hhid(form[id_column], t).isin(held)
    if gate is not None:
        shown |= form[gate].notna()
    if named is not None:
        shown |= named
    return shown.astype(int)


def animals_record(form, animals):
    """1 where ``form`` has a record of visit 1 (``visit_1``), at which the
    ``animals`` gates are served, or an answer to any of them; else 0."""
    return (form['visit_1'].eq(1) | form[list(animals)].notna().any(axis=1)).astype(int)


def with_visits(t, form, id_column, sections_1, sections_2, crops, animals, cover_visit=None):
    """``form`` (AGSEC1) with the record of each visit, for the waves that have
    crop gates and release no response code of a visit: 2009-10, 2018-19, 2019-20.

    ``visit_1`` / ``visit_2``: :func:`visit_record` on the files of Sections 3, 4
    and 5, which are split by visit (``sections_1``, ``sections_2``; written out in
    the wave script, because the cache follows literal paths only), and on that
    visit's gate in ``crops``.  ``animals_asked``: :func:`animals_record`.
    ``cover_visit``: for each row of ``form``, the visit its cover names (2009-10).
    """
    named = {v: None if cover_visit is None else cover_visit.eq(v) for v in (1, 2)}
    out = form.assign(
        visit_1=visit_record(t, form, id_column, sections_1, crops[0], named[1]),
        visit_2=visit_record(t, form, id_column, sections_2, crops[1], named[2]))
    return out.assign(animals_asked=animals_record(out, animals))


VISITS = {1: ('visit_1', [1]), 2: ('visit_2', [1])}
ANIMALS_ASKED = ('animals_asked', [1])
RECORDS = ['visit_1', 'visit_2', 'animals_asked']


def if_visited(routing, visited):
    """``routing``, with a blank ``no-answer`` only where ``visited``, the
    ``(variable, codes)`` of a visit's record, also holds; ``unobserved`` where not."""
    return {**routing, 'ask': routing.get('ask', ()) + route(visited)}


def crop_gates(t, name, first, second, visited=None, **routing):
    """4A Q1 (``first``, visit 1) and 4B Q1 (``second``, visit 2).

    ``visited``: ``{visit: (variable, codes)}``, the record of that visit; a
    blank gate of a household without one is ``unobserved``.
    """
    out = []
    for variable, visit, label in ((first, 'A', 1), (second, 'B', 2)):
        reference, when = season(t, visit)
        asked = if_visited(routing, visited[label]) if label in (visited or {}) else routing
        out.append(Question('crops', reference, AG_FORM,
                            (Source(name, variable, season=when, **asked),), visit=label))
    return out


def animal_gates(sources, references, **routing):
    """The animal sections' Q1.  ``sources``: ``(screen, variable)`` in the order
    of ``ANIMAL_GATES``; ``references``: the period each one's form or label states."""
    return [Question(activity, reference, AG_FORM, (Source(name, variable, **routing),))
            for activity, (name, variable), reference in zip(ANIMAL_GATES, sources, references)]


def yes_no(built, variable, reviewed):
    """``built`` with ``variable``'s own labels read as Yes and No.

    ``reviewed``: ``{code: (label the file must carry, 'Yes' or 'No')}``.
    """
    held = built.labels.get(variable, {})
    if held != {code: label for code, (label, _) in reviewed.items()}:
        raise ValueError(f'farm_participation: {built.name}.{variable} is labelled {held}')
    labels = {**built.labels, variable: {code: answer for code, (_, answer) in reviewed.items()}}
    return replace(built, labels=labels)


def build_wave(t, cover, id_column, screens, questions, script):
    """The wave's rows, its spine checked against the reviewed counts.

    Every household of every UNPS cover was interviewed, wholly or partly (a
    result of 2 is "partially done"), so none is left out.
    """
    df, counts = build(t, _format_agsec_hhid(cover[id_column], t),
                       {s.name: s for s in screens}, questions)
    check_spine(t, counts, 0, load_spine(Path(script).resolve().parents[2]))
    return df
