"""Uganda shocks: one row per shock the household reported (GH #1917).

Section 16 screens every listed shock type for occurrence -- 2005-06
``h16q3`` (five years), 2009-10 to 2015-16 ``h16q01``, 2018-19 and 2019-20
``s16q01`` (twelve months) -- and routes a No to the next type.  The
follow-ups (timing, duration, effects, coping) are put to every Yes; Uganda
does not rank shocks (``HowCoped0..2`` order the coping answers WITHIN one
shock, GH #1562).

Every wave script used to keep a row only when its timing field was recorded:
the reported year (2005-06 ``h16q5``, 2013-14 / 2015-16 ``h16q2y``, 2018-19 /
2019-20 ``s16q02y``) or, where no year is asked, the month (2009-10 to
2011-12 ``h16q02a``).  So a Yes with that field blank was dropped without a
trace: 88 rows across six waves, 36 of them with no other follow-up either.

The rule now, one for every wave: a row is served when the occurrence answer
is Yes, or when its timing field is recorded whatever the answer says.  The
second half keeps every row served before, including the seven answered No yet
dated, which carry ``Experienced=False`` (as Tanzania's and Malawi's followed-up
No rows do, ruling 2026-12-01 on GH #1834).  ``Experienced`` is the answer as
recorded, NA where unanswered.  A Yes row with no timing field is served with
``Year`` and ``Onset`` NA -- neither is reported or inferred for it -- and its
other follow-ups as recorded.  A No or unanswered row with no timing field is
not a row, even where it carries another follow-up (4 rows; not served before
and not served now).

The wave scripts load this file with ``_formatting_leaf.load_callable``, so it
is never registered as a module.  It lives here, not in ``uganda.py``.
"""
import pandas as pd

ANSWERS = {'yes': True, 'no': False}


def _label(value):
    return pd.NA if pd.isna(value) else str(value).strip().lower()


def occurrence(values, wave):
    """The occurrence answer as a nullable boolean, positionally aligned.

    ``yes`` / ``no`` in any case and spacing (2005-06 and 2018-19 write
    ``yes``); NA where unanswered.  An unknown label raises rather than being
    read as No, and so does a column with no answer at all, which is what a
    renamed or missing source column would look like.
    """
    labels = pd.Series(values).astype(object).map(_label)
    unknown = set(labels.dropna()) - set(ANSWERS)
    if unknown:
        raise ValueError(f'Uganda {wave} shocks: unrecognised occurrence labels '
                         f'{sorted(unknown)} (GH #1917); add them rather than '
                         f'serve them as No')
    if len(labels) and labels.isna().all():
        raise ValueError(f'Uganda {wave} shocks: the occurrence answer is empty on '
                         f'every row (GH #1917); a missing source column would '
                         f'drop every untimed shock')
    return pd.array([ANSWERS.get(v, pd.NA) if isinstance(v, str) else pd.NA
                     for v in labels], dtype='boolean')


def untimed(df, timing):
    """Mask of the rows answered Yes whose timing field is blank.

    ``df`` carries the answer in ``Experienced`` (see :func:`occurrence`).
    These are the rows the old timing filter dropped.
    """
    yes = df['Experienced'].astype('boolean').fillna(False).to_numpy(dtype=bool)
    return yes & df[timing].isna().to_numpy()


def untimed_shocks(rows, columns):
    """The served frame of the untimed Yes rows, in the wave's column order.

    ``columns`` maps each output column to its source column, or to ``None``
    for a column with no value on these rows (``Year`` and ``Onset``).
    ``Experienced`` is taken from ``rows`` and placed last, as in the waves.
    """
    out = {name: ([pd.NA] * len(rows) if source is None else rows[source].values.tolist())
           for name, source in columns.items()}
    out['Experienced'] = rows['Experienced'].tolist()
    return pd.DataFrame(out)
