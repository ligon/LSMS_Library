"""Uganda shocks: one row per shock the household reported (GH #1917).

Section 16 screens every listed shock type for occurrence -- 2005-06
``h16q3`` (five years), 2009-10 to 2015-16 ``h16q01``, 2018-19 and 2019-20
``s16q01`` (twelve months) -- and routes a No to the next type.  The
follow-ups (timing, duration, effects, coping) are put to every Yes; Uganda
does not rank shocks (``HowCoped0..2`` order the coping answers WITHIN one
shock, GH #1562).

THE RULE (ruling 2026-12-10, GH #1917, one rule for every country): a row is
served when the occurrence answer is Yes, or when ANY follow-up asked only of
experienced shocks is recorded, whatever the answer says.  ``Experienced`` is
the answer as recorded, NA where unanswered.  The follow-ups are every answer
the instrument puts only to a Yes, served or not (ruling 2026-12-11, item 4):
the reported year and month, the duration, the four effects and the three
coping answers, and in 2005-06 also the episode count ``h16q4``, the expected
coping ``h16q8a-c`` and the expected difficulty ``h16q9``, which the table
reads only as evidence and does not serve (:func:`served`).  A blank string
is not an answer.  A No or unanswered row with none of them is not a row.

Every wave script keeps its stock path for the rows it always built (the
dated rows that reach the interview cover) and appends, after it, every
served row that path did not emit (:func:`unreached`): a row with no timing
field, a row whose household the cover lacks or does not date, and 2018-19's
row whose year is recorded as ``1``.  An appended row carries its answers as
recorded and no value the stock path computes: ``Onset`` NA, and ``Year`` NA
where the wave estimates it (2009-10 to 2011-12) or where the reported year is
out of range (2018-19 ``1``); a year the household reported is served.

2009-10 to 2011-12 ask the month and not the year, so the stock path ESTIMATES
the year from the month, the duration and the interview month
(:func:`estimated_year`); every row it estimated carries :data:`YEAR_INFERRED`
in ``Derivation``, registered in ``_/derivations.yml`` with
:func:`derive_shock_year` and :func:`inputs_shock_year`.

The wave scripts load this file with ``_formatting_leaf.load_callable``, so it
is never registered as a module; ``derivations.resolve_callable`` loads it by
path.  It reads no data at import.
"""
import pandas as pd

from lsms_library.shock_events import (
    ShockMembershipError, any_recorded, recorded, shock_component,
)

ANSWERS = {'yes': True, 'no': False}

# Section 16 asks about the past five years in 2005–06 (household form
# PDF p. 25), twelve months later (2013–14 p. 32, 2015–16 p. 38, 2018–19
# and 2019–20 p. 47). Use the first possible interview year minus recall.
# First occurrence may precede the screen, so count and keep these years.
EARLIEST = {'2005-06': 2000, '2013-14': 2012, '2015-16': 2014,
            '2018-19': 2017, '2019-20': 2018}

#: Registry key of the estimated year (countries/Uganda/_/derivations.yml).
YEAR_INFERRED = 'Uganda::shocks::year-inferred'

#: The interview year and month on each month wave's household cover.
COVER_DATE = {'2009-10': ('h1bq2c', 'h1bq2b'),
              '2010-11': ('year', 'month'),
              '2011-12': ('year', 'month')}


def _label(value):
    return pd.NA if pd.isna(value) else str(value).strip().lower()


def occurrence(values, wave):
    """The occurrence answer as a nullable boolean, positionally aligned.

    ``yes`` / ``no`` in any case and spacing (2005-06 and 2018-19 write
    ``yes``); NA where unanswered.  An unknown label raises rather than being
    read as No, and so does a column with no answer at all, which is what a
    renamed or missing source column would look like.
    """
    labels = pd.Series(values).astype(object).where(recorded(values)).map(_label)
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


def followed_up(df, followups):
    """Mask of the rows on which any of ``followups`` is recorded.

    ``followups`` may name columns the table does not serve: a follow-up is
    membership evidence whether or not it is served (ruling 2026-12-11,
    item 4).  A missing column raises (``KeyError``).
    """
    return any_recorded(df[list(followups)])


def served(df, followups):
    """THE RULE: answered Yes, or any follow-up recorded, whatever the answer.

    ``df`` carries the answer in ``Experienced`` (see :func:`occurrence`);
    ``followups`` names the wave's follow-up source columns.
    """
    yes = df['Experienced'].astype('boolean').fillna(False).to_numpy(dtype=bool)
    return yes | followed_up(df, followups)


def require_content(shocks):
    """Check after decoding, with the keys in the index (GH #1957, ledger §2).

    A missing occurrence with only Q4, Q8 or Q9 in 2005–06, for example,
    qualifies as a row but would disappear in the finalizer's all-null drop.
    """
    empty = ~any_recorded(shocks)
    if empty.any():
        raise ShockMembershipError(
            f'Uganda shocks: {int(empty.sum())} shock(s) with no occurrence answer '
            'carry only follow-ups the table does not serve (GH #1957)')


def reported_year(values, wave):
    """Audit the reported component once, before any cover join (ledger §4)."""
    years = shock_component(values, country='Uganda', wave=wave, column='Year',
                            earliest=EARLIEST, emit=False)
    # Keep the numeric carrier used by the wave scripts before joining.
    return years.to_numpy(dtype=float, na_value=float('nan'))


def _impossible_month(labels):
    """A numeric impossibility is distinct from a malformed month name."""
    numbers = pd.to_numeric(labels, errors='coerce')
    return numbers.notna() & ~numbers.isin(range(1, 13))


def admit_month(labels, wave):
    """Keep #1045's admission and audit separate from #1957's exceptions.

    A numeric 13 is out of range. A numeric 1 is no more a full English
    month name than 'Jan'. In 2009–10 only, take the first three characters
    before %b, including its historical behaviour on mixed numeric labels.
    """
    impossible = _impossible_month(labels)
    admitted = labels[~impossible]
    prefix = wave == '2009-10' and len(admitted) > 0
    tokens = admitted.str[:3] if prefix else admitted
    # The shared parser also knows other languages, numbers and abbreviations.
    # Bound its input by the exact survey grammar and retain the old result
    # as an independent check. A token the gate reads as NaT stays missing.
    parsed = pd.to_datetime(tokens, format='%b' if prefix else '%B').dt.month
    if impossible.any():
        shock_component(labels[impossible], country='Uganda', wave=wave,
                        column='Month', emit=False)
    return tokens.where(parsed.notna()), parsed, impossible


def month_period(year, month):
    """Compose Gregorian months at the cover and shock endpoints (#1948).

    Both operands are numeric after admission (the last cover stores digits
    as strings). A missing component leaves the period missing. No survey
    day enters Onset and a missing month must never become January.
    """
    y, m = pd.to_numeric(year), pd.to_numeric(month)
    # Preserve the old assembler's refusal/normalisation for exceptional
    # inputs. In particular, decimal packing of a fractional cover field is
    # not equivalent to rounding it or treating it as an ordinal month.
    if (any(pd.api.types.is_integer_dtype(v) and v.isna().any() for v in (y, m))
            or not (y.isna() | (y.between(1000, 9999) & y.eq(y.round()))).all()
            or not (m.isna() | m.isin(range(1, 13))).all()):
        return pd.to_datetime(dict(year=year, month=month, day=1)).dt.to_period('M')
    # Unit M counts calendar months from January 1970. Widen before scaling
    # narrow source dtypes. Neither label parsing nor daily padding happens here.
    ordinal = (y.astype('float64') - 1970) * 12 + m.astype('float64') - 1
    return pd.to_datetime(ordinal, unit='M').dt.to_period('M')


def strict_onset(df):
    """Signed months on a matched cover, retaining #1045's endpoint check.

    The dated part can be empty when every shock has an impossible component.
    Subtracting empty Period arrays raises in pandas 3.0.6, before the shocks
    can be appended with their remaining answers.
    """
    if df.empty:
        return pd.Series(index=df.index, dtype='Int64')
    offsets = df.end_period - df.start_period
    return offsets.apply(lambda x: x.n)


def unreached(df, emitted, keys):
    """Mask of the rows of ``df`` (the served rows) the stock path did not emit.

    ``emitted`` is the stock frame, with the household in ``i`` and the shock
    in ``Shock``; ``keys`` names the same two source columns of ``df``.  A
    (household, shock) pair named twice in ``df`` is refused: which of the
    two the stock path emitted could not be told.
    """
    pairs = pd.Series(list(zip(df[keys[0]], df[keys[1]])), index=df.index)
    if pairs.duplicated().any():
        raise ValueError(f'Uganda shocks: repeated (household, shock) pairs among '
                         f'served rows: {pairs[pairs.duplicated()].tolist()[:5]}')
    done = set(zip(emitted['i'], emitted['Shock']))
    return ~pairs.isin(done).to_numpy(dtype=bool)


def month_number(labels, *, prefix=False):
    """The reported month as a number (Int64), NA where blank.

    The stock admissions: the full English month name (``%B``), or, with
    ``prefix``, its first three letters (``%b``, 2009-10, whose labels mix
    ``Jun`` and ``April``).  A recorded label neither admits raises -- an empty
    string or a number included: malformed is not missing.
    """
    text = pd.Series(labels).astype(object)
    present = text.notna().to_numpy(dtype=bool)
    if not present.any():
        return pd.array([pd.NA] * len(text), dtype='Int64')
    good = text[present].map(lambda v: isinstance(v, str) and v != '')
    if not good.all():
        raise ValueError(f'Uganda shocks: month labels neither name a month nor are '
                         f'blank: {sorted(map(repr, set(text[present][~good])))}')
    parsed = (pd.to_datetime(text.str[:3], format='%b') if prefix
              else pd.to_datetime(text, format='%B'))
    return pd.array(parsed.dt.month, dtype='Int64')


def appended_shocks(rows, columns):
    """The served frame of the appended rows, in the wave's column order.

    ``columns`` maps each output column to its source column in ``rows``, or
    to ``None`` for a column with no value on these rows.  ``Experienced`` is
    taken from ``rows`` and placed last, as in the waves.
    """
    out = {name: ([pd.NA] * len(rows) if source is None else rows[source].values.tolist())
           for name, source in columns.items()}
    out['Experienced'] = rows['Experienced'].tolist()
    return pd.DataFrame(out)


def estimated_year(month, duration, end_year, end_month):
    """The year a shock first occurred, estimated where only its month is asked.

    2009-10 to 2011-12: ``month`` (``h16q02a``, 1-12) and ``duration``
    (``h16q02b``, months) are the household's answers; ``end_year`` /
    ``end_month`` are the cover's interview year and month.  The construction
    is the wave scripts' former ``shock_yr``, unchanged:

    - duration over 12 months: the year ``duration // 12`` years before the
      interview, plus one when the shock had ended by the interview
      (``end_month - month < duration - 12``);
    - duration exactly 12: two years before the interview when the month is
      more than one month after the interview month, else one year before;
    - otherwise the interview year when the month precedes the interview
      month, the year before when it follows it, and, in the interview month
      itself, the interview year for a duration of at most one month, else the
      year before.

    A blank duration takes the last branch.  Alternatives (a 12-month recall
    read strictly, ignoring the duration) are computable from
    :func:`inputs_shock_year`.
    """
    if duration > 12:
        if (end_month - month) < (duration - 12):
            return end_year - (duration // 12) + 1
        return end_year - duration // 12
    if duration == 12:
        if (month - end_month) > 1:
            return end_year - 2
        return end_year - 1
    if month < end_month:
        return end_year
    if month > end_month:
        return end_year - 1
    if month == end_month:
        if duration <= 1:
            return end_year
        return end_year - 1


def derive_shock_year(inputs):
    """``Year`` and ``Onset`` of the rows whose year is estimated.

    ``inputs`` is the frame :func:`inputs_shock_year` returns (original
    variable names: ``h16q02a`` month label, ``h16q02b`` duration, and the
    cover's interview year and month, ``h1bq2c`` / ``h1bq2b`` in 2009-10 and
    ``year`` / ``month`` after; a frame of several waves carries both pairs,
    each blank on the other waves' rows).  ``Year`` is :func:`estimated_year`;
    ``Onset`` is the signed months from (``Year``, month) to the interview
    month.  Returned on the index of ``inputs``.

    The month is read by its first three letters, the 2009-10 admission; on
    the full month names of 2010-11 and 2011-12 that is the same month.
    """
    month = month_number(inputs['h16q02a'], prefix=True)

    def cover(*names):
        values = [pd.to_numeric(inputs[n]) for n in names if n in inputs.columns]
        out = values[0]
        for v in values[1:]:
            out = out.combine_first(v)
        return out.to_numpy(dtype=float)

    end_year, end_month = cover('h1bq2c', 'year'), cover('h1bq2b', 'month')
    duration = pd.to_numeric(inputs['h16q02b']).to_numpy(dtype=float)
    years = [estimated_year(m, d, y, e) for m, d, y, e in
             zip(month.to_numpy(dtype=float), duration, end_year, end_month)]
    year = pd.array(years, dtype='Int64')
    onset = (pd.array(end_year, dtype='Int64') - year) * 12 + (
        pd.array(end_month, dtype='Int64') - month)
    return pd.DataFrame({'Year': year, 'Onset': onset}, index=inputs.index)


def inputs_shock_year(wave):
    """The raw answers behind every estimated ``Year`` of ``wave``.

    One row per ``GSEC16`` row whose year the stock path estimates: a recorded
    month (``h16q02a``) of a household whose ``GSEC1`` cover dates the
    interview.  Original variable names; indexed ``(t, i, Shock)`` from
    ``HHID`` and ``h16q00``, so it joins to the served rows.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if wave not in COVER_DATE:
        raise ValueError(f'{YEAR_INFERRED} covers {sorted(COVER_DATE)}, not {wave!r}')
    ycol, mcol = COVER_DATE[wave]
    base = countries_root() / 'Uganda' / wave / 'Data'
    shocks = get_dataframe(str(base / 'GSEC16.dta'))
    cover = get_dataframe(str(base / 'GSEC1.dta'))[['HHID', ycol, mcol]]
    dated = month_period(cover[ycol], cover[mcol]).notna()
    cover = cover[dated.to_numpy()]
    month = shocks['h16q02a']
    rows = shocks.loc[month.notna() & ~_impossible_month(month),
                      ['HHID', 'h16q00', 'h16q01', 'h16q02a', 'h16q02b']]
    rows = rows.merge(cover, on='HHID')
    rows['t'] = wave
    rows['i'] = rows['HHID']
    rows['Shock'] = rows['h16q00']
    return rows.set_index(['t', 'i', 'Shock'])
