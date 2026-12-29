"""``crop_disposition``: what a household did with its harvest (GH #2015, #2125, #2108).

One row per SOURCE RECORD and per USE the instrument asked of it.  The design is
``SkunkWorks/crop_disposition.org``; the maintainer's rulings of 2026-12-21 are:

1. One long cross-country table.  ``u`` and ``condition`` are COLUMNS, never index
   levels.  ``Response`` separates an amount reported from a gate answered "No", a
   gate answered "Yes" with a blank amount, an unknown-amount code, a blank, and an
   answer that contradicts its gate.
2. A gate answered "No" is served as ``Quantity`` 0; ``Response = 'gate-no'`` keeps it
   apart from a reported zero.  That column is the per-row disclosure, so no
   ``Derivation`` key is added (one carrier per row, CLAUDE.md "Derived Values").
   A use with a value question serves ``Value`` 0 there too (the coordinator's
   reading of ruling Q1, 2026-12-21: crop_production's rules for a sale).
3. ``sold`` rows are included.  They are the SAME answers ``crop_production`` serves as
   ``Quantity_sold`` / ``Value_sold``: never add the two.  A sale's kilograms follow
   crop_production's rules, through the same functions (ruling Q1, 2026-12-21): each
   country passes them in, with the registry key of each value they construct
   (:attr:`UseAnswers.derivation`).

This module holds the parts every country shares: the closed ``use`` and ``Response``
vocabularies, :func:`use_rows` (one use of every record, with its ``Response``), and
:func:`assemble` (the long frame, with a record kept only when it answers some use).
Each country binds its own decoders (household id, crop label, unit, state) in its own
build code, the same functions its ``crop_production`` build calls, so the two tables
decode a record alike.

It is a NEW module on purpose: ``ehcvm.py`` is imported by eight countries' builds, so
an edit there re-warms all eight; this one is imported only by the countries that serve
``crop_disposition``.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from lsms_library.derivations import union_keys

#: The closed ``use`` vocabulary (canonical ``data_info.yml``, ``Columns:
#: crop_disposition: use``).  ``use`` is never NA.  The first eight are the design
#: note's; the last three name Ethiopia section 11 questions that do not fold into
#: them (GH #2125): the instrument's own grouping is served, not re-cut.  ``given`` is
#: one token, in-kind payments asked with gifts included (ruling 2026-12-21).
USES = (
    'consumed', 'given', 'sold', 'stored', 'seed', 'lost', 'animal_feed',
    'processed_for_sale',
    'input_repayment', 'paid_in_kind', 'other',
)

#: ``Response``: what the source says about one use of one record.
REPORTED = 'reported'
GATE_NO = 'gate-no'
GATE_YES_BLANK = 'gate-yes-blank'
CODED = 'coded'
BLANK = 'blank'
CONTRADICTS_GATE = 'contradicts-gate'
RESPONSES = (REPORTED, GATE_NO, GATE_YES_BLANK, CODED, BLANK, CONTRADICTS_GATE)

#: ``u_source``: the use has its own unit question.
U_RECORDED = 'recorded'
#: ``u_source`` where the question itself fixes the unit (Ethiopia's kilo + gram
#: questions): no unit was recorded because none was asked.
U_INSTRUMENT = 'instrument'

#: Columns every country frame carries, in this order (NA where a country does not
#: ask: ``condition`` in Ethiopia, ``Percent`` in EHCVM-2, ``Quantity_g`` outside
#: Ethiopia's kilo-and-gram waves).
COLUMNS = ('Quantity', 'u', 'u_native', 'u_source', 'condition', 'condition_native',
           'Quantity_kg', 'Quantity_g', 'Value', 'Percent', 'Response', 'source_variable',
           'Derivation')

_FLOAT = ('Quantity', 'Quantity_kg', 'Quantity_g', 'Value', 'Percent')


class CropDispositionError(Exception):
    """A build that would serve a record twice, lose one, or write a value outside a
    closed vocabulary.  An ``Exception`` and no builtin subclass, so no handler reads
    it as an absent table (CLAUDE.md "A Failure Must Not Read as Absence")."""


@dataclass(frozen=True)
class UseAnswers:
    """One use of every record, as the source holds it, aligned by position.

    ``quantity`` is the amount, NA where blank and where ``coded``.  ``gate`` is the
    use's own yes/no question (``True`` Yes, ``False`` No, NA unanswered), or ``None``
    where the instrument asks none.  The other arrays are served as recorded.
    """
    use: str
    source_variable: str
    quantity: object
    gate: object = None
    coded: object = None
    unit: object = None
    unit_native: object = None
    condition: object = None
    condition_native: object = None
    quantity_kg: object = None
    quantity_g: object = None
    value: object = None
    percent: object = None
    unit_source: str = None  # default U_RECORDED; 'instrument' where the question fixes it
    #: A registry key per record for a value of THIS use the country constructed (a
    #: sale's kilograms under crop_production's rules), NA elsewhere; joined with the
    #: record's own key (``keys['Derivation']``) by :func:`derivations.union_keys`.
    derivation: object = None


def _floats(values, n):
    if values is None:
        return np.full(n, np.nan)
    return pd.to_numeric(pd.Series(np.asarray(values, dtype=object)),
                         errors='coerce').to_numpy(dtype='float64')


def _strings(values, n):
    if values is None:
        return pd.array([pd.NA] * n, dtype='string')
    return pd.array(pd.Series(np.asarray(values, dtype=object)).astype('string'),
                    dtype='string')


def _mask(values, n):
    if values is None:
        return np.zeros(n, dtype=bool)
    return pd.Series(np.asarray(values, dtype=object)).astype('boolean').fillna(False) \
        .to_numpy(dtype=bool)


def responses(quantity, *, gate=None, coded=None, also_recorded=None, also_positive=None,
              positive_value=None):
    """``Response`` of each record for one use, and the ``Quantity`` it serves.

    ``quantity`` is float64 with NA for a blank (and for a coded cell).  An amount is
    RECORDED where ``quantity`` is not NA or ``also_recorded`` is True (a share, or the
    gram half of a kilo/gram pair), and POSITIVE where either is above zero.
    ``positive_value`` is True where the use's VALUE question holds a positive amount
    (a sale's price); it bears on a gate No only.

    - ``coded``: an unknown-amount code; ``Quantity`` NA, never 0.
    - gate No: nothing recorded -> ``gate-no``, ``Quantity`` 0 (ruling 2026-12-21);
      a recorded 0 -> ``reported``; a positive amount, or a positive value (a price
      for a sale of nothing), -> ``contradicts-gate``, as recorded (round-2 review
      58da7e3b, finding 5).
    - gate Yes: positive -> ``reported``; a recorded 0 -> ``contradicts-gate``;
      nothing recorded -> ``gate-yes-blank``, ``Quantity`` NA.
    - no gate, or the gate unanswered: recorded -> ``reported``; else ``blank``.
    """
    q = np.asarray(quantity, dtype='float64')
    n = len(q)
    coded = _mask(coded, n)
    recorded = ~np.isnan(q) | _mask(also_recorded, n)
    positive = (np.nan_to_num(q, nan=0.0) > 0) | _mask(also_positive, n)
    if gate is None:
        yes = no = np.zeros(n, dtype=bool)
    else:
        g = pd.Series(np.asarray(gate, dtype=object)).astype('boolean')
        yes = g.fillna(False).to_numpy(dtype=bool)
        no = (~g).fillna(False).to_numpy(dtype=bool)
    out = np.where(recorded, REPORTED, BLANK).astype(object)
    out[yes & ~recorded] = GATE_YES_BLANK
    out[yes & recorded & ~positive] = CONTRADICTS_GATE
    out[no & ~recorded] = GATE_NO
    out[no & (positive | _mask(positive_value, n))] = CONTRADICTS_GATE
    out[coded] = CODED
    served = q.copy()
    served[out == GATE_NO] = 0.0
    served[coded] = np.nan
    return out, served


def use_rows(keys: pd.DataFrame, answers: UseAnswers) -> pd.DataFrame:
    """The rows of one use: ``keys`` (one row per record) plus ``use`` and the columns.

    A ``gate-no`` row carries no unit or state: the instrument skipped those questions,
    and a unit there would describe nothing (a stray one is counted by the caller).
    """
    if answers.use not in USES:
        raise CropDispositionError(f'crop_disposition: use {answers.use!r} is not in USES')
    n = len(keys)
    quantity = _floats(answers.quantity, n)
    g = _floats(answers.quantity_g, n)
    p = _floats(answers.percent, n)
    value = _floats(answers.value, n)
    response, served = responses(
        quantity, gate=answers.gate, coded=answers.coded,
        also_recorded=~np.isnan(g) | ~np.isnan(p),
        also_positive=(np.nan_to_num(g) > 0) | (np.nan_to_num(p) > 0),
        positive_value=np.nan_to_num(value) > 0)
    out = keys.reset_index(drop=True).copy()
    out['use'] = answers.use
    out['Quantity'] = served
    unit = _strings(answers.unit, n)
    native = _strings(answers.unit_native, n)
    has_unit = pd.Series(unit).notna().to_numpy() | pd.Series(native).notna().to_numpy()
    no = response == GATE_NO
    out['u'] = pd.Series(unit).mask(no, pd.NA).to_numpy()
    out['u_native'] = pd.Series(native).mask(no, pd.NA).to_numpy()
    source = answers.unit_source or U_RECORDED
    out['u_source'] = pd.array(np.where(has_unit & ~no, source, None), dtype='string')
    out['condition'] = pd.Series(_strings(answers.condition, n)).mask(no, pd.NA).to_numpy()
    out['condition_native'] = pd.Series(_strings(answers.condition_native, n)).mask(
        no, pd.NA).to_numpy()
    out['Quantity_kg'] = _floats(answers.quantity_kg, n)
    out['Quantity_g'] = g
    if answers.value is not None:
        # A "No" is a sale of nothing: Value 0, as Quantity (the coordinator's reading
        # of ruling Q1, 2026-12-21).  Only where the use asks a value.  A positive value
        # behind a No is not ``gate-no`` but ``contradicts-gate`` (:func:`responses`), and
        # is served as recorded; a recorded 0 stays 0.
        value = np.where(no & np.isnan(value), 0.0, value)
    out['Value'] = value
    out['Percent'] = p
    out['Response'] = response
    out['source_variable'] = answers.source_variable
    if answers.derivation is not None:
        own = _strings(answers.derivation, n)
        base = out['Derivation'] if 'Derivation' in out.columns else [pd.NA] * n
        out['Derivation'] = pd.array([union_keys((a, b)) for a, b in zip(base, own)],
                                     dtype='string')
    out.attrs['stray_units_behind_gate_no'] = int((has_unit & no).sum())
    return out


def assemble(keys: pd.DataFrame, uses, index) -> pd.DataFrame:
    """The long frame: every use of every record that answers at least one use.

    ``keys`` holds one row per source record: the index columns other than ``use``,
    and optionally ``Derivation`` (a registry key that applies to every use of the
    record, NA elsewhere); ``uses`` is a sequence of :class:`UseAnswers`.  A record whose every use is
    ``blank`` gets no row ("not asked" is not a row; a record that says nothing is not
    one either).  The returned frame is indexed by ``index`` (which ends in ``use``),
    is unique on it (a repeat raises), and carries :data:`COLUMNS`.
    """
    keys = keys.reset_index(drop=True)
    uses = list(uses)
    names = [a.use for a in uses]
    if len(set(names)) != len(names):
        raise CropDispositionError(f'crop_disposition: a use is listed twice: {names}')
    parts = [use_rows(keys, a) for a in uses]
    answering = np.zeros(len(keys), dtype=bool)
    for p in parts:
        answering |= (p['Response'].to_numpy() != BLANK)
    stray = sum(p.attrs.get('stray_units_behind_gate_no', 0) for p in parts)
    df = pd.concat([p[answering] for p in parts], ignore_index=True)
    if 'Derivation' not in df.columns:
        df['Derivation'] = pd.NA
    for col in _FLOAT:
        df[col] = pd.array(df[col], dtype='Float64')
    for col in ('u', 'u_native', 'u_source', 'condition', 'condition_native', 'Response',
                'source_variable', 'use', 'Derivation'):
        df[col] = df[col].astype('string')
    bad = sorted(set(df['Response'].dropna()) - set(RESPONSES))
    if bad or df['Response'].isna().any():
        raise CropDispositionError(f'crop_disposition: Response outside the vocabulary: {bad}')
    if df['use'].isna().any():
        raise CropDispositionError('crop_disposition: a row with no use')
    df = df.set_index(list(index))
    if df.index.duplicated().any():
        dup = df.index[df.index.duplicated(keep=False)].unique()[:5]
        raise CropDispositionError(f'crop_disposition: a (record, use) twice, e.g. {list(dup)}')
    df.attrs = {'records': int(len(keys)), 'records_answering': int(answering.sum()),
                'stray_units_behind_gate_no': int(stray)}
    return df[list(COLUMNS)]


def yes_no(labels, yes, no):
    """A gate answer, read from its value LABEL: True for ``yes``, False for ``no``, NA
    for a blank.  Any other label raises, so a relabelled release cannot pass as blank."""
    s = pd.Series(np.asarray(labels, dtype=object)).astype('string').str.strip()
    out = s.map({yes: True, no: False}).astype('boolean')
    other = sorted(set(s[s.notna() & out.isna()]))
    if other:
        raise CropDispositionError(f'crop_disposition: gate labels {other} are neither '
                                   f'{yes!r} nor {no!r}')
    return out.to_numpy()


#: EHCVM-2 ``s16d`` (one record per household x crop, no plot): ``(use, stem, gate,
#: state field)``.  ``<stem>a`` is the quantity and ``<stem>b`` its unit, with
#: ``<stem>b_autre`` the "Autre" text.  Consumed and given have no gate; the
#: instrument records their zeros.  Sold and stored are gated, so their zeros are the
#: gate's.  ``s16dq05c`` (the sale's kilograms) and ``s16dq06`` (its value) ride on
#: ``sold``.  Not uses: planned sales ``s16dq17``, residue sales ``s16dq09/10`` and a
#: stock's purpose ``s16dq14`` (design note, section 1).
EHCVM2_USES = (
    ('consumed', 's16dq02', None, 's16dq02c'),
    ('given', 's16dq03', None, 's16dq03c'),
    ('sold', 's16dq05', 's16dq04', 's16dq05d'),
    ('stored', 's16dq13', 's16dq12', 's16dq13c'),
)


def native_units(labels, codes, autre=None):
    """The unit as recorded: its value label, the ``Autre`` text appended after
    ``': '`` where there is one, and ``UML=<code>`` for a code with no label."""
    lab = pd.Series(np.asarray(labels, dtype=object)).astype('string').str.strip()
    num = pd.to_numeric(pd.Series(np.asarray(codes, dtype=object)), errors='coerce')
    # A code the file does not label decodes to the code itself.
    bare = num.notna() & (lab.isna() | (pd.to_numeric(lab, errors='coerce') == num).fillna(False))
    out = lab.mask(bare, 'UML=' + num.astype('Int64').astype('string'))
    if autre is not None:
        text = pd.Series(np.asarray(autre, dtype=object)).astype('string').str.strip()
        text = text.mask(text.eq(''), pd.NA)
        add = out.notna() & text.notna()
        out = out.mask(add, out + ': ' + text)
    return pd.array(out, dtype='string')


def keyed(mask, key):
    """``key`` where *mask* is True, NA elsewhere: a :attr:`UseAnswers.derivation`."""
    m = pd.Series(np.asarray(mask, dtype=object)).astype('boolean').fillna(False)
    return pd.array(np.where(m.to_numpy(dtype=bool), key, None), dtype='string')


def ehcvm2_answers(lab, num, *, quantity, units, conditions, condition_labels, coded=None,
                   sold_kg=None, sold_derivation=None):
    """The four :data:`EHCVM2_USES` of an EHCVM-2 ``s16d`` frame.

    ``lab`` / ``num`` are the file read with and without value labels, row for row.
    The country binds the decoders its ``crop_production`` build uses, by reference:
    ``quantity(field)`` (float, NA on any unknown-amount code), ``units(field)`` (the
    served ``u``), ``conditions(field)`` (the state fold, NA-bearing),
    ``condition_labels(field)`` (the state as recorded) and ``coded(field)`` (True on
    an unknown-amount code; ``None`` where the module has none).  ``sold_kg`` is the
    sale's kilograms per record under crop_production's rules (ruling Q1, 2026-12-21),
    computed by the country's own crop_production functions; ``None`` serves
    ``quantity('s16dq05c')``.  ``sold_derivation`` is the registry key of each
    constructed kilogram (:func:`keyed`), NA elsewhere.
    """
    if not lab.index.equals(num.index):
        raise CropDispositionError('crop_disposition: labelled and numeric reads differ')
    out = []
    for use, stem, gate, state in EHCVM2_USES:
        unit, qty = f'{stem}b', f'{stem}a'
        kw = {}
        if use == 'sold':
            kw = dict(quantity_kg=quantity('s16dq05c') if sold_kg is None else sold_kg,
                      value=pd.to_numeric(num['s16dq06'], errors='coerce').to_numpy(),
                      derivation=sold_derivation)
        out.append(UseAnswers(
            use=use, source_variable=stem,
            quantity=quantity(qty),
            gate=None if gate is None else yes_no(lab[gate], 'Oui', 'Non'),
            coded=None if coded is None else coded(qty),
            unit=units(unit),
            unit_native=native_units(lab[unit], num[unit],
                                     lab[f'{unit}_autre'] if f'{unit}_autre' in lab else None),
            condition=conditions(state),
            condition_native=condition_labels(state),
            **kw))
    return out


def summary(df: pd.DataFrame) -> pd.DataFrame:
    """Rows by ([country,] t, use, Response): the measurement the CONTENTS entries quote."""
    from ._pooled import country_codes, has_country
    if isinstance(df, pd.DataFrame) and has_country(df):
        country_codes(df, 'crop_disposition.summary')
    flat = df.reset_index()
    by = [n for n in ('country', 't', 'use', 'Response') if n != 'country' or n in flat]
    return flat.groupby(by).size().unstack('Response', fill_value=0)
