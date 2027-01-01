"""``crop_production.Sale_response``: what the survey holds for a row's sale (GH #2847).

Rulings of 2026-12-31 on GH #2847:

D1. An explicit "No, did not sell" with no amount is served as 0 sold quantity and
    0 sale value on every served harvest row of the crop the answer covers.  No row
    is created.  An unanswered or skipped gate, a "Yes" without an amount and a wave
    with no sale module stay missing.  A "No" beside a recorded amount is served as
    recorded.  A column marks the zeros that come from a "No".
D2. A "No" on a crop with no served harvest row stays missing: no new row.
D3. ``transformations.gross_crop_revenue`` is missing, not 0, for a household with a
    "No" on one crop and a sale of unknown size on another.
D4. (Second round, same day.)  What a sale of unknown size is: :data:`UNKNOWN_RULES`.
    A positive sum of known receipts beside one stays served, as a lower bound, and
    that household's revenue row carries the ``Derivation`` key
    :data:`LOWER_BOUND_KEY`.  A "No" on an unfinished harvest stays 0 under its own
    label, and an unanswered gate is a sale of unknown size only beside a harvest.

The column is ``Sale_response``.  Its spellings are ``crop_disposition.Response``'s
(ruling 2026-12-21) plus ``not-asked`` and ``gate-no-harvest-unfinished``; a test
pins the two modules together.  It is
the per-row disclosure of a zero that comes from a gate, so no ``Derivation`` key is
added (CLAUDE.md "Derived Values", exempt by rule; ``crop_disposition`` ruling 2).

A country's build calls :func:`answers` on its gate lines, keyed and decoded by its
own functions, and :func:`serve` on its served rows.  A country whose form asks the
amount with no gate calls :func:`classify` with ``gate=None``.

A NEW module on purpose (as ``crop_disposition.py`` is): only the countries that
adopt it import it, so only their caches follow an edit here.  It imports nothing
from the library.  A country's cache follows an edit only through a FUNCTION it
imports by name (``from lsms_library.crop_sale_response import answers, serve``):
importing the module, or its constants alone, folds nothing into the country's
hash (``_build_registry.framework_imports_fingerprint``), and its warm parquets
would keep an old spelling.  ``tests/test_gh2847_crop_sale_response.py`` pins that
an edit here moves the hashes of Mali and of Malawi.

The rules of D4 are read at REVENUE time (:func:`unknown_sale_rules`), by no build:
none of :func:`classify`, :func:`answers` and :func:`serve` refers to them, so an
edit to them moves no cache.  Still awaiting the maintainer: a sale the table does
not serve (Malawi's dry season), read from :data:`UNSERVED_SALE_COLUMN` where a
country writes it; none does.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

#: The column this module writes.
COLUMN = 'Sale_response'

#: An amount is recorded on this row, a recorded 0 included.
REPORTED = 'reported'
#: The gate covering this row says No and records no amount: both cells are 0.
GATE_NO = 'gate-no'
#: The gate says Yes and no amount is recorded: a sale of unknown size.
GATE_YES_BLANK = 'gate-yes-blank'
#: As ``gate-no`` (both cells are 0), on a crop whose harvest was not finished at
#: the interview: no sale TO DATE.  The household may sell later.
GATE_NO_UNFINISHED = 'gate-no-harvest-unfinished'
#: The amount holds an unknown-amount code: NA, never 0.
CODED = 'coded'
#: The gate was asked and is unanswered.  (:func:`classify` with no gate also calls
#: a blank amount ``blank``; :func:`serve` does not write that on a row.)
BLANK = 'blank'
#: The form's own skip passed over the gate (a documented skip, never a guess).
NOT_ASKED = 'not-asked'
#: A No beside a positive amount, or a Yes beside a recorded 0: as recorded.
CONTRADICTS_GATE = 'contradicts-gate'

RESPONSES = (REPORTED, GATE_NO, GATE_NO_UNFINISHED, GATE_YES_BLANK, CODED, BLANK, NOT_ASKED,
             CONTRADICTS_GATE)

#: The responses that are a zero from a "No" (both sale cells 0).
GATE_NO_RESPONSES = (GATE_NO, GATE_NO_UNFINISHED)

# --- A sale of unknown size (rulings D3 and D4).  Each name is one rule; a row takes
# the first that applies, and ``gross_crop_revenue`` reports a household under every
# rule its rows take.  All need the row's receipt (``Value_sold``) to be NA.
#: ``Sale_response`` is ``gate-yes-blank``: a Yes with no amount.
UNKNOWN_YES_BLANK = 'gate-yes-blank'
#: ``Sale_response`` is ``blank`` (an unanswered gate) on a row with a positive
#: harvest ``Quantity``.  A ``blank`` with no positive harvest is NOT one.
UNKNOWN_BLANK_HARVEST = 'blank-beside-harvest'
#: ``Sale_response`` is ``coded``: an unknown-amount code.
UNKNOWN_CODED_AMOUNT = 'coded'
#: A positive ``Quantity_sold`` whose receipt is blank.
UNKNOWN_QUANTITY = 'quantity-without-receipt'
#: A harvested crop (``Quantity`` > 0) with no sale record: the row holds no
#: ``Sale_response``, and no row of the household's crop holds a recorded amount
#: (``reported`` or ``contradicts-gate``).  That last test is per household and crop because a crop's sale can
#: sit on another row (a ``Farm-level`` row) and leave its harvest rows NA; a No or
#: a blank on another row of the crop does not explain the row (one served label can
#: cover several crop codes, each with its own answer).  Only in a wave where some
#: row carries a ``Sale_response``, as every rule (:func:`unknown_sale_rules`).
UNKNOWN_NO_RECORD = 'harvest-without-sale-record'
#: A sale the country knows of and does not serve (:data:`UNSERVED_SALE_COLUMN`).
UNKNOWN_UNSERVED = 'unserved'

UNKNOWN_RULES = (UNKNOWN_YES_BLANK, UNKNOWN_BLANK_HARVEST, UNKNOWN_CODED_AMOUNT, UNKNOWN_QUANTITY,
                 UNKNOWN_NO_RECORD, UNKNOWN_UNSERVED)

#: A per-row boolean column a country may serve for a sale it knows of and does not
#: serve (Malawi's dry season).  No country writes it yet; read when present.
UNSERVED_SALE_COLUMN = 'Sale_unserved'

#: The ``Derivation`` key on a ``gross_crop_revenue`` row that is a lower bound: a
#: positive sum of known receipts beside a sale of unknown size (D4).
LOWER_BOUND_KEY = '::gross_crop_revenue::lower-bound-beside-unknown-sale'
#: The registry key of the households LEFT OUT: known receipts summing to 0 beside a
#: sale of unknown size.  A deletion (``rows: 0``): no row survives to carry it.
OMITTED_KEY = '::gross_crop_revenue::zero-beside-unknown-sale-omitted'
#: The rules that make a positive sum a lower bound.  A rule left out of this tuple
#: still makes a ZERO missing and never marks a positive sum.  Ruling of 2027-01-01
#: (GH #2847, review G2, option b): :data:`UNKNOWN_NO_RECORD` is left out.  A harvest
#: with no sale record mostly reflects how a survey's modules are keyed (a crop label
#: over several codes, a crop the sale module cannot name), so it never makes a
#: lower bound; it only keeps a household whose receipts sum to 0 from reading 0.
LOWER_BOUND_RULES = tuple(r for r in UNKNOWN_RULES if r != UNKNOWN_NO_RECORD)
#: The column :func:`lower_bound_inputs` adds: the rule a row takes, NA for none.
UNKNOWN_SALE_COLUMN = 'Unknown_sale'

#: Which answer speaks for a key whose lines differ.  ``gate-no`` is absent: it
#: needs every line (:func:`answers`).
_PRECEDENCE = (CONTRADICTS_GATE, REPORTED, CODED, GATE_YES_BLANK, BLANK, NOT_ASKED)

SALE_COLUMNS = ('Quantity_sold', 'Value_sold')


class SaleResponseError(Exception):
    """A call that would write a zero over an amount, add a row, or serve a value
    outside the vocabulary.  An ``Exception`` and no builtin subclass, so no handler
    reads it as an absent table (CLAUDE.md "A Failure Must Not Read as Absence")."""


def _floats(values, n):
    if values is None:
        return np.full(n, np.nan)
    return pd.to_numeric(pd.Series(np.asarray(values, dtype=object)),
                         errors='coerce').to_numpy(dtype='float64', na_value=np.nan)


def _mask(values, n):
    if values is None:
        return np.zeros(n, dtype=bool)
    return (pd.Series(np.asarray(values, dtype=object)).astype('boolean').fillna(False)
            .to_numpy(dtype=bool))


def classify(gate, quantity, value, *, coded=None, not_asked=None, unfinished=None):
    """The response of each sale line, as an object array.

    ``gate`` is True for Yes, False for No and NA for unanswered, or ``None`` where
    the form asks the amount with no gate.  ``quantity`` and ``value`` are the
    recorded amounts, NA where blank.  ``coded`` marks an unknown-amount code and
    ``not_asked`` a line the form's own skip passed over.  ``unfinished`` marks a
    line whose harvest was not finished at the interview; it changes a ``gate-no``
    into ``gate-no-harvest-unfinished`` and nothing else.

    - ``coded``: ``coded``.
    - gate No: nothing recorded, ``gate-no``; only zeros recorded, ``reported``; a
      positive amount, ``contradicts-gate``.
    - gate Yes: a positive amount, ``reported``; only zeros, ``contradicts-gate``;
      nothing recorded, ``gate-yes-blank``.
    - no gate, or unanswered: anything recorded, ``reported``; else ``not-asked``
      where ``not_asked``; else ``blank``.
    """
    q, v = np.asarray(quantity, dtype=object), np.asarray(value, dtype=object)
    n = len(q)
    q, v = _floats(q, n), _floats(v, n)
    recorded = ~np.isnan(q) | ~np.isnan(v)
    positive = (np.nan_to_num(q, nan=0.0) > 0) | (np.nan_to_num(v, nan=0.0) > 0)
    if gate is None:
        yes = no = np.zeros(n, dtype=bool)
    else:
        g = pd.Series(np.asarray(gate, dtype=object)).astype('boolean')
        if len(g) != n:
            raise SaleResponseError('classify: gate and amounts differ in length')
        yes = g.fillna(False).to_numpy(dtype=bool)
        no = (~g).fillna(False).to_numpy(dtype=bool)
    out = np.where(recorded, REPORTED, BLANK).astype(object)
    out[~recorded & ~yes & ~no & _mask(not_asked, n)] = NOT_ASKED
    out[yes & ~recorded] = GATE_YES_BLANK
    out[yes & recorded & ~positive] = CONTRADICTS_GATE
    out[no & ~recorded] = GATE_NO
    out[no & ~recorded & _mask(unfinished, n)] = GATE_NO_UNFINISHED
    out[no & positive] = CONTRADICTS_GATE
    out[_mask(coded, n)] = CODED
    return out


def answers(keys, gate, *, quantity=None, value=None, coded=None, not_asked=None,
            unfinished=None):
    """One answer per key from the gate LINES: a frame of the key columns and ``response``.

    ``keys`` holds one row per line, in the columns the caller will match served
    rows on, already decoded (several raw crop codes can share one served label).
    A line with a NA key is left out and counted in ``attrs['lines_without_key']``.
    A key is a No only where every one of its lines is: ``gate-no-harvest-unfinished``
    if any of them is (``unfinished``), else ``gate-no``.  Otherwise it takes the
    first of ``contradicts-gate``, ``reported``, ``coded``, ``gate-yes-blank``,
    ``blank``, ``not-asked`` that any line holds.
    """
    keys = pd.DataFrame(keys).reset_index(drop=True)
    n = len(keys)
    response = classify(gate if gate is not None else None,
                        _floats(quantity, n), _floats(value, n),
                        coded=coded, not_asked=not_asked, unfinished=unfinished)
    cols = list(keys.columns)
    lines = keys.astype('string')
    lines['response'] = response
    keyed = lines[cols].notna().all(axis=1)
    lines = lines[keyed]
    rank = {r: k for k, r in enumerate(_PRECEDENCE)}
    rank[GATE_NO_UNFINISHED] = len(_PRECEDENCE)
    rank[GATE_NO] = len(_PRECEDENCE) + 1
    lines['_rank'] = lines['response'].map(rank).astype('int64')
    best = lines.groupby(cols, sort=False)['_rank'].min().reset_index()
    order = _PRECEDENCE + (GATE_NO_UNFINISHED, GATE_NO)
    best['response'] = pd.array([order[k] for k in best.pop('_rank')], dtype='string')
    best.attrs = {'lines': int(n), 'lines_without_key': int((~keyed).sum())}
    return best


def serve(rows, answered, *, on, where=None, clear=(), recorded_zero='raise'):
    """Mark every row with what the survey holds for its sale; return ``(rows, report)``.

    ``rows`` is the served frame; ``on`` names the columns or index levels that
    match ``answered`` (from :func:`answers`).  ``where`` limits the rows an answer
    may reach (a second module with no gate, such as a tree roster); the other rows
    are classified from their own amounts, with no gate.

    - No row is added and no recorded amount is changed.
    - A row of a ``gate-no`` (or ``gate-no-harvest-unfinished``) key with both sale
      cells NA: 0 and 0, that response, and the ``clear`` columns (the sold unit,
      its factor) NA: a zero has no unit.
      Not where another row of that key holds an amount: that key is no plain No,
      and its other rows stay NA with no marker.
    - Call this BEFORE any other step writes a zero for a No.  A 0 already in the
      cell cannot be told from a recorded 0, and the row would read ``reported``,
      not ``gate-no``.  So a row of a No key that already holds zeros and nothing
      positive raises (``recorded_zero='raise'``): the answer lines recorded no
      amount, so the zero is a fill.  A caller whose answers were built without
      the amounts, and whose No lines can record a 0, passes
      ``recorded_zero='reported'`` and gets ``reported`` on those rows.
    - A row holding an amount: ``reported``, or ``contradicts-gate`` where its key
      says No with the amount positive, or says so itself.
    - A row with no amount under ``gate-yes-blank``, ``blank``, ``coded`` or
      ``not-asked``: that answer.  Under ``reported`` or ``contradicts-gate`` it
      stays NA: the crop's amount is on another row.
    - A row no answer reaches, with nothing recorded: NA, inside ``where`` and
      outside it.  ``blank`` is written only for a gate that was asked and is
      unanswered, because D3 reads ``blank`` beside a harvest as a sale of unknown
      size; a blank amount in a module with no gate says nothing here.

    ``report`` counts rows by response, the answers with no row (D2, by response),
    ``gate-no`` rows on ``plot_id = 'Farm-level'``, and rows whose key says No but
    which hold an amount.
    """
    on = list(on)
    out = rows.copy()
    missing = [c for c in SALE_COLUMNS if c not in out.columns]
    if missing:
        raise SaleResponseError(f'serve: rows lack {missing}')
    names = set(out.index.names)
    # Each key column keeps its own dtype until it is spelled: a nullable integer
    # with a missing value must read '3', never '3.0', or no answer matches.
    flat = pd.DataFrame({c: (pd.Series(out.index.get_level_values(c)) if c in names
                             else out[c].reset_index(drop=True)).astype('string')
                         for c in on})
    n = len(out)
    eligible = np.ones(n, dtype=bool) if where is None else _mask(np.asarray(where), n)
    if answered.duplicated(on).any():
        raise SaleResponseError('serve: an answer key is repeated')
    ans = answered[on].astype('string').assign(_response=answered['response'].to_numpy())
    got = flat.merge(ans, on=on, how='left', validate='many_to_one')['_response']
    if len(got) != n:
        raise SaleResponseError('serve: the match changed the number of rows')
    key_response = got.where(eligible).to_numpy(dtype=object, na_value=None)

    q = _floats(out['Quantity_sold'].to_numpy(dtype=object, na_value=np.nan), n)
    v = _floats(out['Value_sold'].to_numpy(dtype=object, na_value=np.nan), n)
    recorded = ~np.isnan(q) | ~np.isnan(v)
    positive = (np.nan_to_num(q, nan=0.0) > 0) | (np.nan_to_num(v, nan=0.0) > 0)
    has_key = np.array([r is not None for r in key_response], dtype=bool)
    is_ = lambda r: np.array([x == r for x in key_response], dtype=bool)  # noqa: E731

    marker = np.full(n, None, dtype=object)
    marker[recorded] = REPORTED
    said_no = is_(GATE_NO) | is_(GATE_NO_UNFINISHED)
    if recorded_zero not in ('raise', 'reported'):
        raise SaleResponseError(f'serve: recorded_zero={recorded_zero!r}')
    filled = said_no & recorded & ~positive
    if filled.any() and recorded_zero == 'raise':
        raise SaleResponseError(
            f'serve: {int(filled.sum())} row(s) of a No key already hold a zero; call serve '
            "before any zero-fill, or pass recorded_zero='reported'")
    marker[recorded & (is_(CONTRADICTS_GATE) | (said_no & positive))] = CONTRADICTS_GATE
    for r in (GATE_YES_BLANK, BLANK, CODED, NOT_ASKED):
        marker[~recorded & is_(r)] = r
    # A No whose key holds an amount on some row is not a plain No: no zero beside it.
    group = pd.Series('', index=flat.index, dtype=object)       # column-wise: safe on 0 rows
    for c in on:
        group = group + '\x1f' + flat[c].astype(object).fillna('\x00')
    group = group.to_numpy(dtype=object)
    holds = pd.Series(said_no & recorded).groupby(group).transform('any').to_numpy(dtype=bool)
    zero = said_no & ~recorded & ~holds
    marker[zero] = np.asarray(key_response, dtype=object)[zero]

    for col in SALE_COLUMNS:
        values = out[col].astype('float64').to_numpy(copy=True, na_value=np.nan)
        values[zero] = 0.0
        out[col] = values
    cleared = {}
    for col in clear:
        if col in out.columns:
            cleared[col] = int((out[col].notna().to_numpy() & zero).sum())
            out.loc[zero, col] = pd.NA
    out[COLUMN] = pd.array(marker, dtype='string')
    bad = sorted(set(out[COLUMN].dropna()) - set(RESPONSES))
    if bad or len(out) != len(rows):
        raise SaleResponseError(f'serve: outside the vocabulary or a row added: {bad}')

    reached = flat[has_key].drop_duplicates()
    unreached = ans.merge(reached.assign(_row=True), on=on, how='left')
    unreached = unreached[unreached['_row'].isna()]
    farm = (np.asarray(out.index.get_level_values('plot_id') if 'plot_id' in names
                       else out['plot_id'] if 'plot_id' in out.columns
                       else np.full(n, None), dtype=object) == 'Farm-level')
    report = {
        'rows': int(n),
        'rows_by_response': {str(k): int(c) for k, c in
                             out[COLUMN].value_counts(dropna=False).items()},
        'answers': int(len(ans)),
        'answers_by_response': {str(k): int(c) for k, c in ans['_response'].value_counts().items()},
        'answers_without_row': {str(k): int(c) for k, c in
                                unreached['_response'].value_counts().items()},
        'gate_no_rows': int(zero.sum()),
        'gate_no_unfinished_rows': int((zero & is_(GATE_NO_UNFINISHED)).sum()),
        'gate_no_rows_farm_level': int((zero & farm).sum()),
        'no_beside_amount_rows': int((said_no & recorded).sum()),
        'cleared': cleared,
    }
    return out, report


def unknown_sale_rules(rows, *, value_col='Value_sold'):
    """The rule by which each row holds a sale of unknown size, or None: an object array.

    The names are :data:`UNKNOWN_RULES`; a row takes the first that applies, and
    none applies to a row with a receipt.  A ``gate-no-harvest-unfinished`` row is
    a 0 and a ``blank`` with no positive harvest says nothing: neither is one.
    ``rows`` carries its keys as index levels (``t``, ``i``, the crop as ``j`` or
    ``crop``, ``country`` if pooled); :data:`UNKNOWN_NO_RECORD` is judged per
    household and crop and is skipped on a frame with no crop level.  All None on
    a frame without ``Sale_response``.
    """
    n = len(rows)
    out = np.full(n, None, dtype=object)
    if COLUMN not in rows.columns or value_col not in rows.columns or not n:
        return out
    response = rows[COLUMN].astype('string').to_numpy(dtype=object, na_value=None)
    no_receipt = np.isnan(_floats(rows[value_col].to_numpy(dtype=object, na_value=np.nan), n))

    def number(col):
        if col not in rows.columns:
            return np.full(n, np.nan)
        return _floats(rows[col].to_numpy(dtype=object, na_value=np.nan), n)

    is_ = lambda *rs: np.array([x in rs for x in response], dtype=bool)  # noqa: E731
    harvested = np.nan_to_num(number('Quantity')) > 0
    sold = number('Quantity_sold')

    names = [x for x in (rows.index.names or []) if x is not None]
    level = lambda c: pd.Series(np.asarray(rows.index.get_level_values(c), dtype=object))  # noqa: E731
    wave = [c for c in ('country', 't') if c in names]
    crop = next((c for c in ('j', 'crop') if c in names), None)
    # Every rule applies only in a country and wave where some row carries a marker:
    # a country that does not serve the column is summed as before, pooled or not.
    marked = pd.Series(~is_(None))
    serves = (marked.groupby([level(c).astype('string').fillna('\x00') for c in wave], sort=False)
              .transform('any').to_numpy(dtype=bool) if wave else np.full(n, bool(marked.any())))
    no_record = np.zeros(n, dtype=bool)
    if crop is not None and 'i' in names:
        keys = [level(c).astype('string').fillna('\x00') for c in wave + ['i', crop]]
        amount = pd.Series(is_(REPORTED, CONTRADICTS_GATE))     # a zero from a No is no amount
        crop_has = amount.groupby(keys, sort=False).transform('any').to_numpy(dtype=bool)
        no_record = harvested & is_(None) & ~crop_has

    tests = {
        UNKNOWN_YES_BLANK: is_(GATE_YES_BLANK),
        UNKNOWN_BLANK_HARVEST: is_(BLANK) & harvested,
        UNKNOWN_CODED_AMOUNT: is_(CODED),
        UNKNOWN_QUANTITY: np.nan_to_num(sold) > 0,
        UNKNOWN_NO_RECORD: no_record,
        UNKNOWN_UNSERVED: (_mask(rows[UNSERVED_SALE_COLUMN].to_numpy(dtype=object, na_value=None), n)
                           if UNSERVED_SALE_COLUMN in rows.columns else np.zeros(n, dtype=bool)),
    }
    for rule in reversed(UNKNOWN_RULES):
        out[tests[rule] & no_receipt & serves] = rule
    return out


def unknown_sale(rows, *, value_col='Value_sold'):
    """True on a row holding a sale of unknown size, aligned by position
    (:func:`unknown_sale_rules` names the rule)."""
    return np.array([r is not None for r in unknown_sale_rules(rows, value_col=value_col)],
                    dtype=bool)


def _revenue_inputs(key, wave, country):
    from . import missing_codes
    from .country import Country
    from .derivations import framework_records
    from .transformations import gross_crop_revenue

    frames = {}
    for c in ([country] if country else framework_records()[key]['countries']):
        # The inputs are SERVED rows; ``derivation_inputs`` calls this inside
        # ``missing_codes.native()``, so the read is made decoded again.
        with missing_codes.decoded():
            rows = Country(c).crop_production(waves=None if wave is None else [wave])
        revenue = gross_crop_revenue(rows)
        by = list(revenue.index.names)
        household = pd.MultiIndex.from_arrays([rows.index.get_level_values(x) for x in by], names=by)
        rule = unknown_sale_rules(rows)
        if key == LOWER_BOUND_KEY:      # only the rules that make a lower bound
            rule = np.array([r if r in LOWER_BOUND_RULES else None for r in rule], dtype=object)
        unknown = np.array([r is not None for r in rule])
        receipt = pd.to_numeric(rows['Value_sold'], errors='coerce').notna().to_numpy()
        if key == LOWER_BOUND_KEY:
            chosen = revenue.index[revenue['Derivation'].eq(key).fillna(False).to_numpy(dtype=bool)]
        else:       # left out: holds an unknown sale and a receipt, and is not listed
            chosen = (household[unknown].unique().intersection(household[receipt].unique())
                      .difference(revenue.index))
        keep = household.isin(chosen) & (receipt | unknown)
        out = rows[keep].copy()
        out[UNKNOWN_SALE_COLUMN] = pd.array(rule[keep], dtype='string')
        frames[c] = out
    result = frames[country] if country else pd.concat(frames, names=['country'])
    result.attrs['id_converted'] = True
    return result


def lower_bound_inputs(wave=None, country=None) -> pd.DataFrame:
    """``inputs`` of :data:`LOWER_BOUND_KEY`: the served sale rows behind each lower bound.

    The served ``crop_production`` rows of every household whose
    ``gross_crop_revenue`` carries the key, limited to the rows that speak of a
    sale: those with a receipt (they are the sum) and those holding a sale of
    unknown size, named in ``Unknown_sale`` (NA on a row with a receipt).  The rows
    keep the served index, so they join to the revenue row on ``(t, i)``.  One
    country's rows, or every registered country's under a ``country`` level.
    """
    return _revenue_inputs(LOWER_BOUND_KEY, wave, country)


def omitted_inputs(wave=None, country=None) -> pd.DataFrame:
    """``inputs`` of :data:`OMITTED_KEY`: the served sale rows of each household left
    out of ``gross_crop_revenue`` because its receipts sum to 0 beside a sale of
    unknown size.  Same columns as :func:`lower_bound_inputs`."""
    return _revenue_inputs(OMITTED_KEY, wave, country)
