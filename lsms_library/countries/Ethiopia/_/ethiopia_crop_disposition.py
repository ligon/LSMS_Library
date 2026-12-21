"""Ethiopia ESS section 11 (CROP DISPOSITION) as ``crop_disposition`` (GH #2125).

One row per section 11 line (household x holder x crop) and per use the wave's form
asks of it (rulings @ligon 2026-12-21; design note ``SkunkWorks/crop_disposition.org``;
shared code ``lsms_library/crop_disposition.py``).  The country ``mapping.py`` binds
:func:`crop_disposition` as the df_edit hook of every wave's ``crop_disposition``
block; it reads the wave's ``sect11_ph`` file itself and ignores the grabbed frame
beyond its ``t``.

What each wave asks (post-harvest questionnaires, each wave's ``Documentation/``):

| use                | W1 2011-12  | W2 2013-14   | W3 2015-16   | W4/W5         |
|--------------------+-------------+--------------+--------------+---------------|
| sold (gate Q1/Q7)  | Q3 kg + g   | Q3 kg + g    | Q3 qty, unit | Q11 qty, unit |
| consumed           | not asked   | Q10a         | Q10a         | Q18           |
| given              | Q10 kg + g  | Q10          | Q10          | not asked     |
| input_repayment    | Q11 kg + g  | Q11          | Q11          | not asked     |
| paid_in_kind       | not asked   | not asked    | not asked    | Q19           |
| animal_feed        | Q12 kg + g  | Q12          | Q12          | not asked     |
| processed_for_sale | Q13 kg + g  | not asked    | not asked    | not asked     |
| seed               | Q14 kg + g  | Q14          | Q14          | not asked     |
| other              | not asked   | not asked    | not asked    | Q20           |
| lost               | Q15 kg+g, % | Q15, %       | Q15, %       | Q21, %        |
| stored (gate Q17/Q23) | Q19 kg + g | Q19 kg + g | Q19 qty, unit | Q25 qty, unit |

- ``given`` is W1-W3 Q10, "given out as gifts or reimbursements for land, labour?
  EXCLUDE REIMBURSEMENTS FOR INPUTS": one token, in-kind payments included (ruling
  2026-12-21).  ``input_repayment`` is Q11, the inputs-on-credit reimbursements.
- W4/W5 regroup: Q19 is in-kind reimbursement for land, labour OR inputs, with no
  gifts (``paid_in_kind``); Q20 is "other purposes (such as animal feed, seed, as
  gift, etc.)" (``other``).  Neither is re-cut into the W1-W3 tokens.
- W2 and W3 ask what "was (or will be)" given, consumed or fed: those uses include
  planned dispositions.  W1 and W4/W5 ask what was.
- W1 asks every amount in kilos plus grams, W2 the sale and the stock: ``Quantity``
  is the kilo part with ``u = 'Kg'`` (``u_source = 'instrument'``), ``Quantity_g``
  the gram part, never added.  W2's other uses record quantity, unit and the
  enumerator's kilograms (``Quantity_kg``, as recorded).
- Only the sale and the stock are gated; every other question records a zero.
- A loss can be recorded as a quantity or as a percentage (``Percent``).
- ``Value`` is the sale's Birr (W1 ``ph_s11q04_a``; its decimal ``_b`` is not served,
  as ``crop_production`` does not serve it).

Keys: ``i`` the wave's household id (W2/W3 ``household_id2``), ``j`` the crop through
the wave's crop table (a code the table lacks passes as the code, a blank code is
``unknown_crop``), ``production_obs`` ``reported:s11:<holder>:<code>`` -- the
coordinate ``crop_production`` gives a Farm-level section 11 sale -- with
``:<line>`` appended where (household, holder, code) repeats: the wave's line id
(W4/W5 ``harvestedcrop_id``, W3 ``obs``) where it tells the repeats apart, else
``#<k>``, the line's order among its repeats in the file (W2 always; W3's ``obs``
repeats within a key).
"""
from pathlib import Path

import numpy as np
import pandas as pd

import lsms_library.crop_disposition as _cd


class EthiopiaCropDispositionError(Exception):
    """A section 11 file does not have the shape this module reads (GH #2125)."""


_KG = 'Kg'


def _u(use, stem, qty, *, unit=None, kg=None, g=None, pct=None, gate=None, value=None,
       other=None):
    return dict(use=use, stem=stem, qty=qty, unit=unit, kg=kg, g=g, pct=pct, gate=gate,
                value=value, other=other)


def _kg_g(use, stem, *, pct=None, gate=None, value=None):
    """A W1-style kilo + gram question: ``<stem>_a`` kilos, ``<stem>_b`` grams."""
    return _u(use, stem, f'{stem}_a', g=f'{stem}_b', pct=pct, gate=gate, value=value)


def _w23(use, stem, *, kg=False, pct=False):
    return _u(use, stem, f'{stem}_1', unit=f'{stem}_2', kg=f'{stem}_3' if kg else None,
              pct=f'{stem}_4' if pct else None)


def _w45(use, stem, *, pct=False):
    return _u(use, stem, f'{stem}a1', unit=f'{stem}a2', other=f'{stem}a2_os',
              pct=f'{stem}a3' if pct else None)


WAVES = {
    '2011-12': dict(
        file='sect11_ph_w1.dta', hh='household_id', code='crop_code', yes='Yes', no='No',
        line=None,
        uses=(_kg_g('sold', 'ph_s11q03', gate='ph_s11q01', value='ph_s11q04_a'),
              _kg_g('given', 'ph_s11q10'),
              _kg_g('input_repayment', 'ph_s11q11'),
              _kg_g('animal_feed', 'ph_s11q12'),
              _kg_g('processed_for_sale', 'ph_s11q13'),
              _kg_g('seed', 'ph_s11q14'),
              _kg_g('lost', 'ph_s11q15', pct='ph_s11q15_c'),
              _kg_g('stored', 'ph_s11q19', gate='ph_s11q17'))),
    '2013-14': dict(
        file='sect11_ph_w2.dta', hh='household_id2', code='crop_code', yes='Yes', no='No',
        line=None,
        uses=(_kg_g('sold', 'ph_s11q03', gate='ph_s11q01', value='ph_s11q04'),
              _w23('consumed', 'ph_s11q10a', kg=True),
              _w23('given', 'ph_s11q10', kg=True),
              _w23('input_repayment', 'ph_s11q11', kg=True),
              _w23('animal_feed', 'ph_s11q12', kg=True),
              _w23('seed', 'ph_s11q14', kg=True),
              _w23('lost', 'ph_s11q15', kg=True, pct=True),
              _kg_g('stored', 'ph_s11q19', gate='ph_s11q17'))),
    '2015-16': dict(
        file='sect11_ph_w3.dta', hh='household_id2', code='crop_code', yes='Yes', no='No',
        line='obs',
        uses=(_u('sold', 'ph_s11q03', 'ph_s11q03_a', unit='ph_s11q03_b', gate='ph_s11q01',
                 value='ph_s11q04'),
              _w23('consumed', 'ph_s11q10a'),
              _w23('given', 'ph_s11q10'),
              _w23('input_repayment', 'ph_s11q11'),
              _w23('animal_feed', 'ph_s11q12'),
              _w23('seed', 'ph_s11q14'),
              _w23('lost', 'ph_s11q15', pct=True),
              _u('stored', 'ph_s11q19', 'ph_s11q19_a', unit='ph_s11q19_b', gate='ph_s11q17'))),
}
for _w, _code in (('2018-19', 's11q01'), ('2021-22', 's11q01b')):
    WAVES[_w] = dict(
        file=f'sect11_ph_w{4 if _w == "2018-19" else 5}.dta', hh='household_id', code=_code,
        yes='1. YES', no='2. NO', line='harvestedcrop_id',
        uses=(_u('sold', 's11q11', 's11q11a', unit='s11q11b', other='s11q11b_os',
                 gate='s11q07', value='s11q12'),
              _w45('consumed', 's11q18'),
              _w45('paid_in_kind', 's11q19'),
              _w45('other', 's11q20'),
              _w45('lost', 's11q21', pct=True),
              _u('stored', 's11q25', 's11q25', unit='s11q25a', other='s11q25a_os',
                 gate='s11q23')))

INDEX = ['t', 'i', 'j', 'production_obs', 'use']
UNKNOWN_CROP = 'unknown_crop'


def _ethiopia():
    from lsms_library import local_tools as tools
    return tools.get_formatting_functions(Path(__file__).with_name('ethiopia.py'),
                                          '_ethiopia_crop_disposition_helpers')


def _floats(frame, col):
    if col is None:
        return None
    return pd.to_numeric(frame[col], errors='coerce').astype('float64').to_numpy()


def _native(lab, col, other):
    """The unit label as recorded, with the "Other (Specify)" text appended."""
    s = lab[col].astype('string').str.strip()
    if other and other in lab.columns:
        o = lab[other].astype('string').str.strip()
        o = o.where(o.notna() & o.ne(''))
        s = s.where(o.isna(), s.fillna('') + ': ' + o)
    return s


def _keys(t, spec, lab, num, helpers):
    from lsms_library.local_tools import format_id
    hh = num[spec['hh']].apply(format_id).astype('string')
    holder = num['holder_id'].apply(format_id).astype('string')
    if hh.isna().any() or holder.isna().any():
        raise EthiopiaCropDispositionError(f'Ethiopia {t} section 11: a line with no '
                                           f'household or holder id')
    code = pd.to_numeric(num[spec['code']], errors='coerce').astype('Int64')
    crop_map = helpers['_eth_crop_label_map_for_wave'](t)
    label = code.map(lambda c: crop_map.get(int(c)) if pd.notna(c) else None).astype('string')
    j = label.where(label.notna(), code.astype('string')).fillna(UNKNOWN_CROP)
    token = code.astype('string').fillna('unknown')
    obs = 'reported:s11:' + holder + ':' + token
    repeated = pd.DataFrame({'hh': hh, 'obs': obs}).duplicated(keep=False).to_numpy()
    if repeated.any():
        # The wave's line id where it tells the repeats apart, else '#<k>', the
        # line's order among its repeats in the file.
        order = '#' + (pd.Series(1, index=num.index).groupby([hh, obs]).cumsum()
                       .astype('string'))
        suffix = order
        if spec['line']:
            line = num[spec['line']].apply(format_id).astype('string')
            clash = (pd.DataFrame({'hh': hh, 'obs': obs + ':' + line.fillna('')})
                     .duplicated(keep=False) | line.isna())
            suffix = line.where(~clash, order)
        obs = obs.where(~repeated, obs + ':' + suffix)
    return pd.DataFrame({'t': t, 'i': hh.to_numpy(), 'j': j.to_numpy(),
                         'production_obs': obs.to_numpy()}), int(repeated.sum())


def _answers(spec, lab, num, helpers):
    clean = helpers['_clean_unit_label']
    yes_no = lambda col: _cd.yes_no(lab[col], spec['yes'], spec['no'])
    out = []
    for u in spec['uses']:
        q = _floats(num, u['qty'])
        g = _floats(num, u['g'])
        if u['unit']:
            native = _native(lab, u['unit'], u['other'])
            unit = clean(lab[u['unit']].astype('string')).to_numpy()
            unit_source = _cd.U_RECORDED
        else:
            # The question fixes kilos (W1; W2's sale and stock).
            recorded = ~np.isnan(q) | (~np.isnan(g) if g is not None else False)
            unit = np.where(recorded, _KG, None)
            native = pd.Series(np.where(recorded, 'Kilo', None), dtype='string')
            unit_source = _cd.U_INSTRUMENT
        out.append(_cd.UseAnswers(
            use=u['use'], source_variable=u['stem'], quantity=q,
            gate=yes_no(u['gate']) if u['gate'] else None,
            unit=unit, unit_native=native.to_numpy(), unit_source=unit_source,
            quantity_kg=_floats(num, u['kg']), quantity_g=g,
            value=_floats(num, u['value']), percent=_floats(num, u['pct'])))
    return out


def build(t, n_rows=None):
    """The ``crop_disposition`` frame of wave ``t``, indexed :data:`INDEX`.

    ``n_rows``, where given, is the row count of the YAML read of the same file: the
    hook checks it read the file the block declares, row for row."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    if t not in WAVES:
        raise EthiopiaCropDispositionError(f'Ethiopia crop_disposition: no section 11 '
                                           f'reading for wave {t!r}')
    spec = WAVES[t]
    path = str(countries_root() / 'Ethiopia' / t / 'Data' / spec['file'])
    num = get_dataframe(path, convert_categoricals=False)
    lab = get_dataframe(path, convert_categoricals=True)
    if len(num) != len(lab):
        raise EthiopiaCropDispositionError(f'Ethiopia {t}: labelled and numeric reads differ')
    if n_rows is not None and n_rows != len(num):
        raise EthiopiaCropDispositionError(f'Ethiopia {t} crop_disposition: section 11 read '
                                           f'{len(num)} rows, the YAML block {n_rows}')
    num = num.reset_index(drop=True)
    lab = lab.reset_index(drop=True)
    helpers = _ethiopia()
    keys, n_repeated = _keys(t, spec, lab, num, helpers)
    df = _cd.assemble(keys, _answers(spec, lab, num, helpers), INDEX)
    df.attrs['repeated_lines'] = n_repeated
    return df


def crop_disposition(df):
    """df_edit hook: the wave's section 11 uses (the grabbed frame gives ``t``)."""
    t = df.index.get_level_values('t') if 't' in df.index.names else df['t']
    waves = sorted(set(pd.Series(t).astype(str)))
    if len(waves) != 1:
        raise EthiopiaCropDispositionError(f'Ethiopia crop_disposition: one wave per '
                                           f'frame, got {waves}')
    return build(waves[0], n_rows=len(df))
