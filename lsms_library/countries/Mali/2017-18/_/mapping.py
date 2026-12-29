# Formatting Functions for Mali 2017-18
from pathlib import Path as _Path

import numpy as _np
import pandas as pd
from lsms_library.local_tools import format_id, get_formatting_functions as _get_formatting_functions

# Bind the helper to this config tree by its exact path, as Burkina Faso 2014 does.
_eaci17_i = _get_formatting_functions(
    _Path(__file__).resolve().parents[2] / '_' / 'mali.py',
    '_mali_eaci_namespace')['eaci17_i']


def i(value):
    '''2017-18 household id, NAMESPACED: ``'EACI17_' + grappe + '0' + exploitation``.

    GH #1494.  Overrides the country ``i`` for every YAML table of this wave.
    See ``mali.EACI17_PREFIX``.
    '''
    return _eaci17_i(value)


def strata(value):
    return format_id(value)


# GH #2211. Separate file markers so a blank row retains its provenance.
import lsms_library.farm_participation as _fp  # noqa: E402
import lsms_library._participation_files as _fp_files  # noqa: E402

_FP_COVER1 = 'eaci17_s00p1'
_FP_COVER2 = 'eaci17_s00p2'
_FP_FISHING2 = 'eaci17_s06ap2'
_FP_COPIES = 'eaci17_s07c2p2'
_FP_FIELDS = {
    _FP_COVER1: ('s0q09', 's11bq00'),
    _FP_COVER2: ('s0q09', 's8aq00'),
    _FP_FISHING2: ('s6aq01',),
    _FP_COPIES: ('resultat_iview', 's11bq00_exploite_ldp1', 's07cq00_exploite', 's8aq00'),
}


def _fp_cover1(value):
    return _FP_COVER1


def _fp_cover2(value):
    return _FP_COVER2


def _fp_fishing2(value):
    return _FP_FISHING2


def _fp_copies(value):
    return _FP_COPIES


def _check_fp_copies(screens):
    """Verify the parcel extract's repeated answers against both covers."""
    copies = screens[_FP_COPIES]
    frame = copies.frame
    # The loaded P1 crop gate is carried a second time on the same record.
    # Check the blank positions too. Neither copy is another interview.
    crop = 's11bq00_exploite_ldp1'
    if not frame[crop].equals(frame['s07cq00_exploite']):
        raise ValueError('Mali 2017-18 farm_participation: the crop copies differ')
    grouped = frame.groupby(level='i')[[crop, 's8aq00']]
    if grouped.nunique().gt(1).any().any():
        raise ValueError('Mali 2017-18 farm_participation: inconsistent parcel copies')
    once = _fp.Screen(copies.name, grouped.first(), copies.labels)
    _fp.assert_copies_equal(screens[_FP_COVER1], once, [('s11bq00', crop)], blank_ok=True)
    _fp.assert_copies_equal(screens[_FP_COVER2], once, [('s8aq00', 's8aq00')], blank_ok=True)
    outside = ~frame.index.isin(screens[_FP_COVER1].frame.index)
    if not frame.loc[outside, 'resultat_iview'].isin([1, 2]).all():
        raise ValueError('Mali 2017-18 farm_participation: review outside interviews')


def farm_participation(df):
    """EAC-I 2017–18. Use the parcel copies for the eight outside households."""
    country = _Path(__file__).resolve().parents[2]
    wave = '2017-18'
    screens = _fp_files.passage_screens(df, wave, country, _FP_FIELDS, _FP_COVER1, _FP_COVER2)
    for name in (_FP_COVER1, _FP_COVER2):
        if not screens[name].frame['s0q09'].isin([1, 2]).all():
            raise ValueError('Mali 2017-18 farm_participation: review passage interview results')
    _check_fp_copies(screens)
    for name in (_FP_COVER2, _FP_COPIES):
        screens[name] = _fp_files.livestock_labels(screens[name], 's8aq00')
    questions = [
        _fp.Question('crops', 'current', 'cover', (
            _fp.Source(_FP_COVER1, 's11bq00', absent=()),
            _fp.Source(_FP_COPIES, 's11bq00_exploite_ldp1', absent=(), blank='unobserved'),
        )),
        # Q8A.00 is released in the second cover file but asked in the module.
        _fp.Question('livestock', 'current', 'agriculture-module', (
            _fp.Source(_FP_COVER2, 's8aq00', absent=()),
            _fp.Source(_FP_COPIES, 's8aq00', absent=(), blank='unobserved'),
        ), visit=2),
        _fp.Question('fishing', '12_months', 'agriculture-module', (
            _fp.Source(_FP_FISHING2, 's6aq01', absent=(), blank='unobserved'),
        ), visit=2),
    ]
    spine = screens[_FP_COVER1].frame.index
    result, counts = _fp.build(wave, spine, screens, questions)
    _fp.check_spine(wave, counts, 0, _fp.load_spine(country))
    return result


# ---------------------------------------------------------------------------
# GH #1482 (Mali half), ruling @ligon 2026-12-11 "A6 c": the Tonne-coded
# Q7D.26 fertilizer rows of plot_inputs
# ---------------------------------------------------------------------------
#
# Q7D.26 (eaci17_s07dp2.dta, s7dq26{a,b,c,d}{1,2}) records the quantity of
# urea, DAP, NPK and other inorganic fertilizer used on a parcel, with unit
# card 1 Kilogramme / 2 Tonne / 3 Sac / 4 Autre.  86 positive answers are
# coded Tonne, and they are not uniformly tonnes: read as recorded they are
# 3,127 t of the wave's 3,258 t of kg-convertible fertilizer.  The ruling
# applies to those rows only, in this order:
#
# 1. RECONCILE (TONNE_REUNITED_KEY).  The household's own section 7B asks the
#    quantity of each input type it used (7B.03, s7bq03a/b) and bought (7B.09,
#    s7bq09a/b).  Where the household's Q7D.26 sum for the product, read in the
#    7B anchor's unit, equals that anchor EXACTLY, the Tonne-coded rows of the
#    household x product are served in the anchor's unit.  The value is
#    unchanged.  22 rows: 13 Sac, 9 Kg.
# 2. WITHHOLD (TONNE_WITHHELD_KEY).  A remaining Tonne-coded row whose dose
#    read as tonnes, Quantity x 1000 / parcel ha, exceeds the 99th percentile
#    of the same wave's Kilogramme-coded rows' dose on their own parcels is
#    served with Quantity NA.  48 rows.
# 3. The rest (16 rows) are served as recorded, Tonne.
#
# Both rules run on the FINALISED frame, after plot_inputs_finalize's
# duplicate collapse: a Quantity withheld before it would leave a row with no
# content, which the finalizer drops.  Mali/_/CONTENTS.org, "2026-12-11 --
# plot_inputs: the Tonne-coded Q7D.26 rows (GH #1482)".
TONNE_REUNITED_KEY = 'Mali::plot_inputs::tonne-code-reunited'
TONNE_WITHHELD_KEY = 'Mali::plot_inputs::tonne-code-withheld'
_TONNE_WAVE = '2017-18'
#: mali.CROP_NA; the wave script asserts the two agree.
_CROP_NA = '(not crop-specific)'
#: The Q7D.26 quantity / unit pair of each inorganic slot, keyed by the
#: harmonize_input Code the wave script gives the slot.
_Q7D26 = {'urea': ('s7dq26a1', 's7dq26a2'), 'dap': ('s7dq26b1', 's7dq26b2'),
          'npk': ('s7dq26c1', 's7dq26c2'), 'other_inorganic': ('s7dq26d1', 's7dq26d2')}
_Q7D26_COLUMNS = [c for pair in _Q7D26.values() for c in pair]
#: The Q7D.26 card's own labels for the two units a reconciled row can take.
_Q7D26_LABEL = {'kg': 'Kilogramme', 'sac': 'Sac'}
_RECORD_KEY = ['grappe', 'exploitation', 's7dq01', 's7dq02']
_HH_SLOT = ['grappe', 'exploitation', 'input']


class _TonneCodeRuleError(Exception):
    """The GH #1482 rule cannot be applied as ruled.

    A selected Q7D.26 answer is not exactly one served row with its recorded
    Tonne quantity, so changing that row would change another answer.
    Subclasses ``Exception``: it must not read as a failed build (GH #1546).
    """


def _tonne_num(s):
    if isinstance(s.dtype, pd.CategoricalDtype):
        s = s.astype(object)
    return pd.to_numeric(s, errors='coerce')


def _tonne_lab(s):
    return s.astype('string').str.strip().fillna('')


def _q7d26_unit(labels):
    """The Q7D.26 unit card: 'kg' / 't' / 'sac' / 'autre', else 'none'."""
    t = _tonne_lab(labels)
    return pd.Series(_np.select(
        [t.str.startswith('Kilo'), t.str.startswith('Tonne'),
         t.str.startswith('Sac'), t.str.startswith('Autre')],
        ['kg', 't', 'sac', 'autre'], default='none'), index=t.index)


def _s7b_unit(labels):
    """The 7B unit card: 'g' / 'kg' / 't' / 'sac', '' if blank, else 'other'."""
    t = _tonne_lab(labels)
    return pd.Series(_np.select(
        [t.str.startswith('Gramme'), t.str.startswith('Kilo'), t.str.startswith('Tonne'),
         t.str.startswith('Sac'), t.eq('')],
        ['g', 'kg', 't', 'sac', ''], default='other'), index=t.index)


def _s7b_type(label):
    """The Q7B purchase and gift type, also used to recover the original lines."""
    s = str(label)
    if 'Urée' in s:
        return 'urea'
    if 'DAP' in s:
        return 'dap'
    if 'NPK' in s:
        return 'npk'
    # Only the full Q7B titles identify the two products (GH #2286).
    if s == 'Engrais inorganiques - Complexe céréale':
        return 'complexe_cereale'
    if s == 'Engrais inorganiques - Complexe coton':
        return 'complexe_coton'
    if s.startswith('Engrais inorganiques') or s.startswith('Autres engrais inorganiques'):
        return 'other_inorganic'
    if 'Fumure' in s:
        return 'manure'
    if 'Compost' in s:
        return 'compost'
    if s.startswith('Engrais organiques'):
        return 'other_organic'
    if 'Pesticides' in s:
        return 'pesticide'
    if 'Fongicides' in s:
        return 'fungicide'
    if 'Herbicides' in s:
        return 'herbicide'
    if 'phytosanitaires' in s:
        return 'other_phytosanitary'
    return pd.NA


def _s7b_slot(labels):
    """The #1482 comparison slot for a 7B type, '' for none.

    The historical NPK anchor includes NPK 15/15/15 and both Complexes.
    Of 675 households with positive plot NPK, 314 reported using a Complexe
    (Q02) and 119 buying one (Q08, GH #1956). Neither answer identifies
    the product on a plot. Q7D.26 has no Complexe slot.
    """
    t = _tonne_lab(labels)
    has = lambda s: t.str.contains(s, regex=False)
    return pd.Series(_np.select(
        [has('Urée'), has('DAP'), has('NPK') | has('céréale') | has('coton'),
         has('PNT') | has('KCL') | has('Nieleni') | t.str.startswith('Autres engrais inorganiques')],
        ['urea', 'dap', 'npk', 'other_inorganic'], default=''), index=t.index)


def _q7d26_records(s7d):
    """One row per s7d record and inorganic slot (slot-major, file order).

    ``q`` is the released quantity (the EACI missing codes are NOT masked
    here: the identity test and the dose reference read the file as
    released), ``unit`` the Q7D.26 card code, ``row`` the s7d row label.
    """
    key = {c: _tonne_num(s7d[c]).astype('Int64') for c in _RECORD_KEY}
    out = []
    for code, (qc, uc) in _Q7D26.items():
        out.append(pd.DataFrame({
            'row': s7d.index.to_numpy(), **{c: v.array for c, v in key.items()},
            'input': code, 'q': _tonne_num(s7d[qc]).astype(float).to_numpy(),
            'unit': _q7d26_unit(s7d[uc]).to_numpy()}))
    return pd.concat(out, ignore_index=True)


def _s7b_anchors(s7b):
    """The 7B anchors per household x Q7D.26 slot.

    ``used_q`` / ``bought_q``: the sum of s7bq03a / s7bq09a over the slot's
    input types where positive; ``used_units`` / ``bought_units``: the sorted
    distinct 7B unit codes of those answers, comma-joined.  Neither the use
    (s7bq02) nor the purchase (s7bq08) answer gates them.
    """
    d = pd.DataFrame({c: _tonne_num(s7b[c]).astype('Int64') for c in ('grappe', 'exploitation')})
    d['input'] = _s7b_slot(s7b['s7bq01'])
    d['q3'] = _tonne_num(s7b['s7bq03a']).astype(float)
    d['u3'] = _s7b_unit(s7b['s7bq03b'])
    d['q9'] = _tonne_num(s7b['s7bq09a']).astype(float)
    d['u9'] = _s7b_unit(s7b['s7bq09b'])
    d = d[d['input'] != '']
    units = lambda s: ','.join(sorted(set(s)))
    used = (d[d['q3'] > 0].groupby(_HH_SLOT)
            .agg(used_q=('q3', 'sum'), used_units=('u3', units)))
    bought = (d[d['q9'] > 0].groupby(_HH_SLOT)
              .agg(bought_q=('q9', 'sum'), bought_units=('u9', units)))
    return used.join(bought, how='outer')


def _q7d26_sums(records):
    """The household's positive Q7D.26 answers per slot, summed by unit card."""
    pos = records[records['q'] > 0]
    sums = (pos[pos['unit'].isin(['kg', 'sac', 't'])]
            .pivot_table(index=_HH_SLOT, columns='unit', values='q', aggfunc='sum'))
    sums = sums.reindex(columns=['kg', 'sac', 't']).fillna(0.0)
    return sums.rename(columns={'kg': 'kg_sum', 'sac': 'sac_sum', 't': 't_sum'})


def _exact_identity(sums, q, units):
    """The anchor unit ('kg' / 'sac' / 't') whose exact identity holds, else NA."""
    single = units.isin(['kg', 'sac', 't']) & (q > 0)
    same = lambda a, b: _np.isclose(a, b, rtol=0, atol=1e-6)
    kg, sac, t = sums['kg_sum'], sums['sac_sum'], sums['t_sum']
    hit = pd.Series(pd.NA, index=sums.index, dtype='string')
    hit[single & units.eq('sac') & kg.eq(0) & same(t + sac, q)] = 'sac'
    hit[single & units.eq('kg') & sac.eq(0) & same(t + kg, q)] = 'kg'
    hit[single & units.eq('t') & kg.eq(0) & sac.eq(0) & same(t, q)] = 't'
    return hit


def derive_tonne_code_reunited(records, anchors):
    """``Mali::plot_inputs::tonne-code-reunited``: the exact-identity test.

    ``records`` is :func:`_q7d26_records`' frame, ``anchors``
    :func:`_s7b_anchors`'.  Returns, aligned to ``records``, the 7B anchor unit
    ('kg', 'sac' or 't') of every positive Tonne-coded answer whose household x
    product passes, NA elsewhere.  A household x product passes when its
    Q7D.26 answers -- Tonne-coded ones read in the anchor's unit -- sum EXACTLY
    to its 7B.03 used quantity or 7B.09 bought quantity, in that answer's one
    unit: a Sac anchor needs no Kg answer and Tonne + Sac = the anchor; a Kg
    anchor needs no Sac answer and Tonne + Kg = the anchor; a Tonne anchor
    needs neither and Tonne = the anchor.  Used and bought may each pass or
    not; where both pass in different units the test fails (no row here).
    The served value is unchanged; only the unit is the anchor's.  A 't'
    result confirms the record (no row in this release).
    """
    sums = _q7d26_sums(records)
    g = sums.join(anchors, how='left')
    used = _exact_identity(g, g['used_q'], g['used_units'])
    bought = _exact_identity(g, g['bought_q'], g['bought_units'])
    agree = used.isna() | bought.isna() | used.eq(bought).fillna(False)
    passed = used.fillna(bought).where(agree)
    at = pd.MultiIndex.from_frame(records[_HH_SLOT])
    out = pd.Series(passed.reindex(at).to_numpy(), index=records.index, dtype='string')
    tonne = records['unit'].eq('t') & (records['q'] > 0)
    return out.where(tonne)


def _parcel_area(s7c1, s11b):
    """Parcel area in hectares per (grappe, exploitation, s7dq01, s7dq02).

    The 2017-18 passage-2 parcel roster s07c1p2: the GPS measure s7c1q07 where
    positive, else the farmer's estimate s7c1q11a in its unit s7c1q11b
    (Hectare x 1, Metre carre x 1e-4); a parcel s07c1p2 does not measure falls
    back to the passage-1 roster s11bp1 (s11bq07, s11bq11a/b) the same way.
    The first answer per parcel is kept.  ``area_source`` is 'gps' or 'farmer',
    ``area_file`` the roster.
    """
    def one(d, field, parcel, gps, est, est_unit, name):
        a = pd.DataFrame({'grappe': _tonne_num(d['grappe']).astype('Int64'),
                          'exploitation': _tonne_num(d['exploitation']).astype('Int64'),
                          's7dq01': _tonne_num(d[field]).astype('Int64'),
                          's7dq02': _tonne_num(d[parcel]).astype('Int64')})
        g = _tonne_num(d[gps]).astype(float)
        g = g.where(g > 0)
        u = _tonne_lab(d[est_unit])
        f = _tonne_num(d[est]).astype(float) * _np.where(
            u.str.startswith('Hect'), 1.0, _np.where(u.str.startswith('M'), 1e-4, _np.nan))
        f = f.where(f > 0)
        a['area'] = g.fillna(f)
        a['area_source'] = _np.where(g.notna(), 'gps', 'farmer')
        a['area_file'] = name
        return a[a['area'].notna()].drop_duplicates(_RECORD_KEY)
    return pd.concat([
        one(s7c1, 's7c1q01', 's7c1q02', 's7c1q07', 's7c1q11a', 's7c1q11b', 'eaci17_s07c1p2'),
        one(s11b, 's11bq01', 's11bq02', 's11bq07', 's11bq11a', 's11bq11b', 'eaci17_s11bp1'),
    ], ignore_index=True).drop_duplicates(_RECORD_KEY).reset_index(drop=True)


def _with_area(records, area):
    out = records.merge(area, on=_RECORD_KEY, how='left', validate='many_to_one')
    out.index = records.index
    return out


def _kg_dose_reference(records):
    """The p99 of the wave's Kilogramme-coded answers' dose, kg/ha, and its n."""
    kg = records[records['unit'].eq('kg') & (records['q'] > 0) & records['area'].notna()]
    return float((kg['q'] / kg['area']).quantile(0.99)), int(len(kg))


def derive_tonne_code_withheld(records, reunited):
    """``Mali::plot_inputs::tonne-code-withheld``: the dose rule.

    ``records`` is :func:`_q7d26_records`' frame with ``area`` (ha) joined,
    ``reunited`` :func:`derive_tonne_code_reunited`'s result.  Returns, aligned
    to ``records``, True on every positive Tonne-coded answer the exact
    identity did not settle whose dose read as tonnes, ``q`` x 1000 / ``area``,
    exceeds the 99th percentile of the dose of the same wave's positive
    Kilogramme-coded answers on their own parcels (pandas' linear quantile,
    pooled over the four products); and that reference in kg/ha.  A row with
    no area has no dose and is not withheld (no row in this release).
    """
    threshold, _ = _kg_dose_reference(records)
    dose = records['q'] * 1000.0 / records['area']
    withheld = (records['unit'].eq('t') & (records['q'] > 0) & reunited.isna()
                & (dose > threshold).fillna(False))
    return withheld.astype(bool), threshold


def _tonne_served_index(records, wave=_TONNE_WAVE, *, farm=False):
    """The served (t, i, plot_id, input, crop) key of each record."""
    from lsms_library.local_tools import get_categorical_mapping as _get_categorical_mapping
    here = _Path(__file__).resolve().parent
    labels = _get_categorical_mapping(
        tablename='harmonize_input', idxvars='Code',
        dirs=[str(here), str(here.parents[1] / '_')], **{'Preferred Label': 'Preferred Label'})
    pairs = pd.MultiIndex.from_frame(records[['grappe', 'exploitation']])
    ids = {pair: _eaci17_i(pd.Series(list(pair), dtype=object)) for pair in pairs.unique()}
    plot = (pd.Series('Farm-level', index=records.index) if farm else
            records['s7dq01'].astype('string') + '_' + records['s7dq02'].astype('string'))
    return pd.MultiIndex.from_arrays(
        [[wave] * len(records), [ids[p] for p in pairs], plot.to_numpy(),
         records['input'].map(labels).to_numpy(), [_CROP_NA] * len(records)],
        names=['t', 'i', 'plot_id', 'input', 'crop'])


def _apply_tonne_code_rules(df, s7d, s7b, s7c1, s11b, served_unit):
    """Both rules on the finalised 2017-18 ``plot_inputs`` frame, stamped.

    ``served_unit`` maps 'kg' / 'sac' to the label this table serves for the
    Q7D.26 card's Kilogramme / Sac.  Every selected answer must be exactly one
    served row with its recorded quantity and unit Tonne, or
    :class:`_TonneCodeRuleError` is raised.
    """
    from lsms_library.derivations import union_keys as _union_keys
    records = _with_area(_q7d26_records(s7d), _parcel_area(s7c1, s11b))
    reunited = derive_tonne_code_reunited(records, _s7b_anchors(s7b))
    withheld, _ = derive_tonne_code_withheld(records, reunited)
    change = reunited.isin(['kg', 'sac']).fillna(False).astype(bool)
    rows = change | withheld
    if not rows.any():
        return df
    keys = _tonne_served_index(records)
    shared = keys.duplicated(keep=False)
    pos = df.index.get_indexer(keys[rows.to_numpy()])
    if (shared[rows.to_numpy()].any() or (pos < 0).any()
            or len(set(pos)) != len(pos)
            or not _np.allclose(df['Quantity'].to_numpy(dtype=float, na_value=_np.nan)[pos],
                                records.loc[rows, 'q'].to_numpy(), rtol=0, atol=0)
            or not df['u'].iloc[pos].eq('Tonne').all()):
        raise _TonneCodeRuleError(
            f'{int(rows.sum())} Tonne-coded Q7D.26 answers under {TONNE_REUNITED_KEY} / '
            f'{TONNE_WITHHELD_KEY} are not each one served Tonne row with the recorded '
            f'quantity')
    out = df.copy()
    sel = pd.Series(pos, index=records.index[rows.to_numpy()])
    deriv = (out['Derivation'].astype('string') if 'Derivation' in out.columns
             else pd.Series(pd.NA, index=out.index, dtype='string'))
    u = out['u'].astype('string')
    quantity = out['Quantity'].copy()
    for r, p in sel.items():
        if change[r]:
            u.iloc[p] = served_unit[reunited[r]]
            deriv.iloc[p] = _union_keys((deriv.iloc[p], TONNE_REUNITED_KEY))
        else:
            quantity.iloc[p] = _np.nan
            deriv.iloc[p] = _union_keys((deriv.iloc[p], TONNE_WITHHELD_KEY))
    out['u'] = u.astype(df['u'].dtype)
    out['Quantity'] = quantity
    out['Derivation'] = deriv
    return out


def _tonne_raw(wave, name):
    from lsms_library.local_tools import get_dataframe as _get_dataframe
    from lsms_library.paths import countries_root as _countries_root
    if wave != _TONNE_WAVE:
        raise ValueError(f'the GH #1482 rule covers {_TONNE_WAVE} only, not {wave!r}')
    return _get_dataframe(str(_countries_root() / 'Mali' / wave / 'Data' / name))


def _tonne_inputs(wave):
    s7d = _tonne_raw(wave, 'eaci17_s07dp2.dta')
    s7b = _tonne_raw(wave, 'eaci17_s07bp2.dta')
    s7c1 = _tonne_raw(wave, 'eaci17_s07c1p2.dta')
    s11b = _tonne_raw(wave, 'eaci17_s11bp1.dta')
    records = _with_area(_q7d26_records(s7d), _parcel_area(s7c1, s11b))
    anchors = _s7b_anchors(s7b)
    reunited = derive_tonne_code_reunited(records, anchors)
    withheld, threshold = derive_tonne_code_withheld(records, reunited)
    raw = s7d[_RECORD_KEY + _Q7D26_COLUMNS]
    frame = raw.loc[records['row']].reset_index(drop=True)
    frame.index = records.index
    return records, anchors, reunited, withheld, threshold, frame, s7c1, s11b


def inputs_tonne_code_reunited(wave=_TONNE_WAVE):
    """The registry ``inputs`` callable: one row per reconciled answer.

    Indexed as the served row is, ``(t, i, plot_id, input, crop)``.  Columns:
    the s7d record's own key and all eight Q7D.26 answers under their own names
    (the row's own pair is the ``input``'s); then the test's operands for the
    household x product: its positive Q7D.26 answers summed by unit card
    (``q7d26_kg_sum``, ``q7d26_sac_sum``, ``q7d26_tonne_sum``), and its 7B
    anchors (``s7bq03a_sum`` / ``s7bq03b_units``, ``s7bq09a_sum`` /
    ``s7bq09b_units``: s7bq03a / s7bq09a summed over the slot's input types,
    and their distinct unit codes), and ``anchor_unit``, the unit served.
    """
    records, anchors, reunited, _, _, frame, _, _ = _tonne_inputs(wave)
    rows = reunited.isin(['kg', 'sac']).fillna(False).astype(bool)
    at = pd.MultiIndex.from_frame(records.loc[rows, _HH_SLOT])
    sums = _q7d26_sums(records).reindex(at)
    anc = anchors.reindex(at)
    out = frame[rows].copy()
    out['q7d26_kg_sum'] = sums['kg_sum'].to_numpy()
    out['q7d26_sac_sum'] = sums['sac_sum'].to_numpy()
    out['q7d26_tonne_sum'] = sums['t_sum'].to_numpy()
    out['s7bq03a_sum'] = anc['used_q'].to_numpy()
    out['s7bq03b_units'] = anc['used_units'].to_numpy()
    out['s7bq09a_sum'] = anc['bought_q'].to_numpy()
    out['s7bq09b_units'] = anc['bought_units'].to_numpy()
    out['anchor_unit'] = reunited[rows].to_numpy()
    out.index = _tonne_served_index(records[rows], wave)
    return out


def inputs_tonne_code_withheld(wave=_TONNE_WAVE):
    """The registry ``inputs`` callable: one row per withheld answer.

    Indexed as the served row is, ``(t, i, plot_id, input, crop)``.  Columns:
    the s7d record's own key and all eight Q7D.26 answers under their own names
    (the withheld quantity is the ``input``'s own pair, as released); the
    parcel's area variables from both rosters under their own names
    (s7c1q07, s7c1q11a, s7c1q11b; s11bq07, s11bq11a, s11bq11b; first record of
    the parcel); ``area_ha``, ``area_source`` and ``area_file`` as the rule
    reads them; ``dose_kg_per_ha``, the dose read as tonnes; and
    ``threshold_kg_per_ha``, the wave's Kilogramme p99 it exceeds.
    """
    records, _, _, withheld, threshold, frame, s7c1, s11b = _tonne_inputs(wave)
    out = frame[withheld].copy()
    sub = records[withheld]
    _attach_parcel_operands(out, sub, s7c1, s11b)
    out['dose_kg_per_ha'] = (sub['q'] * 1000.0 / sub['area']).to_numpy()
    out['threshold_kg_per_ha'] = threshold
    out.index = _tonne_served_index(sub, wave)
    return out


def _attach_parcel_operands(out, sub, s7c1, s11b):
    """Add the original area answers used by the Q7D.26 dose checks."""
    for d, cols, field, parcel in (
            (s7c1, ['s7c1q07', 's7c1q11a', 's7c1q11b'], 's7c1q01', 's7c1q02'),
            (s11b, ['s11bq07', 's11bq11a', 's11bq11b'], 's11bq01', 's11bq02')):
        k = pd.DataFrame({'grappe': _tonne_num(d['grappe']).astype('Int64'),
                          'exploitation': _tonne_num(d['exploitation']).astype('Int64'),
                          's7dq01': _tonne_num(d[field]).astype('Int64'),
                          's7dq02': _tonne_num(d[parcel]).astype('Int64')})
        for c in cols:
            k[c] = d[c].array
        k = k.drop_duplicates(_RECORD_KEY)
        got = sub[_RECORD_KEY].merge(k, on=_RECORD_KEY, how='left', validate='many_to_one')
        for c in cols:
            out[c] = got[c].to_numpy()
    out['area_ha'] = sub['area'].to_numpy()
    out['area_source'] = sub['area_source'].to_numpy()
    out['area_file'] = sub['area_file'].to_numpy()


# GH #2451. The Q7B and Q7D cards explicitly distinguish Sac and Kilogramme.
# These are inferences for a subset of the mineral inputs in this round.
SAC_PURCHASE = 'Mali::plot_inputs::purchase-sac-as-kilogram'
SAC_USE = 'Mali::plot_inputs::use-sac-as-kilogram'
SAC_UNKNOWN = 'Mali::plot_inputs::use-sac-withheld'
_Q7B_PURCHASE = ['grappe', 'exploitation', 's7bq01', 's7bq09a', 's7bq09b', 's7bq09c']


class _SacRuleError(Exception):
    """A source answer does not have exactly one unchanged served counterpart."""


def _mineral_purchases(s7b):
    """Q7B lines in the purchase projection, with the independent Q7D slot."""
    lines = s7b[_Q7B_PURCHASE].copy()
    for col in ('grappe', 'exploitation'):
        lines[col] = _tonne_num(lines[col]).astype('Int64')
    lines['input'] = lines['s7bq01'].astype('string').map(_s7b_type)
    # Each Complexe has its own price evidence. Neither can match a plot
    # input, even though the independent #1482 anchor includes both in NPK.
    minerals = [*_Q7D26, 'complexe_cereale', 'complexe_coton']
    lines = lines[lines['input'].isin(minerals)].copy()
    lines['slot_agrees'] = lines['input'].eq(_s7b_slot(lines['s7bq01']))
    lines['q'] = _tonne_num(lines['s7bq09a']).astype(float)
    lines['paid'] = _tonne_num(lines['s7bq09c']).astype(float)
    # Only these literals enter the price comparison. The Q7B card
    # distinguishes Sac from Sachet, which shares its first three letters.
    lines['unit'] = _tonne_lab(lines['s7bq09b']).map({'Sac': 'sac', 'Kilogramme': 'kg'}).fillna('')
    return lines


def derive_sac_purchases(lines):
    """Select Q7B Sac pairs at kilogram prices within unanimous clusters.

    The comparison uses original purchase units. A low price on the pair
    cannot hide an inconsistent price on one of its contributing lines.
    """
    from lsms_library.quantity_audit import implausible_purchases

    groups = lines.groupby(_HH_SLOT)
    pairs = groups[['q', 'paid']].sum(min_count=1)
    # Match the purchase projection before Site Q. Only lines carrying an
    # amount vote on the unit. A split or unknown unit has no price here.
    units = lines[lines['q'].notna()].groupby(_HH_SLOT)['unit']
    pairs['Unit_purchased'] = units.first().where(units.nunique().eq(1)).map(
        {'sac': 'Sac', 'kg': 'Kg'})
    pairs['Quantity_purchased'] = pairs['q'].mask(pairs['q'].isin([99, 999, 9999, 99999]))
    pairs['eligible'] = ~implausible_purchases(pairs)
    pairs = pairs[pairs['Quantity_purchased'].gt(0) & pairs['paid'].gt(0)].copy()
    pairs['price'] = pairs['paid'] / pairs['q']
    kg = pairs[pairs['Unit_purchased'].eq('Kg') & pairs['eligible']]
    reference = kg.groupby(level='input')['price'].median()
    sacks = pairs[pairs['Unit_purchased'].eq('Sac')].copy()
    sacks['sack_median'] = sacks.groupby(level='input')['price'].transform('median')
    sacks = sacks[sacks['eligible']].copy()
    sacks['kg_median'] = sacks.index.get_level_values('input').map(reference)
    sacks['low'] = sacks['price'].lt(sacks['sack_median'] / 10)
    cell = sacks.groupby(level='grappe')['low']
    sacks['cluster_count'] = cell.transform('size')
    sacks['cluster_low'] = cell.transform('sum')
    sacks['unanimous'] = sacks['cluster_count'].ge(3) & cell.transform('all')

    positive = lines[lines['q'].gt(0) | lines['paid'].gt(0)].copy()
    positive['near'] = (positive['paid'] / positive['q']
                        / positive['input'].map(reference)).between(.5, 2)
    checks = positive.groupby(_HH_SLOT)[['near', 'slot_agrees']].all()
    sacks = sacks.join(checks)
    sacks['infer'] = (sacks['unanimous'] & sacks['near']
                      & (sacks['price'] / sacks['kg_median']).between(.5, 2))
    return sacks


def derive_sac_uses(records, purchases):
    """Decide the unit of each positive original Sac use in the selected clusters.

    A purchase must agree with both product mappings. The quantity threshold
    is on the household's total, since a purchase can supply several plots.
    """
    clusters = purchases.index.get_level_values('grappe')[purchases['unanimous']]
    scope = records['grappe'].isin(clusters) & records['q'].gt(0)
    uses = records[scope & records['unit'].eq('sac')].copy()
    threshold, _ = _kg_dose_reference(records)
    uses['dose_kg_per_ha'] = uses['q'] / uses['area']
    uses['threshold_kg_per_ha'] = threshold
    uses['plausible'] = uses['dose_kg_per_ha'].le(threshold)
    pairs = uses.groupby(_HH_SLOT)
    uses['sac_sum'] = pairs['q'].transform('sum')
    uses['doses_ok'] = pairs['plausible'].transform('all')
    other = records[scope & ~records['unit'].isin(['sac', 'kg'])]
    keys = pd.MultiIndex.from_frame(uses[_HH_SLOT])
    uses['other_units'] = keys.isin(pd.MultiIndex.from_frame(other[_HH_SLOT]))
    linked = purchases.reindex(keys)
    for field in ('infer', 'slot_agrees'):
        uses[field] = linked[field].eq(True).fillna(False).to_numpy(dtype=bool)
    uses['as_kg'] = (uses['infer'] & uses['slot_agrees'] & uses['sac_sum'].ge(25)
                     & uses['doses_ok'] & ~uses['other_units'])
    return uses


def _apply_sac_code_rules(df, s7b, s7d, s7c1, s11b):
    """Change only unit labels on the exact, original Q7B and Q7D rows."""
    from lsms_library.transformations import U_UNKNOWN
    from lsms_library.derivations import union_keys

    purchases = derive_sac_purchases(_mineral_purchases(s7b))
    selected = purchases[purchases['infer']].reset_index()
    records = _with_area(_q7d26_records(s7d), _parcel_area(s7c1, s11b))
    uses = derive_sac_uses(records, purchases)
    keys = _tonne_served_index(records)
    if keys.duplicated(keep=False)[uses.index].any():
        raise _SacRuleError('a selected Q7D.26 plot answer shares its key')
    out = df.copy()
    if 'Derivation' not in out:
        out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')

    def apply(rows, unit, amount, label, marker):
        idx = _tonne_served_index(rows, farm=unit == 'Unit_purchased')
        at = out.index.get_indexer(idx)
        if ((at < 0).any() or not idx.is_unique
                or not out[unit].iloc[at].eq('Sac').fillna(False).all()
                or not _np.array_equal(out[amount].iloc[at].to_numpy(dtype=float, na_value=_np.nan),
                                       rows['q'].to_numpy())):
            raise _SacRuleError(f'{marker} needs one original Sac answer per key')
        if unit == 'Unit_purchased' and not _np.array_equal(
                out['Value_purchased'].iloc[at].to_numpy(dtype=float, na_value=_np.nan),
                rows['paid'].to_numpy()):
            raise _SacRuleError('inconsistent Q7B payment')
        out.loc[idx, unit] = label
        out.loc[idx, 'Derivation'] = [union_keys((key, marker))
                                      for key in out['Derivation'].iloc[at]]

    apply(selected, 'Unit_purchased', 'Quantity_purchased', 'Kg', SAC_PURCHASE)
    apply(uses[uses['as_kg']], 'u', 'Quantity', 'Kg', SAC_USE)
    apply(uses[~uses['as_kg']], 'u', 'Quantity', U_UNKNOWN, SAC_UNKNOWN)
    return out


def inputs_sac_purchase(wave=_TONNE_WAVE):
    """Every original Q7B line contributing to an inferred farm purchase."""
    lines = _mineral_purchases(_tonne_raw(wave, 'eaci17_s07bp2.dta'))
    purchases = derive_sac_purchases(lines)
    answers = lines[lines['q'].gt(0)]
    selected = answers.join(purchases[purchases['infer']][
        ['price', 'kg_median', 'sack_median', 'cluster_count', 'cluster_low']],
        on=_HH_SLOT, how='inner', validate='many_to_one')
    out = selected.drop(columns=['input', 'q', 'unit', 'paid'])
    out.index = _tonne_served_index(selected, wave, farm=True)
    return out


def _sac_plot_inputs(wave, as_kg):
    """Original Q7D.26 answer and area, plus Q7B components in file order.

    The four Q7B columns hold aligned tuples. Explode them together to
    read each contributing purchase line beside the plot it supports.
    """
    s7d = _tonne_raw(wave, 'eaci17_s07dp2.dta')
    s7b = _tonne_raw(wave, 'eaci17_s07bp2.dta')
    s7c1 = _tonne_raw(wave, 'eaci17_s07c1p2.dta')
    s11b = _tonne_raw(wave, 'eaci17_s11bp1.dta')
    lines = _mineral_purchases(s7b)
    purchases = derive_sac_purchases(lines)
    records = _with_area(_q7d26_records(s7d), _parcel_area(s7c1, s11b))
    uses = derive_sac_uses(records, purchases)
    selected = uses[uses['as_kg'].eq(as_kg)]
    out = s7d.loc[selected['row'], _RECORD_KEY + _Q7D26_COLUMNS].copy()
    _attach_parcel_operands(out, selected, s7c1, s11b)
    for col in ('q', 'unit', 'sac_sum', 'dose_kg_per_ha', 'threshold_kg_per_ha',
                'doses_ok', 'other_units', 'infer', 'slot_agrees'):
        out[col] = selected[col].to_numpy()
    keys = pd.MultiIndex.from_frame(selected[_HH_SLOT])
    references = purchases.reindex(keys)
    for col in ('price', 'kg_median', 'sack_median'):
        out[col] = references[col].to_numpy()
    answers = lines[lines['q'].notna() | lines['paid'].notna()].set_index(_HH_SLOT)
    fields = answers[_Q7B_PURCHASE[2:]].astype(object)
    components = fields.groupby(level=_HH_SLOT).agg(tuple).reindex(keys)
    for field in components:
        out[field] = [v if isinstance(v, tuple) else () for v in components[field]]
    out['cluster_count'] = selected['grappe'].map(purchases.groupby(level='grappe').size()).to_numpy()
    out.index = _tonne_served_index(selected, wave)
    return out


def inputs_sac_use(wave=_TONNE_WAVE):
    """Original Q7D.26 answers served as kilograms."""
    return _sac_plot_inputs(wave, True)


def inputs_sac_withheld(wave=_TONNE_WAVE):
    """Original Q7D.26 answers served with an unknown unit."""
    return _sac_plot_inputs(wave, False)


def plantings(frame):
    """Mali 2017-18 stand and crop observations (GH #2575)."""
    from lsms_library.countries.Mali._.eaci_plantings import eaci_2017
    return eaci_2017(frame)
