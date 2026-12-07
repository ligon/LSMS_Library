"""Module L durables, with one complete owner per 2024-25 interview.

See ledger 1275-malawi-2024-assets, secs. 2-5. The same source supplies
the record and its attached labels. No purchase or ownership screen is
inferred from L01, and L07 is the reported total, not a unit price.
"""
from pathlib import Path
from stat import S_ISREG
import sys

import pandas as pd

from lsms_library.local_tools import cached_file_hash, get_dataframe, to_parquet

sys.path.append(str(Path(__file__).resolve().parents[2] / '_'))
from malawi import CS_24, _crop_2024_ids


WAVE = '2024-25'
XS_COVER = '../Data/Cross_Sectional/hh_mod_a_filt.dta'
PN_COVER = '../Data/Panel/hh_mod_a_filt_24.dta'
XS_ASSETS = '../Data/Cross_Sectional/hh_mod_l.dta'
PN_ASSETS = '../Data/Panel/hh_mod_l_24.dta'
SOURCES = (XS_COVER, PN_COVER, XS_ASSETS, PN_ASSETS)
ITEM_CODES = frozenset(range(501, 536)) | {5081}
FIELDS = {
    'hh_l03': 'Quantity',
    'hh_l04': 'Age',
    'hh_l05': 'Value',
    'hh_l06': 'Purchased Recently',
    'hh_l07': 'Purchase Price',
}


def _source_generation(path):
    """Track the declared pointer only, never hash a survey payload."""
    sidecar = Path(path + '.dvc')
    fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')

    def identity():
        st = sidecar.stat()
        if not S_ISREG(st.st_mode):
            raise OSError('not a regular sidecar')
        # ctime catches a change-and-restore even when the bytes and mtime
        # are back at their original values before the decoder returns.
        return tuple(getattr(st, field) for field in fields)

    try:
        before = identity()
        digest = cached_file_hash(sidecar)
        if digest is not None and before == identity():
            return digest, before
    except OSError:
        pass
    raise ValueError(f'Malawi 2024-25 assets: unavailable or unstable source sidecar for {path}') from None


def _require(frame, fields, role):
    if not isinstance(frame, pd.DataFrame) or not set(fields).issubset(frame):
        raise ValueError(f'Malawi 2024-25 assets: missing required {role} columns')


def _ids(frame, field):
    return _crop_2024_ids(frame, field).replace('', pd.NA)


def _owners(xs_cover, panel_cover):
    _require(xs_cover, ('case_id',), 'IHS6 cover')
    _require(panel_cover, ('y5_hhid', 'y4_hhid', 'case_id'), 'IHPS cover')
    xs = _ids(xs_cover, 'case_id')
    panel = _ids(panel_cover, 'y5_hhid')
    if any(ids.empty or ids.isna().any() or not ids.is_unique for ids in (xs, panel)):
        raise ValueError('Malawi 2024-25 assets: missing or repeated cover key')
    copy = _ids(panel_cover, 'y4_hhid').isna()
    target = _ids(panel_cover.loc[copy], 'case_id')
    if (target.isna().any() or not target.is_unique or not target.isin(xs).all()
            or (CS_24 + xs).isin(panel).any()):
        raise ValueError('Malawi 2024-25 assets: invalid refresh cover bridge')
    return xs, panel, panel.loc[copy]


def _attached(read, path):
    card = read(path, categories_only=True)
    items = card.get('hh_l02') if isinstance(card, dict) else None
    recent = card.get('hh_l06') if isinstance(card, dict) else None
    if (not isinstance(items, dict) or items.keys() != ITEM_CODES
            or any(not isinstance(v, str) or not v.strip() for v in items.values())
            or len(set(items.values())) != len(items)):
        raise ValueError('Malawi 2024-25 assets: invalid attached Module L item labels')
    if (not isinstance(recent, dict) or any(not isinstance(v, str) for v in recent.values())
            or {k: v.strip().casefold() for k, v in recent.items()} != {1: 'yes', 2: 'no'}):
        raise ValueError('Malawi 2024-25 assets: invalid attached purchase recodes')
    return items, recent


def _module(read, path, id_field, cover, *, prefix='', omit=()):
    raw = read(path, convert_categoricals=False)
    _require(raw, (id_field, 'hh_l02', *FIELDS), 'Module L')
    ids = _ids(raw, id_field)
    if ids.isna().any() or not ids.isin(cover).all():
        raise ValueError('Malawi 2024-25 assets: Module L key outside its own cover')
    if any(not pd.api.types.is_numeric_dtype(raw[col]) for col in ('hh_l02', *FIELDS)):
        raise ValueError('Malawi 2024-25 assets: nonnumeric raw Module L field')
    item = raw['hh_l02']
    if not item.isin(ITEM_CODES).all():
        raise ValueError('Malawi 2024-25 assets: missing or unknown native item code')
    if pd.MultiIndex.from_arrays([ids, item]).has_duplicates:
        raise ValueError('Malawi 2024-25 assets: duplicate native household-item key')
    recent = raw['hh_l06']
    if not (recent.isna() | recent.isin((1, 2))).all():
        raise ValueError('Malawi 2024-25 assets: unknown observed purchase recode')
    item_labels, purchase_labels = _attached(read, path)
    # One whole owner. Do not match the releases on decoded text or replace
    # any missing IHS6 response with a nonmissing answer from its Panel copy.
    keep = ~ids.isin(omit)
    out = raw.loc[keep, list(FIELDS)].rename(columns=FIELDS)
    out['Purchased Recently'] = recent.loc[keep].map(purchase_labels).astype('string')
    return out.assign(t=WAVE, i=prefix + ids.loc[keep],
                      j=item.loc[keep].map(item_labels)).set_index(['t', 'i', 'j'])


def build_assets():
    # The ordinary loader resolves the DVC pointer independently on each
    # call. Reject drift between the raw and dictionary reads or across
    # the complete four-source owner projection (ledger §4).
    generations = {path: _source_generation(path) for path in SOURCES}

    def check(path):
        if _source_generation(path) != generations[path]:
            raise ValueError(f'Malawi 2024-25 assets: source generation changed for {path}') from None

    def read(path, **options):
        check(path)
        try:
            return get_dataframe(path, **options)
        finally:
            check(path)

    xs, panel, refresh = _owners(
        read(XS_COVER, convert_categoricals=False),
        read(PN_COVER, convert_categoricals=False),
    )
    frames = (_module(read, XS_ASSETS, 'case_id', xs, prefix=CS_24),
              _module(read, PN_ASSETS, 'y5_hhid', panel, omit=refresh))
    out = pd.concat(frames)
    if not out.index.is_unique:
        raise ValueError('Malawi 2024-25 assets: duplicate native output key')
    for path in SOURCES:
        check(path)
    return out


if __name__ == '__main__':
    to_parquet(build_assets(), 'assets.parquet')
