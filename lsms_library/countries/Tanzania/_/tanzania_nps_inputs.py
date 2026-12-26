"""Tanzania NPS plot inputs from the original rounds 1–4 (GH #2097, #2395).

Use the same original interview keys, seasons, cover and sample separation
as plot_features and crop_production. A seed report keeps its crop and
native observation. Two fertilizer slots naming the same product on a plot
in one season add under #637, but keep both voucher receipt answers.

The maintainer decisions of 2026-12-26 refer to specific source answers.
Check the member, position, identities and answers before correcting any
quantity or payment. The raw readers at the end repeat the same checks.
"""
from collections import Counter
import hashlib
import json
from numbers import Real
from typing import NamedTuple
import warnings

import pandas as pd

from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.countries.Tanzania._.tanzania import (
    _LIQUID_UNIT_LABELS, _SEED_UNIT_LABELS, _unit_preferred_labels,
)
from lsms_library.countries.Tanzania._.tanzania_input_payments import (
    INDEX, PLOT_LEVEL, fertilizer_products,
)
from lsms_library.derivations import union_keys
from lsms_library.transformations import U_UNKNOWN

GRAMS = 'Tanzania::plot_inputs::fertilizer-grams'
THOUSANDS = 'Tanzania::plot_inputs::early-payment-thousandfold'
MISSING = 'Tanzania::plot_inputs::payment-99-missing'
WITHHELD = 'Tanzania::plot_inputs::unconfirmed-use-withheld'
UNNAMED = 'Tanzania::plot_inputs::fertilizer-type-unreported'
HHID = 'Tanzania::plot_inputs::y3-hhid-upd-correction'


# The original question suffixes. In rounds 1–3 a single crop-protection
# module records the product. Both samples in round 4 separate the two
# modules, even in 3B where some older variable labels survive (#2118).
class Questions(NamedTuple):
    item: str
    paid: str
    use: str | None = None
    product: str | None = None
    amount: str | None = None
    unit: str | None = None
    buys: str | None = None
    purchased: str | None = None
    purchase_unit: str | None = None
    voucher: str | None = None


_R3 = (
    Questions('Organic Fertilizer', '45', '41', amount='42', buys='43', purchased='44'),
    Questions('fert1', '51', '47', '48', '49', voucher='50'),
    Questions('fert2', '58', '54', '55', '56', voucher='57'),
    Questions('chemical', '63', '60', '61', '62_1', '62_2'),
)
PLOT = {
    1: (
        Questions('Organic Fertilizer', '41', '37', amount='38', buys='39', purchased='40'),
        Questions('fert1', '46', '43', '44', '45'),
        Questions('chemical', '52', '49', '50', '51_amount', '51_measure'),
    ),
    2: (
        Questions('Organic Fertilizer', '43', '39', amount='40', buys='41', purchased='42'),
        Questions('fert1', '49', '45', '46', '47', voucher='48'),
        Questions('fert2', '56', '52', '53', '54', voucher='55'),
        Questions('chemical', '61', '58', '59', '60_1', '60_2'),
    ),
    3: _R3,
    4: (*_R3[:3],
        Questions('Herbicide', '63', '60', amount='62_1', unit='62_2'),
        Questions('Pesticide', '65c', '65a', amount='65b_1', unit='65b_2')),
}
SEED = {
    1: Questions('Seed', '20', buys='19', product='22'),
    2: Questions('Seed', '21', buys='19', product='23', voucher='20'),
    3: Questions('Seed', '12', product='08', amount='10_1', unit='10_2', voucher='11'),
    4: Questions('Seed', '12', product='08', amount='10_1', unit='10_2',
                 purchased='10c_1', purchase_unit='10c_2', voucher='13a'),
}
# Keep only the named units in the build constants. The two shared maps
# also include pd.NA for Other, which has no stable build serialization.
SEED_UNITS = {k: v for k, v in _SEED_UNIT_LABELS.items() if pd.notna(v)}
LIQUID_UNITS = {k: v for k, v in _LIQUID_UNIT_LABELS.items() if pd.notna(v)}
CHEMICALS = {1: 'Pesticide', 2: 'Herbicide', 3: 'Fungicide', 4: 'Other crop protection'}

# WB catalogue, original payment variable (identifies the slot), one-based
# member row, and SHA-256 of the native keys and every question in that slot.
# Names are bound as well as answers. None of these rules is a threshold.
REVIEWED = {
    (76, 's3aq46', 2381): (GRAMS, "31a3e39ed61d2ee0cb7d805f8721ea056a84fe9466f5416f2e3a960cb13d9765"),
    (76, 's3aq46', 2382): (GRAMS, "09ec0b2622d3aac4ebb1022adab40ba0f11d5185d230b615422db756d7895d9c"),
    (1050, 'ag3a_49', 595): (GRAMS, "8c73b12b25e09385496a757681ee8433dfc13e6aeaca645a6e9661da31d45540"),
    (1050, 'ag3a_49', 3233): (GRAMS, "44915c8b220fb4807c41dd7a919203c96edb306dca1adc309e9011facb685708"),
    (1050, 'ag3a_49', 3234): (GRAMS, "16262999c4cd296cb0adc60cf93711c6ae0008e18808d19b0931f89990677066"),
    (1050, 'ag3a_56', 2267): (GRAMS, "37cc58bd4b9200ddb615fcfd79f65c7a8ca4187634c815901e38c3f0f4173249"),
    (1050, 'ag3a_56', 2268): (GRAMS, "2d7e7ad51ef38f9465e65af1a02492e0301a6aa9c551e5ec5df4d1f5ec651c60"),
    (1050, 'ag3b_49', 599): (GRAMS, "b9c90c62cc2ac7beb0a5ed66e1c5e05ab0a8b158199537f85bf0d7439222926d"),
    (2862, 'ag3a_51', 484): (GRAMS, "8fc39865d5124546c28cd525a9318c71599f33ef20caced13e300df41afe2899"),
    (2862, 'ag3a_51', 557): (GRAMS, "d223c5885e7147b3b44dd4d868d1e7de412dbf3fc5e50664d78ba95cb1f97717"),
    (3455, 'ag3a_51', 432): (GRAMS, "dfbcb40d435403dc51f65265bb0f21556f93822d22384034e09328bb6e62cdd1"),
    (76, 's3aq46', 3208): (MISSING, "ef40f3ec0a52c5d3ac8826dd02275a93291cf747df4f46386c2245600a46d9ee"),
    (76, 's3aq52', 1351): (MISSING, "50e8b7f5a3a63373965173c1c2f98281d42f32b85093d4d9d0e96a73405d5a24"),
    (76, 's4aq20', 993): (MISSING, "70594eb91ab1b5eec9bdc37780ebffb158b84998468cd27ccf77aeb061d267cf"),
    (76, 's4aq20', 2583): (MISSING, "e829e07853b9547b5aa0153645c85a2080a9c708697ff00d19fb792591895d52"),
    (76, 's3bq46', 2716): (THOUSANDS, "a1cfd588aabd6a746c9bed7a56df3813e1706010f344cdebcb30ebfd951f9ecf"),
    (1050, 'ag3a_56', 2392): (THOUSANDS, "86bc9953d992bfe876ad91f87be6de5bab3323a0513a74dd051b4a79f5bd5e6d"),
    (2252, 'ag3a_51', 326): (THOUSANDS, "b0b9fdcdf217c96ea917e29729a808e47bc502deacf1b10ccd80ffd11bbcf0ae"),
    (2252, 'ag4a_12', 1819): (THOUSANDS, "f914f40bac2250740bb8fc32a6a4b031d6dbaa2ff6df37acacda37eb52b56215"),
    (2252, 'ag3a_58', 4503): (THOUSANDS, "7dc499307cf0e07d500b03b47597d853686e08ee7c89db4c924f88c18c0f1f51"),
    (2252, 'ag4a_12', 2684): (THOUSANDS, "3c428e1a93b301d58543339fa6a457394850407ae777e3cbfa95cf09df24a8ba"),
    (2252, 'ag4a_12', 2685): (THOUSANDS, "cce2a463f0df8b8930ed95a93d2c1cf015e496bac41db3581daa070853323e70"),
    (1050, 'ag3b_49', 5660): (WITHHELD, "f46f7bf8199ad91c900608fed65c6efe1e3cdbf6541617bda905ee3f70260fc3"),
    (3455, 'ag3a_58', 902): (WITHHELD, "ac7091350a93a1851a28797795debac7474b28d6aa96dcdb73026dabd3d25565"),
}


def _fields(source, prefix, questions):
    ids = [source.household_key, source.plot_key]
    if questions.item == 'Seed':
        ids.append('zaocode')
    return ids + [prefix + key for key in questions[1:] if key is not None]


def _token(value):
    """Canonical Stata numbers, literal text and explicit missing values."""
    if pd.isna(value):
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, Real):
        return float(value).hex()
    raise ValueError('plot_inputs: unsupported source answer type')


def _digest(row, fields):
    pairs = [(key, _token(row[key])) for key in fields]
    return hashlib.sha256(json.dumps(pairs, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def _decisions(rows, source, prefix, questions):
    """Validate a reviewed slot even when its use or purchase gate changed."""
    action = pd.Series(pd.NA, index=rows.index, dtype='string')
    fields = _fields(source, prefix, questions)
    keys = fields[:3 if questions.item == 'Seed' else 2]
    column = prefix + questions.paid
    for (catalog, variable, ordinal), (rule, expected) in REVIEWED.items():
        if (catalog, variable) != (source.catalog, column):
            continue
        selected = rows['SourceRow'].eq(ordinal)
        error = f'plot_inputs (WB {catalog}, {variable}): reviewed input missing, repeated or changed'
        if int(selected.sum()) != 1 or rows.duplicated(keys, keep=False)[selected].any():
            raise ValueError(error)
        if _digest(rows.loc[selected, fields].iloc[0], fields) != expected:
            raise ValueError(error)
        action.loc[selected] = rule
    return action


def derive_fertilizer_kg(amount, decisions):
    """Convert the eleven fertilizer amounts inferred to be grams to kg."""
    return amount.mask(decisions.eq(GRAMS).fillna(False), amount / 1000)


def derive_early_payment(paid, decisions):
    """Scale seven inferred thousands and blank four inferred missing codes."""
    value = paid.mask(decisions.eq(THOUSANDS).fillna(False), paid * 1000)
    return value.mask(decisions.eq(MISSING).fillna(False))


def derive_fertilizer_label(code, labels):
    """Use the modern Other Fertilizer label where an affirmative slot has no product."""
    name = code.map(labels).astype('string')
    if (code.notna() & name.isna()).any():
        raise ValueError('plot_inputs: unknown fertilizer product code')
    return name.fillna('Other Fertilizer')


def _receipt(answers, eligible):
    """A reported answer takes precedence over the skip pattern."""
    status = pd.Series('missing', index=answers.index, dtype='string')
    status.loc[eligible.isna()] = 'unknown eligibility'
    status.loc[eligible.eq(False)] = 'skipped'
    return answers.map({True: 'yes', False: 'no'}).astype('string').fillna(status)


def _number(rows, prefix, suffix):
    if suffix is None:
        return pd.Series(pd.NA, index=rows.index, dtype='Float64')
    raw = rows[prefix + suffix]
    if not pd.api.types.is_numeric_dtype(raw):
        raw = raw.astype('string').str.strip().str.upper().replace({'': pd.NA, 'YES': '1', 'NO': '2'})
    value = pd.to_numeric(raw, errors='coerce').astype('Float64')
    if (value.isna() & raw.notna()).any():
        raise ValueError(f'plot_inputs: non-numeric answer in {prefix + suffix}')
    return value


def _yes(rows, prefix, suffix):
    code = _number(rows, prefix, suffix)
    if (code.notna() & ~code.isin([1, 2])).any():
        raise ValueError(f'plot_inputs: unknown yes/no code in {prefix + suffix}')
    return code.map({1: True, 2: False}).astype('boolean')


def derive_confirmed_inputs(gate, paid, decisions):
    """Withhold exactly the two reviewed payments without confirmed use."""
    used = gate.fillna(False)
    if paid.lt(0).any():
        raise ValueError('plot_inputs: negative payment in an original agriculture member')
    unconfirmed = paid.gt(0).fillna(False) & ~used
    if not unconfirmed.eq(decisions.eq(WITHHELD).fillna(False)).all():
        raise ValueError('plot_inputs: payment without a confirmed input')
    return used


def _slot(rows, source, section, member, questions, products, labels, units):
    """Return one questionnaire slot, with its original answers available separately."""
    seed = questions.item == 'Seed'
    fertilizer = questions.item in ('fert1', 'fert2')
    prefix = ('s' + section.lower() + 'q' if source.round == 1 else 'ag' + section.lower() + '_')
    season = plots.LONG if section.endswith('A') else plots.SHORT
    decisions = _decisions(rows, source, prefix, questions)
    buy = _yes(rows, prefix, questions.buys)
    use = _yes(rows, prefix, questions.use)
    paid = _number(rows, prefix, questions.paid)
    if seed:
        # R1–2 ask purchase, not use. A No is an answer. In R3–4,
        # keep the crop record even when its reported quantities are blank.
        gate = buy.notna() if questions.buys else pd.Series(True, index=rows.index)
    else:
        gate = use
    keep = derive_confirmed_inputs(gate, paid, decisions)
    if (~keep & decisions.ne(WITHHELD).fillna(False)).any():
        raise ValueError('plot_inputs: reviewed input no longer eligible')

    data = rows.loc[keep]
    actions = decisions.loc[keep]

    def number(field):
        return _number(data, prefix, field)

    item = pd.Series(questions.item, index=data.index, dtype='string')
    crop = pd.Series('(not crop-specific)', index=data.index, dtype='string')
    improved = pd.Series(pd.NA, index=data.index, dtype='boolean')
    product = number(questions.product)
    amount = derive_fertilizer_kg(number(questions.amount), actions)
    bought = number(questions.purchased)
    value = derive_early_payment(paid.loc[keep], actions)
    purchase_unit = pd.Series(pd.NA, index=data.index, dtype='string')
    if seed:
        item_code = data['_code'].astype('Int64')
        crop = item_code.map(labels).astype('string').fillna(item_code.astype('string'))
        # In R1–2 the question is about the seed purchased. From R3 on,
        # it is about the seed used and the two codes have switched places.
        codes = {1: False, 2: True} if source.round <= 2 else {1: True, 2: False, 3: True}
        improved = product.map(codes).astype('boolean')
        unit = number(questions.unit).map(SEED_UNITS).astype('string').fillna(U_UNKNOWN)
        code = number(questions.purchase_unit)
        tidy = code.map(SEED_UNITS).astype('string').fillna(U_UNKNOWN)
        purchase_unit = tidy.map(lambda u: units.get(u, u)).astype('string').where(code.notna())
    elif questions.unit:
        unit = number(questions.unit).map(LIQUID_UNITS).astype('string').fillna(U_UNKNOWN)
        if questions.item == 'chemical':
            item = product.map(CHEMICALS).astype('string')
            if item.isna().any():
                raise ValueError('plot_inputs: unresolved crop protection type')
    else:
        unit = 'kg'
        if fertilizer:
            item = derive_fertilizer_label(product, products)
        elif source.round != 2:
            # Organic purchase in kg. R2 Q42 has conflicting metadata (#2111).
            purchase_unit.loc[bought.notna()] = units['kg']

    if questions.buys:
        purchased = buy.loc[keep]
    else:
        # A positive payment or purchased quantity establishes a purchase.
        # With neither answer, no purchase status can be established.
        purchased = (value.gt(0).fillna(False) | bought.gt(0).fillna(False)).where(
            value.notna() | bought.notna())

    receipt = pd.Series('unasked', index=data.index, dtype='string')
    first = pd.Series(pd.NA, index=data.index, dtype='string')
    second = first.copy()
    if questions.voucher:
        eligibility = use if fertilizer else buy if questions.buys else pd.Series(True, index=rows.index)
        receipt = _receipt(_yes(data, prefix, questions.voucher), eligibility.loc[keep])
        if questions.item == 'fert2':
            second = receipt
        else:
            first = receipt

    member_id = f'{source.catalog}/{member.name}'
    marks = actions.copy()
    if fertilizer:
        marks.loc[product.isna()] = UNNAMED
    fixed = data['_corrected']
    marks.loc[fixed] = [union_keys((v, HHID)) for v in marks.loc[fixed]]
    out = pd.DataFrame({
        't': source.wave, 'i': data.i, 'plot_id': data.plot_id, 'input': item,
        'crop': crop, 'u': unit, 'season': season, 'input_obs': data.input_obs,
        'Quantity': amount, 'Purchased': purchased, 'Quantity_purchased': bought,
        'Unit_purchased': purchase_unit, 'Improved': improved, 'Value_purchased': value,
        'Derivation': marks, 'SourceMember': member_id, 'VoucherReceipt': receipt,
        'VoucherReceipt1': first, 'VoucherReceipt2': second,
    })

    # Unconfirmed payments have no served item. Keep their original answers
    # (including the conflicting No on one receipt question) in the reader.
    original = {}
    keys = ['t', 'i', 'plot_id', 'input', 'season', 'input_obs']
    trace = marks.reindex(rows.index)
    trace.loc[decisions.eq(WITHHELD)] = WITHHELD
    for key in (GRAMS, THOUSANDS, MISSING, WITHHELD, UNNAMED, HHID):
        selected = trace.str.contains(key, regex=False, na=False)
        if selected.any():
            src = rows.loc[selected]
            fields = _fields(source, prefix, questions)
            original[key] = src[fields].assign(
                SourceMember=member_id, SourceRow=src.SourceRow, question=prefix + questions.paid,
                t=source.wave, i=src.i, plot_id=src.plot_id, input=item.reindex(src.index),
                season=season, input_obs=src.input_obs).set_index(keys)
    return out, original


def _combine(rows):
    """Add only matching fertilizer slots within a plot, season and sample."""
    repeated = rows.duplicated(INDEX, keep=False)
    if not repeated.any():
        return rows
    single = rows.loc[~repeated]
    combined = []
    for _, pair in rows[repeated].groupby(INDEX, sort=False, dropna=False):
        first, second = pair['VoucherReceipt1'].dropna(), pair['VoucherReceipt2'].dropna()
        if len(pair) != 2 or len(first) != 1 or len(second) != 1 or pair.SourceMember.nunique() != 1:
            raise ValueError('plot_inputs: repeated row is not a pair of fertilizer slots')
        joined = pair.iloc[:1].copy()
        for column in ('Quantity', 'Value_purchased'):
            joined.loc[:, column] = pair[column].sum(min_count=1)
        joined.loc[:, 'Purchased'] = pair.Purchased.any(skipna=False)
        joined.loc[:, 'Derivation'] = union_keys(pair.Derivation)
        a, b = first.iloc[0], second.iloc[0]
        joined.loc[:, 'VoucherReceipt1'] = a
        joined.loc[:, 'VoucherReceipt2'] = b
        joined.loc[:, 'VoucherReceipt'] = a if a == b else 'mixed'
        combined.append(joined)
    return pd.concat([single, *combined]).sort_index()


_DTYPES = {
    'Quantity': 'Float64', 'Purchased': 'boolean', 'Quantity_purchased': 'Float64',
    'Unit_purchased': 'string', 'Improved': 'boolean', 'Value_purchased': 'Float64',
    'Derivation': 'string', 'SourceMember': 'string', 'season_year': 'Int64',
    'VoucherReceipt': 'string', 'VoucherReceipt1': 'string', 'VoucherReceipt2': 'string',
}


def _section(source, section, member, raw, cover_keys, ambiguous, products, labels, units):
    raw = raw.copy()
    raw['SourceRow'] = range(1, len(raw) + 1)
    if section.startswith('3'):
        keyed = plots.key_rows(raw, source, member, cover_keys, ambiguous)
        rows = keyed.rows.reset_index()
        report = keyed.report
        rows['_corrected'] = rows['i'].ne(rows[source.household_key])
        rows['input_obs'] = PLOT_LEVEL
        slots = PLOT[source.round]
    else:
        rows, report = crops.key_records(raw, source, cover_keys, ambiguous)
        rows['input_obs'] = crops._suffix(crops._token(section, rows['_code']),
                                           [rows.i, rows.plot_id, rows['_code']])
        slots = (SEED[source.round],)
    pieces, traces = [], []
    for questions in slots:
        frame, original = _slot(rows, source, section, member, questions, products, labels, units)
        pieces.append(frame)
        traces.append(original)
    out = _combine(pd.concat(pieces, ignore_index=True))
    report['served'] = len(out)
    return out, traces, report


def _round(source, country, cover, products, labels, units):
    """Read one sample under its original member-specific checksum pins."""
    from lsms_library.country import Wave

    wave = (country[source.wave] if source.folder == '2008-15'
            else Wave(source.wave, source.folder, country))
    cover_keys = plots._cover_keys(cover, source.round)
    ambiguous = plots._ambiguous(cover_keys, country.updated_ids.get(source.wave, {}))
    seed = crops.members(source)
    sections = {'3A': source.sec3a, '4A': seed['4A'], '3B': source.sec3b, '4B': seed['4B']}
    pieces, traces, report = [], [], {}
    for section, member in sections.items():
        frame, detail, counts = _section(
            source, section, member, plots._read(wave, member, None), cover_keys,
            ambiguous, products, labels, units)
        withheld = {k: v for k, v in counts.items()
                    if k in ('malformed_key', 'not_in_cover', 'ambiguous_household') and v}
        if withheld:
            warnings.warn(f'{source.wave} (WB {source.catalog}): {section} withheld {withheld}',
                          stacklevel=2)
        report[section] = counts
        pieces.append(frame)
        traces.extend(detail)
    out = pd.concat(pieces, ignore_index=True).set_index(INDEX)
    out, report['season_year'] = plots.add_season_year(out, plots.read_season_years(source, country))
    return out[list(_DTYPES)].astype(_DTYPES), traces, report


def _read(sources):
    from lsms_library.country import Country

    country = Country('Tanzania', preload_panel_ids=False)
    cover = country['2008-09'].sources.read(f'Data/{plots.COVER.path}', columns=('round', 'r_hhid'),
                                            checksum=plots.COVER.md5)
    if country.updated_ids is None:
        raise RuntimeError('Tanzania/plot_inputs: missing committed household ID map')
    labels = crops.crop_labels()
    products = fertilizer_products()
    units = _unit_preferred_labels()
    pieces, traces, reports = [], [], {}
    for source in sources:
        frame, details, report = _round(source, country, cover, products, labels, units)
        reports[f'{source.wave}/{source.catalog}'] = report
        traces.extend(details)
        pieces.append(frame)
    out = pd.concat(pieces)
    if not out.index.is_unique:
        raise ValueError('Tanzania/plot_inputs: duplicate keys across samples')
    original = {k: pd.concat([t[k] for t in traces if k in t]) for k in set().union(*traces)}
    counts = Counter(rule for (catalog, _, _), (rule, _) in REVIEWED.items()
                     if catalog in {s.catalog for s in sources})
    if any(len(original.get(rule, [])) != n for rule, n in counts.items()):
        raise ValueError('Tanzania/plot_inputs: incomplete set of reviewed answers')
    out.attrs['plot_inputs_report'] = reports
    return out, original


def build_round_plot_inputs(seed_members, cover_member, year_members):
    """Validate the script manifest and build the four rounds before panel mapping."""
    expected = tuple(plots.script_path(s, crops.members(s)[code])
                     for s in plots.SOURCES for code in ('4A', '4B'))
    if (tuple(seed_members) != expected or cover_member != plots.COVER.path
            or tuple(year_members) != plots.year_manifest()):
        raise ValueError('Tanzania/plot_inputs: script sources do not match the sealed manifest')
    return _read(plots.SOURCES)[0]


def _original(wave, key):
    sources = [s for s in plots.SOURCES if s.wave == wave]
    if not sources:
        raise KeyError(f'{key} has no input answers for {wave!r}')
    _, traces = _read(sources)
    if key not in traces:
        raise KeyError(f'{key} has no input answers for {wave!r}')
    return traces[key]


def inputs_fertilizer_grams(wave):
    """The eleven fertilizer lines as recorded, including their original nominal kg."""
    return _original(wave, GRAMS)


def inputs_early_thousands(wave):
    """The seven payments as recorded. R3 seed quantity is use, not purchase."""
    return _original(wave, THOUSANDS)


def inputs_payment_99(wave):
    """All four inferred missing payments, with the original R1 answers."""
    return _original(wave, MISSING)


def inputs_unconfirmed(wave):
    """Payments without a named fertilizer or a Yes to use, withheld from the table."""
    return _original(wave, WITHHELD)


def inputs_fertilizer_type(wave):
    """The affirmative slot with an unreported type, including the original blank."""
    return _original(wave, UNNAMED)


def inputs_y3_hhid_correction(wave):
    """R3 input lines served under a corrected UPD key, with the original household."""
    return _original(wave, HHID)
