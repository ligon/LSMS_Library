"""Wave-level formatting functions for Ethiopia 2021-22 (W5).

The ``food_security`` function is picked up by name as the ``df_edit``
hook for the ``food_security`` request (see ``Wave.column_mapping`` /
``get_formatting_functions``).  It runs on the DataFrame after the 8
FIES item columns have been mapped to True/False/NaN, and it:

  1. coerces the 8 items to pandas nullable ``boolean`` dtype, and
  2. adds ``FIES_score`` = count of True across the 8 items (NaN only
     when all 8 items are NaN).

``farm_participation`` reads the crop screen (GH #2347). The two household
agriculture rosters keep their own released lines (GH #2436, #2437).
"""

import pandas as pd

FIES_ITEMS = [
    "Worried", "HealthyDiet", "FewFoods", "SkippedMeal",
    "AteLess", "RanOut", "Hungry", "WholeDay",
]


def food_security(df):
    """Coerce FIES items to nullable boolean and add FIES_score."""
    df = df.copy()

    items = [c for c in FIES_ITEMS if c in df.columns]
    for c in items:
        df[c] = df[c].astype("boolean")

    # Count of affirmative responses; NaN treated as not-counted for the
    # sum, but rows where every item is NaN get a NaN score (question not
    # administered / unit non-response), not a spurious 0.
    score = df[items].sum(axis=1, skipna=True)
    all_na = df[items].isna().all(axis=1)
    score = score.where(~all_na, other=pd.NA)
    df["FIES_score"] = score.astype("Int64")

    return df


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'total_cons_ann': ('total', 'household', 'year', 'nominal', None),
        'food_cons_ann': ('food', 'household', 'year', 'nominal', None),
        'nonfood_cons_ann': ('nonfood', 'household', 'year', 'nominal', None),
        'educ_cons_ann': ('education', 'household', 'year', 'nominal', None),
        'fafh_cons_ann': ('food away from home', 'household', 'year', 'nominal', None),
        'utilities_cons_ann': ('utilities', 'household', 'year', 'nominal', None),
        'spat_totcons_aeq': ('total', 'per adult equivalent', 'year', 'spatially adjusted', None),
    },
    'household_size': 'hh_size',
}

_CONSUMPTION_EVIDENCE = {
    'total_cons_ann': {
        'Period': ('variable-label', 'Total annual consumption'),
        'Basis, Prices': ('derived-from-data',
             'nom_totcons_aeq = total_cons_ann / adulteq exactly, and its label'
             ' is "Nominal annual consumption per adult equivalent", so '
             'total_cons_ann is the nominal household total'),
    },
    'food_cons_ann': {
        'Component, Period': ('variable-label', 'annual value of food consumption (selected items)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'nonfood_cons_ann': {
        'Component, Period': ('variable-label',
             'annual expenditure on nonfood items (selected items)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'educ_cons_ann': {
        'Component, Period': ('variable-label',
             'annual expenditure on education (including assistance)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'fafh_cons_ann': {
        'Component, Period': ('variable-label', 'annual expenditure on food away from home'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'utilities_cons_ann': {
        'Component, Period': ('variable-label', 'annual expenditure on utilities'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'spat_totcons_aeq': {
        'Basis, Period, Prices': ('variable-label',
             'Annual consumption per AEQ, spatially adjusted (food prices only)'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)


# farm_participation (GH #2347): section 12C Q1, the household questionnaire's
# cropping screen.  data_info.yml stacks the household cover and the screen file;
# `_fp_file` says which file each row came from.  Imported as a module so no
# builder name becomes a formatting function of this wave.
import lsms_library.farm_participation as _fp  # noqa: E402

_FP_WAVE = '2021-22'
_FP_COVER = 'sect_cover_hh_w5'
_FP_SCREEN = 'sect12c_q1_hh_w5'
_FP_FILES = {'cover': 'saq13', 'screen': 's12cq01'}


def _fp_cover_row(value):
    """farm_participation: the row was read from the household cover."""
    return 'cover'


def _fp_screen_row(value):
    """farm_participation: the row was read from the section 12C screen."""
    return 'screen'


def farm_participation(df):
    """One row per household of the household cover: did it crop? (GH #2347).

    Section 12C Q1 (``s12cq01``) answers crops / 12_months / cover.  Cover Q13
    (``saq13``, "Did this household complete a post-planting questionnaire?")
    says who was asked: the screen file holds exactly the households with a No.
    A household with a Yes was sent to the agriculture questionnaire instead; it
    is ``not-asked``, with ``Routing`` = ``sect_cover_hh_w5.saq13 = 1``.

    Refuses a release in which the two files no longer split that way, a repeated
    household, and a row it cannot place: under a file list a mis-named column
    arrives NaN rather than raising.
    """
    from lsms_library.paths import countries_root
    where = f'Ethiopia {_FP_WAVE} farm_participation'
    rows = df.reset_index()
    source = rows.pop('_fp_file')
    if not source.isin(list(_FP_FILES)).all():
        raise ValueError(f'{where}: a row from no known file')
    if not rows['t'].eq(_FP_WAVE).all():
        raise ValueError(f'{where}: a row of another wave')
    data = countries_root() / 'Ethiopia' / _FP_WAVE / 'Data'
    screens = {}
    for part, (name, var) in {'cover': (_FP_COVER, 'saq13'),
                              'screen': (_FP_SCREEN, 's12cq01')}.items():
        frame = rows.loc[source.eq(part)]
        other = next(v for k, v in _FP_FILES.items() if k != part)
        if frame[other].notna().any():
            raise ValueError(f'{where}: {other} on a {part} row')
        if frame[var].isna().all():
            raise ValueError(f'{where}: no {var} on any {part} row')
        if frame['i'].duplicated().any():
            raise ValueError(f'{where}: {name} repeats a household')
        screens[part] = _fp.read_screen(name, data / f'{name}.dta', frame=frame,
                                        ids=frame['i'], columns=[var])
    cover, screen = screens['cover'], screens['screen']
    codes = cover.frame['saq13'].map(_fp.code_str)
    routed = codes.map(lambda c: _fp.label_class(cover.labels['saq13'].get(c)))
    if not routed.isin(['yes', 'no']).all():
        raise ValueError(f'{where}: a cover household with no Yes or No to saq13')
    if set(screen.frame.index) != set(routed.index[routed.eq('no')]):
        raise ValueError(f'{where}: {_FP_SCREEN} does not hold exactly the households '
                         f'with a No to saq13; the routing no longer says who was asked')
    agriculture = codes[routed.eq('yes')]
    # One screen per routing answer: `build` writes its name as the Routing.
    split = {f'{_FP_COVER}.saq13 = {code}': _fp.Screen(f'{_FP_COVER}.saq13 = {code}',
                                                       agriculture[agriculture.eq(code)].to_frame())
             for code in sorted(agriculture.unique())}
    questions = [_fp.Question('crops', '12_months', 'cover',
                              (_fp.Source(_FP_SCREEN, 's12cq01'),))]
    out, counts = _fp.build(_FP_WAVE, cover.frame.index, {_FP_SCREEN: screen, **split}, questions)
    # The cover releases no interview result, so no non-interview is known.
    _fp.check_spine(_FP_WAVE, counts, 0, _fp.load_spine(countries_root() / 'Ethiopia'))
    return out


def _household_ag_roster(df, filename, keys, reference):
    """Keep each line, even if every response on it is blank."""
    from lsms_library.paths import countries_root

    if list(df.index.names) != ['t', 'i', *keys]:
        raise ValueError(f'{filename}: unexpected household roster key')
    if df.index.to_frame(index=False).isna().any(axis=None) or not df.index.is_unique:
        raise ValueError(f'{filename}: missing or repeated household roster key')
    if not df.index.get_level_values('t').isin([_FP_WAVE]).all():
        raise ValueError(f'{filename}: a row of another wave')

    labels = _fp.read_labels(countries_root() / 'Ethiopia' / _FP_WAVE / 'Data' / filename)
    return df.assign(SourceMember=f'6161/{filename}', Reference=reference), labels


def _household_ag_label(codes, labels, variable):
    """Read the file's own label, preserving a missing code as a missing label."""
    names = codes.map(_fp.code_str).map(labels[variable]).astype('string')
    if (codes.notna() & names.isna()).any():
        raise ValueError(f'Ethiopia 2021-22: unlabelled code in {variable}')
    return names


_AREA_TEXT_KEY = 'Ethiopia::household_crop_production::written-square-metres'
_ETH_MODULE = 'lsms_library.countries.Ethiopia._.ethiopia:'


def derive_written_square_metres(answers):
    """Whole-field hectares on the supported Section 12C Q2 write-ins only."""
    from lsms_library.derivations import resolve_callable

    units = resolve_callable(_ETH_MODULE + '_harmonize_code_label')('household_area_unit_text')
    written = answers['s12cq02b_os'].astype('string').str.strip().str.casefold()
    square = answers['s12cq02b'].eq(11) & written.map(units).eq('Square Meters')
    return answers['s12cq02a'].astype('Float64').where(square) / 10_000


def inputs_written_square_metres(wave=_FP_WAVE):
    """All Other responses, including the units that could not be interpreted."""
    from lsms_library.local_tools import format_id, get_dataframe

    if wave != _FP_WAVE:
        raise ValueError(f'{_AREA_TEXT_KEY} applies only to {_FP_WAVE}')
    raw = get_dataframe('Ethiopia/2021-22/Data/sect12c_hh_w5.dta',
                        convert_categoricals=False, missing_codes=False)
    other = raw.loc[raw['s12cq02b'].eq(11)]
    answers = other[['s12cq02a', 's12cq02b', 's12cq02b_os']].copy()
    keys = [other[k].map(format_id) for k in ('household_id', 'field_id', 'crop_id')]
    answers.index = pd.MultiIndex.from_arrays(
        [[wave] * len(other), *keys], names=['t', 'i', 'field_id', 'crop_id'])
    return answers


def _household_crop_kg(rows):
    """Match the household report to the national factor on both codes and unit name."""
    from lsms_library.derivations import resolve_callable

    code = rows['UnitCode']
    quantity = rows['Quantity'].astype('Float64')
    unit = resolve_callable(_ETH_MODULE + '_clean_unit_label')(rows['Unit'])
    # Metric weights are defined even if this crop has no entry in the file.
    kg = code.map({1: 1., 3: 100.}).astype('Float64').where(quantity.notna())
    source = pd.Series(pd.NA, index=rows.index, dtype='string')
    source.loc[kg.notna()] = 'metric'
    local = (quantity.notna() & rows['CropCode'].notna() & code.notna()
             & ~code.isin([1, 3, 900]))
    if local.any():
        table = resolve_callable(_ETH_MODULE + '_crop_cf_table')(_FP_WAVE)
        # The existing loader resolves 74 x 62 and supplies the size alias
        # for 113. A codes-only join would double that unit. Harmonized
        # crop names alone would let spinach borrow the factor for kale.
        national = table.loc[table['_national']].set_index(['crop_code', 'unit_cd', 'u'])
        keys = pd.MultiIndex.from_arrays(
            [rows.loc[local, 'CropCode'], code[local], unit[local]])
        kg.loc[local] = national['KgFactor'].reindex(keys).array
        matched = local & kg.notna()
        source.loc[matched] = 'national-extension'
        source.loc[matched & code.eq(113)] = 'national-extension-inferred-size'
    return rows.assign(Quantity_kg=quantity * kg, KgPerUnit=kg, KgSource=source)


def household_crop_production(df):
    """12C, one row per household field and crop line, including repeated field area."""
    out, labels = _household_ag_roster(
        df, 'sect12c_hh_w5.dta', ['field_id', 'crop_id'], '12_months')
    for name, var in [('Crop', 's12cq01b'), ('AreaUnit', 's12cq02b'), ('Unit', 's12cq07b')]:
        out[name] = _household_ag_label(out[name + 'Code'], labels, var)

    for name, var in [('UsedIrrigation', 's12cq08a'), ('UsedFertilizer', 's12cq08b'),
                      ('UsedImprovedSeed', 's12cq08c'), ('UsedCropProtection', 's12cq08d'),
                      ('UsedHiredLabor', 's12cq08e')]:
        answer = _household_ag_label(out[name], labels, var).map(_fp.label_class)
        if (out[name].notna() & answer.isna()).any():
            raise ValueError(f'Ethiopia 2021-22: expected Yes or No in {var}')
        out[name] = answer.map({'yes': True, 'no': False}).astype('boolean')
    # Keep the write-in verbatim beside the original code and value label.
    text = out.pop('AreaUnitOther').astype('string')
    out['AreaUnitOther'] = text.where(text.str.strip().ne(''))
    written = derive_written_square_metres(out.rename(columns={
        'ReportedArea': 's12cq02a', 'AreaUnitCode': 's12cq02b', 'AreaUnitOther': 's12cq02b_os'}))
    area = out['ReportedArea'].astype('Float64')
    scale = out['AreaUnitCode'].map({1: 1, 2: 10_000}).astype('Float64')
    out['Area'] = (area / scale).fillna(written)
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[written.notna(), 'Derivation'] = _AREA_TEXT_KEY
    return _household_crop_kg(out)


def household_livestock(df):
    """12D Q2, current holdings in each reported class, including bee colonies."""
    out, labels = _household_ag_roster(
        df, 'sect12d_hh_w5.dta', ['livestock_code'], 'current')
    codes = out.index.to_frame(index=True)['livestock_code']
    out['Species'] = _household_ag_label(codes, labels, 'Livestock_code')
    return out
