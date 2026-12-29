# Missing-value codes

Surveys often store "don't know", "refused", "not applicable" and "missing"
as numbers next to the real answers: 98, 9999, 99999999 and so on. If such a
code is summed or divided, it contaminates every total and price built from
it. The library decodes these codes to NA when it reads a source file, before
any table sees the data, and reports what it decoded (GH #1983).

## Which codes are decoded

There are three tiers.

| tier | what makes a code a code | where it is recorded | what happens |
|---|---|---|---|
| A | the code's own value label is nonresponse ("Don't know", "NSP", "Refused", "Missing" ...) | `countries/{C}/_/missing_codes_tier_a.yml`, generated | decoded |
| B | a person decided, with evidence (questionnaire, documentation, field maximum, storage width, mass point, an impossible value, an issue) | `countries/{C}/_/missing_codes.yml`, curated | decoded |
| C | suspect, not decided | the same curated file, `tier: C` | counted and warned, never decoded |

The tier-A table is written by `scripts/generate_missing_codes.py`. Do not
edit it by hand. A variable is decoded (`role: decode`) only when **every**
value label it carries is nonresponse. Such a variable holds numbers, and its
labels mark only the codes. A categorical variable with a "Don't know"
category is `role: keep`: that category stays a label, because it reaches a
table as text, not as a number.

### Precision

A code is matched as a number in the precision the column stores. A float32
column cannot hold 99889988, so it stores 99889984; that value is decoded as
the code. Ruling 1 on #1983 counts a single-precision representation as the
code. The same rule applies to float16, nullable `Float32`, float32 categories
and float32 scalars in an object column.

Two exceptions:

- A float64 or integer column holding 99889984 is left alone. Such a column
  can hold the code exactly, so 99889984 there is a number.
- A value that two listed codes share is left alone. 99999998 and 99999999
  are both 1e8 in float32, and 1e8 is also an ordinary number.

A code listed alone keeps its float32 value even when that value is round: if
99999999 is the only code, an ordinary 100,000,000 in a float32 column is
decoded as it, so list such a code only where that value cannot be an answer.

A curated entry may list the float32 value itself. Mali lists
`9999.900390625` beside `9999.9`, because its columns are float64 but hold the
float32 value. Those cells are then reported under the value listed.

## Reading the stored values

```python
from lsms_library.local_tools import get_dataframe
from lsms_library import missing_codes

raw = get_dataframe('Mali/2014-15/Data/EACIALI_p1.dta', missing_codes=False)
with missing_codes.native():          # every read in the block is native
    ...
```

`Country(c).derivation_inputs(...)` and the `food_audit` screens read natively,
because they exist to show what the survey recorded.

## What was decoded

```python
import lsms_library as ll
from lsms_library.missing_codes import missing_code_reports

df = ll.Country('Mali').food_acquired()
df.attrs['missing_codes']
# {'Mali': {'scope': 'source files read', 'cells': ..., 'by_tier': {...},
#           'by_meaning': {...}, 'variables': ...}}
missing_code_reports(country='Mali', table='food_acquired')   # one row per (file, variable, code)
```

- `attrs['missing_codes']` describes the call that served the frame. It counts
  the cells decoded in every variable of the **source files read**, not only in
  the columns the table serves, so it can be large where no served value
  changed. Each `(file, variable, code)` counts once, including when one file
  is read for two rounds, or once with value labels and once as codes.
  `Feature()` carries it per country.
- `missing_code_reports()` is the process ledger: the twin of
  `null_read_reports()` and `datetime_reports()`. A report replayed from a
  cached parquet has `from_cache=True`.
- Every parquet the library writes carries the reports in its schema
  metadata (`lsms_missing_code_audit`). A warm read replays them, so the
  report survives the cache.

## A decoded residence answer counts as present

A decoded code is served as NA, and in `household_roster`'s residence columns
(`MonthsSpent`, `MonthsAway`, `WeeksAway`) an NA used to mean "the question was
not put": the person had left, and `household_characteristics` did not count
them. A refusal is not a move-out (maintainer ruling, 2026-12-18), so the read
marks a person whose residence answer was a decoded code:

- `ResidenceMissingCode` is True for that person, False for the other people
  of the same read, and NA (or the column is absent) everywhere else. Test it
  with `.eq(True)`.
- `household_characteristics` counts a marked person as present. An NA without
  the mark is still excluded, as before.
- A code decoded only as `skip` ("not applicable", "sans objet") is not
  marked: it says the question was not put, as a leaver's NA does, so that
  person is not counted. A code that also carries another meaning (a refusal,
  a don't-know, a missing answer) is marked.
- The residence value itself stays NA (numbers only).

`df_data_grabber` writes the mark for every YAML-path table, and for a script
that calls it. A script that reads its residence variable with `get_dataframe`
and builds the column itself gets no mark. It can wrap the read in
`missing_codes.collect_masks()` and call `missing_codes.residence_mark()`,
passing the mask as collected: it marks rows by position, so slice the frame
only after marking.
No such script reads a decoded residence code today.

Serbia and Montenegro 2002 is the one instance: 99 people refused
`mesecpri`, stored as 99889984 (see Precision above). Mali 2014-15
(`s01q11` 'Manquant', 350 people) and Peru 1994 (`b08` 99, 3 people) also
record a missing residence answer. The read does not decode those, and a
country function maps them to NA, so they are not marked and are still
excluded. Changing that needs its own ruling.

## Mali's 2014–15 housing and coping questions

In `housing`, `RoofMissingCode` and `FloorMissingCode` are True when
the survey recorded `Manquant` for that material. The material itself is
missing. False means a material was reported. A blank question leaves
both the value and the indicator missing.

In `food_coping`, `DaysMissingCode` is True for a recorded `Manquant`
and `Days` is missing. False means a count of 0–7 days was reported.
Zero is an observed answer. `transformations.rcsi` scores only households
with all five counts.

These indicators apply to Mali 2014–15 only. Elsewhere they are absent
or missing in a pooled table. Use `.eq(True)` to select recorded codes.

## The strict lever

`LSMS_CODES_STRICT=1` (also `true` or `yes`) turns a tier-C code that reaches
a read into `MissingCodeError`. Without it, the read warns
`SuspectCodeWarning` and serves the value. It is its own lever, separate from
`LSMS_READ_STRICT`, `LSMS_GRAIN_STRICT` and `LSMS_QUANTITY_STRICT`.

## Writing a curated decision

```yaml
decisions:
  - file: 2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaali_p2.dta
    variable: ms13q03a
    codes: [999]
    meaning: missing            # unknown | refusal | skip | missing, or a list
    tier: B
    when: {variable: ms13q03b, equals: 99}    # optional: only where the unit is 99
    evidence:
      - kind: documentation
        locator: "Niger/_/CONTENTS.org, 2026-12-16 ECVMA food (GH #1997)"
```

Optional keys:

- `pair: {variable: ..., policy: keep | separate-amount}`: what happens to a
  paired amount. The key records the decision; the library does not act on
  it. The wave's hook does the work: under `separate-amount` it calls
  `missing_codes.separate_amount`, which carries a bill with no quantity on
  `u='Value'` (Mali 2014-15 `mapping.py`). A test requires the two
  to agree: every wave with a `separate-amount` decision has a `_/*.py` that
  calls `separate_amount`, and every wave whose hook calls it declares one.
- `served:`: a value served in place of NA.
- `value_labels: {code: label | null}`: see below.
- `note:`: free text.

`load_decisions` and the decode refuse, with `MissingCodeConfigError`:

- an entry without evidence;
- a labelled code (that is tier A, and belongs in the generated table);
- a code that is not a finite number (`true`, a string, NaN, a Stata tag);
- a top level that is not a mapping, or a `decisions:` value that is not a list;
- a `variable:` that is not in the file. A decision that can find nothing would
  otherwise do nothing, silently.

A test checks that every curated `file:` exists or has its `.dvc` sidecar, at
that exact spelling.

**A code that may be label text.** A read that converts value labels (the
default) replaces a labelled code with its label. If the decision's variable
carries a label that is not tier A, for example 97 = "NR", the code can be
label text on one read and a number on the other.

- When that variable holds such text and the code appears nowhere as a number,
  the decode refuses rather than serve "NR" on one read and NA on the other.
- `value_labels: {97: NR}` states the label. The text is then decoded too, so
  both reads agree.
- `value_labels: {97: null}` states that the code has no label. A decision
  that lists several codes is refused on a label read while any one of them
  is unlabelled and absent from the file; state that code as `null`.
- A stated text that matches no cell on a label read, while the variable holds
  label text that is neither tier A nor stated, warns `ValueLabelWarning` and
  names that text. Nothing else changes: that read still serves the text, so
  correct `value_labels`. The warning comes from the read, so it fires on the
  build that reads the file and not on a warm read of the table. It also
  fires when the stated text is right and the file holds no cell of the
  code: a label read cannot tell the two apart.
- A `null` cannot be checked this way. On a label read, a code with no label
  and a code whose label the decision does not state look the same, so check
  the file's value labels before writing `null`.

A variable whose only label text is tier A needs no declaration. Niger
2011-12's quantity is an example: its one label is 99999 "non déclaré".

## Cache cost

Both files are hashed by name into `Wave._input_hash`, and only where they
exist.

- `decode`, `load_tier_a` and `load_decisions` are reached from
  `get_dataframe`, so they are in every table's build fingerprint. An edit to
  them rebuilds the whole corpus cold.
- The reporting and replay code is excluded from the fingerprint, so an edit
  there moves no hash. So is `_warn_unmatched_label`, which only words
  `ValueLabelWarning`.

## Not done

- A decoded **index** key becomes NaN, not `Unknown`. A ruling (comment
  7826866034) asks for `Unknown`, but it is not implemented. Mali 2018-19 has
  24 YAML index uses of variables whose only labels are nonresponse (`grappe`,
  `s01q00a`, `numind`, code -999999999). None changes a served table today.
- The tier-B queue (candidate codes awaiting a decision) is in
  `.coder/ledger/1983-missing-codes-census/tierb_queue.json`.
