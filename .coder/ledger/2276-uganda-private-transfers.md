# Prior-art ledger for #2276 and #2181, Uganda transfers received

Search tier used was ripgrep and Git. See STANDING.md for the shared baseline.

## §1 Task

Serve the remittances and assistance received questions at their original
grain in all eight Uganda rounds. Keep every recorded local or foreign
answer. The forms do not separate assistance from remittances or identify
the sender's relationship. Named public programmes and outgoing payments
are outside these codes. No totals, household income change or consumption
change belongs to this step.

## §2 Existing machinery

| Symbol | Source | Decision |
|---|---|---|
| `format_id`, `get_dataframe`, `to_parquet` | local_tools.py | Reuse for the GSEC household key and literal wave sources |
| `_finalize_result`, `_join_v_from_sample` | country.py | Leave panel walk and cluster joins to Country |
| `responses` | crop_disposition.py | Reuse the terms, with receipt-specific treatment of a recorded zero after No |
| `Uganda::earnings::gate-zero` | Uganda/_/derivations.yml and uganda.py | Follow the registered derivation and original-field replay pattern |
| `Country.derivation_inputs` | country.py | Return raw identifiers to the existing panel walk |
| `_DEFAULT_MONETARY` | currency.py | Register cash and the estimated value of goods in local currency |
| `Index Info` and `Columns` | data_info.yml | Register the new Feature with the existing household and cluster levels |

## §3 Definitions

See STANDING.md §3, CLAUDE.md and data_info.yml. Uganda CONTENTS says
“Do not treat No as zero or Yes as complete” for annual expenditure items.
“Part E of the form, non-consumption spending (taxes, remittances,
funerals)” describes payments sent. Neither section covers these receipts.
The recall period here is 12 months. A Yes covers cash or goods. It cannot
supply a missing component or tell whether a food gift was consumed.

## §4 Invariants

STANDING.md §4 applies. Keep each answer under its own household and
origin. No row for an absent question. Keep the two exact repetitions,
separately keyed, and flag both copies. Preserve original Yes, No or blank.
Retain both zeros and missing values beside any reported amount. A blank
gate and a Yes in a release missing the amount fields stay distinguishable.

## §5 Reuse decision

An ordinary wave script is needed for the two-component gate derivation
and repeated lines. The single-quantity `crop_disposition.responses`
would classify a zero after No as reported. This table flags any recorded
cell after No and preserves it. An explicit No with both amount cells
empty or absent supplies two derived zeros. One amount never fills the
other. Use the existing raw-input and metadata APIs for traceability.

## §6 Decisions

The 2026-12-26 ruling includes the combined remittances and assistance
categories and keeps domestic and foreign receipts separate. A plain
No supplies zeros marked by a derivation key. All six No answers with
recorded amounts keep those cells. Both repeated 2010–11 No answers
remain separately visible. No other country is changed here.

## §7 Evidence and boundaries

All eight files were checked against native Stata reads. The 48,288
observations match every source answer, including both components and
all blanks. The panel walk changes the household key on 22,637 of them.
Every row joins the sample, and all 40,292 derived observations rejoin
the original fields under the same key. The round-specific replay in
2018–19 has only IncomeSource and s11q04. No amount column exists to
replay. A newly present field for the printed amounts in 2018–19
requires review before applying this rule. See Uganda/_/CONTENTS.org for the source fields and instrument
qualifications.

Each wave names its single input file literally. The shared reader
comes from the same configuration tree via get_formatting_functions
and its declared-source loader (#1288). This keeps a configuration
override from importing a helper in the installed package. The
derivation registry resolves the same source through its own path
loader. The source tree and function name identify the callable.

Only Uganda currently declares this feature. The corpus vocabulary
threshold in data_info.yml therefore does not apply yet. The global
currency registry covers exactly Cash and InKind for this table.
The printed period and origin fields remain attached to each line.

The transfer reader writes the provenance tag on each derived pair.
The shared column schema marks `Derivation` optional. The country
registry gives its meaning and points to the original answers.
The registry test in `tests/test_derivations.py` checks that no
derivation key appears in a country data scheme.
