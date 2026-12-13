# Prior-art ledger - Uganda nested roster and education source (#1288)

Search tier: ripgrep and exact Git objects. Inherits [STANDING.md](STANDING.md).

## §1 Task

Execute the declared contents of the existing Uganda roster and education
helpers at their stock wave adapters. An unchanged timestamp bytecode file
must not supply values under updated Wave and Country keys.

## §2 Existing machinery

| Component | Use |
| --- | --- |
| `local_tools._exec_declared_source_module` | Preserve the existing spec and namespace, executing the current trusted source as established by the top-level and Ethiopian repairs. |
| `Uganda/_/_age_helpers.py` plus each wave's `INTERVIEW_YEAR` | Preserve own reported years, component cleanup, fallback and nominal calendar. |
| `Uganda/_/_education_helpers.py` | Preserve the exact canonical ordinal vocabulary and unlabelled response handling from #171. |
| `tests/test_gh1045_uganda_roster_nonfinite.py` | Existing direct baseline and all seven DOB inputs, nominal-reference and nonfinite regression controls. |
| `Country._finalize_result` and `Wave._input_hash` | Reuse public row/index normalization and the current declared-source keys. |

## §3 Definitions and source constraints

Uganda's direct 2005-06 roster takes its own reported age rather than
invoking the four-component helper. Later roster age retains its nominal
wave timing, not unrelated adult interview dates. Uganda `_/CONTENTS.org`
tracks the different roster and kinship wording, including the true
baseline OTHER response and the later head-or-spouse relation distinctions.
Do not change those scopes or the separate #829 WAITING crop-sale caveat.
The two education adapters still send unmappable float codes to the
documented Unknown category, not to an inferred attainment.

## §4 Invariants

The shipped helper implementations and their inputs stay unchanged. Keep
current tags, declared table grain, gates, stable Wave/Country keys for
unchanged inputs within a version, and existing fallback loaders where
not part of these adapters. No new read route or arbitrary reload behavior.

## §5 Reuse decision

Only replace the nested SourceFileLoader execution in the seven Age and
two education calls with the existing executor. The two synthetic
same-size/mtime source edits are distinguishable fixture markers for
comparing exact current-key cold and warm results. They never change
the packaged helper bodies.

## §6 Open questions

Scope does not certify unrelated nested imports, real age/education
values, a new age/kinship policy or native Windows behavior.
