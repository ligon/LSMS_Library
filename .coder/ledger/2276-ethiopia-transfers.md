# Prior-Art Ledger — Ethiopia, transfers received (#2276)

Search tier used was ripgrep and Git history. Inherits STANDING.md §0.

## §1 Task, restated

Add the five household interviews to `private_transfers`. Preserve the
individual questions on money, food and other goods, the amount for each
and the three amounts by origin. Distinguish a reported zero, a derived
zero, an absent answer and the absence of the entire section.

## §2 Existing machinery

| Symbol | Source | Use |
|---|---|---|
| `private_transfers` | `lsms_library/data_info.yml:127,2132` and `Uganda/_/uganda_transfers.py` | Shared grain and answer vocabulary. Uganda asks a joint question. Ethiopia has three. |
| `Wave.grab_data` | `lsms_library/country.py:3127` | Project one household file per wave. |
| `labor` | `Ethiopia/_/mapping.py:41` and `ethiopia_employee_pay.py` | Reuse the YAML hook and declared source pattern, including the household keys. |
| `_monetary_columns_at` | `lsms_library/currency.py:206` | Scope the monetary fields to this country. |
| `Country.derivation_inputs` | `lsms_library/country.py` and `Uganda/_/derivations.yml:1` | Replay the source cells for each zero, with the usual household ID walk. |

## §3 Definitions & conventions in force

See STANDING.md §3 and Ethiopia CONTENTS at the 2026-12-26 annual wage
entry, especially the W2 and W3 identifiers and the new panel in W4.
The household forms, PDF pp. 37, 35, 45 and 66 and W5 Sect13-Other
Income rows 3–11, give questions 1, 2 and 4 for sources 101–103.
The last wave says regular income in question 1. Question 3 identifies
people managing the resources. It cannot identify a sender or recipient.

## §4 Invariants & assumptions

See STANDING.md §4. One household visit per wave. Preserve three lines
per interviewed household in the file including blanks. Keep codes in
`transfer_obs`. Exclude the separate institutional aid block. Leave all
parts as reported even if they disagree with a total. Neither consumption
nor income is constructed here.

## §5 Reuse decision

The existing response vocabulary and receipt index fit. The Uganda rule
assigns two zeros to one question. Ethiopia needs one zero per negative
answer in the applicable column, with the other columns left blank. Use
the shared registry, cluster join and currency layer.

## §6 Open questions for the human

Resolved 2026-12-27. Include all five waves, separate types and components
and flag disagreements and incomplete reports. All 70,720 No answers
have no total. One has a zero part. Preserve that partial report and
give it the same derived zero total as the 70,719 plain No answers.

### Phase 3 — verification

A separate reconstruction from the five source files matches every
key and all 77,742 answers on both Country and Feature. Original
responses match the 70,720 derivation inputs. All six monetary columns
match the expected FX and PPP-2017 conversions with the same missing
values. The one partially observed split after No is included in the
2013–14 comparison and the three original source fields are tested
individually for the number of recorded answers, including zero.
