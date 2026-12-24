# Prior-Art Ledger — Cote d'Ivoire 1985-89: relationship labels follow the questionnaire (issue 2366)

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task
Serve the 13 `REL` codes of the four CILSS waves under the meanings question 3 of section 1A prints. No other column, row or table may change.

## §2 Existing machinery
| symbol | where | use |
|---|---|---|
| `mapping:` of `Relationship` | the four `data_info.yml` | corrected, for the number and the text form of each code |
| `kinship.yml` | `lsms_library/categorical_mapping/` | no key changed: all 13 labels were already there. Its comments no longer name this country's code 6 as "Parent of head or spouse" |
| "X of head or spouse" rule | GH #698 | code 10 is `[null, null, null]` |

## §3 Is the printed list the one in the data?
Checked in each wave on ages, sex, marital status, spouse pointers (`SID`), parent pointers (`F01B`) and `MEMB`; the figures are in
`CotedIvoire/_/CONTENTS.org`. Codes 12 (4 and 5 people) in the last two waves are too few for ages; `MEMB` says none is a household member.

## §4 Found, not changed
- Code 10 holds the grandchildren: the form has no code for them.
- Code 7 also covers stepchildren (`beau-fils/belle-fille` means either); 54 of its 480 people are under 12.
- The wrong list was not copied to any other country. Kazakhstan 1996 has a different wrong list: its code 7, served as a step-sibling, is a
  grandchild, and its code 9, served as a grandchild, is a child-in-law or a parent-in-law.
