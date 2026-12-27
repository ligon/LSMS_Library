# Prior-Art Ledger — monetary fields for private transfers (#2276)

Search tier used was ripgrep and Git. Line numbers refer to 7d4ae7f6d.

## §1 Task, restated

Convert the value of food and other gifts and their geographical splits
in Ethiopia, and Tanzania's combined gifts, on the same basis as Cash
and InKind. Ordinary reads should stay in local currency.

## §2 Existing machinery

| Symbol | Location | Use |
|---|---|---|
| `_monetary_columns_at` | `lsms_library/currency.py:206` | Table-level set plus any country declarations |
| `_all_monetary_columns` | `lsms_library/currency.py:240` | Reads the shared declarations for standalone conversion |
| `convert` | `lsms_library/conversion.py:216` | Existing factor and currency code handling |
| `test_a_mark_in_a_country_file_is_also_in_the_shared_file` | `tests/test_monetary_columns.py:81` | Country-only flags cannot register conversions |

## §3 Definitions & conventions in force

See STANDING.md §3, `lsms_library/data_info.yml` under `private_transfers`,
and the respective household forms. Ethiopian origin amounts are parts
of the reported total. A Tanzanian combined amount includes money and goods.
Foreign-currency reports and raw inputs are outside these declarations.

## §4 Invariants & assumptions

STANDING.md §4 applies. A table-wide monetary column can be absent from
a particular country's output. Uganda and the three EHCVM schemes in
#2541 declare only Cash and InKind from this set. The new names have no
other uses in existing table declarations.

## §5 Reuse decision

Extend the shared optional column declarations. Test the full registry
and its precise intersection with each existing country scheme. No new
conversion method or changes to the rules for native labor earnings.

## §6 Open questions for the human

Resolved in the decisions on #2276 for Ethiopia and Tanzania.

### Phase 3 — verification

The 102 regression checks at 803f1c178 passed, including local currency,
FX and PPP-2017 examples. The independent repeat passed all 29 selected
checks. In separate integration tests both automatic paths agreed with
explicit conversion of all six Ethiopian columns and the three Tanzania
amounts. Tanzania includes 3,922 combined amounts. The counts of present
fields, zero amounts and unknown amounts were preserved.
