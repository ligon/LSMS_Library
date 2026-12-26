# Unconverted amounts in a Feature request

Search used ripgrep and Git history, including #2480 and #1911.

## §1 Task, restated
Warn when a caller asks for conversion and the table has no monetary
declaration. Identify the country when a monetary table yields no convertible
columns there. Preserve the existing return values.

## §2 Existing machinery

| Symbol | Location | Use |
|---|---|---|
| `is_monetary_table` | `lsms_library/currency.py:233` | Reuse the shared registry, seed and explicit opt-outs |
| `Feature.__call__` | `lsms_library/feature.py:1525` | Extend the check before dispatch |
| `convert` | `lsms_library/conversion.py:219` | Extend the existing warning before returning the unchanged frame |
| `Country` method | `lsms_library/country.py:12102,12605` | Reuse refusal and country argument |
| `test_a_mark_in_a_country_file_is_also_in_the_shared_file` | `tests/test_monetary_columns.py:79` | Check table as well as column membership |

## §3 Definitions & conventions in force
See STANDING.md §3, `docs/guide/feature.md` under keyword validation,
`lsms_library/data_info.yml` under Columns, `tests/test_monetary_columns.py`
under EXCEPTIONS and `currency._monetary_columns`.

## §4 Invariants & assumptions
See STANDING.md §4. Preserve the signature, top-level validation order (#1911),
single-country refusal and the default index (#2480). Raw columns beside marked
amounts can have arbitrary names. The registry cannot identify them as money.
The audit grid in `bench/feature_audit/scan.py` requests conversion only for
`assets` and `food_expenditures`, both monetary.

## §5 Reuse decision
Retain both existing checks and add one filterable warning category for
unchanged amounts. There is no reason to widen either monetary registry.

## §6 Open questions for the human
None. #2480 retained the default shape for labor and related tables.
