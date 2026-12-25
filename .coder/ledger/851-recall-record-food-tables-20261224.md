# attrs['recall'] is on the food tables it describes (issue 851)

- **Before:** `_finalize_result` attached the country's food recall record to every table
  of the 20 countries with a `recall.yml`, except `food_consumed`. `housing`, `plot_inputs`
  and `nonfood_expenditures` said "7 days, asked once".
- **What the record is about:** every `recall.yml` says in its header that it is about
  the survey's food numbers, and the quotations are from food modules, except four of
  GhanaLSS (1991-92, 1998-99, 2012-13, 2016-17) about the schedule of visits. Cambodia,
  EthiopiaRHS and GhanaSPS have records with no quotation.
- **Now:** `recall.TABLES_WITH_RECORD` lists the tables that carry it: `food_acquired`,
  `food_expenditures`, `food_prices`, `food_quantities`, `nutrition`. From any other table
  `attach` removes the key, so a stored one cannot come back from a parquet.
- **Why a list of tables that keep it:** a new table nobody thought about has no record,
  and `ll.recall()` still has it. With a list of tables that drop it, the new table would
  state a window that is not its own, and nobody would see it.
- **`table` is a required argument of `attach`:** `household_characteristics` was attached
  without a name, which is how a caller forgets.
- **The test asks about food-sounding names only** (food, nutri, consum, diet, meal, calor).
  A new `bednets` table needs no entry; a new `school_meals` fails until it is classed.
- **Not done:** no table was given a window it does not record. `food_security`,
  `food_coping`, `months_food_inadequate`, `people_last7days` and `shocks` have reference
  periods that no column states. (Uganda `nonfood_expenditures` did too, until #2424.)
- **Tables declared since the count** (development 06f9c9ddc to 555f16471): Malawi
  `household_residence`, Uganda `crop_disposition` and Tanzania `farm_participation`. None is
  about the food questions, so none has the record. Nigeria's five new `food_consumed` visits
  have none either; the table states 7 days on every row.
