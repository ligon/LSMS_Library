# Results of the two sealed tests

Each model was scored once per test. Errors are medians of |log(predicted / market price)|; ranges are nominal 90%, plain coverage.
B1 is the official national PPP carried to the food, B2 the national and B3 the regional median household price, B4 the World Bank's modelled price.

| test | model | cells | error | B1 | B2 | B3 | coverage | pass rule |
|---|---|---|---|---|---|---|---|---|
| main: Mali, Niger, Malawi, Ethiopia | version 1 | 1,758 | 0.126 | 0.294 | 0.182 | 0.157 | 84.2% | **fail** (ranges under 85%) |
| transfer, waves with purchases | version 2 | 5,141 | 0.161 | 0.318 | 0.182 | 0.182 | 88.1% | **pass**, and beats B2 |
| transfer, all waves | version 2 | 7,207 | 0.181 | 0.324 | | | 83.0% | **fail** (ranges) |

B1 to B3 are each shown on the cells they cover. On the cells B2 and B3 cover, the transfer model error is 0.154 (main: 0.124).

- **The transfer verdict line was changed after the main score was known and before any transfer score** (HOLDOUT.md, amendment).
  The original line, over all waves, fails. The seven waves it adds have no usable purchase and the map publishes nothing for them.
- Version 2 differs from version 1 in its ranges only, and was made after the main score.
- On the main test's 317 cells with a World Bank modelled price, that price does about as well (0.111 against 0.121).
- Transfer weak spots: Nigeria, ranges cover 79%; GhanaLSS 2016-17, error 0.37; Guinea-Bissau and Benin, no better than a raw regional median.
- A first transfer run was stopped at a time limit before printing a score. The scorer was then made faster; the main test's output is identical.
