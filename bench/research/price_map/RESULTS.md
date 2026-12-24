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

# Price levels, checked against market prices and the ICP

These checks read the sealed market prices and the ICP's food PPPs outside `score.py`, after both tests had been scored.

- **ICP (`icp_check.py`, details fixed before looking).** Over 16 surveys centred between mid-2016 and 2022, the typical gap is 13%, the largest 28%.
  Among the eight countries that share the CFA franc the two rankings do not agree (correlation -0.26).
- **Referee (`referee.py`, exploratory).** Against an index of real market prices in 11 countries, the gap has a standard deviation of 0.123 for
  `levels.py`, 0.085 for the ICP and 0.045 for household prices of the same foods as the market surveys. So the purchase prices hold up and
  the first between-country index does not. In the franc zone the countries differ by only about 6%, less than the index's own error, so
  a ranking of six countries means little either way.
- **Cause.** Each country keeps its own basket and weights; waves from 1994 to 2024 share one set of food effects; a few cells with unlike goods or wrong pack
  weights (fresh fish, chili) count fully. Taking these in turn moves 0.123 to 0.113 (same period), 0.098 (common weights), 0.091 (robust).
- **Fix, chosen for these reasons and written down before it is run by its builder:** the between-country index compares one common basket (food weights the same for every country),
  among waves centred from mid-2016 to the end of 2022, with cells far from the fit counting less. It was chosen **after** seeing the
  referee, so the referee cannot confirm it. The first index is kept and reported beside it.
- **Regions (`REGIONAL_CHECK.md`, declared before running, run once).** 265 regions, 28 waves. Typical error 0.047 against 0.055 for "no regional
  difference"; the 95% interval of the difference is -0.021 to +0.003, so **the declared rule is not met**. Reported beside it: market on household regional
  levels has slope 0.93 and correlation 0.61 (plain medians: 0.16 and 0.34). The regional index was not changed afterwards.
- **The second index (`levels_between`, common basket), same comparisons.** Typical gap to the ICP 8% (first index 13%), largest 44% (Cambodia, with 42% of food spending covered).
  Gap to market prices in the referee's 11 countries: standard deviation 0.087, against 0.085 for the ICP and 0.123 for the first index. So it is about
  as good as the official figure there, not better, and its design was chosen after the referee was seen. The franc-zone rankings still do not agree (correlation -0.02).

# Independent review, 2026-12-24

A reviewer who had not built any of this rebuilt all 11,713 truth cells and the B1 to B3 errors with separate code, and found no leaked cell and no undisclosed change. Qualifications:

- **Most of the gain over the official level comes from having household purchases at all.** On the same transfer cells the national median household price scores 0.182 and the model 0.154.
- **The main test's 0.126 also uses visible market prices from other places and foods.** From purchases alone (run after scoring, `--market ''`, version 2) the error is 0.150; on the cells of B3
  it is 0.143 against 0.157, which is not a certain difference (-0.039 to +0.009).
- **Without Ethiopia**, as PROTOCOL.md promised: main test 0.140 against B1 0.284, coverage 82.7%. From purchases alone 0.177, no longer certainly better than B2 (0.173 against 0.182).
- **The transfer pass needed both changes made after the main score**: the wider ranges (version 1's cover 84.3%) and leaving out waves with no purchases. The pool mixes Nigeria at 79% with Burkina Faso at 99%.
- **The regional comparison with plain medians rests on one wave.** Without Niger 2011-12 plain medians correlate 0.58 with market prices, the regional index 0.61. The slope of 0.93 has a 95% interval of 0.76 to 1.12.
- **B1 is a fair opponent**: with the ICP's food PPPs it scores 0.302 (main) and 0.318 (transfer), with food-group PPPs 0.281 and 0.308.
- **Malawi's weighed units are doubtful**: they price 0.39 (log) above purchases in stated kilograms.
