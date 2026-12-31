"""SITE Q -- a value that is PRESENT, NON-NULL and IMPOSSIBLE.

The library's content guards, in the order they were built, each check one
thing and stop:

* ``Country._assert_built_required_columns`` / the ``dfs:`` sub-df check --
  is the declared column **present**?
* ``country._audit_index_collapse`` (GH #323) -- is the declared index
  **unique**?
* ``null_read_audit`` Sites R and B (GH #699) -- does the column hold
  **anything at all**?

None of them asks whether what it holds is **possible**.  Tanzania's
``crop_production`` 2020-21 reports a single household harvesting
**7,500,000 kg of coconuts** from one plot -- 7,500 tonnes, on a smallholding.
The value is present, non-null, correctly typed, on a unique index, in a table
that grades ``sane``, and nothing anywhere says a word about it (GH #857).

WHAT IT PRINTS (GH #2354).  Counts, never a row: a warning or strict error gives
its class, country, wave, table, field and counts, so an ordinary job's log
stays short and readable.  :func:`quantity_reports` holds the rows, and
``LSMS_QUANTITY_DETAIL=1`` prints examples.

WHAT THIS DOES NOT DO -- and it is the first thing to say.  It **counts and
NAMES**.  It never clips, never rescales, never NaNs, never drops.  That is
the same contract ``transformations._screen_reported_factors`` states for the
reported ``KgFactor`` ("A rejected value is NEVER clipped or rescaled --
inventing a weight is the failure this whole design exists to avoid"), and it
is not a stylistic echo: an unclipped implausible value is a *defect you can
still see*, while a clipped one is a defect that has been given a plausible
disguise and a signature.  :func:`check_quantities` returns its input frame
unchanged, always and by contract.  The EPAR do-files' remedy for this exact
Tanzania wave -- ``replace kg_harvest = . if strmatch(hhid, "0015-001-001") &
plot_id==4`` (``EPAR_UW_Tanzania_NPS_W5.do:578``) -- is doubly out of bounds
here: it deletes, and it deletes from a hand-written list of household ids.

THE RULE, AND WHY EVERY NUMBER IN IT.  A row is reported when

    Quantity > QUANTITY_OUTLIER_K x reference(row)

where ``reference`` is the :data:`QUANTITY_REFERENCE_QUANTILE` (0.90) of the
**strictly positive** values in the row's **comparison cell**, lifted to a
floor of one native unit (:data:`QUANTITY_REFERENCE_FLOOR`).  The cell is the
finest of ``(t, u, j)`` -> ``(t, u)`` -> ``(t)`` that holds at least
:data:`QUANTITY_MIN_CELL` strictly positive quantities -- a zero neither
defines the scale nor counts toward the floor (GH #1259) -- so its quantile is
positive by construction.  The ladder is
``transformations._survey_median_factors``' fine-to-coarse shape, and like it
the ladder **never pools across ``t``**: a thin module does not borrow a thick
one's licence.

*Why the 90th percentile and not the 99th.*  MEASURED, and the binding case is
Tanzania's own second-worst row.  In the cell ``(2020-21, kg, Timber)``, n=37::

    p99 = 2,632,000   <- 66% of the very row under test: eaten by the outlier
    p95 =    70,800   <- dragged up by the SECOND outlier (200,000)
    p90 =    23,088   <- clean; the 4,000,000 row is 173x it

A percentile at rank ``q*(n-1)`` is immune to the top ``(1-q)*(n-1)`` values,
so at the 30-row floor p99 is immune to nothing, p95 to 1.45 values and p90 to
2.9.  Under a p99 reference the 4,000,000 kg Timber row GH #857 names does not
fire at any threshold that leaves the rest of the corpus quiet.  The 37 are the
cell's POSITIVE rows, and the immunity is counted in measurements: once PR
#1263 serves Tanzania's recorded "not harvested" answers as ``0 kg``, the same
cell holds 346 rows, 309 of them zero, and the argument above survives only
because zeros no longer enter the quantile (next paragraph).

*Why only strictly positive values count -- in the quantile AND in the 30-row
floor (GH #1259).*  A recorded zero ("did not harvest") is a legitimate served
value, but it says WHETHER, not HOW MUCH: it carries no information about the
size of a harvest in its cell, so it may not define the scale others are
judged against.  Counted, zeros collapse the reference wherever they dominate
a cell.  Measured on PR #1263's Tanzania build: Timber/kg 2020-21 is 309 zeros
of 346 rows and its p90 falls from 23,088 kg to 17 (2019-20: 104 of 117, to
56), so a 2,000 kg harvest fires at 117x and sixteen ordinary harvests are
named -- 13 Timber, one each of Citrus, Coconuts and Ripe Bananas.  With zeros
excluded the offender set is exactly development's 14.  And whether a zero
reaches a cell at all depends on a unit CONVENTION that differs by country
(Tanzania and Ethiopia key a zero harvest ``kg``, Malawi leaves ``u`` missing,
Uganda writes ``Unknown`` / ``Others specify``, Nigeria and Niger ``Unknown``);
a plausibility screen must not depend on that.

The floor counts positives too, for the reason the floor exists: a thin cell
cannot manufacture a reference, and zeros do not thicken a cell -- 300 zeros
and 5 harvests are 5 measurements of scale, not 305.  The corpus has the case
that separates the two readings exactly once (2026-10-23: no
``crop_production`` row on the cold build, one row across the 2026-10-19
``food_acquired`` and ``plot_features`` builds): Malawi ``food_acquired``
2016-17, ``Maize Ufa Mgaiwa`` with no unit, is 45 zeros and a single 3,200.
Counting zeros toward the floor but not the quantile makes that row its own
reference (ratio 1, silent); counting measurements drops it to the wave rung,
reference 10, where it fires at 320x.  A zero row is still compared against
its cell's reference -- it can never exceed a positive one -- but it is never
part of the scale.  ``_cell_references`` masks it to ``NaN`` before
:func:`_group_stats`, which stays a faithful finite-value ``Series.quantile``.

Before #1259 the quantile itself had to be strictly positive (a cell whose
90th percentile is zero carries no scale; cost of omitting that, measured: six
Malawi rows of 2-30 units fired at ratio ``inf``).  A quantile of positive
values is positive by construction, so that condition is now implied, and is
kept in the code only as a guard against the mask being loosened.

*Why the reference is still floored at one unit -- and what #1259 did to the
case that motivated it.*  The red team found Uganda 2010-11 pooling every crop
sharing ``u='Others specify'`` into a ``(t, u)`` cell whose p90 was **0.6**,
and eight ordinary harvests named at 66x to 500x it; the floor removed four of
them.  That p90 was itself a zero artefact: the cell is 697 zeros of 775 rows,
its positive p90 is 92.7, and under #1259 the remaining four (Rice 300, Ground
Nuts 150, Sugarcane 150, Pumpkins 105) stop firing too.  On
``crop_production`` the floor now changes no verdict at any K (the sensitivity
sweep, re-run 2026-10-23); on the 2026-10-19 builds it still binds on
``food_acquired`` (2 rows) and ``plot_features.Area`` (8 rows), where a
cell's positive p90 can sit below one native unit, so it stays.

*Why K = 100 -- and the honest part: THERE IS NO GAP.*  ``null_read_audit``
could set its trigger "in the gap" because one existed (corpus max 28.3% of a
frame's columns all-null, every known-bad parse >= 40%).  Here there is none.
Re-measured under #1259 on a cold build of development (``9a0ed5f3c``,
2026-10-23, all sixteen ``crop_production`` countries): over the 604,269 rows
with a reference -- every row with a finite quantity; the other 68,192,
GhanaLSS's 37,280 among them, have none and are never judged -- the ratio
``Quantity / reference`` runs::

    p90 = 1.0    p99 = 3.6    p99.9 = 20.0    p99.99 = 188.5   max = 11,029

-- smooth, with no discontinuity near the top.  (The 2026-09-09 figures, on
fifteen warm countries and the pre-#1259 rule: p99.9 = 21.0, p99.99 = 233.7,
max = 14,286 -- the max was Niger's ``999999`` sentinel, since stripped.)  So
100 is a **stated tolerance, not a discovered boundary**, and it is stated as:
two orders of magnitude above what nine in ten comparable rows report; five
times the corpus's own 99.9th percentile of that ratio; and below 173.3, where
the 4,000,000 kg Timber row sits, so the rows the issue names actually fire.
The sensitivity is smooth and is recorded so the choice stays re-checkable --
K=30 -> 380 rows, K=50 -> 228, K=100 -> 120, K=150 -> 75, K=300 -> 37 (the
pre-#1259 rule on the same build: 401, 240, 129, 81, 39; 2026-09-09: 417,
261, 151, 90, 49).

HISTORICAL FIRING BENCHMARK -- **every** country declaring ``crop_production``,
cold-built at development ``9a0ed5f3c`` on 2026-10-23 and read with
``pd.read_parquet`` exactly as the #857 sweep reads it (the shared warm cache
graded ``stale`` against that commit for all sixteen).  (The first version of
this table listed five and was read as the corpus; the measuring script had a
hardcoded country list while its own README said it globbed ``data_root()``.
It globs now.)  "pre-#1259" is the previous rule on the same frames:

=============  =========  =========  ======  ==========
country             rows  pre-#1259   fired  audit cost
=============  =========  =========  ======  ==========
Benin              9,056          2       2        6 ms
Burkina_Faso      15,593          1       1        9 ms
CotedIvoire       22,223         16      16       14 ms
Ethiopia          85,519         10      10       59 ms
EthiopiaRHS       17,523          2       2        4 ms
GhanaLSS          37,280          0       0        0 ms
GhanaSPS          25,109          7       7       15 ms
Guinea-Bissau     12,173          1       1        7 ms
Malawi           135,078         20      19       84 ms
Mali              35,060         18      18       27 ms
Niger             47,123          1       1       25 ms
Nigeria           62,844          9       5       44 ms
Senegal            8,428          1       1        6 ms
Tanzania          14,126         14      14       11 ms
Togo              11,565          1       1        8 ms
Uganda           133,761         26      22       96 ms
**total**    **672,461**    **129** **120**
=============  =========  =========  ======  ==========

These row counts, firing counts and timings describe that dated build, not
the current corpus.  In particular, Nigeria's 62,844-row frame predates
GH #843's Farm-level sales and GH #1433's retained harvest lines (2026-11-04);
see ``countries/Nigeria/_/CONTENTS.org`` for the subsequent measurements.

GhanaLSS carries no finite ``Quantity`` at all (a Site B matter, not this
one's).  #1259 removes nine rows and adds none.  All nine sat in cells their
zeros had collapsed: Uganda 2010-11's four ``Others specify`` rows (above);
Nigeria 2011Q1's four ``Maize``/``Unknown`` rows (1,800, 500, 200, 200), judged
against a reference of 1.2 from a cell of 60 zeros and 7 harvests, which now
falls to the wave's ``Unknown`` cell (reference 890); and Malawi 2016-17
Pigeon Pea 500 in ``Other (Specify)``, whose 5 zeros put it at 106.4x and
which now sits at exactly 100x.  The ladder moves 3,394 rows (0.5%) and every
move is toward a cell that has a scale: 943 from ``(t,u,j)`` to ``(t,u)``
(their crop cell now holds fewer than 30 harvests) and 2,451 Uganda rows from
``(t)`` to ``(t,u)`` (their unit cell was more than nine-tenths zeros, so its
p90 was 0; its harvests now give it one).  No finite row loses its
reference.

120 of 672,461 rows (0.018%), appearing only on the country being read, is a
work queue rather than a firehose -- the same reading ``null_read_audit`` gives
its own 86 Site-B findings.  Two rows larger than GH #857's headline case turn
up in countries nobody had looked at: **Benin 2018-19 Coton 12,500,000 kg**
(``i=220065``, plot 1_2, x1,785.7) and **CotedIvoire 2018-19 Cocoa 1,500,000**
(``i=600009``, x750).

THE SECOND TABLE -- ``food_acquired.Quantity`` (GH #884), added once the #874
Ethiopia per-source read un-suppressed 1000x data-entry unit slips that only a
warm-time screen can name (2011-12 Onion ``Q2 = 1,400 Gram`` beside
``Q3 = 1,400,000 Tuba``).  Same rule, same constants, measured the same way on
every country holding a warm L2-country ``food_acquired`` parquet.  Re-measured
under #1259 (2026-10-23) on the shared warm cache of 2026-10-19 -- which grades
``stale`` against development ``9a0ed5f3c``, so these describe those builds,
not a fresh one; "pre-#1259" is the previous rule on the same frames, and the
#884 census of 2,005 rows predates both:

=============  ===========  =========  ======  ==========
country               rows  pre-#1259   fired  audit cost
=============  ===========  =========  ======  ==========
Benin              187,930          0       0      129 ms
Burkina_Faso       765,816          7       7      321 ms
Cambodia            38,201          0       0       14 ms
CotedIvoire        296,945          0       0      160 ms
Ethiopia           326,456        132     126      173 ms
EthiopiaRHS         54,905          0       0       23 ms
GhanaLSS         5,340,606        294     294    2,941 ms
GhanaSPS           407,929         18      18      265 ms
Guatemala          215,982         35      35       86 ms
Guinea-Bissau      126,925          0       0       75 ms
Malawi             971,531        216     216      573 ms
Mali               431,046      1,105   1,105      216 ms
Niger              239,877          0       0      102 ms
Nigeria            595,725         82      82      298 ms
Panama             570,942         32      32      285 ms
Senegal            436,576          0       0      234 ms
Serbia             200,046          0       0       81 ms
Tanzania           251,730         70      70       82 ms
Togo               112,445          1       1       49 ms
Uganda             355,571         12      12      186 ms
**total**     **11,927,184**  **2,004** **1,998**
=============  ===========  =========  ======  ==========

1,998 of 11.93M rows (0.017%).  Zeros are rare here (3,911 of 11.24M finite
quantities, against 24,203 of 604,269 in ``crop_production``), and #1259 moves
one cell (below).  The headline is dominated by two known artifact families
itemised below -- Mali's single repeated-sentinel family (1,105) and
sentinel-unit rows (78) -- so the DISPERSED residual is ~815 findings; read the
rate as a work-queue size, not a calibration.  Three features of the census a
reader should know before treating any of these counts as calibration:

* **Ethiopia's 132 (65/25/32/8/2 by wave)** was the reviewer's own figure,
  reproduced exactly -- the cell the issue was written around.  Under #1259 it
  is **126 (59/25/32/8/2)**, and the six that leave are a real cost, stated
  rather than hidden: 2011-12 ``u='Unknown'`` rows of 500,000 to 8,120,000
  (Chick Pea, Chat/Kat x2, Barley, Maize, Sorghum).  Their ``(t, u)`` cell is
  220 zeros and 32 positive values, and SIX of those 32 are these slips --
  more than the 3.1 values a p90 over 32 is immune to -- so the positive p90 is
  698,000 and they fall to x0.7-x11.6.  Before #1259 the 220 zeros dragged the
  p90 to 1,000 and the slips fired at x500-x8,120: caught, but by the same
  collapse that names a 2,000 kg Timber harvest, not by a scale.  It is the
  repeated-sentinel blind spot described below, no longer masked.
* **Mali's 1,105 is 1,104 rows of a single wave** (2014-15), and the wave is a
  REPEATED SENTINEL, not 1,104 outliers: 1,149 rows of that wave are keyed at
  or above 9,000 -- ``9999``, ``9999.9``, ``10000``, ``10001``, ... -- an
  unstripped missing-value code of exactly the kind this docstring's sentinel
  section describes for Uganda's ``99999`` and Niger's ``999999``.  At ~0.9%
  of the wave the sentinel cannot saturate its cells, so the screen sees it;
  that is the stated accident of keying frequency, and stripping it is a
  separate job (the Burkina Faso ``u='Unknown'`` passage-2..4 fix of #842 is
  the pattern).
* **Sentinel-unit rows are judged, deliberately.**  ``u='Unknown'`` /
  ``u='Value'`` rows contributed 96 of the #884 census's 2,005 (18 Unknown --
  twelve of them Burkina Faso 2014 rows escaping a zero-scale ``(t,u,j)`` cell
  onto the pooled ``t`` rung; 77 Value, all GhanaLSS, mostly 1998-99/2005-06
  pre-redenomination currency slips like Sugar 1,350,000,000 at x270,000; one
  Panama ``7777.7`` sentinel).  Re-measured under #1259 they are 78 of 1,998:
  the same 77 GhanaLSS Value rows and one Uganda Unknown.  The Burkina Faso
  twelve and the Panama sentinel no longer fire on the 2026-10-19 builds (a
  data change, not #1259); Ethiopia's six Unknown rows are #1259's (above).
  A sentinel unit has no scale, so a ratio to a
  p90 is meaningless as a MAGNITUDE -- but the value in the ``Quantity``
  column of such a row is not a quantity at all, and the ratio is a
  serviceable detector of a value that was keyed with the wrong number of
  zeros.  Excluding them would silence exactly the GhanaLSS 2005-06 currency
  slips.  They stay in; the recommendation for anyone *acting* on the list is
  to read a sentinel-unit firing as "wrong zeros or unstripped sentinel", not
  "harvest too large".

COST on this table, same spy method (#884, before #1259): 151 ms inside the
Ethiopia warm read (4% of 3.9 s), 3,013 ms inside the 85 s GhanaLSS read of
the corpus's largest frame (3.5%).  Not re-measured inside a read for #1259;
timed in isolation, base and branch interleaved in one process, the mask costs
nothing measurable: Ethiopia 187 vs 184 ms, GhanaLSS 2,886 vs 2,894 ms.

COST, measured INSIDE the read rather than by differencing two timed reads on
a loaded machine (a spy on the hook, best of five, warm cache): Uganda 83 ms of
a 2,157 ms warm ``crop_production`` read (4%), Malawi 65 ms of 1,391 ms (5%),
Tanzania 9 ms of 643 ms (1%).  The first implementation cost 196 ms on Uganda
and was rewritten (:func:`_group_stats`, :func:`_axis`) to 65-83 ms after the
red team measured the read-path delta.  Re-measured at #1259 (2026-10-23, same
spy, warm reads of a development build): Uganda 72-77 ms of a 1,033-1,046 ms
read (7%), Tanzania 9-13 ms of 123-164 ms (8%) -- the same under either rule,
alternating base and branch runs; the read got twice as fast, the audit did
not.  The ``np.where`` that implements #1259 runs once per call, not per rung.

DELIBERATELY NO ALLOWLIST, for the reason ``country._grain_strict`` gives: an
allowlist is the same disease with a registry.  A cell that is loud and
legitimate stays loud until the data or the config can say why.

WHAT A SENTINEL DOES TO A DISTRIBUTIONAL SCREEN -- the useful case, because
the corpus supplies it twice with opposite outcomes.

Uganda used to carry 3,097 rows whose ``Quantity`` was exactly ``99999``, the
2009-10 missing-value sentinel.  Before GH #861 stripped them at the source,
**seven** of them fired here, across **two** cells (2009-10 Millet /
``u='Unknown'``, p90 2.8, and Sorghum / ``Plastic Basin (15 lts)``, p90 12) --
the two cells the sentinel did NOT saturate.  In every other cell it appeared
in, 99999 *was* the 90th percentile, so the rows were not distributional
outliers by any honest reading and the screen said nothing.  (An earlier draft
of this file said "nine, in one cell"; two of those nine were genuine
Sugarcane rows.  Corrected by the red team, 2026-09-09.)  Since #861 landed,
Uganda fired 25 rather than 36 and none of them is a sentinel (22 under
#1259 on the 2026-10-23 cold build; still none a sentinel).

Niger was the same signature, unfixed when this screen landed: **eleven**
rows of exactly ``999999`` in 2011-12, ``u='Unknown'``, Mil / Sorgho / Niebe /
Riz Paddy, which DID fire (x14,285.7 on the ``t`` rung) because eleven rows
cannot saturate a wave.  They were 11 of Niger's 28 firings and the corpus's
largest ratio.  They have since been stripped at source (none in the
2026-10-23 cold build, where Niger fires once).  A REPEATED SENTINEL IS NOT A
LONE EXTREME: whether this screen sees one is an accident of how often it was
keyed, which is exactly why stripping it is a separate job with a separate
issue.  The same accident governs CONTAMINATION in a thin cell: a p90 over
``n`` measurements is immune to only ``0.1*(n-1)`` bad ones, and Ethiopia's
2011-12 ``Unknown`` food cell (six slips in 32) is past it.

Separately, Malawi's ``50 kg Bag`` rows reporting 2015 / 2016 / 2018 / 2019
bags are the calendar-year-keyed-into-a-numeric-field signature that
``transformations._KG_FACTOR_YEAR_BAND`` documents for reported factors; four
were caught here by the ratio alone when this screen landed (six on the
2026-10-23 cold build), and no second rule is added for them -- that would be
scope creep, and it is recorded in the ledger instead.

NEW TABLES, NOT NEW CORRECTIONS (GH #1482 / #1485). ``plot_inputs.Quantity``
now takes the upper screen in its reported unit; purchased/gift quantities
can have their own units and are not included. Livestock takes the head-count
columns declared across all sixteen schemes, each stock/flow independently.
``animal`` identifies species; a thin species NEVER falls to an all-species
reference. Household herd totals without that axis are not species counts.
Both new screens keep any supplied country, wave, period, season, visit and
unit at every rung. Inputs try crop within input, input, then that fixed
boundary cell. Existing screened tables keep their original ladder unchanged.
The constants and arithmetic are reused, but no firing-rate or source-error
claim for these extensions has been established by the source-free schema and
invented-input checks. Thin cells can go unjudged, and a repeated suspect value
can still set its own p90. Absence of a warning is not validation. See ledger
``1482-1485-quantity-diagnostics.md`` for the census and source-validation gates.

SOLD AMOUNTS AND NATIVE SALE PRICES (GH #1569). ``Quantity_sold`` uses its
explicit ``Unit_sold``, never harvest ``u``. ``Sale_price`` is a diagnostic
name for ``Value_sold / Quantity_sold`` per that sold unit, computed only for
finite positive amounts; it is never added to the served frame. The existing
p90/support/tolerance arithmetic is reused, trying crop then pooling crops
within the same supplied country, wave, season, sold unit and sold condition.
Sold unit/state are never dropped or borrowed from harvest labels. Farm-level
rows participate. Missing/unknown sold units, unusable amounts and cells below
the positive-support floor remain unassessed and silent, under the existing
no-reference contract. A disagreement between harvest and sold units remains
unresolved; an outlier names both labels and uses the sold label AS REPORTED,
not as established physical truth. Only the upper tail is added by default.
No real-data firing rate or runtime cost has been measured for this extension;
see ledger ``1569-sold-diagnostics-remote-task.md``.

THE SURVEY KILOGRAM AGAINST ITS SALE PRICES (GH #1559, ruling @ligon 2026-11-12,
"GH1559 price-implied kg per unit for crops", "Also build a rung", part 1).  Site Q
judges a total against other totals, and ``kg_survey_off_label`` judges a survey
kilogram per unit against the mass its unit's label STATES; neither can see a
survey kilogram per ``Tiya`` or ``Botte``, which is most of Niger's survey kilograms.
:func:`audit_survey_kg_prices` names a row whose ``Quantity_kg / Quantity`` lies
outside 0.1x-10x (:data:`SURVEY_KG_PRICE_BAND`) of the PRICE-IMPLIED kilograms per
unit: the median price per unit of the same wave's and crop's sales in that unit,
over the median price per kilogram of its sales in ``Kg`` or in a unit stating its
mass, read at that mass (the ruling's baseline, "kg sales plus sacks at stated
mass").  Both sides need :data:`SURVEY_KG_PRICE_MIN_REPORTS` /
:data:`SURVEY_KG_PRICE_MIN_BASELINE` sales and a spread within
:data:`SURVEY_KG_PRICE_MAX_SPREAD`; the product state is matched where both the sale
and the harvest record one.  Only a unit stating NO mass is judged, so this screen
and the label screen never name the same row.  It is Site Q's concern (a value
present, non-null and implausible), so it rides Site Q's channels: the ledger,
:func:`quantity_reports` (``site='survey-kg-price'``, ``column='kg_survey'``, a
diagnostic name as ``Sale_price`` is), ``LSMS_QUANTITY_STRICT``, and a warning class
of its own that subclasses :class:`QuantityImplausibleWarning`.  It is the item
#1559's body names as missing ("not on Site Q's channels").  A flag and not a
verdict: the reference has measured biases (survey kilograms 1.1-1.4x it at the
median; state; sacks at their stated mass; sellers' prices), set out in the #1559
rung design memo.  Measured cold (2026-11-13, burst jobs 41275992 / 41276357), on the
two countries serving ``Quantity_kg`` on development ``f138a3d61``.  Niger judges 1,932 / 6,394 / 9,020 rows in
2011-12 / 2014-15 / 2021-22 and names 12 / 115 / 30 (low 6 / 26 / 2, high 6 / 89 /
28), median survey / implied 1.14 / 1.13 / 1.25; 2018-19 asks no kilograms.  Mali
judges 1 row and names none.  Cost 47 ms of a 659 ms warm Niger read, 41 of 658 on
Mali (a first cut on row text cost 314 ms and was rewritten on integer codes).
Any other country that serves ``Quantity_kg`` is judged too: with the 2026-11-13
Nigeria stream, Nigeria 2016Q1 serves 8,507 such rows, 5,520 judged, none named,
median 1.25 (red team, jobs 41278029 / 41278382).

A REPORTED ``KgFactor`` AGAINST THE SAME PRICES (GH #1755, ruling @ligon 2026-12-11,
R20 b, "the #1755 screen only; prices stay comparison evidence").  The screen above
never judges a factor the instrument wrote per unit (Mali 2017-18's ``s7fq13d``,
21,039 rows on the ``reported`` rung, GH #1749).  :func:`audit_reported_kg_factor_prices`
judges a positive ``KgFactor`` on a positive ``Quantity``, in a usable unit stating no
mass, against the same reference (:func:`_sale_price_reference`: sales, rungs, floors,
spread gate and band, unchanged).  Its own site (``'reported-kg-factor-price'``,
``column='KgFactor'``) and warning subclass (:class:`ReportedKgFactorPriceWarning`), on
Site Q's ledger, accessor and lever, so its rows are never counted with the survey
screen's.  It READS ``transformations._screen_reported_factors`` to say whether each
judged factor passes the existing reported-factor rules (``accepted``) or is already
refused by them (``rejected``), and whether the row's served kilograms come from
``Quantity_kg`` instead; it never applies, changes or refuses a factor.  The opt-in
rung of GH #1559 (``transformations.harvest_kg_factors(price_implied=True)``) serves this
reference; this screen does not.

PLOT LABOUR PERSON-DAYS (GH #1960).  ``plot_labor.PersonDays`` takes the upper
screen.  Family, hired and other labour are separate questions on separate
scales, in both directions: Malawi 2019-20's positive p90 is 112 family, 24 hired
and 14 other days, while Togo 2018's is 107 family and 478 hired.  So a cell never
pools labour sources, nor seasons.  Stage and worker are kept where the cell holds
the positive-support floor, and otherwise the cell is country, wave, any season
and source (:func:`_screen_cells`).  ``labor_obs`` names the row and never enters
the cell.  Measured cold (2026-12-18, the 15 countries declaring ``plot_labor``,
development ``5f4dfd09b`` against it with this screen): 907,857 of 912,499 rows
judged (the rest have no finite ``PersonDays``), 48 named in 13 reports and 8
countries (Ethiopia 14, Benin 13, Mali 8, Malawi 6, Burkina Faso 2, Cote d'Ivoire 2,
Uganda 2, GhanaSPS 1).  Every served frame is equal to base.  Malawi 2019-20's
15,000 hired days on one plot (case 104011740093, GH #1960's example) are named at
625x a reference of 24.  Cost 41-43 ms of a 1.0-1.1 s warm Ethiopia read, the
largest frame (272,925 rows).  A flag, not a verdict: whether a large total is
real is a separate decision.

CROP DISPOSITION (GH #2263, ruling Q8 of 2026-12-22).  ``crop_disposition``
takes the upper screen on ``Quantity``, ``Quantity_kg`` and ``Value`` and the
lower on ``Quantity`` and ``Quantity_kg``; ``Percent`` is never screened.  A use
(consumed, given, sold, stored ...) is its own question on its own scale, so no
cell pools uses, countries, waves or, where two sections of a form ask the same use
(Ethiopia's 11 and 12, GH #2125: ``source_variable``), questions: the ladder is ``(t, use, u, j)`` ->
``(t, use, u)`` -> ``(t, use)`` (:func:`_screen_cells`), the crop and then the
unit dropped where the finer cell is thin.  Report-only, like every screen here;
``crop_valuation`` (GH #2015 stage 2) reads the same verdicts through
:func:`implausible_quantities` to decline to value or to price from a flagged
row.

CACHE.  Like ``null_read_audit`` this is pure reporting -- it provably returns
its input unchanged -- so its entry points are listed in
``_build_registry._EXCLUDED_CALLABLES`` and its ledger in
``_EXCLUDED_CONSTANTS``.  Measured both ways: with the exclusions, adding this
module and its call site moved **0 of 12** probed ``Country._table_cache_hash``
values and **0 of 5** ``build_transforms_fingerprint`` values.  The #1259 rule
change, measured the same two ways: a full census, development against the
branch, moved **0 of 549** L2-country hashes, **0 of 40** build fingerprints
and **0 of 2,109** L2-wave input hashes; a stash probe of the #857 pairs moved
**0 of 17**.
"""

from __future__ import annotations

import os
import warnings
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

import numpy as np
import pandas as pd

__all__ = [
    "QuantityImplausibleError",
    "QuantityImplausibleWarning",
    "SurveyKgPriceWarning",
    "ReportedKgFactorPriceWarning",
    "SaleAboveHarvestWarning",
    "SaleValueAboveHarvestValueWarning",
    "PurchaseAboveUseWarning",
    "QUANTITY_OUTLIER_K",
    "QUANTITY_MIN_CELL",
    "QUANTITY_REFERENCE_QUANTILE",
    "QUANTITY_REFERENCE_FLOOR",
    "QUANTITY_LOW_REFERENCE_QUANTILE",
    "SURVEY_KG_PRICE_BAND",
    "SURVEY_KG_PRICE_MIN_REPORTS",
    "SURVEY_KG_PRICE_MIN_BASELINE",
    "SURVEY_KG_PRICE_MAX_SPREAD",
    "audit_near_zero",
    "audit_quantities",
    "audit_reported_kg_factor_prices",
    "audit_survey_kg_prices",
    "check_quantities",
    "quantity_reports",
    "reported_kg_factor_price_factors",
    "survey_kg_price_factors",
]


_QUANTITY_STRICT_ENV = "LSMS_QUANTITY_STRICT"
#: GH #2354 (ruling @ligon 2026-12-23): emitted text is aggregate only; ``1``,
#: ``true`` or ``yes`` adds the example rows.  Anything else keeps them out.
_QUANTITY_DETAIL_ENV = "LSMS_QUANTITY_DETAIL"
#: The default, in this one place: ``"1"`` would make row detail the default.
_QUANTITY_DETAIL_DEFAULT = ""
_SITE_Q_AUDIT_SUMMARY = ContextVar("lsms_site_q_audit_summary", default=False)


@contextmanager
def _site_q_strict_audit_summary():
    """Use a publishable strict diagnostic for one reporting build."""
    token = _SITE_Q_AUDIT_SUMMARY.set(True)
    try:
        yield
    finally:
        _SITE_Q_AUDIT_SUMMARY.reset(token)

#: How many times its comparison cell's :data:`QUANTITY_REFERENCE_QUANTILE` a
#: value must exceed before it is reported.  See the module docstring for the
#: measurement -- and for the statement that the ratio distribution has no gap,
#: so this is a stated tolerance rather than a discovered boundary.
QUANTITY_OUTLIER_K = 100.0

#: Smallest comparison cell that may supply a reference, counted in STRICTLY
#: POSITIVE values (GH #1259: zeros do not thicken a cell).  A thinner cell
#: falls to the next rung of the ladder; if no rung qualifies the row is not
#: judged.
QUANTITY_MIN_CELL = 30

#: The cell statistic.  0.90 rather than 0.99/0.95 because at the 30-row floor
#: only the 90th percentile is immune to the two or three contaminating values
#: a defective cell actually carries -- measured on Tanzania's Timber cell.
QUANTITY_REFERENCE_QUANTILE = 0.90

#: Smallest reference the ladder may hand back, in the row's OWN unit.  A cell
#: whose 90th percentile is below one unit is not describing a scale -- it is
#: describing a junk unit label under which nine rows in ten record less than
#: one of whatever it is.  Uganda 2010-11 pooled every crop sharing
#: ``u='Others specify'`` into a cell with p90 = 0.6, and eight ordinary
#: harvests (Rice 300, Ground Nuts 150, ... Sugarcane 66) were named at 66x to
#: 500x it.  Strict positivity did not catch them: 0.6 is positive.  The floor
#: is stated in native units deliberately -- there is no cross-unit conversion
#: here and inventing one would be the very thing ``harvest_kg`` exists to do
#: carefully.  GH #1259 found that 0.6 was a ZERO artefact (697 zeros of 775
#: rows; the positive p90 is 92.7), so on ``crop_production`` the floor no
#: longer changes any verdict; it still binds on ``food_acquired`` and
#: ``plot_features.Area`` (module docstring), and stays.
QUANTITY_REFERENCE_FLOOR = 1.0

#: The lower tail's cell statistic (GH #1493): the upper rule's p90 mirrored, so
#: it is just as immune to a few contaminated rows.  Only a positive value is
#: judged and a zero never sets the scale, so a recorded "none" is never near zero.
QUANTITY_LOW_REFERENCE_QUANTILE = 0.10

#: GH #1559 (ruling @ligon 2026-11-12, "GH1559 price-implied kg per unit for
#: crops", "Also build a rung", part 1).  A SURVEY kilogram per unit
#: (``Quantity_kg / Quantity``) outside this multiple of the PRICE-IMPLIED
#: kilograms per unit is named.  It is the label screen's band
#: (``transformations.SURVEY_KG_LABEL_BAND``, ruling 2026-11-05), so the two
#: halves of #1559 judge on one footing; a test pins them equal.  Ten and not
#: two because the survey runs 1.1-1.4x the price-implied mass at the median:
#: a 2x band would name 11-12% of the rows it can judge (#1559 measurement,
#: reports/sold-kg-1560, Part 2).
SURVEY_KG_PRICE_BAND = (0.1, 10.0)

#: Support floors of the price-implied mass, per cell: sales in the UNIT, and
#: sales stating a MASS (the per-kilogram baseline).  The food ladder's numbers
#: (``FOOD_KG_MIN_REPORTS``, ``FOOD_KG_MIN_BASELINE``), and the ones the #1559
#: measurement the ruling was made on used.  Own constants, not imports: the
#: ruling keeps the crop design apart from the food ladder, so a food-ladder
#: change must not move this screen in silence.
SURVEY_KG_PRICE_MIN_REPORTS = 5
SURVEY_KG_PRICE_MIN_BASELINE = 5

#: Dispersion gate on BOTH sides of the ratio: ``p90/p10`` where a cell has 10
#: or more sales, ``max/min`` below that (``FOOD_KG_BASELINE_MAX_SPREAD``'s
#: statistic and value).  The food ladder gates only its baseline; the #1559
#: measurement gated both sides, and a screen that names rows should not judge
#: them against a unit price whose own sales disagree by more than the band.
SURVEY_KG_PRICE_MAX_SPREAD = 10.0

_SURVEY_KG_PRICE_SITE = "survey-kg-price"
_SURVEY_KG_PRICE_COLUMN = "kg_survey"

#: GH #1755 (ruling @ligon 2026-12-11, R20 b): the same price screen on a
#: REPORTED ``KgFactor``.  Its own site and column, so its rows are never
#: counted with the survey-kilogram screen's and the two can be read apart.
_REPORTED_KG_FACTOR_PRICE_SITE = "reported-kg-factor-price"
_REPORTED_KG_FACTOR_PRICE_COLUMN = "KgFactor"

#: Ruling A5 (@ligon 2026-12-20): sold above harvested on one served row, judged
#: only on the pairs a country declares comparable (``comparable_sets.py``).
_SALE_ABOVE_HARVEST_SITE = "sale-above-harvest"
#: GH #2112: the sale value against the estimated value of the whole harvest.
_SALE_VALUE_ABOVE_HARVEST_VALUE_SITE = "sale-value-above-harvest-value"
#: GH #2123 (ruling U11): the input purchased against the input used.
_PURCHASE_ABOVE_USE_SITE = "purchase-above-use"
#: GH #2293: one plot's planted area, recorded differently on its crops.
_UNEVEN_PLOT_AREA_SITE = "uneven-plot-area"
#: The sites ``comparable_sets.format_report`` words.
_COMPARABLE_SET_SITES = (_SALE_ABOVE_HARVEST_SITE, _SALE_VALUE_ABOVE_HARVEST_VALUE_SITE,
                         _PURCHASE_ABOVE_USE_SITE)

#: ``{tail: (quantile, floor)}``.  The lower tail has no floor: lifting a small
#: reference would make the rule fire more often, not less.
_TAILS: dict[str, tuple[float, float]] = {
    "high": (QUANTITY_REFERENCE_QUANTILE, QUANTITY_REFERENCE_FLOOR),
    "low": (QUANTITY_LOW_REFERENCE_QUANTILE, 0.0),
}

#: WHICH columns of WHICH tables are screened.  A registry of *what is looked
#: at*, NOT an allowlist of cells excused from looking -- the distinction the
#: no-allowlist rule turns on, and the same kind of mapping as
#: ``country._ADDITIVE_MEASURE_COLUMNS``.  ``food_acquired.Quantity`` was the
#: stated extension (#884) and is measured in the module docstring's second
#: census: 2,005 of 11.57M rows (0.017%) at #884, 1,998 of 11.93M under #1259;
#: 3,030 ms on a 5.34M-row GhanaLSS read (3.5% of the 85 s warm read).
_SCREENED_COLUMNS: dict[str, tuple[str, ...]] = {
    # GH #1482/#1485 and #1739: applied and purchased amounts use their own
    # unit columns. Gifts, monetary values, ownership flags and TLU stay out.
    # The head columns are the union of all 16 declared livestock schemes
    # (ledger 1482-1485 section 2); absent columns are not manufactured.
    "plot_inputs": ("Quantity", "Quantity_purchased"),
    "livestock": ("HeadCount", "HeadAcquired", "HeadSold",
                  "HeadCount12MonthsAgo", "HeadBornOrReceived", "HeadEaten",
                  "HeadLostOrDied"),
    # GH #1967 F. Individual hours, upper tail only. Reference periods
    # vary across surveys (e.g. Niger, GH #877). A short activity is plausible.
    "people_last7days": ("farm_hrs", "SB_hrs", "wage_hrs"),
    # GH #1960. Person-days on one plot, upper tail only. Family, hired and
    # other labour are separate questions on separate scales, so a cell never
    # pools labour sources, nor seasons; stage and worker are kept where the
    # cell holds enough rows (_screen_cells).
    "plot_labor": ("PersonDays",),
    # The crop ladder reads Quantity_kg first (GH #1436). Both harvest and
    # sale totals can be recorded or derived. Screen each on the generic
    # (t,u,j) ladder without changing its value or provenance (GH #1560).
    # GH #2124 (ruling 2026-12-21): the field team's kilogram estimate, both
    # tails, though no rung reads it (Ethiopia W2-W5).
    "crop_production": ("Quantity", "Quantity_kg", "Quantity_sold", "Quantity_sold_kg",
                        "Sale_price", "Quantity_kg_estimate"),
    "food_acquired": ("Quantity",),
    # GH #2263 (ruling Q8, 2026-12-22): every use of a harvest -- consumed,
    # given, sold, stored, seed, lost ... -- on its own ladder
    # (t,use,u,j) -> (t,use,u) -> (t,use), never pooling uses, as plot_labor
    # never pools labour sources.  Value is the sale's own amount (the only
    # use that records one).  Percent, a share of the harvest, is not screened.
    "crop_disposition": ("Quantity", "Quantity_kg", "Value"),
    # GH #2293: a plot's planted area, repeated on each of its crops, counts
    # once per plot and visit (_screen_cells).  Upper tail only: a small plot
    # is ordinary.  percent_planted is a share and is not screened.
    "plantings": ("PlotAreaPlanted",),
    # GH #879: the canonical schema declares plot_features.Area in
    # HECTARES with AreaUnit a PROVENANCE label, but six countries served
    # the native unit instead, and no framework code reads AreaUnit, so
    # the violation was invisible to every shape/null/duplicate guard.
    # Screening Area here is what catches a recurrence: a country serving
    # e.g. square metres (Timor-Leste) or sotka (Tajikistan) as "Area"
    # lands orders of magnitude above the per-wave hectare cell and is
    # NAMED.  The ladder degenerates to the `(t)` rung because
    # plot_features has no `u`/`j` axis -- that rung is exactly the right
    # comparison (plot size against its own wave).  Warn-only, never
    # drops: measured on the 17 correct countries pre-fix, the rule flags
    # 317 of 397,182 rows (0.08%), overwhelmingly genuinely-large hectare
    # self-reports (Togo 2018: 244 rows of 200-1000 ha labelled
    # 'hectares'), which is the same order of false-positive Site Q
    # already accepts for crop_production.  Re-measured under GH #1259
    # (2026-10-23, the 23 warm parquets of 2026-10-19): 347 of 520,849
    # rows (348 under the previous rule; the one that leaves is a Uganda
    # 2005-06 plot at 100.05x whose wave cell held 22 zero areas).
    "plot_features": ("Area",),
    # GH #1493: a price is a ratio, so a near-zero quantity puts its error here.
    # Before GH #1519 Senegal 2018-19 served two prices near 1e22.
    # The historical count was 941 of 5,347,847 rows
    # (0.018%) on 2026-11-04, Site Q's rate on food_acquired, and only the
    # country being read warns.
    "food_prices": ("Price",),
    # GH #2297: a price recorded at a sales point, on the ladder of its own item
    # and unit.  Mali 2021-22: 7 of 175,352 rows, five water connection fees
    # (609) and two house insurance prices (651), all recorded in kilograms.  The
    # lower tail named no row and is not screened.
    "market_prices": ("Price",),
}

#: WHICH columns get the lower tail as well (GH #1493): a positive value more than
#: :data:`QUANTITY_OUTLIER_K` times below its cell's
#: :data:`QUANTITY_LOW_REFERENCE_QUANTILE`.  On 2026-11-04, 1,201 of 11,238,869
#: positive ``food_acquired`` rows (0.011%) and 24 of 590,407 ``crop_production``
#: (0.004%).  Small areas also warrant inspection since a yield divides by
#: area (GH #1518). At 41b106c9f the rule names 1,234 of 534,437 positive
#: areas across 27 country-waves. The screen retains even the smallest plot.
#: Skip ``food_prices.Price``. A low price is a high quantity, which the upper
#: rule already names (1,965 of 5,347,847 rows would fire, 946 of them in Mali).
_NEAR_ZERO_COLUMNS: dict[str, tuple[str, ...]] = {
    # `Quantity_sold_kg` takes the lower tail as `Quantity_kg` does (GH #1560).
    "crop_production": ("Quantity", "Quantity_kg", "Quantity_sold_kg",
                        "Quantity_kg_estimate"),
    "food_acquired": ("Quantity",),
    "plot_features": ("Area",),
    # GH #2263: a use's quantity and its kilograms, both tails (ruling Q8).
    "crop_disposition": ("Quantity", "Quantity_kg"),
}

#: Alternate spellings of the identifying axes, in preference order.  All of
#: these are live: ``j`` (Tanzania, Uganda, Ethiopia) vs ``crop`` (Malawi,
#: Nigeria); ``plot`` vs ``plot_id``; and ``u`` is an index LEVEL in
#: Uganda/Malawi/Ethiopia but a COLUMN in Tanzania/Nigeria.
_AXES: dict[str, tuple[str, ...]] = {
    "t": ("t",),
    "u": ("u",),
    "j": ("j", "crop", "item", "animal"),
    "i": ("i",),
    "plot": ("plot", "plot_id", "parcel"),
}

#: The structural plot sentinel (``data_info.yml``, ``plot_id``): a household-grain
#: row allocated to no plot.  Spelled as ``transformations._PLOT_FARM_LEVEL``.
_PLOT_FARM_LEVEL = "Farm-level"

#: How many offending rows a single warning names before it says "+N more".
_MAX_NAMED = 12

#: Guard on the folded group code.  Only reached by a frame with absurdly many
#: distinct labels; the widest product measured in the corpus is 4,590.
_MAX_COMBINED_WIDTH = 1 << 40


class QuantityImplausibleError(RuntimeError):
    """A screened quantity is present, non-null and impossible.

    Raised instead of the default warning when ``LSMS_QUANTITY_STRICT`` is set.
    """


class QuantityImplausibleWarning(RuntimeWarning):
    """A screened quantity is present, non-null and impossible.

    Its own class -- not a bare ``RuntimeWarning`` -- so callers, tests and CI
    can target it precisely:
    ``warnings.simplefilter("error", QuantityImplausibleWarning)``.
    """


class SurveyKgPriceWarning(QuantityImplausibleWarning):
    """A survey kilogram per unit far from what the unit's sale prices imply (GH #1559).

    A subclass, so a filter on :class:`QuantityImplausibleWarning` still sees it
    (it is Site Q's concern and Site Q's lever), while a caller who wants only
    this screen, or only the distributional one, can target it.
    """


class ReportedKgFactorPriceWarning(SurveyKgPriceWarning):
    """A reported ``KgFactor`` far from what the unit's sale prices imply (GH #1755).

    A subclass of :class:`SurveyKgPriceWarning`: the same screen, read on the
    factor the instrument wrote per unit rather than on the survey's kilogram
    total, so a filter on either parent still sees it.
    """


class SaleAboveHarvestWarning(QuantityImplausibleWarning):
    """More sold than harvested on one served row, in like units (ruling A5).

    A subclass, so a filter on :class:`QuantityImplausibleWarning` still sees it.
    The pairs judged are the ones a country declares comparable in
    ``countries/<C>/_/comparable_sets.yml``; see ``lsms_library.comparable_sets``.
    """


class SaleValueAboveHarvestValueWarning(QuantityImplausibleWarning):
    """A sale value above the respondent's value of the whole harvest (GH #2112).

    Site ``'sale-value-above-harvest-value'``, on the pairs a country declares
    in ``comparable_sets.yml``.  Report only, on Site Q's lever and accessor;
    a sibling of :class:`SaleAboveHarvestWarning`, not a subclass: a filter on
    quantities must not catch an amount of money.
    """


class PurchaseAboveUseWarning(QuantityImplausibleWarning):
    """More of an input purchased than used on the same record (GH #2123, U11).

    Site ``'purchase-above-use'``, on the pairs a country declares in
    ``comparable_sets.yml``.  Report only, on Site Q's lever and accessor.
    """


class UnevenPlotAreaWarning(QuantityImplausibleWarning):
    """A plot whose crops carry different planted areas (GH #2293).

    Site ``'uneven-plot-area'``, on ``plantings``: the area is the plot's and is
    repeated on each crop, so the answers should agree.  Report only, on Site
    Q's lever and accessor.
    """


def _quantity_strict() -> bool:
    """Whether an implausible value should RAISE rather than warn.

    Warn by default, for the reason ``country._grain_strict`` and
    ``null_read_audit._read_strict`` both give: a guard that breaks a working
    corpus on the day it lands gets reverted, and a revert is how the bug class
    survives.

    ITS OWN LEVER, deliberately -- not ``LSMS_READ_STRICT``.  ``CLAUDE.md``'s
    rule is that "a destroyed row and an empty column are different concerns
    and must ratchet separately"; a value that is present, non-null and
    impossible is a THIRD concern.  Folding it into ``LSMS_READ_STRICT`` would
    gate that lever's adoption in CI -- already blocked on the wave-vs-country
    granularity of ``optional:`` -- on every Malawi bag-of-maize outlier too.
    Identical ``{1,true,yes}`` spelling, so knowing one is knowing all three.
    """
    return os.environ.get(_QUANTITY_STRICT_ENV, "").lower() in {"1", "true", "yes"}


def _quantity_detail() -> bool:
    """Whether emitted text may show rows: keys, quantities and prices (GH #2354).

    Text only.  What is flagged, the strict decision, the served frame and
    :func:`quantity_reports` do not depend on it.  An environment variable, so
    ``make`` children and wave workers inherit it.
    """
    return (os.environ.get(_QUANTITY_DETAIL_ENV, _QUANTITY_DETAIL_DEFAULT).lower()
            in {"1", "true", "yes"})


def _failure_text(exc: Exception) -> str:
    """A failed screen's error.  Its message can quote a cell, so only with detail."""
    if _quantity_detail():
        return f"{type(exc).__name__}: {exc}"
    return f"{type(exc).__name__}; {_QUANTITY_DETAIL_ENV}=1 adds its message"


# ---------------------------------------------------------------------------
# Reading the frame.  Index level or column, under any of its live spellings.
# ---------------------------------------------------------------------------

def _axis(df: pd.DataFrame, axis: str) -> tuple[np.ndarray, np.ndarray] | None:
    """``(codes, categories)`` for *axis*, or ``None`` if the frame has none.

    The alternate-aware twin of ``transformations._level_or_column``: it looks
    for each spelling in :data:`_AXES` as an index level first, then as a
    column.  It hands back INTEGER CODES rather than the labels themselves,
    because both things this module does with an axis -- grouping, and naming
    the handful of rows that fire -- want codes, and materialising 130k object
    labels to do either is pure waste.  A ``MultiIndex`` and a categorical
    column already carry codes; everything else is factorised once.  A code of
    ``-1`` means the label is missing, and missing is ITS OWN group -- the rows
    with no unit label are among the likeliest to be defective, and exempting
    them silently would be the opposite of the point.

    Measured on Uganda (130,606 rows): reading the three grouping axes cost
    21.6 ms as object arrays plus 33 ms to factorise them; off the MultiIndex
    codes both numbers are ~0.
    """
    names = list(df.index.names or [])
    for name in _AXES.get(axis, (axis,)):
        if name in names:
            position = names.index(name)
            if isinstance(df.index, pd.MultiIndex):
                return (np.asarray(df.index.codes[position], dtype=np.int64),
                        np.asarray(df.index.levels[position], dtype=object))
            return _factorized(df.index)
        if name in df.columns:
            column = df[name]
            if isinstance(column.dtype, pd.CategoricalDtype):
                return (np.asarray(column.cat.codes, dtype=np.int64),
                        np.asarray(column.cat.categories, dtype=object))
            return _factorized(column)
    return None


def _factorized(values: Any) -> tuple[np.ndarray, np.ndarray]:
    """``(codes, categories)`` for anything without codes of its own."""
    codes, categories = pd.factorize(np.asarray(values, dtype=object),
                                     use_na_sentinel=False)
    return codes.astype(np.int64), np.asarray(categories, dtype=object)


def _label(axis: tuple[np.ndarray, np.ndarray] | None, position: int
           ) -> str | None:
    """The *position*-th label of *axis*, or ``None`` for missing / absent."""
    if axis is None:
        return None
    code = int(axis[0][position])
    if code < 0:
        return None
    return str(axis[1][code])


def _numeric(series: pd.Series) -> np.ndarray:
    """*series* as a positional ``float64`` array, ``pd.NA`` and junk -> ``nan``.

    Not decoration: ``Quantity`` is frequently a nullable masked dtype, and a
    bare ``>`` between a masked array and a float array raises or yields
    ``pd.NA`` rather than ``False``.
    """
    values = pd.to_numeric(series, errors="coerce")
    return values.to_numpy(dtype="float64", na_value=np.nan)


def _group_stats(values: np.ndarray, codes: np.ndarray,
                 quantile: float) -> tuple[np.ndarray, np.ndarray]:
    """Per-ROW ``(quantile of its group, size of its group)``.

    A hand-rolled group-quantile rather than ``groupby(...).transform``, and
    the reason is measured: this audit runs on the READ path of every
    ``crop_production`` call, and the pandas spelling cost 184-228 ms on Uganda
    (130,606 rows, three rungs), a 1.4x-1.6x slowdown of the whole warm read.
    One ``lexsort`` per rung plus flat indexing does the same arithmetic --
    linear interpolation between order statistics, exactly ``Series.quantile``'s
    default -- and is pinned against pandas by
    ``tests/test_quantity_screen.py::test_group_quantile_matches_pandas``.

    Only FINITE values enter a group's quantile or its count: ``NaN`` is
    missing and an infinity is not a measurement, so neither may define the
    scale other rows are judged against.  Both still get a reference from their
    own group, and are still tested against it.  Which finite values count is
    the CALLER's choice: :func:`_cell_references` hands zeros in as ``NaN``
    (GH #1259), so this function stays a plain finite-value quantile.
    """
    stats, size = _group_quantiles(values, codes, (quantile,))
    return stats[0], size


def _group_quantiles(values: np.ndarray, codes: np.ndarray,
                     quantiles: tuple[float, ...]
                     ) -> tuple[list[np.ndarray], np.ndarray]:
    """:func:`_group_stats` for several quantiles from one sort.

    The ``lexsort`` is the cost, so the two tails of a column share it (GH #1493).
    """
    n = len(values)
    stats = [np.full(n, np.nan) for _ in quantiles]
    size = np.zeros(n, dtype=np.int64)
    finite = np.isfinite(values)
    if not finite.any():
        return stats, size

    keep = np.flatnonzero(finite)
    order = keep[np.lexsort((values[keep], codes[keep]))]
    sorted_values = values[order]
    sorted_codes = codes[order]

    first = np.flatnonzero(np.concatenate(
        ([True], sorted_codes[1:] != sorted_codes[:-1])))
    counts = np.diff(np.concatenate((first, [len(order)])))
    group_codes = sorted_codes[first]
    slot = np.clip(np.searchsorted(group_codes, codes), 0,
                   max(len(group_codes) - 1, 0))
    hit = group_codes[slot] == codes
    size[hit] = counts[slot[hit]]
    for stat, quantile in zip(stats, quantiles):
        position = quantile * (counts - 1)
        low = np.floor(position).astype(np.int64)
        high = np.ceil(position).astype(np.int64)
        frac = position - low
        group_stat = (sorted_values[first + low] * (1.0 - frac)
                      + sorted_values[first + high] * frac)
        stat[hit] = group_stat[slot[hit]]
    return stats, size


def _cell_reference(values: np.ndarray,
                    keys: dict[str, tuple[np.ndarray, np.ndarray]]
                    ) -> tuple[np.ndarray, np.ndarray]:
    """The upper tail's ``(reference, rung)``: see :func:`_cell_references`."""
    references, rung = _cell_references(values, keys, (_TAILS["high"],))
    return references[0], rung


def _cell_references(values: np.ndarray,
                     keys: dict[str, tuple[np.ndarray, np.ndarray]],
                     tails: tuple[tuple[float, float], ...],
                     *, rungs: list[tuple[str, list[str]]] | None = None,
                     ) -> tuple[list[np.ndarray], np.ndarray]:
    """``(references, rung)`` for every row, one reference per ``(quantile, floor)``.

    Walks the ladder ``(t, u, j)`` -> ``(t, u)`` -> ``(t)``, taking the first
    rung that offers a cell with at least :data:`QUANTITY_MIN_CELL` finite,
    STRICTLY POSITIVE values, and takes each quantile over those values alone
    (GH #1259: a zero neither defines the scale nor counts toward the floor),
    then lifts it to that tail's floor.  A row no rung can
    serve keeps a ``NaN`` reference and is never judged -- silence, not a
    guess.  A zero row still receives its cell's reference.

    *keys* maps an axis to the ``(codes, categories)`` pair :func:`_axis`
    returns; the rungs are folded out of those codes arithmetically, so no axis
    is grouped or factorised more than once however many rungs use it.
    Explicit *rungs* preserve the comparison boundaries of newly screened
    tables (GH #1482/#1485); the original ladder remains the default.
    """
    n = len(values)
    # Shift by one so a missing label (code -1) folds like any other group.
    axis_codes = {a: keys[a][0] + 1 for a in keys}
    axis_width = {a: int(len(keys[a][1])) + 1 for a in keys}

    if rungs is None:
        base = [k for k in ("country", "t") if k in keys]
        rungs = []
        for cols in (base + [k for k in ("u", "j") if k in keys],
                     base + [k for k in ("u",) if k in keys],
                     base):
            # A country is a boundary, not a rung: the name stays the ladder's own.
            name = ",".join(c for c in cols if c != "country") or "whole-frame"
            if name not in [seen for seen, _ in rungs]:
                rungs.append((name, cols))

    # GH #1259: only a STRICTLY POSITIVE value may define a cell's scale or
    # count toward its size.  A recorded "did not harvest" zero is a legitimate
    # served value, but it is not a measurement of how large a harvest in that
    # cell is: where zeros dominate a cell they drag its p90 toward nothing
    # (Tanzania 2020-21 Timber/kg: 309 zeros of 346 rows took the reference
    # from 23,088 kg to 17) and ordinary harvests fire.  Masking them to NaN
    # here -- rather than inside :func:`_group_stats`, which stays a faithful
    # finite-value ``Series.quantile`` -- excludes them from the quantile AND
    # from the QUANTITY_MIN_CELL count, so zeros can neither collapse a
    # reference nor pad a thin cell over the floor.  A zero row still receives
    # its cell's reference (the match is by group code, not by value) and is
    # still tested against it; it can never exceed a positive reference.
    scale = np.where(values > 0, values, np.nan)

    references = [np.full(n, np.nan) for _ in tails]
    rung = np.empty(n, dtype=object)
    for name, cols in rungs:
        todo = np.isnan(references[0])
        if not todo.any():
            break
        codes = np.zeros(n, dtype=np.int64)
        width = 1
        for col in cols:
            codes = codes * axis_width[col] + axis_codes[col]
            width *= axis_width[col]
            if width > _MAX_COMBINED_WIDTH:
                # Re-compress rather than risk an int64 overflow on a frame
                # with pathologically many labels.  Never reached in the
                # corpus (widest product measured: Malawi, 4,590).
                codes = np.unique(codes, return_inverse=True)[1].astype(np.int64)
                width = int(codes.max()) + 1 if n else 1
        stats, size = _group_quantiles(scale, codes, tuple(q for q, _ in tails))
        # ``stat > 0`` is implied by construction now (a quantile of strictly
        # positive values is positive); kept so the rule cannot silently
        # regress if the mask above is ever loosened.
        take = todo & (size >= QUANTITY_MIN_CELL) & (stats[0] > 0)
        for reference, stat, (_, floor) in zip(references, stats, tails):
            reference[take] = np.maximum(stat[take], floor)
        rung[take] = name
    return references, rung


# ---------------------------------------------------------------------------
# Site Q -- the delivered table.  Is a screened value impossible?
# ---------------------------------------------------------------------------

def _audit_crop_sales(df: Any, column: str, *, country: str,
                      tails: tuple[str, ...] = ("high",),
                      ) -> list[dict[str, Any]]:
    """Screen native sold amounts with explicit sold-unit denominators.

    Reuses Site Q arithmetic (ledger 1569 §§2–5), with the crop fine-to-coarse
    shape but no cross-unit/state/country/wave/season reference. Plot, cluster
    and source coordinates name the original row; they are not new support
    gates. No conversion, factor inference or harvest-label fallback occurs.
    The open unit vocabulary is retained; the shared missing-unit predicate
    identifies absent/sentinel labels without making physical assumptions.
    Unassessable values keep the existing silent/no-reference behavior.
    """
    if not isinstance(df, pd.DataFrame) or len(df) == 0:
        return []
    if "Quantity_sold" not in df.columns:
        return []
    if column == "Sale_price" and "Value_sold" not in df.columns:
        return []
    from .transformations import _unit_sentinel_mask

    named = {a: _axis(df, a) for a in (
        "country", "t", "v", "i", "plot", "j", "u", "source", "s",
        "period", "season", "visit", "production_obs", "Unit_sold",
        "Condition_sold", "condition_sold_native")}
    named["harvest_u"] = named["u"]
    named["u"] = named["Unit_sold"]  # NEVER substitute harvest u.
    if named["Unit_sold"] is None:
        return []
    codes, categories = named["Unit_sold"]
    sold = pd.Series([categories[c] if c >= 0 else None for c in codes])
    unsupported = (_unit_sentinel_mask(pd.DataFrame({"u": sold}))
                   | sold.astype("string").str.strip().eq("").fillna(False).to_numpy(bool))
    quantity = _numeric(df["Quantity_sold"])
    eligible = np.isfinite(quantity) & (quantity > 0) & ~unsupported
    q = quantity
    value = (_numeric(df["Value_sold"]) if "Value_sold" in df.columns
             else np.full(len(df), np.nan))
    if column == "Sale_price":
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            q = value / quantity
        eligible &= np.isfinite(value) & (value > 0) & np.isfinite(q) & (q > 0)
    if not eligible.any():
        return []

    # Canonical crop axes plus the sold unit/state columns (data_info.yml).
    # Unlike the historical crop ladder's wave rung, the sold path must never
    # pool different denominators or substitute harvest condition for sale.
    base = [a for a in ("country", "t", "season", "Unit_sold", "Condition_sold")
            if named[a] is not None]
    keys = {a: named[a] for a in base + ["j"] if named[a] is not None}
    cols = base + (["j"] if "j" in keys else [])
    rungs = [(",".join(cols), cols)]
    if cols != base:
        rungs.append((",".join(base), base))
    references, rung = _cell_references(
        np.where(eligible, q, np.nan), keys, tuple(_TAILS[t] for t in tails),
        rungs=rungs)
    reports = []
    for tail, reference in zip(tails, references):
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            ratio = q / reference if tail == "high" else reference / q
        quantile, floor = _TAILS[tail]
        reports.extend(_reports_for(
            df, column, named, eligible & (ratio > QUANTITY_OUTLIER_K),
            ratio, q, reference, rung, country=country, table="crop_production",
            direction=tail, quantile=quantile, floor=floor))
    for report in reports:
        report["unit_column"] = "Unit_sold"
        report["unit_semantics"] = "as-reported"
        if column == "Sale_price":
            report["definition"] = "Value_sold / Quantity_sold"
        for offender in report["offenders"]:
            pos = offender["row_position"]
            offender["quantity_sold"] = float(quantity[pos])
            offender["value_sold"] = (float(value[pos]) if np.isfinite(value[pos])
                                      else None)
    return reports


def _purchase_cells(df: Any, tails: tuple[str, ...]):
    """``(q, named, eligible, references, rung)`` of the input-purchase screen, or ``None``.

    Shared by the report and :func:`implausible_purchases`, so a row's verdict
    has one definition (as :func:`_screen_cells` does for the generic ladder).
    """
    column = "Quantity_purchased"
    if not isinstance(df, pd.DataFrame) or df.empty or column not in df.columns:
        return None
    named = {axis: _axis(df, axis) for axis in (
        "country", "t", "i", "plot", "j", "input", "period", "season", "visit",
        "Unit_purchased")}
    unit = named["Unit_purchased"]
    if unit is None or named["input"] is None:
        return None
    # Ledger 1739 sections 3-5: neither applied u nor the scale of another
    # kind of input can stand in for a purchase denominator.
    codes, categories = unit
    quantity = _numeric(df[column])
    valid_unit = (codes >= 0) & np.r_[_usable_units(categories), False][codes]
    eligible = np.isfinite(quantity) & (quantity > 0) & valid_unit
    if not eligible.any():
        return None

    named["u"] = unit
    base = [axis for axis in (
        "country", "t", "period", "season", "visit", "Unit_purchased", "input")
            if named[axis] is not None]
    keys = {axis: named[axis] for axis in base}
    rungs = [(",".join(base), base)]
    if named["j"] is not None:
        keys["j"] = named["j"]
        fine = base + ["j"]
        rungs.insert(0, (",".join(fine), fine))
    references, rung = _cell_references(
        np.where(eligible, quantity, np.nan), keys, tuple(_TAILS[t] for t in tails),
        rungs=rungs)
    return quantity, named, eligible, references, rung


def implausible_purchases(df: Any) -> np.ndarray:
    """The verdict on each ``plot_inputs.Quantity_purchased``, as a positional boolean array.

    ``True`` exactly where the upper tail of :func:`audit_quantities` names the
    row.  Its own function because the purchase screen judges a purchase in the
    unit it was BOUGHT in (#1739), not in the row's ``u``.
    """
    from ._pooled import country_codes, has_country
    if isinstance(df, pd.DataFrame) and has_country(df):
        country_codes(df, "implausible_purchases")
    screened = _purchase_cells(df, ("high",))
    if screened is None:
        return np.zeros(len(df) if isinstance(df, pd.DataFrame) else 0, dtype=bool)
    quantity, _, eligible, references, _ = screened
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        return np.asarray(eligible & (quantity / references[0] > QUANTITY_OUTLIER_K), dtype=bool)


def _audit_plot_purchases(df: Any, *, country: str,
                          tails: tuple[str, ...]) -> list[dict[str, Any]]:
    """Screen purchase amounts only against their own unit and input kind (#1739)."""
    screened = _purchase_cells(df, tails)
    if screened is None:
        return []
    column = "Quantity_purchased"
    quantity, named, eligible, references, rung = screened
    reports = []
    for tail, reference in zip(tails, references):
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            ratio = quantity / reference if tail == "high" else reference / quantity
        quantile, floor = _TAILS[tail]
        reports.extend(_reports_for(
            df, column, named, eligible & (ratio > QUANTITY_OUTLIER_K), ratio,
            quantity, reference, rung, country=country, table="plot_inputs",
            direction=tail, quantile=quantile, floor=floor))
    for report in reports:
        report["unit_column"] = "Unit_purchased"
        report["unit_semantics"] = "as-reported"
        for offender in report["offenders"]:
            offender["Unit_purchased"] = offender["u"]
    return reports


def _screen_cells(df: Any, column: str, *, table: str,
                  tails: tuple[str, ...]):
    """The generic ladder's ``(q, named, references, rung)``, or ``None``.

    The part of :func:`audit_quantities` that decides each row's comparison
    cell and reference; ``None`` where the audit is silent (no frame, no
    column, no finite value).  Shared with :func:`implausible_quantities`,
    so a row's verdict has one definition.
    """
    if not isinstance(df, pd.DataFrame) or df.empty or column not in df.columns:
        return None
    q = _numeric(df[column])
    named = {axis: _axis(df, axis) for axis in ("country", "t", "i", "plot", "j", "u")}
    if table == "plot_features" and column == "Area" and named["plot"] is not None:
        # A ``plot_id == 'Farm-level'`` row is a household's area allocated to
        # no plot (Uganda 2018-19's carried 2015-16 total, GH #2126).  It is
        # neither judged nor part of any cell's scale, in either tail: a
        # household total is not a plot size.
        codes, labels = named["plot"]
        farm = np.flatnonzero(labels == _PLOT_FARM_LEVEL)
        if farm.size:
            q = np.where(np.isin(codes, farm), np.nan, q)
    if not np.isfinite(q).any():
        return None

    # A frame of several countries (Feature) is judged country by country.
    keys = {axis: named[axis] for axis in ("country", "t", "u", "j")
            if named[axis] is not None}
    rungs = None
    if table == "people_last7days" or (table == "plot_features" and column == "Area"):
        # A direct audit of a stacked Feature must use the same country
        # and wave boundaries as the individual Country calls.
        axes = ("country", "t")
        named["country"] = _axis(df, "country")
        if table == "people_last7days":
            # Compare each activity within an occasion. pid identifies the
            # person in the report, never in the comparison cell.
            axes += ("period", "season", "visit")
            for axis in ("period", "season", "visit", "pid"):
                named[axis] = _axis(df, axis)
            # Only finite hours qualify for the reference or the high tail.
            q = np.where(np.isfinite(q), q, np.nan)
        keys = {axis: named[axis] for axis in axes if named[axis] is not None}
        rungs = [(",".join(keys) or "whole-frame", list(keys))]
    elif table == "plot_labor":
        # GH #1960. A labour source (family, hired, exchange) and a season are
        # never pooled: each is its own question with its own scale, in either
        # direction (Malawi's hired days sit far below its family days, Togo's
        # far above).  Stage and worker are kept where that finer cell holds
        # QUANTITY_MIN_CELL positive rows, else the row is judged within its
        # source and season.  labor_obs identifies the row in the report,
        # never in the comparison cell.
        for axis in ("country", "season", "stage", "worker", "source", "labor_obs"):
            named[axis] = _axis(df, axis)
        q = np.where(np.isfinite(q), q, np.nan)
        keys = {axis: named[axis]
                for axis in ("country", "t", "season", "stage", "worker", "source")
                if named[axis] is not None}
        rungs = []
        for cols in (list(keys),
                     [a for a in ("country", "t", "season", "source") if a in keys]):
            name = ",".join(cols) or "whole-frame"
            if name not in [seen for seen, _ in rungs]:
                rungs.append((name, cols))
    elif table == "crop_disposition":
        # GH #2263.  A use is its own question on its own scale (a household's
        # seed is not its stock), so no rung pools uses, countries or waves.
        # The crop, then the unit, is dropped where the finer cell is too
        # thin.  Missing labels are their own group, as everywhere.  Two questions
        # on one use (Ethiopia's sections 11 and 12, GH #2125) are two scales too:
        # source_variable names the question.
        for axis in ("country", "use", "source_variable"):
            named[axis] = _axis(df, axis)
        q = np.where(np.isfinite(q), q, np.nan)
        keys = {axis: named[axis]
                for axis in ("country", "t", "use", "source_variable", "u", "j")
                if named[axis] is not None}
        base = [a for a in ("country", "t", "use", "source_variable") if a in keys]
        rungs = []
        for cols in (base + [a for a in ("u", "j") if a in keys],
                     base + [a for a in ("u",) if a in keys], base):
            name = ",".join(a for a in cols if a != "source_variable") or "whole-frame"
            if name not in [seen for seen, _ in rungs]:
                rungs.append((name, cols))
    elif table == "plantings":
        # GH #2293.  A plot's area is repeated on each of its crops, so it is
        # judged, and counts towards the reference, once per plot and visit:
        # on the first row holding that value.  A second, different value on
        # the plot is judged too.  Visits and countries are never pooled.
        for axis in ("country", "season"):
            named[axis] = _axis(df, axis)
        q = np.where(np.isfinite(q), q, np.nan)
        keys = {axis: named[axis] for axis in ("country", "t", "season")
                if named[axis] is not None}
        plot = {axis: named[axis][0] for axis in ("country", "t", "season", "i", "plot")
                if named[axis] is not None}
        if "plot" in plot:
            q = np.where(pd.DataFrame({**plot, "q": q}).duplicated(), np.nan, q)
        rungs = [(",".join(keys) or "whole-frame", list(keys))]
    elif table in {"livestock", "plot_inputs"}:
        # Ledger 1482-1485 §4/§5: a thin cell cannot borrow another species,
        # native unit, country or recall occasion's scale.  No conversion or
        # inferred period is introduced.  Keep missing labels as groups too.
        for axis in ("country", "period", "season", "visit", "input", "animal"):
            named[axis] = _axis(df, axis)
        if table == "livestock":
            if named["animal"] is None:
                return None  # EthiopiaRHS's household totals are not species counts.
            named["j"] = keys["j"] = named["animal"]
        keys.update({axis: named[axis]
                     for axis in ("country", "period", "season", "visit", "input")
                     if named[axis] is not None})
        base = [a for a in ("country", "t", "period", "season", "visit", "u")
                if a in keys]
        if table == "livestock":
            columns = [base + ["j"]]
        else:
            columns = [base + [a for a in ("input", "j") if a in keys],
                       base + [a for a in ("input",) if a in keys], base]
        rungs = []
        for cols in columns:
            name = ",".join("animal" if table == "livestock" and a == "j"
                            else a for a in cols) or "whole-frame"
            if name not in [seen for seen, _ in rungs]:
                rungs.append((name, cols))
    references, rung = _cell_references(q, keys, tuple(_TAILS[t] for t in tails),
                                        rungs=rungs)
    return q, named, references, rung


def _tail_verdict(q: np.ndarray, reference: np.ndarray, tail: str
                  ) -> tuple[np.ndarray, np.ndarray]:
    """``(ratio, flagged)`` for one tail: THE predicate of Site Q."""
    with np.errstate(invalid="ignore", divide="ignore"):
        if tail == "high":
            ratio = q / reference
            flagged = ratio > QUANTITY_OUTLIER_K
        else:
            ratio = reference / q
            flagged = np.isfinite(q) & (q > 0) & (ratio > QUANTITY_OUTLIER_K)
    return ratio, flagged


def audit_quantities(df: Any, column: str, *, country: str, table: str,
                     tails: tuple[str, ...] = ("high",),
                     ) -> list[dict[str, Any]]:
    """Measure which values of *column* are implausible against their cell.

    Returns one report per wave (per ``t``; one report for the whole frame when
    the frame carries no ``t``), each NAMING up to every offending row it
    found -- household, plot, crop, unit, value, reference and ratio.  Returns
    ``[]`` when nothing fires, which is the case for 99.98% of the corpus's
    ``crop_production`` rows.

    Deliberately silent on: a frame without *column*; an empty frame; a row
    whose value is null or non-finite; and a row for which no rung of the
    ladder offers a cell (see :func:`_cell_references`).

    *tails* adds the lower tail (:func:`audit_near_zero`) on the same ladder,
    which is why they are one call: the sort is the cost, and a column that takes
    both pays for it once (GH #1493).

    On ``crop_production``, ``Quantity_sold`` uses explicit sold labels and
    ``Sale_price`` names the native ratio ``Value_sold / Quantity_sold``, not a
    served column. No sold unit is inferred from harvest labels. Missing unit
    or insufficient positive support returns no report, as on the other paths.
    Plot-input purchases likewise use their explicit purchase unit and
    never pool different input kinds.
    """
    from ._pooled import country_codes, has_country

    if not isinstance(country, str) or not country.strip():
        raise ValueError("audit_quantities: country must be a non-empty string")
    if isinstance(df, pd.DataFrame) and has_country(df):
        country_codes(df, "audit_quantities")
    if table == "plot_inputs" and column == "Quantity_purchased":
        return _audit_plot_purchases(df, country=country, tails=tails)
    if table == "crop_production" and column in {"Quantity_sold", "Sale_price"}:
        return _audit_crop_sales(df, column, country=country, tails=tails)
    screened = _screen_cells(df, column, table=table, tails=tails)
    if screened is None:
        return []
    q, named, references, rung = screened

    reports: list[dict[str, Any]] = []
    for tail, reference in zip(tails, references):
        ratio, flagged = _tail_verdict(q, reference, tail)
        quantile, floor = _TAILS[tail]
        reports.extend(_reports_for(
            df, column, named, flagged, ratio, q, reference, rung,
            country=country, table=table, direction=tail,
            quantile=quantile, floor=floor))
    return reports


def implausible_quantities(df: Any, column: str, *, table: str,
                           tail: str = "high") -> np.ndarray:
    """Site Q's verdict on each row, as a positional boolean array.

    ``True`` exactly where :func:`audit_quantities` (``tail='high'``) or
    :func:`audit_near_zero` (``tail='low'``), and so the read-time Site Q,
    names the row: the same cell ladder, reference and ``QUANTITY_OUTLIER_K``,
    from the same code.  A column Site Q does not screen in that tail is
    refused.  ``False`` wherever the audit
    is silent.  On ``plantings`` a plot's area is judged once, so only the first
    of the plot's rows is ``True``: spread the verdict over the plot before
    filtering.  Like the audit it changes nothing; a caller that declines
    to construct a value from a flagged row does so on its own authority
    (``transformations.food_acquired_valued``'s purchase-gap rung, GH #2147
    ruling R11).  The two special-case paths of :func:`audit_quantities`
    (``plot_inputs.Quantity_purchased``, ``crop_production`` sales) are not
    served here.
    """
    if table == "plot_inputs" and column == "Quantity_purchased":
        raise ValueError("implausible_quantities: plot_inputs.Quantity_purchased "
                         "uses its own screen; call implausible_purchases or audit_quantities")
    from ._pooled import country_codes, has_country
    if isinstance(df, pd.DataFrame) and has_country(df):
        country_codes(df, "implausible_quantities")
    if table == "crop_production" and column in {"Quantity_sold", "Sale_price"}:
        raise ValueError(f"implausible_quantities: crop_production.{column} "
                         "uses its own screen; call audit_quantities")
    screened_by = {"high": _SCREENED_COLUMNS, "low": _NEAR_ZERO_COLUMNS}[tail]
    if column not in screened_by.get(table, ()):
        raise ValueError(f"implausible_quantities: Site Q does not screen "
                         f"{table}.{column} in the {tail} tail")
    n = len(df) if isinstance(df, pd.DataFrame) else 0
    screened = _screen_cells(df, column, table=table, tails=(tail,))
    if screened is None:
        return np.zeros(n, dtype=bool)
    q, _, references, _ = screened
    return np.asarray(_tail_verdict(q, references[0], tail)[1], dtype=bool)


def audit_near_zero(df: Any, column: str, *, country: str, table: str
                    ) -> list[dict[str, Any]]:
    """The lower tail of :func:`audit_quantities` (GH #1493).

    Reports a strictly positive value more than :data:`QUANTITY_OUTLIER_K` times
    below the :data:`QUANTITY_LOW_REFERENCE_QUANTILE` of the positive values in
    its cell, on the same ladder with no floor.  ``ratio`` is reference over
    value. The Senegal 2018–19 release includes three quantities near
    1e-19 whose cause is unknown. The library serves these as NA (GH #1519).
    Most historical flags were under a ``Value``, gram or millilitre unit.
    A small amount may be real. A zero is never judged.
    """
    return audit_quantities(df, column, country=country, table=table,
                            tails=("low",))


def _reports_for(df, column, named, flagged, ratio, q, reference, rung, *,
                 country, table, direction, quantile, floor):
    """One report per wave of the rows *flagged*, each naming every one."""
    if not flagged.any():
        return []

    positions = np.flatnonzero(flagged)

    by_wave: dict[Any, list[dict[str, Any]]] = {}
    country_axis = named.get("country")
    for pos in positions:
        offender = {
            "i": _label(named["i"], pos),
            "plot": _label(named["plot"], pos),
            "j": _label(named["j"], pos),
            "u": _label(named["u"], pos),
            "value": float(q[pos]),
            "reference": float(reference[pos]),
            "ratio": round(float(ratio[pos]), 1),
            "rung": None if rung[pos] is None else str(rung[pos]),
        }
        for axis in ("animal", "input", "period", "season", "visit", "pid", "use"):
            if named.get(axis) is not None:
                offender[axis] = _label(named[axis], pos)
        if table == "plot_labor":
            for axis in ("stage", "worker", "source", "labor_obs"):
                if named.get(axis) is not None:
                    offender[axis] = _label(named[axis], pos)
        if "Unit_sold" in named:
            # Retain native row identity, including source/state coordinates;
            # no household/crop collapse is performed by the diagnostic.
            for axis in ("Unit_sold", "harvest_u", "Condition_sold",
                         "condition_sold_native", "v", "source", "s", "production_obs"):
                coordinate = named.get(axis)
                label = None
                if coordinate is not None:
                    code = int(coordinate[0][pos])
                    if code >= 0 and pd.notna(coordinate[1][code]):
                        label = str(coordinate[1][code])
                offender[axis] = label
            offender["u"] = offender["Unit_sold"]
            offender["row_position"] = int(pos)
            row_key = df.index[pos]
            if not isinstance(df.index, pd.MultiIndex):
                row_key = (row_key,)
            offender["index"] = [
                [name, None if pd.isna(label) else str(label)]
                for name, label in zip(df.index.names, row_key)]
        wave = _label(named["t"], pos)
        scope = (_label(country_axis, pos), wave) if country_axis is not None else wave
        by_wave.setdefault(scope, []).append(offender)

    wave_sizes: dict[Any, int] = {}
    if named["t"] is not None:
        codes, categories = named["t"]
        sizes = np.bincount(codes + 1, minlength=len(categories) + 1)
        wave_sizes = {str(categories[k]): int(sizes[k + 1])
                      for k in range(len(categories))}

    reports: list[dict[str, Any]] = []
    scopes = (sorted(by_wave, key=lambda w: str(w)) if country_axis is not None
              else sorted(by_wave, key=lambda w: (w is None, w)))
    for scope in scopes:
        report_country, wave = scope if country_axis is not None else (country, scope)
        rows = int(wave_sizes.get(wave, len(df)))
        if country_axis is not None:
            # Count the same country/wave slice that supplied the reference;
            # a Feature-shaped operand must not inflate either denominator.
            pos = next(p for p in positions
                       if (_label(country_axis, p), _label(named["t"], p)) == scope)
            mask = country_axis[0] == country_axis[0][pos]
            if named["t"] is not None:
                mask = mask & (named["t"][0] == named["t"][0][pos])
            rows = int(mask.sum())
        offenders = sorted(by_wave[scope], key=lambda o: -o["ratio"])
        reports.append({
            "site": "built-table-quantity",
            "country": report_country,
            "table": table,
            "column": column,
            "direction": direction,
            "wave": wave,
            "rows": rows,
            "n_implausible": len(offenders),
            "max_ratio": offenders[0]["ratio"],
            "k": QUANTITY_OUTLIER_K,
            "reference_quantile": quantile,
            "min_cell": QUANTITY_MIN_CELL,
            "reference_floor": floor,
            "offenders": offenders,
        })
        if table == "plantings":
            # A plot counts once (_screen_cells), so the message counts plots.
            # ``rows`` stays the frame's rows, as on every table.
            scope_rows = np.ones(len(df), dtype=bool)
            for axis, label in (("country", report_country), ("t", wave)):
                if named.get(axis) is not None:
                    codes, categories = named[axis]
                    scope_rows &= np.isin(codes, [
                        k for k, name in enumerate(categories) if str(name) == str(label)])
            reports[-1]["counted"] = "plot(s)"
            reports[-1]["n_judged"] = int((np.isfinite(q) & scope_rows).sum())
    return reports


def audit_uneven_plot_areas(df: Any, *, country: str, table: str) -> list[dict[str, Any]]:
    """Plots whose crops carry different planted areas, one report per wave (GH #2293).

    ``plantings.PlotAreaPlanted`` is the whole plot's area, repeated on each
    crop, and the forms say it should not vary.  Counts plots per visit, among
    those with a recorded area.  Rows on ``unknown_plot`` are not one plot and
    are left out.  An offender's ``reference`` and ``value`` are the smallest and
    the largest area recorded.
    """
    column = "PlotAreaPlanted"
    if (table != "plantings" or not isinstance(df, pd.DataFrame) or df.empty
            or column not in df.columns):
        return []
    rows = df[[column]].reset_index()
    keys = [k for k in ("country", "t", "season", "i", "plot_id") if k in rows]
    if "plot_id" not in keys:
        return []
    known = rows[rows["plot_id"].ne("unknown_plot").fillna(False) & rows[column].notna()]
    plots = known.groupby(keys, observed=True)[column].agg(["min", "max"]).reset_index()
    wave = [k for k in ("country", "t") if k in keys]
    reports = []
    for scope, cell in (plots.groupby(wave, observed=True) if wave else [((), plots)]):
        name = dict(zip(wave, scope))
        uneven = cell[cell["min"] < cell["max"]]
        if uneven.empty:
            continue
        same = np.logical_and.reduce([rows[k].eq(v).fillna(False) for k, v in name.items()]
                                     or [np.ones(len(rows), dtype=bool)])
        offenders = [{
            "i": str(r.i) if "i" in keys else None, "plot": str(r.plot_id),
            "season": str(r.season) if "season" in keys else None, "j": None, "u": None,
            "value": float(r.max_), "reference": float(r.min_),
            "ratio": round(float(r.max_ / r.min_), 1) if r.min_ > 0 else float("inf"),
        } for r in uneven.rename(columns={"min": "min_", "max": "max_"}).itertuples()]
        offenders.sort(key=lambda o: -o["ratio"])
        reports.append({
            "site": _UNEVEN_PLOT_AREA_SITE, "country": str(name.get("country", country)),
            "table": table, "column": column,
            "wave": str(name["t"]) if "t" in name else None,
            "rows": int(np.sum(same)), "counted": "plot(s)", "n_judged": len(cell),
            "n_implausible": len(offenders), "max_ratio": offenders[0]["ratio"],
            "offenders": offenders})
    return reports


# ---------------------------------------------------------------------------
# GH #1559 -- a SURVEY KILOGRAM against the mass its unit's SALE PRICES imply.
# ---------------------------------------------------------------------------

#: The rungs of the price-implied mass, finest first.  ``state`` is the sale's
#: ``Condition_sold`` on the price side and the harvest's ``condition`` on the
#: survey side, used only where BOTH are recorded; ``country`` and ``season`` join
#: every rung when the frame carries them (a ``Feature`` frame), and ``t`` always
#: does: a wave's prices never judge another wave's kilograms.  There is no region
#: rung, because ``Region`` lives in ``cluster_features`` and this runs on the read
#: path of a table that must not re-enter another one (``attach_recall``'s reason).
_SURVEY_KG_PRICE_RUNGS: tuple[tuple[str, bool], ...] = (
    ("t,j,state,u", True),
    ("t,j,u", False),
)


def _stated_masses(labels: Any) -> np.ndarray:
    """Kilograms each unit label STATES; ``NaN`` where it states none.

    The ruling's baseline is "kg sales plus sacks at stated mass": a label is
    read, never estimated -- :data:`~lsms_library.transformations.KNOWN_METRIC`'s
    mass tokens (``Kg``, ``Gramme``, ``Tonne``, ...) and what
    ``_parse_explicit_metric`` takes off a self-describing label (``Sac de 100
    kg``, ``Sac (50 Kg)``).  VOLUMES ARE NOT MASSES: litre spellings are dropped
    (``volume_as_mass=False``), as the food ladder's baseline drops them
    (``_BASELINE_UNIT_CONVERSION``).  A country's declared ``u_kg`` is not read:
    it is a table, not a label.  Applied to an axis's CATEGORIES, so each
    distinct label is parsed once.
    """
    from .transformations import _FLUID_UNITS, KNOWN_METRIC, _parse_explicit_metric

    fluids = {u.lower() for u in _FLUID_UNITS}
    out = np.full(len(labels), np.nan)
    for k, label in enumerate(labels):
        if label is None or pd.isna(label):
            continue
        text = str(label).strip()
        low = text.lower()
        if low in fluids:
            continue
        if low in KNOWN_METRIC:
            out[k] = float(KNOWN_METRIC[low])
            continue
        parsed = _parse_explicit_metric(text, volume_as_mass=False)
        if parsed is not None and np.isfinite(parsed) and parsed > 0:
            out[k] = float(parsed)
    return out


def _usable_units(labels: Any) -> np.ndarray:
    """Which unit labels name a unit at all, per label.

    Not the missing-unit sentinel (``Unknown``, ``Manquant``, NA), not blank, and
    not a currency-denominated label: a price per ``Value`` is the amount over
    itself (GH #1129).
    """
    from .transformations import _is_currency_denominated, _unit_sentinel_mask

    series = pd.Series(list(labels), dtype=object)
    sentinel = np.asarray(_unit_sentinel_mask(pd.DataFrame({"u": series})), dtype=bool)
    blank = series.astype(str).str.strip().eq("").to_numpy(dtype=bool)
    currency = _is_currency_denominated(series.fillna("").astype(str))
    return ~(sentinel | blank | currency)


def _axis_ids(df: pd.DataFrame, axis: str, vocab: dict[str, int]
              ) -> tuple[np.ndarray, np.ndarray, np.ndarray] | None:
    """Per-row ids of *axis*'s stripped, case-folded labels in a SHARED *vocab*.

    ``(row_ids, categories, codes)``: ``-1`` for a missing label, ``None`` for an absent
    axis.  Two axes read into one vocab compare by label -- a sold unit against a
    harvest unit, a sale state against a harvest state -- and case-folded because
    Niger's s16d sold labels arrive lower-case where s16c's do not (``CONTENTS.org``,
    "the SOLD unit is Unit_sold").  Only the categories are touched as text.
    """
    got = _axis(df, axis)
    if got is None:
        return None
    codes, categories = got
    cat_ids = np.full(len(categories), -1, dtype=np.int64)
    for k, label in enumerate(categories):
        if label is None or pd.isna(label):
            continue
        text = str(label).strip().casefold()
        if text:
            cat_ids[k] = vocab.setdefault(text, len(vocab))
    ids = np.full(len(codes), -1, dtype=np.int64)
    hit = codes >= 0
    ids[hit] = cat_ids[codes[hit]]
    return ids, categories, codes


def _per_row(axis: tuple[np.ndarray, np.ndarray, np.ndarray], per_category: np.ndarray,
             fill: Any) -> np.ndarray:
    """Spread a per-category array over the rows of an :func:`_axis_ids` result."""
    if axis is None:
        return None
    codes = axis[2]
    out = np.full(len(codes), fill, dtype=per_category.dtype)
    hit = codes >= 0
    out[hit] = per_category[codes[hit]]
    return out


def _fold(parts: list[np.ndarray]) -> np.ndarray:
    """One int64 group code from several id arrays (``-1`` = missing, a group)."""
    n = len(parts[0]) if parts else 0
    codes = np.zeros(n, dtype=np.int64)
    width = 1
    for ids in parts:
        w = int(ids.max()) + 2 if len(ids) else 1
        codes = codes * w + (ids + 1)
        width *= w
        if width > _MAX_COMBINED_WIDTH:
            codes = np.unique(codes, return_inverse=True)[1].astype(np.int64)
            width = int(codes.max()) + 1 if n else 1
    return codes


def _group_summary(codes: np.ndarray, values: np.ndarray, rows: np.ndarray
                   ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Per cell of *codes* over *rows*: ``(cell codes, n, median, spread)``.

    ``spread`` is ``p90/p10`` at ``n >= 10`` and ``max/min`` below -- the food
    ladder's dispersion statistic.  Quantiles interpolate linearly between order
    statistics, as ``Series.quantile`` does (:func:`_group_quantiles`' arithmetic).
    """
    keep = rows & np.isfinite(values)
    c, v = codes[keep], values[keep]
    if not len(c):
        empty = np.zeros(0)
        return np.zeros(0, dtype=np.int64), np.zeros(0, dtype=np.int64), empty, empty
    order = np.lexsort((v, c))
    c, v = c[order], v[order]
    first = np.flatnonzero(np.concatenate(([True], c[1:] != c[:-1])))
    counts = np.diff(np.concatenate((first, [len(c)])))

    def quantile(p: float) -> np.ndarray:
        position = p * (counts - 1)
        low = np.floor(position).astype(np.int64)
        high = np.ceil(position).astype(np.int64)
        frac = position - low
        return v[first + low] * (1.0 - frac) + v[first + high] * frac

    with np.errstate(divide="ignore", invalid="ignore"):
        spread = np.where(counts >= 10, quantile(0.9) / quantile(0.1),
                          quantile(1.0) / quantile(0.0))
    return c[first], counts, quantile(0.5), spread


def _lookup(cells: np.ndarray, want: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """``(slot, hit)``: where each of *want* sits in the sorted *cells*."""
    if not len(cells):
        return np.zeros(len(want), dtype=np.int64), np.zeros(len(want), dtype=bool)
    slot = np.clip(np.searchsorted(cells, want), 0, len(cells) - 1)
    return slot, cells[slot] == want


def survey_kg_price_factors(df: Any) -> pd.DataFrame | None:
    """Per-row PRICE-IMPLIED kilograms per unit for ``crop_production`` (GH #1559).

    The measurement half of :func:`audit_survey_kg_prices`, public for tests and
    for an analyst who wants the per-row comparison rather than the offenders.
    Returns ``None`` when nothing can be judged (no ``Quantity_kg``, no sales, no
    ``u`` or ``Unit_sold``); otherwise a frame on *df*'s index, in its order:

    ``kg_survey``
        ``Quantity_kg / Quantity`` on rows with both finite and positive and a
        usable harvest unit that states NO mass, else NaN.  A stated-mass unit is
        never judged here: it is in the baseline, and
        ``transformations.harvest_kg_factors``' ``kg_survey_off_label`` judges it
        against its label, so the two screens never name the same row.
    ``kg_price_implied``
        median ``Value_sold / Quantity_sold`` of the cell's sales in that unit,
        over the median price per kilogram of its sales in a unit STATING a mass,
        read at that mass (:func:`_stated_masses`).  NaN where no rung passes its
        gates.
    ``kg_price_rung``
        ``'t,j,state,u'`` or ``'t,j,u'`` (:data:`_SURVEY_KG_PRICE_RUNGS`).
    ``kg_price_n_unit`` / ``kg_price_n_kg``
        sales behind each side of the ratio.
    ``kg_price_unit_price`` / ``kg_price_kg_price``
        the two medians.
    ``survey_over_implied``
        ``kg_survey / kg_price_implied``.
    ``kg_price_flag``
        ``'low'`` below :data:`SURVEY_KG_PRICE_BAND`, ``'high'`` above, else missing
        (read it with ``notna()``: pandas 3 may store the column as ``str``).

    A sale is a row with ``Quantity_sold > 0``, ``Value_sold > 0`` and a usable
    ``Unit_sold`` -- the sale's OWN unit, never the harvest's (GH #824).  The
    Malawi price reference further requires an affirmative sale and complete
    line coverage on each donor, on both sides of the ratio (GH #2775). A
    harvest can be judged even if its household has no eligible sale. The
    survey's sold kilograms (``Quantity_sold_kg``) are not read: on a sale in the
    harvest's unit they equal the harvest's kilograms per unit on most rows (Niger
    2021-22: 939 of 1,134), so they would judge the survey by itself.

    Integer codes throughout, as Site Q's arithmetic is: only an axis's
    categories are ever handled as text, because this runs on every
    ``crop_production`` read.
    """
    if not isinstance(df, pd.DataFrame) or df.empty:
        return None
    from ._pooled import country_codes, has_country
    if has_country(df):
        country_codes(df, "survey_kg_price_factors")
    if any(c not in df.columns
           for c in ("Quantity", "Quantity_kg", "Quantity_sold", "Value_sold")):
        return None
    total = _numeric(df["Quantity_kg"])
    quantity = _numeric(df["Quantity"])
    survey = np.isfinite(total) & (total > 0) & np.isfinite(quantity) & (quantity > 0)
    if not survey.any():
        return None
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        kg_survey = total / quantity
    ref = _sale_price_reference(df, survey)
    if ref is None:
        return None
    judged = ref["judged"]
    implied = ref["implied"]
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = np.where(judged, kg_survey, np.nan) / implied
    low, high = SURVEY_KG_PRICE_BAND
    flag = np.full(len(df), None, dtype=object)
    flag[np.isfinite(ratio) & (ratio < low)] = "low"
    flag[np.isfinite(ratio) & (ratio > high)] = "high"
    return pd.DataFrame({
        "kg_survey": np.where(judged, kg_survey, np.nan),
        "kg_price_implied": implied,
        "kg_price_rung": ref["rung"],
        "kg_price_n_unit": ref["n_unit"],
        "kg_price_n_kg": ref["n_kg"],
        "kg_price_unit_price": ref["unit_price"],
        "kg_price_kg_price": ref["kg_price"],
        "survey_over_implied": ratio,
        "kg_price_flag": flag,
    }, index=df.index)


def _sale_price_reference(df: pd.DataFrame, candidate: np.ndarray
                          ) -> dict[str, np.ndarray] | None:
    """The PRICE-IMPLIED kilograms per unit of each *candidate* row's harvest unit.

    The reference both GH #1559 screens judge against, factored out of
    :func:`survey_kg_price_factors` (GH #1755) so that the survey's own
    kilograms and a reported ``KgFactor`` are judged on ONE footing: the same
    sales, rungs, support floors, spread gate and band.  A row is ``judged``
    where it is a *candidate*, its harvest unit is usable and states NO mass.
    ``None`` when the frame has no ``u`` or no ``Unit_sold`` axis; arrays of
    ``len(df)`` otherwise (``implied`` NaN where no rung passes its gates).
    """
    from ._sale_evidence import supported_sale_prices

    n = len(df)
    units: dict[str, int] = {}
    harvest_u = _axis_ids(df, "u", units)
    sold_u = _axis_ids(df, "Unit_sold", units)
    if harvest_u is None or sold_u is None:
        return None

    sold_q = _numeric(df["Quantity_sold"])
    sold_v = _numeric(df["Value_sold"])
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        price = sold_v / sold_q
    mass_sold = _per_row(sold_u, _stated_masses(sold_u[1]), np.nan)
    mass_harvest = _per_row(harvest_u, _stated_masses(harvest_u[1]), np.nan)
    usable_sold = _per_row(sold_u, _usable_units(sold_u[1]), False)
    usable_harvest = _per_row(harvest_u, _usable_units(harvest_u[1]), False)
    sale = (np.isfinite(sold_q) & (sold_q > 0) & np.isfinite(sold_v) & (sold_v > 0)
            & np.isfinite(price) & (price > 0) & usable_sold)
    sale &= supported_sale_prices(df)
    by_mass = sale & np.isfinite(mass_sold)
    by_unit = sale & ~np.isfinite(mass_sold)
    judged = candidate & usable_harvest & ~np.isfinite(mass_harvest)
    with np.errstate(divide="ignore", invalid="ignore"):
        price_kg = np.where(by_mass, price / mass_sold, np.nan)

    implied = np.full(n, np.nan)
    rung = np.full(n, None, dtype=object)
    n_unit = np.full(n, np.nan)
    n_kg = np.full(n, np.nan)
    unit_price = np.full(n, np.nan)
    kg_price = np.full(n, np.nan)

    base = []
    for a in ("country", "t", "season", "j"):
        got = _axis_ids(df, a, {})
        if got is not None:
            base.append(got[0])
    if not base:
        base = [np.zeros(n, dtype=np.int64)]
    states: dict[str, int] = {}
    harvest_s = _axis_ids(df, "condition", states)
    sold_s = _axis_ids(df, "Condition_sold", states)
    known = np.array([not t.startswith("unknown") for t in states], dtype=bool)

    def state_known(ids: tuple[np.ndarray, np.ndarray] | None) -> np.ndarray:
        if ids is None or not len(known):
            return np.zeros(n, dtype=bool)
        row = ids[0]
        out = np.zeros(n, dtype=bool)
        hit = row >= 0
        out[hit] = known[row[hit]]
        return out

    harvest_known, sold_known = state_known(harvest_s), state_known(sold_s)
    none = np.full(n, -1, dtype=np.int64)
    harvest_state = harvest_s[0] if harvest_s is not None else none
    sold_state = sold_s[0] if sold_s is not None else none

    if by_mass.any() and by_unit.any() and judged.any():
        for name, with_state in _SURVEY_KG_PRICE_RUNGS:
            todo = judged & np.isnan(implied)
            mass_rows, unit_rows = by_mass, by_unit
            if with_state:
                todo &= harvest_known
                mass_rows, unit_rows = by_mass & sold_known, by_unit & sold_known
            if not (todo.any() and mass_rows.any() and unit_rows.any()):
                continue
            # The two sides must fold to ONE radix, or a sale's cell and a harvest
            # row's cell cannot compare as integers: fold the sale and harvest
            # halves together (the state column differs between them), and give the
            # two unit columns one width.
            if with_state:
                stacked = _fold([np.concatenate((b, b)) for b in base]
                                + [np.concatenate((sold_state, harvest_state))])
                sale_base, want_base = stacked[:n], stacked[n:]
            else:
                sale_base = want_base = _fold(base)
            width_u = int(max(sold_u[0].max(), harvest_u[0].max())) + 2
            sale_cell = sale_base * width_u + (sold_u[0] + 1)
            want_cell = want_base * width_u + (harvest_u[0] + 1)
            m_cells, m_n, m_med, m_spread = _group_summary(sale_base, price_kg, mass_rows)
            u_cells, u_n, u_med, u_spread = _group_summary(sale_cell, price, unit_rows)
            m_ok = (m_n >= SURVEY_KG_PRICE_MIN_BASELINE) & (m_spread <= SURVEY_KG_PRICE_MAX_SPREAD)
            u_ok = (u_n >= SURVEY_KG_PRICE_MIN_REPORTS) & (u_spread <= SURVEY_KG_PRICE_MAX_SPREAD)
            pos = np.flatnonzero(todo)
            m_slot, m_hit = _lookup(m_cells, want_base[pos])
            u_slot, u_hit = _lookup(u_cells, want_cell[pos])
            hit = m_hit & u_hit
            hit[hit] = m_ok[m_slot[hit]] & u_ok[u_slot[hit]]
            if not hit.any():
                continue
            take = pos[hit]
            mu, mk = u_med[u_slot[hit]], m_med[m_slot[hit]]
            implied[take] = mu / mk
            rung[take] = name
            n_unit[take] = u_n[u_slot[hit]]
            n_kg[take] = m_n[m_slot[hit]]
            unit_price[take] = mu
            kg_price[take] = mk

    return {"judged": judged, "implied": implied, "rung": rung, "n_unit": n_unit,
            "n_kg": n_kg, "unit_price": unit_price, "kg_price": kg_price}


def audit_survey_kg_prices(df: Any, *, country: str,
                           table: str = "crop_production") -> list[dict[str, Any]]:
    """Name every survey kilogram outside the band of its price-implied mass (GH #1559).

    REPORT ONLY, by the same contract as the rest of this module: it reads *df*
    and returns reports; it never touches a value.  One report per wave and
    direction (``'low'``: below 0.1x, ``'high'``: above 10x), each naming every
    offending row with the implied factor, both cell sizes, both medians and the
    rung, because a reader must be able to see what the row was judged against.
    ``[]`` for any table but ``crop_production``, for a frame with no survey
    kilograms, and where nothing fires.

    A flag, not a verdict.  The price-implied mass has measured biases of its own
    (the GH #1559 rung design memo): survey kilograms run 1.1-1.4x it at the
    median; a state the sale does not share moves a price per kilogram by about
    2.4x (shelled against unshelled groundnut) and only the EHCVM waves record a
    state; sacks are read at their stated mass, which the survey's own kilograms
    dispute; and the prices come from the fifth of households that sell.
    """
    if str(table) != "crop_production":
        return []
    from ._sale_evidence import sale_audit_frame

    factors = survey_kg_price_factors(sale_audit_frame(df, country))
    if factors is None:
        return []
    flagged = factors["kg_price_flag"].notna().to_numpy(dtype=bool)
    if not flagged.any():
        return []

    named = {a: _axis(df, a) for a in ("country", "t", "i", "plot", "j", "u", "condition")}
    judged = (np.isfinite(factors["kg_price_implied"].to_numpy(dtype="float64"))
              & np.isfinite(factors["kg_survey"].to_numpy(dtype="float64")))
    quantity = _numeric(df["Quantity"])
    total = _numeric(df["Quantity_kg"])
    cols = {c: factors[c].to_numpy() for c in factors.columns}
    n = len(df)
    country_codes = (named["country"][0] if named["country"] is not None
                     else np.zeros(n, dtype=np.int64))
    wave_codes = named["t"][0] if named["t"] is not None else np.zeros(n, dtype=np.int64)

    by_scope: dict[tuple[int, int, str], list[dict[str, Any]]] = {}
    for pos in np.flatnonzero(flagged):
        direction = str(cols["kg_price_flag"][pos])
        value = float(cols["kg_survey"][pos])
        implied = float(cols["kg_price_implied"][pos])
        fold = value / implied if direction == "high" else implied / value
        offender = {
            "i": _label(named["i"], pos),
            "plot": _label(named["plot"], pos),
            "j": _label(named["j"], pos),
            "u": _label(named["u"], pos),
            "condition": _label(named["condition"], pos),
            "value": value,
            "quantity": float(quantity[pos]),
            "quantity_kg": float(total[pos]),
            "implied": implied,
            "reference": implied,
            "survey_over_implied": float(cols["survey_over_implied"][pos]),
            "ratio": round(float(fold), 1),
            "rung": (None if pd.isna(cols["kg_price_rung"][pos])
                     else str(cols["kg_price_rung"][pos])),
            "n_unit_sales": int(cols["kg_price_n_unit"][pos]),
            "n_kg_sales": int(cols["kg_price_n_kg"][pos]),
            "unit_price": float(cols["kg_price_unit_price"][pos]),
            "kg_price": float(cols["kg_price_kg_price"][pos]),
            "row_position": int(pos),
        }
        key = (int(country_codes[pos]), int(wave_codes[pos]), direction)
        by_scope.setdefault(key, []).append(offender)

    reports: list[dict[str, Any]] = []
    scopes = []
    for key, offenders in by_scope.items():
        pos = offenders[0]["row_position"]
        label_c = _label(named["country"], pos) if named["country"] is not None else country
        scopes.append((str(label_c), str(_label(named["t"], pos)), key[2], key))
    for label_c, wave, direction, key in sorted(scopes):
        in_scope = (country_codes == key[0]) & (wave_codes == key[1])
        offenders = sorted(by_scope[key], key=lambda o: -o["ratio"])
        reports.append({
            "site": _SURVEY_KG_PRICE_SITE,
            "country": label_c,
            "table": "crop_production",
            "column": _SURVEY_KG_PRICE_COLUMN,
            "definition": "Quantity_kg / Quantity",
            "direction": direction,
            "wave": None if named["t"] is None else wave,
            "rows": int(in_scope.sum()),
            "n_judged": int((judged & in_scope).sum()),
            "n_implausible": len(offenders),
            "max_ratio": offenders[0]["ratio"],
            "k": SURVEY_KG_PRICE_BAND[1],
            "band": list(SURVEY_KG_PRICE_BAND),
            "min_reports": SURVEY_KG_PRICE_MIN_REPORTS,
            "min_baseline": SURVEY_KG_PRICE_MIN_BASELINE,
            "max_spread": SURVEY_KG_PRICE_MAX_SPREAD,
            "offenders": offenders,
        })
    return reports


# ---------------------------------------------------------------------------
# GH #1755 -- a REPORTED KgFactor against the same sale-price reference.
# ---------------------------------------------------------------------------

def reported_kg_factor_price_factors(df: Any) -> pd.DataFrame | None:
    """Per-row PRICE-IMPLIED kilograms per unit against a REPORTED ``KgFactor`` (GH #1755).

    The measurement half of :func:`audit_reported_kg_factor_prices`.  The #1559
    screen judges the survey's own kilograms (``Quantity_kg / Quantity``) and
    never a factor the instrument wrote per unit; this judges that factor
    (ruling @ligon 2026-12-11, R20 b, "the #1755 screen only"), against the
    SAME reference (:func:`_sale_price_reference`: sales, rungs, floors, spread
    gate and :data:`SURVEY_KG_PRICE_BAND`).  A candidate is a row with a finite
    positive ``KgFactor`` on a finite positive ``Quantity``; it is judged where
    its harvest unit is usable and states NO mass, exactly as the survey screen
    judges.  ``None`` when nothing can be judged (no ``KgFactor``, no sales, no
    ``u`` or ``Unit_sold``); otherwise a frame on *df*'s index, in its order:

    ``kg_reported``
        the row's ``KgFactor`` where judged, else NaN.
    ``kg_price_implied`` ... ``kg_price_kg_price``
        as :func:`survey_kg_price_factors`.
    ``reported_over_implied``
        ``kg_reported / kg_price_implied``.
    ``kg_price_flag``
        ``'low'`` / ``'high'`` outside the band, else missing (read with ``notna()``).
    ``reported_factor_status``
        on every candidate row, ``'accepted'`` or ``'rejected'`` by the existing
        reported-factor rules (``transformations._screen_reported_factors``: the
        kilogram unit at 1, the :data:`~lsms_library.transformations.KG_FACTOR_MAX`
        ceiling, the year signature, and GH #2216's 10x band around the mass a
        label states, which no JUDGED row can trip), which this screen READS and never applies:
        an accepted factor may serve ``harvest_kg``'s ``reported`` rung, a
        rejected one falls through to the rungs below it.
    ``survey_kg_on_row``
        the row also carries a positive ``Quantity_kg``, which ``harvest_kg``
        reads first (``survey_kg``), so its served kilograms do not come from
        this factor.  The survey screen judges that total on its own site.

    Report only: the factor is never clipped, rescaled or refused here.
    """
    if not isinstance(df, pd.DataFrame) or df.empty:
        return None
    from ._pooled import country_codes, has_country
    if has_country(df):
        country_codes(df, "reported_kg_factor_price_factors")
    if any(c not in df.columns
           for c in ("Quantity", "KgFactor", "Quantity_sold", "Value_sold")):
        return None
    factor = _numeric(df["KgFactor"])
    quantity = _numeric(df["Quantity"])
    candidate = (np.isfinite(factor) & (factor > 0)
                 & np.isfinite(quantity) & (quantity > 0))
    if not candidate.any():
        return None
    ref = _sale_price_reference(df, candidate)
    if ref is None:
        return None
    judged = ref["judged"]
    implied = ref["implied"]
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = np.where(judged, factor, np.nan) / implied
    low, high = SURVEY_KG_PRICE_BAND
    flag = np.full(len(df), None, dtype=object)
    flag[np.isfinite(ratio) & (ratio < low)] = "low"
    flag[np.isfinite(ratio) & (ratio > high)] = "high"
    from .transformations import _screen_reported_factors

    _, rejected = _screen_reported_factors(df, df["KgFactor"])
    rejected = np.asarray(rejected, dtype=bool)
    status = np.full(len(df), None, dtype=object)
    status[candidate & ~rejected] = "accepted"
    status[candidate & rejected] = "rejected"
    if "Quantity_kg" in df.columns:
        total = _numeric(df["Quantity_kg"])
        survey_kg = np.isfinite(total) & (total > 0)
    else:
        survey_kg = np.zeros(len(df), dtype=bool)
    return pd.DataFrame({
        "kg_reported": np.where(judged, factor, np.nan),
        "kg_price_implied": implied,
        "kg_price_rung": ref["rung"],
        "kg_price_n_unit": ref["n_unit"],
        "kg_price_n_kg": ref["n_kg"],
        "kg_price_unit_price": ref["unit_price"],
        "kg_price_kg_price": ref["kg_price"],
        "reported_over_implied": ratio,
        "kg_price_flag": flag,
        "reported_factor_status": status,
        "survey_kg_on_row": survey_kg,
    }, index=df.index)


def audit_reported_kg_factor_prices(df: Any, *, country: str,
                                    table: str = "crop_production") -> list[dict[str, Any]]:
    """Name every reported ``KgFactor`` outside the band of its price-implied mass (GH #1755).

    REPORT ONLY, by this module's contract: it reads *df* and returns reports;
    it never touches a value, and it does not change which factor serves.  One
    report per wave and direction, filed under its own site
    (``'reported-kg-factor-price'``, column ``'KgFactor'``), so a row is never
    counted twice in one check.  Each report splits what it judged and named
    by the factor's existing status, ``accepted`` or ``rejected``
    (:func:`reported_kg_factor_price_factors`), and each offender carries that
    status and whether the row's served kilograms come from ``Quantity_kg``
    instead.  ``[]`` for any table but ``crop_production``, for a frame with
    nothing to judge, and where nothing fires.  The reference's biases are
    those of :func:`audit_survey_kg_prices`: a flag, not a verdict.
    """
    if str(table) != "crop_production":
        return []
    from ._sale_evidence import sale_audit_frame

    factors = reported_kg_factor_price_factors(sale_audit_frame(df, country))
    if factors is None:
        return []
    flagged = factors["kg_price_flag"].notna().to_numpy(dtype=bool)
    if not flagged.any():
        return []

    named = {a: _axis(df, a) for a in ("country", "t", "i", "plot", "j", "u", "condition")}
    cols = {c: factors[c].to_numpy() for c in factors.columns}
    judged = (np.isfinite(cols["kg_price_implied"].astype("float64"))
              & np.isfinite(cols["kg_reported"].astype("float64")))
    accepted = cols["reported_factor_status"] == "accepted"
    rejected = cols["reported_factor_status"] == "rejected"
    quantity = _numeric(df["Quantity"])
    n = len(df)
    country_codes = (named["country"][0] if named["country"] is not None
                     else np.zeros(n, dtype=np.int64))
    wave_codes = named["t"][0] if named["t"] is not None else np.zeros(n, dtype=np.int64)

    by_scope: dict[tuple[int, int, str], list[dict[str, Any]]] = {}
    for pos in np.flatnonzero(flagged):
        direction = str(cols["kg_price_flag"][pos])
        value = float(cols["kg_reported"][pos])
        implied = float(cols["kg_price_implied"][pos])
        fold = value / implied if direction == "high" else implied / value
        offender = {
            "i": _label(named["i"], pos),
            "plot": _label(named["plot"], pos),
            "j": _label(named["j"], pos),
            "u": _label(named["u"], pos),
            "condition": _label(named["condition"], pos),
            "value": value,
            "quantity": float(quantity[pos]),
            "implied": implied,
            "reference": implied,
            "reported_over_implied": float(cols["reported_over_implied"][pos]),
            "ratio": round(float(fold), 1),
            "status": str(cols["reported_factor_status"][pos]),
            "survey_kg_on_row": bool(cols["survey_kg_on_row"][pos]),
            "rung": (None if pd.isna(cols["kg_price_rung"][pos])
                     else str(cols["kg_price_rung"][pos])),
            "n_unit_sales": int(cols["kg_price_n_unit"][pos]),
            "n_kg_sales": int(cols["kg_price_n_kg"][pos]),
            "unit_price": float(cols["kg_price_unit_price"][pos]),
            "kg_price": float(cols["kg_price_kg_price"][pos]),
            "row_position": int(pos),
        }
        key = (int(country_codes[pos]), int(wave_codes[pos]), direction)
        by_scope.setdefault(key, []).append(offender)

    reports: list[dict[str, Any]] = []
    scopes = []
    for key, offenders in by_scope.items():
        pos = offenders[0]["row_position"]
        label_c = _label(named["country"], pos) if named["country"] is not None else country
        scopes.append((str(label_c), str(_label(named["t"], pos)), key[2], key))
    for label_c, wave, direction, key in sorted(scopes):
        in_scope = (country_codes == key[0]) & (wave_codes == key[1])
        offenders = sorted(by_scope[key], key=lambda o: -o["ratio"])
        reports.append({
            "site": _REPORTED_KG_FACTOR_PRICE_SITE,
            "country": label_c,
            "table": "crop_production",
            "column": _REPORTED_KG_FACTOR_PRICE_COLUMN,
            "definition": "KgFactor (kg per one harvest unit, as reported)",
            "direction": direction,
            "wave": None if named["t"] is None else wave,
            "rows": int(in_scope.sum()),
            "n_judged": int((judged & in_scope).sum()),
            "n_judged_accepted": int((judged & in_scope & accepted).sum()),
            "n_judged_rejected": int((judged & in_scope & rejected).sum()),
            "n_implausible": len(offenders),
            "n_implausible_accepted": sum(o["status"] == "accepted" for o in offenders),
            "n_implausible_rejected": sum(o["status"] == "rejected" for o in offenders),
            "max_ratio": offenders[0]["ratio"],
            "k": SURVEY_KG_PRICE_BAND[1],
            "band": list(SURVEY_KG_PRICE_BAND),
            "min_reports": SURVEY_KG_PRICE_MIN_REPORTS,
            "min_baseline": SURVEY_KG_PRICE_MIN_BASELINE,
            "max_spread": SURVEY_KG_PRICE_MAX_SPREAD,
            "offenders": offenders,
        })
    return reports


# ---------------------------------------------------------------------------
# Reporting -- one choke point, mirroring null_read_audit._emit_null_read_report
# ---------------------------------------------------------------------------

#: ``{(table, column): what the value is}`` for a screened column that holds a
#: KILOGRAM TOTAL while its cell is keyed on the row's harvest ``u`` (GH #1560,
#: red team F2).  Printed as ``u=Sac (100 Kg) 1,150,000``, a total of kilograms
#: sold read as 1,150,000 sacks.  For these the message names the unit
#: ``harvest_u`` and puts the value's own unit after the value and the reference.
#: The unit stays in the message because the reference IS that harvest-unit
#: cell's.  Wording only: which rows are named, and the structured report
#: (``u``, ``rung``, ``value``), do not depend on it.  ``Quantity_kg`` reads the
#: same way and is left as it was.  The field team's kilogram estimate (GH #2124)
#: is the same kind of value in the same harvest-unit cell.
_KG_TOTAL_ON_HARVEST_U: dict[tuple[str, str], str] = {
    ("crop_production", "Quantity_sold_kg"): "kg sold",
    ("crop_production", "Quantity_kg_estimate"): "kg estimated",
}


def _format_offender(offender: dict[str, Any], direction: str = "high",
                     quantile: float = QUANTITY_REFERENCE_QUANTILE,
                     kg_total: str | None = None, table: str | None = None) -> str:
    parts = [f"i={offender['i']}"]
    if offender["plot"] is not None:
        parts.append(f"plot={offender['plot']}")
    if "animal" in offender:
        parts.append(f"animal={offender['animal']}")
    elif offender["j"] is not None:
        parts.append(offender["j"])
    for axis in ("pid", "input", "period", "season", "visit", "use"):
        if axis in offender:
            parts.append(f"{axis}={offender[axis]}")
    if table == "plot_labor":
        for axis in ("stage", "worker", "source", "labor_obs"):
            if offender.get(axis) is not None:
                parts.append(f"{axis}={offender[axis]}")
    if "Unit_sold" in offender:
        for axis in ("Unit_sold", "harvest_u", "Condition_sold", "v", "source", "s",
                     "production_obs"):
            if offender.get(axis) is not None:
                parts.append(f"{axis}={offender[axis]}")
    elif offender.get("Unit_purchased") is not None:
        parts.append(f"Unit_purchased={offender['Unit_purchased']}")
    elif offender["u"] is not None:
        parts.append(f"{'harvest_u' if kg_total else 'u'}={offender['u']}")
    scale = (f"x{offender['ratio']:,.1f} its" if direction == "high"
             else f"1/{offender['ratio']:,.1f} of its")
    unit = f" {kg_total}" if kg_total else ""
    rung = offender["rung"]
    if kg_total and rung:
        rung = ",".join("harvest_u" if a == "u" else a for a in str(rung).split(","))
    parts.append(f"{offender['value']:,.10g}{unit} ({scale} "
                 f"cell's p{quantile * 100:.0f} of "
                 f"{offender['reference']:,.10g}{unit}, cell keyed on "
                 f"{rung})")
    return " ".join(parts)


def _format_survey_kg_price_report(report: dict[str, Any]) -> str:
    """The GH #1559 warning.  Its own text: the reference is a price ratio, not a p90."""
    where = f"{report['country']}/{report['table']}"
    if report.get("wave"):
        where = f"{where} {report['wave']}"
    offenders = report["offenders"]
    shown = offenders[:_MAX_NAMED]
    more = len(offenders) - len(shown)
    low, high = report["band"]
    side = (f"more than {high:g}x" if report["direction"] == "high"
            else f"less than {low:g}x")

    def one(o: dict[str, Any]) -> str:
        parts = [f"i={o['i']}"]
        if o["plot"] is not None:
            parts.append(f"plot={o['plot']}")
        if o["j"] is not None:
            parts.append(str(o["j"]))
        if o["u"] is not None:
            parts.append(f"u={o['u']}")
        if o.get("condition") is not None:
            parts.append(f"condition={o['condition']}")
        parts.append(
            f"{o['quantity_kg']:,.10g} kg on {o['quantity']:,.10g} = {o['value']:,.4g} kg per "
            f"unit against {o['implied']:,.4g} implied ({o['survey_over_implied']:,.3g}x; "
            f"{o['n_unit_sales']} sales in the unit, {o['n_kg_sales']} by mass; cell {o['rung']})")
        return " ".join(parts)

    listed = "; ".join(one(o) for o in shown)
    return (
        f"{where}: {report['n_implausible']:,} of the {report['n_judged']:,} row(s) this "
        f"screen can judge (of {report['rows']:,}) report a survey kilogram per unit "
        f"(Quantity_kg / Quantity) {side} the kilograms per unit the wave's own crop sales "
        f"imply (median price per unit sold, over the median price per kilogram of sales "
        f"in Kg or in a unit stating its mass, read at that mass; same wave and crop, and "
        f"the same product state where both record one; at least "
        f"{report['min_reports']} sales on each side, spread at most "
        f"{report['max_spread']:g}x): {listed}{f' (+{more} more)' if more else ''}. "
        f"NOTHING HAS BEEN CHANGED -- these rows are returned exactly as they are stored. "
        f"A flag, not a verdict: the price-implied mass has biases of its own (survey "
        f"kilograms run 1.1-1.4x it at the median, sacks are read at their stated mass, "
        f"a state the sale does not share moves a price per kilogram, and the prices are "
        f"the sellers'). A sack or a total keyed against a small unit's label may be "
        f"the answer; that is not established. Use quantity_reports() to get the rows "
        f"programmatically. Set {_QUANTITY_STRICT_ENV}=1 to make this fatal."
    )


def _format_reported_kg_factor_price_report(report: dict[str, Any]) -> str:
    """The GH #1755 warning: a reported factor against the #1559 price reference."""
    where = f"{report['country']}/{report['table']}"
    if report.get("wave"):
        where = f"{where} {report['wave']}"
    offenders = report["offenders"]
    shown = offenders[:_MAX_NAMED]
    more = len(offenders) - len(shown)
    low, high = report["band"]
    side = (f"more than {high:g}x" if report["direction"] == "high"
            else f"less than {low:g}x")

    def one(o: dict[str, Any]) -> str:
        parts = [f"i={o['i']}"]
        if o["plot"] is not None:
            parts.append(f"plot={o['plot']}")
        if o["j"] is not None:
            parts.append(str(o["j"]))
        if o["u"] is not None:
            parts.append(f"u={o['u']}")
        if o.get("condition") is not None:
            parts.append(f"condition={o['condition']}")
        parts.append(
            f"KgFactor {o['value']:,.4g} ({o['status']}"
            f"{', served kg from Quantity_kg' if o.get('survey_kg_on_row') else ''}) "
            f"against {o['implied']:,.4g} implied ({o['reported_over_implied']:,.3g}x; "
            f"{o['n_unit_sales']} sales in the unit, {o['n_kg_sales']} by mass; cell {o['rung']})")
        return " ".join(parts)

    listed = "; ".join(one(o) for o in shown)
    return (
        f"{where}: {report['n_implausible']:,} of the {report['n_judged']:,} reported "
        f"KgFactor(s) this screen can judge (of {report['rows']:,} rows; "
        f"{report['n_implausible_accepted']:,} named of {report['n_judged_accepted']:,} judged "
        f"that pass the reported-factor rules, {report['n_implausible_rejected']:,} of "
        f"{report['n_judged_rejected']:,} that those rules already reject) are {side} the "
        f"kilograms per unit the wave's own crop sales imply (the GH #1559 reference: median "
        f"price per unit sold, over the median price per kilogram of sales in Kg or in a unit "
        f"stating its mass; same wave and crop, and the same product state where both record "
        f"one; at least {report['min_reports']} sales on each side, spread at most "
        f"{report['max_spread']:g}x): {listed}{f' (+{more} more)' if more else ''}. "
        f"NOTHING HAS BEEN CHANGED -- every KgFactor is returned as recorded, and which "
        f"factor harvest_kg serves is not affected. A flag, not a verdict: the price-implied "
        f"mass has biases of its own (sacks are read at their stated mass, a state the sale "
        f"does not share moves a price per kilogram, and the prices are the sellers'). Use "
        f"quantity_reports() to get the rows programmatically. Set {_QUANTITY_STRICT_ENV}=1 "
        f"to make this fatal."
    )


def _count_text(report: dict[str, Any]) -> str:
    """How many of how many, in the unit the screen counted: rows, or plots."""
    if "counted" in report:
        return f"{report['n_implausible']:,} of {report['n_judged']:,} {report['counted']}"
    return f"{report['n_implausible']:,} of {report['rows']:,} row(s)"


def _format_aggregate_report(report: dict[str, Any]) -> str:
    """The default text (GH #2354): where, which field, how many.  No row of it."""
    where = f"{report['country']}/{report['table']}"
    if report.get("wave"):
        where = f"{where} {report['wave']}"
    site = report.get("site")
    high = report.get("direction", "high") == "high"
    if site == _UNEVEN_PLOT_AREA_SITE:
        rule = "that differs between the crops of the plot"
    elif site in _COMPARABLE_SET_SITES:
        rule = f"above its row's '{report['compared_to']}'"
    elif site in (_SURVEY_KG_PRICE_SITE, _REPORTED_KG_FACTOR_PRICE_SITE):
        rule = (f"{'above' if high else 'below'} the {report['band'][0]:g}-"
                f"{report['band'][1]:g}x band around what the wave's crop sales imply")
    else:
        rule = (f"more than {report['k']:,.0f}x {'above' if high else 'below'} the "
                f"{report['reference_quantile'] * 100:.0f}th percentile of comparable rows")
    judged = (f" ({report['n_judged']:,} judged)"
              if "n_judged" in report and "counted" not in report else "")
    return (
        f"{where}: {_count_text(report)}{judged} "
        f"report a '{report['column']}' {rule}. "
        f"NOTHING HAS BEEN CHANGED -- these rows are returned exactly as they are "
        f"stored. A flag, not a verdict. This message names no row: in this process "
        f"quantity_reports(country={report['country']!r}, table={report['table']!r}) "
        f"returns them, and {_QUANTITY_DETAIL_ENV}=1 adds examples here. "
        f"Set {_QUANTITY_STRICT_ENV}=1 to make this fatal."
    )


def _format_quantity_report(report: dict[str, Any]) -> str:
    if not _quantity_detail():
        return _format_aggregate_report(report)
    if report.get("site") == _SURVEY_KG_PRICE_SITE:
        return _format_survey_kg_price_report(report)
    if report.get("site") == _REPORTED_KG_FACTOR_PRICE_SITE:
        return _format_reported_kg_factor_price_report(report)
    if report.get("site") == _UNEVEN_PLOT_AREA_SITE:
        shown = "; ".join(
            f"i={o['i']} plot={o['plot']} season={o['season']}: "
            f"{o['reference']:,.4g} to {o['value']:,.4g} ha"
            for o in report["offenders"][:_MAX_NAMED])
        return f"{_format_aggregate_report(report)} Examples: {shown}."
    if report.get("site") in _COMPARABLE_SET_SITES:
        from .comparable_sets import format_report
        return format_report(report)
    where = f"{report['country']}/{report['table']}"
    if report.get("wave"):
        where = f"{where} {report['wave']}"
    offenders = report["offenders"]
    shown = offenders[:_MAX_NAMED]
    more = len(offenders) - len(shown)
    direction = report.get("direction", "high")
    kg_total = _KG_TOTAL_ON_HARVEST_U.get((report["table"], report["column"]))
    listed = "; ".join(
        _format_offender(o, direction, report["reference_quantile"], kg_total,
                         table=report["table"])
        for o in shown)
    if direction == "high":
        tail = (f"more than {report['k']:,.0f}x the "
                f"{report['reference_quantile'] * 100:.0f}th percentile")
        answers = ("a quantity keyed into a container field, a calendar year "
                   "keyed into a quantity field, and a missing-value sentinel "
                   "that was never stripped have each been the answer in this "
                   "corpus")
    else:
        tail = (f"more than {report['k']:,.0f}x below the "
                f"{report['reference_quantile'] * 100:.0f}th percentile")
        answers = ("most such rows in this corpus sit under a 'Value' unit or a "
                   "gram or millilitre unit. Check the recorded scale. A small "
                   "amount may be real")
    comparison = ("same wave, unit and crop where at least "
                  f"{report['min_cell']} such rows exist; zeros never set the scale")
    source = "wave's source column and its unit label"
    if report["table"] == "people_last7days":
        comparison = (
            "same activity, country, wave and any period/season/visit "
            f"with at least {report['min_cell']} positive reports of hours")
        source = "person's hours for this activity"
        answers = "check the survey's reference period and which questions were answered"
    elif report["table"] == "plot_labor":
        comparison = (
            "same country, wave, labour source and any season, split further by "
            f"stage and worker where that cell holds at least {report['min_cell']} "
            "positive rows; sources and seasons are never pooled; zeros never set "
            "the scale")
        source = "plot's person-days for this labour source"
        answers = ("check whether the questionnaire asked for days, workers or "
                   "their product, and its recall period; whether a large total "
                   "is real is a separate decision")
    elif report["table"] == "crop_disposition":
        comparison = (
            "same country, wave, use, unit and crop where that cell holds at "
            f"least {report['min_cell']} positive rows, else the same use and "
            "unit, else the same use; uses are never pooled, nor two questions "
            "on one use; zeros never set the scale")
        source = "use's own question and its unit label"
    elif report["table"] == "plantings":
        comparison = (
            "same country, wave and visit, each plot counted once; "
            f"at least {report['min_cell']} positive areas; zeros never set the scale")
        source = "plot's planted area on the crop roster, in hectares"
    elif report["table"] == "market_prices":
        comparison = (
            f"same wave, unit and item where at least {report['min_cell']} such "
            "rows exist, else the same unit; zeros never set the scale")
        source = "file's price and its recorded unit"
        answers = "a recorded unit that is not the one priced is the known case"
    elif report["table"] == "plot_features" and direction == "low":
        comparison = (f"same wave, at least {report['min_cell']} positive areas "
                      "in hectares, zeros excluded")
        answers = ("a small plot may be real. Check the GPS measurement, "
                   "reported area and unit before dividing by the area for yield")
    elif report["table"] in {"livestock", "plot_inputs"}:
        comparison = (
            "country, wave, unit and any period/season/visit kept separate; "
            + ("species kept separate at every rung; " if report["table"] == "livestock"
               else "crop, then input may pool within those boundaries; ")
            + f"at least {report['min_cell']} positive rows; zeros never set the scale")
    if report.get("unit_column") == "Unit_purchased":
        comparison = (
            "explicit Unit_purchased, input kind, country, wave and any "
            "period/season/visit kept separate; crops may pool within those "
            f"bounds; at least {report['min_cell']} positive finite rows")
    if report["table"] == "crop_production" and report["column"] in {"Quantity_sold", "Sale_price"}:
        comparison = (
            "explicit Unit_sold and sold condition kept separate within country/"
            "wave/season; crop then the same sold-unit/state cell; "
            f"at least {report['min_cell']} positive finite rows")
        answers = ("Sale_price means Value_sold / Quantity_sold per Unit_sold, "
                   "not per harvest u or per kg; disagreeing unit labels "
                   "remain unreliable, and no sentinel or source correction is inferred")
    if kg_total is not None:
        unit_axis = ("harvest_u, not the sale's Unit_sold"
                     if report["column"] == "Quantity_sold_kg" else "harvest_u")
        comparison = (
            f"each value is the TOTAL kilograms {kg_total.removeprefix('kg ')} "
            "on its row, not a count of "
            "any unit; comparable rows share the wave, the row's HARVEST unit "
            f"({unit_axis}) and the crop where at least "
            f"{report['min_cell']} such rows exist; zeros never set the scale")
    return (
        f"{where}: {_count_text(report)} "
        f"report a '{report['column']}' {tail} of comparable rows "
        f"with a positive value ({comparison}): "
        f"{listed}{f' (+{more} more)' if more else ''}. "
        f"NOTHING HAS BEEN CHANGED -- these rows are returned exactly as they "
        f"are stored, because clipping an implausible value would hide the "
        f"defect rather than fix it. Read this as a work queue: check the "
        f"{source} ({answers}). "
        f"Use quantity_reports() to "
        f"get the rows programmatically. Set {_QUANTITY_STRICT_ENV}=1 to make "
        f"this fatal."
    )


# Reports filed during this process, keyed by (country, table).  A module-level
# ledger and not ``df.attrs``, for the reason GH #323 documents: pandas drops
# ``attrs`` whenever its inputs disagree, so routing a finding through attrs
# would silently lose exactly the findings this exists to surface.
_QUANTITY_LEDGER: dict[tuple[str, str], list[dict[str, Any]]] = {}


def _record_quantity_report(report: dict[str, Any]) -> None:
    """File a report for :func:`quantity_reports`, then emit it."""
    key = (str(report.get("country") or "?"), str(report.get("table") or "?"))
    existing = _QUANTITY_LEDGER.setdefault(key, [])
    if report not in existing:
        existing.append(report)
    _emit_quantity_report(report)


def _emit_quantity_report(report: dict[str, Any]) -> None:
    """Raise (strict) or warn (default).  The single choke point."""
    if _quantity_strict():
        if _SITE_Q_AUDIT_SUMMARY.get():
            # Feature can wrap a per-country exception in an untyped warning.
            # Keep row detail out of its text before either route captures it.
            raise QuantityImplausibleError(
                "Site Q rejected an implausible recorded value in strict mode. "
                f"Repeat the call locally with {_QUANTITY_DETAIL_ENV}=1 for row details."
            )
        raise QuantityImplausibleError(_format_quantity_report(report))
    msg = _format_quantity_report(report)
    category = {_SURVEY_KG_PRICE_SITE: SurveyKgPriceWarning,
                _REPORTED_KG_FACTOR_PRICE_SITE: ReportedKgFactorPriceWarning,
                _SALE_ABOVE_HARVEST_SITE: SaleAboveHarvestWarning,
                _SALE_VALUE_ABOVE_HARVEST_VALUE_SITE: SaleValueAboveHarvestValueWarning,
                _PURCHASE_ABOVE_USE_SITE: PurchaseAboveUseWarning,
                _UNEVEN_PLOT_AREA_SITE: UnevenPlotAreaWarning,
                }.get(report.get("site"), QuantityImplausibleWarning)
    warnings.warn(msg, category, stacklevel=2)


def quantity_reports(country: str | None = None,
                     table: str | None = None) -> list[dict]:
    """Implausible-value reports filed during this process.

    Public read-only accessor -- the twin of ``null_read_audit`` 's
    :func:`~lsms_library.null_read_audit.null_read_reports` and of
    ``country.grain_reports`` -- for tests, for ``bench/feature_audit``, and
    for an analyst who wants the offending rows as data rather than as prose.
    Each report carries an ``offenders`` list naming every flagged row, even
    though the warning text shows none, or the first few under
    ``LSMS_QUANTITY_DETAIL=1`` (GH #2354).

    Findings are filed against the SOURCE table, not the one that triggered
    the read: a warning surfaced by ``Country.food_quantities()`` or
    ``Country.food_prices()`` -- both derived from ``food_acquired`` -- is
    filed under ``table='food_acquired'``, and
    ``quantity_reports(table='food_quantities')`` is therefore empty even
    when that call warned.  ``food_prices`` also files its own ``Price`` findings
    under ``table='food_prices'`` (GH #1493), and each of those names the
    ``units=`` basis of its call in ``units`` (``'kgvalue'`` by default).
    A report's ``direction`` is
    ``'high'``, or ``'low'`` for :func:`audit_near_zero`.
    """
    out: list[dict[str, Any]] = []
    for (c, t), reports in _QUANTITY_LEDGER.items():
        if country is not None and c != country:
            continue
        if table is not None and t != table:
            continue
        out.extend(reports)
    return out


# ---------------------------------------------------------------------------
# The one entry point the framework calls.  See the CACHE note in the module
# docstring: this and :func:`audit_quantities` are excluded from the build
# fingerprint because they provably cannot change a returned value.
# ---------------------------------------------------------------------------

def check_quantities(df: Any, *, country: str, table: str, units: str | None = None) -> Any:
    """Site Q.  Audit a built table's screened quantity columns.

    Returns *df* unchanged -- always, and by contract.  Call it for its effect,
    not its value.  Tables not named in :data:`_SCREENED_COLUMNS` cost one
    dictionary lookup.

    The framework calls this keyed on the framework's own method name, so a
    table DERIVED from a screened one (``food_quantities`` and
    ``food_prices``, both derived from ``food_acquired``) emits the source
    table's warnings and files its findings under the SOURCE table's name --
    a finding reached through ``Country.food_quantities()`` is reported under
    ``table='food_acquired'``, which is also where
    :func:`quantity_reports(table=...)` must look for it.  ``food_prices`` is
    screened in its own right as well, on ``Price`` (GH #1493), and files that
    under ``table='food_prices'``.

    *units* is the ``units=`` basis of the frame, where it has one; each report
    then carries it as ``report['units']``.
    """
    columns = _SCREENED_COLUMNS.get(str(table), ())
    if not columns:
        return df
    reports: list[dict[str, Any]] = []
    # Each guard warns AFTER its except block: warnings turned into errors would
    # otherwise chain the failure, and its message can quote a cell (GH #2354).
    failure = None
    try:
        near_zero = _NEAR_ZERO_COLUMNS.get(str(table), ())
        for column in columns:
            tails = ("high", "low") if column in near_zero else ("high",)
            reports.extend(audit_quantities(df, column, country=country,
                                            table=table, tails=tails))
    except QuantityImplausibleError:
        raise
    except Exception as exc:                                   # noqa: BLE001
        # An instrument that fails silently and reports clean is the disease
        # this module exists to cure, so say so rather than swallow it.  A
        # broken audit must never break a read, though: the read is the job.
        # Its partial findings are dropped, as they always were; the price
        # screen below still runs.
        failure = _failure_text(exc)
        reports = []
    if failure:
        warnings.warn(
            f"{country}/{table}: quantity plausibility audit could not run "
            f"({failure}). The table itself is unaffected, "
            f"but its quantities are NOT known to be plausible.",
            QuantityImplausibleWarning, stacklevel=2)
    # GH #1559: the survey's kilograms against their sale prices.  After the
    # distributional screens, so a frame's reports keep their old order, and in
    # its OWN guard, both ways: a failure here cannot silence those screens'
    # findings, and a failure there cannot skip this one (red team F6).
    failure = None
    try:
        reports.extend(audit_survey_kg_prices(df, country=country, table=table))
    except Exception as exc:                                   # noqa: BLE001
        failure = _failure_text(exc)
    if failure:
        warnings.warn(
            f"{country}/{table}: survey-kilogram price screen could not run "
            f"({failure}). The table itself is unaffected, "
            f"but its survey kilograms are NOT known to agree with its sale prices.",
            SurveyKgPriceWarning, stacklevel=2)
    # GH #1755: a reported KgFactor against the same sale prices.  Last, so the
    # older screens' reports keep their order, and in its own guard, so a
    # failure here cannot silence their findings and theirs cannot skip it.
    failure = None
    try:
        reports.extend(audit_reported_kg_factor_prices(df, country=country, table=table))
    except Exception as exc:                                   # noqa: BLE001
        failure = _failure_text(exc)
    if failure:
        warnings.warn(
            f"{country}/{table}: reported-KgFactor price screen could not run "
            f"({failure}). The table itself is unaffected, "
            f"but its reported KgFactors are NOT known to agree with its sale prices.",
            ReportedKgFactorPriceWarning, stacklevel=2)
    # GH #2293: one plot, several planted areas.  In its own guard, as above.
    failure = None
    try:
        reports.extend(audit_uneven_plot_areas(df, country=country, table=table))
    except Exception as exc:                                   # noqa: BLE001
        failure = _failure_text(exc)
    if failure:
        warnings.warn(
            f"{country}/{table}: uneven plot area screen could not run "
            f"({failure}). The table itself is unaffected, "
            f"but its plots are NOT known to carry one area each.",
            UnevenPlotAreaWarning, stacklevel=2)
    # Ruling A5: a part above its whole (sold above harvested, purchased above
    # used), on the pairs a country declares comparable.  It guards each kind
    # itself; what it raises is a refused comparable_sets.yml, a configuration
    # error that fails the read rather than "could not run".
    from .comparable_sets import screen_comparable_sets
    reports.extend(screen_comparable_sets(df, country=country, table=table))
    for report in reports:
        if units is not None:
            report["units"] = units
        _record_quantity_report(report)
    return df


def _clear_quantity_reports() -> None:
    """Drop every filed report.  For tests only -- the ledger is process-wide
    and a test that asserts on it must not inherit another test's findings."""
    _QUANTITY_LEDGER.clear()
