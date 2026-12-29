# Transfers received

Use `private_transfers` to see who received transfers and the amounts
reported for each period. Most questions cover the last 12 months.
Uganda asks about cash and goods together. Burkina Faso, Mali and
Niger list individual cash transfers. Ethiopia separates three kinds
of gifts. Malawi asks households about gifts and, from 2010–11,
receipts from children living elsewhere. These cash receipts can be
monthly. Nigeria asks individual recipients and, in the last round,
households as well. Tanzania changes from household questions to a
list of senders. Check `asked`, `transfer_obs` and `AmountPeriod`
before comparing the surveys.

## Uganda

Uganda asks whether anyone in the household received **remittances and
assistance** in the past 12 months, first from local sources and then
from abroad. Each question covers both cash and goods. The sender could
be an organisation. The questions do not identify the sender or separate
food from other goods. The table excludes separately identified public
programmes and payments sent.

```python
import lsms_library as ll

uganda = ll.Country('Uganda')
receipts = uganda.private_transfers()
foreign = receipts.loc[receipts.Origin == 'abroad']
counts = foreign.groupby(['t', 'Response']).size()
check = receipts.loc[receipts.Repeated | (receipts.Response == 'contradicts-gate')]
```

`asked` is `any` because one question covers both components.
`transfer_obs` is `local` or `abroad`. In 2010–11 two source records
occur twice. Both copies have `Repeated=True` and each second copy has
the suffix `-2`. The table keeps only the origins that have a source line.
For a missing origin there is no row to sum or interpret as zero.

The household level `i` follows the [panel links](panel-data.md).
Use `v` within a round. Its definition changes across rounds, including
the shift from enumeration areas to parishes. Grouping across rounds by
`v` can confuse different places.

`Question` names the original file and question. `Received` holds the
answer to that question. `Cash` and `InKind` give the amount of money and
the estimated value of goods in Ugandan shillings over `AmountPeriod`.
Inspect `Response` before adding them. A single reported component leaves
the other unknown when it is blank. Pandas sums skip blanks by default.

| Response | How to read the amounts |
|---|---|
| `reported` | Keep every reported amount, including zeros and any blank beside it. |
| `gate-no` | An explicit No with no amount gives two derived zeros. |
| `contradicts-gate` | A No has a recorded amount, even zero, or a Yes has two recorded zeros. Both cells stay as recorded. |
| `gate-yes-blank` | A Yes has two blank amount fields. |
| `not-released` | A Yes in 2018–19 has no amount fields in the released file. |
| `blank` | The question was left unanswered. |

Only `gate-no` carries a derivation key. In 2018–19 it still gives two
zeros because the file includes the receipt question. To inspect the
original fields for those zeros, use [derived values](derivations.md).

```python
key = 'Uganda::private_transfers::gate-zero'
answers = uganda.derivation_inputs(key, wave='2018-19')
assert set(answers.columns) == {'IncomeSource', 's11q04'}
```

This table does not change the income or consumption tables. A transfer
of goods over 12 months says nothing about consumption in a particular
week. `ll.Feature('private_transfers')(['Uganda'])` includes a country
level for use with the [Feature interface](feature.md).

## EHCVM cash transfers in Burkina Faso, Mali and Niger

The 2018–19 and 2021–22 surveys ask whether anyone in the household
received money from a nonmember. Burkina Faso includes its panel and
cross-section. The files have one household answer per round.
`Question` identifies the file and household flag, including the sample
folder when applicable. Use the [panel links](panel-data.md) for
households and join `sample` within each round by `t`, `i` and `v`.

**Count households once, even if they received several transfers.**
`Received` repeats the household answer on each numbered line. The
`transfer_obs` key is `transfer-N`, with N from the survey. A household
with no listed transfer has one `household` row. Empty slots in the list
contribute no transfer. The question covers money alone (`asked='cash'`).
`InKind` is empty, including after No. `Feature` can omit this column when
all countries in the selection leave it empty.

```python
import lsms_library as ll

countries = ['Burkina_Faso', 'Mali', 'Niger']
receipts = ll.Feature('private_transfers')(countries).reset_index()
households = receipts.drop_duplicates(['country', 't', 'i'])
answers = households.groupby(['country', 't', 'Received'], dropna=False).size()
listed = receipts.loc[receipts.transfer_obs != 'household']
amounts = listed.groupby(['country', 't', 'AmountPeriod'], dropna=False).Cash.count()
```

| Country and round | Households | Confirmed No | Unanswered | Yes without a list | Numbered transfers | Missing cash on a numbered transfer |
|---|---:|---:|---:|---:|---:|---:|
| Burkina Faso 2018–19 | 7,010 | 4,646 | 0 | 0 | 3,619 | 0 |
| Burkina Faso 2021–22 panel | 3,227 | 2,198 | 0 | 0 | 1,739 | 5 |
| Burkina Faso 2021–22 cross-section | 7,176 | 4,982 | 1 | 0 | 3,715 | 0 |
| Mali 2018–19 | 6,602 | 3,937 | 0 | 556 | 3,135 | 1 |
| Mali 2021–22 | 6,143 | 4,073 | 0 | 0 | 3,072 | 0 |
| Niger 2018–19 | 6,024 | 3,591 | 2 | 1 | 3,701 | 0 |
| Niger 2021–22 | 6,622 | 3,948 | 1 | 0 | 3,960 | 0 |

### Amounts and payment periods

`Cash` is in West African CFA francs (XOF). The forms ask for the usual
amount per payment for a regular transfer and the total over the last
12 months for an irregular one. `FrequencyCode` values 1 to 5 correspond
to `Month`, `Quarter`, `Half Year`, `Year` and `Irregular` in `Frequency`.
`AmountPeriod` keeps the four regular periods and uses `12 months` for
irregular transfers. A yearly payment and an irregular transfer therefore
remain distinguishable. The table leaves the amounts at their original
periods and supplies no annual estimate. The forms give no count of
payments to establish that a monthly transfer continued all year.

`Response='reported'` means the amount was recorded. **Ten amounts in
Burkina Faso 2021–22 are exactly 9,999**, five in each sample. The same
section uses this code for unknown sender age. The question about money
gives no such instruction. These amounts retain their original values and
frequencies, and their meaning is uncertain. Eight are irregular, one
quarterly and one yearly.

`Response='gate-yes-blank'` covers both the 557 Yes households without
a list and the six numbered lines without a cash amount. Separate these
with `transfer_obs`. A blank amount stays missing even when the frequency
is known, as on one Mali line. A recorded zero on a numbered line
after Yes would be flagged `contradicts-gate`.

### Sender codes

`SenderRelationCode` describes the sender's relationship to the
beneficiary. The six codes in order are spouse, child, parent, sibling,
other relative and unrelated. `OriginCode` is the sender's residence
category. `Origin` is `domestic` for codes 1–3 or the survey country's
own code and `abroad` for the other recorded countries or regions.
The country list changes between rounds. Burkina Faso's own code stays
5, Mali's changes from 8 to 15 and Niger's from 9 to 13. A missing
residence leaves both fields blank.

### Checking the 27,375 derived zeros

An explicit No to all applicable receipt questions gives
`Response='gate-no'`, zero cash over `12 months` and a `Derivation` key.
The aggregate flag must also be zero. The flag uses 1 for Yes and 0
for No. Individual questions use 1 and 2. In 2021–22 questions 01 and
03 establish whether the household has contacts abroad. A No skips
the corresponding question 02 or 04. Questions 05–08 still apply.

`derivation_inputs` returns **every household** at `(t, i)`, with the
raw flag, its component answers and `Selected`. In 2018–19 the flag is
`s13aq04` and the components are `s13aq01`–`s13aq03`. Two Niger
households left all four fields blank. In 2021–22 one Niger and one
Burkina Faso cross-section household have a computed zero in `s13q09`
with all eight components blank. All four have `Response='blank'` and
missing `Received` and `Cash`. The following check isolates the two
computed flags without answers. Run it after defining `countries` above.

```python
components = [f's13q{n:02}' for n in range(1, 9)]
for name in countries:
    key = f'{name}::private_transfers::gate-zero'
    raw = ll.Country(name).derivation_inputs(key, wave='2021-22')
    derived = raw.loc[raw.Selected]
    unanswered = raw.loc[raw.s13q09.eq(0) & raw[components].isna().all(axis=1)]
    assert not unanswered.Selected.any()
```

## Ethiopia

All five surveys from 2011–12 to 2021–22 ask about receipts from
individuals over the past 12 months. When comparing receipt rates,
remember that the 2021–22 form asks about “regular income” in its
first question. Each household with the section has one row per
question. Use the column matching the question.

| `asked` | `transfer_obs` | Total |
|---|---|---|
| `cash` | `101` | `Cash` |
| `food` | `102` | `Food` |
| `nonfood` | `103` | `NonFood` |

The three origin amounts are parts of that same total. **Do not add
them to it.** For example, the following counts complete food splits
that disagree with the household's own food total.

```python
import lsms_library as ll

gifts = ll.Country("Ethiopia").private_transfers()
food = gifts.xs("food", level="asked")
disagreements = food["SplitStatus"].eq("differs").sum()
```

`AmountRural` and `AmountUrban` cover receipts within Ethiopia.
`AmountAbroad` covers other countries. All three are values in birr
before conversion. `SplitStatus` compares the three reported amounts
to the stated total in birr. Across the three types, 96 complete sums
differ, including six positive sums alongside a Yes and a reported
total of zero. Both answers survive. Of 57 Yes answers without a full
split, 56 have no parts (`absent`) and one has some (`partial`).

The section covers 25,914 interviews and 77,742 questions. A blank
answer stays blank in all 231 cases. The 216 interviews without a
section supply no rows. Each of 70,720 No answers gives a derived zero
for its own total. In one 2013–14 food answer a single part is already
zero. It stays zero, the other two stay blank and `SplitStatus` is
`partial`. Retrieve the original answers with
`derivation_inputs("Ethiopia::private_transfers::gate-zero")`.

## Malawi

In 2004–05, each household answered one question (`asked="any"`)
about gifts from friends or relatives living elsewhere. `Cash`,
`Food` and `NonFood` cover the last 12 months. `InKind` adds the
two goods amounts. In 32 cases it includes only one recorded part.
A sum of incomplete parts has `PartialAmount=True`. With no parts
it stays blank unless the household explicitly answered No.

From 2010–11, Section P asks separately about gifts of cash, food
and other goods (`transfer_obs` 101, 102 and 103). `Cash`, `Food`
or `NonFood` sums the reported amounts from rural areas, urban areas
and abroad. **Count the sum or its parts only once.** Of 39,119 Yes
answers, 244 have partial sums and four have no amount. The form
skips the separate total question for gifts. Seven totals appear
anyway, including one that disagrees with the parts (`SplitStatus`
of `differs`). `Recipient` identifies the main beneficiary where a
roster link is available in 2019–20 and 2024–25.

Section O asks about nonresident children aged at least 15. Keep
these receipts apart from the Section P gifts, which ask respondents
to exclude child remittances. In 3,201 interviews the household reports
cash in both sections. The answers alone cannot rule out overlap.

Each listed child has separate cash and goods questions. Child numbers
are local to an interview. `LineFromOrder` marks rows numbered by file
order. A household without eligible children has one `children` row
with `Routing="skipped-after-no"`. Its `Received` and amounts stay
blank. A plain No to a receipt question gives zero for that question
only. Five amounts in 2010–11 accompany blank or unrecognized receipt
answers. Their `Response` is `reported`, `Received` stays blank and
`Routing` identifies the reason.

For each child, `InKind` is the reported 12-month goods value. `Cash`
uses the 12-month amount when present and otherwise the monthly amount.
`BothPeriods` flags 701 pairs, including 28 with positive monthly cash
and zero over 12 months. Of the 1,013 Yes answers with neither amount,
991 occur in 2024–25. An amount received outside banks may cover only
part of a transfer. It cannot supply a missing total. `NonbankConflict`
marks 1,829 positive entries after No to using that channel and 85
after No to receiving cash. The latter have no currency or cash total.

The following retrieves both reported periods before conversion.

```python
import lsms_library as ll

mw = ll.Country("Malawi")
cash = mw.derivation_inputs("Malawi::private_transfers::child-cash",
                            wave="2024-25")
amounts = cash[["hh_o13", "hh_o14"]]
```

Use the same method with `Malawi::private_transfers::gift-parts`
or `Malawi::private_transfers::gate-zero` for the gift amounts and
the gates that supply zeros. `Selected` marks rows using each rule.

## Nigeria

The 2011Q1, 2013Q1 and 2016Q1 harvest visits ask about gifts from
abroad. The 2019Q1 harvest and 2023Q3 planting visits also ask about
transfers within Nigeria. Each question covers the past twelve months.
`asked` distinguishes cash from goods (`in_kind`). The roster member in
`Recipient` received the gift. `transfer_obs` includes that member and
the origin. Several people can answer for one household.

The 2023Q3 household section has two more questions about gifts within
the same city, town or village. Look for `transfer_obs='same-town'` and
a blank `Recipient`. These questions exclude gifts already reported in
the member section. Of the 610 households reporting same-town receipts,
432 also report a receipt in the member section. Counting each household
once gives 2,209 with any receipt.

`Received` gives the direct answer. In the early visits,
`OverallReceived` gives the preceding question about either kind of
gift. A broad No normally skips both follow-ups. Only a clear No supplies
zero on the component in question. In 275 member interviews a Yes
followed by two No answers gives two `contradicts-gate` rows. Both amounts
stay missing. One cash Yes with two written zeros retains both zeros.
Inspect `Routing` for skips and blanks. Use
`derivation_inputs("Nigeria::private_transfers::gate-zero")` for the
original answers behind every inferred zero.

**Never add the foreign and local statements of a gift.** `Cash` and
`InKind` hold the naira amounts. The first questionnaire asks for a
foreign amount in Q4 and Q9 even though the release labels both fields
as naira. `ForeignAmount`, the original unit code in
`AmountCurrencyCode` and the identified `ForeignCurrency` remain outside
currency conversion. An unlabelled amount stays unlabelled.

`ChannelCodes` and `Channels` describe delivery. A transfer may travel
through a relative or an association without identifying the sender.
In 2019Q1, 22 cash and 11 in-kind gifts from abroad have several routes.
Each gift retains one amount.

## Tanzania

Five rounds have a transfer section. The 2008–09 survey has none.
The questions refer to the last 12 months.

In 2010–11 the domestic question asks for one value covering money
and goods. Use `Combined`, including its 3,916 reported zeros. Two
blanks remain missing. There is no Yes or No question for that
amount, so `Received` is blank even when a value was reported. For
foreign transfers the form asks separately about cash and goods.
The eight ambiguous location codes on foreign cash rows have
`OriginAmbiguous=True`. The question establishes that the money
came from abroad.

Later rounds ask about receipts jointly and list senders. Use
`transfer_obs` to keep the senders apart. `InstitutionalSender`
identifies 15 NGO or religious institution entries. The sender code
and location code use the vocabulary of the original question.
The two 2014–15 samples and the 2020–21 urban booster are included.

The 28,764 rows include five `contradicts-gate` answers. Two report
cash after No and three report two zeros after Yes. The amounts
stand as reported. Three 2012–13 rows have Yes without an amount.
Two have sender numbers. One of the three households reports a receipt on another
sender row, so only two lack amounts altogether. A plain No
with no sender details gives zero only for the components covered
by that question. The inputs to all 19,315 such answers are available
through `derivation_inputs("Tanzania::private_transfers::gate-zero")`.

## Currency conversion

Use `numeraire="FX"` or `numeraire="PPP-2017"` on the public table
to convert amounts reported in local currency. In Ethiopia and Malawi,
totals and origin amounts convert together. `SplitStatus` continues to describe
the original amounts. Nigeria’s separate `ForeignAmount` stays in the
reported currency. `derivation_inputs` retains the original codes
and amounts.
