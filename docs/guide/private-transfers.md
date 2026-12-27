# Transfers received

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
