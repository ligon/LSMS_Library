# Niger CS07 community price units (GH #2335)

Search used git and ripgrep at `5d46293a5`. GitNexus was unavailable.

## §1 Task

Apply the 27 December ruling to the 40 reviewed readings in Niger
`community_prices`. Change only the unit from `Kg` to `Gramme`, mark the
inference and return the original answers through `derivation_inputs`.

## §2 Existing machinery

| Symbol | Source | Coverage |
|---|---|---|
| `CS07_TRIPLES`, `_CS07_FILES`, `_community_price_slots` | `Niger/_/niger.py:3293–3421` | `test_gh1087_niger_second_entries.py` checks each grid against the files |
| `derive_cs07_first_entry`, `inputs_cs07_second_entries` | `Niger/_/niger.py:3424–3502` | Same tests, including the entries withheld |
| `_finish_community_prices` | `Niger/_/niger.py:3508` | `test_community_prices_variety.py`, `test_gh823_niger_s05_community_prices.py` |
| `_used_99_digest` | `Niger/_/niger.py:2094` | `test_gh2395_niger_input_payments.py` guards the reviewed set against substitutions |
| `call_inputs`, `Country.derivation_inputs` | `derivations.py:780`, `country.py:4725` | `test_derivations.py` and #1087 |

## §3 Definitions

See [STANDING.md](STANDING.md) §3, `CLAUDE.md` on derived values,
`lsms_library/data_info.yml:3962` and Niger's `_/CONTENTS.org` on CS07
weight, variety and visit (#840), first entries (#1087) and 999 (#2161).
The 2011–12 form gives each slot its own unit. In 2014–15 three observations
share a unit field. An observation is identified by wave, cluster, variety
code, visit and slot even when its served unit changes.

## §4 Invariants

See STANDING §4. Retain every price, numeric quantity, missing value, variety,
visit, observation number and disagreement flag. Never change another slot
on the strength of a shared unit. Preserve all #2161 decisions and 2018–19
section 5. Only 20 first-entry slots per ECVMA wave qualify. A difference in
their keys or answers requires review, even when the count is unchanged.

## §5 Reuse decision

Reuse the first-entry grid, existing unit labels, native input reader and
registered derivation carriers. Extend the reviewed-set check to price
slots, keeping individual keys out of source control. The fertilizer unit
rule in `s16b_corrections.py:114` applies to another instrument and changes
no price index. A new CS07 derivation is needed for the inferred unit.
Use the ordinary Site Q ladder for diagnosis only.

## §6 Scope

The three ambiguous 2014–15 quotes, sacks, other units and another visit
are outside this ruling. The two affected group counts will be checked
against the source before changing their pins.
