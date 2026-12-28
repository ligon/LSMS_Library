"""Annual gifts from individuals in household sections 12 and 13 (#2276)."""
import pandas as pd


GATE_ZERO = "Ethiopia::private_transfers::gate-zero"
KINDS = {101: "cash", 102: "food", 103: "nonfood"}
TOTALS = {101: "Cash", 102: "Food", 103: "NonFood"}
PARTS = ["AmountRural", "AmountUrban", "AmountAbroad"]
_QUESTIONS = {
    "2011-12": "sect12_hh_w1.hh_s12q01",
    "2013-14": "sect12_hh_w2.hh_s12q01",
    "2015-16": "sect12_hh_w3.hh_s12q01",
    "2018-19": "sect13_hh_w4_v2.s13q01",
    "2021-22": "sect13_hh_w5.s13q01",
}


class TransferError(Exception):
    """Propagate a broken questionnaire past the missing-wave fallback."""


def _questions(df):
    """Keep each released question, including a blank gate and blank amounts."""
    fields = ["item", "gate", "total", *PARTS]
    if not set(fields) <= set(df) or set(df.index.names) != {"t", "i"}:
        raise TransferError("Ethiopia/private_transfers: incomplete household section")
    rows = df.loc[df["item"].isin(KINDS), fields].reorder_levels(["t", "i"]).copy()
    waves = rows.index.get_level_values("t").unique()
    if len(waves) != 1 or waves[0] not in _QUESTIONS:
        raise TransferError("Ethiopia/private_transfers: expected one household wave")
    ids = rows.index.get_level_values("i")
    if ids.isna().any() or (ids.astype(str).str.strip() == "").any():
        raise TransferError("Ethiopia/private_transfers: missing household identifier")
    if not rows["gate"].dropna().isin([1, 2]).all():
        raise TransferError("Ethiopia/private_transfers: unexpected receipt code")
    rows["asked"] = rows["item"].map(KINDS)
    rows["transfer_obs"] = rows["item"].astype("Int64").astype("string")
    rows = rows.set_index(["asked", "transfer_obs"], append=True)
    if not rows.index.is_unique or len(rows) != len(KINDS) * df.index.nunique():
        raise TransferError("Ethiopia/private_transfers: expected one of each question per household")
    return rows


def _gate_zero(rows):
    """A reported zero part is compatible with No. Never replace a total."""
    no = rows["gate"].eq(2).fillna(False)
    nonzero_part = rows[PARTS].fillna(0).ne(0).any(axis=1)
    return no & rows["total"].isna() & ~nonzero_part


def private_transfers(df):
    """Keep totals and splits separate. No applies to its own item only."""
    rows = _questions(df)
    wave = rows.index.get_level_values("t")[0]
    yes = rows["gate"].eq(1).fillna(False)
    no = rows["gate"].eq(2).fillna(False)
    total = rows["total"].astype("Float64")
    parts = rows[PARTS].astype("Float64")
    any_part = parts.notna().any(axis=1)
    recorded = total.notna() | any_part
    derive = _gate_zero(rows)

    result = pd.DataFrame(index=rows.index)
    result["Question"] = _QUESTIONS[wave]
    result["Scope"] = "Gifts and transfers from individuals"
    result["AmountPeriod"] = "12 months"
    result["Received"] = rows["gate"].map({1: True, 2: False}).astype("boolean")
    result["Response"] = pd.Series("blank", index=rows.index, dtype="string")
    result.loc[recorded, "Response"] = "reported"
    result.loc[yes & total.isna(), "Response"] = "gate-yes-blank"
    result.loc[(yes & total.eq(0)) | (no & recorded & ~derive), "Response"] = "contradicts-gate"
    result.loc[derive, "Response"] = "gate-no"
    result["Derivation"] = pd.Series(pd.NA, index=rows.index, dtype="string")
    result.loc[derive, "Derivation"] = GATE_ZERO
    for code, field in TOTALS.items():
        result[field] = total.mask(derive, 0).where(rows["item"].eq(code))
    result[PARTS] = parts

    # Compare only a full set of three answers to a reported total, in birr.
    # Preserve partial information, including a lone positive component.
    split = pd.Series(pd.NA, index=rows.index, dtype="string")
    split.loc[(yes | recorded) & ~any_part] = "absent"
    split.loc[any_part] = "partial"
    complete = parts.notna().all(axis=1)
    split.loc[complete & total.isna()] = "no-total"
    compare = complete & total.notna()
    split.loc[compare] = "agrees"
    split.loc[compare & parts.sum(axis=1, min_count=3).ne(total)] = "differs"
    result["SplitStatus"] = split
    return result


def inputs_gate_zero(wave):
    """Replay the recorded code, gate, total and parts on each derived row."""
    from lsms_library import Country
    from lsms_library.local_tools import format_id, get_dataframe

    w = Country("Ethiopia", preload_panel_ids=False)[wave]
    block = w.resources["private_transfers"]
    hh = block["idxvars"]["i"]
    names = block["myvars"]
    raw = get_dataframe(w.file_path / "Data" / block["file"], columns=[hh, *names.values()],
                        convert_categoricals=False, missing_codes=False)
    raw = raw.assign(t=wave, i=raw[hh].map(format_id)).set_index(["t", "i"])
    rows = _questions(raw.rename(columns={v: k for k, v in names.items()}))
    return rows.loc[_gate_zero(rows), list(names)].rename(columns=names)
