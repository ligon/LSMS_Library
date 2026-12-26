"""Independent expectations for the previously released s16b tests (GH #2214).

Reuse only the list of reviewed positions and target codes. Recalculate
each amount here without invoking the production interpreter or its rules.
"""
import hashlib


def invented_s16b(monkeypatch, country, wave):
    """An invented file has no reviewed records. Keep all real driver calls."""
    from lsms_library._s16b_decisions import REVIEWED
    if (country, wave) in REVIEWED:
        monkeypatch.setitem(REVIEWED, (country, wave), (hashlib.sha256(b'').hexdigest(), {}))


def reviewed_answers(raw, country, wave, *, labels=False):
    from lsms_library._s16b_decisions import REVIEWED
    if (country, wave) not in REVIEWED:
        return raw
    out = raw.copy()
    _, instructions = REVIEWED[country, wave]
    for (operation, _, _, code, label), records in instructions.items():
        rows = raw.index[[number - 1 for number in records]]
        if operation == "payment-hundredfold":
            out.loc[rows, "s16bq09c"] = raw.loc[rows, "s16bq09c"] / 100
        elif operation == "purchase-prices-no-other-household":
            continue
        else:
            question = "s16bq03" if operation.startswith("use-") else "s16bq09"
            if operation.endswith("in-50kg-sacks"):
                out.loc[rows, question + "a"] = raw.loc[rows, question + "a"] * 50
            elif operation == "use-from-plot-sacks":
                # All ten sums from s16a agree with the purchased sack count.
                # A separate source check compares each plot to that count.
                out.loc[rows, "s16bq03a"] = raw.loc[rows, "s16bq09a"] * 50
            out.loc[rows, question + "b"] = label if labels else code
    return out
