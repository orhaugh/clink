#!/usr/bin/env python3
"""The parcel-labels job's reference: the label one scan becomes.

Written from the job's specification (README.md, "The jobs"): a scan of a
parcel sent express or standard, with a weight above zero, becomes one label;
any other scan becomes none. Python's json and decimal do the work, not
clink's evaluator or its sink's conversions.

    parcel_labels_reference.py <request.json> <result.json>
"""

from decimal import Decimal

from clink_reference import upgrade


def rows(record):
    v = upgrade.json_value(record)
    weight = v["weight_g"]
    if v["service"] not in ("express", "standard") or weight is None or weight <= 0:
        return []
    declared = None if v["declared"] is None else Decimal(v["declared"])
    pence = None
    if declared is not None:
        pence = declared * 100
        if pence != pence.to_integral_value():
            raise upgrade.ContractError("scan %s declares %s, which is not whole pence"
                                        % (v["scan_id"], declared))
        pence = int(pence)
    return [{
        "scan_id": v["scan_id"],
        "depot": v["depot"].upper(),
        "band": "heavy" if weight >= 20_000 else "standard" if weight >= 2_000 else "light",
        "weight_kg": float(weight) / 1000.0,
        "declared": declared,
        "declared_pence": pence,
        # declared >= 100 OR fragile, as SQL reads it: unknown is not true.
        "insured": bool((declared is not None and declared >= 100) or v["fragile"] is True),
        "note": v["note"],
        "scanned_at": v["scanned_at"],
    }]


JOB = upgrade.Records(rows=rows, name="parcel-labels-reference")

if __name__ == "__main__":
    upgrade.main(JOB)
