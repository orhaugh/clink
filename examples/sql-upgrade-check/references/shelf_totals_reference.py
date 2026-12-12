#!/usr/bin/env python3
"""The shelf-totals job's reference: what one stock movement means to the job.

Written from the job's specification (README.md, "The jobs"): every movement
counts for its warehouse and SKU in the four-second window its `moved_ms`
falls in, the watermark trails by half a second, and a window stays open for
a second and a half after the watermark passes its end.

    shelf_totals_reference.py <request.json> <result.json>
"""

from clink_reference import upgrade


def event(record):
    v = upgrade.json_value(record)
    return upgrade.Event(ts_ms=v["moved_ms"], key=(v["warehouse"], v["sku"]),
                         values={"net_quantity": v["quantity"], "net_value": v["value"]})


JOB = upgrade.Windows(
    size_ms=4_000, lag_ms=500, allowed_lateness_ms=1_500, key=("warehouse", "sku"),
    aggregates=(upgrade.Count("movements"), upgrade.Sum("net_quantity"),
                upgrade.Sum("net_value", scale=4)),
    event=event, start="opens_ms", end="closes_ms", time_column="moved_ms",
    name="shelf-totals-reference")

if __name__ == "__main__":
    upgrade.main(JOB)
