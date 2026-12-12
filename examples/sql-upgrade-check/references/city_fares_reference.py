#!/usr/bin/env python3
"""The city-fares job's reference: what one ride means to the job.

Written from the job's specification (README.md, "The jobs"), not from its
SQL: a completed or refunded ride counts for its city in the ten-second
window its `ended_at` falls in, a refund's fare counts against the city, and
the watermark trails by two seconds. clink_reference.upgrade works out the
windows from the retained log; nothing here reads what the job produced.

    city_fares_reference.py <request.json> <result.json>
"""

from decimal import Decimal

from clink_reference import upgrade

BILLABLE = ("completed", "refunded")


def event(record):
    v = upgrade.json_value(record)
    if v["status"] not in BILLABLE:
        return upgrade.Event(ts_ms=v["ended_at"])          # read, then filtered out
    fare = v["fare"]
    if fare is not None:
        # Exactly: Python's own unary minus rounds a Decimal at 28 digits.
        fare = upgrade.negate(Decimal(fare)) if v["status"] == "refunded" else Decimal(fare)
    return upgrade.Event(ts_ms=v["ended_at"], key=(v["city"],),
                         values={"takings": fare, "seats": v["seats"]})


JOB = upgrade.Windows(
    size_ms=10_000, lag_ms=2_000, key=("city",),
    aggregates=(upgrade.Count("rides"), upgrade.Sum("takings", scale=2), upgrade.Sum("seats")),
    event=event, time_column="ended_at", name="city-fares-reference")

if __name__ == "__main__":
    upgrade.main(JOB)
