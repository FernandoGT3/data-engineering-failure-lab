"""Alerts about events that contradict each other and therefore wait in quarantine.

The quarantine itself is a dbt model, and is not changed by anything here. This only tells people
that it is not empty. It reads what the pipeline has stored about the events it received, and knows
neither the source nor the ground truth. So it can say that two versions of an event disagree, and
never which of them is right: that is for a person to decide.
"""

from pathlib import Path

from failure_lab.database import connect

MAX_LISTED = 50

# By the reason that the quarantine records.
KINDS = {
    "event_id_reused_with_different_content": "identity",
    "order_sequence_claimed_by_several_events": "version",
}

_OPEN = """
    select
        quarantined.event_id,
        quarantined.reason,
        count(*) as versions,
        list_sort(list(distinct quarantined.order_id)) as orders,
        list_sort(list(distinct quarantined.sequence)) as sequences,
        (
            select list_sort(list(distinct delivery_seq))
            from bronze.order_events
            where event_id = quarantined.event_id
        ) as deliveries
    from resilient.quarantined_events as quarantined
    group by quarantined.event_id, quarantined.reason
    order by quarantined.event_id
"""


def open_conflicts(database: Path) -> dict:
    """The conflicts that nobody has resolved, whichever delivery brought them.

    Events, versions and orders are counted separately, because they answer different questions: how
    many facts are disputed, how many claims there are about them, and whose state is affected.
    """
    with connect(database) as connection:
        exists = connection.execute(
            "select count(*) from information_schema.tables "
            "where table_schema = 'resilient' and table_name = 'quarantined_events'"
        ).fetchone()[0]
        rows = connection.execute(_OPEN).fetchall() if exists else []
    found = [
        {
            "event_id": event_id,
            "kind": KINDS[reason],
            "versions": versions,
            "orders": orders,
            "sequences": sequences,
            "deliveries": deliveries,
        }
        for event_id, reason, versions, orders, sequences, deliveries in rows
    ]
    return {
        "events": len(found),
        "versions": sum(f["versions"] for f in found),
        "orders": len({order for f in found for order in f["orders"]}),
        "kinds": {
            kind: count
            for kind in KINDS.values()
            if (count := sum(f["kind"] == kind for f in found))
        },
        "deliveries": sorted({seq for f in found for seq in f["deliveries"]}),
        "listed": found[:MAX_LISTED],
    }


def describe_conflicts(conflicts: dict) -> str:
    """One line for people, from the counts alone."""
    kinds = " and ".join(conflicts["kinds"])
    return (
        f"{conflicts['events']} events in {kinds} conflict: "
        f"{conflicts['versions']} versions, {conflicts['orders']} orders affected"
    )
