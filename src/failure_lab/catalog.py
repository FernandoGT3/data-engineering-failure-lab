"""What each incident is about, in the words of the people who have to deal with it.

The full accounts, with results and learnings, are in ``docs/incidents/``. Everything that can be
derived, such as the scenarios of an incident or how they are run, comes from ``scenarios.py``.
"""

INCIDENTS = {
    "F01": {
        "name": "Duplicate batch",
        "problem": (
            "A producer resends a file after a timeout. The pipeline loads it again without"
            " an error, and every order in it is counted twice."
        ),
        "hypothesis": (
            "A pipeline that appends whatever arrives repeats rows and revenue. One that "
            "compares the full content of events is not affected."
        ),
        "mechanisms": [
            "An earlier batch arrives again, unchanged, as a new delivery",
        ],
        "recovery": [
            (
                "Prevented: an identical event adds nothing, and orders are recomputed from"
                " their history"
            ),
        ],
        "limitations": [
            "Events that reuse an id with other content are quarantined, not resolved",
        ],
        "document": "docs/incidents/F01-duplicate-batch.md",
    },
    "F02": {
        "name": "Late events",
        "problem": (
            "A batch arrives after others with newer events of the same orders. A usual "
            "upsert lets the older state win, so paid orders become unpaid."
        ),
        "hypothesis": (
            "If the last delivery wins, late events overwrite newer states. If the highest "
            "sequence wins, the order of arrival does not matter."
        ),
        "mechanisms": [
            "One batch is delivered after all the others",
        ],
        "recovery": [
            "Prevented: the source's sequence decides, not the time of arrival",
        ],
        "limitations": [
            "Needs a source that numbers the events of each order",
            "There is no limit to lateness: any past day can still change",
        ],
        "document": "docs/incidents/F02-late-events.md",
    },
    "F03": {
        "name": "Partial and missing delivery",
        "problem": (
            "A file arrives cut short, altered, or not at all. Nothing fails, and the "
            "report is simply incomplete."
        ),
        "hypothesis": (
            "A pipeline that trusts what it finds publishes incomplete results without any "
            "error, and a resend does not repair them. A manifest and a calendar make the "
            "loss visible."
        ),
        "mechanisms": [
            "The data file is truncated, altered or absent",
            "The manifest is absent or cut off",
            "An announced batch does not arrive, for a while or ever",
        ],
        "recovery": [
            (
                "A refused delivery is kept as evidence, and nothing is published until a "
                "valid copy arrives"
            ),
            "A missing batch raises an alert and does not block the others",
        ],
        "limitations": [
            (
                "The manifest and the calendar are trusted: what the producer omits from "
                "them goes unseen"
            ),
            "One refused batch holds back every consumer",
        ],
        "document": "docs/incidents/F03-partial-delivery.md",
    },
    "F04": {
        "name": "Partial write",
        "problem": (
            "The process dies between two commits. The scheduler restarts it, the job "
            "succeeds, and the alert is closed. Nobody asks whether the data recovered."
        ),
        "hypothesis": (
            "If being loaded counts as being done, the interrupted delivery is lost. If "
            "state and checkpoint are published in one transaction, a restart completes the"
            " work."
        ),
        "mechanisms": [
            "SIGKILL or an exception at one of five points between receiving and publishing",
            "The same death several times in a row",
        ],
        "recovery": [
            "Run again: every step checks its own committed result first",
        ],
        "limitations": [
            "Works because data and checkpoint are in the same database",
            "A killed process is not a power loss or a corrupted disk",
        ],
        "document": "docs/incidents/F04-partial-write.md",
    },
    "F05": {
        "name": "Schema drift",
        "problem": (
            "A producer renames a field, changes its type or its meaning. The hash is "
            "right, because it is exactly the file that was meant to be sent."
        ),
        "hypothesis": (
            "Missing columns stop a pipeline loudly. Changed types and meanings do not, and"
            " become wrong numbers. A versioned schema tells compatible changes from the "
            "rest."
        ),
        "mechanisms": [
            "An optional field is added, with and without a new contract version",
            "A required field is removed or renamed",
            "An amount changes its type, or its meaning",
        ],
        "recovery": [
            ("The delivery is refused before Bronze, and its corrected copy is processed instead"),
        ],
        "limitations": [
            "A change of meaning that nobody declares gets past every strategy",
            "Supporting a new version takes a change in the code",
        ],
        "document": "docs/incidents/F05-schema-drift.md",
    },
    "F06": {
        "name": "Wrong update key",
        "problem": (
            "A deployment changes the key of an incremental model. Its SQL is right and its"
            " unit tests pass, but the table it is merged into loses, repeats or mixes up "
            "orders."
        ),
        "hypothesis": (
            "Tests of the transformation do not notice. Tests of the table notice "
            "repetitions, and only a reconciliation with another table notices absences."
        ),
        "mechanisms": [
            "The key is too narrow: every update looks like a new order",
            "The key is too broad: orders of the same day overwrite or delete each other",
        ],
        "recovery": [
            "The rejected state is never published, and is rebuilt from the event history",
        ],
        "limitations": [
            "Correcting the key repairs nothing by itself",
            "The damage can disappear with later updates, before anybody looks",
        ],
        "document": "docs/incidents/F06-wrong-update-key.md",
    },
}

STRATEGIES = {
    "baseline": {
        "role": "Control",
        "summary": (
            "Appends what arrives and rebuilds the orders every time. Consumers read the "
            "tables while they are being written."
        ),
    },
    "arrival-order": {
        "role": "Control",
        "summary": "A usual incremental upsert: the last delivery to mention an order wins.",
    },
    "resilient": {
        "role": "Under test",
        "summary": (
            "Checks a contract, recomputes affected orders from their history, tests the "
            "result, and publishes it in one transaction."
        ),
    },
}
