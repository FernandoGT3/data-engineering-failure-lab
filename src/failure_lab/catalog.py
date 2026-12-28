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
            "An undeclared change of meaning got past every check implemented here",
            "The conflict is only reported once a corrected copy contradicts it",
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

_CASES = {
    "damage": {
        "partial": "Batch {damage_batch} arrives cut short",
        "missing-file": "Batch {damage_batch} arrives without its data",
        "altered": "Batch {damage_batch} arrives with a wrong amount",
        "missing-manifest": "Batch {damage_batch} arrives without its manifest",
        "invalid-manifest": "Batch {damage_batch} arrives with a damaged manifest",
    },
    "arrival": {
        "after-deadline": "Batch {missing_batch} arrives after its deadline",
        "never": "Batch {missing_batch} never arrives",
    },
    "fail_point": {
        "before-bronze-commit": "Dies while loading delivery {fail_delivery}",
        "after-bronze": "Dies after loading delivery {fail_delivery}",
        "after-silver": "Dies halfway through transforming delivery {fail_delivery}",
        "before-publish": "Dies before publishing delivery {fail_delivery}",
        "after-publish": "Dies after publishing delivery {fail_delivery}",
    },
    "drift": {
        "optional-field": "An optional field is added, and declared",
        "undeclared-field": "A field is added without a word",
        "removed-field": "The amount is removed",
        "renamed-field": "The amount is renamed",
        "changed-type": "The amount changes its type",
        "unsupported-version": "The amount changes its meaning, and says so",
        "changed-meaning": "The amount changes its meaning without a word",
    },
    "update_key": {
        "last-event": "Orders are merged by their last event",
        "order-date-merge": "Orders are merged by day",
        "order-date-replace": "Orders are replaced by day",
    },
    "replay_batch": "Batch {replay_batch} is sent twice",
    "late_batch": "Batch {late_batch} arrives last",
}


def describe_case(scenario: str | None, options: dict) -> str:
    """One variant of an incident in words. The exact configuration is always shown as well."""
    for option, texts in _CASES.items():
        if option in options:
            text = texts if isinstance(texts, str) else texts.get(options[option], "")
            try:
                text = text.format_map(options)
            except KeyError:  # an unfinished run may not have settled every option
                break
            if not text:
                break
            if options.get("fail_times", 1) > 1:
                text += f", {options['fail_times']} times in a row"
            return text
    if scenario == "healthy":
        return "Nothing goes wrong"
    return (scenario or "unknown").replace("-", " ").capitalize()
