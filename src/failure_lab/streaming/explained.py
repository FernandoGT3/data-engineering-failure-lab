"""What the Explorer says about the streaming incidents. Facts about runs come from their evidence.

Like the reader of that evidence, this needs neither Kafka nor PostgreSQL.
"""

GUIDE = "docs/streaming.md"

INCIDENTS = {
    "F07": {
        "name": "Consumer crash and offset commit",
        "question": "A consumer dies between its sink and its offset. What is lost, or written "
        "twice?",
        "mechanism": "The commit of the sink and the commit of the offset are independent. "
        "Whichever comes first, a crash between them leaves one without the other.",
        "learning": "Keep the position in the transaction that writes the effects. Kafka's offset "
        "is then only a hint.",
        "document": "docs/incidents/F07-offset-commit.md",
    },
    "F08": {
        "name": "CDC replay and duplicate processing",
        "question": "The same change arrives again, at the same offset or at a new one. Who "
        "recognizes it?",
        "mechanism": "Offsets can be moved back. After a crash, Debezium also sends changes again "
        "that it had already sent, and Kafka gives them new offsets.",
        "learning": "An offset identifies a delivery, not a change. The identity of a change comes "
        "from the source, and ends where that source ends.",
        "document": "docs/incidents/F08-cdc-replay.md",
    },
    "F09": {
        "name": "Cross-partition transactional consistency",
        "question": "What may a reader see while the changes of one transaction are spread over "
        "partitions?",
        "mechanism": "Kafka keeps the order within a partition only. Written as they arrive, the "
        "changes of a transaction become visible one part at a time.",
        "learning": "Whole transactions are not enough. Only whole transactions in commit order "
        "give states that the source once had, and a missing record then stops everything.",
        "document": "docs/incidents/F09-source-transactions.md",
    },
    "F10": {
        "name": "Deletes and tombstones",
        "question": "Can a deleted row come back, or a living one disappear?",
        "mechanism": "Debezium sends a delete, and then a tombstone, which exists for the "
        "compaction of the topic and does not say which change it belongs to.",
        "learning": "Delete because of the delete, never because of the tombstone. Remember "
        "deleted rows for as long as their changes can come again.",
        "document": "docs/incidents/F10-deletes.md",
    },
    "F11": {
        "name": "Snapshot and streaming consistency",
        "question": "Where do a snapshot and the changes around it overlap, or leave a gap?",
        "mechanism": "If Kafka Connect dies before it saved a position, it takes another snapshot. "
        "Rows deleted in the meantime are in neither the snapshot nor the stream.",
        "learning": "A snapshot replaces the state. It is not a set of changes, and its position "
        "cannot be compared with that of a change, only with that of a commit.",
        "document": "docs/incidents/F11-snapshot.md",
    },
}
