"""What the Explorer says about the lakehouse lab, and which trials there are. Needs no package.

The trials themselves are in ``campaign.py``, which needs PyIceberg.
"""

from failure_lab.lakehouse.cleaning import CLEANED, CLEANERS, FORGOTTEN, MAINTAINED
from failure_lab.lakehouse.contention import TROUBLES
from failure_lab.lakehouse.continuity import CONTINUED
from failure_lab.lakehouse.evolution import CHANGED, LATER, PARTITIONED, READ, READERS, WRITTEN
from failure_lab.lakehouse.history import ASKED, FOLLOWED, FOLLOWERS, PAST, RESENT
from failure_lab.lakehouse.scenarios import STRATEGIES, VARIANTS
from failure_lab.lakehouse.trials import Trial

GUIDE = "docs/lakehouse.md"

TRIALS: dict[str, dict[str, Trial]] = {
    "resent": RESENT,
    "asked": ASKED,
    "followed": FOLLOWED,
    "cleaned": CLEANED,
    "forgotten": FORGOTTEN,
    "troubles": TROUBLES,
    "maintained": MAINTAINED,
    "continued": CONTINUED,
    "changed": CHANGED,
    "read": READ,
    "written": WRITTEN,
    "partitioned": PARTITIONED,
    "later": LATER,
}
# Families that answer one question together. The names are those of the command line.
GROUPS = {
    "F17": ("resent", "asked", "followed"),
    "F18": ("changed", "read", "written", "partitioned", "later"),
    "F19": ("cleaned", "forgotten"),
    "contention": ("troubles",),
    "maintenance": ("maintained",),
    "memory": ("continued",),
}

_TRUTH = {
    "right": "The table, or the answer, is what the reference says",
    "wrong": "It reported success or gave an answer, and that is not the truth",
}
_UNDECIDED = {"undecided": "It said that it cannot know, and changed nothing"}
_REJECTED = {"rejected": "It said that it cannot do this, and the table is right without it"}
_FAILED = {"failed": "It ended with an error, and changed nothing"}
FAMILIES = {
    "matrix": {
        "name": "Commits that are interrupted, and commits that meet",
        "words": _TRUTH | _REJECTED,
    },
    "bounded": {
        "name": "The same cases, with a writer that gives up",
        "words": _TRUTH | _REJECTED,
    },
    "resent": {
        "name": "The table went back, and everything is sent again",
        "words": _TRUTH | _UNDECIDED | _FAILED,
    },
    "asked": {"name": "What did readers see at a moment?", "words": _TRUTH | _UNDECIDED},
    "followed": {
        "name": "Somebody has used what was then taken back",
        "words": _TRUTH | _UNDECIDED,
    },
    "cleaned": {
        "name": "Which files may be deleted?",
        "words": _TRUTH | {"deferred": "It found that it could do harm, and deleted nothing"},
    },
    "forgotten": {
        "name": "Snapshots are expired, and everything is sent again",
        "words": _TRUTH | _UNDECIDED,
    },
    "troubles": {
        "name": "The catalog does not answer, or somebody holds it",
        "words": _TRUTH
        | _REJECTED
        | {
            "unknown": "It does not know whether its commit took place, and says so",
            "stuck": "It did not end by itself",
        },
    },
    "maintained": {
        "name": "What the maintenance says about itself, and it is true",
        "words": {
            "finished": "Everything that was wanted has been done",
            "nothing": "There was nothing to do, and nothing has changed",
            "planned": "Only asked. Nothing has changed, and nothing is promised",
            "untouched": "It cannot be shown that it is safe, and nothing has changed",
            "expired": "The metadata has changed, and deleting files was put off",
            "unknown": "Nobody can say whether the catalog has accepted a change",
        },
    },
    "continued": {
        "name": "Others change a table that remembers its operations",
        "words": _TRUTH | _UNDECIDED,
    },
    "changed": {
        "name": "What PyIceberg lets the owner change",
        "words": {
            "accepted": "The specification allows it, and the table can be read and written",
            "refused": "PyIceberg says no, and nothing has changed",
            "beyond": "Done, although format 2 of the specification does not allow it",
            "broken": "Done, and then the table cannot be read, or not be written",
        },
    },
    "read": {
        "name": "Files from before and after a change, and one question",
        "words": _TRUTH | _FAILED,
    },
    "written": {
        "name": "An application that was built for the first schema goes on",
        "words": _TRUTH | _REJECTED | _FAILED,
    },
    "partitioned": {
        "name": "The partitions change while it writes",
        "words": _TRUTH | _REJECTED | _FAILED,
    },
    "later": {
        "name": "Going back, expiring and cleaning after such changes",
        "words": _TRUTH | _FAILED,
    },
}

_WRITERS = {name: strategy.description for name, strategy in (STRATEGIES | VARIANTS).items()}
_OTHERS = {
    "asked": PAST,
    "followed": FOLLOWERS,
    "cleaned": CLEANERS,
    "maintained": CLEANERS,
    "changed": {"pyiceberg": "PyIceberg 0.12, asked by the owner of the table"},
    "read": READERS,
}


def who(family: str, strategy: str) -> str:
    """Some names stand for a writer in one family, and for a reader in another one."""
    return _OTHERS.get(family, _WRITERS)[strategy]


# A few descriptions begin with "The same". They stand below the other case in their table. Shown
# alone, they need it as well.
SAME_AS = {
    ("matrix", "crash-committed-change"): "crash-committed",
    ("matrix", "stale-append"): "independent-appends",
    ("matrix", "same-orders-late"): "same-orders",
    ("asked", "expired-and-cleaned"): "expired",
    ("followed", "taken-back-and-expired"): "taken-back",
    ("cleaned", "late-writer"): "young-writer",
    ("cleaned", "late-writer-repeats"): "late-writer",
    ("forgotten", "expired-by-others"): "expired",
    ("troubles", "reply-lost-for-long"): "reply-lost",
    ("maintained", "twice"): "alone",
    ("continued", "ignored-and-expired"): "ignored",
    ("changed", "add-required-with-default"): "add-required",
    ("written", "name-reused-optional"): "name-reused",
    ("written", "name-reused-under-way"): "name-reused",
    ("written", "name-reused-and-refused"): "name-reused-under-way",
    ("written", "meaning-changed-under-way"): "meaning-changed",
    ("written", "meaning-changed-with-a-fence"): "meaning-changed-under-way",
    ("partitioned", "changed-under-way"): "changed-before",
    ("later", "cleaned"): "expired",
}
SAME_AS |= {("bounded", case): other for (f, case), other in SAME_AS.items() if f == "matrix"}

INCIDENTS = {
    "F15": {
        "name": "Interrupted commits",
        "question": "A writer dies while it commits. Has the operation taken place?",
        "mechanism": "A commit writes files first, and publishes them by changing one pointer in "
        "the catalog. Whoever starts again has to find out on which side of that moment it ended.",
        "learning": "Write the name of the operation into the snapshot that it creates, and ask "
        "the table. Notes next to the table are right before or after a crash, and never both.",
        "document": "docs/incidents/F15-interrupted-commit.md",
        "command": "compare interrupted-commit",
    },
    "F16": {
        "name": "Concurrent writers",
        "question": "Two writers change one table. Is the result what one after the other would "
        "have given?",
        "mechanism": "The catalog only accepts a commit for the version that it knows. A refused "
        "commit can be repeated without a new look at the data, and then decides on old facts.",
        "learning": "Look, plan and commit against one version. After a refusal, plan again.",
        "document": "docs/incidents/F16-concurrent-writers.md",
        "command": "compare concurrent-writers",
    },
    "F17": {
        "name": "Rollback and time travel",
        "question": "A table goes back to an earlier state. Who knows what has to be done again?",
        "mechanism": "A rollback moves a pointer. It says nothing about why, and producers and "
        "consumers of the table do not hear about it.",
        "learning": "Write down what is to happen with each operation, in the commit that takes "
        "it back.",
        "document": "docs/incidents/F17-rollback-time-travel.md",
        "command": "trial F17",
    },
    "F18": {
        "name": "Schema and partition evolution",
        "question": "Columns and partitions change while old applications go on. Do values still "
        "mean what they say?",
        "mechanism": "A column is a number, and its name is only valid today. A change of the "
        "schema creates no snapshot, so writers that are at work do not notice it.",
        "learning": "Go by the numbers of the columns, require the schema in the commit, and give "
        "the meaning of the values a version of its own.",
        "document": "docs/incidents/F18-schema-partition-evolution.md",
        "command": "trial F18",
    },
    "F19": {
        "name": "Orphan files and expiration",
        "question": "Which files does nobody need any more?",
        "mechanism": "The files of a commit that is under way look like those of a dead writer. "
        "And with a snapshot goes what it says about its operation.",
        "learning": "List the files, make every commit that has begun impossible, look again, and "
        "then delete. Before snapshots go, note what they said.",
        "document": "docs/incidents/F19-orphan-files-expiration.md",
        "command": "trial F19",
    },
    "contention": {
        "name": "Contention, and an end to it",
        "question": "What does a writer say that has tried for too long?",
        "mechanism": "An answer that is lost is not a refusal. The commit may have taken place.",
        "learning": "Limit attempts and time, wait longer each time, and report an unknown "
        "outcome as unknown.",
        "document": "docs/lakehouse.md",
        "command": "trial contention",
    },
    "maintenance": {
        "name": "What the maintenance says",
        "question": "Does a dry run change anything, and is the summary of a run true?",
        "mechanism": "Expiring snapshots and building a fence change the table before the first "
        "file is deleted.",
        "learning": "Plan with a table that cannot be written to. A plan is no permission: decide "
        "again when it is carried out.",
        "document": "docs/lakehouse.md",
        "command": "trial maintenance",
    },
    "memory": {
        "name": "The continuity of memory",
        "question": "A table remembers which operations it has seen. Who can make it forget?",
        "mechanism": "A mark in the snapshots is lost with a snapshot that does not repeat it, "
        "and an entry in the properties with whoever removes properties.",
        "learning": "Say in the table which memory it has. Compare it with the snapshots, and do "
        "nothing if they contradict each other.",
        "document": "docs/lakehouse.md",
        "command": "trial memory",
    },
}
