"""Hypotheses about ``bounded``: ``conditional`` with an end, pauses, and "I do not know".

``conditional`` stays as it is, as the control. ``bounded`` does the same, and

* gives up after ``Limits.attempts`` attempts or ``Limits.seconds``, whichever comes first,
* waits before each new attempt, longer each time, and for a random part of that,
* tells three kinds of errors apart: refused (the commit did not take place, plan again), permanent
  (it did not, and never will), and unknown,
* never takes unknown for refused. It asks the table for its operation. If that is not there, an old
  attempt may still be under way. That one can only replace the version that it knew. A new attempt
  on the same version excludes it, and on any later version it has failed already,
* gives its connections timeouts, so it does not wait for a lock for ever, and does not hold one.
"""

from dataclasses import dataclass

from failure_lab.lakehouse.trials import Trial, table


@dataclass(frozen=True)
class Limits:
    attempts: int = 8
    seconds: float = 10.0  # for one operation, with all of its attempts
    first_pause: float = 0.02  # doubles each time. The real one is random, between 0 and this
    longest_pause: float = 1.0
    lock_timeout_ms: int = 500  # for a commit of somebody else
    statement_timeout_ms: int = 3000
    idle_timeout_ms: int = 1000  # after which PostgreSQL ends a transaction of ours that hangs
    connect_timeout: int = 2
    # Whether an attempt that did not reach the catalog counts as well. See PATIENT.
    outages_count: bool = True


# A result is right, rejected (said that it did not take place, and it did not), unknown (did not
# say more than it knew), stuck (did not end by itself) or wrong.
TROUBLES: dict[str, Trial] = table(
    ("conditional", "bounded"),
    reply_lost=("The catalog commits, and the answer is lost", "unknown right"),
    reply_lost_for_long=("The same, and there is no catalog until the end", "unknown unknown"),
    catalog_away=("There is no catalog for two seconds, before a commit", "unknown right"),
    # The other writer uses the same strategy, and so the same timeouts.
    hung_neighbour=("Another writer hangs in the transaction of its commit", "stuck right"),
    foreign_lock=("Somebody without timeouts holds the row of the table", "stuck rejected"),
)
# The interrupted commits of F15 and the meetings of F16 once more, with ``bounded``. All right.
#
# Races of 2, 4 and 8 writers, each with 10 orders to add, three times each. The guesses:
GUESSES = {
    "nothing-lost": "No operation that was reported as done is missing or there twice, and none "
    "that was rejected is there. With every strategy and every number of writers",
    "conditional-grows": "conditional writes more data files for each one that stays, the more "
    "writers there are: at least twice as many with 8 as with 2",
    "bounded-writes-less": "With 8 writers, bounded leaves at most half as many data files behind "
    "as conditional",
    "bounded-gives-up": "With 8 writers, bounded rejects at least one operation in three races. "
    "With 2, none",
    "bounded-is-slower": "With 2 writers, bounded needs longer than conditional, because of its "
    "pauses. With 8, it does not",
    "library-writes-least": "operation-id leaves the fewest data files behind, because PyIceberg "
    "uses them again, and rejects more operations than bounded",
}

# --- found out since then -------------------------------------------------------------------------
#
# Eight attempts were meant for conflicts, and are over in little more than a second. An outage of
# two seconds outlives them. ``bounded`` says correctly that it does not know, but it is too early.
TROUBLES["catalog-away"].refuted["bounded"] = "unknown"
# So there is a third strategy, stated after that result and before its own first run: ``patient``
# only counts refusals. What does not reach the catalog is only limited by the time.
PATIENT = {
    "reply-lost": "right",
    "reply-lost-for-long": "unknown",
    "catalog-away": "right",
    "hung-neighbour": "right",
    "foreign-lock": "rejected",
}
for _name, _outcome in PATIENT.items():
    TROUBLES[_name].expected["patient"] = _outcome
