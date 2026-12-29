"""Which operations were over before others began, as far as the journal can say.

An order of the operations that explains a table is not enough to call it right. If the first one
had already been reported as done when the second one began, then nobody would accept an order that
has them the other way round. What overlaps may be in any order.

All processes of an experiment use the clock of one machine. Between machines, this would only hold
as far as their clocks agree.
"""

from datetime import datetime


def intervals(lines: list[dict]) -> dict[str, tuple[datetime, datetime]]:
    """From when a process first took an operation up until one first reported it as done.

    The real interval cannot be longer than this, so nothing is called earlier that was not.
    """
    began: dict[str, datetime] = {}
    ended: dict[str, datetime] = {}
    for line in lines:
        if line["step"] in ("begins", "done"):
            into = began if line["step"] == "begins" else ended
            into.setdefault(line["operation"], datetime.fromisoformat(line["at"]))
    return {i: (began[i], ended[i]) for i in ended if i in began}


def known_precedence(lines: list[dict]) -> set[tuple[str, str]]:
    found = intervals(lines)
    return {
        (a, b) for a, (_, end) in found.items() for b, (begin, _) in found.items() if end < begin
    }


def out_of_time(lines: list[dict], order: list[str]) -> list[tuple[str, str]]:
    """Pairs of which the table has the second one first, though the first one had been over."""
    place = {operation: n for n, operation in enumerate(order)}
    return sorted(
        (a, b)
        for a, b in known_precedence(lines)
        if a in place and b in place and place[a] > place[b]
    )
