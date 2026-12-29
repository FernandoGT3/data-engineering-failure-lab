"""The lakehouse lab without a table, and without the packages that a table needs.

``test_lakehouse_tables.py`` has real tables, and ``test_lakehouse_live.py`` the whole matrix.
"""

import subprocess
import sys
from collections import Counter
from datetime import date

import pytest

from failure_lab.lakehouse.reference import expected_state, outcome, serial_outcomes
from failure_lab.lakehouse.scenarios import CASES, CELLS, POINTS, STRATEGIES
from failure_lab.lakehouse.tables import digest
from failure_lab.lakehouse.workload import (
    ADDITION,
    CHANGE,
    Action,
    Operation,
    at_the_same_time,
    one_after_the_other,
)

MONDAY = date(2026, 1, 5)


def placed(order_id: str, amount: int, prepaid: bool = False) -> Action:
    return Action("place", order_id, amount, MONDAY.isoformat(), prepaid)


def test_the_reference_against_a_state_that_was_worked_out_by_hand():
    operations = [
        Operation("1", (placed("a", 100), placed("b", 200), placed("c", 300, prepaid=True))),
        Operation("2", (Action("pay", "a"), Action("cancel", "b"), Action("reprice", "c", 7))),
        Operation("3", (Action("cancel", "a"), Action("remove", "b"), Action("pay", "missing"))),
        Operation("4", (Action("register", "a", 999, MONDAY.isoformat()),)),
    ]
    assert expected_state(operations) == {
        "orders": [("a", "paid", 100, MONDAY, 2), ("c", "paid", 307, MONDAY, 2)],
        "daily_revenue": [(MONDAY, 2, 407)],
    }
    assert outcome(operations).effects == {"1": ("a", "b", "c"), "2": ("a", "b", "c")} | {
        "3": ("b",),  # a was paid, so it cannot be cancelled any more
        "4": (),  # a exists
    }


def test_operations_that_meet_may_come_out_as_in_any_order_of_them():
    before = [Operation("0", (placed("a", 100),))]
    pay, cancel = Operation("p", (Action("pay", "a"),)), Operation("c", (Action("cancel", "a"),))
    found = [(o.state["orders"][0][1], o.effects) for o in serial_outcomes(before, [pay, cancel])]
    assert found == [
        ("paid", {"0": ("a",), "p": ("a",), "c": ()}),
        ("cancelled", {"0": ("a",), "p": (), "c": ("a",)}),
    ]
    # Two operations of one writer keep their order.
    reprice = Operation("r", (Action("reprice", "a", 1),))
    orders = [tuple(o.effects) for o in serial_outcomes(before, [pay, reprice, cancel], ["p", "c"])]
    assert orders == [("0", "p", "r", "c"), ("0", "p", "c", "r"), ("0", "r", "p", "c")]


def test_the_work_is_the_same_for_the_same_seed_and_interrupts_what_the_cases_need():
    operations = one_after_the_other(42, 12)
    assert operations == one_after_the_other(42, 12) != one_after_the_other(43, 12)
    assert [Operation.from_dict(o.as_dict()) for o in operations] == operations
    by_id = {operation.id: operation for operation in operations}
    assert {action.kind for action in by_id[ADDITION].actions} == {"place"}
    assert {action.kind for action in by_id[CHANGE].actions} == {"pay", "reprice"}
    # Lost or repeated, both can be seen in the revenue as well.
    truth = expected_state(operations)
    for skipped in (ADDITION, CHANGE):
        without = expected_state(o for o in operations if o.id != skipped)
        assert without["daily_revenue"] != truth["daily_revenue"]
    # An order of the one never appears in the other, so no later operation hides the damage.
    ids = [{action.order_id for action in by_id[i].actions} for i in (ADDITION, CHANGE)]
    assert not ids[0] & ids[1]


def test_every_meeting_has_a_result_that_says_whether_it_mattered():
    for case in CASES.values():
        if case.work is None:
            continue
        met = at_the_same_time(case.work, 42, 12)
        states = {digest(o.state) for o in serial_outcomes(met.before, [*met.first, met.second])}
        # Only here does the order of the two decide what is right.
        assert len(states) == (2 if case.work == "a payment and a cancellation" else 1)


def test_the_hypotheses_cover_every_cell_once():
    assert len(CELLS) == len(set(CELLS)) == 98
    for name, case in CASES.items():
        assert not case.right & case.rejected
        assert set(case.strategies) <= set(STRATEGIES)
        assert case.incident is None or (case.point in POINTS and (case.operation or case.work))
        assert name.startswith("crash-") <= (case.operation is not None)
    expected = Counter(CASES[case].expected(strategy) for case, strategy in CELLS)
    assert expected == {"right": 64, "wrong": 28, "rejected": 6}


def test_the_other_labs_do_not_load_the_lakehouse_lab():
    code = (
        "import sys; from failure_lab.cli import main; main(['list']);"
        "import failure_lab.streaming.transactions, failure_lab.explorer;"
        "sys.exit(any(m.startswith(('failure_lab.lakehouse', 'pyiceberg', 'pyarrow', 'sqlalchemy'))"
        " for m in sys.modules))"
    )
    assert subprocess.run([sys.executable, "-c", code], capture_output=True).returncode == 0


@pytest.mark.parametrize(
    ("lab", "package"), [("lakehouse", "pyiceberg"), ("streaming", "confluent_kafka")]
)
def test_an_optional_lab_that_is_not_installed_says_how_to_install_it(lab, package):
    code = (
        f"import sys; sys.modules['{package}'] = None;"
        f"from failure_lab.cli import main; sys.exit(main(['{lab}', 'status']))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 2
    assert f"uv sync --extra {lab}" in done.stderr
