"""When to give up, what may be said then, and what an order in time adds to the judgement."""

from dataclasses import replace

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")

import psycopg
from pyiceberg.exceptions import CommitFailedException
from sqlalchemy.exc import OperationalError

from failure_lab.journal import read_journal
from failure_lab.lakehouse import campaign, writer
from failure_lab.lakehouse.cli import main as cli
from failure_lab.lakehouse.cli import races_as_markdown
from failure_lab.lakehouse.contention import GUESSES, TROUBLES, Limits
from failure_lab.lakehouse.contention_experiment import MUST_BE_EMPTY, RACERS, check_guesses, race
from failure_lab.lakehouse.memory import Undecided
from failure_lab.lakehouse.precedence import known_precedence, out_of_time
from failure_lab.lakehouse.reference import serial_outcomes
from failure_lab.lakehouse.scenarios import CASES, VARIANTS
from failure_lab.lakehouse.trials import cells
from failure_lab.lakehouse.workload import Action, Operation
from failure_lab.lakehouse.writer import Rejected, classify, with_timeouts
from test_lakehouse_tables import Lab, place

A, B = place("op-1", "a"), place("op-2", "b")
QUICK = Limits(attempts=3, seconds=5, first_pause=0.001)


def database_says(code: type[psycopg.Error] | None) -> OperationalError:
    return OperationalError("commit", {}, code() if code else psycopg.OperationalError("gone"))


@pytest.fixture
def lab(tmp_path, monkeypatch) -> Lab:
    monkeypatch.setitem(VARIANTS, "bounded", replace(VARIANTS["bounded"], limits=QUICK))
    patient = replace(QUICK, outages_count=False, seconds=0.4)
    monkeypatch.setitem(VARIANTS, "patient", replace(VARIANTS["patient"], limits=patient))
    return Lab(tmp_path, {"commit.retry.num-retries": "0"})


@pytest.mark.parametrize(
    ("error", "committing", "kind"),
    [
        (CommitFailedException("another version"), True, "refused"),
        (database_says(psycopg.errors.LockNotAvailable), True, "refused"),
        (database_says(psycopg.errors.IdleInTransactionSessionTimeout), True, "refused"),
        (database_says(psycopg.errors.DeadlockDetected), True, "refused"),
        (database_says(None), True, "unknown"),
        (database_says(psycopg.errors.AdminShutdown), True, "unknown"),
        (OSError("the disk is full"), True, "unknown"),
        (database_says(None), False, "unreachable"),
        (KeyError("a mistake"), False, "permanent"),
    ],
)
def test_only_what_is_certain_is_called_refused(error, committing, kind):
    assert classify(error, committing) == kind


def failing(lab: Lab, name: str, error, really: bool, times: int = 99, strategy="bounded"):
    """A writer whose commits end with this error, whether they have taken place or not."""
    found = lab.writer(strategy, name)
    commit, left = found._commit, times

    def broken(*arguments) -> None:
        nonlocal left
        if left <= 0:
            return commit(*arguments)
        left -= 1
        if really:
            commit(*arguments)
        raise error

    found._commit = broken
    return found


def test_refusals_end_in_a_rejection_that_is_true(lab):
    lab.writer("bounded").perform(A)
    late = failing(lab, "late", CommitFailedException("too late"), really=False)
    with pytest.raises(Rejected, match="gave up after 3 attempts"):
        late.perform(B)
    assert lab.ids() == ["a"]
    pauses = [x["pause"] for x in read_journal(lab.journal) if x["step"] == "failed"]
    assert len(pauses) == 3
    assert all(0 <= pause <= 0.001 * 2**n for n, pause in enumerate(pauses))


def test_an_unknown_result_that_took_place_is_found_and_not_repeated(lab):
    failing(lab, "writer", database_says(None), really=True, times=1).perform(A)
    assert lab.ids() == ["a"]
    assert read_journal(lab.journal)[-1]["how"] == "found in the snapshots"


def test_an_unknown_result_is_never_reported_as_a_rejection(lab):
    """The table does not have it. That may change, as long as nobody else has committed."""
    late = failing(lab, "late", database_says(None), really=False)
    with pytest.raises(Undecided, match="may have taken place, or may still do so"):
        late.perform(A)


def test_an_old_attempt_is_settled_when_the_table_has_moved_on(lab):
    """First unknown, and then somebody else commits. From then on it can only be refused."""
    late = failing(lab, "late", database_says(None), really=False, times=1)
    look, looks = late._load, []

    def load():
        looks.append(1)
        if len(looks) == 3:  # the first look, the one after the unknown result, and now
            lab.writer("bounded", "other").perform(A)
        return look()

    commit = late._commit

    def refused_from_now_on(*arguments):
        commit(*arguments) if len(looks) == 1 else None
        raise CommitFailedException("too late")

    late._load, late._commit = load, refused_from_now_on
    with pytest.raises(Rejected):
        late.perform(B)
    assert lab.ids() == ["a"]
    assert "settled" in [x["step"] for x in read_journal(lab.journal)]


def test_a_mistake_is_not_repeated(lab, monkeypatch):
    def broken(*_):
        raise KeyError("a mistake")

    monkeypatch.setattr(writer, "make_plan", broken)
    with pytest.raises(Rejected, match="KeyError"):
        lab.writer("bounded").perform(A)
    assert sum(x["step"] == "failed" for x in read_journal(lab.journal)) == 1


def test_an_outage_uses_up_the_attempts_of_bounded_but_only_the_time_of_patient(lab):
    for strategy, more in (("bounded", False), ("patient", True)):
        late = failing(lab, strategy, database_says(None), really=False, strategy=strategy)
        with pytest.raises(Undecided):
            late.perform(A)
        lines = [x for x in read_journal(lab.journal) if x["writer"] == strategy]
        assert (sum(x["step"] == "failed" for x in lines) > QUICK.attempts) == more


def test_timeouts_are_for_postgresql_and_for_those_with_limits():
    uri = "postgresql+psycopg://lab:secret@127.0.0.1:1/lab"
    assert with_timeouts(uri, None) == uri
    assert with_timeouts("sqlite:///x.db", QUICK) == "sqlite:///x.db"
    limited = with_timeouts(uri, QUICK)
    assert "lab:secret@" in limited
    for name in ("lock_timeout", "statement_timeout", "idle_in_transaction_session_timeout"):
        assert name in limited


# --- the order in time ----------------------------------------------------------------------------


def line(step: str, operation: str, second: int) -> dict:
    return {"step": step, "operation": operation, "at": f"2026-01-05T00:00:{second:02}+00:00"}


def test_what_was_over_before_something_began_comes_first():
    lines = [
        *(line("begins", "x", 1), line("done", "x", 3)),
        *(line("begins", "y", 2), line("done", "y", 5)),
        *(line("begins", "z", 4), line("done", "z", 6)),
        *(line("begins", "x", 8), line("done", "x", 9)),  # sent again: it was over long ago
    ]
    assert known_precedence(lines) == {("x", "z")}
    assert out_of_time(lines, ["y", "x", "z"]) == []
    assert out_of_time(lines, ["z", "y", "x"]) == [("x", "z")]


def test_an_order_against_the_clock_explains_nothing():
    """The same table, from an order in which the price was changed before the payment, or not."""
    before = [place("op-1", "a")]
    pay = Operation("pay", (Action("pay", "a"),))
    remove = Operation("cancel", (Action("cancel", "a"),))
    both = serial_outcomes(before, [pay, remove])
    one = serial_outcomes(before, [pay, remove], precedence=[("pay", "cancel")])
    assert len(both) == 2
    assert one == [both[0]]
    assert both[0].effects != both[1].effects


def test_the_check_of_races_finds_a_table_in_the_wrong_order(tmp_path):
    result = race("bounded", "sqlite", writers=2, operations=2, root=tmp_path)
    assert not any(result[key] for key in MUST_BE_EMPTY)
    lines = read_journal(next(tmp_path.rglob("journal.jsonl")))
    own = [f"op-0-{n}" for n in range(2)]
    assert out_of_time(lines, own) == []
    assert out_of_time(lines, own[::-1]) == [tuple(own)]


# --- the campaign ---------------------------------------------------------------------------------


# As in the documentation. Whoever adds a trial or finds a hypothesis refuted has to say so there.
PLANNED = {"F17": 58, "F18": 114, "F19": 56, "contention": 15, "maintenance": 18, "memory": 36}
REFUTED = [
    ("catalog-away", "bounded"),
    ("hung-writer", "any-snapshot"),
    ("hung-writer", "carried"),
    ("hung-writer", "ledger"),
    ("hung-writer", "lineage"),
    ("month-to-day", "pyiceberg"),
    ("name-reused", "by-name"),
    ("name-reused-and-refused", "by-name"),
    ("partition-by-month", "pyiceberg"),
    ("refined-and-repeated", "conditional"),
    ("remove-partition-source", "pyiceberg"),
]


def test_the_hypotheses_cover_what_is_run():
    for trials, _, _ in campaign.FAMILIES.values():
        for trial in trials.values():
            assert set(trial.refuted) <= set(trial.expected)
            assert all(trial.refuted[s] != trial.expected[s] for s in trial.refuted)
    refuted = [
        (case, s) for t, _, _ in campaign.FAMILIES.values() for case in t for s in t[case].refuted
    ]
    assert sorted(refuted) == REFUTED
    planned = {
        incident: sum(len(cells(campaign.FAMILIES[name][0])) for name in names)
        for incident, names in campaign.INCIDENTS.items()
    }
    assert planned == PLANNED
    assert {name for names in campaign.INCIDENTS.values() for name in names} == set(
        campaign.FAMILIES
    )
    assert all(case.expected("bounded") == "right" for case in CASES.values())
    assert "troubles" not in campaign.families_for("sqlite")
    assert TROUBLES["catalog-away"].documented("bounded") == "unknown"


def test_guesses_are_judged_by_all_races_together():
    fields = ("written_for_each_kept", "data_files_abandoned", "rejected", "seconds")
    numbers = {
        ("conditional", 2): (1.5, 5, 0, 1.0),
        ("conditional", 8): (4.0, 90, 0, 9.0),
        ("bounded", 2): (1.4, 4, 0, 1.2),
        ("bounded", 8): (2.0, 40, 3, 4.0),
        ("operation-id", 2): (1.0, 0, 0, 1.0),
        ("operation-id", 8): (1.0, 2, 5, 4.0),
    }
    results = [
        dict(zip(fields, values, strict=True))
        | {"strategy": s, "writers": w}
        | dict.fromkeys(MUST_BE_EMPTY, 0)
        for (s, w), values in numbers.items()
    ]
    found = check_guesses(results)
    assert found.keys() == GUESSES.keys()
    assert all(guess["held"] for guess in found.values())
    assert check_guesses(results[:1])["bounded-gives-up"]["held"] is None
    results[0]["lost"] = ["op"]
    results[3]["rejected"] = 0
    found = check_guesses(results)
    assert not found["nothing-lost"]["held"]
    assert not found["bounded-gives-up"]["held"]


def test_the_table_of_races_shows_every_strategy(tmp_path):
    results = [race(s, "sqlite", 2, 1, tmp_path) for s in RACERS]
    text = races_as_markdown(results, check_guesses(results))
    assert all(f"| 2 | {s} | 2 of 2 |" in text for s in RACERS)
    assert "not tried" in text


@pytest.mark.parametrize(
    ("what", "case", "held"),
    [
        ("asked", "inside-an-operation", 3),
        ("followed", "taken-back", 3),
        ("forgotten", "expired", 5),
    ],
)
def test_a_few_trials_end_as_documented(what, case, held, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr("failure_lab.lakehouse.catalogs.STATE_DIR", tmp_path)
    arguments = ["trial", what, "--case", case, "--catalog", "sqlite", "--orders", "8"]
    assert cli([*arguments, "--reports-dir", str(tmp_path / "reports")]) == 0
    assert f"{held} of {held} hypotheses held" in capsys.readouterr().out
    runs = list(tmp_path.rglob("result.json"))
    assert cli(["snapshots", str(runs[0].parent)]) == 0
    assert "Readers saw it" in capsys.readouterr().out


@pytest.mark.parametrize(
    "arguments",
    [
        ["trial", "contention", "--catalog", "sqlite"],
        ["trial", "F17", "--case", "old-reader"],
        ["trial", "F17", "--orders", "4"],
        ["trial", "F12"],
    ],
)
def test_invalid_usage(arguments, monkeypatch):
    # A name that becomes valid one day must not run its trials here. It happened with F18.
    monkeypatch.setattr("failure_lab.lakehouse.cli.run_trials", lambda *a, **k: pytest.fail("ran"))
    with pytest.raises(SystemExit) as error:
        cli(arguments)
    assert error.value.code == 2
