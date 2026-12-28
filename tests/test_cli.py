import pytest

from failure_lab import pipeline
from failure_lab.cli import main
from failure_lab.transform import TransformError


def test_list_shows_scenarios_and_strategies(capsys):
    assert main(["list"]) == 0
    output = capsys.readouterr().out
    assert "healthy" in output
    assert "F01" in output
    assert "baseline, resilient" in output


@pytest.mark.parametrize(
    ("arguments", "exit_code"),
    [
        (["run", "healthy"], 0),
        (["run", "duplicate-batch", "--strategy", "resilient"], 0),
        (["run", "duplicate-batch", "--strategy", "baseline"], 3),
        (["compare", "duplicate-batch"], 0),
    ],
)
def test_exit_code_reflects_the_state_of_the_data(tmp_path, arguments, exit_code):
    options = ["--source", "fixture", "--artifacts-dir", str(tmp_path)]
    assert main([*arguments, *options]) == exit_code


def test_execution_failure_has_its_own_exit_code(tmp_path, monkeypatch):
    def failing_dbt(*_):
        raise TransformError("simulated")

    monkeypatch.setattr(pipeline, "run_dbt", failing_dbt)
    options = ["--source", "fixture", "--artifacts-dir", str(tmp_path)]
    assert main(["run", "healthy", *options]) == 1
    assert main(["compare", "healthy", *options]) == 1


@pytest.mark.parametrize(
    "arguments",
    [
        ["run", "unknown"],
        ["run", "healthy", "--replay-batch", "1"],
        ["run", "duplicate-batch", "--replay-batch", "99"],
        ["run", "healthy", "--source", "fixture", "--seed", "1"],
        ["run", "healthy", "--orders", "1"],
    ],
)
def test_invalid_usage_exits_with_2(tmp_path, arguments):
    with pytest.raises(SystemExit) as error:
        main([*arguments, "--artifacts-dir", str(tmp_path)])
    assert error.value.code == 2
    assert list(tmp_path.iterdir()) == []
