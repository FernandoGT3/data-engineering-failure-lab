"""What the experiments of F17, F19 and contention have in common: an expected answer per strategy.

The hypotheses in ``history.py``, ``cleaning.py`` and ``contention.py`` were committed before any of
their code existed. What they rest on:

* The source of PyIceberg 0.12.0 was read. So most of them check whether a known mechanism has the
  consequences that it seems to have. They are not independent predictions.
* Two trials had shown what is possible at all: that rows and a property, or a rollback and a new
  snapshot, fit into one commit, and that PostgreSQL gives its timeouts a code of their own. What
  any of this leads to had not been tried.
* The predictions about quantities in ``contention.py`` are guesses.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Trial:
    description: str
    expected: dict[str, str]  # by strategy
    # What happens instead, where an experiment refuted the hypothesis. That one stays as it was.
    refuted: dict[str, str] = field(default_factory=dict)
    postgres_only: bool = False
    # False: it was written down when its outcome was known. It cannot hold or be refuted.
    predicted: bool = True

    def documented(self, strategy: str) -> str:
        return self.refuted.get(strategy) or self.expected[strategy]


def table(columns: tuple[str, ...], **rows: tuple[str, str]) -> dict[str, Trial]:
    """Trials from a description and one word per column. ``-`` means: not tried."""
    return {
        name.replace("_", "-"): Trial(
            description,
            {c: o for c, o in zip(columns, outcomes.split(), strict=True) if o != "-"},
        )
        for name, (description, outcomes) in rows.items()
    }


def cells(trials: Mapping[str, Trial]) -> list[tuple[str, str]]:
    return [(name, strategy) for name, trial in trials.items() for strategy in trial.expected]
