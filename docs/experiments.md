# Designing and running experiments

## Method

1. **State the hypothesis first.** `scenarios.py` says, for each strategy, whether the final state will be
   right and whether the pipeline will finish. It is written before the first run. If the result differs, the
   result stands, and the hypothesis is reported as refuted.
2. **Change one thing.** Strategies are compared on the same data, the same fault and the same moment.
3. **Take the truth from elsewhere.** The oracle reads the source events before the fault, and shares no code
   with the models.
4. **Look between the attempts.** The final state hides what consumers saw on the way.
5. **Keep a healthy case.** A strategy that refuses everything would survive every fault.
6. **Say what the pipeline could have known.** A verdict of the oracle is not a capability of the pipeline.
   Detection lists only signals that would exist without a laboratory.

## Reproduce a run

The configuration in `config.json` defines a run completely. The same options give the same
`experiment_id`, input files, states and verdicts, on any machine. Durations and `run_id` differ.

```bash
uv run failure-lab compare partial-write --seed 7 --orders 200 --batches 8
uv run failure-lab evaluate --seed 7
```

A hypothesis holds for the documented configuration. With another seed it can be refuted, and
[F06](incidents/F06-wrong-update-key.md#learnings) has an example. That is a result, not an error of the lab.

## Explore freely

Every run keeps its database, which any DuckDB client can open once the run is over. Consumers of the
resilient strategy read the schema `published`; the controls have one of their own, `baseline` or
`arrival_order`.

```bash
uv run python -c "import duckdb; duckdb.connect('artifacts/runs/<run_id>/lab.duckdb', read_only=True).sql('from published.daily_revenue').show()"
```

## Add an incident

1. Write the fault: in `faults.py` if it affects what is delivered, in `interruption.py` if it affects the
   process, in `regression.py` if it affects the configuration of a model.
2. Describe the scenario in `scenarios.py`, with its stages and the hypothesis per strategy.
3. If it has options, add them to `ExperimentConfig` and to the command line.
4. Add its variants to `cases` in `evaluation.py`, and its description to `catalog.py`.
5. Test the fault itself, the outcome per strategy, and what happens in the healthy case.
6. Write `docs/incidents/Fxx-name.md` with the same parts as the others, including what did not work.

If the resilient strategy needs a new control to survive, that control must not use anything that only the lab
knows.
