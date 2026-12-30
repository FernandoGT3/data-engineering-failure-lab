// The seven views. They draw what the report says and derive nothing that could contradict it.
"use strict";

// ---------------------------------------------------------------- Overview

const OUTCOMES = [
  ["right", "=", "good", "Correct at every moment that was observed"],
  ["behind", "−", "warn", "Always correct, but old for a while"],
  ["repaired", "≈", "serious", "Showed wrong data, and ended up correct"],
  ["wrong", "≠", "bad", "Ended up wrong or incomplete"],
  ["unknown", "?", "none", "No result, so nothing is claimed"],
];

function outcome(run) {
  if (!isJudged(run)) return "unknown";
  if (run.integrity === "violated") return "wrong";
  if (run.consumers_exposed) return "repaired";
  return run.views.some((v) => v.behind) ? "behind" : "right";
}

// Why a strategy has no result beside a case. An empty place could be taken for any of these.
const ABSENCES = {
  "n/a": "This strategy is not part of the comparison",
  "not run": "There is no run of it in this table",
  unclear: "Too little is known about this case to tell",
};

function absence(run, strategy) {
  const meant = REPORT.scenarios[run.scenario];
  if (!run.comparison_id || !meant) return "unclear"; // other runs of it could not be recognized
  return meant.includes(strategy) ? "not run" : "n/a";
}

// What is counted. The questions are independent: a confirmed hypothesis may have predicted wrong data.
const FIGURES = [
  ["Was it executed?", [
    ["Runs", (t) => t.runs, {}],
    ["Pipeline finished", (t) => t.status.succeeded, { status: "succeeded" }],
    ["Pipeline stopped with an error", (t) => t.status.failed, { status: "failed" }],
    ["No result, so not evaluated", (t) => t.integrity.not_evaluated, { integrity: "not_evaluated" }],
  ]],
  ["Did it end as predicted?", [
    ["Hypothesis confirmed", (t) => t.held, { hypothesis: "held" }],
    ["Hypothesis refuted", (t) => t.refuted, { hypothesis: "refuted" }],
  ]],
  ["Was the data right?", [
    ["Final state correct", (t) => t.integrity.conformant, { integrity: "conformant" }],
    ["Final state wrong or incomplete", (t) => t.integrity.violated, { integrity: "violated" }],
    ["Consumers saw wrong data at some moment", (t) => t.exposed, { exposed: "yes" }],
  ]],
  ["Did anybody notice?", [
    ["Wrong at some moment, and no alert", (t) => t.silent, { alert: "none" }],
    ["Wrong, and an alert only afterwards", (t) => t.alerted_late, { alert: "late" }],
  ]],
];
const GROUPS = { matrix: "Main matrix", additional: "Additional cases", all: "All runs" };

function overview() {
  if (!Object.keys(LABS).some(labHas)) return emptyReport("Overview");
  const opening = [
    h("h1", null, "Did the job succeed, and is the data right?"),
    h("p", { class: "lead" }, "This laboratory breaks a small data pipeline on purpose, lets it recover, and compares every table with a ground truth that the pipeline never sees. A job can finish without an error and still leave wrong numbers behind. These pages show when that happened, who noticed, and what was left."),
  ];
  if (!RUNS.length) return [...opening, laboratories(), starts(), originSection()];

  const find = (id) => REPORT.groups.find((g) => g.id === id);
  const main = find("matrix") ?? find("all");
  const extra = find("additional");
  const names = Object.keys(REPORT.strategies);
  const mark = Object.fromEntries(OUTCOMES.map(([name, symbol, tone, text]) => [name, { symbol, tone, text }]));

  const lost = RUNS.filter((r) => !names.includes(r.strategy));
  const units = (runs) =>
    h("div", { class: "units" }, runs.map((run) => {
      const { symbol, tone, text } = mark[outcome(run)];
      const label = `${caseLabel(run)}, ${run.strategy}: ${text}`;
      return h("a", { class: `glyph ${tone}`, href: address("timeline", { run: run.run_id }), title: label, "aria-label": label }, symbol);
    }));
  // One row for each case, so that a result is only ever beside results of the same case.
  const outcomeCell = (runs, strategy) => {
    const mine = runs.filter((r) => r.strategy === strategy);
    const why = mine.length ? null : absence(runs[0], strategy);
    if (why) absences.add(why);
    return h("td", { "data-strategy": strategy, "data-absent": why },
      why ? h("span", { class: "quiet", title: ABSENCES[why] }, why) : units(mine));
  };
  const rowsOf = (among) => [...groupBy(among.filter((r) => !lost.includes(r)), (r) => r.incident)].flatMap(([id, ofIncident]) => [
    h("tr", { class: "question" }, h("th", { scope: "rowgroup", colspan: names.length + 1 }, id ? link("incidents", { id }, `${id} ${incidentName(id)}`) : "No fault injected")),
    ...[...groupBy(ofIncident, (r) => r.comparison_id ?? r.run_id).values()].map((runs) => h("tr", { "data-case": runs[0].case },
      rowHead(runs[0].comparison_id ? h("a", { href: address("compare", { c: runs[0].comparison_id }), title: runs[0].case }, caseLabel(runs[0])) : caseName(runs[0])),
      names.map((s) => outcomeCell(runs, s)))),
  ]);
  const absences = new Set(); // those that the tables below show
  const outcomes = (group, runs) =>
    [h("h3", null, `${GROUPS[group.id]}, ${plural(group.totals.runs, group.id === "matrix" && group.totals.evaluations === 1 ? "experiment" : "run")}`),
     table(`Outcomes: ${GROUPS[group.id]}`, ["Case", ...names.map((n) => ({ name: strategyKey(n), label: n }))], rowsOf(runs), { class: "outcomes", stacked: true })];

  const tables = [
    outcomes(main, RUNS.filter((r) => !extra || r.evaluation)),
    extra ? outcomes(extra, RUNS.filter((r) => !r.evaluation)) : null,
  ];
  const one = main.id === "matrix" && main.totals.evaluations === 1;
  return [
    ...opening,
    main.totals.judged || extra?.totals.judged ? h("p", { class: "lead", id: "silent" },
      h("b", null, `${main.totals.silent} of ${main.totals.judged}`), one ? " experiments of the main matrix" : " runs with a result",
      " showed consumers wrong data, or ended up with it, while the pipeline reported success and raised no alert.",
      main.totals.alerted_late ? ` In ${main.totals.alerted_late} more, an alert came only after the correction.` : null)
      : h("p", { class: "lead", id: "silent" }, "No batch run has a result yet, so nothing is claimed about its data."),
    laboratories(main, extra),
    starts(),
    section("Outcome of every run",
      h("ul", { class: "legend" },
        OUTCOMES.map(([, symbol, tone, text]) => h("li", null, h("span", { class: `glyph ${tone}`, "aria-hidden": "true" }, symbol), text)),
        Object.entries(ABSENCES).filter(([name]) => absences.has(name)).map(([name, text]) => h("li", null, h("b", null, name), text))),
      tables,
      lost.length ? note("warn", `Not in this table: ${plural(lost.length, "run")} whose configuration is unreadable. `, link("runs", { status: "unreadable" }, "Show unreadable runs")) : null,
      h("dl", { class: "strategies" }, names.map((n) => h("div", null, h("dt", null, strategyKey(n)), h("dd", null, `${REPORT.strategies[n].role}. ${REPORT.strategies[n].summary}`))))),
    section("In figures",
      h("p", null, "Each question is counted on its own. A confirmed hypothesis is not the same as correct data: some experiments predict that a strategy will fail.",
        extra ? " The matrix runs every variant once, with the same data. Additional cases were run for a reason of their own, and are not added to it." : null),
      figureTable([main, extra, ...REPORT.groups.filter((g) => ![main, extra].includes(g))].filter(Boolean))),
    originSection(),
    section("Latest runs", runTable(newest(RUNS).slice(0, 5)), h("p", null, link("runs", {}, "All runs"))),
  ];
}

// Each laboratory has populations of its own. Their results are never added up.
function laboratories(main, extra) {
  const streams = window.FAILURE_LAB_STREAMING?.runs ?? [];
  const lake = window.FAILURE_LAB_LAKEHOUSE;
  const tally = (held) => ({ held: held.filter((v) => v === true).length, refuted: held.filter((v) => v === false).length });
  const line = (id, kind, name, runs, right, wrong, other, { held, refuted }) =>
    h("tr", { "data-lab": id }, rowHead(name, h("small", null, kind)), number(runs), number(count(right)), number(count(wrong)), cell(other || "–"), number(count(held)), number(count(refuted)));
  const batch = (id, g, kind, name) => {
    if (!g) return null;
    const { integrity, runs } = g.totals;
    const open = integrity.not_evaluated;
    return line(id, kind, link("runs", g.filters, name), count(runs), integrity.conformant ?? 0, integrity.violated ?? 0, open ? `${count(open)} not judged` : null,
      tally(RUNS.filter((r) => !extra || Boolean(r.evaluation) === (id === "batch")).map((r) => r.hypothesis_held)));
  };
  const lab = (name) => h("tr", { class: "question" }, h("th", { scope: "rowgroup", colspan: 7 }, name));
  const more = (id) => (leftOut(id) ? h("tr", { "data-left-out": id }, h("td", { colspan: 7 }, badge("warn", "?", "Not shown."), ` ${leftOut(id)}`)) : null);
  // What there is of a laboratory, or that there is nothing. Runs that cannot be shown are not nothing.
  const labRows = (id, lines) => (labHas(id) ? [lines, id === "batch" ? null : more(id)]
    : h("tr", { "data-lab": id, "data-absent": "true" }, h("td", { colspan: 7 }, badge("warn", "!", "Nothing of it is in this report."), " ", link(LAB_GUIDES[id].view, {}, "How to run it"))));
  const stream = (id, kind, name, runs) => {
    const of = (outcome) => runs.filter((r) => r.outcome === outcome).length;
    return runs.length ? line(id, kind, link("streaming", {}, name), count(runs.length), of("right"), of("wrong"), of("unproven") ? `${count(of("unproven"))} said that they are incomplete` : null, tally(runs.map((r) => r.hypothesis.held))) : null;
  };
  const KINDS = { "main matrix": "Main matrix", trials: "Trials", repeated: "Complementary" };
  const lakeLine = (p) => {
    const { right = 0, wrong = 0, ...others } = p.outcomes;
    const name = link("lakehouse", { id: ["matrix", "bounded"].includes(p.id) ? "F15" : p.id }, p.name);
    const lacks = p.planned - p.recorded;
    return line(`lakehouse-${p.id}`, lacks ? `${KINDS[p.kind]}, ${count(lacks)} of ${count(p.planned)} not in this report` : KINDS[p.kind], name, count(p.recorded), right, wrong, Object.entries(others).map(([word, n]) => `${count(n)} ${word}`).join(", "), p);
  };
  const otherData = (runs) => {
    if (!runs.length) return null;
    const of = (outcome) => runs.filter((r) => r.outcome === outcome).length;
    const rest = runs.length - of("right") - of("wrong");
    return line("lakehouse-other-data", "Complementary", link("lakehouse", {}, "The same with other data"), count(runs.length), of("right"), of("wrong"), rest ? `${count(rest)} others` : null, tally(runs.map((r) => r.hypothesis.held)));
  };
  return section("The laboratories",
    table("Runs in this report, by laboratory and population", ["Population", { name: "Runs", class: "num" }, { name: "Right at the end", class: "num" }, { name: "Wrong at the end", class: "num" }, "Ended otherwise", { name: "As predicted", class: "num" }, { name: "Refuted", class: "num" }], [
      lab("Batch: files, DuckDB and dbt"),
      labRows("batch", [
        batch("batch", main, GROUPS[main?.id], "Loads that are repeated, late, partial or interrupted"),
        batch("batch-additional", extra, "Complementary", GROUPS.additional),
      ]),
      lab("Streaming: PostgreSQL, Debezium and Kafka (experimental)"),
      labRows("streaming", [
        stream("streaming", "Main matrix", "Consumers that crash, and logs that repeat", streams.filter((r) => isDefault(r.options))),
        stream("streaming-additional", "Complementary", "The same with other data or settings", streams.filter((r) => !isDefault(r.options))),
      ]),
      lab("Lakehouse: Apache Iceberg (experimental)"),
      labRows("lakehouse", lake?.runs.length ? [...lake.populations.map(lakeLine), otherData(lake.runs.filter((r) => !isLakeDefault(r)))] : null),
      lake?.races ? h("tr", { "data-lab": "lakehouse-races" }, rowHead(link("lakehouse", { id: "contention" }, "Races of several writers"), h("small", null, "Exploratory")), number(count(lake.races.races.length)), h("td", { colspan: 5 }, "They measure time and refusals on one machine, and are not right or wrong.")) : null,
    ].flat(3).filter(Boolean), { class: "labs", cards: true }),
    h("p", { class: "quiet small" }, "Each row asks other questions, of another pipeline. So nothing is added up, and there is no rate over all of them. A wrong result that was predicted is a result as well.", RUNS.length ? " What follows on this page is batch." : null));
}

function codeText(code) {
  if (!code) return "unknown, it was not recorded";
  const run = code.workflow_run ? [", on ", h("a", { href: code.workflow_run }, "GitHub Actions")] : ", outside of GitHub Actions";
  return [`version ${code.version}, commit `, h("code", null, code.commit?.slice(0, 12) ?? "unknown"), code.modified ? " with uncommitted changes" : "", run];
}

function originSection() {
  return section("Where this comes from", h("p", { class: "quiet", id: "provenance" }, "These are recorded results, and no pipeline is running. This report was made by ", codeText(REPORT.provenance), `, ${when(REPORT.generated_at)}.`));
}

function figureTable(groups) {
  const value = (g, count_, filter) => {
    const n = count_(g.totals) ?? 0;
    return number(n ? link("runs", { ...g.filters, ...filter }, count(n)) : h("span", { class: "quiet" }, "0"));
  };
  const heads = groups.map((g) => ({ name: GROUPS[g.id] ?? strategyKey(g.id), class: "num" }));
  return h("div", { id: "figures" }, table("What was counted, by population", ["", ...heads].map((c) => c || { name: "Question" }), FIGURES.flatMap(([question, lines]) => [
    h("tr", { class: "question" }, h("th", { scope: "rowgroup", colspan: groups.length + 1 }, question)),
    ...lines.map(([name, count_, filter]) => h("tr", { "data-figure": name }, rowHead(name), groups.map((g) => value(g, count_, filter)))),
  ]), { class: "figures" }));
}

// Places to begin, chosen from the runs in this report. Nothing is promised that they do not show.
function starts() {
  const judged = latestOfEach(RUNS).filter((r) => isJudged(r) && r.status === "succeeded");
  const split = [...groupBy(judged.filter((r) => r.scenario === "partial-write"), (r) => r.comparison_id).values()]
    .find((g) => new Set(g.map((r) => r.integrity)).size > 1);
  const beaten = judged.find((r) => r.strategy === "resilient" && r.integrity === "violated" && r.consumers_exposed);
  const refuted = judged.find((r) => r.hypothesis_held === false);
  const found = [
    split && link("compare", { c: split[0].comparison_id }, "Two pipelines crash, restart and report success. Only one is right."),
    beaten && link("timeline", { run: beaten.run_id }, "The strategy under test gets it wrong, too."),
    refuted && link("timeline", { run: refuted.run_id }, "A prediction that turned out to be false."),
    window.FAILURE_LAB_STREAMING?.runs.some((r) => r.outcome === "wrong" && r.reported_success && r.lag === 0) && link("streaming", {}, "Everything was read, nothing failed, and the data is wrong: change data capture."),
    window.FAILURE_LAB_LAKEHOUSE?.runs.some((r) => r.family === "written" && r.outcome === "wrong") && link("lakehouse", { id: "F18" }, "Every type is right, every commit was accepted, and the numbers mean something else: changing columns."),
  ].filter(Boolean);
  return found.length ? section("Start here", h("ul", { class: "starts" }, found.map((f) => h("li", null, f)))) : null;
}

// ---------------------------------------------------------------- Incidents

function incidents(params) {
  const chosen = REPORT.incidents.find((i) => i.id === params.get("id")) ?? REPORT.incidents[0];
  const list = (items) => h("ul", null, items.map((i) => h("li", null, i)));
  const runs = RUNS.filter((r) => r.incident === chosen.id);
  const comparisons = [...groupBy(runs.filter((r) => r.comparison_id), (r) => r.comparison_id).values()];
  return [
    h("h1", null, "Incident catalog"),
    h("nav", { class: "tabs", "aria-label": "Incidents" }, REPORT.incidents.map((i) =>
      h("a", { href: address("incidents", { id: i.id }), "aria-current": i === chosen ? "true" : null }, h("b", null, i.id), ` ${i.name}`))),
    h("article", { class: "incident" },
      h("h2", null, `${chosen.id} ${chosen.name}`),
      h("p", { class: "lead" }, chosen.problem),
      facts([
        ["Hypothesis", chosen.hypothesis],
        ["How it is injected", list(chosen.mechanisms)],
        ["How it is contained", list(chosen.recovery)],
        ["Limits of this result", list(chosen.limitations)],
        ["Strategies", list([...new Set(chosen.scenarios.flatMap((s) => s.strategies))].map((s) => [strategyKey(s), ` ${REPORT.strategies[s].role.toLowerCase()}. ${REPORT.strategies[s].summary}`]).map((parts) => h("span", null, parts)))],
        ["Reproduce", chosen.scenarios.map((s) => h("code", { class: "block" }, s.command))],
        ["Full account", h("code", null, chosen.document)],
      ])),
    section(`Experiments in this report (${comparisons.length})`,
      comparisons.length
        ? table(`Experiments about ${chosen.id}`, ["Case", "Data", "Strategies", { name: h("span", { class: "hidden" }, "Comparison") }], comparisons.map((group) => {
            const latest = latestOfEach(group);
            return h("tr", null, rowHead(caseName(group[0])), cell(datasetText(group[0].dataset)),
              cell(latest.map((r) => h("div", { class: "row" }, strategyKey(r.strategy), strip(r)))),
              cell(link("compare", { c: group[0].comparison_id }, "Compare")));
          }), { cards: true })
        : note("none", "This report has no runs of this incident.")),
  ];
}

// ---------------------------------------------------------------- Compare

const VERDICTS = { conformant: "correct", violated: "wrong" };

// Why two runs cannot be compared directly. Empty if they differ only in their strategy.
function differences(runs) {
  const found = [];
  const check = (name, value) => {
    const values = [...new Set(runs.map((r) => String(value(r) ?? "none")))];
    if (values.length > 1) found.push(`${name}: ${values.join(" / ")}`);
  };
  check("scenario", (r) => r.scenario);
  for (const field of ["source", "seed", "orders", "batches"]) check(field, (r) => r.dataset?.[field]);
  for (const option of new Set(runs.flatMap((r) => Object.keys(r.options)))) check(words(option), (r) => r.options[option]);
  return found;
}

function compare(params) {
  const groups = groupBy(RUNS.filter((r) => r.comparison_id), (r) => r.comparison_id);
  const several = [...groups.values()].filter((g) => new Set(g.map((r) => r.strategy)).size > 1);
  const preferred = several.find((g) => g[0].scenario === "partial-write" && new Set(latestOfEach(g).map((r) => r.integrity)).size > 1) ?? several[0] ?? [...groups.values()][0];
  if (!preferred) return [h("h1", null, "Compare strategies"), note("none", "No run in this report can be compared.")];

  const asked = params.get("runs")?.split(",").map((id) => runById.get(id)).filter(Boolean);
  const id = params.get("c") ?? (asked?.length ? null : preferred[0].comparison_id);
  const runs = asked?.length ? asked : latestOfEach(groups.get(id) ?? []);

  const options = [...groupBy([...groups.values()], (g) => g[0].incident ?? "No incident")].map(([incident, gs]) => ({
    label: incidentName(incident) ? `${incident} ${incidentName(incident)}` : incident,
    options: gs.map((g) => [g[0].comparison_id, caseLabel(g[0])]),
  }));
  const others = [["", "Choose a run"], ...RUNS.filter((r) => !runs.includes(r)).map((r) => [r.run_id, `${caseLabel(r)}: ${r.strategy ?? "unknown"} (${shortId(r.run_id)})`])];
  const controls = h("div", { class: "filters" },
    select("comparison", "Experiment", asked?.length ? [["", "Chosen run by run"], ...options] : options, id ?? "", (c) => (location.hash = address("compare", { c }))),
    select("other", "Add any other run", others, "", (other) => other && (location.hash = address("compare", { runs: [...runs.map((r) => r.run_id), other].join(",") }))));

  if (!runs.length) return [h("h1", null, "Compare strategies"), controls, note("warn", "This experiment is not in the report.")];

  const different = differences(runs);
  const unfinished = runs.filter((r) => !isJudged(r));
  const same = !different.length;
  return [
    h("h1", null, "Compare strategies"),
    controls,
    same
      ? note("good", h("b", { id: "comparable" }, "Directly comparable."), ` Same data and same fault: ${runs[0].title}, ${datasetText(runs[0].dataset)}.`)
      : note("bad", h("b", { id: "comparable" }, "Not directly comparable."), ` These runs differ in more than the strategy. ${different.join("; ")}.`),
    unfinished.length ? note("warn", `${unfinished.length} of these runs ${unfinished.length === 1 ? "has" : "have"} no result.`) : null,
    comparisonTable(runs),
    same && runs[0].command ? h("p", null, "Reproduce: ", command(runs[0].command)) : null,
    same
      ? section("Revenue that consumers saw", revenueChart(runs))
      : section("Revenue that consumers saw", note("none", "Not drawn, because these runs did not process the same data under the same fault.")),
    section("Effect on the business figures", h("div", { id: "impact", class: "columns" }, runs.map(impact))),
  ];
}

// Broken before an option, never inside one.
const command = (text) => h("code", { class: "block" }, text.split(/ (?=--)/).flatMap((part) => [h("span", { class: "part" }, part), " "]));

function comparisonTable(runs) {
  const line = (name, draw, help) => h("tr", null, rowHead(name, help ? h("small", null, help) : null), runs.map((r) => cell(draw(r))));
  const worst = (r) => Math.max(0, ...r.views.map((v) => v.behind ?? 0));
  const by = (r) => (!isJudged(r) ? "–" : r.noticed_by.length ? r.noticed_by.map((n) => CHECKS[n].name + (r.detection[n].too_late ? " (too late)" : "")).join(", ") : badge(r.silent ? "bad" : "none", "–", "nothing"));
  return table("Comparison of the strategies", ["Measure", ...runs.map((r) => ({ name: [strategyKey(r.strategy), h("small", { class: "mono" }, shortId(r.run_id))], label: "" }))], [
    line("Data", (r) => datasetText(r.dataset), "seed and volume"),
    line("Pipeline", status, "did it finish?"),
    line("Consumers saw", strip, "after each attempt"),
    line("Contained", (r) => (r.consumers_exposed === null ? "–" : r.consumers_exposed ? badge("bad", "≠", "no") : badge("good", "=", "yes")), "never showed wrong data"),
    line("Freshness", (r) => (r.views.length ? (worst(r) ? `up to ${plural(worst(r), "delivery", "deliveries")} old` : "never behind") : "–"), "while correct"),
    line("Noticed by", by, "itself, or tests run on a copy"),
    line("Time to detect", (r) => seconds(r.detection_seconds), "measured, mostly dbt"),
    line("Time to recover", (r) => seconds(r.recovery_seconds), "duration of the recovering attempt"),
    line("Final state", finalState),
    line("Divergences", (r) => (isJudged(r) ? count(r.divergences) : "–"), "against the ground truth"),
    line("Paid revenue", (r) => [money(r.revenue.observed), r.revenue.expected === null ? null : h("small", null, `expected ${money(r.revenue.expected)}`)]),
    line("Hypothesis", (r) => (r.hypothesis_held === null ? "–" : r.hypothesis_held ? badge("good", "✓", `held: ${VERDICTS[r.expected_integrity]}`) : badge("warn", "!", `refuted: expected ${VERDICTS[r.expected_integrity]}`))),
    line("Details", (r) => [link("timeline", { run: r.run_id }, "Timeline"), " ", link("data", { run: r.run_id }, "Data")]),
  ], { class: "comparison", stacked: true });
}

function revenueChart(runs) {
  const truth = runs.find((r) => r.revenue.expected !== null)?.revenue.expected ?? null;
  const moments = [...new Set(runs.flatMap((r) => r.views.map((v) => v.label)))];
  if (!moments.length) return note("none", "Nothing was observed in these runs.");
  const top = Math.max(truth ?? 0, ...runs.flatMap((r) => r.views.map((v) => v.revenue_cents))) || 1;
  const width = (cents) => `${(100 * cents) / top}%`;
  return h("figure", { class: "revenue", id: "revenue", style: { "--truth": truth === null ? "0%" : width(truth) } },
    h("figcaption", null, truth === null ? "Paid revenue in currency units." : ["Paid revenue in currency units. The dashed line is the final ground truth, ", h("b", null, money(truth)), ". Before the end, a correct state may well be below it."]),
    moments.map((moment) => h("div", { class: "moment" }, h("h3", null, moment),
      runs.map((run) => {
        const view = run.views.find((v) => v.label === moment);
        return h("div", { class: "bar-row" }, strategyKey(run.strategy),
          view
            ? [h("span", { class: `track${truth === null ? "" : " truth"}`, "aria-hidden": "true" }, h("span", { class: `bar ${run.strategy}`, style: { width: width(view.revenue_cents) } })),
               h("span", { class: "num" }, money(view.revenue_cents)), viewGlyph(view)]
            : h("span", { class: "quiet" }, "not observed at this moment"));
      }))));
}

function impact(run) {
  const box = h("div", null, h("h3", null, strategyKey(run.strategy)), h("p", { class: "quiet" }, "Loading"));
  loadRun(run.run_id).then(
    (detail) => box.replaceChildren(h("h3", null, strategyKey(run.strategy)), detail.expected && detail.observed ? impactTable(detail) : note("none", "No result to compare.")),
    () => box.replaceChildren(h("h3", null, strategyKey(run.strategy)), note("warn", "The details of this run are not in this report.")),
  );
  return box;
}

function impactTable(detail) {
  const row = (name, expected, observed, format) =>
    h("tr", { class: expected === observed ? null : "differs" }, rowHead(name), number(format(expected)), number(format(observed)));
  return table(`Expected and observed totals, ${detail.run_id}`, ["Total", { name: "Expected", class: "num" }, { name: "Observed", class: "num" }], [
    ...Object.keys(detail.expected.rows).map((name) => row(words(name), detail.expected.rows[name], detail.observed.rows[name], count)),
    row("paid revenue", detail.expected.revenue_cents, detail.observed.revenue_cents, money),
  ]);
}

// ---------------------------------------------------------------- One run: timeline and data

function withRun(title, view, params, draw) {
  const run = chosenRun(params);
  if (!run) return [h("h1", null, title), runPicker(view, null), note("warn", "This run is not in the report.")];
  const body = h("div", { id: "detail" }, h("p", { class: "quiet" }, "Loading the details of this run"));
  loadRun(run.run_id).then(
    (detail) => body.replaceChildren(...[detail.problem ? note("bad", `Its evidence could not be read. ${detail.problem}`) : draw(run, detail)].flat(3).filter(Boolean)),
    () => body.replaceChildren(note("bad", "The details of this run are not in this report. Make it again to see them.")),
  );
  return [h("h1", null, title), runPicker(view, run.run_id), runHeader(run), navigation(run), body];
}

const STEP_NAMES = {
  receive: "Received", verify: "Contract verified", ingest: "Loaded into Bronze", transform: "Transformed and tested",
  publish: "Published", withhold: "Publication withheld", refuse: "Delivery refused", reject: "State rejected",
  alert: "Batch overdue", check: "Calendar checked", review: "Quarantine checked", conflict: "Conflict found", fault: "Fault injected", skip: "Skipped",
};
const STEP_TONES = { publish: "good", withhold: "warn", refuse: "bad", reject: "bad", alert: "warn", conflict: "warn", fault: "bad" };
const STEP_SYMBOLS = { publish: "↑", withhold: "‖", refuse: "✕", reject: "✕", alert: "!", conflict: "!", fault: "✕", skip: "↷" };
const ENDINGS = {
  recorded: ["Ended", "recorded by the process itself"],
  seen_by_supervisor: ["Process died", "seen by its supervisor right afterwards"],
  noticed_later: ["Process gone", "nobody was watching: it died at an unknown moment before this one"],
  unfinished: ["No end recorded", "still running, or lost"],
};

function timeline(params) {
  return withRun("Incident timeline", "timeline", params, (run, detail) => {
    if (!detail.attempts.length) return note("none", "This run has no recorded attempts. Runs of the first version of the lab did not keep a journal.");
    const spans = detail.attempts.map((a) => (Date.parse(a.last_sign_at ?? a.ended_at) - Date.parse(a.started_at)) / 1000);
    const longest = Math.max(...spans, ...detail.attempts.map((a) => (a.ended_at ? (Date.parse(a.ended_at) - Date.parse(a.started_at)) / 1000 : 0)).filter((s) => s < 600), 0.001);
    return [
      note("none", h("b", null, "Reconstructed afterwards"), " from the journal. The end of every step was recorded when it happened. Its start is inferred from the entry before it. Times are real; the arrival of batches follows a simulated clock."),
      h("ol", { class: "attempts" }, detail.attempts.map((attempt, i) => attemptItem(run, detail, attempt, detail.attempts[i - 1], longest))),
    ];
  });
}

function supervisor(context) {
  if (!context.dagster_run_id) return ["Started by the lab"];
  const again = context.dagster_root_run_id && context.dagster_root_run_id !== context.dagster_run_id;
  return ["Started by Dagster, run ", h("code", { title: context.dagster_run_id }, context.dagster_run_id.slice(0, 8)), `, retry ${context.dagster_retry}`,
    again ? [", a re-execution of ", h("code", { title: context.dagster_root_run_id }, context.dagster_root_run_id.slice(0, 8))] : null];
}

function attemptItem(run, detail, attempt, previous, longest) {
  const start = Date.parse(attempt.started_at);
  const at = (iso) => (Date.parse(iso) - start) / 1000;
  const [ending, basis] = ENDINGS[attempt.end_is];
  const gap = previous?.ended_at ? (start - Date.parse(previous.ended_at)) / 1000 : null;
  const views = detail.observations.filter((o) => o.attempt === attempt.attempt);
  const end = attempt.ended_at ? at(attempt.ended_at) : null;
  const lastSign = attempt.last_sign_at ? at(attempt.last_sign_at) : 0;
  const percent = (s) => `${Math.min(100, (100 * Math.max(0, s)) / longest)}%`;
  const failed = attempt.outcome !== "completed";
  return h("li", { class: "attempt", "data-attempt": attempt.attempt },
    h("h2", null, `Attempt ${attempt.attempt}`, h("small", null, attempt.label ?? "")),
    h("p", { class: "quiet" }, ...supervisor(attempt.context).flat(), ` at ${when(attempt.started_at)}`, gap !== null && gap >= 0 ? `, ${seconds(gap)} after the previous one ended` : null, attempt.recovers ? ". This is the attempt that should put things right" : null, "."),
    h("div", { class: "lane", "aria-hidden": "true" },
      attempt.steps.map((s) => {
        const from = s.from ? at(s.from) : at(s.at);
        const style = { left: percent(from), width: `max(2px, calc(${percent(at(s.at) - from)} - 2px))` };
        return h("span", { class: `segment ${s.class} ${STEP_TONES[s.class] ?? ""}`, style, title: `${STEP_NAMES[s.class]}, ${seconds(at(s.at) - from)}` });
      }),
      failed && end !== null && end > lastSign ? h("span", { class: "segment unknown", style: { left: percent(lastSign), width: `max(6px, ${percent(end - lastSign)})` }, title: "Between the last sign of life and the moment somebody noticed" }) : null),
    table(`Steps of attempt ${attempt.attempt}`, [{ name: "After", class: "num" }, { name: "Took", class: "num" }, "Delivery", "Step", "Detail"], [
      ...attempt.steps.map((s) => h("tr", { class: STEP_TONES[s.class] ?? null, "data-step": s.class },
        number(seconds(at(s.at))), number(s.from ? seconds(at(s.at) - at(s.from)) : "–"), cell(s.delivery_seq ?? "–"),
        cell(h("span", { class: `step ${STEP_TONES[s.class] ?? "none"}` }, h("i", { "aria-hidden": "true" }, STEP_SYMBOLS[s.class] ?? "·"), STEP_NAMES[s.class])), cell(s.detail || ""))),
      h("tr", { class: `end ${failed ? "bad" : ""}`, "data-end": attempt.end_is },
        number(end === null ? "unknown" : seconds(end)), number("–"), cell("–"),
        cell(h("span", { class: `step ${failed ? "bad" : "none"}` }, h("i", { "aria-hidden": "true" }, failed ? "✕" : "■"), `${ending}: ${attempt.outcome ?? "unknown"}`)),
        cell(attempt.error[0] ?? "", attempt.error[0] ? h("br") : null, h("span", { class: "quiet" }, basis))),
    ], { class: "steps" }),
    views.map((o) => h("p", { class: "validation" }, viewGlyph(o), h("span", null, h("b", null, "Checked by the lab: "), `consumers see a state that is ${viewText(o)}. `,
      `${plural(o.events_missing, "received event")} not visible, revenue ${money(o.revenue_cents)}`,
      o.publication ? `, generation ${o.publication.generation}` : "",
      o.rows.quarantined_events ? `, ${plural(o.rows.quarantined_events, "event")} in quarantine` : "",
      o.tests_run ? `. dbt tests: ${o.failed_tests.length ? `${o.failed_tests.length} of ${o.tests_run} fail, ${o.failed_tests.join(", ")}` : `all ${o.tests_run} pass`}` : "", "."))));
}

const KINDS = [
  ["missing", "Missing", "a row that should be there"],
  ["unexpected", "Unexpected", "a row that should not exist"],
  ["wrong_multiplicity", "Repeated", "the right row, more than once"],
  ["wrong_content", "Wrong content", "a row with other values, or with extra versions"],
];

function dataState(params) {
  return withRun("Data state", "data", params, (run, detail) => {
    if (!detail.observed) return note("none", "This run has no final state. The timeline shows what is known about it.");
    const last = detail.observations.at(-1);
    const total = Object.values(detail.divergence_counts).reduce((a, b) => a + b, 0);
    const relations = Object.keys(REPORT.relations);
    const amount = (relation, kind) => detail.divergence_counts[`${relation}.${kind}`] ?? 0;
    return [
      section("Expected and observed",
        impactTable(detail),
        h("p", null, last?.publication
          ? `Consumers read generation ${last.publication.generation}, which covers deliveries up to number ${last.publication.through_delivery_seq}.`
          : run.strategy === "resilient" ? "No publication is recorded." : "This strategy has no publication step: consumers read whatever was written last.")),
      section("Paid revenue by order date", dailyTable(run, detail.daily_revenue)),
      conflictSection(run, detail.conflicts),
      section(`Divergences (${total})`,
        total === 0
          ? note("good", "Every row of every table equals the ground truth.")
          : [table("Divergences by table and kind", ["Table", ...KINDS.map(([, name, help]) => ({ name: [name, h("small", null, help)] }))],
              relations.filter((r) => KINDS.some(([k]) => amount(r, k))).map((r) => h("tr", null, rowHead(words(r)), KINDS.map(([k]) => number(amount(r, k) ? h("b", null, count(amount(r, k))) : h("span", { class: "quiet" }, "0"))))), { class: "kinds" }),
             h("p", { id: "shown" }, detail.divergences.length < total
               ? `The lab saves the first ${detail.divergences.length} of ${total} divergences in full. The rest are only counted.`
               : "All of them, in full. Cells that differ are marked."),
             ...relations.map((r) => divergenceTable(r, detail.divergences.filter((d) => d.relation === r)))]),
      section("Evidence",
        h("p", null, "This page was made from these files, relative to the artifacts directory. Their SHA-256 tells whether they are still the same."),
        h("ul", { class: "evidence" }, detail.evidence.map((e) => h("li", null, h("code", null, e.path), h("code", { class: "quiet" }, e.sha256))))),
    ];
  });
}

// What the pipeline itself knows. It does not say which version is right, and neither does this.
function conflictSection(run, conflicts) {
  if (run.strategy !== "resilient") return null; // the controls have no quarantine
  if (!conflicts) return section("Events in conflict", note("none", "Not recorded: this run was made before the pipeline reported conflicts."));
  if (!conflicts.events) return section("Events in conflict", h("p", null, "None. No two events that the pipeline received contradict each other."));
  return section(`Events in conflict (${conflicts.events})`,
    note("warn", `${plural(conflicts.versions, "version")} of ${plural(conflicts.events, "event")} contradict each other, and ${plural(conflicts.orders, "order")} ${conflicts.orders === 1 ? "is" : "are"} affected. All of them are in quarantine. The pipeline found this without the ground truth, and does not choose between them.`),
    table("Events in conflict", ["Event", "Kind", { name: "Versions", class: "num" }, "Orders", "Deliveries"], conflicts.listed.map((c) =>
      h("tr", { "data-conflict": c.event_id }, rowHead(c.event_id), cell(c.kind === "identity" ? "same event id, different content" : "same place in the order's history"), number(c.versions), cell(c.orders.join(", ")), cell(c.deliveries.join(", ")))), { cards: true }),
    conflicts.listed.length < conflicts.events ? h("p", null, `The first ${conflicts.listed.length} of ${conflicts.events}.`) : null);
}

function dailyTable(run, days) {
  if (!days) return note("warn", run.data === "removed" ? "Not available: the tables of this run were removed by the retention command." : "Not available: the tables of this run were not saved.");
  const value = (side) => side?.revenue_cents ?? null;
  const top = Math.max(1, ...days.flatMap((d) => [value(d.expected) ?? 0, value(d.observed) ?? 0]));
  const bar = (cents, kind) => h("span", { class: "track" }, h("span", { class: `bar ${kind}`, style: { width: `${(100 * (cents ?? 0)) / top}%` } }));
  return table("Paid revenue by order date", ["Order date", { name: "Expected", class: "num" }, { name: "Observed", class: "num" }, { name: "Difference", class: "num" }, { name: h("span", { class: "legend-inline" }, h("span", { class: "key truth" }, "expected"), strategyKey(run.strategy)), class: "wide" }],
    days.map((d) => {
      const [e, o] = [value(d.expected), value(d.observed)];
      const difference = (o ?? 0) - (e ?? 0);
      return h("tr", { class: difference || !d.expected || !d.observed ? "differs" : null }, rowHead(d.day), number(d.expected ? money(e) : "no row"), number(d.observed ? money(o) : "no row"),
        number(difference ? `${difference > 0 ? "+" : "−"}${money(Math.abs(difference))}` : "0"), h("td", { "aria-hidden": "true", class: "wide" }, h("span", { class: "pair" }, bar(e, "truth"), bar(o, run.strategy))));
    }), { class: "daily" });
}

function divergenceTable(name, items) {
  if (!items.length) return null;
  const { columns } = REPORT.relations[name];
  const label = Object.fromEntries(KINDS.map(([k, text]) => [k, text]));
  const rows = items.flatMap((d) => {
    const lines = [...d.expected.map((r) => ["expected", r]), ...d.observed.map((r) => ["observed", r])];
    return lines.map(([side, row], i) => h("tr", { class: i === 0 ? "first" : null, "data-side": side },
      i === 0 ? h("th", { scope: "rowgroup", rowspan: lines.length }, label[d.kind]) : null,
      cell(side),
      row.map((v, c) => h("td", { class: side === "observed" && d.expected.length && !d.expected.some((e) => e[c] === v) ? "diff" : null }, c === columns.indexOf("amount_cents") || c === columns.indexOf("revenue_cents") ? money(v) : String(v ?? "none")))));
  });
  return table(`${words(name)} that differ`, ["Kind", "Side", ...columns.map((c) => words(c.replace("_cents", "")))], rows, { class: "divergences", showCaption: true });
}

// ---------------------------------------------------------------- Detection

const CHECKS = {
  unit: { name: "Unit tests", help: "dbt, on the transformation alone" },
  conventional: { name: "Conventional tests", help: "dbt: unique, not_null, …" },
  domain: { name: "Domain tests", help: "dbt: reconciliations and business rules" },
  contract: { name: "Contract", help: "external: manifest, hash, schema" },
  calendar: { name: "Calendar", help: "external: announced batches" },
  conflict: { name: "Conflicts", help: "events that contradict each other" },
  gate: { name: "Gate", help: "dbt tests before publishing" },
  process: { name: "Process", help: "it died or stopped" },
  warning: { name: "Warnings", help: "dbt tests that do not block" },
};
const RESULTS = {
  noticed: ["●", "accent", "noticed"],
  too_late: ["◐", "warn", "noticed only after the correction, which is too late"],
  silent: ["–", "none", "noticed nothing"],
  gate: ["▪", "none", "run by the pipeline itself: see Gate"],
  unknown: ["", "none", "not run, or not recorded"],
};

function resultOf(run, check) {
  const { result, too_late } = run.detection[check];
  return result === "noticed" && too_late ? "too_late" : result;
}

function detection(params) {
  const latest = latestOfEach(RUNS.filter(isJudged));
  if (!latest.length) return [h("h1", null, "Detection and recovery"), note("none", "No batch run has a result yet, so nobody can say who noticed what. "), h("p", null, link("runs", {}, "What there is of them"))];
  const filters = { incident: params.get("incident") ?? "", strategy: params.get("strategy") ?? "", by: params.get("by") ?? "" };
  const results = h("div", { id: "results" });
  const update = () => {
    history.replaceState(null, "", address("detection", filters));
    const shown = latest.filter((r) =>
      (!filters.incident || r.incident === filters.incident) && (!filters.strategy || r.strategy === filters.strategy) &&
      (!filters.by || (filters.by === "nobody" ? r.silent : r.noticed_by.includes(filters.by))));
    results.replaceChildren(
      h("p", { "aria-live": "polite", id: "count" }, `${shown.length} of ${plural(latest.length, "experiment")}, the latest finished run of each`),
      shown.length ? table("Who noticed each incident", ["Case", "Strategy", "Consumers saw", ...Object.values(CHECKS).map((c) => ({ name: [c.name, h("small", null, c.help)], label: c.name })), { name: "Time to detect", class: "num" }, "Contained", "Recovered", "Final state", "Raw"], shown.flatMap(detectionRows), { class: "matrix", cards: true })
        : note("none", "No experiment matches these filters."));
  };
  const set = (name) => (value) => { filters[name] = value; update(); };
  update();
  return [
    h("h1", null, "Detection and recovery"),
    h("p", { class: "lead" }, "Who would have noticed each incident, and when. Only the lab knows whether the data is right. These checks work without that knowledge."),
    h("div", { class: "filters" },
      select("incident", "Incident", [["", "All"], ...REPORT.incidents.map((i) => [i.id, `${i.id} ${i.name}`])], filters.incident, set("incident")),
      select("strategy", "Strategy", [["", "All"], ...Object.keys(REPORT.strategies)], filters.strategy, set("strategy")),
      select("by", "Noticed by", [["", "Anything"], ["nobody", "No alert, although the data was wrong"], ...Object.entries(CHECKS).map(([k, c]) => [k, c.name])], filters.by, set("by"))),
    h("ul", { class: "legend" }, ["noticed", "too_late", "silent", "gate"].map((r) => h("li", null, h("span", { class: `dot ${RESULTS[r][1]}`, "aria-hidden": "true" }, RESULTS[r][0]), RESULTS[r][2])), h("li", null, "Empty: not run, or not recorded")),
    note("none", "For the two controls, the lab runs the dbt tests on a copy after each attempt, to see what they would have said. The control pipelines never see the answer."),
    results,
  ];
}

function detectionRows(run) {
  const raw = h("tr", { class: "raw", hidden: true }, h("td", { colspan: 17 }, h("pre", null, JSON.stringify({ run_id: run.run_id, detection: run.detection, views: run.views, integrity: run.integrity, recovery: run.recovery, hypothesis_held: run.hypothesis_held }, null, 2))));
  const toggle = h("button", { type: "button", "aria-expanded": "false", "aria-label": `Raw data of ${caseLabel(run)}, ${run.strategy}`, onclick: () => { raw.hidden = !raw.hidden; toggle.setAttribute("aria-expanded", String(!raw.hidden)); } }, "{ }");
  return [h("tr", { "data-run": run.run_id },
    rowHead(h("a", { href: address("compare", { c: run.comparison_id }), title: run.case }, caseLabel(run))),
    cell(strategyKey(run.strategy)), cell(strip(run)),
    Object.keys(CHECKS).map((check) => {
      const [symbol, tone, text] = RESULTS[resultOf(run, check)];
      const what = run.detection[check].what.join("; ");
      return h("td", { class: `mark-cell${symbol ? "" : " blank"}`, "data-check": check, "data-result": resultOf(run, check) }, h("span", { class: `dot ${tone}`, role: "img", "aria-label": what ? `${text}: ${what}` : text, title: what ? `${text}: ${what}` : text }, symbol));
    }),
    number(seconds(run.detection_seconds)),
    cell(run.consumers_exposed ? badge("bad", "≠", "no") : run.consumers_exposed === false ? badge("good", "=", "yes") : "–"),
    cell({ succeeded: badge("good", "✓", "yes"), failed: badge("bad", "✕", "no"), not_applicable: "not needed" }[run.recovery] ?? "–"),
    cell(finalState(run)), cell(toggle)), raw];
}

// ---------------------------------------------------------------- Runs

function runTable(runs) {
  return table("Runs", ["Run", "Case", "Strategy", "Pipeline", "Consumers saw", "Final state", "Recovery", { name: "Events", class: "num" }], runs.map((run) =>
    h("tr", { "data-run": run.run_id },
      rowHead(h("a", { href: address("timeline", { run: run.run_id }), class: "mono", title: run.run_id }, shortId(run.run_id)), h("small", null, h("time", { datetime: run.created_at }, when(run.created_at).slice(0, 16)))),
      cell(h("span", null, run.incident ? h("b", null, `${run.incident} `) : null, caseName(run), notes(run))),
      cell(strategyKey(run.strategy)), cell(status(run)), cell(strip(run)), cell(finalState(run)),
      cell(run.recovery === "succeeded" ? "succeeded" : run.recovery === "failed" ? "failed" : run.recovery === "not_applicable" ? "not needed" : "–"),
      number(count(run.events)))), { class: "runs", cards: true });
}

function notes(run) {
  return [
    run.silent ? "wrong, no alert" : null,
    run.alerted_late ? "wrong, alert too late" : null,
    run.conflicts?.events ? `${plural(run.conflicts.events, "event")} in conflict` : null,
    run.hypothesis_held === false ? badge("warn", "!", "hypothesis refuted") : null,
    ...Object.entries(run.absent_batches).map(([batch, state]) => `${batch} ${state}`),
    run.dagster ? "by Dagster" : null,
    run.data === "removed" ? badge("none", "∅", "data removed", DATA.removed) : null,
  ].filter(Boolean).map((n) => h("span", { class: "tag" }, n));
}

const FILTERS = {
  q: (r, v) => r.run_id.includes(v) || (r.experiment_id ?? "").includes(v),
  incident: (r, v) => (r.incident ?? "none") === v,
  strategy: (r, v) => r.strategy === v,
  status: (r, v) => r.status === v,
  integrity: (r, v) => r.integrity === v,
  recovery: (r, v) => (r.recovery ?? "not_evaluated") === v,
  exposed: (r, v) => r.consumers_exposed === (v === "yes"),
  set: (r, v) => Boolean(r.evaluation) === (v === "matrix"),
  alert: (r, v) => (v === "none" ? r.silent : r.alerted_late),
  hypothesis: (r, v) => r.hypothesis_held === (v === "held"),
  data: (r, v) => r.data === v,
  from: (r, v) => (r.created_at ?? "").slice(0, 10) >= v,
  to: (r, v) => (r.created_at ?? "9999").slice(0, 10) <= v,
  events: (r, v) => String(r.events) === v,
};

function runs(params) {
  const filters = Object.fromEntries(Object.keys(FILTERS).map((name) => [name, params.get(name) ?? ""]));
  const results = h("div", { id: "results" });
  const update = () => {
    history.replaceState(null, "", address("runs", filters));
    const shown = newest(RUNS).filter((r) => Object.entries(filters).every(([name, v]) => !v || FILTERS[name](r, v)));
    results.replaceChildren(
      h("p", { "aria-live": "polite", id: "count" }, `${count(shown.length)} of ${plural(RUNS.length, "run")}, newest first`),
      shown.length ? runTable(shown) : note("none", "No run matches these filters."));
  };
  const set = (name) => (value) => { filters[name] = value.trim(); update(); };
  const values = (name, texts = {}) => [["", "All"], ...new Set(RUNS.map((r) => String(r[name] ?? "not_evaluated")))].map((v) => (Array.isArray(v) ? v : [v, texts[v] ?? words(v)]));
  const volumes = [...new Set(RUNS.map((r) => r.events).filter((e) => e !== null))].sort((a, b) => a - b);
  update();
  return [
    h("h1", null, "Runs"),
    h("div", { class: "filters", role: "search" },
      input("from", "From", "date", filters.from, set("from")),
      input("to", "To", "date", filters.to, set("to")),
      input("q", "Run or experiment id", "search", filters.q, set("q")),
      select("incident", "Incident", [["", "All"], ...REPORT.incidents.map((i) => [i.id, `${i.id} ${i.name}`]), ["none", "No fault injected"]], filters.incident, set("incident")),
      select("strategy", "Strategy", [["", "All"], ...Object.keys(REPORT.strategies)], filters.strategy, set("strategy")),
      select("status", "Pipeline", values("status", Object.fromEntries(Object.entries(STATUS).map(([k, v]) => [k, v[2]]))), filters.status, set("status")),
      select("integrity", "Final state", values("integrity", VERDICTS), filters.integrity, set("integrity")),
      select("recovery", "Recovery", values("recovery", { not_applicable: "not needed" }), filters.recovery, set("recovery")),
      select("set", "Population", [["", "All"], ["matrix", "Main matrix"], ["additional", "Additional cases"]], filters.set, set("set")),
      select("hypothesis", "Hypothesis", [["", "All"], ["held", "confirmed"], ["refuted", "refuted"]], filters.hypothesis, set("hypothesis")),
      select("alert", "Alert", [["", "All"], ["none", "wrong, and none"], ["late", "wrong, and too late"]], filters.alert, set("alert")),
      select("exposed", "Showed wrong data", [["", "All"], "yes", "no"], filters.exposed, set("exposed")),
      select("events", "Volume", [["", "All"], ...volumes.map((v) => [String(v), plural(v, "event")])], filters.events, set("events")),
      select("data", "Tables", values("data"), filters.data, set("data"))),
    results,
  ];
}

const VIEWS = {
  overview: ["Overview", overview],
  incidents: ["Incidents", incidents],
  compare: ["Compare", compare],
  timeline: ["Timeline", timeline],
  data: ["Data state", dataState],
  detection: ["Detection", detection],
  runs: ["Runs", runs],
};
