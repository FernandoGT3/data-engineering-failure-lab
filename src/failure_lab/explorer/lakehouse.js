// The two views of the lakehouse lab. Like the others, they draw what the evidence says, and what it
// does not say is shown as missing.
"use strict";

const LAKE = window.FAILURE_LAB_LAKEHOUSE;
const LAKE_RUNS = LAKE?.runs ?? [];
const lakeRunById = new Map(LAKE_RUNS.map((run) => [run.id, run]));
const lakeFamily = new Map((LAKE?.families ?? []).map((family) => [family.id, family]));

// How a word looks. What it means is said by the family, because it depends on the question.
const LAKE_WORDS = {
  right: ["=", "good"],
  accepted: ["✓", "good"],
  finished: ["✓", "good"],
  wrong: ["≠", "bad"],
  broken: ["✕", "bad"],
  stuck: ["∞", "bad"],
  beyond: ["↯", "serious"],
  failed: ["✕", "serious"],
  undecided: ["?", "warn"],
  unknown: ["?", "warn"],
  deferred: ["‖", "warn"],
  untouched: ["‖", "warn"],
  expired: ["◐", "warn"],
  rejected: ["⊘", "none"],
  refused: ["⊘", "none"],
  planned: ["…", "none"],
  nothing: ["∅", "none"],
};
const lakeWord = (word) => LAKE_WORDS[word] ?? ["?", "none"];
const lakeCase = (run) => lakeFamily.get(run.family).cases[run.case].description;
const isLakeDefault = (run) => run.options.seed === 42 && run.options.orders === 12;
const lakeName = (run) => `${lakeCase(run)}${isLakeDefault(run) ? "" : ` (seed ${run.options.seed}, ${run.options.orders} orders)`}`;
const lakeMeaning = (run) => lakeFamily.get(run.family).words[run.outcome] ?? "This report does not explain this word";
const lakeAddress = (run) => address("lake-run", { run: run.id });
const lakeBadge = (run) => {
  const [symbol, tone] = lakeWord(run.outcome);
  return badge(tone === "serious" ? "warn" : tone, symbol, `${run.outcome}: ${lakeMeaning(run)}`);
};

const CATALOG_NAMES = { postgres: "PostgreSQL", sqlite: "SQLite" };

function noLakehouse(title) {
  return [
    h("h1", null, title),
    note("none", "This report has no lakehouse runs. They need PyIceberg, and most of them a PostgreSQL in Docker as the catalog. Run them, then make the report again:"),
    h("pre", null, "uv sync --extra lakehouse\nuv run --extra lakehouse failure-lab lakehouse up\nuv run --extra lakehouse failure-lab lakehouse evaluate\nuv run --extra lakehouse failure-lab lakehouse trial all\nuv run failure-lab report"),
  ];
}

// ---------------------------------------------------------------- All runs

const POPULATION_KINDS = {
  "main matrix": "Main matrix",
  trials: "Trials: one question for each family",
  repeated: "Repeated for one more strategy",
};

function lakehouse(params) {
  const title = "The commit was confirmed. Is the table right?";
  if (!LAKE_RUNS.length) return noLakehouse(title);
  const chosen = LAKE.incidents.find((i) => i.id === params.get("id")) ?? LAKE.incidents[0];
  const others = LAKE_RUNS.filter((r) => !isLakeDefault(r));
  return [
    h("h1", null, title),
    h("p", { class: "lead" }, "Apache Iceberg keeps a table as files, and a catalog that points to the current version of them. Here, writers die while they commit, meet each other, and wake up late. Tables go back in time, change their columns, and are cleaned up while somebody is at work. The reference of the lab is never shown to any strategy."),
    section("What was run", populationTable(),
      h("p", { class: "quiet small" }, "Each row asks questions of its own, so there is no rate over all of them. A hypothesis that held is not the same as a table that is right: many predict that a strategy fails. The races measure one machine, and are listed under Contention.")),
    section("Questions and outcomes",
      h("nav", { class: "tabs", "aria-label": "Lakehouse questions" }, LAKE.incidents.map((i) =>
        h("a", { href: address("lakehouse", { id: i.id }), "aria-current": i === chosen ? "true" : null }, /^F\d/.test(i.id) ? h("b", null, `${i.id} `) : null, i.name))),
      lakeIncident(chosen)),
    others.length ? section("Runs with other data", h("p", null, "Somebody ran these on purpose. They are not counted above."), h("details", { id: "lake-others" }, h("summary", null, plural(others.length, "run")), h("ul", null, others.map((r) => h("li", null, h("a", { href: lakeAddress(r) }, `${lakeName(r)}, ${r.strategy}`), `: ${r.outcome}`))))) : null,
    secondReadings(),
    section("What ran", h("p", { class: "quiet", id: "lake-origin" },
      `PyIceberg ${LAKE.origin.packages.pyiceberg}, PyArrow ${LAKE.origin.packages.pyarrow}, DuckDB ${LAKE.origin.packages.duckdb}. Recorded ${when(LAKE.origin.first)} to ${when(LAKE.origin.last)}, not live. Made by `,
      LAKE.origin.code.flatMap((code, i) => [i ? "; " : "", codeText(code)]), ". One machine, one table for each run, and a local directory instead of an object store.")),
  ];
}

const outcomesText = (outcomes) => Object.entries(outcomes).map(([word, n]) => `${count(n)} ${word}`).join(", ") || "–";

function populationTable() {
  return table("Populations of the lakehouse lab", ["Population", { name: "Recorded", class: "num" }, "Outcomes", { name: "As predicted", class: "num" }, { name: "Refuted", class: "num" }, "Second reader", "Again with SQLite"],
    LAKE.populations.map((p) => {
      const group = p.id === "matrix" || p.id === "bounded" ? "F15" : p.id;
      const { agree, differ, not_compared: open } = p.second_reading;
      const head = rowHead(link("lakehouse", { id: group }, p.name), h("small", null, POPULATION_KINDS[p.kind]));
      if (!p.recorded) return h("tr", { "data-population": p.id, "data-recorded": 0 }, head, h("td", { colspan: 6 }, badge("warn", "!", `Not in this report. There should be ${count(p.planned)}.`)));
      return h("tr", { "data-population": p.id, "data-recorded": p.recorded }, head,
        h("td", { class: `num${p.recorded < p.planned ? " lacks" : ""}` }, `${count(p.recorded)} of ${count(p.planned)}`),
        cell(outcomesText(p.outcomes)), number(count(p.held)), number(count(p.refuted), p.observed_only ? h("small", null, `${count(p.observed_only)} not predicted`) : null),
        cell([agree && `${count(agree)} agree`, differ && `${count(differ)} differ`, open && `${count(open)} not compared`].filter(Boolean).join(", ")),
        cell(p.other_catalog.recorded ? `${count(p.other_catalog.same)} of ${count(p.other_catalog.recorded)} the same` : "Not run"));
    }), { class: "populations", cards: true });
}

function lakeIncident(chosen) {
  const families = LAKE.families.filter((f) => (f.group ?? "") === chosen.id || (["F15", "F16"].includes(chosen.id) && !f.group));
  const refuted = LAKE_RUNS.filter((r) => families.includes(lakeFamily.get(r.family)) && inIncident(r, chosen.id) && r.hypothesis.predicted && !r.hypothesis.held);
  return h("article", { class: "incident", "data-incident": chosen.id },
    h("p", { class: "lead" }, chosen.question),
    families.map((family) => lakeMatrix(family, chosen.id)),
    refuted.length ? [h("h3", null, `Refuted hypotheses (${refuted.length})`), h("p", null, "They were written down before the first run, and stay as they were."),
      h("ul", { class: "refuted" }, refuted.map((r) => h("li", null, h("a", { href: lakeAddress(r) }, `${lakeName(r)}, ${r.strategy}`), `: expected ${r.hypothesis.outcome}, found ${r.outcome}`)))] : null,
    chosen.id === "contention" ? raceTables() : null,
    facts([
      ["Mechanism", chosen.mechanism],
      ["What was learned", chosen.learning],
      ["Reproduce", h("code", { class: "block" }, chosen.command)],
      ["Full account", h("code", null, chosen.document)],
    ]));
}

// The cases without a fault are shown with both incidents that they are the control of.
function inIncident(run, id) {
  const { incident } = lakeFamily.get(run.family).cases[run.case];
  return incident === undefined || incident === null || incident === id;
}

function lakeMatrix(family, incident) {
  const runs = LAKE_RUNS.filter((r) => r.family === family.id && isLakeDefault(r));
  const cases = Object.entries(family.cases).filter(([, c]) => c.incident === undefined || c.incident === null || c.incident === incident);
  // The control has every strategy. Those that only the other incident is about are shown there.
  const strategies = Object.keys(family.strategies).filter((s) => cases.some(([, c]) => c.incident !== null && c.strategies.includes(s)));
  const words_ = Object.entries(family.words).filter(([word]) => runs.some((r) => r.outcome === word && inIncident(r, incident)));
  const place = (name, about, strategy) => {
    if (!about.strategies.includes(strategy)) return h("td", { "data-strategy": strategy }, h("span", { class: "quiet" }, "n/a"));
    const run = runs.find((r) => r.case === name && r.strategy === strategy);
    // Something that is not there must not look like something that went well.
    if (!run) return h("td", { "data-strategy": strategy, "data-outcome": "not run" }, badge("warn", "!", "not run"));
    const [symbol, tone] = lakeWord(run.outcome);
    const label = `${about.description}, ${strategy}: ${run.outcome}. ${lakeMeaning(run)}`;
    const remark = !run.hypothesis.predicted ? "not predicted" : run.hypothesis.held ? null : `expected ${run.hypothesis.outcome}`;
    return h("td", { "data-strategy": strategy, "data-outcome": run.outcome },
      h("a", { class: "verdict", href: lakeAddress(run), title: label, "aria-label": label }, h("span", { class: `glyph ${tone}`, "aria-hidden": "true" }, symbol), h("span", null, run.outcome, remark ? h("small", null, remark) : null)));
  };
  return h("div", { class: "family", "data-family": family.id },
    h("h3", null, family.name),
    runs.length ? h("ul", { class: "legend" }, words_.map(([word, text]) => h("li", null, h("span", { class: `glyph ${lakeWord(word)[1]}`, "aria-hidden": "true" }, lakeWord(word)[0]), h("span", null, h("b", null, word), ` ${text}`)))) : note("warn", "No run of this family is in this report."),
    table(family.name, ["Case", ...strategies.map((s) => ({ name: streamName(s), label: s }))], cases.map(([name, about]) =>
      h("tr", { "data-lake-case": name }, rowHead(about.description), strategies.map((s) => place(name, about, s)))), { class: "outcomes lakes", stacked: true }),
    h("details", null, h("summary", null, strategies.length === 1 ? "Who is asked" : `What the ${strategies.length} strategies do`),
      h("dl", { class: "strategies" }, strategies.map((s) => h("div", null, h("dt", null, streamName(s)), h("dd", null, family.strategies[s]))))));
}

function raceTables() {
  if (!LAKE.races) return note("warn", "The races are not in this report. They are run with: uv run --extra lakehouse failure-lab lakehouse races");
  const groups = [...groupBy(LAKE.races.races, (r) => `${r.writers} ${r.strategy}`).values()];
  const range = (races, name) => {
    const values = races.map((r) => r[name]);
    const [low, high] = [Math.min(...values), Math.max(...values)];
    return low === high ? count(low) : `${count(low)} to ${count(high)}`;
  };
  return [
    h("h3", null, "Races of several writers"),
    h("p", { class: "quiet" }, `Exploratory. Each row is the lowest and the highest of ${plural(groups[0].length, "race")}, on one machine. They say what the limits cost there, and nothing about another machine.`),
    table("Races", ["Writers and strategy", ...["Operations", "Done", "Rejected", "Refused commits", "Data files left behind", "Seconds"].map((name) => ({ name, class: "num" })), "Reports that are not true"], groups.map((races) =>
      h("tr", { "data-race": `${races[0].writers} ${races[0].strategy}` }, rowHead(`${races[0].writers} writers, `, streamName(races[0].strategy)),
        ["planned", "done", "rejected", "conflicts", "data_files_abandoned", "seconds"].map((name) => number(range(races, name))),
        cell(races.some((r) => r.untrue) ? badge("bad", "≠", `${races.reduce((sum, r) => sum + r.untrue, 0)}`) : badge("good", "=", "none")))), { cards: true }),
    h("p", null, "What was expected of them, before the first race:"),
    h("ul", { class: "plain" }, LAKE.races.guesses.map((g) => h("li", null, g.held ? badge("good", "=", "held") : badge("warn", "≠", "refuted"), ` ${g.text}.`))),
  ];
}

function secondReadings() {
  const differ = LAKE_RUNS.filter((r) => r.second_reading === false);
  const open = LAKE_RUNS.filter((r) => r.second_reading === null);
  const agree = LAKE_RUNS.length - differ.length - open.length;
  const wrong = LAKE_RUNS.filter((r) => r.second_reading && r.outcome === "wrong").length;
  const list = (runs) => h("ul", null, runs.map((r) => h("li", null, h("a", { href: lakeAddress(r) }, `${lakeName(r)}, ${r.strategy}`), `: ${r.outcome}`)));
  return section("Read a second time, without PyIceberg",
    h("p", null, "After each run, a small reader of this lab opens the metadata, the lists of files and the files themselves, and compares snapshots, files, partitions, statistics and rows with what PyIceberg says. It takes no part in any strategy."),
    h("p", { id: "second-readings" }, badge(agree ? "good" : "none", "=", `${count(agree)} agree`), " ", badge(differ.length ? "bad" : "none", "≠", `${count(differ.length)} differ`), " ", badge(open.length ? "warn" : "none", "?", `${count(open.length)} not compared, which says nothing about them`)),
    h("p", { id: "agree-about-wrong" }, `Two readers that agree have read the same table. That does not make it right: in ${count(wrong)} of the runs about which they agree, the outcome is wrong.`),
    differ.length ? [h("h3", null, "Where they differ"), list(differ)] : null,
    open.length ? h("details", { id: "not-compared" }, h("summary", null, `Not compared (${count(open.length)})`), h("p", null, "Either there is no current version of the table left to read, or the second reader does not know something in it. Each run gives its reason."), list(open)) : null);
}

// ---------------------------------------------------------------- One run

function lakeRun(params) {
  const title = "Lakehouse run";
  if (!LAKE_RUNS.length) return noLakehouse(title);
  const run = params.has("run") ? lakeRunById.get(params.get("run")) : LAKE_RUNS.find((r) => r.family === "resent" && r.outcome === "wrong") ?? LAKE_RUNS[0];
  const picker = h("div", { class: "filters" }, select("lake-run", "Run", LAKE.families.map((f) => ({
    label: f.name, options: LAKE_RUNS.filter((r) => r.family === f.id).map((r) => [r.id, `${lakeName(r)}: ${r.strategy}`]),
  })).filter((g) => g.options.length), run?.id, (id) => (location.hash = address("lake-run", { run: id }))));
  if (!run) return [h("h1", null, title), picker, note("bad", "This report has no such run.")];
  const place = h("div", null, h("p", { class: "quiet" }, "Loading the evidence of this run…"));
  loadRun(run.id).then(
    (detail) => place.replaceChildren(...lakeDetail(run, detail).flat(3).filter(Boolean)),
    () => place.replaceChildren(note("bad", "The evidence of this run is missing from the report.")),
  );
  return [h("h1", null, title), picker, place];
}

function lakeDetail(run, detail) {
  const family = lakeFamily.get(run.family);
  const siblings = LAKE_RUNS.filter((r) => r.family === run.family && r.case === run.case && r !== run && isLakeDefault(r) === isLakeDefault(run));
  const { hypothesis } = run;
  const predicted = !hypothesis.predicted ? badge("none", "·", "Nobody had predicted anything") : hypothesis.held ? badge("good", "✓", `Yes, ${hypothesis.outcome}`) : badge("warn", "!", `No, the hypothesis was ${hypothesis.outcome}`);
  const table_ = detail.table;
  return [
    h("div", { class: "run-head" },
      h("p", null, family.name, " · ", h("b", null, lakeName(run)), " · ", streamName(run.strategy)),
      sameAs(family, run.case),
      h("p", { class: "quiet" }, family.strategies[run.strategy]),
      h("p", { class: "quiet small" }, `Catalog: ${CATALOG_NAMES[run.catalog]}. `, run.other_catalog ? `With ${CATALOG_NAMES[run.other_catalog.name]}: ${run.other_catalog.outcome}.` : null),
      siblings.length ? h("p", { class: "row links" }, "The same case with ", siblings.map((r) => h("a", { href: lakeAddress(r) }, `${r.strategy} (${r.outcome})`))) : null),
    run.problems ? note("bad", `The experiment itself did not go as planned: ${detail.problems.join("; ")}. Its outcome proves nothing.`) : null,
    h("h2", { class: "hidden" }, "Three questions"),
    h("div", { class: "columns answers" },
      answer("How did it end?", lakeBadge(run)),
      answer("Was that predicted?", predicted),
      answer("Does a second reader agree about the table?", secondBadge(detail.second_reading))),
    detail.reasons.length ? section("What was said about it", h("ul", { class: "reasons" }, detail.reasons.map((r) => h("li", null, String(r))))) : null,
    comparedWithReference(detail),
    section("History of the table", table_.state === "described" ? tableHistory(table_) : note("warn", `Nothing can be shown here: ${table_.reason}.`)),
    table_.state === "described" ? [tableShape(table_), tableMemory(table_), section("Files at the end", storageTable(detail, table_))] : detail.looks.length ? section("Files", storageTable(detail, null)) : null,
    section("Who did what, in the order of the clock", detail.steps.length ? stepLanes(detail) : note("none", "No process has kept a journal in this run. The owner of the table did everything in one go.")),
    otherFacts(detail),
    section("Evidence",
      h("p", { class: "quiet" }, "Made by ", codeText(detail.code), ", with ", Object.entries(detail.packages).map(([name, version]) => `${name} ${version}`).join(", "), "."),
      h("ul", { class: "evidence" }, detail.evidence.map((e) => h("li", null, h("code", null, e.path), h("code", { class: "quiet small" }, `sha256 ${e.sha256}`))))),
  ];
}

// In a table, "the same" is the case above. On a page of its own, nobody would know which one.
function sameAs(family, name) {
  const chain = [];
  for (let at = family.cases[name].same_as; at; at = family.cases[at].same_as) chain.push(family.cases[at].description);
  return chain.length ? h("p", { class: "quiet", id: "same-as" }, "The same as: ", chain.join(" ← ")) : null;
}

function secondBadge(second) {
  if (second.agree === null) return badge("warn", "?", `Not compared: ${second.because}`);
  if (second.agree) return badge("good", "=", `Yes, about ${plural(second.compared.snapshots, "snapshot")} and ${plural(second.compared.data_files, "data file")}`);
  return badge("bad", "≠", `No, ${plural(second.difference_count, "difference")}: ${[...new Set(second.differences.map((d) => d.aspect))].join(", ")}`);
}

// Every type is right here, so only the two values side by side show what has happened.
function exampleRow({ observed, meant }, found) {
  const today = new Map((found.schemas ?? []).filter((x) => x.id === found.schema).flatMap((x) => x.columns.map((c) => [String(c.id), c.name])));
  const value = (row, number) => (!(number in (row ?? {})) ? h("i", null, "not there") : row[number] === "None" ? h("i", null, "empty") : h("code", null, row[number]));
  const numbers = [...new Set([...Object.keys(observed), ...Object.keys(meant ?? {})])].sort((a, b) => a - b);
  return table("One of these rows", ["Column", "In the table", "What was meant", ""], numbers.map((number) => {
    const same = observed[number] === meant?.[number];
    return h("tr", { "data-example": number, "data-same": String(same) }, rowHead(`${number}: ${today.get(number) ?? "no longer there"}`), cell(value(observed, number)), cell(value(meant, number)), cell(same ? null : badge("bad", "≠", "not as meant")));
  }), { cards: true });
}

function comparedWithReference(detail) {
  const { rows, revenue_cents: revenue, divergences, facts: found } = detail;
  if (!rows && !revenue && !divergences && !found.questions) return null;
  const difference = (d) => h("tr", null, rowHead(d.key.join(", ")), cell(words(d.kind)), cell(d.expected.map((r) => h("code", { class: "block" }, r.join(", ")))), cell(d.observed.map((r) => h("code", { class: "block" }, r.join(", ")))));
  return section("Compared with the reference of the lab",
    rows ? h("p", null, `${count(rows.observed)} rows, and there should be ${count(rows.expected)}.`, rows.not_as_meant ? h("b", null, ` ${count(rows.not_as_meant)} rows do not mean what they say.`) : null, rows.example ? " This is one of them:" : null) : null,
    rows?.example ? exampleRow(rows.example, detail.table) : null,
    revenue ? h("p", null, `Revenue ${money(revenue.observed)}, and it should be ${money(revenue.expected)}.`) : null,
    found.questions ? table("Questions with a filter", ["Only the rows with", { name: "Found", class: "num" }, { name: "There are", class: "num" }, "Answer"], found.questions.map((q) =>
      h("tr", null, rowHead(`${q.where} = ${q.is}`), number(count(q.rows)), number(count(q.expected)), cell(q.right ? badge("good", "=", "right") : badge("bad", "≠", "wrong")))), { cards: true }) : null,
    divergences === null ? (rows ? null : note("warn", "No row was compared."))
      : detail.divergence_count === 0 ? note("good", "Every row is right.")
        : [table("Differences", ["Order", "Difference", "Expected", "Found"], divergences.map(difference), { class: "divergences" }),
          detail.divergence_count > divergences.length ? h("p", { class: "quiet small" }, `The first ${divergences.length} of ${count(detail.divergence_count)}.`) : null]);
}

// ---------------------------------------------------------------- History

const SVG = "http://www.w3.org/2000/svg";
function s(tag, attributes, ...children) {
  const element = document.createElementNS(SVG, tag);
  for (const [name, value] of Object.entries(attributes ?? {})) if (value !== null && value !== undefined && value !== false) element.setAttribute(name, value);
  element.append(...children.flat(3).filter((c) => c !== null && c !== undefined && c !== false));
  return element;
}

const operationText = (snapshot) => (snapshot.operation_id ? snapshot.operation_id.replace("op-000", "op ").replace("op-00", "op ") : snapshot.marks["failure-lab.fence"] ? "fence" : snapshot.marks["failure-lab.taken-back"] ? "decision" : "–");

function snapshotState(snapshot) {
  if (snapshot.current) return "current";
  const past = snapshot.was_current === false ? "never current" : snapshot.was_current ? "was current" : "nobody can say whether it was current";
  return [past, snapshot.ancestor ? "in the history of the current one" : "not in the history of the current one", snapshot.expired ? "expired" : null].filter(Boolean).join(", ");
}

// One column for each commit. A commit that added several snapshots has a column for each of them.
function historyOf(found) {
  const byId = new Map(found.snapshots.map((snapshot) => [snapshot.id, snapshot]));
  const columns = [];
  const lanes = []; // the last column that is in use, by lane. Lane 0 is the history of the current one
  const placed = new Map();
  let before = {};
  const place = (id) => {
    const snapshot = byId.get(id);
    const parent = placed.get(snapshot.parent);
    let lane = 0;
    if (!snapshot.ancestor) {
      lane = parent?.lane && lanes[parent.lane] === parent.column ? parent.lane : 1;
      while (lane !== parent?.lane && lanes[lane] !== undefined) lane += 1;
    }
    lanes[lane] = columns.length;
    placed.set(id, { snapshot, lane, column: columns.length, number: placed.size + 1, parent });
  };
  found.versions.forEach((version, index) => {
    if (version.missing) return void columns.push({ missing: true, index });
    const added = version.added.length ? version.added : [null];
    added.forEach((id, i) => {
      if (id) place(id);
      columns.push(i < added.length - 1 ? { index } : {
        index, version,
        back: version.snapshot !== before.snapshot && !version.added.includes(version.snapshot) && before.snapshot !== undefined,
        schema: before.schema !== undefined && version.schema !== before.schema,
        spec: before.spec !== undefined && version.spec !== before.spec,
        expired: version.expired,
      });
    });
    before = version;
  });
  return { placed, columns, lanes: Math.max(1, lanes.length) };
}

const changeText = (column) => [
  column.schema && "columns", column.spec && "partitions", column.expired ? `${column.expired} expired` : null,
].filter(Boolean);

function tableHistory(found) {
  if (!found.versions.length) return note("warn", "No version of the metadata is left to say what happened.");
  const history = historyOf(found);
  const lost = found.versions.filter((v) => v.missing).length;
  const kinds = new Set([...history.placed.values()].map(({ snapshot }) => snapshotState(snapshot)));
  return [
    h("p", null, `${plural(found.versions.length, "commit")}, ${plural(history.placed.size, "snapshot")}. From left to right in the order of the catalog. A line leads from a snapshot to the one that was built on it.`),
    historyFigure(history, found),
    h("ul", { class: "legend history-legend" },
      legendNode("node line", "in the history of the current snapshot"),
      [...kinds].some((k) => k.includes("not in the history")) ? legendNode("node aside", "not in it: taken back, or overtaken") : null,
      [...kinds].some((k) => k.startsWith("never")) ? legendNode("node line", "never current: a commit added it together with a later one", true) : null,
      [...kinds].some((k) => k.includes("expired")) ? legendNode("node line expired", "expired: only older versions of the metadata still know it") : null),
    lost ? note("warn", `${plural(lost, "version")} of the metadata cannot be read any more, so this history has gaps.`) : null,
    h("details", { class: "snapshots" }, h("summary", null, `The ${count(history.placed.size)} snapshots as a table`), snapshotTable(history, found)),
  ];
}

const legendNode = (name, text, diamond) => h("li", null, s("svg", { width: 16, height: 16, viewBox: "-8 -8 16 16", "aria-hidden": "true" }, nodeShape(0, 0, 6, name, diamond)), h("span", null, text));

const nodeShape = (x, y, r, name, diamond) => (diamond
  ? s("path", { class: name, d: `M${x} ${y - r - 2}L${x + r + 2} ${y}L${x} ${y + r + 2}L${x - r - 2} ${y}Z` })
  : s("circle", { class: name, cx: x, cy: y, r }));

function historyFigure({ placed, columns, lanes }, found) {
  const [left, step, laneHeight, top] = [92, 46, 56, 26];
  const width = left + columns.length * step + 12;
  const pointerY = top + lanes * laneHeight + 14;
  // The words are wider than a column. So next to others, they begin below them.
  const begins = [];
  for (const [i, c] of columns.entries()) begins.push(changeText(c).length && i && !begins[i - 1] ? changeText(columns[i - 1]).length : 0);
  const height = pointerY + 6 + 12 * Math.max(0, ...columns.map((c, i) => begins[i] + changeText(c).length));
  const x = (column) => left + column * step + step / 2;
  const y = (lane) => top + lane * laneHeight;
  const edges = [...placed.values()].map((node) => {
    const [x2, y2] = [x(node.column), y(node.lane)];
    if (!node.parent) return node.snapshot.parent ? s("path", { class: "edge gone", d: `M${x2 - 32} ${y2}H${x2 - 13}` }, s("title", null, "Built on a snapshot that is gone")) : null;
    const [x1, y1] = [x(node.parent.column), y(node.parent.lane)];
    const bend = y1 === y2 ? `M${x1 + 12} ${y1}H${x2 - 12}` : `M${x1 + 9} ${y1 + (y2 > y1 ? 9 : -9)}L${x1 + 24} ${y2}H${x2 - 12}`;
    return s("path", { class: `edge${node.snapshot.ancestor ? " line" : ""}`, d: bend });
  });
  const nodes = [...placed.values()].map((node) => {
    const { snapshot, number: n } = node;
    const text = `Snapshot ${n}, ${operationText(snapshot)}, ${snapshot.operation}: ${snapshotState(snapshot)}`;
    const kind = `node ${snapshot.ancestor ? "line" : "aside"}${snapshot.expired ? " expired" : ""}${snapshot.current ? " current" : ""}`;
    return s("g", { "data-snapshot": n, "data-state": snapshotState(snapshot) }, s("title", null, text),
      snapshot.current ? s("circle", { class: "ring", cx: x(node.column), cy: y(node.lane), r: 15 }) : null,
      nodeShape(x(node.column), y(node.lane), 11, kind, snapshot.was_current === false),
      s("text", { class: `node-text ${snapshot.ancestor && !snapshot.expired ? "on" : ""}`, x: x(node.column), y: y(node.lane) + 4 }, String(n)),
      s("text", { class: "under", x: x(node.column), y: y(node.lane) + 28 }, operationText(snapshot)));
  });
  const pointers = columns.map((column, i) => {
    if (column.missing) return s("text", { class: "under", x: x(i), y: pointerY }, "gone");
    if (!column.version) return null;
    const at = placed.get(column.version.snapshot);
    const changed = changeText(column);
    return s("g", { "data-version": column.index, "data-back": column.back ? "true" : null },
      s("title", null, [`Commit ${column.index}`, at ? `readers get snapshot ${at.number}` : "the table is empty", column.back && "it went back", ...changed.map((c) => (c.includes("expired") ? c : `new ${c}`))].filter(Boolean).join(", ")),
      column.back ? s("rect", { class: "back", x: x(i) - 20, y: pointerY - 14, width: 40, height: 20, rx: 4 }) : null,
      s("text", { class: `pointer${column.back ? " went-back" : ""}`, x: x(i), y: pointerY }, `${column.back ? "↩ " : ""}${at ? at.number : "–"}`),
      changed.map((c, n) => s("text", { class: "under changed", x: x(i), y: pointerY + 17 + (begins[i] + n) * 12 }, c)));
  });
  const backs = columns.filter((c) => c.back).length;
  const summary = `${columns.filter((c) => c.version).length} commits and ${placed.size} snapshots. The table went back ${backs === 1 ? "once" : `${backs} times`}. The same is in the table below.`;
  return h("div", { class: "scroll figure", tabindex: "0", role: "region", "aria-label": "Snapshots and commits" },
    s("svg", { class: "history", width, height: height + 12, viewBox: `0 0 ${width} ${height + 12}`, role: "img", "aria-label": summary },
      s("text", { class: "side", x: 10, y: top + 4 }, "Snapshots"),
      s("line", { class: "rule", x1: 0, x2: width, y1: pointerY - 22, y2: pointerY - 22 }),
      s("text", { class: "side", x: 10, y: pointerY }, "Readers get"),
      columns.some((c) => changeText(c).length) ? s("text", { class: "side", x: 10, y: pointerY + 17 }, "Changed") : null,
      edges, nodes, pointers));
}

function snapshotTable({ placed }, found) {
  const specs = found.specs.length > 1;
  const nodes = [...placed.values()];
  const unknown = (value) => (value === null || value === undefined ? h("span", { class: "quiet", title: "The snapshot has been expired, or its files are gone" }, "unknown") : count(value));
  return table("Snapshots", [{ name: "Snapshot", class: "num" }, "Operation", "Kind", { name: "Built on", class: "num" }, "State", { name: "Files", class: "num" }, { name: "Added", class: "num" }, { name: "Removed", class: "num" }, { name: "Rows", class: "num" }, { name: "Schema", class: "num" }, specs ? "Files by partition spec" : null].filter(Boolean), nodes.map(({ snapshot, number: n, parent }) =>
    h("tr", { "data-snapshot-row": n }, h("th", { scope: "row", class: "num" }, n), cell(operationText(snapshot), snapshot.marks["failure-lab.taken-back"] ? h("small", null, decisionsText(snapshot.marks["failure-lab.taken-back"])) : null), cell(snapshot.operation),
      number(parent ? parent.number : snapshot.parent ? "gone" : "–"), cell(snapshotState(snapshot)), number(unknown(snapshot.files)), number(unknown(snapshot.added)), number(unknown(snapshot.removed)), number(unknown(snapshot.rows)), number(snapshot.schema),
      specs ? cell(snapshot.files_by_spec ? Object.entries(snapshot.files_by_spec).map(([spec, files]) => `spec ${spec}: ${files}`).join(", ") || "none" : "unknown") : null)), { cards: true });
}

function parsed(text) {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function decisionsText(mark) {
  const decided = parsed(mark);
  if (!decided || typeof decided !== "object") return String(mark);
  return [...groupBy(Object.entries(decided), ([, what]) => String(what))].map(([what, entries]) => `${words(what)}: ${entries.map(([op]) => op).join(", ")}`).join("; ");
}

// ---------------------------------------------------------------- Columns, partitions, memory

function tableShape(found) {
  const { schemas, specs } = found;
  if (schemas.length < 2 && specs.length < 2) return null;
  const ids = [...new Set(schemas.flatMap((schema) => schema.columns.map((c) => c.id)))].sort((a, b) => a - b);
  const names = new Map(schemas.flatMap((schema) => schema.columns.map((c) => [c.id, c.name])));
  const text = (c) => `${c.name} ${c.type}${c.required ? ", required" : ""}`;
  return section("Columns and partitions",
    schemas.length > 1 ? [
      h("p", null, "Files refer to a column by its number. A name is only valid within one schema, so the same name in two rows is two different things."),
      table("Columns by number, in each schema", [{ name: "Number", class: "num" }, ...schemas.map((schema) => `Schema ${schema.id}${schema.id === found.schema ? ", current" : ""}`)], ids.map((id) => {
        let before = null;
        return h("tr", { "data-column": id }, h("th", { scope: "row", class: "num" }, id), schemas.map((schema, i) => {
          const column = schema.columns.find((c) => c.id === id);
          const now = column ? text(column) : null;
          const changed = i > 0 && now !== before;
          before = now;
          return h("td", { class: changed ? "changed-cell" : null }, now ?? h("span", { class: "quiet" }, "not there"), changed ? h("small", null, now === null ? "removed" : "new or changed") : null);
        }));
      }), { class: "columns-by-number" })] : null,
    specs.length > 1 ? table("Partition specifications", [{ name: "Spec", class: "num" }, "Partitioned by"], specs.map((spec) =>
      h("tr", null, h("th", { scope: "row", class: "num" }, spec.id), cell(spec.fields.map((f) => `${f.name} (${f.how} of column ${f.column}, ${names.get(f.column) ?? "removed"})`).join(", ") || "nothing", spec.id === found.spec ? h("small", null, "used for new files") : h("small", null, "older files keep it")))), { showCaption: true }) : null);
}

function tableMemory(found) {
  const entries = Object.entries(found.properties);
  const decisions = found.snapshots.filter((snapshot) => snapshot.marks["failure-lab.taken-back"]);
  const through = found.snapshots.filter((snapshot) => snapshot.marks["failure-lab.done-through"]).at(-1);
  if (!entries.length && !decisions.length && !through) return null;
  const value = (text) => {
    const entry = parsed(text);
    return entry && typeof entry === "object" ? Object.entries(entry).filter(([name]) => name !== "snapshot").map(([name, v]) => `${words(name)} ${v}`).join(", ") : text;
  };
  return section("What the table remembers",
    decisions.length ? h("ul", { id: "decisions" }, decisions.map((snapshot) => h("li", null, h("b", null, "Decided with the rollback: "), decisionsText(snapshot.marks["failure-lab.taken-back"])))) : null,
    through ? h("p", null, `The last mark in a snapshot says that everything up to ${through.marks["failure-lab.done-through"]} is done.`) : null,
    entries.length ? h("details", { open: entries.length < 12 }, h("summary", null, plural(entries.length, "property", "properties")),
      table("Properties of the table", ["Property", "Value"], entries.map(([name, text]) => h("tr", null, rowHead(h("code", null, name)), cell(value(text)))))) : null);
}

// ---------------------------------------------------------------- Files

const STORAGE = [
  ["current", "needed by the current snapshot"],
  ["history", "only needed by older snapshots"],
  ["unreferenced", "nobody refers to them"],
  ["missing", "referred to, and gone"],
];
const FILE_KINDS = { data: "Data files", manifest: "Manifests", "manifest-list": "Manifest lists", metadata: "Versions of the metadata", other: "Other files" };

function storageTable(detail, found) {
  const moments = detail.looks.filter((l) => l.storage.data).map((l) => [`Data files, ${l.at}`, l.storage.data]);
  const last = found ? Object.entries(found.storage).map(([kind, counts]) => [`${FILE_KINDS[kind]}, at the end`, counts]) : [];
  const rows = [...moments, ...last];
  if (!rows.length) return note("none", "The files were not counted in this run.");
  const largest = Math.max(1, ...rows.map(([, counts]) => STORAGE.reduce((sum, [name]) => sum + counts[name], 0)));
  return [
    h("ul", { class: "legend" }, STORAGE.map(([name, text]) => h("li", null, h("span", { class: `swatch ${name}`, "aria-hidden": "true" }), h("span", null, h("b", null, name), ` ${text}`)))),
    table("Files by what still refers to them", ["Files", { name: "Share", class: "wide" }, ...STORAGE.map(([name]) => ({ name: words(name)[0].toUpperCase() + name.slice(1), class: "num" }))], rows.map(([label, counts]) =>
      h("tr", null, rowHead(label),
        h("td", { class: "wide" }, h("span", { class: "stack", "aria-hidden": "true" }, STORAGE.map(([name]) => (counts[name] ? h("span", { class: `swatch ${name}`, style: { width: `${(100 * counts[name]) / largest}%` }, title: `${counts[name]} ${name}` }) : null)))),
        STORAGE.map(([name]) => h("td", { class: `num${name === "missing" && counts.missing ? " diff" : ""}` }, count(counts[name]))))), { class: "storage" }),
  ];
}

// ---------------------------------------------------------------- Steps

const LAKE_STEPS = {
  started: ["none", "▸", "started"],
  finished: ["none", "■", "finished"],
  planned: ["none", "·", "planned"],
  confirmed: ["good", "✓", "the catalog has confirmed"],
  done: ["good", "✓", "done"],
  struck: ["bad", "✕", "struck"],
  resumed: ["warn", "▸", "goes on"],
  conflict: ["warn", "!", "refused by the catalog"],
  refused: ["warn", "!", "refused by the catalog"],
  unknown: ["warn", "?", "does not know"],
  undecided: ["warn", "?", "cannot know, and does nothing"],
  rejected: ["warn", "⊘", "rejects its operation"],
  deferred: ["warn", "‖", "deletes nothing"],
  fence: ["none", "▮", "builds a fence"],
  expired: ["none", "◐", "expires snapshots"],
  "would expire": ["none", "…", "would expire snapshots"],
  deletes: ["none", "−", "removes its own file"],
  ended: ["none", "■", "ended"],
};
const HOW = { freeze: "stopped with SIGSTOP", kill: "killed with SIGKILL", committed: "", "already there": "it was there already" };
const ORDINARY = new Set(["started", "finished", "planned", "confirmed", "deletes"]);
const shortOperation = (id) => id.replace(/^op-0*/, "op ");

// Operations that ended in the same way, one after the other, are one step.
function together(steps) {
  const found = [];
  for (const step of steps) {
    const last = found.at(-1);
    const same = last && step.step === "done" && ["step", "writer", "attempt", "how"].every((name) => last[name] === step[name]);
    if (same) last.until = step.operation;
    else found.push({ ...step });
  }
  return found;
}

function stepLanes(detail) {
  const writers = [...new Set(detail.steps.map((step) => step.writer))];
  const start = Date.parse(detail.steps[0].at);
  const notable = together(detail.steps.filter((step) => !ORDINARY.has(step.step)));
  const describe = (step) => {
    const [tone, symbol, text] = LAKE_STEPS[step.step] ?? ["none", "·", words(step.step)];
    const at = step.point ? `at “${words(step.point)}”` : null;
    const reason = step.reason ?? (step.how && (HOW[step.how] ?? words(step.how)));
    return h("div", { class: "step-cell", "data-step": step.step },
      h("span", { class: `step ${tone}` }, h("i", { "aria-hidden": "true" }, symbol), h("span", null, [step.operation && shortOperation(step.operation), step.until && `to ${shortOperation(step.until)}`, text, at].filter(Boolean).join(" "), step.attempt > 1 ? h("span", { class: "quiet" }, `, attempt ${step.attempt}`) : null)),
      reason ? h("small", null, reason) : null);
  };
  const lanes = (steps, caption) => table(caption, [{ name: "After", class: "num" }, ...writers], steps.map((step) =>
    h("tr", { class: step.step === "struck" ? "bad" : null }, h("th", { scope: "row", class: "num" }, seconds((Date.parse(step.at) - start) / 1000)), writers.map((w) => cell(w === step.writer ? describe(step) : null)))), { class: "lanes" });
  const ends = detail.attempts.filter((a) => a.exit_code !== undefined);
  return [
    ends.length ? h("p", { class: "quiet" }, "Processes, in the order in which they ended: ", ends.map((a) => `${a.writer}${a.attempt > 1 ? ` (attempt ${a.attempt})` : ""} ${a.exit_code === -9 ? "killed" : `exit code ${a.exit_code}`}`).join(", "), ".") : null,
    lanes(notable, "Steps that say something, by process"),
    h("details", null, h("summary", null, `All ${count(detail.steps.length)} steps`), lanes(detail.steps, "All steps, by process")),
  ];
}

// ---------------------------------------------------------------- What only some families record

const FACT_NAMES = { said: "What it said", deleted: "Deleted by the maintenance", damage: "Damage", exit_codes: "Exit codes", steps: "Steps of the owner", untrue: "Statements that are not true", facts: "Checked afterwards", ids: "Current schema and partitions" };

function otherFacts(detail) {
  const found = Object.entries(detail.facts).filter(([name]) => FACT_NAMES[name]);
  return found.length ? section("Also recorded", facts(found.map(([name, value]) => [FACT_NAMES[name], anyValue(value)]))) : null;
}

function anyValue(value) {
  if (value === null || value === undefined) return "not recorded";
  if (value === true || value === false) return value ? badge("good", "✓", "yes") : badge("bad", "≠", "no");
  if (Array.isArray(value)) return value.length ? h("ul", null, value.slice(0, 20).map((v) => h("li", null, anyValue(v))), value.length > 20 ? h("li", null, `and ${value.length - 20} more`) : null) : "none";
  if (typeof value === "object") {
    const entries = Object.entries(value);
    if (!entries.length) return "nothing";
    if (entries.every(([, v]) => v === null || typeof v !== "object")) {
      // Many operations with the same answer are one line.
      const same = [...groupBy(entries, ([, v]) => `${v}`)].filter(([, group]) => group.length > 2);
      if (same.length && entries.length > 4) return [...groupBy(entries, ([, v]) => `${v ?? "none"}`)].map(([v, group]) => `${words(v)}: ${group.map(([name]) => name).join(", ")}`).join("; ");
    }
    return h("ul", { class: "plain" }, entries.map(([name, v]) => h("li", null, `${words(name)}: `, anyValue(v))));
  }
  return typeof value === "number" ? count(value) : String(value);
}

Object.assign(VIEWS, { lakehouse: ["Outcomes", lakehouse], "lake-run": ["One run", lakeRun] });
const LAKE_VIEWS = new Set(["lakehouse", "lake-run"]);
