// Building blocks. Everything that is shown comes from the report, and enters the page as text.
"use strict";

const REPORT = window.FAILURE_LAB_REPORT;
// In the order of the cases: incident, variant, data, strategy. It does not depend on when a run was
// made, so views follow it, and only those that are about time sort by time.
const RUNS = REPORT?.runs ?? [];
const runById = new Map(RUNS.map((run) => [run.run_id, run]));

function h(tag, attributes, ...children) {
  const element = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes ?? {})) {
    if (value === null || value === undefined || value === false) continue;
    if (name.startsWith("on")) element.addEventListener(name.slice(2), value);
    else if (name === "style") {
      for (const [property, v] of Object.entries(value)) element.style.setProperty(property, v);
    } else element.setAttribute(name, value === true ? "" : value);
  }
  element.append(...children.flat(3).filter((c) => c !== null && c !== undefined && c !== false));
  return element;
}

// Routes: everything that a page shows follows from its address, so any page can be linked to.
function route() {
  const [path, query] = location.hash.replace(/^#\/?/, "").split("?");
  return { view: path || "overview", params: new URLSearchParams(query ?? "") };
}

function address(view, params = {}) {
  const kept = Object.entries(params).filter(([, v]) => v !== null && v !== undefined && v !== "");
  const query = new URLSearchParams(kept).toString();
  return `#/${view}${query ? `?${query}` : ""}`;
}

const link = (view, params, ...children) => h("a", { href: address(view, params) }, ...children);

// Formats
const money = (cents) =>
  cents === null || cents === undefined
    ? "–"
    : (cents / 100).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const count = (n) => (n === null || n === undefined ? "–" : n.toLocaleString("en-US"));
const plural = (n, one, many = `${one}s`) => `${count(n)} ${n === 1 ? one : many}`;
const words = (text) => String(text ?? "–").replaceAll("_", " ");
const shortId = (id) => id.split("-").at(-1);

function seconds(value) {
  if (value === null || value === undefined) return "–";
  if (value < 1) return `${Math.round(value * 1000)} ms`;
  return `${value.toFixed(1)} s`;
}

function when(iso) {
  if (!iso) return "unknown";
  return `${iso.slice(0, 10)} ${iso.slice(11, 19)} UTC`;
}

function datasetText(dataset) {
  if (!dataset || !dataset.source) return "unknown data";
  if (dataset.source === "fixture") return "hand-written data";
  return `seed ${dataset.seed}, ${count(dataset.orders)} orders, ${dataset.batches} batches`;
}

// What a state is worth, in one glyph: equal to the truth, equal to an earlier truth, or neither.
const STATES = {
  current: { glyph: "=", tone: "good", text: "correct and current" },
  behind: { glyph: "−", tone: "warn", text: "correct, but old" },
  wrong: { glyph: "≠", tone: "bad", text: "wrong: a state that never existed" },
  unknown: { glyph: "?", tone: "none", text: "not evaluated" },
};

function glyph(state, title, text) {
  const { glyph: symbol, tone, text: meaning } = STATES[state];
  return h(
    "span",
    { class: `glyph ${tone}`, role: "img", "aria-label": title ?? meaning, title: title ?? meaning },
    text ?? symbol,
  );
}

function viewState(view) {
  if (!view.consistent) return "wrong";
  return view.behind ? "behind" : "current";
}

function viewText(view) {
  const state = viewState(view);
  if (state === "behind") return `correct, but ${plural(view.behind, "delivery", "deliveries")} old`;
  return STATES[state].text;
}

const viewGlyph = (view) =>
  glyph(viewState(view), `${view.label}: ${viewText(view)}`, view.consistent && view.behind ? `−${view.behind}` : null);

// What consumers could see after each attempt, in order.
function strip(run) {
  if (!run.views.length) return h("span", { class: "quiet" }, "not observed");
  return h("span", { class: "strip" }, run.views.map(viewGlyph));
}

function finalState(run) {
  if (run.integrity === "conformant") return badge("good", "=", "correct");
  if (run.integrity === "violated") return badge("bad", "≠", "wrong");
  return badge("none", "?", "not evaluated");
}

const badge = (tone, symbol, text, title) =>
  h("span", { class: `badge ${tone}`, title }, h("i", { "aria-hidden": "true" }, symbol), text);

const STATUS = {
  succeeded: ["good", "✓", "finished"],
  failed: ["bad", "✕", "stopped"],
  running: ["none", "▸", "running"],
  waiting: ["none", "◷", "waiting"],
  interrupted: ["warn", "!", "interrupted"],
  unreadable: ["warn", "!", "unreadable"],
};
const status = (run) => badge(...STATUS[run.status]);

const DATA = {
  available: null,
  removed: "Its tables were removed by the retention command. The verdict and the journal remain.",
  absent: "Its final tables were never saved.",
};

const strategyKey = (name) => h("span", { class: `key ${name}` }, name ?? "unknown");

const COMPLETE = new Set(["conformant", "violated"]);
const isJudged = (run) => COMPLETE.has(run.integrity);

// On narrow screens, ``cards`` shows every row as a block of its own, with the name of the column at
// each value. ``stacked`` puts the name of the row above its cells, so that they stay side by side.
function table(caption, columns, rows, options = {}) {
  const lay = options.cards ? "cards" : options.stacked ? "stacked" : null;
  if (lay) keepRoles(columns, rows.flat(2));
  return h(
    "div",
    { class: `scroll${lay ? ` of-${lay}` : ""}`, tabindex: "0", role: "region", "aria-label": caption },
    h(
      "table",
      { class: [options.class, lay].filter(Boolean).join(" ") || null, role: lay && "table", style: { "--columns": columns.length - 1 } },
      h("caption", { class: options.showCaption ? null : "hidden" }, caption),
      h("thead", null, h("tr", null, columns.map((c) => h("th", { scope: "col", class: c.class }, c.name ?? c)))),
      h("tbody", null, rows),
    ),
  );
}

// A table that is laid out as blocks is no longer announced as a table, unless it says so.
function keepRoles(columns, rows) {
  const names = columns.map((c) => c.label ?? (typeof c === "string" ? c : typeof c.name === "string" ? c.name : ""));
  for (const row of rows) {
    if (row.classList.contains("raw")) continue;
    row.setAttribute("role", "row");
    [...row.children].forEach((item, i) => {
      item.setAttribute("role", item.tagName === "TH" ? "rowheader" : "cell");
      if (names[i]) item.dataset.label = names[i];
    });
  }
}

const cell = (...children) => h("td", null, ...children);
const number = (...children) => h("td", { class: "num" }, ...children);
const rowHead = (...children) => h("th", { scope: "row" }, ...children);

function facts(entries) {
  return h(
    "dl",
    { class: "facts" },
    entries.filter(Boolean).map(([name, ...value]) => h("div", null, h("dt", null, name), h("dd", null, ...value))),
  );
}

const note = (tone, ...children) => h("p", { class: `note ${tone}` }, ...children);
const section = (title, ...children) => h("section", null, h("h2", null, title), ...children);

// ---------------------------------------------------------------- Laboratories

// What this report has of each laboratory, as report.py has counted it. None of them needs another
// one to be there, and an absent one says nothing about the rest.
const LABS = REPORT?.laboratories ?? {};
const labHas = (id) => ["with_result", "without_result", "unreadable", "races"].some((what) => LABS[id]?.[what]);

const LAB_GUIDES = {
  batch: { name: "Batch", view: "runs", needs: "They need neither Docker nor any further package.", commands: ["uv run failure-lab compare partial-write"] },
  streaming: {
    name: "Streaming", view: "streaming", needs: "They need Docker, and real PostgreSQL, Debezium and Kafka.",
    commands: ["uv sync --extra streaming", "uv run --extra streaming failure-lab streaming up", "uv run --extra streaming failure-lab streaming evaluate"],
  },
  lakehouse: {
    name: "Lakehouse", view: "lakehouse", needs: "They need PyIceberg. Some of them work without Docker, and all of them with a PostgreSQL in Docker as the catalog.",
    commands: ["uv sync --extra lakehouse", "", "# some, without Docker", "uv run --extra lakehouse failure-lab lakehouse compare interrupted-commit --catalog sqlite", "",
      "# all", "uv run --extra lakehouse failure-lab lakehouse up", "uv run --extra lakehouse failure-lab lakehouse evaluate", "uv run --extra lakehouse failure-lab lakehouse trial all", ""],
  },
};
const howToRun = ({ commands }) => h("pre", null, [...commands, "uv run failure-lab report"].join("\n"));

// Runs that cannot be shown. Without this, they would look like runs that nobody made.
function leftOut(id) {
  const { without_result: open, unreadable } = LABS[id];
  return [
    open && `${plural(open, "run")} ${open === 1 ? "has" : "have"} no result: still running, interrupted, or failed.`,
    unreadable && `${plural(unreadable, "result")} cannot be read: damaged, or from another version of the lab.`,
  ].filter(Boolean).join(" ");
}

function leftOutNote(id) {
  const text = leftOut(id);
  return text ? note("warn", h("span", { id: "left-out" }, `${text} `), LABS[id].with_result ? "They are not counted below." : "Nothing is claimed about the data.") : null;
}

// A view of a laboratory without a run that could be shown in it.
function emptyLab(id, title) {
  const guide = LAB_GUIDES[id];
  const others = Object.keys(LAB_GUIDES).filter((other) => other !== id && labHas(other));
  const races = LABS[id]?.races;
  return [
    h("h1", null, title),
    labHas(id)
      ? [leftOutNote(id), races ? note("none", `This report has ${plural(races, "race")} of this laboratory, and no single run. `, link(guide.view, { id: "contention" }, "Show the races")) : null]
      : note("none", `This report has no ${id} runs${LABS[id]?.included === false ? ", because it was made without them" : ""}${others.length ? "" : ", and no runs of any other laboratory"}.`),
    others.length ? h("p", { id: "others" }, "It has runs of: ", others.map((other, i) => [i ? ", " : "", link(LAB_GUIDES[other].view, {}, LAB_GUIDES[other].name)])) : null,
    h("p", null, `${guide.needs} Run them, then make the report again:`), howToRun(guide),
  ];
}

function emptyReport(title) {
  return [
    h("h1", null, title),
    note("none", "There are no runs in this report. Run an experiment of any laboratory, then make the report again. None of them needs another one."),
    Object.values(LAB_GUIDES).map((guide) => section(guide.name, h("p", null, guide.needs), howToRun(guide))),
  ];
}

function select(id, label, options, value, onchange) {
  return h(
    "div",
    { class: "field" },
    h("label", { for: id }, label),
    h(
      "select",
      { id, onchange: (event) => onchange(event.target.value) },
      options.map((option) =>
        option.options
          ? h("optgroup", { label: option.label }, option.options.map((o) => choice(o, value)))
          : choice(option, value),
      ),
    ),
  );
}

function choice(option, value) {
  const [key, text] = Array.isArray(option) ? option : [option, option];
  return h("option", { value: key, selected: key === value }, text);
}

function input(id, label, type, value, oninput) {
  return h(
    "div",
    { class: "field" },
    h("label", { for: id }, label),
    h("input", { id, type, value, oninput: (event) => oninput(event.target.value) }),
  );
}

// The case in words. The exact configuration is one hover away, and written out on the run's own page.
function shortLabel(run) {
  const { source, seed, orders, batches } = run.dataset;
  if (source === "fixture") return `${run.title}, hand-written data`;
  if (!source) return run.title;
  return [run.title, seed !== 42 && `seed ${seed}`, orders !== 20 && `${count(orders)} orders`, batches !== 5 && `${batches} batches`].filter(Boolean).join(", ");
}

// If two cases would get the same name, both are given with their exact configuration.
const casesByLabel = groupBy(RUNS, shortLabel);
function caseLabel(run) {
  const label = shortLabel(run);
  const namesakes = new Set(casesByLabel.get(label)?.map((r) => r.comparison_id).filter(Boolean));
  return namesakes.size > 1 ? `${label} (${run.case})` : label;
}
const caseName = (run) => h("span", { title: run.case }, caseLabel(run));

const incidentName = (id) => REPORT.incidents.find((i) => i.id === id)?.name;
// By time, for the lists that are about time. Runs of the same second keep the order of their cases.
const newest = (runs) => [...runs].sort((a, b) => (b.created_at ?? "").localeCompare(a.created_at ?? "", "en"));

// One run for each case and strategy: the last one with a result or, without any, the last one.
function latestOfEach(runs) {
  const latest = new Map();
  for (const run of runs) {
    const key = `${run.comparison_id ?? run.run_id}/${run.strategy}`;
    if (isJudged(run) || !isJudged(latest.get(key) ?? run)) latest.set(key, run);
  }
  return [...latest.values()];
}

function groupBy(items, key) {
  const groups = new Map();
  for (const item of items) {
    const k = key(item);
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k).push(item);
  }
  return groups;
}

// Details are loaded one run at a time. A script works from a local file, where fetch does not.
const pending = new Map();
function loadRun(id) {
  if (!pending.has(id)) {
    pending.set(
      id,
      new Promise((resolve, reject) => {
        const found = () => window.FAILURE_LAB_RUN?.[id];
        if (found()) return resolve(found());
        const script = h("script", { src: `data/runs/${encodeURIComponent(id)}.js` });
        script.addEventListener("load", () => (found() ? resolve(found()) : reject(new Error(id))));
        script.addEventListener("error", () => reject(new Error(id)));
        document.head.append(script);
      }),
    );
  }
  return pending.get(id);
}

// A chooser for the views that show one run. The preferred default is the one that says most.
function runPicker(view, current, extra = {}) {
  const groups = [...groupBy(RUNS, (r) => r.incident ?? "No incident")];
  const options = groups.map(([incident, runs]) => ({
    label: incidentName(incident) ? `${incident} ${incidentName(incident)}` : incident,
    options: runs.map((r) => [r.run_id, `${caseLabel(r)}: ${r.strategy ?? "unknown"} (${shortId(r.run_id)})`]),
  }));
  return h(
    "div",
    { class: "filters" },
    select("run", "Run", options, current, (run) => (location.hash = address(view, { ...extra, run }))),
  );
}

function chosenRun(params) {
  if (params.has("run")) return runById.get(params.get("run")) ?? null;
  const latest = latestOfEach(RUNS);
  return latest.find((r) => r.silent && r.attempts > 1) ?? latest.find(isJudged) ?? latest[0] ?? null;
}

function runHeader(run) {
  return h(
    "div",
    { class: "run-head" },
    h("p", null, run.incident ? link("incidents", { id: run.incident }, run.incident) : "No incident", " · ", h("b", null, caseLabel(run)), " · ", strategyKey(run.strategy)),
    h("p", { class: "mono quiet small" }, run.run_id, h("br"), run.case),
    h("p", { class: "row" }, status(run), finalState(run), strip(run)),
    run.data !== "available" && isJudged(run) ? note("warn", DATA[run.data]) : null,
    isJudged(run) ? null : note("warn", unfinishedText(run)),
  );
}

function unfinishedText(run) {
  const reasons = {
    running: "This run was in progress when the report was made. What follows is a snapshot, not a result.",
    waiting: "This run waits for its clock or for a supervisor. What follows is a snapshot, not a result.",
    interrupted: "This run was interrupted and never resumed. There is no result, only what happened until then.",
    unreadable: "The files of this run are damaged. Nothing can be concluded from it.",
    failed: "This run failed in a way that the experiment did not ask for, so its data was not judged.",
  };
  return reasons[run.status] ?? "This run was not judged.";
}

function navigation(run) {
  return h(
    "p",
    { class: "row links" },
    link("timeline", { run: run.run_id }, "Timeline"),
    link("data", { run: run.run_id }, "Data state"),
    run.comparison_id ? link("compare", { c: run.comparison_id }, "Compare strategies") : null,
  );
}
