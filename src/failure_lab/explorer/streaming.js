// The two views of the streaming lab. Like the others, they draw what the evidence says.
"use strict";

const STREAMING = window.FAILURE_LAB_STREAMING;
const STREAM_RUNS = STREAMING?.runs ?? [];
const streamRunById = new Map(STREAM_RUNS.map((run) => [run.id, run]));

// The best result is one that was right all the time. Being right at the end is a weaker one.
const STREAM_OUTCOMES = {
  right: ["=", "good", "Right at the end, and never showed a state that the source did not have"],
  impossible: ["≈", "serious", "Right at the end, but showed states that the source never had"],
  unproven: ["!", "warn", "Stopped short and said so: something is missing or contradictory"],
  wrong: ["≠", "bad", "Wrong at the end, while it reported success"],
};

function streamOutcome(run) {
  if (run.outcome !== "right") return run.outcome;
  return run.views.never_in_source ? "impossible" : "right";
}

const LOOKS = {
  source: ["=", "good", "a state that the source had"],
  never_in_source: ["≈", "serious", "whole transactions, in a state that the source never had"],
  torn: ["½", "warn", "a part of a source transaction without the rest"],
  wrong: ["≠", "bad", "an effect lost or repeated"],
};

// The most serious thing that is known about one look at the sink.
const look = (found) => ["wrong", "torn", "never_in_source"].find((f) => found.includes(f)) ?? "source";

function streamGlyph([symbol, tone, text], label, href) {
  const name = `${label}: ${text}`;
  return h(href ? "a" : "span", { class: `glyph ${tone}`, href, role: href ? null : "img", title: name, "aria-label": name }, symbol);
}

const outcomeBadge = (run) => {
  const [symbol, tone, text] = STREAM_OUTCOMES[streamOutcome(run)];
  return badge(tone === "serious" ? "warn" : tone, symbol, text);
};

// Without the colors of the batch strategies: "resilient" is one strategy there, and another here.
const streamName = (name) => h("span", { class: "part" }, name);

const isDefault = (options) => options.seed === 42 && options.orders === 20 && options.group_size === 10 && !options.kill_group;

function optionsText(options) {
  return [`seed ${options.seed}`, `${options.orders} orders`, plural(options.group_size, "record") + " per group", options.kill_group && `interrupted at group ${options.kill_group}`].filter(Boolean).join(", ");
}

const caseText = (run) => `${STREAMING.cases[run.case].description}${isDefault(run.options) ? "" : ` (${optionsText(run.options)})`}`;

function noStreaming(title) {
  return [
    h("h1", null, title),
    note("none", "This report has no streaming runs. They need Docker, and real PostgreSQL, Debezium and Kafka. Run them, then make the report again:"),
    h("pre", null, "uv sync --extra streaming\nuv run --extra streaming failure-lab streaming up\nuv run --extra streaming failure-lab streaming evaluate\nuv run failure-lab report"),
  ];
}

// ---------------------------------------------------------------- All runs

function streaming(params) {
  const title = "Zero lag, exit code 0. Is the data right?";
  if (!STREAM_RUNS.length) return noStreaming(title);
  const calm = STREAM_RUNS.filter((r) => r.reported_success && r.lag === 0);
  const wrong = calm.filter((r) => r.outcome === "wrong");
  const names = Object.keys(STREAMING.strategies).filter((s) => STREAM_RUNS.some((r) => r.strategy === s));
  // The documented experiments. Runs with other data or settings are shown apart, as in batch.
  const documented = STREAM_RUNS.filter((r) => isDefault(r.options));
  const regular = documented.length ? documented : STREAM_RUNS;
  const others = STREAM_RUNS.filter((r) => !regular.includes(r));
  const main = names.filter((s) => STREAMING.main_strategies.includes(s));
  const variants = names.filter((s) => !main.includes(s) && regular.some((r) => r.strategy === s));
  const refuted = STREAM_RUNS.filter((r) => !r.hypothesis.held);
  const versions = STREAMING.versions;
  return [
    h("h1", null, title),
    h("p", { class: "lead" }, "PostgreSQL, Debezium and Kafka carry the changes of a small store to a DuckDB sink. Consumers are killed, offsets are moved, and Debezium is made to send changes again or to repeat its snapshot. Every consumer of a case reads the same records."),
    h("p", { class: "lead", id: "stream-silent" }, h("b", null, `${wrong.length} of ${STREAM_RUNS.length}`), ` runs reported success with no lag, and left wrong data.`),
    section("Outcome of every run",
      h("ul", { class: "legend" }, Object.values(STREAM_OUTCOMES).map(([symbol, tone, text]) => h("li", null, h("span", { class: `glyph ${tone}`, "aria-hidden": "true" }, symbol), text))),
      outcomeTable("Outcomes by case and strategy", regular, main),
      variants.length ? [h("h3", null, "Two variants, where rows are deleted"), outcomeTable("Outcomes of the variants", regular.filter((r) => variants.includes(r.strategy)), variants)] : null,
      h("dl", { class: "strategies" }, names.map((s) => h("div", null, h("dt", null, streamName(s)), h("dd", null, STREAMING.strategies[s]))))),
    others.length ? section(`Additional cases, with other data or settings (${others.length} runs)`, outcomeTable("Outcomes of additional cases", others, names.filter((n) => others.some((r) => r.strategy === n)))) : null,
    streamIncidents(params),
    section(`Who noticed the ${STREAM_RUNS.filter((r) => r.integrity === "violated").length} wrong or incomplete results`,
      h("p", null, "The consumer itself, checks that look at the sink alone, or a comparison with PostgreSQL at the same position of its log. The reference of the lab takes no part in any of them."),
      noticedTable(STREAM_RUNS.filter((r) => r.integrity === "violated"))),
    refuted.length ? section(`Refuted hypotheses (${refuted.length})`,
      h("p", null, "They were written down before the first run, and stay as they were."),
      h("ul", { id: "stream-refuted" }, refuted.map((r) => h("li", null, h("a", { href: address("stream-run", { run: r.id }) }, `${caseText(r)}, ${r.strategy}`), `: expected ${r.hypothesis.outcome}, found ${r.outcome}`)))) : null,
    versions ? section("What ran", h("p", { class: "quiet" }, `PostgreSQL ${versions.postgres}, Debezium ${versions.debezium}, Kafka Connect ${versions.kafka_connect}, from these images: `, versions.images.flatMap((image, i) => [i ? ", " : "", h("code", null, image)]), "."),
      h("p", { class: "quiet", id: "stream-origin" }, `Recorded ${when(STREAMING.origin.first)} to ${when(STREAMING.origin.last)}, not live. Made by `, STREAMING.origin.code.flatMap((code, i) => [i ? "; " : "", codeText(code)]), ". One broker, one partitioned topic for each table, and one consumer for each run. Kafka Connect saves its positions every hour instead of every minute, which decides how much is sent again.")) : null,
  ];
}

function outcomeTable(caption, runs, strategies) {
  const byCase = [...groupBy(runs, (r) => `${r.case} ${JSON.stringify(r.options)}`).values()];
  const byIncident = [...groupBy(byCase, (group) => STREAMING.cases[group[0].case].incident)];
  const place = (group, strategy) => {
    const run = group.find((r) => r.strategy === strategy);
    const absent = STREAMING.cases[group[0].case].strategies.includes(strategy) ? "not run" : "n/a";
    return h("td", { "data-strategy": strategy, "data-outcome": run && streamOutcome(run) },
      run ? streamGlyph(STREAM_OUTCOMES[streamOutcome(run)], `${caseText(run)}, ${strategy}`, address("stream-run", { run: run.id })) : h("span", { class: "quiet" }, absent));
  };
  return table(caption, ["Case", ...strategies.map((s) => ({ name: streamName(s), label: s }))], byIncident.flatMap(([id, groups]) => [
    h("tr", { class: "question" }, h("th", { scope: "rowgroup", colspan: strategies.length + 1 }, id ? `${id} ${STREAMING.incidents.find((i) => i.id === id).name}` : "No fault injected")),
    ...groups.map((group) => h("tr", { "data-stream-case": group[0].case }, rowHead(caseText(group[0])), strategies.map((s) => place(group, s)))),
  ]), { class: "outcomes streams", stacked: true });
}

function noticedTable(runs) {
  const yes = (what) => (what ? h("span", { class: "dot accent", role: "img", "aria-label": "noticed" }, "●") : h("span", { class: "dot none", role: "img", "aria-label": "silent" }, "·"));
  return table("Who noticed", ["Case", "Strategy", "The consumer", "Checks of the sink", "Reconciliation", "By"], runs.map((r) =>
    h("tr", { "data-noticed": r.id }, rowHead(h("a", { href: address("stream-run", { run: r.id }) }, caseText(r))), cell(streamName(r.strategy)),
      cell(yes(r.noticed.consumer)), cell(yes(r.noticed.checks.length)), cell(yes(r.noticed.reconciliation.length)), cell(r.noticed.reconciliation.join(", ") || "–"))), { cards: true });
}

function streamIncidents(params) {
  const chosen = STREAMING.incidents.find((i) => i.id === params.get("id")) ?? STREAMING.incidents[0];
  return section("Incident catalog",
    h("nav", { class: "tabs", "aria-label": "Streaming incidents" }, STREAMING.incidents.map((i) =>
      h("a", { href: address("streaming", { id: i.id }), "aria-current": i === chosen ? "true" : null }, h("b", null, i.id), ` ${i.name}`))),
    h("article", { class: "incident" },
      h("p", { class: "lead" }, chosen.question),
      facts([
        ["Mechanism", chosen.mechanism],
        ["What was learned", chosen.learning],
        ["Reproduce", h("code", { class: "block" }, chosen.command)],
        ["Full account", h("code", null, chosen.document)],
      ])));
}

// ---------------------------------------------------------------- One run

function streamRun(params) {
  const title = "Streaming run";
  if (!STREAM_RUNS.length) return noStreaming(title);
  const run = params.has("run") ? streamRunById.get(params.get("run")) : STREAM_RUNS.find((r) => r.outcome === "wrong") ?? STREAM_RUNS[0];
  const groups = [...groupBy(STREAM_RUNS, (r) => STREAMING.cases[r.case].incident ?? "No fault")];
  const picker = h("div", { class: "filters" }, select("stream-run", "Run", groups.map(([label, runs]) => ({
    label, options: runs.map((r) => [r.id, `${caseText(r)}: ${r.strategy}`]),
  })), run?.id, (id) => (location.hash = address("stream-run", { run: id }))));
  if (!run) return [h("h1", null, title), picker, note("bad", "This report has no such run.")];
  const place = h("div", null, h("p", { class: "quiet" }, "Loading the evidence of this run…"));
  loadRun(run.id).then(
    (detail) => place.replaceChildren(...streamDetail(run, detail).flat(3).filter(Boolean)),
    () => place.replaceChildren(note("bad", "The evidence of this run is missing from the report.")),
  );
  return [h("h1", null, title), picker, place];
}

function streamDetail(run, detail) {
  const looks = detail.groups.filter((g) => g.found);
  const last = detail.attempts.at(-1);
  const observable = run.views.wrong !== null;
  return [
    h("div", { class: "run-head" },
      h("p", null, STREAMING.cases[run.case].incident ?? "No incident", " · ", h("b", null, caseText(run)), " · ", streamName(run.strategy)),
      h("p", { class: "quiet" }, STREAMING.strategies[run.strategy])),
    // Three questions that are easily taken for one.
    h("h2", { class: "hidden" }, "Three questions"),
    h("div", { class: "columns answers" },
      answer("Is anything left to read?", last.lag ? badge("warn", "!", `Yes, a lag of ${count(last.lag)}`) : badge("good", "✓", "No, the lag is 0")),
      answer("Does the consumer report success?", run.reported_success ? badge("good", "✓", "Yes, with exit code 0") : badge("warn", "!", `No, exit code ${last.exit_code}`)),
      answer("Is the data right?", outcomeBadge(run))),
    section("Attempts", detail.attempts.map((a, i) => streamAttempt(a, detail, i))),
    section("What the consumer did with the records", recordsTable(detail.records)),
    section("What a reader saw after each commit of the sink",
      h("ul", { class: "legend" }, Object.entries(LOOKS).filter(([name]) => looks.some((g) => look(g.found) === name)).map(([name, [symbol, tone, text]]) =>
        h("li", null, h("span", { class: `glyph ${tone}`, "aria-hidden": "true" }, symbol), name === "source" || observable ? text : "a state that the source never had"))),
      h("div", { class: "units", id: "looks" }, looks.map((g) => streamGlyph(LOOKS[look(g.found)], g.group ? `Attempt ${g.attempt}, group ${g.group}` : `Attempt ${g.attempt}, at the end`))),
      h("p", { class: "quiet small" }, `${count(run.views.never_in_source)} of ${count(run.views.observed)} states never existed in the source.`, observable ? "" : " After a snapshot, positions do not say which changes a state should contain, so lost effects and torn transactions are not told apart here.")),
    section("While the log was read",
      h("div", { class: "columns" },
        columnChart("Records not read yet", detail.groups.filter((g) => g.group), (g) => g.lag),
        detail.held_back.changes !== undefined ? columnChart("Changes held back, because their transaction is not complete", detail.groups.filter((g) => g.held), (g) => g.held.changes + g.held.rows) : null)),
    Object.keys(detail.unproven).length ? section("Why it does not claim to be complete", unprovenTable(detail.unproven)) : null,
    section("Compared with PostgreSQL", reconciliationTable(detail.reconciliation),
      Object.keys(detail.failed_checks).length ? [h("p", null, "Checks that look at the sink alone, and fail:"), h("ul", null, Object.entries(detail.failed_checks).map(([name, n]) => h("li", null, `${name} (${n})`)))] : h("p", null, "All checks that look at the sink alone pass.")),
    section("Compared with the reference of the lab",
      detail.divergence_counts.length
        ? table("Differences by relation", ["Relation", "Difference", { name: "Rows", class: "num" }], detail.divergence_counts.map((d) => h("tr", null, rowHead(d.relation), cell(words(d.kind)), number(count(d.count)))))
        : note("good", "Every row is right."),
      h("p", null, `Revenue ${money(detail.revenue_cents.observed)}, and it should be ${money(detail.revenue_cents.expected)}.`)),
    section("Groups of records", h("details", null, h("summary", null, `${count(detail.groups.length)} entries, from the journal`), groupTable(detail.groups))),
    section("Evidence", h("p", { class: "quiet" }, `The log was recorded ${when(detail.capture.captured_at)}, by `, codeText(detail.capture.code), "."), h("ul", { class: "evidence" }, detail.evidence.map((e) => h("li", null, h("code", null, e.path), h("code", { class: "quiet small" }, `sha256 ${e.sha256}`))))),
  ];
}

const answer = (question, value) => h("div", null, h("h3", null, question), h("p", null, value));

function endingOf(attempt) {
  if (attempt.exit_code === -9) return "killed with SIGKILL";
  if (attempt.exit_code === 0) return "ended by itself";
  return attempt.exit_code === 4 ? "ended, and said that it is not complete" : `stopped with exit code ${attempt.exit_code}`;
}

// One lane for each partition: from where to where it was read, and how far that was written.
function streamAttempt(attempt, detail) {
  return h("div", { class: "stream-attempt", "data-attempt": attempt.attempt },
    h("h3", null, `Attempt ${attempt.attempt}: ${endingOf(attempt)}, after ${seconds(attempt.seconds)}`),
    attempt.progress && attempt.progress !== "in step" ? note("bad", `Checked from outside: ${attempt.progress}.`) : null,
    table(`Partitions in attempt ${attempt.attempt}`, ["Partition", { name: "From the first to the last record", class: "wide" }, { name: "Began at", class: "num" }, { name: "Read to", class: "num" }, { name: "Written to", class: "num" }, { name: "Confirmed to", class: "num" }, { name: "End", class: "num" }],
      attempt.partitions.map((p) => {
        const percent = (n) => `${(100 * n) / Math.max(1, p.end)}%`;
        const part = (kind, from, to, text) => (to > from ? h("span", { class: `segment ${kind}`, style: { left: percent(from), width: percent(to - from) }, title: `${text}: offsets ${from} to ${to - 1}` }) : null);
        return h("tr", { class: p.written !== p.confirmed ? "uneven" : null, "data-partition": `${p.topic} ${p.partition}` }, rowHead(`${p.topic} ${p.partition}`),
          h("td", { class: "wide" }, h("span", { class: "lane", "aria-hidden": "true" }, part("before", 0, p.from, "Not read in this attempt"), part("read", p.from, p.read, "Read"), part("written", p.from, p.written, "Read and written"))),
          number(count(p.from)), number(count(p.read)), number(count(p.written)), number(count(p.confirmed)), number(count(p.end)));
      }), { class: "partitions" }));
}

const EFFECTS = {
  "written": "Written to the sink", "held": "Held until their transaction is complete", "tombstone": "Tombstones, without an effect",
  "known offset": "Skipped: this offset is in the sink already", "known change": "Skipped: another copy of a change that is known",
  "boundary": "BEGIN and END of transactions", "known BEGIN": "Copies of a BEGIN", "known END": "Copies of an END",
  "notice": "Notices about snapshots", "published transactions": "Source transactions that were published",
};
function recordsTable(records) {
  const rows = [
    ["In the topics that this strategy reads", records.in_log],
    ["Copies in the log, which Debezium sent again at new offsets", records.copies],
    ["Received", records.received],
    ["Received more than once, at the same offset", records.received_again],
    ["Deleted by Kafka before they were read", records.skipped],
    ...Object.entries(records.outcomes).map(([name, n]) => [EFFECTS[name] ?? words(name), n]),
  ];
  return table("Records", ["What", { name: "Number", class: "num" }], rows.map(([name, n]) => h("tr", null, rowHead(name), number(count(n)))));
}

function columnChart(title, groups, value) {
  if (!groups.length) return null;
  const highest = Math.max(1, ...groups.map(value));
  return h("figure", { class: "columns-chart" },
    h("figcaption", null, title, h("small", null, ` highest ${count(highest)}, last ${count(value(groups.at(-1)))}`)),
    h("div", { class: "plot", role: "img", "aria-label": `${title}: highest ${highest}, last ${value(groups.at(-1))}` },
      groups.map((g) => h("span", { class: `hit${g.steps.includes("fault-injected") ? " fault" : ""}`, title: `Attempt ${g.attempt}, group ${g.group}: ${count(value(g))}${g.steps.includes("fault-injected") ? ", killed here" : ""}` },
        h("span", { class: "column", style: { height: `${(100 * value(g)) / highest}%` } })))),
    h("p", { class: "quiet small" }, "One column for each group of records, in order.", groups.some((g) => g.steps.includes("fault-injected")) ? " The process was killed at the marked one." : ""));
}

function unprovenTable(unproven) {
  const text = (counts) => (counts ? Object.entries(counts).map(([name, n]) => `${name} ${n}`).join(", ") || "nothing" : "unknown, no END");
  return [
    unproven.transactions ? table("Transactions that were not published", ["Transaction", "Announced by END", "Received", "Why it waits"], unproven.transactions.map((t) =>
      h("tr", { "data-unproven": t.tx }, rowHead(t.tx), cell(text(t.expected)), cell(text(t.received)), cell(t.whole ? "Complete, but an earlier one is not" : "Records are missing"))), { showCaption: true }) : null,
    unproven.conflicts ? table("Records that contradict each other", ["Claimed identity", "Known", "Found"], unproven.conflicts.map((c) => h("tr", null, rowHead(c[0]), cell(h("code", { class: "block" }, String(c[1]).slice(0, 200))), cell(h("code", { class: "block" }, String(c[2]).slice(0, 200))))), { showCaption: true }) : null,
    unproven.snapshots ? note("warn", `${plural(unproven.snapshots.length, "snapshot")} never became complete.`) : null,
    unproven.gaps ? note("warn", "Boundaries of transactions are missing, so there may be transactions that nobody announced.") : null,
  ];
}

const POINTS = { middle: "At a point in the middle, while reading", end: "At the end" };
function reconciliationTable(points) {
  const labels = Object.keys(POINTS).filter((p) => points[p]);
  const methods = Object.keys(points[labels[0]]);
  return table("Entries that differ, by method", ["Method", ...labels.map((p) => ({ name: POINTS[p], class: "num" }))], methods.map((m) =>
    h("tr", null, rowHead(m), labels.map((p) => h("td", { class: `num${points[p][m] ? " diff" : ""}` }, count(points[p][m]))))));
}

function groupTable(groups) {
  return table("Groups of records", [{ name: "Attempt", class: "num" }, { name: "Group", class: "num" }, "Partitions", "Reached", "Effects", { name: "Lag", class: "num" }], groups.map((g) =>
    h("tr", { class: g.steps.includes("fault-injected") ? "bad" : null }, number(g.attempt), number(g.group ?? "–"), cell((g.partitions ?? []).join(", ") || "–"), cell(g.steps.map(words).join(" → ")),
      cell(Object.entries(g.outcomes ?? {}).map(([name, n]) => `${name} ${n}`).join(", ") || "–"), number(count(g.lag)))), { class: "steps-list" });
}

Object.assign(VIEWS, { streaming: ["Outcomes", streaming], "stream-run": ["One run", streamRun] });
const STREAM_VIEWS = new Set(["streaming", "stream-run"]);
