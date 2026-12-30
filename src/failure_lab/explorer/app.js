// Navigation between views.
"use strict";

const main = document.getElementById("main");
// The views of each laboratory. Batch has those that no other one has.
const DOMAINS = [["Batch", null], ["Streaming", STREAM_VIEWS], ["Lakehouse", LAKE_VIEWS]];
const domainOf = (view) => DOMAINS.find(([, views]) => views?.has(view)) ?? DOMAINS[0];
// The other views of batch have nothing to draw without a batch run. These two have: the overview is
// about all laboratories, and the catalog of incidents does not depend on runs.
const WITHOUT_RUNS = new Set(["overview", "incidents"]);

function render(moveFocus) {
  const { view, params } = route();
  const chosen = VIEWS[view] ? view : "overview";
  for (const item of document.querySelectorAll("#nav a")) {
    item.removeAttribute("aria-current");
    if (item.dataset.view !== chosen) continue;
    item.setAttribute("aria-current", "page");
  }
  const [title, draw] = VIEWS[chosen];
  const [domain, views] = domainOf(chosen);
  document.title = `${views ? `${domain}: ` : ""}${title} · Failure Lab Explorer`;
  const content = REPORT
    ? RUNS.length || WITHOUT_RUNS.has(chosen) || views
      ? draw(params)
      : emptyLab("batch", title)
    : [h("h1", null, "No data"), note("bad", "data/report.js is missing. Make the report again with: uv run failure-lab report")];
  main.replaceChildren(...[content].flat(3).filter(Boolean));
  main.dataset.view = chosen;
  if (moveFocus) {
    scrollTo(0, 0);
    main.focus({ preventScroll: true });
  }
}

const entries = Object.entries(VIEWS).map(([view, [title]]) => [view, h("a", { href: address(view), "data-view": view }, title)]);
document.getElementById("nav").append(
  ...DOMAINS.map(([domain]) =>
    h("div", { role: "group", "aria-label": domain }, h("span", { class: "domain", "aria-hidden": "true" }, domain), entries.filter(([view]) => domainOf(view)[0] === domain).map(([, item]) => item))),
);

const theme = document.getElementById("theme");
theme.value = document.documentElement.dataset.theme ?? "auto";
theme.addEventListener("change", () => {
  if (theme.value === "auto") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = theme.value;
  try {
    localStorage.setItem("failure-lab-theme", theme.value);
  } catch {
    // The choice lasts until the page is closed.
  }
});

if (REPORT) {
  document.getElementById("origin").append(
    `Recorded, not live. Report of ${when(REPORT.generated_at)}, with ${REPORT.selection}. All data is synthetic.`,
  );
}
addEventListener("hashchange", () => render(true));
render(false);
