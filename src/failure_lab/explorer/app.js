// Navigation between views.
"use strict";

const main = document.getElementById("main");

function render(moveFocus) {
  const { view, params } = route();
  const chosen = VIEWS[view] ? view : "overview";
  for (const item of document.querySelectorAll("#nav a")) {
    item.removeAttribute("aria-current");
    if (item.dataset.view !== chosen) continue;
    item.setAttribute("aria-current", "page");
  }
  const [title, draw] = VIEWS[chosen];
  document.title = `${STREAM_VIEWS.has(chosen) ? "Streaming: " : ""}${title} · Failure Lab Explorer`;
  const content = REPORT
    ? RUNS.length || chosen === "incidents" || STREAM_VIEWS.has(chosen)
      ? draw(params)
      : [h("h1", null, title), note("none", "There are no runs in this report. Run an experiment, then make the report again:"), h("pre", null, "uv run failure-lab compare partial-write\nuv run failure-lab report")]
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
  ...[["Batch", false], ["Streaming", true]].map(([domain, streams]) =>
    h("div", { role: "group", "aria-label": domain }, h("span", { class: "domain", "aria-hidden": "true" }, domain), entries.filter(([view]) => STREAM_VIEWS.has(view) === streams).map(([, item]) => item))),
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
    `Report of ${when(REPORT.generated_at)}, with ${REPORT.selection}. All data is synthetic. It does not update itself.`,
  );
}
addEventListener("hashchange", () => render(true));
render(false);
