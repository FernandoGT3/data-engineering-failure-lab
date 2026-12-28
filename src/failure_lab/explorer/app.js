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
    // On a narrow screen the navigation scrolls sideways.
    item.parentElement.scrollLeft = item.offsetLeft - 40;
  }
  const [title, draw] = VIEWS[chosen];
  document.title = `${title} · Failure Lab Explorer`;
  const content = REPORT
    ? RUNS.length || chosen === "incidents"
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

document.getElementById("nav").append(
  ...Object.entries(VIEWS).map(([view, [title]]) => h("a", { href: address(view), "data-view": view }, title)),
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
    `Report of ${when(REPORT.generated_at)}, with ${REPORT.selection}. It does not update itself.`,
  );
}
addEventListener("hashchange", () => render(true));
render(false);
