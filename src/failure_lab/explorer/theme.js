// Runs before the first paint, so that a stored theme does not flash.
"use strict";
{
  const root = document.documentElement;
  let stored = "auto";
  try {
    stored = localStorage.getItem("failure-lab-theme") ?? "auto";
  } catch {
    // Some browsers refuse storage to local files. The system theme applies then.
  }
  if (stored !== "auto") root.dataset.theme = stored;
  // Errors are visible to tests, and to anybody who looks at the page's source.
  addEventListener("error", (event) => {
    root.dataset.error = event.message || `could not load ${event.target.src ?? "a file"}`;
  });
}
