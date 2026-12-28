"""The Explorer in a real browser: what its pages show must be what the artifacts say.

Chrome renders each page from local files, without a server, and hands back the resulting document.
"""

import json
import os
import shutil
import subprocess
from collections import Counter
from html.parser import HTMLParser
from urllib.parse import urlencode

import pytest

from failure_lab.journal import read_journal
from failure_lab.report import build_report

CHROME = next(
    filter(None, map(shutil.which, ("google-chrome", "chromium", "chromium-browser", "chrome"))),
    None,
)
pytestmark = [
    pytest.mark.xdist_group("varied-history"),
    # On CI a missing browser is an error, or these tests would vanish without a trace.
    pytest.mark.skipif(CHROME is None and "CI" not in os.environ, reason="needs Chrome"),
]
VIEWS = ("overview", "incidents", "compare", "timeline", "data", "detection", "runs")
VOID = {"meta", "link", "br", "input", "hr", "img"}


class Node:
    def __init__(self, tag="", attributes=()):
        self.tag, self.attributes, self.children = tag, dict(attributes), []

    @property
    def text(self) -> str:
        parts = (c if isinstance(c, str) else c.text for c in self.children)
        return " ".join(" ".join(parts).split())

    def all(self, tag=None, **attributes):
        """Descendants by tag and attributes. ``data_run`` stands for ``data-run``."""
        wanted = {k.rstrip("_").replace("_", "-"): v for k, v in attributes.items()}
        for child in self.children:
            if isinstance(child, str):
                continue
            has = child.attributes
            if tag in (None, child.tag) and all(
                k in has and v in (True, has[k]) for k, v in wanted.items()
            ):
                yield child
            yield from child.all(tag, **attributes)

    def one(self, tag=None, **attributes):
        (found,) = self.all(tag, **attributes)
        return found


class Document(HTMLParser):
    def __init__(self, html: str):
        super().__init__()
        self.root = Node()
        self.open = [self.root]
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        node = Node(tag, attrs)
        self.open[-1].children.append(node)
        if tag not in VOID:
            self.open.append(node)

    def handle_endtag(self, tag):
        if tag not in VOID:
            assert self.open.pop().tag == tag

    def handle_data(self, data):
        if self.open[-1].tag != "script":
            self.open[-1].children.append(data)


@pytest.fixture(scope="module")
def site(varied_history, tmp_path_factory):
    output = tmp_path_factory.mktemp("explorer")
    build_report(varied_history[0], output)
    return output


@pytest.fixture
def visit(site, tmp_path):
    def open_page(view: str, output=site, **params) -> Node:
        address = f"{output.as_uri()}/index.html#/{view}?{urlencode(params)}"
        command = [CHROME, "--headless", "--disable-gpu", "--no-first-run"]
        command += [f"--user-data-dir={tmp_path / 'profile'}", "--virtual-time-budget=3000"]
        done = subprocess.run(
            [*command, "--dump-dom", address],
            capture_output=True,
            text=True,
            timeout=180,
            check=True,
        )
        page = Document(done.stdout).root.one("html")
        assert "data-error" not in page.attributes, page.attributes["data-error"]
        return page.one("main")

    return open_page


def _raw(varied_history, name):
    artifacts_dir, ids = varied_history
    return json.loads((artifacts_dir / "runs" / ids[name] / "result.json").read_text())


def _money(cents: int) -> str:
    return f"{cents / 100:,.2f}"


@pytest.mark.parametrize("view", VIEWS)
def test_every_view_opens_without_errors(visit, view):
    main = visit(view)
    assert main.attributes["data-view"] == view
    assert main.one("h1").text
    assert "undefined" not in main.text and "NaN" not in main.text


def test_the_overview_counts_what_is_in_the_artifacts(varied_history, visit):
    main = visit("overview")
    figures = main.one(id="figures")
    shown = {
        r.attributes["data-figure"]: next(c.text for c in r.all("td"))
        for r in figures.all("tr", data_figure=True)
    }
    raw = [
        _raw(varied_history, n)
        for n in ("exposed", "contained", "silent", "refused", "pruned", "right", "disputed")
    ]
    integrity = Counter(r["integrity_status"] for r in raw)
    assert shown["Runs"] == "10"
    assert shown["Final state correct"] == str(integrity["conformant"])
    assert shown["Final state wrong or incomplete"] == str(integrity["violated"])
    assert shown["No result, so not evaluated"] == "3"
    # These are different questions, and the page must not let one stand for the other.
    assert shown["Hypothesis confirmed"] == str(len(raw))
    assert shown["Consumers saw wrong data at some moment"] == str(
        sum(r["containment"] == "exposed" for r in raw)
    )
    assert "2 of 7 runs with a result" in main.one(id="silent").text
    outcomes = Counter(a.attributes["title"].partition(": ")[2] for a in main.all("a", title=True))
    assert outcomes["No result, so nothing is claimed"] == 3
    assert outcomes["Ended up wrong or incomplete"] == integrity["violated"]


def test_runs_shows_every_state_and_can_be_filtered(varied_history, visit):
    _, ids = varied_history
    rows = {r.attributes["data-run"]: r.text for r in visit("runs").all("tr", data_run=True)}
    assert set(rows) == set(ids.values())
    for name in ("waiting", "interrupted", "unreadable"):
        run = ids["damaged" if name == "unreadable" else name]
        assert name in rows[run] and "not evaluated" in rows[run]
        assert "correct" not in rows[run]
    assert "data removed" in rows[ids["pruned"]]

    filtered = visit("runs", integrity="violated", strategy="baseline")
    assert {r.attributes["data-run"] for r in filtered.all("tr", data_run=True)} == {
        ids["exposed"],
        ids["pruned"],
    }
    assert filtered.one(id="count").text.startswith("2 of 10 runs")
    assert "No run matches" in visit("runs", q="nothing").text


def test_a_comparison_shows_the_recorded_revenue(varied_history, visit):
    raw = {n: _raw(varied_history, n) for n in ("exposed", "contained")}
    main = visit("compare", runs=",".join(r["run_id"] for r in raw.values()))
    assert main.one(id="comparable").text == "Directly comparable."
    chart = main.one(id="revenue").text
    for record in raw.values():
        for observation in record["observations"]:
            assert observation["label"] in chart
            assert _money(observation["visible"]["revenue_cents"]) in chart
        assert _money(record["observed"]["revenue_cents"]) in main.one(id="impact").text


def test_runs_that_differ_in_more_than_the_strategy_are_not_charted(varied_history, visit):
    _, ids = varied_history
    main = visit("compare", runs=f"{ids['exposed']},{ids['silent']}")
    assert main.one(id="comparable").text == "Not directly comparable."
    assert "scenario: partial-write / late-events" in main.text
    assert not [*main.all(id="revenue")]


def test_the_timeline_follows_the_journal(varied_history, visit):
    artifacts_dir, ids = varied_history
    main = visit("timeline", run=ids["contained"])
    journal = read_journal(artifacts_dir / "runs" / ids["contained"] / "journal.jsonl")
    attempts = [*main.all("li", data_attempt=True)]
    assert len(attempts) == len(_raw(varied_history, "contained")["attempts"])
    shown = [s.attributes["data-step"] for a in attempts for s in a.all("tr", data_step=True)]
    assert shown.count("publish") == sum(e["step"] == "published" for e in journal)
    assert shown.count("receive") == sum(e["step"] == "received" for e in journal)
    assert attempts[0].one("tr", data_end="seen_by_supervisor").text.count("killed") == 1
    assert "Reconstructed afterwards" in main.text


def test_an_unfinished_run_is_presented_as_a_snapshot(varied_history, visit):
    _, ids = varied_history
    for name in ("interrupted", "waiting"):
        assert "result" in visit("timeline", run=ids[name]).text.partition("Attempt 1")[0]
        assert "no final state" in visit("data", run=ids[name]).text
    ending = visit("timeline", run=ids["interrupted"]).one("tr", data_end="unfinished")
    assert "unknown" in ending.text
    assert "could not be read" in visit("data", run=ids["damaged"]).text


def test_the_data_view_shows_every_recorded_divergence(varied_history, visit):
    raw = _raw(varied_history, "silent")
    main = visit("data", run=raw["run_id"])
    total = sum(raw["divergence_counts"].values())
    assert f"Divergences ({total})" in main.text
    assert len(raw["divergences"]) == total > 0
    rows = [*main.all("tr", data_side=True)]
    assert len(rows) == sum(len(d["expected"]) + len(d["observed"]) for d in raw["divergences"])
    assert _money(raw["expected"]["revenue_cents"]) in main.text


def test_a_pruned_run_says_that_its_tables_are_gone(varied_history, visit):
    main = visit("data", run=varied_history[1]["pruned"])
    assert "removed by the retention command" in main.text
    assert "wrong" in main.text


def test_detection_marks_who_noticed(varied_history, visit):
    main = visit("detection")
    raw = _raw(varied_history, "exposed")
    row = main.one("tr", data_run=raw["run_id"])
    marks = {
        c.attributes["data-check"]: c.attributes["data-result"]
        for c in row.all("td", data_check=True)
    }
    assert marks["process"] == "noticed"
    assert marks["contract"] == marks["gate"] == "silent"
    gated = main.one("tr", data_run=varied_history[1]["contained"])
    assert gated.one("td", data_check="domain").attributes["data-result"] == "gate"
    quiet = visit("detection", by="nobody")
    assert varied_history[1]["silent"] in {
        r.attributes["data-run"] for r in quiet.all(data_run=True)
    }


def test_conflicts_are_shown_as_the_pipeline_reported_them(varied_history, visit):
    raw = _raw(varied_history, "disputed")
    main = visit("data", run=raw["run_id"])
    assert "6 versions of 3 events contradict each other" in main.text
    assert [r.attributes["data-conflict"] for r in main.all("tr", data_conflict=True)] == [
        c["event_id"] for c in raw["conflicts"]["listed"]
    ]
    row = visit("detection").one("tr", data_run=raw["run_id"])
    assert row.one("td", data_check="conflict").attributes["data-result"] == "too_late"
    late = visit("runs", alert="late")
    assert [r.attributes["data-run"] for r in late.all("tr", data_run=True)] == [raw["run_id"]]
    steps = visit("timeline", run=raw["run_id"]).all("tr", data_step="conflict")
    assert "3 events in identity conflict" in next(steps).text
    # The controls have no quarantine, so nothing is claimed about them.
    assert "Events in conflict" not in visit("data", run=varied_history[1]["silent"]).text


def test_displayed_data_is_never_interpreted_as_html(varied_history, visit, tmp_path):
    artifacts_dir, ids = varied_history
    attack = "</script><img src=x onerror=document.title='broken'><b data-planted=1>"
    copy = tmp_path / "artifacts" / "runs" / ids["silent"]
    shutil.copytree(artifacts_dir / "runs" / ids["silent"], copy, symlinks=True)
    record = json.loads((copy / "result.json").read_text())
    record["observations"][0]["label"] = record["attempts"][0]["label"] = attack
    record["error"] = record["divergences"][0]["key"] = attack
    record["config"]["scenario"] = record["scenario"] = attack
    for side in ("expected", "observed"):
        for values in record["divergences"][0][side]:
            values[0] = attack
    (copy / "result.json").write_text(json.dumps(record))
    build_report(tmp_path / "artifacts", tmp_path / "site")
    seen = 0
    for view in VIEWS:
        main = visit(view, output=tmp_path / "site", run=ids["silent"])
        assert not [*main.all(data_planted=True)] and not [*main.all("img")]
        seen += "onerror" in main.text
    assert seen >= 3  # it is displayed, as the text that it is


def test_a_run_that_fits_nowhere_is_still_mentioned(visit, tmp_path):
    run = tmp_path / "artifacts" / "runs" / "20250101T000000Z-healthy-baseline-000000"
    run.mkdir(parents=True)
    (run / "config.json").write_text("{")
    build_report(tmp_path / "artifacts", tmp_path / "site")
    assert "Not in this table: 1 run" in visit("overview", output=tmp_path / "site").text


def test_unknown_runs_and_empty_reports_are_explained(visit, tmp_path):
    assert "not in the report" in visit("timeline", run="no-such-run").text
    build_report(tmp_path / "none", tmp_path / "empty")
    for view in VIEWS:
        text = visit(view, output=tmp_path / "empty").text
        assert "no runs" in text
