"""The Explorer in a real browser: what its pages show must be what the artifacts say.

Chrome renders each page from local files, without a server, and hands back the resulting document.
"""

import json
import os
import shutil
import subprocess
from collections import Counter
from html.parser import HTMLParser
from itertools import combinations, pairwise
from random import Random
from urllib.parse import urlencode

import pytest

from failure_lab.faults import DAMAGES
from failure_lab.journal import read_journal
from failure_lab.paths import FIXTURES_DIR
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
STREAMING_VIEWS = ("streaming", "stream-run")
LAKEHOUSE_VIEWS = ("lakehouse", "lake-run")
EVIDENCE = FIXTURES_DIR / "streaming-evidence"  # of real runs; see test_streaming_transactions.py
LAKE = FIXTURES_DIR / "lakehouse-evidence"  # the same; see test_lakehouse_evidence.py
LABS = {"batch": VIEWS, "streaming": STREAMING_VIEWS, "lakehouse": LAKEHOUSE_VIEWS}
# Every report that somebody can have: of nothing, of one laboratory, of two, and of all of them.
COMBINATIONS = [there for n in range(4) for there in combinations(LABS, n)]
VOID = {"meta", "link", "br", "input", "hr", "img"}


class Node:
    def __init__(self, tag="", attributes=()):
        self.tag, self.attributes, self.children = tag, dict(attributes), []

    @property
    def text(self) -> str:
        parts = (c if isinstance(c, str) else c.text for c in self.children)
        return " ".join(" ".join(parts).split())

    @property
    def whole(self) -> str:
        """The text as it was written. HTMLParser may hand it over in pieces."""
        return "".join(c if isinstance(c, str) else c.whole for c in self.children)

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
    build_report(varied_history[0], output, streaming_dir=EVIDENCE, lakehouse_dir=LAKE)
    return output


@pytest.fixture(scope="module")
def batch_only(varied_history, tmp_path_factory):
    output = tmp_path_factory.mktemp("batch-only")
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


@pytest.mark.parametrize("view", VIEWS + STREAMING_VIEWS + LAKEHOUSE_VIEWS)
def test_every_view_opens_without_errors(visit, view):
    main = visit(view)
    assert main.attributes["data-view"] == view
    assert main.one("h1").text
    assert "undefined" not in main.text and "NaN" not in main.text
    levels = [int(n.tag[1]) for n in main.all() if n.tag in ("h1", "h2", "h3", "h4")]
    assert levels[0] == 1 and all(b <= a + 1 for a, b in pairwise(levels)), "a skipped heading"


PROBE = """addEventListener("load", () => setTimeout(() => {
  const { clientWidth, scrollWidth, dataset } = document.documentElement;
  const main = document.getElementById("main").outerHTML;
  parent.postMessage([location.href, clientWidth, scrollWidth, dataset.error ?? null, main], "*");
}, 500));"""
FRAMES = """<!doctype html><html><body><script>
addEventListener("message", (e) => {
  const p = document.createElement("p");
  p.textContent = JSON.stringify(e.data);
  document.body.append(p);
});
</script>%s</body></html>"""


def _look(root, addresses, width=1280) -> dict[str, tuple[int, int, Node]]:
    """Many pages at once, each in a frame of its own. A browser for each would take minutes.

    Every site below ``root`` gets a script that hands over what a page shows. Returns the width of
    each page, how wide it wanted to be, and its content.
    """
    for index in root.rglob("index.html"):
        text = index.read_text()
        script = '<script src="app.js"></script>'
        if "probe.js" not in text:
            assert script in text
            index.write_text(text.replace(script, f'{script}<script src="probe.js"></script>'))
            (index.parent / "probe.js").write_text(PROBE)
    frame = f'<iframe width="{width}" height="800" src="%s"></iframe>'
    (root / "frames.html").write_text(FRAMES % "".join(frame % a for a in addresses))
    command = [CHROME, "--headless", "--disable-gpu", "--no-first-run", "--hide-scrollbars"]
    command += [f"--user-data-dir={root.parent / 'profile'}", "--virtual-time-budget=15000"]
    done = subprocess.run(
        [*command, "--dump-dom", (root / "frames.html").as_uri()],
        capture_output=True,
        text=True,
        timeout=180,
        check=True,
    )
    found = {}
    for message in Document(done.stdout).root.all("p"):
        address, seen, needed, error, main = json.loads(message.whole)
        assert error is None, f"{address}: {error}"
        found[address.removeprefix(f"{root.as_uri()}/")] = seen, needed, Document(main).root
    assert found.keys() == set(addresses)
    return found


@pytest.mark.parametrize("width", (375, 768))
def test_no_view_is_wider_than_the_screen(site, tmp_path, width):
    """A page that is too wide can be moved sideways on a phone, and hides what it says."""
    copy = shutil.copytree(site, tmp_path / "site")
    views = VIEWS + STREAMING_VIEWS + LAKEHOUSE_VIEWS
    found = _look(copy, [f"index.html#/{view}" for view in views], width)
    assert {seen for seen, _, _ in found.values()} == {width}
    assert [(view, needed) for view, (seen, needed, _) in found.items() if needed > seen] == []


# ------------------------------------------------------- Reports of some laboratories, or of none


@pytest.fixture(scope="module")
def reports(varied_history, tmp_path_factory):
    """Every view of every combination, as (laboratories, view)."""
    root = tmp_path_factory.mktemp("combinations") / "sites"
    evidence = {"batch": varied_history[0], "streaming": EVIDENCE, "lakehouse": LAKE}
    addresses = {}
    for there in COMBINATIONS:
        name = "-".join(there) or "nothing"
        batch, streams, lake = (
            evidence[lab] if lab in there else root.parent / "none" / lab for lab in LABS
        )
        build_report(batch, root / name, streaming_dir=streams, lakehouse_dir=lake)
        for view in (v for views in LABS.values() for v in views):
            addresses[there, view] = f"{name}/index.html#/{view}"
    found = _look(root, addresses.values())
    return {key: found[address][2] for key, address in addresses.items()}


@pytest.mark.parametrize("there", COMBINATIONS, ids=lambda there: "-".join(there) or "nothing")
def test_a_report_says_what_it_has_of_each_laboratory(reports, there):
    """Batch is one of three. A report without it is not an empty one."""
    overview = reports[there, "overview"]
    assert ("There are no runs in this report" in overview.text) == (not there)
    rows = {r.attributes["data-lab"]: r for r in overview.all("tr", data_lab=True)}
    if not there:
        for command in ("compare partial-write", "streaming evaluate", "lakehouse compare"):
            assert f"failure-lab {command}" in overview.text
    for lab, views in LABS.items():
        if there:
            absent = rows[lab if lab in rows else f"{lab}-matrix"].attributes.get("data-absent")
            assert (absent is None) == (lab in there), lab
        for view in views:
            text = reports[there, view].text
            if view in ("overview", "incidents"):  # the catalog needs no runs
                continue
            assert "There are no runs in this report" not in text, view
            assert ("no runs of any other laboratory" in text) == (not there), view
            assert (f"This report has no {lab} runs" in text) == (lab not in there), view
            others = [other for other in there if other != lab]
            if lab not in there and others:  # where to go instead, and only there
                links = {a.text.lower() for a in reports[there, view].one(id="others").all("a")}
                assert links == set(others), view
    # What belongs to batch alone is not shown as if it had been counted.
    assert ("Outcome of every run" in overview.text) == ("batch" in there)
    assert ("Latest runs" in overview.text) == ("batch" in there)
    assert "0 of 0" not in overview.text


@pytest.mark.parametrize("there", COMBINATIONS, ids=lambda there: "-".join(there) or "nothing")
def test_a_laboratory_looks_the_same_whatever_else_is_in_the_report(reports, there):
    whole = tuple(LABS)
    for lab in there:
        for view in LABS[lab]:
            if view != "overview":
                assert reports[there, view].text == reports[whole, view].text, view
    rows = {
        r.attributes["data-lab"]: r.text
        for r in reports[there, "overview"].all("tr", data_lab=True)
    }
    of_all = {
        r.attributes["data-lab"]: r.text
        for r in reports[whole, "overview"].all("tr", data_lab=True)
    }
    for name, text in of_all.items():
        if name.partition("-")[0] in there:
            assert rows[name] == text
    # Each population is a row with a denominator of its own, and nobody adds them up.
    assert rows.keys() <= of_all.keys() | set(LABS)


def _unfinished(tmp_path, keep_results: bool) -> dict:
    """The evidence of both labs, with a run that died, and one that nobody can read."""
    streams = shutil.copytree(EVIDENCE, tmp_path / "streams")
    lake = shutil.copytree(LAKE, tmp_path / "lake")
    for root, pattern in ((streams, "*/runs/*/result.json"), (lake, "*/*/result.json")):
        dead, damaged, *others = sorted(root.glob(pattern))
        dead.unlink()
        damaged.write_text('{"case":')
        if not keep_results:
            for path in others:
                shutil.rmtree(path.parent)
    if not keep_results:
        for path in lake.glob("*/races.json"):
            path.unlink()
    return {"streaming_dir": streams, "lakehouse_dir": lake}


def test_runs_without_a_result_are_not_the_same_as_no_runs(varied_history, tmp_path):
    for keep in (True, False):
        where = tmp_path / str(keep)
        build_report(tmp_path / "none", where / "sites" / "x", **_unfinished(where, keep))
        views = ("overview", "runs", *STREAMING_VIEWS, *LAKEHOUSE_VIEWS)
        found = _look(where / "sites", [f"x/index.html#/{view}" for view in views])
        pages = {view: found[f"x/index.html#/{view}"][2] for view in views}
        assert "There are no runs in this report" not in pages["overview"].text
        assert "This report has no batch runs" in pages["runs"].text
        for lab, view in (("streaming", "streaming"), ("lakehouse", "lakehouse")):
            left = pages[view].one(id="left-out").text
            assert "1 run has no result" in left and "1 result cannot be read" in left
            assert f"no {lab} runs" not in pages[view].text
            row = pages["overview"].one("tr", data_left_out=lab).text
            assert "1 run has no result" in row and "1 result cannot be read" in row
            assert ("Nothing is claimed about the data" in pages[view].text) == (not keep)


def test_races_alone_are_not_an_empty_laboratory(tmp_path):
    (races,) = LAKE.glob("*/races.json")
    shutil.copytree(races.parent, tmp_path / "lake" / races.parent.name)
    build_report(tmp_path / "none", tmp_path / "sites" / "x", lakehouse_dir=tmp_path / "lake")
    views = ("overview", *LAKEHOUSE_VIEWS)
    found = _look(tmp_path / "sites", [f"x/index.html#/{view}" for view in views])
    overview, lakehouse, one = (found[f"x/index.html#/{view}"][2] for view in views)
    assert "There are no runs in this report" not in overview.text
    assert "27" in overview.one("tr", data_lab="lakehouse-races").text
    assert "This report has no lakehouse runs" not in lakehouse.text and "Races" in lakehouse.text
    assert "27 races" in one.text


def test_a_batch_report_without_any_result_claims_nothing(varied_history, tmp_path):
    artifacts_dir, ids = varied_history
    root = tmp_path / "sites"
    build_report(artifacts_dir, root / "x", [ids["waiting"], ids["interrupted"], ids["damaged"]])
    found = _look(root, [f"x/index.html#/{view}" for view in ("overview", "detection")])
    overview, detection = (page for _, _, page in found.values())
    assert "No batch run has a result yet, so nothing is claimed" in overview.one(id="silent").text
    assert "0 of 0" not in overview.text + detection.text
    assert "No batch run has a result yet" in detection.text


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
    outcomes = Counter(
        a.attributes["title"].partition(": ")[2] for a in main.all("a", aria_label=True)
    )
    assert outcomes["No result, so nothing is claimed"] == 3
    assert outcomes["Ended up wrong or incomplete"] == integrity["violated"]


def _outcomes(main: Node) -> dict[str, dict[str, list[str]]]:
    """What the overview says about each case and strategy, by the place where it says it."""
    return {
        row.attributes["data-case"]: {
            c.attributes["data-strategy"]: [
                a.attributes["title"].rpartition(": ")[2] for a in c.all("a")
            ]
            or c.attributes["data-absent"]
            for c in row.all("td", data_strategy=True)
        }
        for row in main.all("tr", data_case=True)
    }


def test_every_place_in_the_overview_belongs_to_one_case_and_strategy(varied_history, visit):
    main = visit("overview")
    shown = _outcomes(main)
    wrong, right = "Ended up wrong or incomplete", "Correct at every moment that was observed"
    unknown = "No result, so nothing is claimed"
    late = shown["late-events late_batch=2"]
    # Nobody ran the other two. That is neither a result nor a strategy that does not apply.
    assert late == {"baseline": "not run", "arrival-order": [wrong], "resilient": "not run"}
    crash = shown["partial-write fail_point=after-bronze fail_delivery=2 fail_mode=kill"]
    assert crash["baseline"] == [wrong]
    assert crash["arrival-order"] == "n/a"
    assert crash["resilient"] == ["Always correct, but old for a while"]
    waiting = shown["missing-delivery missing_batch=2 arrival=after-deadline"]
    assert waiting == {"baseline": "not run", "arrival-order": "n/a", "resilient": [unknown]}
    # The case of the damaged run cannot be told, so nothing is said about its other strategies.
    healthy = [
        [c.text for c in row.all("td")]
        for row in main.all("tr", data_case=True)
        if row.attributes["data-case"] == "healthy"
    ]
    assert sorted(healthy) == [["=", "n/a", "?"], ["?", "unclear", "unclear"]]
    # Every run is there once, below the strategy and beside the case that its artifacts name.
    artifacts_dir, ids = varied_history
    places = Counter(
        (a.attributes["href"].partition("run=")[2], c.attributes["data-strategy"])
        for c in main.all("td", data_strategy=True)
        for a in c.all("a")
    )
    assert places == Counter(
        (i, json.loads((artifacts_dir / "runs" / i / "config.json").read_text())["strategy"])
        for i in ids.values()
    )
    assert right in main.text


def _copies(varied_history, artifacts_dir, started):
    """The same results as if they had been made in another order, with every variant of a damage.

    ``started`` gives the position in time of each run. Only names are changed, except that each
    copied variant gets a verdict of its own, so that no two of them can be confused.
    """
    source, ids = varied_history
    records = {n: _raw(varied_history, n) for n in ("exposed", "contained", "silent", "right")}
    for n, damage in enumerate(DAMAGES):
        for strategy in ("baseline", "resilient"):
            record = _raw(varied_history, "refused") | {"strategy": strategy}
            record["config"] = record["config"] | {"damage": damage, "strategy": strategy}
            violated = (n % 2 == 0) == (strategy == "baseline")
            record["integrity_status"] = "violated" if violated else "conformant"
            if strategy == "baseline":  # it checks nothing, so several runs are wrong in silence
                record["detection"] = record["detection"] | {"pipeline": []}
            records[f"{damage} {strategy}"] = record
    names = {}
    for place, (name, record) in zip(started, records.items(), strict=True):
        original = source / "runs" / ids[name if name in ids else "refused"]
        run_id = f"20250101T0000{place // 4:02}Z-{record['scenario']}-{99 - place:06}"
        shutil.copytree(original, artifacts_dir / "runs" / run_id, symlinks=True)
        text = json.dumps(record | {"run_id": run_id})
        (artifacts_dir / "runs" / run_id / "result.json").write_text(text)
        names[run_id] = name
    return names


def test_the_same_results_make_the_same_pages_in_whatever_order_they_were_made(
    varied_history, visit, tmp_path
):
    def pages(name, started):
        names = _copies(varied_history, tmp_path / name, started)
        build_report(tmp_path / name, tmp_path / name / "site")

        def anonymous(node):
            """What a page shows, in order, with the name of each run instead of its id."""
            links = [a.attributes["href"] for a in node.all("a", href=True)]
            text = " ".join(
                [node.text, *(o.attributes["value"] for o in node.all("option")), *links]
            )
            for run_id, meaning in names.items():
                text = text.replace(run_id, meaning).replace(run_id.rpartition("-")[2], meaning)
            return text

        found = {v: visit(v, output=tmp_path / name / "site") for v in VIEWS}
        cases = _outcomes(found["overview"])
        shown = {v: anonymous(found[v]) for v in ("incidents", "compare", "detection")}
        shown["overview"] = [
            anonymous(part)
            for part in (*found["overview"].all("ul"), *found["overview"].all("table"))
        ][:-1]  # the last table lists the latest runs, which is a question about time
        # The run that is shown when nobody chose one, and the list to choose from.
        shown |= {v: anonymous(found[v].one("div", class_="filters")) for v in ("timeline", "data")}
        shown["default"] = anonymous(found["timeline"].one("div", class_="run-head"))
        return cases, shown

    count = 4 + 2 * len(DAMAGES)
    cases, first = pages("first", range(count))
    assert "late-events late_batch=2" in first["default"]  # not the only one that would qualify
    wrong = "Ended up wrong or incomplete"
    assert [
        (case.partition("damage=")[2].split()[0], [s for s, o in found.items() if o == [wrong]])
        for case, found in cases.items()
        if case.startswith("partial-delivery")
    ] == [(d, ["resilient" if n % 2 else "baseline"]) for n, d in enumerate(DAMAGES)]
    order = [*range(count)]
    for name, chance in (("reversed", None), ("shuffled", Random(1))):
        order.reverse() if chance is None else chance.shuffle(order)
        assert pages(name, order) == (cases, first), name


def test_cases_with_the_same_name_are_told_apart(varied_history, visit, tmp_path):
    record = _raw(varied_history, "exposed")
    for number, mode in enumerate(("kill", "exception")):
        run_dir = tmp_path / "runs" / f"20250101T00000{number}Z-partial-write-{number:06}"
        run_dir.mkdir(parents=True)
        config = record["config"] | {"fail_mode": mode}
        text = json.dumps(record | {"run_id": run_dir.name, "config": config})
        (run_dir / "result.json").write_text(text)
    build_report(tmp_path, tmp_path / "site")
    main = visit("overview", output=tmp_path / "site")
    names = [r.one("th").text for r in main.all("tr", data_case=True)]
    assert len(names) == 2
    assert "fail_mode=kill" in names[0] and "fail_mode=exception" in names[1]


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


# ---------------------------------------------------------------- Streaming


def _stream_runs() -> dict[tuple, dict]:
    results = [json.loads(p.read_text()) for p in EVIDENCE.glob("*/runs/*/result.json")]
    return {(r["case"], r["strategy"]): r for r in results}


def _stream_id(site, case: str, strategy: str) -> str:
    rows = json.loads((site / "data" / "streaming.json").read_text())["runs"]
    return next(r["id"] for r in rows if (r["case"], r["strategy"]) == (case, strategy))


def test_streaming_outcomes_are_those_of_the_evidence(visit):
    runs = _stream_runs()
    main = visit("streaming")
    silent = [r for r in runs.values() if r["reported_success"] and r["outcome"] == "wrong"]
    assert main.one(id="stream-silent").text.startswith(f"{len(silent)} of {len(runs)} runs")
    # Four of the five runs have other data than the documented experiments, and are not mixed.
    tables = [t.text for t in main.all("table")]
    assert "The source changes while its first snapshot is read" in tables[0]
    assert "seed 1" not in tables[0] and "seed 1" in tables[1]
    bad = [r for r in runs.values() if r["integrity_status"] == "violated"]
    assert len(list(main.all("tr", data_noticed=True))) == len(bad)
    refuted = [r for r in runs.values() if not r["hypothesis"]["held"]]
    assert len(refuted) == len(list(main.one(id="stream-refuted").all("li"))) == 1


@pytest.mark.parametrize(("case", "strategy"), sorted(_stream_runs()))
def test_a_streaming_run_shows_its_own_evidence(site, visit, case, strategy):
    result = _stream_runs()[case, strategy]
    main = visit("stream-run", run=_stream_id(site, case, strategy))
    assert "No, the lag is 0" in main.text
    assert ("Yes, with exit code 0" in main.text) == result["reported_success"]
    assert len(list(main.all("div", data_attempt=True))) == len(result["attempts"])
    views = result["views"]
    assert f"{views['never_in_source']} of {views['observed']} states never existed" in main.text
    assert len([g for g in main.one(id="looks").children if g != " "]) == views["observed"]
    revenue = result["revenue_cents"]
    assert f"Revenue {_money(revenue['observed'])}, and it" in main.text
    waiting = {t["tx"] for t in result["unproven"].get("transactions", [])}
    assert {str(t) for t in waiting} == {
        r.attributes["data-unproven"] for r in main.all("tr", data_unproven=True)
    }
    if case == "snapshot":  # there it is not known which transactions a state should contain
        assert "whole transactions, in a state" not in main.text


def test_a_report_without_streaming_says_so(batch_only, visit):
    for view in STREAMING_VIEWS:
        assert "failure-lab streaming" in visit(view, output=batch_only).text


def test_an_unknown_streaming_run_is_an_error_and_not_another_run(visit):
    assert "no such run" in visit("stream-run", run="nothing").text


def test_the_laboratories_are_not_added_up(site, batch_only, visit):
    main = visit("overview")
    rows = {r.attributes["data-lab"]: r for r in main.all("tr", data_lab=True)}
    numbers = {lab: [cell.text for cell in row.all("td")] for lab, row in rows.items()}
    # The streaming matrix has one of the five runs. The others have other data.
    runs = [r for r in _stream_runs().values() if r["options"]["orders"] == 20]
    regular = [r for r in runs if r["options"]["seed"] == 42 and not r["options"]["kill_group"]]
    assert numbers["streaming"][0] == str(len(regular))
    assert int(numbers["streaming-additional"][0]) == len(_stream_runs()) - len(regular)
    batch = json.loads((site / "data" / "report.json").read_text())["groups"]
    whole = next(g for g in batch if g["id"] in ("matrix", "all"))["totals"]["runs"]
    assert numbers["batch"][0] == str(whole)
    for population in _lake(site)["populations"]:
        row, outcomes = numbers[f"lakehouse-{population['id']}"], population["outcomes"]
        assert row[0] == str(population["recorded"])
        assert row[1:3] == [str(outcomes.get(o, 0)) for o in ("right", "wrong")]
        lacks = population["planned"] - population["recorded"]
        assert (
            f"{lacks} of {population['planned']} not in this report"
            in rows[f"lakehouse-{population['id']}"].text
        )
    assert "not right or wrong" in rows["lakehouse-races"].text
    # A report of batch alone names the others, as a report of any other laboratory does.
    alone = {
        r.attributes["data-lab"]: r
        for r in visit("overview", output=batch_only).all("tr", data_lab=True)
    }
    assert {lab for lab, row in alone.items() if "data-absent" in row.attributes} == {
        "streaming",
        "lakehouse",
    }
    assert alone["batch"].text == rows["batch"].text


def test_a_laboratory_that_is_not_there_is_named_as_absent(varied_history, visit, tmp_path):
    build_report(varied_history[0], tmp_path / "site", streaming_dir=EVIDENCE)
    main = visit("overview", output=tmp_path / "site")
    row = main.one("tr", data_lab="lakehouse")
    assert row.attributes["data-absent"] == "true" and "Nothing of it is in this report" in row.text


# --- lakehouse ------------------------------------------------------------------------------------


def _lake(site) -> dict:
    return json.loads((site / "data" / "lakehouse.json").read_text())


def _lake_run(site, *cell) -> tuple[dict, dict]:
    runs = _lake(site)["runs"]
    row = next(r for r in runs if (r["family"], r["case"], r["strategy"]) == cell)
    return row, json.loads((site / "data" / "runs" / f"{row['id']}.json").read_text())


@pytest.mark.parametrize(
    "incident", ("F15", "F16", "F17", "F18", "F19", "contention", "maintenance", "memory")
)
def test_lakehouse_outcomes_are_those_of_the_evidence(site, visit, incident):
    lake = _lake(site)
    main = visit("lakehouse", id=incident)
    recorded = {(r["family"], r["case"], r["strategy"]): r for r in lake["runs"]}
    seen = 0
    for family in main.all("div", data_family=True):
        name = family.attributes["data-family"]
        about = next(f for f in lake["families"] if f["id"] == name)
        for row in family.all("tr", data_lake_case=True):
            case = row.attributes["data-lake-case"]
            for place in row.all("td"):
                strategy, run = place.attributes["data-strategy"], None
                if strategy not in about["cases"][case]["strategies"]:
                    assert place.text == "n/a"
                    continue
                run = recorded.get((name, case, strategy))
                # Most of them are not in this report. None of those may look like a result.
                assert place.attributes["data-outcome"] == (run["outcome"] if run else "not run")
                assert bool(list(place.all("a"))) == bool(run)
                seen += bool(run)
    group = {f["id"]: f["group"] for f in lake["families"]}
    of_the_matrix = {"F15": "reply-lost", "F16": "zombie-writer"}
    wanted = [
        r
        for r in lake["runs"]
        if group[r["family"]] == incident or r["case"] == of_the_matrix.get(incident)
    ]
    assert seen == len(wanted)


def test_refuted_hypotheses_and_observations_are_marked(site, visit):
    lake, main = _lake(site), visit("lakehouse", id="F18")
    of_f18 = {f["id"] for f in lake["families"] if f["group"] == "F18"}
    runs = [r for r in lake["runs"] if r["family"] in of_f18]
    refuted = [r for r in runs if r["hypothesis"]["predicted"] and not r["hypothesis"]["held"]]
    observed = [r for r in runs if not r["hypothesis"]["predicted"]]
    assert refuted and observed
    shown = [item.text for item in main.one("ul", class_="refuted").all("li")]
    assert len(shown) == len(refuted)
    for run in refuted:
        words = f"expected {run['hypothesis']['outcome']}, found {run['outcome']}"
        assert any(run["strategy"] in text and words in text for text in shown)
    assert len([p for p in main.all("small") if p.text == "not predicted"]) == len(observed)


@pytest.mark.parametrize(
    "cell",
    [
        ("resent", "one-was-wrong", "decided"),
        ("forgotten", "taken-back-and-expired", "lineage"),
        ("partitioned", "refined-and-repeated", "operation-id"),
        ("matrix", "zombie-writer", "conditional"),
    ],
)
def test_the_history_shows_every_snapshot_with_its_state(site, visit, cell):
    row, detail = _lake_run(site, *cell)
    main = visit("lake-run", run=row["id"])
    snapshots = detail["table"]["snapshots"]
    nodes = [n.attributes["data-state"] for n in main.all("g", data_snapshot=True)]
    assert len(nodes) == len(snapshots) == len(list(main.all("tr", data_snapshot_row=True)))
    assert nodes.count("current") == 1
    assert sum("expired" in n for n in nodes) == sum(s["expired"] for s in snapshots)
    assert sum(n.startswith("never current") for n in nodes) == sum(
        s["was_current"] is False for s in snapshots
    )
    assert sum("not in the history" in n for n in nodes) == sum(
        not s["ancestor"] for s in snapshots
    )
    versions = list(main.all("g", data_version=True))
    assert len(versions) == len(detail["table"]["versions"])
    assert row["outcome"] in main.text


def test_a_plain_rollback_is_seen_as_a_step_back(site, visit):
    row, _ = _lake_run(site, "resent", "one-was-wrong", "lineage")
    main = visit("lake-run", run=row["id"])
    assert len([g for g in main.all("g", data_back=True)]) == 1
    # With a decision there is a snapshot instead, and it says what is to happen.
    row, _ = _lake_run(site, "resent", "one-was-wrong", "decided")
    main = visit("lake-run", run=row["id"])
    assert not list(main.all("g", data_back=True))
    assert "dropped: op-0006; again: op-0007, op-0008" in main.one(id="decisions").text


def test_columns_are_shown_by_their_number(site, visit):
    row, detail = _lake_run(site, "written", "name-reused", "by-name")
    main = visit("lake-run", run=row["id"])
    numbers = {c["id"] for schema in detail["table"]["schemas"] for c in schema["columns"]}
    assert {int(r.attributes["data-column"]) for r in main.all("tr", data_column=True)} == numbers


@pytest.mark.parametrize(
    "cell",
    [("written", "name-reused", "by-name"), ("cleaned", "young-writer", "unreferenced")],
)
def test_a_run_is_described_as_its_own_family_does(site, visit, cell):
    row, _ = _lake_run(site, *cell)
    family = next(f for f in _lake(site)["families"] if f["id"] == cell[0])
    text = visit("lake-run", run=row["id"]).text
    assert family["strategies"][cell[2]] in text
    assert family["cases"][cell[1]]["description"] in text


def test_a_value_that_does_not_mean_what_it_says_is_shown_next_to_what_was_meant(site, visit):
    row, detail = _lake_run(site, "partitioned", "refined-and-repeated", "operation-id")
    example = detail["rows"]["example"]
    main = visit("lake-run", run=row["id"])
    same = {r.attributes["data-example"]: r for r in main.all("tr", data_example=True)}
    assert same.keys() == example["observed"].keys() | example["meant"].keys()
    wrong = [n for n, r in same.items() if r.attributes["data-same"] == "false"]
    assert wrong == [n for n in same if example["observed"].get(n) != example["meant"].get(n)]
    assert wrong and all("not as meant" in same[n].text for n in wrong)


def test_what_nobody_compared_or_recorded_is_not_shown_as_success(varied_history, visit, tmp_path):
    evidence = shutil.copytree(LAKE, tmp_path / "evidence")
    (path,) = evidence.glob("*/zombie-writer--conditional/result.json")
    kept = json.loads(path.read_text())
    del kept["table"], kept["second_reading"]
    path.write_text(json.dumps(kept | {"problems": ["the fault did not happen"]}))
    build_report(varied_history[0], tmp_path / "site", lakehouse_dir=evidence)
    row, _ = _lake_run(tmp_path / "site", "matrix", "zombie-writer", "conditional")
    text = visit("lake-run", output=tmp_path / "site", run=row["id"]).text
    assert "Not compared" in text and "Nothing can be shown here" in text
    assert "Its outcome proves nothing" in text and "the fault did not happen" in text


def test_agreement_of_two_readers_is_not_shown_as_a_right_result(site, visit):
    runs = _lake(site)["runs"]
    main = visit("lakehouse")
    wrong = [r for r in runs if r["second_reading"] is True and r["outcome"] == "wrong"]
    said = main.one(id="agree-about-wrong").text
    assert (
        wrong
        and f"in {len(wrong)} of the runs about which they agree, the outcome is wrong" in said
    )
    counted = main.one(id="second-readings").text
    for found, word in ((True, "agree"), (False, "differ"), (None, "not compared")):
        assert f"{sum(r['second_reading'] is found for r in runs)} {word}" in counted
    # Every run without agreement can be reached from here, with its outcome.
    open_ = [r for r in runs if r["second_reading"] is None]
    assert open_ and len(list(main.one(id="not-compared").all("li"))) == len(open_)
    links = {a.attributes["href"] for a in main.all("a")}
    for run in runs:
        if run["second_reading"] is not True:
            assert any(run["id"] in link for link in links), run["id"]


def test_the_images_of_the_streaming_runs_are_named(site, visit):
    versions = json.loads((site / "data" / "streaming.json").read_text())["versions"]
    text = visit("streaming").text
    assert versions["images"] and all(image in text for image in versions["images"])


def test_a_report_without_the_lakehouse_says_so(batch_only, visit):
    for view in LAKEHOUSE_VIEWS:
        assert "failure-lab lakehouse" in visit(view, output=batch_only).text


def test_an_unknown_lakehouse_run_is_an_error_and_not_another_run(visit):
    assert "no such run" in visit("lake-run", run="nothing").text


def test_pages_say_which_code_recorded_the_evidence_and_that_nothing_is_live(site, visit):
    made = json.loads((site / "data" / "report.json").read_text())["provenance"]
    text = visit("overview").one(id="provenance").text
    assert "no pipeline is running" in text and f"version {made['version']}" in text
    assert (made["commit"] or "unknown")[:12] in text
    assert "not live" in visit("streaming").one(id="stream-origin").text
