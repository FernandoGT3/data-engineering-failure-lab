"""A site is published only if it is whole, and what is public is compared with it file by file."""

import json
import re
import shutil
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

import pytest
import yaml

from failure_lab import publication
from failure_lab.cli import main
from failure_lab.paths import REPO_ROOT
from failure_lab.publication import LIST, damaged, fetch, incomplete, seal

GITHUB = REPO_ROOT / ".github"
CODE = {"version": "1", "commit": "a" * 40, "modified": False, "workflow_run": None}


def lab(*ids, **more):
    return {"origin": {"code": [CODE]}, "runs": [{"id": i} for i in ids]} | more


@pytest.fixture
def content():
    """A demo with one or two runs of each kind."""
    runs = [{"run_id": "b1", "evaluation": "e"}, {"run_id": "b2", "evaluation": None}]
    populations = [{"other_catalog": {"same": 1}}, {"other_catalog": {"same": 1}}]
    return {
        "report": {"provenance": CODE, "runs": runs},
        "streaming": lab("s1"),
        "lakehouse": lab("l1", "l2", populations=populations, races={"races": [{}]}),
    }


@pytest.fixture
def make(tmp_path, monkeypatch, content):
    monkeypatch.setattr(publication, "RUNS", dict(zip(publication.RUNS, (1, 1, 1, 2), strict=True)))
    monkeypatch.setattr(publication, "BESIDES", dict(zip(publication.BESIDES, (2, 1), strict=True)))

    def make(leave_out=()):
        site = tmp_path / "site"
        shutil.rmtree(site, ignore_errors=True)
        (site / "data" / "runs").mkdir(parents=True)
        links = "".join(f'<script src="data/{name}.js"></script>' for name in content)
        (site / "index.html").write_text(
            f'<a href="#main">.</a><script src="app.js"></script>{links}'
        )
        (site / "app.js").write_text("app")
        for name, lab in content.items():
            (site / "data" / f"{name}.json").write_text(json.dumps(lab))
            (site / "data" / f"{name}.js").write_text(f"window.X = {json.dumps(lab)};")
        for run in {"b1", "b2", "s1", "l1", "l2"} - {*leave_out}:
            for kind in ("js", "json"):
                (site / "data" / "runs" / f"{run}.{kind}").write_text(run)
        seal(site)
        return site

    return make


@pytest.fixture
def serve():
    servers = []

    def serve(site):
        handler = partial(SimpleHTTPRequestHandler, directory=site)
        handler.func.log_message = lambda *arguments: None
        servers.append(ThreadingHTTPServer(("127.0.0.1", 0), handler))
        threading.Thread(target=servers[-1].serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{servers[-1].server_port}"

    yield serve
    for server in servers:
        server.shutdown()
        server.server_close()


def test_the_public_demo_has_three_labs_and_570_runs():
    """If an experiment is added or removed, this number has to be changed by hand, and the
    documentation with it."""
    assert sum(publication.RUNS.values()) == 570
    assert [*publication.RUNS.values()] == [60, 4, 92, 414]
    assert [*publication.BESIDES.values()] == [371, 27]


def test_what_is_published_is_made_and_checked_by_the_steps_of_ci():
    workflows = {
        path.name: yaml.safe_load(path.read_text())
        for path in [
            *(GITHUB / "workflows").glob("*.yml"),
            GITHUB / "actions/public-demo/action.yml",
        ]
    }
    build = {"uses": "./.github/actions/public-demo"}
    ci, pages = workflows["ci.yml"]["jobs"], workflows["pages.yml"]["jobs"]
    assert build in ci["demo"]["steps"] and build in pages["build"]["steps"]
    commands = " ".join(step.get("run", "") for step in workflows["action.yml"]["runs"]["steps"])
    assert "check-export reports/demo" in commands
    assert 'check-demo reports/demo --commit "$GITHUB_SHA"' in commands
    # Only a job that runs nothing of this repository may publish.
    may_write = [n for n, job in pages.items() if "write" in job["permissions"].values()]
    assert may_write == ["deploy"]
    assert all("run" not in step for step in pages["deploy"]["steps"])


def test_every_action_is_pinned_by_its_commit():
    used = [
        line.split("uses:")[1].split()[0]
        for path in GITHUB.rglob("*.yml")
        for line in path.read_text().splitlines()
        if "uses:" in line
    ]
    assert len(used) > 10
    for action in used:
        assert action.startswith("./") or re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", action), action


def test_a_whole_demo_can_be_published(make, capsys):
    site = make()
    assert incomplete(site) == incomplete(site, "a" * 40) == []
    assert main(["check-demo", str(site), "--commit", "a" * 40]) == 0
    assert "whole: 1 batch + 1 batch with other data + 1 streaming" in capsys.readouterr().out
    assert main(["check-demo", str(site), "--commit", "b" * 40]) == 1


def test_a_run_that_is_missing_or_has_no_evidence_keeps_a_demo_from_being_published(make, content):
    assert incomplete(make(leave_out=["s1"])) == ["s1: no evidence"]
    del content["lakehouse"]["runs"][0]
    problems = incomplete(make())
    assert problems == ["lakehouse: 1 instead of 2", "l1: evidence of no run"]


@pytest.mark.parametrize("name", ["streaming", "lakehouse"])
def test_a_demo_without_one_of_the_labs_is_not_the_public_one(make, content, name):
    content[name] = None  # what a report without its evidence has
    assert incomplete(make()) == [f"{name}.json: nothing of it"]


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (lambda c: c["lakehouse"]["races"]["races"].clear(), "races: 0 instead of 1"),
        (lambda c: c["lakehouse"].update(races=None), "races: 0 instead of 1"),
        (lambda c: c["lakehouse"]["populations"].pop(), "and the same: 1 instead of 2"),
        (lambda c: c["streaming"]["runs"][0].update(id="l1"), "a run is there twice"),
        (
            lambda c: c["streaming"]["origin"].update(code=[CODE | {"commit": "b" * 40}]),
            f"made from {'a' * 40}, {'b' * 40}",
        ),
        (
            lambda c: c["report"].update(provenance=CODE | {"modified": True}),
            "made with code that was not committed",
        ),
        (
            lambda c: c["report"].update(provenance=CODE | {"commit": None, "modified": None}),
            "made with code that was not committed",
        ),
    ],
)
def test_a_demo_that_is_not_what_it_seems_is_not_published(make, content, change, problem):
    change(content)
    assert any(problem in found for found in incomplete(make()))


def test_a_file_that_was_changed_added_or_lost_is_noticed(make):
    site = make()
    (site / "app.js").write_text("another")
    (site / "more.js").write_text("")
    (site / "data" / "runs" / "s1.js").unlink()
    assert incomplete(site) == damaged(site)
    assert sorted(damaged(site)) == [
        "app.js is not what was listed",
        "data/runs/s1.js is missing",
        "more.js is not listed",
    ]
    (site / LIST).unlink()
    assert damaged(site)


def test_a_published_site_is_copied_and_compared_file_by_file(make, serve, tmp_path, capsys):
    site = make()
    address = serve(site)
    copy = tmp_path / "copy"
    assert main(["fetch-demo", address, str(copy)]) == 0
    assert (copy / LIST).read_bytes() == (site / LIST).read_bytes()
    assert incomplete(copy) == []
    (site / "app.js").write_text("not what was approved")
    assert fetch(address + "/", tmp_path / "other") == ["app.js is not what was listed"]
    with pytest.raises(FileExistsError):
        fetch(address, copy)


def test_a_site_from_before_there_was_a_list_is_copied_whole(make, serve, tmp_path):
    site = make()
    listed = (site / LIST).read_text()
    (site / LIST).unlink()
    assert fetch(serve(site), tmp_path / "copy") == []
    assert (tmp_path / "copy" / LIST).read_text() == listed


@pytest.mark.parametrize("name", ["../outside", "/etc/passwd", "a b", "https://elsewhere/x"])
def test_no_name_of_a_file_leads_out_of_the_directory(make, serve, tmp_path, name):
    site = make()
    (site / LIST).write_text(f"{'0' * 64}  {name}\n")
    with pytest.raises(ValueError, match="not the name of a file"):
        fetch(serve(site), tmp_path / "copy")
    assert not (tmp_path / "outside").exists()


def test_a_server_that_fails_for_a_moment_is_asked_again(make, serve, tmp_path):
    site = make()
    failures = iter([500, 503])
    original = SimpleHTTPRequestHandler.send_head

    class Moody(SimpleHTTPRequestHandler):
        def __init__(self, *arguments):
            super().__init__(*arguments, directory=site)

        def log_message(self, *arguments): ...

        def send_head(self):
            if code := next(failures, None):
                self.send_error(code)
                return None
            return original(self)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Moody)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    address = f"http://127.0.0.1:{server.server_port}"
    assert fetch(address, tmp_path / "copy", pause=0) == []
    server.shutdown()
    server.server_close()
