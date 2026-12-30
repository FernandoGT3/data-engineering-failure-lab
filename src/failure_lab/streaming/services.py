"""PostgreSQL, Kafka and Debezium, in containers of a Compose project of their own.

Everything here names that project. No command can reach a container, volume or network of another.
"""

import hashlib
import json
import os
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import psycopg
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

from failure_lab.paths import DEFAULT_ARTIFACTS_DIR, REPO_ROOT

PROJECT = "failure-lab-streaming"
COMPOSE_FILE = REPO_ROOT / "infra" / "streaming" / "compose.yaml"
CONNECT_FILE = REPO_ROOT / "infra" / "streaming" / "connect.Dockerfile"
STATE_DIR = DEFAULT_ARTIFACTS_DIR / "streaming"
PASSWORD_FILE = STATE_DIR / "services.password"
PORTS = {
    name: os.environ.get(f"STREAMING_{name.upper()}_PORT", default)
    for name, default in (("postgres", "35432"), ("kafka", "39092"), ("connect", "38083"))
}
BOOTSTRAP = f"127.0.0.1:{PORTS['kafka']}"
CONNECT = f"http://127.0.0.1:{PORTS['connect']}"


class ServicesError(RuntimeError):
    """The services are not there, or did not do what was asked in time."""


def _password() -> str:
    """Made for this checkout, readable by its owner only, and never part of the evidence."""
    if not PASSWORD_FILE.exists():
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        with open(os.open(PASSWORD_FILE, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
            file.write(secrets.token_urlsafe(24))
    return PASSWORD_FILE.read_text()


def connect_image() -> str:
    """The image of Kafka Connect, named after the file that it is built from.

    Everything in that file is fixed by a hash. So the name in the evidence says what ran, and a
    changed file is another image instead of the old one under the same name.
    """
    return f"failure-lab-connect:{hashlib.sha256(CONNECT_FILE.read_bytes()).hexdigest()[:16]}"


def compose(*arguments: str, capture: bool = False, quiet: bool = False) -> str:
    # The file goes through standard input, because Docker from a snap cannot read every directory.
    done = subprocess.run(
        ["docker", "compose", "--project-name", PROJECT, "--file", "-", *arguments],
        input=COMPOSE_FILE.read_text(),
        env={
            **os.environ,
            "STREAMING_PASSWORD": _password(),
            "STREAMING_CONNECT_IMAGE": connect_image(),
        },
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if quiet else None,
        text=True,
    )
    if done.returncode:
        raise ServicesError(f"docker compose {arguments[0]} failed. {done.stderr or ''}".strip())
    return done.stdout or ""


def up() -> None:
    if any(service["State"] == "running" for service in status()):
        try:
            database().close()
        except psycopg.OperationalError:
            raise ServicesError(
                "services with another password are running, probably started from another "
                "checkout. Remove them first with: failure-lab streaming down"
            ) from None
    _get_images()
    compose("up", "--detach", "--wait", "--wait-timeout", "240")


def _get_images(attempts: int = 3, pause: float = 15) -> None:
    """Get the images that are missing. Only this is tried again, because a registry that does not
    answer says nothing about the lab. Services that do not become healthy are a failure at once."""
    for left in reversed(range(attempts)):
        try:
            # By name, because a pull of everything would ask a registry for the image made here.
            compose("pull", "--policy", "missing", "postgres", "kafka")
            _build_connect()
            return
        except ServicesError as error:
            if not left:
                raise
            print(f"{error} Trying again.", file=sys.stderr)
            time.sleep(pause)


def _build_connect() -> None:
    image = connect_image()
    known = ["docker", "image", "inspect", "--format", "{{.Id}}", image]
    if not subprocess.run(known, capture_output=True).returncode:
        return
    # Through standard input as well. So the build sees that file, and nothing else of this machine.
    build = ["docker", "build", "--load", "--tag", image, "-"]
    if subprocess.run(build, input=CONNECT_FILE.read_bytes()).returncode:
        raise ServicesError("docker build of Kafka Connect failed.")


def down() -> None:
    """Remove the containers of this project and their data. The evidence of experiments stays."""
    compose("down", "--volumes")


def status() -> list[dict]:
    lines = compose("ps", "--all", "--format", "json", capture=True).splitlines()
    return [json.loads(line) for line in lines]


def _require_running(*names: str) -> None:
    running = {s["Service"] for s in status() if s["State"] == "running"}
    if missing := set(names) - running:
        raise ServicesError(
            f"not running: {', '.join(sorted(missing))}. Start with: failure-lab streaming up"
        )


@contextmanager
def exclusive_use() -> Iterator[None]:
    """One capture at a time, because one of the faults stops Kafka Connect for everybody.

    The lock is in PostgreSQL, so it covers whoever uses these services, also from another checkout.
    It ends with the connection, however the process ends.
    """
    _require_running("postgres")
    with database() as db:
        db.execute("select pg_advisory_lock(hashtext(%s))", [PROJECT])
        # Only now: whoever had the lock before may have stopped Kafka Connect on purpose.
        _require_running("postgres", "kafka", "connect")
        wait_until(
            "the services are healthy", lambda: {s["Health"] for s in status()} == {"healthy"}
        )
        yield


def database(name: str = "lab", replication: bool = False) -> psycopg.Connection:
    return psycopg.connect(
        host="127.0.0.1",
        port=PORTS["postgres"],
        user="lab",
        password=_password(),
        dbname=name,
        autocommit=True,
        connect_timeout=10,
        **({"replication": "database"} if replication else {}),
    )


def kafka_admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def connect_api(method: str, path: str, body: dict | None = None):
    request = urllib.request.Request(
        CONNECT + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            text = response.read()
    except urllib.error.HTTPError as error:
        raise ServicesError(
            f"{method} {path}: {error.code} {error.read().decode()[:500]}"
        ) from None
    return json.loads(text) if text else None


def wait_until[T](what: str, condition: Callable[[], T], seconds: float = 90) -> T:
    """Wait for something that can be observed. Time only decides when to give up."""
    deadline = time.monotonic() + seconds
    problem = ""
    while time.monotonic() < deadline:
        try:
            if value := condition():
                return value
        except (
            ServicesError,
            OSError,
            psycopg.Error,
            KafkaException,
        ) as error:  # it may be starting
            problem = f" ({error})"
        time.sleep(0.1)
    raise ServicesError(f"gave up after {seconds:.0f} s waiting until {what}{problem}")


def kill_connect() -> None:
    """The process of Kafka Connect gets SIGKILL, with everything it had not saved yet."""
    compose("kill", "--signal", "SIGKILL", "connect", quiet=True)


def start_connect() -> None:
    compose("start", "connect", quiet=True)
