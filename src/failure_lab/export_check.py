"""Looks for anything private in a generated site, before it is shown to anybody.

It shares nothing with the code that fills the site, and does not trust it. The build removes paths
from error messages; this finds out whether something was left.
"""

import getpass
import os
import re
import socket
from pathlib import Path

from failure_lab.publication import LIST

ALLOWED = {".html", ".css", ".js", ".json", ".svg"}
MAX_BYTES = 50_000_000

PATTERNS = {
    "a path of a user": r"/(?:home|Users)/[\w.-]+|/root/|[A-Za-z]:\\+Users\\+",
    "a temporary path": r"/tmp/\w|/var/folders/",
    "an email address": r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}",
    "a private key": r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    "a token": (
        r"\b(?:gh[pousr]_\w{20,}|github_pat_\w{20,}|AKIA[0-9A-Z]{16}|xox[abprs]-[\w-]{10,}"
        r"|sk-[\w-]{20,}|AIza[\w-]{35}|eyJ[\w-]{10,}\.eyJ[\w-]{10,})"
    ),
    "a password in an address": r"\w+://[^\s/:@\"]+:[^\s/@\"]+@",
}
_SECRET_NAME = re.compile(r"TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL|API_?KEY|PRIVATE_?KEY", re.I)
_COMMON_NAMES = {"runner", "root", "user", "admin", "ubuntu", "localhost"}


def find_problems(directory: Path) -> list[str]:
    """What should not be published, without repeating the private value itself."""
    problems, size = [], 0
    if not (directory / "index.html").is_file():
        return [f"{directory} is not a generated site"]
    private = _private_values()
    for path in sorted(directory.rglob("*")):
        name = path.relative_to(directory)
        if path.is_symlink():
            problems.append(f"{name}: a link, which GitHub Pages does not accept")
        elif path.is_file():
            size += path.stat().st_size
            if path.suffix not in ALLOWED and name != Path(LIST):
                problems.append(f"{name}: an unexpected type of file")
                continue
            text = path.read_text()
            problems += [f"{name}: {what}" for what, p in PATTERNS.items() if re.search(p, text)]
            problems += [f"{name}: {what}" for what, value in private if value in text]
    if size > MAX_BYTES:
        problems.append(f"{size / 1e6:.0f} MB, more than the {MAX_BYTES / 1e6:.0f} MB expected")
    return problems


def _private_values() -> list[tuple[str, str]]:
    """What identifies this machine and its user, and the secrets it was given."""
    names = (("the name of the user", getpass.getuser()), ("the name of the host", _host()))
    found = [(what, n) for what, n in names if len(n) >= 4 and n.lower() not in _COMMON_NAMES]
    return found + [
        (f"the value of ${name}", value)
        for name, value in os.environ.items()
        if _SECRET_NAME.search(name) and len(value) >= 8
    ]


def _host() -> str:
    return socket.gethostname().partition(".")[0]
