"""What did readers see at a moment? Three ways to ask the table itself."""

from failure_lab.lakehouse.inspection import Inspection
from failure_lab.lakehouse.memory import ancestors
from failure_lab.validation import State


def answer(strategy: str, now: Inspection, moment_ms: int) -> State | None:
    """None if the table cannot say it. ``now`` is the table as it is when somebody asks."""
    try:
        match strategy:
            case "by-timestamp":
                found = now.table.snapshot_as_of_timestamp(moment_ms)
                return now.state(str(found.snapshot_id)) if found else None
            case "by-lineage":
                # The rule of rollback_to_timestamp, latest_ancestor_before_timestamp.
                earlier = [s for s in ancestors(now.table.metadata) if s.timestamp_ms < moment_ms]
                latest = max(earlier, key=lambda s: s.timestamp_ms, default=None)
                return now.state(str(latest.snapshot_id)) if latest else None
            case "by-version":
                version = version_at(now, moment_ms)
                return version.state(version.current) if version else None
    except FileNotFoundError:
        return None  # an error is an answer too: "I do not have it any more"
    raise ValueError(f"unknown way to ask: {strategy}")


def version_at(now: Inspection, moment_ms: int) -> Inspection | None:
    """The version of the metadata that was the newest one then, by the clocks of the writers."""
    metadata = now.table.metadata
    versions = [(entry.timestamp_ms, entry.metadata_file) for entry in metadata.metadata_log]
    versions.append((metadata.last_updated_ms, now.location))
    earlier = [location for at, location in versions if at <= moment_ms]
    return Inspection(earlier[-1]) if earlier else None
