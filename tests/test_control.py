import pytest

from failure_lab.control import create_control, publication_blockers, record_status


@pytest.mark.parametrize(
    ("statuses", "blocking"),
    [
        ([("a", "transformed"), ("b", "transformed")], []),
        ([("a", "transformed"), ("b", "accepted")], [2]),  # its models may be half done
        ([("a", "rejected"), ("b", "transformed")], [1]),
        ([("a", "unverifiable"), ("b", "transformed")], [1]),
        ([("a", "rejected"), ("a", "accepted")], [1, 2]),
        ([("a", "rejected"), ("a", "rejected"), ("a", "transformed")], []),
        ([("a", "transformed"), ("a", "rejected")], [2]),  # a good copy before does not count
    ],
)
def test_what_blocks_a_publication(tmp_path, statuses, blocking):
    database = tmp_path / "lab.duckdb"
    create_control(database)
    for seq, (batch_id, status) in enumerate(statuses, start=1):
        record_status(database, seq, batch_id, status)
    assert [b["delivery_seq"] for b in publication_blockers(database)] == blocking
