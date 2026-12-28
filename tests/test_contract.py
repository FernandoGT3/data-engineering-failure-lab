import json

import pytest

from failure_lab.contract import MANIFEST_NAME, verify_delivery, write_manifest
from failure_lab.faults import DAMAGES, damage_and_resend, deliver_in_order
from failure_lab.ingestion import land_delivery, publish_batch


@pytest.fixture
def delivered(tmp_path, fixture_batches):
    batch = fixture_batches[1]
    data = tmp_path / "batch-002.parquet"
    publish_batch(batch, data)
    write_manifest(tmp_path, "0002-batch-002", "batch-002", data, len(batch.events))
    return tmp_path


def _edit_manifest(directory, **changes):
    path = directory / MANIFEST_NAME
    path.write_text(json.dumps(json.loads(path.read_text()) | changes))


def test_an_intact_delivery_is_accepted(delivered):
    assert verify_delivery(delivered, "batch-002").status == "accepted"


@pytest.mark.parametrize(
    ("damage", "status", "reasons"),
    [
        (
            "partial",
            "rejected",
            (
                "batch-002.parquet does not match its declared hash",
                "batch-002.parquet has 1 of 3 records",
            ),
        ),
        ("missing-file", "rejected", ("batch-002.parquet is missing",)),
        # The count is right, so a count check alone would accept this one.
        ("altered", "rejected", ("batch-002.parquet does not match its declared hash",)),
        ("missing-manifest", "unverifiable", ("manifest is missing",)),
        ("invalid-manifest", "unverifiable", ("manifest is invalid: JSONDecodeError",)),
    ],
)
def test_every_damage_gets_the_right_verdict(tmp_path, fixture_batches, damage, status, reasons):
    delivery = damage_and_resend(deliver_in_order(fixture_batches), 2, damage)[1]
    directory = land_delivery(delivery, tmp_path).path.parent
    verdict = verify_delivery(directory, "batch-002")
    assert (verdict.status, verdict.reasons) == (status, reasons)


def test_the_damage_cases_cover_the_whole_catalogue():
    assert set(DAMAGES) == {
        "partial",
        "missing-file",
        "altered",
        "missing-manifest",
        "invalid-manifest",
    }


def test_a_file_cut_in_the_middle_is_rejected_as_unreadable(delivered):
    data = delivered / "batch-002.parquet"
    data.write_bytes(data.read_bytes()[:-20])
    verdict = verify_delivery(delivered, "batch-002")
    assert verdict.status == "rejected"
    assert "batch-002.parquet is not readable" in verdict.reasons


@pytest.mark.parametrize(
    "changes",
    [
        {"batch_id": "batch-001"},
        {"manifest_version": 2},
        {"schema_version": 2},
        {"record_count": 4},  # contradicts the files it lists
        {"files": []},
        {"files": "batch-002.parquet"},
        {"files": [{"name": "../batch-002.parquet", "sha256": "x", "record_count": 3}]},
        {"files": [{"name": "batch-002.parquet", "sha256": "", "record_count": 3}]},
    ],
)
def test_a_manifest_that_cannot_be_trusted_proves_nothing(delivered, changes):
    _edit_manifest(delivered, **changes)
    assert verify_delivery(delivered, "batch-002").status == "unverifiable"


@pytest.mark.parametrize("content", ["", "[]", "null", "{}", "not json"])
def test_malformed_manifests_are_unverifiable_and_do_not_crash(delivered, content):
    (delivered / MANIFEST_NAME).write_text(content)
    assert verify_delivery(delivered, "batch-002").status == "unverifiable"
