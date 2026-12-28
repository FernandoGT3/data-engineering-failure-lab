from failure_lab.database import connect
from failure_lab.faults import deliver_in_order, replay_batch
from failure_lab.ingestion import create_bronze, land_delivery, load_bronze, publish_batch


def test_published_files_are_byte_for_byte_reproducible(tmp_path, fixture_batches):
    publish_batch(fixture_batches[0], tmp_path / "a.parquet")
    publish_batch(fixture_batches[0], tmp_path / "b.parquet")
    assert (tmp_path / "a.parquet").read_bytes() == (tmp_path / "b.parquet").read_bytes()


def test_bronze_keeps_both_arrivals_of_a_replayed_batch(tmp_path, fixture_batches):
    landing, database = tmp_path / "landing", tmp_path / "db"
    landing.mkdir()
    create_bronze(database)
    for delivery in replay_batch(deliver_in_order(fixture_batches), 2):
        load_bronze(database, delivery, land_delivery(delivery, landing))

    with connect(database) as connection:
        deliveries = connection.execute(
            "select delivery_seq, batch_id, row_count, file_sha256 "
            "from bronze.deliveries order by delivery_seq"
        ).fetchall()
        copies = connection.execute(
            "select delivery_seq from bronze.order_events where event_id = 'evt-003' order by 1"
        ).fetchall()

    assert [d[:3] for d in deliveries] == [
        (1, "batch-001", 2),
        (2, "batch-002", 3),
        (3, "batch-003", 3),
        (4, "batch-002", 3),
    ]
    assert deliveries[1][3] == deliveries[3][3]  # the very same file arrived twice
    assert copies == [(2,), (4,)]
