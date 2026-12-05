"""Unit tests for DebeziumTransactionsETL."""
from datetime import datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

from src.jobs.debezium_transactions_etl import (
    DebeziumTransactionsETL,
    collapse_batch_operations,
    parse_debezium_event,
    parse_debezium_timestamp,
)


def test_parse_debezium_timestamp_variants():
    assert parse_debezium_timestamp(None) is None
    assert parse_debezium_timestamp("2025-08-03T05:39:54") == datetime(
        2025, 8, 3, 5, 39, 54
    )
    # Microseconds since epoch: 2025-08-03 05:39:54 UTC
    us = int(datetime(2025, 8, 3, 5, 39, 54).timestamp()) * 1_000_000
    parsed = parse_debezium_timestamp(us)
    assert isinstance(parsed, datetime)


def test_parse_debezium_event_upsert_and_delete():
    tombstone = parse_debezium_event(None)
    assert tombstone is None

    create_msg = {
        "schema": {},
        "payload": {
            "op": "c",
            "after": {
                "txn_id": "TXN000000000001",
                "account_id": "ACC001",
                "txn_date": "2025-08-03T05:39:54",
                "txn_type": "PAYMENT",
                "amount": "125000.50",
                "merchant_category": "Utilities",
                "channel": "QRIS",
                "reference_id": "REF1",
                "status": "PENDING",
                "updated_at": "2026-12-05T03:15:00",
            },
        },
    }
    action, row = parse_debezium_event(create_msg)
    assert action == "upsert"
    assert row[0] == "TXN000000000001"
    assert row[4] == Decimal("125000.50")
    assert row[8] == "PENDING"

    delete_msg = {
        "op": "d",
        "before": {"txn_id": "TXN000000000001"},
        "after": None,
    }
    del_action, del_id = parse_debezium_event(delete_msg)
    assert del_action == "delete"
    assert del_id == "TXN000000000001"


def test_collapse_batch_operations_last_write_wins():
    events = [
        ("upsert", ("TXN1", "A1", None, "PAY", Decimal("10"), None, None, None, "PENDING", datetime.now())),
        ("upsert", ("TXN1", "A1", None, "PAY", Decimal("10"), None, None, None, "COMPLETED", datetime.now())),
        ("upsert", ("TXN2", "A2", None, "PAY", Decimal("20"), None, None, None, "PENDING", datetime.now())),
        ("delete", "TXN2"),
    ]
    upserts, deletes = collapse_batch_operations(events)
    assert len(upserts) == 1
    assert upserts[0][0] == "TXN1"
    assert upserts[0][8] == "COMPLETED"
    assert deletes == ["TXN2"]


@patch("src.jobs.debezium_transactions_etl.requests.post")
@patch("src.jobs.debezium_transactions_etl.requests.get")
def test_ensure_connector_registers_when_missing(mock_get, mock_post):
    mock_get.return_value = MagicMock(status_code=404)
    mock_post.return_value = MagicMock(status_code=201)

    job = DebeziumTransactionsETL(config={"KAFKA_CONNECT": {"URL": "http://localhost:8083"}})
    job.ensure_connector()

    mock_get.assert_called_once()
    mock_post.assert_called_once()
    posted_json = mock_post.call_args.kwargs["json"]
    assert posted_json["name"] == "bronze-transactions-pg-cdc"
    assert posted_json["config"]["table.include.list"] == "bronze.transactions"
