"""
Debezium Kafka Connect CDC ETL Job:
  bronze.transactions (PostgreSQL WAL)
    ──▶ Debezium PostgreSQL Connector (Kafka Connect)
    ──▶ Kafka Topic (pgserver.bronze.transactions)
    ──▶ Python Consumer
    ──▶ datamart_analytic.transactions (Bulk Upsert / Delete)

Can be executed directly:
    python -m src.jobs.debezium_transactions_etl
or via the main job runner:
    python -m src.main --job-code DEBEZIUM_TRANSACTIONS_ETL
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import os
import signal
import threading
from typing import Any, Dict, List, Optional, Tuple

from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values
import requests

from config.settings import load_config, set_config
from .event_streaming_transactions_etl import UPSERT_DATAMART_SQL
from ..utils.helpers import setup_logging

DELETE_DATAMART_SQL = """
    DELETE FROM datamart_analytic.transactions
    WHERE txn_id = ANY(%s)
"""


def parse_debezium_timestamp(value: Any) -> Optional[datetime]:
    """
    Parse a Debezium timestamp field into a naive UTC ``datetime``.

    Supports:
      - ISO-8601 strings (e.g. ``"2025-08-03T05:39:54"`` or ``"...Z"``)
      - Microseconds since epoch (default Debezium ``MicroTimestamp``)
      - Milliseconds since epoch (``Timestamp``)
    """
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, str):
        cleaned = value.rstrip("Z")
        dt = datetime.fromisoformat(cleaned)
        return dt.replace(tzinfo=None)
    if isinstance(value, (int, float)):
        # Values >= 1e14 are microseconds (since ~1973); smaller >= 1e11 are ms
        if abs(value) >= 1e14:
            seconds = value / 1_000_000.0
        elif abs(value) >= 1e11:
            seconds = value / 1_000.0
        else:
            seconds = float(value)
        return datetime.fromtimestamp(seconds, tz=timezone.utc).replace(tzinfo=None)
    raise ValueError(f"Unsupported timestamp format from Debezium: {value!r}")


def parse_debezium_event(
    msg_value: Optional[Dict[str, Any]],
) -> Optional[Tuple[str, Any]]:
    """
    Parse a Debezium Kafka message value into ``("upsert", row_tuple)`` or
    ``("delete", txn_id)``. Returns ``None`` for tombstones or unknown ops.
    """
    if msg_value is None:
        return None

    payload = msg_value.get("payload", msg_value)
    if not isinstance(payload, dict):
        return None

    op = payload.get("op")
    if op in ("r", "c", "u"):
        after = payload.get("after")
        if not after:
            return None
        amount = after.get("amount")
        if amount is not None:
            amount = Decimal(str(amount))
        updated_at = parse_debezium_timestamp(after.get("updated_at")) or datetime.now()
        row = (
            after["txn_id"],
            after.get("account_id"),
            parse_debezium_timestamp(after.get("txn_date")),
            after.get("txn_type"),
            amount,
            after.get("merchant_category"),
            after.get("channel"),
            after.get("reference_id"),
            after.get("status"),
            updated_at,
        )
        return ("upsert", row)

    if op == "d":
        before = payload.get("before") or {}
        txn_id = before.get("txn_id")
        return ("delete", txn_id) if txn_id else None

    return None


def collapse_batch_operations(
    parsed_events: List[Tuple[str, Any]],
) -> Tuple[List[Tuple[Any, ...]], List[str]]:
    """
    Collapse a sequence of parsed events by ``txn_id`` (last operation wins)
    and return ``(upsert_rows, delete_txn_ids)``.
    """
    latest_by_id: Dict[str, Tuple[str, Any]] = {}
    for action, data in parsed_events:
        txn_id = data[0] if action == "upsert" else data
        latest_by_id[txn_id] = (action, data)

    upserts: List[Tuple[Any, ...]] = []
    deletes: List[str] = []
    for action, data in latest_by_id.values():
        if action == "upsert":
            upserts.append(data)
        else:
            deletes.append(data)
    return upserts, deletes


class DebeziumTransactionsETL:
    """
    Consumer ETL job that reads Debezium WAL CDC events from Kafka Connect
    and applies bulk upserts/deletes to ``datamart_analytic.transactions``.
    """

    def __init__(
        self,
        job_code: str = "DEBEZIUM_TRANSACTIONS_ETL",
        repo: Any = None,
        config: Optional[Dict[str, Any]] = None,
        logger: Any = None,
        skip_register: bool = False,
        max_batches: Optional[int] = None,
    ):
        self.job_code = job_code
        self.repo = repo
        self.config = config or {}
        self.logger = (
            logger.getLogger(__name__)
            if hasattr(logger, "getLogger")
            else (logger or logging.getLogger(__name__))
        )
        self.skip_register = skip_register
        self.max_batches = max_batches
        self.stop_event = threading.Event()

        kafka_cfg = self.config.get("KAFKA", {})
        raw_servers = kafka_cfg.get("BOOTSTRAP_SERVERS", "localhost:9094")
        self.bootstrap_servers = (
            [s.strip() for s in raw_servers.split(",") if s.strip()]
            if isinstance(raw_servers, str)
            else list(raw_servers)
        )

        kc_cfg = self.config.get("KAFKA_CONNECT", {})
        self.connect_url = kc_cfg.get("URL", "http://localhost:8083").rstrip("/")
        self.connector_name = kc_cfg.get(
            "CONNECTOR_NAME", "bronze-transactions-pg-cdc"
        )
        self.topic_prefix = kc_cfg.get("TOPIC_PREFIX", "pgserver")
        self.topic = kc_cfg.get("TOPIC", f"{self.topic_prefix}.bronze.transactions")
        self.group_id = kc_cfg.get(
            "GROUP_ID", "datamart-debezium-transactions-group"
        )
        self.auto_offset_reset = kc_cfg.get("AUTO_OFFSET_RESET", "earliest")
        self.consumer_batch_size = int(kc_cfg.get("CONSUMER_BATCH_SIZE", 500))
        self.slot_name = kc_cfg.get("SLOT_NAME", "debezium_transactions_slot")
        self.publication_name = kc_cfg.get(
            "PUBLICATION_NAME", "dbz_transactions_pub"
        )
        self.auto_register = bool(kc_cfg.get("AUTO_REGISTER_CONNECTOR", True))
        self.connector_db_host = kc_cfg.get("DB_HOST", "postgres-db")
        self.connector_db_port = str(kc_cfg.get("DB_PORT", 5432))

    def __enter__(self) -> "DebeziumTransactionsETL":
        self.logger.info("Entering DebeziumTransactionsETL context.")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.stop_event.set()
        self.logger.info("Exiting DebeziumTransactionsETL context.")
        return False

    def _create_pg_connection(self):
        """Create a PostgreSQL connection using DB_*_POST config."""
        return psycopg2.connect(
            host=self.config.get("DB_HOST_POST", "127.0.0.1"),
            port=int(self.config.get("DB_PORT_POST", 5432)),
            dbname=self.config.get("DB_NAME_POST", "belajar_db"),
            user=self.config.get("DB_USER_POST", "postgres"),
            password=self.config.get("DB_PASSWORD_POST", ""),
        )

    def build_connector_payload(self) -> Dict[str, Any]:
        """Build the Debezium PostgreSQL connector configuration payload."""
        return {
            "name": self.connector_name,
            "config": {
                "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
                "database.hostname": self.connector_db_host,
                "database.port": self.connector_db_port,
                "database.user": self.config.get("DB_USER_POST", "postgres"),
                "database.password": self.config.get("DB_PASSWORD_POST", ""),
                "database.dbname": self.config.get("DB_NAME_POST", "belajar_db"),
                "topic.prefix": self.topic_prefix,
                "table.include.list": "bronze.transactions",
                "plugin.name": "pgoutput",
                "slot.name": self.slot_name,
                "publication.name": self.publication_name,
                "decimal.handling.mode": "string",
                "tombstones.on.delete": "true",
                "snapshot.mode": "initial",
            },
        }

    def ensure_connector(self) -> None:
        """Verify or register the Debezium PostgreSQL connector via Kafka Connect REST API."""
        status_url = f"{self.connect_url}/connectors/{self.connector_name}/status"
        no_proxy = {"http": None, "https": None}
        try:
            resp = requests.get(status_url, timeout=10, proxies=no_proxy)
        except requests.RequestException as exc:
            raise RuntimeError(
                f"Cannot reach Kafka Connect at {self.connect_url}. "
                "Ensure the Debezium/Kafka Connect container is running."
            ) from exc

        if resp.status_code == 200:
            state = resp.json().get("connector", {}).get("state", "UNKNOWN")
            self.logger.info(
                "Kafka Connect connector '%s' already exists (state=%s)",
                self.connector_name,
                state,
            )
            return

        if resp.status_code != 404:
            resp.raise_for_status()

        create_url = f"{self.connect_url}/connectors"
        payload = self.build_connector_payload()
        create_resp = requests.post(
            create_url, json=payload, timeout=15, proxies=no_proxy
        )
        create_resp.raise_for_status()
        self.logger.info(
            "Registered Debezium connector '%s' -> topic '%s'",
            self.connector_name,
            self.topic,
        )

    def process(self) -> None:
        """Ensure connector registration and consume Debezium CDC events."""
        if not self.skip_register and self.auto_register:
            self.ensure_connector()

        conn = self._create_pg_connection()
        consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset=self.auto_offset_reset,
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
            max_poll_records=self.consumer_batch_size,
        )

        total_upserted = 0
        total_deleted = 0
        batches = 0
        idle_polls = 0
        try:
            self.logger.info(
                "Debezium consumer started | topic=%s | group_id=%s",
                self.topic,
                self.group_id,
            )
            while not self.stop_event.is_set():
                polled = consumer.poll(
                    timeout_ms=1000,
                    max_records=self.consumer_batch_size,
                )
                if not polled:
                    idle_polls += 1
                    if (
                        self.max_batches is not None
                        and idle_polls >= 3
                    ):
                        self.logger.info(
                            "No new Debezium events for %d polls; exiting bounded run.",
                            idle_polls,
                        )
                        break
                    continue

                idle_polls = 0
                parsed_events: List[Tuple[str, Any]] = []
                for records in polled.values():
                    for msg in records:
                        parsed = parse_debezium_event(msg.value)
                        if parsed is not None:
                            parsed_events.append(parsed)

                upserts, deletes = collapse_batch_operations(parsed_events)
                if not upserts and not deletes:
                    consumer.commit()
                    continue

                with conn.cursor() as cur:
                    if deletes:
                        cur.execute(DELETE_DATAMART_SQL, (deletes,))
                    if upserts:
                        execute_values(cur, UPSERT_DATAMART_SQL, upserts, page_size=500)
                conn.commit()
                consumer.commit()

                total_upserted += len(upserts)
                total_deleted += len(deletes)
                batches += 1
                self.logger.info(
                    "Debezium batch #%d: upserted=%d, deleted=%d (total_upserted=%d, total_deleted=%d)",
                    batches,
                    len(upserts),
                    len(deletes),
                    total_upserted,
                    total_deleted,
                )

                if self.max_batches is not None and batches >= self.max_batches:
                    self.logger.info("Reached max_batches=%d", self.max_batches)
                    break
        except BaseException as exc:
            if not conn.closed:
                conn.rollback()
            self.logger.exception("Debezium consumer failed: %s", exc)
            raise
        finally:
            consumer.close()
            if not conn.closed:
                conn.close()
            self.logger.info(
                "Debezium consumer stopped (upserted=%d, deleted=%d)",
                total_upserted,
                total_deleted,
            )


def main() -> None:
    """CLI entry point for standalone execution."""
    parser = argparse.ArgumentParser(
        description="Debezium Kafka Connect CDC ETL: bronze.transactions -> datamart_analytic.transactions"
    )
    parser.add_argument(
        "--skip-register",
        action="store_true",
        help="Skip Kafka Connect REST API connector registration check.",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Optional max batches before exiting (useful for testing).",
    )
    args = parser.parse_args()

    logging.getLogger().handlers.clear()
    script_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    config = load_config(script_dir)
    set_config(config)
    setup_logging(config, script_dir)

    job = DebeziumTransactionsETL(
        config=config,
        logger=logging,
        skip_register=args.skip_register,
        max_batches=args.max_batches,
    )

    def _handle_signal(signum, _frame):
        logging.getLogger(__name__).info("Received signal %s; shutting down...", signum)
        job.stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    with job as processor:
        processor.process()


if __name__ == "__main__":
    main()
