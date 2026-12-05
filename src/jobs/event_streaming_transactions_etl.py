"""
Realtime Kafka Event Streaming ETL Job:
  bronze.transactions  ──(Kafka Producer)──▶  Kafka Topic  ──(Kafka Consumer)──▶  datamart_analytic.transactions

Streams transaction records from PostgreSQL ``bronze.transactions`` into a
Kafka topic and consumes them in micro-batches to upsert into
``datamart_analytic.transactions`` in real time.

Can be executed directly:
    python -m src.jobs.event_streaming_transactions_etl
or via the main job runner:
    python -m src.main --job-code EVENT_STREAMING_TRANSACTIONS
"""
from __future__ import annotations

import argparse
from datetime import datetime
from decimal import Decimal
import json
import logging
import os
import signal
import sys
import threading
from typing import Any, Dict, List, Optional, Tuple

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
import psycopg2
from psycopg2.extras import execute_values

from config.settings import load_config, set_config
from ..utils.helpers import setup_logging

TRANSACTION_COLUMNS = (
    "txn_id",
    "account_id",
    "txn_date",
    "txn_type",
    "amount",
    "merchant_category",
    "channel",
    "reference_id",
    "status",
    "updated_at",
)

SELECT_BRONZE_SQL = """
    SELECT txn_id, account_id, txn_date, txn_type, amount,
           merchant_category, channel, reference_id, status, updated_at
    FROM bronze.transactions
    WHERE (updated_at, txn_id) > (%s, %s)
    ORDER BY updated_at ASC, txn_id ASC
    LIMIT %s
"""

UPSERT_DATAMART_SQL = """
    INSERT INTO datamart_analytic.transactions (
        txn_id, account_id, txn_date, txn_type, amount,
        merchant_category, channel, reference_id, status, updated_at
    )
    VALUES %s
    ON CONFLICT (txn_id) DO UPDATE SET
        account_id = EXCLUDED.account_id,
        txn_date = EXCLUDED.txn_date,
        txn_type = EXCLUDED.txn_type,
        amount = EXCLUDED.amount,
        merchant_category = EXCLUDED.merchant_category,
        channel = EXCLUDED.channel,
        reference_id = EXCLUDED.reference_id,
        status = EXCLUDED.status,
        updated_at = EXCLUDED.updated_at
"""


def _serialize_row(row: Tuple[Any, ...]) -> Dict[str, Any]:
    """Convert a PostgreSQL tuple from bronze.transactions into a JSON-safe dict."""
    record = dict(zip(TRANSACTION_COLUMNS, row))
    if isinstance(record["txn_date"], datetime):
        record["txn_date"] = record["txn_date"].isoformat()
    if isinstance(record["updated_at"], datetime):
        record["updated_at"] = record["updated_at"].isoformat()
    if isinstance(record["amount"], Decimal):
        record["amount"] = str(record["amount"])
    return record


def _deserialize_record(payload: Dict[str, Any]) -> Tuple[Any, ...]:
    """Convert a JSON event dict into a tuple ordered for UPSERT_DATAMART_SQL."""
    txn_date = payload.get("txn_date")
    if isinstance(txn_date, str) and txn_date:
        txn_date = datetime.fromisoformat(txn_date)
    updated_at = payload.get("updated_at")
    if isinstance(updated_at, str) and updated_at:
        updated_at = datetime.fromisoformat(updated_at)
    elif updated_at is None:
        updated_at = datetime.now()
    amount = payload.get("amount")
    if amount is not None:
        amount = Decimal(str(amount))
    return (
        payload["txn_id"],
        payload.get("account_id"),
        txn_date,
        payload.get("txn_type"),
        amount,
        payload.get("merchant_category"),
        payload.get("channel"),
        payload.get("reference_id"),
        payload.get("status"),
        updated_at,
    )


class EventStreamingTransactionsETL:
    """
    Realtime Kafka streaming ETL from ``bronze.transactions`` to
    ``datamart_analytic.transactions``.
    """

    def __init__(
        self,
        job_code: str = "EVENT_STREAMING_TRANSACTIONS",
        repo: Any = None,
        config: Optional[Dict[str, Any]] = None,
        logger: Any = None,
        mode: str = "both",
        from_beginning: bool = False,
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
        self.mode = mode
        self.from_beginning = from_beginning
        self.max_batches = max_batches
        self.stop_event = threading.Event()
        self._errors: List[BaseException] = []

        kafka_cfg = self.config.get("KAFKA", {})
        raw_servers = kafka_cfg.get("BOOTSTRAP_SERVERS", "localhost:9094")
        self.bootstrap_servers = (
            [s.strip() for s in raw_servers.split(",") if s.strip()]
            if isinstance(raw_servers, str)
            else list(raw_servers)
        )
        self.topic = kafka_cfg.get("TOPIC", "bronze.transactions")
        self.group_id = kafka_cfg.get("GROUP_ID", "datamart-transactions-etl-group")
        self.auto_offset_reset = kafka_cfg.get("AUTO_OFFSET_RESET", "earliest")
        self.producer_batch_size = int(kafka_cfg.get("PRODUCER_BATCH_SIZE", 1000))
        self.consumer_batch_size = int(kafka_cfg.get("CONSUMER_BATCH_SIZE", 500))
        self.poll_interval = float(kafka_cfg.get("POLL_INTERVAL_SECONDS", 1.0))

    def __enter__(self) -> "EventStreamingTransactionsETL":
        self.logger.info("Entering EventStreamingTransactionsETL context.")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.stop_event.set()
        self.logger.info("Exiting EventStreamingTransactionsETL context.")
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

    def _ensure_topic(self) -> None:
        """Create the Kafka topic if it does not already exist."""
        admin = KafkaAdminClient(
            bootstrap_servers=self.bootstrap_servers,
            client_id=f"{self.job_code}-admin",
        )
        try:
            existing = admin.list_topics()
            if self.topic not in existing:
                topic_spec = NewTopic(
                    name=self.topic,
                    num_partitions=3,
                    replication_factor=1,
                )
                admin.create_topics([topic_spec])
                self.logger.info("Created Kafka topic '%s'", self.topic)
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()

    def _get_initial_watermark(self, conn) -> Tuple[datetime, str]:
        """Return starting (updated_at, txn_id) watermark from datamart_analytic.transactions."""
        epoch = datetime(1970, 1, 1)
        if self.from_beginning:
            return epoch, ""
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT updated_at, txn_id
                FROM datamart_analytic.transactions
                ORDER BY updated_at DESC, txn_id DESC
                LIMIT 1
                """
            )
            row = cur.fetchone()
            return (row[0], row[1]) if row else (epoch, "")

    def _run_producer(self) -> None:
        """Poll bronze.transactions incrementally and publish events to Kafka."""
        conn = self._create_pg_connection()
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            linger_ms=20,
            batch_size=65536,
        )
        total_sent = 0
        batches = 0
        idle_polls = 0
        try:
            last_updated_at, last_txn_id = self._get_initial_watermark(conn)
            self.logger.info(
                "Producer started | topic=%s | starting after (updated_at=%s, txn_id='%s')",
                self.topic,
                last_updated_at.isoformat(),
                last_txn_id,
            )

            while not self.stop_event.is_set():
                with conn.cursor() as cur:
                    cur.execute(
                        SELECT_BRONZE_SQL,
                        (last_updated_at, last_txn_id, self.producer_batch_size),
                    )
                    rows = cur.fetchall()
                conn.commit()

                if not rows:
                    idle_polls += 1
                    if self.max_batches is not None and idle_polls >= 3:
                        self.logger.info(
                            "Producer caught up (idle_polls=%d); exiting bounded run.",
                            idle_polls,
                        )
                        break
                    self.stop_event.wait(self.poll_interval)
                    continue

                idle_polls = 0

                for row in rows:
                    record = _serialize_row(row)
                    producer.send(self.topic, key=record["txn_id"], value=record)

                producer.flush()
                last_txn_id = rows[-1][0]
                last_updated_at = rows[-1][-1]
                total_sent += len(rows)
                batches += 1
                self.logger.info(
                    "Producer batch #%d: published %d events (total=%d, last_updated_at=%s, last_txn_id=%s)",
                    batches,
                    len(rows),
                    total_sent,
                    last_updated_at.isoformat(),
                    last_txn_id,
                )

                if self.max_batches is not None and batches >= self.max_batches:
                    self.logger.info("Producer reached max_batches=%d", self.max_batches)
                    break

                if len(rows) < self.producer_batch_size:
                    self.stop_event.wait(self.poll_interval)
        except BaseException as exc:
            self.logger.exception("Producer failed: %s", exc)
            self._errors.append(exc)
            self.stop_event.set()
        finally:
            producer.flush()
            producer.close()
            if not conn.closed:
                conn.close()
            self.logger.info("Producer stopped (total published=%d)", total_sent)

    def _run_consumer(self) -> None:
        """Consume transaction events from Kafka and upsert into datamart_analytic.transactions."""
        conn = self._create_pg_connection()
        consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset=self.auto_offset_reset,
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            max_poll_records=self.consumer_batch_size,
        )
        total_upserted = 0
        batches = 0
        idle_polls = 0
        try:
            self.logger.info(
                "Consumer started | topic=%s | group_id=%s",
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
                            "Consumer caught up (idle_polls=%d); exiting bounded run.",
                            idle_polls,
                        )
                        break
                    continue

                idle_polls = 0
                # Deduplicate by txn_id within the batch so ON CONFLICT DO UPDATE
                # never touches the same primary key twice in one statement.
                deduped: Dict[str, Tuple[Any, ...]] = {}
                for records in polled.values():
                    for msg in records:
                        row_tuple = _deserialize_record(msg.value)
                        deduped[row_tuple[0]] = row_tuple

                if not deduped:
                    continue

                values = list(deduped.values())
                with conn.cursor() as cur:
                    execute_values(cur, UPSERT_DATAMART_SQL, values, page_size=500)
                conn.commit()
                consumer.commit()

                total_upserted += len(values)
                batches += 1
                self.logger.info(
                    "Consumer batch #%d: upserted %d rows into datamart_analytic.transactions (total=%d)",
                    batches,
                    len(values),
                    total_upserted,
                )

                if self.max_batches is not None and batches >= self.max_batches:
                    self.logger.info("Consumer reached max_batches=%d", self.max_batches)
                    break
        except BaseException as exc:
            if not conn.closed:
                conn.rollback()
            self.logger.exception("Consumer failed: %s", exc)
            self._errors.append(exc)
            self.stop_event.set()
        finally:
            consumer.close()
            if not conn.closed:
                conn.close()
            self.logger.info("Consumer stopped (total upserted=%d)", total_upserted)

    def process(self) -> None:
        """Start Kafka topic check and run producer/consumer streaming."""
        self._ensure_topic()

        threads: List[threading.Thread] = []
        if self.mode in ("both", "consumer"):
            threads.append(
                threading.Thread(
                    target=self._run_consumer,
                    name="kafka-transactions-consumer",
                    daemon=False,
                )
            )
        if self.mode in ("both", "producer"):
            threads.append(
                threading.Thread(
                    target=self._run_producer,
                    name="kafka-transactions-producer",
                    daemon=False,
                )
            )

        for t in threads:
            t.start()

        try:
            while any(t.is_alive() for t in threads):
                for t in threads:
                    t.join(timeout=0.5)
        except KeyboardInterrupt:
            self.logger.info("Shutdown signal received; stopping streaming threads...")
            self.stop_event.set()
            for t in threads:
                t.join(timeout=10)

        if self._errors:
            raise self._errors[0]


def main() -> None:
    """CLI entry point for standalone execution."""
    parser = argparse.ArgumentParser(
        description="Realtime Kafka ETL: bronze.transactions -> datamart_analytic.transactions"
    )
    parser.add_argument(
        "--mode",
        choices=("both", "producer", "consumer"),
        default="both",
        help="Run producer, consumer, or both (default: both).",
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Stream from the beginning of bronze.transactions instead of resuming from MAX(txn_id).",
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

    job = EventStreamingTransactionsETL(
        config=config,
        logger=logging,
        mode=args.mode,
        from_beginning=args.from_beginning,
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
