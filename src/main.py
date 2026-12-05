"""Main application entry point."""
import argparse
import logging
import os

from config.settings import load_config, set_config

from .db import repository as repo
from .utils.helpers import setup_keyring, setup_logging
from .jobs.sample_push_orders import SamplePushOrdersProcessor
from .jobs.event_streaming_transactions_etl import EventStreamingTransactionsETL
from .jobs.debezium_transactions_etl import DebeziumTransactionsETL

# Registry of available job processors
JOB_REGISTRY = {
    "SAMPLE_PUSH_ORDERS": SamplePushOrdersProcessor,
    "EVENT_STREAMING_TRANSACTIONS": EventStreamingTransactionsETL,
    "DEBEZIUM_TRANSACTIONS_ETL": DebeziumTransactionsETL,
}


def main():
    """Main application function."""
    parser = argparse.ArgumentParser(description="Run ETL jobs.")
    parser.add_argument(
        "--job-code",
        default="SAMPLE_PUSH_ORDERS",
        help="ETL job code to execute.",
    )
    parser.add_argument(
        "--schedule-type",
        default=None,
        help="Override schedule type (daily/weekly/monthly).",
    )
    parser.add_argument(
        "--reference-date",
        default=None,
        help="Override reference date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--output-format",
        default=None,
        help="Override output format (xlsx/csv).",
    )
    args = parser.parse_args()

    logging.getLogger().handlers.clear()
    script_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    config = load_config(script_dir)
    set_config(config)
    setup_logging(config, script_dir)
    setup_keyring()

    # Apply CLI overrides to config
    if args.schedule_type:
        config.setdefault("REPORT", {})["SCHEDULE_TYPE"] = args.schedule_type
    if args.reference_date:
        config.setdefault("REPORT", {})["REFERENCE_DATE"] = args.reference_date
    if args.output_format:
        config.setdefault("REPORT", {})["OUTPUT_FORMAT"] = args.output_format

    # Route to the correct job class
    job_cls = JOB_REGISTRY.get(args.job_code)
    if not job_cls:
        raise ValueError(
            f"Unknown job code '{args.job_code}'. "
            f"Available: {', '.join(JOB_REGISTRY)}"
        )

    with job_cls(args.job_code, repo, config, logging) as processor:
        processor.process()


if __name__ == "__main__":
    main()
