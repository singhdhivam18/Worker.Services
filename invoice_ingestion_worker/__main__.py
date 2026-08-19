from __future__ import annotations

import argparse
import logging
import sys

from .config import WorkerConfig
from .worker import InvoiceIngestionWorker


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=("Invoice ingestion worker: ""IMAP -> Azure Blob Storage -> RabbitMQ")
    )

    parser.add_argument(
        "--config",
        default="config.json",
        help="Path to worker configuration JSON file",
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help=(
            "Process one mailbox poll and exit"
        ),
    )

    return parser


def configure_logging(
    level: str,
) -> None:

    logging.basicConfig(
        level=getattr(
            logging,
            level.upper(),
            logging.INFO,
        ),
        format=(
            "%(asctime)s "
            "%(levelname)s "
            "%(name)s "
            "%(message)s"
        ),
    )


def main() -> int:

    parser = build_parser()
    args = parser.parse_args()

    try:
        config = WorkerConfig.from_file(
            args.config
        )

        config.validate()
        configure_logging(
            config.log_level
        )

        logger = logging.getLogger(
            "invoice_ingestion"
        )

        logger.info(
            "invoice_ingestion_worker_starting"
        )

        worker = InvoiceIngestionWorker(
            config
        )

        if args.once:

            logger.info(
                "invoice_ingestion_single_poll"
            )

            worker.poll_once()

        else:

            logger.info(
                "invoice_ingestion_continuous_mode"
            )

            worker.run_forever()

        return 0

    except KeyboardInterrupt:

        logging.getLogger(
            "invoice_ingestion"
        ).info(
            "invoice_ingestion_worker_stopped"
        )

        return 0

    except Exception:

        logging.getLogger(
            "invoice_ingestion"
        ).exception(
            "invoice_ingestion_worker_failed"
        )

        return 1


if __name__ == "__main__":
    sys.exit(main())
