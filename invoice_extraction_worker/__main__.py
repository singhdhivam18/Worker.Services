from __future__ import annotations

import argparse
import logging
import sys

from .config import WorkerConfig
from .worker import InvoiceExtractionWorker


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Invoice extraction worker: RabbitMQ -> Azure Blob -> AI -> Azure Blob")
    parser.add_argument("--config", default="invoice_extraction_worker/config.json", help="Path to extraction worker configuration JSON")
    parser.add_argument("--once", action="store_true", help="Process at most one message and exit")
    return parser


def configure_logging(level: str) -> None:
    logging.basicConfig(level=getattr(logging, level.upper(), logging.INFO), format="%(asctime)s %(levelname)s %(name)s %(message)s")


def main() -> int:
    args = build_parser().parse_args()
    try:
        config = WorkerConfig.from_file(args.config)
        config.validate()
        configure_logging(config.log_level)
        worker = InvoiceExtractionWorker(config)
        if args.once:
            try:
                worker.poll_once()
            finally:
                worker.close()
        else:
            worker.run_forever()
        return 0
    except KeyboardInterrupt:
        logging.getLogger("invoice_extraction").info("invoice_extraction_worker_stopped")
        return 0
    except Exception:
        logging.getLogger("invoice_extraction").exception("invoice_extraction_worker_failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
