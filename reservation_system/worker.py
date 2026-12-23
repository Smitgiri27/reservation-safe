"""Background worker for expiring active reservations and releasing stock."""

from __future__ import annotations

import argparse
from datetime import datetime
import logging
import os
import threading

from .models import ExpiryRunResult
from .service import ReservationService

logger = logging.getLogger(__name__)


def _get_default_interval() -> float:
    raw = os.environ.get("RESERVATION_WORKER_INTERVAL_SECONDS", "5")
    try:
        value = float(raw)
        return value if value > 0 else 5.0
    except ValueError:
        return 5.0


class ExpiryWorker:
    """Periodically expires overdue active reservations using a stoppable daemon thread."""

    def __init__(
        self,
        service: ReservationService,
        interval_seconds: float | None = None,
    ) -> None:
        self.service = service
        interval = _get_default_interval() if interval_seconds is None else interval_seconds
        if interval <= 0:
            raise ValueError("interval_seconds must be positive (> 0).")
        self.interval_seconds = float(interval)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def is_running(self) -> bool:
        """Return True while the background worker thread is alive."""
        return self._thread is not None and self._thread.is_alive()

    def run_once(self, as_of: datetime | None = None) -> ExpiryRunResult:
        """Execute one fault-tolerant expiry sweep immediately."""
        result = self.service.expire_due_reservations(as_of=as_of)
        logger.info(
            "Expiry sweep complete: checked=%d expired=%d released_units=%d skipped=%d errors=%d",
            result.checked,
            result.expired,
            result.released_units,
            result.skipped,
            len(result.errors),
        )
        return result

    def _loop(self) -> None:
        logger.info("ExpiryWorker started (interval=%.2fs, db=%s)", self.interval_seconds, self.service.db_path)
        while not self._stop_event.is_set():
            try:
                self.run_once()
            except Exception:
                # Keep the worker alive on transient DB or unexpected errors.
                logger.exception("Unexpected error during expiry worker sweep")
            self._stop_event.wait(self.interval_seconds)
        logger.info("ExpiryWorker stopped")

    def start(self) -> None:
        """Start the background expiry thread (no-op if already running)."""
        if self.is_running:
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, name="reservation-expiry-worker", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Signal the worker thread to stop and wait for clean shutdown."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for running the reservation expiry worker."""
    parser = argparse.ArgumentParser(description="Run the Inventory Reservation expiry worker.")
    parser.add_argument("--db", default=None, help="Path to the SQLite database file.")
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        help="Polling interval in seconds (default: RESERVATION_WORKER_INTERVAL_SECONDS or 5).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single expiry sweep and exit.",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("RESERVATION_LOG_LEVEL", "INFO"),
        help="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    service = ReservationService(db_path=args.db)
    worker = ExpiryWorker(service, interval_seconds=args.interval)

    if args.once:
        result = worker.run_once()
        return 1 if result.errors else 0

    worker.start()
    try:
        while True:
            threading.Event().wait(1.0)
    except KeyboardInterrupt:
        logger.info("Received KeyboardInterrupt, shutting down...")
        worker.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
