"""Concurrency tests verifying zero overselling and race-safe stock release."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from pathlib import Path
import threading

from reservation_system import (
    ExpiryWorker,
    InsufficientStockError,
    InvalidStateError,
    ReservationService,
)
from reservation_system.models import utc_now


def test_40_parallel_reservations_against_10_items_never_oversells(tmp_path: Path) -> None:
    db_file = tmp_path / "concurrent_40_vs_10.db"
    service = ReservationService(db_path=db_file, default_expiry_seconds=300)
    service.create_product("LIMITED", "Concert Ticket", total_stock=10)

    total_threads = 40
    barrier = threading.Barrier(total_threads)
    successes: list[str] = []
    insufficient_failures: list[str] = []
    unexpected_errors: list[Exception] = []
    result_lock = threading.Lock()

    def attempt_reservation(worker_id: int) -> None:
        # Each thread creates its own service handle and opens an independent SQLite connection.
        thread_service = ReservationService(db_path=db_file, default_expiry_seconds=300)
        barrier.wait(timeout=10)
        try:
            res = thread_service.reserve_stock("LIMITED", quantity=1)
            with result_lock:
                successes.append(res.reservation_id)
        except InsufficientStockError:
            with result_lock:
                insufficient_failures.append(f"worker-{worker_id}")
        except Exception as exc:
            with result_lock:
                unexpected_errors.append(exc)

    with ThreadPoolExecutor(max_workers=total_threads) as pool:
        futures = [pool.submit(attempt_reservation, idx) for idx in range(total_threads)]
        for future in as_completed(futures):
            future.result()

    assert unexpected_errors == []
    assert len(successes) == 10
    assert len(insufficient_failures) == 30

    product = service.get_product("LIMITED")
    assert product.total_stock == 10
    assert product.available_stock == 0
    assert product.available_stock >= 0

    active_reservations = service.list_reservations(product_id="LIMITED", status="active")
    assert len(active_reservations) == 10
    assert sum(r.quantity for r in active_reservations) == 10


def test_parallel_cancel_and_expiry_release_stock_exactly_once(tmp_path: Path) -> None:
    db_file = tmp_path / "cancel_vs_expire.db"
    service = ReservationService(db_path=db_file, default_expiry_seconds=1)
    service.create_product("ITEM-RACE", "Router", total_stock=5)
    reservation = service.reserve_stock("ITEM-RACE", quantity=3, expiry_seconds=1)
    assert service.get_product("ITEM-RACE").available_stock == 2

    future_time = utc_now() + timedelta(seconds=5)
    barrier = threading.Barrier(3)
    outcomes: list[str] = []
    lock = threading.Lock()

    def run_cancel() -> None:
        svc = ReservationService(db_path=db_file)
        barrier.wait(timeout=10)
        try:
            svc.cancel_reservation(reservation.reservation_id)
            with lock:
                outcomes.append("cancelled")
        except InvalidStateError:
            with lock:
                outcomes.append("cancel_skipped")

    def run_expiry(label: str) -> None:
        svc = ReservationService(db_path=db_file)
        worker = ExpiryWorker(svc, interval_seconds=1.0)
        barrier.wait(timeout=10)
        result = worker.run_once(as_of=future_time)
        with lock:
            outcomes.append(f"{label}:{result.expired}")

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(run_cancel),
            pool.submit(run_expiry, "expiry1"),
            pool.submit(run_expiry, "expiry2"),
        ]
        for future in as_completed(futures):
            future.result()

    # Exactly one of cancel or expiry may succeed in releasing the 3 units.
    cancel_wins = 1 if "cancelled" in outcomes else 0
    expiry_wins = sum(1 for item in outcomes if item.endswith(":1"))
    assert cancel_wins + expiry_wins == 1

    product = service.get_product("ITEM-RACE")
    assert product.available_stock == 5
    assert product.total_stock == 5
