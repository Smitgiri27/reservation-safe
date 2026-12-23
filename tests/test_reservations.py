"""Unit tests for core reservation, validation, expiry, and rollback behavior."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
import time

import pytest

from reservation_system import (
    AlreadyExistsError,
    ExpiryWorker,
    InsufficientStockError,
    InvalidStateError,
    NotFoundError,
    ReservationService,
    ValidationError,
    get_connection,
    write_transaction,
)
from reservation_system.models import parse_utc, utc_now


@pytest.fixture
def service(tmp_path: Path) -> ReservationService:
    """Create an isolated temporary SQLite-backed ReservationService per test."""
    db_file = tmp_path / "test_reservations.db"
    return ReservationService(db_path=db_file, default_expiry_seconds=60)


def test_successful_reservation_updates_stock_and_writes_audit(service: ReservationService) -> None:
    service.create_product("P1", "Mechanical Keyboard", total_stock=10)

    reservation = service.reserve_stock("P1", quantity=3, expiry_seconds=120)

    assert reservation.product_id == "P1"
    assert reservation.quantity == 3
    assert reservation.status == "active"
    assert reservation.is_deleted is False
    assert parse_utc(reservation.expires_at) > parse_utc(reservation.created_at)

    product = service.get_product("P1")
    assert product.total_stock == 10
    assert product.available_stock == 7

    logs = service.get_audit_logs(reservation_id=reservation.reservation_id)
    assert len(logs) == 1
    assert logs[0].event_type == "RESERVATION_CREATED"
    assert logs[0].quantity_delta == -3
    assert logs[0].available_stock_before == 10
    assert logs[0].available_stock_after == 7


def test_reservation_rejected_when_stock_is_insufficient(service: ReservationService) -> None:
    service.create_product("P2", "Gaming Mouse", total_stock=2)

    with pytest.raises(InsufficientStockError):
        service.reserve_stock("P2", quantity=5)

    product = service.get_product("P2")
    assert product.available_stock == 2
    assert service.list_reservations(product_id="P2") == []


@pytest.mark.parametrize("bad_quantity", [0, -1, -100, 1.5, "2", None, True, False])
def test_invalid_and_zero_quantities_rejected(
    service: ReservationService,
    bad_quantity: object,
) -> None:
    service.create_product("P3", "USB-C Hub", total_stock=10)

    with pytest.raises(ValidationError):
        service.reserve_stock("P3", quantity=bad_quantity)  # type: ignore[arg-type]

    assert service.get_product("P3").available_stock == 10


@pytest.mark.parametrize("bad_id", ["", "   ", None, 123])
def test_invalid_or_missing_ids_rejected(service: ReservationService, bad_id: object) -> None:
    with pytest.raises(ValidationError):
        service.create_product(bad_id, "Monitor", total_stock=5)  # type: ignore[arg-type]

    with pytest.raises(ValidationError):
        service.reserve_stock(bad_id, quantity=1)  # type: ignore[arg-type]

    with pytest.raises(NotFoundError):
        service.reserve_stock("DOES_NOT_EXIST", quantity=1)


def test_duplicate_product_and_invalid_status_filter_rejected(service: ReservationService) -> None:
    service.create_product("P4", "Laptop Stand", total_stock=4)

    with pytest.raises(AlreadyExistsError):
        service.create_product("P4", "Laptop Stand Duplicate", total_stock=4)

    with pytest.raises(ValidationError):
        service.list_reservations(status="unknown_status")


def test_cancel_reservation_releases_stock_exactly_once(service: ReservationService) -> None:
    service.create_product("P5", "Webcam", total_stock=5)
    res = service.reserve_stock("P5", quantity=2)

    cancelled = service.cancel_reservation(res.reservation_id)
    assert cancelled.status == "cancelled"
    assert cancelled.cancelled_at is not None
    assert service.get_product("P5").available_stock == 5

    with pytest.raises(InvalidStateError):
        service.cancel_reservation(res.reservation_id)

    assert service.get_product("P5").available_stock == 5


def test_expired_reservation_releases_stock(service: ReservationService) -> None:
    service.create_product("P6", "SSD 1TB", total_stock=6)
    res = service.reserve_stock("P6", quantity=4, expiry_seconds=1)
    assert service.get_product("P6").available_stock == 2

    future_time = utc_now() + timedelta(seconds=5)
    worker = ExpiryWorker(service, interval_seconds=1.0)
    result = worker.run_once(as_of=future_time)

    assert result.checked == 1
    assert result.expired == 1
    assert result.released_units == 4
    assert result.errors == ()

    updated_res = service.get_reservation(res.reservation_id)
    assert updated_res.status == "expired"
    assert updated_res.expired_at is not None
    assert service.get_product("P6").available_stock == 6

    audit_events = [e.event_type for e in service.get_audit_logs(reservation_id=res.reservation_id)]
    assert audit_events == ["RESERVATION_CREATED", "RESERVATION_EXPIRED"]


def test_running_expiry_worker_twice_does_not_release_stock_twice(
    service: ReservationService,
) -> None:
    service.create_product("P7", "Headphones", total_stock=10)
    service.reserve_stock("P7", quantity=3, expiry_seconds=1)
    service.reserve_stock("P7", quantity=2, expiry_seconds=1)
    assert service.get_product("P7").available_stock == 5

    future_time = utc_now() + timedelta(seconds=10)
    worker = ExpiryWorker(service, interval_seconds=1.0)

    first = worker.run_once(as_of=future_time)
    second = worker.run_once(as_of=future_time)

    assert first.expired == 2
    assert first.released_units == 5
    assert second.checked == 0
    assert second.expired == 0
    assert second.released_units == 0

    product = service.get_product("P7")
    assert product.available_stock == 10
    assert product.total_stock == 10


def test_background_expiry_worker_thread_expires_due_reservation(
    service: ReservationService,
) -> None:
    service.create_product("P8", "Power Bank", total_stock=3)
    res = service.reserve_stock("P8", quantity=2, expiry_seconds=1)
    assert service.get_product("P8").available_stock == 1

    worker = ExpiryWorker(service, interval_seconds=0.2)
    worker.start()
    try:
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            if service.get_reservation(res.reservation_id).status == "expired":
                break
            time.sleep(0.1)
    finally:
        worker.stop()

    assert service.get_reservation(res.reservation_id).status == "expired"
    assert service.get_product("P8").available_stock == 3


def test_database_rollback_preserves_consistent_stock_on_failure(
    service: ReservationService,
) -> None:
    service.create_product("P9", "Graphics Card", total_stock=5)

    # Simulate a mid-transaction crash after decrementing stock.
    conn = get_connection(service.db_path)
    try:
        with pytest.raises(RuntimeError, match="Simulated mid-transaction failure"):
            with write_transaction(conn):
                conn.execute(
                    "UPDATE products SET available_stock = available_stock - 3 WHERE product_id = ?",
                    ("P9",),
                )
                raise RuntimeError("Simulated mid-transaction failure")
    finally:
        conn.close()

    product = service.get_product("P9")
    assert product.available_stock == 5
    assert product.total_stock == 5

    # Also verify duplicate reservation_id rolls back the stock decrement in service layer.
    first = service.reserve_stock("P9", quantity=2, reservation_id="FIXED-RES-1")
    assert first.reservation_id == "FIXED-RES-1"
    assert service.get_product("P9").available_stock == 3

    with pytest.raises(AlreadyExistsError):
        service.reserve_stock("P9", quantity=2, reservation_id="FIXED-RES-1")

    assert service.get_product("P9").available_stock == 3
    assert len(service.list_reservations(product_id="P9")) == 1
    assert len(service.get_audit_logs(product_id="P9", event_type="RESERVATION_CREATED")) == 1


def test_adjust_stock_prevents_negative_stock(service: ReservationService) -> None:
    service.create_product("P10", "Desk Lamp", total_stock=4)
    service.reserve_stock("P10", quantity=3)

    with pytest.raises(InsufficientStockError):
        service.adjust_stock("P10", delta=-2)

    updated = service.adjust_stock("P10", delta=6)
    assert updated.total_stock == 10
    assert updated.available_stock == 7
