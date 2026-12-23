"""Tests for soft deletion, safe restoration, audit log immutability, and 7-year retention."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3

import pytest

from reservation_system import (
    InvalidStateError,
    NotFoundError,
    RETENTION_YEARS,
    ReservationService,
    get_connection,
)
from reservation_system.models import calculate_retention_until, parse_utc


@pytest.fixture
def service(tmp_path: Path) -> ReservationService:
    db_file = tmp_path / "test_retention.db"
    return ReservationService(db_path=db_file, default_expiry_seconds=120)


def test_soft_deleted_product_can_be_restored(service: ReservationService) -> None:
    service.create_product("RET-P1", "Studio Monitor", total_stock=8)

    deleted = service.soft_delete_product("RET-P1")
    assert deleted.is_deleted is True
    assert deleted.deleted_at is not None
    assert deleted.retention_until is not None

    deleted_at = parse_utc(deleted.deleted_at)
    retention_until = parse_utc(deleted.retention_until)
    assert retention_until.year - deleted_at.year == RETENTION_YEARS

    with pytest.raises(NotFoundError):
        service.get_product("RET-P1")

    with pytest.raises(InvalidStateError):
        service.reserve_stock("RET-P1", quantity=1)

    assert service.get_product("RET-P1", include_deleted=True).is_deleted is True

    restored = service.restore_product("RET-P1")
    assert restored.is_deleted is False
    assert restored.deleted_at is None
    assert restored.available_stock == 8
    assert restored.total_stock == 8

    # Product accepts reservations again after safe restoration.
    res = service.reserve_stock("RET-P1", quantity=2)
    assert res.status == "active"
    assert service.get_product("RET-P1").available_stock == 6


def test_soft_deleted_reservation_can_be_restored_safely(service: ReservationService) -> None:
    service.create_product("RET-P2", "Audio Interface", total_stock=5)
    res = service.reserve_stock("RET-P2", quantity=2, expiry_seconds=300)
    assert service.get_product("RET-P2").available_stock == 3

    # Soft-deleting an active reservation releases stock exactly once.
    deleted = service.soft_delete_reservation(res.reservation_id)
    assert deleted.is_deleted is True
    assert deleted.status == "cancelled"
    assert deleted.deleted_at is not None
    assert deleted.retention_until is not None
    assert service.get_product("RET-P2").available_stock == 5

    with pytest.raises(NotFoundError):
        service.get_reservation(res.reservation_id)

    # Default restore keeps status='cancelled' so stock is never double-allocated.
    restored = service.restore_reservation(res.reservation_id)
    assert restored.is_deleted is False
    assert restored.deleted_at is None
    assert restored.status == "cancelled"
    assert service.get_product("RET-P2").available_stock == 5


def test_restore_reservation_with_reactivate_validates_parent_and_stock(
    service: ReservationService,
) -> None:
    service.create_product("RET-P3", "Capture Card", total_stock=3)
    res = service.reserve_stock("RET-P3", quantity=2, expiry_seconds=300)
    service.soft_delete_reservation(res.reservation_id)

    # Cannot restore a reservation while its parent product is soft-deleted.
    service.soft_delete_product("RET-P3")
    with pytest.raises(InvalidStateError, match="soft-deleted"):
        service.restore_reservation(res.reservation_id)

    service.restore_product("RET-P3")
    reactivated = service.restore_reservation(res.reservation_id, reactivate=True)
    assert reactivated.is_deleted is False
    assert reactivated.status == "active"
    assert service.get_product("RET-P3").available_stock == 1


def test_audit_history_remains_after_soft_deletion(service: ReservationService) -> None:
    service.create_product("RET-P4", "Microphone", total_stock=10)
    res = service.reserve_stock("RET-P4", quantity=3)
    service.soft_delete_reservation(res.reservation_id)
    service.soft_delete_product("RET-P4")

    product_events = [entry.event_type for entry in service.get_audit_logs(product_id="RET-P4")]
    assert "PRODUCT_CREATED" in product_events
    assert "RESERVATION_CREATED" in product_events
    assert "RESERVATION_CANCELLED" in product_events
    assert "RESERVATION_DELETED" in product_events
    assert "PRODUCT_DELETED" in product_events


def test_database_triggers_block_hard_deletes_and_audit_updates(
    service: ReservationService,
) -> None:
    service.create_product("RET-P5", "SSD Enclosure", total_stock=4)
    res = service.reserve_stock("RET-P5", quantity=1)

    conn = get_connection(service.db_path)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="prohibited"):
            conn.execute("DELETE FROM reservations WHERE reservation_id = ?", (res.reservation_id,))

        with pytest.raises(sqlite3.IntegrityError, match="prohibited"):
            conn.execute("DELETE FROM products WHERE product_id = ?", ("RET-P5",))

        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE audit_logs SET event_type = 'TAMPERED'")

        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM audit_logs")
    finally:
        conn.close()


def test_retention_calculation_handles_leap_day() -> None:
    leap_day = datetime(2028, 2, 29, 12, 0, 0, tzinfo=timezone.utc)
    retention_date = calculate_retention_until(leap_day, years=7)
    assert retention_date == datetime(2035, 2, 28, 12, 0, 0, tzinfo=timezone.utc)
