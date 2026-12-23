"""Business logic for concurrency-safe inventory reservations."""

from __future__ import annotations

from datetime import datetime, timedelta
import json
import logging
import os
from pathlib import Path
import sqlite3
from typing import Any
import uuid

from .db import get_connection, get_default_busy_timeout_ms, get_default_db_path, init_db, write_transaction
from .exceptions import (
    AlreadyExistsError,
    DatabaseError,
    InsufficientStockError,
    InvalidStateError,
    NotFoundError,
    ValidationError,
)
from .models import (
    RETENTION_YEARS,
    VALID_ENTITY_TYPES,
    VALID_RESERVATION_STATUSES,
    AuditLogEntry,
    ExpiryRunResult,
    Product,
    Reservation,
    calculate_retention_until,
    format_utc,
    parse_utc,
    utc_now,
)

logger = logging.getLogger(__name__)

DEFAULT_EXPIRY_SECONDS = 900  # 15 minutes


def _get_default_expiry_seconds() -> int:
    raw = os.environ.get("RESERVATION_DEFAULT_EXPIRY_SECONDS", str(DEFAULT_EXPIRY_SECONDS))
    try:
        value = int(raw)
        return value if value > 0 else DEFAULT_EXPIRY_SECONDS
    except ValueError:
        return DEFAULT_EXPIRY_SECONDS


def _validate_id(value: object, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValidationError(f"{field_name} must be a non-empty string.")
    cleaned = value.strip()
    if not cleaned:
        raise ValidationError(f"{field_name} must not be empty or whitespace.")
    if len(cleaned) > 128:
        raise ValidationError(f"{field_name} must be at most 128 characters long.")
    return cleaned


def _validate_name(value: object) -> str:
    if not isinstance(value, str):
        raise ValidationError("Product name must be a non-empty string.")
    cleaned = value.strip()
    if not cleaned:
        raise ValidationError("Product name must not be empty or whitespace.")
    if len(cleaned) > 256:
        raise ValidationError("Product name must be at most 256 characters long.")
    return cleaned


def _validate_int(value: object, field_name: str) -> int:
    # Reject booleans explicitly because isinstance(True, int) is True in Python.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError(f"{field_name} must be an integer.")
    return value


def _validate_positive_int(value: object, field_name: str) -> int:
    parsed = _validate_int(value, field_name)
    if parsed <= 0:
        raise ValidationError(f"{field_name} must be a positive integer (> 0).")
    return parsed


def _validate_non_negative_int(value: object, field_name: str) -> int:
    parsed = _validate_int(value, field_name)
    if parsed < 0:
        raise ValidationError(f"{field_name} must be a non-negative integer (>= 0).")
    return parsed


def _validate_status(status: object) -> str:
    if not isinstance(status, str) or status not in VALID_RESERVATION_STATUSES:
        allowed = ", ".join(sorted(VALID_RESERVATION_STATUSES))
        raise ValidationError(f"Invalid reservation status {status!r}. Allowed values: {allowed}.")
    return status


def _validate_entity_type(entity_type: object) -> str:
    if not isinstance(entity_type, str) or entity_type not in VALID_ENTITY_TYPES:
        allowed = ", ".join(sorted(VALID_ENTITY_TYPES))
        raise ValidationError(f"Invalid entity_type {entity_type!r}. Allowed values: {allowed}.")
    return entity_type


def _record_audit(
    conn: sqlite3.Connection,
    *,
    event_type: str,
    entity_type: str,
    entity_id: str,
    product_id: str | None = None,
    reservation_id: str | None = None,
    quantity_delta: int | None = None,
    available_stock_before: int | None = None,
    available_stock_after: int | None = None,
    details: dict[str, Any] | None = None,
    created_at: str | None = None,
) -> None:
    """Append an immutable entry to ``audit_logs`` inside the active transaction."""
    timestamp = created_at or format_utc(utc_now())
    payload = json.dumps(details or {}, sort_keys=True)
    conn.execute(
        """
        INSERT INTO audit_logs (
            event_type, entity_type, entity_id, product_id, reservation_id,
            quantity_delta, available_stock_before, available_stock_after,
            details, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            event_type,
            entity_type,
            entity_id,
            product_id,
            reservation_id,
            quantity_delta,
            available_stock_before,
            available_stock_after,
            payload,
            timestamp,
        ),
    )


class ReservationService:
    """Provides concurrency-safe inventory, reservation, retention, and audit operations."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        default_expiry_seconds: int | None = None,
        busy_timeout_ms: int | None = None,
    ) -> None:
        self.db_path = str(db_path if db_path is not None else get_default_db_path())
        if default_expiry_seconds is None:
            self.default_expiry_seconds = _get_default_expiry_seconds()
        else:
            self.default_expiry_seconds = _validate_positive_int(
                default_expiry_seconds, "default_expiry_seconds"
            )
        if busy_timeout_ms is None:
            self.busy_timeout_ms = get_default_busy_timeout_ms()
        else:
            self.busy_timeout_ms = _validate_positive_int(busy_timeout_ms, "busy_timeout_ms")
        init_db(self.db_path, busy_timeout_ms=self.busy_timeout_ms)

    def _connect(self) -> sqlite3.Connection:
        return get_connection(self.db_path, busy_timeout_ms=self.busy_timeout_ms)

    # ------------------------------------------------------------------
    # Product Operations
    # ------------------------------------------------------------------

    def create_product(self, product_id: str, name: str, total_stock: int) -> Product:
        """Create a new product with ``available_stock == total_stock``."""
        pid = _validate_id(product_id, "product_id")
        clean_name = _validate_name(name)
        stock = _validate_non_negative_int(total_stock, "total_stock")
        now_str = format_utc(utc_now())

        conn = self._connect()
        try:
            with write_transaction(conn):
                try:
                    conn.execute(
                        """
                        INSERT INTO products (
                            product_id, name, total_stock, available_stock,
                            created_at, updated_at, is_deleted, deleted_at, retention_until
                        )
                        VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL)
                        """,
                        (pid, clean_name, stock, stock, now_str, now_str),
                    )
                except sqlite3.IntegrityError as exc:
                    raise AlreadyExistsError(f"Product '{pid}' already exists.") from exc

                _record_audit(
                    conn,
                    event_type="PRODUCT_CREATED",
                    entity_type="product",
                    entity_id=pid,
                    product_id=pid,
                    quantity_delta=stock,
                    available_stock_before=0,
                    available_stock_after=stock,
                    details={"name": clean_name, "total_stock": stock},
                    created_at=now_str,
                )
                row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                return Product.from_row(row)
        finally:
            conn.close()

    def get_product(self, product_id: str, *, include_deleted: bool = False) -> Product:
        """Fetch a product by ID. Raises ``NotFoundError`` if missing (or deleted unless included)."""
        pid = _validate_id(product_id, "product_id")
        conn = self._connect()
        try:
            if include_deleted:
                row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ? AND is_deleted = 0",
                    (pid,),
                ).fetchone()
            if row is None:
                raise NotFoundError(f"Product '{pid}' not found.")
            return Product.from_row(row)
        finally:
            conn.close()

    def list_products(self, *, include_deleted: bool = False) -> list[Product]:
        """List products ordered by creation time and ID."""
        conn = self._connect()
        try:
            if include_deleted:
                rows = conn.execute(
                    "SELECT * FROM products ORDER BY created_at ASC, product_id ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM products WHERE is_deleted = 0 ORDER BY created_at ASC, product_id ASC"
                ).fetchall()
            return [Product.from_row(row) for row in rows]
        finally:
            conn.close()

    def adjust_stock(self, product_id: str, delta: int, *, reason: str = "manual_adjustment") -> Product:
        """Safely adjust ``total_stock`` and ``available_stock`` by ``delta``."""
        pid = _validate_id(product_id, "product_id")
        change = _validate_int(delta, "delta")
        if change == 0:
            raise ValidationError("delta must be a non-zero integer.")
        now_str = format_utc(utc_now())

        conn = self._connect()
        try:
            with write_transaction(conn):
                row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if row is None:
                    raise NotFoundError(f"Product '{pid}' not found.")
                if row["is_deleted"]:
                    raise InvalidStateError(f"Cannot adjust stock for soft-deleted product '{pid}'.")

                before_avail = int(row["available_stock"])
                before_total = int(row["total_stock"])
                after_avail = before_avail + change
                after_total = before_total + change

                if after_avail < 0 or after_total < 0:
                    raise InsufficientStockError(
                        f"Cannot adjust stock by {change}: available={before_avail}, total={before_total}."
                    )

                cursor = conn.execute(
                    """
                    UPDATE products
                    SET total_stock = total_stock + ?,
                        available_stock = available_stock + ?,
                        updated_at = ?
                    WHERE product_id = ?
                      AND is_deleted = 0
                      AND total_stock + ? >= 0
                      AND available_stock + ? >= 0
                    """,
                    (change, change, now_str, pid, change, change),
                )
                if cursor.rowcount != 1:
                    raise DatabaseError(f"Failed to adjust stock atomically for product '{pid}'.")

                _record_audit(
                    conn,
                    event_type="STOCK_ADJUSTED",
                    entity_type="product",
                    entity_id=pid,
                    product_id=pid,
                    quantity_delta=change,
                    available_stock_before=before_avail,
                    available_stock_after=after_avail,
                    details={
                        "reason": reason,
                        "total_stock_before": before_total,
                        "total_stock_after": after_total,
                    },
                    created_at=now_str,
                )
                updated = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                logger.info("Adjusted stock for product=%s delta=%+d available=%d", pid, change, after_avail)
                return Product.from_row(updated)
        finally:
            conn.close()

    def soft_delete_product(self, product_id: str) -> Product:
        """Soft-delete a product without removing any historical or audit records."""
        pid = _validate_id(product_id, "product_id")
        now_dt = utc_now()
        now_str = format_utc(now_dt)
        retention_str = format_utc(calculate_retention_until(now_dt, RETENTION_YEARS))

        conn = self._connect()
        try:
            with write_transaction(conn):
                row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if row is None:
                    raise NotFoundError(f"Product '{pid}' not found.")
                if row["is_deleted"]:
                    raise InvalidStateError(f"Product '{pid}' is already soft-deleted.")

                avail = int(row["available_stock"])
                conn.execute(
                    """
                    UPDATE products
                    SET is_deleted = 1,
                        deleted_at = ?,
                        retention_until = ?,
                        updated_at = ?
                    WHERE product_id = ? AND is_deleted = 0
                    """,
                    (now_str, retention_str, now_str, pid),
                )
                _record_audit(
                    conn,
                    event_type="PRODUCT_DELETED",
                    entity_type="product",
                    entity_id=pid,
                    product_id=pid,
                    quantity_delta=0,
                    available_stock_before=avail,
                    available_stock_after=avail,
                    details={"retention_until": retention_str, "retention_years": RETENTION_YEARS},
                    created_at=now_str,
                )
                updated = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                logger.info("Soft-deleted product=%s retention_until=%s", pid, retention_str)
                return Product.from_row(updated)
        finally:
            conn.close()

    def restore_product(self, product_id: str) -> Product:
        """Restore a soft-deleted product after validating stock invariants."""
        pid = _validate_id(product_id, "product_id")
        now_str = format_utc(utc_now())

        conn = self._connect()
        try:
            with write_transaction(conn):
                row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if row is None:
                    raise NotFoundError(f"Product '{pid}' not found.")
                if not row["is_deleted"]:
                    raise InvalidStateError(f"Product '{pid}' is not soft-deleted.")

                total = int(row["total_stock"])
                avail = int(row["available_stock"])
                if total < 0 or avail < 0 or avail > total:
                    raise InvalidStateError(
                        f"Cannot restore product '{pid}' due to inconsistent stock "
                        f"(available={avail}, total={total})."
                    )

                previous_retention = row["retention_until"]
                previous_deleted_at = row["deleted_at"]
                conn.execute(
                    """
                    UPDATE products
                    SET is_deleted = 0,
                        deleted_at = NULL,
                        retention_until = NULL,
                        updated_at = ?
                    WHERE product_id = ? AND is_deleted = 1
                    """,
                    (now_str, pid),
                )
                _record_audit(
                    conn,
                    event_type="PRODUCT_RESTORED",
                    entity_type="product",
                    entity_id=pid,
                    product_id=pid,
                    quantity_delta=0,
                    available_stock_before=avail,
                    available_stock_after=avail,
                    details={
                        "previous_deleted_at": previous_deleted_at,
                        "previous_retention_until": previous_retention,
                    },
                    created_at=now_str,
                )
                updated = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                logger.info("Restored product=%s available=%d/%d", pid, avail, total)
                return Product.from_row(updated)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Reservation Operations
    # ------------------------------------------------------------------

    def reserve_stock(
        self,
        product_id: str,
        quantity: int,
        expiry_seconds: int | None = None,
        reservation_id: str | None = None,
    ) -> Reservation:
        """Atomically reserve ``quantity`` units of a product inside ``BEGIN IMMEDIATE``."""
        pid = _validate_id(product_id, "product_id")
        qty = _validate_positive_int(quantity, "quantity")
        ttl = (
            self.default_expiry_seconds
            if expiry_seconds is None
            else _validate_positive_int(expiry_seconds, "expiry_seconds")
        )
        rid = str(uuid.uuid4()) if reservation_id is None else _validate_id(reservation_id, "reservation_id")

        now_dt = utc_now()
        now_str = format_utc(now_dt)
        expires_str = format_utc(now_dt + timedelta(seconds=ttl))

        conn = self._connect()
        try:
            with write_transaction(conn):
                product_row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if product_row is None:
                    raise NotFoundError(f"Product '{pid}' not found.")
                if product_row["is_deleted"]:
                    raise InvalidStateError(f"Product '{pid}' is soft-deleted and cannot be reserved.")

                before_avail = int(product_row["available_stock"])
                if before_avail < qty:
                    raise InsufficientStockError(
                        f"Insufficient stock for product '{pid}': requested={qty}, available={before_avail}."
                    )

                # Guarded atomic decrement ensures stock can never go negative.
                cursor = conn.execute(
                    """
                    UPDATE products
                    SET available_stock = available_stock - ?,
                        updated_at = ?
                    WHERE product_id = ?
                      AND is_deleted = 0
                      AND available_stock >= ?
                    """,
                    (qty, now_str, pid, qty),
                )
                if cursor.rowcount != 1:
                    raise InsufficientStockError(
                        f"Insufficient stock for product '{pid}': requested={qty}."
                    )

                after_avail = before_avail - qty
                try:
                    conn.execute(
                        """
                        INSERT INTO reservations (
                            reservation_id, product_id, quantity, status,
                            created_at, updated_at, expires_at,
                            expired_at, cancelled_at,
                            is_deleted, deleted_at, retention_until
                        )
                        VALUES (?, ?, ?, 'active', ?, ?, ?, NULL, NULL, 0, NULL, NULL)
                        """,
                        (rid, pid, qty, now_str, now_str, expires_str),
                    )
                except sqlite3.IntegrityError as exc:
                    raise AlreadyExistsError(f"Reservation '{rid}' already exists.") from exc

                _record_audit(
                    conn,
                    event_type="RESERVATION_CREATED",
                    entity_type="reservation",
                    entity_id=rid,
                    product_id=pid,
                    reservation_id=rid,
                    quantity_delta=-qty,
                    available_stock_before=before_avail,
                    available_stock_after=after_avail,
                    details={"quantity": qty, "expires_at": expires_str, "expiry_seconds": ttl},
                    created_at=now_str,
                )
                row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                logger.info(
                    "Reserved product=%s reservation=%s qty=%d available=%d",
                    pid,
                    rid,
                    qty,
                    after_avail,
                )
                return Reservation.from_row(row)
        finally:
            conn.close()

    def get_reservation(self, reservation_id: str, *, include_deleted: bool = False) -> Reservation:
        """Fetch a reservation by ID."""
        rid = _validate_id(reservation_id, "reservation_id")
        conn = self._connect()
        try:
            if include_deleted:
                row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ? AND is_deleted = 0",
                    (rid,),
                ).fetchone()
            if row is None:
                raise NotFoundError(f"Reservation '{rid}' not found.")
            return Reservation.from_row(row)
        finally:
            conn.close()

    def list_reservations(
        self,
        *,
        product_id: str | None = None,
        status: str | None = None,
        include_deleted: bool = False,
    ) -> list[Reservation]:
        """List reservations with optional filtering by product ID, status, and soft-delete state."""
        clauses: list[str] = []
        params: list[Any] = []

        if not include_deleted:
            clauses.append("is_deleted = 0")
        if product_id is not None:
            clauses.append("product_id = ?")
            params.append(_validate_id(product_id, "product_id"))
        if status is not None:
            clauses.append("status = ?")
            params.append(_validate_status(status))

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM reservations {where_sql} ORDER BY created_at ASC, reservation_id ASC"

        conn = self._connect()
        try:
            rows = conn.execute(sql, params).fetchall()
            return [Reservation.from_row(row) for row in rows]
        finally:
            conn.close()

    def cancel_reservation(self, reservation_id: str) -> Reservation:
        """Cancel an active reservation and release its stock exactly once."""
        rid = _validate_id(reservation_id, "reservation_id")
        now_str = format_utc(utc_now())

        conn = self._connect()
        try:
            with write_transaction(conn):
                res_row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                if res_row is None:
                    raise NotFoundError(f"Reservation '{rid}' not found.")
                if res_row["is_deleted"]:
                    raise InvalidStateError(f"Reservation '{rid}' is soft-deleted.")

                # Conditional update ensures stock can only be released once.
                cursor = conn.execute(
                    """
                    UPDATE reservations
                    SET status = 'cancelled',
                        cancelled_at = ?,
                        updated_at = ?
                    WHERE reservation_id = ?
                      AND status = 'active'
                      AND is_deleted = 0
                    """,
                    (now_str, now_str, rid),
                )
                if cursor.rowcount != 1:
                    raise InvalidStateError(
                        f"Reservation '{rid}' cannot be cancelled from status '{res_row['status']}'."
                    )

                pid = res_row["product_id"]
                qty = int(res_row["quantity"])
                prod_row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if prod_row is None:
                    raise DatabaseError(f"Parent product '{pid}' missing for reservation '{rid}'.")

                before_avail = int(prod_row["available_stock"])
                after_avail = before_avail + qty
                upd_cursor = conn.execute(
                    """
                    UPDATE products
                    SET available_stock = available_stock + ?,
                        updated_at = ?
                    WHERE product_id = ?
                      AND available_stock + ? <= total_stock
                    """,
                    (qty, now_str, pid, qty),
                )
                if upd_cursor.rowcount != 1:
                    raise DatabaseError(
                        f"Stock consistency guard failed while cancelling reservation '{rid}'."
                    )

                _record_audit(
                    conn,
                    event_type="RESERVATION_CANCELLED",
                    entity_type="reservation",
                    entity_id=rid,
                    product_id=pid,
                    reservation_id=rid,
                    quantity_delta=qty,
                    available_stock_before=before_avail,
                    available_stock_after=after_avail,
                    details={"previous_status": "active", "new_status": "cancelled"},
                    created_at=now_str,
                )
                updated = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                logger.info(
                    "Cancelled reservation=%s product=%s released=%d available=%d",
                    rid,
                    pid,
                    qty,
                    after_avail,
                )
                return Reservation.from_row(updated)
        finally:
            conn.close()

    def expire_reservation(self, reservation_id: str, as_of: datetime | None = None) -> int:
        """Expire a single active due reservation atomically.

        Returns the number of stock units released (``0`` if already expired,
        cancelled, or not yet due).
        """
        rid = _validate_id(reservation_id, "reservation_id")
        now_dt = utc_now() if as_of is None else as_of
        now_str = format_utc(now_dt)

        conn = self._connect()
        try:
            with write_transaction(conn):
                cursor = conn.execute(
                    """
                    UPDATE reservations
                    SET status = 'expired',
                        expired_at = ?,
                        updated_at = ?
                    WHERE reservation_id = ?
                      AND status = 'active'
                      AND expires_at <= ?
                    """,
                    (now_str, now_str, rid, now_str),
                )
                if cursor.rowcount != 1:
                    return 0

                res_row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                pid = res_row["product_id"]
                qty = int(res_row["quantity"])

                prod_row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if prod_row is None:
                    raise DatabaseError(f"Parent product '{pid}' missing for reservation '{rid}'.")

                before_avail = int(prod_row["available_stock"])
                after_avail = before_avail + qty
                upd_cursor = conn.execute(
                    """
                    UPDATE products
                    SET available_stock = available_stock + ?,
                        updated_at = ?
                    WHERE product_id = ?
                      AND available_stock + ? <= total_stock
                    """,
                    (qty, now_str, pid, qty),
                )
                if upd_cursor.rowcount != 1:
                    raise DatabaseError(
                        f"Stock consistency guard failed while expiring reservation '{rid}'."
                    )

                _record_audit(
                    conn,
                    event_type="RESERVATION_EXPIRED",
                    entity_type="reservation",
                    entity_id=rid,
                    product_id=pid,
                    reservation_id=rid,
                    quantity_delta=qty,
                    available_stock_before=before_avail,
                    available_stock_after=after_avail,
                    details={
                        "previous_status": "active",
                        "new_status": "expired",
                        "expires_at": res_row["expires_at"],
                    },
                    created_at=now_str,
                )
                logger.info(
                    "Expired reservation=%s product=%s released=%d available=%d",
                    rid,
                    pid,
                    qty,
                    after_avail,
                )
                return qty
        finally:
            conn.close()

    def expire_due_reservations(self, as_of: datetime | None = None) -> ExpiryRunResult:
        """Scan for due active reservations and expire each in its own transaction."""
        now_dt = utc_now() if as_of is None else as_of
        now_str = format_utc(now_dt)

        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT reservation_id
                FROM reservations
                WHERE status = 'active' AND expires_at <= ?
                ORDER BY expires_at ASC, reservation_id ASC
                """,
                (now_str,),
            ).fetchall()
            candidate_ids = [row["reservation_id"] for row in rows]
        finally:
            conn.close()

        expired = 0
        released_units = 0
        skipped = 0
        errors: list[str] = []

        for rid in candidate_ids:
            try:
                released = self.expire_reservation(rid, as_of=now_dt)
                if released > 0:
                    expired += 1
                    released_units += released
                else:
                    skipped += 1
            except Exception as exc:
                logger.exception("Error expiring reservation %s", rid)
                errors.append(f"{rid}: {exc}")

        return ExpiryRunResult(
            checked=len(candidate_ids),
            expired=expired,
            released_units=released_units,
            skipped=skipped,
            errors=tuple(errors),
        )

    def soft_delete_reservation(self, reservation_id: str) -> Reservation:
        """Soft-delete a reservation without deleting its record or audit history.

        If the reservation is still ``active``, it is atomically transitioned to
        ``cancelled`` and its held stock is released exactly once so inventory is
        never leaked behind a deleted record.
        """
        rid = _validate_id(reservation_id, "reservation_id")
        now_dt = utc_now()
        now_str = format_utc(now_dt)
        retention_str = format_utc(calculate_retention_until(now_dt, RETENTION_YEARS))

        conn = self._connect()
        try:
            with write_transaction(conn):
                res_row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                if res_row is None:
                    raise NotFoundError(f"Reservation '{rid}' not found.")
                if res_row["is_deleted"]:
                    raise InvalidStateError(f"Reservation '{rid}' is already soft-deleted.")

                pid = res_row["product_id"]
                qty = int(res_row["quantity"])
                previous_status = res_row["status"]

                prod_row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if prod_row is None:
                    raise DatabaseError(f"Parent product '{pid}' missing for reservation '{rid}'.")

                before_avail = int(prod_row["available_stock"])
                after_avail = before_avail
                released_delta = 0

                if previous_status == "active":
                    upd_cursor = conn.execute(
                        """
                        UPDATE products
                        SET available_stock = available_stock + ?,
                            updated_at = ?
                        WHERE product_id = ?
                          AND available_stock + ? <= total_stock
                        """,
                        (qty, now_str, pid, qty),
                    )
                    if upd_cursor.rowcount != 1:
                        raise DatabaseError(
                            f"Stock consistency guard failed while soft-deleting active reservation '{rid}'."
                        )
                    after_avail = before_avail + qty
                    released_delta = qty

                    conn.execute(
                        """
                        UPDATE reservations
                        SET status = 'cancelled',
                            cancelled_at = ?,
                            is_deleted = 1,
                            deleted_at = ?,
                            retention_until = ?,
                            updated_at = ?
                        WHERE reservation_id = ? AND is_deleted = 0
                        """,
                        (now_str, now_str, retention_str, now_str, rid),
                    )
                    _record_audit(
                        conn,
                        event_type="RESERVATION_CANCELLED",
                        entity_type="reservation",
                        entity_id=rid,
                        product_id=pid,
                        reservation_id=rid,
                        quantity_delta=qty,
                        available_stock_before=before_avail,
                        available_stock_after=after_avail,
                        details={"reason": "soft_delete_active_reservation"},
                        created_at=now_str,
                    )
                else:
                    conn.execute(
                        """
                        UPDATE reservations
                        SET is_deleted = 1,
                            deleted_at = ?,
                            retention_until = ?,
                            updated_at = ?
                        WHERE reservation_id = ? AND is_deleted = 0
                        """,
                        (now_str, retention_str, now_str, rid),
                    )

                _record_audit(
                    conn,
                    event_type="RESERVATION_DELETED",
                    entity_type="reservation",
                    entity_id=rid,
                    product_id=pid,
                    reservation_id=rid,
                    quantity_delta=0,
                    available_stock_before=after_avail,
                    available_stock_after=after_avail,
                    details={
                        "previous_status": previous_status,
                        "stock_released": released_delta,
                        "retention_until": retention_str,
                        "retention_years": RETENTION_YEARS,
                    },
                    created_at=now_str,
                )
                updated = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                logger.info(
                    "Soft-deleted reservation=%s released=%d retention_until=%s",
                    rid,
                    released_delta,
                    retention_str,
                )
                return Reservation.from_row(updated)
        finally:
            conn.close()

    def restore_reservation(self, reservation_id: str, *, reactivate: bool = False) -> Reservation:
        """Restore a soft-deleted reservation after validating product references and stock.

        By default (``reactivate=False``), the record is restored with its safe
        historical status (``cancelled`` or ``expired``) so stock is never silently
        over-allocated. When ``reactivate=True``, a non-expired ``cancelled``
        reservation may be re-activated if the parent product has enough stock.
        """
        rid = _validate_id(reservation_id, "reservation_id")
        now_dt = utc_now()
        now_str = format_utc(now_dt)

        conn = self._connect()
        try:
            with write_transaction(conn):
                res_row = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                if res_row is None:
                    raise NotFoundError(f"Reservation '{rid}' not found.")
                if not res_row["is_deleted"]:
                    raise InvalidStateError(f"Reservation '{rid}' is not soft-deleted.")

                pid = res_row["product_id"]
                qty = int(res_row["quantity"])
                current_status = res_row["status"]
                previous_deleted_at = res_row["deleted_at"]
                previous_retention = res_row["retention_until"]

                prod_row = conn.execute(
                    "SELECT * FROM products WHERE product_id = ?",
                    (pid,),
                ).fetchone()
                if prod_row is None:
                    raise NotFoundError(
                        f"Cannot restore reservation '{rid}': parent product '{pid}' does not exist."
                    )
                if prod_row["is_deleted"]:
                    raise InvalidStateError(
                        f"Cannot restore reservation '{rid}': parent product '{pid}' is soft-deleted."
                    )

                before_avail = int(prod_row["available_stock"])
                after_avail = before_avail
                quantity_delta = 0
                new_status = current_status
                cancelled_at = res_row["cancelled_at"]

                if reactivate:
                    if current_status != "cancelled":
                        raise InvalidStateError(
                            f"Cannot reactivate reservation '{rid}' with status '{current_status}'."
                        )
                    if parse_utc(res_row["expires_at"]) <= now_dt:
                        raise InvalidStateError(
                            f"Cannot reactivate reservation '{rid}': it has already expired."
                        )
                    if before_avail < qty:
                        raise InsufficientStockError(
                            f"Cannot reactivate reservation '{rid}': requested={qty}, available={before_avail}."
                        )

                    upd_cursor = conn.execute(
                        """
                        UPDATE products
                        SET available_stock = available_stock - ?,
                            updated_at = ?
                        WHERE product_id = ?
                          AND is_deleted = 0
                          AND available_stock >= ?
                        """,
                        (qty, now_str, pid, qty),
                    )
                    if upd_cursor.rowcount != 1:
                        raise InsufficientStockError(
                            f"Cannot reactivate reservation '{rid}': insufficient stock."
                        )
                    after_avail = before_avail - qty
                    quantity_delta = -qty
                    new_status = "active"
                    cancelled_at = None

                conn.execute(
                    """
                    UPDATE reservations
                    SET status = ?,
                        cancelled_at = ?,
                        is_deleted = 0,
                        deleted_at = NULL,
                        retention_until = NULL,
                        updated_at = ?
                    WHERE reservation_id = ? AND is_deleted = 1
                    """,
                    (new_status, cancelled_at, now_str, rid),
                )
                _record_audit(
                    conn,
                    event_type="RESERVATION_RESTORED",
                    entity_type="reservation",
                    entity_id=rid,
                    product_id=pid,
                    reservation_id=rid,
                    quantity_delta=quantity_delta,
                    available_stock_before=before_avail,
                    available_stock_after=after_avail,
                    details={
                        "reactivated": reactivate,
                        "previous_status": current_status,
                        "new_status": new_status,
                        "previous_deleted_at": previous_deleted_at,
                        "previous_retention_until": previous_retention,
                    },
                    created_at=now_str,
                )
                updated = conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id = ?",
                    (rid,),
                ).fetchone()
                logger.info(
                    "Restored reservation=%s status=%s reactivated=%s available=%d",
                    rid,
                    new_status,
                    reactivate,
                    after_avail,
                )
                return Reservation.from_row(updated)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Audit Log Queries (Read-Only)
    # ------------------------------------------------------------------

    def get_audit_logs(
        self,
        *,
        entity_type: str | None = None,
        entity_id: str | None = None,
        product_id: str | None = None,
        reservation_id: str | None = None,
        event_type: str | None = None,
    ) -> list[AuditLogEntry]:
        """Return append-only audit log entries matching the supplied filters."""
        clauses: list[str] = []
        params: list[Any] = []

        if entity_type is not None:
            clauses.append("entity_type = ?")
            params.append(_validate_entity_type(entity_type))
        if entity_id is not None:
            clauses.append("entity_id = ?")
            params.append(_validate_id(entity_id, "entity_id"))
        if product_id is not None:
            clauses.append("product_id = ?")
            params.append(_validate_id(product_id, "product_id"))
        if reservation_id is not None:
            clauses.append("reservation_id = ?")
            params.append(_validate_id(reservation_id, "reservation_id"))
        if event_type is not None:
            clauses.append("event_type = ?")
            params.append(_validate_id(event_type, "event_type"))

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM audit_logs {where_sql} ORDER BY audit_id ASC"

        conn = self._connect()
        try:
            rows = conn.execute(sql, params).fetchall()
            return [AuditLogEntry.from_row(row) for row in rows]
        finally:
            conn.close()
