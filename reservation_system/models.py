"""Data models, constants, and UTC timestamp helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import sqlite3
from typing import Any

VALID_RESERVATION_STATUSES: frozenset[str] = frozenset(
    {"active", "expired", "cancelled"}
)
VALID_ENTITY_TYPES: frozenset[str] = frozenset({"product", "reservation"})
RETENTION_YEARS: int = 7

# Fixed-width UTC ISO-8601 format so SQLite text comparisons match chronology.
_UTC_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def format_utc(dt: datetime) -> str:
    """Format a datetime as a fixed-width UTC ISO-8601 string."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime(_UTC_FORMAT)


def parse_utc(value: str) -> datetime:
    """Parse an ISO-8601 UTC timestamp string into a timezone-aware datetime."""
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def calculate_retention_until(dt: datetime, years: int = RETENTION_YEARS) -> datetime:
    """Add ``years`` calendar years to a UTC datetime, clamping Feb 29 to Feb 28."""
    utc_dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    target_year = utc_dt.year + years
    try:
        return utc_dt.replace(year=target_year)
    except ValueError:
        # Handle leap day (Feb 29) when target year is not a leap year.
        return utc_dt.replace(year=target_year, day=28)


@dataclass(frozen=True)
class Product:
    """Represents an inventory product record."""

    product_id: str
    name: str
    total_stock: int
    available_stock: int
    created_at: str
    updated_at: str
    is_deleted: bool
    deleted_at: str | None
    retention_until: str | None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Product:
        """Build a Product instance from a sqlite3.Row."""
        return cls(
            product_id=row["product_id"],
            name=row["name"],
            total_stock=int(row["total_stock"]),
            available_stock=int(row["available_stock"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            is_deleted=bool(row["is_deleted"]),
            deleted_at=row["deleted_at"],
            retention_until=row["retention_until"],
        )


@dataclass(frozen=True)
class Reservation:
    """Represents a stock reservation record."""

    reservation_id: str
    product_id: str
    quantity: int
    status: str
    created_at: str
    updated_at: str
    expires_at: str
    expired_at: str | None
    cancelled_at: str | None
    is_deleted: bool
    deleted_at: str | None
    retention_until: str | None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Reservation:
        """Build a Reservation instance from a sqlite3.Row."""
        return cls(
            reservation_id=row["reservation_id"],
            product_id=row["product_id"],
            quantity=int(row["quantity"]),
            status=row["status"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            expires_at=row["expires_at"],
            expired_at=row["expired_at"],
            cancelled_at=row["cancelled_at"],
            is_deleted=bool(row["is_deleted"]),
            deleted_at=row["deleted_at"],
            retention_until=row["retention_until"],
        )


@dataclass(frozen=True)
class AuditLogEntry:
    """Represents an immutable, append-only audit log entry."""

    audit_id: int
    event_type: str
    entity_type: str
    entity_id: str
    product_id: str | None
    reservation_id: str | None
    quantity_delta: int | None
    available_stock_before: int | None
    available_stock_after: int | None
    details: dict[str, Any]
    created_at: str

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> AuditLogEntry:
        """Build an AuditLogEntry instance from a sqlite3.Row."""
        raw_details = row["details"]
        parsed_details = json.loads(raw_details) if raw_details else {}
        return cls(
            audit_id=int(row["audit_id"]),
            event_type=row["event_type"],
            entity_type=row["entity_type"],
            entity_id=row["entity_id"],
            product_id=row["product_id"],
            reservation_id=row["reservation_id"],
            quantity_delta=row["quantity_delta"],
            available_stock_before=row["available_stock_before"],
            available_stock_after=row["available_stock_after"],
            details=parsed_details,
            created_at=row["created_at"],
        )


@dataclass(frozen=True)
class ExpiryRunResult:
    """Summary returned by a single expiry worker sweep."""

    checked: int
    expired: int
    released_units: int
    skipped: int
    errors: tuple[str, ...]
