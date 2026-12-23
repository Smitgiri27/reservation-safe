"""Concurrency-safe Inventory Reservation System."""

from .db import get_connection, init_db, write_transaction
from .exceptions import (
    AlreadyExistsError,
    DatabaseError,
    InsufficientStockError,
    InvalidStateError,
    NotFoundError,
    ReservationSystemError,
    ValidationError,
)
from .models import (
    RETENTION_YEARS,
    VALID_RESERVATION_STATUSES,
    AuditLogEntry,
    ExpiryRunResult,
    Product,
    Reservation,
)
from .service import ReservationService

# Lazy-load ExpiryWorker (PEP 562) so `python -m reservation_system.worker`
# runs cleanly without a runpy RuntimeWarning.
def __getattr__(name: str):
    if name == "ExpiryWorker":
        from .worker import ExpiryWorker

        return ExpiryWorker
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

__all__ = [
    "AlreadyExistsError",
    "AuditLogEntry",
    "DatabaseError",
    "ExpiryRunResult",
    "ExpiryWorker",
    "InsufficientStockError",
    "InvalidStateError",
    "NotFoundError",
    "Product",
    "RETENTION_YEARS",
    "Reservation",
    "ReservationService",
    "ReservationSystemError",
    "VALID_RESERVATION_STATUSES",
    "ValidationError",
    "get_connection",
    "init_db",
    "write_transaction",
]
