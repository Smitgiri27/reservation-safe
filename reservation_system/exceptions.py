"""Custom exceptions for the Inventory Reservation System."""


class ReservationSystemError(Exception):
    """Base exception for all reservation system errors."""


class ValidationError(ReservationSystemError):
    """Raised when caller input fails validation."""


class NotFoundError(ReservationSystemError):
    """Raised when a requested product or reservation does not exist."""


class AlreadyExistsError(ReservationSystemError):
    """Raised when attempting to create a record with a duplicate identifier."""


class InsufficientStockError(ReservationSystemError):
    """Raised when available stock is lower than the requested quantity."""


class InvalidStateError(ReservationSystemError):
    """Raised when an operation is not valid for the record's current state."""


class DatabaseError(ReservationSystemError):
    """Raised for unexpected database or consistency errors."""
