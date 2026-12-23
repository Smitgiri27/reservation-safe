# Design Document: Inventory Reservation System (`reservation-safe`)

## 1. Purpose & Scope

`reservation-safe` is a concurrency-safe Inventory Reservation System built with Python 3.11+ and SQLite. It solves the classic **overselling race condition**, where multiple users simultaneously try to reserve the last units of a product.

In addition to safe concurrent reservations, the system provides:
- Automatic reservation expiry via a background worker.
- Soft deletion and safe restoration for both products and reservations.
- A seven-year minimum retention posture with database-level hard-delete prevention.
- An append-only audit log recording every reservation and stock event.

---

## 2. Data Model

All timestamps are stored in **UTC** using fixed-width ISO-8601 format (`YYYY-MM-DDTHH:MM:SS.ffffffZ`). Fixed-width UTC formatting allows SQLite string comparisons (`expires_at <= ?`) to behave identically to chronological comparisons.

### 2.1 `products` Table

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `product_id` | `TEXT` | `PRIMARY KEY` | Unique product identifier |
| `name` | `TEXT` | `NOT NULL` | Human-readable product name |
| `total_stock` | `INTEGER` | `NOT NULL CHECK (total_stock >= 0)` | Total physical/allocated inventory |
| `available_stock` | `INTEGER` | `NOT NULL CHECK (available_stock >= 0 AND available_stock <= total_stock)` | Units currently free to reserve |
| `created_at` | `TEXT` | `NOT NULL` | UTC creation timestamp |
| `updated_at` | `TEXT` | `NOT NULL` | UTC last-updated timestamp |
| `is_deleted` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1))` | Soft-delete flag (`1` = deleted) |
| `deleted_at` | `TEXT` | nullable | UTC timestamp when soft-deleted |
| `retention_until` | `TEXT` | nullable | Earliest eligible retention review date (`+7 years` after deletion) |

### 2.2 `reservations` Table

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `reservation_id` | `TEXT` | `PRIMARY KEY` | Unique reservation identifier (UUID4 by default) |
| `product_id` | `TEXT` | `NOT NULL REFERENCES products(product_id)` | Foreign key to product |
| `quantity` | `INTEGER` | `NOT NULL CHECK (quantity > 0)` | Number of units reserved |
| `status` | `TEXT` | `NOT NULL CHECK (status IN ('active', 'expired', 'cancelled'))` | Current lifecycle state |
| `created_at` | `TEXT` | `NOT NULL` | UTC creation timestamp |
| `updated_at` | `TEXT` | `NOT NULL` | UTC last-updated timestamp |
| `expires_at` | `TEXT` | `NOT NULL` | UTC deadline after which active reservation expires |
| `expired_at` | `TEXT` | nullable | UTC timestamp when expired |
| `cancelled_at` | `TEXT` | nullable | UTC timestamp when cancelled |
| `is_deleted` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1))` | Soft-delete flag |
| `deleted_at` | `TEXT` | nullable | UTC timestamp when soft-deleted |
| `retention_until` | `TEXT` | nullable | Earliest eligible retention review date (`+7 years` after deletion) |

### 2.3 `audit_logs` Table (Append-Only)

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `audit_id` | `INTEGER` | `PRIMARY KEY AUTOINCREMENT` | Monotonically increasing log ID |
| `event_type` | `TEXT` | `NOT NULL` | Event name (e.g., `RESERVATION_CREATED`, `RESERVATION_EXPIRED`) |
| `entity_type` | `TEXT` | `NOT NULL CHECK (entity_type IN ('product', 'reservation'))` | Target entity kind |
| `entity_id` | `TEXT` | `NOT NULL` | ID of the affected entity |
| `product_id` | `TEXT` | nullable | Related product ID |
| `reservation_id` | `TEXT` | nullable | Related reservation ID |
| `quantity_delta` | `INTEGER` | nullable | Stock change (`-q` reserve, `+q` release) |
| `available_stock_before` | `INTEGER` | nullable | Product available stock before the action |
| `available_stock_after` | `INTEGER` | nullable | Product available stock after the action |
| `details` | `TEXT` | `NOT NULL` | JSON object with structured context |
| `created_at` | `TEXT` | `NOT NULL` | UTC timestamp of the event |

### 2.4 Database-Level Protection Triggers

To enforce retention and immutability even if someone bypasses the Python service layer:
- `prevent_products_delete`: blocks `DELETE FROM products`.
- `prevent_reservations_delete`: blocks `DELETE FROM reservations`.
- `prevent_audit_logs_update`: blocks `UPDATE audit_logs`.
- `prevent_audit_logs_delete`: blocks `DELETE FROM audit_logs`.

### 2.5 Indexes

- `idx_reservations_status_expires`: speeds up expiry worker scans on `(status, expires_at)`.
- `idx_reservations_product_id`: speeds up product history lookups.
- `idx_audit_logs_entity`: speeds up audit queries per product or reservation.
- `idx_audit_logs_product`: speeds up stock history lookups for a product.
- `idx_audit_logs_created_at`: speeds up chronological audit reporting.

---

## 3. Core Algorithms

### 3.1 Concurrency-Safe Reservation

```text
1. Validate inputs (product_id, positive non-bool integer quantity, expiry_seconds > 0, optional reservation_id).
2. Open SQLite connection with isolation_level=None, WAL mode, foreign_keys=ON, busy_timeout.
3. Start write transaction using BEGIN IMMEDIATE (with bounded retry if database is temporarily busy).
4. SELECT product row WHERE product_id = ?.
   - If missing -> ROLLBACK, raise NotFoundError.
   - If is_deleted == 1 -> ROLLBACK, raise InvalidStateError.
5. Check available_stock >= quantity.
   - If insufficient -> ROLLBACK, raise InsufficientStockError.
6. Execute guarded atomic UPDATE:
     UPDATE products
     SET available_stock = available_stock - ?, updated_at = ?
     WHERE product_id = ? AND is_deleted = 0 AND available_stock >= ?
   - Assert rowcount == 1 (defense-in-depth).
7. INSERT reservation row with status = 'active', created_at = now, expires_at = now + expiry_seconds.
8. INSERT audit_logs entry with event_type = 'RESERVATION_CREATED' and before/after stock values.
9. COMMIT. On any error, ROLLBACK so neither stock, reservation, nor audit log changes.
```

### 3.2 Idempotent Expiry & Cancellation (Exactly-Once Stock Release)

Both manual cancellation and background expiry follow the same atomic guard:

```text
1. Begin BEGIN IMMEDIATE transaction.
2. Execute conditional state transition:
     UPDATE reservations
     SET status = 'expired' (or 'cancelled'),
         expired_at = ? (or cancelled_at = ?),
         updated_at = ?
     WHERE reservation_id = ? AND status = 'active'
3. If cursor.rowcount == 0:
   - Someone else already expired or cancelled this reservation.
   - Do NOT modify product stock. COMMIT/noop safely.
4. If cursor.rowcount == 1:
   - Read current product available_stock.
   - Increment products.available_stock += quantity (guarded by available_stock + quantity <= total_stock).
   - Write audit_logs entry (RESERVATION_EXPIRED or RESERVATION_CANCELLED).
5. COMMIT.
```

Because the `UPDATE ... WHERE status = 'active'` and the stock increment happen in the same serialized transaction, running the expiry worker twice — or running two workers simultaneously — can never release stock more than once.

### 3.3 Background Expiry Worker

`ExpiryWorker` runs on a configurable polling interval using a `threading.Event` so shutdown is immediate and clean:
1. Query candidate IDs where `status = 'active' AND expires_at <= now`.
2. Process each candidate inside its own `BEGIN IMMEDIATE` transaction (so one failing record rolls back cleanly without blocking all other expiries).
3. Log structured counts (checked, expired, released units, skipped, errors).
4. Expose `expire_once()` for deterministic testing and single-run CLI invocation.

### 3.4 Soft Delete & Safe Restoration

- **Soft-delete product**: sets `is_deleted = 1`, `deleted_at = now`, `retention_until = now + 7 years`. New reservations are blocked; existing records and audit history stay intact.
- **Restore product**: verifies the product exists and is soft-deleted, verifies `0 <= available_stock <= total_stock`, clears `is_deleted = 0` and `deleted_at = NULL`, and writes `PRODUCT_RESTORED` audit log.
- **Soft-delete reservation**:
  - If `status == 'active'`, atomically transitions `status = 'cancelled'`, sets `cancelled_at = now`, and releases held stock **once** in the same transaction before marking `is_deleted = 1`.
  - Sets `is_deleted = 1`, `deleted_at = now`, `retention_until = now + 7 years`, and logs `RESERVATION_DELETED`.
- **Restore reservation**:
  - Verifies the reservation exists and is soft-deleted.
  - Verifies its parent product exists and is **not** soft-deleted.
  - By default (`reactivate=False`), clears `is_deleted = 0` and `deleted_at = NULL` while leaving `status` as `'cancelled'`/`'expired'`, preserving history and preventing inconsistent stock.
  - If `reactivate=True`, additionally verifies the reservation was `'cancelled'`, has not expired (`now < expires_at`), and the product has enough `available_stock >= quantity`; only then does it atomically re-deduct stock and set `status = 'active'`.

---

## 4. Concurrency Strategy & SQLite Trade-offs

Why `BEGIN IMMEDIATE` matters:
- A default SQLite `BEGIN` (`DEFERRED`) starts with a read lock and upgrades to a write lock only on the first `INSERT`/`UPDATE`. Under concurrency, two threads can both read `available_stock = 1`, try to upgrade simultaneously, and deadlock into `SQLITE_BUSY`.
- `BEGIN IMMEDIATE` acquires the write (`RESERVED`) lock **immediately** at transaction start, before reading `available_stock`. Writers queue cleanly up to `busy_timeout` (default 30 seconds).
- **WAL mode** (`PRAGMA journal_mode = WAL`) allows concurrent readers while a writer commits, reducing contention and improving throughput.
- **Single-writer limitation**: SQLite still permits only **one writer at a time** per database file. This works well for low-to-moderate write rates (single node, embedded services, coursework, internal tools). For high-throughput multi-server production workloads, migrate to PostgreSQL or MySQL using `SELECT ... FOR UPDATE` row-level locking or optimistic concurrency control.

---

## 5. Edge Cases Covered

- Quantity is `0`, negative, float, string, `None`, or Python `bool` (`isinstance(True, int)` is `True` and explicitly rejected).
- Empty, whitespace-only, missing, or non-string IDs.
- Duplicate `product_id` or `reservation_id`.
- Invalid reservation status filter or unexpected database state.
- Insufficient stock or stock depleted concurrently by another thread.
- Reserving a soft-deleted product.
- Restoring a reservation whose parent product is soft-deleted.
- Double cancellation, double expiry, or concurrent cancel vs. expiry race.
- Mid-transaction failure (e.g., error injected after stock update): SQLite rolls back stock, reservation, and audit log together.
- Leap-day retention calculation (`2028-02-29` + 7 years → `2035-02-28`).
- Soft-deleting a product or reservation never deletes audit logs.

---

## 6. Seven-Year Minimum Retention Approach

1. **No hard-delete code**: No service function, worker, or CLI executes `DELETE` on domain tables.
2. **Engine-level guards**: SQLite triggers reject `DELETE` on `products`, `reservations`, and `audit_logs`, and reject `UPDATE` on `audit_logs`.
3. **Explicit retention metadata**: Soft-deleted rows store `retention_until = deleted_at + 7 years` (UTC).
4. **Operational reality**: Application code alone cannot guarantee seven-year regulatory compliance. Production deployments must additionally implement:
   - Automated, encrypted backups stored off-host (with periodic restore tests).
   - Storage-level immutability / WORM policies (e.g., S3 Object Lock, Azure Immutable Blob Storage).
   - Role-based access control so operators cannot drop or tamper with database files.
   - Monitoring and alerting for backup failures and schema tampering.
   - Documented legal/compliance policies covering archival and authorized post-retention disposal.
