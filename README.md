# Inventory Reservation System (`reservation-safe`)

A concurrency-safe **Inventory Reservation System** written in Python 3.11+ with SQLite. It prevents **overselling**, handles automatic reservation expiry in the background, preserves deleted records safely for **at least seven years**, and logs every change in an **append-only audit log**.

> Looking for the full technical design? See [DESIGN.md](DESIGN.md).

---

## Problem Statement

Imagine an online store has **10 units** of a popular item left, and **40 customers** click "Reserve" at the exact same moment.

A naive program does this:
1. Read `available_stock` from the database.
2. Check `if available_stock >= 1`.
3. Subtract `1` and save.

When 40 requests run at the same time, several of them read `available_stock = 1` **before** any of them saves `0`. The result is **overselling** or **negative stock**.

`reservation-safe` solves this problem using SQLite **`BEGIN IMMEDIATE` write transactions**, atomic guarded `UPDATE` statements, proper rollback handling, and database-level constraints/triggers.

---

## Features

- **Concurrency-safe reservations:** Multiple threads can compete simultaneously for the last units without overselling or negative stock.
- **Strict input validation:** Rejects missing/empty IDs, unknown products, zero/negative/float/string/boolean quantities, and invalid reservation statuses.
- **Configurable reservation expiry & background worker:** Automatically detects overdue active reservations and releases stock **exactly once**.
- **Safe cancellation:** Cancelling an active reservation releases stock once; double-cancel is rejected cleanly.
- **Soft deletion & safe restoration:** Products and reservations are never physically deleted. Restore functions verify parent references and prevent inconsistent stock.
- **Seven-year minimum retention:** No hard-delete or purge functions exist. SQLite triggers block `DELETE` on `products`, `reservations`, and `audit_logs`, and block `UPDATE` on `audit_logs`.
- **Append-only audit log:** Every creation, expiry, cancellation, deletion, restoration, and stock change is logged atomically inside the same transaction.
- **UTC timestamps everywhere:** Fixed-width ISO-8601 UTC format (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
- **Configurable database location:** Pass `db_path` directly or set `RESERVATION_DB_PATH`.

---

## Technology Stack

- **Python 3.11+** (tested on Python 3.12.10 on Windows)
- **SQLite 3** (built into Python's standard library `sqlite3`)
- **Pytest** for automated testing
- **Python `threading` & `concurrent.futures`** for background work and concurrency simulation
- **Standard Python `logging`**

No heavy frameworks or external database servers are required.

---

## Architecture & Data Model

The database contains three tables (documented in full in [DESIGN.md](DESIGN.md)):

1. **`products`** — `product_id`, `name`, `total_stock`, `available_stock`, `created_at`, `updated_at`, `is_deleted`, `deleted_at`, `retention_until`.
2. **`reservations`** — `reservation_id`, `product_id`, `quantity`, `status` (`active`, `expired`, `cancelled`), `created_at`, `updated_at`, `expires_at`, `expired_at`, `cancelled_at`, `is_deleted`, `deleted_at`, `retention_until`.
3. **`audit_logs`** — append-only history table recording `event_type`, `entity_type`, `entity_id`, `product_id`, `reservation_id`, `quantity_delta`, `available_stock_before`, `available_stock_after`, JSON `details`, and `created_at`.

Database-level safety:
- `CHECK` constraints enforce `total_stock >= 0`, `0 <= available_stock <= total_stock`, `quantity > 0`, and valid `status`.
- `FOREIGN KEY` constraints link reservations to products.
- `BEFORE DELETE` triggers block hard deletes on `products`, `reservations`, and `audit_logs`.
- `BEFORE UPDATE` trigger blocks tampering with `audit_logs`.

---

## How the Reservation & Locking Algorithm Works (Simple Explanation)

When someone calls `reserve_stock("P1", quantity=1)`:

1. **Validate inputs** (product ID is non-empty text, quantity is a positive integer and not a boolean).
2. **Acquire write lock immediately** using SQLite `BEGIN IMMEDIATE`.
   - Unlike default `BEGIN` (which lets multiple readers start and later fight over upgrading to a write lock), `BEGIN IMMEDIATE` puts writers in a clean single-file queue right away.
3. **Check product & stock** inside the lock (reject if missing, soft-deleted, or insufficient stock).
4. **Update stock atomically** with an extra guard:
   ```sql
   UPDATE products
   SET available_stock = available_stock - ?, updated_at = ?
   WHERE product_id = ? AND is_deleted = 0 AND available_stock >= ?
   ```
5. **Insert reservation** with `status = 'active'` and `expires_at = now + expiry_seconds`.
6. **Insert audit log** entry (`RESERVATION_CREATED`).
7. **Commit** the transaction. If anything fails at any step, **rollback** undoes everything together.

To handle simultaneous threads, connections enable:
- `PRAGMA journal_mode = WAL;` (Write-Ahead Logging so readers do not block writers)
- `PRAGMA busy_timeout = 30000;` (threads wait up to 30 seconds for the write lock instead of failing immediately)
- Bounded retry with backoff if SQLite briefly reports `database is locked`

---

## How the Background Expiry Worker Works

`ExpiryWorker` (in `reservation_system/worker.py`) runs in a background thread and wakes up every few seconds:

1. Finds all reservations where `status = 'active' AND expires_at <= current_utc_time`.
2. For each reservation, runs an atomic update inside `BEGIN IMMEDIATE`:
   ```sql
   UPDATE reservations
   SET status = 'expired', expired_at = ?, updated_at = ?
   WHERE reservation_id = ? AND status = 'active' AND expires_at <= ?
   ```
3. Only if **1 row changed** (`cursor.rowcount == 1`) does it add the reserved quantity back to `products.available_stock` and write a `RESERVATION_EXPIRED` audit log.

Because of this check:
- Running the expiry worker **twice** never releases stock twice.
- If a user cancels a reservation at the exact same instant the worker tries to expire it, **only one** operation wins and releases the stock.
- Each reservation expires in its own transaction, so a single error does not crash the worker or stop other expiries.

---

## Soft Deletion, Restore & Seven-Year Retention

- **Soft-deleting a product:** Sets `is_deleted = 1`, `deleted_at = now`, and `retention_until = now + 7 years`. New reservations are blocked, while existing reservations and audit history remain intact.
- **Restoring a product:** Checks that stock invariants still hold (`0 <= available_stock <= total_stock`), clears `is_deleted` / `deleted_at` / `retention_until`, and records `PRODUCT_RESTORED` in the audit log.
- **Soft-deleting a reservation:** If it is still `active`, it is atomically cancelled and its held stock is released **once** in the same transaction so stock is never trapped inside a deleted record.
- **Restoring a reservation:**
  - Always verifies the parent product exists and is **not** soft-deleted.
  - Default (`reactivate=False`): restores the record with its safe historical status (`cancelled` or `expired`) so inventory is never double-allocated.
  - Optional (`reactivate=True`): re-activates a non-expired `cancelled` reservation **only if** sufficient stock is currently available.
- **Audit logs:** Remain intact forever, even after products or reservations are soft-deleted.
- **Leap-day safety:** Adding 7 years to `2028-02-29` safely produces `2035-02-28`.

> **Important compliance note:** Application code alone cannot guarantee seven-year regulatory compliance. In production you must also configure **durable encrypted off-site backups**, **immutable/WORM storage retention policies** (for example, cloud object lock), **strict access controls**, and **periodic restore tests**.

---

## Folder Structure

```text
reservation safe/
├── reservation_system/
│   ├── __init__.py       # Public package exports
│   ├── db.py             # SQLite connection, WAL, schema, triggers, BEGIN IMMEDIATE
│   ├── exceptions.py     # Custom exception hierarchy
│   ├── models.py         # Dataclasses, constants, UTC & 7-year retention helpers
│   ├── service.py        # ReservationService (CRUD, locking, soft delete, restore, audit)
│   └── worker.py         # Background ExpiryWorker + CLI runner
├── tests/
│   ├── test_reservations.py  # Unit, validation, expiry, and rollback tests
│   ├── test_concurrency.py   # 40-thread contention & cancel-vs-expiry race tests
│   └── test_retention.py     # Soft delete, restore, triggers, and audit retention tests
├── reports/
│   ├── test-report.png   # Rendered terminal image of actual pytest output
│   └── test-results.txt  # Raw UTF-8 pytest output
├── .env.example          # Example environment variables (no secrets)
├── .gitignore            # Keeps venv, caches, .env, and local DB files out of Git
├── DESIGN.md             # Architecture, algorithms, concurrency, and retention design
├── README.md             # Project documentation and setup guide
└── requirements.txt      # Python dependency (pytest)
```

---

## Windows Installation & VS Code Setup

1. **Install Python 3.11 or newer** from [python.org](https://www.python.org/downloads/windows/). Check **"Add python.exe to PATH"** during setup.
2. **Install Git** from [git-scm.com](https://git-scm.com/download/win).
3. **Install VS Code** and add the official **Python** extension (by Microsoft).
4. **Open the project folder** in VS Code (`File -> Open Folder...`).
5. **Open a PowerShell terminal** inside VS Code (`Ctrl + ` `).
6. Verify your tools:
   ```powershell
   python --version
   git --version
   ```

---

## Virtual Environment Setup & Dependency Installation (Windows PowerShell)

Create a virtual environment named `.venv`:
```powershell
python -m venv .venv
```

Activate the virtual environment:
```powershell
.\.venv\Scripts\Activate.ps1
```
*(If PowerShell blocks script execution, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once, or run `.\.venv\Scripts\activate.bat` in Command Prompt.)*

Install dependencies:
```powershell
python -m pip install -r requirements.txt
```

Optional: copy `.env.example` to `.env` if you want to customize environment settings (the code reads `RESERVATION_DB_PATH`, `RESERVATION_DEFAULT_EXPIRY_SECONDS`, `RESERVATION_BUSY_TIMEOUT_MS`, `RESERVATION_WORKER_INTERVAL_SECONDS`, and `RESERVATION_LOG_LEVEL` directly from environment variables).

---

## How to Run Tests

Run the full Pytest suite:
```powershell
.\.venv\Scripts\python.exe -m pytest -v --tb=short
```

All tests use isolated temporary SQLite databases created by Pytest's `tmp_path` fixture, so running tests never modifies your real database.

### Actual Captured Test Output

Latest run captured in [reports/test-results.txt](reports/test-results.txt) (**29 passed in 4.70s**):

```text
============================= test session starts =============================
platform win32 -- Python 3.12.10, pytest-9.2.0, pluggy-1.7.0 -- C:\reservation safe\.venv\Scripts\python.exe
cachedir: .pytest_cache
rootdir: C:\reservation safe
collecting ... collected 29 items

tests/test_concurrency.py::test_40_parallel_reservations_against_10_items_never_oversells PASSED [  3%]
tests/test_concurrency.py::test_parallel_cancel_and_expiry_release_stock_exactly_once PASSED [  6%]
tests/test_reservations.py::test_successful_reservation_updates_stock_and_writes_audit PASSED [ 10%]
tests/test_reservations.py::test_reservation_rejected_when_stock_is_insufficient PASSED [ 13%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[0] PASSED [ 17%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[-1] PASSED [ 20%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[-100] PASSED [ 24%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[1.5] PASSED [ 27%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[2] PASSED [ 31%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[None] PASSED [ 34%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[True] PASSED [ 37%]
tests/test_reservations.py::test_invalid_and_zero_quantities_rejected[False] PASSED [ 41%]
tests/test_reservations.py::test_invalid_or_missing_ids_rejected[] PASSED [ 44%]
tests/test_reservations.py::test_invalid_or_missing_ids_rejected[   ] PASSED [ 48%]
tests/test_reservations.py::test_invalid_or_missing_ids_rejected[None] PASSED [ 51%]
tests/test_reservations.py::test_invalid_or_missing_ids_rejected[123] PASSED [ 55%]
tests/test_reservations.py::test_duplicate_product_and_invalid_status_filter_rejected PASSED [ 58%]
tests/test_reservations.py::test_cancel_reservation_releases_stock_exactly_once PASSED [ 62%]
tests/test_reservations.py::test_expired_reservation_releases_stock PASSED [ 65%]
tests/test_reservations.py::test_running_expiry_worker_twice_does_not_release_stock_twice PASSED [ 68%]
tests/test_reservations.py::test_background_expiry_worker_thread_expires_due_reservation PASSED [ 72%]
tests/test_reservations.py::test_database_rollback_preserves_consistent_stock_on_failure PASSED [ 75%]
tests/test_reservations.py::test_adjust_stock_prevents_negative_stock PASSED [ 79%]
tests/test_retention.py::test_soft_deleted_product_can_be_restored PASSED [ 82%]
tests/test_retention.py::test_soft_deleted_reservation_can_be_restored_safely PASSED [ 86%]
tests/test_retention.py::test_restore_reservation_with_reactivate_validates_parent_and_stock PASSED [ 89%]
tests/test_retention.py::test_audit_history_remains_after_soft_deletion PASSED [ 93%]
tests/test_retention.py::test_database_triggers_block_hard_deletes_and_audit_updates PASSED [ 96%]
tests/test_retention.py::test_retention_calculation_handles_leap_day PASSED [100%]

============================= 29 passed in 4.70s ==============================
```

### Test Report Screenshot

![Rendered terminal output of actual pytest run](reports/test-report.png)

*(Note: `reports/test-report.png` was rendered directly from the real captured `reports/test-results.txt` output using Windows `System.Drawing`.)*

---

## How to Run the Background Worker

Run continuously (polls every 5 seconds by default; stop with `Ctrl + C`):
```powershell
.\.venv\Scripts\python.exe -m reservation_system.worker --db data/reservations.db --interval 5
```

Run a single sweep and exit (useful for testing or scheduled tasks):
```powershell
.\.venv\Scripts\python.exe -m reservation_system.worker --db data/reservations.db --once
```

---

## Example Usage

```python
from reservation_system import ExpiryWorker, ReservationService

# 1. Initialize service (creates SQLite schema & triggers automatically)
service = ReservationService(db_path="data/reservations.db", default_expiry_seconds=300)

# 2. Create a product with 10 units
product = service.create_product("SKU-100", "Mechanical Keyboard", total_stock=10)
print(product.available_stock)  # 10

# 3. Reserve 3 units
reservation = service.reserve_stock("SKU-100", quantity=3, expiry_seconds=60)
print(reservation.status)  # active
print(service.get_product("SKU-100").available_stock)  # 7

# 4. Cancel the reservation (stock returns to 10)
service.cancel_reservation(reservation.reservation_id)
print(service.get_product("SKU-100").available_stock)  # 10

# 5. Soft-delete and restore a product
service.soft_delete_product("SKU-100")
service.restore_product("SKU-100")

# 6. Run the expiry worker once
worker = ExpiryWorker(service, interval_seconds=5)
summary = worker.run_once()
print(summary)

# 7. Inspect append-only audit log
for entry in service.get_audit_logs(product_id="SKU-100"):
    print(entry.created_at, entry.event_type, entry.quantity_delta)
```

---

## Publishing to GitHub

If Git is not yet initialized in this folder:
```powershell
git init
git branch -M main
```

Review what will be committed (verify `.venv/`, `data/`, `.env`, and `*.db` are **not** listed):
```powershell
git status
```

Stage and commit your files:
```powershell
git add .
git commit -m "Initial commit: concurrency-safe inventory reservation system"
```

Create a new empty repository on your GitHub account, then connect it and push (replace `<YOUR-USERNAME>` and `<YOUR-REPO>` with your real values):
```powershell
git remote add origin https://github.com/<YOUR-USERNAME>/<YOUR-REPO>.git
git push -u origin main
```

---

## Limitations & Production Considerations

1. **SQLite single-writer limit:** SQLite allows only **one write transaction at a time** per database file. WAL mode and `BEGIN IMMEDIATE` handle dozens of concurrent threads cleanly for single-machine apps, coursework, and moderate traffic, but very high-throughput distributed services should migrate to **PostgreSQL** or **MySQL** using row-level locking (`SELECT ... FOR UPDATE`).
2. **File-system durability:** SQLite should live on a reliable local disk, **not** on a network share (NFS/SMB), where file locking can behave unpredictably.
3. **Seven-year retention requires infrastructure:** Triggers protect records inside the database file, but someone with OS file access could still delete or overwrite `reservations.db`. Real compliance requires automated encrypted off-site backups, immutable/WORM archival storage, access control, and documented retention policies.
4. **No authentication or HTTP API layer yet:** This project focuses on the backend reservation engine, concurrency correctness, expiry worker, soft deletion, and audit logging. It can be wrapped in FastAPI or Flask as a natural next step.
