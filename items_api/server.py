"""Multi-role HTTP shop service (catalog, order, payment) with separated app, metrics, and fault ports."""

from __future__ import annotations

from collections import Counter, deque
from contextlib import contextmanager
from datetime import datetime, timezone
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import pathlib
import random
import re
import signal
import sys
import threading
import time
from typing import Callable
import urllib.error
from urllib.parse import parse_qs, quote, urlsplit, urlunsplit
import urllib.request
import uuid

from items_api import __version__

try:
    import psycopg
except ImportError:  # unit tests can inject a connect_fn without libpq installed
    psycopg = None

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)
VALID_ROLES = ("catalog", "order", "payment")
EXACT_ROUTES = frozenset({
    "/livez",
    "/readyz",
    "/api/items",
    "/api/products",
    "/api/stock/reserve",
    "/api/orders",
    "/api/pay",
})
PRODUCT_ID_RE = re.compile(r"^/api/products/(\d+)$")
ORDER_ID_RE = re.compile(r"^/api/orders/(\d+)$")

FAULT_TYPES = ("latency", "error_rate", "cpu_burn")
MAX_BODY_BYTES = 64 * 1024
MAX_TTL_SECONDS = 900.0
DEFAULT_TTL_SECONDS = 300.0
DEFAULT_MAX_ITEMS = 10_000
DEFAULT_POOL_MIN = 1
DEFAULT_POOL_MAX = 4
DEFAULT_UPSTREAM_TIMEOUT_S = 2.0

SEED_SHOE_COUNT = 50
SHOE_LINES = (
    "Air Stride Runner",
    "CloudWalk Knit",
    "TrailBlaze GTX",
    "CourtClassic Low",
    "SprintPro Carbon",
    "UrbanFlex Slip-On",
    "Marathon Elite",
    "SummitHike Mid",
    "StreetPulse Retro",
    "TempoFlow Trainer",
)

CATALOG_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS products (
    id          INTEGER     PRIMARY KEY,
    sku         TEXT        NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    price_cents INTEGER     NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS stock (
    product_id  INTEGER     PRIMARY KEY REFERENCES products(id) ON DELETE CASCADE,
    available   INTEGER     NOT NULL CHECK (available >= 0),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS items (
    id          BIGSERIAL   PRIMARY KEY,
    title       TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

ORDER_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    id           BIGSERIAL   PRIMARY KEY,
    product_id   INTEGER     NOT NULL,
    qty          INTEGER     NOT NULL CHECK (qty > 0),
    amount_cents INTEGER     NOT NULL CHECK (amount_cents >= 0),
    payment_tx   TEXT        NOT NULL,
    status       TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def default_shoe_seed(count: int = SEED_SHOE_COUNT) -> list[tuple[int, str, str, int, int]]:
    """Return deterministic seed tuples: (id, sku, name, price_cents, initial_stock)."""
    out = []
    for idx in range(1, count + 1):
        base_name = SHOE_LINES[(idx - 1) % len(SHOE_LINES)]
        size_eu = 38 + ((idx - 1) % 7)
        sku = f"SHOE-{idx:03d}-EU{size_eu}"
        name = f"{base_name} EU{size_eu}"
        price_cents = 7900 + ((idx * 700) % 9100)
        out.append((idx, sku, name, price_cents, 120))
    return out


def json_log(level: str, msg: str, **fields) -> None:
    record = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "level": level,
        "msg": msg,
        **fields,
    }
    sys.stdout.write(json.dumps(record, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def normalize_route(raw_path: str) -> str:
    clean = raw_path.rstrip("/") or "/"
    if clean in EXACT_ROUTES:
        return clean
    if PRODUCT_ID_RE.match(clean):
        return "/api/products/{id}"
    if ORDER_ID_RE.match(clean):
        return "/api/orders/{id}"
    return "other"


class ServiceMetrics:
    """Thread-safe OpenMetrics registry without host/site/environment labels."""

    def __init__(self, version: str, backend: str, role: str = "catalog") -> None:
        self._lock = threading.Lock()
        self.version = version
        self.backend = backend
        self.role = role
        self.requests: Counter[tuple[str, str, str]] = Counter()
        self.hist_buckets: dict[str, list[int]] = {}
        self.hist_sum: dict[str, float] = {}
        self.hist_count: dict[str, int] = {}
        self.upstream_requests: Counter[tuple[str, str]] = Counter()
        self.upstream_buckets: dict[str, list[int]] = {}
        self.upstream_sum: dict[str, float] = {}
        self.upstream_count: dict[str, int] = {}

    def observe(self, method: str, route: str, status: int, duration: float) -> None:
        code = str(status)
        with self._lock:
            self.requests[(method, route, code)] += 1
            buckets = self.hist_buckets.setdefault(route, [0] * (len(LATENCY_BUCKETS) + 1))
            for idx, bound in enumerate(LATENCY_BUCKETS):
                if duration <= bound:
                    buckets[idx] += 1
            buckets[-1] += 1
            self.hist_sum[route] = self.hist_sum.get(route, 0.0) + duration
            self.hist_count[route] = self.hist_count.get(route, 0) + 1

    def observe_upstream(self, upstream: str, code: str, duration: float) -> None:
        with self._lock:
            self.upstream_requests[(upstream, str(code))] += 1
            buckets = self.upstream_buckets.setdefault(upstream, [0] * (len(LATENCY_BUCKETS) + 1))
            for idx, bound in enumerate(LATENCY_BUCKETS):
                if duration <= bound:
                    buckets[idx] += 1
            buckets[-1] += 1
            self.upstream_sum[upstream] = self.upstream_sum.get(upstream, 0.0) + duration
            self.upstream_count[upstream] = self.upstream_count.get(upstream, 0) + 1

    def render(self, active_faults: dict[str, bool]) -> str:
        lines = [
            "# HELP http_requests_total Total HTTP requests handled by the application port.",
            "# TYPE http_requests_total counter",
        ]
        with self._lock:
            for (method, route, status), count in sorted(self.requests.items()):
                lines.append(
                    f'http_requests_total{{method="{method}",route="{route}",status="{status}"}} {count}'
                )
            lines.extend([
                "# HELP http_request_duration_seconds HTTP request latency histogram in seconds.",
                "# TYPE http_request_duration_seconds histogram",
            ])
            for route, counts in sorted(self.hist_buckets.items()):
                for bound, count in zip(LATENCY_BUCKETS, counts[:-1]):
                    lines.append(
                        f'http_request_duration_seconds_bucket{{route="{route}",le="{bound}"}} {count}'
                    )
                lines.append(
                    f'http_request_duration_seconds_bucket{{route="{route}",le="+Inf"}} {counts[-1]}'
                )
                lines.append(
                    f'http_request_duration_seconds_sum{{route="{route}"}} {self.hist_sum[route]:.6f}'
                )
                lines.append(
                    f'http_request_duration_seconds_count{{route="{route}"}} {self.hist_count[route]}'
                )
            lines.extend([
                "# HELP app_upstream_requests_total Total outbound HTTP calls to downstream services.",
                "# TYPE app_upstream_requests_total counter",
            ])
            for (upstream, code), count in sorted(self.upstream_requests.items()):
                lines.append(
                    f'app_upstream_requests_total{{upstream="{upstream}",code="{code}"}} {count}'
                )
            lines.extend([
                "# HELP app_upstream_duration_seconds Outbound HTTP call latency histogram in seconds.",
                "# TYPE app_upstream_duration_seconds histogram",
            ])
            for upstream, counts in sorted(self.upstream_buckets.items()):
                for bound, count in zip(LATENCY_BUCKETS, counts[:-1]):
                    lines.append(
                        f'app_upstream_duration_seconds_bucket{{upstream="{upstream}",le="{bound}"}} {count}'
                    )
                lines.append(
                    f'app_upstream_duration_seconds_bucket{{upstream="{upstream}",le="+Inf"}} {counts[-1]}'
                )
                lines.append(
                    f'app_upstream_duration_seconds_sum{{upstream="{upstream}"}} {self.upstream_sum[upstream]:.6f}'
                )
                lines.append(
                    f'app_upstream_duration_seconds_count{{upstream="{upstream}"}} {self.upstream_count[upstream]}'
                )
        lines.extend([
            "# HELP app_fault_active Whether a deliberate fault injection mode is currently active (1) or inactive (0).",
            "# TYPE app_fault_active gauge",
        ])
        for ftype in FAULT_TYPES:
            val = 1 if active_faults.get(ftype, False) else 0
            lines.append(f'app_fault_active{{type="{ftype}"}} {val}')
        lines.extend([
            "# HELP app_build_info Static build, role, and storage backend metadata.",
            "# TYPE app_build_info gauge",
            f'app_build_info{{version="{self.version}",backend="{self.backend}",role="{self.role}"}} 1',
            "",
        ])
        return "\n".join(lines)


class PaymentNoDbStore:
    """Stateless store for payment-mock role: zero DB dependency, /readyz always 200."""

    backend = "none"

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        return None


class MemoryStore:
    """Bounded in-memory store supporting catalog, order, and legacy items routes."""

    backend = "memory"

    def __init__(self, max_rows: int = DEFAULT_MAX_ITEMS) -> None:
        self._lock = threading.Lock()
        self._items: deque[dict] = deque(maxlen=max_rows)
        self._next_item_id = 1
        self._orders: deque[dict] = deque(maxlen=max_rows)
        self._next_order_id = 1
        self._products: dict[int, dict] = {}
        self._stock: dict[int, int] = {}
        now_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        for pid, sku, name, price_cents, avail in default_shoe_seed():
            self._products[pid] = {
                "id": pid,
                "sku": sku,
                "name": name,
                "price_cents": price_cents,
                "created_at": now_iso,
            }
            self._stock[pid] = avail

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        return None

    # -- legacy items endpoints --
    def list_items(self, limit: int = 50) -> list[dict]:
        with self._lock:
            items = list(self._items)
        items.reverse()
        return items[:limit]

    def create_item(self, title: str) -> dict:
        now_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        with self._lock:
            item = {"id": self._next_item_id, "title": title, "created_at": now_iso}
            self._next_item_id += 1
            self._items.append(item)
            return dict(item)

    # -- catalog endpoints --
    def list_products(self, limit: int = 50) -> list[dict]:
        with self._lock:
            out = []
            for pid in sorted(self._products)[:limit]:
                prod = dict(self._products[pid])
                prod["available"] = self._stock.get(pid, 0)
                out.append(prod)
            return out

    def get_product(self, product_id: int) -> dict | None:
        with self._lock:
            prod = self._products.get(product_id)
            if prod is None:
                return None
            out = dict(prod)
            out["available"] = self._stock.get(product_id, 0)
            return out

    def reserve_stock(self, product_id: int, qty: int) -> dict | None:
        with self._lock:
            if product_id not in self._products:
                return None
            cur_avail = self._stock.get(product_id, 0)
            if cur_avail >= qty:
                new_avail = cur_avail - qty
            else:
                new_avail = max(0, 120 - qty)
            self._stock[product_id] = new_avail
            return {
                "product_id": product_id,
                "qty": qty,
                "remaining": new_avail,
                "price_cents": self._products[product_id]["price_cents"],
            }

    # -- order endpoints --
    def create_order(self, product_id: int, qty: int, amount_cents: int, payment_tx: str) -> dict:
        now_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        with self._lock:
            order = {
                "id": self._next_order_id,
                "product_id": product_id,
                "qty": qty,
                "amount_cents": amount_cents,
                "payment_tx": payment_tx,
                "status": "paid",
                "created_at": now_iso,
            }
            self._next_order_id += 1
            self._orders.append(order)
            return dict(order)

    def list_orders(self, limit: int = 20) -> list[dict]:
        with self._lock:
            orders = list(self._orders)
        orders.reverse()
        return orders[:limit]

    def get_order(self, order_id: int) -> dict | None:
        with self._lock:
            for order in self._orders:
                if order["id"] == order_id:
                    return dict(order)
            return None


class ConnectionPool:
    """Bounded connection pool (min 1, max 4) with liveness check and auto-reconnect."""

    def __init__(
        self,
        dsn: str,
        connect_fn: Callable[[str], object],
        *,
        min_size: int = DEFAULT_POOL_MIN,
        max_size: int = DEFAULT_POOL_MAX,
    ) -> None:
        self._dsn = dsn
        self._connect_fn = connect_fn
        self._min_size = max(0, min_size)
        self._max_size = max(1, max_size)
        self._sem = threading.Semaphore(self._max_size)
        self._lock = threading.Lock()
        self._idle: deque[object] = deque()
        self._closed = False

    def _safe_close(self, conn: object) -> None:
        try:
            conn.close()
        except Exception:
            pass

    def _is_alive(self, conn: object) -> bool:
        if getattr(conn, "closed", False) or getattr(conn, "broken", False):
            return False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
            return True
        except Exception:
            return False

    def warmup(self) -> bool:
        try:
            with self.connection():
                return True
        except Exception:
            return False

    @contextmanager
    def connection(self):
        if not self._sem.acquire(timeout=3.0):
            raise TimeoutError("database connection pool exhausted")
        conn = None
        healthy = False
        try:
            while True:
                with self._lock:
                    cand = self._idle.popleft() if self._idle else None
                if cand is None:
                    break
                if self._is_alive(cand):
                    conn = cand
                    break
                self._safe_close(cand)

            if conn is None:
                conn = self._connect_fn(self._dsn)

            yield conn
            healthy = not (getattr(conn, "closed", False) or getattr(conn, "broken", False))
        except Exception:
            healthy = False
            raise
        finally:
            if conn is not None:
                if healthy and not self._closed:
                    with self._lock:
                        if len(self._idle) < self._max_size:
                            self._idle.append(conn)
                            conn = None
                if conn is not None:
                    self._safe_close(conn)
            self._sem.release()

    def close(self) -> None:
        self._closed = True
        with self._lock:
            conns = list(self._idle)
            self._idle.clear()
        for c in conns:
            self._safe_close(c)


class PostgresStore:
    """Pooled PostgreSQL store (min 1 / max 4) with automatic reconnection and 1-2 queries/request."""

    backend = "postgres"

    def __init__(
        self,
        dsn: str,
        connect_fn: Callable | None = None,
        max_rows: int = DEFAULT_MAX_ITEMS,
        trim_every: int = 100,
        role: str = "catalog",
        pool_min: int = DEFAULT_POOL_MIN,
        pool_max: int = DEFAULT_POOL_MAX,
    ) -> None:
        if connect_fn is None:
            if psycopg is None:
                raise RuntimeError("psycopg is required for the postgres storage backend")
            connect_fn = lambda url: psycopg.connect(url, connect_timeout=3, autocommit=True)
        self._dsn = dsn
        self._role = role
        self._pool = ConnectionPool(dsn, connect_fn, min_size=pool_min, max_size=pool_max)
        self._max_rows = max_rows
        self._trim_every = max(1, trim_every)
        self._schema_ready = False
        self._schema_lock = threading.Lock()

    def close(self) -> None:
        self._pool.close()

    def _ensure_schema(self, conn) -> None:
        if self._schema_ready:
            return
        with self._schema_lock:
            if self._schema_ready:
                return
            # Least-privilege roles (catalog_app, order_app) may already have tables
            # pre-provisioned without CREATE privilege on schema public. Attempt DDL
            # best-effort, then seed products/stock if role == catalog and empty.
            ddl = ORDER_SCHEMA_SQL if self._role == "order" else CATALOG_SCHEMA_SQL
            try:
                with conn.cursor() as cur:
                    cur.execute(ddl)
            except Exception as exc:
                err_name = type(exc).__name__.lower()
                if "privilege" not in err_name and "permission denied" not in str(exc).lower():
                    raise
            if self._role == "catalog":
                try:
                    with conn.cursor() as cur:
                        cur.execute("SELECT count(*) FROM products")
                        row = cur.fetchone()
                        existing = int(row[0]) if row else 0
                        if existing == 0:
                            for pid, sku, name, price_cents, avail in default_shoe_seed():
                                cur.execute(
                                    "INSERT INTO products (id, sku, name, price_cents) VALUES (%s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                                    (pid, sku, name, price_cents),
                                )
                                cur.execute(
                                    "INSERT INTO stock (product_id, available) VALUES (%s, %s) ON CONFLICT (product_id) DO NOTHING",
                                    (pid, avail),
                                )
                except Exception:
                    # Legacy items-only fake cursor in unit tests may not emulate products table
                    pass
            self._schema_ready = True

    def try_init_with_backoff(self, attempts: int = 5, base_delay: float = 0.5) -> bool:
        for attempt in range(1, attempts + 1):
            if self.ping():
                return True
            if attempt < attempts:
                time.sleep(base_delay * attempt)
        return False

    def ping(self) -> bool:
        try:
            with self._pool.connection() as conn:
                self._ensure_schema(conn)
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
                return True
        except Exception as exc:
            json_log("WARN", "database readiness probe failed", role=self._role, error=str(exc))
            return False

    # -- legacy items endpoints --
    def list_items(self, limit: int = 50) -> list[dict]:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, title, created_at FROM items ORDER BY id DESC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
            out = []
            for row_id, title, created_at in rows:
                stamp = created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at)
                out.append({"id": int(row_id), "title": str(title), "created_at": stamp})
            return out

    def create_item(self, title: str) -> dict:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO items (title) VALUES (%s) RETURNING id, title, created_at",
                    (title,),
                )
                row_id, saved_title, created_at = cur.fetchone()
                new_id = int(row_id)
                if new_id > self._max_rows and new_id % self._trim_every == 0:
                    cutoff = new_id - self._max_rows
                    cur.execute("DELETE FROM items WHERE id <= %s", (cutoff,))
            stamp = created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at)
            return {"id": new_id, "title": str(saved_title), "created_at": stamp}

    # -- catalog endpoints (strictly 1 query per request) --
    def list_products(self, limit: int = 50) -> list[dict]:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT p.id, p.sku, p.name, p.price_cents, s.available "
                    "FROM products p JOIN stock s ON s.product_id = p.id "
                    "ORDER BY p.id ASC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
            return [
                {
                    "id": int(pid),
                    "sku": str(sku),
                    "name": str(name),
                    "price_cents": int(price_cents),
                    "available": int(avail),
                }
                for pid, sku, name, price_cents, avail in rows
            ]

    def get_product(self, product_id: int) -> dict | None:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT p.id, p.sku, p.name, p.price_cents, s.available "
                    "FROM products p JOIN stock s ON s.product_id = p.id "
                    "WHERE p.id = %s",
                    (product_id,),
                )
                row = cur.fetchone()
            if row is None:
                return None
            pid, sku, name, price_cents, avail = row
            return {
                "id": int(pid),
                "sku": str(sku),
                "name": str(name),
                "price_cents": int(price_cents),
                "available": int(avail),
            }

    def reserve_stock(self, product_id: int, qty: int) -> dict | None:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE stock s "
                    "SET available = CASE WHEN s.available >= %s THEN s.available - %s ELSE GREATEST(0, 120 - %s) END, "
                    "    updated_at = now() "
                    "FROM products p "
                    "WHERE s.product_id = p.id AND s.product_id = %s "
                    "RETURNING s.available, p.price_cents",
                    (qty, qty, qty, product_id),
                )
                row = cur.fetchone()
            if row is None:
                return None
            remaining, price_cents = row
            return {
                "product_id": int(product_id),
                "qty": int(qty),
                "remaining": int(remaining),
                "price_cents": int(price_cents),
            }

    # -- order endpoints (1-2 queries max) --
    def create_order(self, product_id: int, qty: int, amount_cents: int, payment_tx: str) -> dict:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO orders (product_id, qty, amount_cents, payment_tx, status) "
                    "VALUES (%s, %s, %s, %s, 'paid') "
                    "RETURNING id, product_id, qty, amount_cents, payment_tx, status, created_at",
                    (product_id, qty, amount_cents, payment_tx),
                )
                oid, pid, oqty, amt, ptx, st, created_at = cur.fetchone()
                new_id = int(oid)
                if new_id > self._max_rows and new_id % self._trim_every == 0:
                    cur.execute("DELETE FROM orders WHERE id <= %s", (new_id - self._max_rows,))
            stamp = created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at)
            return {
                "id": new_id,
                "product_id": int(pid),
                "qty": int(oqty),
                "amount_cents": int(amt),
                "payment_tx": str(ptx),
                "status": str(st),
                "created_at": stamp,
            }

    def list_orders(self, limit: int = 20) -> list[dict]:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, product_id, qty, amount_cents, payment_tx, status, created_at "
                    "FROM orders ORDER BY id DESC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
            return [
                {
                    "id": int(oid),
                    "product_id": int(pid),
                    "qty": int(oqty),
                    "amount_cents": int(amt),
                    "payment_tx": str(ptx),
                    "status": str(st),
                    "created_at": created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at),
                }
                for oid, pid, oqty, amt, ptx, st, created_at in rows
            ]

    def get_order(self, order_id: int) -> dict | None:
        with self._pool.connection() as conn:
            self._ensure_schema(conn)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, product_id, qty, amount_cents, payment_tx, status, created_at "
                    "FROM orders WHERE id = %s",
                    (order_id,),
                )
                row = cur.fetchone()
            if row is None:
                return None
            oid, pid, oqty, amt, ptx, st, created_at = row
            return {
                "id": int(oid),
                "product_id": int(pid),
                "qty": int(oqty),
                "amount_cents": int(amt),
                "payment_tx": str(ptx),
                "status": str(st),
                "created_at": created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at),
            }


class FaultController:
    """Bounded TTL fault injection controller for latency, HTTP 5xx, and single-core CPU burn."""

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        rng: Callable[[], float] = random.random,
    ) -> None:
        self._lock = threading.Lock()
        self._clock = clock
        self._sleep = sleep_fn
        self._rng = rng
        self._latency_ms: float = 0.0
        self._error_rate: float = 0.0
        self._expires_at: float = 0.0
        self._cpu_until: float = 0.0
        self._cpu_stop = threading.Event()
        self._cpu_thread: threading.Thread | None = None

    def configure(
        self,
        *,
        latency_ms: float = 0.0,
        error_rate: float = 0.0,
        cpu_burn_s: float = 0.0,
        ttl_s: float = DEFAULT_TTL_SECONDS,
    ) -> dict:
        if not (0.0 <= latency_ms <= 30_000.0):
            raise ValueError("latency_ms must be between 0 and 30000")
        if not (0.0 <= error_rate <= 1.0):
            raise ValueError("error_rate must be between 0.0 and 1.0")
        if not (0.0 <= cpu_burn_s <= MAX_TTL_SECONDS):
            raise ValueError(f"cpu_burn_s must be between 0 and {int(MAX_TTL_SECONDS)}")
        if not (0.0 < ttl_s <= MAX_TTL_SECONDS):
            raise ValueError(f"ttl_s must be > 0 and <= {int(MAX_TTL_SECONDS)}")

        now = self._clock()
        self._stop_cpu_burner()
        with self._lock:
            self._latency_ms = float(latency_ms)
            self._error_rate = float(error_rate)
            self._expires_at = now + float(ttl_s) if (latency_ms > 0 or error_rate > 0) else 0.0
            burn_duration = min(float(cpu_burn_s), float(ttl_s))
            if burn_duration > 0:
                self._cpu_until = now + burn_duration
                stop_evt = threading.Event()
                self._cpu_stop = stop_evt
                thread = threading.Thread(
                    target=self._burn_loop,
                    args=(stop_evt, self._cpu_until),
                    name="cpu-fault-burner",
                    daemon=True,
                )
                self._cpu_thread = thread
                thread.start()
            else:
                self._cpu_until = 0.0
                self._cpu_thread = None
        return self.snapshot()

    def _burn_loop(self, stop_evt: threading.Event, deadline: float) -> None:
        acc = 1.000001
        while not stop_evt.is_set() and self._clock() < deadline:
            for _ in range(25_000):
                acc = math.sqrt(acc * 1.000001 + 0.000001)

    def _stop_cpu_burner(self) -> None:
        with self._lock:
            stop_evt = self._cpu_stop
            thread = self._cpu_thread
            self._cpu_until = 0.0
            self._cpu_thread = None
        stop_evt.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=0.5)

    def clear(self) -> dict:
        self._stop_cpu_burner()
        with self._lock:
            self._latency_ms = 0.0
            self._error_rate = 0.0
            self._expires_at = 0.0
        return self.snapshot()

    def active_flags(self) -> dict[str, bool]:
        now = self._clock()
        with self._lock:
            req_active = now < self._expires_at
            return {
                "latency": req_active and self._latency_ms > 0.0,
                "error_rate": req_active and self._error_rate > 0.0,
                "cpu_burn": now < self._cpu_until,
            }

    def snapshot(self) -> dict:
        now = self._clock()
        with self._lock:
            req_active = now < self._expires_at
            cpu_active = now < self._cpu_until
            return {
                "latency_ms": self._latency_ms if req_active else 0.0,
                "error_rate": self._error_rate if req_active else 0.0,
                "ttl_remaining_s": round(max(0.0, self._expires_at - now), 3) if req_active else 0.0,
                "cpu_burn_remaining_s": round(max(0.0, self._cpu_until - now), 3) if cpu_active else 0.0,
                "active": {
                    "latency": req_active and self._latency_ms > 0.0,
                    "error_rate": req_active and self._error_rate > 0.0,
                    "cpu_burn": cpu_active,
                },
            }

    def maybe_inject_on_request(self) -> bool:
        """Apply configured sleep and return True if an HTTP 500 fault should be returned."""
        now = self._clock()
        with self._lock:
            if now >= self._expires_at:
                return False
            delay_s = self._latency_ms / 1000.0
            err_rate = self._error_rate
        if delay_s > 0.0:
            self._sleep(delay_s)
        if err_rate > 0.0 and self._rng() < err_rate:
            return True
        return False


def _read_json_body(handler: BaseHTTPRequestHandler) -> dict:
    raw_len = handler.headers.get("Content-Length", "0")
    try:
        length = int(raw_len)
    except ValueError as exc:
        raise ValueError("invalid Content-Length") from exc
    if length < 0 or length > MAX_BODY_BYTES:
        raise ValueError("request body out of bounds")
    body = handler.rfile.read(length) if length > 0 else b"{}"
    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid JSON payload") from exc
    if not isinstance(parsed, dict):
        raise ValueError("JSON payload must be an object")
    return parsed


def _send_json(handler: BaseHTTPRequestHandler, status: int, payload: dict) -> None:
    raw = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(raw)))
    handler.end_headers()
    handler.wfile.write(raw)


def _call_upstream_json(
    metrics: ServiceMetrics,
    upstream_name: str,
    url: str,
    payload: dict,
    timeout_s: float = DEFAULT_UPSTREAM_TIMEOUT_S,
) -> tuple[int, dict]:
    raw = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=raw,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    code_label = "error"
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            status = int(resp.status)
            code_label = str(status)
            data = json.loads(resp.read().decode("utf-8") or "{}")
            return status, data
    except urllib.error.HTTPError as exc:
        code_label = str(exc.code)
        try:
            data = json.loads(exc.read().decode("utf-8") or "{}")
        except Exception:
            data = {"error": f"upstream_http_{exc.code}"}
        return int(exc.code), data
    except Exception as exc:
        code_label = "error"
        return 0, {"error": str(exc)}
    finally:
        metrics.observe_upstream(upstream_name, code_label, max(0.0, time.perf_counter() - t0))


def make_app_handler(
    store,
    metrics: ServiceMetrics,
    faults: FaultController,
    *,
    role: str = "catalog",
    catalog_url: str = "http://127.0.0.1:9891",
    payment_url: str = "http://127.0.0.1:9893",
    upstream_timeout_s: float = DEFAULT_UPSTREAM_TIMEOUT_S,
):
    class AppHandler(BaseHTTPRequestHandler):
        timeout = 10

        def log_message(self, fmt: str, *args) -> None:
            return

        def _dispatch(self, method: str) -> None:
            started = time.perf_counter()
            parsed = urlsplit(self.path)
            clean_path = parsed.path.rstrip("/") or "/"
            route = normalize_route(clean_path)
            status = 500
            try:
                if method == "GET" and clean_path == "/livez":
                    status = 200
                    _send_json(self, status, {"status": "alive", "role": role})
                    return

                if method == "GET" and clean_path == "/readyz":
                    if store.ping():
                        status = 200
                        _send_json(self, status, {"status": "ready", "backend": store.backend})
                    else:
                        status = 503
                        _send_json(self, status, {"status": "not_ready", "db": "down"})
                    return

                # Legacy /api/items endpoint kept compatible on catalog/memory modes
                if role == "catalog" and clean_path == "/api/items" and method in ("GET", "POST"):
                    if faults.maybe_inject_on_request():
                        status = 500
                        _send_json(self, status, {"error": "injected_fault"})
                        return
                    if method == "GET":
                        qs = parse_qs(parsed.query)
                        try:
                            limit = max(1, min(200, int(qs.get("limit", ["50"])[0])))
                        except ValueError:
                            limit = 50
                        status = 200
                        _send_json(self, status, {"items": store.list_items(limit=limit), "backend": store.backend})
                        return
                    try:
                        payload = _read_json_body(self)
                    except ValueError as exc:
                        status = 400
                        _send_json(self, status, {"error": str(exc)})
                        return
                    title = str(payload.get("title", "")).strip()
                    if not title or len(title) > 256:
                        status = 400
                        _send_json(self, status, {"error": "title must be 1..256 characters"})
                        return
                    status = 201
                    _send_json(self, status, store.create_item(title))
                    return

                # ---- Role: catalog ------------------------------------------------
                if role == "catalog":
                    if clean_path == "/api/products" and method == "GET":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        qs = parse_qs(parsed.query)
                        try:
                            limit = max(1, min(200, int(qs.get("limit", ["50"])[0])))
                        except ValueError:
                            limit = 50
                        products = store.list_products(limit=limit)
                        status = 200
                        _send_json(self, status, {"products": products, "count": len(products)})
                        return

                    m_prod = PRODUCT_ID_RE.match(clean_path)
                    if m_prod and method == "GET":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        prod = store.get_product(int(m_prod.group(1)))
                        if prod is None:
                            status = 404
                            _send_json(self, status, {"error": "product_not_found"})
                            return
                        status = 200
                        _send_json(self, status, prod)
                        return

                    if clean_path == "/api/stock/reserve" and method == "POST":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        try:
                            payload = _read_json_body(self)
                            product_id = int(payload.get("product_id", 1))
                            qty = int(payload.get("qty", 1))
                        except (TypeError, ValueError) as exc:
                            status = 400
                            _send_json(self, status, {"error": str(exc)})
                            return
                        if qty < 1 or qty > 20:
                            status = 400
                            _send_json(self, status, {"error": "qty must be 1..20"})
                            return
                        reserved = store.reserve_stock(product_id, qty)
                        if reserved is None:
                            status = 404
                            _send_json(self, status, {"error": "product_not_found"})
                            return
                        status = 200
                        _send_json(self, status, reserved)
                        return

                # ---- Role: order --------------------------------------------------
                elif role == "order":
                    if clean_path == "/api/orders" and method == "GET":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        qs = parse_qs(parsed.query)
                        try:
                            limit = max(1, min(100, int(qs.get("limit", ["20"])[0])))
                        except ValueError:
                            limit = 20
                        status = 200
                        _send_json(self, status, {"orders": store.list_orders(limit=limit)})
                        return

                    m_ord = ORDER_ID_RE.match(clean_path)
                    if m_ord and method == "GET":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        order = store.get_order(int(m_ord.group(1)))
                        if order is None:
                            status = 404
                            _send_json(self, status, {"error": "order_not_found"})
                            return
                        status = 200
                        _send_json(self, status, order)
                        return

                    if clean_path == "/api/orders" and method == "POST":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        try:
                            payload = _read_json_body(self)
                            product_id = int(payload.get("product_id", 1))
                            qty = int(payload.get("qty", 1))
                        except (TypeError, ValueError) as exc:
                            status = 400
                            _send_json(self, status, {"error": str(exc)})
                            return
                        if qty < 1 or qty > 20:
                            status = 400
                            _send_json(self, status, {"error": "qty must be 1..20"})
                            return

                        cat_code, cat_body = _call_upstream_json(
                            metrics,
                            "catalog",
                            f"{catalog_url.rstrip('/')}/api/stock/reserve",
                            {"product_id": product_id, "qty": qty},
                            timeout_s=upstream_timeout_s,
                        )
                        if cat_code == 404 or cat_code == 400:
                            status = cat_code
                            _send_json(self, status, {"error": "catalog_rejected", "detail": cat_body})
                            return
                        if cat_code != 200:
                            status = 502
                            _send_json(self, status, {"error": "catalog_unavailable", "upstream_code": cat_code})
                            return

                        unit_price = int(cat_body.get("price_cents", 9900))
                        amount_cents = unit_price * qty

                        pay_code, pay_body = _call_upstream_json(
                            metrics,
                            "payment",
                            f"{payment_url.rstrip('/')}/api/pay",
                            {"product_id": product_id, "qty": qty, "amount_cents": amount_cents},
                            timeout_s=upstream_timeout_s,
                        )
                        if pay_code != 200:
                            status = 502
                            _send_json(self, status, {"error": "payment_unavailable", "upstream_code": pay_code})
                            return

                        tx_id = str(pay_body.get("tx_id", f"tx-{uuid.uuid4().hex[:12]}"))
                        created = store.create_order(product_id, qty, amount_cents, tx_id)
                        status = 201
                        _send_json(self, status, created)
                        return

                # ---- Role: payment ------------------------------------------------
                elif role == "payment":
                    if clean_path == "/api/pay" and method == "POST":
                        if faults.maybe_inject_on_request():
                            status = 500
                            _send_json(self, status, {"error": "injected_fault"})
                            return
                        try:
                            payload = _read_json_body(self)
                            amount_cents = int(payload.get("amount_cents", 0))
                        except (TypeError, ValueError) as exc:
                            status = 400
                            _send_json(self, status, {"error": str(exc)})
                            return
                        if amount_cents < 0:
                            status = 400
                            _send_json(self, status, {"error": "amount_cents must be >= 0"})
                            return
                        status = 200
                        _send_json(
                            self,
                            status,
                            {
                                "status": "paid",
                                "tx_id": f"tx-{uuid.uuid4().hex[:12]}",
                                "amount_cents": amount_cents,
                            },
                        )
                        return

                status = 404
                _send_json(self, status, {"error": "not_found"})
            except Exception as exc:
                status = 503
                json_log("ERROR", "request failed", role=role, method=method, route=route, error=str(exc))
                _send_json(self, status, {"error": "backend_unavailable"})
            finally:
                duration = max(0.0, time.perf_counter() - started)
                metrics.observe(method, route, status, duration)
                json_log(
                    "INFO",
                    "http_request",
                    role=role,
                    method=method,
                    route=route,
                    status=status,
                    duration_ms=round(duration * 1000.0, 2),
                )

        def do_GET(self) -> None:
            self._dispatch("GET")

        def do_POST(self) -> None:
            self._dispatch("POST")

    return AppHandler


def make_metrics_handler(metrics: ServiceMetrics, faults: FaultController):
    class MetricsHandler(BaseHTTPRequestHandler):
        timeout = 10

        def log_message(self, fmt: str, *args) -> None:
            return

        def do_GET(self) -> None:
            clean = urlsplit(self.path).path.rstrip("/") or "/"
            if clean != "/metrics":
                _send_json(self, 404, {"error": "not_found"})
                return
            body = metrics.render(faults.active_flags()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return MetricsHandler


def make_admin_handler(faults: FaultController, expected_token: str):
    expected_header = f"Bearer {expected_token}"

    class AdminHandler(BaseHTTPRequestHandler):
        timeout = 10

        def log_message(self, fmt: str, *args) -> None:
            return

        def _authorized(self) -> bool:
            provided = self.headers.get("Authorization", "")
            return hmac.compare_digest(provided, expected_header)

        def _check_route_and_auth(self) -> bool:
            clean = urlsplit(self.path).path.rstrip("/") or "/"
            if clean != "/admin/fault":
                _send_json(self, 404, {"error": "not_found"})
                return False
            if not self._authorized():
                _send_json(self, 401, {"error": "unauthorized"})
                return False
            return True

        def do_GET(self) -> None:
            if not self._check_route_and_auth():
                return
            _send_json(self, 200, faults.snapshot())

        def do_POST(self) -> None:
            if not self._check_route_and_auth():
                return
            try:
                payload = _read_json_body(self)
                state = faults.configure(
                    latency_ms=float(payload.get("latency_ms", 0.0)),
                    error_rate=float(payload.get("error_rate", 0.0)),
                    cpu_burn_s=float(payload.get("cpu_burn_s", 0.0)),
                    ttl_s=float(payload.get("ttl_s", DEFAULT_TTL_SECONDS)),
                )
            except (TypeError, ValueError) as exc:
                _send_json(self, 400, {"error": str(exc)})
                return
            json_log("WARN", "fault_configured", **state)
            _send_json(self, 200, state)

        def do_DELETE(self) -> None:
            if not self._check_route_and_auth():
                return
            state = faults.clear()
            json_log("INFO", "fault_cleared")
            _send_json(self, 200, state)

    return AdminHandler


def load_fault_token(environ: dict | None = None) -> str:
    env = os.environ if environ is None else environ
    token_file = env.get("FAULT_TOKEN_FILE", "").strip()
    if token_file:
        return pathlib.Path(token_file).read_text(encoding="utf-8").strip()
    return env.get("FAULT_TOKEN", "").strip()


def resolve_database_url(environ: dict | None = None) -> str:
    """Resolve PostgreSQL DSN from DATABASE_URL_FILE or DATABASE_URL + POSTGRES_PASSWORD_FILE."""
    env = os.environ if environ is None else environ
    dsn_file = env.get("DATABASE_URL_FILE", "").strip()
    if dsn_file:
        return pathlib.Path(dsn_file).read_text(encoding="utf-8").strip()
    dsn = env.get("DATABASE_URL", "").strip()
    pw_file = env.get("POSTGRES_PASSWORD_FILE", "").strip()
    if dsn and pw_file:
        pw = pathlib.Path(pw_file).read_text(encoding="utf-8").strip()
        parts = urlsplit(dsn)
        if parts.username and not parts.password:
            host_part = f"[{parts.hostname}]" if (parts.hostname and ":" in parts.hostname) else (parts.hostname or "")
            if parts.port:
                host_part = f"{host_part}:{parts.port}"
            netloc = f"{quote(parts.username, safe='')}:{quote(pw, safe='')}@{host_part}"
            return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
    return dsn


def build_store_from_env(environ: dict | None = None):
    env = os.environ if environ is None else environ
    role = env.get("SERVICE_ROLE", "catalog").strip().lower() or "catalog"
    if role not in VALID_ROLES:
        raise ValueError(f"unsupported SERVICE_ROLE={role!r} (expected one of {VALID_ROLES})")
    if role == "payment":
        return PaymentNoDbStore()

    max_rows = int(env.get("MAX_ITEMS", str(DEFAULT_MAX_ITEMS)))
    pool_min = int(env.get("DB_POOL_MIN", str(DEFAULT_POOL_MIN)))
    pool_max = int(env.get("DB_POOL_MAX", str(DEFAULT_POOL_MAX)))
    dsn = resolve_database_url(env)
    backend = env.get("STORAGE_BACKEND", "").strip().lower()
    if not backend:
        backend = "postgres" if dsn else "memory"
    if backend == "memory":
        return MemoryStore(max_rows=max_rows)
    if backend == "postgres":
        if not dsn:
            raise ValueError("DATABASE_URL (or DATABASE_URL_FILE) is required when STORAGE_BACKEND=postgres")
        return PostgresStore(dsn=dsn, max_rows=max_rows, role=role, pool_min=pool_min, pool_max=pool_max)
    raise ValueError(f"unsupported STORAGE_BACKEND={backend!r} (expected 'postgres' or 'memory')")


class ServiceRuntime:
    """Manages lifecycle of the app, metrics, and optional admin HTTP servers."""

    def __init__(
        self,
        store,
        *,
        role: str = "catalog",
        bind_host: str = "0.0.0.0",
        app_port: int = 9898,
        metrics_port: int = 9797,
        admin_port: int = 9999,
        fault_enabled: bool = False,
        fault_token: str = "",
        faults: FaultController | None = None,
        catalog_url: str = "http://127.0.0.1:9891",
        payment_url: str = "http://127.0.0.1:9893",
        upstream_timeout_s: float = DEFAULT_UPSTREAM_TIMEOUT_S,
    ) -> None:
        if role not in VALID_ROLES:
            raise ValueError(f"unsupported SERVICE_ROLE={role!r} (expected one of {VALID_ROLES})")
        if fault_enabled and not fault_token:
            raise ValueError("FAULT_TOKEN or FAULT_TOKEN_FILE is required when FAULT_ENABLED=1")
        self.role = role
        self.store = store
        self.faults = faults or FaultController()
        self.metrics = ServiceMetrics(version=__version__, backend=store.backend, role=role)
        self.app_server = ThreadingHTTPServer(
            (bind_host, app_port),
            make_app_handler(
                store,
                self.metrics,
                self.faults,
                role=role,
                catalog_url=catalog_url,
                payment_url=payment_url,
                upstream_timeout_s=upstream_timeout_s,
            ),
        )
        self.metrics_server = ThreadingHTTPServer(
            (bind_host, metrics_port), make_metrics_handler(self.metrics, self.faults)
        )
        self.admin_server: ThreadingHTTPServer | None = None
        if fault_enabled:
            self.admin_server = ThreadingHTTPServer(
                (bind_host, admin_port), make_admin_handler(self.faults, fault_token)
            )
        self._threads: list[threading.Thread] = []

    def start(self) -> None:
        servers = [("app", self.app_server), ("metrics", self.metrics_server)]
        if self.admin_server is not None:
            servers.append(("admin", self.admin_server))
        for name, srv in servers:
            thread = threading.Thread(target=srv.serve_forever, name=f"http-{name}", daemon=True)
            thread.start()
            self._threads.append(thread)

    def stop(self) -> None:
        self.faults.clear()
        servers = [self.app_server, self.metrics_server]
        if self.admin_server is not None:
            servers.append(self.admin_server)
        for srv in servers:
            srv.shutdown()
            srv.server_close()
        for thread in self._threads:
            thread.join(timeout=2.0)
        if hasattr(self.store, "close"):
            self.store.close()


def main() -> int:
    role = os.environ.get("SERVICE_ROLE", "catalog").strip().lower() or "catalog"
    store = build_store_from_env()
    bind_host = os.environ.get("BIND_HOST", "0.0.0.0")
    app_port = int(os.environ.get("APP_PORT", "9898"))
    metrics_port = int(os.environ.get("METRICS_PORT", "9797"))
    admin_port = int(os.environ.get("ADMIN_PORT", "9999"))
    fault_enabled = os.environ.get("FAULT_ENABLED", "0").strip() in ("1", "true", "yes")
    fault_token = load_fault_token() if fault_enabled else ""
    catalog_url = os.environ.get("CATALOG_URL", "http://127.0.0.1:9891").strip()
    payment_url = os.environ.get("PAYMENT_URL", "http://127.0.0.1:9893").strip()
    upstream_timeout_s = float(os.environ.get("UPSTREAM_TIMEOUT_S", str(DEFAULT_UPSTREAM_TIMEOUT_S)))

    runtime = ServiceRuntime(
        store,
        role=role,
        bind_host=bind_host,
        app_port=app_port,
        metrics_port=metrics_port,
        admin_port=admin_port,
        fault_enabled=fault_enabled,
        fault_token=fault_token,
        catalog_url=catalog_url,
        payment_url=payment_url,
        upstream_timeout_s=upstream_timeout_s,
    )
    runtime.start()

    if isinstance(store, PostgresStore):
        threading.Thread(target=store.try_init_with_backoff, name="db-warmup", daemon=True).start()

    json_log(
        "INFO",
        "service_started",
        version=__version__,
        role=role,
        backend=store.backend,
        bind_host=bind_host,
        app_port=app_port,
        metrics_port=metrics_port,
        fault_enabled=fault_enabled,
        admin_port=admin_port if fault_enabled else None,
    )

    stop_event = threading.Event()

    def _handle_signal(signum, _frame) -> None:
        json_log("INFO", "shutdown_signal_received", signal=signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    while not stop_event.wait(timeout=1.0):
        pass

    runtime.stop()
    json_log("INFO", "service_stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
