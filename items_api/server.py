"""HTTP items service with separated app, metrics, and fault-injection ports."""

from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timezone
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import pathlib
import random
import signal
import sys
import threading
import time
from typing import Callable
from urllib.parse import parse_qs, urlsplit

from items_api import __version__

try:
    import psycopg
except ImportError:  # unit tests can inject a connect_fn without libpq installed
    psycopg = None

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)
KNOWN_ROUTES = frozenset({"/livez", "/readyz", "/api/items"})
FAULT_TYPES = ("latency", "error_rate", "cpu_burn")
MAX_BODY_BYTES = 64 * 1024
MAX_TTL_SECONDS = 900.0
DEFAULT_TTL_SECONDS = 300.0
DEFAULT_MAX_ITEMS = 10_000

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS items (
    id         BIGSERIAL PRIMARY KEY,
    title      TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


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
    return clean if clean in KNOWN_ROUTES else "other"


class ServiceMetrics:
    """Thread-safe OpenMetrics registry without host/site/environment labels."""

    def __init__(self, version: str, backend: str) -> None:
        self._lock = threading.Lock()
        self.version = version
        self.backend = backend
        self.requests: Counter[tuple[str, str, str]] = Counter()
        self.hist_buckets: dict[str, list[int]] = {}
        self.hist_sum: dict[str, float] = {}
        self.hist_count: dict[str, int] = {}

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
            "# HELP app_fault_active Whether a deliberate fault injection mode is currently active (1) or inactive (0).",
            "# TYPE app_fault_active gauge",
        ])
        for ftype in FAULT_TYPES:
            val = 1 if active_faults.get(ftype, False) else 0
            lines.append(f'app_fault_active{{type="{ftype}"}} {val}')
        lines.extend([
            "# HELP app_build_info Static build and storage backend metadata.",
            "# TYPE app_build_info gauge",
            f'app_build_info{{version="{self.version}",backend="{self.backend}"}} 1',
            "",
        ])
        return "\n".join(lines)


class MemoryStore:
    """Bounded in-memory ring buffer store compatible with read-only root filesystems."""

    backend = "memory"

    def __init__(self, max_rows: int = DEFAULT_MAX_ITEMS) -> None:
        self._lock = threading.Lock()
        self._items: deque[dict] = deque(maxlen=max_rows)
        self._next_id = 1

    def ping(self) -> bool:
        return True

    def list_items(self, limit: int = 50) -> list[dict]:
        with self._lock:
            items = list(self._items)
        items.reverse()
        return items[:limit]

    def create_item(self, title: str) -> dict:
        now_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        with self._lock:
            item = {"id": self._next_id, "title": title, "created_at": now_iso}
            self._next_id += 1
            self._items.append(item)
            return dict(item)


class PostgresStore:
    """PostgreSQL store with automatic reconnection and bounded row retention."""

    backend = "postgres"

    def __init__(
        self,
        dsn: str,
        connect_fn: Callable | None = None,
        max_rows: int = DEFAULT_MAX_ITEMS,
        trim_every: int = 100,
    ) -> None:
        if connect_fn is None:
            if psycopg is None:
                raise RuntimeError("psycopg is required for the postgres storage backend")
            connect_fn = lambda url: psycopg.connect(url, connect_timeout=3, autocommit=True)
        self._dsn = dsn
        self._connect_fn = connect_fn
        self._max_rows = max_rows
        self._trim_every = max(1, trim_every)
        self._schema_ready = False
        self._schema_lock = threading.Lock()

    def _open(self):
        return self._connect_fn(self._dsn)

    def _ensure_schema(self, conn) -> None:
        if self._schema_ready:
            return
        with self._schema_lock:
            if self._schema_ready:
                return
            with conn.cursor() as cur:
                cur.execute(SCHEMA_SQL)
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
            conn = self._open()
            try:
                self._ensure_schema(conn)
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
                return True
            finally:
                conn.close()
        except Exception as exc:
            json_log("WARN", "database readiness probe failed", error=str(exc))
            return False

    def list_items(self, limit: int = 50) -> list[dict]:
        conn = self._open()
        try:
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
        finally:
            conn.close()

    def create_item(self, title: str) -> dict:
        conn = self._open()
        try:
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
        finally:
            conn.close()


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


def make_app_handler(store, metrics: ServiceMetrics, faults: FaultController):
    class AppHandler(BaseHTTPRequestHandler):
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
                    _send_json(self, status, {"status": "alive"})
                    return

                if method == "GET" and clean_path == "/readyz":
                    if store.ping():
                        status = 200
                        _send_json(self, status, {"status": "ready", "backend": store.backend})
                    else:
                        status = 503
                        _send_json(self, status, {"status": "not_ready", "db": "down"})
                    return

                if clean_path == "/api/items" and method in ("GET", "POST"):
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
                        items = store.list_items(limit=limit)
                        status = 200
                        _send_json(self, status, {"items": items, "backend": store.backend})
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
                    created = store.create_item(title)
                    status = 201
                    _send_json(self, status, created)
                    return

                status = 404
                _send_json(self, status, {"error": "not_found"})
            except Exception as exc:
                status = 503
                json_log("ERROR", "request failed", method=method, route=route, error=str(exc))
                _send_json(self, status, {"error": "backend_unavailable"})
            finally:
                duration = max(0.0, time.perf_counter() - started)
                metrics.observe(method, route, status, duration)
                json_log(
                    "INFO",
                    "http_request",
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


def build_store_from_env(environ: dict | None = None):
    env = os.environ if environ is None else environ
    max_rows = int(env.get("MAX_ITEMS", str(DEFAULT_MAX_ITEMS)))
    dsn = env.get("DATABASE_URL", "").strip()
    backend = env.get("STORAGE_BACKEND", "").strip().lower()
    if not backend:
        backend = "postgres" if dsn else "memory"
    if backend == "memory":
        return MemoryStore(max_rows=max_rows)
    if backend == "postgres":
        if not dsn:
            raise ValueError("DATABASE_URL is required when STORAGE_BACKEND=postgres")
        return PostgresStore(dsn=dsn, max_rows=max_rows)
    raise ValueError(f"unsupported STORAGE_BACKEND={backend!r} (expected 'postgres' or 'memory')")


class ServiceRuntime:
    """Manages lifecycle of the app, metrics, and optional admin HTTP servers."""

    def __init__(
        self,
        store,
        *,
        bind_host: str = "0.0.0.0",
        app_port: int = 9898,
        metrics_port: int = 9797,
        admin_port: int = 9999,
        fault_enabled: bool = False,
        fault_token: str = "",
        faults: FaultController | None = None,
    ) -> None:
        if fault_enabled and not fault_token:
            raise ValueError("FAULT_TOKEN or FAULT_TOKEN_FILE is required when FAULT_ENABLED=1")
        self.store = store
        self.faults = faults or FaultController()
        self.metrics = ServiceMetrics(version=__version__, backend=store.backend)
        self.app_server = ThreadingHTTPServer(
            (bind_host, app_port), make_app_handler(store, self.metrics, self.faults)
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


def main() -> int:
    store = build_store_from_env()
    bind_host = os.environ.get("BIND_HOST", "0.0.0.0")
    app_port = int(os.environ.get("APP_PORT", "9898"))
    metrics_port = int(os.environ.get("METRICS_PORT", "9797"))
    admin_port = int(os.environ.get("ADMIN_PORT", "9999"))
    fault_enabled = os.environ.get("FAULT_ENABLED", "0").strip() in ("1", "true", "yes")
    fault_token = load_fault_token() if fault_enabled else ""

    runtime = ServiceRuntime(
        store,
        bind_host=bind_host,
        app_port=app_port,
        metrics_port=metrics_port,
        admin_port=admin_port,
        fault_enabled=fault_enabled,
        fault_token=fault_token,
    )
    runtime.start()

    if isinstance(store, PostgresStore):
        # Warm up DB connection with retries in background while /livez already answers 200.
        threading.Thread(target=store.try_init_with_backoff, name="db-warmup", daemon=True).start()

    json_log(
        "INFO",
        "service_started",
        version=__version__,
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
