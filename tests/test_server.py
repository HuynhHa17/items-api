import json
from pathlib import Path
import tempfile
import unittest
import urllib.error
import urllib.request

from items_api.server import (
    FaultController,
    MemoryStore,
    PaymentNoDbStore,
    PostgresStore,
    ServiceRuntime,
    build_store_from_env,
    resolve_database_url,
)


class FakeCursor:
    def __init__(self, state: dict, conn) -> None:
        self._state = state
        self._conn = conn
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql: str, params=()) -> None:
        if not self._state["online"] or self._conn.closed:
            self._conn.broken = True
            raise ConnectionError("connection lost")
        text = sql.strip().upper()
        if text.startswith("CREATE TABLE"):
            self._state["schema_created"] = True
        elif text == "SELECT 1":
            self._result = [(1,)]
        elif text.startswith("SELECT COUNT(*) FROM PRODUCTS"):
            self._result = [(len(self._state["products"]),)]
        elif text.startswith("INSERT INTO PRODUCTS"):
            pid, sku, name, price = params
            self._state["products"].setdefault(int(pid), (int(pid), str(sku), str(name), int(price)))
        elif text.startswith("INSERT INTO STOCK"):
            pid, avail = params
            self._state["stock"].setdefault(int(pid), int(avail))
        elif text.startswith("SELECT P.ID, P.SKU, P.NAME, P.PRICE_CENTS, S.AVAILABLE FROM PRODUCTS P JOIN STOCK S"):
            if "WHERE P.ID =" in text:
                pid = int(params[0])
                p = self._state["products"].get(pid)
                self._result = [(*p, self._state["stock"][pid])] if p else []
            else:
                limit = int(params[0])
                rows = [(*self._state["products"][k], self._state["stock"][k]) for k in sorted(self._state["products"])[:limit]]
                self._result = rows
        elif text.startswith("UPDATE STOCK S"):
            qty, _, _, pid = int(params[0]), int(params[1]), int(params[2]), int(params[3])
            if pid not in self._state["products"]:
                self._result = []
            else:
                avail = self._state["stock"][pid]
                new_avail = avail - qty if avail >= qty else max(0, 120 - qty)
                self._state["stock"][pid] = new_avail
                self._result = [(new_avail, self._state["products"][pid][3])]
        elif text.startswith("INSERT INTO ITEMS"):
            title = params[0]
            new_id = self._state["next_id"]
            self._state["next_id"] += 1
            row = (new_id, title, "2026-12-09T10:00:00Z")
            self._state["rows"].append(row)
            self._result = [row]
        elif text.startswith("DELETE FROM ITEMS WHERE ID <="):
            cutoff = int(params[0])
            self._state["rows"] = [r for r in self._state["rows"] if r[0] > cutoff]
            self._result = []
        elif text.startswith("SELECT ID, TITLE, CREATED_AT FROM ITEMS"):
            limit = int(params[0])
            ordered = list(reversed(self._state["rows"]))[:limit]
            self._result = ordered

    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return list(self._result or [])


class FakeConn:
    def __init__(self, state: dict) -> None:
        self._state = state
        self.closed = False
        self.broken = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self._state, self)

    def close(self) -> None:
        self.closed = True


def _http_request(url: str, method: str = "GET", body: dict | None = None, headers: dict | None = None):
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    req_headers = dict(headers or {})
    if raw is not None:
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=raw, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=3) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8")


class ItemsApiContractTests(unittest.TestCase):
    def test_pooled_postgres_livez_stays_200_and_readyz_auto_reconnects_after_outage(self):
        db_state = {
            "online": False,
            "schema_created": False,
            "next_id": 1,
            "rows": [],
            "products": {},
            "stock": {},
            "connect_calls": 0,
        }

        def connect_fn(_dsn: str):
            if not db_state["online"]:
                raise ConnectionError("database unreachable")
            db_state["connect_calls"] += 1
            return FakeConn(db_state)

        store = PostgresStore("postgresql://fake/db", connect_fn=connect_fn, max_rows=5, trim_every=1, pool_max=4)
        rt = ServiceRuntime(store, role="catalog", bind_host="127.0.0.1", app_port=0, metrics_port=0)
        rt.start()
        self.addCleanup(rt.stop)
        app_port = rt.app_server.server_address[1]

        # 1. Booted while DB is offline: /livez is 200, /readyz is 503 {"db":"down"}
        code, body = _http_request(f"http://127.0.0.1:{app_port}/livez")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["status"], "alive")

        code, body = _http_request(f"http://127.0.0.1:{app_port}/readyz")
        self.assertEqual(code, 503)
        self.assertEqual(json.loads(body)["db"], "down")

        # 2. DB comes online: /readyz recovers to 200 and seeds 50 shoe products; pool reuses single connection!
        db_state["online"] = True
        code, body = _http_request(f"http://127.0.0.1:{app_port}/readyz")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body), {"status": "ready", "backend": "postgres"})

        code, body = _http_request(f"http://127.0.0.1:{app_port}/api/products")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["count"], 50)
        # Warm pooled connection reused (only 1 physical connect call across readyz + products + items!)
        self.assertEqual(db_state["connect_calls"], 1)

        # 3. DB drops and comes back: stale pooled socket is discarded and replaced automatically
        db_state["online"] = False
        code, body = _http_request(f"http://127.0.0.1:{app_port}/readyz")
        self.assertEqual(code, 503)
        db_state["online"] = True
        code, body = _http_request(f"http://127.0.0.1:{app_port}/readyz")
        self.assertEqual(code, 200)
        self.assertEqual(db_state["connect_calls"], 2)

    def test_memory_store_caps_retention_and_normalizes_metric_routes(self):
        store = MemoryStore(max_rows=4)
        rt = ServiceRuntime(store, role="catalog", bind_host="127.0.0.1", app_port=0, metrics_port=0)
        rt.start()
        self.addCleanup(rt.stop)
        app_port = rt.app_server.server_address[1]
        metrics_port = rt.metrics_server.server_address[1]

        for idx in range(6):
            code, _ = _http_request(
                f"http://127.0.0.1:{app_port}/api/items",
                method="POST",
                body={"title": f"mem-{idx}"},
            )
            self.assertEqual(code, 201)

        _http_request(f"http://127.0.0.1:{app_port}/api/products/7")
        _http_request(f"http://127.0.0.1:{app_port}/api/products/42")
        _http_request(f"http://127.0.0.1:{app_port}/wp-login.php")

        code, text = _http_request(f"http://127.0.0.1:{metrics_port}/metrics")
        self.assertEqual(code, 200)
        self.assertIn('http_requests_total{method="POST",route="/api/items",status="201"} 6', text)
        self.assertIn('http_requests_total{method="GET",route="/api/products/{id}",status="200"} 2', text)
        self.assertIn('http_requests_total{method="GET",route="other",status="404"} 1', text)
        self.assertNotIn("wp-login", text)
        self.assertNotIn('host="', text)
        self.assertIn('app_build_info{version="2.0.0",backend="memory",role="catalog"} 1', text)

    def test_three_shop_roles_end_to_end_and_upstream_fault_propagation(self):
        # 1. Start catalog, payment (with admin fault port), and order services in-memory
        cat_rt = ServiceRuntime(MemoryStore(), role="catalog", bind_host="127.0.0.1", app_port=0, metrics_port=0)
        pay_rt = ServiceRuntime(
            PaymentNoDbStore(),
            role="payment",
            bind_host="127.0.0.1",
            app_port=0,
            metrics_port=0,
            admin_port=0,
            fault_enabled=True,
            fault_token="pay-tok",
        )
        cat_rt.start()
        pay_rt.start()
        self.addCleanup(cat_rt.stop)
        self.addCleanup(pay_rt.stop)

        cat_port = cat_rt.app_server.server_address[1]
        pay_port = pay_rt.app_server.server_address[1]
        pay_admin = pay_rt.admin_server.server_address[1]

        ord_rt = ServiceRuntime(
            MemoryStore(),
            role="order",
            bind_host="127.0.0.1",
            app_port=0,
            metrics_port=0,
            catalog_url=f"http://127.0.0.1:{cat_port}",
            payment_url=f"http://127.0.0.1:{pay_port}",
        )
        ord_rt.start()
        self.addCleanup(ord_rt.stop)
        ord_port = ord_rt.app_server.server_address[1]
        ord_metrics = ord_rt.metrics_server.server_address[1]

        # Payment /readyz is always 200 with backend="none"
        code, body = _http_request(f"http://127.0.0.1:{pay_port}/readyz")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)["backend"], "none")

        # Place a shoe order -> reserves stock on catalog, charges payment, writes order
        code, body = _http_request(
            f"http://127.0.0.1:{ord_port}/api/orders",
            method="POST",
            body={"product_id": 3, "qty": 2},
        )
        self.assertEqual(code, 201)
        created = json.loads(body)
        self.assertEqual(created["status"], "paid")
        self.assertEqual(created["product_id"], 3)
        self.assertEqual(created["qty"], 2)

        # Fetch order by ID and verify stock decremented from 120 -> 118 on catalog
        code, fetched = _http_request(f"http://127.0.0.1:{ord_port}/api/orders/{created['id']}")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(fetched)["id"], created["id"])

        code, prod = _http_request(f"http://127.0.0.1:{cat_port}/api/products/3")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(prod)["available"], 118)

        # Inject 100% 5xx fault on payment -> order fails with 502 while catalog stays 200 healthy!
        code, _ = _http_request(
            f"http://127.0.0.1:{pay_admin}/admin/fault",
            method="POST",
            body={"error_rate": 1.0, "ttl_s": 60},
            headers={"Authorization": "Bearer pay-tok"},
        )
        self.assertEqual(code, 200)

        code, _ = _http_request(
            f"http://127.0.0.1:{ord_port}/api/orders",
            method="POST",
            body={"product_id": 3, "qty": 1},
        )
        self.assertEqual(code, 502)

        # Catalog browsing remains completely unaffected (partial blast radius!)
        code, _ = _http_request(f"http://127.0.0.1:{cat_port}/api/products")
        self.assertEqual(code, 200)

        # Verify upstream telemetry exposes exact upstream codes on order-api /metrics
        _, mtext = _http_request(f"http://127.0.0.1:{ord_metrics}/metrics")
        self.assertIn('app_upstream_requests_total{upstream="catalog",code="200"} 2', mtext)
        self.assertIn('app_upstream_requests_total{upstream="payment",code="200"} 1', mtext)
        self.assertIn('app_upstream_requests_total{upstream="payment",code="500"} 1', mtext)
        self.assertIn('app_upstream_duration_seconds_count{upstream="payment"} 2', mtext)
        self.assertIn('app_build_info{version="2.0.0",backend="memory",role="order"} 1', mtext)

    def test_password_file_and_payment_role_env_resolution(self):
        with tempfile.TemporaryDirectory() as tmp:
            pw_file = Path(tmp) / "pg_pass"
            pw_file.write_text("s3cr3t!pass\n", encoding="utf-8")
            dsn = resolve_database_url({
                "DATABASE_URL": "postgresql://catalog_app@100.64.0.20:5432/shop_db",
                "POSTGRES_PASSWORD_FILE": str(pw_file),
            })
            self.assertEqual(dsn, "postgresql://catalog_app:s3cr3t%21pass@100.64.0.20:5432/shop_db")

            pay_store = build_store_from_env({"SERVICE_ROLE": "payment", "DATABASE_URL": dsn})
            self.assertIsInstance(pay_store, PaymentNoDbStore)

    def test_fault_injection_auth_ttl_cap_and_metrics_marker(self):
        now = [100.0]
        slept = []
        faults = FaultController(
            clock=lambda: now[0],
            sleep_fn=lambda s: slept.append(s),
            rng=lambda: 0.1,
        )
        rt = ServiceRuntime(
            MemoryStore(),
            role="catalog",
            bind_host="127.0.0.1",
            app_port=0,
            metrics_port=0,
            admin_port=0,
            fault_enabled=True,
            fault_token="secret-fault-token",
            faults=faults,
        )
        rt.start()
        self.addCleanup(rt.stop)
        app_port = rt.app_server.server_address[1]
        metrics_port = rt.metrics_server.server_address[1]
        admin_port = rt.admin_server.server_address[1]
        auth = {"Authorization": "Bearer secret-fault-token"}

        code, _ = _http_request(
            f"http://127.0.0.1:{admin_port}/admin/fault",
            method="POST",
            body={"error_rate": 1.0},
        )
        self.assertEqual(code, 401)

        code, _ = _http_request(
            f"http://127.0.0.1:{admin_port}/admin/fault",
            method="POST",
            body={"error_rate": 0.5, "ttl_s": 901},
            headers=auth,
        )
        self.assertEqual(code, 400)

        code, body = _http_request(
            f"http://127.0.0.1:{admin_port}/admin/fault",
            method="POST",
            body={"latency_ms": 250, "error_rate": 0.5, "ttl_s": 60},
            headers=auth,
        )
        self.assertEqual(code, 200)
        self.assertTrue(json.loads(body)["active"]["latency"])

        _, mtext = _http_request(f"http://127.0.0.1:{metrics_port}/metrics")
        self.assertIn('app_fault_active{type="latency"} 1', mtext)

        code, _ = _http_request(f"http://127.0.0.1:{app_port}/api/products")
        self.assertEqual(code, 500)
        self.assertEqual(slept, [0.25])

        now[0] = 165.0
        code, _ = _http_request(f"http://127.0.0.1:{app_port}/api/products")
        self.assertEqual(code, 200)


if __name__ == "__main__":
    unittest.main()
