import json
import unittest
import urllib.error
import urllib.request

from items_api.server import (
    FaultController,
    MemoryStore,
    PostgresStore,
    ServiceRuntime,
)


class FakeCursor:
    def __init__(self, state: dict) -> None:
        self._state = state
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql: str, params=()) -> None:
        text = sql.strip().upper()
        if text.startswith("CREATE TABLE"):
            self._state["schema_created"] = True
        elif text == "SELECT 1":
            self._result = [(1,)]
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

    def cursor(self) -> FakeCursor:
        return FakeCursor(self._state)

    def close(self) -> None:
        return None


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
    def test_livez_stays_200_when_db_down_and_readyz_recovers_automatically(self):
        db_state = {"online": False, "schema_created": False, "next_id": 1, "rows": []}

        def connect_fn(_dsn: str):
            if not db_state["online"]:
                raise ConnectionError("database unreachable")
            return FakeConn(db_state)

        store = PostgresStore("postgresql://fake/db", connect_fn=connect_fn, max_rows=5, trim_every=1)
        rt = ServiceRuntime(store, bind_host="127.0.0.1", app_port=0, metrics_port=0)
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

        # 2. DB starts up: /readyz automatically recovers to 200 without restarting the service
        db_state["online"] = True
        code, body = _http_request(f"http://127.0.0.1:{app_port}/readyz")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body), {"status": "ready", "backend": "postgres"})

        # 3. Insert 8 items with max_rows=5 -> oldest rows trimmed automatically
        for idx in range(8):
            code, _ = _http_request(
                f"http://127.0.0.1:{app_port}/api/items",
                method="POST",
                body={"title": f"item-{idx}"},
            )
            self.assertEqual(code, 201)

        code, body = _http_request(f"http://127.0.0.1:{app_port}/api/items")
        self.assertEqual(code, 200)
        items = json.loads(body)["items"]
        self.assertEqual(len(items), 5)
        self.assertEqual([it["id"] for it in items], [8, 7, 6, 5, 4])

        # 4. DB stops again -> /livez remains 200 while /readyz drops to 503
        db_state["online"] = False
        code, _ = _http_request(f"http://127.0.0.1:{app_port}/livez")
        self.assertEqual(code, 200)
        code, body = _http_request(f"http://127.0.0.1:{app_port}/readyz")
        self.assertEqual(code, 503)
        self.assertEqual(json.loads(body)["db"], "down")

    def test_memory_store_caps_retention_and_normalizes_metric_routes(self):
        store = MemoryStore(max_rows=4)
        rt = ServiceRuntime(store, bind_host="127.0.0.1", app_port=0, metrics_port=0)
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

        code, body = _http_request(f"http://127.0.0.1:{app_port}/api/items")
        self.assertEqual(code, 200)
        self.assertEqual([it["id"] for it in json.loads(body)["items"]], [6, 5, 4, 3])

        # Random scanner paths must collapse into route="other" to prevent cardinality explosion
        _http_request(f"http://127.0.0.1:{app_port}/wp-login.php")
        _http_request(f"http://127.0.0.1:{app_port}/random/scan/99999")

        code, text = _http_request(f"http://127.0.0.1:{metrics_port}/metrics")
        self.assertEqual(code, 200)
        self.assertIn('http_requests_total{method="POST",route="/api/items",status="201"} 6', text)
        self.assertIn('http_requests_total{method="GET",route="other",status="404"} 2', text)
        self.assertNotIn("wp-login", text)
        self.assertNotIn('host="', text)
        self.assertNotIn('site="', text)
        self.assertNotIn('environment="', text)
        self.assertIn('app_build_info{version="1.0.1",backend="memory"} 1', text)
        self.assertIn('app_fault_active{type="latency"} 0', text)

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

        # Missing or wrong token -> 401
        code, _ = _http_request(
            f"http://127.0.0.1:{admin_port}/admin/fault",
            method="POST",
            body={"error_rate": 1.0},
        )
        self.assertEqual(code, 401)

        # ttl_s > 900 -> 400 rejected
        code, _ = _http_request(
            f"http://127.0.0.1:{admin_port}/admin/fault",
            method="POST",
            body={"error_rate": 0.5, "ttl_s": 901},
            headers=auth,
        )
        self.assertEqual(code, 400)

        # Configure latency + error_rate with ttl_s=60
        code, body = _http_request(
            f"http://127.0.0.1:{admin_port}/admin/fault",
            method="POST",
            body={"latency_ms": 250, "error_rate": 0.5, "ttl_s": 60},
            headers=auth,
        )
        self.assertEqual(code, 200)
        self.assertTrue(json.loads(body)["active"]["latency"])
        self.assertTrue(json.loads(body)["active"]["error_rate"])

        # Metrics reflect app_fault_active=1 immediately (ground-truth t0)
        _, mtext = _http_request(f"http://127.0.0.1:{metrics_port}/metrics")
        self.assertIn('app_fault_active{type="latency"} 1', mtext)
        self.assertIn('app_fault_active{type="error_rate"} 1', mtext)

        # Request hits injected sleep (0.25s) and returns 500 (rng=0.1 < 0.5)
        code, _ = _http_request(f"http://127.0.0.1:{app_port}/api/items")
        self.assertEqual(code, 500)
        self.assertEqual(slept, [0.25])

        # Advance clock past TTL -> fault auto-expires without manual cleanup
        now[0] = 165.0
        _, mtext = _http_request(f"http://127.0.0.1:{metrics_port}/metrics")
        self.assertIn('app_fault_active{type="latency"} 0', mtext)
        self.assertIn('app_fault_active{type="error_rate"} 0', mtext)
        code, _ = _http_request(f"http://127.0.0.1:{app_port}/api/items")
        self.assertEqual(code, 200)


if __name__ == "__main__":
    unittest.main()
