# items-api

Lightweight REST items service with separated application, OpenMetrics, and fault-injection HTTP ports. Designed for container deployments with either a PostgreSQL backend or a bounded in-memory backend on read-only root filesystems.

## 1. Language & Runtime

- **Language:** Python 3.12 (`ThreadingHTTPServer` standard library + `psycopg[binary]==3.2.6` for PostgreSQL).
- **Container User:** Non-root UID `10001` (`appuser`), compatible with `read_only: true` and `no-new-privileges:true`.
- **Logging:** Single-line structured JSON written to `stdout`; handles `SIGTERM` and `SIGINT` for graceful shutdown.

## 2. Configuration

All configuration is supplied via environment variables (or an `.env` file):

| Variable | Default | Description |
| :--- | :--- | :--- |
| `STORAGE_BACKEND` | `postgres` if `DATABASE_URL` is set, else `memory` | Storage engine: `postgres` or `memory` |
| `DATABASE_URL` | *(empty)* | PostgreSQL connection string (`postgresql://user:pass@host:5432/db`) |
| `MAX_ITEMS` | `10000` | Maximum retained items (ring buffer in `memory`; periodic `DELETE` retention in `postgres`) |
| `BIND_HOST` | `0.0.0.0` | Bind address inside the container for enabled HTTP listeners |
| `APP_PORT` | `9898` | Application HTTP port (`/livez`, `/readyz`, `/api/items`) |
| `METRICS_PORT` | `9797` | Prometheus/OpenMetrics scrape port (`/metrics`) |
| `FAULT_ENABLED` | `0` | Set to `1` to enable the isolated fault-injection listener on `ADMIN_PORT` |
| `ADMIN_PORT` | `9999` | Admin fault-injection HTTP port (`/admin/fault`), active only when `FAULT_ENABLED=1` |
| `FAULT_TOKEN` | *(empty)* | Bearer token required for `/admin/fault` (recommended via env file or `FAULT_TOKEN_FILE`) |
| `FAULT_TOKEN_FILE` | *(empty)* | Path to a secret file containing the Bearer token for `/admin/fault` |

> **Network exposure note:** Listeners bind `0.0.0.0` inside the container namespace. Restrict host exposure of `METRICS_PORT` (`9797`) and `ADMIN_PORT` (`9999`) at the container runtime / Compose `ports:` layer (for example `127.0.0.1:9999:9999` or `<private_ip>:9999:9999`) and never proxy `9797` or `9999` through a public reverse proxy.

## 3. Build

```bash
# Container build (linux/amd64)
docker build -t items-api:local .

# Local development environment
python3 -m pip install -r requirements.txt
python3 -m unittest discover -s tests -t . -v
```

## 4. Run

```bash
# In-memory mode (read-only rootfs friendly)
docker run --rm --read-only -p 9898:9898 -p 127.0.0.1:9797:9797 items-api:local

# PostgreSQL mode with admin fault port bound only to host loopback
docker run --rm --read-only \
  --env-file .env \
  -p 9898:9898 \
  -p 127.0.0.1:9797:9797 \
  -p 127.0.0.1:9999:9999 \
  items-api:local
```

## HTTP & Observability Contract

### Application Port (`:9898`)
- `GET /livez` — Process liveness (`200 {"status": "alive"}`). Never queries external dependencies.
- `GET /readyz` — Dependency readiness (`200 {"status": "ready", "backend": "..."}` or `503 {"status": "not_ready", "db": "down"}`). Automatically reconnects when PostgreSQL recovers without restarting the container.
- `GET /api/items?limit=50` — Returns newest items.
- `POST /api/items` — JSON `{"title": "sample item"}` (`201 Created`).

### Metrics Port (`:9797`)
- `GET /metrics` — Exposes:
  - `http_requests_total{method,route,status}` (`route` normalized to `/livez`, `/readyz`, `/api/items`, or `other`; no host/environment labels are attached by the app).
  - `http_request_duration_seconds_bucket{route,le}`, `_sum`, `_count`.
  - `app_fault_active{type="latency"|"error_rate"|"cpu_burn"}` (`0` or `1`).
  - `app_build_info{version,backend} 1`.

### Admin Fault-Injection Port (`:9999`, requires `FAULT_ENABLED=1` and `Authorization: Bearer <token>`)
- `GET /admin/fault` — Inspect active fault state and remaining TTL.
- `POST /admin/fault` — Configure bounded faults (`ttl_s` capped at `<= 900` seconds, default `300`):
  ```json
  {"latency_ms": 800, "error_rate": 0.2, "cpu_burn_s": 60, "ttl_s": 300}
  ```
  *Note on `cpu_burn_s`:* Because of Python's GIL, the in-process burner thread saturates approximately 1 CPU core (sufficient to saturate containers constrained to `cpus: "0.5"` or `"1.0"`).
- `DELETE /admin/fault` — Immediately clear all active faults.
