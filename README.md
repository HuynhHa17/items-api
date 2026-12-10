# items-api (`shop-api` v2.0.0)

Lightweight multi-role shoe shop REST microservice (`SERVICE_ROLE=catalog|order|payment`) with separated application, OpenMetrics, and bounded fault-injection HTTP ports. Designed for non-root, read-only container deployments (`linux/amd64` and `linux/arm64`) backed by either pooled PostgreSQL or bounded in-memory storage.

## 1. Roles (`SERVICE_ROLE`)

- **`catalog` (default):**
  - `GET /api/products?limit=50` — List shoe catalog joined with current inventory (`~50` seeded shoe models).
  - `GET /api/products/{id}` — Inspect a single product and stock count.
  - `POST /api/stock/reserve` — Atomically reserve inventory (`{"product_id": 1, "qty": 1}`).
- **`order`:**
  - `POST /api/orders` — Calls `catalog` (`POST /api/stock/reserve`) then `payment` (`POST /api/pay`, `2s` timeout) before recording the paid order.
  - `GET /api/orders?limit=20` & `GET /api/orders/{id}` — List or fetch orders.
- **`payment`:**
  - `POST /api/pay` — Mock third-party payment gateway (`{"amount_cents": 12900}`). Uses zero database connections; `/readyz` is always `200` while alive.

## 2. Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `SERVICE_ROLE` | `catalog` | Service persona: `catalog`, `order`, or `payment` |
| `STORAGE_BACKEND` | `postgres` if DSN set, else `memory` | Storage engine (`payment` always uses `none`) |
| `DATABASE_URL` | *(empty)* | PostgreSQL DSN (`postgresql://user@host:5432/db`) |
| `DATABASE_URL_FILE` | *(empty)* | Path to file containing full PostgreSQL DSN |
| `POSTGRES_PASSWORD_FILE` | *(empty)* | Path to file containing DB password (injected into `DATABASE_URL`) |
| `DB_POOL_MIN` / `DB_POOL_MAX` | `1` / `4` | Connection pool bounds with health check and automatic reconnect |
| `CATALOG_URL` | `http://127.0.0.1:9891` | Upstream catalog URL used by `order` role |
| `PAYMENT_URL` | `http://127.0.0.1:9893` | Upstream payment URL used by `order` role |
| `UPSTREAM_TIMEOUT_S` | `2.0` | Timeout in seconds for outbound upstream HTTP calls |
| `APP_PORT` / `METRICS_PORT` / `ADMIN_PORT` | `9898` / `9797` / `9999` | Separated HTTP listener ports |
| `FAULT_ENABLED` | `0` | Enable `/admin/fault` on `ADMIN_PORT` (`ttl_s <= 900`) |
| `FAULT_TOKEN` / `FAULT_TOKEN_FILE` | *(empty)* | Bearer token or secret file required for `/admin/fault` |

## 3. Observability Contract (`:9797/metrics`)

- `http_requests_total{method,route,status}` & `http_request_duration_seconds_{bucket,sum,count}{route}`
- `app_upstream_requests_total{upstream,code}` & `app_upstream_duration_seconds_{bucket,sum,count}{upstream}`
- `app_fault_active{type="latency"|"error_rate"|"cpu_burn"}`
- `app_build_info{version="2.0.0",backend,role} 1`
