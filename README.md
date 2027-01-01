<img src="docs/logo.svg" alt="hookd logo" width="72" height="72">

# hookd

Webhook delivery and retry service written in Go and PostgreSQL.

Accepts webhook payloads over HTTP, persists them in PostgreSQL, and delivers them from a background worker with exponential backoff, idempotency keys, and default SSRF protection.

```text
Client --POST /deliveries--> API --> PostgreSQL (deliveries)
                                          ^
                                          | FOR UPDATE SKIP LOCKED
target_url <--HTTP POST-- Worker ---------+
```

## Quick start

```sh
docker compose up --build
```

Enqueue a delivery:

```sh
curl -i -X POST http://localhost:8080/deliveries \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-123" \
  -d '{"target_url":"https://httpbin.org/post","payload":{"event":"order.created"}}'
```

If `API_KEY` is set, include `-H "Authorization: Bearer $API_KEY"` on every endpoint except `/healthz`.

Check delivery status:

```sh
curl http://localhost:8080/deliveries/<id>
curl http://localhost:8080/deliveries/<id>/attempts
curl "http://localhost:8080/deliveries?status=pending&limit=20"
curl -i -X POST http://localhost:8080/deliveries/<id>/retry
curl http://localhost:8080/healthz
curl http://localhost:8080/metrics
```

## API

- `POST /deliveries` - enqueue a delivery (`202 Accepted`, or `200 OK` if `Idempotency-Key` / `idempotency_key` already exists)
- `GET /deliveries` - list deliveries (`?status=pending|succeeded|failed&limit=1..100`)
- `GET /deliveries/{id}` - inspect a delivery, attempt count, and last error
- `GET /deliveries/{id}/attempts` - list attempt history (status code, error, duration, timestamp)
- `POST /deliveries/{id}/retry` - requeue a failed delivery (`202 Accepted`, `409 Conflict` if not failed)
- `GET /healthz` - checks database connectivity (always unauthenticated)
- `GET /metrics` - Prometheus text format counters (`hookd_deliveries_*_total`, `hookd_http_*_total`)

## Configuration

| Variable | Default |
|---|---|
| `ADDR` | `:8080` |
| `DATABASE_URL` | `postgres://hookd:hookd@localhost:5432/hookd?sslmode=disable` |
| `API_KEY` | _(empty; when set, requires `Authorization: Bearer <API_KEY>` except on `/healthz`)_ |
| `SIGNING_SECRET` | _(empty; when set, adds `X-Hookd-Timestamp` and `X-Hookd-Signature: sha256=<hex>` over `<timestamp>.<payload>`)_ |
| `ALLOW_PRIVATE_TARGETS` | `false` _(when `true` or `1`, allows loopback, private, and link-local targets)_ |
| `WORKER_CONCURRENCY` | `1` _(number of concurrent worker loops polling PostgreSQL)_ |

Prebuilt binaries (with SQL migrations embedded) are available on the [Releases](https://github.com/Custard-dev/hookd/releases) page.

## Deploy

Kubernetes manifests for running `hookd` with 2 replicas, non-root `securityContext`, and `/healthz` probes are in [`deploy/k8s/`](deploy/k8s/README.md).

A Cloud Run v2 Terraform config (validated offline with `terraform validate`) is in [`deploy/terraform/`](deploy/terraform/README.md).

## Observability

Start `hookd` together with Prometheus (scraping `/metrics` and loading alert rules from `deploy/observability/alerts.yml`):

```sh
docker compose --profile observability up --build
```

Prometheus is exposed at `http://localhost:9090`. Alert triage steps are in [`docs/runbook.md`](docs/runbook.md).

## Testing

Unit tests run without a database:

```sh
go test ./...
```

To run the PostgreSQL integration test in `internal/store`, set `TEST_DATABASE_URL`:

```sh
TEST_DATABASE_URL="postgres://hookd:hookd@localhost:5432/hookd?sslmode=disable" go test -v ./...
```

GitHub Actions starts a PostgreSQL 17 service container and runs `go test -race ./...`.

## Design decisions

- Deliveries are stored in PostgreSQL and claimed with `FOR UPDATE SKIP LOCKED`, so multiple workers can poll safely without adding a separate broker.
- `ClaimNext` bumps `attempts` and pushes `next_attempt_at` forward atomically as a lease, so a crashed worker does not block a row forever.
- `Idempotency-Key` is backed by a `UNIQUE` index on `idempotency_key`; duplicate requests return the existing delivery with `200 OK`.
- Uses standard library `net/http` routing and `log/slog` JSON logging to keep external dependencies down to `pgx`.
- Private, loopback, and link-local `target_url` targets are blocked by default (re-checked at dial time and on redirects); set `ALLOW_PRIVATE_TARGETS=true` for local testing.
- Startup migrations run under `pg_advisory_xact_lock` and track applied versions in `schema_migrations`, so multiple pods can start against the same database.
- Retries use exponential backoff with equal jitter (50–100% of the computed delay, capped at `MaxBackoff`) to reduce thundering herds after target recovery.
- Trade-offs: `API_KEY` is a single shared bearer token (no per-client keys or scopes), and migrations are forward-only (no automatic down migrations).
