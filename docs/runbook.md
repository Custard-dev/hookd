# hookd Runbook

Operational guide for `hookd`.

## Quick checks

```sh
curl -i http://localhost:8080/healthz
curl -s http://localhost:8080/metrics
```

- `/healthz` returns `200 OK` when PostgreSQL responds to `Ping`, or `503 Service Unavailable` otherwise. It is always unauthenticated.
- `/metrics` exposes Prometheus counters (`hookd_deliveries_*_total`, `hookd_http_*_total`). When `API_KEY` is set, `/metrics` requires `Authorization: Bearer <API_KEY>`.

## Alerts & symptoms

### `HookdDown` (critical)

Prometheus cannot scrape `hookd:8080/metrics`.

1. Check process/container status and structured JSON logs on stdout (`slog`).
2. Check PostgreSQL connectivity via `/healthz`. If it returns `503`, inspect the database before restarting `hookd`.
3. If `API_KEY` was enabled in a scrape target environment, make sure Prometheus is configured with the matching bearer token (or scrape on an internal network where `API_KEY` is scoped appropriately).

### `HookdDeliveryFailureRateHigh` (warning)

More than 10% of delivery attempts failed over the last 5 minutes.

1. List failed deliveries:
   ```sh
   curl -s "http://localhost:8080/deliveries?status=failed&limit=20"
   ```
2. Inspect attempt history for a specific delivery to separate receiver outages (`5xx` / timeout) from client/policy errors (e.g., SSRF block on private targets):
   ```sh
   curl -s http://localhost:8080/deliveries/<id>/attempts
   ```
3. After the target endpoint recovers, requeue failed deliveries explicitly:
   ```sh
   curl -i -X POST http://localhost:8080/deliveries/<id>/retry
   ```
   (`202 Accepted` when requeued, `409 Conflict` if the delivery is not in `failed` status.)

### `HookdUnauthorizedSpike` (warning)

More than 1 req/s rejected with `401 Unauthorized` over the last 5 minutes.

1. Check whether `API_KEY` was rotated without updating callers.
2. Confirm requests send `Authorization: Bearer <API_KEY>` (exact prefix, constant-time comparison).
3. Check upstream load balancer / reverse proxy logs for unexpected clients or misconfigured health checks hitting endpoints other than `/healthz`.

### Pending backlog growing

1. Check pending deliveries:
   ```sh
   curl -s "http://localhost:8080/deliveries?status=pending&limit=50"
   ```
2. If workers are healthy but slow, increase `WORKER_CONCURRENCY` (default `1`). Multiple workers and pods claim rows safely using `FOR UPDATE SKIP LOCKED`.
3. If a worker crashed mid-delivery, its lease (`next_attempt_at`) will expire automatically and another worker will pick the row up.

## Restart & rollback notes

- Startup migrations run under `pg_advisory_xact_lock`, so multiple pods can start concurrently against the same database.
- Migrations are forward-only (no automatic down migrations). Roll back application images only when compatible with the current schema version.
- On `SIGTERM` / `SIGINT`, `hookd` stops accepting new HTTP requests with a 10-second graceful shutdown timeout and waits for active worker loops to finish.
