# Terraform (Cloud Run)

Minimal Cloud Run v2 configuration for `hookd`. It is kept as a reference and validated offline with `terraform fmt` and `terraform validate` (not applied automatically).

- Creates a dedicated runtime service account with `secretAccessor` access only to the configured Secret Manager secrets.
- Mounts `DATABASE_URL` (required) and `API_KEY` / `SIGNING_SECRET` (optional) from Secret Manager.
- Sets `cpu_idle = false` so the in-process polling worker keeps running between HTTP requests.
- Probes `/healthz` for both startup and liveness.

PostgreSQL and the Secret Manager secrets themselves are expected to exist already.

## Offline validation

```sh
cd deploy/terraform
terraform fmt -check
terraform init -backend=false
terraform validate
```

## Notes before applying

- Leaving `min_instances = 0` scales down to zero when idle; set `min_instances = 1` (which incurs continuous billing) if deliveries must be polled without waiting for an incoming HTTP request.
- This module does not grant `roles/run.invoker` to `allUsers`, so unauthenticated access stays disabled by default.
