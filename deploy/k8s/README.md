# Kubernetes manifests

Minimal manifests for running `hookd` on a local cluster (e.g. `kind`).

- Runs `replicas: 2` to match the `FOR UPDATE SKIP LOCKED` worker design.
- Uses a non-root, read-only container (`USER 65532:65532`, matching the `scratch` Dockerfile).
- Gives pods `terminationGracePeriodSeconds: 30` so in-flight HTTP deliveries and the 5s DB status write can finish after `SIGTERM`.
- Probes `/healthz` for both readiness and liveness (always unauthenticated).

PostgreSQL is not included here; point `DATABASE_URL` at an existing PostgreSQL 17 instance.

## Apply locally

1. Build and load the image (example with `kind`):

```sh
docker build -t hookd:local .
kind load docker-image hookd:local
```

2. Create the Secret (copy `secret.example.yaml` and replace the placeholder URL, or use `kubectl`):

```sh
kubectl create secret generic hookd-secret \
  --from-literal=DATABASE_URL='postgres://hookd:hookd@postgres:5432/hookd?sslmode=disable'
```

Add `--from-literal=API_KEY=...` and `--from-literal=SIGNING_SECRET=...` if needed; both keys are optional.

3. Apply the manifests and forward port `8080`:

```sh
kubectl apply -k deploy/k8s
kubectl port-forward svc/hookd 8080:80
```
