# Deploying onto local-k8s-platform

`deploy/backend.yaml` targets an environment created by
[local-k8s-platform](https://github.com/GodfreyLyu/local-k8s-platform). It is a template:
`scripts/render_deploy.py` reads the platform environment JSON and fills in every namespace,
Service, Secret and Kafka name the way the platform derives them. Nothing here contacts a cluster;
applying is a separate, explicit step.

## What the platform provides and what this repository adds

| Need | Provided by |
| --- | --- |
| Namespace `{env}-app` (Pod Security `restricted`, default-deny, DNS egress) | platform `00-bootstrap` |
| Service account `{env}-app` without an API token | platform `00-bootstrap` |
| Egress to PostgreSQL / Kafka for pods labeled `local-k8s-platform/access-postgres` / `access-kafka` | platform `00-bootstrap` |
| `{env}-postgres-client` Secret (`username`, `password`, `ca.crt`) | platform `credentials --execute` |
| `{env}-kafka-producer-client` / `{env}-kafka-consumer-client` (`user.crt`, `user.key`, `ca.crt`) | platform `credentials --component kafka --execute` |
| Topics and consumer group with least-privilege ACLs | platform `31-kafka` (from `kafka.topics`, `kafka.consumer_group`) |
| `review-backend-signing` Secret (`SIGNING_SECRET`) | you, once (below) |
| Migration Job, API, relay, worker, API ingress and worker-to-inference NetworkPolicies | `deploy/backend.yaml` |

Wiring details:

- PostgreSQL uses `sslmode=verify-full` against the platform CA and the `{env}-postgres-rw` Service
  name in the server certificate. The password comes from the platform Secret as `PGPASSWORD`, so it
  never appears in `DATABASE_URL`.
- Kafka uses the platform's mutual-TLS listener (`KAFKA_SECURITY_PROTOCOL=SSL`). Only the relay holds
  the producer identity and only the worker holds the consumer identity; the API and migration Job
  have no Kafka access.
- `kafka.topics` in the platform config must list the job topic first and the DLQ topic second.
  `deploy/platform-environment.example.json` keeps the backend's default names
  (`review.jobs.v1`, `review.jobs.dlq.v1`, group `review-worker-v1`).
- The worker calls inference-service over Thrift at `inference-service.{namespace}.svc.cluster.local:9091`.
  By default that is the application namespace, matching `inference-service/deploy/inference.yaml`,
  whose NetworkPolicy admits `app: review-worker`. Override with `--inference-namespace` /
  `--inference-port`. Thrift traffic stays inside the cluster under NetworkPolicy but is not yet
  wrapped in an mTLS sidecar.
- Every container runs as UID 10001 with a read-only root filesystem, no privilege escalation, all
  capabilities dropped and the `RuntimeDefault` seccomp profile, as `restricted` requires.

## Steps

Prepare the platform with its own plan/review/apply workflow (`00-bootstrap`, storage, `30-postgres`,
`31-kafka`, then both `credentials` handoffs). Start from `deploy/platform-environment.example.json`.

Build the image straight into the Minikube profile (needs `gh` access to the contract release):

```
python scripts/fetch_contract.py
```

```
minikube -p minikube image build -t review-backend:$(git rev-parse --short HEAD) .
```

Or use the digest printed by the `Publish backend image` workflow, which pushes
`ghcr.io/godfreylyu/review-backend` on every push to `main`. If the package is private, make it
public or add an image pull secret to the service account.

Create the signing Secret once:

```
kubectl -n review-dev-app create secret generic review-backend-signing --from-literal=SIGNING_SECRET=$(openssl rand -hex 32)
```

Render the manifests (use the digest reference instead of the local tag when deploying from GHCR):

```
python scripts/render_deploy.py --platform-config deploy/platform-environment.example.json --image review-backend:$(git rev-parse --short HEAD) --output /tmp/review-backend.yaml
```

Review, then apply. The migration Job runs alongside the Deployments; the API stays unready until the
schema is current, and the Job's advisory lock makes repeated runs safe.

```
kubectl apply --dry-run=server -f /tmp/review-backend.yaml
```

```
kubectl apply -f /tmp/review-backend.yaml
```

```
kubectl -n review-dev-app wait --for=condition=complete job/review-migrate --timeout=180s
```

Reach the API without opening ingress:

```
kubectl -n review-dev-app port-forward svc/review-api 8080:8080
```

To roll out a new image, delete the finished `review-migrate` Job (Job templates are immutable),
render with the new image and apply again.
