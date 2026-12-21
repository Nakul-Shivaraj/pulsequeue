# PulseQueue

[![CI](https://github.com/Nakul-Shivaraj/pulsequeue/actions/workflows/ci.yml/badge.svg)](https://github.com/Nakul-Shivaraj/pulsequeue/actions/workflows/ci.yml)

A distributed background job queue with a live dashboard. Submit jobs through an API, workers pick them up, retry them when they fail, and the dashboard shows every job moving in real time. On Kubernetes, workers scale up automatically when the queue gets long.

## Features

- **Multiple workers** pull jobs from a Redis queue in parallel
- **Retries with exponential backoff** (3 tries, waiting 1s then 2s)
- **Dead-letter queue** for jobs that run out of tries, with a one-click manual retry
- **Idempotency keys** so the same request never creates two jobs
- **Idempotent workers** that skip jobs already marked done, so a job never finishes twice
- **Live dashboard** over WebSockets, no refresh needed
- **Autoscaling on Kubernetes** with KEDA, based on queue length (1 to 8 workers)
- **CI** with GitHub Actions: builds every image and runs end-to-end tests against the full stack

## Architecture

```mermaid
flowchart LR
    D[React dashboard] -- REST --> A[Express API]
    A -- WebSocket updates --> D
    A -- save job --> P[(PostgreSQL)]
    A -- enqueue --> R[(Redis<br/>BullMQ queue)]
    R --> W1[Worker 1]
    R --> W2[Worker 2]
    R --> WN[Worker N]
    W1 & W2 & WN -- update status --> P
    W1 & W2 & WN -- publish status --> PS[(Redis pub/sub)]
    PS --> A
    W1 & W2 & WN -- out of tries --> DLQ[(Dead-letter queue)]
    K[KEDA] -. watches queue length .-> R
    K -. scales .-> W1
```

### Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> processing
    processing --> done
    processing --> retrying: failed, tries left
    retrying --> processing: after backoff
    processing --> dead: out of tries
    dead --> queued: manual retry
    done --> [*]
```

## Tech stack

Node.js, Express, BullMQ, Redis, PostgreSQL, React (Vite), Socket.io, Docker, Docker Compose, Kubernetes (kind), KEDA, GitHub Actions

## Run it locally (Docker Compose)

Requires Docker Desktop.

```bash
git clone https://github.com/Nakul-Shivaraj/pulsequeue.git
cd pulsequeue
docker compose up --build -d
```

- Dashboard: http://localhost:8080
- API: http://localhost:3000

More workers: `docker compose up -d --scale worker=4`

## Run it on Kubernetes (kind + KEDA)

Requires Docker Desktop, [kind](https://kind.sigs.k8s.io/), and kubectl.

```bash
# Build images and load them into a local cluster
docker compose build
kind create cluster --name pulsequeue
kind load docker-image pulsequeue-api:latest pulsequeue-worker:latest pulsequeue-dashboard:latest --name pulsequeue

# Install KEDA (autoscaler)
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.21.2/keda-2.21.2.yaml
kubectl wait --for=condition=available deployment --all -n keda --timeout=180s

# Deploy PulseQueue
kubectl apply -f k8s/

# Open it (each in its own terminal)
kubectl port-forward -n pulsequeue svc/api 3000:3000
kubectl port-forward -n pulsequeue svc/dashboard 8080:80
```

Watch it scale: add 150 jobs from the dashboard, then run `kubectl get hpa -n pulsequeue` or `kubectl get pods -n pulsequeue -w`.

## API

| Method | Path | What it does |
| --- | --- | --- |
| `POST` | `/jobs` | Create a job. Body: `{ "type": "send_email", "payload": {} }`. Optional `Idempotency-Key` header. |
| `GET` | `/jobs` | Latest 50 jobs |
| `GET` | `/jobs/:id` | One job and its status |
| `GET` | `/dlq` | Jobs in the dead-letter queue |
| `POST` | `/jobs/:id/retry` | Move a dead job back into the queue |
| `GET` | `/health` | Health check (used by Kubernetes probes) |

For testing, `"payload": { "failTimes": 2 }` makes a job fail its first 2 tries.

## Tests

End-to-end tests run against the real stack (API, workers, Redis, Postgres):

```bash
docker compose up -d --build
node --test tests/e2e.test.js
```

They cover normal processing, retries, the dead-letter queue and manual retry, idempotency keys, and bad requests. The same tests run in CI on every push.

## Design decisions

- **At-least-once, made safe.** Exactly-once delivery isn't possible in a distributed system, so jobs can be delivered more than once (for example, if a worker crashes mid-job). Idempotency keys stop duplicate submissions, and workers skip jobs already marked done.
- **Redis pub/sub for live updates.** Workers don't talk to browsers. They publish status changes to Redis, and the API pushes them to dashboards over WebSockets. Any number of workers can report updates without knowing about the dashboard.
- **KEDA instead of a CPU-based HPA.** Workers mostly wait on I/O, so CPU is a poor signal. Queue length is what actually means "we need more workers."
- **One API replica.** Socket.io across multiple API pods would need sticky sessions or a Redis adapter. That's a planned next step.
- **Graceful shutdown.** Workers finish their current job when Docker or Kubernetes stops them (SIGTERM).

## Project structure

```
api/          Express API, Socket.io, Dockerfile
worker/       BullMQ worker, Dockerfile
dashboard/    React + Vite dashboard, Dockerfile (served by nginx)
k8s/          Kubernetes manifests and KEDA autoscaler
tests/        End-to-end tests
.github/      GitHub Actions CI
docker-compose.yml
```
