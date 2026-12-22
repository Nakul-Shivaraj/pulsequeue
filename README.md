# PulseQueue

[![CI](https://github.com/Nakul-Shivaraj/pulsequeue/actions/workflows/ci.yml/badge.svg)](https://github.com/Nakul-Shivaraj/pulsequeue/actions/workflows/ci.yml)

A distributed background job queue with a live dashboard. Submit jobs through an API, workers pick them up, retry them when they fail, and the dashboard shows every job moving in real time. It survives workers crashing mid-job, runs several API servers behind a load balancer, and on Kubernetes the workers scale up automatically when the queue gets long.

## Features

- **Multiple workers** pull jobs from a Redis queue in parallel
- **Retries with exponential backoff** (3 tries, waiting 1s then 2s)
- **Dead-letter queue** for jobs that run out of tries, with a one-click manual retry
- **Idempotency keys** so the same request never creates two jobs
- **Crash recovery:** if a worker dies mid-job, its job goes back in the queue and another worker finishes it
- **3 API servers behind an nginx load balancer**, with no sticky sessions needed
- **Live dashboard** over WebSockets, no refresh needed
- **Monitoring and alerts** with Prometheus and Grafana
- **Autoscaling on Kubernetes** with KEDA, based on queue length (1 to 8 workers)
- **CI** with GitHub Actions: builds every image, runs end-to-end tests, and runs a crash test against the full stack

## Architecture

```mermaid
flowchart LR
    D[React dashboard] --> LB[nginx load balancer]
    LB --> A1[API 1] & A2[API 2] & A3[API 3]
    A1 & A2 & A3 -- save job --> P[(PostgreSQL)]
    A1 & A2 & A3 -- enqueue --> R[(Redis<br/>BullMQ queue)]
    R --> W1[Worker 1] & W2[Worker 2] & WN[Worker N]
    W1 & W2 & WN -- update status --> P
    W1 & W2 & WN -- publish status --> PS[(Redis pub/sub)]
    PS -- WebSocket updates --> A1 & A2 & A3
    W1 & W2 & WN -- out of tries --> DLQ[(Dead-letter queue)]
    PR[Prometheus] -. scrapes .-> A1 & W1
    PR --> G[Grafana]
    K[KEDA] -. watches queue length .-> R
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
    processing --> queued: worker crashed
    dead --> queued: manual retry
    done --> [*]
```

## Load test results

Measured with k6: 2,000 jobs sent at 50/sec, simulated 200ms jobs, on a laptop with Docker Compose.

| Workers | Throughput | Time for 2,000 jobs | API p95 latency | Failed requests |
| --- | --- | --- | --- | --- |
| 2 | 553 jobs/min | 217s | 10ms | 0% |
| 4 | 1,118 jobs/min | 107s | 7.5ms | 0% |
| 8 | 2,260 jobs/min | 53s | 10ms | 0% |

4× the workers gave 4.1× the throughput.

## Tech stack

Node.js, Express, BullMQ, Redis, PostgreSQL, React (Vite), Socket.io, nginx, Docker, Docker Compose, Kubernetes (kind), KEDA, Prometheus, Grafana, k6, GitHub Actions

## Run it locally (Docker Compose)

Requires Docker Desktop.

```bash
git clone https://github.com/Nakul-Shivaraj/pulsequeue.git
cd pulsequeue
docker compose up --build -d
```

| What | Where |
| --- | --- |
| Dashboard | http://localhost:8080 |
| API (through the load balancer) | http://localhost:3000 |
| Grafana | http://localhost:3001 |
| Prometheus alerts | http://localhost:9090/alerts |

More workers: `docker compose up -d --scale worker=4`

## Tests

```bash
docker compose up -d --build
node --test tests/e2e.test.js     # normal jobs, retries, dead-letter queue, idempotency, bad requests
node --test tests/crash.test.js   # kills a worker mid-job and checks the job still finishes
```

Both run in CI on every push.

## Load test

Requires [k6](https://k6.io/).

```bash
JOB_DURATION_MS=200 docker compose up -d --build --scale worker=4
k6 run loadtest/load.js
```

In PowerShell, set the variable first with `$env:JOB_DURATION_MS="200"`.

## Run it on Kubernetes (kind + KEDA)

Requires Docker Desktop, [kind](https://kind.sigs.k8s.io/), and kubectl.

```bash
docker compose build
kind create cluster --name pulsequeue
kind load docker-image pulsequeue-api:latest pulsequeue-worker:latest pulsequeue-dashboard:latest --name pulsequeue

kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.21.2/keda-2.21.2.yaml
kubectl wait --for=condition=available deployment --all -n keda --timeout=180s

kubectl apply -f k8s/

# each in its own terminal
kubectl port-forward -n pulsequeue svc/api 3000:3000
kubectl port-forward -n pulsequeue svc/dashboard 8080:80
```

Watch it scale: add 150 jobs from the dashboard, then run `kubectl get hpa -n pulsequeue`.

## API

| Method | Path | What it does |
| --- | --- | --- |
| `POST` | `/jobs` | Create a job. Body: `{ "type": "send_email", "payload": {} }`. Optional `Idempotency-Key` header. |
| `GET` | `/jobs` | Latest 50 jobs |
| `GET` | `/jobs/:id` | One job and its status |
| `GET` | `/dlq` | Jobs in the dead-letter queue |
| `POST` | `/jobs/:id/retry` | Move a dead job back into the queue |
| `GET` | `/stats` | Job counts by status and queue size |
| `GET` | `/health` | Health check (used by Docker and Kubernetes) |
| `GET` | `/metrics` | Prometheus metrics |

Test payloads: `"failTimes": 2` makes a job fail its first 2 tries, and `"durationMs": 15000` makes it take 15 seconds.

## Monitoring and alerts

Grafana shows waiting and running jobs, workers and API servers up, jobs per minute, dead-letter size, crash recoveries, throughput, failure rate, p95 job time, and jobs per worker.

Prometheus alerts:

| Alert | When it fires |
| --- | --- |
| NoWorkersRunning | No workers up for 30s |
| ApiInstanceDown | An API server is down for 30s |
| QueueBacklog | More than 100 jobs waiting for 2 min |
| DeadLetterGrowing | More than 10 jobs in the dead-letter queue |
| HighFailureRate | More than 20% of attempts failing for 2 min |
| WorkerCrashedMidJob | A job was recovered from a crashed worker |

## Design decisions

- **At-least-once, made safe.** Exactly-once delivery isn't possible in a distributed system, so a job can run more than once (for example, after a crash). Idempotency keys stop duplicate submissions, and workers skip jobs already marked done.
- **Crash recovery with locks.** A worker holds a lock on each job and keeps renewing it. If the worker dies, the lock expires after 15 seconds, and another worker puts the job back in the queue.
- **Several API servers, no sticky sessions.** Dashboards connect with WebSockets only, and every status change goes through Redis pub/sub, so every API server sees every update. A dashboard can connect to any of them.
- **Safe startup with several APIs.** API servers take a Postgres advisory lock before creating tables, so starting 3 at once doesn't clash.
- **KEDA instead of a CPU-based HPA.** Workers mostly wait on I/O, so CPU is a poor signal. Queue length is what actually means "we need more workers."
- **Graceful shutdown.** Workers finish their current job when Docker or Kubernetes stops them (SIGTERM).

## Project structure

```
api/          Express API, Socket.io, Prometheus metrics, Dockerfile
worker/       BullMQ worker, metrics, Dockerfile
dashboard/    React + Vite dashboard, Dockerfile (served by nginx)
lb/           nginx load balancer config
k8s/          Kubernetes manifests and KEDA autoscaler
monitoring/   Prometheus config, alert rules, Grafana dashboard
loadtest/     k6 load test
tests/        End-to-end and crash tests
.github/      GitHub Actions CI
docker-compose.yml
```
