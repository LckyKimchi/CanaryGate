# CanaryGate — Distributed Progressive Feature Rollout Engine

A low-latency feature flag, deterministic A/B rollout, and automatic canary rollback service built in **Go**, **Redis (Pub/Sub)**, **PostgreSQL**, and **Docker**. Designed to safely roll out features (`1% → 10% → 50% → 100%`) across horizontally scaled replicas without user flickering or database bottlenecks.

## Architecture

```text
                  ┌──────────────────────────────────────────┐
 PUT /flags/{key} │            CanaryGate (app-1)            │
 POST /kill ─────►│  In-Memory RWMutex Cache + SHA-256 Hash  │
 GET /evaluate    └───────┬──────────────────────────┬───────┘
                          │ Publish Flag Update      │ Async Buffered Channel
                          ▼                          ▼ (Batched PG COPY)
                 ┌─────────────────┐       ┌───────────────────┐
                 │  Redis Pub/Sub  │       │   PostgreSQL 16   │
                 └────────┬────────┘       │ flags + exposures │
                          │ Subscribed     └───────────────────┘
                          ▼ (~21ms sync)
                  ┌──────────────────────────────────────────┐
 GET /evaluate ──►│            CanaryGate (app-2)            │
                  │  In-Memory RWMutex Cache + Auto-Rollback │
                  └──────────────────────────────────────────┘
```

## Engineering Highlights
- **Monotonic Progressive Rollouts:** Deterministic `SHA-256(flag_key:user_id) % 100` bucketing guarantees users enabled at 10% stay enabled when ramping to 50% (zero flickering).
- **Sub-Millisecond Local Cache + Redis Pub/Sub:** Each replica serves flag checks from a thread-safe `sync.RWMutex` map and synchronizes rule changes or global kill-switches across containers in real time.
- **Automated Canary Rollback Guardrail:** Monitors treatment error rates via `/telemetry/outcome` and automatically trips a global kill-switch across all replicas if errors exceed 5%.
- **Batched PostgreSQL `COPY` Telemetry:** Decouples exposure logging from request latency using a buffered Go channel flushed in batches via `pgx.CopyFrom`, powering SQL window-function rollout summaries (`/analytics/{key}`).
- **Automated Race-Checked CI:** Multi-node Redis + PostgreSQL integration tests executed with `go test -v -race ./...` in GitHub Actions.

## Benchmark Results

Measured locally against live Dockerized PostgreSQL 16, Redis 7, and two Go service replicas (`app-1` & `app-2`):

| Metric | Result |
| :--- | :--- |
| **Concurrent Rule Evaluation** | **6,425,373 evals/sec** (8 goroutines, **99.9%+** cache hit rate) |
| **Evaluation Latency (p95)** | **1.503 ms** (Direct PostgreSQL) → **sub-ms** (Local `RWMutex` cache) |
| **Batched Telemetry Ingestion** | **30,120 writes/sec** (10,000 exposures flushed in 0.332s via `COPY`) |
| **Cross-Container Kill-Switch Sync** | **21.00 ms** (`app-1` → Redis Pub/Sub → `app-2`) |

## Quick Start

```bash
# 1. Start PostgreSQL, Redis, and two Go replicas (ports 8001 & 8002)
docker compose up --build -d

# 2. Run multi-node integration tests
go test -v ./...

# 3. Reproduce local throughput, latency, and cross-container kill-switch benchmarks
go run . -bench

# 4. Stop and clean up containers
docker compose down -v
```