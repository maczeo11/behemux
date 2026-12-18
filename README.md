# Behemux

[![CI](https://github.com/maczeo11/behemux/actions/workflows/ci.yml/badge.svg)](https://github.com/maczeo11/behemux/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![FFmpeg](https://img.shields.io/badge/FFmpeg-HLS_ABR-007808?logo=ffmpeg&logoColor=white)](https://ffmpeg.org/)

Self-hosted, resource-aware distributed video processing control plane in Go — engineered to run heavy ABR transcoding workloads across heterogeneous commodity hardware (mixed ARM64/AMD64 workers) and serverless burst.

> **Why "Behemux"?** *Behemoth* + *mux* — driving heavyweight media transcoding pipelines across modest, low-resource compute nodes instead of relying on expensive GPU clusters or proprietary video APIs.

---

## Architecture (Baseline `v0.1.0`)

Behemux currently ships as four Go binaries sharing `internal/` packages:

- **`api`** — Gin HTTP server for auth, presigned direct-to-S3 upload orchestration, job enqueueing, and auth-gated HLS playlist rewriting
- **`dispatcher`** — Transactional outbox poller (`FOR UPDATE SKIP LOCKED`) publishing domain events to Kafka
- **`transcoder`** — Kafka consumer + FFmpeg/ffprobe worker pool with bounded concurrency, lease heartbeats, and worker fencing
- **`migrate`** — Embedded SQL schema migration CLI (`up` / `down` / `status`)

```text
                       ┌────────────────────────┐
                       │     Client / Player    │
                       └───────────┬────────────┘
                                   │ presigned PUT (bytes)
               ┌───────────────────┼───────────────────┐
               ▼                   │                   ▼
   ┌───────────────────────┐       │       ┌───────────────────────┐
   │    API Server (Gin)   │       │       │  MinIO / S3 (Private) │
   │  auth, uploads, HLS   │       │       │  originals & ladders  │
   └───────────┬───────────┘       │       └───────────▲───────────┘
               │                   │                   │
               ▼                   │                   │ presigned GET
   ┌───────────────────────┐       │                   │ + segment PUT
   │      PostgreSQL       │       │       ┌───────────┴───────────┐
   │  media_assets, jobs,  │       └──────►│  Transcoder (FFmpeg)  │
   │  outbox (SKIP LOCKED) │               │  probe, ABR, fencing  │
   └───────────┬───────────┘               └───────────▲───────────┘
               │                                       │
               ▼                                       │
   ┌───────────────────────┐               ┌───────────┴───────────┐
   │      Dispatcher       │──────────────►│     Kafka (KRaft)     │
   └───────────────────────┘               │    behemux.events     │
                                           └───────────────────────┘
```

## What's Implemented Today

- **Zero-proxy ingest & private HLS playback:** Video bytes never flow through the Go API. Uploads go directly to S3 via presigned PUT URLs (`500 MB` cap + server-side `Stat` check). Playback playlists (`/videos/:id/master.m3u8` and `/videos/:id/variants/:rung/index.m3u8`) require auth, return `Cache-Control: no-store`, and rewrite `.ts` segment paths into 10-minute presigned GET URLs (`internal/media/playback.go`).
- **Strict GOP-aligned ABR pipeline (`internal/media/transcode`):**
  - `ffprobe` pre-flight validation rejects non-video files, unsupported codecs, undersized inputs (`< 640x360` display dimensions with rotation matrix normalization), and MIME/container spoofing before encoding starts.
  - Downward-only ABR ladder (`LadderFor` never upscales), `force_divisible_by=2` even-width alignment, pinned `24 fps`, `48`-frame GOP, `-sc_threshold 0`, and `6s` independent HLS segments.
  - Input-scoped `-protocol_whitelist` (`whitelist.go`) ensures presigned HTTPS encodes never allow plain HTTP redirects to cloud metadata endpoints.
  - `master.m3u8` is uploaded last as an atomic visibility barrier.
- **Crash-resilient job leasing (`internal/media/repo.go`):** Workers claim jobs via `SELECT ... FOR UPDATE SKIP LOCKED`, report weighted per-rung progress over heartbeats, and use `worker_id` fencing so a stalled worker returning from a pause cannot overwrite a reclaimed job.
- **Transactional outbox (`internal/outbox`):** State transitions and outbox rows commit in one PostgreSQL transaction; the dispatcher polls unpublished rows with `SKIP LOCKED` and forwards them to Kafka.

## Roadmap: Distributed Resource-Aware Scheduling

The following capabilities are planned to evolve Behemux from a single-pool transcoder into a full heterogeneous media fabric:

- [ ] **Decoupled BYO Worker Agent (`behemux-agent`):** Replace direct Postgres/Kafka/S3 credentials on workers with HTTP/gRPC registration, scoped worker tokens, and presigned task leases.
- [ ] **Capability & Resource-Aware Scheduling:** Workers advertise CPU/RAM headroom, architecture (`arm64` / `amd64`), scratch disk, and available codecs/hardware encoders; scheduler routes work by node capability.
- [ ] **Rung- & Chunk-Level Splitting:** Fan out individual ladder rungs or GOP-aligned time windows across mixed nodes instead of pinning an entire asset to one host.
- [ ] **Hybrid Serverless Overflow:** Dispatch overflow or heavy high-bitrate rungs to serverless workers when local commodity VMs hit queue or latency thresholds, gated by cost policies.
- [ ] **Multi-Tenancy, API Keys & Fair Queuing:** Organization isolation, scoped API keys, signed webhook delivery, and per-tenant scheduling fairness.
- [ ] **Reproducible Benchmarks:** End-to-end throughput, cost-per-minute, and worker failover benchmarks across mixed ARM64/AMD64 Linux nodes.

---

## Quickstart

Requires **Go 1.26+**, **Docker**, and **FFmpeg / ffprobe** (for `transcoder` and `make sample`).

```bash
cp .env.example .env
make up              # start postgres, pgbouncer, redis, kafka, minio
make migrate         # apply embedded SQL migrations

# run each service in its own terminal
make run-api
make run-dispatcher
make run-transcoder
```

## Make Targets

| Command | Description |
|---|---|
| `make up` | Start Postgres, PgBouncer, Redis, Kafka, and MinIO |
| `make down` | Stop containers (keep volumes) |
| `make nuke` | Stop containers and wipe volumes |
| `make migrate` | Apply forward SQL migrations |
| `make migrate-down` | Roll back the latest migration |
| `make run-api` | Run HTTP API on `:8080` |
| `make run-dispatcher` | Run transactional outbox → Kafka publisher |
| `make run-transcoder` | Run Kafka consumer + FFmpeg worker pool |
| `make test` | Run unit tests (`go test ./... -short`) |
| `make test-race` | Run unit tests with `-race` inside Linux Docker |
| `make test-int` | Run integration tests (`-tags=integration`, needs Docker) |
| `make lint` | Run `golangci-lint` |
| `make sample` | Run an end-to-end ABR HLS encode on `testdata/sample_360p.mp4` |

## HTTP API (Current)

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/health/live` | Public | Liveness probe |
| `GET` | `/health/ready` | Public | Readiness check (Postgres + Redis) |
| `POST` | `/api/v1/auth/demo` | Public (if `DEMO_LOGIN_ENABLED=true`) | Issue JWT for fixed demo account (`developer` / `viewer`) |
| `POST` | `/api/v1/auth/firebase` | Public (if `FIREBASE_PROJECT_ID` set) | Exchange Firebase ID token for Behemux JWT |
| `POST` | `/api/v1/uploads` | Bearer JWT | Create `PENDING_UPLOAD` asset (`CLIP` or `VOD`) and presigned S3 PUT URL |
| `POST` | `/api/v1/uploads/:id/complete` | Bearer JWT | Verify S3 upload size, emit `media.uploaded` outbox event, enqueue transcode |
| `GET` | `/api/v1/videos/:id/master.m3u8` | Bearer JWT / `bm_at` cookie | Serve rewritten HLS master playlist |
| `GET` | `/api/v1/videos/:id/variants/:rung/index.m3u8` | Bearer JWT / `bm_at` cookie | Serve variant playlist with short-lived presigned `.ts` segment URLs |

## Project Layout

```text
cmd/
  api/             HTTP control plane (auth, uploads, HLS playlist rewriting)
  dispatcher/      Transactional outbox -> Kafka publisher
  transcoder/      Kafka consumer + FFmpeg ABR worker pool
  migrate/         Embedded SQL migration runner
internal/
  media/           Upload orchestration, job queue repo, Kafka consumer, HLS playback
    transcode/     ffprobe validation, ABR ladder, FFmpeg runner, progress, whitelist
  outbox/          SKIP LOCKED outbox dispatcher
  platform/        Cross-cutting infra (config, errs, httpx, logger, objectstore, postgres, crypto)
migrations/        Embedded numbered SQL migrations (0001–0007)
deploy/            Docker Compose stack & Caddy TLS config
scripts/           Local FFmpeg pipeline smoke test
testdata/          Sample MP4 fixture for pipeline checks
```

## License

[Apache License 2.0](LICENSE)
