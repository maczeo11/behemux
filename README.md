# Behemux

[![CI](https://github.com/maczeo11/behemux/actions/workflows/ci.yml/badge.svg)](https://github.com/maczeo11/behemux/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Self-hosted video processing and ABR transcoding service in Go, built with PostgreSQL, Redis, NATS JetStream, MinIO/S3, and FFmpeg.

## How it works

Five binaries share a common `internal/` codebase:

- **`api`** — HTTP server handling auth, organizations/API keys, presigned uploads, HLS playback playlists, and worker gateway endpoints
- **`agent`** — Standalone worker (`behemux-agent`) that registers over HTTP, probes host CPU/arch/encoders, and runs FFmpeg using presigned URLs without holding DB or S3 credentials
- **`dispatcher`** — Polls the Postgres `outbox` table (`SKIP LOCKED`) and publishes events to NATS JetStream
- **`transcoder`** — Monolithic NATS JetStream consumer + FFmpeg worker pool (direct DB/S3 mode)
- **`migrate`** — Applies embedded SQL migrations (`migrations/0001`–`0009`)

```text
                       ┌──────────────────┐
                       │     Client       │
                       └────────┬─────────┘
                                │
                  ┌─────────────▼─────────────┐
                  │      API Server (Gin)     │
                  │  uploads, HLS, worker API │
                  └──┬─────────────────────┬──┘
                     │                     │
            ┌────────▼────────┐     ┌──────▼──────┐
            │   PostgreSQL    │     │  MinIO / S3 │◄── Client (presigned PUT)
            │ assets, jobs,   │     │  (private)  │◄── Workers (presigned GET/PUT)
            │ tasks, outbox   │     └─────────────┘
            └────────┬────────┘
                     │ SKIP LOCKED
            ┌────────▼────────┐     ┌──────────────────┐
            │   Dispatcher    │────►│  NATS JetStream  │
            └─────────────────┘     └──────────────────┘
```

## What's interesting about it

- **Video bytes never touch the Go API.** Uploads use presigned S3 PUT URLs (`500 MB` cap verified server-side via `Stat`). HLS playlists (`/videos/:id/master.m3u8` and `variants/:rung/index.m3u8`) stay behind auth with `Cache-Control: no-store`, rewriting segment filenames into 10-minute presigned GET URLs.
- **GOP-aligned ABR transcoding (`internal/media/transcode`).** Inputs are validated with `ffprobe` (codec allowlist, rotation-aware display dimensions, container/MIME check), encoded downward only (`LadderFor` never upscales), rounded to even widths (`force_divisible_by=2`), and pinned to `24 fps`, `48`-frame GOP, `-sc_threshold 0`, and `6s` independent segments. `master.m3u8` uploads last as an atomic commit.
- **Input-scoped FFmpeg protocol whitelist.** `whitelist.go` restricts `-protocol_whitelist` to the exact transport of the presigned input URL (`https,tls,tcp` in prod, never plain `http`), blocking playlist SSRF toward cloud metadata endpoints.
- **Lease-fenced job claiming.** Both `transcode_jobs` and rung-level `transcode_tasks` claim work via `FOR UPDATE SKIP LOCKED` with lease timeouts and `worker_id` fencing on heartbeats and completion.
- **Resource-aware placement (`internal/scheduler`).** Workers advertise `arch` (`arm64`/`amd64`), free RAM/disk, and encoders; `ClaimTask` filters by RAM and org isolation while prioritizing lower-load tenants (`orgs.max_concurrent_tasks`) and matching architecture.

## Running locally

Requires Go 1.26+, Docker, and FFmpeg/ffprobe.

```bash
cp .env.example .env
make up              # postgres, pgbouncer, redis, nats, minio
make migrate         # apply schema (0001-0009)

make run-api
make run-dispatcher
make run-agent       # or make run-transcoder
```

## Make targets

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop local infra containers |
| `make nuke` | Stop containers and delete volumes |
| `make migrate` / `make migrate-down` | Apply / roll back SQL migrations |
| `make run-api` | Start HTTP API on `:8080` |
| `make run-agent` | Start decoupled BYO worker (`cmd/agent`) |
| `make run-dispatcher` | Start outbox → NATS JetStream publisher |
| `make run-transcoder` | Start monolithic NATS JetStream + FFmpeg worker pool |
| `make test` | Run unit tests (`go test ./... -short`) |
| `make test-race` | Run unit tests with `-race` via Docker |
| `make test-int` | Run integration tests (`-tags=integration`, needs Docker) |
| `make lint` | Run `golangci-lint` |
| `make sample` | Run a local ABR HLS transcode on `testdata/sample_360p.mp4` |

API endpoints are documented in [docs/API.md](docs/API.md).

## Project layout

```text
cmd/
  api/             HTTP server + worker gateway
  agent/           Decoupled BYO worker (presigned URLs only)
  dispatcher/      Outbox -> NATS JetStream publisher
  transcoder/      Monolithic NATS JetStream + FFmpeg worker pool
  migrate/         Embedded SQL migration runner
internal/
  tenancy/         Organizations, memberships, scoped API keys
  scheduler/       Worker registry, placement scoring, task leasing
  media/           Uploads, job queue, NATS JetStream consumer, HLS playback
    transcode/     ffprobe validation, ABR ladder, FFmpeg runner, whitelist
  outbox/          SKIP LOCKED outbox dispatcher
  platform/        Config, errors, logging, S3, postgres, crypto
migrations/        Embedded SQL migrations (0001-0009)
deploy/            Docker Compose + Caddyfile
scripts/           FFmpeg smoke test helper
testdata/          Sample MP4 fixture
```

## License

[Apache-2.0](LICENSE)
